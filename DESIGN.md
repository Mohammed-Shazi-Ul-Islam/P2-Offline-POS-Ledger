# Design Document — Offline-First POS Ledger

## Table of Contents

1. [System Overview](#1-system-overview)
2. [Architecture](#2-architecture)
3. [Database Schema Rationale](#3-database-schema-rationale)
4. [Concurrency Model](#4-concurrency-model)
5. [Idempotency & At-Least-Once Delivery](#5-idempotency--at-least-once-delivery)
6. [Orphan Event Parking & Resolution](#6-orphan-event-parking--resolution)
7. [Business Day Close & Late-Event Routing](#7-business-day-close--late-event-routing)
8. [Gift Card Protection — Offline Escrow](#8-gift-card-protection--offline-escrow)
9. [Convergent Loyalty (CRDT)](#9-convergent-loyalty-crdt)
10. [Deterministic Read-Model Rebuild](#10-deterministic-read-model-rebuild)
11. [Testing Strategy](#11-testing-strategy)
12. [Operational Notes](#12-operational-notes)

---

## 1. System Overview

A multi-replica FastAPI service backed by a single PostgreSQL 16 database.  
POS terminals operate fully offline, buffering events locally, then batch-uploading when connectivity returns.

**Key invariants the system must uphold:**

| Invariant | Mechanism |
|---|---|
| No duplicate financial effects | `events.event_id` UNIQUE + `ON CONFLICT DO NOTHING` |
| No race conditions per store | `pg_advisory_xact_lock(hashtext(store_id))` |
| No money ever stored as float | `StrictInt` Pydantic type, Postgres `BIGINT` |
| Closed business days never mutated | `_route_financial_delta()` checks `is_closed` before every write |
| Gift card never overspent online | `SELECT … FOR UPDATE` + escrow math enforced server-side |
| Loyalty balance convergent (order-independent) | Sum of unique signed deltas in `loyalty_point_events` |
| Read model always rebuildable | Truncate + replay `events` by `seq ASC` → same SHA-256 |

---

## 2. Architecture

```
┌──────────────┐     ┌──────────────┐
│  api-1       │     │  api-2       │   (N replicas behind nginx)
│  FastAPI     │     │  FastAPI     │
│  Uvicorn     │     │  Uvicorn     │
└──────┬───────┘     └──────┬───────┘
       │  psycopg v3 async  │
       └──────────┬──────────┘
                  │
         ┌────────▼────────┐
         │  PostgreSQL 16  │
         │  (single node)  │
         └─────────────────┘
              ▲
       ┌──────┴──────┐
       │   worker    │   (day_close_worker — asyncio loop, closes days at 02:00)
       └─────────────┘
```

**Request flow for `POST /events/batch`:**

1. Parse & validate the JSON payload with Pydantic (`AnyEvent` discriminated union).
2. Collect unique store IDs from the batch; sort them ascending.
3. Acquire `pg_advisory_xact_lock(hashtext(store_id))` for each store in order.
4. For each event: insert into `events` with `ON CONFLICT DO NOTHING`.
5. If the event is new (not duplicate): dispatch to the per-type handler which calls `_route_financial_delta()`.
6. `_route_financial_delta()` checks `is_closed`; either updates `store_daily_totals` directly or books a `day_adjustments` row on the next open date.
7. Commit the transaction; return per-event status (`applied` / `duplicate` / `parked`).

---

## 3. Database Schema Rationale

### `events` — The Source of Truth

Append-only. Never `UPDATE` or `DELETE`. Every state change produces exactly one row.

- `event_id TEXT UNIQUE` — caller-supplied idempotency key; duplicates silently ignored via `ON CONFLICT DO NOTHING`.
- `seq BIGSERIAL PRIMARY KEY` — monotonic ordering for deterministic replay.
- `payload JSONB` — flexible per-event-type data without schema migrations per new field.

### `store_daily_totals` — Read Model

Denormalised summary per `(store_id, business_date)`. Updated atomically inside the same transaction as the event append. All arithmetic happens inside Postgres (`UPDATE … SET col = col + $delta`) — no Python read-modify-write, no TOCTOU.

- `net_total_minor` — net revenue = sales − returns − voids + adjustments.
- `adjustment_total_minor` — sub-total of late-event amounts posted into this day.
- `is_closed / closed_at` — set by the day-close pipeline; once `TRUE`, the row is immutable from the financial perspective.

### `parked_events` — Orphan Holding Queue

When a `return` or `void` arrives before its parent `sale`, the event is committed to `events` (for the audit trail) but also written here. On parent arrival the resolver drains all matching rows in the same transaction, then `DELETE`s them from `parked_events`. Rebuild truncates this table and re-parks as needed.

### `day_adjustments` — Late-Event Ledger

Each late-event that lands on a closed business day produces one row here (linked by `event_id`) and credits the _next open_ day's `net_total_minor` and `adjustment_total_minor`. The original closed day is **never touched**.

### `gift_cards` + `gift_card_allowances`

A gift card has an authoritative online `balance_minor` and an `overspend_limit_minor` buffer.  
Offline allowances (`gift_card_allowances`) are pre-granted escrow buckets; they are marked `ACTIVE` while the terminal is offline and `SETTLED` or `EXPIRED` once reconciled.

### `loyalty_accounts` + `loyalty_point_events` + `loyalty_flags`

`loyalty_accounts.balance_points` is a denormalised cache; the authoritative value is `SUM(delta_points)` over `loyalty_point_events` for the account. This is the CRDT property: each event contributes an idempotent signed delta, so any arrival order converges to the same sum.

---

## 4. Concurrency Model

### Per-Store Advisory Locks

```sql
SELECT pg_advisory_xact_lock(hashtext($store_id))
```

- **Transaction-scoped**: automatically released when the transaction commits or rolls back — no manual unlock needed.
- **Sorted acquisition**: all callers sort store IDs ascending before acquiring. Two concurrent batches spanning the same two stores always acquire locks in the same order, eliminating deadlocks.
- **Scope**: every write to `store_daily_totals`, `day_adjustments`, `parked_events` for a given store happens under this lock. The day-close worker uses the same lock.

### Gift Card Row Locks

Gift card operations (online redeem, grant allowance, offline settle) use `SELECT … FOR UPDATE` on the `gift_cards` row. This serialises concurrent redemptions from multiple replicas without a global lock.

### Two Concurrent $20 Redemptions on a $30 Card

1. Replica A and Replica B both attempt `SELECT balance … FOR UPDATE` simultaneously.
2. One wins the row lock; the other blocks.
3. The winner checks `y <= B − max(0, A − L)` → `20 <= 30` → allowed; deducts; commits.
4. The loser unblocks, re-reads `B = 10`; checks `20 <= 10` → rejected with `409 Conflict`.
5. Final balance: **\$10**.

---

## 5. Idempotency & At-Least-Once Delivery

Every event carries a caller-supplied `event_id` (UUID or deterministic key). The events table has `event_id TEXT UNIQUE`.

```sql
INSERT INTO events … ON CONFLICT (event_id) DO NOTHING RETURNING seq
```

If `seq` is `NULL` after the insert, the event is a duplicate: all side-effects (read-model updates, parked-event resolution, gift-card deductions) are **skipped entirely**. The response status for that event is `"duplicate"`.

**Day-close idempotency**: the event_id is deterministic — `f"day_close:{store_id}:{business_date}"`. Closing twice is a no-op; the second call returns `already_closed=True` with zero DB writes.

---

## 6. Orphan Event Parking & Resolution

A **return** or **void** may arrive before its parent **sale** (3% of events in the harness).

**On arrival of an orphan:**

1. `_insert_event()` → appends to `events` (audit trail preserved).
2. `_fetch_sale()` → parent not found.
3. `_park_event()` → writes to `parked_events` with `parent_sale_id`.
4. Result: `"parked"`.

**On arrival of the parent sale:**

1. `_apply_sale()` applies the sale to the read model.
2. `_resolve_parked()` queries `parked_events WHERE parent_sale_id = $sale_event_id FOR UPDATE`.
3. For each parked row: `_route_financial_delta()` applies the return/void delta (respecting closed-day routing).
4. `DELETE FROM parked_events WHERE event_id = ANY(resolved_ids)`.
5. All in the same transaction — the advisory lock is already held.

**Edge case — parked event resolves after day close:**  
`_route_financial_delta()` checks `is_closed` using the parked event's own `business_date`. If that date is now closed, the delta lands as a `day_adjustment` on the next open date.

---

## 7. Business Day Close & Late-Event Routing

### Business Day Definition

A business day `X` runs from the morning of calendar date `X` until **02:00** on calendar date `X+1`.

```
_cutoff_date(now):
  if now.hour >= 2:  return (now - 1 day).date()   # Day X−1 should be closed
  else:              return (now - 2 days).date()   # Day X−2 should be closed
```

### Closing a Day

1. Acquire `pg_advisory_xact_lock(hashtext(store_id))`.
2. `INSERT INTO events … event_id = 'day_close:{store_id}:{date}' … ON CONFLICT DO NOTHING RETURNING seq`.  
   If no seq → already closed → return `already_closed=True`.
3. `INSERT INTO store_daily_totals … ON CONFLICT DO UPDATE SET is_closed = TRUE`.

### Late-Event Routing (`_route_financial_delta`)

```
_route_financial_delta(conn, event_id, store_id, business_date, net_delta, ...):
  closed = SELECT is_closed FROM store_daily_totals WHERE ...
  if not closed:
      _upsert_daily_totals(...)       # direct apply
  else:
      next_date = _find_next_open_date(...)
      _book_adjustment(event_id, original_date=business_date, booked_date=next_date, ...)
```

`_find_next_open_date` returns the earliest `business_date > after_date` where `is_closed = FALSE`. If no open row exists yet, it returns `after_date + 1 day` (the next day will be implicitly open when first written).

---

## 8. Gift Card Protection — Offline Escrow

### Variables

| Symbol | Meaning |
|---|---|
| `B` | Current `balance_minor` |
| `L` | `overspend_limit_minor` |
| `A` | `SUM(amount_minor)` where `status = 'ACTIVE'` for this card |

### Grant Allowance Invariant

```
ALLOW if A + x ≤ B + L   else  409 Conflict
```

The escrow pool (`A`) may be up to `B + L` total. The overspend limit provides a buffer for the case where a terminal spends its full allowance offline.

### Online Redemption Invariant

```
Effective online balance = B − max(0, A − L)
ALLOW if y ≤ effective_balance   else  409 Conflict
```

The online balance is reduced by the amount of active allowances that _exceed_ the overspend limit buffer. This ensures the total obligation (`B` reduced online + `A` offline) never exceeds `B + L`.

### Offline Sync (Batch Ingest)

When a `giftcard_redeem` event arrives with an `allowance_id`:

1. `SELECT … FOR UPDATE` on `gift_cards`.
2. Verify allowance is `ACTIVE`.
3. `balance_minor -= amount_minor`. If balance goes negative: `is_flagged = TRUE`, `overspend_minor += abs(remaining)`.
4. `UPDATE gift_card_allowances SET status = 'SETTLED'`.

---

## 9. Convergent Loyalty (CRDT)

### Property

The loyalty balance is defined as the sum of unique signed deltas:

```
balance = SUM(delta_points) WHERE account_id = X
```

Each `loyalty_earn` contributes `+points`; each `loyalty_burn` contributes `−points`. Because addition is commutative and associative, **arrival order does not change the final balance**. Duplicate events are deduped by `loyalty_point_events.event_id UNIQUE`.

### Negative-Balance Policy

| Scenario | Action |
|---|---|
| Offline burn pushes balance `< 0` | Accept (preserve convergence); set `NEGATIVE_BALANCE` flag in `loyalty_flags` |
| Online burn attempted while balance `< 0` | Reject with `409` (`BurnBlockedError`) |
| Earn brings balance back `>= 0` | Automatically resolve the flag (`is_active = FALSE`) |

This policy allows offline burns to converge correctly while blocking further online spend until the account recovers.

---

## 10. Deterministic Read-Model Rebuild

### `GET /admin/totals-hash`

```python
rows = SELECT * FROM store_daily_totals ORDER BY store_id ASC, business_date ASC
digest = SHA-256(canonical_json(rows))
```

Canonical serialisation: each row as a sorted-key JSON object; rows concatenated with `\n`. Order-dependent and deterministic.

### `POST /admin/rebuild`

Inside a **single transaction**:

1. `TRUNCATE store_daily_totals, day_adjustments, parked_events, loyalty_accounts, loyalty_flags CASCADE`
2. `SELECT * FROM events ORDER BY seq ASC` — full replay in arrival order.
3. For each event, call the same projection functions as the live ingest pipeline:
   - `sale` → `_upsert_daily_totals` (no closed-day check; rebuild re-establishes `is_closed` from `day_close` events)
   - `return` / `void` → park or apply (same resolver logic)
   - `day_close` → `_mark_day_closed` (marks the row `is_closed = TRUE` without re-inserting the event)
   - `giftcard_redeem` → settle offline allowance if `allowance_id` present
   - `loyalty_earn` / `loyalty_burn` → apply delta

**Result**: `{"before_hash": "...", "after_hash": "...", "match": true}`.

The SHA-256 is deterministic because `seq ASC` replay is deterministic, and all projection functions are pure (no side effects from wall-clock time other than `closed_at`, which does not affect the hash).

---

## 11. Testing Strategy

### Pure Tests (`pytest -m "not integration"`)

Run on the host without Docker or a database. 88 tests covering:

| Test file | What it tests |
|---|---|
| `test_ingest.py` | Pydantic model validation, discriminated union parsing, `StrictInt` rejection of floats |
| `test_day_close.py` | `_cutoff_date` boundary conditions, `CloseDayResult` dataclass |
| `test_gift_card.py` | Grant/redeem invariant math, domain exception types |
| `test_loyalty.py` | Convergence math, `BurnBlockedError`, hash determinism |
| `test_property.py` | Oracle unit tests (9), Hypothesis property tests (5): net total = sum of sales, return reduces net, duplicate idempotency, loyalty order-independence, orphan always resolves |

### Integration Tests (`pytest -m integration`)

Require Docker (`docker compose up --build`). Cover:

- Two simultaneous $20 redemptions on a $30 gift card → exactly one succeeds.
- Concurrent orphan return → never stuck parked.
- Late event after day close → closed day untouched + `day_adjustments` row created.
- Rebuild → SHA-256 before == SHA-256 after.
- Property-based ingest: random event sequences with duplicates and shuffled order ingested via HTTP; oracle cross-checks final totals.

### Harness (`harness/`)

Standalone Python scripts (no imports from `app/`). Hit `http://localhost:8080`.

- `harness/generator.py` — generates 100K events across 300 stores / 2,400 terminals: 12% dups, 3% orphan returns, shuffled 48-hour window, 20 store outages. Writes ground-truth Oracle checksum.
- `harness/run_load.py` — 5 phases: gift-card setup, concurrent ingest (8 workers × 50-event batches + 50-RPS poller), gift-card storm (40 cards × 2–5 terminal allowances), rebuild check, invariant sweep with PASS/FAIL table.

---

## 12. Operational Notes

### Starting the Stack

```bash
docker compose up --build
```

Brings up `postgres`, `api-1`, `api-2`, `nginx` (round-robin on :8080), and `worker` (day-close loop).

### Schema Migrations

The schema is applied by `app/db/schema.sql` on container start via `CREATE TABLE IF NOT EXISTS`. Re-running is idempotent. For production, replace with a proper migration tool (Alembic, Flyway).

### Worker — Day Close Loop

`app/worker/day_close.py` runs an `asyncio` loop. Every 60 seconds it:

1. Computes `cutoff_date = _cutoff_date(now)`.
2. Queries `store_daily_totals` for all stores where `business_date <= cutoff_date AND is_closed = FALSE`.
3. Calls `close_day()` for each — idempotent if already closed.

### Scaling

- **More API replicas**: safe — advisory locks serialise per-store writes across replicas.
- **More stores**: advisory lock contention is per-store, so 300 independent stores have no lock contention with each other.
- **Higher write volume**: the single Postgres node becomes the bottleneck. Mitigation options (not implemented): read replicas for `GET` endpoints, partitioning `events` by `store_id`.
