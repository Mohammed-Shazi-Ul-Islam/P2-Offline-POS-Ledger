# DESIGN.md — Offline-First POS Ledger

## The Hard Core & Key Assumptions

P2 is not a CRUD API with a twist. The actual challenge is: **events arrive late, out of order, and duplicated, but the financial totals still have to be exactly right.**

Three assumptions shaped every decision:

1. **Terminals are unreliable.** A terminal may buffer events for hours during an outage, then dump them all at once. The server cannot assume arrival order = occurrence order.
2. **Financial correctness beats availability.** I'd rather return a 409 and reject a sketchy gift card redemption than allow a double-spend. A POS system's ledger is audited — silent data corruption is worse than a failed transaction.
3. **One Postgres node is fine for 24 hours.** Advisory locks, `ON CONFLICT`, and row-level locks are more than enough to handle multiple replicas writing to the same store. Kafka and distributed consensus would have eaten the entire build window.

The design is essentially deterministic event sourcing: an append-only log drives every read model, and the read models can be dropped and rebuilt to the same `SHA-256` hash. That property is what makes the system trustworthy.

---

## Component Diagram

```
  Terminals / Harness
        |
        | POST /events/batch  (at-least-once delivery)
        v
   [ nginx :8080 ]   <-- round-robin load balancer
    /           \
[api-1]       [api-2]        [day-close worker]
FastAPI        FastAPI        asyncio loop
Uvicorn        Uvicorn        checks every 60s
    \               \          /
     \_______________\________/
              |
        [ PostgreSQL 16 ]
           events (append-only)
           store_daily_totals
           day_adjustments
           parked_events
           gift_cards + gift_card_allowances
           loyalty_accounts + loyalty_point_events
```

All writes go through a single Postgres instance. Replicas don't talk to each other — Postgres is the coordination point.

---

## Data Model

**`events`** — the source of truth. Append-only; never updated or deleted. `event_id TEXT UNIQUE` deduplicates at-least-once delivery at the DB level. `seq BIGSERIAL` gives a stable replay order. Everything else is derived from this table.

**`parked_events`** — a temporary holding queue. When a `return` or `void` arrives before its parent `sale`, it goes here. The moment the parent sale arrives (same transaction), the resolver applies all parked children and deletes the rows. Rebuild truncates this table and re-parks as needed.

**`store_daily_totals`** — the main read model. One row per `(store_id, business_date)`. Updated atomically inside the same transaction as the event append using `INSERT … ON CONFLICT DO UPDATE SET col = col + delta`. No Python read-modify-write; arithmetic stays in Postgres.

**`day_adjustments`** — late-event ledger. If a financial event arrives for a business date that's already closed, the delta goes here (linked to its `event_id`) and is credited to the next open date. The closed day's row is never touched again.

**`gift_card_allowances`** — offline escrow. Before a terminal goes offline, the server pre-grants it a spending allowance. The grant is validated against the invariant at grant time; the terminal can then spend up to that amount without connectivity.

All monetary amounts — across every table and every Pydantic model — are stored as integer minor units (`BIGINT` in Postgres, `StrictInt` in Python). Floats are rejected at the API boundary to prevent rounding drift accumulating across millions of events.

---

## Consistency Model & Concurrency

**Why `UNIQUE(event_id)` + single-transaction batches beat distributed locks:**  
Every batch lands in one Postgres transaction. `INSERT … ON CONFLICT DO NOTHING RETURNING seq` tells us in one round-trip whether the event is new. If `seq` is null → duplicate → skip all side effects. No separate dedup table, no two-phase check-then-insert, no distributed coordination. The database uniqueness constraint is the lock. Postgres MVCC means concurrent readers hitting `/stores/{id}/totals` at 50 RPS never see a half-applied batch — they read the last fully-committed snapshot.

**Why `pg_advisory_xact_lock(hashtext(store_id))`:**  
Two replicas can receive a `sale` and its `return` simultaneously for the same store. Without coordination, one could try to apply the return before the sale row exists, park it, and then the other applies the sale — now no one resolves the parked return. The advisory lock serialises all writes for a given store. It's transaction-scoped (auto-released on commit/rollback), and both replicas acquire locks in sorted `store_id` order to prevent deadlock. No global lock, no cross-store contention.

**Why recording `day_close` in the event log makes rebuilds deterministic:**  
During rebuild, the system replays `events ORDER BY seq ASC`. If `day_close` events weren't in the log, the rebuild wouldn't know which days were closed at what point in the sequence, so late-event routing would produce wrong results. Because `day_close` is a first-class event, the rebuild function hits `_mark_day_closed()` at exactly the right sequence position, and the final `SHA-256` matches pre-rebuild every time.

---

## Gift Card Overspend Math

Variables: `B` = current balance, `L` = overspend limit, `A` = sum of active allowances.

**Grant invariant:** `A + new_allowance ≤ B + L`  
**Online cap:** `effective_online_balance = B − max(0, A − L)`

Concrete example: card has `B = $30`, `L = $5`, one active allowance `A = $20`.
- Online cap = `$30 − max(0, $20 − $5)` = `$30 − $15` = **$15 online**.
- Granting another allowance of `$16`: `$20 + $16 = $36 > $35` → **409 Conflict**.
- Worst case: the customer spends the full `$15` online AND the offline terminal spends its full `$20` allowance. On sync, balance drops to `-$5` — overspend is exactly `$5`, which never exceeds `L`.

**The trade-off I'm explicitly accepting:** a card only works offline at a terminal that holds a pre-granted allowance. If a customer walks into a different store that doesn't hold an allowance for their card, offline redemption fails. Online spend is also capped while allowances are outstanding — the card "looks" like it has less money until the terminal re-syncs. That's the right call: the alternative is allowing uncapped offline spend, which means uncapped financial exposure.

---

## Loyalty Convergence & Negative-Balance Policy

Balance = `SUM(delta_points)` over `loyalty_point_events` for the account. Each earn/burn produces one row with a signed delta; `event_id UNIQUE` deduplicates replays. Because addition is commutative, any arrival order converges to the same number.

Negative-balance policy: an offline burn can push balance below zero (the event is accepted to preserve convergence). A `NEGATIVE_BALANCE` flag is set, and all further **online** burns are blocked until earns bring the balance back to `≥ 0`. Offline burns are still accepted — blocking them would break convergence.

---

## Failure Modes & Handling

| Failure | What happens |
|---|---|
| Duplicate batch from terminal | `ON CONFLICT DO NOTHING` on `event_id`. All side-effects skipped. Returns `200 OK` with each event marked `"duplicate"` and the aggregate `duplicate` count — not a replay of the original response. Zero state change. |
| Replica crashes mid-batch | Postgres rolls back the transaction. The terminal retries; the second attempt is fully idempotent. |
| Late event after day close | `_route_financial_delta()` checks `is_closed`. Delta goes to `day_adjustments` on the next open date. Closed day untouched. |
| Offline double-spend on gift card | `SELECT … FOR UPDATE` on `gift_cards` row. First terminal to sync deducts. Second sees balance too low → flagged as overspend. `is_flagged = TRUE`, overspend amount recorded. |
| Two replicas racing to close the same day | `day_close` event_id is deterministic (`day_close:{store_id}:{date}`). Second replica's `INSERT` hits `ON CONFLICT DO NOTHING` → returns `already_closed=True`, zero writes. |

---

## What Was Deliberately Left Out

**Event log snapshotting:** Rebuild is O(n) in total event count. At ~10M events that gets slow. The fix is periodic snapshots: checkpoint the read model state at a known `seq`, replay only from there. Skipped because it's an operational concern, not a correctness concern, and the 24-hour window didn't allow for it.

**Kafka / CDC streaming:** Would let the day-close worker and read-model updater run as independent consumers. Adds broker infrastructure, consumer group management, and at-least-once delivery handling in another layer. Postgres advisory locks already solve the multi-replica coordination problem without a message broker.

**Multi-region active-active:** Would require CRDTs or vector clocks for all state, not just loyalty. Gift card balances and day totals have ordering semantics that don't compose easily across independent Postgres nodes. Skipped — not in scope for a single-DC deployment.

**Table partitioning on `events` by `business_date`:** Straightforward to add (Postgres declarative partitioning), would keep index sizes manageable at scale. Skipped for time, but the schema is written to support it without structural changes.

Postgres with advisory locks was the right call here. It enforces ordering, deduplication, and atomic read-model updates in one place with well-understood failure semantics. Adding distributed infrastructure would have shifted complexity from code to ops without solving the actual problem.
