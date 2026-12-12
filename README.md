# Offline-First POS Ledger

> **A multi-replica, event-sourced Point-of-Sale ledger built with FastAPI and PostgreSQL 16 — engineered for exact financial correctness across disconnected terminals, out-of-order syncs, and concurrent replicas.**

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.111%2B-009688?style=flat-square&logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![Nginx](https://img.shields.io/badge/Nginx-Load%20Balanced-009639?style=flat-square&logo=nginx&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)

---

## Table of Contents

- [The Problem](#the-problem)
- [How This Ledger Solves It](#how-this-ledger-solves-it)
- [Architecture](#architecture)
- [Quickstart](#quickstart)
- [API Reference](#api-reference)
- [Testing & Verification](#testing--verification)
- [Project Structure](#project-structure)
- [Deep Dive](#deep-dive)

---

## The Problem

Retail POS terminals operate in real-world store environments where network connectivity can drop at any moment. During an outage, terminals buffer sales, returns, voids, gift card redemptions, and loyalty transactions locally — then flush everything in batches once connectivity returns.

That reality introduces hard distributed-systems and accounting challenges:

- **Duplicate deliveries:** Terminals retry failed or timed-out uploads, meaning the same financial event can arrive multiple times.
- **Out-of-order arrivals:** A `return` or `void` from one terminal can reach the server before the parent `sale` has finished syncing from another.
- **Late arrivals after day close:** Offline batches can arrive hours after a store's business day has been closed and audited, requiring clean accounting without mutating closed historical records.
- **Offline gift card exposure:** Terminals need to accept gift cards while disconnected without opening the door to unbounded double-spending across online and offline channels.
- **Order-independent loyalty balances:** Points earned and burned across multiple terminals must converge to the exact same balance regardless of sync order.
- **Auditability & verifiability:** Finance and operations teams need cryptographic proof that aggregated daily totals match the immutable event log 1:1.

---

## How This Ledger Solves It

Built around **deterministic event sourcing** and **PostgreSQL ACID transactions**, every state change flows through an append-only event log (`events`) into atomic, rebuildable read models:

| Capability | Mechanism | Guarantee |
|---|---|---|
| **Exact Integer Money** | `BIGINT` minor units in Postgres + `StrictInt` in Pydantic | Zero floating-point rounding drift; floats are rejected (`422`) at the API boundary |
| **Idempotent Batch Ingestion** | `UNIQUE(event_id)` with `INSERT … ON CONFLICT DO NOTHING` | Safe at-least-once delivery across retries; duplicates become zero-side-effect no-ops |
| **Concurrent Multi-Replica Safety** | Per-store `pg_advisory_xact_lock(hashtext(store_id))` | Serializes writes per store across replicas while preserving full cross-store parallelism |
| **Out-of-Order Resolution** | `parked_events` queue resolved inside the parent `sale` transaction | Orphan returns and voids wait cleanly and apply automatically the instant their parent sale lands |
| **Immutable Closed Business Days** | Automated `02:00 UTC` day-close worker + `day_adjustments` table | Closed days are never mutated; late events automatically book adjustments to the next open business day |
| **Bounded Offline Gift Card Escrow** | Grant invariant $A + x \le B + L$ & online cap $B - \max(0, A - L)$ | Terminals spend pre-granted allowances offline while capping worst-case exposure strictly to $L$ |
| **Convergent Loyalty Accounting** | Commutative signed `SUM(delta_points)` + `NEGATIVE_BALANCE` policy | Balances converge identically regardless of arrival order, automatically flagging & gating online burns |
| **Cryptographic Rebuild Verification** | `POST /admin/rebuild` + `GET /admin/totals-hash` | Drops and replays all read models from `events` in `seq ASC` order with matching `SHA-256` digests |

---

## Architecture

```mermaid
flowchart LR
    T["POS Terminals / Load Harness"] -->|"POST /events/batch (at-least-once)"| N["Nginx :8080 (Round-Robin)"]
    N --> A1["FastAPI Replica (api-1)"]
    N --> A2["FastAPI Replica (api-2)"]
    W["Day-Close Worker (02:00 UTC cutoff)"] --> DB
    A1 --> DB[("PostgreSQL 16")]
    A2 --> DB
```

### Core Storage Model

- **`events`** — Append-only source of truth (`seq BIGSERIAL`, `event_id UNIQUE`). Records sales, returns, voids, gift card redemptions, loyalty events, and `day_close` markers.
- **`store_daily_totals`** — Denormalized daily read model per `(store_id, business_date)`, updated atomically in the same transaction as event ingestion.
- **`parked_events`** — Temporary holding table for orphan `return` and `void` events awaiting their parent `sale`.
- **`day_adjustments`** — Audit ledger routing post-close financial deltas into the next open business day.
- **`gift_cards` & `gift_card_allowances`** — Authoritative balances, overspend limits, and pre-granted offline terminal allowances.
- **`loyalty_accounts`, `loyalty_point_events`, & `loyalty_flags`** — Immutable point-delta log and policy flag tracking.

---

## Quickstart

### 1. Start the Full Stack

```bash
docker compose up --build
```

This boots PostgreSQL 16 (automatically applying [`app/db/schema.sql`](app/db/schema.sql)), two FastAPI replicas (`api-1` and `api-2`), the Nginx round-robin load balancer on **`:8080`**, and the automated day-close worker.

### 2. Verify Health & Interactive Docs

```bash
curl http://localhost:8080/health
```

```json
{
  "status": "ok",
  "replica": "api-1",
  "db": "ok",
  "db_name": "posdb",
  "pg_version": "PostgreSQL 16..."
}
```

Interactive OpenAPI documentation is available at `http://localhost:8080/docs`.

---

## API Reference

> All monetary fields (`amount_minor`, `balance_minor`, `overspend_limit_minor`) and `points` fields accept **strict integers only** (e.g., cents).

### Ingestion & Store Totals

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/events/batch` | Atomically ingest 1–1,000 events (`sale`, `return`, `void`, `giftcard_redeem`, `loyalty_earn`, `loyalty_burn`) |
| `GET` | `/stores/{store_id}/totals` | Query `store_daily_totals` under MVCC snapshot isolation (optional `?business_date=YYYY-MM-DD`) |

<details>
<summary>Example: Ingest a Sale Event</summary>

```bash
curl -X POST http://localhost:8080/events/batch \
  -H "Content-Type: application/json" \
  -d '{
    "events": [{
      "event_id": "sale-001",
      "store_id": "store-A",
      "terminal_id": "t-01",
      "event_type": "sale",
      "business_date": "2025-11-20",
      "occurred_at": "2025-11-20T10:00:00Z",
      "payload": {"amount_minor": 2500}
    }]
  }'
```

Response:
```json
{
  "results": [{"event_id": "sale-001", "status": "applied", "seq": 1}],
  "applied": 1,
  "duplicate": 0,
  "parked": 0
}
```

Per-event statuses: `applied` | `duplicate` | `parked` | `blocked_negative_balance`.

</details>

### Gift Cards

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/gift-cards` | Create a card with `card_id`, `balance_minor`, and `overspend_limit_minor` |
| `GET` | `/gift-cards/{card_id}` | Inspect balance, active offline allowances, and overspend status |
| `POST` | `/gift-cards/{card_id}/allowances` | Grant an offline terminal allowance (enforces $A + x \le B + L$; returns `409` otherwise) |
| `POST` | `/gift-cards/{card_id}/redeem-online` | Idempotent online redemption (enforces $y \le B - \max(0, A - L)$) |

### Loyalty

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/loyalty/{account_id}` | Retrieve `balance_points`, `store_id`, and active policy flags (e.g., `NEGATIVE_BALANCE`) |

`loyalty_earn` and `loyalty_burn` events flow through `POST /events/batch`.

### Operations & Audit

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/admin/stores/{store_id}/close-day` | Idempotently close a store's business day (`{"business_date": "YYYY-MM-DD"}`) |
| `GET` | `/admin/totals-hash` | Compute canonical `SHA-256` digest over `store_daily_totals` ordered by `(store_id, business_date)` |
| `POST` | `/admin/rebuild` | Truncate read models, replay `events` in `seq ASC` order, and verify `hash_before == hash_after` |
| `GET` | `/health` | Replica identity and live PostgreSQL connectivity probe |

---

## Testing & Verification

### Unit & Property-Based Tests (No Docker Required)

```bash
pip install -r requirements.txt
pytest tests/ -m "not integration" -v
```

### Integration Tests (With Docker Stack Running)

```bash
pytest tests/ -m integration -v
```

### Standalone Black-Box Load & Invariant Harness

The [`harness/`](harness/README.md) package shares zero imports with `app/` and validates the running stack exclusively over HTTP against an independent in-memory `Oracle`:

```bash
# Quick smoke validation (10 stores, 2,000 events)
python -m harness.run_load --stores 10 --events 2000

# Full-scale simulation (300 stores, 100,000 events, 12% duplicates, 3% orphan returns)
python -m harness.run_load --stores 300 --events 100000
```

The harness verifies zero HTTP errors under concurrent reads/writes, strict gift card overspend bounds, cryptographic `SHA-256` hash parity across a full read-model rebuild, and exact store-day total parity against the reference oracle.

---

## Project Structure

```text
.
├── app/
│   ├── db/
│   │   ├── connection.py       # Async psycopg3 connection pool lifecycle
│   │   └── schema.sql          # PostgreSQL 16 schema (auto-applied on boot)
│   ├── models/
│   │   └── events.py           # StrictInt Pydantic schemas & discriminated unions
│   ├── routers/
│   │   ├── admin.py            # Day-close, totals-hash, and read-model rebuild API
│   │   ├── events.py           # Batch ingestion and MVCC store totals queries
│   │   ├── gift_cards.py       # Card creation, offline allowances, online redemption
│   │   └── loyalty.py          # Loyalty wallet balances & policy flags
│   ├── services/
│   │   ├── day_close.py        # Business-day closing & late-event routing
│   │   ├── gift_card.py        # Escrow invariants & row-locked redemptions
│   │   ├── ingest.py           # Transactional batch ingestion & orphan resolution
│   │   ├── loyalty.py          # Convergent delta accounting & negative-balance flags
│   │   └── rebuild.py          # Deterministic replay & SHA-256 verification
│   ├── worker/
│   │   └── day_close.py        # Automated 02:00 UTC day-close background worker
│   └── main.py                 # FastAPI application entrypoint & /health probe
├── harness/
│   ├── generator.py            # Synthetic multi-store POS traffic generator
│   ├── oracle.py               # Independent reference projector for invariant checks
│   └── run_load.py             # End-to-end 5-phase load & invariant verification CLI
├── tests/                      # Unit, Hypothesis property-based, and integration tests
├── docker-compose.yml          # Multi-replica Postgres + FastAPI + Nginx + Worker stack
├── Dockerfile                  # Python 3.11 FastAPI container image
├── nginx.conf                  # Round-robin upstream load balancer config
├── DESIGN.md                   # Detailed architecture & mathematical invariants
└── requirements.txt            # Runtime and test dependencies
```

---

## Deep Dive

For full architectural rationale, concurrency proofs, failure-mode tables, and mathematical derivations, see [`DESIGN.md`](DESIGN.md) and [`harness/README.md`](harness/README.md).
