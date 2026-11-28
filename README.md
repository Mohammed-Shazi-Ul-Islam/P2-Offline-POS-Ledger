# P2 — Offline-First POS Ledger

A multi-replica FastAPI service with PostgreSQL 16 that reliably ingests POS events from offline terminals, enforces financial integrity, and supports full read-model rebuild from an append-only event log.

---

## Quick Start

```bash
docker compose up --build
```

The stack starts:

| Service | Port | Description |
|---|---|---|
| nginx | **8080** | Load-balancer (round-robin over api-1 and api-2) |
| api-1 | 8001 | FastAPI replica 1 |
| api-2 | 8002 | FastAPI replica 2 |
| postgres | 5432 | PostgreSQL 16 |
| worker | — | Day-close loop (closes business days at 02:00) |

```bash
curl http://localhost:8080/health
# {"status":"ok","version":"0.5.0"}
```

---

## API Reference

### Events

#### Ingest a batch of events
```bash
curl -X POST http://localhost:8080/events/batch \
  -H "Content-Type: application/json" \
  -d '{
    "events": [
      {
        "event_id": "sale-001",
        "store_id": "store-A",
        "terminal_id": "term-01",
        "event_type": "sale",
        "business_date": "2025-11-20",
        "occurred_at": "2025-11-20T10:00:00Z",
        "payload": {"amount_minor": 2500}
      },
      {
        "event_id": "return-001",
        "store_id": "store-A",
        "terminal_id": "term-01",
        "event_type": "return",
        "business_date": "2025-11-20",
        "occurred_at": "2025-11-20T10:05:00Z",
        "payload": {"amount_minor": 500, "parent_sale_id": "sale-001"}
      }
    ]
  }'
# {"results":[{"event_id":"sale-001","status":"applied","seq":1},
#             {"event_id":"return-001","status":"applied","seq":2}],
#  "applied":2,"duplicate":0,"parked":0}
```

**Event types:** `sale`, `return`, `void`, `giftcard_redeem`, `loyalty_earn`, `loyalty_burn`

**Per-event status:**
- `applied` — processed and written to read models
- `duplicate` — `event_id` already exists; no-op (idempotent)
- `parked` — orphan return/void held until parent sale arrives

> **All money values are integers (minor units / cents). Floats are rejected with 422.**

---

### Gift Cards

#### Create a gift card
```bash
curl -X POST http://localhost:8080/giftcards \
  -H "Content-Type: application/json" \
  -d '{"card_id": "gc-001", "balance_minor": 3000, "overspend_limit_minor": 500}'
```

#### Grant an offline allowance (before terminal disconnects)
```bash
curl -X POST http://localhost:8080/giftcards/gc-001/allowances \
  -H "Content-Type: application/json" \
  -d '{"allowance_id": "allow-001", "terminal_id": "term-01", "store_id": "store-A", "amount_minor": 1000}'
# 409 if A + x > B + L (invariant violation)
```

#### Redeem online
```bash
curl -X POST http://localhost:8080/giftcards/gc-001/redeem-online \
  -H "Content-Type: application/json" \
  -d '{"event_id": "gc-redeem-001", "amount_minor": 2000}'
# 409 if y > B − max(0, A − L)
```

#### Get balance + active allowances
```bash
curl http://localhost:8080/giftcards/gc-001
# {"card_id":"gc-001","balance_minor":1000,"active_allowances":[],"is_flagged":false,"overspend_minor":0}
```

---

### Loyalty

#### Get loyalty balance
```bash
curl http://localhost:8080/loyalty/account-123
# {"account_id":"account-123","balance_points":150,"has_negative_flag":false}
```

Earn / burn events are submitted via `POST /events/batch` with `event_type: "loyalty_earn"` or `"loyalty_burn"`.

---

### Admin

#### Close a business day manually
```bash
curl -X POST http://localhost:8080/stores/store-A/close-day \
  -H "Content-Type: application/json" \
  -d '{"business_date": "2025-11-20"}'
# {"store_id":"store-A","business_date":"2025-11-20","already_closed":false,...}
```

#### Get read-model SHA-256 hash
```bash
curl http://localhost:8080/admin/totals-hash
# {"hash":"a3f2..."}
```

#### Rebuild read models from event log
```bash
curl -X POST http://localhost:8080/admin/rebuild
# {"before_hash":"a3f2...","after_hash":"a3f2...","match":true,"events_replayed":10234}
```

---

## Running Tests

### Pure unit tests (no Docker required)

```bash
# Install test dependencies (once)
pip install -r requirements.txt

pytest tests/ -m "not integration" -v
# 88 passed in ~28s
```

### Integration tests (requires running stack)

```bash
docker compose up --build -d
pytest tests/ -m integration -v
```

### Full test suite

```bash
pytest tests/ -v
```

---

## Load Harness

The `harness/` directory contains standalone scripts for large-scale load and invariant testing. They hit `http://localhost:8080` directly and **do not import from `app/`**.

```bash
# Start the stack first
docker compose up --build -d

# Quick smoke test (10 stores, 2000 events)
python harness/run_load.py --stores 10 --events 2000

# Full-scale test (300 stores, 100K events, ~5-10 min)
python harness/run_load.py --stores 300 --events 100000

# Generate events only (inspect the dataset)
python harness/generator.py --stores 5 --events 500
```

The harness reports a PASS/FAIL table covering:

- Ingest throughput & duplicate handling
- Gift card escrow invariant (concurrent redemptions)
- Rebuild hash consistency (`before == after`)
- Store total invariant sweep (net total = sum of non-duplicate sales − returns − voids)

---

## Project Structure

```
.
├── app/
│   ├── db/
│   │   ├── schema.sql          # PostgreSQL schema (idempotent CREATE IF NOT EXISTS)
│   │   └── connection.py       # psycopg3 connection pool
│   ├── models/
│   │   └── events.py           # Pydantic models with StrictInt money fields
│   ├── routers/
│   │   ├── events.py           # POST /events/batch
│   │   ├── gift_cards.py       # Gift card endpoints
│   │   ├── loyalty.py          # GET /loyalty/{account_id}
│   │   └── admin.py            # Day-close, rebuild, totals-hash
│   ├── services/
│   │   ├── ingest.py           # Core batch ingest pipeline
│   │   ├── day_close.py        # Business day close service
│   │   ├── gift_card.py        # Gift card domain logic
│   │   ├── loyalty.py          # Loyalty earn/burn with CRDT convergence
│   │   └── rebuild.py          # Read-model rebuild service
│   ├── worker/
│   │   └── day_close.py        # Automated 02:00 day-close loop
│   └── main.py                 # FastAPI app factory
├── harness/
│   ├── oracle.py               # In-memory reference implementation
│   ├── generator.py            # 100K event generator with duplicates & orphans
│   └── run_load.py             # Concurrent load + invariant checker
├── tests/
│   ├── conftest.py
│   ├── test_ingest.py          # Money validation, discriminated union, Hypothesis
│   ├── test_day_close.py       # Cutoff date, CloseDayResult
│   ├── test_gift_card.py       # Invariant math, domain exceptions
│   ├── test_loyalty.py         # Convergence math, hash determinism
│   └── test_property.py        # Oracle unit + Hypothesis property tests
├── Dockerfile
├── docker-compose.yml
├── nginx.conf
├── requirements.txt
├── pytest.ini
├── DESIGN.md                   # Architecture & design decisions
└── .gitignore
```

---

## Design Highlights

| Concern | Solution |
|---|---|
| Offline duplicates | `event_id UNIQUE` + `ON CONFLICT DO NOTHING` |
| Multi-replica races | `pg_advisory_xact_lock(hashtext(store_id))` per store |
| Late events on closed days | `_route_financial_delta()` → `day_adjustments` on next open date |
| Gift card overspend | Escrow invariant: `A + x ≤ B + L`; online cap: `B − max(0, A − L)` |
| Loyalty order-independence | Sum of unique signed deltas (CRDT) |
| Auditability | Append-only `events` table; full rebuild verifiable via SHA-256 |

See [DESIGN.md](./DESIGN.md) for the full architecture document.
