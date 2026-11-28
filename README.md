# P2 — Offline-First POS Ledger

Multi-replica FastAPI + PostgreSQL service that accepts batched POS events from offline terminals, enforces financial integrity under concurrency, and can drop and rebuild its entire read model from an append-only event log with a matching SHA-256 hash.

---

## Quickstart

```bash
docker compose up --build
```

Starts Postgres, two FastAPI replicas (api-1 on :8001, api-2 on :8002), nginx round-robin on **:8080**, and the day-close worker. Schema is applied automatically on first boot.

```bash
curl http://localhost:8080/health
# {"status":"ok","version":"0.5.0"}
```

### Run pure unit tests (no Docker needed)

```bash
pip install -r requirements.txt
pytest tests/ -m "not integration" -v
# 88 passed
```

### Run integration tests (stack must be up)

```bash
pytest tests/ -m integration -v
```

### Run the load harness

```bash
# Quick smoke (10 stores, 2000 events, ~30s)
python -m harness.run_load --stores 10 --events 2000

# Full-scale (300 stores, 100K events, 12% dups, 3% orphan returns)
python -m harness.run_load --stores 300 --events 100000
```

The harness is completely standalone — no imports from `app/`. It hits `http://localhost:8080` and prints a PASS/FAIL table covering ingest correctness, gift card escrow invariants, and rebuild hash consistency.

---

## API Endpoints

### Ingest

| Method | Path | Description |
|---|---|---|
| `POST` | `/events/batch` | Ingest a batch of events (sale, return, void, giftcard_redeem, loyalty_earn, loyalty_burn) |

```bash
curl -X POST http://localhost:8080/events/batch \
  -H "Content-Type: application/json" \
  -d '{
    "events": [{
      "event_id": "sale-001", "store_id": "store-A", "terminal_id": "t-01",
      "event_type": "sale", "business_date": "2025-11-20",
      "occurred_at": "2025-11-20T10:00:00Z",
      "payload": {"amount_minor": 2500}
    }]
  }'
# {"results":[{"event_id":"sale-001","status":"applied","seq":1}],"applied":1,"duplicate":0,"parked":0}
```

Statuses: `applied` / `duplicate` (idempotent no-op) / `parked` (orphan waiting for parent sale).  
**All `amount_minor` and `points` fields are integers. Floats are rejected with 422.**

### Gift Cards

| Method | Path | Description |
|---|---|---|
| `POST` | `/gift-cards` | Create card with `card_id`, `balance_minor`, `overspend_limit_minor` |
| `POST` | `/gift-cards/{card_id}/allowances` | Grant offline allowance to a terminal before disconnection |
| `POST` | `/gift-cards/{card_id}/redeem-online` | Online redemption with `event_id` idempotency |
| `GET` | `/gift-cards/{card_id}` | Balance, active allowances, overspend flag |

Grant returns 409 if `A + x > B + L`. Redeem returns 409 if `y > B − max(0, A − L)`. See DESIGN.md for the math.

### Loyalty

| Method | Path | Description |
|---|---|---|
| `GET` | `/loyalty/{account_id}` | Balance and negative-flag status |

Earn/burn events go through `POST /events/batch`.

### Admin

| Method | Path | Description |
|---|---|---|
| `POST` | `/stores/{store_id}/close-day` | Manually close a business day (body: `{"business_date": "2025-11-20"}`) |
| `GET` | `/admin/totals-hash` | SHA-256 of `store_daily_totals` ordered by `(store_id, business_date)` |
| `POST` | `/admin/rebuild` | Truncate read models → replay all events → return `{hash_before, hash_after, hashes_match, events_replayed}` |

---

## Known Limits

**Rebuild time is O(events).** `POST /admin/rebuild` replays the entire `events` table. At a few hundred thousand events it's fast (seconds). Past ~5M events it starts to hurt. No periodic snapshots are implemented — see "What I'd do next."

**Single Postgres instance.** All writes serialise through one node. Advisory locks make multi-replica correctness easy, but throughput is bounded by what one Postgres instance can handle. For the scale in the harness (100K events, 300 stores) it's fine. At 10× that, table partitioning and connection pooling (PgBouncer) become necessary.

**Day-close worker is a simple asyncio loop.** It polls every 60 seconds and closes any store-days past the 02:00 cutoff. It doesn't retry on partial failure beyond the next poll cycle. A proper cron scheduler or pg_cron would be more reliable in production.

**Gift card offline window is bounded by pre-granted allowances.** A terminal that goes offline without a pre-granted allowance cannot process gift card redemptions. This is intentional (see DESIGN.md) but it means allowance management has to be part of the operational workflow before each potential outage.

---

## What I'd Do Next With Another Week

**Periodic event log snapshots.** Checkpoint the read model state at a known `seq` and store it. Rebuild then replays only from the snapshot forward — O(events since last snapshot) instead of O(total events). Necessary for any deployment expecting more than a few million events.

**Partition `events` by `business_date`.** PostgreSQL declarative range partitioning. Keeps per-day index sizes small, makes old-data archival easy (`DETACH PARTITION`), and speeds up date-ranged queries significantly. The schema is already structured to support this without breaking changes.

**Prometheus metrics.** Expose a `/metrics` endpoint: ingest throughput (events/s, batches/s), duplicate rate, parked event queue depth, day-close latency, rebuild duration. Without metrics it's impossible to know when the system is degrading before customers notice.

**PgBouncer in front of Postgres.** Each Uvicorn worker opens its own psycopg connection pool. Under high concurrency that blows past Postgres's `max_connections`. PgBouncer in transaction mode multiplexes cleanly and is a 10-line addition to `docker-compose.yml`.

**Formal gift card allowance expiry.** Right now allowances stay `ACTIVE` indefinitely. In practice a terminal that's been offline for 30 days should have its allowances expired and balance restored. Needs a background job and a policy decision on what "expired" means for the customer.
