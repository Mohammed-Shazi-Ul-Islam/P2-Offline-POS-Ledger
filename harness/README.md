# Harness

> **Completely separate from `app/`.** This directory is never imported by the API or worker.

The harness is a black-box validation and load toolset.  It talks to the system exclusively through its public HTTP API (via Nginx on port 8080).

## Planned modules (implemented in later tasks)

| File | Purpose |
|---|---|
| `generator.py` | Generates realistic synthetic POS event streams (sales, returns, voids, gift-card ops, loyalty). |
| `terminal.py` | Mock terminal: simulates offline disconnection, local event buffering, and batch sync on reconnect. |
| `load.py` | Concurrent load script — fires batches at 50 RPS across N simulated terminals. |
| `checker.py` | Invariant checker — queries the read-model endpoints and asserts: net totals match event-log replay, no float values, no duplicate event_ids, gift-card balances never go negative beyond allowance, loyalty convergence property holds. |

## Running (future)

```bash
# From the project root with docker-compose up running:
python -m harness.load --stores 5 --terminals 10 --rps 50 --duration 120
python -m harness.checker --stores 5
```
