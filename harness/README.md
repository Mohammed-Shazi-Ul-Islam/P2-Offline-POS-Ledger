# Harness

> **Completely separate from `app/`.** This directory is never imported by the API or worker.

The harness is a black-box validation and load toolset. It talks to the system exclusively through its public HTTP API (via Nginx on port 8080).

## Modules

| File | Purpose |
|---|---|
| `generator.py` | Generates realistic synthetic POS event streams (sales, returns, voids, gift-card ops, loyalty). Computes the ground-truth `Oracle` state so the invariant checker can compare API responses against expected values. |
| `oracle.py` | In-memory deterministic event projector — same projection rules as the ingest pipeline. Supports deduplication, orphan parking, loyalty convergence, and daily net-total queries. |
| `run_load.py` | Full-scale load runner and invariant checker. Runs all 5 phases: gift-card setup, event ingest, gift-card storm, read-model rebuild, and final invariant sweep across every store-day. |

## Running

> **Prerequisite:** `docker compose up --build` must be running and healthy.

```bash
# From the project root:

# Quick smoke test (10 stores, 2 000 events, ~30 s)
python -m harness.run_load --stores 10 --events 2000

# Full-scale run (300 stores, 100 K events, 12 % dups, 3 % orphan returns)
python -m harness.run_load --stores 300 --events 100000

# Custom flags
python -m harness.run_load --stores 5 --terminals 8 --events 500 --rps 10 --seed 7
```

You can also run the generator standalone to inspect the synthetic stream:

```bash
python -m harness.generator --stores 5 --terminals 8 --events 1000 --seed 42
```

## What the load runner checks

| Phase | What is verified |
|---|---|
| **1 — Setup** | All gift cards created (or already exist on re-run). |
| **2 — Ingest** | Zero HTTP errors; no non-integer `net_total_minor` values seen during concurrent polling. |
| **3 — GC Storm** | Overspend per card ≤ configured limit `L`; negative-balance cards are flagged. |
| **4 — Rebuild** | `POST /admin/rebuild` returns `hashes_match = true` and `events_replayed > 0`. |
| **5 — Invariants** | Net totals for **every** store-day match the oracle; `/admin/totals-hash` returns a 64-char SHA-256. |
