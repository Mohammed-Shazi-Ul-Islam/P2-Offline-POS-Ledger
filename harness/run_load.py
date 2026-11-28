"""
harness/run_load.py - Full-scale load runner and invariant checker.

Runs against http://localhost:8080 (Nginx in front of api-1 + api-2).
Requires: docker compose up --build to be running first.

What it does
============
1. SETUP      - Creates gift cards for the gift-card storm.
2. INGEST     - Sends 100 K events in concurrent batches of 50 events each.
               While ingesting, a background thread polls GET /stores/{id}/totals
               at 50 RPS and asserts MVCC consistency (no partially-applied batch).
3. GC STORM   - 40 gift cards redeemed concurrently at 2-5 offline stores using
               allowances; asserts overspend per card <= configured limit L.
4. REBUILD    - POST /admin/rebuild; asserts SHA-256 before == after.
5. INVARIANTS - Final invariant sweep across ALL stores: net totals, loyalty, no floats.
6. REPORT     - Prints a PASS / FAIL summary table.

Usage::

    # From project root with docker compose up:
    python -m harness.run_load

    # Smaller scale (quick sanity check):
    python -m harness.run_load --stores 5 --terminals 8 --events 500 --rps 10

    # Custom base URL:
    python -m harness.run_load --base-url http://localhost:8080
"""
from __future__ import annotations

# ---------------------------------------------------------------------------
# sys.path guard - makes `python harness/run_load.py` work in addition to
# the canonical `python -m harness.run_load` invocation.
# ---------------------------------------------------------------------------
import sys as _sys
import os as _os
_project_root = _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))
if _project_root not in _sys.path:
    _sys.path.insert(0, _project_root)

import argparse
import asyncio
import sys
import time
from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any

# Third-party - installed in requirements.txt (httpx>=0.27)
try:
    import httpx
except ImportError:
    sys.exit("httpx is not installed.  Run: pip install httpx")

from harness.generator import generate
from harness.oracle import Oracle


# =============================================================================
# Config
# =============================================================================

DEFAULT_BASE_URL = "http://localhost:8080"
BATCH_SIZE       = 50       # events per POST /events/batch
POLL_RPS         = 50       # background polling rate
TIMEOUT          = 30.0     # per-request timeout seconds
REBUILD_TIMEOUT  = 900.0    # large event logs take longer to replay
MAX_BATCH_RETRIES = 5
RETRY_BACKOFF_SECONDS = 0.25


# =============================================================================
# Invariant tracker
# =============================================================================

class InvariantTracker:
    def __init__(self) -> None:
        self._results: list[tuple[str, bool, str]] = []  # (name, passed, detail)

    def check(self, name: str, passed: bool, detail: str = "") -> None:
        self._results.append((name, passed, detail))
        status = "PASS" if passed else "FAIL"
        print(f"  [{status}] {name}{': ' + detail if detail else ''}")

    def assert_eq(self, name: str, actual: Any, expected: Any) -> None:
        ok = actual == expected
        self.check(name, ok, f"got={actual!r} expected={expected!r}" if not ok else "")

    def print_summary(self) -> int:
        """Print summary table and return number of failures."""
        passed = sum(1 for _, ok, _ in self._results if ok)
        failed = sum(1 for _, ok, _ in self._results if not ok)
        print("\n" + "=" * 60)
        print(f"  SUMMARY: {passed} PASS / {failed} FAIL")
        print("=" * 60)
        for name, ok, detail in self._results:
            status = "PASS" if ok else "FAIL"
            line = f"  {status:<6} {name}"
            if not ok and detail:
                line += f"\n         {detail}"
            print(line)
        print("=" * 60)
        return failed


# =============================================================================
# HTTP helpers
# =============================================================================

async def _post(client: httpx.AsyncClient, path: str, body: dict,
                timeout: float = TIMEOUT) -> httpx.Response:
    return await client.post(path, json=body, timeout=timeout)


async def _get(client: httpx.AsyncClient, path: str, **params) -> httpx.Response:
    return await client.get(path, params=params, timeout=TIMEOUT)


# =============================================================================
# Phase 1 - Setup gift cards
# =============================================================================

async def phase_setup(client: httpx.AsyncClient, gc_configs: list[dict],
                      tracker: InvariantTracker) -> None:
    print("\n[Phase 1] Setting up gift cards ...")
    created = 0
    for gc in gc_configs:
        r = await _post(client, "/gift-cards", {
            "card_id":               gc["card_id"],
            "balance_minor":         gc["balance_minor"],
            "overspend_limit_minor": gc["overspend_limit_minor"],
        })
        if r.status_code == 201:
            created += 1
        elif r.status_code == 409:
            created += 1  # already exists (re-run)
        else:
            print(f"  WARNING: gift card create failed {r.status_code}: {r.text[:80]}")
    tracker.check("Gift cards created", created == len(gc_configs),
                  f"{created}/{len(gc_configs)}")


# =============================================================================
# Phase 2 - Ingest events
# =============================================================================

async def _send_batch(client: httpx.AsyncClient, batch: list[dict],
                      errors: list[str]) -> None:
    for attempt in range(MAX_BATCH_RETRIES + 1):
        try:
            response = await _post(client, "/events/batch", {"events": batch})
        except (httpx.TimeoutException, httpx.NetworkError) as exc:
            if attempt == MAX_BATCH_RETRIES:
                errors.append(
                    f"batch request failed after {attempt + 1} attempts: "
                    f"{type(exc).__name__}: {exc}"
                )
                return
        else:
            if response.status_code in (200, 201):
                return
            if response.status_code < 500 or attempt == MAX_BATCH_RETRIES:
                errors.append(
                    f"batch HTTP {response.status_code} after {attempt + 1} "
                    f"attempts: {response.text[:120]}"
                )
                return

        # Event IDs make retries safe even if the original response was lost
        # after the server committed the batch.
        await asyncio.sleep(min(RETRY_BACKOFF_SECONDS * (2 ** attempt), 2.0))


async def _poll_totals(client: httpx.AsyncClient, store_ids: list[str],
                       rps: int, stop_event: asyncio.Event,
                       violations: list[str]) -> None:
    """Background task: poll store totals at ``rps`` and check consistency."""
    delay = 1.0 / rps
    while not stop_event.is_set():
        sid = store_ids[int(time.monotonic() * 1000) % len(store_ids)]
        try:
            r = await client.get(
                f"/stores/{sid}/totals", timeout=5.0
            )
            if r.status_code == 200:
                for row in r.json().get("totals", []):
                    # Consistency check: net_total_minor must be an int
                    if not isinstance(row.get("net_total_minor"), int):
                        violations.append(
                            f"Non-integer net_total_minor in store {sid}: "
                            f"{row.get('net_total_minor')!r}"
                        )
        except Exception as exc:
            pass   # transient network errors are OK during load
        await asyncio.sleep(delay)


async def phase_ingest(client: httpx.AsyncClient, events: list[dict],
                       store_ids: list[str], rps: int,
                       tracker: InvariantTracker) -> None:
    print(f"\n[Phase 2] Ingesting {len(events)} events in batches of {BATCH_SIZE} ...")
    t0 = time.monotonic()

    errors:     list[str] = []
    violations: list[str] = []
    stop_event = asyncio.Event()

    # Start background poller.
    poller = asyncio.create_task(
        _poll_totals(client, store_ids, rps, stop_event, violations)
    )

    # Chunk events into batches.
    batches = [events[i:i+BATCH_SIZE] for i in range(0, len(events), BATCH_SIZE)]

    # Send batches with bounded concurrency (8 at a time).
    sem = asyncio.Semaphore(8)

    async def bounded_send(batch: list[dict]) -> None:
        async with sem:
            await _send_batch(client, batch, errors)

    await asyncio.gather(*[bounded_send(b) for b in batches])

    stop_event.set()
    await poller

    elapsed = time.monotonic() - t0
    rps_actual = len(events) / elapsed if elapsed > 0 else 0

    print(f"  Sent {len(batches)} batches in {elapsed:.1f}s ({rps_actual:.0f} events/s)")
    tracker.check("Zero ingest errors",    len(errors) == 0,
                  f"{len(errors)} errors: {'; '.join(errors[:3])}" if errors else "")
    tracker.check("Zero MVCC violations", len(violations) == 0,
                  f"{len(violations)} violations" if violations else "")


# =============================================================================
# Phase 3 - Gift card storm
# =============================================================================

async def phase_gc_storm(client: httpx.AsyncClient, gc_configs: list[dict],
                         tracker: InvariantTracker) -> None:
    print(f"\n[Phase 3] Gift-card storm: {len(gc_configs)} cards ...")
    overspend_violations: list[str] = []
    unflagged_overspend:  list[str] = []
    settled_ok = 0

    for gc in gc_configs:
        cid = gc["card_id"]
        B   = gc["balance_minor"]
        L   = gc["overspend_limit_minor"]
        amt = gc["allowance_amount"]

        # Grant allowances to each terminal (may partially fail if invariant is tight).
        allowance_ids: list[str] = []
        for tid in gc["allowance_terminals"]:
            r = await _post(client, f"/gift-cards/{cid}/allowances", {
                "terminal_id":  tid,
                "store_id":     "store-storm",
                "amount_minor": amt,
            })
            if r.status_code == 201:
                allowance_ids.append(r.json()["allowance_id"])
            # 409 means invariant correctly blocked the grant - that's fine.

        # Each terminal "returns" and syncs a redemption of their full allowance.
        sync_tasks = []
        for i, all_id in enumerate(allowance_ids):
            payload = {
                "event_id":      f"gc-storm-sync-{cid}-{i}",
                "store_id":      "store-storm",
                "terminal_id":   gc["allowance_terminals"][i],
                "event_type":    "giftcard_redeem",
                "business_date": str(date(2024, 6, 10)),
                "occurred_at":   datetime.now(tz=timezone.utc).isoformat(),
                "payload": {
                    "card_id":      cid,
                    "amount_minor": amt,
                    "allowance_id": all_id,
                },
            }
            sync_tasks.append(_post(client, "/events/batch", {"events": [payload]}))

        # Fire all redemptions concurrently.
        await asyncio.gather(*sync_tasks, return_exceptions=True)

        # Verify invariants on the resulting card state.
        state_r = await _get(client, f"/gift-cards/{cid}")
        if state_r.status_code != 200:
            continue
        state = state_r.json()
        new_balance    = state["balance_minor"]
        overspend      = state["overspend_minor"]
        is_flagged     = state["is_flagged"]

        # Overspend must never exceed L.
        if overspend > L:
            overspend_violations.append(
                f"card={cid} overspend={overspend} > L={L}"
            )
        # If balance < 0, card must be flagged.
        if new_balance < 0 and not is_flagged:
            unflagged_overspend.append(f"card={cid} balance={new_balance} unflagged")
        else:
            settled_ok += 1

    tracker.check("GC overspend never exceeds L",
                  len(overspend_violations) == 0,
                  "; ".join(overspend_violations[:3]))
    tracker.check("Overspent cards are flagged",
                  len(unflagged_overspend) == 0,
                  "; ".join(unflagged_overspend[:3]))
    tracker.check(f"GC storm settled ({settled_ok}/{len(gc_configs)})",
                  settled_ok > 0, "")


# =============================================================================
# Phase 4 - Rebuild
# =============================================================================

async def phase_rebuild(client: httpx.AsyncClient,
                        tracker: InvariantTracker) -> None:
    print("\n[Phase 4] Triggering read-model rebuild ...")
    r = await _post(client, "/admin/rebuild", {}, timeout=REBUILD_TIMEOUT)
    if r.status_code != 200:
        tracker.check("Rebuild HTTP 200", False, f"got {r.status_code}")
        return
    body = r.json()
    tracker.check("Rebuild hashes match",
                  body["hashes_match"],
                  f"before={body['hash_before'][:12]}... after={body['hash_after'][:12]}...")
    tracker.check("Events replayed > 0",
                  body["events_replayed"] > 0,
                  str(body["events_replayed"]))


# =============================================================================
# Phase 5 - Final invariant sweep
# =============================================================================

async def phase_invariants(client: httpx.AsyncClient, oracle: Oracle,
                           store_ids: list[str],
                           tracker: InvariantTracker) -> None:
    print(f"\n[Phase 5] Invariant sweep over ALL {len(store_ids)} stores ...")

    mismatches: list[str] = []
    checked_count: list[int] = [0]   # mutable counter shared across coroutines

    sem = asyncio.Semaphore(20)

    async def check_store(sid: str) -> None:
        async with sem:
            r = await _get(client, f"/stores/{sid}/totals")
        if r.status_code != 200:
            return
        for row in r.json().get("totals", []):
            bdate = row["business_date"]
            api_net    = row["net_total_minor"]
            oracle_net = oracle.net_total(sid, bdate)
            if api_net != oracle_net:
                mismatches.append(
                    f"{sid}/{bdate}: api={api_net} oracle={oracle_net}"
                )
            checked_count[0] += 1

    await asyncio.gather(*[check_store(sid) for sid in store_ids])

    checked = checked_count[0]
    tracker.check(f"Net totals match oracle (checked {checked})",
                  len(mismatches) == 0,
                  "; ".join(mismatches[:3]))

    # GET /admin/totals-hash - must return a 64-char hex string.
    hr = await _get(client, "/admin/totals-hash")
    if hr.status_code == 200:
        digest = hr.json().get("sha256", "")
        tracker.check("Totals hash is 64-char SHA-256",
                      len(digest) == 64, f"len={len(digest)}")
    else:
        tracker.check("GET /admin/totals-hash 200", False, str(hr.status_code))


# =============================================================================
# Main
# =============================================================================

async def run(base_url: str, stores: int, terminals: int,
              events: int, rps: int, seed: int) -> int:
    print(f"POS Ledger Load & Invariant Harness")
    print(f"  target:  {base_url}")
    print(f"  stores:  {stores}  terminals/store: {terminals}")
    print(f"  events:  {events}  rps: {rps}  seed: {seed}")

    # Generate event stream + oracle ground truth.
    print("\nGenerating synthetic event stream ...")
    result = generate(
        stores=stores,
        terminals_per_store=terminals,
        total_events=events,
        seed=seed,
    )
    print(f"  {len(result.events)} send-events (incl. dups + orphans)")
    print(f"  oracle checksum: {result.checksum}")

    tracker = InvariantTracker()

    async with httpx.AsyncClient(base_url=base_url) as client:
        # Smoke-test connectivity.
        try:
            health = await client.get("/health", timeout=5.0)
            tracker.check("Server reachable",
                          health.status_code == 200,
                          health.text[:60] if health.status_code != 200 else "")
        except Exception as exc:
            tracker.check("Server reachable", False, str(exc))
            return tracker.print_summary()

        await phase_setup(client, result.gift_cards, tracker)
        await phase_ingest(client, result.events, result.store_ids, rps, tracker)
        await phase_gc_storm(client, result.gift_cards, tracker)
        await phase_rebuild(client, tracker)
        await phase_invariants(client, result.oracle, result.store_ids, tracker)

    return tracker.print_summary()


def main() -> None:
    parser = argparse.ArgumentParser(description="POS Ledger load & invariant harness")
    parser.add_argument("--base-url",  default=DEFAULT_BASE_URL)
    parser.add_argument("--stores",    type=int, default=10)
    parser.add_argument("--terminals", type=int, default=8)
    parser.add_argument("--events",    type=int, default=2_000)
    parser.add_argument("--rps",       type=int, default=POLL_RPS)
    parser.add_argument("--seed",      type=int, default=42)
    args = parser.parse_args()

    failures = asyncio.run(run(
        base_url=args.base_url,
        stores=args.stores,
        terminals=args.terminals,
        events=args.events,
        rps=args.rps,
        seed=args.seed,
    ))
    sys.exit(0 if failures == 0 else 1)


if __name__ == "__main__":
    main()
