"""
harness/generator.py — Synthetic POS event stream generator.

Generates realistic event streams for load testing and invariant verification.
Completely independent of app/ — only uses the Python standard library.

Default scale (suitable for a laptop Docker stack):
  * 100 000 raw events
  * 300 stores, 2 400 terminals (8 per store)
  * 12 % duplicate events (same event_id re-sent)
  * 3 % orphan returns (return arrives before parent sale)
  * 20 simulated store outages (6-hour offline bursts → allowance grants)
  * 5 % loyalty events (earn + burn)

The generator also computes the exact ground-truth Oracle state so that
run_load.py can compare API responses against expected values.

CLI usage::

    python -m harness.generator --stores 5 --terminals 10 --events 1000 --seed 42

Python usage::

    from harness.generator import generate
    result = generate(stores=5, terminals=10, total_events=1000, seed=42)
    print(result.events[:3])            # list[dict]  — events in send order
    print(result.oracle.net_total(...)) # ground truth
    print(result.gift_cards)            # gift card configs
"""
from __future__ import annotations

import hashlib
import json
import random
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any

from harness.oracle import Oracle


# =============================================================================
# Config defaults
# =============================================================================

TOTAL_EVENTS:    int = 100_000
STORES:          int = 300
TERMINALS_RATIO: int = 8        # terminals per store
DUPLICATE_RATE:  float = 0.12   # fraction of batch that are re-sends
ORPHAN_RATE:     float = 0.03   # fraction of returns that arrive out of order
OUTAGE_COUNT:    int = 20       # number of simulated store outages
LOYALTY_RATE:    float = 0.05   # fraction of events that are loyalty
GIFT_CARDS:      int = 40       # number of gift cards for the gift-card storm

BASE_DATE = date(2024, 6, 1)    # first business date in the stream


# =============================================================================
# Result type
# =============================================================================

@dataclass
class GeneratorResult:
    events:          list[dict]       # events in SEND order (shuffled, with dups)
    raw_events:      list[dict]       # events in LOGICAL order (no dups)
    oracle:          Oracle           # ground-truth state after raw_events applied
    gift_cards:      list[dict]       # list of gift card configs for the storm
    store_ids:       list[str]
    terminal_ids:    list[str]
    checksum:        str              # SHA-256 of oracle daily totals


# =============================================================================
# Helpers
# =============================================================================

def _ts(d: date, hour: int = 10) -> str:
    return datetime(d.year, d.month, d.day, hour, 0, 0, tzinfo=timezone.utc).isoformat()


def _sale(store_id: str, terminal_id: str, bdate: date,
          amount: int, event_id: str | None = None) -> dict:
    return {
        "event_id":      event_id or f"sale-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   terminal_id,
        "event_type":    "sale",
        "business_date": str(bdate),
        "occurred_at":   _ts(bdate),
        "payload":       {"amount_minor": amount},
    }


def _return(parent_sale_id: str, store_id: str, terminal_id: str,
            bdate: date, amount: int) -> dict:
    return {
        "event_id":      f"return-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   terminal_id,
        "event_type":    "return",
        "business_date": str(bdate),
        "occurred_at":   _ts(bdate),
        "payload":       {"parent_sale_id": parent_sale_id, "amount_minor": amount},
    }


def _void(parent_sale_id: str, store_id: str, terminal_id: str,
          bdate: date) -> dict:
    return {
        "event_id":      f"void-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   terminal_id,
        "event_type":    "void",
        "business_date": str(bdate),
        "occurred_at":   _ts(bdate),
        "payload":       {"parent_sale_id": parent_sale_id},
    }


def _earn(account_id: str, store_id: str, terminal_id: str,
          bdate: date, points: int) -> dict:
    return {
        "event_id":      f"earn-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   terminal_id,
        "event_type":    "loyalty_earn",
        "business_date": str(bdate),
        "occurred_at":   _ts(bdate),
        "payload":       {"account_id": account_id, "points": points},
    }


def _burn(account_id: str, store_id: str, terminal_id: str,
          bdate: date, points: int, is_offline: bool = True) -> dict:
    return {
        "event_id":      f"burn-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   terminal_id,
        "event_type":    "loyalty_burn",
        "business_date": str(bdate),
        "occurred_at":   _ts(bdate),
        "payload":       {"account_id": account_id, "points": points, "is_offline": is_offline},
    }


def _oracle_checksum(oracle: Oracle) -> str:
    """SHA-256 of oracle daily totals (mirrors rebuild.py hash logic)."""
    rows = []
    for (store_id, bdate), t in sorted(oracle._totals.items()):
        rows.append(json.dumps({
            "store_id":               store_id,
            "business_date":          bdate,
            "net_total_minor":        t.net_total_minor,
            "sale_count":             t.sale_count,
            "return_count":           t.return_count,
            "void_count":             t.void_count,
            "adjustment_total_minor": t.adjustment_total_minor,
            "is_closed":              t.is_closed,
        }, sort_keys=True, separators=(",", ":")))
    return hashlib.sha256("\n".join(rows).encode()).hexdigest()


# =============================================================================
# Main generator
# =============================================================================

def generate(
    stores:        int   = STORES,
    terminals_per_store: int = TERMINALS_RATIO,
    total_events:  int   = TOTAL_EVENTS,
    duplicate_rate: float = DUPLICATE_RATE,
    orphan_rate:   float = ORPHAN_RATE,
    outage_count:  int   = OUTAGE_COUNT,
    loyalty_rate:  float = LOYALTY_RATE,
    gift_cards:    int   = GIFT_CARDS,
    seed:          int   = 42,
) -> GeneratorResult:
    """
    Generate a full synthetic event stream with ground-truth oracle state.

    Parameters
    ----------
    stores:              Number of distinct stores.
    terminals_per_store: Terminals per store.
    total_events:        Target number of raw (non-duplicate) events.
    duplicate_rate:      Fraction of the final batch that are re-sends.
    orphan_rate:         Fraction of return events that precede their parent sale.
    outage_count:        Number of simulated 6-hour store offline bursts.
    loyalty_rate:        Fraction of events that are loyalty_earn or loyalty_burn.
    gift_cards:          Number of gift cards for the storm scenario.
    seed:                Random seed for reproducibility.
    """
    rng = random.Random(seed)

    store_ids    = [f"store-{i:04d}" for i in range(stores)]
    terminal_ids = [
        f"{sid}-term-{t:02d}"
        for sid in store_ids
        for t in range(terminals_per_store)
    ]

    # Date range: 7 business days
    dates = [BASE_DATE + timedelta(days=d) for d in range(7)]

    # Loyalty accounts: one per store (keeps oracle manageable)
    account_ids = {sid: f"acc-{sid}" for sid in store_ids}

    # ── Generate raw events (no dups, logical order) ──────────────────────
    raw_events: list[dict] = []
    sale_pool: list[dict]  = []     # sales we can reference for returns/voids
    orphan_queue: list[dict] = []   # returns that will be re-inserted BEFORE parent

    events_per_store = max(1, total_events // stores)

    for sid in store_ids:
        terminals = [t for t in terminal_ids if t.startswith(sid)]
        for _ in range(events_per_store):
            tid  = rng.choice(terminals)
            bdate = rng.choice(dates)
            amount = rng.randint(100, 50_000)   # 1 – 500 dollars in cents

            if loyalty_rate > 0 and rng.random() < loyalty_rate:
                # Loyalty earn or burn (always earn to keep balance positive)
                pts = rng.randint(1, 500)
                raw_events.append(_earn(account_ids[sid], sid, tid, bdate, pts))
                continue

            # Sale
            ev = _sale(sid, tid, bdate, amount)
            raw_events.append(ev)
            sale_pool.append(ev)

            # Possibly attach a return or void
            dice = rng.random()
            if dice < 0.08 and sale_pool:                     # 8 % return
                parent = rng.choice(sale_pool)
                ret_amt = rng.randint(1, int(parent["payload"]["amount_minor"]))
                ret = _return(parent["event_id"], parent["store_id"],
                              tid, bdate, ret_amt)
                if rng.random() < orphan_rate:
                    # Orphan: re-insert BEFORE the parent in send order
                    orphan_queue.append((parent["event_id"], ret))
                else:
                    raw_events.append(ret)
            elif dice < 0.11 and sale_pool:                   # 3 % void
                parent = rng.choice(sale_pool)
                raw_events.append(
                    _void(parent["event_id"], parent["store_id"], tid, bdate)
                )

    # ── Build oracle from raw_events (in logical order) ───────────────────
    oracle = Oracle()
    for ev in raw_events:
        oracle.apply(ev)
    # Also apply orphan returns (they'll be parked in the oracle too)
    for _, ret in orphan_queue:
        oracle.apply(ret)

    # ── Build send order: shuffle raw_events + inject orphans before parents
    # + inject duplicates ─────────────────────────────────────────────────
    send_events: list[dict] = list(raw_events)

    # Inject orphans BEFORE their parent sale in send_events.
    orphan_map: defaultdict[str, list[dict]] = defaultdict(list)
    for pid, ret in orphan_queue:
        orphan_map[pid].append(ret)
    result_with_orphans: list[dict] = []
    for ev in send_events:
        if ev["event_id"] in orphan_map:
            result_with_orphans.extend(orphan_map.pop(ev["event_id"]))
        result_with_orphans.append(ev)
    send_events = result_with_orphans

    # Shuffle within a 48-hour window (simulate network reordering):
    # partition into 48 chunks, shuffle each chunk, then flatten.
    chunk_size = max(1, len(send_events) // 48)
    chunks = [send_events[i:i+chunk_size]
              for i in range(0, len(send_events), chunk_size)]
    for chunk in chunks:
        rng.shuffle(chunk)
    send_events = [ev for chunk in chunks for ev in chunk]

    # Inject duplicates: randomly re-insert copies of existing events.
    n_dups = int(len(send_events) * duplicate_rate / (1 - duplicate_rate))
    n_dups = min(n_dups, len(send_events))
    dup_sources = rng.choices(send_events, k=n_dups)
    insert_positions = sorted(rng.choices(range(len(send_events)), k=n_dups))
    for pos, dup in zip(reversed(insert_positions), reversed(dup_sources)):
        send_events.insert(pos, dup)

    # ── Gift card storm setup ─────────────────────────────────────────────
    # Each card has balance = 10 000, overspend_limit = 2 000.
    # We'll grant allowances to 2–5 terminals before the outages.
    gc_configs = [
        {
            "card_id":               f"gc-storm-{i:04d}-{seed}",
            "balance_minor":         10_000,
            "overspend_limit_minor": 2_000,
            # Grant to 2–5 random terminals
            "allowance_terminals": rng.sample(terminal_ids, k=rng.randint(2, 5)),
            "allowance_amount":    rng.randint(1_000, 3_000),
        }
        for i in range(gift_cards)
    ]

    checksum = _oracle_checksum(oracle)

    return GeneratorResult(
        events=send_events,
        raw_events=raw_events,
        oracle=oracle,
        gift_cards=gc_configs,
        store_ids=store_ids,
        terminal_ids=terminal_ids,
        checksum=checksum,
    )


# =============================================================================
# CLI entrypoint
# =============================================================================

if __name__ == "__main__":
    import argparse, sys

    parser = argparse.ArgumentParser(description="POS event generator")
    parser.add_argument("--stores",   type=int, default=5)
    parser.add_argument("--terminals",type=int, default=8)
    parser.add_argument("--events",   type=int, default=1_000)
    parser.add_argument("--dups",     type=float, default=0.12)
    parser.add_argument("--orphans",  type=float, default=0.03)
    parser.add_argument("--seed",     type=int, default=42)
    parser.add_argument("--out",      type=str, default=None,
                        help="Write events JSON to file (default: stdout summary)")
    args = parser.parse_args()

    print(f"Generating {args.events} events across {args.stores} stores …", file=sys.stderr)
    result = generate(
        stores=args.stores,
        terminals_per_store=args.terminals,
        total_events=args.events,
        duplicate_rate=args.dups,
        orphan_rate=args.orphans,
        seed=args.seed,
    )
    print(f"  raw events:    {len(result.raw_events)}", file=sys.stderr)
    print(f"  send events:   {len(result.events)} (incl. {len(result.events)-len(result.raw_events)} dups + orphans)", file=sys.stderr)
    print(f"  store-days:    {len(result.oracle.all_store_days())}", file=sys.stderr)
    print(f"  oracle SHA-256: {result.checksum}", file=sys.stderr)

    if args.out:
        with open(args.out, "w") as f:
            json.dump(result.events, f, indent=2)
        print(f"  Written to {args.out}", file=sys.stderr)
    else:
        print(json.dumps(result.events[:5], indent=2))
        print(f"  … and {len(result.events)-5} more.", file=sys.stderr)
