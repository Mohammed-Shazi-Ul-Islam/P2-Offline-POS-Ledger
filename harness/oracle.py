"""
harness/oracle.py — In-memory ground-truth oracle for the POS ledger.

This module is COMPLETELY independent of app/.  It is pure Python and can be
run without psycopg, FastAPI, or any app package installed.

The oracle applies the exact same projection rules as the ingest pipeline:

  * Event deduplication via event_id.
  * Orphan returns / voids are parked until their parent sale arrives.
  * When a parent sale arrives, all parked children are resolved in the same
    "tick" (preserving the final-state semantics of the pipeline).
  * Loyalty balances are convergent: SUM of unique point deltas.
  * No floating-point arithmetic — all amounts are integer minor units.

Usage (standalone verification)::

    from harness.oracle import Oracle
    oracle = Oracle()
    for event in events:
        oracle.apply(event)
    print(oracle.net_total("store-1", "2024-06-10"))   # → int
    print(oracle.loyalty_balance("acc-1"))               # → int
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any


@dataclass
class DayTotals:
    net_total_minor:        int = 0
    sale_count:             int = 0
    return_count:           int = 0
    void_count:             int = 0
    adjustment_total_minor: int = 0
    is_closed:              bool = False


class Oracle:
    """
    Deterministic single-pass event projector.

    Call ``apply(event_dict)`` for each event in arrival order.
    Query state with ``net_total``, ``loyalty_balance``, etc.
    """

    def __init__(self) -> None:
        # Seen event_ids → deduplication
        self._seen: set[str] = set()

        # sale event_id → amount_minor (needed to look up void targets)
        self._sales: dict[str, int] = {}

        # Parked orphans: parent_sale_id → list of pending child event dicts
        self._parked_returns: dict[str, list[dict]] = defaultdict(list)
        self._parked_voids:   dict[str, list[dict]] = defaultdict(list)

        # Daily totals: (store_id, business_date_str) → DayTotals
        self._totals: dict[tuple[str, str], DayTotals] = defaultdict(DayTotals)

        # Loyalty: account_id → {event_id: delta_points}  (convergent CRDT)
        self._loyalty_deltas: dict[str, dict[str, int]] = defaultdict(dict)

    # =========================================================================
    # Public interface
    # =========================================================================

    def apply(self, event: dict[str, Any]) -> str:
        """
        Process one event.  Returns the final disposition:
        'duplicate', 'applied', 'parked', or 'day_close'.
        """
        eid = event["event_id"]
        if eid in self._seen:
            return "duplicate"
        self._seen.add(eid)

        et = event["event_type"]
        if et == "sale":
            return self._apply_sale(event)
        if et == "return":
            return self._apply_return(event)
        if et == "void":
            return self._apply_void(event)
        if et == "day_close":
            return self._apply_day_close(event)
        if et == "loyalty_earn":
            return self._apply_loyalty(event, +event["payload"]["points"])
        if et == "loyalty_burn":
            return self._apply_loyalty(event, -event["payload"]["points"])
        return "applied"  # giftcard_redeem etc. — not projected here

    def net_total(self, store_id: str, business_date: str) -> int:
        return self._totals[(store_id, business_date)].net_total_minor

    def day_totals(self, store_id: str, business_date: str) -> DayTotals:
        return self._totals[(store_id, business_date)]

    def loyalty_balance(self, account_id: str) -> int:
        """Convergent balance = SUM of all unique point deltas."""
        return sum(self._loyalty_deltas[account_id].values())

    def all_store_days(self) -> list[tuple[str, str]]:
        return list(self._totals.keys())

    # =========================================================================
    # Private handlers
    # =========================================================================

    def _key(self, event: dict) -> tuple[str, str]:
        return (event["store_id"], str(event["business_date"]))

    def _totals_for(self, event: dict) -> DayTotals:
        return self._totals[self._key(event)]

    def _apply_sale(self, event: dict) -> str:
        amt = int(event["payload"]["amount_minor"])
        self._sales[event["event_id"]] = amt

        t = self._totals_for(event)
        t.net_total_minor += amt
        t.sale_count      += 1

        # Resolve any parked returns / voids waiting for this sale.
        for child in self._parked_returns.pop(event["event_id"], []):
            self._credit_return(child, int(child["payload"]["amount_minor"]))
        for child in self._parked_voids.pop(event["event_id"], []):
            self._credit_void(child, amt)

        return "applied"

    def _apply_return(self, event: dict) -> str:
        pid = event["payload"]["parent_sale_id"]
        if pid in self._sales:
            self._credit_return(event, int(event["payload"]["amount_minor"]))
            return "applied"
        self._parked_returns[pid].append(event)
        return "parked"

    def _apply_void(self, event: dict) -> str:
        pid = event["payload"]["parent_sale_id"]
        if pid in self._sales:
            self._credit_void(event, self._sales[pid])
            return "applied"
        self._parked_voids[pid].append(event)
        return "parked"

    def _apply_day_close(self, event: dict) -> str:
        self._totals_for(event).is_closed = True
        return "day_close"

    def _apply_loyalty(self, event: dict, delta: int) -> str:
        acc = event["payload"]["account_id"]
        eid = event["event_id"]
        # Idempotent: each event_id contributes exactly once.
        if eid not in self._loyalty_deltas[acc]:
            self._loyalty_deltas[acc][eid] = delta
        return "applied"

    def _credit_return(self, event: dict, amount: int) -> None:
        t = self._totals_for(event)
        t.net_total_minor -= amount
        t.return_count    += 1

    def _credit_void(self, event: dict, sale_amount: int) -> None:
        t = self._totals_for(event)
        t.net_total_minor -= sale_amount
        t.void_count      += 1
