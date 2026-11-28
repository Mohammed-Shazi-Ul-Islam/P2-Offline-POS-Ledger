"""
tests/test_property.py — Property-based and concurrency tests (Task 6).

Part A — Pure tests (no DB, no psycopg3):
  1. TestOracleUnit         — unit-tests the in-memory oracle directly.
  2. TestOracleHypothesis   — Hypothesis: properties of the oracle over random
                              event sequences (order-independence, idempotency,
                              orphan resolution, net-total formula).

Part B — Integration tests (require live Postgres, marked @pytest.mark.integration):
  3. TestConcurrentGiftCard — two simultaneous $20 redemptions on a $30 card:
                              exactly one succeeds, balance ends at $10.
  4. TestConcurrentOrphanReturn — sale and its orphan return arrive concurrently
                              on different logical "connections": return must
                              never stay permanently parked.
  5. TestDayCloseProperty   — late event after close leaves the closed day
                              untouched and creates a linked adjustment.
  6. TestRebuildProperty    — drop + rebuild → SHA-256 before == SHA-256 after.
  7. TestPropertyBasedIngest — Hypothesis drives the REAL API: ingest a random
                              batch, compare server totals to oracle.
"""
from __future__ import annotations

import asyncio
import uuid
from datetime import date, datetime, timezone
from typing import Any

import pytest
from hypothesis import given, settings, assume
from hypothesis import strategies as st
from pydantic import ValidationError


# ── We import the oracle from harness — it's pure Python, no app deps ────────
# sys.path is not modified; harness/ is at the project root alongside tests/.
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from harness.oracle import Oracle


# =============================================================================
# Helpers
# =============================================================================

TODAY = date(2024, 7, 1)
STORE = "store-prop-tests"


def _now() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def _sid() -> str:
    return f"store-{uuid.uuid4()}"


def _sale(amount: int, store_id: str = STORE,
          bdate: date = TODAY, event_id: str | None = None) -> dict:
    return {
        "event_id":      event_id or f"sale-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "sale",
        "business_date": str(bdate),
        "occurred_at":   _now(),
        "payload":       {"amount_minor": amount},
    }


def _return(parent_id: str, amount: int, store_id: str = STORE,
            bdate: date = TODAY) -> dict:
    return {
        "event_id":      f"return-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "return",
        "business_date": str(bdate),
        "occurred_at":   _now(),
        "payload":       {"parent_sale_id": parent_id, "amount_minor": amount},
    }


def _void(parent_id: str, store_id: str = STORE,
          bdate: date = TODAY) -> dict:
    return {
        "event_id":      f"void-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "void",
        "business_date": str(bdate),
        "occurred_at":   _now(),
        "payload":       {"parent_sale_id": parent_id},
    }


def _earn(account_id: str, points: int, store_id: str = STORE,
          bdate: date = TODAY, event_id: str | None = None) -> dict:
    return {
        "event_id":      event_id or f"earn-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "loyalty_earn",
        "business_date": str(bdate),
        "occurred_at":   _now(),
        "payload":       {"account_id": account_id, "points": points},
    }


# =============================================================================
# 1. Pure unit tests for the Oracle
# =============================================================================

class TestOracleUnit:
    """Test the Oracle class directly — no DB, no psycopg3."""

    def test_single_sale(self):
        o = Oracle()
        s = _sale(1000)
        o.apply(s)
        assert o.net_total(STORE, str(TODAY)) == 1000
        assert o.day_totals(STORE, str(TODAY)).sale_count == 1

    def test_sale_then_return(self):
        o = Oracle()
        s = _sale(1000)
        o.apply(s)
        o.apply(_return(s["event_id"], 300))
        assert o.net_total(STORE, str(TODAY)) == 700
        assert o.day_totals(STORE, str(TODAY)).return_count == 1

    def test_sale_then_void(self):
        o = Oracle()
        s = _sale(1500)
        o.apply(s)
        o.apply(_void(s["event_id"]))
        assert o.net_total(STORE, str(TODAY)) == 0
        assert o.day_totals(STORE, str(TODAY)).void_count == 1

    def test_duplicate_sale_idempotent(self):
        o = Oracle()
        s = _sale(500, event_id="sale-dup-1")
        o.apply(s)
        o.apply(s)   # second delivery — same event_id
        assert o.net_total(STORE, str(TODAY)) == 500
        assert o.day_totals(STORE, str(TODAY)).sale_count == 1

    def test_orphan_return_resolves_when_parent_arrives(self):
        """Return arrives BEFORE its parent sale."""
        o = Oracle()
        sale_id = f"sale-{uuid.uuid4()}"
        ret = _return(sale_id, 200)
        o.apply(ret)   # orphan — parked
        assert o.net_total(STORE, str(TODAY)) == 0  # not applied yet
        s = _sale(1000, event_id=sale_id)
        o.apply(s)      # sale arrives — orphan resolves automatically
        assert o.net_total(STORE, str(TODAY)) == 800   # 1000 - 200

    def test_orphan_void_resolves_when_parent_arrives(self):
        o = Oracle()
        sale_id = f"sale-{uuid.uuid4()}"
        o.apply(_void(sale_id))    # orphan void
        assert o.net_total(STORE, str(TODAY)) == 0
        o.apply(_sale(600, event_id=sale_id))
        assert o.net_total(STORE, str(TODAY)) == 0   # sale + void cancel out

    def test_multiple_sales_sum_correctly(self):
        o = Oracle()
        amounts = [100, 200, 300, 150, 50]
        for amt in amounts:
            o.apply(_sale(amt))
        assert o.net_total(STORE, str(TODAY)) == sum(amounts)

    def test_net_total_zero_means_all_voided(self):
        o = Oracle()
        s1 = _sale(500); s2 = _sale(300)
        o.apply(s1); o.apply(s2)
        o.apply(_void(s1["event_id"]))
        o.apply(_void(s2["event_id"]))
        assert o.net_total(STORE, str(TODAY)) == 0

    def test_loyalty_earn_convergent(self):
        """Order of earn events does not change final balance."""
        o1 = Oracle(); o2 = Oracle()
        acc = "acc-conv"
        events = [
            _earn(acc, 100, event_id="e1"),
            _earn(acc, 50,  event_id="e2"),
            _earn(acc, 200, event_id="e3"),
        ]
        for ev in events:
            o1.apply(ev)
        for ev in reversed(events):
            o2.apply(ev)
        assert o1.loyalty_balance(acc) == o2.loyalty_balance(acc) == 350

    def test_loyalty_earn_idempotent(self):
        o = Oracle()
        acc = "acc-idem"
        ev = _earn(acc, 100, event_id="earn-idem-1")
        o.apply(ev)
        o.apply(ev)   # duplicate
        assert o.loyalty_balance(acc) == 100


# =============================================================================
# 2. Hypothesis property tests (pure — no DB)
# =============================================================================

# Strategies
_amounts    = st.integers(min_value=1, max_value=100_000)
_points     = st.integers(min_value=1, max_value=10_000)
_store_ids  = st.sampled_from([f"store-hyp-{i}" for i in range(5)])
_dates      = st.sampled_from([date(2024, 6, d) for d in range(1, 8)])
_account_ids = st.sampled_from([f"acc-hyp-{i}" for i in range(3)])


class TestOracleHypothesis:

    @given(amounts=st.lists(_amounts, min_size=1, max_size=20))
    @settings(max_examples=100, deadline=500)
    def test_net_total_equals_sum_of_sales(self, amounts: list[int]):
        """With only sales, net total = sum of amounts."""
        o = Oracle()
        store = "store-hyp-net"
        for amt in amounts:
            o.apply(_sale(amt, store_id=store))
        assert o.net_total(store, str(TODAY)) == sum(amounts)

    @given(
        sale_amount=_amounts,
        return_amount=st.integers(min_value=1, max_value=100_000),
    )
    @settings(max_examples=100, deadline=500)
    def test_return_reduces_net(self, sale_amount: int, return_amount: int):
        """Net after return = sale - return (bounded by sale amount in reality,
        but oracle doesn't enforce that constraint)."""
        o = Oracle()
        s = _sale(sale_amount)
        o.apply(s)
        o.apply(_return(s["event_id"], return_amount))
        assert o.net_total(STORE, str(TODAY)) == sale_amount - return_amount

    @given(amounts=st.lists(_amounts, min_size=1, max_size=10))
    @settings(max_examples=100, deadline=500)
    def test_duplicate_events_idempotent(self, amounts: list[int]):
        """Re-sending the same events any number of times must not change state."""
        o1 = Oracle()
        events = [_sale(amt, event_id=f"sale-dup-{i}") for i, amt in enumerate(amounts)]
        for ev in events:
            o1.apply(ev)
        expected = o1.net_total(STORE, str(TODAY))

        # Apply all events again (duplicates).
        o2 = Oracle()
        for ev in events:
            o2.apply(ev)
        for ev in events:         # second time
            o2.apply(ev)
        assert o2.net_total(STORE, str(TODAY)) == expected

    @given(
        earn_amounts=st.lists(_points, min_size=1, max_size=10),
        perm=st.permutations(list(range(10))),
    )
    @settings(max_examples=50, deadline=500)
    def test_loyalty_balance_order_independent(self,
                                               earn_amounts: list[int],
                                               perm: list[int]):
        """Loyalty balance is the same regardless of event arrival order."""
        acc = "acc-hyp-order"
        events = [
            _earn(acc, amt, event_id=f"earn-order-{i}")
            for i, amt in enumerate(earn_amounts)
        ]
        # Oracle 1: apply in original order.
        o1 = Oracle()
        for ev in events:
            o1.apply(ev)

        # Oracle 2: apply in permuted order (bounded by min(len(events), 10)).
        o2 = Oracle()
        indices = perm[:len(events)]
        for idx in indices:
            if idx < len(events):
                o2.apply(events[idx])
        # Apply remaining events (not covered by permutation slice).
        seen = set(perm[:len(events)])
        for i, ev in enumerate(events):
            if i not in seen:
                o2.apply(ev)

        assert o1.loyalty_balance(acc) == o2.loyalty_balance(acc)

    @given(
        amounts=st.lists(_amounts, min_size=2, max_size=10),
        orphan_idx=st.integers(min_value=0, max_value=9),
    )
    @settings(max_examples=50, deadline=500)
    def test_orphan_return_always_resolves(self, amounts: list[int],
                                           orphan_idx: int):
        """
        An orphan return always resolves once its parent sale arrives,
        regardless of how many other events happened in between.
        """
        assume(len(amounts) >= 2)
        orphan_idx = orphan_idx % (len(amounts) - 1)

        o = Oracle()
        # Build sales with deterministic event_ids.
        sale_events = [
            _sale(amt, event_id=f"sale-orphan-{i}")
            for i, amt in enumerate(amounts)
        ]
        parent = sale_events[orphan_idx]

        # Apply orphan return first.
        ret = _return(parent["event_id"], min(100, parent["payload"]["amount_minor"]))
        o.apply(ret)
        assert o.net_total(STORE, str(TODAY)) == 0  # not yet applied

        # Apply all other sales.
        for i, ev in enumerate(sale_events):
            if i != orphan_idx:
                o.apply(ev)

        # Apply parent sale last.
        o.apply(parent)

        # Net should include the return deduction.
        expected = sum(amounts) - min(100, parent["payload"]["amount_minor"])
        assert o.net_total(STORE, str(TODAY)) == expected


# =============================================================================
# 3. Integration — Concurrency
# =============================================================================

@pytest.mark.integration
class TestConcurrentGiftCard:
    """
    Two simultaneous online gift-card redemptions of $20 on a $30 card.
    Exactly one must succeed; the other must be rejected (409).
    Final balance must be $10.
    """

    async def test_concurrent_redemptions_exactly_one_wins(self, client):
        cid = f"gc-concurrent-{uuid.uuid4()}"
        await client.post("/gift-cards", json={
            "card_id": cid, "balance_minor": 3000, "overspend_limit_minor": 0,
        })

        async def redeem() -> int:
            r = await client.post(f"/gift-cards/{cid}/redeem-online", json={
                "event_id":      f"evt-{uuid.uuid4()}",
                "store_id":      "s1",
                "amount_minor":  2000,
                "business_date": str(TODAY),
                "occurred_at":   _now(),
            })
            return r.status_code

        s1, s2 = await asyncio.gather(redeem(), redeem())
        statuses = sorted([s1, s2])

        # Exactly one 200, one 409.
        assert statuses == [200, 409], f"Expected [200, 409], got {statuses}"

        card = (await client.get(f"/gift-cards/{cid}")).json()
        assert card["balance_minor"] == 1000, \
            f"Expected $10 (1000 minor), got {card['balance_minor']}"

    async def test_concurrent_redemptions_three_on_twenty(self, client):
        """Three concurrent $10 redemptions on a $20 card — exactly two win."""
        cid = f"gc-three-{uuid.uuid4()}"
        await client.post("/gift-cards", json={
            "card_id": cid, "balance_minor": 2000, "overspend_limit_minor": 0,
        })

        async def redeem() -> int:
            r = await client.post(f"/gift-cards/{cid}/redeem-online", json={
                "event_id":      f"evt-{uuid.uuid4()}",
                "store_id":      "s1",
                "amount_minor":  1000,
                "business_date": str(TODAY),
                "occurred_at":   _now(),
            })
            return r.status_code

        s1, s2, s3 = await asyncio.gather(redeem(), redeem(), redeem())
        successes = sum(1 for s in [s1, s2, s3] if s == 200)
        assert successes == 2, f"Expected 2 successes, got {successes} from {[s1,s2,s3]}"

        card = (await client.get(f"/gift-cards/{cid}")).json()
        assert card["balance_minor"] == 0


@pytest.mark.integration
class TestConcurrentOrphanReturn:
    """
    Sale and its orphan return arrive concurrently.
    After both are processed, the return must be resolved (not stuck parked).
    """

    async def test_concurrent_sale_and_return_resolves(self, client):
        store_id  = f"store-concurrent-{uuid.uuid4()}"
        sale_id   = f"sale-{uuid.uuid4()}"
        bdate     = str(date(2024, 7, 2))

        sale_payload = {
            "event_id":      sale_id,
            "store_id":      store_id,
            "terminal_id":   "t1",
            "event_type":    "sale",
            "business_date": bdate,
            "occurred_at":   _now(),
            "payload":       {"amount_minor": 1000},
        }
        return_payload = {
            "event_id":      f"return-{uuid.uuid4()}",
            "store_id":      store_id,
            "terminal_id":   "t2",
            "event_type":    "return",
            "business_date": bdate,
            "occurred_at":   _now(),
            "payload":       {"parent_sale_id": sale_id, "amount_minor": 300},
        }

        # Fire sale and return concurrently.
        r_sale, r_ret = await asyncio.gather(
            client.post("/events/batch", json={"events": [sale_payload]}),
            client.post("/events/batch", json={"events": [return_payload]}),
        )
        assert r_sale.status_code == 200
        assert r_ret.status_code == 200

        # Net total must be 700 (sale 1000 - return 300).
        # If return was processed first (parked) it must resolve when sale arrives.
        totals_resp = await client.get(
            f"/stores/{store_id}/totals", params={"business_date": bdate}
        )
        assert totals_resp.status_code == 200
        totals = totals_resp.json()["totals"]
        assert len(totals) == 1
        net = totals[0]["net_total_minor"]
        assert net == 700, f"Expected 700, got {net}"


# =============================================================================
# 4. Day-close property (re-verified cleanly here)
# =============================================================================

@pytest.mark.integration
class TestDayCloseProperty:
    """Late event after close leaves closed day untouched; creates adjustment."""

    async def test_late_event_creates_adjustment(self, client):
        store_id = f"store-dc-prop-{uuid.uuid4()}"
        bdate_a  = str(date(2024, 8, 1))
        bdate_b  = str(date(2024, 8, 2))

        # Seed Day A, close it.
        await client.post("/events/batch", json={"events": [{
            "event_id":      f"sale-{uuid.uuid4()}",
            "store_id":      store_id, "terminal_id": "t1",
            "event_type":    "sale", "business_date": bdate_a,
            "occurred_at":   _now(), "payload": {"amount_minor": 500},
        }]})
        await client.post(
            f"/admin/stores/{store_id}/close-day",
            json={"business_date": bdate_a},
        )

        # Snapshot Day A.
        day_a_before = (await client.get(
            f"/stores/{store_id}/totals", params={"business_date": bdate_a}
        )).json()["totals"][0]

        # Late sale for closed Day A.
        await client.post("/events/batch", json={"events": [{
            "event_id":      f"sale-late-{uuid.uuid4()}",
            "store_id":      store_id, "terminal_id": "t1",
            "event_type":    "sale", "business_date": bdate_a,
            "occurred_at":   _now(), "payload": {"amount_minor": 999},
        }]})

        # Day A must be unchanged.
        day_a_after = (await client.get(
            f"/stores/{store_id}/totals", params={"business_date": bdate_a}
        )).json()["totals"][0]
        assert day_a_after["net_total_minor"] == day_a_before["net_total_minor"]
        assert day_a_after["sale_count"]      == day_a_before["sale_count"]

        # Day B gets the 999 adjustment.
        day_b = (await client.get(
            f"/stores/{store_id}/totals", params={"business_date": bdate_b}
        )).json()["totals"][0]
        assert day_b["net_total_minor"]        == 999
        assert day_b["adjustment_total_minor"] == 999


# =============================================================================
# 5. Rebuild property
# =============================================================================

@pytest.mark.integration
class TestRebuildProperty:
    """SHA-256 before == SHA-256 after a full rebuild."""

    async def test_rebuild_hash_stable(self, client):
        # Seed some data first.
        store = f"store-rebuild-prop-{uuid.uuid4()}"
        bdate = str(date(2024, 9, 1))
        for amt in [100, 200, 300]:
            await client.post("/events/batch", json={"events": [{
                "event_id":      f"sale-{uuid.uuid4()}",
                "store_id":      store, "terminal_id": "t1",
                "event_type":    "sale", "business_date": bdate,
                "occurred_at":   _now(), "payload": {"amount_minor": amt},
            }]})

        resp = await client.post("/admin/rebuild")
        assert resp.status_code == 200
        body = resp.json()
        assert body["hashes_match"], (
            f"Hashes DO NOT match after rebuild!\n"
            f"before: {body['hash_before']}\nafter:  {body['hash_after']}"
        )
        assert body["hash_before"] == body["hash_after"]


# =============================================================================
# 6. Property-based integration: Oracle vs API
# =============================================================================

@pytest.mark.integration
class TestPropertyBasedIngest:
    """
    Hypothesis generates random event sequences, we ingest them, and assert
    the API's store totals match our in-memory Oracle ground truth.

    Uses synchronous Hypothesis @given wrapping an async inner function.
    """

    @given(
        amounts=st.lists(
            st.integers(min_value=1, max_value=10_000),
            min_size=2, max_size=15,
        ),
        return_indices=st.lists(
            st.integers(min_value=0, max_value=14), max_size=5
        ),
    )
    @settings(max_examples=10, deadline=10_000)
    def test_net_total_matches_oracle(self, amounts: list[int],
                                     return_indices: list[int]):
        """
        For N sales (and optional returns), the API net total must equal
        Oracle's net total — regardless of amounts.
        """
        asyncio.run(self._run(amounts, return_indices))

    async def _run(self, amounts: list[int], return_indices: list[int]):
        from httpx import AsyncClient, ASGITransport
        from app.main import app  # lazy import — integration only

        store = f"store-pbtest-{uuid.uuid4()}"
        oracle = Oracle()
        events = []

        sale_events = []
        for amt in amounts:
            ev = _sale(amt, store_id=store)
            events.append(ev)
            sale_events.append(ev)

        for idx in return_indices:
            if idx < len(sale_events):
                parent = sale_events[idx]
                ret_amt = max(1, parent["payload"]["amount_minor"] // 2)
                rev = _return(parent["event_id"], ret_amt, store_id=store)
                events.append(rev)

        # Apply to oracle.
        for ev in events:
            oracle.apply(ev)

        expected_net = oracle.net_total(store, str(TODAY))

        async with app.router.lifespan_context(app):
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                r = await client.post("/events/batch", json={"events": events})
                assert r.status_code == 200

                tr = await client.get(
                    f"/stores/{store}/totals",
                    params={"business_date": str(TODAY)},
                )
                if tr.status_code == 404:
                    # No events applied (all may have been returns before sales)
                    assert expected_net == 0
                    return
                assert tr.status_code == 200
                api_net = tr.json()["totals"][0]["net_total_minor"]

        assert api_net == expected_net, (
            f"API net={api_net} != oracle net={expected_net} "
            f"amounts={amounts} return_indices={return_indices}"
        )
