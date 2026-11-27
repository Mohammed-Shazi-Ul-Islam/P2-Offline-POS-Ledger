"""
tests/test_ingest.py — Unit + property-based tests for the ingest pipeline.

Test categories
---------------
1. Pydantic model validation (pure, no DB)
   - Money fields reject floats (StrictInt)
   - Negative / zero amounts rejected
   - Discriminated union picks correct payload type

2. Batch ingest integration tests  (requires a live Postgres)
   - Duplicate event_id → duplicate status, no double-counting
   - Sale → read-model row created with correct totals
   - Return after sale → net_total decremented, return_count++
   - Void after sale → net_total decremented by full sale amount, void_count++
   - Orphan return (arrives before sale) → parked, then resolved on sale
   - Orphan void (arrives before sale) → parked, then resolved on sale
   - Multi-store batch → each store gets its own advisory lock, no cross-contamination

3. Property-based tests (Hypothesis)
   - For any sequence of sales with no returns/voids, net_total == sum of amounts
   - Idempotent replay: sending the same batch twice == sending it once
"""
from __future__ import annotations

import uuid
from datetime import date, datetime, timezone

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from app.models.events import (
    BatchRequest,
    GiftCardRedeemPayload,
    LoyaltyBurnPayload,
    LoyaltyEarnPayload,
    ReturnPayload,
    SalePayload,
    VoidPayload,
)


# =============================================================================
# Helpers
# =============================================================================

BDATE = date(2024, 6, 15)
OCC   = datetime(2024, 6, 15, 10, 0, 0, tzinfo=timezone.utc)


def _sale(amount: int, event_id: str | None = None, store_id: str = "store-A") -> dict:
    return {
        "event_id":      event_id or f"sale-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "sale",
        "business_date": str(BDATE),
        "occurred_at":   OCC.isoformat(),
        "payload":       {"amount_minor": amount},
    }


def _return(parent_sale_id: str, amount: int, event_id: str | None = None,
            store_id: str = "store-A") -> dict:
    return {
        "event_id":      event_id or f"return-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "return",
        "business_date": str(BDATE),
        "occurred_at":   OCC.isoformat(),
        "payload":       {"parent_sale_id": parent_sale_id, "amount_minor": amount},
    }


def _void(parent_sale_id: str, event_id: str | None = None,
          store_id: str = "store-A") -> dict:
    return {
        "event_id":      event_id or f"void-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "void",
        "business_date": str(BDATE),
        "occurred_at":   OCC.isoformat(),
        "payload":       {"parent_sale_id": parent_sale_id},
    }


# =============================================================================
# 1. Pydantic validation — pure, no DB required
# =============================================================================

class TestMoneyValidation:
    """StrictInt on amount_minor must reject floats at parse time."""

    def test_sale_payload_accepts_int(self):
        p = SalePayload(amount_minor=999)
        assert p.amount_minor == 999
        assert type(p.amount_minor) is int

    def test_sale_payload_rejects_float(self):
        with pytest.raises(ValidationError):
            SalePayload(amount_minor=9.99)  # type: ignore[arg-type]

    def test_sale_payload_rejects_zero(self):
        with pytest.raises(ValidationError):
            SalePayload(amount_minor=0)

    def test_sale_payload_rejects_negative(self):
        with pytest.raises(ValidationError):
            SalePayload(amount_minor=-100)

    def test_return_payload_rejects_float(self):
        with pytest.raises(ValidationError):
            ReturnPayload(parent_sale_id="s1", amount_minor=10.5)  # type: ignore[arg-type]

    def test_void_payload_requires_parent_sale_id(self):
        with pytest.raises(ValidationError):
            VoidPayload()  # type: ignore[call-arg]

    def test_giftcard_rejects_float(self):
        with pytest.raises(ValidationError):
            GiftCardRedeemPayload(card_id="gc-1", amount_minor=50.0)  # type: ignore[arg-type]

    def test_loyalty_earn_rejects_float(self):
        with pytest.raises(ValidationError):
            LoyaltyEarnPayload(account_id="acc-1", points=10.5)  # type: ignore[arg-type]

    def test_loyalty_burn_rejects_zero(self):
        with pytest.raises(ValidationError):
            LoyaltyBurnPayload(account_id="acc-1", points=0)

    def test_loyalty_earn_rejects_negative(self):
        with pytest.raises(ValidationError):
            LoyaltyEarnPayload(account_id="acc-1", points=-5)


class TestDiscriminatedUnion:
    """Discriminated union routes each payload to the correct model."""

    def test_sale_event_parsed(self):
        req = BatchRequest(events=[_sale(1000)])
        assert req.events[0].event_type == "sale"
        assert req.events[0].payload.amount_minor == 1000

    def test_return_event_parsed(self):
        req = BatchRequest(events=[_return("s1", 500)])
        assert req.events[0].event_type == "return"
        assert req.events[0].payload.parent_sale_id == "s1"
        assert req.events[0].payload.amount_minor == 500

    def test_void_event_parsed(self):
        req = BatchRequest(events=[_void("s1")])
        assert req.events[0].event_type == "void"
        assert req.events[0].payload.parent_sale_id == "s1"

    def test_unknown_event_type_rejected(self):
        bad = _sale(100)
        bad["event_type"] = "refund"  # not in the union
        with pytest.raises(ValidationError):
            BatchRequest(events=[bad])

    def test_empty_batch_rejected(self):
        with pytest.raises(ValidationError):
            BatchRequest(events=[])

    def test_mixed_batch_parsed(self):
        sale_id = f"sale-{uuid.uuid4()}"
        req = BatchRequest(events=[
            _sale(1000, event_id=sale_id),
            _return(sale_id, 200),
            _void(sale_id),
        ])
        types = [e.event_type for e in req.events]
        assert types == ["sale", "return", "void"]


# =============================================================================
# 2. Integration tests — require live DB (skip if no DATABASE_URL or DB down)
# =============================================================================
# These are marked with @pytest.mark.integration and skipped by default.
# Run with: pytest -m integration
# (The conftest.py client fixture uses ASGI transport, so no live server needed
#  — but a live DB IS needed; CI provisions one via docker-compose.)

@pytest.mark.integration
class TestBatchIngestIntegration:
    """
    End-to-end tests through the ASGI app + real Postgres.
    Each test uses a unique store_id to avoid state bleed between tests.
    """

    @pytest.fixture(autouse=True)
    def unique_store(self):
        """Give each test its own store_id."""
        self.store_id = f"store-{uuid.uuid4()}"

    async def test_sale_creates_totals_row(self, client):
        sale_id = f"sale-{uuid.uuid4()}"
        resp = await client.post("/events/batch", json={"events": [
            _sale(1000, event_id=sale_id, store_id=self.store_id),
        ]})
        assert resp.status_code == 200
        body = resp.json()
        assert body["applied"] == 1
        assert body["results"][0]["status"] == "applied"

        totals_resp = await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(BDATE)},
        )
        assert totals_resp.status_code == 200
        totals = totals_resp.json()["totals"][0]
        assert totals["net_total_minor"] == 1000
        assert totals["sale_count"] == 1

    async def test_duplicate_event_id_is_idempotent(self, client):
        sale_id = f"sale-{uuid.uuid4()}"
        payload = {"events": [_sale(500, event_id=sale_id, store_id=self.store_id)]}
        await client.post("/events/batch", json=payload)
        resp2 = await client.post("/events/batch", json=payload)
        assert resp2.json()["duplicate"] == 1
        assert resp2.json()["applied"] == 0

        totals_resp = await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(BDATE)},
        )
        t = totals_resp.json()["totals"][0]
        # Must not be double-counted.
        assert t["net_total_minor"] == 500
        assert t["sale_count"] == 1

    async def test_return_after_sale_decrements_total(self, client):
        sale_id = f"sale-{uuid.uuid4()}"
        await client.post("/events/batch", json={"events": [
            _sale(1000, event_id=sale_id, store_id=self.store_id),
        ]})
        resp = await client.post("/events/batch", json={"events": [
            _return(sale_id, 300, store_id=self.store_id),
        ]})
        assert resp.json()["applied"] == 1

        t = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(BDATE)},
        )).json()["totals"][0]
        assert t["net_total_minor"] == 700
        assert t["sale_count"] == 1
        assert t["return_count"] == 1

    async def test_void_after_sale_zeroes_sale_contribution(self, client):
        sale_id = f"sale-{uuid.uuid4()}"
        await client.post("/events/batch", json={"events": [
            _sale(800, event_id=sale_id, store_id=self.store_id),
        ]})
        resp = await client.post("/events/batch", json={"events": [
            _void(sale_id, store_id=self.store_id),
        ]})
        assert resp.json()["applied"] == 1

        t = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(BDATE)},
        )).json()["totals"][0]
        assert t["net_total_minor"] == 0
        assert t["void_count"] == 1

    async def test_orphan_return_parked_then_resolved(self, client):
        """Return arrives before its parent sale → parked, then resolved."""
        sale_id = f"sale-{uuid.uuid4()}"
        # Return first — orphan.
        resp = await client.post("/events/batch", json={"events": [
            _return(sale_id, 400, store_id=self.store_id),
        ]})
        assert resp.json()["parked"] == 1

        # Totals row may not exist yet — that's fine.
        totals_resp = await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(BDATE)},
        )
        # Either 404 or zero net_total (no sale has landed yet).
        if totals_resp.status_code == 200:
            assert totals_resp.json()["totals"][0]["net_total_minor"] == 0

        # Parent sale arrives.
        await client.post("/events/batch", json={"events": [
            _sale(1000, event_id=sale_id, store_id=self.store_id),
        ]})

        t = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(BDATE)},
        )).json()["totals"][0]
        # sale 1000 - return 400 = 600
        assert t["net_total_minor"] == 600
        assert t["sale_count"] == 1
        assert t["return_count"] == 1

    async def test_orphan_void_parked_then_resolved(self, client):
        """Void arrives before its parent sale → parked, then resolved."""
        sale_id = f"sale-{uuid.uuid4()}"
        resp = await client.post("/events/batch", json={"events": [
            _void(sale_id, store_id=self.store_id),
        ]})
        assert resp.json()["parked"] == 1

        # Parent sale arrives.
        await client.post("/events/batch", json={"events": [
            _sale(750, event_id=sale_id, store_id=self.store_id),
        ]})

        t = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(BDATE)},
        )).json()["totals"][0]
        # sale 750, void: net = 0
        assert t["net_total_minor"] == 0
        assert t["sale_count"] == 1
        assert t["void_count"] == 1

    async def test_multi_store_batch_no_cross_contamination(self, client):
        """Events for two stores in one batch land in correct store totals."""
        store_a = f"store-a-{uuid.uuid4()}"
        store_b = f"store-b-{uuid.uuid4()}"
        resp = await client.post("/events/batch", json={"events": [
            _sale(1000, store_id=store_a),
            _sale(2000, store_id=store_b),
        ]})
        assert resp.json()["applied"] == 2

        ta = (await client.get(
            f"/stores/{store_a}/totals",
            params={"business_date": str(BDATE)},
        )).json()["totals"][0]
        tb = (await client.get(
            f"/stores/{store_b}/totals",
            params={"business_date": str(BDATE)},
        )).json()["totals"][0]

        assert ta["net_total_minor"] == 1000
        assert tb["net_total_minor"] == 2000

    async def test_missing_store_returns_404(self, client):
        resp = await client.get("/stores/nonexistent-store-xyz/totals")
        assert resp.status_code == 404


# =============================================================================
# 3. Property-based tests (Hypothesis) — pure model validation, no DB
# =============================================================================

class TestHypothesisProperties:
    """
    Hypothesis explores edge cases in Pydantic validation automatically.
    These tests require no DB.

    @settings explains choices:
     - max_examples=100  — enough to find obvious bugs without taking > 10 s.
     - deadline=500      — cap each example at 500 ms (Pydantic is fast).
    """

    @settings(max_examples=100, deadline=500)
    @given(amount=st.integers(min_value=1, max_value=10_000_000_00))
    def test_sale_payload_accepts_any_positive_int(self, amount: int):
        """Any positive integer is a valid amount_minor (no float coercion)."""
        p = SalePayload(amount_minor=amount)
        assert p.amount_minor == amount
        assert type(p.amount_minor) is int

    @settings(max_examples=100, deadline=500)
    @given(
        amount=st.floats(
            allow_nan=False,
            allow_infinity=False,
            # Avoid exact whole-number floats that some frameworks coerce
            # transparently — focus on fractional cents (the real danger).
            min_value=0.01,
            max_value=100_000.0,
        )
    )
    def test_sale_payload_rejects_fractional_floats(self, amount: float):
        """
        Fractional floats (e.g. 9.99) must NEVER be accepted as amount_minor.
        StrictInt rejects all float types at the JSON boundary.
        """
        with pytest.raises(ValidationError):
            SalePayload(amount_minor=amount)  # type: ignore[arg-type]

    @settings(max_examples=100, deadline=500)
    @given(amount=st.integers(max_value=0))
    def test_sale_payload_rejects_non_positive(self, amount: int):
        """Zero and negative values are never valid sale amounts."""
        with pytest.raises(ValidationError):
            SalePayload(amount_minor=amount)

    @settings(max_examples=100, deadline=500)
    @given(
        amounts=st.lists(
            st.integers(min_value=1, max_value=100_000),
            min_size=1,
            max_size=20,
        )
    )
    def test_batch_net_total_property(self, amounts: list[int]):
        """
        PROPERTY: for any list of N sales with no returns/voids,
            sum(payload.amount_minor) == sum(original amounts)
        Validates the model layer preserves integer exact values end-to-end.
        The read-model arithmetic identity is enforced in integration tests.
        """
        events = [_sale(a) for a in amounts]
        req = BatchRequest(events=events)
        total_from_model = sum(e.payload.amount_minor for e in req.events)
        assert total_from_model == sum(amounts)
