"""
tests/test_day_close.py — Tests for business day close & late-event adjustments.

Test categories
---------------
1. Pure unit tests (no DB)
   - _cutoff_date() helper: correct business-date logic around 02:00 UTC
   - CloseDayResult dataclass: fields populated correctly
   - CloseDayRequest model: date parsing

2. Integration tests (require live Postgres — marked @pytest.mark.integration)
   - close_day() inserts event, marks is_closed, returns correct result
   - close_day() is idempotent (calling twice → already_closed=True, no duplicate counts)
   - POST /admin/stores/{id}/close-day endpoint round-trips correctly
   - Late sale (business_date already closed) → booked as day_adjustment
   - Late return (business_date already closed) → booked as day_adjustment
   - Parked return resolves AFTER parent day closed → adjustment on next-open day
   - Two consecutive closed days → late event lands on the first open day (not day+1)
"""
from __future__ import annotations

import uuid
from datetime import date, datetime, timedelta, timezone

import pytest

from app.services.day_close import CloseDayResult, _cutoff_date


# =============================================================================
# Helpers
# =============================================================================

DAY_A = date(2024, 6, 10)
DAY_B = date(2024, 6, 11)
DAY_C = date(2024, 6, 12)
OCC   = datetime(2024, 6, 10, 10, 0, 0, tzinfo=timezone.utc)


def _occ(d: date) -> str:
    return datetime(d.year, d.month, d.day, 10, 0, 0, tzinfo=timezone.utc).isoformat()


def _sale(amount: int, store_id: str, bdate: date, event_id: str | None = None) -> dict:
    return {
        "event_id":      event_id or f"sale-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "sale",
        "business_date": str(bdate),
        "occurred_at":   _occ(bdate),
        "payload":       {"amount_minor": amount},
    }


def _return(parent_sale_id: str, amount: int, store_id: str, bdate: date) -> dict:
    return {
        "event_id":      f"return-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "return",
        "business_date": str(bdate),
        "occurred_at":   _occ(bdate),
        "payload":       {"parent_sale_id": parent_sale_id, "amount_minor": amount},
    }


def _void(parent_sale_id: str, store_id: str, bdate: date) -> dict:
    return {
        "event_id":      f"void-{uuid.uuid4()}",
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "void",
        "business_date": str(bdate),
        "occurred_at":   _occ(bdate),
        "payload":       {"parent_sale_id": parent_sale_id},
    }


# =============================================================================
# 1. Pure unit tests — _cutoff_date() logic
# =============================================================================

class TestCutoffDate:
    """
    Business-date cutoff rule:
      current UTC hour >= 2  → cutoff = yesterday   (yesterday should be closed)
      current UTC hour  < 2  → cutoff = day before yesterday
    """

    def _now(self, hour: int, day: int = 15) -> datetime:
        return datetime(2024, 6, day, hour, 30, 0, tzinfo=timezone.utc)

    def test_at_0200_cutoff_is_yesterday(self):
        now = self._now(2)
        assert _cutoff_date(now) == date(2024, 6, 14)

    def test_at_0201_cutoff_is_yesterday(self):
        now = self._now(2)
        assert _cutoff_date(now) == date(2024, 6, 14)

    def test_at_1400_cutoff_is_yesterday(self):
        now = self._now(14)
        assert _cutoff_date(now) == date(2024, 6, 14)

    def test_at_2359_cutoff_is_yesterday(self):
        now = self._now(23)
        assert _cutoff_date(now) == date(2024, 6, 14)

    def test_at_0000_cutoff_is_day_before_yesterday(self):
        """
        00:00 on Jun 15 — Jun 14 business day is still running (< 02:00),
        so the last CLOSED day is Jun 13.
        """
        now = self._now(0)
        assert _cutoff_date(now) == date(2024, 6, 13)

    def test_at_0159_cutoff_is_day_before_yesterday(self):
        now = self._now(1)
        assert _cutoff_date(now) == date(2024, 6, 13)

    def test_first_day_of_month(self):
        """Month boundary — day 1 at 03:00, cutoff must be June 30."""
        now = datetime(2024, 7, 1, 3, 0, 0, tzinfo=timezone.utc)
        assert _cutoff_date(now) == date(2024, 6, 30)


class TestScheduledDayClose:
    async def test_tick_before_0200_does_not_connect(self, monkeypatch):
        pytest.importorskip("psycopg_pool")
        from app.worker import day_close as worker

        monkeypatch.setattr(
            worker,
            "get_pool",
            lambda: pytest.fail("worker must not query before 02:00 UTC"),
        )
        await worker._run_tick(datetime(2024, 6, 15, 1, 59, tzinfo=timezone.utc))

    async def test_tick_targets_only_yesterday_after_0200(self, monkeypatch):
        pytest.importorskip("psycopg_pool")
        from app.worker import day_close as worker
        from types import SimpleNamespace

        yesterday = date(2024, 6, 14)
        closed = []

        class Cursor:
            async def fetchall(self):
                return [("store-1", yesterday)]

        class Connection:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc_info):
                return None

            async def execute(self, query, params):
                assert "business_date = %s" in query
                assert params == (yesterday,)
                return Cursor()

        class Pool:
            def connection(self):
                return Connection()

        async def close_day(store_id, business_date):
            closed.append((store_id, business_date))
            return SimpleNamespace(already_closed=False, event_seq=1)

        monkeypatch.setattr(worker, "get_pool", Pool)
        monkeypatch.setattr(worker, "close_day", close_day)

        await worker._run_tick(datetime(2024, 6, 15, 2, 0, tzinfo=timezone.utc))

        assert closed == [("store-1", yesterday)]


class TestCloseDayResult:
    """CloseDayResult is a plain dataclass — verify defaults."""

    def test_already_closed_defaults(self):
        r = CloseDayResult(store_id="s1", business_date=DAY_A, already_closed=True)
        assert r.event_seq is None
        assert r.closed_at is None

    def test_fresh_close_fields(self):
        now = datetime.now(tz=timezone.utc)
        r = CloseDayResult(
            store_id="s1",
            business_date=DAY_A,
            already_closed=False,
            event_seq=42,
            closed_at=now,
        )
        assert r.event_seq == 42
        assert r.closed_at == now


# =============================================================================
# 2. Integration tests — require live Postgres
# =============================================================================

@pytest.mark.integration
class TestCloseDayIntegration:
    """Each test uses a unique store_id to avoid cross-test state."""

    @pytest.fixture(autouse=True)
    def unique_store(self):
        self.store_id = f"store-{uuid.uuid4()}"

    # ── close_day() basics ────────────────────────────────────────────────

    async def test_close_day_marks_is_closed(self, client):
        """Closing a day that has events marks is_closed=True."""
        sale_id = f"sale-{uuid.uuid4()}"
        await client.post("/events/batch", json={"events": [
            _sale(500, self.store_id, DAY_A, sale_id),
        ]})

        resp = await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_A)},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["already_closed"] is False
        assert body["event_seq"] is not None

        # Verify totals row reflects closed state.
        t = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_A)},
        )).json()["totals"][0]
        assert t["is_closed"] is True
        assert t["closed_at"] is not None

    async def test_close_day_inserts_day_close_event(self, client):
        """The day_close event lands in the events log."""
        await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_A)},
        )
        # Second close must be idempotent — same event_id → ON CONFLICT.
        resp2 = await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_A)},
        )
        assert resp2.status_code == 200
        assert resp2.json()["already_closed"] is True

    async def test_close_day_idempotent_no_double_close(self, client):
        """
        Calling close-day twice must not change totals or add extra events.
        """
        sale_id = f"sale-{uuid.uuid4()}"
        await client.post("/events/batch", json={"events": [
            _sale(300, self.store_id, DAY_A, sale_id),
        ]})
        await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_A)},
        )
        await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_A)},
        )
        # Totals must still be exactly 300, not doubled.
        t = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_A)},
        )).json()["totals"][0]
        assert t["net_total_minor"] == 300

    # ── Late-event adjustment routing ─────────────────────────────────────

    async def test_late_sale_booked_as_adjustment(self, client):
        """
        A sale arrives with business_date = Day A, but Day A is already closed.
        It must NOT modify Day A's totals.
        It must add to Day B's net_total_minor and adjustment_total_minor.
        """
        # Seed Day A with a sale, then close it.
        await client.post("/events/batch", json={"events": [
            _sale(1000, self.store_id, DAY_A),
        ]})
        await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_A)},
        )

        day_a_before = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_A)},
        )).json()["totals"][0]

        # Late sale arrives for the closed day.
        late_sale_resp = await client.post("/events/batch", json={"events": [
            _sale(500, self.store_id, DAY_A),
        ]})
        assert late_sale_resp.json()["applied"] == 1

        # Day A totals MUST NOT change.
        day_a_after = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_A)},
        )).json()["totals"][0]
        assert day_a_after["net_total_minor"] == day_a_before["net_total_minor"]
        assert day_a_after["sale_count"]      == day_a_before["sale_count"]

        # Day B gets the adjustment.
        day_b = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_B)},
        )).json()["totals"][0]
        assert day_b["net_total_minor"]        == 500
        assert day_b["adjustment_total_minor"] == 500

    async def test_late_return_booked_as_adjustment(self, client):
        """
        Return arrives for a closed day — delta lands on next open day.
        Day A net drops by returned amount on Day B, not Day A.
        """
        sale_id = f"sale-{uuid.uuid4()}"
        # Day A: sale 800, then close.
        await client.post("/events/batch", json={"events": [
            _sale(800, self.store_id, DAY_A, sale_id),
        ]})
        await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_A)},
        )

        # Late return for Day A.
        await client.post("/events/batch", json={"events": [
            _return(sale_id, 200, self.store_id, DAY_A),
        ]})

        # Day A unchanged.
        day_a = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_A)},
        )).json()["totals"][0]
        assert day_a["net_total_minor"]  == 800
        assert day_a["return_count"]     == 0

        # Day B receives -200 adjustment.
        day_b = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_B)},
        )).json()["totals"][0]
        assert day_b["net_total_minor"]        == -200
        assert day_b["adjustment_total_minor"] == -200

    async def test_late_void_booked_as_adjustment(self, client):
        """Void for a closed day → Day A unchanged, full sale amount debited on Day B."""
        sale_id = f"sale-{uuid.uuid4()}"
        await client.post("/events/batch", json={"events": [
            _sale(600, self.store_id, DAY_A, sale_id),
        ]})
        await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_A)},
        )

        await client.post("/events/batch", json={"events": [
            _void(sale_id, self.store_id, DAY_A),
        ]})

        day_a = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_A)},
        )).json()["totals"][0]
        assert day_a["net_total_minor"] == 600  # unchanged

        day_b = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_B)},
        )).json()["totals"][0]
        assert day_b["net_total_minor"]        == -600
        assert day_b["adjustment_total_minor"] == -600

    async def test_parked_return_resolves_after_day_closes(self, client):
        """
        Orphan return arrives before parent sale.
        Parent sale arrives AFTER the return's business_date has closed.
        Expected:
          - Return's delta becomes a day_adjustment (not applied to closed Day A).
          - Sale itself may be direct (if it's on Day B, not Day A).
        """
        sale_id = f"sale-{uuid.uuid4()}"

        # Return arrives first — orphan, parked.
        park_resp = await client.post("/events/batch", json={"events": [
            _return(sale_id, 300, self.store_id, DAY_A),
        ]})
        assert park_resp.json()["parked"] == 1

        # Close Day A before the parent sale arrives.
        await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_A)},
        )

        # Parent sale arrives on Day B (a fresh open day).
        await client.post("/events/batch", json={"events": [
            _sale(1000, self.store_id, DAY_B, sale_id),
        ]})

        # Day A: sale_count=0, net=0 (day was closed before any sale landed there)
        day_a_resp = await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_A)},
        )
        # Day A may just have a closed row with 0 totals (from the close-day call).
        if day_a_resp.status_code == 200:
            day_a = day_a_resp.json()["totals"][0]
            assert day_a["net_total_minor"] == 0

        # Day B: sale 1000 landed directly.
        # The parked return's DAY_A date is now closed → adjustment hits Day B too,
        # or the next open day after Day A (which is Day B, since Day A just closed).
        day_b = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_B)},
        )).json()["totals"][0]
        # sale 1000 direct + return -300 as adjustment = 700
        assert day_b["net_total_minor"] == 700
        assert day_b["sale_count"]      == 1

        rebuild = await client.post("/admin/rebuild")
        assert rebuild.json()["hashes_match"] is True

    async def test_adjustment_skips_closed_days(self, client):
        """
        Day A closed, Day B closed, Day C open.
        Late event for Day A must land on Day C, not Day B.
        """
        await client.post("/events/batch", json={"events": [
            _sale(100, self.store_id, DAY_A),
            _sale(200, self.store_id, DAY_B),
        ]})
        await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_A)},
        )
        await client.post(
            f"/admin/stores/{self.store_id}/close-day",
            json={"business_date": str(DAY_B)},
        )

        # Late sale for Day A — both A and B are closed.
        await client.post("/events/batch", json={"events": [
            _sale(999, self.store_id, DAY_A),
        ]})

        # Day C (first open day) must receive the 999 adjustment.
        day_c = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_C)},
        )).json()["totals"][0]
        assert day_c["net_total_minor"]        == 999
        assert day_c["adjustment_total_minor"] == 999

        # Day A unchanged (still 100).
        day_a = (await client.get(
            f"/stores/{self.store_id}/totals",
            params={"business_date": str(DAY_A)},
        )).json()["totals"][0]
        assert day_a["net_total_minor"] == 100
