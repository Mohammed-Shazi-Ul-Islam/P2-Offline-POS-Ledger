"""
tests/test_loyalty.py — Tests for convergent loyalty balances (Task 5).

Test categories
---------------
1. Pure unit tests (no DB, no psycopg3)
   - LoyaltyBurnPayload: is_offline flag defaults False, accepted as True.
   - Domain exceptions: AccountNotFoundError, BurnBlockedError attributes.
   - Convergence math: SUM of unique deltas is order-independent.
   - Rebuild hash: canonical serialisation is deterministic.

2. Integration tests (require live Postgres — marked @pytest.mark.integration)
   - earn → balance increases.
   - burn → balance decreases; NEGATIVE_BALANCE flag set if balance < 0.
   - Offline burn with negative balance accepted (convergent).
   - Online burn blocked while NEGATIVE_BALANCE flag is active.
   - Earn resolves flag when balance >= 0.
   - Duplicate earn event_id is idempotent (balance credited once).
   - POST /admin/rebuild returns matching hashes.
   - GET /admin/totals-hash reflects current state.
"""
from __future__ import annotations

import uuid
from datetime import date, datetime, timezone

import pytest
from pydantic import ValidationError


# =============================================================================
# Helpers
# =============================================================================

def _acc_id() -> str:
    return f"acc-{uuid.uuid4()}"


def _evt_id() -> str:
    return f"evt-{uuid.uuid4()}"


def _now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


TODAY = date(2024, 7, 1)
STORE = "store-loyalty-tests"


def _earn(account_id: str, points: int, store_id: str = STORE,
          event_id: str | None = None) -> dict:
    return {
        "event_id":      event_id or _evt_id(),
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "loyalty_earn",
        "business_date": str(TODAY),
        "occurred_at":   _now_iso(),
        "payload":       {"account_id": account_id, "points": points},
    }


def _burn(account_id: str, points: int, store_id: str = STORE,
          is_offline: bool = False, event_id: str | None = None) -> dict:
    return {
        "event_id":      event_id or _evt_id(),
        "store_id":      store_id,
        "terminal_id":   "term-1",
        "event_type":    "loyalty_burn",
        "business_date": str(TODAY),
        "occurred_at":   _now_iso(),
        "payload":       {
            "account_id": account_id,
            "points":     points,
            "is_offline": is_offline,
        },
    }


# =============================================================================
# 1. Pure unit tests
# =============================================================================

class TestLoyaltyBurnPayloadIsOffline:
    """LoyaltyBurnPayload.is_offline is optional, defaults False."""

    def test_default_is_online(self):
        from app.models.events import LoyaltyBurnPayload
        p = LoyaltyBurnPayload(account_id="acc-1", points=100)
        assert p.is_offline is False

    def test_explicit_offline_accepted(self):
        from app.models.events import LoyaltyBurnPayload
        p = LoyaltyBurnPayload(account_id="acc-1", points=50, is_offline=True)
        assert p.is_offline is True

    def test_zero_points_still_rejected(self):
        from app.models.events import LoyaltyBurnPayload
        with pytest.raises(ValidationError):
            LoyaltyBurnPayload(account_id="acc-1", points=0)

    def test_float_points_still_rejected(self):
        from app.models.events import LoyaltyBurnPayload
        with pytest.raises(ValidationError):
            LoyaltyBurnPayload(account_id="acc-1", points=10.5)


class TestDomainExceptions:

    def test_account_not_found(self):
        from app.services.loyalty import AccountNotFoundError
        e = AccountNotFoundError("acc-X")
        assert e.account_id == "acc-X"
        assert "acc-X" in str(e)

    def test_burn_blocked_error(self):
        from app.services.loyalty import BurnBlockedError
        e = BurnBlockedError("acc-1", balance=-50)
        assert e.account_id == "acc-1"
        assert e.balance == -50
        assert "negative" in str(e).lower()


class TestConvergenceMath:
    """
    Verify the convergence property in pure Python:
    SUM of a multiset of signed deltas is the same regardless of insertion order.
    """

    @staticmethod
    def _balance(deltas: list[int]) -> int:
        return sum(deltas)

    def test_earn_only_order_independence(self):
        deltas = [100, 50, 200, 75]
        import itertools
        results = {self._balance(list(p)) for p in itertools.permutations(deltas)}
        assert len(results) == 1
        assert results.pop() == 425

    def test_earn_and_burn_order_independence(self):
        # earn 300, burn 100, earn 50, burn 80  → 170
        deltas = [300, -100, 50, -80]
        import itertools
        results = {self._balance(list(p)) for p in itertools.permutations(deltas)}
        assert len(results) == 1
        assert results.pop() == 170

    def test_negative_balance_scenario(self):
        # earn 100, burn 200 (offline) → -100
        assert self._balance([100, -200]) == -100
        # Then earn 150 → +50 (recovered)
        assert self._balance([100, -200, 150]) == 50

    def test_idempotent_delta_deduplication(self):
        """
        Each event_id contributes exactly once regardless of how many times
        it arrives.  Simulate: same earn event delivered twice.
        """
        seen: set[str] = set()
        deltas: list[int] = []
        events = [
            ("evt-1", 100),
            ("evt-2", 50),
            ("evt-1", 100),   # duplicate — must NOT be applied again
        ]
        for eid, pts in events:
            if eid not in seen:
                seen.add(eid)
                deltas.append(pts)
        assert sum(deltas) == 150   # not 250


class TestHashDeterminism:
    """Pure Python checks for the canonical hash serialisation."""

    def _canonical(self, rows: list[dict]) -> str:
        import hashlib, json
        lines = [
            json.dumps(r, sort_keys=True, separators=(",", ":"))
            for r in sorted(rows, key=lambda x: (x["store_id"], x["business_date"]))
        ]
        return hashlib.sha256("\n".join(lines).encode()).hexdigest()

    def test_empty_set_stable(self):
        h1 = self._canonical([])
        h2 = self._canonical([])
        assert h1 == h2

    def test_order_independent(self):
        rows = [
            {"store_id": "s1", "business_date": "2024-06-10",
             "net_total_minor": 100, "sale_count": 1, "return_count": 0,
             "void_count": 0, "adjustment_total_minor": 0, "is_closed": False},
            {"store_id": "s2", "business_date": "2024-06-10",
             "net_total_minor": 200, "sale_count": 2, "return_count": 0,
             "void_count": 0, "adjustment_total_minor": 0, "is_closed": False},
        ]
        h1 = self._canonical(rows)
        h2 = self._canonical(list(reversed(rows)))
        assert h1 == h2

    def test_different_data_different_hash(self):
        rows_a = [{"store_id": "s1", "business_date": "2024-06-10",
                   "net_total_minor": 100, "sale_count": 1,
                   "return_count": 0, "void_count": 0,
                   "adjustment_total_minor": 0, "is_closed": False}]
        rows_b = [{"store_id": "s1", "business_date": "2024-06-10",
                   "net_total_minor": 999, "sale_count": 1,
                   "return_count": 0, "void_count": 0,
                   "adjustment_total_minor": 0, "is_closed": False}]
        assert self._canonical(rows_a) != self._canonical(rows_b)


# =============================================================================
# 2. Integration tests — require live Postgres
# =============================================================================

@pytest.mark.integration
class TestLoyaltyIntegration:

    @pytest.fixture(autouse=True)
    def unique_account(self):
        self.account_id = _acc_id()

    # ── Basic earn / burn ─────────────────────────────────────────────────

    async def test_earn_increases_balance(self, client):
        resp = await client.post("/events/batch", json={"events": [
            _earn(self.account_id, 500),
        ]})
        assert resp.json()["applied"] == 1

        acc = (await client.get(f"/loyalty/{self.account_id}")).json()
        assert acc["balance_points"] == 500
        assert acc["active_flags"] == []

    async def test_burn_decreases_balance(self, client):
        await client.post("/events/batch", json={"events": [
            _earn(self.account_id, 1000),
        ]})
        await client.post("/events/batch", json={"events": [
            _burn(self.account_id, 300),
        ]})
        acc = (await client.get(f"/loyalty/{self.account_id}")).json()
        assert acc["balance_points"] == 700
        assert acc["active_flags"] == []

    async def test_earn_multiple_events_convergent(self, client):
        """Three separate earn events — sum is deterministic."""
        for pts in [100, 200, 150]:
            await client.post("/events/batch", json={"events": [
                _earn(self.account_id, pts),
            ]})
        acc = (await client.get(f"/loyalty/{self.account_id}")).json()
        assert acc["balance_points"] == 450

    # ── Duplicate idempotency ──────────────────────────────────────────────

    async def test_duplicate_earn_idempotent(self, client):
        """Same event_id sent twice → balance credited once."""
        eid = _evt_id()
        await client.post("/events/batch", json={"events": [
            _earn(self.account_id, 500, event_id=eid),
        ]})
        await client.post("/events/batch", json={"events": [
            _earn(self.account_id, 500, event_id=eid),
        ]})
        acc = (await client.get(f"/loyalty/{self.account_id}")).json()
        assert acc["balance_points"] == 500   # not 1000

    # ── Negative balance policy ───────────────────────────────────────────

    async def test_offline_burn_below_zero_flags_account(self, client):
        """
        Offline burn that takes balance below zero must:
          - Be accepted (applied=1, convergent).
          - Set NEGATIVE_BALANCE flag.
        """
        await client.post("/events/batch", json={"events": [
            _earn(self.account_id, 100),
        ]})
        resp = await client.post("/events/batch", json={"events": [
            _burn(self.account_id, 300, is_offline=True),
        ]})
        assert resp.json()["applied"] == 1

        acc = (await client.get(f"/loyalty/{self.account_id}")).json()
        assert acc["balance_points"] == -200
        assert "NEGATIVE_BALANCE" in acc["active_flags"]

    async def test_online_burn_blocked_while_negative(self, client):
        """
        Online burn (is_offline=False) is blocked while NEGATIVE_BALANCE
        flag is active.  The event IS written to the events log but its delta
        is NOT applied to the balance — status = 'blocked_negative_balance'.
        """
        # Push balance negative via offline burn.
        await client.post("/events/batch", json={"events": [
            _burn(self.account_id, 50, is_offline=True),
        ]})

        # Online burn attempt — must be blocked.
        resp = await client.post("/events/batch", json={"events": [
            _burn(self.account_id, 10, is_offline=False),
        ]})
        body = resp.json()
        # applied=0, one result with status blocked_negative_balance
        assert body["applied"] == 0
        assert body["results"][0]["status"] == "blocked_negative_balance"

        # Balance must still be -50 (blocked burn had no effect).
        acc = (await client.get(f"/loyalty/{self.account_id}")).json()
        assert acc["balance_points"] == -50

    async def test_earn_resolves_negative_flag(self, client):
        """
        After balance goes negative, an earn that brings it back to >= 0
        must deactivate the NEGATIVE_BALANCE flag.
        """
        await client.post("/events/batch", json={"events": [
            _burn(self.account_id, 100, is_offline=True),
        ]})
        acc_before = (await client.get(f"/loyalty/{self.account_id}")).json()
        assert "NEGATIVE_BALANCE" in acc_before["active_flags"]

        # Earn enough to clear the debt.
        await client.post("/events/batch", json={"events": [
            _earn(self.account_id, 100),
        ]})
        acc_after = (await client.get(f"/loyalty/{self.account_id}")).json()
        assert acc_after["balance_points"] == 0
        assert acc_after["active_flags"] == []

    async def test_partial_earn_does_not_clear_flag(self, client):
        """Earn not enough to bring balance >= 0 → flag remains active."""
        await client.post("/events/batch", json={"events": [
            _burn(self.account_id, 200, is_offline=True),
        ]})
        await client.post("/events/batch", json={"events": [
            _earn(self.account_id, 100),
        ]})
        acc = (await client.get(f"/loyalty/{self.account_id}")).json()
        assert acc["balance_points"] == -100
        assert "NEGATIVE_BALANCE" in acc["active_flags"]

    async def test_get_unknown_account_404(self, client):
        resp = await client.get(f"/loyalty/{_acc_id()}")
        assert resp.status_code == 404


@pytest.mark.integration
class TestRebuildIntegration:
    """
    Rebuild tests — each test uses a unique store to avoid cross-test pollution.
    After seeding events, we call POST /admin/rebuild and verify:
      - hashes_match = True
      - hash_before == hash_after
    """

    async def test_rebuild_empty_log(self, client):
        """Rebuild with zero events must return matching (empty) hashes."""
        resp = await client.post("/admin/rebuild")
        assert resp.status_code == 200
        body = resp.json()
        assert body["hashes_match"] is True
        assert body["hash_before"] == body["hash_after"]

    async def test_rebuild_after_sales(self, client):
        store = f"store-rebuild-{uuid.uuid4()}"
        bdate = str(date(2024, 8, 1))

        for amt in [100, 200, 150]:
            await client.post("/events/batch", json={"events": [{
                "event_id":      _evt_id(),
                "store_id":      store,
                "terminal_id":   "t1",
                "event_type":    "sale",
                "business_date": bdate,
                "occurred_at":   _now_iso(),
                "payload":       {"amount_minor": amt},
            }]})

        resp = await client.post("/admin/rebuild")
        body = resp.json()
        assert body["hashes_match"] is True
        assert body["events_replayed"] >= 3

    async def test_rebuild_with_day_close(self, client):
        """Rebuild must correctly replay day_close events."""
        store = f"store-rebuild-dc-{uuid.uuid4()}"
        bdate = date(2024, 8, 2)

        await client.post("/events/batch", json={"events": [{
            "event_id":      _evt_id(),
            "store_id":      store,
            "terminal_id":   "t1",
            "event_type":    "sale",
            "business_date": str(bdate),
            "occurred_at":   _now_iso(),
            "payload":       {"amount_minor": 500},
        }]})
        await client.post(f"/admin/stores/{store}/close-day",
                          json={"business_date": str(bdate)})

        resp = await client.post("/admin/rebuild")
        body = resp.json()
        assert body["hashes_match"] is True

        # Verify the rebuilt totals row still shows is_closed=True.
        totals = (await client.get(
            f"/stores/{store}/totals",
            params={"business_date": str(bdate)},
        )).json()["totals"][0]
        assert totals["is_closed"] is True

    async def test_rebuild_with_loyalty(self, client):
        """Rebuild replays loyalty_earn and loyalty_burn events correctly."""
        acc = _acc_id()
        store = f"store-rebuild-loy-{uuid.uuid4()}"

        await client.post("/events/batch", json={"events": [
            _earn(acc, 300, store_id=store),
            _burn(acc, 100, store_id=store, is_offline=False),
        ]})

        resp = await client.post("/admin/rebuild")
        body = resp.json()
        assert body["hashes_match"] is True

        # Loyalty balance must still be 200 after rebuild.
        acc_resp = (await client.get(f"/loyalty/{acc}")).json()
        assert acc_resp["balance_points"] == 200

    async def test_totals_hash_endpoint(self, client):
        """GET /admin/totals-hash returns a stable hex string."""
        r1 = (await client.get("/admin/totals-hash")).json()
        r2 = (await client.get("/admin/totals-hash")).json()
        assert r1["sha256"] == r2["sha256"]
        assert len(r1["sha256"]) == 64   # SHA-256 hex = 64 chars
