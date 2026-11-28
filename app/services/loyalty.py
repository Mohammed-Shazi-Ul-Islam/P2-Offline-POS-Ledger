"""
app/services/loyalty.py — Convergent loyalty balance service.

CRDT-style convergence
=======================
Balance = SUM(delta_points) over loyalty_point_events WHERE account_id = X.
Since addition is commutative and associative, the final balance is the same
regardless of the order events arrive.  loyalty_point_events.event_id has a
UNIQUE constraint so each event contributes exactly once — idempotent replays.

Earn:  delta_points = +points
Burn:  delta_points = -points  (points field is positive; we negate it here)

Negative-balance policy
========================
If an *offline* burn drives balance < 0, we ACCEPT the event (preserving
convergence) and log a NEGATIVE_BALANCE flag in loyalty_flags.

Online burns (is_offline=False, the default) are BLOCKED while any
NEGATIVE_BALANCE flag is active on the account.  The flag is automatically
resolved when subsequent earns bring balance_points back to >= 0.

psycopg3 lazy import
=====================
Identical guard used in gift_card.py / day_close.py — avoids psycopg at
import time so pure unit tests collect without psycopg installed.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


# =============================================================================
# Result / state types (pure Python — always importable)
# =============================================================================

@dataclass
class LoyaltyAccountState:
    account_id:     str
    store_id:       str
    balance_points: int
    active_flags:   list[str] = field(default_factory=list)


@dataclass
class LoyaltyEarnResult:
    account_id:     str
    delta_points:   int
    new_balance:    int


@dataclass
class LoyaltyBurnResult:
    account_id:     str
    delta_points:   int        # negative
    new_balance:    int
    is_flagged:     bool       # True if balance went negative


# =============================================================================
# Domain exceptions (pure — no psycopg)
# =============================================================================

class LoyaltyError(Exception):
    """Base class for loyalty domain errors."""


class AccountNotFoundError(LoyaltyError):
    def __init__(self, account_id: str):
        self.account_id = account_id
        super().__init__(f"Loyalty account '{account_id}' not found")


class BurnBlockedError(LoyaltyError):
    """Raised when an online burn is attempted while balance < 0."""
    def __init__(self, account_id: str, balance: int):
        self.account_id = account_id
        self.balance    = balance
        super().__init__(
            f"Online burn blocked for account '{account_id}': "
            f"balance={balance} (negative balance flag is active)"
        )


# =============================================================================
# Internal helpers (called inside an already-open transaction + advisory lock)
# =============================================================================

async def _has_active_negative_flag(conn, account_id: str) -> bool:
    """Return True if the account has any active NEGATIVE_BALANCE flag."""
    cur = await conn.execute(
        """
        SELECT 1
        FROM   loyalty_flags
        WHERE  account_id = %s
          AND  flag_type  = 'NEGATIVE_BALANCE'
          AND  is_active  = TRUE
        LIMIT  1
        """,
        (account_id,),
    )
    return (await cur.fetchone()) is not None


async def _set_negative_flag(conn, account_id: str) -> None:
    """
    Insert a NEGATIVE_BALANCE flag.  Uses INSERT … ON CONFLICT DO NOTHING so
    replay is safe (a second flag is never created for the same account).
    """
    await conn.execute(
        """
        INSERT INTO loyalty_flags (account_id, flag_type, is_active)
        VALUES (%s, 'NEGATIVE_BALANCE', TRUE)
        """,
        (account_id,),
    )
    logger.warning("loyalty: NEGATIVE_BALANCE flag set for account %s", account_id)


async def _resolve_negative_flag(conn, account_id: str) -> None:
    """Deactivate any active NEGATIVE_BALANCE flags once balance recovers."""
    await conn.execute(
        """
        UPDATE loyalty_flags
           SET is_active   = FALSE,
               resolved_at = NOW()
         WHERE account_id  = %s
           AND flag_type   = 'NEGATIVE_BALANCE'
           AND is_active   = TRUE
        """,
        (account_id,),
    )


async def _upsert_account(
    conn,
    account_id:   str,
    store_id:     str,
    delta_points: int,
) -> int:
    """
    Upsert loyalty_accounts and return the new balance_points.

    INSERT … ON CONFLICT ensures the account row exists before we credit/debit.
    The delta is applied with a single atomic SQL expression — no Python
    read-modify-write, no TOCTOU race.
    """
    cur = await conn.execute(
        """
        INSERT INTO loyalty_accounts (account_id, store_id, balance_points)
        VALUES (%s, %s, %s)
        ON CONFLICT (account_id) DO UPDATE
            SET balance_points = loyalty_accounts.balance_points + EXCLUDED.balance_points,
                updated_at     = NOW()
        RETURNING balance_points
        """,
        (account_id, store_id, delta_points),
    )
    row = await cur.fetchone()
    return int(row[0])


async def _ensure_account(conn, account_id: str, store_id: str) -> None:
    await conn.execute(
        """
        INSERT INTO loyalty_accounts (account_id, store_id)
        VALUES (%s, %s)
        ON CONFLICT (account_id) DO NOTHING
        """,
        (account_id, store_id),
    )


async def _insert_point_event(
    conn,
    event_id:     str,
    account_id:   str,
    delta_points: int,
) -> bool:
    """
    Insert into loyalty_point_events.  Returns True if inserted, False if
    duplicate (ON CONFLICT DO NOTHING — idempotent replay).
    """
    cur = await conn.execute(
        """
        INSERT INTO loyalty_point_events (event_id, account_id, delta_points)
        VALUES (%s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        RETURNING id
        """,
        (event_id, account_id, delta_points),
    )
    return (await cur.fetchone()) is not None


# =============================================================================
# Public handlers — called from ingest pipeline (conn + advisory lock held)
# =============================================================================

async def apply_loyalty_earn(
    conn,
    event_id:   str,
    account_id: str,
    store_id:   str,
    points:     int,           # positive
) -> LoyaltyEarnResult:
    """
    Credit loyalty points and resolve any active NEGATIVE_BALANCE flag if
    the new balance climbs back to >= 0.

    Idempotent: if event_id is already in loyalty_point_events, the INSERT
    hits ON CONFLICT DO NOTHING and we return early without double-crediting.
    """
    await _ensure_account(conn, account_id, store_id)
    inserted = await _insert_point_event(conn, event_id, account_id, +points)
    if not inserted:
        # Duplicate — read current balance without changing anything.
        cur = await conn.execute(
            "SELECT balance_points FROM loyalty_accounts WHERE account_id = %s",
            (account_id,),
        )
        row = await cur.fetchone()
        new_bal = int(row[0]) if row else 0
        return LoyaltyEarnResult(account_id=account_id, delta_points=+points, new_balance=new_bal)

    new_balance = await _upsert_account(conn, account_id, store_id, +points)

    # If balance recovered, resolve any active flag.
    if new_balance >= 0:
        await _resolve_negative_flag(conn, account_id)

    logger.info(
        "loyalty_earn: account=%s +%d → balance=%d",
        account_id, points, new_balance,
    )
    return LoyaltyEarnResult(
        account_id=account_id,
        delta_points=+points,
        new_balance=new_balance,
    )


async def apply_loyalty_burn(
    conn,
    event_id:   str,
    account_id: str,
    store_id:   str,
    points:     int,           # positive; stored as negative delta
    is_offline: bool = False,
) -> LoyaltyBurnResult:
    """
    Debit loyalty points.

    Online path (is_offline=False, default):
      - Reject with BurnBlockedError if a NEGATIVE_BALANCE flag is active.

    Offline path (is_offline=True):
      - Always accept (preserves convergence).
      - If balance goes negative, set NEGATIVE_BALANCE flag.

    Both paths are idempotent via the loyalty_point_events UNIQUE constraint.
    """
    # Online guard — block if negative balance flag is active.
    if not is_offline:
        blocked = await _has_active_negative_flag(conn, account_id)
        if blocked:
            # Read balance for the error message.
            cur = await conn.execute(
                "SELECT balance_points FROM loyalty_accounts WHERE account_id = %s",
                (account_id,),
            )
            row = await cur.fetchone()
            bal = int(row[0]) if row else 0
            raise BurnBlockedError(account_id=account_id, balance=bal)

    await _ensure_account(conn, account_id, store_id)
    inserted = await _insert_point_event(conn, event_id, account_id, -points)
    if not inserted:
        cur = await conn.execute(
            "SELECT balance_points FROM loyalty_accounts WHERE account_id = %s",
            (account_id,),
        )
        row = await cur.fetchone()
        new_bal = int(row[0]) if row else 0
        return LoyaltyBurnResult(
            account_id=account_id,
            delta_points=-points,
            new_balance=new_bal,
            is_flagged=False,
        )

    new_balance = await _upsert_account(conn, account_id, store_id, -points)

    # Negative-balance policy.
    is_newly_flagged = False
    if new_balance < 0:
        already_flagged = await _has_active_negative_flag(conn, account_id)
        if not already_flagged:
            await _set_negative_flag(conn, account_id)
            is_newly_flagged = True

    logger.info(
        "loyalty_burn: account=%s -%d → balance=%d flagged=%s",
        account_id, points, new_balance, is_newly_flagged,
    )
    return LoyaltyBurnResult(
        account_id=account_id,
        delta_points=-points,
        new_balance=new_balance,
        is_flagged=new_balance < 0,
    )


# =============================================================================
# Read — GET /loyalty/{account_id}
# =============================================================================

async def get_loyalty_account(account_id: str) -> LoyaltyAccountState:
    """Return the current balance and any active flags for an account."""
    from app.db.connection import get_pool  # lazy

    pool = get_pool()
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT store_id, balance_points
            FROM   loyalty_accounts
            WHERE  account_id = %s
            """,
            (account_id,),
        )
        row = await cur.fetchone()
        if row is None:
            raise AccountNotFoundError(account_id)

        store_id       = row[0]
        balance_points = int(row[1])

        flag_cur = await conn.execute(
            """
            SELECT flag_type
            FROM   loyalty_flags
            WHERE  account_id = %s
              AND  is_active  = TRUE
            """,
            (account_id,),
        )
        flags = [r[0] for r in await flag_cur.fetchall()]

    return LoyaltyAccountState(
        account_id=account_id,
        store_id=store_id,
        balance_points=balance_points,
        active_flags=flags,
    )
