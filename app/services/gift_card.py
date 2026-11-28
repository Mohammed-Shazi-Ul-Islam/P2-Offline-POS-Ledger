"""
app/services/gift_card.py — Gift card lifecycle: create, grant allowance,
online redemption, offline-sync reconciliation.

Concurrency model
=================
Every mutating operation acquires ``SELECT … FOR UPDATE`` on the ``gift_cards``
row before reading balances or allowance sums.  This gives us a serialisable
critical section for a single card without blocking other cards.

The advisory lock (pg_advisory_xact_lock) used in ingest is store-scoped;
it does NOT cover gift cards (which are global objects, not store-scoped).
Row-level locking is therefore the only correct strategy here.

Mathematical invariants (all amounts are integer minor units — NEVER floats)
=============================================================================
Let:
  B = gift_cards.balance_minor          (current balance)
  L = gift_cards.overspend_limit_minor  (max offline overspend)
  A = SUM(amount_minor) WHERE card_id=X AND status='ACTIVE'

1. Grant allowance of size ``x``:
       ALLOW  if  A + x <= B + L
       REJECT 409 otherwise

   Intuition: even if every terminal burns its full allowance simultaneously,
   the total loss from balance is at most A + x, and we're protected up to
   B + L.  Overspend beyond L will be flagged but cannot exceed L.

2. Online redemption of ``y``:
       Effective online balance = B - max(0, A - L)
           (outstanding allowances exceeding L reduce the online spend cap)
       ALLOW  if  y <= effective_balance  AND  y <= B
       REJECT 409 otherwise
   Deduct y from B atomically.

3. Offline sync of allowance-based redemption of ``y`` (allowance_id set):
   - Lock the row.
   - Deduct y from B.
   - If B < 0: set is_flagged = TRUE, overspend_minor = abs(B).
   - Mark allowance SETTLED.

psycopg3 lazy import
====================
psycopg is imported lazily inside functions so the module-level import of
CloseDayResult / pure helpers works in the host sandbox (no psycopg installed).
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


# =============================================================================
# Result / response types  (pure Python — always importable)
# =============================================================================

@dataclass
class GiftCardState:
    """Full snapshot returned by GET /gift-cards/{card_id}."""
    card_id:               str
    balance_minor:         int
    overspend_limit_minor: int
    is_flagged:            bool
    overspend_minor:       int
    active_allowances:     list[dict]   = field(default_factory=list)


@dataclass
class AllowanceGrantResult:
    allowance_id: str
    card_id:      str
    terminal_id:  str
    amount_minor: int


@dataclass
class OnlineRedeemResult:
    card_id:       str
    amount_minor:  int
    new_balance:   int
    event_seq:     int


@dataclass
class OfflineSyncResult:
    card_id:        str
    amount_minor:   int
    new_balance:    int
    is_flagged:     bool
    overspend_minor: int
    allowance_id:   str


# =============================================================================
# Helper — sum active allowances (called with locked row already held)
# =============================================================================

async def _sum_active_allowances(conn, card_id: str) -> int:
    """
    Return the total ACTIVE allowance outstanding for this card.
    Must be called while the gift_cards row lock is held (FOR UPDATE),
    otherwise another transaction could insert a new allowance between our
    read and our write.
    """
    cur = await conn.execute(
        """
        SELECT COALESCE(SUM(amount_minor), 0)
        FROM   gift_card_allowances
        WHERE  card_id = %s
          AND  status  = 'ACTIVE'
        """,
        (card_id,),
    )
    row = await cur.fetchone()
    return int(row[0])


# =============================================================================
# 1. Create a gift card
# =============================================================================

async def create_gift_card(
    card_id:               str,
    balance_minor:         int,
    overspend_limit_minor: int,
) -> GiftCardState:
    """
    Insert a new gift card row.  Returns 409 (via ConflictError) if the
    card_id already exists.
    """
    from app.db.connection import get_pool  # lazy

    pool = get_pool()
    async with pool.connection() as conn:
        async with conn.transaction():
            cur = await conn.execute(
                """
                INSERT INTO gift_cards
                    (card_id, balance_minor, overspend_limit_minor)
                VALUES (%s, %s, %s)
                ON CONFLICT (card_id) DO NOTHING
                RETURNING card_id, balance_minor, overspend_limit_minor,
                          is_flagged, overspend_minor
                """,
                (card_id, balance_minor, overspend_limit_minor),
            )
            row = await cur.fetchone()

    if row is None:
        raise CardAlreadyExistsError(card_id)

    return GiftCardState(
        card_id=row[0],
        balance_minor=int(row[1]),
        overspend_limit_minor=int(row[2]),
        is_flagged=bool(row[3]),
        overspend_minor=int(row[4]),
    )


# =============================================================================
# 2. Grant an offline allowance
# =============================================================================

async def grant_allowance(
    card_id:      str,
    terminal_id:  str,
    store_id:     str,
    amount_minor: int,
) -> AllowanceGrantResult:
    """
    Escrow ``amount_minor`` for a terminal going offline.

    Invariant check (inside row lock):
        A + amount_minor <= B + L

    Raises AllowanceInvariantError (→ 409) if the invariant would be broken.
    """
    from app.db.connection import get_pool
    import uuid

    allowance_id = str(uuid.uuid4())

    pool = get_pool()
    async with pool.connection() as conn:
        async with conn.transaction():
            # Lock the card row — prevents concurrent grants from racing.
            cur = await conn.execute(
                """
                SELECT balance_minor, overspend_limit_minor
                FROM   gift_cards
                WHERE  card_id = %s
                FOR UPDATE
                """,
                (card_id,),
            )
            row = await cur.fetchone()
            if row is None:
                raise CardNotFoundError(card_id)

            B = int(row[0])
            L = int(row[1])

            # Sum of all currently ACTIVE allowances.
            A = await _sum_active_allowances(conn, card_id)

            # Invariant: A + amount_minor must not exceed B + L.
            if A + amount_minor > B + L:
                raise AllowanceInvariantError(
                    card_id=card_id,
                    balance=B,
                    limit=L,
                    active=A,
                    requested=amount_minor,
                )

            await conn.execute(
                """
                INSERT INTO gift_card_allowances
                    (allowance_id, card_id, terminal_id, store_id, amount_minor, status)
                VALUES (%s, %s, %s, %s, %s, 'ACTIVE')
                """,
                (allowance_id, card_id, terminal_id, store_id, amount_minor),
            )

    logger.info(
        "grant_allowance: card=%s terminal=%s amount=%d allowance=%s",
        card_id, terminal_id, amount_minor, allowance_id,
    )
    return AllowanceGrantResult(
        allowance_id=allowance_id,
        card_id=card_id,
        terminal_id=terminal_id,
        amount_minor=amount_minor,
    )


# =============================================================================
# 3. Online redemption
# =============================================================================

async def redeem_online(
    card_id:      str,
    amount_minor: int,
    event_id:     str,
    store_id:     str,
    terminal_id:  str | None,
    business_date,
    occurred_at,
) -> OnlineRedeemResult:
    """
    Deduct ``amount_minor`` from an online card balance.

    Effective online balance:
        B - max(0, A - L)

    Both conditions must hold:
        y <= effective_balance
        y <= B               (never spend more than the actual balance)

    The giftcard_redeem event is inserted into the events log here so the
    online redemption appears in the immutable audit trail.

    Raises InsufficientBalanceError (→ 409) if either condition fails.
    """
    from app.db.connection import get_pool
    from psycopg.types.json import Jsonb

    pool = get_pool()
    async with pool.connection() as conn:
        async with conn.transaction():
            # ── Lock the card row ─────────────────────────────────────────
            cur = await conn.execute(
                """
                SELECT balance_minor, overspend_limit_minor
                FROM   gift_cards
                WHERE  card_id = %s
                FOR UPDATE
                """,
                (card_id,),
            )
            row = await cur.fetchone()
            if row is None:
                raise CardNotFoundError(card_id)

            B = int(row[0])
            L = int(row[1])
            A = await _sum_active_allowances(conn, card_id)

            # Effective online spend cap.
            effective_balance = B - max(0, A - L)

            if amount_minor > B or amount_minor > effective_balance:
                raise InsufficientBalanceError(
                    card_id=card_id,
                    balance=B,
                    effective=effective_balance,
                    requested=amount_minor,
                )

            # ── Deduct balance ────────────────────────────────────────────
            new_balance = B - amount_minor
            await conn.execute(
                """
                UPDATE gift_cards
                   SET balance_minor = %s,
                       updated_at    = NOW()
                 WHERE card_id       = %s
                """,
                (new_balance, card_id),
            )

            # ── Log to immutable event log ────────────────────────────────
            # ON CONFLICT DO NOTHING makes this endpoint idempotent on event_id.
            seq_cur = await conn.execute(
                """
                INSERT INTO events
                    (event_id, store_id, terminal_id, event_type,
                     business_date, occurred_at, payload)
                VALUES (%s, %s, %s, 'giftcard_redeem', %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING seq
                """,
                (
                    event_id,
                    store_id,
                    terminal_id,
                    business_date,
                    occurred_at,
                    Jsonb({
                        "card_id":      card_id,
                        "amount_minor": amount_minor,
                        "allowance_id": None,  # online path — no allowance
                    }),
                ),
            )
            seq_row = await seq_cur.fetchone()
            event_seq = int(seq_row[0]) if seq_row else -1   # -1 → duplicate

    logger.info(
        "redeem_online: card=%s amount=%d new_balance=%d event=%s",
        card_id, amount_minor, new_balance, event_id,
    )
    return OnlineRedeemResult(
        card_id=card_id,
        amount_minor=amount_minor,
        new_balance=new_balance,
        event_seq=event_seq,
    )


# =============================================================================
# 4. Offline sync (called from ingest pipeline)
# =============================================================================

async def settle_offline_redemption(
    conn,
    card_id:      str,
    allowance_id: str,
    amount_minor: int,
) -> OfflineSyncResult:
    """
    Reconcile an offline gift-card redemption that arrived via /events/batch.

    Must be called INSIDE an already-open transaction (the ingest transaction).
    The row lock is acquired here via FOR UPDATE.

    Steps:
      1. Lock gift_cards row.
      2. Verify the allowance is ACTIVE and belongs to this card.
      3. Deduct amount_minor from balance.
      4. If balance < 0: flag the card, record cumulative overspend.
      5. Mark allowance SETTLED.
    """
    from psycopg.types.json import Jsonb  # noqa: F401 — only imported here

    # ── 1. Lock card row ──────────────────────────────────────────────────
    cur = await conn.execute(
        """
        SELECT balance_minor, overspend_limit_minor, is_flagged, overspend_minor
        FROM   gift_cards
        WHERE  card_id = %s
        FOR UPDATE
        """,
        (card_id,),
    )
    row = await cur.fetchone()
    if row is None:
        raise CardNotFoundError(card_id)

    B              = int(row[0])
    L              = int(row[1])
    was_flagged    = bool(row[2])
    prev_overspend = int(row[3])

    # ── 2. Verify allowance ───────────────────────────────────────────────
    all_cur = await conn.execute(
        """
        SELECT allowance_id, amount_minor
        FROM   gift_card_allowances
        WHERE  allowance_id = %s
          AND  card_id      = %s
          AND  status       = 'ACTIVE'
        FOR UPDATE
        """,
        (allowance_id, card_id),
    )
    all_row = await all_cur.fetchone()
    if all_row is None:
        raise AllowanceNotFoundError(card_id=card_id, allowance_id=allowance_id)

    # ── 3. Deduct balance ─────────────────────────────────────────────────
    new_balance = B - amount_minor

    # ── 4. Overspend detection ────────────────────────────────────────────
    new_flagged    = was_flagged
    new_overspend  = prev_overspend
    if new_balance < 0:
        new_flagged   = True
        new_overspend = prev_overspend + abs(new_balance)

    await conn.execute(
        """
        UPDATE gift_cards
           SET balance_minor  = %s,
               is_flagged     = %s,
               overspend_minor = %s,
               updated_at     = NOW()
         WHERE card_id = %s
        """,
        (new_balance, new_flagged, new_overspend, card_id),
    )

    # ── 5. Settle the allowance ───────────────────────────────────────────
    await conn.execute(
        """
        UPDATE gift_card_allowances
           SET status     = 'SETTLED',
               updated_at = NOW()
         WHERE allowance_id = %s
        """,
        (allowance_id,),
    )

    if new_flagged and not was_flagged:
        logger.warning(
            "settle_offline_redemption: card=%s OVERSPENT by %d (limit=%d)",
            card_id, abs(new_balance), L,
        )

    return OfflineSyncResult(
        card_id=card_id,
        amount_minor=amount_minor,
        new_balance=new_balance,
        is_flagged=new_flagged,
        overspend_minor=new_overspend,
        allowance_id=allowance_id,
    )


# =============================================================================
# 5. Read card state
# =============================================================================

async def get_card(card_id: str) -> GiftCardState:
    """Return full card snapshot including active allowances."""
    from app.db.connection import get_pool

    pool = get_pool()
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT balance_minor, overspend_limit_minor, is_flagged, overspend_minor
            FROM   gift_cards
            WHERE  card_id = %s
            """,
            (card_id,),
        )
        row = await cur.fetchone()
        if row is None:
            raise CardNotFoundError(card_id)

        B = int(row[0])
        L = int(row[1])
        flagged    = bool(row[2])
        overspend  = int(row[3])

        # Fetch active allowances for the response.
        all_cur = await conn.execute(
            """
            SELECT allowance_id, terminal_id, store_id, amount_minor, status, created_at
            FROM   gift_card_allowances
            WHERE  card_id = %s
              AND  status  = 'ACTIVE'
            ORDER  BY created_at ASC
            """,
            (card_id,),
        )
        rows = await all_cur.fetchall()

    active = [
        {
            "allowance_id": r[0],
            "terminal_id":  r[1],
            "store_id":     r[2],
            "amount_minor": int(r[3]),
            "status":       r[4],
            "created_at":   r[5].isoformat() if hasattr(r[5], "isoformat") else str(r[5]),
        }
        for r in rows
    ]

    return GiftCardState(
        card_id=card_id,
        balance_minor=B,
        overspend_limit_minor=L,
        is_flagged=flagged,
        overspend_minor=overspend,
        active_allowances=active,
    )


# =============================================================================
# Domain exceptions (pure — no psycopg)
# =============================================================================

class GiftCardError(Exception):
    """Base class for all gift-card domain errors."""


class CardNotFoundError(GiftCardError):
    def __init__(self, card_id: str):
        self.card_id = card_id
        super().__init__(f"Gift card '{card_id}' not found")


class CardAlreadyExistsError(GiftCardError):
    def __init__(self, card_id: str):
        self.card_id = card_id
        super().__init__(f"Gift card '{card_id}' already exists")


class AllowanceInvariantError(GiftCardError):
    """Raised when granting an allowance would violate A + x <= B + L."""
    def __init__(self, *, card_id: str, balance: int, limit: int, active: int, requested: int):
        self.card_id   = card_id
        self.balance   = balance
        self.limit     = limit
        self.active    = active
        self.requested = requested
        super().__init__(
            f"Allowance grant refused for card '{card_id}': "
            f"active={active} + requested={requested} > balance={balance} + limit={limit}"
        )


class InsufficientBalanceError(GiftCardError):
    """Raised when an online redemption exceeds the effective balance."""
    def __init__(self, *, card_id: str, balance: int, effective: int, requested: int):
        self.card_id   = card_id
        self.balance   = balance
        self.effective = effective
        self.requested = requested
        super().__init__(
            f"Insufficient balance for card '{card_id}': "
            f"requested={requested}, balance={balance}, effective_cap={effective}"
        )


class AllowanceNotFoundError(GiftCardError):
    """Raised when the allowance_id doesn't match an ACTIVE allowance for the card."""
    def __init__(self, *, card_id: str, allowance_id: str):
        self.card_id      = card_id
        self.allowance_id = allowance_id
        super().__init__(
            f"No ACTIVE allowance '{allowance_id}' found for card '{card_id}'"
        )
