"""
app/services/ingest.py — Core batch-ingest pipeline.

Architecture
============
One public entry point: ``ingest_batch(events)``.

Inside a single Postgres transaction it:
  1. Acquires per-store advisory locks (sorted to prevent deadlock).
  2. Inserts each event via ON CONFLICT DO NOTHING — returns None if duplicate.
  3. Dispatches to a per-type handler that updates the read model.
  4. For sale events, calls _resolve_parked() to drain any orphans that were
     waiting for this parent sale.
  5. For return/void events that reference a sale not yet in the log, calls
     _park_event() to hold them in parked_events.

Late-event / closed-day routing (Task 3)
=========================================
Every financial delta is routed through ``_route_financial_delta()``:

  - If (store_id, business_date) is OPEN → apply directly to store_daily_totals.
  - If CLOSED → find the next open business date, insert a day_adjustments row,
    and credit/debit only ``net_total_minor`` and ``adjustment_total_minor`` on
    the next open day.  The closed day's totals and counts are NEVER mutated.

This routing also applies when a parked return/void is resolved AFTER the
original business day has been closed.

Money invariant
===============
All arithmetic is integer-only.  net_total_minor is updated with signed deltas:
  - sale   → +amount_minor, sale_count  +1
  - return → -amount_minor, return_count+1
  - void   → -original_sale_amount, void_count+1
  Late events only touch net_total_minor + adjustment_total_minor on next-open day.

psycopg3 notes
==============
- Placeholders are $1, $2, … (server-side, safe from injection).
- conn.execute() returns a cursor; await cursor.fetchone() / .fetchall().
- Jsonb() wraps Python dicts for JSONB columns.
- async with conn.transaction(): commits on success, rolls back on exception.
"""
from __future__ import annotations

import logging
from datetime import date, timedelta

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from app.db.connection import get_pool
from app.models.events import (
    AnyEvent,
    BatchResponse,
    EventResult,
    GiftCardRedeemEvent,
    LoyaltyBurnEvent,
    LoyaltyEarnEvent,
    ReturnEvent,
    SaleEvent,
    VoidEvent,
)

logger = logging.getLogger(__name__)


# =============================================================================
# Layer 1 — Raw persistence helpers
# =============================================================================

async def _insert_event(conn: AsyncConnection, event: AnyEvent) -> int | None:
    """
    Append the event to the immutable log.

    Returns:
        The Postgres BIGSERIAL ``seq`` assigned to this row, or ``None`` if
        the ``event_id`` already exists (idempotent duplicate).
    """
    cur = await conn.execute(
        """
        INSERT INTO events
            (event_id, store_id, terminal_id, event_type,
             business_date, occurred_at, payload)
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (event_id) DO NOTHING
        RETURNING seq
        """,
        (
            event.event_id,
            event.store_id,
            event.terminal_id,
            event.event_type,
            event.business_date,
            event.occurred_at,
            Jsonb(event.payload.model_dump()),
        ),
    )
    row = await cur.fetchone()
    return int(row[0]) if row else None


async def _upsert_daily_totals(
    conn: AsyncConnection,
    store_id: str,
    business_date: date,
    *,
    net_delta: int = 0,
    sale_delta: int = 0,
    return_delta: int = 0,
    void_delta: int = 0,
) -> None:
    """
    Atomically create or increment the store's daily read-model row.

    Uses INSERT … ON CONFLICT DO UPDATE so it works whether or not the row
    exists yet.  EXCLUDED.* refers to the values we tried to INSERT (the
    deltas), so ``existing + EXCLUDED`` gives the correct running total.

    All arithmetic happens inside Postgres — no read-modify-write in Python,
    no TOCTOU race, no floating-point.

    NOTE: Never call this directly for a potentially-closed day.
          Use ``_route_financial_delta()`` instead.
    """
    await conn.execute(
        """
        INSERT INTO store_daily_totals
            (store_id, business_date,
             net_total_minor, sale_count, return_count, void_count)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (store_id, business_date) DO UPDATE
            SET net_total_minor = store_daily_totals.net_total_minor
                                  + EXCLUDED.net_total_minor,
                sale_count      = store_daily_totals.sale_count
                                  + EXCLUDED.sale_count,
                return_count    = store_daily_totals.return_count
                                  + EXCLUDED.return_count,
                void_count      = store_daily_totals.void_count
                                  + EXCLUDED.void_count,
                updated_at      = NOW()
        """,
        (store_id, business_date, net_delta, sale_delta, return_delta, void_delta),
    )


async def _park_event(
    conn: AsyncConnection,
    event: ReturnEvent | VoidEvent,
    parent_sale_id: str,
) -> None:
    """
    Hold an orphan return/void in parked_events until its parent sale arrives.

    The event is already in the ``events`` table (inserted by _insert_event);
    this row is purely operational state for the resolver.

    ON CONFLICT DO NOTHING on event_id guards against rare re-parks from
    concurrent batches (the advisory lock makes this impossible in practice,
    but belt-and-suspenders).
    """
    await conn.execute(
        """
        INSERT INTO parked_events
            (event_id, store_id, terminal_id, event_type,
             business_date, occurred_at, payload, parent_sale_id)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (
            event.event_id,
            event.store_id,
            event.terminal_id,
            event.event_type,
            event.business_date,
            event.occurred_at,
            Jsonb(event.payload.model_dump()),
            parent_sale_id,
        ),
    )


# =============================================================================
# Layer 1.5 — Closed-day routing  (Task 3)
# =============================================================================

async def _is_day_closed(
    conn: AsyncConnection,
    store_id: str,
    business_date: date,
) -> bool:
    """
    Return True if (store_id, business_date) has been closed.

    A day with NO store_daily_totals row is implicitly open (False).
    Only a row with is_closed = TRUE counts as closed.
    """
    cur = await conn.execute(
        """
        SELECT is_closed
        FROM   store_daily_totals
        WHERE  store_id = $1 AND business_date = $2
        """,
        (store_id, business_date),
    )
    row = await cur.fetchone()
    return bool(row[0]) if row else False


async def _find_next_open_date(
    conn: AsyncConnection,
    store_id: str,
    after_date: date,
) -> date:
    """
    Find the earliest open (is_closed=FALSE) business date after ``after_date``
    for this store.

    - If an open row already exists in store_daily_totals, return its date.
      This correctly skips any intermediate closed days (e.g. Day1→Day2 also
      closed→Day3 open).
    - If no open row exists yet (all future dates implicit), return
      after_date + 1 day.  Upserting into store_daily_totals for that date
      will create the row implicitly open.
    """
    cur = await conn.execute(
        """
        SELECT business_date
        FROM   store_daily_totals
        WHERE  store_id      = $1
          AND  business_date > $2
          AND  is_closed     = FALSE
        ORDER  BY business_date ASC
        LIMIT  1
        """,
        (store_id, after_date),
    )
    row = await cur.fetchone()
    return row[0] if row else after_date + timedelta(days=1)


async def _book_adjustment(
    conn:          AsyncConnection,
    event_id:      str,
    store_id:      str,
    *,
    original_date: date,
    booked_date:   date,
    amount_minor:  int,
) -> None:
    """
    Record a late-event financial delta as a day_adjustment and credit it
    to the next open business day's totals.

    Both ``net_total_minor`` and ``adjustment_total_minor`` on the booked day
    are updated so reports can distinguish organic revenue from late adjustments.

    ON CONFLICT DO NOTHING on event_id makes this idempotent: if the same
    event is replayed after a crash mid-transaction, the second attempt is
    a no-op.
    """
    # 1. Record the adjustment lineage.
    await conn.execute(
        """
        INSERT INTO day_adjustments
            (event_id, store_id, original_business_date,
             booked_business_date, amount_minor)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (event_id, store_id, original_date, booked_date, amount_minor),
    )

    # 2. Apply to the next-open day's read model.
    #    Does NOT touch sale_count / return_count / void_count — those reflect
    #    events that were directly applied, not late adjustments.
    await conn.execute(
        """
        INSERT INTO store_daily_totals
            (store_id, business_date,
             net_total_minor, adjustment_total_minor)
        VALUES ($1, $2, $3, $3)
        ON CONFLICT (store_id, business_date) DO UPDATE
            SET net_total_minor        = store_daily_totals.net_total_minor
                                         + EXCLUDED.net_total_minor,
                adjustment_total_minor = store_daily_totals.adjustment_total_minor
                                         + EXCLUDED.adjustment_total_minor,
                updated_at             = NOW()
        """,
        (store_id, booked_date, amount_minor),
    )

    logger.info(
        "_book_adjustment: event=%s store=%s %s→%s amount=%d",
        event_id, store_id, original_date, booked_date, amount_minor,
    )


async def _route_financial_delta(
    conn:          AsyncConnection,
    event_id:      str,
    store_id:      str,
    business_date: date,
    *,
    net_delta:     int,
    sale_delta:    int = 0,
    return_delta:  int = 0,
    void_delta:    int = 0,
) -> None:
    """
    Route a financial delta to the correct business day.

    Decision tree:
      (store_id, business_date) is OPEN?
        YES → _upsert_daily_totals with all count deltas (direct apply)
        NO  → find next open date → _book_adjustment (late-event adjustment)

    This is the ONLY function allowed to call _upsert_daily_totals or
    _book_adjustment.  Every handler uses _route_financial_delta so the
    closed-day invariant is enforced in one place.
    """
    closed = await _is_day_closed(conn, store_id, business_date)

    if not closed:
        await _upsert_daily_totals(
            conn, store_id, business_date,
            net_delta=net_delta,
            sale_delta=sale_delta,
            return_delta=return_delta,
            void_delta=void_delta,
        )
    else:
        next_date = await _find_next_open_date(conn, store_id, business_date)
        logger.info(
            "_route_financial_delta: %s/%s CLOSED → booking to %s (delta=%d)",
            store_id, business_date, next_date, net_delta,
        )
        await _book_adjustment(
            conn, event_id, store_id,
            original_date=business_date,
            booked_date=next_date,
            amount_minor=net_delta,
        )


# =============================================================================
# Layer 2 — Existence check
# =============================================================================

async def _fetch_sale(
    conn: AsyncConnection, sale_event_id: str
) -> tuple[bool, int]:
    """
    Look up a sale by event_id.

    Returns:
        (True, amount_minor) if found, (False, 0) otherwise.

    The cast ``(payload->>'amount_minor')::BIGINT`` extracts the integer from
    the JSONB column without touching Python — stays in-database arithmetic.
    """
    cur = await conn.execute(
        """
        SELECT (payload->>'amount_minor')::BIGINT
        FROM   events
        WHERE  event_id   = $1
          AND  event_type = 'sale'
        """,
        (sale_event_id,),
    )
    row = await cur.fetchone()
    return (True, int(row[0])) if row else (False, 0)


# =============================================================================
# Layer 3 — Per-event-type handlers
# =============================================================================

async def _apply_sale(conn: AsyncConnection, event: SaleEvent) -> None:
    """
    Apply a sale to the read model (routing through _route_financial_delta),
    then immediately resolve any parked returns/voids waiting for this sale.

    If the sale's business_date is already closed (terminal sent an old date),
    the amount lands in the next open day as an adjustment.
    """
    await _route_financial_delta(
        conn,
        event.event_id,
        event.store_id,
        event.business_date,
        net_delta=event.payload.amount_minor,
        sale_delta=1,
    )
    # Drain orphans — same transaction, same advisory lock.
    resolved = await _resolve_parked(
        conn,
        parent_sale_id=event.event_id,
        sale_amount_minor=event.payload.amount_minor,
    )
    if resolved:
        logger.info(
            "Resolved %d parked event(s) for sale %s", resolved, event.event_id
        )


async def _handle_return(
    conn: AsyncConnection, event: ReturnEvent
) -> str:
    """
    Apply a return or park it if the parent sale hasn't arrived yet.

    If the return's business_date is closed, the delta is booked as a
    day_adjustment on the next open date.

    Returns "applied" | "parked".
    """
    parent_id = event.payload.parent_sale_id
    exists, _ = await _fetch_sale(conn, parent_id)
    if not exists:
        await _park_event(conn, event, parent_id)
        logger.debug("Parked return %s — parent sale %s not found", event.event_id, parent_id)
        return "parked"

    await _route_financial_delta(
        conn,
        event.event_id,
        event.store_id,
        event.business_date,
        net_delta=-event.payload.amount_minor,
        return_delta=1,
    )
    return "applied"


async def _handle_void(
    conn: AsyncConnection, event: VoidEvent
) -> str:
    """
    Apply a void or park it if the parent sale hasn't arrived yet.

    The void nets out the FULL original sale amount — the VoidPayload carries
    no amount field; we look it up from the events table.

    If the void's business_date is closed, the delta is booked as an adjustment.

    Returns "applied" | "parked".
    """
    parent_id = event.payload.parent_sale_id
    exists, sale_amount = await _fetch_sale(conn, parent_id)
    if not exists:
        await _park_event(conn, event, parent_id)
        logger.debug("Parked void %s — parent sale %s not found", event.event_id, parent_id)
        return "parked"

    await _route_financial_delta(
        conn,
        event.event_id,
        event.store_id,
        event.business_date,
        net_delta=-sale_amount,   # negate the entire original sale amount
        void_delta=1,
    )
    return "applied"


async def _handle_giftcard_redeem(
    conn: AsyncConnection, event: GiftCardRedeemEvent
) -> str:
    """
    Handle a giftcard_redeem event arriving via POST /events/batch.

    Two paths, distinguished by payload.allowance_id:

    1. allowance_id is None → online redemption already processed by
       POST /gift-cards/{id}/redeem-online; the event is already in the log.
       The ingest pipeline treats it as a no-op here (the event insertion at
       the top of ingest_batch is what matters for the audit trail).

    2. allowance_id is set → OFFLINE sync path.
       The terminal collected a redemption while disconnected, using an escrow
       allowance pre-granted by the server.  We now:
         a. Lock the gift_cards row (FOR UPDATE).
         b. Verify the allowance is ACTIVE.
         c. Deduct amount_minor from balance.
         d. If balance goes negative: set is_flagged=TRUE, record overspend.
         e. Mark allowance SETTLED.
    """
    from app.services.gift_card import (
        settle_offline_redemption,
        AllowanceNotFoundError,
        CardNotFoundError,
    )

    allowance_id = event.payload.allowance_id
    if allowance_id is None:
        # Online path — deduction was done synchronously in redeem_online().
        # The event is already in the log; nothing more to do here.
        return "applied"

    # Offline sync path.
    try:
        await settle_offline_redemption(
            conn,
            card_id=event.payload.card_id,
            allowance_id=allowance_id,
            amount_minor=event.payload.amount_minor,
        )
    except (CardNotFoundError, AllowanceNotFoundError) as exc:
        # Log but don't fail the whole batch — the event is already persisted.
        logger.error(
            "_handle_giftcard_redeem: offline sync failed for event %s — %s",
            event.event_id, exc,
        )

    return "applied"


async def _handle_loyalty(
    conn: AsyncConnection, event: LoyaltyEarnEvent | LoyaltyBurnEvent
) -> str:
    """
    Apply a loyalty earn or burn to the convergent read model.

    earn:  delta = +points → always applied.
    burn:  delta = -points
      - Online (is_offline=False): blocked if NEGATIVE_BALANCE flag is active.
        Returns "blocked_negative_balance" so the caller can respond with 409.
      - Offline (is_offline=True): always applied; sets flag if balance < 0.

    Both paths are idempotent via loyalty_point_events.event_id UNIQUE.
    """
    from app.services.loyalty import (
        apply_loyalty_earn,
        apply_loyalty_burn,
        BurnBlockedError,
    )

    if event.event_type == "loyalty_earn":
        await apply_loyalty_earn(
            conn,
            event_id=event.event_id,
            account_id=event.payload.account_id,
            store_id=event.store_id,
            points=event.payload.points,
        )
        return "applied"

    # loyalty_burn
    try:
        await apply_loyalty_burn(
            conn,
            event_id=event.event_id,
            account_id=event.payload.account_id,
            store_id=event.store_id,
            points=event.payload.points,
            is_offline=event.payload.is_offline,
        )
    except BurnBlockedError as exc:
        logger.warning(
            "_handle_loyalty: online burn blocked for account %s — %s",
            event.payload.account_id, exc,
        )
        return "blocked_negative_balance"

    return "applied"


# =============================================================================
# Layer 4 — Orphan resolver
# =============================================================================

async def _resolve_parked(
    conn: AsyncConnection,
    *,
    parent_sale_id:    str,
    sale_amount_minor: int,
) -> int:
    """
    Find every parked return/void waiting for ``parent_sale_id``, apply their
    effects to the read model, then delete them from parked_events.

    Called inside the same transaction that just applied the parent sale, so:
     - The advisory lock is already held for this store.
     - FOR UPDATE on parked_events rows is belt-and-suspenders.

    Each parked event is routed through _route_financial_delta — so if the
    parked event's own business_date has since been closed, its delta lands
    as a day_adjustment on the next open date.

    Returns:
        The number of parked events resolved.
    """
    cur = await conn.execute(
        """
        SELECT event_id, event_type, store_id, business_date, payload
        FROM   parked_events
        WHERE  parent_sale_id = $1
        FOR UPDATE
        """,
        (parent_sale_id,),
    )
    rows = await cur.fetchall()
    if not rows:
        return 0

    resolved_ids: list[str] = []
    for pk_event_id, event_type, store_id, business_date, payload in rows:
        if event_type == "return":
            returned_amount: int = int(payload["amount_minor"])
            await _route_financial_delta(
                conn,
                pk_event_id,
                store_id,
                business_date,
                net_delta=-returned_amount,
                return_delta=1,
            )
        elif event_type == "void":
            # Void zeroes out the full original sale amount (now known).
            await _route_financial_delta(
                conn,
                pk_event_id,
                store_id,
                business_date,
                net_delta=-sale_amount_minor,
                void_delta=1,
            )
        else:
            logger.warning(
                "Unexpected event_type '%s' in parked_events row %s — skipping",
                event_type, pk_event_id,
            )
            continue

        resolved_ids.append(pk_event_id)
        logger.debug("Resolved parked %s %s", event_type, pk_event_id)

    if resolved_ids:
        await conn.execute(
            "DELETE FROM parked_events WHERE event_id = ANY($1::text[])",
            (resolved_ids,),
        )

    return len(resolved_ids)


# =============================================================================
# Public entry point
# =============================================================================

async def ingest_batch(events: list[AnyEvent]) -> BatchResponse:
    """
    Ingest a list of events in a single atomic Postgres transaction.

    Lock ordering
    -------------
    Advisory locks are acquired for all stores in ascending store_id order.
    If two concurrent batches span the same two stores, both will acquire
    locks in the same order, eliminating deadlocks.

    Idempotency
    -----------
    If event_id already exists in the events table, _insert_event() returns
    None.  We skip ALL side-effects for that event (read-model, parked_events)
    so the response is identical to the first delivery.

    Closed-day routing
    ------------------
    Every financial delta goes through _route_financial_delta(), which checks
    is_closed and either applies directly or books a day_adjustment — all
    inside this single transaction.

    Transaction scope
    -----------------
    ``async with conn.transaction()`` commits on clean exit and rolls back on
    any exception — the caller never sees a half-applied batch.
    """
    # Sorted unique store IDs — deterministic lock acquisition order.
    store_ids: list[str] = sorted({e.store_id for e in events})

    pool = get_pool()
    async with pool.connection() as conn:
        async with conn.transaction():

            # ── 1. Advisory locks — serialise per-store writes ────────────
            for sid in store_ids:
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtext($1))",
                    (sid,),
                )
            logger.debug("Advisory locks acquired for stores: %s", store_ids)

            # ── 2. Process each event in arrival order ────────────────────
            results: list[EventResult] = []

            for event in events:
                # ── 2a. Persist to event log ──────────────────────────────
                seq = await _insert_event(conn, event)

                if seq is None:
                    # Duplicate — idempotent no-op.
                    results.append(
                        EventResult(event_id=event.event_id, status="duplicate")
                    )
                    continue

                # ── 2b. Apply to read models (via closed-day router) ──────
                match event.event_type:
                    case "sale":
                        await _apply_sale(conn, event)  # type: ignore[arg-type]
                        status = "applied"

                    case "return":
                        status = await _handle_return(conn, event)  # type: ignore[arg-type]

                    case "void":
                        status = await _handle_void(conn, event)  # type: ignore[arg-type]

                    case "giftcard_redeem":
                        status = await _handle_giftcard_redeem(conn, event)  # type: ignore[arg-type]

                    case "loyalty_earn" | "loyalty_burn":
                        status = await _handle_loyalty(conn, event)  # type: ignore[arg-type]

                    case _:
                        logger.error("Unknown event_type '%s' slipped through", event.event_type)
                        status = "applied"

                results.append(
                    EventResult(event_id=event.event_id, status=status, seq=seq)
                )

    return BatchResponse(
        results=results,
        applied=sum(1 for r in results if r.status == "applied"),
        duplicate=sum(1 for r in results if r.status == "duplicate"),
        parked=sum(1 for r in results if r.status == "parked"),
    )
