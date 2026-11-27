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

Money invariant
===============
All arithmetic is integer-only.  The ``net_total_minor`` column is updated
with signed integer deltas:
  - sale   → +amount_minor, sale_count  +1
  - return → -amount_minor, return_count+1
  - void   → -original_sale_amount, void_count+1

psycopg3 notes
==============
- Placeholders are $1, $2, … (server-side, safe from injection).
- conn.execute() returns a cursor; await cursor.fetchone() / .fetchall().
- Jsonb() wraps Python dicts for JSONB columns.
- async with conn.transaction(): commits on success, rolls back on exception.
"""
from __future__ import annotations

import logging
from datetime import date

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
    Apply a sale to the read model, then immediately resolve any parked
    returns/voids that were waiting for this sale to arrive.
    """
    await _upsert_daily_totals(
        conn,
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

    Returns "applied" | "parked".
    """
    parent_id = event.payload.parent_sale_id
    exists, _ = await _fetch_sale(conn, parent_id)
    if not exists:
        await _park_event(conn, event, parent_id)
        logger.debug("Parked return %s — parent sale %s not found", event.event_id, parent_id)
        return "parked"

    await _upsert_daily_totals(
        conn,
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

    Returns "applied" | "parked".

    The void nets out the FULL original sale amount — the VoidPayload carries
    no amount field; we look it up from the events table.
    """
    parent_id = event.payload.parent_sale_id
    exists, sale_amount = await _fetch_sale(conn, parent_id)
    if not exists:
        await _park_event(conn, event, parent_id)
        logger.debug("Parked void %s — parent sale %s not found", event.event_id, parent_id)
        return "parked"

    await _upsert_daily_totals(
        conn,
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
    Placeholder — event is logged in the events table.
    Full gift-card balance deduction and allowance reconciliation lands in
    Task 4 (gift-card protection).
    """
    # TODO (Task 4): SELECT … FOR UPDATE on gift_cards, deduct balance.
    return "applied"


async def _handle_loyalty(
    conn: AsyncConnection, event: LoyaltyEarnEvent | LoyaltyBurnEvent
) -> str:
    """
    Placeholder — event is logged in the events table.
    Convergent-balance update and NEGATIVE_BALANCE flag land in Task 5.
    """
    # TODO (Task 5): upsert loyalty_point_events, update balance, check flags.
    return "applied"


# =============================================================================
# Layer 4 — Orphan resolver
# =============================================================================

async def _resolve_parked(
    conn: AsyncConnection,
    *,
    parent_sale_id: str,
    sale_amount_minor: int,
) -> int:
    """
    Find every parked return/void waiting for ``parent_sale_id``, apply their
    effects to the read model, then delete them from parked_events.

    Called inside the same transaction that just applied the parent sale, so:
     - The advisory lock is already held for this store.
     - FOR UPDATE on parked_events rows prevents double-resolution if somehow
       two transactions raced (belt-and-suspenders; the advisory lock makes
       this impossible).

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
    for event_id, event_type, store_id, business_date, payload in rows:
        if event_type == "return":
            # Payload stored as JSONB — psycopg3 decodes to Python dict.
            returned_amount: int = int(payload["amount_minor"])
            await _upsert_daily_totals(
                conn,
                store_id,
                business_date,
                net_delta=-returned_amount,
                return_delta=1,
            )
        elif event_type == "void":
            # Void zeroes out the full original sale — amount known now.
            await _upsert_daily_totals(
                conn,
                store_id,
                business_date,
                net_delta=-sale_amount_minor,
                void_delta=1,
            )
        else:
            logger.warning(
                "Unexpected event_type '%s' in parked_events row %s — skipping",
                event_type, event_id,
            )
            continue

        resolved_ids.append(event_id)
        logger.debug("Resolved parked %s %s", event_type, event_id)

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

                # ── 2b. Apply to read models ──────────────────────────────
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
                        # Should never reach here — Pydantic discriminated union
                        # would have rejected an unknown event_type at parse time.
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
