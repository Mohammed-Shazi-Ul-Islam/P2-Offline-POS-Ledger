"""
app/services/rebuild.py — Deterministic read-model rebuild and hash verification.

What it does
============
1. ``totals_hash()``
   Queries store_daily_totals ordered by (store_id, business_date), serialises
   the financially significant columns as canonical JSON, and returns the
   SHA-256 hex digest.  Timestamps (created_at / updated_at) are excluded from
   the hash because they differ between original writes and replays.

2. ``rebuild_read_models()``
   Inside a single Postgres transaction:
     a. Capture the BEFORE hash.
     b. Truncate all rebuildable read-model tables (data derivable from events).
        Gift cards (master data) are NOT truncated — they cannot be rebuilt
        from the event log alone.
     c. Replay every event from ``events`` in strict ``seq ASC`` order using
        the SAME projection functions as the ingest pipeline.  day_close events
        are replayed by calling ``_mark_day_closed()`` instead of ``_do_close()``
        (which would hit ON CONFLICT on the already-existing event row).
     d. Capture the AFTER hash.
     e. Return both hashes so callers can assert they are identical.

Why replay order matters
=========================
Events are replayed in ``seq`` order (insertion order into the events table).
The projection functions handle out-of-order arrivals (parked_events) exactly
as the ingest pipeline does, so the final read model is deterministic.

psycopg3 lazy import
====================
Same guard used throughout the codebase.
"""
from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import date

logger = logging.getLogger(__name__)


# =============================================================================
# Result type (pure Python)
# =============================================================================

@dataclass
class RebuildResult:
    hash_before:    str
    hash_after:     str
    events_replayed: int
    hashes_match:   bool


# =============================================================================
# Hash helper
# =============================================================================

async def totals_hash(conn=None) -> str:
    """
    Return the SHA-256 hex digest of store_daily_totals.

    If ``conn`` is supplied (called inside a transaction), it is used directly.
    Otherwise a new connection is acquired from the pool.

    Serialisation format: each row becomes a JSON object with keys in
    alphabetical order; rows are separated by newlines and hashed together.
    Columns included: store_id, business_date, net_total_minor, sale_count,
    return_count, void_count, adjustment_total_minor, is_closed.
    (Timestamps excluded — non-deterministic between original + replay.)
    """
    if conn is None:
        from app.db.connection import get_pool  # lazy
        pool = get_pool()
        async with pool.connection() as _conn:
            return await _compute_hash(_conn)
    return await _compute_hash(conn)


async def _compute_hash(conn) -> str:
    cur = await conn.execute(
        """
        SELECT store_id, business_date, net_total_minor,
               sale_count, return_count, void_count,
               adjustment_total_minor, is_closed
        FROM   store_daily_totals
        ORDER  BY store_id ASC, business_date ASC
        """
    )
    rows = await cur.fetchall()

    lines = []
    for r in rows:
        obj = {
            "store_id":               r[0],
            "business_date":          str(r[1]),         # date → ISO string
            "net_total_minor":        int(r[2]),
            "sale_count":             int(r[3]),
            "return_count":           int(r[4]),
            "void_count":             int(r[5]),
            "adjustment_total_minor": int(r[6]),
            "is_closed":              bool(r[7]),
        }
        lines.append(json.dumps(obj, sort_keys=True, separators=(",", ":")))

    payload = "\n".join(lines).encode()
    return hashlib.sha256(payload).hexdigest()


# =============================================================================
# Rebuild
# =============================================================================

async def rebuild_read_models() -> RebuildResult:
    """
    Truncate all rebuildable read models and replay the full event log.
    Returns hashes before and after so callers can assert equality.
    """
    from app.db.connection import get_pool
    from app.services.ingest import (
        _apply_sale,
        _handle_return,
        _handle_void,
        _handle_giftcard_redeem,
    )
    from app.services.loyalty import apply_loyalty_earn, apply_loyalty_burn
    from app.services.day_close import _mark_day_closed
    from app.models.events import (
        SaleEvent, ReturnEvent, VoidEvent,
        GiftCardRedeemEvent, LoyaltyEarnEvent, LoyaltyBurnEvent,
        SalePayload, ReturnPayload, VoidPayload,
        GiftCardRedeemPayload, LoyaltyEarnPayload, LoyaltyBurnPayload,
    )

    pool = get_pool()
    async with pool.connection() as conn:

        # ── a. BEFORE hash (outside the truncate transaction) ─────────────
        hash_before = await _compute_hash(conn)
        logger.info("rebuild: BEFORE hash=%s", hash_before[:16])

        # ── b–d. Single transaction: truncate + replay ─────────────────────
        async with conn.transaction():

            # Truncate rebuildable tables in dependency order.
            # loyalty_point_events references loyalty_accounts → truncate first.
            # parked_events references nothing → safe to truncate anytime.
            # day_adjustments references nothing external → safe.
            # store_daily_totals referenced by nothing here → safe.
            await conn.execute(
                """
                TRUNCATE TABLE
                    loyalty_flags,
                    loyalty_point_events,
                    loyalty_accounts,
                    day_adjustments,
                    parked_events,
                    store_daily_totals
                RESTART IDENTITY
                """
            )
            logger.info("rebuild: read-model tables truncated")

            # Fetch all events in insertion order.
            cur = await conn.execute(
                """
                SELECT seq, event_id, store_id, terminal_id, event_type,
                       business_date, occurred_at, payload
                FROM   events
                ORDER  BY seq ASC
                """
            )
            rows = await cur.fetchall()
            logger.info("rebuild: replaying %d events", len(rows))

            replayed = 0
            for seq, event_id, store_id, terminal_id, event_type, \
                    business_date, occurred_at, payload in rows:

                match event_type:

                    case "day_close":
                        # Can't re-insert the event (already in events table).
                        # Directly mark the totals row as closed.
                        await _mark_day_closed(conn, store_id, business_date)

                    case "sale":
                        ev = SaleEvent(
                            event_id=event_id,
                            store_id=store_id,
                            terminal_id=terminal_id,
                            event_type="sale",
                            business_date=business_date,
                            occurred_at=occurred_at,
                            payload=SalePayload(
                                amount_minor=int(payload["amount_minor"])
                            ),
                        )
                        await _apply_sale(conn, ev)

                    case "return":
                        ev = ReturnEvent(
                            event_id=event_id,
                            store_id=store_id,
                            terminal_id=terminal_id,
                            event_type="return",
                            business_date=business_date,
                            occurred_at=occurred_at,
                            payload=ReturnPayload(
                                parent_sale_id=payload["parent_sale_id"],
                                amount_minor=int(payload["amount_minor"]),
                            ),
                        )
                        await _handle_return(conn, ev, seq)

                    case "void":
                        ev = VoidEvent(
                            event_id=event_id,
                            store_id=store_id,
                            terminal_id=terminal_id,
                            event_type="void",
                            business_date=business_date,
                            occurred_at=occurred_at,
                            payload=VoidPayload(
                                parent_sale_id=payload["parent_sale_id"],
                            ),
                        )
                        await _handle_void(conn, ev, seq)

                    case "giftcard_redeem":
                        ev = GiftCardRedeemEvent(
                            event_id=event_id,
                            store_id=store_id,
                            terminal_id=terminal_id,
                            event_type="giftcard_redeem",
                            business_date=business_date,
                            occurred_at=occurred_at,
                            payload=GiftCardRedeemPayload(
                                card_id=payload["card_id"],
                                amount_minor=int(payload["amount_minor"]),
                                allowance_id=payload.get("allowance_id"),
                            ),
                        )
                        await _handle_giftcard_redeem(conn, ev)

                    case "loyalty_earn":
                        await apply_loyalty_earn(
                            conn,
                            event_id=event_id,
                            account_id=payload["account_id"],
                            store_id=store_id,
                            points=int(payload["points"]),
                        )

                    case "loyalty_burn":
                        try:
                            await apply_loyalty_burn(
                                conn,
                                event_id=event_id,
                                account_id=payload["account_id"],
                                store_id=store_id,
                                points=int(payload["points"]),
                                # During rebuild, treat all burns as offline
                                # (we can't know if original was online/offline
                                # from the event alone).  Offline=True means
                                # convergent: apply without flag-blocking.
                                is_offline=True,
                            )
                        except Exception:
                            logger.exception(
                                "rebuild: failed to replay loyalty_burn %s", event_id
                            )

                    case _:
                        logger.warning(
                            "rebuild: unknown event_type '%s' (seq=%s) — skipped",
                            event_type, seq,
                        )

                replayed += 1

        # ── d. AFTER hash ─────────────────────────────────────────────────
        hash_after = await _compute_hash(conn)
        logger.info(
            "rebuild: AFTER hash=%s replayed=%d match=%s",
            hash_after[:16], replayed, hash_before == hash_after,
        )

    return RebuildResult(
        hash_before=hash_before,
        hash_after=hash_after,
        events_replayed=replayed,
        hashes_match=(hash_before == hash_after),
    )
