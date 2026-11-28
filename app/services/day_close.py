"""
app/services/day_close.py — Business day close service.

Closing a day
=============
1. Acquire per-store advisory lock (transaction-scoped).
2. Insert a deterministic ``day_close`` event into the append-only log.
   event_id = "day_close:{store_id}:{business_date}" — deterministic so that
   closing is idempotent: if the event already exists ON CONFLICT DO NOTHING
   returns no row and we short-circuit without touching the totals row again.
3. Mark ``store_daily_totals.is_closed = TRUE`` for (store_id, business_date).

Idempotency guarantee
=====================
Calling close_day() twice for the same (store_id, business_date) is safe.
The second call returns CloseDayResult(already_closed=True) with zero DB side-effects.

Thread-safety
=============
The advisory lock prevents two replicas from racing to close the same day.
If api-1 is mid-close and api-2 receives a close request, api-2 blocks on
pg_advisory_xact_lock() until api-1's transaction commits, then api-2's
INSERT hits ON CONFLICT DO NOTHING and returns already_closed=True.

Design note — psycopg imports
==============================
psycopg (v3) is NOT installed in the host sandbox (only psycopg2 is available).
To allow pure-Python unit tests (test_day_close.py TestCutoffDate, TestCloseDayResult)
to import this module without psycopg, we guard all psycopg-dependent symbols
inside TYPE_CHECKING and move runtime imports into the functions that need them.
The dataclass CloseDayResult and the pure helper _cutoff_date are always importable.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    # Only used by type-checkers; not imported at runtime on the host.
    from psycopg import AsyncConnection  # noqa: F401

logger = logging.getLogger(__name__)


# =============================================================================
# Result type  (pure Python — no psycopg dependency)
# =============================================================================

@dataclass
class CloseDayResult:
    store_id:       str
    business_date:  date
    already_closed: bool
    event_seq:      int | None      = None
    closed_at:      datetime | None = None


# =============================================================================
# Business-date helper  (pure Python — no psycopg dependency)
# =============================================================================

def _cutoff_date(now: datetime) -> date:
    """
    Return the latest business date that should already be closed by ``now``.

    A business day X runs from the morning of date X until 02:00 on date X+1.
    So:
      - At 02:30 on Nov 28  → Nov 27 should be closed  (now.date() - 1 day)
      - At 01:30 on Nov 28  → Nov 26 should be closed  (now.date() - 2 days)
        (Nov 27 is still running; it won't close until 02:00 Nov 28)
    """
    if now.hour >= 2:
        return (now - timedelta(days=1)).date()
    return (now - timedelta(days=2)).date()


# =============================================================================
# Public API  (requires psycopg at runtime — imported lazily inside functions)
# =============================================================================

async def close_day(
    store_id:      str,
    business_date: date,
) -> CloseDayResult:
    """
    Atomically close a store's business day.

    Acquires the per-store advisory lock, inserts the day_close event, and
    marks the totals row as closed — all in one transaction.

    Safe to call from:
      - The admin HTTP endpoint (POST /stores/{id}/close-day)
      - The day_close_worker (automated 02:00 close)
    """
    from app.db.connection import get_pool  # lazy — avoids psycopg at import time

    pool = get_pool()
    async with pool.connection() as conn:
        async with conn.transaction():
            # Advisory lock — same hash as the ingest pipeline uses, so a
            # concurrent ingest batch for this store will block until we commit.
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtext($1))",
                (store_id,),
            )
            return await _do_close(conn, store_id, business_date)


async def close_day_in_conn(
    conn,
    store_id:      str,
    business_date: date,
) -> CloseDayResult:
    """
    Close a day using an ALREADY-OPEN connection with the advisory lock held.
    Used by the worker when batching multiple stores under one connection.
    Caller is responsible for opening the transaction and lock.
    """
    return await _do_close(conn, store_id, business_date)


# =============================================================================
# Inner implementation (must run inside an open transaction)
# =============================================================================

async def _do_close(
    conn,
    store_id:      str,
    business_date: date,
) -> CloseDayResult:
    """
    Core close logic.  Transaction + advisory lock must already be held.
    """
    from psycopg.types.json import Jsonb  # lazy — runtime only

    # Deterministic event_id — guarantees idempotency across replicas.
    event_id = f"day_close:{store_id}:{business_date}"
    now      = datetime.now(tz=timezone.utc)

    # ── 1. Try to insert the day_close event ──────────────────────────────
    cur = await conn.execute(
        """
        INSERT INTO events
            (event_id, store_id, terminal_id, event_type,
             business_date, occurred_at, payload)
        VALUES ($1, $2, NULL, 'day_close', $3, $4, $5)
        ON CONFLICT (event_id) DO NOTHING
        RETURNING seq
        """,
        (
            event_id,
            store_id,
            business_date,
            now,
            Jsonb({"closed_by": "day_close_service", "closed_at": now.isoformat()}),
        ),
    )
    row = await cur.fetchone()

    if row is None:
        # ON CONFLICT — this day was already closed.
        logger.info(
            "close_day: store=%s date=%s already closed (idempotent skip).",
            store_id, business_date,
        )
        return CloseDayResult(
            store_id=store_id,
            business_date=business_date,
            already_closed=True,
        )

    seq = int(row[0])

    # ── 2. Mark the totals row as closed ──────────────────────────────────
    # INSERT … ON CONFLICT handles the case where no events landed that day
    # (the row doesn't exist yet — create it already closed).
    await conn.execute(
        """
        INSERT INTO store_daily_totals
            (store_id, business_date, is_closed, closed_at)
        VALUES ($1, $2, TRUE, $3)
        ON CONFLICT (store_id, business_date) DO UPDATE
            SET is_closed  = TRUE,
                closed_at  = EXCLUDED.closed_at,
                updated_at = NOW()
        """,
        (store_id, business_date, now),
    )

    logger.info(
        "close_day: store=%s date=%s closed (event seq=%d).",
        store_id, business_date, seq,
    )

    return CloseDayResult(
        store_id=store_id,
        business_date=business_date,
        already_closed=False,
        event_seq=seq,
        closed_at=now,
    )


# =============================================================================
# Rebuild helper — mark a day closed WITHOUT re-inserting the event
# =============================================================================

async def _mark_day_closed(
    conn,
    store_id:      str,
    business_date,
) -> None:
    """
    Used by the rebuild pipeline to mark a business day as closed during
    event-log replay.

    Unlike ``_do_close``, this function does NOT try to insert a day_close
    event into the events table (the event already exists there — we're
    replaying it).  It only updates store_daily_totals.

    Safe to call inside an open transaction.
    """
    from datetime import datetime, timezone
    now = datetime.now(tz=timezone.utc)
    await conn.execute(
        """
        INSERT INTO store_daily_totals
            (store_id, business_date, is_closed, closed_at)
        VALUES ($1, $2, TRUE, $3)
        ON CONFLICT (store_id, business_date) DO UPDATE
            SET is_closed  = TRUE,
                closed_at  = EXCLUDED.closed_at,
                updated_at = NOW()
        """,
        (store_id, business_date, now),
    )
