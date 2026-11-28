"""
app/worker/day_close.py — Automated 02:00 business-day close worker.

How it works
============
The worker polls every DAY_CLOSE_POLL_INTERVAL seconds (default: 60).
On each tick it:

  1. Waits until 02:00 UTC has passed.
  2. Closes only yesterday's open business-day rows. Older dates can still be
     closed manually through the admin endpoint.

  3. For each matching (store_id, business_date) pair, calls close_day() under
     the per-store advisory lock.

Timezone note
=============
UTC is used throughout.  A production deployment would store a timezone
per store in a ``stores`` table and compute cutoff_date per store's local
time.  For this assessment UTC is consistent and correct.

Graceful shutdown
=================
SIGTERM / SIGINT set a stop_event; the poll loop drains the current tick
before exiting.  Docker sends SIGTERM on ``docker compose stop``.
"""
from __future__ import annotations

import asyncio
import logging
import os
import signal
from datetime import datetime, timezone

from app.db.connection import init_pool, close_pool, get_pool
from app.services.day_close import close_day, _cutoff_date  # re-export from service

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS: int = int(os.getenv("DAY_CLOSE_POLL_INTERVAL", "60"))


# =============================================================================
# Core tick — find and close overdue days
# =============================================================================

async def _run_tick(now: datetime) -> None:
    """
    Close open store-days for yesterday, only after 02:00 UTC.
    """
    if now.hour < 2:
        logger.debug("day_close_worker: before 02:00 UTC; skipping scheduled close.")
        return

    cutoff = _cutoff_date(now)
    pool   = get_pool()

    # Scheduled closing targets yesterday only; historical dates are manual.
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT store_id, business_date
            FROM   store_daily_totals
            WHERE  business_date = %s
              AND  is_closed      = FALSE
            ORDER  BY store_id ASC
            """,
            (cutoff,),
        )
        store_days = await cur.fetchall()

    if not store_days:
        logger.debug("day_close_worker: no open store-days for %s.", cutoff)
        return

    logger.info(
        "day_close_worker: %d store-day(s) for %s — closing now.",
        len(store_days), cutoff,
    )

    for store_id, business_date in store_days:
        try:
            result = await close_day(store_id, business_date)
            if result.already_closed:
                # Another replica beat us — advisory lock serialised this.
                logger.debug(
                    "day_close_worker: %s/%s already closed (race winner was another replica).",
                    store_id, business_date,
                )
            else:
                logger.info(
                    "day_close_worker: closed %s/%s (event seq=%s).",
                    store_id, business_date, result.event_seq,
                )
        except Exception:
            # Log and continue — don't let one store's failure block others.
            logger.exception(
                "day_close_worker: ERROR closing %s/%s — will retry on next tick.",
                store_id, business_date,
            )


# =============================================================================
# Main loop
# =============================================================================

async def run() -> None:
    """
    Main entry point — initialises the DB pool then polls in a loop.
    Handles graceful shutdown on SIGTERM / SIGINT.
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    logger.info(
        "day_close_worker starting — poll interval %ds, UTC cutoff logic.",
        POLL_INTERVAL_SECONDS,
    )

    # ── Pool initialisation ───────────────────────────────────────────────
    await init_pool()
    logger.info("day_close_worker: DB pool ready.")

    # ── Graceful shutdown ─────────────────────────────────────────────────
    stop_event = asyncio.Event()
    loop       = asyncio.get_running_loop()

    def _handle_signal(sig):
        logger.info("day_close_worker: received signal %s — stopping.", sig)
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _handle_signal, sig)
        except NotImplementedError:
            # Windows doesn't support add_signal_handler for all signals.
            pass

    # ── Poll loop ─────────────────────────────────────────────────────────
    while not stop_event.is_set():
        now = datetime.now(tz=timezone.utc)
        logger.debug("day_close_worker: tick at %s.", now.isoformat())

        try:
            await _run_tick(now)
        except Exception:
            logger.exception("day_close_worker: unhandled error in tick — continuing.")

        # Sleep until next poll, waking early on shutdown signal.
        try:
            await asyncio.wait_for(
                stop_event.wait(),
                timeout=POLL_INTERVAL_SECONDS,
            )
        except asyncio.TimeoutError:
            pass  # Normal — poll interval elapsed with no shutdown.

    # ── Teardown ──────────────────────────────────────────────────────────
    logger.info("day_close_worker: draining DB pool.")
    await close_pool()
    logger.info("day_close_worker: shutdown complete.")


if __name__ == "__main__":
    asyncio.run(run())
