"""
app/worker/day_close.py — Day-close background worker.

CURRENT STATE: Placeholder heartbeat loop only.
Full implementation (02:00 store-day cutoff, advisory locks, day_close event
insertion, adjustment re-booking) arrives in a later task.

Run via docker-compose 'worker' service:
    command: ["python", "-m", "app.worker.day_close"]
"""
from __future__ import annotations

import asyncio
import logging
import os
import signal

logger = logging.getLogger(__name__)

# How often the worker wakes to check whether any store needs a day close.
POLL_INTERVAL_SECONDS: int = int(os.getenv("DAY_CLOSE_POLL_INTERVAL", "60"))


async def run() -> None:
    logger.info(
        "day_close_worker started — poll interval %ds (placeholder).",
        POLL_INTERVAL_SECONDS,
    )

    # Graceful shutdown on SIGTERM / SIGINT.
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop_event.set)

    while not stop_event.is_set():
        logger.info("[day_close_worker] heartbeat — no stores to close yet.")
        # TODO (Task N): Query stores whose current time >= 02:00, acquire
        #                advisory lock, write day_close event, re-book late events.
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=POLL_INTERVAL_SECONDS)
        except asyncio.TimeoutError:
            pass  # Normal — just means the stop event wasn't set.

    logger.info("day_close_worker shutting down cleanly.")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    asyncio.run(run())
