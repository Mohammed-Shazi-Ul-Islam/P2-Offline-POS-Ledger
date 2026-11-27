"""
app/db/connection.py — Async connection pool (psycopg v3).

A single AsyncConnectionPool is created at application startup and shared
across all request handlers.  Pool parameters are intentionally conservative:
 - min_size=2  keeps two warm connections open at idle
 - max_size=10 caps per-replica connections (2 replicas × 10 = 20 total,
               well within Postgres' default max_connections=100)
"""
from __future__ import annotations

import os

from psycopg_pool import AsyncConnectionPool

# ---------------------------------------------------------------------------
# Module-level singleton — initialised in app lifespan, never None after that.
# ---------------------------------------------------------------------------
_pool: AsyncConnectionPool | None = None


def get_pool() -> AsyncConnectionPool:
    """Return the live pool.  Raises if called before init_pool()."""
    if _pool is None:
        raise RuntimeError("Connection pool has not been initialised yet.")
    return _pool


async def init_pool() -> None:
    """Open the pool.  Called once from FastAPI lifespan on startup."""
    global _pool
    dsn = os.environ["DATABASE_URL"]
    _pool = AsyncConnectionPool(
        conninfo=dsn,
        min_size=2,
        max_size=10,
        # open=False means we control the moment we open (await pool.open()).
        open=False,
    )
    await _pool.open(wait=True)  # wait=True blocks until min_size conns are ready


async def close_pool() -> None:
    """Drain and close the pool.  Called from FastAPI lifespan on shutdown."""
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None
