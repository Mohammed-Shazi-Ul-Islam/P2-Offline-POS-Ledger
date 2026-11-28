"""
app/main.py — FastAPI application entry point.

Responsibilities:
 - Manage connection-pool lifecycle via FastAPI lifespan.
 - Register domain routers.
 - Expose GET /health for load-balancer probes and round-robin verification.
"""
from __future__ import annotations

import os
import socket
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app.db.connection import init_pool, close_pool, get_pool
from app.routers import events      as events_router
from app.routers import admin       as admin_router
from app.routers import gift_cards  as gift_cards_router
from app.routers import loyalty     as loyalty_router


# ---------------------------------------------------------------------------
# Lifespan: open pool on startup, drain on shutdown.
# ---------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    await init_pool()
    yield
    await close_pool()


# ---------------------------------------------------------------------------
# Application factory
# ---------------------------------------------------------------------------
app = FastAPI(
    title="POS Ledger API",
    version="0.5.0",
    lifespan=lifespan,
)

# Domain routers
app.include_router(events_router.router)
app.include_router(admin_router.router)
app.include_router(gift_cards_router.router)
app.include_router(loyalty_router.router)


# ---------------------------------------------------------------------------
# Health endpoint
# ---------------------------------------------------------------------------
@app.get("/health", tags=["ops"])
async def health() -> JSONResponse:
    """
    Returns the replica identity and a live DB connectivity probe.

    Curl this repeatedly through Nginx to verify round-robin:
        for i in $(seq 10); do curl -s http://localhost:8080/health | python3 -m json.tool; done
    """
    replica_id = os.getenv("REPLICA_ID", socket.gethostname())

    try:
        pool = get_pool()
        async with pool.connection() as conn:
            row = await conn.execute("SELECT current_database(), version()")
            db_name, pg_version = (await row.fetchone()) or ("?", "?")
        db_status = "ok"
    except Exception as exc:
        return JSONResponse(
            status_code=503,
            content={
                "status": "degraded",
                "replica": replica_id,
                "db": "unreachable",
                "error": str(exc),
            },
        )

    return JSONResponse(
        status_code=200,
        content={
            "status": "ok",
            "replica": replica_id,
            "db": db_status,
            "db_name": db_name,
            "pg_version": pg_version,
        },
    )
