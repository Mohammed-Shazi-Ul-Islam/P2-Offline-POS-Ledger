"""
tests/conftest.py — Shared pytest fixtures.

Design note — lazy app import
------------------------------
``app.main`` imports ``psycopg_pool`` (psycopg v3).  Pure unit / Hypothesis
tests (Pydantic model validation, arithmetic properties) must NOT require a
live Postgres or the psycopg3 package.  Therefore the FastAPI ``app`` object
is imported lazily, inside the fixture function, so it is only evaluated when
an integration test actually requests the ``client`` fixture.

Running tests
-------------
Pure tests (no DB, no psycopg3 required):
    pytest -m "not integration"

Integration tests (requires docker-compose up):
    pytest -m integration
"""
from __future__ import annotations

import asyncio
import os
import sys

import pytest
import pytest_asyncio

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

# Point tests at a local Postgres when running outside Docker.
# Override via env var: DATABASE_URL=... pytest
os.environ.setdefault(
    "DATABASE_URL",
    "postgresql://pos:pospassword@localhost:5432/posdb",
)


# ---------------------------------------------------------------------------
# Async HTTP client — lazy import so pure tests never load psycopg_pool.
# ---------------------------------------------------------------------------
@pytest_asyncio.fixture
async def client():
    # These imports happen only when an integration test requests this fixture.
    from httpx import AsyncClient, ASGITransport  # noqa: PLC0415
    from app.main import app                       # noqa: PLC0415

    async with app.router.lifespan_context(app):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            yield ac
