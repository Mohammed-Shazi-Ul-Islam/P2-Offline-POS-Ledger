"""
tests/conftest.py — Shared pytest fixtures.

At this stage the fixtures are minimal scaffolding.  Later tasks will add:
 - An async test database connection (pointing at a test-specific schema).
 - Per-test transaction rollback for isolation.
 - FastAPI TestClient / AsyncClient with the full app.
"""
from __future__ import annotations

import os

import pytest
import pytest_asyncio
from httpx import AsyncClient, ASGITransport

# Point tests at a local Postgres if running outside Docker.
# Override via env var: TEST_DATABASE_URL=... pytest
os.environ.setdefault(
    "DATABASE_URL",
    "postgresql://pos:pospassword@localhost:5432/posdb",
)

from app.main import app  # noqa: E402  (import after env is set)


# ---------------------------------------------------------------------------
# Async HTTP client wired directly to the ASGI app (no network hop needed).
# ---------------------------------------------------------------------------
@pytest_asyncio.fixture
async def client():
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as ac:
        yield ac
