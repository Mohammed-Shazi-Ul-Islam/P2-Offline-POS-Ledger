from __future__ import annotations

import httpx
import pytest

from harness import run_load


@pytest.mark.asyncio
async def test_send_batch_retries_502(monkeypatch):
    responses = iter((httpx.Response(502), httpx.Response(200)))
    calls = []

    async def fake_post(client, path, body):
        calls.append((path, body))
        return next(responses)

    async def no_wait(_delay):
        return None

    monkeypatch.setattr(run_load, "_post", fake_post)
    monkeypatch.setattr(run_load.asyncio, "sleep", no_wait)

    errors = []
    await run_load._send_batch(object(), [{"event_id": "once"}], errors)

    assert len(calls) == 2
    assert errors == []


@pytest.mark.asyncio
async def test_send_batch_retries_timeout(monkeypatch):
    calls = 0

    async def fake_post(client, path, body):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ReadTimeout("upstream response timed out")
        return httpx.Response(200)

    async def no_wait(_delay):
        return None

    monkeypatch.setattr(run_load, "_post", fake_post)
    monkeypatch.setattr(run_load.asyncio, "sleep", no_wait)

    errors = []
    await run_load._send_batch(object(), [{"event_id": "once"}], errors)

    assert calls == 2
    assert errors == []
