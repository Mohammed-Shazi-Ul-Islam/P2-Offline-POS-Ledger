"""
app/routers/admin.py — Internal / admin endpoints.

These endpoints are NOT intended for POS terminals.  They are for:
  - Ops tooling (closing a business day manually / triggering catch-up)
  - The day_close_worker calling the close logic via HTTP (optional)
  - Rebuild verification during testing and incident recovery
  - Integration testing

In a production deployment, Nginx should restrict these paths to
internal networks.  For the assessment they are open on port 8080
but clearly documented as admin-only.
"""
from __future__ import annotations

from datetime import date

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from app.services.day_close import CloseDayResult, close_day

router = APIRouter(prefix="/admin", tags=["admin"])


# =============================================================================
# Request / Response models
# =============================================================================

class CloseDayRequest(BaseModel):
    business_date: date


class CloseDayResponse(BaseModel):
    store_id:       str
    business_date:  date
    already_closed: bool
    event_seq:      int | None      = None
    closed_at:      str | None      = None   # ISO 8601 string
    message:        str


class TotalsHashResponse(BaseModel):
    sha256: str
    row_count: int


class RebuildResponse(BaseModel):
    hash_before:     str
    hash_after:      str
    events_replayed: int
    hashes_match:    bool
    message:         str


# =============================================================================
# POST /admin/stores/{store_id}/close-day
# =============================================================================

@router.post(
    "/stores/{store_id}/close-day",
    response_model=CloseDayResponse,
    summary="Close a store's business day",
    description=(
        "Idempotent — calling twice for the same (store_id, business_date) "
        "is safe; the second call returns already_closed=true with no DB changes. "
        "Acquires the same per-store advisory lock as the ingest pipeline so "
        "concurrent ingest batches see the closed state atomically."
    ),
)
async def close_store_day(
    store_id: str,
    body:     CloseDayRequest,
) -> CloseDayResponse:
    try:
        result: CloseDayResult = await close_day(store_id, body.business_date)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    return CloseDayResponse(
        store_id=result.store_id,
        business_date=result.business_date,
        already_closed=result.already_closed,
        event_seq=result.event_seq,
        closed_at=result.closed_at.isoformat() if result.closed_at else None,
        message=(
            f"Day {result.business_date} for store '{store_id}' was already closed."
            if result.already_closed
            else f"Day {result.business_date} for store '{store_id}' closed successfully."
        ),
    )


# =============================================================================
# GET /admin/totals-hash
# =============================================================================

@router.get(
    "/totals-hash",
    response_model=TotalsHashResponse,
    summary="SHA-256 of store_daily_totals",
    description=(
        "Queries all rows from store_daily_totals ordered by (store_id, business_date), "
        "serialises financially significant columns as canonical JSON, and returns "
        "the SHA-256 hex digest.  Used to verify that a rebuild is lossless."
    ),
)
async def get_totals_hash() -> TotalsHashResponse:
    from app.services.rebuild import totals_hash
    from app.db.connection import get_pool

    pool = get_pool()
    async with pool.connection() as conn:
        digest = await totals_hash(conn)
        cur = await conn.execute("SELECT COUNT(*) FROM store_daily_totals")
        row = await cur.fetchone()
        count = int(row[0])

    return TotalsHashResponse(sha256=digest, row_count=count)


# =============================================================================
# POST /admin/rebuild
# =============================================================================

@router.post(
    "/rebuild",
    response_model=RebuildResponse,
    summary="Rebuild all read models from the event log",
    description=(
        "DESTRUCTIVE: truncates store_daily_totals, day_adjustments, parked_events, "
        "loyalty_accounts, loyalty_point_events, and loyalty_flags, then replays every "
        "event from the events table in seq ASC order. "
        "Returns the SHA-256 hash of store_daily_totals before and after — they must match. "
        "Gift card tables are NOT touched (they are not rebuildable from the event log alone)."
    ),
)
async def rebuild_read_models_endpoint() -> RebuildResponse:
    try:
        from app.services.rebuild import rebuild_read_models
        result = await rebuild_read_models()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    return RebuildResponse(
        hash_before=result.hash_before,
        hash_after=result.hash_after,
        events_replayed=result.events_replayed,
        hashes_match=result.hashes_match,
        message=(
            "Rebuild complete — hashes match ✓"
            if result.hashes_match
            else "⚠ Rebuild complete but hashes DO NOT match — projection bug!"
        ),
    )
