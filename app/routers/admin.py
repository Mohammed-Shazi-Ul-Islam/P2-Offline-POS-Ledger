"""
app/routers/admin.py — Internal / admin endpoints.

These endpoints are NOT intended for POS terminals.  They are for:
  - Ops tooling (closing a business day manually / triggering catch-up)
  - The day_close_worker calling the close logic via HTTP (optional)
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
