"""
app/routers/events.py — HTTP routes for event ingestion and totals queries.

Routes
------
POST /events/batch
    Accepts a JSON array of mixed event types (sale, return, void, etc.) and
    ingests them atomically.  Returns per-event status and aggregate counts.

GET /stores/{store_id}/totals
    Returns store_daily_totals rows.  Reads from the Postgres read model under
    MVCC — concurrent readers always see a fully-committed snapshot, never a
    half-applied batch (the advisory lock + single transaction guarantee this).

Query params for GET /stores/{store_id}/totals
----------------------------------------------
  business_date (optional, YYYY-MM-DD)
      If supplied, return only the totals for that specific business day.
      If omitted, return all days for the store, newest first.
"""
from __future__ import annotations

from datetime import date

from fastapi import APIRouter, HTTPException, Query

from app.db.connection import get_pool
from app.models.events import (
    BatchRequest,
    BatchResponse,
    DailyTotals,
    StoreTotalsResponse,
)
from app.services.ingest import ingest_batch

router = APIRouter(tags=["ledger"])


# =============================================================================
# POST /events/batch
# =============================================================================

@router.post(
    "/events/batch",
    response_model=BatchResponse,
    summary="Ingest a batch of POS events",
    description=(
        "Accepts 1–1000 events (mixed types) and applies them atomically. "
        "Duplicate event_ids are silently skipped (idempotent). "
        "Returns per-event status: applied | duplicate | parked."
    ),
)
async def batch_ingest(request: BatchRequest) -> BatchResponse:
    return await ingest_batch(request.events)


# =============================================================================
# GET /stores/{store_id}/totals
# =============================================================================

@router.get(
    "/stores/{store_id}/totals",
    response_model=StoreTotalsResponse,
    summary="Query daily totals for a store",
    description=(
        "Reads from store_daily_totals (the denormalised read model). "
        "MVCC guarantees readers always see a fully-committed snapshot. "
        "Pass ?business_date=YYYY-MM-DD to query a specific day."
    ),
)
async def get_store_totals(
    store_id: str,
    business_date: date | None = Query(
        default=None,
        description="Filter to a specific business date (YYYY-MM-DD)",
    ),
) -> StoreTotalsResponse:
    pool = get_pool()

    async with pool.connection() as conn:
        if business_date is not None:
            cur = await conn.execute(
                """
                SELECT store_id, business_date, net_total_minor,
                       sale_count, return_count, void_count,
                       adjustment_total_minor, is_closed, closed_at, updated_at
                FROM   store_daily_totals
                WHERE  store_id      = $1
                  AND  business_date = $2
                ORDER  BY business_date DESC
                """,
                (store_id, business_date),
            )
        else:
            cur = await conn.execute(
                """
                SELECT store_id, business_date, net_total_minor,
                       sale_count, return_count, void_count,
                       adjustment_total_minor, is_closed, closed_at, updated_at
                FROM   store_daily_totals
                WHERE  store_id = $1
                ORDER  BY business_date DESC
                """,
                (store_id,),
            )

        rows = await cur.fetchall()

    if not rows:
        raise HTTPException(
            status_code=404,
            detail=f"No totals found for store '{store_id}'"
            + (f" on {business_date}" if business_date else ""),
        )

    totals = [
        DailyTotals(
            store_id=row[0],
            business_date=row[1],
            net_total_minor=row[2],
            sale_count=row[3],
            return_count=row[4],
            void_count=row[5],
            adjustment_total_minor=row[6],
            is_closed=row[7],
            closed_at=row[8],
            updated_at=row[9],
        )
        for row in rows
    ]

    return StoreTotalsResponse(store_id=store_id, totals=totals)
