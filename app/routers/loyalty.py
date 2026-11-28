"""
app/routers/loyalty.py — Read endpoint for loyalty account state.

GET /loyalty/{account_id}
  Returns current balance_points, store_id, and any active policy flags.
"""
from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from app.services.loyalty import AccountNotFoundError, get_loyalty_account

router = APIRouter(prefix="/loyalty", tags=["loyalty"])


class LoyaltyAccountResponse(BaseModel):
    account_id:     str
    store_id:       str
    balance_points: int
    active_flags:   list[str]


@router.get("/{account_id}", response_model=LoyaltyAccountResponse)
async def read_loyalty_account(account_id: str) -> LoyaltyAccountResponse:
    """
    Return the current loyalty balance and any active policy flags.

    ``balance_points`` is the denormalised running total kept in
    ``loyalty_accounts``.  The authoritative value is
    ``SELECT SUM(delta_points) FROM loyalty_point_events WHERE account_id = …``
    — these are always identical unless the DB is mid-rebuild.
    """
    try:
        state = await get_loyalty_account(account_id)
    except AccountNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))

    return LoyaltyAccountResponse(
        account_id=state.account_id,
        store_id=state.store_id,
        balance_points=state.balance_points,
        active_flags=state.active_flags,
    )
