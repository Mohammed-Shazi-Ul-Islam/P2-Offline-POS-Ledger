"""
app/routers/gift_cards.py — HTTP layer for gift card operations.

Endpoints
=========
  POST   /gift-cards                              Create a new gift card
  GET    /gift-cards/{card_id}                    Read card state
  POST   /gift-cards/{card_id}/allowances         Grant offline allowance
  POST   /gift-cards/{card_id}/redeem-online      Online redemption
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, StrictInt, field_validator

from app.services.gift_card import (
    AllowanceGrantResult,
    AllowanceInvariantError,
    CardAlreadyExistsError,
    CardNotFoundError,
    InsufficientBalanceError,
    create_gift_card,
    get_card,
    grant_allowance,
    redeem_online,
)

router = APIRouter(prefix="/gift-cards", tags=["gift-cards"])


# =============================================================================
# Request / Response Pydantic models
# =============================================================================

class CreateCardRequest(BaseModel):
    card_id:               str    = Field(..., min_length=1)
    balance_minor:         StrictInt
    overspend_limit_minor: StrictInt = Field(default=0)

    @field_validator("balance_minor")
    @classmethod
    def balance_non_negative(cls, v: int) -> int:
        if v < 0:
            raise ValueError("balance_minor must be >= 0")
        return v

    @field_validator("overspend_limit_minor")
    @classmethod
    def limit_non_negative(cls, v: int) -> int:
        if v < 0:
            raise ValueError("overspend_limit_minor must be >= 0")
        return v


class CreateCardResponse(BaseModel):
    card_id:               str
    balance_minor:         int
    overspend_limit_minor: int
    is_flagged:            bool
    overspend_minor:       int


class GrantAllowanceRequest(BaseModel):
    terminal_id:  str    = Field(..., min_length=1)
    store_id:     str    = Field(..., min_length=1)
    amount_minor: StrictInt

    @field_validator("amount_minor")
    @classmethod
    def positive(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("amount_minor must be > 0")
        return v


class GrantAllowanceResponse(BaseModel):
    allowance_id: str
    card_id:      str
    terminal_id:  str
    amount_minor: int


class RedeemOnlineRequest(BaseModel):
    """
    ``event_id`` is the caller-supplied idempotency key — re-sending the same
    event_id is a safe no-op (the INSERT hits ON CONFLICT DO NOTHING).
    """
    event_id:      str    = Field(..., min_length=1)
    store_id:      str    = Field(..., min_length=1)
    terminal_id:   str | None = None
    amount_minor:  StrictInt
    business_date: date
    occurred_at:   datetime

    @field_validator("amount_minor")
    @classmethod
    def positive(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("amount_minor must be > 0")
        return v


class RedeemOnlineResponse(BaseModel):
    card_id:      str
    amount_minor: int
    new_balance:  int
    event_seq:    int


class CardStateResponse(BaseModel):
    card_id:               str
    balance_minor:         int
    overspend_limit_minor: int
    is_flagged:            bool
    overspend_minor:       int
    active_allowances:     list[dict[str, Any]]


# =============================================================================
# Endpoints
# =============================================================================

@router.post("", status_code=201, response_model=CreateCardResponse)
async def create_card(body: CreateCardRequest) -> CreateCardResponse:
    """
    Create a new gift card.

    Returns 409 if ``card_id`` already exists.
    """
    try:
        state = await create_gift_card(
            card_id=body.card_id,
            balance_minor=body.balance_minor,
            overspend_limit_minor=body.overspend_limit_minor,
        )
    except CardAlreadyExistsError as exc:
        raise HTTPException(status_code=409, detail=str(exc))

    return CreateCardResponse(
        card_id=state.card_id,
        balance_minor=state.balance_minor,
        overspend_limit_minor=state.overspend_limit_minor,
        is_flagged=state.is_flagged,
        overspend_minor=state.overspend_minor,
    )


@router.get("/{card_id}", response_model=CardStateResponse)
async def read_card(card_id: str) -> CardStateResponse:
    """Return current balance, active allowances, and overspend status."""
    try:
        state = await get_card(card_id)
    except CardNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))

    return CardStateResponse(
        card_id=state.card_id,
        balance_minor=state.balance_minor,
        overspend_limit_minor=state.overspend_limit_minor,
        is_flagged=state.is_flagged,
        overspend_minor=state.overspend_minor,
        active_allowances=state.active_allowances,
    )


@router.post("/{card_id}/allowances", status_code=201, response_model=GrantAllowanceResponse)
async def grant_card_allowance(
    card_id: str,
    body: GrantAllowanceRequest,
) -> GrantAllowanceResponse:
    """
    Grant an offline terminal allowance.

    Returns 409 if granting would violate ``A + x <= B + L``.
    """
    try:
        result = await grant_allowance(
            card_id=card_id,
            terminal_id=body.terminal_id,
            store_id=body.store_id,
            amount_minor=body.amount_minor,
        )
    except CardNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except AllowanceInvariantError as exc:
        raise HTTPException(status_code=409, detail=str(exc))

    return GrantAllowanceResponse(
        allowance_id=result.allowance_id,
        card_id=result.card_id,
        terminal_id=result.terminal_id,
        amount_minor=result.amount_minor,
    )


@router.post("/{card_id}/redeem-online", response_model=RedeemOnlineResponse)
async def redeem_card_online(
    card_id: str,
    body: RedeemOnlineRequest,
) -> RedeemOnlineResponse:
    """
    Online gift-card redemption with zero overspend guarantee.

    - Effective balance = B - max(0, A - L); rejects if requested > effective.
    - Idempotent on ``event_id`` — duplicate requests are safe.
    Returns 409 on insufficient balance.
    """
    try:
        result = await redeem_online(
            card_id=card_id,
            amount_minor=body.amount_minor,
            event_id=body.event_id,
            store_id=body.store_id,
            terminal_id=body.terminal_id,
            business_date=body.business_date,
            occurred_at=body.occurred_at,
        )
    except CardNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except InsufficientBalanceError as exc:
        raise HTTPException(status_code=409, detail=str(exc))

    return RedeemOnlineResponse(
        card_id=result.card_id,
        amount_minor=result.amount_minor,
        new_balance=result.new_balance,
        event_seq=result.event_seq,
    )
