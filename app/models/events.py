"""
app/models/events.py — Pydantic models for the POS event pipeline.

Design decisions captured here:
 - Money fields use StrictInt (not plain int) so Pydantic v2 rejects JSON
   floats at the boundary.  10.5 → ValidationError.  10 → fine.
 - Discriminated union on `event_type` lets FastAPI produce a precise
   per-type JSON Schema and give callers actionable validation errors.
 - All payload models are standalone so they can be reused by the
   reconciliation service without pulling in the full event wrapper.
"""
from __future__ import annotations

from datetime import date, datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field, StrictInt, field_validator


# =============================================================================
# Payload models
# =============================================================================

class SalePayload(BaseModel):
    """Amount the customer paid in integer minor units (e.g. cents)."""
    amount_minor: StrictInt

    @field_validator("amount_minor")
    @classmethod
    def positive(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("amount_minor must be > 0")
        return v


class ReturnPayload(BaseModel):
    """Partial or full return against a previous sale."""
    parent_sale_id: str = Field(..., min_length=1)
    # The returned amount — must not exceed the original sale (enforced at
    # the service layer, not here, so we keep the model pure).
    amount_minor: StrictInt

    @field_validator("amount_minor")
    @classmethod
    def positive(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("amount_minor must be > 0")
        return v


class VoidPayload(BaseModel):
    """Full void of a sale — amount comes from the original sale record."""
    parent_sale_id: str = Field(..., min_length=1)


class GiftCardRedeemPayload(BaseModel):
    """
    Redemption of a gift card — amount debited from the card's balance.

    ``allowance_id`` distinguishes the two redemption paths:
      - None   → online redemption (SELECT … FOR UPDATE, zero overspend)
      - set    → offline sync (settle the named allowance, allow flagged overspend)
    """
    card_id:      str = Field(..., min_length=1)
    amount_minor: StrictInt
    # Present only for offline-sync events arriving in /events/batch.
    allowance_id: str | None = None

    @field_validator("amount_minor")
    @classmethod
    def positive(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("amount_minor must be > 0")
        return v


class LoyaltyEarnPayload(BaseModel):
    """Points earned on a purchase — always a positive delta."""
    account_id: str = Field(..., min_length=1)
    points: StrictInt

    @field_validator("points")
    @classmethod
    def positive(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("points must be > 0 for an earn event")
        return v


class LoyaltyBurnPayload(BaseModel):
    """
    Points redeemed (burned) — the caller supplies the positive redemption
    quantity; the service layer stores it as a negative delta.

    ``is_offline`` distinguishes the two burn paths:
      False (default) → online burn: rejected if NEGATIVE_BALANCE flag is active.
      True            → offline burn: always accepted (preserves convergence).
    """
    account_id: str = Field(..., min_length=1)
    points: StrictInt
    is_offline: bool = False

    @field_validator("points")
    @classmethod
    def positive(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("points must be > 0 for a burn event")
        return v


# =============================================================================
# Event wrappers — common envelope + typed payload, discriminated by event_type
# =============================================================================

class _BaseEvent(BaseModel):
    """Fields shared by every event type."""
    event_id:      str      = Field(..., min_length=1,
                                   description="Caller-supplied idempotency key")
    store_id:      str      = Field(..., min_length=1)
    terminal_id:   str | None = None
    business_date: date
    occurred_at:   datetime  = Field(
        ..., description="Wall-clock time on the terminal (should be tz-aware)"
    )


class SaleEvent(_BaseEvent):
    event_type: Literal["sale"]
    payload:    SalePayload


class ReturnEvent(_BaseEvent):
    event_type: Literal["return"]
    payload:    ReturnPayload


class VoidEvent(_BaseEvent):
    event_type: Literal["void"]
    payload:    VoidPayload


class GiftCardRedeemEvent(_BaseEvent):
    event_type: Literal["giftcard_redeem"]
    payload:    GiftCardRedeemPayload


class LoyaltyEarnEvent(_BaseEvent):
    event_type: Literal["loyalty_earn"]
    payload:    LoyaltyEarnPayload


class LoyaltyBurnEvent(_BaseEvent):
    event_type: Literal["loyalty_burn"]
    payload:    LoyaltyBurnPayload


# Discriminated union — FastAPI uses this to validate & document the array.
AnyEvent = Annotated[
    SaleEvent
    | ReturnEvent
    | VoidEvent
    | GiftCardRedeemEvent
    | LoyaltyEarnEvent
    | LoyaltyBurnEvent,
    Field(discriminator="event_type"),
]


# =============================================================================
# Request / Response models
# =============================================================================

class BatchRequest(BaseModel):
    events: list[AnyEvent] = Field(..., min_length=1, max_length=1000)


class EventResult(BaseModel):
    event_id: str
    # applied  → written to events table and all read models updated
    # duplicate → event_id already seen; no-op (idempotent)
    # parked   → orphan return/void: logged but held until parent sale arrives
    # blocked_negative_balance → event logged but blocked by loyalty policy
    status: Literal["applied", "duplicate", "parked", "blocked_negative_balance"]
    seq:    int | None = None      # BIGSERIAL seq assigned by Postgres


class BatchResponse(BaseModel):
    results:   list[EventResult]
    applied:   int
    duplicate: int
    parked:    int


# =============================================================================
# GET /stores/{store_id}/totals response
# =============================================================================

class DailyTotals(BaseModel):
    store_id:               str
    business_date:          date
    net_total_minor:        int
    sale_count:             int
    return_count:           int
    void_count:             int
    adjustment_total_minor: int
    is_closed:              bool
    closed_at:              datetime | None
    updated_at:             datetime


class StoreTotalsResponse(BaseModel):
    store_id: str
    totals:   list[DailyTotals]
