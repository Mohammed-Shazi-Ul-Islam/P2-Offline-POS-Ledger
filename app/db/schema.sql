-- =============================================================================
-- POS Ledger — PostgreSQL 16 Schema
-- All money values are integer minor units (cents). No floats, ever.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 1. EVENTS — append-only immutable event log
--    Every state change produces exactly one row here.  Read models are
--    deterministically rebuildable by replaying this table in seq order.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS events (
    seq             BIGSERIAL       PRIMARY KEY,
    -- Caller-supplied idempotency key; UNIQUE deduplicates at-least-once delivery.
    event_id        TEXT            UNIQUE NOT NULL,
    store_id        TEXT            NOT NULL,
    terminal_id     TEXT,                           -- NULL for server-generated events
    -- Enum-like: sale | return | void | giftcard_redeem | loyalty_earn |
    --            loyalty_burn | day_close
    event_type      TEXT            NOT NULL,
    business_date   DATE            NOT NULL,
    occurred_at     TIMESTAMPTZ     NOT NULL,       -- wall-clock time on the terminal
    ingested_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    payload         JSONB           NOT NULL
);

-- Hot path: list all events for a store on a given business day.
CREATE INDEX IF NOT EXISTS idx_events_store_date
    ON events (store_id, business_date);

-- Useful for type-filtered queries (e.g. "all day_close events").
CREATE INDEX IF NOT EXISTS idx_events_type
    ON events (event_type);

-- Ordering within a store for sequential replay.
CREATE INDEX IF NOT EXISTS idx_events_store_seq
    ON events (store_id, seq);


-- ---------------------------------------------------------------------------
-- 2. PARKED_EVENTS — orphan returns / voids waiting for their parent sale
--    When a return/void arrives before its referenced sale_id, the event is
--    held here.  On parent arrival the worker resolves it in the same txn.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS parked_events (
    id              BIGSERIAL       PRIMARY KEY,
    event_id        TEXT            UNIQUE NOT NULL,
    store_id        TEXT            NOT NULL,
    terminal_id     TEXT,
    event_type      TEXT            NOT NULL        CHECK (event_type IN ('return', 'void')),
    business_date   DATE            NOT NULL,
    occurred_at     TIMESTAMPTZ     NOT NULL,
    payload         JSONB           NOT NULL,
    -- The sale event_id this row is waiting for.
    parent_sale_id  TEXT            NOT NULL,
    parked_at       TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

-- Primary lookup: "are there any parked events waiting for this sale_id?"
CREATE INDEX IF NOT EXISTS idx_parked_parent_sale
    ON parked_events (parent_sale_id);

CREATE INDEX IF NOT EXISTS idx_parked_store
    ON parked_events (store_id);


-- ---------------------------------------------------------------------------
-- 3. STORE_DAILY_TOTALS — read model (denormalised, rebuildable from events)
--    One row per (store, business_date).  Updated inside the same transaction
--    that appends to the event log so readers see consistent snapshots.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS store_daily_totals (
    store_id                TEXT        NOT NULL,
    business_date           DATE        NOT NULL,
    -- Running totals in minor units.
    net_total_minor         BIGINT      NOT NULL DEFAULT 0,
    sale_count              INT         NOT NULL DEFAULT 0,
    return_count            INT         NOT NULL DEFAULT 0,
    void_count              INT         NOT NULL DEFAULT 0,
    -- Sum of day_adjustment amounts posted into this business day.
    adjustment_total_minor  BIGINT      NOT NULL DEFAULT 0,
    -- Set to TRUE when the day_close event is processed at 02:00.
    is_closed               BOOLEAN     NOT NULL DEFAULT FALSE,
    closed_at               TIMESTAMPTZ,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, business_date)
);


-- ---------------------------------------------------------------------------
-- 4. DAY_ADJUSTMENTS — late events re-booked into the next open business day
--    A late event for an already-closed business_date never mutates that
--    closed day's total.  Instead one row is inserted here and the amount is
--    added to the NEXT open day's adjustment_total_minor.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS day_adjustments (
    id                      BIGSERIAL       PRIMARY KEY,
    -- References the event_id in the events table.
    event_id                TEXT            UNIQUE NOT NULL,
    store_id                TEXT            NOT NULL,
    -- The business_date the event originally belonged to (now closed).
    original_business_date  DATE            NOT NULL,
    -- The open business_date this adjustment was posted into.
    booked_business_date    DATE            NOT NULL,
    amount_minor            BIGINT          NOT NULL,
    created_at              TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_day_adj_store
    ON day_adjustments (store_id);

CREATE INDEX IF NOT EXISTS idx_day_adj_booked_date
    ON day_adjustments (store_id, booked_business_date);


-- ---------------------------------------------------------------------------
-- 5. GIFT_CARDS
--    balance_minor is the authoritative online balance.
--    overspend_minor accumulates flagged overage discovered on offline sync.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gift_cards (
    card_id                 TEXT        PRIMARY KEY,
    -- Current live balance in minor units.
    balance_minor           BIGINT      NOT NULL DEFAULT 0,
    -- Maximum offline overspend permitted for this card.
    overspend_limit_minor   BIGINT      NOT NULL DEFAULT 0,
    -- Set TRUE when a sync reveals the card was overspent.
    is_flagged              BOOLEAN     NOT NULL DEFAULT FALSE,
    -- Cumulative overspend discovered across all offline syncs.
    overspend_minor         BIGINT      NOT NULL DEFAULT 0,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- ---------------------------------------------------------------------------
-- 6. GIFT_CARD_ALLOWANCES — offline escrow granted to terminals
--    Before a terminal goes offline, the server grants it an allowance so it
--    can process gift-card redemptions without connectivity.
--
--    Invariant enforced at grant time:
--        SUM(amount_minor) WHERE card_id = X AND status = 'ACTIVE'
--        <= gift_cards.balance_minor + gift_cards.overspend_limit_minor
--
--    Online spend is capped at:
--        balance_minor - MAX(0, total_active_allowances - overspend_limit_minor)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gift_card_allowances (
    allowance_id    TEXT        PRIMARY KEY,
    card_id         TEXT        NOT NULL REFERENCES gift_cards (card_id),
    terminal_id     TEXT        NOT NULL,
    store_id        TEXT        NOT NULL,
    amount_minor    BIGINT      NOT NULL CHECK (amount_minor > 0),
    -- ACTIVE  → terminal is offline and holding this allowance
    -- SETTLED → offline redemptions have been reconciled
    -- EXPIRED → allowance was revoked without being used
    status          TEXT        NOT NULL DEFAULT 'ACTIVE'
                                CHECK (status IN ('ACTIVE', 'SETTLED', 'EXPIRED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Lookup active allowances for a card to enforce the grant invariant.
CREATE INDEX IF NOT EXISTS idx_allowances_card_status
    ON gift_card_allowances (card_id, status);

CREATE INDEX IF NOT EXISTS idx_allowances_terminal
    ON gift_card_allowances (terminal_id, status);


-- ---------------------------------------------------------------------------
-- 7. LOYALTY_ACCOUNTS — per-customer loyalty wallet
--    balance_points is a denormalised cache; the authoritative value is
--    computed as SUM(delta_points) over loyalty_point_events for the account.
--    (Convergent CRDT-style: order of arrival does not change the final sum.)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS loyalty_accounts (
    account_id      TEXT        PRIMARY KEY,
    store_id        TEXT        NOT NULL,
    -- Denormalised running balance — updated atomically with each event.
    balance_points  BIGINT      NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_loyalty_store
    ON loyalty_accounts (store_id);


-- ---------------------------------------------------------------------------
-- 8. LOYALTY_POINT_EVENTS — immutable per-event delta log
--    Each loyalty_earn / loyalty_burn produces one row.
--    UNIQUE on event_id deduplicates replays.
--    Final balance = SUM(delta_points) — independent of arrival order.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS loyalty_point_events (
    id              BIGSERIAL   PRIMARY KEY,
    event_id        TEXT        UNIQUE NOT NULL,    -- same event_id as in events table
    account_id      TEXT        NOT NULL REFERENCES loyalty_accounts (account_id),
    -- positive = earn, negative = burn
    delta_points    BIGINT      NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_loyalty_point_events_account
    ON loyalty_point_events (account_id);


-- ---------------------------------------------------------------------------
-- 9. LOYALTY_FLAGS — policy enforcement flags
--    NEGATIVE_BALANCE: set when a convergent balance dips below 0.
--    While is_active = TRUE, further burns (online and offline) are blocked.
--    Resolved automatically once balance_points returns >= 0.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS loyalty_flags (
    id              BIGSERIAL       PRIMARY KEY,
    account_id      TEXT            NOT NULL REFERENCES loyalty_accounts (account_id),
    -- e.g. 'NEGATIVE_BALANCE'
    flag_type       TEXT            NOT NULL,
    is_active       BOOLEAN         NOT NULL DEFAULT TRUE,
    flagged_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    resolved_at     TIMESTAMPTZ
);

-- Hot path: "does this account have any active flags?"
CREATE INDEX IF NOT EXISTS idx_loyalty_flags_active
    ON loyalty_flags (account_id, is_active)
    WHERE is_active = TRUE;
