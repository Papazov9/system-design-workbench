-- ============================================================
-- 01-sportingtech-bet-placement / V1__init.sql
-- ============================================================

CREATE TABLE bet (
    id                BIGSERIAL PRIMARY KEY,
    public_id         UUID NOT NULL UNIQUE,
    user_id           BIGINT NOT NULL,
    bet_type          VARCHAR(16) NOT NULL,
    stake_amount      NUMERIC(18,4) NOT NULL CHECK (stake_amount > 0),
    stake_currency    CHAR(3) NOT NULL,
    total_odds        NUMERIC(18,6) NOT NULL CHECK (total_odds >= 1),
    potential_payout  NUMERIC(18,4) NOT NULL,
    status            VARCHAR(16) NOT NULL,
    placed_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    settled_at        TIMESTAMPTZ,
    idempotency_key   VARCHAR(64) NOT NULL,
    version           INT NOT NULL DEFAULT 0,
    UNIQUE (user_id, idempotency_key)
);
CREATE INDEX idx_bet_user_status ON bet(user_id, status);
CREATE INDEX idx_bet_placed_at  ON bet(placed_at);

CREATE TABLE bet_leg (
    id              BIGSERIAL PRIMARY KEY,
    bet_id          BIGINT NOT NULL REFERENCES bet(id) ON DELETE CASCADE,
    event_id        BIGINT NOT NULL,
    market_id       BIGINT NOT NULL,
    selection_id    BIGINT NOT NULL,
    odds_price      NUMERIC(18,6) NOT NULL,
    odds_version    BIGINT NOT NULL,
    leg_status      VARCHAR(16) NOT NULL,
    settled_result  VARCHAR(16)
);
CREATE INDEX idx_leg_event ON bet_leg(event_id);
CREATE INDEX idx_leg_bet   ON bet_leg(bet_id);

-- Idempotency record (foundations §1)
CREATE TABLE idempotency_record (
    key            VARCHAR(64) PRIMARY KEY,
    user_id        BIGINT NOT NULL,
    request_hash   CHAR(64) NOT NULL,
    response_body  JSONB,
    response_code  INT,
    status         VARCHAR(16) NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at   TIMESTAMPTZ
);
CREATE INDEX idx_idem_created ON idempotency_record(created_at);

-- Outbox (foundations §2)
CREATE TABLE outbox_event (
    id              BIGSERIAL PRIMARY KEY,
    aggregate_type  VARCHAR(64) NOT NULL,
    aggregate_id    VARCHAR(64) NOT NULL,
    event_type      VARCHAR(64) NOT NULL,
    payload         JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox_event(id) WHERE published_at IS NULL;

-- Reference data: events / markets / selections (small read-side, normally owned by another service)
CREATE TABLE event (
    id            BIGINT PRIMARY KEY,
    name          VARCHAR(256) NOT NULL,
    starts_at     TIMESTAMPTZ NOT NULL,
    status        VARCHAR(16) NOT NULL DEFAULT 'OPEN'
);

CREATE TABLE selection (
    id            BIGINT PRIMARY KEY,
    event_id      BIGINT NOT NULL REFERENCES event(id),
    market_id     BIGINT NOT NULL,
    label         VARCHAR(64) NOT NULL,
    current_price NUMERIC(18,6) NOT NULL,
    current_version BIGINT NOT NULL DEFAULT 1,
    suspended     BOOLEAN NOT NULL DEFAULT false
);
CREATE INDEX idx_selection_event ON selection(event_id);
