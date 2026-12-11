CREATE TABLE IF NOT EXISTS payment_saga (
    payment_id       VARCHAR(128) PRIMARY KEY,
    driver_ref       VARCHAR(128) NOT NULL,
    pre_auth_minor   BIGINT       NOT NULL CHECK (pre_auth_minor > 0),
    captured_minor   BIGINT,
    currency         VARCHAR(16)  NOT NULL,
    state            VARCHAR(32)  NOT NULL,
    psp_capture_cnt  INT          NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ  NOT NULL
);

CREATE TABLE IF NOT EXISTS payment_outbox (
    event_id       VARCHAR(64)  PRIMARY KEY,
    topic          VARCHAR(128) NOT NULL,
    partition_key  VARCHAR(128) NOT NULL,
    event_type     VARCHAR(128) NOT NULL,
    payment_state  VARCHAR(32)  NOT NULL,
    minor_amount   BIGINT       NOT NULL,
    currency       VARCHAR(16)  NOT NULL,
    payload        TEXT         NOT NULL,
    status         VARCHAR(16)  NOT NULL DEFAULT 'PENDING',
    attempts       INT          NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ  NOT NULL,
    published_at   TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_payment_outbox_status_created
    ON payment_outbox (status, created_at);

CREATE TABLE IF NOT EXISTS processed_messages (
    consumer      VARCHAR(128) NOT NULL,
    ce_id         VARCHAR(128) NOT NULL,
    payment_id    VARCHAR(128) NOT NULL,
    processed_at  TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (consumer, ce_id)
);
