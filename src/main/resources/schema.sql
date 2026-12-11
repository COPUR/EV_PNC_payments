CREATE TABLE IF NOT EXISTS payment_saga (
    payment_id       VARCHAR(128) PRIMARY KEY,
    driver_ref       VARCHAR(128) NOT NULL,
    pre_auth_minor   BIGINT       NOT NULL CHECK (pre_auth_minor > 0),
    captured_minor   BIGINT       CHECK (captured_minor IS NULL OR (captured_minor >= 0 AND captured_minor <= pre_auth_minor)),
    currency         VARCHAR(16)  NOT NULL,
    state            VARCHAR(32)  NOT NULL CHECK (state IN ('AUTHORIZED', 'CAPTURED', 'REFUNDED')),
    psp_capture_cnt  INT          NOT NULL DEFAULT 0 CHECK (psp_capture_cnt >= 0),
    updated_at       TIMESTAMPTZ  NOT NULL
);

CREATE TABLE IF NOT EXISTS payment_outbox (
    seq            BIGSERIAL    NOT NULL,
    event_id       VARCHAR(64)  PRIMARY KEY,
    topic          VARCHAR(128) NOT NULL,
    partition_key  VARCHAR(128) NOT NULL,
    event_type     VARCHAR(128) NOT NULL,
    payment_state  VARCHAR(32)  NOT NULL CHECK (payment_state IN ('AUTHORIZED', 'CAPTURED', 'REFUNDED')),
    minor_amount   BIGINT       NOT NULL,
    currency       VARCHAR(16)  NOT NULL,
    payload        TEXT         NOT NULL,
    status         VARCHAR(16)  NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PUBLISHED')),
    attempts       INT          NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    created_at     TIMESTAMPTZ  NOT NULL,
    published_at   TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_payment_outbox_status_seq
    ON payment_outbox (status, seq);

CREATE INDEX IF NOT EXISTS idx_payment_outbox_partition_seq
    ON payment_outbox (partition_key, seq);

CREATE TABLE IF NOT EXISTS processed_messages (
    consumer      VARCHAR(128) NOT NULL,
    ce_id         VARCHAR(128) NOT NULL,
    payment_id    VARCHAR(128) NOT NULL,
    processed_at  TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (consumer, ce_id)
);

CREATE INDEX IF NOT EXISTS idx_processed_messages_consumer_payment
    ON processed_messages (consumer, payment_id);
