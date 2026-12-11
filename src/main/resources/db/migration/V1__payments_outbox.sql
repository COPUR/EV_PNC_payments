SELECT pg_advisory_xact_lock(748291044);
CREATE TABLE IF NOT EXISTS public.payment_authorizations (
    tenant_id VARCHAR(64) NOT NULL, payment_id VARCHAR(64) NOT NULL, driver_ref VARCHAR(128) NOT NULL, contract_id VARCHAR(64) NOT NULL, emaid VARCHAR(64) NOT NULL,
    pre_auth_minor BIGINT NOT NULL CHECK (pre_auth_minor > 0), captured_minor BIGINT CHECK (captured_minor IS NULL OR (captured_minor >= 0 AND captured_minor <= pre_auth_minor)),
    currency CHAR(3) NOT NULL DEFAULT 'TRY' CHECK (currency ~ '^[A-Z]{3}$'), cdr_id VARCHAR(64), psp_attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (psp_attempt_count >= 0),
    state VARCHAR(32) NOT NULL CHECK (state IN ('AUTHORIZED','CAPTURE_PENDING_RETRY','CAPTURED','RELEASED','REFUNDED')),
    idempotency_key VARCHAR(128) NOT NULL, invoice_id VARCHAR(64), version BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1), created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, payment_id), CONSTRAINT uq_pay_auth_cdr UNIQUE (tenant_id, cdr_id), CONSTRAINT uq_pay_auth_idem UNIQUE (tenant_id, idempotency_key));
ALTER TABLE public.payment_authorizations ADD COLUMN IF NOT EXISTS invoice_id VARCHAR(64);
CREATE INDEX IF NOT EXISTS idx_pay_auth_tenant_driver ON public.payment_authorizations (tenant_id, driver_ref, created_at DESC);
CREATE TABLE IF NOT EXISTS public.payment_captures (
    capture_id UUID PRIMARY KEY, tenant_id VARCHAR(64) NOT NULL, payment_id VARCHAR(64) NOT NULL, cdr_id VARCHAR(64) NOT NULL, attempt_no INTEGER NOT NULL CHECK (attempt_no >= 1),
    requested_minor BIGINT NOT NULL CHECK (requested_minor >= 0), captured_minor BIGINT CHECK (captured_minor IS NULL OR captured_minor >= 0), currency CHAR(3) NOT NULL DEFAULT 'TRY',
    psp_status VARCHAR(32) NOT NULL CHECK (psp_status IN ('TIMEOUT','DECLINED','CAPTURED','RELEASED')), idempotency_key VARCHAR(128) NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (tenant_id, payment_id) REFERENCES public.payment_authorizations (tenant_id, payment_id), CONSTRAINT uq_pay_cap_attempt UNIQUE (tenant_id, payment_id, attempt_no));
CREATE UNIQUE INDEX IF NOT EXISTS uq_pay_cap_captured_cdr ON public.payment_captures (tenant_id, cdr_id) WHERE psp_status = 'CAPTURED';
CREATE TABLE IF NOT EXISTS public.driver_daily_spend (
    tenant_id VARCHAR(64) NOT NULL, driver_ref VARCHAR(128) NOT NULL, spend_date DATE NOT NULL,
    currency CHAR(3) NOT NULL DEFAULT 'TRY' CHECK (currency ~ '^[A-Z]{3}$'),
    spent_minor BIGINT NOT NULL DEFAULT 0 CHECK (spent_minor >= 0),
    daily_cap_minor BIGINT NOT NULL DEFAULT 150000 CHECK (daily_cap_minor >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY (tenant_id, driver_ref, spend_date, currency));
ALTER TABLE public.driver_daily_spend ADD COLUMN IF NOT EXISTS currency CHAR(3) NOT NULL DEFAULT 'TRY';
ALTER TABLE public.driver_daily_spend DROP CONSTRAINT IF EXISTS driver_daily_spend_pkey;
ALTER TABLE public.driver_daily_spend ADD PRIMARY KEY (tenant_id, driver_ref, spend_date, currency);
CREATE TABLE IF NOT EXISTS public.payment_outbox_events (
    outbox_id UUID PRIMARY KEY, sequence_no BIGSERIAL NOT NULL, producer_service VARCHAR(64) NOT NULL DEFAULT 'payments' CHECK (producer_service = 'payments'),
    tenant_id VARCHAR(64) NOT NULL, aggregate_type VARCHAR(64) NOT NULL CHECK (aggregate_type = 'PAYMENT'), aggregate_id VARCHAR(128) NOT NULL, aggregate_version BIGINT NOT NULL DEFAULT 1 CHECK (aggregate_version >= 1),
    driver_ref VARCHAR(128), event_id UUID NOT NULL, event_type VARCHAR(64) NOT NULL, topic VARCHAR(128) NOT NULL, partition_key VARCHAR(256) NOT NULL,
    payload_json JSONB NOT NULL, headers_json JSONB NOT NULL DEFAULT '{}'::jsonb, correlation_id VARCHAR(128), traceparent VARCHAR(128),
    status VARCHAR(24) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','IN_FLIGHT','PUBLISHED','FAILED','DEAD_LETTER')),
    worker_id VARCHAR(128), claim_token UUID, claimed_at TIMESTAMPTZ, lease_expires_at TIMESTAMPTZ, attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0), max_attempts INTEGER NOT NULL DEFAULT 0 CHECK (max_attempts >= 0),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), published_at TIMESTAMPTZ, kafka_partition INTEGER, kafka_offset BIGINT, last_error VARCHAR(512), created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_pay_outbox_sequence_no UNIQUE (sequence_no), CONSTRAINT uq_pay_outbox_event_id UNIQUE (event_id));
CREATE INDEX IF NOT EXISTS idx_pay_outbox_relay_poll ON public.payment_outbox_events (sequence_no ASC) INCLUDE (producer_service, topic, partition_key, status, next_attempt_at, lease_expires_at) WHERE status IN ('PENDING','IN_FLIGHT','FAILED');
CREATE INDEX IF NOT EXISTS idx_pay_outbox_hol_partition ON public.payment_outbox_events (topic, partition_key, sequence_no ASC) WHERE status IN ('PENDING','IN_FLIGHT','FAILED');
CREATE INDEX IF NOT EXISTS idx_pay_outbox_tenant_seq ON public.payment_outbox_events (tenant_id, sequence_no DESC);
CREATE INDEX IF NOT EXISTS idx_pay_outbox_tenant_driver ON public.payment_outbox_events (tenant_id, producer_service, driver_ref);
