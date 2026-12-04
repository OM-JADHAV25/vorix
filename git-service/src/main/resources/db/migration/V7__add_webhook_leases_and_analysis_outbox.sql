ALTER TABLE webhook_events
    ADD COLUMN locked_by VARCHAR(128) NULL,
    ADD COLUMN locked_at TIMESTAMP NULL,
    ADD COLUMN lease_expires_at TIMESTAMP NULL,
    ADD COLUMN fencing_token BIGINT NOT NULL DEFAULT 0;

ALTER TABLE webhook_events
    ADD CONSTRAINT chk_webhook_events_fencing_token
        CHECK (fencing_token >= 0);

CREATE INDEX idx_webhook_processing_lease
    ON webhook_events (lease_expires_at)
    WHERE status = 'PROCESSING';

CREATE TABLE analysis_outbox_events (
    id UUID PRIMARY KEY,
    delivery_id VARCHAR(255) NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    event_id UUID NOT NULL,
    topic VARCHAR(255) NOT NULL,
    partition_key VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    fencing_token BIGINT NOT NULL DEFAULT 0,
    locked_by VARCHAR(128) NULL,
    lease_expires_at TIMESTAMP NULL,
    next_retry_at TIMESTAMP NOT NULL DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    published_at TIMESTAMP NULL,
    last_error TEXT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
    updated_at TIMESTAMP NOT NULL DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),

    CONSTRAINT uk_analysis_outbox_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT uk_analysis_outbox_event_id UNIQUE (event_id),
    CONSTRAINT chk_analysis_outbox_status
        CHECK (status IN ('PENDING', 'PUBLISHING', 'PUBLISHED', 'FAILED')),
    CONSTRAINT chk_analysis_outbox_attempt_count
        CHECK (attempt_count >= 0),
    CONSTRAINT chk_analysis_outbox_fencing_token
        CHECK (fencing_token >= 0),
    CONSTRAINT chk_analysis_outbox_publishing_lease
        CHECK (status <> 'PUBLISHING' OR lease_expires_at IS NOT NULL)
);

CREATE INDEX idx_analysis_outbox_delivery_id
    ON analysis_outbox_events (delivery_id);

CREATE INDEX idx_analysis_outbox_pending_retry
    ON analysis_outbox_events (next_retry_at)
    WHERE status = 'PENDING';

CREATE INDEX idx_analysis_outbox_publishing_lease
    ON analysis_outbox_events (lease_expires_at)
    WHERE status = 'PUBLISHING';
