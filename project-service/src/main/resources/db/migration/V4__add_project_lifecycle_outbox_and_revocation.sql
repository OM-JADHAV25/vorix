ALTER TABLE projects
    ADD COLUMN lifecycle_version BIGINT NOT NULL DEFAULT 1;

ALTER TABLE projects
    ADD CONSTRAINT chk_projects_lifecycle_version_positive
        CHECK (lifecycle_version >= 1);

CREATE TABLE project_outbox_events (
    id UUID PRIMARY KEY,
    idempotency_key VARCHAR(255) NOT NULL,
    event_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    event_version VARCHAR(16) NOT NULL DEFAULT '2.0',
    correlation_id VARCHAR(128) NULL,
    causation_id VARCHAR(128) NULL,
    aggregate_type VARCHAR(64) NOT NULL DEFAULT 'PROJECT',
    aggregate_id VARCHAR(128) NOT NULL,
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

    CONSTRAINT uk_project_outbox_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT uk_project_outbox_event_id UNIQUE (event_id),
    CONSTRAINT chk_project_outbox_status CHECK (status IN ('PENDING', 'PUBLISHING', 'PUBLISHED', 'FAILED')),
    CONSTRAINT chk_project_outbox_attempt_count CHECK (attempt_count >= 0),
    CONSTRAINT chk_project_outbox_fencing_token CHECK (fencing_token >= 0),
    CONSTRAINT chk_project_outbox_publishing_lease CHECK (status <> 'PUBLISHING' OR lease_expires_at IS NOT NULL)
);

CREATE INDEX idx_project_outbox_pending_retry
    ON project_outbox_events (next_retry_at)
    WHERE status = 'PENDING';

CREATE INDEX idx_project_outbox_publishing_lease
    ON project_outbox_events (lease_expires_at)
    WHERE status = 'PUBLISHING';

CREATE TABLE jwt_revocation_state (
    id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    highest_revocation_seq BIGINT NOT NULL DEFAULT 0 CHECK (highest_revocation_seq >= 0),
    revoked_kids TEXT NOT NULL DEFAULT '',
    last_manifest_id VARCHAR(128) NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO jwt_revocation_state (id, highest_revocation_seq, revoked_kids, updated_at)
VALUES (1, 0, '', NOW())
ON CONFLICT (id) DO NOTHING;
