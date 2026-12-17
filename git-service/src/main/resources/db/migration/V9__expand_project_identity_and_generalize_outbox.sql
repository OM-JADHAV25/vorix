-- Expand phase (Q-G1): safe for both empty local DBs and non-local environments with existing data.
-- Non-local deployments must drain/reconcile any legacy UUID project_id rows and pre-v2 outbox events before V10.

ALTER TABLE connected_repositories
    ALTER COLUMN project_id DROP NOT NULL;

ALTER TABLE connected_repositories
    ADD COLUMN project_id_v2 BIGINT NULL,
    ADD COLUMN link_version BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN linked_at TIMESTAMPTZ NULL,
    ADD COLUMN linked_by_user_id UUID NULL,
    ADD COLUMN unlinked_at TIMESTAMPTZ NULL,
    ADD COLUMN deactivated_at TIMESTAMPTZ NULL;

ALTER TABLE connected_repositories
    ADD CONSTRAINT chk_connected_repo_project_id_v2_safe_int
        CHECK (project_id_v2 IS NULL OR (project_id_v2 > 0 AND project_id_v2 <= 9007199254740991)),
    ADD CONSTRAINT chk_connected_repo_link_version_non_negative
        CHECK (link_version >= 0),
    ADD CONSTRAINT chk_connected_repo_inactive_must_be_unlinked
        CHECK (is_active = TRUE OR project_id_v2 IS NULL);

-- Generalize transactional outbox for multi-event publication (Q-D3)
ALTER TABLE analysis_outbox_events
    ALTER COLUMN delivery_id DROP NOT NULL;

ALTER TABLE analysis_outbox_events
    ADD COLUMN event_type VARCHAR(100) NOT NULL DEFAULT 'ANALYSIS_REQUESTED',
    ADD COLUMN event_version VARCHAR(16) NOT NULL DEFAULT '2.0',
    ADD COLUMN correlation_id VARCHAR(128) NULL,
    ADD COLUMN causation_id VARCHAR(128) NULL,
    ADD COLUMN aggregate_type VARCHAR(64) NOT NULL DEFAULT 'REPOSITORY',
    ADD COLUMN aggregate_id VARCHAR(128) NULL;

-- Dual-layer consumer idempotency tables (Q-D3 / R5)
CREATE TABLE consumed_events (
    consumer_name VARCHAR(100) NOT NULL,
    event_id UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_name, event_id)
);

CREATE TABLE processed_logical_operations (
    consumer_name VARCHAR(100) NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    first_event_id UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_name, idempotency_key)
);
