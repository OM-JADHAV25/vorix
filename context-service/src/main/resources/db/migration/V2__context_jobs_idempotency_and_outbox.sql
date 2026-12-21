-- ============================================================================
-- Vorix Context Service — V2 Jobs, Dual Idempotency, Manifests & Outbox
-- Preserves V1 foundation tables verbatim without destructive or schema-drifting DDL.
-- ============================================================================

-- 1. Monotonic emergency JWT signing-key revocation state (CB01 Q-C3)
CREATE TABLE jwt_revocation_state (
    id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    highest_revocation_seq BIGINT NOT NULL DEFAULT 0 CHECK (highest_revocation_seq >= 0),
    revoked_kids TEXT NOT NULL DEFAULT '',
    last_manifest_id VARCHAR(128) NULL,
    last_signed_manifest TEXT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO jwt_revocation_state (id, highest_revocation_seq, revoked_kids, updated_at)
VALUES (1, 0, '', NOW())
ON CONFLICT (id) DO NOTHING;

-- 2. Dual-layer consumer idempotency tables (CB01 Q-D3 / R5)
CREATE TABLE consumed_events (
    consumer_name VARCHAR(100) NOT NULL,
    event_id UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_name, event_id)
);

CREATE INDEX idx_context_consumed_events_processed_at
    ON consumed_events (processed_at);

CREATE TABLE processed_logical_operations (
    consumer_name VARCHAR(100) NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    first_event_id UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_name, idempotency_key)
);

CREATE INDEX idx_context_processed_ops_processed_at
    ON processed_logical_operations (processed_at);

-- 3. Durable, leased, fenced indexing job lifecycle (CSD-12 + C0 Correction #1)
CREATE TABLE context_indexing_jobs (
    job_id UUID PRIMARY KEY,
    project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991),
    repository_id UUID NOT NULL,
    link_version BIGINT NOT NULL CHECK (link_version >= 1),
    default_branch VARCHAR(255) NULL,
    ref_name VARCHAR(255) NOT NULL,
    base_commit_sha VARCHAR(40) NULL
        CHECK (base_commit_sha IS NULL OR base_commit_sha ~ '^[0-9a-f]{40}$'),
    target_commit_sha VARCHAR(40) NULL
        CHECK (
            target_commit_sha IS NULL
            OR (
                target_commit_sha ~ '^[0-9a-f]{40}$'
                AND target_commit_sha <> '0000000000000000000000000000000000000000'
            )
        ),
    commit_resolution_source VARCHAR(32) NULL
        CHECK (
            commit_resolution_source IS NULL
            OR commit_resolution_source IN ('GIT_SERVICE_REF', 'GIT_SERVICE_COMPARE', 'CALLER_PINNED', 'PENDING_RESOLUTION')
        ),
    pull_request_number BIGINT NULL CHECK (pull_request_number IS NULL OR pull_request_number >= 1),
    trigger_type VARCHAR(32) NOT NULL
        CHECK (trigger_type IN ('REPOSITORY_LINKED', 'PUSH', 'PULL_REQUEST', 'MANUAL_REINDEX')),
    trigger_event_id UUID NULL,
    correlation_id VARCHAR(128) NULL,
    force_full BOOLEAN NOT NULL DEFAULT FALSE,
    priority SMALLINT NOT NULL DEFAULT 5 CHECK (priority BETWEEN 1 AND 10),
    job_dedup_key VARCHAR(320) NOT NULL,
    active_generation_id UUID NULL REFERENCES context_index_generations(generation_id) ON DELETE SET NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'QUEUED'
        CHECK (status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RUNNING', 'RETRY_WAIT', 'COMPLETED', 'FAILED', 'CANCELLED')),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    fencing_token BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    locked_by VARCHAR(128) NULL,
    locked_at TIMESTAMPTZ NULL,
    lease_expires_at TIMESTAMPTZ NULL,
    next_run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error_code VARCHAR(64) NULL,
    last_error_detail TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ NULL,

    CONSTRAINT chk_context_jobs_running_lease
        CHECK (status <> 'RUNNING' OR (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL))
);

CREATE UNIQUE INDEX uk_context_job_active_dedup
    ON context_indexing_jobs (job_dedup_key)
    WHERE status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RUNNING', 'RETRY_WAIT');

CREATE INDEX idx_context_jobs_claim
    ON context_indexing_jobs (priority ASC, next_run_at ASC, created_at ASC)
    WHERE status IN ('QUEUED', 'RETRY_WAIT');

CREATE INDEX idx_context_jobs_expired_lease
    ON context_indexing_jobs (lease_expires_at ASC)
    WHERE status = 'RUNNING';

CREATE INDEX idx_context_jobs_deferred
    ON context_indexing_jobs (repository_id, link_version, next_run_at ASC)
    WHERE status = 'DEFERRED_AWAITING_LINK';

CREATE INDEX idx_context_jobs_project_repo
    ON context_indexing_jobs (project_id, repository_id, created_at DESC);

-- 4. Per-attempt structured job error records
CREATE TABLE context_indexing_job_errors (
    error_id UUID PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES context_indexing_jobs(job_id) ON DELETE CASCADE,
    attempt_number INTEGER NOT NULL CHECK (attempt_number >= 1),
    stage VARCHAR(32) NOT NULL
        CHECK (stage IN ('AUTHORITY_CHECK', 'SNAPSHOT_FETCH', 'PARSE', 'EMBED', 'PERSIST', 'ACTIVATE')),
    error_code VARCHAR(64) NOT NULL,
    retryable BOOLEAN NOT NULL,
    retry_after_seconds INTEGER NULL CHECK (retry_after_seconds IS NULL OR retry_after_seconds >= 0),
    detail TEXT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_context_job_errors_job
    ON context_indexing_job_errors (job_id, attempt_number DESC);

-- 5. 1:1 companion generation manifest preserving V1 context_index_generations verbatim (CSD-08)
CREATE TABLE context_generation_manifests (
    generation_id UUID PRIMARY KEY REFERENCES context_index_generations(generation_id) ON DELETE CASCADE,
    parent_generation_id UUID NULL REFERENCES context_index_generations(generation_id) ON DELETE SET NULL,
    job_id UUID NULL REFERENCES context_indexing_jobs(job_id) ON DELETE SET NULL,
    index_mode VARCHAR(16) NOT NULL CHECK (index_mode IN ('FULL', 'INCREMENTAL')),
    parser_version VARCHAR(128) NOT NULL,
    embedding_provider VARCHAR(32) NOT NULL,
    embedding_model_id VARCHAR(64) NOT NULL,
    embedding_model_version VARCHAR(64) NOT NULL,
    embedding_dimensions SMALLINT NOT NULL CHECK (embedding_dimensions > 0),
    pull_request_number BIGINT NULL CHECK (pull_request_number IS NULL OR pull_request_number >= 1),
    total_files INTEGER NOT NULL DEFAULT 0 CHECK (total_files >= 0),
    indexed_files INTEGER NOT NULL DEFAULT 0 CHECK (indexed_files >= 0),
    skipped_files INTEGER NOT NULL DEFAULT 0 CHECK (skipped_files >= 0),
    reused_files INTEGER NOT NULL DEFAULT 0 CHECK (reused_files >= 0),
    chunks_count INTEGER NOT NULL DEFAULT 0 CHECK (chunks_count >= 0),
    symbols_count INTEGER NOT NULL DEFAULT 0 CHECK (symbols_count >= 0),
    duration_ms BIGINT NULL CHECK (duration_ms IS NULL OR duration_ms >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ NULL
);

-- 6. Leased, fenced transactional outbox (matching Vorix outbox conventions)
CREATE TABLE context_outbox_events (
    id UUID PRIMARY KEY,
    idempotency_key VARCHAR(255) NOT NULL,
    event_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    event_version VARCHAR(16) NOT NULL DEFAULT '2.0',
    correlation_id VARCHAR(128) NULL,
    causation_id VARCHAR(128) NULL,
    aggregate_type VARCHAR(64) NOT NULL DEFAULT 'CONTEXT_INDEX',
    aggregate_id VARCHAR(128) NOT NULL,
    topic VARCHAR(255) NOT NULL,
    partition_key VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    fencing_token BIGINT NOT NULL DEFAULT 0,
    locked_by VARCHAR(128) NULL,
    lease_expires_at TIMESTAMPTZ NULL,
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uk_context_outbox_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT uk_context_outbox_event_id UNIQUE (event_id),
    CONSTRAINT chk_context_outbox_status CHECK (status IN ('PENDING', 'PUBLISHING', 'PUBLISHED', 'FAILED')),
    CONSTRAINT chk_context_outbox_attempt_count CHECK (attempt_count >= 0),
    CONSTRAINT chk_context_outbox_fencing_token CHECK (fencing_token >= 0),
    CONSTRAINT chk_context_outbox_publishing_lease
        CHECK (status <> 'PUBLISHING' OR (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL))
);

CREATE INDEX idx_context_outbox_pending_retry
    ON context_outbox_events (next_retry_at ASC)
    WHERE status = 'PENDING';

CREATE INDEX idx_context_outbox_publishing_lease
    ON context_outbox_events (lease_expires_at ASC)
    WHERE status = 'PUBLISHING';
