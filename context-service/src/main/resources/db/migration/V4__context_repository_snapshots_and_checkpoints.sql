-- ============================================================================
-- Vorix Context Service — V4 Repository Snapshots, Manifests & C4 Checkpoints
-- Additive migration preserving V1 foundation tables and V2/V3 schema verbatim.
-- ============================================================================

-- 1. Acquired & staged repository snapshot metadata (C4)
CREATE TABLE context_repository_snapshots (
    snapshot_id UUID PRIMARY KEY,
    project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991),
    repository_id UUID NOT NULL,
    link_version BIGINT NOT NULL CHECK (link_version >= 1),
    requested_ref VARCHAR(255) NOT NULL CHECK (length(btrim(requested_ref)) > 0),
    resolved_commit_sha VARCHAR(40) NOT NULL
        CHECK (
            resolved_commit_sha ~ '^[0-9a-f]{40}$'
            AND resolved_commit_sha <> '0000000000000000000000000000000000000000'
        ),
    base_commit_sha VARCHAR(40) NULL
        CHECK (base_commit_sha IS NULL OR base_commit_sha ~ '^[0-9a-f]{40}$'),
    commit_resolution_source VARCHAR(32) NOT NULL
        CHECK (commit_resolution_source IN ('GIT_SERVICE_REF', 'GIT_SERVICE_COMPARE', 'CALLER_PINNED')),
    job_id UUID NOT NULL REFERENCES context_indexing_jobs(job_id) ON DELETE CASCADE,
    fencing_token BIGINT NOT NULL CHECK (fencing_token >= 0),
    acquisition_status VARCHAR(24) NOT NULL
        CHECK (acquisition_status IN ('ACQUIRING', 'READY', 'FAILED', 'INVALIDATED', 'CLEANED')),
    acquisition_strategy VARCHAR(24) NOT NULL
        CHECK (acquisition_strategy IN ('FULL_ARCHIVE', 'INCREMENTAL_BLOBS', 'REUSED_SNAPSHOT')),
    reused_from_snapshot_id UUID NULL REFERENCES context_repository_snapshots(snapshot_id) ON DELETE SET NULL,
    staging_workspace_name VARCHAR(128) NULL,
    archive_sha256 CHAR(64) NULL CHECK (archive_sha256 IS NULL OR archive_sha256 ~ '^[0-9a-f]{64}$'),
    manifest_sha256 CHAR(64) NULL CHECK (manifest_sha256 IS NULL OR manifest_sha256 ~ '^[0-9a-f]{64}$'),
    compressed_bytes BIGINT NOT NULL DEFAULT 0 CHECK (compressed_bytes >= 0),
    total_extracted_bytes BIGINT NOT NULL DEFAULT 0 CHECK (total_extracted_bytes >= 0),
    file_count INTEGER NOT NULL DEFAULT 0 CHECK (file_count >= 0),
    indexable_file_count INTEGER NOT NULL DEFAULT 0 CHECK (indexable_file_count >= 0),
    skipped_entry_count INTEGER NOT NULL DEFAULT 0 CHECK (skipped_entry_count >= 0),
    failure_code VARCHAR(64) NULL,
    failure_detail TEXT NULL,
    acquired_at TIMESTAMPTZ NULL,
    expires_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uk_repo_snapshot_id_project UNIQUE (snapshot_id, project_id),
    CONSTRAINT uk_repo_snapshot_job_fence UNIQUE (job_id, fencing_token),
    CONSTRAINT chk_repo_snapshot_ready_integrity
        CHECK (acquisition_status <> 'READY' OR (manifest_sha256 IS NOT NULL AND acquired_at IS NOT NULL))
);

CREATE INDEX idx_repo_snapshot_reuse_lookup
    ON context_repository_snapshots (project_id, repository_id, link_version, resolved_commit_sha, acquired_at DESC)
    WHERE acquisition_status = 'READY';

CREATE INDEX idx_repo_snapshot_job
    ON context_repository_snapshots (job_id, fencing_token DESC);

CREATE INDEX idx_repo_snapshot_cleanup
    ON context_repository_snapshots (acquisition_status, updated_at)
    WHERE staging_workspace_name IS NOT NULL;

-- 2. Deterministic acquired file manifest per repository snapshot (C4 -> C5 contract)
CREATE TABLE context_repository_snapshot_files (
    snapshot_id UUID NOT NULL,
    project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991),
    relative_path VARCHAR(512) NOT NULL CHECK (length(btrim(relative_path)) > 0),
    file_size_bytes BIGINT NOT NULL CHECK (file_size_bytes >= 0),
    raw_file_sha256 CHAR(64) NULL CHECK (raw_file_sha256 IS NULL OR raw_file_sha256 ~ '^[0-9a-f]{64}$'),
    git_blob_sha VARCHAR(40) NULL CHECK (git_blob_sha IS NULL OR git_blob_sha ~ '^[0-9a-f]{40}$'),
    change_type VARCHAR(16) NOT NULL DEFAULT 'ADDED'
        CHECK (change_type IN ('ADDED', 'MODIFIED', 'RENAMED', 'REMOVED', 'UNCHANGED')),
    previous_path VARCHAR(512) NULL,
    file_tier VARCHAR(16) NOT NULL CHECK (file_tier IN ('TIER1_AST', 'TIER2_TEXT', 'TIER3_SKIPPED')),
    detected_language VARCHAR(32) NOT NULL,
    skip_reason VARCHAR(32) NULL,
    regular_file BOOLEAN NOT NULL DEFAULT TRUE,
    git_lfs_pointer BOOLEAN NOT NULL DEFAULT FALSE,
    git_submodule BOOLEAN NOT NULL DEFAULT FALSE,
    hidden_file BOOLEAN NOT NULL DEFAULT FALSE,
    staged_on_disk BOOLEAN NOT NULL DEFAULT FALSE,

    PRIMARY KEY (snapshot_id, relative_path),
    CONSTRAINT fk_snapshot_files_snapshot_project
        FOREIGN KEY (snapshot_id, project_id)
        REFERENCES context_repository_snapshots(snapshot_id, project_id)
        ON DELETE CASCADE
);

CREATE INDEX idx_snapshot_files_tier
    ON context_repository_snapshot_files (snapshot_id, file_tier, staged_on_disk);

-- 3. Durable resumable C4 acquisition checkpoint on context_indexing_jobs
--    Adds non-terminal SNAPSHOT_READY status so C4 never falsely marks an incomplete job COMPLETED.
DO $$
DECLARE
    v_con_name TEXT;
BEGIN
    SELECT con.conname
      INTO v_con_name
      FROM pg_constraint con
      JOIN pg_class rel ON rel.oid = con.conrelid
      JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
     WHERE nsp.nspname = current_schema()
       AND rel.relname = 'context_indexing_jobs'
       AND con.contype = 'c'
       AND pg_get_constraintdef(con.oid) LIKE '%DEFERRED_AWAITING_LINK%'
       AND pg_get_constraintdef(con.oid) LIKE '%RETRY_WAIT%'
     LIMIT 1;

    IF v_con_name IS NOT NULL THEN
        EXECUTE format('ALTER TABLE context_indexing_jobs DROP CONSTRAINT %I', v_con_name);
    END IF;
END $$;

ALTER TABLE context_indexing_jobs
    ADD CONSTRAINT chk_context_jobs_status
    CHECK (status IN (
        'DEFERRED_AWAITING_LINK', 'QUEUED', 'RUNNING', 'RETRY_WAIT',
        'SNAPSHOT_READY', 'COMPLETED', 'FAILED', 'CANCELLED'
    ));

DROP INDEX IF EXISTS uk_context_job_active_dedup;

CREATE UNIQUE INDEX uk_context_job_active_dedup
    ON context_indexing_jobs (job_dedup_key)
    WHERE status IN ('DEFERRED_AWAITING_LINK', 'QUEUED', 'RUNNING', 'RETRY_WAIT', 'SNAPSHOT_READY');

ALTER TABLE context_indexing_jobs
    ADD COLUMN acquired_snapshot_id UUID NULL REFERENCES context_repository_snapshots(snapshot_id) ON DELETE SET NULL,
    ADD COLUMN checkpoint_stage VARCHAR(32) NOT NULL DEFAULT 'PENDING'
        CHECK (checkpoint_stage IN ('PENDING', 'SNAPSHOT_ACQUIRED', 'PARSED', 'EMBEDDED', 'ACTIVATED')),
    ADD COLUMN checkpoint_updated_at TIMESTAMPTZ NULL;
