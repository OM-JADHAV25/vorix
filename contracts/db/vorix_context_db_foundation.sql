-- Authoritative vorix_context_db foundation schema (Revision 1.3 Q-D2 / Q-F2 / Q-F3 / Q-F4)
-- Executed when provisioning context-service on PostgreSQL >= 16.0 with pgvector >= 0.8.0.

CREATE TABLE IF NOT EXISTS context_project_lifecycle_state (
    project_id BIGINT PRIMARY KEY CHECK (project_id > 0 AND project_id <= 9007199254740991),
    lifecycle_version BIGINT NOT NULL CHECK (lifecycle_version >= 1),
    status VARCHAR(16) NOT NULL CHECK (status IN ('ACTIVE', 'ARCHIVED', 'SOFT_DELETED', 'HARD_DELETED')),
    last_event_id UUID NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS context_repository_state (
    repository_id UUID PRIMARY KEY,
    current_project_id BIGINT NULL CHECK (current_project_id IS NULL OR (current_project_id > 0 AND current_project_id <= 9007199254740991)),
    highest_seen_link_version BIGINT NOT NULL DEFAULT 0 CHECK (highest_seen_link_version >= 0),
    status VARCHAR(16) NOT NULL CHECK (status IN ('LINKED', 'UNLINKED')),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS context_index_generations (
    generation_id UUID PRIMARY KEY,
    project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991),
    repository_id UUID NOT NULL,
    link_version BIGINT NOT NULL CHECK (link_version >= 1),
    ref_name VARCHAR(255) NOT NULL,
    target_commit_sha VARCHAR(40) NOT NULL,
    status VARCHAR(16) NOT NULL CHECK (status IN ('BUILDING', 'ACTIVE', 'SUPERSEDED', 'REVOKED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_context_gen_active_lookup
    ON context_index_generations (project_id, repository_id, link_version)
    WHERE status = 'ACTIVE';

-- Revision 1.3 Q-F3 per-branch atomic CAS activation state table
CREATE TABLE IF NOT EXISTS context_branch_index_state (
    repository_id UUID NOT NULL,
    link_version BIGINT NOT NULL CHECK (link_version >= 1),
    ref_name VARCHAR(255) NOT NULL,
    active_generation_id UUID NULL REFERENCES context_index_generations(generation_id),
    active_commit_sha VARCHAR(40) NULL,
    activation_seq BIGINT NOT NULL DEFAULT 0 CHECK (activation_seq >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (repository_id, link_version, ref_name)
);
