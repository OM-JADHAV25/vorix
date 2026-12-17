ALTER TABLE git_hub_installations
    ADD COLUMN deleted_at TIMESTAMPTZ NULL;

ALTER TABLE connected_repositories
    DROP CONSTRAINT fk_connected_repository_installation,
    ADD CONSTRAINT fk_connected_repository_installation
        FOREIGN KEY (installation_id)
        REFERENCES git_hub_installations(id)
        ON DELETE RESTRICT;

CREATE TABLE github_installation_users (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL,
    installation_id UUID NOT NULL,
    github_user_id BIGINT NOT NULL,
    github_username VARCHAR(255) NOT NULL,
    access_role VARCHAR(32) NOT NULL,
    verified_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uk_github_installation_user UNIQUE (user_id, installation_id),
    CONSTRAINT fk_github_installation_users_installation
        FOREIGN KEY (installation_id)
        REFERENCES git_hub_installations(id)
        ON DELETE RESTRICT
);

CREATE INDEX idx_github_installation_users_user ON github_installation_users(user_id);

CREATE TABLE github_user_repository_access (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL,
    installation_id UUID NOT NULL,
    github_repository_id BIGINT NOT NULL,
    repository_full_name VARCHAR(255) NOT NULL,
    permission_level VARCHAR(32) NOT NULL,
    can_link BOOLEAN NOT NULL,
    verified_at TIMESTAMPTZ NOT NULL,

    CONSTRAINT uk_github_user_repo_access UNIQUE (user_id, installation_id, github_repository_id),
    CONSTRAINT fk_github_user_repo_access_installation
        FOREIGN KEY (installation_id)
        REFERENCES git_hub_installations(id)
        ON DELETE RESTRICT
);

CREATE TABLE github_oauth_states (
    state_hash VARCHAR(128) PRIMARY KEY,
    user_id UUID NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_github_oauth_states_expires ON github_oauth_states(expires_at);

CREATE TABLE git_project_lifecycle_state (
    project_id BIGINT PRIMARY KEY CHECK (project_id > 0 AND project_id <= 9007199254740991),
    lifecycle_version BIGINT NOT NULL CHECK (lifecycle_version >= 1),
    status VARCHAR(16) NOT NULL CHECK (status IN ('ACTIVE', 'ARCHIVED', 'SOFT_DELETED', 'HARD_DELETED')),
    last_event_id UUID NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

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

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM github_connections) THEN
        RAISE EXCEPTION 'Cannot drop legacy github_connections: table is not empty. Migrate rows into github_installation_users first.';
    END IF;
END $$;

DROP TABLE github_connections;
