CREATE TABLE service_clients (
    client_id VARCHAR(64) PRIMARY KEY,
    secret_hash_current VARCHAR(255) NOT NULL,
    secret_hash_previous VARCHAR(255) NULL,
    allowed_audiences TEXT NOT NULL,
    allowed_scopes TEXT NOT NULL,
    exchange_rules JSONB NOT NULL DEFAULT '[]'::jsonb,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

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
