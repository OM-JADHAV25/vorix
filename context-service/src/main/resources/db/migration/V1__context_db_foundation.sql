-- ============================================================================
-- Vorix Context Service — V1 Foundation Schema & Structural Equivalence Guard
-- Authoritative Source: contracts/db/vorix_context_db_foundation.sql
-- Baseline: Revision 1.3 (Q-D2 / Q-F2 / Q-F3 / Q-F4)
-- ============================================================================

-- 1. PostgreSQL >= 16.0 and required extensions availability preflight gate
DO $$
DECLARE
    v_server_num INTEGER;
    v_vector_ver TEXT;
    v_trgm_ver   TEXT;
    v_crypto_ver TEXT;
BEGIN
    SELECT current_setting('server_version_num')::INTEGER INTO v_server_num;
    IF v_server_num < 160000 THEN
        RAISE EXCEPTION 'Vorix context-service requires PostgreSQL >= 16.0 (server_version_num >= 160000), found %', v_server_num;
    END IF;

    SELECT COALESCE(installed_version, default_version)
      INTO v_vector_ver
      FROM pg_available_extensions
     WHERE name = 'vector';

    IF v_vector_ver IS NULL THEN
        RAISE EXCEPTION 'Vorix context-service requires pgvector >= 0.8.0, but extension "vector" is not available.';
    END IF;

    IF string_to_array(regexp_replace(v_vector_ver, '[^0-9.].*$', ''), '.')::int[] < ARRAY[0, 8, 0] THEN
        RAISE EXCEPTION 'Vorix context-service requires pgvector >= 0.8.0 (for hnsw.iterative_scan), found %', v_vector_ver;
    END IF;

    SELECT COALESCE(installed_version, default_version)
      INTO v_trgm_ver
      FROM pg_available_extensions
     WHERE name = 'pg_trgm';

    IF v_trgm_ver IS NULL THEN
        RAISE EXCEPTION 'Vorix context-service requires PostgreSQL extension "pg_trgm", but it is not available.';
    END IF;

    SELECT COALESCE(installed_version, default_version)
      INTO v_crypto_ver
      FROM pg_available_extensions
     WHERE name = 'pgcrypto';

    IF v_crypto_ver IS NULL THEN
        RAISE EXCEPTION 'Vorix context-service requires PostgreSQL extension "pgcrypto", but it is not available.';
    END IF;
END $$;

-- 2. Enable required PostgreSQL extensions
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Verify extensions are actively installed at required versions
DO $$
DECLARE
    v_installed_vector_ver TEXT;
BEGIN
    SELECT extversion INTO v_installed_vector_ver FROM pg_extension WHERE extname = 'vector';
    IF v_installed_vector_ver IS NULL THEN
        RAISE EXCEPTION 'PostgreSQL extension "vector" failed to install.';
    END IF;
    IF string_to_array(regexp_replace(v_installed_vector_ver, '[^0-9.].*$', ''), '.')::int[] < ARRAY[0, 8, 0] THEN
        RAISE EXCEPTION 'Installed pgvector extension version must be >= 0.8.0, found %', v_installed_vector_ver;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_trgm') THEN
        RAISE EXCEPTION 'PostgreSQL extension "pg_trgm" is not installed.';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') THEN
        RAISE EXCEPTION 'PostgreSQL extension "pgcrypto" is not installed.';
    END IF;
END $$;

-- 3. Authoritative vorix_context_db foundation schema (verbatim from contracts/db/vorix_context_db_foundation.sql)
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

-- 4. Explicit structural equivalence guard for pre-existing manually initialized schemas.
--    Never assume CREATE TABLE/INDEX IF NOT EXISTS proves compatibility.
DO $$
DECLARE
    v_schema TEXT := current_schema();
    v_col_count INTEGER;
    v_pk_cols TEXT[];
    v_fk_exists BOOLEAN;
    v_check_count INTEGER;
    v_idx_cols TEXT[];
    v_idx_pred TEXT;
    v_idx_unique BOOLEAN;
    v_expected RECORD;
    v_actual RECORD;
BEGIN
    -- 4a. Validate exact column counts per foundation table
    FOR v_expected IN
        SELECT * FROM (VALUES
            ('context_project_lifecycle_state', 5),
            ('context_repository_state', 5),
            ('context_index_generations', 9),
            ('context_branch_index_state', 7)
        ) AS t(tbl, expected_cnt)
    LOOP
        SELECT COUNT(*) INTO v_col_count
          FROM information_schema.columns
         WHERE table_schema = v_schema
           AND table_name = v_expected.tbl;

        IF v_col_count <> v_expected.expected_cnt THEN
            RAISE EXCEPTION 'Incompatible pre-existing foundation schema in table %: expected % columns, found %',
                v_expected.tbl, v_expected.expected_cnt, v_col_count;
        END IF;
    END LOOP;

    -- 4b. Validate every foundation column type, length, nullability, and default kind
    FOR v_expected IN
        SELECT * FROM (VALUES
            ('context_project_lifecycle_state', 'project_id', 'bigint', NULL::INT, 'NO', 'NONE'),
            ('context_project_lifecycle_state', 'lifecycle_version', 'bigint', NULL::INT, 'NO', 'NONE'),
            ('context_project_lifecycle_state', 'status', 'character varying', 16, 'NO', 'NONE'),
            ('context_project_lifecycle_state', 'last_event_id', 'uuid', NULL::INT, 'NO', 'NONE'),
            ('context_project_lifecycle_state', 'updated_at', 'timestamp with time zone', NULL::INT, 'NO', 'NOW'),

            ('context_repository_state', 'repository_id', 'uuid', NULL::INT, 'NO', 'NONE'),
            ('context_repository_state', 'current_project_id', 'bigint', NULL::INT, 'YES', 'NONE'),
            ('context_repository_state', 'highest_seen_link_version', 'bigint', NULL::INT, 'NO', 'ZERO'),
            ('context_repository_state', 'status', 'character varying', 16, 'NO', 'NONE'),
            ('context_repository_state', 'updated_at', 'timestamp with time zone', NULL::INT, 'NO', 'NOW'),

            ('context_index_generations', 'generation_id', 'uuid', NULL::INT, 'NO', 'NONE'),
            ('context_index_generations', 'project_id', 'bigint', NULL::INT, 'NO', 'NONE'),
            ('context_index_generations', 'repository_id', 'uuid', NULL::INT, 'NO', 'NONE'),
            ('context_index_generations', 'link_version', 'bigint', NULL::INT, 'NO', 'NONE'),
            ('context_index_generations', 'ref_name', 'character varying', 255, 'NO', 'NONE'),
            ('context_index_generations', 'target_commit_sha', 'character varying', 40, 'NO', 'NONE'),
            ('context_index_generations', 'status', 'character varying', 16, 'NO', 'NONE'),
            ('context_index_generations', 'created_at', 'timestamp with time zone', NULL::INT, 'NO', 'NOW'),
            ('context_index_generations', 'updated_at', 'timestamp with time zone', NULL::INT, 'NO', 'NOW'),

            ('context_branch_index_state', 'repository_id', 'uuid', NULL::INT, 'NO', 'NONE'),
            ('context_branch_index_state', 'link_version', 'bigint', NULL::INT, 'NO', 'NONE'),
            ('context_branch_index_state', 'ref_name', 'character varying', 255, 'NO', 'NONE'),
            ('context_branch_index_state', 'active_generation_id', 'uuid', NULL::INT, 'YES', 'NONE'),
            ('context_branch_index_state', 'active_commit_sha', 'character varying', 40, 'YES', 'NONE'),
            ('context_branch_index_state', 'activation_seq', 'bigint', NULL::INT, 'NO', 'ZERO'),
            ('context_branch_index_state', 'updated_at', 'timestamp with time zone', NULL::INT, 'NO', 'NOW')
        ) AS c(tbl, col, dtype, max_len, nullable, def_kind)
    LOOP
        SELECT data_type, character_maximum_length, is_nullable, column_default
          INTO v_actual
          FROM information_schema.columns
         WHERE table_schema = v_schema
           AND table_name = v_expected.tbl
           AND column_name = v_expected.col;

        IF NOT FOUND THEN
            RAISE EXCEPTION 'Incompatible pre-existing foundation schema: missing column %.%', v_expected.tbl, v_expected.col;
        END IF;

        IF v_actual.data_type <> v_expected.dtype
           OR v_actual.character_maximum_length IS DISTINCT FROM v_expected.max_len
           OR v_actual.is_nullable <> v_expected.nullable THEN
            RAISE EXCEPTION 'Incompatible pre-existing foundation schema on %.%: expected type=% len=% nullable=%, found type=% len=% nullable=%',
                v_expected.tbl, v_expected.col,
                v_expected.dtype, v_expected.max_len, v_expected.nullable,
                v_actual.data_type, v_actual.character_maximum_length, v_actual.is_nullable;
        END IF;

        IF v_expected.def_kind = 'NONE' AND v_actual.column_default IS NOT NULL THEN
            RAISE EXCEPTION 'Incompatible pre-existing foundation schema on %.%: expected no default, found %',
                v_expected.tbl, v_expected.col, v_actual.column_default;
        ELSIF v_expected.def_kind = 'ZERO' AND (v_actual.column_default IS NULL OR regexp_replace(lower(btrim(v_actual.column_default)), '[()]|::bigint', '', 'g') <> '0') THEN
            RAISE EXCEPTION 'Incompatible pre-existing foundation schema on %.%: expected default 0, found %',
                v_expected.tbl, v_expected.col, v_actual.column_default;
        ELSIF v_expected.def_kind = 'NOW' AND (v_actual.column_default IS NULL OR position('now()' in lower(v_actual.column_default)) = 0) THEN
            RAISE EXCEPTION 'Incompatible pre-existing foundation schema on %.%: expected default NOW(), found %',
                v_expected.tbl, v_expected.col, v_actual.column_default;
        END IF;
    END LOOP;

    -- 4c. Validate primary keys and exact key column order
    FOR v_expected IN
        SELECT * FROM (VALUES
            ('context_project_lifecycle_state', ARRAY['project_id']),
            ('context_repository_state', ARRAY['repository_id']),
            ('context_index_generations', ARRAY['generation_id']),
            ('context_branch_index_state', ARRAY['repository_id', 'link_version', 'ref_name'])
        ) AS p(tbl, expected_pk)
    LOOP
        SELECT array_agg(a.attname::TEXT ORDER BY u.ord)
          INTO v_pk_cols
          FROM pg_constraint con
          JOIN pg_class rel ON rel.oid = con.conrelid
          JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
          CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord)
          JOIN pg_attribute a ON a.attrelid = rel.oid AND a.attnum = u.attnum
         WHERE nsp.nspname = v_schema
           AND rel.relname = v_expected.tbl
           AND con.contype = 'p';

        IF v_pk_cols IS DISTINCT FROM v_expected.expected_pk THEN
            RAISE EXCEPTION 'Incompatible pre-existing foundation schema PK on %: expected %, found %',
                v_expected.tbl, v_expected.expected_pk, v_pk_cols;
        END IF;
    END LOOP;

    -- 4d. Validate foreign key on context_branch_index_state.active_generation_id -> context_index_generations(generation_id)
    SELECT EXISTS (
        SELECT 1
          FROM pg_constraint con
          JOIN pg_class src ON src.oid = con.conrelid
          JOIN pg_namespace src_nsp ON src_nsp.oid = src.relnamespace
          JOIN pg_class tgt ON tgt.oid = con.confrelid
          JOIN pg_namespace tgt_nsp ON tgt_nsp.oid = tgt.relnamespace
          JOIN pg_attribute src_att ON src_att.attrelid = src.oid AND src_att.attnum = con.conkey[1]
          JOIN pg_attribute tgt_att ON tgt_att.attrelid = tgt.oid AND tgt_att.attnum = con.confkey[1]
         WHERE src_nsp.nspname = v_schema
           AND tgt_nsp.nspname = v_schema
           AND src.relname = 'context_branch_index_state'
           AND con.contype = 'f'
           AND con.confdeltype = 'a'
           AND array_length(con.conkey, 1) = 1
           AND src_att.attname = 'active_generation_id'
           AND tgt.relname = 'context_index_generations'
           AND tgt_att.attname = 'generation_id'
    ) INTO v_fk_exists;

    IF NOT v_fk_exists THEN
        RAISE EXCEPTION 'Incompatible pre-existing foundation schema: missing foreign key context_branch_index_state(active_generation_id) -> context_index_generations(generation_id)';
    END IF;

    -- 4e. Validate check constraints, including forbidding FAILED on context_index_generations.status
    FOR v_expected IN
        SELECT * FROM (VALUES
            ('context_project_lifecycle_state', 3),
            ('context_repository_state', 3),
            ('context_index_generations', 3),
            ('context_branch_index_state', 2)
        ) AS chk(tbl, expected_cnt)
    LOOP
        SELECT COUNT(*) INTO v_check_count
          FROM pg_constraint con
          JOIN pg_class rel ON rel.oid = con.conrelid
          JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
         WHERE nsp.nspname = v_schema
           AND rel.relname = v_expected.tbl
           AND con.contype = 'c';

        IF v_check_count <> v_expected.expected_cnt THEN
            RAISE EXCEPTION 'Incompatible pre-existing foundation schema check constraints on %: expected %, found %',
                v_expected.tbl, v_expected.expected_cnt, v_check_count;
        END IF;
    END LOOP;

    IF EXISTS (
        SELECT 1
          FROM pg_constraint con
          JOIN pg_class rel ON rel.oid = con.conrelid
          JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
         WHERE nsp.nspname = v_schema
           AND rel.relname = 'context_index_generations'
           AND con.contype = 'c'
           AND position('FAILED' in pg_get_constraintdef(con.oid)) > 0
    ) THEN
        RAISE EXCEPTION 'Incompatible pre-existing foundation schema: context_index_generations.status must not allow FAILED';
    END IF;

    IF NOT EXISTS (
        SELECT 1
          FROM pg_constraint con
          JOIN pg_class rel ON rel.oid = con.conrelid
          JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
         WHERE nsp.nspname = v_schema
           AND rel.relname = 'context_index_generations'
           AND con.contype = 'c'
           AND position('BUILDING' in pg_get_constraintdef(con.oid)) > 0
           AND position('ACTIVE' in pg_get_constraintdef(con.oid)) > 0
           AND position('SUPERSEDED' in pg_get_constraintdef(con.oid)) > 0
           AND position('REVOKED' in pg_get_constraintdef(con.oid)) > 0
    ) THEN
        RAISE EXCEPTION 'Incompatible pre-existing foundation schema: context_index_generations.status check constraint is missing required states';
    END IF;

    -- 4f. Validate partial active lookup index idx_context_gen_active_lookup
    SELECT i.indisunique,
           pg_get_expr(i.indpred, i.indrelid),
           (
               SELECT array_agg(a.attname::TEXT ORDER BY u.ord)
                 FROM unnest(string_to_array(i.indkey::text, ' ')::int2[]) WITH ORDINALITY AS u(attnum, ord)
                 JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = u.attnum
           )
      INTO v_idx_unique, v_idx_pred, v_idx_cols
      FROM pg_index i
      JOIN pg_class idx ON idx.oid = i.indexrelid
      JOIN pg_class t ON t.oid = i.indrelid
      JOIN pg_namespace nsp ON nsp.oid = idx.relnamespace
     WHERE nsp.nspname = v_schema
       AND idx.relname = 'idx_context_gen_active_lookup'
       AND t.relname = 'context_index_generations';

    IF NOT FOUND
       OR v_idx_unique IS DISTINCT FROM FALSE
       OR v_idx_cols IS DISTINCT FROM ARRAY['project_id', 'repository_id', 'link_version']
       OR v_idx_pred IS NULL
       OR position('''ACTIVE''' in v_idx_pred) = 0 THEN
        RAISE EXCEPTION 'Incompatible pre-existing foundation schema: idx_context_gen_active_lookup does not match approved definition';
    END IF;
END $$;
