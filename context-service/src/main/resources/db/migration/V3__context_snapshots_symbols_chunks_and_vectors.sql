-- ============================================================================
-- Vorix Context Service — V3 Snapshots, Symbols, Chunks, Lexical & Vector Store
-- Implements CSD-02, CSD-03, CSD-05, CSD-06 and C0 Corrections #2 & #5.
-- ============================================================================

-- 1. Project-scoped immutable file snapshots (Copy-on-Write across generations)
--    Distinguishes Git blob_sha (SHA-1) and raw_file_sha256 (SHA-256 of raw file bytes).
CREATE TABLE context_file_snapshots (
    file_snapshot_id UUID PRIMARY KEY,
    project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991),
    repository_id UUID NOT NULL,
    file_path VARCHAR(512) NOT NULL CHECK (length(btrim(file_path)) > 0),
    blob_sha VARCHAR(40) NOT NULL CHECK (blob_sha ~ '^[0-9a-f]{40}$'),
    raw_file_sha256 CHAR(64) NOT NULL CHECK (raw_file_sha256 ~ '^[0-9a-f]{64}$'),
    language VARCHAR(32) NOT NULL,
    tier VARCHAR(16) NOT NULL CHECK (tier IN ('TIER1_AST', 'TIER2_TEXT', 'TIER3_SKIPPED')),
    skip_reason VARCHAR(32) NULL,
    parse_status VARCHAR(32) NOT NULL
        CHECK (parse_status IN ('PARSED', 'PARTIAL_SYNTAX_ERROR', 'FALLBACK_TEXT', 'SKIPPED')),
    parser_version VARCHAR(128) NOT NULL,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    line_count INTEGER NOT NULL CHECK (line_count >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uk_context_file_snapshot
        UNIQUE (project_id, repository_id, file_path, blob_sha, parser_version),
    CONSTRAINT uk_context_file_snapshot_id_project
        UNIQUE (file_snapshot_id, project_id),
    CONSTRAINT chk_context_file_snapshot_skip_consistency
        CHECK (
            (tier = 'TIER3_SKIPPED' AND parse_status = 'SKIPPED' AND skip_reason IS NOT NULL)
            OR (tier <> 'TIER3_SKIPPED' AND parse_status <> 'SKIPPED' AND skip_reason IS NULL)
        )
);

CREATE INDEX idx_file_snapshots_project_repo
    ON context_file_snapshots (project_id, repository_id);

CREATE INDEX idx_file_snapshots_gc
    ON context_file_snapshots (created_at);

CREATE INDEX idx_file_snapshots_path_trgm
    ON context_file_snapshots USING gin (file_path gin_trgm_ops);

-- 2. Generation-to-file-snapshot manifest join table
CREATE TABLE context_generation_files (
    generation_id UUID NOT NULL REFERENCES context_index_generations(generation_id) ON DELETE CASCADE,
    file_path VARCHAR(512) NOT NULL CHECK (length(btrim(file_path)) > 0),
    file_snapshot_id UUID NOT NULL REFERENCES context_file_snapshots(file_snapshot_id) ON DELETE RESTRICT,
    change_type VARCHAR(16) NOT NULL CHECK (change_type IN ('UNCHANGED', 'ADDED', 'MODIFIED', 'RENAMED')),
    PRIMARY KEY (generation_id, file_path)
);

CREATE INDEX idx_gen_files_snapshot
    ON context_generation_files (file_snapshot_id, generation_id);

-- 3. Extracted structural code symbols
CREATE TABLE context_symbols (
    symbol_id UUID PRIMARY KEY,
    file_snapshot_id UUID NOT NULL,
    project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991),
    parent_symbol_id UUID NULL REFERENCES context_symbols(symbol_id) ON DELETE SET NULL,
    symbol_kind VARCHAR(32) NOT NULL
        CHECK (symbol_kind IN (
            'PACKAGE', 'MODULE', 'CLASS', 'INTERFACE', 'RECORD', 'STRUCT',
            'ENUM', 'TYPE_ALIAS', 'FUNCTION', 'METHOD', 'CONSTRUCTOR', 'FIELD'
        )),
    symbol_name VARCHAR(255) NOT NULL,
    qualified_name VARCHAR(768) NOT NULL,
    signature TEXT NULL,
    visibility VARCHAR(16) NULL,
    exported BOOLEAN NOT NULL DEFAULT FALSE,
    start_line INTEGER NOT NULL CHECK (start_line >= 1),
    end_line INTEGER NOT NULL CHECK (end_line >= start_line),
    doc_summary TEXT NULL,

    CONSTRAINT fk_context_symbols_snapshot_project
        FOREIGN KEY (file_snapshot_id, project_id)
        REFERENCES context_file_snapshots(file_snapshot_id, project_id)
        ON DELETE CASCADE
);

CREATE INDEX idx_symbols_snapshot
    ON context_symbols (file_snapshot_id, start_line);

CREATE INDEX idx_symbols_project_name
    ON context_symbols (project_id, symbol_name);

CREATE INDEX idx_symbols_project_qname
    ON context_symbols (project_id, qualified_name);

CREATE INDEX idx_symbols_name_trgm
    ON context_symbols USING gin (symbol_name gin_trgm_ops);

CREATE INDEX idx_symbols_qname_trgm
    ON context_symbols USING gin (qualified_name gin_trgm_ops);

-- 4. Structural symbol relationships (imports, heritage, calls, type references)
CREATE TABLE context_symbol_relations (
    relation_id UUID PRIMARY KEY,
    file_snapshot_id UUID NOT NULL,
    project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991),
    source_symbol_id UUID NULL REFERENCES context_symbols(symbol_id) ON DELETE SET NULL,
    relation_kind VARCHAR(32) NOT NULL
        CHECK (relation_kind IN ('IMPORTS', 'EXTENDS', 'IMPLEMENTS', 'CALLS', 'REFERENCES_TYPE')),
    target_symbol_name VARCHAR(255) NOT NULL,
    target_qualified_name VARCHAR(768) NULL,
    target_module_path VARCHAR(512) NULL,
    source_line INTEGER NOT NULL CHECK (source_line >= 1),

    CONSTRAINT fk_context_sym_rel_snapshot_project
        FOREIGN KEY (file_snapshot_id, project_id)
        REFERENCES context_file_snapshots(file_snapshot_id, project_id)
        ON DELETE CASCADE
);

CREATE INDEX idx_sym_rel_snapshot
    ON context_symbol_relations (file_snapshot_id);

CREATE INDEX idx_sym_rel_source
    ON context_symbol_relations (source_symbol_id)
    WHERE source_symbol_id IS NOT NULL;

CREATE INDEX idx_sym_rel_project_target
    ON context_symbol_relations (project_id, target_symbol_name, relation_kind);

-- 5. Semantic code chunks with lexical tsvector index
--    Preserves provider/model-specific token_estimator_id (C0 Correction #2)
--    and distinct raw_chunk_sha256 vs embedding_input_sha256 (C0 Correction #5).
CREATE TABLE context_code_chunks (
    chunk_id UUID PRIMARY KEY,
    file_snapshot_id UUID NOT NULL,
    project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991),
    chunk_ordinal INTEGER NOT NULL CHECK (chunk_ordinal >= 0),
    primary_symbol_id UUID NULL REFERENCES context_symbols(symbol_id) ON DELETE SET NULL,
    enclosing_symbol_name VARCHAR(512) NULL,
    language VARCHAR(32) NOT NULL,
    chunk_kind VARCHAR(32) NOT NULL
        CHECK (chunk_kind IN ('DECLARATION', 'METHOD_BODY', 'STATEMENT_WINDOW', 'MODULE_HEADER', 'TEXT_WINDOW')),
    start_line INTEGER NOT NULL CHECK (start_line >= 1),
    end_line INTEGER NOT NULL CHECK (end_line >= start_line),
    token_count INTEGER NOT NULL CHECK (token_count > 0),
    token_estimator_id VARCHAR(64) NOT NULL,
    raw_chunk_sha256 CHAR(64) NOT NULL CHECK (raw_chunk_sha256 ~ '^[0-9a-f]{64}$'),
    embedding_input_sha256 CHAR(64) NOT NULL CHECK (embedding_input_sha256 ~ '^[0-9a-f]{64}$'),
    scope_header TEXT NOT NULL,
    raw_content TEXT NOT NULL,
    search_tsv TSVECTOR NOT NULL,

    CONSTRAINT uk_code_chunk_snapshot_ordinal UNIQUE (file_snapshot_id, chunk_ordinal),
    CONSTRAINT fk_context_chunks_snapshot_project
        FOREIGN KEY (file_snapshot_id, project_id)
        REFERENCES context_file_snapshots(file_snapshot_id, project_id)
        ON DELETE CASCADE
);

CREATE INDEX idx_chunks_snapshot
    ON context_code_chunks (file_snapshot_id, start_line);

CREATE INDEX idx_chunks_project_embed_hash
    ON context_code_chunks (project_id, embedding_input_sha256);

CREATE INDEX idx_chunks_search_tsv
    ON context_code_chunks USING gin (search_tsv);

-- 6. Project-scoped, provider/model/version-isolated deduplicated vector embeddings
--    Uses unconstrained vector + dimension check + partial HNSW cosine index for zero-rewrite migrations.
CREATE TABLE context_chunk_embeddings (
    embedding_id UUID PRIMARY KEY,
    project_id BIGINT NOT NULL CHECK (project_id > 0 AND project_id <= 9007199254740991),
    embedding_provider VARCHAR(32) NOT NULL,
    embedding_model_id VARCHAR(64) NOT NULL,
    embedding_model_version VARCHAR(64) NOT NULL,
    dimensions SMALLINT NOT NULL CHECK (dimensions > 0 AND vector_dims(embedding) = dimensions),
    embedding_input_sha256 CHAR(64) NOT NULL CHECK (embedding_input_sha256 ~ '^[0-9a-f]{64}$'),
    embedding vector NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uk_chunk_embedding_identity
        UNIQUE (project_id, embedding_provider, embedding_model_id, embedding_model_version, dimensions, embedding_input_sha256)
);

CREATE INDEX idx_chunk_embeddings_hnsw_1024
    ON context_chunk_embeddings
    USING hnsw ((embedding::vector(1024)) vector_cosine_ops)
    WITH (m = 16, ef_construction = 64)
    WHERE dimensions = 1024;

CREATE INDEX idx_chunk_embeddings_project_hash
    ON context_chunk_embeddings (project_id, embedding_input_sha256);
