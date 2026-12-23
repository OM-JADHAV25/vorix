package com.vorix.contextservice.schema;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;

class MigrationConventionsAndGuardrailsTest {

    @Test
    void shouldValidateV1ExtensionsAndPreExistingSchemaGuard() throws IOException {
        String v1 = FoundationSchemaStructuralParityTest.readMigration("V1__context_db_foundation.sql");
        assertThat(v1)
                .contains("server_version_num")
                .contains("CREATE EXTENSION IF NOT EXISTS vector")
                .contains("CREATE EXTENSION IF NOT EXISTS pg_trgm")
                .contains("CREATE EXTENSION IF NOT EXISTS pgcrypto")
                .contains("Incompatible pre-existing foundation schema");
    }

    @Test
    void shouldValidateV2JobsIdempotencyAndOutboxGuardrails() throws IOException {
        String v2 = FoundationSchemaStructuralParityTest.readMigration("V2__context_jobs_idempotency_and_outbox.sql");
        assertThat(v2)
                .contains("CREATE TABLE jwt_revocation_state")
                .contains("CREATE TABLE consumed_events")
                .contains("CREATE TABLE processed_logical_operations")
                .contains("CREATE TABLE context_indexing_jobs")
                .contains("commit_resolution_source")
                .contains("uk_context_job_active_dedup")
                .contains("chk_context_jobs_running_lease")
                .contains("CREATE TABLE context_indexing_job_errors")
                .contains("CREATE TABLE context_generation_manifests")
                .contains("CREATE TABLE context_outbox_events")
                .contains("chk_context_outbox_publishing_lease");
    }

    @Test
    void shouldValidateV3VectorLexicalAndC0CorrectionGuardrails() throws IOException {
        String v3 = FoundationSchemaStructuralParityTest.readMigration("V3__context_snapshots_symbols_chunks_and_vectors.sql");
        String lower = v3.toLowerCase(Locale.ROOT);

        // C0 Correction #2: provider/model-specific token estimator identity (no universal cl100k_base assumption)
        assertThat(v3).contains("token_estimator_id VARCHAR(64) NOT NULL");
        assertThat(lower).doesNotContain("cl100k");

        // C0 Correction #5: distinct raw file hash, raw chunk hash, embedding input hash, and provider/model/version identity
        assertThat(v3)
                .contains("raw_file_sha256 CHAR(64) NOT NULL")
                .contains("raw_chunk_sha256 CHAR(64) NOT NULL")
                .contains("embedding_input_sha256 CHAR(64) NOT NULL")
                .contains("embedding_provider VARCHAR(32) NOT NULL")
                .contains("embedding_model_id VARCHAR(64) NOT NULL")
                .contains("embedding_model_version VARCHAR(64) NOT NULL")
                .contains("vector_dims(embedding) = dimensions");

        // Project-scoped embedding deduplication & composite tenant foreign keys
        assertThat(v3)
                .contains("CONSTRAINT uk_chunk_embedding_identity")
                .contains("UNIQUE (project_id, embedding_provider, embedding_model_id, embedding_model_version, dimensions, embedding_input_sha256)")
                .contains("CONSTRAINT uk_context_file_snapshot_id_project")
                .contains("CONSTRAINT fk_context_symbols_snapshot_project")
                .contains("CONSTRAINT fk_context_sym_rel_snapshot_project")
                .contains("CONSTRAINT fk_context_chunks_snapshot_project");

        // Approved HNSW cosine-distance and lexical GIN indexes
        assertThat(v3)
                .contains("USING hnsw ((embedding::vector(1024)) vector_cosine_ops)")
                .contains("WHERE dimensions = 1024")
                .contains("USING gin (search_tsv)")
                .contains("USING gin (symbol_name gin_trgm_ops)");
    }

    @Test
    void shouldValidateV4SnapshotAndCheckpointGuardrails() throws IOException {
        String v4 = FoundationSchemaStructuralParityTest.readMigration("V4__context_repository_snapshots_and_checkpoints.sql");
        assertThat(v4)
                .contains("CREATE TABLE context_repository_snapshots")
                .contains("CREATE TABLE context_repository_snapshot_files")
                .contains("CONSTRAINT uk_repo_snapshot_id_project UNIQUE (snapshot_id, project_id)")
                .contains("CONSTRAINT uk_repo_snapshot_job_fence UNIQUE (job_id, fencing_token)")
                .contains("CONSTRAINT fk_snapshot_files_snapshot_project")
                .contains("SNAPSHOT_READY")
                .contains("acquired_snapshot_id")
                .contains("checkpoint_stage");
    }
}
