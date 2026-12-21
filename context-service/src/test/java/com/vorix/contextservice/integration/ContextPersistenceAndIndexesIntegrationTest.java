package com.vorix.contextservice.integration;

import com.vorix.contextservice.domain.enums.ChunkKind;
import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.FileTier;
import com.vorix.contextservice.domain.enums.GenerationFileChangeType;
import com.vorix.contextservice.domain.enums.IndexGenerationStatus;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.ParseStatus;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.domain.enums.RepositoryLinkStatus;
import com.vorix.contextservice.domain.enums.SymbolKind;
import com.vorix.contextservice.domain.enums.SymbolRelationKind;
import com.vorix.contextservice.domain.model.BranchIndexStateRecord;
import com.vorix.contextservice.domain.model.ChunkEmbeddingRecord;
import com.vorix.contextservice.domain.model.CodeChunkRecord;
import com.vorix.contextservice.domain.model.EmbeddingIdentity;
import com.vorix.contextservice.domain.model.FileSnapshotRecord;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.domain.model.SymbolRecord;
import com.vorix.contextservice.domain.model.SymbolRelationRecord;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository;
import com.vorix.contextservice.persistence.repository.ContextJobAndOutboxFoundationRepository;
import com.vorix.contextservice.persistence.repository.ContextSnapshotAndVectorFoundationRepository;
import com.vorix.contextservice.persistence.repository.ContextSnapshotAndVectorFoundationRepository.VectorSearchHit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@ActiveProfiles("test")
class ContextPersistenceAndIndexesIntegrationTest extends PostgresTestSupport {

    @Autowired
    private ContextFoundationJdbcRepository foundationRepository;

    @Autowired
    private ContextJobAndOutboxFoundationRepository jobAndOutboxRepository;

    @Autowired
    private ContextSnapshotAndVectorFoundationRepository snapshotAndVectorRepository;

    @Autowired
    private JdbcClient jdbcClient;

    @Test
    void shouldEnforceQF3GenerationCasAndRejectUnsupportedFailedGenerationStatus() {
        long projectId = 101L;
        UUID repoId = UUID.randomUUID();
        UUID gen1 = UUID.randomUUID();
        UUID gen2 = UUID.randomUUID();
        String ref = "refs/heads/main";
        String sha1 = "1111111111111111111111111111111111111111";
        String sha2 = "2222222222222222222222222222222222222222";

        foundationRepository.upsertProjectLifecycleState(projectId, 1L, ProjectLifecycleStatus.ACTIVE, UUID.randomUUID());
        foundationRepository.upsertRepositoryState(repoId, projectId, 1L, RepositoryLinkStatus.LINKED);
        foundationRepository.bootstrapBranchState(repoId, 1L, ref);
        foundationRepository.insertBuildingGeneration(gen1, projectId, repoId, 1L, ref, sha1);

        // Verify context_index_generations.status strictly forbids 'FAILED'
        assertThatThrownBy(() -> jdbcClient.sql("""
                        UPDATE context_index_generations
                        SET status = 'FAILED'
                        WHERE generation_id = :genId
                        """)
                .param("genId", gen1)
                .update())
                .isInstanceOf(DataIntegrityViolationException.class);

        Optional<Long> seq1 = foundationRepository.tryCompareAndSetActiveGeneration(
                repoId, 1L, ref, 0L, null, gen1, sha1
        );
        assertThat(seq1).contains(1L);
        assertThat(foundationRepository.findGeneration(gen1))
                .isPresent()
                .get()
                .extracting("status")
                .isEqualTo(IndexGenerationStatus.ACTIVE);

        // Stale CAS with observedActivationSeq=0 must lose cleanly (0 rows updated)
        foundationRepository.insertBuildingGeneration(gen2, projectId, repoId, 1L, ref, sha2);
        Optional<Long> staleAttempt = foundationRepository.tryCompareAndSetActiveGeneration(
                repoId, 1L, ref, 0L, gen1, gen2, sha2
        );
        assertThat(staleAttempt).isEmpty();

        // Valid CAS with observedActivationSeq=1 wins and supersedes gen1
        Optional<Long> seq2 = foundationRepository.tryCompareAndSetActiveGeneration(
                repoId, 1L, ref, 1L, gen1, gen2, sha2
        );
        assertThat(seq2).contains(2L);
        assertThat(foundationRepository.findGeneration(gen1).orElseThrow().status())
                .isEqualTo(IndexGenerationStatus.SUPERSEDED);
        assertThat(foundationRepository.findGeneration(gen2).orElseThrow().status())
                .isEqualTo(IndexGenerationStatus.ACTIVE);

        BranchIndexStateRecord branchState = foundationRepository.findBranchState(repoId, 1L, ref).orElseThrow();
        assertThat(branchState.activeGenerationId()).isEqualTo(gen2);
        assertThat(branchState.activeCommitSha()).isEqualTo(sha2);
        assertThat(branchState.activationSeq()).isEqualTo(2L);
    }

    @Test
    void shouldEnforceV2IdempotencyJobDedupLeasesAndOutboxConstraints() {
        long projectId = 202L;
        UUID repoId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        String logicalKey = "PUSH:" + repoId + ":v1:" + UUID.randomUUID();

        assertThat(jobAndOutboxRepository.tryRecordConsumedEvent("context-repo-consumer", eventId)).isTrue();
        assertThat(jobAndOutboxRepository.tryRecordConsumedEvent("context-repo-consumer", eventId)).isFalse();
        assertThat(jobAndOutboxRepository.tryRecordLogicalOperation("context-repo-consumer", logicalKey, eventId)).isTrue();
        assertThat(jobAndOutboxRepository.tryRecordLogicalOperation("context-repo-consumer", logicalKey, UUID.randomUUID())).isFalse();

        String dedupKey = repoId + ":1:refs/heads/main:3333333333333333333333333333333333333333";
        UUID job1 = UUID.randomUUID();
        UUID job2 = UUID.randomUUID();

        int inserted1 = jobAndOutboxRepository.enqueueJobIfNotActive(
                job1, projectId, repoId, 1L, "main", "refs/heads/main",
                null, "3333333333333333333333333333333333333333",
                CommitResolutionSource.GIT_SERVICE_REF, null,
                "PUSH", eventId, "corr-c1-test", false, (short) 5, dedupKey, IndexingJobStatus.QUEUED
        );
        int insertedDuplicate = jobAndOutboxRepository.enqueueJobIfNotActive(
                job2, projectId, repoId, 1L, "main", "refs/heads/main",
                null, "3333333333333333333333333333333333333333",
                CommitResolutionSource.GIT_SERVICE_REF, null,
                "PUSH", UUID.randomUUID(), "corr-c1-test-2", false, (short) 5, dedupKey, IndexingJobStatus.QUEUED
        );
        assertThat(inserted1).isEqualTo(1);
        assertThat(insertedDuplicate).isZero();

        List<IndexingJobRecord> claimed = jobAndOutboxRepository.claimNextDueJobs("worker-a", 90L, 10);
        IndexingJobRecord claimedJob = claimed.stream()
                .filter(j -> j.jobId().equals(job1))
                .findFirst()
                .orElseThrow();
        assertThat(claimedJob.status()).isEqualTo(IndexingJobStatus.RUNNING);
        assertThat(claimedJob.fencingToken()).isEqualTo(1L);
        assertThat(claimedJob.attemptCount()).isEqualTo(1);
        assertThat(claimedJob.lockedBy()).isEqualTo("worker-a");
        assertThat(claimedJob.leaseExpiresAt()).isNotNull();

        jobAndOutboxRepository.recordJobAttemptError(
                UUID.randomUUID(), job1, 1, "SNAPSHOT_FETCH", "UPSTREAM_429", true, 30, "Rate limited"
        );

        // Zombie worker with stale fencing token cannot finalize the job
        assertThat(jobAndOutboxRepository.markJobTerminalFenced(
                job1, 999L, "worker-a", IndexingJobStatus.FAILED, "ERR", "stale"
        )).isZero();

        // Owner with matching fencing token can mark job FAILED
        assertThat(jobAndOutboxRepository.markJobTerminalFenced(
                job1, claimedJob.fencingToken(), "worker-a", IndexingJobStatus.FAILED, "TERMINAL", "failed"
        )).isEqualTo(1);

        // Once terminal, a new job with the same dedupKey is permitted
        int insertedAfterTerminal = jobAndOutboxRepository.enqueueJobIfNotActive(
                job2, projectId, repoId, 1L, "main", "refs/heads/main",
                null, "3333333333333333333333333333333333333333",
                CommitResolutionSource.GIT_SERVICE_REF, null,
                "MANUAL_REINDEX", null, "corr-c1-rerun", true, (short) 3, dedupKey, IndexingJobStatus.QUEUED
        );
        assertThat(insertedAfterTerminal).isEqualTo(1);

        // Outbox JSONB enqueue & idempotency uniqueness
        UUID outboxEventId = UUID.randomUUID();
        String outboxKey = "CONTEXT_INDEX_FAILED:job:" + job1;
        assertThat(jobAndOutboxRepository.enqueueOutboxEvent(
                UUID.randomUUID(), outboxKey, outboxEventId, "CONTEXT_INDEX_FAILED",
                "corr-c1-test", eventId.toString(), repoId.toString(),
                "vorix.context.index.events", repoId.toString(),
                "{\"jobId\":\"" + job1 + "\"}"
        )).isEqualTo(1);
        assertThat(jobAndOutboxRepository.enqueueOutboxEvent(
                UUID.randomUUID(), outboxKey, UUID.randomUUID(), "CONTEXT_INDEX_FAILED",
                "corr-c1-test", eventId.toString(), repoId.toString(),
                "vorix.context.index.events", repoId.toString(),
                "{\"jobId\":\"" + job1 + "\"}"
        )).isZero();
    }

    @Test
    void shouldVerifyV3SnapshotsSymbolsLexicalGinAndHnswVectorIndexes() {
        // Verify HNSW cosine and lexical GIN indexes exist in pg_catalog
        String hnswDef = jdbcClient.sql("""
                        SELECT indexdef
                        FROM pg_indexes
                        WHERE schemaname = 'public'
                          AND tablename = 'context_chunk_embeddings'
                          AND indexname = 'idx_chunk_embeddings_hnsw_1024'
                        """)
                .query(String.class)
                .single();
        assertThat(hnswDef)
                .containsIgnoringCase("USING hnsw")
                .containsIgnoringCase("vector_cosine_ops")
                .contains("dimensions = 1024");

        List<String> ginIndexes = jdbcClient.sql("""
                        SELECT indexname
                        FROM pg_indexes
                        WHERE schemaname = 'public'
                          AND indexdef ILIKE '%USING gin%'
                          AND indexname IN (
                              'idx_chunks_search_tsv',
                              'idx_symbols_name_trgm',
                              'idx_symbols_qname_trgm',
                              'idx_file_snapshots_path_trgm'
                          )
                        """)
                .query(String.class)
                .list();
        assertThat(ginIndexes).containsExactlyInAnyOrder(
                "idx_chunks_search_tsv",
                "idx_symbols_name_trgm",
                "idx_symbols_qname_trgm",
                "idx_file_snapshots_path_trgm"
        );

        long projectId = 303L;
        UUID repoId = UUID.randomUUID();
        UUID generationId = UUID.randomUUID();
        UUID snapshotId = UUID.randomUUID();
        UUID symbolId = UUID.randomUUID();

        foundationRepository.insertBuildingGeneration(
                generationId, projectId, repoId, 1L, "refs/heads/main",
                "4444444444444444444444444444444444444444"
        );

        String rawFileSha256 = "a".repeat(64);
        String rawChunkSha256 = "b".repeat(64);
        String embedHashClose = "c".repeat(64);
        String embedHashFar = "d".repeat(64);

        snapshotAndVectorRepository.insertFileSnapshot(new FileSnapshotRecord(
                snapshotId, projectId, repoId, "src/main/java/com/vorix/LeaseRepo.java",
                "5555555555555555555555555555555555555555", rawFileSha256,
                "java", FileTier.TIER1_AST, null, ParseStatus.PARSED,
                "c1-fixture-parser-v1", 1024L, 42
        ));
        snapshotAndVectorRepository.linkGenerationFile(
                generationId, "src/main/java/com/vorix/LeaseRepo.java", snapshotId, GenerationFileChangeType.ADDED
        );

        // ON DELETE RESTRICT protects snapshots referenced by context_generation_files
        assertThatThrownBy(() -> jdbcClient.sql("DELETE FROM context_file_snapshots WHERE file_snapshot_id = :id")
                .param("id", snapshotId)
                .update())
                .isInstanceOf(DataIntegrityViolationException.class);

        snapshotAndVectorRepository.insertSymbol(new SymbolRecord(
                symbolId, snapshotId, projectId, null, SymbolKind.CLASS,
                "WebhookLeaseJdbcRepository", "com.vorix.WebhookLeaseJdbcRepository",
                "public class WebhookLeaseJdbcRepository", "public", true, 1, 42, "Lease repo"
        ));
        snapshotAndVectorRepository.insertSymbolRelation(new SymbolRelationRecord(
                UUID.randomUUID(), snapshotId, projectId, symbolId, SymbolRelationKind.CALLS,
                "JdbcClient", "org.springframework.jdbc.core.simple.JdbcClient", null, 18
        ));

        // Verify pg_trgm symbol search works
        Integer trgmMatches = jdbcClient.sql("""
                        SELECT COUNT(*)
                        FROM context_symbols
                        WHERE project_id = :projectId
                          AND symbol_name % 'WebhookLeaseJdbc'
                        """)
                .param("projectId", projectId)
                .query(Integer.class)
                .single();
        assertThat(trgmMatches).isGreaterThanOrEqualTo(1);

        snapshotAndVectorRepository.insertCodeChunk(new CodeChunkRecord(
                UUID.randomUUID(), snapshotId, projectId, 0, symbolId,
                "com.vorix.WebhookLeaseJdbcRepository", "java", ChunkKind.DECLARATION,
                1, 42, 128, "provider-specific-test-estimator-v1",
                rawChunkSha256, embedHashClose,
                "// File: src/main/java/com/vorix/LeaseRepo.java",
                "public class WebhookLeaseJdbcRepository {}",
                "webhook lease jdbc repository claim fencing token"
        ));

        // Verify tsvector GIN lexical search works
        Integer ftsMatches = jdbcClient.sql("""
                        SELECT COUNT(*)
                        FROM context_code_chunks
                        WHERE project_id = :projectId
                          AND search_tsv @@ to_tsquery('simple', 'webhook & fencing')
                        """)
                .param("projectId", projectId)
                .query(Integer.class)
                .single();
        assertThat(ftsMatches).isEqualTo(1);

        // Verify 1024-d pgvector insertion, dimension check constraint, and HNSW iterative_scan cosine ordering
        EmbeddingIdentity identity = new EmbeddingIdentity(
                "deterministic-test", "test-embed-1024", "v1:dim1024:cosine", (short) 1024
        );
        float[] vecClose = unitBasisVector(1024, 0);
        float[] vecFar = unitBasisVector(1024, 1);

        UUID embCloseId = UUID.randomUUID();
        UUID embFarId = UUID.randomUUID();
        snapshotAndVectorRepository.insertChunkEmbedding(
                new ChunkEmbeddingRecord(embCloseId, projectId, identity, embedHashClose, vecClose)
        );
        snapshotAndVectorRepository.insertChunkEmbedding(
                new ChunkEmbeddingRecord(embFarId, projectId, identity, embedHashFar, vecFar)
        );

        // Verify PostgreSQL CHECK (vector_dims(embedding) = dimensions) rejects mismatched dimensions
        assertThatThrownBy(() -> jdbcClient.sql("""
                        INSERT INTO context_chunk_embeddings (
                            embedding_id, project_id, embedding_provider, embedding_model_id,
                            embedding_model_version, dimensions, embedding_input_sha256, embedding
                        )
                        VALUES (
                            :id, :projectId, 'deterministic-test', 'test-embed-1024',
                            'v1:dim1024:cosine', 1024, :hash, CAST('[1,0,0]' AS vector)
                        )
                        """)
                .param("id", UUID.randomUUID())
                .param("projectId", projectId)
                .param("hash", "e".repeat(64))
                .update())
                .isInstanceOf(DataIntegrityViolationException.class);

        List<VectorSearchHit> hits = snapshotAndVectorRepository.findNearestEmbeddings1024(
                projectId, identity.provider(), identity.modelId(), identity.modelVersion(), vecClose, 5
        );
        assertThat(hits).hasSize(2);
        assertThat(hits.get(0).embeddingId()).isEqualTo(embCloseId);
        assertThat(hits.get(0).cosineDistance()).isLessThan(0.0001);
        assertThat(hits.get(1).embeddingId()).isEqualTo(embFarId);
    }

    @Test
    void shouldDeduplicateEmbeddingsWithinProjectAndIsolateAcrossProjectsAndModelVersions() {
        long projectA = 401L;
        long projectB = 402L;
        long projectC = 403L;
        EmbeddingIdentity modelV1 = new EmbeddingIdentity(
                "openai", "text-embedding-3-small", "v1:dim1024:cosine", (short) 1024
        );
        EmbeddingIdentity modelV2 = new EmbeddingIdentity(
                "openai", "text-embedding-3-small", "v2:dim1024:cosine", (short) 1024
        );

        String sharedEmbeddingInputHash = "f".repeat(64);
        String otherHash = "0".repeat(63) + "1";
        float[] vec = unitBasisVector(1024, 7);

        UUID embA1 = UUID.randomUUID();
        UUID embADup = UUID.randomUUID();
        UUID embB1 = UUID.randomUUID();
        UUID embAV2 = UUID.randomUUID();

        // 1. Intra-project deduplication: second insert for same (projectA, modelV1, hash) is a no-op
        assertThat(snapshotAndVectorRepository.insertChunkEmbedding(
                new ChunkEmbeddingRecord(embA1, projectA, modelV1, sharedEmbeddingInputHash, vec)
        )).isEqualTo(1);
        assertThat(snapshotAndVectorRepository.insertChunkEmbedding(
                new ChunkEmbeddingRecord(embADup, projectA, modelV1, sharedEmbeddingInputHash, vec)
        )).isZero();
        assertThat(snapshotAndVectorRepository.findEmbeddingIdByProjectAndIdentity(
                projectA, modelV1, sharedEmbeddingInputHash
        )).contains(embA1);

        // Raw duplicate INSERT without ON CONFLICT must fail uk_chunk_embedding_identity
        assertThatThrownBy(() -> jdbcClient.sql("""
                        INSERT INTO context_chunk_embeddings (
                            embedding_id, project_id, embedding_provider, embedding_model_id,
                            embedding_model_version, dimensions, embedding_input_sha256, embedding
                        )
                        VALUES (
                            :id, :projectId, :provider, :modelId, :modelVersion, 1024, :hash,
                            CAST(:vec AS vector)
                        )
                        """)
                .param("id", UUID.randomUUID())
                .param("projectId", projectA)
                .param("provider", modelV1.provider())
                .param("modelId", modelV1.modelId())
                .param("modelVersion", modelV1.modelVersion())
                .param("hash", sharedEmbeddingInputHash)
                .param("vec", new com.pgvector.PGvector(vec).toString())
                .update())
                .isInstanceOf(DataIntegrityViolationException.class);

        // 2. Cross-project isolation: identical hash/model/vector in projectB inserts a distinct isolated row
        assertThat(snapshotAndVectorRepository.insertChunkEmbedding(
                new ChunkEmbeddingRecord(embB1, projectB, modelV1, sharedEmbeddingInputHash, vec)
        )).isEqualTo(1);
        assertThat(snapshotAndVectorRepository.findEmbeddingIdByProjectAndIdentity(
                projectB, modelV1, sharedEmbeddingInputHash
        )).contains(embB1);

        Set<String> existingA = snapshotAndVectorRepository.findExistingEmbeddingInputHashes(
                projectA, modelV1, List.of(sharedEmbeddingInputHash, otherHash)
        );
        Set<String> existingC = snapshotAndVectorRepository.findExistingEmbeddingInputHashes(
                projectC, modelV1, List.of(sharedEmbeddingInputHash)
        );
        assertThat(existingA).containsExactly(sharedEmbeddingInputHash);
        assertThat(existingC).isEmpty();

        // 3. Model-version isolation within the same project
        assertThat(snapshotAndVectorRepository.insertChunkEmbedding(
                new ChunkEmbeddingRecord(embAV2, projectA, modelV2, sharedEmbeddingInputHash, vec)
        )).isEqualTo(1);
        assertThat(snapshotAndVectorRepository.findEmbeddingIdByProjectAndIdentity(
                projectA, modelV2, sharedEmbeddingInputHash
        )).contains(embAV2);

        // 4. Tenant deletion isolation: deleting projectA's embeddings leaves projectB intact
        jdbcClient.sql("DELETE FROM context_chunk_embeddings WHERE project_id = :projectId")
                .param("projectId", projectA)
                .update();
        assertThat(snapshotAndVectorRepository.findEmbeddingIdByProjectAndIdentity(
                projectA, modelV1, sharedEmbeddingInputHash
        )).isEmpty();
        assertThat(snapshotAndVectorRepository.findEmbeddingIdByProjectAndIdentity(
                projectB, modelV1, sharedEmbeddingInputHash
        )).contains(embB1);

        // 5. Composite tenant FK prevents attaching a chunk owned by projectB to a snapshot owned by projectA
        UUID snapshotA = UUID.randomUUID();
        snapshotAndVectorRepository.insertFileSnapshot(new FileSnapshotRecord(
                snapshotA, projectA, UUID.randomUUID(), "src/TenantCheck.java",
                "6666666666666666666666666666666666666666", "1".repeat(64),
                "java", FileTier.TIER1_AST, null, ParseStatus.PARSED,
                "c1-fixture-parser-v1", 64L, 3
        ));
        assertThatThrownBy(() -> snapshotAndVectorRepository.insertCodeChunk(new CodeChunkRecord(
                UUID.randomUUID(), snapshotA, projectB, 0, null,
                "TenantCheck", "java", ChunkKind.DECLARATION,
                1, 3, 10, "provider-specific-test-estimator-v1",
                "2".repeat(64), "3".repeat(64),
                "// File: src/TenantCheck.java", "class TenantCheck {}", "tenant check"
        ))).isInstanceOf(DataIntegrityViolationException.class);
    }

    private static float[] unitBasisVector(int dims, int activeIndex) {
        float[] v = new float[dims];
        v[activeIndex] = 1.0f;
        return v;
    }
}
