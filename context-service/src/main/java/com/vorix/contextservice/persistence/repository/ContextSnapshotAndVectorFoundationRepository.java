package com.vorix.contextservice.persistence.repository;

import com.pgvector.PGvector;
import com.vorix.contextservice.domain.enums.GenerationFileChangeType;
import com.vorix.contextservice.domain.model.ChunkEmbeddingRecord;
import com.vorix.contextservice.domain.model.CodeChunkRecord;
import com.vorix.contextservice.domain.model.EmbeddingIdentity;
import com.vorix.contextservice.domain.model.FileSnapshotRecord;
import com.vorix.contextservice.domain.model.SymbolRecord;
import com.vorix.contextservice.domain.model.SymbolRelationRecord;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import com.vorix.contextservice.domain.validation.ShaHexValidator;
import com.vorix.contextservice.infrastructure.persistence.PgVectorJdbcSupport;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Foundational JDBC persistence for V3 snapshots, generation files, symbols,
 * symbol relations, lexical chunks, and pgvector embeddings.
 */
@Repository
@RequiredArgsConstructor
public class ContextSnapshotAndVectorFoundationRepository {

    public record VectorSearchHit(UUID embeddingId, String embeddingInputSha256, double cosineDistance) {
    }

    private final JdbcClient jdbcClient;
    private final PgVectorJdbcSupport pgVectorJdbcSupport;

    public int insertFileSnapshot(FileSnapshotRecord snapshot) {
        return jdbcClient.sql("""
                        INSERT INTO context_file_snapshots (
                            file_snapshot_id, project_id, repository_id, file_path,
                            blob_sha, raw_file_sha256, language, tier, skip_reason,
                            parse_status, parser_version, size_bytes, line_count, created_at
                        )
                        VALUES (
                            :fileSnapshotId, :projectId, :repositoryId, :filePath,
                            :blobSha, :rawFileSha256, :language, :tier, :skipReason,
                            :parseStatus, :parserVersion, :sizeBytes, :lineCount, NOW()
                        )
                        ON CONFLICT (project_id, repository_id, file_path, blob_sha, parser_version) DO NOTHING
                        """)
                .param("fileSnapshotId", snapshot.fileSnapshotId())
                .param("projectId", snapshot.projectId())
                .param("repositoryId", snapshot.repositoryId())
                .param("filePath", snapshot.filePath())
                .param("blobSha", snapshot.blobSha())
                .param("rawFileSha256", snapshot.rawFileSha256())
                .param("language", snapshot.language())
                .param("tier", snapshot.tier().name())
                .param("skipReason", snapshot.skipReason())
                .param("parseStatus", snapshot.parseStatus().name())
                .param("parserVersion", snapshot.parserVersion())
                .param("sizeBytes", snapshot.sizeBytes())
                .param("lineCount", snapshot.lineCount())
                .update();
    }

    public int linkGenerationFile(
            UUID generationId,
            String filePath,
            UUID fileSnapshotId,
            GenerationFileChangeType changeType
    ) {
        return jdbcClient.sql("""
                        INSERT INTO context_generation_files (
                            generation_id, file_path, file_snapshot_id, change_type
                        )
                        VALUES (:generationId, :filePath, :fileSnapshotId, :changeType)
                        """)
                .param("generationId", generationId)
                .param("filePath", filePath)
                .param("fileSnapshotId", fileSnapshotId)
                .param("changeType", changeType.name())
                .update();
    }

    public int insertSymbol(SymbolRecord symbol) {
        return jdbcClient.sql("""
                        INSERT INTO context_symbols (
                            symbol_id, file_snapshot_id, project_id, parent_symbol_id,
                            symbol_kind, symbol_name, qualified_name, signature,
                            visibility, exported, start_line, end_line, doc_summary
                        )
                        VALUES (
                            :symbolId, :fileSnapshotId, :projectId, :parentSymbolId,
                            :symbolKind, :symbolName, :qualifiedName, :signature,
                            :visibility, :exported, :startLine, :endLine, :docSummary
                        )
                        """)
                .param("symbolId", symbol.symbolId())
                .param("fileSnapshotId", symbol.fileSnapshotId())
                .param("projectId", symbol.projectId())
                .param("parentSymbolId", symbol.parentSymbolId())
                .param("symbolKind", symbol.symbolKind().name())
                .param("symbolName", symbol.symbolName())
                .param("qualifiedName", symbol.qualifiedName())
                .param("signature", symbol.signature())
                .param("visibility", symbol.visibility())
                .param("exported", symbol.exported())
                .param("startLine", symbol.startLine())
                .param("endLine", symbol.endLine())
                .param("docSummary", symbol.docSummary())
                .update();
    }

    public int insertSymbolRelation(SymbolRelationRecord relation) {
        return jdbcClient.sql("""
                        INSERT INTO context_symbol_relations (
                            relation_id, file_snapshot_id, project_id, source_symbol_id,
                            relation_kind, target_symbol_name, target_qualified_name,
                            target_module_path, source_line
                        )
                        VALUES (
                            :relationId, :fileSnapshotId, :projectId, :sourceSymbolId,
                            :relationKind, :targetSymbolName, :targetQualifiedName,
                            :targetModulePath, :sourceLine
                        )
                        """)
                .param("relationId", relation.relationId())
                .param("fileSnapshotId", relation.fileSnapshotId())
                .param("projectId", relation.projectId())
                .param("sourceSymbolId", relation.sourceSymbolId())
                .param("relationKind", relation.relationKind().name())
                .param("targetSymbolName", relation.targetSymbolName())
                .param("targetQualifiedName", relation.targetQualifiedName())
                .param("targetModulePath", relation.targetModulePath())
                .param("sourceLine", relation.sourceLine())
                .update();
    }

    public int insertCodeChunk(CodeChunkRecord chunk) {
        return jdbcClient.sql("""
                        INSERT INTO context_code_chunks (
                            chunk_id, file_snapshot_id, project_id, chunk_ordinal,
                            primary_symbol_id, enclosing_symbol_name, language, chunk_kind,
                            start_line, end_line, token_count, token_estimator_id,
                            raw_chunk_sha256, embedding_input_sha256, scope_header,
                            raw_content, search_tsv
                        )
                        VALUES (
                            :chunkId, :fileSnapshotId, :projectId, :chunkOrdinal,
                            :primarySymbolId, :enclosingSymbolName, :language, :chunkKind,
                            :startLine, :endLine, :tokenCount, :tokenEstimatorId,
                            :rawChunkSha256, :embeddingInputSha256, :scopeHeader,
                            :rawContent, to_tsvector('simple', :lexicalTokens)
                        )
                        """)
                .param("chunkId", chunk.chunkId())
                .param("fileSnapshotId", chunk.fileSnapshotId())
                .param("projectId", chunk.projectId())
                .param("chunkOrdinal", chunk.chunkOrdinal())
                .param("primarySymbolId", chunk.primarySymbolId())
                .param("enclosingSymbolName", chunk.enclosingSymbolName())
                .param("language", chunk.language())
                .param("chunkKind", chunk.chunkKind().name())
                .param("startLine", chunk.startLine())
                .param("endLine", chunk.endLine())
                .param("tokenCount", chunk.tokenCount())
                .param("tokenEstimatorId", chunk.tokenEstimatorId())
                .param("rawChunkSha256", chunk.rawChunkSha256())
                .param("embeddingInputSha256", chunk.embeddingInputSha256())
                .param("scopeHeader", chunk.scopeHeader())
                .param("rawContent", chunk.rawContent())
                .param("lexicalTokens", chunk.lexicalTokens())
                .update();
    }

    public int insertChunkEmbedding(ChunkEmbeddingRecord record) {
        PGvector pgVector = pgVectorJdbcSupport.toPgVector(record.vector(), record.identity().dimensions());
        return jdbcClient.sql("""
                        INSERT INTO context_chunk_embeddings (
                            embedding_id, project_id, embedding_provider, embedding_model_id,
                            embedding_model_version, dimensions, embedding_input_sha256,
                            embedding, created_at
                        )
                        VALUES (
                            :embeddingId, :projectId, :provider, :modelId,
                            :modelVersion, :dimensions, :embeddingInputSha256,
                            CAST(:embedding AS vector), NOW()
                        )
                        ON CONFLICT (
                            project_id, embedding_provider, embedding_model_id,
                            embedding_model_version, dimensions, embedding_input_sha256
                        ) DO NOTHING
                        """)
                .param("embeddingId", record.embeddingId())
                .param("projectId", record.projectId())
                .param("provider", record.identity().provider())
                .param("modelId", record.identity().modelId())
                .param("modelVersion", record.identity().modelVersion())
                .param("dimensions", record.identity().dimensions())
                .param("embeddingInputSha256", record.embeddingInputSha256())
                .param("embedding", pgVector.toString())
                .update();
    }

    /**
     * Project-scoped embedding identity lookup preserving tenant ownership, provider,
     * model/version identity, dimensions, and embedding input hash.
     */
    public Optional<UUID> findEmbeddingIdByProjectAndIdentity(
            long projectId,
            EmbeddingIdentity identity,
            String embeddingInputSha256
    ) {
        SafeProjectIdValidator.requireValid(projectId);
        Objects.requireNonNull(identity, "identity must not be null");
        ShaHexValidator.requireSha256Hex64(embeddingInputSha256, "embeddingInputSha256");

        return jdbcClient.sql("""
                        SELECT embedding_id
                        FROM context_chunk_embeddings
                        WHERE project_id = :projectId
                          AND embedding_provider = :provider
                          AND embedding_model_id = :modelId
                          AND embedding_model_version = :modelVersion
                          AND dimensions = :dimensions
                          AND embedding_input_sha256 = :embeddingInputSha256
                        """)
                .param("projectId", projectId)
                .param("provider", identity.provider())
                .param("modelId", identity.modelId())
                .param("modelVersion", identity.modelVersion())
                .param("dimensions", identity.dimensions())
                .param("embeddingInputSha256", embeddingInputSha256)
                .query(UUID.class)
                .optional();
    }

    /**
     * Bulk project-scoped embedding deduplication check: returns only hashes already stored
     * for the exact (projectId, provider, modelId, modelVersion, dimensions) scope.
     */
    public Set<String> findExistingEmbeddingInputHashes(
            long projectId,
            EmbeddingIdentity identity,
            Collection<String> candidateInputSha256s
    ) {
        SafeProjectIdValidator.requireValid(projectId);
        Objects.requireNonNull(identity, "identity must not be null");
        if (candidateInputSha256s == null || candidateInputSha256s.isEmpty()) {
            return Set.of();
        }
        List<String> validatedHashes = candidateInputSha256s.stream()
                .map(hash -> ShaHexValidator.requireSha256Hex64(hash, "embeddingInputSha256"))
                .distinct()
                .toList();

        List<String> existing = jdbcClient.sql("""
                        SELECT embedding_input_sha256
                        FROM context_chunk_embeddings
                        WHERE project_id = :projectId
                          AND embedding_provider = :provider
                          AND embedding_model_id = :modelId
                          AND embedding_model_version = :modelVersion
                          AND dimensions = :dimensions
                          AND embedding_input_sha256 IN (:hashes)
                        """)
                .param("projectId", projectId)
                .param("provider", identity.provider())
                .param("modelId", identity.modelId())
                .param("modelVersion", identity.modelVersion())
                .param("dimensions", identity.dimensions())
                .param("hashes", validatedHashes)
                .query(String.class)
                .list();
        return Set.copyOf(new LinkedHashSet<>(existing));
    }

    /**
     * Executes a 1024-dimension cosine-distance nearest-neighbor query with pgvector >= 0.8.0
     * iterative HNSW scan enabled in the local read-only transaction.
     */
    @Transactional(readOnly = true)
    public List<VectorSearchHit> findNearestEmbeddings1024(
            long projectId,
            String provider,
            String modelId,
            String modelVersion,
            float[] queryVector,
            int limit
    ) {
        PGvector pgVector = pgVectorJdbcSupport.toPgVector(queryVector, (short) 1024);
        jdbcClient.sql("SET LOCAL hnsw.iterative_scan = 'strict_order'").update();
        jdbcClient.sql("SET LOCAL hnsw.ef_search = 64").update();
        return jdbcClient.sql("""
                        SELECT embedding_id,
                               embedding_input_sha256,
                               (embedding::vector(1024)) <=> CAST(:queryVector AS vector(1024)) AS distance
                        FROM context_chunk_embeddings
                        WHERE dimensions = 1024
                          AND project_id = :projectId
                          AND embedding_provider = :provider
                          AND embedding_model_id = :modelId
                          AND embedding_model_version = :modelVersion
                        ORDER BY (embedding::vector(1024)) <=> CAST(:queryVector AS vector(1024)) ASC
                        LIMIT :limit
                        """)
                .param("queryVector", pgVector.toString())
                .param("projectId", projectId)
                .param("provider", provider)
                .param("modelId", modelId)
                .param("modelVersion", modelVersion)
                .param("limit", limit)
                .query((rs, rowNum) -> new VectorSearchHit(
                        rs.getObject("embedding_id", UUID.class),
                        rs.getString("embedding_input_sha256"),
                        rs.getDouble("distance")
                ))
                .list();
    }
}
