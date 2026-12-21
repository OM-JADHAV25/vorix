package com.vorix.contextservice.domain.model;

import com.vorix.contextservice.domain.enums.ChunkKind;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import com.vorix.contextservice.domain.validation.ShaHexValidator;

import java.util.UUID;

/**
 * Semantic code chunk model preserving:
 * - Provider/model-specific tokenEstimatorId alongside tokenCount (C0 Correction #2)
 * - Distinct rawChunkSha256 and embeddingInputSha256 hashes (C0 Correction #5)
 */
public record CodeChunkRecord(
        UUID chunkId,
        UUID fileSnapshotId,
        long projectId,
        int chunkOrdinal,
        UUID primarySymbolId,
        String enclosingSymbolName,
        String language,
        ChunkKind chunkKind,
        int startLine,
        int endLine,
        int tokenCount,
        String tokenEstimatorId,
        String rawChunkSha256,
        String embeddingInputSha256,
        String scopeHeader,
        String rawContent,
        String lexicalTokens
) {
    public CodeChunkRecord {
        SafeProjectIdValidator.requireValid(projectId);
        if (tokenCount <= 0) {
            throw new IllegalArgumentException("tokenCount must be positive");
        }
        if (tokenEstimatorId == null || tokenEstimatorId.isBlank()) {
            throw new IllegalArgumentException("tokenEstimatorId must not be blank");
        }
        ShaHexValidator.requireSha256Hex64(rawChunkSha256, "rawChunkSha256");
        ShaHexValidator.requireSha256Hex64(embeddingInputSha256, "embeddingInputSha256");
    }
}
