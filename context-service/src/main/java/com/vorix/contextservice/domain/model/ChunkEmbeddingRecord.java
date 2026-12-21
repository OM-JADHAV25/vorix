package com.vorix.contextservice.domain.model;

import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import com.vorix.contextservice.domain.validation.ShaHexValidator;

import java.util.Objects;
import java.util.UUID;

public record ChunkEmbeddingRecord(
        UUID embeddingId,
        long projectId,
        EmbeddingIdentity identity,
        String embeddingInputSha256,
        float[] vector
) {
    public ChunkEmbeddingRecord {
        SafeProjectIdValidator.requireValid(projectId);
        Objects.requireNonNull(identity, "identity must not be null");
        ShaHexValidator.requireSha256Hex64(embeddingInputSha256, "embeddingInputSha256");
        if (vector == null || vector.length != identity.dimensions()) {
            throw new IllegalArgumentException(
                    "vector length must match identity dimensions (" + identity.dimensions() + ")"
            );
        }
    }
}
