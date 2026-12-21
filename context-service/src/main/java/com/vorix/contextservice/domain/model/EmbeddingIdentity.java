package com.vorix.contextservice.domain.model;

/**
 * Explicit embedding provider, model, version, and dimension identity (C0 Correction #5).
 * Prevents collapsing model/version identity with raw file or chunk content hashes.
 */
public record EmbeddingIdentity(
        String provider,
        String modelId,
        String modelVersion,
        short dimensions
) {
    public EmbeddingIdentity {
        if (provider == null || provider.isBlank()) {
            throw new IllegalArgumentException("embedding provider must not be blank");
        }
        if (modelId == null || modelId.isBlank()) {
            throw new IllegalArgumentException("embedding modelId must not be blank");
        }
        if (modelVersion == null || modelVersion.isBlank()) {
            throw new IllegalArgumentException("embedding modelVersion must not be blank");
        }
        if (dimensions <= 0) {
            throw new IllegalArgumentException("embedding dimensions must be positive");
        }
    }
}
