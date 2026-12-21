package com.vorix.contextservice.domain.model;

import com.vorix.contextservice.domain.enums.IndexGenerationStatus;

import java.time.Instant;
import java.util.UUID;

public record IndexGenerationRecord(
        UUID generationId,
        long projectId,
        UUID repositoryId,
        long linkVersion,
        String refName,
        String targetCommitSha,
        IndexGenerationStatus status,
        Instant createdAt,
        Instant updatedAt
) {
}
