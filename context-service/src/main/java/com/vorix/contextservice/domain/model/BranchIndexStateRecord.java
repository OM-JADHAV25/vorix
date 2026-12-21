package com.vorix.contextservice.domain.model;

import java.time.Instant;
import java.util.UUID;

public record BranchIndexStateRecord(
        UUID repositoryId,
        long linkVersion,
        String refName,
        UUID activeGenerationId,
        String activeCommitSha,
        long activationSeq,
        Instant updatedAt
) {
}
