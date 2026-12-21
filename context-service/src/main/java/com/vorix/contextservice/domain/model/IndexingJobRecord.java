package com.vorix.contextservice.domain.model;

import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;

import java.time.Instant;
import java.util.UUID;

public record IndexingJobRecord(
        UUID jobId,
        long projectId,
        UUID repositoryId,
        long linkVersion,
        String defaultBranch,
        String refName,
        String baseCommitSha,
        String targetCommitSha,
        CommitResolutionSource commitResolutionSource,
        Long pullRequestNumber,
        String triggerType,
        UUID triggerEventId,
        String correlationId,
        boolean forceFull,
        short priority,
        String jobDedupKey,
        UUID activeGenerationId,
        IndexingJobStatus status,
        int attemptCount,
        int maxAttempts,
        long fencingToken,
        String lockedBy,
        Instant lockedAt,
        Instant leaseExpiresAt,
        Instant nextRunAt
) {
}
