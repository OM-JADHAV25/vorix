package com.vorix.contextservice.snapshot.model;

import com.vorix.contextservice.domain.enums.CommitResolutionSource;

import java.time.Instant;
import java.util.UUID;

/**
 * Immutable persisted repository snapshot metadata from context_repository_snapshots (V4).
 */
public record RepositorySnapshotRecord(
        UUID snapshotId,
        long projectId,
        UUID repositoryId,
        long linkVersion,
        String requestedRef,
        String resolvedCommitSha,
        String baseCommitSha,
        CommitResolutionSource commitResolutionSource,
        UUID jobId,
        long fencingToken,
        SnapshotAcquisitionStatus acquisitionStatus,
        SnapshotAcquisitionStrategy acquisitionStrategy,
        UUID reusedFromSnapshotId,
        String stagingWorkspaceName,
        String archiveSha256,
        String manifestSha256,
        long compressedBytes,
        long totalExtractedBytes,
        int fileCount,
        int indexableFileCount,
        int skippedEntryCount,
        String failureCode,
        String failureDetail,
        Instant acquiredAt,
        Instant expiresAt
) {
}
