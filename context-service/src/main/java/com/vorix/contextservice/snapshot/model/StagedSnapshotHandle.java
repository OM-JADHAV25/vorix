package com.vorix.contextservice.snapshot.model;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Immutable, integrity-verified C4 -> C5 consumption handle for a staged repository snapshot.
 */
public record StagedSnapshotHandle(
        UUID snapshotId,
        long projectId,
        UUID repositoryId,
        long linkVersion,
        String resolvedCommitSha,
        String manifestSha256,
        Path stagingRoot,
        Instant acquiredAt,
        List<SnapshotFileManifestEntry> allEntries,
        List<SnapshotFileManifestEntry> indexableEntries
) {
}
