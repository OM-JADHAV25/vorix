package com.vorix.contextservice.snapshot.model;

import com.vorix.contextservice.domain.enums.FileTier;

/**
 * Deterministic acquired file manifest entry persisted in context_repository_snapshot_files (V4).
 */
public record SnapshotFileManifestEntry(
        String relativePath,
        long fileSizeBytes,
        String rawFileSha256,
        String gitBlobSha,
        String changeType,
        String previousPath,
        FileTier fileTier,
        String detectedLanguage,
        String skipReason,
        boolean regularFile,
        boolean gitLfsPointer,
        boolean gitSubmodule,
        boolean hiddenFile,
        boolean stagedOnDisk
) {
}
