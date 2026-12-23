package com.vorix.contextservice.snapshot;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.infrastructure.observability.ContextSnapshotMetrics;
import com.vorix.contextservice.persistence.repository.RepositorySnapshotJdbcRepository;
import com.vorix.contextservice.snapshot.archive.SafeTarArchiveExtractor;
import com.vorix.contextservice.snapshot.hash.ContentHasher;
import com.vorix.contextservice.snapshot.model.RepositorySnapshotRecord;
import com.vorix.contextservice.snapshot.model.SnapshotAcquisitionStatus;
import com.vorix.contextservice.snapshot.model.SnapshotFileManifestEntry;
import com.vorix.contextservice.snapshot.model.StagedSnapshotHandle;
import com.vorix.contextservice.snapshot.staging.EphemeralStagingManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Clean, read-only C4 -> C5 snapshot consumption contract.
 *
 * Verifies snapshot READY status, expiration, workspace presence, manifest SHA-256 determinism,
 * and on-disk file byte-size + SHA-256 integrity (without following symlinks) while holding an
 * active reader pin (AUDIT-03). Respects sharedFilesystem deployment topology (AUDIT-06).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class AcquiredSnapshotReader {

    private final RepositorySnapshotJdbcRepository snapshotRepository;
    private final EphemeralStagingManager stagingManager;
    private final ContextProperties contextProperties;
    private final ContextSnapshotMetrics metrics;

    public Optional<StagedSnapshotHandle> verifyAndLoadSnapshot(UUID snapshotId) {
        Optional<RepositorySnapshotRecord> recOpt = snapshotRepository.findById(snapshotId);
        if (recOpt.isEmpty()) {
            return Optional.empty();
        }
        RepositorySnapshotRecord rec = recOpt.get();
        UUID canonicalId = rec.reusedFromSnapshotId() != null ? rec.reusedFromSnapshotId() : rec.snapshotId();
        if (!canonicalId.equals(rec.snapshotId())) {
            recOpt = snapshotRepository.findById(canonicalId);
            if (recOpt.isEmpty()) {
                return Optional.empty();
            }
            rec = recOpt.get();
        }

        if (rec.acquisitionStatus() != SnapshotAcquisitionStatus.READY) {
            return Optional.empty();
        }
        if (rec.expiresAt() != null && rec.expiresAt().isBefore(Instant.now())) {
            metrics.recordSnapshotExpired();
            snapshotRepository.markSnapshotInvalidated(rec.snapshotId(), "SNAPSHOT_EXPIRED", "Snapshot TTL expired");
            return Optional.empty();
        }
        if (rec.stagingWorkspaceName() == null || !EphemeralStagingManager.isValidWorkspaceName(rec.stagingWorkspaceName())) {
            metrics.recordWorkspaceAccessFailure("INVALID_WORKSPACE_NAME");
            snapshotRepository.markSnapshotInvalidated(rec.snapshotId(), "INVALID_WORKSPACE_NAME", "Invalid workspace name");
            return Optional.empty();
        }

        try (AutoCloseable ignoredPin = stagingManager.pinWorkspaceForReading(rec.stagingWorkspaceName())) {
            Path workspaceDir = stagingManager.resolveExistingWorkspace(rec.stagingWorkspaceName());
            if (!Files.isDirectory(workspaceDir, LinkOption.NOFOLLOW_LINKS)) {
                metrics.recordWorkspaceAccessFailure("WORKSPACE_MISSING");
                if (contextProperties.getStaging().isSharedFilesystem()) {
                    snapshotRepository.markSnapshotInvalidated(
                            rec.snapshotId(), "WORKSPACE_MISSING", "Staging workspace missing on shared filesystem");
                } else {
                    log.warn("Snapshot {} workspace {} is absent on local-only staging root; failing closed without invalidating shared DB row.",
                            rec.snapshotId(), rec.stagingWorkspaceName());
                }
                return Optional.empty();
            }

            List<SnapshotFileManifestEntry> allEntries = snapshotRepository.findManifestFiles(rec.snapshotId());
            String recomputedManifest = ContentHasher.computeManifestSha256(allEntries);
            if (!recomputedManifest.equals(rec.manifestSha256())) {
                metrics.recordWorkspaceAccessFailure("MANIFEST_HASH_MISMATCH");
                snapshotRepository.markSnapshotInvalidated(rec.snapshotId(), "MANIFEST_HASH_MISMATCH",
                        "Persisted manifest hash does not match manifest entries");
                return Optional.empty();
            }

            for (SnapshotFileManifestEntry entry : allEntries) {
                if (!entry.stagedOnDisk()) {
                    continue;
                }
                try {
                    Path filePath = SafeTarArchiveExtractor.resolveContainedFileNoSymlinks(workspaceDir, entry.relativePath());
                    if (!Files.isRegularFile(filePath, LinkOption.NOFOLLOW_LINKS)) {
                        invalidateMissingOrCorrupted(rec.snapshotId(), "STAGED_FILE_MISSING", entry.relativePath());
                        return Optional.empty();
                    }
                    long actualSize = Files.size(filePath);
                    if (actualSize != entry.fileSizeBytes()) {
                        invalidateMissingOrCorrupted(rec.snapshotId(), "STAGED_FILE_SIZE_MISMATCH", entry.relativePath());
                        return Optional.empty();
                    }
                    byte[] bytes = Files.readAllBytes(filePath);
                    String actualSha256 = ContentHasher.sha256Hex(bytes);
                    if (!actualSha256.equals(entry.rawFileSha256())) {
                        invalidateMissingOrCorrupted(rec.snapshotId(), "STAGED_FILE_HASH_MISMATCH", entry.relativePath());
                        return Optional.empty();
                    }
                } catch (Exception ex) {
                    invalidateMissingOrCorrupted(rec.snapshotId(), "STAGED_FILE_VERIFY_ERROR", ex.getClass().getSimpleName());
                    return Optional.empty();
                }
            }

            List<SnapshotFileManifestEntry> indexable = allEntries.stream()
                    .filter(SnapshotFileManifestEntry::stagedOnDisk)
                    .toList();

            return Optional.of(new StagedSnapshotHandle(
                    rec.snapshotId(),
                    rec.projectId(),
                    rec.repositoryId(),
                    rec.linkVersion(),
                    rec.resolvedCommitSha(),
                    rec.manifestSha256(),
                    workspaceDir,
                    rec.acquiredAt(),
                    List.copyOf(allEntries),
                    List.copyOf(indexable)
            ));
        } catch (Exception ex) {
            metrics.recordWorkspaceAccessFailure("VERIFY_IO_ERROR");
            log.warn("Failed to verify snapshot {}: {}", rec.snapshotId(), ex.getClass().getSimpleName());
            return Optional.empty();
        }
    }

    /**
     * Opens a read-only InputStream to a staged file without following symlinks or allowing path escape.
     * Holds an active reader pin on the workspace until the returned stream is closed (AUDIT-03).
     */
    public InputStream openStagedFile(StagedSnapshotHandle handle, String relativePath) throws IOException {
        String workspaceName = handle.stagingRoot().getFileName().toString();
        AutoCloseable pin = stagingManager.pinWorkspaceForReading(workspaceName);
        try {
            Path filePath = SafeTarArchiveExtractor.resolveContainedFileNoSymlinks(handle.stagingRoot(), relativePath);
            if (!Files.isRegularFile(filePath, LinkOption.NOFOLLOW_LINKS)) {
                metrics.recordWorkspaceAccessFailure("OPEN_FILE_MISSING");
                closePinQuietly(pin);
                throw new IOException("Staged file does not exist or is not a regular file");
            }
            InputStream delegate = Files.newInputStream(filePath, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
            return new FilterInputStream(delegate) {
                @Override
                public void close() throws IOException {
                    try {
                        super.close();
                    } finally {
                        closePinQuietly(pin);
                    }
                }
            };
        } catch (IOException | RuntimeException ex) {
            closePinQuietly(pin);
            throw ex;
        }
    }

    private void invalidateMissingOrCorrupted(UUID snapshotId, String reasonCode, String detail) {
        metrics.recordWorkspaceAccessFailure(reasonCode);
        log.warn("Snapshot {} failed integrity verification ({}); marking INVALIDATED.", snapshotId, reasonCode);
        snapshotRepository.markSnapshotInvalidated(snapshotId, reasonCode, detail);
    }

    private static void closePinQuietly(AutoCloseable pin) {
        if (pin != null) {
            try {
                pin.close();
            } catch (Exception ignored) {
            }
        }
    }
}
