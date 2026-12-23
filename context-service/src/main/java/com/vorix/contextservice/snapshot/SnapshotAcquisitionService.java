package com.vorix.contextservice.snapshot;

import com.vorix.contextservice.client.GitContentClient;
import com.vorix.contextservice.client.GitContentClient.BlobBatchItemResult;
import com.vorix.contextservice.client.GitContentClient.BlobBatchResponse;
import com.vorix.contextservice.client.GitContentClient.BlobRequestItem;
import com.vorix.contextservice.client.GitContentClient.CommitCompareResponse;
import com.vorix.contextservice.client.GitContentClient.CompareChangedFileDto;
import com.vorix.contextservice.client.GitContentClient.OpenedArchiveStream;
import com.vorix.contextservice.client.GitUpstreamException;
import com.vorix.contextservice.client.GitUpstreamException.ErrorCategory;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.FileTier;
import com.vorix.contextservice.domain.enums.JobExecutionStage;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.infrastructure.observability.ContextSnapshotMetrics;
import com.vorix.contextservice.job.IndexingJobProcessor.JobExecutionOutcome;
import com.vorix.contextservice.job.JobLeaseHandle;
import com.vorix.contextservice.job.JobLeaseLostException;
import com.vorix.contextservice.job.RetryBackoffPolicy;
import com.vorix.contextservice.persistence.repository.RepositorySnapshotJdbcRepository;
import com.vorix.contextservice.snapshot.CommitResolutionService.ResolvedCommit;
import com.vorix.contextservice.snapshot.archive.ArchiveSecurityException;
import com.vorix.contextservice.snapshot.archive.SafeTarArchiveExtractor;
import com.vorix.contextservice.snapshot.archive.SafeTarArchiveExtractor.ArchiveExtractionResult;
import com.vorix.contextservice.snapshot.filter.RepositoryFileClassifier;
import com.vorix.contextservice.snapshot.filter.RepositoryFileClassifier.FileClassification;
import com.vorix.contextservice.snapshot.hash.ContentHasher;
import com.vorix.contextservice.snapshot.model.RepositorySnapshotRecord;
import com.vorix.contextservice.snapshot.model.SnapshotAcquisitionStrategy;
import com.vorix.contextservice.snapshot.model.SnapshotFileManifestEntry;
import com.vorix.contextservice.snapshot.model.StagedSnapshotHandle;
import com.vorix.contextservice.snapshot.staging.EphemeralStagingManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * End-to-end C4 Git Snapshot Acquisition & Secure Staging orchestrator.
 *
 * Enforces:
 * - Pre-acquisition and pre-commit live database lease ownership + live Project/Git authority checks.
 * - Authoritative ref -> immutable commit SHA resolution via Git Service.
 * - Validated snapshot reuse strictly scoped to (projectId, repositoryId, linkVersion, resolvedCommitSha).
 * - Hybrid acquisition: incremental batched blobs (<= 150 changed files with verified base snapshot)
 *   or streaming full archive extraction into isolated job-{jobId}-fence-{fencingToken} workspace.
 * - Atomic fenced persistence of snapshot metadata + manifest + SNAPSHOT_READY job checkpoint.
 * - Deterministic cleanup of partial staging directories on any failure, cancellation, or lease loss.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SnapshotAcquisitionService {

    private final ContextProperties contextProperties;
    private final CommitResolutionService commitResolutionService;
    private final GitContentClient gitContentClient;
    private final SafeTarArchiveExtractor archiveExtractor;
    private final EphemeralStagingManager stagingManager;
    private final RepositorySnapshotJdbcRepository snapshotRepository;
    private final AcquiredSnapshotReader snapshotReader;
    private final ContextSnapshotMetrics metrics;

    public JobExecutionOutcome acquireForJob(IndexingJobRecord job, JobLeaseHandle leaseHandle) {
        long startNanos = System.nanoTime();
        SnapshotAcquisitionStrategy strategy = SnapshotAcquisitionStrategy.FULL_ARCHIVE;
        UUID snapshotId = null;
        Path workspace = null;
        boolean committed = false;

        try {
            // 1. Pre-acquisition ownership & live authority gate
            leaseHandle.assertLiveDatabaseOwnership();
            leaseHandle.verifyLiveAuthority();

            // 2. Authoritative immutable commit SHA resolution (never trusts mutable branch or raw event SHA)
            ResolvedCommit resolved = commitResolutionService.resolveAuthoritativeCommit(job);
            String commitSha = resolved.resolvedCommitSha();

            // 3. Check for reusable verified READY snapshot on exact (project, repo, linkVersion, commitSha)
            Optional<RepositorySnapshotRecord> reusableOpt = snapshotRepository.findReusableReadySnapshot(
                    job.projectId(), job.repositoryId(), job.linkVersion(), commitSha);
            if (reusableOpt.isPresent()) {
                RepositorySnapshotRecord candidate = reusableOpt.get();
                Optional<StagedSnapshotHandle> verified = snapshotReader.verifyAndLoadSnapshot(candidate.snapshotId());
                if (verified.isPresent()) {
                    strategy = SnapshotAcquisitionStrategy.REUSED_SNAPSHOT;
                    metrics.recordAttempt(strategy.name());
                    leaseHandle.assertLiveDatabaseOwnership();
                    leaseHandle.verifyLiveAuthority();

                    Optional<UUID> canonicalSnapshotIdOpt = snapshotRepository.checkpointReusedSnapshotFenced(
                            candidate, job.jobId(), job.fencingToken(), leaseHandle.getOwnerInstanceId(),
                            resolved.requestedRef(), resolved.resolutionSource());
                    if (canonicalSnapshotIdOpt.isPresent()) {
                        UUID canonicalSnapshotId = canonicalSnapshotIdOpt.get();
                        committed = true;
                        metrics.recordSnapshotReused();
                        metrics.recordOutcome(strategy.name(), "SUCCESS", System.nanoTime() - startNanos);
                        log.info("Reused verified snapshotId={} for jobId={} projectId={} repoId={} linkVersion={} sha={}",
                                canonicalSnapshotId, job.jobId(), job.projectId(), job.repositoryId(), job.linkVersion(), commitSha);
                        return JobExecutionOutcome.checkpointedSnapshot(canonicalSnapshotId);
                    }
                    // Source snapshot was invalidated/expired concurrently; fall through to fresh acquisition
                    metrics.recordReuseRace();
                    log.info("Reusable snapshot {} became unavailable concurrently for jobId={}; falling through to fresh acquisition",
                            candidate.snapshotId(), job.jobId());
                }
            }

            // 4. Determine incremental batched blobs vs full streaming archive
            Optional<IncrementalPlan> incrementalPlan = tryPrepareIncrementalPlan(job, resolved, leaseHandle);
            strategy = incrementalPlan.isPresent()
                    ? SnapshotAcquisitionStrategy.INCREMENTAL_BLOBS
                    : SnapshotAcquisitionStrategy.FULL_ARCHIVE;
            metrics.recordAttempt(strategy.name());

            // 5. Allocate isolated per-job, per-fencing-token workspace & insert ACQUIRING metadata row
            snapshotId = UUID.randomUUID();
            String workspaceName = EphemeralStagingManager.workspaceName(job.jobId(), job.fencingToken());
            workspace = stagingManager.allocateWorkspace(job.jobId(), job.fencingToken());
            snapshotRepository.insertAcquiringSnapshot(
                    snapshotId, job.projectId(), job.repositoryId(), job.linkVersion(),
                    resolved.requestedRef(), commitSha, job.baseCommitSha(), resolved.resolutionSource(),
                    job.jobId(), job.fencingToken(), strategy, workspaceName);

            // 6. Execute acquisition into isolated workspace (with safe fallback to FULL_ARCHIVE if incremental blobs are incomplete)
            ArchiveExtractionResult result;
            if (incrementalPlan.isPresent()) {
                try {
                    result = executeIncrementalBlobsAcquisition(
                            job, resolved, incrementalPlan.get(), workspace, leaseHandle);
                } catch (IncompleteIncrementalBlobsException incompleteEx) {
                    metrics.recordFallbackToFullArchive("INCOMPLETE_BLOB_RESPONSE");
                    log.warn("Incremental blob fetch incomplete for jobId={} ({}); recreating clean workspace and falling back to FULL_ARCHIVE",
                            job.jobId(), incompleteEx.getMessage());
                    stagingManager.deleteWorkspaceSafely(workspace);
                    workspace = stagingManager.allocateWorkspace(job.jobId(), job.fencingToken());
                    strategy = SnapshotAcquisitionStrategy.FULL_ARCHIVE;
                    snapshotRepository.updateAcquiringStrategy(snapshotId, strategy);
                    metrics.recordAttempt(strategy.name());
                    result = executeFullArchiveAcquisition(job, resolved, workspace, leaseHandle);
                }
            } else {
                result = executeFullArchiveAcquisition(
                        job, resolved, workspace, leaseHandle);
            }

            // 7. Re-verify live DB ownership and live Project/Git authority AFTER extraction & BEFORE DB commit
            leaseHandle.assertLiveDatabaseOwnership();
            leaseHandle.verifyLiveAuthority();

            // 8. Atomic fenced commit of snapshot READY + manifest + SNAPSHOT_READY job checkpoint
            long ttlSeconds = Math.max(60L, contextProperties.getStaging().getSnapshotTtl().toSeconds());
            snapshotRepository.commitReadySnapshotAndCheckpointJobFenced(
                    snapshotId,
                    job.projectId(),
                    job.jobId(),
                    job.fencingToken(),
                    leaseHandle.getOwnerInstanceId(),
                    commitSha,
                    resolved.resolutionSource(),
                    result.archiveSha256(),
                    result.manifestSha256(),
                    result.compressedBytes(),
                    result.totalExtractedBytes(),
                    result.fileCount(),
                    result.indexableFileCount(),
                    result.skippedEntryCount(),
                    ttlSeconds,
                    result.manifestEntries()
            );
            committed = true;

            recordDiscoveredTierMetrics(result.manifestEntries());
            metrics.recordOutcome(strategy.name(), "SUCCESS", System.nanoTime() - startNanos);
            log.info("Acquired snapshotId={} strategy={} jobId={} projectId={} repoId={} linkVersion={} sha={} files={} indexable={}",
                    snapshotId, strategy, job.jobId(), job.projectId(), job.repositoryId(),
                    job.linkVersion(), commitSha, result.fileCount(), result.indexableFileCount());
            return JobExecutionOutcome.checkpointedSnapshot(snapshotId);

        } catch (JobLeaseLostException leaseLost) {
            metrics.recordStaleFenceRejection();
            metrics.recordOutcome(strategy.name(), "LEASE_LOST", System.nanoTime() - startNanos);
            cleanupFailedAttempt(snapshotId, workspace, "LEASE_LOST", leaseLost);
            throw leaseLost;
        } catch (ArchiveSecurityException secEx) {
            metrics.recordOutcome(strategy.name(), "ARCHIVE_SECURITY_FAILURE", System.nanoTime() - startNanos);
            cleanupFailedAttempt(snapshotId, workspace, secEx.getViolationCode().name(), secEx);
            return JobExecutionOutcome.permanentFailure(
                    JobExecutionStage.SNAPSHOT_FETCH,
                    secEx.getViolationCode().name(),
                    RetryBackoffPolicy.sanitizeDiagnosticDetail(secEx)
            );
        } catch (GitUpstreamException gitEx) {
            metrics.recordOutcome(strategy.name(), gitEx.getCategory().name(), System.nanoTime() - startNanos);
            cleanupFailedAttempt(snapshotId, workspace, gitEx.getErrorCode(), gitEx);
            if (gitEx.getCategory() == ErrorCategory.REPOSITORY_UNLINKED_OR_INACTIVE) {
                return JobExecutionOutcome.authorityRevoked(
                        gitEx.getErrorCode(),
                        RetryBackoffPolicy.sanitizeDiagnosticDetail(gitEx)
                );
            }
            if (gitEx.isRetryable()) {
                return JobExecutionOutcome.retryableFailure(
                        JobExecutionStage.SNAPSHOT_FETCH,
                        gitEx.getErrorCode(),
                        RetryBackoffPolicy.sanitizeDiagnosticDetail(gitEx),
                        gitEx.getRetryAfterSeconds()
                );
            }
            return JobExecutionOutcome.permanentFailure(
                    JobExecutionStage.SNAPSHOT_FETCH,
                    gitEx.getErrorCode(),
                    RetryBackoffPolicy.sanitizeDiagnosticDetail(gitEx)
            );
        } catch (Exception ex) {
            metrics.recordOutcome(strategy.name(), "UNEXPECTED_FAILURE", System.nanoTime() - startNanos);
            cleanupFailedAttempt(snapshotId, workspace, "SNAPSHOT_ACQUISITION_ERROR", ex);
            return JobExecutionOutcome.retryableFailure(
                    JobExecutionStage.SNAPSHOT_FETCH,
                    "SNAPSHOT_ACQUISITION_ERROR",
                    RetryBackoffPolicy.sanitizeDiagnosticDetail(ex),
                    null
            );
        } finally {
            if (!committed && workspace != null) {
                stagingManager.deleteWorkspaceSafely(workspace);
            }
        }
    }

    private ArchiveExtractionResult executeFullArchiveAcquisition(
            IndexingJobRecord job,
            ResolvedCommit resolved,
            Path workspace,
            JobLeaseHandle leaseHandle
    ) throws IOException {
        leaseHandle.assertLiveDatabaseOwnership();
        try (OpenedArchiveStream archive = gitContentClient.openArchiveStream(
                job.repositoryId(), resolved.resolvedCommitSha(), leaseHandle)) {
            if (archive.linkVersion() != job.linkVersion()) {
                throw new GitUpstreamException(
                        ErrorCategory.REPOSITORY_UNLINKED_OR_INACTIVE, 409, "LINK_VERSION_MISMATCH",
                        "Archive X-Vorix-Link-Version=" + archive.linkVersion()
                                + " does not match job linkVersion=" + job.linkVersion(), null, null);
            }
            return archiveExtractor.extractSafely(archive.stream(), workspace, leaseHandle);
        }
    }

    private Optional<IncrementalPlan> tryPrepareIncrementalPlan(
            IndexingJobRecord job,
            ResolvedCommit resolved,
            JobLeaseHandle leaseHandle
    ) {
        if (job.forceFull() || job.baseCommitSha() == null || job.baseCommitSha().isBlank()) {
            return Optional.empty();
        }
        Optional<RepositorySnapshotRecord> baseOpt = snapshotRepository.findReusableReadySnapshot(
                job.projectId(), job.repositoryId(), job.linkVersion(), job.baseCommitSha());
        if (baseOpt.isEmpty()) {
            return Optional.empty();
        }
        Optional<StagedSnapshotHandle> verifiedBase = snapshotReader.verifyAndLoadSnapshot(baseOpt.get().snapshotId());
        if (verifiedBase.isEmpty()) {
            return Optional.empty();
        }

        leaseHandle.assertLiveDatabaseOwnership();
        CommitCompareResponse compare;
        try {
            compare = gitContentClient.compareCommits(
                    job.repositoryId(), job.baseCommitSha(), resolved.resolvedCommitSha());
        } catch (GitUpstreamException ex) {
            if (ex.getCategory() == ErrorCategory.NOT_FOUND_OR_REF_MISSING) {
                // Base commit no longer reachable (e.g. force-push) -> fall back to full archive
                metrics.recordFallbackToFullArchive("COMPARE_NOT_FOUND");
                log.info("Compare base={}..head={} not found (possible force-push); falling back to FULL_ARCHIVE",
                        job.baseCommitSha(), resolved.resolvedCommitSha());
                return Optional.empty();
            }
            throw ex;
        }
        if (compare.linkVersion() != job.linkVersion()) {
            throw new GitUpstreamException(
                    ErrorCategory.REPOSITORY_UNLINKED_OR_INACTIVE, 409, "LINK_VERSION_MISMATCH",
                    "Compare linkVersion=" + compare.linkVersion() + " does not match job linkVersion=" + job.linkVersion(),
                    null, null);
        }
        if (compare.truncated()) {
            metrics.recordFallbackToFullArchive("COMPARE_TRUNCATED");
            return Optional.empty();
        }
        if (compare.changedFiles().size() > contextProperties.getSnapshot().getIncrementalMaxChangedFiles()) {
            metrics.recordFallbackToFullArchive("CHANGED_FILES_LIMIT");
            return Optional.empty();
        }
        return Optional.of(new IncrementalPlan(verifiedBase.get(), compare));
    }

    private ArchiveExtractionResult executeIncrementalBlobsAcquisition(
            IndexingJobRecord job,
            ResolvedCommit resolved,
            IncrementalPlan plan,
            Path workspace,
            JobLeaseHandle leaseHandle
    ) throws IOException {
        ContextProperties.SnapshotProperties limits = contextProperties.getSnapshot();
        ContextProperties.SnapshotProperties noStripLimits = copyWithoutTopLevelStrip(limits);
        StagedSnapshotHandle baseHandle = plan.baseSnapshot();
        List<CompareChangedFileDto> changedFiles = plan.compare().changedFiles();

        Set<String> removedOrReplacedPaths = new HashSet<>();
        List<BlobRequestItem> toFetch = new ArrayList<>();
        Set<String> expectedNormalizedFetchPaths = new HashSet<>();
        Map<String, CompareChangedFileDto> changedByNormalizedPath = new HashMap<>();

        for (CompareChangedFileDto cf : changedFiles) {
            leaseHandle.assertOwnership();
            String normalizedPath = SafeTarArchiveExtractor.validateAndNormalizePath(cf.path(), noStripLimits);
            if (normalizedPath.isEmpty()) {
                throw new ArchiveSecurityException(
                        ArchiveSecurityException.ViolationCode.INVALID_PATH,
                        "Empty path in compare changedFiles");
            }
            if ("REMOVED".equalsIgnoreCase(cf.changeType())) {
                removedOrReplacedPaths.add(normalizedPath);
                continue;
            }
            if (cf.previousPath() != null && !cf.previousPath().isBlank()) {
                String normalizedPrev = SafeTarArchiveExtractor.validateAndNormalizePath(cf.previousPath(), noStripLimits);
                if (!normalizedPrev.isEmpty()) {
                    removedOrReplacedPaths.add(normalizedPrev);
                }
            }
            removedOrReplacedPaths.add(normalizedPath);
            changedByNormalizedPath.put(normalizedPath, cf);
            if (expectedNormalizedFetchPaths.add(normalizedPath)) {
                toFetch.add(new BlobRequestItem(normalizedPath, cf.blobSha(), "100644"));
            }
        }

        List<SnapshotFileManifestEntry> newManifest = new ArrayList<>();
        Set<String> seenExactPaths = new HashSet<>();
        Map<String, String> seenLowerPaths = new HashMap<>();
        long totalExtractedBytes = 0L;
        int indexableCount = 0;
        int skippedCount = 0;

        // 1. Copy unchanged verified files from base snapshot into isolated workspace
        for (SnapshotFileManifestEntry baseEntry : baseHandle.allEntries()) {
            leaseHandle.assertOwnership();
            if (removedOrReplacedPaths.contains(baseEntry.relativePath())) {
                continue;
            }
            registerUniqueIncrementalPath(baseEntry.relativePath(), seenExactPaths, seenLowerPaths, limits);
            if (newManifest.size() + 1 > limits.getMaxFileCount()) {
                throw new ArchiveSecurityException(
                        ArchiveSecurityException.ViolationCode.MAX_FILE_COUNT_EXCEEDED,
                        "Incremental snapshot exceeded maximum file count");
            }
            if (baseEntry.fileSizeBytes() > limits.getMaxUncompressedBytes() - totalExtractedBytes) {
                throw new ArchiveSecurityException(
                        ArchiveSecurityException.ViolationCode.MAX_UNCOMPRESSED_SIZE_EXCEEDED,
                        "Incremental snapshot exceeded maximum uncompressed size");
            }
            if (baseEntry.stagedOnDisk()) {
                Path src = SafeTarArchiveExtractor.resolveContainedFileNoSymlinks(
                        baseHandle.stagingRoot(), baseEntry.relativePath());
                Path dst = SafeTarArchiveExtractor.resolveContainedFileNoSymlinks(workspace, baseEntry.relativePath());
                Files.createDirectories(dst.getParent());
                Files.copy(src, dst, LinkOption.NOFOLLOW_LINKS);
                indexableCount++;
            } else {
                skippedCount++;
            }
            totalExtractedBytes += baseEntry.fileSizeBytes();
            newManifest.add(new SnapshotFileManifestEntry(
                    baseEntry.relativePath(), baseEntry.fileSizeBytes(),
                    baseEntry.rawFileSha256(), baseEntry.gitBlobSha(),
                    "UNCHANGED", null,
                    baseEntry.fileTier(), baseEntry.detectedLanguage(), baseEntry.skipReason(),
                    baseEntry.regularFile(), baseEntry.gitLfsPointer(), baseEntry.gitSubmodule(),
                    baseEntry.hiddenFile(), baseEntry.stagedOnDisk()
            ));
        }

        // 2. Fetch added/modified/renamed blobs in batches <= 50 pinned to resolvedCommitSha
        if (!toFetch.isEmpty()) {
            leaseHandle.assertLiveDatabaseOwnership();
            BlobBatchResponse batchResponse = gitContentClient.fetchBlobs(
                    job.repositoryId(), resolved.resolvedCommitSha(), toFetch);
            if (batchResponse.linkVersion() != job.linkVersion()) {
                throw new GitUpstreamException(
                        ErrorCategory.REPOSITORY_UNLINKED_OR_INACTIVE, 409, "LINK_VERSION_MISMATCH",
                        "Blobs linkVersion changed during incremental fetch", null, null);
            }

            Set<String> receivedPaths = new HashSet<>();
            for (BlobBatchItemResult item : batchResponse.items()) {
                leaseHandle.assertOwnership();
                String normalizedPath = SafeTarArchiveExtractor.validateAndNormalizePath(item.path(), noStripLimits);
                if (normalizedPath.isEmpty()) {
                    throw new ArchiveSecurityException(
                            ArchiveSecurityException.ViolationCode.INVALID_PATH,
                            "Empty path in blob batch response");
                }
                registerUniqueIncrementalPath(normalizedPath, seenExactPaths, seenLowerPaths, limits);
                receivedPaths.add(normalizedPath);

                if (newManifest.size() + 1 > limits.getMaxFileCount()) {
                    throw new ArchiveSecurityException(
                            ArchiveSecurityException.ViolationCode.MAX_FILE_COUNT_EXCEEDED,
                            "Incremental snapshot exceeded maximum file count");
                }

                CompareChangedFileDto meta = changedByNormalizedPath.get(normalizedPath);
                String changeType = meta != null ? meta.changeType() : "MODIFIED";
                String previousPath = meta != null ? meta.previousPath() : null;

                if (!"COMPLETE".equalsIgnoreCase(item.status()) || item.content() == null) {
                    if (!isIntentionalBlobSkipStatus(item.status())) {
                        throw new IncompleteIncrementalBlobsException(
                                "Blob returned non-complete status " + item.status() + " for " + normalizedPath);
                    }
                    String skipReason = mapBlobSkipStatus(item.status());
                    boolean isLfs = "SKIPPED_LFS".equalsIgnoreCase(item.status());
                    boolean isSubmodule = "SKIPPED_SUBMODULE".equalsIgnoreCase(item.status());
                    boolean isRegular = !"SKIPPED_SYMLINK".equalsIgnoreCase(item.status()) && !isSubmodule;
                    skippedCount++;
                    newManifest.add(new SnapshotFileManifestEntry(
                            normalizedPath, Math.max(0L, item.sizeBytes()),
                            null, item.blobSha(), changeType, previousPath,
                            FileTier.TIER3_SKIPPED, isSubmodule ? "submodule" : "skipped", skipReason,
                            isRegular, isLfs, isSubmodule, isHiddenPath(normalizedPath), false
                    ));
                    continue;
                }

                byte[] bytes = item.content().getBytes(StandardCharsets.UTF_8);
                if (bytes.length > limits.getMaxSingleFileBytes()) {
                    throw new ArchiveSecurityException(
                            ArchiveSecurityException.ViolationCode.MAX_FILE_SIZE_EXCEEDED,
                            "Incremental blob exceeded maximum single file size");
                }
                if (bytes.length > limits.getMaxUncompressedBytes() - totalExtractedBytes) {
                    throw new ArchiveSecurityException(
                            ArchiveSecurityException.ViolationCode.MAX_UNCOMPRESSED_SIZE_EXCEEDED,
                            "Incremental snapshot exceeded maximum uncompressed size");
                }

                String rawSha256 = ContentHasher.sha256Hex(bytes);
                String blobSha = ContentHasher.gitBlobSha1Hex(bytes);
                FileClassification classification = RepositoryFileClassifier.classifyRegularFile(
                        normalizedPath, bytes, limits.getMaxSingleFileBytes(), limits.getMaxLineLengthChars());

                boolean stagedOnDisk = false;
                if (classification.isIndexable()) {
                    Path target = SafeTarArchiveExtractor.resolveContainedFileNoSymlinks(workspace, normalizedPath);
                    Files.createDirectories(target.getParent());
                    try (OutputStream out = Files.newOutputStream(
                            target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                        out.write(bytes);
                    }
                    stagedOnDisk = true;
                    indexableCount++;
                } else {
                    skippedCount++;
                }
                totalExtractedBytes += bytes.length;
                newManifest.add(new SnapshotFileManifestEntry(
                        normalizedPath, bytes.length, rawSha256, blobSha,
                        changeType, previousPath,
                        classification.tier(), classification.language(), classification.skipReason(),
                        true, classification.gitLfsPointer(), false, classification.hiddenFile(), stagedOnDisk
                ));
            }

            if (!receivedPaths.containsAll(expectedNormalizedFetchPaths)) {
                throw new IncompleteIncrementalBlobsException(
                        "Blob batch response omitted one or more requested paths");
            }
        }

        String manifestSha256 = ContentHasher.computeManifestSha256(newManifest);
        metrics.recordExtractedBytes(totalExtractedBytes);
        return new ArchiveExtractionResult(
                null,
                manifestSha256,
                0L,
                totalExtractedBytes,
                newManifest.size(),
                indexableCount,
                skippedCount,
                List.copyOf(newManifest)
        );
    }

    private static void registerUniqueIncrementalPath(
            String normalizedPath,
            Set<String> seenExact,
            Map<String, String> seenLower,
            ContextProperties.SnapshotProperties limits
    ) {
        if (!seenExact.add(normalizedPath) && limits.isRejectDuplicateEntries()) {
            throw new ArchiveSecurityException(
                    ArchiveSecurityException.ViolationCode.DUPLICATE_ARCHIVE_ENTRY,
                    "Duplicate path detected in incremental snapshot: " + normalizedPath);
        }
        String lower = normalizedPath.toLowerCase(Locale.ROOT);
        String previous = seenLower.putIfAbsent(lower, normalizedPath);
        if (previous != null && !previous.equals(normalizedPath) && limits.isRejectCaseCollisions()) {
            throw new ArchiveSecurityException(
                    ArchiveSecurityException.ViolationCode.CASE_COLLIDING_PATH,
                    "Case-colliding path detected in incremental snapshot");
        }
    }

    private static boolean isIntentionalBlobSkipStatus(String status) {
        if (status == null) return false;
        return switch (status.toUpperCase(Locale.ROOT)) {
            case "SKIPPED_SYMLINK", "SKIPPED_SUBMODULE", "SKIPPED_BINARY", "SKIPPED_LFS", "SKIPPED_OVERSIZED" -> true;
            default -> false;
        };
    }

    private static final class IncompleteIncrementalBlobsException extends RuntimeException {
        IncompleteIncrementalBlobsException(String message) {
            super(message);
        }
    }

    private void cleanupFailedAttempt(UUID snapshotId, Path workspace, String code, Throwable cause) {
        if (snapshotId != null) {
            try {
                snapshotRepository.markSnapshotFailed(
                        snapshotId, code, RetryBackoffPolicy.sanitizeDiagnosticDetail(cause));
            } catch (Exception ignored) {
            }
        }
        if (workspace != null) {
            stagingManager.deleteWorkspaceSafely(workspace);
        }
    }

    private void recordDiscoveredTierMetrics(List<SnapshotFileManifestEntry> entries) {
        int t1 = 0, t2 = 0, t3 = 0;
        for (SnapshotFileManifestEntry e : entries) {
            switch (e.fileTier()) {
                case TIER1_AST -> t1++;
                case TIER2_TEXT -> t2++;
                case TIER3_SKIPPED -> t3++;
            }
        }
        metrics.recordFilesDiscovered(FileTier.TIER1_AST, t1);
        metrics.recordFilesDiscovered(FileTier.TIER2_TEXT, t2);
        metrics.recordFilesDiscovered(FileTier.TIER3_SKIPPED, t3);
    }

    private static ContextProperties.SnapshotProperties copyWithoutTopLevelStrip(ContextProperties.SnapshotProperties src) {
        ContextProperties.SnapshotProperties copy = new ContextProperties.SnapshotProperties();
        copy.setMaxDirectoryDepth(src.getMaxDirectoryDepth());
        copy.setMaxPathLength(src.getMaxPathLength());
        copy.setMaxFilenameLength(src.getMaxFilenameLength());
        copy.setStripSingleTopLevelDirectory(false);
        return copy;
    }

    private static String mapBlobSkipStatus(String status) {
        if (status == null) return "SKIPPED";
        return switch (status.toUpperCase()) {
            case "SKIPPED_SYMLINK" -> RepositoryFileClassifier.SKIP_SYMLINK;
            case "SKIPPED_SUBMODULE" -> RepositoryFileClassifier.SKIP_SUBMODULE;
            case "SKIPPED_BINARY" -> RepositoryFileClassifier.SKIP_BINARY;
            case "SKIPPED_LFS" -> RepositoryFileClassifier.SKIP_GIT_LFS_POINTER;
            case "SKIPPED_OVERSIZED" -> RepositoryFileClassifier.SKIP_OVERSIZED;
            default -> "UPSTREAM_" + status.toUpperCase();
        };
    }

    private static boolean isHiddenPath(String path) {
        for (String seg : path.split("/")) {
            if (seg.startsWith(".") && seg.length() > 1) {
                return true;
            }
        }
        return false;
    }

    private record IncrementalPlan(StagedSnapshotHandle baseSnapshot, CommitCompareResponse compare) {
    }
}
