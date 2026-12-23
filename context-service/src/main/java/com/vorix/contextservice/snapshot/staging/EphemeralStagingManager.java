package com.vorix.contextservice.snapshot.staging;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.infrastructure.observability.ContextSnapshotMetrics;
import com.vorix.contextservice.persistence.repository.RepositorySnapshotJdbcRepository;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Isolated per-job, per-fencing-token staging workspace manager (C4 Section 7).
 *
 * Guarantees:
 * - Enforces naming contract: job-{jobId}-fence-{fencingToken}.
 * - Validates staging root (never filesystem root; restrictive POSIX 0700 where supported).
 * - Prevents path traversal and symlink-following during allocation and recursive cleanup.
 * - Sweeps abandoned workspaces without ever deleting active RUNNING or valid READY workspaces.
 */
@Slf4j
@Component
public class EphemeralStagingManager {

    private static final Pattern WORKSPACE_NAME_PATTERN =
            Pattern.compile("\\Ajob-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}-fence-[0-9]+\\z");

    private final ContextProperties contextProperties;
    private final ContextSnapshotMetrics metrics;
    private final ObjectProvider<RepositorySnapshotJdbcRepository> snapshotRepositoryProvider;
    private final ConcurrentHashMap<String, AtomicInteger> activeReaderPins = new ConcurrentHashMap<>();

    private Path stagingRoot;
    private ScheduledExecutorService cleanupScheduler;

    public EphemeralStagingManager(
            ContextProperties contextProperties,
            ContextSnapshotMetrics metrics,
            ObjectProvider<RepositorySnapshotJdbcRepository> snapshotRepositoryProvider
    ) {
        this.contextProperties = contextProperties;
        this.metrics = metrics;
        this.snapshotRepositoryProvider = snapshotRepositoryProvider;
    }

    @PostConstruct
    public void initialize() {
        String rawRoot = contextProperties.getStaging().getRoot();
        if (rawRoot == null || rawRoot.isBlank()) {
            throw new IllegalStateException("vorix.context.staging.root must not be blank");
        }
        Path candidate = Path.of(rawRoot).toAbsolutePath().normalize();
        if (candidate.getParent() == null) {
            throw new IllegalStateException("vorix.context.staging.root must not be a filesystem root: " + candidate);
        }
        try {
            Files.createDirectories(candidate);
            applyOwnerOnlyPermissionsIfPosix(candidate);
            this.stagingRoot = candidate.toRealPath(LinkOption.NOFOLLOW_LINKS);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to initialize staging root directory: " + candidate, ex);
        }

        if (contextProperties.getStaging().isOrphanCleanupEnabled()) {
            long intervalMs = Math.max(1_000L, contextProperties.getStaging().getOrphanCleanupInterval().toMillis());
            this.cleanupScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "context-staging-orphan-sweeper");
                t.setDaemon(true);
                return t;
            });
            this.cleanupScheduler.scheduleWithFixedDelay(this::runScheduledSweep, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        }
    }

    @PreDestroy
    void shutdown() {
        if (cleanupScheduler != null) {
            cleanupScheduler.shutdownNow();
        }
    }

    public Path getStagingRoot() {
        if (stagingRoot == null) {
            initialize();
        }
        return stagingRoot;
    }

    public static String workspaceName(UUID jobId, long fencingToken) {
        if (jobId == null || fencingToken < 0L) {
            throw new IllegalArgumentException("jobId must be non-null and fencingToken >= 0");
        }
        String name = "job-" + jobId + "-fence-" + fencingToken;
        if (!WORKSPACE_NAME_PATTERN.matcher(name).matches()) {
            throw new IllegalArgumentException("Invalid workspace name: " + name);
        }
        return name;
    }

    public static boolean isValidWorkspaceName(String name) {
        return name != null && WORKSPACE_NAME_PATTERN.matcher(name).matches();
    }

    public Path allocateWorkspace(UUID jobId, long fencingToken) throws IOException {
        Path root = getStagingRoot();
        String name = workspaceName(jobId, fencingToken);
        Path workspace = root.resolve(name).normalize();
        if (!workspace.getParent().equals(root)) {
            throw new SecurityException("Workspace path escaped staging root: " + name);
        }
        // Files.createDirectory fails atomically if already exists so two attempts cannot share a directory
        Files.createDirectory(workspace);
        applyOwnerOnlyPermissionsIfPosix(workspace);
        return workspace;
    }

    public Path resolveExistingWorkspace(String workspaceName) {
        if (!isValidWorkspaceName(workspaceName)) {
            throw new SecurityException("Rejected invalid staging workspace name");
        }
        Path root = getStagingRoot();
        Path resolved = root.resolve(workspaceName).normalize();
        if (!resolved.getParent().equals(root)) {
            throw new SecurityException("Workspace path escaped staging root");
        }
        return resolved;
    }

    /**
     * Acquires an in-process reader pin on a staging workspace so concurrent cleanup or sweeping
     * cannot delete files while a reader is actively verifying or streaming them (AUDIT-03).
     */
    public AutoCloseable pinWorkspaceForReading(String workspaceName) {
        if (!isValidWorkspaceName(workspaceName)) {
            throw new SecurityException("Rejected invalid staging workspace name for reader pin");
        }
        activeReaderPins.computeIfAbsent(workspaceName, k -> new AtomicInteger(0)).incrementAndGet();
        AtomicBoolean released = new AtomicBoolean(false);
        return () -> {
            if (released.compareAndSet(false, true)) {
                activeReaderPins.computeIfPresent(workspaceName, (k, count) ->
                        count.decrementAndGet() <= 0 ? null : count);
            }
        };
    }

    public boolean isWorkspacePinned(String workspaceName) {
        if (workspaceName == null) {
            return false;
        }
        AtomicInteger count = activeReaderPins.get(workspaceName);
        return count != null && count.get() > 0;
    }

    /**
     * Safely deletes a staging workspace without ever following symlinks.
     * Refuses deletion if an active in-process reader holds a pin on this workspace.
     * Returns true if deleted or already absent; returns false (and records failure/skip metric) otherwise.
     */
    public boolean deleteWorkspaceSafely(Path workspace) {
        if (workspace == null) {
            return true;
        }
        Path root = getStagingRoot();
        Path normalized = workspace.toAbsolutePath().normalize();
        if (normalized.equals(root) || !normalized.startsWith(root)) {
            metrics.recordCleanup("REJECTED_OUTSIDE_ROOT");
            throw new SecurityException("Refusing to delete path outside staging root: " + normalized);
        }
        String folderName = normalized.getFileName().toString();
        if (isWorkspacePinned(folderName)) {
            metrics.recordCleanup("SKIPPED_ACTIVE_READER");
            log.debug("Skipping deletion of staging workspace {} because an active reader holds a pin", folderName);
            return false;
        }
        if (!Files.exists(normalized, LinkOption.NOFOLLOW_LINKS)) {
            return true;
        }
        try {
            Files.walkFileTree(normalized, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    Files.deleteIfExists(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
                    if (exc != null) {
                        throw exc;
                    }
                    Files.deleteIfExists(dir);
                    return FileVisitResult.CONTINUE;
                }
            });
            metrics.recordCleanup("SUCCESS");
            return true;
        } catch (IOException ex) {
            metrics.recordCleanup("FAILURE");
            log.error("Failed to clean up staging workspace {}: {}", normalized.getFileName(), ex.getMessage());
            return false;
        }
    }

    /**
     * Sweeps abandoned workspace directories that do not belong to any active RUNNING job
     * or any valid non-expired READY snapshot.
     */
    public int sweepAbandonedWorkspaces(boolean ignoreMinAge) {
        Path root = getStagingRoot();
        RepositorySnapshotJdbcRepository repo = snapshotRepositoryProvider != null
                ? snapshotRepositoryProvider.getIfAvailable() : null;
        Set<String> protectedNames = repo != null ? repo.findProtectedWorkspaceNames() : Set.of();
        Instant cutoff = Instant.now().minus(contextProperties.getStaging().getOrphanMaxAge());

        int deleted = 0;
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(root)) {
            for (Path entry : stream) {
                String name = entry.getFileName().toString();
                if (!isValidWorkspaceName(name)) {
                    continue;
                }
                if (protectedNames.contains(name) || isWorkspacePinned(name)) {
                    continue;
                }
                if (!ignoreMinAge) {
                    FileTime mtime = Files.getLastModifiedTime(entry, LinkOption.NOFOLLOW_LINKS);
                    if (mtime.toInstant().isAfter(cutoff)) {
                        continue;
                    }
                }
                if (deleteWorkspaceSafely(entry)) {
                    deleted++;
                }
            }
        } catch (IOException ex) {
            metrics.recordCleanup("SWEEP_IO_ERROR");
            log.error("Failed while scanning staging root for abandoned workspaces: {}", ex.getMessage());
        }
        return deleted;
    }

    private void runScheduledSweep() {
        try {
            int cleaned = sweepAbandonedWorkspaces(false);
            if (cleaned > 0) {
                log.info("Swept {} abandoned staging workspace(s).", cleaned);
            }
        } catch (Exception ex) {
            log.error("Abandoned workspace sweep failed: {}", ex.getMessage());
        }
    }

    private static void applyOwnerOnlyPermissionsIfPosix(Path path) {
        if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
            try {
                Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rwx------"));
            } catch (IOException | UnsupportedOperationException ignored) {
            }
        }
    }
}
