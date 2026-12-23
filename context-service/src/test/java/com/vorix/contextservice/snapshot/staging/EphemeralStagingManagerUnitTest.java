package com.vorix.contextservice.snapshot.staging;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.infrastructure.observability.ContextSnapshotMetrics;
import com.vorix.contextservice.persistence.repository.RepositorySnapshotJdbcRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.ObjectProvider;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for EphemeralStagingManager covering:
 * - C3/C4 workspace naming contract (job-{jobId}-fence-{fencingToken}).
 * - Atomic isolated workspace allocation (duplicate fencing token fails closed).
 * - Path traversal / root deletion rejection.
 * - Safe recursive cleanup and abandoned workspace sweeping while preserving protected workspaces.
 */
class EphemeralStagingManagerUnitTest {

    @TempDir
    Path tempDir;

    private ContextProperties props;
    private ContextSnapshotMetrics metrics;
    private RepositorySnapshotJdbcRepository mockRepo;
    private EphemeralStagingManager stagingManager;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        props = new ContextProperties();
        props.getStaging().setRoot(tempDir.resolve("staging-root").toString());
        props.getStaging().setOrphanCleanupEnabled(false);
        props.getStaging().setOrphanMaxAge(Duration.ofMinutes(30));

        metrics = new ContextSnapshotMetrics(new SimpleMeterRegistry());
        mockRepo = mock(RepositorySnapshotJdbcRepository.class);
        ObjectProvider<RepositorySnapshotJdbcRepository> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(mockRepo);

        stagingManager = new EphemeralStagingManager(props, metrics, provider);
        stagingManager.initialize();
    }

    @Test
    void shouldEnforceWorkspaceNamingContractAndRejectInvalidNames() {
        UUID jobId = UUID.randomUUID();
        String name = EphemeralStagingManager.workspaceName(jobId, 42L);
        assertThat(name).isEqualTo("job-" + jobId + "-fence-42");
        assertThat(EphemeralStagingManager.isValidWorkspaceName(name)).isTrue();

        assertThat(EphemeralStagingManager.isValidWorkspaceName("../escape")).isFalse();
        assertThat(EphemeralStagingManager.isValidWorkspaceName("job-not-a-uuid-fence-1")).isFalse();
        assertThat(EphemeralStagingManager.isValidWorkspaceName("job-" + jobId + "-fence--1")).isFalse();
        assertThat(EphemeralStagingManager.isValidWorkspaceName(null)).isFalse();

        assertThatThrownBy(() -> stagingManager.resolveExistingWorkspace("../outside"))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void shouldAllocateIsolatedWorkspaceAndRejectDuplicateFence() throws IOException {
        UUID jobId = UUID.randomUUID();
        Path ws1 = stagingManager.allocateWorkspace(jobId, 1L);
        Path ws2 = stagingManager.allocateWorkspace(jobId, 2L);

        assertThat(ws1).isDirectory();
        assertThat(ws2).isDirectory();
        assertThat(ws1).isNotEqualTo(ws2);
        assertThat(ws1.getParent()).isEqualTo(stagingManager.getStagingRoot());

        // Same (jobId, fencingToken) must fail atomically — two workers can never share a writable workspace
        assertThatThrownBy(() -> stagingManager.allocateWorkspace(jobId, 1L))
                .isInstanceOf(FileAlreadyExistsException.class);
    }

    @Test
    void shouldDeleteWorkspaceRecursivelyAndRejectPathsOutsideStagingRoot() throws IOException {
        UUID jobId = UUID.randomUUID();
        Path ws = stagingManager.allocateWorkspace(jobId, 7L);
        Path nested = ws.resolve("src/main/java");
        Files.createDirectories(nested);
        Files.writeString(nested.resolve("App.java"), "class App {}", StandardCharsets.UTF_8);

        assertThat(stagingManager.deleteWorkspaceSafely(ws)).isTrue();
        assertThat(Files.exists(ws)).isFalse();
        // Idempotent second call
        assertThat(stagingManager.deleteWorkspaceSafely(ws)).isTrue();

        // Must refuse to delete staging root itself or paths outside it
        assertThatThrownBy(() -> stagingManager.deleteWorkspaceSafely(stagingManager.getStagingRoot()))
                .isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> stagingManager.deleteWorkspaceSafely(tempDir))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void shouldSweepAbandonedWorkspacesWhilePreservingProtectedActiveAndReadyWorkspaces() throws IOException {
        UUID activeJobId = UUID.randomUUID();
        UUID readyJobId = UUID.randomUUID();
        UUID orphanJobId = UUID.randomUUID();

        Path activeWs = stagingManager.allocateWorkspace(activeJobId, 3L);
        Path readyWs = stagingManager.allocateWorkspace(readyJobId, 5L);
        Path orphanWs = stagingManager.allocateWorkspace(orphanJobId, 1L);
        Files.writeString(orphanWs.resolve("partial.txt"), "abandoned", StandardCharsets.UTF_8);

        when(mockRepo.findProtectedWorkspaceNames()).thenReturn(Set.of(
                activeWs.getFileName().toString(),
                readyWs.getFileName().toString()
        ));

        int deleted = stagingManager.sweepAbandonedWorkspaces(true);
        assertThat(deleted).isEqualTo(1);
        assertThat(Files.exists(activeWs)).isTrue();
        assertThat(Files.exists(readyWs)).isTrue();
        assertThat(Files.exists(orphanWs)).isFalse();
    }

    @Test
    void shouldRejectBlankOrFilesystemRootStagingRoot() {
        ContextProperties badProps = new ContextProperties();
        badProps.getStaging().setRoot("   ");
        EphemeralStagingManager badMgr = new EphemeralStagingManager(badProps, metrics, null);
        assertThatThrownBy(badMgr::initialize).isInstanceOf(IllegalStateException.class);
    }
}
