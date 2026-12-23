package com.vorix.contextservice.snapshot.archive;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.infrastructure.observability.ContextSnapshotMetrics;
import com.vorix.contextservice.job.JobLeaseHandle;
import com.vorix.contextservice.job.JobLeaseHandle.CancellationReason;
import com.vorix.contextservice.job.JobLeaseLostException;
import com.vorix.contextservice.snapshot.archive.ArchiveSecurityException.ViolationCode;
import com.vorix.contextservice.snapshot.staging.EphemeralStagingManager;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveOutputStream;
import org.apache.commons.compress.archivers.tar.TarConstants;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * AUDIT-04 & AUDIT-03 deep security and reader-pin verification tests:
 * - PAX extended header path override traversal rejection.
 * - GNU long-name (>100 chars) traversal rejection & valid extraction.
 * - GNU sparse TAR entry rejection.
 * - Malformed TAR header rejection.
 * - Mid-stream lease cancellation abort.
 * - Active reader pin preventing concurrent workspace deletion until stream/pin closes.
 */
class C4Audit04ArchiveSecurityDeepTest {

    @TempDir
    Path tempDir;

    private ContextProperties props;
    private ContextSnapshotMetrics metrics;
    private SafeTarArchiveExtractor extractor;

    @BeforeEach
    void setUp() {
        props = new ContextProperties();
        props.getStaging().setRoot(tempDir.resolve("staging").toString());
        props.getStaging().setOrphanCleanupEnabled(false);
        props.getSnapshot().setMaxCompressedBytes(2_000_000L);
        props.getSnapshot().setMaxUncompressedBytes(4_000_000L);
        props.getSnapshot().setMaxSingleFileBytes(100_000L);
        props.getSnapshot().setMaxFileCount(100);
        props.getSnapshot().setMaxDirectoryDepth(16);
        props.getSnapshot().setMaxPathLength(256);
        props.getSnapshot().setMaxFilenameLength(120);
        props.getSnapshot().setMaxExtractionDuration(Duration.ofSeconds(15));
        props.getSnapshot().setStripSingleTopLevelDirectory(true);

        metrics = new ContextSnapshotMetrics(new SimpleMeterRegistry());
        extractor = new SafeTarArchiveExtractor(props, metrics);
    }

    @Test
    void rejectsPaxExtendedHeaderPathOverrideAttemptingTraversal() throws Exception {
        // Craft a TAR with a PAX extended header overriding path to a traversal path
        byte[] tarGz = buildTarGz(tos -> {
            tos.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
            String maliciousPaxPath = "repo/" + "a".repeat(110) + "/../../etc/passwd";
            byte[] data = "evil".getBytes(StandardCharsets.UTF_8);
            TarArchiveEntry entry = new TarArchiveEntry(maliciousPaxPath);
            entry.setSize(data.length);
            tos.putArchiveEntry(entry);
            tos.write(data);
            tos.closeArchiveEntry();
        });

        Path ws = Files.createDirectory(tempDir.resolve("ws-pax"));
        assertThatThrownBy(() -> extractor.extractSafely(new ByteArrayInputStream(tarGz), ws, null))
                .isInstanceOf(ArchiveSecurityException.class)
                .satisfies(ex -> assertThat(((ArchiveSecurityException) ex).getViolationCode())
                        .isEqualTo(ViolationCode.PATH_TRAVERSAL));
    }

    @Test
    void handlesGnuLongNameSafelyRejectingTraversalAndAcceptingValidLongPath() throws Exception {
        // 1. GNU long-name with traversal must be rejected
        byte[] badGnu = buildTarGz(tos -> {
            tos.setLongFileMode(TarArchiveOutputStream.LONGFILE_GNU);
            String badPath = "repo/" + "dir_segment_".repeat(10) + "/../../escape.java";
            byte[] data = "bad".getBytes(StandardCharsets.UTF_8);
            TarArchiveEntry entry = new TarArchiveEntry(badPath);
            entry.setSize(data.length);
            tos.putArchiveEntry(entry);
            tos.write(data);
            tos.closeArchiveEntry();
        });
        Path wsBad = Files.createDirectory(tempDir.resolve("ws-gnu-bad"));
        assertThatThrownBy(() -> extractor.extractSafely(new ByteArrayInputStream(badGnu), wsBad, null))
                .isInstanceOf(ArchiveSecurityException.class)
                .satisfies(ex -> assertThat(((ArchiveSecurityException) ex).getViolationCode())
                        .isEqualTo(ViolationCode.PATH_TRAVERSAL));

        // 2. Valid GNU long-name (>100 chars, within limits) succeeds cleanly
        String validRel = "src/main/java/com/vorix/deep/nested/module/subpackage/component/" + "VeryLongValidClassName".repeat(2) + ".java";
        byte[] goodGnu = buildTarGz(tos -> {
            tos.setLongFileMode(TarArchiveOutputStream.LONGFILE_GNU);
            byte[] data = "class LongName {}\n".getBytes(StandardCharsets.UTF_8);
            TarArchiveEntry entry = new TarArchiveEntry("repo/" + validRel);
            entry.setSize(data.length);
            tos.putArchiveEntry(entry);
            tos.write(data);
            tos.closeArchiveEntry();
        });
        Path wsGood = Files.createDirectory(tempDir.resolve("ws-gnu-good"));
        SafeTarArchiveExtractor.ArchiveExtractionResult res =
                extractor.extractSafely(new ByteArrayInputStream(goodGnu), wsGood, null);
        assertThat(res.fileCount()).isEqualTo(1);
        assertThat(wsGood.resolve(validRel)).exists();
    }

    @Test
    void rejectsGnuSparseTarEntryExplicitly() throws Exception {
        byte[] sparseTarGz = buildTarGz(tos -> {
            TarArchiveEntry sparse = new TarArchiveEntry("repo/sparse.bin", TarConstants.LF_GNUTYPE_SPARSE);
            sparse.setSize(0);
            tos.putArchiveEntry(sparse);
            tos.closeArchiveEntry();
        });

        Path ws = Files.createDirectory(tempDir.resolve("ws-sparse"));
        assertThatThrownBy(() -> extractor.extractSafely(new ByteArrayInputStream(sparseTarGz), ws, null))
                .isInstanceOf(ArchiveSecurityException.class)
                .satisfies(ex -> assertThat(((ArchiveSecurityException) ex).getViolationCode())
                        .isEqualTo(ViolationCode.SPECIAL_FILE_NOT_ALLOWED));
    }

    @Test
    void rejectsMalformedArchiveAndAbortsMidStreamOnLeaseLoss() throws Exception {
        // 1. Corrupt non-gzip bytes
        Path wsCorrupt = Files.createDirectory(tempDir.resolve("ws-corrupt"));
        assertThatThrownBy(() -> extractor.extractSafely(
                new ByteArrayInputStream("NOT_A_VALID_GZIP_STREAM".getBytes(StandardCharsets.UTF_8)), wsCorrupt, null))
                .isInstanceOf(ArchiveSecurityException.class)
                .satisfies(ex -> assertThat(((ArchiveSecurityException) ex).getViolationCode())
                        .isEqualTo(ViolationCode.MALFORMED_ARCHIVE));

        // 2. Lease lost before/during extraction aborts with JobLeaseLostException
        byte[] validArchive = buildTarGz(tos -> {
            byte[] data = "class A {}\n".getBytes(StandardCharsets.UTF_8);
            TarArchiveEntry e = new TarArchiveEntry("repo/A.java");
            e.setSize(data.length);
            tos.putArchiveEntry(e);
            tos.write(data);
            tos.closeArchiveEntry();
        });
        JobLeaseHandle lostHandle = new JobLeaseHandle(
                UUID.randomUUID(), 1L, "worker-1", Thread.currentThread(), () -> false, () -> {});
        lostHandle.markOwnershipLostAndInterrupt(CancellationReason.LEASE_RENEWAL_REJECTED);
        Thread.interrupted(); // clear interrupt flag for clean assertion

        Path wsCancelled = Files.createDirectory(tempDir.resolve("ws-lease-lost"));
        assertThatThrownBy(() -> extractor.extractSafely(new ByteArrayInputStream(validArchive), wsCancelled, lostHandle))
                .isInstanceOf(JobLeaseLostException.class);
    }

    @Test
    void readerPinPreventsConcurrentWorkspaceDeletionUntilClosed() throws Exception {
        EphemeralStagingManager staging = new EphemeralStagingManager(props, metrics, null);
        staging.initialize();

        UUID jobId = UUID.randomUUID();
        Path ws = staging.allocateWorkspace(jobId, 3L);
        String wsName = ws.getFileName().toString();
        Path file = ws.resolve("Main.java");
        Files.writeString(file, "class Main {}", StandardCharsets.UTF_8);

        try (AutoCloseable ignoredPin = staging.pinWorkspaceForReading(wsName)) {
            assertThat(staging.isWorkspacePinned(wsName)).isTrue();
            // Both direct deletion and sweeping MUST refuse to delete while pinned
            assertThat(staging.deleteWorkspaceSafely(ws)).isFalse();
            assertThat(staging.sweepAbandonedWorkspaces(true)).isEqualTo(0);
            assertThat(file).exists();
        }

        // Once pin closes, workspace can be cleaned up cleanly
        assertThat(staging.isWorkspacePinned(wsName)).isFalse();
        assertThat(staging.deleteWorkspaceSafely(ws)).isTrue();
        assertThat(ws).doesNotExist();
    }

    @FunctionalInterface
    private interface TarWriter {
        void write(TarArchiveOutputStream tos) throws IOException;
    }

    private static byte[] buildTarGz(TarWriter writer) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzos = new GZIPOutputStream(baos);
             TarArchiveOutputStream tos = new TarArchiveOutputStream(gzos)) {
            writer.write(tos);
        }
        return baos.toByteArray();
    }
}
