package com.vorix.contextservice.snapshot.archive;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.FileTier;
import com.vorix.contextservice.infrastructure.observability.ContextSnapshotMetrics;
import com.vorix.contextservice.job.JobLeaseHandle;
import com.vorix.contextservice.job.JobLeaseLostException;
import com.vorix.contextservice.snapshot.archive.ArchiveSecurityException.ViolationCode;
import com.vorix.contextservice.snapshot.archive.SafeTarArchiveExtractor.ArchiveExtractionResult;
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
import java.util.UUID;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * C4 Section 13.2 Archive Security Test Suite:
 * Verifies every malicious tar.gz vector is rejected during streaming without writing outside stagingRoot.
 */
class SafeTarArchiveExtractorSecurityTest {

    @TempDir
    Path tempDir;

    private ContextProperties properties;
    private SafeTarArchiveExtractor extractor;

    @BeforeEach
    void setUp() {
        properties = new ContextProperties();
        properties.getSnapshot().setMaxFileCount(20);
        properties.getSnapshot().setMaxSingleFileBytes(8192);
        properties.getSnapshot().setMaxUncompressedBytes(65_536);
        properties.getSnapshot().setMaxCompressedBytes(65_536);
        properties.getSnapshot().setMaxDirectoryDepth(5);
        properties.getSnapshot().setMaxPathLength(120);
        properties.getSnapshot().setMaxFilenameLength(40);
        properties.getSnapshot().setMaxCompressionRatio(15.0);
        properties.getSnapshot().setRatioCheckMinUncompressedBytes(16_384);

        extractor = new SafeTarArchiveExtractor(properties, new ContextSnapshotMetrics(new SimpleMeterRegistry()));
    }

    @Test
    void extractsValidArchiveComputesHashesAndExcludesTier3SkippedFromDisk() throws Exception {
        Path workspace = Files.createDirectory(tempDir.resolve("ws-valid"));
        byte[] gz = buildTarGz(tos -> {
            addFile(tos, "vorix-repo-abc123/src/App.java", "public class App {}\n".getBytes(StandardCharsets.UTF_8));
            addFile(tos, "vorix-repo-abc123/README.md", "# Vorix\n".getBytes(StandardCharsets.UTF_8));
            addFile(tos, "vorix-repo-abc123/package-lock.json", "{\"lockfileVersion\":3}".getBytes(StandardCharsets.UTF_8));
            addFile(tos, "vorix-repo-abc123/assets/logo.png", new byte[]{0, 1, 2, 3, 4});
            addFile(tos, "vorix-repo-abc123/data/model.bin",
                    "version https://git-lfs.github.com/spec/v1\noid sha256:4d7a214614ab2935c943f9e0ff69d22eadbb8f32b1258daaa5e2ca24d17e2393\nsize 12345\n"
                            .getBytes(StandardCharsets.UTF_8));
        });

        ArchiveExtractionResult res = extractor.extractSafely(new ByteArrayInputStream(gz), workspace, null);

        assertThat(res.fileCount()).isEqualTo(5);
        assertThat(res.indexableFileCount()).isEqualTo(2);
        assertThat(res.skippedEntryCount()).isEqualTo(3);
        assertThat(res.archiveSha256()).matches("^[0-9a-f]{64}$");
        assertThat(res.manifestSha256()).matches("^[0-9a-f]{64}$");

        assertThat(workspace.resolve("src/App.java")).exists();
        assertThat(workspace.resolve("README.md")).exists();
        assertThat(workspace.resolve("package-lock.json")).doesNotExist();
        assertThat(workspace.resolve("assets/logo.png")).doesNotExist();
        assertThat(workspace.resolve("data/model.bin")).doesNotExist();

        assertThat(res.manifestEntries()).anyMatch(e -> e.relativePath().equals("src/App.java") && e.fileTier() == FileTier.TIER1_AST && e.stagedOnDisk());
        assertThat(res.manifestEntries()).anyMatch(e -> e.relativePath().equals("data/model.bin") && e.gitLfsPointer() && !e.stagedOnDisk());
    }

    @Test
    void rejectsAllPathTraversalAbsoluteDriveUncNulAndExcessivePathVectors() throws Exception {
        assertPathRejected("repo/../../etc/passwd", ViolationCode.PATH_TRAVERSAL);
        assertPathRejected("repo/a\\..\\..\\escape.txt", ViolationCode.PATH_TRAVERSAL);
        assertPathRejected("/etc/passwd", ViolationCode.ABSOLUTE_OR_DRIVE_PATH);
        assertPathRejected("C:\\Windows\\System32\\evil.dll", ViolationCode.ABSOLUTE_OR_DRIVE_PATH);
        assertPathRejected("\\\\server\\share\\evil.txt", ViolationCode.UNC_PATH);
        assertPathRejected("//server/share/evil.txt", ViolationCode.UNC_PATH);
        assertPathRejected("repo/src/a\0b.java", ViolationCode.NUL_BYTE_IN_PATH);
        assertPathRejected("repo/a/b/c/d/e/f/too-deep.java", ViolationCode.MAX_DEPTH_EXCEEDED);
        assertPathRejected("repo/" + "x".repeat(45) + ".java", ViolationCode.FILENAME_TOO_LONG);
        assertPathRejected("repo/" + "a".repeat(35) + "/" + "b".repeat(35) + "/" + "c".repeat(35) + "/" + "d".repeat(35),
                ViolationCode.PATH_TOO_LONG);
    }

    @Test
    void rejectsSymlinksHardlinksAndSpecialDeviceEntries() throws Exception {
        // 1. Symlink escape attempt
        byte[] symlinkArchive = buildTarGz(tos -> {
            TarArchiveEntry sym = new TarArchiveEntry("repo/escape-link", TarConstants.LF_SYMLINK);
            sym.setLinkName("../../etc/passwd");
            tos.putArchiveEntry(sym);
            tos.closeArchiveEntry();
        });
        assertArchiveRejected(symlinkArchive, ViolationCode.SYMLINK_NOT_ALLOWED);

        // 2. Hard link escape attempt
        byte[] hardlinkArchive = buildTarGz(tos -> {
            TarArchiveEntry link = new TarArchiveEntry("repo/hard-link", TarConstants.LF_LINK);
            link.setLinkName("/etc/shadow");
            tos.putArchiveEntry(link);
            tos.closeArchiveEntry();
        });
        assertArchiveRejected(hardlinkArchive, ViolationCode.HARD_LINK_NOT_ALLOWED);

        // 3. FIFO special file
        byte[] fifoArchive = buildTarGz(tos -> {
            TarArchiveEntry fifo = new TarArchiveEntry("repo/myfifo", TarConstants.LF_FIFO);
            tos.putArchiveEntry(fifo);
            tos.closeArchiveEntry();
        });
        assertArchiveRejected(fifoArchive, ViolationCode.SPECIAL_FILE_NOT_ALLOWED);
    }

    @Test
    void rejectsDuplicateEntriesAndCaseCollidingPaths() throws Exception {
        byte[] dupArchive = buildTarGz(tos -> {
            addFile(tos, "repo/src/Main.java", "class A {}".getBytes(StandardCharsets.UTF_8));
            addFile(tos, "repo/src/Main.java", "class B {}".getBytes(StandardCharsets.UTF_8));
        });
        assertArchiveRejected(dupArchive, ViolationCode.DUPLICATE_ARCHIVE_ENTRY);

        byte[] caseArchive = buildTarGz(tos -> {
            addFile(tos, "repo/README.md", "one".getBytes(StandardCharsets.UTF_8));
            addFile(tos, "repo/readme.md", "two".getBytes(StandardCharsets.UTF_8));
        });
        assertArchiveRejected(caseArchive, ViolationCode.CASE_COLLIDING_PATH);
    }

    @Test
    void rejectsOversizedFileTooManyFilesDecompressionBombMalformedAndCancelledExtraction() throws Exception {
        // 1. Oversized single file (> 8192)
        byte[] oversized = buildTarGz(tos -> addFile(tos, "repo/big.java", new byte[9000]));
        assertArchiveRejected(oversized, ViolationCode.MAX_FILE_SIZE_EXCEEDED);

        // 2. Excessive file count (> 20)
        byte[] tooMany = buildTarGz(tos -> {
            for (int i = 0; i < 22; i++) {
                addFile(tos, "repo/f" + i + ".txt", "ok".getBytes(StandardCharsets.UTF_8));
            }
        });
        assertArchiveRejected(tooMany, ViolationCode.MAX_FILE_COUNT_EXCEEDED);

        // 3. Decompression bomb (highly compressible zeroes -> ratio > 15x)
        byte[] bomb = buildTarGz(tos -> {
            byte[] zeros = new byte[8000];
            for (int i = 0; i < 4; i++) {
                addFile(tos, "repo/zero" + i + ".txt", zeros);
            }
        });
        assertArchiveRejected(bomb, ViolationCode.COMPRESSION_RATIO_EXCEEDED);

        // 4. Malformed gzip/tar bytes
        assertArchiveRejected("not-a-gzip-stream".getBytes(StandardCharsets.UTF_8), ViolationCode.MALFORMED_ARCHIVE);

        // 5. Cancelled JobLeaseHandle aborts extraction immediately
        Path wsCancel = Files.createDirectory(tempDir.resolve("ws-cancel"));
        JobLeaseHandle cancelledHandle = new JobLeaseHandle(UUID.randomUUID(), 1L, "w1", Thread.currentThread());
        cancelledHandle.markOwnershipLostAndInterrupt();
        byte[] valid = buildTarGz(tos -> addFile(tos, "repo/App.java", "class App {}".getBytes(StandardCharsets.UTF_8)));
        assertThatThrownBy(() -> extractor.extractSafely(new ByteArrayInputStream(valid), wsCancel, cancelledHandle))
                .isInstanceOf(JobLeaseLostException.class);
        assertThat(wsCancel.resolve("App.java")).doesNotExist();
    }

    private void assertPathRejected(String rawPath, ViolationCode expectedCode) {
        assertThatThrownBy(() -> SafeTarArchiveExtractor.validateAndNormalizePath(rawPath, properties.getSnapshot()))
                .isInstanceOf(ArchiveSecurityException.class)
                .extracting(ex -> ((ArchiveSecurityException) ex).getViolationCode())
                .isEqualTo(expectedCode);
    }

    private void assertArchiveRejected(byte[] gzBytes, ViolationCode expectedCode) throws IOException {
        Path ws = Files.createDirectory(tempDir.resolve("ws-" + UUID.randomUUID()));
        assertThatThrownBy(() -> extractor.extractSafely(new ByteArrayInputStream(gzBytes), ws, null))
                .isInstanceOf(ArchiveSecurityException.class)
                .extracting(ex -> ((ArchiveSecurityException) ex).getViolationCode())
                .isEqualTo(expectedCode);
    }

    @FunctionalInterface
    interface TarWriter {
        void write(TarArchiveOutputStream tos) throws IOException;
    }

    static byte[] buildTarGz(TarWriter writer) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzos = new GZIPOutputStream(baos);
             TarArchiveOutputStream tos = new TarArchiveOutputStream(gzos)) {
            tos.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
            writer.write(tos);
        }
        return baos.toByteArray();
    }

    static void addFile(TarArchiveOutputStream tos, String name, byte[] bytes) throws IOException {
        TarArchiveEntry entry = new TarArchiveEntry(name);
        entry.setSize(bytes.length);
        tos.putArchiveEntry(entry);
        tos.write(bytes);
        tos.closeArchiveEntry();
    }
}
