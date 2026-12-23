package com.vorix.contextservice.snapshot.archive;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.FileTier;
import com.vorix.contextservice.infrastructure.observability.ContextSnapshotMetrics;
import com.vorix.contextservice.job.JobLeaseHandle;
import com.vorix.contextservice.snapshot.archive.ArchiveSecurityException.ViolationCode;
import com.vorix.contextservice.snapshot.filter.RepositoryFileClassifier;
import com.vorix.contextservice.snapshot.filter.RepositoryFileClassifier.FileClassification;
import com.vorix.contextservice.snapshot.hash.ContentHasher;
import com.vorix.contextservice.snapshot.model.SnapshotFileManifestEntry;
import lombok.RequiredArgsConstructor;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

/**
 * Streaming, security-hardened tar.gz archive validator and extractor (C4 Section 6).
 *
 * Treats every archive and every entry as untrusted input:
 * - Enforces compressed size, uncompressed size, per-file size (header & actual bytes), entry count,
 *   compression ratio, directory depth, path length, filename length, and extraction timeout DURING streaming.
 * - Rejects Tar-Slip (..), absolute paths, Windows drive letters, UNC paths, NUL bytes, mixed separators,
 *   symlinks, hardlinks, devices/FIFOs, duplicate paths, and case-colliding paths.
 * - Never follows symlinks during directory creation or file writing.
 * - Computes streaming archive SHA-256, per-file SHA-256, Git blob SHA-1, and deterministic manifest SHA-256.
 */
@Component
@RequiredArgsConstructor
public class SafeTarArchiveExtractor {

    private static final Pattern WINDOWS_DRIVE_PATTERN = Pattern.compile("^[A-Za-z]:.*");
    private static final int STREAM_BUFFER_SIZE = 16_384;

    public record ArchiveExtractionResult(
            String archiveSha256,
            String manifestSha256,
            long compressedBytes,
            long totalExtractedBytes,
            int fileCount,
            int indexableFileCount,
            int skippedEntryCount,
            List<SnapshotFileManifestEntry> manifestEntries
    ) {
    }

    private final ContextProperties contextProperties;
    private final ContextSnapshotMetrics metrics;

    public ArchiveExtractionResult extractSafely(
            InputStream gzipStream,
            Path stagingWorkspace,
            JobLeaseHandle leaseHandle
    ) {
        ContextProperties.SnapshotProperties limits = contextProperties.getSnapshot();
        Path canonicalRoot = stagingWorkspace.toAbsolutePath().normalize();
        Instant deadline = Instant.now().plus(limits.getMaxExtractionDuration());

        MessageDigest archiveDigest = ContentHasher.newSha256Digest();
        BoundedCountingInputStream compressedCounter = new BoundedCountingInputStream(
                gzipStream, limits.getMaxCompressedBytes(), deadline, leaseHandle);
        DigestInputStream digestStream = new DigestInputStream(compressedCounter, archiveDigest);

        long totalUncompressed = 0L;
        int fileCount = 0;
        int indexableCount = 0;
        int skippedCount = 0;
        Set<String> seenExactPaths = new HashSet<>();
        Map<String, String> seenLowerPaths = new HashMap<>();
        List<SnapshotFileManifestEntry> manifest = new ArrayList<>();

        try (GZIPInputStream gis = new GZIPInputStream(digestStream);
             TarArchiveInputStream tais = new TarArchiveInputStream(gis)) {

            TarArchiveEntry entry;
            while ((entry = nextEntrySafely(tais)) != null) {
                checkDeadlineAndLease(deadline, leaseHandle);

                // PAX extended headers are already applied internally by TarArchiveInputStream
                if (entry.isPaxHeader() || entry.isGlobalPaxHeader()) {
                    continue;
                }

                // Reject non-regular/non-directory special entries explicitly
                if (entry.isLink()) {
                    throw violation(ViolationCode.HARD_LINK_NOT_ALLOWED,
                            "Hard link entry rejected in archive");
                }
                if (entry.isSymbolicLink()) {
                    if (limits.isRejectSymlinks() || isEscapingSymlinkTarget(entry.getLinkName())) {
                        throw violation(ViolationCode.SYMLINK_NOT_ALLOWED,
                                "Symbolic link entry rejected in archive");
                    }
                    String normalizedSym = validateAndNormalizePath(entry.getName(), limits);
                    if (!normalizedSym.isEmpty()) {
                        registerUniquePath(normalizedSym, seenExactPaths, seenLowerPaths, limits);
                        manifest.add(new SnapshotFileManifestEntry(
                                normalizedSym, 0L, null, null, "ADDED", null,
                                FileTier.TIER3_SKIPPED, "symlink", RepositoryFileClassifier.SKIP_SYMLINK,
                                false, false, false, isHiddenPath(normalizedSym), false
                        ));
                        skippedCount++;
                    }
                    continue;
                }
                if (entry.isCharacterDevice() || entry.isBlockDevice() || entry.isFIFO()) {
                    throw violation(ViolationCode.SPECIAL_FILE_NOT_ALLOWED,
                            "Special device/FIFO entry rejected in archive");
                }
                if (entry.isSparse() || entry.isGNUSparse() || entry.isPaxGNUSparse()
                        || entry.isOldGNUSparse() || entry.isStarSparse()) {
                    throw violation(ViolationCode.SPECIAL_FILE_NOT_ALLOWED,
                            "Sparse TAR entry rejected in archive");
                }
                if (entry.isDirectory()) {
                    // Validate directory path syntax (catches traversal directories) without creating empty dirs unnecessarily
                    validateAndNormalizePath(entry.getName(), limits);
                    continue;
                }
                if (!entry.isFile()) {
                    throw violation(ViolationCode.SPECIAL_FILE_NOT_ALLOWED,
                            "Unsupported non-regular archive entry type rejected");
                }

                String normalizedPath = validateAndNormalizePath(entry.getName(), limits);
                if (normalizedPath.isEmpty()) {
                    continue;
                }
                registerUniquePath(normalizedPath, seenExactPaths, seenLowerPaths, limits);

                fileCount++;
                if (fileCount > limits.getMaxFileCount()) {
                    throw violation(ViolationCode.MAX_FILE_COUNT_EXCEEDED,
                            "Archive exceeded maximum file count of " + limits.getMaxFileCount());
                }

                long declaredSize = entry.getSize();
                long realSize = entry.getRealSize();
                if (declaredSize < 0 || declaredSize > limits.getMaxSingleFileBytes()
                        || realSize < 0 || realSize > limits.getMaxSingleFileBytes()) {
                    throw violation(ViolationCode.MAX_FILE_SIZE_EXCEEDED,
                            "Archive entry exceeded maximum single file size of " + limits.getMaxSingleFileBytes());
                }

                // Stream entry bytes with overflow-safe per-file, total uncompressed, ratio, deadline, and lease checks
                ByteArrayOutputStream entryBuf = new ByteArrayOutputStream((int) Math.min(declaredSize, 65_536L));
                byte[] chunk = new byte[STREAM_BUFFER_SIZE];
                long entryRead = 0L;
                int n;
                while ((n = tais.read(chunk)) != -1) {
                    checkDeadlineAndLease(deadline, leaseHandle);
                    if (n > limits.getMaxSingleFileBytes() - entryRead) {
                        throw violation(ViolationCode.MAX_FILE_SIZE_EXCEEDED,
                                "Streamed archive entry exceeded maximum single file size");
                    }
                    entryRead += n;
                    if (n > limits.getMaxUncompressedBytes() - totalUncompressed) {
                        throw violation(ViolationCode.MAX_UNCOMPRESSED_SIZE_EXCEEDED,
                                "Archive exceeded maximum uncompressed size of " + limits.getMaxUncompressedBytes());
                    }
                    totalUncompressed += n;
                    enforceCompressionRatio(totalUncompressed, compressedCounter.getBytesRead(), limits);
                    entryBuf.write(chunk, 0, n);
                }

                byte[] fileBytes = entryBuf.toByteArray();
                String rawSha256 = ContentHasher.sha256Hex(fileBytes);
                String gitBlobSha = ContentHasher.gitBlobSha1Hex(fileBytes);
                FileClassification classification = RepositoryFileClassifier.classifyRegularFile(
                        normalizedPath, fileBytes, limits.getMaxSingleFileBytes(), limits.getMaxLineLengthChars());

                boolean stagedOnDisk = false;
                if (classification.isIndexable()) {
                    Path targetFile = resolveContainedFileNoSymlinks(canonicalRoot, normalizedPath);
                    Files.createDirectories(targetFile.getParent());
                    verifyNoSymlinksInParentChain(canonicalRoot, targetFile.getParent());
                    try (OutputStream out = Files.newOutputStream(
                            targetFile, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                        out.write(fileBytes);
                    }
                    stagedOnDisk = true;
                    indexableCount++;
                } else {
                    skippedCount++;
                }

                manifest.add(new SnapshotFileManifestEntry(
                        normalizedPath,
                        fileBytes.length,
                        rawSha256,
                        gitBlobSha,
                        "ADDED",
                        null,
                        classification.tier(),
                        classification.language(),
                        classification.skipReason(),
                        true,
                        classification.gitLfsPointer(),
                        false,
                        classification.hiddenFile(),
                        stagedOnDisk
                ));
            }

            // Drain any trailing gzip footer bytes so archive SHA-256 covers the full stream
            byte[] drain = new byte[4096];
            while (digestStream.read(drain) != -1) {
                checkDeadlineAndLease(deadline, leaseHandle);
            }
        } catch (ArchiveSecurityException ex) {
            throw ex;
        } catch (IOException ex) {
            throw violation(ViolationCode.MALFORMED_ARCHIVE,
                    "Malformed or unreadable tar.gz archive: " + ex.getClass().getSimpleName(), ex);
        }

        String archiveSha256 = ContentHasher.formatHex(archiveDigest.digest());
        String manifestSha256 = ContentHasher.computeManifestSha256(manifest);
        long compressedBytes = compressedCounter.getBytesRead();

        metrics.recordArchiveBytes(compressedBytes);
        metrics.recordExtractedBytes(totalUncompressed);

        return new ArchiveExtractionResult(
                archiveSha256,
                manifestSha256,
                compressedBytes,
                totalUncompressed,
                fileCount,
                indexableCount,
                skippedCount,
                List.copyOf(manifest)
        );
    }

    public static String validateAndNormalizePath(String rawPath, ContextProperties.SnapshotProperties limits) {
        if (rawPath == null || rawPath.isEmpty()) {
            return "";
        }
        if (rawPath.indexOf('\0') >= 0) {
            throw new ArchiveSecurityException(ViolationCode.NUL_BYTE_IN_PATH, "Archive path contains NUL byte");
        }
        for (int i = 0; i < rawPath.length(); i++) {
            char c = rawPath.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                throw new ArchiveSecurityException(ViolationCode.INVALID_PATH, "Archive path contains control character");
            }
        }
        if (rawPath.startsWith("\\\\") || rawPath.startsWith("//")) {
            throw new ArchiveSecurityException(ViolationCode.UNC_PATH, "UNC path rejected in archive");
        }
        if (rawPath.startsWith("/") || rawPath.startsWith("\\") || WINDOWS_DRIVE_PATTERN.matcher(rawPath).matches()) {
            throw new ArchiveSecurityException(ViolationCode.ABSOLUTE_OR_DRIVE_PATH, "Absolute or drive path rejected in archive");
        }

        String unified = rawPath.replace('\\', '/');
        while (unified.startsWith("./")) {
            unified = unified.substring(2);
        }
        while (unified.endsWith("/")) {
            unified = unified.substring(0, unified.length() - 1);
        }
        if (unified.isEmpty() || ".".equals(unified)) {
            return "";
        }

        String[] rawSegments = unified.split("/", -1);
        List<String> cleanSegments = new ArrayList<>(rawSegments.length);
        for (String seg : rawSegments) {
            if (seg.isEmpty()) {
                continue;
            }
            if ("..".equals(seg)) {
                throw new ArchiveSecurityException(ViolationCode.PATH_TRAVERSAL, "Path traversal '..' rejected in archive");
            }
            if (".".equals(seg)) {
                continue;
            }
            if (WINDOWS_DRIVE_PATTERN.matcher(seg).matches() || seg.indexOf(':') >= 0) {
                throw new ArchiveSecurityException(ViolationCode.ABSOLUTE_OR_DRIVE_PATH, "Drive/colon segment rejected in archive");
            }
            if (seg.length() > limits.getMaxFilenameLength()) {
                throw new ArchiveSecurityException(ViolationCode.FILENAME_TOO_LONG,
                        "Archive filename segment exceeds max length " + limits.getMaxFilenameLength());
            }
            cleanSegments.add(seg);
        }

        if (cleanSegments.isEmpty()) {
            return "";
        }

        // Strip GitHub's single top-level wrapper directory (e.g. owner-repo-<sha>/)
        if (limits.isStripSingleTopLevelDirectory()) {
            if (cleanSegments.size() == 1) {
                return "";
            }
            cleanSegments = cleanSegments.subList(1, cleanSegments.size());
        }

        if (cleanSegments.size() > limits.getMaxDirectoryDepth()) {
            throw new ArchiveSecurityException(ViolationCode.MAX_DEPTH_EXCEEDED,
                    "Archive directory depth exceeds max depth " + limits.getMaxDirectoryDepth());
        }

        String normalized = String.join("/", cleanSegments);
        if (normalized.length() > limits.getMaxPathLength()) {
            throw new ArchiveSecurityException(ViolationCode.PATH_TOO_LONG,
                    "Archive path exceeds max length " + limits.getMaxPathLength());
        }
        return normalized;
    }

    public static Path resolveContainedFileNoSymlinks(Path canonicalRoot, String normalizedRelativePath) {
        Path resolved = canonicalRoot.resolve(normalizedRelativePath).normalize();
        if (!resolved.startsWith(canonicalRoot) || resolved.equals(canonicalRoot)) {
            throw new ArchiveSecurityException(ViolationCode.PATH_TRAVERSAL,
                    "Resolved archive path escapes staging workspace");
        }
        verifyNoSymlinksInParentChain(canonicalRoot, resolved.getParent());
        if (Files.exists(resolved) && Files.isSymbolicLink(resolved)) {
            throw new ArchiveSecurityException(ViolationCode.SYMLINK_NOT_ALLOWED,
                    "Target file in staging workspace is a symbolic link");
        }
        return resolved;
    }

    private static void verifyNoSymlinksInParentChain(Path canonicalRoot, Path dir) {
        Path curr = dir;
        while (curr != null && !curr.equals(canonicalRoot)) {
            if (!curr.startsWith(canonicalRoot)) {
                throw new ArchiveSecurityException(ViolationCode.PATH_TRAVERSAL,
                        "Parent directory escaped staging root");
            }
            if (Files.exists(curr) && Files.isSymbolicLink(curr)) {
                throw new ArchiveSecurityException(ViolationCode.SYMLINK_NOT_ALLOWED,
                        "Encountered symbolic link in staging directory chain");
            }
            curr = curr.getParent();
        }
    }

    private void registerUniquePath(
            String normalizedPath,
            Set<String> seenExact,
            Map<String, String> seenLower,
            ContextProperties.SnapshotProperties limits
    ) {
        if (!seenExact.add(normalizedPath)) {
            if (limits.isRejectDuplicateEntries()) {
                throw violation(ViolationCode.DUPLICATE_ARCHIVE_ENTRY,
                        "Duplicate archive entry detected: " + normalizedPath);
            }
        }
        String lower = normalizedPath.toLowerCase(Locale.ROOT);
        String previous = seenLower.putIfAbsent(lower, normalizedPath);
        if (previous != null && !previous.equals(normalizedPath) && limits.isRejectCaseCollisions()) {
            throw violation(ViolationCode.CASE_COLLIDING_PATH,
                    "Case-colliding archive paths detected");
        }
    }

    private void enforceCompressionRatio(
            long totalUncompressed,
            long compressedSoFar,
            ContextProperties.SnapshotProperties limits
    ) {
        if (totalUncompressed < limits.getRatioCheckMinUncompressedBytes()) {
            return;
        }
        double ratio = (double) totalUncompressed / Math.max(1L, compressedSoFar);
        if (ratio > limits.getMaxCompressionRatio()) {
            throw violation(ViolationCode.COMPRESSION_RATIO_EXCEEDED,
                    "Archive decompression ratio exceeded limit of " + limits.getMaxCompressionRatio());
        }
    }

    private static boolean isEscapingSymlinkTarget(String linkTarget) {
        if (linkTarget == null || linkTarget.isBlank()) {
            return true;
        }
        return linkTarget.indexOf('\0') >= 0
                || linkTarget.startsWith("/")
                || linkTarget.startsWith("\\")
                || WINDOWS_DRIVE_PATTERN.matcher(linkTarget).matches()
                || linkTarget.contains("..");
    }

    private static boolean isHiddenPath(String normalizedPath) {
        for (String seg : normalizedPath.split("/")) {
            if (seg.startsWith(".") && seg.length() > 1) {
                return true;
            }
        }
        return false;
    }

    private static TarArchiveEntry nextEntrySafely(TarArchiveInputStream tais) throws IOException {
        try {
            return tais.getNextEntry();
        } catch (IllegalArgumentException ex) {
            throw new ArchiveSecurityException(ViolationCode.MALFORMED_ARCHIVE,
                    "Malformed tar entry header: " + ex.getMessage(), ex);
        }
    }

    private void checkDeadlineAndLease(Instant deadline, JobLeaseHandle leaseHandle) {
        if (leaseHandle != null) {
            leaseHandle.assertOwnership();
        }
        if (Instant.now().isAfter(deadline)) {
            throw violation(ViolationCode.EXTRACTION_TIMEOUT_EXCEEDED,
                    "Archive extraction exceeded max duration");
        }
    }

    private ArchiveSecurityException violation(ViolationCode code, String message) {
        return violation(code, message, null);
    }

    private ArchiveSecurityException violation(ViolationCode code, String message, Throwable cause) {
        metrics.recordExtractionFailure(code.name());
        if (code.isResourceLimitViolation()) {
            metrics.recordResourceLimitViolation(code.name());
        }
        return new ArchiveSecurityException(code, message, cause);
    }

    private final class BoundedCountingInputStream extends FilterInputStream {
        private final long maxBytes;
        private final Instant deadline;
        private final JobLeaseHandle leaseHandle;
        private long bytesRead = 0L;

        BoundedCountingInputStream(InputStream in, long maxBytes, Instant deadline, JobLeaseHandle leaseHandle) {
            super(in);
            this.maxBytes = maxBytes;
            this.deadline = deadline;
            this.leaseHandle = leaseHandle;
        }

        long getBytesRead() {
            return bytesRead;
        }

        @Override
        public int read() throws IOException {
            checkDeadlineAndLease(deadline, leaseHandle);
            int b = super.read();
            if (b >= 0) {
                increment(1);
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            checkDeadlineAndLease(deadline, leaseHandle);
            int n = super.read(b, off, len);
            if (n > 0) {
                increment(n);
            }
            return n;
        }

        private void increment(int delta) {
            if (delta > maxBytes - bytesRead) {
                throw violation(ViolationCode.MAX_COMPRESSED_SIZE_EXCEEDED,
                        "Archive compressed size exceeded limit of " + maxBytes + " bytes");
            }
            bytesRead += delta;
        }
    }
}
