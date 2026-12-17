package com.vorix.gitservice.service.content;

import com.vorix.gitservice.exception.VorixProblemException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.GZIPInputStream;

/**
 * Pure-Java POSIX ustar/PAX tar.gz safety inspector & extractor (Q-E3 / Section 9.5):
 * - Prevents Tar-Slip path traversal (.., leading /, \, NUL bytes, Windows drive letters).
 * - Never extracts or follows symlinks/hardlinks (records them as skipped metadata).
 * - Enforces hard compressed cap, uncompressed total cap, per-file cap, entry count cap, and zip-bomb ratio cap.
 */
@Component
public class SafeTarArchiveValidator {

    public record ArchiveInspectionResult(
            int extractedFiles,
            int skippedSymlinks,
            int skippedBinaryOrLfs,
            long totalUncompressedBytes,
            List<String> extractedPaths
    ) {
    }

    public ArchiveInspectionResult extractSafely(
            InputStream gzipStream,
            Path targetDirectory,
            long maxCompressedBytes,
            long maxUncompressedBytes,
            long maxSingleFileBytes,
            int maxEntries,
            double maxCompressionRatio
    ) throws IOException {
        Path canonicalTarget = targetDirectory.toAbsolutePath().normalize();
        Files.createDirectories(canonicalTarget);

        CountingInputStream compressedCounter = new CountingInputStream(gzipStream, maxCompressedBytes);
        long totalUncompressed = 0L;
        int entryCount = 0;
        int extractedFiles = 0;
        int skippedSymlinks = 0;
        int skippedBinaryOrLfs = 0;
        List<String> extractedPaths = new ArrayList<>();

        try (GZIPInputStream gis = new GZIPInputStream(compressedCounter)) {
            byte[] header = new byte[512];
            while (true) {
                int read = readFully(gis, header, 512);
                if (read < 512 || isZeroBlock(header)) {
                    break;
                }

                entryCount++;
                if (entryCount > maxEntries) {
                    throw new VorixProblemException(HttpStatus.CONTENT_TOO_LARGE, "ARCHIVE_TOO_MANY_ENTRIES",
                            "Payload Too Large", "Archive exceeds maximum entry count of " + maxEntries);
                }

                String rawName = extractString(header, 0, 100);
                String prefix = extractString(header, 345, 155);
                String fullName = prefix.isEmpty() ? rawName : prefix + "/" + rawName;
                long size = parseOctal(header, 124, 12);
                byte typeFlag = header[156];

                if (size < 0 || size > maxSingleFileBytes) {
                    throw new VorixProblemException(HttpStatus.CONTENT_TOO_LARGE, "ARCHIVE_ENTRY_TOO_LARGE",
                            "Payload Too Large", "Archive entry exceeds max file size: " + fullName);
                }

                totalUncompressed += size;
                if (totalUncompressed > maxUncompressedBytes) {
                    throw new VorixProblemException(HttpStatus.CONTENT_TOO_LARGE, "ARCHIVE_UNCOMPRESSED_LIMIT_EXCEEDED",
                            "Payload Too Large", "Archive exceeds max uncompressed size limit.");
                }
                long compressedSoFar = Math.max(1L, compressedCounter.getBytesRead());
                if (totalUncompressed > 1024 * 1024 && ((double) totalUncompressed / compressedSoFar) > maxCompressionRatio) {
                    throw new VorixProblemException(HttpStatus.UNPROCESSABLE_CONTENT, "ARCHIVE_ZIP_BOMB_DETECTED",
                            "Unprocessable Entity", "Archive compression ratio exceeded safety limit.");
                }

                // Skip PAX extended header blocks ('x', 'g')
                if (typeFlag == 'x' || typeFlag == 'g') {
                    skipPadded(gis, size);
                    continue;
                }

                String sanitizedRelative = validateAndNormalizeRelativePath(fullName);

                // Symlink ('2') or hardlink ('1'): NEVER extract or follow!
                if (typeFlag == '2' || typeFlag == '1') {
                    skippedSymlinks++;
                    skipPadded(gis, size);
                    continue;
                }

                // Directory ('5')
                if (typeFlag == '5' || sanitizedRelative.isEmpty()) {
                    skipPadded(gis, size);
                    continue;
                }

                // Regular file ('0' or 0)
                if (typeFlag == '0' || typeFlag == 0) {
                    Path resolved = canonicalTarget.resolve(sanitizedRelative).normalize();
                    if (!resolved.startsWith(canonicalTarget)) {
                        throw new VorixProblemException(HttpStatus.UNPROCESSABLE_CONTENT, "ARCHIVE_PATH_TRAVERSAL",
                                "Unprocessable Entity", "Rejected unsafe Tar-Slip archive entry: " + fullName);
                    }
                    byte[] content = new byte[(int) size];
                    readFully(gis, content, (int) size);
                    skipPaddingRemainder(gis, size);

                    if (ContentSafetyClassifier.isBinary(content) || ContentSafetyClassifier.isGitLfsPointer(content)) {
                        skippedBinaryOrLfs++;
                        continue;
                    }

                    Files.createDirectories(resolved.getParent());
                    Files.write(resolved, content);
                    extractedFiles++;
                    extractedPaths.add(sanitizedRelative);
                } else {
                    skipPadded(gis, size);
                }
            }
        }

        return new ArchiveInspectionResult(extractedFiles, skippedSymlinks, skippedBinaryOrLfs, totalUncompressed, extractedPaths);
    }

    public static String validateAndNormalizeRelativePath(String rawPath) {
        if (rawPath == null || rawPath.isEmpty()) {
            return "";
        }
        if (rawPath.indexOf('\0') >= 0) {
            throw new VorixProblemException(HttpStatus.UNPROCESSABLE_CONTENT, "ARCHIVE_PATH_TRAVERSAL",
                    "Unprocessable Entity", "Archive path contains NUL byte.");
        }
        String unified = rawPath.replace('\\', '/');
        if (unified.startsWith("/") || unified.matches("^[A-Za-z]:.*")) {
            throw new VorixProblemException(HttpStatus.UNPROCESSABLE_CONTENT, "ARCHIVE_PATH_TRAVERSAL",
                    "Unprocessable Entity", "Archive entry uses absolute or drive-letter path: " + rawPath);
        }
        String[] parts = unified.split("/");
        for (String part : parts) {
            if ("..".equals(part)) {
                throw new VorixProblemException(HttpStatus.UNPROCESSABLE_CONTENT, "ARCHIVE_PATH_TRAVERSAL",
                        "Unprocessable Entity", "Rejected Tar-Slip path traversal entry: " + rawPath);
            }
        }
        // Strip GitHub's top-level <owner>-<repo>-<sha>/ directory prefix when present
        int firstSlash = unified.indexOf('/');
        String stripped = firstSlash >= 0 ? unified.substring(firstSlash + 1) : unified;
        while (stripped.startsWith("./")) {
            stripped = stripped.substring(2);
        }
        if (stripped.length() > 512) {
            throw new VorixProblemException(HttpStatus.UNPROCESSABLE_CONTENT, "ARCHIVE_PATH_TOO_LONG",
                    "Unprocessable Entity", "Archive entry path exceeds 512 characters.");
        }
        return stripped;
    }

    private static int readFully(InputStream in, byte[] buf, int len) throws IOException {
        int total = 0;
        while (total < len) {
            int n = in.read(buf, total, len - total);
            if (n < 0) {
                return total;
            }
            total += n;
        }
        return total;
    }

    private static void skipPadded(InputStream in, long size) throws IOException {
        long padded = ((size + 511) / 512) * 512;
        skipExact(in, padded);
    }

    private static void skipPaddingRemainder(InputStream in, long size) throws IOException {
        long rem = size % 512;
        if (rem > 0) {
            skipExact(in, 512 - rem);
        }
    }

    private static void skipExact(InputStream in, long bytes) throws IOException {
        long remaining = bytes;
        while (remaining > 0) {
            long skipped = in.skip(remaining);
            if (skipped <= 0) {
                if (in.read() < 0) {
                    break;
                }
                remaining--;
            } else {
                remaining -= skipped;
            }
        }
    }

    private static boolean isZeroBlock(byte[] block) {
        for (byte b : block) {
            if (b != 0) {
                return false;
            }
        }
        return true;
    }

    private static String extractString(byte[] buf, int offset, int length) {
        int end = offset;
        int limit = offset + length;
        while (end < limit && buf[end] != 0) {
            end++;
        }
        return new String(buf, offset, end - offset, StandardCharsets.UTF_8).trim();
    }

    private static long parseOctal(byte[] buf, int offset, int length) {
        String s = extractString(buf, offset, length);
        if (s.isEmpty()) {
            return 0L;
        }
        return Long.parseLong(s, 8);
    }

    private static final class CountingInputStream extends FilterInputStream {
        private final long maxBytes;
        private long bytesRead = 0L;

        CountingInputStream(InputStream in, long maxBytes) {
            super(in);
            this.maxBytes = maxBytes;
        }

        long getBytesRead() {
            return bytesRead;
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b >= 0) {
                increment(1);
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = super.read(b, off, len);
            if (n > 0) {
                increment(n);
            }
            return n;
        }

        private void increment(int delta) {
            bytesRead += delta;
            if (bytesRead > maxBytes) {
                throw new VorixProblemException(HttpStatus.CONTENT_TOO_LARGE, "ARCHIVE_SIZE_LIMIT_EXCEEDED",
                        "Payload Too Large", "Archive exceeds maximum allowed compressed size of " + maxBytes + " bytes.");
            }
        }
    }
}
