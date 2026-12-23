package com.vorix.contextservice.snapshot.hash;

import com.vorix.contextservice.snapshot.model.SnapshotFileManifestEntry;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;

/**
 * Deterministic content and manifest hasher (C4):
 * - SHA-256 hex for raw file bytes and archive integrity.
 * - Git blob SHA-1 ("blob <len>\0<bytes>") matching `git hash-object` byte-for-byte.
 * - Canonical manifest SHA-256 over sorted manifest entries.
 */
public final class ContentHasher {

    private static final HexFormat HEX = HexFormat.of();

    private ContentHasher() {
    }

    public static String sha256Hex(byte[] bytes) {
        MessageDigest digest = newDigest("SHA-256");
        if (bytes != null && bytes.length > 0) {
            digest.update(bytes);
        }
        return HEX.formatHex(digest.digest());
    }

    public static String gitBlobSha1Hex(byte[] bytes) {
        int len = bytes != null ? bytes.length : 0;
        MessageDigest digest = newDigest("SHA-1");
        digest.update(("blob " + len + "\0").getBytes(StandardCharsets.US_ASCII));
        if (len > 0) {
            digest.update(bytes);
        }
        return HEX.formatHex(digest.digest());
    }

    public static String computeManifestSha256(List<SnapshotFileManifestEntry> entries) {
        MessageDigest digest = newDigest("SHA-256");
        List<SnapshotFileManifestEntry> sorted = entries.stream()
                .sorted(Comparator.comparing(SnapshotFileManifestEntry::relativePath))
                .toList();
        for (SnapshotFileManifestEntry e : sorted) {
            String line = e.relativePath() + "|"
                    + e.fileSizeBytes() + "|"
                    + nullSafe(e.rawFileSha256()) + "|"
                    + nullSafe(e.gitBlobSha()) + "|"
                    + e.fileTier().name() + "|"
                    + e.detectedLanguage() + "|"
                    + nullSafe(e.skipReason()) + "|"
                    + e.regularFile() + "|"
                    + e.gitLfsPointer() + "|"
                    + e.gitSubmodule() + "|"
                    + e.stagedOnDisk() + "\n";
            digest.update(line.getBytes(StandardCharsets.UTF_8));
        }
        return HEX.formatHex(digest.digest());
    }

    public static MessageDigest newSha256Digest() {
        return newDigest("SHA-256");
    }

    public static MessageDigest newSha1Digest() {
        return newDigest("SHA-1");
    }

    public static String formatHex(byte[] hash) {
        return HEX.formatHex(hash);
    }

    private static MessageDigest newDigest(String algorithm) {
        try {
            return MessageDigest.getInstance(algorithm);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("Required JCA digest unavailable: " + algorithm, ex);
        }
    }

    private static String nullSafe(String v) {
        return v == null ? "" : v;
    }
}
