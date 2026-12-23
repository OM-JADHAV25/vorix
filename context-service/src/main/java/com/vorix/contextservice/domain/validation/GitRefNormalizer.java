package com.vorix.contextservice.domain.validation;

import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Canonicalizes Git ref names and validates event commit SHAs while preserving V2 CHECK constraints
 * and C0 Correction #1 / GAP-02 branch-deletion handling.
 */
public final class GitRefNormalizer {

    public static final String ZERO_SHA_40 = "0000000000000000000000000000000000000000";
    private static final Pattern EVENT_SHA_HEX = Pattern.compile("\\A[0-9a-fA-F]{7,40}\\z");
    private static final Pattern FULL_SHA_40 = Pattern.compile("\\A[0-9a-fA-F]{40}\\z");

    private GitRefNormalizer() {
    }

    public static String canonicalBranchRef(String rawRef) {
        if (rawRef == null || rawRef.isBlank()) {
            throw new IllegalArgumentException("Git ref must not be blank");
        }
        String trimmed = rawRef.trim();
        if (trimmed.length() > 255 || trimmed.contains("..") || trimmed.contains("\r") || trimmed.contains("\n") || trimmed.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Invalid Git ref format");
        }
        if (trimmed.startsWith("refs/")) {
            return trimmed;
        }
        String prefixed = "refs/heads/" + trimmed;
        if (prefixed.length() > 255) {
            throw new IllegalArgumentException("Canonical Git ref exceeds 255 characters");
        }
        return prefixed;
    }

    public static String canonicalPullRequestRef(long pullRequestNumber) {
        if (pullRequestNumber < 1L) {
            throw new IllegalArgumentException("pullRequestNumber must be >= 1");
        }
        return "refs/pull/" + pullRequestNumber + "/head";
    }

    public static boolean isZeroSha(String sha) {
        return sha != null && ZERO_SHA_40.equalsIgnoreCase(sha.trim());
    }

    public static String validateEventHeadSha(String sha) {
        if (sha == null || !EVENT_SHA_HEX.matcher(sha.trim()).matches()) {
            throw new IllegalArgumentException("headSha must be 7..40 hexadecimal characters");
        }
        return sha.trim().toLowerCase(Locale.ROOT);
    }

    public static String normalizePersistedSha40OrNull(String sha) {
        if (sha == null || sha.isBlank()) {
            return null;
        }
        String trimmed = sha.trim().toLowerCase(Locale.ROOT);
        if (ZERO_SHA_40.equals(trimmed)) {
            return null;
        }
        if (FULL_SHA_40.matcher(trimmed).matches()) {
            return trimmed;
        }
        return null;
    }
}
