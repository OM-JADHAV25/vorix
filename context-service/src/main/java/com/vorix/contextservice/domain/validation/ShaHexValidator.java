package com.vorix.contextservice.domain.validation;

import java.util.regex.Pattern;

public final class ShaHexValidator {

    public static final String ZERO_SHA1 = "0000000000000000000000000000000000000000";
    private static final Pattern SHA1_PATTERN = Pattern.compile("^[0-9a-f]{40}$");
    private static final Pattern SHA256_PATTERN = Pattern.compile("^[0-9a-f]{64}$");

    private ShaHexValidator() {
    }

    public static String requireSha1Hex40(String value, String fieldName) {
        if (value == null || !SHA1_PATTERN.matcher(value).matches()) {
            throw new IllegalArgumentException(fieldName + " must be a 40-character lowercase hex SHA-1");
        }
        return value;
    }

    public static String requireNonZeroSha1Hex40(String value, String fieldName) {
        requireSha1Hex40(value, fieldName);
        if (ZERO_SHA1.equals(value)) {
            throw new IllegalArgumentException(fieldName + " must not be the all-zero SHA-1");
        }
        return value;
    }

    public static String requireSha256Hex64(String value, String fieldName) {
        if (value == null || !SHA256_PATTERN.matcher(value).matches()) {
            throw new IllegalArgumentException(fieldName + " must be a 64-character lowercase hex SHA-256");
        }
        return value;
    }
}
