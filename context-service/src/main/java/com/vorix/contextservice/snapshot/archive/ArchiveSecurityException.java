package com.vorix.contextservice.snapshot.archive;

import lombok.Getter;

/**
 * Typed security or resource-limit violation thrown during untrusted archive validation/extraction (C4).
 */
@Getter
public class ArchiveSecurityException extends RuntimeException {

    public enum ViolationCode {
        PATH_TRAVERSAL(false),
        ABSOLUTE_OR_DRIVE_PATH(false),
        UNC_PATH(false),
        NUL_BYTE_IN_PATH(false),
        INVALID_PATH(false),
        PATH_TOO_LONG(false),
        FILENAME_TOO_LONG(false),
        MAX_DEPTH_EXCEEDED(true),
        SYMLINK_NOT_ALLOWED(false),
        HARD_LINK_NOT_ALLOWED(false),
        SPECIAL_FILE_NOT_ALLOWED(false),
        DUPLICATE_ARCHIVE_ENTRY(false),
        CASE_COLLIDING_PATH(false),
        MAX_COMPRESSED_SIZE_EXCEEDED(true),
        MAX_UNCOMPRESSED_SIZE_EXCEEDED(true),
        MAX_FILE_SIZE_EXCEEDED(true),
        MAX_FILE_COUNT_EXCEEDED(true),
        COMPRESSION_RATIO_EXCEEDED(true),
        EXTRACTION_TIMEOUT_EXCEEDED(true),
        MALFORMED_ARCHIVE(false);

        private final boolean resourceLimitViolation;

        ViolationCode(boolean resourceLimitViolation) {
            this.resourceLimitViolation = resourceLimitViolation;
        }

        public boolean isResourceLimitViolation() {
            return resourceLimitViolation;
        }
    }

    private final ViolationCode violationCode;

    public ArchiveSecurityException(ViolationCode violationCode, String message) {
        super(message);
        this.violationCode = violationCode;
    }

    public ArchiveSecurityException(ViolationCode violationCode, String message, Throwable cause) {
        super(message, cause);
        this.violationCode = violationCode;
    }
}
