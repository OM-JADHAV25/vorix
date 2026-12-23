package com.vorix.contextservice.client;

import lombok.Getter;

/**
 * Typed upstream failure classification for Context Service -> Git Service internal content calls (C4).
 */
@Getter
public class GitUpstreamException extends RuntimeException {

    public enum ErrorCategory {
        AUTH_FAILURE(false),
        NOT_FOUND_OR_REF_MISSING(false),
        REPOSITORY_UNLINKED_OR_INACTIVE(false),
        INSTALLATION_SUSPENDED(true),
        ARCHIVE_LIMIT_EXCEEDED(false),
        RATE_LIMITED(true),
        MALFORMED_RESPONSE(true),
        TRANSIENT_UPSTREAM_ERROR(true);

        private final boolean retryable;

        ErrorCategory(boolean retryable) {
            this.retryable = retryable;
        }

        public boolean isRetryable() {
            return retryable;
        }
    }

    private final ErrorCategory category;
    private final int httpStatus;
    private final String errorCode;
    private final Integer retryAfterSeconds;

    public GitUpstreamException(
            ErrorCategory category,
            int httpStatus,
            String errorCode,
            String message,
            Integer retryAfterSeconds,
            Throwable cause
    ) {
        super(message, cause);
        this.category = category;
        this.httpStatus = httpStatus;
        this.errorCode = errorCode;
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public boolean isRetryable() {
        return category.isRetryable();
    }
}
