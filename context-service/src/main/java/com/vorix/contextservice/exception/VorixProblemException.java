package com.vorix.contextservice.exception;

import lombok.Getter;
import org.springframework.http.HttpStatus;

/**
 * Typed RFC 9457 problem exception carrying safe, sanitized client-facing error metadata.
 */
@Getter
public class VorixProblemException extends RuntimeException {

    private final HttpStatus status;
    private final String errorCode;
    private final String title;
    private final Long retryAfterSeconds;

    public VorixProblemException(HttpStatus status, String errorCode, String title, String safeDetail) {
        this(status, errorCode, title, safeDetail, null, null);
    }

    public VorixProblemException(
            HttpStatus status,
            String errorCode,
            String title,
            String safeDetail,
            Long retryAfterSeconds
    ) {
        this(status, errorCode, title, safeDetail, retryAfterSeconds, null);
    }

    public VorixProblemException(
            HttpStatus status,
            String errorCode,
            String title,
            String safeDetail,
            Long retryAfterSeconds,
            Throwable cause
    ) {
        super(safeDetail, cause);
        this.status = status;
        this.errorCode = errorCode;
        this.title = title;
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public static VorixProblemException invalidRequest(String detail) {
        return new VorixProblemException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "Bad Request", detail);
    }

    public static VorixProblemException invalidToken(String detail) {
        return new VorixProblemException(HttpStatus.UNAUTHORIZED, "INVALID_TOKEN", "Unauthorized", detail);
    }

    public static VorixProblemException tokenExpired() {
        return new VorixProblemException(
                HttpStatus.UNAUTHORIZED, "TOKEN_EXPIRED", "Unauthorized", "Authentication token has expired."
        );
    }

    public static VorixProblemException signingKeyRevoked() {
        return new VorixProblemException(
                HttpStatus.UNAUTHORIZED, "SIGNING_KEY_REVOKED", "Unauthorized",
                "Authentication token signing key has been revoked."
        );
    }

    public static VorixProblemException insufficientScope(String detail) {
        return new VorixProblemException(HttpStatus.FORBIDDEN, "INSUFFICIENT_SCOPE", "Forbidden", detail);
    }

    public static VorixProblemException invalidCaller(String detail) {
        return new VorixProblemException(HttpStatus.FORBIDDEN, "INVALID_CALLER", "Forbidden", detail);
    }

    public static VorixProblemException projectAccessDenied(String detail) {
        return new VorixProblemException(HttpStatus.FORBIDDEN, "PROJECT_ACCESS_DENIED", "Forbidden", detail);
    }

    public static VorixProblemException internalEndpointForbidden() {
        return new VorixProblemException(
                HttpStatus.FORBIDDEN, "INTERNAL_ENDPOINT_FORBIDDEN", "Forbidden",
                "Access to internal endpoints is forbidden for this token type."
        );
    }

    public static VorixProblemException projectOrRepositoryNotFound() {
        return new VorixProblemException(
                HttpStatus.NOT_FOUND, "PROJECT_OR_REPOSITORY_NOT_FOUND", "Not Found",
                "Requested project or repository was not found."
        );
    }

    public static VorixProblemException revocationBootstrapUnavailable() {
        return new VorixProblemException(
                HttpStatus.SERVICE_UNAVAILABLE, "REVOCATION_BOOTSTRAP_UNAVAILABLE", "Service Unavailable",
                "Security revocation state is not initialized; failing closed."
        );
    }
}
