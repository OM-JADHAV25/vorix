package com.vorix.contextservice.exception;

/**
 * Thrown whenever an authoritative upstream security dependency (auth-service, project-service,
 * git-service, or JWKS) cannot be verified synchronously. Always maps to fail-closed HTTP 503
 * AUTHORIZATION_DEPENDENCY_UNAVAILABLE without leaking upstream credentials, tokens, or URLs.
 */
public class AuthorizationDependencyUnavailableException extends RuntimeException {

    public AuthorizationDependencyUnavailableException(String message) {
        super(message);
    }

    public AuthorizationDependencyUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
