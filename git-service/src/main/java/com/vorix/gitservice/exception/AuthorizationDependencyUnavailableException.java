package com.vorix.gitservice.exception;

public class AuthorizationDependencyUnavailableException extends RuntimeException {

    public AuthorizationDependencyUnavailableException(String message) {
        super(message);
    }

    public AuthorizationDependencyUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
