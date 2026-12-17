package com.vorix.gitservice.exception;

import lombok.Getter;
import org.springframework.http.HttpStatus;

@Getter
public class VorixProblemException extends RuntimeException {

    private final HttpStatus status;
    private final String errorCode;
    private final String title;
    private final Long retryAfterSeconds;

    public VorixProblemException(HttpStatus status, String errorCode, String title, String detail) {
        this(status, errorCode, title, detail, null);
    }

    public VorixProblemException(HttpStatus status, String errorCode, String title, String detail, Long retryAfterSeconds) {
        super(detail);
        this.status = status;
        this.errorCode = errorCode;
        this.title = title;
        this.retryAfterSeconds = retryAfterSeconds;
    }
}
