package com.vorix.gitservice.exception;

import com.vorix.gitservice.exception.github.GitHubRateLimitExceededException;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.net.URI;
import java.time.Instant;
import java.util.stream.Collectors;

@Slf4j
@RestControllerAdvice
public class ProblemDetailsExceptionHandler {

    @ExceptionHandler(VorixProblemException.class)
    public ResponseEntity<ProblemDetail> handleVorixProblem(VorixProblemException ex, HttpServletRequest req) {
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(ex.getStatus())
                .contentType(MediaType.APPLICATION_PROBLEM_JSON);
        if (ex.getRetryAfterSeconds() != null && ex.getRetryAfterSeconds() > 0) {
            builder = builder.header(HttpHeaders.RETRY_AFTER, String.valueOf(ex.getRetryAfterSeconds()));
        }
        return builder.body(buildProblem(ex.getStatus(), ex.getErrorCode(), ex.getTitle(), ex.getMessage(), req));
    }

    @ExceptionHandler(AuthorizationDependencyUnavailableException.class)
    public ResponseEntity<ProblemDetail> handleAuthDependencyUnavailable(AuthorizationDependencyUnavailableException ex, HttpServletRequest req) {
        log.error("Fail-closed 503 due to authorization dependency outage: {}", ex.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(buildProblem(HttpStatus.SERVICE_UNAVAILABLE, "AUTHORIZATION_DEPENDENCY_UNAVAILABLE",
                        "Service Unavailable", "Authorization authority is currently unavailable; request rejected fail-closed.", req));
    }

    @ExceptionHandler(GitHubRateLimitExceededException.class)
    public ResponseEntity<ProblemDetail> handleRateLimit(GitHubRateLimitExceededException ex, HttpServletRequest req) {
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .header(HttpHeaders.RETRY_AFTER, "60")
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(buildProblem(HttpStatus.TOO_MANY_REQUESTS, "GITHUB_RATE_LIMIT_EXCEEDED",
                        "Too Many Requests", ex.getMessage(), req));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ProblemDetail> handleBadRequest(IllegalArgumentException ex, HttpServletRequest req) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(buildProblem(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR", "Bad Request", ex.getMessage(), req));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ProblemDetail> handleValidation(MethodArgumentNotValidException ex, HttpServletRequest req) {
        String msg = ex.getBindingResult().getFieldErrors().stream()
                .map(fe -> fe.getField() + ": " + fe.getDefaultMessage())
                .collect(Collectors.joining("; "));
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(buildProblem(HttpStatus.BAD_REQUEST, "VALIDATION_ERROR", "Validation Failed", msg, req));
    }

    @ExceptionHandler(AccessDeniedException.class)
    public ResponseEntity<ProblemDetail> handleAccessDenied(AccessDeniedException ex, HttpServletRequest req) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(buildProblem(HttpStatus.FORBIDDEN, "FORBIDDEN", "Forbidden", ex.getMessage(), req));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ProblemDetail> handleUnexpected(Exception ex, HttpServletRequest req) {
        log.error("Unhandled git-service exception on {} (correlationId={})", req.getRequestURI(), MDC.get("correlationId"), ex);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(buildProblem(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR",
                        "Internal Server Error", "An unexpected internal error occurred.", req));
    }

    private static ProblemDetail buildProblem(HttpStatus status, String errorCode, String title, String detail, HttpServletRequest req) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, detail);
        pd.setType(URI.create("https://vorix.dev/problems/" + errorCode.toLowerCase().replace('_', '-')));
        pd.setTitle(title);
        pd.setInstance(URI.create(req.getRequestURI()));
        pd.setProperty("errorCode", errorCode);
        pd.setProperty("correlationId", MDC.get("correlationId"));
        pd.setProperty("timestamp", Instant.now().toString());
        return pd;
    }
}
