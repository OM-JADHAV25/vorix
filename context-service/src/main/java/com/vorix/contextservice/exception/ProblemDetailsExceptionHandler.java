package com.vorix.contextservice.exception;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.ConstraintViolationException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.stream.Collectors;

/**
 * Global RFC 9457 (application/problem+json) exception handler conforming to
 * contracts/common/rfc9457-problem-details.schema.json.
 */
@Slf4j
@RestControllerAdvice
@RequiredArgsConstructor
public class ProblemDetailsExceptionHandler {

    private final ProblemDetailsWriter writer;

    @ExceptionHandler(VorixProblemException.class)
    public ResponseEntity<ProblemDetail> handleVorixProblem(VorixProblemException ex, HttpServletRequest request) {
        ResponseEntity.BodyBuilder builder = ResponseEntity.status(ex.getStatus())
                .contentType(MediaType.APPLICATION_PROBLEM_JSON);
        if (ex.getRetryAfterSeconds() != null && ex.getRetryAfterSeconds() > 0L) {
            builder = builder.header(HttpHeaders.RETRY_AFTER, String.valueOf(ex.getRetryAfterSeconds()));
        }
        return builder.body(writer.buildProblem(
                ex.getStatus(), ex.getErrorCode(), ex.getTitle(), ex.getMessage(), request, ex.getRetryAfterSeconds()
        ));
    }

    @ExceptionHandler(AuthorizationDependencyUnavailableException.class)
    public ResponseEntity<ProblemDetail> handleAuthorizationDependencyUnavailable(
            AuthorizationDependencyUnavailableException ex,
            HttpServletRequest request
    ) {
        log.error("Fail-closed 503 due to authorization dependency outage (correlationId={}): {}",
                MDC.get("correlationId"), ex.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(writer.buildProblem(
                        HttpStatus.SERVICE_UNAVAILABLE,
                        "AUTHORIZATION_DEPENDENCY_UNAVAILABLE",
                        "Service Unavailable",
                        "Authorization authority is currently unavailable; failing closed.",
                        request,
                        null
                ));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ProblemDetail> handleMethodArgumentNotValid(
            MethodArgumentNotValidException ex,
            HttpServletRequest request
    ) {
        String detail = ex.getBindingResult().getFieldErrors().stream()
                .map(fe -> fe.getField() + ": " + fe.getDefaultMessage())
                .collect(Collectors.joining("; "));
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(writer.buildProblem(
                        HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "Bad Request",
                        detail.isBlank() ? "Request validation failed." : detail, request, null
                ));
    }

    @ExceptionHandler({IllegalArgumentException.class, ConstraintViolationException.class, HttpMessageNotReadableException.class})
    public ResponseEntity<ProblemDetail> handleInvalidRequest(Exception ex, HttpServletRequest request) {
        String safeDetail = ex instanceof HttpMessageNotReadableException
                ? "Malformed request payload."
                : (ex.getMessage() != null && !ex.getMessage().isBlank() ? ex.getMessage() : "Invalid request.");
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(writer.buildProblem(
                        HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "Bad Request", safeDetail, request, null
                ));
    }

    @ExceptionHandler(AccessDeniedException.class)
    public ResponseEntity<ProblemDetail> handleAccessDenied(AccessDeniedException ex, HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(writer.buildProblem(
                        HttpStatus.FORBIDDEN, "PROJECT_ACCESS_DENIED", "Forbidden",
                        "Access denied.", request, null
                ));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ProblemDetail> handleUnexpected(Exception ex, HttpServletRequest request) {
        log.error("Unhandled context-service exception on {} (correlationId={})",
                request != null ? request.getRequestURI() : "unknown", MDC.get("correlationId"), ex);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(writer.buildProblem(
                        HttpStatus.INTERNAL_SERVER_ERROR,
                        "INTERNAL_ERROR",
                        "Internal Server Error",
                        "An unexpected internal error occurred.",
                        request,
                        null
                ));
    }
}
