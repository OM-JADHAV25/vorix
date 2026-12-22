package com.vorix.contextservice.exception;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Shared RFC 9457 (application/problem+json) serializer for both servlet security filters
 * and Spring MVC exception handlers.
 */
@Component
@RequiredArgsConstructor
public class ProblemDetailsWriter {

    private final ObjectMapper objectMapper;

    public ProblemDetail buildProblem(
            HttpStatus status,
            String errorCode,
            String title,
            String detail,
            HttpServletRequest request,
            Long retryAfterSeconds
    ) {
        String safeDetail = (detail != null && !detail.isBlank()) ? detail : status.getReasonPhrase();
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, safeDetail);
        problem.setType(URI.create("https://vorix.dev/problems/" + errorCode.toLowerCase().replace('_', '-')));
        problem.setTitle(title != null && !title.isBlank() ? title : status.getReasonPhrase());
        if (request != null && request.getRequestURI() != null) {
            problem.setInstance(URI.create(request.getRequestURI()));
        }
        problem.setProperty("errorCode", errorCode);
        String correlationId = MDC.get("correlationId");
        if (correlationId != null && !correlationId.isBlank()) {
            problem.setProperty("correlationId", correlationId);
        }
        if (retryAfterSeconds != null && retryAfterSeconds >= 0L) {
            problem.setProperty("retryAfterSeconds", retryAfterSeconds);
        }
        problem.setProperty("timestamp", Instant.now().toString());
        return problem;
    }

    public void writeProblem(
            HttpServletResponse response,
            HttpServletRequest request,
            HttpStatus status,
            String errorCode,
            String title,
            String detail,
            Long retryAfterSeconds
    ) throws IOException {
        response.setStatus(status.value());
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        String correlationId = MDC.get("correlationId");
        if (correlationId != null && !correlationId.isBlank()) {
            response.setHeader("X-Correlation-Id", correlationId);
        }
        if (retryAfterSeconds != null && retryAfterSeconds > 0L) {
            response.setHeader(HttpHeaders.RETRY_AFTER, String.valueOf(retryAfterSeconds));
        }

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("type", "https://vorix.dev/problems/" + errorCode.toLowerCase().replace('_', '-'));
        body.put("title", title != null && !title.isBlank() ? title : status.getReasonPhrase());
        body.put("status", status.value());
        body.put("detail", (detail != null && !detail.isBlank()) ? detail : status.getReasonPhrase());
        body.put("instance", request != null ? request.getRequestURI() : "");
        body.put("errorCode", errorCode);
        body.put("correlationId", correlationId);
        if (retryAfterSeconds != null && retryAfterSeconds >= 0L) {
            body.put("retryAfterSeconds", retryAfterSeconds);
        }
        body.put("timestamp", Instant.now().toString());

        response.getWriter().write(objectMapper.writeValueAsString(body));
    }

    public void writeProblem(
            HttpServletResponse response,
            HttpServletRequest request,
            VorixProblemException ex
    ) throws IOException {
        writeProblem(response, request, ex.getStatus(), ex.getErrorCode(), ex.getTitle(), ex.getMessage(), ex.getRetryAfterSeconds());
    }
}
