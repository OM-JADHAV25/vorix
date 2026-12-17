package com.vorix.authservice.controller;

import com.vorix.authservice.exception.AuthenticationException;
import com.vorix.authservice.security.jwt.exception.InvalidJwtTokenException;
import com.vorix.authservice.service.impl.ServiceTokenExchangeService;
import com.vorix.authservice.service.impl.ServiceTokenExchangeService.TokenResponse;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;

@RestController
@RequestMapping("/internal/v1/auth")
@RequiredArgsConstructor
public class InternalAuthController {

    public record ServiceTokenRequest(
            String grantType,
            String clientId,
            String clientSecret,
            String audience,
            String scope
    ) {
    }

    public record TokenExchangeRequest(
            String grantType,
            String clientId,
            String clientSecret,
            String subjectToken,
            String subjectTokenType,
            String audience,
            String scope
    ) {
    }

    private final ServiceTokenExchangeService tokenExchangeService;

    @PostMapping(value = "/service-token", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<TokenResponse> issueServiceToken(
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authHeader,
            @RequestBody ServiceTokenRequest request
    ) {
        String[] creds = resolveClientCredentials(authHeader, request.clientId(), request.clientSecret());
        TokenResponse response = tokenExchangeService.issueServiceToken(
                creds[0],
                creds[1],
                request.grantType(),
                request.audience(),
                request.scope()
        );
        return ResponseEntity.ok(response);
    }

    @PostMapping(value = "/token-exchange", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<TokenResponse> exchangeToken(
            @RequestHeader(value = HttpHeaders.AUTHORIZATION, required = false) String authHeader,
            @RequestBody TokenExchangeRequest request
    ) {
        String[] creds = resolveClientCredentials(authHeader, request.clientId(), request.clientSecret());
        TokenResponse response = tokenExchangeService.exchangeUserToken(
                creds[0],
                creds[1],
                request.grantType(),
                request.subjectToken(),
                request.subjectTokenType(),
                request.audience(),
                request.scope()
        );
        return ResponseEntity.ok(response);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ProblemDetail> handleBadRequest(IllegalArgumentException ex, HttpServletRequest req) {
        return problem(HttpStatus.BAD_REQUEST, "INVALID_TOKEN_REQUEST", "Invalid Token Request", ex.getMessage(), req);
    }

    @ExceptionHandler({AuthenticationException.class, InvalidJwtTokenException.class})
    public ResponseEntity<ProblemDetail> handleUnauthorized(RuntimeException ex, HttpServletRequest req) {
        return problem(HttpStatus.UNAUTHORIZED, "AUTHENTICATION_FAILED", "Authentication Failed", ex.getMessage(), req);
    }

    @ExceptionHandler(SecurityException.class)
    public ResponseEntity<ProblemDetail> handleForbidden(SecurityException ex, HttpServletRequest req) {
        return problem(HttpStatus.FORBIDDEN, "TOKEN_POLICY_DENIED", "Token Policy Denied", ex.getMessage(), req);
    }

    private static ResponseEntity<ProblemDetail> problem(
            HttpStatus status,
            String errorCode,
            String title,
            String detail,
            HttpServletRequest req
    ) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, detail);
        pd.setType(URI.create("https://vorix.dev/problems/" + errorCode.toLowerCase().replace('_', '-')));
        pd.setTitle(title);
        pd.setInstance(URI.create(req.getRequestURI()));
        pd.setProperty("errorCode", errorCode);
        pd.setProperty("correlationId", MDC.get("correlationId"));
        pd.setProperty("timestamp", Instant.now().toString());
        return ResponseEntity.status(status)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(pd);
    }

    private static String[] resolveClientCredentials(String authHeader, String bodyClientId, String bodyClientSecret) {
        if (authHeader != null && authHeader.startsWith("Basic ")) {
            try {
                String decoded = new String(
                        Base64.getDecoder().decode(authHeader.substring(6).trim()),
                        StandardCharsets.UTF_8
                );
                int sep = decoded.indexOf(':');
                if (sep > 0) {
                    return new String[] { decoded.substring(0, sep), decoded.substring(sep + 1) };
                }
            } catch (IllegalArgumentException ex) {
                throw new AuthenticationException("Malformed Basic Authorization header");
            }
        }
        return new String[] { bodyClientId, bodyClientSecret };
    }
}
