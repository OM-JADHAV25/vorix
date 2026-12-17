package com.vorix.gatewayservice.filter;

import tools.jackson.databind.ObjectMapper;
import com.vorix.gatewayservice.constants.HeaderConstants;
import com.vorix.gatewayservice.security.jwt.JwtService;
import com.vorix.gatewayservice.security.jwt.JwtTokenType;
import com.vorix.gatewayservice.util.PublicEndpointValidator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import java.util.regex.Pattern;

@Slf4j
@Component
@RequiredArgsConstructor
public class JwtAuthenticationFilter implements GlobalFilter, Ordered {

    private static final Pattern SAFE_CORRELATION_ID = Pattern.compile("^[A-Za-z0-9._-]{1,128}$");
    private static final List<String> SPOOFABLE_PREFIXES = List.of(
            "x-user-",
            "x-service-",
            "x-delegated-",
            "x-on-behalf-of-"
    );

    private final PublicEndpointValidator publicEndpointValidator;
    private final JwtService jwtService;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String path = exchange.getRequest().getURI().getPath();
        String correlationId = resolveOrGenerateCorrelationId(exchange.getRequest().getHeaders());
        exchange.getResponse().getHeaders().set(HeaderConstants.CORRELATION_ID, correlationId);

        // 1. Unconditionally block every external request to /internal/**
        if (publicEndpointValidator.isInternalPath(path)) {
            log.warn("Blocked external access to internal path {} (correlationId={})", path, correlationId);
            return writeProblem(exchange, HttpStatus.FORBIDDEN, "INTERNAL_ENDPOINT_FORBIDDEN",
                    "Forbidden", "Internal endpoints are not accessible through the public gateway.", path, correlationId);
        }

        // 2. Strip all spoofable client-provided identity headers on EVERY route (public and protected)
        ServerHttpRequest sanitizedRequest = exchange.getRequest().mutate()
                .headers(headers -> {
                    List<String> toRemove = headers.headerNames().stream()
                            .filter(JwtAuthenticationFilter::isSpoofableHeader)
                            .toList();
                    toRemove.forEach(name -> headers.remove(name));
                    headers.set(HeaderConstants.CORRELATION_ID, correlationId);
                })
                .build();

        ServerWebExchange sanitizedExchange = exchange.mutate().request(sanitizedRequest).build();

        if (publicEndpointValidator.isPublic(path)) {
            return chain.filter(sanitizedExchange);
        }

        // 3. Validate Bearer RS256 ACCESS JWT; return 401 RFC 9457 (never 500) on any invalid/malformed claim
        String authHeader = sanitizedRequest.getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        if (authHeader == null || !authHeader.startsWith("Bearer ")) {
            return writeProblem(sanitizedExchange, HttpStatus.UNAUTHORIZED, "MISSING_BEARER_TOKEN",
                    "Unauthorized", "Missing or malformed Authorization header.", path, correlationId);
        }

        String token = authHeader.substring(7).trim();
        try {
            JwtTokenType tokenType = jwtService.extractTokenType(token);
            if (tokenType != JwtTokenType.ACCESS) {
                return writeProblem(sanitizedExchange, HttpStatus.UNAUTHORIZED, "INVALID_TOKEN_TYPE",
                        "Unauthorized", "Only ACCESS tokens are permitted on external gateway routes.", path, correlationId);
            }
            // Validate required UUID subject and roles without logging PII
            jwtService.extractUserId(token);
            jwtService.extractRoles(token);
        } catch (RuntimeException ex) {
            log.debug("Gateway JWT validation rejected request to {} (correlationId={}): {}", path, correlationId, ex.getMessage());
            return writeProblem(sanitizedExchange, HttpStatus.UNAUTHORIZED, "INVALID_ACCESS_TOKEN",
                    "Unauthorized", "Access token is invalid, expired, or revoked.", path, correlationId);
        }

        // 4. Preserve Authorization: Bearer <token> downstream so target services verify independently (Zero-Trust Q-C3)
        return chain.filter(sanitizedExchange);
    }

    private static boolean isSpoofableHeader(String headerName) {
        if (headerName == null) {
            return false;
        }
        String lower = headerName.toLowerCase(Locale.ROOT);
        for (String prefix : SPOOFABLE_PREFIXES) {
            if (lower.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    private static String resolveOrGenerateCorrelationId(HttpHeaders headers) {
        String incoming = headers.getFirst(HeaderConstants.CORRELATION_ID);
        if (incoming != null && SAFE_CORRELATION_ID.matcher(incoming).matches()) {
            return incoming;
        }
        return UUID.randomUUID().toString();
    }

    private Mono<Void> writeProblem(
            ServerWebExchange exchange,
            HttpStatus status,
            String errorCode,
            String title,
            String detail,
            String path,
            String correlationId
    ) {
        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
        exchange.getResponse().getHeaders().set(HeaderConstants.CORRELATION_ID, correlationId);

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("type", "https://vorix.dev/problems/" + errorCode.toLowerCase(Locale.ROOT).replace('_', '-'));
        body.put("title", title);
        body.put("status", status.value());
        body.put("detail", detail);
        body.put("instance", path);
        body.put("errorCode", errorCode);
        body.put("correlationId", correlationId);
        body.put("timestamp", Instant.now().toString());

        byte[] bytes;
        try {
            bytes = objectMapper.writeValueAsBytes(body);
        } catch (Exception ex) {
            bytes = ("{\"status\":" + status.value() + ",\"title\":\"" + title + "\"}").getBytes(StandardCharsets.UTF_8);
        }
        DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(bytes);
        return exchange.getResponse().writeWith(Mono.just(buffer));
    }

    @Override
    public int getOrder() {
        return -100;
    }
}
