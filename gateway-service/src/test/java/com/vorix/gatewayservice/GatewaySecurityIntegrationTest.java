package com.vorix.gatewayservice;

import com.vorix.gatewayservice.constants.HeaderConstants;
import com.vorix.gatewayservice.filter.JwtAuthenticationFilter;
import com.vorix.gatewayservice.security.jwt.JwtTokenType;
import com.vorix.gatewayservice.security.jwt.impl.JwtServiceImpl;
import io.jsonwebtoken.Jwts;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class GatewaySecurityIntegrationTest {

    private static KeyPair signingKeyPair;
    private static KeyPair revocationRootKeyPair;

    @Autowired
    private JwtAuthenticationFilter filter;

    @Autowired
    private JwtServiceImpl jwtService;

    @BeforeAll
    static void generateKeys() throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        signingKeyPair = kpg.generateKeyPair();
        revocationRootKeyPair = kpg.generateKeyPair();
    }

    @Test
    void shouldBlockInternalEndpointsWith403() {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/internal/v1/projects/1/authorize").build()
        );
        filter.filter(exchange, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, exchange.getResponse().getStatusCode());
    }

    @Test
    void shouldStripSpoofedIdentityHeadersOnPublicAndProtectedRoutes() {
        jwtService.registerVerificationKeyForTest("gw-k1", (RSAPublicKey) signingKeyPair.getPublic());
        String validJwt = mintToken("gw-k1", JwtTokenType.ACCESS, "vorix-api", UUID.randomUUID().toString());

        // Public route: spoofed X-User-Id MUST be stripped
        AtomicReference<HttpHeaders> forwardedPublicHeaders = new AtomicReference<>();
        MockServerWebExchange publicExchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/v1/auth/login")
                        .header(HeaderConstants.USER_ID, UUID.randomUUID().toString())
                        .header("X-On-Behalf-Of-User-Id", UUID.randomUUID().toString())
                        .build()
        );
        filter.filter(publicExchange, chainCapturing(forwardedPublicHeaders)).block();
        assertFalse(forwardedPublicHeaders.get().containsHeader(HeaderConstants.USER_ID));
        assertFalse(forwardedPublicHeaders.get().containsHeader("X-On-Behalf-Of-User-Id"));
        assertNotNull(forwardedPublicHeaders.get().getFirst(HeaderConstants.CORRELATION_ID));

        // Protected route: spoofed X-User-* stripped, Bearer Authorization preserved
        AtomicReference<HttpHeaders> forwardedProtectedHeaders = new AtomicReference<>();
        MockServerWebExchange protectedExchange = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.GET, "/api/v1/git/projects/1/repositories")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + validJwt)
                        .header(HeaderConstants.USER_ID, "spoofed-user")
                        .header(HeaderConstants.USER_ROLES, "ADMIN")
                        .build()
        );
        filter.filter(protectedExchange, chainCapturing(forwardedProtectedHeaders)).block();
        assertFalse(forwardedProtectedHeaders.get().containsHeader(HeaderConstants.USER_ID));
        assertFalse(forwardedProtectedHeaders.get().containsHeader(HeaderConstants.USER_ROLES));
        assertEquals("Bearer " + validJwt, forwardedProtectedHeaders.get().getFirst(HttpHeaders.AUTHORIZATION));
    }

    @Test
    void shouldReturn401Not500OnInvalidMalformedOrRevokedTokens() {
        jwtService.registerVerificationKeyForTest("gw-k2", (RSAPublicKey) signingKeyPair.getPublic());
        jwtService.registerRevocationRootKeyForTest("rev-root-1", (RSAPublicKey) revocationRootKeyPair.getPublic());

        // Malformed token -> 401
        MockServerWebExchange badTokenEx = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.GET, "/api/v1/projects")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer not.a.jwt")
                        .build()
        );
        filter.filter(badTokenEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.UNAUTHORIZED, badTokenEx.getResponse().getStatusCode());

        // Non-UUID subject -> 401 (never 500!)
        String badSubJwt = mintToken("gw-k2", JwtTokenType.ACCESS, "vorix-api", "not-a-uuid");
        MockServerWebExchange badSubEx = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.GET, "/api/v1/projects")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + badSubJwt)
                        .build()
        );
        filter.filter(badSubEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.UNAUTHORIZED, badSubEx.getResponse().getStatusCode());

        // Revoked kid -> 401
        String revManifest = Jwts.builder()
                .header().keyId("rev-root-1").and()
                .claim("manifestId", UUID.randomUUID().toString())
                .claim("revocationSeq", 1L)
                .claim("revokedKids", List.of("gw-k2"))
                .signWith(revocationRootKeyPair.getPrivate(), Jwts.SIG.RS256)
                .compact();
        assertTrue(jwtService.applySignedRevocationJws(revManifest));

        String revokedToken = mintToken("gw-k2", JwtTokenType.ACCESS, "vorix-api", UUID.randomUUID().toString());
        MockServerWebExchange revokedEx = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.GET, "/api/v1/projects")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + revokedToken)
                        .build()
        );
        filter.filter(revokedEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.UNAUTHORIZED, revokedEx.getResponse().getStatusCode());
    }

    private static GatewayFilterChain chainCapturing(AtomicReference<HttpHeaders> ref) {
        return (ServerWebExchange ex) -> {
            ref.set(ex.getRequest().getHeaders());
            return Mono.empty();
        };
    }

    private static String mintToken(String kid, JwtTokenType type, String audience, String subject) {
        Instant now = Instant.now();
        return Jwts.builder()
                .header().keyId(kid).and()
                .id(UUID.randomUUID().toString())
                .issuer("https://auth.vorix.internal")
                .audience().add(audience).and()
                .subject(subject)
                .claim("token_type", type.name())
                .claim("roles", List.of("USER"))
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plusSeconds(300)))
                .signWith((RSAPrivateKey) signingKeyPair.getPrivate(), Jwts.SIG.RS256)
                .compact();
    }
}
