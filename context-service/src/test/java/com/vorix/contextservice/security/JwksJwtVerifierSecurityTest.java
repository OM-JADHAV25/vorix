package com.vorix.contextservice.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.exception.VorixProblemException;
import com.vorix.contextservice.security.jwt.JwksJwtVerifier;
import com.vorix.contextservice.security.jwt.RevocationStateService;
import com.vorix.contextservice.security.jwt.VorixJwtPrincipal;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class JwksJwtVerifierSecurityTest {

    private HttpServer jwksServer;
    private AtomicReference<String> jwksBody;
    private AtomicInteger jwksStatus;
    private AtomicInteger jwksHitCount;
    private MutableClock clock;
    private KeyPair key1;
    private KeyPair key2;
    private RevocationStateService revocationStateService;
    private ContextSecurityProperties props;
    private JwksJwtVerifier verifier;

    @BeforeEach
    void setUp() throws Exception {
        key1 = SecurityTestKeys.generateRsa2048();
        key2 = SecurityTestKeys.generateRsa2048();
        clock = new MutableClock(Instant.parse("2026-12-21T12:00:00Z"));
        jwksBody = new AtomicReference<>(SecurityTestKeys.toJwksJson(Map.of("k1", (RSAPublicKey) key1.getPublic())));
        jwksStatus = new AtomicInteger(200);
        jwksHitCount = new AtomicInteger(0);

        jwksServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        jwksServer.createContext("/.well-known/jwks.json", exchange -> {
            jwksHitCount.incrementAndGet();
            byte[] bytes = jwksBody.get().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(jwksStatus.get(), bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        jwksServer.start();

        props = new ContextSecurityProperties();
        props.getJwt().setJwksUri("http://127.0.0.1:" + jwksServer.getAddress().getPort() + "/.well-known/jwks.json");
        props.getJwt().setUnknownKidCooldown(Duration.ofSeconds(15));
        props.getJwt().setMaxStaleAge(Duration.ofMinutes(15));
        props.getRevocation().setRequireBootstrap(false);

        revocationStateService = new RevocationStateService(
                props, mock(JdbcClient.class), new ObjectMapper(), new SimpleMeterRegistry()
        );
        revocationStateService.markBootstrappedForTest(true);

        verifier = new JwksJwtVerifier(props, revocationStateService, new ObjectMapper(), clock);
        assertThat(verifier.tryRefreshJwks(true)).isTrue();
    }

    @AfterEach
    void tearDown() {
        if (jwksServer != null) {
            jwksServer.stop(0);
        }
    }

    @Test
    void shouldVerifyValidAccessServiceAndDelegatedRs256TokensAndRedactRawToken() throws Exception {
        UUID userId = UUID.randomUUID();
        String accessJwt = SecurityTestKeys.mintAccessJwt(key1, "k1", userId, clock.instant());
        VorixJwtPrincipal access = verifier.verify(accessJwt);
        assertThat(access.isAccessToken()).isTrue();
        assertThat(access.userId()).isEqualTo(userId);
        assertThat(access.hasAudience("vorix-api")).isTrue();
        assertThat(access.rawToken()).isEqualTo(accessJwt);
        assertThat(access.toString()).doesNotContain(accessJwt).contains("[REDACTED]");
        assertThat(new ObjectMapper().findAndRegisterModules().writeValueAsString(access)).doesNotContain(accessJwt);

        String serviceJwt = SecurityTestKeys.mintServiceJwt(
                key1, "k1", "agent-service", "context-service", Set.of("internal:context:read"), clock.instant()
        );
        VorixJwtPrincipal service = verifier.verify(serviceJwt);
        assertThat(service.isServiceToken()).isTrue();
        assertThat(service.subject()).isEqualTo("agent-service");
        assertThat(service.hasScope("internal:context:read")).isTrue();
        assertThat(service.rawToken()).isNull();

        String delegatedJwt = SecurityTestKeys.mintDelegatedJwt(
                key1, "k1", userId, "agent-service", "context-service", Set.of("internal:context:read"), clock.instant()
        );
        VorixJwtPrincipal delegated = verifier.verify(delegatedJwt);
        assertThat(delegated.isDelegatedToken()).isTrue();
        assertThat(delegated.userId()).isEqualTo(userId);
        assertThat(delegated.actorSub()).isEqualTo("agent-service");
        assertThat(delegated.rawToken()).isNull();
    }

    @Test
    void shouldRejectAlgorithmConfusionUnsignedHs256WrongIssuerExpiredAndFutureNbf() {
        UUID userId = UUID.randomUUID();

        // 1. alg: none unsigned token
        String noneHeader = Base64.getUrlEncoder().withoutPadding()
                .encodeToString("{\"alg\":\"none\",\"kid\":\"k1\"}".getBytes(StandardCharsets.UTF_8));
        String payload = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(("{\"iss\":\"https://auth.vorix.internal\",\"sub\":\"" + userId
                        + "\",\"aud\":\"vorix-api\",\"jti\":\"j1\",\"token_type\":\"ACCESS\",\"exp\":9999999999}")
                        .getBytes(StandardCharsets.UTF_8));
        assertProblemCode(() -> verifier.verify(noneHeader + "." + payload + "."), 401, "INVALID_TOKEN");

        // 2. HS256 algorithm-confusion attack using RSA public key bytes as HMAC secret
        byte[] pubBytes = key1.getPublic().getEncoded();
        String hs256Token = Jwts.builder()
                .header().keyId("k1").and()
                .id(UUID.randomUUID().toString())
                .issuer(SecurityTestKeys.DEFAULT_ISSUER)
                .audience().add("vorix-api").and()
                .subject(userId.toString())
                .claim("token_type", "ACCESS")
                .expiration(Date.from(clock.instant().plusSeconds(300)))
                .signWith(Keys.hmacShaKeyFor(pubBytes), Jwts.SIG.HS256)
                .compact();
        assertProblemCode(() -> verifier.verify(hs256Token), 401, "INVALID_TOKEN");

        // 3. Invalid RSA signature (untrusted key claiming trusted kid=k1)
        String forged = SecurityTestKeys.mintAccessJwt(key2, "k1", userId, clock.instant());
        assertProblemCode(() -> verifier.verify(forged), 401, "INVALID_TOKEN");

        // 4. Wrong issuer
        String wrongIss = Jwts.builder()
                .header().keyId("k1").and()
                .id(UUID.randomUUID().toString())
                .issuer("https://evil.example")
                .audience().add("vorix-api").and()
                .subject(userId.toString())
                .claim("token_type", "ACCESS")
                .expiration(Date.from(clock.instant().plusSeconds(300)))
                .signWith((RSAPrivateKey) key1.getPrivate(), Jwts.SIG.RS256)
                .compact();
        assertProblemCode(() -> verifier.verify(wrongIss), 401, "INVALID_TOKEN");

        // 5. Expired beyond 30s skew vs within 30s skew
        String expiredWithinSkew = Jwts.builder()
                .header().keyId("k1").and()
                .id(UUID.randomUUID().toString())
                .issuer(SecurityTestKeys.DEFAULT_ISSUER)
                .audience().add("vorix-api").and()
                .subject(userId.toString())
                .claim("token_type", "ACCESS")
                .expiration(Date.from(clock.instant().minusSeconds(20)))
                .signWith((RSAPrivateKey) key1.getPrivate(), Jwts.SIG.RS256)
                .compact();
        assertThat(verifier.verify(expiredWithinSkew).userId()).isEqualTo(userId);

        String expiredBeyondSkew = Jwts.builder()
                .header().keyId("k1").and()
                .id(UUID.randomUUID().toString())
                .issuer(SecurityTestKeys.DEFAULT_ISSUER)
                .audience().add("vorix-api").and()
                .subject(userId.toString())
                .claim("token_type", "ACCESS")
                .expiration(Date.from(clock.instant().minusSeconds(35)))
                .signWith((RSAPrivateKey) key1.getPrivate(), Jwts.SIG.RS256)
                .compact();
        assertProblemCode(() -> verifier.verify(expiredBeyondSkew), 401, "TOKEN_EXPIRED");

        // 6. Future nbf beyond 30s skew
        String futureNbf = Jwts.builder()
                .header().keyId("k1").and()
                .id(UUID.randomUUID().toString())
                .issuer(SecurityTestKeys.DEFAULT_ISSUER)
                .audience().add("vorix-api").and()
                .subject(userId.toString())
                .claim("token_type", "ACCESS")
                .notBefore(Date.from(clock.instant().plusSeconds(45)))
                .expiration(Date.from(clock.instant().plusSeconds(300)))
                .signWith((RSAPrivateKey) key1.getPrivate(), Jwts.SIG.RS256)
                .compact();
        assertProblemCode(() -> verifier.verify(futureNbf), 401, "INVALID_TOKEN");
    }

    @Test
    void shouldRejectMissingClaimsMalformedTokensAndRevokedKid() {
        UUID userId = UUID.randomUUID();

        // Missing kid
        String noKid = Jwts.builder()
                .id(UUID.randomUUID().toString())
                .issuer(SecurityTestKeys.DEFAULT_ISSUER)
                .audience().add("vorix-api").and()
                .subject(userId.toString())
                .claim("token_type", "ACCESS")
                .expiration(Date.from(clock.instant().plusSeconds(300)))
                .signWith((RSAPrivateKey) key1.getPrivate(), Jwts.SIG.RS256)
                .compact();
        assertProblemCode(() -> verifier.verify(noKid), 401, "INVALID_TOKEN");

        // Missing jti
        String noJti = Jwts.builder()
                .header().keyId("k1").and()
                .issuer(SecurityTestKeys.DEFAULT_ISSUER)
                .audience().add("vorix-api").and()
                .subject(userId.toString())
                .claim("token_type", "ACCESS")
                .expiration(Date.from(clock.instant().plusSeconds(300)))
                .signWith((RSAPrivateKey) key1.getPrivate(), Jwts.SIG.RS256)
                .compact();
        assertProblemCode(() -> verifier.verify(noJti), 401, "INVALID_TOKEN");

        // REFRESH token rejected
        String refreshToken = Jwts.builder()
                .header().keyId("k1").and()
                .id(UUID.randomUUID().toString())
                .issuer(SecurityTestKeys.DEFAULT_ISSUER)
                .audience().add("vorix-auth").and()
                .subject(userId.toString())
                .claim("token_type", "REFRESH")
                .expiration(Date.from(clock.instant().plusSeconds(300)))
                .signWith((RSAPrivateKey) key1.getPrivate(), Jwts.SIG.RS256)
                .compact();
        assertProblemCode(() -> verifier.verify(refreshToken), 401, "INVALID_TOKEN");

        // Malformed JWT string
        assertProblemCode(() -> verifier.verify("not-a-jwt"), 401, "INVALID_TOKEN");

        // Revoked kid
        revocationStateService.addStaticRevokedKidForTest("k1");
        String revokedJwt = SecurityTestKeys.mintAccessJwt(key1, "k1", userId, clock.instant());
        assertProblemCode(() -> verifier.verify(revokedJwt), 401, "SIGNING_KEY_REVOKED");
    }

    @Test
    void shouldSupportDualKeyOverlapRotationEnforce15sUnknownKidCooldownAndFailClosedWhenStaleOver15m() throws Exception {
        UUID userId = UUID.randomUUID();
        jwksHitCount.set(0);

        // Concurrent unknown-kid flood (20 threads) must trigger AT MOST 1 JWKS HTTP call within 15s cooldown
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                String randomKid = "attacker-kid-" + i;
                String badToken = SecurityTestKeys.mintAccessJwt(key2, randomKid, userId, clock.instant());
                tasks.add(() -> {
                    assertProblemCode(() -> verifier.verify(badToken), 401, "INVALID_TOKEN");
                    return null;
                });
            }
            for (Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(jwksHitCount.get()).isEqualTo(1);

        // Dual-key rotation overlap: publish both k1 and k2, advance past 15s cooldown
        Map<String, RSAPublicKey> both = new LinkedHashMap<>();
        both.put("k1", (RSAPublicKey) key1.getPublic());
        both.put("k2", (RSAPublicKey) key2.getPublic());
        jwksBody.set(SecurityTestKeys.toJwksJson(both));
        clock.advance(Duration.ofSeconds(16));

        String tokenK1 = SecurityTestKeys.mintAccessJwt(key1, "k1", userId, clock.instant());
        String tokenK2 = SecurityTestKeys.mintAccessJwt(key2, "k2", userId, clock.instant());
        assertThat(verifier.verify(tokenK2).kid()).isEqualTo("k2");
        assertThat(verifier.verify(tokenK1).kid()).isEqualTo("k1");

        // Malformed JWKS response does not poison existing valid cache while within 15m stale window
        jwksBody.set("{not-valid-json");
        assertThat(verifier.tryRefreshJwks(false)).isFalse();
        assertThat(verifier.verify(tokenK2).kid()).isEqualTo("k2");

        // Advance beyond 15m max stale age with JWKS failing -> must fail closed (503) without leaking URI
        jwksStatus.set(503);
        clock.advance(Duration.ofMinutes(16));
        String freshTokenK2 = SecurityTestKeys.mintAccessJwt(key2, "k2", userId, clock.instant());
        assertThatThrownBy(() -> verifier.verify(freshTokenK2))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> {
                    VorixProblemException vpe = (VorixProblemException) ex;
                    assertThat(vpe.getStatus().value()).isEqualTo(503);
                    assertThat(vpe.getErrorCode()).isEqualTo("AUTHORIZATION_DEPENDENCY_UNAVAILABLE");
                    assertThat(vpe.getMessage()).doesNotContain("127.0.0.1").doesNotContain("jwks.json");
                });
    }

    private static void assertProblemCode(Runnable action, int status, String code) {
        assertThatThrownBy(action::run)
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> {
                    VorixProblemException vpe = (VorixProblemException) ex;
                    assertThat(vpe.getStatus().value()).isEqualTo(status);
                    assertThat(vpe.getErrorCode()).isEqualTo(code);
                });
    }

    static final class MutableClock extends Clock {
        private Instant current;

        MutableClock(Instant start) {
            this.current = start;
        }

        void advance(Duration duration) {
            this.current = this.current.plus(duration);
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current;
        }
    }
}
