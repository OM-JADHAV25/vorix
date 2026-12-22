package com.vorix.contextservice.client;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.sun.net.httpserver.HttpServer;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.exception.AuthorizationDependencyUnavailableException;
import com.vorix.contextservice.exception.VorixProblemException;
import com.vorix.contextservice.security.jwt.VorixJwtPrincipal;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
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

class AuthTokenClientSecurityTest {

    private static final String TEST_SECRET = "super-sensitive-client-secret-value-xyz";
    private static final String TEST_ACCESS_JWT = "hdrA.payA.sigA";

    private HttpServer authServer;
    private AtomicInteger serviceTokenCalls;
    private AtomicInteger exchangeCalls;
    private AtomicInteger statusOverride;
    private AtomicReference<String> bodyOverride;
    private MutableClock clock;
    private AuthTokenClient client;

    @BeforeEach
    void setUp() throws Exception {
        serviceTokenCalls = new AtomicInteger(0);
        exchangeCalls = new AtomicInteger(0);
        statusOverride = new AtomicInteger(200);
        bodyOverride = new AtomicReference<>(null);
        clock = new MutableClock(Instant.parse("2026-12-21T12:00:00Z"));

        authServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        authServer.createContext("/internal/v1/auth/service-token", ex -> {
            int n = serviceTokenCalls.incrementAndGet();
            int code = statusOverride.get();
            String body = bodyOverride.get() != null
                    ? bodyOverride.get()
                    : "{\"accessToken\":\"svcHdr.svcPay" + n + ".svcSig\",\"expiresIn\":300}";
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(code, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        });
        authServer.createContext("/internal/v1/auth/token-exchange", ex -> {
            int n = exchangeCalls.incrementAndGet();
            int code = statusOverride.get();
            String body = bodyOverride.get() != null
                    ? bodyOverride.get()
                    : "{\"accessToken\":\"delHdr.delPay" + n + ".delSig\",\"expiresIn\":300}";
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(code, bytes.length);
            ex.getResponseBody().write(bytes);
            ex.close();
        });
        authServer.start();

        ContextSecurityProperties props = new ContextSecurityProperties();
        props.getAuthClient().setBaseUrl("http://127.0.0.1:" + authServer.getAddress().getPort());
        props.getAuthClient().setClientId("context-service");
        props.getAuthClient().setClientSecret(TEST_SECRET);
        props.getAuthClient().setConnectTimeout(Duration.ofSeconds(1));
        props.getAuthClient().setReadTimeout(Duration.ofSeconds(1));
        client = new AuthTokenClient(props, clock);
    }

    @AfterEach
    void tearDown() {
        if (authServer != null) {
            authServer.stop(0);
        }
    }

    @Test
    void shouldCacheServiceTokenRefreshAt80PercentTtlAndSingleFlightConcurrentRefreshes() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Callable<String>> tasks = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                tasks.add(() -> client.getServiceToken("git-service", Set.of("internal:git:content:read")));
            }
            List<Future<String>> futures = pool.invokeAll(tasks);
            String firstToken = futures.get(0).get();
            for (Future<String> f : futures) {
                assertThat(f.get()).isEqualTo(firstToken);
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(serviceTokenCalls.get()).isEqualTo(1);

        // At 79% of 300s (237s) -> still cached
        clock.advance(Duration.ofSeconds(237));
        assertThat(client.getServiceToken("git-service", Set.of("internal:git:content:read")))
                .isEqualTo("svcHdr.svcPay1.svcSig");
        assertThat(serviceTokenCalls.get()).isEqualTo(1);

        // At 80% of 300s (240s total) -> refreshes
        clock.advance(Duration.ofSeconds(3));
        assertThat(client.getServiceToken("git-service", Set.of("internal:git:content:read")))
                .isEqualTo("svcHdr.svcPay2.svcSig");
        assertThat(serviceTokenCalls.get()).isEqualTo(2);
    }

    @Test
    void shouldEnforce45SecondMaxDelegatedCacheSeparateByAudienceScopesAndRejectChaining() {
        VorixJwtPrincipal access = new VorixJwtPrincipal(
                UUID.randomUUID().toString(), null, "ACCESS",
                Set.of("vorix-api"), Set.of("openid"), Set.of("USER"),
                "jti-1", "k1", clock.instant(), clock.instant().plusSeconds(900), TEST_ACCESS_JWT
        );

        String del1 = client.exchangeForDelegatedToken(access, "project-service", Set.of("internal:projects:authorize"));
        assertThat(del1).isEqualTo("delHdr.delPay1.delSig");
        assertThat(exchangeCalls.get()).isEqualTo(1);

        // Cache hit within 45s
        clock.advance(Duration.ofSeconds(44));
        assertThat(client.exchangeForDelegatedToken(access, "project-service", Set.of("internal:projects:authorize")))
                .isEqualTo(del1);
        assertThat(exchangeCalls.get()).isEqualTo(1);

        // Separate cache key for different scope
        String delDiffScope = client.exchangeForDelegatedToken(access, "project-service", Set.of("internal:projects:read"));
        assertThat(delDiffScope).isEqualTo("delHdr.delPay2.delSig");
        assertThat(exchangeCalls.get()).isEqualTo(2);

        // Past 45s max delegated cap (even though upstream returned expiresIn=300) -> refreshes
        clock.advance(Duration.ofSeconds(2));
        String delRefreshed = client.exchangeForDelegatedToken(access, "project-service", Set.of("internal:projects:authorize"));
        assertThat(delRefreshed).isEqualTo("delHdr.delPay3.delSig");
        assertThat(exchangeCalls.get()).isEqualTo(3);

        // DELEGATED -> DELEGATED chaining strictly rejected without any HTTP call
        VorixJwtPrincipal delegatedPrincipal = new VorixJwtPrincipal(
                UUID.randomUUID().toString(), "agent-service", "DELEGATED",
                Set.of("context-service"), Set.of("internal:context:read"), Set.of(),
                "jti-del", "k1", clock.instant(), clock.instant().plusSeconds(90), null
        );
        assertThatThrownBy(() -> client.exchangeForDelegatedToken(
                delegatedPrincipal, "project-service", Set.of("internal:projects:authorize")
        )).isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("INVALID_CALLER"));

        // SERVICE token cannot be exchanged as user subject token
        VorixJwtPrincipal servicePrincipal = new VorixJwtPrincipal(
                "agent-service", null, "SERVICE",
                Set.of("context-service"), Set.of("internal:context:read"), Set.of(),
                "jti-svc", "k1", clock.instant(), clock.instant().plusSeconds(300), null
        );
        assertThatThrownBy(() -> client.exchangeForDelegatedToken(
                servicePrincipal, "project-service", Set.of("internal:projects:authorize")
        )).isInstanceOf(VorixProblemException.class);
        assertThat(exchangeCalls.get()).isEqualTo(3);
    }

    @Test
    void shouldFailClosedOnAuthServiceErrorsAndMalformedResponsesWithoutLoggingSecrets() {
        Logger logger = (Logger) LoggerFactory.getLogger(AuthTokenClient.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        try {
            statusOverride.set(500);
            assertThatThrownBy(() -> client.getServiceToken("project-service", Set.of("internal:projects:read")))
                    .isInstanceOf(AuthorizationDependencyUnavailableException.class);

            statusOverride.set(200);
            bodyOverride.set("{\"accessToken\":\"malformed-not-jwt\",\"expiresIn\":300}");
            assertThatThrownBy(() -> client.getServiceToken("project-service", Set.of("internal:projects:read")))
                    .isInstanceOf(AuthorizationDependencyUnavailableException.class);

            bodyOverride.set("{\"accessToken\":\"a.b.c\",\"expiresIn\":0}");
            assertThatThrownBy(() -> client.getServiceToken("project-service", Set.of("internal:projects:read")))
                    .isInstanceOf(AuthorizationDependencyUnavailableException.class);

            for (ILoggingEvent event : appender.list) {
                assertThat(event.getFormattedMessage())
                        .doesNotContain(TEST_SECRET)
                        .doesNotContain(TEST_ACCESS_JWT)
                        .doesNotContain("svcHdr.");
            }
        } finally {
            logger.detachAppender(appender);
        }
    }

    static final class MutableClock extends Clock {
        private Instant current;

        MutableClock(Instant start) {
            this.current = start;
        }

        void advance(Duration d) {
            this.current = this.current.plus(d);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current;
        }
    }
}
