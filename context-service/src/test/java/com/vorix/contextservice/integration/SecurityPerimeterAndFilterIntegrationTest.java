package com.vorix.contextservice.integration;

import com.vorix.contextservice.security.SecurityTestKeys;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import com.vorix.contextservice.security.jwt.JwksJwtVerifier;
import com.vorix.contextservice.security.jwt.RevocationStateService;
import com.vorix.contextservice.security.jwt.VorixJwtPrincipal;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.security.core.Authentication;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.security.KeyPair;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Section 14E: Spring Security perimeter, correlation ID sanitization, RFC 9457 error responses,
 * statelessness, forged-header rejection, and MDC cleanup tests using a test-only fixture controller.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@Import(SecurityPerimeterAndFilterIntegrationTest.SecurityBoundaryTestFixtureConfig.class)
class SecurityPerimeterAndFilterIntegrationTest extends PostgresTestSupport {

    private static KeyPair activeKeyPair;
    private static KeyPair revokedKeyPair;
    private static final String ACTIVE_KID = "perimeter-active-k1";
    private static final String REVOKED_KID = "perimeter-revoked-k1";
    private static final UUID USER_ID = UUID.fromString("33333333-3333-4333-8333-333333333333");

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JwksJwtVerifier jwtVerifier;

    @Autowired
    private RevocationStateService revocationStateService;

    @BeforeAll
    static void generateKeys() {
        activeKeyPair = SecurityTestKeys.generateRsa2048();
        revokedKeyPair = SecurityTestKeys.generateRsa2048();
    }

    @BeforeEach
    void registerKeys() {
        jwtVerifier.registerVerificationKeyForTest(ACTIVE_KID, (RSAPublicKey) activeKeyPair.getPublic());
        jwtVerifier.registerVerificationKeyForTest(REVOKED_KID, (RSAPublicKey) revokedKeyPair.getPublic());
        revocationStateService.addStaticRevokedKidForTest(REVOKED_KID);
    }

    @Test
    void missingAndMalformedAuthorizationAndForgedIdentityHeadersRejectedWithRfc9457() throws Exception {
        mockMvc.perform(get("/api/v1/context/test/ping"))
                .andExpect(status().isUnauthorized())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.errorCode").value("INVALID_TOKEN"))
                .andExpect(jsonPath("$.status").value(401))
                .andExpect(jsonPath("$.type").isNotEmpty())
                .andExpect(jsonPath("$.title").isNotEmpty())
                .andExpect(jsonPath("$.instance").value("/api/v1/context/test/ping"))
                .andExpect(jsonPath("$.correlationId").isNotEmpty())
                .andExpect(jsonPath("$.timestamp").isNotEmpty());

        mockMvc.perform(get("/api/v1/context/test/ping")
                        .header("Authorization", "Basic dXNlcjpwYXNz"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_TOKEN"));

        mockMvc.perform(get("/api/v1/context/test/ping")
                        .header("Authorization", "Bearer malformed.jwt"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_TOKEN"));

        // Forged identity headers must NEVER establish a principal
        mockMvc.perform(get("/internal/v1/context/test/ping")
                        .header("X-User-Id", USER_ID.toString())
                        .header("X-Service-Id", "agent-service")
                        .header("X-On-Behalf-Of-User-Id", USER_ID.toString()))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_TOKEN"));
    }

    @Test
    void publicActuatorPolicyAndUnexpectedRouteDenial() throws Exception {
        mockMvc.perform(get("/actuator/health")).andExpect(status().isOk());
        mockMvc.perform(get("/actuator/health/liveness")).andExpect(status().isOk());
        mockMvc.perform(get("/actuator/health/readiness")).andExpect(status().isOk());
        mockMvc.perform(get("/actuator/info")).andExpect(status().isOk());

        // /actuator/env and /actuator/configprops must not be exposed
        mockMvc.perform(get("/actuator/env"))
                .andExpect(status().is4xxClientError());
        mockMvc.perform(get("/actuator/configprops"))
                .andExpect(status().is4xxClientError());

        // Unexpected route denied even with valid ACCESS token
        String accessJwt = SecurityTestKeys.mintAccessJwt(activeKeyPair, ACTIVE_KID, USER_ID, Instant.now());
        mockMvc.perform(get("/api/v1/unexpected")
                        .header("Authorization", "Bearer " + accessJwt))
                .andExpect(status().isForbidden())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"));
    }

    @Test
    void externalAndInternalRoutesEnforceTokenTypeAudienceActorScopeAndRevocation() throws Exception {
        Instant now = Instant.now();
        String accessJwt = SecurityTestKeys.mintAccessJwt(activeKeyPair, ACTIVE_KID, USER_ID, now);
        String validServiceJwt = SecurityTestKeys.mintServiceJwt(
                activeKeyPair, ACTIVE_KID, "agent-service", "context-service", Set.of("internal:context:read"), now
        );
        String validDelegatedJwt = SecurityTestKeys.mintDelegatedJwt(
                activeKeyPair, ACTIVE_KID, USER_ID, "agent-service", "context-service", Set.of("internal:context:read"), now
        );
        String wrongActorDelegatedJwt = SecurityTestKeys.mintDelegatedJwt(
                activeKeyPair, ACTIVE_KID, USER_ID, "rogue-service", "context-service", Set.of("internal:context:read"), now
        );
        String wrongScopeServiceJwt = SecurityTestKeys.mintServiceJwt(
                activeKeyPair, ACTIVE_KID, "agent-service", "context-service", Set.of("internal:other:read"), now
        );
        String wrongAudServiceJwt = SecurityTestKeys.mintServiceJwt(
                activeKeyPair, ACTIVE_KID, "agent-service", "git-service", Set.of("internal:context:read"), now
        );
        String revokedJwt = SecurityTestKeys.mintAccessJwt(revokedKeyPair, REVOKED_KID, USER_ID, now);

        // /api/v1/context/** accepts ACCESS, rejects SERVICE/DELEGATED/revoked
        MvcResult okExternal = mockMvc.perform(get("/api/v1/context/test/ping")
                        .header("Authorization", "Bearer " + accessJwt))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.subject").value(USER_ID.toString()))
                .andExpect(jsonPath("$.tokenType").value("ACCESS"))
                .andExpect(header().doesNotExist("Set-Cookie"))
                .andReturn();
        assertThat(okExternal.getRequest().getSession(false)).isNull();

        mockMvc.perform(get("/api/v1/context/test/ping")
                        .header("Authorization", "Bearer " + validServiceJwt))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("INVALID_CALLER"));

        mockMvc.perform(get("/api/v1/context/test/ping")
                        .header("Authorization", "Bearer " + revokedJwt))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("SIGNING_KEY_REVOKED"));

        // /internal/v1/context/** accepts SERVICE & DELEGATED; rejects ACCESS, wrong actor, wrong scope, wrong aud
        mockMvc.perform(get("/internal/v1/context/test/ping")
                        .header("Authorization", "Bearer " + validServiceJwt))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tokenType").value("SERVICE"))
                .andExpect(jsonPath("$.subject").value("agent-service"));

        mockMvc.perform(get("/internal/v1/context/test/ping")
                        .header("Authorization", "Bearer " + validDelegatedJwt))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.tokenType").value("DELEGATED"))
                .andExpect(jsonPath("$.subject").value(USER_ID.toString()))
                .andExpect(jsonPath("$.actorSub").value("agent-service"));

        mockMvc.perform(get("/internal/v1/context/test/ping")
                        .header("Authorization", "Bearer " + accessJwt))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("INTERNAL_ENDPOINT_FORBIDDEN"));

        mockMvc.perform(get("/internal/v1/context/test/ping")
                        .header("Authorization", "Bearer " + wrongActorDelegatedJwt))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("INVALID_CALLER"));

        mockMvc.perform(get("/internal/v1/context/test/ping")
                        .header("Authorization", "Bearer " + wrongScopeServiceJwt))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("INSUFFICIENT_SCOPE"));

        mockMvc.perform(get("/internal/v1/context/test/ping")
                        .header("Authorization", "Bearer " + wrongAudServiceJwt))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("INVALID_CALLER"));
    }

    @Test
    void correlationIdValidationSanitizesMalformedValuesAndClearsMdcAfterNormalAndExceptionRequests() throws Exception {
        String accessJwt = SecurityTestKeys.mintAccessJwt(activeKeyPair, ACTIVE_KID, USER_ID, Instant.now());

        // Valid correlation ID preserved
        mockMvc.perform(get("/api/v1/context/test/ping")
                        .header("Authorization", "Bearer " + accessJwt)
                        .header(CorrelationIdFilter.CORRELATION_HEADER, "req-valid_123.abc"))
                .andExpect(status().isOk())
                .andExpect(header().string(CorrelationIdFilter.CORRELATION_HEADER, "req-valid_123.abc"));
        assertThat(MDC.get(CorrelationIdFilter.MDC_KEY)).isNull();

        // Raw CR/LF log-injection attempt in X-Correlation-Id is blocked fail-closed by StrictHttpFirewall
        mockMvc.perform(get("/api/v1/context/test/ping")
                        .header("Authorization", "Bearer " + accessJwt)
                        .header(CorrelationIdFilter.CORRELATION_HEADER, "bad\r\nforged-log-line"))
                .andExpect(status().isBadRequest());
        assertThat(MDC.get(CorrelationIdFilter.MDC_KEY)).isNull();

        // Non-CR/LF malformed and overlong correlation IDs are sanitized/replaced by CorrelationIdFilter
        MvcResult sanitized = mockMvc.perform(get("/api/v1/context/test/ping")
                        .header("Authorization", "Bearer " + accessJwt)
                        .header(CorrelationIdFilter.CORRELATION_HEADER, "bad correlation id! <script>"))
                .andExpect(status().isOk())
                .andReturn();
        String returnedCorr = sanitized.getResponse().getHeader(CorrelationIdFilter.CORRELATION_HEADER);
        assertThat(returnedCorr).isNotNull();
        assertThat(CorrelationIdFilter.isValid(returnedCorr)).isTrue();
        assertThat(returnedCorr).doesNotContain("script").doesNotContain(" ");
        assertThat(MDC.get(CorrelationIdFilter.MDC_KEY)).isNull();

        MvcResult overlong = mockMvc.perform(get("/api/v1/context/test/ping")
                        .header("Authorization", "Bearer " + accessJwt)
                        .header(CorrelationIdFilter.CORRELATION_HEADER, "a".repeat(150)))
                .andExpect(status().isOk())
                .andReturn();
        String overlongCorr = overlong.getResponse().getHeader(CorrelationIdFilter.CORRELATION_HEADER);
        assertThat(overlongCorr).isNotNull();
        assertThat(CorrelationIdFilter.isValid(overlongCorr)).isTrue();
        assertThat(overlongCorr.length()).isLessThanOrEqualTo(128);
        assertThat(MDC.get(CorrelationIdFilter.MDC_KEY)).isNull();

        // MDC must still be cleared when controller throws an unhandled exception
        mockMvc.perform(get("/api/v1/context/test/throw")
                        .header("Authorization", "Bearer " + accessJwt)
                        .header(CorrelationIdFilter.CORRELATION_HEADER, "corr-throw-999"))
                .andExpect(status().isInternalServerError())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.errorCode").value("INTERNAL_ERROR"));
        assertThat(MDC.get(CorrelationIdFilter.MDC_KEY)).isNull();
    }

    @TestConfiguration
    static class SecurityBoundaryTestFixtureConfig {

        @RestController
        static class SecurityBoundaryTestFixtureController {

            @GetMapping("/api/v1/context/test/ping")
            Map<String, Object> externalPing(Authentication authentication, HttpServletRequest request) {
                VorixJwtPrincipal p = (VorixJwtPrincipal) authentication.getPrincipal();
                return Map.of(
                        "subject", p.subject(),
                        "tokenType", p.tokenType(),
                        "hasSession", request.getSession(false) != null
                );
            }

            @GetMapping("/internal/v1/context/test/ping")
            Map<String, Object> internalPing(Authentication authentication) {
                VorixJwtPrincipal p = (VorixJwtPrincipal) authentication.getPrincipal();
                return Map.of(
                        "subject", p.subject(),
                        "tokenType", p.tokenType(),
                        "actorSub", p.actorSub() != null ? p.actorSub() : ""
                );
            }

            @GetMapping("/api/v1/context/test/throw")
            Map<String, Object> throwError() {
                throw new IllegalStateException("Simulated downstream failure with sensitive secret=do-not-leak");
            }
        }
    }
}
