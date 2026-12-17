package com.vorix.authservice.security;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.authservice.PostgresTestSupport;
import com.vorix.authservice.security.jwt.JwtKeyRegistry;
import com.vorix.authservice.security.jwt.JwtService;
import com.vorix.authservice.security.jwt.JwtTokenType;
import com.vorix.authservice.security.revocation.RevocationStateService;
import com.vorix.authservice.security.revocation.RevocationStateService.ApplyResult;
import com.vorix.authservice.service.impl.ServiceTokenExchangeService;
import com.vorix.authservice.service.impl.ServiceTokenExchangeService.ExchangeRule;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class AuthServiceSecurityIntegrationTest extends PostgresTestSupport {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private JwtKeyRegistry keyRegistry;

    @Autowired
    private RevocationStateService revocationStateService;

    @Autowired
    private ServiceTokenExchangeService tokenExchangeService;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void shouldExposeJwksAndSupportDualKeyOverlapRotation() throws Exception {
        UUID userId = UUID.randomUUID();
        String tokenK1 = jwtService.generateAccessToken(userId, "user@vorix.dev", Set.of("USER"));
        assertTrue(jwtService.isTokenValid(tokenK1));

        // Rotate to a new RS256 key K2 while retaining K1 in JWKS
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        KeyPair k2 = kpg.generateKeyPair();
        keyRegistry.rotateActiveKey("vorix-test-k2", (RSAPrivateKey) k2.getPrivate(), (RSAPublicKey) k2.getPublic());

        String tokenK2 = jwtService.generateAccessToken(userId, "user@vorix.dev", Set.of("USER"));

        // Both in-flight K1 token and new K2 token validate cleanly
        assertTrue(jwtService.isTokenValid(tokenK1));
        assertTrue(jwtService.isTokenValid(tokenK2));

        MvcResult jwksRes = mockMvc.perform(get("/.well-known/jwks.json"))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", org.hamcrest.Matchers.containsString("max-age=300")))
                .andReturn();

        JsonNode keys = objectMapper.readTree(jwksRes.getResponse().getContentAsString()).get("keys");
        assertTrue(keys.isArray());
        assertTrue(keys.size() >= 2);
    }

    @Test
    void shouldIssueServiceTokenAndEnforceRfc8693TokenExchangeAllowlists() throws Exception {
        tokenExchangeService.registerOrUpdateClient(
                "git-service",
                "git-secret-current",
                "git-secret-previous",
                Set.of("project-service"),
                Set.of("internal:projects:lifecycle:read", "internal:projects:read"),
                List.of(new ExchangeRule("project-service", Set.of("internal:projects:authorize", "internal:projects:read")))
        );

        // 1. Client credentials with previous secret (rotation overlap) succeeds
        String serviceReq = """
                {
                  "grantType": "client_credentials",
                  "clientId": "git-service",
                  "clientSecret": "git-secret-previous",
                  "audience": "project-service",
                  "scope": "internal:projects:lifecycle:read"
                }
                """;
        MvcResult svcRes = mockMvc.perform(post("/internal/v1/auth/service-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(serviceReq))
                .andExpect(status().isOk())
                .andReturn();

        String serviceJwt = objectMapper.readTree(svcRes.getResponse().getContentAsString()).get("accessToken").asText();
        Claims svcClaims = jwtService.extractAllClaims(serviceJwt);
        assertEquals("git-service", svcClaims.getSubject());
        assertTrue(svcClaims.getAudience().contains("project-service"));
        assertEquals(JwtTokenType.SERVICE.name(), svcClaims.get("token_type", String.class));

        // 2. Unauthorized audience rejected with 403 RFC 9457 Problem Details
        String badAudReq = """
                {
                  "grantType": "client_credentials",
                  "clientId": "git-service",
                  "clientSecret": "git-secret-current",
                  "audience": "context-service",
                  "scope": "internal:projects:lifecycle:read"
                }
                """;
        mockMvc.perform(post("/internal/v1/auth/service-token")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(badAudReq))
                .andExpect(status().isForbidden())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));

        // 3. RFC 8693 Token Exchange with valid user ACCESS token succeeds
        UUID userId = UUID.randomUUID();
        String userAccessToken = jwtService.generateAccessToken(userId, "dev@vorix.dev", Set.of("USER"));
        String exchangeReq = """
                {
                  "grantType": "urn:ietf:params:oauth:grant-type:token-exchange",
                  "clientId": "git-service",
                  "clientSecret": "git-secret-current",
                  "subjectToken": "%s",
                  "subjectTokenType": "urn:ietf:params:oauth:token-type:access_token",
                  "audience": "project-service",
                  "scope": "internal:projects:authorize"
                }
                """.formatted(userAccessToken);

        MvcResult exRes = mockMvc.perform(post("/internal/v1/auth/token-exchange")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(exchangeReq))
                .andExpect(status().isOk())
                .andReturn();

        String delegatedJwt = objectMapper.readTree(exRes.getResponse().getContentAsString()).get("accessToken").asText();
        Claims delClaims = jwtService.extractAllClaims(delegatedJwt);
        assertEquals(userId.toString(), delClaims.getSubject());
        assertEquals(JwtTokenType.DELEGATED.name(), delClaims.get("token_type", String.class));
        assertTrue(delClaims.getAudience().contains("project-service"));
        @SuppressWarnings("unchecked")
        Map<String, Object> act = delClaims.get("act", Map.class);
        assertEquals("git-service", act.get("sub"));

        // 4. Reject token-exchange chaining (DELEGATED token as subjectToken) and REFRESH token exchange
        String chainReq = exchangeReq.replace(userAccessToken, delegatedJwt);
        mockMvc.perform(post("/internal/v1/auth/token-exchange")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(chainReq))
                .andExpect(status().isForbidden());

        String refreshToken = jwtService.generateRefreshToken(userId);
        String refreshExchangeReq = exchangeReq.replace(userAccessToken, refreshToken);
        mockMvc.perform(post("/internal/v1/auth/token-exchange")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(refreshExchangeReq))
                .andExpect(status().isForbidden());
    }

    @Test
    void shouldEnforceIndependentRevocationTrustRootAndAntiRollbackSequence() throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        KeyPair offlineRootKp = kpg.generateKeyPair();
        revocationStateService.registerRootPublicKeyForTest("rev-root-1", (RSAPublicKey) offlineRootKp.getPublic());

        // Mint a token with a dedicated compromised key, always rotating back in finally
        KeyPair compromisedKp = kpg.generateKeyPair();
        keyRegistry.rotateActiveKey("vorix-compromised-k9", (RSAPrivateKey) compromisedKp.getPrivate(), (RSAPublicKey) compromisedKp.getPublic());
        try {
            String tokenFromCompromisedKey = jwtService.generateAccessToken(UUID.randomUUID(), "a@b.c", Set.of("USER"));
            assertTrue(jwtService.isTokenValid(tokenFromCompromisedKey));

            // Forged manifest signed by the compromised JWT signing key MUST be rejected
            String forgedManifest = Jwts.builder()
                    .header().keyId("vorix-compromised-k9").and()
                    .claim("manifestId", UUID.randomUUID().toString())
                    .claim("revocationSeq", 10L)
                    .claim("revokedKids", List.of("other-kid"))
                    .issuedAt(Date.from(Instant.now()))
                    .signWith(compromisedKp.getPrivate(), Jwts.SIG.RS256)
                    .compact();
            assertEquals(ApplyResult.REJECTED_INVALID_SIGNATURE, revocationStateService.applySignedRevocationJws(forgedManifest));

            // Legitimate manifest signed by offline REVOCATION_ROOT_KEY revokes vorix-compromised-k9
            String validSeq2 = Jwts.builder()
                    .header().keyId("rev-root-1").and()
                    .claim("manifestId", UUID.randomUUID().toString())
                    .claim("revocationSeq", 2L)
                    .claim("revokedKids", List.of("vorix-compromised-k9"))
                    .issuedAt(Date.from(Instant.now()))
                    .signWith(offlineRootKp.getPrivate(), Jwts.SIG.RS256)
                    .compact();
            assertEquals(ApplyResult.APPLIED, revocationStateService.applySignedRevocationJws(validSeq2));
            assertFalse(jwtService.isTokenValid(tokenFromCompromisedKey));

            // Duplicate seq=2 is idempotent
            assertEquals(ApplyResult.IDEMPOTENT_DUPLICATE, revocationStateService.applySignedRevocationJws(validSeq2));

            // Lower seq=1 rollback attempt MUST be rejected
            String rollbackSeq1 = Jwts.builder()
                    .header().keyId("rev-root-1").and()
                    .claim("manifestId", UUID.randomUUID().toString())
                    .claim("revocationSeq", 1L)
                    .claim("revokedKids", List.of())
                    .issuedAt(Date.from(Instant.now()))
                    .signWith(offlineRootKp.getPrivate(), Jwts.SIG.RS256)
                    .compact();
            assertEquals(ApplyResult.REJECTED_LOWER_SEQ, revocationStateService.applySignedRevocationJws(rollbackSeq1));
            assertTrue(revocationStateService.isRevoked("vorix-compromised-k9"));
        } finally {
            KeyPair cleanKp = kpg.generateKeyPair();
            keyRegistry.rotateActiveKey("vorix-clean-k3", (RSAPrivateKey) cleanKp.getPrivate(), (RSAPublicKey) cleanKp.getPublic());
        }
    }
}
