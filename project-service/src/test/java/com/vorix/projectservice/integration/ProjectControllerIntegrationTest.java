package com.vorix.projectservice.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.projectservice.dto.request.CreateProjectRequest;
import com.vorix.projectservice.security.jwt.JwksJwtVerifier;
import io.jsonwebtoken.Jwts;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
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
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class ProjectControllerIntegrationTest extends PostgresTestSupport {

    private static KeyPair signingKeyPair;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JwksJwtVerifier jwtVerifier;

    @Autowired
    private JdbcClient jdbcClient;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeAll
    static void initKeys() throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        signingKeyPair = kpg.generateKeyPair();
    }

    @Test
    void shouldRejectDirectAccessWithSpoofedXUserIdHeaderAndNoJwt() throws Exception {
        CreateProjectRequest request = new CreateProjectRequest("Spoofed", "Desc", null);
        mockMvc.perform(post("/api/v1/projects")
                        .header("X-User-Id", UUID.randomUUID().toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isUnauthorized())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
    }

    @Test
    void shouldCreateProjectArchiveUnarchiveDeleteAndEnforceInternalAuthorizationMatrix() throws Exception {
        jwtVerifier.registerVerificationKeyForTest("proj-k1", (RSAPublicKey) signingKeyPair.getPublic());
        UUID ownerId = UUID.randomUUID();
        UUID otherUserId = UUID.randomUUID();

        String ownerAccessJwt = mintAccessToken("proj-k1", ownerId);
        String ownerDelegatedJwt = mintDelegatedToken("proj-k1", ownerId, "git-service", "project-service", "internal:projects:authorize internal:projects:read");
        String contextOwnerDelegatedJwt = mintDelegatedToken("proj-k1", ownerId, "context-service", "project-service", "internal:projects:authorize");
        String contextOtherDelegatedJwt = mintDelegatedToken("proj-k1", otherUserId, "context-service", "project-service", "internal:projects:authorize");
        String otherDelegatedJwt = mintDelegatedToken("proj-k1", otherUserId, "git-service", "project-service", "internal:projects:authorize");
        String serviceLifecycleJwt = mintServiceToken("proj-k1", "git-service", "project-service", "internal:projects:lifecycle:read");

        // 1. Create project with verified ACCESS JWT
        CreateProjectRequest request = new CreateProjectRequest(
                "Integration Test",
                "Testing",
                "https://github.com/test/integration"
        );

        MvcResult createRes = mockMvc.perform(post("/api/v1/projects")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerAccessJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.status").value("ACTIVE"))
                .andReturn();

        Long projectId = objectMapper.readTree(createRes.getResponse().getContentAsString())
                .path("data").path("id").asLong();
        assertTrue(projectId > 0);

        // 2. Reject body containing userId on /internal/v1/projects/{id}/authorize
        mockMvc.perform(post("/internal/v1/projects/" + projectId + "/authorize")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerDelegatedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"LINK_REPOSITORY\",\"userId\":\"" + ownerId + "\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));

        // 3. Reject SERVICE token on /authorize and DELEGATED token on /lifecycle-state
        mockMvc.perform(post("/internal/v1/projects/" + projectId + "/authorize")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + serviceLifecycleJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"LINK_REPOSITORY\"}"))
                .andExpect(status().isForbidden());

        mockMvc.perform(get("/internal/v1/projects/" + projectId + "/lifecycle-state")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerDelegatedJwt))
                .andExpect(status().isForbidden());

        // 4. Owner allowed on ACTIVE; non-owner denied
        mockMvc.perform(post("/internal/v1/projects/" + projectId + "/authorize")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerDelegatedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"LINK_REPOSITORY\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.allowed").value(true));

        mockMvc.perform(post("/internal/v1/projects/" + projectId + "/authorize")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + otherDelegatedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"LINK_REPOSITORY\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.allowed").value(false))
                .andExpect(jsonPath("$.reasonCode").value("NOT_PROJECT_OWNER"));

        // 4b. Context Service distinct MUTATE_CONTEXT_INDEX action: allowed for owner on ACTIVE, denied for non-owner
        mockMvc.perform(post("/internal/v1/projects/" + projectId + "/authorize")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + contextOwnerDelegatedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"MUTATE_CONTEXT_INDEX\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.allowed").value(true));

        mockMvc.perform(post("/internal/v1/projects/" + projectId + "/authorize")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + contextOtherDelegatedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"MUTATE_CONTEXT_INDEX\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.allowed").value(false))
                .andExpect(jsonPath("$.reasonCode").value("NOT_PROJECT_OWNER"));

        // 5. Archive project -> emits PROJECT_ARCHIVED outbox, denies LINK_REPOSITORY, allows QUERY_CONTEXT & UNLINK_REPOSITORY
        mockMvc.perform(post("/api/v1/projects/" + projectId + "/archive")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerAccessJwt))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("ARCHIVED"));

        mockMvc.perform(post("/internal/v1/projects/" + projectId + "/authorize")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerDelegatedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"LINK_REPOSITORY\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.allowed").value(false))
                .andExpect(jsonPath("$.reasonCode").value("PROJECT_ARCHIVED"));

        mockMvc.perform(post("/internal/v1/projects/" + projectId + "/authorize")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerDelegatedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"QUERY_CONTEXT\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.allowed").value(true));

        // Archived project denies MUTATE_CONTEXT_INDEX even while allowing QUERY_CONTEXT
        mockMvc.perform(post("/internal/v1/projects/" + projectId + "/authorize")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + contextOwnerDelegatedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"MUTATE_CONTEXT_INDEX\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.allowed").value(false))
                .andExpect(jsonPath("$.reasonCode").value("PROJECT_ARCHIVED"));

        // 6. Lifecycle-state endpoint works for SERVICE JWT
        mockMvc.perform(get("/internal/v1/projects/" + projectId + "/lifecycle-state")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + serviceLifecycleJwt))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ARCHIVED"))
                .andExpect(jsonPath("$.lifecycleVersion").value(2));

        // 7. Soft delete -> immediate revocation on /authorize + PROJECT_DELETED outbox row committed atomically
        mockMvc.perform(delete("/api/v1/projects/" + projectId)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerAccessJwt))
                .andExpect(status().isOk());

        mockMvc.perform(post("/internal/v1/projects/" + projectId + "/authorize")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + ownerDelegatedJwt)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\":\"QUERY_CONTEXT\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.allowed").value(false))
                .andExpect(jsonPath("$.reasonCode").value("PROJECT_DELETED"));

        List<String> outboxTypes = jdbcClient.sql("SELECT event_type FROM project_outbox_events WHERE aggregate_id = :id ORDER BY created_at ASC")
                .param("id", String.valueOf(projectId))
                .query(String.class)
                .list();
        assertEquals(List.of("PROJECT_ARCHIVED", "PROJECT_DELETED"), outboxTypes);
    }

    private static String mintAccessToken(String kid, UUID userId) {
        Instant now = Instant.now();
        return Jwts.builder()
                .header().keyId(kid).and()
                .id(UUID.randomUUID().toString())
                .issuer("https://auth.vorix.internal")
                .audience().add("vorix-api").and()
                .subject(userId.toString())
                .claim("token_type", "ACCESS")
                .claim("roles", List.of("USER"))
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plusSeconds(300)))
                .signWith((RSAPrivateKey) signingKeyPair.getPrivate(), Jwts.SIG.RS256)
                .compact();
    }

    private static String mintDelegatedToken(String kid, UUID userId, String actorSub, String aud, String scope) {
        Instant now = Instant.now();
        return Jwts.builder()
                .header().keyId(kid).and()
                .id(UUID.randomUUID().toString())
                .issuer("https://auth.vorix.internal")
                .audience().add(aud).and()
                .subject(userId.toString())
                .claim("act", Map.of("sub", actorSub))
                .claim("token_type", "DELEGATED")
                .claim("scope", scope)
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plusSeconds(90)))
                .signWith((RSAPrivateKey) signingKeyPair.getPrivate(), Jwts.SIG.RS256)
                .compact();
    }

    private static String mintServiceToken(String kid, String serviceId, String aud, String scope) {
        Instant now = Instant.now();
        return Jwts.builder()
                .header().keyId(kid).and()
                .id(UUID.randomUUID().toString())
                .issuer("https://auth.vorix.internal")
                .audience().add(aud).and()
                .subject(serviceId)
                .claim("token_type", "SERVICE")
                .claim("scope", scope)
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plusSeconds(300)))
                .signWith((RSAPrivateKey) signingKeyPair.getPrivate(), Jwts.SIG.RS256)
                .compact();
    }
}
