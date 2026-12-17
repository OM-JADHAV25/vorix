package com.vorix.gitservice.integration;

import com.vorix.gitservice.client.GitHubOAuthClient;
import com.vorix.gitservice.client.GitHubOAuthClient.*;
import com.vorix.gitservice.client.ProjectAuthorizationClient;
import com.vorix.gitservice.client.ProjectAuthorizationClient.AuthorizationDecision;
import com.vorix.gitservice.config.GitHubAppProperties;
import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.GitHubInstallation;
import com.vorix.gitservice.domain.model.GitHubInstallationUser;
import com.vorix.gitservice.domain.repository.*;
import com.vorix.gitservice.exception.AuthorizationDependencyUnavailableException;
import com.vorix.gitservice.exception.LifecycleInvariantViolationException;
import com.vorix.gitservice.security.jwt.JwksJwtVerifier;
import com.vorix.gitservice.service.GitHubOAuthInstallationService;
import com.vorix.gitservice.service.event.ProjectDeletedConsumer;
import io.jsonwebtoken.Jwts;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class M3LifecycleAndSecurityIntegrationTest extends PostgresTestSupport {

    private static KeyPair signingKeyPair;

    @Autowired private MockMvc mockMvc;
    @Autowired private JwksJwtVerifier jwtVerifier;
    @Autowired private GitHubOAuthInstallationService oauthService;
    @Autowired private ConnectedRepositoryRepository repoRepository;
    @Autowired private GitHubInstallationRepository installationRepository;
    @Autowired private GitHubInstallationUserRepository installUserRepository;
    @Autowired private ProjectLifecycleStateJdbcRepository lifecycleStateRepository;
    @Autowired private ProjectDeletedConsumer projectDeletedConsumer;
    @Autowired private GitHubAppProperties gitHubAppProperties;

    @MockitoBean private GitHubOAuthClient oauthClient;
    @MockitoBean private ProjectAuthorizationClient projectAuthClient;

    @BeforeAll
    static void initKeys() throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        signingKeyPair = kpg.generateKeyPair();
    }

    @Test
    void shouldRejectUnauthenticatedDirectAccessWith401ProblemDetails() throws Exception {
        mockMvc.perform(get("/api/v1/git/projects/1/repositories")
                        .header("X-User-Id", UUID.randomUUID().toString()))
                .andExpect(status().isUnauthorized())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));

        mockMvc.perform(get("/internal/v1/projects/1/repositories/active-versions"))
                .andExpect(status().isUnauthorized())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
    }

    @Test
    void shouldEnforceOAuthSingleUseStateAntiIdorTtlConcurrentLinkingAndLifecycleConsumer() throws Exception {
        jwtVerifier.registerVerificationKeyForTest("git-k1", (RSAPublicKey) signingKeyPair.getPublic());
        UUID userA = UUID.randomUUID();
        UUID userB = UUID.randomUUID();
        String jwtA = mintAccessToken("git-k1", userA);
        String jwtB = mintAccessToken("git-k1", userB);

        long ghInstallId = 700_000L + Math.abs(UUID.randomUUID().getMostSignificantBits() % 100_000L);
        long repo1GhId = ghInstallId * 10 + 1;
        long repo2GhId = ghInstallId * 10 + 2;

        // 1. Initiate OAuth -> single-use state
        var init = oauthService.initiateInstallation(userA);
        assertNotNull(init.state());

        when(oauthClient.exchangeCodeForUserAccessToken("code-ok")).thenReturn("ghu_transient");
        when(oauthClient.getAuthenticatedUser("ghu_transient")).thenReturn(new GitHubUserProfile(9001L, "alice"));
        when(oauthClient.getUserInstallations("ghu_transient")).thenReturn(List.of(
                new GitHubUserInstallation(ghInstallId, 8001L, "vorix-org", "Organization", "Organization")
        ));
        // User A has push on repo1 (can_link=true), only pull on repo2 (can_link=false -> defeats intra-org IDOR!)
        when(oauthClient.getUserInstallationRepositories("ghu_transient", ghInstallId)).thenReturn(List.of(
                new GitHubUserRepoPermission(repo1GhId, "vorix-org", "repo1", "vorix-org/repo1", "main", true, "private", false, false, null, null, "Java", false, false, true, false, true),
                new GitHubUserRepoPermission(repo2GhId, "vorix-org", "repo2", "vorix-org/repo2", "main", true, "private", false, false, null, null, "Java", false, false, false, false, true)
        ));

        // Wrong user attempting to consume userA's state -> 403
        mockMvc.perform(post("/api/v1/git/github/installations/callback")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwtB)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"code\":\"code-ok\",\"state\":\"" + init.state() + "\",\"installationId\":" + ghInstallId + "}"))
                .andExpect(status().isForbidden());

        // Valid callback by userA succeeds
        mockMvc.perform(post("/api/v1/git/github/installations/callback")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwtA)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"code\":\"code-ok\",\"state\":\"" + init.state() + "\",\"installationId\":" + ghInstallId + "}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.accessibleRepositoriesCount").value(2))
                .andExpect(jsonPath("$.linkableRepositoriesCount").value(1));

        // Replay of same single-use state -> 403
        mockMvc.perform(post("/api/v1/git/github/installations/callback")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwtA)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"code\":\"code-ok\",\"state\":\"" + init.state() + "\",\"installationId\":" + ghInstallId + "}"))
                .andExpect(status().isForbidden());

        ConnectedRepository repo1 = repoRepository.findByGithubRepositoryId(repo1GhId).orElseThrow();
        ConnectedRepository repo2 = repoRepository.findByGithubRepositoryId(repo2GhId).orElseThrow();
        assertNull(repo1.getProjectId());
        assertEquals(0L, repo1.getLinkVersion());

        when(projectAuthClient.authorizeUserAction(anyString(), any(), anyLong(), anyString()))
                .thenReturn(new AuthorizationDecision(true, "ACTIVE", 1L, "ALLOWED"));

        // 2. Intra-org IDOR attempt on repo2 (pull-only permission) -> 403
        mockMvc.perform(post("/api/v1/git/projects/101/repositories/link")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwtA)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"repositoryId\":\"" + repo2.getId() + "\"}"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("INSUFFICIENT_GITHUB_REPOSITORY_PERMISSION"));

        // 3. Concurrent cross-project link race on repo1 (Project 101 vs Project 102) -> exactly 1 succeeds, 1 gets 409
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CyclicBarrier barrier = new CyclicBarrier(2);
        try {
            Future<Integer> f1 = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return mockMvc.perform(post("/api/v1/git/projects/101/repositories/link")
                                .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwtA)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"repositoryId\":\"" + repo1.getId() + "\"}"))
                        .andReturn().getResponse().getStatus();
            });
            Future<Integer> f2 = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return mockMvc.perform(post("/api/v1/git/projects/102/repositories/link")
                                .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwtA)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content("{\"repositoryId\":\"" + repo1.getId() + "\"}"))
                        .andReturn().getResponse().getStatus();
            });
            List<Integer> statuses = List.of(f1.get(15, TimeUnit.SECONDS), f2.get(15, TimeUnit.SECONDS));
            assertTrue(statuses.contains(200), "Expected one concurrent link to succeed (200), got " + statuses);
            assertTrue(statuses.contains(409), "Expected one concurrent link to conflict (409), got " + statuses);
        } finally {
            pool.shutdownNow();
        }

        ConnectedRepository afterLink = repoRepository.findById(repo1.getId()).orElseThrow();
        Long winningProjectId = afterLink.getProjectId();
        assertNotNull(winningProjectId);
        assertEquals(1L, afterLink.getLinkVersion());

        // 4. Same-project repeat link is idempotent (200 OK, linkVersion unchanged = 1)
        mockMvc.perform(post("/api/v1/git/projects/" + winningProjectId + "/repositories/link")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwtA)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"repositoryId\":\"" + repo1.getId() + "\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.linkVersion").value(1))
                .andExpect(jsonPath("$.idempotentNoOp").value(true));

        // 5. Q-D2 Lifecycle Consumer: PROJECT_ARCHIVED preserves link, PROJECT_DELETED unlinks & increments linkVersion
        String archivedMsg = """
                {
                  "eventId": "%s",
                  "eventType": "PROJECT_ARCHIVED",
                  "eventVersion": "2.0",
                  "idempotencyKey": "PROJECT_ARCHIVED:project:%d:v:2",
                  "payload": { "projectId": %d, "projectLifecycleVersion": 2 }
                }
                """.formatted(UUID.randomUUID(), winningProjectId, winningProjectId);
        projectDeletedConsumer.processProjectLifecycleMessage(archivedMsg);
        assertEquals(winningProjectId, repoRepository.findById(repo1.getId()).orElseThrow().getProjectId());

        // Equal-version conflicting status -> LifecycleInvariantViolationException
        String conflictingV2Msg = """
                {
                  "eventId": "%s",
                  "eventType": "PROJECT_DELETED",
                  "eventVersion": "2.0",
                  "idempotencyKey": "PROJECT_DELETED:project:%d:v:2-conflict",
                  "payload": { "projectId": %d, "projectLifecycleVersion": 2, "deletionType": "SOFT" }
                }
                """.formatted(UUID.randomUUID(), winningProjectId, winningProjectId);
        assertThrows(LifecycleInvariantViolationException.class,
                () -> projectDeletedConsumer.processProjectLifecycleMessage(conflictingV2Msg));

        // PROJECT_DELETED (v=3) unlinks repo1 (linkVersion -> 2)
        String deletedV3Msg = """
                {
                  "eventId": "%s",
                  "eventType": "PROJECT_DELETED",
                  "eventVersion": "2.0",
                  "idempotencyKey": "PROJECT_DELETED:project:%d:v:3",
                  "payload": { "projectId": %d, "projectLifecycleVersion": 3, "deletionType": "SOFT" }
                }
                """.formatted(UUID.randomUUID(), winningProjectId, winningProjectId);
        projectDeletedConsumer.processProjectLifecycleMessage(deletedV3Msg);
        ConnectedRepository afterProjectDelete = repoRepository.findById(repo1.getId()).orElseThrow();
        assertNull(afterProjectDelete.getProjectId());
        assertEquals(2L, afterProjectDelete.getLinkVersion());

        // Stale older PROJECT_UNARCHIVED (v=1) rejected cleanly; project stays SOFT_DELETED
        String staleV1Msg = """
                {
                  "eventId": "%s",
                  "eventType": "PROJECT_UNARCHIVED",
                  "eventVersion": "2.0",
                  "idempotencyKey": "PROJECT_UNARCHIVED:project:%d:v:1",
                  "payload": { "projectId": %d, "projectLifecycleVersion": 1 }
                }
                """.formatted(UUID.randomUUID(), winningProjectId, winningProjectId);
        projectDeletedConsumer.processProjectLifecycleMessage(staleV1Msg);
        assertEquals("SOFT_DELETED", lifecycleStateRepository.findByProjectId(winningProjectId).orElseThrow().status());

        // 6. Fail-closed 503 when project-service authorization authority is unavailable
        when(projectAuthClient.authorizeUserAction(anyString(), any(), eq(999L), anyString()))
                .thenThrow(new AuthorizationDependencyUnavailableException("project-service down"));
        mockMvc.perform(post("/api/v1/git/projects/999/repositories/link")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwtA)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"repositoryId\":\"" + repo1.getId() + "\"}"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("AUTHORIZATION_DEPENDENCY_UNAVAILABLE"));

        // 7. Expired org verification TTL -> 403 GITHUB_REVERIFICATION_REQUIRED
        GitHubInstallation inst = installationRepository.findByGithubInstallationId(ghInstallId).orElseThrow();
        GitHubInstallationUser binding = installUserRepository.findByUserIdAndInstallation_Id(userA, inst.getId()).orElseThrow();
        binding.setVerifiedAt(Instant.now().minusSeconds(gitHubAppProperties.getOrgVerificationTtl().toSeconds() + 3600));
        installUserRepository.save(binding);

        when(projectAuthClient.authorizeUserAction(anyString(), any(), eq(105L), anyString()))
                .thenReturn(new AuthorizationDecision(true, "ACTIVE", 1L, "ALLOWED"));
        mockMvc.perform(post("/api/v1/git/projects/105/repositories/link")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwtA)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"repositoryId\":\"" + repo1.getId() + "\"}"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("GITHUB_REVERIFICATION_REQUIRED"));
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
}
