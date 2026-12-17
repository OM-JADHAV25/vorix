package com.vorix.gitservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.client.GitHubClient;
import com.vorix.gitservice.config.GitHubAppProperties;
import com.vorix.gitservice.config.JacksonConfig;
import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.GitHubInstallation;
import com.vorix.gitservice.domain.validation.SafeProjectIdValidator;
import com.vorix.gitservice.dto.github.checks.CheckRunResponse;
import com.vorix.gitservice.dto.github.checks.UpdateCheckRunRequest;
import com.vorix.gitservice.dto.github.content.GitHubContentResponse;
import com.vorix.gitservice.dto.github.webhook.PullRequestWebhookPayload;
import com.vorix.gitservice.mapper.GitHubContentMapper;
import com.vorix.gitservice.processor.impl.PushProcessorImpl;
import com.vorix.gitservice.security.impl.PrivateKeyLoaderImpl;
import com.vorix.gitservice.service.ConnectedRepositoryService;
import com.vorix.gitservice.service.analysis.AnalysisContextBuilder;
import com.vorix.gitservice.service.analysis.AnalysisRequestService;
import com.vorix.gitservice.service.github.InstallationTokenService;
import com.vorix.gitservice.service.github.impl.GitHubApiGatewayImpl;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class M1DefectAndIdentityUnitTest {

    @Test
    void shouldEnforceSafeIntegerProjectIdCeiling() {
        assertDoesNotThrow(() -> SafeProjectIdValidator.requireValid(1L));
        assertDoesNotThrow(() -> SafeProjectIdValidator.requireValid(9_007_199_254_740_991L));
        assertThrows(IllegalArgumentException.class, () -> SafeProjectIdValidator.requireValid(null));
        assertThrows(IllegalArgumentException.class, () -> SafeProjectIdValidator.requireValid(0L));
        assertThrows(IllegalArgumentException.class, () -> SafeProjectIdValidator.requireValid(-5L));
        assertThrows(IllegalArgumentException.class, () -> SafeProjectIdValidator.requireValid(9_007_199_254_740_992L));
    }

    @Test
    void shouldDecodeMimeMultilineBase64FromGitHub() {
        GitHubContentMapper mapper = new GitHubContentMapper();
        String original = "public class HelloVorix {\n    public static void main(String[] args) {}\n}\n";
        String mimeEncoded = Base64.getMimeEncoder(20, new byte[]{'\n'})
                .encodeToString(original.getBytes(StandardCharsets.UTF_8));
        GitHubContentResponse response = new GitHubContentResponse("HelloVorix.java", "src/HelloVorix.java", "sha123", mimeEncoded, "base64", null);

        assertEquals(original, mapper.toDomain(response).content());
    }

    @Test
    void shouldDeserializePullRequestWebhookWithSnakeCaseAndUnknownProperties() throws Exception {
        ObjectMapper mapper = new JacksonConfig().objectMapper();
        String json = """
                {
                  "action": "opened",
                  "number": 77,
                  "unknown_top_level": "ignored",
                  "pull_request": {
                    "id": 999,
                    "title": "Fix CB01",
                    "state": "open",
                    "extra_nested": true,
                    "head": { "ref": "feat/cb01", "sha": "headsha123", "extra": 1 },
                    "base": { "ref": "main", "sha": "basesha123" }
                  },
                  "repository": {
                    "id": 12345,
                    "name": "vorix",
                    "full_name": "vorix-org/vorix",
                    "owner": { "login": "vorix-org", "id": 55 }
                  },
                  "installation": { "id": 888, "node_id": "MDIz" }
                }
                """;
        PullRequestWebhookPayload payload = mapper.readValue(json, PullRequestWebhookPayload.class);
        assertNotNull(payload.pullRequest());
        assertEquals("headsha123", payload.pullRequest().head().sha());
        assertEquals("basesha123", payload.pullRequest().base().sha());
        assertEquals("vorix-org/vorix", payload.repository().fullName());
    }

    @Test
    void shouldUsePatchForUpdateCheckRun() {
        GitHubClient client = mock(GitHubClient.class);
        InstallationTokenService tokenService = mock(InstallationTokenService.class);
        when(tokenService.getAccessToken(10L)).thenReturn("ghs_token");
        GitHubApiGatewayImpl gateway = new GitHubApiGatewayImpl(client, tokenService);

        UpdateCheckRunRequest req = new UpdateCheckRunRequest("completed", "success", "2026-12-15T12:00:00Z", null);
        gateway.updateCheckRun(10L, "vorix", "repo", 55L, req);

        verify(client).patch(eq("/repos/vorix/repo/check-runs/55"), eq("ghs_token"), eq(req), eq(CheckRunResponse.class));
        verify(client, never()).post(anyString(), anyString(), any(), any());
    }

    @Test
    void shouldRejectClasspathPrivateKeyAndLoadInlinePem() throws Exception {
        GitHubAppProperties props = new GitHubAppProperties();
        props.setPrivateKeyPath("classpath:github/private-key.pem");
        PrivateKeyLoaderImpl loader = new PrivateKeyLoaderImpl(props);
        assertThrows(IllegalStateException.class, loader::loadPrivateKey);

        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        KeyPair kp = kpg.generateKeyPair();
        String pem = "-----BEGIN PRIVATE KEY-----\n"
                + Base64.getMimeEncoder(64, new byte[]{'\n'}).encodeToString(kp.getPrivate().getEncoded())
                + "\n-----END PRIVATE KEY-----";

        props.setPrivateKeyPath("");
        props.setPrivateKeyPem(pem);
        assertNotNull(loader.loadPrivateKey());
    }

    @Test
    void shouldSkipPushWebhookWhenRepositoryIsUnlinkedOrInactive() {
        ObjectMapper mapper = new JacksonConfig().objectMapper();
        ConnectedRepositoryService repoService = mock(ConnectedRepositoryService.class);
        AnalysisContextBuilder builder = mock(AnalysisContextBuilder.class);
        AnalysisRequestService requestService = mock(AnalysisRequestService.class);

        GitHubInstallation activeInstall = GitHubInstallation.builder().active(true).build();
        ConnectedRepository unlinkedRepo = ConnectedRepository.builder()
                .id(UUID.randomUUID())
                .projectId(null)
                .isActive(true)
                .fullName("vorix/repo")
                .installation(activeInstall)
                .build();
        when(repoService.findConnectedRepository(100L, 200L)).thenReturn(Optional.of(unlinkedRepo));

        PushProcessorImpl processor = new PushProcessorImpl(mapper, repoService, builder, requestService, null);
        String json = """
                {
                  "ref": "refs/heads/main",
                  "before": "aaa",
                  "after": "bbb",
                  "installation": { "id": 100 },
                  "repository": { "id": 200, "name": "repo", "full_name": "vorix/repo", "owner": { "login": "vorix" } }
                }
                """;
        processor.process(json);

        verifyNoInteractions(builder, requestService);
    }
}
