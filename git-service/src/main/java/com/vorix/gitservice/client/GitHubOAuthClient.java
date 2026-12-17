package com.vorix.gitservice.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.vorix.gitservice.config.GitHubAppProperties;
import com.vorix.gitservice.service.github.GitHubJwtService;
import com.vorix.gitservice.service.github.InstallationTokenService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.*;

@Slf4j
@Component
@RequiredArgsConstructor
public class GitHubOAuthClient {

    public record GitHubUserProfile(Long id, String login) {
    }

    public record GitHubUserInstallation(Long id, Long accountId, String accountLogin, String accountType, String targetType) {
    }

    public record GitHubUserRepoPermission(
            Long githubRepositoryId,
            String owner,
            String name,
            String fullName,
            String defaultBranch,
            boolean isPrivate,
            String visibility,
            boolean archived,
            boolean disabled,
            String cloneUrl,
            String htmlUrl,
            String language,
            boolean admin,
            boolean maintain,
            boolean push,
            boolean triage,
            boolean pull
    ) {
        public boolean canLink() {
            return admin || maintain || push;
        }

        public String highestPermissionLevel() {
            if (admin) return "ADMIN";
            if (maintain) return "MAINTAIN";
            if (push) return "PUSH";
            if (triage) return "TRIAGE";
            return "PULL";
        }
    }

    private final GitHubAppProperties properties;
    private final GitHubJwtService gitHubJwtService;
    private final InstallationTokenService installationTokenService;
    private final RestClient apiClient = buildClient();

    private static RestClient buildClient() {
        SimpleClientHttpRequestFactory rf = new SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(5000);
        rf.setReadTimeout(15000);
        return RestClient.builder()
                .requestFactory(rf)
                .defaultHeader(HttpHeaders.ACCEPT, "application/vnd.github+json")
                .defaultHeader("X-GitHub-Api-Version", "2022-11-28")
                .build();
    }

    public String exchangeCodeForUserAccessToken(String code) {
        Map<String, String> body = Map.of(
                "client_id", properties.getClientId(),
                "client_secret", properties.getClientSecret(),
                "code", code
        );
        JsonNode resp = apiClient.post()
                .uri(properties.getOauthTokenUrl())
                .header(HttpHeaders.ACCEPT, MediaType.APPLICATION_JSON_VALUE)
                .contentType(MediaType.APPLICATION_JSON)
                .body(body)
                .retrieve()
                .body(JsonNode.class);
        if (resp == null || !resp.hasNonNull("access_token")) {
            throw new IllegalStateException("GitHub OAuth code exchange failed");
        }
        return resp.get("access_token").asText();
    }

    public GitHubUserProfile getAuthenticatedUser(String userAccessToken) {
        JsonNode node = apiClient.method(HttpMethod.GET)
                .uri("https://api.github.com/user")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + userAccessToken)
                .retrieve()
                .body(JsonNode.class);
        if (node == null || !node.hasNonNull("id")) {
            throw new IllegalStateException("Failed to fetch GitHub user profile");
        }
        return new GitHubUserProfile(node.get("id").asLong(), node.path("login").asText("unknown"));
    }

    public List<GitHubUserInstallation> getUserInstallations(String userAccessToken) {
        List<GitHubUserInstallation> result = new ArrayList<>();
        for (int page = 1; page <= 20; page++) {
            JsonNode root = apiClient.method(HttpMethod.GET)
                    .uri("https://api.github.com/user/installations?per_page=100&page=" + page)
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + userAccessToken)
                    .retrieve()
                    .body(JsonNode.class);
            JsonNode arr = root != null ? root.path("installations") : null;
            if (arr == null || !arr.isArray() || arr.isEmpty()) {
                break;
            }
            for (JsonNode n : arr) {
                JsonNode acc = n.path("account");
                result.add(new GitHubUserInstallation(
                        n.path("id").asLong(),
                        acc.path("id").asLong(),
                        acc.path("login").asText("unknown"),
                        acc.path("type").asText("User"),
                        n.path("target_type").asText(acc.path("type").asText("User"))
                ));
            }
            if (arr.size() < 100) {
                break;
            }
        }
        return result;
    }

    public List<GitHubUserRepoPermission> getUserInstallationRepositories(String userAccessToken, Long githubInstallationId) {
        List<GitHubUserRepoPermission> result = new ArrayList<>();
        for (int page = 1; page <= 50; page++) {
            JsonNode root = apiClient.method(HttpMethod.GET)
                    .uri("https://api.github.com/user/installations/" + githubInstallationId + "/repositories?per_page=100&page=" + page)
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + userAccessToken)
                    .retrieve()
                    .body(JsonNode.class);
            JsonNode arr = root != null ? root.path("repositories") : null;
            if (arr == null || !arr.isArray() || arr.isEmpty()) {
                break;
            }
            for (JsonNode r : arr) {
                result.add(parseRepoNode(r));
            }
            if (arr.size() < 100) {
                break;
            }
        }
        return result;
    }

    public GitHubUserInstallation getAppInstallationMetadata(Long githubInstallationId) {
        String appJwt = gitHubJwtService.generateJwt();
        JsonNode n = apiClient.method(HttpMethod.GET)
                .uri("https://api.github.com/app/installations/" + githubInstallationId)
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + appJwt)
                .retrieve()
                .body(JsonNode.class);
        if (n == null || !n.hasNonNull("id")) {
            throw new IllegalStateException("GitHub App installation not found: " + githubInstallationId);
        }
        JsonNode acc = n.path("account");
        return new GitHubUserInstallation(
                n.path("id").asLong(),
                acc.path("id").asLong(),
                acc.path("login").asText("unknown"),
                acc.path("type").asText("User"),
                n.path("target_type").asText(acc.path("type").asText("User"))
        );
    }

    public List<GitHubUserRepoPermission> listInstallationRepositories(Long githubInstallationId) {
        String token = installationTokenService.getAccessToken(githubInstallationId);
        List<GitHubUserRepoPermission> result = new ArrayList<>();
        for (int page = 1; page <= 50; page++) {
            JsonNode root = apiClient.method(HttpMethod.GET)
                    .uri("https://api.github.com/installation/repositories?per_page=100&page=" + page)
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                    .retrieve()
                    .body(JsonNode.class);
            JsonNode arr = root != null ? root.path("repositories") : null;
            if (arr == null || !arr.isArray() || arr.isEmpty()) {
                break;
            }
            for (JsonNode r : arr) {
                result.add(parseRepoNode(r));
            }
            if (arr.size() < 100) {
                break;
            }
        }
        return result;
    }

    private static GitHubUserRepoPermission parseRepoNode(JsonNode r) {
        JsonNode perms = r.path("permissions");
        return new GitHubUserRepoPermission(
                r.path("id").asLong(),
                r.path("owner").path("login").asText("unknown"),
                r.path("name").asText("unknown"),
                r.path("full_name").asText("unknown/unknown"),
                r.path("default_branch").asText("main"),
                r.path("private").asBoolean(false),
                r.path("visibility").asText("private"),
                r.path("archived").asBoolean(false),
                r.path("disabled").asBoolean(false),
                r.path("clone_url").asText(null),
                r.path("html_url").asText(null),
                r.path("language").asText(null),
                perms.path("admin").asBoolean(false),
                perms.path("maintain").asBoolean(false),
                perms.path("push").asBoolean(false),
                perms.path("triage").asBoolean(false),
                perms.path("pull").asBoolean(false)
        );
    }
}
