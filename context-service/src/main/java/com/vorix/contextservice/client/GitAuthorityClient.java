package com.vorix.contextservice.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import com.vorix.contextservice.exception.AuthorizationDependencyUnavailableException;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Synchronous, zero-cache, fail-closed client for Git Service live active-versions authority:
 * GET /internal/v1/projects/{projectId}/repositories/active-versions (SERVICE JWT).
 */
@Slf4j
@Service
public class GitAuthorityClient {

    public static final String GIT_SERVICE_AUDIENCE = "git-service";
    public static final String SCOPE_GIT_CONTENT_READ = "internal:git:content:read";

    private final ContextSecurityProperties securityProperties;
    private final AuthTokenClient authTokenClient;
    private final ObjectMapper objectMapper;
    private final RestClient restClient;

    public GitAuthorityClient(
            ContextSecurityProperties securityProperties,
            AuthTokenClient authTokenClient
    ) {
        this.securityProperties = securityProperties;
        this.authTokenClient = authTokenClient;
        this.objectMapper = new ObjectMapper();
        HttpClient jdkClient = HttpClient.newBuilder()
                .connectTimeout(securityProperties.getAuthority().getConnectTimeout())
                .build();
        JdkClientHttpRequestFactory rf = new JdkClientHttpRequestFactory(jdkClient);
        rf.setReadTimeout(securityProperties.getAuthority().getReadTimeout());
        this.restClient = RestClient.builder().requestFactory(rf).build();
    }

    public Map<UUID, Long> getActiveRepositoryVersions(long projectId) {
        SafeProjectIdValidator.requireValid(projectId);
        String serviceJwt = authTokenClient.getServiceToken(GIT_SERVICE_AUDIENCE, Set.of(SCOPE_GIT_CONTENT_READ));
        String baseUrl = securityProperties.getAuthority().getGitServiceBaseUrl();

        try {
            RestClient.RequestHeadersSpec<?> spec = restClient.get()
                    .uri(baseUrl + "/internal/v1/projects/{projectId}/repositories/active-versions", projectId)
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + serviceJwt)
                    .accept(MediaType.APPLICATION_JSON);

            String corr = MDC.get(CorrelationIdFilter.MDC_KEY);
            if (CorrelationIdFilter.isValid(corr)) {
                spec = spec.header(CorrelationIdFilter.CORRELATION_HEADER, corr);
            }

            String rawResp = spec.retrieve().body(String.class);
            if (rawResp == null || rawResp.isBlank()) {
                throw new AuthorizationDependencyUnavailableException("Empty active-versions response from git-service");
            }
            JsonNode resp = objectMapper.readTree(rawResp);
            if (resp == null || !resp.isObject()) {
                throw new AuthorizationDependencyUnavailableException("Empty active-versions response from git-service");
            }
            JsonNode returnedId = resp.get("projectId");
            if (returnedId == null || !returnedId.isIntegralNumber() || returnedId.asLong() != projectId) {
                throw new AuthorizationDependencyUnavailableException("Mismatched or missing projectId in git-service active-versions response");
            }
            JsonNode reposNode = resp.get("repositories");
            if (reposNode == null || !reposNode.isArray()) {
                throw new AuthorizationDependencyUnavailableException("Malformed repositories array in git-service active-versions response");
            }

            Map<UUID, Long> activeVersions = new LinkedHashMap<>();
            for (JsonNode entry : reposNode) {
                if (!entry.isObject()) {
                    throw new AuthorizationDependencyUnavailableException("Malformed repository entry in git-service response");
                }
                JsonNode repoIdNode = entry.get("repositoryId");
                JsonNode linkVersionNode = entry.get("linkVersion");
                if (repoIdNode == null || !repoIdNode.isTextual() || linkVersionNode == null || !linkVersionNode.isIntegralNumber()) {
                    throw new AuthorizationDependencyUnavailableException("Missing repositoryId or linkVersion in git-service response");
                }
                UUID repositoryId;
                try {
                    repositoryId = UUID.fromString(repoIdNode.asText().trim());
                } catch (IllegalArgumentException ex) {
                    throw new AuthorizationDependencyUnavailableException("Invalid repositoryId UUID in git-service response");
                }
                long linkVersion = linkVersionNode.asLong();
                if (linkVersion < 1L) {
                    throw new AuthorizationDependencyUnavailableException("Invalid non-positive linkVersion in git-service response");
                }
                Long previous = activeVersions.putIfAbsent(repositoryId, linkVersion);
                if (previous != null && !previous.equals(linkVersion)) {
                    throw new AuthorizationDependencyUnavailableException("Conflicting duplicate repositoryId linkVersion in git-service response");
                }
            }
            return Collections.unmodifiableMap(activeVersions);
        } catch (AuthorizationDependencyUnavailableException ex) {
            throw ex;
        } catch (Exception ex) {
            log.warn("git-service active-versions lookup failed for projectId={} errorType={}",
                    projectId, ex.getClass().getSimpleName());
            throw new AuthorizationDependencyUnavailableException("git-service active-versions authority unavailable; failing closed");
        }
    }
}
