package com.vorix.gitservice.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.vorix.gitservice.exception.AuthorizationDependencyUnavailableException;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Synchronous, zero-cache, fail-closed (503) client to project-service internal authorization & lifecycle APIs (Q-A5, Q-A5b).
 */
@Slf4j
@Service
public class ProjectAuthorizationClient {

    public record AuthorizationDecision(boolean allowed, String projectStatus, long lifecycleVersion, String reasonCode) {
    }

    public record ProjectLifecycleState(Long projectId, String status, long lifecycleVersion) {
    }

    private final AuthTokenClient authTokenClient;
    private final RestClient restClient;

    @Value("${vorix.project-service.base-url:http://localhost:8082}")
    private String projectServiceBaseUrl;

    public ProjectAuthorizationClient(AuthTokenClient authTokenClient) {
        this.authTokenClient = authTokenClient;
        SimpleClientHttpRequestFactory rf = new SimpleClientHttpRequestFactory();
        rf.setConnectTimeout(2000);
        rf.setReadTimeout(3000);
        this.restClient = RestClient.builder().requestFactory(rf).build();
    }

    public AuthorizationDecision authorizeUserAction(
            String userAccessJwt,
            String userJwtJti,
            Long projectId,
            String action
    ) {
        String delegatedJwt = authTokenClient.exchangeForDelegatedToken(
                userAccessJwt,
                userJwtJti,
                "project-service",
                Set.of("internal:projects:authorize")
        );
        try {
            RestClient.RequestBodySpec spec = restClient.post()
                    .uri(projectServiceBaseUrl + "/internal/v1/projects/" + projectId + "/authorize")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + delegatedJwt)
                    .contentType(MediaType.APPLICATION_JSON);
            String corr = MDC.get("correlationId");
            if (corr != null && !corr.isBlank()) {
                spec = spec.header("X-Correlation-Id", corr);
            }
            JsonNode resp = spec.body(Map.of("action", action))
                    .retrieve()
                    .body(JsonNode.class);
            if (resp == null) {
                throw new AuthorizationDependencyUnavailableException("Empty authorization response from project-service");
            }
            return new AuthorizationDecision(
                    resp.path("allowed").asBoolean(false),
                    resp.path("projectStatus").asText("UNKNOWN"),
                    resp.path("lifecycleVersion").asLong(0L),
                    resp.path("reasonCode").asText("DENIED")
            );
        } catch (HttpClientErrorException.NotFound ex) {
            return new AuthorizationDecision(false, "DELETED", 0L, "PROJECT_NOT_FOUND");
        } catch (HttpClientErrorException ex) {
            if (ex.getStatusCode() == HttpStatus.FORBIDDEN || ex.getStatusCode() == HttpStatus.UNAUTHORIZED) {
                return new AuthorizationDecision(false, "UNKNOWN", 0L, "UNAUTHORIZED");
            }
            throw new AuthorizationDependencyUnavailableException("project-service authorization error: " + ex.getStatusCode(), ex);
        } catch (AuthorizationDependencyUnavailableException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new AuthorizationDependencyUnavailableException("project-service unreachable; failing closed", ex);
        }
    }

    public Optional<ProjectLifecycleState> getProjectLifecycleState(Long projectId) {
        String serviceJwt = authTokenClient.getServiceToken(
                "project-service",
                Set.of("internal:projects:lifecycle:read")
        );
        try {
            JsonNode resp = restClient.method(HttpMethod.GET)
                    .uri(projectServiceBaseUrl + "/internal/v1/projects/" + projectId + "/lifecycle-state")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + serviceJwt)
                    .retrieve()
                    .body(JsonNode.class);
            if (resp == null) {
                throw new AuthorizationDependencyUnavailableException("Empty lifecycle-state response from project-service");
            }
            return Optional.of(new ProjectLifecycleState(
                    resp.path("projectId").asLong(projectId),
                    resp.path("status").asText("UNKNOWN"),
                    resp.path("lifecycleVersion").asLong(0L)
            ));
        } catch (HttpClientErrorException.NotFound ex) {
            return Optional.empty();
        } catch (AuthorizationDependencyUnavailableException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new AuthorizationDependencyUnavailableException("project-service lifecycle-state unreachable; failing closed", ex);
        }
    }
}
