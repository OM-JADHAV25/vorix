package com.vorix.contextservice.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import com.vorix.contextservice.exception.AuthorizationDependencyUnavailableException;
import com.vorix.contextservice.security.authorization.RemoteProjectStatus;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import com.vorix.contextservice.security.jwt.VorixJwtPrincipal;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Synchronous, zero-cache, fail-closed client for Project Service internal authority APIs:
 * 1. POST /internal/v1/projects/{projectId}/authorize (DELEGATED JWT; never sends userId in body)
 * 2. GET  /internal/v1/projects/{projectId} (SERVICE JWT)
 * 3. GET  /internal/v1/projects/{projectId}/lifecycle-state (SERVICE JWT)
 */
@Slf4j
@Service
public class ProjectAuthorityClient {

    public static final String PROJECT_SERVICE_AUDIENCE = "project-service";
    public static final String SCOPE_AUTHORIZE = "internal:projects:authorize";
    public static final String SCOPE_READ = "internal:projects:read";
    public static final String SCOPE_LIFECYCLE_READ = "internal:projects:lifecycle:read";

    public enum ProjectAuthorityAction {
        QUERY_CONTEXT,
        MUTATE_CONTEXT_INDEX,
        READ_PROJECT
    }

    public record ProjectAuthorizationDecision(
            boolean allowed,
            boolean notFound,
            RemoteProjectStatus projectStatus,
            long lifecycleVersion,
            String reasonCode
    ) {
        public static ProjectAuthorizationDecision notFoundDecision() {
            return new ProjectAuthorizationDecision(false, true, RemoteProjectStatus.DELETED, 0L, "PROJECT_NOT_FOUND");
        }
    }

    public record InternalProjectMetadata(
            long projectId,
            UUID ownerId,
            String projectName,
            RemoteProjectStatus status,
            long lifecycleVersion
    ) {
    }

    public record ProjectLifecycleState(
            long projectId,
            RemoteProjectStatus status,
            long lifecycleVersion
    ) {
    }

    private final ContextSecurityProperties securityProperties;
    private final AuthTokenClient authTokenClient;
    private final ObjectMapper objectMapper;
    private final RestClient restClient;

    public ProjectAuthorityClient(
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

    public ProjectAuthorizationDecision authorizeUserAction(
            VorixJwtPrincipal accessPrincipal,
            long projectId,
            ProjectAuthorityAction action
    ) {
        SafeProjectIdValidator.requireValid(projectId);
        String delegatedJwt = authTokenClient.exchangeForDelegatedToken(
                accessPrincipal,
                PROJECT_SERVICE_AUDIENCE,
                Set.of(SCOPE_AUTHORIZE)
        );
        String baseUrl = securityProperties.getAuthority().getProjectServiceBaseUrl();
        try {
            String rawBody = objectMapper.writeValueAsString(Map.of("action", action.name()));
            String rawResp = restClient.post()
                    .uri(baseUrl + "/internal/v1/projects/{projectId}/authorize", projectId)
                    .headers(headers -> applyAuthAndCorrelation(headers, delegatedJwt))
                    .contentType(MediaType.APPLICATION_JSON)
                    .accept(MediaType.APPLICATION_JSON)
                    // CB01 Q-A5 invariant: NEVER send userId or user_id in request body
                    .body(rawBody)
                    .retrieve()
                    .body(String.class);

            JsonNode resp = parseJsonObject(rawResp, "authorize");
            if (!resp.has("allowed") || !resp.get("allowed").isBoolean()) {
                throw new AuthorizationDependencyUnavailableException("Malformed authorize response from project-service");
            }
            boolean allowed = resp.get("allowed").asBoolean();
            RemoteProjectStatus status = parseRequiredStatus(resp, "projectStatus");
            long lifecycleVersion = resp.path("lifecycleVersion").asLong(-1L);
            if (lifecycleVersion < 0L) {
                throw new AuthorizationDependencyUnavailableException("Invalid lifecycleVersion in project-service authorize response");
            }
            String reasonCode = resp.path("reasonCode").asText("");
            return new ProjectAuthorizationDecision(allowed, false, status, lifecycleVersion, reasonCode);
        } catch (HttpClientErrorException.NotFound ex) {
            return ProjectAuthorizationDecision.notFoundDecision();
        } catch (AuthorizationDependencyUnavailableException ex) {
            throw ex;
        } catch (Exception ex) {
            log.warn("project-service /authorize failed for projectId={} errorType={}",
                    projectId, ex.getClass().getSimpleName());
            throw new AuthorizationDependencyUnavailableException("project-service authorization check failed; failing closed");
        }
    }

    public Optional<InternalProjectMetadata> getProjectMetadata(long projectId) {
        SafeProjectIdValidator.requireValid(projectId);
        String serviceJwt = authTokenClient.getServiceToken(PROJECT_SERVICE_AUDIENCE, Set.of(SCOPE_READ));
        String baseUrl = securityProperties.getAuthority().getProjectServiceBaseUrl();
        try {
            String rawResp = restClient.get()
                    .uri(baseUrl + "/internal/v1/projects/{projectId}", projectId)
                    .headers(headers -> applyAuthAndCorrelation(headers, serviceJwt))
                    .accept(MediaType.APPLICATION_JSON)
                    .retrieve()
                    .body(String.class);
            JsonNode resp = parseJsonObject(rawResp, "project metadata");
            long returnedProjectId = requireMatchingProjectId(resp, projectId);
            UUID ownerId = parseRequiredUuid(resp, "ownerId");
            RemoteProjectStatus status = parseRequiredStatus(resp, "status");
            long lifecycleVersion = resp.path("lifecycleVersion").asLong(-1L);
            if (lifecycleVersion < 0L) {
                throw new AuthorizationDependencyUnavailableException("Invalid lifecycleVersion in project metadata");
            }
            String projectName = resp.path("projectName").asText("");
            return Optional.of(new InternalProjectMetadata(returnedProjectId, ownerId, projectName, status, lifecycleVersion));
        } catch (HttpClientErrorException.NotFound ex) {
            return Optional.empty();
        } catch (AuthorizationDependencyUnavailableException ex) {
            throw ex;
        } catch (Exception ex) {
            log.warn("project-service GET /projects/{} failed errorType={}", projectId, ex.getClass().getSimpleName());
            throw new AuthorizationDependencyUnavailableException("project-service metadata lookup failed; failing closed");
        }
    }

    public Optional<ProjectLifecycleState> getProjectLifecycleState(long projectId) {
        SafeProjectIdValidator.requireValid(projectId);
        String serviceJwt = authTokenClient.getServiceToken(PROJECT_SERVICE_AUDIENCE, Set.of(SCOPE_LIFECYCLE_READ));
        String baseUrl = securityProperties.getAuthority().getProjectServiceBaseUrl();
        try {
            String rawResp = restClient.get()
                    .uri(baseUrl + "/internal/v1/projects/{projectId}/lifecycle-state", projectId)
                    .headers(headers -> applyAuthAndCorrelation(headers, serviceJwt))
                    .accept(MediaType.APPLICATION_JSON)
                    .retrieve()
                    .body(String.class);
            JsonNode resp = parseJsonObject(rawResp, "lifecycle-state");
            long returnedProjectId = requireMatchingProjectId(resp, projectId);
            RemoteProjectStatus status = parseRequiredStatus(resp, "status");
            long lifecycleVersion = resp.path("lifecycleVersion").asLong(-1L);
            if (lifecycleVersion < 0L) {
                throw new AuthorizationDependencyUnavailableException("Invalid lifecycleVersion in lifecycle-state response");
            }
            return Optional.of(new ProjectLifecycleState(returnedProjectId, status, lifecycleVersion));
        } catch (HttpClientErrorException.NotFound ex) {
            return Optional.empty();
        } catch (AuthorizationDependencyUnavailableException ex) {
            throw ex;
        } catch (Exception ex) {
            log.warn("project-service GET /lifecycle-state failed for projectId={} errorType={}",
                    projectId, ex.getClass().getSimpleName());
            throw new AuthorizationDependencyUnavailableException("project-service lifecycle-state lookup failed; failing closed");
        }
    }

    private static long requireMatchingProjectId(JsonNode resp, long expectedProjectId) {
        JsonNode idNode = resp.get("projectId");
        if (idNode == null || !idNode.isIntegralNumber()) {
            throw new AuthorizationDependencyUnavailableException("Missing or non-numeric projectId in project-service response");
        }
        long returned = idNode.asLong();
        if (returned != expectedProjectId) {
            throw new AuthorizationDependencyUnavailableException("Mismatched projectId in project-service response");
        }
        return returned;
    }

    private static UUID parseRequiredUuid(JsonNode resp, String field) {
        JsonNode node = resp.get(field);
        if (node == null || !node.isTextual() || node.asText().isBlank()) {
            throw new AuthorizationDependencyUnavailableException("Missing " + field + " in project-service response");
        }
        try {
            return UUID.fromString(node.asText().trim());
        } catch (IllegalArgumentException ex) {
            throw new AuthorizationDependencyUnavailableException("Malformed UUID in project-service field " + field);
        }
    }

    private static RemoteProjectStatus parseRequiredStatus(JsonNode resp, String field) {
        JsonNode node = resp.get(field);
        if (node == null || !node.isTextual() || node.asText().isBlank()) {
            throw new AuthorizationDependencyUnavailableException("Missing " + field + " in project-service response");
        }
        try {
            return RemoteProjectStatus.valueOf(node.asText().trim());
        } catch (IllegalArgumentException ex) {
            throw new AuthorizationDependencyUnavailableException("Unsupported project status in project-service response");
        }
    }

    private JsonNode parseJsonObject(String rawResp, String operation) throws Exception {
        if (rawResp == null || rawResp.isBlank()) {
            throw new AuthorizationDependencyUnavailableException("Empty " + operation + " response from project-service");
        }
        JsonNode node = objectMapper.readTree(rawResp);
        if (node == null || !node.isObject()) {
            throw new AuthorizationDependencyUnavailableException("Malformed " + operation + " response from project-service");
        }
        return node;
    }

    private static void applyAuthAndCorrelation(HttpHeaders headers, String bearerJwt) {
        headers.set(HttpHeaders.AUTHORIZATION, "Bearer " + bearerJwt);
        String corr = MDC.get(CorrelationIdFilter.MDC_KEY);
        if (CorrelationIdFilter.isValid(corr)) {
            headers.set(CorrelationIdFilter.CORRELATION_HEADER, corr);
        }
    }
}
