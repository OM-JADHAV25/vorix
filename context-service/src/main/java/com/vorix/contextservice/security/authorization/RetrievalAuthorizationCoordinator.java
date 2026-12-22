package com.vorix.contextservice.security.authorization;

import com.vorix.contextservice.client.GitAuthorityClient;
import com.vorix.contextservice.client.ProjectAuthorityClient;
import com.vorix.contextservice.client.ProjectAuthorityClient.InternalProjectMetadata;
import com.vorix.contextservice.client.ProjectAuthorityClient.ProjectAuthorityAction;
import com.vorix.contextservice.client.ProjectAuthorityClient.ProjectAuthorizationDecision;
import com.vorix.contextservice.client.ProjectAuthorityClient.ProjectLifecycleState;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;
import com.vorix.contextservice.exception.AuthorizationDependencyUnavailableException;
import com.vorix.contextservice.exception.VorixProblemException;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository;
import com.vorix.contextservice.security.jwt.VorixJwtAuthenticationFilter;
import com.vorix.contextservice.security.jwt.VorixJwtPrincipal;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Q-F4 Retrieval Authorization Coordinator implementing CB01 Guarantee A (T_verify).
 *
 * Enforces synchronous, zero-cache, fail-closed verification across all three caller paths:
 * - Path A: External interactive user (ACCESS JWT -> RFC 8693 exchange -> Project /authorize + Git /active-versions)
 * - Path B: Internal interactive Agent call (DELEGATED JWT -> SERVICE GET /projects/{id} owner check + Git /active-versions)
 * - Path C: Internal autonomous service call (SERVICE JWT -> SERVICE GET /lifecycle-state + Git /active-versions)
 *
 * Explicitly preserves CB01 Guarantee A without claiming Guarantee B (aborting in-flight bytes after T_verify).
 */
@Slf4j
@Service
public class RetrievalAuthorizationCoordinator {

    private final ContextSecurityProperties securityProperties;
    private final ProjectAuthorityClient projectAuthorityClient;
    private final GitAuthorityClient gitAuthorityClient;
    private final ContextFoundationJdbcRepository foundationRepository;
    private final MeterRegistry meterRegistry;

    public RetrievalAuthorizationCoordinator(
            ContextSecurityProperties securityProperties,
            ProjectAuthorityClient projectAuthorityClient,
            GitAuthorityClient gitAuthorityClient,
            ContextFoundationJdbcRepository foundationRepository,
            MeterRegistry meterRegistry
    ) {
        this.securityProperties = securityProperties;
        this.projectAuthorityClient = projectAuthorityClient;
        this.gitAuthorityClient = gitAuthorityClient;
        this.foundationRepository = foundationRepository;
        this.meterRegistry = meterRegistry;
    }

    /**
     * Authorizes a project-level scope (with optional requested repository filter).
     * When requestedRepositoryIds is non-null, strictly intersects with live active versions and
     * NEVER widens to all repositories.
     */
    public VerifiedProjectScope authorizeProjectScope(
            VorixJwtPrincipal principal,
            long projectId,
            Collection<UUID> requestedRepositoryIds,
            ContextAuthorizationIntent intent
    ) {
        Objects.requireNonNull(intent, "intent must not be null");
        if (principal == null) {
            throw VorixProblemException.invalidToken("Authenticated JWT principal is required.");
        }
        SafeProjectIdValidator.requireValid(projectId);

        Timer.Sample sample = Timer.start(meterRegistry);
        String outcome = "ERROR";
        try {
            RemoteProjectStatus verifiedStatus;
            if (principal.isAccessToken()) {
                verifiedStatus = verifyPathAExternalAccess(principal, projectId, intent);
            } else if (principal.isDelegatedToken()) {
                verifiedStatus = verifyPathBInternalDelegated(principal, projectId, intent);
            } else if (principal.isServiceToken()) {
                verifiedStatus = verifyPathCInternalService(principal, projectId, intent);
            } else {
                throw VorixProblemException.invalidCaller("Unsupported token type for context authorization.");
            }

            // Verify local project lifecycle tombstone state synchronously
            enforceLocalProjectNotTombstoned(projectId);

            // Live authoritative repository & linkVersion check via Git Service (zero cache)
            Map<UUID, Long> liveActiveVersions = gitAuthorityClient.getActiveRepositoryVersions(projectId);
            Map<UUID, Long> authorizedRepos = intersectRepositories(liveActiveVersions, requestedRepositoryIds);

            outcome = "AUTHORIZED";
            return new VerifiedProjectScope(projectId, verifiedStatus, authorizedRepos);
        } catch (VorixProblemException ex) {
            outcome = ex.getStatus().value() == 404 ? "NOT_FOUND" : "DENIED";
            throw ex;
        } catch (AuthorizationDependencyUnavailableException ex) {
            outcome = "DEPENDENCY_UNAVAILABLE";
            throw ex;
        } finally {
            sample.stop(Timer.builder("vorix.context.authorization.t_verify.duration")
                    .tag("token_type", principal.tokenType() != null ? principal.tokenType() : "UNKNOWN")
                    .tag("intent", intent.name())
                    .tag("outcome", outcome)
                    .register(meterRegistry));
        }
    }

    /**
     * Authorizes a single-repository operation and throws 404 PROJECT_OR_REPOSITORY_NOT_FOUND
     * if the requested repository is not in the live authorized active-versions set.
     */
    public VerifiedProjectScope authorizeSingleRepository(
            VorixJwtPrincipal principal,
            long projectId,
            UUID repositoryId,
            ContextAuthorizationIntent intent
    ) {
        if (repositoryId == null) {
            throw VorixProblemException.invalidRequest("repositoryId is required.");
        }
        VerifiedProjectScope scope = authorizeProjectScope(principal, projectId, List.of(repositoryId), intent);
        if (!scope.authorizedRepoLinkVersions().containsKey(repositoryId)) {
            throw VorixProblemException.projectOrRepositoryNotFound();
        }
        return scope;
    }

    private RemoteProjectStatus verifyPathAExternalAccess(
            VorixJwtPrincipal principal,
            long projectId,
            ContextAuthorizationIntent intent
    ) {
        if (!principal.hasAudience(securityProperties.getJwt().getAccessAudience())) {
            throw VorixProblemException.invalidCaller("ACCESS token audience is not authorized.");
        }
        try {
            principal.userId();
        } catch (IllegalArgumentException ex) {
            throw VorixProblemException.invalidToken("ACCESS token subject must be a valid UUID.");
        }

        ProjectAuthorityAction requiredAction = (intent == ContextAuthorizationIntent.MUTATE_INDEX)
                ? ProjectAuthorityAction.MUTATE_CONTEXT_INDEX
                : ProjectAuthorityAction.QUERY_CONTEXT;
        ProjectAuthorizationDecision decision = projectAuthorityClient.authorizeUserAction(
                principal, projectId, requiredAction
        );
        if (decision.notFound() || decision.projectStatus() == RemoteProjectStatus.DELETED) {
            throw VorixProblemException.projectOrRepositoryNotFound();
        }
        if (!decision.allowed()) {
            throw VorixProblemException.projectAccessDenied("Access to the requested project is denied.");
        }
        if (intent == ContextAuthorizationIntent.MUTATE_INDEX
                && decision.projectStatus() != RemoteProjectStatus.ACTIVE
                && decision.projectStatus() != RemoteProjectStatus.ANALYZING) {
            throw VorixProblemException.projectAccessDenied("Mutating operations are only permitted on ACTIVE or ANALYZING projects.");
        }
        return decision.projectStatus();
    }

    private RemoteProjectStatus verifyPathBInternalDelegated(
            VorixJwtPrincipal principal,
            long projectId,
            ContextAuthorizationIntent intent
    ) {
        if (!principal.hasAudience(securityProperties.getJwt().getServiceAudience())) {
            throw VorixProblemException.invalidCaller("DELEGATED token audience is not authorized for context-service.");
        }
        if (principal.actorSub() == null
                || !securityProperties.getAuthority().getAllowedDelegatedActors().contains(principal.actorSub())) {
            throw VorixProblemException.invalidCaller("DELEGATED token actor is not allowlisted.");
        }
        String requiredScope = (intent == ContextAuthorizationIntent.MUTATE_INDEX)
                ? VorixJwtAuthenticationFilter.INTERNAL_CONTEXT_MUTATE_SCOPE
                : VorixJwtAuthenticationFilter.INTERNAL_CONTEXT_READ_SCOPE;
        if (!principal.hasScope(requiredScope)) {
            throw VorixProblemException.insufficientScope("Required scope " + requiredScope + " is missing.");
        }

        UUID authenticatedUserId;
        try {
            authenticatedUserId = principal.userId();
        } catch (IllegalArgumentException ex) {
            throw VorixProblemException.invalidToken("DELEGATED token subject must be a valid UUID.");
        }

        // Never exchange DELEGATED -> DELEGATED; verify ownership via SERVICE-authenticated GET /projects/{id}
        Optional<InternalProjectMetadata> metadataOpt = projectAuthorityClient.getProjectMetadata(projectId);
        if (metadataOpt.isEmpty()) {
            throw VorixProblemException.projectOrRepositoryNotFound();
        }
        InternalProjectMetadata metadata = metadataOpt.get();
        if (!metadata.ownerId().equals(authenticatedUserId)) {
            throw VorixProblemException.projectAccessDenied("Access to the requested project is denied.");
        }
        if (metadata.status() == RemoteProjectStatus.DELETED) {
            throw VorixProblemException.projectOrRepositoryNotFound();
        }
        if (intent == ContextAuthorizationIntent.MUTATE_INDEX
                && metadata.status() != RemoteProjectStatus.ACTIVE
                && metadata.status() != RemoteProjectStatus.ANALYZING) {
            throw VorixProblemException.projectAccessDenied("Mutating operations are only permitted on ACTIVE or ANALYZING projects.");
        }
        return metadata.status();
    }

    private RemoteProjectStatus verifyPathCInternalService(
            VorixJwtPrincipal principal,
            long projectId,
            ContextAuthorizationIntent intent
    ) {
        if (!principal.hasAudience(securityProperties.getJwt().getServiceAudience())) {
            throw VorixProblemException.invalidCaller("SERVICE token audience is not authorized for context-service.");
        }
        if (!securityProperties.getAuthority().getAllowedServiceCallers().contains(principal.subject())) {
            throw VorixProblemException.invalidCaller("SERVICE caller is not allowlisted for context-service.");
        }
        if (principal.actorSub() != null) {
            throw VorixProblemException.invalidCaller("SERVICE token must not carry an actor identity.");
        }
        if (intent == ContextAuthorizationIntent.MUTATE_INDEX) {
            throw VorixProblemException.invalidCaller("Autonomous SERVICE principals cannot invoke mutating user reindex operations.");
        }
        if (!principal.hasScope(VorixJwtAuthenticationFilter.INTERNAL_CONTEXT_READ_SCOPE)) {
            throw VorixProblemException.insufficientScope("Required scope internal:context:read is missing.");
        }

        Optional<ProjectLifecycleState> lifecycleOpt = projectAuthorityClient.getProjectLifecycleState(projectId);
        if (lifecycleOpt.isEmpty()) {
            throw VorixProblemException.projectOrRepositoryNotFound();
        }
        ProjectLifecycleState lifecycle = lifecycleOpt.get();
        if (lifecycle.status() == RemoteProjectStatus.DELETED) {
            throw VorixProblemException.projectOrRepositoryNotFound();
        }
        if (lifecycle.status() != RemoteProjectStatus.ACTIVE && lifecycle.status() != RemoteProjectStatus.ANALYZING) {
            throw VorixProblemException.projectAccessDenied("Autonomous service access is only permitted on ACTIVE or ANALYZING projects.");
        }
        return lifecycle.status();
    }

    private void enforceLocalProjectNotTombstoned(long projectId) {
        Optional<ProjectLifecycleStatus> localStatus;
        try {
            localStatus = foundationRepository.findProjectLifecycleStatus(projectId);
        } catch (Exception ex) {
            throw new AuthorizationDependencyUnavailableException(
                    "Unable to verify local project lifecycle tombstone state; failing closed", ex
            );
        }
        if (localStatus.isPresent()
                && (localStatus.get() == ProjectLifecycleStatus.SOFT_DELETED
                || localStatus.get() == ProjectLifecycleStatus.HARD_DELETED)) {
            throw VorixProblemException.projectOrRepositoryNotFound();
        }
    }

    private static Map<UUID, Long> intersectRepositories(
            Map<UUID, Long> liveActiveVersions,
            Collection<UUID> requestedRepositoryIds
    ) {
        if (requestedRepositoryIds == null) {
            return liveActiveVersions;
        }
        if (requestedRepositoryIds.isEmpty() || liveActiveVersions.isEmpty()) {
            return Map.of();
        }
        Map<UUID, Long> intersected = new LinkedHashMap<>();
        for (UUID requestedId : requestedRepositoryIds) {
            if (requestedId != null && liveActiveVersions.containsKey(requestedId)) {
                intersected.put(requestedId, liveActiveVersions.get(requestedId));
            }
        }
        return intersected;
    }
}
