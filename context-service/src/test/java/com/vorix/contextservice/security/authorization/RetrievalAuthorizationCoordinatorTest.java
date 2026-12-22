package com.vorix.contextservice.security.authorization;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.vorix.contextservice.client.AuthTokenClient;
import com.vorix.contextservice.client.GitAuthorityClient;
import com.vorix.contextservice.client.ProjectAuthorityClient;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.exception.AuthorizationDependencyUnavailableException;
import com.vorix.contextservice.exception.VorixProblemException;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import com.vorix.contextservice.security.jwt.VorixJwtPrincipal;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Section 14D: Comprehensive Q-F4 three-path authorization tests covering CB01 Guarantee A,
 * live repository/linkVersion intersection, zero-cache enforcement, and fail-closed resilience.
 */
class RetrievalAuthorizationCoordinatorTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final long PROJECT_ID = 42L;
    private static final UUID OWNER_ID = UUID.fromString("11111111-1111-4111-8111-111111111111");
    private static final UUID OTHER_USER_ID = UUID.fromString("22222222-2222-4222-8222-222222222222");
    private static final UUID REPO_A = UUID.fromString("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
    private static final UUID REPO_B = UUID.fromString("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb");
    private static final UUID REPO_OUTSIDE = UUID.fromString("cccccccc-cccc-4ccc-8ccc-cccccccccccc");

    private HttpServer projectServer;
    private HttpServer gitServer;
    private AuthTokenClient authTokenClient;
    private ContextFoundationJdbcRepository foundationRepository;
    private RetrievalAuthorizationCoordinator coordinator;

    private final AtomicReference<StubResponse> authorizeResponse = new AtomicReference<>();
    private final AtomicReference<StubResponse> metadataResponse = new AtomicReference<>();
    private final AtomicReference<StubResponse> lifecycleResponse = new AtomicReference<>();
    private final AtomicReference<StubResponse> gitActiveVersionsResponse = new AtomicReference<>();

    private final List<String> capturedAuthorizeBodies = new CopyOnWriteArrayList<>();
    private final List<String> capturedProjectCorrelationIds = new CopyOnWriteArrayList<>();
    private final List<String> capturedGitCorrelationIds = new CopyOnWriteArrayList<>();
    private final AtomicInteger authorizeCallCount = new AtomicInteger();
    private final AtomicInteger gitCallCount = new AtomicInteger();

    private record StubResponse(int status, String body, long delayMs) {
        static StubResponse ok(String body) {
            return new StubResponse(200, body, 0L);
        }

        static StubResponse statusOnly(int status, String body) {
            return new StubResponse(status, body, 0L);
        }

        static StubResponse delayed(int status, String body, long delayMs) {
            return new StubResponse(status, body, delayMs);
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        projectServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        projectServer.createContext("/internal/v1/projects/", this::handleProjectRequest);
        projectServer.start();

        gitServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        gitServer.createContext("/internal/v1/projects/", this::handleGitRequest);
        gitServer.start();

        ContextSecurityProperties props = new ContextSecurityProperties();
        props.getAuthority().setProjectServiceBaseUrl("http://127.0.0.1:" + projectServer.getAddress().getPort());
        props.getAuthority().setGitServiceBaseUrl("http://127.0.0.1:" + gitServer.getAddress().getPort());
        props.getAuthority().setConnectTimeout(Duration.ofMillis(500));
        props.getAuthority().setReadTimeout(Duration.ofMillis(400));

        authTokenClient = mock(AuthTokenClient.class);
        when(authTokenClient.exchangeForDelegatedToken(any(), anyString(), anySet()))
                .thenReturn("delegated.jwt.stub");
        when(authTokenClient.getServiceToken(anyString(), anySet()))
                .thenReturn("service.jwt.stub");

        foundationRepository = mock(ContextFoundationJdbcRepository.class);
        when(foundationRepository.findProjectLifecycleStatus(PROJECT_ID))
                .thenReturn(Optional.of(ProjectLifecycleStatus.ACTIVE));

        ProjectAuthorityClient projectClient = new ProjectAuthorityClient(props, authTokenClient);
        GitAuthorityClient gitClient = new GitAuthorityClient(props, authTokenClient);

        coordinator = new RetrievalAuthorizationCoordinator(
                props, projectClient, gitClient, foundationRepository, new SimpleMeterRegistry()
        );

        // Default happy-path upstream responses
        authorizeResponse.set(StubResponse.ok(
                "{\"allowed\":true,\"projectStatus\":\"ACTIVE\",\"lifecycleVersion\":3,\"reasonCode\":\"ALLOWED\"}"
        ));
        metadataResponse.set(StubResponse.ok(
                "{\"projectId\":" + PROJECT_ID + ",\"ownerId\":\"" + OWNER_ID + "\",\"projectName\":\"vorix\",\"status\":\"ACTIVE\",\"lifecycleVersion\":3}"
        ));
        lifecycleResponse.set(StubResponse.ok(
                "{\"projectId\":" + PROJECT_ID + ",\"status\":\"ACTIVE\",\"lifecycleVersion\":3}"
        ));
        gitActiveVersionsResponse.set(StubResponse.ok(
                "{\"projectId\":" + PROJECT_ID + ",\"repositories\":["
                        + "{\"repositoryId\":\"" + REPO_A + "\",\"linkVersion\":5},"
                        + "{\"repositoryId\":\"" + REPO_B + "\",\"linkVersion\":2}"
                        + "]}"
        ));
    }

    @AfterEach
    void tearDown() {
        MDC.clear();
        if (projectServer != null) {
            projectServer.stop(0);
        }
        if (gitServer != null) {
            gitServer.stop(0);
        }
    }

    // --- PATH A: External Interactive ACCESS JWT ---

    @Test
    void pathA_validOwnerAuthorizesAndNeverSendsUserIdInBodyAndPropagatesCorrelationId() throws Exception {
        MDC.put(CorrelationIdFilter.MDC_KEY, "corr-qf4-pathA-123");
        VorixJwtPrincipal access = accessPrincipal(OWNER_ID, Set.of("vorix-api"));

        VerifiedProjectScope scope = coordinator.authorizeProjectScope(
                access, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.READ_CONTEXT
        );

        assertThat(scope.projectId()).isEqualTo(PROJECT_ID);
        assertThat(scope.projectStatus()).isEqualTo(RemoteProjectStatus.ACTIVE);
        assertThat(scope.authorizedRepoLinkVersions()).containsExactlyEntriesOf(Map.of(REPO_A, 5L));

        verify(authTokenClient).exchangeForDelegatedToken(
                access, ProjectAuthorityClient.PROJECT_SERVICE_AUDIENCE, Set.of(ProjectAuthorityClient.SCOPE_AUTHORIZE)
        );
        assertThat(capturedAuthorizeBodies).hasSize(1);
        JsonNode body = OBJECT_MAPPER.readTree(capturedAuthorizeBodies.get(0));
        assertThat(body.get("action").asText()).isEqualTo("QUERY_CONTEXT");
        assertThat(body.has("userId")).isFalse();
        assertThat(body.has("user_id")).isFalse();
        assertThat(capturedProjectCorrelationIds).containsExactly("corr-qf4-pathA-123");
        assertThat(capturedGitCorrelationIds).containsExactly("corr-qf4-pathA-123");
    }

    @Test
    void pathA_wrongOwnerRejectedWith403() {
        authorizeResponse.set(StubResponse.ok(
                "{\"allowed\":false,\"projectStatus\":\"ACTIVE\",\"lifecycleVersion\":3,\"reasonCode\":\"NOT_OWNER\"}"
        ));
        VorixJwtPrincipal access = accessPrincipal(OTHER_USER_ID, Set.of("vorix-api"));

        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                access, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> {
                    VorixProblemException vpe = (VorixProblemException) ex;
                    assertThat(vpe.getStatus().value()).isEqualTo(403);
                    assertThat(vpe.getErrorCode()).isEqualTo("PROJECT_ACCESS_DENIED");
                });
    }

    @Test
    void pathA_wrongAudienceRejected() {
        VorixJwtPrincipal wrongAud = accessPrincipal(OWNER_ID, Set.of("context-service"));

        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                wrongAud, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("INVALID_CALLER"));
    }

    @Test
    void pathA_archivedProjectAllowsReadButDeniesMutateIndex() {
        authorizeResponse.set(StubResponse.ok(
                "{\"allowed\":true,\"projectStatus\":\"ARCHIVED\",\"lifecycleVersion\":4,\"reasonCode\":\"ALLOWED\"}"
        ));
        VorixJwtPrincipal access = accessPrincipal(OWNER_ID, Set.of("vorix-api"));

        VerifiedProjectScope readScope = coordinator.authorizeProjectScope(
                access, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.READ_CONTEXT
        );
        assertThat(readScope.projectStatus()).isEqualTo(RemoteProjectStatus.ARCHIVED);

        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                access, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.MUTATE_INDEX
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> {
                    VorixProblemException vpe = (VorixProblemException) ex;
                    assertThat(vpe.getStatus().value()).isEqualTo(403);
                    assertThat(vpe.getErrorCode()).isEqualTo("PROJECT_ACCESS_DENIED");
                });
    }

    @Test
    void pathA_deletedProjectOrLocalTombstonesReturn404() {
        VorixJwtPrincipal access = accessPrincipal(OWNER_ID, Set.of("vorix-api"));

        authorizeResponse.set(StubResponse.statusOnly(404, "{\"error\":\"not found\"}"));
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                access, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getStatus().value()).isEqualTo(404));

        authorizeResponse.set(StubResponse.ok(
                "{\"allowed\":true,\"projectStatus\":\"ACTIVE\",\"lifecycleVersion\":3,\"reasonCode\":\"ALLOWED\"}"
        ));
        when(foundationRepository.findProjectLifecycleStatus(PROJECT_ID))
                .thenReturn(Optional.of(ProjectLifecycleStatus.SOFT_DELETED));
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                access, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("PROJECT_OR_REPOSITORY_NOT_FOUND"));

        when(foundationRepository.findProjectLifecycleStatus(PROJECT_ID))
                .thenReturn(Optional.of(ProjectLifecycleStatus.HARD_DELETED));
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                access, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("PROJECT_OR_REPOSITORY_NOT_FOUND"));
    }

    // --- PATH B: Internal Interactive DELEGATED JWT (Agent Service) ---

    @Test
    void pathB_validDelegatedOwnerSucceedsWithoutDelegatedChaining() {
        VorixJwtPrincipal delegated = delegatedPrincipal(
                OWNER_ID, "agent-service", Set.of("context-service"), Set.of("internal:context:read")
        );

        VerifiedProjectScope scope = coordinator.authorizeProjectScope(
                delegated, PROJECT_ID, List.of(REPO_B), ContextAuthorizationIntent.READ_CONTEXT
        );

        assertThat(scope.projectStatus()).isEqualTo(RemoteProjectStatus.ACTIVE);
        assertThat(scope.authorizedRepoLinkVersions()).containsExactlyEntriesOf(Map.of(REPO_B, 2L));
        verify(authTokenClient, never()).exchangeForDelegatedToken(any(), anyString(), anySet());
        verify(authTokenClient).getServiceToken(
                ProjectAuthorityClient.PROJECT_SERVICE_AUDIENCE, Set.of(ProjectAuthorityClient.SCOPE_READ)
        );
    }

    @Test
    void pathB_wrongOwnerWrongActorWrongAudienceAndMissingScopeRejected() {
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                delegatedPrincipal(OTHER_USER_ID, "agent-service", Set.of("context-service"), Set.of("internal:context:read")),
                PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("PROJECT_ACCESS_DENIED"));

        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                delegatedPrincipal(OWNER_ID, "rogue-service", Set.of("context-service"), Set.of("internal:context:read")),
                PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("INVALID_CALLER"));

        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                delegatedPrincipal(OWNER_ID, "agent-service", Set.of("project-service"), Set.of("internal:context:read")),
                PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("INVALID_CALLER"));

        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                delegatedPrincipal(OWNER_ID, "agent-service", Set.of("context-service"), Set.of("internal:other:read")),
                PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("INSUFFICIENT_SCOPE"));
    }

    @Test
    void audit03_pathA_accessUserWithReadOnlyVsMutationPermissionRequestsDistinctProjectActions() throws Exception {
        VorixJwtPrincipal access = accessPrincipal(OWNER_ID, Set.of("vorix-api"));

        // Scenario 1: ACCESS user with READ permission only (QUERY_CONTEXT=true, MUTATE_CONTEXT_INDEX=false)
        authorizeResponse.set(StubResponse.ok(
                "{\"allowed\":true,\"projectStatus\":\"ACTIVE\",\"lifecycleVersion\":3,\"reasonCode\":\"ALLOWED\"}"
        ));
        VerifiedProjectScope readScope = coordinator.authorizeProjectScope(
                access, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.READ_CONTEXT
        );
        assertThat(readScope.authorizedRepoLinkVersions()).containsExactlyEntriesOf(Map.of(REPO_A, 5L));

        authorizeResponse.set(StubResponse.ok(
                "{\"allowed\":false,\"projectStatus\":\"ACTIVE\",\"lifecycleVersion\":3,\"reasonCode\":\"MUTATION_NOT_ALLOWED\"}"
        ));
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                access, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.MUTATE_INDEX
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> {
                    VorixProblemException vpe = (VorixProblemException) ex;
                    assertThat(vpe.getStatus().value()).isEqualTo(403);
                    assertThat(vpe.getErrorCode()).isEqualTo("PROJECT_ACCESS_DENIED");
                });

        // Scenario 2: ACCESS user with explicit MUTATE_CONTEXT_INDEX permission -> Allowed
        authorizeResponse.set(StubResponse.ok(
                "{\"allowed\":true,\"projectStatus\":\"ACTIVE\",\"lifecycleVersion\":3,\"reasonCode\":\"ALLOWED\"}"
        ));
        VerifiedProjectScope mutateScope = coordinator.authorizeProjectScope(
                access, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.MUTATE_INDEX
        );
        assertThat(mutateScope.projectStatus()).isEqualTo(RemoteProjectStatus.ACTIVE);
        assertThat(mutateScope.authorizedRepoLinkVersions()).containsExactlyEntriesOf(Map.of(REPO_A, 5L));

        // Verify exact distinct actions sent to project-service /authorize (never inferred from QUERY_CONTEXT)
        assertThat(capturedAuthorizeBodies).hasSize(3);
        assertThat(OBJECT_MAPPER.readTree(capturedAuthorizeBodies.get(0)).get("action").asText()).isEqualTo("QUERY_CONTEXT");
        assertThat(OBJECT_MAPPER.readTree(capturedAuthorizeBodies.get(1)).get("action").asText()).isEqualTo("MUTATE_CONTEXT_INDEX");
        assertThat(OBJECT_MAPPER.readTree(capturedAuthorizeBodies.get(2)).get("action").asText()).isEqualTo("MUTATE_CONTEXT_INDEX");
    }

    @Test
    void audit03_pathB_delegatedReadOnlyDeniedMutationAndExplicitMutateScopeEnforced() {
        // DELEGATED Agent with read-only authority -> READ_CONTEXT Allow, MUTATE_INDEX Deny (403 INSUFFICIENT_SCOPE)
        VorixJwtPrincipal readOnlyDelegated = delegatedPrincipal(
                OWNER_ID, "agent-service", Set.of("context-service"), Set.of("internal:context:read")
        );
        assertThat(coordinator.authorizeProjectScope(readOnlyDelegated, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.READ_CONTEXT)
                .authorizedRepoLinkVersions()).containsKey(REPO_A);

        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                readOnlyDelegated, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.MUTATE_INDEX
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> {
                    VorixProblemException vpe = (VorixProblemException) ex;
                    assertThat(vpe.getStatus().value()).isEqualTo(403);
                    assertThat(vpe.getErrorCode()).isEqualTo("INSUFFICIENT_SCOPE");
                });

        // DELEGATED Agent with explicit read + mutate authority -> both READ_CONTEXT and MUTATE_INDEX Allowed
        VorixJwtPrincipal readAndMutateDelegated = delegatedPrincipal(
                OWNER_ID, "agent-service", Set.of("context-service"),
                Set.of("internal:context:read", "internal:context:mutate")
        );
        assertThat(coordinator.authorizeProjectScope(readAndMutateDelegated, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.READ_CONTEXT)
                .projectStatus()).isEqualTo(RemoteProjectStatus.ACTIVE);
        assertThat(coordinator.authorizeProjectScope(readAndMutateDelegated, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.MUTATE_INDEX)
                .projectStatus()).isEqualTo(RemoteProjectStatus.ACTIVE);

        // DELEGATED Agent with mutate-only scope cannot read without internal:context:read
        VorixJwtPrincipal mutateOnlyDelegated = delegatedPrincipal(
                OWNER_ID, "agent-service", Set.of("context-service"), Set.of("internal:context:mutate")
        );
        assertThat(coordinator.authorizeProjectScope(mutateOnlyDelegated, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.MUTATE_INDEX)
                .projectStatus()).isEqualTo(RemoteProjectStatus.ACTIVE);
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                mutateOnlyDelegated, PROJECT_ID, List.of(REPO_A), ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("INSUFFICIENT_SCOPE"));
    }

    @Test
    void pathB_archivedAllowsReadButDeniesMutateIndex() {
        metadataResponse.set(StubResponse.ok(
                "{\"projectId\":" + PROJECT_ID + ",\"ownerId\":\"" + OWNER_ID + "\",\"projectName\":\"vorix\",\"status\":\"ARCHIVED\",\"lifecycleVersion\":4}"
        ));
        VorixJwtPrincipal delegated = delegatedPrincipal(
                OWNER_ID, "agent-service", Set.of("context-service"),
                Set.of("internal:context:read", "internal:context:mutate")
        );

        assertThat(coordinator.authorizeProjectScope(delegated, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT).projectStatus())
                .isEqualTo(RemoteProjectStatus.ARCHIVED);

        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                delegated, PROJECT_ID, null, ContextAuthorizationIntent.MUTATE_INDEX
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("PROJECT_ACCESS_DENIED"));
    }

    // --- PATH C: Internal Autonomous SERVICE JWT ---

    @Test
    void pathC_servicePrincipalAllowsActiveAndAnalyzingDeniesArchivedAndMutate() {
        VorixJwtPrincipal service = servicePrincipal("agent-service", Set.of("context-service"), Set.of("internal:context:read"));

        VerifiedProjectScope activeScope = coordinator.authorizeProjectScope(
                service, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        );
        assertThat(activeScope.projectStatus()).isEqualTo(RemoteProjectStatus.ACTIVE);
        assertThat(activeScope.authorizedRepoLinkVersions()).containsOnlyKeys(REPO_A, REPO_B);

        lifecycleResponse.set(StubResponse.ok(
                "{\"projectId\":" + PROJECT_ID + ",\"status\":\"ANALYZING\",\"lifecycleVersion\":4}"
        ));
        assertThat(coordinator.authorizeProjectScope(service, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT).projectStatus())
                .isEqualTo(RemoteProjectStatus.ANALYZING);

        lifecycleResponse.set(StubResponse.ok(
                "{\"projectId\":" + PROJECT_ID + ",\"status\":\"ARCHIVED\",\"lifecycleVersion\":5}"
        ));
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(service, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("PROJECT_ACCESS_DENIED"));

        lifecycleResponse.set(StubResponse.ok(
                "{\"projectId\":" + PROJECT_ID + ",\"status\":\"ACTIVE\",\"lifecycleVersion\":6}"
        ));
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(service, PROJECT_ID, null, ContextAuthorizationIntent.MUTATE_INDEX))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("INVALID_CALLER"));
    }

    @Test
    void pathC_unlistedServiceCallerRejected() {
        VorixJwtPrincipal unlisted = servicePrincipal("billing-service", Set.of("context-service"), Set.of("internal:context:read"));
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(unlisted, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("INVALID_CALLER"));
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(unlisted, PROJECT_ID, null, ContextAuthorizationIntent.MUTATE_INDEX))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("INVALID_CALLER"));
    }

    // --- Repository Intersection & Guarantee A Zero-Cache Enforcement ---

    @Test
    void requestedRepositoryOutsideAuthorizedSetNeverWidensAndSingleRepoReturns404() {
        VorixJwtPrincipal access = accessPrincipal(OWNER_ID, Set.of("vorix-api"));

        VerifiedProjectScope multiScope = coordinator.authorizeProjectScope(
                access, PROJECT_ID, List.of(REPO_OUTSIDE), ContextAuthorizationIntent.READ_CONTEXT
        );
        assertThat(multiScope.authorizedRepoLinkVersions()).isEmpty();

        assertThatThrownBy(() -> coordinator.authorizeSingleRepository(
                access, PROJECT_ID, REPO_OUTSIDE, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("PROJECT_OR_REPOSITORY_NOT_FOUND"));

        gitActiveVersionsResponse.set(StubResponse.ok("{\"projectId\":" + PROJECT_ID + ",\"repositories\":[]}"));
        VerifiedProjectScope emptyActive = coordinator.authorizeProjectScope(
                access, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        );
        assertThat(emptyActive.authorizedRepoLinkVersions()).isEmpty();
    }

    @Test
    void guaranteeA_zeroCacheDeniesImmediatelyAfterRepoUnlinkOrProjectDeletionAndTracksUpdatedLinkVersion() {
        VorixJwtPrincipal access = accessPrincipal(OWNER_ID, Set.of("vorix-api"));

        // T_verify 1: REPO_A active at linkVersion=5
        VerifiedProjectScope t1 = coordinator.authorizeSingleRepository(
                access, PROJECT_ID, REPO_A, ContextAuthorizationIntent.READ_CONTEXT
        );
        assertThat(t1.authorizedRepoLinkVersions()).containsExactlyEntriesOf(Map.of(REPO_A, 5L));

        // Repo re-linked -> linkVersion increments to 6 (stale linkVersion=5 must never be reused)
        gitActiveVersionsResponse.set(StubResponse.ok(
                "{\"projectId\":" + PROJECT_ID + ",\"repositories\":[{\"repositoryId\":\"" + REPO_A + "\",\"linkVersion\":6}]}"
        ));
        VerifiedProjectScope t2 = coordinator.authorizeSingleRepository(
                access, PROJECT_ID, REPO_A, ContextAuthorizationIntent.READ_CONTEXT
        );
        assertThat(t2.authorizedRepoLinkVersions()).containsExactlyEntriesOf(Map.of(REPO_A, 6L));

        // Repo unlinked before T_verify 3 -> immediate denial
        gitActiveVersionsResponse.set(StubResponse.ok("{\"projectId\":" + PROJECT_ID + ",\"repositories\":[]}"));
        assertThatThrownBy(() -> coordinator.authorizeSingleRepository(
                access, PROJECT_ID, REPO_A, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("PROJECT_OR_REPOSITORY_NOT_FOUND"));

        // Project deleted before T_verify 4 -> immediate denial
        authorizeResponse.set(StubResponse.ok(
                "{\"allowed\":false,\"projectStatus\":\"DELETED\",\"lifecycleVersion\":9,\"reasonCode\":\"PROJECT_DELETED\"}"
        ));
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(
                access, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT
        ))
                .isInstanceOf(VorixProblemException.class)
                .satisfies(ex -> assertThat(((VorixProblemException) ex).getErrorCode()).isEqualTo("PROJECT_OR_REPOSITORY_NOT_FOUND"));

        assertThat(authorizeCallCount.get()).isEqualTo(4);
        assertThat(gitCallCount.get()).isEqualTo(3);
    }

    // --- Fail-Closed Upstream Timeouts, 401/403/500, and Malformed Payloads ---

    @Test
    void upstreamTimeoutsErrorsAndMalformedPayloadsFailClosedWith503() {
        VorixJwtPrincipal access = accessPrincipal(OWNER_ID, Set.of("vorix-api"));

        // Project Service timeout
        authorizeResponse.set(StubResponse.delayed(200, "{}", 900L));
        assertThatThrownBy(() -> coordinator.authorizeProjectScope(access, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT))
                .isInstanceOf(AuthorizationDependencyUnavailableException.class);

        // Project Service 500, 401, 403, malformed JSON
        for (StubResponse bad : List.of(
                StubResponse.statusOnly(500, "internal error"),
                StubResponse.statusOnly(401, "unauthorized"),
                StubResponse.statusOnly(403, "forbidden"),
                StubResponse.ok("{\"allowed\":\"not-a-boolean\"}")
        )) {
            authorizeResponse.set(bad);
            assertThatThrownBy(() -> coordinator.authorizeProjectScope(access, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT))
                    .isInstanceOf(AuthorizationDependencyUnavailableException.class);
        }

        // Restore valid Project Service response; test Git Service timeout, 500, mismatched projectId, malformed payload
        authorizeResponse.set(StubResponse.ok(
                "{\"allowed\":true,\"projectStatus\":\"ACTIVE\",\"lifecycleVersion\":3,\"reasonCode\":\"ALLOWED\"}"
        ));
        for (StubResponse badGit : List.of(
                StubResponse.delayed(200, "{}", 900L),
                StubResponse.statusOnly(500, "boom"),
                StubResponse.statusOnly(401, "unauthorized"),
                StubResponse.statusOnly(403, "forbidden"),
                StubResponse.ok("{\"projectId\":999,\"repositories\":[]}"),
                StubResponse.ok("{\"projectId\":" + PROJECT_ID + ",\"repositories\":[{\"repositoryId\":\"not-uuid\",\"linkVersion\":1}]}")
        )) {
            gitActiveVersionsResponse.set(badGit);
            assertThatThrownBy(() -> coordinator.authorizeProjectScope(access, PROJECT_ID, null, ContextAuthorizationIntent.READ_CONTEXT))
                    .isInstanceOf(AuthorizationDependencyUnavailableException.class);
        }
    }

    private void handleProjectRequest(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String corr = exchange.getRequestHeaders().getFirst(CorrelationIdFilter.CORRELATION_HEADER);
        if (corr != null) {
            capturedProjectCorrelationIds.add(corr);
        }
        StubResponse resp;
        if (path.endsWith("/authorize")) {
            authorizeCallCount.incrementAndGet();
            capturedAuthorizeBodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            resp = authorizeResponse.get();
        } else if (path.endsWith("/lifecycle-state")) {
            resp = lifecycleResponse.get();
        } else {
            resp = metadataResponse.get();
        }
        sendStubResponse(exchange, resp);
    }

    private void handleGitRequest(HttpExchange exchange) throws IOException {
        gitCallCount.incrementAndGet();
        String corr = exchange.getRequestHeaders().getFirst(CorrelationIdFilter.CORRELATION_HEADER);
        if (corr != null) {
            capturedGitCorrelationIds.add(corr);
        }
        sendStubResponse(exchange, gitActiveVersionsResponse.get());
    }

    private static void sendStubResponse(HttpExchange exchange, StubResponse resp) throws IOException {
        if (resp.delayMs() > 0) {
            try {
                Thread.sleep(resp.delayMs());
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
        byte[] bytes = resp.body().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(resp.status(), bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static VorixJwtPrincipal accessPrincipal(UUID userId, Set<String> aud) {
        return new VorixJwtPrincipal(
                userId.toString(), null, "ACCESS",
                aud, Set.of("openid"), Set.of("USER"),
                "jti-" + UUID.randomUUID(), "k1", Instant.now(), Instant.now().plusSeconds(600),
                "raw.access.jwt"
        );
    }

    private static VorixJwtPrincipal delegatedPrincipal(UUID userId, String actorSub, Set<String> aud, Set<String> scopes) {
        return new VorixJwtPrincipal(
                userId.toString(), actorSub, "DELEGATED",
                aud, scopes, Set.of(),
                "jti-" + UUID.randomUUID(), "k1", Instant.now(), Instant.now().plusSeconds(90),
                null
        );
    }

    private static VorixJwtPrincipal servicePrincipal(String serviceSub, Set<String> aud, Set<String> scopes) {
        return new VorixJwtPrincipal(
                serviceSub, null, "SERVICE",
                aud, scopes, Set.of(),
                "jti-" + UUID.randomUUID(), "k1", Instant.now(), Instant.now().plusSeconds(300),
                null
        );
    }
}
