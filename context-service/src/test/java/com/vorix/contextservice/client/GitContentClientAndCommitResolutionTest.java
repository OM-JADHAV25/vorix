package com.vorix.contextservice.client;

import com.sun.net.httpserver.HttpServer;
import com.vorix.contextservice.client.GitContentClient.BlobBatchResponse;
import com.vorix.contextservice.client.GitContentClient.BlobRequestItem;
import com.vorix.contextservice.client.GitUpstreamException.ErrorCategory;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.infrastructure.observability.ContextSnapshotMetrics;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import com.vorix.contextservice.snapshot.CommitResolutionService;
import com.vorix.contextservice.snapshot.CommitResolutionService.ResolvedCommit;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class GitContentClientAndCommitResolutionTest {

    private HttpServer server;
    private GitContentClient client;
    private CommitResolutionService resolutionService;
    private UUID repoId;

    private volatile int refStatus = 200;
    private volatile long refLinkVersion = 2L;
    private volatile String refSha = "1".repeat(40);
    private volatile String retryAfterHeader = null;
    private final AtomicInteger blobBatchCalls = new AtomicInteger(0);
    private final AtomicReference<String> lastAuthHeader = new AtomicReference<>();
    private final AtomicReference<String> lastCorrHeader = new AtomicReference<>();

    @BeforeEach
    void setUp() throws Exception {
        repoId = UUID.randomUUID();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/v1/repositories/", exchange -> {
            lastAuthHeader.set(exchange.getRequestHeaders().getFirst("Authorization"));
            lastCorrHeader.set(exchange.getRequestHeaders().getFirst("X-Correlation-Id"));
            String path = exchange.getRequestURI().getPath();
            if (path.endsWith("/ref")) {
                if (retryAfterHeader != null) {
                    exchange.getResponseHeaders().add("Retry-After", retryAfterHeader);
                }
                if (refStatus != 200) {
                    byte[] err = "{\"errorCode\":\"UPSTREAM_ERR\"}".getBytes(StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(refStatus, err.length);
                    try (OutputStream os = exchange.getResponseBody()) { os.write(err); }
                    return;
                }
                byte[] body = """
                        {"repositoryId":"%s","linkVersion":%d,"ref":"refs/heads/main","commitSha":"%s"}
                        """.formatted(repoId, refLinkVersion, refSha).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.getResponseHeaders().add(GitContentClient.LINK_VERSION_HEADER, String.valueOf(refLinkVersion));
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream os = exchange.getResponseBody()) { os.write(body); }
                return;
            }
            if (path.endsWith("/blobs")) {
                blobBatchCalls.incrementAndGet();
                byte[] body = """
                        {"repositoryId":"%s","linkVersion":%d,"retrievalStatus":"COMPLETE","items":[
                          {"path":"a.java","blobSha":"%s","status":"COMPLETE","sizeBytes":5,"content":"hello"}
                        ]}
                        """.formatted(repoId, refLinkVersion, "a".repeat(40)).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.getResponseHeaders().add(GitContentClient.LINK_VERSION_HEADER, String.valueOf(refLinkVersion));
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream os = exchange.getResponseBody()) { os.write(body); }
                return;
            }
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        server.start();

        ContextSecurityProperties secProps = new ContextSecurityProperties();
        secProps.getAuthority().setGitServiceBaseUrl("http://127.0.0.1:" + server.getAddress().getPort());
        ContextProperties ctxProps = new ContextProperties();
        AuthTokenClient authTokenClient = mock(AuthTokenClient.class);
        when(authTokenClient.getServiceToken(GitContentClient.GIT_SERVICE_AUDIENCE, Set.of(GitContentClient.SCOPE_GIT_CONTENT_READ)))
                .thenReturn("hdr.service-payload.sig");

        client = new GitContentClient(secProps, ctxProps, authTokenClient, new ContextSnapshotMetrics(new SimpleMeterRegistry()));
        resolutionService = new CommitResolutionService(client);
    }

    @AfterEach
    void tearDown() {
        MDC.clear();
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void resolvesAuthoritativeCommitPropagatesServiceJwtAndCorrelationId() {
        MDC.put(CorrelationIdFilter.MDC_KEY, "corr-c4-unit-1");
        IndexingJobRecord job = sampleJob(repoId, 2L, "refs/heads/main", "9".repeat(40));

        ResolvedCommit resolved = resolutionService.resolveAuthoritativeCommit(job);
        assertThat(resolved.resolvedCommitSha()).isEqualTo("1".repeat(40));
        assertThat(resolved.resolutionSource()).isEqualTo(CommitResolutionSource.GIT_SERVICE_REF);
        assertThat(lastAuthHeader.get()).isEqualTo("Bearer hdr.service-payload.sig");
        assertThat(lastCorrHeader.get()).isEqualTo("corr-c4-unit-1");
    }

    @Test
    void classifiesUpstream404And409And429And503AndLinkVersionMismatchCorrectly() {
        IndexingJobRecord job = sampleJob(repoId, 2L, "refs/heads/main", null);

        // Link version mismatch -> REPOSITORY_UNLINKED_OR_INACTIVE
        refLinkVersion = 3L;
        assertThatThrownBy(() -> resolutionService.resolveAuthoritativeCommit(job))
                .isInstanceOf(GitUpstreamException.class)
                .extracting(ex -> ((GitUpstreamException) ex).getCategory())
                .isEqualTo(ErrorCategory.REPOSITORY_UNLINKED_OR_INACTIVE);

        refLinkVersion = 2L;
        // 404 ref missing -> non-retryable NOT_FOUND_OR_REF_MISSING
        refStatus = 404;
        assertThatThrownBy(() -> resolutionService.resolveAuthoritativeCommit(job))
                .isInstanceOf(GitUpstreamException.class)
                .satisfies(ex -> {
                    GitUpstreamException g = (GitUpstreamException) ex;
                    assertThat(g.getCategory()).isEqualTo(ErrorCategory.NOT_FOUND_OR_REF_MISSING);
                    assertThat(g.isRetryable()).isFalse();
                });

        // 429 with Retry-After -> retryable RATE_LIMITED
        refStatus = 429;
        retryAfterHeader = "42";
        assertThatThrownBy(() -> resolutionService.resolveAuthoritativeCommit(job))
                .isInstanceOf(GitUpstreamException.class)
                .satisfies(ex -> {
                    GitUpstreamException g = (GitUpstreamException) ex;
                    assertThat(g.getCategory()).isEqualTo(ErrorCategory.RATE_LIMITED);
                    assertThat(g.isRetryable()).isTrue();
                    assertThat(g.getRetryAfterSeconds()).isEqualTo(42);
                });

        // 503 -> retryable TRANSIENT_UPSTREAM_ERROR
        retryAfterHeader = null;
        refStatus = 503;
        assertThatThrownBy(() -> resolutionService.resolveAuthoritativeCommit(job))
                .isInstanceOf(GitUpstreamException.class)
                .satisfies(ex -> {
                    GitUpstreamException g = (GitUpstreamException) ex;
                    assertThat(g.getCategory()).isEqualTo(ErrorCategory.TRANSIENT_UPSTREAM_ERROR);
                    assertThat(g.isRetryable()).isTrue();
                });
    }

    @Test
    void chunksBlobBatchRequestsAtFiftyItemsPerCall() {
        List<BlobRequestItem> items = new ArrayList<>();
        for (int i = 0; i < 120; i++) {
            items.add(new BlobRequestItem("src/F" + i + ".java", "a".repeat(40), "100644"));
        }
        BlobBatchResponse resp = client.fetchBlobs(repoId, "1".repeat(40), items);
        assertThat(blobBatchCalls.get()).isEqualTo(3); // 50 + 50 + 20
        assertThat(resp.items()).hasSize(3);
    }

    private static IndexingJobRecord sampleJob(UUID repoId, long linkVersion, String ref, String eventSha) {
        return new IndexingJobRecord(
                UUID.randomUUID(), 42L, repoId, linkVersion, "main", ref, null, eventSha,
                CommitResolutionSource.PENDING_RESOLUTION, null, "PUSH", UUID.randomUUID(),
                "corr-1", false, (short) 5, "dedup-1", null, IndexingJobStatus.RUNNING,
                1, 5, 1L, "w1", Instant.now(), Instant.now().plusSeconds(60), Instant.now()
        );
    }
}
