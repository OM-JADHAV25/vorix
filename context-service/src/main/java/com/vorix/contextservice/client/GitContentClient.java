package com.vorix.contextservice.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.contextservice.client.GitUpstreamException.ErrorCategory;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.infrastructure.observability.ContextSnapshotMetrics;
import com.vorix.contextservice.job.JobLeaseHandle;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;

/**
 * SERVICE-authenticated client for Git Service's internal repository content APIs (C4).
 *
 * Uses Context Service's C2 SERVICE JWT (aud=git-service, scope=internal:git:content:read),
 * never forwards user tokens, streams archives directly without heap buffering, propagates
 * validated X-Correlation-Id, validates X-Vorix-Link-Version, and maps upstream failures
 * into typed GitUpstreamException categories.
 */
@Slf4j
@Service
public class GitContentClient {

    public static final String GIT_SERVICE_AUDIENCE = "git-service";
    public static final String SCOPE_GIT_CONTENT_READ = "internal:git:content:read";
    public static final String LINK_VERSION_HEADER = "X-Vorix-Link-Version";

    public record RepositoryMetadataResponse(
            UUID repositoryId,
            Long projectId,
            long linkVersion,
            Long githubRepositoryId,
            Long installationId,
            String owner,
            String repositoryName,
            String fullName,
            String defaultBranch,
            boolean isPrivate,
            boolean isActive,
            boolean installationActive
    ) {
    }

    public record BranchRefResponse(
            UUID repositoryId,
            long linkVersion,
            String ref,
            String commitSha
    ) {
    }

    public record CompareChangedFileDto(
            String path,
            String changeType,
            String previousPath,
            String blobSha,
            int additions,
            int deletions
    ) {
    }

    public record CommitCompareResponse(
            UUID repositoryId,
            long linkVersion,
            String status,
            int aheadBy,
            int behindBy,
            int totalCommits,
            boolean truncated,
            String retrievalStatus,
            List<CompareChangedFileDto> changedFiles
    ) {
    }

    public record TreeEntryDto(
            String path,
            String sha,
            String mode,
            String entryType,
            Long size
    ) {
    }

    public record RepositoryTreeResponse(
            UUID repositoryId,
            long linkVersion,
            String treeSha,
            boolean truncated,
            String retrievalStatus,
            List<TreeEntryDto> entries
    ) {
    }

    public record BlobRequestItem(String path, String blobSha, String mode) {
    }

    public record BlobBatchItemResult(
            String path,
            String blobSha,
            String status,
            long sizeBytes,
            String content
    ) {
    }

    public record BlobBatchResponse(
            UUID repositoryId,
            long linkVersion,
            String retrievalStatus,
            List<BlobBatchItemResult> items
    ) {
    }

    public record OpenedArchiveStream(
            InputStream stream,
            long contentLength,
            long linkVersion
    ) implements AutoCloseable {
        @Override
        public void close() throws IOException {
            if (stream != null) {
                stream.close();
            }
        }
    }

    private final ContextSecurityProperties securityProperties;
    private final ContextProperties contextProperties;
    private final AuthTokenClient authTokenClient;
    private final ContextSnapshotMetrics snapshotMetrics;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    public GitContentClient(
            ContextSecurityProperties securityProperties,
            ContextProperties contextProperties,
            AuthTokenClient authTokenClient,
            ContextSnapshotMetrics snapshotMetrics
    ) {
        this.securityProperties = securityProperties;
        this.contextProperties = contextProperties;
        this.authTokenClient = authTokenClient;
        this.snapshotMetrics = snapshotMetrics;
        this.objectMapper = new ObjectMapper();
        Duration connectTimeout = contextProperties.getSnapshot().getConnectTimeout();
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(connectTimeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    public RepositoryMetadataResponse getMetadata(UUID repositoryId) {
        String uri = baseUrl() + "/internal/v1/repositories/" + repositoryId;
        HttpResponse<String> response = sendJsonGet(uri);
        JsonNode json = parseJsonObject(response.body(), "getMetadata");
        long headerVersion = parseRequiredLinkVersionHeader(response);
        UUID respRepoId = requireUuid(json, "repositoryId");
        long linkVersion = requirePositiveLong(json, "linkVersion");
        requireMatchingHeaderVersion(headerVersion, linkVersion, "getMetadata");

        return new RepositoryMetadataResponse(
                respRepoId,
                json.hasNonNull("projectId") ? json.get("projectId").asLong() : null,
                linkVersion,
                json.hasNonNull("githubRepositoryId") ? json.get("githubRepositoryId").asLong() : null,
                json.hasNonNull("installationId") ? json.get("installationId").asLong() : null,
                json.path("owner").asText(""),
                json.path("repositoryName").asText(""),
                json.path("fullName").asText(""),
                json.path("defaultBranch").asText("main"),
                json.path("isPrivate").asBoolean(true),
                json.path("isActive").asBoolean(false),
                json.path("installationActive").asBoolean(false)
        );
    }

    public BranchRefResponse resolveRef(UUID repositoryId, String ref) {
        String encodedRef = URLEncoder.encode(ref, StandardCharsets.UTF_8);
        String uri = baseUrl() + "/internal/v1/repositories/" + repositoryId + "/ref?ref=" + encodedRef;
        HttpResponse<String> response = sendJsonGet(uri);
        JsonNode json = parseJsonObject(response.body(), "resolveRef");
        long headerVersion = parseRequiredLinkVersionHeader(response);
        UUID respRepoId = requireUuid(json, "repositoryId");
        long linkVersion = requirePositiveLong(json, "linkVersion");
        requireMatchingHeaderVersion(headerVersion, linkVersion, "resolveRef");

        String returnedRef = json.path("ref").asText(ref);
        String commitSha = json.path("commitSha").asText("");
        return new BranchRefResponse(respRepoId, linkVersion, returnedRef, commitSha);
    }

    public CommitCompareResponse compareCommits(UUID repositoryId, String baseSha, String headSha) {
        String uri = baseUrl() + "/internal/v1/repositories/" + repositoryId
                + "/compare?base=" + URLEncoder.encode(baseSha, StandardCharsets.UTF_8)
                + "&head=" + URLEncoder.encode(headSha, StandardCharsets.UTF_8);
        HttpResponse<String> response = sendJsonGet(uri);
        JsonNode json = parseJsonObject(response.body(), "compareCommits");
        long headerVersion = parseRequiredLinkVersionHeader(response);
        UUID respRepoId = requireUuid(json, "repositoryId");
        long linkVersion = requirePositiveLong(json, "linkVersion");
        requireMatchingHeaderVersion(headerVersion, linkVersion, "compareCommits");

        List<CompareChangedFileDto> files = new ArrayList<>();
        JsonNode arr = json.path("changedFiles");
        if (arr.isArray()) {
            for (JsonNode n : arr) {
                files.add(new CompareChangedFileDto(
                        n.path("path").asText(""),
                        n.path("changeType").asText("MODIFIED"),
                        n.hasNonNull("previousPath") ? n.get("previousPath").asText() : null,
                        n.hasNonNull("blobSha") ? n.get("blobSha").asText() : null,
                        n.path("additions").asInt(0),
                        n.path("deletions").asInt(0)
                ));
            }
        }
        return new CommitCompareResponse(
                respRepoId,
                linkVersion,
                json.path("status").asText("unknown"),
                json.path("aheadBy").asInt(0),
                json.path("behindBy").asInt(0),
                json.path("totalCommits").asInt(0),
                json.path("truncated").asBoolean(false),
                json.path("retrievalStatus").asText("COMPLETE"),
                List.copyOf(files)
        );
    }

    public RepositoryTreeResponse getTree(UUID repositoryId, String commitSha, boolean recursive) {
        String uri = baseUrl() + "/internal/v1/repositories/" + repositoryId
                + "/tree?ref=" + URLEncoder.encode(commitSha, StandardCharsets.UTF_8)
                + "&recursive=" + recursive;
        HttpResponse<String> response = sendJsonGet(uri);
        JsonNode json = parseJsonObject(response.body(), "getTree");
        long headerVersion = parseRequiredLinkVersionHeader(response);
        UUID respRepoId = requireUuid(json, "repositoryId");
        long linkVersion = requirePositiveLong(json, "linkVersion");
        requireMatchingHeaderVersion(headerVersion, linkVersion, "getTree");

        List<TreeEntryDto> entries = new ArrayList<>();
        JsonNode arr = json.path("entries");
        if (arr.isArray()) {
            for (JsonNode n : arr) {
                entries.add(new TreeEntryDto(
                        n.path("path").asText(""),
                        n.path("sha").asText(""),
                        n.path("mode").asText(""),
                        n.path("entryType").asText("BLOB"),
                        n.hasNonNull("size") ? n.get("size").asLong() : null
                ));
            }
        }
        return new RepositoryTreeResponse(
                respRepoId,
                linkVersion,
                json.path("treeSha").asText(commitSha),
                json.path("truncated").asBoolean(false),
                json.path("retrievalStatus").asText("COMPLETE"),
                List.copyOf(entries)
        );
    }

    /**
     * Fetches blobs in bounded batches (<= configured blobBatchSize, max 50 per Git Service contract).
     */
    public BlobBatchResponse fetchBlobs(UUID repositoryId, String commitSha, List<BlobRequestItem> items) {
        if (items == null || items.isEmpty()) {
            return new BlobBatchResponse(repositoryId, 0L, "COMPLETE", List.of());
        }
        int maxBatch = Math.min(50, Math.max(1, contextProperties.getSnapshot().getBlobBatchSize()));
        List<BlobBatchItemResult> combined = new ArrayList<>(items.size());
        long observedLinkVersion = -1L;
        boolean anyPartial = false;

        for (int start = 0; start < items.size(); start += maxBatch) {
            List<BlobRequestItem> slice = items.subList(start, Math.min(items.size(), start + maxBatch));
            BlobBatchResponse batchResp = fetchSingleBlobBatch(repositoryId, commitSha, slice);
            if (!repositoryId.equals(batchResp.repositoryId())) {
                throw recordAndCreate(ErrorCategory.MALFORMED_RESPONSE, 200, "REPOSITORY_ID_MISMATCH",
                        "Mismatched repositoryId in /blobs response", null, null);
            }
            if (observedLinkVersion < 0L) {
                observedLinkVersion = batchResp.linkVersion();
            } else if (observedLinkVersion != batchResp.linkVersion()) {
                throw recordAndCreate(ErrorCategory.REPOSITORY_UNLINKED_OR_INACTIVE, 409, "LINK_VERSION_CHANGED_MID_BATCH",
                        "Repository linkVersion changed between blob batches", null, null);
            }
            if (!"COMPLETE".equalsIgnoreCase(batchResp.retrievalStatus())) {
                anyPartial = true;
            }
            combined.addAll(batchResp.items());
        }

        return new BlobBatchResponse(
                repositoryId,
                observedLinkVersion,
                anyPartial ? "PARTIAL" : "COMPLETE",
                List.copyOf(combined)
        );
    }

    /**
     * Opens a streaming gzip tarball response for the exact immutable commitSha.
     * Registers a cancellation hook on leaseHandle so the HTTP InputStream is closed immediately on lease loss.
     */
    public OpenedArchiveStream openArchiveStream(UUID repositoryId, String commitSha, JobLeaseHandle leaseHandle) {
        String uri = baseUrl() + "/internal/v1/repositories/" + repositoryId
                + "/archive?ref=" + URLEncoder.encode(commitSha, StandardCharsets.UTF_8);
        String serviceJwt = authTokenClient.getServiceToken(GIT_SERVICE_AUDIENCE, Set.of(SCOPE_GIT_CONTENT_READ));

        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder()
                .uri(URI.create(uri))
                .timeout(contextProperties.getSnapshot().getReadTimeout())
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + serviceJwt)
                .header(HttpHeaders.ACCEPT, "application/gzip")
                .GET();
        applyCorrelationHeader(reqBuilder);

        HttpResponse<InputStream> response;
        try {
            response = httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofInputStream());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw recordAndCreate(ErrorCategory.TRANSIENT_UPSTREAM_ERROR, 0, "ARCHIVE_STREAM_INTERRUPTED",
                    "Archive stream request interrupted", null, ex);
        } catch (IOException ex) {
            throw recordAndCreate(ErrorCategory.TRANSIENT_UPSTREAM_ERROR, 0, "ARCHIVE_STREAM_IO_ERROR",
                    "Archive stream request failed: " + ex.getClass().getSimpleName(), null, ex);
        }

        int status = response.statusCode();
        if (status != 200) {
            String errBody = readBoundedErrorBody(response.body());
            throw mapHttpError(status, response.headers(), errBody, "openArchiveStream");
        }

        long linkVersion = parseRequiredLinkVersionHeader(response);
        OptionalLong contentLengthOpt = response.headers().firstValueAsLong(HttpHeaders.CONTENT_LENGTH);
        long contentLength = contentLengthOpt.orElse(-1L);
        long maxCompressed = contextProperties.getSnapshot().getMaxCompressedBytes();
        if (contentLength > maxCompressed) {
            closeQuietly(response.body());
            throw recordAndCreate(ErrorCategory.ARCHIVE_LIMIT_EXCEEDED, 413, "ARCHIVE_SIZE_LIMIT_EXCEEDED",
                    "Upstream archive Content-Length (" + contentLength + ") exceeds limit of " + maxCompressed, null, null);
        }

        InputStream bodyStream = response.body();
        if (leaseHandle != null) {
            leaseHandle.onCancellation(() -> closeQuietly(bodyStream));
        }
        return new OpenedArchiveStream(bodyStream, contentLength, linkVersion);
    }

    private BlobBatchResponse fetchSingleBlobBatch(UUID repositoryId, String commitSha, List<BlobRequestItem> batch) {
        String uri = baseUrl() + "/internal/v1/repositories/" + repositoryId + "/blobs";
        String serviceJwt = authTokenClient.getServiceToken(GIT_SERVICE_AUDIENCE, Set.of(SCOPE_GIT_CONTENT_READ));
        String payload;
        try {
            payload = objectMapper.writeValueAsString(Map.of("ref", commitSha, "items", batch));
        } catch (Exception ex) {
            throw recordAndCreate(ErrorCategory.MALFORMED_RESPONSE, 0, "BLOB_REQUEST_SERIALIZATION_FAILED",
                    "Failed to serialize blob batch request", null, ex);
        }

        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder()
                .uri(URI.create(uri))
                .timeout(contextProperties.getSnapshot().getReadTimeout())
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + serviceJwt)
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)
                .header(HttpHeaders.ACCEPT, MediaType.APPLICATION_JSON_VALUE)
                .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8));
        applyCorrelationHeader(reqBuilder);

        HttpResponse<String> response = executeStringRequest(reqBuilder.build(), "fetchBlobs");
        JsonNode json = parseJsonObject(response.body(), "fetchBlobs");
        long headerVersion = parseRequiredLinkVersionHeader(response);
        UUID respRepoId = requireUuid(json, "repositoryId");
        long linkVersion = requirePositiveLong(json, "linkVersion");
        requireMatchingHeaderVersion(headerVersion, linkVersion, "fetchBlobs");

        List<BlobBatchItemResult> results = new ArrayList<>();
        JsonNode arr = json.path("items");
        if (arr.isArray()) {
            for (JsonNode n : arr) {
                results.add(new BlobBatchItemResult(
                        n.path("path").asText(""),
                        n.hasNonNull("blobSha") ? n.get("blobSha").asText() : null,
                        n.path("status").asText("NOT_FOUND"),
                        n.path("sizeBytes").asLong(0L),
                        n.hasNonNull("content") ? n.get("content").asText() : null
                ));
            }
        }
        return new BlobBatchResponse(respRepoId, linkVersion, json.path("retrievalStatus").asText("COMPLETE"), List.copyOf(results));
    }

    private HttpResponse<String> sendJsonGet(String uri) {
        String serviceJwt = authTokenClient.getServiceToken(GIT_SERVICE_AUDIENCE, Set.of(SCOPE_GIT_CONTENT_READ));
        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder()
                .uri(URI.create(uri))
                .timeout(contextProperties.getSnapshot().getReadTimeout())
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + serviceJwt)
                .header(HttpHeaders.ACCEPT, MediaType.APPLICATION_JSON_VALUE)
                .GET();
        applyCorrelationHeader(reqBuilder);
        return executeStringRequest(reqBuilder.build(), "GET");
    }

    private HttpResponse<String> executeStringRequest(HttpRequest request, String operation) {
        HttpResponse<String> response;
        try {
            response = httpClient.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw recordAndCreate(ErrorCategory.TRANSIENT_UPSTREAM_ERROR, 0, "GIT_REQUEST_INTERRUPTED",
                    "Git Service " + operation + " interrupted", null, ex);
        } catch (IOException ex) {
            throw recordAndCreate(ErrorCategory.TRANSIENT_UPSTREAM_ERROR, 0, "GIT_REQUEST_IO_ERROR",
                    "Git Service " + operation + " failed: " + ex.getClass().getSimpleName(), null, ex);
        }
        if (response.statusCode() != 200) {
            throw mapHttpError(response.statusCode(), response.headers(), response.body(), operation);
        }
        return response;
    }

    private GitUpstreamException mapHttpError(int status, java.net.http.HttpHeaders headers, String body, String operation) {
        String extractedCode = extractProblemErrorCode(body);
        if (status == 401 || status == 403) {
            return recordAndCreate(ErrorCategory.AUTH_FAILURE, status,
                    extractedCode != null ? extractedCode : "GIT_AUTH_FAILURE",
                    "Git Service authentication/authorization rejected during " + operation, null, null);
        }
        if (status == 404) {
            return recordAndCreate(ErrorCategory.NOT_FOUND_OR_REF_MISSING, status,
                    extractedCode != null ? extractedCode : "GIT_NOT_FOUND",
                    "Git Service resource or reference not found during " + operation, null, null);
        }
        if (status == 409) {
            return recordAndCreate(ErrorCategory.REPOSITORY_UNLINKED_OR_INACTIVE, status,
                    extractedCode != null ? extractedCode : "REPOSITORY_UNLINKED_OR_INACTIVE",
                    "Repository is unlinked or inactive during " + operation, null, null);
        }
        if (status == 413) {
            return recordAndCreate(ErrorCategory.ARCHIVE_LIMIT_EXCEEDED, status,
                    extractedCode != null ? extractedCode : "ARCHIVE_SIZE_LIMIT_EXCEEDED",
                    "Git Service archive size limit exceeded during " + operation, null, null);
        }
        if (status == 423) {
            return recordAndCreate(ErrorCategory.INSTALLATION_SUSPENDED, status,
                    extractedCode != null ? extractedCode : "INSTALLATION_SUSPENDED",
                    "GitHub installation suspended during " + operation, null, null);
        }
        if (status == 429) {
            Integer retryAfter = parseRetryAfterSeconds(headers);
            return recordAndCreate(ErrorCategory.RATE_LIMITED, status,
                    extractedCode != null ? extractedCode : "GIT_RATE_LIMITED",
                    "Git Service rate limited during " + operation, retryAfter != null ? retryAfter : 30, null);
        }
        return recordAndCreate(ErrorCategory.TRANSIENT_UPSTREAM_ERROR, status,
                extractedCode != null ? extractedCode : "GIT_UPSTREAM_HTTP_" + status,
                "Git Service returned HTTP " + status + " during " + operation, null, null);
    }

    private GitUpstreamException recordAndCreate(
            ErrorCategory category, int httpStatus, String errorCode, String message, Integer retryAfter, Throwable cause
    ) {
        snapshotMetrics.recordGitUpstreamError(category.name());
        return new GitUpstreamException(category, httpStatus, errorCode, message, retryAfter, cause);
    }

    private JsonNode parseJsonObject(String raw, String operation) {
        if (raw == null || raw.isBlank()) {
            throw recordAndCreate(ErrorCategory.MALFORMED_RESPONSE, 200, "EMPTY_GIT_RESPONSE",
                    "Empty response from Git Service during " + operation, null, null);
        }
        try {
            JsonNode node = objectMapper.readTree(raw);
            if (node == null || !node.isObject()) {
                throw recordAndCreate(ErrorCategory.MALFORMED_RESPONSE, 200, "MALFORMED_GIT_RESPONSE",
                        "Non-object JSON from Git Service during " + operation, null, null);
            }
            return node;
        } catch (GitUpstreamException ex) {
            throw ex;
        } catch (Exception ex) {
            throw recordAndCreate(ErrorCategory.MALFORMED_RESPONSE, 200, "MALFORMED_GIT_JSON",
                    "Unparseable JSON from Git Service during " + operation, null, ex);
        }
    }

    private long parseRequiredLinkVersionHeader(HttpResponse<?> response) {
        OptionalLong header = response.headers().firstValueAsLong(LINK_VERSION_HEADER);
        if (header.isEmpty() || header.getAsLong() < 1L) {
            throw recordAndCreate(ErrorCategory.MALFORMED_RESPONSE, response.statusCode(), "MISSING_LINK_VERSION_HEADER",
                    "Missing or invalid X-Vorix-Link-Version header from Git Service", null, null);
        }
        return header.getAsLong();
    }

    private void requireMatchingHeaderVersion(long headerVersion, long bodyVersion, String operation) {
        if (headerVersion != bodyVersion) {
            throw recordAndCreate(ErrorCategory.MALFORMED_RESPONSE, 200, "LINK_VERSION_HEADER_MISMATCH",
                    "Mismatched X-Vorix-Link-Version header vs body during " + operation, null, null);
        }
    }

    private UUID requireUuid(JsonNode node, String field) {
        JsonNode f = node.get(field);
        if (f == null || !f.isTextual()) {
            throw recordAndCreate(ErrorCategory.MALFORMED_RESPONSE, 200, "MISSING_FIELD",
                    "Missing UUID field " + field + " in Git Service response", null, null);
        }
        try {
            return UUID.fromString(f.asText().trim());
        } catch (IllegalArgumentException ex) {
            throw recordAndCreate(ErrorCategory.MALFORMED_RESPONSE, 200, "INVALID_UUID",
                    "Invalid UUID field " + field + " in Git Service response", null, ex);
        }
    }

    private long requirePositiveLong(JsonNode node, String field) {
        JsonNode f = node.get(field);
        if (f == null || !f.isIntegralNumber() || f.asLong() < 1L) {
            throw recordAndCreate(ErrorCategory.MALFORMED_RESPONSE, 200, "INVALID_FIELD",
                    "Missing or non-positive integer field " + field + " in Git Service response", null, null);
        }
        return f.asLong();
    }

    private String extractProblemErrorCode(String body) {
        if (body == null || body.isBlank()) {
            return null;
        }
        try {
            JsonNode node = objectMapper.readTree(body);
            if (node != null && node.isObject() && node.hasNonNull("errorCode")) {
                return node.get("errorCode").asText();
            }
        } catch (Exception ignored) {
        }
        return null;
    }

    private static Integer parseRetryAfterSeconds(java.net.http.HttpHeaders headers) {
        return headers.firstValue("Retry-After")
                .map(String::trim)
                .map(val -> {
                    try {
                        int sec = Integer.parseInt(val);
                        return sec > 0 ? Math.min(sec, 3600) : null;
                    } catch (NumberFormatException ex) {
                        return null;
                    }
                })
                .orElse(null);
    }

    private static void applyCorrelationHeader(HttpRequest.Builder builder) {
        String corr = MDC.get(CorrelationIdFilter.MDC_KEY);
        if (CorrelationIdFilter.isValid(corr)) {
            builder.header(CorrelationIdFilter.CORRELATION_HEADER, corr);
        }
    }

    private String baseUrl() {
        String url = securityProperties.getAuthority().getGitServiceBaseUrl();
        return url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
    }

    private static String readBoundedErrorBody(InputStream in) {
        if (in == null) {
            return "";
        }
        try (in) {
            byte[] buf = in.readNBytes(2048);
            return new String(buf, StandardCharsets.UTF_8);
        } catch (IOException ignored) {
            return "";
        }
    }

    private static void closeQuietly(InputStream in) {
        if (in != null) {
            try {
                in.close();
            } catch (IOException ignored) {
            }
        }
    }
}
