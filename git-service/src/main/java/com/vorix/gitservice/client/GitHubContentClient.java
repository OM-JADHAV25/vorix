package com.vorix.gitservice.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.vorix.gitservice.exception.VorixProblemException;
import com.vorix.gitservice.service.github.InstallationTokenService;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * GitHub content transport client enforcing primary & secondary rate-limit protection (S3 / Q-E3),
 * Retry-After propagation, and per-installation concurrency bulkhead.
 */
@Slf4j
@Component
public class GitHubContentClient {

    public record GitHubJsonResult(int statusCode, JsonNode body, HttpHeaders headers) {
    }

    public record GitHubArchiveStream(InputStream stream, long contentLength) {
    }

    private final InstallationTokenService installationTokenService;
    private final com.fasterxml.jackson.databind.ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;
    private final HttpClient shortClient;
    private final HttpClient streamingClient;
    private final ConcurrentHashMap<Long, Semaphore> installationBulkheads = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Long> lastPrimaryRemaining = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Instant> rateLimitBlockedUntil = new ConcurrentHashMap<>();

    @Value("${vorix.github.api-base-url:https://api.github.com}")
    private String githubApiBaseUrl = "https://api.github.com";

    @Value("${vorix.github.rate-limit.reserve-floor:100}")
    private int primaryReserveFloor = 100;

    @Value("${vorix.github.rate-limit.max-concurrent-per-installation:8}")
    private int maxConcurrentPerInstallation = 8;

    public GitHubContentClient(
            InstallationTokenService installationTokenService,
            com.fasterxml.jackson.databind.ObjectMapper objectMapper,
            ObjectProvider<MeterRegistry> meterRegistryProvider
    ) {
        this.installationTokenService = installationTokenService;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        this.shortClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
        this.streamingClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NORMAL)
                .build();
    }

    public JsonNode getJson(Long githubInstallationId, String relativePath) {
        return executeWithBulkheadAndRateLimit(githubInstallationId, () -> {
            String token = installationTokenService.getAccessToken(githubInstallationId);
            int maxAttempts = 3;
            for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                try {
                    HttpRequest req = HttpRequest.newBuilder(URI.create(githubApiBaseUrl + relativePath))
                            .timeout(Duration.ofSeconds(15))
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                            .header(HttpHeaders.ACCEPT, "application/vnd.github+json")
                            .header("X-GitHub-Api-Version", "2022-11-28")
                            .GET()
                            .build();
                    HttpResponse<String> resp = shortClient.send(req, HttpResponse.BodyHandlers.ofString());
                    inspectRateLimitHeaders(githubInstallationId, resp.statusCode(), resp.headers(), resp.body());

                    if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                        return objectMapper.readTree(resp.body());
                    }
                    if (resp.statusCode() == 404) {
                        throw new VorixProblemException(HttpStatus.NOT_FOUND, "GITHUB_RESOURCE_NOT_FOUND",
                                "Not Found", "Requested GitHub resource was not found: " + relativePath);
                    }
                    if ((resp.statusCode() == 502 || resp.statusCode() == 503 || resp.statusCode() == 504) && attempt < maxAttempts) {
                        sleepBackoff(attempt);
                        continue;
                    }
                    throw new VorixProblemException(HttpStatus.BAD_GATEWAY, "GITHUB_UPSTREAM_ERROR",
                            "Bad Gateway", "GitHub API returned status " + resp.statusCode());
                } catch (VorixProblemException ex) {
                    throw ex;
                } catch (Exception ex) {
                    if (attempt == maxAttempts) {
                        throw new VorixProblemException(HttpStatus.BAD_GATEWAY, "GITHUB_TRANSPORT_ERROR",
                                "Bad Gateway", "Failed to fetch from GitHub API: " + ex.getMessage());
                    }
                    sleepBackoff(attempt);
                }
            }
            throw new VorixProblemException(HttpStatus.BAD_GATEWAY, "GITHUB_TRANSPORT_ERROR",
                    "Bad Gateway", "Exhausted GitHub retries");
        });
    }

    public GitHubArchiveStream openTarballStream(Long githubInstallationId, String owner, String repo, String ref) {
        return executeWithBulkheadAndRateLimit(githubInstallationId, () -> {
            String token = installationTokenService.getAccessToken(githubInstallationId);
            String path = "/repos/" + owner + "/" + repo + "/tarball/" + ref;
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(githubApiBaseUrl + path))
                        .timeout(Duration.ofSeconds(90))
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                        .header(HttpHeaders.ACCEPT, "application/vnd.github+json")
                        .header("X-GitHub-Api-Version", "2022-11-28")
                        .GET()
                        .build();
                HttpResponse<InputStream> resp = streamingClient.send(req, HttpResponse.BodyHandlers.ofInputStream());
                inspectRateLimitHeaders(githubInstallationId, resp.statusCode(), resp.headers(), null);

                if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                    long contentLength = resp.headers().firstValueAsLong("Content-Length").orElse(-1L);
                    return new GitHubArchiveStream(resp.body(), contentLength);
                }
                resp.body().close();
                if (resp.statusCode() == 404) {
                    throw new VorixProblemException(HttpStatus.NOT_FOUND, "GITHUB_REF_NOT_FOUND",
                            "Not Found", "Git ref not found for archive: " + ref);
                }
                throw new VorixProblemException(HttpStatus.BAD_GATEWAY, "GITHUB_ARCHIVE_ERROR",
                        "Bad Gateway", "GitHub tarball endpoint returned status " + resp.statusCode());
            } catch (VorixProblemException ex) {
                throw ex;
            } catch (Exception ex) {
                throw new VorixProblemException(HttpStatus.BAD_GATEWAY, "GITHUB_ARCHIVE_TRANSPORT_ERROR",
                        "Bad Gateway", "Failed to stream GitHub archive: " + ex.getMessage());
            }
        });
    }

    public void inspectRateLimitHeaders(
            Long installationId,
            int statusCode,
            java.net.http.HttpHeaders headers,
            String bodySnippet
    ) {
        headers.firstValue("X-RateLimit-Remaining").ifPresent(val -> {
            try {
                long remaining = Long.parseLong(val.trim());
                lastPrimaryRemaining.put(installationId, remaining);
                if (remaining < primaryReserveFloor) {
                    long retryAfter = computeRetryAfterFromReset(headers);
                    rateLimitBlockedUntil.put(installationId, Instant.now().plusSeconds(retryAfter));
                    incrementCounter("vorix.github.rate_limit.primary_floor_hits");
                    throw new VorixProblemException(
                            HttpStatus.TOO_MANY_REQUESTS,
                            "GITHUB_PRIMARY_RATE_LIMIT_FLOOR",
                            "Too Many Requests",
                            "GitHub primary rate-limit reserve floor reached (remaining=" + remaining + ").",
                            retryAfter
                    );
                }
            } catch (NumberFormatException ignored) {
            }
        });

        boolean isSecondaryLimit = statusCode == 429
                || (statusCode == 403 && (headers.firstValue("Retry-After").isPresent()
                || (bodySnippet != null && bodySnippet.toLowerCase().contains("rate limit"))));
        if (isSecondaryLimit) {
            long retryAfter = headers.firstValue("Retry-After")
                    .map(s -> {
                        try { return Math.max(1L, Long.parseLong(s.trim())); } catch (Exception e) { return 60L; }
                    })
                    .orElseGet(() -> computeRetryAfterFromReset(headers));
            rateLimitBlockedUntil.put(installationId, Instant.now().plusSeconds(retryAfter));
            incrementCounter("vorix.github.rate_limit.secondary_hits");
            throw new VorixProblemException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "GITHUB_RATE_LIMIT_EXCEEDED",
                    "Too Many Requests",
                    "GitHub rate limit exceeded; honor Retry-After before retrying.",
                    retryAfter
            );
        }
    }

    private <T> T executeWithBulkheadAndRateLimit(Long installationId, Supplier<T> action) {
        Instant blockedUntil = rateLimitBlockedUntil.get(installationId);
        if (blockedUntil != null && Instant.now().isBefore(blockedUntil)) {
            long waitSec = Math.max(1L, Duration.between(Instant.now(), blockedUntil).toSeconds());
            throw new VorixProblemException(
                    HttpStatus.TOO_MANY_REQUESTS,
                    "GITHUB_RATE_LIMIT_COOLDOWN",
                    "Too Many Requests",
                    "GitHub installation is in rate-limit cooldown.",
                    waitSec
            );
        }

        Semaphore bulkhead = installationBulkheads.computeIfAbsent(
                installationId, id -> new Semaphore(Math.max(1, maxConcurrentPerInstallation))
        );
        boolean acquired = false;
        try {
            acquired = bulkhead.tryAcquire(2, TimeUnit.SECONDS);
            if (!acquired) {
                throw new VorixProblemException(HttpStatus.TOO_MANY_REQUESTS, "GITHUB_CONCURRENCY_BULKHEAD",
                        "Too Many Requests", "Per-installation GitHub concurrency bulkhead saturated.", 5L);
            }
            return action.get();
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new VorixProblemException(HttpStatus.SERVICE_UNAVAILABLE, "INTERRUPTED", "Service Unavailable", "Request interrupted.");
        } finally {
            if (acquired) {
                bulkhead.release();
            }
        }
    }

    private static long computeRetryAfterFromReset(java.net.http.HttpHeaders headers) {
        return headers.firstValue("X-RateLimit-Reset")
                .map(s -> {
                    try {
                        long resetEpoch = Long.parseLong(s.trim());
                        return Math.max(5L, resetEpoch - Instant.now().getEpochSecond());
                    } catch (Exception ex) {
                        return 60L;
                    }
                })
                .orElse(60L);
    }

    private void incrementCounter(String name) {
        if (meterRegistry != null) {
            meterRegistry.counter(name).increment();
        }
    }

    private static void sleepBackoff(int attempt) {
        try {
            Thread.sleep(250L * (1L << (attempt - 1)));
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }
}
