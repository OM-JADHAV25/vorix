package com.vorix.contextservice.security.jwt;

import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.security.jwt.RevocationStateService.ApplyResult;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Orchestrates emergency revocation state initialization and freshness verification prior to readiness UP (AUDIT-04).
 *
 * Freshness contract:
 * 1. Persisted PostgreSQL state (jwt_revocation_state) is ALWAYS loaded and cryptographically verified
 *    as a monotonic floor (keeping previously revoked kids enforced across restarts), but NEVER satisfies
 *    current freshness on its own when requireBootstrap=true.
 * 2. When kafkaEnabled=true, freshness is established once the Kafka revocation consumer connects and
 *    catches up to the broker's startup high-watermark on vorix.security.key-revocations (or when a
 *    Channel 2 manifest is verified at >= persistedSeq with iat within kafkaOutageFallbackMaxManifestAge).
 * 3. When kafkaEnabled=false, freshness requires a valid root-signed Channel 2 manifest (inline, file,
 *    or HTTP fallback) at >= persistedSeq passing exp and optional maxBootstrapManifestAge.
 * 4. An older static manifest (REJECTED_LOWER_SEQ) never overwrites a higher persisted DB sequence and
 *    does not poison Kafka-based catch-up, while invalid/forged/expired manifests always fail closed.
 */
@Slf4j
@Service
public class RevocationBootstrapService {

    private final ContextSecurityProperties securityProperties;
    private final RevocationStateService revocationStateService;
    private final HttpClient httpClient;

    private volatile boolean hardBootstrapFailure = false;

    public RevocationBootstrapService(
            ContextSecurityProperties securityProperties,
            RevocationStateService revocationStateService
    ) {
        this.securityProperties = securityProperties;
        this.revocationStateService = revocationStateService;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(securityProperties.getJwt().getConnectTimeout())
                .build();
    }

    @PostConstruct
    public void initialize() {
        rebootstrap();
    }

    public synchronized boolean rebootstrap() {
        revocationStateService.loadStaticDenylist();
        revocationStateService.loadRootPublicKeysFromConfig();
        boolean dbCleanOrVerified = revocationStateService.loadAndVerifyPersistedState();

        ContextSecurityProperties.RevocationProperties revProps = securityProperties.getRevocation();
        boolean requireBootstrap = revProps.isRequireBootstrap();
        boolean kafkaEnabled = revProps.isKafkaEnabled();
        Duration configuredMaxAge = revProps.getMaxBootstrapManifestAge();
        Duration kafkaFallbackMaxAge = revProps.getKafkaOutageFallbackMaxManifestAge();

        boolean channel2VerifiedAtCurrentSeq = false;
        boolean channel2FreshForKafkaOutage = false;
        boolean channel2FetchFailed = false;
        boolean hardFailure = !dbCleanOrVerified;

        boolean staticConfigured = hasConfiguredStaticManifest();
        if (staticConfigured) {
            String configuredJws = resolveConfiguredManifestJws();
            if (configuredJws == null || configuredJws.isBlank()) {
                hardFailure = true;
                log.error("Configured revocation manifest source could not be read; failing closed.");
            } else {
                ApplyResult result = revocationStateService.applySignedRevocationJws(
                        configuredJws, "bootstrap-config", configuredMaxAge
                );
                if (result == ApplyResult.APPLIED || result == ApplyResult.IDEMPOTENT_DUPLICATE) {
                    channel2VerifiedAtCurrentSeq = true;
                    channel2FreshForKafkaOutage = revocationStateService.isManifestFreshWithin(
                            configuredJws, kafkaFallbackMaxAge
                    );
                } else if (result == ApplyResult.REJECTED_LOWER_SEQ) {
                    log.warn("Configured static revocation manifest has lower sequence than persisted state; "
                            + "preserving higher persisted sequence and awaiting live freshness.");
                } else {
                    hardFailure = true;
                    log.error("Configured bootstrap revocation manifest failed with result={}.", result);
                }
            }
        }

        boolean httpFallbackConfigured = revProps.getFallbackManifestUri() != null
                && !revProps.getFallbackManifestUri().isBlank();
        if (!channel2VerifiedAtCurrentSeq && !hardFailure && httpFallbackConfigured) {
            String fallbackJws = fetchFallbackManifestIfConfigured();
            if (fallbackJws == null || fallbackJws.isBlank()) {
                channel2FetchFailed = true;
                log.warn("Authoritative HTTP revocation fallback {} is unavailable.", revProps.getFallbackManifestUri());
            } else {
                ApplyResult result = revocationStateService.applySignedRevocationJws(
                        fallbackJws, "bootstrap-http-fallback", configuredMaxAge
                );
                if (result == ApplyResult.APPLIED || result == ApplyResult.IDEMPOTENT_DUPLICATE) {
                    channel2VerifiedAtCurrentSeq = true;
                    channel2FreshForKafkaOutage = revocationStateService.isManifestFreshWithin(
                            fallbackJws, kafkaFallbackMaxAge
                    );
                } else if (result == ApplyResult.REJECTED_LOWER_SEQ) {
                    log.warn("HTTP fallback revocation manifest has lower sequence than persisted state; "
                            + "preserving higher persisted sequence.");
                } else {
                    hardFailure = true;
                    log.error("HTTP fallback revocation manifest failed with result={}.", result);
                }
            }
        }

        this.hardBootstrapFailure = hardFailure;

        boolean freshnessReady;
        if (hardFailure || revocationStateService.hasUnpersistedRevocationFailure()) {
            freshnessReady = false;
        } else if (!requireBootstrap) {
            freshnessReady = true;
        } else if (!revocationStateService.hasRootPublicKeys() || !revocationStateService.hasVerifiedBaseline()) {
            freshnessReady = false;
        } else if (!kafkaEnabled) {
            // Persisted DB alone never proves current freshness when requireBootstrap=true
            freshnessReady = channel2VerifiedAtCurrentSeq && !channel2FetchFailed;
        } else {
            // When Kafka is enabled, require Kafka HWM catch-up OR a fresh Channel 2 Kafka-outage fallback
            freshnessReady = revocationStateService.isKafkaCatchUpComplete()
                    || (channel2VerifiedAtCurrentSeq && channel2FreshForKafkaOutage && !channel2FetchFailed);
        }

        revocationStateService.markFreshnessEstablished(freshnessReady);
        boolean ready = !requireBootstrap ? !hardFailure : revocationStateService.isBootstrapped();
        if (!ready) {
            log.warn("Revocation bootstrap pending/incomplete (requireBootstrap={}, kafkaEnabled={}, "
                            + "kafkaCaughtUp={}, hasBaseline={}, channel2Verified={}, channel2FetchFailed={}). "
                            + "Readiness will remain DOWN.",
                    requireBootstrap, kafkaEnabled, revocationStateService.isKafkaCatchUpComplete(),
                    revocationStateService.hasVerifiedBaseline(), channel2VerifiedAtCurrentSeq, channel2FetchFailed);
        } else {
            log.info("Revocation bootstrap complete (highestRevocationSeq={}, revokedKidsCount={}).",
                    revocationStateService.getHighestAcceptedSeq(), revocationStateService.getRevokedKids().size());
        }
        return ready;
    }

    public boolean hasHardBootstrapFailure() {
        return hardBootstrapFailure;
    }

    private boolean hasConfiguredStaticManifest() {
        String inline = securityProperties.getRevocation().getSignedManifestJws();
        String path = securityProperties.getRevocation().getSignedManifestPath();
        return (inline != null && !inline.isBlank()) || (path != null && !path.isBlank());
    }

    private String resolveConfiguredManifestJws() {
        String inline = securityProperties.getRevocation().getSignedManifestJws();
        if (inline != null && !inline.isBlank()) {
            return inline.trim();
        }
        String path = securityProperties.getRevocation().getSignedManifestPath();
        if (path != null && !path.isBlank()) {
            String trimmed = path.trim();
            if (trimmed.toLowerCase().startsWith("classpath:")) {
                log.error("Rejecting classpath revocation manifest path; external filesystem path required.");
                return null;
            }
            try {
                Path p = Path.of(trimmed);
                if (Files.isRegularFile(p)) {
                    return Files.readString(p, StandardCharsets.UTF_8).trim();
                }
            } catch (Exception ex) {
                log.error("Failed reading revocation manifest file: {}", ex.getMessage());
            }
        }
        return null;
    }

    private String fetchFallbackManifestIfConfigured() {
        String uri = securityProperties.getRevocation().getFallbackManifestUri();
        if (uri == null || uri.isBlank()) {
            return null;
        }
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(uri.trim()))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 200 && response.body() != null && !response.body().isBlank()) {
                return response.body().trim();
            }
        } catch (Exception ex) {
            log.warn("Fallback revocation manifest fetch failed: {}", ex.getMessage());
        }
        return null;
    }
}
