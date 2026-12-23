package com.vorix.contextservice.infrastructure.observability;

import com.vorix.contextservice.domain.enums.FileTier;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Low-cardinality Micrometer observability for C4 snapshot acquisition, secure extraction,
 * snapshot reuse, staging cleanup, and Git Service upstream errors.
 * Never attaches projectId, repositoryId, jobId, snapshotId, or file paths to metric tags.
 */
@Component
@RequiredArgsConstructor
public class ContextSnapshotMetrics {

    private final MeterRegistry meterRegistry;

    public void recordAttempt(String strategy) {
        meterRegistry.counter("vorix.context.snapshot.attempts_total",
                "strategy", safeTag(strategy)).increment();
    }

    public void recordOutcome(String strategy, String outcome, long durationNanos) {
        meterRegistry.counter("vorix.context.snapshot.outcomes_total",
                "strategy", safeTag(strategy),
                "outcome", safeTag(outcome)).increment();
        Timer.builder("vorix.context.snapshot.duration")
                .tag("strategy", safeTag(strategy))
                .tag("outcome", safeTag(outcome))
                .register(meterRegistry)
                .record(Math.max(0L, durationNanos), TimeUnit.NANOSECONDS);
    }

    public void recordArchiveBytes(long bytes) {
        if (bytes > 0) {
            meterRegistry.counter("vorix.context.snapshot.archive_bytes_total").increment(bytes);
        }
    }

    public void recordExtractedBytes(long bytes) {
        if (bytes > 0) {
            meterRegistry.counter("vorix.context.snapshot.extracted_bytes_total").increment(bytes);
        }
    }

    public void recordFilesDiscovered(FileTier tier, int count) {
        if (count > 0) {
            meterRegistry.counter("vorix.context.snapshot.files_discovered_total",
                    "tier", tier != null ? tier.name() : "UNKNOWN").increment(count);
        }
    }

    public void recordExtractionFailure(String reason) {
        meterRegistry.counter("vorix.context.snapshot.extraction_failures_total",
                "reason", safeTag(reason)).increment();
    }

    public void recordResourceLimitViolation(String limit) {
        meterRegistry.counter("vorix.context.snapshot.resource_limit_violations_total",
                "limit", safeTag(limit)).increment();
    }

    public void recordSnapshotReused() {
        meterRegistry.counter("vorix.context.snapshot.reused_total").increment();
    }

    public void recordCleanup(String outcome) {
        meterRegistry.counter("vorix.context.snapshot.cleanup_total",
                "outcome", safeTag(outcome)).increment();
    }

    public void recordStaleFenceRejection() {
        meterRegistry.counter("vorix.context.snapshot.stale_fence_rejections_total").increment();
    }

    public void recordGitUpstreamError(String category) {
        meterRegistry.counter("vorix.context.snapshot.git_upstream_errors_total",
                "category", safeTag(category)).increment();
    }

    public void recordFallbackToFullArchive(String reason) {
        meterRegistry.counter("vorix.context.snapshot.full_archive_fallbacks_total",
                "reason", safeTag(reason)).increment();
    }

    public void recordReuseRace() {
        meterRegistry.counter("vorix.context.snapshot.reuse_races_total").increment();
    }

    public void recordSnapshotExpired() {
        meterRegistry.counter("vorix.context.snapshot.expired_total").increment();
    }

    public void recordWorkspaceAccessFailure(String reason) {
        meterRegistry.counter("vorix.context.snapshot.workspace_access_failures_total",
                "reason", safeTag(reason)).increment();
    }

    private static String safeTag(String raw) {
        return (raw == null || raw.isBlank()) ? "UNKNOWN" : raw.trim();
    }
}
