package com.vorix.contextservice.job;

import com.vorix.contextservice.config.ContextInstanceIdentity;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.infrastructure.observability.ContextIngestionAndJobMetrics;
import com.vorix.contextservice.persistence.repository.ContextOutboxJdbcRepository;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodic crash-recovery and deferred-job sweep scheduler (C3.4).
 *
 * Recovers expired RUNNING leases left by crashed replicas (incrementing fencing_token so the
 * crashed worker can never commit stale updates if it later wakes up), exhausts jobs at max attempts
 * into FAILED, sweeps DEFERRED_AWAITING_LINK / ineligible jobs, and refreshes Micrometer gauges.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class IndexingJobRecoveryScheduler {

    public record RecoveryCycleResult(
            int recoveredToRetryCount,
            int exhaustedToFailedCount,
            int deferredAndIneligibleSweptCount
    ) {
    }

    private final ContextProperties contextProperties;
    private final ContextInstanceIdentity instanceIdentity;
    private final IndexingJobJdbcRepository jobRepository;
    private final ContextOutboxJdbcRepository outboxRepository;
    private final ContextIngestionAndJobMetrics metrics;

    private ScheduledExecutorService recoveryScheduler;

    @PostConstruct
    void startRecoveryScheduler() {
        if (!contextProperties.getWorkers().isPollEnabled()) {
            return;
        }
        long intervalMs = Math.max(500L, contextProperties.getJobs().getRecoveryInterval().toMillis());
        this.recoveryScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "context-job-recovery-" + instanceIdentity.instanceId());
            t.setDaemon(true);
            return t;
        });
        this.recoveryScheduler.scheduleWithFixedDelay(this::runScheduledRecovery, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    void stopRecoveryScheduler() {
        if (recoveryScheduler != null) {
            recoveryScheduler.shutdownNow();
        }
    }

    public RecoveryCycleResult recoverOnce() {
        ContextProperties.JobsProperties cfg = contextProperties.getJobs();
        int batchSize = Math.max(10, cfg.getClaimBatchSize() * 4);
        double retryBackoffSeconds = Math.max(0.0, cfg.getRetryInitialDelay().toMillis() / 1000.0);

        List<UUID> recovered = jobRepository.recoverExpiredRunningToRetry(retryBackoffSeconds, batchSize);
        List<UUID> exhausted = jobRepository.exhaustExpiredRunningToFailed(batchSize);
        int swept = jobRepository.sweepDeferredAndIneligibleJobs(Math.max(1L, cfg.getDeferredMaxWait().toSeconds()));

        int totalExpired = recovered.size() + exhausted.size();
        if (totalExpired > 0) {
            metrics.recordLeaseExpirations(totalExpired, recovered.size(), exhausted.size());
            log.warn("Recovered {} expired indexing job lease(s) to RETRY_WAIT and exhausted {} to FAILED.",
                    recovered.size(), exhausted.size());
        }

        metrics.refreshGauges(jobRepository, outboxRepository);
        return new RecoveryCycleResult(recovered.size(), exhausted.size(), swept);
    }

    private void runScheduledRecovery() {
        try {
            recoverOnce();
        } catch (Exception ex) {
            log.error("Job recovery cycle failed: {}", RetryBackoffPolicy.sanitizeDiagnosticDetail(ex));
        }
    }
}
