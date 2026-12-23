package com.vorix.contextservice.job;

import com.vorix.contextservice.config.ContextInstanceIdentity;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.FailureCategory;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.JobExecutionStage;
import com.vorix.contextservice.domain.enums.JobFenceResult;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.exception.AuthorizationDependencyUnavailableException;
import com.vorix.contextservice.infrastructure.observability.ContextIngestionAndJobMetrics;
import com.vorix.contextservice.job.IndexingJobProcessor.JobExecutionOutcome;
import com.vorix.contextservice.job.JobLeaseHandle.CancellationReason;
import com.vorix.contextservice.job.WorkerAuthorityVerifier.AuthorityCheckResult;
import com.vorix.contextservice.outbox.ContextOutboxService;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Distributed PostgreSQL-leased job execution engine (C3.4 + C3.5).
 *
 * Guarantees:
 * - Reuses C2's validated VORIX_INSTANCE_ID as worker owner identity.
 * - Claims jobs atomically via FOR UPDATE SKIP LOCKED.
 * - Renews leases periodically with fencing_token checks and interrupts worker threads immediately
 *   when lease ownership is lost or maxJobDuration expires.
 * - Commits fenced COMPLETED transition + transactional outbox record in a single PostgreSQL transaction.
 * - Applies bounded exponential backoff + jitter on transient failures and dead-letters (FAILED) on
 *   permanent failures or retry exhaustion, persisting sanitized diagnostics to context_indexing_job_errors.
 */
@Slf4j
@Component
public class IndexingJobExecutionEngine {

    public enum ExecutionOutcomeType {
        COMPLETED,
        CHECKPOINTED_SNAPSHOT_READY,
        RETRY_SCHEDULED,
        FAILED_DEAD_LETTER,
        CANCELLED,
        LEASE_LOST
    }

    public record JobExecutionReport(
            UUID jobId,
            long fencingToken,
            ExecutionOutcomeType outcomeType,
            JobFenceResult fenceResult
    ) {
    }

    private final ContextProperties contextProperties;
    private final ContextInstanceIdentity instanceIdentity;
    private final IndexingJobJdbcRepository jobRepository;
    private final ContextOutboxService outboxService;
    private final WorkerAuthorityVerifier workerAuthorityVerifier;
    private final ContextIngestionAndJobMetrics metrics;
    private final ObjectProvider<IndexingJobProcessor> processorProvider;
    private final TransactionTemplate requiresNewTx;

    private final Set<JobLeaseHandle> activeLeaseHandles = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean degraded = new AtomicBoolean(false);
    private final AtomicInteger consecutivePollFailures = new AtomicInteger(0);
    private final AtomicInteger activeWorkers = new AtomicInteger(0);

    private ExecutorService workerPool;
    private ScheduledExecutorService heartbeatScheduler;
    private ScheduledExecutorService pollScheduler;

    public IndexingJobExecutionEngine(
            ContextProperties contextProperties,
            ContextInstanceIdentity instanceIdentity,
            IndexingJobJdbcRepository jobRepository,
            ContextOutboxService outboxService,
            WorkerAuthorityVerifier workerAuthorityVerifier,
            ContextIngestionAndJobMetrics metrics,
            ObjectProvider<IndexingJobProcessor> processorProvider,
            PlatformTransactionManager transactionManager
    ) {
        this.contextProperties = contextProperties;
        this.instanceIdentity = instanceIdentity;
        this.jobRepository = jobRepository;
        this.outboxService = outboxService;
        this.workerAuthorityVerifier = workerAuthorityVerifier;
        this.metrics = metrics;
        this.processorProvider = processorProvider;
        this.requiresNewTx = new TransactionTemplate(transactionManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    @PostConstruct
    void startEngine() {
        int concurrency = Math.max(1, contextProperties.getWorkers().getConcurrency());
        AtomicInteger threadSeq = new AtomicInteger(1);
        this.workerPool = Executors.newFixedThreadPool(concurrency, r -> {
            Thread t = new Thread(r, "context-job-worker-" + threadSeq.getAndIncrement());
            t.setDaemon(true);
            return t;
        });
        this.heartbeatScheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "context-job-heartbeat");
            t.setDaemon(true);
            return t;
        });

        if (contextProperties.getWorkers().isPollEnabled() && processorProvider.getIfAvailable() != null) {
            long pollMs = Math.max(200L, contextProperties.getWorkers().getPollInterval().toMillis());
            this.pollScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "context-job-poller-" + instanceIdentity.instanceId());
                t.setDaemon(true);
                return t;
            });
            this.pollScheduler.scheduleWithFixedDelay(this::pollAndDispatch, pollMs, pollMs, TimeUnit.MILLISECONDS);
        }
    }

    @PreDestroy
    void stopEngine() {
        for (JobLeaseHandle handle : activeLeaseHandles) {
            handle.markOwnershipLostAndInterrupt(CancellationReason.ENGINE_SHUTDOWN);
        }
        if (pollScheduler != null) {
            pollScheduler.shutdownNow();
        }
        if (heartbeatScheduler != null) {
            heartbeatScheduler.shutdownNow();
        }
        if (workerPool != null) {
            workerPool.shutdownNow();
        }
    }

    public boolean isDegraded() {
        return degraded.get();
    }

    public boolean hasRegisteredProcessor() {
        return processorProvider.getIfAvailable() != null;
    }

    public List<JobExecutionReport> claimAndExecuteBatch(IndexingJobProcessor processor) {
        return claimAndExecuteBatch(instanceIdentity.instanceId(), processor);
    }

    public List<JobExecutionReport> claimAndExecuteBatch(String workerInstanceId, IndexingJobProcessor processor) {
        long leaseSeconds = Math.max(1L, contextProperties.getJobs().getLeaseDuration().toSeconds());
        int batchSize = contextProperties.getJobs().getClaimBatchSize();
        List<IndexingJobRecord> claimed = jobRepository.claimNextDueJobs(workerInstanceId, leaseSeconds, batchSize);
        metrics.recordJobsClaimed(claimed.size());

        List<JobExecutionReport> reports = new ArrayList<>(claimed.size());
        for (IndexingJobRecord job : claimed) {
            reports.add(executeClaimedJob(job, workerInstanceId, processor));
        }
        return reports;
    }

    /**
     * Claims SNAPSHOT_READY jobs atomically and executes a downstream (C5+) processor under the
     * exact same C3 fencing, heartbeat, and live Q-F4 authority guarantees (AUDIT-02).
     */
    public List<JobExecutionReport> claimAndExecuteSnapshotReadyBatch(
            String workerInstanceId,
            IndexingJobProcessor downstreamProcessor
    ) {
        long leaseSeconds = Math.max(1L, contextProperties.getJobs().getLeaseDuration().toSeconds());
        int batchSize = contextProperties.getJobs().getClaimBatchSize();
        List<IndexingJobRecord> claimed = jobRepository.claimNextSnapshotReadyJobs(
                workerInstanceId, leaseSeconds, batchSize);
        metrics.recordJobsClaimed(claimed.size());

        List<JobExecutionReport> reports = new ArrayList<>(claimed.size());
        for (IndexingJobRecord job : claimed) {
            reports.add(executeClaimedJob(job, workerInstanceId, downstreamProcessor));
        }
        return reports;
    }

    public JobExecutionReport executeClaimedJob(
            IndexingJobRecord job,
            String workerInstanceId,
            IndexingJobProcessor processor
    ) {
        long startNanos = System.nanoTime();
        String previousCorrelation = MDC.get(CorrelationIdFilter.MDC_KEY);
        if (job.correlationId() != null && !job.correlationId().isBlank()) {
            MDC.put(CorrelationIdFilter.MDC_KEY, job.correlationId());
        } else {
            MDC.remove(CorrelationIdFilter.MDC_KEY);
        }

        final JobLeaseHandle[] handleRef = new JobLeaseHandle[1];
        JobLeaseHandle leaseHandle = new JobLeaseHandle(
                job.jobId(),
                job.fencingToken(),
                workerInstanceId,
                Thread.currentThread(),
                () -> jobRepository.hasActiveLease(job.jobId(), job.fencingToken(), workerInstanceId),
                () -> {
                    AuthorityCheckResult check = contextProperties.getJobs().isRequireLiveAuthorityPrecheck()
                            ? workerAuthorityVerifier.verifyLiveJobAuthority(job)
                            : workerAuthorityVerifier.verifyLocalJobAuthority(job);
                    if (!check.isAuthorized()) {
                        if (handleRef[0] != null) {
                            handleRef[0].markOwnershipLostAndInterrupt(CancellationReason.LIFECYCLE_OR_AUTHORITY_REVOKED);
                        }
                        throw new JobLeaseLostException(
                                job.jobId(), job.fencingToken(),
                                "Authority revoked during execution for jobId=" + job.jobId() + ": " + check.reason()
                        );
                    }
                }
        );
        handleRef[0] = leaseHandle;
        activeLeaseHandles.add(leaseHandle);

        long leaseSeconds = Math.max(1L, contextProperties.getJobs().getLeaseDuration().toSeconds());
        long heartbeatMs = Math.max(50L, contextProperties.getJobs().getHeartbeatInterval().toMillis());
        long maxDurationMs = Math.max(500L, contextProperties.getJobs().getMaxJobDuration().toMillis());

        ScheduledFuture<?> heartbeatFuture = heartbeatScheduler.scheduleAtFixedRate(() -> {
            if (leaseHandle.isOwnershipLost()) {
                return;
            }
            try {
                JobFenceResult renewed = jobRepository.renewLeaseFenced(
                        job.jobId(), job.fencingToken(), workerInstanceId, leaseSeconds);
                if (renewed != JobFenceResult.TRANSITIONED) {
                    metrics.recordStaleFenceRejection("renew_lease");
                    log.warn("Heartbeat renewal rejected for jobId={} fencingToken={} worker={}; cancelling handle.",
                            job.jobId(), job.fencingToken(), workerInstanceId);
                    leaseHandle.markOwnershipLostAndInterrupt(CancellationReason.LEASE_RENEWAL_REJECTED);
                }
            } catch (Exception ex) {
                log.warn("Heartbeat renewal error for jobId={}: {}",
                        job.jobId(), RetryBackoffPolicy.sanitizeDiagnosticDetail(ex));
            }
        }, heartbeatMs, heartbeatMs, TimeUnit.MILLISECONDS);

        ScheduledFuture<?> deadlineFuture = heartbeatScheduler.schedule(() -> {
            log.warn("Job {} exceeded maxJobDuration ({}ms); interrupting worker {}",
                    job.jobId(), maxDurationMs, workerInstanceId);
            leaseHandle.markOwnershipLostAndInterrupt(CancellationReason.MAX_DURATION_EXCEEDED);
        }, maxDurationMs, TimeUnit.MILLISECONDS);

        ExecutionOutcomeType outcomeType = ExecutionOutcomeType.LEASE_LOST;
        JobFenceResult fenceResult = JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST;

        try {
            // AUDIT-04: Verify local or live SERVICE-authenticated authority BEFORE invoking processor
            AuthorityCheckResult precheck = contextProperties.getJobs().isRequireLiveAuthorityPrecheck()
                    ? workerAuthorityVerifier.verifyLiveJobAuthority(job)
                    : workerAuthorityVerifier.verifyLocalJobAuthority(job);
            if (!precheck.isAuthorized()) {
                heartbeatFuture.cancel(false);
                deadlineFuture.cancel(false);
                leaseHandle.deactivate();
                JobExecutionReport revokedReport = handleFailureOutcome(
                        job, workerInstanceId,
                        JobExecutionOutcome.authorityRevoked("AUTHORITY_REVOKED", precheck.reason()));
                outcomeType = revokedReport.outcomeType();
                return revokedReport;
            }

            JobExecutionOutcome outcome = processor.execute(job, leaseHandle);

            heartbeatFuture.cancel(false);
            deadlineFuture.cancel(false);
            leaseHandle.deactivate();
            Thread.interrupted(); // clear any race-window interrupt after deactivate

            if (leaseHandle.isOwnershipLost()) {
                metrics.recordStaleFenceRejection("execute_interrupted");
                return new JobExecutionReport(job.jobId(), job.fencingToken(),
                        ExecutionOutcomeType.LEASE_LOST, JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
            }

            if (outcome == null) {
                outcome = JobExecutionOutcome.permanentFailure(
                        JobExecutionStage.PERSIST, "NULL_PROCESSOR_OUTCOME", "Processor returned null outcome");
            }

            if (outcome.success()) {
                if (outcome.checkpointedSnapshotId() != null) {
                    // C4 durable checkpoint already committed atomically into SNAPSHOT_READY
                    outcomeType = ExecutionOutcomeType.CHECKPOINTED_SNAPSHOT_READY;
                    fenceResult = JobFenceResult.TRANSITIONED;
                } else {
                    IndexingJobStateMachine.requireValidTransition(IndexingJobStatus.RUNNING, IndexingJobStatus.COMPLETED);
                    JobExecutionOutcome finalOutcome = outcome;
                    fenceResult = requiresNewTx.execute(status -> {
                        JobFenceResult completed = jobRepository.markCompletedFencedInCurrentTx(
                                job.jobId(), job.fencingToken(), workerInstanceId);
                        if (completed == JobFenceResult.TRANSITIONED && finalOutcome.outboxEvent() != null) {
                            outboxService.enqueueForOwnedJobInCurrentTransaction(
                                    job.jobId(), job.fencingToken(), workerInstanceId, finalOutcome.outboxEvent());
                        }
                        return completed;
                    });
                    if (fenceResult == JobFenceResult.TRANSITIONED) {
                        outcomeType = ExecutionOutcomeType.COMPLETED;
                        metrics.recordJobSucceeded();
                    } else {
                        outcomeType = ExecutionOutcomeType.LEASE_LOST;
                        metrics.recordStaleFenceRejection("complete");
                    }
                }
            } else {
                JobExecutionReport failureReport = handleFailureOutcome(job, workerInstanceId, outcome);
                outcomeType = failureReport.outcomeType();
                fenceResult = failureReport.fenceResult();
            }

            return new JobExecutionReport(job.jobId(), job.fencingToken(), outcomeType, fenceResult);
        } catch (AuthorizationDependencyUnavailableException authEx) {
            heartbeatFuture.cancel(false);
            deadlineFuture.cancel(false);
            leaseHandle.deactivate();
            Thread.interrupted();

            String sanitized = RetryBackoffPolicy.sanitizeDiagnosticDetail(authEx);
            JobExecutionReport report = handleFailureOutcome(
                    job, workerInstanceId,
                    JobExecutionOutcome.retryableFailure(
                            JobExecutionStage.AUTHORITY_CHECK,
                            "AUTHORIZATION_DEPENDENCY_UNAVAILABLE",
                            sanitized,
                            null
                    ));
            outcomeType = report.outcomeType();
            return report;
        } catch (JobLeaseLostException leaseLost) {
            heartbeatFuture.cancel(false);
            deadlineFuture.cancel(false);
            leaseHandle.deactivate();
            Thread.interrupted();

            if (leaseHandle.getCancellationReason() == CancellationReason.LIFECYCLE_OR_AUTHORITY_REVOKED) {
                JobExecutionReport cancelReport = handleFailureOutcome(
                        job, workerInstanceId,
                        JobExecutionOutcome.authorityRevoked(
                                "AUTHORITY_REVOKED_DURING_EXECUTION",
                                RetryBackoffPolicy.sanitizeDiagnosticDetail(leaseLost)));
                outcomeType = cancelReport.outcomeType();
                return cancelReport;
            }
            metrics.recordStaleFenceRejection("lease_lost_exception");
            return new JobExecutionReport(job.jobId(), job.fencingToken(),
                    ExecutionOutcomeType.LEASE_LOST, JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
        } catch (Exception ex) {
            heartbeatFuture.cancel(false);
            deadlineFuture.cancel(false);
            leaseHandle.deactivate();
            Thread.interrupted();

            if (leaseHandle.isOwnershipLost()) {
                metrics.recordStaleFenceRejection("execute_interrupted");
                return new JobExecutionReport(job.jobId(), job.fencingToken(),
                        ExecutionOutcomeType.LEASE_LOST, JobFenceResult.STALE_FENCING_TOKEN_OR_LEASE_LOST);
            }

            String sanitized = RetryBackoffPolicy.sanitizeDiagnosticDetail(ex);
            JobExecutionOutcome fallback = JobExecutionOutcome.retryableFailure(
                    JobExecutionStage.PERSIST, "UNHANDLED_WORKER_EXCEPTION", sanitized, null);
            JobExecutionReport report = handleFailureOutcome(job, workerInstanceId, fallback);
            outcomeType = report.outcomeType();
            return report;
        } finally {
            heartbeatFuture.cancel(false);
            deadlineFuture.cancel(false);
            leaseHandle.deactivate();
            activeLeaseHandles.remove(leaseHandle);
            metrics.recordJobExecutionDuration(job.triggerType(), outcomeType.name(), System.nanoTime() - startNanos);
            if (previousCorrelation != null) {
                MDC.put(CorrelationIdFilter.MDC_KEY, previousCorrelation);
            } else {
                MDC.remove(CorrelationIdFilter.MDC_KEY);
            }
        }
    }

    private JobExecutionReport handleFailureOutcome(
            IndexingJobRecord job,
            String workerInstanceId,
            JobExecutionOutcome outcome
    ) {
        JobExecutionStage stage = outcome.stage() != null ? outcome.stage() : JobExecutionStage.PERSIST;
        String errorCode = (outcome.errorCode() != null && !outcome.errorCode().isBlank())
                ? outcome.errorCode() : "JOB_EXECUTION_FAILED";
        String sanitizedDetail = RetryBackoffPolicy.sanitizeDiagnosticDetail(outcome.detail());
        FailureCategory category = outcome.failureCategory() != null
                ? outcome.failureCategory() : FailureCategory.TRANSIENT;

        if (category == FailureCategory.AUTHORITY_REVOKED) {
            IndexingJobStateMachine.requireValidTransition(IndexingJobStatus.RUNNING, IndexingJobStatus.CANCELLED);
            JobFenceResult res = jobRepository.markCancelledFenced(
                    job.jobId(), job.fencingToken(), workerInstanceId, errorCode, sanitizedDetail);
            if (res == JobFenceResult.TRANSITIONED) {
                return new JobExecutionReport(job.jobId(), job.fencingToken(), ExecutionOutcomeType.CANCELLED, res);
            }
            metrics.recordStaleFenceRejection("cancel");
            return new JobExecutionReport(job.jobId(), job.fencingToken(), ExecutionOutcomeType.LEASE_LOST, res);
        }

        boolean exhausted = job.attemptCount() >= job.maxAttempts();
        if (category == FailureCategory.PERMANENT || exhausted) {
            IndexingJobStateMachine.requireValidTransition(IndexingJobStatus.RUNNING, IndexingJobStatus.FAILED);
            boolean retryableFlag = category != FailureCategory.PERMANENT;
            JobFenceResult res = jobRepository.markFailedFenced(
                    job.jobId(), job.fencingToken(), workerInstanceId,
                    stage, job.attemptCount(), errorCode, retryableFlag, sanitizedDetail);
            if (res == JobFenceResult.TRANSITIONED) {
                metrics.recordJobDeadLettered(stage);
                return new JobExecutionReport(job.jobId(), job.fencingToken(),
                        ExecutionOutcomeType.FAILED_DEAD_LETTER, res);
            }
            metrics.recordStaleFenceRejection("fail");
            return new JobExecutionReport(job.jobId(), job.fencingToken(), ExecutionOutcomeType.LEASE_LOST, res);
        }

        IndexingJobStateMachine.requireValidTransition(IndexingJobStatus.RUNNING, IndexingJobStatus.RETRY_WAIT);
        ContextProperties.JobsProperties cfg = contextProperties.getJobs();
        double delaySec = RetryBackoffPolicy.computeDelaySeconds(
                job.attemptCount(),
                cfg.getRetryInitialDelay(),
                cfg.getRetryMaxDelay(),
                cfg.getRetryJitterFactor(),
                outcome.retryAfterSeconds()
        );
        JobFenceResult res = jobRepository.scheduleRetryFenced(
                job.jobId(), job.fencingToken(), workerInstanceId,
                delaySec, stage, job.attemptCount(), errorCode, outcome.retryAfterSeconds(), sanitizedDetail);
        if (res == JobFenceResult.TRANSITIONED) {
            metrics.recordJobRetryScheduled(stage);
            return new JobExecutionReport(job.jobId(), job.fencingToken(), ExecutionOutcomeType.RETRY_SCHEDULED, res);
        }
        metrics.recordStaleFenceRejection("schedule_retry");
        return new JobExecutionReport(job.jobId(), job.fencingToken(), ExecutionOutcomeType.LEASE_LOST, res);
    }

    private void pollAndDispatch() {
        IndexingJobProcessor processor = processorProvider.getIfAvailable();
        if (processor == null) {
            return;
        }
        int capacity = contextProperties.getWorkers().getConcurrency() - activeWorkers.get();
        if (capacity <= 0) {
            return;
        }
        int claimSize = Math.min(capacity, contextProperties.getJobs().getClaimBatchSize());
        try {
            long leaseSeconds = Math.max(1L, contextProperties.getJobs().getLeaseDuration().toSeconds());
            List<IndexingJobRecord> claimed = jobRepository.claimNextDueJobs(
                    instanceIdentity.instanceId(), leaseSeconds, claimSize);
            consecutivePollFailures.set(0);
            degraded.set(false);
            if (claimed.isEmpty()) {
                return;
            }
            metrics.recordJobsClaimed(claimed.size());
            for (IndexingJobRecord job : claimed) {
                activeWorkers.incrementAndGet();
                workerPool.submit(() -> {
                    try {
                        executeClaimedJob(job, instanceIdentity.instanceId(), processor);
                    } finally {
                        activeWorkers.decrementAndGet();
                    }
                });
            }
        } catch (Exception ex) {
            int failures = consecutivePollFailures.incrementAndGet();
            if (failures >= 2) {
                degraded.set(true);
            }
            log.error("Job polling cycle failed (consecutiveFailures={}): {}",
                    failures, RetryBackoffPolicy.sanitizeDiagnosticDetail(ex));
        }
    }
}
