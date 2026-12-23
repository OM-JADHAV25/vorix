package com.vorix.contextservice.infrastructure.health;

import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.ingestion.consumer.BusinessIngestionRecoveryCoordinator;
import com.vorix.contextservice.job.IndexingJobExecutionEngine;
import com.vorix.contextservice.outbox.ContextOutboxRelayScheduler;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

/**
 * C3 async ingestion, leased job engine, and transactional outbox readiness indicator.
 *
 * Registered alongside C2's revocationSecurity indicator in the Actuator readiness group:
 * both indicators are aggregated by Spring Boot Actuator, so C3 health can NEVER override
 * or mask C2 revocation security DOWN status.
 */
@Component("contextAsyncEngine")
@RequiredArgsConstructor
public class ContextAsyncEngineHealthIndicator implements HealthIndicator {

    private final ContextProperties contextProperties;
    private final BusinessIngestionRecoveryCoordinator recoveryCoordinator;
    private final IndexingJobExecutionEngine jobExecutionEngine;
    private final ContextOutboxRelayScheduler outboxRelayScheduler;

    @Override
    public Health health() {
        boolean dbHealthy = recoveryCoordinator.isDatabaseHealthy();
        boolean consumersEnabled = contextProperties.getKafka().isConsumersEnabled();
        boolean consumersPausedDb = recoveryCoordinator.isPausedForDatabaseRecovery();
        boolean consumersPausedDlq = recoveryCoordinator.isPausedForDlqRecovery();
        boolean consumersPaused = recoveryCoordinator.isPausedForAnyRecovery();
        boolean consumersRunning = recoveryCoordinator.areEnabledConsumersRunning();

        String consumerState;
        if (!consumersEnabled) {
            consumerState = "DISABLED";
        } else if (consumersPausedDb) {
            consumerState = "PAUSED_AWAITING_DB_RECOVERY";
        } else if (consumersPausedDlq) {
            consumerState = "PAUSED_AWAITING_DLQ_RECOVERY";
        } else if (consumersPaused) {
            consumerState = "PAUSED_AWAITING_RECOVERY";
        } else if (consumersRunning) {
            consumerState = "RUNNING";
        } else {
            consumerState = "STOPPED";
        }

        boolean jobEngineDegraded = jobExecutionEngine.isDegraded();
        String jobEngineState = jobEngineDegraded
                ? "DEGRADED"
                : (jobExecutionEngine.hasRegisteredProcessor() ? "READY" : "IDLE_NO_PROCESSOR");

        boolean outboxEnabled = outboxRelayScheduler.isRelayEnabled();
        boolean outboxDegraded = outboxEnabled && outboxRelayScheduler.isDegraded();
        String outboxState;
        if (!outboxEnabled) {
            outboxState = "DISABLED";
        } else if (outboxDegraded) {
            outboxState = "DEGRADED";
        } else {
            outboxState = "READY";
        }

        boolean healthy = dbHealthy
                && (!consumersEnabled || (!consumersPaused && consumersRunning))
                && !jobEngineDegraded
                && !outboxDegraded;

        Health.Builder builder = healthy ? Health.up() : Health.down();
        return builder
                .withDetail("databaseAvailable", dbHealthy)
                .withDetail("businessKafkaConsumersState", consumerState)
                .withDetail("jobEngineState", jobEngineState)
                .withDetail("outboxDispatcherState", outboxState)
                .build();
    }
}
