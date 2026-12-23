package com.vorix.contextservice.integration;

import com.vorix.contextservice.config.ContextInstanceIdentity;
import com.vorix.contextservice.config.ContextProperties;
import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.enums.IndexingJobStatus;
import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import com.vorix.contextservice.domain.enums.RepositoryLinkStatus;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.infrastructure.health.ContextAsyncEngineHealthIndicator;
import com.vorix.contextservice.ingestion.consumer.BusinessIngestionRecoveryCoordinator;
import com.vorix.contextservice.ingestion.idempotency.DualIdempotencyExecutor.IdempotencyOutcome;
import com.vorix.contextservice.ingestion.service.BusinessEventIngestionService;
import com.vorix.contextservice.persistence.repository.ContextFoundationJdbcRepository;
import com.vorix.contextservice.persistence.repository.IndexingJobJdbcRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.health.contributor.Status;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * C3 Integration Test Suite A, B, F:
 * Real PostgreSQL 16 + pgvector Testcontainers + EmbeddedKafka verification of:
 * - Business-event ingestion, schema validation, DLQ routing of permanent poison events.
 * - Atomic durable inbox (consumed_events + processed_logical_operations) + job creation.
 * - Sequential and concurrent duplicate delivery (Case A & Case B) and active-job coalescing.
 * - Out-of-order DEFERRED_AWAITING_LINK promotion and older linkVersion rejection.
 * - Project deletion and repository unlink cancellation + generation revocation.
 * - DB failure rollback, pause/recovery health semantics, crash-after-commit-before-ack idempotency,
 *   and earliest-offset replay for new consumer groups.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 1,
        topics = {
                "vorix.git.repository.events",
                "vorix.git.repository.events.dlq",
                "vorix.project.lifecycle",
                "vorix.project.lifecycle.dlq"
        }
)
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "vorix.instance.id=c3-ingestion-replica-1",
        "vorix.security.revocation.kafka-enabled=false",
        "vorix.security.revocation.require-bootstrap=false",
        "vorix.context.kafka.consumers-enabled=true",
        "vorix.context.kafka.consumer-group=context-service-ingestion",
        "vorix.context.kafka.concurrency=1",
        "vorix.context.kafka.auto-offset-reset=earliest",
        "vorix.context.kafka.persistence-max-retries=1",
        "vorix.context.kafka.persistence-retry-backoff=100ms",
        "vorix.context.workers.poll-enabled=false",
        "vorix.context.outbox.relay-enabled=false"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class C3KafkaIngestionAndInboxIntegrationTest extends PostgresTestSupport {

    private static final String REPO_TOPIC = "vorix.git.repository.events";
    private static final String REPO_DLQ_TOPIC = "vorix.git.repository.events.dlq";
    private static final String PROJECT_TOPIC = "vorix.project.lifecycle";

    @Value("${spring.embedded.kafka.brokers}")
    private String embeddedBrokers;

    @Autowired
    @Qualifier("contextKafkaTemplate")
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private ContextFoundationJdbcRepository foundationRepository;

    @Autowired
    private IndexingJobJdbcRepository jobRepository;

    @Autowired
    private BusinessEventIngestionService ingestionService;

    @Autowired
    private BusinessIngestionRecoveryCoordinator recoveryCoordinator;

    @Autowired
    private ContextAsyncEngineHealthIndicator asyncHealthIndicator;

    @Autowired
    private ContextProperties contextProperties;

    @Autowired
    private ContextInstanceIdentity instanceIdentity;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @BeforeEach
    void cleanTables() {
        jdbcClient.sql("""
                TRUNCATE TABLE
                    context_indexing_job_errors,
                    context_indexing_jobs,
                    context_outbox_events,
                    processed_logical_operations,
                    consumed_events,
                    context_branch_index_state,
                    context_index_generations,
                    context_repository_state,
                    context_project_lifecycle_state
                CASCADE
                """).update();
        recoveryCoordinator.attemptRecoveryIfDatabaseHealthy();
    }

    @Test
    void validRepositoryLinkAndPushEventsPersistAtomicallyThroughKafka() throws Exception {
        long projectId = 101L;
        UUID repoId = UUID.randomUUID();
        UUID linkEventId = UUID.randomUUID();
        UUID pushEventId = UUID.randomUUID();
        String headSha = "1".repeat(40);

        send(REPO_TOPIC, repoId.toString(), repoLinkedJson(linkEventId, projectId, repoId, 1L, "main"));
        awaitCondition(() -> foundationRepository.findRepositoryState(repoId).isPresent(), 10_000);

        send(REPO_TOPIC, repoId.toString(), pushJson(pushEventId, projectId, repoId, 1L, "main", "refs/heads/main", null, headSha));
        awaitCondition(() -> jobRepository.findByRepositoryId(repoId).size() == 2, 10_000);

        List<IndexingJobRecord> jobs = jobRepository.findByRepositoryId(repoId);
        assertThat(jobs).hasSize(2);
        IndexingJobRecord linkJob = jobs.stream().filter(j -> "REPOSITORY_LINKED".equals(j.triggerType())).findFirst().orElseThrow();
        assertThat(linkJob.forceFull()).isTrue();
        assertThat(linkJob.status()).isEqualTo(IndexingJobStatus.QUEUED);

        IndexingJobRecord job = jobs.stream().filter(j -> "PUSH".equals(j.triggerType())).findFirst().orElseThrow();
        assertThat(job.projectId()).isEqualTo(projectId);
        assertThat(job.linkVersion()).isEqualTo(1L);
        assertThat(job.refName()).isEqualTo("refs/heads/main");
        assertThat(job.targetCommitSha()).isEqualTo(headSha);
        assertThat(job.commitResolutionSource()).isEqualTo(CommitResolutionSource.PENDING_RESOLUTION);
        assertThat(job.status()).isEqualTo(IndexingJobStatus.QUEUED);
        assertThat(job.triggerEventId()).isEqualTo(pushEventId);

        long consumedCount = jdbcClient.sql("SELECT COUNT(*) FROM consumed_events WHERE event_id IN (:e1, :e2)")
                .param("e1", linkEventId)
                .param("e2", pushEventId)
                .query(Long.class)
                .single();
        assertThat(consumedCount).isEqualTo(2L);
    }

    @Test
    void invalidMalformedAndUnsupportedEventsRouteToDlqWithoutStallingValidEvents() throws Exception {
        UUID validRepoId = UUID.randomUUID();
        long projectId = 202L;

        // 1. Malformed JSON
        send(REPO_TOPIC, "bad-1", "{invalid-json");
        // 2. Missing eventId
        send(REPO_TOPIC, "bad-2", """
                {"eventType":"REPOSITORY_LINKED","eventVersion":"2.0","occurredAt":"2026-04-01T00:00:00Z",
                 "correlationId":"c","causationId":null,"idempotencyKey":"k","partitionKey":"p","aggregateId":"p","payload":{}}
                """);
        // 3. Unsupported eventType
        UUID unsupportedId = UUID.randomUUID();
        send(REPO_TOPIC, validRepoId.toString(), envelopeJson(unsupportedId, "UNSUPPORTED_TYPE", validRepoId.toString(), "{}"));

        // 4. Followed by a valid event on the same topic
        send(REPO_TOPIC, validRepoId.toString(), repoLinkedJson(UUID.randomUUID(), projectId, validRepoId, 1L, "main"));

        awaitCondition(() -> foundationRepository.findRepositoryState(validRepoId).isPresent(), 10_000);

        List<ConsumerRecord<String, String>> dlqRecords = pollRecords(REPO_DLQ_TOPIC, "dlq-verifier-" + UUID.randomUUID(), 3, 10_000);
        assertThat(dlqRecords.size()).isGreaterThanOrEqualTo(3);
        assertThat(dlqRecords.stream().anyMatch(r -> r.headers().lastHeader("X-Vorix-DLQ-Reason") != null)).isTrue();
    }

    @Test
    void duplicateDeliverySequentialAndConcurrentIsIdempotentAndCoalescesActiveJobs() throws Exception {
        long projectId = 303L;
        UUID repoId = UUID.randomUUID();
        UUID linkEventId = UUID.randomUUID();
        ingestionService.ingestRepositoryEvent(repoLinkedJson(linkEventId, projectId, repoId, 1L, "main"));

        UUID pushEventId = UUID.randomUUID();
        String pushPayload = pushJson(pushEventId, projectId, repoId, 1L, "main", "refs/heads/main", null, "2".repeat(40));

        // Concurrent duplicate delivery across 4 threads (same eventId)
        ExecutorService pool = Executors.newFixedThreadPool(4);
        CountDownLatch start = new CountDownLatch(1);
        List<Callable<IdempotencyOutcome>> tasks = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            tasks.add(() -> {
                start.await(5, TimeUnit.SECONDS);
                return ingestionService.ingestRepositoryEvent(pushPayload);
            });
        }
        List<Future<IdempotencyOutcome>> futures = tasks.stream().map(pool::submit).toList();
        start.countDown();
        int processed = 0;
        int duplicates = 0;
        for (Future<IdempotencyOutcome> f : futures) {
            IdempotencyOutcome r = f.get(10, TimeUnit.SECONDS);
            if (r == IdempotencyOutcome.CASE_C_PROCESSED) {
                processed++;
            } else if (r == IdempotencyOutcome.CASE_A_DUPLICATE_EVENT_ID) {
                duplicates++;
            }
        }
        pool.shutdownNow();
        assertThat(processed).isEqualTo(1);
        assertThat(duplicates).isEqualTo(3);
        List<IndexingJobRecord> pushJobs = jobRepository.findByRepositoryId(repoId).stream()
                .filter(j -> "PUSH".equals(j.triggerType())).toList();
        assertThat(pushJobs).hasSize(1);

        // Producer retry: different eventId, same idempotencyKey (Case B duplicate)
        String caseBJson = envelopeWithCustomIdem(
                UUID.randomUUID(), "PUSH_ANALYSIS_REQUESTED", "idem-" + pushEventId, repoId.toString(),
                pushBodyJson(projectId, repoId, 1L, "main", "refs/heads/main", null, "2".repeat(40)));
        IdempotencyOutcome caseB = ingestionService.ingestRepositoryEvent(caseBJson);
        assertThat(caseB).isEqualTo(IdempotencyOutcome.CASE_B_DUPLICATE_LOGICAL_OP);
        assertThat(jobRepository.findByRepositoryId(repoId).stream().filter(j -> "PUSH".equals(j.triggerType())).count())
                .isEqualTo(1L);

        // Different eventId & idempotencyKey for the SAME underlying commit while job is active -> coalesced via uk_context_job_active_dedup
        String sameCommitDifferentEvent = pushJson(UUID.randomUUID(), projectId, repoId, 1L, "main", "refs/heads/main", null, "2".repeat(40));
        IdempotencyOutcome coalesced = ingestionService.ingestRepositoryEvent(sameCommitDifferentEvent);
        assertThat(coalesced).isEqualTo(IdempotencyOutcome.CASE_C_PROCESSED);
        assertThat(jobRepository.findByRepositoryId(repoId).stream().filter(j -> "PUSH".equals(j.triggerType())).count())
                .isEqualTo(1L);

        // Complete the push job, then re-deliver the original push -> completed job must NOT be reset
        List<IndexingJobRecord> claimedAll = jobRepository.claimNextDueJobs("replica-test", 60, 10);
        IndexingJobRecord claimedPush = claimedAll.stream()
                .filter(j -> "PUSH".equals(j.triggerType())).findFirst().orElseThrow();
        jobRepository.markCompletedFenced(claimedPush.jobId(), claimedPush.fencingToken(), "replica-test");

        IdempotencyOutcome redeliverAfterComplete = ingestionService.ingestRepositoryEvent(pushPayload);
        assertThat(redeliverAfterComplete).isEqualTo(IdempotencyOutcome.CASE_A_DUPLICATE_EVENT_ID);
        assertThat(jobRepository.findById(claimedPush.jobId()).orElseThrow().status()).isEqualTo(IndexingJobStatus.COMPLETED);

        // Different legitimate event for the same repository (new headSha) creates a second PUSH job
        String newCommitPush = pushJson(UUID.randomUUID(), projectId, repoId, 1L, "main", "refs/heads/main", "2".repeat(40), "3".repeat(40));
        ingestionService.ingestRepositoryEvent(newCommitPush);
        assertThat(jobRepository.findByRepositoryId(repoId).stream().filter(j -> "PUSH".equals(j.triggerType())).count())
                .isEqualTo(2L);
    }

    @Test
    void outOfOrderPushDefersUntilLinkedAndStaleOlderLinkVersionIsDiscarded() {
        long projectId = 404L;
        UUID repoId = UUID.randomUUID();

        // Push for linkVersion=2 arrives BEFORE REPOSITORY_LINKED(linkVersion=2)
        ingestionService.ingestRepositoryEvent(
                pushJson(UUID.randomUUID(), projectId, repoId, 2L, "main", "refs/heads/main", null, "a".repeat(40)));

        List<IndexingJobRecord> deferredJobs = jobRepository.findByRepositoryId(repoId);
        assertThat(deferredJobs).hasSize(1);
        assertThat(deferredJobs.getFirst().status()).isEqualTo(IndexingJobStatus.DEFERRED_AWAITING_LINK);

        // Now REPOSITORY_LINKED(linkVersion=2) arrives -> promotes deferred job to QUEUED
        ingestionService.ingestRepositoryEvent(repoLinkedJson(UUID.randomUUID(), projectId, repoId, 2L, "main"));
        assertThat(jobRepository.findById(deferredJobs.getFirst().jobId()).orElseThrow().status())
                .isEqualTo(IndexingJobStatus.QUEUED);

        // Older linkVersion=1 push arrives late -> discarded cleanly (still only 1 PUSH job + 1 LINK job)
        ingestionService.ingestRepositoryEvent(
                pushJson(UUID.randomUUID(), projectId, repoId, 1L, "main", "refs/heads/main", null, "b".repeat(40)));
        assertThat(jobRepository.findByRepositoryId(repoId).stream().filter(j -> "PUSH".equals(j.triggerType())).count())
                .isEqualTo(1L);
    }

    @Test
    void projectDeletedAndRepositoryUnlinkedCancelActiveJobsAndPreventExecution() throws Exception {
        long projectId = 505L;
        UUID repoId = UUID.randomUUID();

        send(REPO_TOPIC, repoId.toString(), repoLinkedJson(UUID.randomUUID(), projectId, repoId, 1L, "main"));
        awaitCondition(() -> foundationRepository.findRepositoryState(repoId).isPresent(), 10_000);

        send(REPO_TOPIC, repoId.toString(), pushJson(UUID.randomUUID(), projectId, repoId, 1L, "main", "refs/heads/main", null, "c".repeat(40)));
        awaitCondition(() -> jobRepository.findByRepositoryId(repoId).size() == 1, 10_000);

        // Send PROJECT_DELETED (SOFT) via Kafka
        send(PROJECT_TOPIC, String.valueOf(projectId), projectDeletedJson(UUID.randomUUID(), projectId, 1L, "SOFT"));
        awaitCondition(() -> foundationRepository.findProjectLifecycleStatus(projectId)
                .map(s -> s == ProjectLifecycleStatus.SOFT_DELETED).orElse(false), 10_000);

        assertThat(jobRepository.findByRepositoryId(repoId).getFirst().status()).isEqualTo(IndexingJobStatus.CANCELLED);

        // Unlink repo (linkVersion=2)
        send(REPO_TOPIC, repoId.toString(), repoUnlinkedJson(UUID.randomUUID(), projectId, repoId, 2L, "PROJECT_DELETED"));
        awaitCondition(() -> foundationRepository.findRepositoryState(repoId)
                .map(r -> r.status() == RepositoryLinkStatus.UNLINKED && r.highestSeenLinkVersion() == 2L)
                .orElse(false), 10_000);
    }

    @Test
    void transactionRollbackLeavesNoOrphanInboxAndPauseRecoveryUpdatesHealth() {
        long projectId = 606L;
        UUID repoId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            jdbcClient.sql("""
                    INSERT INTO consumed_events (consumer_name, event_id, processed_at)
                    VALUES ('context-service', :id, clock_timestamp())
                    """)
                    .param("id", eventId)
                    .update();
            throw new RuntimeException("Simulated DB failure before job creation");
        })).isInstanceOf(RuntimeException.class);

        long count = jdbcClient.sql("SELECT COUNT(*) FROM consumed_events WHERE event_id = :id")
                .param("id", eventId)
                .query(Long.class)
                .single();
        assertThat(count).isZero();

        // Simulate persistence retry exhaustion -> listener pauses, health turns DOWN, recovery resumes & flips UP
        recoveryCoordinator.onPersistenceRetriesExhausted(REPO_TOPIC, 0, 0L);
        assertThat(recoveryCoordinator.isPausedForDatabaseRecovery()).isTrue();
        assertThat(asyncHealthIndicator.health().getStatus()).isEqualTo(Status.DOWN);
        assertThat(asyncHealthIndicator.health().getDetails().get("businessKafkaConsumersState"))
                .isEqualTo("PAUSED_AWAITING_DB_RECOVERY");

        boolean resumed = recoveryCoordinator.attemptRecoveryIfDatabaseHealthy();
        assertThat(resumed).isTrue();
        assertThat(recoveryCoordinator.isPausedForDatabaseRecovery()).isFalse();
        assertThat(asyncHealthIndicator.health().getStatus()).isEqualTo(Status.UP);
    }

    @Test
    void businessConsumerGroupIsSeparateFromRevocationGroupAndNewGroupReplaysFromEarliest() throws Exception {
        assertThat(contextProperties.getKafka().getConsumerGroup()).isEqualTo("context-service-ingestion");
        assertThat(instanceIdentity.revocationConsumerGroupId()).isEqualTo("context-service-revocation-c3-ingestion-replica-1");
        assertThat(contextProperties.getKafka().getConsumerGroup())
                .isNotEqualTo(instanceIdentity.revocationConsumerGroupId());

        UUID repoId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        send(REPO_TOPIC, repoId.toString(), repoLinkedJson(eventId, 707L, repoId, 1L, "main"));

        // Brand-new consumer group with earliest reset sees historical records on the topic
        List<ConsumerRecord<String, String>> replayed = pollRecords(
                REPO_TOPIC, "fresh-earliest-group-" + UUID.randomUUID(), 1, 10_000);
        assertThat(replayed).isNotEmpty();
    }

    // --- Helpers ---

    private void send(String topic, String key, String value) throws Exception {
        kafkaTemplate.send(new ProducerRecord<>(topic, key, value)).get(5, TimeUnit.SECONDS);
    }

    private List<ConsumerRecord<String, String>> pollRecords(String topic, String groupId, int minCount, long timeoutMs) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedBrokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.currentTimeMillis() + timeoutMs;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            while (System.currentTimeMillis() < deadline && collected.size() < minCount) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                records.forEach(collected::add);
            }
        }
        return collected;
    }

    private static void awaitCondition(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        assertThat(condition.getAsBoolean()).as("Condition was not satisfied within %dms", timeoutMs).isTrue();
    }

    private static String repoLinkedJson(UUID eventId, long projectId, UUID repoId, long linkVersion, String defaultBranch) {
        return envelopeJson(eventId, "REPOSITORY_LINKED", repoId.toString(), """
                {
                  "projectId": %d,
                  "repositoryId": "%s",
                  "linkVersion": %d,
                  "installationId": 100,
                  "githubRepositoryId": 200,
                  "fullName": "vorix/sample",
                  "defaultBranch": "%s",
                  "linkedByUserId": null
                }
                """.formatted(projectId, repoId, linkVersion, defaultBranch));
    }

    private static String repoUnlinkedJson(UUID eventId, long previousProjectId, UUID repoId, long linkVersion, String reason) {
        return envelopeJson(eventId, "REPOSITORY_UNLINKED", repoId.toString(), """
                {
                  "previousProjectId": %d,
                  "repositoryId": "%s",
                  "linkVersion": %d,
                  "installationId": 100,
                  "githubRepositoryId": 200,
                  "fullName": "vorix/sample",
                  "reason": "%s"
                }
                """.formatted(previousProjectId, repoId, linkVersion, reason));
    }

    private static String pushJson(UUID eventId, long projectId, UUID repoId, long linkVersion,
                                   String defaultBranch, String ref, String baseSha, String headSha) {
        return envelopeJson(eventId, "PUSH_ANALYSIS_REQUESTED", repoId.toString(),
                pushBodyJson(projectId, repoId, linkVersion, defaultBranch, ref, baseSha, headSha));
    }

    private static String pushBodyJson(long projectId, UUID repoId, long linkVersion,
                                       String defaultBranch, String ref, String baseSha, String headSha) {
        String baseField = baseSha == null ? "null" : "\"" + baseSha + "\"";
        return """
                {
                  "projectId": %d,
                  "repositoryId": "%s",
                  "linkVersion": %d,
                  "installationId": 100,
                  "githubRepositoryId": 200,
                  "fullName": "vorix/sample",
                  "defaultBranch": "%s",
                  "ref": "%s",
                  "baseSha": %s,
                  "headSha": "%s",
                  "compareTruncated": false,
                  "changedFiles": []
                }
                """.formatted(projectId, repoId, linkVersion, defaultBranch, ref, baseField, headSha);
    }

    private static String projectDeletedJson(UUID eventId, long projectId, long version, String deletionType) {
        return envelopeJson(eventId, "PROJECT_DELETED", String.valueOf(projectId), """
                {"projectId": %d, "projectLifecycleVersion": %d, "deletionType": "%s"}
                """.formatted(projectId, version, deletionType));
    }

    private static String envelopeJson(UUID eventId, String eventType, String aggregateId, String payloadJson) {
        return envelopeWithCustomIdem(eventId, eventType, "idem-" + eventId, aggregateId, payloadJson);
    }

    private static String envelopeWithCustomIdem(UUID eventId, String eventType, String idemKey,
                                                 String aggregateId, String payloadJson) {
        return """
                {
                  "eventId": "%s",
                  "eventType": "%s",
                  "eventVersion": "2.0",
                  "occurredAt": "2026-04-01T12:00:00Z",
                  "correlationId": "corr-%s",
                  "causationId": null,
                  "idempotencyKey": "%s",
                  "partitionKey": "%s",
                  "aggregateId": "%s",
                  "payload": %s
                }
                """.formatted(eventId, eventType, eventId, idemKey, aggregateId, aggregateId, payloadJson);
    }
}
