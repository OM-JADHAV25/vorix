package com.vorix.gitservice.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.domain.enums.OutboxStatus;
import com.vorix.gitservice.domain.model.event.RepositoryEventPayloads.RepositoryLinkedPayload;
import com.vorix.gitservice.domain.model.event.RepositoryEventPayloads.RepositoryUnlinkedPayload;
import com.vorix.gitservice.domain.model.event.VorixEventEnvelope;
import com.vorix.gitservice.domain.repository.AnalysisOutboxEventRepository;
import com.vorix.gitservice.domain.repository.AnalysisOutboxJdbcRepository;
import com.vorix.gitservice.domain.repository.AnalysisOutboxJdbcRepository.OutboxEnqueueCommand;
import com.vorix.gitservice.service.event.AnalysisOutboxRelayScheduler;
import com.vorix.gitservice.service.event.DualIdempotencyExecutor;
import com.vorix.gitservice.service.event.DualIdempotencyExecutor.IdempotencyOutcome;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.when;

@SpringBootTest
@ActiveProfiles("test")
class M1OutboxAndDualIdempotencyIntegrationTest extends PostgresTestSupport {

    @Autowired
    private DualIdempotencyExecutor dualIdempotencyExecutor;

    @Autowired
    private AnalysisOutboxJdbcRepository outboxJdbcRepository;

    @Autowired
    private AnalysisOutboxEventRepository outboxEventRepository;

    @Autowired
    private AnalysisOutboxRelayScheduler outboxRelayScheduler;

    @Autowired
    private JdbcClient jdbcClient;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void shouldEnforceAllFourDualIdempotencyCasesAtomically() {
        String consumer = "m1-test-consumer";
        UUID eventId1 = UUID.randomUUID();
        UUID eventId2 = UUID.randomUUID();
        UUID eventId3 = UUID.randomUUID();
        String opKey = "REPOSITORY_LINKED:repo:" + UUID.randomUUID() + ":v:1";
        AtomicInteger sideEffects = new AtomicInteger(0);

        // Case C: Both eventId and idempotencyKey new -> executes mutation once
        IdempotencyOutcome c = dualIdempotencyExecutor.executeAtomically(
                consumer, eventId1, opKey, sideEffects::incrementAndGet
        );
        assertEquals(IdempotencyOutcome.CASE_C_PROCESSED, c);
        assertEquals(1, sideEffects.get());

        // Case A: Same eventId replayed -> skipped with zero side effects
        IdempotencyOutcome a = dualIdempotencyExecutor.executeAtomically(
                consumer, eventId1, opKey, sideEffects::incrementAndGet
        );
        assertEquals(IdempotencyOutcome.CASE_A_DUPLICATE_EVENT_ID, a);
        assertEquals(1, sideEffects.get());

        // Case B: New eventId, existing idempotencyKey -> skipped without repeating mutation, new eventId recorded
        IdempotencyOutcome b = dualIdempotencyExecutor.executeAtomically(
                consumer, eventId2, opKey, sideEffects::incrementAndGet
        );
        assertEquals(IdempotencyOutcome.CASE_B_DUPLICATE_LOGICAL_OP, b);
        assertEquals(1, sideEffects.get());

        // Subsequent replay of eventId2 hits Case A
        IdempotencyOutcome bReplay = dualIdempotencyExecutor.executeAtomically(
                consumer, eventId2, opKey, sideEffects::incrementAndGet
        );
        assertEquals(IdempotencyOutcome.CASE_A_DUPLICATE_EVENT_ID, bReplay);

        // Case D: Exception rolls back consumed_events, processed_logical_operations, and side effects atomically
        String failingKey = "REPOSITORY_LINKED:repo:" + UUID.randomUUID() + ":v:2";
        assertThrows(IllegalStateException.class, () ->
                dualIdempotencyExecutor.executeAtomically(consumer, eventId3, failingKey, () -> {
                    throw new IllegalStateException("Simulated transient DB failure");
                })
        );

        Integer consumedCount = jdbcClient.sql("SELECT count(*) FROM consumed_events WHERE consumer_name = :c AND event_id = :e")
                .param("c", consumer).param("e", eventId3).query(Integer.class).single();
        Integer opCount = jdbcClient.sql("SELECT count(*) FROM processed_logical_operations WHERE consumer_name = :c AND idempotency_key = :k")
                .param("c", consumer).param("k", failingKey).query(Integer.class).single();
        assertEquals(0, consumedCount);
        assertEquals(0, opCount);

        // Retry after rollback succeeds as Case C
        IdempotencyOutcome retry = dualIdempotencyExecutor.executeAtomically(
                consumer, eventId3, failingKey, sideEffects::incrementAndGet
        );
        assertEquals(IdempotencyOutcome.CASE_C_PROCESSED, retry);
        assertEquals(2, sideEffects.get());
    }

    @Test
    void shouldPublishMultipleEventTypesWithNullableDeliveryId() throws Exception {
        List<ProducerRecord<String, String>> captured = new ArrayList<>();
        when(kafkaTemplate.send(ArgumentMatchers.<ProducerRecord<String, String>>any())).thenAnswer(inv -> {
            ProducerRecord<String, String> rec = inv.getArgument(0);
            captured.add(rec);
            return CompletableFuture.<SendResult<String, String>>completedFuture(null);
        });

        UUID repoId = UUID.randomUUID();
        UUID linkedEventId = UUID.randomUUID();
        UUID unlinkedEventId = UUID.randomUUID();

        String linkedJson = objectMapper.writeValueAsString(new VorixEventEnvelope<>(
                linkedEventId, "REPOSITORY_LINKED", "2.0", Instant.now(),
                "corr-1", null, "REPOSITORY_LINKED:repo:" + repoId + ":v:1",
                repoId.toString(), repoId.toString(),
                new RepositoryLinkedPayload(42L, repoId, 1L, 100L, 500L, "vorix/api", "main", UUID.randomUUID())
        ));
        String unlinkedJson = objectMapper.writeValueAsString(new VorixEventEnvelope<>(
                unlinkedEventId, "REPOSITORY_UNLINKED", "2.0", Instant.now(),
                "corr-2", null, "REPOSITORY_UNLINKED:repo:" + repoId + ":v:2",
                repoId.toString(), repoId.toString(),
                new RepositoryUnlinkedPayload(42L, repoId, 2L, 100L, 500L, "vorix/api", "USER_UNLINKED")
        ));

        UUID outboxId1 = UUID.randomUUID();
        UUID outboxId2 = UUID.randomUUID();
        outboxJdbcRepository.enqueueDirect(new OutboxEnqueueCommand(
                outboxId1, null, "REPOSITORY_LINKED:repo:" + repoId + ":v:1", linkedEventId,
                "REPOSITORY_LINKED", "2.0", "corr-1", null, "REPOSITORY", repoId.toString(),
                "vorix.git.repository.events", repoId.toString(), linkedJson
        ));
        outboxJdbcRepository.enqueueDirect(new OutboxEnqueueCommand(
                outboxId2, null, "REPOSITORY_UNLINKED:repo:" + repoId + ":v:2", unlinkedEventId,
                "REPOSITORY_UNLINKED", "2.0", "corr-2", null, "REPOSITORY", repoId.toString(),
                "vorix.git.repository.events", repoId.toString(), unlinkedJson
        ));

        int published = outboxRelayScheduler.relayOutboxBatch();
        assertTrue(published >= 2);
        assertEquals(OutboxStatus.PUBLISHED, outboxEventRepository.findById(outboxId1).orElseThrow().getStatus());
        assertEquals(OutboxStatus.PUBLISHED, outboxEventRepository.findById(outboxId2).orElseThrow().getStatus());

        List<String> eventTypes = captured.stream()
                .map(r -> new String(r.headers().lastHeader("X-Vorix-Event-Type").value(), StandardCharsets.UTF_8))
                .toList();
        assertTrue(eventTypes.contains("REPOSITORY_LINKED"));
        assertTrue(eventTypes.contains("REPOSITORY_UNLINKED"));
        assertTrue(captured.stream().allMatch(r -> r.headers().lastHeader("X-GitHub-Delivery") == null));
    }
}
