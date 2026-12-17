package com.vorix.gitservice.service.event;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.repository.ConnectedRepositoryRepository;
import com.vorix.gitservice.domain.repository.ProjectLifecycleStateJdbcRepository;
import com.vorix.gitservice.domain.repository.ProjectLifecycleStateJdbcRepository.UpsertOutcome;
import com.vorix.gitservice.service.event.DualIdempotencyExecutor.IdempotencyOutcome;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Consumes vorix.project.lifecycle events (PROJECT_DELETED, PROJECT_ARCHIVED, PROJECT_UNARCHIVED, PROJECT_RESTORED)
 * using 4-case DualIdempotencyExecutor and Q-D2 atomic PostgreSQL monotonic upsert.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ProjectDeletedConsumer {

    public static final String CONSUMER_NAME = "git-service-project-lifecycle-consumer";

    private final ObjectMapper objectMapper;
    private final DualIdempotencyExecutor dualIdempotencyExecutor;
    private final ProjectLifecycleStateJdbcRepository lifecycleStateRepository;
    private final ConnectedRepositoryRepository connectedRepositoryRepository;
    private final AnalysisEventFactory eventFactory;
    private final AnalysisEventPublisher eventPublisher;

    @KafkaListener(
            topics = "${vorix.kafka.topics.project-lifecycle:vorix.project.lifecycle}",
            groupId = "git-service-project-lifecycle",
            containerFactory = "manualAckKafkaListenerContainerFactory",
            autoStartup = "${vorix.kafka.consumers.project-lifecycle-enabled:false}"
    )
    public void onProjectLifecycleEvent(String rawMessage, Acknowledgment acknowledgment) {
        processProjectLifecycleMessage(rawMessage);
        if (acknowledgment != null) {
            acknowledgment.acknowledge();
        }
    }

    public IdempotencyOutcome processProjectLifecycleMessage(String rawMessage) {
        try {
            JsonNode envelope = objectMapper.readTree(rawMessage);
            UUID eventId = UUID.fromString(envelope.path("eventId").asText());
            String eventType = envelope.path("eventType").asText();
            String idempotencyKey = envelope.path("idempotencyKey").asText();
            JsonNode payload = envelope.path("payload");
            Long projectId = payload.path("projectId").asLong();
            long lifecycleVersion = payload.path("projectLifecycleVersion").asLong();
            String targetStatus = resolveTargetStatus(eventType, payload.path("deletionType").asText("SOFT"));

            return dualIdempotencyExecutor.executeAtomically(CONSUMER_NAME, eventId, idempotencyKey, () -> {
                UpsertOutcome upsert = lifecycleStateRepository.upsertMonotonic(
                        projectId, lifecycleVersion, targetStatus, eventId
                );
                if (upsert != UpsertOutcome.ACCEPTED) {
                    log.info("Ignored stale or duplicate project lifecycle event. ProjectId={}, Version={}, Outcome={}",
                            projectId, lifecycleVersion, upsert);
                    return;
                }

                if ("SOFT_DELETED".equals(targetStatus) || "HARD_DELETED".equals(targetStatus)) {
                    Instant now = Instant.now();
                    List<ConnectedRepository> linked = connectedRepositoryRepository.findAllByProjectIdForUpdate(projectId);
                    for (ConnectedRepository repo : linked) {
                        repo.setProjectId(null);
                        repo.setLinkVersion(repo.getLinkVersion() + 1L);
                        repo.setUnlinkedAt(now);
                        connectedRepositoryRepository.save(repo);

                        var unlinkEvent = eventFactory.createRepositoryUnlinkedEvent(
                                repo, projectId, "PROJECT_DELETED", eventId.toString()
                        );
                        eventPublisher.publishInCurrentTransaction(unlinkEvent);
                    }
                    log.info("Processed {} for projectId={} (v={}): unlinked {} repositories.",
                            eventType, projectId, lifecycleVersion, linked.size());
                } else if ("ARCHIVED".equals(targetStatus)) {
                    // Rev 1.3 Issue 6: ARCHIVED preserves connected_repositories links & linkVersion; webhooks are suspended!
                    log.info("Processed PROJECT_ARCHIVED for projectId={} (v={}): preserved repository links, suspended webhook indexing.",
                            projectId, lifecycleVersion);
                } else {
                    // PROJECT_UNARCHIVED or PROJECT_RESTORED -> update state to ACTIVE only; NEVER auto-relink repos!
                    log.info("Processed {} for projectId={} (v={}): restored ACTIVE project lifecycle state.",
                            eventType, projectId, lifecycleVersion);
                }
            });
        } catch (RuntimeException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalArgumentException("Malformed project lifecycle event envelope", ex);
        }
    }

    private static String resolveTargetStatus(String eventType, String deletionType) {
        return switch (eventType) {
            case "PROJECT_ARCHIVED" -> "ARCHIVED";
            case "PROJECT_UNARCHIVED", "PROJECT_RESTORED" -> "ACTIVE";
            case "PROJECT_DELETED" -> "HARD".equalsIgnoreCase(deletionType) ? "HARD_DELETED" : "SOFT_DELETED";
            default -> throw new IllegalArgumentException("Unsupported project lifecycle eventType: " + eventType);
        };
    }
}
