package com.vorix.gitservice.domain.repository;

import com.vorix.gitservice.domain.model.WebhookEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;

public interface WebhookEventRepository extends JpaRepository<WebhookEvent, UUID> {

    boolean existsByDeliveryId(String deliveryId);

    Optional<WebhookEvent> findByDeliveryId(String deliveryId);

    void deleteByDeliveryId(String deliveryId);

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE WebhookEvent e
            SET e.status = com.vorix.gitservice.domain.enums.WebhookStatus.PROCESSING,
                e.attemptCount = e.attemptCount + 1,
                e.errorMessage = null,
                e.updatedAt = :updatedAt
            WHERE e.deliveryId = :deliveryId
              AND e.status IN (
                  com.vorix.gitservice.domain.enums.WebhookStatus.PENDING,
                  com.vorix.gitservice.domain.enums.WebhookStatus.FAILED
              )
            """)
    int claimExistingForProcessing(
            @Param("deliveryId") String deliveryId,
            @Param("updatedAt") LocalDateTime updatedAt
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE WebhookEvent e
            SET e.status = com.vorix.gitservice.domain.enums.WebhookStatus.PROCESSED,
                e.processedAt = :processedAt,
                e.errorMessage = null,
                e.updatedAt = :updatedAt
            WHERE e.deliveryId = :deliveryId
              AND e.status = com.vorix.gitservice.domain.enums.WebhookStatus.PROCESSING
            """)
    int markAsProcessed(
            @Param("deliveryId") String deliveryId,
            @Param("processedAt") LocalDateTime processedAt,
            @Param("updatedAt") LocalDateTime updatedAt
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            UPDATE WebhookEvent e
            SET e.status = com.vorix.gitservice.domain.enums.WebhookStatus.FAILED,
                e.errorMessage = :errorMessage,
                e.updatedAt = :updatedAt
            WHERE e.deliveryId = :deliveryId
              AND e.status = com.vorix.gitservice.domain.enums.WebhookStatus.PROCESSING
            """)
    int markAsFailed(
            @Param("deliveryId") String deliveryId,
            @Param("errorMessage") String errorMessage,
            @Param("updatedAt") LocalDateTime updatedAt
    );
}
