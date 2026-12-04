package com.vorix.gitservice.domain.repository;

import com.vorix.gitservice.domain.model.AnalysisOutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface AnalysisOutboxEventRepository extends JpaRepository<AnalysisOutboxEvent, UUID> {

    Optional<AnalysisOutboxEvent> findByIdempotencyKey(String idempotencyKey);

    List<AnalysisOutboxEvent> findByDeliveryId(String deliveryId);

    void deleteByDeliveryId(String deliveryId);
}
