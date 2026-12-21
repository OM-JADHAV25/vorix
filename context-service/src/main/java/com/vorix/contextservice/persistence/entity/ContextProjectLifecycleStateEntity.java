package com.vorix.contextservice.persistence.entity;

import com.vorix.contextservice.domain.enums.ProjectLifecycleStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "context_project_lifecycle_state")
@Getter
@Setter
@NoArgsConstructor
public class ContextProjectLifecycleStateEntity {

    @Id
    @Column(name = "project_id", nullable = false)
    private Long projectId;

    @Column(name = "lifecycle_version", nullable = false)
    private Long lifecycleVersion;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private ProjectLifecycleStatus status;

    @Column(name = "last_event_id", nullable = false)
    private UUID lastEventId;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}
