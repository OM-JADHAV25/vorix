package com.vorix.contextservice.persistence.entity;

import com.vorix.contextservice.domain.enums.RepositoryLinkStatus;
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
@Table(name = "context_repository_state")
@Getter
@Setter
@NoArgsConstructor
public class ContextRepositoryStateEntity {

    @Id
    @Column(name = "repository_id", nullable = false)
    private UUID repositoryId;

    @Column(name = "current_project_id")
    private Long currentProjectId;

    @Column(name = "highest_seen_link_version", nullable = false)
    private Long highestSeenLinkVersion;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private RepositoryLinkStatus status;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}
