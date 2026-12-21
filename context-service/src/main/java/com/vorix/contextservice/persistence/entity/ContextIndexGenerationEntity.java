package com.vorix.contextservice.persistence.entity;

import com.vorix.contextservice.domain.enums.IndexGenerationStatus;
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
@Table(name = "context_index_generations")
@Getter
@Setter
@NoArgsConstructor
public class ContextIndexGenerationEntity {

    @Id
    @Column(name = "generation_id", nullable = false)
    private UUID generationId;

    @Column(name = "project_id", nullable = false)
    private Long projectId;

    @Column(name = "repository_id", nullable = false)
    private UUID repositoryId;

    @Column(name = "link_version", nullable = false)
    private Long linkVersion;

    @Column(name = "ref_name", nullable = false, length = 255)
    private String refName;

    @Column(name = "target_commit_sha", nullable = false, length = 40)
    private String targetCommitSha;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 16)
    private IndexGenerationStatus status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}
