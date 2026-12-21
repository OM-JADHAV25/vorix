package com.vorix.contextservice.persistence.entity;

import jakarta.persistence.Column;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "context_branch_index_state")
@Getter
@Setter
@NoArgsConstructor
public class ContextBranchIndexStateEntity {

    @EmbeddedId
    private ContextBranchIndexStateId id;

    @Column(name = "active_generation_id")
    private UUID activeGenerationId;

    @Column(name = "active_commit_sha", length = 40)
    private String activeCommitSha;

    @Column(name = "activation_seq", nullable = false)
    private Long activationSeq;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}
