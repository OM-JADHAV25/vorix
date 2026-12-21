package com.vorix.contextservice.persistence.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;
import java.util.UUID;

@Embeddable
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
public class ContextBranchIndexStateId implements Serializable {

    @Column(name = "repository_id", nullable = false)
    private UUID repositoryId;

    @Column(name = "link_version", nullable = false)
    private Long linkVersion;

    @Column(name = "ref_name", nullable = false, length = 255)
    private String refName;
}
