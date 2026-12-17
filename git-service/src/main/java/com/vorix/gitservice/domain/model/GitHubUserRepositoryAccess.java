package com.vorix.gitservice.domain.model;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(
        name = "github_user_repository_access",
        uniqueConstraints = @UniqueConstraint(
                name = "uk_github_user_repo_access",
                columnNames = {"user_id", "installation_id", "github_repository_id"}
        )
)
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class GitHubUserRepositoryAccess {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "user_id", nullable = false)
    private UUID userId;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "installation_id", nullable = false)
    private GitHubInstallation installation;

    @Column(name = "github_repository_id", nullable = false)
    private Long githubRepositoryId;

    @Column(name = "repository_full_name", nullable = false)
    private String repositoryFullName;

    @Column(name = "permission_level", nullable = false, length = 32)
    private String permissionLevel;

    @Column(name = "can_link", nullable = false)
    private boolean canLink;

    @Column(name = "verified_at", nullable = false)
    private Instant verifiedAt;
}
