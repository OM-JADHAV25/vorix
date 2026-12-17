package com.vorix.gitservice.domain.repository;

import com.vorix.gitservice.domain.model.GitHubUserRepositoryAccess;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface GitHubUserRepositoryAccessRepository extends JpaRepository<GitHubUserRepositoryAccess, UUID> {

    Optional<GitHubUserRepositoryAccess> findByUserIdAndInstallation_IdAndGithubRepositoryId(
            UUID userId,
            UUID installationId,
            Long githubRepositoryId
    );

    List<GitHubUserRepositoryAccess> findByUserIdAndInstallation_Id(UUID userId, UUID installationId);

    void deleteByUserIdAndInstallation_Id(UUID userId, UUID installationId);
}
