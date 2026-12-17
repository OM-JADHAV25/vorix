package com.vorix.gitservice.domain.repository;

import com.vorix.gitservice.domain.model.GitHubInstallationUser;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface GitHubInstallationUserRepository extends JpaRepository<GitHubInstallationUser, UUID> {

    Optional<GitHubInstallationUser> findByUserIdAndInstallation_Id(UUID userId, UUID installationId);

    Optional<GitHubInstallationUser> findByUserIdAndInstallation_GithubInstallationId(UUID userId, Long githubInstallationId);

    List<GitHubInstallationUser> findByUserIdAndRevokedAtIsNull(UUID userId);
}
