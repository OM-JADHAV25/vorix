package com.vorix.gitservice.domain.repository;

import com.vorix.gitservice.domain.model.ConnectedRepository;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ConnectedRepositoryRepository extends JpaRepository<ConnectedRepository, UUID> {

    Optional<ConnectedRepository> findByGithubRepositoryId(Long githubRepositoryId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT r FROM ConnectedRepository r JOIN FETCH r.installation WHERE r.id = :id")
    Optional<ConnectedRepository> findByIdForUpdate(@Param("id") UUID id);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT r FROM ConnectedRepository r WHERE r.githubRepositoryId = :githubRepositoryId")
    Optional<ConnectedRepository> findByGithubRepositoryIdForUpdate(@Param("githubRepositoryId") Long githubRepositoryId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT r FROM ConnectedRepository r WHERE r.installation.id = :installationId")
    List<ConnectedRepository> findAllByInstallationIdForUpdate(@Param("installationId") UUID installationId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT r FROM ConnectedRepository r WHERE r.projectId = :projectId")
    List<ConnectedRepository> findAllByProjectIdForUpdate(@Param("projectId") Long projectId);

    List<ConnectedRepository> findByProjectIdAndIsActiveTrue(Long projectId);

    List<ConnectedRepository> findByInstallation_GithubInstallationId(Long installationId);

    List<ConnectedRepository> findByInstallation_IdAndIsActiveTrue(UUID installationId);

    Optional<ConnectedRepository> findByInstallation_GithubInstallationIdAndGithubRepositoryId(
            Long installationId,
            Long githubRepositoryId
    );

    boolean existsByGithubRepositoryId(Long githubRepositoryId);
}
