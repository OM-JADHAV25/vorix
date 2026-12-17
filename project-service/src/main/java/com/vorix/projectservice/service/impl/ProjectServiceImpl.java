package com.vorix.projectservice.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.projectservice.dto.request.CreateProjectRequest;
import com.vorix.projectservice.dto.request.UpdateProjectRequest;
import com.vorix.projectservice.dto.response.ProjectResponse;
import com.vorix.projectservice.entity.Project;
import com.vorix.projectservice.entity.enums.ProjectStatus;
import com.vorix.projectservice.exception.ResourceNotFoundException;
import com.vorix.projectservice.mapper.ProjectMapper;
import com.vorix.projectservice.outbox.ProjectOutboxJdbcRepository;
import com.vorix.projectservice.repository.ProjectRepository;
import com.vorix.projectservice.service.ProjectService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
@Transactional(readOnly = true)
public class ProjectServiceImpl implements ProjectService {

    private final ProjectRepository projectRepository;
    private final ProjectMapper projectMapper;
    private final ProjectOutboxJdbcRepository outboxJdbcRepository;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${vorix.kafka.topics.project-lifecycle:vorix.project.lifecycle}")
    private String projectLifecycleTopic = "vorix.project.lifecycle";

    @Override
    @Transactional
    public ProjectResponse createProject(CreateProjectRequest request, UUID ownerId) {
        log.info("Creating project with name: {}", request.projectName());
        Project project = Project.builder()
                .ownerId(ownerId)
                .projectName(request.projectName())
                .description(request.description())
                .githubUrl(request.githubUrl())
                .status(ProjectStatus.ACTIVE)
                .lifecycleVersion(1L)
                .build();

        Project savedProject = projectRepository.save(project);
        log.info("Project created successfully with id: {}", savedProject.getId());
        return projectMapper.toResponse(savedProject);
    }

    @Override
    public ProjectResponse getProjectById(Long id, UUID ownerId) {
        Project project = projectRepository
                .findByIdAndOwnerIdAndStatusNot(id, ownerId, ProjectStatus.DELETED)
                .orElseThrow(() -> new ResourceNotFoundException("Project not found"));
        return projectMapper.toResponse(project);
    }

    @Override
    public Page<ProjectResponse> getAllProjects(
            UUID ownerId,
            String search,
            ProjectStatus status,
            int page,
            int size,
            String sortBy,
            String direction
    ) {
        Sort sort = direction.equalsIgnoreCase("desc")
                ? Sort.by(sortBy).descending()
                : Sort.by(sortBy).ascending();
        Pageable pageable = PageRequest.of(page, size, sort);
        String searchTerm = search == null ? "" : search;

        Page<Project> projects = (status != null)
                ? projectRepository.findByOwnerIdAndStatusAndProjectNameContainingIgnoreCase(ownerId, status, searchTerm, pageable)
                : projectRepository.findByOwnerIdAndStatusNotAndProjectNameContainingIgnoreCase(ownerId, ProjectStatus.DELETED, searchTerm, pageable);

        return projects.map(projectMapper::toResponse);
    }

    @Override
    @Transactional
    public ProjectResponse updateProject(Long id, UpdateProjectRequest request, UUID ownerId) {
        Project project = projectRepository
                .findByIdAndOwnerIdAndStatusNot(id, ownerId, ProjectStatus.DELETED)
                .orElseThrow(() -> new ResourceNotFoundException("Project not found"));

        project.setProjectName(request.projectName());
        project.setDescription(request.description());
        project.setGithubUrl(request.githubUrl());
        projectRepository.save(project);
        return projectMapper.toResponse(project);
    }

    @Override
    @Transactional
    public ProjectResponse archiveProject(Long id, UUID ownerId) {
        Project project = projectRepository.findByIdAndOwnerIdForUpdate(id, ownerId)
                .orElseThrow(() -> new ResourceNotFoundException("Project not found"));
        if (project.getStatus() == ProjectStatus.DELETED) {
            throw new IllegalStateException("Cannot archive a deleted project");
        }
        if (project.getStatus() == ProjectStatus.ARCHIVED) {
            return projectMapper.toResponse(project);
        }
        project.setStatus(ProjectStatus.ARCHIVED);
        project.setLifecycleVersion(project.getLifecycleVersion() + 1L);
        projectRepository.save(project);
        enqueueLifecycleEvent(project.getId(), project.getLifecycleVersion(), "PROJECT_ARCHIVED", null);
        return projectMapper.toResponse(project);
    }

    @Override
    @Transactional
    public ProjectResponse unarchiveProject(Long id, UUID ownerId) {
        Project project = projectRepository.findByIdAndOwnerIdForUpdate(id, ownerId)
                .orElseThrow(() -> new ResourceNotFoundException("Project not found"));
        if (project.getStatus() != ProjectStatus.ARCHIVED) {
            throw new IllegalStateException("Only ARCHIVED projects can be unarchived");
        }
        project.setStatus(ProjectStatus.ACTIVE);
        project.setLifecycleVersion(project.getLifecycleVersion() + 1L);
        projectRepository.save(project);
        enqueueLifecycleEvent(project.getId(), project.getLifecycleVersion(), "PROJECT_UNARCHIVED", null);
        return projectMapper.toResponse(project);
    }

    @Override
    @Transactional
    public ProjectResponse restoreProject(Long id, UUID ownerId) {
        Project project = projectRepository.findByIdAndOwnerIdForUpdate(id, ownerId)
                .orElseThrow(() -> new ResourceNotFoundException("Project not found"));
        if (project.getStatus() != ProjectStatus.DELETED) {
            throw new IllegalStateException("Only soft-deleted projects can be restored");
        }
        project.setStatus(ProjectStatus.ACTIVE);
        project.setDeletedAt(null);
        project.setLifecycleVersion(project.getLifecycleVersion() + 1L);
        projectRepository.save(project);
        enqueueLifecycleEvent(project.getId(), project.getLifecycleVersion(), "PROJECT_RESTORED", null);
        return projectMapper.toResponse(project);
    }

    @Override
    @Transactional
    public void softDeleteProject(Long id, UUID ownerId) {
        Project project = projectRepository.findByIdAndOwnerIdForUpdate(id, ownerId)
                .orElseThrow(() -> new ResourceNotFoundException("Project not found"));
        if (project.getStatus() == ProjectStatus.DELETED) {
            throw new ResourceNotFoundException("Project not found");
        }
        project.setStatus(ProjectStatus.DELETED);
        project.setDeletedAt(LocalDateTime.now());
        project.setLifecycleVersion(project.getLifecycleVersion() + 1L);
        projectRepository.save(project);
        enqueueLifecycleEvent(project.getId(), project.getLifecycleVersion(), "PROJECT_DELETED", "SOFT");
        log.info("Project soft deleted with id={}, lifecycleVersion={}", id, project.getLifecycleVersion());
    }

    @Override
    @Transactional
    public void hardDeleteProject(Long id, UUID ownerId) {
        Project project = projectRepository.findByIdAndOwnerIdForUpdate(id, ownerId)
                .orElseThrow(() -> new ResourceNotFoundException("Project not found"));
        long nextVersion = project.getLifecycleVersion() + 1L;
        enqueueLifecycleEvent(project.getId(), nextVersion, "PROJECT_DELETED", "HARD");
        projectRepository.delete(project);
        log.warn("Project permanently deleted with id={}, lifecycleVersion={}", id, nextVersion);
    }

    private void enqueueLifecycleEvent(Long projectId, long lifecycleVersion, String eventType, String deletionType) {
        if (outboxJdbcRepository == null) {
            return;
        }
        String idempotencyKey = eventType + ":project:" + projectId + ":v:" + lifecycleVersion;
        UUID eventId = UUID.nameUUIDFromBytes(idempotencyKey.getBytes(StandardCharsets.UTF_8));
        String partitionKey = String.valueOf(projectId);
        String correlationId = MDC.get("correlationId");
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = UUID.randomUUID().toString();
        }

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("projectId", projectId);
        payload.put("projectLifecycleVersion", lifecycleVersion);
        if (deletionType != null) {
            payload.put("deletionType", deletionType);
        }

        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("eventId", eventId.toString());
        envelope.put("eventType", eventType);
        envelope.put("eventVersion", "2.0");
        envelope.put("occurredAt", Instant.now().toString());
        envelope.put("correlationId", correlationId);
        envelope.put("causationId", null);
        envelope.put("idempotencyKey", idempotencyKey);
        envelope.put("partitionKey", partitionKey);
        envelope.put("aggregateId", partitionKey);
        envelope.put("payload", payload);

        try {
            String json = objectMapper.writeValueAsString(envelope);
            outboxJdbcRepository.enqueueInCurrentTransaction(
                    UUID.randomUUID(),
                    idempotencyKey,
                    eventId,
                    eventType,
                    "2.0",
                    correlationId,
                    null,
                    partitionKey,
                    projectLifecycleTopic,
                    partitionKey,
                    json
            );
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to enqueue project lifecycle outbox event", ex);
        }
    }
}
