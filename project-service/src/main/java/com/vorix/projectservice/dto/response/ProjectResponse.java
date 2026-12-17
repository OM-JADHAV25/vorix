package com.vorix.projectservice.dto.response;

import com.vorix.projectservice.entity.enums.ProjectStatus;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.LocalDateTime;

public record ProjectResponse (

        Long id,
        String projectName,
        String description,
        @Deprecated
        @Schema(
                deprecated = true,
                description = "Deprecated in v1: optional non-authoritative metadata. Use git-service /api/v1/git/projects/{projectId}/repositories for authoritative linked repositories."
        )
        String githubUrl,
        ProjectStatus status,
        LocalDateTime createdAt
) {}
