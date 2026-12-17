package com.vorix.projectservice.dto.request;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CreateProjectRequest(

        @NotBlank(message = "Project name is required")
        @Size(min = 3, max = 50, message = "Project name must be between 3 and 50 characters")
        String projectName,

        @Size(max = 1000, message = "Description cannot exceed 1000 characters")
        String description,

        @Deprecated
        @Schema(
                deprecated = true,
                description = "Deprecated in v1: optional non-authoritative metadata. Use git-service /api/v1/git/projects/{projectId}/repositories for authoritative linked repositories."
        )
        String githubUrl

) {}