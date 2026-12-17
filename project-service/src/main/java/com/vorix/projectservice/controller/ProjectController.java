package com.vorix.projectservice.controller;

import com.vorix.projectservice.dto.common.ApiResponse;
import com.vorix.projectservice.dto.request.CreateProjectRequest;
import com.vorix.projectservice.dto.request.UpdateProjectRequest;
import com.vorix.projectservice.dto.response.ProjectResponse;
import com.vorix.projectservice.entity.enums.ProjectStatus;
import com.vorix.projectservice.security.jwt.VorixJwtPrincipal;
import com.vorix.projectservice.service.ProjectService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/projects")
@RequiredArgsConstructor
public class ProjectController {

    private final ProjectService projectService;

    @PostMapping
    public ApiResponse<ProjectResponse> createProject(
            Authentication authentication,
            @Valid @RequestBody CreateProjectRequest request
    ) {
        UUID ownerId = requireAuthenticatedUserId(authentication);
        ProjectResponse response = projectService.createProject(request, ownerId);
        return ApiResponse.success("Project created successfully", response);
    }

    @GetMapping
    public ApiResponse<Page<ProjectResponse>> getAllProjects(
            Authentication authentication,
            @RequestParam(required = false) String search,
            @RequestParam(required = false) ProjectStatus status,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "10") int size,
            @RequestParam(defaultValue = "createdAt") String sortBy,
            @RequestParam(defaultValue = "desc") String direction
    ) {
        UUID ownerId = requireAuthenticatedUserId(authentication);
        return ApiResponse.success(
                "Projects fetched successfully",
                projectService.getAllProjects(ownerId, search, status, page, size, sortBy, direction)
        );
    }

    @GetMapping("/{id}")
    public ApiResponse<ProjectResponse> getProjectById(
            Authentication authentication,
            @PathVariable Long id
    ) {
        UUID ownerId = requireAuthenticatedUserId(authentication);
        return ApiResponse.success(
                "Project fetched successfully",
                projectService.getProjectById(id, ownerId)
        );
    }

    @PutMapping("/{id}")
    public ApiResponse<ProjectResponse> updateProject(
            Authentication authentication,
            @PathVariable Long id,
            @Valid @RequestBody UpdateProjectRequest request
    ) {
        UUID ownerId = requireAuthenticatedUserId(authentication);
        return ApiResponse.success(
                "Project updated successfully",
                projectService.updateProject(id, request, ownerId)
        );
    }

    @PostMapping("/{id}/archive")
    public ApiResponse<ProjectResponse> archiveProject(
            Authentication authentication,
            @PathVariable Long id
    ) {
        UUID ownerId = requireAuthenticatedUserId(authentication);
        return ApiResponse.success(
                "Project archived successfully",
                projectService.archiveProject(id, ownerId)
        );
    }

    @PostMapping("/{id}/unarchive")
    public ApiResponse<ProjectResponse> unarchiveProject(
            Authentication authentication,
            @PathVariable Long id
    ) {
        UUID ownerId = requireAuthenticatedUserId(authentication);
        return ApiResponse.success(
                "Project unarchived successfully",
                projectService.unarchiveProject(id, ownerId)
        );
    }

    @PostMapping("/{id}/restore")
    public ApiResponse<ProjectResponse> restoreProject(
            Authentication authentication,
            @PathVariable Long id
    ) {
        UUID ownerId = requireAuthenticatedUserId(authentication);
        return ApiResponse.success(
                "Project restored successfully",
                projectService.restoreProject(id, ownerId)
        );
    }

    @DeleteMapping("/{id}")
    public ApiResponse<Void> softDeleteProject(
            Authentication authentication,
            @PathVariable Long id
    ) {
        UUID ownerId = requireAuthenticatedUserId(authentication);
        projectService.softDeleteProject(id, ownerId);
        return ApiResponse.success("Project deleted successfully", null);
    }

    @DeleteMapping("/{id}/permanent")
    public ApiResponse<Void> hardDeleteProject(
            Authentication authentication,
            @PathVariable Long id
    ) {
        UUID ownerId = requireAuthenticatedUserId(authentication);
        projectService.hardDeleteProject(id, ownerId);
        return ApiResponse.success("Project permanently deleted", null);
    }

    private static UUID requireAuthenticatedUserId(Authentication authentication) {
        if (authentication == null || !(authentication.getPrincipal() instanceof VorixJwtPrincipal principal)) {
            throw new AccessDeniedException("Verified JWT authentication is required");
        }
        if (!principal.isAccessToken() || !principal.hasAudience("vorix-api")) {
            throw new AccessDeniedException("User ACCESS token with aud=vorix-api is required");
        }
        return principal.userId();
    }
}
