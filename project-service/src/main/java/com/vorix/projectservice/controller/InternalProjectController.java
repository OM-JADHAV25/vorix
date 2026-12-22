package com.vorix.projectservice.controller;

import com.vorix.projectservice.entity.Project;
import com.vorix.projectservice.entity.enums.ProjectStatus;
import com.vorix.projectservice.repository.ProjectRepository;
import com.vorix.projectservice.security.jwt.VorixJwtPrincipal;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@RestController
@RequestMapping("/internal/v1/projects")
@RequiredArgsConstructor
public class InternalProjectController {

    private static final Set<String> ALLOWED_DELEGATED_ACTORS = Set.of(
            "git-service",
            "context-service",
            "agent-service"
    );

    public enum ProjectAction {
        LINK_REPOSITORY,
        UNLINK_REPOSITORY,
        READ_PROJECT,
        QUERY_CONTEXT,
        MUTATE_CONTEXT_INDEX,
        RUN_AGENT
    }

    public record AuthorizeProjectResponse(
            boolean allowed,
            ProjectStatus projectStatus,
            long lifecycleVersion,
            String reasonCode
    ) {
    }

    public record InternalProjectMetadataResponse(
            Long projectId,
            UUID ownerId,
            String projectName,
            ProjectStatus status,
            long lifecycleVersion
    ) {
    }

    public record ProjectLifecycleStateResponse(
            Long projectId,
            ProjectStatus status,
            long lifecycleVersion
    ) {
    }

    private final ProjectRepository projectRepository;

    @PostMapping(value = "/{projectId}/authorize", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> authorize(
            @PathVariable Long projectId,
            @RequestBody Map<String, Object> body,
            Authentication authentication,
            HttpServletRequest request
    ) {
        VorixJwtPrincipal principal = requirePrincipal(authentication);
        if (!principal.isDelegatedToken()
                || !principal.hasAudience("project-service")
                || !principal.hasScope("internal:projects:authorize")
                || principal.actorSub() == null
                || !ALLOWED_DELEGATED_ACTORS.contains(principal.actorSub())) {
            return problem(HttpStatus.FORBIDDEN, "INSUFFICIENT_DELEGATION_POLICY",
                    "Forbidden", "DELEGATED JWT with aud=project-service, allowlisted act.sub, and scope=internal:projects:authorize is required.", request);
        }

        // Security rule (Q-A5): NEVER accept userId in request body; derive userId exclusively from verified DELEGATED JWT sub
        if (body == null || body.containsKey("userId") || body.containsKey("user_id")) {
            return problem(HttpStatus.BAD_REQUEST, "INVALID_AUTHORIZATION_REQUEST",
                    "Bad Request", "Request body must contain only 'action' and must never supply userId.", request);
        }

        Object actionObj = body.get("action");
        String actionStr = actionObj != null ? actionObj.toString() : null;
        ProjectAction action;
        try {
            action = ProjectAction.valueOf(actionStr);
        } catch (Exception ex) {
            return problem(HttpStatus.BAD_REQUEST, "INVALID_PROJECT_ACTION",
                    "Bad Request", "Unsupported or missing action: " + actionStr, request);
        }

        UUID authenticatedUserId = principal.userId();
        Project project = projectRepository.findById(projectId).orElse(null);
        if (project == null) {
            return problem(HttpStatus.NOT_FOUND, "PROJECT_NOT_FOUND",
                    "Not Found", "Project not found.", request);
        }

        if (project.getStatus() == ProjectStatus.DELETED) {
            return ResponseEntity.ok(new AuthorizeProjectResponse(
                    false, ProjectStatus.DELETED, project.getLifecycleVersion(), "PROJECT_DELETED"
            ));
        }

        if (!project.getOwnerId().equals(authenticatedUserId)) {
            return ResponseEntity.ok(new AuthorizeProjectResponse(
                    false, project.getStatus(), project.getLifecycleVersion(), "NOT_PROJECT_OWNER"
            ));
        }

        if (project.getStatus() == ProjectStatus.ARCHIVED) {
            boolean allowedOnArchived = action == ProjectAction.UNLINK_REPOSITORY
                    || action == ProjectAction.READ_PROJECT
                    || action == ProjectAction.QUERY_CONTEXT;
            return ResponseEntity.ok(new AuthorizeProjectResponse(
                    allowedOnArchived,
                    ProjectStatus.ARCHIVED,
                    project.getLifecycleVersion(),
                    allowedOnArchived ? "ALLOWED_READ_OR_UNLINK_ON_ARCHIVED" : "PROJECT_ARCHIVED"
            ));
        }

        // ACTIVE or ANALYZING: owner is permitted for all 5 actions
        return ResponseEntity.ok(new AuthorizeProjectResponse(
                true, project.getStatus(), project.getLifecycleVersion(), "ALLOWED"
        ));
    }

    @GetMapping(value = "/{projectId}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> getProjectMetadata(
            @PathVariable Long projectId,
            Authentication authentication,
            HttpServletRequest request
    ) {
        VorixJwtPrincipal principal = requirePrincipal(authentication);
        if (!principal.hasAudience("project-service") || !principal.hasScope("internal:projects:read")) {
            return problem(HttpStatus.FORBIDDEN, "INSUFFICIENT_SCOPE",
                    "Forbidden", "Scope internal:projects:read and aud=project-service are required.", request);
        }

        Project project = projectRepository.findById(projectId).orElse(null);
        if (project == null) {
            return problem(HttpStatus.NOT_FOUND, "PROJECT_NOT_FOUND", "Not Found", "Project not found.", request);
        }

        if (principal.isDelegatedToken() && !project.getOwnerId().equals(principal.userId())) {
            return problem(HttpStatus.FORBIDDEN, "NOT_PROJECT_OWNER", "Forbidden", "Caller does not own this project.", request);
        }
        if (!principal.isServiceToken() && !principal.isDelegatedToken()) {
            return problem(HttpStatus.FORBIDDEN, "INVALID_TOKEN_TYPE", "Forbidden", "SERVICE or DELEGATED token required.", request);
        }

        return ResponseEntity.ok(new InternalProjectMetadataResponse(
                project.getId(),
                project.getOwnerId(),
                project.getProjectName(),
                project.getStatus(),
                project.getLifecycleVersion()
        ));
    }

    @GetMapping(value = "/{projectId}/lifecycle-state", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> getLifecycleState(
            @PathVariable Long projectId,
            Authentication authentication,
            HttpServletRequest request
    ) {
        VorixJwtPrincipal principal = requirePrincipal(authentication);
        // Q-A5b: strictly SERVICE token with internal:projects:lifecycle:read
        if (!principal.isServiceToken()
                || !principal.hasAudience("project-service")
                || !principal.hasScope("internal:projects:lifecycle:read")) {
            return problem(HttpStatus.FORBIDDEN, "INSUFFICIENT_SERVICE_SCOPE",
                    "Forbidden", "SERVICE JWT with aud=project-service and scope=internal:projects:lifecycle:read is required.", request);
        }

        Project project = projectRepository.findById(projectId).orElse(null);
        if (project == null) {
            return problem(HttpStatus.NOT_FOUND, "PROJECT_NOT_FOUND", "Not Found", "Project not found.", request);
        }

        return ResponseEntity.ok(new ProjectLifecycleStateResponse(
                project.getId(),
                project.getStatus(),
                project.getLifecycleVersion()
        ));
    }

    private static VorixJwtPrincipal requirePrincipal(Authentication authentication) {
        if (authentication == null || !(authentication.getPrincipal() instanceof VorixJwtPrincipal principal)) {
            throw new SecurityException("Missing verified JWT principal");
        }
        return principal;
    }

    private static ResponseEntity<ProblemDetail> problem(
            HttpStatus status,
            String errorCode,
            String title,
            String detail,
            HttpServletRequest req
    ) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, detail);
        pd.setType(URI.create("https://vorix.dev/problems/" + errorCode.toLowerCase().replace('_', '-')));
        pd.setTitle(title);
        pd.setInstance(URI.create(req.getRequestURI()));
        pd.setProperty("errorCode", errorCode);
        pd.setProperty("correlationId", MDC.get("correlationId"));
        pd.setProperty("timestamp", Instant.now().toString());
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_PROBLEM_JSON).body(pd);
    }
}
