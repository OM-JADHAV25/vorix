package com.vorix.contextservice.security.authorization;

import com.vorix.contextservice.domain.validation.SafeProjectIdValidator;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable, synchronously verified Q-F4 Guarantee A authorization scope bound to live repository link versions.
 */
public record VerifiedProjectScope(
        long projectId,
        RemoteProjectStatus projectStatus,
        Map<UUID, Long> authorizedRepoLinkVersions
) {
    public VerifiedProjectScope {
        SafeProjectIdValidator.requireValid(projectId);
        Objects.requireNonNull(projectStatus, "projectStatus must not be null");
        Objects.requireNonNull(authorizedRepoLinkVersions, "authorizedRepoLinkVersions must not be null");
        authorizedRepoLinkVersions = Collections.unmodifiableMap(new LinkedHashMap<>(authorizedRepoLinkVersions));
    }

    public boolean hasAuthorizedRepositories() {
        return !authorizedRepoLinkVersions.isEmpty();
    }
}
