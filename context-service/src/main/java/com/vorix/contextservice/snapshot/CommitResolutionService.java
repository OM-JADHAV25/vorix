package com.vorix.contextservice.snapshot;

import com.vorix.contextservice.client.GitContentClient;
import com.vorix.contextservice.client.GitContentClient.BranchRefResponse;
import com.vorix.contextservice.client.GitUpstreamException;
import com.vorix.contextservice.client.GitUpstreamException.ErrorCategory;
import com.vorix.contextservice.domain.enums.CommitResolutionSource;
import com.vorix.contextservice.domain.model.IndexingJobRecord;
import com.vorix.contextservice.domain.validation.ShaHexValidator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Locale;
import java.util.UUID;

/**
 * Authoritative commit resolution service (C4 Section 4 / C0 Correction #1).
 *
 * Never trusts an event-provided headSha as proof of the repository's current commit identity.
 * Resolves the requested ref through Git Service, verifies repositoryId and linkVersion match,
 * validates the immutable 40-char non-zero SHA-1, and never substitutes another commit if missing.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class CommitResolutionService {

    public record ResolvedCommit(
            long projectId,
            UUID repositoryId,
            long linkVersion,
            String requestedRef,
            String resolvedCommitSha,
            CommitResolutionSource resolutionSource
    ) {
    }

    private final GitContentClient gitContentClient;

    public ResolvedCommit resolveAuthoritativeCommit(IndexingJobRecord job) {
        String requestedRef = (job.refName() != null && !job.refName().isBlank())
                ? job.refName().trim()
                : (job.defaultBranch() != null && !job.defaultBranch().isBlank() ? job.defaultBranch().trim() : null);
        if (requestedRef == null) {
            throw new GitUpstreamException(
                    ErrorCategory.NOT_FOUND_OR_REF_MISSING, 400, "MISSING_TARGET_REF",
                    "Indexing job has neither refName nor defaultBranch", null, null);
        }

        BranchRefResponse resolved = gitContentClient.resolveRef(job.repositoryId(), requestedRef);

        if (!job.repositoryId().equals(resolved.repositoryId())) {
            throw new GitUpstreamException(
                    ErrorCategory.MALFORMED_RESPONSE, 200, "REPOSITORY_ID_MISMATCH",
                    "Git Service /ref returned mismatched repositoryId", null, null);
        }
        if (resolved.linkVersion() != job.linkVersion()) {
            throw new GitUpstreamException(
                    ErrorCategory.REPOSITORY_UNLINKED_OR_INACTIVE, 409, "LINK_VERSION_MISMATCH",
                    "Git Service /ref linkVersion=" + resolved.linkVersion()
                            + " does not match job linkVersion=" + job.linkVersion(), null, null);
        }

        String normalizedSha = resolved.commitSha() != null ? resolved.commitSha().trim().toLowerCase(Locale.ROOT) : "";
        try {
            ShaHexValidator.requireNonZeroSha1Hex40(normalizedSha, "resolvedCommitSha");
        } catch (IllegalArgumentException ex) {
            throw new GitUpstreamException(
                    ErrorCategory.MALFORMED_RESPONSE, 200, "INVALID_RESOLVED_COMMIT_SHA",
                    "Git Service returned invalid or zero commit SHA for ref=" + requestedRef, null, ex);
        }

        if (job.targetCommitSha() != null && !job.targetCommitSha().equalsIgnoreCase(normalizedSha)) {
            log.info("Authoritative commit for jobId={} repoId={} ref={} resolved to {} (event carried {})",
                    job.jobId(), job.repositoryId(), requestedRef, normalizedSha, job.targetCommitSha());
        }

        return new ResolvedCommit(
                job.projectId(),
                job.repositoryId(),
                job.linkVersion(),
                requestedRef,
                normalizedSha,
                CommitResolutionSource.GIT_SERVICE_REF
        );
    }
}
