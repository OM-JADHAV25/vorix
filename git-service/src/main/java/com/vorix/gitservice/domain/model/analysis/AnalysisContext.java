package com.vorix.gitservice.domain.model.analysis;

import com.vorix.gitservice.domain.model.commit.CommitComparison;
import com.vorix.gitservice.domain.model.github.RepositoryMetadata;

import java.util.UUID;

public record AnalysisContext(
        Long projectId,
        UUID repositoryId,
        long linkVersion,
        Long installationId,
        String triggerType,
        String ref,
        Long pullRequestNumber,
        RepositoryMetadata repository,
        CommitComparison comparison
) {
}
