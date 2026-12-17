package com.vorix.gitservice.service.analysis;

import com.vorix.gitservice.domain.model.analysis.AnalysisContext;

import java.util.UUID;

public interface AnalysisContextBuilder {

    AnalysisContext build(
            Long projectId,
            UUID repositoryId,
            long linkVersion,
            Long installationId,
            String triggerType,
            String ref,
            Long pullRequestNumber,
            String owner,
            String repository,
            String base,
            String head
    );
}
