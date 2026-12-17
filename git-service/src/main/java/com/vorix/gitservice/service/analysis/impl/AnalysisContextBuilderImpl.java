package com.vorix.gitservice.service.analysis.impl;

import com.vorix.gitservice.domain.model.analysis.AnalysisContext;
import com.vorix.gitservice.domain.model.commit.CommitComparison;
import com.vorix.gitservice.domain.model.github.RepositoryMetadata;
import com.vorix.gitservice.domain.validation.SafeProjectIdValidator;
import com.vorix.gitservice.service.WebhookExecutionContext;
import com.vorix.gitservice.service.analysis.AnalysisContextBuilder;
import com.vorix.gitservice.service.commit.CommitService;
import com.vorix.gitservice.service.repository.RepositoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class AnalysisContextBuilderImpl implements AnalysisContextBuilder {

    private final RepositoryService repositoryService;
    private final CommitService commitService;

    @Override
    public AnalysisContext build(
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
    ) {
        SafeProjectIdValidator.requireValid(projectId);
        log.info("Building lightweight claim-check analysis context for repository {}/{} (projectId={}, repositoryId={}, linkVersion={})",
                owner, repository, projectId, repositoryId, linkVersion);

        WebhookExecutionContext.checkOwnership();
        RepositoryMetadata repositoryMetadata = repositoryService.getRepository(installationId, owner, repository);

        WebhookExecutionContext.checkOwnership();
        CommitComparison comparison = commitService.compareCommits(installationId, owner, repository, base, head);

        // Claim-check architecture (Q-E1): never embed raw file bodies in Kafka payloads,
        // and never attempt to fetch REMOVED files at headSha during webhook processing.
        return new AnalysisContext(
                projectId,
                repositoryId,
                linkVersion,
                installationId,
                triggerType,
                ref,
                pullRequestNumber,
                repositoryMetadata,
                comparison
        );
    }
}
