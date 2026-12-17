package com.vorix.gitservice.processor.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.domain.enums.PullRequestAction;
import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.analysis.AnalysisContext;
import com.vorix.gitservice.dto.github.webhook.PullRequestWebhookPayload;
import com.vorix.gitservice.domain.repository.ProjectLifecycleStateJdbcRepository;
import com.vorix.gitservice.processor.PullRequestProcessor;
import com.vorix.gitservice.service.ConnectedRepositoryService;
import com.vorix.gitservice.service.analysis.AnalysisContextBuilder;
import com.vorix.gitservice.service.analysis.AnalysisRequestService;
import com.vorix.gitservice.service.event.AnalysisEventFactory;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Slf4j
@Component
@RequiredArgsConstructor
public class PullRequestProcessorImpl implements PullRequestProcessor {

    private final ObjectMapper objectMapper;
    private final ConnectedRepositoryService connectedRepositoryService;
    private final AnalysisContextBuilder analysisContextBuilder;
    private final AnalysisRequestService analysisRequestService;
    private final ProjectLifecycleStateJdbcRepository lifecycleStateRepository;

    @Override
    public void process(String webhookPayload, String action) {
        try {
            PullRequestWebhookPayload payload = objectMapper.readValue(webhookPayload, PullRequestWebhookPayload.class);
            if (action == null || payload.installation() == null || payload.repository() == null || payload.pullRequest() == null) {
                log.info("Skipping Pull Request webhook missing required fields.");
                return;
            }

            PullRequestAction pullRequestAction;
            try {
                pullRequestAction = PullRequestAction.valueOf(action.toUpperCase());
            } catch (IllegalArgumentException ex) {
                log.info("Ignoring unsupported Pull Request action '{}'", action);
                return;
            }

            switch (pullRequestAction) {
                case OPENED, SYNCHRONIZE, REOPENED -> log.info("Pull Request #{} in {} requires analysis.",
                        payload.number(), payload.repository().fullName());
                default -> {
                    log.info("Ignoring Pull Request action '{}'", action);
                    return;
                }
            }

            Optional<ConnectedRepository> repoOpt = connectedRepositoryService
                    .findConnectedRepository(payload.installation().id(), payload.repository().id());
            if (repoOpt.isEmpty()) {
                log.info("Skipping Pull Request webhook for unknown repository {}", payload.repository().fullName());
                return;
            }

            ConnectedRepository connectedRepository = repoOpt.get();
            if (!Boolean.TRUE.equals(connectedRepository.getIsActive())
                    || connectedRepository.getProjectId() == null
                    || connectedRepository.getInstallation() == null
                    || !Boolean.TRUE.equals(connectedRepository.getInstallation().getActive())) {
                log.info("Skipping Pull Request webhook for unlinked, inactive, or suspended repository {} (repositoryId={}, projectId={})",
                        connectedRepository.getFullName(), connectedRepository.getId(), connectedRepository.getProjectId());
                return;
            }
            if (lifecycleStateRepository != null) {
                var stateOpt = lifecycleStateRepository.findByProjectId(connectedRepository.getProjectId());
                if (stateOpt.isPresent() && !"ACTIVE".equals(stateOpt.get().status())) {
                    log.info("Skipping Pull Request webhook because project {} is in status {}",
                            connectedRepository.getProjectId(), stateOpt.get().status());
                    return;
                }
            }

            AnalysisContext analysisContext = analysisContextBuilder.build(
                    connectedRepository.getProjectId(),
                    connectedRepository.getId(),
                    connectedRepository.getLinkVersion(),
                    payload.installation().id(),
                    AnalysisEventFactory.EVENT_PR_ANALYSIS_REQUESTED,
                    payload.pullRequest().head().ref(),
                    payload.number(),
                    payload.repository().owner().login(),
                    payload.repository().name(),
                    payload.pullRequest().base().sha(),
                    payload.pullRequest().head().sha()
            );

            analysisRequestService.requestAnalysis(analysisContext);
            log.info("Enqueued PR_ANALYSIS_REQUESTED for Pull Request #{} in repository {} (projectId={}, linkVersion={})",
                    payload.number(), payload.repository().fullName(), connectedRepository.getProjectId(), connectedRepository.getLinkVersion());
        } catch (Exception ex) {
            log.error("Failed to process Pull Request webhook.", ex);
            throw new RuntimeException(ex);
        }
    }
}
