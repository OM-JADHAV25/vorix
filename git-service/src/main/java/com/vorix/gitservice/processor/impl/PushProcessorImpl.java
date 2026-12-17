package com.vorix.gitservice.processor.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.domain.model.ConnectedRepository;
import com.vorix.gitservice.domain.model.analysis.AnalysisContext;
import com.vorix.gitservice.dto.github.webhook.PushWebhookPayload;
import com.vorix.gitservice.domain.repository.ProjectLifecycleStateJdbcRepository;
import com.vorix.gitservice.processor.PushProcessor;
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
public class PushProcessorImpl implements PushProcessor {

    private final ObjectMapper objectMapper;
    private final ConnectedRepositoryService connectedRepositoryService;
    private final AnalysisContextBuilder analysisContextBuilder;
    private final AnalysisRequestService analysisRequestService;
    private final ProjectLifecycleStateJdbcRepository lifecycleStateRepository;

    @Override
    public void process(String webhookPayload) {
        try {
            PushWebhookPayload payload = objectMapper.readValue(webhookPayload, PushWebhookPayload.class);
            if (payload.installation() == null || payload.repository() == null) {
                log.info("Skipping Push webhook without installation or repository metadata.");
                return;
            }

            Optional<ConnectedRepository> repoOpt = connectedRepositoryService
                    .findConnectedRepository(payload.installation().id(), payload.repository().id());
            if (repoOpt.isEmpty()) {
                log.info("Skipping Push webhook for unknown repository {}", payload.repository().fullName());
                return;
            }

            ConnectedRepository connectedRepository = repoOpt.get();
            if (!Boolean.TRUE.equals(connectedRepository.getIsActive())
                    || connectedRepository.getProjectId() == null
                    || connectedRepository.getInstallation() == null
                    || !Boolean.TRUE.equals(connectedRepository.getInstallation().getActive())) {
                log.info("Skipping Push webhook for unlinked, inactive, or suspended repository {} (repositoryId={}, projectId={})",
                        connectedRepository.getFullName(), connectedRepository.getId(), connectedRepository.getProjectId());
                return;
            }
            if (lifecycleStateRepository != null) {
                var stateOpt = lifecycleStateRepository.findByProjectId(connectedRepository.getProjectId());
                if (stateOpt.isPresent() && !"ACTIVE".equals(stateOpt.get().status())) {
                    log.info("Skipping Push webhook because project {} is in status {}",
                            connectedRepository.getProjectId(), stateOpt.get().status());
                    return;
                }
            }

            String ref = payload.ref() != null ? payload.ref() : payload.repository().defaultBranch();
            AnalysisContext analysisContext = analysisContextBuilder.build(
                    connectedRepository.getProjectId(),
                    connectedRepository.getId(),
                    connectedRepository.getLinkVersion(),
                    payload.installation().id(),
                    AnalysisEventFactory.EVENT_PUSH_ANALYSIS_REQUESTED,
                    ref,
                    null,
                    payload.repository().owner().login(),
                    payload.repository().name(),
                    payload.before(),
                    payload.after()
            );

            analysisRequestService.requestAnalysis(analysisContext);
            log.info("Enqueued PUSH_ANALYSIS_REQUESTED for repository '{}' (projectId={}, linkVersion={})",
                    payload.repository().fullName(), connectedRepository.getProjectId(), connectedRepository.getLinkVersion());
        } catch (Exception ex) {
            log.error("Failed to process GitHub Push webhook.", ex);
            throw new RuntimeException(ex);
        }
    }
}
