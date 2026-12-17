package com.vorix.gitservice.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Getter
@Setter
@ConfigurationProperties(prefix = "vorix.kafka.topics")
public class KafkaTopicProperties {

    private String analysisRequest = "vorix.git.repository.events";
    private String repositoryEvents = "vorix.git.repository.events";
    private String projectLifecycle = "vorix.project.lifecycle";
    private String keyRevocations = "vorix.security.key-revocations";

    public String getEffectiveRepositoryEventsTopic() {
        if (repositoryEvents != null && !repositoryEvents.isBlank()) {
            return repositoryEvents;
        }
        return analysisRequest != null && !analysisRequest.isBlank()
                ? analysisRequest
                : "vorix.git.repository.events";
    }
}
