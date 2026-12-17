package com.vorix.gitservice.dto.github.webhook;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record PushWebhookPayload(
        String ref,
        String before,
        String after,
        Repository repository,
        Installation installation
) {

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Installation(
            Long id
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Repository(
            Long id,
            String name,
            @JsonProperty("full_name")
            String fullName,
            Owner owner,
            @JsonProperty("default_branch")
            String defaultBranch
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Owner(
            String login
    ) {
    }
}
