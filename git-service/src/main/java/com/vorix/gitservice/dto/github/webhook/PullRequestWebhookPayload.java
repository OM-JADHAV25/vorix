package com.vorix.gitservice.dto.github.webhook;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = true)
public record PullRequestWebhookPayload(
        String action,
        Long number,
        @JsonProperty("pull_request")
        PullRequest pullRequest,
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
            Owner owner
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Owner(
            String login
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record PullRequest(
            Long id,
            String title,
            String state,
            Head head,
            Base base
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Head(
            String ref,
            String sha
    ) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Base(
            String ref,
            String sha
    ) {
    }
}
