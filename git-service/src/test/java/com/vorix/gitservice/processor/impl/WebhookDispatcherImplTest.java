package com.vorix.gitservice.processor.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vorix.gitservice.processor.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

@ExtendWith(MockitoExtension.class)
class WebhookDispatcherImplTest {

    @Mock private InstallationProcessor installationProcessor;
    @Mock private InstallationRepositoriesProcessor installationRepositoriesProcessor;
    @Mock private PullRequestProcessor pullRequestProcessor;
    @Mock private PushProcessor pushProcessor;
    @Mock private CheckRunProcessor checkRunProcessor;
    @Mock private CheckSuiteProcessor checkSuiteProcessor;
    @Mock private PullRequestReviewProcessor pullRequestReviewProcessor;
    @Mock private PullRequestReviewCommentProcessor pullRequestReviewCommentProcessor;
    @Mock private IssuesProcessor issuesProcessor;
    @Mock private IssueCommentProcessor issueCommentProcessor;

    private WebhookDispatcherImpl dispatcher;

    @BeforeEach
    void setUp() {
        dispatcher = new WebhookDispatcherImpl(
                new ObjectMapper(),
                installationProcessor,
                installationRepositoriesProcessor,
                pullRequestProcessor,
                pushProcessor,
                checkRunProcessor,
                checkSuiteProcessor,
                pullRequestReviewProcessor,
                pullRequestReviewCommentProcessor,
                issuesProcessor,
                issueCommentProcessor
        );
    }

    @Test
    void shouldRouteAllSupportedEventsToCorrespondingProcessors() {
        String actionPayload = "{\"action\":\"created\"}";

        dispatcher.dispatch("installation", actionPayload);
        verify(installationProcessor).process(actionPayload, "created");

        dispatcher.dispatch("installation_repositories", actionPayload);
        verify(installationRepositoriesProcessor).process(actionPayload);

        dispatcher.dispatch("push", "{\"ref\":\"refs/heads/main\"}");
        verify(pushProcessor).process("{\"ref\":\"refs/heads/main\"}");

        dispatcher.dispatch("pull_request", "{\"action\":\"opened\"}");
        verify(pullRequestProcessor).process("{\"action\":\"opened\"}", "opened");

        dispatcher.dispatch("check_run", actionPayload);
        verify(checkRunProcessor).process(actionPayload, "created");

        dispatcher.dispatch("check_suite", "{\"action\":\"requested\"}");
        verify(checkSuiteProcessor).process("{\"action\":\"requested\"}", "requested");

        dispatcher.dispatch("pull_request_review", "{\"action\":\"submitted\"}");
        verify(pullRequestReviewProcessor).process("{\"action\":\"submitted\"}", "submitted");

        dispatcher.dispatch("pull_request_review_comment", actionPayload);
        verify(pullRequestReviewCommentProcessor).process(actionPayload, "created");

        dispatcher.dispatch("issues", "{\"action\":\"opened\"}");
        verify(issuesProcessor).process("{\"action\":\"opened\"}", "opened");

        dispatcher.dispatch("issue_comment", actionPayload);
        verify(issueCommentProcessor).process(actionPayload, "created");
    }

    @Test
    void shouldIgnoreUnsupportedEventTypeWithoutCallingProcessors() {
        dispatcher.dispatch("ping", "{\"zen\":\"Anything added dilutes everything else.\"}");

        verifyNoInteractions(
                installationProcessor,
                installationRepositoriesProcessor,
                pullRequestProcessor,
                pushProcessor,
                checkRunProcessor,
                checkSuiteProcessor,
                pullRequestReviewProcessor,
                pullRequestReviewCommentProcessor,
                issuesProcessor,
                issueCommentProcessor
        );
    }
}
