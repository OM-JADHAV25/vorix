package com.vorix.gitservice.controller;

import com.vorix.gitservice.domain.enums.WebhookClaimResult;
import com.vorix.gitservice.processor.WebhookDispatcher;
import com.vorix.gitservice.security.GitHubWebhookSignatureValidator;
import com.vorix.gitservice.service.WebhookEventService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class GithubWebhookControllerTest {

    private static final String SECRET = "test-webhook-secret";
    private static final String ENDPOINT = "/api/v1/webhooks/github";

    @Mock
    private WebhookEventService webhookEventService;

    @Mock
    private WebhookDispatcher webhookDispatcher;

    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        GitHubWebhookSignatureValidator signatureValidator = new GitHubWebhookSignatureValidator(SECRET);
        GithubWebhookController controller = new GithubWebhookController(
                webhookEventService, webhookDispatcher, signatureValidator
        );
        mockMvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    @Test
    void shouldRejectInvalidSignatureWithUnauthorized() throws Exception {
        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Event", "push")
                        .header("X-GitHub-Delivery", "deliv-401")
                        .header("X-Hub-Signature-256", "sha256=invalid")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ref\":\"refs/heads/main\"}"))
                .andExpect(status().isUnauthorized());

        verifyNoInteractions(webhookEventService, webhookDispatcher);
    }

    @Test
    void shouldRejectMissingEventOrDeliveryHeadersWithBadRequest() throws Exception {
        String payload = "{\"zen\":\"keep it simple\"}";
        String signature = sign(payload);

        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Delivery", "deliv-400")
                        .header("X-Hub-Signature-256", signature)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isBadRequest());

        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Event", "push")
                        .header("X-GitHub-Delivery", "   ")
                        .header("X-Hub-Signature-256", signature)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(webhookEventService, webhookDispatcher);
    }

    @Test
    void shouldAcquireDispatchAndMarkProcessedForFirstTimeDelivery() throws Exception {
        String payload = "{\"ref\":\"refs/heads/main\"}";
        String signature = sign(payload);
        when(webhookEventService.acquireForProcessing("deliv-ok", "push", payload))
                .thenReturn(WebhookClaimResult.ACQUIRED);

        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Event", " push ")
                        .header("X-GitHub-Delivery", " deliv-ok ")
                        .header("X-Hub-Signature-256", signature)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isOk());

        InOrder inOrder = inOrder(webhookEventService, webhookDispatcher);
        inOrder.verify(webhookEventService).acquireForProcessing("deliv-ok", "push", payload);
        inOrder.verify(webhookDispatcher).dispatch("push", payload);
        inOrder.verify(webhookEventService).markProcessed("deliv-ok");
        verify(webhookEventService, never()).markFailed(anyString(), anyString());
    }

    @Test
    void shouldSuppressDuplicateWithoutDispatchingWhenAlreadyProcessedOrInProgress() throws Exception {
        String payload = "{\"action\":\"opened\"}";
        String signature = sign(payload);

        when(webhookEventService.acquireForProcessing("deliv-dup-done", "pull_request", payload))
                .thenReturn(WebhookClaimResult.ALREADY_PROCESSED);
        when(webhookEventService.acquireForProcessing("deliv-dup-inflight", "pull_request", payload))
                .thenReturn(WebhookClaimResult.IN_PROGRESS);

        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Event", "pull_request")
                        .header("X-GitHub-Delivery", "deliv-dup-done")
                        .header("X-Hub-Signature-256", signature)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isOk());

        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Event", "pull_request")
                        .header("X-GitHub-Delivery", "deliv-dup-inflight")
                        .header("X-Hub-Signature-256", signature)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isOk());

        verifyNoInteractions(webhookDispatcher);
        verify(webhookEventService, never()).markProcessed(anyString());
        verify(webhookEventService, never()).markFailed(anyString(), anyString());
    }

    @Test
    void shouldMarkFailedAndReturnServerErrorWhenDispatchThrows() throws Exception {
        String payload = "{\"ref\":\"refs/heads/main\"}";
        String signature = sign(payload);
        when(webhookEventService.acquireForProcessing("deliv-fail", "push", payload))
                .thenReturn(WebhookClaimResult.ACQUIRED);
        doThrow(new RuntimeException("Kafka unavailable"))
                .when(webhookDispatcher).dispatch("push", payload);

        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Event", "push")
                        .header("X-GitHub-Delivery", "deliv-fail")
                        .header("X-Hub-Signature-256", signature)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isInternalServerError());

        verify(webhookEventService).markFailed(eq("deliv-fail"), eq("RuntimeException: Kafka unavailable"));
        verify(webhookEventService, never()).markProcessed(anyString());
    }

    @Test
    void shouldNotMarkFailedWhenDispatchSucceededButMarkProcessedThrows() throws Exception {
        String payload = "{\"ref\":\"refs/heads/main\"}";
        String signature = sign(payload);
        when(webhookEventService.acquireForProcessing("deliv-db-err", "push", payload))
                .thenReturn(WebhookClaimResult.ACQUIRED);
        doThrow(new RuntimeException("DB connection lost"))
                .when(webhookEventService).markProcessed("deliv-db-err");

        mockMvc.perform(post(ENDPOINT)
                        .header("X-GitHub-Event", "push")
                        .header("X-GitHub-Delivery", "deliv-db-err")
                        .header("X-Hub-Signature-256", signature)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isInternalServerError());

        verify(webhookDispatcher).dispatch("push", payload);
        verify(webhookEventService, never()).markFailed(anyString(), anyString());
    }

    private static String sign(String payload) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] hash = mac.doFinal(payload.getBytes(StandardCharsets.UTF_8));
        return "sha256=" + HexFormat.of().formatHex(hash);
    }
}
