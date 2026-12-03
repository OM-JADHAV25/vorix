package com.vorix.gitservice.security;

import org.junit.jupiter.api.Test;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.*;

class GitHubWebhookSignatureValidatorTest {

    private static final String SECRET = "test-webhook-secret";

    private final GitHubWebhookSignatureValidator validator = new GitHubWebhookSignatureValidator(SECRET);

    @Test
    void shouldAcceptValidSha256Signature() throws Exception {
        String payload = "{\"zen\":\"Keep it logically awesome.\"}";
        String signature = sign(payload, SECRET);

        assertTrue(validator.isValid(payload, signature));
    }

    @Test
    void shouldRejectTamperedPayloadOrInvalidSignature() throws Exception {
        String payload = "{\"action\":\"opened\"}";
        String signature = sign("{\"action\":\"closed\"}", SECRET);

        assertFalse(validator.isValid(payload, signature));
        assertFalse(validator.isValid(payload, "sha256=deadbeef"));
    }

    @Test
    void shouldRejectNullPayloadNullSignatureOrMissingPrefix() {
        assertFalse(validator.isValid(null, "sha256=abc"));
        assertFalse(validator.isValid("{}", null));
        assertFalse(validator.isValid("{}", "abc123"));
    }

    @Test
    void shouldFailConstructionWhenSecretIsBlank() {
        assertThrows(IllegalStateException.class, () -> new GitHubWebhookSignatureValidator(" "));
        assertThrows(IllegalStateException.class, () -> new GitHubWebhookSignatureValidator(null));
    }

    static String sign(String payload, String secret) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] hash = mac.doFinal(payload.getBytes(StandardCharsets.UTF_8));
        return "sha256=" + HexFormat.of().formatHex(hash);
    }
}
