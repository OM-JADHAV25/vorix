package com.vorix.gitservice.config;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class WebhookRecoveryPropertiesTest {

    @Test
    void shouldPassValidationWithDefaultProperties() {
        WebhookRecoveryProperties properties = new WebhookRecoveryProperties();
        assertDoesNotThrow(properties::validate);
        assertNotNull(properties.getEffectiveInstanceId());
        assertFalse(properties.getEffectiveInstanceId().isBlank());
    }

    @Test
    void shouldFailValidationWhenOutboxLeaseDoesNotExceedKafkaTimeoutPlusSafetyMargin() {
        WebhookRecoveryProperties properties = new WebhookRecoveryProperties();
        properties.getOutbox().setKafkaSendTimeout(Duration.ofSeconds(20));
        properties.getOutbox().setLeaseSafetyMargin(Duration.ofSeconds(15));
        properties.getOutbox().setLeaseDuration(Duration.ofSeconds(35));

        IllegalStateException ex = assertThrows(IllegalStateException.class, properties::validate);
        assertTrue(ex.getMessage().contains("lease-duration"));
    }

    @Test
    void shouldFailValidationWhenHeartbeatIntervalIsNotLessThanLeaseDuration() {
        WebhookRecoveryProperties properties = new WebhookRecoveryProperties();
        properties.getRecovery().setLeaseDuration(Duration.ofSeconds(30));
        properties.getRecovery().setHeartbeatInterval(Duration.ofSeconds(30));

        assertThrows(IllegalStateException.class, properties::validate);
    }
}
