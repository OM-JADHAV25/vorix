package com.vorix.contextservice.infrastructure.health;

import com.vorix.contextservice.config.ContextInstanceIdentity;
import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.security.jwt.RevocationBroadcastConsumer;
import com.vorix.contextservice.security.jwt.RevocationStateService;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

import java.net.URI;

/**
 * Readiness health gate for emergency revocation bootstrap freshness, persistent jwt_revocation_state,
 * revocation persistence degradation, revocation Kafka broadcast consumer, and instance identity validity.
 *
 * Bound to Actuator readiness group ONLY (never liveness) so an unbootstrapped or persistence-degraded
 * pod stays alive while refusing traffic until revocation state is reliably established.
 */
@Component("revocationSecurity")
@RequiredArgsConstructor
public class RevocationSecurityHealthIndicator implements HealthIndicator {

    private final ContextSecurityProperties securityProperties;
    private final ContextInstanceIdentity instanceIdentity;
    private final RevocationStateService revocationStateService;
    private final RevocationBroadcastConsumer broadcastConsumer;
    private final ObjectProvider<KafkaListenerEndpointRegistry> kafkaRegistryProvider;

    @Override
    public Health health() {
        boolean configValid = isConfigurationValid();
        boolean persistenceHealthy = revocationStateService.isPersistentStateHealthy();
        boolean noUnpersistedFailure = !revocationStateService.hasUnpersistedRevocationFailure();
        boolean verificationAllowed = revocationStateService.isVerificationAllowed();
        boolean kafkaEnabled = securityProperties.getRevocation().isKafkaEnabled();
        boolean consumerHealthy = !kafkaEnabled || isKafkaConsumerHealthy();

        boolean ready = configValid && persistenceHealthy && noUnpersistedFailure
                && verificationAllowed && consumerHealthy;

        String consumerState;
        if (!kafkaEnabled) {
            consumerState = "DISABLED";
        } else if (broadcastConsumer.isPausedForPersistenceRecovery()) {
            consumerState = "PAUSED_AWAITING_DB_RECOVERY";
        } else if (consumerHealthy) {
            consumerState = "RUNNING";
        } else {
            consumerState = "STOPPED";
        }

        Health.Builder builder = ready ? Health.up() : Health.down();
        return builder
                .withDetail("configurationValid", configValid)
                .withDetail("persistentStateHealthy", persistenceHealthy)
                .withDetail("revocationPersistenceState", noUnpersistedFailure ? "OK" : "DEGRADED_UNPERSISTED_REVOCATION")
                .withDetail("revocationBootstrap", verificationAllowed ? "READY" : "NOT_READY")
                .withDetail("freshnessEstablished", revocationStateService.isFreshnessEstablished())
                .withDetail("kafkaCatchUpComplete", revocationStateService.isKafkaCatchUpComplete())
                .withDetail("highestRevocationSeq", revocationStateService.getHighestAcceptedSeq())
                .withDetail("revokedKidsCount", revocationStateService.getRevokedKids().size())
                .withDetail("revocationConsumerState", consumerState)
                .withDetail("acceptedBroadcastEvents", broadcastConsumer.getAcceptedEvents())
                .withDetail("rejectedBroadcastEvents", broadcastConsumer.getRejectedEvents())
                .withDetail("persistenceRetryExhaustions", broadcastConsumer.getPersistenceRetryExhaustions())
                .build();
    }

    private boolean isConfigurationValid() {
        try {
            if (instanceIdentity == null || !ContextInstanceIdentity.isValidInstanceId(instanceIdentity.instanceId())) {
                return false;
            }
            ContextSecurityProperties.JwtProperties jwt = securityProperties.getJwt();
            if (jwt.getIssuer() == null || jwt.getIssuer().isBlank()) {
                return false;
            }
            URI.create(jwt.getJwksUri().trim());
            if (jwt.getClockSkew() == null || jwt.getClockSkew().isNegative() || jwt.getClockSkew().toSeconds() > 30L) {
                return false;
            }
            if (securityProperties.getRevocation().isRequireBootstrap() && !revocationStateService.hasRootPublicKeys()) {
                return false;
            }
            return true;
        } catch (Exception ex) {
            return false;
        }
    }

    private boolean isKafkaConsumerHealthy() {
        if (broadcastConsumer.isPausedForPersistenceRecovery()) {
            return false;
        }
        KafkaListenerEndpointRegistry registry = kafkaRegistryProvider.getIfAvailable();
        if (registry == null) {
            return false;
        }
        MessageListenerContainer container = registry.getListenerContainer(RevocationBroadcastConsumer.LISTENER_ID);
        return container != null && container.isRunning() && !container.isContainerPaused();
    }
}
