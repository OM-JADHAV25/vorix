package com.vorix.authservice.security.revocation;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "vorix.security.revocation")
public record RevocationProperties(
        String rootPublicKeysJson,
        String signedManifestJws,
        String signedManifestPath,
        String staticRevokedKids,
        boolean kafkaEnabled,
        String topic,
        boolean requireBootstrap
) {
}
