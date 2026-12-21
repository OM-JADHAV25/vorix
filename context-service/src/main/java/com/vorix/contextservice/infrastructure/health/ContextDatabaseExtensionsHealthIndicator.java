package com.vorix.contextservice.infrastructure.health;

import com.vorix.contextservice.application.model.DatabaseExtensionsStatus;
import com.vorix.contextservice.application.service.ContextFoundationReadinessService;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("contextDatabaseExtensions")
@RequiredArgsConstructor
public class ContextDatabaseExtensionsHealthIndicator implements HealthIndicator {

    private final ContextFoundationReadinessService readinessService;

    @Override
    public Health health() {
        try {
            DatabaseExtensionsStatus status = readinessService.inspectDatabaseReadiness();
            Health.Builder builder = status.isReady() ? Health.up() : Health.down();
            return builder
                    .withDetail("serverVersionNum", status.serverVersionNum())
                    .withDetail("postgres16OrHigher", status.isPostgres16OrHigher())
                    .withDetail("vectorVersion", status.vectorVersion() != null ? status.vectorVersion() : "MISSING")
                    .withDetail("vector080OrHigher", status.isVector080OrHigher())
                    .withDetail("pgTrgmInstalled", status.pgTrgmInstalled())
                    .withDetail("pgCryptoInstalled", status.pgCryptoInstalled())
                    .build();
        } catch (Exception ex) {
            return Health.down(ex).build();
        }
    }
}
