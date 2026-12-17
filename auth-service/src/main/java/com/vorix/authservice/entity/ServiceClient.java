package com.vorix.authservice.entity;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;

@Entity
@Table(name = "service_clients")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ServiceClient {

    @Id
    @Column(name = "client_id", length = 64)
    private String clientId;

    @Column(name = "secret_hash_current", nullable = false, length = 255)
    private String secretHashCurrent;

    @Column(name = "secret_hash_previous", length = 255)
    private String secretHashPrevious;

    @Column(name = "allowed_audiences", nullable = false, columnDefinition = "TEXT")
    private String allowedAudiences;

    @Column(name = "allowed_scopes", nullable = false, columnDefinition = "TEXT")
    private String allowedScopes;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "exchange_rules", nullable = false, columnDefinition = "jsonb")
    @Builder.Default
    private String exchangeRules = "[]";

    @Column(name = "active", nullable = false)
    @Builder.Default
    private boolean active = true;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}
