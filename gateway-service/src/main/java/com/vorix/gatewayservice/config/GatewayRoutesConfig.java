package com.vorix.gatewayservice.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class GatewayRoutesConfig {

    @Bean
    public RouteLocator customRouteLocator(
            RouteLocatorBuilder builder,
            @Value("${vorix.gateway.routes.auth-uri:http://localhost:8081}") String authUri,
            @Value("${vorix.gateway.routes.project-uri:http://localhost:8082}") String projectUri,
            @Value("${vorix.gateway.routes.git-uri:http://localhost:8083}") String gitUri
    ) {
        return builder.routes()
                .route("auth-service", r -> r
                        .path("/api/v1/auth/**", "/.well-known/**")
                        .uri(authUri))
                .route("project-service", r -> r
                        .path("/api/v1/projects/**")
                        .uri(projectUri))
                .route("git-service", r -> r
                        .path("/api/v1/git/**", "/api/v1/webhooks/github")
                        .uri(gitUri))
                .build();
    }
}
