package com.vorix.gitservice.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "github.app")
public class GitHubAppProperties {

    private Long appId;
    private String clientId;
    private String clientSecret;
    private String privateKeyPath;
    private String privateKeyPem;
    private String webhookSecret;
    private String installBaseUrl = "https://github.com/apps/vorix-ai/installations/new";
    private String oauthAuthorizeUrl = "https://github.com/login/oauth/authorize";
    private String oauthTokenUrl = "https://github.com/login/oauth/access_token";
    private Duration orgVerificationTtl = Duration.ofHours(24);
    private Duration userVerificationTtl = Duration.ofDays(7);
}
