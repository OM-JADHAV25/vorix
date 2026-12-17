package com.vorix.gitservice.service.github.impl;

import com.vorix.gitservice.client.GitHubClient;
import com.vorix.gitservice.dto.github.auth.InstallationAccessTokenResponse;
import com.vorix.gitservice.service.github.GitHubJwtService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class InstallationTokenServiceImplTest {

    @Mock
    private GitHubJwtService gitHubJwtService;

    @Mock
    private GitHubClient gitHubClient;

    private InstallationTokenServiceImpl service;

    @BeforeEach
    void setUp() {
        service = new InstallationTokenServiceImpl(gitHubJwtService, gitHubClient);
    }

    @Test
    void shouldThrowIllegalStateExceptionWhenGitHubReturnsNullTokenResponse() {
        when(gitHubJwtService.generateJwt()).thenReturn("app-jwt");
        when(gitHubClient.postWithJwt(
                "/app/installations/42/access_tokens",
                "app-jwt",
                InstallationAccessTokenResponse.class
        )).thenReturn(null);

        assertThrows(IllegalStateException.class, () -> service.getAccessToken(42L));
    }

    @Test
    void shouldCacheAndReturnValidInstallationAccessToken() {
        when(gitHubJwtService.generateJwt()).thenReturn("app-jwt");
        when(gitHubClient.postWithJwt(
                "/app/installations/99/access_tokens",
                "app-jwt",
                InstallationAccessTokenResponse.class
        )).thenReturn(new InstallationAccessTokenResponse("ghs_valid_token", Instant.now().plusSeconds(3600)));

        String first = service.getAccessToken(99L);
        String second = service.getAccessToken(99L);

        assertEquals("ghs_valid_token", first);
        assertEquals("ghs_valid_token", second);
    }
}
