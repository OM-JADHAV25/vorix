package com.vorix.authservice.service.impl;

import com.vorix.authservice.config.AppProperties;
import com.vorix.authservice.dto.request.ForgotPasswordRequest;
import com.vorix.authservice.entity.User;
import com.vorix.authservice.event.PasswordResetEmailEvent;
import com.vorix.authservice.repository.EmailVerificationTokenRepository;
import com.vorix.authservice.repository.PasswordResetTokenRepository;
import com.vorix.authservice.repository.RefreshTokenRepository;
import com.vorix.authservice.repository.RoleRepository;
import com.vorix.authservice.repository.UserRepository;
import com.vorix.authservice.security.jwt.JwtProperties;
import com.vorix.authservice.security.jwt.JwtService;
import com.vorix.authservice.security.token.TokenHashService;
import com.vorix.authservice.service.AuditService;
import com.vorix.authservice.service.GitHubAuthService;
import com.vorix.authservice.service.GoogleAuthService;
import com.vorix.authservice.service.PasswordResetTokenService;
import com.vorix.authservice.service.TokenSecurityService;
import com.vorix.authservice.service.VerificationTokenService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.security.crypto.password.PasswordEncoder;

import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AuthServiceImplForgotPasswordTest {

    @Mock private UserRepository userRepository;
    @Mock private RoleRepository roleRepository;
    @Mock private PasswordEncoder passwordEncoder;
    @Mock private RefreshTokenRepository refreshTokenRepository;
    @Mock private JwtService jwtService;
    @Mock private TokenHashService tokenHashService;
    @Mock private JwtProperties jwtProperties;
    @Mock private TokenSecurityService tokenSecurityService;
    @Mock private VerificationTokenService verificationTokenService;
    @Mock private EmailVerificationTokenRepository emailVerificationTokenRepository;
    @Mock private AppProperties appProperties;
    @Mock private PasswordResetTokenService passwordResetTokenService;
    @Mock private PasswordResetTokenRepository passwordResetTokenRepository;
    @Mock private ApplicationEventPublisher applicationEventPublisher;
    @Mock private AuditService auditService;
    @Mock private GitHubAuthService gitHubAuthService;
    @Mock private GoogleAuthService googleAuthService;

    private AuthServiceImpl authService;

    @BeforeEach
    void setUp() {
        authService = new AuthServiceImpl(
                userRepository,
                roleRepository,
                passwordEncoder,
                refreshTokenRepository,
                jwtService,
                tokenHashService,
                jwtProperties,
                tokenSecurityService,
                verificationTokenService,
                emailVerificationTokenRepository,
                appProperties,
                passwordResetTokenService,
                passwordResetTokenRepository,
                applicationEventPublisher,
                auditService,
                gitHubAuthService,
                googleAuthService
        );
    }

    @Test
    void shouldSilentlySkipWhenUserDoesNotExist() {
        when(userRepository.findByEmail("missing@vorix.dev")).thenReturn(Optional.empty());

        assertDoesNotThrow(() -> authService.forgotPassword(new ForgotPasswordRequest("missing@vorix.dev")));
        verify(applicationEventPublisher, never()).publishEvent(any(PasswordResetEmailEvent.class));
    }

    @Test
    void shouldPublishResetEventForActiveNonDeletedUser() {
        User activeUser = User.builder()
                .id(UUID.randomUUID())
                .email("active@vorix.dev")
                .username("active")
                .active(true)
                .deleted(false)
                .build();
        when(userRepository.findByEmail("active@vorix.dev")).thenReturn(Optional.of(activeUser));
        when(passwordResetTokenService.createPasswordResetToken(activeUser)).thenReturn("raw-reset-token");
        when(appProperties.frontendUrl()).thenReturn("https://app.vorix.dev");

        authService.forgotPassword(new ForgotPasswordRequest("active@vorix.dev"));

        verify(applicationEventPublisher).publishEvent(
                new PasswordResetEmailEvent("active@vorix.dev", "https://app.vorix.dev/reset-password?token=raw-reset-token")
        );
    }
}
