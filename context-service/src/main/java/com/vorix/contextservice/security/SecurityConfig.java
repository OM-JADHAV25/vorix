package com.vorix.contextservice.security;

import com.vorix.contextservice.exception.ProblemDetailsWriter;
import com.vorix.contextservice.security.correlation.CorrelationIdFilter;
import com.vorix.contextservice.security.jwt.VorixJwtAuthenticationFilter;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.AuthenticationServiceException;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.annotation.web.configurers.RequestCacheConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;

/**
 * Stateless Zero-Trust Spring Security perimeter for Context Service (C2).
 *
 * CSRF protection is explicitly disabled because this service is strictly stateless,
 * creates no HTTP sessions or authentication cookies, disables form/basic login,
 * and authenticates exclusively via cryptographic Authorization: Bearer RS256 JWTs.
 */
@Configuration
@RequiredArgsConstructor
public class SecurityConfig {

    private final CorrelationIdFilter correlationIdFilter;
    private final VorixJwtAuthenticationFilter jwtAuthenticationFilter;
    private final ProblemDetailsWriter problemDetailsWriter;

    /**
     * Fail-closed AuthenticationManager preventing Spring Boot's default generated-password
     * UserDetailsService from activating.
     */
    @Bean
    public AuthenticationManager noopFailClosedAuthenticationManager() {
        return authentication -> {
            throw new AuthenticationServiceException(
                    "Direct username/password authentication is disabled; RS256 Bearer JWT required."
            );
        };
    }

    @Bean
    public SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
        http
                .csrf(AbstractHttpConfigurer::disable)
                .httpBasic(AbstractHttpConfigurer::disable)
                .formLogin(AbstractHttpConfigurer::disable)
                .logout(AbstractHttpConfigurer::disable)
                .requestCache(RequestCacheConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .exceptionHandling(ex -> ex
                        .authenticationEntryPoint((req, res, authEx) ->
                                problemDetailsWriter.writeProblem(
                                        res, req, HttpStatus.UNAUTHORIZED, "INVALID_TOKEN",
                                        "Unauthorized", "Valid Bearer authentication token is required.", null
                                ))
                        .accessDeniedHandler((req, res, deniedEx) ->
                                problemDetailsWriter.writeProblem(
                                        res, req, HttpStatus.FORBIDDEN, "INVALID_CALLER",
                                        "Forbidden", "Access to the requested resource is denied.", null
                                ))
                )
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/actuator/health", "/actuator/health/**", "/actuator/info").permitAll()
                        .requestMatchers("/api/v1/context/**").authenticated()
                        .requestMatchers("/internal/v1/context/**").authenticated()
                        .anyRequest().denyAll()
                )
                .addFilterBefore(correlationIdFilter, UsernamePasswordAuthenticationFilter.class)
                .addFilterBefore(jwtAuthenticationFilter, UsernamePasswordAuthenticationFilter.class);

        return http.build();
    }
}
