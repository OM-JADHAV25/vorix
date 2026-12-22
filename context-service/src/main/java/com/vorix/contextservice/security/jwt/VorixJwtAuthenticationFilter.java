package com.vorix.contextservice.security.jwt;

import com.vorix.contextservice.config.ContextSecurityProperties;
import com.vorix.contextservice.exception.ProblemDetailsWriter;
import com.vorix.contextservice.exception.VorixProblemException;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

/**
 * Cryptographic Bearer RS256 authentication & namespace boundary filter.
 *
 * Security guarantees:
 * - Never trusts spoofed identity headers (X-User-Id, X-Service-Id, X-On-Behalf-Of-User-Id, etc.).
 * - Establishes SecurityContext ONLY after complete cryptographic JWT + revocation verification.
 * - Enforces endpoint namespace token_type, audience, allowlisted actor/caller, and scope policies.
 * - Emits exact RFC 9457 ProblemDetail responses on authentication/policy failures.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class VorixJwtAuthenticationFilter extends OncePerRequestFilter {

    public static final String INTERNAL_CONTEXT_READ_SCOPE = "internal:context:read";
    public static final String INTERNAL_CONTEXT_MUTATE_SCOPE = "internal:context:mutate";

    private final JwksJwtVerifier jwtVerifier;
    private final ContextSecurityProperties securityProperties;
    private final ProblemDetailsWriter problemDetailsWriter;

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return "/actuator/health".equals(path)
                || path.startsWith("/actuator/health/")
                || "/actuator/info".equals(path);
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String authHeader = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (authHeader == null || authHeader.isBlank()) {
            filterChain.doFilter(request, response);
            return;
        }
        if (!authHeader.startsWith("Bearer ")) {
            SecurityContextHolder.clearContext();
            problemDetailsWriter.writeProblem(
                    response, request,
                    VorixProblemException.invalidToken("Authorization header must use Bearer scheme.")
            );
            return;
        }

        String token = authHeader.substring(7).trim();
        if (token.isBlank()) {
            SecurityContextHolder.clearContext();
            problemDetailsWriter.writeProblem(
                    response, request,
                    VorixProblemException.invalidToken("Bearer authentication token must not be blank.")
            );
            return;
        }

        try {
            VorixJwtPrincipal principal = jwtVerifier.verify(token);
            enforceNamespacePolicy(request.getRequestURI(), request.getMethod(), principal);

            Set<SimpleGrantedAuthority> authorities = new HashSet<>();
            authorities.add(new SimpleGrantedAuthority("TOKEN_TYPE_" + principal.tokenType()));
            principal.roles().forEach(r -> authorities.add(new SimpleGrantedAuthority("ROLE_" + r)));
            principal.scopes().forEach(s -> authorities.add(new SimpleGrantedAuthority("SCOPE_" + s)));

            UsernamePasswordAuthenticationToken authentication = new UsernamePasswordAuthenticationToken(
                    principal, null, authorities
            );
            SecurityContextHolder.getContext().setAuthentication(authentication);
            filterChain.doFilter(request, response);
        } catch (VorixProblemException ex) {
            SecurityContextHolder.clearContext();
            log.debug("Context Service JWT authentication/boundary rejected: code={}, status={}",
                    ex.getErrorCode(), ex.getStatus().value());
            problemDetailsWriter.writeProblem(response, request, ex);
        } catch (RuntimeException ex) {
            SecurityContextHolder.clearContext();
            log.warn("Unexpected JWT authentication error: {}", ex.getClass().getSimpleName());
            problemDetailsWriter.writeProblem(
                    response, request,
                    VorixProblemException.invalidToken("Authentication failed.")
            );
        }
    }

    private void enforceNamespacePolicy(String path, String httpMethod, VorixJwtPrincipal principal) {
        String accessAudience = securityProperties.getJwt().getAccessAudience();
        String serviceAudience = securityProperties.getJwt().getServiceAudience();

        if (path.startsWith("/internal/")) {
            if (principal.isAccessToken()) {
                throw VorixProblemException.internalEndpointForbidden();
            }
            if (!principal.isServiceToken() && !principal.isDelegatedToken()) {
                throw VorixProblemException.invalidCaller("Internal endpoints require a SERVICE or DELEGATED token.");
            }
            if (!principal.hasAudience(serviceAudience)) {
                throw VorixProblemException.invalidCaller("Token audience is not authorized for context-service.");
            }
            if (principal.isDelegatedToken()) {
                if (principal.actorSub() == null
                        || !securityProperties.getAuthority().getAllowedDelegatedActors().contains(principal.actorSub())) {
                    throw VorixProblemException.invalidCaller("Delegated actor is not allowlisted for context-service.");
                }
            } else if (principal.isServiceToken()) {
                if (!securityProperties.getAuthority().getAllowedServiceCallers().contains(principal.subject())) {
                    throw VorixProblemException.invalidCaller("Service caller is not allowlisted for context-service.");
                }
            }
            boolean hasReadScope = principal.hasScope(INTERNAL_CONTEXT_READ_SCOPE);
            boolean hasMutateScope = principal.hasScope(INTERNAL_CONTEXT_MUTATE_SCOPE);
            if (!hasReadScope && !hasMutateScope) {
                throw VorixProblemException.insufficientScope(
                        "Required context internal scope (internal:context:read or internal:context:mutate) is missing."
                );
            }
            if (("PUT".equalsIgnoreCase(httpMethod) || "PATCH".equalsIgnoreCase(httpMethod) || "DELETE".equalsIgnoreCase(httpMethod))
                    && !hasMutateScope) {
                throw VorixProblemException.insufficientScope("Required scope internal:context:mutate is missing.");
            }
            return;
        }

        if (path.startsWith("/api/v1/context/")) {
            if (!principal.isAccessToken()) {
                throw VorixProblemException.invalidCaller("External context endpoints require an ACCESS token.");
            }
            if (!principal.hasAudience(accessAudience)) {
                throw VorixProblemException.invalidCaller("Token audience is not authorized for external context API.");
            }
        }
    }
}
