package com.vorix.authservice.security.jwt.impl;

import com.vorix.authservice.security.jwt.JwtKeyRegistry;
import com.vorix.authservice.security.jwt.JwtProperties;
import com.vorix.authservice.security.jwt.JwtService;
import com.vorix.authservice.security.jwt.JwtTokenType;
import com.vorix.authservice.security.jwt.exception.InvalidJwtTokenException;
import com.vorix.authservice.security.revocation.RevocationStateService;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class JwtServiceImpl implements JwtService {

    private static final long CLOCK_SKEW_SECONDS = 30L;

    private final JwtProperties jwtProperties;
    private final JwtKeyRegistry keyRegistry;
    private final RevocationStateService revocationStateService;

    @Override
    public String generateAccessToken(UUID userId, String email, Set<String> roles) {
        Instant now = Instant.now();
        Instant expiry = now.plusMillis(jwtProperties.accessTokenExpiration());
        return Jwts.builder()
                .header().keyId(keyRegistry.getActiveKid()).and()
                .id(UUID.randomUUID().toString())
                .issuer(jwtProperties.effectiveIssuer())
                .audience().add(jwtProperties.effectiveAccessAudience()).and()
                .subject(userId.toString())
                .claim("email", email)
                .claim("roles", roles)
                .claim("scope", "openid profile")
                .claim("token_type", JwtTokenType.ACCESS.name())
                .issuedAt(Date.from(now))
                .expiration(Date.from(expiry))
                .signWith(keyRegistry.getActivePrivateKey(), Jwts.SIG.RS256)
                .compact();
    }

    @Override
    public String generateRefreshToken(UUID userId) {
        Instant now = Instant.now();
        Instant expiry = now.plusMillis(jwtProperties.refreshTokenExpiration());
        return Jwts.builder()
                .header().keyId(keyRegistry.getActiveKid()).and()
                .id(UUID.randomUUID().toString())
                .issuer(jwtProperties.effectiveIssuer())
                .audience().add("vorix-auth").and()
                .subject(userId.toString())
                .claim("token_type", JwtTokenType.REFRESH.name())
                .issuedAt(Date.from(now))
                .expiration(Date.from(expiry))
                .signWith(keyRegistry.getActivePrivateKey(), Jwts.SIG.RS256)
                .compact();
    }

    @Override
    public String generateServiceToken(String callingServiceId, String targetAudience, Set<String> scopes) {
        Instant now = Instant.now();
        Instant expiry = now.plusMillis(jwtProperties.effectiveServiceTokenExpiration());
        String scopeStr = String.join(" ", new TreeSet<>(scopes));
        return Jwts.builder()
                .header().keyId(keyRegistry.getActiveKid()).and()
                .id(UUID.randomUUID().toString())
                .issuer(jwtProperties.effectiveIssuer())
                .audience().add(targetAudience).and()
                .subject(callingServiceId)
                .claim("token_type", JwtTokenType.SERVICE.name())
                .claim("scope", scopeStr)
                .issuedAt(Date.from(now))
                .expiration(Date.from(expiry))
                .signWith(keyRegistry.getActivePrivateKey(), Jwts.SIG.RS256)
                .compact();
    }

    @Override
    public String generateDelegatedToken(UUID userId, String callingServiceId, String targetAudience, Set<String> scopes) {
        Instant now = Instant.now();
        Instant expiry = now.plusMillis(jwtProperties.effectiveDelegatedTokenExpiration());
        String scopeStr = String.join(" ", new TreeSet<>(scopes));
        return Jwts.builder()
                .header().keyId(keyRegistry.getActiveKid()).and()
                .id(UUID.randomUUID().toString())
                .issuer(jwtProperties.effectiveIssuer())
                .audience().add(targetAudience).and()
                .subject(userId.toString())
                .claim("act", Map.of("sub", callingServiceId))
                .claim("token_type", JwtTokenType.DELEGATED.name())
                .claim("scope", scopeStr)
                .issuedAt(Date.from(now))
                .expiration(Date.from(expiry))
                .signWith(keyRegistry.getActivePrivateKey(), Jwts.SIG.RS256)
                .compact();
    }

    @Override
    public Jws<Claims> parseAndValidate(String token) {
        if (!revocationStateService.isBootstrapped()) {
            throw new InvalidJwtTokenException("JWT revocation state is not bootstrapped; failing closed.");
        }
        try {
            Jws<Claims> jws = Jwts.parser()
                    .requireIssuer(jwtProperties.effectiveIssuer())
                    .clockSkewSeconds(CLOCK_SKEW_SECONDS)
                    .keyLocator(header -> {
                        String alg = header.getAlgorithm();
                        if (!"RS256".equals(alg)) {
                            throw new InvalidJwtTokenException("Unsupported JWT algorithm: " + alg);
                        }
                        Object kidObj = header.get("kid");
                        if (kidObj == null || kidObj.toString().isBlank()) {
                            throw new InvalidJwtTokenException("JWT missing required kid header");
                        }
                        String kid = kidObj.toString();
                        if (revocationStateService.isRevoked(kid)) {
                            throw new InvalidJwtTokenException("JWT signing key has been revoked: " + kid);
                        }
                        return keyRegistry.getPublicKey(kid)
                                .orElseThrow(() -> new InvalidJwtTokenException("Unknown JWT signing key: " + kid));
                    })
                    .build()
                    .parseSignedClaims(token);

            Claims claims = jws.getPayload();
            if (claims.getId() == null || claims.getId().isBlank()) {
                throw new InvalidJwtTokenException("JWT missing required jti claim");
            }
            if (claims.getAudience() == null || claims.getAudience().isEmpty()) {
                throw new InvalidJwtTokenException("JWT missing required aud claim");
            }
            return jws;
        } catch (InvalidJwtTokenException ex) {
            throw ex;
        } catch (JwtException | IllegalArgumentException ex) {
            throw new InvalidJwtTokenException("Invalid JWT token", ex);
        }
    }

    @Override
    public Claims extractAllClaims(String token) {
        return parseAndValidate(token).getPayload();
    }

    @Override
    public UUID extractUserId(String token) {
        try {
            return UUID.fromString(extractAllClaims(token).getSubject());
        } catch (IllegalArgumentException | NullPointerException ex) {
            throw new InvalidJwtTokenException("Invalid user identifier in JWT", ex);
        }
    }

    @Override
    public String extractEmail(String token) {
        return extractAllClaims(token).get("email", String.class);
    }

    @Override
    public JwtTokenType extractTokenType(String token) {
        String tokenType = extractAllClaims(token).get("token_type", String.class);
        try {
            return JwtTokenType.valueOf(tokenType);
        } catch (Exception ex) {
            throw new InvalidJwtTokenException("Invalid token type", ex);
        }
    }

    @Override
    public boolean isTokenValid(String token) {
        try {
            parseAndValidate(token);
            return true;
        } catch (JwtException | IllegalArgumentException | InvalidJwtTokenException ex) {
            log.debug("JWT validation failed: {}", ex.getMessage());
            return false;
        }
    }

    @Override
    public Set<String> extractRoles(String token) {
        Object roles = extractAllClaims(token).get("roles");
        if (roles == null) {
            return Set.of();
        }
        if (!(roles instanceof Collection<?> collection)) {
            throw new InvalidJwtTokenException("Invalid roles claim");
        }
        return collection.stream()
                .filter(String.class::isInstance)
                .map(String.class::cast)
                .collect(Collectors.toUnmodifiableSet());
    }
}
