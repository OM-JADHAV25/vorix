package com.vorix.authservice.security.jwt;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jws;

import java.util.Set;
import java.util.UUID;

public interface JwtService {

    String generateAccessToken(UUID userId, String email, Set<String> roles);

    String generateRefreshToken(UUID userId);

    String generateServiceToken(String callingServiceId, String targetAudience, Set<String> scopes);

    String generateDelegatedToken(UUID userId, String callingServiceId, String targetAudience, Set<String> scopes);

    Jws<Claims> parseAndValidate(String token);

    Claims extractAllClaims(String token);

    UUID extractUserId(String token);

    String extractEmail(String token);

    Set<String> extractRoles(String token);

    JwtTokenType extractTokenType(String token);

    boolean isTokenValid(String token);
}
