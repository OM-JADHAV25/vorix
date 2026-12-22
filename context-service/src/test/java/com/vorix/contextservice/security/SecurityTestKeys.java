package com.vorix.contextservice.security;

import io.jsonwebtoken.Jwts;

import java.math.BigInteger;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Ephemeral test-only RSA keypair, JWKS, JWT, and signed revocation manifest builders.
 * Never uses production credentials or static keys.
 */
public final class SecurityTestKeys {

    public static final String DEFAULT_ISSUER = "https://auth.vorix.internal";

    private SecurityTestKeys() {
    }

    public static KeyPair generateRsaKeyPair(int bits) {
        try {
            KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
            gen.initialize(bits);
            return gen.generateKeyPair();
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }

    public static KeyPair generateRsa2048() {
        return generateRsaKeyPair(2048);
    }

    public static String toPublicPem(RSAPublicKey publicKey) {
        String b64 = Base64.getMimeEncoder(64, new byte[]{'\n'}).encodeToString(publicKey.getEncoded());
        return "-----BEGIN PUBLIC KEY-----\n" + b64 + "\n-----END PUBLIC KEY-----";
    }

    public static String toJwksJson(Map<String, RSAPublicKey> keys) {
        StringBuilder sb = new StringBuilder("{\"keys\":[");
        boolean first = true;
        for (Map.Entry<String, RSAPublicKey> entry : keys.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            RSAPublicKey pub = entry.getValue();
            sb.append("{\"kty\":\"RSA\",\"use\":\"sig\",\"alg\":\"RS256\",\"kid\":\"")
                    .append(entry.getKey())
                    .append("\",\"n\":\"")
                    .append(toBase64UrlUnsigned(pub.getModulus()))
                    .append("\",\"e\":\"")
                    .append(toBase64UrlUnsigned(pub.getPublicExponent()))
                    .append("\"}");
        }
        sb.append("]}");
        return sb.toString();
    }

    public static String mintAccessJwt(KeyPair kp, String kid, UUID userId, Instant now) {
        return Jwts.builder()
                .header().keyId(kid).and()
                .id(UUID.randomUUID().toString())
                .issuer(DEFAULT_ISSUER)
                .audience().add("vorix-api").and()
                .subject(userId.toString())
                .claim("token_type", "ACCESS")
                .claim("scope", "openid profile")
                .claim("roles", List.of("USER"))
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plusSeconds(900)))
                .signWith((RSAPrivateKey) kp.getPrivate(), Jwts.SIG.RS256)
                .compact();
    }

    public static String mintServiceJwt(
            KeyPair kp,
            String kid,
            String serviceId,
            String audience,
            Set<String> scopes,
            Instant now
    ) {
        return Jwts.builder()
                .header().keyId(kid).and()
                .id(UUID.randomUUID().toString())
                .issuer(DEFAULT_ISSUER)
                .audience().add(audience).and()
                .subject(serviceId)
                .claim("token_type", "SERVICE")
                .claim("scope", String.join(" ", scopes))
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plusSeconds(300)))
                .signWith((RSAPrivateKey) kp.getPrivate(), Jwts.SIG.RS256)
                .compact();
    }

    public static String mintDelegatedJwt(
            KeyPair kp,
            String kid,
            UUID userId,
            String actorSub,
            String audience,
            Set<String> scopes,
            Instant now
    ) {
        return Jwts.builder()
                .header().keyId(kid).and()
                .id(UUID.randomUUID().toString())
                .issuer(DEFAULT_ISSUER)
                .audience().add(audience).and()
                .subject(userId.toString())
                .claim("act", Map.of("sub", actorSub))
                .claim("token_type", "DELEGATED")
                .claim("scope", String.join(" ", scopes))
                .issuedAt(Date.from(now))
                .expiration(Date.from(now.plusSeconds(90)))
                .signWith((RSAPrivateKey) kp.getPrivate(), Jwts.SIG.RS256)
                .compact();
    }

    public static String signRevocationManifest(
            KeyPair rootKeyPair,
            String rootKid,
            long revocationSeq,
            List<String> revokedKids,
            String manifestId
    ) {
        return Jwts.builder()
                .header().keyId(rootKid).and()
                .claim("manifestId", manifestId)
                .claim("revocationSeq", revocationSeq)
                .claim("revokedKids", revokedKids)
                .claim("iat", Instant.now().getEpochSecond())
                .claim("reason", "test-revocation-event")
                .signWith((RSAPrivateKey) rootKeyPair.getPrivate(), Jwts.SIG.RS256)
                .compact();
    }

    private static String toBase64UrlUnsigned(BigInteger value) {
        byte[] bytes = value.toByteArray();
        if (bytes.length > 1 && bytes[0] == 0) {
            bytes = Arrays.copyOfRange(bytes, 1, bytes.length);
        }
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
}
