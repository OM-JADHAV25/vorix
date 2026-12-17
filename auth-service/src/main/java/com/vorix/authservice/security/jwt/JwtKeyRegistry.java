package com.vorix.authservice.security.jwt;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.*;
import java.security.interfaces.RSAPrivateCrtKey;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.RSAPublicKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Component
public class JwtKeyRegistry {

    private final JwtProperties properties;
    private final ObjectMapper objectMapper = new ObjectMapper();

    private volatile String activeKid;
    private volatile RSAPrivateKey activePrivateKey;
    private final Map<String, RSAPublicKey> verificationKeys = new ConcurrentHashMap<>();

    public JwtKeyRegistry(JwtProperties properties) {
        this.properties = properties;
    }

    @PostConstruct
    void initialize() {
        try {
            this.activeKid = properties.effectiveActiveKid();
            String pem = resolvePrivateKeyPem();
            if (pem != null && !pem.isBlank()) {
                this.activePrivateKey = parsePrivateKey(pem);
                RSAPublicKey activePub = (properties.publicKeyPem() != null && !properties.publicKeyPem().isBlank())
                        ? parsePublicKey(properties.publicKeyPem())
                        : derivePublicKey(this.activePrivateKey);
                this.verificationKeys.put(this.activeKid, activePub);
            } else if (properties.allowEphemeralDevKey()) {
                log.warn("Generating ephemeral in-memory RSA-2048 signing keypair for dev/test (kid={}). NEVER enable in production.", activeKid);
                KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
                kpg.initialize(2048);
                KeyPair kp = kpg.generateKeyPair();
                this.activePrivateKey = (RSAPrivateKey) kp.getPrivate();
                this.verificationKeys.put(this.activeKid, (RSAPublicKey) kp.getPublic());
            } else {
                throw new IllegalStateException(
                        "RS256 JWT private key is not configured. Provide VORIX_JWT_PRIVATE_KEY_PEM or VORIX_JWT_PRIVATE_KEY_PATH."
                );
            }

            if (properties.additionalPublicKeysJson() != null && !properties.additionalPublicKeysJson().isBlank()) {
                Map<String, String> extras = objectMapper.readValue(
                        properties.additionalPublicKeysJson(),
                        new TypeReference<>() {}
                );
                for (Map.Entry<String, String> entry : extras.entrySet()) {
                    if (entry.getKey() != null && !entry.getKey().isBlank() && entry.getValue() != null && !entry.getValue().isBlank()) {
                        this.verificationKeys.put(entry.getKey(), parsePublicKey(entry.getValue()));
                    }
                }
            }
            log.info("Initialized RS256 JwtKeyRegistry with activeKid={} and {} verification key(s).",
                    activeKid, verificationKeys.size());
        } catch (IllegalStateException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to initialize RS256 JwtKeyRegistry", ex);
        }
    }

    public String getActiveKid() {
        return activeKid;
    }

    public RSAPrivateKey getActivePrivateKey() {
        return activePrivateKey;
    }

    public Optional<RSAPublicKey> getPublicKey(String kid) {
        if (kid == null || kid.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(verificationKeys.get(kid));
    }

    public Map<String, RSAPublicKey> getAllVerificationKeys() {
        return Collections.unmodifiableMap(verificationKeys);
    }

    /**
     * Supports overlap key rotation: keeps previous public keys published while switching active signing key.
     */
    public synchronized void rotateActiveKey(String newKid, RSAPrivateKey newPrivateKey, RSAPublicKey newPublicKey) {
        this.verificationKeys.put(newKid, newPublicKey);
        this.activeKid = newKid;
        this.activePrivateKey = newPrivateKey;
    }

    public void retireVerificationKey(String kid) {
        if (kid != null && !kid.equals(this.activeKid)) {
            this.verificationKeys.remove(kid);
        }
    }

    public Map<String, Object> buildJwkSet(Set<String> revokedKids) {
        List<Map<String, Object>> keys = new ArrayList<>();
        for (Map.Entry<String, RSAPublicKey> entry : verificationKeys.entrySet()) {
            if (revokedKids != null && revokedKids.contains(entry.getKey())) {
                continue;
            }
            RSAPublicKey pub = entry.getValue();
            Map<String, Object> jwk = new LinkedHashMap<>();
            jwk.put("kty", "RSA");
            jwk.put("use", "sig");
            jwk.put("alg", "RS256");
            jwk.put("kid", entry.getKey());
            jwk.put("n", toBase64UrlUnsigned(pub.getModulus()));
            jwk.put("e", toBase64UrlUnsigned(pub.getPublicExponent()));
            keys.add(jwk);
        }
        return Map.of("keys", keys);
    }

    private String resolvePrivateKeyPem() throws Exception {
        if (properties.privateKeyPem() != null && !properties.privateKeyPem().isBlank()) {
            String trimmed = properties.privateKeyPem().trim();
            if (trimmed.contains("-----BEGIN ")) {
                return trimmed.replace("\\n", "\n");
            }
            return new String(Base64.getMimeDecoder().decode(trimmed), StandardCharsets.UTF_8);
        }
        if (properties.privateKeyPath() != null && !properties.privateKeyPath().isBlank()) {
            String path = properties.privateKeyPath().trim();
            if (path.toLowerCase().startsWith("classpath:")) {
                throw new IllegalStateException("Loading JWT signing private key from classpath is forbidden.");
            }
            return Files.readString(Path.of(path), StandardCharsets.UTF_8);
        }
        return null;
    }

    public static RSAPrivateKey parsePrivateKey(String pem) throws Exception {
        String body = pem.replace("\\n", "\n")
                .replace("-----BEGIN PRIVATE KEY-----", "")
                .replace("-----END PRIVATE KEY-----", "")
                .replaceAll("\\s+", "");
        byte[] decoded = Base64.getDecoder().decode(body);
        return (RSAPrivateKey) KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(decoded));
    }

    public static RSAPublicKey parsePublicKey(String pem) throws Exception {
        String normalized = pem.trim().replace("\\n", "\n");
        if (!normalized.contains("-----BEGIN ")) {
            normalized = new String(Base64.getMimeDecoder().decode(normalized), StandardCharsets.UTF_8);
        }
        String body = normalized
                .replace("-----BEGIN PUBLIC KEY-----", "")
                .replace("-----END PUBLIC KEY-----", "")
                .replaceAll("\\s+", "");
        byte[] decoded = Base64.getDecoder().decode(body);
        return (RSAPublicKey) KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(decoded));
    }

    private static RSAPublicKey derivePublicKey(RSAPrivateKey privateKey) throws Exception {
        if (privateKey instanceof RSAPrivateCrtKey crtKey) {
            RSAPublicKeySpec spec = new RSAPublicKeySpec(crtKey.getModulus(), crtKey.getPublicExponent());
            return (RSAPublicKey) KeyFactory.getInstance("RSA").generatePublic(spec);
        }
        throw new IllegalStateException("Cannot derive RSA public key from non-CRT private key; set VORIX_JWT_PUBLIC_KEY_PEM.");
    }

    private static String toBase64UrlUnsigned(BigInteger value) {
        byte[] bytes = value.toByteArray();
        if (bytes.length > 1 && bytes[0] == 0) {
            bytes = Arrays.copyOfRange(bytes, 1, bytes.length);
        }
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
}
