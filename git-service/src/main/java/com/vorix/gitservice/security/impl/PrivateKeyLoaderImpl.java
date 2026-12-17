package com.vorix.gitservice.security.impl;

import com.vorix.gitservice.config.GitHubAppProperties;
import com.vorix.gitservice.security.PrivateKeyLoader;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;

@Slf4j
@Component
@RequiredArgsConstructor
public class PrivateKeyLoaderImpl implements PrivateKeyLoader {

    private static final String BEGIN_PKCS8 = "-----BEGIN PRIVATE KEY-----";
    private static final String END_PKCS8 = "-----END PRIVATE KEY-----";
    private static final String BEGIN_PKCS1 = "-----BEGIN RSA PRIVATE KEY-----";
    private static final String END_PKCS1 = "-----END RSA PRIVATE KEY-----";

    private final GitHubAppProperties properties;

    @PostConstruct
    void verifyNoPrivateKeysOnClasspath() {
        try {
            PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver();
            Resource[] pemResources = resolver.getResources("classpath*:**/*.pem");
            for (Resource resource : pemResources) {
                if (resource.exists()) {
                    throw new IllegalStateException(
                            "Security violation: .pem key material detected on classpath (" + resource.getFilename()
                                    + "). Move private keys outside src/main/resources."
                    );
                }
            }
        } catch (IOException ex) {
            log.debug("Classpath .pem scan completed with IOException: {}", ex.getMessage());
        }
    }

    @Override
    public PrivateKey loadPrivateKey() {
        try {
            String pemContent = resolveExternalPemContent();
            return parseRsaPrivateKey(pemContent);
        } catch (IllegalStateException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("Unable to load GitHub App private key from externalized configuration.", ex);
        }
    }

    private String resolveExternalPemContent() throws IOException {
        String inlinePem = properties.getPrivateKeyPem();
        if (inlinePem != null && !inlinePem.isBlank()) {
            String trimmed = inlinePem.trim();
            if (trimmed.contains("-----BEGIN ")) {
                return trimmed.replace("\\n", "\n");
            }
            byte[] decodedBytes = Base64.getMimeDecoder().decode(trimmed);
            return new String(decodedBytes, StandardCharsets.UTF_8);
        }

        String keyPath = properties.getPrivateKeyPath();
        if (keyPath == null || keyPath.isBlank()) {
            throw new IllegalStateException(
                    "GitHub App private key is not configured. Set GITHUB_APP_PRIVATE_KEY_PATH or GITHUB_APP_PRIVATE_KEY_PEM."
            );
        }

        String trimmedPath = keyPath.trim();
        if (trimmedPath.toLowerCase().startsWith("classpath:")) {
            throw new IllegalStateException(
                    "Loading GitHub App private key from classpath is forbidden. Use an external file path or environment variable."
            );
        }
        if (trimmedPath.toLowerCase().startsWith("file:")) {
            trimmedPath = trimmedPath.substring("file:".length());
        }

        Path path = Path.of(trimmedPath);
        if (!Files.isRegularFile(path)) {
            throw new IllegalStateException("External GitHub App private key file does not exist: " + path.getFileName());
        }
        return Files.readString(path, StandardCharsets.UTF_8);
    }

    public static PrivateKey parseRsaPrivateKey(String pem) throws Exception {
        String normalized = pem.trim();
        if (normalized.contains(BEGIN_PKCS1)) {
            String body = normalized
                    .replace(BEGIN_PKCS1, "")
                    .replace(END_PKCS1, "")
                    .replaceAll("\\s+", "");
            byte[] pkcs1Bytes = Base64.getDecoder().decode(body);
            byte[] pkcs8Bytes = wrapPkcs1InPkcs8(pkcs1Bytes);
            return KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(pkcs8Bytes));
        }
        String body = normalized
                .replace(BEGIN_PKCS8, "")
                .replace(END_PKCS8, "")
                .replaceAll("\\s+", "");
        byte[] decoded = Base64.getDecoder().decode(body);
        return KeyFactory.getInstance("RSA").generatePrivate(new PKCS8EncodedKeySpec(decoded));
    }

    private static byte[] wrapPkcs1InPkcs8(byte[] pkcs1Bytes) {
        int pkcs1Length = pkcs1Bytes.length;
        int totalLength = pkcs1Length + 22;
        byte[] pkcs8Header = new byte[] {
                0x30, (byte) 0x82, (byte) ((totalLength >> 8) & 0xff), (byte) (totalLength & 0xff),
                0x02, 0x01, 0x00,
                0x30, 0x0d,
                0x06, 0x09, 0x2a, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xf7, 0x0d, 0x01, 0x01, 0x01,
                0x05, 0x00,
                0x04, (byte) 0x82, (byte) ((pkcs1Length >> 8) & 0xff), (byte) (pkcs1Length & 0xff)
        };
        byte[] pkcs8 = new byte[pkcs8Header.length + pkcs1Length];
        System.arraycopy(pkcs8Header, 0, pkcs8, 0, pkcs8Header.length);
        System.arraycopy(pkcs1Bytes, 0, pkcs8, pkcs8Header.length, pkcs1Length);
        return pkcs8;
    }
}
