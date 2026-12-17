package com.vorix.authservice.controller;

import com.vorix.authservice.security.jwt.JwtKeyRegistry;
import com.vorix.authservice.security.revocation.RevocationStateService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.util.Map;

@RestController
@RequiredArgsConstructor
public class JwksController {

    private final JwtKeyRegistry keyRegistry;
    private final RevocationStateService revocationStateService;

    @GetMapping(value = "/.well-known/jwks.json", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> jwks() {
        return ResponseEntity.ok()
                .cacheControl(CacheControl.maxAge(Duration.ofSeconds(300)).cachePublic())
                .body(keyRegistry.buildJwkSet(revocationStateService.getRevokedKids()));
    }

    @GetMapping(value = "/.well-known/revoked-keys.json", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> revokedKeysManifest() {
        return revocationStateService.getLatestSignedManifestJws()
                .map(jws -> ResponseEntity.ok()
                        .cacheControl(CacheControl.noCache())
                        .body(Map.<String, Object>of(
                                "signedManifest", jws,
                                "highestRevocationSeq", revocationStateService.getHighestAcceptedSeq()
                        )))
                .orElseGet(() -> ResponseEntity.notFound().build());
    }
}
