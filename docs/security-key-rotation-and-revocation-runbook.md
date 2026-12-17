# Vorix Security, Key Rotation, and Emergency Revocation Runbook

This runbook documents the operational procedures for managing asymmetric JWT signing keys, service-to-service OAuth2 client credentials, GitHub App credentials, and emergency signing-key revocation under the **CB01 Revision 1.3** security architecture.

---

## 1. Trust Architecture Summary

| Trust Boundary | Mechanism | Authority |
| --- | --- | --- |
| User authentication | RS256 JWT (`ACCESS`, `REFRESH`) with `kid`, `iss`, `aud`, `jti`, `sub` | `auth-service` (`/.well-known/jwks.json`) |
| Service-to-service auth | OAuth2 `client_credentials` -> short-lived RS256 `SERVICE` JWT | `auth-service` (`POST /internal/v1/auth/service-token`) |
| Delegated user context | RFC 8693 Token Exchange (`ACCESS` -> `DELEGATED` with `act.sub`) | `auth-service` (`POST /internal/v1/auth/token-exchange`) |
| Emergency key revocation | Signed manifest (`revocationSeq`, `revokedKids`) verified by `REVOCATION_ROOT_KEY` | Offline / HSM / KMS trust root (NEVER mounted in `auth-service` pods) |
| External ingress | Gateway strips `X-User-*`/`X-Service-*`/`X-Delegated-*`/`X-On-Behalf-Of-*`, blocks `/internal/**` with `403`, validates RS256 JWT | `gateway-service` |

---

## 2. Planned RS256 Signing-Key Rotation (Zero Downtime)

1. **Generate a new 2048-bit (or 3072-bit) RSA keypair** with a new unique `kid` (for example, `vorix-key-2026-07`).
2. **Publish the new public key alongside the current active key** in `auth-service`'s JWKS set (`JwtKeyRegistry.rotateToNewKey(...)` or secret-manager key set reload) while keeping the previous `kid` in `verificationKeys`.
3. **Wait >= 60 seconds** (exceeding JWKS unknown-`kid` refresh backoff of `1/15s`) so `gateway-service`, `project-service`, and `git-service` can verify tokens signed with the new `kid` without cache misses.
4. **Switch active signing `kid`** to the new key. All newly minted `ACCESS`, `SERVICE`, and `DELEGATED` tokens carry the new `kid`.
5. **Retain the retiring public key** in `/.well-known/jwks.json` until at least `max(ACCESS TTL, DELEGATED TTL, SERVICE TTL) + 5 minutes` have elapsed.
6. **Remove the retiring public key** from JWKS once all in-flight tokens signed by it have naturally expired.

---

## 3. Service Client Secret Rotation (`client_credentials`)

`auth-service` stores service client secrets in `vorix_auth_db.service_clients` using BCrypt hashes in two columns:
- `client_secret_hash` (primary)
- `secondary_secret_hash` (optional overlap secret during rotation)

**Zero-downtime rotation procedure:**
1. Generate a high-entropy secret (minimum 32 random bytes, base64url encoded).
2. Hash the new secret with BCrypt and store it in `secondary_secret_hash` for the target `client_id` (e.g., `git-service`, `project-service`, `context-service`).
3. Update the caller's secret manager / environment variable to the new secret and roll the caller pods.
4. Confirm in logs/metrics that authentication succeeds with zero `401` spikes.
5. Promote the new hash into `client_secret_hash` and set `secondary_secret_hash = NULL`.

---

## 4. Emergency Signing-Key Revocation (`REVOCATION_ROOT_KEY`)

Use this procedure **only** if an active or recently retired RS256 signing private key is suspected or confirmed compromised.

### Critical Invariant
- `REVOCATION_ROOT_KEY` (private signing key) MUST live strictly in an offline HSM, air-gapped signing workstation, or restricted KMS key policy.
- `auth-service`, `gateway-service`, `project-service`, and `git-service` only receive the **public** key (`JWT_REVOCATION_ROOT_PUBLIC_KEY_PEM`). A compromised `auth-service` pod **cannot** forge a revocation manifest or roll back `revocationSeq`.

### Execution Steps
1. **Determine the next monotonic sequence number**: Query `MAX(highest_revocation_seq)` from `jwt_revocation_state` (or the current `/.well-known/revoked-keys.json` manifest) and compute `nextSeq = currentSeq + 1`.
2. **Build the signed revocation manifest** (conforming to `contracts/events/v2/signing-key-revoked-v1.schema.json`):
   - `revocationSeq`: `nextSeq`
   - `revokedKids`: cumulative union of all revoked `kid`s including the compromised `kid`
   - `issuedAt`: current UTC ISO-8601 timestamp
   - `reason`: incident identifier
   - `signature`: signature produced by the offline/KMS `REVOCATION_ROOT_KEY`
3. **Publish on both revocation channels (dual-channel distribution)**:
   - **Channel 1 (Real-time push)**: Publish the signed manifest to the compacted Kafka topic `vorix.security.key-revocations` (key = `"global"`).
   - **Channel 2 (Bootstrap / fallback)**: Update the static bootstrap manifest (`JWT_REVOCATION_BOOTSTRAP_MANIFEST_JSON` / `/.well-known/revoked-keys.json` backing config) so newly starting pods or pods recovering from Kafka outages load the latest `revocationSeq` before becoming ready.
4. **Rotate the active signing key immediately** in `auth-service` to a freshly generated RSA keypair with a new `kid`.
5. **Verify convergence across all services**:
   - Confirm `highest_revocation_seq == nextSeq` in `jwt_revocation_state` across `auth-service`, `project-service`, and `git-service`.
   - Confirm a token signed by the revoked `kid` is rejected with `401 Unauthorized` at `gateway-service`, `project-service`, and `git-service`.
   - Note: If any service cannot verify or bootstrap revocation state when enforcement is enabled, its Spring Actuator readiness health indicator reports `DOWN` (fail-closed).

---

## 5. Mandatory Post-CB01 Credential Rotation Checklist

Prior to CB01, development credentials and a GitHub App `.pem` private key existed in tracked repository files (`git-service/src/main/resources/github/`, `auth-service/src/main/resources/application.yml`, `git-service/src/main/resources/application-dev.yml`, `gateway-service/src/main/resources/application.yml`). Even though CB01 removed them from tracked files and built JARs, **Git history still contains prior commits**.

Before any staging or production deployment, the repository owner MUST rotate:
1. **GitHub App Private Key**: Generate a new `.pem` in GitHub App Settings, revoke the previous key, and store the new key outside the repository (secret manager or `GITHUB_APP_PRIVATE_KEY_PATH`).
2. **GitHub App Client Secret & Webhook Secret**: Regenerate both in GitHub App Settings.
3. **Google OAuth2 Client Secret**: Rotate in Google Cloud Console.
4. **Legacy HS256 JWT Secret**: Retired by CB01 RS256 migration; ensure no service accepts HS256 tokens.
5. **Database Credentials**: Use environment-specific least-privilege credentials in staging/production.
