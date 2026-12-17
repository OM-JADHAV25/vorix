# Vorix CB01 — Pre-Flight Execution Log

- **Date**: 2026-12-15
- **Baseline**: Revision 1.3 (`VORIX-ADR-CB01-FINAL` Rev 1.3 + `VORIX-CB01-CORRECTIONS-REV-1.3`)

## 1. Local Database Verification (PostgreSQL 18.4 on `localhost:5432`)

| Database | Owner Service | Applied Flyway Migrations | Verified Row Counts | Key Schema Findings |
|---|---|---|---|---|
| `vorix_auth_db` | `auth-service` | `V1`–`V12` (all succeeded) | `users=6`, `roles=2`, `refresh_tokens=32` | No `service_clients` or `jwt_revocation_state` tables yet. |
| `vorix_project_db` | `project-service` | `V1`–`V2` (all succeeded) | `projects=2` (`id=1, 2`, `ACTIVE`) | `projects_github_url_key UNIQUE` present; `projects.owner_id` unindexed; no `lifecycle_version` or `project_outbox_events`. |
| `vorix_git_db` | `git-service` | `V1`–`V8` (all succeeded) | `connected_repositories=0`, `git_hub_installations=0`, `github_connections=0`, `webhook_events=0`, **`analysis_outbox_events=0`** (verified read-only via `psql` with `default_transaction_read_only=on`) | `vorix_mcp` lacks `SELECT` on `analysis_outbox_events`; `connected_repositories.project_id` is `UUID NOT NULL`; `fk_connected_repository_installation` is `ON DELETE CASCADE`; `github_connections` has 1:1:1 unique indexes. |

## 2. Logical Database Backups (`pg_dump --format=custom`)

Stored in gitignored `.backups/cb01-preflight/`:

- `vorix_auth_db.dump` — 27,854 bytes
- `vorix_project_db.dump` — 6,572 bytes
- `vorix_git_db.dump` — 21,829 bytes

## 3. Migration Strategy (`Q-G1`)

- Local `vorix_git_db` has `0` rows in `connected_repositories` and `0` rows in `analysis_outbox_events` (`0` PENDING, `0` PUBLISHING, `0` PUBLISHED, `0` FAILED).
- Non-local external environments (staging/production) cannot be inspected from this host (`UNKNOWN`).
- **Selected Strategy**: Safe **Expand-Contract** in `git-service` (`V9` expand -> deployment prerequisite to drain/reconcile any non-local legacy rows -> `V10` guarded contract with `DO $$` guard raising an exception if any unreconciled legacy UUID `project_id` or active pre-v2 outbox event remains).

## 4. Standardized Local Infrastructure (`Q-G3`)

- Root `docker-compose.yml` created with:
  - `pgvector/pgvector:0.8.7-pg16` (`shm_size: 1gb`) + `infra/postgres/init-databases.sql`
  - `apache/kafka:3.8.1` (KRaft mode, zero ZooKeeper) + `kafka-init` topic bootstrapper
- Production managed PostgreSQL preflight script created at `infra/postgres/preflight-prod-check.sql` (`PG >= 16.0`, `pgvector >= 0.8.0`).
- Standardized ports: `gateway-service:8080`, `auth-service:8081`, `project-service:8082`, `git-service:8083` (`context-service:8084`, `agent-service:8085` reserved).
