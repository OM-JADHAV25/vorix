# git-service

GitHub App integration service for Vorix. Receives and verifies GitHub webhooks, maintains installation/repository state, builds analysis contexts, and publishes analysis requests to Kafka.

## GitHub Webhook Processing & Idempotency

- **Endpoint:** `POST /api/v1/webhooks/github`
- **Security & Validation:**
  1. Verifies HMAC-SHA256 payload signature against `X-Hub-Signature-256` using `github.webhook.secret` (`401 Unauthorized` on failure).
  2. Requires non-blank `X-GitHub-Event` and `X-GitHub-Delivery` headers (`400 Bad Request` when missing).
- **Database-Backed Idempotency:**
  - `X-GitHub-Delivery` is stored in `webhook_events.delivery_id` and enforced as unique in PostgreSQL via constraint `uk_webhook_events_delivery_id` (Flyway migration `V6__enhance_webhook_events_idempotency.sql`).
  - `WebhookEventServiceImpl` acquires deliveries inside isolated `REQUIRES_NEW` transactions (`TransactionTemplate`) so no database transaction is held open across webhook dispatch or Kafka/GitHub API calls, and concurrent `DataIntegrityViolationException` races roll back cleanly and resolve against the committed row.
- **Lifecycle (`WebhookStatus`):**
  - **First-time delivery:** Inserted atomically as `PROCESSING` (`attempt_count = 1`), dispatched once, and transitioned to `PROCESSED` (`processed_at` recorded).
  - **Duplicate while `PROCESSED` or `PROCESSING`:** Suppressed immediately (`WebhookClaimResult.ALREADY_PROCESSED` / `IN_PROGRESS`) and acknowledged with `200 OK` without invoking `WebhookDispatcher`.
  - **Processing failure:** Marked `FAILED` with truncated `error_message` and returns `500 Internal Server Error` so GitHub can redeliver.
  - **Retry / legacy `PENDING`:** Atomically claimed (`WHERE status IN ('PENDING', 'FAILED')`) back to `PROCESSING` with `attempt_count` incremented, then finalized to `PROCESSED` on success.

## Verification

Run unit tests (no database required):

```powershell
.\mvnw.cmd test "-Dtest=*Test,!GitServiceApplicationTests,!*IntegrationTest"
```

Run the full test suite and verification build (requires PostgreSQL `vorix_git_db` configured in `src/test/resources/application-test.yml`):

```powershell
.\mvnw.cmd clean verify
```
