# git-service

GitHub App integration service for Vorix. Receives and verifies GitHub webhooks, maintains installation/repository state, builds analysis contexts, and reliably publishes analysis requests to Kafka.

## GitHub Webhook Processing, Idempotency & Crash Recovery

- **Endpoint:** `POST /api/v1/webhooks/github`
- **Security & Validation:**
  1. Verifies HMAC-SHA256 payload signature against `X-Hub-Signature-256` using `github.webhook.secret` (`401 Unauthorized` on failure).
  2. Requires non-blank `X-GitHub-Event` and `X-GitHub-Delivery` headers (`400 Bad Request` when missing).
- **Database-Backed Idempotency & Lease Recovery (`webhook_events`):**
  - `X-GitHub-Delivery` is enforced unique via `uk_webhook_events_delivery_id` (`V6`).
  - Active `PROCESSING` rows hold a PostgreSQL wall-clock lease (`lease_expires_at`, `locked_by`, `locked_at`, `fencing_token`) computed with `(clock_timestamp() AT TIME ZONE 'UTC')` (`V7`–`V8`).
  - `WebhookExecutionService` renews active leases via the managed `webhookLeaseHeartbeatScheduler`; heartbeat requires matching `(delivery_id, status='PROCESSING', fencing_token, locked_by)` and `lease_expires_at > (clock_timestamp() AT TIME ZONE 'UTC')`. Expired owners cannot resurrect leases and are interrupted immediately.
  - `WebhookLeaseRecoveryScheduler` reclaims expired `PROCESSING` rows (`ORDER BY ... LIMIT ... FOR UPDATE SKIP LOCKED`) up to `vorix.webhook.recovery.max-attempts` (initial attempt counts as `1`), transitioning exhausted deliveries to `FAILED`.
  - Finalization (`markProcessedFenced` / `markFailedFenced`) retries transient DB failures and treats an already-committed terminal row with the same `fencing_token` as idempotent success.

## Transactional Outbox & AI Orchestrator Contract

- `PushProcessorImpl` and `PullRequestProcessorImpl` enqueue deterministic `AnalysisRequestedEvent` records into `analysis_outbox_events` inside `AnalysisOutboxJdbcRepository.enqueueFenced(...)`, which locks the `webhook_events` row (`FOR UPDATE`), verifies ownership against `(clock_timestamp() AT TIME ZONE 'UTC')`, and inserts with `ON CONFLICT (idempotency_key) DO NOTHING`.
- `AnalysisOutboxRelayScheduler` claims due `PENDING` / expired `PUBLISHING` rows (`FOR UPDATE SKIP LOCKED`), publishes synchronously to Kafka outside any database transaction (`outbox.lease-duration > outbox.kafka-send-timeout + outbox.lease-safety-margin`), and finalizes via fenced updates that block expired owners.
- **Delivery Guarantee:** At-least-once Kafka publication within `vorix.webhook.outbox.max-attempts`, plus durable `FAILED` retention with alerting (`vorix.outbox.terminal_failed`) and deterministic-`event_id` redrive. Consumers (AI Orchestrator) must deduplicate by `eventId` / `idempotencyKey` and durably persist job acceptance before executing LLM analysis.

## Rolling Deployment Sequence (`V7` → `V8`)

1. Apply `V7__add_webhook_leases_and_analysis_outbox.sql` and roll out new pods with `vorix.webhook.recovery.sweeper-enabled=false` and `vorix.webhook.recovery.inline-reclaim-enabled=false` (`outbox.relay-enabled=true`).
2. Drain all legacy pods.
3. Apply `V8__enforce_webhook_processing_lease.sql` (backfills any legacy `PROCESSING` rows and adds `chk_webhook_events_processing_lease`) and enable `sweeper-enabled=true` and `inline-reclaim-enabled=true`.

## Verification

Run unit tests (no database required):

```powershell
.\mvnw.cmd test "-Dtest=*Test,!GitServiceApplicationTests,!*IntegrationTest"
```

Run the full test suite and verification build (requires PostgreSQL `vorix_git_db` configured in `src/test/resources/application-test.yml`):

```powershell
.\mvnw.cmd clean verify
```
