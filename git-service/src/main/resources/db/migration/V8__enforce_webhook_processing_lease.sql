UPDATE webhook_events
SET fencing_token = GREATEST(attempt_count, 1)
WHERE attempt_count > 0 AND fencing_token = 0;

UPDATE webhook_events
SET locked_by = COALESCE(locked_by, 'legacy-pre-v8'),
    locked_at = COALESCE(locked_at, updated_at, received_at, (clock_timestamp() AT TIME ZONE 'UTC')),
    lease_expires_at = (clock_timestamp() AT TIME ZONE 'UTC') + INTERVAL '60 seconds',
    fencing_token = GREATEST(attempt_count, 1)
WHERE status = 'PROCESSING' AND lease_expires_at IS NULL;

ALTER TABLE webhook_events
    ADD CONSTRAINT chk_webhook_events_processing_lease
        CHECK (status <> 'PROCESSING' OR lease_expires_at IS NOT NULL);
