ALTER TABLE webhook_events
    ADD CONSTRAINT uk_webhook_events_delivery_id UNIQUE USING INDEX idx_webhook_delivery;

ALTER TABLE webhook_events
    ADD COLUMN processed_at TIMESTAMP NULL,
    ADD COLUMN updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    ADD COLUMN error_message TEXT NULL,
    ADD COLUMN attempt_count INTEGER NOT NULL DEFAULT 0;

ALTER TABLE webhook_events
    ADD CONSTRAINT chk_webhook_events_status
        CHECK (status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'FAILED'));

ALTER TABLE webhook_events
    ADD CONSTRAINT chk_webhook_events_attempt_count
        CHECK (attempt_count >= 0);
