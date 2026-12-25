CREATE INDEX IF NOT EXISTS outbox_sequence_pending_idx
    ON outbox (outbox_sequence) WHERE published_at IS NULL;

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS event_sequence BIGINT NOT NULL DEFAULT 1;
