-- SIS4 migration: safe concurrent, retryable outbox relay claims.
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS claim_token TEXT;
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ;
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS attempts INTEGER NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_events (event_id)
    WHERE published_at IS NULL;
