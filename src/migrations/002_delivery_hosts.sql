ALTER TABLE subscriptions ADD COLUMN webhook_host TEXT NOT NULL DEFAULT '';
CREATE INDEX subscriptions_webhook_url ON subscriptions(webhook_url);
CREATE TABLE webhook_endpoints (
    url TEXT PRIMARY KEY,
    failing_since INTEGER NOT NULL,
    paused INTEGER NOT NULL DEFAULT 0
);
ALTER TABLE chains ADD COLUMN last_processed INTEGER;
ALTER TABLE chains ADD COLUMN events_ingested INTEGER NOT NULL DEFAULT 0;
