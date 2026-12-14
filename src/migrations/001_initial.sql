CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS chains (
    chain        TEXT PRIMARY KEY,
    cursor       TEXT,
    head         INTEGER NOT NULL DEFAULT 0,
    final_height INTEGER NOT NULL DEFAULT 0,
    last_error   TEXT,
    updated_at   INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS subscriptions (
    id          TEXT PRIMARY KEY,
    name        TEXT,
    chain       TEXT NOT NULL,
    kind        TEXT NOT NULL,
    filter      TEXT NOT NULL,
    webhook_url TEXT NOT NULL,
    secret      TEXT NOT NULL,
    deliver_on  TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'active',
    created_at  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS subscriptions_chain ON subscriptions(chain, status);

CREATE TABLE IF NOT EXISTS events (
    id           TEXT PRIMARY KEY,
    chain        TEXT NOT NULL,
    family       TEXT NOT NULL,
    kind         TEXT NOT NULL,
    block_number INTEGER NOT NULL,
    block_hash   TEXT,
    tx_hash      TEXT NOT NULL,
    timestamp    INTEGER,
    data         TEXT NOT NULL,
    status       TEXT NOT NULL,
    -- Bumped each time a reorged event is seen on-chain again, so its
    -- webhooks are sent afresh instead of being deduplicated away.
    generation   INTEGER NOT NULL DEFAULT 0,
    created_at   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS events_pending ON events(chain, status, block_number);
CREATE INDEX IF NOT EXISTS events_block ON events(chain, block_hash);

CREATE TABLE IF NOT EXISTS event_subs (
    event_id        TEXT NOT NULL,
    subscription_id TEXT NOT NULL,
    PRIMARY KEY (event_id, subscription_id)
);

CREATE TABLE IF NOT EXISTS deliveries (
    id              TEXT PRIMARY KEY,
    subscription_id TEXT NOT NULL,
    event_id        TEXT NOT NULL,
    generation      INTEGER NOT NULL DEFAULT 0,
    stage           TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    last_status     INTEGER,
    last_error      TEXT,
    created_at      INTEGER NOT NULL,
    delivered_at    INTEGER,
    UNIQUE (subscription_id, event_id, stage, generation)
);
CREATE INDEX IF NOT EXISTS deliveries_due ON deliveries(status, next_attempt_at);
CREATE INDEX IF NOT EXISTS deliveries_event ON deliveries(event_id);
