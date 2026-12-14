//! Embedded SQLite storage. All state lives in one file, which is what makes
//! "one Docker command" possible. Calls run on the blocking pool.

use crate::metrics::Latency;
use crate::model::{ChainEvent, PollOutput, Stage, Subscription, Verdict, now, random_id};
use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct Db {
    conn: Arc<Mutex<Connection>>,
    secrets: crate::secrets::Secrets,
    pub(crate) delivery_latency: Arc<Mutex<Latency>>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ApplyStats {
    pub new_events: usize,
    pub reorged: usize,
    pub confirmed: usize,
}

/// Everything the delivery worker needs to send one webhook.
#[derive(Debug, Clone)]
pub struct DeliveryJob {
    pub id: String,
    pub stage: Stage,
    pub attempts: u32,
    pub created_at: i64,
    pub subscription_id: String,
    pub webhook_url: String,
    pub webhook_host: String,
    pub secret: String,
    pub event: ChainEvent,
}

#[derive(Debug, Serialize)]
pub struct DeliveryView {
    pub id: String,
    pub subscription_id: String,
    pub event_id: String,
    pub stage: String,
    pub status: String,
    pub attempts: u32,
    pub next_attempt_at: i64,
    pub last_status: Option<u16>,
    pub last_error: Option<String>,
    pub created_at: i64,
    pub delivered_at: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct EventView {
    #[serde(flatten)]
    pub event: ChainEvent,
    pub status: String,
}

#[derive(Debug, Serialize)]
pub struct ChainStatus {
    pub chain: String,
    pub head: u64,
    pub last_processed: Option<u64>,
    pub events_ingested: u64,
    pub final_height: u64,
    pub last_error: Option<String>,
    pub updated_at: i64,
}

fn event_from_row(r: &Row, offset: usize) -> rusqlite::Result<ChainEvent> {
    let data: String = r.get(offset + 8)?;
    Ok(ChainEvent {
        id: r.get(offset)?,
        chain: r.get(offset + 1)?,
        family: r.get(offset + 2)?,
        kind: r.get(offset + 3)?,
        block_number: r.get::<_, i64>(offset + 4)? as u64,
        block_hash: r.get(offset + 5)?,
        tx_hash: r.get(offset + 6)?,
        timestamp: r.get(offset + 7)?,
        data: serde_json::from_str(&data).unwrap_or(Value::Null),
    })
}

const EVENT_COLS: &str = "e.id, e.chain, e.family, e.kind, e.block_number, e.block_hash, e.tx_hash, e.timestamp, e.data";

fn sub_from_row(r: &Row) -> rusqlite::Result<(Subscription, Vec<u8>)> {
    let filter: String = r.get(4)?;
    let deliver_on: String = r.get(7)?;
    Ok((
        Subscription {
            id: r.get(0)?,
            name: r.get(1)?,
            chain: r.get(2)?,
            kind: r.get(3)?,
            filter: serde_json::from_str(&filter).unwrap_or(Value::Null),
            webhook_url: r.get(5)?,
            secret: String::new(),
            deliver_on: serde_json::from_str(&deliver_on).unwrap_or_default(),
            status: r.get(8)?,
            created_at: r.get(9)?,
        },
        r.get(6)?,
    ))
}

const SUB_FIELDS: &str = "id, name, chain, kind, filter, webhook_url, secret, deliver_on, status, created_at";
const SUB_VIEW: &str = "s.id, s.name, s.chain, s.kind, s.filter, s.webhook_url, s.secret, s.deliver_on,
                        CASE WHEN p.paused=1 THEN 'paused' ELSE s.status END, s.created_at";

impl Db {
    pub fn open(path: &str) -> Result<Db> {
        let secrets = if path == ":memory:" { crate::secrets::Secrets::random()? } else { crate::secrets::Secrets::from_env()? };
        Self::open_with_secrets(path, secrets)
    }

    fn open_with_secrets(path: &str, secrets: crate::secrets::Secrets) -> Result<Db> {
        let mut conn = if path == ":memory:" {
            Connection::open_in_memory()?
        } else {
            if let Some(dir) = std::path::Path::new(path).parent().filter(|d| !d.as_os_str().is_empty()) {
                std::fs::create_dir_all(dir).ok();
            }
            Connection::open(path).with_context(|| format!("opening database at {path}"))?
        };
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        crate::migrations::migrate(&mut conn, &secrets)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        Ok(Db { conn: Arc::new(Mutex::new(conn)), secrets, delivery_latency: Arc::default() })
    }

    async fn run<F, R>(&self, f: F) -> Result<R>
    where
        F: FnOnce(&mut Connection) -> Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = conn.lock().unwrap_or_else(|p| p.into_inner());
            f(&mut guard)
        })
        .await?
    }

    // ---- meta -------------------------------------------------------------

    pub async fn meta_get(&self, key: &str) -> Result<Option<String>> {
        let key = key.to_string();
        self.run(move |c| Ok(c.query_row("SELECT value FROM meta WHERE key=?1", [key], |r| r.get(0)).optional()?)).await
    }

    pub async fn meta_set(&self, key: &str, value: &str) -> Result<()> {
        let (key, value) = (key.to_string(), value.to_string());
        self.run(move |c| {
            c.execute("INSERT INTO meta(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value", [key, value])?;
            Ok(())
        })
        .await
    }

    // ---- subscriptions ----------------------------------------------------

    pub async fn insert_subscription(&self, s: Subscription) -> Result<()> {
        let encrypted = self.secrets.seal(&s.id, &s.secret)?;
        let host = crate::webhook::host_key(&s.webhook_url)?;
        self.run(move |c| {
            c.execute(
                &format!("INSERT INTO subscriptions({SUB_FIELDS}, webhook_host) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)"),
                params![
                    s.id,
                    s.name,
                    s.chain,
                    s.kind,
                    s.filter.to_string(),
                    s.webhook_url,
                    encrypted,
                    serde_json::to_string(&s.deliver_on)?,
                    s.status,
                    s.created_at,
                    host
                ],
            )?;
            Ok(())
        })
        .await
    }

    /// Subscriptions, optionally limited to one chain and/or to active ones.
    pub async fn subscriptions(&self, chain: Option<String>, active_only: bool) -> Result<Vec<Subscription>> {
        let secrets = self.secrets.clone();
        self.run(move |c| {
            let mut sql = format!("SELECT {SUB_VIEW} FROM subscriptions s LEFT JOIN webhook_endpoints p ON p.url=s.webhook_url WHERE 1=1");
            if chain.is_some() {
                sql.push_str(" AND chain=?1");
            }
            if active_only {
                // An auto-paused endpoint retains its queue and keeps ingesting.
                sql.push_str(" AND s.status='active'");
            }
            sql.push_str(" ORDER BY created_at, id");
            let mut st = c.prepare(&sql)?;
            let rows = match &chain {
                Some(ch) => st.query_map([ch], sub_from_row)?.collect::<rusqlite::Result<Vec<_>>>()?,
                None => st.query_map([], sub_from_row)?.collect::<rusqlite::Result<Vec<_>>>()?,
            };
            rows.into_iter()
                .map(|(mut sub, encrypted)| {
                    sub.secret = secrets.open(&sub.id, encrypted)?;
                    Ok(sub)
                })
                .collect()
        })
        .await
    }

    pub async fn subscription(&self, id: &str) -> Result<Option<Subscription>> {
        let id = id.to_string();
        let secrets = self.secrets.clone();
        self.run(move |c| {
            let row = c
                .query_row(
                    &format!("SELECT {SUB_VIEW} FROM subscriptions s LEFT JOIN webhook_endpoints p ON p.url=s.webhook_url WHERE s.id=?1"),
                    [id],
                    sub_from_row,
                )
                .optional()?;
            row.map(|(mut sub, encrypted)| {
                sub.secret = secrets.open(&sub.id, encrypted)?;
                Ok(sub)
            })
            .transpose()
        })
        .await
    }

    pub async fn rotate_subscription_secret(&self, id: &str, secret: &str) -> Result<bool> {
        let encrypted = self.secrets.seal(id, secret)?;
        let id = id.to_string();
        self.run(move |c| Ok(c.execute("UPDATE subscriptions SET secret=?2 WHERE id=?1", params![id, encrypted])? > 0)).await
    }

    pub async fn set_subscription_status(&self, id: &str, status: &str) -> Result<bool> {
        let (id, status) = (id.to_string(), status.to_string());
        self.run(move |c| {
            let tx = c.transaction()?;
            let found = tx.execute("UPDATE subscriptions SET status=?2 WHERE id=?1", [&id, &status])? > 0;
            if status == "active" {
                tx.execute("DELETE FROM webhook_endpoints WHERE url=(SELECT webhook_url FROM subscriptions WHERE id=?1)", [&id])?;
            }
            tx.commit()?;
            Ok(found)
        })
        .await
    }

    pub async fn delete_subscription(&self, id: &str) -> Result<bool> {
        let id = id.to_string();
        self.run(move |c| {
            let tx = c.transaction()?;
            tx.execute(
                "DELETE FROM webhook_endpoints WHERE url=(SELECT webhook_url FROM subscriptions WHERE id=?1)
                 AND NOT EXISTS (SELECT 1 FROM subscriptions s WHERE s.webhook_url=webhook_endpoints.url AND s.id<>?1)",
                [&id],
            )?;
            let n = tx.execute("DELETE FROM subscriptions WHERE id=?1", [&id])?;
            tx.execute("DELETE FROM deliveries WHERE subscription_id=?1", [&id])?;
            tx.execute("DELETE FROM event_subs WHERE subscription_id=?1", [&id])?;
            tx.commit()?;
            Ok(n > 0)
        })
        .await
    }

    // ---- ingestion --------------------------------------------------------

    pub async fn cursor(&self, chain: &str) -> Result<Option<Value>> {
        let chain = chain.to_string();
        self.run(move |c| {
            let raw: Option<Option<String>> = c.query_row("SELECT cursor FROM chains WHERE chain=?1", [chain], |r| r.get(0)).optional()?;
            Ok(raw.flatten().and_then(|s| serde_json::from_str(&s).ok()))
        })
        .await
    }

    pub async fn set_chain_error(&self, chain: &str, err: &str) -> Result<()> {
        let (chain, err) = (chain.to_string(), err.to_string());
        self.run(move |c| {
            c.execute(
                "INSERT INTO chains(chain,last_error,updated_at) VALUES(?1,?2,?3)
                 ON CONFLICT(chain) DO UPDATE SET last_error=excluded.last_error, updated_at=excluded.updated_at",
                params![chain, err, now()],
            )?;
            Ok(())
        })
        .await
    }

    /// Persist one poll atomically: events, their webhook jobs, reorg
    /// retractions and the new cursor all commit together or not at all.
    pub async fn apply_poll(&self, chain: &str, out: PollOutput) -> Result<ApplyStats> {
        let chain = chain.to_string();
        self.run(move |c| {
            let tx = c.transaction()?;
            let ts = now();
            let mut stats = ApplyStats::default();

            for hash in &out.orphaned_blocks {
                let ids: Vec<String> = {
                    let mut st = tx.prepare("SELECT id FROM events WHERE chain=?1 AND block_hash=?2 AND status!='reorged'")?;
                    st.query_map(params![chain, hash], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?
                };
                for id in ids {
                    mark_reorged(&tx, &id, ts)?;
                    stats.reorged += 1;
                }
            }

            for m in &out.events {
                let e = &m.event;
                let existing: Option<String> = tx.query_row("SELECT status FROM events WHERE id=?1", [&e.id], |r| r.get(0)).optional()?;
                let fresh = match existing.as_deref() {
                    None => {
                        tx.execute(
                            "INSERT INTO events(id,chain,family,kind,block_number,block_hash,tx_hash,timestamp,data,status,generation,created_at)
                             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'included',0,?10)",
                            params![e.id, e.chain, e.family, e.kind, e.block_number as i64, e.block_hash, e.tx_hash, e.timestamp, e.data.to_string(), ts],
                        )?;
                        stats.new_events += 1;
                        true
                    }
                    Some("reorged") => {
                        // The same occurrence is back on the canonical chain.
                        tx.execute(
                            "UPDATE events SET status='included', generation=generation+1, block_number=?2, block_hash=?3, timestamp=?4 WHERE id=?1",
                            params![e.id, e.block_number as i64, e.block_hash, e.timestamp],
                        )?;
                        stats.new_events += 1;
                        true
                    }
                    Some(_) => false,
                };
                let mut targets: Vec<String> = vec![];
                for sub_id in &m.subscription_ids {
                    let linked = tx.execute("INSERT OR IGNORE INTO event_subs(event_id,subscription_id) VALUES(?1,?2)", [&e.id, sub_id])? > 0;
                    if linked && !fresh {
                        targets.push(sub_id.clone());
                    }
                }
                if fresh {
                    let mut st = tx.prepare("SELECT subscription_id FROM event_subs WHERE event_id=?1")?;
                    targets = st.query_map([&e.id], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
                }
                for sub_id in targets {
                    announce(&tx, &e.id, &sub_id, ts)?;
                }
            }

            tx.execute(
                "INSERT INTO chains(chain,cursor,head,final_height,last_error,updated_at,last_processed,events_ingested)
                 VALUES(?1,?2,?3,?4,NULL,?5,?6,?7)
                 ON CONFLICT(chain) DO UPDATE SET cursor=excluded.cursor, head=excluded.head,
                    final_height=excluded.final_height, last_error=NULL, updated_at=excluded.updated_at,
                    last_processed=COALESCE(excluded.last_processed, chains.last_processed),
                    events_ingested=chains.events_ingested+excluded.events_ingested",
                params![
                    chain,
                    out.cursor.to_string(),
                    i64::try_from(out.head)?,
                    i64::try_from(out.final_height)?,
                    ts,
                    out.last_processed.map(i64::try_from).transpose()?,
                    i64::try_from(stats.new_events)?
                ],
            )?;
            tx.commit()?;
            Ok(stats)
        })
        .await
    }

    /// Included events at or below the final height, oldest first.
    pub async fn pending_events(&self, chain: &str, final_height: u64, limit: usize) -> Result<Vec<ChainEvent>> {
        let chain = chain.to_string();
        self.run(move |c| {
            let mut st = c.prepare(&format!(
                "SELECT {EVENT_COLS} FROM events e WHERE e.chain=?1 AND e.status='included' AND e.block_number<=?2 ORDER BY e.block_number LIMIT ?3"
            ))?;
            let rows = st.query_map(params![chain, final_height as i64, limit as i64], |r| event_from_row(r, 0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    pub async fn apply_verdicts(&self, verdicts: Vec<(String, Verdict)>) -> Result<ApplyStats> {
        self.run(move |c| {
            let tx = c.transaction()?;
            let ts = now();
            let mut stats = ApplyStats::default();
            for (id, verdict) in verdicts {
                match verdict {
                    Verdict::Final => {
                        if tx.execute("UPDATE events SET status='confirmed' WHERE id=?1 AND status='included'", [&id])? > 0 {
                            let subs: Vec<String> = {
                                let mut st = tx.prepare("SELECT subscription_id FROM event_subs WHERE event_id=?1")?;
                                st.query_map([&id], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?
                            };
                            for sub_id in subs {
                                announce(&tx, &id, &sub_id, ts)?;
                            }
                            stats.confirmed += 1;
                        }
                    }
                    Verdict::Dropped => {
                        mark_reorged(&tx, &id, ts)?;
                        stats.reorged += 1;
                    }
                    Verdict::Pending => {}
                }
            }
            tx.commit()?;
            Ok(stats)
        })
        .await
    }

    // ---- deliveries -------------------------------------------------------

    pub async fn due_deliveries(&self, limit: usize) -> Result<Vec<DeliveryJob>> {
        self.delivery_window(limit, limit, &HashMap::new()).await
    }

    pub(crate) async fn delivery_window(&self, limit: usize, per_host: usize, in_flight: &HashMap<String, String>) -> Result<Vec<DeliveryJob>> {
        let in_flight = serde_json::to_string(in_flight)?;
        let secrets = self.secrets.clone();
        self.run(move |c| {
            let mut st = c.prepare(&format!(
                "WITH in_flight AS MATERIALIZED (SELECT key AS id, value AS host FROM json_each(?4)),
                      busy AS (SELECT host, COUNT(*) AS slots FROM in_flight GROUP BY host),
                      ranked AS (
                          SELECT d.id, d.rowid AS queue_order, d.created_at,
                                 ROW_NUMBER() OVER (PARTITION BY s.webhook_host ORDER BY d.created_at, d.rowid) AS host_rank,
                                 ?3 - COALESCE(busy.slots, 0) AS available
                          FROM deliveries d
                          JOIN subscriptions s ON s.id=d.subscription_id
                          LEFT JOIN webhook_endpoints p ON p.url=s.webhook_url
                          LEFT JOIN busy ON busy.host=s.webhook_host
                          WHERE d.status='pending' AND d.next_attempt_at<=?1 AND s.status='active'
                            AND COALESCE(p.paused,0)=0 AND COALESCE(busy.slots,0)<?3
                            AND d.id NOT IN (SELECT id FROM in_flight)
                      ),
                      ready AS (SELECT id, created_at, queue_order FROM ranked WHERE host_rank<=available
                                ORDER BY created_at, queue_order LIMIT ?2)
                 SELECT d.id, d.stage, d.attempts, d.created_at, s.id, s.webhook_url, s.secret, {EVENT_COLS}, s.webhook_host
                 FROM ready
                 JOIN deliveries d ON d.id=ready.id
                 JOIN subscriptions s ON s.id=d.subscription_id
                 JOIN events e ON e.id=d.event_id
                 ORDER BY ready.created_at, ready.queue_order"
            ))?;
            let rows = st
                .query_map(params![now(), limit as i64, per_host as i64, in_flight], |r| {
                    let stage: String = r.get(1)?;
                    Ok((
                        DeliveryJob {
                            id: r.get(0)?,
                            stage: Stage::parse(&stage).unwrap_or(Stage::Included),
                            attempts: r.get::<_, i64>(2)? as u32,
                            created_at: r.get(3)?,
                            subscription_id: r.get(4)?,
                            webhook_url: r.get(5)?,
                            webhook_host: r.get(16)?,
                            secret: String::new(),
                            event: event_from_row(r, 7)?,
                        },
                        r.get::<_, Vec<u8>>(6)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows.into_iter()
                .map(|(mut job, encrypted)| {
                    job.secret = secrets.open(&job.subscription_id, encrypted)?;
                    Ok(job)
                })
                .collect()
        })
        .await
    }

    pub async fn mark_delivered(&self, id: &str, http_status: u16) -> Result<()> {
        let id = id.to_string();
        self.run(move |c| {
            let tx = c.transaction()?;
            tx.execute(
                "UPDATE deliveries SET status='delivered', attempts=attempts+1, last_status=?2, last_error=NULL, delivered_at=?3 WHERE id=?1",
                params![id, http_status, now()],
            )?;
            retract_if_reorged(&tx, &id)?;
            tx.execute(
                "DELETE FROM webhook_endpoints WHERE paused=0 AND url=(SELECT s.webhook_url FROM deliveries d
                 JOIN subscriptions s ON s.id=d.subscription_id WHERE d.id=?1)",
                [&id],
            )?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    /// Record a failed attempt. `retry_at` None means the delivery is dead.
    pub async fn mark_failed(&self, id: &str, http_status: Option<u16>, error: &str, retry_at: Option<i64>) -> Result<()> {
        self.record_failed_attempt(id, http_status, error, retry_at, 0).await
    }

    pub(crate) async fn record_failed_attempt(&self, id: &str, http_status: Option<u16>, error: &str, retry_at: Option<i64>, pause_after: i64) -> Result<()> {
        let (id, error) = (id.to_string(), error.chars().take(500).collect::<String>());
        self.run(move |c| {
            let tx = c.transaction()?;
            // A delivery cancelled by a reorg while it was in flight stays cancelled, but the attempt is still counted.
            tx.execute(
                "UPDATE deliveries SET status=CASE WHEN status='pending' THEN ?2 ELSE status END,
                    attempts=attempts+1, last_status=?3, last_error=?4, next_attempt_at=?5 WHERE id=?1",
                params![id, if retry_at.is_some() { "pending" } else { "dead" }, http_status, error, retry_at.unwrap_or(0)],
            )?;
            retract_if_reorged(&tx, &id)?;
            if pause_after > 0 {
                tx.execute(
                    "INSERT INTO webhook_endpoints(url,failing_since)
                     SELECT s.webhook_url, ?2 FROM deliveries d JOIN subscriptions s ON s.id=d.subscription_id WHERE d.id=?1
                     ON CONFLICT(url) DO UPDATE SET paused=MAX(paused, failing_since<=excluded.failing_since-?3)",
                    params![id, now(), pause_after],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    /// Put a dead or failing delivery back at the front of the queue.
    pub async fn retry_delivery(&self, id: &str) -> Result<bool> {
        let id = id.to_string();
        self.run(move |c| {
            Ok(c.execute(
                "UPDATE deliveries SET status='pending', attempts=0, next_attempt_at=?2 WHERE id=?1 AND status IN ('dead','pending')",
                params![id, now()],
            )? > 0)
        })
        .await
    }

    pub async fn list_deliveries(&self, subscription_id: Option<String>, status: Option<String>, limit: usize) -> Result<Vec<DeliveryView>> {
        self.run(move |c| {
            let mut st = c.prepare(
                "SELECT id, subscription_id, event_id, stage, status, attempts, next_attempt_at, last_status, last_error, created_at, delivered_at
                 FROM deliveries WHERE (?1 IS NULL OR subscription_id=?1) AND (?2 IS NULL OR status=?2)
                 ORDER BY created_at DESC, rowid DESC LIMIT ?3",
            )?;
            let rows = st
                .query_map(params![subscription_id, status, limit as i64], |r| {
                    Ok(DeliveryView {
                        id: r.get(0)?,
                        subscription_id: r.get(1)?,
                        event_id: r.get(2)?,
                        stage: r.get(3)?,
                        status: r.get(4)?,
                        attempts: r.get::<_, i64>(5)? as u32,
                        next_attempt_at: r.get(6)?,
                        last_status: r.get::<_, Option<i64>>(7)?.map(|v| v as u16),
                        last_error: r.get(8)?,
                        created_at: r.get(9)?,
                        delivered_at: r.get(10)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    // ---- read models ------------------------------------------------------

    pub async fn list_events(&self, chain: Option<String>, subscription_id: Option<String>, limit: usize) -> Result<Vec<EventView>> {
        self.run(move |c| {
            let mut st = c.prepare(&format!(
                "SELECT {EVENT_COLS}, e.status FROM events e
                 WHERE (?1 IS NULL OR e.chain=?1)
                   AND (?2 IS NULL OR EXISTS (SELECT 1 FROM event_subs x WHERE x.event_id=e.id AND x.subscription_id=?2))
                 ORDER BY e.created_at DESC, e.rowid DESC LIMIT ?3"
            ))?;
            let rows = st
                .query_map(params![chain, subscription_id, limit as i64], |r| Ok(EventView { event: event_from_row(r, 0)?, status: r.get(9)? }))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    pub async fn chain_statuses(&self) -> Result<Vec<ChainStatus>> {
        self.run(move |c| {
            let mut st = c.prepare("SELECT chain, head, final_height, last_error, updated_at, last_processed, events_ingested FROM chains ORDER BY chain")?;
            let rows = st
                .query_map([], |r| {
                    Ok(ChainStatus {
                        chain: r.get(0)?,
                        head: r.get::<_, i64>(1)? as u64,
                        final_height: r.get::<_, i64>(2)? as u64,
                        last_error: r.get(3)?,
                        updated_at: r.get(4)?,
                        last_processed: r.get::<_, Option<i64>>(5)?.map(|height| height as u64),
                        events_ingested: r.get::<_, i64>(6)? as u64,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    pub(crate) async fn delivery_counts(&self) -> Result<HashMap<String, i64>> {
        self.run(|c| {
            let mut stmt = c.prepare("SELECT status, COUNT(*) FROM deliveries GROUP BY status")?;
            Ok(stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?)
        })
        .await
    }

    /// Drop finished deliveries and settled events older than `cutoff`.
    pub async fn prune(&self, cutoff: i64) -> Result<usize> {
        self.run(move |c| {
            let tx = c.transaction()?;
            let mut n = tx.execute("DELETE FROM deliveries WHERE status IN ('delivered','dead','cancelled') AND created_at<?1", [cutoff])?;
            n += tx.execute(
                "DELETE FROM events WHERE status IN ('confirmed','reorged') AND created_at<?1
                 AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.event_id=events.id)",
                [cutoff],
            )?;
            tx.execute("DELETE FROM event_subs WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.id=event_subs.event_id)", [])?;
            tx.commit()?;
            Ok(n)
        })
        .await
    }
}

/// Queue the webhooks a subscription is owed for an event's current status.
/// Idempotent: the unique key on deliveries makes repeats no-ops.
fn announce(tx: &Transaction, event_id: &str, sub_id: &str, ts: i64) -> Result<()> {
    let Some((status, generation)) =
        tx.query_row("SELECT status, generation FROM events WHERE id=?1", [event_id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))).optional()?
    else {
        return Ok(());
    };
    let Some(deliver_on) = tx.query_row("SELECT deliver_on FROM subscriptions WHERE id=?1", [sub_id], |r| r.get::<_, String>(0)).optional()? else {
        return Ok(());
    };
    let wants: Vec<Stage> = serde_json::from_str(&deliver_on).unwrap_or_default();
    let mut stages = vec![];
    if matches!(status.as_str(), "included" | "confirmed") && wants.contains(&Stage::Included) {
        stages.push(Stage::Included);
    }
    if status == "confirmed" && wants.contains(&Stage::Confirmed) {
        stages.push(Stage::Confirmed);
    }
    for stage in stages {
        insert_delivery(tx, sub_id, event_id, generation, stage, ts)?;
    }
    Ok(())
}

fn insert_delivery(tx: &Transaction, sub_id: &str, event_id: &str, generation: i64, stage: Stage, ts: i64) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO deliveries(id,subscription_id,event_id,generation,stage,status,attempts,next_attempt_at,created_at)
         VALUES(?1,?2,?3,?4,?5,'pending',0,?6,?6)",
        params![random_id("dlv"), sub_id, event_id, generation, stage.as_str(), ts],
    )?;
    Ok(())
}

/// Retract an event: cancel webhooks that have not gone out, and tell every
/// subscriber that may already have heard about it.
fn mark_reorged(tx: &Transaction, event_id: &str, ts: i64) -> Result<()> {
    let Some(generation) = tx.query_row("SELECT generation FROM events WHERE id=?1 AND status!='reorged'", [event_id], |r| r.get::<_, i64>(0)).optional()?
    else {
        return Ok(());
    };
    tx.execute("UPDATE events SET status='reorged' WHERE id=?1", [event_id])?;
    // A subscriber "may have heard" if a webhook was delivered or even attempted
    // (a timed-out request can still have reached them).
    let heard: Vec<String> = {
        let mut st = tx.prepare(
            "SELECT DISTINCT subscription_id FROM deliveries
             WHERE event_id=?1 AND generation=?2 AND stage IN ('included','confirmed') AND (status='delivered' OR attempts>0)",
        )?;
        st.query_map(params![event_id, generation], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?
    };
    tx.execute(
        "UPDATE deliveries SET status='cancelled' WHERE event_id=?1 AND generation=?2 AND status='pending' AND stage IN ('included','confirmed')",
        params![event_id, generation],
    )?;
    for sub_id in heard {
        insert_delivery(tx, &sub_id, event_id, generation, Stage::Reorged, ts)?;
    }
    Ok(())
}

/// A send that was already in flight when its event was reorged may have
/// reached the subscriber after the reorg was processed. Once the attempt is
/// recorded, make sure such a subscriber still gets the retraction.
fn retract_if_reorged(tx: &Transaction, delivery_id: &str) -> Result<()> {
    let row = tx
        .query_row(
            "SELECT d.subscription_id, d.event_id, d.generation, d.stage, e.status, e.generation
             FROM deliveries d JOIN events e ON e.id=d.event_id WHERE d.id=?1",
            [delivery_id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?, r.get::<_, String>(3)?, r.get::<_, String>(4)?, r.get::<_, i64>(5)?)),
        )
        .optional()?;
    let Some((sub_id, event_id, generation, stage, event_status, event_generation)) = row else { return Ok(()) };
    if stage != "reorged" && event_status == "reorged" && generation == event_generation {
        tx.execute("UPDATE deliveries SET status='cancelled' WHERE id=?1 AND status='pending'", [delivery_id])?;
        insert_delivery(tx, &sub_id, &event_id, generation, Stage::Reorged, now())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Matched;
    use serde_json::json;

    fn sub(id: &str, deliver_on: Vec<Stage>) -> Subscription {
        Subscription {
            id: id.into(),
            name: None,
            chain: "c".into(),
            kind: "token_transfer".into(),
            filter: json!({}),
            webhook_url: "http://localhost/hook".into(),
            secret: "s".into(),
            deliver_on,
            status: "active".into(),
            created_at: now(),
        }
    }

    fn event(id: &str, block: u64, hash: &str) -> ChainEvent {
        ChainEvent {
            id: id.into(),
            chain: "c".into(),
            family: "evm".into(),
            kind: "token_transfer".into(),
            block_number: block,
            block_hash: Some(hash.into()),
            tx_hash: "0xtx".into(),
            timestamp: None,
            data: json!({}),
        }
    }

    fn poll(events: Vec<(ChainEvent, &str)>, orphaned: Vec<&str>) -> PollOutput {
        PollOutput {
            last_processed: Some(10),
            events: events.into_iter().map(|(event, s)| Matched { event, subscription_ids: vec![s.to_string()] }).collect(),
            orphaned_blocks: orphaned.into_iter().map(String::from).collect(),
            head: 10,
            final_height: 5,
            cursor: json!({"next": 11}),
            more: false,
        }
    }

    #[tokio::test]
    async fn endpoint_pauses_after_continuous_failures_and_resumes_on_request() {
        let db = Db::open(":memory:").unwrap();
        for id in ["first", "second"] {
            db.insert_subscription(sub(id, vec![Stage::Included])).await.unwrap();
        }
        db.apply_poll("c", poll(vec![(event("failure", 1, "0xa"), "first"), (event("queued", 2, "0xb"), "second")], vec![])).await.unwrap();
        let job = db.due_deliveries(10).await.unwrap().remove(0);
        db.record_failed_attempt(&job.id, None, "timeout", Some(now()), 60).await.unwrap();
        assert_eq!(db.due_deliveries(10).await.unwrap().len(), 2);
        db.run(|c| {
            c.execute("UPDATE webhook_endpoints SET failing_since=?1", [now() - 61])?;
            Ok(())
        })
        .await
        .unwrap();
        db.record_failed_attempt(&job.id, None, "timeout", Some(now()), 60).await.unwrap();
        assert!(db.due_deliveries(10).await.unwrap().is_empty());
        assert_eq!(db.subscription("second").await.unwrap().unwrap().status, "paused");
        db.set_subscription_status("first", "active").await.unwrap();
        assert_eq!(db.due_deliveries(10).await.unwrap().len(), 2);
        assert_eq!(db.subscription("second").await.unwrap().unwrap().status, "active");
    }

    async fn stages(db: &Db, status: &str) -> Vec<String> {
        let mut v: Vec<String> = db.list_deliveries(None, Some(status.into()), 100).await.unwrap().into_iter().map(|d| d.stage).collect();
        v.sort();
        v
    }

    #[tokio::test]
    async fn repeated_polls_do_not_duplicate_anything() {
        let db = Db::open(":memory:").unwrap();
        db.insert_subscription(sub("s1", vec![Stage::Included, Stage::Confirmed])).await.unwrap();
        for _ in 0..3 {
            db.apply_poll("c", poll(vec![(event("e1", 8, "0xb8"), "s1")], vec![])).await.unwrap();
        }
        assert_eq!(stages(&db, "pending").await, vec!["included"]);
        assert_eq!(db.cursor("c").await.unwrap(), Some(json!({"next": 11})));

        for _ in 0..2 {
            db.apply_verdicts(vec![("e1".into(), Verdict::Final)]).await.unwrap();
        }
        assert_eq!(stages(&db, "pending").await, vec!["confirmed", "included"]);
    }

    #[tokio::test]
    async fn reorg_before_anything_was_sent_is_silent() {
        let db = Db::open(":memory:").unwrap();
        db.insert_subscription(sub("s1", vec![Stage::Included])).await.unwrap();
        db.apply_poll("c", poll(vec![(event("e1", 8, "0xb8"), "s1")], vec![])).await.unwrap();
        db.apply_poll("c", poll(vec![], vec!["0xb8"])).await.unwrap();
        assert!(stages(&db, "pending").await.is_empty(), "nobody heard about it, so there is nothing to retract");
        assert_eq!(stages(&db, "cancelled").await, vec!["included"]);
    }

    #[tokio::test]
    async fn reorg_during_an_in_flight_send_still_retracts() {
        let db = Db::open(":memory:").unwrap();
        db.insert_subscription(sub("s1", vec![Stage::Included])).await.unwrap();
        db.apply_poll("c", poll(vec![(event("e1", 8, "0xb8"), "s1")], vec![])).await.unwrap();

        // The worker has picked the job up and is mid-request when the reorg lands.
        let job = db.due_deliveries(10).await.unwrap().remove(0);
        db.apply_poll("c", poll(vec![], vec!["0xb8"])).await.unwrap();
        assert!(stages(&db, "pending").await.is_empty());

        // The request succeeds after all: the subscriber now knows, so it must be told.
        db.mark_delivered(&job.id, 200).await.unwrap();
        assert_eq!(stages(&db, "pending").await, vec!["reorged"]);

        // Same if the request had failed on our side: it may still have arrived.
        let db = Db::open(":memory:").unwrap();
        db.insert_subscription(sub("s1", vec![Stage::Included])).await.unwrap();
        db.apply_poll("c", poll(vec![(event("e1", 8, "0xb8"), "s1")], vec![])).await.unwrap();
        let job = db.due_deliveries(10).await.unwrap().remove(0);
        db.apply_poll("c", poll(vec![], vec!["0xb8"])).await.unwrap();
        db.mark_failed(&job.id, None, "timed out", Some(now() + 5)).await.unwrap();
        assert_eq!(stages(&db, "pending").await, vec!["reorged"]);
        assert_eq!(stages(&db, "cancelled").await, vec!["included"], "the stale notification is not retried");
    }

    #[tokio::test]
    async fn an_event_that_returns_after_a_reorg_is_announced_again() {
        let db = Db::open(":memory:").unwrap();
        db.insert_subscription(sub("s1", vec![Stage::Included])).await.unwrap();
        db.apply_poll("c", poll(vec![(event("e1", 8, "0xb8"), "s1")], vec![])).await.unwrap();
        let job = db.due_deliveries(10).await.unwrap().remove(0);
        db.mark_delivered(&job.id, 200).await.unwrap();

        // Orphaned, then the very same block becomes canonical again.
        db.apply_poll("c", poll(vec![], vec!["0xb8"])).await.unwrap();
        assert_eq!(stages(&db, "pending").await, vec!["reorged"]);
        db.apply_poll("c", poll(vec![(event("e1", 8, "0xb8"), "s1")], vec![])).await.unwrap();
        assert_eq!(stages(&db, "pending").await, vec!["included", "reorged"]);
        assert_eq!(db.list_events(None, None, 10).await.unwrap()[0].status, "included");
    }

    #[tokio::test]
    async fn deleting_a_subscription_removes_its_queue() {
        let db = Db::open(":memory:").unwrap();
        db.insert_subscription(sub("s1", vec![Stage::Included])).await.unwrap();
        db.insert_subscription(sub("s2", vec![Stage::Included])).await.unwrap();
        db.apply_poll("c", poll(vec![(event("e1", 8, "0xb8"), "s1"), (event("e2", 8, "0xb8"), "s2")], vec![])).await.unwrap();
        assert!(db.delete_subscription("s1").await.unwrap());
        let left = db.due_deliveries(10).await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].subscription_id, "s2");
    }
}

#[cfg(test)]
#[path = "migration_test.rs"]
mod migration_test;
