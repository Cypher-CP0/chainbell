use crate::secrets::Secrets;
use crate::webhook::host_key;
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

const LATEST: i64 = 3;
const KEY_CHECK: &str = "webhook_encryption_key_check";
const CLEANUP: &str = "webhook_plaintext_cleanup";

fn version(conn: &Connection) -> rusqlite::Result<i64> {
    let exists: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='schema_version' AND type='table')", [], |row| row.get(0))?;
    if exists { Ok(conn.query_row("SELECT MAX(version) FROM schema_version", [], |row| row.get::<_, Option<i64>>(0))?.unwrap_or(0)) } else { Ok(0) }
}

pub(crate) fn migrate(conn: &mut Connection, secrets: &Secrets) -> Result<()> {
    if version(conn)? < LATEST {
        // Rewrite legacy plaintext pages in place and discard any old WAL.
        conn.pragma_update(None, "journal_mode", "DELETE").context("switching journal mode for migrations")?;
        conn.pragma_update(None, "secure_delete", true)?;
    }

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current = version(&tx)?;
    ensure!(current <= LATEST, "database schema {current} is newer than supported schema {LATEST}");
    tx.execute_batch("CREATE TABLE IF NOT EXISTS schema_version(version INTEGER PRIMARY KEY);")?;
    for number in current + 1..=LATEST {
        match number {
            1 => tx.execute_batch(include_str!("migrations/001_initial.sql"))?,
            2 => delivery_hosts(&tx)?,
            3 => encrypt_secrets(&tx, secrets)?,
            _ => unreachable!(),
        }
        tx.execute("INSERT INTO schema_version(version) VALUES(?1)", [number])?;
    }

    let check: Vec<u8> = tx.query_row("SELECT value FROM meta WHERE key=?1", [KEY_CHECK], |r| r.get(0))?;
    let key_message = "CHAINBELL_ENCRYPTION_KEY does not match this database";
    ensure!(secrets.open(KEY_CHECK, check).context(key_message)? == KEY_CHECK, key_message);
    let cleanup: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM meta WHERE key=?1)", [CLEANUP], |r| r.get(0))?;
    tx.commit()?;
    if cleanup {
        // A v0.1 database may have retained older plaintext in free pages.
        // Keep the marker until the rebuild succeeds so startup can retry it.
        conn.pragma_update(None, "journal_mode", "DELETE")?;
        conn.execute_batch("VACUUM")?;
        conn.execute("DELETE FROM meta WHERE key=?1", [CLEANUP])?;
    }
    if current < LATEST {
        tracing::info!(from = current, to = LATEST, "database schema migration complete");
    }
    Ok(())
}

fn delivery_hosts(tx: &Transaction<'_>) -> Result<()> {
    tx.execute_batch(include_str!("migrations/002_delivery_hosts.sql"))?;
    let subscriptions = tx
        .prepare("SELECT id, webhook_url FROM subscriptions")?
        .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, url) in subscriptions {
        // Preserve records with legacy URLs that fail current validation.
        let host = host_key(&url).unwrap_or_default();
        tx.execute("UPDATE subscriptions SET webhook_host=?2 WHERE id=?1", params![id, host])?;
    }
    Ok(())
}

fn encrypt_secrets(tx: &Transaction<'_>, secrets: &Secrets) -> Result<()> {
    let subscriptions = tx
        .prepare("SELECT id, secret FROM subscriptions")?
        .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // v0.1 databases can hold deleted records even when no subscriptions remain.
    tx.execute("INSERT INTO meta(key,value) VALUES(?1,'pending')", [CLEANUP])?;
    for (id, secret) in subscriptions {
        tx.execute("UPDATE subscriptions SET secret=?2 WHERE id=?1", params![id, secrets.seal(&id, &secret)?])?;
    }
    let existing: Option<Vec<u8>> = tx.query_row("SELECT value FROM meta WHERE key=?1", [KEY_CHECK], |r| r.get(0)).optional()?;
    ensure!(existing.is_none(), "unexpected encryption key record before migration");
    tx.execute("INSERT INTO meta(key,value) VALUES(?1,?2)", params![KEY_CHECK, secrets.seal(KEY_CHECK, KEY_CHECK)?])?;
    Ok(())
}
