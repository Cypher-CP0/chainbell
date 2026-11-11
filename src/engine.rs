//! The per-chain ingestion loop. Identical for every chain family.

use crate::adapter::ChainAdapter;
use crate::db::Db;
use anyhow::Result;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// One step for one chain: poll the adapter, persist the result atomically,
/// then settle anything that has reached finality.
/// Returns true if the adapter is behind and wants to be polled again at once.
pub async fn tick(db: &Db, chain: &str, adapter: &dyn ChainAdapter) -> Result<bool> {
    let subs = db.subscriptions(Some(chain.to_string()), true).await?;
    let cursor = db.cursor(chain).await?;
    let out = adapter.poll(cursor, &subs).await?;
    let (more, final_height) = (out.more, out.final_height);

    let stats = db.apply_poll(chain, out).await?;
    if stats.new_events > 0 || stats.reorged > 0 {
        tracing::info!(%chain, new = stats.new_events, reorged = stats.reorged, "ingested");
    }

    let pending = db.pending_events(chain, final_height, 500).await?;
    if !pending.is_empty() {
        let verdicts = adapter.settle(&pending, final_height).await?;
        let stats = db.apply_verdicts(verdicts).await?;
        if stats.confirmed > 0 || stats.reorged > 0 {
            tracing::info!(%chain, confirmed = stats.confirmed, dropped = stats.reorged, "settled");
        }
    }
    Ok(more)
}

/// Run a chain until shutdown. Errors never kill the loop: they are logged,
/// surfaced on `GET /v1/chains`, and retried with backoff.
pub async fn run_chain(db: Db, chain: String, adapter: Arc<dyn ChainAdapter>, poll_interval: Duration, mut shutdown: watch::Receiver<bool>) {
    let mut failures: u32 = 0;
    loop {
        let wait = match tick(&db, &chain, adapter.as_ref()).await {
            Ok(more) => {
                failures = 0;
                if more { Duration::from_millis(50) } else { poll_interval }
            }
            Err(e) => {
                failures += 1;
                let msg = format!("{e:#}");
                tracing::warn!(%chain, error = %msg, "poll failed");
                db.set_chain_error(&chain, &msg).await.ok();
                // 1x, 2x, 4x ... capped at one minute.
                (poll_interval * 2u32.pow(failures.min(5) - 1)).min(Duration::from_secs(60))
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = shutdown.changed() => {}
        }
        if *shutdown.borrow() {
            return;
        }
    }
}
