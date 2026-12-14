//! Chain-agnostic data model shared by the core and every adapter.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// A normalized on-chain event. Every adapter, whatever the chain family,
/// reduces what it sees to this shape.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChainEvent {
    /// Deterministic id: the same on-chain occurrence always hashes to the same id,
    /// which is what makes ingestion idempotent.
    pub id: String,
    pub chain: String,
    pub family: String,
    /// `native_transfer`, `token_transfer`, or a family-specific kind such as `log`.
    pub kind: String,
    /// Block height (EVM) or slot (Solana).
    pub block_number: u64,
    /// Present on chains where blocks can be orphaned and are identified by hash.
    pub block_hash: Option<String>,
    pub tx_hash: String,
    /// Unix seconds, when the chain reports it.
    pub timestamp: Option<i64>,
    /// Kind-specific payload.
    pub data: Value,
}

/// Build a deterministic event id from the parts that uniquely identify it.
pub fn event_id(parts: &[&str]) -> String {
    let mut h = Sha256::new();
    for p in parts {
        h.update(p.as_bytes());
        h.update([0x1f]);
    }
    format!("evt_{}", &hex::encode(h.finalize())[..32])
}

/// Lifecycle stage of an event, and the webhook type that announces it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Stage {
    /// Seen in a block, not yet final.
    Included,
    /// Reached the chain's configured finality.
    Confirmed,
    /// Its block was orphaned or the transaction was dropped.
    Reorged,
}

impl Stage {
    pub fn as_str(&self) -> &'static str {
        match self {
            Stage::Included => "included",
            Stage::Confirmed => "confirmed",
            Stage::Reorged => "reorged",
        }
    }

    pub fn parse(s: &str) -> Option<Stage> {
        match s {
            "included" => Some(Stage::Included),
            "confirmed" => Some(Stage::Confirmed),
            "reorged" => Some(Stage::Reorged),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Subscription {
    pub id: String,
    pub name: Option<String>,
    pub chain: String,
    pub kind: String,
    /// Adapter-normalized filter.
    pub filter: Value,
    pub webhook_url: String,
    /// HMAC signing secret. Only returned by the API when the subscription is created.
    #[serde(skip_serializing)]
    pub secret: String,
    /// Stages the subscriber wants (`included` and/or `confirmed`).
    /// `reorged` is always sent for anything already announced.
    pub deliver_on: Vec<Stage>,
    /// `active` or `paused`.
    pub status: String,
    pub created_at: i64,
}

/// An event plus the subscriptions it matched.
#[derive(Debug, Clone)]
pub struct Matched {
    pub event: ChainEvent,
    pub subscription_ids: Vec<String>,
}

/// What an adapter returns from one poll.
#[derive(Debug, Clone, Default)]
pub struct PollOutput {
    /// Newly seen events (stage: included).
    pub events: Vec<Matched>,
    /// Hashes of blocks that were canonical in an earlier poll and no longer are.
    pub orphaned_blocks: Vec<String>,
    /// Current chain head.
    pub head: u64,
    /// Height through which the current poll has finished scanning, when known.
    pub last_processed: Option<u64>,
    /// Everything at or below this height is final.
    pub final_height: u64,
    /// Opaque adapter state, persisted atomically with the events.
    pub cursor: Value,
    /// True when the adapter is behind and should be polled again immediately.
    pub more: bool,
}

/// An adapter's ruling on an event that has reached the final height.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Final,
    Pending,
    Dropped,
}

pub fn now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

pub fn random_id(prefix: &str) -> String {
    use rand::RngCore;
    let mut b = [0u8; 12];
    rand::thread_rng().fill_bytes(&mut b);
    format!("{prefix}_{}", hex::encode(b))
}

pub fn random_secret(prefix: &str) -> String {
    use rand::RngCore;
    let mut b = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut b);
    format!("{prefix}_{}", hex::encode(b))
}
