//! The adapter interface: the only thing a new chain family has to implement.
//!
//! The core never looks inside a block. It hands an adapter the opaque cursor
//! it saved last time plus the active subscriptions, and gets back normalized
//! events, any orphaned blocks, and a new cursor. Everything else — storage,
//! dedup, the included/confirmed/reorged lifecycle, signing, retries — is shared.

pub mod evm;
pub mod solana;

use crate::config::ChainConfig;
use crate::model::{ChainEvent, PollOutput, Subscription, Verdict};
use anyhow::{Result, bail};
use async_trait::async_trait;
use serde_json::Value;
use std::sync::Arc;

#[async_trait]
pub trait ChainAdapter: Send + Sync + 'static {
    /// Family name, e.g. `evm`.
    fn family(&self) -> &'static str;

    /// RPC errors by zero-based endpoint index, in configured order.
    fn rpc_error_counts(&self) -> Vec<u64> {
        Vec::new()
    }

    /// Subscription kinds this family understands.
    fn kinds(&self) -> &'static [&'static str];

    /// Check a subscription filter and return it in normalized form
    /// (lowercased addresses, defaults filled in). Called once at creation.
    fn validate(&self, kind: &str, filter: &Value) -> Result<Value>;

    /// Advance from `cursor` (None on first run) and report what happened.
    /// Must be safe to repeat: if the core fails to persist the output, the
    /// same cursor is passed again and the same event ids must come back.
    async fn poll(&self, cursor: Option<Value>, subs: &[Subscription]) -> Result<PollOutput>;

    /// Rule on events that sit at or below the final height.
    ///
    /// The default trusts the height, which is right for chains where the
    /// adapter reports orphaned blocks itself. Chains without block-hash
    /// tracking (Solana) override this to check each transaction's status.
    async fn settle(&self, pending: &[ChainEvent], _final_height: u64) -> Result<Vec<(String, Verdict)>> {
        Ok(pending.iter().map(|e| (e.id.clone(), Verdict::Final)).collect())
    }
}

/// Build the adapter for a configured chain. Adding a family means adding an arm here.
pub fn build(cfg: &ChainConfig) -> Result<Arc<dyn ChainAdapter>> {
    match cfg.family.as_str() {
        "evm" => Ok(Arc::new(evm::EvmAdapter::from_config(cfg)?)),
        "solana" => Ok(Arc::new(solana::SolanaAdapter::from_config(cfg)?)),
        other => bail!("chain {:?}: unknown family {:?} (supported: evm, solana). See docs/ADAPTERS.md to add one.", cfg.id, other),
    }
}
