//! EVM adapter. One implementation covers every EVM chain: Ethereum, Base,
//! Arbitrum, Polygon, BNB Chain, and anything else that answers `eth_getLogs`.
//!
//! Subscription kinds:
//!   - `token_transfer`  { token?, from?, to? }      ERC-20 transfers
//!   - `native_transfer` { from?, to? }              top-level ETH/native value transfers
//!   - `log`             { address?, event?, topics? } any contract event, optionally decoded
//!
//! Reorgs: the hashes of the most recent `reorg_depth` blocks are kept in the
//! cursor. Each poll re-checks the tip; on a mismatch the adapter walks back
//! to the common ancestor, reports the orphaned blocks, and rescans.

pub mod abi;

use crate::adapter::ChainAdapter;
use crate::config::ChainConfig;
use crate::model::{ChainEvent, Matched, PollOutput, Subscription, event_id};
use crate::rpc::{LogRangeLimit, RpcClient};
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

pub const TRANSFER_TOPIC: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

/// Blocks fetched per poll when full transaction lists are needed.
const FULL_BLOCK_BATCH: u64 = 20;

pub struct EvmAdapter {
    chain: String,
    rpc: RpcClient,
    confirmations: u64,
    reorg_depth: u64,
    max_block_range: u64,
    log_range: AtomicU64,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Cursor {
    /// Next block height to scan.
    next: u64,
    /// (height, hash) of recently scanned blocks, oldest first.
    recent: Vec<(u64, String)>,
}

#[derive(Debug, Clone)]
enum Filter {
    Log { addresses: Vec<String>, topics: Vec<Option<Vec<String>>>, event: Option<(String, abi::EventSig)> },
    Token { token: Option<String>, from: Option<String>, to: Option<String> },
    Native { from: Option<String>, to: Option<String> },
}

/// The `eth_getLogs` shape of a filter, also used for local matching.
#[derive(Debug, Clone)]
struct LogQuery {
    addresses: Vec<String>,
    topics: Vec<Option<Vec<String>>>,
    exact_topics: Option<usize>,
}

#[derive(Debug, Clone)]
struct Log {
    address: String,
    topics: Vec<String>,
    data: String,
    block_number: u64,
    block_hash: String,
    tx_hash: String,
    log_index: u64,
    timestamp: Option<i64>,
}

#[derive(Debug, Clone)]
struct Tx {
    hash: String,
    from: String,
    to: Option<String>,
    value: String,
}

#[derive(Debug, Clone)]
struct Block {
    number: u64,
    hash: String,
    parent_hash: String,
    timestamp: Option<i64>,
    txs: Vec<Tx>,
}

fn parse_address(s: &str) -> Result<String> {
    let s = s.trim().to_lowercase();
    let body = s.strip_prefix("0x").ok_or_else(|| anyhow!("address {s:?} must start with 0x"))?;
    if body.len() != 40 || !body.chars().all(|c| c.is_ascii_hexdigit()) {
        bail!("address {s:?} must be 20 bytes of hex");
    }
    Ok(s)
}

fn parse_topic(s: &str) -> Result<String> {
    let s = s.trim().to_lowercase();
    let body = s.strip_prefix("0x").ok_or_else(|| anyhow!("topic {s:?} must start with 0x"))?;
    if body.len() != 64 || !body.chars().all(|c| c.is_ascii_hexdigit()) {
        bail!("topic {s:?} must be 32 bytes of hex");
    }
    Ok(s)
}

fn opt_address(v: &Value, key: &str) -> Result<Option<String>> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(parse_address(s).with_context(|| format!("in {key:?}"))?)),
        Some(_) => bail!("{key:?} must be an address string"),
    }
}

fn pad_address(addr: &str) -> String {
    format!("0x{}{}", "0".repeat(24), &addr[2..])
}

fn topic_address(topic: &str) -> String {
    format!("0x{}", &topic[topic.len().saturating_sub(40)..])
}

fn parse_filter(kind: &str, v: &Value) -> Result<Filter> {
    if !v.is_object() {
        bail!("filter must be an object");
    }
    match kind {
        "token_transfer" => {
            let (token, from, to) = (opt_address(v, "token")?, opt_address(v, "from")?, opt_address(v, "to")?);
            if token.is_none() && from.is_none() && to.is_none() {
                bail!("token_transfer needs at least one of: token, from, to");
            }
            Ok(Filter::Token { token, from, to })
        }
        "native_transfer" => {
            let (from, to) = (opt_address(v, "from")?, opt_address(v, "to")?);
            if from.is_none() && to.is_none() {
                bail!("native_transfer needs at least one of: from, to");
            }
            Ok(Filter::Native { from, to })
        }
        "log" => {
            let addresses = match v.get("address") {
                None | Some(Value::Null) => vec![],
                Some(Value::String(s)) => vec![parse_address(s)?],
                Some(Value::Array(a)) => {
                    a.iter().map(|x| x.as_str().ok_or_else(|| anyhow!("address entries must be strings")).and_then(parse_address)).collect::<Result<_>>()?
                }
                Some(_) => bail!("\"address\" must be a string or an array of strings"),
            };
            let event = match v.get("event") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some((s.trim().to_string(), abi::parse_event(s)?)),
                Some(_) => bail!("\"event\" must be a signature string"),
            };
            let mut topics: Vec<Option<Vec<String>>> = match v.get("topics") {
                None | Some(Value::Null) => vec![],
                Some(Value::Array(a)) => a
                    .iter()
                    .map(|t| match t {
                        Value::Null => Ok(None),
                        Value::String(s) => Ok(Some(vec![parse_topic(s)?])),
                        Value::Array(or) => Ok(Some(
                            or.iter()
                                .map(|x| x.as_str().ok_or_else(|| anyhow!("topic entries must be strings")).and_then(parse_topic))
                                .collect::<Result<_>>()?,
                        )),
                        _ => bail!("each topic must be null, a string, or an array of strings"),
                    })
                    .collect::<Result<_>>()?,
                Some(_) => bail!("\"topics\" must be an array"),
            };
            if topics.len() > 4 {
                bail!("a log has at most 4 topics");
            }
            if let Some((_, sig)) = &event {
                if topics.is_empty() {
                    topics.push(None);
                }
                if topics[0].is_none() {
                    topics[0] = Some(vec![sig.topic0.clone()]);
                }
            }
            while matches!(topics.last(), Some(None)) {
                topics.pop();
            }
            if addresses.is_empty() && topics.is_empty() {
                bail!("a log filter needs at least an address, an event, or topics");
            }
            Ok(Filter::Log { addresses, topics, event })
        }
        other => bail!("unknown kind {other:?} for an EVM chain (use token_transfer, native_transfer or log)"),
    }
}

fn topics_json(topics: &[Option<Vec<String>>]) -> Value {
    Value::Array(topics.iter().map(|t| t.as_ref().map(|v| json!(v)).unwrap_or(Value::Null)).collect())
}

fn normalize(f: &Filter) -> Value {
    let mut m = serde_json::Map::new();
    let mut put = |k: &str, v: &Option<String>| {
        if let Some(v) = v {
            m.insert(k.into(), json!(v));
        }
    };
    match f {
        Filter::Token { token, from, to } => {
            put("token", token);
            put("from", from);
            put("to", to);
        }
        Filter::Native { from, to } => {
            put("from", from);
            put("to", to);
        }
        Filter::Log { addresses, topics, event } => {
            if !addresses.is_empty() {
                m.insert("address".into(), json!(addresses));
            }
            if let Some((raw, _)) = event {
                m.insert("event".into(), json!(raw));
            }
            if !topics.is_empty() {
                m.insert("topics".into(), topics_json(topics));
            }
        }
    }
    Value::Object(m)
}

impl Filter {
    fn log_query(&self) -> Option<LogQuery> {
        match self {
            Filter::Log { addresses, topics, .. } => Some(LogQuery { addresses: addresses.clone(), topics: topics.clone(), exact_topics: None }),
            Filter::Token { token, from, to } => Some(LogQuery {
                addresses: token.iter().cloned().collect(),
                topics: vec![
                    Some(vec![TRANSFER_TOPIC.to_string()]),
                    from.as_deref().map(|a| vec![pad_address(a)]),
                    to.as_deref().map(|a| vec![pad_address(a)]),
                ],
                // ERC-721 emits the same topic0 with four topics; three means fungible.
                exact_topics: Some(3),
            }),
            Filter::Native { .. } => None,
        }
    }
}

impl LogQuery {
    fn matches(&self, log: &Log) -> bool {
        if !self.addresses.is_empty() && !self.addresses.contains(&log.address) {
            return false;
        }
        if self.exact_topics.is_some_and(|n| log.topics.len() != n) {
            return false;
        }
        self.topics.iter().enumerate().all(|(i, want)| match want {
            None => true,
            Some(set) => log.topics.get(i).is_some_and(|t| set.contains(t)),
        })
    }
}

fn hex_u64(v: &Value, key: &str) -> Result<u64> {
    v.get(key).and_then(|x| x.as_str()).and_then(abi::quantity_u64).ok_or_else(|| anyhow!("missing or invalid {key:?} in RPC response"))
}

fn lower_str(v: &Value, key: &str) -> Result<String> {
    v.get(key).and_then(|x| x.as_str()).map(|s| s.to_lowercase()).ok_or_else(|| anyhow!("missing {key:?} in RPC response"))
}

fn parse_log(v: &Value) -> Result<Option<Log>> {
    if v.get("removed").and_then(|r| r.as_bool()).unwrap_or(false) {
        return Ok(None);
    }
    Ok(Some(Log {
        address: lower_str(v, "address")?,
        topics: v.get("topics").and_then(|t| t.as_array()).map(|a| a.iter().filter_map(|t| t.as_str().map(|s| s.to_lowercase())).collect()).unwrap_or_default(),
        data: v.get("data").and_then(|d| d.as_str()).unwrap_or("0x").to_string(),
        block_number: hex_u64(v, "blockNumber")?,
        block_hash: lower_str(v, "blockHash")?,
        tx_hash: lower_str(v, "transactionHash")?,
        log_index: hex_u64(v, "logIndex")?,
        timestamp: v.get("blockTimestamp").and_then(|x| x.as_str()).and_then(abi::quantity_u64).map(|t| t as i64),
    }))
}

fn parse_block(v: &Value) -> Result<Block> {
    let txs = v
        .get("transactions")
        .and_then(|t| t.as_array())
        .map(|a| {
            a.iter()
                .filter(|t| t.is_object())
                .filter_map(|t| {
                    Some(Tx {
                        hash: t.get("hash")?.as_str()?.to_lowercase(),
                        from: t.get("from")?.as_str()?.to_lowercase(),
                        to: t.get("to").and_then(|x| x.as_str()).map(|s| s.to_lowercase()),
                        value: t.get("value").and_then(|x| x.as_str()).unwrap_or("0x0").to_string(),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(Block {
        number: hex_u64(v, "number")?,
        hash: lower_str(v, "hash")?,
        parent_hash: lower_str(v, "parentHash")?,
        timestamp: v.get("timestamp").and_then(|x| x.as_str()).and_then(abi::quantity_u64).map(|t| t as i64),
        txs,
    })
}

impl EvmAdapter {
    pub fn new(chain: &str, rpc: RpcClient, confirmations: u64, reorg_depth: u64, max_block_range: u64) -> Self {
        let confirmations = confirmations.max(1);
        Self {
            chain: chain.to_string(),
            rpc,
            confirmations,
            // The tracked window must outlast the confirmation window,
            // or an event could go final without its block being watched.
            reorg_depth: reorg_depth.max(confirmations + 8),
            max_block_range: max_block_range.max(1),
            log_range: AtomicU64::new(max_block_range.max(1)),
        }
    }

    pub fn from_config(cfg: &ChainConfig) -> Result<Self> {
        Ok(Self::new(
            &cfg.id,
            RpcClient::new(cfg.rpc_urls.clone())?,
            cfg.opt_u64("confirmations").unwrap_or(12),
            cfg.opt_u64("reorg_depth").unwrap_or(64),
            cfg.opt_u64("max_block_range").unwrap_or(100),
        ))
    }

    async fn head(&self) -> Result<u64> {
        let v = self.rpc.call("eth_blockNumber", json!([])).await?;
        v.as_str().and_then(abi::quantity_u64).ok_or_else(|| anyhow!("eth_blockNumber returned {v}"))
    }

    async fn block(&self, height: u64, full: bool) -> Result<Option<Block>> {
        let v = self.rpc.call("eth_getBlockByNumber", json!([format!("0x{height:x}"), full])).await?;
        if v.is_null() { Ok(None) } else { parse_block(&v).map(Some) }
    }

    /// Fetch logs for a block range. Queries with addresses are merged into one
    /// call; address-less queries (e.g. "any token sent to X") go out on their own.
    /// The result is a superset; callers match each log against each query.
    async fn fetch_logs(&self, from: u64, to: u64, queries: &[LogQuery]) -> Result<Vec<Log>> {
        let mut calls: Vec<Value> = vec![];
        let with_addr: Vec<&LogQuery> = queries.iter().filter(|q| !q.addresses.is_empty()).collect();
        let base = |extra: Value| {
            let mut p = json!({"fromBlock": format!("0x{from:x}"), "toBlock": format!("0x{to:x}")});
            p.as_object_mut().unwrap().extend(extra.as_object().cloned().unwrap_or_default());
            p
        };
        if !with_addr.is_empty() {
            let addresses: Vec<&String> = with_addr.iter().flat_map(|q| q.addresses.iter()).collect::<HashSet<_>>().into_iter().collect();
            let mut extra = json!({"address": addresses});
            if with_addr.iter().all(|q| matches!(q.topics.first(), Some(Some(_)))) {
                let topic0: Vec<&String> = with_addr.iter().flat_map(|q| q.topics[0].iter().flatten()).collect::<HashSet<_>>().into_iter().collect();
                extra["topics"] = json!([topic0]);
            }
            calls.push(base(extra));
        }
        for q in queries.iter().filter(|q| q.addresses.is_empty()) {
            let mut topics = q.topics.clone();
            while matches!(topics.last(), Some(None)) {
                topics.pop();
            }
            calls.push(base(json!({"topics": topics_json(&topics)})));
        }
        let mut seen = HashSet::new();
        let mut logs = vec![];
        for params in calls {
            let v = self.rpc.call("eth_getLogs", json!([params])).await?;
            for raw in v.as_array().ok_or_else(|| anyhow!("eth_getLogs returned a non-array"))? {
                if let Some(log) = parse_log(raw)?
                    && seen.insert((log.block_hash.clone(), log.log_index))
                {
                    logs.push(log);
                }
            }
        }
        logs.sort_by_key(|l| (l.block_number, l.log_index));
        Ok(logs)
    }

    #[allow(clippy::too_many_arguments)]
    fn base_event(&self, kind: &str, id_parts: &[&str], block_number: u64, block_hash: &str, tx_hash: &str, timestamp: Option<i64>, data: Value) -> ChainEvent {
        let mut parts = vec![self.chain.as_str(), kind, block_hash, tx_hash];
        parts.extend_from_slice(id_parts);
        ChainEvent {
            id: event_id(&parts),
            chain: self.chain.clone(),
            family: "evm".into(),
            kind: kind.into(),
            block_number,
            block_hash: Some(block_hash.to_string()),
            tx_hash: tx_hash.to_string(),
            timestamp,
            data,
        }
    }

    /// Turn a log into the event a given filter would produce, if it matches.
    fn log_event(&self, f: &Filter, log: &Log, timestamp: Option<i64>) -> Option<ChainEvent> {
        if !f.log_query()?.matches(log) {
            return None;
        }
        let idx = log.log_index.to_string();
        match f {
            Filter::Token { .. } => {
                let amount = abi::unhex(&log.data).filter(|d| d.len() >= 32).map(|d| abi::uint_to_dec(&d[..32]))?;
                let data = json!({
                    "token": log.address,
                    "from": topic_address(&log.topics[1]),
                    "to": topic_address(&log.topics[2]),
                    "amount": amount,
                    "log_index": log.log_index,
                });
                Some(self.base_event("token_transfer", &[&idx], log.block_number, &log.block_hash, &log.tx_hash, timestamp, data))
            }
            Filter::Log { event, .. } => {
                let decoded = event.as_ref().and_then(|(_, sig)| abi::decode(sig, &log.topics, &log.data));
                let data = json!({
                    "address": log.address,
                    "topics": log.topics,
                    "data": log.data,
                    "log_index": log.log_index,
                    "decoded": decoded,
                });
                // Subscriptions decoding with different signatures get distinct events.
                let sig = event.as_ref().map(|(_, s)| s.canonical.as_str()).unwrap_or("");
                Some(self.base_event("log", &[&idx, sig], log.block_number, &log.block_hash, &log.tx_hash, timestamp, data))
            }
            Filter::Native { .. } => None,
        }
    }
}

#[async_trait]
impl ChainAdapter for EvmAdapter {
    fn family(&self) -> &'static str {
        "evm"
    }

    fn rpc_error_counts(&self) -> Vec<u64> {
        self.rpc.error_counts()
    }

    fn kinds(&self) -> &'static [&'static str] {
        &["token_transfer", "native_transfer", "log"]
    }

    fn validate(&self, kind: &str, filter: &Value) -> Result<Value> {
        Ok(normalize(&parse_filter(kind, filter)?))
    }

    async fn poll(&self, cursor: Option<Value>, subs: &[Subscription]) -> Result<PollOutput> {
        let head = self.head().await?;
        let final_height = (head + 1).saturating_sub(self.confirmations);
        let mut cur: Cursor = match cursor {
            Some(v) => serde_json::from_value(v).context("corrupt evm cursor")?,
            // First run: start with the next block to be produced.
            None => Cursor { next: head + 1, recent: vec![] },
        };

        let filters: Vec<(&str, Filter)> = subs
            .iter()
            .filter_map(|s| match parse_filter(&s.kind, &s.filter) {
                Ok(f) => Some((s.id.as_str(), f)),
                Err(e) => {
                    tracing::warn!(subscription = %s.id, error = %e, "skipping subscription with invalid filter");
                    None
                }
            })
            .collect();

        let finish = |cur: Cursor, events: Vec<Matched>, orphaned: Vec<String>, more: bool| -> Result<PollOutput> {
            let last_processed = Some(cur.next.saturating_sub(1).min(head));
            Ok(PollOutput { events, orphaned_blocks: orphaned, head, last_processed, final_height, cursor: serde_json::to_value(cur)?, more })
        };

        // 1. Reorg check: is the newest block we scanned still canonical?
        let mut orphaned = vec![];
        while let Some((h, hash)) = cur.recent.last().cloned() {
            let canon = self.block(h, false).await?.ok_or_else(|| anyhow!("node has no block {h} yet (lagging endpoint?)"))?;
            if canon.hash == hash {
                break;
            }
            orphaned.push(hash);
            cur.recent.pop();
            cur.next = h;
        }
        if !orphaned.is_empty() {
            tracing::warn!(chain = %self.chain, depth = orphaned.len(), rescan_from = cur.next, "reorg detected");
        }

        // 2. Nothing subscribed: stay at the head. Subscriptions receive events
        //    from the moment they are created.
        if filters.is_empty() {
            cur.next = cur.next.max(head + 1);
            cur.recent.clear();
            return finish(cur, vec![], orphaned, false);
        }
        if cur.next > head {
            return finish(cur, vec![], orphaned, false);
        }

        // 3. Fetch the next range.
        let need_full = filters.iter().any(|(_, f)| matches!(f, Filter::Native { .. }));
        let queries: Vec<LogQuery> = filters.iter().filter_map(|(_, f)| f.log_query()).collect();
        let range = if need_full { self.max_block_range.min(FULL_BLOCK_BATCH) } else { self.max_block_range };
        let mut width = range.min(head - cur.next + 1);
        if !queries.is_empty() {
            width = width.min(self.log_range.load(Ordering::Relaxed));
        }
        let (to, logs) = loop {
            let to = cur.next + width - 1;
            if queries.is_empty() {
                break (to, Vec::new());
            }
            match self.fetch_logs(cur.next, to, &queries).await {
                Ok(logs) => {
                    let learned = self.log_range.load(Ordering::Relaxed);
                    if width == learned {
                        let next = width.saturating_add((width / 8).max(1));
                        self.log_range.store(next.min(self.max_block_range), Ordering::Relaxed);
                    }
                    break (to, logs);
                }
                Err(e) if e.is::<LogRangeLimit>() && width > 1 => {
                    width /= 2;
                    self.log_range.store(width, Ordering::Relaxed);
                }
                Err(e) => return Err(e),
            }
        };
        // Only blocks close enough to the head to be reorged need their hashes tracked.
        let track_from = cur.next.max((head + 1).saturating_sub(self.reorg_depth));
        let fetch_from = if need_full { cur.next } else { track_from };

        let blocks: Vec<Block> = futures::stream::iter(fetch_from..=to)
            .map(|h| async move { self.block(h, need_full).await?.ok_or_else(|| anyhow!("block {h} not available yet")) })
            .buffered(8)
            .try_collect()
            .await?;

        let mut prev = cur.recent.last().cloned();
        for b in blocks.iter().filter(|b| b.number >= track_from) {
            if let Some((ph, phash)) = &prev
                && ph + 1 == b.number
                && &b.parent_hash != phash
            {
                bail!("chain reorganized while scanning block {}; retrying", b.number);
            }
            prev = Some((b.number, b.hash.clone()));
        }
        let by_height: HashMap<u64, &Block> = blocks.iter().map(|b| (b.number, b)).collect();

        // 4. Build events. Keyed by event id so several subscriptions share one event.
        let mut found: BTreeMap<(u64, u64, String), Matched> = BTreeMap::new();
        let mut add = |order: (u64, u64), event: ChainEvent, sub: &str| {
            let m = found.entry((order.0, order.1, event.id.clone())).or_insert_with(|| Matched { event, subscription_ids: vec![] });
            if !m.subscription_ids.iter().any(|s| s == sub) {
                m.subscription_ids.push(sub.to_string());
            }
        };

        for log in logs {
            if log.block_number < cur.next || log.block_number > to {
                continue;
            }
            let block = by_height.get(&log.block_number);
            if block.is_some_and(|b| b.hash != log.block_hash) {
                bail!("log from a non-canonical block at height {}; retrying", log.block_number);
            }
            let ts = block.and_then(|b| b.timestamp).or(log.timestamp);
            for (sub, f) in &filters {
                if let Some(ev) = self.log_event(f, &log, ts) {
                    add((log.block_number, log.log_index), ev, sub);
                }
            }
        }

        if need_full {
            for b in &blocks {
                for (i, tx) in b.txs.iter().enumerate() {
                    let Some(value) = abi::unhex(&tx.value).filter(|v| v.iter().any(|x| *x != 0)) else { continue };
                    for (sub, f) in &filters {
                        let Filter::Native { from, to } = f else { continue };
                        let from_ok = from.as_ref().is_none_or(|a| *a == tx.from);
                        let to_ok = to.as_ref().is_none_or(|a| tx.to.as_ref() == Some(a));
                        if from_ok && to_ok {
                            let data = json!({"from": tx.from, "to": tx.to, "amount": abi::uint_to_dec(&value)});
                            let ev = self.base_event("native_transfer", &[], b.number, &b.hash, &tx.hash, b.timestamp, data);
                            // Order transactions ahead of logs within a block.
                            add((b.number, i as u64), ev, sub);
                        }
                    }
                }
            }
        }

        // 5. Advance.
        for b in blocks.iter().filter(|b| b.number >= track_from) {
            if cur.recent.last().is_some_and(|(h, _)| h + 1 != b.number) {
                cur.recent.clear();
            }
            cur.recent.push((b.number, b.hash.clone()));
        }
        let excess = cur.recent.len().saturating_sub(self.reorg_depth as usize);
        cur.recent.drain(..excess);
        cur.next = to + 1;

        finish(cur, found.into_values().collect(), orphaned, to < head)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_and_normalizes_filters() {
        let f = parse_filter("token_transfer", &json!({"to": "0xDAC17F958D2ee523a2206206994597C13D831ec7"})).unwrap();
        assert_eq!(normalize(&f), json!({"to": "0xdac17f958d2ee523a2206206994597c13d831ec7"}));
        assert!(parse_filter("token_transfer", &json!({})).is_err());
        assert!(parse_filter("native_transfer", &json!({"to": "0x1234"})).is_err());
        assert!(parse_filter("log", &json!({})).is_err());
        assert!(parse_filter("nft_mint", &json!({"to": "0xdac17f958d2ee523a2206206994597c13d831ec7"})).is_err());

        let f = parse_filter("log", &json!({"address": "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48", "event": "Approval(address indexed owner, address indexed spender, uint256 value)"})).unwrap();
        let n = normalize(&f);
        assert_eq!(n["address"][0], "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48");
        assert_eq!(n["topics"][0][0], "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925");
        // Normalized output must itself be a valid filter.
        assert!(parse_filter("log", &n).is_ok());
    }

    #[test]
    fn token_filter_ignores_nfts_and_other_recipients() {
        let me = "0x00000000000000000000000000000000000000aa";
        let q = Filter::Token { token: None, from: None, to: Some(me.into()) }.log_query().unwrap();
        let mut log = Log {
            address: "0x00000000000000000000000000000000000000cc".into(),
            topics: vec![TRANSFER_TOPIC.into(), pad_address("0x00000000000000000000000000000000000000bb"), pad_address(me)],
            data: "0x".into(),
            block_number: 1,
            block_hash: "0x01".into(),
            tx_hash: "0x02".into(),
            log_index: 0,
            timestamp: None,
        };
        assert!(q.matches(&log));
        log.topics.push(pad_address(me)); // ERC-721: tokenId is a fourth topic
        assert!(!q.matches(&log));
        log.topics.truncate(3);
        log.topics[2] = pad_address("0x00000000000000000000000000000000000000dd");
        assert!(!q.matches(&log));
    }
}
