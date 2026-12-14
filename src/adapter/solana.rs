//! Solana adapter.
//!
//! Subscription kinds:
//!   - `token_transfer`   { token?, from?, to? }  SPL / Token-2022 balance changes for a wallet
//!   - `native_transfer`  { from?, to? }          SOL balance changes for an address
//!   - `address_activity` { address }             every transaction that mentions an address
//!
//! Scanning every Solana block is far too heavy for public RPC endpoints, so
//! this adapter follows addresses instead: `getSignaturesForAddress` per
//! watched address, then `getTransaction` for each new signature. Transfers
//! are derived from the pre/post balance tables in the transaction metadata,
//! which is correct whatever program moved the funds (plain transfer, swap,
//! payment contract...).
//!
//! Finality: with `commitment = "confirmed"` events are announced as
//! `included` within about a second and promoted to `confirmed` once the
//! transaction's own status is `finalized`. A transaction that vanishes from
//! the ledger is reported as `reorged`.

use crate::adapter::ChainAdapter;
use crate::config::ChainConfig;
use crate::model::{ChainEvent, Matched, PollOutput, Subscription, Verdict, event_id};
use crate::rpc::RpcClient;
use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const TOKEN_PROGRAM: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const TOKEN_2022_PROGRAM: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";

const PAGE: usize = 1000;
const MAX_PAGES: usize = 5;
/// Transactions fetched per address per poll; the rest wait for the next poll.
const MAX_TX_PER_ADDRESS: usize = 100;
const TOKEN_ACCOUNT_TTL: Duration = Duration::from_secs(60);
/// Slots past finality before an unknown transaction is considered dropped (~2 minutes).
const DROP_GRACE_SLOTS: u64 = 300;

pub struct SolanaAdapter {
    chain: String,
    rpc: RpcClient,
    commitment: String,
    /// (owner, mint-or-*) -> token accounts, refreshed every minute.
    token_accounts: Mutex<HashMap<String, (Instant, Vec<String>)>>,
    token_account_ttl: Duration,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Cursor {
    /// Per watched address: the newest signature already processed and its slot.
    /// A missing entry means the address still needs a baseline.
    #[serde(default)]
    watch: BTreeMap<String, Option<(String, u64)>>,
    /// Owner keys whose token accounts have been listed at least once, so that
    /// accounts appearing later are known to be new and read from their start.
    #[serde(default)]
    seeded: BTreeSet<String>,
}

#[derive(Debug, Clone)]
enum Filter {
    Native { from: Option<String>, to: Option<String> },
    Token { token: Option<String>, from: Option<String>, to: Option<String> },
    Activity { address: String },
}

fn parse_pubkey(s: &str) -> Result<String> {
    let s = s.trim();
    let bytes = bs58::decode(s).into_vec().map_err(|_| anyhow!("{s:?} is not valid base58"))?;
    if bytes.len() != 32 {
        bail!("{s:?} is not a 32-byte Solana address");
    }
    Ok(s.to_string())
}

fn opt_pubkey(v: &Value, key: &str) -> Result<Option<String>> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(parse_pubkey(s).with_context(|| format!("in {key:?}"))?)),
        Some(_) => bail!("{key:?} must be an address string"),
    }
}

fn parse_filter(kind: &str, v: &Value) -> Result<Filter> {
    if !v.is_object() {
        bail!("filter must be an object");
    }
    match kind {
        "native_transfer" => {
            let (from, to) = (opt_pubkey(v, "from")?, opt_pubkey(v, "to")?);
            if from.is_none() && to.is_none() {
                bail!("native_transfer needs at least one of: from, to");
            }
            Ok(Filter::Native { from, to })
        }
        "token_transfer" => {
            let (token, from, to) = (opt_pubkey(v, "token")?, opt_pubkey(v, "from")?, opt_pubkey(v, "to")?);
            if from.is_none() && to.is_none() {
                bail!("on Solana, token_transfer needs a wallet in \"from\" or \"to\" (a mint alone cannot be followed efficiently)");
            }
            Ok(Filter::Token { token, from, to })
        }
        "address_activity" => {
            let address = opt_pubkey(v, "address")?.ok_or_else(|| anyhow!("address_activity needs \"address\""))?;
            Ok(Filter::Activity { address })
        }
        other => bail!("unknown kind {other:?} for a Solana chain (use token_transfer, native_transfer or address_activity)"),
    }
}

fn normalize(f: &Filter) -> Value {
    let mut m = serde_json::Map::new();
    let mut put = |k: &str, v: &Option<String>| {
        if let Some(v) = v {
            m.insert(k.into(), json!(v));
        }
    };
    match f {
        Filter::Native { from, to } => {
            put("from", from);
            put("to", to);
        }
        Filter::Token { token, from, to } => {
            put("token", token);
            put("from", from);
            put("to", to);
        }
        Filter::Activity { address } => put("address", &Some(address.clone())),
    }
    Value::Object(m)
}

fn account_keys(tx: &Value) -> Vec<String> {
    tx["transaction"]["message"]["accountKeys"]
        .as_array()
        .map(|a| a.iter().filter_map(|k| k.as_str().or_else(|| k["pubkey"].as_str()).map(String::from)).collect())
        .unwrap_or_default()
}

fn lamports(meta: &Value, key: &str) -> Vec<i128> {
    meta[key].as_array().map(|a| a.iter().map(|v| v.as_u64().unwrap_or(0) as i128).collect()).unwrap_or_default()
}

/// (owner, mint) -> (raw amount, decimals), summed over the owner's token accounts.
fn token_table(meta: &Value, key: &str) -> BTreeMap<(String, String), (i128, u64)> {
    let mut out: BTreeMap<(String, String), (i128, u64)> = BTreeMap::new();
    for b in meta[key].as_array().into_iter().flatten() {
        let (Some(owner), Some(mint)) = (b["owner"].as_str(), b["mint"].as_str()) else { continue };
        let amount = b["uiTokenAmount"]["amount"].as_str().and_then(|s| s.parse::<i128>().ok()).unwrap_or(0);
        let decimals = b["uiTokenAmount"]["decimals"].as_u64().unwrap_or(0);
        let e = out.entry((owner.to_string(), mint.to_string())).or_insert((0, decimals));
        e.0 += amount;
    }
    out
}

/// The one counterparty on the other side of a balance change, if unambiguous.
fn sole<'a>(mut candidates: impl Iterator<Item = &'a String>) -> Option<&'a String> {
    let first = candidates.next()?;
    candidates.next().is_none().then_some(first)
}

/// Derive every event the given filters produce from one transaction.
/// Pure: all RPC access happens before this point.
fn derive(chain: &str, signature: &str, tx: &Value, filters: &[(&str, Filter)]) -> Vec<Matched> {
    let meta = &tx["meta"];
    let failed = !meta["err"].is_null();
    let slot = tx["slot"].as_u64().unwrap_or(0);
    let timestamp = tx["blockTime"].as_i64();
    let keys = account_keys(tx);
    let fee = meta["fee"].as_u64().unwrap_or(0) as i128;

    let (pre, post) = (lamports(meta, "preBalances"), lamports(meta, "postBalances"));
    let sol_delta: BTreeMap<&String, i128> = keys.iter().enumerate().filter_map(|(i, k)| Some((k, post.get(i)? - pre.get(i)?))).collect();

    let (tpre, tpost) = (token_table(meta, "preTokenBalances"), token_table(meta, "postTokenBalances"));
    let mut token_delta: BTreeMap<(String, String), (i128, u64)> = BTreeMap::new();
    for (k, (amount, decimals)) in &tpost {
        token_delta.insert(k.clone(), (amount - tpre.get(k).map(|p| p.0).unwrap_or(0), *decimals));
    }
    for (k, (amount, decimals)) in &tpre {
        token_delta.entry(k.clone()).or_insert((-amount, *decimals));
    }

    let mut found: BTreeMap<String, Matched> = BTreeMap::new();
    let mut add = |kind: &str, discriminator: &str, data: Value, sub: &str| {
        let id = event_id(&[chain, kind, signature, discriminator]);
        let m = found.entry(id.clone()).or_insert_with(|| Matched {
            event: ChainEvent {
                id,
                chain: chain.into(),
                family: "solana".into(),
                kind: kind.into(),
                block_number: slot,
                block_hash: None,
                tx_hash: signature.into(),
                timestamp,
                data,
            },
            subscription_ids: vec![],
        });
        if !m.subscription_ids.iter().any(|s| s == sub) {
            m.subscription_ids.push(sub.to_string());
        }
    };

    for (sub, f) in filters {
        match f {
            Filter::Activity { address } => {
                if keys.contains(address) {
                    let data = json!({"address": address, "success": !failed, "fee": fee.to_string(), "accounts": keys, "logs": meta["logMessages"]});
                    add("address_activity", address, data, sub);
                }
            }
            _ if failed => {}
            Filter::Native { from, to } => {
                // What the sender lost, not counting the network fee if it paid it.
                let spent = |a: &String| {
                    let d = sol_delta.get(a).copied().unwrap_or(0);
                    -d - if keys.first() == Some(a) { fee } else { 0 }
                };
                let received = |a: &String| sol_delta.get(a).copied().unwrap_or(0);
                match (from, to) {
                    (Some(a), Some(b)) => {
                        if spent(a) > 0 && received(b) > 0 {
                            add("native_transfer", &format!("{a}>{b}"), json!({"from": a, "to": b, "amount": received(b).to_string()}), sub);
                        }
                    }
                    (None, Some(b)) => {
                        if received(b) > 0 {
                            let payer = sole(sol_delta.iter().filter(|(k, d)| **k != b && **d < 0).map(|(k, _)| *k));
                            add("native_transfer", &format!(">{b}"), json!({"from": payer, "to": b, "amount": received(b).to_string()}), sub);
                        }
                    }
                    (Some(a), None) => {
                        if spent(a) > 0 {
                            let payee = sole(sol_delta.iter().filter(|(k, d)| **k != a && **d > 0).map(|(k, _)| *k));
                            add("native_transfer", &format!("{a}>"), json!({"from": a, "to": payee, "amount": spent(a).to_string()}), sub);
                        }
                    }
                    (None, None) => {}
                }
            }
            Filter::Token { token, from, to } => {
                let mints: BTreeSet<&String> = token_delta.keys().map(|(_, mint)| mint).filter(|m| token.as_ref().is_none_or(|t| t == *m)).collect();
                for mint in mints {
                    let delta = |owner: &String| token_delta.get(&(owner.clone(), mint.clone())).map(|d| d.0).unwrap_or(0);
                    let decimals = token_delta.iter().find(|((_, m), _)| m == mint).map(|(_, d)| d.1).unwrap_or(0);
                    let others = |me: &String, sign: i128| {
                        sole(token_delta.iter().filter(move |((o, m), d)| m == mint && o != me && d.0 * sign > 0).map(|((o, _), _)| o))
                    };
                    let (sender, receiver, amount, disc) = match (from, to) {
                        (Some(a), Some(b)) if delta(a) < 0 && delta(b) > 0 => (Some(a), Some(b), delta(b), format!("{a}>{b}")),
                        (None, Some(b)) if delta(b) > 0 => (others(b, -1), Some(b), delta(b), format!(">{b}")),
                        (Some(a), None) if delta(a) < 0 => (Some(a), others(a, 1), -delta(a), format!("{a}>")),
                        _ => continue,
                    };
                    let data = json!({"token": mint, "from": sender, "to": receiver, "amount": amount.to_string(), "decimals": decimals});
                    add("token_transfer", &format!("{disc}:{mint}"), data, sub);
                }
            }
        }
    }
    found.into_values().collect()
}

impl SolanaAdapter {
    pub fn new(chain: &str, rpc: RpcClient, commitment: &str) -> Result<Self> {
        if !matches!(commitment, "confirmed" | "finalized") {
            bail!("chain {chain:?}: commitment must be \"confirmed\" or \"finalized\", got {commitment:?}");
        }
        Ok(Self {
            chain: chain.to_string(),
            rpc,
            commitment: commitment.to_string(),
            token_accounts: Mutex::new(HashMap::new()),
            token_account_ttl: TOKEN_ACCOUNT_TTL,
        })
    }

    /// How long a wallet's token-account list is reused before being re-listed.
    pub fn with_token_account_ttl(mut self, ttl: Duration) -> Self {
        self.token_account_ttl = ttl;
        self
    }

    pub fn from_config(cfg: &ChainConfig) -> Result<Self> {
        Self::new(&cfg.id, RpcClient::new(cfg.rpc_urls.clone())?, cfg.opt_str("commitment").unwrap_or("confirmed"))
    }

    async fn slot(&self, commitment: &str) -> Result<u64> {
        let v = self.rpc.call("getSlot", json!([{"commitment": commitment}])).await?;
        v.as_u64().ok_or_else(|| anyhow!("getSlot returned {v}"))
    }

    /// Token accounts a wallet holds, optionally for one mint. Cached briefly.
    async fn token_accounts(&self, owner: &str, mint: Option<&str>) -> Result<Vec<String>> {
        let key = format!("{owner}|{}", mint.unwrap_or("*"));
        if let Some((at, accounts)) = self.token_accounts.lock().unwrap_or_else(|p| p.into_inner()).get(&key)
            && at.elapsed() < self.token_account_ttl
        {
            return Ok(accounts.clone());
        }
        let selectors = match mint {
            Some(m) => vec![json!({"mint": m})],
            None => vec![json!({"programId": TOKEN_PROGRAM}), json!({"programId": TOKEN_2022_PROGRAM})],
        };
        let mut accounts = BTreeSet::new();
        for sel in selectors {
            let v = self.rpc.call("getTokenAccountsByOwner", json!([owner, sel, {"encoding": "jsonParsed", "commitment": self.commitment}])).await?;
            for a in v["value"].as_array().into_iter().flatten() {
                if let Some(pk) = a["pubkey"].as_str() {
                    accounts.insert(pk.to_string());
                }
            }
        }
        let accounts: Vec<String> = accounts.into_iter().collect();
        self.token_accounts.lock().unwrap_or_else(|p| p.into_inner()).insert(key, (Instant::now(), accounts.clone()));
        Ok(accounts)
    }

    /// Signatures for an address newer than `until`, oldest first, with their slots.
    async fn signatures_since(&self, address: &str, until: Option<&str>, limit: usize) -> Result<Vec<(String, u64)>> {
        let mut out: Vec<(String, u64)> = vec![];
        let mut before: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut opts = json!({"limit": limit.min(PAGE), "commitment": self.commitment});
            if let Some(u) = until {
                opts["until"] = json!(u);
            }
            if let Some(b) = &before {
                opts["before"] = json!(b);
            }
            let v = self.rpc.call("getSignaturesForAddress", json!([address, opts])).await?;
            let page: Vec<(String, u64)> = v
                .as_array()
                .ok_or_else(|| anyhow!("getSignaturesForAddress returned a non-array"))?
                .iter()
                .filter_map(|s| Some((s["signature"].as_str()?.to_string(), s["slot"].as_u64().unwrap_or(0))))
                .collect();
            let full = page.len() >= PAGE;
            before = page.last().map(|(sig, _)| sig.clone());
            out.extend(page);
            if !full || out.len() >= limit {
                break;
            }
        }
        out.reverse();
        Ok(out)
    }

    async fn transaction(&self, signature: &str, commitment: &str) -> Result<Option<Value>> {
        let v = self
            .rpc
            .call("getTransaction", json!([signature, {"encoding": "jsonParsed", "commitment": commitment, "maxSupportedTransactionVersion": 0}]))
            .await?;
        Ok((!v.is_null()).then_some(v))
    }
}

#[async_trait]
impl ChainAdapter for SolanaAdapter {
    fn family(&self) -> &'static str {
        "solana"
    }

    fn rpc_error_counts(&self) -> Vec<u64> {
        self.rpc.error_counts()
    }

    fn kinds(&self) -> &'static [&'static str] {
        &["token_transfer", "native_transfer", "address_activity"]
    }

    fn validate(&self, kind: &str, filter: &Value) -> Result<Value> {
        Ok(normalize(&parse_filter(kind, filter)?))
    }

    async fn poll(&self, cursor: Option<Value>, subs: &[Subscription]) -> Result<PollOutput> {
        let old: Cursor = match cursor {
            Some(v) => serde_json::from_value(v).context("corrupt solana cursor")?,
            None => Cursor::default(),
        };
        let final_height = self.slot("finalized").await?;
        let head = if self.commitment == "finalized" { final_height } else { self.slot(&self.commitment).await? };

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

        // 1. Work out which addresses to follow.
        let mut new = Cursor::default();
        let mut watched: BTreeSet<String> = BTreeSet::new();
        for (_, f) in &filters {
            match f {
                Filter::Native { from, to } => watched.extend(from.iter().chain(to.iter()).cloned()),
                Filter::Activity { address } => {
                    watched.insert(address.clone());
                }
                Filter::Token { token, from, to } => {
                    // Incoming SPL transfers name the wallet's token account, not the
                    // wallet, so each of the wallet's token accounts is followed too.
                    for owner in from.iter().chain(to.iter()) {
                        watched.insert(owner.clone());
                        let key = format!("{owner}|{}", token.as_deref().unwrap_or("*"));
                        let seeded_before = old.seeded.contains(&key);
                        for account in self.token_accounts(owner, token.as_deref()).await? {
                            if seeded_before && !old.watch.contains_key(&account) {
                                // Created after we started watching: read it from its first transaction.
                                new.watch.insert(account.clone(), None);
                            }
                            watched.insert(account);
                        }
                        new.seeded.insert(key);
                    }
                }
            }
        }

        // 2. Collect new signatures per address.
        let mut todo: Vec<String> = vec![];
        let mut more = false;
        for address in &watched {
            let known = old.watch.get(address).or_else(|| new.watch.get(address)).cloned();
            match known {
                None => {
                    // Baseline: remember the newest signature and start from there.
                    let newest = self.signatures_since(address, None, 1).await?;
                    new.watch.insert(address.clone(), newest.last().cloned());
                }
                Some(last) => {
                    let mut sigs = self.signatures_since(address, last.as_ref().map(|(sig, _)| sig.as_str()), PAGE * MAX_PAGES).await?;
                    // If the remembered signature has vanished from the ledger, `until` matches
                    // nothing and the node returns old history. Never go back past its slot.
                    if let Some((_, last_slot)) = &last {
                        sigs.retain(|(_, slot)| slot >= last_slot);
                    }
                    if sigs.len() > MAX_TX_PER_ADDRESS {
                        sigs.truncate(MAX_TX_PER_ADDRESS);
                        more = true;
                    }
                    new.watch.insert(address.clone(), sigs.last().cloned().or(last));
                    todo.extend(sigs.into_iter().map(|(sig, _)| sig));
                }
            }
        }
        let mut seen = BTreeSet::new();
        todo.retain(|s| seen.insert(s.clone()));

        // 3. Fetch and interpret each transaction.
        let commitment = self.commitment.as_str();
        let txs: Vec<(String, Value)> = futures::stream::iter(todo)
            .map(|sig| async move {
                let tx = self.transaction(&sig, commitment).await?.ok_or_else(|| anyhow!("transaction {sig} is not available yet; retrying"))?;
                Ok::<_, anyhow::Error>((sig, tx))
            })
            .buffered(4)
            .try_collect()
            .await?;

        let mut events: Vec<Matched> = txs.iter().flat_map(|(sig, tx)| derive(&self.chain, sig, tx, &filters)).collect();
        events.sort_by_key(|m| m.event.block_number);

        let last_processed = (!more).then_some(head);
        Ok(PollOutput { events, orphaned_blocks: vec![], head, last_processed, final_height, cursor: serde_json::to_value(new)?, more })
    }

    async fn settle(&self, pending: &[ChainEvent], final_height: u64) -> Result<Vec<(String, Verdict)>> {
        if self.commitment == "finalized" {
            return Ok(pending.iter().map(|e| (e.id.clone(), Verdict::Final)).collect());
        }
        let sigs: Vec<&str> = pending.iter().map(|e| e.tx_hash.as_str()).collect::<BTreeSet<_>>().into_iter().collect();
        let mut status: HashMap<&str, Verdict> = HashMap::new();
        for chunk in sigs.chunks(256) {
            let v = self.rpc.call("getSignatureStatuses", json!([chunk, {"searchTransactionHistory": true}])).await?;
            let values = v["value"].as_array().ok_or_else(|| anyhow!("getSignatureStatuses returned no value array"))?;
            for (sig, st) in chunk.iter().zip(values) {
                let verdict = if st.is_null() {
                    Verdict::Dropped
                } else if st["confirmationStatus"] == "finalized" {
                    Verdict::Final
                } else {
                    Verdict::Pending
                };
                status.insert(sig, verdict);
            }
        }
        let mut out = vec![];
        for e in pending {
            let mut verdict = status.get(e.tx_hash.as_str()).copied().unwrap_or(Verdict::Pending);
            if verdict == Verdict::Dropped {
                // "Unknown" is only trusted well past finality, and only after a
                // second look: some nodes simply do not keep status history.
                verdict = if e.block_number + DROP_GRACE_SLOTS > final_height {
                    Verdict::Pending
                } else if self.transaction(&e.tx_hash, "finalized").await?.is_some() {
                    Verdict::Final
                } else {
                    Verdict::Dropped
                };
            }
            out.push((e.id.clone(), verdict));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALICE: &str = "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM";
    const BOB: &str = "4Nd1mBQtrMJVYVfKf2PJy9NZUZdTAsp7D4xWLs4gDB4T";
    const USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

    fn tx(err: Value) -> Value {
        json!({
            "slot": 250_000_000u64,
            "blockTime": 1_731_000_000,
            "meta": {
                "err": err,
                "fee": 5000,
                // Alice pays 1 SOL + fee to Bob.
                "preBalances": [3_000_005_000u64, 1_000_000_000u64, 1],
                "postBalances": [2_000_000_000u64, 2_000_000_000u64, 1],
                // Alice sends Bob 25 USDC.
                "preTokenBalances": [
                    {"accountIndex": 3, "mint": USDC, "owner": ALICE, "uiTokenAmount": {"amount": "100000000", "decimals": 6}},
                    {"accountIndex": 4, "mint": USDC, "owner": BOB, "uiTokenAmount": {"amount": "0", "decimals": 6}}
                ],
                "postTokenBalances": [
                    {"accountIndex": 3, "mint": USDC, "owner": ALICE, "uiTokenAmount": {"amount": "75000000", "decimals": 6}},
                    {"accountIndex": 4, "mint": USDC, "owner": BOB, "uiTokenAmount": {"amount": "25000000", "decimals": 6}}
                ],
                "logMessages": ["Program log: hi"]
            },
            "transaction": {"message": {"accountKeys": [
                {"pubkey": ALICE, "signer": true}, {"pubkey": BOB, "signer": false}, {"pubkey": "11111111111111111111111111111111", "signer": false}
            ]}}
        })
    }

    #[test]
    fn validates_filters() {
        assert!(parse_filter("token_transfer", &json!({"to": BOB, "token": USDC})).is_ok());
        assert!(parse_filter("token_transfer", &json!({"token": USDC})).is_err());
        assert!(parse_filter("native_transfer", &json!({"to": "0xdac17f958d2ee523a2206206994597c13d831ec7"})).is_err());
        assert!(parse_filter("address_activity", &json!({})).is_err());
        assert!(parse_filter("log", &json!({"address": BOB})).is_err());
    }

    #[test]
    fn derives_token_and_native_transfers() {
        let filters = vec![
            ("sub_tok", Filter::Token { token: Some(USDC.into()), from: None, to: Some(BOB.into()) }),
            ("sub_sol", Filter::Native { from: None, to: Some(BOB.into()) }),
            ("sub_out", Filter::Native { from: Some(ALICE.into()), to: None }),
            ("sub_act", Filter::Activity { address: ALICE.into() }),
        ];
        let events = derive("solana", "sig1", &tx(Value::Null), &filters);
        let by_sub = |s: &str| events.iter().find(|m| m.subscription_ids.contains(&s.to_string())).unwrap().event.clone();

        let tok = by_sub("sub_tok");
        assert_eq!(tok.kind, "token_transfer");
        assert_eq!(tok.data, json!({"token": USDC, "from": ALICE, "to": BOB, "amount": "25000000", "decimals": 6}));
        assert_eq!(tok.block_number, 250_000_000);

        let sol = by_sub("sub_sol");
        assert_eq!(sol.data, json!({"from": ALICE, "to": BOB, "amount": "1000000000"}));

        // The sender's outflow excludes the 5000-lamport fee it paid.
        assert_eq!(by_sub("sub_out").data["amount"], "1000000000");
        assert_eq!(by_sub("sub_act").data["success"], true);
        assert_eq!(events.len(), 4);
    }

    #[test]
    fn failed_transactions_move_nothing() {
        let filters =
            vec![("sub_tok", Filter::Token { token: None, from: None, to: Some(BOB.into()) }), ("sub_act", Filter::Activity { address: ALICE.into() })];
        let events = derive("solana", "sig1", &tx(json!({"InstructionError": [0, "Custom"]})), &filters);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event.kind, "address_activity");
        assert_eq!(events[0].event.data["success"], false);
    }

    #[test]
    fn same_occurrence_same_id_and_shared_between_subscriptions() {
        let filters = vec![
            ("a", Filter::Token { token: None, from: None, to: Some(BOB.into()) }),
            ("b", Filter::Token { token: Some(USDC.into()), from: None, to: Some(BOB.into()) }),
        ];
        let first = derive("solana", "sig1", &tx(Value::Null), &filters);
        let again = derive("solana", "sig1", &tx(Value::Null), &filters);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].subscription_ids, vec!["a", "b"]);
        assert_eq!(first[0].event.id, again[0].event.id);
        assert_ne!(first[0].event.id, derive("solana", "sig2", &tx(Value::Null), &filters)[0].event.id);
    }

    #[test]
    fn fee_only_spend_is_not_a_transfer() {
        let mut t = tx(Value::Null);
        t["meta"]["preBalances"] = json!([1_000_005_000u64, 5, 1]);
        t["meta"]["postBalances"] = json!([1_000_000_000u64, 5, 1]);
        let filters = vec![("out", Filter::Native { from: Some(ALICE.into()), to: None })];
        assert!(derive("solana", "sig1", &t, &filters).is_empty());
    }
}
