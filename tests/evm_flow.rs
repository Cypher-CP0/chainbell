//! End-to-end: a mock EVM JSON-RPC node, the real adapter, engine, database,
//! API and delivery worker, and a webhook receiver that checks signatures.

mod common;

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use chainbell::adapter::ChainAdapter;
use chainbell::adapter::evm::{EvmAdapter, TRANSFER_TOPIC};
use chainbell::engine::tick;
use chainbell::rpc::RpcClient;
use common::{Harness, Receiver};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

const ME: &str = "0x00000000000000000000000000000000000000aa";
const OTHER: &str = "0x00000000000000000000000000000000000000bb";
const SENDER: &str = "0x00000000000000000000000000000000000000cc";
const TOKEN: &str = "0x00000000000000000000000000000000000000f0";

fn pad(addr: &str) -> String {
    format!("0x{}{}", "0".repeat(24), &addr[2..])
}

#[derive(Clone, Default)]
struct MockBlock {
    hash: String,
    parent: String,
    logs: Vec<Value>,
    txs: Vec<Value>,
}

/// A tiny canonical chain, indexed by height, that tests can mine and reorg.
#[derive(Clone, Default)]
struct Chain(Arc<Mutex<Vec<MockBlock>>>);

impl Chain {
    /// Append a block. `salt` makes the hash differ between forks.
    fn mine(&self, salt: &str) -> u64 {
        let mut c = self.0.lock().unwrap();
        let n = c.len();
        let parent = c.last().map(|b| b.hash.clone()).unwrap_or_else(|| format!("0x{:064x}", 0));
        c.push(MockBlock { hash: format!("0x{:0>64}", format!("{n:x}{salt}")), parent, ..Default::default() });
        n as u64
    }

    /// Drop every block above `height`, as a reorg would.
    fn rewind_to(&self, height: u64) {
        self.0.lock().unwrap().truncate(height as usize + 1);
    }

    fn add_log(&self, height: u64, tx: &str, address: &str, topics: Vec<String>, data: &str) {
        let mut c = self.0.lock().unwrap();
        let b = &mut c[height as usize];
        let log = json!({
            "address": address, "topics": topics, "data": data,
            "blockNumber": format!("0x{height:x}"), "blockHash": b.hash,
            "transactionHash": tx, "logIndex": format!("0x{:x}", b.logs.len()), "removed": false,
        });
        b.logs.push(log);
    }

    fn add_transfer(&self, height: u64, tx: &str, to: &str, amount: u64) {
        self.add_log(height, tx, TOKEN, vec![TRANSFER_TOPIC.into(), pad(SENDER), pad(to)], &format!("0x{amount:064x}"));
    }

    fn add_native(&self, height: u64, tx: &str, to: &str, wei: u64) {
        let mut c = self.0.lock().unwrap();
        c[height as usize].txs.push(json!({"hash": tx, "from": SENDER, "to": to, "value": format!("0x{wei:x}")}));
    }
}

fn topic_ok(want: &Value, got: Option<&Value>) -> bool {
    match want {
        Value::Null => true,
        Value::String(_) => got == Some(want),
        Value::Array(any) => got.is_some_and(|g| any.contains(g)),
        _ => false,
    }
}

/// eth_getLogs filter semantics, so the adapter's queries are really exercised.
fn log_matches(filter: &Value, log: &Value) -> bool {
    let addr_ok = match &filter["address"] {
        Value::Null => true,
        Value::String(a) => log["address"] == *a,
        Value::Array(a) => a.contains(&log["address"]),
        _ => false,
    };
    let topics_ok = filter["topics"].as_array().is_none_or(|ts| ts.iter().enumerate().all(|(i, t)| topic_ok(t, log["topics"].get(i))));
    addr_ok && topics_ok
}

async fn rpc(State(chain): State<Chain>, Json(req): Json<Value>) -> Json<Value> {
    let c = chain.0.lock().unwrap();
    let num = |v: &Value| u64::from_str_radix(v.as_str().unwrap().trim_start_matches("0x"), 16).unwrap();
    let result = match req["method"].as_str().unwrap() {
        "eth_blockNumber" => json!(format!("0x{:x}", c.len() - 1)),
        "eth_getBlockByNumber" => {
            let h = num(&req["params"][0]) as usize;
            match c.get(h) {
                None => Value::Null,
                Some(b) => {
                    let full = req["params"][1].as_bool().unwrap_or(false);
                    let txs: Vec<Value> = if full { b.txs.clone() } else { b.txs.iter().map(|t| t["hash"].clone()).collect() };
                    json!({"number": format!("0x{h:x}"), "hash": b.hash, "parentHash": b.parent, "timestamp": format!("0x{:x}", 1_700_000_000 + h), "transactions": txs})
                }
            }
        }
        "eth_getLogs" => {
            let f = &req["params"][0];
            let (from, to) = (num(&f["fromBlock"]) as usize, num(&f["toBlock"]) as usize);
            json!(
                c.iter()
                    .enumerate()
                    .filter(|(h, _)| *h >= from && *h <= to)
                    .flat_map(|(_, b)| b.logs.iter())
                    .filter(|l| log_matches(f, l))
                    .cloned()
                    .collect::<Vec<_>>()
            )
        }
        other => return Json(json!({"jsonrpc": "2.0", "id": req["id"], "error": {"code": -32601, "message": format!("no {other}")}})),
    };
    Json(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}))
}

async fn setup() -> (Chain, Arc<dyn ChainAdapter>, Harness, Receiver, String) {
    let chain = Chain::default();
    for _ in 0..=100 {
        chain.mine("");
    }
    let node = common::serve(Router::new().route("/", post(rpc)).with_state(chain.clone())).await;
    // A dead endpoint first, to exercise failover on every call until it is demoted.
    let rpc = RpcClient::new(vec!["http://127.0.0.1:1".into(), node]).unwrap();
    let adapter: Arc<dyn ChainAdapter> = Arc::new(EvmAdapter::new("testnet", rpc, 3, 16, 100));
    let harness = Harness::start(vec![("testnet", adapter.clone())]).await;
    let (receiver, hook) = Receiver::start().await;
    receiver.set_secret("whsec_test_secret_0123456789");
    (chain, adapter, harness, receiver, hook)
}

#[tokio::test]
async fn transfers_reorgs_and_confirmations() {
    let (chain, adapter, h, receiver, hook) = setup().await;
    let secret = "whsec_test_secret_0123456789";

    let token_sub = h.subscribe(json!({"chain": "testnet", "kind": "token_transfer", "filter": {"to": ME}, "webhook_url": hook, "secret": secret, "deliver_on": ["included", "confirmed"]})).await;
    let log_sub = h
        .subscribe(json!({"chain": "testnet", "kind": "log", "webhook_url": hook, "secret": secret,
            "filter": {"address": TOKEN, "event": "Transfer(address indexed from, address indexed to, uint256 value)"}}))
        .await;
    let native_sub = h.subscribe(json!({"chain": "testnet", "kind": "native_transfer", "filter": {"to": ME}, "webhook_url": hook, "secret": secret, "deliver_on": ["included", "confirmed"]})).await;

    // First tick only records where the chain is.
    tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();
    assert_eq!(h.deliverer.drain_once().await.unwrap(), 0);

    // Block 101: a transfer to me, one to someone else, an NFT-shaped transfer, and some ETH.
    let b = chain.mine("a");
    chain.add_transfer(b, "0xt1", ME, 1_000_000);
    chain.add_transfer(b, "0xt2", OTHER, 5);
    chain.add_log(b, "0xt3", TOKEN, vec![TRANSFER_TOPIC.into(), pad(SENDER), pad(ME), pad(ME)], "0x");
    chain.add_native(b, "0xn1", ME, 1_000_000_000_000_000_000);
    chain.add_native(b, "0xn2", OTHER, 7);
    tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();

    let mut got = receiver.summary();
    got.sort();
    assert_eq!(
        got,
        vec![
            ("event.included".to_string(), "native_transfer".to_string(), native_sub.clone()),
            ("event.included".to_string(), "token_transfer".to_string(), token_sub.clone()),
        ],
        "only the two opted-in subscriptions hear about unconfirmed events"
    );
    let first = receiver.bodies().into_iter().find(|b| b["event"]["kind"] == "token_transfer").unwrap();
    assert_eq!(first["event"]["data"]["amount"], "1000000");
    assert_eq!(first["event"]["data"]["to"], ME);
    assert_eq!(first["event"]["block_number"], 101);
    assert_eq!(first["event"]["timestamp"], 1_700_000_101);
    let first_event_id = first["event"]["id"].as_str().unwrap().to_string();

    // Polling again changes nothing: ingestion is idempotent.
    tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();
    assert_eq!(h.deliverer.drain_once().await.unwrap(), 0);

    // Reorg: block 101 is replaced. The token transfer lands in 102 instead; the ETH transfer is gone.
    chain.rewind_to(100);
    chain.mine("b");
    let b2 = chain.mine("b");
    chain.add_transfer(b2, "0xt1", ME, 1_000_000);
    tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();

    let after_reorg: Vec<_> = receiver.summary().into_iter().skip(2).collect();
    assert_eq!(after_reorg.iter().filter(|(t, k, s)| t == "event.reorged" && k == "token_transfer" && s == &token_sub).count(), 1);
    assert_eq!(after_reorg.iter().filter(|(t, k, s)| t == "event.reorged" && k == "native_transfer" && s == &native_sub).count(), 1);
    assert_eq!(after_reorg.iter().filter(|(t, k, s)| t == "event.included" && k == "token_transfer" && s == &token_sub).count(), 1);
    assert_eq!(after_reorg.len(), 3);
    let reorged = receiver.bodies().into_iter().find(|b| b["type"] == "event.reorged" && b["event"]["kind"] == "token_transfer").unwrap();
    assert_eq!(reorged["event"]["id"], first_event_id.as_str(), "the retraction names the event it retracts");

    // Two more blocks give 102 its three confirmations.
    chain.mine("b");
    chain.mine("b");
    tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();

    let confirmed: Vec<Value> = receiver.bodies().into_iter().filter(|b| b["type"] == "event.confirmed").collect();
    assert_eq!(confirmed.len(), 2, "one for the token subscription, one for the log subscription");
    let tok = confirmed.iter().find(|b| b["subscription_id"] == token_sub.as_str()).unwrap();
    assert_eq!(tok["event"]["block_number"], 102);
    assert_ne!(tok["event"]["id"], first_event_id.as_str(), "re-inclusion in another block is a new event");
    let log = confirmed.iter().find(|b| b["subscription_id"] == log_sub.as_str()).unwrap();
    assert_eq!(log["event"]["kind"], "log");
    assert_eq!(log["event"]["data"]["decoded"]["args"]["value"], "1000000");
    assert_eq!(log["event"]["data"]["decoded"]["args"]["to"], ME);

    // Nothing further, however often we poll.
    let before = receiver.bodies().len();
    for _ in 0..3 {
        tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();
        h.deliverer.drain_once().await.unwrap();
    }
    assert_eq!(receiver.bodies().len(), before);
    assert_eq!(receiver.bad_signatures(), 0);

    // The API reflects all of it.
    let (_, events) = h.get("/v1/events?chain=testnet").await;
    let statuses: Vec<&str> = events["events"].as_array().unwrap().iter().map(|e| e["status"].as_str().unwrap()).collect();
    assert_eq!(statuses.iter().filter(|s| **s == "confirmed").count(), 2);
    // Orphaned block 101 held: the token transfer to me, the ETH transfer, and three
    // Transfer logs on the token contract (the log subscription matches all of them).
    assert_eq!(statuses.iter().filter(|s| **s == "reorged").count(), 5);
    let (_, chains) = h.get("/v1/chains").await;
    assert_eq!(chains["chains"][0]["head"], 104);
    assert_eq!(chains["chains"][0]["final_height"], 102);
    assert!(chains["chains"][0]["last_error"].is_null());
}

#[tokio::test]
async fn failed_deliveries_are_retried_and_replayable() {
    let (chain, adapter, h, receiver, hook) = setup().await;
    let sub = h.subscribe(json!({"chain": "testnet", "kind": "token_transfer", "filter": {"token": TOKEN}, "webhook_url": hook, "secret": "whsec_test_secret_0123456789", "deliver_on": ["included"]})).await;
    tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();

    let b = chain.mine("a");
    chain.add_transfer(b, "0xt1", OTHER, 42);
    receiver.fail_next(1);
    tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();
    assert!(receiver.bodies().is_empty());

    let (_, d) = h.get(&format!("/v1/deliveries?subscription_id={sub}")).await;
    let delivery = &d["deliveries"][0];
    assert_eq!(delivery["status"], "pending");
    assert_eq!(delivery["attempts"], 1);
    assert_eq!(delivery["last_status"], 500);
    assert!(delivery["next_attempt_at"].as_i64().unwrap() > chainbell::model::now(), "backed off into the future");

    // Not due yet, so a drain sends nothing; a manual retry makes it due now.
    assert_eq!(h.deliverer.drain_once().await.unwrap(), 0);
    let (status, _) = h.post(&format!("/v1/deliveries/{}/retry", delivery["id"].as_str().unwrap()), json!({})).await;
    assert_eq!(status, 200);
    h.deliverer.drain_once().await.unwrap();
    let bodies = receiver.bodies();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["id"], delivery["id"], "the delivery id is stable across retries, so receivers can dedupe");

    let (_, d) = h.get(&format!("/v1/deliveries?subscription_id={sub}&status=delivered")).await;
    assert_eq!(d["deliveries"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn api_rejects_bad_input_and_missing_auth() {
    let (_chain, _adapter, h, receiver, hook) = setup().await;

    let unauth = h.http.get(format!("{}/v1/subscriptions", h.api)).send().await.unwrap();
    assert_eq!(unauth.status(), 401);
    let wrong = h.http.get(format!("{}/v1/subscriptions", h.api)).bearer_auth("nope").send().await.unwrap();
    assert_eq!(wrong.status(), 401);
    assert_eq!(h.http.get(format!("{}/healthz", h.api)).send().await.unwrap().status(), 200);

    for (body, why) in [
        (json!({"chain": "nope", "kind": "token_transfer", "filter": {"to": ME}, "webhook_url": hook}), "unknown chain"),
        (json!({"chain": "testnet", "kind": "token_transfer", "filter": {}, "webhook_url": hook}), "empty filter"),
        (json!({"chain": "testnet", "kind": "token_transfer", "filter": {"to": "0x12"}, "webhook_url": hook}), "bad address"),
        (json!({"chain": "testnet", "kind": "token_transfer", "filter": {"to": ME}, "webhook_url": "ftp://x"}), "bad url"),
        (json!({"chain": "testnet", "kind": "token_transfer", "filter": {"to": ME}, "webhook_url": hook, "deliver_on": ["reorged"]}), "bad stage"),
        (json!({"chain": "testnet", "kind": "address_activity", "filter": {"address": ME}, "webhook_url": hook}), "solana kind on evm"),
    ] {
        let (status, v) = h.post("/v1/subscriptions", body).await;
        assert_eq!(status, 400, "{why}: {v}");
        assert!(v["error"].is_string());
    }

    // A generated secret is returned exactly once, and the ping is signed with it.
    let (status, created) = h.post("/v1/subscriptions", json!({"chain": "testnet", "kind": "token_transfer", "filter": {"to": ME}, "webhook_url": hook})).await;
    assert_eq!(status, 201);
    let secret = created["secret"].as_str().unwrap();
    assert!(secret.starts_with("whsec_"));
    let id = created["id"].as_str().unwrap();
    let (_, fetched) = h.get(&format!("/v1/subscriptions/{id}")).await;
    assert!(fetched.get("secret").is_none());
    assert_eq!(fetched["deliver_on"], json!(["confirmed"]));

    receiver.set_secret(secret);
    let (_, ping) = h.post(&format!("/v1/subscriptions/{id}/test"), json!({})).await;
    assert_eq!(ping["delivered"], true, "{ping}");
    assert_eq!(receiver.bodies()[0]["type"], "ping");

    let r = h.http.delete(format!("{}/v1/subscriptions/{id}", h.api)).bearer_auth(common::API_KEY).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(h.get(&format!("/v1/subscriptions/{id}")).await.0, 404);
}

#[tokio::test]
async fn catches_up_after_downtime_without_missing_or_repeating() {
    let (chain, adapter, h, receiver, hook) = setup().await;
    h.subscribe(json!({"chain": "testnet", "kind": "token_transfer", "filter": {"to": ME}, "webhook_url": hook, "secret": "whsec_test_secret_0123456789", "deliver_on": ["included", "confirmed"]})).await;
    tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();

    // 350 blocks pass while chainbell is not running, with transfers scattered through them:
    // far behind the head (scanned by range only), and inside the reorg-tracked window.
    let mut expected = vec![];
    for i in 0..350u64 {
        let b = chain.mine("");
        if [3, 120, 121, 249, 340, 349].contains(&i) {
            chain.add_transfer(b, &format!("0xt{i}"), ME, i);
            expected.push(b);
        }
    }

    // The adapter scans 100 blocks per poll and asks to be polled again until it is level.
    let mut polls = 0;
    while tick(&h.db, "testnet", adapter.as_ref()).await.unwrap() {
        polls += 1;
        assert!(polls < 10, "should converge in a handful of polls");
    }
    assert_eq!(polls, 3);
    h.deliverer.drain_once().await.unwrap();

    let bodies = receiver.bodies();
    let blocks_of = |ty: &str| -> Vec<u64> {
        let mut v: Vec<u64> = bodies.iter().filter(|b| b["type"] == ty).map(|b| b["event"]["block_number"].as_u64().unwrap()).collect();
        v.sort();
        v
    };
    assert_eq!(blocks_of("event.included"), expected);
    // Head is 450 with 3 confirmations: everything up to 448 is final; the transfer in 450 is not yet.
    assert_eq!(blocks_of("event.confirmed"), expected[..5].to_vec());

    // Restarting from the stored cursor replays nothing.
    tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();
    assert_eq!(h.deliverer.drain_once().await.unwrap(), 0);
}
