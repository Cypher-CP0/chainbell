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
use tokio::sync::Notify;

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
struct Chain(Arc<Mutex<Vec<MockBlock>>>, Arc<Mutex<LogCap>>);

#[derive(Default)]
struct LogCap {
    width: Option<usize>,
    attempted: Vec<usize>,
    pause_next: Option<Arc<PollGate>>,
}

#[derive(Default)]
struct PollGate {
    entered: Notify,
    release: Notify,
}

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
    if req["method"] == "eth_getLogs" {
        let gate = chain.1.lock().unwrap().pause_next.take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
    }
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
            let mut cap = chain.1.lock().unwrap();
            let width = to - from + 1;
            cap.attempted.push(width);
            if cap.width.is_some_and(|limit| width > limit) {
                return Json(json!({"jsonrpc": "2.0", "id": req["id"], "error": {"code": -32005, "message": "block range limit exceeded"}}));
            }
            json!(c.iter().skip(from).take(to - from + 1).flat_map(|b| b.logs.iter()).filter(|l| log_matches(f, l)).cloned().collect::<Vec<_>>())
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

#[tokio::test]
async fn catches_up_through_provider_range_caps_and_exposes_metrics() {
    let (chain, adapter, h, receiver, hook) = setup().await;
    chain.1.lock().unwrap().width = Some(5);
    h.subscribe(json!({
        "chain": "testnet", "kind": "token_transfer", "filter": {"to": ME},
        "webhook_url": hook, "secret": "whsec_test_secret_0123456789", "deliver_on": ["included"],
    }))
    .await;
    tick(&h.db, "testnet", adapter.as_ref()).await.unwrap();

    for _ in 0..27 {
        let height = chain.mine("c");
        chain.add_transfer(height, &format!("0xtx{height}"), ME, height);
    }
    assert!(tick(&h.db, "testnet", adapter.as_ref()).await.unwrap());
    let scrape = || async {
        let response = h.http.get(format!("{}/metrics", h.api)).send().await.unwrap().error_for_status().unwrap();
        assert_eq!(response.headers()["content-type"], "text/plain; version=0.0.4; charset=utf-8");
        response.text().await.unwrap()
    };
    let metrics = scrape().await;
    assert!(metrics.contains("chainbell_chain_head_height{chain=\"testnet\"} 127\n"));
    assert!(metrics.contains("chainbell_chain_last_processed_height{chain=\"testnet\"} 103\n"));
    assert!(metrics.contains("chainbell_chain_lag_blocks{chain=\"testnet\"} 24\n"));

    let mut caught_up = false;
    for _ in 0..27 {
        if !tick(&h.db, "testnet", adapter.as_ref()).await.unwrap() {
            caught_up = true;
            break;
        }
    }
    assert!(caught_up);
    assert_eq!(h.deliverer.drain_once().await.unwrap(), 27);
    let mut heights: Vec<_> = receiver.bodies().iter().map(|v| v["event"]["block_number"].as_u64().unwrap()).collect();
    heights.sort_unstable();
    assert_eq!(heights, (101..=127).collect::<Vec<_>>());
    assert_eq!(&chain.1.lock().unwrap().attempted[..5], &[27, 13, 6, 3, 4]);

    let metrics = scrape().await;
    for expected in [
        "chainbell_chain_lag_blocks{chain=\"testnet\"} 0\n",
        "chainbell_events_ingested_total{chain=\"testnet\"} 27\n",
        "chainbell_deliveries{status=\"delivered\"} 27\n",
        "chainbell_deliveries{status=\"dead\"} 0\n",
        "chainbell_delivery_latency_seconds_bucket{le=\"+Inf\"} 27\n",
        "chainbell_delivery_latency_seconds_count 27\n",
    ] {
        assert!(metrics.contains(expected), "missing {expected:?} in {metrics}");
    }
    let rpc_errors = |endpoint| {
        let sample = format!("chainbell_rpc_errors_total{{chain=\"testnet\",endpoint=\"{endpoint}\"}} ");
        metrics.lines().find_map(|line| line.strip_prefix(&sample)).unwrap().parse::<u64>().unwrap()
    };
    assert!(rpc_errors(0) > 0);
    assert!(rpc_errors(1) >= 3);
}

#[tokio::test]
async fn restarts_after_process_kill_mid_poll_without_missing_or_repeating_events() {
    use std::net::TcpListener;
    use std::process::{Child, Command, Stdio};
    use std::time::Duration;

    struct Process(Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    struct TestDir(std::path::PathBuf);
    impl Drop for TestDir {
        fn drop(&mut self) {
            for name in ["test.toml", "chainbell.db", "chainbell.db-shm", "chainbell.db-wal"] {
                let _ = std::fs::remove_file(self.0.join(name));
            }
            let _ = std::fs::remove_dir(&self.0);
        }
    }

    let chain = Chain::default();
    chain.mine("start");
    let node = common::serve(Router::new().route("/", post(rpc)).with_state(chain.clone())).await;
    let (receiver, hook) = Receiver::start().await;
    let secret = "crash-test-webhook-signing-secret";
    receiver.set_secret(secret);

    let dir = TestDir(std::env::temp_dir().join(chainbell::model::random_id("chainbell-restart")));
    std::fs::create_dir(&dir.0).unwrap();
    let config = dir.0.join("test.toml");
    std::fs::write(
        &config,
        format!(
            r#"
[[chains]]
id = "testnet"
family = "evm"
rpc_urls = ["{node}"]
poll_interval_ms = 200
"#
        ),
    )
    .unwrap();
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = reservation.local_addr().unwrap();
    drop(reservation);
    let launch = || {
        Process(
            Command::new(env!("CARGO_BIN_EXE_chainbell"))
                .env("CHAINBELL_CONFIG", &config)
                .env("CHAINBELL_DB", dir.0.join("chainbell.db"))
                .env("CHAINBELL_BIND", addr.to_string())
                .env("CHAINBELL_API_KEY", common::API_KEY)
                .env("CHAINBELL_ENCRYPTION_KEY", "ab".repeat(32))
                .env("ALLOW_PRIVATE_WEBHOOKS", "true")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap(),
        )
    };
    let http = reqwest::Client::builder().timeout(Duration::from_secs(2)).build().unwrap();
    let get = |path: &str| http.get(format!("http://{addr}{path}")).bearer_auth(common::API_KEY);
    let mut process = launch();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(process.0.try_wait().unwrap().is_none(), "chainbell exited before its first poll");
            if let Ok(response) = get("/v1/chains").send().await
                && response.json::<Value>().await.is_ok_and(|data| data["chains"][0]["head"] == 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("chainbell did not baseline the chain");

    let created = http
        .post(format!("http://{addr}/v1/subscriptions"))
        .bearer_auth(common::API_KEY)
        .json(&json!({
            "chain": "testnet", "kind": "token_transfer", "filter": {"to": ME},
            "webhook_url": hook, "secret": secret, "deliver_on": ["included"],
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let id = created["id"].as_str().unwrap();
    let deliveries = format!("/v1/deliveries?subscription_id={id}&status=delivered");
    let wait_delivered = |expected: usize| {
        let request = get(&deliveries);
        async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Ok(response) = request.try_clone().unwrap().send().await
                        && response
                            .json::<Value>()
                            .await
                            .ok()
                            .as_ref()
                            .and_then(|data| data["deliveries"].as_array())
                            .is_some_and(|rows| rows.len() == expected)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("missing committed webhook deliveries");
        }
    };
    let first = chain.mine("stable");
    chain.add_transfer(first, "0xfirst", ME, 1);
    wait_delivered(1).await;

    let gate = Arc::new(PollGate::default());
    chain.1.lock().unwrap().pause_next = Some(gate.clone());
    for n in 2..=3 {
        let height = chain.mine("stable");
        chain.add_transfer(height, &format!("0xtx{n}"), ME, n);
    }
    tokio::time::timeout(Duration::from_secs(10), gate.entered.notified()).await.expect("chainbell did not begin the next poll");
    process.0.kill().unwrap();
    process.0.wait().unwrap();
    gate.release.notify_one();

    let _restarted = launch();
    wait_delivered(3).await;
    let response = get("/v1/events").send().await.unwrap().json::<Value>().await.unwrap();
    assert_eq!(response["events"].as_array().unwrap().len(), 3);
    let mut blocks: Vec<_> = receiver.bodies().iter().map(|body| body["event"]["block_number"].as_u64().unwrap()).collect();
    blocks.sort_unstable();
    assert_eq!(blocks, [1, 2, 3]);
    assert_eq!(receiver.bad_signatures(), 0);
}

#[tokio::test]
#[ignore = "local performance benchmark"]
async fn benchmark_evm_catch_up_and_webhook_latency() {
    use std::time::Instant;

    const CATCH_UP_BLOCKS: u64 = 10_000;
    const BATCHES: u64 = 40;
    const EVENTS_PER_BATCH: u64 = 25;
    let chain = Chain::default();
    chain.mine("a");
    let node = common::serve(Router::new().route("/", post(rpc)).with_state(chain.clone())).await;
    let adapter: Arc<dyn ChainAdapter> = Arc::new(EvmAdapter::new("bench", RpcClient::new(vec![node]).unwrap(), 12, 64, 100));
    let h = Harness::start(vec![("bench", adapter.clone())]).await;
    let (receiver, hook) = Receiver::start().await;
    let secret = "benchmark-webhook-signing-secret";
    receiver.set_secret(secret);
    h.subscribe(json!({
        "chain": "bench", "kind": "token_transfer", "filter": {"to": ME},
        "webhook_url": hook, "secret": secret, "deliver_on": ["included"],
    }))
    .await;
    tick(&h.db, "bench", adapter.as_ref()).await.unwrap();

    // One subscribed transfer per 100 blocks while catching up.
    for block in 1..=CATCH_UP_BLOCKS {
        chain.mine("a");
        if block % 100 == 0 {
            chain.add_transfer(block, &format!("0xtx{block}"), ME, block);
        }
    }
    let start = Instant::now();
    while tick(&h.db, "bench", adapter.as_ref()).await.unwrap() {}
    let catch_up = start.elapsed();
    assert_eq!(h.db.cursor("bench").await.unwrap().unwrap()["next"], CATCH_UP_BLOCKS + 1);
    assert_eq!(h.deliverer.drain_once().await.unwrap() as u64, CATCH_UP_BLOCKS / 100);

    // Measure from the start of each poll until the signed webhook arrives.
    let mut latencies = Vec::with_capacity((BATCHES * EVENTS_PER_BATCH) as usize);
    let sustained = Instant::now();
    for _ in 0..BATCHES {
        for _ in 0..EVENTS_PER_BATCH {
            let block = chain.mine("a");
            chain.add_transfer(block, &format!("0xtx{block}"), ME, block);
        }
        let before = receiver.0.lock().unwrap().received_at.len();
        let poll_started = Instant::now();
        assert!(!tick(&h.db, "bench", adapter.as_ref()).await.unwrap());
        assert_eq!(h.deliverer.drain_once().await.unwrap() as u64, EVENTS_PER_BATCH);
        latencies.extend(receiver.0.lock().unwrap().received_at[before..].iter().map(|time| time.duration_since(poll_started)));
    }
    let sustained_time = sustained.elapsed();
    assert_eq!(receiver.bad_signatures(), 0);
    assert_eq!(latencies.len() as u64, BATCHES * EVENTS_PER_BATCH);
    latencies.sort_unstable();
    let percentile_ms = |percentile: usize| latencies[(latencies.len() * percentile).div_ceil(100) - 1].as_secs_f64() * 1000.0;
    println!(
        "{}",
        json!({
            "storage": "in-memory SQLite with a mock EVM node and local HTTP receiver",
            "catch_up_blocks": CATCH_UP_BLOCKS,
            "catch_up_seconds": catch_up.as_secs_f64(),
            "signed_deliveries": latencies.len(),
            "events_per_second": latencies.len() as f64 / sustained_time.as_secs_f64(),
            "poll_to_webhook_p50_ms": percentile_ms(50),
            "poll_to_webhook_p99_ms": percentile_ms(99),
            "peak_harness_rss_bytes": benchmark_peak_rss(),
        })
    );
}

fn benchmark_peak_rss() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let kb = status.lines().find_map(|line| line.strip_prefix("VmHWM:"))?.split_whitespace().next()?.parse::<u64>().ok()?;
        Some(kb * 1024)
    }
    #[cfg(target_os = "windows")]
    {
        let output = std::process::Command::new("powershell.exe")
            .args(["-NoProfile", "-NonInteractive", "-Command", &format!("(Get-Process -Id {}).PeakWorkingSet64", std::process::id())])
            .output()
            .ok()?;
        std::str::from_utf8(&output.stdout).ok()?.trim().parse().ok()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    None
}
