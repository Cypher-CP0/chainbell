//! End-to-end against a mock Solana JSON-RPC node: baseline, an incoming SPL
//! transfer that only names the token account, finalization, a token account
//! created after the subscription, and a transaction that gets dropped.

mod common;

use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use chainbell::adapter::ChainAdapter;
use chainbell::adapter::solana::SolanaAdapter;
use chainbell::engine::tick;
use chainbell::rpc::RpcClient;
use common::{Harness, Receiver};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const ALICE: &str = "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM";
const BOB: &str = "4Nd1mBQtrMJVYVfKf2PJy9NZUZdTAsp7D4xWLs4gDB4T";
const USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const BONK: &str = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263";
const BOB_USDC_ACCOUNT: &str = "7UX2i7SucgLMQcfZ75s3VXmZZY4YRUyJN9X1RgfMoDUi";
const BOB_BONK_ACCOUNT: &str = "5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9";

#[derive(Default)]
struct Ledger {
    slot: u64,
    finalized_slot: u64,
    /// address -> signatures, oldest first
    history: BTreeMap<String, Vec<String>>,
    txs: BTreeMap<String, Value>,
    /// signature -> confirmationStatus
    status: BTreeMap<String, String>,
    token_accounts: Vec<(String, String, String)>, // (owner, mint, account)
}

#[derive(Clone, Default)]
struct Node(Arc<Mutex<Ledger>>);

impl Node {
    /// Land a token transfer to Bob that mentions only `touched` addresses.
    fn transfer(&self, sig: &str, mint: &str, amount: u64, touched: &[&str]) {
        let mut l = self.0.lock().unwrap();
        l.slot += 10;
        let slot = l.slot;
        for a in touched {
            l.history.entry(a.to_string()).or_default().push(sig.to_string());
        }
        l.status.insert(sig.into(), "confirmed".into());
        l.txs.insert(
            sig.into(),
            json!({
                "slot": slot, "blockTime": 1_731_000_000 + slot,
                "meta": {
                    "err": null, "fee": 5000, "preBalances": [10, 10], "postBalances": [10, 10], "logMessages": [],
                    "preTokenBalances": [{"accountIndex": 1, "mint": mint, "owner": ALICE, "uiTokenAmount": {"amount": amount.to_string(), "decimals": 6}}],
                    "postTokenBalances": [
                        {"accountIndex": 1, "mint": mint, "owner": ALICE, "uiTokenAmount": {"amount": "0", "decimals": 6}},
                        {"accountIndex": 2, "mint": mint, "owner": BOB, "uiTokenAmount": {"amount": amount.to_string(), "decimals": 6}}
                    ]
                },
                "transaction": {"message": {"accountKeys": [{"pubkey": ALICE}, {"pubkey": touched[0]}]}}
            }),
        );
    }

    fn finalize_all(&self) {
        let mut l = self.0.lock().unwrap();
        l.finalized_slot = l.slot;
        for s in l.status.values_mut() {
            *s = "finalized".into();
        }
    }

    fn drop_tx(&self, sig: &str) {
        let mut l = self.0.lock().unwrap();
        l.txs.remove(sig);
        l.status.remove(sig);
        for h in l.history.values_mut() {
            h.retain(|s| s != sig);
        }
    }

    fn advance(&self, slots: u64) {
        let mut l = self.0.lock().unwrap();
        l.slot += slots;
        l.finalized_slot = l.slot;
    }
}

async fn rpc(State(node): State<Node>, Json(req): Json<Value>) -> Json<Value> {
    let l = node.0.lock().unwrap();
    let p = &req["params"];
    let result = match req["method"].as_str().unwrap() {
        "getSlot" => json!(if p[0]["commitment"] == "finalized" { l.finalized_slot } else { l.slot }),
        "getSignaturesForAddress" => {
            let opts = &p[1];
            let all = l.history.get(p[0].as_str().unwrap()).cloned().unwrap_or_default();
            let mut newest_first: Vec<&String> = all.iter().rev().collect();
            if let Some(before) = opts["before"].as_str() {
                let i = newest_first.iter().position(|s| *s == before).map(|i| i + 1).unwrap_or(0);
                newest_first.drain(..i);
            }
            if let Some(until) = opts["until"].as_str()
                && let Some(i) = newest_first.iter().position(|s| *s == until)
            {
                newest_first.truncate(i);
            }
            newest_first.truncate(opts["limit"].as_u64().unwrap_or(1000) as usize);
            json!(newest_first.iter().map(|s| json!({"signature": s, "slot": l.txs.get(*s).map(|t| t["slot"].clone()), "err": null})).collect::<Vec<_>>())
        }
        "getTransaction" => l.txs.get(p[0].as_str().unwrap()).cloned().unwrap_or(Value::Null),
        "getTokenAccountsByOwner" => {
            let owner = p[0].as_str().unwrap();
            let mint = p[1]["mint"].as_str();
            // Everything in this ledger belongs to the classic token program.
            let wrong_program = p[1]["programId"].as_str().is_some_and(|id| !id.starts_with("Tokenkeg"));
            let accounts: Vec<Value> = l
                .token_accounts
                .iter()
                .filter(|(o, m, _)| !wrong_program && o == owner && mint.is_none_or(|x| x == m))
                .map(|(_, _, a)| json!({"pubkey": a}))
                .collect();
            json!({"context": {"slot": l.slot}, "value": accounts})
        }
        "getSignatureStatuses" => {
            let statuses: Vec<Value> = p[0]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| match l.status.get(s.as_str().unwrap()) {
                    Some(st) => json!({"confirmationStatus": st, "err": null}),
                    None => Value::Null,
                })
                .collect();
            json!({"context": {"slot": l.slot}, "value": statuses})
        }
        other => return Json(json!({"jsonrpc": "2.0", "id": req["id"], "error": {"code": -32601, "message": format!("no {other}")}})),
    };
    Json(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}))
}

#[tokio::test]
async fn incoming_tokens_finality_new_accounts_and_dropped_transactions() {
    let node = Node::default();
    {
        let mut l = node.0.lock().unwrap();
        l.slot = 1000;
        l.finalized_slot = 990;
        l.token_accounts.push((BOB.into(), USDC.into(), BOB_USDC_ACCOUNT.into()));
        l.history.insert(BOB_USDC_ACCOUNT.into(), vec!["old1".into()]);
        l.history.insert(BOB.into(), vec!["old0".into()]);
    }
    let url = common::serve(Router::new().route("/", post(rpc)).with_state(node.clone())).await;
    let adapter: Arc<dyn ChainAdapter> =
        Arc::new(SolanaAdapter::new("solana", RpcClient::new(vec![url]).unwrap(), "confirmed").unwrap().with_token_account_ttl(Duration::ZERO));
    let h = Harness::start(vec![("solana", adapter.clone())]).await;
    let (receiver, hook) = Receiver::start().await;
    let secret = "whsec_test_secret_0123456789";
    receiver.set_secret(secret);

    // Any token sent to Bob's wallet.
    let sub = h.subscribe(json!({"chain": "solana", "kind": "token_transfer", "filter": {"to": BOB}, "webhook_url": hook, "secret": secret, "deliver_on": ["included", "confirmed"]})).await;

    // Baseline: history that predates the subscription is not replayed.
    tick(&h.db, "solana", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();
    assert!(receiver.bodies().is_empty());

    // A plain SPL transfer names Bob's token account, never Bob's wallet.
    node.transfer("sig1", USDC, 25_000_000, &[BOB_USDC_ACCOUNT]);
    tick(&h.db, "solana", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();
    let bodies = receiver.bodies();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["type"], "event.included");
    assert_eq!(bodies[0]["subscription_id"], sub.as_str());
    assert_eq!(bodies[0]["event"]["tx_hash"], "sig1");
    assert_eq!(bodies[0]["event"]["data"], json!({"token": USDC, "from": ALICE, "to": BOB, "amount": "25000000", "decimals": 6}));

    // Confirmed but not finalized: polling again must not promote or repeat it.
    tick(&h.db, "solana", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();
    assert_eq!(receiver.bodies().len(), 1);

    node.finalize_all();
    tick(&h.db, "solana", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();
    assert_eq!(receiver.summary().last().unwrap().0, "event.confirmed");
    assert_eq!(receiver.bodies().len(), 2);

    // Bob receives a token he has never held. The account is created by one
    // transaction (which names Bob) and receives a second (which does not).
    node.0.lock().unwrap().token_accounts.push((BOB.into(), BONK.into(), BOB_BONK_ACCOUNT.into()));
    node.transfer("sig2", BONK, 500, &[BOB, BOB_BONK_ACCOUNT]);
    node.transfer("sig3", BONK, 700, &[BOB_BONK_ACCOUNT]);
    tick(&h.db, "solana", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();
    let new: Vec<Value> = receiver.bodies().into_iter().skip(2).collect();
    let sigs: Vec<&str> = new.iter().map(|b| b["event"]["tx_hash"].as_str().unwrap()).collect();
    assert_eq!(sigs, vec!["sig2", "sig3"], "both transfers into the brand-new token account, in order");
    assert!(new.iter().all(|b| b["type"] == "event.included" && b["event"]["data"]["token"] == BONK));

    // sig3 never finalizes and disappears from the ledger; sig2 finalizes.
    node.drop_tx("sig3");
    node.finalize_all();
    tick(&h.db, "solana", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();
    let tail: Vec<_> = receiver.summary().into_iter().skip(4).map(|(t, _, _)| t).collect();
    assert_eq!(tail, vec!["event.confirmed"], "sig2 confirmed; sig3 is still within the grace window, so no verdict yet");

    // Well past finality with still no trace of it: now it is retracted.
    node.advance(400);
    tick(&h.db, "solana", adapter.as_ref()).await.unwrap();
    h.deliverer.drain_once().await.unwrap();
    let last = receiver.bodies().pop().unwrap();
    assert_eq!(last["type"], "event.reorged");
    assert_eq!(last["event"]["tx_hash"], "sig3");
    assert_eq!(receiver.bodies().len(), 6);
    assert_eq!(receiver.bad_signatures(), 0);

    let (_, chains) = h.get("/v1/chains").await;
    assert_eq!(chains["chains"][0]["family"], "solana");
    assert!(chains["chains"][0]["last_error"].is_null());
}
