mod common;

use axum::{Router, response::Redirect, routing::post};
use chainbell::{
    adapter::{ChainAdapter, evm::EvmAdapter},
    config::DeliveryConfig,
    db::Db,
    delivery::{Deliverer, payload},
    model::{ChainEvent, Matched, PollOutput, Stage, Subscription},
    rpc::RpcClient,
};
use common::{Harness, Receiver};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::sync::{Notify, watch};

const SECRET: &str = "test-webhook-signing-secret";
const WATCHED: &str = "0x0000000000000000000000000000000000000011";

#[tokio::test]
async fn private_addresses_fail_at_creation_and_send() {
    let (receiver, hook) = Receiver::start().await;
    receiver.set_secret(SECRET);
    let db = Db::open(":memory:").unwrap();
    let deliverer = Deliverer::new(db.clone(), DeliveryConfig { timeout_secs: 1, ..DeliveryConfig::default() }).unwrap();
    let (tests, body) = (
        [
            "http://10.2.3.4/hook",
            "http://127.0.0.1/hook",
            "http://169.254.169.254/hook",
            "http://[::1]/hook",
            "http://[::ffff:127.0.0.1]/hook",
            "http://[::ffff:10.0.0.1]/hook",
            "http://0.0.0.0/hook",
            "http://2130706433/hook",
            "http://localhost/hook",
            hook.as_str(),
        ],
        payload("test", "ping", "sub", 0, None),
    );
    let adapter: Arc<dyn ChainAdapter> = Arc::new(EvmAdapter::new("evm", RpcClient::new(vec!["http://localhost".into()]).unwrap(), 3, 16, 100));
    let h = Harness::start_with(db, deliverer.clone(), vec![("evm", adapter)]).await;
    for url in tests {
        let (status, body) = h
            .post(
                "/v1/subscriptions",
                json!({
                    "chain": "evm", "kind": "native_transfer", "filter": {"to": WATCHED}, "webhook_url": url,
                }),
            )
            .await;
        assert_eq!(status, 400, "{url}: {body}");
        assert!(body["error"].as_str().unwrap().contains("ALLOW_PRIVATE_WEBHOOKS"), "{url}: {body}");
    }
    for url in tests {
        assert!(!deliverer.send(url, SECRET, &body).await.ok(), "{url}");
    }
    assert!(receiver.bodies().is_empty());
    assert_eq!(receiver.bad_signatures(), 0);
    let local = Deliverer::new(h.db.clone(), DeliveryConfig { allow_private_webhooks: true, ..DeliveryConfig::default() }).unwrap();
    assert!(local.send(&hook, SECRET, &body).await.ok());
}

#[tokio::test]
async fn webhook_redirects_are_never_followed() {
    let (receiver, target) = Receiver::start().await;
    receiver.set_secret(SECRET);
    let redirect = common::serve(Router::new().route("/", post(move || async move { Redirect::temporary(&target) }))).await;
    let db = Db::open(":memory:").unwrap();
    let deliverer = Deliverer::new(db, DeliveryConfig { allow_private_webhooks: true, ..DeliveryConfig::default() }).unwrap();
    let result = deliverer.send(&redirect, SECRET, &payload("test", "ping", "sub", 0, None)).await;

    assert_eq!(result.status, Some(307));
    assert!(!result.ok());
    assert!(receiver.bodies().is_empty());
    assert_eq!(receiver.bad_signatures(), 0);
}

#[tokio::test]
async fn rotation_updates_existing_subscription_and_queued_delivery() {
    let (receiver, hook) = Receiver::start().await;
    let adapter: Arc<dyn ChainAdapter> = Arc::new(EvmAdapter::new("evm", RpcClient::new(vec!["http://localhost".into()]).unwrap(), 3, 16, 100));
    let h = Harness::start(vec![("evm", adapter)]).await;
    let id = h
        .subscribe(json!({
            "chain": "evm", "kind": "native_transfer", "filter": {"to": WATCHED}, "webhook_url": hook, "secret": SECRET, "deliver_on": ["included"],
        }))
        .await;
    queue(&h.db, &id, 1).await;
    let (status, rotated) = h.post(&format!("/v1/subscriptions/{id}/rotate-secret"), json!({})).await;
    assert_eq!(status, 200);
    assert_eq!(rotated["id"], id);
    let secret = rotated["secret"].as_str().unwrap();
    assert_ne!(secret, SECRET);
    receiver.set_secret(secret);
    assert_eq!(h.deliverer.drain_once().await.unwrap(), 1);
    assert_eq!(receiver.bodies()[0]["subscription_id"], id);
    assert_eq!(receiver.bad_signatures(), 0);
    assert!(h.get(&format!("/v1/subscriptions/{id}")).await.1.get("secret").is_none());
}

#[tokio::test]
async fn hanging_host_with_large_backlog_leaves_capacity_for_later_work() {
    let entered = Arc::new(Notify::new());
    let hook = common::serve(Router::new().route(
        "/",
        post({
            let entered = entered.clone();
            move || async move {
                entered.notify_one();
                std::future::pending::<()>().await
            }
        }),
    ))
    .await;
    let (receiver, healthy_hook) = Receiver::start().await;
    receiver.set_secret(SECRET);
    let db = Db::open(":memory:").unwrap();
    insert(&db, "hung", &hook).await;
    insert(&db, "healthy", &healthy_hook.replace("127.0.0.1", "localhost")).await;
    queue(&db, "hung", 240).await;

    let deliverer = Deliverer::new(
        db.clone(),
        DeliveryConfig { allow_private_webhooks: true, concurrency: 2, per_host_concurrency: 1, timeout_secs: 10, ..DeliveryConfig::default() },
    )
    .unwrap();
    let (stop, shutdown) = watch::channel(false);
    let task = tokio::spawn(deliverer.run(shutdown));
    tokio::time::timeout(Duration::from_secs(4), entered.notified()).await.unwrap();
    queue(&db, "healthy", 1).await;

    tokio::time::timeout(Duration::from_secs(4), async {
        while receiver.bodies().is_empty() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the healthy host was starved by the hanging host");
    assert_eq!(receiver.bodies()[0]["subscription_id"], "healthy");
    stop.send(true).unwrap();
    task.abort();
}

async fn insert(db: &Db, id: &str, hook: &str) {
    db.insert_subscription(Subscription {
        id: id.into(),
        name: None,
        chain: "evm".into(),
        kind: "native_transfer".into(),
        filter: json!({}),
        webhook_url: hook.into(),
        secret: SECRET.into(),
        deliver_on: vec![Stage::Included],
        status: "active".into(),
        created_at: 0,
    })
    .await
    .unwrap();
}

async fn queue(db: &Db, id: &str, count: usize) {
    let events = (0..count)
        .map(|n| Matched {
            event: ChainEvent {
                id: format!("{id}-{n}"),
                chain: "evm".into(),
                family: "evm".into(),
                kind: "native_transfer".into(),
                block_number: 1,
                block_hash: None,
                tx_hash: String::new(),
                timestamp: None,
                data: json!({}),
            },
            subscription_ids: vec![id.into()],
        })
        .collect();
    db.apply_poll("evm", PollOutput { events, ..PollOutput::default() }).await.unwrap();
}
