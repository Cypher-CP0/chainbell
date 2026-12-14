//! Shared test fixtures: a webhook receiver that verifies signatures, and a
//! helper that runs the real chainbell API against a given set of adapters.
#![allow(dead_code)]

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use chainbell::adapter::ChainAdapter;
use chainbell::api::{self, AppState};
use chainbell::config::DeliveryConfig;
use chainbell::db::Db;
use chainbell::delivery::{Deliverer, sign};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

pub const API_KEY: &str = "test-key";

pub async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}")
}

#[derive(Default)]
pub struct ReceiverState {
    /// Every webhook body received with a valid signature, in arrival order.
    pub received: Vec<Value>,
    pub received_at: Vec<Instant>,
    /// Requests whose signature did not verify.
    pub bad_signatures: usize,
    /// Answer 500 to this many requests before starting to accept.
    pub fail_next: usize,
    pub secret: String,
}

#[derive(Clone, Default)]
pub struct Receiver(pub Arc<Mutex<ReceiverState>>);

impl Receiver {
    pub async fn start() -> (Receiver, String) {
        let r = Receiver::default();
        let url = serve(Router::new().route("/hook", post(receive)).with_state(r.clone())).await;
        (r, format!("{url}/hook"))
    }

    pub fn set_secret(&self, s: &str) {
        self.0.lock().unwrap().secret = s.to_string();
    }

    pub fn fail_next(&self, n: usize) {
        self.0.lock().unwrap().fail_next = n;
    }

    /// (type, event kind, subscription id) for everything received so far.
    pub fn summary(&self) -> Vec<(String, String, String)> {
        self.0
            .lock()
            .unwrap()
            .received
            .iter()
            .map(|b| {
                (
                    b["type"].as_str().unwrap().to_string(),
                    b["event"]["kind"].as_str().unwrap_or("").to_string(),
                    b["subscription_id"].as_str().unwrap().to_string(),
                )
            })
            .collect()
    }

    pub fn bodies(&self) -> Vec<Value> {
        self.0.lock().unwrap().received.clone()
    }

    pub fn bad_signatures(&self) -> usize {
        self.0.lock().unwrap().bad_signatures
    }
}

async fn receive(State(r): State<Receiver>, headers: HeaderMap, body: Bytes) -> StatusCode {
    let mut st = r.0.lock().unwrap();
    let ts: i64 = headers.get("x-chainbell-timestamp").and_then(|v| v.to_str().ok()).and_then(|v| v.parse().ok()).unwrap_or(0);
    let got = headers.get("x-chainbell-signature").and_then(|v| v.to_str().ok()).unwrap_or("");
    if got != format!("v1={}", sign(&st.secret, ts, &body)) {
        st.bad_signatures += 1;
        return StatusCode::UNAUTHORIZED;
    }
    if st.fail_next > 0 {
        st.fail_next -= 1;
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    st.received_at.push(Instant::now());
    st.received.push(serde_json::from_slice(&body).unwrap());
    StatusCode::OK
}

pub struct Harness {
    pub db: Db,
    pub deliverer: Deliverer,
    pub api: String,
    pub http: reqwest::Client,
}

impl Harness {
    pub async fn start(adapters: Vec<(&str, Arc<dyn ChainAdapter>)>) -> Harness {
        let db = Db::open(":memory:").unwrap();
        let deliverer = Deliverer::new(
            db.clone(),
            DeliveryConfig { timeout_secs: 5, max_attempts: 3, concurrency: 4, allow_private_webhooks: true, ..DeliveryConfig::default() },
        )
        .unwrap();
        Self::start_with(db, deliverer, adapters).await
    }

    pub async fn start_with(db: Db, deliverer: Deliverer, adapters: Vec<(&str, Arc<dyn ChainAdapter>)>) -> Harness {
        let adapters: BTreeMap<String, Arc<dyn ChainAdapter>> = adapters.into_iter().map(|(k, v)| (k.to_string(), v)).collect();
        let state = AppState { db: db.clone(), adapters: Arc::new(adapters), api_key: Arc::new(API_KEY.to_string()), deliverer: deliverer.clone() };
        let api = serve(api::router(state)).await;
        Harness { db, deliverer, api, http: reqwest::Client::new() }
    }

    pub async fn post(&self, path: &str, body: Value) -> (u16, Value) {
        let r = self.http.post(format!("{}{path}", self.api)).bearer_auth(API_KEY).json(&body).send().await.unwrap();
        (r.status().as_u16(), r.json().await.unwrap_or(Value::Null))
    }

    pub async fn get(&self, path: &str) -> (u16, Value) {
        let r = self.http.get(format!("{}{path}", self.api)).bearer_auth(API_KEY).send().await.unwrap();
        (r.status().as_u16(), r.json().await.unwrap_or(Value::Null))
    }

    /// Create a subscription through the real API; returns its id.
    pub async fn subscribe(&self, body: Value) -> String {
        let (status, v) = self.post("/v1/subscriptions", body).await;
        assert_eq!(status, 201, "subscription rejected: {v}");
        v["id"].as_str().unwrap().to_string()
    }
}
