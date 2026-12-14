//! Minimal JSON-RPC 2.0 client with endpoint failover.
//! Works for any chain that speaks JSON-RPC over HTTP (EVM, Solana, Bitcoin, ...).

use anyhow::{Result, anyhow, bail};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Debug)]
pub(crate) struct LogRangeLimit;

impl std::fmt::Display for LogRangeLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("provider rejected the requested log range or result size")
    }
}

impl std::error::Error for LogRangeLimit {}

fn is_log_range_error(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("too many results")
        || message.contains("too many logs")
        || message.contains("response size exceeded")
        || message.contains("query returned more than")
        || ((message.contains("block range") || message.contains("log response size") || message.contains("result set"))
            && ["limit", "exceed", "too large", "maximum", "max ", "too wide"].iter().any(|term| message.contains(term)))
        || message.contains("range too large")
}

#[derive(Clone)]
pub struct RpcClient {
    http: reqwest::Client,
    urls: Arc<Vec<String>>,
    /// Index of the endpoint that last answered; tried first next time.
    preferred: Arc<AtomicUsize>,
    next_id: Arc<AtomicU64>,
    errors: Arc<Vec<AtomicU64>>,
}

impl RpcClient {
    pub fn new(urls: Vec<String>) -> Result<Self> {
        if urls.is_empty() {
            bail!("no RPC urls configured");
        }
        let http = reqwest::Client::builder().timeout(Duration::from_secs(20)).user_agent(concat!("chainbell/", env!("CARGO_PKG_VERSION"))).build()?;
        let errors = Arc::new(urls.iter().map(|_| AtomicU64::new(0)).collect());
        Ok(Self { http, urls: Arc::new(urls), preferred: Arc::new(AtomicUsize::new(0)), next_id: Arc::new(AtomicU64::new(1)), errors })
    }

    /// One counter per configured endpoint, in configuration order.
    pub fn error_counts(&self) -> Vec<u64> {
        self.errors.iter().map(|count| count.load(Ordering::Relaxed)).collect()
    }

    /// Call `method`, trying each endpoint once starting from the last good one.
    /// Returns the `result` field (which may legitimately be null).
    pub async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let n = self.urls.len();
        let start = self.preferred.load(Ordering::Relaxed) % n;
        let mut last_err = anyhow!("no endpoints tried");
        let mut range_err = None;
        for i in 0..n {
            let idx = (start + i) % n;
            match self.call_one(&self.urls[idx], method, &params).await {
                Ok(v) => {
                    self.preferred.store(idx, Ordering::Relaxed);
                    return Ok(v);
                }
                Err(e) => {
                    tracing::debug!(endpoint = idx, %method, error = %e, "rpc call failed");
                    self.errors[idx].fetch_add(1, Ordering::Relaxed);
                    if e.is::<LogRangeLimit>() {
                        range_err = Some(e);
                    } else {
                        last_err = e;
                    }
                }
            }
        }
        Err(range_err.unwrap_or(last_err).context(format!("{method} failed on all {n} endpoint(s)")))
    }

    async fn call_one(&self, url: &str, method: &str, params: &Value) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let resp = self.http.post(url).json(&body).send().await.map_err(|e| anyhow!("transport: {}", describe(&e.without_url())))?;
        let status = resp.status();
        if method == "eth_getLogs" && status == reqwest::StatusCode::PAYLOAD_TOO_LARGE {
            return Err(LogRangeLimit.into());
        }
        if !status.is_success() {
            bail!("http {status}");
        }
        let mut v: Value = resp.json().await.map_err(|e| anyhow!("bad json: {}", e.without_url()))?;
        if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
            let message = err.get("message").and_then(Value::as_str).unwrap_or("unknown");
            if method == "eth_getLogs" && is_log_range_error(message) {
                return Err(LogRangeLimit.into());
            }
            bail!("rpc error {}: {}", err.get("code").cloned().unwrap_or(Value::Null), message);
        }
        Ok(v.get_mut("result").map(Value::take).unwrap_or(Value::Null))
    }
}

/// An error with its causes, e.g. "error sending request: connection refused".
/// reqwest's own Display stops at the first level, which hides the useful part.
pub fn describe(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut src = e.source();
    while let Some(s) = src {
        let text = s.to_string();
        if !out.contains(&text) {
            out.push_str(": ");
            out.push_str(&text);
        }
        src = s.source();
    }
    out
}
