//! Webhook delivery: signed POSTs, at-least-once, exponential backoff.

use crate::config::DeliveryConfig;
use crate::db::{Db, DeliveryJob};
use crate::model::{ChainEvent, Stage, now};
use futures::StreamExt;
use hmac::{Hmac, Mac};
use rand::Rng;
use serde_json::{Value, json};
use sha2::Sha256;
use std::time::Duration;
use tokio::sync::watch;

/// Seconds to wait after the n-th failed attempt (1-based). The last value repeats.
const BACKOFF_SECS: [u64; 9] = [5, 15, 60, 300, 900, 3600, 10_800, 21_600, 43_200];

pub fn backoff(attempt: u32) -> Duration {
    let idx = (attempt.max(1) as usize - 1).min(BACKOFF_SECS.len() - 1);
    Duration::from_secs(BACKOFF_SECS[idx])
}

/// `hex(HMAC-SHA256(secret, "{timestamp}.{body}"))`.
/// Binding the timestamp into the signature lets receivers reject replays.
pub fn sign(secret: &str, timestamp: i64, body: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

pub fn payload(delivery_id: &str, kind: &str, subscription_id: &str, created_at: i64, event: Option<&ChainEvent>) -> Value {
    json!({
        "id": delivery_id,
        "type": kind,
        "created_at": created_at,
        "subscription_id": subscription_id,
        "event": event,
    })
}

#[derive(Debug)]
pub struct SendResult {
    pub status: Option<u16>,
    pub error: Option<String>,
}

impl SendResult {
    pub fn ok(&self) -> bool {
        self.error.is_none()
    }
}

#[derive(Clone)]
pub struct Deliverer {
    db: Db,
    http: reqwest::Client,
    cfg: DeliveryConfig,
}

impl Deliverer {
    pub fn new(db: Db, cfg: DeliveryConfig) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(cfg.timeout_secs.max(1)))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("chainbell/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self { db, http, cfg })
    }

    /// POST one signed payload. Any 2xx counts as delivered.
    pub async fn send(&self, url: &str, secret: &str, body: &Value) -> SendResult {
        let bytes = serde_json::to_vec(body).unwrap_or_default();
        let ts = now();
        let req = self
            .http
            .post(url)
            .header("content-type", "application/json")
            .header("x-chainbell-delivery", body["id"].as_str().unwrap_or(""))
            .header("x-chainbell-timestamp", ts.to_string())
            .header("x-chainbell-signature", format!("v1={}", sign(secret, ts, &bytes)))
            .body(bytes);
        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    SendResult { status: Some(status.as_u16()), error: None }
                } else {
                    SendResult { status: Some(status.as_u16()), error: Some(format!("endpoint answered {status}")) }
                }
            }
            Err(e) => {
                let why = if e.is_timeout() { "timed out".to_string() } else { crate::rpc::describe(&e.without_url()) };
                SendResult { status: None, error: Some(why) }
            }
        }
    }

    async fn attempt(&self, job: DeliveryJob) {
        let kind = match job.stage {
            Stage::Included => "event.included",
            Stage::Confirmed => "event.confirmed",
            Stage::Reorged => "event.reorged",
        };
        let body = payload(&job.id, kind, &job.subscription_id, job.created_at, Some(&job.event));
        let res = self.send(&job.webhook_url, &job.secret, &body).await;
        let outcome = if res.ok() {
            self.db.mark_delivered(&job.id, res.status.unwrap_or(200)).await
        } else {
            let attempt = job.attempts + 1;
            let retry_at = (attempt < self.cfg.max_attempts).then(|| {
                let base = backoff(attempt).as_secs() as f64;
                let jitter = rand::thread_rng().gen_range(0.8..1.2);
                now() + (base * jitter) as i64
            });
            let err = res.error.unwrap_or_default();
            if retry_at.is_none() {
                tracing::warn!(delivery = %job.id, subscription = %job.subscription_id, error = %err, "giving up on delivery");
            }
            self.db.mark_failed(&job.id, res.status, &err, retry_at).await
        };
        if let Err(e) = outcome {
            tracing::error!(delivery = %job.id, error = %e, "could not record delivery result");
        }
    }

    /// Send everything that is due right now. Returns how many were attempted.
    pub async fn drain_once(&self) -> anyhow::Result<usize> {
        let jobs = self.db.due_deliveries(200).await?;
        let n = jobs.len();
        futures::stream::iter(jobs).for_each_concurrent(self.cfg.concurrency.max(1), |job| self.attempt(job)).await;
        Ok(n)
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        loop {
            let idle = match self.drain_once().await {
                Ok(n) => n == 0,
                Err(e) => {
                    tracing::error!(error = %e, "delivery loop error");
                    true
                }
            };
            if idle {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                    _ = shutdown.changed() => {}
                }
            }
            if *shutdown.borrow() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_matches_reference_hmac() {
        // Reference: printf '1700000000.{}' | openssl dgst -sha256 -hmac secret
        let sig = sign("secret", 1_700_000_000, b"{}");
        assert_eq!(sig, "b8569b78799ff9e3cbff0fc2d63a33a2b57f3282abd07c37ae5e8e7d79a5f163");
        assert_ne!(sig, sign("secret", 1_700_000_001, b"{}"));
        assert_ne!(sig, sign("other", 1_700_000_000, b"{}"));
    }

    #[test]
    fn backoff_grows_and_caps() {
        assert_eq!(backoff(1).as_secs(), 5);
        assert_eq!(backoff(2).as_secs(), 15);
        assert!(backoff(5) > backoff(4));
        assert_eq!(backoff(50).as_secs(), 43_200);
    }
}
