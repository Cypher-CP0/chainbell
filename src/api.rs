//! REST API for managing subscriptions and inspecting what happened.

use crate::adapter::ChainAdapter;
use crate::db::Db;
use crate::delivery::{Deliverer, payload};
use crate::model::{Stage, Subscription, now, random_id, random_secret};
use axum::extract::{Path, Query, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub db: Db,
    pub adapters: Arc<BTreeMap<String, Arc<dyn ChainAdapter>>>,
    pub api_key: Arc<String>,
    pub deliverer: Deliverer,
}

pub struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error": self.1}))).into_response()
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        tracing::error!(error = %format!("{e:#}"), "internal error");
        ApiError(StatusCode::INTERNAL_SERVER_ERROR, "internal error".into())
    }
}

fn bad(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, msg.into())
}

fn not_found(what: &str) -> ApiError {
    ApiError(StatusCode::NOT_FOUND, format!("{what} not found"))
}

type ApiResult = Result<Json<Value>, ApiError>;

pub fn router(state: AppState) -> Router {
    let v1 = Router::new()
        .route("/chains", get(chains))
        .route("/subscriptions", post(create_subscription).get(list_subscriptions))
        .route("/subscriptions/{id}", get(get_subscription).delete(delete_subscription))
        .route("/subscriptions/{id}/pause", post(pause_subscription))
        .route("/subscriptions/{id}/resume", post(resume_subscription))
        .route("/subscriptions/{id}/test", post(test_subscription))
        .route("/subscriptions/{id}/rotate-secret", post(rotate_secret))
        .route("/events", get(list_events))
        .route("/deliveries", get(list_deliveries))
        .route("/deliveries/{id}/retry", post(retry_delivery))
        .layer(middleware::from_fn_with_state(state.clone(), auth));
    Router::new().route("/healthz", get(|| async { Json(json!({"ok": true})) })).route("/metrics", get(metrics)).nest("/v1", v1).with_state(state)
}

/// Compare without leaking where the first difference is.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn auth(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let token = req.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer "));
    match token {
        Some(t) if constant_time_eq(t.as_bytes(), state.api_key.as_bytes()) => next.run(req).await,
        _ => ApiError(StatusCode::UNAUTHORIZED, "missing or wrong API key (send: Authorization: Bearer <key>)".into()).into_response(),
    }
}

async fn metrics(State(s): State<AppState>) -> Result<impl IntoResponse, ApiError> {
    let body = crate::metrics::render(&s).await?;
    Ok(([(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], body))
}

async fn chains(State(s): State<AppState>) -> ApiResult {
    let statuses = s.db.chain_statuses().await?;
    let out: Vec<Value> = s
        .adapters
        .iter()
        .map(|(id, a)| {
            let st = statuses.iter().find(|c| &c.chain == id);
            json!({
                "id": id,
                "family": a.family(),
                "kinds": a.kinds(),
                "head": st.map(|c| c.head),
                "final_height": st.map(|c| c.final_height),
                "last_error": st.and_then(|c| c.last_error.clone()),
                "updated_at": st.map(|c| c.updated_at),
            })
        })
        .collect();
    Ok(Json(json!({"chains": out})))
}

#[derive(Deserialize)]
struct CreateSubscription {
    chain: String,
    kind: String,
    #[serde(default)]
    filter: Value,
    webhook_url: String,
    name: Option<String>,
    secret: Option<String>,
    deliver_on: Option<Vec<String>>,
}

async fn create_subscription(State(s): State<AppState>, Json(body): Json<CreateSubscription>) -> Result<Response, ApiError> {
    let adapter = s
        .adapters
        .get(&body.chain)
        .ok_or_else(|| bad(format!("unknown chain {:?}; configured chains: {}", body.chain, s.adapters.keys().cloned().collect::<Vec<_>>().join(", "))))?;
    let filter = adapter.validate(&body.kind, &body.filter).map_err(|e| bad(format!("{e:#}")))?;

    let url = s.deliverer.validate_url(&body.webhook_url).await.map_err(|e| bad(e.to_string()))?;

    let mut deliver_on = vec![];
    for name in body.deliver_on.unwrap_or_else(|| vec!["confirmed".into()]) {
        match Stage::parse(&name) {
            Some(st @ (Stage::Included | Stage::Confirmed)) => {
                if !deliver_on.contains(&st) {
                    deliver_on.push(st)
                }
            }
            _ => return Err(bad("deliver_on entries must be \"included\" or \"confirmed\"")),
        }
    }
    if deliver_on.is_empty() {
        return Err(bad("deliver_on must not be empty"));
    }
    if body.secret.as_ref().is_some_and(|x| x.len() < 16) {
        return Err(bad("secret must be at least 16 characters (or omit it to have one generated)"));
    }

    let sub = Subscription {
        id: random_id("sub"),
        name: body.name,
        chain: body.chain,
        kind: body.kind,
        filter,
        webhook_url: url.to_string(),
        secret: body.secret.unwrap_or_else(|| random_secret("whsec")),
        deliver_on,
        status: "active".into(),
        created_at: now(),
    };
    s.db.insert_subscription(sub.clone()).await?;
    // Return the secret only when creating or rotating it.
    let mut v = serde_json::to_value(&sub).map_err(anyhow::Error::from)?;
    v["secret"] = json!(sub.secret);
    Ok((StatusCode::CREATED, [(header::CACHE_CONTROL, "no-store")], Json(v)).into_response())
}

#[derive(Deserialize)]
struct ListQuery {
    chain: Option<String>,
    subscription_id: Option<String>,
    status: Option<String>,
    limit: Option<usize>,
}

impl ListQuery {
    fn limit(&self) -> usize {
        self.limit.unwrap_or(50).clamp(1, 500)
    }
}

async fn list_subscriptions(State(s): State<AppState>, Query(q): Query<ListQuery>) -> ApiResult {
    Ok(Json(json!({"subscriptions": s.db.subscriptions(q.chain, false).await?})))
}

async fn get_subscription(State(s): State<AppState>, Path(id): Path<String>) -> ApiResult {
    let sub = s.db.subscription(&id).await?.ok_or_else(|| not_found("subscription"))?;
    Ok(Json(serde_json::to_value(sub).map_err(anyhow::Error::from)?))
}

async fn delete_subscription(State(s): State<AppState>, Path(id): Path<String>) -> ApiResult {
    if !s.db.delete_subscription(&id).await? {
        return Err(not_found("subscription"));
    }
    Ok(Json(json!({"deleted": id})))
}

async fn pause_subscription(State(s): State<AppState>, Path(id): Path<String>) -> ApiResult {
    set_status(&s, &id, "paused").await
}

async fn resume_subscription(State(s): State<AppState>, Path(id): Path<String>) -> ApiResult {
    set_status(&s, &id, "active").await
}

async fn set_status(s: &AppState, id: &str, status: &str) -> ApiResult {
    if !s.db.set_subscription_status(id, status).await? {
        return Err(not_found("subscription"));
    }
    Ok(Json(json!({"id": id, "status": status})))
}

/// Send a signed `ping` to the subscription's endpoint and report what came back.
async fn test_subscription(State(s): State<AppState>, Path(id): Path<String>) -> ApiResult {
    let sub = s.db.subscription(&id).await?.ok_or_else(|| not_found("subscription"))?;
    let body = payload(&random_id("dlv"), "ping", &id, now(), None);
    let res = s.deliverer.send(&sub.webhook_url, &sub.secret, &body).await;
    Ok(Json(json!({"delivered": res.ok(), "http_status": res.status, "error": res.error})))
}

async fn rotate_secret(State(s): State<AppState>, Path(id): Path<String>) -> Result<Response, ApiError> {
    let secret = random_secret("whsec");
    if !s.db.rotate_subscription_secret(&id, &secret).await? {
        return Err(not_found("subscription"));
    }
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(json!({"id": id, "secret": secret}))).into_response())
}

async fn list_events(State(s): State<AppState>, Query(q): Query<ListQuery>) -> ApiResult {
    let limit = q.limit();
    Ok(Json(json!({"events": s.db.list_events(q.chain, q.subscription_id, limit).await?})))
}

async fn list_deliveries(State(s): State<AppState>, Query(q): Query<ListQuery>) -> ApiResult {
    let limit = q.limit();
    Ok(Json(json!({"deliveries": s.db.list_deliveries(q.subscription_id, q.status, limit).await?})))
}

async fn retry_delivery(State(s): State<AppState>, Path(id): Path<String>) -> ApiResult {
    if !s.db.retry_delivery(&id).await? {
        return Err(ApiError(StatusCode::NOT_FOUND, "delivery not found, or already delivered".into()));
    }
    Ok(Json(json!({"id": id, "status": "pending"})))
}
