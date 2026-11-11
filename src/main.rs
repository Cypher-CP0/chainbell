use anyhow::{Context, Result};
use chainbell::adapter::{self, ChainAdapter};
use chainbell::api::{self, AppState};
use chainbell::config::Config;
use chainbell::db::Db;
use chainbell::delivery::Deliverer;
use chainbell::engine;
use chainbell::model::{now, random_secret};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .with_target(false)
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .init();

    let (cfg, source) = Config::load()?;

    // `chainbell healthcheck` is what the Docker HEALTHCHECK runs.
    if std::env::args().nth(1).as_deref() == Some("healthcheck") {
        let port = cfg.server.bind.rsplit(':').next().unwrap_or("8080").to_string();
        let ok = reqwest::Client::new()
            .get(format!("http://127.0.0.1:{port}/healthz"))
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map(|r| r.status().is_success())
            .unwrap_or(false);
        std::process::exit(if ok { 0 } else { 1 });
    }

    tracing::info!(config = %source, chains = cfg.chains.len(), "starting chainbell {}", env!("CARGO_PKG_VERSION"));
    let db = Db::open(&cfg.storage.path)?;

    let api_key = match cfg.server.api_key.clone() {
        Some(k) => k,
        None => match db.meta_get("api_key").await? {
            Some(k) => k,
            None => {
                let k = random_secret("cb");
                db.meta_set("api_key", &k).await?;
                tracing::warn!("no API key configured, generated one (shown once): {k}");
                k
            }
        },
    };

    let mut adapters: BTreeMap<String, Arc<dyn ChainAdapter>> = BTreeMap::new();
    for chain in &cfg.chains {
        adapters.insert(chain.id.clone(), adapter::build(chain)?);
    }

    let (shutdown_tx, shutdown) = watch::channel(false);
    let mut tasks = vec![];
    for chain in &cfg.chains {
        tracing::info!(chain = %chain.id, family = %chain.family, endpoints = chain.rpc_urls.len(), "watching");
        tasks.push(tokio::spawn(engine::run_chain(
            db.clone(),
            chain.id.clone(),
            adapters[&chain.id].clone(),
            Duration::from_millis(chain.poll_interval_ms.max(200)),
            shutdown.clone(),
        )));
    }

    let deliverer = Deliverer::new(db.clone(), cfg.delivery.clone())?;
    tasks.push(tokio::spawn(deliverer.clone().run(shutdown.clone())));

    // Hourly retention sweep.
    let (prune_db, retention, mut prune_shutdown) = (db.clone(), cfg.storage.retention_days, shutdown.clone());
    tasks.push(tokio::spawn(async move {
        loop {
            match prune_db.prune(now() - retention as i64 * 86_400).await {
                Ok(n) if n > 0 => tracing::info!(rows = n, "pruned old records"),
                Err(e) => tracing::warn!(error = %e, "prune failed"),
                _ => {}
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(3600)) => {}
                _ = prune_shutdown.changed() => return,
            }
        }
    }));

    let state = AppState { db, adapters: Arc::new(adapters), api_key: Arc::new(api_key), deliverer };
    let listener = tokio::net::TcpListener::bind(&cfg.server.bind).await.with_context(|| format!("binding {}", cfg.server.bind))?;
    tracing::info!("API listening on http://{}", cfg.server.bind);

    axum::serve(listener, api::router(state))
        .with_graceful_shutdown(async move {
            wait_for_signal().await;
            tracing::info!("shutting down");
            shutdown_tx.send(true).ok();
        })
        .await?;

    for t in tasks {
        tokio::time::timeout(Duration::from_secs(15), t).await.ok();
    }
    Ok(())
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await.ok();
    }
}
