//! Configuration: a TOML file with `${ENV_VAR}` expansion, plus a few env overrides.

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::path::Path;

/// Used when no config file is found, so `docker run` works with zero setup.
/// Public endpoints are rate-limited: fine for trying things out, not for production.
pub const DEFAULT_CONFIG: &str = include_str!("../chainbell.example.toml");

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub delivery: DeliveryConfig,
    #[serde(default)]
    pub chains: Vec<ChainConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub bind: String,
    /// Bearer token for the API. Generated and logged on first start if unset.
    pub api_key: Option<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self { bind: "0.0.0.0:8080".into(), api_key: None }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    pub path: String,
    /// Delivered webhooks and settled events older than this are pruned.
    pub retention_days: u64,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self { path: "chainbell.db".into(), retention_days: 30 }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct DeliveryConfig {
    pub timeout_secs: u64,
    pub max_attempts: u32,
    pub concurrency: usize,
    /// Concurrent deliveries per hostname, shared by every subscription.
    pub per_host_concurrency: usize,
    /// Continuous failure before the endpoint is paused. Zero disables auto-pause.
    pub auto_pause_after_secs: u64,
    #[serde(skip)]
    pub allow_private_webhooks: bool,
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self { timeout_secs: 10, max_attempts: 10, concurrency: 16, per_host_concurrency: 2, auto_pause_after_secs: 21_600, allow_private_webhooks: false }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChainConfig {
    /// Your name for the chain; subscriptions refer to it.
    pub id: String,
    /// Which adapter drives it: `evm`, `solana`, ...
    pub family: String,
    /// Tried in order, with failover.
    pub rpc_urls: Vec<String>,
    #[serde(default = "default_poll_ms")]
    pub poll_interval_ms: u64,
    /// Family-specific options (`confirmations`, `commitment`, ...).
    #[serde(flatten)]
    pub options: toml::Table,
}

fn default_poll_ms() -> u64 {
    4000
}

impl ChainConfig {
    pub fn opt_u64(&self, key: &str) -> Option<u64> {
        self.options.get(key).and_then(|v| v.as_integer()).map(|v| v.max(0) as u64)
    }

    pub fn opt_str(&self, key: &str) -> Option<&str> {
        self.options.get(key).and_then(|v| v.as_str())
    }
}

/// Replace `${VAR}` with the environment variable's value.
pub fn expand_env(text: &str) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after.find('}').context("unterminated ${ in config")?;
        let name = &after[..end];
        let value = std::env::var(name).with_context(|| format!("config references ${{{name}}} but it is not set"))?;
        out.push_str(&value);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Drop comment lines before env expansion so a commented-out `${VAR}` is harmless.
fn strip_comments(text: &str) -> String {
    text.lines().filter(|l| !l.trim_start().starts_with('#')).collect::<Vec<_>>().join("\n")
}

impl Config {
    pub fn parse(text: &str) -> Result<Config> {
        let expanded = expand_env(&strip_comments(text))?;
        let mut cfg: Config = toml::from_str(&expanded).context("invalid config")?;
        cfg.apply_env();
        cfg.validate()?;
        Ok(cfg)
    }

    /// Resolution order: `CHAINBELL_CONFIG`, `./chainbell.toml`,
    /// `/etc/chainbell/chainbell.toml`, then the built-in defaults.
    pub fn load() -> Result<(Config, String)> {
        let mut candidates = vec![];
        if let Ok(p) = std::env::var("CHAINBELL_CONFIG") {
            if !Path::new(&p).exists() {
                bail!("CHAINBELL_CONFIG points to {p}, which does not exist");
            }
            candidates.push(p);
        }
        candidates.push("chainbell.toml".into());
        candidates.push("/etc/chainbell/chainbell.toml".into());
        for p in candidates {
            if Path::new(&p).exists() {
                let text = std::fs::read_to_string(&p).with_context(|| format!("reading {p}"))?;
                return Ok((Config::parse(&text).with_context(|| format!("in {p}"))?, p));
            }
        }
        Ok((Config::parse(DEFAULT_CONFIG)?, "built-in defaults".into()))
    }

    fn apply_env(&mut self) {
        self.delivery.allow_private_webhooks = std::env::var("ALLOW_PRIVATE_WEBHOOKS").is_ok_and(|v| v.eq_ignore_ascii_case("true"));
        if let Ok(v) = std::env::var("CHAINBELL_BIND") {
            self.server.bind = v;
        }
        if let Ok(v) = std::env::var("CHAINBELL_API_KEY")
            && !v.is_empty()
        {
            self.server.api_key = Some(v);
        }
        if let Ok(v) = std::env::var("CHAINBELL_DB") {
            self.storage.path = v;
        }
    }

    fn validate(&self) -> Result<()> {
        let mut seen = std::collections::HashSet::new();
        for c in &self.chains {
            if c.id.is_empty() || !c.id.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_') {
                bail!("chain id {:?} must be alphanumeric (dashes and underscores allowed)", c.id);
            }
            if !seen.insert(&c.id) {
                bail!("chain id {:?} is defined twice", c.id);
            }
            if c.rpc_urls.is_empty() {
                bail!("chain {:?} needs at least one rpc_urls entry", c.id);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_parses() {
        let cfg = Config::parse(DEFAULT_CONFIG).unwrap();
        assert!(cfg.chains.iter().any(|c| c.family == "evm"));
        assert!(cfg.chains.iter().any(|c| c.family == "solana"));
    }

    #[test]
    fn expands_env_and_reads_family_options() {
        unsafe { std::env::set_var("CB_TEST_KEY", "abc123") };
        let cfg = Config::parse(
            r#"
            # api_key = "${NOT_SET_ANYWHERE}"
            [[chains]]
            id = "eth"
            family = "evm"
            rpc_urls = ["https://example.com/${CB_TEST_KEY}"]
            confirmations = 5
            "#,
        )
        .unwrap();
        assert_eq!(cfg.chains[0].rpc_urls[0], "https://example.com/abc123");
        assert_eq!(cfg.chains[0].opt_u64("confirmations"), Some(5));
        assert_eq!(cfg.chains[0].poll_interval_ms, 4000);
    }

    #[test]
    fn rejects_duplicate_chain_ids() {
        let text = r#"
            [[chains]]
            id = "a"
            family = "evm"
            rpc_urls = ["http://x"]
            [[chains]]
            id = "a"
            family = "evm"
            rpc_urls = ["http://y"]
        "#;
        assert!(Config::parse(text).is_err());
    }
}
