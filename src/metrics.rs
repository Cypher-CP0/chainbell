use crate::api::AppState;
use anyhow::Result;
use std::fmt::Write;
use std::time::Duration;

const BUCKETS: [f64; 10] = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0, 10.0];

#[derive(Default)]
pub(crate) struct Latency {
    buckets: [u64; BUCKETS.len()],
    count: u64,
    seconds: f64,
}

impl Latency {
    pub(crate) fn record(&mut self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        self.count += 1;
        self.seconds += seconds;
        if let Some(index) = BUCKETS.iter().position(|limit| seconds <= *limit) {
            self.buckets[index] += 1;
        }
    }

    fn render(&self, output: &mut String) {
        const NAME: &str = "chainbell_delivery_latency_seconds";
        let mut cumulative = 0;
        writeln!(output, "# HELP {NAME} Duration of a queued webhook attempt, including DNS.").unwrap();
        writeln!(output, "# TYPE {NAME} histogram").unwrap();
        for (limit, count) in BUCKETS.iter().zip(self.buckets) {
            cumulative += count;
            writeln!(output, "{NAME}_bucket{{le=\"{limit}\"}} {cumulative}").unwrap();
        }
        writeln!(output, "{NAME}_bucket{{le=\"+Inf\"}} {}", self.count).unwrap();
        writeln!(output, "{NAME}_sum {}", self.seconds).unwrap();
        writeln!(output, "{NAME}_count {}", self.count).unwrap();
    }
}

pub(crate) async fn render(state: &AppState) -> Result<String> {
    let chains = state.db.chain_statuses().await?;
    let deliveries = state.db.delivery_counts().await?;
    let mut out = String::new();

    for (name, kind, definition) in [
        ("chainbell_chain_head_height", "gauge", "Latest head observed in a successful poll, in blocks or slots."),
        ("chainbell_chain_last_processed_height", "gauge", "Last fully processed height, in blocks or slots."),
        ("chainbell_chain_lag_blocks", "gauge", "Observed head minus processed height, in blocks or slots."),
        ("chainbell_events_ingested_total", "counter", "Newly ingested event occurrences since schema migration."),
    ] {
        writeln!(out, "# HELP {name} {definition}\n# TYPE {name} {kind}").unwrap();
        for status in chains.iter().filter(|status| state.adapters.contains_key(&status.chain)) {
            let value = match name {
                "chainbell_chain_head_height" => Some(status.head),
                "chainbell_chain_last_processed_height" => status.last_processed,
                "chainbell_chain_lag_blocks" => status.last_processed.map(|last| status.head.saturating_sub(last)),
                _ => Some(status.events_ingested),
            };
            if let Some(value) = value {
                let chain = escape_label(&status.chain);
                writeln!(out, "{name}{{chain=\"{chain}\"}} {value}").unwrap();
            }
        }
    }

    out.push_str(
        "# HELP chainbell_rpc_errors_total RPC attempts that failed, by zero-based configured endpoint index.\n# TYPE chainbell_rpc_errors_total counter\n",
    );
    for (chain, adapter) in state.adapters.iter() {
        let chain = escape_label(chain);
        for (index, count) in adapter.rpc_error_counts().into_iter().enumerate() {
            writeln!(out, "chainbell_rpc_errors_total{{chain=\"{chain}\",endpoint=\"{index}\"}} {count}").unwrap();
        }
    }

    out.push_str("# HELP chainbell_deliveries Current retained deliveries by status.\n# TYPE chainbell_deliveries gauge\n");
    for status in ["pending", "delivered", "dead", "cancelled"] {
        let count = deliveries.get(status).copied().unwrap_or(0);
        writeln!(out, "chainbell_deliveries{{status=\"{status}\"}} {count}").unwrap();
    }
    state.db.delivery_latency.lock().unwrap_or_else(|e| e.into_inner()).render(&mut out);
    Ok(out)
}

fn escape_label(label: &str) -> String {
    label.replace('\\', "\\\\").replace('\n', "\\n").replace('"', "\\\"")
}
