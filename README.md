# chainbell

Self-hosted on-chain events, delivered to your backend as signed webhooks. One container, one SQLite file, any chain.

You tell it what to watch ("USDC sent to this address on Base", "any token arriving in this Solana wallet", "this contract's `OrderFilled` event"). It calls your URL when that happens, again when it is final, and once more if a reorg takes it back.

- **Chain-agnostic core.** Everything chain-specific sits behind one small trait. Every EVM chain is a config entry; a new chain family is one file ([docs/ADAPTERS.md](docs/ADAPTERS.md)).
- **Reorg-aware.** Events move through `included` → `confirmed`, or `included` → `reorged`. You choose which stages you hear about.
- **Reliable delivery.** At-least-once, HMAC-signed, exponential backoff over roughly a day, stable delivery ids for deduplication, manual replay.
- **No vendor.** Bring your own RPC endpoints, with automatic failover between them. State is a single file on a volume.

The EVM and Solana adapters have integration tests for reorgs, finality, and restart recovery. The [Anvil reorg test](tests/anvil_reorg.rs) runs against a local EVM node in CI.

## Anvil reorg demo

![Terminal replay of the local Anvil test showing inclusion, retraction, and confirmation](docs/anvil-reorg.gif)

The [integration test](tests/anvil_reorg.rs) mines a transfer, reverts to a snapshot, and confirms a different transfer on the replacement block.

## Benchmark

Five release-mode runs at [`476dbdd`](https://github.com/Cypher-CP0/chainbell/commit/476dbdd), on an Intel Core i5-12500H in Docker Desktop on WSL2 Linux with 11.7 GiB of memory visible to Linux. The test uses one subscription, a simulated EVM RPC server, in-memory SQLite, and a local HTTP receiver with a two-delivery per-host limit. The results describe this local workload.

| Metric | Median (range) |
| --- | ---: |
| Catch-up throughput, 10,000 blocks | 142,988 (119,214–195,772) blocks/s |
| Signed webhook throughput, 1,000 deliveries per run | 983 (862–1,112) webhooks/s |
| Poll-to-webhook latency, p50 | 14.1 (12.6–15.7) ms |
| Poll-to-webhook latency, p99 | 29.5 (24.0–33.4) ms |
| Peak RSS of the full test process | 21.9 (21.4–21.9) MiB |

```bash
cargo test --locked --release --test evm_flow benchmark_evm_catch_up_and_webhook_latency -- --ignored --nocapture
```

## Quick start

For a signed Kubernetes deployment with online and offline verification, see the [Zarf release guide](release-demo/README.md).

Generate a 32-byte encryption key once with `openssl rand -hex 32`. Store it as `CHAINBELL_ENCRYPTION_KEY` in your environment, a protected and git-ignored `.env` file, or a secret manager. Keep the same key across restarts.

```bash
docker compose up -d
docker compose logs chainbell | grep "API key"     # generated on first start
```

or without compose:

```bash
docker build -t chainbell .
docker run -d -p 127.0.0.1:8080:8080 -e CHAINBELL_ENCRYPTION_KEY -v chainbell-data:/data chainbell
```

For the standalone Docker command, export the key in your shell first. Compose publishes the API on the host loopback interface by default.

With no config file it watches Ethereum, Base, Polygon and Solana through public, rate-limited endpoints. That is enough to try it; see [Configuration](#configuration) for real use.

Create a subscription:

```bash
export KEY=cb_...   # from the logs, or set CHAINBELL_API_KEY yourself

# USDC arriving at an address on Ethereum
curl -X POST localhost:8080/v1/subscriptions \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" -d '{
    "chain": "ethereum",
    "kind": "token_transfer",
    "filter": {
      "token": "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48",
      "to": "0xYourAddress..."
    },
    "webhook_url": "https://your-app.example/hooks/chainbell",
    "deliver_on": ["included", "confirmed"]
  }'
```

The response contains a `secret` (returned on creation or rotation) for verifying signatures. Check your endpoint is reachable and verifying correctly:

```bash
curl -X POST localhost:8080/v1/subscriptions/sub_.../test -H "Authorization: Bearer $KEY"
```

[`examples/receiver.py`](examples/receiver.py) verifies signatures, rejects stale requests, and deduplicates by delivery ID within the running process.

## Upgrading from v0.1.0

1. Stop the old service so SQLite can finish writing. Review `storage.retention_days` before starting the new service, since the retention sweep can remove older settled events. Save a backup of the **whole data volume**, including any WAL files. Keep this backup private because v0.1.0 stored signing secrets in plaintext.
2. Generate and back up a persistent `CHAINBELL_ENCRYPTION_KEY` separately from the database and its backups. Rehearse the upgrade on a copy of the volume with test endpoints.
3. Start v0.2.0 with the same volume and the key. It runs migrations at startup, encrypts existing webhook signing secrets, and retains subscriptions, cursors, events, and delivery history. The startup log reports the schema migration. Check the health endpoint and send a signed test ping with an existing subscription.
4. To roll back, stop v0.2.0 and restore the pre-upgrade volume backup before starting v0.1.0.

Keep the key out of the data volume, the image, and Git. A file-backed database requires its original key to start. If the key is lost, the subscription records still exist in SQLite but the old signing secrets cannot be recovered. Restore the key from its separate backup if available. Otherwise, recover the non-secret subscription settings from a private copy of the database, recreate the subscriptions in a fresh database with a new key, and update every receiver with its new signing secret. `rotate-secret` changes a subscription's secret after the service starts. See [Security](SECURITY.md) for the threat model.

### Local development

The standard Compose file rejects private, loopback, and link-local webhook targets. For a receiver on your development machine, run the example with a test secret in `CHAINBELL_WEBHOOK_SECRET` and use the development override:

```bash
python3 examples/receiver.py
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d
```

Use `http://host.docker.internal:9000/hook` as the subscription URL. The override sets `ALLOW_PRIVATE_WEBHOOKS=true`. Use it only for local development.

## What you can subscribe to

The same two kinds work on every chain family, with the same payload shape:

| Kind | Filter | Fires when |
|---|---|---|
| `token_transfer` | `token?`, `from?`, `to?` | A fungible token moves (ERC-20, SPL, Token-2022) |
| `native_transfer` | `from?`, `to?` | The chain's native coin moves (ETH, SOL, ...) |

Plus family-specific kinds:

| Family | Kind | Filter | Fires when |
|---|---|---|---|
| `evm` | `log` | `address?`, `event?`, `topics?` | A contract emits a matching log |
| `solana` | `address_activity` | `address` | Any transaction mentions the address |

For EVM logs, give a human-readable signature and the arguments are decoded for you:

```json
{
  "chain": "base",
  "kind": "log",
  "filter": {
    "address": "0xPoolAddress...",
    "event": "Swap(address indexed sender, uint256 amount0In, uint256 amount1In, uint256 amount0Out, uint256 amount1Out, address indexed to)"
  },
  "webhook_url": "https://your-app.example/hooks/swaps"
}
```

Solana example, any token arriving in a wallet:

```json
{
  "chain": "solana",
  "kind": "token_transfer",
  "filter": { "to": "YourWalletAddress..." },
  "webhook_url": "https://your-app.example/hooks/chainbell",
  "deliver_on": ["included", "confirmed"]
}
```

Subscriptions receive events from the moment they are created.

## The webhook

```http
POST /hooks/chainbell
Content-Type: application/json
X-Chainbell-Delivery: dlv_3f0c...
X-Chainbell-Timestamp: 1794349432
X-Chainbell-Signature: v1=5d41402abc...
```

```json
{
  "id": "dlv_3f0c...",
  "type": "event.confirmed",
  "created_at": 1794349430,
  "subscription_id": "sub_05b3...",
  "event": {
    "id": "evt_9a1e...",
    "chain": "ethereum",
    "family": "evm",
    "kind": "token_transfer",
    "block_number": 21000000,
    "block_hash": "0x...",
    "tx_hash": "0x...",
    "timestamp": 1794349300,
    "data": {
      "token": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
      "from": "0x...",
      "to": "0x...",
      "amount": "25000000",
      "log_index": 112
    }
  }
}
```

Amounts are raw base units as decimal strings (they do not fit in JSON numbers). Solana token events also carry `decimals`.

| `type` | Meaning |
|---|---|
| `event.included` | Seen in a block. Fast, but can still be undone. |
| `event.confirmed` | Final: `confirmations` blocks deep on EVM, `finalized` on Solana. |
| `event.reorged` | Something you were told about is no longer on the chain. Same `event.id` as before. |
| `ping` | Sent by the `/test` endpoint. `event` is null. |

`deliver_on` defaults to `["confirmed"]`. Add `"included"` for a fast first notification. `event.reorged` is always sent to anyone who may have received an earlier stage. If a transaction is re-included in a different block after a reorg, that is a new event with a new id.

### Verifying the signature

The signature is `HMAC-SHA256(secret, "<timestamp>.<raw body>")`, hex-encoded, prefixed `v1=`. Verify against the raw bytes, before parsing JSON, and reject old timestamps.

```js
// Node
import crypto from "node:crypto";

function verify(secret, headers, rawBody) {
  const ts = headers["x-chainbell-timestamp"];
  if (Math.abs(Date.now() / 1000 - Number(ts)) > 300) return false;
  const expected = "v1=" + crypto.createHmac("sha256", secret).update(`${ts}.`).update(rawBody).digest("hex");
  const got = headers["x-chainbell-signature"] ?? "";
  return got.length === expected.length && crypto.timingSafeEqual(Buffer.from(got), Buffer.from(expected));
}
```

```python
# Python
import hashlib, hmac, time

def verify(secret: str, headers, raw_body: bytes) -> bool:
    ts = headers.get("X-Chainbell-Timestamp", "")
    if not ts.isdigit() or abs(time.time() - int(ts)) > 300:
        return False
    expected = "v1=" + hmac.new(secret.encode(), ts.encode() + b"." + raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(headers.get("X-Chainbell-Signature", ""), expected)
```

### Delivery guarantees

- **At-least-once.** Answer with any 2xx within the timeout (10 s by default). Anything else is retried after roughly 5 s, 15 s, 1 min, 5 min, 15 min, 1 h, 3 h, 6 h, 12 h, then marked `dead`.
- **Deduplicate on `id`.** It is the same across retries of one delivery.
- **Ordering is best-effort.** Retries can arrive out of order; use `block_number` and the stage if order matters.
- **Downtime is covered.** The scan position is stored with the events in one transaction, so after a restart chainbell resumes from the last committed cursor. If it stops after a receiver accepts a delivery and before SQLite records that acknowledgement, the receiver may see that delivery ID again.
- Dead deliveries can be replayed: `POST /v1/deliveries/{id}/retry`.

## Configuration

Mount a file at `/etc/chainbell/chainbell.toml` (start from [`chainbell.example.toml`](chainbell.example.toml)):

```toml
[[chains]]
id = "arbitrum"                    # your name for it; subscriptions use this
family = "evm"
rpc_urls = [                       # tried in order, automatic failover
  "https://arb-mainnet.g.alchemy.com/v2/${ALCHEMY_KEY}",
  "https://arb1.arbitrum.io/rpc",
]
confirmations = 20
poll_interval_ms = 1000

[[chains]]
id = "solana"
family = "solana"
rpc_urls = ["https://mainnet.helius-rpc.com/?api-key=${HELIUS_KEY}"]
commitment = "confirmed"           # or "finalized"
```

`${VAR}` is replaced from the environment, so keys stay out of the file.

| Env var | Purpose |
|---|---|
| `CHAINBELL_ENCRYPTION_KEY` | Required for file-backed storage. A persistent 32-byte key as 64 hexadecimal characters. |
| `ALLOW_PRIVATE_WEBHOOKS` | Defaults to false. Enable only when developing with a private webhook receiver. |
| `CHAINBELL_API_KEY` | API bearer token. If unset, one is generated, stored, and logged once. |
| `CHAINBELL_CONFIG` | Config path. Default: `./chainbell.toml`, then `/etc/chainbell/chainbell.toml`, then built-in defaults. |
| `CHAINBELL_DB` | Database path. `/data/chainbell.db` in the image. |
| `CHAINBELL_BIND` | Listen address. `0.0.0.0:8080` in the image. |
| `RUST_LOG` | Log level, e.g. `debug`. |

EVM options: `confirmations` (12), `reorg_depth` (64, always kept above `confirmations`), `max_block_range` (up to 100 blocks per `eth_getLogs` while catching up). The adapter shrinks the request range when an RPC provider rejects its range or result size.

Delivery options in `[delivery]` include `per_host_concurrency` (2 by default) and `auto_pause_after_secs` (21,600 by default, or 0 to disable). Auto-paused endpoints retain queued work. Resuming a subscription clears the automatic pause for that endpoint.

## API

All `/v1` routes need `Authorization: Bearer <key>`.

| Method | Path | |
|---|---|---|
| `GET` | `/healthz` | Liveness, no auth |
| `GET` | `/metrics` | Prometheus metrics for chain lag, ingestion, RPC errors, and webhook delivery, no auth |
| `GET` | `/v1/chains` | Configured chains, head, final height, last error |
| `POST` | `/v1/subscriptions` | Create; returns the signing secret once |
| `GET` | `/v1/subscriptions` | List (`?chain=`) |
| `GET` `DELETE` | `/v1/subscriptions/{id}` | Fetch, delete |
| `POST` | `/v1/subscriptions/{id}/pause` · `/resume` | Stop and restart matching and delivery |
| `POST` | `/v1/subscriptions/{id}/test` | Send a signed `ping` and report the result |
| `POST` | `/v1/subscriptions/{id}/rotate-secret` | Replace the signing secret and return the new value once |
| `GET` | `/v1/events` | Recent events (`?chain=`, `?subscription_id=`, `?limit=`) |
| `GET` | `/v1/deliveries` | Delivery log (`?subscription_id=`, `?status=pending\|delivered\|dead\|cancelled`) |
| `POST` | `/v1/deliveries/{id}/retry` | Re-queue a dead or pending delivery |

## Architecture

```mermaid
flowchart LR
    RPC[(RPC endpoints)] --> Adapter[Chain adapter]
    Adapter -->|Events, retractions, and cursor| DB[(SQLite)]
    DB --> Settlement[Finality and reorg settlement]
    Settlement --> DB
    DB --> Delivery[Delivery workers]
    Delivery -->|HMAC-signed webhook| Receiver[Webhook receiver]
    API[REST API] --> DB
```

### Design decisions

- **Deterministic event IDs.** An adapter derives the same event ID when it scans the same chain occurrence again. SQLite uses those IDs to avoid creating duplicate event records and delivery jobs after a restart.
- **Atomic cursor updates.** The poll commits events, retractions, queued webhook jobs, and the scan cursor in one transaction. Restarting from the stored cursor therefore sees all of that poll's work or reprocesses it.
- **Finality by chain family.** EVM tracks recent block hashes and walks back on a reorg. Solana checks per-transaction status. Both adapters report the same event lifecycle, so receivers can handle inclusion, confirmation, and retraction consistently.
- **Reorgs during delivery.** A reorg can occur while a worker is waiting for the receiver to answer. When the worker records that attempt, it checks the event again and queues a retraction if the receiver may have seen it.
- **At-least-once delivery.** A receiver can accept a webhook before chainbell records the acknowledgement. Retries reuse the delivery ID so the receiver can process it idempotently.
- **One SQLite database.** An embedded database keeps deployments small and lets the scanner and delivery queue share a transaction boundary. Multiple writers would require a shared store and coordination for delivery ownership.

## Chain support

| Family | Chains | Status |
|---|---|---|
| `evm` | Ethereum, Base, Arbitrum, Optimism, Polygon, BNB Chain, Avalanche C-Chain, and any other EVM chain | Built in |
| `solana` | Solana and SVM forks that keep its RPC | Built in |
| Bitcoin-style (BTC, LTC, DOGE), Cosmos SDK, Move (Sui, Aptos), Tron, TON, NEAR, Substrate, Starknet | | Not yet: one adapter each, see [docs/ADAPTERS.md](docs/ADAPTERS.md) |

## Known limitations

- **EVM native transfers are top-level only.** ETH moved by a contract mid-transaction (an "internal transfer") emits no log and is not seen. Catching those needs a tracing endpoint.
- **EVM native subscriptions cost more RPC.** They read full blocks instead of filtered logs.
- **Solana follows addresses, not blocks.** Token subscriptions need a wallet in `from` or `to`; a mint on its own cannot be followed efficiently on public RPC.
- **Solana counterparties are best-effort.** Transfers are derived from balance changes, so `amount` is exact whatever program moved the funds, but the other party is only filled in when it is unambiguous.
- **Single node.** Each SQLite database is intended for one chainbell instance.

## Roadmap

- Backfill from a past block (`from_block`) per subscription
- More chain families (Bitcoin-style first)
- Postgres storage for multi-instance deployments
- Storage encryption key rotation
- WebSocket subscriptions where the endpoint supports them, for lower latency

## Development

```bash
cargo test      # unit tests plus end-to-end tests against mock EVM and Solana nodes
cargo run       # set CHAINBELL_ENCRYPTION_KEY for file-backed storage
```

MIT licensed.
