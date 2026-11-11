# chainbell

Self-hosted on-chain events, delivered to your backend as signed webhooks. One container, one SQLite file, any chain.

You tell it what to watch ("USDC sent to this address on Base", "any token arriving in this Solana wallet", "this contract's `OrderFilled` event"). It calls your URL when that happens, again when it is final, and once more if a reorg takes it back.

- **Chain-agnostic core.** Everything chain-specific sits behind one small trait. Every EVM chain is a config entry; a new chain family is one file ([docs/ADAPTERS.md](docs/ADAPTERS.md)).
- **Reorg-aware.** Events move through `included` → `confirmed`, or `included` → `reorged`. You choose which stages you hear about.
- **Reliable delivery.** At-least-once, HMAC-signed, exponential backoff over roughly a day, stable delivery ids for deduplication, manual replay.
- **No vendor.** Bring your own RPC endpoints, with automatic failover between them. State is a single file on a volume.

> **Status: v0.1.** The EVM and Solana adapters are covered by end-to-end tests against simulated nodes (reorgs, finality, dropped transactions, downtime catch-up). Run it against your own endpoints on a testnet before trusting it with money.

## Quick start

```bash
docker compose up -d
docker compose logs chainbell | grep "API key"     # generated on first start
```

or without compose:

```bash
docker build -t chainbell .
docker run -d -p 8080:8080 -v chainbell-data:/data chainbell
```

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

The response contains a `secret` (shown only this once) for verifying signatures. Check your endpoint is reachable and verifying correctly:

```bash
curl -X POST localhost:8080/v1/subscriptions/sub_.../test -H "Authorization: Bearer $KEY"
```

`examples/receiver.py` is a complete receiver in 50 lines of standard-library Python.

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
- **Downtime is covered.** The scan position is stored with the events in one transaction, so after a restart chainbell resumes where it stopped and catches up without gaps or repeats.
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
| `CHAINBELL_API_KEY` | API bearer token. If unset, one is generated, stored, and logged once. |
| `CHAINBELL_CONFIG` | Config path. Default: `./chainbell.toml`, then `/etc/chainbell/chainbell.toml`, then built-in defaults. |
| `CHAINBELL_DB` | Database path. `/data/chainbell.db` in the image. |
| `CHAINBELL_BIND` | Listen address. `0.0.0.0:8080` in the image. |
| `RUST_LOG` | Log level, e.g. `debug`. |

EVM options: `confirmations` (12), `reorg_depth` (64, always kept above `confirmations`), `max_block_range` (100 blocks per `eth_getLogs` while catching up).

## API

All `/v1` routes need `Authorization: Bearer <key>`.

| Method | Path | |
|---|---|---|
| `GET` | `/healthz` | Liveness, no auth |
| `GET` | `/v1/chains` | Configured chains, head, final height, last error |
| `POST` | `/v1/subscriptions` | Create; returns the signing secret once |
| `GET` | `/v1/subscriptions` | List (`?chain=`) |
| `GET` `DELETE` | `/v1/subscriptions/{id}` | Fetch, delete |
| `POST` | `/v1/subscriptions/{id}/pause` · `/resume` | Stop and restart matching and delivery |
| `POST` | `/v1/subscriptions/{id}/test` | Send a signed `ping` and report the result |
| `GET` | `/v1/events` | Recent events (`?chain=`, `?subscription_id=`, `?limit=`) |
| `GET` | `/v1/deliveries` | Delivery log (`?subscription_id=`, `?status=pending\|delivered\|dead\|cancelled`) |
| `POST` | `/v1/deliveries/{id}/retry` | Re-queue a dead or pending delivery |

## Chain support

| Family | Chains | Status |
|---|---|---|
| `evm` | Ethereum, Base, Arbitrum, Optimism, Polygon, BNB Chain, Avalanche C-Chain, and any other EVM chain | Built in |
| `solana` | Solana and SVM forks that keep its RPC | Built in |
| Bitcoin-style (BTC, LTC, DOGE), Cosmos SDK, Move (Sui, Aptos), Tron, TON, NEAR, Substrate, Starknet | | Not yet: one adapter each, see [docs/ADAPTERS.md](docs/ADAPTERS.md) |

## Things to know

- **EVM native transfers are top-level only.** ETH moved by a contract mid-transaction (an "internal transfer") emits no log and is not seen. Catching those needs a tracing endpoint.
- **EVM native subscriptions cost more RPC.** They read full blocks instead of filtered logs.
- **Solana follows addresses, not blocks.** Token subscriptions need a wallet in `from` or `to`; a mint on its own cannot be followed efficiently on public RPC.
- **Solana counterparties are best-effort.** Transfers are derived from balance changes, so `amount` is exact whatever program moved the funds, but the other party is only filled in when it is unambiguous.
- **Webhook targets are not restricted.** Whoever holds the API key can make chainbell POST to any URL it can reach, including your internal network. Keep the key private and the API port off the public internet.
- **Single node.** SQLite keeps this to one instance. Fine for thousands of subscriptions; not a multi-region service.

## Roadmap

- Backfill from a past block (`from_block`) per subscription
- More chain families (Bitcoin-style first)
- Postgres storage for multi-instance deployments
- Prometheus metrics
- WebSocket subscriptions where the endpoint supports them, for lower latency

## Development

```bash
cargo test      # unit tests plus end-to-end tests against mock EVM and Solana nodes
cargo run       # uses ./chainbell.toml if present
```

MIT licensed.
