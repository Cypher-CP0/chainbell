# Adding a chain

## An EVM chain: no code

Any chain that answers `eth_blockNumber`, `eth_getBlockByNumber` and `eth_getLogs` works with the existing adapter. Add a block to `chainbell.toml`:

```toml
[[chains]]
id = "optimism"
family = "evm"
rpc_urls = ["https://mainnet.optimism.io"]
confirmations = 30
poll_interval_ms = 2000
```

Pick `confirmations` for the chain's finality: deep enough that a reorg past it is something you are willing to treat as impossible.

## A new chain family: one file

Everything the core knows about a chain goes through this trait (`src/adapter/mod.rs`):

```rust
#[async_trait]
pub trait ChainAdapter: Send + Sync + 'static {
    fn family(&self) -> &'static str;
    fn kinds(&self) -> &'static [&'static str];
    fn validate(&self, kind: &str, filter: &Value) -> Result<Value>;
    async fn poll(&self, cursor: Option<Value>, subs: &[Subscription]) -> Result<PollOutput>;
    async fn settle(&self, pending: &[ChainEvent], final_height: u64) -> Result<Vec<(String, Verdict)>>; // optional
}
```

The core calls `poll` on a timer, stores what comes back in one database transaction, and then asks `settle` about events that have reached the final height. Storage, deduplication, the `included` / `confirmed` / `reorged` lifecycle, signing and retries are all shared. An adapter only answers "what happened on this chain since last time?"

### The contract

**`validate(kind, filter)`** runs once when a subscription is created. Reject anything malformed with a message a user can act on, and return the filter normalized (canonical address casing, defaults filled in). Support `token_transfer` and `native_transfer` with `from` / `to` / `token` if the chain has those concepts, so the same subscription shape works everywhere. Add family-specific kinds for anything else.

**`poll(cursor, subs)`** returns a `PollOutput`:

| Field | Meaning |
|---|---|
| `events` | Newly seen events, each with the ids of the subscriptions it matched |
| `orphaned_blocks` | Hashes of blocks you reported events from that are no longer canonical |
| `head` | Current chain height |
| `final_height` | Everything at or below this is final |
| `cursor` | Your state, any JSON. You get it back next time |
| `more` | `true` if you stopped early and want to be called again immediately |

Rules:

1. **Event ids must be deterministic.** Build them with `model::event_id(&[...])` from whatever uniquely identifies the occurrence. If the core fails to persist a poll, you will be called again with the same cursor and must produce the same ids; that is the whole deduplication mechanism. On chains with reorgs, include the block hash, so a transaction re-included in another block is a distinct event.
2. **Never advance the cursor past something you have not reported.** If an RPC call fails midway, return `Err`. Nothing is saved and the same cursor comes back.
3. **Start at the head.** With `cursor == None`, record the current position and return no events. With no subscriptions, stay at the head cheaply.
4. **Bound the work per poll** and set `more = true` when behind, so one slow chain cannot stall and progress is saved incrementally.
5. **Put matching in the adapter.** You know what a filter means; the core does not.

**Reorgs.** There are two ways to handle them; use whichever fits the chain.

- *Block-hash tracking* (EVM, and what Bitcoin-style and Cosmos chains should do): keep recent `(height, hash)` pairs in the cursor, re-check the tip each poll, walk back to the common ancestor on a mismatch, and list the abandoned hashes in `orphaned_blocks`. The core marks every event with one of those `block_hash` values as `reorged`. Leave `settle` at its default, which finalizes by height.
- *Per-transaction status* (Solana): leave `block_hash` as `None`, and override `settle` to look each pending transaction up and return `Final`, `Pending` or `Dropped`.

### Skeleton

```rust
// src/adapter/bitcoin.rs
pub struct BitcoinAdapter { chain: String, rpc: RpcClient, confirmations: u64 }

#[derive(Default, Serialize, Deserialize)]
struct Cursor { next: u64, recent: Vec<(u64, String)> }

#[async_trait]
impl ChainAdapter for BitcoinAdapter {
    fn family(&self) -> &'static str { "bitcoin" }
    fn kinds(&self) -> &'static [&'static str] { &["native_transfer"] }

    fn validate(&self, kind: &str, filter: &Value) -> Result<Value> {
        // check kind == "native_transfer", parse filter["to"] as an address, return it normalized
    }

    async fn poll(&self, cursor: Option<Value>, subs: &[Subscription]) -> Result<PollOutput> {
        let head: u64 = /* getblockcount */;
        let mut cur: Cursor = /* parse, or start at head + 1 */;
        let orphaned = /* compare cur.recent tip against getblockhash; pop until they agree */;
        // for each height from cur.next up to a bounded limit:
        //   getblock(hash, 2); for each output paying a watched address, emit
        //   ChainEvent { id: event_id(&[chain, "native_transfer", block_hash, txid, vout]), .. }
        Ok(PollOutput { events, orphaned_blocks: orphaned, head,
                        final_height: (head + 1).saturating_sub(self.confirmations),
                        cursor: serde_json::to_value(cur)?, more })
    }
}
```

`RpcClient` (`src/rpc.rs`) is a plain JSON-RPC client with endpoint failover and works for any chain that speaks JSON-RPC over HTTP. Chains with REST or gRPC APIs can use `reqwest` directly.

### Register it

One arm in `adapter::build` (`src/adapter/mod.rs`):

```rust
"bitcoin" => Ok(Arc::new(bitcoin::BitcoinAdapter::from_config(cfg)?)),
```

Family-specific settings come from the chain's config block via `cfg.opt_u64("confirmations")` and `cfg.opt_str(...)`; no changes to the config types are needed.

### Test it

`tests/evm_flow.rs` and `tests/solana_flow.rs` show the pattern: a small in-memory fake of the chain's RPC served over HTTP, the real adapter pointed at it, and assertions on the webhooks a receiver actually gets. At minimum cover:

- nothing is replayed from before the subscription existed
- an event is delivered once, however many times `poll` runs
- a reorg (or dropped transaction) produces `event.reorged` and the replacement event
- catching up after downtime neither skips nor repeats
