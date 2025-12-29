# ledger-rs

High-throughput distributed double-entry ledger in Rust.

**Target:** 100k+ TPS with durability and replication.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                          LMAX-Style Pipeline                        │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  TCP Client ──▶ InputQueue ──▶ Sequencer ──▶ JournalQueue           │
│                                    │                                │
│                                    ▼                                │
│                              Durability ──▶ WAL (fdatasync)         │
│                                    │                                │
│                                    ▼                                │
│                              LogicQueue ──▶ Processor (LedgerState) │
│                                    │                                │
│                                    ▼                                │
│                            ResponseQueue ──▶ TCP Client             │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘
```

- **Sequencer:** Batches commands, assigns batch IDs and fencing tokens
- **Durability:** Writes to WAL with group commit (single `fsync` per batch)
- **Processor:** Applies batches to the in-memory ledger state machine
- **Channels:** `crossbeam-channel` MPMC for minimal latency

## Features

- ✅ **Deterministic State Machine:** Pure, I/O-free `LedgerState` with FxHashMap
- ✅ **Zero-Copy Serialization:** `rkyv` for fast serialization/deserialization
- ✅ **Group Commit WAL:** Batched writes with single `fsync` per batch
- ✅ **WAL Recovery:** CRC-validated replay on startup
- ✅ **Fencing Tokens:** Prevents split-brain with leader election
- ✅ **TCP Server:** Length-prefixed codec with `tokio-util`
- ✅ **File-Based Lease:** Stub for leader election (swap for DynamoDB in production)

## Quick Start

```bash
# Build
cargo build --release

# Run tests
cargo test

# Run benchmarks
cargo bench

# Start server
cargo run --release
```

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `LEDGER_BIND_ADDR` | `127.0.0.1:9000` | TCP bind address |
| `LEDGER_DATA_DIR` | `./data` | Data directory for WAL and lease |
| `LEDGER_BATCH_SIZE` | `1000` | Max commands per batch |
| `LEDGER_NODE_ID` | `node-<pid>` | Node identifier |
| `RUST_LOG` | `info` | Log level |

## Wire Protocol

```
Client → Server: [Length (4b LE)][rkyv ClientMessage]
Server → Client: [Length (4b LE)][rkyv ServerMessage]
```

### ClientMessage

- `Command { request_id, command }` — Execute a ledger command
- `Ping { seq }` — Health check

### ServerMessage

- `Response { request_id, batch_id, result }` — Command result
- `Pong { seq }` — Ping response
- `Error { message }` — Error

## Project Structure

```
src/
├── core/
│   ├── mod.rs          # Domain types: Account, Transaction, Command, Batch
│   └── engine.rs       # LedgerState state machine
├── storage/
│   ├── wal.rs          # Group commit WAL writer
│   └── log_reader.rs   # WAL recovery iterator
├── pipeline.rs         # Sequencer, Durability, Processor stages
├── net/
│   ├── codec.rs        # Length-prefixed rkyv codec
│   └── server.rs       # TCP server
├── consensus/
│   └── lease.rs        # File-based lease manager (stub)
├── lib.rs              # Library exports
└── main.rs             # Entry point

benches/
└── engine_bench.rs     # Criterion benchmarks

tests/
└── determinism.rs      # Determinism verification tests
```

## Next Steps (Post-MVP)

1. **Replication Protocol** (`src/replication/`)
   - Custom TCP frame format with fencing tokens
   - Pipelining with barrier for durability

2. **DynamoDB Lease Manager**
   - Replace file-based stub with `aws-sdk-dynamodb`
   - Distributed leader election

3. **Postgres Indexer** (`src/indexer/`)
   - Async `COPY` for bulk insert
   - Overflow file buffer for Postgres downtime

4. **Jepsen-style Chaos Testing**
   - Leader failover under load
   - No acknowledged transaction loss

## License

MIT
