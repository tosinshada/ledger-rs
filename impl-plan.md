# Implementation Plan: High-Throughput Distributed Ledger (Rust)

## Project Overview

**Goal:** Build a 100k+ TPS double-entry ledger service.
**Architecture:** LMAX Disruptor (Single-Threaded Core), Leader-Follower Replication, Async Indexing.
**Durability:** Group Commit WAL + Synchronous Replication Barrier.
**HA Strategy:** DynamoDB Lease for Leader Election.

---

## Phase 1: Core Domain & State Machine (Pure Rust)

*Goal: Build the deterministic business logic. No I/O allowed here.*

### 1.1 Data Structures

* **Action:** Define `Account`, `Transaction`, `Balance`.
* **Optimization:** Use `rkyv` for zero-copy deserialization or `bincode` for speed.
* **Memory:** Avoid `String` in hot paths. Use `u128` for IDs and fixed-size arrays or `SmartString` if necessary.

```rust
// Constraint: Must be deterministic. 
// Do not use SystemTime::now() inside the logic; accept `timestamp` as an input field.
struct Transaction {
    id: u128,
    account_debit: u128,
    account_credit: u128,
    amount: u64,
    timestamp: u64, // Epoch micros
}

enum Command {
    Transfer(Transaction),
    CreateAccount(u128),
}

```

### 1.2 The Ledger Engine

* **Action:** Implement `LedgerState` struct holding `HashMap<u128, Account>`.
* **Interface:** `pub fn apply_batch(&mut self, batch: &[Command]) -> Vec<Result>`.
* **Constraint:** This must process 1 million ops/sec in a micro-benchmark (single core).

---

## Phase 2: The Journal (Write-Ahead Log)

*Goal: High-throughput disk persistence using Group Commits.*

### 2.1 The WAL Writer

* **Action:** Create a `WalWriter` struct.
* **Mechanism:**
1. Accept `Bytes` from a channel.
2. Buffer them into a 4KB-16KB page.
3. Write to an append-only file (e.g., `journal-001.dat`).
4. Call `fsync` (or `fdatasync`) **only once** per batch.


* **Recovery:** Implement a `WalReader` iterator to replay the log on startup.

---

## Phase 3: The Replication Protocol

*Goal: Stream batches to the Follower and wait for ACKs.*

### 3.1 Custom Wire Protocol

* **Action:** Define a lightweight TCP frame format using `tokio-util` Codec.
* **Frame Spec:**
* `[Length (4b)][Type (1b)][FencingToken (8b)][Payload (N)]`


* **Type Enum:** `Heartbeat`, `BatchData`, `BatchAck`, `SnapshotRequest`.

### 3.2 The Replication Streamer

* **Action:** Implement a `Replicator` actor.
* **Logic:**
* Maintain a persistent TCP connection to the Follower.
* **Pipelining:** Send `Batch N`. Do *not* block sending `Batch N+1`.
* **Barrier:** Maintain a `highest_acked_index`. If the main sequencer tries to commit `Batch N` but `highest_acked_index < N`, block the sequencer.



---

## Phase 4: High Availability (Leader Election)

*Goal: Prevent Split-Brain using DynamoDB.*

### 4.1 The Lease Manager

* **Action:** Implement `LeaseManager` using `aws-sdk-dynamodb`.
* **Loop (Every 1s):**
* **Leader Mode:** `UpdateItem` (Condition: `Owner=Me`). Update TTL.
* **Follower Mode:** `GetItem`. If `Expired`, attempt `PutItem` (Condition: `Owner!=Me OR Expired`).


* **Fencing:** On successful lease acquisition, increment a `fencing_token` in DynamoDB. This token must be injected into every `Batch` created in Phase 3.

---

## Phase 5: The "LMAX" Pipeline (The Glue)

*Goal: Wire the stages together using bounded channels.*

### 5.1 Pipeline Stages

Use `crossbeam-channel` or `flume` (MPMC).

1. **Ingress (Tokio):** TCP Server accepts client requests -> Pushes to `InputQueue`.
2. **Sequencer (Thread 1):**
* Pulls from `InputQueue`.
* Groups requests into a `Batch`.
* Assigns `BatchID` and `FencingToken`.
* Pushes to `JournalQueue`.


3. **Durability (Thread 2):**
* Pulls from `JournalQueue`.
* **Parallel Action:** Writes to Disk WAL **AND** Sends to `Replicator`.
* **Wait:** Blocks until *both* Disk and Replicator confirm.
* Pushes to `LogicQueue`.


4. **Processor (Thread 3):**
* Pulls from `LogicQueue`.
* Runs `LedgerState::apply_batch()`.
* Pushes results to `ResponseQueue`.


5. **Egress (Tokio):**
* Pulls from `ResponseQueue`.
* Sends ACKs back to clients.



---

## Phase 6: The Async Indexer (Postgres)

*Goal: Ingest data without slowing down the leader.*

### 6.1 The Follower Node Logic

* **Role:** The Follower acts as the "Read Replica" generator.
* **Action:** When the Follower receives and writes a batch to its own disk, it *also* clones the batch to an `IndexerQueue`.

### 6.2 The Postgres Sink

* **Action:** Create a separate binary or thread `PostgresWriter`.
* **Logic:**
* Accumulate events into a CSV-like buffer in memory.
* Every 500ms or 10k rows, execute `COPY transactions FROM STDIN` using `rust-postgres`.
* **Failure Mode:** If Postgres is down, buffer to a local "overflow" file. Do not crash the Follower.



---

## Phase 7: Testing & Verification

### 7.1 Determinism Test

* Generate 10,000 random transactions.
* Run them through the `Ledger` engine. Save the final hash of all balances.
* Run them again. Assert hash is identical.

### 7.2 Jepsen-style Chaos

* Spawn Leader + Follower locally.
* Run a load generator (50k TPS).
* **Scenario:** `kill -9` the Leader process.
* **Assert:**
1. Follower detects lease expiry (approx 3s).
2. Follower takes over.
3. No acknowledged transactions are lost (checked via client logs).



---

## Technical Stack Summary for Agent

* **Language:** Rust (Stable)
* **Async Runtime:** `tokio` (net, fs), `tokio-util` (codecs)
* **CPU Channels:** `crossbeam-channel`
* **Serialization:** `bincode` or `rkyv`
* **Database:** `tokio-postgres`
* **Cloud:** `aws-sdk-dynamodb`
* **Error Handling:** `thiserror`, `anyhow`

## File Structure Skeleton

```text
/src
  /core
    mod.rs       (Domain types)
    engine.rs    (The state machine)
  /storage
    wal.rs       (Disk writing)
    log_reader.rs
  /replication
    protocol.rs  (Wire format)
    client.rs    (Follower logic)
    server.rs    (Leader logic)
  /consensus
    lease.rs     (DynamoDB locking)
  /indexer
    postgres.rs  (COPY command wrapper)
  main.rs        (Pipeline wiring)

```