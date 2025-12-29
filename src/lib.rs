//! High-throughput distributed double-entry ledger.
//!
//! Architecture: LMAX Disruptor (single-threaded core), leader-follower replication,
//! async indexing.

pub mod consensus;
pub mod core;
pub mod net;
pub mod pipeline;
pub mod storage;

pub use core::{Account, ArchivedBatch, Batch, Command, LedgerError, LedgerState, Transaction};
pub use pipeline::{PipelineConfig, PipelineHandle};
pub use storage::{WalReader, WalWriter};
