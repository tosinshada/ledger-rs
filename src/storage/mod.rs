//! Storage layer: Write-Ahead Log.

mod log_reader;
pub mod wal;

pub use log_reader::WalReader;
pub use wal::{WalConfig, WalEntry, WalWriter};
