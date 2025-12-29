//! Write-Ahead Log (WAL) writer with group commit.
//!
//! Design:
//! - Receives serialized batches via crossbeam channel
//! - Buffers into pages (4-16KB)
//! - Single fdatasync per group of writes
//! - Entry format: [len:u32][rkyv bytes][crc:u32]

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{bounded, Receiver, Sender, TrySendError};
use thiserror::Error;

/// WAL configuration.
#[derive(Debug, Clone)]
pub struct WalConfig {
    /// Directory for WAL files.
    pub dir: PathBuf,
    /// Target buffer size before flush (bytes).
    pub buffer_size: usize,
    /// Max time to wait before flushing (even if buffer not full).
    pub flush_interval: Duration,
    /// Channel capacity for incoming entries.
    pub channel_capacity: usize,
    /// File prefix.
    pub file_prefix: String,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("./wal"),
            buffer_size: 16 * 1024, // 16KB
            flush_interval: Duration::from_millis(10),
            channel_capacity: 10_000,
            file_prefix: "journal".to_string(),
        }
    }
}

/// Errors from WAL operations.
#[derive(Debug, Error)]
pub enum WalError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("channel send failed: writer closed")]
    ChannelClosed,

    #[error("serialization error: {0}")]
    Serialization(String),
}

/// A WAL entry to be written.
#[derive(Debug, Clone)]
pub struct WalEntry {
    /// The serialized batch data (rkyv bytes).
    pub data: Vec<u8>,
    /// Batch ID for tracking.
    pub batch_id: u64,
}

/// Confirmation that a batch was durably written.
#[derive(Debug, Clone)]
pub struct WalAck {
    pub batch_id: u64,
    pub offset: u64,
}

/// Message sent to WAL writer thread.
struct WalMessage {
    entry: WalEntry,
    /// Optional sender for ack. If None, fire-and-forget.
    ack_tx: Option<Sender<WalAck>>,
}

/// Handle to the WAL writer.
///
/// Use this to send entries to the WAL. The actual writing happens
/// on a dedicated thread with group commit.
pub struct WalWriter {
    tx: Sender<WalMessage>,
    shutdown: Arc<AtomicBool>,
    thread_handle: Option<JoinHandle<Result<(), WalError>>>,
    current_offset: Arc<AtomicU64>,
}

impl WalWriter {
    /// Create and start a new WAL writer.
    pub fn new(config: WalConfig) -> Result<Self, WalError> {
        std::fs::create_dir_all(&config.dir)?;

        let (tx, rx) = bounded::<WalMessage>(config.channel_capacity);
        let shutdown = Arc::new(AtomicBool::new(false));
        let current_offset = Arc::new(AtomicU64::new(0));

        let shutdown_clone = shutdown.clone();
        let offset_clone = current_offset.clone();

        let thread_handle = thread::Builder::new()
            .name("wal-writer".to_string())
            .spawn(move || {
                run_wal_writer(config, rx, shutdown_clone, offset_clone)
            })?;

        Ok(Self {
            tx,
            shutdown,
            thread_handle: Some(thread_handle),
            current_offset,
        })
    }

    /// Write an entry to the WAL. Blocks until written and fsynced.
    pub fn write_sync(&self, entry: WalEntry) -> Result<WalAck, WalError> {
        let (ack_tx, ack_rx) = bounded(1);
        let msg = WalMessage {
            entry,
            ack_tx: Some(ack_tx),
        };

        self.tx
            .send(msg)
            .map_err(|_| WalError::ChannelClosed)?;

        ack_rx.recv().map_err(|_| WalError::ChannelClosed)
    }

    /// Write an entry to the WAL. Does not wait for fsync.
    pub fn write_async(&self, entry: WalEntry) -> Result<(), WalError> {
        let msg = WalMessage {
            entry,
            ack_tx: None,
        };

        match self.tx.try_send(msg) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(msg)) => {
                // Block if channel is full
                self.tx.send(msg).map_err(|_| WalError::ChannelClosed)
            }
            Err(TrySendError::Disconnected(_)) => Err(WalError::ChannelClosed),
        }
    }

    /// Current write offset (for monitoring).
    pub fn current_offset(&self) -> u64 {
        self.current_offset.load(Ordering::Relaxed)
    }

    /// Gracefully shutdown the writer.
    pub fn shutdown(self) -> Result<(), WalError> {
        self.shutdown.store(true, Ordering::SeqCst);
        // Dropping Self will trigger Drop impl which handles cleanup
        Ok(())
    }
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        // Thread will exit when channel is dropped and shutdown flag is set
        // Wait for thread to finish
        if let Some(handle) = self.thread_handle.take() {
            let _ = handle.join();
        }
    }
}

/// Main WAL writer loop.
fn run_wal_writer(
    config: WalConfig,
    rx: Receiver<WalMessage>,
    shutdown: Arc<AtomicBool>,
    current_offset: Arc<AtomicU64>,
) -> Result<(), WalError> {
    // Open WAL file
    let wal_path = config.dir.join(format!("{}-001.dat", config.file_prefix));
    let file = open_wal_file(&wal_path)?;
    let mut writer = BufWriter::with_capacity(config.buffer_size, file);

    let mut pending_acks: Vec<(u64, Sender<WalAck>)> = Vec::new();
    let mut buffer_bytes = 0usize;
    let mut last_flush = Instant::now();
    let mut offset = 0u64;

    loop {
        // Check shutdown
        if shutdown.load(Ordering::Relaxed) && rx.is_empty() {
            // Final flush
            flush_and_sync(&mut writer, &mut pending_acks, &mut buffer_bytes, offset)?;
            break;
        }

        // Try to receive with timeout
        let timeout = config.flush_interval.saturating_sub(last_flush.elapsed());
        match rx.recv_timeout(timeout) {
            Ok(msg) => {
                // Write entry: [len:u32][data][crc:u32]
                let entry_offset = offset;
                let len = msg.entry.data.len() as u32;
                let crc = crc32fast::hash(&msg.entry.data);

                writer.write_all(&len.to_le_bytes())?;
                writer.write_all(&msg.entry.data)?;
                writer.write_all(&crc.to_le_bytes())?;

                let entry_size = 4 + msg.entry.data.len() + 4;
                offset += entry_size as u64;
                buffer_bytes += entry_size;

                if let Some(ack_tx) = msg.ack_tx {
                    pending_acks.push((entry_offset, ack_tx));
                }

                // Check if we should flush
                if buffer_bytes >= config.buffer_size {
                    flush_and_sync(&mut writer, &mut pending_acks, &mut buffer_bytes, offset)?;
                    current_offset.store(offset, Ordering::Relaxed);
                    last_flush = Instant::now();
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                // Flush on timeout if we have data
                if buffer_bytes > 0 {
                    flush_and_sync(&mut writer, &mut pending_acks, &mut buffer_bytes, offset)?;
                    current_offset.store(offset, Ordering::Relaxed);
                    last_flush = Instant::now();
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                // Channel closed, flush and exit
                flush_and_sync(&mut writer, &mut pending_acks, &mut buffer_bytes, offset)?;
                break;
            }
        }
    }

    Ok(())
}

fn open_wal_file(path: &Path) -> Result<File, io::Error> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
}

fn flush_and_sync(
    writer: &mut BufWriter<File>,
    pending_acks: &mut Vec<(u64, Sender<WalAck>)>,
    buffer_bytes: &mut usize,
    current_offset: u64,
) -> Result<(), io::Error> {
    if *buffer_bytes == 0 {
        return Ok(());
    }

    // Flush buffer to OS
    writer.flush()?;

    // fsync to disk (cross-platform)
    writer.get_ref().sync_data()?;

    // Send acks
    for (offset, ack_tx) in pending_acks.drain(..) {
        let _ = ack_tx.send(WalAck {
            batch_id: 0, // TODO: track batch_id
            offset,
        });
    }

    *buffer_bytes = 0;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn test_wal_write_and_sync() {
        let dir = tempdir().unwrap();
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            buffer_size: 1024,
            flush_interval: Duration::from_millis(100),
            channel_capacity: 100,
            file_prefix: "test".to_string(),
        };

        let writer = WalWriter::new(config).unwrap();

        // Write some entries
        for i in 0..10 {
            let entry = WalEntry {
                data: format!("test entry {}", i).into_bytes(),
                batch_id: i,
            };
            writer.write_sync(entry).unwrap();
        }

        writer.shutdown().unwrap();

        // Verify file exists and has content
        let wal_file = dir.path().join("test-001.dat");
        assert!(wal_file.exists());
        let metadata = fs::metadata(&wal_file).unwrap();
        assert!(metadata.len() > 0);
    }
}
