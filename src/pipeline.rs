//! LMAX-style pipeline stages.
//!
//! Pipeline:
//! 1. Ingress (Tokio) -> InputQueue
//! 2. Sequencer (Thread) -> JournalQueue
//! 3. Durability (Thread) -> LogicQueue
//! 4. Processor (Thread) -> ResponseQueue
//! 5. Egress (Tokio) <- ResponseQueue

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crossbeam_channel::{bounded, Receiver, Sender, TrySendError};
use thiserror::Error;

use crate::core::{Batch, BatchResult, Command, LedgerState};
use crate::storage::{WalConfig, WalEntry, WalWriter};

/// Pipeline configuration.
#[derive(Debug, Clone)]
pub struct PipelineConfig {
    /// Capacity of input queue (client requests).
    pub input_queue_size: usize,
    /// Capacity of journal queue (sequencer -> durability).
    pub journal_queue_size: usize,
    /// Capacity of logic queue (durability -> processor).
    pub logic_queue_size: usize,
    /// Capacity of response queue (processor -> egress).
    pub response_queue_size: usize,
    /// Max commands per batch.
    pub batch_size: usize,
    /// Max time to wait before sealing a batch.
    pub batch_timeout: Duration,
    /// WAL configuration.
    pub wal_config: WalConfig,
    /// Initial fencing token.
    pub fencing_token: u64,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            input_queue_size: 100_000,
            journal_queue_size: 10_000,
            logic_queue_size: 10_000,
            response_queue_size: 100_000,
            batch_size: 1000,
            batch_timeout: Duration::from_millis(1),
            wal_config: WalConfig::default(),
            fencing_token: 1,
        }
    }
}

/// Errors from pipeline operations.
#[derive(Debug, Error)]
pub enum PipelineError {
    #[error("pipeline is full")]
    Full,

    #[error("pipeline is shutdown")]
    Shutdown,

    #[error("WAL error: {0}")]
    Wal(#[from] crate::storage::wal::WalError),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}

/// A client request to the pipeline.
#[derive(Debug)]
pub struct ClientRequest {
    /// Unique request ID for correlation.
    pub request_id: u64,
    /// The command to execute.
    pub command: Command,
    /// Channel to send response back.
    pub response_tx: Sender<ClientResponse>,
}

/// Response to a client request.
#[derive(Debug, Clone)]
pub struct ClientResponse {
    pub request_id: u64,
    pub batch_id: u64,
    pub result: crate::core::CommandResult,
}

/// Internal message from sequencer to durability stage.
struct JournalMessage {
    batch: Batch,
    /// Serialized batch bytes for WAL.
    batch_bytes: Vec<u8>,
    /// Response channels for each command in the batch.
    response_channels: Vec<(u64, Sender<ClientResponse>)>,
}

/// Internal message from durability to processor stage.
struct LogicMessage {
    batch: Batch,
    response_channels: Vec<(u64, Sender<ClientResponse>)>,
}

/// Handle to the running pipeline.
pub struct PipelineHandle {
    /// Send requests to the pipeline.
    input_tx: Sender<ClientRequest>,
    /// Shutdown flag.
    shutdown: Arc<AtomicBool>,
    /// Thread handles.
    sequencer_handle: Option<JoinHandle<()>>,
    durability_handle: Option<JoinHandle<()>>,
    processor_handle: Option<JoinHandle<()>>,
    /// Metrics.
    batches_processed: Arc<AtomicU64>,
    commands_processed: Arc<AtomicU64>,
}

impl PipelineHandle {
    /// Start the pipeline.
    pub fn start(config: PipelineConfig) -> Result<Self, PipelineError> {
        let shutdown = Arc::new(AtomicBool::new(false));
        let batches_processed = Arc::new(AtomicU64::new(0));
        let commands_processed = Arc::new(AtomicU64::new(0));

        // Create channels
        let (input_tx, input_rx) = bounded::<ClientRequest>(config.input_queue_size);
        let (journal_tx, journal_rx) = bounded::<JournalMessage>(config.journal_queue_size);
        let (logic_tx, logic_rx) = bounded::<LogicMessage>(config.logic_queue_size);

        // Start WAL writer
        let wal_writer = WalWriter::new(config.wal_config.clone())?;

        // Start sequencer thread
        let sequencer_handle = {
            let shutdown = shutdown.clone();
            let batch_size = config.batch_size;
            let batch_timeout = config.batch_timeout;
            let fencing_token = config.fencing_token;

            thread::Builder::new()
                .name("sequencer".to_string())
                .spawn(move || {
                    run_sequencer(
                        input_rx,
                        journal_tx,
                        shutdown,
                        batch_size,
                        batch_timeout,
                        fencing_token,
                    );
                })?
        };

        // Start durability thread
        let durability_handle = {
            let shutdown = shutdown.clone();

            thread::Builder::new()
                .name("durability".to_string())
                .spawn(move || {
                    run_durability(journal_rx, logic_tx, wal_writer, shutdown);
                })?
        };

        // Start processor thread
        let processor_handle = {
            let shutdown = shutdown.clone();
            let batches_processed = batches_processed.clone();
            let commands_processed = commands_processed.clone();

            thread::Builder::new()
                .name("processor".to_string())
                .spawn(move || {
                    run_processor(logic_rx, shutdown, batches_processed, commands_processed);
                })?
        };

        Ok(Self {
            input_tx,
            shutdown,
            sequencer_handle: Some(sequencer_handle),
            durability_handle: Some(durability_handle),
            processor_handle: Some(processor_handle),
            batches_processed,
            commands_processed,
        })
    }

    /// Submit a request to the pipeline.
    pub fn submit(&self, request: ClientRequest) -> Result<(), PipelineError> {
        if self.shutdown.load(Ordering::Relaxed) {
            return Err(PipelineError::Shutdown);
        }

        match self.input_tx.try_send(request) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(PipelineError::Full),
            Err(TrySendError::Disconnected(_)) => Err(PipelineError::Shutdown),
        }
    }

    /// Submit a request, blocking if full.
    pub fn submit_blocking(&self, request: ClientRequest) -> Result<(), PipelineError> {
        if self.shutdown.load(Ordering::Relaxed) {
            return Err(PipelineError::Shutdown);
        }

        self.input_tx
            .send(request)
            .map_err(|_| PipelineError::Shutdown)
    }

    /// Get input queue sender for direct use.
    pub fn input_sender(&self) -> Sender<ClientRequest> {
        self.input_tx.clone()
    }

    /// Get number of batches processed.
    pub fn batches_processed(&self) -> u64 {
        self.batches_processed.load(Ordering::Relaxed)
    }

    /// Get number of commands processed.
    pub fn commands_processed(&self) -> u64 {
        self.commands_processed.load(Ordering::Relaxed)
    }

    /// Shutdown the pipeline gracefully.
    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        drop(self.input_tx);

        if let Some(h) = self.sequencer_handle.take() {
            let _ = h.join();
        }
        if let Some(h) = self.durability_handle.take() {
            let _ = h.join();
        }
        if let Some(h) = self.processor_handle.take() {
            let _ = h.join();
        }
    }
}

/// Sequencer stage: batch incoming commands.
fn run_sequencer(
    input_rx: Receiver<ClientRequest>,
    journal_tx: Sender<JournalMessage>,
    shutdown: Arc<AtomicBool>,
    batch_size: usize,
    batch_timeout: Duration,
    fencing_token: u64,
) {
    let mut batch_id = 0u64;
    let mut commands = Vec::with_capacity(batch_size);
    let mut response_channels = Vec::with_capacity(batch_size);

    loop {
        if shutdown.load(Ordering::Relaxed) && input_rx.is_empty() {
            // Flush remaining
            if !commands.is_empty() {
                seal_and_send_batch(
                    &mut batch_id,
                    fencing_token,
                    &mut commands,
                    &mut response_channels,
                    &journal_tx,
                );
            }
            break;
        }

        // Try to fill batch
        let result = if commands.is_empty() {
            // Wait for first command
            input_rx.recv_timeout(batch_timeout)
        } else {
            // Try to get more without blocking too long
            input_rx.recv_timeout(Duration::from_micros(100))
        };

        match result {
            Ok(request) => {
                commands.push(request.command);
                response_channels.push((request.request_id, request.response_tx));

                if commands.len() >= batch_size {
                    seal_and_send_batch(
                        &mut batch_id,
                        fencing_token,
                        &mut commands,
                        &mut response_channels,
                        &journal_tx,
                    );
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                // Timeout: seal batch if we have commands
                if !commands.is_empty() {
                    seal_and_send_batch(
                        &mut batch_id,
                        fencing_token,
                        &mut commands,
                        &mut response_channels,
                        &journal_tx,
                    );
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                // Channel closed
                if !commands.is_empty() {
                    seal_and_send_batch(
                        &mut batch_id,
                        fencing_token,
                        &mut commands,
                        &mut response_channels,
                        &journal_tx,
                    );
                }
                break;
            }
        }
    }
}

fn seal_and_send_batch(
    batch_id: &mut u64,
    fencing_token: u64,
    commands: &mut Vec<Command>,
    response_channels: &mut Vec<(u64, Sender<ClientResponse>)>,
    journal_tx: &Sender<JournalMessage>,
) {
    *batch_id += 1;

    let batch = Batch::new(*batch_id, fencing_token, std::mem::take(commands));

    // Serialize batch
    let batch_bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&batch)
        .expect("serialization should not fail")
        .to_vec();

    let msg = JournalMessage {
        batch,
        batch_bytes,
        response_channels: std::mem::take(response_channels),
    };

    // Send to journal (block if full - backpressure)
    let _ = journal_tx.send(msg);
}

/// Durability stage: write to WAL.
fn run_durability(
    journal_rx: Receiver<JournalMessage>,
    logic_tx: Sender<LogicMessage>,
    wal_writer: WalWriter,
    shutdown: Arc<AtomicBool>,
) {
    loop {
        if shutdown.load(Ordering::Relaxed) && journal_rx.is_empty() {
            break;
        }

        match journal_rx.recv_timeout(Duration::from_millis(10)) {
            Ok(msg) => {
                // Write to WAL
                let entry = WalEntry {
                    data: msg.batch_bytes,
                    batch_id: msg.batch.batch_id,
                };

                if let Err(e) = wal_writer.write_sync(entry) {
                    tracing::error!("WAL write failed: {}", e);
                    // TODO: proper error handling - notify clients
                    continue;
                }

                // Send to processor
                let logic_msg = LogicMessage {
                    batch: msg.batch,
                    response_channels: msg.response_channels,
                };

                let _ = logic_tx.send(logic_msg);
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        }
    }

    // Shutdown WAL writer
    let _ = wal_writer.shutdown();
}

/// Processor stage: apply batches to ledger state.
fn run_processor(
    logic_rx: Receiver<LogicMessage>,
    shutdown: Arc<AtomicBool>,
    batches_processed: Arc<AtomicU64>,
    commands_processed: Arc<AtomicU64>,
) {
    let mut ledger = LedgerState::with_capacity(1_000_000);

    loop {
        if shutdown.load(Ordering::Relaxed) && logic_rx.is_empty() {
            break;
        }

        match logic_rx.recv_timeout(Duration::from_millis(10)) {
            Ok(msg) => {
                let result = ledger.apply_batch(&msg.batch);

                // Send responses
                for ((request_id, tx), cmd_result) in
                    msg.response_channels.into_iter().zip(result.results.iter())
                {
                    let response = ClientResponse {
                        request_id,
                        batch_id: result.batch_id,
                        result: cmd_result.clone(),
                    };
                    let _ = tx.send(response);
                }

                batches_processed.fetch_add(1, Ordering::Relaxed);
                commands_processed.fetch_add(result.results.len() as u64, Ordering::Relaxed);
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{Command, CommandResult, Transaction};
    use std::time::Duration;
    use tempfile::tempdir;

    #[test]
    fn test_pipeline_basic() {
        let dir = tempdir().unwrap();
        let config = PipelineConfig {
            input_queue_size: 1000,
            journal_queue_size: 100,
            logic_queue_size: 100,
            response_queue_size: 1000,
            batch_size: 10,
            batch_timeout: Duration::from_millis(10),
            wal_config: WalConfig {
                dir: dir.path().to_path_buf(),
                buffer_size: 1024,
                flush_interval: Duration::from_millis(5),
                channel_capacity: 100,
                file_prefix: "test".to_string(),
            },
            fencing_token: 1,
        };

        let pipeline = PipelineHandle::start(config).unwrap();

        // Create accounts
        let (tx, rx) = bounded(10);
        for i in 0..5 {
            let request = ClientRequest {
                request_id: i,
                command: Command::CreateAccountWithBalance {
                    id: i as u128,
                    balance: 1000,
                },
                response_tx: tx.clone(),
            };
            pipeline.submit_blocking(request).unwrap();
        }

        // Wait for responses
        for _ in 0..5 {
            let resp = rx.recv_timeout(Duration::from_secs(1)).unwrap();
            assert!(matches!(resp.result, CommandResult::AccountCreated(_)));
        }

        // Transfer
        let request = ClientRequest {
            request_id: 100,
            command: Command::Transfer(Transaction::new(1, 0, 1, 500, 1000)),
            response_tx: tx.clone(),
        };
        pipeline.submit_blocking(request).unwrap();

        let resp = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(matches!(
            resp.result,
            CommandResult::TransferOk { .. }
        ));

        assert!(pipeline.batches_processed() > 0);
        assert!(pipeline.commands_processed() >= 6);

        pipeline.shutdown();
    }
}
