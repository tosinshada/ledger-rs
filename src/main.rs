//! High-Throughput Distributed Ledger
//!
//! Entry point that wires together all pipeline stages.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use tracing::{info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

use ledger_rs::consensus::{LeaseConfig, LeaseManager, LeaseStatus};
use ledger_rs::net::{TcpServer, TcpServerConfig};
use ledger_rs::pipeline::PipelineConfig;
use ledger_rs::storage::wal::WalConfig;
use ledger_rs::PipelineHandle;

#[derive(Debug, Clone)]
struct Config {
    /// TCP bind address.
    bind_addr: SocketAddr,
    /// Data directory.
    data_dir: PathBuf,
    /// Pipeline batch size.
    batch_size: usize,
    /// Pipeline batch timeout.
    batch_timeout: Duration,
    /// Node ID for leader election.
    node_id: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:9000".parse().unwrap(),
            data_dir: PathBuf::from("./data"),
            batch_size: 1000,
            batch_timeout: Duration::from_millis(1),
            node_id: format!("node-{}", std::process::id()),
        }
    }
}

impl Config {
    fn from_env() -> Self {
        let mut config = Self::default();

        if let Ok(addr) = std::env::var("LEDGER_BIND_ADDR") {
            if let Ok(parsed) = addr.parse() {
                config.bind_addr = parsed;
            }
        }

        if let Ok(dir) = std::env::var("LEDGER_DATA_DIR") {
            config.data_dir = PathBuf::from(dir);
        }

        if let Ok(size) = std::env::var("LEDGER_BATCH_SIZE") {
            if let Ok(parsed) = size.parse() {
                config.batch_size = parsed;
            }
        }

        if let Ok(node_id) = std::env::var("LEDGER_NODE_ID") {
            config.node_id = node_id;
        }

        config
    }
}

fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with(tracing_subscriber::fmt::layer())
        .init();

    let config = Config::from_env();
    info!("Starting ledger with config: {:?}", config);

    // Create data directory
    std::fs::create_dir_all(&config.data_dir)
        .context("Failed to create data directory")?;

    // Initialize lease manager
    let lease_config = LeaseConfig {
        lease_file: config.data_dir.join("ledger.lease"),
        lease_duration: Duration::from_secs(10),
        renew_interval: Duration::from_secs(3),
        node_id: config.node_id.clone(),
    };

    let mut lease_manager = LeaseManager::new(lease_config);
    lease_manager.start().context("Failed to start lease manager")?;

    // Wait for lease acquisition
    info!("Attempting to acquire lease...");
    let mut attempts = 0;
    let fencing_token = loop {
        match lease_manager.try_acquire() {
            Ok(token) => {
                info!("Acquired lease with fencing token {}", token);
                break token;
            }
            Err(e) => {
                attempts += 1;
                if attempts > 30 {
                    anyhow::bail!("Failed to acquire lease after 30 attempts: {}", e);
                }
                warn!("Lease not available, retrying... ({})", e);
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    };

    // Configure pipeline
    let pipeline_config = PipelineConfig {
        input_queue_size: 100_000,
        journal_queue_size: 10_000,
        logic_queue_size: 10_000,
        response_queue_size: 100_000,
        batch_size: config.batch_size,
        batch_timeout: config.batch_timeout,
        wal_config: WalConfig {
            dir: config.data_dir.join("wal"),
            buffer_size: 64 * 1024, // 64KB
            flush_interval: Duration::from_millis(10),
            channel_capacity: 10_000,
            file_prefix: "journal".to_string(),
        },
        fencing_token,
    };

    // Start pipeline
    let pipeline = PipelineHandle::start(pipeline_config)
        .context("Failed to start pipeline")?;
    info!("Pipeline started");

    // Configure and start TCP server
    let tcp_config = TcpServerConfig {
        bind_addr: config.bind_addr,
        max_connections: 10_000,
    };

    let server = TcpServer::new(tcp_config, pipeline.input_sender());

    // Run the async runtime
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("Failed to create Tokio runtime")?;

    // Handle shutdown signals
    let pipeline_handle = std::sync::Arc::new(std::sync::Mutex::new(Some(pipeline)));
    let pipeline_for_signal = pipeline_handle.clone();

    ctrlc::set_handler(move || {
        info!("Received shutdown signal");
        if let Some(pipeline) = pipeline_for_signal.lock().unwrap().take() {
            pipeline.shutdown();
        }
        std::process::exit(0);
    })
    .context("Failed to set Ctrl-C handler")?;

    // Run server
    runtime.block_on(async {
        if let Err(e) = server.run().await {
            tracing::error!("Server error: {}", e);
        }
    });

    // Cleanup
    if let Some(pipeline) = pipeline_handle.lock().unwrap().take() {
        pipeline.shutdown();
    }
    lease_manager.shutdown();

    info!("Ledger shutdown complete");
    Ok(())
}
