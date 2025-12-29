//! TCP server for client connections.

use std::net::SocketAddr;
use std::sync::Arc;

use crossbeam_channel::Sender;
use futures::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::codec::Framed;
use tracing::{error, info, warn};

use super::codec::{ClientMessage, LedgerCodec, ServerMessage};
use crate::pipeline::ClientRequest;

/// TCP server configuration.
#[derive(Debug, Clone)]
pub struct TcpServerConfig {
    /// Address to bind to.
    pub bind_addr: SocketAddr,
    /// Maximum concurrent connections.
    pub max_connections: usize,
}

impl Default for TcpServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:9000".parse().unwrap(),
            max_connections: 10_000,
        }
    }
}

/// TCP server that forwards requests to the pipeline.
pub struct TcpServer {
    config: TcpServerConfig,
    pipeline_tx: Sender<ClientRequest>,
}

impl TcpServer {
    /// Create a new TCP server.
    pub fn new(config: TcpServerConfig, pipeline_tx: Sender<ClientRequest>) -> Self {
        Self { config, pipeline_tx }
    }

    /// Run the server (blocking).
    pub async fn run(self) -> Result<(), std::io::Error> {
        let listener = TcpListener::bind(self.config.bind_addr).await?;
        info!("Ledger TCP server listening on {}", self.config.bind_addr);

        let semaphore = Arc::new(Semaphore::new(self.config.max_connections));
        let pipeline_tx = Arc::new(self.pipeline_tx);

        loop {
            let (socket, addr) = listener.accept().await?;

            let permit = match semaphore.clone().try_acquire_owned() {
                Ok(p) => p,
                Err(_) => {
                    warn!("Max connections reached, rejecting {}", addr);
                    continue;
                }
            };

            let pipeline_tx = pipeline_tx.clone();

            tokio::spawn(async move {
                if let Err(e) = handle_connection(socket, addr, pipeline_tx).await {
                    error!("Connection error from {}: {}", addr, e);
                }
                drop(permit);
            });
        }
    }
}

async fn handle_connection(
    socket: TcpStream,
    addr: SocketAddr,
    pipeline_tx: Arc<Sender<ClientRequest>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("New connection from {}", addr);

    socket.set_nodelay(true)?;
    let mut framed = Framed::new(socket, LedgerCodec::new());

    // Channel for responses back to this connection
    let (resp_tx, resp_rx) = crossbeam_channel::bounded::<crate::pipeline::ClientResponse>(1000);

    // Spawn response sender task
    let resp_rx_clone = resp_rx.clone();
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    
    // We need to split the framed for concurrent read/write
    // For simplicity, we'll use a different approach: process sequentially
    // In production, you'd want to split and handle concurrently

    while let Some(result) = framed.next().await {
        match result {
            Ok(msg) => {
                match msg {
                    ClientMessage::Command { request_id, command } => {
                        let request = ClientRequest {
                            request_id,
                            command,
                            response_tx: resp_tx.clone(),
                        };

                        if pipeline_tx.send(request).is_err() {
                            let err_msg = ServerMessage::Error {
                                message: "Pipeline unavailable".to_string(),
                            };
                            framed.send(err_msg).await?;
                            break;
                        }

                        // Wait for response
                        match resp_rx.recv_timeout(std::time::Duration::from_secs(30)) {
                            Ok(resp) => {
                                let server_msg = ServerMessage::Response {
                                    request_id: resp.request_id,
                                    batch_id: resp.batch_id,
                                    result: resp.result,
                                };
                                framed.send(server_msg).await?;
                            }
                            Err(_) => {
                                let err_msg = ServerMessage::Error {
                                    message: "Request timeout".to_string(),
                                };
                                framed.send(err_msg).await?;
                            }
                        }
                    }
                    ClientMessage::Ping { seq } => {
                        framed.send(ServerMessage::Pong { seq }).await?;
                    }
                }
            }
            Err(e) => {
                error!("Decode error from {}: {}", addr, e);
                break;
            }
        }
    }

    info!("Connection closed: {}", addr);
    Ok(())
}

#[cfg(test)]
mod tests {
    // Integration tests would go here
    // Testing TCP server requires async runtime setup
}
