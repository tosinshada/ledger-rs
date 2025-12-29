//! File-based lease manager (stub for development).
//!
//! In production, this would use DynamoDB for distributed locking.
//! This stub uses local file locking for single-machine development.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fs2::FileExt;
use thiserror::Error;

/// Lease configuration.
#[derive(Debug, Clone)]
pub struct LeaseConfig {
    /// Path to the lease file.
    pub lease_file: PathBuf,
    /// Lease duration.
    pub lease_duration: Duration,
    /// How often to renew the lease.
    pub renew_interval: Duration,
    /// Node identifier.
    pub node_id: String,
}

impl Default for LeaseConfig {
    fn default() -> Self {
        Self {
            lease_file: PathBuf::from("./ledger.lease"),
            lease_duration: Duration::from_secs(10),
            renew_interval: Duration::from_secs(3),
            node_id: format!("node-{}", std::process::id()),
        }
    }
}

/// Errors from lease operations.
#[derive(Debug, Error)]
pub enum LeaseError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("failed to acquire lease: held by {holder}")]
    LeaseHeld { holder: String },

    #[error("lease expired")]
    LeaseExpired,

    #[error("not the leader")]
    NotLeader,
}

/// Current lease status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseStatus {
    /// This node is the leader.
    Leader { fencing_token: u64 },
    /// Another node is the leader.
    Follower { leader_id: String },
    /// No leader (lease expired or not yet acquired).
    NoLeader,
}

/// Lease data stored in the file.
#[derive(Debug, Clone)]
struct LeaseData {
    holder: String,
    fencing_token: u64,
    expires_at: u64, // Unix timestamp millis
}

impl LeaseData {
    fn serialize(&self) -> Vec<u8> {
        format!(
            "{}|{}|{}",
            self.holder, self.fencing_token, self.expires_at
        )
        .into_bytes()
    }

    fn deserialize(data: &[u8]) -> Option<Self> {
        let s = std::str::from_utf8(data).ok()?;
        let parts: Vec<&str> = s.trim().split('|').collect();
        if parts.len() != 3 {
            return None;
        }

        Some(LeaseData {
            holder: parts[0].to_string(),
            fencing_token: parts[1].parse().ok()?,
            expires_at: parts[2].parse().ok()?,
        })
    }

    fn is_expired(&self) -> bool {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        now > self.expires_at
    }
}

/// File-based lease manager.
///
/// Uses file locking for mutual exclusion on a single machine.
/// Replace with DynamoDB for distributed deployment.
pub struct LeaseManager {
    config: LeaseConfig,
    status: Arc<std::sync::RwLock<LeaseStatus>>,
    fencing_token: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    thread_handle: Option<JoinHandle<()>>,
}

impl LeaseManager {
    /// Create a new lease manager.
    pub fn new(config: LeaseConfig) -> Self {
        Self {
            config,
            status: Arc::new(std::sync::RwLock::new(LeaseStatus::NoLeader)),
            fencing_token: Arc::new(AtomicU64::new(0)),
            shutdown: Arc::new(AtomicBool::new(false)),
            thread_handle: None,
        }
    }

    /// Start the lease manager background thread.
    pub fn start(&mut self) -> Result<(), LeaseError> {
        let config = self.config.clone();
        let status = self.status.clone();
        let fencing_token = self.fencing_token.clone();
        let shutdown = self.shutdown.clone();

        let handle = thread::Builder::new()
            .name("lease-manager".to_string())
            .spawn(move || {
                run_lease_loop(config, status, fencing_token, shutdown);
            })?;

        self.thread_handle = Some(handle);
        Ok(())
    }

    /// Get current lease status.
    pub fn status(&self) -> LeaseStatus {
        self.status.read().unwrap().clone()
    }

    /// Check if this node is the leader.
    pub fn is_leader(&self) -> bool {
        matches!(self.status(), LeaseStatus::Leader { .. })
    }

    /// Get current fencing token.
    pub fn fencing_token(&self) -> u64 {
        self.fencing_token.load(Ordering::SeqCst)
    }

    /// Try to acquire the lease immediately (blocking).
    pub fn try_acquire(&self) -> Result<u64, LeaseError> {
        let file = open_lease_file(&self.config.lease_file)?;

        // Try to get exclusive lock
        file.try_lock_exclusive()
            .map_err(|_| LeaseError::LeaseHeld {
                holder: "unknown".to_string(),
            })?;

        // Read current lease data
        let mut data = read_lease_data(&file);

        // Check if we can take over
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let new_token = data.as_ref().map(|d| d.fencing_token + 1).unwrap_or(1);

        let new_lease = LeaseData {
            holder: self.config.node_id.clone(),
            fencing_token: new_token,
            expires_at: now + self.config.lease_duration.as_millis() as u64,
        };

        write_lease_data(&file, &new_lease)?;

        // Update status
        *self.status.write().unwrap() = LeaseStatus::Leader {
            fencing_token: new_token,
        };
        self.fencing_token.store(new_token, Ordering::SeqCst);

        file.unlock()?;
        Ok(new_token)
    }

    /// Shutdown the lease manager.
    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.thread_handle.take() {
            let _ = handle.join();
        }
    }
}

fn run_lease_loop(
    config: LeaseConfig,
    status: Arc<std::sync::RwLock<LeaseStatus>>,
    fencing_token: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
) {
    let mut last_renewal = Instant::now();
    let mut am_leader = false;

    while !shutdown.load(Ordering::Relaxed) {
        thread::sleep(Duration::from_millis(100));

        // Time to try renewal?
        if last_renewal.elapsed() >= config.renew_interval {
            last_renewal = Instant::now();

            match try_lease_operation(&config, am_leader) {
                Ok((is_leader, token)) => {
                    am_leader = is_leader;
                    if is_leader {
                        *status.write().unwrap() = LeaseStatus::Leader {
                            fencing_token: token,
                        };
                        fencing_token.store(token, Ordering::SeqCst);
                    } else {
                        *status.write().unwrap() = LeaseStatus::Follower {
                            leader_id: "unknown".to_string(),
                        };
                    }
                }
                Err(_) => {
                    am_leader = false;
                    *status.write().unwrap() = LeaseStatus::NoLeader;
                }
            }
        }
    }

    // Release lease on shutdown if we're leader
    if am_leader {
        let _ = release_lease(&config);
    }
}

fn try_lease_operation(config: &LeaseConfig, am_leader: bool) -> Result<(bool, u64), LeaseError> {
    let file = open_lease_file(&config.lease_file)?;

    // Try exclusive lock
    if file.try_lock_exclusive().is_err() {
        // Someone else has the lock
        file.lock_shared()?;
        let data = read_lease_data(&file);
        file.unlock()?;

        return Ok((false, data.map(|d| d.fencing_token).unwrap_or(0)));
    }

    // We have the lock
    let data = read_lease_data(&file);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;

    // Check if lease is available
    let can_acquire = match &data {
        None => true,
        Some(d) => d.is_expired() || d.holder == config.node_id,
    };

    if can_acquire {
        let new_token = data.as_ref().map(|d| d.fencing_token + 1).unwrap_or(1);

        let new_lease = LeaseData {
            holder: config.node_id.clone(),
            fencing_token: new_token,
            expires_at: now + config.lease_duration.as_millis() as u64,
        };

        write_lease_data(&file, &new_lease)?;
        file.unlock()?;

        Ok((true, new_token))
    } else {
        file.unlock()?;
        Ok((false, data.map(|d| d.fencing_token).unwrap_or(0)))
    }
}

fn release_lease(config: &LeaseConfig) -> Result<(), LeaseError> {
    let file = open_lease_file(&config.lease_file)?;
    file.lock_exclusive()?;

    let data = read_lease_data(&file);
    if let Some(d) = data {
        if d.holder == config.node_id {
            // Clear the lease
            file.set_len(0)?;
        }
    }

    file.unlock()?;
    Ok(())
}

fn open_lease_file(path: &Path) -> Result<File, io::Error> {
    OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(path)
}

fn read_lease_data(file: &File) -> Option<LeaseData> {
    let mut file = file;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).ok()?;
    LeaseData::deserialize(&buf)
}

fn write_lease_data(file: &File, data: &LeaseData) -> Result<(), io::Error> {
    use std::io::Seek;

    let mut file = file;
    file.seek(std::io::SeekFrom::Start(0))?;
    file.set_len(0)?;
    file.write_all(&data.serialize())?;
    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_lease_acquire() {
        let dir = tempdir().unwrap();
        let config = LeaseConfig {
            lease_file: dir.path().join("test.lease"),
            lease_duration: Duration::from_secs(10),
            renew_interval: Duration::from_secs(3),
            node_id: "test-node".to_string(),
        };

        let manager = LeaseManager::new(config);
        let token = manager.try_acquire().unwrap();

        assert!(token >= 1);
        assert!(manager.is_leader());
        assert!(matches!(
            manager.status(),
            LeaseStatus::Leader { fencing_token: t } if t == token
        ));
    }

    #[test]
    fn test_fencing_token_increments() {
        let dir = tempdir().unwrap();
        let config = LeaseConfig {
            lease_file: dir.path().join("test.lease"),
            lease_duration: Duration::from_secs(1), // Short for testing
            renew_interval: Duration::from_millis(100),
            node_id: "test-node".to_string(),
        };

        let manager1 = LeaseManager::new(config.clone());
        let token1 = manager1.try_acquire().unwrap();

        // Simulate lease expiry
        thread::sleep(Duration::from_secs(2));

        let manager2 = LeaseManager::new(config);
        let token2 = manager2.try_acquire().unwrap();

        assert!(token2 > token1);
    }
}
