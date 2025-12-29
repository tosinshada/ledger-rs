//! WAL reader for recovery.
//!
//! Reads entries from WAL files and validates CRC.
//! Entry format: [len:u32][rkyv bytes][crc:u32]

use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use rkyv::util::AlignedVec;
use thiserror::Error;

use crate::core::{ArchivedBatch, Batch};

/// Errors from WAL reading.
#[derive(Debug, Error)]
pub enum WalReadError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("CRC mismatch at offset {offset}: expected {expected:08x}, got {actual:08x}")]
    CrcMismatch {
        offset: u64,
        expected: u32,
        actual: u32,
    },

    #[error("truncated entry at offset {0}")]
    TruncatedEntry(u64),

    #[error("rkyv validation failed at offset {offset}: {message}")]
    ValidationFailed { offset: u64, message: String },

    #[error("entry too large at offset {offset}: {size} bytes")]
    EntryTooLarge { offset: u64, size: u32 },
}

/// A recovered WAL entry.
#[derive(Debug)]
pub struct RecoveredEntry {
    /// Offset in the WAL file.
    pub offset: u64,
    /// Size of the entry (including header and CRC).
    pub size: usize,
    /// The raw rkyv bytes (validated).
    pub data: AlignedVec,
}

impl RecoveredEntry {
    /// Access the archived batch without deserialization.
    pub fn as_archived(&self) -> Result<&ArchivedBatch, WalReadError> {
        rkyv::access::<ArchivedBatch, rkyv::rancor::Error>(&self.data).map_err(|e| {
            WalReadError::ValidationFailed {
                offset: self.offset,
                message: e.to_string(),
            }
        })
    }

    /// Deserialize to owned Batch.
    pub fn to_batch(&self) -> Result<Batch, WalReadError> {
        let archived = self.as_archived()?;
        rkyv::deserialize::<Batch, rkyv::rancor::Error>(archived).map_err(|e| {
            WalReadError::ValidationFailed {
                offset: self.offset,
                message: e.to_string(),
            }
        })
    }
}

/// WAL reader for recovery.
pub struct WalReader {
    reader: BufReader<File>,
    path: PathBuf,
    offset: u64,
    file_size: u64,
    /// Maximum allowed entry size (protection against corruption).
    max_entry_size: u32,
}

impl WalReader {
    /// Open a WAL file for reading.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, WalReadError> {
        Self::open_with_max_size(path, 64 * 1024 * 1024) // 64MB default max
    }

    /// Open with custom max entry size.
    pub fn open_with_max_size(
        path: impl AsRef<Path>,
        max_entry_size: u32,
    ) -> Result<Self, WalReadError> {
        let path = path.as_ref().to_path_buf();
        let file = File::open(&path)?;
        let file_size = file.metadata()?.len();
        let reader = BufReader::with_capacity(64 * 1024, file);

        Ok(Self {
            reader,
            path,
            offset: 0,
            file_size,
            max_entry_size,
        })
    }

    /// Get current offset.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Get file path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Read next entry. Returns None at EOF.
    pub fn read_next(&mut self) -> Result<Option<RecoveredEntry>, WalReadError> {
        // Check if we're at EOF
        if self.offset >= self.file_size {
            return Ok(None);
        }

        let entry_offset = self.offset;

        // Read length (4 bytes)
        let mut len_buf = [0u8; 4];
        match self.reader.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                return Ok(None); // Clean EOF
            }
            Err(e) => return Err(e.into()),
        }

        let len = u32::from_le_bytes(len_buf);

        // Sanity check
        if len > self.max_entry_size {
            return Err(WalReadError::EntryTooLarge {
                offset: entry_offset,
                size: len,
            });
        }

        // Check if we have enough bytes
        let remaining = self.file_size - self.offset - 4;
        if remaining < (len as u64 + 4) {
            return Err(WalReadError::TruncatedEntry(entry_offset));
        }

        // Read data into aligned buffer
        let mut data = AlignedVec::with_capacity(len as usize);
        data.resize(len as usize, 0);
        self.reader.read_exact(&mut data)?;

        // Read CRC (4 bytes)
        let mut crc_buf = [0u8; 4];
        self.reader.read_exact(&mut crc_buf)?;
        let stored_crc = u32::from_le_bytes(crc_buf);

        // Verify CRC
        let computed_crc = crc32fast::hash(&data);
        if stored_crc != computed_crc {
            return Err(WalReadError::CrcMismatch {
                offset: entry_offset,
                expected: stored_crc,
                actual: computed_crc,
            });
        }

        // Validate rkyv structure
        rkyv::access::<ArchivedBatch, rkyv::rancor::Error>(&data).map_err(|e| {
            WalReadError::ValidationFailed {
                offset: entry_offset,
                message: e.to_string(),
            }
        })?;

        let entry_size = 4 + len as usize + 4;
        self.offset += entry_size as u64;

        Ok(Some(RecoveredEntry {
            offset: entry_offset,
            size: entry_size,
            data,
        }))
    }

    /// Seek to a specific offset.
    pub fn seek(&mut self, offset: u64) -> Result<(), WalReadError> {
        self.reader.seek(SeekFrom::Start(offset))?;
        self.offset = offset;
        Ok(())
    }

    /// Iterate over all entries.
    pub fn iter(&mut self) -> WalIterator<'_> {
        WalIterator { reader: self }
    }
}

/// Iterator over WAL entries.
pub struct WalIterator<'a> {
    reader: &'a mut WalReader,
}

impl<'a> Iterator for WalIterator<'a> {
    type Item = Result<RecoveredEntry, WalReadError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.reader.read_next() {
            Ok(Some(entry)) => Some(Ok(entry)),
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }
}

/// Replay WAL entries into a ledger state.
pub fn replay_wal(
    wal_path: impl AsRef<Path>,
    state: &mut crate::core::LedgerState,
) -> Result<u64, WalReadError> {
    let mut reader = WalReader::open(wal_path)?;
    let mut count = 0u64;

    while let Some(entry) = reader.read_next()? {
        let batch = entry.to_batch()?;

        // Skip if already processed (idempotency)
        if batch.batch_id <= state.last_batch_id() {
            continue;
        }

        state.apply_batch(&batch);
        count += 1;
    }

    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{Batch, Command, Transaction};
    use crate::storage::wal::{WalConfig, WalEntry, WalWriter};
    use std::time::Duration;
    use tempfile::tempdir;

    #[test]
    fn test_wal_roundtrip() {
        let dir = tempdir().unwrap();
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            buffer_size: 1024,
            flush_interval: Duration::from_millis(10),
            channel_capacity: 100,
            file_prefix: "test".to_string(),
        };

        // Write some batches
        let writer = WalWriter::new(config).unwrap();

        let batches: Vec<Batch> = (0..5)
            .map(|i| {
                Batch::new(
                    i + 1,
                    1,
                    vec![
                        Command::CreateAccount(i as u128 * 2),
                        Command::CreateAccount(i as u128 * 2 + 1),
                    ],
                )
            })
            .collect();

        for batch in &batches {
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(batch).unwrap();
            let entry = WalEntry {
                data: bytes.to_vec(),
                batch_id: batch.batch_id,
            };
            writer.write_sync(entry).unwrap();
        }

        writer.shutdown().unwrap();

        // Read them back
        let wal_path = dir.path().join("test-001.dat");
        let mut reader = WalReader::open(&wal_path).unwrap();

        let mut recovered = Vec::new();
        while let Some(entry) = reader.read_next().unwrap() {
            recovered.push(entry.to_batch().unwrap());
        }

        assert_eq!(recovered.len(), batches.len());
        for (orig, rec) in batches.iter().zip(recovered.iter()) {
            assert_eq!(orig.batch_id, rec.batch_id);
            assert_eq!(orig.commands.len(), rec.commands.len());
        }
    }

    #[test]
    fn test_replay_into_ledger() {
        let dir = tempdir().unwrap();
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            buffer_size: 1024,
            flush_interval: Duration::from_millis(10),
            channel_capacity: 100,
            file_prefix: "test".to_string(),
        };

        let writer = WalWriter::new(config).unwrap();

        // Create accounts and transfer
        let batch1 = Batch::new(
            1,
            1,
            vec![
                Command::CreateAccountWithBalance {
                    id: 1,
                    balance: 1000,
                },
                Command::CreateAccountWithBalance {
                    id: 2,
                    balance: 500,
                },
            ],
        );
        let batch2 = Batch::new(
            2,
            1,
            vec![Command::Transfer(Transaction::new(1, 1, 2, 300, 1000))],
        );

        for batch in [&batch1, &batch2] {
            let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(batch).unwrap();
            writer
                .write_sync(WalEntry {
                    data: bytes.to_vec(),
                    batch_id: batch.batch_id,
                })
                .unwrap();
        }

        writer.shutdown().unwrap();

        // Replay into fresh ledger
        let mut ledger = crate::core::LedgerState::new();
        let wal_path = dir.path().join("test-001.dat");
        let count = replay_wal(&wal_path, &mut ledger).unwrap();

        assert_eq!(count, 2);
        assert_eq!(ledger.get_account(1).unwrap().balance, 700);
        assert_eq!(ledger.get_account(2).unwrap().balance, 800);
    }
}
