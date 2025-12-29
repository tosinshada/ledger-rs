//! Core domain types for the ledger.
//!
//! All types here are deterministic and I/O-free.
//! Use `rkyv` for zero-copy serialization.

mod engine;

pub use engine::{LedgerError, LedgerState};

use rkyv::{Archive, Deserialize, Serialize};

/// A ledger account with a balance.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
#[rkyv(compare(PartialEq), derive(Debug))]
pub struct Account {
    pub id: u128,
    /// Signed balance to support overdrafts during processing.
    /// Final validation ensures non-negative for most account types.
    pub balance: i64,
}

impl Account {
    pub fn new(id: u128) -> Self {
        Self { id, balance: 0 }
    }

    pub fn with_balance(id: u128, balance: i64) -> Self {
        Self { id, balance }
    }
}

/// A double-entry transaction: debit one account, credit another.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
#[rkyv(compare(PartialEq), derive(Debug))]
pub struct Transaction {
    pub id: u128,
    pub account_debit: u128,
    pub account_credit: u128,
    /// Amount in smallest currency unit (e.g., cents).
    pub amount: u64,
    /// Timestamp in epoch microseconds. Provided externally for determinism.
    pub timestamp: u64,
}

impl Transaction {
    pub fn new(
        id: u128,
        account_debit: u128,
        account_credit: u128,
        amount: u64,
        timestamp: u64,
    ) -> Self {
        Self {
            id,
            account_debit,
            account_credit,
            amount,
            timestamp,
        }
    }
}

/// Commands that can be applied to the ledger state machine.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
#[rkyv(derive(Debug))]
pub enum Command {
    /// Transfer funds between two accounts.
    Transfer(Transaction),
    /// Create a new account with zero balance.
    CreateAccount(u128),
    /// Create account with initial balance (for bootstrapping).
    CreateAccountWithBalance { id: u128, balance: i64 },
}

/// A batch of commands with metadata for sequencing and fencing.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
#[rkyv(derive(Debug))]
pub struct Batch {
    /// Monotonically increasing batch identifier.
    pub batch_id: u64,
    /// Fencing token from leader election. Used to reject stale batches.
    pub fencing_token: u64,
    /// Commands in this batch.
    pub commands: Vec<Command>,
}

impl Batch {
    pub fn new(batch_id: u64, fencing_token: u64, commands: Vec<Command>) -> Self {
        Self {
            batch_id,
            fencing_token,
            commands,
        }
    }
}

/// Result of applying a single command.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
#[rkyv(derive(Debug))]
pub enum CommandResult {
    /// Command succeeded.
    Ok,
    /// Transfer succeeded, returns new balances (debit_balance, credit_balance).
    TransferOk {
        debit_balance: i64,
        credit_balance: i64,
    },
    /// Account created successfully.
    AccountCreated(u128),
    /// Error occurred.
    Error(String),
}

/// Result of applying an entire batch.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
#[rkyv(derive(Debug))]
pub struct BatchResult {
    pub batch_id: u64,
    pub results: Vec<CommandResult>,
}

impl BatchResult {
    pub fn new(batch_id: u64, results: Vec<CommandResult>) -> Self {
        Self { batch_id, results }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_transaction_creation() {
        let tx = Transaction::new(1, 100, 200, 5000, 1234567890);
        assert_eq!(tx.id, 1);
        assert_eq!(tx.account_debit, 100);
        assert_eq!(tx.account_credit, 200);
        assert_eq!(tx.amount, 5000);
    }

    #[test]
    fn test_rkyv_roundtrip() {
        let tx = Transaction::new(42, 100, 200, 1000, 9999);
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&tx).unwrap();

        let archived = rkyv::access::<ArchivedTransaction, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(archived.id, 42);
        assert_eq!(archived.amount, 1000);
    }

    #[test]
    fn test_batch_rkyv() {
        let batch = Batch::new(
            1,
            100,
            vec![
                Command::CreateAccount(1),
                Command::CreateAccount(2),
                Command::Transfer(Transaction::new(1, 1, 2, 500, 1000)),
            ],
        );

        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&batch).unwrap();
        let archived = rkyv::access::<ArchivedBatch, rkyv::rancor::Error>(&bytes).unwrap();

        assert_eq!(archived.batch_id, 1);
        assert_eq!(archived.commands.len(), 3);
    }
}
