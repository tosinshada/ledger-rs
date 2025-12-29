//! The ledger state machine.
//!
//! This is the hot path. Must be:
//! - Deterministic (no I/O, no system time, no randomness)
//! - Fast (target: 1M ops/sec single-threaded)

use rustc_hash::FxHashMap;
use thiserror::Error;

use super::{Account, Batch, BatchResult, Command, CommandResult, Transaction};

/// Errors that can occur during ledger operations.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum LedgerError {
    #[error("account {0} not found")]
    AccountNotFound(u128),

    #[error("account {0} already exists")]
    AccountAlreadyExists(u128),

    #[error("insufficient funds in account {account}: has {balance}, needs {required}")]
    InsufficientFunds {
        account: u128,
        balance: i64,
        required: u64,
    },

    #[error("invalid amount: {0}")]
    InvalidAmount(u64),

    #[error("self-transfer not allowed for account {0}")]
    SelfTransfer(u128),

    #[error("stale fencing token: got {got}, expected >= {expected}")]
    StaleFencingToken { got: u64, expected: u64 },
}

/// The ledger state machine.
///
/// Holds all account balances in memory. Operations are applied atomically
/// within a batch, but individual commands may fail independently.
#[derive(Debug)]
pub struct LedgerState {
    /// Account balances. Using FxHashMap for speed.
    accounts: FxHashMap<u128, Account>,

    /// Last processed batch ID for idempotency.
    last_batch_id: u64,

    /// Current fencing token. Reject batches with older tokens.
    current_fencing_token: u64,

    /// Running hash of state for determinism verification.
    state_hash: u64,
}

impl Default for LedgerState {
    fn default() -> Self {
        Self::new()
    }
}

impl LedgerState {
    /// Create a new empty ledger state.
    pub fn new() -> Self {
        Self {
            accounts: FxHashMap::default(),
            last_batch_id: 0,
            current_fencing_token: 0,
            state_hash: 0,
        }
    }

    /// Create ledger with pre-allocated capacity.
    pub fn with_capacity(account_capacity: usize) -> Self {
        Self {
            accounts: FxHashMap::with_capacity_and_hasher(account_capacity, Default::default()),
            last_batch_id: 0,
            current_fencing_token: 0,
            state_hash: 0,
        }
    }

    /// Get current state hash for determinism verification.
    pub fn state_hash(&self) -> u64 {
        self.state_hash
    }

    /// Get last processed batch ID.
    pub fn last_batch_id(&self) -> u64 {
        self.last_batch_id
    }

    /// Get account by ID.
    pub fn get_account(&self, id: u128) -> Option<&Account> {
        self.accounts.get(&id)
    }

    /// Get number of accounts.
    pub fn account_count(&self) -> usize {
        self.accounts.len()
    }

    /// Update fencing token. Called when leader election occurs.
    pub fn update_fencing_token(&mut self, token: u64) {
        self.current_fencing_token = token;
    }

    /// Apply a batch of commands atomically.
    ///
    /// Returns results for each command. Individual commands may fail
    /// without affecting others (unless you want all-or-nothing semantics).
    pub fn apply_batch(&mut self, batch: &Batch) -> BatchResult {
        // Check fencing token
        if batch.fencing_token < self.current_fencing_token {
            return BatchResult::new(
                batch.batch_id,
                vec![CommandResult::Error(format!(
                    "stale fencing token: got {}, expected >= {}",
                    batch.fencing_token, self.current_fencing_token
                ))],
            );
        }

        // Update fencing token if newer
        if batch.fencing_token > self.current_fencing_token {
            self.current_fencing_token = batch.fencing_token;
        }

        // Skip if already processed (idempotency)
        if batch.batch_id <= self.last_batch_id {
            return BatchResult::new(
                batch.batch_id,
                vec![CommandResult::Error(format!(
                    "batch {} already processed, last was {}",
                    batch.batch_id, self.last_batch_id
                ))],
            );
        }

        let mut results = Vec::with_capacity(batch.commands.len());

        for cmd in &batch.commands {
            let result = self.apply_command(cmd);
            results.push(result);
        }

        self.last_batch_id = batch.batch_id;
        self.update_state_hash();

        BatchResult::new(batch.batch_id, results)
    }

    /// Apply a single command. Internal use.
    fn apply_command(&mut self, cmd: &Command) -> CommandResult {
        match cmd {
            Command::CreateAccount(id) => self.create_account(*id),
            Command::CreateAccountWithBalance { id, balance } => {
                self.create_account_with_balance(*id, *balance)
            }
            Command::Transfer(tx) => self.apply_transfer(tx),
        }
    }

    fn create_account(&mut self, id: u128) -> CommandResult {
        if self.accounts.contains_key(&id) {
            return CommandResult::Error(format!("account {} already exists", id));
        }
        self.accounts.insert(id, Account::new(id));
        CommandResult::AccountCreated(id)
    }

    fn create_account_with_balance(&mut self, id: u128, balance: i64) -> CommandResult {
        if self.accounts.contains_key(&id) {
            return CommandResult::Error(format!("account {} already exists", id));
        }
        self.accounts.insert(id, Account::with_balance(id, balance));
        CommandResult::AccountCreated(id)
    }

    fn apply_transfer(&mut self, tx: &Transaction) -> CommandResult {
        // Validate: no self-transfer
        if tx.account_debit == tx.account_credit {
            return CommandResult::Error(format!(
                "self-transfer not allowed for account {}",
                tx.account_debit
            ));
        }

        // Validate: amount > 0
        if tx.amount == 0 {
            return CommandResult::Error("transfer amount must be positive".to_string());
        }

        // Check debit account exists
        let debit_account = match self.accounts.get(&tx.account_debit) {
            Some(acc) => acc,
            None => {
                return CommandResult::Error(format!(
                    "debit account {} not found",
                    tx.account_debit
                ))
            }
        };

        // Check sufficient funds
        let amount_i64 = tx.amount as i64;
        if debit_account.balance < amount_i64 {
            return CommandResult::Error(format!(
                "insufficient funds in account {}: has {}, needs {}",
                tx.account_debit, debit_account.balance, tx.amount
            ));
        }

        // Check credit account exists
        if !self.accounts.contains_key(&tx.account_credit) {
            return CommandResult::Error(format!(
                "credit account {} not found",
                tx.account_credit
            ));
        }

        // Apply the transfer
        let debit_acc = self.accounts.get_mut(&tx.account_debit).unwrap();
        debit_acc.balance -= amount_i64;
        let new_debit_balance = debit_acc.balance;

        let credit_acc = self.accounts.get_mut(&tx.account_credit).unwrap();
        credit_acc.balance += amount_i64;
        let new_credit_balance = credit_acc.balance;

        CommandResult::TransferOk {
            debit_balance: new_debit_balance,
            credit_balance: new_credit_balance,
        }
    }

    /// Update running hash of state.
    /// Simple XOR-based hash for speed; replace with cryptographic hash if needed.
    fn update_state_hash(&mut self) {
        let mut hash: u64 = 0;
        for (id, account) in &self.accounts {
            // Mix account id and balance into hash
            let id_low = *id as u64;
            let id_high = (*id >> 64) as u64;
            hash ^= id_low.wrapping_mul(0x517cc1b727220a95);
            hash ^= id_high.wrapping_mul(0x5851f42d4c957f2d);
            hash ^= (account.balance as u64).wrapping_mul(0x9e3779b97f4a7c15);
        }
        hash ^= self.last_batch_id.wrapping_mul(0x6a09e667f3bcc908);
        self.state_hash = hash;
    }

    /// Compute a deterministic hash of all balances for verification.
    pub fn compute_balance_hash(&self) -> u64 {
        let mut sorted_accounts: Vec<_> = self.accounts.iter().collect();
        sorted_accounts.sort_by_key(|(id, _)| *id);

        let mut hash: u64 = 0;
        for (id, account) in sorted_accounts {
            let id_low = *id as u64;
            let id_high = (*id >> 64) as u64;
            hash = hash.wrapping_add(id_low.wrapping_mul(31));
            hash = hash.wrapping_add(id_high.wrapping_mul(37));
            hash = hash.wrapping_add((account.balance as u64).wrapping_mul(41));
        }
        hash
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup_ledger() -> LedgerState {
        let mut ledger = LedgerState::new();
        let batch = Batch::new(
            1,
            1,
            vec![
                Command::CreateAccountWithBalance { id: 1, balance: 1000 },
                Command::CreateAccountWithBalance { id: 2, balance: 500 },
            ],
        );
        ledger.apply_batch(&batch);
        ledger
    }

    #[test]
    fn test_create_account() {
        let mut ledger = LedgerState::new();
        let batch = Batch::new(1, 1, vec![Command::CreateAccount(42)]);
        let result = ledger.apply_batch(&batch);

        assert_eq!(result.results.len(), 1);
        assert!(matches!(result.results[0], CommandResult::AccountCreated(42)));
        assert!(ledger.get_account(42).is_some());
    }

    #[test]
    fn test_transfer() {
        let mut ledger = setup_ledger();

        let tx = Transaction::new(1, 1, 2, 300, 1000);
        let batch = Batch::new(2, 1, vec![Command::Transfer(tx)]);
        let result = ledger.apply_batch(&batch);

        assert!(matches!(
            result.results[0],
            CommandResult::TransferOk {
                debit_balance: 700,
                credit_balance: 800,
            }
        ));

        assert_eq!(ledger.get_account(1).unwrap().balance, 700);
        assert_eq!(ledger.get_account(2).unwrap().balance, 800);
    }

    #[test]
    fn test_insufficient_funds() {
        let mut ledger = setup_ledger();

        let tx = Transaction::new(1, 1, 2, 2000, 1000);
        let batch = Batch::new(2, 1, vec![Command::Transfer(tx)]);
        let result = ledger.apply_batch(&batch);

        assert!(matches!(result.results[0], CommandResult::Error(_)));
        // Balances unchanged
        assert_eq!(ledger.get_account(1).unwrap().balance, 1000);
        assert_eq!(ledger.get_account(2).unwrap().balance, 500);
    }

    #[test]
    fn test_idempotency() {
        let mut ledger = setup_ledger();

        let tx = Transaction::new(1, 1, 2, 100, 1000);
        let batch = Batch::new(2, 1, vec![Command::Transfer(tx.clone())]);

        // First apply
        ledger.apply_batch(&batch);
        let balance_after_first = ledger.get_account(1).unwrap().balance;

        // Second apply of same batch - should be rejected
        let result = ledger.apply_batch(&batch);
        assert!(matches!(result.results[0], CommandResult::Error(_)));

        // Balance unchanged from first apply
        assert_eq!(ledger.get_account(1).unwrap().balance, balance_after_first);
    }

    #[test]
    fn test_fencing_token() {
        let mut ledger = setup_ledger();
        ledger.update_fencing_token(10);

        // Stale token should be rejected
        let batch = Batch::new(2, 5, vec![Command::CreateAccount(99)]);
        let result = ledger.apply_batch(&batch);
        assert!(matches!(result.results[0], CommandResult::Error(_)));

        // Current token should work
        let batch = Batch::new(2, 10, vec![Command::CreateAccount(99)]);
        let result = ledger.apply_batch(&batch);
        assert!(matches!(result.results[0], CommandResult::AccountCreated(99)));
    }

    #[test]
    fn test_determinism() {
        // Apply same operations twice, verify same hash
        let ops = vec![
            Command::CreateAccountWithBalance { id: 1, balance: 1000 },
            Command::CreateAccountWithBalance { id: 2, balance: 2000 },
            Command::Transfer(Transaction::new(1, 1, 2, 500, 100)),
            Command::Transfer(Transaction::new(2, 2, 1, 200, 200)),
        ];

        let mut ledger1 = LedgerState::new();
        let mut ledger2 = LedgerState::new();

        let batch = Batch::new(1, 1, ops);
        ledger1.apply_batch(&batch);
        ledger2.apply_batch(&batch);

        assert_eq!(ledger1.compute_balance_hash(), ledger2.compute_balance_hash());
        assert_eq!(ledger1.state_hash(), ledger2.state_hash());
    }
}
