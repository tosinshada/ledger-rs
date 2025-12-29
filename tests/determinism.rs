//! Determinism test: verify that the ledger produces identical results
//! when given the same sequence of operations.

use ledger_rs::core::{Batch, Command, LedgerState, Transaction};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

fn generate_random_commands(rng: &mut StdRng, count: usize, num_accounts: u128) -> Vec<Command> {
    let mut commands = Vec::with_capacity(count);

    for i in 0..count {
        let from = rng.random_range(0..num_accounts);
        let to = loop {
            let t = rng.random_range(0..num_accounts);
            if t != from {
                break t;
            }
        };
        let amount = rng.random_range(1..100);
        let timestamp = i as u64;

        commands.push(Command::Transfer(Transaction::new(
            i as u128,
            from,
            to,
            amount,
            timestamp,
        )));
    }

    commands
}

fn setup_accounts(ledger: &mut LedgerState, num_accounts: u128, initial_balance: i64) {
    let commands: Vec<Command> = (0..num_accounts)
        .map(|id| Command::CreateAccountWithBalance {
            id,
            balance: initial_balance,
        })
        .collect();

    let batch = Batch::new(1, 1, commands);
    ledger.apply_batch(&batch);
}

#[test]
fn test_determinism_10k_transactions() {
    const NUM_ACCOUNTS: u128 = 100;
    const NUM_TRANSACTIONS: usize = 10_000;
    const INITIAL_BALANCE: i64 = 1_000_000;
    const SEED: u64 = 12345;

    // First run
    let mut ledger1 = LedgerState::with_capacity(NUM_ACCOUNTS as usize);
    setup_accounts(&mut ledger1, NUM_ACCOUNTS, INITIAL_BALANCE);

    let mut rng1 = StdRng::seed_from_u64(SEED);
    let commands1 = generate_random_commands(&mut rng1, NUM_TRANSACTIONS, NUM_ACCOUNTS);
    let batch1 = Batch::new(2, 1, commands1);
    let result1 = ledger1.apply_batch(&batch1);
    let hash1 = ledger1.compute_balance_hash();

    // Second run (identical)
    let mut ledger2 = LedgerState::with_capacity(NUM_ACCOUNTS as usize);
    setup_accounts(&mut ledger2, NUM_ACCOUNTS, INITIAL_BALANCE);

    let mut rng2 = StdRng::seed_from_u64(SEED);
    let commands2 = generate_random_commands(&mut rng2, NUM_TRANSACTIONS, NUM_ACCOUNTS);
    let batch2 = Batch::new(2, 1, commands2);
    let result2 = ledger2.apply_batch(&batch2);
    let hash2 = ledger2.compute_balance_hash();

    // Verify determinism
    assert_eq!(hash1, hash2, "Balance hashes must be identical");
    assert_eq!(
        result1.results.len(),
        result2.results.len(),
        "Result counts must match"
    );

    // Verify each result matches
    for (i, (r1, r2)) in result1.results.iter().zip(result2.results.iter()).enumerate() {
        assert_eq!(r1, r2, "Result {} must be identical", i);
    }

    println!("Determinism test passed!");
    println!("  Accounts: {}", NUM_ACCOUNTS);
    println!("  Transactions: {}", NUM_TRANSACTIONS);
    println!("  Final hash: {:016x}", hash1);
}

#[test]
fn test_determinism_with_failures() {
    // Test that failed transactions don't affect determinism
    const NUM_ACCOUNTS: u128 = 10;
    const INITIAL_BALANCE: i64 = 100;

    let commands = vec![
        // This will succeed
        Command::Transfer(Transaction::new(1, 0, 1, 50, 100)),
        // This will fail (insufficient funds after first transfer)
        Command::Transfer(Transaction::new(2, 0, 1, 100, 200)),
        // This will succeed
        Command::Transfer(Transaction::new(3, 1, 0, 25, 300)),
        // This will fail (account doesn't exist)
        Command::Transfer(Transaction::new(4, 99, 0, 10, 400)),
    ];

    // First run
    let mut ledger1 = LedgerState::with_capacity(NUM_ACCOUNTS as usize);
    setup_accounts(&mut ledger1, NUM_ACCOUNTS, INITIAL_BALANCE);
    let batch1 = Batch::new(2, 1, commands.clone());
    ledger1.apply_batch(&batch1);
    let hash1 = ledger1.compute_balance_hash();

    // Second run
    let mut ledger2 = LedgerState::with_capacity(NUM_ACCOUNTS as usize);
    setup_accounts(&mut ledger2, NUM_ACCOUNTS, INITIAL_BALANCE);
    let batch2 = Batch::new(2, 1, commands);
    ledger2.apply_batch(&batch2);
    let hash2 = ledger2.compute_balance_hash();

    assert_eq!(hash1, hash2);

    // Verify expected balances
    assert_eq!(ledger1.get_account(0).unwrap().balance, 75); // 100 - 50 + 25
    assert_eq!(ledger1.get_account(1).unwrap().balance, 125); // 100 + 50 - 25
}

#[test]
fn test_state_hash_changes() {
    let mut ledger = LedgerState::new();

    let batch1 = Batch::new(
        1,
        1,
        vec![Command::CreateAccountWithBalance { id: 1, balance: 1000 }],
    );
    ledger.apply_batch(&batch1);
    let hash1 = ledger.state_hash();

    let batch2 = Batch::new(
        2,
        1,
        vec![Command::CreateAccountWithBalance { id: 2, balance: 2000 }],
    );
    ledger.apply_batch(&batch2);
    let hash2 = ledger.state_hash();

    assert_ne!(hash1, hash2, "State hash should change after modification");
}
