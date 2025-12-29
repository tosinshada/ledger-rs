//! Benchmark for the ledger engine.
//!
//! Target: 1M ops/sec on a single core.

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use ledger_rs::core::{Batch, Command, LedgerState, Transaction};

fn create_test_commands(count: usize) -> Vec<Command> {
    let mut commands = Vec::with_capacity(count + 2);
    
    // Create two accounts first
    commands.push(Command::CreateAccountWithBalance {
        id: 1,
        balance: i64::MAX / 2,
    });
    commands.push(Command::CreateAccountWithBalance {
        id: 2,
        balance: i64::MAX / 2,
    });

    // Generate transfers
    for i in 0..count {
        commands.push(Command::Transfer(Transaction::new(
            i as u128,
            1,
            2,
            1,
            i as u64,
        )));
    }

    commands
}

fn bench_apply_batch(c: &mut Criterion) {
    let mut group = c.benchmark_group("ledger_engine");
    
    for batch_size in [100, 1000, 10000] {
        group.throughput(Throughput::Elements(batch_size as u64));
        group.bench_function(format!("apply_batch_{}", batch_size), |b| {
            let commands = create_test_commands(batch_size);
            
            b.iter_batched(
                || {
                    let mut ledger = LedgerState::with_capacity(10);
                    let batch = Batch::new(1, 1, commands.clone());
                    (ledger, batch)
                },
                |(mut ledger, batch)| {
                    black_box(ledger.apply_batch(&batch))
                },
                criterion::BatchSize::SmallInput,
            );
        });
    }

    group.finish();
}

fn bench_sequential_batches(c: &mut Criterion) {
    let mut group = c.benchmark_group("ledger_sequential");
    
    // Simulate realistic workload: many small batches
    let batch_count = 100;
    let commands_per_batch = 100;
    
    group.throughput(Throughput::Elements((batch_count * commands_per_batch) as u64));
    group.bench_function("sequential_100x100", |b| {
        let batches: Vec<Batch> = (0..batch_count)
            .map(|batch_id| {
                let commands: Vec<Command> = (0..commands_per_batch)
                    .map(|i| {
                        if batch_id == 0 && i < 2 {
                            Command::CreateAccountWithBalance {
                                id: i as u128 + 1,
                                balance: i64::MAX / 2,
                            }
                        } else {
                            Command::Transfer(Transaction::new(
                                (batch_id * commands_per_batch + i) as u128,
                                1,
                                2,
                                1,
                                (batch_id * commands_per_batch + i) as u64,
                            ))
                        }
                    })
                    .collect();
                Batch::new(batch_id as u64 + 1, 1, commands)
            })
            .collect();

        b.iter_batched(
            || {
                let ledger = LedgerState::with_capacity(10);
                (ledger, batches.clone())
            },
            |(mut ledger, batches)| {
                for batch in batches {
                    black_box(ledger.apply_batch(&batch));
                }
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

fn bench_serialization(c: &mut Criterion) {
    let mut group = c.benchmark_group("rkyv_serialization");

    let batch_sizes = [10, 100, 1000];

    for size in batch_sizes {
        let commands: Vec<Command> = (0..size)
            .map(|i| {
                Command::Transfer(Transaction::new(i as u128, 1, 2, 100, i as u64))
            })
            .collect();
        let batch = Batch::new(1, 1, commands);

        group.throughput(Throughput::Elements(size as u64));

        group.bench_function(format!("serialize_{}", size), |b| {
            b.iter(|| {
                black_box(rkyv::to_bytes::<rkyv::rancor::Error>(&batch).unwrap())
            });
        });

        // Pre-serialize for deserialization benchmark
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&batch).unwrap();

        group.bench_function(format!("deserialize_access_{}", size), |b| {
            b.iter(|| {
                black_box(
                    rkyv::access::<ledger_rs::core::ArchivedBatch, rkyv::rancor::Error>(&bytes)
                        .unwrap(),
                )
            });
        });
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_apply_batch,
    bench_sequential_batches,
    bench_serialization,
);
criterion_main!(benches);
