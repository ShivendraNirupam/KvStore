//! Measures point lookups across many SSTables, with and without bloom filters.
//!
//! Run with: cargo run --release -p storage --example lookup_bench

use std::path::Path;
use std::time::Instant;

use storage::sstable::{self, Table};

const TABLES: u64 = 50;
const KEYS: u64 = 200_000; // spread evenly over the tables
const LOOKUPS: u64 = 100_000;

fn key(i: u64) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

/// Table `t` holds every key `i` with `i % TABLES == t`, so all tables cover the same
/// key range and no table can be skipped just by looking at its first and last key.
fn build(dir: &Path, bits_per_key: usize) -> Vec<Table> {
    (0..TABLES)
        .map(|t| {
            let path = dir.join(format!("{t:06}.sst"));
            let keys: Vec<Vec<u8>> = (t..KEYS).step_by(TABLES as usize).map(key).collect();
            let value = [b'v'; 32];
            sstable::write(
                &path,
                keys.iter().map(|k| (k.as_slice(), Some(&value[..]))),
                bits_per_key,
            )
            .unwrap();
            Table::open(&path).unwrap()
        })
        .collect()
}

/// Looks each key up newest table first, like `LsmEngine::get`, and reports the cost.
fn measure(name: &str, tables: &[Table], keys: impl Iterator<Item = Vec<u8>>) {
    let reads_before: u64 = tables.iter().map(Table::block_reads).sum();
    let started = Instant::now();
    let mut found = 0u64;
    for k in keys {
        for table in tables.iter().rev() {
            if table.get(&k).unwrap().is_some() {
                found += 1;
                break;
            }
        }
    }
    let elapsed = started.elapsed();
    let reads = tables.iter().map(Table::block_reads).sum::<u64>() - reads_before;
    println!(
        "  {name:<28} {:>7.2} µs/lookup  {:>6.2} block reads/lookup  ({found} found)",
        elapsed.as_secs_f64() * 1e6 / LOOKUPS as f64,
        reads as f64 / LOOKUPS as f64,
    );
}

fn main() {
    println!("{TABLES} tables, {KEYS} keys, {LOOKUPS} lookups per test\n");
    for bits_per_key in [0, 10] {
        let dir = tempfile::tempdir_in(".").unwrap();
        let tables = build(dir.path(), bits_per_key);
        println!("bloom filter: {bits_per_key} bits per key");
        // Keys that sit between real keys ("key00000123x"), so no table has them.
        measure(
            "missing keys",
            &tables,
            (0..LOOKUPS).map(|i| [key(i), b"x".to_vec()].concat()),
        );
        // Keys stored only in the oldest table: every newer table must be ruled out first.
        measure(
            "keys in the oldest table",
            &tables,
            (0..LOOKUPS).map(|i| key((i % (KEYS / TABLES)) * TABLES)),
        );
        println!();
    }
}
