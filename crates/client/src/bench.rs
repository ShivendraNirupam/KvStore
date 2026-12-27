//! A closed-loop load test: each task sends a request, waits for it, then sends the next.

use std::time::Instant;

use tokio::task::JoinSet;
use tonic::Status;

use crate::Client;

const KEYS: u64 = 10_000;

fn key(i: u64) -> Vec<u8> {
    format!("key{i:08}").into_bytes()
}

/// Runs `ops` operations spread over `concurrency` tasks, then prints throughput and latency.
pub async fn run(
    client: Client,
    ops: usize,
    concurrency: usize,
    value_size: usize,
    read_ratio: f64,
) -> Result<(), Status> {
    let value = vec![b'x'; value_size];

    // Load every key first, so reads find something
    let mut c = client.clone();
    for i in 0..KEYS {
        c.set(&key(i), &value).await?;
    }

    let per_task = ops / concurrency;
    let started = Instant::now();
    let mut tasks = JoinSet::new();
    for t in 0..concurrency {
        let mut c = client.clone();
        let value = value.clone();
        tasks.spawn(async move {
            // xorshift: a tiny, fast random number generator, seeded per task
            let mut rng = (t as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut latencies = Vec::with_capacity(per_task);
            for _ in 0..per_task {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let k = key(rng % KEYS);
                let is_read = ((rng >> 11) as f64 / (1u64 << 53) as f64) < read_ratio;

                let t0 = Instant::now();
                if is_read {
                    c.get(&k).await?;
                } else {
                    c.set(&k, &value).await?;
                }
                latencies.push(t0.elapsed());
            }
            Ok::<_, Status>(latencies)
        });
    }

    let mut all = Vec::with_capacity(per_task * concurrency);
    while let Some(result) = tasks.join_next().await {
        all.extend(result.expect("a benchmark task panicked")?);
    }
    let elapsed = started.elapsed().as_secs_f64();

    all.sort_unstable();
    let pct = |p: f64| all[((all.len() as f64 * p) as usize).min(all.len() - 1)];
    println!(
        "{} ops in {:.2} s: {:.0} ops/s ({:.0}% reads, {} tasks, {} B values)",
        all.len(),
        elapsed,
        all.len() as f64 / elapsed,
        read_ratio * 100.0,
        concurrency,
        value_size
    );
    println!(
        "latency: p50 {:?}, p99 {:?}, p99.9 {:?}, max {:?}",
        pct(0.50),
        pct(0.99),
        pct(0.999),
        all[all.len() - 1]
    );
    Ok(())
}
