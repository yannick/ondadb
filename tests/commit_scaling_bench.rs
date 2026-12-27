//! Aggregate throughput of concurrent single-op commits (issue #62): N OS
//! threads, each calling `DB::put` on one shared family with 100-byte values,
//! under `SyncMode::Interval`, with the WAL write buffer off and on, in both
//! layouts.
//!
//! Before group commit every commit took `commit_mu` for its whole apply —
//! one `write(2)` per commit included — so aggregate throughput *fell* as
//! threads were added. The acceptance target is aggregate throughput that is
//! non-decreasing from 1 to 8 threads.
//!
//! `#[ignore]`d — it is a measurement, not a gate. Run it with:
//!
//! ```sh
//! cargo test --release --features unsafe-fastpath --test commit_scaling_bench \
//!     -- --ignored --nocapture --test-threads 1
//! ```
//!
//! `ONDA_SCALING_RUNS` (default 5) sets the runs per configuration,
//! `ONDA_SCALING_OPS` (default 400000) the puts per run, split evenly across
//! the threads, `ONDA_SCALING_ONLY` = `per-cf` | `unified` one layout, and
//! `ONDA_SCALING_THREADS` / `ONDA_SCALING_BUFFERS` comma-separated lists replace
//! the thread counts (1,2,4,8) and WAL buffer sizes in bytes (0,262144), and
//! `ONDA_SCALING_SYNC` = `none` | `full` another sync mode than `Interval`.
//! This machine is thermally noisy (±15-20 % run to run): configurations are
//! interleaved run by run, so a thermal swing hits them all alike, and the
//! median is reported.

use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use ondadb::{ColumnFamilyConfig, Options, SyncMode, DB};

const THREADS: [usize; 4] = [1, 2, 4, 8];
const BUFFERS: [usize; 2] = [0, 256 * 1024];

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

/// One run: a fresh database, `threads` writers, `ops` puts in all.
fn run(unified: bool, buffer: usize, threads: usize, ops: usize) -> f64 {
    let sync = match std::env::var("ONDA_SCALING_SYNC").as_deref() {
        Ok("none") => SyncMode::None,
        Ok("full") => SyncMode::Full,
        _ => SyncMode::Interval,
    };
    let dir = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.wal_write_buffer_size = buffer;
    opts.unified_memtable = unified;
    opts.unified_memtable_sync_mode = sync;
    let db = Arc::new(DB::open(opts).unwrap());
    let cf = db
        .create_column_family(
            "c",
            ColumnFamilyConfig {
                sync_mode: sync,
                ..ColumnFamilyConfig::default()
            },
        )
        .unwrap();
    let per_thread = ops / threads;
    let value = vec![0xabu8; 100];
    let barrier = Arc::new(Barrier::new(threads + 1));
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let (db, cf, barrier, value) = (db.clone(), cf.clone(), barrier.clone(), value.clone());
            std::thread::spawn(move || {
                barrier.wait();
                for i in 0..per_thread {
                    let key = format!("t{t:02}/{i:012}");
                    db.put(&cf, key.as_bytes(), &value, Duration::ZERO).unwrap();
                }
            })
        })
        .collect();
    barrier.wait();
    let started = Instant::now();
    for handle in handles {
        handle.join().unwrap();
    }
    let elapsed = started.elapsed().as_secs_f64();
    drop(cf);
    match Arc::try_unwrap(db) {
        Ok(db) => db.close().unwrap(),
        Err(_) => panic!("writer threads still hold the database"),
    }
    (per_thread * threads) as f64 / elapsed
}

#[test]
#[ignore = "measurement, not a gate; run with --ignored --nocapture"]
fn concurrent_single_op_put_scaling() {
    let runs = env_usize("ONDA_SCALING_RUNS", 5);
    let ops = env_usize("ONDA_SCALING_OPS", 400_000);
    let only = std::env::var("ONDA_SCALING_ONLY").ok();
    let layouts: Vec<(bool, &str)> = [(false, "per-cf"), (true, "unified")]
        .into_iter()
        .filter(|(_, name)| only.as_deref().is_none_or(|o| o == *name))
        .collect();
    let mut configs = Vec::new();
    let threads_list: Vec<usize> = match std::env::var("ONDA_SCALING_THREADS") {
        Ok(list) => list.split(',').filter_map(|t| t.trim().parse().ok()).collect(),
        Err(_) => THREADS.to_vec(),
    };
    let buffers: Vec<usize> = match std::env::var("ONDA_SCALING_BUFFERS") {
        Ok(list) => list.split(',').filter_map(|b| b.trim().parse().ok()).collect(),
        Err(_) => BUFFERS.to_vec(),
    };
    for &(unified, name) in &layouts {
        for &buffer in &buffers {
            for &threads in &threads_list {
                configs.push((unified, name, buffer, threads, Vec::new()));
            }
        }
    }
    for _ in 0..runs {
        for (unified, _, buffer, threads, results) in configs.iter_mut() {
            results.push(run(*unified, *buffer, *threads, ops));
        }
    }
    println!(
        "\n{runs} runs x {ops} single-op puts, 100 B values, sync {} (median ops/s)",
        std::env::var("ONDA_SCALING_SYNC").unwrap_or_else(|_| "interval".into())
    );
    println!("{:<8} {:>9} {:>8} {:>12}  runs", "layout", "buffer", "threads", "median");
    for (_, name, buffer, threads, results) in &configs {
        let mut sorted = results.clone();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let all: Vec<String> = sorted.iter().map(|r| format!("{:.0}k", r / 1e3)).collect();
        println!(
            "{name:<8} {:>9} {threads:>8} {:>12.0}  [{}]",
            if *buffer == 0 {
                "off".to_string()
            } else {
                format!("{}K", buffer / 1024)
            },
            median(results.clone()),
            all.join(" ")
        );
    }
}
