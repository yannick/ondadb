//! Measurements for `docs/performance.md` § Value-file dictionaries and
//! groups: the stored size of schema-sharing JSON values at 1, 4 and 16 KiB
//! under plain zstd, a per-table dictionary and compression groups, and the
//! point-read cost of a grouped table.
//!
//! ```sh
//! cargo test --release --test vlog_extras_bench -- --ignored --nocapture
//! ```

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use ondadb::cache::{BlockCache, FileCache};
use ondadb::comparator::default_comparator;
use ondadb::config::Compression;
use ondadb::sst::{Reader, ValueFileOptions, Writer, WriterOptions};
use ondadb::storage::LocalStorage;
use ondadb::value_file::VlogDictionary;

/// xorshift64*: deterministic, dependency-free.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn word(&mut self, n: usize) -> String {
        (0..n)
            .map(|_| (b'a' + (self.next() % 26) as u8) as char)
            .collect()
    }
}

/// A JSON order record of about `size` bytes: a shared schema with random
/// field values, the shape the spec's measurements used.
fn record(r: &mut Rng, i: u64, size: usize) -> Vec<u8> {
    let mut s = format!(
        "{{\"order_id\":{i},\"customer\":{{\"id\":{},\"name\":\"{} {}\",\"email\":\"{}@example.com\",\"tier\":\"{}\"}},\"currency\":\"EUR\",\"status\":\"{}\",\"lines\":[",
        r.next() % 1_000_000,
        r.word(6),
        r.word(8),
        r.word(7),
        ["gold", "silver", "bronze"][(r.next() % 3) as usize],
        ["paid", "shipped", "pending", "returned"][(r.next() % 4) as usize],
    );
    while s.len() + 120 < size {
        s.push_str(&format!(
            "{{\"sku\":\"SKU-{:06}\",\"title\":\"{}\",\"qty\":{},\"unit_price\":{}.{:02},\"warehouse\":\"wh-{}\"}},",
            r.next() % 1_000_000,
            r.word(10),
            1 + r.next() % 5,
            r.next() % 500,
            r.next() % 100,
            r.next() % 12
        ));
    }
    s.push_str("{}]}");
    while s.len() < size {
        s.push(' ');
    }
    s.into_bytes()
}

fn opts(compression: Compression, vlog: ValueFileOptions) -> WriterOptions {
    WriterOptions {
        compression,
        compression_rules: Vec::new(),
        cmp: default_comparator(),
        enable_bloom: false,
        bloom_fpr: None,
        klog_value_threshold: 256,
        block_size: 4096,
        expected_entries: 4096,
        use_btree: false,
        restart_interval: 16,
        extended_entries: false,
        prefix_delta: false,
        vlog,
    }
}

fn write(path: &Path, o: WriterOptions, values: &[Vec<u8>]) -> u64 {
    let mut w = Writer::new(path.to_str().unwrap(), o).unwrap();
    for (i, v) in values.iter().enumerate() {
        w.add(
            format!("k{i:08}").as_bytes(),
            v,
            i as u64 + 1,
            0,
            ondadb::format::KIND_PUT,
        )
        .unwrap();
    }
    w.finish().unwrap().vlog_size
}

fn values(size: usize, total: usize) -> Vec<Vec<u8>> {
    let mut r = Rng(0x9E37_79B9_7F4A_7C15);
    (0..(total / size) as u64)
        .map(|i| record(&mut r, i, size))
        .collect()
}

#[test]
#[ignore = "measurement; run in release with --nocapture"]
fn compression_gain_by_value_size() {
    let dir = tempfile::tempdir().unwrap();
    println!("| value | values | zstd | + dictionary (16 KiB) | saved | groups of 16 | saved |");
    println!("|---:|---:|---:|---:|---:|---:|---:|");
    for size in [1024usize, 4096, 16384] {
        // 16 MiB of values per table: the dictionary trains from the first
        // 2 MiB (the default budget) and codes the rest.
        let vals = values(size, 16 << 20);
        let plain = write(
            &dir.path().join(format!("p{size}.klog")),
            opts(Compression::Zstd, ValueFileOptions::default()),
            &vals,
        );
        let dict = write(
            &dir.path().join(format!("d{size}.klog")),
            opts(
                Compression::Zstd,
                ValueFileOptions {
                    group_bytes: 0,
                    dictionary: Some(VlogDictionary::new(16 << 10, 0)),
                },
            ),
            &vals,
        );
        let groups = write(
            &dir.path().join(format!("g{size}.klog")),
            opts(
                Compression::Zstd,
                ValueFileOptions {
                    group_bytes: 16 * size,
                    dictionary: None,
                },
            ),
            &vals,
        );
        let pct = |x: u64| 100.0 * (1.0 - x as f64 / plain as f64);
        println!(
            "| {} KiB | {} | {} | {} | {:.1}% | {} | {:.1}% |",
            size / 1024,
            vals.len(),
            plain,
            dict,
            pct(dict),
            groups,
            pct(groups)
        );
    }
}

#[test]
#[ignore = "measurement; run in release with --nocapture"]
fn point_read_cost_of_groups() {
    let dir = tempfile::tempdir().unwrap();
    let size = 4096;
    let vals = values(size, 32 << 20);
    println!("| table (4 KiB values) | vlog bytes | random get, cold caches | random get, 64 MiB cache (1 MiB value limit) |");
    println!("|---|---:|---:|---:|");
    for (name, group) in [
        ("ungrouped", 0usize),
        ("groups 64 KiB", 64 << 10),
        ("groups 256 KiB", 256 << 10),
    ] {
        let klog = dir.path().join(format!("r{group}.klog"));
        let bytes = write(
            &klog,
            opts(
                Compression::Zstd,
                ValueFileOptions {
                    group_bytes: group,
                    dictionary: None,
                },
            ),
            &vals,
        );
        let mut cells = Vec::new();
        for (cache, limit) in [(0i64, 0usize), (64 << 20, 1 << 20)] {
            let r = Reader::open(
                klog.to_str().unwrap(),
                LocalStorage::new(Arc::new(FileCache::new(4)), cfg!(feature = "mmap-reads")),
                Arc::new(BlockCache::new(cache)),
                1,
                default_comparator(),
                limit,
            )
            .unwrap();
            let mut rng = Rng(42);
            let n = 20_000;
            let t = Instant::now();
            for _ in 0..n {
                let i = rng.next() % vals.len() as u64;
                let (v, ..) = r.get(format!("k{i:08}").as_bytes(), u64::MAX, 0).unwrap();
                assert_eq!(v.unwrap().len(), size);
            }
            cells.push(format!(
                "{:.1} µs",
                t.elapsed().as_secs_f64() * 1e6 / n as f64
            ));
        }
        println!("| {name} | {bytes} | {} | {} |", cells[0], cells[1]);
    }
}
