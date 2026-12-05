//! Writes the directories under `tests/fixtures/unified-byte-order-fragments/`.
//!
//! NOT part of the test suite, and it cannot be: it has to run against the
//! unified flush as it was up to ondaDB 0.20.1, which fragmented a family's
//! range tombstones in byte order. Built and run once, in release mode (a
//! debug build of those versions panics in the flush thread instead of
//! writing the table), from a checkout of commit 7a4f6c5 (v0.20.1-13):
//!
//! ```sh
//! git archive 7a4f6c5 | tar -x -C /tmp/onda-7a4f6c5
//! cp generator.rs /tmp/onda-7a4f6c5/tests/byte_order_fixtures.rs
//! cd /tmp/onda-7a4f6c5
//! BYTE_ORDER_FIXTURES=/tmp/out cargo test --release --test byte_order_fixtures -- --nocapture
//! ```
//!
//! Each scenario runs in a process of its own (the test re-executes itself),
//! prints what that binary read back after its flush, and closes cleanly.
//! `LOCK` is removed afterwards. The bytes are not reproducible (file ids and
//! the instance nonce follow the run); `SHA256SUMS` pins the ones committed.

use std::time::Duration;

use ondadb::format::CAP_RANGE_DELETES;
use ondadb::{ColumnFamilyConfig, Options, DB};

const SCENARIOS: [&str; 4] = [
    "int64-two-spans",
    "int64-spans-over-a-table",
    "case-insensitive-two-spans",
    "case-insensitive-spans-over-a-table",
];

const INTS: [i64; 7] = [-300, -2, -1, 0, 1, 2, 300];
const WORDS: [&str; 12] = ["A", "a", "Aa", "Ab", "B", "b", "C", "c", "D", "d", "Z", "z"];

fn int(n: i64) -> Vec<u8> {
    n.to_be_bytes().to_vec()
}

fn family(db: &DB, comparator: &str) -> std::sync::Arc<ondadb::ColumnFamily> {
    db.create_column_family(
        "r",
        ColumnFamilyConfig {
            comparator_name: comparator.into(),
            ..Default::default()
        },
    )
    .unwrap()
}

fn show(what: &str, got: ondadb::Result<Vec<u8>>) {
    match got {
        Ok(v) => println!("  {what} = {}", String::from_utf8_lossy(&v)),
        Err(e) => println!("  {what}: {e}"),
    }
}

fn write(root: &std::path::Path, scenario: &str) {
    let dir = root.join(scenario).join("db");
    std::fs::create_dir_all(&dir).unwrap();
    let mut opts = Options::new(dir.to_str().unwrap());
    opts.unified_memtable = true;
    let db = DB::open(opts).unwrap();
    db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
    println!("{scenario}");
    let put = |r: &std::sync::Arc<ondadb::ColumnFamily>, k: &[u8], v: &str| {
        db.put(r, k, v.as_bytes(), Duration::ZERO).unwrap();
    };
    match scenario {
        // Shape 2a: two spans on either side of zero, flushed with the points
        // they cover. Byte order puts the positive span first.
        "int64-two-spans" | "int64-spans-over-a-table" => {
            let r = family(&db, "int64");
            for n in INTS {
                put(&r, &int(n), &format!("v{n}"));
            }
            if scenario == "int64-spans-over-a-table" {
                // The points in a table of their own; the spans' table then
                // holds nothing else.
                db.flush_memtable(&r).unwrap();
            }
            db.delete_range(&r, &int(1), &int(300)).unwrap();
            db.delete_range(&r, &int(-300), &int(-1)).unwrap();
            if scenario == "int64-two-spans" {
                put(&r, &int(-2), "back");
            }
            println!("  flush: {:?}", db.flush_memtable(&r).map_err(|e| e.to_string()));
            for n in INTS {
                show(&n.to_string(), db.get(&r, &int(n)));
            }
        }
        // Shape 2b: `[a, c)`, a put of `Aa` (which only that span covers),
        // then `[B, d)`. Byte order splits them as `[B,a) [a,c) [c,d)`.
        "case-insensitive-two-spans" | "case-insensitive-spans-over-a-table" => {
            let r = family(&db, "case_insensitive");
            for k in WORDS {
                put(&r, k.as_bytes(), "v");
            }
            if scenario == "case-insensitive-spans-over-a-table" {
                db.flush_memtable(&r).unwrap();
            }
            db.delete_range(&r, b"a", b"c").unwrap();
            put(&r, b"Aa", "again");
            db.delete_range(&r, b"B", b"d").unwrap();
            println!("  flush: {:?}", db.flush_memtable(&r).map_err(|e| e.to_string()));
            for k in WORDS {
                show(k, db.get(&r, k.as_bytes()));
            }
        }
        _ => unreachable!(),
    }
    println!("  close: {:?}", db.close().map_err(|e| e.to_string()));
    let _ = std::fs::remove_file(dir.join("LOCK"));
}

#[test]
fn byte_order_fixtures() {
    let Ok(root) = std::env::var("BYTE_ORDER_FIXTURES") else {
        return;
    };
    if let Ok(scenario) = std::env::var("BYTE_ORDER_SCENARIO") {
        write(std::path::Path::new(&root), &scenario);
        return;
    }
    for scenario in SCENARIOS {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["byte_order_fixtures", "--exact", "--nocapture"])
            .env("BYTE_ORDER_SCENARIO", scenario)
            .status()
            .unwrap();
        assert!(status.success(), "{scenario}");
    }
}
