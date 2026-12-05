//! Writes `onda09-two-families/db`: an ondaDB **0.9** directory in the unified
//! layout whose two families hold range fragments cut in byte order.
//!
//! NOT part of the test suite: it has to run against ondaDB 0.9.x, whose
//! unified flush had the defect (and whose on-disk format this crate only
//! decodes). Built and run once, in release mode, from a clean export of the
//! tag `v0.9.1` (bf6678a):
//!
//! ```sh
//! git archive v0.9.1 | tar -x -C /tmp/onda-0.9.1
//! cp generator-0.9.rs /tmp/onda-0.9.1/tests/byte_order_fixtures.rs
//! cd /tmp/onda-0.9.1
//! BYTE_ORDER_FIXTURES=/tmp/out cargo test --release --test byte_order_fixtures -- --nocapture
//! ```
//!
//! It prints what 0.9.1 itself read back after the second flush, then closes
//! cleanly. `LOCK` is removed afterwards. (0.9's `flush_memtable` does not
//! seal the shared memtable of the unified layout, so the flushes go through
//! the lever its own tests use.)
//!
//! The `case_insensitive` keys differ in more than letter case on purpose:
//! 0.9.x called two keys that differ only in case equal, which is a defect of
//! its own (fixed in 0.10.1) and not the one recorded here.

use std::time::Duration;

use ondadb::format::CAP_RANGE_DELETES;
use ondadb::{ColumnFamilyConfig, Options, DB};

const INTS: [i64; 7] = [-300, -2, -1, 0, 1, 2, 300];
const WORDS: [&str; 9] = ["Aa", "Ab", "Ba", "bb", "Ca", "cb", "Da", "Za", "zb"];

fn int(n: i64) -> Vec<u8> {
    n.to_be_bytes().to_vec()
}

/// Seal the shared memtable and wait for its split flush.
fn flush(db: &DB) {
    db.rotate_unified_for_tests();
    while db.pending_flushes_for_tests() > 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn show(what: &str, got: ondadb::Result<Vec<u8>>) {
    match got {
        Ok(v) => println!("  {what} = {}", String::from_utf8_lossy(&v)),
        Err(e) => println!("  {what}: {e}"),
    }
}

#[test]
fn byte_order_fixtures() {
    let Ok(root) = std::env::var("BYTE_ORDER_FIXTURES") else {
        return;
    };
    let dir = std::path::Path::new(&root).join("onda09-two-families").join("db");
    std::fs::create_dir_all(&dir).unwrap();
    let mut opts = Options::new(dir.to_str().unwrap());
    opts.unified_memtable = true;
    let db = DB::open(opts).unwrap();
    db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
    let family = |name: &str, comparator: &str| {
        db.create_column_family(
            name,
            ColumnFamilyConfig {
                comparator_name: comparator.into(),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let i = family("i", "int64");
    let c = family("c", "case_insensitive");

    // The points, in a table of their own per family.
    for n in INTS {
        db.put(&i, &int(n), format!("v{n}").as_bytes(), Duration::ZERO).unwrap();
    }
    for k in WORDS {
        db.put(&c, k.as_bytes(), b"v", Duration::ZERO).unwrap();
    }
    flush(&db);

    // `i`: two spans on either side of zero, then a put above both. Byte order
    // puts the positive span first: unsorted in the family's order.
    db.delete_range(&i, &int(1), &int(300)).unwrap();
    db.delete_range(&i, &int(-300), &int(-1)).unwrap();
    db.put(&i, &int(-2), b"back", Duration::ZERO).unwrap();
    // `c`: `[a, c)`, a put of `Aa` (which only that span covers), `[B, d)`.
    // Byte order cuts them as `[B,a) [a,c) [c,d)`: the first is inverted in
    // the family's order.
    db.delete_range(&c, b"a", b"c").unwrap();
    db.put(&c, b"Aa", b"again", Duration::ZERO).unwrap();
    db.delete_range(&c, b"B", b"d").unwrap();
    flush(&db);

    println!("i (int64)");
    for n in INTS {
        show(&n.to_string(), db.get(&i, &int(n)));
    }
    println!("c (case_insensitive)");
    for k in WORDS {
        show(k, db.get(&c, k.as_bytes()));
    }
    println!("close: {:?}", db.close().map_err(|e| e.to_string()));
    let _ = std::fs::remove_file(dir.join("LOCK"));
}
