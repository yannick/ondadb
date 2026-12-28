//! Writes `tests/fixtures/prepared-reused-id/db`: a directory in the state a
//! binary without the reused-id guard (ondaDB before #93) leaves. Kept for
//! the record, not compiled by this crate; see README.md.
//!
//! Each step is a child process that exits with the database open (a crash),
//! as in `tests/managed_mode.rs`.

use std::time::Duration;

use ondadb::{ColumnFamilyConfig, Options, DB};

const DIR_ENV: &str = "REUSED_ID_FIXTURE_DIR";
const STEP_ENV: &str = "REUSED_ID_FIXTURE_STEP";

fn die(db: DB) -> ! {
    db.sync_wal().unwrap();
    let _db = db;
    std::process::exit(0)
}

#[test]
fn reused_id_fixture_step() {
    let (Ok(path), Ok(step)) = (std::env::var(DIR_ENV), std::env::var(STEP_ENV)) else {
        return;
    };
    let db = DB::open(Options {
        unified_memtable: true,
        ..Options::new(&path)
    })
    .unwrap();
    let a = match db.get_column_family("a") {
        Some(cf) => cf,
        None => db.create_column_family("a", ColumnFamilyConfig::default()).unwrap(),
    };
    match step.as_str() {
        // X prepared, a write beside it so the flush rotates, the flush, X
        // committed in the next generation, Y prepared there, and a flush
        // that unlinks X's generation while Y keeps the decision's.
        "decide" => {
            db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
                .unwrap();
            let mut t = db.begin();
            t.put(&a, b"x", b"first", Duration::ZERO).unwrap();
            t.prepare(&[1u8; 16]).unwrap();
            db.put(&a, b"k0", b"v", Duration::ZERO).unwrap();
            db.flush_memtable(&a).unwrap();
            db.commit_prepared(&[1u8; 16]).unwrap();
            let mut t = db.begin();
            t.put(&a, b"y", b"v", Duration::ZERO).unwrap();
            t.prepare(&[2u8; 16]).unwrap();
            db.flush_memtable(&a).unwrap();
            die(db)
        }
        // X prepared again, accepted by that binary, and left undecided.
        "reprepare" => {
            let mut t = db.begin();
            t.put(&a, b"x", b"second", Duration::ZERO).unwrap();
            t.prepare(&[1u8; 16]).expect("this binary accepts the reused id");
            die(db)
        }
        other => panic!("unknown step {other}"),
    }
}
