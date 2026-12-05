//! A memtable rotation that cannot open its next WAL segment.
//!
//! The failed open used to be swallowed and the rotation completed anyway,
//! with **no WAL** behind the new memtable. Under the unified layout every
//! later commit then skipped its log append and was acknowledged all the
//! same, with nothing fail-stopped: writes that no crash would survive. In
//! the per-family layout every later write to the family failed with
//! `ReadOnly("wal unavailable")` until the database was reopened, and nothing
//! said why.
//!
//! A rotation that cannot open its segment now does not happen: the memtable
//! and its WAL stay as they are, and the database fail-stops, as it does for
//! any other failure on the write path.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ondadb::util::fault;
use ondadb::{ColumnFamily, ColumnFamilyConfig, OndaError, Options, DB};

const ZERO: Duration = Duration::ZERO;

fn opts(path: &Path, unified: bool) -> Options {
    let mut o = Options::new(path.to_str().unwrap());
    o.unified_memtable = unified;
    o
}

/// The directory as a crash at this instant would leave it.
fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let dst = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &dst);
        } else if entry.file_name() != "LOCK" {
            std::fs::copy(entry.path(), &dst).unwrap();
        }
    }
}

/// Every write the source acknowledged is in the crashed copy; `refused` is
/// not required to be.
fn assert_crash_keeps(dir: &Path, unified: bool, acknowledged: &[&[u8]]) {
    let crash = tempfile::tempdir().unwrap();
    copy_tree(dir, crash.path());
    let db = DB::open(opts(crash.path(), unified)).unwrap();
    let cf = db.get_column_family("f").unwrap();
    for key in acknowledged {
        assert_eq!(
            db.get(&cf, key).ok().as_deref(),
            Some(&b"v"[..]),
            "acknowledged write {:?} did not survive a crash",
            String::from_utf8_lossy(key)
        );
    }
    db.close().unwrap();
}

fn open(dir: &Path, unified: bool) -> (DB, Arc<ColumnFamily>) {
    let db = DB::open(opts(dir, unified)).unwrap();
    let cf = db
        .create_column_family("f", ColumnFamilyConfig::default())
        .unwrap();
    (db, cf)
}

/// A forced rotation (`flush_memtable`) whose segment cannot be opened: the
/// flush reports it, the database is fail-stopped, and nothing acknowledged
/// before or after is lost.
fn forced_rotation_fails(unified: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open(dir.path(), unified);
    db.put(&cf, b"before", b"v", ZERO).unwrap();

    fault::fail_nth(fault::Call::WalOpen, 1);
    let flushed = db.flush_memtable(&cf);
    fault::clear();

    // Whatever is acknowledged from here on must be as durable as any commit.
    let mut acknowledged: Vec<&[u8]> = vec![b"before"];
    match db.put(&cf, b"after", b"v", ZERO) {
        Ok(()) => acknowledged.push(b"after"),
        Err(OndaError::Poisoned(_)) => {}
        Err(other) => panic!("a write after the failed rotation: {other:?}"),
    }
    // Reads are untouched.
    assert_eq!(db.get(&cf, b"before").unwrap(), b"v");
    assert_crash_keeps(dir.path(), unified, &acknowledged);

    assert!(
        flushed.is_err(),
        "a flush whose rotation could not open its WAL segment reported success"
    );
    assert!(
        db.poisoned().is_some(),
        "the failed rotation did not fail-stop the database"
    );
    assert_eq!(
        acknowledged.len(),
        1,
        "a fail-stopped database took a write"
    );
}

#[test]
fn a_forced_rotation_that_cannot_open_its_wal_fail_stops_per_family() {
    forced_rotation_fails(false);
}

#[test]
fn a_forced_rotation_that_cannot_open_its_wal_fail_stops_unified() {
    forced_rotation_fails(true);
}

/// The size-triggered rotation at the end of a commit: the commit itself is
/// durable in the segment it was written to and stays acknowledged; the
/// rotation's failure fail-stops the database, and the next commit is refused
/// instead of going to a memtable with no log.
fn size_triggered_rotation_fails(unified: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path(), unified);
    o.unified_memtable_write_buffer_size = 1024;
    let db = DB::open(o).unwrap();
    let cf = db
        .create_column_family(
            "f",
            ColumnFamilyConfig {
                write_buffer_size: 1024,
                ..ColumnFamilyConfig::default()
            },
        )
        .unwrap();
    db.put(&cf, b"before", b"v", ZERO).unwrap();

    // Past the threshold: this commit asks for the rotation.
    fault::fail_nth(fault::Call::WalOpen, 1);
    let filled = db.put(&cf, b"filler", &[7u8; 4096], ZERO);
    fault::clear();
    filled.expect("the commit was durable before its rotation was attempted");

    let mut acknowledged: Vec<&[u8]> = vec![b"before"];
    match db.put(&cf, b"after", b"v", ZERO) {
        Ok(()) => acknowledged.push(b"after"),
        Err(OndaError::Poisoned(_)) => {}
        Err(other) => panic!("a write after the failed rotation: {other:?}"),
    }
    assert_crash_keeps(dir.path(), unified, &acknowledged);
    // The filler too: it was acknowledged.
    let crash = tempfile::tempdir().unwrap();
    copy_tree(dir.path(), crash.path());
    let copy = DB::open(opts(crash.path(), unified)).unwrap();
    let copied = copy.get_column_family("f").unwrap();
    assert_eq!(copy.get(&copied, b"filler").unwrap(), vec![7u8; 4096]);
    copy.close().unwrap();

    // Also what says the commit did ask for a rotation.
    assert!(
        db.poisoned().is_some(),
        "the failed rotation did not fail-stop the database"
    );
    assert_eq!(
        acknowledged.len(),
        1,
        "a fail-stopped database took a write"
    );
}

#[test]
fn a_size_triggered_rotation_that_cannot_open_its_wal_fail_stops_per_family() {
    size_triggered_rotation_fails(false);
}

#[test]
fn a_size_triggered_rotation_that_cannot_open_its_wal_fail_stops_unified() {
    size_triggered_rotation_fails(true);
}

/// A checkpoint whose cut cannot open a segment copies nothing, leaves no
/// `MANIFEST` behind, and every family can still rotate afterwards — none is
/// left holding the claim of a rotation the cut prepared and abandoned.
#[test]
fn a_checkpoint_whose_cut_cannot_open_a_wal_copies_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let copy = tempfile::tempdir().unwrap();
    let db = DB::open(opts(dir.path(), false)).unwrap();
    let a = db
        .create_column_family("a", ColumnFamilyConfig::default())
        .unwrap();
    let b = db
        .create_column_family("f", ColumnFamilyConfig::default())
        .unwrap();
    db.put(&a, b"before", b"v", ZERO).unwrap();
    db.put(&b, b"before", b"v", ZERO).unwrap();

    // The second family's segment: the first one's rotation is prepared by
    // then, and must be given back.
    fault::fail_nth(fault::Call::WalOpen, 2);
    let outcome = db.checkpoint(copy.path().join("copy"));
    fault::clear();
    assert!(outcome.is_err(), "the checkpoint succeeded without its cut");
    assert!(
        !copy.path().join("copy").join("MANIFEST").exists(),
        "a failed checkpoint left a MANIFEST"
    );
    assert!(db.poisoned().is_some());
    // Not hanging on an abandoned claim: both return (the database is
    // fail-stopped, so neither has anything to report but that).
    let _ = db.flush_memtable(&a);
    let _ = db.flush_memtable(&b);
    assert_crash_keeps(dir.path(), false, &[b"before"]);
}
