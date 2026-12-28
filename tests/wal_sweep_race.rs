//! Two WAL-generation sweeps must not reorder a prepare's generation and its
//! decision's on disk.
//!
//! A sweep used to mark the generations it handed out as gone before its
//! caller had unlinked them, outside the lock. A second sweep — the flush
//! worker's beside `commit_prepared`'s or `abort_prepared`'s — then found the
//! decision's generation retirable and unlinked it while the prepare's was
//! still on disk; a crash in between left a prepare frame with no decision,
//! which replay registers again as undecided: a transaction that had committed
//! and flushed, open to a second commit. Now a generation counts as gone only
//! once its unlink is durable and confirmed (`WalGenState::confirm_unlinked`).
//!
//! The interleaving is forced with `ondadb::db::sweep_pause` (debug builds),
//! and the crash is an image of the directory taken while the first sweep is
//! parked between handing out the prepare's generation and unlinking it.

#![cfg(debug_assertions)]

use std::path::Path;
use std::time::Duration;

use ondadb::{ColumnFamilyConfig, Options, DB};

fn opts(path: &str) -> Options {
    Options {
        unified_memtable: true,
        ..Options::new(path)
    }
}

/// Copy `src` to `dst`, skipping the lock: what a crash would leave.
fn crash_image(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for e in std::fs::read_dir(src).unwrap() {
        let e = e.unwrap();
        let name = e.file_name();
        if name == "LOCK" {
            continue;
        }
        let to = dst.join(&name);
        if e.file_type().unwrap().is_dir() {
            crash_image(&e.path(), &to);
        } else if let Err(err) = std::fs::copy(e.path(), &to) {
            // Unlinked under the walk.
            assert_eq!(err.kind(), std::io::ErrorKind::NotFound, "copying {name:?}: {err}");
        }
    }
}

#[test]
fn a_concurrent_sweep_never_unlinks_a_decision_before_its_prepare() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let path = path.to_str().unwrap().to_string();
    let db = DB::open(opts(&path)).unwrap();
    db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
        .unwrap();
    let a = db
        .create_column_family("a", ColumnFamilyConfig::default())
        .unwrap();

    // X prepared in generation 0, and a write beside it so the flush
    // rotates: generation 0 is flushed, withheld by X.
    let mut t = db.begin();
    t.put(&a, b"x", b"committed", Duration::ZERO).unwrap();
    t.prepare(&[1u8; 16]).unwrap();
    db.put(&a, b"k0", b"v", Duration::ZERO).unwrap();
    db.flush_memtable(&a).unwrap();
    // In generation 1: Y prepared (it will hold generation 1), and X
    // committed — its decision and records there too.
    let mut t = db.begin();
    t.put(&a, b"y", b"v", Duration::ZERO).unwrap();
    t.prepare(&[2u8; 16]).unwrap();
    db.commit_prepared(&[1u8; 16]).unwrap();
    db.put(&a, b"k1", b"v", Duration::ZERO).unwrap();

    // Sweep A: the flush of generation 1 makes generation 0 retirable (X's
    // decision is flushed) while Y holds generation 1. It hands generation 0
    // out alone and parks, on its flush worker, before unlinking it.
    let (entered, release) = ondadb::db::sweep_pause::arm(&format!("{path}/unified-wal-0.log"));
    let flusher = {
        let db = db.clone();
        let a = a.clone();
        std::thread::spawn(move || db.flush_memtable(&a).unwrap())
    };
    entered
        .recv_timeout(Duration::from_secs(30))
        .expect("the flush's sweep handed out generation 0");

    // Sweep B, on another flush worker: Y aborted (its decision in
    // generation 2) and generation 2 flushed, which frees generation 1 —
    // unless generation 0, X's prepare, still counts present.
    db.abort_prepared(&[2u8; 16]).unwrap();
    db.put(&a, b"k2", b"v", Duration::ZERO).unwrap();
    // In a thread: `flush_memtable` waits until no flush is pending, and the
    // parked one is.
    let second = {
        let db = db.clone();
        let a = a.clone();
        std::thread::spawn(move || db.flush_memtable(&a).unwrap())
    };
    let decision = Path::new(&path).join("unified-wal-1.log");
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while decision.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }

    // The crash: whatever is on disk now, sweep A still parked.
    let image = dir.path().join("image");
    crash_image(Path::new(&path), &image);
    let decision_on_disk = decision.exists();
    release.send(()).unwrap();
    flusher.join().unwrap();
    second.join().unwrap();

    let img = DB::open(opts(image.to_str().unwrap())).unwrap();
    let ia = img.get_column_family("a").unwrap();
    let undecided: Vec<[u8; 16]> = img.list_prepared().iter().map(|p| p.id).collect();
    assert!(
        !undecided.contains(&[1u8; 16]),
        "X, committed and flushed, came back undecided after a crash between the two \
         unlinks (decision's generation on disk at the crash: {decision_on_disk})"
    );
    assert_eq!(img.get(&ia, b"x").unwrap(), b"committed");
    img.close().unwrap();
    db.close().unwrap();
}
