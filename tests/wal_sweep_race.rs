//! The WAL-generation sweep must never let a decision's generation reach the
//! disk as unlinked before its prepare's (issue #95).
//!
//! A crash — or a power cut, which keeps any subset of the unlinks since the
//! last directory fsync — that leaves the prepare frame without its decision
//! makes replay register the transaction again as undecided: one that had
//! committed and flushed, open to a second commit.
//!
//! - `a_decisions_unlink_follows_a_fsync_covering_its_prepares` is the power
//!   cut. A sweep used to unlink a pair's two generations one after the other
//!   with no fsync, so the decision's removal could be durable while the
//!   prepare's was not. It records the order of unlinks and directory fsyncs
//!   (`ondadb::db::sweep_trace`) and requires every decision's unlink to come
//!   after a fsync covering its prepare's.
//! - `a_concurrent_sweep_never_unlinks_a_decision_before_its_prepare` is the
//!   crash. A sweep used to mark the generations it handed out as gone before
//!   it had unlinked them, so a second sweep could unlink the decision's while
//!   the prepare's was still there. That interleaving is not reachable today
//!   — flush sweeps never overlap (`await_flush_turn`), and a decision's own
//!   sweep frees nothing new — so this guards the two-phase sweep
//!   (`WalGenState::confirm_unlinked`) against a change that makes it
//!   reachable. It parks a sweep with `ondadb::db::sweep_pause` between
//!   handing out the prepare's generation and unlinking it, and takes an
//!   image of the directory there.

#![cfg(debug_assertions)]

use std::path::Path;
use std::time::Duration;

use ondadb::db::sweep_trace::{self, Event};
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

/// Whether `events` unlink `decision` only after a fsync that follows the
/// unlink of `prepare`.
fn ordered(events: &[Event], prepare: u64, decision: u64) -> bool {
    let at = |e: Event| events.iter().position(|x| *x == e);
    let (Some(p), Some(d)) = (at(Event::Unlink(prepare)), at(Event::Unlink(decision))) else {
        return false;
    };
    events[p..d].contains(&Event::SyncDir)
}

#[test]
fn a_decisions_unlink_follows_a_fsync_covering_its_prepares() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let path = path.to_str().unwrap().to_string();
    let db = DB::open(opts(&path)).unwrap();
    db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
        .unwrap();
    let a = db
        .create_column_family("a", ColumnFamilyConfig::default())
        .unwrap();
    sweep_trace::arm(&path);

    // X prepared in generation 0, which its flush withholds.
    let mut t = db.begin();
    t.put(&a, b"x", b"committed", Duration::ZERO).unwrap();
    t.prepare(&[1u8; 16]).unwrap();
    db.put(&a, b"k0", b"v", Duration::ZERO).unwrap();
    db.flush_memtable(&a).unwrap();
    // X committed in generation 1. Its flush frees generation 0 and, once 0
    // is gone, generation 1: one sweep retires both.
    db.commit_prepared(&[1u8; 16]).unwrap();
    db.put(&a, b"k1", b"v", Duration::ZERO).unwrap();
    db.flush_memtable(&a).unwrap();
    // Y the same way, aborted: generation 2 its prepare, 3 its decision.
    let mut t = db.begin();
    t.put(&a, b"y", b"v", Duration::ZERO).unwrap();
    t.prepare(&[2u8; 16]).unwrap();
    db.put(&a, b"k2", b"v", Duration::ZERO).unwrap();
    db.flush_memtable(&a).unwrap();
    db.abort_prepared(&[2u8; 16]).unwrap();
    db.put(&a, b"k3", b"v", Duration::ZERO).unwrap();
    db.flush_memtable(&a).unwrap();

    let events = sweep_trace::take(&path);
    for (prepare, decision) in [(0, 1), (2, 3)] {
        assert!(
            ordered(&events, prepare, decision),
            "generation {decision} (a decision) was unlinked without a directory fsync \
             after generation {prepare} (its prepare): {events:?}"
        );
    }
    assert!(!Path::new(&path).join("unified-wal-1.log").exists());
    db.close().unwrap();
}

/// A database with `X` prepared in generation 0 and flushed past it, so
/// generation 0 is withheld by `X` alone.
fn with_a_withheld_prepare(o: Options) -> (DB, std::sync::Arc<ondadb::ColumnFamily>) {
    let db = DB::open(o).unwrap();
    db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
        .unwrap();
    let a = db
        .create_column_family("a", ColumnFamilyConfig::default())
        .unwrap();
    let mut t = db.begin();
    t.put(&a, b"x", b"committed", Duration::ZERO).unwrap();
    t.prepare(&[1u8; 16]).unwrap();
    db.put(&a, b"k0", b"v", Duration::ZERO).unwrap();
    db.flush_memtable(&a).unwrap();
    (db, a)
}

/// `X` must come back committed from `image`, not undecided.
fn committed_in(image: &Path) {
    let img = DB::open(opts(image.to_str().unwrap())).unwrap();
    let ia = img.get_column_family("a").unwrap();
    let undecided: Vec<[u8; 16]> = img.list_prepared().iter().map(|p| p.id).collect();
    assert!(
        !undecided.contains(&[1u8; 16]),
        "X, committed and flushed, came back undecided"
    );
    assert_eq!(img.get(&ia, b"x").unwrap(), b"committed");
    img.close().unwrap();
}

/// `commit_prepared` waited out the immutable-count stall holding the
/// registry lock, and the flush that would end the stall needed that lock
/// for its sweep before it could leave the queue: both waited for good, and
/// every commit behind `commit_mu`. The slot is now taken before the lock.
#[test]
fn a_commit_prepared_and_a_flush_do_not_deadlock_on_the_stall() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let path = path.to_str().unwrap().to_string();
    let (db, a) = with_a_withheld_prepare(Options {
        unified_memtable_stall_threshold: 1,
        ..opts(&path)
    });
    db.put(&a, b"k1", b"v", Duration::ZERO).unwrap();
    // One flush in flight: its memtable is queued, so writers stall.
    let (entered, release) =
        ondadb::db::cf_park::arm(&a, ondadb::db::cf_park::Point::FlushBeforeWrite);
    let flusher = {
        let (db, a) = (db.clone(), a.clone());
        std::thread::spawn(move || db.flush_memtable(&a).unwrap())
    };
    entered
        .recv_timeout(Duration::from_secs(30))
        .expect("the flush parked before writing");
    let (done_tx, done) = std::sync::mpsc::channel();
    {
        let db = db.clone();
        std::thread::spawn(move || {
            let _ = done_tx.send(db.commit_prepared(&[1u8; 16]));
        });
    }
    // Let the commit reach the stall, then the flush its sweep.
    std::thread::sleep(Duration::from_millis(300));
    release.send(()).unwrap();
    done.recv_timeout(Duration::from_secs(30))
        .expect("commit_prepared and the flush deadlocked")
        .unwrap();
    flusher.join().unwrap();
    ondadb::db::cf_park::disarm(&a);
    assert_eq!(db.get(&a, b"x").unwrap(), b"committed");
    db.close().unwrap();
}

/// A failed unlink confirmed nothing before: the error was discarded, the
/// prepare's generation counted gone, and its decision's went next — the
/// prepare frame on disk without its decision.
#[test]
fn a_failed_unlink_confirms_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let path = path.to_str().unwrap().to_string();
    let (db, a) = with_a_withheld_prepare(opts(&path));
    db.commit_prepared(&[1u8; 16]).unwrap();
    db.put(&a, b"k1", b"v", Duration::ZERO).unwrap();
    ondadb::db::sweep_unlink_fault::arm(
        &format!("{path}/unified-wal-0.log"),
        std::io::ErrorKind::PermissionDenied,
    );
    // Frees generation 0, whose unlink fails; generation 1, X's decision,
    // must stay.
    db.flush_memtable(&a).unwrap();
    assert!(
        Path::new(&path).join("unified-wal-1.log").exists(),
        "the decision's generation was unlinked although its prepare's unlink failed"
    );
    // And the id stays spent.
    let mut t = db.begin();
    t.put(&a, b"y", b"v", Duration::ZERO).unwrap();
    assert!(t.prepare(&[1u8; 16]).is_err(), "X's id was freed with its frames on disk");
    let image = dir.path().join("image");
    crash_image(Path::new(&path), &image);
    db.close().unwrap();
    committed_in(&image);
}

/// The decision's writer slot was released before the pair's tombstone was
/// recorded: in between, a flush could seal and flush the decision's
/// generation and, nothing ordering it after the prepare's yet, unlink it.
/// The tombstone is now recorded under the slot, so the generation cannot be
/// sealed until it exists.
#[test]
fn a_decisions_generation_waits_for_its_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let path = path.to_str().unwrap().to_string();
    let (db, a) = with_a_withheld_prepare(opts(&path));
    db.put(&a, b"k1", b"v", Duration::ZERO).unwrap();
    let (entered, release) = ondadb::db::decision_pause::arm([1u8; 16]);
    let committer = {
        let db = db.clone();
        std::thread::spawn(move || db.commit_prepared(&[1u8; 16]).unwrap())
    };
    entered
        .recv_timeout(Duration::from_secs(30))
        .expect("the commit parked after its decision");
    // A flush of the decision's generation, racing the tombstone.
    let flusher = {
        let (db, a) = (db.clone(), a.clone());
        std::thread::spawn(move || db.flush_memtable(&a).unwrap())
    };
    let decision = Path::new(&path).join("unified-wal-1.log");
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while decision.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let image = dir.path().join("image");
    crash_image(Path::new(&path), &image);
    release.send(()).unwrap();
    committer.join().unwrap();
    flusher.join().unwrap();
    db.close().unwrap();
    committed_in(&image);
}
