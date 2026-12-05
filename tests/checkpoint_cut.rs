//! A checkpoint or backup is one cut across every column family.
//!
//! `DB::checkpoint`, `DB::backup` and `DB::checkpoint_to_object_store` copy no
//! WAL: what the copy holds is whatever reached tables. They used to get it
//! there by flushing the families one after another while commits went on, so
//! in the per-family layout the copy held each family at a different moment.
//! A commit to the family flushed first could be missing while a **later**
//! commit to a family flushed afterwards was present: a copy no moment of the
//! source ever looked like, for example an index entry without its row.
//!
//! The contract these tests pin: the commits in a copy are a **prefix** of the
//! source's commit order. Under the unified layout one rotation seals every
//! family at once and one catalog edit publishes the split, so a
//! multi-family transaction is in the copy whole or not at all.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ondadb::{ColumnFamily, ColumnFamilyConfig, OndaError, Options, DB};

const ZERO: Duration = Duration::ZERO;

fn opts(path: &Path, unified: bool) -> Options {
    let mut o = Options::new(path.to_str().unwrap());
    o.unified_memtable = unified;
    o
}

fn key(i: u32) -> Vec<u8> {
    format!("k{i:08}").into_bytes()
}

/// How many of the keys `0..` a family of the copy holds, checking that they
/// are a run from zero: a hole would be a commit lost from the middle.
fn run_length(db: &DB, cf: &Arc<ColumnFamily>, upper: u32) -> u32 {
    let mut n = 0;
    while n < upper {
        match db.get(cf, &key(n)) {
            Ok(_) => n += 1,
            Err(OndaError::NotFound) => break,
            Err(e) => panic!("reading key {n} of {:?}: {e:?}", cf.name()),
        }
    }
    for later in n..upper {
        assert!(
            matches!(db.get(cf, &key(later)), Err(OndaError::NotFound)),
            "{:?} holds key {later} but not key {n}: a hole in the copy",
            cf.name()
        );
    }
    n
}

/// One writer commits `a:i` then `b:i`, as two commits, for rising `i`, while
/// the main thread takes copies. Commit order is a0 b0 a1 b1 ..., so a prefix
/// of it holds either as many keys in `a` as in `b`, or exactly one more.
#[test]
fn copies_under_load_hold_a_prefix_of_commit_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(DB::open(opts(dir.path(), false)).unwrap());
    let cfg = ColumnFamilyConfig {
        write_buffer_size: 64 * 1024, // rotations of their own, mid-copy
        ..ColumnFamilyConfig::default()
    };
    let a = db.create_column_family("a", cfg.clone()).unwrap();
    let b = db.create_column_family("b", cfg).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (db, a, b, stop) = (db.clone(), a.clone(), b.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut i = 0u32;
            while !stop.load(Ordering::Relaxed) {
                db.put(&a, &key(i), b"value", ZERO).unwrap();
                db.put(&b, &key(i), b"value", ZERO).unwrap();
                i += 1;
            }
            i
        })
    };

    let copies: Vec<tempfile::TempDir> = (0..8).map(|_| tempfile::tempdir().unwrap()).collect();
    for (n, copy) in copies.iter().enumerate() {
        std::thread::sleep(Duration::from_millis(15));
        if n % 2 == 0 {
            db.checkpoint(copy.path()).unwrap();
        } else {
            db.backup(copy.path()).unwrap();
        }
    }
    stop.store(true, Ordering::Relaxed);
    let written = writer.join().unwrap();
    db.close().unwrap();

    let mut last = 0;
    for (n, copy) in copies.iter().enumerate() {
        let db = DB::open(opts(copy.path(), false)).unwrap();
        let a = db.get_column_family("a").unwrap();
        let b = db.get_column_family("b").unwrap();
        let (in_a, in_b) = (run_length(&db, &a, written), run_length(&db, &b, written));
        assert!(
            in_a == in_b || in_a == in_b + 1,
            "copy {n} is not a prefix of commit order: {in_a} keys in a, {in_b} in b \
             (the writer commits a:i before b:i)"
        );
        // The source only grows, so neither does what successive copies hold.
        assert!(in_a >= last, "copy {n} holds less than the one before it");
        last = in_a;
        db.close().unwrap();
    }
}

/// The unified layout: every transaction writes `a:i` and `b:i` together, so
/// a copy holding one without the other has torn a transaction.
#[test]
fn unified_copies_never_tear_a_transaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path(), true);
    o.unified_memtable_write_buffer_size = 64 * 1024;
    let db = Arc::new(DB::open(o).unwrap());
    let a = db
        .create_column_family("a", ColumnFamilyConfig::default())
        .unwrap();
    let b = db
        .create_column_family("b", ColumnFamilyConfig::default())
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (db, a, b, stop) = (db.clone(), a.clone(), b.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut i = 0u32;
            while !stop.load(Ordering::Relaxed) {
                let mut txn = db.begin();
                txn.put(&a, &key(i), b"value", ZERO).unwrap();
                txn.put(&b, &key(i), b"value", ZERO).unwrap();
                txn.commit().unwrap();
                i += 1;
            }
            i
        })
    };

    let copies: Vec<tempfile::TempDir> = (0..8).map(|_| tempfile::tempdir().unwrap()).collect();
    for (n, copy) in copies.iter().enumerate() {
        std::thread::sleep(Duration::from_millis(15));
        if n % 2 == 0 {
            db.checkpoint(copy.path()).unwrap();
        } else {
            db.backup(copy.path()).unwrap();
        }
    }
    stop.store(true, Ordering::Relaxed);
    let written = writer.join().unwrap();
    db.close().unwrap();

    let mut last = 0;
    for (n, copy) in copies.iter().enumerate() {
        let db = DB::open(opts(copy.path(), true)).unwrap();
        let a = db.get_column_family("a").unwrap();
        let b = db.get_column_family("b").unwrap();
        let (in_a, in_b) = (run_length(&db, &a, written), run_length(&db, &b, written));
        assert_eq!(
            in_a, in_b,
            "copy {n} tore a transaction: {in_a} keys in a, {in_b} in b"
        );
        assert!(in_a >= last, "copy {n} holds less than the one before it");
        last = in_a;
        db.close().unwrap();
    }
}

/// Debug-only park points force the interleavings instead of hoping for them.
#[cfg(debug_assertions)]
mod forced {
    use super::*;
    use ondadb::db::cf_park::{self, Point};
    use std::sync::mpsc::{Receiver, SyncSender, TryRecvError};
    use std::thread::JoinHandle;
    use std::time::Instant;

    const DEADLINE: Duration = Duration::from_secs(20);

    /// Two families in the per-family layout, each with a write to seal, and
    /// a checkpoint of them held at `point` of whichever family reaches it
    /// first — the order is the registry's iteration order, so `point` is
    /// armed on both and the test follows.
    struct Held {
        db: Arc<DB>,
        copy: tempfile::TempDir,
        _dir: tempfile::TempDir,
        checkpointer: JoinHandle<ondadb::Result<()>>,
        /// The family parked at `point` now, and the one still to reach it.
        first: Arc<ColumnFamily>,
        second: Arc<ColumnFamily>,
        release_first: SyncSender<()>,
        entered_second: Receiver<()>,
        release_second: SyncSender<()>,
    }

    fn hold_checkpoint_at(point: Point, flush_threads: usize) -> Held {
        let dir = tempfile::tempdir().unwrap();
        let copy = tempfile::tempdir().unwrap();
        let mut o = opts(dir.path(), false);
        o.num_flush_threads = flush_threads;
        let db = Arc::new(DB::open(o).unwrap());
        let a = db
            .create_column_family("a", ColumnFamilyConfig::default())
            .unwrap();
        let b = db
            .create_column_family("b", ColumnFamilyConfig::default())
            .unwrap();
        db.put(&a, b"base", b"1", ZERO).unwrap();
        db.put(&b, b"base", b"1", ZERO).unwrap();

        let (entered_a, release_a) = cf_park::arm(&a, point);
        let (entered_b, release_b) = cf_park::arm(&b, point);
        let checkpointer = {
            let (db, path) = (db.clone(), copy.path().to_path_buf());
            std::thread::spawn(move || db.checkpoint(path))
        };
        let parked = |entered: &Receiver<()>| match entered.try_recv() {
            Ok(()) => true,
            Err(TryRecvError::Empty) => false,
            Err(TryRecvError::Disconnected) => panic!("{point:?} went away unfired"),
        };
        let start = Instant::now();
        let a_first = loop {
            if parked(&entered_a) {
                break true;
            }
            if parked(&entered_b) {
                break false;
            }
            assert!(
                !checkpointer.is_finished() && start.elapsed() < DEADLINE,
                "the checkpoint never reached {point:?}"
            );
            std::thread::sleep(Duration::from_millis(1));
        };
        let (first, second, release_first, entered_second, release_second) = if a_first {
            (a, b, release_a, entered_b, release_b)
        } else {
            (b, a, release_b, entered_a, release_a)
        };
        Held {
            db,
            copy,
            _dir: dir,
            checkpointer,
            first,
            second,
            release_first,
            entered_second,
            release_second,
        }
    }

    impl Held {
        /// Let the first family go on and wait for the second to park.
        fn advance_to_second(&self) {
            self.release_first.send(()).unwrap();
            self.entered_second
                .recv_timeout(DEADLINE)
                .expect("the second family never reached the park point");
        }

        /// Let the checkpoint finish (and `writer`, when it was waiting for
        /// it), close the source and open the copy. The directory is returned
        /// with it: it lives as long as the handle.
        fn finish(
            self,
            writer: Option<JoinHandle<()>>,
        ) -> (DB, Arc<ColumnFamily>, Arc<ColumnFamily>, tempfile::TempDir) {
            self.release_second.send(()).unwrap();
            self.checkpointer.join().unwrap().unwrap();
            if let Some(writer) = writer {
                writer.join().unwrap();
            }
            // The source has both commits, whatever the copy holds.
            for (cf, key) in [(&self.first, &b"late"[..]), (&self.second, b"later")] {
                assert_eq!(self.db.get(cf, key).unwrap(), b"1");
            }
            cf_park::disarm(&self.first);
            cf_park::disarm(&self.second);
            self.db.close().unwrap();
            let copy = DB::open(opts(self.copy.path(), false)).unwrap();
            let first = copy.get_column_family(self.first.name()).unwrap();
            let second = copy.get_column_family(self.second.name()).unwrap();
            assert_eq!(copy.get(&first, b"base").unwrap(), b"1");
            assert_eq!(copy.get(&second, b"base").unwrap(), b"1");
            (copy, first, second, self.copy)
        }
    }

    fn has(db: &DB, cf: &Arc<ColumnFamily>, key: &[u8]) -> bool {
        match db.get(cf, key) {
            Ok(_) => true,
            Err(OndaError::NotFound) => false,
            Err(e) => panic!("reading {:?}: {e:?}", cf.name()),
        }
    }

    /// The interleaving that tore the old copy: the checkpoint is done with
    /// the first family and has not sealed the second when `first:late` and
    /// then `second:later` commit.
    ///
    /// The old code had flushed the first family by then, so the copy held
    /// `second:later` without the earlier `first:late`. Now that point is only
    /// the cut's preparation — each family's next WAL segment is opened ahead
    /// of the commit lock — nothing is sealed yet, and both commits are in
    /// the copy.
    #[test]
    fn commits_before_the_cut_are_both_in_the_copy() {
        let held = hold_checkpoint_at(Point::RotationBeforeWalOpen, 4);
        held.advance_to_second();
        held.db.put(&held.first, b"late", b"1", ZERO).unwrap();
        held.db.put(&held.second, b"later", b"1", ZERO).unwrap();
        let (copy, first, second, _dir) = held.finish(None);
        let (late, later) = (has(&copy, &first, b"late"), has(&copy, &second, b"later"));
        assert!(
            late || !later,
            "the copy holds the later commit ({}:later) without the earlier one ({}:late)",
            second.name(),
            first.name()
        );
        assert!(
            late && later,
            "commits made before the cut are not in the copy"
        );
        copy.close().unwrap();
    }

    /// The seals themselves are one critical section: with the first family
    /// sealed and the second not yet, no commit runs. If one could,
    /// `first:late` would land after its family's seal and `second:later`
    /// before its own, which is the torn copy again.
    #[test]
    fn no_commit_runs_between_two_seals() {
        let held = hold_checkpoint_at(Point::CutAfterSeal, 4);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let writer = {
            let (db, first, second) = (held.db.clone(), held.first.clone(), held.second.clone());
            std::thread::spawn(move || {
                db.put(&first, b"late", b"1", ZERO).unwrap();
                db.put(&second, b"later", b"1", ZERO).unwrap();
                let _ = done_tx.send(());
            })
        };
        // A commit that waits for the cut is still waiting when this runs out;
        // one that nothing excludes finished long before.
        let ran = done_rx.recv_timeout(Duration::from_millis(300)).is_ok();
        held.advance_to_second();
        let (copy, first, second, _dir) = held.finish(Some(writer));
        assert!(
            !ran,
            "two commits ran between the first family's seal and the second's"
        );
        assert!(
            !has(&copy, &first, b"late") && !has(&copy, &second, b"later"),
            "commits made after the cut are in the copy"
        );
        copy.close().unwrap();
    }
}

/// The other half of the cut. The flushes are not waited for under the commit
/// lock, so the source moves on while they run: here a commit made after the
/// cut is flushed and **published** before the cut's own memtables are, and it
/// must still stay out of the copy. Reading the copy's tables back out of the
/// live catalog once the flushes were done, as the old code did, picks it up.
#[cfg(debug_assertions)]
#[test]
fn a_table_published_after_the_cut_is_not_in_the_copy() {
    use ondadb::db::cf_park::{self, Point};

    const DEADLINE: Duration = Duration::from_secs(20);

    let dir = tempfile::tempdir().unwrap();
    let copy = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path(), false);
    // The parked flush holds one worker; the other family needs another.
    o.num_flush_threads = 2;
    let db = Arc::new(DB::open(o).unwrap());
    let held = db
        .create_column_family("held", ColumnFamilyConfig::default())
        .unwrap();
    let free = db
        .create_column_family("free", ColumnFamilyConfig::default())
        .unwrap();
    db.put(&held, b"base", b"1", ZERO).unwrap();
    db.put(&free, b"base", b"1", ZERO).unwrap();

    // The cut seals both families and then waits for `held`'s flush.
    let (entered, release) = cf_park::arm(&held, Point::FlushBeforeWrite);
    let checkpointer = {
        let (db, path) = (db.clone(), copy.path().to_path_buf());
        std::thread::spawn(move || db.checkpoint(path))
    };
    entered
        .recv_timeout(DEADLINE)
        .expect("the cut's flush never reached its park point");

    // After the cut: a commit, flushed into a table the live catalog names.
    db.put(&free, b"after", b"1", ZERO).unwrap();
    db.flush_memtable(&free).unwrap();
    assert!(
        !checkpointer.is_finished(),
        "the checkpoint did not wait for the memtable it sealed"
    );

    release.send(()).unwrap();
    checkpointer.join().unwrap().unwrap();
    cf_park::disarm(&held);
    assert_eq!(db.get(&free, b"after").unwrap(), b"1");
    db.close().unwrap();

    let db = DB::open(opts(copy.path(), false)).unwrap();
    let held = db.get_column_family("held").unwrap();
    let free = db.get_column_family("free").unwrap();
    assert_eq!(db.get(&held, b"base").unwrap(), b"1");
    assert_eq!(db.get(&free, b"base").unwrap(), b"1");
    assert!(
        matches!(db.get(&free, b"after"), Err(OndaError::NotFound)),
        "a commit made after the cut is in the copy"
    );
    db.close().unwrap();
}

/// The capability word a copy declares covers every table in it.
///
/// A capability is durable before the first byte that uses it exists. The
/// cut takes the catalog with the word as it stands, and its memtables are
/// flushed afterwards by writers that read the live word: enabled in between,
/// a capability was used by a table of the copy whose `MANIFEST` did not
/// declare it. Enabling one now waits for the cut's flushes.
#[cfg(debug_assertions)]
#[test]
fn a_capability_is_not_enabled_between_the_cut_and_its_flushes() {
    use ondadb::db::cf_park::{self, Point};
    use ondadb::format::{CAP_PREFIX_DELTA, CAPS_PREFIX_DELTA_WRITE};

    const DEADLINE: Duration = Duration::from_secs(20);

    /// The capability word of each table file under `dir`, from its footer:
    /// the last 96 bytes of the klog, the word at offset 56.
    fn footer_words(dir: &Path, out: &mut Vec<(std::path::PathBuf, u64)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                footer_words(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "klog") {
                let bytes = std::fs::read(&path).unwrap();
                let footer = &bytes[bytes.len() - 96..];
                assert_eq!(&footer[88..96], b"YOLOST01");
                let word = u64::from_le_bytes(footer[56..64].try_into().unwrap());
                out.push((path, word));
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let copy = tempfile::tempdir().unwrap();
    let db = Arc::new(DB::open(opts(dir.path(), false)).unwrap());
    // Delta blocks are the family's option AND the database's capability:
    // with the option set, the capability alone decides what a flush writes.
    let cf = db
        .create_column_family(
            "delta",
            ColumnFamilyConfig {
                enable_prefix_delta_keys: true,
                ..ColumnFamilyConfig::default()
            },
        )
        .unwrap();
    for i in 0..64 {
        db.put(&cf, &key(i), b"value", ZERO).unwrap();
    }
    assert_eq!(db.format_capabilities() & CAP_PREFIX_DELTA, 0);

    // The cut is taken, and its one flush is held before it writes its table.
    let (entered, release) = cf_park::arm(&cf, Point::FlushBeforeWrite);
    let checkpointer = {
        let (db, path) = (db.clone(), copy.path().to_path_buf());
        std::thread::spawn(move || db.checkpoint(path))
    };
    entered
        .recv_timeout(DEADLINE)
        .expect("the cut's flush never reached its park point");

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let enabler = {
        let db = db.clone();
        std::thread::spawn(move || {
            db.enable_format_capabilities(CAPS_PREFIX_DELTA_WRITE).unwrap();
            let _ = done_tx.send(());
        })
    };
    // Either it finishes at once (nothing holds it back) or it is waiting
    // for the checkpoint, and this wait runs out.
    let enabled_inside = done_rx.recv_timeout(Duration::from_millis(300)).is_ok();
    release.send(()).unwrap();
    checkpointer.join().unwrap().unwrap();
    enabler.join().unwrap();
    cf_park::disarm(&cf);
    // The source has it, after the checkpoint.
    assert_eq!(
        db.format_capabilities() & CAPS_PREFIX_DELTA_WRITE,
        CAPS_PREFIX_DELTA_WRITE
    );
    db.close().unwrap();

    let opened = DB::open(opts(copy.path(), false)).unwrap();
    let declared = opened.format_capabilities();
    let delta = opened.get_column_family("delta").unwrap();
    assert_eq!(run_length(&opened, &delta, 64), 64);
    opened.close().unwrap();
    let mut tables = Vec::new();
    footer_words(copy.path(), &mut tables);
    assert!(!tables.is_empty(), "the copy holds no table");
    for (path, word) in &tables {
        assert_eq!(
            word & !declared,
            0,
            "{path:?} uses capabilities {word:#x}, the copy's MANIFEST declares {declared:#x}"
        );
    }
    assert!(
        !enabled_inside,
        "a capability was enabled between the cut and its flushes"
    );
    assert_eq!(declared & CAP_PREFIX_DELTA, 0, "the copy is the source at the cut");
}
