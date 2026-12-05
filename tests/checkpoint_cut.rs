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
//! source's commit order, and it holds every commit that returned before the
//! copy was asked for. Under the unified layout one rotation seals every
//! family at once and one catalog edit publishes the split, so a multi-family
//! transaction is in the copy whole or not at all.
//!
//! Every scenario runs in both catalog modes — the whole-manifest rewrite and
//! the `MANIFEST-EDITS` log (`CAP_MANIFEST_EDITS`) — because a flush publishes
//! differently in each and the cut reads the catalog back through both.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use ondadb::checkpoint::{restore_from_object_store, ObjectCheckpointOptions};
use ondadb::{ColumnFamily, ColumnFamilyConfig, OndaError, Options, DB};

const ZERO: Duration = Duration::ZERO;
const DEADLINE: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    PerFamily,
    Unified,
}

/// How a catalog change is made durable: by rewriting the whole manifest, or
/// by appending to the edit log (publish follows the append, a flush that
/// adds no table appends nothing, and the cut compacts the log into a
/// snapshot before it reads the catalog back).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Catalog {
    Rewrite,
    EditLog,
}

#[derive(Clone, Copy, Debug)]
struct Mode {
    layout: Layout,
    catalog: Catalog,
}

fn modes(layout: Layout) -> [Mode; 2] {
    [Catalog::Rewrite, Catalog::EditLog].map(|catalog| Mode { layout, catalog })
}

/// Every mode, each with one way of taking the copy, all three in turn: for
/// scenarios that are not about how the files are copied.
fn modes_and_kinds() -> Vec<(Mode, Kind)> {
    all_modes()
        .into_iter()
        .zip(KINDS.into_iter().cycle())
        .collect()
}

fn all_modes() -> Vec<Mode> {
    [Layout::PerFamily, Layout::Unified]
        .into_iter()
        .flat_map(modes)
        .collect()
}

impl Mode {
    fn options(self, path: &Path) -> Options {
        let mut o = Options::new(path.to_str().unwrap());
        o.unified_memtable = self.layout == Layout::Unified;
        o
    }

    fn open_with(self, o: Options) -> DB {
        let db = DB::open(o).unwrap();
        if self.catalog == Catalog::EditLog {
            db.enable_format_capabilities(ondadb::format::CAP_MANIFEST_EDITS)
                .unwrap();
        }
        db
    }

    fn open(self, path: &Path) -> DB {
        self.open_with(self.options(path))
    }

    /// Open a copy. It declares what its source did, so nothing is enabled.
    fn open_copy(self, path: &Path) -> DB {
        let db = DB::open(self.options(path)).unwrap();
        assert_eq!(
            db.format_capabilities() & ondadb::format::CAP_MANIFEST_EDITS != 0,
            self.catalog == Catalog::EditLog,
            "{self:?}: the copy does not declare its source's catalog mode"
        );
        db
    }
}

/// The three ways a copy is taken. All of them plan it the same way.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Checkpoint,
    Backup,
    /// `checkpoint_to_object_store` into a local directory standing in for a
    /// bucket, then `restore_from_object_store`.
    ObjectStore,
}

const KINDS: [Kind; 3] = [Kind::Checkpoint, Kind::Backup, Kind::ObjectStore];

impl Kind {
    /// Take a copy of `db` under `dest`; the directory to open it from.
    fn take(self, db: &DB, dest: &Path) -> ondadb::Result<PathBuf> {
        let copy = dest.join("copy");
        match self {
            Kind::Checkpoint => db.checkpoint(&copy)?,
            Kind::Backup => db.backup(&copy)?,
            Kind::ObjectStore => {
                let store =
                    ondadb::LocalStorage::new(Arc::new(ondadb::cache::FileCache::new(16)), false);
                let prefix = dest.join("bucket").to_str().unwrap().to_string();
                db.checkpoint_to_object_store(
                    store.as_ref(),
                    &prefix,
                    &ObjectCheckpointOptions::default(),
                )?;
                restore_from_object_store(store.as_ref(), &prefix, &copy)?;
            }
        }
        Ok(copy)
    }
}

/// A copy that failed left nothing that claims to be one.
fn assert_no_manifest(dest: &Path) {
    for dir in ["copy", "bucket"] {
        assert!(
            !dest.join(dir).join("MANIFEST").exists(),
            "a failed copy left a MANIFEST in {dir}"
        );
    }
}

fn key(i: u32) -> Vec<u8> {
    format!("k{i:08}").into_bytes()
}

fn has(db: &DB, cf: &Arc<ColumnFamily>, key: &[u8]) -> bool {
    match db.get(cf, key) {
        Ok(_) => true,
        Err(OndaError::NotFound) => false,
        Err(e) => panic!("reading {:?}: {e:?}", cf.name()),
    }
}

/// How many of the keys `0..` a family of the copy holds, checking that they
/// are a run from zero: a hole would be a commit lost from the middle.
fn run_length(db: &DB, cf: &Arc<ColumnFamily>, upper: u32) -> u32 {
    let mut n = 0;
    while n < upper && has(db, cf, &key(n)) {
        n += 1;
    }
    for later in n..upper.min(n + 64) {
        assert!(
            !has(db, cf, &key(later)),
            "{:?} holds key {later} but not key {n}: a hole in the copy",
            cf.name()
        );
    }
    n
}

/// Join a thread that must finish: a hang is a failure, not a stuck test run.
fn join_within<T>(handle: JoinHandle<T>, what: &str) -> T {
    let start = Instant::now();
    while !handle.is_finished() {
        assert!(start.elapsed() < DEADLINE, "{what} did not finish");
        std::thread::sleep(Duration::from_millis(1));
    }
    handle.join().unwrap()
}

/// One writer commits rising `i` to families `a` and `b` while the main
/// thread takes copies: as two commits (`a:i`, then `b:i`) in the per-family
/// layout, where a transaction cannot span families, and as one transaction
/// under the unified layout.
///
/// Commit order is a0 b0 a1 b1 ..., so a prefix of it holds as many keys in
/// `a` as in `b`, or exactly one more; under the unified layout, the same
/// number. And a copy holds at least every `i` the writer had finished when
/// the copy was asked for — an empty copy is a prefix too, and not a backup.
/// The write buffers are small, so memtables rotate on their own all along
/// and a cut finds sealed ones already queued.
fn copies_under_load(mode: Mode) {
    const VALUE: [u8; 256] = [7; 256];
    let dir = tempfile::tempdir().unwrap();
    let mut o = mode.options(dir.path());
    o.unified_memtable_write_buffer_size = 64 * 1024;
    let db = Arc::new(mode.open_with(o));
    let cfg = ColumnFamilyConfig {
        write_buffer_size: 64 * 1024,
        ..ColumnFamilyConfig::default()
    };
    let a = db.create_column_family("a", cfg.clone()).unwrap();
    let b = db.create_column_family("b", cfg).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let finished = Arc::new(AtomicU32::new(0));
    let writer = {
        let (db, a, b) = (db.clone(), a.clone(), b.clone());
        let (stop, finished) = (stop.clone(), finished.clone());
        std::thread::spawn(move || {
            let mut i = 0u32;
            while !stop.load(Ordering::Relaxed) {
                match mode.layout {
                    Layout::PerFamily => {
                        db.put(&a, &key(i), &VALUE, ZERO).unwrap();
                        db.put(&b, &key(i), &VALUE, ZERO).unwrap();
                    }
                    Layout::Unified => {
                        let mut txn = db.begin();
                        txn.put(&a, &key(i), &VALUE, ZERO).unwrap();
                        txn.put(&b, &key(i), &VALUE, ZERO).unwrap();
                        txn.commit().unwrap();
                    }
                }
                i += 1;
                finished.store(i, Ordering::SeqCst);
            }
            i
        })
    };
    // Past the first rotations before the first copy.
    let start = Instant::now();
    while finished.load(Ordering::SeqCst) < 600 {
        assert!(start.elapsed() < DEADLINE, "the writer made no progress");
        std::thread::sleep(Duration::from_millis(1));
    }

    let copies: Vec<tempfile::TempDir> = (0..6).map(|_| tempfile::tempdir().unwrap()).collect();
    let mut taken = Vec::new();
    for (n, dest) in copies.iter().enumerate() {
        std::thread::sleep(Duration::from_millis(15));
        let floor = finished.load(Ordering::SeqCst);
        let kind = KINDS[n % 2];
        taken.push((floor, kind.take(&db, dest.path()).unwrap()));
    }
    stop.store(true, Ordering::Relaxed);
    let written = writer.join().unwrap();
    db.close().unwrap();

    let mut last = 0;
    for (n, (floor, path)) in taken.iter().enumerate() {
        let copy = mode.open_copy(path);
        let a = copy.get_column_family("a").unwrap();
        let b = copy.get_column_family("b").unwrap();
        let (in_a, in_b) = (
            run_length(&copy, &a, written),
            run_length(&copy, &b, written),
        );
        match mode.layout {
            Layout::PerFamily => assert!(
                in_a == in_b || in_a == in_b + 1,
                "{mode:?} copy {n} is not a prefix of commit order: {in_a} keys in a, \
                 {in_b} in b (the writer commits a:i before b:i)"
            ),
            Layout::Unified => assert_eq!(
                in_a, in_b,
                "{mode:?} copy {n} tore a transaction: {in_a} keys in a, {in_b} in b"
            ),
        }
        assert!(
            in_b >= *floor,
            "{mode:?} copy {n} holds {in_b} of the {floor} commits finished before it was taken"
        );
        // The source only grows, so neither does what successive copies hold.
        assert!(
            in_a >= last,
            "{mode:?} copy {n} holds less than the one before it"
        );
        last = in_a;
        copy.close().unwrap();
    }
}

#[test]
fn copies_under_load_hold_a_prefix_of_commit_order() {
    for mode in modes(Layout::PerFamily) {
        copies_under_load(mode);
    }
}

#[test]
fn unified_copies_never_tear_a_transaction() {
    for mode in modes(Layout::Unified) {
        copies_under_load(mode);
    }
}

/// A copy is a database: it takes commits above everything it holds and
/// flushes them into tables beside the ones it came with. Its catalog names
/// tables the cut's flushes wrote after the catalog itself was taken, so the
/// sequence and the file-id allocator it starts from must cover those too —
/// a commit sequenced below a copied one would lose to it at the next
/// compaction, and a flush reusing a copied table's id would replace it.
#[test]
fn a_copy_takes_new_commits_and_flushes() {
    for (mode, kind) in modes_and_kinds() {
        let dir = tempfile::tempdir().unwrap();
        let dest = tempfile::tempdir().unwrap();
        let db = mode.open(dir.path());
        let cf = db
            .create_column_family("f", ColumnFamilyConfig::default())
            .unwrap();
        for i in 0..40 {
            db.put(&cf, &key(i), b"old", ZERO).unwrap();
        }
        db.flush_memtable(&cf).unwrap();
        // In a memtable at the cut: the copy's newest table is its flush.
        for i in 40..80 {
            db.put(&cf, &key(i), b"old", ZERO).unwrap();
        }
        let path = kind.take(&db, dest.path()).unwrap();
        db.close().unwrap();

        let check = |copy: &DB, cf: &Arc<ColumnFamily>| {
            for i in 0..120 {
                let want: &[u8] = if i % 2 == 0 || i >= 80 {
                    b"new"
                } else {
                    b"old"
                };
                assert_eq!(
                    copy.get(cf, &key(i)).unwrap(),
                    want,
                    "{mode:?} {kind:?} key {i}"
                );
            }
        };
        let copy = mode.open_copy(&path);
        let cf = copy.get_column_family("f").unwrap();
        for i in (0..80).step_by(2).chain(80..120) {
            copy.put(&cf, &key(i), b"new", ZERO).unwrap();
        }
        check(&copy, &cf);
        copy.flush_memtable(&cf).unwrap();
        check(&copy, &cf);
        // Merged by sequence: an overwrite sequenced below what it
        // overwrites would lose here.
        copy.compact(&cf).unwrap();
        check(&copy, &cf);
        copy.close().unwrap();
        let copy = mode.open_copy(&path);
        let cf = copy.get_column_family("f").unwrap();
        check(&copy, &cf);
        copy.close().unwrap();
    }
}

/// Debug-only park points force the interleavings instead of hoping for them.
#[cfg(debug_assertions)]
mod forced {
    use super::*;
    use ondadb::db::cf_park::{self, Point};
    use std::sync::mpsc::{Receiver, SyncSender, TryRecvError};

    /// Families `a` and `b`, each with a commit (`base`) to seal, and a copy
    /// of them held at `point` of whichever family reaches it first — the
    /// order is the registry's iteration order, so `point` is armed on both
    /// and the test follows.
    struct Held {
        mode: Mode,
        db: Arc<DB>,
        dir: tempfile::TempDir,
        dest: tempfile::TempDir,
        copier: JoinHandle<ondadb::Result<PathBuf>>,
        /// The family parked at `point` now, and the one still to reach it.
        first: Arc<ColumnFamily>,
        second: Arc<ColumnFamily>,
        release_first: SyncSender<()>,
        entered_second: Receiver<()>,
        release_second: SyncSender<()>,
    }

    /// The source after its copy was taken, and the copy, opened.
    struct Copied {
        db: Arc<DB>,
        first: Arc<ColumnFamily>,
        second: Arc<ColumnFamily>,
        copy: DB,
        copy_first: Arc<ColumnFamily>,
        copy_second: Arc<ColumnFamily>,
        dir: tempfile::TempDir,
        _dest: tempfile::TempDir,
    }

    fn hold_at(point: Point, mode: Mode, kind: Kind) -> Held {
        let dir = tempfile::tempdir().unwrap();
        let dest = tempfile::tempdir().unwrap();
        let db = Arc::new(mode.open(dir.path()));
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
        let copier = {
            let (db, dest) = (db.clone(), dest.path().to_path_buf());
            std::thread::spawn(move || kind.take(&db, &dest))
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
                !copier.is_finished() && start.elapsed() < DEADLINE,
                "{mode:?} {kind:?}: the copy never reached {point:?}"
            );
            std::thread::sleep(Duration::from_millis(1));
        };
        let (first, second, release_first, entered_second, release_second) = if a_first {
            (a, b, release_a, entered_b, release_b)
        } else {
            (b, a, release_b, entered_a, release_a)
        };
        Held {
            mode,
            db,
            dir,
            dest,
            copier,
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

        /// Let the copy run on from wherever it is held. Both releases are
        /// buffered, so a point not reached yet is passed straight through.
        fn release(&self) {
            let _ = self.release_first.try_send(());
            let _ = self.release_second.try_send(());
        }

        /// Let the copy finish, whatever it returns; the source stays open.
        fn outcome(self) -> (ondadb::Result<PathBuf>, Source) {
            self.release();
            let outcome = join_within(self.copier, "the copy");
            cf_park::disarm(&self.first);
            cf_park::disarm(&self.second);
            (
                outcome,
                Source {
                    mode: self.mode,
                    db: self.db,
                    first: self.first,
                    second: self.second,
                    dir: self.dir,
                    dest: self.dest,
                },
            )
        }

        /// Let the copy finish, and open it. Both families' `base` commit is
        /// in it: it was made before the copy was asked for.
        fn finish(self) -> Copied {
            let (outcome, source) = self.outcome();
            let path = outcome.unwrap();
            let copy = source.mode.open_copy(&path);
            let copy_first = copy.get_column_family(source.first.name()).unwrap();
            let copy_second = copy.get_column_family(source.second.name()).unwrap();
            assert_eq!(copy.get(&copy_first, b"base").unwrap(), b"1");
            assert_eq!(copy.get(&copy_second, b"base").unwrap(), b"1");
            Copied {
                db: source.db,
                first: source.first,
                second: source.second,
                copy,
                copy_first,
                copy_second,
                dir: source.dir,
                _dest: source.dest,
            }
        }
    }

    struct Source {
        mode: Mode,
        db: Arc<DB>,
        first: Arc<ColumnFamily>,
        second: Arc<ColumnFamily>,
        dir: tempfile::TempDir,
        dest: tempfile::TempDir,
    }

    impl Copied {
        fn close(self) {
            self.copy.close().unwrap();
            self.db.close().unwrap();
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
        for (mode, kind) in modes(Layout::PerFamily).into_iter().zip(KINDS) {
            let held = hold_at(Point::RotationBeforeWalOpen, mode, kind);
            held.advance_to_second();
            held.db.put(&held.first, b"late", b"1", ZERO).unwrap();
            held.db.put(&held.second, b"later", b"1", ZERO).unwrap();
            let c = held.finish();
            let late = has(&c.copy, &c.copy_first, b"late");
            let later = has(&c.copy, &c.copy_second, b"later");
            assert!(
                late || !later,
                "{mode:?}: the copy holds the later commit ({}:later) without the earlier \
                 one ({}:late)",
                c.second.name(),
                c.first.name()
            );
            assert!(
                late && later,
                "{mode:?}: commits made before the cut are not in the copy"
            );
            c.close();
        }
    }

    /// The seals are one critical section: with one family sealed and the
    /// next not yet (per-family), or with the families passed and the shared
    /// memtable still to seal (unified), no commit runs. If one could,
    /// `first:late` would land after its family's seal and `second:later`
    /// before its own, which is the torn copy again.
    #[test]
    fn no_commit_runs_inside_the_cut() {
        for mode in all_modes() {
            let held = hold_at(Point::CutAfterSeal, mode, Kind::Checkpoint);
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let writer = {
                let (db, first, second) =
                    (held.db.clone(), held.first.clone(), held.second.clone());
                std::thread::spawn(move || {
                    db.put(&first, b"late", b"1", ZERO).unwrap();
                    db.put(&second, b"later", b"1", ZERO).unwrap();
                    let _ = done_tx.send(());
                })
            };
            // A commit that waits for the cut is still waiting when this runs
            // out; one that nothing excludes finished long before.
            let ran = done_rx.recv_timeout(Duration::from_millis(300)).is_ok();
            held.advance_to_second();
            let c = held.finish();
            join_within(writer, "the writer held back by the cut");
            // The source has both, whatever the copy holds.
            assert_eq!(c.db.get(&c.first, b"late").unwrap(), b"1");
            assert_eq!(c.db.get(&c.second, b"later").unwrap(), b"1");
            assert!(!ran, "{mode:?}: two commits ran inside the cut");
            assert!(
                !has(&c.copy, &c.copy_first, b"late") && !has(&c.copy, &c.copy_second, b"later"),
                "{mode:?}: commits made after the cut are in the copy"
            );
            c.close();
        }
    }

    /// The other half of the cut. The flushes are not waited for under the
    /// commit lock, so the source moves on while they run: here a commit made
    /// after the cut is flushed and **published** before the cut's own
    /// memtables are, and it must still stay out of the copy. Reading the
    /// copy's tables back out of the live catalog once the flushes were done,
    /// as the old code did, picks it up.
    #[test]
    fn a_table_published_after_the_cut_is_not_in_the_copy() {
        for mode in modes(Layout::PerFamily) {
            for kind in KINDS {
                // The cut's flush of `first` stays held; `second`'s runs.
                let held = hold_at(Point::FlushBeforeWrite, mode, kind);
                held.release_second.send(()).unwrap();
                held.db.put(&held.second, b"after", b"1", ZERO).unwrap();
                held.db.flush_memtable(&held.second).unwrap();
                assert!(
                    !held.copier.is_finished(),
                    "{mode:?} {kind:?}: the copy did not wait for the memtable it sealed"
                );
                let c = held.finish();
                assert_eq!(c.db.get(&c.second, b"after").unwrap(), b"1");
                assert!(
                    !has(&c.copy, &c.copy_second, b"after"),
                    "{mode:?} {kind:?}: a commit made after the cut is in the copy"
                );
                c.close();
            }
        }
    }

    /// Under the unified layout the later memtable is the shared one: sealed
    /// after the cut and queued behind the cut's own flush, it is published
    /// after it and stays out of the copy too.
    #[test]
    fn a_unified_memtable_sealed_after_the_cut_is_not_in_the_copy() {
        for mode in modes(Layout::Unified) {
            let held = hold_at(Point::FlushBeforeWrite, mode, Kind::Checkpoint);
            let mut txn = held.db.begin();
            txn.put(&held.first, b"after", b"1", ZERO).unwrap();
            txn.put(&held.second, b"after", b"1", ZERO).unwrap();
            txn.commit().unwrap();
            held.db.rotate_unified_for_tests();
            let c = held.finish();
            // Flushed in the source by now or not, it is there.
            assert_eq!(c.db.get(&c.first, b"after").unwrap(), b"1");
            assert!(
                !has(&c.copy, &c.copy_first, b"after") && !has(&c.copy, &c.copy_second, b"after"),
                "{mode:?}: a transaction committed after the cut is in the copy"
            );
            c.close();
        }
    }

    /// A memtable sealed **before** the cut and still waiting for its flush
    /// is part of the cut: the copy waits for it and for the one the cut
    /// seals, and holds both, the newer over the older.
    #[test]
    fn a_memtable_sealed_before_the_cut_is_in_the_copy() {
        for mode in all_modes() {
            let dir = tempfile::tempdir().unwrap();
            let dest = tempfile::tempdir().unwrap();
            let db = Arc::new(mode.open(dir.path()));
            let cf = db
                .create_column_family("f", ColumnFamilyConfig::default())
                .unwrap();
            db.put(&cf, b"k", b"old", ZERO).unwrap();
            db.put(&cf, b"only-old", b"1", ZERO).unwrap();

            // Sealed, and its flush held before it writes anything.
            let (entered, release) = cf_park::arm(&cf, Point::FlushBeforeWrite);
            let flusher = {
                let (db, cf) = (db.clone(), cf.clone());
                std::thread::spawn(move || db.flush_memtable(&cf))
            };
            entered
                .recv_timeout(DEADLINE)
                .expect("the flush never reached its park point");
            // The memtable the cut will seal.
            db.put(&cf, b"k", b"new", ZERO).unwrap();
            db.put(&cf, b"only-new", b"1", ZERO).unwrap();

            let copier = {
                let (db, dest) = (db.clone(), dest.path().to_path_buf());
                std::thread::spawn(move || Kind::Checkpoint.take(&db, &dest))
            };
            std::thread::sleep(Duration::from_millis(200));
            assert!(
                !copier.is_finished(),
                "{mode:?}: the copy did not wait for a memtable sealed before its cut"
            );
            release.send(()).unwrap();
            let path = join_within(copier, "the copy").unwrap();
            join_within(flusher, "the flush").unwrap();
            cf_park::disarm(&cf);
            db.close().unwrap();

            let copy = mode.open_copy(&path);
            let cf = copy.get_column_family("f").unwrap();
            assert_eq!(copy.get(&cf, b"only-old").unwrap(), b"1", "{mode:?}");
            assert_eq!(copy.get(&cf, b"only-new").unwrap(), b"1", "{mode:?}");
            assert_eq!(copy.get(&cf, b"k").unwrap(), b"new", "{mode:?}");
            copy.close().unwrap();
        }
    }

    /// A cut's flush that publishes no table. Under the unified layout a
    /// cleared family's old entries stay in the shared memtable, owned by
    /// nobody; a memtable holding nothing else flushes to no table, and with
    /// the edit log on its transaction appends nothing at all. The copy must
    /// still hear that the memtable is done.
    #[test]
    fn a_cut_flush_that_adds_no_table_completes_the_copy() {
        for mode in modes(Layout::Unified) {
            let dir = tempfile::tempdir().unwrap();
            let dest = tempfile::tempdir().unwrap();
            let db = mode.open(dir.path());
            let cf = db
                .create_column_family("f", ColumnFamilyConfig::default())
                .unwrap();
            db.put(&cf, b"gone", b"1", ZERO).unwrap();
            let cf = db.clear_column_family("f").unwrap();
            assert!(!has(&db, &cf, b"gone"));

            let path = Kind::Checkpoint.take(&db, dest.path()).unwrap();
            assert!(
                db.live_sstables().is_empty(),
                "{mode:?}: the scenario wants a flush that adds no table"
            );
            db.close().unwrap();
            let copy = mode.open_copy(&path);
            let cf = copy.get_column_family("f").unwrap();
            assert!(!has(&copy, &cf, b"gone"), "{mode:?}");
            copy.close().unwrap();
        }
    }

    /// With the plan complete and nothing copied yet, a compaction merges the
    /// tables the cut's flushes wrote and retires them. The copy names them
    /// all the same, and the deletion pause keeps their files until it is
    /// done.
    #[test]
    fn a_compaction_of_the_cuts_tables_before_the_copy_does_not_break_it() {
        for (mode, kind) in modes_and_kinds() {
            let held = hold_at(Point::SnapshotBeforeCopy, mode, kind);
            let cut: Vec<u64> = held.db.live_sstables().iter().map(|t| t.id).collect();
            assert!(!cut.is_empty());
            // A second table over the same key, so the compaction has to
            // merge the cut's table rather than move it.
            for cf in [&held.first, &held.second] {
                held.db.put(cf, b"base", b"2", ZERO).unwrap();
                held.db.put(cf, b"after", b"1", ZERO).unwrap();
                held.db.flush_memtable(cf).unwrap();
                held.db.compact(cf).unwrap();
            }
            let live: Vec<u64> = held.db.live_sstables().iter().map(|t| t.id).collect();
            assert!(
                cut.iter().all(|id| !live.contains(id)),
                "{mode:?}: the compaction left a table of the cut in place"
            );
            let c = held.finish();
            assert!(!has(&c.copy, &c.copy_first, b"after"), "{mode:?} {kind:?}");
            assert!(!has(&c.copy, &c.copy_second, b"after"), "{mode:?} {kind:?}");
            c.close();
        }
    }

    /// A flush of the cut that fails: the family's directory is taken away
    /// under it, so its table cannot be created. The copy fails with the
    /// fail-stop the flush raised, and leaves nothing that claims to be one.
    #[test]
    fn a_failed_flush_of_the_cut_fails_the_copy() {
        for (mode, kind) in modes_and_kinds() {
            let held = hold_at(Point::FlushBeforeWrite, mode, kind);
            let family_dir = held
                .dir
                .path()
                .join(ondadb::format::cf_dir_name(held.first.name()));
            std::fs::remove_dir_all(&family_dir).unwrap();
            let (outcome, source) = held.outcome();
            match outcome {
                Err(OndaError::Poisoned(_)) => {}
                other => panic!("{mode:?} {kind:?}: the copy returned {other:?}"),
            }
            assert_no_manifest(source.dest.path());
            assert!(source.db.poisoned().is_some());
            // A fail-stopped source refuses the next one outright.
            let again = tempfile::tempdir().unwrap();
            assert!(matches!(
                kind.take(&source.db, again.path()),
                Err(OndaError::Poisoned(_))
            ));
            assert_no_manifest(again.path());
        }
    }

    /// A database that fail-stops while a cut's flush is on its way: the
    /// flush writes its table and then declines to publish it. The copy must
    /// not go on without it.
    #[test]
    fn a_fail_stop_under_the_cut_fails_the_copy() {
        for mode in all_modes() {
            let held = hold_at(Point::FlushBeforeWrite, mode, Kind::Checkpoint);
            held.db.fail_stop_for_tests("injected fail-stop");
            let (outcome, source) = held.outcome();
            match outcome {
                Err(OndaError::Poisoned(why)) => assert!(why.contains("injected"), "{why}"),
                other => panic!("{mode:?}: the copy returned {other:?}"),
            }
            assert_no_manifest(source.dest.path());
        }
    }

    /// `DB::close` while a copy waits for its flushes. Close waits for the
    /// flush queue too, so the copy gets its tables; whether it then finishes
    /// its file copy against the closing database or not, it must return, and
    /// what it leaves is a whole copy or nothing.
    #[test]
    fn a_close_racing_a_copy_leaves_a_whole_copy_or_none() {
        for (mode, kind) in modes_and_kinds() {
            let held = hold_at(Point::FlushBeforeWrite, mode, kind);
            let closer = {
                let db = held.db.clone();
                std::thread::spawn(move || db.close())
            };
            std::thread::sleep(Duration::from_millis(50));
            let (outcome, source) = held.outcome();
            let _ = join_within(closer, "close");
            match outcome {
                Ok(path) => {
                    let copy = mode.open_copy(&path);
                    for name in ["a", "b"] {
                        let cf = copy.get_column_family(name).unwrap();
                        assert_eq!(copy.get(&cf, b"base").unwrap(), b"1", "{mode:?} {kind:?}");
                    }
                    copy.close().unwrap();
                }
                Err(_) => assert_no_manifest(source.dest.path()),
            }
            drop(source);
        }
    }

    /// The capability word a copy declares covers every table in it.
    ///
    /// A capability is durable before the first byte that uses it exists. The
    /// cut takes the catalog with the word as it stands, and its memtables
    /// are flushed afterwards by writers that read the live word: enabled in
    /// between, a capability was used by a table of the copy whose `MANIFEST`
    /// did not declare it. Enabling one now waits for the cut's flushes.
    #[test]
    fn a_capability_is_not_enabled_between_the_cut_and_its_flushes() {
        use ondadb::format::{CAPS_PREFIX_DELTA_WRITE, CAP_PREFIX_DELTA};

        /// The capability word of each table file under `dir`, from its
        /// footer: the last 96 bytes of the klog, the word at offset 56.
        fn footer_words(dir: &Path, out: &mut Vec<(PathBuf, u64)>) {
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

        for mode in all_modes() {
            let dir = tempfile::tempdir().unwrap();
            let dest = tempfile::tempdir().unwrap();
            let db = Arc::new(mode.open(dir.path()));
            // Delta blocks are the family's option AND the database's
            // capability: with the option set, the capability alone decides
            // what a flush writes.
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

            // The cut is taken, and its flush is held before it writes.
            let (entered, release) = cf_park::arm(&cf, Point::FlushBeforeWrite);
            let copier = {
                let (db, dest) = (db.clone(), dest.path().to_path_buf());
                std::thread::spawn(move || Kind::Checkpoint.take(&db, &dest))
            };
            entered
                .recv_timeout(DEADLINE)
                .expect("the cut's flush never reached its park point");

            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let enabler = {
                let db = db.clone();
                std::thread::spawn(move || {
                    db.enable_format_capabilities(CAPS_PREFIX_DELTA_WRITE)
                        .unwrap();
                    let _ = done_tx.send(());
                })
            };
            // Either it finishes at once (nothing holds it back) or it is
            // waiting for the copy, and this wait runs out.
            let enabled_inside = done_rx.recv_timeout(Duration::from_millis(300)).is_ok();
            release.send(()).unwrap();
            let path = join_within(copier, "the copy").unwrap();
            join_within(enabler, "the enable");
            cf_park::disarm(&cf);
            // The source has it, after the copy.
            assert_eq!(
                db.format_capabilities() & CAPS_PREFIX_DELTA_WRITE,
                CAPS_PREFIX_DELTA_WRITE
            );
            db.close().unwrap();

            let copy = mode.open_copy(&path);
            let declared = copy.format_capabilities();
            let delta = copy.get_column_family("delta").unwrap();
            assert_eq!(run_length(&copy, &delta, 64), 64);
            copy.close().unwrap();
            let mut tables = Vec::new();
            footer_words(&path, &mut tables);
            assert!(!tables.is_empty(), "the copy holds no table");
            for (table, word) in &tables {
                assert_eq!(
                    word & !declared,
                    0,
                    "{mode:?}: {table:?} uses capabilities {word:#x}, the copy's MANIFEST \
                     declares {declared:#x}"
                );
            }
            assert!(
                !enabled_inside,
                "{mode:?}: a capability was enabled between the cut and its flushes"
            );
            assert_eq!(
                declared & CAP_PREFIX_DELTA,
                0,
                "{mode:?}: the copy is the source at the cut"
            );
        }
    }

    /// Whether any table file is left in `dir` (a family's directory).
    fn holds_tables(dir: &Path) -> bool {
        std::fs::read_dir(dir).is_ok_and(|entries| {
            entries.filter_map(|e| e.ok()).any(|e| {
                e.path()
                    .extension()
                    .is_some_and(|x| x == "klog" || x == "vlog")
            })
        })
    }

    /// A family dropped while the copy's files are being copied. The copy was
    /// cut with the family in it and holds it whole; the drop does not wait
    /// for the copy, and the family's table files go once the copy is done.
    #[test]
    fn a_family_dropped_during_the_copy_is_in_it_whole() {
        for (mode, kind) in modes_and_kinds() {
            let held = hold_at(Point::SnapshotBeforeCopy, mode, kind);
            let name = held.first.name().to_string();
            let dropper = {
                let (db, name) = (held.db.clone(), name.clone());
                std::thread::spawn(move || db.drop_column_family(&name))
            };
            join_within(dropper, "the drop (it must not wait for the copy)").unwrap();
            assert!(held.db.get_column_family(&name).is_none());
            // Re-created at once, into the same directory.
            let again = held
                .db
                .create_column_family(&name, ColumnFamilyConfig::default())
                .unwrap();
            held.db.put(&again, b"fresh", b"1", ZERO).unwrap();

            let c = held.finish();
            assert!(!has(&c.copy, &c.copy_first, b"fresh"), "{mode:?} {kind:?}");
            c.copy.close().unwrap();
            // The source: the new family only, now and after a reopen.
            assert!(!has(&c.db, &again, b"base"), "{mode:?} {kind:?}");
            assert_eq!(c.db.get(&again, b"fresh").unwrap(), b"1");
            drop(again);
            c.db.flush_memtable(&c.db.get_column_family(&name).unwrap())
                .unwrap();
            let live = c.db.live_sstables().len();
            c.db.close().unwrap();
            drop((c.first, c.second));
            let db = mode.open_copy(c.dir.path());
            let cf = db.get_column_family(&name).unwrap();
            assert!(
                !has(&db, &cf, b"base"),
                "{mode:?} {kind:?}: dropped data is back"
            );
            assert_eq!(db.get(&cf, b"fresh").unwrap(), b"1");
            assert_eq!(
                db.live_sstables().len(),
                live,
                "{mode:?} {kind:?}: the dropped family's tables are back"
            );
            db.close().unwrap();
        }
    }

    /// As above, with the family gone for good: once the copy is done its
    /// directory holds no table.
    #[test]
    fn a_dropped_familys_tables_go_once_the_copy_is_done() {
        for mode in all_modes() {
            let held = hold_at(Point::SnapshotBeforeCopy, mode, Kind::Backup);
            let name = held.first.name().to_string();
            let family_dir = held.dir.path().join(ondadb::format::cf_dir_name(&name));
            assert!(holds_tables(&family_dir));
            held.db.drop_column_family(&name).unwrap();
            assert!(
                holds_tables(&family_dir),
                "{mode:?}: the drop unlinked tables the copy still has to read"
            );
            let c = held.finish();
            assert!(
                !holds_tables(&family_dir),
                "{mode:?}: the dropped family's tables outlived the copy"
            );
            c.close();
        }
    }

    /// A family cleared during the copy: the copy holds what it held at the
    /// cut, the source holds it empty.
    #[test]
    fn a_family_cleared_during_the_copy_is_in_it_whole() {
        for (mode, kind) in modes_and_kinds() {
            let held = hold_at(Point::SnapshotBeforeCopy, mode, kind);
            let name = held.first.name().to_string();
            let cleared = {
                let (db, name) = (held.db.clone(), name.clone());
                let clearer = std::thread::spawn(move || db.clear_column_family(&name));
                join_within(clearer, "the clear (it must not wait for the copy)").unwrap()
            };
            assert!(!has(&held.db, &cleared, b"base"));
            held.db.put(&cleared, b"fresh", b"1", ZERO).unwrap();

            let c = held.finish();
            assert!(!has(&c.copy, &c.copy_first, b"fresh"), "{mode:?} {kind:?}");
            c.copy.close().unwrap();
            assert!(!has(&c.db, &cleared, b"base"));
            assert_eq!(c.db.get(&cleared, b"fresh").unwrap(), b"1");
            drop(cleared);
            c.db.close().unwrap();
            drop((c.first, c.second));
            let db = mode.open_copy(c.dir.path());
            let cf = db.get_column_family(&name).unwrap();
            assert!(
                !has(&db, &cf, b"base"),
                "{mode:?} {kind:?}: cleared data is back"
            );
            assert_eq!(db.get(&cf, b"fresh").unwrap(), b"1");
            db.close().unwrap();
        }
    }

    /// A part detached during the copy: its tables were in the catalog at the
    /// cut, so the copy holds them, and the detached files are where a detach
    /// puts them.
    #[test]
    fn a_part_detached_during_the_copy_is_in_it_whole() {
        for (mode, kind) in modes_and_kinds() {
            let dir = tempfile::tempdir().unwrap();
            let dest = tempfile::tempdir().unwrap();
            let db = Arc::new(mode.open(dir.path()));
            let cf = db
                .create_column_family(
                    "f",
                    ColumnFamilyConfig {
                        partition_rules: vec![ondadb::PartitionRule {
                            prefix: b"img/".to_vec(),
                            name: "img".into(),
                        }],
                        l1_file_count_trigger: 1,
                        ..ColumnFamilyConfig::default()
                    },
                )
                .unwrap();
            db.put(&cf, b"img/000", b"IMG", ZERO).unwrap();
            db.put(&cf, b"etc/000", b"ETC", ZERO).unwrap();
            db.flush_memtable(&cf).unwrap();
            db.compact(&cf).unwrap();

            let (entered, release) = cf_park::arm(&cf, Point::SnapshotBeforeCopy);
            let copier = {
                let (db, dest) = (db.clone(), dest.path().to_path_buf());
                std::thread::spawn(move || kind.take(&db, &dest))
            };
            entered
                .recv_timeout(DEADLINE)
                .expect("the copy never reached its park point");
            let detached = db.detach_part(&cf, "img").unwrap();
            assert!(!has(&db, &cf, b"img/000"));
            assert!(!detached.files.is_empty());
            for file in &detached.files {
                assert!(
                    Path::new(file).exists(),
                    "{mode:?} {kind:?}: {file} is missing"
                );
            }
            release.send(()).unwrap();
            let path = join_within(copier, "the copy").unwrap();
            cf_park::disarm(&cf);
            // The detached files are untouched by the end of the copy.
            for file in &detached.files {
                assert!(
                    Path::new(file).exists(),
                    "{mode:?} {kind:?}: {file} is missing"
                );
            }
            assert!(has(&db, &cf, b"etc/000"));
            db.close().unwrap();

            let copy = mode.open_copy(&path);
            let cf = copy.get_column_family("f").unwrap();
            assert_eq!(
                copy.get(&cf, b"img/000").unwrap(),
                b"IMG",
                "{mode:?} {kind:?}"
            );
            assert_eq!(
                copy.get(&cf, b"etc/000").unwrap(),
                b"ETC",
                "{mode:?} {kind:?}"
            );
            copy.close().unwrap();
            // And the source reopens without the part.
            drop(cf);
            let db = mode.open_copy(dir.path());
            let cf = db.get_column_family("f").unwrap();
            assert!(!has(&db, &cf, b"img/000"), "{mode:?} {kind:?}");
            assert!(has(&db, &cf, b"etc/000"));
            db.close().unwrap();
        }
    }
}

/// A database that has already fail-stopped holds memtables no flush will
/// write. It refuses a copy rather than hand out a catalog without them.
#[test]
fn a_fail_stopped_database_refuses_a_copy() {
    for mode in all_modes() {
        for kind in KINDS {
            let dir = tempfile::tempdir().unwrap();
            let dest = tempfile::tempdir().unwrap();
            let db = mode.open(dir.path());
            let cf = db
                .create_column_family("f", ColumnFamilyConfig::default())
                .unwrap();
            db.put(&cf, b"k", b"1", ZERO).unwrap();
            db.fail_stop_for_tests("injected fail-stop");
            match kind.take(&db, dest.path()) {
                Err(OndaError::Poisoned(why)) => assert!(why.contains("injected"), "{why}"),
                other => panic!("{mode:?} {kind:?}: the copy returned {other:?}"),
            }
            assert_no_manifest(dest.path());
        }
    }
}
