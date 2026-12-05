//! Managed sequence mode (`Options::managed_mode`, `CAP_MANAGED_MODE`): the
//! caller assigns every commit sequence, reads at any sequence it still
//! retains, and declares with a durable floor which history it will never
//! read again.
//!
//! What is pinned here, in both WAL layouts where the layout matters:
//!
//!   * admission — strictly increasing, serialized, gaps closed at once, and
//!     nothing consumed by a commit that was refused;
//!   * every path that would allocate a sequence refuses by name;
//!   * reads at a sequence, and their two distinct refusals;
//!   * the discard floor — durable, monotonic, enforced on reads, and the
//!     floor compaction collapses versions at;
//!   * crash and reopen — replay re-admits at the recorded sequences;
//!   * overlapping range deletes in one commit (here, not in
//!     `tests/composition.rs`, because it needs the real crash below);
//!   * the open-mode table.
//!
//! The byte layouts are pinned in `tests/epoch1_managed_corpus.rs`, the rules
//! where the mode meets another feature in `tests/composition.rs`.

use std::sync::Arc;
use std::time::Duration;

use ondadb::format::{CAP_MANAGED_MODE, CAP_MANIFEST_EDITS, CAP_RANGE_DELETES};
use ondadb::{ColumnFamily, ColumnFamilyConfig, IsolationLevel, Options, SyncMode, DB};

fn options(path: &str, unified: bool) -> Options {
    let mut opts = Options::new(path);
    opts.managed_mode = true;
    opts.unified_memtable = unified;
    opts
}

fn open(path: &str, unified: bool) -> DB {
    DB::open(options(path, unified)).unwrap()
}

/// A fresh managed database with one family, `c`.
fn create(path: &str, unified: bool) -> (DB, Arc<ColumnFamily>) {
    let db = open(path, unified);
    let cf = db
        .create_column_family("c", ColumnFamilyConfig::default())
        .unwrap();
    (db, cf)
}

fn kind<T>(r: ondadb::Result<T>) -> &'static str {
    match r {
        Ok(_) => "ok",
        Err(e) => e.kind(),
    }
}

fn put_at(db: &DB, cf: &Arc<ColumnFamily>, key: &[u8], value: &[u8], seq: u64) {
    let mut t = db.begin();
    t.put(cf, key, value, Duration::ZERO).unwrap();
    t.commit_at(seq).unwrap();
}

fn delete_at(db: &DB, cf: &Arc<ColumnFamily>, key: &[u8], seq: u64) {
    let mut t = db.begin();
    t.delete(cf, key).unwrap();
    t.commit_at(seq).unwrap();
}

/// `key` as a reader at `seq` sees it; `None` for a key with no visible
/// version there. Any other failure is the test's.
fn at(db: &DB, cf: &Arc<ColumnFamily>, key: &[u8], seq: u64) -> Option<Vec<u8>> {
    match db.get_at_seq(cf, key, seq) {
        Ok(v) => Some(v),
        Err(e) if e.kind() == "not_found" => None,
        Err(e) => panic!("read of {key:?} at {seq}: {e}"),
    }
}

fn flush(db: &DB, cf: &Arc<ColumnFamily>, unified: bool) {
    if unified {
        db.rotate_unified_for_tests();
        while db.pending_flushes_for_tests() > 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    } else {
        db.flush_memtable(cf).unwrap();
    }
}

fn path_of(dir: &tempfile::TempDir) -> String {
    dir.path().to_str().unwrap().to_string()
}

// ----- crashing ------------------------------------------------------------
//
// A handle that is dropped closes: it flushes, and rewrites the catalog
// snapshot — exactly what a crash never gets to do. (And the `LOCK` file
// rules out forgetting the handle and reopening in the same process.) So a
// crash here is a child process that runs one scenario and exits with the
// database open: no `close`, no `Drop`, and nothing a user-space buffer still
// held. What reaches the next open is what the WAL files, the tables and the
// catalog said at that instant.

const CRASH_DIR_ENV: &str = "ONDA_MANAGED_CRASH_DIR";
const CRASH_SCENARIO_ENV: &str = "ONDA_MANAGED_CRASH_SCENARIO";

/// Die with `db` open.
fn die(db: DB) -> ! {
    let _db = db;
    std::process::exit(0)
}

/// Options whose WAL keeps every frame in a user-space buffer until
/// something syncs it: the buffer is far larger than a test writes, and the
/// background tick that would hand it to the OS is an hour away. A frame
/// appended after the last sync dies with the process, deterministically —
/// the nearest a test gets to a power loss taking an unsynced tail.
fn buffered_options(path: &str, unified: bool) -> Options {
    let mut opts = options(path, unified);
    opts.wal_write_buffer_size = 1 << 20;
    opts.unified_memtable_sync_mode = SyncMode::None;
    opts.unified_memtable_sync_interval = Duration::from_secs(3600);
    opts
}

fn buffered_cf_config() -> ColumnFamilyConfig {
    ColumnFamilyConfig {
        sync_mode: SyncMode::None,
        sync_interval: Duration::from_secs(3600),
        ..ColumnFamilyConfig::default()
    }
}

/// A fresh managed database on a buffered WAL, commits 1..=5 synced.
fn create_buffered(path: &str, unified: bool, edit_log: bool) -> (DB, Arc<ColumnFamily>) {
    let db = DB::open(buffered_options(path, unified)).unwrap();
    if edit_log {
        db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
    }
    let cf = db.create_column_family("c", buffered_cf_config()).unwrap();
    for seq in 1..=5u64 {
        put_at(&db, &cf, &[b'k', seq as u8], &[seq as u8], seq);
    }
    db.sync_wal().unwrap();
    (db, cf)
}

fn reopen_buffered(path: &str, unified: bool) -> (DB, Arc<ColumnFamily>) {
    let db = DB::open(buffered_options(path, unified)).unwrap();
    let cf = db.get_column_family("c").unwrap();
    (db, cf)
}

/// Not a test: the child half of every crash below. A no-op unless the
/// environment names a scenario.
#[test]
fn managed_crash_helper() {
    let _forks = no_forks();
    let (Ok(path), Ok(scenario)) = (
        std::env::var(CRASH_DIR_ENV),
        std::env::var(CRASH_SCENARIO_ENV),
    ) else {
        return;
    };
    let mut parts = scenario.split(':');
    let name = parts.next().unwrap();
    let unified = parts.next() == Some("unified");
    let edit_log = parts.next() == Some("edits");
    let create_logged = || {
        let (db, cf) = create(&path, unified);
        if edit_log {
            db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
        }
        (db, cf)
    };
    let reopen = || {
        let db = open(&path, unified);
        let cf = db.get_column_family("c").unwrap();
        (db, cf)
    };
    match name {
        // A floor, raised and returned from.
        "floor" => {
            let (db, cf) = create_logged();
            put_at(&db, &cf, b"k", b"v1", 10);
            put_at(&db, &cf, b"k", b"v2", 20);
            db.set_discard_seq(15).unwrap();
            die(db)
        }
        // Commits and nothing else: no catalog write follows the family's
        // creation, so the catalog knows no sequence at all.
        "wal_only" => {
            let (db, cf) = create_logged();
            put_at(&db, &cf, b"a", b"1", 3);
            put_at(&db, &cf, b"b", b"2", 7);
            die(db)
        }
        // One commit flushed into a table, the rest only in the log.
        "replay" => {
            let (db, cf) = create_logged();
            put_at(&db, &cf, b"k", b"v1", 3);
            let mut t = db.begin();
            t.put(&cf, b"k", b"v2", Duration::ZERO).unwrap();
            t.put(&cf, b"twin", b"t", Duration::ZERO).unwrap();
            t.commit_at(7).unwrap();
            flush(&db, &cf, unified);
            delete_at(&db, &cf, b"twin", 12);
            put_at(&db, &cf, b"k", b"v3", 4_000);
            die(db)
        }
        // A second life that crashes too.
        "replay_again" => {
            let (db, cf) = reopen();
            assert_eq!(db.visible_seq(), 4_000);
            assert_eq!(kind(db.begin().commit_at(4_000)), "sequence_rejected");
            put_at(&db, &cf, b"marker", &[0], 4_001);
            die(db)
        }
        "families" => {
            let db = open(&path, true);
            let a = db
                .create_column_family("a", ColumnFamilyConfig::default())
                .unwrap();
            let b = db
                .create_column_family("b", ColumnFamilyConfig::default())
                .unwrap();
            let mut t = db.begin();
            t.put(&a, b"k", b"in a", Duration::ZERO).unwrap();
            t.put(&b, b"k", b"in b", Duration::ZERO).unwrap();
            t.commit_at(9).unwrap();
            die(db)
        }
        // An empty commit the catalog went on to record.
        "empty_recorded" => {
            let (db, cf) = create_logged();
            put_at(&db, &cf, b"k", b"v", 5);
            db.begin().commit_at(9).unwrap();
            db.set_discard_seq(9).unwrap();
            die(db)
        }
        // An empty commit with no catalog write behind it.
        "empty_lost" => {
            let (db, cf) = reopen();
            put_at(&db, &cf, b"k", b"w", 10);
            db.begin().commit_at(15).unwrap();
            assert_eq!(db.visible_seq(), 15);
            die(db)
        }
        // Two commits still in the WAL's buffer when a catalog snapshot is
        // written (a capability enable rewrites it).
        "buffered_snapshot" => {
            let (db, cf) = create_buffered(&path, unified, edit_log);
            put_at(&db, &cf, b"k6", b"6", 6);
            put_at(&db, &cf, b"k7", b"7", 7);
            db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
            die(db)
        }
        // The same two, when the floor's edit records how far admission got.
        "buffered_floor" => {
            let (db, cf) = create_buffered(&path, unified, edit_log);
            put_at(&db, &cf, b"k6", b"6", 6);
            put_at(&db, &cf, b"k7", b"7", 7);
            db.set_discard_seq(3).unwrap();
            die(db)
        }
        // A buffered commit, then a catalog write that has no reason to sync
        // the WAL (a new family): the commit is lost, and the catalog must
        // not have said otherwise.
        "buffered_tail" => {
            let (db, cf) = create_buffered(&path, unified, edit_log);
            put_at(&db, &cf, b"k6", b"6", 6);
            db.create_column_family("other", buffered_cf_config())
                .unwrap();
            die(db)
        }
        // Overlapping range deletes in one commit, in the log only.
        "overlap" => {
            let (db, cf) = create_logged();
            write_overlap(&db, &cf, unified);
            die(db)
        }
        other => panic!("unknown crash scenario {other}"),
    }
}

/// Run `scenario` against `path` in a child that dies with the database open.
/// Keeps the tests that spawn a child process apart from every other test in
/// this binary, as `tests/format_upgrade.rs` does and for the same reason: a
/// child is forked with a copy of every descriptor the process has open and
/// keeps the copies until it execs, so a `LOCK` another test had open at the
/// fork stays held for a moment after that test closed its database, and its
/// next open of the same directory finds it taken. A property of forking in
/// a threaded process, not of the engine.
static FORKS: std::sync::RwLock<()> = std::sync::RwLock::new(());

/// Held by a test that spawns no process, for its whole body.
fn no_forks() -> std::sync::RwLockReadGuard<'static, ()> {
    FORKS.read().unwrap_or_else(|e| e.into_inner())
}

/// Held by a test that spawns a child, for its whole body.
fn forking() -> std::sync::RwLockWriteGuard<'static, ()> {
    FORKS.write().unwrap_or_else(|e| e.into_inner())
}

fn run_crash(path: &str, scenario: &str, unified: bool, edit_log: bool) {
    let layout = if unified { "unified" } else { "per_cf" };
    let catalog = if edit_log { "edits" } else { "snapshot" };
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["managed_crash_helper", "--exact", "--nocapture"])
        .env(CRASH_DIR_ENV, path)
        .env(CRASH_SCENARIO_ENV, format!("{scenario}:{layout}:{catalog}"))
        .status()
        .expect("spawn the crash helper");
    assert!(status.success(), "crash helper child failed: {scenario}");
}

/// What the catalog on disk says, snapshot and edit log together.
fn catalog(path: &str) -> ondadb::manifest::Manifest {
    ondadb::manifest_edit::recover_catalog(path).unwrap()
}

// ----- admission -----------------------------------------------------------

/// Sequences are admitted strictly increasing; the ones skipped are gaps for
/// good, and the visible sequence passes them in one step.
#[test]
fn admission_is_strictly_increasing_and_closes_gaps() {
    let _forks = no_forks();
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (db, cf) = create(&path_of(&dir), unified);
        assert_eq!(db.visible_seq(), 0);
        assert_ne!(db.format_capabilities() & CAP_MANAGED_MODE, 0);

        put_at(&db, &cf, b"a", b"1", 5);
        assert_eq!(db.visible_seq(), 5, "1..4 are closed, not awaited");
        assert_eq!(db.get(&cf, b"a").unwrap(), b"1");

        // Not above the visible sequence: refused, and nothing consumed.
        for seq in [5, 3, 1, 0, u64::MAX] {
            let mut t = db.begin();
            t.put(&cf, b"a", b"never", Duration::ZERO).unwrap();
            assert_eq!(kind(t.commit_at(seq)), "sequence_rejected", "seq {seq}");
            // The transaction is finished, as after any commit.
            assert_eq!(kind(t.commit_at(100)), "invalid_args");
        }
        assert_eq!(db.visible_seq(), 5);
        assert_eq!(db.get(&cf, b"a").unwrap(), b"1");

        put_at(&db, &cf, b"a", b"2", 6);
        put_at(&db, &cf, b"b", b"3", 1_000_000);
        assert_eq!(db.visible_seq(), 1_000_000);
        assert_eq!(db.get(&cf, b"a").unwrap(), b"2");
        assert_eq!(db.get(&cf, b"b").unwrap(), b"3");

        let stats = db.stats();
        assert_eq!(stats.managed_commits, 3);
        assert_eq!(stats.managed_rejected, 5);
        db.close().unwrap();
    }
}

/// Every record of one commit carries the commit's sequence.
#[test]
fn a_commit_is_one_sequence_however_many_records() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(&path_of(&dir), false);
    put_at(&db, &cf, b"gone", b"x", 3);
    let mut t = db.begin();
    for i in 0..10u8 {
        t.put(&cf, &[b'k', i], &[i], Duration::ZERO).unwrap();
    }
    t.delete(&cf, b"gone").unwrap();
    t.commit_at(7).unwrap();
    assert_eq!(db.visible_seq(), 7, "eleven records, one sequence");
    for i in 0..10u8 {
        assert_eq!(at(&db, &cf, &[b'k', i], 6), None);
        assert_eq!(at(&db, &cf, &[b'k', i], 7), Some(vec![i]));
    }
    assert_eq!(at(&db, &cf, b"gone", 6).as_deref(), Some(&b"x"[..]));
    assert_eq!(at(&db, &cf, b"gone", 7), None);
    // The next sequence is 8, not 7 + 11.
    put_at(&db, &cf, b"next", b"y", 8);
    db.close().unwrap();
}

/// A conflict is the ordinary optimistic one, and it leaves the sequence for
/// the next transaction.
#[test]
fn a_conflict_consumes_no_sequence() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(&path_of(&dir), false);
    put_at(&db, &cf, b"k", b"0", 5);

    let mut first = db.begin();
    let mut second = db.begin();
    first.put(&cf, b"k", b"first", Duration::ZERO).unwrap();
    second.put(&cf, b"k", b"second", Duration::ZERO).unwrap();
    first.commit_at(6).unwrap();
    assert_eq!(kind(second.commit_at(7)), "conflict");
    assert_eq!(db.visible_seq(), 6);

    put_at(&db, &cf, b"other", b"v", 7);
    assert_eq!(db.get(&cf, b"k").unwrap(), b"first");
    assert_eq!(db.stats().managed_rejected, 1);
    db.close().unwrap();
}

/// An empty transaction consumes its sequence: the sequencer's order has a
/// commit there whether or not it wrote anything.
#[test]
fn an_empty_commit_consumes_its_sequence() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(&path_of(&dir), true);
    let mut t = db.begin();
    t.commit_at(10).unwrap();
    assert_eq!(db.visible_seq(), 10);
    let mut t = db.begin();
    t.put(&cf, b"k", b"v", Duration::ZERO).unwrap();
    assert_eq!(kind(t.commit_at(10)), "sequence_rejected");
    put_at(&db, &cf, b"k", b"v", 11);
    assert_eq!(at(&db, &cf, b"k", 10), None);
    db.close().unwrap();
}

/// Admission is serialized: racing committers each get in exactly once, in
/// some order, and the visible sequence ends at the highest admitted.
#[test]
fn concurrent_admission_never_admits_out_of_order() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(&path_of(&dir), true);
    let db = Arc::new(db);
    let next = Arc::new(std::sync::atomic::AtomicU64::new(1));
    let mut workers = Vec::new();
    for w in 0..4u8 {
        let (db, cf, next) = (db.clone(), cf.clone(), next.clone());
        workers.push(std::thread::spawn(move || {
            let mut admitted = Vec::new();
            for i in 0..200u32 {
                // A sequencer that hands out numbers without waiting for the
                // previous commit: some arrive after a higher one got in.
                let seq = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut t = db.begin();
                let key = [&[w][..], &i.to_be_bytes()[..]].concat();
                t.put(&cf, &key, &seq.to_be_bytes(), Duration::ZERO)
                    .unwrap();
                match t.commit_at(seq) {
                    Ok(()) => admitted.push((key, seq)),
                    Err(e) => assert_eq!(e.kind(), "sequence_rejected", "{e}"),
                }
            }
            admitted
        }));
    }
    let mut admitted = Vec::new();
    for w in workers {
        admitted.extend(w.join().unwrap());
    }
    assert!(!admitted.is_empty());
    let highest = admitted.iter().map(|(_, seq)| *seq).max().unwrap();
    assert_eq!(db.visible_seq(), highest);
    // Each admitted commit is there at its own sequence and not one below.
    for (key, seq) in &admitted {
        assert_eq!(at(&db, &cf, key, *seq), Some(seq.to_be_bytes().to_vec()));
        assert_eq!(at(&db, &cf, key, *seq - 1), None);
    }
    db.close().unwrap();
}

// ----- refusals ------------------------------------------------------------

/// Everything that would allocate a sequence refuses with `ManagedMode`.
#[test]
fn allocating_paths_are_refused() {
    let _forks = no_forks();
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (db, cf) = create(&path_of(&dir), unified);
        put_at(&db, &cf, b"k", b"v", 1);

        assert_eq!(
            kind(db.put(&cf, b"k", b"w", Duration::ZERO)),
            "managed_mode"
        );
        assert_eq!(kind(db.delete(&cf, b"k")), "managed_mode");
        db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
        assert_eq!(kind(db.delete_range(&cf, b"a", b"z")), "managed_mode");
        assert_eq!(kind(db.start_ingestion(&cf)), "managed_mode");
        assert_eq!(kind(db.commit_prepared(&[7; 16])), "managed_mode");

        // `Txn::commit` refuses and leaves the transaction active, so it can
        // still be given its sequence.
        let mut t = db.begin();
        t.put(&cf, b"k", b"w", Duration::ZERO).unwrap();
        assert_eq!(kind(t.commit()), "managed_mode");
        assert_eq!(db.visible_seq(), 1, "nothing was allocated");
        t.commit_at(2).unwrap();
        assert_eq!(db.get(&cf, b"k").unwrap(), b"w");

        // Below Snapshot isolation a commit does not validate against the
        // sequence it read at.
        for level in [
            IsolationLevel::ReadUncommitted,
            IsolationLevel::ReadCommitted,
        ] {
            let mut t = db.begin_with_isolation(level);
            t.put(&cf, b"k", b"x", Duration::ZERO).unwrap();
            assert_eq!(kind(t.commit_at(3)), "invalid_args", "{level:?}");
        }
        assert_eq!(db.visible_seq(), 2);
        db.close().unwrap();
    }
}

/// The managed API on a database that allocates its own sequences.
#[test]
fn managed_apis_need_a_managed_database() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(path_of(&dir))).unwrap();
    let cf = db
        .create_column_family("c", ColumnFamilyConfig::default())
        .unwrap();
    db.put(&cf, b"k", b"v", Duration::ZERO).unwrap();

    assert_eq!(db.discard_seq(), None);
    assert_eq!(kind(db.set_discard_seq(1)), "managed_mode");
    assert_eq!(kind(db.begin_at(1)), "managed_mode");
    assert_eq!(kind(db.snapshot_at(1)), "managed_mode");
    assert_eq!(kind(db.get_at_seq(&cf, b"k", 1)), "managed_mode");
    // The mode is chosen at creation, never switched on afterwards.
    assert_eq!(
        kind(db.enable_format_capabilities(CAP_MANAGED_MODE)),
        "invalid_args"
    );
    assert_eq!(db.format_capabilities() & CAP_MANAGED_MODE, 0);

    let mut t = db.begin();
    t.put(&cf, b"k", b"w", Duration::ZERO).unwrap();
    assert_eq!(kind(t.commit_at(100)), "managed_mode");
    // Left active: the ordinary commit still works.
    t.commit().unwrap();
    assert_eq!(db.get(&cf, b"k").unwrap(), b"w");
    db.close().unwrap();
}

// ----- reads at a sequence -------------------------------------------------

#[test]
fn reads_at_a_sequence_see_exactly_that_history() {
    let _forks = no_forks();
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (db, cf) = create(&path_of(&dir), unified);
        put_at(&db, &cf, b"k", b"v1", 10);
        put_at(&db, &cf, b"k", b"v2", 20);
        put_at(&db, &cf, b"other", b"o", 25);
        delete_at(&db, &cf, b"k", 30);

        let check = |when: &str| {
            for (seq, want) in [
                (0, None),
                (9, None),
                (10, Some(&b"v1"[..])),
                (19, Some(&b"v1"[..])),
                (20, Some(&b"v2"[..])),
                (29, Some(&b"v2"[..])),
                (30, None),
            ] {
                assert_eq!(
                    at(&db, &cf, b"k", seq).as_deref(),
                    want,
                    "{when}: k at {seq}"
                );
            }
            assert_eq!(at(&db, &cf, b"other", 24), None, "{when}");
            assert_eq!(
                at(&db, &cf, b"other", 25).as_deref(),
                Some(&b"o"[..]),
                "{when}"
            );
        };
        check("memtable");

        // A sequence nobody admitted yet is not history.
        assert_eq!(kind(db.get_at_seq(&cf, b"k", 31)), "sequence_rejected");
        assert_eq!(kind(db.snapshot_at(31)), "sequence_rejected");
        assert_eq!(kind(db.begin_at(31)), "sequence_rejected");
        assert_eq!(db.stats().managed_reads_rejected, 3);

        // A handle at a sequence scans that sequence.
        let snap = db.snapshot_at(22).unwrap();
        assert_eq!(snap.seq(), 22);
        let mut it = snap.new_iterator(&cf);
        it.seek_to_first();
        let mut seen = Vec::new();
        while it.valid() {
            seen.push((it.key().to_vec(), it.value().to_vec()));
            it.next();
        }
        assert!(it.err().is_none());
        assert_eq!(seen, vec![(b"k".to_vec(), b"v2".to_vec())]);
        drop(it);
        drop(snap);

        // With no floor set nothing is ever collapsed: the same answers from
        // tables, and from the bottom level.
        flush(&db, &cf, unified);
        check("flushed");
        db.compact(&cf).unwrap();
        check("compacted");
        db.close().unwrap();
    }
}

/// A transaction begun at a sequence reads there, pins it, and validates its
/// writes against everything admitted since.
#[test]
fn a_transaction_at_a_sequence_validates_from_there() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(&path_of(&dir), false);
    put_at(&db, &cf, b"k", b"v1", 10);
    put_at(&db, &cf, b"k", b"v2", 20);

    let mut t = db.begin_at(15).unwrap();
    assert_eq!(t.get(&cf, b"k").unwrap(), b"v1");
    t.put(&cf, b"untouched", b"x", Duration::ZERO).unwrap();
    t.commit_at(21).unwrap();

    // `k` changed at 20, after this transaction's view.
    let mut t = db.begin_at(15).unwrap();
    t.put(&cf, b"k", b"lost update", Duration::ZERO).unwrap();
    assert_eq!(kind(t.commit_at(22)), "conflict");
    assert_eq!(db.visible_seq(), 21);
    assert_eq!(db.get(&cf, b"k").unwrap(), b"v2");

    // Serializable validates what it read too.
    let mut t = db
        .begin_at_with_isolation(21, IsolationLevel::Serializable)
        .unwrap();
    assert_eq!(t.get(&cf, b"k").unwrap(), b"v2");
    put_at(&db, &cf, b"k", b"v3", 22);
    t.put(&cf, b"derived", b"from v2", Duration::ZERO).unwrap();
    assert_eq!(kind(t.commit_at(23)), "conflict");

    for level in [
        IsolationLevel::ReadUncommitted,
        IsolationLevel::ReadCommitted,
    ] {
        assert_eq!(kind(db.begin_at_with_isolation(10, level)), "invalid_args");
    }
    db.close().unwrap();
}

// ----- the discard floor ---------------------------------------------------

/// Monotonic, bounded by the visible sequence and by live readers, and
/// enforced on every read at a sequence with its own error.
#[test]
fn the_floor_is_monotonic_and_enforced_on_reads() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(&path_of(&dir), false);
    assert_eq!(db.discard_seq(), Some(0));
    put_at(&db, &cf, b"k", b"v1", 10);
    put_at(&db, &cf, b"k", b"v2", 20);
    put_at(&db, &cf, b"k", b"v3", 30);

    db.set_discard_seq(20).unwrap();
    assert_eq!(db.discard_seq(), Some(20));
    // Below the floor the answer might come from a half-reclaimed chain.
    assert_eq!(kind(db.get_at_seq(&cf, b"k", 19)), "history_discarded");
    assert_eq!(kind(db.snapshot_at(19)), "history_discarded");
    assert_eq!(kind(db.begin_at(19)), "history_discarded");
    assert_eq!(db.stats().managed_history_discarded, 3);
    // The floor itself is still readable.
    assert_eq!(at(&db, &cf, b"k", 20).as_deref(), Some(&b"v2"[..]));

    db.set_discard_seq(20).unwrap(); // the same floor again: a no-op
    assert_eq!(kind(db.set_discard_seq(19)), "sequence_rejected");
    assert_eq!(kind(db.set_discard_seq(31)), "sequence_rejected");
    assert_eq!(db.discard_seq(), Some(20));

    // A live reader holds its history: the floor cannot pass it.
    let reader = db.snapshot_at(22).unwrap();
    assert_eq!(kind(db.set_discard_seq(25)), "sequence_rejected");
    db.set_discard_seq(22).unwrap();
    drop(reader);
    let txn = db.begin_at(24).unwrap();
    assert_eq!(kind(db.set_discard_seq(25)), "sequence_rejected");
    drop(txn);
    db.set_discard_seq(25).unwrap();
    assert_eq!(db.discard_seq(), Some(25));
    assert_eq!(db.stats().managed_discard_advances, 3);

    // The floor may reach the visible sequence, and no further.
    db.set_discard_seq(30).unwrap();
    assert_eq!(at(&db, &cf, b"k", 30).as_deref(), Some(&b"v3"[..]));
    db.close().unwrap();
}

/// A reader that got its pin keeps its history: however `set_discard_seq`
/// and a read at a sequence interleave, the floor never ends up above a
/// reader that is still live. (The floor's catalog write takes milliseconds;
/// a reader registering during it used to slip in below the new floor.)
#[test]
fn the_floor_never_passes_a_reader_that_got_in() {
    let _forks = no_forks();
    use std::sync::atomic::{AtomicBool, Ordering};
    const TOP: u64 = 100;
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(&path_of(&dir), true);
    db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
    for seq in 1..=TOP {
        put_at(&db, &cf, b"k", &seq.to_be_bytes(), seq);
    }
    let db = Arc::new(db);
    let done = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..2)
        .map(|_| {
            let (db, done) = (db.clone(), done.clone());
            std::thread::spawn(move || {
                let mut held = 0u64;
                while !done.load(Ordering::Relaxed) {
                    let seq = db.discard_seq().unwrap();
                    let reader = match db.snapshot_at(seq) {
                        Ok(reader) => reader,
                        // The floor moved between the two calls.
                        Err(e) => {
                            assert_eq!(e.kind(), "history_discarded", "{e}");
                            continue;
                        }
                    };
                    held += 1;
                    // Held across a few catalog writes' worth of time: a
                    // floor that got past this pin shows up while it is live.
                    let until = std::time::Instant::now() + Duration::from_millis(2);
                    while std::time::Instant::now() < until {
                        let floor = db.discard_seq().unwrap();
                        assert!(
                            floor <= seq,
                            "the floor moved to {floor} past a live reader at {seq}"
                        );
                        std::thread::yield_now();
                    }
                    drop(reader);
                    // Leave the registry empty for as long as it was held, or
                    // the floor would never find room to move at all.
                    std::thread::sleep(Duration::from_millis(2));
                }
                held
            })
        })
        .collect();
    // One step at a time, retried until it goes through: a reader at the
    // floor refuses the step above it, and a fixed number of attempts could
    // all land while one is held.
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    let mut raised = 0u64;
    while raised < TOP && std::time::Instant::now() < deadline {
        match db.set_discard_seq(raised + 1) {
            Ok(()) => raised += 1,
            // A reader holds the sequence below.
            Err(e) => assert_eq!(e.kind(), "sequence_rejected", "{e}"),
        }
    }
    done.store(true, Ordering::Relaxed);
    let held: u64 = readers.into_iter().map(|r| r.join().unwrap()).sum();
    assert!(held > 0, "no reader ever got in");
    assert_eq!(raised, TOP, "the floor stopped moving");
    Arc::try_unwrap(db).ok().unwrap().close().unwrap();
}

/// The floor is durable the moment `set_discard_seq` returns, through either
/// catalog path — the full manifest rewrite and the edit log — and the
/// catalog that carries it names a last commit the directory really holds.
#[test]
fn the_floor_survives_a_crash_and_a_clean_close() {
    let _forks = forking();
    for (unified, edit_log) in [(false, false), (false, true), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        let label = format!("unified={unified} edit_log={edit_log}");
        run_crash(&path, "floor", unified, edit_log);
        let on_disk = catalog(&path);
        assert_eq!(on_disk.discard_seq, 15, "{label}");
        assert_eq!(on_disk.last_managed_commit, 20, "{label}");
        if edit_log {
            // Nothing rewrote the snapshot after the edit: the floor is
            // there only as op 15 in the live log, and recovery replays it.
            let log = std::fs::read(ondadb::manifest_edit::edit_log_path(&path)).unwrap();
            let (records, _) = ondadb::manifest_edit::decode_records(&log).unwrap();
            let floors: Vec<_> = records
                .iter()
                .flat_map(|r| r.edit.ops.iter())
                .filter_map(|op| match op {
                    ondadb::manifest_edit::Op::SetManagedState {
                        discard_seq,
                        last_managed_commit,
                    } => Some((*discard_seq, *last_managed_commit)),
                    _ => None,
                })
                .collect();
            assert_eq!(floors, vec![(Some(15), Some(20))], "{label}");
            let snapshot =
                ondadb::manifest::Manifest::load(format!("{path}/MANIFEST")).unwrap();
            assert_eq!(snapshot.discard_seq, 0, "{label}: the snapshot predates it");
        }
        {
            let db = open(&path, unified);
            let cf = db.get_column_family("c").unwrap();
            assert_eq!(db.discard_seq(), Some(15), "{label}: after a crash");
            assert_eq!(db.visible_seq(), 20, "{label}");
            assert_eq!(
                kind(db.get_at_seq(&cf, b"k", 14)),
                "history_discarded",
                "{label}"
            );
            assert_eq!(
                at(&db, &cf, b"k", 15).as_deref(),
                Some(&b"v1"[..]),
                "{label}"
            );
            assert_eq!(kind(db.set_discard_seq(14)), "sequence_rejected", "{label}");
            db.set_discard_seq(20).unwrap();
            db.close().unwrap();
        }
        let db = open(&path, unified);
        assert_eq!(db.discard_seq(), Some(20), "after a clean close");
        assert_eq!(db.visible_seq(), 20);
        db.close().unwrap();
    }
}

/// Compaction collapses versions at `min(oldest snapshot, discard floor)`:
/// with no floor nothing goes; with one, the version a reader *at* the floor
/// sees and everything above it stay, and what only a read below the floor
/// could tell apart is reclaimed.
#[test]
fn compaction_keeps_what_the_floor_still_names() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(&path_of(&dir), false);
    for (i, seq) in [10u64, 20, 30, 40].into_iter().enumerate() {
        put_at(&db, &cf, b"k", format!("v{}", i + 1).as_bytes(), seq);
        flush(&db, &cf, false);
    }
    // A key deleted above where the floor will be, and one below it.
    put_at(&db, &cf, b"late", b"l", 41);
    delete_at(&db, &cf, b"late", 42);
    flush(&db, &cf, false);

    db.compact(&cf).unwrap();
    assert_eq!(
        cf.stats().num_entries,
        6,
        "no floor: four versions of k, late's value and its tombstone"
    );
    for (seq, want) in [(10, "v1"), (20, "v2"), (30, "v3"), (40, "v4")] {
        assert_eq!(at(&db, &cf, b"k", seq).as_deref(), Some(want.as_bytes()));
    }
    assert_eq!(at(&db, &cf, b"late", 41).as_deref(), Some(&b"l"[..]));
    assert_eq!(at(&db, &cf, b"late", 42), None);

    db.set_discard_seq(25).unwrap();
    // A fifth version, so the bottom table has something to merge with.
    put_at(&db, &cf, b"k", b"v5", 50);
    flush(&db, &cf, false);
    db.compact(&cf).unwrap();

    // v2@20 is what a reader at the floor sees; v3@30 and v4@40 are shadowed
    // by v5 but above the floor. Only v1@10 could never be read again. The
    // delete of `late` at 42 is above the floor: both of its records stay.
    assert_eq!(
        cf.stats().num_entries,
        6,
        "v2..v5, late's value and tombstone"
    );
    for (seq, want) in [(25, "v2"), (29, "v2"), (30, "v3"), (40, "v4"), (50, "v5")] {
        assert_eq!(
            at(&db, &cf, b"k", seq).as_deref(),
            Some(want.as_bytes()),
            "at {seq}"
        );
    }
    assert_eq!(at(&db, &cf, b"late", 41).as_deref(), Some(&b"l"[..]));
    assert_eq!(at(&db, &cf, b"late", 42), None);
    assert_eq!(kind(db.get_at_seq(&cf, b"k", 24)), "history_discarded");

    // Raised past everything: one version of k is left, and `late` is gone
    // entirely — its tombstone has nothing left to mask.
    db.set_discard_seq(50).unwrap();
    put_at(&db, &cf, b"k", b"v6", 60);
    put_at(&db, &cf, b"late", b"again", 61);
    delete_at(&db, &cf, b"late", 62);
    flush(&db, &cf, false);
    db.compact(&cf).unwrap();
    assert_eq!(
        cf.stats().num_entries,
        4,
        "v5 (at the floor), v6, and late's second value and tombstone"
    );
    assert_eq!(at(&db, &cf, b"k", 50).as_deref(), Some(&b"v5"[..]));
    assert_eq!(at(&db, &cf, b"k", 60).as_deref(), Some(&b"v6"[..]));
    assert_eq!(at(&db, &cf, b"late", 61).as_deref(), Some(&b"again"[..]));
    assert_eq!(
        db.get(&cf, b"late").err().map(|e| e.kind()),
        Some("not_found")
    );
    db.close().unwrap();
}

/// A snapshot below the floor cannot exist, but one above it lowers nothing:
/// the floor is the lower of the two.
#[test]
fn a_live_reader_and_the_floor_bound_compaction_together() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(&path_of(&dir), false);
    for (i, seq) in [10u64, 20, 30].into_iter().enumerate() {
        put_at(&db, &cf, b"k", format!("v{}", i + 1).as_bytes(), seq);
        flush(&db, &cf, false);
    }
    db.set_discard_seq(12).unwrap();
    let reader = db.snapshot_at(25).unwrap();
    put_at(&db, &cf, b"k", b"v4", 40);
    flush(&db, &cf, false);
    db.compact(&cf).unwrap();
    // The floor (12) is below the reader (25): v1 is what the floor sees.
    assert_eq!(cf.stats().num_entries, 4);
    assert_eq!(reader.get(&cf, b"k").unwrap(), b"v2");
    assert_eq!(at(&db, &cf, b"k", 12).as_deref(), Some(&b"v1"[..]));
    drop(reader);
    db.close().unwrap();
}

/// An expired value is absent at every sequence (expiry is by the wall
/// clock), and compaction dropping it must not bring back the version it
/// shadowed — which the floor is still holding.
#[test]
fn an_expired_version_above_the_floor_keeps_masking() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(&path_of(&dir), false);
    put_at(&db, &cf, b"k", b"forever", 10);
    flush(&db, &cf, false);
    let mut t = db.begin();
    t.put(&cf, b"k", b"briefly", Duration::from_millis(30))
        .unwrap();
    t.commit_at(20).unwrap();
    flush(&db, &cf, false);
    std::thread::sleep(Duration::from_millis(60));
    assert_eq!(db.get(&cf, b"k").err().map(|e| e.kind()), Some("not_found"));
    db.compact(&cf).unwrap();
    assert_eq!(
        db.get(&cf, b"k").err().map(|e| e.kind()),
        Some("not_found"),
        "compaction dropped the expired version and resurrected the one below it"
    );
    assert_eq!(at(&db, &cf, b"k", 10).as_deref(), Some(&b"forever"[..]));
    db.close().unwrap();
}

// ----- crash and reopen ----------------------------------------------------

/// Replay re-admits every commit at the sequence the WAL recorded for it:
/// nothing is renumbered, the gaps stay gaps, and admission resumes above the
/// last one that survived — through a second crash with no clean close
/// between the two.
#[test]
fn replay_readmits_at_the_recorded_sequences() {
    let _forks = forking();
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        run_crash(&path, "replay", unified, false);
        // Reopens, checks that admission resumes at 4 000, admits 4 001 and
        // dies again.
        run_crash(&path, "replay_again", unified, false);

        let db = open(&path, unified);
        let cf = db.get_column_family("c").unwrap();
        let label = format!("unified={unified}");
        assert_eq!(db.visible_seq(), 4_001, "{label}");
        for (seq, want) in [
            (2, None),
            (3, Some(&b"v1"[..])),
            (6, Some(&b"v1"[..])),
            (7, Some(&b"v2"[..])),
            (3_999, Some(&b"v2"[..])),
            (4_000, Some(&b"v3"[..])),
        ] {
            assert_eq!(
                at(&db, &cf, b"k", seq).as_deref(),
                want,
                "{label}: k at {seq}"
            );
        }
        assert_eq!(at(&db, &cf, b"twin", 6), None, "{label}");
        assert_eq!(
            at(&db, &cf, b"twin", 7).as_deref(),
            Some(&b"t"[..]),
            "{label}"
        );
        assert_eq!(
            at(&db, &cf, b"twin", 11).as_deref(),
            Some(&b"t"[..]),
            "{label}"
        );
        assert_eq!(at(&db, &cf, b"twin", 12), None, "{label}");
        assert_eq!(at(&db, &cf, b"marker", 4_000), None, "{label}");
        assert_eq!(at(&db, &cf, b"marker", 4_001), Some(vec![0]), "{label}");

        // Admission resumes strictly above what survived.
        let mut t = db.begin();
        t.put(&cf, b"k", b"stale", Duration::ZERO).unwrap();
        assert_eq!(kind(t.commit_at(4_001)), "sequence_rejected", "{label}");
        put_at(&db, &cf, b"marker", &[1], 4_002);
        db.close().unwrap();

        let db = open(&path, unified);
        let cf = db.get_column_family("c").unwrap();
        assert_eq!(db.visible_seq(), 4_002);
        assert_eq!(at(&db, &cf, b"marker", 4_001), Some(vec![0]));
        assert_eq!(at(&db, &cf, b"marker", 4_002), Some(vec![1]));
        db.close().unwrap();
    }
}

/// With no catalog write behind them, commits come back from the WAL alone:
/// the catalog names no sequence, and the visible one is the last frame's.
#[test]
fn the_visible_sequence_is_recovered_from_the_wal_alone() {
    let _forks = forking();
    for (unified, edit_log) in [(false, false), (false, true), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        let label = format!("unified={unified} edit_log={edit_log}");
        run_crash(&path, "wal_only", unified, edit_log);
        let on_disk = catalog(&path);
        assert_eq!(on_disk.last_managed_commit, 0, "{label}");
        assert_eq!(on_disk.global_seq, 0, "{label}");
        assert!(
            on_disk.cfs.iter().all(|cf| cf.sstables.is_empty()),
            "{label}: nothing was flushed"
        );

        let db = open(&path, unified);
        let cf = db.get_column_family("c").unwrap();
        assert_eq!(db.visible_seq(), 7, "{label}");
        assert_eq!(at(&db, &cf, b"a", 2), None, "{label}");
        assert_eq!(at(&db, &cf, b"a", 3).as_deref(), Some(&b"1"[..]), "{label}");
        assert_eq!(at(&db, &cf, b"b", 6), None, "{label}");
        assert_eq!(at(&db, &cf, b"b", 7).as_deref(), Some(&b"2"[..]), "{label}");
        assert_eq!(kind(db.begin().commit_at(7)), "sequence_rejected", "{label}");
        put_at(&db, &cf, b"c", b"3", 8);
        db.close().unwrap();
    }
}

/// Every WAL file under `path`, at any depth.
fn wal_files(path: &str) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut dirs = vec![std::path::PathBuf::from(path)];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap().flatten() {
            let p = entry.path();
            let name = p.file_name().unwrap().to_string_lossy().into_owned();
            if p.is_dir() {
                dirs.push(p);
            } else if name.contains("wal-") && name.contains(".log") {
                found.push(p);
            }
        }
    }
    found.sort();
    found
}

/// A managed database writes one WAL stream per segment in every sync mode.
/// Commits are serialized, so stripes would buy nothing — and with a mode
/// that does not sync each commit, a crash could keep a later commit in one
/// stripe and lose an earlier one in another, a hole no reopen could tell
/// from a sequence the sequencer skipped.
#[test]
fn a_managed_database_writes_one_wal_stream() {
    let _forks = no_forks();
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        let (db, cf) = create(&path, unified);
        let db = Arc::new(db);
        // A committer per thread: an allocating database would give each its
        // own stripe.
        for seq in 1..=8u64 {
            let (db, cf) = (db.clone(), cf.clone());
            std::thread::spawn(move || put_at(&db, &cf, &seq.to_be_bytes(), b"v", seq))
                .join()
                .unwrap();
        }
        flush(&db, &cf, unified);
        put_at(&db, &cf, b"after a rotation", b"v", 9);
        let files = wal_files(&path);
        assert!(!files.is_empty());
        for file in &files {
            assert!(
                file.extension().is_some_and(|ext| ext == "log"),
                "unified={unified}: {} is a second stripe",
                file.display()
            );
        }
        Arc::try_unwrap(db).ok().unwrap().close().unwrap();
    }
}

/// A segment that has more than one stripe is still replayed whole: one
/// written before managed databases stopped striping, or by another writer
/// of the format. Here the frames of a crashed database are moved from each
/// segment's first stripe into its third.
#[test]
fn replay_reads_every_stripe_a_managed_segment_has() {
    let _forks = forking();
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        run_crash(&path, "wal_only", unified, false);
        let header = ondadb::format::wal_segment::HEADER_LEN as u64;
        let mut moved = 0;
        for file in wal_files(&path) {
            if std::fs::metadata(&file).unwrap().len() > header {
                let stripe = format!("{}.s2", file.display());
                std::fs::copy(&file, &stripe).unwrap();
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&file)
                    .unwrap()
                    .set_len(header)
                    .unwrap();
                moved += 1;
            }
        }
        assert_eq!(moved, 1, "unified={unified}: one segment held the commits");

        let db = open(&path, unified);
        let cf = db.get_column_family("c").unwrap();
        assert_eq!(db.visible_seq(), 7, "unified={unified}");
        assert_eq!(at(&db, &cf, b"a", 3).as_deref(), Some(&b"1"[..]));
        assert_eq!(at(&db, &cf, b"b", 7).as_deref(), Some(&b"2"[..]));
        db.close().unwrap();
        // Flushed at close, and the whole segment went with it.
        assert!(
            wal_files(&path).iter().all(|f| !f.display().to_string().ends_with(".s2")),
            "unified={unified}: {:?}",
            wal_files(&path)
        );
        let db = open(&path, unified);
        assert_eq!(db.visible_seq(), 7, "unified={unified}");
        db.close().unwrap();
    }
}

/// Under the unified layout one commit spans families at one sequence, and
/// replay brings all of it back or none.
#[test]
fn a_unified_commit_spans_families_at_one_sequence() {
    let _forks = forking();
    let dir = tempfile::tempdir().unwrap();
    let path = path_of(&dir);
    run_crash(&path, "families", true, false);
    let db = open(&path, true);
    let a = db.get_column_family("a").unwrap();
    let b = db.get_column_family("b").unwrap();
    assert_eq!(db.visible_seq(), 9);
    assert_eq!(at(&db, &a, b"k", 8), None);
    assert_eq!(at(&db, &b, b"k", 8), None);
    assert_eq!(at(&db, &a, b"k", 9).as_deref(), Some(&b"in a"[..]));
    assert_eq!(at(&db, &b, b"k", 9).as_deref(), Some(&b"in b"[..]));
    db.close().unwrap();
}

/// The per-family layout has no atomic commit across families, managed or
/// not; the refusal consumes nothing.
#[test]
fn a_per_family_commit_across_families_is_refused() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let db = open(&path_of(&dir), false);
    let a = db
        .create_column_family("a", ColumnFamilyConfig::default())
        .unwrap();
    let b = db
        .create_column_family("b", ColumnFamilyConfig::default())
        .unwrap();
    let mut t = db.begin();
    t.put(&a, b"k", b"1", Duration::ZERO).unwrap();
    t.put(&b, b"k", b"2", Duration::ZERO).unwrap();
    assert_eq!(kind(t.commit_at(5)), "invalid_args");
    assert_eq!(db.visible_seq(), 0);
    put_at(&db, &a, b"k", b"1", 5);
    db.close().unwrap();
}

/// The catalog records how far admission got when the floor moves, so a
/// floor is never above what a reopen calls visible — even when the commit
/// that carried the visible sequence there wrote no record. Without a catalog
/// write, an empty commit's advance is in memory only, and its sequence may
/// be admitted again.
#[test]
fn the_last_admitted_commit_rides_with_the_floor() {
    let _forks = forking();
    for (unified, edit_log) in [(false, false), (false, true), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        let label = format!("unified={unified} edit_log={edit_log}");
        run_crash(&path, "empty_recorded", unified, edit_log);
        assert_eq!(catalog(&path).last_managed_commit, 9, "{label}");
        {
            let db = open(&path, unified);
            let cf = db.get_column_family("c").unwrap();
            assert_eq!(
                db.visible_seq(),
                9,
                "{label}: the catalog remembered the empty commit"
            );
            assert_eq!(db.discard_seq(), Some(9), "{label}");
            assert_eq!(at(&db, &cf, b"k", 9).as_deref(), Some(&b"v"[..]), "{label}");
            let mut t = db.begin();
            t.put(&cf, b"k", b"w", Duration::ZERO).unwrap();
            assert_eq!(kind(t.commit_at(9)), "sequence_rejected", "{label}");
            db.close().unwrap();
        }
        run_crash(&path, "empty_lost", unified, edit_log);
        let db = open(&path, unified);
        let cf = db.get_column_family("c").unwrap();
        // 10 is the last commit that wrote a record; nothing recorded 15.
        assert_eq!(db.visible_seq(), 10, "{label}");
        assert_eq!(db.discard_seq(), Some(9), "{label}");
        assert_eq!(at(&db, &cf, b"k", 10).as_deref(), Some(&b"w"[..]), "{label}");
        // The lost empty commit's sequence is free again.
        put_at(&db, &cf, b"k", b"x", 15);
        db.close().unwrap();
    }
}

// ----- what the catalog may claim ------------------------------------------

/// A catalog write never records a commit whose WAL frame is not durable:
/// before the snapshot (or the floor's edit) that carries the last admitted
/// commit is written, every WAL stream is flushed and fsynced. Here the two
/// newest commits sit in the WAL's user-space buffer when the catalog is
/// written and the process dies right after; without the sync the catalog
/// would vouch for sequence 7 over a log that ends at 5.
#[test]
fn the_catalog_never_names_a_commit_the_wal_does_not_hold() {
    let _forks = forking();
    for scenario in ["buffered_snapshot", "buffered_floor"] {
        for (unified, edit_log) in [(false, false), (false, true), (true, false), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let path = path_of(&dir);
            let label = format!("{scenario} unified={unified} edit_log={edit_log}");
            run_crash(&path, scenario, unified, edit_log);
            assert_eq!(catalog(&path).last_managed_commit, 7, "{label}");
            let (db, cf) = reopen_buffered(&path, unified);
            assert_eq!(db.visible_seq(), 7, "{label}");
            for seq in 1..=7u8 {
                let key = if seq <= 5 {
                    vec![b'k', seq]
                } else {
                    format!("k{seq}").into_bytes()
                };
                assert!(
                    at(&db, &cf, &key, 7).is_some(),
                    "{label}: the commit at {seq} is below the visible sequence and gone"
                );
            }
            db.close().unwrap();
        }
    }
}

/// An unsynced tail is lost whole, and the catalog does not remember it: a
/// catalog write that had no reason to sync the WAL records only what an
/// earlier sync covered. The lost commit's sequence is admitted again.
#[test]
fn a_lost_wal_tail_is_not_in_the_catalog() {
    let _forks = forking();
    for (unified, edit_log) in [(false, false), (false, true), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        let label = format!("unified={unified} edit_log={edit_log}");
        run_crash(&path, "buffered_tail", unified, edit_log);
        let on_disk = catalog(&path);
        assert!(
            on_disk.last_managed_commit <= 5 && on_disk.global_seq <= 5,
            "{label}: the catalog names {} / {}, and the log ends at 5",
            on_disk.last_managed_commit,
            on_disk.global_seq
        );
        let (db, cf) = reopen_buffered(&path, unified);
        assert_eq!(db.visible_seq(), 5, "{label}");
        assert_eq!(at(&db, &cf, b"k6", 5), None, "{label}");
        assert!(db.get_column_family("other").is_some(), "{label}");
        put_at(&db, &cf, b"k6", b"again", 6);
        assert_eq!(at(&db, &cf, b"k6", 6).as_deref(), Some(&b"again"[..]));
        db.close().unwrap();
    }
}

/// A commit that failed after admission is skipped in this process — the
/// next admission must exceed it — but it is not a commit: no catalog write
/// may record its sequence, on a clean close, on a drop, or on a handle that
/// has fail-stopped. A reopen finds the last commit that returned `Ok`.
#[test]
fn a_failed_commit_is_never_recorded_as_admitted() {
    let _forks = no_forks();
    for (edit_log, ending) in [
        (false, "close"),
        (true, "close"),
        (false, "drop"),
        (true, "drop"),
        (false, "poisoned"),
        (true, "poisoned"),
        (false, "resumed"),
        (true, "resumed"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        let label = format!("edit_log={edit_log} ending={ending}");
        {
            let (db, cf) = create(&path, true);
            if edit_log {
                db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
            }
            put_at(&db, &cf, b"k", b"v5", 5);
            // The WAL fails underneath the next commit: admitted, not applied.
            db.close_unified_wal_for_tests();
            let mut t = db.begin();
            t.put(&cf, b"k", b"never", Duration::ZERO).unwrap();
            assert_eq!(kind(t.commit_at(7)), "invalid_db", "{label}");
            assert_eq!(db.visible_seq(), 7, "{label}: 7 is skipped");
            assert_eq!(at(&db, &cf, b"k", 7).as_deref(), Some(&b"v5"[..]), "{label}");
            assert_eq!(kind(db.begin().commit_at(7)), "sequence_rejected", "{label}");
            // A floor names a commit, and neither 6 nor 7 is one.
            assert_eq!(kind(db.set_discard_seq(7)), "sequence_rejected", "{label}");
            assert_eq!(kind(db.set_discard_seq(6)), "sequence_rejected", "{label}");
            db.set_discard_seq(5).unwrap();
            assert_eq!(db.stats().managed_commits, 1, "{label}");
            match ending {
                "close" => db.close().unwrap(),
                "drop" => drop(db),
                "poisoned" => {
                    db.fail_stop_for_tests("after the failed commit");
                    drop(db);
                }
                "resumed" => {
                    // A working WAL again: admission resumes above the skip.
                    db.rotate_unified_for_tests();
                    put_at(&db, &cf, b"k", b"v9", 9);
                    db.close().unwrap();
                }
                other => unreachable!("{other}"),
            }
        }
        let want = if ending == "resumed" { 9 } else { 5 };
        assert_eq!(catalog(&path).last_managed_commit, want, "{label}");
        let db = open(&path, true);
        let cf = db.get_column_family("c").unwrap();
        assert_eq!(db.visible_seq(), want, "{label}");
        assert_eq!(db.discard_seq(), Some(5), "{label}");
        assert_eq!(at(&db, &cf, b"k", 5).as_deref(), Some(&b"v5"[..]), "{label}");
        if ending == "resumed" {
            assert_eq!(at(&db, &cf, b"k", 7).as_deref(), Some(&b"v5"[..]), "{label}");
            assert_eq!(at(&db, &cf, b"k", 9).as_deref(), Some(&b"v9"[..]), "{label}");
        } else {
            // Nothing was applied at 7, so the sequencer may use it.
            put_at(&db, &cf, b"k", b"v7", 7);
        }
        db.close().unwrap();
    }
}

// ----- overlapping range deletes in one commit -------------------------------

/// One point write of the overlap history: `(key, sequence)`; the value is
/// `v<sequence>`.
const OVERLAP_PUTS: &[(&[u8], u64)] = &[
    (b"0", 10), (b"a", 10), (b"c", 10), (b"g", 10), (b"j", 10),
    (b"m", 10), (b"q", 10), (b"y", 10), (b"z", 10),
    (b"c", 20), (b"j", 20), (b"q", 20),
    (b"h", 40), (b"j", 40),
    (b"A", 45), (b"C", 45), (b"D", 45), (b"F", 45), (b"L", 45), (b"M", 45),
    (b"D", 55),
];

/// The range deletes, `(start, end, sequence)`: two that overlap at 30, and
/// at 50 one span twice with a third nested in it.
const OVERLAP_SPANS: &[(&[u8], &[u8], u64)] = &[
    (b"a", b"m", 30), (b"g", b"z", 30),
    (b"A", b"M", 50), (b"A", b"M", 50), (b"C", b"F", 50),
];

/// Write the overlap history, every commit at its own sequence and each
/// group of range deletes in **one** commit. The data below the first spans
/// is flushed first, so they start out in a memtable over a table.
fn write_overlap(db: &DB, cf: &Arc<ColumnFamily>, unified: bool) {
    db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
    let mut seqs: Vec<u64> = OVERLAP_PUTS.iter().map(|p| p.1).collect();
    seqs.extend(OVERLAP_SPANS.iter().map(|s| s.2));
    seqs.sort_unstable();
    seqs.dedup();
    for seq in seqs {
        let mut t = db.begin();
        for (key, _) in OVERLAP_PUTS.iter().filter(|p| p.1 == seq) {
            t.put(cf, key, format!("v{seq}").as_bytes(), Duration::ZERO).unwrap();
        }
        for (start, end, _) in OVERLAP_SPANS.iter().filter(|s| s.2 == seq) {
            t.delete_range(cf, start, end).unwrap();
        }
        t.commit_at(seq).unwrap();
        if seq == 20 {
            flush(db, cf, unified);
        }
    }
}

/// What a reader at `seq` sees of `key`: its newest put at or below `seq`,
/// unless a span at or below `seq` and above that put covers it.
fn overlap_model(key: &[u8], seq: u64) -> Option<Vec<u8>> {
    let put = OVERLAP_PUTS
        .iter()
        .filter(|p| p.0 == key && p.1 <= seq)
        .map(|p| p.1)
        .max()?;
    let covered = OVERLAP_SPANS
        .iter()
        .any(|&(start, end, at)| at <= seq && at > put && start <= key && key < end);
    (!covered).then(|| format!("v{put}").into_bytes())
}

/// Every read path at every sequence from `from` up, against the model:
/// point reads, one batch, and a scan in each direction.
fn check_overlap(db: &DB, cf: &Arc<ColumnFamily>, from: u64, when: &str) {
    let mut keys: Vec<&[u8]> = OVERLAP_PUTS.iter().map(|p| p.0).collect();
    keys.sort_unstable();
    keys.dedup();
    for seq in [9, 10, 29, 30, 39, 40, 49, 50, 54, 55] {
        if seq < from {
            continue;
        }
        let want: Vec<(Vec<u8>, Vec<u8>)> = keys
            .iter()
            .filter_map(|k| overlap_model(k, seq).map(|v| (k.to_vec(), v)))
            .collect();
        for key in &keys {
            assert_eq!(at(db, cf, key, seq), overlap_model(key, seq), "{when}: point {key:?} at {seq}");
        }
        let snap = db.snapshot_at(seq).unwrap();
        let batch: Vec<Option<Vec<u8>>> = snap
            .multi_get(cf, &keys)
            .into_iter()
            .map(|r| match r {
                Ok(v) => Some(v),
                Err(e) if e.kind() == "not_found" => None,
                Err(e) => panic!("{when}: batch at {seq}: {e}"),
            })
            .collect();
        let model: Vec<Option<Vec<u8>>> = keys.iter().map(|k| overlap_model(k, seq)).collect();
        assert_eq!(batch, model, "{when}: batch at {seq}");

        let mut forward = Vec::new();
        let mut it = snap.new_iterator(cf);
        it.seek_to_first();
        while it.valid() {
            forward.push((it.key().to_vec(), it.value().to_vec()));
            it.next();
        }
        assert!(it.err().is_none(), "{when}: scan at {seq}: {:?}", it.err());
        assert_eq!(forward, want, "{when}: forward scan at {seq}");

        let mut backward = Vec::new();
        let mut it = snap.new_iterator(cf);
        it.seek_to_last();
        while it.valid() {
            backward.push((it.key().to_vec(), it.value().to_vec()));
            it.prev();
        }
        assert!(it.err().is_none(), "{when}: reverse scan at {seq}: {:?}", it.err());
        backward.reverse();
        assert_eq!(backward, want, "{when}: reverse scan at {seq}");
    }
}

/// Two range deletes of one managed commit may overlap. Both carry the
/// commit's one sequence, which is no conflict — unlike two point records for
/// one key, two tombstones at one sequence over the same keys say the same
/// thing — and the union is deleted at that sequence: in the memtable, in a
/// flushed table, after compaction with the history kept and with it
/// discarded, after a clean reopen, and after a crash that leaves only the
/// WAL frame. The same span twice, and one nested in another, are no
/// different. (Outside managed mode the case cannot arise: every record of
/// a commit has a sequence of its own.)
#[test]
fn overlapping_range_deletes_in_one_commit_delete_their_union() {
    let _forks = forking();
    for unified in [false, true] {
        let label = |when: &str| format!("unified={unified} {when}");
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        let (db, cf) = create(&path, unified);
        write_overlap(&db, &cf, unified);
        // The model itself: the union is gone at 30, its edges are not.
        assert_eq!(overlap_model(b"j", 29).as_deref(), Some(&b"v20"[..]));
        for key in [&b"a"[..], b"c", b"g", b"j", b"m", b"q", b"y"] {
            assert_eq!(overlap_model(key, 30), None, "{key:?}");
        }
        assert_eq!(overlap_model(b"0", 30).as_deref(), Some(&b"v10"[..]));
        assert_eq!(overlap_model(b"z", 30).as_deref(), Some(&b"v10"[..]));
        assert_eq!(overlap_model(b"M", 50).as_deref(), Some(&b"v45"[..]));

        check_overlap(&db, &cf, 0, &label("memtable"));
        flush(&db, &cf, unified);
        check_overlap(&db, &cf, 0, &label("flushed"));
        db.compact(&cf).unwrap();
        check_overlap(&db, &cf, 0, &label("compacted, history kept"));
        db.close().unwrap();

        let db = open(&path, unified);
        let cf = db.get_column_family("c").unwrap();
        check_overlap(&db, &cf, 0, &label("reopened"));
        // With the history below the spans given up, compaction may drop
        // what they cover and then the spans themselves.
        db.set_discard_seq(50).unwrap();
        db.compact(&cf).unwrap();
        check_overlap(&db, &cf, 50, &label("compacted, history discarded"));
        db.close().unwrap();
        let db = open(&path, unified);
        let cf = db.get_column_family("c").unwrap();
        check_overlap(&db, &cf, 50, &label("reopened after the discard"));
        db.close().unwrap();

        // A crash with the spans in the log only: replay re-admits both at
        // their one sequence.
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        run_crash(&path, "overlap", unified, false);
        let db = open(&path, unified);
        let cf = db.get_column_family("c").unwrap();
        assert_eq!(db.visible_seq(), 55, "{}", label("crashed"));
        check_overlap(&db, &cf, 0, &label("crashed"));
        flush(&db, &cf, unified);
        check_overlap(&db, &cf, 0, &label("crashed, flushed"));
        db.compact(&cf).unwrap();
        check_overlap(&db, &cf, 0, &label("crashed, compacted"));
        db.close().unwrap();
    }
}

// ----- open modes ----------------------------------------------------------

/// The mode is chosen when the database is created empty, recorded in the
/// catalog, and every later open must ask for what the catalog says.
#[test]
fn the_open_mode_must_match_the_catalog() {
    let _forks = no_forks();
    for unified in [false, true] {
        // A database with history cannot become managed.
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        {
            let mut opts = Options::new(&path);
            opts.unified_memtable = unified;
            let db = DB::open(opts).unwrap();
            let cf = db
                .create_column_family("c", ColumnFamilyConfig::default())
                .unwrap();
            db.put(&cf, b"k", b"v", Duration::ZERO).unwrap();
            db.close().unwrap();
        }
        assert_eq!(kind(DB::open(options(&path, unified))), "invalid_args");
        // ...and the refusal changed nothing.
        {
            let mut opts = Options::new(&path);
            opts.unified_memtable = unified;
            let db = DB::open(opts).unwrap();
            assert_eq!(db.format_capabilities() & CAP_MANAGED_MODE, 0);
            let cf = db.get_column_family("c").unwrap();
            assert_eq!(db.get(&cf, b"k").unwrap(), b"v");
            db.close().unwrap();
        }

        // A managed database cannot be opened as an allocating one.
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        {
            let (db, cf) = create(&path, unified);
            put_at(&db, &cf, b"k", b"v", 4);
            db.close().unwrap();
        }
        let mut plain = Options::new(&path);
        plain.unified_memtable = unified;
        assert_eq!(kind(DB::open(plain.clone())), "invalid_args");
        plain.read_only = true;
        assert_eq!(kind(DB::open(plain)), "invalid_args");
        let db = open(&path, unified);
        assert_eq!(db.visible_seq(), 4);
        db.close().unwrap();
    }
}

/// An existing database that never held anything is still "being created".
#[test]
fn an_empty_database_may_become_managed() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let path = path_of(&dir);
    DB::open(Options::new(&path)).unwrap().close().unwrap();
    // Not through a read-only handle, which could not record the choice.
    let mut read_only = options(&path, false);
    read_only.read_only = true;
    assert_eq!(kind(DB::open(read_only)), "invalid_args");

    let (db, cf) = create(&path, false);
    put_at(&db, &cf, b"k", b"v", 2);
    db.close().unwrap();
    let catalog = ondadb::manifest_edit::recover_catalog(&path).unwrap();
    assert_ne!(catalog.caps & CAP_MANAGED_MODE, 0);
}

/// A read-only handle on a managed database reads at any retained sequence
/// and moves nothing.
#[test]
fn a_read_only_handle_reads_history_and_moves_nothing() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let path = path_of(&dir);
    {
        let (db, cf) = create(&path, false);
        put_at(&db, &cf, b"k", b"v1", 10);
        put_at(&db, &cf, b"k", b"v2", 20);
        db.set_discard_seq(10).unwrap();
        db.close().unwrap();
    }
    let mut opts = options(&path, false);
    opts.read_only = true;
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("c").unwrap();
    assert_eq!(db.visible_seq(), 20);
    assert_eq!(db.discard_seq(), Some(10));
    assert_eq!(at(&db, &cf, b"k", 10).as_deref(), Some(&b"v1"[..]));
    assert_eq!(at(&db, &cf, b"k", 20).as_deref(), Some(&b"v2"[..]));
    assert_eq!(kind(db.get_at_seq(&cf, b"k", 9)), "history_discarded");
    assert_eq!(kind(db.set_discard_seq(15)), "readonly");
    let mut t = db.begin();
    assert_eq!(kind(t.commit_at(21)), "readonly");
    drop(db);
}

/// The migration to the unified layout reopens the database in the old
/// layout and flushes it; a managed database is created in the layout it
/// keeps.
#[test]
fn managed_mode_and_layout_migration_do_not_combine() {
    let _forks = no_forks();
    let dir = tempfile::tempdir().unwrap();
    let mut opts = options(&path_of(&dir), true);
    opts.migrate_to_unified = true;
    assert_eq!(kind(DB::open(opts)), "invalid_args");
}

// ----- copies --------------------------------------------------------------

/// A checkpoint and a backup are the same database: managed, with the floor
/// and the admission point they were taken at.
#[test]
fn a_copy_carries_the_mode_the_floor_and_the_sequence() {
    let _forks = no_forks();
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        let checkpoint = dir.path().join("checkpoint").to_str().unwrap().to_string();
        let backup = dir.path().join("backup").to_str().unwrap().to_string();
        {
            let (db, cf) = create(&path, unified);
            put_at(&db, &cf, b"k", b"v1", 10);
            put_at(&db, &cf, b"k", b"v2", 20);
            db.set_discard_seq(10).unwrap();
            db.checkpoint(&checkpoint).unwrap();
            db.backup(&backup).unwrap();
            put_at(&db, &cf, b"k", b"v3", 30);
            db.close().unwrap();
        }
        for copy in [&checkpoint, &backup] {
            let mut plain = Options::new(copy);
            plain.unified_memtable = unified;
            assert_eq!(
                kind(DB::open(plain)),
                "invalid_args",
                "a copy stays managed"
            );

            let db = open(copy, unified);
            let cf = db.get_column_family("c").unwrap();
            assert_eq!(db.visible_seq(), 20, "{copy}");
            assert_eq!(db.discard_seq(), Some(10), "{copy}");
            assert_eq!(at(&db, &cf, b"k", 10).as_deref(), Some(&b"v1"[..]));
            assert_eq!(at(&db, &cf, b"k", 20).as_deref(), Some(&b"v2"[..]));
            assert_eq!(kind(db.get_at_seq(&cf, b"k", 9)), "history_discarded");
            let mut t = db.begin();
            t.put(&cf, b"k", b"x", Duration::ZERO).unwrap();
            assert_eq!(kind(t.commit_at(20)), "sequence_rejected");
            put_at(&db, &cf, b"k", b"copy", 21);
            db.close().unwrap();
        }
    }
}

/// A copy names the last commit it holds, whatever the source's catalog could
/// say at that moment. The source here never syncs its log, so its own
/// catalog still names an older commit when the copy is cut; the copy holds
/// every commit up to the cut in synced tables — an empty one included, which
/// no table records — and nothing made after it.
#[test]
fn a_copy_names_the_last_commit_of_its_cut() {
    let _forks = no_forks();
    for unified in [false, true] {
        for edit_log in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = path_of(&dir);
            let copies = [
                dir.path().join("checkpoint").to_str().unwrap().to_string(),
                dir.path().join("backup").to_str().unwrap().to_string(),
            ];
            {
                let (db, cf) = create_buffered(&path, unified, edit_log);
                put_at(&db, &cf, b"k", b"v1", 10);
                put_at(&db, &cf, b"k", b"v2", 20);
                db.begin().commit_at(25).unwrap();
                db.checkpoint(&copies[0]).unwrap();
                put_at(&db, &cf, b"k", b"v3", 30);
                db.begin().commit_at(35).unwrap();
                db.backup(&copies[1]).unwrap();
                put_at(&db, &cf, b"k", b"v4", 40);
                db.close().unwrap();
            }
            for (copy, last, value) in [(&copies[0], 25, &b"v2"[..]), (&copies[1], 35, &b"v3"[..])] {
                let what = format!("unified {unified}, edit log {edit_log}, {copy}");
                let cat = catalog(copy);
                assert_eq!(cat.last_managed_commit, last, "{what}");
                assert_eq!(cat.global_seq, last, "{what}");
                let (db, cf) = reopen_buffered(copy, unified);
                assert_eq!(db.visible_seq(), last, "{what}");
                assert_eq!(at(&db, &cf, b"k", last).as_deref(), Some(value), "{what}");
                let mut t = db.begin();
                t.put(&cf, b"k", b"x", Duration::ZERO).unwrap();
                assert_eq!(kind(t.commit_at(last)), "sequence_rejected", "{what}");
                put_at(&db, &cf, b"k", b"copy", last + 1);
                db.close().unwrap();
            }
        }
    }
}

/// An unsynced table is a commit the catalog names and a power failure takes
/// back, which is the one thing a managed catalog never does.
#[test]
fn a_managed_database_refuses_unsynced_tables() {
    let _forks = no_forks();
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = options(&path_of(&dir), unified);
        opts.sst_sync_follows_wal = true;
        assert_eq!(kind(DB::open(opts)), "invalid_args");
        // And on a database that exists.
        let (db, _cf) = create(&path_of(&dir), unified);
        db.close().unwrap();
        let mut opts = options(&path_of(&dir), unified);
        opts.sst_sync_follows_wal = true;
        assert_eq!(kind(DB::open(opts)), "invalid_args");
    }
}

/// A table says nothing about the floor its history was collapsed under, so
/// a part may only bring in history this database has itself declared
/// unreadable: every sequence in it at or below the discard floor. Anything
/// else could answer a read between the two floors from a collapsed chain,
/// with no `HistoryDiscarded` to say so.
#[test]
fn a_part_is_attached_only_below_the_floor() {
    let _forks = no_forks();
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    // A database whose floor is 50: `k` had two versions below it, and
    // compaction kept the one a reader at the floor sees.
    let part = {
        let (db, cf) = create(&path_of(&source), false);
        put_at(&db, &cf, b"k", b"v1", 20);
        flush(&db, &cf, false);
        put_at(&db, &cf, b"k", b"v2", 40);
        flush(&db, &cf, false);
        put_at(&db, &cf, b"other", b"o", 50);
        flush(&db, &cf, false);
        db.set_discard_seq(50).unwrap();
        db.compact(&cf).unwrap();
        assert_eq!(cf.stats().num_entries, 2, "v1 is reclaimed");
        db.close().unwrap();
        format!(
            "{}/{}",
            path_of(&source),
            ondadb::format::cf_dir_name("c")
        )
    };

    let (db, cf) = create(&path_of(&target), false);
    put_at(&db, &cf, b"mine", b"m", 10);
    put_at(&db, &cf, b"mine", b"n", 70);
    db.set_discard_seq(10).unwrap();
    // 30 is readable here, and the part cannot answer it: `k` was `v1` then.
    assert_eq!(kind(db.attach_part(&cf, &part)), "managed_mode");
    assert_eq!(at(&db, &cf, b"k", 30), None, "nothing was attached");
    assert_eq!(at(&db, &cf, b"k", 70), None);
    let tables: usize = cf.stats().levels.iter().map(|level| level.0).sum();
    assert_eq!(tables, 0, "and no table is left behind");

    // Past everything the part holds, a collapsed chain and a whole one read
    // the same.
    db.set_discard_seq(60).unwrap();
    db.attach_part(&cf, &part).unwrap();
    assert_eq!(at(&db, &cf, b"k", 60).as_deref(), Some(&b"v2"[..]));
    assert_eq!(at(&db, &cf, b"other", 70).as_deref(), Some(&b"o"[..]));
    assert_eq!(kind(db.get_at_seq(&cf, b"k", 30)), "history_discarded");
    db.close().unwrap();
}

