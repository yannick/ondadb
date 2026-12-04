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
//!   * the open-mode table.
//!
//! The byte layouts are pinned in `tests/epoch1_managed_corpus.rs`, the rules
//! where the mode meets another feature in `tests/composition.rs`.

use std::sync::Arc;
use std::time::Duration;

use ondadb::format::{CAP_MANAGED_MODE, CAP_MANIFEST_EDITS, CAP_RANGE_DELETES};
use ondadb::{ColumnFamily, ColumnFamilyConfig, IsolationLevel, Options, DB};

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

/// End the process as a crash would: the WAL is synced, then nothing more
/// reaches the disk — not the final flush, not a catalog write.
fn crash(db: DB) {
    db.sync_wal().unwrap();
    db.fail_stop_for_tests("simulated crash");
    drop(db);
}

fn path_of(dir: &tempfile::TempDir) -> String {
    dir.path().to_str().unwrap().to_string()
}

// ----- admission -----------------------------------------------------------

/// Sequences are admitted strictly increasing; the ones skipped are gaps for
/// good, and the visible sequence passes them in one step.
#[test]
fn admission_is_strictly_increasing_and_closes_gaps() {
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

/// The floor is durable the moment `set_discard_seq` returns, through either
/// catalog path — the full manifest rewrite and the edit log.
#[test]
fn the_floor_survives_a_crash_and_a_clean_close() {
    for (unified, edit_log) in [(false, false), (false, true), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        {
            let (db, cf) = create(&path, unified);
            if edit_log {
                db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
            }
            put_at(&db, &cf, b"k", b"v1", 10);
            put_at(&db, &cf, b"k", b"v2", 20);
            db.set_discard_seq(15).unwrap();
            crash(db);
        }
        {
            let db = open(&path, unified);
            let cf = db.get_column_family("c").unwrap();
            let label = format!("unified={unified} edit_log={edit_log}");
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
/// last one that survived.
#[test]
fn replay_readmits_at_the_recorded_sequences() {
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        {
            let (db, cf) = create(&path, unified);
            put_at(&db, &cf, b"k", b"v1", 3);
            let mut t = db.begin();
            t.put(&cf, b"k", b"v2", Duration::ZERO).unwrap();
            t.put(&cf, b"twin", b"t", Duration::ZERO).unwrap();
            t.commit_at(7).unwrap();
            // One commit flushed, the rest only in the log.
            flush(&db, &cf, unified);
            delete_at(&db, &cf, b"twin", 12);
            put_at(&db, &cf, b"k", b"v3", 4_000);
            crash(db);
        }
        for round in 0..2 {
            let db = open(&path, unified);
            let cf = db.get_column_family("c").unwrap();
            let label = format!("unified={unified} round={round}");
            assert_eq!(db.visible_seq(), 4_000 + round, "{label}");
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

            // Admission resumes strictly above what survived.
            let visible = db.visible_seq();
            let mut t = db.begin();
            t.put(&cf, b"k", b"stale", Duration::ZERO).unwrap();
            assert_eq!(kind(t.commit_at(visible)), "sequence_rejected", "{label}");
            put_at(&db, &cf, b"marker", &[round as u8], visible + 1);
            if round == 0 {
                crash(db);
            } else {
                db.close().unwrap();
            }
        }
        let db = open(&path, unified);
        let cf = db.get_column_family("c").unwrap();
        assert_eq!(db.visible_seq(), 4_002);
        assert_eq!(at(&db, &cf, b"marker", 4_001), Some(vec![0]));
        assert_eq!(at(&db, &cf, b"marker", 4_002), Some(vec![1]));
        db.close().unwrap();
    }
}

/// Under the unified layout one commit spans families at one sequence, and
/// replay brings all of it back or none.
#[test]
fn a_unified_commit_spans_families_at_one_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let path = path_of(&dir);
    {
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
        assert_eq!(db.visible_seq(), 9);
        crash(db);
    }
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

/// The catalog records how far admission got whenever it is written, so a
/// floor is never above what a reopen calls visible — even when the commit
/// that carried the visible sequence there wrote no record. Without a catalog
/// write, an empty commit's advance is in memory only, and its sequence may
/// be admitted again.
#[test]
fn the_last_admitted_commit_rides_with_the_floor() {
    for (unified, edit_log) in [(false, false), (false, true), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(&dir);
        let label = format!("unified={unified} edit_log={edit_log}");
        {
            let (db, cf) = create(&path, unified);
            if edit_log {
                db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
            }
            put_at(&db, &cf, b"k", b"v", 5);
            db.begin().commit_at(9).unwrap(); // empty
            db.set_discard_seq(9).unwrap();
            crash(db);
        }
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
            put_at(&db, &cf, b"k", b"w", 10);
            // An empty commit with no catalog write behind it.
            db.begin().commit_at(15).unwrap();
            assert_eq!(db.visible_seq(), 15);
            crash(db);
        }
        let db = open(&path, unified);
        // 10 is the last commit that wrote a record. 15 survives only if a
        // catalog write happened to follow it (the flush of what the reopen
        // replayed runs in the background).
        let visible = db.visible_seq();
        assert!(visible == 10 || visible == 15, "{label}: {visible}");
        assert_eq!(db.discard_seq(), Some(9), "{label}");
        db.close().unwrap();
    }
}

// ----- open modes ----------------------------------------------------------

/// The mode is chosen when the database is created empty, recorded in the
/// catalog, and every later open must ask for what the catalog says.
#[test]
fn the_open_mode_must_match_the_catalog() {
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
