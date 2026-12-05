//! Cross-feature composition: merge operators (1.1) against range tombstones
//! (1.2) and prepared transactions (3.2).
//!
//! Each feature's own test file exercises it alone. These are the rules that
//! only exist where two of them meet, and that no single feature's author was
//! in a position to write:
//!
//!   * a range delete is, for one key, a **deleted base at its sequence** —
//!     operands above the span fold onto nothing, operands at or below it and
//!     the base under them are masked;
//!   * a merge operand is a one-key write, so a **prepare frame carries it**
//!     exactly as it carries a put; a range delete, with two keys and no value,
//!     still cannot be prepared.
//!   * **managed sequence mode** changes what a commit is — one sequence the
//!     caller chose, for every record — and each feature above has to say
//!     what that does to it: a chain and a span read back at every admitted
//!     sequence; a commit holds one record per key; a prepare and a
//!     pessimistic lock, which both need sequences the engine picks, are
//!     refused.
//!
//! The three read paths (point, batch and both scan directions) must agree on
//! every one of them, before and after a flush and a compaction, because each
//! resolves a chain with different code.

use std::sync::Arc;
use std::time::Duration;

use ondadb::format::CAP_RANGE_DELETES;
use ondadb::{ColumnFamily, ColumnFamilyConfig, IsolationLevel, MergeOperator, Options, DB};

/// Appends operands to the base, `|`-separated; a missing base renders as the
/// empty string, so "masked base" and "no base" are the same observable and a
/// dropped operand shows up as a missing field rather than a silent zero.
#[derive(Debug)]
struct Concat;

impl MergeOperator for Concat {
    fn name(&self) -> &str {
        "test.concat.v1"
    }
    fn full_merge(
        &self,
        _key: &[u8],
        existing: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> Result<Vec<u8>, String> {
        let mut out = String::from_utf8(existing.unwrap_or(b"").to_vec())
            .map_err(|e| format!("base is not utf-8: {e}"))?;
        for operand in operands {
            out.push('|');
            out.push_str(&String::from_utf8(operand.to_vec()).map_err(|e| e.to_string())?);
        }
        Ok(out.into_bytes())
    }
}

fn open_merge_ranged(dir: &std::path::Path) -> (DB, Arc<ColumnFamily>) {
    let mut opts = Options::new(dir.to_str().unwrap());
    opts.merge_fns = vec![Arc::new(Concat)];
    let db = DB::open(opts).unwrap();
    let cf = db
        .create_column_family(
            "m",
            ColumnFamilyConfig {
                merge_operator_name: Some(Concat.name().to_string()),
                ..ColumnFamilyConfig::default()
            },
        )
        .unwrap();
    db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
    (db, cf)
}

/// What every read path says about `key`, as `Option<Vec<u8>>`. They must
/// agree; the assertion is here rather than at each call site so a divergence
/// names itself.
fn read_all(db: &DB, cf: &Arc<ColumnFamily>, key: &[u8]) -> Option<Vec<u8>> {
    let point = db.get(cf, key).ok();
    let batch = db.multi_get(cf, &[key]).pop().unwrap().ok();
    assert_eq!(point, batch, "point and batch reads disagree on {key:?}");

    for backward in [false, true] {
        let t = db.begin();
        let mut it = t.new_iterator(cf);
        let mut found = None;
        if backward {
            it.seek_to_last();
            while it.valid() {
                if it.key() == key {
                    found = Some(it.value().to_vec());
                }
                it.prev();
            }
        } else {
            it.seek_to_first();
            while it.valid() {
                if it.key() == key {
                    found = Some(it.value().to_vec());
                }
                it.next();
            }
        }
        assert!(it.err().is_none(), "{:?}", it.err());
        assert_eq!(
            found, point,
            "scan (backward={backward}) disagrees with the point read on {key:?}"
        );
    }
    point
}

/// Operands written *after* a span are above it: the span masks the base they
/// would otherwise have folded onto, and nothing else.
#[test]
fn operands_above_a_span_fold_onto_no_base() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open_merge_ranged(dir.path());
    db.put(&cf, b"k", b"base", Duration::ZERO).unwrap();
    db.merge(&cf, b"k", b"old").unwrap();
    db.delete_range(&cf, b"k", b"l").unwrap();
    db.merge(&cf, b"k", b"new1").unwrap();
    db.merge(&cf, b"k", b"new2").unwrap();

    // `base` and `old` are both at or below the span; only the two operands
    // above it survive, folded onto an absent base.
    assert_eq!(read_all(&db, &cf, b"k").as_deref(), Some(&b"|new1|new2"[..]));
    db.flush_memtable(&cf).unwrap();
    assert_eq!(
        read_all(&db, &cf, b"k").as_deref(),
        Some(&b"|new1|new2"[..]),
        "the answer must not change when the chain and the fragment move to an SSTable"
    );
    db.compact(&cf).unwrap();
    assert_eq!(
        read_all(&db, &cf, b"k").as_deref(),
        Some(&b"|new1|new2"[..]),
        "nor when compaction folds and re-fragments them"
    );
    db.close().unwrap();
}

/// A span above the whole chain hides it, exactly as a point tombstone would.
#[test]
fn a_span_above_the_chain_hides_it() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open_merge_ranged(dir.path());
    db.put(&cf, b"k", b"base", Duration::ZERO).unwrap();
    db.merge(&cf, b"k", b"a").unwrap();
    db.merge(&cf, b"k", b"b").unwrap();
    db.delete_range(&cf, b"k", b"l").unwrap();

    assert_eq!(read_all(&db, &cf, b"k"), None);
    db.flush_memtable(&cf).unwrap();
    assert_eq!(read_all(&db, &cf, b"k"), None);
    db.compact(&cf).unwrap();
    assert_eq!(
        read_all(&db, &cf, b"k"),
        None,
        "compaction must not resurrect a masked chain"
    );
    db.close().unwrap();
}

/// A chain with no base at all under a span that predates it: the span changes
/// nothing, because there was nothing for it to mask.
#[test]
fn a_span_below_a_baseless_chain_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open_merge_ranged(dir.path());
    db.delete_range(&cf, b"k", b"l").unwrap();
    db.merge(&cf, b"k", b"a").unwrap();
    db.merge(&cf, b"k", b"b").unwrap();

    assert_eq!(read_all(&db, &cf, b"k").as_deref(), Some(&b"|a|b"[..]));
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    assert_eq!(read_all(&db, &cf, b"k").as_deref(), Some(&b"|a|b"[..]));
    db.close().unwrap();
}

/// The span covers a *range*, so a key beside the chain is untouched and the
/// scan still surfaces exactly the surviving keys in order.
#[test]
fn a_span_masks_only_the_keys_it_covers() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open_merge_ranged(dir.path());
    for key in [&b"a"[..], b"m", b"z"] {
        db.put(&cf, key, b"base", Duration::ZERO).unwrap();
        db.merge(&cf, key, b"1").unwrap();
    }
    db.delete_range(&cf, b"b", b"n").unwrap();
    db.merge(&cf, b"m", b"2").unwrap();

    assert_eq!(read_all(&db, &cf, b"a").as_deref(), Some(&b"base|1"[..]));
    assert_eq!(read_all(&db, &cf, b"m").as_deref(), Some(&b"|2"[..]));
    assert_eq!(read_all(&db, &cf, b"z").as_deref(), Some(&b"base|1"[..]));

    let t = db.begin();
    let mut it = t.new_iterator(&cf);
    it.seek_to_first();
    let mut keys = Vec::new();
    while it.valid() {
        keys.push(it.key().to_vec());
        it.next();
    }
    assert!(it.err().is_none(), "{:?}", it.err());
    assert_eq!(keys, vec![b"a".to_vec(), b"m".to_vec(), b"z".to_vec()]);
    db.close().unwrap();
}

/// Fully masked keys disappear from the scan rather than surfacing as an empty
/// fold — the case that a `merged` group without a sequence of its own would
/// get wrong in the opposite direction.
#[test]
fn a_fully_masked_chain_is_absent_from_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open_merge_ranged(dir.path());
    db.put(&cf, b"a", b"keep", Duration::ZERO).unwrap();
    db.put(&cf, b"m", b"base", Duration::ZERO).unwrap();
    db.merge(&cf, b"m", b"1").unwrap();
    db.delete_range(&cf, b"b", b"n").unwrap();

    for stage in ["memtable", "flushed", "compacted"] {
        let t = db.begin();
        let mut it = t.new_iterator(&cf);
        it.seek_to_first();
        let mut keys = Vec::new();
        while it.valid() {
            keys.push(it.key().to_vec());
            it.next();
        }
        assert!(it.err().is_none(), "{:?}", it.err());
        assert_eq!(keys, vec![b"a".to_vec()], "at stage {stage}");
        drop(it);
        drop(t);
        match stage {
            "memtable" => db.flush_memtable(&cf).unwrap(),
            "flushed" => db.compact(&cf).unwrap(),
            _ => {}
        }
    }
    db.close().unwrap();
}

// ---------------------------------------------------------------------------
// 1.1 composed with 3.2: a prepared transaction holding a merge operand
// ---------------------------------------------------------------------------

/// A merge operand is a one-key, one-value write, so a prepare frame carries it
/// exactly as it carries a put. Nothing else in the tree covers this pair, and
/// getting it wrong is not a wrong answer but an **unreadable WAL**: the writer
/// would emit kind 4 inside a control frame that replay refuses as corruption.
#[test]
fn a_prepared_merge_operand_survives_a_crash_and_commits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let id = [7u8; 16];
    {
        let mut opts = Options::new(&path);
        opts.unified_memtable = true;
        opts.merge_fns = vec![Arc::new(Concat)];
        let db = DB::open(opts).unwrap();
        db.enable_format_capabilities(
            ondadb::format::CAP_TXN_DECISIONS | CAP_RANGE_DELETES,
        )
        .unwrap();
        let cf = db
            .create_column_family(
                "m",
                ColumnFamilyConfig {
                    merge_operator_name: Some(Concat.name().to_string()),
                    ..ColumnFamilyConfig::default()
                },
            )
            .unwrap();
        db.put(&cf, b"k", b"base", Duration::ZERO).unwrap();
        let mut t = db.begin();
        t.merge(&cf, b"k", b"prepared").unwrap();
        t.prepare(&id).unwrap();
        // Uncommitted: the operand must not be visible yet.
        assert_eq!(db.get(&cf, b"k").unwrap(), b"base");
        drop(db); // crash
    }

    let mut opts = Options::new(&path);
    opts.unified_memtable = true;
    opts.merge_fns = vec![Arc::new(Concat)];
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("m").unwrap();
    assert_eq!(
        db.list_prepared().len(),
        1,
        "the reservation must survive the crash"
    );
    assert_eq!(db.get(&cf, b"k").unwrap(), b"base");
    db.commit_prepared(&id).unwrap();
    assert_eq!(
        db.get(&cf, b"k").unwrap(),
        b"base|prepared",
        "the recovered operand must fold, not land as a plain put"
    );
    db.close().unwrap();
}

/// A range delete still cannot be prepared: two keys and no value have no shape
/// in the frame, and the refusal is at the API rather than at replay.
#[test]
fn a_prepared_range_delete_is_still_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.unified_memtable = true;
    let db = DB::open(opts).unwrap();
    db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS | CAP_RANGE_DELETES)
        .unwrap();
    let cf = db
        .create_column_family("d", ColumnFamilyConfig::default())
        .unwrap();
    let mut t = db.begin();
    t.delete_range(&cf, b"a", b"z").unwrap();
    let err = t.prepare(&[9u8; 16]).expect_err("a range cannot be prepared");
    assert_eq!(err.kind(), "invalid_args", "{err}");
    db.close().unwrap();
}

// ---------------------------------------------------------------------------
// 3.3 composed with 3.2: in-memory locks become durable reservations
// ---------------------------------------------------------------------------

/// A pessimistic database with 2PC enabled, and one column family.
fn open_pessimistic_2pc(dir: &std::path::Path) -> (DB, Arc<ColumnFamily>) {
    let mut opts = Options::new(dir.to_str().unwrap());
    opts.unified_memtable = true;
    let db = DB::open(opts).unwrap();
    db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
        .unwrap();
    let cf = db
        .create_column_family("d", ColumnFamilyConfig::default())
        .unwrap();
    (db, cf)
}

/// At `prepare`, a point lock (3.3) becomes a reservation (3.2) on the same
/// `(cf.id(), key)` — and every waiter is woken with `Conflict` rather than
/// granted a lock whose commit is guaranteed to fail against the reservation
/// it cannot see. The reservation is the authority from that instant.
#[test]
fn waiter_on_prepared_owner_sees_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open_pessimistic_2pc(dir.path());
    let db = Arc::new(db);
    db.put(&cf, b"k", b"v0", Duration::ZERO).unwrap();

    // The waiter's transaction is begun first, so wait-die lets it wait; the
    // holder takes the lock before the waiter asks. Both pinned by barriers.
    let begun = Arc::new(std::sync::Barrier::new(2));
    let held = Arc::new(std::sync::Barrier::new(2));
    let waiter = {
        let (db, cf) = (db.clone(), cf.clone());
        let (begun, held) = (begun.clone(), held.clone());
        std::thread::spawn(move || {
            let mut t = db.begin_pessimistic();
            begun.wait();
            held.wait();
            let err = t.get_for_update(&cf, b"k").unwrap_err();
            assert_eq!(err.kind(), "conflict", "{err}");
            t.rollback().unwrap();
        })
    };
    begun.wait();
    let mut holder = db.begin_pessimistic();
    holder.put(&cf, b"k", b"prepared", Duration::ZERO).unwrap();
    held.wait();
    while db.txn_lock_waiters_for_tests(&cf, b"k") == 0 {
        std::thread::yield_now();
    }
    holder.prepare(&[11u8; 16]).unwrap();
    waiter.join().unwrap();
    assert!(
        db.txn_locks_idle_for_tests(),
        "the prepare handed its keys to the registry"
    );
    db.abort_prepared(&[11u8; 16]).unwrap();
    Arc::try_unwrap(db).unwrap().close().unwrap();
}

/// After recovery only the **reservation** exists: in-memory locks are
/// volatile. A new pessimistic transaction takes the lock (nothing holds it)
/// and its commit is refused against the recovered reservation until a
/// coordinator resolves the prepare — so a waiter never hangs on a crashed
/// owner, it is simply told no.
#[test]
fn recovered_reservation_reblocks_lock_waiters() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let id = [12u8; 16];
    {
        let (db, cf) = open_pessimistic_2pc(dir.path());
        let mut t = db.begin_pessimistic();
        t.put(&cf, b"k", b"prepared", Duration::ZERO).unwrap();
        t.prepare(&id).unwrap();
        drop(db); // crash
    }
    let mut opts = Options::new(&path);
    opts.unified_memtable = true;
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("d").unwrap();
    assert_eq!(db.list_prepared().len(), 1);

    let mut t = db.begin_pessimistic();
    // The lock is free — nothing survived the crash to hold it.
    t.put(&cf, b"k", b"other", Duration::ZERO).unwrap();
    let err = t.commit().unwrap_err();
    assert_eq!(
        err.kind(),
        "conflict",
        "the recovered reservation must refuse the commit: {err}"
    );
    db.abort_prepared(&id).unwrap();
    db.close().unwrap();
}

/// The coordinator commits: the reservation clears, and the next pessimistic
/// transaction commits without `Conflict` — after its refresh, which is what
/// carries its snapshot over the sequences `commit_prepared` just assigned.
#[test]
fn commit_prepared_unblocks_pessimistic_waiter() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open_pessimistic_2pc(dir.path());
    db.put(&cf, b"k", b"v0", Duration::ZERO).unwrap();
    let mut t = db.begin_pessimistic();
    t.put(&cf, b"k", b"prepared", Duration::ZERO).unwrap();
    t.prepare(&[13u8; 16]).unwrap();
    db.commit_prepared(&[13u8; 16]).unwrap();

    let mut next = db.begin_pessimistic();
    assert_eq!(next.get_for_update(&cf, b"k").unwrap(), b"prepared");
    next.put(&cf, b"k", b"after", Duration::ZERO).unwrap();
    next.commit().expect("the reservation is gone");
    assert_eq!(db.get(&cf, b"k").unwrap(), b"after");
    db.close().unwrap();
}

/// The coordinator aborts: same unblocking, and the aborted writeset is not
/// visible — the next transaction reads what was there before the prepare.
#[test]
fn abort_prepared_unblocks_pessimistic_waiter() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open_pessimistic_2pc(dir.path());
    db.put(&cf, b"k", b"v0", Duration::ZERO).unwrap();
    let mut t = db.begin_pessimistic();
    t.put(&cf, b"k", b"prepared", Duration::ZERO).unwrap();
    t.prepare(&[14u8; 16]).unwrap();
    db.abort_prepared(&[14u8; 16]).unwrap();

    let mut next = db.begin_pessimistic();
    assert_eq!(
        next.get_for_update(&cf, b"k").unwrap(),
        b"v0",
        "an aborted writeset is not visible"
    );
    next.put(&cf, b"k", b"after", Duration::ZERO).unwrap();
    next.commit().expect("the reservation is gone");
    db.close().unwrap();
}

// ---------------------------------------------------------------------------
// 3.3 composed with 1.1 and 1.2: what a pessimistic transaction locks
// ---------------------------------------------------------------------------

/// A **merge** operand takes the key's lock, because in this engine a merge is
/// a write for conflict purposes: `validate_write_conflicts` walks the write
/// order without looking at kinds, so an unlocked merge on a hot key would
/// abort at commit exactly as an unlocked put would. Exempting it would hand
/// the caller a pessimistic transaction that still loses the race it opted in
/// to avoid.
#[test]
fn a_pessimistic_merge_takes_the_keys_lock() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open_merge_ranged(dir.path());
    db.put(&cf, b"k", b"base", Duration::ZERO).unwrap();

    let mut older = db.begin_pessimistic();
    let mut younger = db.begin_pessimistic();
    older.merge(&cf, b"k", b"op").unwrap();
    let err = younger
        .get_for_update(&cf, b"k")
        .expect_err("a merged key is a locked key");
    assert_eq!(err.kind(), "conflict", "{err}");
    // ...and so is the reverse: a merge onto a key someone else holds.
    let err = younger.merge(&cf, b"k", b"other").unwrap_err();
    assert_eq!(err.kind(), "conflict", "{err}");
    younger.rollback().unwrap();
    older.commit().unwrap();
    assert_eq!(db.get(&cf, b"k").unwrap(), b"base|op");
    db.close().unwrap();
}

/// A **range delete** takes no lock, even in a pessimistic transaction. What it
/// would need is a lock on the *interval*, and span locks are v2; a point lock
/// on the start bound would protect one key while reading as if it protected
/// the span. So for its span a pessimistic transaction is an ordinary
/// optimistic writer, and the span index decides its conflicts at commit
/// exactly as it always has.
#[test]
fn a_pessimistic_range_delete_takes_no_point_lock() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open_merge_ranged(dir.path());
    db.put(&cf, b"b", b"v", Duration::ZERO).unwrap();

    let mut older = db.begin_pessimistic();
    let mut younger = db.begin_pessimistic();
    older.delete_range(&cf, b"a", b"z").unwrap();
    assert!(
        db.txn_locks_idle_for_tests(),
        "a range delete must not take a point lock"
    );
    // Neither the start bound nor a covered key is locked.
    younger.get_for_update(&cf, b"a").unwrap_err();
    assert_eq!(younger.get_for_update(&cf, b"b").unwrap(), b"v");
    younger.rollback().unwrap();
    older.commit().unwrap();
    db.close().unwrap();
}

/// Prepared transactions × merge operators: a WAL generation a prepare pins is
/// replayed whole on every open, records an earlier flush already made durable
/// included. A put replayed over its own flushed copy is the same version
/// twice, but a merge operand must still count once — or every open of a
/// database with an undecided prepare appends the flushed operands again.
#[test]
fn pinned_generation_replay_counts_a_flushed_operand_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let open = || {
        let mut opts = Options::new(&path);
        opts.unified_memtable = true;
        opts.merge_fns = vec![Arc::new(Concat)];
        DB::open(opts).unwrap()
    };
    {
        let db = open();
        db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
            .unwrap();
        let m = db
            .create_column_family(
                "m",
                ColumnFamilyConfig {
                    merge_operator_name: Some(Concat.name().to_string()),
                    ..ColumnFamilyConfig::default()
                },
            )
            .unwrap();
        db.put(&m, b"k", b"base", Duration::ZERO).unwrap();
        db.merge(&m, b"k", b"x").unwrap();
        // Undecided: it pins this generation past the flush below.
        let mut t = db.begin();
        t.put(&m, b"held", b"v", Duration::ZERO).unwrap();
        t.prepare(&[7; 16]).unwrap();
        db.rotate_unified_for_tests();
        while db.pending_flushes_for_tests() > 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        db.merge(&m, b"k", b"y").unwrap();
        db.sync_wal().unwrap();
        drop(db);
    }
    for round in 0..2 {
        let db = open();
        let m = db.get_column_family("m").unwrap();
        assert_eq!(db.get(&m, b"k").unwrap(), b"base|x|y", "open {round}");
        let txn = db.begin();
        let mut it = txn.new_iterator(&m);
        it.seek_to_first();
        assert!(it.valid());
        assert_eq!((it.key(), it.value()), (&b"k"[..], &b"base|x|y"[..]), "open {round}");
        drop(it);
        drop(txn);
        drop(db);
    }
    // The replayed memtable flushed again: two tables hold the operand at one
    // sequence, and compaction must fold it in once.
    let db = open();
    let m = db.get_column_family("m").unwrap();
    db.rotate_unified_for_tests();
    while db.pending_flushes_for_tests() > 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(db.get(&m, b"k").unwrap(), b"base|x|y", "two tables");
    db.compact(&m).unwrap();
    assert_eq!(db.get(&m, b"k").unwrap(), b"base|x|y", "compacted");
    db.abort_prepared(&[7; 16]).unwrap();
    db.close().unwrap();
    let db = open();
    let m = db.get_column_family("m").unwrap();
    assert_eq!(db.get(&m, b"k").unwrap(), b"base|x|y", "after the abort");
    db.close().unwrap();
}

/// The same replay, with the chain compacted before the reopen: compaction
/// folds `base|x` into one put at `x`'s sequence, so the replayed operand `x`
/// meets a put copy of itself. One sequence is one version whatever the copy's
/// kind — the put must not become the operand's base, or a forward scan reads
/// `base|x|x` while a point read and a reverse scan read `base|x`.
#[test]
fn pinned_generation_replay_never_bases_an_operand_on_its_folded_copy() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let open = || {
        let mut opts = Options::new(&path);
        opts.unified_memtable = true;
        opts.merge_fns = vec![Arc::new(Concat)];
        DB::open(opts).unwrap()
    };
    {
        let db = open();
        db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
            .unwrap();
        let m = db
            .create_column_family(
                "m",
                ColumnFamilyConfig {
                    merge_operator_name: Some(Concat.name().to_string()),
                    ..ColumnFamilyConfig::default()
                },
            )
            .unwrap();
        db.put(&m, b"j", b"base", Duration::ZERO).unwrap();
        db.merge(&m, b"j", b"x").unwrap();
        db.merge(&m, b"k", b"a").unwrap();
        db.merge(&m, b"k", b"b").unwrap();
        let mut t = db.begin();
        t.put(&m, b"held", b"v", Duration::ZERO).unwrap();
        t.prepare(&[7; 16]).unwrap();
        db.rotate_unified_for_tests();
        while db.pending_flushes_for_tests() > 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        db.compact(&m).unwrap();
        db.sync_wal().unwrap();
        drop(db);
    }
    let want: [(&[u8], &[u8]); 2] = [(b"j", b"base|x"), (b"k", b"|a|b")];
    let check = |db: &DB, stage: &str| {
        let m = db.get_column_family("m").unwrap();
        for (k, v) in want {
            assert_eq!(db.get(&m, k).unwrap(), v, "{stage}: get");
        }
        let txn = db.begin();
        let mut it = txn.new_iterator(&m);
        it.seek_to_first();
        for (k, v) in want {
            assert!(it.valid(), "{stage}: forward");
            assert_eq!((it.key(), it.value()), (k, v), "{stage}: forward");
            it.next();
        }
        it.seek_to_last();
        for (k, v) in want.iter().rev() {
            assert!(it.valid(), "{stage}: reverse");
            assert_eq!((it.key(), it.value()), (*k, *v), "{stage}: reverse");
            it.prev();
        }
    };
    let db = open();
    check(&db, "open");
    let m = db.get_column_family("m").unwrap();
    db.rotate_unified_for_tests();
    while db.pending_flushes_for_tests() > 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    check(&db, "two tables");
    db.compact(&m).unwrap();
    check(&db, "compacted");
    db.abort_prepared(&[7; 16]).unwrap();
    db.close().unwrap();
}

/// Flush the shared memtable and wait for it (unified layout).
fn flush_unified(db: &DB) {
    db.rotate_unified_for_tests();
    while db.pending_flushes_for_tests() > 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn open_unified(path: &str) -> DB {
    let mut opts = Options::new(path);
    opts.unified_memtable = true;
    opts.merge_fns = vec![Arc::new(Concat)];
    DB::open(opts).unwrap()
}

/// The replay floor (`CAP_WAL_FLOOR`). A prepare keeps its generation on disk
/// past that generation's flush; replaying it whole put the flushed put back,
/// and once compaction had dropped it together with the later tombstone —
/// whose generation was unlinked — nothing deleted it any more.
#[test]
fn pinned_generation_replay_never_resurrects_a_compacted_delete() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    {
        let db = open_unified(&path);
        db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS).unwrap();
        assert_ne!(db.format_capabilities() & ondadb::format::CAP_WAL_FLOOR, 0, "implied");
        let c = db.create_column_family("c", ColumnFamilyConfig::default()).unwrap();
        db.put(&c, b"k", b"old", Duration::ZERO).unwrap();
        let mut t = db.begin();
        t.put(&c, b"held", b"v", Duration::ZERO).unwrap();
        t.prepare(&[7; 16]).unwrap();
        flush_unified(&db); // flushed, but the prepare keeps it on disk
        db.delete(&c, b"k").unwrap();
        flush_unified(&db); // flushed and unlinked
        db.compact(&c).unwrap(); // the put and its tombstone are dropped
        assert!(db.get(&c, b"k").is_err(), "before the reopen");
        db.sync_wal().unwrap();
        drop(db);
    }
    let floor = ondadb::manifest_edit::recover_catalog(&path).unwrap().wal_floor;
    assert!(floor >= 2, "two flushes raised the floor past the pinned generation: {floor}");
    for round in 0..2 {
        let db = open_unified(&path);
        let c = db.get_column_family("c").unwrap();
        assert!(db.get(&c, b"k").is_err(), "open {round}: the deleted key came back");
        let txn = db.begin();
        let mut it = txn.new_iterator(&c);
        it.seek_to_first();
        assert!(!it.valid(), "open {round}: a scan shows the deleted key");
        drop(it);
        drop(txn);
        assert_eq!(db.list_prepared().len(), 1, "open {round}: the prepare is still recovered");
        drop(db);
    }
    let db = open_unified(&path);
    db.commit_prepared(&[7; 16]).unwrap();
    let c = db.get_column_family("c").unwrap();
    assert_eq!(db.get(&c, b"held").unwrap(), b"v");
    assert!(db.get(&c, b"k").is_err());
    db.close().unwrap();
}

/// The same with a merge chain: the base and an operand sat in the pinned
/// generation, a delete above them in an unlinked one, and compaction dropped
/// all three. A whole replay brought the chain back as `base|x`.
#[test]
fn pinned_generation_replay_never_resurrects_a_compacted_operand() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    {
        let db = open_unified(&path);
        db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS).unwrap();
        let m = db
            .create_column_family(
                "m",
                ColumnFamilyConfig {
                    merge_operator_name: Some(Concat.name().to_string()),
                    ..ColumnFamilyConfig::default()
                },
            )
            .unwrap();
        db.put(&m, b"k", b"base", Duration::ZERO).unwrap();
        db.merge(&m, b"k", b"x").unwrap();
        let mut t = db.begin();
        t.put(&m, b"held", b"v", Duration::ZERO).unwrap();
        t.prepare(&[8; 16]).unwrap();
        flush_unified(&db);
        db.delete(&m, b"k").unwrap();
        flush_unified(&db);
        db.compact(&m).unwrap();
        assert!(db.get(&m, b"k").is_err());
        db.sync_wal().unwrap();
        drop(db);
    }
    let db = open_unified(&path);
    let m = db.get_column_family("m").unwrap();
    let got = db.get(&m, b"k");
    assert!(got.is_err(), "the flushed chain came back: {got:?}");
    db.abort_prepared(&[8; 16]).unwrap();
    db.close().unwrap();
}

/// A committed prepare whose decision lies in a flushed generation that
/// another prepare keeps: its records are in a table, so a reopen must not
/// install them again — here, over a delete compaction has since dropped
/// together with them.
#[test]
fn a_commit_decision_below_the_floor_installs_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    {
        let db = open_unified(&path);
        db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS).unwrap();
        let c = db.create_column_family("c", ColumnFamilyConfig::default()).unwrap();
        let mut keep = db.begin();
        keep.put(&c, b"held", b"v", Duration::ZERO).unwrap();
        keep.prepare(&[1; 16]).unwrap();
        let mut t = db.begin();
        t.put(&c, b"k", b"committed", Duration::ZERO).unwrap();
        t.prepare(&[2; 16]).unwrap();
        db.commit_prepared(&[2; 16]).unwrap();
        flush_unified(&db); // the decision's generation, kept by [1; 16]
        db.delete(&c, b"k").unwrap();
        flush_unified(&db);
        db.compact(&c).unwrap();
        assert!(db.get(&c, b"k").is_err());
        db.sync_wal().unwrap();
        drop(db);
    }
    let db = open_unified(&path);
    let c = db.get_column_family("c").unwrap();
    assert!(db.get(&c, b"k").is_err(), "the committed prepare was installed again");
    assert_eq!(db.list_prepared().len(), 1);
    db.abort_prepared(&[1; 16]).unwrap();
    db.close().unwrap();
}

/// Above the floor nothing changes: a crash before the flush still replays
/// the committed prepare and the ordinary writes of the unflushed generation.
#[test]
fn generations_above_the_floor_replay_whole() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    {
        let db = open_unified(&path);
        db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS).unwrap();
        let c = db.create_column_family("c", ColumnFamilyConfig::default()).unwrap();
        db.put(&c, b"a", b"1", Duration::ZERO).unwrap();
        flush_unified(&db);
        db.put(&c, b"b", b"2", Duration::ZERO).unwrap();
        let mut t = db.begin();
        t.put(&c, b"p", b"3", Duration::ZERO).unwrap();
        t.prepare(&[3; 16]).unwrap();
        db.commit_prepared(&[3; 16]).unwrap();
        db.sync_wal().unwrap();
        drop(db);
    }
    let db = open_unified(&path);
    let c = db.get_column_family("c").unwrap();
    for (k, v) in [(&b"a"[..], &b"1"[..]), (b"b", b"2"), (b"p", b"3")] {
        assert_eq!(db.get(&c, k).unwrap(), v);
    }
    db.close().unwrap();
}

/// A crash: `drop` alone is a close, whose final flush would put the WAL's
/// contents in a table. Poisoned, that flush makes nothing durable — no table
/// in the catalog, no floor, no unlinked segment — so the next open has only
/// replay to go on, as after a real crash.
fn crash(db: DB) {
    db.fail_stop_for_tests("simulated crash");
    drop(db);
}

/// An open appends at the floor or above, never below it: a directory can
/// hold a floor and no segment at all (every generation flushed and unlinked
/// by a clean close, or a checkpoint, which copies the catalog but no WAL).
/// Restarting the numbering at 0 there put the next writes below the floor,
/// and a crash then dropped them at replay as already flushed.
#[test]
fn an_open_never_appends_below_the_floor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    {
        let db = open_unified(&path);
        db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS).unwrap();
        let c = db.create_column_family("c", ColumnFamilyConfig::default()).unwrap();
        for i in 0..3u8 {
            db.put(&c, &[b'f', i], b"v", Duration::ZERO).unwrap();
            flush_unified(&db);
        }
        db.close().unwrap();
    }
    let floor = ondadb::manifest_edit::recover_catalog(&path).unwrap().wal_floor;
    assert!(floor > 0, "the flushes raised the floor");
    for round in 0..2u8 {
        {
            let db = open_unified(&path);
            let c = db.get_column_family("c").unwrap();
            db.put(&c, &[b'k', round], b"after", Duration::ZERO).unwrap();
            db.sync_wal().unwrap();
            crash(db);
        }
        let db = open_unified(&path);
        let c = db.get_column_family("c").unwrap();
        for r in 0..=round {
            assert_eq!(
                db.get(&c, &[b'k', r]).unwrap(),
                b"after",
                "round {round}: a write after a reopen fell below the floor {floor}"
            );
        }
        db.close().unwrap();
    }
}

/// The copy case: a checkpoint carries the catalog, floor included, and no
/// WAL segment, so its first open finds no generation to continue from.
#[test]
fn a_checkpoint_appends_at_its_floor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let copy = dir.path().join("copy").to_str().unwrap().to_string();
    {
        let db = open_unified(&path);
        db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS).unwrap();
        let c = db.create_column_family("c", ColumnFamilyConfig::default()).unwrap();
        for i in 0..3u8 {
            db.put(&c, &[b'f', i], b"v", Duration::ZERO).unwrap();
            flush_unified(&db);
        }
        db.checkpoint(&copy).unwrap();
        db.close().unwrap();
    }
    let floor = ondadb::manifest_edit::recover_catalog(&copy).unwrap().wal_floor;
    assert!(floor > 0, "the checkpoint carries the floor");
    {
        let db = open_unified(&copy);
        let c = db.get_column_family("c").unwrap();
        db.put(&c, b"k", b"after", Duration::ZERO).unwrap();
        db.sync_wal().unwrap();
        crash(db);
    }
    let db = open_unified(&copy);
    let c = db.get_column_family("c").unwrap();
    assert_eq!(db.get(&c, b"k").unwrap(), b"after", "the write fell below the floor {floor}");
    assert_eq!(db.get(&c, &[b'f', 2]).unwrap(), b"v");
    db.close().unwrap();
}

// ---------------------------------------------------------------------------
// Managed sequence mode composed with everything else
// ---------------------------------------------------------------------------

/// A managed, range-enabled database with one merge family. `unified` picks
/// the WAL layout.
fn open_managed(path: &str, unified: bool) -> DB {
    let mut opts = Options::new(path);
    opts.managed_mode = true;
    opts.unified_memtable = unified;
    opts.merge_fns = vec![Arc::new(Concat)];
    DB::open(opts).unwrap()
}

fn create_managed(path: &str, unified: bool) -> (DB, Arc<ColumnFamily>) {
    let db = open_managed(path, unified);
    let cf = db
        .create_column_family(
            "m",
            ColumnFamilyConfig {
                merge_operator_name: Some(Concat.name().to_string()),
                ..ColumnFamilyConfig::default()
            },
        )
        .unwrap();
    db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
    (db, cf)
}

/// One write, admitted at `seq`.
fn admit(db: &DB, seq: u64, write: impl FnOnce(&mut ondadb::Txn)) {
    let mut t = db.begin();
    write(&mut t);
    t.commit_at(seq).unwrap();
}

/// `key` at `seq`, by the point read and by a scan of a handle at `seq`; the
/// two resolve a chain with different code and must agree.
fn read_at(db: &DB, cf: &Arc<ColumnFamily>, key: &[u8], seq: u64) -> Option<String> {
    let point = match db.get_at_seq(cf, key, seq) {
        Ok(v) => Some(String::from_utf8(v).unwrap()),
        Err(e) if e.kind() == "not_found" => None,
        Err(e) => panic!("{key:?} at {seq}: {e}"),
    };
    let snapshot = db.snapshot_at(seq).unwrap();
    let mut it = snapshot.new_iterator(cf);
    it.seek_to_first();
    let mut scanned = None;
    while it.valid() {
        if it.key() == key {
            scanned = Some(String::from_utf8(it.value().to_vec()).unwrap());
        }
        it.next();
    }
    assert!(it.err().is_none(), "{:?}", it.err());
    assert_eq!(scanned, point, "scan and point read disagree on {key:?} at {seq}");
    point
}

fn flush_managed(db: &DB, cf: &Arc<ColumnFamily>, unified: bool) {
    if unified {
        flush_unified(db);
    } else {
        db.flush_memtable(cf).unwrap();
    }
}

/// Managed mode × merge operands × range deletes. Every sequence the caller
/// admitted is a point in history it can read back: the chain as it stood,
/// the span as a deleted base at *its* sequence, and the operands above it
/// folding onto nothing — from the memtable, from tables, after a compaction
/// that may collapse nothing (no floor), and after a crash.
#[test]
fn managed_history_reads_a_chain_and_a_span_at_every_sequence() {
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let (db, cf) = create_managed(&path, unified);
        admit(&db, 10, |t| t.put(&cf, b"k", b"base", Duration::ZERO).unwrap());
        admit(&db, 20, |t| t.merge(&cf, b"k", b"a").unwrap());
        admit(&db, 30, |t| t.delete_range(&cf, b"k", b"l").unwrap());
        admit(&db, 40, |t| t.merge(&cf, b"k", b"b").unwrap());
        admit(&db, 50, |t| t.merge(&cf, b"k", b"c").unwrap());

        let check = |db: &DB, cf: &Arc<ColumnFamily>, when: &str| {
            for (seq, want) in [
                (9, None),
                (10, Some("base")),
                (20, Some("base|a")),
                (29, Some("base|a")),
                (30, None),
                (39, None),
                (40, Some("|b")),
                (50, Some("|b|c")),
            ] {
                assert_eq!(
                    read_at(db, cf, b"k", seq).as_deref(),
                    want,
                    "unified={unified} {when}: k at {seq}"
                );
            }
        };
        check(&db, &cf, "memtable");
        flush_managed(&db, &cf, unified);
        check(&db, &cf, "flushed");
        db.compact(&cf).unwrap();
        check(&db, &cf, "compacted, no floor");

        admit(&db, 60, |t| t.merge(&cf, b"k", b"d").unwrap());
        db.sync_wal().unwrap();
        crash(db);
        let db = open_managed(&path, unified);
        let cf = db.get_column_family("m").unwrap();
        check(&db, &cf, "reopened");
        assert_eq!(read_at(&db, &cf, b"k", 60).as_deref(), Some("|b|c|d"));

        // With the floor above the span, the chain below it is collapsed —
        // and what is at or above the floor reads exactly as before.
        db.set_discard_seq(45).unwrap();
        admit(&db, 70, |t| t.merge(&cf, b"k", b"e").unwrap());
        flush_managed(&db, &cf, unified);
        db.compact(&cf).unwrap();
        for (seq, want) in [(45, "|b"), (50, "|b|c"), (60, "|b|c|d"), (70, "|b|c|d|e")] {
            assert_eq!(read_at(&db, &cf, b"k", seq).as_deref(), Some(want), "at {seq}");
        }
        assert_eq!(
            db.get_at_seq(&cf, b"k", 44).unwrap_err().kind(),
            "history_discarded"
        );
        db.close().unwrap();
    }
}

/// A managed commit has one sequence, and a key's chain needs one per record:
/// two operands for one key (or an operand after a write to it) would be two
/// versions with no order between them. Refused, consuming nothing; the same
/// operands across two commits are an ordinary chain.
#[test]
fn a_managed_commit_holds_one_record_per_key() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create_managed(dir.path().to_str().unwrap(), true);
    admit(&db, 1, |t| t.put(&cf, b"k", b"base", Duration::ZERO).unwrap());

    let mut t = db.begin();
    t.merge(&cf, b"k", b"a").unwrap();
    t.merge(&cf, b"k", b"b").unwrap();
    assert_eq!(t.commit_at(2).unwrap_err().kind(), "sequence_rejected");
    let mut t = db.begin();
    t.put(&cf, b"k", b"new base", Duration::ZERO).unwrap();
    t.merge(&cf, b"k", b"a").unwrap();
    assert_eq!(t.commit_at(2).unwrap_err().kind(), "sequence_rejected");
    assert_eq!(db.visible_seq(), 1);

    // One operand per key is one record per key, however many keys.
    admit(&db, 2, |t| {
        t.merge(&cf, b"k", b"a").unwrap();
        t.merge(&cf, b"other", b"x").unwrap();
    });
    admit(&db, 3, |t| t.merge(&cf, b"k", b"b").unwrap());
    assert_eq!(read_at(&db, &cf, b"k", 2).as_deref(), Some("base|a"));
    assert_eq!(read_at(&db, &cf, b"k", 3).as_deref(), Some("base|a|b"));
    assert_eq!(read_at(&db, &cf, b"other", 3).as_deref(), Some("|x"));
    // The allocating single-op path is refused like every other.
    assert_eq!(db.merge(&cf, b"k", b"c").unwrap_err().kind(), "managed_mode");
    db.close().unwrap();
}

/// A point write under the transaction's own span is refused in every mode;
/// a managed commit depends on it, because the two would share a sequence
/// and nothing would order the span against the write.
#[test]
fn a_managed_commit_never_writes_under_its_own_span() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create_managed(dir.path().to_str().unwrap(), false);
    admit(&db, 1, |t| t.put(&cf, b"m", b"old", Duration::ZERO).unwrap());
    let mut t = db.begin();
    t.delete_range(&cf, b"a", b"z").unwrap();
    t.put(&cf, b"m", b"new", Duration::ZERO).unwrap();
    assert_eq!(t.commit_at(2).unwrap_err().kind(), "invalid_args");
    assert_eq!(db.visible_seq(), 1);

    // Beside the span is fine, and both land at the one sequence.
    admit(&db, 2, |t| {
        t.delete_range(&cf, b"a", b"n").unwrap();
        t.put(&cf, b"z", b"kept", Duration::ZERO).unwrap();
    });
    assert_eq!(read_at(&db, &cf, b"m", 1).as_deref(), Some("old"));
    assert_eq!(read_at(&db, &cf, b"m", 2), None);
    assert_eq!(read_at(&db, &cf, b"z", 1), None);
    assert_eq!(read_at(&db, &cf, b"z", 2).as_deref(), Some("kept"));
    db.close().unwrap();
}

/// The committed-span index is what validates a commit against range deletes,
/// and it is pruned at the oldest live reader and empty after every open. A
/// transaction begun at a sequence the index no longer reaches is validated
/// against the range tombstones themselves when it holds point writes only —
/// they are all still there above its pin — and conflicts outright when it
/// holds a range delete, which only the index could clear.
#[test]
fn a_historical_writer_below_the_span_index_is_validated_against_the_tables() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let (db, cf) = create_managed(&path, true);
    admit(&db, 10, |t| t.put(&cf, b"a", b"1", Duration::ZERO).unwrap());
    admit(&db, 20, |t| t.put(&cf, b"b", b"2", Duration::ZERO).unwrap());

    // Pinned at 20 before anything else commits: the index keeps what follows.
    let mut pinned = db.begin_at(20).unwrap();
    admit(&db, 30, |t| t.delete_range(&cf, b"x", b"y").unwrap());
    admit(&db, 40, |t| t.put(&cf, b"c", b"3", Duration::ZERO).unwrap());
    pinned.put(&cf, b"d", b"4", Duration::ZERO).unwrap();
    pinned.commit_at(41).unwrap();

    // The same writer inside the span that landed after its view: an
    // ordinary span conflict.
    let mut inside = db.begin_at(41).unwrap();
    admit(&db, 42, |t| t.delete_range(&cf, b"p", b"q").unwrap());
    inside.put(&cf, b"pp", b"x", Duration::ZERO).unwrap();
    assert_eq!(inside.commit_at(43).unwrap_err().kind(), "conflict");

    // Begun at 10 now, after the commits above pruned the index past it.
    // Nothing touched `e` since, and no range delete covers it.
    let mut stale = db.begin_at(10).unwrap();
    stale.put(&cf, b"e", b"5", Duration::ZERO).unwrap();
    stale.commit_at(43).unwrap();
    // Under a range delete that landed after its view (30, then 42).
    for key in [&b"xx"[..], b"pp"] {
        let mut covered = db.begin_at(10).unwrap();
        covered.put(&cf, key, b"late", Duration::ZERO).unwrap();
        assert_eq!(covered.commit_at(44).unwrap_err().kind(), "conflict", "{key:?}");
    }
    // Over a point written after its view: the ordinary conflict.
    let mut overwritten = db.begin_at(10).unwrap();
    overwritten.put(&cf, b"c", b"late", Duration::ZERO).unwrap();
    assert_eq!(overwritten.commit_at(44).unwrap_err().kind(), "conflict");
    // A range delete of its own: whether anything in the span changed since
    // 10 is a question only the index answers.
    let mut ranged = db.begin_at(10).unwrap();
    ranged.delete_range(&cf, b"f", b"g").unwrap();
    assert_eq!(ranged.commit_at(44).unwrap_err().kind(), "conflict");
    // A serializable reader of a key a later range delete covers.
    let mut reader = db
        .begin_at_with_isolation(10, IsolationLevel::Serializable)
        .unwrap();
    assert_eq!(reader.get(&cf, b"xz").unwrap_err().kind(), "not_found");
    reader.put(&cf, b"r", b"6", Duration::ZERO).unwrap();
    assert_eq!(reader.commit_at(44).unwrap_err().kind(), "conflict");
    assert_eq!(db.visible_seq(), 43, "a conflict consumes nothing");

    // The index starts empty at every open, and the same holds across a
    // restart — which is where a sequencer replays commits whose read
    // sequences predate what recovery found.
    db.close().unwrap();
    let db = open_managed(&path, true);
    let cf = db.get_column_family("m").unwrap();
    let mut stale = db.begin_at(41).unwrap();
    stale.put(&cf, b"h", b"6", Duration::ZERO).unwrap();
    stale.commit_at(44).unwrap();
    let mut covered = db.begin_at(41).unwrap();
    covered.put(&cf, b"pp", b"late", Duration::ZERO).unwrap();
    assert_eq!(covered.commit_at(45).unwrap_err().kind(), "conflict");
    let mut ranged = db.begin_at(41).unwrap();
    ranged.delete_range(&cf, b"f", b"g").unwrap();
    assert_eq!(ranged.commit_at(45).unwrap_err().kind(), "conflict");
    let mut current = db.begin_at(44).unwrap();
    current.delete_range(&cf, b"f", b"g").unwrap();
    current.commit_at(45).unwrap();
    assert_eq!(read_at(&db, &cf, b"e", 43).as_deref(), Some("5"));
    assert_eq!(read_at(&db, &cf, b"h", 43), None);
    assert_eq!(read_at(&db, &cf, b"h", 44).as_deref(), Some("6"));
    db.close().unwrap();
}

/// Managed mode × a comparator that ignores a difference (`case_insensitive`).
/// "One record per key" needs no comparator of its own: a comparator may
/// call two keys equal only when they are the same bytes (the contract every
/// point read already depends on), so two spellings are two keys, each with
/// its one record at the commit's sequence — and the same bytes twice are
/// collapsed or refused exactly as under `memcmp`.
#[test]
fn a_managed_commit_keys_its_records_as_the_comparator_does() {
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let db = open_managed(&path, unified);
        let cf = db
            .create_column_family(
                "ci",
                ColumnFamilyConfig {
                    comparator_name: "case_insensitive".to_string(),
                    merge_operator_name: Some(Concat.name().to_string()),
                    ..ColumnFamilyConfig::default()
                },
            )
            .unwrap();
        db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
        let label = format!("unified={unified}");
        assert!(
            ondadb::comparator::comparator_by_name("case_insensitive")
                .unwrap()
                .compare(b"Key", b"KEY")
                .is_ne(),
            "equal means byte-identical"
        );

        // Two spellings in one commit: two keys, one sequence, no order
        // needed between them. The same spelling twice collapses.
        admit(&db, 5, |t| {
            t.put(&cf, b"Key", b"stale", Duration::ZERO).unwrap();
            t.put(&cf, b"KEY", b"upper", Duration::ZERO).unwrap();
            t.put(&cf, b"Key", b"mixed", Duration::ZERO).unwrap();
        });
        assert_eq!(read_at(&db, &cf, b"Key", 5).as_deref(), Some("mixed"), "{label}");
        assert_eq!(read_at(&db, &cf, b"KEY", 5).as_deref(), Some("upper"), "{label}");
        assert_eq!(read_at(&db, &cf, b"key", 5), None, "{label}");
        flush_managed(&db, &cf, unified);
        assert_eq!(cf.stats().num_entries, 2, "{label}: one record per key");

        // An operand per spelling is one operand per key; two for one
        // spelling, or one after a put of it, need a sequence each.
        admit(&db, 6, |t| {
            t.merge(&cf, b"Key", b"x").unwrap();
            t.merge(&cf, b"KEY", b"y").unwrap();
        });
        assert_eq!(read_at(&db, &cf, b"Key", 6).as_deref(), Some("mixed|x"), "{label}");
        assert_eq!(read_at(&db, &cf, b"KEY", 6).as_deref(), Some("upper|y"), "{label}");
        let mut t = db.begin();
        t.merge(&cf, b"Key", b"x").unwrap();
        t.merge(&cf, b"Key", b"y").unwrap();
        assert_eq!(t.commit_at(7).unwrap_err().kind(), "sequence_rejected", "{label}");
        let mut t = db.begin();
        t.put(&cf, b"KEY", b"base", Duration::ZERO).unwrap();
        t.merge(&cf, b"KEY", b"x").unwrap();
        assert_eq!(t.commit_at(7).unwrap_err().kind(), "sequence_rejected", "{label}");
        assert_eq!(db.visible_seq(), 6, "{label}: a refusal consumes nothing");

        // A point write under the transaction's own span is found by the
        // comparator's order, which puts every spelling of `key` in [k, l).
        for spelling in [&b"key"[..], b"KEY"] {
            let mut t = db.begin();
            t.delete_range(&cf, b"k", b"l").unwrap();
            t.put(&cf, spelling, b"under", Duration::ZERO).unwrap();
            assert_eq!(t.commit_at(7).unwrap_err().kind(), "invalid_args", "{label}");
        }
        db.close().unwrap();
    }
}

/// Managed mode × prepared transactions (3.2). A commit decision installs its
/// records over a block of sequences the engine allocates; a managed database
/// allocates none, so the participant role is refused at `prepare`, before a
/// frame is written. `CAP_TXN_DECISIONS` itself can still be enabled — it
/// authorizes bytes, and none are ever written.
#[test]
fn managed_mode_refuses_prepared_transactions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    {
        let (db, cf) = create_managed(&path, true);
        db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS).unwrap();
        admit(&db, 1, |t| t.put(&cf, b"k", b"v", Duration::ZERO).unwrap());

        let mut t = db.begin();
        t.put(&cf, b"k", b"prepared", Duration::ZERO).unwrap();
        let err = t.prepare(&[3u8; 16]).expect_err("prepare is refused");
        assert_eq!(err.kind(), "invalid_args", "{err}");
        assert!(db.list_prepared().is_empty());
        assert_eq!(db.commit_prepared(&[3u8; 16]).unwrap_err().kind(), "managed_mode");
        assert_eq!(db.visible_seq(), 1);
        db.sync_wal().unwrap();
        crash(db);
    }
    // Nothing was written that a reopen has to resolve.
    let db = open_managed(&path, true);
    let cf = db.get_column_family("m").unwrap();
    assert!(db.list_prepared().is_empty());
    assert_eq!(db.get(&cf, b"k").unwrap(), b"v");
    assert_eq!(db.visible_seq(), 1);
    db.close().unwrap();
}

/// Managed mode × pessimistic transactions (3.3). A lock grant moves the
/// transaction's read sequence to the outgoing owner's commit, and in managed
/// mode that sequence is the sequencer's to choose. Refused at the first
/// lock, and again at `commit_at` for a transaction that took none.
#[test]
fn managed_mode_refuses_pessimistic_transactions() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create_managed(dir.path().to_str().unwrap(), true);
    admit(&db, 1, |t| t.put(&cf, b"k", b"v", Duration::ZERO).unwrap());

    let mut t = db.begin_pessimistic();
    assert_eq!(
        t.put(&cf, b"k", b"locked", Duration::ZERO).unwrap_err().kind(),
        "invalid_args"
    );
    assert_eq!(t.get_for_update(&cf, b"k").unwrap_err().kind(), "invalid_args");
    assert_eq!(t.merge(&cf, b"k", b"x").unwrap_err().kind(), "invalid_args");
    // Reads take no lock and work; the commit is refused all the same.
    assert_eq!(t.get(&cf, b"k").unwrap(), b"v");
    assert_eq!(t.commit_at(2).unwrap_err().kind(), "invalid_args");
    assert_eq!(db.visible_seq(), 1);

    // An optimistic transaction is unaffected.
    admit(&db, 2, |t| t.put(&cf, b"k", b"w", Duration::ZERO).unwrap());
    db.close().unwrap();
}

/// Managed mode × the replay floor (`CAP_WAL_FLOOR`). A flushed generation
/// replayed whole would re-install records at their recorded sequences —
/// harmless for a version that is still in a table, and a resurrection for
/// one compaction has since reclaimed below the discard floor. Unified
/// managed commits are ordinary data frames, so the floor treats them as it
/// treats any other.
#[test]
fn managed_replay_never_brings_back_history_below_the_discard_floor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    {
        let (db, cf) = create_managed(&path, true);
        admit(&db, 10, |t| t.put(&cf, b"k", b"v1", Duration::ZERO).unwrap());
        flush_unified(&db);
        admit(&db, 20, |t| t.delete(&cf, b"k").unwrap());
        flush_unified(&db);
        db.set_discard_seq(20).unwrap();
        admit(&db, 30, |t| t.put(&cf, b"z", b"tail", Duration::ZERO).unwrap());
        flush_unified(&db);
        db.compact(&cf).unwrap();
        admit(&db, 40, |t| t.put(&cf, b"z", b"unflushed", Duration::ZERO).unwrap());
        db.sync_wal().unwrap();
        crash(db);
    }
    let db = open_managed(&path, true);
    let cf = db.get_column_family("m").unwrap();
    assert_eq!(db.visible_seq(), 40);
    assert_eq!(db.discard_seq(), Some(20));
    for seq in [20, 30, 40] {
        assert_eq!(read_at(&db, &cf, b"k", seq), None, "k at {seq}");
    }
    assert_eq!(read_at(&db, &cf, b"z", 30).as_deref(), Some("tail"));
    assert_eq!(read_at(&db, &cf, b"z", 40).as_deref(), Some("unflushed"));
    db.close().unwrap();
}
