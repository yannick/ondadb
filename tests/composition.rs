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
//!     exactly as it carries a put;
//!   * a **prepare frame carries a range delete** too (`CAP_PREPARED_RANGE_DELETES`):
//!     record `i` of the frame installs at the decision's first sequence `+ i`,
//!     so a range delete masks the frame's earlier records and not its later
//!     ones, and its span is reserved against every other writer exactly as a
//!     prepared key is, from the prepare to its decision and across a crash.
//!   * **managed sequence mode** changes what a commit is — one sequence the
//!     caller chose, for every record — and each feature above has to say
//!     what that does to it: a chain and a span read back at every admitted
//!     sequence; a commit holds one record per key; a prepare and a
//!     pessimistic lock, which both need sequences the engine picks, are
//!     refused.
//!   * **`alter_column_family`** changes a live family's config through the same
//!     `SetCfConfig` edit the partition-rule calls write, so neither may build
//!     its edit from a config that predates the other's; racing a drop it is
//!     refused, never appended after the `DropCF`; and in managed mode, where
//!     it writes no data and takes no sequence, it is allowed.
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
// 1.1 composed with 1.2 in one transaction's write order
// ---------------------------------------------------------------------------

/// A transaction that buffers a merge operand orders its writes by key runs,
/// and a range delete is not a write to its start key: two range deletes that
/// share a start bound are two records, each with its own sequence. Keyed by
/// `(family, start)`, the second replaced the first, and
/// `delete_range(a, z); delete_range(a, c)` beside any merge committed only
/// `[a, c)`.
#[test]
fn range_deletes_sharing_a_start_survive_a_merge_in_the_transaction() {
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::new(dir.path().to_str().unwrap());
        opts.unified_memtable = unified;
        opts.merge_fns = vec![Arc::new(Concat)];
        let db = DB::open(opts).unwrap();
        db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
        let cf = db
            .create_column_family(
                "m",
                ColumnFamilyConfig {
                    merge_operator_name: Some(Concat.name().to_string()),
                    ..ColumnFamilyConfig::default()
                },
            )
            .unwrap();
        for k in ["a", "b", "m", "y", "zz"] {
            db.put(&cf, k.as_bytes(), b"old", Duration::ZERO).unwrap();
        }
        let before = db.visible_seq_for_tests();
        let mut t = db.begin();
        t.delete_range(&cf, b"a", b"z").unwrap();
        t.delete_range(&cf, b"a", b"c").unwrap();
        t.merge(&cf, b"zz", b"op").unwrap();
        t.commit().unwrap();
        assert_eq!(
            db.visible_seq_for_tests(),
            before + 3,
            "unified={unified}: three records, three sequences"
        );
        for k in ["a", "b", "m", "y"] {
            assert!(
                read_all(&db, &cf, k.as_bytes()).is_none(),
                "unified={unified}: {k} is inside [a, z) and came back"
            );
        }
        assert_eq!(read_all(&db, &cf, b"zz").as_deref(), Some(&b"old|op"[..]));
        db.close().unwrap();
    }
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

// ---------------------------------------------------------------------------
// 1.2 composed with 3.2: a prepared transaction holding a range delete
// (`CAP_PREPARED_RANGE_DELETES`, capability bit 12)
// ---------------------------------------------------------------------------

use ondadb::format::{CAP_PREPARED_RANGE_DELETES, CAP_TXN_DECISIONS, KIND_PUT, KIND_RANGE_DELETE};
use ondadb::wal::{RecordRef, SegmentId, Wal, ENVELOPE_SCHEMA_UNIFIED};

const LEVELS: [IsolationLevel; 5] = [
    IsolationLevel::ReadUncommitted,
    IsolationLevel::ReadCommitted,
    IsolationLevel::RepeatableRead,
    IsolationLevel::Snapshot,
    IsolationLevel::Serializable,
];

/// A unified database holding the two permissions a prepared range delete is
/// built from — decisions and range deletes — and **not** bit 12, which only
/// the first such prepare takes. Idempotent, so it reopens too.
fn open_ranged_2pc(path: &str) -> DB {
    let db = open_unified(path);
    db.enable_format_capabilities(CAP_TXN_DECISIONS | CAP_RANGE_DELETES).unwrap();
    db
}

/// `keys` as every read path shows them, absent keys left out.
fn family(db: &DB, cf: &Arc<ColumnFamily>, keys: &[&str]) -> Vec<(String, String)> {
    keys.iter()
        .filter_map(|k| {
            read_all(db, cf, k.as_bytes())
                .map(|v| (k.to_string(), String::from_utf8(v).unwrap()))
        })
        .collect()
}

fn rows(want: &[(&str, &str)]) -> Vec<(String, String)> {
    want.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

fn durable_caps(path: &str) -> u64 {
    ondadb::manifest_edit::recover_catalog(path).unwrap().caps
}

/// The whole life of one: invisible while prepared, then each record at the
/// decision's first sequence plus its place in the frame — the range delete
/// as a range tombstone at its own sequence, so a write committed after it
/// lands above it — through a flush, a compaction and a reopen.
#[test]
fn a_prepared_range_delete_commits_as_a_tombstone_at_its_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let keys = ["0", "a", "b", "c", "d", "e", "z"];
    let db = open_ranged_2pc(&path);
    let cf = db.create_column_family("d", ColumnFamilyConfig::default()).unwrap();
    for k in ["a", "b", "c", "d", "e"] {
        db.put(&cf, k.as_bytes(), b"old", Duration::ZERO).unwrap();
    }

    let mut t = db.begin();
    t.put(&cf, b"0", b"first", Duration::ZERO).unwrap();
    t.delete_range(&cf, b"b", b"d").unwrap();
    t.put(&cf, b"z", b"last", Duration::ZERO).unwrap();
    t.prepare(&[1; 16]).unwrap();

    let before = rows(&[("a", "old"), ("b", "old"), ("c", "old"), ("d", "old"), ("e", "old")]);
    assert_eq!(family(&db, &cf, &keys), before, "a prepare installs nothing");
    let listed = db.list_prepared();
    assert_eq!(listed.len(), 1);
    assert_eq!((listed[0].id, &listed[0].cf_ids), ([1; 16], &vec![cf.id()]));

    let first = db.visible_seq_for_tests() + 1;
    db.commit_prepared(&[1; 16]).unwrap();
    assert_eq!(
        db.visible_seq_for_tests(),
        first + 2,
        "three records take three sequences: first + ordinal"
    );
    assert!(db.list_prepared().is_empty());
    let after = rows(&[("0", "first"), ("a", "old"), ("d", "old"), ("e", "old"), ("z", "last")]);
    assert_eq!(family(&db, &cf, &keys), after, "[b, d) is deleted, its end is not");

    // The tombstone sits at its sequence: a later write to a covered key is
    // above it, and the reservation is gone.
    db.put(&cf, b"c", b"new", Duration::ZERO).unwrap();
    let after = rows(&[
        ("0", "first"),
        ("a", "old"),
        ("c", "new"),
        ("d", "old"),
        ("e", "old"),
        ("z", "last"),
    ]);
    assert_eq!(family(&db, &cf, &keys), after);
    flush_unified(&db);
    assert_eq!(family(&db, &cf, &keys), after, "flushed");
    db.compact(&cf).unwrap();
    assert_eq!(family(&db, &cf, &keys), after, "compacted");
    db.close().unwrap();

    let db = open_ranged_2pc(&path);
    let cf = db.get_column_family("d").unwrap();
    assert_eq!(family(&db, &cf, &keys), after, "reopened");
    db.close().unwrap();
}

/// An abort installs nothing and gives the span back.
#[test]
fn an_aborted_prepared_range_delete_installs_nothing_and_releases_its_span() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let keys = ["b", "c", "x"];
    let db = open_ranged_2pc(&path);
    let cf = db.create_column_family("d", ColumnFamilyConfig::default()).unwrap();
    db.put(&cf, b"b", b"old", Duration::ZERO).unwrap();
    db.put(&cf, b"c", b"old", Duration::ZERO).unwrap();

    let mut t = db.begin();
    t.delete_range(&cf, b"b", b"d").unwrap();
    t.put(&cf, b"x", b"never", Duration::ZERO).unwrap();
    t.prepare(&[2; 16]).unwrap();
    assert_eq!(db.put(&cf, b"c", b"other", Duration::ZERO).unwrap_err().kind(), "conflict");

    let seq = db.visible_seq_for_tests();
    db.abort_prepared(&[2; 16]).unwrap();
    assert_eq!(db.visible_seq_for_tests(), seq, "an abort reserves no sequence");
    assert!(db.list_prepared().is_empty());
    assert_eq!(family(&db, &cf, &keys), rows(&[("b", "old"), ("c", "old")]));
    db.put(&cf, b"c", b"other", Duration::ZERO).expect("the span is released");
    db.delete_range(&cf, b"a", b"z").expect("the span is released");
    db.sync_wal().unwrap();
    crash(db);

    // The abort is durable: a reopen neither installs the range delete nor
    // brings the reservation back.
    let db = open_ranged_2pc(&path);
    let cf = db.get_column_family("d").unwrap();
    assert!(db.list_prepared().is_empty());
    assert_eq!(family(&db, &cf, &keys), rows(&[]));
    db.put(&cf, b"c", b"again", Duration::ZERO).unwrap();
    db.close().unwrap();
}

/// Phase rule 5 for a span: from the prepare to its decision every other
/// writer is refused inside `[start, end)` — a point write at every isolation
/// level and on the single-operation path, a range delete that overlaps it,
/// and a later prepare of either — and nothing outside it is.
#[test]
fn a_prepared_range_delete_reserves_its_span_against_every_writer() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.unified_memtable = true;
    opts.merge_fns = vec![Arc::new(Concat)];
    let db = DB::open(opts).unwrap();
    db.enable_format_capabilities(CAP_TXN_DECISIONS | CAP_RANGE_DELETES).unwrap();
    let merged = ColumnFamilyConfig {
        merge_operator_name: Some(Concat.name().to_string()),
        ..ColumnFamilyConfig::default()
    };
    let cf = db.create_column_family("d", merged.clone()).unwrap();
    let other = db.create_column_family("other", merged).unwrap();

    let mut t = db.begin();
    t.delete_range(&cf, b"b", b"d").unwrap();
    t.prepare(&[3; 16]).unwrap();

    let conflict = |r: ondadb::Result<()>, what: &str| {
        let err = r.expect_err(what);
        assert_eq!(err.kind(), "conflict", "{what}: {err}");
        assert!(err.to_string().contains("reserved by prepared transaction"), "{what}: {err}");
    };
    // The single-operation paths, which took no lock at all before 3.2.
    conflict(db.put(&cf, b"b", b"v", Duration::ZERO), "a put at the span's start");
    conflict(db.put(&cf, b"cz", b"v", Duration::ZERO), "a put inside the span");
    conflict(db.delete(&cf, b"c"), "a delete inside the span");
    conflict(db.merge(&cf, b"c", b"op"), "a merge inside the span");
    conflict(db.delete_range(&cf, b"a", b"bb"), "a range delete overlapping the start");
    conflict(db.delete_range(&cf, b"c", b"z"), "a range delete overlapping the end");
    conflict(db.delete_range(&cf, b"bb", b"c"), "a range delete inside the span");
    conflict(db.delete_range(&cf, b"a", b"z"), "a range delete covering the span");
    // Every isolation level, for a point write and for a range delete.
    for level in LEVELS {
        let mut w = db.begin_with_isolation(level);
        w.put(&cf, b"c", b"v", Duration::ZERO).unwrap();
        conflict(w.commit(), &format!("{level:?}: a transaction's put inside the span"));
        let mut w = db.begin_with_isolation(level);
        w.single_delete(&cf, b"c").unwrap();
        conflict(w.commit(), &format!("{level:?}: a single delete inside the span"));
        let mut w = db.begin_with_isolation(level);
        w.delete_range(&cf, b"c", b"e").unwrap();
        conflict(w.commit(), &format!("{level:?}: a transaction's overlapping range delete"));
    }
    // A later prepare loses to the first, for a key and for a span.
    let mut p = db.begin();
    p.put(&cf, b"c", b"v", Duration::ZERO).unwrap();
    let err = p.prepare(&[4; 16]).expect_err("a prepared put inside a reserved span");
    assert_eq!(err.kind(), "conflict", "{err}");
    let mut p = db.begin();
    p.delete_range(&cf, b"c", b"x").unwrap();
    let err = p.prepare(&[4; 16]).expect_err("a prepared range delete over a reserved span");
    assert_eq!(err.kind(), "conflict", "{err}");
    assert_eq!(db.list_prepared().len(), 1, "a refused prepare registers nothing");

    // Outside the span nothing is held: the end is exclusive, the key below
    // the start is free, and another family shares no key space.
    db.put(&cf, b"a", b"v", Duration::ZERO).unwrap();
    db.put(&cf, b"d", b"v", Duration::ZERO).unwrap();
    db.delete_range(&cf, b"d", b"z").unwrap();
    db.delete_range(&cf, b"a", b"b").unwrap();
    db.put(&other, b"c", b"v", Duration::ZERO).unwrap();
    db.delete_range(&other, b"a", b"z").unwrap();
    let mut p = db.begin();
    p.delete_range(&cf, b"d", b"f").unwrap();
    p.put(&cf, b"a", b"held", Duration::ZERO).unwrap();
    p.prepare(&[5; 16]).expect("a disjoint span and a free key prepare");

    // The other direction: a range delete over a prepared *key* was already
    // refused; so is a prepared range delete over one.
    let mut p = db.begin();
    p.delete_range(&cf, b"0", b"b").unwrap();
    let err = p.prepare(&[6; 16]).expect_err("a prepared range delete over a reserved key");
    assert_eq!(err.kind(), "conflict", "{err}");

    db.commit_prepared(&[3; 16]).unwrap();
    db.put(&cf, b"c", b"v", Duration::ZERO).expect("the decision released [b, d)");
    conflict(db.put(&cf, b"e", b"v", Duration::ZERO), "the second span is still held");
    db.abort_prepared(&[5; 16]).unwrap();
    db.put(&cf, b"e", b"v", Duration::ZERO).unwrap();
    db.close().unwrap();
}

/// A prepare validates what a commit validates: a range delete loses to a
/// write committed inside its span after its snapshot, and a point write to a
/// range delete committed over its key. Neither leaves a reservation.
#[test]
fn prepare_validates_a_range_delete_against_its_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_ranged_2pc(dir.path().to_str().unwrap());
    let cf = db.create_column_family("d", ColumnFamilyConfig::default()).unwrap();
    db.put(&cf, b"c", b"v", Duration::ZERO).unwrap();

    let mut ranged = db.begin_with_isolation(IsolationLevel::Snapshot);
    ranged.delete_range(&cf, b"b", b"d").unwrap();
    db.put(&cf, b"c", b"newer", Duration::ZERO).unwrap();
    let err = ranged.prepare(&[1; 16]).expect_err("a range delete over a newer write");
    assert_eq!(err.kind(), "conflict", "{err}");

    let mut point = db.begin_with_isolation(IsolationLevel::Snapshot);
    point.put(&cf, b"c", b"mine", Duration::ZERO).unwrap();
    db.delete_range(&cf, b"b", b"d").unwrap();
    let err = point.prepare(&[2; 16]).expect_err("a point write under a newer range delete");
    assert_eq!(err.kind(), "conflict", "{err}");

    assert!(db.list_prepared().is_empty());
    db.put(&cf, b"c", b"free", Duration::ZERO).expect("no reservation was left behind");
    let mut again = db.begin_with_isolation(IsolationLevel::Snapshot);
    again.delete_range(&cf, b"b", b"d").unwrap();
    again.prepare(&[3; 16]).expect("nothing is newer than this snapshot");
    db.commit_prepared(&[3; 16]).unwrap();
    assert!(read_all(&db, &cf, b"c").is_none());
    db.close().unwrap();
}

/// A crash with the prepare undecided: every open brings the reservation
/// back, span included, shows none of its records, and resolves it either way.
#[test]
fn an_undecided_prepared_range_delete_survives_a_crash_and_resolves_both_ways() {
    for commit in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let keys = ["a", "b", "c", "d", "x"];
        {
            let db = open_ranged_2pc(&path);
            let cf = db.create_column_family("d", ColumnFamilyConfig::default()).unwrap();
            for k in ["a", "b", "c", "d"] {
                db.put(&cf, k.as_bytes(), b"old", Duration::ZERO).unwrap();
            }
            let mut t = db.begin();
            t.delete_range(&cf, b"b", b"d").unwrap();
            t.put(&cf, b"x", b"px", Duration::ZERO).unwrap();
            t.prepare(&[9; 16]).unwrap();
            db.sync_wal().unwrap();
            crash(db);
        }
        let undecided = rows(&[("a", "old"), ("b", "old"), ("c", "old"), ("d", "old")]);
        // Twice read-write, once read-only: recovery is idempotent, and a
        // reader keeps the range delete as invisible as a writer does.
        for (round, read_only) in [false, true, false].into_iter().enumerate() {
            let mut opts = Options::new(&path);
            opts.unified_memtable = true;
            opts.merge_fns = vec![Arc::new(Concat)];
            opts.read_only = read_only;
            let db = DB::open(opts).unwrap();
            let cf = db.get_column_family("d").unwrap();
            assert_eq!(family(&db, &cf, &keys), undecided, "open {round}");
            let listed = db.list_prepared();
            assert_eq!(listed.len(), 1, "open {round}");
            assert_eq!(listed[0].id, [9; 16]);
            if !read_only {
                for (what, r) in [
                    ("put", db.put(&cf, b"c", b"v", Duration::ZERO)),
                    ("delete", db.delete(&cf, b"b")),
                    ("range delete", db.delete_range(&cf, b"a", b"c")),
                    ("put on the prepared key", db.put(&cf, b"x", b"v", Duration::ZERO)),
                ] {
                    let err = r.expect_err(what);
                    assert_eq!(err.kind(), "conflict", "open {round}, {what}: {err}");
                }
                db.put(&cf, b"d", b"old", Duration::ZERO).expect("the end bound is free");
                db.sync_wal().unwrap();
            }
            crash(db);
        }

        let db = open_ranged_2pc(&path);
        let cf = db.get_column_family("d").unwrap();
        let resolved = if commit {
            let first = db.visible_seq_for_tests() + 1;
            db.commit_prepared(&[9; 16]).unwrap();
            assert_eq!(db.visible_seq_for_tests(), first + 1);
            rows(&[("a", "old"), ("d", "old"), ("x", "px")])
        } else {
            db.abort_prepared(&[9; 16]).unwrap();
            undecided.clone()
        };
        assert_eq!(family(&db, &cf, &keys), resolved, "commit={commit}");
        assert!(db.list_prepared().is_empty());
        db.put(&cf, b"bb", b"after", Duration::ZERO).expect("the decision released the span");
        db.delete(&cf, b"bb").unwrap();
        db.sync_wal().unwrap();
        crash(db);

        // The decision is in the WAL and nothing was flushed: this open
        // installs the range delete from replay alone.
        let db = open_ranged_2pc(&path);
        let cf = db.get_column_family("d").unwrap();
        assert!(db.list_prepared().is_empty(), "commit={commit}");
        assert_eq!(family(&db, &cf, &keys), resolved, "commit={commit}, replayed");
        flush_unified(&db);
        db.compact(&cf).unwrap();
        assert_eq!(family(&db, &cf, &keys), resolved, "commit={commit}, compacted");
        db.close().unwrap();
        let db = open_ranged_2pc(&path);
        let cf = db.get_column_family("d").unwrap();
        assert_eq!(family(&db, &cf, &keys), resolved, "commit={commit}, reopened");
        db.close().unwrap();
    }
}

/// Below the replay floor a committed prepare installs nothing, its range
/// delete no more than its point records: both are in a table. The decision's
/// generation is kept on disk by another prepare; the committed put is deleted
/// and compacted away afterwards, so replaying the frame whole would bring it
/// back.
#[test]
fn a_prepared_range_delete_below_the_floor_installs_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let keys = ["held", "j1", "other", "x"];
    {
        let db = open_ranged_2pc(&path);
        let cf = db.create_column_family("d", ColumnFamilyConfig::default()).unwrap();
        db.put(&cf, b"j1", b"old", Duration::ZERO).unwrap();
        db.put(&cf, b"other", b"o", Duration::ZERO).unwrap();
        let mut keep = db.begin();
        keep.put(&cf, b"held", b"h", Duration::ZERO).unwrap();
        keep.prepare(&[1; 16]).unwrap(); // pins this generation, undecided throughout

        let mut t = db.begin();
        t.put(&cf, b"x", b"px", Duration::ZERO).unwrap();
        t.delete_range(&cf, b"j", b"l").unwrap();
        t.prepare(&[2; 16]).unwrap();
        db.commit_prepared(&[2; 16]).unwrap();
        flush_unified(&db); // the floor passes the decision's generation

        db.delete(&cf, b"x").unwrap();
        db.put(&cf, b"j1", b"new", Duration::ZERO).unwrap();
        flush_unified(&db);
        db.compact(&cf).unwrap(); // x, its tombstone and the range tombstone go
        assert_eq!(family(&db, &cf, &keys), rows(&[("j1", "new"), ("other", "o")]));
        db.sync_wal().unwrap();
        drop(db);
    }
    let floor = ondadb::manifest_edit::recover_catalog(&path).unwrap().wal_floor;
    assert!(floor >= 2, "two flushes raised the floor past the pinned generation: {floor}");
    for (round, read_only) in [false, true, false].into_iter().enumerate() {
        let mut opts = Options::new(&path);
        opts.unified_memtable = true;
        opts.merge_fns = vec![Arc::new(Concat)];
        opts.read_only = read_only;
        let db = DB::open(opts).unwrap();
        let cf = db.get_column_family("d").unwrap();
        assert_eq!(
            family(&db, &cf, &keys),
            rows(&[("j1", "new"), ("other", "o")]),
            "open {round}: the committed prepare was installed again"
        );
        let listed: Vec<[u8; 16]> = db.list_prepared().iter().map(|p| p.id).collect();
        assert_eq!(listed, vec![[1; 16]], "open {round}: only the held prepare is undecided");
        if !read_only {
            // The committed range delete reserves nothing any more.
            db.put(&cf, b"k", b"v", Duration::ZERO).unwrap();
            db.delete(&cf, b"k").unwrap();
        }
        drop(db);
    }
    let db = open_ranged_2pc(&path);
    let cf = db.get_column_family("d").unwrap();
    db.commit_prepared(&[1; 16]).unwrap();
    assert_eq!(
        family(&db, &cf, &keys),
        rows(&[("held", "h"), ("j1", "new"), ("other", "o")])
    );
    db.close().unwrap();
}

/// `key` behind family `id`'s 8-byte big-endian unified prefix.
fn prefixed(id: u64, key: &[u8]) -> Vec<u8> {
    let mut k = id.to_be_bytes().to_vec();
    k.extend_from_slice(key);
    k
}

/// Append `frames` to a fresh unified generation above every one on disk, as
/// another engine sharing the directory would have left them. The database
/// must not be open.
fn append_unified_generation(path: &str, frames: impl FnOnce(&Wal)) -> std::path::PathBuf {
    let newest = std::fs::read_dir(path)
        .unwrap()
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            let rest = name.strip_prefix("unified-wal-")?;
            rest.split('.').next()?.parse::<u64>().ok()
        })
        .max()
        .expect("a crashed database keeps a unified generation");
    let floor = ondadb::manifest_edit::recover_catalog(path).unwrap().wal_floor;
    let generation = (newest + 1).max(floor);
    let segment = std::path::Path::new(path).join(format!("unified-wal-{generation}.log"));
    let wal = Wal::open(
        &segment,
        ondadb::config::SyncMode::Full,
        Duration::ZERO,
        SegmentId::unified(generation),
    )
    .unwrap();
    frames(&wal);
    wal.close().unwrap();
    segment
}

/// One envelope record, field by field (`docs/formats.md` § Extended records):
/// kind, modifiers, the two slot lengths and the sequence as uvarints, then
/// the slots. For the frames no writer of this crate will produce.
fn raw_record(kind: u64, a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut r = Vec::new();
    for field in [kind, 0, a.len() as u64, b.len() as u64, 0] {
        ondadb::encoding::append_uvarint(&mut r, field);
    }
    r.extend_from_slice(a);
    r.extend_from_slice(b);
    r
}

/// Append one schema-2 envelope frame of `records` to the segment at
/// `segment`, CRC and all: bytes as another writer could have left them.
fn append_raw_unified_frame(segment: &std::path::Path, records: &[Vec<u8>]) {
    let mut payload = vec![0xff];
    ondadb::encoding::append_uvarint(&mut payload, ENVELOPE_SCHEMA_UNIFIED);
    ondadb::encoding::append_uvarint(&mut payload, records.len() as u64);
    for r in records {
        payload.extend_from_slice(r);
    }
    let mut bytes = std::fs::read(segment).unwrap();
    bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&ondadb::encoding::checksum(&payload).to_le_bytes());
    bytes.extend_from_slice(&payload);
    std::fs::write(segment, bytes).unwrap();
}

/// A put, as one record of a prepare frame (sequence 0: the sentinel).
fn frame_put<'a>(key: &'a [u8], value: &'a [u8]) -> RecordRef<'a> {
    RecordRef { key, value, seq: 0, ttl: 0, kind: KIND_PUT }
}

/// A range delete, as one record of a prepare frame: both bounds behind the
/// family prefix, the end in the value slot.
fn frame_range<'a>(start: &'a [u8], end: &'a [u8]) -> RecordRef<'a> {
    RecordRef { key: start, value: end, seq: 0, ttl: 0, kind: KIND_RANGE_DELETE }
}

/// The frame's order is its meaning. A range delete that covers point writes
/// of its own transaction — which `Txn::prepare` refuses, as `Txn::commit`
/// does, but the format allows and the other engine may write — deletes the
/// put before it and not the put after it, because record `i` installs at the
/// decision's first sequence `+ i`. Both installers are held to it: the live
/// `commit_prepared` of a recovered prepare, and replay of a decision.
#[test]
fn a_prepare_frame_orders_a_range_delete_against_its_own_point_writes() {
    for decided_in_the_wal in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let keys = ["k1", "k3", "k5", "k9"];
        let id = [0xc0; 16];
        let (cf_id, first) = {
            let db = open_ranged_2pc(&path);
            let cf = db.create_column_family("a", ColumnFamilyConfig::default()).unwrap();
            db.put(&cf, b"k3", b"old", Duration::ZERO).unwrap();
            db.put(&cf, b"k9", b"old", Duration::ZERO).unwrap();
            db.enable_format_capabilities(CAP_PREPARED_RANGE_DELETES).unwrap();
            db.sync_wal().unwrap();
            let at = (cf.id(), db.visible_seq_for_tests() + 1);
            crash(db);
            at
        };
        append_unified_generation(&path, |wal| {
            let (k1, k5) = (prefixed(cf_id, b"k1"), prefixed(cf_id, b"k5"));
            let (start, end) = (prefixed(cf_id, b"k0"), prefixed(cf_id, b"k8"));
            wal.append_prepare(
                ENVELOPE_SCHEMA_UNIFIED,
                &id,
                &[cf_id],
                &[frame_put(&k1, b"before"), frame_range(&start, &end), frame_put(&k5, b"after")],
            )
            .unwrap();
            if decided_in_the_wal {
                wal.append_decision(ENVELOPE_SCHEMA_UNIFIED, &id, Some((first, 3))).unwrap();
            }
        });

        let db = open_ranged_2pc(&path);
        let cf = db.get_column_family("a").unwrap();
        if decided_in_the_wal {
            assert!(db.list_prepared().is_empty());
        } else {
            assert_eq!(
                family(&db, &cf, &keys),
                rows(&[("k3", "old"), ("k9", "old")]),
                "undecided"
            );
            let err = db.put(&cf, b"k7", b"x", Duration::ZERO).unwrap_err();
            assert_eq!(err.kind(), "conflict", "a put inside the recovered span: {err}");
            assert_eq!(db.visible_seq_for_tests() + 1, first);
            db.commit_prepared(&id).unwrap();
        }
        assert_eq!(db.visible_seq_for_tests(), first + 2, "decided_in_the_wal={decided_in_the_wal}");
        // k1 (first + 0) and k3 are under the range delete (first + 1); k5
        // (first + 2) is above it and k9 outside it.
        let want = rows(&[("k5", "after"), ("k9", "old")]);
        assert_eq!(family(&db, &cf, &keys), want, "decided_in_the_wal={decided_in_the_wal}");
        db.sync_wal().unwrap();
        crash(db);

        let db = open_ranged_2pc(&path);
        let cf = db.get_column_family("a").unwrap();
        assert_eq!(family(&db, &cf, &keys), want, "installed by the recovery of a second crash");
        flush_unified(&db);
        db.compact(&cf).unwrap();
        assert_eq!(family(&db, &cf, &keys), want, "flushed and compacted");
        db.close().unwrap();
        let db = open_ranged_2pc(&path);
        assert_eq!(family(&db, &db.get_column_family("a").unwrap(), &keys), want, "reopened");
        db.close().unwrap();
    }
}

/// The transaction API never writes that frame: a range delete and a point
/// write it covers are refused together at `prepare`, in either order, as
/// they are at `commit` — before the capability, so a call that cannot
/// succeed opens no one-way door. Uncovered point writes on both sides of the
/// range delete keep their place in the frame.
#[test]
fn prepare_refuses_a_range_delete_covering_the_transactions_own_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let db = open_ranged_2pc(&path);
    let cf = db
        .create_column_family(
            "d",
            ColumnFamilyConfig {
                merge_operator_name: Some(Concat.name().to_string()),
                ..ColumnFamilyConfig::default()
            },
        )
        .unwrap();
    db.put(&cf, b"c", b"old", Duration::ZERO).unwrap();
    for point in ["put", "delete", "merge"] {
        for range_first in [true, false] {
            let mut t = db.begin();
            let write = |t: &mut ondadb::Txn| match point {
                "put" => t.put(&cf, b"c", b"v", Duration::ZERO).unwrap(),
                "delete" => t.delete(&cf, b"c").unwrap(),
                _ => t.merge(&cf, b"c", b"op").unwrap(),
            };
            if range_first {
                t.delete_range(&cf, b"b", b"d").unwrap();
                write(&mut t);
            } else {
                write(&mut t);
                t.delete_range(&cf, b"b", b"d").unwrap();
            }
            let err = t.prepare(&[1; 16]).expect_err("a range delete over the transaction's own write");
            assert_eq!(err.kind(), "invalid_args", "{point}, range_first={range_first}: {err}");
        }
    }
    // Refused before anything was written or reserved: no entry, no span, no
    // key, and no one-way door.
    assert!(db.list_prepared().is_empty());
    db.put(&cf, b"c", b"free", Duration::ZERO).expect("nothing is reserved");
    db.delete_range(&cf, b"b", b"d").expect("nothing is reserved");
    assert_eq!(db.format_capabilities() & CAP_PREPARED_RANGE_DELETES, 0);
    assert_eq!(durable_caps(&path) & CAP_PREPARED_RANGE_DELETES, 0);

    // Point writes beside the span — below its start and at its exclusive
    // end — are no overlap: the same transaction prepares and commits.
    db.put(&cf, b"c", b"old", Duration::ZERO).unwrap();
    let mut t = db.begin();
    t.put(&cf, b"a", b"below", Duration::ZERO).unwrap();
    t.delete_range(&cf, b"b", b"d").unwrap();
    t.put(&cf, b"d", b"at-the-end", Duration::ZERO).unwrap();
    t.prepare(&[1; 16]).expect("the id was never registered, and nothing overlaps");
    db.commit_prepared(&[1; 16]).unwrap();
    assert_eq!(
        family(&db, &cf, &["a", "c", "d"]),
        rows(&[("a", "below"), ("d", "at-the-end")])
    );
    db.sync_wal().unwrap();
    crash(db);
    // The refused prepares left no frame for recovery to find.
    let db = open_ranged_2pc(&path);
    assert!(db.list_prepared().is_empty());
    db.close().unwrap();
}

/// Bit 12 is a one-way door of its own, opened by the first prepare that
/// holds a range delete and by nothing else: a database that prepares only
/// point writes stays readable by the releases that predate it.
#[test]
fn the_capability_is_taken_by_the_first_prepared_range_delete_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    // What a release that predates bit 12 knows (0.20-0.22: `0x087F`). Bit 7,
    // managed mode, arrives in the same release and is never taken here.
    let older = ondadb::format::KNOWN_CAPS_0_23
        & !CAP_PREPARED_RANGE_DELETES
        & !ondadb::format::CAP_MANAGED_MODE;
    assert_eq!(older, 0x087F);
    {
        let db = open_ranged_2pc(&path);
        let cf = db.create_column_family("d", ColumnFamilyConfig::default()).unwrap();
        let has_bit = |db: &DB| {
            let (live, durable) = (db.format_capabilities(), durable_caps(&path));
            assert_eq!(
                live & CAP_PREPARED_RANGE_DELETES,
                durable & CAP_PREPARED_RANGE_DELETES,
                "the live word and the catalog disagree"
            );
            durable & CAP_PREPARED_RANGE_DELETES != 0
        };
        assert!(!has_bit(&db), "the two capabilities it implies do not imply it");

        // Point writes, prepared and decided both ways; a range delete
        // committed outside a prepare.
        let mut t = db.begin();
        t.put(&cf, b"p", b"v", Duration::ZERO).unwrap();
        t.prepare(&[1; 16]).unwrap();
        db.commit_prepared(&[1; 16]).unwrap();
        let mut t = db.begin();
        t.delete(&cf, b"p").unwrap();
        t.prepare(&[2; 16]).unwrap();
        db.abort_prepared(&[2; 16]).unwrap();
        db.delete_range(&cf, b"x", b"z").unwrap();
        let mut t = db.begin();
        t.delete_range(&cf, b"x", b"z").unwrap();
        t.commit().unwrap();
        assert!(!has_bit(&db), "nothing so far put a range delete in a prepare frame");
        ondadb::format::check_caps_within(durable_caps(&path), older)
            .expect("an older release still opens this database");

        // The first one takes it, durably and before its frame; the second
        // finds it taken.
        let mut t = db.begin();
        t.delete_range(&cf, b"a", b"c").unwrap();
        t.prepare(&[3; 16]).unwrap();
        assert!(has_bit(&db), "the first prepared range delete takes the bit");
        let word = durable_caps(&path);
        assert_eq!(
            word & ondadb::format::implied_caps(CAP_PREPARED_RANGE_DELETES),
            0x1845,
            "bit 12 with everything it implies: {word:#x}"
        );
        let mut t = db.begin();
        t.delete_range(&cf, b"e", b"g").unwrap();
        t.prepare(&[4; 16]).unwrap();
        assert_eq!(durable_caps(&path), word, "the second changes nothing");
        db.commit_prepared(&[3; 16]).unwrap();
        db.abort_prepared(&[4; 16]).unwrap();
        db.close().unwrap();
    }
    // One-way: both prepares are decided and their frames may be long gone,
    // and the word still carries the bit.
    let word = durable_caps(&path);
    assert_ne!(word & CAP_PREPARED_RANGE_DELETES, 0);
    // A mask without the bit refuses the database, as a newer format and not
    // as damage: this is what a 0.20-0.22 binary answers.
    let err = ondadb::format::check_caps_within(word, older).expect_err("an older mask must refuse");
    assert_eq!(err.kind(), "unsupported_format", "{err}");
    ondadb::format::check_caps(word).expect("this binary opens it");
    let db = open_ranged_2pc(&path);
    assert_eq!(db.format_capabilities(), word);
    db.close().unwrap();
}

/// The bit can also be taken by hand, ahead of the first prepare, and it
/// brings decisions, range deletes, the envelope and the replay floor with
/// it in one catalog write.
#[test]
fn enabling_prepared_range_deletes_implies_what_it_is_built_from() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let db = open_unified(&path);
    assert_eq!(db.format_capabilities(), 0);
    db.enable_format_capabilities(CAP_PREPARED_RANGE_DELETES).unwrap();
    assert_eq!(db.format_capabilities(), 0x1845);
    assert_eq!(durable_caps(&path), 0x1845);
    let cf = db.create_column_family("d", ColumnFamilyConfig::default()).unwrap();
    let mut t = db.begin();
    t.delete_range(&cf, b"a", b"c").unwrap();
    t.prepare(&[1; 16]).expect("the bit alone is enough to prepare a range delete");
    db.commit_prepared(&[1; 16]).unwrap();
    db.close().unwrap();
}

/// Without `CAP_TXN_DECISIONS` nothing can be prepared, and a refused prepare
/// of a range delete does not take bit 12 on its way out: decisions stay an
/// explicit opt-in.
#[test]
fn a_prepared_range_delete_still_needs_the_decisions_capability() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let db = open_unified(&path);
    db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
    let cf = db.create_column_family("d", ColumnFamilyConfig::default()).unwrap();
    let mut t = db.begin();
    t.delete_range(&cf, b"a", b"c").unwrap();
    let err = t.prepare(&[1; 16]).expect_err("no CAP_TXN_DECISIONS");
    assert_eq!(err.kind(), "invalid_args", "{err}");
    assert_eq!(db.format_capabilities(), ondadb::format::implied_caps(CAP_RANGE_DELETES));
    assert_eq!(durable_caps(&path), ondadb::format::implied_caps(CAP_RANGE_DELETES));
    db.close().unwrap();
}

/// A prepare frame holding a range delete in a database whose catalog does
/// not carry bit 12 is `Corruption`, read-write and read-only: no writer
/// produces one, so it is damage and not a newer format. The same frame
/// under the bit opens.
#[test]
fn a_prepared_range_delete_frame_without_the_capability_is_corruption() {
    for with_bit in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let cf_id = {
            let db = open_ranged_2pc(&path);
            let cf = db.create_column_family("d", ColumnFamilyConfig::default()).unwrap();
            db.put(&cf, b"b", b"old", Duration::ZERO).unwrap();
            if with_bit {
                db.enable_format_capabilities(CAP_PREPARED_RANGE_DELETES).unwrap();
            }
            db.sync_wal().unwrap();
            let id = cf.id();
            crash(db);
            id
        };
        append_unified_generation(&path, |wal| {
            let (start, end) = (prefixed(cf_id, b"a"), prefixed(cf_id, b"c"));
            wal.append_prepare(
                ENVELOPE_SCHEMA_UNIFIED,
                &[7; 16],
                &[cf_id],
                &[frame_range(&start, &end)],
            )
            .unwrap();
        });
        for read_only in [true, false] {
            let mut opts = Options::new(&path);
            opts.unified_memtable = true;
            opts.merge_fns = vec![Arc::new(Concat)];
            opts.read_only = read_only;
            match (with_bit, DB::open(opts)) {
                (false, Err(err)) => {
                    assert_eq!(err.kind(), "corruption", "read_only={read_only}: {err}");
                }
                (false, Ok(_)) => panic!("read_only={read_only}: the frame was accepted without bit 12"),
                (true, Err(err)) => panic!("read_only={read_only}: refused under bit 12: {err}"),
                (true, Ok(db)) => {
                    assert_eq!(db.list_prepared().len(), 1, "read_only={read_only}");
                    let cf = db.get_column_family("d").unwrap();
                    assert_eq!(db.get(&cf, b"b").unwrap(), b"old");
                    crash(db);
                }
            }
        }
    }
}

/// The same write order feeds the prepare frame and the reservations: two
/// range deletes sharing a start bound beside a merge operand are both in the
/// frame, both reserved, and both installed. Before the fix the frame and the
/// registry held only the second, so a writer inside the first's span was let
/// through and the commit deleted only `[a, c)`.
#[test]
fn a_prepare_keeps_range_deletes_sharing_a_start_beside_a_merge() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let keys = ["a", "b", "m", "y", "zz"];
    {
        let db = open_ranged_2pc(&path);
        let cf = db
            .create_column_family(
                "m",
                ColumnFamilyConfig {
                    merge_operator_name: Some(Concat.name().to_string()),
                    ..ColumnFamilyConfig::default()
                },
            )
            .unwrap();
        for k in keys {
            db.put(&cf, k.as_bytes(), b"old", Duration::ZERO).unwrap();
        }
        let mut t = db.begin();
        t.delete_range(&cf, b"a", b"z").unwrap();
        t.delete_range(&cf, b"a", b"c").unwrap();
        t.merge(&cf, b"zz", b"op").unwrap();
        t.prepare(&[1; 16]).unwrap();
        let err = db.put(&cf, b"m", b"v", Duration::ZERO).expect_err("m is inside [a, z)");
        assert_eq!(err.kind(), "conflict", "{err}");
        db.sync_wal().unwrap();
        crash(db);
    }
    // From the frame alone: the wider span is reserved again, and the commit
    // installs all three records.
    let db = open_ranged_2pc(&path);
    let cf = db.get_column_family("m").unwrap();
    let err = db.put(&cf, b"y", b"v", Duration::ZERO).expect_err("y is inside the recovered [a, z)");
    assert_eq!(err.kind(), "conflict", "{err}");
    let first = db.visible_seq_for_tests() + 1;
    db.commit_prepared(&[1; 16]).unwrap();
    assert_eq!(db.visible_seq_for_tests(), first + 2);
    assert_eq!(family(&db, &cf, &keys), rows(&[("zz", "old|op")]));
    db.close().unwrap();
}

/// Every record of a unified prepare frame names its family in its key's
/// 8-byte prefix. A point record without one cannot be installed, and it must
/// not be skipped either: the decision counts its block over every record of
/// the frame, so a dropped record shifts the sequence of each one after it —
/// the live `commit_prepared` counted over the kept records while replay
/// counted over the frame, and a range delete behind the gap landed outside
/// the decided block. No writer produces such a frame; it is `Corruption`,
/// as wavesdb's decoder has it.
#[test]
fn a_prepare_record_without_a_family_prefix_is_corruption() {
    for decided in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let (cf_id, first) = {
            let db = open_ranged_2pc(&path);
            let cf = db.create_column_family("a", ColumnFamilyConfig::default()).unwrap();
            db.put(&cf, b"k3", b"old", Duration::ZERO).unwrap();
            db.enable_format_capabilities(CAP_PREPARED_RANGE_DELETES).unwrap();
            db.sync_wal().unwrap();
            let at = (cf.id(), db.visible_seq_for_tests() + 1);
            crash(db);
            at
        };
        // The writer refuses the record too, so the frame is spelled out.
        let segment = append_unified_generation(&path, |wal| {
            let err = wal
                .append_prepare(ENVELOPE_SCHEMA_UNIFIED, &[0xc1; 16], &[cf_id], &[frame_put(b"short!!", b"lost")])
                .expect_err("no writer produces it");
            assert_eq!(err.kind(), "invalid_args", "{err}");
        });
        let (start, end) = (prefixed(cf_id, b"k0"), prefixed(cf_id, b"k8"));
        append_raw_unified_frame(
            &segment,
            &[
                raw_record(16, &[0xc1; 16], &cf_id.to_le_bytes()),
                // Seven bytes: one short of a prefix.
                raw_record(KIND_PUT, b"short!!", b"lost"),
                raw_record(KIND_RANGE_DELETE, &start, &end),
                raw_record(KIND_PUT, &prefixed(cf_id, b"k9"), b"v"),
            ],
        );
        if decided {
            let mut commit = first.to_le_bytes().to_vec();
            commit.extend_from_slice(&3u64.to_le_bytes());
            append_raw_unified_frame(&segment, &[raw_record(17, &[0xc1; 16], &commit)]);
        }
        for read_only in [true, false] {
            let mut opts = Options::new(&path);
            opts.unified_memtable = true;
            opts.merge_fns = vec![Arc::new(Concat)];
            opts.read_only = read_only;
            let err = DB::open(opts)
                .err()
                .unwrap_or_else(|| panic!("decided={decided}, read_only={read_only}: the frame was accepted"));
            assert_eq!(err.kind(), "corruption", "decided={decided}, read_only={read_only}: {err}");
            assert!(err.to_string().contains("family prefix"), "{err}");
        }
    }
}

/// The six keys the next tests seed and scan.
const SPAN_KEYS: [&str; 6] = ["a", "b", "c", "d", "e", "x"];

/// Family `d` with `a`..`d` at `old`.
fn seed_span_family(db: &DB) -> Arc<ColumnFamily> {
    let cf = db.create_column_family("d", ColumnFamilyConfig::default()).unwrap();
    for k in ["a", "b", "c", "d"] {
        db.put(&cf, k.as_bytes(), b"old", Duration::ZERO).unwrap();
    }
    cf
}

/// Prepare `delete_range(b, d); put(x)` under `id`.
fn prepare_span(db: &DB, cf: &Arc<ColumnFamily>, id: u8) {
    let mut t = db.begin();
    t.delete_range(cf, b"b", b"d").unwrap();
    t.put(cf, b"x", b"px", Duration::ZERO).unwrap();
    t.prepare(&[id; 16]).unwrap();
}

/// A prepared commit inserts no span-index markers; it tells the index that
/// everything below its block is stale (`note_overflow`). That has to be
/// enough for the transactions that began before it: a Snapshot writer under
/// the span and a Serializable reader of a covered key both lose, as they
/// would to the same range delete committed directly.
#[test]
fn older_snapshots_conflict_with_a_prepared_range_delete_once_committed() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_ranged_2pc(dir.path().to_str().unwrap());
    let cf = seed_span_family(&db);

    let mut snapshot_writer = db.begin_with_isolation(IsolationLevel::Snapshot);
    assert_eq!(snapshot_writer.get(&cf, b"a").unwrap(), b"old");
    let mut serializable_reader = db.begin_with_isolation(IsolationLevel::Serializable);
    assert_eq!(serializable_reader.get(&cf, b"c").unwrap(), b"old");

    prepare_span(&db, &cf, 1);
    db.commit_prepared(&[1; 16]).unwrap();

    snapshot_writer.put(&cf, b"c", b"late", Duration::ZERO).unwrap();
    let err = snapshot_writer.commit().expect_err("a write under a span committed after the snapshot");
    assert_eq!(err.kind(), "conflict", "{err}");

    serializable_reader.put(&cf, b"e", b"v", Duration::ZERO).unwrap();
    let err = serializable_reader.commit().expect_err("a read of a key the span has since deleted");
    assert_eq!(err.kind(), "conflict", "{err}");

    assert_eq!(family(&db, &cf, &SPAN_KEYS), rows(&[("a", "old"), ("d", "old"), ("x", "px")]));
    db.close().unwrap();
}

/// The decision is durable and the process dies before a record reaches the
/// memtable: replay installs the whole frame from the decision, the range
/// delete as a tombstone at its sequence — here from a prepare whose own
/// generation was already flushed.
#[test]
fn a_crash_between_the_decision_and_the_insert_replays_the_range_delete() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let first = {
        let db = open_ranged_2pc(&path);
        let cf = seed_span_family(&db);
        prepare_span(&db, &cf, 1);
        flush_unified(&db);
        let first = db.visible_seq_for_tests() + 1;
        db.commit_prepared_stop_after_decision_for_tests(&[1; 16]).unwrap();
        drop(db);
        first
    };
    for round in 0..2 {
        let db = open_ranged_2pc(&path);
        let cf = db.get_column_family("d").unwrap();
        assert!(db.list_prepared().is_empty(), "open {round}");
        assert!(
            db.visible_seq_for_tests() > first,
            "open {round}: the decision's block of two is reserved"
        );
        assert_eq!(
            family(&db, &cf, &SPAN_KEYS),
            rows(&[("a", "old"), ("d", "old"), ("x", "px")]),
            "open {round}"
        );
        if round == 0 {
            // Above the tombstone, and the span is free.
            db.put(&cf, b"c", b"new", Duration::ZERO).unwrap();
            db.delete(&cf, b"c").unwrap();
            db.sync_wal().unwrap();
            crash(db);
        } else {
            flush_unified(&db);
            db.compact(&cf).unwrap();
            assert_eq!(family(&db, &cf, &SPAN_KEYS), rows(&[("a", "old"), ("d", "old"), ("x", "px")]));
            db.close().unwrap();
        }
    }
}

/// The prepare in one generation, two flushes, the decision in a later one,
/// then a crash before the decision's generation is flushed — and a second
/// crash after the first recovery. Both generations are still on disk (the
/// pair retires together), both opens install the frame exactly once, and a
/// write made after the commit stays above the tombstone.
#[test]
fn a_range_delete_decided_generations_after_its_prepare_survives_two_crashes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let want = rows(&[("a", "old"), ("c", "new"), ("d", "old"), ("e", "v"), ("x", "px")]);
    {
        let db = open_ranged_2pc(&path);
        let cf = seed_span_family(&db);
        prepare_span(&db, &cf, 1);
        flush_unified(&db);
        db.put(&cf, b"e", b"v", Duration::ZERO).unwrap();
        flush_unified(&db);
        db.commit_prepared(&[1; 16]).unwrap();
        db.put(&cf, b"c", b"new", Duration::ZERO).unwrap();
        db.sync_wal().unwrap();
        assert_eq!(family(&db, &cf, &SPAN_KEYS), want);
        crash(db);
    }
    for round in 0..2 {
        let db = open_ranged_2pc(&path);
        let cf = db.get_column_family("d").unwrap();
        assert_eq!(family(&db, &cf, &SPAN_KEYS), want, "open {round}");
        assert!(db.list_prepared().is_empty(), "open {round}");
        if round == 0 {
            crash(db);
        } else {
            flush_unified(&db);
            db.compact(&cf).unwrap();
            assert_eq!(family(&db, &cf, &SPAN_KEYS), want, "compacted");
            db.close().unwrap();
        }
    }
    let db = open_ranged_2pc(&path);
    assert_eq!(family(&db, &db.get_column_family("d").unwrap(), &SPAN_KEYS), want, "reopened");
    db.close().unwrap();
}

/// A reserved span is ordered by its family's comparator, and after a crash
/// the registry has to find that comparator before the families are loaded —
/// by name, in the catalog's config blob, through `Options::comparators`.
/// Read in byte order `[m, d)` is empty and reserves nothing, so the keys
/// between them are the witness.
///
/// The reservation only: the prepare is aborted, not committed. What a
/// committed range delete does in a non-bytewise family under the unified
/// layout is the memtable's business and is pinned where that lives.
#[test]
fn a_recovered_span_is_ordered_by_a_registered_comparator() {
    fn descending() -> ondadb::ComparatorRef {
        Arc::new(ondadb::comparator::FnComparator::new("test.descending", |a: &[u8], b: &[u8]| {
            b.cmp(a)
        }))
    }
    let open = |path: &str| {
        let mut opts = Options::new(path);
        opts.unified_memtable = true;
        opts.comparators = vec![descending()];
        let db = DB::open(opts).unwrap();
        db.enable_format_capabilities(CAP_TXN_DECISIONS | CAP_RANGE_DELETES).unwrap();
        db
    };
    let check = |db: &DB, cf: &Arc<ColumnFamily>, stage: &str| {
        // Descending: [m, d) runs from m down to, not including, d.
        for inside in ["m", "k", "e"] {
            let err = db
                .put(cf, inside.as_bytes(), b"v", Duration::ZERO)
                .expect_err("inside the span under the family's order");
            assert_eq!(err.kind(), "conflict", "{stage}, {inside}: {err}");
        }
        for outside in ["n", "d", "a"] {
            db.put(cf, outside.as_bytes(), b"v", Duration::ZERO)
                .unwrap_or_else(|e| panic!("{stage}: {outside} is outside the span: {e}"));
        }
        // p > m > l: overlaps the span's start. d > a: starts at its end.
        assert_eq!(db.delete_range(cf, b"p", b"l").unwrap_err().kind(), "conflict", "{stage}");
        db.delete_range(cf, b"d", b"a").unwrap_or_else(|e| panic!("{stage}: [d, a) is beside the span: {e}"));
    };

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    {
        let db = open(&path);
        let cf = db
            .create_column_family(
                "r",
                ColumnFamilyConfig {
                    comparator_name: "test.descending".into(),
                    ..ColumnFamilyConfig::default()
                },
            )
            .unwrap();
        let mut t = db.begin();
        t.delete_range(&cf, b"m", b"d").unwrap();
        t.prepare(&[1; 16]).unwrap();
        check(&db, &cf, "live");
        db.sync_wal().unwrap();
        crash(db);
    }
    let db = open(&path);
    let cf = db.get_column_family("r").unwrap();
    assert_eq!(db.list_prepared().len(), 1);
    check(&db, &cf, "recovered");
    db.abort_prepared(&[1; 16]).unwrap();
    db.put(&cf, b"k", b"v", Duration::ZERO).expect("the abort released the span");
    db.close().unwrap();
}

/// A family in which a prepared transaction holds a span can be neither
/// dropped nor cleared — live, and again after a crash brought the
/// reservation back — whatever the frame's own family list says: recovery
/// answers from the records' prefixes, and the second frame here lists a
/// family it never writes while leaving out the one it does.
#[test]
fn drop_and_clear_are_refused_under_a_reserved_span() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let (d_id, other_id) = {
        let db = open_ranged_2pc(&path);
        let cf = seed_span_family(&db);
        let other = db.create_column_family("other", ColumnFamilyConfig::default()).unwrap();
        let listed = db.create_column_family("listed", ColumnFamilyConfig::default()).unwrap();
        let mut t = db.begin();
        t.delete_range(&cf, b"b", b"d").unwrap();
        t.prepare(&[1; 16]).unwrap();
        for (what, r) in [
            ("drop", db.drop_column_family("d")),
            ("clear", db.clear_column_family("d").map(|_| ())),
        ] {
            let err = r.expect_err(what);
            assert_eq!(err.kind(), "busy", "live {what}: {err}");
        }
        let ids = (other.id(), listed.id());
        db.sync_wal().unwrap();
        crash(db);
        (cf.id(), ids)
    };
    let (other_id, listed_id) = other_id;
    assert_ne!(d_id, other_id);
    // A second, hand-built prepare: a span in `other`, a list naming `listed`.
    let segment = append_unified_generation(&path, |_| {});
    append_raw_unified_frame(
        &segment,
        &[
            raw_record(16, &[2; 16], &listed_id.to_le_bytes()),
            raw_record(KIND_RANGE_DELETE, &prefixed(other_id, b"a"), &prefixed(other_id, b"z")),
        ],
    );

    let db = open_ranged_2pc(&path);
    assert_eq!(db.list_prepared().len(), 2);
    let by_id = |id: u8| db.list_prepared().into_iter().find(|p| p.id == [id; 16]).unwrap();
    assert_eq!(by_id(1).cf_ids, vec![d_id]);
    assert_eq!(by_id(2).cf_ids, vec![other_id], "the families the records name, not the list");
    for name in ["d", "other"] {
        for (what, r) in [
            ("drop", db.drop_column_family(name)),
            ("clear", db.clear_column_family(name).map(|_| ())),
        ] {
            let err = r.expect_err(what);
            assert_eq!(err.kind(), "busy", "recovered, {what} of {name}: {err}");
        }
    }
    // Listed and never written: nothing holds it.
    db.drop_column_family("listed").expect("no record of any prepare names it");

    let cf = db.get_column_family("d").unwrap();
    assert_eq!(db.put(&cf, b"c", b"v", Duration::ZERO).unwrap_err().kind(), "conflict");
    db.abort_prepared(&[1; 16]).unwrap();
    db.abort_prepared(&[2; 16]).unwrap();
    db.put(&cf, b"c", b"v", Duration::ZERO).unwrap();
    db.clear_column_family("d").expect("resolved: the clear is free");
    db.drop_column_family("other").expect("resolved: the drop is free");
    db.close().unwrap();
}

/// A range delete rolled back to a savepoint is not in the writeset: the
/// prepare writes no kind-5 record, takes no capability and reserves no span.
#[test]
fn a_rolled_back_range_delete_is_not_prepared() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let db = open_ranged_2pc(&path);
    let cf = seed_span_family(&db);
    let mut t = db.begin();
    t.put(&cf, b"a", b"n", Duration::ZERO).unwrap();
    t.set_savepoint("s").unwrap();
    t.delete_range(&cf, b"b", b"d").unwrap();
    t.rollback_to_savepoint("s").unwrap();
    t.put(&cf, b"c", b"n", Duration::ZERO).unwrap();
    t.prepare(&[1; 16]).unwrap();
    assert_eq!(db.format_capabilities() & CAP_PREPARED_RANGE_DELETES, 0);
    assert_eq!(durable_caps(&path) & CAP_PREPARED_RANGE_DELETES, 0);
    db.put(&cf, b"b", b"free", Duration::ZERO).expect("no span is held");
    db.commit_prepared(&[1; 16]).unwrap();
    assert_eq!(
        family(&db, &cf, &SPAN_KEYS),
        rows(&[("a", "n"), ("b", "free"), ("c", "n"), ("d", "old")])
    );
    db.close().unwrap();
}

/// 3.3 with 3.2 and 1.2: a pessimistic transaction holding a range delete
/// prepares like any other. Its range delete took no lock (3.3 is point locks
/// only), so the span's protection begins at the prepare, where it becomes a
/// reservation beside the one its locked key turns into.
#[test]
fn a_pessimistic_transaction_prepares_a_range_delete() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_ranged_2pc(dir.path().to_str().unwrap());
    let cf = seed_span_family(&db);
    let mut t = db.begin_pessimistic();
    t.put(&cf, b"x", b"px", Duration::ZERO).unwrap();
    t.delete_range(&cf, b"b", b"d").unwrap();
    t.prepare(&[1; 16]).unwrap();
    for key in ["c", "x"] {
        let err = db.put(&cf, key.as_bytes(), b"v", Duration::ZERO).unwrap_err();
        assert_eq!(err.kind(), "conflict", "{key}: {err}");
    }
    db.commit_prepared(&[1; 16]).unwrap();
    assert_eq!(family(&db, &cf, &SPAN_KEYS), rows(&[("a", "old"), ("d", "old"), ("x", "px")]));
    db.close().unwrap();
}

/// A commit decision and its prepare agree on how many records there are, or
/// nothing is installed. The decision's count is how far the watermark moves
/// and the prepare's record count is how many sequences the install takes, so
/// a disagreement is either records installed past the watermark — sequences
/// the next commits are then handed again — or a block reserved wider than
/// what was installed. Neither engine writes it (the count *is* the record
/// count), and wavesdb refuses it too: `Corruption`, at the open, both modes.
/// A decision whose block overflows the sequence space is refused the same
/// way, before any arithmetic touches it.
#[test]
fn a_commit_decision_that_disagrees_with_its_prepare_is_corruption() {
    // (first sequence, count) of the decision over a two-record prepare;
    // `None` stands for "the next free sequence".
    let cases: [(Option<u64>, u64, &str); 6] = [
        (None, 0, "a count of zero over two records"),
        (None, 1, "one record short"),
        (None, 3, "one record over"),
        (None, u64::MAX, "a count no prepare has"),
        (Some(u64::MAX), 2, "a block past the end of the sequence space"),
        (Some(u64::MAX - 1), 3, "a block one sequence too long"),
    ];
    for (at, count, what) in cases {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let (cf_id, first) = {
            let db = open_ranged_2pc(&path);
            let cf = db.create_column_family("a", ColumnFamilyConfig::default()).unwrap();
            db.put(&cf, b"k3", b"old", Duration::ZERO).unwrap();
            db.enable_format_capabilities(CAP_PREPARED_RANGE_DELETES).unwrap();
            db.sync_wal().unwrap();
            let at = (cf.id(), db.visible_seq_for_tests() + 1);
            crash(db);
            at
        };
        let segment = append_unified_generation(&path, |_| {});
        append_raw_unified_frame(
            &segment,
            &[
                raw_record(16, &[0xd0; 16], &cf_id.to_le_bytes()),
                raw_record(KIND_RANGE_DELETE, &prefixed(cf_id, b"k0"), &prefixed(cf_id, b"k8")),
                raw_record(KIND_PUT, &prefixed(cf_id, b"k9"), b"v"),
            ],
        );
        let mut commit = at.unwrap_or(first).to_le_bytes().to_vec();
        commit.extend_from_slice(&count.to_le_bytes());
        append_raw_unified_frame(&segment, &[raw_record(17, &[0xd0; 16], &commit)]);

        for read_only in [true, false] {
            let mut opts = Options::new(&path);
            opts.unified_memtable = true;
            opts.merge_fns = vec![Arc::new(Concat)];
            opts.read_only = read_only;
            let err = DB::open(opts)
                .err()
                .unwrap_or_else(|| panic!("{what}, read_only={read_only}: the open succeeded"));
            assert_eq!(err.kind(), "corruption", "{what}, read_only={read_only}: {err}");
        }
    }

    // The control: the same frames with the count the prepare has.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let (cf_id, first) = {
        let db = open_ranged_2pc(&path);
        let cf = db.create_column_family("a", ColumnFamilyConfig::default()).unwrap();
        db.put(&cf, b"k3", b"old", Duration::ZERO).unwrap();
        db.enable_format_capabilities(CAP_PREPARED_RANGE_DELETES).unwrap();
        db.sync_wal().unwrap();
        let at = (cf.id(), db.visible_seq_for_tests() + 1);
        crash(db);
        at
    };
    let segment = append_unified_generation(&path, |_| {});
    append_raw_unified_frame(
        &segment,
        &[
            raw_record(16, &[0xd0; 16], &cf_id.to_le_bytes()),
            raw_record(KIND_RANGE_DELETE, &prefixed(cf_id, b"k0"), &prefixed(cf_id, b"k8")),
            raw_record(KIND_PUT, &prefixed(cf_id, b"k9"), b"v"),
        ],
    );
    let mut commit = first.to_le_bytes().to_vec();
    commit.extend_from_slice(&2u64.to_le_bytes());
    append_raw_unified_frame(&segment, &[raw_record(17, &[0xd0; 16], &commit)]);
    let db = open_ranged_2pc(&path);
    let cf = db.get_column_family("a").unwrap();
    assert_eq!(db.visible_seq_for_tests(), first + 1);
    assert_eq!(family(&db, &cf, &["k3", "k9"]), rows(&[("k9", "v")]));
    db.close().unwrap();
}

// ---------------------------------------------------------------------------
// `alter_column_family` against the other writers of a family's config
// ---------------------------------------------------------------------------

/// `alter_column_family` and `add_partition_rule` both replace the whole
/// config blob (`SetCfConfig`). Racing, each must build its blob from the
/// other's result: every rule and the last tuning survive, live and after a
/// reopen.
#[test]
fn alter_racing_add_partition_rule_keeps_both() {
    use ondadb::format::CAP_MANIFEST_EDITS;
    use ondadb::{ColumnFamilyTuning, PartitionRule};
    for edits in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let db = Arc::new(DB::open(Options::new(path)).unwrap());
        let cf = db
            .create_column_family("default", ColumnFamilyConfig::default())
            .unwrap();
        if edits {
            db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
        }
        const N: u64 = 40;
        let rules = {
            let (db, cf) = (db.clone(), cf.clone());
            std::thread::spawn(move || {
                for i in 0..N {
                    db.add_partition_rule(
                        &cf,
                        PartitionRule {
                            prefix: format!("p{i:03}/").into_bytes(),
                            name: format!("p{i:03}"),
                        },
                    )
                    .unwrap();
                }
            })
        };
        let alters = {
            let (db, cf) = (db.clone(), cf.clone());
            std::thread::spawn(move || {
                for i in 1..=N {
                    db.alter_column_family(
                        &cf,
                        ColumnFamilyTuning::default()
                            .periodic_compaction_interval(Duration::from_secs(i))
                            .tombstone_density_min_entries(i),
                    )
                    .unwrap();
                }
            })
        };
        rules.join().unwrap();
        alters.join().unwrap();
        // And a rule change after the last alter: its blob must carry the
        // altered tuning, or the reopen reverts it.
        db.add_partition_rule(
            &cf,
            PartitionRule {
                prefix: b"last/".to_vec(),
                name: "last".into(),
            },
        )
        .unwrap();
        let check = |cfg: &ColumnFamilyConfig, when: &str| {
            assert_eq!(cfg.partition_rules.len() as u64, N + 1, "edits={edits} {when}: rules");
            assert_eq!(
                cfg.periodic_compaction_interval,
                Duration::from_secs(N),
                "edits={edits} {when}: tuning"
            );
            assert_eq!(cfg.tombstone_density_min_entries, N, "edits={edits} {when}");
        };
        check(&cf.config(), "live");
        // What a crash now would recover: `close` rewrites the catalog from
        // live state, which would hide a stale blob in the log.
        let durable = ondadb::manifest_edit::recover_catalog(dir.path()).unwrap();
        let blob = &durable.cfs.iter().find(|c| c.name == "default").unwrap().config;
        check(&ColumnFamilyConfig::decode(blob).unwrap(), "durable");
        drop(cf);
        Arc::try_unwrap(db).ok().unwrap().close().unwrap();
        let db = DB::open(Options::new(path)).unwrap();
        check(&db.column_family_config("default").unwrap(), "reopened");
        db.close().unwrap();
    }
}

/// An alter racing a drop either lands before the `DropCF` or is refused
/// with `NotFound` — nothing is appended after the drop, so the next open
/// replays cleanly and the family is gone. Once refused, always refused.
#[test]
fn alter_racing_drop_is_refused_and_leaves_no_stray_edit() {
    use ondadb::format::CAP_MANIFEST_EDITS;
    use ondadb::manifest_edit::{decode_records, edit_log_path, Op};
    use ondadb::ColumnFamilyTuning;
    for round in 0..8u64 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let db = Arc::new(DB::open(Options::new(path)).unwrap());
        // A second family keeps the catalog non-trivial after the drop.
        db.create_column_family("keep", ColumnFamilyConfig::default())
            .unwrap();
        let cf = db
            .create_column_family("doomed", ColumnFamilyConfig::default())
            .unwrap();
        db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
        let alters = {
            let (db, cf) = (db.clone(), cf.clone());
            std::thread::spawn(move || {
                let mut refused = false;
                for i in 1..=200u64 {
                    let r = db.alter_column_family(
                        &cf,
                        ColumnFamilyTuning::default().tombstone_density_min_entries(i),
                    );
                    match r {
                        Ok(_) => assert!(!refused, "an alter landed after a refusal"),
                        Err(e) => {
                            assert_eq!(e.kind(), "not_found", "{e}");
                            refused = true;
                        }
                    }
                }
                refused
            })
        };
        std::thread::sleep(Duration::from_micros(200 * round));
        db.drop_column_family("doomed").unwrap();
        assert!(alters.join().unwrap(), "the alters outlived the drop");
        // Nothing names the dropped family after its `DropCF`.
        let log = std::fs::read(edit_log_path(dir.path())).unwrap();
        let (records, _) = decode_records(&log).unwrap();
        let ops: Vec<&Op> = records.iter().flat_map(|r| r.edit.ops.iter()).collect();
        let dropped_at = ops
            .iter()
            .position(|op| matches!(op, Op::DropCf { name } if name == "doomed"))
            .expect("the drop is in the log");
        for op in &ops[dropped_at + 1..] {
            assert!(
                !matches!(op, Op::SetCfConfig { name, .. } if name == "doomed"),
                "round {round}: an alter was appended after the drop"
            );
        }
        drop(cf);
        Arc::try_unwrap(db).ok().unwrap().close().unwrap();
        let db = DB::open(Options::new(path)).unwrap();
        assert!(db.get_column_family("doomed").is_none());
        assert!(db.get_column_family("keep").is_some());
        db.close().unwrap();
    }
}

/// Managed sequence mode refuses every path that would allocate a sequence;
/// `alter_column_family` writes no data and takes none, so it is allowed,
/// and the managed catalog state it rewrites beside the config is untouched.
#[test]
fn managed_mode_allows_alter_column_family() {
    use ondadb::{ColumnFamilyTuning, Compression};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let managed = |path: &str| {
        let mut opts = Options::new(path);
        opts.managed_mode = true;
        DB::open(opts).unwrap()
    };
    let db = managed(path);
    let cf = db
        .create_column_family("c", ColumnFamilyConfig::default())
        .unwrap();
    let mut t = db.begin();
    t.put(&cf, b"k", b"v1", Duration::ZERO).unwrap();
    t.commit_at(10).unwrap();
    let altered = db
        .alter_column_family(
            &cf,
            ColumnFamilyTuning::default()
                .compression(Compression::Zstd)
                .tombstone_density_trigger(0.5),
        )
        .unwrap();
    assert_eq!(altered.compression, Compression::Zstd);
    let mut t = db.begin();
    t.put(&cf, b"k", b"v2", Duration::ZERO).unwrap();
    t.commit_at(11).unwrap();
    db.flush_memtable(&cf).unwrap();
    assert_eq!(db.get_at_seq(&cf, b"k", 10).unwrap(), b"v1");
    drop(cf);
    db.close().unwrap();

    let db = managed(path);
    let cfg = db.column_family_config("c").unwrap();
    assert_eq!(cfg.compression, Compression::Zstd);
    assert_eq!(cfg.tombstone_density_trigger, 0.5);
    let cf = db.get_column_family("c").unwrap();
    assert_eq!(db.get_at_seq(&cf, b"k", 11).unwrap(), b"v2");
    drop(cf);
    db.close().unwrap();
}
