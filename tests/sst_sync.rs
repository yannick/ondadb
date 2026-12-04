//! `Options::sst_sync_follows_wal`: new tables of a family whose WAL is not
//! synced are not synced either, and nothing else changes.
//!
//! The observable is `DB::table_sync_count`, the count of tables a flush or
//! compaction made durable (klog, vlog and directory). Without the option it
//! advances with every table whatever the WAL does, which is invariant 1 of
//! AGENTS.md; with it, only for families whose WAL is synced.

use std::ops::Bound::Unbounded;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ondadb::config::SyncMode;
use ondadb::{ColumnFamily, ColumnFamilyConfig, Options, DB};

const ZERO: Duration = Duration::ZERO;

fn open(path: &Path, unified: Option<SyncMode>, follow: bool) -> DB {
    let mut o = Options::new(path.to_str().unwrap());
    o.sst_sync_follows_wal = follow;
    if let Some(mode) = unified {
        o.unified_memtable = true;
        o.unified_memtable_sync_mode = mode;
    }
    DB::open(o).unwrap()
}

fn family(db: &DB, name: &str, mode: SyncMode) -> Arc<ColumnFamily> {
    db.create_column_family(
        name,
        ColumnFamilyConfig {
            sync_mode: mode,
            ..ColumnFamilyConfig::default()
        },
    )
    .unwrap()
}

/// Two flushed tables and a compaction of them; every key reads back.
fn two_flushes_and_a_compaction(db: &DB, cf: &Arc<ColumnFamily>, unified: bool) {
    for round in 0..2u8 {
        for i in 0..50u8 {
            db.put(cf, &[b'k', i], &[round, i], ZERO).unwrap();
        }
        if unified {
            db.rotate_unified_for_tests();
            while db.pending_flushes_for_tests() != 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        } else {
            db.flush_memtable(cf).unwrap();
        }
    }
    db.compact_range(cf, Unbounded, Unbounded).unwrap();
    for i in 0..50u8 {
        assert_eq!(db.get(cf, &[b'k', i]).unwrap(), vec![1, i]);
    }
}

/// The default: a table is synced before its catalog edit even when the WAL
/// is never synced.
#[test]
fn tables_are_synced_by_default_whatever_the_wal_does() {
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path(), unified.then_some(SyncMode::None), false);
        let cf = family(&db, "c", SyncMode::None);
        two_flushes_and_a_compaction(&db, &cf, unified);
        // Two flushes and at least one compaction output.
        assert!(
            db.table_sync_count() >= 3,
            "unified={unified}: {}",
            db.table_sync_count()
        );
        db.close().unwrap();
    }
}

/// Opted in, a family whose WAL is not synced writes no synced table, from a
/// flush or from a compaction — and the database still closes, reopens and
/// reads, because nothing but the fsync was skipped.
#[test]
fn an_unsynced_wal_takes_its_tables_with_it() {
    for unified in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path(), unified.then_some(SyncMode::None), true);
        let cf = family(&db, "c", SyncMode::None);
        two_flushes_and_a_compaction(&db, &cf, unified);
        assert_eq!(db.table_sync_count(), 0, "unified={unified}");
        db.close().unwrap();

        let db = open(dir.path(), unified.then_some(SyncMode::None), true);
        let cf = db.get_column_family("c").unwrap();
        for i in 0..50u8 {
            assert_eq!(
                db.get(&cf, &[b'k', i]).unwrap(),
                vec![1, i],
                "unified={unified}"
            );
        }
        db.close().unwrap();
    }
}

/// The option follows the WAL the family commits through. Per family, that
/// is its own `sync_mode`: a `Full` family beside a `None` one keeps its
/// tables synced. `Interval` is a synced WAL too.
#[test]
fn a_synced_wal_keeps_its_tables_synced() {
    for mode in [SyncMode::Full, SyncMode::Interval] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path(), None, true);
        let loose = family(&db, "loose", SyncMode::None);
        two_flushes_and_a_compaction(&db, &loose, false);
        assert_eq!(db.table_sync_count(), 0, "{mode:?}");
        let strict = family(&db, "strict", mode);
        two_flushes_and_a_compaction(&db, &strict, false);
        assert!(
            db.table_sync_count() >= 3,
            "{mode:?}: {}",
            db.table_sync_count()
        );
        db.close().unwrap();
    }
}

/// In the unified layout the WAL is the shared one, so its mode decides and
/// the family's own `sync_mode` does not.
#[test]
fn the_unified_layout_follows_the_shared_wal() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), Some(SyncMode::Full), true);
    let cf = family(&db, "c", SyncMode::None);
    two_flushes_and_a_compaction(&db, &cf, true);
    assert!(db.table_sync_count() >= 3, "{}", db.table_sync_count());
    db.close().unwrap();

    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), Some(SyncMode::None), true);
    let cf = family(&db, "c", SyncMode::Full);
    two_flushes_and_a_compaction(&db, &cf, true);
    assert_eq!(db.table_sync_count(), 0);
    db.close().unwrap();
}
