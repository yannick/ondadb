//! An ingestion's sequence must not let a compaction bring a version back.
//!
//! An ingestion carries the sequence reserved at its *start*
//! (`src/ingest.rs`), but its table is installed at the top of L0 at its
//! *finish*. So a table can sit above data that is newer than it, and below
//! data that is older. Reads compare sequences and do not care. A bottom
//! compaction, though, drops a tombstone or an expired value — or folds an
//! operand chain onto no base — on the strength of "nothing older exists
//! outside my inputs", and that is exactly what an ingestion can make false.
//!
//! Found as an intermittent mismatch in the randomized oracle
//! (`column_family::tests::point_read_early_exit_matches_exhaustive`, step
//! 550): a batch read answered `NotFound` for a key deleted by an ingestion,
//! a background compaction then dropped that tombstone, and the per-key reads
//! that followed saw the memtable's older merge operand come back.

use std::sync::Arc;
use std::time::Duration;

use ondadb::{ColumnFamily, ColumnFamilyConfig, MergeOperator, OndaError, Options, DB};

#[derive(Debug)]
struct Concat;

impl MergeOperator for Concat {
    fn name(&self) -> &str {
        "test.ingest-resurrection.concat"
    }
    fn full_merge(
        &self,
        _key: &[u8],
        existing: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> Result<Vec<u8>, String> {
        let mut out = existing.map(<[u8]>::to_vec).unwrap_or_default();
        for op in operands {
            out.push(b'+');
            out.extend_from_slice(op);
        }
        Ok(out)
    }
}

fn open(dir: &std::path::Path) -> (DB, Arc<ColumnFamily>) {
    let mut opts = Options::new(dir.to_str().unwrap());
    opts.merge_fns = vec![Arc::new(Concat)];
    let db = DB::open(opts).unwrap();
    let cf = db
        .create_column_family(
            "p",
            ColumnFamilyConfig {
                // Only the compactions the test asks for.
                l1_file_count_trigger: 1 << 20,
                merge_operator_name: Some("test.ingest-resurrection.concat".into()),
                ..ColumnFamilyConfig::default()
            },
        )
        .unwrap();
    (db, cf)
}

fn assert_not_found(db: &DB, cf: &Arc<ColumnFamily>, key: &[u8], when: &str) {
    let got = db.get(cf, key);
    assert!(
        matches!(got, Err(OndaError::NotFound)),
        "{when}: {:?} came back as {:?}",
        String::from_utf8_lossy(key),
        got.map(|v| String::from_utf8_lossy(&v).into_owned())
    );
}

/// The CI failure's shape: an older version in the memtable, an ingested
/// tombstone newer than it in L0, and a compaction that takes L0 to the
/// bottom while the memtable still holds the older version.
#[test]
fn an_ingested_tombstone_survives_compaction_over_an_older_memtable_version() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open(dir.path());
    db.put(&cf, b"k", b"old", Duration::ZERO).unwrap();
    db.merge(&cf, b"m", b"op").unwrap();
    let mut ing = db.start_ingestion(&cf).unwrap();
    ing.write_tombstone(b"k").unwrap();
    ing.write_tombstone(b"m").unwrap();
    ing.finish().unwrap();
    assert_not_found(&db, &cf, b"k", "before the compaction");
    assert_not_found(&db, &cf, b"m", "before the compaction");

    db.compact(&cf).unwrap();
    assert_not_found(&db, &cf, b"k", "after the compaction");
    assert_not_found(&db, &cf, b"m", "after the compaction");

    // And once the older version has followed it down.
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    assert_not_found(&db, &cf, b"k", "after flushing the memtable");
    assert_not_found(&db, &cf, b"m", "after flushing the memtable");

    db.close().unwrap();
    let (db, cf) = open_existing(dir.path());
    assert_not_found(&db, &cf, b"k", "after reopening");
    assert_not_found(&db, &cf, b"m", "after reopening");
    db.close().unwrap();
}

/// The same with an expired ingested value instead of a tombstone: the bottom
/// TTL drop must not hand the key back to the version the value replaced.
#[test]
fn an_expired_ingested_value_survives_compaction_over_an_older_memtable_version() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open(dir.path());
    db.put(&cf, b"k", b"old", Duration::ZERO).unwrap();
    let mut ing = db.start_ingestion(&cf).unwrap();
    ing.write(b"k", b"ingested", Duration::from_nanos(1))
        .unwrap();
    ing.finish().unwrap();
    // Past the coarse read clock's resolution, so every read sees it expired.
    std::thread::sleep(Duration::from_millis(50));
    assert_not_found(&db, &cf, b"k", "before the compaction");

    db.compact(&cf).unwrap();
    assert_not_found(&db, &cf, b"k", "after the compaction");
    db.close().unwrap();
}

/// A delete committed while the ingestion is still loading is newer than
/// everything it loads. A compaction that runs before the ingestion finishes
/// must not drop it: the ingested value it hides arrives afterwards.
#[test]
fn a_delete_committed_during_an_ingestion_still_hides_the_ingested_value() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open(dir.path());
    let mut ing = db.start_ingestion(&cf).unwrap();
    db.delete(&cf, b"k").unwrap();
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    ing.write(b"k", b"ingested", Duration::ZERO).unwrap();
    ing.finish().unwrap();
    assert_not_found(&db, &cf, b"k", "after the ingestion");
    db.compact(&cf).unwrap();
    assert_not_found(&db, &cf, b"k", "after a second compaction");
    db.close().unwrap();
}

/// The merge form: an operand committed during the ingestion stacks on the
/// ingested base. Folding it at the bottom before the base arrives would fold
/// it onto nothing.
#[test]
fn an_operand_committed_during_an_ingestion_folds_onto_the_ingested_base() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = open(dir.path());
    let mut ing = db.start_ingestion(&cf).unwrap();
    db.merge(&cf, b"k", b"op").unwrap();
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    ing.write(b"k", b"base", Duration::ZERO).unwrap();
    ing.finish().unwrap();
    assert_eq!(
        db.get(&cf, b"k").unwrap(),
        b"base+op",
        "after the ingestion"
    );
    db.compact(&cf).unwrap();
    assert_eq!(
        db.get(&cf, b"k").unwrap(),
        b"base+op",
        "after a second compaction"
    );
    db.close().unwrap();
}

fn open_existing(dir: &std::path::Path) -> (DB, Arc<ColumnFamily>) {
    let mut opts = Options::new(dir.to_str().unwrap());
    opts.merge_fns = vec![Arc::new(Concat)];
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("p").unwrap();
    (db, cf)
}
