//! A stamped table's range fragments lie in its partition (yoloDB 0.24, spec
//! `semantics.md` § Partitions and parts).
//!
//! A bottom compaction that cuts on partitions used to clip each output's
//! fragments to the interval the output owns, `[its first key, the next
//! output's first key)`, which reaches past the partition into the gap before
//! the next one. A fragment survives at the bottom only while something still
//! needs what it masks (here a snapshot), and such a fragment then travelled
//! with a detached part: attached elsewhere, it deleted keys outside the
//! part. Compaction now cuts fragments at partition regions, and attach
//! stamps a table only when its fragments lie in one region too.

use std::sync::Arc;
use std::time::Duration;

use ondadb::format::CAP_RANGE_DELETES;
use ondadb::{ColumnFamily, ColumnFamilyConfig, OndaError, Options, PartitionRule, DB};

fn rules(rules: &[(&str, &str)]) -> ColumnFamilyConfig {
    ColumnFamilyConfig {
        partition_rules: rules
            .iter()
            .map(|(prefix, name)| PartitionRule {
                prefix: prefix.as_bytes().to_vec(),
                name: name.to_string(),
            })
            .collect(),
        ..ColumnFamilyConfig::default()
    }
}

fn open(dir: &std::path::Path) -> DB {
    let db = DB::open(Options::new(dir.to_str().unwrap())).unwrap();
    db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
    db
}

fn put(db: &DB, cf: &Arc<ColumnFamily>, key: &str, value: &str) {
    db.put(cf, key.as_bytes(), value.as_bytes(), Duration::ZERO).unwrap();
}

fn get(db: &DB, cf: &Arc<ColumnFamily>, key: &str) -> Option<String> {
    match db.get(cf, key.as_bytes()) {
        Ok(v) => Some(String::from_utf8(v).unwrap()),
        Err(OndaError::NotFound) => None,
        Err(e) => panic!("get {key}: {e:?}"),
    }
}

/// Partitions `a` (`a/`) and `b` (`b/`), with `[a/2, b/2)` deleted while a
/// snapshot keeps the deleted versions, then compacted to the bottom: the
/// fragment stays, and covers the gap `a0`..`b/` and the start of `b`.
fn source_with_bottom_fragment(db: &DB, cfg: ColumnFamilyConfig) -> Arc<ColumnFamily> {
    let cf = db.create_column_family("events", cfg).unwrap();
    for k in ["a/1", "a/2", "b/1", "b/2"] {
        put(db, &cf, k, "v");
    }
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    let snapshot = db.snapshot();
    db.delete_range(&cf, b"a/2", b"b/2").unwrap();
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    drop(snapshot);
    // The reads the fragment owes, before any part moves.
    assert_eq!(get(db, &cf, "a/1").as_deref(), Some("v"));
    assert_eq!(get(db, &cf, "a/2"), None);
    assert_eq!(get(db, &cf, "b/1"), None);
    assert_eq!(get(db, &cf, "b/2").as_deref(), Some("v"));
    cf
}

/// The bug: part `a`, attached into another database, deleted that
/// database's `a3` (the default partition) and `b/0` (partition `b`).
#[test]
fn an_attached_part_deletes_nothing_outside_its_partition() {
    let tmp = tempfile::tempdir().unwrap();
    let src = open(&tmp.path().join("src"));
    let cf = source_with_bottom_fragment(&src, rules(&[("a/", "a"), ("b/", "b")]));
    let detached = src.detach_part(&cf, "a").unwrap();

    let dst = open(&tmp.path().join("dst"));
    let other = dst.create_column_family("events", rules(&[("a/", "a"), ("b/", "b")])).unwrap();
    put(&dst, &other, "a3", "keep");
    put(&dst, &other, "b/0", "keep");
    // An attached table must not be newer than the database it joins.
    for i in 0..64 {
        put(&dst, &other, &format!("z/{i:02}"), "filler");
    }
    dst.attach_part(&other, &detached.dir).unwrap();

    assert_eq!(get(&dst, &other, "a/1").as_deref(), Some("v"), "the part's own key");
    assert_eq!(get(&dst, &other, "a/2"), None, "the part's own delete");
    assert_eq!(get(&dst, &other, "a3").as_deref(), Some("keep"), "a default-partition key");
    assert_eq!(get(&dst, &other, "b/0").as_deref(), Some("keep"), "a key of partition b");
}

/// Re-attached into its own family, the part comes back stamped (its
/// fragments lie in its partition), and the reads are what they were.
#[test]
fn a_reattached_part_comes_back_stamped() {
    let tmp = tempfile::tempdir().unwrap();
    let db = open(tmp.path());
    let cf = source_with_bottom_fragment(&db, rules(&[("a/", "a"), ("b/", "b")]));
    let detached = db.detach_part(&cf, "a").unwrap();
    assert!(!db.list_partitions(&cf).iter().any(|p| p.partition == "a"));
    db.attach_part(&cf, &detached.dir).unwrap();
    assert!(
        db.list_partitions(&cf).iter().any(|p| p.partition == "a"),
        "partitions after the re-attach: {:?}",
        db.list_partitions(&cf)
    );
    db.export_part(&cf, "a").expect("a stamped part exports");
    assert_eq!(get(&db, &cf, "a/1").as_deref(), Some("v"));
    assert_eq!(get(&db, &cf, "a/2"), None);
    assert_eq!(get(&db, &cf, "b/1"), None);
    assert_eq!(get(&db, &cf, "b/2").as_deref(), Some("v"));
}

/// A partition with no point key in the job still gets its piece of a
/// fragment, as a stamped fragments-only table; the default partition's piece
/// is unstamped. Every read stays what the delete made it.
#[test]
fn a_partition_without_points_gets_a_fragments_only_table() {
    let tmp = tempfile::tempdir().unwrap();
    let db = open(tmp.path());
    let cf = db
        .create_column_family("events", rules(&[("a/", "a"), ("c/", "c"), ("e/", "e")]))
        .unwrap();
    for k in ["a/1", "a/2", "c/1", "e/1", "e/2"] {
        put(&db, &cf, k, "v");
    }
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    let snapshot = db.snapshot();
    // Covers a/2, the gap, all of c (whose only key goes), the gap, e/1.
    db.delete_range(&cf, b"a/2", b"e/2").unwrap();
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    drop(snapshot);
    for (k, want) in [("a/1", Some("v")), ("a/2", None), ("c/1", None), ("e/1", None), ("e/2", Some("v"))] {
        assert_eq!(get(&db, &cf, k).as_deref(), want, "{k}");
    }
    // Partition c is a part (of a fragment only), and detaching it takes
    // nothing that is not c's: a and e are untouched.
    let names: Vec<_> = db.list_partitions(&cf).into_iter().map(|p| p.partition).collect();
    assert!(names.contains(&"c".to_string()), "partitions: {names:?}");
    db.detach_part(&cf, "c").unwrap();
    for (k, want) in [("a/1", Some("v")), ("a/2", None), ("e/1", None), ("e/2", Some("v"))] {
        assert_eq!(get(&db, &cf, k).as_deref(), want, "{k} after detaching c");
    }
}

/// Attach stamps a table only when its fragments lie in one partition too:
/// a part cut by a wider rule (`a`) attached under a narrower one (`a/`)
/// carries a fragment past the narrower partition and stays unstamped.
#[test]
fn attach_does_not_stamp_a_table_whose_fragments_leave_the_partition() {
    let tmp = tempfile::tempdir().unwrap();
    let src = open(&tmp.path().join("src"));
    let cf = src.create_column_family("events", rules(&[("a", "a")])).unwrap();
    for k in ["a/1", "a/2"] {
        put(&src, &cf, k, "v");
    }
    src.flush_memtable(&cf).unwrap();
    src.compact(&cf).unwrap();
    let snapshot = src.snapshot();
    src.delete_range(&cf, b"a/2", b"a5").unwrap();
    src.flush_memtable(&cf).unwrap();
    src.compact(&cf).unwrap();
    drop(snapshot);
    let detached = src.detach_part(&cf, "a").unwrap();

    let dst = open(&tmp.path().join("dst"));
    let other = dst.create_column_family("events", rules(&[("a/", "a")])).unwrap();
    for i in 0..64 {
        put(&dst, &other, &format!("z/{i:02}"), "filler");
    }
    dst.attach_part(&other, &detached.dir).unwrap();
    assert!(
        !dst.list_partitions(&other).iter().any(|p| p.partition == "a"),
        "a table whose fragment reaches a0..a5 must not be stamped a: {:?}",
        dst.list_partitions(&other)
    );
    assert!(matches!(dst.export_part(&other, "a"), Err(OndaError::NotFound)));
    assert_eq!(get(&dst, &other, "a/1").as_deref(), Some("v"));
    assert_eq!(get(&dst, &other, "a/2"), None);
}

/// A family that partitions under a comparator that does not order keys by
/// bytes refuses range deletes: its partitions have no bounds a fragment can
/// carry.
#[test]
fn a_partitioned_family_with_a_non_bytewise_comparator_refuses_range_deletes() {
    let tmp = tempfile::tempdir().unwrap();
    let db = open(tmp.path());
    let partitioned = db
        .create_column_family(
            "rev",
            ColumnFamilyConfig {
                comparator_name: "reverse".into(),
                ..rules(&[("a/", "a")])
            },
        )
        .unwrap();
    assert!(matches!(
        db.delete_range(&partitioned, b"a/9", b"a/1"),
        Err(OndaError::InvalidArgs(_))
    ));
    let plain = db
        .create_column_family(
            "rev-plain",
            ColumnFamilyConfig {
                comparator_name: "reverse".into(),
                ..ColumnFamilyConfig::default()
            },
        )
        .unwrap();
    db.delete_range(&plain, b"a/9", b"a/1").unwrap();
}
