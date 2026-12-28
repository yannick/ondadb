//! A clear of a family with a detached part, killed at every boundary
//! (yolodb-format `spec/semantics.md` § Clearing a family; `clear_journal`).
//!
//! The child process opens a family with partition `p` detached (its
//! directory `detached/p`), keys outside the part in a table and in the WAL
//! tail, and is killed inside `clear_column_family` at one `ClearPoint`, in
//! each layout and with and without the edit log. Each reopen must find one of
//! two states and nothing between them:
//!
//! - **not cleared**: the family's keys are all there, `detached/p` is where
//!   the detach left it and attaches back, bringing the part's keys;
//! - **cleared**: the family is empty, no `detached` and no journal remain,
//!   and a new detach of `p` succeeds (a leftover `detached/p` would refuse
//!   it).
//!
//! The kill is `process::exit` from inside the clear: no close, no `Drop`.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ondadb::{ClearPoint, ColumnFamily, ColumnFamilyConfig, Options, PartitionRule, DB};

const DIR_ENV: &str = "ONDA_CLEAR_DETACHED_DIR";
const MODE_ENV: &str = "ONDA_CLEAR_DETACHED_MODE";
const ZERO: Duration = Duration::ZERO;

fn cfg() -> ColumnFamilyConfig {
    ColumnFamilyConfig {
        partition_rules: vec![PartitionRule {
            prefix: b"p/".to_vec(),
            name: "p".into(),
        }],
        min_levels: 2,
        l1_file_count_trigger: 1,
        ..ColumnFamilyConfig::default()
    }
}

fn options(dir: &Path, unified: bool) -> Options {
    let mut o = Options::new(dir.to_str().unwrap());
    o.unified_memtable = unified;
    o
}

fn get(db: &DB, cf: &Arc<ColumnFamily>, key: &str) -> Option<Vec<u8>> {
    match db.get(cf, key.as_bytes()) {
        Ok(v) => Some(v),
        Err(e) if e.kind() == "not_found" => None,
        Err(e) => panic!("get {key}: {e}"),
    }
}

/// The child: `<point>:<layout>:<catalog>`.
#[test]
fn clear_detached_crash_helper() {
    let (Ok(dir), Ok(mode)) = (std::env::var(DIR_ENV), std::env::var(MODE_ENV)) else {
        return;
    };
    let dir = Path::new(&dir);
    let mut parts = mode.split(':');
    let point = match parts.next() {
        Some("journaling") => ClearPoint::Journaling,
        Some("journaled") => ClearPoint::Journaled,
        Some("publishing") => ClearPoint::Publishing,
        Some("durable") => ClearPoint::Durable,
        Some("wiped") => ClearPoint::Wiped,
        other => panic!("unknown point {other:?}"),
    };
    let unified = parts.next() == Some("unified");
    let edits = parts.next() == Some("edits");
    let db = DB::open(options(dir, unified)).unwrap();
    if edits {
        db.enable_format_capabilities(ondadb::format::CAP_MANIFEST_EDITS)
            .unwrap();
    }
    let cf = db.create_column_family("default", cfg()).unwrap();
    for k in ["p/1", "p/2", "k1"] {
        db.put(&cf, k.as_bytes(), b"old", ZERO).unwrap();
    }
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    db.detach_part(&cf, "p").unwrap();
    db.put(&cf, b"k2", b"old", ZERO).unwrap();
    db.sync_wal().unwrap();
    let _ = db.clear_column_family_observed("default", &|at| {
        if at == point {
            std::process::exit(0);
        }
    });
    unreachable!("the clear returned past its crash point");
}

fn run(dir: &Path, mode: &str) {
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["clear_detached_crash_helper", "--exact", "--nocapture"])
        .env(DIR_ENV, dir.to_str().unwrap())
        .env(MODE_ENV, mode)
        .status()
        .expect("spawn the crash helper");
    assert!(status.success(), "{mode}: the crash helper failed");
}

/// The names in the family directory that belong to detached parts.
fn detached_names(dir: &Path) -> Vec<String> {
    let mut out: Vec<String> = std::fs::read_dir(dir.join("cf-default"))
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("detached"))
        .collect();
    out.sort();
    out
}

fn check(mode: &str, cleared: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    run(dir, mode);
    let unified = mode.split(':').nth(1) == Some("unified");
    let db = DB::open(options(dir, unified)).unwrap();
    let cf = db.get_column_family("default").expect("the family survives either way");
    if cleared {
        assert_eq!(detached_names(dir), Vec::<String>::new(), "{mode}: parts left behind");
        for k in ["k1", "k2", "p/1", "p/2"] {
            assert_eq!(get(&db, &cf, k), None, "{mode}: {k} came back");
        }
        // Nothing stands in the way of the next detach of the same partition.
        db.put(&cf, b"p/9", b"new", ZERO).unwrap();
        db.flush_memtable(&cf).unwrap();
        db.compact(&cf).unwrap();
        let part = db.detach_part(&cf, "p").unwrap();
        db.attach_part(&cf, &part.dir).unwrap();
        assert_eq!(get(&db, &cf, "p/9").as_deref(), Some(&b"new"[..]), "{mode}");
    } else {
        assert_eq!(detached_names(dir), vec!["detached".to_string()], "{mode}: the journal stayed");
        for k in ["k1", "k2"] {
            assert_eq!(get(&db, &cf, k).as_deref(), Some(&b"old"[..]), "{mode}: {k}");
        }
        assert_eq!(get(&db, &cf, "p/1"), None, "{mode}: the part is detached");
        db.attach_part(&cf, dir.join("cf-default").join("detached").join("p"))
            .unwrap();
        for k in ["p/1", "p/2"] {
            assert_eq!(get(&db, &cf, k).as_deref(), Some(&b"old"[..]), "{mode}: {k}");
        }
    }
    db.close().unwrap();
}

/// Killed before the catalog change: the family is untouched and its part
/// comes back, whether or not the journal had been made.
#[test]
fn a_clear_killed_before_its_edit_keeps_the_detached_part() {
    for layout in ["percf", "unified"] {
        for catalog in ["edits", "snapshot"] {
            for point in ["journaling", "journaled"] {
                check(&format!("{point}:{layout}:{catalog}"), false);
            }
            // Without the edit log the publish step runs before the snapshot
            // that makes the change durable.
            if catalog == "snapshot" {
                check(&format!("publishing:{layout}:{catalog}"), false);
            }
        }
    }
}

/// Killed once the catalog change is durable: the family is cleared and the
/// part is gone, whether or not the journal had been removed.
#[test]
fn a_clear_killed_after_its_edit_takes_the_detached_part() {
    for layout in ["percf", "unified"] {
        for catalog in ["edits", "snapshot"] {
            for point in ["durable", "wiped"] {
                check(&format!("{point}:{layout}:{catalog}"), true);
            }
            if catalog == "edits" {
                check(&format!("publishing:{layout}:{catalog}"), true);
            }
        }
    }
}

/// A clear that completes takes the part too, and leaves no journal.
#[test]
fn a_clear_takes_the_detached_part() {
    for unified in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let db = DB::open(options(dir, unified)).unwrap();
        let cf = db.create_column_family("default", cfg()).unwrap();
        db.put(&cf, b"p/1", b"old", ZERO).unwrap();
        db.flush_memtable(&cf).unwrap();
        db.compact(&cf).unwrap();
        db.detach_part(&cf, "p").unwrap();
        let before = cf.id();
        let cf = db.clear_column_family("default").unwrap();
        assert_ne!(cf.id(), before, "a clear keeps no id (unified {unified})");
        assert_eq!(detached_names(dir), Vec::<String>::new());
        db.close().unwrap();
    }
}
