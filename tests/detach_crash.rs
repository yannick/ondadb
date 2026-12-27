//! The detach crash matrix (yoloDB 0.24, spec § P.6): a child process opens
//! a database, starts a detach, and dies at one durability boundary with the
//! database open; the parent then checks what the next open, a retry and an
//! attach of the directory make of it, row by row.
//!
//! A test that only dropped the handle would not be a crash test — `Drop`
//! closes — so every row kills a child (`std::process::exit` inside the
//! observer, which runs no destructor), as `tests/managed_mode.rs` and
//! `tests/format_upgrade.rs` do.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ondadb::format::CAP_MANIFEST_EDITS;
use ondadb::{
    ColumnFamily, ColumnFamilyConfig, DetachPhase, DetachPhaseEvent, DetachPhaseObserver,
    OndaError, Options, PartitionRule, DB, DETACH_INCOMPLETE_MARKER,
};

const DIR_ENV: &str = "ONDADB_DETACH_CRASH_DIR";
const SCENARIO_ENV: &str = "ONDADB_DETACH_CRASH_SCENARIO";

fn parts_cfg() -> ColumnFamilyConfig {
    ColumnFamilyConfig {
        partition_rules: vec![
            PartitionRule {
                prefix: b"img/".to_vec(),
                name: "img".into(),
            },
            PartitionRule {
                prefix: b"log/".to_vec(),
                name: "log".into(),
            },
        ],
        l1_file_count_trigger: 1,
        ..ColumnFamilyConfig::default()
    }
}

fn big() -> Vec<u8> {
    // Past the klog threshold, so the part's table carries a vlog and a
    // detach links two files per table.
    vec![0x42u8; 4096]
}

fn materialize(db: &DB, cf: &Arc<ColumnFamily>) {
    for i in 0..5u32 {
        db.put(cf, format!("img/{i:03}").as_bytes(), b"IMG", Duration::ZERO)
            .unwrap();
        db.put(cf, format!("log/{i:03}").as_bytes(), b"LOG", Duration::ZERO)
            .unwrap();
    }
    db.put(cf, b"img/big", &big(), Duration::ZERO).unwrap();
    db.flush_memtable(cf).unwrap();
    db.compact(cf).unwrap();
}

fn assert_img(db: &DB, cf: &Arc<ColumnFamily>) {
    for i in 0..5u32 {
        assert_eq!(
            db.get(cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG"
        );
    }
    assert_eq!(db.get(cf, b"img/big").unwrap(), big());
}

fn img_listed(db: &DB, cf: &Arc<ColumnFamily>) -> bool {
    db.list_partitions(cf).iter().any(|p| p.partition == "img")
}

fn detached_dir(path: &str) -> PathBuf {
    Path::new(path).join("cf-default/detached/img")
}

/// Every phase a row can die at, by name.
fn phase_named(name: &str) -> DetachPhase {
    match name {
        "collected" => DetachPhase::Collected,
        "dir_created" => DetachPhase::DirCreated,
        "marker_written" => DetachPhase::MarkerWritten,
        "linked_first" => DetachPhase::Linked {
            file_index: 1,
            file_count: 2,
        },
        "links_synced" => DetachPhase::LinksSynced,
        "marker_removed" => DetachPhase::MarkerRemoved,
        "committed" => DetachPhase::Committed,
        "originals_retired" => DetachPhase::OriginalsRetired,
        other => panic!("unknown phase {other}"),
    }
}

struct DieAt(DetachPhase);

impl DetachPhaseObserver for DieAt {
    fn observe(&self, event: &DetachPhaseEvent<'_>) -> ondadb::Result<()> {
        if event.phase == self.0 {
            // No destructor runs: the database dies open, mid-detach.
            std::process::exit(0);
        }
        Ok(())
    }
}

/// Not a test: the child half of every row. A no-op unless the environment
/// names a scenario.
#[test]
fn detach_crash_helper() {
    let (Ok(path), Ok(scenario)) = (std::env::var(DIR_ENV), std::env::var(SCENARIO_ENV)) else {
        return;
    };
    let (phase, catalog) = scenario.split_once(':').unwrap();
    let db = DB::open(Options::new(&path)).unwrap();
    match phase {
        // Materialize the parts and die without detaching: the next open
        // recovers a sequence the catalog on disk does not record.
        "prime" => {
            if catalog == "edits" {
                db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
            }
            let cf = db.create_column_family("default", parts_cfg()).unwrap();
            materialize(&db, &cf);
            std::process::exit(0);
        }
        // A second life: detach the part that holds the newest sequence,
        // and die right after the commit.
        "reopen_detach" => {
            let cf = db.get_column_family("default").unwrap();
            let _ = db.detach_part_observed(&cf, "img", &DieAt(DetachPhase::Committed));
            panic!("the detach passed its commit without dying");
        }
        _ => {}
    }
    if catalog == "edits" {
        db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
    }
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize(&db, &cf);
    let _ = db.detach_part_observed(&cf, "img", &DieAt(phase_named(phase)));
    panic!("the detach passed {phase} without dying");
}

/// Held by every test of this binary that spawns a child, for its whole
/// body: a child forked while another test holds a `LOCK` keeps a copy of
/// the descriptor until it execs (see `tests/managed_mode.rs`).
static FORKS: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn crash_at(path: &str, phase: &str, edits: bool) {
    let catalog = if edits { "edits" } else { "snapshot" };
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["detach_crash_helper", "--exact", "--nocapture"])
        .env(DIR_ENV, path)
        .env(SCENARIO_ENV, format!("{phase}:{catalog}"))
        .status()
        .expect("spawn the crash helper");
    assert!(status.success(), "crash helper failed at {phase}");
}

/// What `detached/img` holds after the crash.
#[derive(Debug, PartialEq, Eq)]
enum Dir {
    Absent,
    Empty,
    Marked,
    Complete,
}

fn dir_state(path: &str) -> Dir {
    let d = detached_dir(path);
    let Ok(entries) = std::fs::read_dir(&d) else {
        return Dir::Absent;
    };
    let names: Vec<String> = entries
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    if names.is_empty() {
        Dir::Empty
    } else if names.iter().any(|n| n == DETACH_INCOMPLETE_MARKER) {
        Dir::Marked
    } else {
        Dir::Complete
    }
}

/// One row: what the catalog and the directory say, and what the next open,
/// a retry, and an attach of the directory do.
struct Row {
    phase: &'static str,
    listed: bool,
    dir: Dir,
}

const ROWS: &[Row] = &[
    Row {
        phase: "collected",
        listed: true,
        dir: Dir::Absent,
    },
    Row {
        phase: "dir_created",
        listed: true,
        dir: Dir::Empty,
    },
    Row {
        phase: "marker_written",
        listed: true,
        dir: Dir::Marked,
    },
    Row {
        phase: "linked_first",
        listed: true,
        dir: Dir::Marked,
    },
    Row {
        phase: "links_synced",
        listed: true,
        dir: Dir::Marked,
    },
    Row {
        phase: "marker_removed",
        listed: true,
        dir: Dir::Complete,
    },
    Row {
        phase: "committed",
        listed: false,
        dir: Dir::Complete,
    },
    Row {
        phase: "originals_retired",
        listed: false,
        dir: Dir::Complete,
    },
];

fn check_row(row: &Row, edits: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().to_str().unwrap().to_string();
    crash_at(&path, row.phase, edits);
    let ctx = format!("row {} ({})", row.phase, if edits { "edits" } else { "snapshot" });
    assert_eq!(dir_state(&path), row.dir, "{ctx}: directory");

    // The next open is clean in every row and never touches `detached/`.
    let db = DB::open(Options::new(&path)).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(img_listed(&db, &cf), row.listed, "{ctx}: catalog");
    assert_eq!(dir_state(&path), row.dir, "{ctx}: the open swept detached/");
    assert_eq!(db.get(&cf, b"log/000").unwrap(), b"LOG", "{ctx}");
    let dir = detached_dir(&path);

    if row.listed {
        // The part never left the catalog: nothing was lost.
        assert_img(&db, &cf);
        match row.dir {
            Dir::Absent => {}
            Dir::Empty => assert!(
                matches!(db.attach_part(&cf, &dir), Err(OndaError::InvalidArgs(_))),
                "{ctx}: an empty directory has no tables"
            ),
            Dir::Marked => assert!(
                matches!(db.attach_part(&cf, &dir), Err(OndaError::InvalidArgs(m)) if m.contains(DETACH_INCOMPLETE_MARKER)),
                "{ctx}: a marked directory is refused"
            ),
            Dir::Complete => {}
        }
        if row.dir == Dir::Complete {
            // A stalled detach: refused, until the caller clears it.
            assert!(
                matches!(db.detach_part(&cf, "img"), Err(OndaError::Exists(_))),
                "{ctx}: a stalled detach is refused"
            );
            assert_img(&db, &cf);
            std::fs::remove_dir_all(&dir).unwrap();
        }
        // The retry clears debris (or an empty directory) and completes.
        let detached = db.detach_part(&cf, "img").unwrap();
        assert!(!img_listed(&db, &cf), "{ctx}");
        assert!(db.get(&cf, b"img/000").is_err(), "{ctx}");
        db.attach_part(&cf, &detached.dir).unwrap();
        assert_img(&db, &cf);
    } else {
        // Committed: the directory is the part. The originals were unknown
        // ids in the family directory and the open swept them; the links
        // keep the bytes.
        assert!(db.get(&cf, b"img/000").is_err(), "{ctx}: detached");
        let stray: Vec<_> = std::fs::read_dir(Path::new(&path).join("cf-default"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".klog") || n.ends_with(".vlog"))
            .collect();
        let live: Vec<u64> = db
            .live_sstables()
            .iter()
            .filter(|t| t.cf == "default")
            .map(|t| t.id)
            .collect();
        for name in &stray {
            let id: u64 = name.split('.').next().unwrap().parse().unwrap();
            assert!(live.contains(&id), "{ctx}: original {name} survived the open");
        }
        assert!(
            matches!(db.detach_part(&cf, "img"), Err(OndaError::NotFound)),
            "{ctx}: nothing left to detach"
        );
        db.attach_part(&cf, &dir).unwrap();
        assert_img(&db, &cf);
    }
    db.close().unwrap();

    // And it all survives a clean reopen.
    let db = DB::open(Options::new(&path)).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_img(&db, &cf);
    db.close().unwrap();
}

/// Kill, reopen, detach, kill, reopen (review of #76). The first open after
/// a crash recovers `global_seq` from the tables — higher than the snapshot
/// and log on disk record — and a detach of the part holding the newest
/// sequence must still make that sequence durable in its record: otherwise
/// the next recovery opens below the part, hands its sequences out again,
/// and refuses its re-attach as foreign lineage.
#[test]
fn a_detach_after_a_crash_reopen_keeps_the_part_sequences() {
    let _forks = FORKS.lock().unwrap_or_else(|e| e.into_inner());
    for edits in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().to_str().unwrap().to_string();
        crash_at(&path, "prime", edits);
        crash_at(&path, "reopen_detach", edits);

        let db = DB::open(Options::new(&path)).unwrap();
        let cf = db.get_column_family("default").unwrap();
        assert!(!img_listed(&db, &cf), "the detach committed");
        let part_top = 11; // `img/big`, the last of materialize()'s 11 writes
        let visible = db.visible_seq_for_tests();
        assert!(
            visible >= part_top,
            "edits={edits}: reopened at {visible}, below the detached part's {part_top}"
        );
        // New writes land above the part, and it attaches back.
        db.put(&cf, b"log/new", b"NEW", Duration::ZERO).unwrap();
        assert!(db.visible_seq_for_tests() > part_top);
        db.attach_part(&cf, detached_dir(&path)).unwrap();
        assert_img(&db, &cf);
        assert_eq!(db.get(&cf, b"log/new").unwrap(), b"NEW");
        db.close().unwrap();
    }
}

#[test]
fn detach_crash_matrix_with_the_edit_log() {
    let _forks = FORKS.lock().unwrap_or_else(|e| e.into_inner());
    for row in ROWS {
        check_row(row, true);
    }
}

#[test]
fn detach_crash_matrix_with_snapshot_catalogs() {
    let _forks = FORKS.lock().unwrap_or_else(|e| e.into_inner());
    for row in ROWS {
        check_row(row, false);
    }
}
