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
    // `empty`: the family holds nothing but the detached part, so a
    // per-family clear's witness is `none`.
    let empty = parts.next() == Some("empty");
    let db = DB::open(options(dir, unified)).unwrap();
    if edits {
        db.enable_format_capabilities(ondadb::format::CAP_MANIFEST_EDITS)
            .unwrap();
    }
    let cf = db.create_column_family("default", cfg()).unwrap();
    let keys: &[&str] = if empty { &["p/1", "p/2"] } else { &["p/1", "p/2", "k1"] };
    for k in keys {
        db.put(&cf, k.as_bytes(), b"old", ZERO).unwrap();
    }
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    db.detach_part(&cf, "p").unwrap();
    if !empty {
        db.put(&cf, b"k2", b"old", ZERO).unwrap();
    }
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
        let keys: &[&str] = if mode.ends_with(":empty") { &[] } else { &["k1", "k2"] };
        for &k in keys {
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

/// A per-family family holding nothing but its detached part: the clear's
/// witness is `none`, because its catalog is the same before and after the
/// edit. Killed before the rename it is untouched; killed anywhere after, it
/// reopens as the cleared family, its part gone — which, with nothing else
/// in it, is also what it was. Under the unified layout the witness is the
/// family's id, so the rename alone keeps the part.
#[test]
fn a_clear_of_a_family_holding_only_a_detached_part() {
    for catalog in ["edits", "snapshot"] {
        check(&format!("journaling:percf:{catalog}:empty"), false);
        for point in ["journaled", "durable", "wiped"] {
            check(&format!("{point}:percf:{catalog}:empty"), true);
        }
        check(&format!("journaled:unified:{catalog}:empty"), false);
        check(&format!("durable:unified:{catalog}:empty"), true);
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
        // The witness `u<id>` rests on this: a unified clear never keeps its
        // family's id. (A per-family clear does; its witness is a table.)
        if unified {
            assert_ne!(cf.id(), before, "a unified clear kept its family's id");
        }
        assert_eq!(detached_names(dir), Vec::<String>::new());
        db.close().unwrap();
    }
}
/// A family `default` with partition `p` detached and `k1` in a table.
fn detached_family(dir: &Path, edits: bool) -> (DB, Arc<ColumnFamily>) {
    let db = DB::open(options(dir, false)).unwrap();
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
    (db, cf)
}

/// A detach or an attach that starts while a clear has moved `detached` aside
/// waits for the clear and then finds the family gone: neither puts a part
/// beside the cleared family or into it. (Without the clear's range lock and the
/// detach's re-check it ran through, and the cleared family kept
/// `detached/q`.)
#[test]
fn a_detach_racing_a_clear_waits_and_finds_the_family_gone() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let db = DB::open(options(dir, false)).unwrap();
    let rules = ColumnFamilyConfig {
        partition_rules: vec![
            PartitionRule { prefix: b"p/".to_vec(), name: "p".into() },
            PartitionRule { prefix: b"q/".to_vec(), name: "q".into() },
            PartitionRule { prefix: b"r/".to_vec(), name: "r".into() },
        ],
        ..cfg()
    };
    let cf = db.create_column_family("default", rules).unwrap();
    for k in ["p/1", "q/1", "r/1"] {
        db.put(&cf, k.as_bytes(), b"old", ZERO).unwrap();
    }
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    db.detach_part(&cf, "p").unwrap();
    // A part to attach, outside the family directory.
    let elsewhere = tempfile::tempdir().unwrap();
    let q = db.detach_part(&cf, "q").unwrap();
    let part_dir = elsewhere.path().join("q");
    std::fs::rename(&q.dir, &part_dir).unwrap();
    let db = Arc::new(db);

    let (at_journal_tx, at_journal_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let (go_tx, go_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let go_rx = std::sync::Mutex::new(go_rx);
    let clearer = {
        let db = db.clone();
        std::thread::spawn(move || {
            db.clear_column_family_observed("default", &|at| {
                if at == ClearPoint::Journaled {
                    at_journal_tx.send(()).unwrap();
                    go_rx.lock().unwrap().recv().unwrap();
                }
            })
            .map(|_| ())
        })
    };
    at_journal_rx.recv().unwrap();
    let detacher = {
        let (db, cf) = (db.clone(), cf.clone());
        std::thread::spawn(move || db.detach_part(&cf, "r").map(|_| ()))
    };
    let attacher = {
        let (db, cf, part_dir) = (db.clone(), cf.clone(), part_dir.clone());
        std::thread::spawn(move || db.attach_part(&cf, &part_dir))
    };
    // Time for the detach to run through, had nothing held it.
    std::thread::sleep(Duration::from_millis(300));
    go_tx.send(()).unwrap();
    clearer.join().unwrap().unwrap();
    let detached = detacher.join().unwrap();
    assert_eq!(detached.map_err(|e| e.kind()), Err("not_found"), "the detach ran on a cleared family");
    let attached = attacher.join().unwrap();
    assert_eq!(attached.map_err(|e| e.kind()), Err("not_found"), "the attach ran on a cleared family");
    assert!(part_dir.join(".").exists(), "a refused attach keeps its directory");
    assert_eq!(detached_names(dir), Vec::<String>::new(), "parts beside the cleared family");
}

/// A clear whose edit's fsync fails has fail-stopped the database with the
/// edit possibly on disk: its journal stays, and the next open resolves it
/// by the id the catalog holds, to whichever of the two states the disk
/// holds. (Undoing it at once brought the parts back beside a family the
/// disk may say is cleared.)
#[test]
fn a_clear_whose_edit_may_be_durable_leaves_its_journal() {
    use ondadb::util::fault;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (db, cf) = detached_family(dir, true);
    db.put(&cf, b"k2", b"old", ZERO).unwrap();
    let err = db
        .clear_column_family_observed("default", &|at| {
            if at == ClearPoint::Journaled {
                // The next fsync on this thread is the edit's.
                fault::fail_nth(fault::Call::Sync, 1);
            }
        })
        .map(|_| ())
        .unwrap_err();
    fault::clear();
    assert!(db.poisoned().is_some(), "{err}");
    let names = detached_names(dir);
    assert!(
        names.len() == 1 && names[0].starts_with("detached.clearing-"),
        "the journal was undone: {names:?}"
    );
    drop(db);
    let db = DB::open(options(dir, false)).unwrap();
    let cf = db.get_column_family("default").unwrap();
    let cleared = get(&db, &cf, "k1").is_none();
    let want: Vec<String> = if cleared { vec![] } else { vec!["detached".into()] };
    assert_eq!(detached_names(dir), want, "cleared: {cleared}");
}

/// An ingestion that finishes while a clear is journaling waits for the clear
/// and then finds the family gone: no table enters the family between the
/// clear's witness and its edit. (Without the edit log such a table is
/// published before it is durable, and could become the `t<id>` witness a
/// crash takes back.)
#[test]
fn an_ingestion_finishing_during_a_clear_waits_and_finds_the_family_gone() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (db, cf) = detached_family(dir, false);
    let mut ingestion = db.start_ingestion(&cf).unwrap();
    ingestion.write(b"z1", b"ingested", ZERO).unwrap();
    let db = Arc::new(db);
    let (at_journal_tx, at_journal_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let (go_tx, go_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let go_rx = std::sync::Mutex::new(go_rx);
    let clearer = {
        let db = db.clone();
        std::thread::spawn(move || {
            db.clear_column_family_observed("default", &|at| {
                if at == ClearPoint::Journaled {
                    at_journal_tx.send(()).unwrap();
                    go_rx.lock().unwrap().recv().unwrap();
                }
            })
            .map(|_| ())
        })
    };
    at_journal_rx.recv().unwrap();
    let finisher = std::thread::spawn(move || ingestion.finish().map(|_| ()));
    std::thread::sleep(Duration::from_millis(300));
    go_tx.send(()).unwrap();
    clearer.join().unwrap().unwrap();
    let finished = finisher.join().unwrap();
    assert_eq!(finished.map_err(|e| e.kind()), Err("not_found"), "the ingestion entered a family being cleared");
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(get(&db, &cf, "z1"), None);
}

/// A journal a committed clear could not remove is resolved before the next
/// clear, which changes the id: left in place, a reopen after it would read
/// the journal as an uncommitted clear's and bring the parts back.
/// A journal a committed clear could not remove is resolved before the next
/// clear: beside that clear's own journal it would be two in one family,
/// which a reopen after a crash refuses.
#[test]
fn a_leftover_journal_is_resolved_before_the_next_clear() {
    let tmp = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (db, cf) = detached_family(dir, false);
    // What a committed clear whose removal failed leaves: a journal whose
    // witness the catalog no longer holds (no table 1 here).
    assert!(cf.table_metadata().iter().flatten().all(|t| t.id != 1));
    let left = dir.join("cf-default").join("detached.clearing-t1").join("q");
    std::fs::create_dir_all(&left).unwrap();
    std::fs::write(left.join("1.klog"), b"stale").unwrap();
    // The next clear, crashed once its own journal exists.
    let (src, dst) = (dir.to_path_buf(), image.path().to_path_buf());
    let _ = db.clear_column_family_observed("default", &|at| {
        if at == ClearPoint::Journaled {
            copy_tree(&src, &dst);
        }
    });
    drop(db);
    let _ = std::fs::remove_file(dst.join("LOCK"));
    let db = DB::open(options(&dst, false)).expect("the crash image must reopen");
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(get(&db, &cf, "k1").as_deref(), Some(&b"old"[..]), "the clear had not committed");
    assert_eq!(detached_names(&dst), vec!["detached".to_string()]);
    assert!(!dst.join("cf-default").join("detached").join("q").exists(), "the stale part came back");
}

fn copy_tree(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for e in std::fs::read_dir(src).unwrap().flatten() {
        let to = dst.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_tree(&e.path(), &to);
        } else {
            std::fs::copy(e.path(), &to).unwrap();
        }
    }
}

/// The `none` witness: a per-family family holding nothing but its detached
/// part. An ingestion finishing while the clear journals must not add a
/// table the witness did not account for — a crash before the edit would
/// reopen with that table and with the parts deleted.
#[test]
fn an_ingestion_cannot_slip_under_a_none_witness() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let db = DB::open(options(dir, false)).unwrap();
    let cf = db.create_column_family("default", cfg()).unwrap();
    db.put(&cf, b"p/1", b"old", ZERO).unwrap();
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    db.detach_part(&cf, "p").unwrap();
    assert!(cf.table_metadata().iter().all(|l| l.is_empty()), "the witness is none");
    let mut ingestion = db.start_ingestion(&cf).unwrap();
    ingestion.write(b"z1", b"ingested", ZERO).unwrap();
    let db = Arc::new(db);
    let (at_tx, at_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let (go_tx, go_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let go_rx = std::sync::Mutex::new(go_rx);
    let clearer = {
        let db = db.clone();
        std::thread::spawn(move || {
            db.clear_column_family_observed("default", &|at| {
                if at == ClearPoint::Journaled {
                    at_tx.send(()).unwrap();
                    go_rx.lock().unwrap().recv().unwrap();
                }
            })
            .map(|_| ())
        })
    };
    at_rx.recv().unwrap();
    assert!(
        detached_names(dir) == vec!["detached.clearing-none".to_string()],
        "{:?}",
        detached_names(dir)
    );
    let finisher = std::thread::spawn(move || ingestion.finish().map(|_| ()));
    std::thread::sleep(Duration::from_millis(300));
    // While the clear is parked with its journal made, the catalog holds no
    // table: had the ingestion committed, a crash now would reopen with it.
    let held = ondadb::manifest_edit::recover_catalog(dir)
        .unwrap()
        .cfs
        .iter()
        .find(|c| c.name == "default")
        .map(|c| c.sstables.len())
        .unwrap();
    go_tx.send(()).unwrap();
    clearer.join().unwrap().unwrap();
    assert_eq!(held, 0, "an ingested table reached the catalog under a none witness");
    assert_eq!(finisher.join().unwrap().map_err(|e| e.kind()), Err("not_found"));
}

/// After a clear failed with its edit's durability unknown, a second clear
/// is refused by the poison before it resolves anything: the journal is the
/// next open's.
#[test]
fn a_retried_clear_leaves_a_journal_of_unknown_durability() {
    use ondadb::util::fault;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (db, _) = detached_family(dir, true);
    let _ = db.clear_column_family_observed("default", &|at| {
        if at == ClearPoint::Journaled {
            fault::fail_nth(fault::Call::Sync, 1);
        }
    });
    fault::clear();
    let journal = detached_names(dir);
    assert!(journal.len() == 1 && journal[0].starts_with("detached.clearing-"), "{journal:?}");
    assert!(db.clear_column_family("default").is_err(), "a poisoned database cleared");
    assert_eq!(detached_names(dir), journal, "the retry touched the journal");
}

/// A detach waiting on the clear's range lock when the clear fails with its
/// durability unknown must not link `detached/<p>` beside the left journal:
/// the poison refuses it once it has the lock.
#[test]
fn a_detach_waiting_on_a_failed_clear_is_refused() {
    use ondadb::util::fault;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let db = DB::open(options(dir, false)).unwrap();
    db.enable_format_capabilities(ondadb::format::CAP_MANIFEST_EDITS)
        .unwrap();
    let rules = ColumnFamilyConfig {
        partition_rules: vec![
            PartitionRule { prefix: b"p/".to_vec(), name: "p".into() },
            PartitionRule { prefix: b"r/".to_vec(), name: "r".into() },
        ],
        ..cfg()
    };
    let cf = db.create_column_family("default", rules).unwrap();
    for k in ["p/1", "r/1"] {
        db.put(&cf, k.as_bytes(), b"old", ZERO).unwrap();
    }
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    db.detach_part(&cf, "p").unwrap();
    let db = Arc::new(db);
    let (at_tx, at_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let (go_tx, go_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let go_rx = std::sync::Mutex::new(go_rx);
    let clearer = {
        let db = db.clone();
        std::thread::spawn(move || {
            db.clear_column_family_observed("default", &|at| {
                if at == ClearPoint::Journaled {
                    at_tx.send(()).unwrap();
                    go_rx.lock().unwrap().recv().unwrap();
                    fault::fail_nth(fault::Call::Sync, 1);
                }
            })
            .map(|_| ())
        })
    };
    at_rx.recv().unwrap();
    let detacher = {
        let (db, cf) = (db.clone(), cf.clone());
        std::thread::spawn(move || db.detach_part(&cf, "r").map(|_| ()))
    };
    std::thread::sleep(Duration::from_millis(300));
    go_tx.send(()).unwrap();
    assert!(clearer.join().unwrap().is_err(), "the clear's edit was to fail");
    assert!(detacher.join().unwrap().is_err(), "a detach ran after the failed clear");
    let names = detached_names(dir);
    assert!(names.len() == 1 && names[0].starts_with("detached.clearing-"), "{names:?}");
}

/// The directory fsync after the rename fails: the journal exists with its
/// durability unknown. The clear fail-stops the database and leaves the
/// journal, rather than running on beside it (where a detach could recreate
/// `detached`, or a compaction remove the witness), and the next open
/// resolves it: here the catalog still holds the witness, so the parts come
/// back.
#[test]
fn a_failed_fsync_after_the_rename_fail_stops_and_leaves_the_journal() {
    use ondadb::util::fault;
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (db, cf) = detached_family(dir, true);
    let err = db
        .clear_column_family_observed("default", &|at| {
            if at == ClearPoint::Journaling {
                // The next fsync on this thread is the family directory's.
                fault::fail_nth(fault::Call::Sync, 1);
            }
        })
        .map(|_| ())
        .unwrap_err();
    fault::clear();
    assert!(db.poisoned().is_some(), "the clear ran on beside its journal: {err}");
    let names = detached_names(dir);
    assert!(names.len() == 1 && names[0].starts_with("detached.clearing-t"), "{names:?}");
    assert!(db.detach_part(&cf, "p").is_err());
    drop(db);
    let db = DB::open(options(dir, false)).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(get(&db, &cf, "k1").as_deref(), Some(&b"old"[..]));
    assert_eq!(detached_names(dir), vec!["detached".to_string()]);
}
