//! A prepared transaction's id is spent while any decision naming it is on
//! disk — across a reopen too.
//!
//! The retirement order (prepare's generation first, once the decision's has
//! flushed; `WalGenState`) lets a decision's generation outlive its prepare's:
//! a later undecided prepare keeps it on disk. After a reopen that decision is
//! an orphan (spec epoch1.md § Kinds 16–18: a no-op), and nothing used to
//! remember its id. A coordinator that retried, got `NotFound` and prepared
//! the same id again wrote a new prepare in a later generation than that old
//! decision — and the next recovery, which pairs a prepare with the newest
//! decision for its id, read the new, undecided prepare as committed by the
//! old decision, at the old decision's sequences.
//!
//! The crashes are child processes that exit with the database open, as in
//! `tests/managed_mode.rs`: `Drop` closes, so dropping the handle is no crash.

use std::sync::Arc;
use std::time::Duration;

use ondadb::{ColumnFamily, ColumnFamilyConfig, OndaError, Options, DB};

const DIR_ENV: &str = "ONDA_ORPHAN_REUSE_DIR";
const STEP_ENV: &str = "ONDA_ORPHAN_REUSE_STEP";

fn opts(path: &str) -> Options {
    Options {
        unified_memtable: true,
        ..Options::new(path)
    }
}

fn id(n: u8) -> [u8; 16] {
    [n; 16]
}

fn family(db: &DB) -> Arc<ColumnFamily> {
    match db.get_column_family("a") {
        Some(cf) => cf,
        None => db
            .create_column_family("a", ColumnFamilyConfig::default())
            .unwrap(),
    }
}

/// Die with `db` open: no `close`, no `Drop`.
fn die(db: DB) -> ! {
    db.sync_wal().unwrap();
    let _db = db;
    std::process::exit(0)
}

/// Not a test: the child half of the crashes below. A no-op unless the
/// environment names a step.
#[test]
fn orphan_reuse_crash_helper() {
    let (Ok(path), Ok(step)) = (std::env::var(DIR_ENV), std::env::var(STEP_ENV)) else {
        return;
    };
    let db = DB::open(opts(&path)).unwrap();
    let a = family(&db);
    match step.as_str() {
        // X prepared, a write beside it so the flush rotates, the flush (X's
        // generation is withheld), X committed (its decision in the next
        // generation, with its records), Y prepared there, and a flush that
        // unlinks X's generation while Y keeps the decision's.
        "decide" => {
            db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
                .unwrap();
            let mut t = db.begin();
            t.put(&a, b"x", b"first", Duration::ZERO).unwrap();
            t.prepare(&id(1)).unwrap();
            db.put(&a, b"k0", b"v", Duration::ZERO).unwrap();
            db.flush_memtable(&a).unwrap();
            db.commit_prepared(&id(1)).unwrap();
            let mut t = db.begin();
            t.put(&a, b"y", b"v", Duration::ZERO).unwrap();
            t.prepare(&id(2)).unwrap();
            db.flush_memtable(&a).unwrap();
            die(db)
        }
        // The coordinator's retry: X again, with another writeset. Refused
        // is right; the outcome is written down for the parent.
        "reprepare" => {
            let mut t = db.begin();
            t.put(&a, b"x", b"second", Duration::ZERO).unwrap();
            let outcome = match t.prepare(&id(1)) {
                Ok(_) => "accepted".to_string(),
                Err(e) => format!("refused: {e:?}"),
            };
            std::fs::write(format!("{path}.outcome"), outcome).unwrap();
            die(db)
        }
        // One prepare committed and one aborted, both still on disk (a third,
        // undecided, keeps every generation), for the retry answers after a
        // reopen.
        "outcomes" => {
            db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
                .unwrap();
            for n in [3u8, 4, 5] {
                let mut t = db.begin();
                t.put(&a, &[b'o', n], b"v", Duration::ZERO).unwrap();
                t.prepare(&id(n)).unwrap();
            }
            db.commit_prepared(&id(3)).unwrap();
            db.abort_prepared(&id(4)).unwrap();
            die(db)
        }
        other => panic!("unknown step {other}"),
    }
}

fn run(path: &str, step: &str) {
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["orphan_reuse_crash_helper", "--exact", "--nocapture"])
        .env(DIR_ENV, path)
        .env(STEP_ENV, step)
        .status()
        .expect("spawn the crash helper");
    assert!(status.success(), "crash helper child failed: {step}");
}

#[test]
fn an_orphan_decisions_id_cannot_be_prepared_again_after_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let path = path.to_str().unwrap();
    run(path, "decide");
    run(path, "reprepare");
    let outcome = std::fs::read_to_string(format!("{path}.outcome")).unwrap();

    let db = DB::open(opts(path)).unwrap();
    let a = family(&db);
    // X committed with its first writeset; whatever the retry did, its
    // second one is not committed, and X is not undecided again either.
    assert_eq!(
        db.get(&a, b"x").unwrap(),
        b"first",
        "retry outcome: {outcome}"
    );
    let undecided: Vec<[u8; 16]> = db.list_prepared().iter().map(|p| p.id).collect();
    assert_eq!(undecided, vec![id(2)], "retry outcome: {outcome}");
    assert!(
        outcome.starts_with("refused: Exists"),
        "re-preparing an id whose decision is still on disk: {outcome}"
    );
    // Deciding Y retires the generation holding X's decision; then X's id is
    // free again, as it is after any resolved prepare's generations go.
    db.commit_prepared(&id(2)).unwrap();
    db.flush_memtable(&a).unwrap();
    db.flush_memtable(&a).unwrap();
    let mut t = db.begin();
    t.put(&a, b"x", b"third", Duration::ZERO).unwrap();
    match t.prepare(&id(1)) {
        Ok(_) => db.abort_prepared(&id(1)).unwrap(),
        Err(OndaError::Exists(e)) => {
            panic!("X's id still spent after every decision naming it is gone: {e}")
        }
        Err(e) => panic!("re-preparing X once its decision is gone: {e:?}"),
    }
    drop(db);
}

/// Copy the frozen directory `name` under `tests/fixtures/` to a fresh one.
fn copy_fixture(name: &str) -> (tempfile::TempDir, String) {
    fn copy(src: &std::path::Path, dst: &std::path::Path) {
        std::fs::create_dir_all(dst).unwrap();
        for e in std::fs::read_dir(src).unwrap() {
            let e = e.unwrap();
            let to = dst.join(e.file_name());
            if e.file_type().unwrap().is_dir() {
                copy(&e.path(), &to);
            } else {
                std::fs::copy(e.path(), to).unwrap();
            }
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    copy(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures").join(name).join("db"),
        &path,
    );
    let path = path.to_str().unwrap().to_string();
    (dir, path)
}

/// A directory an older binary left: X committed, its prepare's generation
/// retired, and X prepared again after a crash and left undecided — so X's
/// old decision is in an older generation than its new prepare
/// (`tests/fixtures/prepared-reused-id/`). The new prepare is recovered
/// undecided with its own writeset, not decided by the old decision (which
/// lost it) and not refused; committing it applies the second writeset.
#[test]
fn a_directory_an_older_binary_left_with_a_reused_id_recovers_it_undecided() {
    let (_dir, path) = copy_fixture("prepared-reused-id");
    let db = DB::open(opts(&path)).unwrap();
    let a = family(&db);
    let mut undecided: Vec<[u8; 16]> = db.list_prepared().iter().map(|p| p.id).collect();
    undecided.sort();
    assert_eq!(undecided, vec![id(1), id(2)], "X's second prepare and Y, undecided");
    assert_eq!(db.get(&a, b"x").unwrap(), b"first");
    db.commit_prepared(&id(1)).unwrap();
    assert_eq!(db.get(&a, b"x").unwrap(), b"second");
    db.commit_prepared(&id(2)).unwrap();
    db.close().unwrap();
    let db = DB::open(opts(&path)).unwrap();
    let a = family(&db);
    assert_eq!(db.get(&a, b"x").unwrap(), b"second");
    assert!(db.list_prepared().is_empty());
    db.close().unwrap();
}

/// A coordinator's retry is answered by the outcome: the same verb again is
/// `Ok`, the other one `Conflict` — never `Ok` for what did not happen — in
/// the process that decided, and after a crash and reopen while the
/// decisions' generations are still on disk.
#[test]
fn a_retry_is_answered_by_the_outcome_across_a_reopen() {
    let check = |db: &DB, when: &str| {
        db.commit_prepared(&id(3)).unwrap_or_else(|e| panic!("{when}: commit again: {e:?}"));
        db.abort_prepared(&id(4)).unwrap_or_else(|e| panic!("{when}: abort again: {e:?}"));
        assert!(
            matches!(db.abort_prepared(&id(3)), Err(OndaError::Conflict(_))),
            "{when}: aborting a committed prepare"
        );
        assert!(
            matches!(db.commit_prepared(&id(4)), Err(OndaError::Conflict(_))),
            "{when}: committing an aborted prepare"
        );
        assert!(matches!(db.commit_prepared(&id(9)), Err(OndaError::NotFound)));
    };
    // In process.
    let live = tempfile::tempdir().unwrap();
    let live_path = live.path().join("db");
    let db = DB::open(opts(live_path.to_str().unwrap())).unwrap();
    db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
        .unwrap();
    let a = family(&db);
    for n in [3u8, 4] {
        let mut t = db.begin();
        t.put(&a, &[b'o', n], b"v", Duration::ZERO).unwrap();
        t.prepare(&id(n)).unwrap();
    }
    db.commit_prepared(&id(3)).unwrap();
    db.abort_prepared(&id(4)).unwrap();
    check(&db, "in process");
    db.close().unwrap();

    // After a crash.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let path = path.to_str().unwrap();
    run(path, "outcomes");
    let db = DB::open(opts(path)).unwrap();
    check(&db, "after a reopen");
    db.abort_prepared(&id(5)).unwrap();
    db.close().unwrap();
}
