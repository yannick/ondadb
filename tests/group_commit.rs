//! Group commit (issue #62): concurrent allocating commits are run in groups
//! by one leader inside a single `commit_mu` critical section, with one WAL
//! write per group. These tests pin what must not change:
//!
//! * every acknowledged commit is installed and published, and `visible_seq`
//!   stays gap-free — after N single-record commits it has moved by exactly N;
//! * a commit that fails its checks fails alone: a key reserved by a prepared
//!   transaction refuses its writers and nobody else in their groups, and a
//!   `Snapshot` read-modify-write never loses an update, although the leader
//!   validates a whole group before it installs any of it;
//! * a process killed mid-stream (`SIGKILL` from the parent, not a dropped
//!   handle — `Drop` closes) reopens to a prefix of every writer's commits,
//!   and without a WAL buffer to every commit it acknowledged.
//!
//! The deterministic group-level rules (an earlier member's write is a
//! conflict for a later validating member, at `Snapshot` and on a
//! `Serializable` read) are unit tests of `run_commit_group` in `txn.rs`.

use std::io::{BufRead, BufReader};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use ondadb::{ColumnFamily, ColumnFamilyConfig, IsolationLevel, OndaError, Options, SyncMode, DB};

const THREADS: usize = 8;

fn options(path: &str, unified: bool, buffer: usize, sync: SyncMode) -> Options {
    let mut opts = Options::new(path);
    opts.unified_memtable = unified;
    opts.unified_memtable_sync_mode = sync;
    opts.wal_write_buffer_size = buffer;
    // Small memtables, so the stream rotates (and flushes) under the writers.
    opts.unified_memtable_write_buffer_size = 256 * 1024;
    opts
}

fn family_config(sync: SyncMode) -> ColumnFamilyConfig {
    ColumnFamilyConfig {
        sync_mode: sync,
        write_buffer_size: 256 * 1024,
        ..ColumnFamilyConfig::default()
    }
}

fn key(thread: usize, i: usize) -> Vec<u8> {
    format!("t{thread:02}/{i:08}").into_bytes()
}

fn layouts() -> [(bool, &'static str); 2] {
    [(false, "per-cf"), (true, "unified")]
}

/// Every commit of 2 or 8 concurrent writers lands, `visible_seq` moves by
/// exactly one per record, and all of it survives a clean reopen — in both
/// layouts, every sync mode, with and without the WAL buffer. Two writers
/// mostly take the single-commit path, eight mostly group (adaptive entry);
/// both share stripe 0 and `commit_mu`.
#[test]
fn concurrent_commits_are_installed_published_and_durable() {
    const PER_THREAD: usize = 1500;
    for (unified, layout) in layouts() {
        for sync in [SyncMode::None, SyncMode::Interval, SyncMode::Full] {
            for (buffer, writers) in [(0, 2), (0, THREADS), (64 * 1024, 2), (64 * 1024, THREADS)] {
                let what = format!("{layout} {sync:?} buffer={buffer} writers={writers}");
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().to_str().unwrap().to_string();
                let per_thread = if sync == SyncMode::Full { 150 } else { PER_THREAD };
                {
                    let db = Arc::new(DB::open(options(&path, unified, buffer, sync)).unwrap());
                    let cf = db.create_column_family("c", family_config(sync)).unwrap();
                    let before = db.visible_seq();
                    let barrier = Arc::new(Barrier::new(writers));
                    let handles: Vec<_> = (0..writers)
                        .map(|t| {
                            let (db, cf, barrier) = (db.clone(), cf.clone(), barrier.clone());
                            std::thread::spawn(move || {
                                barrier.wait();
                                for i in 0..per_thread {
                                    db.put(&cf, &key(t, i), &i.to_le_bytes(), Duration::ZERO)
                                        .unwrap();
                                    // Read-your-own-writes holds on the
                                    // grouped path: the floor is the
                                    // committing thread's, set after the
                                    // leader published.
                                    if i % 97 == 0 {
                                        assert_eq!(
                                            db.get(&cf, &key(t, i)).unwrap(),
                                            i.to_le_bytes()
                                        );
                                    }
                                }
                            })
                        })
                        .collect();
                    for handle in handles {
                        handle.join().unwrap();
                    }
                    let total = (writers * per_thread) as u64;
                    assert_eq!(
                        db.visible_seq() - before,
                        total,
                        "{what}: one published sequence per record, no gap and no skip"
                    );
                    for t in 0..writers {
                        for i in 0..per_thread {
                            assert_eq!(db.get(&cf, &key(t, i)).unwrap(), i.to_le_bytes(), "{what}");
                        }
                    }
                    drop(cf);
                    Arc::try_unwrap(db).ok().unwrap().close().unwrap();
                }
                let db = DB::open(options(&path, unified, buffer, sync)).unwrap();
                let cf = db.get_column_family("c").unwrap();
                for t in 0..writers {
                    for i in 0..per_thread {
                        assert_eq!(
                            db.get(&cf, &key(t, i)).unwrap(),
                            i.to_le_bytes(),
                            "{what}: after reopen"
                        );
                    }
                }
            }
        }
    }
}

/// `Snapshot` read-modify-write increments of one hot key from 8 threads,
/// retried on `Conflict`, never lose an update. Commits of one group are all
/// validated before any of them is installed, so a later member cannot see an
/// earlier member's write through `peek_seq`; the group's own conflict check
/// is what refuses it.
#[test]
fn snapshot_increments_never_lose_an_update() {
    const PER_THREAD: u64 = 300;
    for (unified, layout) in layouts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let db = Arc::new(DB::open(options(&path, unified, 0, SyncMode::None)).unwrap());
        let cf = db
            .create_column_family("c", family_config(SyncMode::None))
            .unwrap();
        db.put(&cf, b"counter", &0u64.to_le_bytes(), Duration::ZERO)
            .unwrap();
        let conflicts = Arc::new(AtomicU64::new(0));
        let barrier = Arc::new(Barrier::new(THREADS));
        let writers: Vec<_> = (0..THREADS)
            .map(|_| {
                let (db, cf, barrier, conflicts) =
                    (db.clone(), cf.clone(), barrier.clone(), conflicts.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    let mut done = 0;
                    while done < PER_THREAD {
                        let mut t = db.begin_with_isolation(IsolationLevel::Snapshot);
                        let current = t.get(&cf, b"counter").unwrap();
                        let next = u64::from_le_bytes(current.try_into().unwrap()) + 1;
                        t.put(&cf, b"counter", &next.to_le_bytes(), Duration::ZERO)
                            .unwrap();
                        match t.commit() {
                            Ok(()) => done += 1,
                            Err(OndaError::Conflict(_)) => {
                                conflicts.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(error) => panic!("{layout}: {error}"),
                        }
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        let value = db.get(&cf, b"counter").unwrap();
        assert_eq!(
            u64::from_le_bytes(value.try_into().unwrap()),
            THREADS as u64 * PER_THREAD,
            "{layout}: an update was lost ({} conflicts retried)",
            conflicts.load(Ordering::Relaxed)
        );
    }
}

/// A key reserved by a prepared transaction refuses every writer of it with
/// `Conflict` (phase rule 5) and only them: the writers of free keys, which
/// share groups with the refused commits, all commit.
#[test]
fn a_reserved_key_fails_its_commits_alone() {
    const PER_THREAD: usize = 400;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let db = Arc::new(DB::open(options(&path, true, 0, SyncMode::None)).unwrap());
    db.enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS)
        .unwrap();
    let cf = db
        .create_column_family("c", family_config(SyncMode::None))
        .unwrap();
    let mut holder = db.begin();
    holder
        .put(&cf, b"held", b"prepared", Duration::ZERO)
        .unwrap();
    let id = [7u8; 16];
    holder.prepare(&id).unwrap();

    let refused = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(THREADS));
    let before = db.visible_seq();
    let writers: Vec<_> = (0..THREADS)
        .map(|t| {
            let (db, cf, barrier, refused) =
                (db.clone(), cf.clone(), barrier.clone(), refused.clone());
            std::thread::spawn(move || {
                barrier.wait();
                for i in 0..PER_THREAD {
                    match db.put(&cf, b"held", b"intruder", Duration::ZERO) {
                        Err(OndaError::Conflict(_)) => {
                            refused.fetch_add(1, Ordering::Relaxed);
                        }
                        other => panic!("a reserved key was written: {other:?}"),
                    }
                    db.put(&cf, &key(t, i), b"free", Duration::ZERO).unwrap();
                }
            })
        })
        .collect();
    for writer in writers {
        writer.join().unwrap();
    }
    assert_eq!(refused.load(Ordering::Relaxed), THREADS * PER_THREAD);
    assert_eq!(
        db.visible_seq() - before,
        (THREADS * PER_THREAD) as u64,
        "refused commits consume no sequence"
    );
    for t in 0..THREADS {
        for i in 0..PER_THREAD {
            assert_eq!(db.get(&cf, &key(t, i)).unwrap(), b"free");
        }
    }
    assert!(db.get(&cf, b"held").is_err(), "the prepare installed nothing");
    db.abort_prepared(&id).unwrap();
    db.put(&cf, b"held", b"after", Duration::ZERO).unwrap();
    assert_eq!(db.get(&cf, b"held").unwrap(), b"after");
}

// ----- crash ------------------------------------------------------------------

const CRASH_DIR_ENV: &str = "ONDA_GROUP_COMMIT_CRASH_DIR";
const CRASH_SCENARIO_ENV: &str = "ONDA_GROUP_COMMIT_CRASH_SCENARIO";

/// Parse `layout:buffer` into the options both sides of a crash test use.
fn crash_options(path: &str, scenario: &str) -> Options {
    let mut parts = scenario.split(':');
    let unified = parts.next() == Some("unified");
    let buffer: usize = parts.next().unwrap().parse().unwrap();
    options(path, unified, buffer, SyncMode::Interval)
}

/// The child: 8 writers commit `t/i` in order, forever, and a reporter
/// prints how many each has had acknowledged. The parent kills it with
/// `SIGKILL` at an arbitrary point. A no-op unless the parent set the
/// environment.
#[test]
fn group_commit_crash_child() {
    let (Ok(path), Ok(scenario)) = (
        std::env::var(CRASH_DIR_ENV),
        std::env::var(CRASH_SCENARIO_ENV),
    ) else {
        return;
    };
    let db = Arc::new(DB::open(crash_options(&path, &scenario)).unwrap());
    let cf = db
        .create_column_family("c", family_config(SyncMode::Interval))
        .unwrap();
    let acked: Arc<Vec<AtomicUsize>> = Arc::new((0..THREADS).map(|_| AtomicUsize::new(0)).collect());
    for t in 0..THREADS {
        let (db, cf, acked) = (db.clone(), cf.clone(), acked.clone());
        std::thread::spawn(move || {
            let mut i = 0usize;
            loop {
                db.put(&cf, &key(t, i), &i.to_le_bytes(), Duration::ZERO)
                    .unwrap();
                i += 1;
                acked[t].store(i, Ordering::Release);
            }
        });
    }
    // `park`: one more thread commits `park/n` with a park fault armed for
    // it, until a leader parks inside that commit's group install — holding
    // `commit_mu` for good, so every writer stalls behind it. A commit that
    // took the single-commit path does not fire the fault: re-arm, next key.
    #[cfg(debug_assertions)]
    if scenario.ends_with(":park") {
        let (db, cf, acked) = (db.clone(), cf.clone(), acked.clone());
        std::thread::spawn(move || {
            // Well into the stream first: rotations, flushes, thousands of
            // commits recovered around the parked one.
            while acked.iter().map(|a| a.load(Ordering::Acquire)).sum::<usize>() < 5_000 {
                std::thread::sleep(Duration::from_millis(1));
            }
            let mut n = 0usize;
            loop {
                let k = format!("park/{n:06}");
                println!("parking {k}");
                db.arm_group_install_fault_for_tests(k.as_bytes(), true);
                db.put(&cf, k.as_bytes(), b"parked", Duration::ZERO).unwrap();
                n += 1;
            }
        });
    }
    let started = Instant::now();
    loop {
        std::thread::sleep(Duration::from_millis(2));
        let counts: Vec<String> = acked
            .iter()
            .map(|a| a.load(Ordering::Acquire).to_string())
            .collect();
        println!("acked {}", counts.join(" "));
        // The parent kills long before this; never outlive a lost parent.
        if started.elapsed() > Duration::from_secs(60) {
            std::process::exit(3);
        }
    }
}

/// How many leading commits `t/0, t/1, …` of `thread` the database holds,
/// asserting there is no hole: everything after the first missing key is
/// missing too. Each writer commits in order, so a hole would be a later
/// commit recovered without an earlier one of the same thread.
fn recovered_prefix(db: &DB, cf: &Arc<ColumnFamily>, thread: usize, bound: usize) -> usize {
    let mut prefix = 0;
    while prefix < bound && db.get(cf, &key(thread, prefix)).is_ok() {
        assert_eq!(db.get(cf, &key(thread, prefix)).unwrap(), prefix.to_le_bytes());
        prefix += 1;
    }
    for i in prefix..bound + 64 {
        assert!(
            db.get(cf, &key(thread, i)).is_err(),
            "thread {thread}: commit {i} recovered without commit {prefix}"
        );
    }
    prefix
}

fn run_crash(scenario: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["group_commit_crash_child", "--exact", "--nocapture"])
        .env(CRASH_DIR_ENV, &path)
        .env(CRASH_SCENARIO_ENV, scenario)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("spawn the crash child");
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    // Let the writers get well into the stream — several rotations and
    // flushes — before the kill.
    // With `park`, wait instead for the writers to stall behind the parked
    // leader: then the kill lands mid-install.
    let park = scenario.ends_with(":park");
    let deadline = Instant::now() + Duration::from_secs(if park { 90 } else { 30 });
    let (mut parked, mut last_total, mut unchanged) = (None, usize::MAX, 0);
    let acked = loop {
        let line = lines.next().expect("the child exited early").unwrap();
        if let Some(k) = line.strip_prefix("parking ") {
            parked = Some(k.to_string());
            continue;
        }
        let Some(counts) = line.strip_prefix("acked ") else {
            continue;
        };
        let counts: Vec<usize> = counts.split(' ').map(|c| c.parse().unwrap()).collect();
        let total: usize = counts.iter().sum();
        if park {
            unchanged = if total == last_total { unchanged + 1 } else { 0 };
            last_total = total;
            // ~1 s without a single acknowledged commit, well into the run.
            if total >= 2_000 && unchanged >= 400 {
                break counts;
            }
            assert!(Instant::now() < deadline, "{scenario}: the writers never stalled");
        } else if total >= 40_000 || Instant::now() > deadline {
            break counts;
        }
    };
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(acked.iter().sum::<usize>() > 0, "{scenario}: nothing committed before the kill");

    let db = DB::open(crash_options(&path, scenario)).unwrap();
    let cf = db.get_column_family("c").unwrap();
    let buffered = scenario.split(':').nth(1) != Some("0");
    let mut recovered = 0;
    for (t, &acked) in acked.iter().enumerate() {
        // The child ran on after its last report, so the true count of
        // acknowledged commits is higher than `acked`: allow a wide margin.
        let prefix = recovered_prefix(&db, &cf, t, acked + 200_000);
        if !buffered {
            // Unbuffered, an acknowledged commit's frame was handed to the OS
            // before the commit returned; a process kill cannot lose it.
            assert!(
                prefix >= acked,
                "{scenario}: thread {t} acknowledged {acked} commits, {prefix} recovered"
            );
        }
        recovered += prefix;
    }
    assert!(
        db.visible_seq() >= recovered as u64,
        "{scenario}: visible sequence {} below the {recovered} recovered commits",
        db.visible_seq()
    );
    if park && !buffered {
        // The parked commit's frame was written before the fault, which fires
        // after its group's records are installed and before the group is
        // published.
        let k = parked.expect("the child reported the key it parked on");
        assert_eq!(db.get(&cf, k.as_bytes()).unwrap(), b"parked", "{scenario}: {k}");
    }
    // And the database still takes commits.
    db.put(&cf, b"after", b"crash", Duration::ZERO).unwrap();
    assert_eq!(db.get(&cf, b"after").unwrap(), b"crash");
}

#[test]
fn a_killed_process_recovers_a_prefix_per_writer_per_cf_unbuffered() {
    run_crash("per-cf:0");
}

#[test]
fn a_killed_process_recovers_a_prefix_per_writer_per_cf_buffered() {
    run_crash("per-cf:65536");
}

#[test]
fn a_killed_process_recovers_a_prefix_per_writer_unified_unbuffered() {
    run_crash("unified:0");
}

#[test]
fn a_killed_process_recovers_a_prefix_per_writer_unified_buffered() {
    run_crash("unified:65536");
}

// A kill while a leader is parked in the middle of a group's install: after
// the group's frames are written and its records are in the memtable, before
// it is published. Debug builds only (the fault hook).

#[cfg(debug_assertions)]
#[test]
fn a_kill_mid_install_recovers_a_prefix_per_writer_per_cf() {
    run_crash("per-cf:0:park");
}

#[cfg(debug_assertions)]
#[test]
fn a_kill_mid_install_recovers_a_prefix_per_writer_unified() {
    run_crash("unified:0:park");
}

#[cfg(debug_assertions)]
#[test]
fn a_kill_mid_install_recovers_a_prefix_per_writer_unified_buffered() {
    run_crash("unified:65536:park");
}

/// An install that unwinds part-way through a group — after the group's
/// frames are written and its records installed, before it is published —
/// leaves no partly installed group visible and fail-stops the database; the
/// next open replays the whole group from the WAL, and every acknowledged
/// commit is there. Debug builds only (the fault hook).
#[cfg(debug_assertions)]
#[test]
fn an_install_that_unwinds_poisons_and_publishes_nothing() {
    for (unified, layout) in layouts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_string();
        let acked: Arc<Vec<AtomicUsize>> =
            Arc::new((0..THREADS).map(|_| AtomicUsize::new(0)).collect());
        let boom;
        {
            let db = Arc::new(DB::open(options(&path, unified, 0, SyncMode::None)).unwrap());
            let cf = db
                .create_column_family("c", family_config(SyncMode::None))
                .unwrap();
            let visible_before = Arc::new(AtomicU64::new(0));
            let writers: Vec<_> = (0..THREADS)
                .map(|t| {
                    let (db, cf, acked) = (db.clone(), cf.clone(), acked.clone());
                    std::thread::spawn(move || {
                        for i in 0..200_000usize {
                            // A writer whose group's install unwinds is the
                            // leader (it panics) or a member (it gets an
                            // error); either way it stops.
                            let put = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                db.put(&cf, &key(t, i), &i.to_le_bytes(), Duration::ZERO)
                            }));
                            match put {
                                Ok(Ok(())) => acked[t].store(i + 1, Ordering::Release),
                                _ => return,
                            }
                        }
                    })
                })
                .collect();
            // Arm, commit, re-arm until a grouped commit fires the fault.
            let mut fired = None;
            for n in 0..10_000usize {
                let k = format!("boom/{n:06}");
                visible_before.store(db.visible_seq(), Ordering::SeqCst);
                db.arm_group_install_fault_for_tests(k.as_bytes(), false);
                let put = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    db.put(&cf, k.as_bytes(), b"boom", Duration::ZERO)
                }));
                if !matches!(put, Ok(Ok(()))) {
                    fired = Some(k);
                    break;
                }
            }
            for writer in writers {
                writer.join().unwrap();
            }
            let k = fired.unwrap_or_else(|| panic!("{layout}: the fault never fired"));
            assert!(
                matches!(
                    db.put(&cf, b"after", b"x", Duration::ZERO),
                    Err(OndaError::Poisoned(_))
                ),
                "{layout}: a group that failed mid-install fail-stops the database"
            );
            assert!(
                db.get(&cf, k.as_bytes()).is_err(),
                "{layout}: the failed group was installed but must not be published"
            );
            drop(cf);
            drop(db);
            boom = k;
        }
        let db = DB::open(options(&path, unified, 0, SyncMode::None)).unwrap();
        let cf = db.get_column_family("c").unwrap();
        assert_eq!(
            db.get(&cf, boom.as_bytes()).unwrap(),
            b"boom",
            "{layout}: the failed group's frames replay whole"
        );
        for (t, acked) in acked.iter().enumerate() {
            let acked = acked.load(Ordering::Acquire);
            for i in 0..acked {
                assert_eq!(
                    db.get(&cf, &key(t, i)).unwrap(),
                    i.to_le_bytes(),
                    "{layout}: acknowledged commit {t}/{i} after reopen"
                );
            }
        }
        db.put(&cf, b"after", b"reopen", Duration::ZERO).unwrap();
    }
}

/// A WAL append cut short — a torn frame at the tail of the one stream every
/// commit appends to — fail-stops the database: replay ends at a torn frame,
/// so any commit acknowledged after it would be lost at the next open. Single
/// commits (one writer, so the single-commit path) in both layouts, through
/// both write paths (`None`: straight to stripe 0; `Full`: the fsync queue).
/// Debug builds only (the fault hook).
#[cfg(debug_assertions)]
#[test]
fn a_torn_wal_append_fail_stops_the_database() {
    for (unified, layout) in layouts() {
        for sync in [SyncMode::None, SyncMode::Full] {
            let what = format!("{layout} {sync:?}");
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().to_str().unwrap().to_string();
            {
                let db = DB::open(options(&path, unified, 0, sync)).unwrap();
                let cf = db.create_column_family("c", family_config(sync)).unwrap();
                db.put(&cf, b"before", b"1", Duration::ZERO).unwrap();
                db.arm_wal_torn_write_for_tests(&cf, 5);
                assert!(
                    db.put(&cf, b"torn", b"2", Duration::ZERO).is_err(),
                    "{what}: the torn append fails its commit"
                );
                let after = db.put(&cf, b"after", b"3", Duration::ZERO);
                assert!(
                    matches!(after, Err(OndaError::Poisoned(_))),
                    "{what}: a commit behind a torn frame must not be acknowledged, got {after:?}"
                );
                drop(cf);
            }
            let db = DB::open(options(&path, unified, 0, sync)).unwrap();
            let cf = db.get_column_family("c").unwrap();
            assert_eq!(db.get(&cf, b"before").unwrap(), b"1", "{what}");
            assert!(db.get(&cf, b"torn").is_err(), "{what}: a torn frame does not replay");
            db.put(&cf, b"reopened", b"4", Duration::ZERO).unwrap();
        }
    }
}
