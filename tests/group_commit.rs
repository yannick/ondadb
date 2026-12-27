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

/// Every commit of 8 concurrent writers lands, `visible_seq` moves by exactly
/// one per record, and all of it survives a clean reopen — in both layouts,
/// every sync mode, with and without the WAL buffer.
#[test]
fn concurrent_commits_are_installed_published_and_durable() {
    const PER_THREAD: usize = 1500;
    for (unified, layout) in layouts() {
        for sync in [SyncMode::None, SyncMode::Interval, SyncMode::Full] {
            for buffer in [0, 64 * 1024] {
                let what = format!("{layout} {sync:?} buffer={buffer}");
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().to_str().unwrap().to_string();
                let per_thread = if sync == SyncMode::Full { 150 } else { PER_THREAD };
                {
                    let db = Arc::new(DB::open(options(&path, unified, buffer, sync)).unwrap());
                    let cf = db.create_column_family("c", family_config(sync)).unwrap();
                    let before = db.visible_seq();
                    let barrier = Arc::new(Barrier::new(THREADS));
                    let writers: Vec<_> = (0..THREADS)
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
                    for writer in writers {
                        writer.join().unwrap();
                    }
                    let total = (THREADS * per_thread) as u64;
                    assert_eq!(
                        db.visible_seq() - before,
                        total,
                        "{what}: one published sequence per record, no gap and no skip"
                    );
                    for t in 0..THREADS {
                        for i in 0..per_thread {
                            assert_eq!(db.get(&cf, &key(t, i)).unwrap(), i.to_le_bytes(), "{what}");
                        }
                    }
                    drop(cf);
                    Arc::try_unwrap(db).ok().unwrap().close().unwrap();
                }
                let db = DB::open(options(&path, unified, buffer, sync)).unwrap();
                let cf = db.get_column_family("c").unwrap();
                for t in 0..THREADS {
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
    let deadline = Instant::now() + Duration::from_secs(30);
    let acked = loop {
        let line = lines.next().expect("the child exited early").unwrap();
        let Some(counts) = line.strip_prefix("acked ") else {
            continue;
        };
        let counts: Vec<usize> = counts.split(' ').map(|c| c.parse().unwrap()).collect();
        let total: usize = counts.iter().sum();
        if total >= 40_000 || Instant::now() > deadline {
            break counts;
        }
    };
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(acked.iter().sum::<usize>() > 0, "{scenario}: nothing committed before the kill");

    let db = DB::open(crash_options(&path, scenario)).unwrap();
    let cf = db.get_column_family("c").unwrap();
    let buffered = !scenario.ends_with(":0");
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
