//! Small shared helpers.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;

use crate::error::{OndaError, Result};

/// Fsync the parent directory of `path`, making a newly-created directory
/// entry durable. A path without a parent is already relative to the caller's
/// current directory and needs no additional handling here.
pub(crate) fn sync_parent_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        if parent.as_os_str().is_empty() {
            return Ok(());
        }
        sync_dir(parent)?;
    }
    Ok(())
}

/// Fsync a directory, making the entries created or renamed in it durable.
///
/// Every directory fsync in the crate goes through here, and every by-path
/// file fsync through [`open_for_sync`]:
/// `util::tests::no_sync_on_a_read_only_open_outside_util` keeps it that way,
/// because `File::open(..)` followed by `sync_all`/`sync_data` fails on
/// Windows.
#[cfg(unix)]
pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

/// A no-op where a directory cannot be fsynced.
///
/// On Windows `File::open` opens a directory read-only, and `sync_all` on that
/// handle (`FlushFileBuffers`) fails with "Access is denied", so the unix
/// implementation fails every caller — opening a database dies creating its
/// first column family. There is no supported way to flush one directory's
/// entries there. NTFS journals directory metadata, so a crash leaves
/// directories consistent, but it does not promise that a create or rename
/// made just before a power cut is on disk: that is the weaker guarantee this
/// platform gets. Pebble and Badger make the same choice.
#[cfg(not(unix))]
pub(crate) fn sync_dir(_dir: &Path) -> Result<()> {
    Ok(())
}

/// Open an existing file by path for an fsync (`sync_all` / `sync_data`), for
/// a caller that no longer holds the handle it wrote through.
///
/// Unix fsyncs a read-only handle. Windows cannot (`FlushFileBuffers` needs
/// write access), so there the file is opened for writing — without creating
/// or truncating it.
#[cfg(unix)]
pub(crate) fn open_for_sync(path: &Path) -> std::io::Result<std::fs::File> {
    std::fs::File::open(path)
}

/// See the unix variant.
#[cfg(not(unix))]
pub(crate) fn open_for_sync(path: &Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new().write(true).open(path)
}

/// Fault injection for the catalog's durability calls.
///
/// The crash matrix of the manifest edit log (2.2) is a statement about *which*
/// call failed and *when*, and neither can be produced by manipulating a
/// directory's permission bits: "the second `sync_all` fails, the first
/// succeeded" has no filesystem-level equivalent. So the four catalog calls —
/// `write`, `flush`, `sync_all`, `rename` — consult this shim.
///
/// It is compiled unconditionally rather than behind `cfg(test)`, because the
/// integration tests that drive the matrix are a separate crate and cannot see
/// a `cfg(test)` item. The cost is one thread-local read per catalog write —
/// a path that is already fsync-bound — and the plan is `None` unless a test
/// installs one, so no production write can ever be failed by it. The plan is
/// **thread-local**: a test installs it on its own thread and a background
/// worker is unaffected.
#[doc(hidden)]
pub mod fault {
    use std::cell::Cell;

    /// The calls whose failure the crash matrix distinguishes.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Call {
        Write,
        Flush,
        Sync,
        Rename,
        /// Retirement of an obsolete SSTable file
        /// (`DbInner::remove_sst_file`). Unlike the four above this does not
        /// surface an error anywhere — the unlink is best-effort by design —
        /// so the injection simply **skips** it, which is precisely the state a
        /// crash between the durable catalog edit and the unlink leaves behind
        /// (`excise_crash_before_unlink`).
        Unlink,
        /// A memtable rotation opening its next WAL segment
        /// (`ColumnFamily::prepare_rotation`, `UnifiedStore::prepare_rotation`).
        /// The open fails before it touches the filesystem, which is what a
        /// full disk or an exhausted descriptor table does to it. The rotation
        /// runs on the thread that asked for it — a commit past the size
        /// threshold, `flush_memtable`, a checkpoint — so the thread-local
        /// plan reaches it.
        WalOpen,
    }

    thread_local! {
        static PLAN: Cell<Option<(Call, u32)>> = const { Cell::new(None) };
        static SEEN: Cell<u32> = const { Cell::new(0) };
    }

    /// Fail the `nth` (1-based) occurrence of `call` on this thread, and no
    /// other call. Replaces any previous plan.
    pub fn fail_nth(call: Call, nth: u32) {
        assert!(nth >= 1, "occurrences are 1-based");
        PLAN.with(|p| p.set(Some((call, nth))));
        SEEN.with(|s| s.set(0));
    }

    /// Remove any installed plan. Always call this once the failing operation
    /// has been driven, so the rest of the test runs on a healthy filesystem.
    pub fn clear() {
        PLAN.with(|p| p.set(None));
        SEEN.with(|s| s.set(0));
    }

    /// Whether a plan is installed and has not fired yet.
    pub fn armed() -> bool {
        PLAN.with(|p| p.get()).is_some()
    }

    /// Consult the plan for one call site. `Ok(())` unless this is exactly the
    /// occurrence the test asked to fail.
    pub(crate) fn check(call: Call) -> std::io::Result<()> {
        let Some((want, nth)) = PLAN.with(|p| p.get()) else {
            return Ok(());
        };
        if want != call {
            return Ok(());
        }
        let seen = SEEN.with(|s| {
            let n = s.get() + 1;
            s.set(n);
            n
        });
        if seen == nth {
            return Err(std::io::Error::other(format!(
                "injected {call:?} failure (occurrence {nth})"
            )));
        }
        Ok(())
    }
}

/// A blocking counting semaphore: the database-wide bound on data-block reads
/// the batched point-read planner has in flight
/// ([`Options::max_concurrent_block_reads`](crate::Options::max_concurrent_block_reads)).
///
/// Plain `Mutex` + `Condvar`: a permit is held across one storage read, which
/// is milliseconds on the tiers this exists for, so the lock is never the cost.
pub(crate) struct Semaphore {
    free: Mutex<usize>,
    cv: parking_lot::Condvar,
    limit: usize,
}

/// One held permit; returned on drop, so an unwinding reader cannot leak it.
pub(crate) struct SemaphorePermit<'a>(&'a Semaphore);

impl Semaphore {
    pub(crate) fn new(limit: usize) -> Semaphore {
        let limit = limit.max(1);
        Semaphore {
            free: Mutex::new(limit),
            cv: parking_lot::Condvar::new(),
            limit,
        }
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// Take a permit, waiting if none is free. Returns the permit and whether
    /// it had to wait — the signal that the bound, not the device, is what
    /// limits the batch.
    pub(crate) fn acquire(&self) -> (SemaphorePermit<'_>, bool) {
        let mut free = self.free.lock();
        let mut waited = false;
        while *free == 0 {
            waited = true;
            self.cv.wait(&mut free);
        }
        *free -= 1;
        (SemaphorePermit(self), waited)
    }
}

impl Drop for SemaphorePermit<'_> {
    fn drop(&mut self) {
        *self.0.free.lock() += 1;
        self.0.cv.notify_one();
    }
}

/// Current wall-clock time in Unix nanoseconds (used for TTL evaluation).
pub fn now_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Report a recovery-time anomaly the caller cannot be handed as an error.
///
/// The engine has no logging framework and deliberately does not grow one: this
/// is for the few cases where an open *succeeds* with state the operator must
/// know about — prepared transactions recovered past
/// [`Options::max_prepared_bytes`](crate::Options::max_prepared_bytes), a 0.9
/// directory read through its deprecated decoders, a table whose range
/// fragments an old release wrote in byte order. Refusing the open instead
/// would leave no way to inspect, let alone resolve, the durable state causing
/// it. At most one line per open, or per process where the remedy is the same
/// for every database.
pub(crate) fn log_warn(message: &str) {
    eprintln!("ondadb: {message}");
}

/// A source of Unix-nanosecond readings, so a test can drive time instead of
/// waiting for it.
pub type ClockFn = std::sync::Arc<dyn Fn() -> i64 + Send + Sync>;

/// The database's injectable wall clock (0.3).
///
/// Read by **periodic-compaction stamping and eligibility only**. Every other
/// timestamp in the engine — `max_entry_time`, TTL evaluation, FIFO age
/// eviction — keeps calling [`now_nanos`] / [`coarse_now_nanos`] directly, so
/// injecting a fake here cannot move tier placement or expiry out from under a
/// test that was not asking for it.
pub(crate) struct Clock {
    f: Mutex<ClockFn>,
}

impl Clock {
    pub(crate) fn new() -> Self {
        Self {
            f: Mutex::new(std::sync::Arc::new(now_nanos)),
        }
    }

    /// Current reading. The closure is cloned out before it is called, so a
    /// clock that reaches back into the database cannot deadlock on this lock.
    pub(crate) fn now(&self) -> i64 {
        let f = self.f.lock().clone();
        f()
    }

    pub(crate) fn set(&self, f: ClockFn) {
        *self.f.lock() = f;
    }
}

impl std::fmt::Debug for Clock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Clock").finish()
    }
}

/// Coarse wall-clock nanos for the READ path's TTL checks.
///
/// `now_nanos()` is a precise clock read on every `get`/`peek_seq`/iterator —
/// measured at ~2 % of a warm point-get workload. TTL expiry does not need
/// nanosecond precision: a boundary that moves by a few milliseconds changes
/// when an already-expired entry stops being served, not whether. On Linux
/// this is `CLOCK_REALTIME_COARSE` (vDSO, tick resolution); elsewhere it
/// falls back to the precise clock.
#[cfg(target_os = "linux")]
#[allow(unsafe_code)] // the crate's single audited exception; see lib.rs
#[allow(clippy::unnecessary_cast)] // timespec field widths depend on the Linux target
pub fn coarse_now_nanos() -> i64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: a valid timespec pointer; COARSE is supported on every Linux
    // this crate targets. On the impossible failure, fall back to precise.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_REALTIME_COARSE, &mut ts) };
    if rc == 0 {
        (ts.tv_sec as i64) * 1_000_000_000 + ts.tv_nsec as i64
    } else {
        now_nanos()
    }
}

#[cfg(not(target_os = "linux"))]
pub fn coarse_now_nanos() -> i64 {
    now_nanos()
}

/// Block until the read path's clock has passed every expiry stamped so far.
///
/// A write stamps its TTL with the precise clock; a read compares it with
/// [`coarse_now_nanos`], which on Linux lags the precise clock by up to a
/// scheduler tick. A test that writes an entry already expired and reads it
/// back at once must call this in between: otherwise the read can still be
/// inside the tick the write happened in, and serves the entry.
#[doc(hidden)]
pub fn wait_for_coarse_clock_for_tests() {
    let stamped = now_nanos();
    while coarse_now_nanos() <= stamped {
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
}

/// Fail-stop flag shared across the DB, its WALs, and background workers.
///
/// After a failed fsync the kernel may have dropped the dirty pages it could
/// not persist, so retrying can silently lose already-acknowledged data. Any
/// durability failure therefore sets this flag once (first reason wins) and
/// every subsequent write commit is rejected with [`OndaError::Poisoned`].
/// Reads stay available; the only recovery is reopening the database, which
/// re-establishes state from what is actually on disk.
#[derive(Default)]
pub(crate) struct Poison {
    flag: AtomicBool,
    reason: Mutex<String>,
}

impl Poison {
    pub fn new() -> Poison {
        Poison::default()
    }

    /// Trip the flag. The first caller's reason is kept.
    pub fn set(&self, why: String) {
        if !self.flag.swap(true, Ordering::SeqCst) {
            *self.reason.lock() = why;
        }
    }

    pub fn is_poisoned(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    pub fn reason(&self) -> Option<String> {
        if self.is_poisoned() {
            Some(self.reason.lock().clone())
        } else {
            None
        }
    }

    /// `Err(Poisoned)` if tripped, for use at write entry points.
    pub fn check(&self) -> Result<()> {
        if self.is_poisoned() {
            Err(OndaError::Poisoned(self.reason.lock().clone()))
        } else {
            Ok(())
        }
    }
}

/// Path of one frozen 0.9 byte-level fixture
/// (`tests/fixtures/legacy-onda/phase1/`). Unit tests in the decoder modules
/// read the corpus through this.
#[cfg(test)]
pub(crate) fn legacy_fixture(name: &str) -> std::path::PathBuf {
    legacy_fixture_path(&format!("phase1/{name}"))
}

/// Path of anything under `tests/fixtures/legacy-onda/` — the 0.9 corpus and
/// the three 0.9.1-written database directories.
#[cfg(test)]
pub(crate) fn legacy_fixture_path(rel: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/legacy-onda")
        .join(rel)
}

/// Deterministic xorshift64 PRNG driving the fuzz-corpus tests. A real PRNG
/// dependency would be a new crate for four lines of arithmetic, and a fixed
/// seed keeps a failure reproducible.
#[cfg(test)]
pub(crate) struct FuzzRng(u64);

#[cfg(test)]
impl FuzzRng {
    pub(crate) fn new(seed: u64) -> FuzzRng {
        FuzzRng(seed | 1)
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    pub(crate) fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next_u64() % n as u64) as usize
        }
    }
}

/// Derive one fuzz case from `seed`: a handful of random byte pokes, plus an
/// occasional truncation (the shape that finds missing length checks).
#[cfg(test)]
pub(crate) fn fuzz_mutate(rng: &mut FuzzRng, seed: &[u8]) -> Vec<u8> {
    let mut out = seed.to_vec();
    if out.is_empty() {
        return out;
    }
    let pokes = 1 + rng.below(4);
    for _ in 0..pokes {
        let at = rng.below(out.len());
        out[at] = rng.next_u64() as u8;
    }
    if rng.below(4) == 0 {
        let keep = rng.below(out.len());
        out.truncate(keep);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `sync_dir` must succeed on a real directory on every platform: on unix
    /// it fsyncs, elsewhere it is a no-op. A failure here is what made every
    /// database open fail on Windows.
    #[test]
    fn sync_dir_succeeds_on_a_real_directory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("f"), b"x").unwrap();
        sync_dir(dir.path()).unwrap();
        sync_parent_dir(&dir.path().join("f")).unwrap();
        let sub = dir.path().join("sub");
        std::fs::create_dir(&sub).unwrap();
        sync_dir(&sub).unwrap();
    }

    /// On unix the error is returned rather than swallowed: a durability
    /// failure has to reach the caller's fail-stop. Elsewhere `sync_dir` is a
    /// no-op and checks nothing.
    #[cfg(unix)]
    #[test]
    fn sync_dir_reports_a_missing_directory() {
        let dir = tempfile::tempdir().unwrap();
        assert!(sync_dir(&dir.path().join("does-not-exist")).is_err());
    }

    /// `open_for_sync` syncs an existing file by path on every platform
    /// without changing it, and reports a missing one.
    #[test]
    fn open_for_sync_syncs_without_changing_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("f");
        std::fs::write(&p, b"contents").unwrap();
        let f = open_for_sync(&p).unwrap();
        f.sync_all().unwrap();
        f.sync_data().unwrap();
        drop(f);
        assert_eq!(std::fs::read(&p).unwrap(), b"contents");
        assert!(open_for_sync(&dir.path().join("missing")).is_err());
    }

    /// The lines of `text` (1-based) where a handle from `File::open` — which
    /// opens read-only — is fsynced: chained on the same line
    /// (`File::open(d)?.sync_all()`), or bound by `let NAME =` or `Ok(NAME)`
    /// and synced as `NAME.sync_all()` / `NAME.sync_data()` within the next
    /// lines. A textual check of the shape that broke Windows, not a borrow
    /// analysis; comments are ignored.
    fn read_only_syncs(text: &str) -> Vec<usize> {
        const WINDOW: usize = 12;
        let lines: Vec<&str> = text
            .lines()
            .map(|l| l.split("//").next().unwrap_or(""))
            .collect();
        let is_sync = |s: &str| s.contains(".sync_all()") || s.contains(".sync_data()");
        let ident_after = |s: &str, prefix: &str| -> Option<String> {
            let at = s.find(prefix)? + prefix.len();
            let name: String = s[at..]
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            (!name.is_empty()).then_some(name)
        };
        let mut hits = Vec::new();
        for (n, line) in lines.iter().enumerate() {
            let Some(at) = line.find("File::open(") else {
                continue;
            };
            if is_sync(&line[at..]) {
                hits.push(n + 1);
                continue;
            }
            let end = (n + WINDOW).min(lines.len());
            let mut names = Vec::new();
            if let Some(name) = ident_after(line, "let mut ").or_else(|| ident_after(line, "let "))
            {
                names.push(name);
            }
            for l in &lines[n..(n + 3).min(end)] {
                if let Some(name) = ident_after(l, "Ok(") {
                    names.push(name);
                }
            }
            let synced = lines[n + 1..end].iter().any(|l| {
                names.iter().any(|name| {
                    is_sync(l)
                        && (l.contains(&format!("{name}.sync_all()"))
                            || l.contains(&format!("{name}.sync_data()")))
                })
            });
            if synced {
                hits.push(n + 1);
            }
        }
        hits
    }

    /// No source file outside this module fsyncs a handle from `File::open`.
    ///
    /// That is how a directory is fsynced on unix, and it fails on Windows:
    /// `File::open` opens read-only, and `FlushFileBuffers` on a read-only
    /// handle returns "Access is denied" — for a directory and for a file. A
    /// private copy of the unix helper in `upgrade.rs` and the closed-WAL
    /// segment sync in `wal.rs` had that shape. Directories go through
    /// [`sync_dir`], files synced by path through [`open_for_sync`]; files
    /// written through their own handle (`File::create`, `OpenOptions` with
    /// `write`/`append`) are not flagged.
    #[test]
    fn no_sync_on_a_read_only_open_outside_util() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut offenders = Vec::new();
        let mut stack = vec![root];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                if path.extension().is_none_or(|e| e != "rs") || path.ends_with("src/util.rs") {
                    continue;
                }
                let text = std::fs::read_to_string(&path).unwrap();
                for n in read_only_syncs(&text) {
                    offenders.push(format!("{}:{n}", path.display()));
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "fsync of a handle from `File::open`, which fails on Windows; use \
             `util::sync_dir` for a directory and `util::open_for_sync` for a \
             file synced by path:\n{}",
            offenders.join("\n")
        );
    }

    /// The scan flags the shapes that broke Windows and leaves file syncs
    /// through a writable handle alone.
    #[test]
    fn read_only_sync_scan_catches_the_old_helpers() {
        // upgrade.rs's private `sync_dir` before this fix.
        let old_upgrade = "fn sync_dir(dir: &Path) -> Result<()> {\n    \
                           std::fs::File::open(dir)?.sync_all()?;\n    Ok(())\n}\n";
        assert_eq!(read_only_syncs(old_upgrade), vec![2]);
        // wal.rs's `sync_closed_segment` before this fix.
        let old_wal = "    for k in 0..WAL_STRIPES {\n        \
                       match File::open(stripe_path(base.as_ref(), k)) {\n            \
                       Ok(file) => file.sync_data()?,\n            \
                       Err(e) => return Err(e.into()),\n        }\n    }\n";
        assert_eq!(read_only_syncs(old_wal), vec![2]);
        // storage.rs's `LocalStorageWriter::finish` before this fix.
        let old_storage = "            if let Ok(d) = File::open(&dir) {\n                \
                           let _ = d.sync_all();\n            }\n";
        assert_eq!(read_only_syncs(old_storage), vec![1]);
        let bound = "let d = File::open(dir)?;\nd.sync_all()?;\n";
        assert_eq!(read_only_syncs(bound), vec![1]);

        let writes = "let mut f = File::create(p)?;\nf.write_all(b)?;\nf.sync_all()?;\n\
                      let mut src = File::open(from)?;\nstd::io::copy(&mut src, &mut w)?;\n\
                      w.sync_all()?;\nlet g = OpenOptions::new().append(true).open(p)?;\n\
                      g.sync_data()?;\n";
        assert!(read_only_syncs(writes).is_empty());
        let fixed = "sync_dir(parent)?;\nopen_for_sync(to)?.sync_all()?;\n";
        assert!(read_only_syncs(fixed).is_empty());
    }
}
