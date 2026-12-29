//! Database: column-family registry, global commit-sequence management, snapshot
//! tracking, background flush/compaction workers, recovery, and the durable
//! manifest.
//!
//! the publish-sequence machinery
//! advances the visible sequence gap-free as concurrent commits complete, and
//! background work runs on std threads fed by crossbeam channels.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use crossbeam_channel::{unbounded, Receiver, Sender};
use parking_lot::{Mutex, RwLock};

use crate::cache::{BlockCache, FileCache};
use crate::column_family::{CfCtx, ColumnFamily, FlushJob, ImmMemtable, SstHandle};
use crate::compaction;
use crate::comparator::{comparator_by_name, resolve_comparator, ComparatorRef};
use crate::config::{ColumnFamilyConfig, Options};
use crate::error::{OndaError, Result};
use crate::manifest::{manifest_path, CfManifest, Manifest, WalLayout};
use crate::manifest_edit::VersionEdit;

const MAX_CF_NAME_LEN: usize = 128;
const WORKER_TICK: Duration = Duration::from_millis(50);

/// How long a fixed snapshot waits for publication to reach its own thread's
/// last commit before it pins the plain watermark instead (see
/// `DbInner::wait_visible_at_own_floor`). It has to outlast the longest time a
/// healthy commit can sit between reserving its sequences and publishing
/// them, and that includes a write stall: a writer waits for a flush *inside*
/// its apply, with its range already reserved. One second, the bound until
/// 0.20.0, was shorter than a flush on a slow disk.
const OWN_FLOOR_WAIT: Duration = Duration::from_secs(30);

/// [`DbInner::periodic_check`] value meaning "no column family enables periodic
/// compaction" — the default, and a single relaxed load's worth of cost.
pub(crate) const PERIODIC_DISABLED: u64 = u64::MAX;
/// Floor of the derived periodic-scan cadence: an interval of a few seconds
/// must not turn the compaction worker into a spin loop.
const PERIODIC_CHECK_MIN: Duration = Duration::from_secs(1);
/// Ceiling of the derived cadence. A month-long interval still gets looked at
/// four times an hour, so the reclaim lag stays bounded by `interval + check +
/// one job` as the acceptance criterion states.
const PERIODIC_CHECK_MAX: Duration = Duration::from_secs(15 * 60);

/// Derived scan cadence for one family's interval: a quarter of it, clamped.
pub(crate) fn periodic_check_interval(interval: Duration) -> Duration {
    (interval / 4).clamp(PERIODIC_CHECK_MIN, PERIODIC_CHECK_MAX)
}
static NEXT_DB_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

/// The database's view of its `MANIFEST-EDITS` cursor (2.2).
///
/// `next_edit_id` is always `applied_through + 1` at the moment a snapshot is
/// written; between snapshots the log holds ids `applied_through + 1 ..
/// next_edit_id - 1`. `log` is `None` until `CAP_MANIFEST_EDITS` is durably
/// enabled — a database without the capability keeps rewriting whole snapshots,
/// byte-for-byte as every release before 2.2 did.
#[derive(Debug)]
struct EditLogState {
    generation: u64,
    applied_through: u64,
    next_edit_id: u64,
    log: Option<crate::manifest_edit::EditLog>,
    /// Size of the last snapshot written, feeding the compaction trigger's
    /// "don't rewrite 40 MiB to reclaim 4" arm.
    snapshot_bytes: u64,
    /// At least the `global_seq` a replay of the snapshot and the log holds
    /// before reconciliation: the recovered value at open, the value of every
    /// snapshot written since, raised by every `SetGlobalSeq` appended. A
    /// `SetGlobalSeq` below it would fail its replay precondition, so this is
    /// what one is built against ([`DbInner::catalog_global_seq`]).
    ///
    /// A **lower bound for the precondition only, never a record of what is
    /// durable**: seeded at open from the *reconciled* recovery value, it can
    /// sit above what the snapshot and log on disk hold until a snapshot is
    /// written. Nothing may skip recording a sequence because it is at or
    /// below this.
    catalog_global_seq: u64,
}

impl Default for EditLogState {
    fn default() -> EditLogState {
        EditLogState {
            generation: 0,
            applied_through: 0,
            next_edit_id: 1,
            log: None,
            snapshot_bytes: 0,
            catalog_global_seq: 0,
        }
    }
}

/// Proof that the holder is inside a catalog transaction's publish step (2.2).
///
/// Every function that installs a new level set — the six publication
/// primitives listed in `docs/architecture.md`, plus the CF-registry and
/// partition-rule publications — takes one of these by reference. The type has
/// a private field and no public constructor, so a token can only be minted in
/// this module, and this module mints one in exactly two places:
///
/// * [`DbInner::catalog_txn`], after the edit record's fsync returned `Ok`;
/// * [`DbInner::prepare_capability`], whose staging is published by a **full
///   snapshot rewrite** rather than an edit — it is the path that turns the
///   edit log on, so it cannot itself be an edit.
///
/// That is what makes "no catalog mutation happens outside `catalog_txn`" a
/// compile-time property of `column_family.rs`, `compaction.rs`, `parts.rs`,
/// `ingest.rs` and `maintenance.rs` rather than a convention.
#[derive(Debug)]
pub(crate) struct Publish(());

impl Publish {
    /// Minted by `catalog_txn` once the edit is durable.
    fn after_durable_edit() -> Publish {
        Publish(())
    }

    /// Minted by the capability-enable path, which publishes through a full
    /// snapshot (see the type documentation).
    fn for_snapshot_rewrite() -> Publish {
        Publish(())
    }
}

struct PublishState {
    cursor: u64,                  // next start sequence expected to publish
    completed: HashMap<u64, u64>, // start -> end of completed-but-unpublished ranges
}

/// Minimum charge for retiring one file, in bytes.
///
/// An unlink is metadata IO: it costs a directory update and an inode free even
/// when the file itself is empty, and a column family with no separated values
/// retires a zero-byte `<id>.vlog` at every compaction. Charging the literal
/// size would make a storm of those free, and a storm of tiny deletions is
/// precisely what saturates a device with metadata work. One filesystem block
/// is the documented floor.
pub const DELETE_METADATA_BYTES: u64 = 4096;

/// Which paths part moves have written to, and when.
///
/// File ids are never reused, but a table keeps its id across a part move and
/// every tier names its files by id: a part moved away and moved back is
/// written to exactly the path its first move's source deletion names. That
/// deletion is queued at the first move's commit and runs later — when a
/// deletion pause (checkpoint, backup, detach, export, freeze) ends, or when
/// the pacing worker reaches it — and used to unlink the live copy then.
///
/// A move claims every destination path before it writes any of them
/// ([`DbInner::claim_move_destinations`]). A deletion records the epoch it was
/// queued at, and when it runs it skips a path claimed after that: what is
/// there now is a later move's copy, which the catalog names (or a failed
/// move's debris, which the open-time sweep collects). A deletion queued after
/// the claim is a real retirement of the new copy and runs.
///
/// A claim only matters to deletions queued before it, so it is dropped once
/// every such deletion has run: `outstanding` counts the deletions not yet
/// run by the epoch they were queued at, which bounds the map by what is
/// queued rather than by every path ever moved.
#[derive(Debug, Default)]
pub(crate) struct MoveClaims {
    epoch: AtomicU64,
    inner: Mutex<MoveClaimsInner>,
    /// Signalled when a running deletion of a path ends: [`claim`](Self::claim)
    /// waits on it.
    finished: parking_lot::Condvar,
}

#[derive(Debug, Default)]
struct MoveClaimsInner {
    claims: HashMap<String, u64>,
    outstanding: BTreeMap<u64, usize>,
    /// Paths a deletion is removing right now, with multiplicity. The check
    /// against the claims and this mark are one step under the mutex, and
    /// the delete itself runs outside it (an S3 DELETE is a round trip, with
    /// retries); a claim of a marked path waits until the delete is done, so
    /// the delete can never land on the copy the move writes next.
    deleting: HashMap<String, usize>,
}

impl MoveClaimsInner {
    /// Drop the claims no outstanding deletion predates.
    fn prune(&mut self) {
        let oldest = self.outstanding.keys().next().copied().unwrap_or(u64::MAX);
        self.claims.retain(|_, e| *e > oldest);
    }
}

impl MoveClaims {
    /// Register a deletion queued now, and return the epoch it records.
    fn enqueue(&self) -> u64 {
        let mut inner = self.inner.lock();
        let e = self.epoch.load(Ordering::SeqCst);
        *inner.outstanding.entry(e).or_default() += 1;
        e
    }

    /// A deletion queued at `queued_at` ran (or was skipped).
    fn done(&self, queued_at: u64) {
        let mut inner = self.inner.lock();
        if let Some(n) = inner.outstanding.get_mut(&queued_at) {
            *n -= 1;
            if *n == 0 {
                inner.outstanding.remove(&queued_at);
            }
        }
        inner.prune();
    }

    /// Mark `path` as written by a move from now on. Waits for a deletion of
    /// `path` that is running now: it was decided before this claim.
    pub(crate) fn claim(&self, path: &str) {
        let mut inner = self.inner.lock();
        while inner.deleting.contains_key(path) {
            self.finished.wait(&mut inner);
        }
        let e = self.epoch.fetch_add(1, Ordering::SeqCst) + 1;
        inner.claims.insert(path.to_string(), e);
        inner.prune();
    }

    #[cfg(test)]
    pub(crate) fn len_for_tests(&self) -> usize {
        self.inner.lock().claims.len()
    }

    #[cfg(test)]
    pub(crate) fn enqueue_for_tests(&self) -> u64 {
        self.enqueue()
    }

    #[cfg(test)]
    pub(crate) fn done_for_tests(&self, queued_at: u64) {
        self.done(queued_at)
    }

    /// Start deleting `path` for a deletion queued at `queued_at`: false if a
    /// move claimed the path since, otherwise mark it as being deleted until
    /// [`end_delete`](Self::end_delete).
    fn begin_delete(&self, path: &str, queued_at: u64) -> bool {
        let mut inner = self.inner.lock();
        if inner.claims.get(path).is_some_and(|&e| e > queued_at) {
            return false;
        }
        *inner.deleting.entry(path.to_string()).or_default() += 1;
        true
    }

    /// The deletion of `path` [`begin_delete`](Self::begin_delete) marked is
    /// done (or gave up).
    fn end_delete(&self, path: &str) {
        let mut inner = self.inner.lock();
        if let Some(n) = inner.deleting.get_mut(path) {
            *n -= 1;
            if *n == 0 {
                inner.deleting.remove(path);
            }
        }
        drop(inner);
        self.finished.notify_all();
    }
}

/// A local file's identity (device, inode), the second guard on a deferred
/// unlink: a move writes its local destination through a scratch file renamed
/// into place, so a path re-created after the deletion was queued names
/// another inode.
#[cfg(unix)]
fn file_identity(path: &str) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt as _;
    std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

#[cfg(not(unix))]
fn file_identity(_path: &str) -> Option<(u64, u64)> {
    None
}

/// One file to retire, and what its removal is charged.
#[derive(Debug)]
struct DeleteTask {
    path: String,
    /// The file's size, floored at [`DELETE_METADATA_BYTES`].
    bytes: u64,
    /// The backend holding `path` when it is not a local file — an object on a
    /// remote tier a part was demoted off. `None` is a plain local unlink.
    storage: Option<Arc<dyn crate::storage::Storage>>,
    /// The move claims and the epoch this deletion was queued at
    /// ([`MoveClaims`]): a path a move claimed since is not this deletion's.
    claims: Option<(Arc<MoveClaims>, u64)>,
    /// A local file's identity when the deletion was queued; `None` for an
    /// object, or a file that was already gone.
    ident: Option<(u64, u64)>,
}

impl DeleteTask {
    fn run(&self) {
        self.unlink();
        if let Some((claims, queued_at)) = &self.claims {
            claims.done(*queued_at);
        }
    }

    fn unlink(&self) {
        // The claim check and the "deleting" mark are one step; the I/O runs
        // outside the lock, and the mark goes when it returns.
        struct Marked<'a>(&'a MoveClaims, &'a str);
        impl Drop for Marked<'_> {
            fn drop(&mut self) {
                self.0.end_delete(self.1);
            }
        }
        let _marked = match &self.claims {
            Some((claims, queued_at)) => {
                if !claims.begin_delete(&self.path, *queued_at) {
                    return;
                }
                Some(Marked(claims, &self.path))
            }
            None => None,
        };
        if self.storage.is_none() {
            if let Some(ident) = self.ident {
                if file_identity(&self.path) != Some(ident) {
                    // Gone, or another file under the name now.
                    return;
                }
            }
        }
        match &self.storage {
            Some(storage) => {
                let _ = storage.delete(&self.path);
            }
            None => {
                let _ = std::fs::remove_file(&self.path);
            }
        }
    }
}

/// The thread that performs paced unlinks, present only when
/// `Options::obsolete_delete_bytes_per_second` is non-zero.
struct DeletionWorker {
    /// FIFO queue to the worker. `None` after [`FileDeletionState::drain`] has
    /// closed it (at `close`), from which point deletions unlink inline again —
    /// there is no thread left to hand them to.
    tx: Mutex<Option<Sender<DeleteTask>>>,
    handle: Mutex<Option<JoinHandle<()>>>,
    /// Admission control for the unlinks. Its own bucket at the deletion rate,
    /// unless the embedder injected a limiter — one supplied limiter means one
    /// device budget covering every class.
    limiter: Option<Arc<dyn crate::ioctrl::IoLimiter>>,
}

/// Deferred-deletion control for consistent checkpoints/backups, plus the
/// optional pacing worker.
///
/// While `paused.disabled > 0`, obsolete SSTable files are recorded in
/// `paused.pending` instead of being unlinked or queued, so a snapshot can copy
/// a self-consistent file set even while compaction runs. That path is
/// unchanged by pacing: the pause is what backup correctness rests on, and the
/// worker must not become a way around it.
struct FileDeletionState {
    paused: Mutex<PausedDeletions>,
    /// `None` — the default — means unlink inline on the caller's thread, with
    /// no channel and no thread, exactly as every release before 0.6.
    worker: Option<DeletionWorker>,
}

#[derive(Default)]
struct PausedDeletions {
    disabled: u32,
    pending: Vec<DeleteTask>,
}

impl FileDeletionState {
    /// Build the deletion state for `opts`, spawning the worker only when a
    /// rate is configured.
    fn new(opts: &Options) -> FileDeletionState {
        let rate = opts.obsolete_delete_bytes_per_second;
        let worker = (rate > 0).then(|| {
            // Same construction rule as the DB-wide limiter: an injected
            // limiter wins outright, otherwise a bucket at the deletion rate.
            let limiter = crate::ioctrl::limiter_for(
                rate,
                opts.background_io_burst_bytes,
                opts.io_limiter.clone(),
            );
            let (tx, rx) = unbounded::<DeleteTask>();
            let worker_limiter = limiter.clone();
            let handle = std::thread::Builder::new()
                .name("onda-delete".into())
                .spawn(move || deletion_worker(rx, worker_limiter))
                .expect("spawn deletion worker");
            DeletionWorker {
                tx: Mutex::new(Some(tx)),
                handle: Mutex::new(Some(handle)),
                limiter,
            }
        });
        FileDeletionState {
            paused: Mutex::new(PausedDeletions::default()),
            worker,
        }
    }

    /// Retire one file: hand it to the worker, or unlink it here.
    ///
    /// The inline case is not only the unpaced default — it is also the
    /// fallback once the queue has been closed at `close`, so a late deletion
    /// can never be silently dropped on the floor.
    fn dispatch(&self, task: DeleteTask) {
        let task = match &self.worker {
            Some(worker) => {
                let tx = worker.tx.lock();
                match tx.as_ref() {
                    Some(tx) => match tx.send(task) {
                        Ok(()) => return,
                        // The worker died; take the task back and do it here
                        // rather than lose the file.
                        Err(err) => err.into_inner(),
                    },
                    None => task,
                }
            }
            None => task,
        };
        task.run();
    }

    /// Close the queue and join the worker, unlinking everything already
    /// queued. Idempotent.
    fn drain(&self) {
        let Some(worker) = &self.worker else {
            return;
        };
        // Dropping the only sender is what ends the worker's `for` loop — after
        // it has drained every task still in the channel, which is exactly the
        // ordering close needs.
        drop(worker.tx.lock().take());
        let handle = worker.handle.lock().take();
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }

    /// Release a worker parked on its bucket. See `DbInner::cancel_background_io`.
    fn cancel(&self) {
        if let Some(worker) = &self.worker {
            if let Some(limiter) = &worker.limiter {
                limiter.cancel();
            }
        }
    }
}

/// Unlink obsolete files in FIFO order, paced by `limiter`.
///
/// Order is not load-bearing — file ids are never reused, so no later task can
/// depend on an earlier one having run — but FIFO keeps the queue's depth a
/// function of the rate alone.
fn deletion_worker(rx: Receiver<DeleteTask>, limiter: Option<Arc<dyn crate::ioctrl::IoLimiter>>) {
    // Dedicated thread: set the class once, never restore it.
    crate::ioctrl::set_class(crate::ioctrl::IoClass::ObsoleteDelete);
    // Ends when the sender is dropped *and* the queue is empty: `drain` relies
    // on that to guarantee every queued file is gone before it returns.
    for task in rx {
        crate::ioctrl::charge(&limiter, task.bytes);
        task.run();
    }
}

/// Internal database state shared with workers and column families.
pub struct DbInner {
    pub(crate) opts: Options,
    pub(crate) dir: String,
    pub(crate) instance_id: u64,
    pub(crate) cfs: RwLock<HashMap<String, Arc<ColumnFamily>>>,
    /// CFs keyed by their stable id, for unified-memtable flush routing.
    pub(crate) cf_by_id: RwLock<HashMap<u64, Arc<ColumnFamily>>>,
    pub(crate) ctx: Arc<CfCtx>,
    pub(crate) unified: Option<Arc<crate::unified::UnifiedStore>>,
    /// Bandwidth admission for background IO, or `None` when unlimited (the
    /// default). The same object the column families carry into their readers
    /// and writers; held here so the caller-thread background paths
    /// (`run_manual`, `flush_memtable`, ingest) can install it, and so close
    /// and fail-stop can cancel it.
    pub(crate) io_limiter: Option<Arc<dyn crate::ioctrl::IoLimiter>>,

    next_seq: AtomicU64,
    visible: AtomicU64,
    publish: Mutex<PublishState>,
    snapshots: Mutex<BTreeMap<u64, usize>>,
    /// Transaction ids, for pessimistic locking's wait-die age order (3.3).
    ///
    /// A counter of its own, not `next_seq`: transactions that never commit
    /// must not burn sequence numbers. And `read_seq` cannot serve as an
    /// identity — it is `visible_seq()` at the fixed levels but
    /// `read_floor_seq()` at the others, many concurrent transactions pin the
    /// same watermark (which is why the snapshot pins are refcounted), and
    /// `reset` reassigns it.
    txn_ids: AtomicU64,
    /// Point locks held by pessimistic transactions (3.3).
    ///
    /// Empty — and untouched — in every database that never calls
    /// [`DB::begin_pessimistic`]. Its mutex is a **leaf** on the acquisition
    /// path: `acquire` blocks holding nothing else. The one nesting is
    /// `commit_mu` → `txn_locks`, in `Txn::prepare`'s lock-to-reservation
    /// conversion and on `commit`'s early-return paths; never the reverse.
    pub(crate) txn_locks: crate::txn_lock::LockTable,
    pub(crate) commit_mu: Mutex<()>,
    /// The leader/follower queue in front of `commit_mu` (issue #62): an
    /// allocating point commit that finds two or more other committers inside
    /// enqueues here, and one leader runs a group of queued commits inside a
    /// single `commit_mu` critical section (`txn.rs`, `run_commit_group`).
    /// Its mutex is a leaf: nothing is acquired under it, and it is never
    /// taken with `commit_mu` held.
    pub(crate) commit_queue: crate::group_commit::CommitQueue<crate::txn::GroupJob>,
    /// Committed-span index (1.2), or `None` when the build never needs one.
    ///
    /// Its lock sits immediately **after** `commit_mu` and **before**
    /// `manifest_mu` (see `docs/concurrency-and-safety.md`). Always present, but
    /// only touched once `CAP_RANGE_DELETES` is active, so a database that
    /// never issues a range delete pays one relaxed capability load per commit.
    pub(crate) span_index: Arc<crate::span_index::SpanIndex>,
    /// Reservation registry for durable prepared transactions (3.2).
    ///
    /// Taken **inside** `commit_mu` on every write path, and never while
    /// `wal_gens` is held. Empty in every database with no prepared
    /// transaction, which is why `prepared_live` exists beside it.
    pub(crate) prepared: Mutex<crate::prepared::PreparedRegistry>,
    /// Whether the registry reserves anything, as one relaxed word.
    ///
    /// Rule 5 puts the reservation check on *every* commit — including the
    /// single-op `put`/`delete` path, which took no lock at all before 3.2. In
    /// the steady state (no prepared transaction) that check must cost a load,
    /// not a mutex acquisition. Written only under `commit_mu`, so a commit
    /// that reads it under the same lock cannot observe a stale zero.
    pub(crate) prepared_live: AtomicUsize,
    /// Test lever: run by `Txn::prepare` once its frame is durable and before
    /// the prepare is registered and its generation pinned — the window a
    /// concurrent rotation and flush must not be able to enter. `None` in
    /// production; see `DB::set_prepare_durable_hook_for_tests`.
    pub(crate) prepare_durable_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// WAL generation pins and the retirement sweep (3.2).
    ///
    /// A leaf lock: flush workers take it holding nothing, and no path holds it
    /// while taking `prepared` or `commit_mu`.
    pub(crate) wal_gens: Mutex<crate::prepared::WalGenState>,
    /// The durable replay floor of the unified WAL (`CAP_WAL_FLOOR`): the
    /// lowest generation whose data records replay. Raised only inside a
    /// unified flush's `catalog_txn`, whose edit closure computes it under
    /// `manifest_mu` and whose publish stores it, so a snapshot written in the
    /// same critical section carries the value the edit made durable.
    pub(crate) wal_floor: AtomicU64,

    next_file_id: AtomicU64,
    pub(crate) closing: Arc<AtomicBool>,
    /// Number of live [`DB`] handles.
    ///
    /// `Drop` cannot use `Arc::strong_count(&inner)` to decide whether it is
    /// the last handle: the flush and compaction workers each hold an
    /// `Arc<DbInner>` clone, so that count never reaches 1 while the database
    /// is running, and the close-on-drop path was therefore dead. Counting
    /// handles explicitly separates "the user still has a `DB`" from "a worker
    /// still holds the inner state".
    pub(crate) handles: Arc<std::sync::atomic::AtomicUsize>,
    stop: Arc<AtomicBool>,
    pub(crate) pending_flush: Arc<AtomicUsize>,
    /// Guards the scheduled part-mover pass so only one compaction worker runs
    /// it at a time.
    pub(crate) mover_running: AtomicBool,
    /// Guards the scheduled periodic-compaction scan, mirroring
    /// [`mover_running`](Self::mover_running) field for field. With
    /// `num_compaction_threads` workers, an unguarded scan would have every one
    /// of them walk the same levels and enqueue the same column family each
    /// derived interval.
    pub(crate) periodic_running: AtomicBool,
    /// Derived periodic-scan cadence in nanoseconds — the minimum over every
    /// column family of `periodic_compaction_interval / 4`, clamped to
    /// `[1s, 15m]` — or [`PERIODIC_DISABLED`] when no family enables the
    /// feature.
    ///
    /// Cached as one atomic so the compaction worker's default path is a single
    /// relaxed load per tick rather than a lock on the CF map: a database that
    /// never sets the option must gain no per-tick work at all. Creating or
    /// opening a family can only lower it ([`note_periodic_cf`](Self::note_periodic_cf));
    /// [`DB::alter_column_family`] recomputes it from every live family
    /// ([`recompute_periodic_check`](Self::recompute_periodic_check)), so a
    /// lengthened or disabled interval raises it again.
    pub(crate) periodic_check: AtomicU64,

    /// Admission for the **extra** threads a compaction job spawns to run its
    /// spans in parallel (0.8). See [`SpanPermits`].
    pub(crate) span_permits: SpanPermits,

    /// Serializes manifest rebuild+write. Multiple flush workers, the compaction
    /// worker, and CF create/drop all call `persist_manifest` concurrently; without
    /// this they would race on the shared temp file and could publish a torn manifest.
    manifest_mu: Mutex<()>,
    /// Serializes the catalog-shape changes that must *validate* before they
    /// publish: CF create / create-many / drop / clear, and partition-rule
    /// add/remove (2.2 slice 9).
    ///
    /// Before the migration these held `cfs.write()` (or the CF's rule lock)
    /// across the validation and the insert, which is no longer possible: the
    /// publication now happens inside `catalog_txn`, and `catalog_txn` takes
    /// `manifest_mu` and then `cfs.read()` — taking `cfs.write()` first would
    /// deadlock the moment the snapshot-compaction trigger fired. This lock
    /// keeps the "a losing concurrent creator sees `Exists`" guarantee those
    /// call sites had. Always taken **before** `manifest_mu`, never after.
    pub(crate) cf_lifecycle_mu: Mutex<()>,
    /// Durable database-wide WAL layout written by `persist_manifest`.
    wal_layout: Mutex<WalLayout>,
    /// Edit-log cursor (2.2), guarded by `manifest_mu` in effect: it is only
    /// read and written inside the manifest critical section. Kept beside the
    /// catalog rather than derived at write time so a full rewrite carries the
    /// cursor forward instead of silently resetting it to "no log".
    edit_log: Mutex<EditLogState>,
    /// Per-database nonce naming this instance's objects on shared tiers
    /// (A2, `SPADINO-A2.md`). Minted at open when a shared tier is configured
    /// and no nonce is recorded yet; `None` otherwise. Never re-minted:
    /// object names embed it.
    pub(crate) instance_nonce: Mutex<Option<u64>>,

    /// Format capabilities this database may **use right now** — the word every
    /// API entry point checks before writing a newer artifact.
    ///
    /// Split from `caps_durable` on purpose. `persist_manifest` encodes
    /// `caps_durable`, so `enable_capability` can stage a bit, make it durable,
    /// and only then flip `caps`. One word could not express that ordering: the
    /// encoder would either write a bit the database is already using
    /// (persist-after-use — a crash then leaves artifacts no reopen can read)
    /// or never write it at all.
    pub(crate) caps: Arc<AtomicU64>,
    /// Capability word the manifest encoder writes — the durable intent, which
    /// leads `caps` for exactly the duration of one `persist_manifest`.
    pub(crate) caps_durable: AtomicU64,
    /// Serializes `enable_capability`, so N concurrent first-enables persist
    /// once and all observe the bit. Never held across `manifest_mu`'s
    /// acquisition order in the other direction: this lock is taken before
    /// `manifest_mu` and before `commit_mu`, and after `cf_lifecycle_mu` by
    /// the one path that holds both, a checkpoint's cut
    /// ([`hold_capabilities`](DbInner::hold_capabilities)).
    enable_mu: Mutex<()>,

    /// Count of successful manifest persists over this DB's lifetime. Cheap
    /// (a single relaxed increment on an already fsync-bound path); exists so
    /// batch operations can assert they collapse N per-item persists into one.
    manifest_persists: AtomicU64,

    file_deletion: FileDeletionState,

    /// Paths part moves wrote, checked by every deferred deletion
    /// ([`MoveClaims`]).
    pub(crate) move_claims: Arc<MoveClaims>,

    workers: Mutex<Vec<JoinHandle<()>>>,

    /// Holds the OS advisory lock on `<dir>/LOCK` for the lifetime of the open
    /// database (exclusive for read-write, shared for read-only). Dropped — and
    /// thereby released — at the end of `close()`.
    lock_file: Mutex<Option<DirLock>>,

    /// What the open that produced this handle did to upgrade a 0.9 directory
    /// (plan C §1.3), for [`DB::last_format_upgrade`]. `None` for every open
    /// that found an epoch-1 directory.
    pub(crate) format_upgrade: Mutex<Option<crate::upgrade::UpgradeReport>>,

    /// Managed sequence mode (`CAP_MANAGED_MODE`): whether this database's
    /// sequences are admitted rather than allocated, and its discard floor.
    /// See [`crate::managed`].
    pub(crate) managed: crate::managed::ManagedState,

    /// This database's lease on a shared
    /// [`ReadResources`](crate::read_resources::ReadResources), or `None` for
    /// private caches. Released at the end of `close()` (or on drop), which is
    /// what lets the resources purge this database's namespace and, once
    /// closing, empty the shared caches.
    read_lease: Mutex<Option<crate::read_resources::ReadLease>>,
    /// The local disk cache remote tiers read through
    /// ([`Options::local_cache_path`]), or `None`.
    local_cache: Option<Arc<crate::local_cache::DiskCache>>,

    /// Fail-stop flag: tripped by any durability failure (WAL fsync, background
    /// flush, manifest persist); checked at every write commit.
    pub(crate) poison: Arc<crate::util::Poison>,

    /// Injectable wall clock, read **only** by periodic-compaction stamping and
    /// eligibility (see [`crate::util::Clock`]). Shared with every
    /// [`CfCtx`](crate::column_family::CfCtx) so flush output stamps from the
    /// same source the picker measures against.
    pub(crate) clock: Arc<crate::util::Clock>,

    /// Count of successful physical WAL `sync_data` calls across every WAL this
    /// DB has opened (per-CF, unified, and post-rotation). Observability/test
    /// hook (see [`DB::wal_sync_count`]); relaxed increments on an fsync-bound path.
    pub(crate) wal_syncs: Arc<AtomicU64>,

    /// Part operations (detach / attach / freeze / export / tier move) currently
    /// running anywhere in this database (1.2).
    ///
    /// Those operations move, hard-link and re-catalogue files in phases that
    /// their own range lock does not span end-to-end — `attach_part` copies
    /// bytes before it knows which range it will claim, and a tier move flips a
    /// manifest entry after its files have already been relocated. Delete-only
    /// excise is opportunistic, so it simply declines to run while any of that
    /// is in flight rather than reason about the interleavings.
    parts_in_flight: AtomicU64,
}

/// Marks a part operation in flight for the lifetime of the guard, so
/// [`crate::excise`] declines to run beside it. See
/// [`DbInner::parts_in_flight`].
#[derive(Debug)]
pub(crate) struct PartsOpGuard<'a> {
    inner: &'a DbInner,
}

impl Drop for PartsOpGuard<'_> {
    fn drop(&mut self) {
        self.inner.parts_in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

/// One instant of the database, for a checkpoint or a backup to copy
/// ([`DbInner::cut_for_snapshot`]).
pub(crate) struct SnapshotCut {
    /// The catalog at the cut.
    pub(crate) manifest: Manifest,
    /// Every family at the cut, the ones `manifest` names.
    pub(crate) cfs: Vec<Arc<ColumnFamily>>,
    /// The memtables sealed at or before the cut whose flush was not yet in
    /// `manifest`, oldest first within each family.
    pub(crate) pending: Vec<Arc<crate::column_family::FlushSlot>>,
    /// The visible sequence at the cut.
    pub(crate) seq: u64,
    /// A managed database's last commit that succeeded, at the cut: what the
    /// copy records as `last_managed_commit`. `None` when it is not managed.
    pub(crate) managed_commit: Option<u64>,
    /// The prepared transactions undecided at the cut, by id. Their frames
    /// live in WAL generations a copy does not take, so the copy holds none
    /// of them (0.24, decision D-Q1): what a coordinator must re-drive
    /// against a restored copy.
    pub(crate) undecided_prepares: Vec<[u8; 16]>,
}

/// Test-only rendezvous **inside** the `commit_mu` critical section (1.2).
///
/// The commit guard is a claim about a lock, and a lock is not directly
/// observable — so the claim is tested by *interleaving*: a commit that reaches
/// this point parks until the test releases it, and the test then checks
/// whether another commit that takes `commit_mu` can proceed meanwhile. The
/// park sits inside the guard's scope, so if the guard were not taken the
/// concurrent commit would complete and the test would fail.
///
/// Debug builds only, armed explicitly, fires once. Mirrors
/// [`crate::memtable::snapshot_calls`] as a test hook that lives in the code it
/// measures rather than in a parallel copy of it.
#[cfg(debug_assertions)]
pub mod commit_park {
    use std::sync::atomic::Ordering;
    use std::sync::mpsc::{Receiver, SyncSender};

    /// Instance id of the database whose commits may park, or `0` for none.
    ///
    /// Scoped to one database because the hook is a process-global static and
    /// the test binary runs tests in parallel: without it, an unrelated test's
    /// range commit would trip the arm.
    static ARMED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    static CHANNELS: parking_lot::Mutex<Option<(SyncSender<()>, Receiver<()>)>> =
        parking_lot::Mutex::new(None);

    /// Arm the park for the next range commit on the database `instance`.
    ///
    /// Returns `(entered, release)`: `entered.recv()` blocks until a commit is
    /// parked inside `commit_mu`, and `release.send(())` lets it out.
    #[doc(hidden)]
    pub fn arm(instance: u64) -> (Receiver<()>, SyncSender<()>) {
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        *CHANNELS.lock() = Some((entered_tx, release_rx));
        ARMED.store(instance, Ordering::SeqCst);
        (entered_rx, release_tx)
    }

    /// Disarm, whether or not the park fired.
    #[doc(hidden)]
    pub fn disarm() {
        ARMED.store(0, Ordering::SeqCst);
        *CHANNELS.lock() = None;
    }

    /// Park if armed for `instance`. Called with `commit_mu` held.
    pub(crate) fn park_if_armed(instance: u64) {
        if ARMED.load(Ordering::SeqCst) != instance
            || ARMED
                .compare_exchange(instance, 0, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
        {
            return;
        }
        let taken = CHANNELS.lock().take();
        if let Some((entered, release)) = taken {
            let _ = entered.send(());
            let _ = release.recv();
        }
    }
}

/// Test-only rendezvous on the WAL-generation sweep: parks a sweep that has
/// handed out a generation, before it unlinks it — the window in which a
/// concurrent sweep must not hand out what waits on that generation
/// (`tests/wal_sweep_race.rs`). Keyed by the generation's path, which
/// is unique per test directory. Debug builds only, armed explicitly, fires
/// once per arm.
#[cfg(debug_assertions)]
pub mod sweep_pause {
    use std::sync::mpsc::{Receiver, SyncSender};

    type Armed = (String, SyncSender<()>, Receiver<()>);

    static ARMED: parking_lot::Mutex<Vec<Armed>> = parking_lot::Mutex::new(Vec::new());

    /// Arm a pause on the sweep that hands out the generation at `path`.
    /// Returns `(entered, release)`: `entered.recv()` blocks until that sweep
    /// is parked, `release.send(())` lets it unlink.
    #[doc(hidden)]
    pub fn arm(path: &str) -> (Receiver<()>, SyncSender<()>) {
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        ARMED.lock().push((path.to_string(), entered_tx, release_rx));
        (entered_rx, release_tx)
    }

    pub(crate) fn pause_if_armed(batch: &[(u64, String)]) {
        let hit = {
            let mut armed = ARMED.lock();
            let at = armed
                .iter()
                .position(|(p, _, _)| batch.iter().any(|(_, b)| b == p));
            at.map(|i| armed.remove(i))
        };
        if let Some((_, entered, release)) = hit {
            let _ = entered.send(());
            let _ = release.recv();
        }
    }
}

/// Test-only record of what the WAL-generation sweep did to a directory, in
/// order: each generation it unlinked and each directory fsync that made the
/// unlinks before it durable. A power cut keeps any subset of the unlinks
/// since the last fsync, so this order is what decides which crash images
/// exist (`tests/wal_sweep_race.rs`). Keyed by directory; debug builds only,
/// recorded only for an armed directory.
#[cfg(debug_assertions)]
pub mod sweep_trace {
    use std::collections::HashMap;

    /// One durable-order event of a sweep.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Event {
        /// A generation's files were unlinked.
        Unlink(u64),
        /// The directory was fsynced.
        SyncDir,
    }

    static LOG: parking_lot::Mutex<Option<HashMap<String, Vec<Event>>>> =
        parking_lot::Mutex::new(None);

    /// Start recording the sweeps of the database directory `dir`.
    #[doc(hidden)]
    pub fn arm(dir: &str) {
        LOG.lock()
            .get_or_insert_with(HashMap::new)
            .insert(dir.to_string(), Vec::new());
    }

    /// What was recorded for `dir` since [`arm`], and stop recording it.
    #[doc(hidden)]
    pub fn take(dir: &str) -> Vec<Event> {
        LOG.lock()
            .as_mut()
            .and_then(|m| m.remove(dir))
            .unwrap_or_default()
    }

    pub(crate) fn record(dir: &std::path::Path, event: Event) {
        if let Some(m) = LOG.lock().as_mut() {
            if let Some(log) = m.get_mut(dir.to_string_lossy().as_ref()) {
                log.push(event);
            }
        }
    }
}

/// Test-only rendezvous in `DB::commit_prepared`: parks the commit of prepared
/// id `id` once its decision is durable and before the pair's tombstone is
/// recorded — the window in which nothing yet orders the decision's
/// generation after the prepare's (`tests/wal_sweep_race.rs`). Debug builds
/// only, armed explicitly, fires once per arm.
#[cfg(debug_assertions)]
pub mod decision_pause {
    use std::sync::mpsc::{Receiver, SyncSender};

    type Armed = ([u8; 16], SyncSender<()>, Receiver<()>);

    static ARMED: parking_lot::Mutex<Vec<Armed>> = parking_lot::Mutex::new(Vec::new());

    /// Arm a pause on the commit of `id`. Returns `(entered, release)`.
    #[doc(hidden)]
    pub fn arm(id: [u8; 16]) -> (Receiver<()>, SyncSender<()>) {
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        ARMED.lock().push((id, entered_tx, release_rx));
        (entered_rx, release_tx)
    }

    pub(crate) fn pause_if_armed(id: &[u8; 16]) {
        let hit = {
            let mut armed = ARMED.lock();
            let at = armed.iter().position(|(i, _, _)| i == id);
            at.map(|i| armed.remove(i))
        };
        if let Some((_, entered, release)) = hit {
            let _ = entered.send(());
            let _ = release.recv();
        }
    }
}

/// Test-only unlink failure for the WAL-generation sweep: the next attempt to
/// remove the generation at `path` fails with the armed error and leaves its
/// files in place, as an `EIO` or `EPERM` would (`tests/wal_sweep_race.rs`).
/// Keyed by path; debug builds only, fires once per arm.
#[cfg(debug_assertions)]
pub mod sweep_unlink_fault {
    static ARMED: parking_lot::Mutex<Vec<(String, std::io::ErrorKind)>> =
        parking_lot::Mutex::new(Vec::new());

    /// Make the next sweep's unlink of the generation at `path` fail.
    #[doc(hidden)]
    pub fn arm(path: &str, kind: std::io::ErrorKind) {
        ARMED.lock().push((path.to_string(), kind));
    }

    pub(crate) fn take(path: &str) -> Option<std::io::Error> {
        let mut armed = ARMED.lock();
        let at = armed.iter().position(|(p, _)| p == path)?;
        let (_, kind) = armed.remove(at);
        Some(std::io::Error::new(kind, "injected unlink failure"))
    }
}

/// Test-only rendezvous on a column family's background paths, used to hold a
/// rotation or a flush **in flight** across `drop_column_family` /
/// `clear_column_family` (`tests/drop_rotation.rs`).
///
/// Keyed by the family's `Arc` address rather than its name: the test binary
/// runs tests in parallel, and every one of them may call its family the same
/// thing. Debug builds only, armed explicitly, fires once per arm.
#[cfg(debug_assertions)]
pub mod cf_park {
    use std::sync::mpsc::{Receiver, SyncSender};
    use std::sync::Arc;

    use crate::column_family::ColumnFamily;

    /// Where a background path parks.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Point {
        /// A per-CF rotation that has claimed `preparing` and released the
        /// rotation lock, before it opens the next WAL segment.
        RotationBeforeWalOpen,
        /// A flush that has picked its family (per-CF job, or one slice of a
        /// unified flush), before it writes the table.
        FlushBeforeWrite,
        /// A compaction job whose outputs are written, before its catalog edit.
        CompactionBeforeInstall,
        /// A checkpoint's cut that has just sealed this family and still holds
        /// `commit_mu`, before it seals the next one
        /// (`DbInner::cut_for_snapshot`).
        CutAfterSeal,
        /// A checkpoint, backup or object-store checkpoint whose plan is
        /// complete — the cut is taken and its flushes are in — before it
        /// copies the first file. Reached once per family of the plan.
        SnapshotBeforeCopy,
        /// A per-family commit holding its writer slot, before its WAL append
        /// (`ColumnFamily::apply_commit_with_ranges`).
        CommitInWalAppend,
    }

    type Armed = (usize, Point, SyncSender<()>, Receiver<()>);

    static ARMED: parking_lot::Mutex<Vec<Armed>> = parking_lot::Mutex::new(Vec::new());
    static RETIRE_WAITING: parking_lot::Mutex<Vec<usize>> = parking_lot::Mutex::new(Vec::new());

    fn key(cf: &Arc<ColumnFamily>) -> usize {
        Arc::as_ptr(cf) as usize
    }

    /// Arm `point` for `cf`. Returns `(entered, release)`: `entered.recv()`
    /// blocks until the path is parked, `release.send(())` lets it go on.
    #[doc(hidden)]
    pub fn arm(cf: &Arc<ColumnFamily>, point: Point) -> (Receiver<()>, SyncSender<()>) {
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        ARMED.lock().push((key(cf), point, entered_tx, release_rx));
        (entered_rx, release_tx)
    }

    /// Disarm every point of `cf`, whether or not it fired, and forget that its
    /// retirement waited.
    #[doc(hidden)]
    pub fn disarm(cf: &Arc<ColumnFamily>) {
        let k = key(cf);
        ARMED.lock().retain(|a| a.0 != k);
        RETIRE_WAITING.lock().retain(|&w| w != k);
    }

    /// Whether a drop/clear of `cf` has blocked waiting for its in-flight
    /// rotation or flush. Lets a test tell "the drop is waiting for the parked
    /// path" from "the drop ran straight past it" without a sleep.
    #[doc(hidden)]
    pub fn retire_waiting(cf: &Arc<ColumnFamily>) -> bool {
        RETIRE_WAITING.lock().contains(&key(cf))
    }

    pub(crate) fn note_retire_waiting(cf: &ColumnFamily) {
        let k = cf as *const ColumnFamily as usize;
        let mut w = RETIRE_WAITING.lock();
        if !w.contains(&k) {
            w.push(k);
        }
    }

    /// Park if `point` is armed for `cf`.
    pub(crate) fn park_if_armed(cf: &ColumnFamily, point: Point) {
        let k = cf as *const ColumnFamily as usize;
        let taken = {
            let mut armed = ARMED.lock();
            armed
                .iter()
                .position(|a| a.0 == k && a.1 == point)
                .map(|i| armed.swap_remove(i))
        };
        if let Some((_, _, entered, release)) = taken {
            let _ = entered.send(());
            let _ = release.recv();
        }
    }
}

/// DB-wide budget for parallel compaction **span workers** (0.8).
///
/// Sized independently of `num_compaction_threads`, and a coordinator consumes
/// nothing: it is an `onda-compact-{n}` thread that runs span 0 itself, and
/// `num_compaction_threads` already accounts for it. The naive alternative —
/// one pool of `num_compaction_threads` permits with the coordinator taking one
/// — silently no-ops at the defaults, because two concurrent jobs would consume
/// both permits as coordinators and no span worker could ever run.
///
/// Acquisition never blocks. A job takes what is free and degrades to fewer
/// spans (ultimately to one, which is exactly today's behavior), so no
/// background thread ever waits here while holding its range lock.
#[derive(Debug)]
pub(crate) struct SpanPermits {
    available: Mutex<usize>,
}

/// Permits held for the life of one compaction job; released when it joins its
/// workers, on the error path as much as the happy one.
#[derive(Debug)]
pub(crate) struct SpanPermitGuard<'a> {
    pool: &'a SpanPermits,
    held: usize,
}

impl SpanPermits {
    pub(crate) fn new(permits: usize) -> SpanPermits {
        SpanPermits {
            available: Mutex::new(permits),
        }
    }

    /// Take up to `want` permits, without waiting for any.
    pub(crate) fn take(&self, want: usize) -> SpanPermitGuard<'_> {
        let mut available = self.available.lock();
        let held = want.min(*available);
        *available -= held;
        SpanPermitGuard { pool: self, held }
    }

    /// Permits free right now — test observability only.
    #[cfg(test)]
    pub(crate) fn available(&self) -> usize {
        *self.available.lock()
    }
}

impl SpanPermitGuard<'_> {
    pub(crate) fn granted(&self) -> usize {
        self.held
    }

    /// Give back everything past `keep`: the boundary planner may find fewer
    /// useful cuts than the permits allow, and holding the surplus for the
    /// length of the merge would starve a concurrent job for nothing.
    pub(crate) fn reduce_to(&mut self, keep: usize) {
        if keep >= self.held {
            return;
        }
        let released = self.held - keep;
        self.held = keep;
        *self.pool.available.lock() += released;
    }
}

impl Drop for SpanPermitGuard<'_> {
    fn drop(&mut self) {
        if self.held > 0 {
            *self.pool.available.lock() += self.held;
        }
    }
}

/// RAII guard that pauses obsolete-SSTable deletion while held (see
/// [`DbInner::pause_deletions`]); deferred files are unlinked when the last guard
/// drops.
pub(crate) struct DeletionPause<'a> {
    inner: &'a DbInner,
}

impl Drop for DeletionPause<'_> {
    fn drop(&mut self) {
        self.inner.resume_deletions();
    }
}

impl std::fmt::Debug for DbInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbInner").field("dir", &self.dir).finish()
    }
}

/// A handle to an open ondaDB database.
#[derive(Debug)]
pub struct DB {
    pub(crate) inner: Arc<DbInner>,
}

thread_local! {
    /// Highest sequence committed BY THIS THREAD, per DB instance.
    ///
    /// `visible_seq` advances gap-free: while an earlier-reserved commit
    /// from another thread is still in flight, a thread's OWN completed
    /// commit sits above the watermark and a read at `visible_seq` misses
    /// it — breaking read-your-own-writes for read-modify-write callers
    /// (found by marekvs's chaos suite: INCR under concurrent load silently
    /// lost ~2-6% of increments). ReadCommitted reads therefore use
    /// `max(visible_seq, own floor)`. Keyed by a stable process-local database
    /// identity so allocator address reuse cannot transfer a closed DB's floor
    /// to a later instance. Entries die with the thread.
    static THREAD_COMMIT_FLOOR: std::cell::RefCell<std::collections::HashMap<u64, u64>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

#[cfg(test)]
thread_local! {
    /// One-shot pause point on a reader's snapshot-pinning path, per thread.
    /// Lets a test park a reader right after it has decided its read sequence
    /// and run a flush + compaction before it builds anything, which is how
    /// the pin-registration races are reproduced deterministically.
    static SNAPSHOT_PIN_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Arm the calling thread's one-shot [`snapshot_pin_hook`].
#[cfg(test)]
pub(crate) fn set_snapshot_pin_hook(hook: impl FnOnce() + 'static) {
    SNAPSHOT_PIN_HOOK.with(|h| *h.borrow_mut() = Some(Box::new(hook)));
}

/// Test-only pause point; compiles to nothing outside `cfg(test)`.
#[inline(always)]
pub(crate) fn snapshot_pin_hook() {
    #[cfg(test)]
    {
        let hook = SNAPSHOT_PIN_HOOK.with(|h| h.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }
}

/// Guard returned by [`DbInner::pin_read_floor`]; releases its pin on drop.
pub(crate) struct ReadFloorPin<'a> {
    db: &'a DbInner,
    seq: u64,
}

impl Drop for ReadFloorPin<'_> {
    fn drop(&mut self) {
        self.db.release_snapshot(self.seq);
    }
}

impl DbInner {
    pub(crate) fn reserve_seq(&self, n: u64) -> u64 {
        self.next_seq.fetch_add(n, Ordering::SeqCst)
    }

    fn db_key(&self) -> u64 {
        self.instance_id
    }

    /// Record that this thread committed up to `seq` (called post-publish).
    pub(crate) fn note_thread_commit(&self, seq: u64) {
        let k = self.db_key();
        THREAD_COMMIT_FLOOR.with(|f| {
            let mut m = f.borrow_mut();
            let e = m.entry(k).or_insert(0);
            if seq > *e {
                *e = seq;
            }
        });
    }

    /// Read sequence for ReadCommitted point reads: the published watermark,
    /// raised to this thread's own last commit (read-your-own-writes).
    /// Fixed-snapshot transactions keep `visible_seq` — the floor may sit
    /// inside a publication gap, which is fine for read-committed semantics
    /// but not for a repeatable snapshot.
    pub(crate) fn read_floor_seq(&self) -> u64 {
        self.visible_seq().max(self.own_commit_floor())
    }

    /// Highest sequence THIS THREAD has committed on this DB, or 0.
    pub(crate) fn own_commit_floor(&self) -> u64 {
        THREAD_COMMIT_FLOOR
            .with(|f| f.borrow().get(&self.db_key()).copied())
            .unwrap_or(0)
    }

    /// Wait (bounded) until the published watermark reaches this thread's own
    /// commit floor.
    ///
    /// A fixed snapshot pinned BELOW the caller's own last commit is a trap:
    /// its write-write conflict check then refuses against the caller's OWN
    /// earlier, strictly-serial write (found live: a raft store's serial
    /// group commits — same thread, same hot HardState key — poisoned
    /// fail-stop whenever a slow commit on another thread straddled two of
    /// them and held the gap-free cursor down; spada S-158). Publication is
    /// guaranteed even for failed applies, so the gap closes as soon as the
    /// in-flight commit publishes — the wait is transient by construction.
    ///
    /// Transient is not the same as short. The commit holding the cursor down
    /// may be stalled on a flush (`ColumnFamily::apply_commit_with_ranges`
    /// waits for the sealed-memtable queue with its range already reserved),
    /// so the wait lasts as long as that stall does. Giving up early is not
    /// harmless: the snapshot is then pinned below the caller's own commit,
    /// which is the false conflict above, or a scan that misses rows the
    /// caller just ingested. The bound ([`OWN_FLOOR_WAIT`]) therefore only
    /// guards a range that will never be published (a thread that died
    /// between reserve and publish) and a database that is closing; on
    /// expiry the caller proceeds with the plain watermark, and says so.
    pub(crate) fn wait_visible_at_own_floor(&self) {
        self.wait_visible_at(self.own_commit_floor());
    }

    /// Wait until `seq` is published, for at most [`OWN_FLOOR_WAIT`]. The
    /// caller is about to pin a fixed snapshot that must not sit below
    /// `seq`: its own last commit (`wait_visible_at_own_floor`), or the
    /// commit of the transaction whose lock it was just granted
    /// (`Txn::refresh_snapshot`).
    pub(crate) fn wait_visible_at(&self, floor: u64) {
        if self.visible_seq() >= floor {
            return;
        }
        let start = std::time::Instant::now();
        while self.visible_seq() < floor {
            if self.closing.load(Ordering::Relaxed) {
                return;
            }
            let waited = start.elapsed();
            if waited >= OWN_FLOOR_WAIT {
                crate::util::log_warn(&format!(
                    "a fixed snapshot waited {waited:?} for sequence {floor} to be published \
                     (visible: {}); it is pinned below a commit it was meant to see",
                    self.visible_seq()
                ));
                return;
            }
            // The usual gap is one WAL append wide, so spin through it; a
            // gap that outlives that is a stalled writer, and burning a core
            // on it for the length of a flush helps nobody.
            if waited < Duration::from_millis(2) {
                std::thread::yield_now();
            } else {
                std::thread::sleep(Duration::from_micros(200));
            }
        }
    }

    /// Mark `[start, end)` committed; advance the visible sequence gap-free.
    pub(crate) fn publish_range(&self, start: u64, end: u64) {
        let mut p = self.publish.lock();
        p.completed.insert(start, end);
        loop {
            let cursor = p.cursor;
            match p.completed.remove(&cursor) {
                Some(e) => p.cursor = e,
                None => break,
            }
        }
        let visible = p.cursor.saturating_sub(1);
        self.visible.store(visible, Ordering::SeqCst);
    }

    /// Highest fully-published (visible) sequence.
    pub(crate) fn visible_seq(&self) -> u64 {
        self.visible.load(Ordering::SeqCst)
    }

    /// Pin the current published watermark and return it, **atomically**:
    /// the watermark is read under the same `snapshots` lock that
    /// [`oldest_snapshot`](Self::oldest_snapshot) holds while it reads, so a
    /// compaction choosing its GC floor either sees this pin or read a
    /// watermark no newer than it — never a newer "oldest snapshot" that could
    /// collect a version this pin is entitled to. (Reading `visible_seq()` and
    /// registering it in a second step leaves exactly that window open, which
    /// is why no two-step `acquire_snapshot(seq)` exists any more.)
    pub(crate) fn acquire_visible_snapshot(&self) -> u64 {
        let mut s = self.snapshots.lock();
        let seq = self.visible_seq();
        *s.entry(seq).or_insert(0) += 1;
        seq
    }

    /// The pin a fixed-snapshot reader (a `RepeatableRead`, `Snapshot` or
    /// `Serializable` transaction, or a [`SnapshotHandle`](crate::SnapshotHandle))
    /// takes: wait for publication to reach this thread's own last commit (see
    /// [`wait_visible_at_own_floor`](Self::wait_visible_at_own_floor)), then
    /// pin the watermark atomically. Released with
    /// [`release_snapshot`](Self::release_snapshot).
    pub(crate) fn acquire_fixed_snapshot(&self) -> u64 {
        self.wait_visible_at_own_floor();
        self.acquire_visible_snapshot()
    }

    /// The read-committed floor ([`read_floor_seq`](Self::read_floor_seq)),
    /// with a transient pin that keeps compaction from collecting any version
    /// it can see while the guard lives.
    ///
    /// For readers that build something which then owns its sources (an
    /// iterator pins its tables and memtables at construction) but that do not
    /// hold a snapshot afterwards. The pin sits at the watermark, which may be
    /// below the returned floor when this thread's own commit is ahead of it;
    /// that is enough, because compaction keeps every version above its GC
    /// floor plus the newest one at or below it, so whatever the floor sees
    /// survives a GC floor at or below the pin.
    pub(crate) fn pin_read_floor(&self) -> (u64, ReadFloorPin<'_>) {
        let pinned = self.acquire_visible_snapshot();
        let floor = pinned.max(self.own_commit_floor());
        (floor, ReadFloorPin { db: self, seq: pinned })
    }

    pub(crate) fn release_snapshot(&self, seq: u64) {
        let mut s = self.snapshots.lock();
        if let Some(c) = s.get_mut(&seq) {
            *c -= 1;
            if *c == 0 {
                s.remove(&seq);
            }
        }
    }

    /// The oldest live snapshot sequence, or the visible sequence if none.
    pub(crate) fn oldest_snapshot(&self) -> u64 {
        self.snapshots
            .lock()
            .keys()
            .next()
            .copied()
            .unwrap_or_else(|| self.visible_seq())
    }

    /// Pin a snapshot at exactly `seq`, a sequence the caller chose (managed
    /// mode's historical readers), unless `floor()` is above it: `Err` with
    /// that floor, and nothing registered.
    ///
    /// Unlike [`acquire_visible_snapshot`](Self::acquire_visible_snapshot)
    /// this cannot read the watermark and register in one step, because
    /// `seq` is not the watermark. What it reads under the registry lock
    /// instead is the discard floor readers are held to, which
    /// `set_discard_seq` raises under this same lock and only when no pin
    /// is below ([`unless_pinned_below`](Self::unless_pinned_below)). So of
    /// a reader and a floor that cross, exactly one is refused, and
    /// compaction's floor — `min(discard floor, oldest pin)`
    /// ([`retention_floor`](Self::retention_floor)) — never has a pin
    /// below its discard half.
    pub(crate) fn acquire_snapshot_at(
        &self,
        seq: u64,
        floor: impl FnOnce() -> u64,
    ) -> std::result::Result<(), u64> {
        let mut s = self.snapshots.lock();
        let floor = floor();
        if seq < floor {
            return Err(floor);
        }
        *s.entry(seq).or_insert(0) += 1;
        Ok(())
    }

    /// Run `raise` unless a pin below `seq` is registered, in one critical
    /// section of the registry; `Err` with the lowest such pin otherwise.
    pub(crate) fn unless_pinned_below(
        &self,
        seq: u64,
        raise: impl FnOnce(),
    ) -> std::result::Result<(), u64> {
        let s = self.snapshots.lock();
        match s.keys().next().copied().filter(|&pin| pin < seq) {
            Some(pin) => Err(pin),
            None => {
                raise();
                Ok(())
            }
        }
    }

    /// The id the next allocated file will get, without allocating it: every
    /// table written after this call has an id at or above it.
    pub(crate) fn file_id_watermark(&self) -> u64 {
        self.next_file_id.load(Ordering::SeqCst)
    }

    pub(crate) fn next_file_id(&self) -> u64 {
        self.next_file_id.fetch_add(1, Ordering::SeqCst)
    }

    // ---- pessimistic transaction locking (3.3) ------------------------------

    /// Mint the next transaction id. Lower is older; ids start at 1 because 0
    /// names "no owner" in the lock table.
    pub(crate) fn next_txn_id(&self) -> u64 {
        self.txn_ids.fetch_add(1, Ordering::SeqCst)
    }

    /// Release every point lock `txn_id` holds, stamping the outgoing entries
    /// with `committed_at` (`None` for a transaction that published nothing).
    ///
    /// The published watermark is read here rather than inside the table so
    /// `txn_lock` stays free of any dependency on the database.
    pub(crate) fn release_txn_locks(&self, txn_id: u64, committed_at: Option<u64>) {
        self.txn_locks
            .release_all(txn_id, committed_at, self.visible_seq());
    }

    // ---- durable prepared transactions (3.2) -------------------------------

    /// Whether any prepared transaction reserves anything.
    ///
    /// The reservation check every commit performs (phase rule 5) begins here,
    /// and in the steady state — no prepared transaction anywhere — ends here
    /// too: one relaxed load rather than a mutex acquisition on a path that
    /// previously took no lock at all. Written only under `commit_mu`, which
    /// every caller holds, so a commit cannot read a stale zero.
    pub(crate) fn has_reservations(&self) -> bool {
        self.prepared_live.load(Ordering::Relaxed) != 0
    }

    /// Republish the registry's live count. Called under `commit_mu`.
    pub(crate) fn note_prepared_count(&self, reg: &crate::prepared::PreparedRegistry) {
        self.prepared_live.store(reg.len(), Ordering::Relaxed);
    }

    /// The replay floor a unified flush of `imm` raises the catalog to, or
    /// `None` when it would not rise (or the database has no floor). Called
    /// under `manifest_mu`, which every floor write holds, so the comparison
    /// with the durable value cannot race another flush.
    pub(crate) fn next_wal_floor(&self, imm: &Arc<crate::unified::UnifiedImm>) -> Option<u64> {
        if self.caps() & crate::format::CAP_WAL_FLOOR == 0 {
            return None;
        }
        let floor = self.unified.as_ref()?.lowest_unflushed_gen(imm);
        (floor > self.wal_floor.load(Ordering::SeqCst)).then_some(floor)
    }

    /// Hand a flush's WAL paths to the pin registry instead of unlinking them
    /// directly, then run the sweep (3.2).
    ///
    /// **Per path, not per immutable.** `imm.wal_paths` is a `Vec`, and the
    /// first immutable after an open carries *every* replayed generation plus
    /// the new one, so one immutable routinely bundles a pinned generation with
    /// unpinned ones. A path whose name does not parse as a unified generation
    /// is unlinked as before — nothing else can pin it.
    pub(crate) fn retire_wal_paths(&self, paths: &[String]) {
        let mut direct = Vec::new();
        {
            let mut g = self.wal_gens.lock();
            for path in paths {
                match crate::prepared::WalGenState::gen_of_path(path) {
                    Some(gen) => g.mark_flushed(gen, path.clone()),
                    None => direct.push(path.clone()),
                }
            }
        }
        for path in direct {
            crate::wal::remove_wal_files(path);
        }
        self.sweep_wal_gens();
    }

    /// Unlink every WAL generation whose pins have cleared, in the order the
    /// sweep returns — the prepare's generation strictly before its decision's.
    ///
    /// Runs after every flush, resolve and abort, so a generation withheld by a
    /// flush is unlinked as soon as its pin clears rather than waiting for the
    /// next flush to come round.
    pub(crate) fn sweep_wal_gens(&self) {
        // Rounds: a generation counts as gone only once its unlink is durable
        // and confirmed (`WalGenState::confirm_unlinked`), so a decision's
        // generation, which waits for its prepare's, comes out of a later
        // round — of this sweep or of another thread's. Handing both out at
        // once, marked gone before either was unlinked, let a concurrent
        // sweep (a flush worker beside `commit_prepared`) unlink the
        // decision's first; a crash between the two then left a prepare with
        // no decision, which replay brings back undecided.
        loop {
            let batch = self.wal_gens.lock().sweep();
            if batch.is_empty() {
                return;
            }
            #[cfg(debug_assertions)]
            crate::db::sweep_pause::pause_if_armed(&batch);
            // Unlink outside the lock: a flush worker must never wait on a
            // `Drop` path's filesystem calls.
            //
            // A generation whose unlink failed is still on disk, so none of
            // the round is confirmed: confirming it would let its decision's
            // generation go next, and the prepare frame would outlive its
            // decision. The round's generations stay in flight, and what waits
            // on them stays on disk until the next open sweeps again.
            let mut failed = None;
            for (_gen, path) in &batch {
                #[cfg(debug_assertions)]
                let removed = match crate::db::sweep_unlink_fault::take(path) {
                    Some(e) => Err(e),
                    None => crate::wal::try_remove_wal_files(path),
                };
                #[cfg(not(debug_assertions))]
                let removed = crate::wal::try_remove_wal_files(path);
                match removed {
                    Ok(()) => {
                        #[cfg(debug_assertions)]
                        if let Some(dir) = std::path::Path::new(path).parent() {
                            crate::db::sweep_trace::record(
                                dir,
                                crate::db::sweep_trace::Event::Unlink(*_gen),
                            );
                        }
                    }
                    Err(e) => {
                        failed.get_or_insert((path.clone(), e));
                    }
                }
            }
            if let Some((path, e)) = failed {
                crate::util::log_warn(&format!(
                    "wal: unlinking retired generation {path} failed: {e}; \
                     its round stays unconfirmed until the next open"
                ));
                return;
            }
            // Durable before it is confirmed: what the confirmation frees
            // may be unlinked next, and must not reach the disk first.
            if let Some(dir) = batch
                .first()
                .and_then(|(_, p)| std::path::Path::new(p).parent())
            {
                let synced = crate::util::sync_dir(dir);
                #[cfg(debug_assertions)]
                if synced.is_ok() {
                    crate::db::sweep_trace::record(dir, crate::db::sweep_trace::Event::SyncDir);
                }
                if let Err(e) = synced {
                    // Not confirmed: the generations stay in flight, and what
                    // waits on them stays on disk — safe, and retried by
                    // nothing until the next open.
                    crate::util::log_warn(&format!(
                        "wal: syncing {} after unlinking retired generations failed: {e}",
                        dir.display()
                    ));
                    return;
                }
            }
            let gens: Vec<u64> = batch.iter().map(|(g, _)| *g).collect();
            // `prepared` before `wal_gens`, both held from the confirmation
            // to the last `forget`: an id the confirmation frees can be
            // resolved again in between — the old binary's reused id is
            // registered while an older decision naming it retires — and
            // `commit_prepared` marks it retiring under `prepared` and
            // records its new tombstone before releasing it. Under both
            // locks the id is either still registered (skipped here) or
            // named by that tombstone (not freed by the confirmation); never
            // released between the two, which let a retry answer `NotFound`
            // and a new prepare reuse the id with the old frames on disk.
            let mut reg = self.prepared.lock();
            let retired = self.wal_gens.lock().confirm_unlinked(&gens);
            for id in retired {
                if reg.get(&id).is_none() {
                    reg.forget(&id);
                }
            }
            drop(reg);
        }
    }

    /// Pass 2 of prepared-state recovery: match every collected decision to its
    /// prepare and resolve the pair (3.2).
    ///
    /// Order-free, because pass 1's input is: the unified WAL is four-striped
    /// and a prepare and its decision routinely land in different stripe files
    /// with no recoverable relative order.
    ///
    /// `cmp_of` gives a family's comparator by its durable id. Pass 2 runs
    /// before the column families are loaded, so the caller resolves it from
    /// the catalog; it is asked only for a family in which an undecided
    /// prepare holds a range delete, whose span is ordered by it.
    pub(crate) fn resolve_recovered_prepares(
        &self,
        mut recovered: crate::prepared::RecoveredPrepares,
        cmp_of: &dyn Fn(u64) -> ComparatorRef,
    ) -> Result<()> {
        // A decision naming an id no prepare frame carries is a no-op: the pair
        // was already retired, which by the retirement ordering means its
        // records are durable in L0. The watermark is still observed — it is a
        // no-op below the recovered one, and the alternative is to trust that
        // the manifest's `global_seq` covered a sequence block no surviving
        // record mentions.
        for d in &recovered.decisions {
            if let Some((commit_seq, count)) = d.commit {
                if let Some(last) = crate::wal::decision_block_end(commit_seq, count)? {
                    self.observe_seq(last);
                }
            }
        }
        let now = crate::util::now_nanos();
        // Every decision no surviving prepare pairs with is a no-op above, and
        // keeps its id spent until its own generation is unlinked
        // (`WalGenState::record_orphan`): one whose prepare's generation
        // retired first; one older than the prepare its id now names (written
        // before an earlier binary let the id be prepared again — never this
        // prepare's, `decision_for`); and the earlier decisions of a resolved
        // pair, which a retry after a crash leaves in older generations. An
        // id no prepare holds is retiring with its newest decision's outcome
        // (`PreparedRegistry::mark_retiring`); one a prepare holds is
        // registered or retired by the pairing below.
        let prepared_ids: std::collections::HashSet<[u8; 16]> =
            recovered.prepares.iter().map(|p| p.id).collect();
        let unpaired = recovered.unpaired_decisions();
        if !unpaired.is_empty() {
            let mut reg = self.prepared.lock();
            let mut gens = self.wal_gens.lock();
            for d in &unpaired {
                gens.record_orphan(d.id, d.gen);
                if !prepared_ids.contains(&d.id) {
                    // Sorted by generation within an id: the last one marked
                    // is the newest, whose outcome a retry is answered with.
                    reg.mark_retiring(d.id, d.commit.is_some());
                }
            }
        }
        // The prepares move out; `recovered` keeps its decisions, which is what
        // `decision_for` reads.
        let prepares = std::mem::take(&mut recovered.prepares);
        for p in prepares {
            let decision = recovered.decision_for(&p.id, p.gen);
            match decision.map(|d| (d.commit, d.gen)) {
                Some((Some((commit_seq, count)), decision_gen)) => {
                    // The decision and its prepare agree on the size of the
                    // block, or nothing is installed. `count` moves the
                    // watermark and the record count is how many sequences
                    // the install takes: fewer counted than installed and the
                    // next commits are handed sequences already in the
                    // memtable; more, and the block is not this prepare's.
                    // No writer produces either (the count IS the record
                    // count), so it is refused whole — also below the floor,
                    // where nothing would be installed: the pair is damaged
                    // whichever side of the floor it lies on.
                    if count != p.records.len() as u64 {
                        return Err(OndaError::Corruption(format!(
                            "wal: commit decision of prepared transaction {:02x?} names {count} \
                             records, its prepare holds {}",
                            p.id,
                            p.records.len()
                        )));
                    }
                    // Watermark BEFORE data: a decision whose records fail to
                    // apply must still have reserved its sequences, or the next
                    // ordinary commit reuses them (invariant 5).
                    if let Some(last) = crate::wal::decision_block_end(commit_seq, count)? {
                        self.observe_seq(last);
                    }
                    // Below the replay floor the decision's generation was
                    // flushed, and its records went into that generation's
                    // memtable with it (`UnifiedStore::decide_in`), so
                    // they are in a table — or were, before compaction changed
                    // them. Installing them again is the resurrection the floor
                    // exists to prevent.
                    if decision_gen >= self.wal_floor.load(Ordering::SeqCst) {
                        self.apply_recovered_prepare(&p, commit_seq)?;
                    }
                    // `record_pair`, not `resolved`: this prepare was never
                    // registered and never pinned, so releasing a pin here
                    // would take one another transaction holds on the same
                    // generation — and that generation would then be unlinked
                    // with a live prepare still in it. The id is spent until
                    // both are (`mark_retiring`), as after a live resolve.
                    // Both under `prepared`, as `commit_prepared` does.
                    let mut reg = self.prepared.lock();
                    reg.mark_retiring(p.id, true);
                    self.wal_gens.lock().record_pair(p.id, p.gen, decision_gen);
                    drop(reg);
                }
                Some((None, decision_gen)) => {
                    // Aborted before the crash: nothing to register and no gap
                    // to close, since no sequence was ever reserved.
                    let mut reg = self.prepared.lock();
                    reg.mark_retiring(p.id, false);
                    self.wal_gens.lock().record_pair(p.id, p.gen, decision_gen);
                    drop(reg);
                }
                None => {
                    // Without a floor every generation replayed whole. One older
                    // than the newest was flushed while this prepare kept it,
                    // and compaction may since have changed what shadowed its
                    // versions — the failure the floor closes from the next
                    // flush on.
                    if self.caps() & crate::format::CAP_WAL_FLOOR == 0 {
                        let newest = self.unified.as_ref().map(|u| u.wal_handle().1);
                        if newest.is_some_and(|n| p.gen + 1 < n) {
                            crate::util::log_warn(&format!(
                                "prepared transaction recovered from WAL generation {} in a \
                                 database without a replay floor (CAP_WAL_FLOOR): that \
                                 generation was replayed whole, and versions a flush already \
                                 wrote may have reappeared if compaction changed them since",
                                p.gen
                            ));
                        }
                    }
                    // Registered — keys and the spans of its range deletes —
                    // before the open returns, so the first write after it
                    // meets the reservation exactly as it would have.
                    let entry = recovered_entry(&p, now)?;
                    let mut reg = self.prepared.lock();
                    reg.register_recovered(entry, cmp_of);
                    if reg.over_capacity() {
                        // The cap governs new prepares, never recovery. Say so
                        // rather than refusing to open: `list_prepared` is how
                        // the operator finds and resolves this.
                        crate::util::log_warn(&format!(
                            "recovered prepared transactions hold {} bytes, over \
                             max_prepared_bytes ({}); new prepares will be refused \
                             until these are resolved — see DB::list_prepared",
                            reg.bytes(),
                            self.opts.max_prepared_bytes
                        ));
                    }
                    self.note_prepared_count(&reg);
                    drop(reg);
                    self.wal_gens.lock().pin(p.gen);
                }
            }
        }
        Ok(())
    }

    /// Apply a recovered prepare's writeset — record `i` of its frame at
    /// `commit_seq + i` — through the same memtable-only path
    /// `commit_prepared` uses.
    fn apply_recovered_prepare(
        &self,
        p: &crate::prepared::RecoveredPrepare,
        commit_seq: u64,
    ) -> Result<()> {
        let Some(unified) = &self.unified else {
            return Ok(());
        };
        // Recovered keys are still cf-id prefixed, exactly as the frame carried
        // them; `apply_memtable_only` re-prefixes, so strip once here. A range
        // delete's end bound carries the same prefix and is stripped with it.
        // The ordinal is the record's index in the FRAME, and every record is
        // installed or the open fails (`recovered_record`): the decision
        // counted its block over all of them.
        let items = p
            .records
            .iter()
            .enumerate()
            .map(|(ordinal, r)| {
                let (cf_id, key, value) = recovered_record(r)?;
                Ok((
                    cf_id,
                    crate::wal::RecordRef {
                        key,
                        value,
                        seq: ordinal as u64,
                        ttl: r.ttl,
                        kind: r.kind,
                    },
                ))
            })
            .collect::<Result<Vec<(u64, crate::wal::RecordRef<'_>)>>>()?;
        if items.is_empty() {
            return Ok(());
        }
        // Record `i` lands at `commit_seq + i`; the block is checked once,
        // here, rather than trusted from the decoder at a distance.
        crate::wal::decision_block_end(commit_seq, items.len() as u64)?;
        unified.apply_memtable_only(&items, commit_seq)
    }

    /// Pass 2 for a wavesdb unified log: install every committed prepared
    /// batch into the unified memtable at the sequences its decision fixed,
    /// its families named in the batch and resolved against the catalog.
    /// Aborted and undecided ones are not installed — an undecided prepare
    /// stays invisible, and a read-only open has no writer for it to block.
    #[cfg(feature = "waves08")]
    fn install_waves08_prepares(
        &self,
        prepares: crate::waves08::wal::Prepares,
        manifest: &Manifest,
    ) -> Result<()> {
        let (records, max_seq) = prepares.finish(
            |name| {
                manifest
                    .cfs
                    .iter()
                    .find(|cf| cf.name == name)
                    .map(|cf| cf.effective_unified_id())
            },
            manifest.wal_floor,
        )?;
        self.observe_seq(max_seq);
        if let Some(unified) = &self.unified {
            unified.install_replayed(records);
        }
        Ok(())
    }

    pub(crate) fn observe_seq(&self, seq: u64) {
        if seq == 0 {
            return;
        }
        // Bump next_seq/visible/cursor past a recovered sequence.
        let mut cur = self.next_seq.load(Ordering::SeqCst);
        while seq + 1 > cur {
            match self.next_seq.compare_exchange_weak(
                cur,
                seq + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(c) => cur = c,
            }
        }
        let mut p = self.publish.lock();
        if seq + 1 > p.cursor {
            p.cursor = seq + 1;
            self.visible.store(seq, Ordering::SeqCst);
        }
    }

    /// Rebuild and atomically persist the manifest.
    ///
    /// With `CAP_MANIFEST_EDITS` enabled this is a **snapshot compaction**: the
    /// four-step protocol that writes a new snapshot and restarts the edit log
    /// empty. Without the capability it is the full rewrite every release
    /// before 2.2 performed, byte-for-byte.
    pub(crate) fn persist_manifest(&self) -> Result<()> {
        if self.opts.read_only {
            return Ok(());
        }
        // A managed catalog names the last commit, and may only name a
        // durable one: the WAL is synced here, before `manifest_mu`, and the
        // snapshot records what that sync covered. Best effort — a sync that
        // fails has fail-stopped the database, and the snapshot below then
        // repeats the last value that was true (a close still persists).
        let _ = self.sync_admitted();
        // Serialize the whole rebuild+write so concurrent callers (flush workers,
        // the compaction worker, CF create/drop) can never race on the temp file
        // or publish an inconsistent manifest.
        let _mu = self.manifest_mu.lock();
        let mut edits = self.edit_log.lock();
        self.write_snapshot(&mut edits)
    }

    /// Cut the database at one instant for a checkpoint or a backup: seal
    /// every memtable, and return the catalog as it stands with all of them
    /// sealed and none of their successors published.
    ///
    /// A snapshot copies no WAL, so what it holds is what reached tables. The
    /// cut makes that a **prefix of commit order** across every family:
    ///
    /// 0. Before any lock, every non-empty memtable's rotation is *prepared*:
    ///    its next WAL segment is opened, the half of a rotation that fsyncs
    ///    and the one writers must not wait for. Commits go on meanwhile.
    /// 1. Under `commit_mu` **and** `manifest_mu`, every memtable is sealed —
    ///    each family's own and the unified store's — by completing those
    ///    rotations, which is a memtable swap and the old segment's close.
    ///    Every commit, at every isolation level, applies under `commit_mu`
    ///    (3.2 phase rule 5), so each one is wholly in a sealed memtable or
    ///    wholly after the cut; sealed one family at a time with commits
    ///    running, a later commit to the second family was in the copy and an
    ///    earlier one to the first was not. A memtable that was empty in
    ///    step 0 and has taken a commit since is rotated here in full.
    /// 2. In the same critical section the slots of the sealed memtables not
    ///    yet published are collected. Every catalog publication runs under
    ///    `manifest_mu` and a flush fills its slot there, so the catalog is
    ///    exactly the cut's: each sealed memtable is either already in it or
    ///    in `pending`, never both, and nothing committed, ingested or
    ///    compacted afterwards can enter.
    /// 3. `commit_mu` is released — the flushes are not waited for under it,
    ///    writers pay for the seals and nothing else — and under the same
    ///    `manifest_mu` acquisition the snapshot is persisted and loaded back,
    ///    as a checkpoint always did, now with no transaction able to slip
    ///    between the two (a snapshot compaction between `recover_catalog`'s
    ///    two reads used to be answerable as `Corruption`).
    ///
    /// The caller then waits for `pending` and adds the tables those flushes
    /// published; whatever else the live catalog has gained by then is not in
    /// the copy. It must hold `cf_lifecycle_mu` from before this call until
    /// that wait is over: a family dropped or cleared in between takes its
    /// sealed memtables with it, and one created in between is not in `cfs`.
    /// And [`hold_capabilities`](Self::hold_capabilities) for as long: those
    /// flushes must write under the capability word this catalog declares.
    ///
    /// Lock order: `cf_lifecycle_mu` → `enable_mu` (the caller's) → `commit_mu` →
    /// `manifest_mu` → `ColumnFamily::rot` → `state` (the rotations, in the
    /// order `publish_flush` takes them under `manifest_mu`), all in the
    /// documented direction. Nothing waited for in the critical section needs
    /// a lock it holds: a rotation waits for `active_writers` to drain, and
    /// writers hold a slot only inside their commit, so none is active, or
    /// for another thread's rotation in flight, which takes `rot` and `state`
    /// alone; WAL IO is foreground IO the limiter never charges (the
    /// background-wait rule); `manifest_mu`'s holders (catalog transactions)
    /// take neither `commit_mu` nor `cf_lifecycle_mu`. And nothing holding
    /// `commit_mu` waits for what this holds while it waits for the lock, the
    /// prepared rotations: a commit's own size-triggered rotation returns when
    /// one is in flight, and a writer stalled on a long flush queue or on
    /// compaction debt waits for flushes and compactions, which need neither.
    pub(crate) fn cut_for_snapshot(&self) -> Result<SnapshotCut> {
        // A fail-stopped database has memtables no flush will ever write.
        self.poison.check()?;
        // The caller's `cf_lifecycle_mu` keeps this the set of families until
        // the snapshot is planned.
        let cfs: Vec<Arc<ColumnFamily>> = self.cfs.read().values().cloned().collect();
        // Step 0. The family's own memtable is all of its writes in the
        // per-family layout, and whatever it took before a switch to the
        // unified one.
        // A segment that cannot be opened ends the cut here (and has
        // fail-stopped the database): the rotations prepared so far are
        // dropped, which gives their claims back.
        let prepared = cfs
            .iter()
            .map(|cf| cf.prepare_rotation(true))
            .collect::<Result<Vec<_>>>()?;
        let prepared_unified = match &self.unified {
            Some(unified) => unified.prepare_rotation(true)?,
            None => None,
        };
        let commit = self.commit_mu.lock();
        // Before the seals, not after them: taken afterwards it is waited for
        // behind the catalog edits of the very memtables just sealed, whose
        // flushes start at once, and every commit waits with it.
        let _mu = self.manifest_mu.lock();
        let mut edits = self.edit_log.lock();
        for (cf, next) in cfs.iter().zip(prepared) {
            match next {
                Some(next) => cf.complete_rotation(next),
                None => cf.rotate_memtable(true)?,
            }
            // Test-only rendezvous between two families' seals, inside the
            // critical section (debug builds only).
            #[cfg(debug_assertions)]
            cf_park::park_if_armed(cf, cf_park::Point::CutAfterSeal);
        }
        if let Some(unified) = &self.unified {
            match prepared_unified {
                Some(next) => unified.complete_rotation(next),
                None => unified.rotate(true)?,
            }
        }
        // Per-family memtables first: where a family has both, its own hold
        // the older data (`DB::write_sealed_memtables` orders them the same).
        let mut pending: Vec<Arc<crate::column_family::FlushSlot>> = Vec::new();
        for cf in &cfs {
            pending.extend(cf.sealed_slots());
        }
        if let Some(unified) = &self.unified {
            pending.extend(unified.sealed_slots());
        }
        // A flush fills its slot as it publishes, under `manifest_mu`, so a
        // published one is in the catalog loaded below (a unified memtable
        // stays queued a moment longer). An abandoned one is kept: the caller
        // must fail on it, its data is in no table.
        pending.retain(|slot| !matches!(slot.outcome(), Some(Some(_))));
        let seq = self.visible_seq();
        // Read under `commit_mu`, where it is written: the copy holds every
        // commit up to this one, in the tables the sealed memtables flush to,
        // and none after it. The snapshot written below is the live
        // database's and records `committed_durable` of its own moment, which
        // may lag this (a commit not yet synced; the copy's tables hold it
        // all the same) or, once `commit_mu` is released, pass it (a later
        // commit and a `sync_wal`): neither is what the copy may claim.
        let managed_commit = self
            .managed
            .catalog_state(self.caps_durable.load(Ordering::SeqCst))
            .map(|_| self.managed.committed());
        // Under `commit_mu` too: a prepare registers, and a decision resolves
        // one, inside it, so this is exactly the set undecided at the cut — a
        // prepare not here is after the cut, a decision not taken yet is not
        // in the copy.
        let undecided_prepares = self
            .prepared
            .lock()
            .list(crate::util::now_nanos())
            .into_iter()
            .map(|p| p.id)
            .collect();
        drop(commit);
        self.write_snapshot(&mut edits)?;
        let manifest = crate::manifest_edit::recover_catalog(&self.dir)?;
        Ok(SnapshotCut {
            manifest,
            cfs,
            pending,
            seq,
            managed_commit,
            undecided_prepares,
        })
    }

    /// Keep the capability word as it is until the guard drops: an
    /// `enable_capability` that would change it waits.
    ///
    /// For a checkpoint's cut, held from before the cut until the memtables it
    /// sealed are flushed. Those flushes read the **live** word when they
    /// choose what to write (`ColumnFamily::writer_opts`), while the copy's
    /// catalog carries the word of the cut: a capability enabled in between
    /// would be used by a table of the copy whose `MANIFEST` does not declare
    /// it — the one thing a capability exists to rule out — and an enable
    /// that carries a catalog change (`prepare_capability`) would be in the
    /// copy by halves. With the word held, the copy is the database at the
    /// cut, capabilities included.
    ///
    /// Taken after `cf_lifecycle_mu` and before `commit_mu` and `manifest_mu`.
    /// `enable_capability` takes it holding nothing and takes `manifest_mu`
    /// under it, and no flush, compaction or commit path enables a
    /// capability, so nothing the cut waits for can be waiting for this.
    pub(crate) fn hold_capabilities(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.enable_mu.lock()
    }

    /// A value a `SetGlobalSeq` may carry without failing its replay
    /// precondition (at least what a replay holds; possibly more, see
    /// `EditLogState::catalog_global_seq`), for an edit that must record a
    /// sequence — record `max(wanted, this)`, never skip: call it from a
    /// [`catalog_txn_built`](Self::catalog_txn_built) builder, under
    /// `manifest_mu`, where no snapshot or append can move it before the
    /// append.
    ///
    /// Recovery reconciles `global_seq` from the tables the catalog names, so
    /// an edit normally carries none. An edit that removes tables whose
    /// sequences live on outside the catalog — a detach — must: otherwise a
    /// crash after it can recover a lower sequence than those tables hold, the
    /// database would hand their sequences out again, and an attach of the
    /// part would meet keys written at its own sequences.
    pub(crate) fn catalog_global_seq(&self) -> u64 {
        self.edit_log.lock().catalog_global_seq
    }

    /// Whether the workers have been told to stop (`DB::close` is past its
    /// final flushes): nothing still queued will be flushed.
    pub(crate) fn workers_stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    /// One catalog transaction: make the edit durable, then publish it.
    ///
    /// The seven steps, in order:
    ///
    /// 1. the caller built `edit` and the candidate in-memory state, and has
    ///    published nothing;
    /// 2. every newly referenced file is already finished and fsynced
    ///    (`Writer::finish`), which this does not re-do;
    /// 3. under `manifest_mu`, the complete record is appended, flushed and
    ///    **fsynced** — this is the commit point, and the point WAL reclaim and
    ///    obsolete-input deletion key off (AGENTS.md invariant 1);
    /// 4. `publish` installs the candidate state;
    /// 5. the caller retires removed handles, after publication, through
    ///    `remove_sst_file` (invariant 6);
    /// 6. still under `manifest_mu`, the snapshot-compaction trigger is checked;
    /// 7. on failure nothing is published, the old state stays visible, and the
    ///    database fail-stops — the caller cleans up its never-installed files.
    ///
    /// Until `CAP_MANIFEST_EDITS` is enabled there is no log, and this falls
    /// back to the pre-2.2 order — publish, then rewrite the whole manifest —
    /// so enabling the capability is the only thing that changes behaviour.
    ///
    /// `publish` receives a [`Publish`] token: the six level-set primitives and
    /// the CF-registry / partition-rule publications all demand one, so they are
    /// unreachable from anywhere else.
    ///
    /// `next_file_id` and `global_seq` are deliberately **not** carried by every
    /// edit. They are reconciled at recovery from what the catalog actually
    /// references (`manifest_edit::recover_catalog`, rule r7), which is both
    /// smaller and safe under concurrency: two transactions serialize on
    /// `manifest_mu` in an order the file-id allocator does not, so a
    /// per-site `SetNextFileID` could land out of order and fail its own
    /// monotonicity precondition on replay.
    pub(crate) fn catalog_txn(
        &self,
        edit: VersionEdit,
        publish: impl FnOnce(&Publish),
    ) -> Result<()> {
        self.catalog_txn_with_rollback(edit, publish, |_| {})
    }

    /// [`catalog_txn`](Self::catalog_txn) for the one caller that has an
    /// in-memory undo: compaction, whose install swaps a whole level set.
    ///
    /// `rollback` runs in exactly one situation — the **pre-capability** path
    /// published (it has to: the snapshot is rebuilt from live state) and then
    /// the snapshot write failed. With the edit log on, a failed append
    /// publishes nothing and `rollback` is never called; and once the edit is
    /// durable it is never called either, because rolling back committed state
    /// is how a catalog comes to name files a later step deletes.
    pub(crate) fn catalog_txn_with_rollback(
        &self,
        edit: VersionEdit,
        publish: impl FnOnce(&Publish),
        rollback: impl FnOnce(&Publish),
    ) -> Result<()> {
        self.catalog_txn_built(|| Ok(edit), publish, rollback)
    }

    /// [`catalog_txn`](Self::catalog_txn) for an edit to `cf`'s tables, refused
    /// with [`OndaError::NotFound`] — nothing appended, nothing published —
    /// unless `cf` is still the registered instance of its name.
    ///
    /// The check runs under `manifest_mu`, the lock a drop's or clear's own
    /// transaction unregisters the family under, so it is exact: an edit
    /// either lands before the `DropCF` (and the drop's table list, built under
    /// the same lock, includes its result) or is refused. Without it a
    /// compaction, excise, part operation or ingest racing a drop appended its
    /// `RemoveTable`/`AddTable` after the `DropCF`, and the next open failed
    /// that record's precondition — or, once the name was reused, applied it to
    /// the replacement family.
    pub(crate) fn catalog_txn_for(
        &self,
        cf: &Arc<ColumnFamily>,
        edit: VersionEdit,
        publish: impl FnOnce(&Publish),
    ) -> Result<()> {
        self.catalog_txn_for_with_rollback(cf, edit, publish, |_| {})
    }

    /// [`catalog_txn_for`](Self::catalog_txn_for) with a rollback, for
    /// compaction (see [`catalog_txn_with_rollback`](Self::catalog_txn_with_rollback)).
    pub(crate) fn catalog_txn_for_with_rollback(
        &self,
        cf: &Arc<ColumnFamily>,
        edit: VersionEdit,
        publish: impl FnOnce(&Publish),
        rollback: impl FnOnce(&Publish),
    ) -> Result<()> {
        self.catalog_txn_for_built(cf, || edit, publish, rollback)
    }

    /// [`catalog_txn_for_with_rollback`](Self::catalog_txn_for_with_rollback)
    /// with the edit built by `edit` under `manifest_mu`, once `cf` is known
    /// to be live. For an edit that adds tables this database just wrote:
    /// their age is decided there ([`stamp_for_install`](Self::stamp_for_install)).
    /// `edit` is not called for a family that is no longer registered.
    pub(crate) fn catalog_txn_for_built(
        &self,
        cf: &Arc<ColumnFamily>,
        edit: impl FnOnce() -> VersionEdit,
        publish: impl FnOnce(&Publish),
        rollback: impl FnOnce(&Publish),
    ) -> Result<()> {
        self.catalog_txn_built(
            || {
                let live = self
                    .cfs
                    .read()
                    .get(cf.name())
                    .is_some_and(|current| Arc::ptr_eq(current, cf));
                if live {
                    Ok(edit())
                } else {
                    Err(OndaError::NotFound)
                }
            },
            publish,
            rollback,
        )
    }

    /// The transaction itself, with the edit built by `edit` **under
    /// `manifest_mu`**. Building it there is what lets a caller derive it from
    /// catalog state no other transaction can change before the append: a
    /// drop's table list, or a liveness check. An `Err` from `edit` aborts the
    /// transaction before anything is appended or published, and does not
    /// fail-stop.
    pub(crate) fn catalog_txn_built(
        &self,
        edit: impl FnOnce() -> Result<VersionEdit>,
        publish: impl FnOnce(&Publish),
        rollback: impl FnOnce(&Publish),
    ) -> Result<()> {
        self.poison.check()?;
        if self.opts.read_only {
            // Exactly `persist_manifest`'s early return: nothing is made
            // durable. The in-memory publication still happens, so a read-only
            // handle's view stays consistent with what it just did.
            edit()?;
            publish(&Publish::after_durable_edit());
            return Ok(());
        }
        let _mu = self.manifest_mu.lock();
        let edit = edit()?;
        let mut st = self.edit_log.lock();
        if st.log.is_none() {
            // Pre-capability: today's publish-then-persist order, unchanged.
            publish(&Publish::after_durable_edit());
            let res = self.write_snapshot(&mut st);
            if res.is_err() {
                rollback(&Publish::after_durable_edit());
            }
            return res;
        }
        if edit.is_empty() {
            // An edit with no ops changes no catalog state, so there is nothing
            // to make durable and nothing a later replay could need. Appending
            // an empty record would only burn an id and an fsync. The in-memory
            // publication (a flush that produced no table still has to retire
            // its sealed memtable) still happens.
            publish(&Publish::after_durable_edit());
            return Ok(());
        }
        let edit_id = st.next_edit_id;
        let appended = st
            .log
            .as_mut()
            .expect("checked just above")
            .append(edit_id, &edit);
        if let Err(e) = appended {
            // Step 7. The candidate was never published, so the old state is
            // still the visible one; the failed fsync may have dropped pages,
            // so the database fail-stops exactly as a failed persist does.
            self.fail_stop(format!("manifest edit {edit_id} failed: {e}"));
            return Err(e);
        }
        st.next_edit_id = edit_id + 1;
        for op in &edit.ops {
            if let crate::manifest_edit::Op::SetGlobalSeq(v) = op {
                st.catalog_global_seq = st.catalog_global_seq.max(*v);
            }
        }
        // Step 4: publication follows the durable edit, never precedes it.
        publish(&Publish::after_durable_edit());
        self.manifest_persists.fetch_add(1, Ordering::Relaxed);
        // Step 6, in the same critical section: a record appended between a
        // snapshot write and its log rename would be silently lost.
        let (bytes, count) = st
            .log
            .as_ref()
            .map(|l| (l.bytes(), l.count()))
            .unwrap_or((0, 0));
        if crate::manifest_edit::snapshot_due(bytes, count, st.snapshot_bytes) {
            // Deliberately not propagated. The edit is already durable, so this
            // transaction COMMITTED; returning `Err` here would tell the caller
            // to unlink files the catalog now permanently references. A failed
            // compaction has already fail-stopped the database (`write_snapshot`),
            // and every state it can leave behind is one recovery accepts: the
            // live log was never truncated in place, so the old log still
            // carries every record the new snapshot does not.
            let _ = self.write_snapshot(&mut st);
        }
        Ok(())
    }

    /// Write the catalog as a snapshot, holding `manifest_mu` and `st`.
    ///
    /// With a log active this runs the full four-step compaction and installs
    /// the fresh, empty log; without one it is a plain `Manifest::save`.
    fn write_snapshot(&self, st: &mut EditLogState) -> Result<()> {
        let edits_enabled =
            self.caps_durable.load(Ordering::SeqCst) & crate::format::CAP_MANIFEST_EDITS != 0;
        let cfs = self.cfs.read();
        // In managed mode both sequence fields are the last **durable**
        // commit, not the visible sequence: a reopen starts from what the
        // catalog says, and what is visible here may still be a frame in a
        // WAL buffer, or the skipped sequence of a commit that failed.
        let caps_durable = self.caps_durable.load(Ordering::SeqCst);
        let managed = self.managed.catalog_state(caps_durable);
        let visible = managed.map_or_else(|| self.visible_seq(), |(_, commit)| commit);
        let mut m = Manifest {
            next_file_id: self.next_file_id.load(Ordering::SeqCst),
            global_seq: visible,
            cfs: Vec::new(),
            wal_layout: *self.wal_layout.lock(),
            instance_nonce: self.instance_nonce.lock().to_owned(),
            // The staged word, not the active one: `enable_capability` must
            // make the bit durable BEFORE anything may write bytes using it.
            caps: caps_durable,
            // Edit-log bookkeeping (2.2). A full rewrite is a snapshot that
            // contains everything appended so far, so it always carries the
            // current cursor forward; snapshot compaction advances it.
            generation: st.generation,
            applied_through: st.applied_through,
            next_edit_id: st.next_edit_id,
            wal_floor: self.wal_floor.load(Ordering::SeqCst),
            // Managed mode's floor and the durable commit it is at or
            // below, on every catalog write (a copy included: they describe
            // the data's history). Both 0, and no section, otherwise.
            discard_seq: managed.map_or(0, |(discard, _)| discard),
            last_managed_commit: managed.map_or(0, |(_, commit)| commit),
        };
        for cf in cfs.values() {
            m.cfs.push(CfManifest {
                name: cf.name().to_string(),
                config: cf.effective_config().encode(),
                sstables: cf.snapshot_ssts(),
                // Stored only when it diverges from the name's FNV-1a.
                unified_id: Some(cf.id()),
            });
        }
        drop(cfs);
        let res = if edits_enabled {
            // Everything appended so far is in `m`, so the snapshot's
            // `applied_through` is the last id the log handed out. The old log
            // is replaced by a rename, never truncated in place.
            let applied_through = st.next_edit_id - 1;
            crate::manifest_edit::compact_snapshot(&self.dir, &mut m, applied_through).map(|log| {
                st.generation = m.generation;
                st.applied_through = applied_through;
                st.next_edit_id = applied_through + 1;
                st.log = Some(log);
            })
        } else {
            m.save(manifest_path(&self.dir))
        };
        if res.is_ok() {
            st.catalog_global_seq = st.catalog_global_seq.max(m.global_seq);
            st.snapshot_bytes = std::fs::metadata(manifest_path(&self.dir))
                .map(|md| md.len())
                .unwrap_or(0);
        }
        match &res {
            Ok(()) => {
                self.manifest_persists.fetch_add(1, Ordering::Relaxed);
            }
            Err(e) => {
                // A failed manifest write is a durability failure: fsync may have
                // dropped pages, and every caller's WAL-reclaim / file-delete step
                // depends on this succeeding. Fail-stop rather than limp on.
                self.fail_stop(format!("manifest persist failed: {e}"));
            }
        }
        res
    }

    /// Format capabilities this database may use right now.
    /// The committed-span index, or `None` while range deletes are not enabled.
    ///
    /// Returning `None` rather than an empty index is what makes the gate
    /// *provable*: a caller cannot accidentally consult the index on a database
    /// that has never enabled the capability.
    #[inline]
    pub(crate) fn span_index(&self) -> Option<&crate::span_index::SpanIndex> {
        (self.caps() & crate::format::CAP_RANGE_DELETES != 0).then_some(&self.span_index)
    }

    /// Reserve `n` span-index slots ahead of `commit_mu`.
    ///
    /// `blocking` splits the two commit kinds, and the split is the whole
    /// policy: a **range** commit waits for room, because dropping one of its
    /// markers would blind every later point writer; a **point** commit never
    /// waits — the write path must not stall behind a bookkeeping structure —
    /// and gives up its marker instead, raising the index's overflow watermark
    /// so range writers stay conservative. `n == 0` is free either way.
    pub(crate) fn reserve_span_markers(
        &self,
        n: usize,
        blocking: bool,
        own_snapshot: Option<u64>,
    ) -> Result<Option<crate::span_index::SpanReservation<'_>>> {
        if !blocking {
            return Ok(self.span_index.try_reserve(n));
        }
        self.span_index.reserve(
            n,
            || self.oldest_snapshot(),
            || self.closing.load(Ordering::Relaxed),
            // Waiting is futile when the caller's OWN snapshot is the prune
            // floor: nothing it waits for can happen until it commits.
            || own_snapshot.is_some_and(|seq| self.oldest_snapshot() >= seq),
        )
    }

    /// Drop span markers no live transaction can still conflict against.
    pub(crate) fn prune_span_markers(&self) {
        self.span_index.prune(self.oldest_snapshot());
    }

    pub(crate) fn caps(&self) -> u64 {
        self.caps.load(Ordering::SeqCst)
    }

    /// Current reading of the injectable clock (0.3). Read only by periodic
    /// stamping and eligibility; see [`crate::util::Clock`].
    pub(crate) fn now(&self) -> i64 {
        self.clock.now()
    }

    /// Fold `cf`'s periodic interval into the cached scan cadence. Called from
    /// every site that registers a column family, so a family created after
    /// open starts the scan just as one recovered at open does.
    pub(crate) fn note_periodic_cf(&self, cf: &ColumnFamily) {
        let interval = cf.tuning().periodic_compaction_interval;
        if interval.is_zero() {
            return;
        }
        let check = periodic_check_interval(interval).as_nanos() as u64;
        self.periodic_check.fetch_min(check, Ordering::Relaxed);
    }

    /// Recompute [`periodic_check`](Self::periodic_check) from every live
    /// family's interval: the minimum derived cadence, or
    /// [`PERIODIC_DISABLED`] when no family enables the feature.
    ///
    /// Caller holds `cf_lifecycle_mu`. That is what makes the plain store
    /// safe against [`note_periodic_cf`](Self::note_periodic_cf): every path
    /// that registers a family after open (create, clear, copy) runs under the
    /// same lock, so no family can be added between the walk and the store.
    ///
    /// No wake-up is needed after a shortening: the worker reloads the cadence
    /// on every iteration, and an idle worker iterates every `WORKER_TICK`
    /// (50 ms), below the 1 s floor `periodic_check_interval` clamps to.
    pub(crate) fn recompute_periodic_check(&self) {
        let check = self
            .cfs
            .read()
            .values()
            .map(|cf| cf.tuning().periodic_compaction_interval)
            .filter(|interval| !interval.is_zero())
            .map(|interval| periodic_check_interval(interval).as_nanos() as u64)
            .min()
            .unwrap_or(PERIODIC_DISABLED);
        self.periodic_check.store(check, Ordering::Relaxed);
    }

    /// Whether `cf` is the registered instance of its name (not dropped, not
    /// replaced by a clear).
    pub(crate) fn is_registered(&self, cf: &Arc<ColumnFamily>) -> bool {
        self.cfs
            .read()
            .get(cf.name())
            .is_some_and(|current| Arc::ptr_eq(current, cf))
    }

    /// One pass of the periodic scan: enqueue every column family holding a
    /// table older than its interval.
    ///
    /// The pass only *sends*; [`compaction::pick_compaction`] re-derives
    /// eligibility under its normal locks, so a family that stops qualifying
    /// between the scan and the job simply produces no work. `try_send` on the
    /// unbounded channel cannot block, and a disconnected channel (a closing
    /// database) is a benign miss.
    pub(crate) fn run_periodic_scan(&self) -> usize {
        if self.opts.read_only || self.poison.check().is_err() {
            return 0;
        }
        if self.caps() & crate::format::CAP_PERIODIC_AGE == 0 {
            return 0;
        }
        let now = self.now();
        let cfs: Vec<Arc<ColumnFamily>> = self.cfs.read().values().cloned().collect();
        let mut queued = 0usize;
        for cf in &cfs {
            if cf.tuning().periodic_compaction_interval.is_zero()
                || cf.opts.compaction_style == crate::config::CompactionStyle::Fifo
            {
                continue;
            }
            if compaction::periodic_candidate(self, cf, now).is_none() {
                continue;
            }
            if self.ctx.compact_tx.try_send(cf.clone()).is_ok() {
                queued += 1;
            }
        }
        queued
    }

    /// Durably enable `bits`, then start honoring them.
    ///
    /// The ordering is the whole contract — **persist before use**:
    ///
    /// 1. refuse a poisoned or read-only database, before taking any lock;
    /// 2. return `Ok` immediately if every bit is already active (idempotent —
    ///    a reopen of an enabled database re-enables nothing);
    /// 3. stage the bits into `caps_durable` and persist the manifest;
    /// 4. only then flip `caps`, which is what write paths check.
    ///
    /// A `persist_manifest` failure fail-stops the whole database (see
    /// [`persist_manifest`](Self::persist_manifest)), so a failed enable is not
    /// a recoverable no-op the caller can retry against the same handle: `caps`
    /// is untouched, the handle is dead, and a reopen sees the pre-enable state.
    /// The staged word is rolled back so no later persist can publish a bit
    /// this database never started using.
    pub(crate) fn enable_capability(&self, bits: u64) -> Result<()> {
        self.poison.check()?;
        if self.opts.read_only {
            return Err(OndaError::ReadOnly(
                "cannot enable format capabilities on a read-only database".into(),
            ));
        }
        if bits & !crate::format::KNOWN_CAPS != 0 {
            return Err(OndaError::InvalidArgs(format!(
                "capabilities {bits:#x} outside known mask {:#x}",
                crate::format::KNOWN_CAPS
            )));
        }
        // Implied capabilities, expanded here so the caller's contract stays
        // simple (`enable(CAP_RANGE_DELETES)`) and the durability rule exact:
        // a bit and everything it implies land in ONE manifest write, so no
        // crash can leave a word that authorizes bytes it does not describe.
        // The rules themselves are `format::implied_caps`.
        let bits = crate::format::implied_caps(bits);
        let _mu = self.enable_mu.lock();
        let active = self.caps.load(Ordering::SeqCst);
        if active & bits == bits {
            return Ok(());
        }
        // The whole transition is one `manifest_mu` critical section: staging,
        // the snapshot write and the switch of `caps`. A catalog transaction
        // therefore runs entirely before it — and what it published is staged
        // with the rest — or entirely after it, when it sees the capability
        // on. Without that, a flush or compaction that published between the
        // staging and the switch slipped past both: under `CAP_PERIODIC_AGE`
        // its table kept no age and was never eligible for the periodic
        // trigger (`stamp_for_install` is the other half).
        //
        // The snapshot names a managed database's last durable commit, so the
        // WAL is synced first, outside `manifest_mu`, as `persist_manifest`
        // does (best effort for the same reason: a failed sync fail-stops,
        // and the snapshot then repeats the last value that was true).
        let _ = self.sync_admitted();
        let _manifest = self.manifest_mu.lock();
        let previous = self.caps_durable.load(Ordering::SeqCst);
        self.caps_durable.store(previous | bits, Ordering::SeqCst);
        // Prepare hook: a capability whose enable transition carries a one-time
        // catalog change stages it HERE, so the change and the bit that
        // authorizes it reach disk in the same manifest write. Two writes would
        // leave a crash window in which one exists without the other.
        let undo = self.prepare_capability(bits);
        let written = {
            let mut edits = self.edit_log.lock();
            self.write_snapshot(&mut edits)
        };
        if let Err(e) = written {
            self.caps_durable.store(previous, Ordering::SeqCst);
            undo_capability_prepare(undo);
            return Err(e);
        }
        self.caps.store(active | bits, Ordering::SeqCst);
        // The span index recorded nothing while it was inert. A managed
        // transaction may begin below this point (`DB::begin_at`), where a
        // range delete it issues could not be validated; the index says how
        // far back its record reaches.
        if bits & !active & crate::format::CAP_RANGE_DELETES != 0 {
            self.span_index.raise_horizon(self.visible_seq());
        }
        Ok(())
    }

    /// The handle to publish for a table this database has just written — a
    /// flush, an ingestion or a compaction output — given the one it was built
    /// with. **Call it under `manifest_mu`**, from the transaction's edit
    /// closure, and build the `AddTable` from what it returns.
    ///
    /// A writer decides its table's periodic age when it is created
    /// (`ColumnFamily::stamp_l0_meta`, `compaction::OutputWriter`), and
    /// `CAP_PERIODIC_AGE` may be enabled before that table is published. The
    /// enable stamps every table already in the level set and nothing later,
    /// so such a table would carry no age and, by the picker's "unknown,
    /// therefore ineligible" rule, never be rewritten by the periodic trigger.
    /// Deciding again here, in the critical section the enable also holds
    /// from end to end, leaves no table between the two.
    ///
    /// Only for tables this database wrote: a part attached from another
    /// database keeps `None` on purpose (`parts.rs`).
    pub(crate) fn stamp_for_install(
        &self,
        cf: &Arc<ColumnFamily>,
        handle: Arc<SstHandle>,
    ) -> Arc<SstHandle> {
        if handle.meta.last_compaction_time.is_some()
            || self.caps.load(Ordering::SeqCst) & crate::format::CAP_PERIODIC_AGE == 0
        {
            return handle;
        }
        let mut meta = handle.meta.clone();
        meta.last_compaction_time = Some(self.now());
        cf.handle_with_floor(meta, handle.seq_floor)
    }

    /// Stage the in-memory catalog changes `bits` implies, returning what the
    /// levels looked like before so a failed manifest write can put them back.
    ///
    /// Only `CAP_PERIODIC_AGE` has one today: it stamps every local,
    /// non-mounted table whose age state is `None` with the enable time.
    ///
    /// The alternative — "eligible one interval after open" — is not
    /// restart-safe: open time is not durable, so a database restarted more
    /// often than its interval would never become eligible at all. Stamping at
    /// enable time makes the clock durable from the first moment the feature
    /// exists, at the cost of one catalog rewrite and no table IO.
    ///
    /// Foreign mounts are skipped: this database must never rewrite bytes it
    /// did not publish, so giving one an age would create a candidate the
    /// picker is obliged to veto. A table that already carries a stamp is left
    /// alone, which is what makes a re-enable a no-op.
    fn prepare_capability(&self, bits: u64) -> CapabilityPrepareUndo {
        if bits & crate::format::CAP_PERIODIC_AGE == 0 {
            return Vec::new();
        }
        let at = self.now();
        let cfs: Vec<Arc<ColumnFamily>> = self.cfs.read().values().cloned().collect();
        let mut undo = Vec::new();
        for cf in cfs {
            let stamped = restamp(&cf, |table| {
                (table.meta.last_compaction_time.is_none()
                    && !compaction::is_foreign_mount(self, &table.meta))
                .then_some(Some(at))
            });
            if !stamped.is_empty() {
                undo.push((cf.clone(), stamped));
            }
        }
        undo
    }

    /// Number of successful manifest persists so far (see `manifest_persists`).
    /// A test/observability lever — batch operations assert they persist once.
    #[allow(dead_code)]
    pub(crate) fn manifest_persist_count(&self) -> u64 {
        self.manifest_persists.load(Ordering::Relaxed)
    }

    /// Publish a newly built column family into the registries.
    ///
    /// A publication primitive: the `DbInner::cfs` / `cf_by_id` insert is a
    /// catalog mutation exactly as a level-set swap is, so it demands the same
    /// token (see [`Publish`]).
    pub(crate) fn register_cf(&self, cf: &Arc<ColumnFamily>, _p: &Publish) {
        // Ahead of the handle: the shared memtable orders this family's range
        // tombstones by its comparator from the first one on.
        if let Some(u) = &self.unified {
            u.register_family(cf.id(), cf.comparator().clone());
        }
        self.cfs.write().insert(cf.name().to_string(), cf.clone());
        // Same name => same stable id, so this also replaces a cleared family's
        // routing entry.
        self.cf_by_id.write().insert(cf.id(), cf.clone());
        self.note_periodic_cf(cf);
    }

    /// The unified-layout id a family being created (or re-created by
    /// `clear_column_family`) under `name` takes — plan C F5′.
    ///
    /// The id derived from the name when it is free; otherwise a fresh random
    /// one. "Free" means: no live family routes by it, `avoid` does not name it,
    /// and — under the unified layout — the shared memtable holds nothing under
    /// it. That last clause is the one that matters: a dropped or cleared
    /// family's entries stay in the shared memtable (and WAL) until a flush
    /// discards them, and a new family carrying the same id would inherit
    /// them. While a prepared transaction withholds a WAL generation the
    /// derived id is never reused either — a reopen would replay that
    /// generation, and with it whatever a former incarnation left there.
    ///
    /// In the per-CF layout the id routes nothing and is always the derived
    /// one. Called under `cf_lifecycle_mu`.
    pub(crate) fn choose_unified_id(&self, name: &str, avoid: &[u64]) -> u64 {
        let derived = crate::unified::cf_id(name);
        let Some(u) = &self.unified else {
            return derived;
        };
        let taken = |id: u64| {
            avoid.contains(&id) || self.cf_by_id.read().contains_key(&id) || u.holds_cf(id)
        };
        if self.wal_gens.lock().withheld() == 0 && !taken(derived) {
            return derived;
        }
        // splitmix64 over a per-call seed: 64 random bits make a repeat of any
        // id ever used astronomically unlikely, and the probe rules out the
        // ones that are live or still hold entries.
        let mut x = mint_instance_nonce(&format!("{}/{name}", self.dir));
        loop {
            x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = x;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            if z != derived && !taken(z) {
                return z;
            }
        }
    }

    /// The first step of a drop or clear of `cf`: refuse with `Busy` while an
    /// unresolved prepared transaction names it, and otherwise mark it
    /// retiring — **in one `commit_mu` critical section**.
    ///
    /// `Txn::prepare` registers under `commit_mu` and refuses a retiring
    /// family there, so the two decisions cannot pass each other: a prepare
    /// that registered first is seen here, and one that comes after sees the
    /// mark. Checked under the registry mutex alone, a prepare could register
    /// between the look and the drop and leave a reservation — keys, spans
    /// and a commit still to come — for a family that was gone; a family
    /// re-created under the same name takes the same derived id and would
    /// have inherited all of it.
    ///
    /// Lock order: the caller holds `cf_lifecycle_mu`; `commit_mu` is taken
    /// under it and released before the caller goes on to `manifest_mu`
    /// (`cf_lifecycle_mu` → `commit_mu` → `manifest_mu`, never the reverse).
    /// After an `Ok` the caller owes [`ColumnFamily::begin_retire`] (the wait)
    /// and, if its catalog edit fails, `abort_retire`.
    fn retire_unless_prepared(&self, name: &str, cf: &ColumnFamily) -> Result<()> {
        let _commit = self.commit_mu.lock();
        if self.prepared.lock().touches_cf(cf.id()) {
            return Err(OndaError::Busy(format!(
                "column family {name:?} is named by an unresolved prepared transaction; \
                 resolve it with commit_prepared or abort_prepared (see list_prepared)"
            )));
        }
        cf.mark_retiring();
        Ok(())
    }

    /// Remove a column family from the registries, returning the old handle.
    /// The other half of [`register_cf`](Self::register_cf).
    pub(crate) fn unregister_cf(&self, name: &str, _p: &Publish) -> Option<Arc<ColumnFamily>> {
        let cf = self.cfs.write().remove(name);
        if let Some(cf) = &cf {
            self.cf_by_id.write().remove(&cf.id());
            if let Some(u) = &self.unified {
                u.forget_family(cf.id());
            }
        }
        cf
    }

    /// Publish the minted instance nonce (A2). Object names embed it, so it is
    /// installed only once its `SetNonce` edit is durable.
    pub(crate) fn publish_instance_nonce(&self, nonce: u64, _p: &Publish) {
        *self.instance_nonce.lock() = Some(nonce);
    }

    /// Publish the database-wide WAL layout flip (per-CF -> unified, one way).
    pub(crate) fn publish_wal_layout(&self, layout: WalLayout, _p: &Publish) {
        *self.wal_layout.lock() = layout;
    }

    pub(crate) fn cf_dir(&self, name: &str) -> String {
        format!("{}/{}", self.dir, self.ctx.format.cf_dir_name(name))
    }

    /// Release every thread parked on the background IO limiter and stop
    /// delaying, permanently.
    ///
    /// A limiter wait is bounded by a refill that only keeps happening while
    /// the database is alive, so both terminal transitions — close and
    /// fail-stop — must cancel it. A no-op when background IO is unlimited.
    pub(crate) fn cancel_background_io(&self) {
        if let Some(limiter) = &self.io_limiter {
            limiter.cancel();
        }
        // The deletion worker parks on a bucket of its own (unless the
        // embedder injected one limiter for both), and a queue it can no longer
        // drain is a queue `close` would wait on forever.
        self.file_deletion.cancel();
    }

    /// Trip the fail-stop flag and release anything waiting on this database.
    ///
    /// Every production `poison.set` goes through here: after a durability
    /// failure the workers are on their way out, and a compaction thread parked
    /// on the IO limiter would otherwise sit out its full refill first.
    pub(crate) fn fail_stop(&self, why: String) {
        self.trip_poison(why);
        self.cancel_background_io();
    }

    /// Set the fail-stop flag and free everything parked on transaction locks.
    ///
    /// A fail-stopped database accepts no further commit, so a transaction
    /// waiting for another's lock is waiting for a release that may never come;
    /// nothing in 3.3 may hang a caller past a poisoning (phase rule 7).
    pub(crate) fn trip_poison(&self, why: String) {
        self.poison.set(why.clone());
        self.txn_locks.wake_all_with_error(OndaError::Poisoned(why));
    }

    /// Mark a part operation in flight until the returned guard drops. See
    /// [`parts_in_flight`](Self::parts_in_flight).
    pub(crate) fn begin_parts_op(&self) -> PartsOpGuard<'_> {
        self.parts_in_flight.fetch_add(1, Ordering::SeqCst);
        PartsOpGuard { inner: self }
    }

    /// Whether any part operation is currently running.
    pub(crate) fn parts_in_flight(&self) -> bool {
        self.parts_in_flight.load(Ordering::SeqCst) > 0
    }

    /// Retire an obsolete SSTable file, or defer it if deletions are paused (a
    /// checkpoint/backup is copying a consistent file set). Compaction, FIFO
    /// eviction and the part mover route all input-file removals through here.
    ///
    /// `bytes` is the file's size from its `SstMeta` — every caller already
    /// holds one — floored at [`DELETE_METADATA_BYTES`], and is what the unlink
    /// is charged when pacing is on. Unpaced (the default) it is ignored and
    /// the file is unlinked right here, on the caller's thread.
    pub(crate) fn remove_sst_file(&self, path: &str, bytes: u64) {
        self.retire_file(path, bytes, None);
    }

    /// [`remove_sst_file`](Self::remove_sst_file) for a file that lives on a
    /// tier's [`Storage`](crate::storage::Storage) rather than as a local path —
    /// the source object of a part demoted off a remote tier. Same pause and
    /// pacing rules. Returns whether the removal was deferred by a pause.
    pub(crate) fn remove_tier_file(
        &self,
        storage: Arc<dyn crate::storage::Storage>,
        path: &str,
        bytes: u64,
    ) -> bool {
        self.retire_file(path, bytes, Some(storage))
    }

    /// Retire both files of a table the catalog no longer names, wherever its
    /// tier keeps them: a local tier by path, a remote one (S3) through that
    /// tier's backend — both through the pausable, paced deletion path.
    ///
    /// Every removal of a *published* table goes through here (compaction
    /// inputs, excise, FIFO eviction, a dropped or cleared family's tiered
    /// tables). Building the default-tier path from the id alone, as those
    /// sites once did, unlinked nothing for a tiered table and leaked its
    /// files or objects. Nothing on a shared tier is ever deleted: a foreign
    /// mount (`attach_part_by_ref`) belongs to the database that published
    /// it, and this database's own publications there are delete-free
    /// (`SPADINO-A2.md`), because any sharer may have mounted them by reference.
    pub(crate) fn retire_table_files(&self, cf: &ColumnFamily, meta: &crate::manifest::SstMeta) {
        if crate::compaction::is_foreign_mount(self, meta) || self.tier_is_shared(meta.tier.as_deref()) {
            return;
        }
        let klog = cf.klog_path_for(meta);
        let vlog = crate::sst::vlog_path_for(&klog);
        if self.tier_is_local(meta.tier.as_deref()) {
            self.remove_sst_file(&klog, meta.klog_size);
            self.remove_sst_file(&vlog, meta.vlog_size);
        } else {
            let storage = cf.tiers().storage_for(meta.tier.as_deref());
            self.remove_tier_file(storage.clone(), &klog, meta.klog_size);
            if meta.vlog_size > 0 {
                self.remove_tier_file(storage, &vlog, meta.vlog_size);
            }
        }
    }

    fn retire_file(
        &self,
        path: &str,
        bytes: u64,
        storage: Option<Arc<dyn crate::storage::Storage>>,
    ) -> bool {
        // Crash simulation only (`util::fault::Call::Unlink`): leave the file
        // where it is, which is exactly the orphan a crash between the durable
        // catalog edit and this unlink produces. Free — and gone entirely from
        // release builds' behaviour — when no plan is installed.
        if crate::util::fault::check(crate::util::fault::Call::Unlink).is_err() {
            return false;
        }
        let ident = if storage.is_none() { file_identity(path) } else { None };
        let task = DeleteTask {
            path: path.to_string(),
            bytes: bytes.max(DELETE_METADATA_BYTES),
            claims: Some((self.move_claims.clone(), self.move_claims.enqueue())),
            storage,
            ident,
        };
        let mut paused = self.file_deletion.paused.lock();
        if paused.disabled > 0 {
            paused.pending.push(task);
            return true;
        }
        drop(paused);
        self.file_deletion.dispatch(task);
        false
    }

    /// Remove the files of a family that a drop or a clear has just taken out
    /// of the catalog (the edit is durable), closing its resources first.
    ///
    /// The directory holds the family's default-tier tables, its WAL and its
    /// detached parts, and normally goes whole. A part on a named tier lives
    /// elsewhere (an S3 tier's objects included) and goes through the
    /// tier-aware deletion path, or it would leak.
    ///
    /// **While deletions are paused the tables stay** (invariant 6): a
    /// checkpoint or backup cut before the drop names them and is still
    /// copying, and removing the directory under it failed the copy. They are
    /// handed to the deferred-deletion list like any obsolete table and go
    /// when the pause ends; everything else in the directory goes now — a
    /// re-created family of the same name must not find the old WAL there.
    /// The directory itself is then left behind, empty once the pause ends,
    /// unless the name is reused (a clear reuses it at once): it cannot be
    /// removed later without racing a family created into it, and an open
    /// ignores the directory of a family its catalog does not name.
    ///
    /// The pause is read once. That is exact for a snapshot: the caller holds
    /// `cf_lifecycle_mu`, a snapshot takes it for its cut and pauses deletions
    /// before that, so one that names this family's tables paused before this
    /// drop could start, and one that pauses after this check cuts after the
    /// drop and does not name the family at all.
    /// Remove what a cleared family's old incarnation left in the directory
    /// it shares with the new one: its tables, through `retire_table_files`
    /// (invariant 6: tier-aware, and deferred while a checkpoint or backup
    /// has deletions paused), and its WAL segments, every generation below
    /// `first_gen`, where the new incarnation's start. Its `detached/` parts
    /// were journaled aside before the edit and go with the journal
    /// (`ClearJournal::finish`). Called only after the
    /// clear's catalog change is durable; a crash before or during it leaves
    /// tables the catalog no longer names, which the open sweeps, and
    /// segments the clear's flush emptied.
    pub(crate) fn remove_incarnation_files(&self, old: &ColumnFamily, first_gen: u64) {
        for meta in old.snapshot_ssts() {
            self.retire_table_files(old, &meta);
        }
        let Ok(entries) = std::fs::read_dir(old.dir()) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(gen) = name
                .to_str()
                .and_then(|n| n.strip_prefix("wal-"))
                .and_then(|n| n.split('.').next())
                .and_then(|g| g.parse::<u64>().ok())
            else {
                continue;
            };
            if gen < first_gen {
                // A WAL segment (or one of its stripes), never catalogued.
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }

    fn remove_family_files(&self, cf: &ColumnFamily, name: &str) {
        let tables = cf.snapshot_ssts();
        cf.close_resources();
        let dir = self.cf_dir(name);
        for meta in tables.iter().filter(|meta| meta.tier.is_some()) {
            self.retire_table_files(cf, meta);
        }
        if self.file_deletion.paused.lock().disabled == 0 {
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }
        let mut kept = std::collections::HashSet::new();
        for meta in tables.iter().filter(|meta| meta.tier.is_none()) {
            let klog = cf.klog_path_for(meta);
            for path in [crate::sst::vlog_path_for(&klog), klog] {
                if let Some(file) = std::path::Path::new(&path).file_name() {
                    kept.insert(file.to_os_string());
                }
            }
            self.retire_table_files(cf, meta);
        }
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                if kept.contains(&entry.file_name()) {
                    continue;
                }
                let path = entry.path();
                let _ = if entry.file_type().is_ok_and(|t| t.is_dir()) {
                    std::fs::remove_dir_all(&path)
                } else {
                    std::fs::remove_file(&path)
                };
            }
        }
        // Succeeds only when no table was kept after all.
        let _ = std::fs::remove_dir(&dir);
    }

    /// Pause obsolete-file deletion for the lifetime of the returned guard. Nested
    /// pauses are counted; deferred files are retired when the last guard drops.
    pub(crate) fn pause_deletions(&self) -> DeletionPause<'_> {
        self.file_deletion.paused.lock().disabled += 1;
        DeletionPause { inner: self }
    }

    /// `(nesting depth, files queued)` of the deletion pause — what backs
    /// [`DbStats::deletions_paused`](crate::DbStats::deletions_paused) and
    /// [`DbStats::deletions_queued`](crate::DbStats::deletions_queued).
    pub(crate) fn deletion_pause_state(&self) -> (u32, usize) {
        let paused = self.file_deletion.paused.lock();
        (paused.disabled, paused.pending.len())
    }

    fn resume_deletions(&self) {
        let drained = {
            let mut paused = self.file_deletion.paused.lock();
            paused.disabled = paused.disabled.saturating_sub(1);
            if paused.disabled == 0 {
                std::mem::take(&mut paused.pending)
            } else {
                Vec::new()
            }
        };
        for task in drained {
            self.file_deletion.dispatch(task);
        }
    }

    /// Unlink everything queued for deletion and stop the worker.
    ///
    /// Called by `close` before the directory lock is released — the same
    /// obligation deferred deletes under a pause already had: nothing may
    /// outlive the open database that knows the file is obsolete, or the next
    /// open inherits a file no manifest names.
    pub(crate) fn drain_deletions(&self) {
        self.file_deletion.drain();
    }
}

/// The ops that retire a column family: every table it holds, then the family.
///
/// `DropCF`'s precondition is that the same edit removed all of its tables, so
/// the two always travel together.
/// The `SetCFUnifiedId` op a (re)created family needs when its unified id is
/// not the one derived from its name; nothing otherwise, so a catalog without
/// a divergent id stays byte-identical to one written before F5′.
pub(crate) fn unified_id_op(name: &str, id: u64) -> Option<crate::manifest_edit::Op> {
    (id != crate::unified::cf_id(name)).then(|| crate::manifest_edit::Op::SetCfUnifiedId {
        name: name.to_string(),
        id,
    })
}


fn drop_cf_ops(name: &str, cf: &Arc<ColumnFamily>) -> Vec<crate::manifest_edit::Op> {
    let ids: Vec<u64> = cf.snapshot_ssts().into_iter().map(|meta| meta.id).collect();
    let mut ops = Vec::with_capacity(2);
    if !ids.is_empty() {
        ops.push(crate::manifest_edit::Op::RemoveTables {
            cf: name.to_string(),
            ids,
        });
    }
    ops.push(crate::manifest_edit::Op::DropCf {
        name: name.to_string(),
    });
    ops
}

/// Which tables [`DbInner::prepare_capability`] stamped, per column family, so
/// a failed manifest write can put exactly those back.
type CapabilityPrepareUndo = Vec<(Arc<ColumnFamily>, std::collections::HashSet<u64>)>;

/// Rewrite the age state of every table `pick` selects, atomically over one
/// level snapshot, returning the ids that changed.
///
/// `pick` returns the new value for a table it wants changed, or `None` to
/// leave it alone. Handles are rebuilt rather than mutated because `SstMeta`
/// lives inside an `Arc<SstHandle>`; rebuilding keeps the table's reader-cache
/// entry, which is keyed by file id, so this costs no reader re-open.
fn restamp(
    cf: &Arc<ColumnFamily>,
    pick: impl Fn(&SstHandle) -> Option<Option<i64>>,
) -> std::collections::HashSet<u64> {
    let mut changed = std::collections::HashSet::new();
    // The capability-enable path publishes through a full snapshot rewrite, not
    // an edit — it is the path that turns the edit log on, so it cannot itself
    // be an edit. See `Publish`.
    let token = Publish::for_snapshot_rewrite();
    cf.update_levels(
        |levels| {
            levels
                .iter()
                .map(|level| {
                    level
                        .iter()
                        .map(|table| match pick(table) {
                            Some(stamp) => {
                                changed.insert(table.meta.id);
                                let mut meta = table.meta.clone();
                                meta.last_compaction_time = stamp;
                                cf.handle_with_floor(meta, table.seq_floor)
                            }
                            None => table.clone(),
                        })
                        .collect()
                })
                .collect()
        },
        &token,
    );
    changed
}

/// Undo a [`DbInner::prepare_capability`] staging after a failed manifest write.
///
/// The write failed, so nothing durable changed; leaving the stamps in memory
/// would let this handle behave as if the capability were on, and a later
/// persist could publish age state whose capability bit was rolled back.
///
/// Restores by id rather than by reinstating the saved level vectors: a flush
/// that installed into L0 in between must not be discarded (that wholesale
/// overwrite is a past data-loss bug — see `ColumnFamily::update_levels`).
fn undo_capability_prepare(undo: CapabilityPrepareUndo) {
    for (cf, ids) in undo {
        restamp(&cf, |table| ids.contains(&table.meta.id).then_some(None));
    }
}

struct OpenResources {
    tiers: Arc<crate::storage::TierRegistry>,
    block_cache: Arc<BlockCache>,
    tables: Arc<crate::table_cache::TableCache>,
    read_lease: Option<crate::read_resources::ReadLease>,
    local_cache: Option<Arc<crate::local_cache::DiskCache>>,
    flush_tx: Sender<FlushJob>,
    flush_rx: Receiver<FlushJob>,
    compact_tx: Sender<Arc<ColumnFamily>>,
    compact_rx: Receiver<Arc<ColumnFamily>>,
    poison: Arc<crate::util::Poison>,
    wal_syncs: Arc<AtomicU64>,
    closing: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    pending_flush: Arc<AtomicUsize>,
}

impl OpenResources {
    fn new(opts: &Options, dir: &str) -> Result<Self> {
        // A leased open takes all three caches from the shared resources; the
        // per-database size options are then ignored (documented on
        // `Options::read_resources`).
        let read_lease = match &opts.read_resources {
            Some(shared) => Some(shared.lease(read_cache_namespace(opts, dir)?)?),
            None => None,
        };
        let (file_cache, block_cache, tables) = match &read_lease {
            Some(lease) => (
                lease.file_cache(),
                Arc::new(
                    lease
                        .block_cache()
                        .with_background_admission(opts.admit_background_scan_blocks),
                ),
                Arc::new(lease.table_cache()),
            ),
            None => (
                Arc::new(FileCache::new(opts.max_open_sstables.max(1))),
                Arc::new(
                    BlockCache::new(opts.block_cache_size as i64)
                        .with_background_admission(opts.admit_background_scan_blocks),
                ),
                Arc::new(crate::table_cache::TableCache::with_byte_budget(
                    opts.max_open_readers,
                    opts.max_open_reader_bytes,
                )),
            ),
        };
        let local_cache = match &opts.local_cache_path {
            Some(path) => Some(crate::local_cache::DiskCache::open(
                path,
                opts.local_cache_max_bytes,
            )?),
            None => None,
        };
        let tiers = build_tier_registry(opts, dir, file_cache, local_cache.as_ref())?;
        let (flush_tx, flush_rx) = unbounded::<FlushJob>();
        let (compact_tx, compact_rx) = unbounded::<Arc<ColumnFamily>>();
        Ok(Self {
            tiers,
            block_cache,
            tables,
            read_lease,
            local_cache,
            flush_tx,
            flush_rx,
            compact_tx,
            compact_rx,
            poison: Arc::new(crate::util::Poison::new()),
            wal_syncs: Arc::new(AtomicU64::new(0)),
            closing: Arc::new(AtomicBool::new(false)),
            stop: Arc::new(AtomicBool::new(false)),
            pending_flush: Arc::new(AtomicUsize::new(0)),
        })
    }
}

/// The cache namespace a leased open keys under: the caller's name, or the
/// database directory's canonical path. Prefixed so a caller's name can never
/// collide with some directory's path.
fn read_cache_namespace(opts: &Options, dir: &str) -> Result<String> {
    Ok(match &opts.read_cache_namespace {
        Some(name) => format!("name:{name}"),
        None => format!("path:{}", std::fs::canonicalize(dir)?.display()),
    })
}

struct WorkerReceivers {
    flush: Receiver<FlushJob>,
    compact: Receiver<Arc<ColumnFamily>>,
}

fn build_tier_registry(
    opts: &Options,
    dir: &str,
    file_cache: Arc<FileCache>,
    local_cache: Option<&Arc<crate::local_cache::DiskCache>>,
) -> Result<Arc<crate::storage::TierRegistry>> {
    // Computed once, only if some tier will use it: it reads the LOCK file,
    // which `DB::open` has created by now.
    let mut cache_ns: Option<String> = None;
    // The default tier permits mmap when built; named local tiers honor their
    // flag so a slow mount can force positioned reads. "ssd" aliases default.
    let default = crate::storage::LocalStorage::new(file_cache.clone(), true);
    let mut extra: Vec<(String, String, Arc<dyn crate::storage::Storage>)> = Vec::new();
    for tier in &opts.tiers {
        if tier.name == "ssd" {
            continue;
        }
        let storage: Arc<dyn crate::storage::Storage> = match &tier.backend {
            crate::config::TierBackend::Local => {
                crate::storage::LocalStorage::new(file_cache.clone(), tier.supports_mmap)
            }
            #[cfg(feature = "s3")]
            crate::config::TierBackend::S3(config) => crate::storage_s3::S3Storage::new(config)?,
            // The embedder owns the construction and wrapping of custom stores.
            crate::config::TierBackend::Custom(storage) => storage.clone(),
        };
        // Remote tiers (anything but a plain local directory) read through
        // the local disk cache when one is configured (P8).
        let storage = match (local_cache, &tier.backend) {
            (Some(cache), backend) if !matches!(backend, crate::config::TierBackend::Local) => {
                let ns = match &cache_ns {
                    Some(ns) => ns.clone(),
                    None => {
                        let ns = crate::local_cache::namespace_for(
                            opts.read_cache_namespace.as_deref(),
                            dir,
                        )?;
                        cache_ns = Some(ns.clone());
                        ns
                    }
                };
                crate::local_cache::CachedStorage::new(storage, cache.clone(), ns)
            }
            _ => storage,
        };
        extra.push((tier.name.clone(), tier.root.clone(), storage));
    }
    Ok(Arc::new(crate::storage::TierRegistry::new(
        dir.to_owned(),
        default,
        extra,
    )?))
}

fn requested_wal_layout(opts: &Options) -> WalLayout {
    if opts.unified_memtable {
        WalLayout::Unified
    } else {
        WalLayout::PerColumnFamily
    }
}

fn validate_wal_layout(manifest: &Manifest, requested: WalLayout) -> Result<()> {
    if manifest.cfs.is_empty() || manifest.wal_layout == requested {
        return Ok(());
    }
    Err(OndaError::InvalidArgs(format!(
        "WAL layout mismatch: database is {:?}, requested {:?}",
        manifest.wal_layout, requested
    )))
}

fn build_db_inner(
    opts: &Options,
    dir: String,
    manifest: &Manifest,
    requested_layout: WalLayout,
    lock_file: DirLock,
    resources: OpenResources,
    format: crate::format::FormatProfile,
) -> Result<(Arc<DbInner>, WorkerReceivers)> {
    let OpenResources {
        tiers,
        block_cache,
        tables,
        read_lease,
        local_cache,
        flush_tx,
        flush_rx,
        compact_tx,
        compact_rx,
        poison,
        wal_syncs,
        closing,
        stop,
        pending_flush,
    } = resources;
    // A writable database with the capability keeps its log open for append,
    // positioned past the last complete record recovery accepted; a read-only
    // one replays the log and never writes to it (2.2 recovery rule r8).
    //
    // `None` here with the capability set is the legal transition state: the
    // enable persisted the snapshot but crashed before the log's rename. It
    // heals on the next persist, which is a snapshot compaction and creates
    // one; until then `catalog_txn` takes its pre-capability path, which is
    // still correct — it just rewrites the whole manifest.
    let edit_log = if opts.read_only || manifest.caps & crate::format::CAP_MANIFEST_EDITS == 0 {
        None
    } else {
        crate::manifest_edit::open_log_for_append(&dir)?
    };
    let snapshot_bytes = std::fs::metadata(manifest_path(&dir))
        .map(|md| md.len())
        .unwrap_or(0);
    let (unified, unified_max_seq, recovered_prepares) = open_unified_store(
        opts,
        &dir,
        &flush_tx,
        &pending_flush,
        &closing,
        &poison,
        &wal_syncs,
        format,
        manifest,
    )?;
    // Built once and shared: `None` unless background IO is limited, so the
    // default configuration costs one nil check at each charge point.
    let io_limiter = crate::ioctrl::limiter_for(
        opts.background_io_bytes_per_second,
        opts.background_io_burst_bytes,
        opts.io_limiter.clone(),
    );
    // One `Arc` each, shared with `DbInner` below: a flush stamping a table and
    // `enable_capability` flipping the bit must be looking at the same words.
    let caps: Arc<AtomicU64> = Arc::new(AtomicU64::new(manifest.caps));
    let clock = Arc::new(crate::util::Clock::new());
    // One index for the whole database, shared with every column family so
    // per-family stats can report its size (1.2).
    let span_index = Arc::new(crate::span_index::SpanIndex::new(opts.span_index_capacity));
    let ctx = Arc::new(CfCtx {
        tiers,
        bc: block_cache,
        range_fragment_registry: Arc::new(crate::range_tombstone::FragmentRegistry::default()),
        io_limiter: io_limiter.clone(),
        tables,
        shared_reads: read_lease.is_some(),
        flush_tx,
        compact_tx,
        closing: closing.clone(),
        read_only: opts.read_only,
        pending_flush: pending_flush.clone(),
        unified: unified.clone(),
        poison: poison.clone(),
        wal_syncs: wal_syncs.clone(),
        wal_write_buffer_size: opts.wal_write_buffer_size,
        sst_sync_follows_wal: opts.sst_sync_follows_wal,
        unified_sync_mode: opts.unified_memtable_sync_mode,
        table_syncs: Arc::default(),
        one_wal_stream: opts.managed_mode,
        block_reads: Arc::new(crate::util::Semaphore::new(opts.max_concurrent_block_reads)),
        caps: caps.clone(),
        clock: clock.clone(),
        read_profile: Arc::default(),
        span_index: span_index.clone(),
        format,
        table_open_tail_bytes: opts.table_open_tail_bytes,
        table_open: Arc::default(),
        shared_tail_hints: read_lease.as_ref().map(|l| l.resources()),
    });
    let inner = Arc::new(DbInner {
        opts: opts.clone(),
        io_limiter,
        dir,
        instance_id: NEXT_DB_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
        cfs: RwLock::new(HashMap::new()),
        cf_by_id: RwLock::new(HashMap::new()),
        ctx,
        unified,
        next_seq: AtomicU64::new(manifest.global_seq + 1),
        visible: AtomicU64::new(manifest.global_seq),
        publish: Mutex::new(PublishState {
            cursor: manifest.global_seq + 1,
            completed: HashMap::new(),
        }),
        snapshots: Mutex::new(BTreeMap::new()),
        // 1, not 0: 0 names "no owner" in the lock table.
        txn_ids: AtomicU64::new(1),
        txn_locks: crate::txn_lock::LockTable::new(),
        commit_mu: Mutex::new(()),
        commit_queue: Default::default(),
        span_index: span_index.clone(),
        prepared: Mutex::new(crate::prepared::PreparedRegistry::new(
            opts.max_prepared_bytes,
        )),
        prepared_live: AtomicUsize::new(0),
        prepare_durable_hook: Mutex::new(None),
        wal_gens: Mutex::new(crate::prepared::WalGenState::default()),
        wal_floor: AtomicU64::new(manifest.wal_floor),
        next_file_id: AtomicU64::new(manifest.next_file_id.max(1)),
        closing,
        stop,
        pending_flush,
        mover_running: AtomicBool::new(false),
        span_permits: SpanPermits::new(match opts.max_subcompaction_workers {
            0 => opts.num_compaction_threads.max(1),
            n => n,
        }),
        periodic_running: AtomicBool::new(false),
        periodic_check: AtomicU64::new(PERIODIC_DISABLED),
        manifest_mu: Mutex::new(()),
        cf_lifecycle_mu: Mutex::new(()),
        wal_layout: Mutex::new(requested_layout),
        edit_log: Mutex::new(EditLogState {
            generation: manifest.generation,
            applied_through: manifest.applied_through,
            next_edit_id: manifest.next_edit_id,
            log: edit_log,
            snapshot_bytes,
            catalog_global_seq: manifest.global_seq,
        }),
        instance_nonce: Mutex::new(manifest.instance_nonce),
        // A capability recorded in the manifest is already durable, so both
        // words start from it: a reopen after a crash between persist and flip
        // simply sees an enabled database.
        caps,
        caps_durable: AtomicU64::new(manifest.caps),
        enable_mu: Mutex::new(()),
        manifest_persists: AtomicU64::new(0),
        file_deletion: FileDeletionState::new(opts),
        move_claims: Arc::new(MoveClaims::default()),
        workers: Mutex::new(Vec::new()),
        lock_file: Mutex::new(Some(lock_file)),
        format_upgrade: Mutex::new(None),
        // The catalog's word, whichever engine wrote it: a managed wavesdb
        // directory, which is only ever opened read-only, is a managed
        // read-only database (`managed::check_open`).
        managed: crate::managed::ManagedState::new(
            manifest.caps & crate::format::CAP_MANAGED_MODE != 0,
            manifest.discard_seq,
            manifest.last_managed_commit,
        ),
        read_lease: Mutex::new(read_lease),
        local_cache,
        handles: Arc::new(AtomicUsize::new(1)),
        poison,
        clock,
        wal_syncs,
        parts_in_flight: AtomicU64::new(0),
    });
    inner.observe_seq(unified_max_seq);
    // Pass 2 of prepared-state recovery (3.2), here because this is the first
    // point at which `DbInner` exists — so `observe_seq` and the unified
    // memtable are both callable — and still before any worker is spawned or
    // `DB::open` returns. It invokes no application code.
    #[cfg(feature = "waves08")]
    let (waves_prepares, recovered_prepares) = {
        let mut r = recovered_prepares;
        (r.waves08.take(), r)
    };
    // The column families are not loaded yet, so a recovered span's order
    // comes from the catalog. `preflight_catalog_names` has already refused an
    // open whose catalog names a comparator this process cannot resolve, so
    // the byte-wise fallback is reached only for a family the catalog does not
    // hold: it orders nothing there, and keeping the claim under some order is
    // better than dropping a reservation the log says is held.
    let span_order = |cf_id: u64| -> ComparatorRef {
        manifest
            .cfs
            .iter()
            .find(|cf| cf.effective_unified_id() == cf_id)
            .and_then(|cf| ColumnFamilyConfig::decode(&cf.config).ok())
            .and_then(|config| resolve_comparator(&config.comparator_name, &opts.comparators))
            .unwrap_or_else(crate::comparator::default_comparator)
    };
    inner.resolve_recovered_prepares(recovered_prepares, &span_order)?;
    #[cfg(feature = "waves08")]
    if let Some(prepares) = waves_prepares {
        inner.install_waves08_prepares(prepares, manifest)?;
    }
    Ok((
        inner,
        WorkerReceivers {
            flush: flush_rx,
            compact: compact_rx,
        },
    ))
}

/// Steps 3 and 4 of `commit_prepared`: the durable decision, then the
/// memtable-only apply. Returns the outcome and the generation the decision
/// landed in.
///
/// Split out so the caller reads like `Txn::commit` does — compute the result
/// into a local, publish the reserved range unconditionally, *then* return the
/// error. Every early return in here is a return the caller must still publish
/// behind, which is exactly why they are not returns in the caller.
fn commit_prepared_durably(
    unified: &crate::unified::UnifiedStore,
    slot: &crate::unified::WriterSlot<'_>,
    entry: &crate::prepared::PreparedEntry,
    id: &[u8; 16],
    start: u64,
    n: u64,
) -> (Result<()>, u64) {
    // In the entry's order, which is the prepare frame's: record `i` installs
    // at `start + i`, a range delete (key = start, value = end) as a range
    // tombstone at its own sequence among the point writes.
    let items: Vec<(u64, crate::wal::RecordRef<'_>)> = entry
        .records()
        .enumerate()
        .map(|(ordinal, (cf_id, key, value, w))| {
            (
                cf_id,
                crate::wal::RecordRef {
                    key,
                    value,
                    seq: ordinal as u64, // the ordinal; installed at `start + ordinal`
                    ttl: w.ttl,
                    kind: w.kind,
                },
            )
        })
        .collect();
    // NOT `UnifiedStore::apply`: that writes the WAL as well, and a second full
    // copy of the writeset would leave recovery reconciling a decision against
    // an ordinary frame. The decision is this batch's durable record, and it
    // shares one writer slot with the memtable insert, so both land in one
    // generation (the replay floor's premise; see `UnifiedStore::decide_in`). The
    // handle is synced directly, per phase rule 2: a frame written just before
    // a rotation cannot be synced through the store's `sync_wal`.
    unified.decide_in(slot, id, Some((start, n)), &items)
}

/// Deliver commit hooks for a prepared commit, rebuilding the `CommitOp` values
/// from the registry's records for the column families that installed one.
fn run_prepared_hooks(
    db: &Arc<DbInner>,
    entry: &crate::prepared::PreparedEntry,
    commit_seq: u64,
) {
    let mut groups: HashMap<u64, (Arc<ColumnFamily>, Vec<crate::column_family::CommitOp>)> =
        HashMap::new();
    for (cf_id, key, value, w) in entry.records() {
        // As `Txn::commit` has it: a hook describes point writes (`CommitOp`
        // is one key and one value), so a range delete is not surfaced rather
        // than given a shape a hook could misread as a put of its start key.
        if w.is_range() {
            continue;
        }
        let slot = match groups.entry(cf_id) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let Some(cf) = db.cf_by_id.read().get(&cf_id).cloned() else {
                    continue; // the family was dropped; nothing to notify
                };
                if !cf.has_commit_hook() {
                    continue;
                }
                e.insert((cf, Vec::new()))
            }
        };
        slot.1.push(crate::column_family::CommitOp {
            key: key.to_vec(),
            value: value.to_vec(),
            tombstone: w.kind == crate::format::KIND_DELETE
                || w.kind == crate::format::KIND_SINGLE_DELETE,
            ttl: w.ttl,
        });
    }
    for (cf, ops) in groups.values() {
        cf.run_commit_hook(commit_seq, ops);
    }
}

/// One record of a recovered prepare frame as everything past the WAL holds
/// it: its family, its user key, and its value slot — a range delete's
/// exclusive end bound with the cf-id prefix stripped (the frame spells it
/// behind the start's prefix), any other record's value as it is.
///
/// **Total, or an error.** The decoder guarantees both prefixes
/// (`wal::decode_control_frame`), and a record that lacks one is refused here
/// again rather than skipped: the decision counts its block over every record
/// of the frame, so skipping one would shift the sequence of each record
/// after it — in one installer and not the other, when only one of them
/// counted over the kept records.
fn recovered_record(r: &crate::wal::Record) -> Result<(u64, &[u8], &[u8])> {
    let unprefixed = |what: &str, len: usize| {
        OndaError::Corruption(format!(
            "wal: a prepared record's {what} of {len} bytes has no family prefix"
        ))
    };
    let Some((prefix, user_key)) = r.key.split_first_chunk::<8>() else {
        return Err(unprefixed("key", r.key.len()));
    };
    let value = if r.kind == crate::format::KIND_RANGE_DELETE {
        match r.value.split_first_chunk::<8>() {
            Some((end_prefix, end)) if end_prefix == prefix => end,
            _ => return Err(unprefixed("range end", r.value.len())),
        }
    } else {
        &r.value[..]
    };
    Ok((u64::from_be_bytes(*prefix), user_key, value))
}

/// Rebuild a registry entry from a recovered prepare frame.
///
/// The arena is rebuilt with the cf-id prefix **stripped**, so a recovered
/// entry and a live one have exactly the same shape and every downstream path
/// — resolve, apply, `list_prepared`, the reservation check — sees one type.
fn recovered_entry(
    p: &crate::prepared::RecoveredPrepare,
    now: i64,
) -> Result<crate::prepared::PreparedEntry> {
    let mut buf = Vec::new();
    let mut writes = Vec::with_capacity(p.records.len());
    // One write per record, in the frame's order: `commit_prepared` installs
    // write `i` at the decision's first sequence `+ i`.
    for r in &p.records {
        let (cf_id, key, value) = recovered_record(r)?;
        let koff = buf.len();
        buf.extend_from_slice(key);
        let voff = buf.len();
        buf.extend_from_slice(value);
        writes.push(crate::prepared::PreparedWrite {
            cf_id,
            key: (koff, key.len()),
            value: (voff, value.len()),
            ttl: r.ttl,
            kind: r.kind,
        });
    }
    // The families the RECORDS name, as a live prepare's list is built. The
    // frame's own list is not carried over: nothing ties it to the record
    // prefixes (neither engine's decoder checks one against the other), and
    // `list_prepared` should say what the prepare will write.
    let mut cf_ids: Vec<u64> = writes.iter().map(|w| w.cf_id).collect();
    cf_ids.sort_unstable();
    cf_ids.dedup();
    Ok(crate::prepared::PreparedEntry {
        id: p.id,
        cf_ids,
        bytes: prepared_bytes(buf.len(), writes.len()),
        buf,
        writes,
        // The prepare's own timestamp is not durable, so a recovered prepare's
        // age restarts at the open. Stating it here is the honest option:
        // inventing a persisted clock would make `age` look authoritative
        // across restarts when it cannot be.
        prepared_at: now,
        prepare_gen: p.gen,
    })
}

/// Bytes one prepare charges against `max_prepared_bytes`: its arena plus
/// per-write bookkeeping.
pub(crate) fn prepared_bytes(arena: usize, writes: usize) -> usize {
    arena + writes * std::mem::size_of::<crate::prepared::PreparedWrite>()
}

#[allow(clippy::too_many_arguments)]
fn open_unified_store(
    opts: &Options,
    dir: &str,
    flush_tx: &Sender<FlushJob>,
    pending_flush: &Arc<AtomicUsize>,
    closing: &Arc<AtomicBool>,
    poison: &Arc<crate::util::Poison>,
    wal_syncs: &Arc<AtomicU64>,
    format: crate::format::FormatProfile,
    manifest: &Manifest,
) -> Result<(
    Option<Arc<crate::unified::UnifiedStore>>,
    u64,
    crate::prepared::RecoveredPrepares,
)> {
    if !opts.unified_memtable {
        return Ok((None, 0, crate::prepared::RecoveredPrepares::default()));
    }
    // Every catalogued family's comparator, by the id its WAL keys carry. The
    // store replays the WAL as it opens, ahead of `recover_column_families`,
    // and a replayed range delete is an interval of its family's order: the
    // comparators have to be there first. `preflight_catalog_names` already
    // resolved each of these names.
    let families = crate::range_tombstone::FamilyComparators::default();
    for persisted in &manifest.cfs {
        let config = ColumnFamilyConfig::decode(&persisted.config)?;
        families.set(
            persisted.effective_unified_id(),
            comparator_for(opts, &persisted.name, &config.comparator_name)?,
        );
    }
    let (store, max_seq, recovered) = crate::unified::UnifiedStore::open(
        dir,
        opts,
        flush_tx.clone(),
        pending_flush.clone(),
        closing.clone(),
        poison.clone(),
        wal_syncs.clone(),
        format,
        manifest.caps,
        manifest.wal_floor,
        Arc::new(families),
    )?;
    Ok((Some(store), max_seq, recovered))
}

fn recover_column_families(
    inner: &Arc<DbInner>,
    manifest: &Manifest,
    opts: &Options,
) -> Result<()> {
    for persisted in &manifest.cfs {
        let mut config = ColumnFamilyConfig::decode(&persisted.config)?;
        let comparator = comparator_for(opts, &persisted.name, &config.comparator_name)?;
        resolve_partition_scheme(&mut config, opts, &persisted.name)?;
        resolve_merge_operator(&mut config, opts, &persisted.name)?;
        let (cf, max_seq) = ColumnFamily::load(
            inner.ctx.clone(),
            persisted.name.clone(),
            persisted.effective_unified_id(),
            inner.cf_dir(&persisted.name),
            config,
            comparator,
            &persisted.sstables,
        )?;
        inner.observe_seq(max_seq);
        inner.note_periodic_cf(&cf);
        inner.cf_by_id.write().insert(cf.id(), cf.clone());
        inner.cfs.write().insert(persisted.name.clone(), cf);
    }
    Ok(())
}

/// Resolve every name the catalog stores (comparator, merge operator, derived
/// partitioner) against `opts`, changing nothing, so an open that cannot
/// resolve one refuses **before it writes anything**. `build_db_inner` creates
/// the next unified WAL generation, and `recover_column_families`, which
/// resolves the same names for real, runs after it; without this a refused
/// open left an empty WAL generation behind.
fn preflight_catalog_names(manifest: &Manifest, opts: &Options) -> Result<()> {
    for persisted in &manifest.cfs {
        let mut config = ColumnFamilyConfig::decode(&persisted.config)?;
        comparator_for(opts, &persisted.name, &config.comparator_name)?;
        resolve_partition_scheme(&mut config, opts, &persisted.name)?;
        resolve_merge_operator(&mut config, opts, &persisted.name)?;
    }
    Ok(())
}

/// Reject an `Options::comparators` registry that could make a name ambiguous:
/// an empty name, a built-in's name (the built-in would silently win), or two
/// comparators with one name (the engine would pick one and read a family's
/// whole history in it). Checked at open, like [`check_merge_fn_names`], so a
/// bad registry is refused even before any family names it.
fn check_comparator_names(opts: &Options) -> Result<()> {
    for (i, c) in opts.comparators.iter().enumerate() {
        let name = c.name();
        if name.is_empty() {
            return Err(OndaError::InvalidArgs(
                "Options::comparators registers a comparator with an empty name".into(),
            ));
        }
        if comparator_by_name(name).is_some() {
            return Err(OndaError::InvalidArgs(format!(
                "Options::comparators registers {name:?}, which is a built-in comparator's name"
            )));
        }
        if opts.comparators[..i].iter().any(|b| b.name() == name) {
            return Err(OndaError::InvalidArgs(format!(
                "Options::comparators registers two comparators named {name:?}"
            )));
        }
    }
    Ok(())
}

/// The comparator for column family `cf_name`, from its stored or requested
/// `name`: a built-in, or one registered in `Options::comparators`. Anything
/// else is `InvalidArgs`, never a fallback to `memcmp`, which would read the
/// family in an order it was not written in (yolodb-format divergence T1).
pub(crate) fn comparator_for(opts: &Options, cf_name: &str, name: &str) -> Result<ComparatorRef> {
    resolve_comparator(name, &opts.comparators).ok_or_else(|| {
        OndaError::InvalidArgs(format!(
            "column family {cf_name:?} names comparator {name:?}, which is not a built-in \
             and not registered in `Options::comparators`"
        ))
    })
}

/// Reject an `Options::merge_fns` list holding two operators with the same
/// [`MergeOperator::name`](crate::MergeOperator::name).
///
/// At open, not at first use: the engine would otherwise resolve a stored name
/// to whichever of the two came first in the vector and fold that family's
/// whole history with it, silently and non-reproducibly. The check is over the
/// registry alone, so a duplicate is refused even when no column family names
/// it yet — the ambiguity is the caller's bug either way.
fn check_merge_fn_names(opts: &Options) -> Result<()> {
    for (i, a) in opts.merge_fns.iter().enumerate() {
        if opts.merge_fns[..i].iter().any(|b| b.name() == a.name()) {
            return Err(OndaError::InvalidArgs(format!(
                "Options::merge_fns registers two merge operators named {:?}",
                a.name()
            )));
        }
    }
    Ok(())
}

/// The capability bits a family config's value-file extras need (0.24, row
/// V2): tag 36 non-zero takes
/// [`CAP_VLOG_DICTIONARIES`](crate::format::CAP_VLOG_DICTIONARIES), tag 38
/// non-zero [`CAP_VLOG_GROUPS_PER_TABLE`](crate::format::CAP_VLOG_GROUPS_PER_TABLE).
fn vlog_extras_caps(config: &ColumnFamilyConfig) -> u64 {
    let mut bits = 0;
    if config.vlog_dictionary_bytes > 0 {
        bits |= crate::format::CAP_VLOG_DICTIONARIES;
    }
    if config.vlog_group_bytes > 0 {
        bits |= crate::format::CAP_VLOG_GROUPS_PER_TABLE;
    }
    bits
}

/// Exchange a column family's stored merge-operator *name* for the
/// implementation registered in [`Options::merge_fns`](crate::Options::merge_fns).
///
/// The mirror of [`resolve_partition_scheme`], and for the same reason: the
/// manifest can only carry a name. The rules, in order:
///
/// 1. No stored name — nothing to resolve.
/// 2. A stored name with no registered implementation is
///    [`OndaError::InvalidArgs`], never a silent fallback to "no operator":
///    every operand already on disk would then read back as its own raw bytes,
///    which is a wrong answer rather than a missing one.
/// 3. Two registrations of one name are refused earlier, by
///    [`check_merge_fn_names`] at open.
/// 4. **The stored name wins.** This function is only ever handed the config
///    decoded from the manifest, and `create_column_family` on an existing
///    family returns `Exists`, so a caller has no path to rename a family's
///    operator — folding operands with a different operator than wrote them is
///    unreachable through the API.
fn resolve_merge_operator(
    config: &mut ColumnFamilyConfig,
    opts: &Options,
    cf_name: &str,
) -> Result<()> {
    let Some(name) = config.merge_operator_name.clone() else {
        config.merge_operator = None;
        return Ok(());
    };
    let found = opts
        .merge_fns
        .iter()
        .find(|operator| operator.name() == name)
        .cloned()
        .ok_or_else(|| {
            OndaError::InvalidArgs(format!(
                "column family {cf_name:?} was written with merge operator {name:?}, \
                 which is not registered in `Options::merge_fns`"
            ))
        })?;
    config.merge_operator = Some(found);
    Ok(())
}

fn resolve_partition_scheme(
    config: &mut ColumnFamilyConfig,
    opts: &Options,
    cf_name: &str,
) -> Result<()> {
    let crate::config::PartitionScheme::Unresolved(name) = &config.partition_scheme else {
        return Ok(());
    };
    // Silently reverting to rules would cut all future parts on different
    // boundaries, with corruption surfacing only much later during movement.
    let found = opts
        .partition_fns
        .iter()
        .find(|partitioner| partitioner.scheme_name() == name)
        .cloned()
        .ok_or_else(|| {
            OndaError::InvalidArgs(format!(
                "column family {cf_name:?} was written with derived partition scheme {name:?}, \
                 which is not registered in Options::partition_fns"
            ))
        })?;
    config.partition_scheme = crate::config::PartitionScheme::Derived(found);
    Ok(())
}

fn finish_open(
    inner: &Arc<DbInner>,
    manifest: &Manifest,
    receivers: WorkerReceivers,
    overlaps: OverlapCheck,
) -> Result<()> {
    if inner.opts.read_only {
        // A level >= 1 whose spans meet would be read wrong (a point read
        // consults the table to a key's left for covering fragments), and a
        // read-only open may not repair it: refuse it instead.
        return match overlaps {
            OverlapCheck::Refuse => refuse_overlapping_levels(inner),
            OverlapCheck::Defer => Ok(()),
        };
    }
    ensure_instance_nonce(inner)?;
    ensure_wal_floor(inner)?;
    // The sweep must run after recovery and before workers, so no move races
    // the manifest-as-source-of-truth cleanup.
    sweep_move_orphans(inner, manifest);
    resolve_clear_journals(inner)?;
    // Before any read or write is served and before a worker could compact.
    repair_overlapping_levels(inner)?;
    spawn_workers(inner, receivers.flush, receivers.compact);
    Ok(())
}

/// What a read-only open does with a level >= 1 whose tables' spans overlap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OverlapCheck {
    /// Refuse it as `Corruption`: a reader may not misread it.
    Refuse,
    /// Open it anyway. Only the format upgrade's own read-only opens (its
    /// 0.9 source and the rebuild it verifies) do: they read the directory
    /// to transcode it one for one, and the read-write open after the swap
    /// repairs the level before it serves anything.
    #[cfg_attr(not(feature = "legacy-onda"), allow(dead_code))]
    Defer,
}

/// Refuse a directory one of whose families has a level >= 1 whose tables'
/// spans meet (`compaction::overlapping_runs`): yoloDB epoch 1 requires every
/// level >= 1 to be span-disjoint, and a read-only open cannot repair it.
fn refuse_overlapping_levels(inner: &Arc<DbInner>) -> Result<()> {
    let cfs: Vec<Arc<ColumnFamily>> = inner.cfs.read().values().cloned().collect();
    for cf in &cfs {
        if let Some(message) = crate::compaction::describe_overlapping_level(cf) {
            let remedy = match inner.ctx.format {
                crate::format::FormatProfile::Epoch1 => "a read-write open repairs it",
                #[cfg(feature = "legacy-onda")]
                crate::format::FormatProfile::Onda09 => {
                    "upgrade it (a read-write open, or `yolodb upgrade`) to repair it"
                }
                #[cfg(feature = "waves08")]
                crate::format::FormatProfile::Waves08 => {
                    "ondaDB opens a wavesdb directory read-only only, so wavesdb must repair it 
                     (a read-write open by wavesdb 0.24 or later)"
                }
            };
            return Err(OndaError::Corruption(format!("{message}; {remedy}")));
        }
    }
    Ok(())
}

/// Finish or undo each clear a crash interrupted (`clear_journal::resolve`):
/// a family's `detached.clearing-<witness>` goes when the catalog no longer
/// holds the witness (the clear's edit removed it) and becomes `detached`
/// again otherwise. Before anything is served, so no detach meets a journal.
fn resolve_clear_journals(inner: &Arc<DbInner>) -> Result<()> {
    let cfs: Vec<Arc<ColumnFamily>> = inner.cfs.read().values().cloned().collect();
    for cf in &cfs {
        let tables: std::collections::HashSet<u64> =
            cf.snapshot_ssts().iter().map(|meta| meta.id).collect();
        crate::clear_journal::resolve(std::path::Path::new(cf.dir()), cf.id(), |id| {
            tables.contains(&id)
        })?;
    }
    Ok(())
}

/// Repair every family's span-overlapping levels
/// ([`crate::compaction::repair_overlapping_levels`]) at a read-write open.
fn repair_overlapping_levels(inner: &Arc<DbInner>) -> Result<()> {
    let cfs: Vec<Arc<ColumnFamily>> = inner.cfs.read().values().cloned().collect();
    for cf in &cfs {
        crate::compaction::repair_overlapping_levels(inner, cf)?;
    }
    Ok(())
}

/// A database that took `CAP_TXN_DECISIONS` before the replay floor existed
/// takes `CAP_WAL_FLOOR` now, before this open's first flush, so that flush
/// already records a floor. Until then its pinned generations replay whole, as
/// they always did; recovery warned if that may have mattered.
fn ensure_wal_floor(inner: &Arc<DbInner>) -> Result<()> {
    let caps = inner.caps();
    if caps & crate::format::CAP_TXN_DECISIONS == 0 || caps & crate::format::CAP_WAL_FLOOR != 0 {
        return Ok(());
    }
    inner.enable_capability(crate::format::CAP_WAL_FLOOR)
}

fn ensure_instance_nonce(inner: &Arc<DbInner>) -> Result<()> {
    let has_shared = inner.opts.tiers.iter().any(|tier| tier.shared);
    if !has_shared || inner.instance_nonce.lock().is_some() {
        return Ok(());
    }
    // One `SetNonce` edit, durable before the nonce is installed: object names
    // embed it, so a crash must never leave objects named after a nonce a
    // reopen would re-mint differently.
    let nonce = mint_instance_nonce(&inner.dir);
    let edit = VersionEdit::new(vec![crate::manifest_edit::Op::SetNonce(nonce)]);
    inner.catalog_txn(edit, |p| inner.publish_instance_nonce(nonce, p))
}

impl DB {
    /// Open (creating if needed) the database at `opts.path`.
    ///
    /// An ondaDB **0.9.x** directory is upgraded to yoloDB format epoch 1
    /// first, unless [`Options::format_upgrade`] says otherwise; see
    /// [`crate::upgrade`]. A format upgrade interrupted by a crash is completed
    /// or rolled back here before anything else is read.
    pub fn open(opts: Options) -> Result<DB> {
        crate::upgrade::open_observed(opts, &crate::upgrade::NoObserver)
    }

    /// What the open that produced this handle did to upgrade an ondaDB 0.9
    /// directory to yoloDB format epoch 1 — sizes, duration, the backup's path
    /// — or `None` if the directory was already in epoch 1.
    pub fn last_format_upgrade(&self) -> Option<crate::upgrade::UpgradeReport> {
        self.inner.format_upgrade.lock().clone()
    }

    /// The discard floor of a managed-sequence database, or `None` for a
    /// database that allocates its own sequences.
    ///
    /// History below the floor may already have been reclaimed, and a read
    /// that names a sequence below it is refused
    /// ([`HistoryDiscarded`](OndaError::HistoryDiscarded)). `Some(0)` is a
    /// managed database that has never discarded anything. Raised with
    /// [`set_discard_seq`](Self::set_discard_seq).
    ///
    /// A managed **wavesdb** database opened read-only is a managed
    /// database too: it reports its floor here, and reads at a sequence
    /// ([`get_at_seq`](Self::get_at_seq), [`snapshot_at`](Self::snapshot_at),
    /// [`begin_at`](Self::begin_at)) are answered from the floor up.
    pub fn discard_seq(&self) -> Option<u64> {
        self.inner
            .managed()
            .then(|| self.inner.managed.discard_seq())
    }

    /// The epoch-1 open: everything [`open`](Self::open) does once the
    /// directory is known not to be a 0.9 one.
    pub(crate) fn open_epoch1(opts: Options) -> Result<DB> {
        if opts.path.is_empty() {
            return Err(OndaError::InvalidArgs("empty path".into()));
        }
        check_merge_fn_names(&opts)?;
        // Shared read resources assume immutable tables: a writer would flush,
        // compact and delete files other databases' cached readers may hold.
        if opts.read_resources.is_some() && !opts.read_only {
            return Err(OndaError::InvalidArgs(
                "Options::read_resources requires Options::read_only".into(),
            ));
        }
        if opts.migrate_to_unified {
            if opts.managed_mode {
                // The migration is an open, a flush and a reopen of its own;
                // a managed database is created in the layout it keeps.
                return Err(OndaError::InvalidArgs(
                    "Options::managed_mode cannot be combined with migrate_to_unified".into(),
                ));
            }
            if !opts.unified_memtable {
                return Err(OndaError::InvalidArgs(
                    "migrate_to_unified requires unified_memtable".into(),
                ));
            }
            if opts.read_only {
                return Err(OndaError::InvalidArgs(
                    "cannot migrate WAL layout in read-only mode".into(),
                ));
            }
            Self::migrate_to_unified(&opts)?;
        }
        Self::open_impl(opts)
    }

    /// Open without running layout migration. Kept separate so migration can
    /// recover and flush the legacy layout under the ordinary DB invariants.
    fn open_impl(opts: Options) -> Result<DB> {
        Self::open_with_format(opts, crate::format::FormatProfile::Epoch1, None, OverlapCheck::Refuse)
    }

    /// Open a database whose files are in format family `format`.
    ///
    /// Anything but [`FormatProfile::Epoch1`](crate::format::FormatProfile)
    /// is a 0.9 directory read through `legacy_onda` or a wavesdb one read
    /// through `waves08`, and only ever read-only: this binary writes neither
    /// format, so a writable open of one would produce a directory that is
    /// neither engine's.
    ///
    /// `lock` is a `<dir>/LOCK` handle the caller already holds (the format
    /// upgrade, which must not drop its exclusive lock between building a
    /// directory and opening it); `None` acquires it here as usual.
    pub(crate) fn open_with_format(
        opts: Options,
        format: crate::format::FormatProfile,
        lock: Option<DirLock>,
        overlaps: OverlapCheck,
    ) -> Result<DB> {
        if format != crate::format::FormatProfile::Epoch1 && !opts.read_only {
            return Err(OndaError::InvalidArgs(
                "a 0.9 or wavesdb database can only be opened read-only".into(),
            ));
        }
        // Before anything is created or read: every open path, the read-only
        // 0.9 one included, resolves family comparators against this registry.
        check_comparator_names(&opts)?;
        std::fs::create_dir_all(&opts.path)?;
        let dir = opts.path.clone();

        // Single-process guard: hold an advisory lock on <dir>/LOCK for the
        // lifetime of the DB. Read-write opens take it exclusive; read-only
        // opens take it shared so concurrent readers coexist but a writer is
        // excluded. The lock dies with the fd, so a crashed process never
        // leaves a stale lock behind.
        let lock_file = match lock {
            Some(f) => f,
            None => acquire_dir_lock(&dir, opts.read_only)?,
        };
        let resources = OpenResources::new(&opts, &dir)?;

        // A leftover MANIFEST.tmp / MANIFEST-EDITS.tmp is a crash artifact, not
        // state: it is removed before anything is loaded, and never read. A
        // read-only open leaves them alone — it writes nothing, not even an
        // unlink.
        if !opts.read_only {
            crate::manifest_edit::sweep_manifest_temp_files(&dir)?;
        }
        // The WAL layout is a durable database-wide choice once the catalog
        // contains a column family. Opening under the other layout would make
        // recovery consult one set of WALs while new commits write another.
        let manifest = match format {
            crate::format::FormatProfile::Epoch1 => crate::manifest_edit::recover_catalog(&dir)?,
            #[cfg(feature = "legacy-onda")]
            crate::format::FormatProfile::Onda09 => crate::legacy_onda::recover_catalog(&dir)?,
            #[cfg(feature = "waves08")]
            crate::format::FormatProfile::Waves08 => crate::waves08::recover_catalog(&dir)?.to_manifest()?,
        };
        let requested_layout = requested_wal_layout(&opts);
        validate_wal_layout(&manifest, requested_layout)?;
        preflight_catalog_names(&manifest, &opts)?;
        // The sequence mode is settled here too, from the catalog alone: a
        // mismatch refuses the open before a family is opened or a WAL frame
        // replayed.
        let managed_open = crate::managed::check_open(&manifest, &opts, format)?;
        let (inner, receivers) = build_db_inner(
            &opts,
            dir,
            &manifest,
            requested_layout,
            lock_file,
            resources,
            format,
        )?;
        recover_column_families(&inner, &manifest, &opts)?;
        // A managed catalog, this engine's or wavesdb's: observe its last
        // commit and refuse a floor above what was recovered.
        crate::managed::finish_open(&inner, &manifest, managed_open)?;
        finish_open(&inner, &manifest, receivers, overlaps)?;
        Ok(DB { inner })
    }

    /// Crash-safe per-CF → unified migration. Until the manifest flip, reopen
    /// sees the legacy layout and can repeat recovery+flush. After the flip,
    /// every recovered byte is already in an SSTable and the next ordinary
    /// open creates/replays the unified WAL before accepting writes.
    fn migrate_to_unified(opts: &Options) -> Result<()> {
        let manifest = Manifest::load(manifest_path(&opts.path))?;
        if manifest.cfs.is_empty() || manifest.wal_layout == WalLayout::Unified {
            return Ok(());
        }

        let mut legacy_opts = opts.clone();
        legacy_opts.unified_memtable = false;
        legacy_opts.migrate_to_unified = false;
        let db = Self::open_impl(legacy_opts)?;

        let cfs: Vec<Arc<ColumnFamily>> = db.inner.cfs.read().values().cloned().collect();
        for cf in &cfs {
            db.flush_memtable(cf)?;
        }
        db.inner.poison.check()?;

        let edit = VersionEdit::new(vec![crate::manifest_edit::Op::SetWalLayout(
            WalLayout::Unified,
        )]);
        db.inner
            .catalog_txn(edit, |p| db.inner.publish_wal_layout(WalLayout::Unified, p))?;
        db.close()
    }

    /// Create a new column family.
    pub fn create_column_family(
        &self,
        name: &str,
        config: ColumnFamilyConfig,
    ) -> Result<Arc<ColumnFamily>> {
        if name.is_empty() || name.len() > MAX_CF_NAME_LEN {
            return Err(OndaError::InvalidArgs("invalid column family name".into()));
        }
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        let cmp = comparator_for(&self.inner.opts, name, &config.comparator_name)?;
        config.validate().map_err(OndaError::InvalidArgs)?;
        let mut config = config;
        resolve_merge_operator(&mut config, &self.inner.opts, name)?;
        // Persist-before-use: the capability reaches the manifest before the
        // family that may write kind-4 records exists, so a binary too old to
        // fold operands refuses the database instead of reading them as values.
        if config.merge_operator_name.is_some() {
            self.inner
                .enable_capability(crate::format::CAPS_MERGE_WRITE)?;
        }
        // The same rule for the value-file extras (0.24, row V2): tag 36 or 38
        // non-zero takes its bit before the family that may write it exists.
        let extras = vlog_extras_caps(&config);
        if extras != 0 {
            self.inner.enable_capability(extras)?;
        }
        // `cf_lifecycle_mu`, not `cfs.write()`, is what makes a losing racer see
        // `Exists` now: the registry insert happens inside the transaction, and
        // holding the registry's write lock across `catalog_txn` would deadlock
        // against the snapshot the trigger may take (see the field's docs).
        let _lifecycle = self.inner.cf_lifecycle_mu.lock();
        if self.inner.cfs.read().contains_key(name) {
            return Err(OndaError::Exists(name.into()));
        }
        let unified_id = self.inner.choose_unified_id(name, &[]);
        let cf = ColumnFamily::create(
            self.inner.ctx.clone(),
            name.to_string(),
            self.inner.cf_dir(name),
            config,
            cmp,
            unified_id,
        )?;
        let mut ops = vec![crate::manifest_edit::Op::CreateCf {
            name: name.to_string(),
            config: cf.effective_config().encode(),
        }];
        ops.extend(unified_id_op(name, unified_id));
        let edit = VersionEdit::new(ops);
        // A failed transaction leaves the directory and its empty WAL behind,
        // referenced by no catalog — exactly what a crash between the old
        // create and its manifest persist left, and what the open-time sweep
        // already treats as an artifact.
        self.inner
            .catalog_txn(edit, |p| self.inner.register_cf(&cf, p))?;
        Ok(cf)
    }

    /// Create several column families in one shot, persisting the manifest
    /// **once** for the whole batch instead of once per family.
    ///
    /// This is semantically identical to calling [`create_column_family`] for
    /// each `(name, config)` in order — the returned handles are in input order
    /// — but avoids the per-family manifest fsync storm. The manifest is a full
    /// rebuild over every live CF, so a single persist after the batch records
    /// exactly what N sequential persists would have; on an SSD where each
    /// persist is a flush-to-medium (`F_FULLFSYNC` on macOS), collapsing 2N
    /// fsyncs (temp + directory per family) into 2 is the cold-boot win.
    ///
    /// The batch is atomic on its precondition: names are fully validated —
    /// including collisions against existing families and duplicates *within*
    /// the batch — before any filesystem work, so a conflicting batch creates
    /// nothing and never touches the manifest. (If a per-family filesystem
    /// create fails midway, already-created directories may linger exactly as a
    /// crash between single-CF create and manifest persist would leave them;
    /// they are unreferenced by the manifest and harmless.)
    ///
    /// Passing an empty slice is a no-op that returns an empty vector without
    /// persisting.
    pub fn create_column_families(
        &self,
        specs: &[(&str, ColumnFamilyConfig)],
    ) -> Result<Vec<Arc<ColumnFamily>>> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        if specs.is_empty() {
            return Ok(Vec::new());
        }
        // Validate every spec up front — name length, comparator, config, and
        // duplicates within the batch — so a bad batch fails before any
        // directory or WAL is created.
        let mut seen: HashMap<&str, ()> = HashMap::with_capacity(specs.len());
        for (name, config) in specs {
            if name.is_empty() || name.len() > MAX_CF_NAME_LEN {
                return Err(OndaError::InvalidArgs("invalid column family name".into()));
            }
            comparator_for(&self.inner.opts, name, &config.comparator_name)?;
            config.validate().map_err(OndaError::InvalidArgs)?;
            resolve_merge_operator(&mut config.clone(), &self.inner.opts, name)?;
            if seen.insert(name, ()).is_some() {
                return Err(OndaError::Exists((*name).into()));
            }
        }
        if specs
            .iter()
            .any(|(_, config)| config.merge_operator_name.is_some())
        {
            self.inner
                .enable_capability(crate::format::CAPS_MERGE_WRITE)?;
        }
        let extras = specs
            .iter()
            .fold(0, |bits, (_, config)| bits | vlog_extras_caps(config));
        if extras != 0 {
            self.inner.enable_capability(extras)?;
        }

        // Hold `cf_lifecycle_mu` across the whole batch: check every name is
        // free, then build and publish them together, so a concurrent creator
        // can neither observe a half-built batch nor collide with one. (Before
        // 2.2 this was the registry's own write lock; it cannot be, now that the
        // insert happens inside `catalog_txn` — see the field's docs.)
        let _lifecycle = self.inner.cf_lifecycle_mu.lock();
        {
            let cfs = self.inner.cfs.read();
            for (name, _) in specs {
                if cfs.contains_key(*name) {
                    return Err(OndaError::Exists((*name).into()));
                }
            }
        }
        let mut created = Vec::with_capacity(specs.len());
        let mut chosen: Vec<u64> = Vec::with_capacity(specs.len());
        for (name, config) in specs {
            let cmp = comparator_for(&self.inner.opts, name, &config.comparator_name)
                .expect("comparator validated above");
            let mut config = config.clone();
            resolve_merge_operator(&mut config, &self.inner.opts, name)?;
            // Distinct within the batch too: none is registered yet.
            let unified_id = self.inner.choose_unified_id(name, &chosen);
            chosen.push(unified_id);
            let cf = ColumnFamily::create(
                self.inner.ctx.clone(),
                (*name).to_string(),
                self.inner.cf_dir(name),
                config,
                cmp,
                unified_id,
            )?;
            created.push(cf);
        }
        // ONE edit for the entire batch: N `CreateCF` ops in one record, one
        // append, one fsync — the same collapse the batch always promised, now
        // measured in edit bytes rather than whole-catalog rewrites.
        let edit = VersionEdit::new(
            created
                .iter()
                .flat_map(|cf| {
                    std::iter::once(crate::manifest_edit::Op::CreateCf {
                        name: cf.name().to_string(),
                        config: cf.effective_config().encode(),
                    })
                    .chain(unified_id_op(cf.name(), cf.id()))
                })
                .collect(),
        );
        let publish = created.clone();
        self.inner.catalog_txn(edit, |p| {
            for cf in &publish {
                self.inner.register_cf(cf, p);
            }
        })?;
        Ok(created)
    }

    /// Look up a column family by name.
    pub fn get_column_family(&self, name: &str) -> Option<Arc<ColumnFamily>> {
        self.inner.cfs.read().get(name).cloned()
    }

    /// The effective durable configuration of the column family `name` — what a
    /// reopen would restore, including live-added partition rules. Lets callers
    /// verify durability-critical settings (e.g. that a WAL-backed CF really
    /// records [`SyncMode::Full`](crate::config::SyncMode)) instead of assuming
    /// the config they opened with.
    pub fn column_family_config(&self, name: &str) -> Result<crate::config::ColumnFamilyConfig> {
        let cf = self.get_column_family(name).ok_or(OndaError::NotFound)?;
        Ok(cf.config())
    }

    /// Change the alterable options of a live column family, durably, and
    /// return its resulting effective config.
    ///
    /// The fields of [`ColumnFamilyTuning`](crate::ColumnFamilyTuning) that
    /// are `Some` are overlaid on the family's effective config and the
    /// result is validated as a whole ([`ColumnFamilyConfig::validate`]);
    /// then one `SetCfConfig` catalog edit carries it, and only once that edit
    /// is durable do readers of the options see the new values. All fields of
    /// one call land together or not at all. Options that define the meaning
    /// of existing data (comparator, merge operator, partition scheme,
    /// compaction style, `klog_value_threshold`, `use_btree`, ...) are not
    /// alterable, and nothing already on disk is rewritten: write-side options
    /// apply to tables written after the call (force a rewrite with
    /// [`compact_range`](Self::compact_range) if one is wanted). A job already
    /// running — a compaction, a flush, an ingestion's writer — finishes on
    /// the values it read when it started. No new format capability is
    /// involved: every option already has its config tag.
    ///
    /// **Idempotent:** a call that changes nothing (every field `None` or
    /// equal to the current value) writes nothing and returns `Ok`, so it is
    /// cheap to reconcile on every open — see
    /// [`ColumnFamilyTuning::diff`](crate::ColumnFamilyTuning::diff).
    ///
    /// Side effects after the edit is durable:
    ///
    /// * the periodic scan cadence is recomputed over every live family, so a
    ///   shortened interval is scanned for at its new cadence and a lengthened
    ///   or disabled one stops costing scans;
    /// * a change to the periodic interval or the tombstone-density options
    ///   enqueues the family for compaction once, so the picker re-evaluates
    ///   an idle family under the new settings instead of at its next write;
    /// * raising or disabling the hard pending-compaction limit wakes writers
    ///   parked on the old ceiling;
    /// * a changed `max_cached_vlog_value_bytes` drops the family's readers
    ///   from the table cache, so the next read opens them with the new limit.
    ///   A reader an in-flight read or an open iterator already holds keeps
    ///   the old limit until it is released; it is never invalidated.
    ///
    /// `periodic_compaction_interval` is persisted without
    /// [`CAP_PERIODIC_AGE`](crate::format::CAP_PERIODIC_AGE) but stays inert
    /// until that capability is enabled. Turning `enable_prefix_delta_keys`
    /// on requires [`CAPS_PREFIX_DELTA_WRITE`](crate::format::CAPS_PREFIX_DELTA_WRITE)
    /// to be held already; the call never enables a capability.
    ///
    /// Allowed in managed sequence mode: it writes no data and allocates no
    /// sequence.
    ///
    /// Errors: [`ReadOnly`](OndaError::ReadOnly) on a read-only handle
    /// (including any legacy or wavesdb directory, which only opens
    /// read-only), [`Poisoned`](OndaError::Poisoned) on a fail-stopped
    /// database, [`NotFound`](OndaError::NotFound) when `cf` has been dropped
    /// or cleared (a handle to the old family), and
    /// [`InvalidArgs`](OndaError::InvalidArgs) when the resulting config fails
    /// validation or prefix-delta is turned on without its capability. A
    /// failure to make the edit durable fail-stops the database, as every
    /// catalog failure does, and leaves the old config in memory and on disk.
    pub fn alter_column_family(
        &self,
        cf: &Arc<ColumnFamily>,
        tuning: crate::tuning::ColumnFamilyTuning,
    ) -> Result<crate::config::ColumnFamilyConfig> {
        use crate::tuning::LiveTuning;
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        self.inner.poison.check()?;
        // Plan and publish under one hold, as the partition-rule calls do: a
        // racing alter (or rule change) then builds its candidate from this
        // one's result instead of from the config before it, and a drop or
        // clear cannot unregister the family in between. Taken first, before
        // `enable_mu` → `commit_mu` → `manifest_mu` (the transaction's).
        let _lifecycle = self.inner.cf_lifecycle_mu.lock();
        if !self.inner.is_registered(cf) {
            return Err(OndaError::NotFound);
        }
        let candidate = cf.plan_tuning(&tuning)?;
        let old = cf.tuning();
        let new = LiveTuning::of(&candidate);
        if new == *old {
            return Ok(candidate);
        }
        if new.enable_prefix_delta_keys
            && !old.enable_prefix_delta_keys
            && self.inner.caps() & crate::format::CAPS_PREFIX_DELTA_WRITE
                != crate::format::CAPS_PREFIX_DELTA_WRITE
        {
            return Err(OndaError::InvalidArgs(
                "enable_prefix_delta_keys needs CAPS_PREFIX_DELTA_WRITE \
                 (DB::enable_format_capabilities) before it can be turned on"
                    .into(),
            ));
        }
        // Turning a value-file extra on takes its capability bit first,
        // persist-before-use (0.24, row V2): the bit is durable before the
        // config edit, and so before any job reads the new tuning. Turning one
        // off leaves the bit, which is one-way.
        let extras = vlog_extras_caps(&candidate);
        if extras & !self.inner.caps() != 0 {
            self.inner.enable_capability(extras)?;
        }
        let edit = VersionEdit::new(vec![crate::manifest_edit::Op::SetCfConfig {
            name: cf.name().to_string(),
            config: candidate.encode(),
        }]);
        // The rollback runs only on the pre-2.2 path (no edit log), which
        // publishes before its snapshot rewrite: a failed rewrite puts the old
        // values back. With the log, a failed append publishes nothing.
        let replaced: std::cell::RefCell<Option<Arc<LiveTuning>>> = std::cell::RefCell::new(None);
        self.inner.catalog_txn_for_with_rollback(
            cf,
            edit,
            |p| {
                *replaced.borrow_mut() = Some(cf.publish_tuning(new.clone(), p));
            },
            |p| {
                if let Some(prev) = replaced.borrow_mut().take() {
                    cf.publish_tuning((*prev).clone(), p);
                }
            },
        )?;
        if new.periodic_compaction_interval != old.periodic_compaction_interval {
            self.inner.recompute_periodic_check();
        }
        let hard_relaxed = new.hard_pending_compaction_bytes != old.hard_pending_compaction_bytes
            && (new.hard_pending_compaction_bytes == 0
                || (old.hard_pending_compaction_bytes != 0
                    && new.hard_pending_compaction_bytes > old.hard_pending_compaction_bytes));
        if hard_relaxed {
            cf.notify_debt_waiters();
        }
        if new.max_cached_vlog_value_bytes != old.max_cached_vlog_value_bytes {
            cf.evict_cached_readers();
        }
        let picker_inputs_changed = new.periodic_compaction_interval
            != old.periodic_compaction_interval
            || new.tombstone_density_trigger.to_bits() != old.tombstone_density_trigger.to_bits()
            || new.tombstone_density_min_entries != old.tombstone_density_min_entries;
        if picker_inputs_changed {
            // The same send the periodic scan makes: the picker re-derives
            // eligibility under its own locks, so a family with nothing to do
            // costs one empty pick. A closing database's disconnected channel
            // is a benign miss.
            let _ = self.inner.ctx.compact_tx.try_send(cf.clone());
        }
        Ok(candidate)
    }

    /// Total successful physical WAL `sync_data` calls this DB has performed,
    /// across per-CF WALs, the unified WAL, and rotations. Under
    /// [`SyncMode::None`](crate::config::SyncMode) this never advances — which
    /// is exactly what a durability test should assert on.
    pub fn wal_sync_count(&self) -> u64 {
        self.inner.wal_syncs.load(Ordering::Relaxed)
    }

    /// Tables a flush or compaction of this DB has synced (klog, vlog and
    /// directory, counted once per table). It advances with every table
    /// unless [`Options::sst_sync_follows_wal`](crate::Options::sst_sync_follows_wal)
    /// is set and the family's WAL runs under `SyncMode::None` — which is
    /// what a durability test of that option should assert on.
    pub fn table_sync_count(&self) -> u64 {
        self.inner.ctx.table_syncs.load(Ordering::Relaxed)
    }

    /// List column family names.
    /// `(open readers, opens, hits, closes)` for the bounded reader cache.
    pub fn table_cache_stats(&self) -> (usize, u64, u64, u64) {
        self.inner.ctx.tables.stats()
    }

    /// `(resident, index, bloom, open readers, index entries)` bytes/counts held
    /// by the readers currently open.
    pub fn reader_memory(&self) -> (usize, usize, usize, usize, usize) {
        self.inner.ctx.tables.resident_breakdown()
    }

    /// `(resident bytes held by cached readers, byte budget)`. A budget of `0`
    /// means the byte bound is off. This is the counterpart of
    /// [`table_cache_stats`](Self::table_cache_stats) in the unit that actually
    /// bounds memory — see
    /// [`Options::max_open_reader_bytes`](crate::Options::max_open_reader_bytes).
    pub fn table_cache_bytes(&self) -> (usize, usize) {
        self.inner.ctx.tables.byte_stats()
    }

    /// Change the open-reader bound at runtime.
    pub fn set_max_open_readers(&self, n: usize) {
        self.inner.ctx.tables.set_max_open(n);
    }

    /// Change the open-reader **byte** budget at runtime; `0` disables it.
    /// Lowering it evicts immediately.
    pub fn set_max_open_reader_bytes(&self, n: usize) {
        self.inner.ctx.tables.set_max_bytes(n);
    }

    pub fn list_column_families(&self) -> Vec<String> {
        self.inner.cfs.read().keys().cloned().collect()
    }

    /// Drop a column family and delete its files.
    pub fn drop_column_family(&self, name: &str) -> Result<()> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        let _lifecycle = self.inner.cf_lifecycle_mu.lock();
        let cf = self
            .inner
            .cfs
            .read()
            .get(name)
            .cloned()
            .ok_or(OndaError::NotFound)?;
        // A prepared transaction naming THIS family blocks the drop; one naming
        // another does not. In unified mode the WAL is database-wide, so a
        // prepare on CF `a` must not stop an operator dropping CF `b`.
        self.inner.retire_unless_prepared(name, &cf)?;
        // No rotation or flush of the family may still be in flight when its
        // directory goes: a rotation would create its next WAL there (in the
        // *re-created* family's directory once the name is reused, where a
        // write through this stale handle then lands and replays), and a flush
        // would write a table there and append an `AddTable` after the
        // `DropCF` — naming the replacement, or failing the next open.
        cf.begin_retire();
        // The `DropCF` edit is durable BEFORE any file is unlinked. Before 2.2
        // the directory went first, so a crash in that window left a manifest
        // naming a directory that no longer existed; this is the same shape as
        // invariant 1, applied to a drop.
        //
        // The table list is read under `manifest_mu`: a compaction or part
        // operation publishing in between would otherwise leave it naming a
        // table that is gone (or missing one that arrived), and the `DropCF`
        // would fail its own precondition on replay. Anything that publishes
        // after it is refused by `catalog_txn_for`.
        let built = || Ok(VersionEdit::new(drop_cf_ops(name, &cf)));
        if let Err(e) = self.inner.catalog_txn_built(
            built,
            |p| {
                self.inner.unregister_cf(name, p);
            },
            |_| {},
        ) {
            cf.abort_retire();
            return Err(e);
        }
        self.inner.remove_family_files(&cf, name);
        Ok(())
    }

    /// Atomically empty a column family, preserving its configuration.
    ///
    /// Implemented as drop + recreate under the registry lock, so concurrent
    /// `get_column_family` callers always see either the full old CF or the
    /// empty new one. Returns the fresh handle; previously obtained handles
    /// become stale (their writes fail), exactly as after
    /// [`drop_column_family`](Self::drop_column_family) + re-create.
    ///
    /// Under the unified layout (plan C F5′) the shared memtable and WAL still
    /// hold the old entries, under the family's old unified id. The cleared
    /// family therefore takes a **fresh** id ([`DbInner::choose_unified_id`]),
    /// made durable by the same catalog edit (`SetCFUnifiedId`): the old
    /// entries are then owned by no family, invisible to every read, and
    /// discarded by the next unified flush — also after a crash, when the WAL
    /// replays them under the old id. A handle to the old family keeps writing
    /// under the old id, so its writes are discarded the same way. Refused with
    /// `Busy` while an unresolved prepared transaction names the family.
    ///
    /// [`DbInner::choose_unified_id`]: crate::db::DbInner::choose_unified_id
    pub fn clear_column_family(&self, name: &str) -> Result<Arc<ColumnFamily>> {
        self.clear_column_family_observed(name, &|_| {})
    }

    /// [`clear_column_family`](Self::clear_column_family) reporting each
    /// [`ClearPoint`] to `observe` as it is reached: the boundaries a crash
    /// test kills the process at. A test lever, hence `doc(hidden)`.
    #[doc(hidden)]
    pub fn clear_column_family_observed(
        &self,
        name: &str,
        observe: &dyn Fn(ClearPoint),
    ) -> Result<Arc<ColumnFamily>> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        let _lifecycle = self.inner.cf_lifecycle_mu.lock();
        let old = self
            .inner
            .cfs
            .read()
            .get(name)
            .cloned()
            .ok_or(OndaError::NotFound)?;
        let cfg = old.effective_config();
        let cmp = comparator_for(&self.inner.opts, name, &cfg.comparator_name)?;
        // A journal a previous clear left (its removal failed) is resolved
        // first, as an open would: beside this clear's own it would be two
        // journals in one family, which a reopen refuses.
        // Never after a failed edit of unknown durability: its journal is the
        // next open's to resolve, from the catalog the disk then holds.
        self.inner.poison.check()?;
        let family_dir = std::path::Path::new(old.dir());
        let tables: std::collections::HashSet<u64> =
            old.snapshot_ssts().iter().map(|meta| meta.id).collect();
        crate::clear_journal::resolve(family_dir, old.id(), |id| tables.contains(&id))?;
        // Empty the family's own WAL before the edit. Its segments live in the
        // directory the publish step wipes, *after* the edit is durable; a
        // crash in between used to leave them for the reopen to replay into
        // the family the catalog now says is empty, bringing back every
        // unflushed write of the old incarnation. So: refuse further commits
        // (rotation and flush still run), and flush through the ordinary path,
        // which makes the flush's edit durable and only then removes the
        // segments (invariant 1). A crash before the clear's edit then leaves
        // the old family whole, its data in tables; one after it leaves only
        // tables the catalog no longer names and an empty segment. Free when
        // the memtable is empty: the rotation does not happen. Under the
        // unified layout the family's own memtable is empty unless it predates
        // `migrate_to_unified`, and its shared-store entries are kept out by
        // the fresh id instead.
        old.close_to_writes();
        if let Err(e) = self.flush_own_memtable(&old) {
            old.abort_retire();
            return Err(e);
        }
        // A prepared writeset names the family by its unified id; committing it
        // after the id changed would apply it to nobody. Last of the checks
        // that can refuse: it marks the family retiring.
        if let Err(e) = self.inner.retire_unless_prepared(name, &old) {
            old.abort_retire();
            return Err(e);
        }
        // Never the old id: its entries are exactly what is being cleared.
        let unified_id = self.inner.choose_unified_id(name, &[old.id()]);
        // As in `drop_column_family`: nothing of the old family may still be
        // rotating or flushing into the directory the publish step wipes and
        // re-creates.
        old.begin_retire();
        // ONE edit: every table removed, the family dropped, the same name
        // re-created empty (under its new unified id). Durable before a single
        // byte is unlinked. Built under `manifest_mu`, as the drop's is.
        let config = cfg.encode();
        let built = || {
            let mut ops = drop_cf_ops(name, &old);
            ops.push(crate::manifest_edit::Op::CreateCf {
                name: name.to_string(),
                config,
            });
            ops.extend(unified_id_op(name, unified_id));
            Ok(VersionEdit::new(ops))
        };
        // The re-create runs *inside* the publish step so the registry never
        // shows a gap: a concurrent `get_column_family` sees either the full
        // old family or the empty new one, which is this method's contract.
        // The new incarnation shares the old one's directory, its WAL starting
        // one generation above the old one's newest. The old incarnation's
        // files are removed only once `catalog_txn_built` has returned `Ok` —
        // after the durable edit, and, without the edit log, after the durable
        // snapshot, which that path writes *after* publishing (invariant 1).
        // Removing them in here made a crash between the wipe and the snapshot
        // leave a catalog naming tables that were gone. `ColumnFamily::create_at`
        // is the one fallible thing here; its error is carried out rather than
        // swallowed, and the catalog already says the family exists and is
        // empty, so a reopen agrees with it.
        // The detached parts go with the clear, but only once its catalog
        // change is durable, so they are moved aside first, under a name
        // carrying a witness the edit changes (`clear_journal`): a reopen
        // after a crash anywhere from here on decides from the catalog alone
        // whether the clear committed. The witness must still be what the
        // edit removes when the edit is built, so from here to the edit no
        // compaction rewrites the family's tables and no part operation runs
        // on it (detach, attach: they take range locks); the family already
        // takes no commit and has no flush in flight.
        // Both locks are taken together or not at all, so the clear waits for
        // a compaction or part operation already running (it holds one of
        // them, and may hold the other) rather than holding one while the
        // other's holder needs it; it waits as `begin_retire` waits.
        let (_no_compaction, _no_parts) = loop {
            if let Some(mu) = old.compact_mu.try_lock() {
                if let Some(range) = old.range_locks.try_acquire(crate::range_lock::KeyRange::all()) {
                    break (mu, range);
                }
            }
            #[cfg(debug_assertions)]
            crate::db::cf_park::note_retire_waiting(&old);
            std::thread::sleep(Duration::from_millis(1));
        };
        // And no ingestion: one holds the gate shared across its catalog
        // transaction (and takes no lock the clear holds), so this waits for
        // one in flight, and a later one finds the family retired.
        let _no_ingest = old.ingest_gate.write();
        // Read under `manifest_mu`: without the edit log a transaction
        // publishes its tables before the snapshot that makes them durable,
        // inside that lock, so a table read here outside it could be one a
        // crash takes back (and `t<it>` would then read as committed).
        let witness = {
            let _catalog = self.inner.manifest_mu.lock();
            // A transaction that failed after publishing (without the edit
            // log, a snapshot write) left tables in the levels the disk may
            // not hold, and poisoned the database: no witness from those.
            if let Err(e) = self.inner.poison.check() {
                drop(_catalog);
                old.abort_retire();
                return Err(e);
            }
            crate::clear_journal::Witness::of(
                self.inner.unified.is_some(),
                old.id(),
                old.snapshot_ssts().iter().map(|meta| meta.id).max(),
            )
        };
        observe(ClearPoint::Journaling);
        let journal = match crate::clear_journal::ClearJournal::begin(
            std::path::Path::new(old.dir()),
            witness,
        ) {
            Ok(journal) => journal,
            Err(crate::clear_journal::BeginError::NotMoved(e)) => {
                old.abort_retire();
                return Err(e);
            }
            Err(crate::clear_journal::BeginError::Moved(e)) => {
                // The journal exists and may or may not be durable: the
                // database must not run on beside it (a detach could
                // recreate `detached`, a compaction remove `t<id>`).
                // Fail-stop, and leave it for the next open to resolve.
                self.inner.fail_stop(format!(
                    "clear of {name:?}: the family directory could not be synced after its \
                     detached parts were moved aside: {e}"
                ));
                old.abort_retire();
                return Err(e);
            }
        };
        observe(ClearPoint::Journaled);
        let first_gen = old.wal_gen() + 1;
        let rebuilt: Mutex<Option<Result<Arc<ColumnFamily>>>> = Mutex::new(None);
        let publish = |p: &Publish| {
            observe(ClearPoint::Publishing);
            self.inner.unregister_cf(name, p);
            // The old WAL handle closes; its segments stay until the catalog
            // change is durable (they hold nothing: the family was flushed).
            old.close_resources();
            let made = ColumnFamily::create_at(
                self.inner.ctx.clone(),
                name.to_string(),
                self.inner.cf_dir(name),
                cfg,
                cmp,
                unified_id,
                first_gen,
            );
            if let Ok(cf) = &made {
                self.inner.register_cf(cf, p);
            }
            *rebuilt.lock() = Some(made);
        };
        if let Err(e) = self.inner.catalog_txn_built(built, publish, |_| {}) {
            // Undone only when the edit is known not to be durable. A failed
            // append or fsync fail-stops the database, and the edit may have
            // reached the disk all the same: the journal then stays for the
            // next open to resolve from the catalog.
            if self.inner.poison.check().is_ok() {
                journal.undo();
            } else {
                journal.leave();
            }
            old.abort_retire();
            return Err(e);
        }
        observe(ClearPoint::Durable);
        self.inner.remove_incarnation_files(&old, first_gen);
        journal.finish();
        observe(ClearPoint::Wiped);
        let cf = rebuilt
            .lock()
            .take()
            .expect("the publish step always records its outcome")?;
        Ok(cf)
    }

    /// Create a [`TailingIterator`](crate::tailing::TailingIterator) over `cf`:
    /// a forward-only cursor that can be refreshed past its own end instead of
    /// being rebuilt per poll.
    ///
    /// **Not a change feed.** A refreshed tail observes only keys strictly
    /// greater than the last one it yielded; changes at or behind the cursor
    /// are never surfaced. See the type's documentation for the full contract.
    ///
    /// DB-level by construction: each segment reads at the read-committed floor,
    /// and refreshing a transaction's *fixed* snapshot would silently break that
    /// snapshot — so there is no `Txn` equivalent.
    pub fn new_tailing_iterator(&self, cf: &Arc<ColumnFamily>) -> crate::tailing::TailingIterator {
        crate::tailing::TailingIterator::new(self.inner.clone(), cf.clone())
    }

    /// Flush a column family's active memtable to an SSTable (blocks until the
    /// flush is enqueued and drained).
    ///
    /// [`OndaError::NotFound`] through the handle of a family that has been
    /// dropped or cleared (also when that happens while this call runs): its
    /// memtable is discarded with it, never flushed.
    ///
    /// Under the unified layout a family's writes live in the one shared
    /// memtable, so that is what is sealed and flushed: every family's
    /// pending writes reach their tables, not only this one's.
    /// Flush `cf`'s own memtable and wait until every flush of it has
    /// finished, its WAL segments removed: the first step of a clear (see
    /// `clear_column_family_observed`). Not `flush_memtable`, which refuses a
    /// family whose commits are closed and also flushes the shared store.
    /// A flush whose catalog edit failed has fail-stopped the database, and
    /// that is the error returned.
    fn flush_own_memtable(&self, cf: &Arc<ColumnFamily>) -> Result<()> {
        let _io = crate::ioctrl::scoped(crate::ioctrl::IoClass::Flush);
        cf.rotate_memtable(true)?;
        while cf.pending_flushes.load(Ordering::SeqCst) > 0 {
            // Waiting for a flush in flight, as `begin_retire` would.
            #[cfg(debug_assertions)]
            crate::db::cf_park::note_retire_waiting(cf);
            std::thread::sleep(Duration::from_millis(1));
        }
        self.inner.poison.check()
    }

    pub fn flush_memtable(&self, cf: &Arc<ColumnFamily>) -> Result<()> {
        if cf.is_dropped() {
            return Err(OndaError::NotFound);
        }
        // Rotation and any work this thread does on the way to it are flush
        // work, not the caller's foreground work.
        let _io = crate::ioctrl::scoped(crate::ioctrl::IoClass::Flush);
        // The family's own memtable still holds whatever it took before the
        // database switched to the unified layout.
        cf.rotate_memtable(true)?;
        if let Some(unified) = &self.inner.unified {
            if !self.inner.opts.read_only {
                unified.rotate(true)?;
            }
        }
        let pending = || {
            if self.inner.unified.is_some() {
                self.inner.pending_flush.load(Ordering::SeqCst)
            } else {
                cf.pending_flushes.load(Ordering::SeqCst)
            }
        };
        while pending() > 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
        if cf.is_dropped() {
            return Err(OndaError::NotFound);
        }
        Ok(())
    }

    /// Durably enable one or more format capabilities
    /// ([`CAP_EXTENDED_RECORDS`](crate::format::CAP_EXTENDED_RECORDS) and
    /// friends), then start honoring them.
    ///
    /// A capability is a permission taken **once and durably, before the first
    /// byte using it exists**: the bit reaches the manifest — bumping it to
    /// VERSION 2, which older binaries refuse outright — before any write path
    /// may produce the newer artifact. Enabling is idempotent and safe to call
    /// on every open; a database that enables nothing keeps writing VERSION-1
    /// manifests and legacy artifacts forever.
    ///
    /// **This is one-way.** Once a capability is enabled, every reader of the
    /// database must understand it; there is no disable.
    ///
    /// Fails with `ReadOnly` on a read-only handle, `Poisoned` on a
    /// fail-stopped one, and `InvalidArgs` for a bit this binary does not
    /// implement. If the manifest write itself fails the database fail-stops
    /// (like any durability failure) and the capability is *not* enabled — a
    /// reopen sees the pre-enable state.
    pub fn enable_format_capabilities(&self, bits: u64) -> Result<()> {
        // Not a bit that can be taken later: every sequence a populated
        // database holds was allocated here, not by the sequencer that would
        // now own the numbering. `Options::managed_mode` declares it, at
        // creation.
        if bits & crate::format::CAP_MANAGED_MODE != 0 && !self.inner.managed() {
            return Err(OndaError::InvalidArgs(
                "CAP_MANAGED_MODE can only be taken by creating an empty database with \
                 Options::managed_mode"
                    .into(),
            ));
        }
        self.inner.enable_capability(bits)
    }

    /// This handle's process-unique database instance id.
    ///
    /// A test lever — it exists so the debug-only commit rendezvous can be
    /// scoped to one database while the test binary runs tests in parallel.
    #[doc(hidden)]
    pub fn instance_id(&self) -> u64 {
        self.inner.instance_id
    }

    /// Format capabilities this database has durably enabled (a mask of
    /// [`KNOWN_CAPS`](crate::format::KNOWN_CAPS) bits); `0` for a database that
    /// has enabled none.
    pub fn format_capabilities(&self) -> u64 {
        self.inner.caps()
    }

    /// Replace the clock periodic compaction (0.3) stamps and measures against.
    ///
    /// A test lever, not a supported knob — hence `doc(hidden)`. It exists
    /// because the whole feature is a *time* trigger: without it every
    /// eligibility test would have to sleep through a real interval, and the
    /// acceptance soak could not be run at all. The clock is read **only** by
    /// periodic stamping and the periodic picker; TTL evaluation, FIFO age
    /// eviction and `SstMeta::max_entry_time` keep reading the real clock, so
    /// injecting here cannot move tier placement or expiry.
    #[doc(hidden)]
    pub fn set_clock_for_tests(&self, clock: crate::util::ClockFn) {
        self.inner.clock.set(clock);
    }

    /// Compact a column family and wait for it to settle: runs every
    /// triggered round, then sweeps all populated levels to the bottom so
    /// tombstones and shadowed versions are reclaimed even when no size
    /// trigger fires (e.g. a fully deleted CF).
    pub fn compact(&self, cf: &Arc<ColumnFamily>) -> Result<()> {
        let result = compaction::run_manual(&self.inner, cf);
        if let Err(error) = &result {
            cf.record_compaction_failure(error);
        }
        result
    }

    /// Counters of the local disk cache remote tiers read through
    /// ([`Options::local_cache_path`](crate::Options::local_cache_path)), or
    /// `None` when none is configured. The cache may be shared with other
    /// databases of this process that name the same directory; the counters
    /// are the cache's, not this database's share.
    pub fn local_cache_stats(&self) -> Option<crate::local_cache::LocalCacheStats> {
        self.inner.local_cache.as_ref().map(|c| c.stats())
    }

    /// Compact the tables of `cf` whose key span reaches into
    /// `[lower, upper]` down to the bottom level, and wait for it (plan C F3,
    /// wavesdb `CompactRange`).
    ///
    /// Bounds follow [`Txn::new_iterator_bounded`](crate::Txn::new_iterator_bounded):
    /// `Included`/`Excluded`/`Unbounded` user keys under the family's
    /// comparator; `(Unbounded, Unbounded)` is the whole family. Selection is
    /// by **whole table** — a table is taken when its span (point keys plus
    /// range-tombstone fragments) intersects the bounds, so keys outside the
    /// bounds that share a table with keys inside are rewritten too, and in L0
    /// every file older than the newest in-span one moves with it (L0 files
    /// overlap, and only an oldest-first window can move without reordering
    /// versions).
    ///
    /// The work is ordinary compaction, level by level (`L -> L+1` jobs,
    /// then an in-place rewrite of in-span bottom tables that no push
    /// produced), through the normal catalog transaction and retention rules:
    /// tombstones and expired TTL entries reaching the bottom are dropped
    /// unless a live snapshot still sees what they shadow, and bottom output is
    /// cut at partition boundaries. It runs on the caller's thread and holds
    /// the family's whole key range while it does, like
    /// [`compact`](Self::compact), so background compaction and parts/tiers
    /// operations on the family wait; writes and flushes do not. A foreign
    /// mount blocks only the push that would merge around it. A FIFO family
    /// never merges: this runs its eviction pass and nothing else.
    pub fn compact_range(
        &self,
        cf: &Arc<ColumnFamily>,
        lower: std::ops::Bound<&[u8]>,
        upper: std::ops::Bound<&[u8]>,
    ) -> Result<()> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        self.inner.poison.check()?;
        let result = compaction::run_range(&self.inner, cf, lower, upper);
        if let Err(error) = &result {
            cf.record_compaction_failure(error);
        }
        result
    }

    /// Flush `cf`'s memtable, then compact its whole key space into the bottom
    /// level ([`compact_range`](Self::compact_range) over `(Unbounded,
    /// Unbounded)`), and wait for both — wavesdb `PurgeColumnFamily`.
    ///
    /// What it reclaims is what any compaction to the bottom reclaims:
    /// overwritten versions, tombstones together with the puts they shadow,
    /// and expired TTL entries — except whatever a live snapshot or iterator
    /// can still see, which survives exactly as it survives every other
    /// compaction. Afterwards the family's data sits in its deepest level
    /// (plus any L0 file a concurrent flush added meanwhile). Nothing is
    /// deleted that a read could still return; this is reclamation, not
    /// [`clear_column_family`](Self::clear_column_family). A FIFO family is
    /// flushed and then runs its eviction pass. `ReadOnly` on a read-only
    /// handle.
    pub fn purge_column_family(&self, cf: &Arc<ColumnFamily>) -> Result<()> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        self.flush_memtable(cf)?;
        self.compact_range(
            cf,
            std::ops::Bound::Unbounded,
            std::ops::Bound::Unbounded,
        )
    }

    /// [`purge_column_family`](Self::purge_column_family) for every column
    /// family, one after another (wavesdb `Purge`). Stops at the first error;
    /// families purged before it stay purged.
    pub fn purge(&self) -> Result<()> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        let mut cfs: Vec<Arc<ColumnFamily>> = self.inner.cfs.read().values().cloned().collect();
        // A stable order, so a failure is reproducible.
        cfs.sort_by(|a, b| a.name().cmp(b.name()));
        for cf in &cfs {
            self.purge_column_family(cf)?;
        }
        Ok(())
    }

    /// Force an fsync of every write-ahead log (all column families plus the
    /// unified store, when enabled).
    ///
    /// Gives [`SyncMode::None`](crate::SyncMode::None) /
    /// [`SyncMode::Interval`](crate::SyncMode::Interval) users an explicit
    /// durability point: when this returns `Ok`, every write committed before
    /// the call is on disk. A failed sync fail-stops the database (see
    /// [`poisoned`](Self::poisoned)).
    pub fn sync_wal(&self) -> Result<()> {
        self.inner.poison.check()?;
        // A managed database's sync point is the same sync, and it also
        // lets the next catalog write name the commits it covered.
        if self.inner.managed() {
            return self.inner.sync_admitted().map(|_| ());
        }
        if let Some(u) = &self.inner.unified {
            u.sync_wal()?;
        }
        let cfs: Vec<Arc<ColumnFamily>> = self.inner.cfs.read().values().cloned().collect();
        for cf in &cfs {
            cf.sync_wal()?;
        }
        Ok(())
    }

    /// If the database has fail-stopped after a durability failure (failed
    /// fsync, background flush, or manifest persist), returns the reason.
    /// While poisoned, every write commit fails with
    /// [`OndaError::Poisoned`](crate::OndaError::Poisoned); reads keep working.
    /// The only recovery is to reopen the database.
    pub fn poisoned(&self) -> Option<String> {
        self.inner.poison.reason()
    }

    // ---- durable prepared transactions (3.2) -------------------------------

    /// Commit a prepared transaction by id — the second phase of two-phase
    /// commit.
    ///
    /// Runs the transaction the coordinator prepared: reserves its sequence
    /// block, makes the **decision** durable, applies the writeset to the
    /// memtable, publishes, and releases the reservation. It cannot return
    /// [`Conflict`](OndaError::Conflict): every conflict was decided at
    /// [`Txn::prepare`], and the reservation has held the keys since. Only
    /// durability can fail here.
    ///
    /// The decision frame is written and fsynced **before** the apply, on the
    /// WAL handle it was appended to. Recovery must never find applied data
    /// without a durable decision naming the sequences it was applied at.
    ///
    /// Idempotent for a coordinator retry: a second call for an id this
    /// database has already committed returns `Ok` and applies nothing, also
    /// after a reopen; for one it aborted it is
    /// [`Conflict`](OndaError::Conflict). An id it has never seen — or one
    /// whose resolved pair has since been fully retired — is
    /// [`NotFound`](OndaError::NotFound).
    ///
    /// Normally called from a different thread than the `prepare`. The
    /// read-your-own-writes floor is recorded on **this** thread, so the
    /// preparing thread does not see its own prepared write through the read
    /// floor until the ordinary watermark catches up.
    pub fn commit_prepared(&self, id: &[u8; 16]) -> Result<()> {
        let db = &self.inner;
        db.poison.check()?;
        if db.opts.read_only {
            return Err(OndaError::ReadOnly(
                "cannot commit a prepared transaction on a read-only database".into(),
            ));
        }
        // `Txn::prepare` is refused in managed mode, so there is nothing to
        // find; refused by name anyway, because what this would do — reserve
        // a block of sequences — is the one thing the mode rules out.
        db.refuse_if_managed(
            "DB::commit_prepared",
            "prepared transactions are not supported in managed sequence mode",
        )?;
        let Some(unified) = db.unified.clone() else {
            return Err(OndaError::InvalidArgs(
                "prepared transactions require unified_memtable=true for atomic commit".into(),
            ));
        };

        let guard = db.commit_mu.lock();
        // Fail-stop, checked again under the lock: the database can be
        // poisoned while this waits (a commit group ahead tore its WAL append
        // or unwound mid-install), and a decision appended behind a torn frame
        // is lost at replay.
        db.poison.check()?;
        // The registry lock is held across the decision fsync, deliberately. A
        // resolve-then-write order would leave a failed decision with the
        // reservation already gone — a same-process retry would then find the
        // id "retiring" and answer `Ok` for a transaction that never committed.
        // The entry therefore stays registered until the decision is durable.
        // `list_prepared` blocks for the fsync's duration; every *commit*
        // already does, because `commit_mu` is held.
        //
        // The writer slot first, then the registry (see
        // `UnifiedStore::decide_in`): taking the slot waits out the
        // immutable-count stall, which ends only when a flush finishes, and
        // a flush's sweep takes the registry lock.
        let slot = unified.writer_slot();
        let mut reg = db.prepared.lock();
        let Some(entry) = reg.get(id) else {
            let outcome = reg.retired_outcome(id);
            drop(reg);
            drop(slot);
            drop(guard);
            return retry_answer(id, outcome, true);
        };
        let n = entry.writes.len() as u64;
        // A prepare with no writes reserves nothing, exactly as an empty
        // ordinary commit does: `publish_range(start, start)` would insert an
        // empty range and freeze the gap-free cursor (invariant 5) rather than
        // advance it.
        let start = if n > 0 { db.reserve_seq(n) } else { 0 };
        let (result, decision_gen) = commit_prepared_durably(&unified, &slot, entry, id, start, n);
        if n > 0 {
            // UNCONDITIONAL, on every exit path after `reserve_seq` — decision
            // write failure, fsync failure, apply failure, poison. Skipping it
            // would freeze `visible_seq` permanently: the gap-free cursor never
            // advances past an unpublished range, hiding every later commit,
            // persisting a stale `global_seq`, and reusing sequences after a
            // reopen. Publishing a failed range is safe — its records reached
            // neither the WAL nor the memtable.
            db.publish_range(start, start + n);
            db.note_thread_commit(start + n - 1);
        }
        if let Err(error) = result {
            // The reservation survives: the coordinator may retry, and the
            // sequences published above are simply empty of data.
            drop(reg);
            drop(guard);
            return Err(error);
        }
        // A prepared commit installs its writes — range deletes among them —
        // but records no span markers: the marker set is reserved and inserted
        // by `Txn::commit`, and a prepare has no reservation to hand forward
        // across an unbounded wait. So the window it opened is not
        // describable, and every writer the index answers for — a range
        // writer, and a point writer asking whether a newer range delete
        // covers its key — conflicts when it reads at or below `commit_seq`:
        // the same conservative fallback a commit takes when the index is
        // full. That is what makes a snapshot older than a prepared range
        // delete lose its write to a key the delete covers. Inert unless
        // `CAP_RANGE_DELETES` is enabled.
        if n > 0 {
            if let Some(index) = db.span_index() {
                index.note_overflow(start + n - 1);
            }
        }
        #[cfg(debug_assertions)]
        crate::db::decision_pause::pause_if_armed(id);
        let entry = reg.resolve(id, true).expect("borrowed above");
        db.note_prepared_count(&reg);
        // The tombstone before `prepared` is released: from `resolve` on the
        // id is only retiring, and a sweep confirming an older tombstone of
        // the same id in between would free it (`sweep_wal_gens`). And
        // before the slot is: until the tombstone exists nothing orders the
        // decision's generation after the prepare's, and the slot is what
        // keeps that generation from being sealed and flushed meanwhile.
        db.wal_gens
            .lock()
            .resolved(*id, entry.prepare_gen, decision_gen);
        drop(reg);
        drop(slot);
        drop(guard);
        unified.rotate_if_full();

        // Hooks run outside `commit_mu`, matching `Txn::commit`. Dropping hook
        // delivery for prepared commits would be a silent regression, so the
        // ops are rebuilt from the registry's records.
        if n > 0 {
            run_prepared_hooks(db, &entry, start + n - 1);
        }
        // A resolve is the moment a pin can clear, so sweep here as well as
        // after a flush: otherwise a withheld generation would wait for the
        // next flush to come round.
        db.sweep_wal_gens();
        Ok(())
    }

    /// Abort a prepared transaction by id, releasing its reservation.
    ///
    /// Writes and fsyncs a durable abort decision first, so a crash cannot
    /// resurrect the prepare. **No sequence is reserved and none is
    /// published** — the prepare never reserved one, so there is no gap to
    /// close.
    ///
    /// On a poisoned database this returns [`Poisoned`](OndaError::Poisoned)
    /// and the prepare stays on disk, resolvable after a reopen: an abort has
    /// to write a durable record, and a fail-stopped database cannot. Losing
    /// the prepare instead would discard state a coordinator is still tracking.
    ///
    /// Idempotent for a retry of an abort, [`Conflict`](OndaError::Conflict)
    /// for an id this database committed, and
    /// [`NotFound`](OndaError::NotFound) for an unknown id, exactly as
    /// [`commit_prepared`](Self::commit_prepared).
    pub fn abort_prepared(&self, id: &[u8; 16]) -> Result<()> {
        let db = &self.inner;
        db.poison.check()?;
        if db.opts.read_only {
            return Err(OndaError::ReadOnly(
                "cannot abort a prepared transaction on a read-only database".into(),
            ));
        }
        let Some(unified) = db.unified.clone() else {
            return Err(OndaError::InvalidArgs(
                "prepared transactions require unified_memtable=true for atomic commit".into(),
            ));
        };
        let guard = db.commit_mu.lock();
        // Fail-stop, checked again under the lock (see `commit_prepared`).
        db.poison.check()?;
        // A writer slot, before the registry, for both of `commit_prepared`'s
        // reasons (`UnifiedStore::decide_in`): the slot's stall wait must not
        // run under the registry lock a flush's sweep takes, and the
        // decision's generation must not be sealed, flushed and unlinked
        // before the tombstone ordering it after its prepare is recorded.
        let slot = unified.writer_slot();
        let mut reg = db.prepared.lock();
        if reg.get(id).is_none() {
            let outcome = reg.retired_outcome(id);
            drop(reg);
            drop(slot);
            drop(guard);
            return retry_answer(id, outcome, false);
        }
        // Durable BEFORE the registration goes: an abort the WAL does not know
        // about would come back as an unresolved prepare on the next open.
        let (durable, decision_gen) = unified.decide_in(&slot, id, None, &[]);
        if let Err(error) = durable {
            drop(reg);
            drop(slot);
            drop(guard);
            return Err(error);
        }
        let entry = reg.resolve(id, false).expect("checked present above");
        db.note_prepared_count(&reg);
        // The tombstone before `prepared` and the slot are released (see
        // `commit_prepared`).
        db.wal_gens
            .lock()
            .resolved(*id, entry.prepare_gen, decision_gen);
        drop(reg);
        drop(slot);
        drop(guard);
        // The entry's arena and writes are dropped here, freeing the byte
        // budget. It is never recycled into `txn::BUF_POOL`: the aborting
        // thread is usually not the preparing one.
        drop(entry);
        db.sweep_wal_gens();
        Ok(())
    }

    /// Every prepared transaction this database has not resolved.
    ///
    /// The operator's whole view of abandoned prepared state: id, age, bytes
    /// held, and the column families involved. **Nothing is ever aborted
    /// automatically** — not on a timeout, not at close, not at open — so an
    /// entry here persists until a coordinator (or a human running
    /// [`abort_prepared`](Self::abort_prepared)) decides.
    ///
    /// Works on a read-only handle and on a poisoned one, where it reports what
    /// recovery found. Sorted by id, so two calls that observe the same state
    /// print the same list.
    ///
    /// Note that a checkpoint or backup contains **no** prepared state (see
    /// [`checkpoint`](Self::checkpoint)), so this is empty on a database opened
    /// from one.
    pub fn list_prepared(&self) -> Vec<crate::prepared::PreparedInfo> {
        self.inner
            .prepared
            .lock()
            .list(crate::util::now_nanos())
    }

    /// The highest fully-published (visible) sequence.
    ///
    /// A test lever — hence `doc(hidden)`. The gap-free publication contract
    /// (invariant 5) is a claim about this number, and several 3.2 tests assert
    /// that a prepare moves it by zero and that a *failed* prepared commit
    /// still moves it by its reserved block.
    #[doc(hidden)]
    pub fn visible_seq_for_tests(&self) -> u64 {
        self.inner.visible_seq()
    }

    /// Make the next group-commit install of a commit writing `key` unwind
    /// (`park == false`) or sleep forever (`park == true`), to test a failure
    /// and a crash in the middle of a group's install phase. One shot; debug
    /// builds only.
    /// Make the next WAL frame write for `cf`'s commits land only `bytes`
    /// bytes and then fail — a write a full disk cut short, leaving a torn
    /// frame at the tail. One shot; debug builds only.
    #[doc(hidden)]
    #[cfg(debug_assertions)]
    pub fn arm_wal_torn_write_for_tests(&self, cf: &Arc<ColumnFamily>, bytes: usize) {
        let wal = match &self.inner.unified {
            Some(unified) => unified.wal_handle().0,
            None => cf.current_wal(),
        };
        wal.expect("a writable database has a WAL").arm_torn_write(bytes);
    }

    #[doc(hidden)]
    #[cfg(debug_assertions)]
    pub fn arm_group_install_fault_for_tests(&self, key: &[u8], park: bool) {
        use crate::txn::install_fault::{arm, Fault};
        arm(
            self.inner.instance_id,
            key,
            if park { Fault::Park } else { Fault::Unwind },
        );
    }

    /// Transactions parked on the 3.3 point lock for `key` in `cf`.
    ///
    /// A lock is not directly observable, so the tests that pin "this caller
    /// waits" and "this caller does not" observe the queue instead of sleeping
    /// and hoping.
    #[doc(hidden)]
    pub fn txn_lock_waiters_for_tests(&self, cf: &Arc<ColumnFamily>, key: &[u8]) -> usize {
        self.inner.txn_locks.waiters(cf.id(), key)
    }

    /// Whether no transaction holds any 3.3 point lock — the release funnel's
    /// postcondition.
    #[doc(hidden)]
    pub fn txn_locks_idle_for_tests(&self) -> bool {
        self.inner.txn_locks.is_idle()
    }

    /// The oldest live snapshot sequence, which compaction's version GC keys
    /// off. The 3.3 refresh must never move it forward early.
    #[doc(hidden)]
    pub fn oldest_snapshot_for_tests(&self) -> u64 {
        self.inner.oldest_snapshot()
    }

    /// Trip the fail-stop flag, as a durability failure would.
    ///
    /// A test lever. Production code reaches this only through
    /// `DbInner::fail_stop`, on a real failure.
    #[doc(hidden)]
    pub fn fail_stop_for_tests(&self, why: &str) {
        self.inner.trip_poison(why.to_string());
    }

    /// Close the unified WAL's files underneath the store, so the next append
    /// fails with [`InvalidDb`](OndaError::InvalidDb).
    ///
    /// A test lever for the "decision write or fsync fails (no crash)" row of
    /// the 3.2 crash matrix: it is the one durability failure that has to be
    /// injected rather than arranged, and the reserved-range publication is
    /// only observable through it. Pair with
    /// [`rotate_unified_for_tests`](Self::rotate_unified_for_tests) to get a
    /// working WAL back.
    #[doc(hidden)]
    pub fn close_unified_wal_for_tests(&self) {
        if let Some(u) = &self.inner.unified {
            u.close_wal_for_tests();
        }
    }

    /// Seal the unified memtable and open a fresh WAL generation.
    ///
    /// A test lever; the same rotation a full memtable performs.
    #[doc(hidden)]
    pub fn rotate_unified_for_tests(&self) {
        if let Some(u) = &self.inner.unified {
            let _ = u.rotate(true);
        }
    }

    /// Install (or clear) a callback `Txn::prepare` runs after its frame is
    /// durable and before it registers the prepare and pins its generation.
    /// A test lever for "a rotation and flush race a prepare": that window is
    /// a few instructions wide in production.
    #[doc(hidden)]
    pub fn set_prepare_durable_hook_for_tests(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.inner.prepare_durable_hook.lock() = hook;
    }

    /// Flushes enqueued but not yet completed. A test lever, so a test can wait
    /// for a rotation's flush rather than sleep for it.
    #[doc(hidden)]
    pub fn pending_flushes_for_tests(&self) -> usize {
        self.inner.pending_flush.load(Ordering::SeqCst)
    }

    /// Run [`commit_prepared`](Self::commit_prepared) up to and including the
    /// decision fsync, then stop — the memtable is never touched and the
    /// registration is left in place.
    ///
    /// A test lever for the "crash after decision fsync, before apply" row of
    /// the 3.2 crash matrix. That window is a single unbroken sequence in
    /// production, so it can only be entered deliberately.
    ///
    /// The database is poisoned once the decision is durable, because the
    /// process this models is dead: nothing after the decision may reach the
    /// disk. Without it `Drop`'s final flush would make the catalog durable
    /// past the decision, raising the replay floor over a decision whose
    /// records sit in no memtable — a state `UnifiedStore::decide_in`
    /// rules out, since it inserts them under the decision's writer slot.
    #[doc(hidden)]
    pub fn commit_prepared_stop_after_decision_for_tests(&self, id: &[u8; 16]) -> Result<()> {
        let db = &self.inner;
        db.poison.check()?;
        let unified = db
            .unified
            .clone()
            .ok_or_else(|| OndaError::InvalidArgs("unified layout only".into()))?;
        let guard = db.commit_mu.lock();
        db.poison.check()?;
        let reg = db.prepared.lock();
        let entry = reg.get(id).ok_or(OndaError::NotFound)?;
        let n = entry.writes.len() as u64;
        let start = if n > 0 { db.reserve_seq(n) } else { 0 };
        let (wal, _gen) = unified.wal_handle();
        let wal = wal.ok_or_else(|| OndaError::InvalidDb("unified wal closed".into()))?;
        let durable = wal
            .append_decision(
                crate::wal::ENVELOPE_SCHEMA_UNIFIED,
                id,
                Some((start, n)),
            )
            .and_then(|()| wal.sync());
        drop(reg);
        if n > 0 {
            db.publish_range(start, start + n);
        }
        drop(guard);
        durable?;
        db.trip_poison("stopped after the decision fsync (test lever)".into());
        Ok(())
    }

    /// Append and fsync an **abort** decision for an arbitrary id, resolving
    /// nothing.
    ///
    /// A test lever for the "decision without prepare" recovery row: that state
    /// arises from a crash between unlinking the prepare's generation and
    /// unlinking the decision's, which no API can otherwise produce.
    #[doc(hidden)]
    pub fn append_abort_decision_for_tests(&self, id: &[u8; 16]) -> Result<()> {
        let unified = self
            .inner
            .unified
            .clone()
            .ok_or_else(|| OndaError::InvalidArgs("unified layout only".into()))?;
        let (wal, _gen) = unified.wal_handle();
        let wal = wal.ok_or_else(|| OndaError::InvalidDb("unified wal closed".into()))?;
        wal.append_decision(crate::wal::ENVELOPE_SCHEMA_UNIFIED, id, None)?;
        wal.sync()
    }

    /// Number of unified WAL generations whose files a prepared-transaction pin
    /// is currently withholding from deletion (3.2).
    ///
    /// A test and diagnostic lever — hence `doc(hidden)`. The acceptance
    /// criterion "WAL pins provably released" is this returning zero, together
    /// with no `unified-wal-*.log` surviving a resolve-then-flush cycle.
    #[doc(hidden)]
    pub fn withheld_wal_generations(&self) -> usize {
        self.inner.wal_gens.lock().withheld()
    }

    /// Whether unified WAL generation `gen`'s files are currently withheld by a
    /// pin (3.2). A test lever, like
    /// [`withheld_wal_generations`](Self::withheld_wal_generations).
    #[doc(hidden)]
    pub fn wal_generation_is_withheld(&self, gen: u64) -> bool {
        self.inner.wal_gens.lock().is_withheld(gen)
    }

    /// Close the database: flush all memtables, stop workers, fsync, persist.
    ///
    /// Refuses with [`Busy`](OndaError::Busy) while any prepared transaction is
    /// unresolved, **before** anything is closed, so the handle stays fully
    /// usable and the caller can resolve them (or list them with
    /// [`list_prepared`](Self::list_prepared)) and close again. Dropping the
    /// last handle closes anyway — `Drop` cannot return an error — leaving the
    /// pinned WAL files on disk for the next open to recover.
    ///
    /// A read-only handle closes regardless: it can resolve nothing
    /// (`commit_prepared` is `ReadOnly` there), so a refusal could never be
    /// acted on, and it changes nothing a later writer would need.
    pub fn close(&self) -> Result<()> {
        let unresolved = self.inner.prepared.lock().len();
        if unresolved > 0 && !self.inner.opts.read_only {
            return Err(OndaError::Busy(format!(
                "{unresolved} unresolved prepared transaction(s); resolve them with \
                 commit_prepared or abort_prepared, or drop the handle to leave them \
                 on disk for the next open (see list_prepared)"
            )));
        }
        self.close_inner()
    }

    /// [`close`](Self::close) without the prepared-state refusal — the path
    /// `Drop` takes, which has no way to report one.
    fn close_inner(&self) -> Result<()> {
        if self.inner.closing.swap(true, Ordering::SeqCst) {
            return Ok(()); // already closing
        }
        // Free every transaction-lock waiter first: close waits for the flush
        // queue to drain below, and a caller parked on a lock held by a
        // transaction that will never commit would outlive the database.
        self.inner
            .txn_locks
            .shut_down(OndaError::InvalidDb("database is closing".into()));
        // Stop pacing background IO *before* anything waits on it. The final
        // flushes below are drained by a spin-wait, and a flush worker parked on
        // the limiter would make that wait as long as the configured rate says
        // its bytes take — unbounded, from close's point of view. The limiter
        // exists to protect foreground latency, and after close is called there
        // is no more foreground work to protect: the right thing is to let
        // shutdown durability run at full speed.
        self.inner.cancel_background_io();
        // Enqueue final flushes for every column family (and the unified store).
        let cfs: Vec<Arc<ColumnFamily>> = self.inner.cfs.read().values().cloned().collect();
        // A memtable that could not be sealed stays in its WAL, which the next
        // open replays; the failure has fail-stopped the database and is the
        // caller's, reported once the rest of the shutdown has run.
        let mut sealed = Ok(());
        if !self.inner.opts.read_only {
            for cf in &cfs {
                let rotated = cf.rotate_memtable(true);
                sealed = sealed.and(rotated);
            }
            if let Some(u) = &self.inner.unified {
                let rotated = u.rotate(true);
                sealed = sealed.and(rotated);
            }
            // Wait for the flush queue to drain.
            while self.inner.pending_flush.load(Ordering::SeqCst) > 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        self.inner.stop.store(true, Ordering::SeqCst);
        let handles: Vec<JoinHandle<()>> = std::mem::take(&mut *self.inner.workers.lock());
        for h in handles {
            let _ = h.join();
        }
        // The final persist's result is the caller's: a silently dropped failure
        // means the next open replays more than it should, or fails outright.
        // Shutdown still runs to completion — resources are released and the
        // directory lock dropped — and the failure is returned at the end.
        let persist = self.inner.persist_manifest();
        if let Some(u) = &self.inner.unified {
            u.close();
        }
        for cf in &cfs {
            cf.close_resources();
        }
        // Every obsolete file the run queued must be gone before the lock is:
        // the compaction and flush workers are joined above, so the queue is
        // now closed, and pacing was cancelled at the top of `close`, so this
        // drains at full speed rather than at the configured rate.
        self.inner.drain_deletions();
        // The shared-cache lease goes after every reader of this database is
        // done with: releasing it may purge this namespace's readers and blocks.
        drop(self.inner.read_lease.lock().take());
        // Release the directory lock last, once all state is durable, so a
        // concurrent open never sees a half-closed database.
        *self.inner.lock_file.lock() = None;
        sealed.and(persist)
    }
}

/// What `commit_prepared` (`commit` true) or `abort_prepared` answers for an
/// id no prepare holds any more: `Ok` when it was decided the same way and its
/// generations are not unlinked yet (a coordinator's retry), `Conflict` when it
/// was decided the other way, `NotFound` when nothing knows it.
fn retry_answer(id: &[u8; 16], outcome: Option<bool>, commit: bool) -> Result<()> {
    match outcome {
        Some(committed) if committed == commit => Ok(()),
        Some(committed) => Err(OndaError::Conflict(format!(
            "prepared transaction {id:02x?} was already {}",
            if committed { "committed" } else { "aborted" }
        ))),
        None => Err(OndaError::NotFound),
    }
}

/// Delete storage-tier files orphaned by a crash mid-move. The recovered
/// `manifest` records, per table id, the tier its files durably live on. A crash
/// between the copy and the manifest flip leaves a copy on the *target* tier that
/// the manifest still attributes to the source; a crash between the flip and the
/// source delete leaves a copy on the *source* tier that the manifest now
/// attributes to the target. In both cases a `<id>.klog`/`<id>.vlog` file sits in
/// a tier directory that disagrees with the manifest's tier for that id — so we
/// delete exactly those. Unknown numeric SST files on the database-owned default
/// tier are also incomplete flush/compaction outputs and are removed. Unknown
/// named-tier files remain untouched because that storage may have external
/// ownership; correctly-placed manifest files are kept.
/// Mint the per-database instance nonce (A2): 8 bytes of SHA-256 over the
/// database path, the wall clock, and the pid. Not a cryptographic identity —
/// a collision needs two databases minting in the same nanosecond with the
/// same path and pid — but unique enough that object names never collide
/// under a shared tier root, which is all it exists for.
pub(crate) fn mint_instance_nonce(dir: &str) -> u64 {
    use sha2::Digest as _;
    let mut h = sha2::Sha256::new();
    h.update(dir.as_bytes());
    h.update(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos().to_be_bytes())
            .unwrap_or([0u8; 16]),
    );
    h.update(std::process::id().to_be_bytes());
    let out = h.finalize();
    u64::from_be_bytes(out[..8].try_into().expect("sha256 yields 32 bytes"))
}

fn sweep_move_orphans(inner: &Arc<DbInner>, manifest: &Manifest) {
    let locations = orphan_sweep_locations(&inner.opts);
    for cfm in &manifest.cfs {
        let tier_of = manifest_table_locations(cfm);
        for loc in &locations {
            sweep_cf_location(inner, &cfm.name, &tier_of, loc.as_deref());
        }
    }
}

fn orphan_sweep_locations(opts: &Options) -> Vec<Option<String>> {
    let mut locations = vec![None];
    for tier in &opts.tiers {
        // Never sweep a shared tier: its objects may belong to another database
        // whose table ids happen to coincide with ours (SPADINO-A2.md).
        if tier.name != "ssd" && !tier.shared {
            locations.push(Some(tier.name.clone()));
        }
    }
    locations
}

fn manifest_table_locations(cfm: &CfManifest) -> HashMap<u64, Option<String>> {
    cfm.sstables
        .iter()
        .map(|sst| (sst.id, sst.tier.clone()))
        .collect()
}

/// Sweep one family's directory on one tier, through that tier's backend: a
/// local tier is a directory listing, an S3 tier one LIST of the family's
/// prefix. The sweep once walked `std::fs` only, so a part copied onto an S3
/// tier by a move that crashed before its flip stayed there for good.
fn sweep_cf_location(
    inner: &Arc<DbInner>,
    cf_name: &str,
    manifest_tiers: &HashMap<u64, Option<String>>,
    location: Option<&str>,
) {
    let storage = inner.ctx.tiers.storage_for(location);
    if storage.is_read_only() {
        return;
    }
    let dir = inner.ctx.tiers.cf_dir(location, cf_name);
    // A missing directory (the common case on a tier nothing moved to) and an
    // unreachable store both mean nothing to sweep this time: the orphans, if
    // any, wait for the next open rather than fail this one.
    let Ok(names) = storage.list(&dir) else {
        return;
    };
    for name in names {
        // A move's scratch copy, renamed over its destination when complete:
        // one left here is a move that crashed before the rename, and the
        // catalog never names it.
        if name
            .strip_suffix(crate::parts::MOVE_SCRATCH_SUFFIX)
            .is_some_and(|stem| parse_sst_file_id(stem).is_some())
        {
            let _ = storage.delete(&format!("{dir}/{name}"));
            continue;
        }
        let Some(id) = parse_sst_file_id(&name) else {
            continue;
        };
        if sst_is_misplaced(manifest_tiers.get(&id), location) {
            let _ = storage.delete(&format!("{dir}/{name}"));
        }
    }
}

fn sst_is_misplaced(manifest_tier: Option<&Option<String>>, location: Option<&str>) -> bool {
    match manifest_tier {
        Some(tier) => tier.as_deref() != location,
        None => location.is_none(),
    }
}

/// Parse the table id from an SSTable file name (`<id>.klog` or `<id>.vlog`),
/// or `None` for anything else.
fn parse_sst_file_id(name: &str) -> Option<u64> {
    let stem = name
        .strip_suffix(".klog")
        .or_else(|| name.strip_suffix(".vlog"))?;
    stem.parse::<u64>().ok()
}

/// The advisory lock on a database directory's `LOCK` file, released when
/// dropped.
///
/// Released by an explicit unlock, not by closing the descriptor. The lock
/// belongs to the open file description, and a child process another thread
/// is spawning shares every description of its parent from the fork until its
/// exec closes them (`O_CLOEXEC` acts at the exec). Closing our descriptor
/// leaves the lock with the child's copy for that instant, and a reopen right
/// after `close` failed with `Locked` on Linux CI
/// (`range_delete::unified_range_fragments_of_one_flush_follow_the_family_comparator`,
/// beside tests that spawn crash helpers). An unlock releases it for every
/// copy of the description at once. (wavesdb's `ReleaseDirLock` already did.)
///
/// Clones share the one lock and the last to go unlocks: a format upgrade
/// hands a clone to the database it opens under its own lock, and that
/// database closing must not release the upgrade's (invariant 10).
#[derive(Debug, Clone)]
pub(crate) struct DirLock(
    // Held for its drop: the last clone to go unlocks.
    #[allow(dead_code)] Arc<HeldLock>,
);

#[derive(Debug)]
struct HeldLock(std::fs::File);

impl Drop for HeldLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Acquire the advisory lock on `<dir>/LOCK` (exclusive unless `read_only`).
pub(crate) fn acquire_dir_lock(dir: &str, read_only: bool) -> Result<DirLock> {
    use std::fs::TryLockError;
    let path = std::path::Path::new(dir).join("LOCK");
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)?;
    let res = if read_only {
        f.try_lock_shared()
    } else {
        f.try_lock()
    };
    match res {
        Ok(()) => Ok(DirLock(Arc::new(HeldLock(f)))),
        Err(TryLockError::WouldBlock) => Err(OndaError::Locked(format!(
            "database at {dir} is locked by another process or handle"
        ))),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}

impl Clone for DB {
    fn clone(&self) -> DB {
        self.inner.handles.fetch_add(1, Ordering::SeqCst);
        DB {
            inner: self.inner.clone(),
        }
    }
}

impl Drop for DB {
    fn drop(&mut self) {
        // Close when the LAST `DB` handle goes away. Using
        // `Arc::strong_count(&self.inner)` here was wrong: the flush and
        // compaction workers hold `Arc<DbInner>` clones for the lifetime of
        // the database, so the count never fell to 1 and this path never ran
        // — leaving the `<dir>/LOCK` advisory lock held until the process
        // exited. Reopening a directory in the same process (restore, fork,
        // restart, or any test doing so) then failed with `Locked`.
        if self.inner.handles.fetch_sub(1, Ordering::SeqCst) == 1 {
            // `close_inner`, not `close`: `Drop` cannot return an error, so an
            // unresolved prepare must not be able to abandon the shutdown. The
            // WAL files its pins withhold are simply left on disk — workers
            // still stop, the manifest is still persisted, and the directory
            // lock is still released, which `tests/lock_release_on_drop.rs`
            // depends on. The next open recovers the prepared state.
            let unresolved = self.inner.prepared.lock().len();
            if unresolved > 0 {
                crate::util::log_warn(&format!(
                    "closing with {unresolved} unresolved prepared transaction(s); \
                     their WAL generations are left on disk and recovered on the \
                     next open"
                ));
            }
            let _ = self.close_inner();
        }
    }
}

fn spawn_workers(
    inner: &Arc<DbInner>,
    flush_rx: Receiver<FlushJob>,
    compact_rx: Receiver<Arc<ColumnFamily>>,
) {
    let n_flush = inner.opts.num_flush_threads.max(1);
    let mut handles = Vec::new();
    for _ in 0..n_flush {
        let db = inner.clone();
        let rx = flush_rx.clone();
        let stop = inner.stop.clone();
        handles.push(
            std::thread::Builder::new()
                .name("onda-flush".into())
                .spawn(move || flush_worker(db, rx, stop))
                .expect("spawn flush worker"),
        );
    }
    let n_compact = inner.opts.num_compaction_threads.max(1);
    for worker in 0..n_compact {
        let db = inner.clone();
        let rx = compact_rx.clone();
        let stop = inner.stop.clone();
        handles.push(
            std::thread::Builder::new()
                .name(format!("onda-compact-{worker}"))
                .spawn(move || compact_worker(db, rx, stop))
                .expect("spawn compaction worker"),
        );
    }
    *inner.workers.lock() = handles;
}

/// `excised` is the 1.2 arm: a flush that published range-delete fragments has
/// just made whole tables droppable by catalog edit alone, and that work is
/// worth waking the worker for even with L0 nowhere near its trigger — a bulk
/// delete followed by an idle database is exactly the case excise exists for,
/// and it produces no capacity pressure of its own.
fn should_schedule_compaction(
    closing: bool,
    fifo: bool,
    l0_len: usize,
    trigger: usize,
    ranges: bool,
) -> bool {
    !closing && (fifo || ranges || l0_len >= trigger)
}

fn schedule_compaction_after_flush(db: &DbInner, cf: &Arc<ColumnFamily>) {
    crate::compaction::refresh_compaction_debt(db, cf);
    let fifo = cf.opts.compaction_style == crate::config::CompactionStyle::Fifo;
    // The density arm (P4) rides on `ranges`' slot: both are "work worth
    // waking the worker for with L0 nowhere near its trigger". A delete-heavy
    // flush produces no size pressure at all, so without it the trigger would
    // only ever be evaluated by a pass something else happened to start.
    if should_schedule_compaction(
        db.closing.load(Ordering::Relaxed),
        fifo,
        cf.l0_len(),
        cf.opts.l1_file_count_trigger as usize,
        cf.has_range_fragments() || (!fifo && crate::compaction::density_due(db, cf)),
    ) {
        let _ = db.ctx.compact_tx.send(cf.clone());
    }
}

fn flush_per_cf(db: &Arc<DbInner>, cf: Arc<ColumnFamily>, imm: Arc<ImmMemtable>) {
    // A family being dropped is not flushed: its memtable is discarded with it.
    // The claim is held until the edit is appended, so a drop waits for this
    // flush rather than removing the directory under it (`begin_retire`).
    let Some(_claim) = FlushClaim::take(&cf) else {
        return;
    };
    #[cfg(debug_assertions)]
    cf_park::park_if_armed(&cf, cf_park::Point::FlushBeforeWrite);
    flush_per_cf_claimed(db, &cf, imm);
}

/// A family's flush claim ([`ColumnFamily::begin_flush`]), released on drop.
///
/// On drop rather than by a call at the end of the flush, because a flush can
/// end by unwinding (see `flush_worker`), and a claim that outlived its job
/// would park every later drop or clear of the family in `begin_retire`.
struct FlushClaim(Arc<ColumnFamily>);

impl FlushClaim {
    /// `None` when the family is being dropped or cleared: it is not flushed.
    fn take(cf: &Arc<ColumnFamily>) -> Option<FlushClaim> {
        cf.begin_flush().then(|| FlushClaim(cf.clone()))
    }
}

impl Drop for FlushClaim {
    fn drop(&mut self) {
        self.0.end_flush();
    }
}

fn flush_per_cf_claimed(db: &Arc<DbInner>, cf: &Arc<ColumnFamily>, imm: Arc<ImmMemtable>) {
    match cf.flush_imm(&imm, db.next_file_id()) {
        Ok(out) => {
            // Publish in seal order (see `await_flush_turn`). Not publishing
            // leaves the memtable queued and its WAL in place, so nothing is
            // lost; the written table is an orphan the next open sweeps.
            if !cf.await_flush_turn(&imm, || db.poison.is_poisoned()) {
                return;
            }
            // The SST is already synced by `flush_imm` (catalog_txn step 2).
            // Reclaim its WAL only after the edit record's fsync returned `Ok`
            // — AGENTS.md invariant 1. Note what the gate is *not*: a snapshot
            // write. Snapshot compaction is a space optimization and must never
            // be a durability precondition.
            //
            // The edit is built under `manifest_mu` because the table's
            // periodic age is decided there (`stamp_for_install`).
            let table = std::cell::RefCell::new(out.table.clone());
            if db
                .catalog_txn_for_built(
                    cf,
                    || {
                        let mut edit = VersionEdit::default();
                        let mut table = table.borrow_mut();
                        if let Some(handle) = table.take() {
                            let handle = db.stamp_for_install(cf, handle);
                            edit.push(crate::manifest_edit::Op::AddTable {
                                cf: cf.name().to_string(),
                                meta: handle.meta.clone(),
                            });
                            *table = Some(handle);
                        }
                        edit
                    },
                    |p| {
                        // The slot is filled where the table enters the
                        // catalog, under `manifest_mu`: a checkpoint's cut,
                        // which reads both under that lock, never finds one
                        // without the other. It carries the meta the edit
                        // recorded, periodic stamp included.
                        let table = table.borrow_mut().take();
                        imm.flushed.published(
                            table
                                .iter()
                                .map(|handle| (cf.name().to_string(), handle.meta.clone()))
                                .collect(),
                        );
                        cf.publish_flush(&imm, table, p)
                    },
                    |_| {},
                )
                .is_ok()
            {
                for path in out.wal_paths {
                    crate::wal::remove_wal_files(path);
                }
            }
            schedule_compaction_after_flush(db, cf);
        }
        Err(error) => {
            // Only a failure for the still-live instance fail-stops the DB.
            // The flush claim keeps a drop from removing the directory under
            // this job, so a dropped family should not get here — kept as the
            // backstop it always was.
            let live = db
                .cfs
                .read()
                .get(cf.name())
                .is_some_and(|current| Arc::ptr_eq(current, cf));
            if live {
                db.fail_stop(format!("background flush failed: {error}"));
            }
        }
    }
}

fn flush_unified(db: &Arc<DbInner>, imm: Arc<crate::unified::UnifiedImm>) {
    // Every CF slice is written and fsynced first; ONE edit then publishes them
    // all, so a shared WAL is never released against a partially recorded flush.
    let mut all_slices_flushed = true;
    let mut staged: Vec<(Arc<ColumnFamily>, Arc<SstHandle>)> = Vec::new();
    // Families whose flush claim this job holds, released only after the edit:
    // a drop waits for them instead of removing a directory a slice is being
    // written into, or appending its `DropCF` ahead of this `AddTable`.
    let mut claimed: Vec<FlushClaim> = Vec::new();
    // Range tombstones are split by the same cf-id prefix the point entries
    // carry. A family that has spans but no point entry in this memtable still
    // gets a table: `slices` is the union of both splits.
    let mut ranges = crate::unified::split_ranges_by_cf(&imm);
    let mut slices: Vec<(u64, Vec<crate::memtable::Entry>)> = crate::unified::split_by_cf(&imm);
    for (cf_id, _) in &ranges {
        if !slices.iter().any(|(id, _)| id == cf_id) {
            slices.push((*cf_id, Vec::new()));
        }
    }
    for (cf_id, entries) in slices {
        let cf = db.cf_by_id.read().get(&cf_id).cloned();
        let Some(cf) = cf else {
            continue;
        };
        // A family being dropped (or cleared) loses its slice, as a family
        // that is already gone does above.
        let Some(claim) = FlushClaim::take(&cf) else {
            continue;
        };
        claimed.push(claim);
        #[cfg(debug_assertions)]
        cf_park::park_if_armed(&cf, cf_park::Point::FlushBeforeWrite);
        let frags = ranges
            .iter_mut()
            .find(|(id, _)| *id == cf_id)
            .map(|(_, f)| std::mem::take(f))
            .unwrap_or_default();
        match cf.ingest_l0(entries, frags, db.next_file_id()) {
            Ok(Some(handle)) => staged.push((cf.clone(), handle)),
            Ok(None) => {}
            Err(error) => {
                db.fail_stop(format!("unified flush failed: {error}"));
                all_slices_flushed = false;
            }
        }
    }
    // A shared WAL covers every CF slice. One failed slice must retain it even
    // if the manifest could record the successful slices; recovery needs the
    // original atomic batch. Only a full flush plus the edit's fsync delete it.
    //
    // And only in seal order (see `UnifiedStore::await_flush_turn`): declining
    // to publish is a failed flush's outcome, the WAL stays.
    let my_turn = all_slices_flushed
        && db
            .unified
            .as_ref()
            .is_none_or(|u| u.await_flush_turn(&imm, || db.poison.is_poisoned()));
    if my_turn {
        let published: Vec<Arc<ColumnFamily>> = staged.iter().map(|(cf, _)| cf.clone()).collect();
        let install = std::cell::RefCell::new(staged);
        // The replay floor rides in the same edit as the tables, computed under
        // `manifest_mu` (the edit closure) so the values the log holds increase
        // strictly whatever order concurrent flushes commit in. Each table's
        // periodic age is decided there too (`stamp_for_install`).
        let raised = std::cell::Cell::new(None);
        if db
            .catalog_txn_built(
                || {
                    let mut edit = VersionEdit::default();
                    for (cf, handle) in install.borrow_mut().iter_mut() {
                        *handle = db.stamp_for_install(cf, handle.clone());
                        edit.push(crate::manifest_edit::Op::AddTable {
                            cf: cf.name().to_string(),
                            meta: handle.meta.clone(),
                        });
                    }
                    if let Some(floor) = db.next_wal_floor(&imm) {
                        edit.push(crate::manifest_edit::Op::SetWalFloor(floor));
                        raised.set(Some(floor));
                    }
                    Ok(edit)
                },
                |p| {
                    // With the tables, under `manifest_mu`, as the per-CF
                    // flush does: this memtable stays queued until
                    // `remove_imm` below, and a cut taken in between must see
                    // it as published, not wait for tables it already holds.
                    // The metas are the ones the edit recorded, periodic
                    // stamp included.
                    let install = install.take();
                    imm.flushed.published(
                        install
                            .iter()
                            .map(|(cf, handle)| (cf.name().to_string(), handle.meta.clone()))
                            .collect(),
                    );
                    for (cf, handle) in install {
                        cf.install_handles_l0(vec![handle], p);
                    }
                    if let Some(floor) = raised.get() {
                        db.wal_floor.store(floor, Ordering::SeqCst);
                    }
                },
                |_| {},
            )
            .is_ok()
        {
            // Not a bare `remove_wal_files`: a generation holding an unresolved
            // prepare, or a decision whose prepare is not yet unlinked, must be
            // withheld (3.2). `imm.wal_paths` is a list — the first immutable
            // after an open carries every replayed generation plus the new one
            // — so the decision is per path, not per immutable.
            db.retire_wal_paths(&imm.wal_paths);
        }
        for cf in &published {
            schedule_compaction_after_flush(db, cf);
        }
    }
    drop(claimed);
    if let Some(unified) = &db.unified {
        unified.remove_imm(&imm);
    }
}

fn process_flush_job(db: &Arc<DbInner>, job: FlushJob) {
    // The job is counted out however it ends. `DB::close` and
    // `flush_memtable` wait for these counters to reach zero and nothing
    // else would ever lower them for a job that unwound.
    struct Counted<'a> {
        db: &'a DbInner,
        cf: Option<Arc<ColumnFamily>>,
    }
    impl Drop for Counted<'_> {
        fn drop(&mut self) {
            if let Some(cf) = &self.cf {
                cf.pending_flushes.fetch_sub(1, Ordering::SeqCst);
            }
            self.db.pending_flush.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let mut counted = Counted { db, cf: None };
    // A flush that ends without having published says so in the memtable's
    // slot (a no-op after `published`): a checkpoint waiting for this
    // memtable fails instead of copying a catalog without it. A guard, like
    // the counts, so a flush that panics says so too — and the checkpoint
    // does not wait on it for ever.
    struct Abandon(Arc<crate::column_family::FlushSlot>);
    impl Drop for Abandon {
        fn drop(&mut self) {
            self.0.abandoned();
        }
    }
    match job {
        FlushJob::PerCf { cf, imm } => {
            let _slot = Abandon(imm.flushed.clone());
            counted.cf = Some(cf.clone());
            flush_per_cf(db, cf, imm);
        }
        FlushJob::Unified { imm } => {
            let _slot = Abandon(imm.flushed.clone());
            flush_unified(db, imm);
        }
    }
}

/// What a caught panic said, for the fail-stop reason.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message")
}

fn flush_worker(db: Arc<DbInner>, rx: Receiver<FlushJob>, stop: Arc<AtomicBool>) {
    // Dedicated thread: set the class once, never restore it.
    crate::ioctrl::set_class(crate::ioctrl::IoClass::Flush);
    loop {
        match rx.recv_timeout(WORKER_TICK) {
            Ok(job) => {
                // A flush that panics — a user comparator, a failed assertion,
                // a bug — is a flush that failed, and is treated as one: the
                // database fail-stops, the sealed memtable stays queued and
                // readable, its WAL stays on disk for the next open. Left to
                // unwind, the panic took the worker with it and the job's
                // count with the worker, and `DB::close` waited for that
                // count for ever.
                let run = std::panic::AssertUnwindSafe(|| process_flush_job(&db, job));
                if let Err(payload) = std::panic::catch_unwind(run) {
                    db.fail_stop(format!(
                        "background flush panicked: {}",
                        panic_message(payload.as_ref())
                    ));
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        }
    }
}

fn compact_worker(db: Arc<DbInner>, rx: Receiver<Arc<ColumnFamily>>, stop: Arc<AtomicBool>) {
    // Dedicated thread. The part mover shares it and inherits `Compaction`,
    // which is right: moving a part between tiers is background IO.
    crate::ioctrl::set_class(crate::ioctrl::IoClass::Compaction);
    // The part mover shares this worker: between compaction jobs, once per
    // `part_mover_interval`, run a mover pass (a cheap no-op unless some CF has
    // tier rules and an aged, mis-placed part). ZERO disables the scheduled pass.
    let mover_interval = db.opts.part_mover_interval;
    let mut last_mover = std::time::Instant::now();
    // The periodic-compaction scan (0.3) shares the worker the same way, on its
    // own cadence and its own CAS. `PERIODIC_DISABLED` is the default, so a
    // database that never sets the option pays one relaxed load per tick.
    let mut last_periodic = std::time::Instant::now();
    loop {
        match rx.recv_timeout(WORKER_TICK) {
            Ok(cf) => {
                // Check `stop` before starting, not only when the queue runs
                // dry. Testing it on timeout alone meant a closing database
                // drained every queued job first, which is what made
                // `finish_compactions_on_close` unobservable and turned close
                // into a 35-second wait after a large ingest. Leftover debt is
                // legal LSM state; the next open picks it up.
                if stop.load(Ordering::SeqCst) && !db.opts.finish_compactions_on_close {
                    break;
                }
                if let Err(error) = compaction::run(&db, &cf) {
                    cf.record_compaction_failure(&error);
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
            }
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        }
        // One mover pass at a time. With several compaction workers, two could
        // otherwise scan concurrently and pick the same partition to relocate.
        if !mover_interval.is_zero()
            && !db.closing.load(Ordering::Relaxed)
            && last_mover.elapsed() >= mover_interval
            && db
                .mover_running
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            last_mover = std::time::Instant::now();
            let _ = db.run_part_mover();
            db.mover_running.store(false, Ordering::SeqCst);
        }
        // One periodic scan at a time, for exactly the reason the mover has its
        // own guard: with `num_compaction_threads` workers, every one of them
        // would otherwise walk the same levels and enqueue the same family each
        // interval. The cadence timer is per-worker, the exclusion is DB-wide.
        let check = db.periodic_check.load(Ordering::Relaxed);
        if check != PERIODIC_DISABLED
            && !db.closing.load(Ordering::Relaxed)
            && last_periodic.elapsed() >= Duration::from_nanos(check)
            && db
                .periodic_running
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            last_periodic = std::time::Instant::now();
            db.run_periodic_scan();
            db.periodic_running.store(false, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
mod catalog_txn_tests {
    use super::*;
    use crate::manifest_edit::{recover_catalog, Op};
    use crate::util::fault;
    use std::sync::atomic::AtomicBool;

    /// A database with `CAP_MANIFEST_EDITS` enabled and one column family, so
    /// an `AddTable` edit has somewhere to land.
    fn edits_db(dir: &std::path::Path) -> DB {
        let db = DB::open(Options::new(dir.to_str().unwrap())).unwrap();
        db.create_column_family("default", ColumnFamilyConfig::default())
            .unwrap();
        db.enable_format_capabilities(crate::format::CAP_MANIFEST_EDITS)
            .unwrap();
        db
    }

    fn add_table(id: u64) -> VersionEdit {
        VersionEdit::new(vec![Op::AddTable {
            cf: "default".into(),
            meta: crate::manifest::SstMeta {
                id,
                level: 6,
                max_seq: id,
                ..Default::default()
            },
        }])
    }

    /// The fake sink the A rows publish into: it records whether publication
    /// happened, and when.
    #[derive(Default)]
    struct Sink {
        published: AtomicBool,
    }

    impl Sink {
        fn publish(&self) {
            self.published.store(true, Ordering::SeqCst);
        }
        fn published(&self) -> bool {
            self.published.load(Ordering::SeqCst)
        }
    }

    /// The edit ids the log on disk holds.
    fn log_ids(dir: &std::path::Path) -> Vec<u64> {
        let data = std::fs::read(crate::manifest_edit::edit_log_path(dir)).unwrap();
        crate::manifest_edit::decode_records(&data)
            .unwrap()
            .0
            .iter()
            .map(|r| r.edit_id)
            .collect()
    }

    /// A1/A3 — nothing is published until the record's fsync returns `Ok`. The
    /// injected failure is the fsync itself, so the write went to the page
    /// cache and the record may or may not be on disk: either way the candidate
    /// state stays invisible.
    #[test]
    fn txn_publishes_nothing_before_the_fsync() {
        let dir = tempfile::tempdir().unwrap();
        let db = edits_db(dir.path());
        let sink = Sink::default();
        fault::fail_nth(fault::Call::Sync, 1);
        let err = db
            .inner
            .catalog_txn(add_table(41), |_| sink.publish())
            .expect_err("a failed fsync must fail the transaction");
        fault::clear();
        assert_eq!(err.kind(), "io", "{err:?}");
        assert!(
            !sink.published(),
            "publication must never precede the durable edit"
        );
    }

    #[test]
    fn txn_publishes_after_a_successful_fsync() {
        let dir = tempfile::tempdir().unwrap();
        let db = edits_db(dir.path());
        let sink = Sink::default();
        db.inner
            .catalog_txn(add_table(41), |_| sink.publish())
            .unwrap();
        assert!(sink.published());
        assert_eq!(log_ids(dir.path()), vec![1]);
        db.close().unwrap();
    }

    /// A4 — a failed fsync fail-stops the database. Both outcomes are
    /// consistent: the record is either absent (Old) or complete (New), and the
    /// only recovery is a reopen, which reads whichever is on disk.
    #[test]
    fn txn_rolls_back_and_poisons_on_a_sync_error() {
        let dir = tempfile::tempdir().unwrap();
        let db = edits_db(dir.path());
        fault::fail_nth(fault::Call::Sync, 1);
        let _ = db.inner.catalog_txn(add_table(41), |_| {});
        fault::clear();
        assert!(db.poisoned().is_some(), "a durability failure fail-stops");
        let err = db
            .inner
            .catalog_txn(add_table(42), |_| {})
            .expect_err("a poisoned database accepts no further transactions");
        assert!(matches!(err, OndaError::Poisoned(_)), "{err:?}");
    }

    /// A2 — a torn (failed) write leaves the old state visible and the old
    /// catalog on disk, with no record the next replay would apply.
    #[test]
    fn txn_leaves_old_state_visible_on_an_append_failure() {
        let dir = tempfile::tempdir().unwrap();
        let db = edits_db(dir.path());
        let sink = Sink::default();
        fault::fail_nth(fault::Call::Write, 1);
        let err = db
            .inner
            .catalog_txn(add_table(41), |_| sink.publish())
            .expect_err("a failed write must fail the transaction");
        fault::clear();
        assert_eq!(err.kind(), "io");
        assert!(!sink.published());
        assert!(log_ids(dir.path()).is_empty(), "nothing reached the log");
        let back = recover_catalog(dir.path()).unwrap();
        assert!(
            back.cfs.iter().all(|cf| cf.sstables.is_empty()),
            "the old catalog is what a reopen sees"
        );
    }

    /// A5 — a crash after the fsync but before publication is a *committed*
    /// transaction: the next open replays the record and publishes it.
    #[test]
    fn txn_state_after_the_fsync_survives_a_crash_before_publish() {
        let dir = tempfile::tempdir().unwrap();
        let db = edits_db(dir.path());
        // The empty publish closure *is* the crash: the record is fsynced and
        // the candidate state was never installed.
        db.inner.catalog_txn(add_table(41), |_| {}).unwrap();
        assert_eq!(log_ids(dir.path()), vec![1], "the record is durable");
        // What the next open would read, computed from the files as they stand.
        let back = recover_catalog(dir.path()).unwrap();
        let ids: Vec<u64> = back.cfs[0].sstables.iter().map(|s| s.id).collect();
        assert_eq!(ids, vec![41], "the durable edit is replayed at open");
        assert_eq!(back.applied_through, 1);
        drop(db);
    }

    /// A6 — retirement happens after publication, so a crash in between leaves
    /// files no catalog references (orphans the sweep collects), never a
    /// catalog referencing files that are gone.
    #[test]
    fn txn_retires_handles_only_after_publication() {
        let dir = tempfile::tempdir().unwrap();
        let db = edits_db(dir.path());
        let victim = dir.path().join("9999.klog");
        std::fs::write(&victim, b"x").unwrap();
        let order: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());
        db.inner
            .catalog_txn(add_table(41), |_| order.lock().push("publish"))
            .unwrap();
        db.inner.remove_sst_file(victim.to_str().unwrap(), 4096);
        order.lock().push("retire");
        assert_eq!(*order.lock(), vec!["publish", "retire"]);
        assert!(!victim.exists());
        db.close().unwrap();
    }

    #[test]
    fn txn_is_a_noop_in_read_only_mode() {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = edits_db(dir.path());
            db.close().unwrap();
        }
        let before = std::fs::read(crate::manifest_edit::edit_log_path(dir.path())).unwrap();
        let mut o = Options::new(dir.path().to_str().unwrap());
        o.read_only = true;
        let db = DB::open(o).unwrap();
        let sink = Sink::default();
        db.inner
            .catalog_txn(add_table(41), |_| sink.publish())
            .expect("a read-only transaction is not an error");
        assert!(sink.published(), "the in-memory publication still happens");
        assert_eq!(
            std::fs::read(crate::manifest_edit::edit_log_path(dir.path())).unwrap(),
            before,
            "a read-only database writes nothing"
        );
        db.close().unwrap();
    }

    /// Without the capability the database behaves exactly as it did before
    /// 2.2: no log file, and the whole manifest rewritten.
    #[test]
    fn edits_are_written_only_after_the_capability() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        db.create_column_family("default", ColumnFamilyConfig::default())
            .unwrap();
        db.inner.catalog_txn(add_table(41), |_| {}).unwrap();
        assert!(
            !crate::manifest_edit::edit_log_path(dir.path()).exists(),
            "no capability, no log"
        );
        assert_eq!(manifest_caps(dir.path()), 0);

        db.enable_format_capabilities(crate::format::CAP_MANIFEST_EDITS)
            .unwrap();
        assert!(
            crate::manifest_edit::edit_log_path(dir.path()).exists(),
            "the capability is durable before the first append, and creates the log"
        );
        assert_eq!(manifest_caps(dir.path()), crate::format::CAP_MANIFEST_EDITS);
        db.inner.catalog_txn(add_table(42), |_| {}).unwrap();
        assert_eq!(log_ids(dir.path()), vec![1]);
        db.close().unwrap();
    }

    #[test]
    fn capability_enable_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let db = edits_db(dir.path());
        let before = db.inner.manifest_persist_count();
        for _ in 0..3 {
            db.enable_format_capabilities(crate::format::CAP_MANIFEST_EDITS)
                .unwrap();
        }
        assert_eq!(
            db.inner.manifest_persist_count(),
            before,
            "re-enabling an active capability persists nothing"
        );
        db.close().unwrap();
    }

    /// A database written before the capability existed opens, upgrades, and
    /// keeps every table it had.
    #[test]
    fn a_pre_capability_database_opens_and_upgrades_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
            let cf = db
                .create_column_family("default", ColumnFamilyConfig::default())
                .unwrap();
            db.put(&cf, b"k", b"v", std::time::Duration::ZERO).unwrap();
            db.flush_memtable(&cf).unwrap();
            db.close().unwrap();
        }
        assert_eq!(manifest_caps(dir.path()), 0);
        assert!(!crate::manifest_edit::edit_log_path(dir.path()).exists());
        {
            let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
            let cf = db.get_column_family("default").unwrap();
            assert_eq!(db.get(&cf, b"k").unwrap(), b"v");
            db.enable_format_capabilities(crate::format::CAP_MANIFEST_EDITS)
                .unwrap();
            db.inner.catalog_txn(add_table(4_242), |_| {}).unwrap();
            db.close().unwrap();
        }
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db.get_column_family("default").unwrap();
        assert_eq!(db.get(&cf, b"k").unwrap(), b"v");
        assert_eq!(db.format_capabilities(), crate::format::CAP_MANIFEST_EDITS);
        db.close().unwrap();
    }

    /// The trigger runs inside the same critical section that appended, so a
    /// log that crosses the count threshold is compacted away and the snapshot
    /// carries everything.
    #[test]
    fn the_trigger_compacts_the_log_inside_the_append_section() {
        let dir = tempfile::tempdir().unwrap();
        let db = edits_db(dir.path());
        // One oversized edit crosses the byte threshold, which keeps the test
        // to a handful of fsyncs instead of the four thousand the count arm
        // would need.
        let mut fat = add_table(1_000);
        if let Op::AddTable { meta, .. } = &mut fat.ops[0] {
            meta.min_key = vec![7u8; (crate::manifest_edit::SNAPSHOT_MIN_EDIT_BYTES + 1) as usize];
        }
        db.inner.catalog_txn(fat, |_| {}).unwrap();
        assert!(
            log_ids(dir.path()).is_empty(),
            "the trigger fired inside the same section and restarted the log empty"
        );
        let back = recover_catalog(dir.path()).unwrap();
        assert!(back.generation >= 2, "a compaction advanced the generation");
        assert_eq!(back.applied_through, back.next_edit_id - 1);
        db.close().unwrap();
    }

    /// The capability word of the manifest on disk. (0.9 bumped the manifest
    /// version when a capability was enabled; epoch 1 carries the word in a
    /// fixed header field, so the word itself is what these tests watch.)
    fn manifest_caps(dir: &std::path::Path) -> u64 {
        crate::manifest::Manifest::load(manifest_path(dir.to_str().unwrap()))
            .unwrap()
            .caps
    }

    /// Slice 8's last row, which only becomes checkable once the call sites are
    /// migrated: publication is unreachable outside a catalog transaction.
    ///
    /// The guarantee itself is Rust's — `Publish` has a private field, so no
    /// other module can build one, and every primitive demands one by
    /// reference, so a stray publication does not compile. This test guards the
    /// two ways that could be quietly undone: dropping the parameter from a
    /// primitive, or adding a constructor another module can call. It reads the
    /// sources through `include_str!`, so it cannot go stale against a moved
    /// file or a renamed directory.
    #[test]
    fn no_publication_primitive_is_reachable_outside_txn() {
        const CF: &str = include_str!("column_family.rs");
        const DB: &str = include_str!("db.rs");

        /// The signature text of `fn <name>(`, up to the body brace.
        fn signature<'a>(src: &'a str, file: &str, name: &str) -> &'a str {
            let decl = format!("fn {name}(");
            let at = src
                .find(&decl)
                .unwrap_or_else(|| panic!("{name} is no longer declared in {file}"));
            let end = src[at..]
                .find(" {")
                .expect("a function signature ends at its body");
            &src[at..at + end]
        }

        // Every level-set, registry and rule publication demands the token.
        for name in [
            "install_handles_l0",
            "publish_flush",
            "update_levels",
            "install_levels",
            "remove_bottom_tables",
            "insert_bottom_sorted",
            "swap_bottom_tables",
            "remove_l0_tables",
            "append_partition_rule",
            "remove_partition_rule",
        ] {
            let sig = signature(CF, "column_family.rs", name);
            assert!(
                sig.contains("Publish"),
                "{name} publishes catalog state without a Publish token: {sig}"
            );
        }
        for name in [
            "register_cf",
            "unregister_cf",
            "publish_instance_nonce",
            "publish_wal_layout",
        ] {
            let sig = signature(DB, "db.rs", name);
            assert!(
                sig.contains("Publish"),
                "{name} publishes catalog state without a Publish token: {sig}"
            );
        }

        // The token's field stays private, so `Publish` is unconstructible
        // outside this module...
        assert!(
            DB.contains("pub(crate) struct Publish(());"),
            "Publish's field must stay private — a public field makes the token \
             forgeable from any module"
        );
        // ...and no other module names a constructor, directly or by path.
        for (file, src) in [
            ("column_family.rs", CF),
            ("compaction.rs", include_str!("compaction.rs")),
            ("parts.rs", include_str!("parts.rs")),
            ("ingest.rs", include_str!("ingest.rs")),
            ("maintenance.rs", include_str!("maintenance.rs")),
        ] {
            assert!(
                !src.contains("Publish(") && !src.contains("Publish::"),
                "{file} mints a Publish token; only db.rs may, and only in \
                 catalog_txn or the capability-enable snapshot rewrite"
            );
        }
        // Inside db.rs the mint sites are exactly the two documented ones. The
        // needle is assembled rather than written out, so this test's own
        // source does not count as a third one.
        let mint = format!("() -{} Publish {{", ">");
        assert_eq!(
            DB.matches(mint.as_str()).count(),
            2,
            "db.rs must mint the token in exactly two places: after a durable \
             edit, and for the capability-enable snapshot rewrite"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Dropping the lock releases it even while another descriptor of the
    /// same open file description lives on — what a child mid-spawn holds
    /// until its exec — and a clone keeps it until the last copy goes.
    #[test]
    fn dir_lock_release_reaches_every_copy_of_the_description() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().to_str().unwrap();
        let held = acquire_dir_lock(d, false).unwrap();
        // The child's copy: a second descriptor on the same description.
        let child = held.0 .0.try_clone().unwrap();
        drop(held);
        let reopened = acquire_dir_lock(d, false)
            .expect("the released lock is free though the child's descriptor lives");
        drop(child);

        let clone = reopened.clone();
        drop(reopened);
        match acquire_dir_lock(d, false) {
            Err(OndaError::Locked(_)) => {}
            other => panic!("a clone still holds the lock, got {other:?}"),
        }
        drop(clone);
        acquire_dir_lock(d, false).expect("free once the last clone is gone");
    }

    // ---- 0.3: periodic compaction -----------------------------------------

    /// The injected clock must reach periodic age state and NOTHING else. If it
    /// leaked into `max_entry_time`, a test driving periodic time by days would
    /// silently move tier placement (`TierRule::min_age`) under itself.
    #[test]
    fn injected_clock_drives_periodic_eligibility_only() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("default", Default::default())
            .unwrap();
        db.enable_format_capabilities(crate::format::CAP_PERIODIC_AGE)
            .unwrap();

        // A fixed reading far enough from the real clock that the two can never
        // be confused for one another.
        const FAKE: i64 = 1_000_000_000;
        db.set_clock_for_tests(Arc::new(|| FAKE));
        let before = crate::util::now_nanos();
        db.put(&cf, b"k", b"v", Duration::ZERO).unwrap();
        db.flush_memtable(&cf).unwrap();
        let after = crate::util::now_nanos();

        let tables = cf.snapshot_ssts();
        assert_eq!(tables.len(), 1, "one flushed table");
        assert_eq!(
            tables[0].last_compaction_time,
            Some(FAKE),
            "periodic age state comes from the injected clock"
        );
        let entry_time = tables[0]
            .max_entry_time
            .expect("flush output always carries a mover age");
        assert!(
            entry_time >= before && entry_time <= after,
            "max_entry_time must still come from the real clock: {entry_time} \
             outside [{before}, {after}]"
        );
        assert_ne!(entry_time, FAKE);
        drop(cf);
        db.close().unwrap();
    }

    /// Without the capability there is no stamp at all: the manifest may not
    /// carry a field a reopen could not attribute to an enabled capability.
    #[test]
    fn flush_leaves_age_state_unset_without_the_capability() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("default", Default::default())
            .unwrap();
        db.put(&cf, b"k", b"v", Duration::ZERO).unwrap();
        db.flush_memtable(&cf).unwrap();
        assert!(cf
            .snapshot_ssts()
            .iter()
            .all(|t| t.last_compaction_time.is_none()));
        assert_eq!(db.format_capabilities(), 0);
        drop(cf);
        db.close().unwrap();
    }

    /// `num_compaction_threads` workers share one scan. Without this CAS every
    /// one of them would walk the same levels and enqueue the same family each
    /// derived interval — exactly the mistake the part mover's guard prevents.
    #[test]
    fn periodic_running_cas_admits_one_worker() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let inner = db.inner.clone();
        let entered = Arc::new(AtomicUsize::new(0));
        let start = Arc::new(std::sync::Barrier::new(4));
        // Every thread has attempted the CAS before any winner releases, which
        // is what makes this test about exclusion rather than about timing.
        let attempted = Arc::new(std::sync::Barrier::new(4));

        let mut workers = Vec::new();
        for _ in 0..4 {
            let inner = inner.clone();
            let entered = entered.clone();
            let start = start.clone();
            let attempted = attempted.clone();
            workers.push(std::thread::spawn(move || {
                start.wait();
                let won = inner
                    .periodic_running
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok();
                if won {
                    entered.fetch_add(1, Ordering::SeqCst);
                }
                attempted.wait();
                if won {
                    inner.periodic_running.store(false, Ordering::SeqCst);
                }
            }));
        }
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(
            entered.load(Ordering::SeqCst),
            1,
            "exactly one worker may run the pass at a time"
        );
        // And the guard is released, so the next interval can scan again.
        assert!(!inner.periodic_running.load(Ordering::SeqCst));
        db.close().unwrap();
    }

    /// Task 8: with `num_compaction_threads` workers racing the guarded block,
    /// one interval produces ONE enqueue, not one per worker.
    ///
    /// A unit test, because the observation is what `run_periodic_scan` puts on
    /// the compact channel and no integration test can see that. The interval
    /// is an hour, so the derived cadence is fifteen minutes and the real
    /// worker cannot scan underneath the race; eligibility comes from the fake
    /// clock instead.
    #[test]
    fn periodic_scan_enqueues_cf_once_per_interval() {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::new(dir.path().to_str().unwrap());
        opts.num_compaction_threads = 4;
        let db = DB::open(opts).unwrap();
        let cf = db
            .create_column_family(
                "default",
                crate::config::ColumnFamilyConfig {
                    periodic_compaction_interval: Duration::from_secs(3600),
                    // One L0 file never trips the capacity trigger, so the only
                    // thing that can enqueue this family is the periodic scan.
                    l1_file_count_trigger: 16,
                    ..Default::default()
                },
            )
            .unwrap();
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(1_000_000_000_000));
        let handle = clock.clone();
        db.set_clock_for_tests(Arc::new(move || handle.load(Ordering::SeqCst)));
        db.put(&cf, b"k", b"v", Duration::ZERO).unwrap();
        db.flush_memtable(&cf).unwrap();
        db.enable_format_capabilities(crate::format::CAP_PERIODIC_AGE)
            .unwrap();
        // Two hours on: the flushed table is an interval past its stamp.
        clock.fetch_add(7_200_000_000_000, Ordering::SeqCst);

        // Four workers reach the guarded block at the same instant, exactly as
        // `compact_worker` runs it.
        let inner = db.inner.clone();
        let enqueued = Arc::new(AtomicUsize::new(0));
        let scans = Arc::new(AtomicUsize::new(0));
        let start = Arc::new(std::sync::Barrier::new(4));
        let attempted = Arc::new(std::sync::Barrier::new(4));
        let mut workers = Vec::new();
        for _ in 0..4 {
            let inner = inner.clone();
            let enqueued = enqueued.clone();
            let scans = scans.clone();
            let start = start.clone();
            let attempted = attempted.clone();
            workers.push(std::thread::spawn(move || {
                start.wait();
                let won = inner
                    .periodic_running
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok();
                if won {
                    scans.fetch_add(1, Ordering::SeqCst);
                    enqueued.fetch_add(inner.run_periodic_scan(), Ordering::SeqCst);
                }
                attempted.wait();
                if won {
                    inner.periodic_running.store(false, Ordering::SeqCst);
                }
            }));
        }
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(scans.load(Ordering::SeqCst), 1, "one scan, not four");
        assert_eq!(
            enqueued.load(Ordering::SeqCst),
            1,
            "one interval enqueues the family once, not once per worker"
        );
        drop(cf);
        db.close().unwrap();
    }

    /// Without the capability the scan enqueues nothing at all, whatever the
    /// interval says: no table can carry a stamp, so nothing is eligible.
    #[test]
    fn periodic_scan_enqueues_nothing_without_the_capability() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family(
                "default",
                crate::config::ColumnFamilyConfig {
                    periodic_compaction_interval: Duration::from_secs(3600),
                    l1_file_count_trigger: 16,
                    ..Default::default()
                },
            )
            .unwrap();
        db.put(&cf, b"k", b"v", Duration::ZERO).unwrap();
        db.flush_memtable(&cf).unwrap();
        db.set_clock_for_tests(Arc::new(|| i64::MAX / 2));
        assert_eq!(db.inner.run_periodic_scan(), 0);
        drop(cf);
        db.close().unwrap();
    }

    /// The derived cadence is `interval / 4`, clamped so a seconds-long
    /// interval cannot spin the worker and a month-long one still gets looked
    /// at often enough to bound the reclaim lag.
    #[test]
    fn periodic_check_interval_is_a_clamped_quarter() {
        assert_eq!(
            periodic_check_interval(Duration::from_secs(3600)),
            Duration::from_secs(900)
        );
        assert_eq!(
            periodic_check_interval(Duration::from_secs(600)),
            Duration::from_secs(150)
        );
        // Below the floor.
        assert_eq!(
            periodic_check_interval(Duration::from_secs(2)),
            Duration::from_secs(1)
        );
        assert_eq!(
            periodic_check_interval(Duration::from_millis(1)),
            Duration::from_secs(1)
        );
        // Above the ceiling.
        assert_eq!(
            periodic_check_interval(Duration::from_secs(30 * 24 * 3600)),
            Duration::from_secs(15 * 60)
        );
        assert_eq!(
            periodic_check_interval(Duration::from_secs(4 * 3600)),
            Duration::from_secs(15 * 60)
        );
    }

    /// The default costs one relaxed atomic load per worker tick and nothing
    /// else: no scan, no lock on the CF map.
    #[test]
    fn periodic_scan_is_disabled_by_default() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        assert_eq!(
            db.inner.periodic_check.load(Ordering::Relaxed),
            PERIODIC_DISABLED
        );
        let cf = db
            .create_column_family(
                "aged",
                crate::config::ColumnFamilyConfig {
                    periodic_compaction_interval: Duration::from_secs(600),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(
            db.inner.periodic_check.load(Ordering::Relaxed),
            Duration::from_secs(150).as_nanos() as u64,
            "creating a family arms the scan at its derived cadence"
        );
        drop(cf);
        db.close().unwrap();
    }

    /// `alter_column_family` moves the cadence both ways: the minimum over
    /// every live family, and disabled again once no family has an interval.
    #[test]
    fn altering_the_interval_recomputes_the_scan_cadence() {
        use crate::tuning::ColumnFamilyTuning;
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cadence = |db: &DB| db.inner.periodic_check.load(Ordering::Relaxed);
        let a = db
            .create_column_family("a", crate::config::ColumnFamilyConfig::default())
            .unwrap();
        let b = db
            .create_column_family("b", crate::config::ColumnFamilyConfig::default())
            .unwrap();
        let every = |secs| ColumnFamilyTuning::default().periodic_compaction_interval(Duration::from_secs(secs));
        let quarter = |secs: u64| Duration::from_secs(secs / 4).as_nanos() as u64;
        db.alter_column_family(&a, every(600)).unwrap();
        assert_eq!(cadence(&db), quarter(600), "set: armed");
        db.alter_column_family(&b, every(400)).unwrap();
        assert_eq!(cadence(&db), quarter(400), "shortened by another family");
        db.alter_column_family(&b, every(2000)).unwrap();
        assert_eq!(cadence(&db), quarter(600), "lengthened: back to the minimum");
        db.alter_column_family(&a, every(0)).unwrap();
        assert_eq!(cadence(&db), quarter(2000), "one family disabled");
        db.alter_column_family(&b, every(0)).unwrap();
        assert_eq!(cadence(&db), PERIODIC_DISABLED, "none left");
        drop((a, b));
        db.close().unwrap();
    }

    #[test]
    fn no_limiter_object_when_disabled() {
        // The default configuration must not allocate a limiter at all: the
        // rollback position for this feature is "one nil check per charge
        // point", not "a bucket that happens to be infinite".
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        assert!(db.inner.io_limiter.is_none());
        assert!(db.inner.ctx.io_limiter.is_none());
        db.close().unwrap();

        let mut opts = Options::new(dir.path().to_str().unwrap());
        opts.background_io_bytes_per_second = 1 << 20;
        let db = DB::open(opts).unwrap();
        assert!(db.inner.io_limiter.is_some());
        assert!(db.inner.ctx.io_limiter.is_some());
        db.close().unwrap();
    }

    #[test]
    fn no_deletion_worker_when_unpaced() {
        // The rollback position for review B: at rate 0 there is no channel and
        // no thread, and `remove_sst_file` unlinks on the caller's thread
        // exactly as it did before the worker existed.
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        assert!(db.inner.file_deletion.worker.is_none());
        let victim = dir.path().join("1.klog");
        std::fs::write(&victim, b"x").unwrap();
        db.inner.remove_sst_file(victim.to_str().unwrap(), 1 << 20);
        assert!(!victim.exists(), "unpaced deletion must unlink inline");
        db.close().unwrap();
    }

    #[test]
    fn retire_charges_metadata_minimum_for_empty_vlog() {
        // A CF with no separated values retires a `<id>.vlog` of zero bytes at
        // every compaction. Charging the literal 0 would make a storm of tiny
        // deletions free, and a storm of tiny deletions is exactly the thing
        // that saturates a device with metadata IO.
        let dir = tempfile::tempdir().unwrap();
        let recorder = Arc::new(crate::ioctrl::RecordingLimiter::default());
        let mut opts = Options::new(dir.path().to_str().unwrap());
        opts.obsolete_delete_bytes_per_second = 1 << 30; // paced, but not slow
        opts.io_limiter = Some(recorder.clone());
        let db = DB::open(opts).unwrap();
        let empty = dir.path().join("7.vlog");
        std::fs::write(&empty, b"").unwrap();
        db.inner.remove_sst_file(empty.to_str().unwrap(), 0);
        db.close().unwrap(); // drains the worker

        assert!(!empty.exists());
        let charges: Vec<u64> = recorder
            .charges()
            .into_iter()
            .filter(|(class, _)| *class == crate::ioctrl::IoClass::ObsoleteDelete)
            .map(|(_, bytes)| bytes)
            .collect();
        assert_eq!(
            charges,
            vec![DELETE_METADATA_BYTES],
            "a zero-byte retirement must still cost one metadata block"
        );
    }

    #[test]
    fn paused_deletion_defers_to_the_pending_list() {
        // Pause semantics are what checkpoint and backup rest on, and the
        // worker must not become a way around them: while a pause is held not
        // even a queued task may reach the filesystem.
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::new(dir.path().to_str().unwrap());
        opts.obsolete_delete_bytes_per_second = 1 << 30;
        let db = DB::open(opts).unwrap();
        let victim = dir.path().join("9.klog");
        std::fs::write(&victim, b"x").unwrap();
        {
            let _pause = db.inner.pause_deletions();
            db.inner.remove_sst_file(victim.to_str().unwrap(), 4096);
            std::thread::sleep(Duration::from_millis(50));
            assert!(victim.exists(), "a pause must defer even a paced deletion");
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while victim.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            !victim.exists(),
            "the last guard drop must drain the pending list"
        );
        db.close().unwrap();
    }

    #[test]
    fn poison_does_not_hang_the_deletion_worker() {
        // Lives in-module because tripping the fail-stop flag needs the
        // crate-private poison handle. A worker parked on a one-byte-per-second
        // bucket outlives any test — and, in production, would hold up close on
        // a database that has already given up on durability.
        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::new(dir.path().to_str().unwrap());
        opts.obsolete_delete_bytes_per_second = 1; // ~4096 seconds per file
        let db = DB::open(opts).unwrap();
        let victim = dir.path().join("11.klog");
        std::fs::write(&victim, b"x").unwrap();
        db.inner.remove_sst_file(victim.to_str().unwrap(), 1 << 20);
        // Give the worker time to actually park on the bucket.
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            victim.exists(),
            "the worker should still be waiting on credit"
        );

        let started = std::time::Instant::now();
        db.inner.fail_stop("test-induced".to_string());
        db.inner.drain_deletions();
        let drained_in = started.elapsed();

        assert!(!victim.exists(), "poison must release the parked worker");
        assert!(
            drained_in < Duration::from_secs(30),
            "poison must wake the deletion worker; drain took {drained_in:?}"
        );
        db.close().unwrap();
    }

    #[test]
    fn database_instance_ids_are_monotonic_and_unique() {
        let dir = tempfile::tempdir().unwrap();
        let mut previous = 0;
        let mut seen = std::collections::HashSet::new();
        for _ in 0..32 {
            let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
            let id = db.inner.instance_id;
            assert_ne!(id, 0);
            assert!(id > previous, "database identities must be monotonic");
            assert!(seen.insert(id), "database identity {id} was reused");
            previous = id;
            db.close().unwrap();
        }
    }

    #[test]
    fn flush_memtable_waits_only_for_target_cf() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let a = db
            .create_column_family("a", ColumnFamilyConfig::default())
            .unwrap();
        let _b = db
            .create_column_family("b", ColumnFamilyConfig::default())
            .unwrap();
        db.put(&a, b"key", b"value", Duration::ZERO).unwrap();

        // Stand in for a queued flush belonging to B. The target-A wait must
        // complete without depending on this database-wide accounting entry.
        db.inner.pending_flush.fetch_add(1, Ordering::SeqCst);
        let (done_tx, done_rx) = crossbeam_channel::bounded(1);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                done_tx.send(db.flush_memtable(&a)).unwrap();
            });
            // Generous: the wait under test is unbounded without the fix, and
            // a rotation fsyncs each new WAL stripe's header, which a loaded
            // test machine can stretch well past a second.
            let completed = done_rx.recv_timeout(Duration::from_secs(20));
            // Always release the artificial work before asserting, so the old
            // implementation can exit and the scoped thread cannot deadlock.
            db.inner.pending_flush.fetch_sub(1, Ordering::SeqCst);
            assert!(
                completed.is_ok(),
                "flush_memtable(A) waited for unrelated CF B work"
            );
            completed.unwrap().unwrap();
        });
        db.close().unwrap();
    }

    #[test]
    fn flush_compaction_schedule_respects_style_trigger_and_close() {
        assert!(should_schedule_compaction(false, true, 0, 4, false));
        assert!(!should_schedule_compaction(false, false, 3, 4, false));
        // A flush that published fragments wakes the worker for the excise
        // pre-pass even with L0 below its trigger (1.2).
        assert!(should_schedule_compaction(false, false, 3, 4, true));
        assert!(should_schedule_compaction(false, false, 4, 4, false));
        assert!(!should_schedule_compaction(true, true, 8, 4, true));
    }

    #[test]
    fn wal_layout_validation_allows_empty_catalogs_and_matching_catalogs() {
        let empty = Manifest::default();
        assert!(validate_wal_layout(&empty, WalLayout::Unified).is_ok());

        let populated = Manifest {
            cfs: vec![CfManifest::default()],
            wal_layout: WalLayout::Unified,
            ..Manifest::default()
        };
        assert!(validate_wal_layout(&populated, WalLayout::Unified).is_ok());
    }

    #[test]
    fn wal_layout_validation_rejects_a_populated_mismatch() {
        let manifest = Manifest {
            cfs: vec![CfManifest::default()],
            wal_layout: WalLayout::PerColumnFamily,
            ..Manifest::default()
        };

        let err = validate_wal_layout(&manifest, WalLayout::Unified).unwrap_err();
        assert!(matches!(err, OndaError::InvalidArgs(message) if
            message == "WAL layout mismatch: database is PerColumnFamily, requested Unified"));
    }

    #[test]
    fn orphan_sweep_removes_only_known_tables_in_the_wrong_location() {
        let default = None;
        let cold = Some("cold".to_owned());

        assert!(sst_is_misplaced(None, None));
        assert!(!sst_is_misplaced(None, Some("cold")));
        assert!(!sst_is_misplaced(Some(&default), None));
        assert!(sst_is_misplaced(Some(&default), Some("cold")));
        assert!(!sst_is_misplaced(Some(&cold), Some("cold")));
        assert!(sst_is_misplaced(Some(&cold), None));
    }

    /// The two durability-inspection hooks: `column_family_config` reports the
    /// effective (reopen-faithful) config, and `wal_sync_count` counts only
    /// physical `sync_data` calls — zero under `SyncMode::None`, advancing per
    /// commit under `SyncMode::Full`.
    #[test]
    fn config_readback_and_physical_sync_count() {
        use crate::config::SyncMode;
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let lazy = db
            .create_column_family("lazy", ColumnFamilyConfig::default())
            .unwrap();
        db.put(&lazy, b"k", b"v", Duration::ZERO).unwrap();
        assert_eq!(
            db.column_family_config("lazy").unwrap().sync_mode,
            SyncMode::None
        );
        assert!(matches!(
            db.column_family_config("missing"),
            Err(OndaError::NotFound)
        ));
        // A None-mode commit performs no physical sync.
        assert_eq!(db.wal_sync_count(), 0);

        let durable_cfg = ColumnFamilyConfig {
            sync_mode: SyncMode::Full,
            ..ColumnFamilyConfig::default()
        };
        let durable = db.create_column_family("durable", durable_cfg).unwrap();
        assert_eq!(
            db.column_family_config("durable").unwrap().sync_mode,
            SyncMode::Full
        );
        db.put(&durable, b"k", b"v", Duration::ZERO).unwrap();
        let after_one = db.wal_sync_count();
        assert!(after_one >= 1, "a Full-mode commit must sync_data");
        db.put(&durable, b"k2", b"v", Duration::ZERO).unwrap();
        assert!(db.wal_sync_count() > after_one);
        db.close().unwrap();
    }

    #[test]
    fn poisoned_db_rejects_writes_allows_reads() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("default", ColumnFamilyConfig::default())
            .unwrap();
        db.put(&cf, b"k", b"v", Duration::ZERO).unwrap();
        assert!(db.poisoned().is_none());

        db.inner.poison.set("simulated fsync failure".into());

        match db.put(&cf, b"k2", b"v", Duration::ZERO) {
            Err(OndaError::Poisoned(m)) => assert!(m.contains("simulated")),
            other => panic!("expected Poisoned, got {other:?}"),
        }
        assert_eq!(db.poisoned().as_deref(), Some("simulated fsync failure"));
        // Reads keep working on a poisoned DB; only new commits are refused.
        assert_eq!(db.get(&cf, b"k").unwrap(), b"v");
        db.close().unwrap();
    }

    /// The enable path refuses a fail-stopped database *before* taking any
    /// lock, matching `Txn::commit`'s gate: a poisoned handle's manifest write
    /// would be the very failure that poisoned it.
    #[test]
    fn enable_on_poisoned_db_is_poisoned_error() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("default", ColumnFamilyConfig::default())
            .unwrap();
        db.inner.poison.set("simulated fsync failure".into());

        let err = db
            .enable_format_capabilities(crate::format::CAP_EXTENDED_RECORDS)
            .expect_err("a poisoned database cannot take a capability");
        assert!(matches!(err, OndaError::Poisoned(_)), "{err:?}");
        assert_eq!(db.format_capabilities(), 0);
        assert_eq!(db.inner.caps_durable.load(Ordering::SeqCst), 0);
        drop(cf);
    }

    /// A comparable engine's batch commit discarded the journal write error
    /// and published the batch to the memtable anyway, so a later successful
    /// sync falsely implied durability. The contract to pin: a commit that
    /// returns an error must not have published any of its writes.
    #[test]
    fn poisoned_txn_commit_does_not_publish() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("default", ColumnFamilyConfig::default())
            .unwrap();
        db.put(&cf, b"pre", b"v", Duration::ZERO).unwrap();

        let mut t = db.begin();
        t.put(&cf, b"staged", b"v", Duration::ZERO).unwrap();
        // The durability failure lands between buffering and commit.
        db.inner.poison.set("simulated wal failure".into());
        match t.commit() {
            Err(OndaError::Poisoned(_)) => {}
            other => panic!("commit on a poisoned db must fail, got {other:?}"),
        }
        match db.get(&cf, b"staged") {
            Err(OndaError::NotFound) => {}
            other => panic!("failed commit must not publish its writes, got {other:?}"),
        }
        assert_eq!(db.get(&cf, b"pre").unwrap(), b"v");
        let _ = db.close(); // close may surface the poison; must not panic
    }

    /// Batch CF creation must be semantically identical to N single creates —
    /// every family present, gettable, and recovered after reopen — while
    /// persisting the manifest exactly ONCE for the whole batch (the cold-boot
    /// fsync-storm fix: the manifest is a full rebuild over all CFs, so one
    /// persist after the batch records everything N per-CF persists would have).
    #[test]
    fn create_column_families_persists_manifest_once() {
        let dir = tempfile::tempdir().unwrap();
        let names = ["a", "b", "c", "d", "e"];
        {
            let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
            let before = db.inner.manifest_persist_count();
            let specs: Vec<(&str, ColumnFamilyConfig)> = names
                .iter()
                .map(|n| (*n, ColumnFamilyConfig::default()))
                .collect();
            let cfs = db.create_column_families(&specs).unwrap();
            assert_eq!(cfs.len(), names.len());
            // One persist for the whole batch, not one per CF.
            assert_eq!(db.inner.manifest_persist_count() - before, 1);
            // All families are live and usable immediately.
            for (i, n) in names.iter().enumerate() {
                assert!(db.get_column_family(n).is_some(), "missing {n}");
                db.put(&cfs[i], b"k", b"v", Duration::ZERO).unwrap();
            }
            db.close().unwrap();
        }
        // Reopen: every batched family recovered from the single manifest write.
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        for n in names {
            let cf = db
                .get_column_family(n)
                .unwrap_or_else(|| panic!("family {n} not recovered"));
            assert_eq!(db.get(&cf, b"k").unwrap(), b"v");
        }
        db.close().unwrap();
    }

    /// Micro-benchmark (ignored; run with
    /// `cargo test --release create_column_families_bench -- --ignored --nocapture`):
    /// times creating 11 CFs one-by-one vs. in a single batch on fresh dirs,
    /// isolating the manifest-fsync cost from process startup. Illustrates the
    /// cold-boot fix; not a pass/fail gate (fsync latency is machine-dependent).
    #[test]
    #[ignore]
    fn create_column_families_bench() {
        use std::time::Instant;
        let names: Vec<String> = (0..11).map(|i| format!("cf{i}")).collect();
        let trials = 8;
        let mut per_cf = Vec::new();
        let mut batched = Vec::new();
        for _ in 0..trials {
            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
            let t = Instant::now();
            for n in &names {
                db.create_column_family(n, ColumnFamilyConfig::default())
                    .unwrap();
            }
            per_cf.push(t.elapsed().as_secs_f64() * 1e3);
            db.close().unwrap();

            let dir = tempfile::tempdir().unwrap();
            let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
            let specs: Vec<(&str, ColumnFamilyConfig)> = names
                .iter()
                .map(|n| (n.as_str(), ColumnFamilyConfig::default()))
                .collect();
            let t = Instant::now();
            db.create_column_families(&specs).unwrap();
            batched.push(t.elapsed().as_secs_f64() * 1e3);
            db.close().unwrap();
        }
        let med = |mut v: Vec<f64>| {
            v.sort_by(|a, b| a.partial_cmp(b).unwrap());
            v[v.len() / 2]
        };
        println!(
            "11 CFs: per-CF create median {:.1} ms, batched median {:.1} ms (n={trials})",
            med(per_cf),
            med(batched)
        );
    }

    /// A batch that names an existing family, or repeats a name within itself,
    /// is rejected as a whole and writes nothing — no partial creation, no
    /// manifest persist.
    #[test]
    fn create_column_families_rejects_conflicts_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        db.create_column_family("existing", ColumnFamilyConfig::default())
            .unwrap();

        let before = db.inner.manifest_persist_count();
        // Collides with an existing family.
        let specs = [
            ("new1", ColumnFamilyConfig::default()),
            ("existing", ColumnFamilyConfig::default()),
        ];
        assert!(matches!(
            db.create_column_families(&specs),
            Err(OndaError::Exists(_))
        ));
        // Duplicate within the batch.
        let specs = [
            ("dup", ColumnFamilyConfig::default()),
            ("dup", ColumnFamilyConfig::default()),
        ];
        assert!(matches!(
            db.create_column_families(&specs),
            Err(OndaError::Exists(_))
        ));
        // Nothing was created and the manifest was never touched.
        assert!(db.get_column_family("new1").is_none());
        assert!(db.get_column_family("dup").is_none());
        assert_eq!(db.inner.manifest_persist_count() - before, 0);
        db.close().unwrap();
    }
}

/// A boundary of [`DB::clear_column_family_observed`], reported as it is
/// reached. A test lever, hence `doc(hidden)`.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClearPoint {
    /// The checks passed and the new id is chosen; the family's `detached`
    /// is about to be moved aside (`clear_journal`). Nothing has changed.
    Journaling,
    /// `detached` is the journal, durably; the catalog change is not made.
    Journaled,
    /// The publish step begins: with the edit log the catalog change is
    /// durable; without it the snapshot is written after this step.
    Publishing,
    /// The catalog change is durable in either catalog form and the new
    /// incarnation is registered; nothing of the old one is removed yet.
    /// The point yoloDB's harness crashes a writer at (spec semantics.md
    /// § Clearing a family).
    Durable,
    /// The old family's directory is gone.
    Wiped,
}
