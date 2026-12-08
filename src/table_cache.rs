//! A bounded cache of open SSTable readers — the `max_open_files` equivalent.
//!
//! # Why this exists
//!
//! Opening an SSTable eagerly loads its **block index** (one entry per data
//! block, each with a heap-allocated key) and its **bloom filter**, and both
//! stay resident for as long as the reader does. Before this cache existed,
//! `ColumnFamily::open` opened *every* table named in the manifest and never
//! closed one, so resident memory was proportional to **total stored bytes**
//! rather than to the working set — and it was paid at startup, whether or not
//! a table was ever read.
//!
//! Measured on a real 48 GiB store of 14,051 tables: 6.6 GB resident 12 s into
//! startup, 12 GB at 25 s and still opening. See spada `decisions.md` S-122.
//!
//! RocksDB has the same eager per-table load and is safe because of a bound
//! this engine did not have:
//!
//! > *"If `cache_index_and_filter_blocks` is false (which is default), the
//! > number of index/filter blocks is controlled by option `max_open_files`."*
//! > — [Memory usage in RocksDB](https://github.com/facebook/rocksdb/wiki/Memory-usage-in-RocksDB)
//!
//! That is exactly this: a bound on how many readers may be open at once, with
//! least-recently-used closure. It bounds memory **by count, independent of
//! store size**, which is the property neither a larger block size nor a
//! partitioned index gives.
//!
//! # Why a count is not enough
//!
//! A count bound assumes readers cost roughly the same. They do not. Per-reader
//! resident cost is proportional to the table's key count, and measured on
//! spada's staging cluster (2026-08-09) it varied about **30x** with segment
//! size alone: at 256-document segments a reader cost well under a megabyte; at
//! 8192-document segments about 20 MB. The count bound did not change, so the
//! memory it implied moved from a few hundred megabytes to roughly 10 GiB
//! (4096 readers x 20 MB) and repeatedly OOMed nodes. The operator had set a
//! number of readers; what they got was a wall whose height was decided by an
//! unrelated indexing parameter.
//!
//! So the cache carries a **byte budget** as well, and evicts until *both*
//! bounds hold. Bytes are the constraint an operator actually has; count is
//! kept because it still bounds file descriptors and per-reader fixed costs.
//! Either bound may be disabled independently — see [`TableCache::new`] and
//! [`TableCache::with_byte_budget`].
//!
//! # Why closing a reader is safe
//!
//! A reader is a pure, re-derivable view of an immutable file. Closing one
//! costs a re-open — a footer read plus an index and bloom decode — and cannot
//! change an answer. An in-flight caller holds an `Arc<Reader>`, so eviction
//! only drops the cache's reference; the reader lives until its last user is
//! done. Memory is therefore bounded by `max_open + concurrent in-flight
//! readers` — and, in bytes, by `max_open_bytes + the bytes of concurrent
//! in-flight readers`, not by the budget alone. That is the honest statement of
//! it: the budget bounds what the cache **pins**, not the process's peak.
//!
//! # What this deliberately does not do
//!
//! It does not partition the index. RocksDB's
//! [partitioned index/filters](https://github.com/facebook/rocksdb/wiki/Partitioned-Index-Filters)
//! exist for ~256 MiB tables whose monolithic index is megabytes; this engine's
//! tables average a few MiB, so at the default 4 KiB block size an index is
//! still modest compared with those tables. Index partitioning would buy
//! little here. The problem is table
//! **count**, not per-table index size.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;

use crate::cache::BlockCache;
use crate::comparator::ComparatorRef;
use crate::error::Result;
use crate::sst::Reader;
use crate::storage::Storage;

/// Default bound on simultaneously open SSTable readers.
///
/// 512 readers of a few MiB each is tens of megabytes of index and bloom —
/// comfortably inside a low-hundreds-of-MB budget — while being far more than
/// any single query's fan-out, so a warm workload rarely evicts. Raise it to
/// trade memory for fewer re-opens; there is no "unlimited" setting, because
/// unlimited is what this exists to remove.
pub const DEFAULT_MAX_OPEN_READERS: usize = 512;

/// Default byte budget for the resident cost of open readers: 1 GiB.
///
/// Chosen so the default is *bounded* rather than surprising. One GiB holds
/// roughly 50 large readers (~20 MB each, spada's 8192-document segments) or
/// about a thousand small ones (~1 MB, its 256-document segments) — so the
/// count bound stays the binding one for small tables, where it is a sensible
/// proxy, and the byte budget takes over exactly where the count bound stops
/// meaning anything. It is deliberately generous: it is a ceiling that stops a
/// node dying, not a working-set target.
///
/// Zero means "no byte bound", which is what the cache did before this existed.
pub const DEFAULT_MAX_OPEN_READER_BYTES: usize = 1 << 30;

/// Everything needed to (re)open one table's reader.
///
/// Held by the `SstHandle` instead of the reader itself, so the handle stays
/// cheap and the reader becomes a cache lookup.
#[derive(Debug)]
pub(crate) struct TableRef {
    pub klog: String,
    pub storage: Arc<dyn Storage>,
    pub bc: Arc<BlockCache>,
    pub file_id: u64,
    pub cmp: ComparatorRef,
    /// The owning family's live `max_cached_vlog_value_bytes`, shared with the
    /// family. Carried on the ref because the table cache opens readers
    /// lazily, long after the family that named the table is out of scope; an
    /// `Arc` rather than a copy so a reader opened after
    /// [`DB::alter_column_family`](crate::DB::alter_column_family) changes it
    /// gets the new value. Read once per open: the reader keeps what it was
    /// opened with.
    pub vlog_cache_limit: Arc<AtomicUsize>,
    /// Background-IO admission for reads served by this table's reader, or
    /// `None` when unlimited.
    pub io_limiter: Option<Arc<dyn crate::ioctrl::IoLimiter>>,
    /// The format family the table is decoded as (epoch 1, or a 0.9 table
    /// read through `legacy_onda`).
    pub format: crate::format::FormatProfile,
    /// The capability word the catalog declares for this table
    /// ([`SstMeta::table_caps`](crate::manifest::SstMeta::table_caps)), checked
    /// against the footer when the reader opens.
    pub catalog_caps: Option<u64>,
    /// The klog's size as the catalog records it ([`SstMeta::klog_size`](crate::manifest::SstMeta::klog_size)):
    /// the open passes it to the backend instead of asking (R1).
    pub klog_size: u64,
    /// The owning family's table-open policy (tail hint, learned hint,
    /// counters).
    pub open: Arc<crate::table_open::TableOpenPolicy>,
}

/// Refuse a table whose footer capability word disagrees with the one its
/// catalog declares. Both are checksummed, so a disagreement is a catalog that
/// names the wrong file (or a file swapped under it), never a torn write.
pub(crate) fn check_catalog_caps(
    reader: &Reader,
    catalog_caps: Option<u64>,
    file_id: u64,
) -> crate::error::Result<()> {
    match catalog_caps {
        Some(want) if want != reader.table_caps() => {
            Err(crate::error::OndaError::Corruption(format!(
                "table {file_id}: footer capability word {:#x} is not the catalog's {want:#x}",
                reader.table_caps()
            )))
        }
        _ => Ok(()),
    }
}

/// One cached reader with its second-chance bit.
struct Entry {
    reader: Arc<Reader>,
    /// Set on every hit, cleared by the eviction hand. A relaxed store is
    /// enough: the bit is a heuristic about recency, not a synchronization
    /// edge, and the reader itself is protected by the shard lock.
    referenced: AtomicBool,
    /// Resident cost of this reader, measured once at insert.
    ///
    /// It is fixed for the reader's lifetime — the index and bloom are decoded
    /// at open and never grow — so measuring once is exact, not an estimate,
    /// and it keeps the O(index entries) walk off the eviction path.
    bytes: usize,
}

/// The cache's view of one reader's resident cost: block index plus bloom.
///
/// Deliberately the same two terms [`TableCache::resident_breakdown`] reports,
/// so an operator comparing the budget against the breakdown sees numbers that
/// agree instead of two accountings that nearly do.
fn reader_bytes(reader: &Reader) -> usize {
    let (index, bloom, _entries) = reader.resident_breakdown();
    index + bloom
}

/// `(namespace, file id)`. File ids are unique within one database only; the
/// namespace is what keeps two databases leasing one
/// [`ReadResources`](crate::read_resources::ReadResources) apart. `0` for every
/// private cache.
type Key = (u64, u64);

struct Shard {
    open: HashMap<Key, Entry>,
}

/// How many independently locked shards the cache is split into.
///
/// The previous shape was one process-global `Mutex` whose hit path also
/// WROTE a recency tick — exclusive even on reads, shared by every column
/// family. Measured on an 8-core box: point-read throughput through the
/// engine was flat from 1 to 8 threads with SSTs present, and scaled 4.6x
/// with none — the difference was this lock. Sixteen shards with read-locked
/// hits is the same recipe the block cache already uses.
const SHARDS: usize = 16;

/// A bounded cache of open readers: sharded, second-chance (CLOCK) evicted.
///
/// A hit takes one shard **read** lock and one relaxed bit store. Opens and
/// evictions take the shard's write lock; the open itself (file I/O, index
/// and bloom decode) still happens outside any lock.
pub struct TableCache {
    core: Arc<Core>,
    /// This view's namespace; see [`Key`].
    ns: u64,
}

/// The storage behind one or more [`TableCache`] views: the bounds are global
/// to it, whichever view inserted a reader.
struct Core {
    shards: Vec<RwLock<Shard>>,
    /// Total open readers across shards — the bound is GLOBAL and exact
    /// (it is a memory contract, S-123), even though storage is sharded.
    open_count: AtomicUsize,
    max_open: AtomicUsize,
    /// Summed [`Entry::bytes`] of every cached reader. Maintained on insert and
    /// removal so the eviction loop reads one atomic instead of walking indexes.
    open_bytes: AtomicUsize,
    /// Byte budget; `0` disables the byte bound (S-161).
    max_bytes: AtomicUsize,
    opens: AtomicU64,
    hits: AtomicU64,
    closes: AtomicU64,
}

impl std::fmt::Debug for TableCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (open, _, _, _) = self.stats();
        f.debug_struct("TableCache")
            .field("ns", &self.ns)
            .field("open", &open)
            .field("max_open", &self.core.max_open.load(Ordering::Relaxed))
            .field("open_bytes", &self.core.open_bytes.load(Ordering::Relaxed))
            .field("max_bytes", &self.core.max_bytes.load(Ordering::Relaxed))
            .finish()
    }
}

impl TableCache {
    /// A cache bounded by reader **count** only.
    ///
    /// Kept byte-unbounded so its meaning has not changed; use
    /// [`TableCache::with_byte_budget`] to add the memory bound, which is what
    /// [`Options`](crate::Options) does by default.
    pub fn new(max_open: usize) -> TableCache {
        TableCache::with_byte_budget(max_open, 0)
    }

    /// A cache bounded by both reader count and total resident bytes.
    ///
    /// `max_bytes == 0` disables the byte bound; `max_open` has no "unlimited"
    /// value (it is clamped to at least one). Eviction runs until **both**
    /// bounds hold.
    pub fn with_byte_budget(max_open: usize, max_bytes: usize) -> TableCache {
        let core = Core {
            shards: (0..SHARDS)
                .map(|_| {
                    RwLock::new(Shard {
                        open: HashMap::new(),
                    })
                })
                .collect(),
            open_count: AtomicUsize::new(0),
            // Zero would mean "cache nothing", which turns every access into an
            // open; one is the smallest value that still makes progress.
            max_open: AtomicUsize::new(max_open.max(1)),
            open_bytes: AtomicUsize::new(0),
            max_bytes: AtomicUsize::new(max_bytes),
            opens: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            closes: AtomicU64::new(0),
        };
        TableCache {
            core: Arc::new(core),
            ns: 0,
        }
    }

    /// Another view of this cache's storage, keyed under namespace `ns`.
    pub(crate) fn namespaced(&self, ns: u64) -> TableCache {
        TableCache {
            core: Arc::clone(&self.core),
            ns,
        }
    }

    fn shard_index(&self, file_id: u64) -> usize {
        // file_ids are sequential, so modulo spreads them evenly; the namespace
        // offset keeps two databases' table 1 off the same shard.
        (file_id.wrapping_add(self.ns.wrapping_mul(7)) as usize) % SHARDS
    }

    fn shard(&self, file_id: u64) -> &RwLock<Shard> {
        &self.core.shards[self.shard_index(file_id)]
    }

    /// `(open readers, opens, hits, closes)`.
    pub fn stats(&self) -> (usize, u64, u64, u64) {
        let open = self.core.open_count.load(Ordering::Relaxed);
        (
            open,
            self.core.opens.load(Ordering::Relaxed),
            self.core.hits.load(Ordering::Relaxed),
            self.core.closes.load(Ordering::Relaxed),
        )
    }

    /// `(bytes held by cached readers, byte budget)`; a budget of `0` means the
    /// byte bound is off.
    ///
    /// The occupancy is the running sum maintained on insert and eviction, so
    /// this is O(1) — unlike [`resident_breakdown`](Self::resident_breakdown),
    /// which recomputes it by walking every index. The two agree by
    /// construction; they are measured the same way.
    pub fn byte_stats(&self) -> (usize, usize) {
        (
            self.core.open_bytes.load(Ordering::Relaxed),
            self.core.max_bytes.load(Ordering::Relaxed),
        )
    }

    pub fn set_max_open(&self, max_open: usize) {
        self.core.max_open.store(max_open.max(1), Ordering::Relaxed);
        self.evict_to_bound(0);
    }

    /// Change the byte budget at runtime; `0` turns the byte bound off.
    ///
    /// Lowering it evicts on the spot rather than waiting for the next insert —
    /// a memory limit that takes hold only on the next read is not a limit
    /// during the incident you set it in.
    pub fn set_max_bytes(&self, max_bytes: usize) {
        self.core.max_bytes.store(max_bytes, Ordering::Relaxed);
        self.evict_to_bound(0);
    }

    /// The reader for `t`, opening it if it is not resident.
    ///
    /// The open happens **outside** the lock: it is file I/O plus an index and
    /// bloom decode, and holding a lock across it would serialize every
    /// cold read on this shard behind one another. The cost is that two
    /// threads racing on the same cold table may both open it; one insert wins
    /// and the loser's reader is simply dropped, which is cheaper than the
    /// convoy.
    pub(crate) fn get(&self, t: &TableRef) -> Result<Arc<Reader>> {
        {
            let shard = self.shard(t.file_id).read();
            if let Some(e) = shard.open.get(&(self.ns, t.file_id)) {
                e.referenced.store(true, Ordering::Relaxed);
                self.core.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(Arc::clone(&e.reader));
            }
        }

        // `Reader::open` already yields an `Arc`.
        let limit = t.vlog_cache_limit.load(Ordering::SeqCst);
        let open = t.open.options_for(&*t.storage, t.klog_size);
        let reader = Reader::open_with_options(
            &t.klog,
            Arc::clone(&t.storage),
            Arc::clone(&t.bc),
            t.file_id,
            t.cmp.clone(),
            limit,
            t.io_limiter.clone(),
            t.format,
            &open,
        )?;
        check_catalog_caps(&reader, t.catalog_caps, t.file_id)?;
        self.core.opens.fetch_add(1, Ordering::Relaxed);

        let mut shard = self.shard(t.file_id).write();
        // The family's limit changed while this reader was opening: the
        // `ColumnFamily::evict_cached_readers` pass may already have swept
        // this shard, so caching the reader would keep the old limit until an
        // unrelated eviction. Serve this one caller from it and leave the slot
        // for the next open. Exact: the change is stored before that pass
        // takes this lock. The reader is pinned for the same reason an evicted
        // one held by a caller is (`evict_one_shard`): no cache entry exists
        // through which a retirement of the table could pin it.
        if t.vlog_cache_limit.load(Ordering::SeqCst) != limit
            && !shard.open.contains_key(&(self.ns, t.file_id))
        {
            drop(shard);
            reader.pin_files();
            return Ok(reader);
        }
        // A racing thread may have inserted first; prefer the resident one so
        // both callers share a single decode.
        let out = match shard.open.get(&(self.ns, t.file_id)) {
            Some(e) => {
                e.referenced.store(true, Ordering::Relaxed);
                Arc::clone(&e.reader)
            }
            None => {
                // Measured before the insert so the shard lock is not held
                // across the index walk any longer than the insert needs.
                let bytes = reader_bytes(&reader);
                shard.open.insert(
                    (self.ns, t.file_id),
                    Entry {
                        reader: Arc::clone(&reader),
                        referenced: AtomicBool::new(true),
                        bytes,
                    },
                );
                self.core.open_count.fetch_add(1, Ordering::Relaxed);
                self.core.open_bytes.fetch_add(bytes, Ordering::Relaxed);
                reader
            }
        };
        drop(shard);
        self.evict_to_bound(self.shard_index(t.file_id));
        Ok(out)
    }

    /// Drop `file_id` from the cache, returning its reader if it was open.
    ///
    /// The caller closes what comes back. A table that was never opened, or has
    /// already been evicted, needs no close — which is the point of returning
    /// an `Option` rather than opening one in order to close it.
    pub(crate) fn close(&self, file_id: u64) -> Option<Arc<Reader>> {
        let mut shard = self.shard(file_id).write();
        let out = shard.open.remove(&(self.ns, file_id)).map(|e| {
            self.core.open_bytes.fetch_sub(e.bytes, Ordering::Relaxed);
            e.reader
        });
        if out.is_some() {
            self.core.open_count.fetch_sub(1, Ordering::Relaxed);
        }
        out
    }

    /// Drop `file_id`'s reader from the cache as an ordinary eviction would:
    /// a reader someone still holds (an open iterator, a read in flight) keeps
    /// working, with its files pinned so a later retirement of the table
    /// cannot pull them from under it, and is never closed here. The next
    /// `get` opens a fresh reader.
    pub(crate) fn evict(&self, file_id: u64) {
        let removed = {
            let mut shard = self.shard(file_id).write();
            let removed = shard.open.remove(&(self.ns, file_id));
            if let Some(e) = &removed {
                self.core.open_bytes.fetch_sub(e.bytes, Ordering::Relaxed);
                self.core.open_count.fetch_sub(1, Ordering::Relaxed);
                self.core.closes.fetch_add(1, Ordering::Relaxed);
            }
            removed
        };
        // Outside the lock, as in `evict_one_shard`: pinning may open a file.
        if let Some(e) = removed {
            if Arc::strong_count(&e.reader) > 1 {
                e.reader.pin_files();
            }
        }
    }

    /// Drop every reader of namespace `ns`, returning them for the caller to
    /// close. Not counted as evictions.
    pub(crate) fn purge_namespace(&self, ns: u64) -> Vec<Arc<Reader>> {
        self.purge(|key| key.0 == ns)
    }

    /// Drop every reader of every namespace sharing this storage.
    pub(crate) fn purge_all(&self) -> Vec<Arc<Reader>> {
        self.purge(|_| true)
    }

    fn purge(&self, doomed: impl Fn(&Key) -> bool) -> Vec<Arc<Reader>> {
        let mut out = Vec::new();
        for shard in &self.core.shards {
            let mut s = shard.write();
            let keys: Vec<Key> = s.open.keys().filter(|k| doomed(k)).copied().collect();
            for k in keys {
                if let Some(e) = s.open.remove(&k) {
                    self.core.open_bytes.fetch_sub(e.bytes, Ordering::Relaxed);
                    self.core.open_count.fetch_sub(1, Ordering::Relaxed);
                    out.push(e.reader);
                }
            }
        }
        out
    }

    /// `(resident, index, bloom, open readers, index entries)` across the
    /// readers **currently open**.
    ///
    /// Only open readers count, and that is the honest measure: a closed table
    /// holds nothing. Opening every table to total up its index would be the
    /// bug this cache exists to fix, performed by the instrument meant to
    /// detect it.
    pub fn resident_breakdown(&self) -> (usize, usize, usize, usize, usize) {
        let mut out = (0usize, 0usize, 0usize, 0usize, 0usize);
        for shard in &self.core.shards {
            let s = shard.read();
            for e in s.open.values() {
                let (idx, bloom, entries) = e.reader.resident_breakdown();
                out.0 += idx + bloom;
                out.1 += idx;
                out.2 += bloom;
                out.3 += 1;
                out.4 += entries;
            }
        }
        out
    }

    /// Is either GLOBAL bound exceeded?
    ///
    /// The byte bound stops at the last reader on purpose. A budget smaller
    /// than a single reader would otherwise empty the cache on every insert and
    /// re-open on every access, turning a memory ceiling into a livelock; one
    /// resident reader is the smallest state that still makes progress, exactly
    /// as `max_open` is clamped to one. An operator who sets a budget below one
    /// table's index gets one table's index, and the honest place to see that is
    /// [`byte_stats`](Self::byte_stats), which will read above the budget.
    fn over_bound(&self) -> bool {
        let open = self.core.open_count.load(Ordering::Relaxed);
        if open > self.core.max_open.load(Ordering::Relaxed) {
            return true;
        }
        let max_bytes = self.core.max_bytes.load(Ordering::Relaxed);
        max_bytes > 0 && open > 1 && self.core.open_bytes.load(Ordering::Relaxed) > max_bytes
    }

    /// Give one shard a CLOCK visit and evict exactly one reader when it is
    /// non-empty. Returns whether the global bounds made progress.
    fn evict_one_shard(&self, shard_index: usize) -> bool {
        let mut shard = self.core.shards[shard_index].write();
        if shard.open.is_empty() {
            return false;
        }
        let mut victim = None;
        for (id, entry) in &shard.open {
            if entry.referenced.swap(false, Ordering::Relaxed) {
                continue;
            }
            victim = Some(*id);
            break;
        }
        // If every reader used its second chance, evict one anyway so a
        // lowering of the bound takes effect immediately.
        let victim: Option<Key> = victim.or_else(|| shard.open.keys().next().copied());
        let Some(victim) = victim else {
            return false;
        };
        // The cache drops its `Arc`; a caller mid-read still holds one. These
        // counters therefore describe what the cache pins, not process peak.
        let removed = shard.open.remove(&victim);
        if let Some(entry) = &removed {
            self.core.open_bytes.fetch_sub(entry.bytes, Ordering::Relaxed);
        }
        self.core.open_count.fetch_sub(1, Ordering::Relaxed);
        self.core.closes.fetch_add(1, Ordering::Relaxed);
        drop(shard);
        // A reader evicted while a caller still holds it can no longer be
        // reached by `SstHandle::close`, so a later retirement of its table
        // could not pin it — and its holder (an open iterator) would lose the
        // files the moment they are unlinked. Pin it now, outside the lock
        // (it may open a file). The descriptors live only as long as that
        // holder does.
        if let Some(entry) = removed {
            if Arc::strong_count(&entry.reader) > 1 {
                entry.reader.pin_files();
            }
        }
        true
    }

    /// Enforce the GLOBAL bounds — count and bytes — rotating across shards
    /// from `start`.
    ///
    /// Second-chance per visit: an entry referenced since the last sweep is
    /// spared once (bit cleared); a shard whose entries were all spared
    /// falls back to evicting an arbitrary one, so progress is guaranteed.
    /// Shard locks are taken one at a time — never nested — so this cannot
    /// deadlock against `get`.
    ///
    /// Victim choice is by recency, not by size: evicting the largest reader
    /// would free the budget fastest but would keep re-opening the table most
    /// expensive to open. Recency is the right proxy for what the workload will
    /// ask for next, and the loop simply runs until the bytes fit.
    fn evict_to_bound(&self, start: usize) {
        let mut spin = 0usize;
        while self.over_bound() {
            let mut evicted = false;
            for off in 0..SHARDS {
                if self.evict_one_shard((start + off) % SHARDS) {
                    evicted = true;
                    break;
                }
            }
            spin += 1;
            // Racing readers can re-insert while we evict; give up after a
            // bounded number of rounds rather than convoy — the next insert
            // resumes enforcement.
            if !evicted || spin > 4096 {
                break;
            }
        }
    }
}
