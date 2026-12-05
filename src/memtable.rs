//! Sharded, MVCC, comparator-ordered in-memory write buffer.
//!
//! The memtable is split into [`NUM_SHARDS`] independent lock-free skip lists
//! (`crossbeam_skiplist::SkipMap`).  All versions of a given user key hash to the
//! same shard, so point reads touch a single shard and writers to different
//! shards never contend.
//!
//! Keys are stored as *internal keys* (`user_key || !seq` big-endian) ordered by
//! `(user_key ascending, seq descending)` using the column family's comparator,
//! so a point read for `read_seq` is a single `lower_bound` to the newest visible
//! version.
//!
//! Ordered *read* iteration ([`Memtable::iter`]) is **lazy**: [`LazyMemIter`]
//! runs a k-way merge directly over the (already sorted) shard skip lists, one
//! persistent crossbeam cursor per shard, so constructing an iterator is
//! `O(shards)` — independent of the number of live entries.  This matters because
//! a scan reading a single record used to pay for cloning and sorting the whole
//! memtable up front.  The [`snapshot`](Memtable::snapshot) materialization path
//! is retained for flush.  Under `arena-memtable` the read iterator is the
//! equally lazy [`LazyArenaIter`]; backward steps re-seek with a skip-list
//! descent since arena nodes have no back links.

use std::cmp::Ordering;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering as AtOrd};
use std::sync::Arc;

// Per thread, not process-wide: the tests that read it assert what *their*
// iteration materialized, and a process-global count also saw every other test
// of the same binary running in parallel (a spurious 1 under load).
#[cfg(debug_assertions)]
thread_local! {
    static SNAPSHOT_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Reset the calling thread's debug-build snapshot materialization counter.
#[doc(hidden)]
#[cfg(debug_assertions)]
pub fn reset_snapshot_calls() {
    SNAPSHOT_CALLS.with(|c| c.set(0));
}

/// Read the calling thread's debug-build snapshot materialization counter.
#[doc(hidden)]
#[cfg(debug_assertions)]
pub fn snapshot_calls() -> usize {
    SNAPSHOT_CALLS.with(|c| c.get())
}

#[cfg(not(feature = "arena-memtable"))]
use crossbeam_skiplist::map::Entry as SkipEntry;
#[cfg(not(feature = "arena-memtable"))]
use crossbeam_skiplist::SkipMap;
#[cfg(not(feature = "arena-memtable"))]
use std::ops::Bound;

use self_cell::self_cell;

use crate::comparator::ComparatorRef;
// The arena memtable keeps its own flag bytes on its nodes, so the SkipMap
// paths that read these bits are compiled out under `arena-memtable`.
#[cfg_attr(feature = "arena-memtable", allow(unused_imports))]
use crate::format::flags;
#[cfg(not(feature = "arena-memtable"))]
use crate::format::{self, make_internal_key};

#[cfg(feature = "arena-memtable")]
use crate::memtable_arena::ArenaShard;

/// Number of independent shards.
///
/// Every ordered read (scan/peek) must merge ALL shards — a `lower_bound`
/// probe per shard per seek — so the shard count is a direct multiplier on
/// iterator construction cost, while writes only need enough shards to keep
/// committer collisions rare. Profiling the queue-peek workload showed 70% of
/// reader CPU in the 256-way `lower_bound` fan-out; 16 shards recovered a 5.9x
/// range-scan throughput gain for ~3% (noise-level) write cost at 4 threads.
pub const NUM_SHARDS: usize = 16;

/// The selected per-shard storage: a lock-free `crossbeam-skiplist` by default,
/// or an arena-backed skip list under `arena-memtable`.
#[cfg(not(feature = "arena-memtable"))]
type ShardImpl = SkipMap<IKey, Val>;
#[cfg(feature = "arena-memtable")]
type ShardImpl = ArenaShard;

/// Internal key: `user_key || !seq` (big-endian), ordered via the comparator.
/// `cmp` is `None` for plain byte-wise ordering (the default), so the hot
/// skip-list comparisons use an inlined slice compare with no per-key `Arc`
/// clone and no virtual call.
#[cfg(not(feature = "arena-memtable"))]
#[derive(Clone)]
struct IKey {
    ik: Box<[u8]>,
    cmp: Option<ComparatorRef>,
}

#[cfg(not(feature = "arena-memtable"))]
mod skipmap_key {
    use super::*;

    impl IKey {
        pub(super) fn new(user_key: &[u8], seq: u64, cmp: &ComparatorRef) -> IKey {
            IKey {
                ik: make_internal_key(user_key, seq).into_boxed_slice(),
                cmp: if cmp.is_bytewise() {
                    None
                } else {
                    Some(cmp.clone())
                },
            }
        }
    }

    impl Ord for IKey {
        fn cmp(&self, other: &Self) -> Ordering {
            let (ua, sa) = format::split_internal_key(&self.ik);
            let (ub, sb) = format::split_internal_key(&other.ik);
            let key_ord = match &self.cmp {
                None => ua.cmp(ub),
                Some(c) => c.compare(ua, ub),
            };
            key_ord.then_with(|| sb.cmp(&sa)) // seq descending
        }
    }
    impl PartialOrd for IKey {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }
    impl PartialEq for IKey {
        fn eq(&self, other: &Self) -> bool {
            self.cmp(other) == Ordering::Equal
        }
    }
    impl Eq for IKey {}
}

/// Stored value payload.
#[cfg(not(feature = "arena-memtable"))]
#[derive(Clone)]
struct Val {
    value: Vec<u8>,
    ttl: i64,
    flags: u8,
    /// Record kind, narrowed to a byte: kinds are bounded by
    /// [`MAX_ASSIGNABLE_KIND`](crate::format::MAX_ASSIGNABLE_KIND) (63), and
    /// the byte lands in `Val`'s existing padding, so carrying it costs
    /// nothing per entry.
    kind: u8,
}

/// A decoded memtable record (snapshot copy).
#[derive(Debug, Clone)]
pub struct Entry {
    pub user_key: Vec<u8>,
    pub value: Vec<u8>,
    pub seq: u64,
    pub ttl: i64,
    /// Record kind; see [`crate::wal::Record::kind`].
    pub kind: u64,
}

impl Entry {
    #[inline]
    pub fn tombstone(&self) -> bool {
        self.kind == crate::format::KIND_DELETE || self.kind == crate::format::KIND_SINGLE_DELETE
    }
    #[inline]
    pub fn single_delete(&self) -> bool {
        self.kind == crate::format::KIND_SINGLE_DELETE
    }
    #[inline]
    pub fn is_merge(&self) -> bool {
        self.kind == crate::format::KIND_MERGE
    }
}

/// Result of a memtable point read.
#[derive(Debug, Clone)]
pub struct Lookup {
    pub value: Vec<u8>,
    pub seq: u64,
    pub found: bool,
    pub deleted: bool,
    /// Kind of the version this lookup resolved to, or [`KIND_PUT`] when
    /// nothing was found. A merge operand reports `deleted == false` and a
    /// value that is an *operand*, not a record: only the merge-aware read path
    /// (which asks for a whole chain instead) may interpret it.
    ///
    /// [`KIND_PUT`]: crate::format::KIND_PUT
    pub kind: u64,
}

impl Default for Lookup {
    fn default() -> Lookup {
        Lookup {
            value: Vec::new(),
            seq: 0,
            found: false,
            deleted: false,
            kind: crate::format::KIND_PUT,
        }
    }
}

/// A sharded MVCC memtable.
pub struct Memtable {
    shards: Vec<ShardImpl>,
    cmp: ComparatorRef,
    approx_size: AtomicI64,
    num_entries: AtomicI64,
    max_seq: AtomicU64,
    /// Smallest sequence of any point entry inserted, `u64::MAX` while empty.
    ///
    /// Normally the oldest thing in a memtable is newer than every table, but
    /// an ingestion carries the sequence reserved at its *start*, so a
    /// memtable can hold versions older than a table installed below it. A
    /// bottom compaction reads this to know how far it may drop history
    /// (`compaction::outside_floor`). Range deletes are not counted: an older
    /// delete above the compaction cannot be uncovered by anything it drops.
    min_seq: AtomicU64,
    /// Word-granular atomic bloom over user keys: point reads skip the
    /// shard skip-list descend entirely on a definite miss (in read-mostly
    /// workloads the vast majority of gets don't hit the memtable but were
    /// paying a full O(log n) probe each). One 64-bit word per key — a
    /// single cache line touched — with [`FILTER_BITS_PER_KEY`] bits set,
    /// derived from the same xxh3 hash that routes the shard.
    ///
    /// Allocated lazily on the first insert: transient memtables (e.g. the
    /// per-iterator transaction overlay) must not pay the 512 KiB
    /// alloc+zero — that showed up as a large per-scan cost.
    filter: std::sync::OnceLock<MemFilter>,
    /// Range tombstones (1.2), beside the point shards rather than inside
    /// them: a lookup for `k` must find *every* covering span, and sharding by
    /// start key scatters exactly the spans that could cover a given key.
    ///
    /// Empty until the first `delete_range`, and `is_empty` is one relaxed load
    /// — the zero-cost gate a family that never uses the feature pays.
    ranges: crate::range_tombstone::RangeTombstoneSet,
}

/// Bits set per key within its filter word.
const FILTER_BITS_PER_KEY: u32 = 4;
/// Filter size in 64-bit words (2^16 words = 512 KiB of bits). At the default
/// 64 MiB write buffer (~250-500k entries) this keeps the word-collision
/// false-positive rate in the low percent — a false positive just means one
/// wasted shard probe, exactly the pre-filter-less behavior.
const FILTER_WORDS: usize = 1 << 16;

struct MemFilter {
    words: Vec<AtomicU64>,
}

impl MemFilter {
    fn new() -> MemFilter {
        MemFilter {
            words: (0..FILTER_WORDS).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    /// Word index + bit mask for `h` (the key's xxh3). The word is chosen by
    /// the high hash bits (shard routing uses the low ones), the in-word bits
    /// by successive 6-bit slices.
    #[inline]
    fn word_and_mask(h: u64) -> (usize, u64) {
        let w = ((h >> 24) as usize) & (FILTER_WORDS - 1);
        let mut mask = 0u64;
        let mut x = h;
        for _ in 0..FILTER_BITS_PER_KEY {
            mask |= 1u64 << (x & 63);
            x >>= 6;
        }
        (w, mask)
    }

    #[inline]
    fn insert(&self, h: u64) {
        let (w, mask) = Self::word_and_mask(h);
        // Check-before-write: once the bits are set (hot keys re-written many
        // times), the insert is a pure load — no cache-line invalidation
        // traffic between writer cores and the readers polling the filter.
        let cur = self.words[w].load(AtOrd::Relaxed);
        if cur & mask != mask {
            self.words[w].fetch_or(mask, AtOrd::Relaxed);
        }
    }

    #[inline]
    fn may_contain(&self, h: u64) -> bool {
        let (w, mask) = Self::word_and_mask(h);
        self.words[w].load(AtOrd::Relaxed) & mask == mask
    }
}

impl std::fmt::Debug for Memtable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Memtable")
            .field("entries", &self.num_entries.load(AtOrd::Relaxed))
            .field("approx_size", &self.approx_size.load(AtOrd::Relaxed))
            .finish()
    }
}

#[inline]
fn key_hash(user_key: &[u8]) -> u64 {
    // xxh3 processes the whole key in wide lanes — measurably cheaper than a
    // byte-at-a-time FNV on every put/get. Routing only needs in-process
    // consistency, so the hash choice is not a format concern. The same hash
    // feeds the shard index and the memtable pre-filter.
    xxhash_rust::xxh3::xxh3_64(user_key)
}

#[inline]
fn shard_of(h: u64) -> usize {
    ((h ^ (h >> 32)) & (NUM_SHARDS as u64 - 1)) as usize
}

pub(crate) fn flag_bits(tombstone: bool, single_delete: bool, ttl: i64) -> u8 {
    crate::format::debug_check_entry_flags(tombstone, single_delete, false);
    crate::format::normalized_entry_flags(tombstone, single_delete, ttl != 0, false)
}

/// The flag byte for one record `kind`, with its TTL bit.
///
/// A merge operand carries no tombstone bit and (v1) no TTL, so it reduces to
/// `0` — the same byte a plain put with no expiry produces. The kind is what
/// tells the two apart, and it is stored beside the flags.
#[inline]
pub(crate) fn flag_bits_for_kind(kind: u64, ttl: i64) -> u8 {
    use crate::format::{KIND_DELETE, KIND_SINGLE_DELETE};
    flag_bits(
        kind == KIND_DELETE || kind == KIND_SINGLE_DELETE,
        kind == KIND_SINGLE_DELETE,
        ttl,
    )
}

impl Memtable {
    /// Create an empty memtable ordering user keys with `cmp`.
    pub fn new(cmp: ComparatorRef) -> Arc<Memtable> {
        let ranges = crate::range_tombstone::RangeTombstoneSet::new(cmp.clone());
        Self::with_ranges(cmp, ranges)
    }

    /// Create the shared memtable of the unified layout: every key and every
    /// range bound carries its family's 8-byte id ahead of the user key.
    ///
    /// Point entries are ordered by their bytes, as they always were — a point
    /// is found by exact lookup and a family's slice is re-sorted before it is
    /// iterated or flushed, so the 8-byte prefix shortcut stays valid here
    /// (invariant 7). Range tombstones are not: an interval means something
    /// only in the order it was drawn in, so the range set orders each
    /// family's spans by that family's comparator, looked up in `families`.
    pub(crate) fn unified(
        families: Arc<crate::range_tombstone::FamilyComparators>,
    ) -> Arc<Memtable> {
        Self::with_ranges(
            crate::comparator::default_comparator(),
            crate::range_tombstone::RangeTombstoneSet::prefixed(families),
        )
    }

    fn with_ranges(
        cmp: ComparatorRef,
        ranges: crate::range_tombstone::RangeTombstoneSet,
    ) -> Arc<Memtable> {
        #[cfg(not(feature = "arena-memtable"))]
        let shards = (0..NUM_SHARDS).map(|_| SkipMap::new()).collect();
        #[cfg(feature = "arena-memtable")]
        let shards = (0..NUM_SHARDS)
            .map(|_| ArenaShard::new(cmp.clone()))
            .collect();
        Arc::new(Memtable {
            shards,
            cmp,
            approx_size: AtomicI64::new(0),
            num_entries: AtomicI64::new(0),
            max_seq: AtomicU64::new(0),
            min_seq: AtomicU64::new(u64::MAX),
            filter: std::sync::OnceLock::new(),
            ranges,
        })
    }

    /// This memtable's range tombstones.
    #[inline]
    pub fn ranges(&self) -> &crate::range_tombstone::RangeTombstoneSet {
        &self.ranges
    }

    /// Record a range delete of `[start, end)` at `seq`.
    ///
    /// In a [`unified`](Self::unified) memtable both bounds carry the family's
    /// 8-byte id, as its point keys do; the interval is the family's own.
    ///
    /// Deliberately not routed through `after_insert`: a span is not an entry,
    /// it does not enlarge the point stream, and counting it toward
    /// `approx_size` would make a handful of bulk deletes rotate a nearly
    /// empty memtable. It does advance `max_seq`, which flush and recovery
    /// read as "the newest thing in here".
    pub fn add_range(&self, start: &[u8], end: &[u8], seq: u64) {
        self.ranges.add(start, end, seq);
        self.max_seq.fetch_max(seq, AtOrd::Relaxed);
    }

    /// The comparator used by this memtable.
    pub fn comparator(&self) -> &ComparatorRef {
        &self.cmp
    }

    /// Insert a new version of `user_key`.  `ttl` is an absolute Unix-nanosecond
    /// expiry, or `0` for none.  `seq` must be unique per key and monotonic.
    pub fn put(
        &self,
        user_key: &[u8],
        value: Vec<u8>,
        seq: u64,
        ttl: i64,
        kind: u64,
    ) {
        let fl = flag_bits_for_kind(kind, ttl);
        let h = key_hash(user_key);
        self.filter.get_or_init(MemFilter::new).insert(h);
        let shard = &self.shards[shard_of(h)];
        let added = user_key.len() + value.len() + 64;
        #[cfg(not(feature = "arena-memtable"))]
        shard.insert(
            IKey::new(user_key, seq, &self.cmp),
            Val {
                value,
                ttl,
                flags: fl,
                kind: kind as u8,
            },
        );
        #[cfg(feature = "arena-memtable")]
        shard.put(user_key, &value, seq, ttl, fl, kind as u8);
        self.after_insert(added, seq);
    }

    /// Like [`put`](Self::put) but with a borrowed value (the commit path writes
    /// straight out of the transaction buffer; the memtable copies internally).
    pub fn put_ref(
        &self,
        user_key: &[u8],
        value: &[u8],
        seq: u64,
        ttl: i64,
        kind: u64,
    ) {
        let fl = flag_bits_for_kind(kind, ttl);
        let h = key_hash(user_key);
        self.filter.get_or_init(MemFilter::new).insert(h);
        let shard = &self.shards[shard_of(h)];
        let added = user_key.len() + value.len() + 64;
        #[cfg(not(feature = "arena-memtable"))]
        shard.insert(
            IKey::new(user_key, seq, &self.cmp),
            Val {
                value: value.to_vec(),
                ttl,
                flags: fl,
                kind: kind as u8,
            },
        );
        #[cfg(feature = "arena-memtable")]
        shard.put(user_key, value, seq, ttl, fl, kind as u8);
        self.after_insert(added, seq);
    }

    #[inline]
    fn after_insert(&self, added: usize, seq: u64) {
        self.approx_size.fetch_add(added as i64, AtOrd::Relaxed);
        self.num_entries.fetch_add(1, AtOrd::Relaxed);
        self.note_min_seq(seq);
        let mut cur = self.max_seq.load(AtOrd::Relaxed);
        while seq > cur {
            match self
                .max_seq
                .compare_exchange_weak(cur, seq, AtOrd::Relaxed, AtOrd::Relaxed)
            {
                Ok(_) => break,
                Err(c) => cur = c,
            }
        }
    }

    /// Insert a whole committed batch. Records are grouped by shard so each
    /// shard's writer lock is taken once per batch (not per record), nodes are
    /// prepared outside the locks, and the shared size/count/max-seq counters —
    /// contended cache lines under multi-threaded commits — are updated once.
    pub fn put_batch(&self, recs: &[crate::wal::RecordRef<'_>]) {
        let n = recs.len();
        if n == 0 {
            return;
        }
        if n == 1 {
            let r = &recs[0];
            self.put_ref(r.key, r.value, r.seq, r.ttl, r.kind);
            return;
        }

        // Counting-sort record indices into per-shard runs (setting the
        // pre-filter as we hash each key).
        let mut shard_idx: Vec<u16> = Vec::with_capacity(n);
        let mut counts = [0u32; NUM_SHARDS];
        let filter = self.filter.get_or_init(MemFilter::new);
        for r in recs {
            let h = key_hash(r.key);
            filter.insert(h);
            let s = shard_of(h);
            shard_idx.push(s as u16);
            counts[s] += 1;
        }
        let mut cursor = [0u32; NUM_SHARDS];
        let mut acc = 0u32;
        for (c, cnt) in cursor.iter_mut().zip(counts.iter()) {
            *c = acc;
            acc += cnt;
        }
        let starts = cursor;
        let mut order: Vec<u32> = vec![0; n];
        for (i, &s) in shard_idx.iter().enumerate() {
            let s = s as usize;
            order[cursor[s] as usize] = i as u32;
            cursor[s] += 1;
        }

        let mut added = 0usize;
        let mut batch_max = 0u64;
        let mut batch_min = u64::MAX;
        for r in recs {
            added += r.key.len() + r.value.len() + 64;
            if r.seq > batch_max {
                batch_max = r.seq;
            }
            batch_min = batch_min.min(r.seq);
        }

        for s in 0..NUM_SHARDS {
            let (lo, hi) = (starts[s] as usize, cursor[s] as usize);
            if lo == hi {
                continue;
            }
            let group = &order[lo..hi];
            #[cfg(feature = "arena-memtable")]
            self.shards[s].put_group(recs, group);
            #[cfg(not(feature = "arena-memtable"))]
            for &i in group {
                let r = &recs[i as usize];
                let fl = flag_bits_for_kind(r.kind, r.ttl);
                self.shards[s].insert(
                    IKey::new(r.key, r.seq, &self.cmp),
                    Val {
                        value: r.value.to_vec(),
                        ttl: r.ttl,
                        flags: fl,
                        kind: r.kind as u8,
                    },
                );
            }
        }

        self.approx_size.fetch_add(added as i64, AtOrd::Relaxed);
        self.num_entries.fetch_add(n as i64, AtOrd::Relaxed);
        self.note_min_seq(batch_min);
        let mut cur = self.max_seq.load(AtOrd::Relaxed);
        while batch_max > cur {
            match self
                .max_seq
                .compare_exchange_weak(cur, batch_max, AtOrd::Relaxed, AtOrd::Relaxed)
            {
                Ok(_) => break,
                Err(c) => cur = c,
            }
        }
    }

    /// Resolve `user_key` as of `read_seq`.  `now_nanos` is the current time for
    /// TTL expiry evaluation.
    #[cfg_attr(feature = "arena-memtable", allow(clippy::needless_return))]
    pub fn get(&self, user_key: &[u8], read_seq: u64, now_nanos: i64) -> Lookup {
        // Cold-read fast path: a fresh (or drained) memtable holds nothing, so
        // skip the shard hash entirely — it hashes the whole key.
        if self.num_entries.load(AtOrd::Relaxed) == 0 {
            return Lookup::default();
        }
        let h = key_hash(user_key);
        // Definite miss: skip the shard descend entirely (one cache line).
        // An uninitialized filter means nothing was ever inserted.
        match self.filter.get() {
            None => return Lookup::default(),
            Some(f) if !f.may_contain(h) => return Lookup::default(),
            _ => {}
        }
        let shard = &self.shards[shard_of(h)];
        #[cfg(feature = "arena-memtable")]
        {
            return shard.get(user_key, read_seq, now_nanos);
        }
        #[cfg(not(feature = "arena-memtable"))]
        {
            let probe = IKey::new(user_key, read_seq, &self.cmp);
            let entry = match shard.lower_bound(std::ops::Bound::Included(&probe)) {
                Some(e) => e,
                None => return Lookup::default(),
            };
            let (uk, seq) = format::split_internal_key(&entry.key().ik);
            if self.cmp.compare(uk, user_key) != Ordering::Equal {
                return Lookup::default();
            }
            let v = entry.value();
            if v.flags & flags::TOMBSTONE != 0 {
                return Lookup {
                    seq,
                    found: true,
                    deleted: true,
                    kind: u64::from(v.kind),
                    ..Default::default()
                };
            }
            if v.ttl != 0 && v.ttl <= now_nanos {
                return Lookup {
                    seq,
                    found: true,
                    deleted: true,
                    kind: u64::from(v.kind),
                    ..Default::default()
                };
            }
            Lookup {
                value: v.value.clone(),
                seq,
                found: true,
                deleted: false,
                kind: u64::from(v.kind),
            }
        }
    }

    /// Approximate in-memory footprint in bytes.
    pub fn approx_size(&self) -> i64 {
        self.approx_size.load(AtOrd::Relaxed)
    }

    /// Walk every version of `user_key` visible at `read_seq`, newest first,
    /// calling `f(seq, kind, value)` until it returns `false` or the key's
    /// versions run out. `value` is `None` for a tombstone or an expired entry.
    ///
    /// The merge-aware read path needs the *chain* of versions, not just the
    /// newest one: an operand only becomes a value once folded against
    /// everything below it, and one memtable can hold several operands of the
    /// same key. [`get`](Self::get) stays exactly as it was — a family with no
    /// merge operator never calls this.
    #[cfg_attr(feature = "arena-memtable", allow(clippy::needless_return))]
    pub fn chain(
        &self,
        user_key: &[u8],
        read_seq: u64,
        now_nanos: i64,
        f: impl FnMut(u64, u64, Option<&[u8]>) -> bool,
    ) {
        if self.num_entries.load(AtOrd::Relaxed) == 0 {
            return;
        }
        let h = key_hash(user_key);
        match self.filter.get() {
            None => return,
            Some(filter) if !filter.may_contain(h) => return,
            _ => {}
        }
        let shard = &self.shards[shard_of(h)];
        #[cfg(feature = "arena-memtable")]
        {
            return shard.chain(user_key, read_seq, now_nanos, f);
        }
        #[cfg(not(feature = "arena-memtable"))]
        {
            let mut f = f;
            let probe = IKey::new(user_key, read_seq, &self.cmp);
            let mut cursor = shard.lower_bound(std::ops::Bound::Included(&probe));
            while let Some(entry) = cursor {
                let (uk, seq) = format::split_internal_key(&entry.key().ik);
                if self.cmp.compare(uk, user_key) != Ordering::Equal {
                    return;
                }
                let v = entry.value();
                let dead = v.flags & flags::TOMBSTONE != 0 || (v.ttl != 0 && v.ttl <= now_nanos);
                let value = if dead { None } else { Some(v.value.as_slice()) };
                if !f(seq, u64::from(v.kind), value) {
                    return;
                }
                cursor = entry.next();
            }
        }
    }

    /// Number of versioned entries stored.
    pub fn num_entries(&self) -> i64 {
        self.num_entries.load(AtOrd::Relaxed)
    }

    /// Largest sequence number inserted.
    pub fn max_seq(&self) -> u64 {
        self.max_seq.load(AtOrd::Relaxed)
    }

    /// Smallest sequence of any point entry inserted, or `None` while there is
    /// none. See the field for why compaction needs it.
    pub fn min_seq(&self) -> Option<u64> {
        let s = self.min_seq.load(AtOrd::Relaxed);
        (s != u64::MAX).then_some(s)
    }

    /// Lower `min_seq` to `seq`. Commits arrive in roughly ascending order, so
    /// after the first insert this is one relaxed load and a compare that
    /// fails: the shared line is read, not written.
    #[inline]
    fn note_min_seq(&self, seq: u64) {
        if seq < self.min_seq.load(AtOrd::Relaxed) {
            self.min_seq.fetch_min(seq, AtOrd::Relaxed);
        }
    }

    /// Whether the memtable holds no entries.
    /// Whether this memtable holds neither a point entry nor a range
    /// tombstone. Rotation and flush use it, so a memtable holding only range
    /// deletes must not report empty — its spans would be dropped.
    pub fn is_empty_including_ranges(&self) -> bool {
        self.is_empty() && self.ranges.is_empty()
    }

    pub fn is_empty(&self) -> bool {
        self.num_entries.load(AtOrd::Relaxed) == 0
    }

    /// Materialize all live entries in internal order
    /// (user key ascending, sequence descending).
    pub fn snapshot(&self) -> Vec<Entry> {
        #[cfg(debug_assertions)]
        SNAPSHOT_CALLS.with(|c| c.set(c.get() + 1));
        let mut out = Vec::with_capacity(self.num_entries.load(AtOrd::Relaxed).max(0) as usize);
        #[cfg(not(feature = "arena-memtable"))]
        for shard in &self.shards {
            for e in shard.iter() {
                let (uk, seq) = format::split_internal_key(&e.key().ik);
                let v = e.value();
                out.push(Entry {
                    user_key: uk.to_vec(),
                    value: v.value.clone(),
                    seq,
                    ttl: v.ttl,
                    kind: u64::from(v.kind),
                });
            }
        }
        #[cfg(feature = "arena-memtable")]
        for shard in &self.shards {
            shard.collect(&mut out);
        }
        // The concatenated shard runs are each pre-sorted; the stable sort
        // merges them. Byte-wise ordering uses the inlined slice comparison
        // instead of a virtual comparator call per comparison (~20 per entry).
        if self.cmp.is_bytewise() {
            out.sort_by(|a, b| a.user_key.cmp(&b.user_key).then_with(|| b.seq.cmp(&a.seq)));
        } else {
            out.sort_by(|a, b| {
                self.cmp
                    .compare(&a.user_key, &b.user_key)
                    .then_with(|| b.seq.cmp(&a.seq))
            });
        }
        out
    }

    /// A bidirectional, seekable read iterator over a consistent MVCC view.
    ///
    /// Default build: lazy — a [`LazyMemIter`] k-way merge over the shard skip
    /// lists, `O(shards)` to construct (no per-entry cloning or sorting).  Later
    /// inserts the cursors may physically observe are invisible under the
    /// caller's `read_seq` filter; see [`LazyMemIter`] for the argument.
    ///
    /// `arena-memtable` build: the same lazy k-way merge over the arena
    /// shards ([`LazyArenaIter`]) — backward steps re-seek via a skip-list
    /// descent (`O(log n)`) since arena nodes have no back links.
    #[cfg(not(feature = "arena-memtable"))]
    pub fn iter(self: &Arc<Self>) -> MemIter {
        LazyMemIter::new(self.clone())
    }

    /// See [`iter`](Self::iter) — lazy merge over the arena shards.
    #[cfg(feature = "arena-memtable")]
    pub fn iter(self: &Arc<Self>) -> MemIter {
        LazyArenaIter::new(self.clone())
    }

    /// A zero-materialization merge over all shards in internal order, for the
    /// flush path: keys and values are borrowed straight from the arena nodes
    /// instead of copied into a sorted `Vec<Entry>`.
    #[cfg(feature = "arena-memtable")]
    pub(crate) fn flush_merge(&self) -> FlushMerge<'_> {
        let cursors: Vec<crate::memtable_arena::ShardCursor<'_>> = self
            .shards
            .iter()
            .map(|s| s.cursor())
            .filter(|c| c.valid())
            .collect();
        FlushMerge::new(cursors, self.cmp.clone())
    }
}

/// The read-iterator type exposed to [`iterator::ChildIter`](crate::iterator):
/// the lazy shard-merge by default, the lazy-forward arena merge under the
/// fast path. Both expose the same inherent methods.
#[cfg(not(feature = "arena-memtable"))]
pub type MemIter = LazyMemIter;
#[cfg(feature = "arena-memtable")]
pub type MemIter = LazyArenaIter;

// ===========================================================================
// Lazy read iterator (default, `crossbeam-skiplist` build)
// ===========================================================================

/// A persistent cursor over one shard's skip list. Holds a `crossbeam` entry,
/// which is a bidirectional cursor: `move_next`/`move_prev` follow the level-0
/// links in `O(1)` and leave the entry pinned by refcount, and (re-)seeks go
/// through the shard's `lower_bound`/`upper_bound`. Keys/values are borrowed
/// straight from the pinned node — no copy at the shard level.
#[cfg(not(feature = "arena-memtable"))]
struct ShardCur<'a> {
    map: &'a SkipMap<IKey, Val>,
    /// `None` once stepped past an end (or seeked to an empty result).
    cur: Option<SkipEntry<'a, IKey, Val>>,
}

#[cfg(not(feature = "arena-memtable"))]
impl<'a> ShardCur<'a> {
    #[inline]
    fn valid(&self) -> bool {
        self.cur.is_some()
    }
    /// The current entry. Callers gate on [`valid`](Self::valid).
    #[inline]
    fn entry(&self) -> &SkipEntry<'a, IKey, Val> {
        self.cur.as_ref().unwrap()
    }
    #[inline]
    fn ik(&self) -> &[u8] {
        &self.entry().key().ik
    }
    #[inline]
    fn user_key(&self) -> &[u8] {
        format::user_key(&self.entry().key().ik)
    }
    #[inline]
    fn seq(&self) -> u64 {
        format::seq(&self.entry().key().ik)
    }
    #[inline]
    fn val(&self) -> &Val {
        self.entry().value()
    }
    #[inline]
    fn seek_first(&mut self) {
        self.cur = self.map.front();
    }
    #[inline]
    fn seek_last(&mut self) {
        self.cur = self.map.back();
    }
    /// First entry `>= probe` in internal order.
    #[inline]
    fn seek_ge(&mut self, probe: &IKey) {
        self.cur = self.map.lower_bound(Bound::Included(probe));
    }
    /// Last entry `<= probe` in internal order.
    #[inline]
    fn seek_le(&mut self, probe: &IKey) {
        self.cur = self.map.upper_bound(Bound::Included(probe));
    }
    /// First entry strictly `> probe` (used when reversing to forward).
    #[inline]
    fn seek_gt(&mut self, probe: &IKey) {
        self.cur = self.map.lower_bound(Bound::Excluded(probe));
    }
    /// Last entry strictly `< probe` (used when reversing to backward).
    #[inline]
    fn seek_lt(&mut self, probe: &IKey) {
        self.cur = self.map.upper_bound(Bound::Excluded(probe));
    }
    #[inline]
    fn step_next(&mut self) {
        if let Some(e) = &mut self.cur {
            // `move_next` returns false at the end and leaves `e` on the last
            // node; mark the cursor exhausted so `valid()` reports it.
            if !e.move_next() {
                self.cur = None;
            }
        }
    }
    #[inline]
    fn step_prev(&mut self) {
        if let Some(e) = &mut self.cur {
            if !e.move_prev() {
                self.cur = None;
            }
        }
    }
}

/// Lazy k-way merge over the memtable's [`NUM_SHARDS`] shard skip lists in
/// internal order (user key ascending, seq descending). Every shard contributes
/// a persistent [`ShardCur`]; positioning them all is `O(shards)`, never
/// `O(entries)`.
///
/// Bidirectional in the LevelDB style: `dir` selects a min-heap (forward) or a
/// max-heap (backward) keyed by internal order. Reversing direction repositions
/// every non-top cursor relative to the current key (see
/// [`flip_to_forward`](Self::flip_to_forward)/[`flip_to_backward`](Self::flip_to_backward)),
/// so arbitrary `next`/`prev` interleaving matches a random-access cursor over
/// the sorted sequence — i.e. the old materialized `snapshot()` `Vec`.
///
/// ## Snapshot consistency under concurrent writers
///
/// The cursors read the live, lock-free skip lists, so they may physically see
/// entries inserted *after* the iterator was built. That is harmless:
///
/// * Sequence numbers are monotonic and become visible only via the gap-free
///   `visible` cursor, so a reader's `read_seq` implies every seq `<= read_seq`
///   was already published (hence already in the memtable) before `read_seq` was
///   observed. Any entry inserted *after* iterator construction therefore has
///   `seq > read_seq`.
/// * This merge does no seq filtering itself — it yields *every* version, exactly
///   as the snapshot path did. The public
///   [`Iterator`](crate::iterator::Iterator) collapses versions and drops
///   `seq > read_seq` during `advance_forward`/`advance_backward`. So a
///   later-inserted version is either skipped outright (its whole user key is a
///   phantom with only `seq > read_seq`) or shadowed by the visible older
///   version. Either way the visible result equals what a point-in-time snapshot
///   at `read_seq` would have produced.
///
/// Immutable memtables are sealed (no writer ever, per the rotation protocol),
/// so iteration over them is trivially stable; only the active memtable can grow.
#[cfg(not(feature = "arena-memtable"))]
struct MemMerge<'a> {
    shards: Vec<ShardCur<'a>>,
    /// Indices into `shards` of the currently valid cursors, kept as a binary
    /// heap under the active direction (`heap[0]` is the merge top).
    heap: Vec<usize>,
    /// `+1` forward (min-heap), `-1` backward (max-heap).
    dir: i8,
    cmp: ComparatorRef,
    bytewise: bool,
}

#[cfg(not(feature = "arena-memtable"))]
impl<'a> MemMerge<'a> {
    fn new(mem: &'a Arc<Memtable>) -> MemMerge<'a> {
        let cmp = mem.cmp.clone();
        let bytewise = cmp.is_bytewise();
        let shards = mem
            .shards
            .iter()
            .map(|s| ShardCur { map: s, cur: None })
            .collect();
        MemMerge {
            shards,
            heap: Vec::new(),
            dir: 1,
            cmp,
            bytewise,
        }
    }

    #[inline]
    fn key_seq(&self, i: usize) -> (&[u8], u64) {
        format::split_internal_key(self.shards[i].ik())
    }

    /// Does cursor `a` sort before cursor `b` under the active direction? Uses
    /// the inlined 8-byte prefix compare for byte-wise orderings.
    fn before(&self, a: usize, b: usize) -> bool {
        let (uka, sa) = self.key_seq(a);
        let (ukb, sb) = self.key_seq(b);
        let key_ord = if self.bytewise {
            match crate::sst::key_prefix8(uka).cmp(&crate::sst::key_prefix8(ukb)) {
                Ordering::Equal => uka.cmp(ukb),
                ord => ord,
            }
        } else {
            self.cmp.compare(uka, ukb)
        };
        // Higher seq sorts first in internal (forward) order.
        let ord = key_ord.then_with(|| sb.cmp(&sa));
        if self.dir >= 0 {
            ord.is_lt()
        } else {
            ord.is_gt()
        }
    }

    fn heap_down(&mut self, mut i: usize) {
        let n = self.heap.len();
        loop {
            let (l, r) = (2 * i + 1, 2 * i + 2);
            let mut best = i;
            if l < n && self.before(self.heap[l], self.heap[best]) {
                best = l;
            }
            if r < n && self.before(self.heap[r], self.heap[best]) {
                best = r;
            }
            if best == i {
                break;
            }
            self.heap.swap(i, best);
            i = best;
        }
    }

    fn rebuild(&mut self) {
        self.heap.clear();
        for (i, c) in self.shards.iter().enumerate() {
            if c.valid() {
                self.heap.push(i);
            }
        }
        if self.heap.len() > 1 {
            for i in (0..self.heap.len() / 2).rev() {
                self.heap_down(i);
            }
        }
    }

    fn seek_to_first(&mut self) {
        for c in &mut self.shards {
            c.seek_first();
        }
        self.dir = 1;
        self.rebuild();
    }

    fn seek_to_last(&mut self) {
        for c in &mut self.shards {
            c.seek_last();
        }
        self.dir = -1;
        self.rebuild();
    }

    fn seek_ge(&mut self, user_key: &[u8], seq: u64) {
        let probe = IKey::new(user_key, seq, &self.cmp);
        for c in &mut self.shards {
            c.seek_ge(&probe);
        }
        self.dir = 1;
        self.rebuild();
    }

    fn seek_le(&mut self, user_key: &[u8], seq: u64) {
        let probe = IKey::new(user_key, seq, &self.cmp);
        for c in &mut self.shards {
            c.seek_le(&probe);
        }
        self.dir = -1;
        self.rebuild();
    }

    fn next(&mut self) {
        if self.heap.is_empty() {
            return;
        }
        if self.dir < 0 {
            self.flip_to_forward();
            return;
        }
        let idx = self.heap[0];
        self.shards[idx].step_next();
        self.settle_top();
    }

    fn prev(&mut self) {
        if self.heap.is_empty() {
            return;
        }
        if self.dir > 0 {
            self.flip_to_backward();
            return;
        }
        let idx = self.heap[0];
        self.shards[idx].step_prev();
        self.settle_top();
    }

    /// After stepping the top cursor, restore the heap invariant (dropping the
    /// top if it went invalid).
    fn settle_top(&mut self) {
        if !self.shards[self.heap[0]].valid() {
            let last = self.heap.len() - 1;
            self.heap[0] = self.heap[last];
            self.heap.pop();
        }
        if !self.heap.is_empty() {
            self.heap_down(0);
        }
    }

    /// Reverse from backward to forward: put every non-top cursor at the first
    /// entry strictly after the current key, step the top forward, re-heap.
    fn flip_to_forward(&mut self) {
        let top = self.heap[0];
        let probe = {
            let (uk, s) = self.key_seq(top);
            IKey::new(uk, s, &self.cmp)
        };
        for (i, c) in self.shards.iter_mut().enumerate() {
            if i != top {
                c.seek_gt(&probe);
            }
        }
        self.shards[top].step_next();
        self.dir = 1;
        self.rebuild();
    }

    /// Reverse from forward to backward: symmetric to
    /// [`flip_to_forward`](Self::flip_to_forward).
    fn flip_to_backward(&mut self) {
        let top = self.heap[0];
        let probe = {
            let (uk, s) = self.key_seq(top);
            IKey::new(uk, s, &self.cmp)
        };
        for (i, c) in self.shards.iter_mut().enumerate() {
            if i != top {
                c.seek_lt(&probe);
            }
        }
        self.shards[top].step_prev();
        self.dir = -1;
        self.rebuild();
    }

    #[inline]
    fn valid(&self) -> bool {
        !self.heap.is_empty()
    }
    #[inline]
    fn top(&self) -> &ShardCur<'a> {
        &self.shards[self.heap[0]]
    }
}

#[cfg(not(feature = "arena-memtable"))]
self_cell!(
    struct MemMergeCell {
        owner: Arc<Memtable>,
        #[covariant]
        dependent: MemMerge,
    }
);

/// Bidirectional, seekable read iterator over the live memtable, lazily merging
/// its shard skip lists. Owns the `Arc<Memtable>` and holds shard cursors
/// borrowing from inside it (via [`self_cell`]); no `unsafe` in this crate.
///
/// Exposes the same inherent surface as [`MemIterator`] so both are drop-in for
/// [`iterator::ChildIter`](crate::iterator).
#[cfg(not(feature = "arena-memtable"))]
pub struct LazyMemIter {
    cell: MemMergeCell,
}

#[cfg(not(feature = "arena-memtable"))]
impl LazyMemIter {
    fn new(mem: Arc<Memtable>) -> LazyMemIter {
        LazyMemIter {
            cell: MemMergeCell::new(mem, |owner| MemMerge::new(owner)),
        }
    }

    pub fn valid(&self) -> bool {
        self.cell.borrow_dependent().valid()
    }
    pub fn seek_to_first(&mut self) {
        self.cell.with_dependent_mut(|_, m| m.seek_to_first());
    }
    pub fn seek_to_last(&mut self) {
        self.cell.with_dependent_mut(|_, m| m.seek_to_last());
    }
    /// Position at the newest version of the first user key `>= user_key`.
    pub fn seek(&mut self, user_key: &[u8]) {
        self.cell
            .with_dependent_mut(|_, m| m.seek_ge(user_key, u64::MAX));
    }
    pub fn seek_ge(&mut self, user_key: &[u8], seq: u64) {
        self.cell
            .with_dependent_mut(|_, m| m.seek_ge(user_key, seq));
    }
    pub fn seek_le(&mut self, user_key: &[u8], seq: u64) {
        self.cell
            .with_dependent_mut(|_, m| m.seek_le(user_key, seq));
    }
    pub fn next(&mut self) {
        self.cell.with_dependent_mut(|_, m| m.next());
    }
    pub fn prev(&mut self) {
        self.cell.with_dependent_mut(|_, m| m.prev());
    }

    pub fn user_key(&self) -> &[u8] {
        self.cell.borrow_dependent().top().user_key()
    }
    /// Zero-padded 8-byte prefix of the current user key (see
    /// `sst::iter::key_prefix8`).
    #[inline]
    pub(crate) fn key_prefix(&self) -> u64 {
        crate::sst::key_prefix8(self.user_key())
    }
    pub fn seq(&self) -> u64 {
        self.cell.borrow_dependent().top().seq()
    }
    pub fn ttl(&self) -> i64 {
        self.cell.borrow_dependent().top().val().ttl
    }
    pub fn is_tombstone(&self) -> bool {
        self.cell.borrow_dependent().top().val().flags & flags::TOMBSTONE != 0
    }
    /// Record kind of the current entry; see [`crate::wal::Record::kind`].
    #[inline]
    pub fn kind(&self) -> u64 {
        u64::from(self.cell.borrow_dependent().top().val().kind)
    }
    pub fn value(&self) -> Vec<u8> {
        self.cell.borrow_dependent().top().val().value.clone()
    }
    /// Borrow the current value without copying.
    pub fn value_ref(&self) -> &[u8] {
        &self.cell.borrow_dependent().top().val().value
    }
}

#[cfg(not(feature = "arena-memtable"))]
impl std::fmt::Debug for LazyMemIter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazyMemIter")
            .field("valid", &self.valid())
            .finish()
    }
}

/// K-way merge over sorted shard cursors (user key ascending, seq descending),
/// comparing cached 8-byte key prefixes first for byte-wise orderings.
#[cfg(feature = "arena-memtable")]
pub(crate) struct FlushMerge<'a> {
    cursors: Vec<crate::memtable_arena::ShardCursor<'a>>,
    heap: Vec<u32>, // indices into `cursors`
    cmp: ComparatorRef,
    bytewise: bool,
}

#[cfg(feature = "arena-memtable")]
impl<'a> FlushMerge<'a> {
    fn new(cursors: Vec<crate::memtable_arena::ShardCursor<'a>>, cmp: ComparatorRef) -> Self {
        let bytewise = cmp.is_bytewise();
        let mut m = FlushMerge {
            heap: (0..cursors.len() as u32).collect(),
            cursors,
            cmp,
            bytewise,
        };
        if m.heap.len() > 1 {
            for i in (0..m.heap.len() / 2).rev() {
                m.heap_down(i);
            }
        }
        m
    }

    #[inline]
    fn before(&self, a: u32, b: u32) -> bool {
        let (ca, cb) = (&self.cursors[a as usize], &self.cursors[b as usize]);
        let key_ord = if self.bytewise {
            match ca.key_prefix().cmp(&cb.key_prefix()) {
                std::cmp::Ordering::Equal => ca.user_key().cmp(cb.user_key()),
                ord => ord,
            }
        } else {
            self.cmp.compare(ca.user_key(), cb.user_key())
        };
        key_ord.then_with(|| cb.seq().cmp(&ca.seq())).is_lt()
    }

    fn heap_down(&mut self, mut i: usize) {
        let n = self.heap.len();
        loop {
            let (l, r) = (2 * i + 1, 2 * i + 2);
            let mut best = i;
            if l < n && self.before(self.heap[l], self.heap[best]) {
                best = l;
            }
            if r < n && self.before(self.heap[r], self.heap[best]) {
                best = r;
            }
            if best == i {
                break;
            }
            self.heap.swap(i, best);
            i = best;
        }
    }

    #[inline]
    pub(crate) fn valid(&self) -> bool {
        !self.heap.is_empty()
    }

    /// The current smallest cursor. Callers must check [`valid`](Self::valid).
    #[inline]
    pub(crate) fn top(&self) -> &crate::memtable_arena::ShardCursor<'a> {
        &self.cursors[self.heap[0] as usize]
    }

    pub(crate) fn advance(&mut self) {
        if self.heap.is_empty() {
            return;
        }
        let idx = self.heap[0] as usize;
        self.cursors[idx].advance();
        if !self.cursors[idx].valid() {
            let last = self.heap.len() - 1;
            self.heap[0] = self.heap[last];
            self.heap.pop();
        }
        if !self.heap.is_empty() {
            self.heap_down(0);
        }
    }
}

// ===========================================================================
// Lazy read iterator (`arena-memtable` build)
// ===========================================================================

/// Lazy, bidirectional k-way merge over the arena shards in internal order
/// (user key ascending, seq descending). Positioning is `O(shards · log n)`
/// — one skip-list descent per shard — never `O(entries)`. Forward steps
/// follow level-0 links in `O(1)`; backward steps re-seek the stepped shard
/// with a descent (`O(log n)`, the arena has no back links).
///
/// Direction handling mirrors [`MemMerge`]: `dir` selects a min-heap
/// (forward) or max-heap (backward), and reversing repositions every non-top
/// cursor relative to the current key. Snapshot consistency under concurrent
/// writers follows the same argument as [`MemMerge`]: arena nodes are
/// Acquire-published and never freed while the memtable is alive, and any
/// entry inserted after iterator construction has `seq > read_seq`, so the
/// public [`Iterator`](crate::iterator::Iterator) filters it.
#[cfg(feature = "arena-memtable")]
struct ArenaMerge<'a> {
    mem: &'a Memtable,
    /// One cursor per shard, parallel to `mem.shards` (invalid cursors stay
    /// in place; only `heap` membership tracks validity).
    cursors: Vec<crate::memtable_arena::ShardCursor<'a>>,
    /// Indices into `cursors` of the currently valid cursors, kept as a
    /// binary heap under the active direction (`heap[0]` is the merge top).
    heap: Vec<u32>,
    /// `+1` forward (min-heap), `-1` backward (max-heap).
    dir: i8,
    cmp: ComparatorRef,
    bytewise: bool,
}

#[cfg(feature = "arena-memtable")]
impl<'a> ArenaMerge<'a> {
    fn new(mem: &'a Memtable) -> ArenaMerge<'a> {
        let cmp = mem.cmp.clone();
        let bytewise = cmp.is_bytewise();
        ArenaMerge {
            mem,
            cursors: Vec::new(),
            heap: Vec::new(),
            dir: 1,
            cmp,
            bytewise,
        }
    }

    /// Does cursor `a` sort before cursor `b` under the active direction?
    /// Uses the cached 8-byte key prefix to decide most byte-wise comparisons.
    #[inline]
    fn before(&self, a: u32, b: u32) -> bool {
        let (ca, cb) = (&self.cursors[a as usize], &self.cursors[b as usize]);
        let key_ord = if self.bytewise {
            match ca.key_prefix().cmp(&cb.key_prefix()) {
                Ordering::Equal => ca.user_key().cmp(cb.user_key()),
                ord => ord,
            }
        } else {
            self.cmp.compare(ca.user_key(), cb.user_key())
        };
        // Higher seq sorts first in internal (forward) order.
        let ord = key_ord.then_with(|| cb.seq().cmp(&ca.seq()));
        if self.dir >= 0 {
            ord.is_lt()
        } else {
            ord.is_gt()
        }
    }

    fn heap_down(&mut self, mut i: usize) {
        let n = self.heap.len();
        loop {
            let (l, r) = (2 * i + 1, 2 * i + 2);
            let mut best = i;
            if l < n && self.before(self.heap[l], self.heap[best]) {
                best = l;
            }
            if r < n && self.before(self.heap[r], self.heap[best]) {
                best = r;
            }
            if best == i {
                break;
            }
            self.heap.swap(i, best);
            i = best;
        }
    }

    fn rebuild(&mut self) {
        self.heap.clear();
        for (i, c) in self.cursors.iter().enumerate() {
            if c.valid() {
                self.heap.push(i as u32);
            }
        }
        if self.heap.len() > 1 {
            for i in (0..self.heap.len() / 2).rev() {
                self.heap_down(i);
            }
        }
    }

    /// Re-seek every shard cursor with `f`, set direction, re-heap.
    #[inline]
    fn position_all<F>(&mut self, dir: i8, f: F)
    where
        F: Fn(&'a crate::memtable_arena::ArenaShard) -> crate::memtable_arena::ShardCursor<'a>,
    {
        let mem = self.mem;
        self.cursors.clear();
        self.cursors.extend(mem.shards.iter().map(f));
        self.dir = dir;
        self.rebuild();
    }

    fn seek_to_first(&mut self) {
        self.position_all(1, |s| s.cursor());
    }

    fn seek_to_last(&mut self) {
        self.position_all(-1, |s| s.cursor_last());
    }

    fn seek_ge(&mut self, user_key: &[u8], seq: u64) {
        self.position_all(1, |s| s.cursor_ge(user_key, seq));
    }

    fn seek_le(&mut self, user_key: &[u8], seq: u64) {
        self.position_all(-1, |s| s.cursor_le(user_key, seq));
    }

    fn next(&mut self) {
        if self.heap.is_empty() {
            return;
        }
        if self.dir < 0 {
            self.flip_to_forward();
            return;
        }
        let idx = self.heap[0] as usize;
        self.cursors[idx].advance();
        self.settle_top();
    }

    fn prev(&mut self) {
        if self.heap.is_empty() {
            return;
        }
        if self.dir > 0 {
            self.flip_to_backward();
            return;
        }
        let idx = self.heap[0] as usize;
        // Backward step: re-seek this shard to the last entry strictly before
        // the current one (`O(log n)` descent — no back links in the arena).
        let (uk, seq) = {
            let c = &self.cursors[idx];
            (c.user_key(), c.seq())
        };
        self.cursors[idx] = self.mem.shards[idx].cursor_lt(uk, seq);
        self.settle_top();
    }

    /// After stepping the top cursor, restore the heap invariant (dropping
    /// the top if it went invalid).
    fn settle_top(&mut self) {
        if !self.cursors[self.heap[0] as usize].valid() {
            let last = self.heap.len() - 1;
            self.heap[0] = self.heap[last];
            self.heap.pop();
        }
        if !self.heap.is_empty() {
            self.heap_down(0);
        }
    }

    /// Reverse from backward to forward: put every non-top cursor at the
    /// first entry strictly after the current key, step the top forward.
    fn flip_to_forward(&mut self) {
        let top = self.heap[0] as usize;
        let (uk, seq) = {
            let c = &self.cursors[top];
            (c.user_key(), c.seq())
        };
        for (i, shard) in self.mem.shards.iter().enumerate() {
            if i != top {
                self.cursors[i] = shard.cursor_gt(uk, seq);
            }
        }
        self.cursors[top].advance();
        self.dir = 1;
        self.rebuild();
    }

    /// Reverse from forward to backward: symmetric to
    /// [`flip_to_forward`](Self::flip_to_forward).
    fn flip_to_backward(&mut self) {
        let top = self.heap[0] as usize;
        let (uk, seq) = {
            let c = &self.cursors[top];
            (c.user_key(), c.seq())
        };
        for (i, shard) in self.mem.shards.iter().enumerate() {
            if i != top {
                self.cursors[i] = shard.cursor_lt(uk, seq);
            }
        }
        self.cursors[top] = self.mem.shards[top].cursor_lt(uk, seq);
        self.dir = -1;
        self.rebuild();
    }

    #[inline]
    fn valid(&self) -> bool {
        !self.heap.is_empty()
    }

    #[inline]
    fn top(&self) -> &crate::memtable_arena::ShardCursor<'a> {
        &self.cursors[self.heap[0] as usize]
    }
}

#[cfg(feature = "arena-memtable")]
self_cell!(
    struct ArenaMergeCell {
        owner: Arc<Memtable>,
        #[covariant]
        dependent: ArenaMerge,
    }
);

/// Bidirectional, seekable read iterator for the `arena-memtable` build:
/// a lazy k-way merge directly over the arena shard skip lists — `O(shards)`
/// cursors to position, no per-entry materialization in either direction.
///
/// Exposes the same inherent surface as [`LazyMemIter`] so both are drop-in
/// for [`iterator::ChildIter`](crate::iterator).
#[cfg(feature = "arena-memtable")]
pub struct LazyArenaIter {
    cell: ArenaMergeCell,
}

#[cfg(feature = "arena-memtable")]
impl LazyArenaIter {
    fn new(mem: Arc<Memtable>) -> LazyArenaIter {
        LazyArenaIter {
            cell: ArenaMergeCell::new(mem, |owner| ArenaMerge::new(owner)),
        }
    }

    pub fn valid(&self) -> bool {
        self.cell.borrow_dependent().valid()
    }
    pub fn seek_to_first(&mut self) {
        self.cell.with_dependent_mut(|_, m| m.seek_to_first());
    }
    pub fn seek_to_last(&mut self) {
        self.cell.with_dependent_mut(|_, m| m.seek_to_last());
    }
    /// Position at the newest version of the first user key `>= user_key`.
    pub fn seek(&mut self, user_key: &[u8]) {
        self.cell
            .with_dependent_mut(|_, m| m.seek_ge(user_key, u64::MAX));
    }
    pub fn seek_ge(&mut self, user_key: &[u8], seq: u64) {
        self.cell
            .with_dependent_mut(|_, m| m.seek_ge(user_key, seq));
    }
    pub fn seek_le(&mut self, user_key: &[u8], seq: u64) {
        self.cell
            .with_dependent_mut(|_, m| m.seek_le(user_key, seq));
    }
    pub fn next(&mut self) {
        self.cell.with_dependent_mut(|_, m| m.next());
    }
    pub fn prev(&mut self) {
        self.cell.with_dependent_mut(|_, m| m.prev());
    }

    pub fn user_key(&self) -> &[u8] {
        self.cell.borrow_dependent().top().user_key()
    }
    /// Zero-padded 8-byte prefix of the current user key (see
    /// `sst::iter::key_prefix8`).
    #[inline]
    pub(crate) fn key_prefix(&self) -> u64 {
        self.cell.borrow_dependent().top().key_prefix()
    }
    pub fn seq(&self) -> u64 {
        self.cell.borrow_dependent().top().seq()
    }
    pub fn ttl(&self) -> i64 {
        self.cell.borrow_dependent().top().ttl()
    }
    pub fn is_tombstone(&self) -> bool {
        self.cell.borrow_dependent().top().tombstone()
    }
    /// Record kind of the current entry; see [`crate::wal::Record::kind`].
    #[inline]
    pub fn kind(&self) -> u64 {
        self.cell.borrow_dependent().top().kind()
    }
    pub fn value(&self) -> Vec<u8> {
        self.cell.borrow_dependent().top().value().to_vec()
    }
    /// Borrow the current value without copying.
    pub fn value_ref(&self) -> &[u8] {
        self.cell.borrow_dependent().top().value()
    }
}

#[cfg(feature = "arena-memtable")]
impl std::fmt::Debug for LazyArenaIter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazyArenaIter")
            .field("valid", &self.valid())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::comparator::default_comparator;

    /// `flag_bits` produces its byte through `format::normalized_entry_flags`,
    /// so the byte assertion goes there: calling `flag_bits` with the broken
    /// combination directly would trip its debug assert (see the twin below).
    #[test]
    fn flag_bits_normalizes_single_delete_to_tombstone() {
        use crate::format::{flags, normalized_entry_flags};
        assert_eq!(
            normalized_entry_flags(false, true, false, false),
            flags::TOMBSTONE | flags::SINGLE_DELETE
        );
        // Well-formed inputs keep the exact legacy bytes.
        assert_eq!(flag_bits(false, false, 0), 0);
        assert_eq!(flag_bits(false, false, 5), flags::HAS_TTL);
        assert_eq!(flag_bits(true, false, 0), flags::TOMBSTONE);
        assert_eq!(
            flag_bits(true, true, 0),
            flags::TOMBSTONE | flags::SINGLE_DELETE
        );
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "SINGLE_DELETE")]
    fn flag_bits_debug_asserts_single_delete_implies_tombstone() {
        let _ = flag_bits(false, true, 0);
    }

    fn mt() -> Arc<Memtable> {
        Memtable::new(default_comparator())
    }

    /// The flush path must hand every operand of a chain to the writer, in
    /// internal order, without collapsing any of them: it is the one merge over
    /// memtable entries that is *not* `VersionRetention`, so its own pass-through
    /// has to be pinned.
    ///
    /// `flush_merge` (the zero-materialization cursor merge) exists only under
    /// `arena-memtable`; `snapshot` is the other build's flush input. Both are
    /// asserted here so the two configurations cannot diverge.
    #[test]
    fn flush_merge_passes_operands_through() {
        let m = mt();
        m.put(b"k", b"base".to_vec(), 1, 0, crate::format::KIND_PUT);
        for (i, operand) in [b"a", b"b", b"c"].iter().enumerate() {
            m.put(
                b"k",
                operand.to_vec(),
                2 + i as u64,
                0,
                crate::format::KIND_MERGE,
            );
        }
        let mut seen: Vec<(u64, u64, Vec<u8>)> = Vec::new();
        #[cfg(feature = "arena-memtable")]
        {
            let mut merge = m.flush_merge();
            while merge.valid() {
                let c = merge.top();
                seen.push((c.seq(), c.kind(), c.value().to_vec()));
                merge.advance();
            }
        }
        #[cfg(not(feature = "arena-memtable"))]
        for e in m.snapshot() {
            seen.push((e.seq, e.kind, e.value.clone()));
        }
        assert_eq!(
            seen,
            vec![
                (4, crate::format::KIND_MERGE, b"c".to_vec()),
                (3, crate::format::KIND_MERGE, b"b".to_vec()),
                (2, crate::format::KIND_MERGE, b"a".to_vec()),
                (1, crate::format::KIND_PUT, b"base".to_vec()),
            ]
        );
    }

    /// `chain` walks the whole visible run of a key, newest first, and stops at
    /// the caller's word — which is what the merge read path uses to gather
    /// operands down to their base.
    #[test]
    fn chain_walks_every_visible_version_newest_first() {
        let m = mt();
        m.put(b"k", b"base".to_vec(), 1, 0, crate::format::KIND_PUT);
        m.put(b"k", b"a".to_vec(), 2, 0, crate::format::KIND_MERGE);
        m.put(b"k", b"b".to_vec(), 3, 0, crate::format::KIND_MERGE);
        m.put(b"other", b"x".to_vec(), 4, 0, crate::format::KIND_PUT);

        let mut seen = Vec::new();
        m.chain(b"k", u64::MAX, 0, |seq, kind, value| {
            seen.push((seq, kind, value.map(<[u8]>::to_vec)));
            true
        });
        assert_eq!(
            seen,
            vec![
                (3, crate::format::KIND_MERGE, Some(b"b".to_vec())),
                (2, crate::format::KIND_MERGE, Some(b"a".to_vec())),
                (1, crate::format::KIND_PUT, Some(b"base".to_vec())),
            ]
        );

        // An older read sequence sees only its own prefix...
        let mut seen = Vec::new();
        m.chain(b"k", 2, 0, |seq, _, _| {
            seen.push(seq);
            true
        });
        assert_eq!(seen, vec![2, 1]);

        // ...and `false` stops the walk where the caller says.
        let mut seen = Vec::new();
        m.chain(b"k", u64::MAX, 0, |seq, kind, _| {
            seen.push(seq);
            kind == crate::format::KIND_MERGE
        });
        assert_eq!(seen, vec![3, 2, 1]);
    }

    /// A tombstone or an expired entry reports `None`: the chain walk carries
    /// the same found/deleted split `get` does.
    #[test]
    fn chain_reports_deleted_and_expired_as_none() {
        let m = mt();
        m.put(b"d", b"".to_vec(), 1, 0, crate::format::KIND_DELETE);
        m.put(b"e", b"stale".to_vec(), 1, 50, crate::format::KIND_PUT);
        for key in [b"d".as_slice(), b"e".as_slice()] {
            let mut seen = Vec::new();
            m.chain(key, u64::MAX, 100, |_, _, value| {
                seen.push(value.map(<[u8]>::to_vec));
                true
            });
            assert_eq!(seen, vec![None], "{:?}", String::from_utf8_lossy(key));
        }
    }

    #[test]
    fn put_get_versions() {
        let m = mt();
        m.put(b"k", b"v1".to_vec(), 1, 0, crate::format::KIND_PUT);
        m.put(b"k", b"v2".to_vec(), 5, 0, crate::format::KIND_PUT);
        // read at seq 10 sees newest (v2)
        let r = m.get(b"k", 10, 0);
        assert!(r.found && !r.deleted);
        assert_eq!(r.value, b"v2");
        assert_eq!(r.seq, 5);
        // read at seq 3 sees v1
        let r = m.get(b"k", 3, 0);
        assert_eq!(r.value, b"v1");
        assert_eq!(r.seq, 1);
        // read at seq 0 sees nothing
        assert!(!m.get(b"k", 0, 0).found);
    }

    #[test]
    fn tombstone_and_ttl() {
        let m = mt();
        m.put(b"a", b"x".to_vec(), 1, 0, crate::format::KIND_PUT);
        m.put(b"a", Vec::new(), 2, 0, crate::format::KIND_DELETE);
        let r = m.get(b"a", 10, 0);
        assert!(r.found && r.deleted);

        m.put(b"b", b"y".to_vec(), 3, 100, crate::format::KIND_PUT); // ttl=100ns
        assert!(m.get(b"b", 10, 50).found && !m.get(b"b", 10, 50).deleted); // not expired at now=50
        assert!(m.get(b"b", 10, 200).deleted); // expired at now=200
    }

    #[test]
    fn missing_key() {
        let m = mt();
        m.put(b"a", b"1".to_vec(), 1, 0, crate::format::KIND_PUT);
        assert!(!m.get(b"z", 10, 0).found);
    }

    #[test]
    fn iterator_forward_and_backward() {
        let m = mt();
        for (i, k) in [b"a", b"c", b"b", b"e", b"d"].iter().enumerate() {
            m.put(k.as_slice(), vec![i as u8], (i + 1) as u64, 0, crate::format::KIND_PUT);
        }
        let mut it = m.iter();
        let mut fwd = Vec::new();
        it.seek_to_first();
        while it.valid() {
            fwd.push(it.user_key().to_vec());
            it.next();
        }
        assert_eq!(fwd, vec![b"a", b"b", b"c", b"d", b"e"]);

        let mut bwd = Vec::new();
        it.seek_to_last();
        while it.valid() {
            bwd.push(it.user_key().to_vec());
            it.prev();
        }
        assert_eq!(bwd, vec![b"e", b"d", b"c", b"b", b"a"]);
    }

    #[test]
    fn iterator_seek() {
        let m = mt();
        for k in [b"a", b"c", b"e", b"g"] {
            m.put(k.as_slice(), b"v".to_vec(), 1, 0, crate::format::KIND_PUT);
        }
        let mut it = m.iter();
        it.seek(b"d");
        assert!(it.valid());
        assert_eq!(it.user_key(), b"e");
        it.seek(b"a");
        assert_eq!(it.user_key(), b"a");
        it.seek(b"z");
        assert!(!it.valid());

        it.seek_le(b"d", u64::MAX);
        assert!(it.valid());
        assert_eq!(it.user_key(), b"c");
    }

    #[test]
    fn iterator_mvcc_ordering() {
        // Same key, multiple versions: newest (highest seq) first.
        let m = mt();
        m.put(b"k", b"old".to_vec(), 1, 0, crate::format::KIND_PUT);
        m.put(b"k", b"new".to_vec(), 9, 0, crate::format::KIND_PUT);
        let mut it = m.iter();
        it.seek_to_first();
        assert_eq!(it.seq(), 9);
        it.next();
        assert_eq!(it.seq(), 1);
    }

    #[test]
    fn concurrent_writers() {
        use std::thread;
        let m = mt();
        let mut handles = Vec::new();
        for t in 0..8u64 {
            let m = m.clone();
            handles.push(thread::spawn(move || {
                for i in 0..1000u64 {
                    let k = format!("k{}", (t * 1000 + i) % 500);
                    m.put(
                        k.as_bytes(),
                        b"v".to_vec(),
                        t * 1000 + i + 1,
                        0,
                        crate::format::KIND_PUT,
                    );
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // 500 distinct keys, all should resolve.
        for i in 0..500u64 {
            let k = format!("k{i}");
            assert!(m.get(k.as_bytes(), u64::MAX, 0).found, "missing {k}");
        }
        assert_eq!(m.num_entries(), 8000);
    }

    // ---- Lazy read iterator (default build) ------------------------------
    // These pin the lazy shard-merge against the materialized `snapshot()`
    // reference, exercise seek/reverse/interleave, and prove construction is
    // sub-linear. Under `arena-memtable` the read iterator IS the snapshot
    // path, so the equality checks are vacuous and the tests are gated off.

    #[cfg(not(feature = "arena-memtable"))]
    fn snapshot_triples(m: &Arc<Memtable>) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
        m.snapshot()
            .into_iter()
            .map(|e| (e.user_key, e.seq, e.value))
            .collect()
    }

    #[cfg(not(feature = "arena-memtable"))]
    fn lazy_forward(m: &Arc<Memtable>) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
        let mut it = m.iter();
        let mut out = Vec::new();
        it.seek_to_first();
        while it.valid() {
            out.push((it.user_key().to_vec(), it.seq(), it.value_ref().to_vec()));
            it.next();
        }
        out
    }

    #[cfg(not(feature = "arena-memtable"))]
    fn lazy_backward(m: &Arc<Memtable>) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
        let mut it = m.iter();
        let mut out = Vec::new();
        it.seek_to_last();
        while it.valid() {
            out.push((it.user_key().to_vec(), it.seq(), it.value_ref().to_vec()));
            it.prev();
        }
        out
    }

    #[test]
    #[cfg(not(feature = "arena-memtable"))]
    fn lazy_iter_matches_snapshot_forward_and_reverse() {
        let m = mt();
        // Many keys spread across shards, inserted in scrambled order, with
        // several MVCC versions per key (incl. tombstones).
        let mut seq = 1u64;
        for round in 0..3u64 {
            for i in 0..400u64 {
                let k = format!("key-{:05}", (i * 7 + round) % 400);
                let tomb = round == 2 && i % 5 == 0;
                let v = format!("v{seq}").into_bytes();
                m.put(k.as_bytes(), v, seq, 0, crate::format::point_kind(tomb, false));
                seq += 1;
            }
        }
        let reference = snapshot_triples(&m);
        assert_eq!(
            lazy_forward(&m),
            reference,
            "forward lazy iteration must equal the snapshot (all versions, ordered)"
        );
        let mut back = lazy_backward(&m);
        back.reverse();
        assert_eq!(
            back, reference,
            "reverse lazy iteration must equal the reversed snapshot"
        );
    }

    #[test]
    #[cfg(not(feature = "arena-memtable"))]
    fn lazy_iter_seek_and_interleave() {
        let m = mt();
        for k in ["a", "c", "e", "g", "i"] {
            m.put(k.as_bytes(), b"v".to_vec(), 1, 0, crate::format::KIND_PUT);
        }
        let mut it = m.iter();

        // seek(): first key >= target.
        it.seek(b"d");
        assert_eq!(it.user_key(), b"e");
        it.seek(b"e");
        assert_eq!(it.user_key(), b"e");
        it.seek(b"j");
        assert!(!it.valid());

        // seek_le(): last key <= (target, seq). The public `seek_for_prev` path
        // passes seq 0, i.e. the oldest phantom for `target`, so a real version
        // of `target` (seq >= 1, which sorts *before* seq 0) counts as `<=` and
        // is landed on.
        it.seek_le(b"f", 0);
        assert_eq!(it.user_key(), b"e");
        it.seek_le(b"e", 0);
        assert_eq!(it.user_key(), b"e");
        it.seek_le(b"0", 0); // before the first key
        assert!(!it.valid());

        // next/prev interleaving must reverse cleanly (exercises the flip path).
        it.seek_to_first();
        assert_eq!(it.user_key(), b"a");
        it.next();
        it.next();
        assert_eq!(it.user_key(), b"e");
        it.prev();
        assert_eq!(it.user_key(), b"c");
        it.prev();
        assert_eq!(it.user_key(), b"a");
        it.prev();
        assert!(!it.valid());

        // From the tail, walking back then forward again.
        it.seek_to_last();
        assert_eq!(it.user_key(), b"i");
        it.prev();
        assert_eq!(it.user_key(), b"g");
        it.next();
        assert_eq!(it.user_key(), b"i");
        it.next();
        assert!(!it.valid());
    }

    #[test]
    #[cfg(not(feature = "arena-memtable"))]
    fn lazy_iter_mvcc_versions_in_seq_order() {
        // One user key with several versions across the merge: newest seq first.
        let m = mt();
        for &s in &[3u64, 9, 1, 7, 5] {
            m.put(b"k", format!("v{s}").into_bytes(), s, 0, crate::format::KIND_PUT);
        }
        let mut it = m.iter();
        it.seek_to_first();
        let mut seqs = Vec::new();
        while it.valid() {
            seqs.push(it.seq());
            it.next();
        }
        assert_eq!(seqs, vec![9, 7, 5, 3, 1], "versions must be seq-descending");
    }

    #[test]
    #[cfg(not(feature = "arena-memtable"))]
    fn lazy_iter_construction_is_sublinear() {
        use std::time::{Duration, Instant};
        let m = mt();
        for i in 0..100_000u64 {
            let k = format!("k{i:08}");
            m.put(k.as_bytes(), b"value".to_vec(), i + 1, 0, crate::format::KIND_PUT);
        }
        // The work the OLD `.iter()` did: materialize + sort every entry.
        let mut snap_best = Duration::MAX;
        for _ in 0..3 {
            let t = Instant::now();
            let s = m.snapshot();
            snap_best = snap_best.min(t.elapsed());
            assert_eq!(s.len(), 100_000);
        }
        // The work a one-record scan now pays: build the lazy iterator and land
        // on the first record. No per-entry materialization.
        let mut lazy_best = Duration::MAX;
        for _ in 0..50 {
            let t = Instant::now();
            let mut it = m.iter();
            it.seek_to_first();
            assert!(it.valid());
            let _ = it.user_key();
            lazy_best = lazy_best.min(t.elapsed());
        }
        // At least 50x cheaper than materializing, or comfortably under 100µs.
        assert!(
            lazy_best * 50 < snap_best || lazy_best < Duration::from_micros(100),
            "lazy construct+seek {lazy_best:?} not >=50x cheaper than snapshot {snap_best:?}"
        );
    }

    #[test]
    #[cfg(not(feature = "arena-memtable"))]
    fn lazy_iter_stays_ordered_under_concurrent_inserts() {
        use std::sync::atomic::{AtomicBool, Ordering as O};
        use std::thread;
        let m = mt();
        for i in 0..1000u64 {
            let k = format!("k{i:05}");
            m.put(k.as_bytes(), b"old".to_vec(), i + 1, 0, crate::format::KIND_PUT);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let m = m.clone();
            let stop = stop.clone();
            thread::spawn(move || {
                // Bounded insert count: each carries a unique seq, so this only
                // adds versions (not keys) — the cap keeps the memtable, and thus
                // each full scan below, from growing without bound.
                let mut seq = 1_000_000u64;
                while !stop.load(O::Relaxed) && seq < 1_030_000 {
                    let k = format!("k{:05}", seq % 2000);
                    m.put(k.as_bytes(), b"new".to_vec(), seq, 0, crate::format::KIND_PUT);
                    seq += 1;
                }
            })
        };
        // Iterating a live, concurrently-mutated memtable must never panic and
        // must always yield a non-decreasing user-key sequence. (MVCC visibility
        // is the public Iterator's job; here we assert lock-free-cursor safety.)
        for _ in 0..20 {
            let mut it = m.iter();
            it.seek_to_first();
            let mut prev: Option<Vec<u8>> = None;
            while it.valid() {
                let k = it.user_key().to_vec();
                if let Some(p) = &prev {
                    assert!(p.as_slice() <= k.as_slice(), "iteration must stay ordered");
                }
                prev = Some(k);
                it.next();
            }
        }
        stop.store(true, O::Relaxed);
        writer.join().unwrap();
    }
}
