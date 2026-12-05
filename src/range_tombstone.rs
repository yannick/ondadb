//! Range tombstones (1.2): the in-memory set a memtable keeps beside its point
//! shards, the *fragments* that set is turned into at flush and compaction, and
//! the read-side mask that applies them.
//!
//! A range tombstone deletes the half-open comparator interval `[start, end)`
//! at one sequence number. It is stored **once**, never expanded into a
//! tombstone per key, so a bulk delete costs one record instead of one per
//! covered key.
//!
//! Three shapes appear here, and keeping them apart is what makes the rest of
//! the engine simple:
//!
//! * [`RangeTombstoneSet`] — the *live* form. Spans arrive in commit order,
//!   overlap freely, and are ordered by `start` only. This is what a memtable
//!   holds.
//! * [`Fragment`] — the *durable* form. Fragments are disjoint, sorted, and
//!   each carries the stack of sequence numbers covering its interval
//!   (newest → oldest). This is what an SSTable's aux section stores, and it
//!   is produced from a set by [`RangeTombstoneSet::fragments`].
//! * [`RangeMask`] — the *read* form: several fragment lists plus a cursor
//!   each, answering "what is the newest covering sequence at this key".
//!
//! Fragmentation happens at flush/compaction and once per range-set generation
//! on the first iterator read. Writes invalidate the cache without rebuilding it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::{Mutex, RwLock};

use crate::comparator::{Comparator, ComparatorRef};
use crate::encoding::{append_uvarint, uvarint};
use crate::error::{OndaError, Result};

// Nonempty fragment sources attached to reads (debug builds only).
//
// The zero-cost gate is a claim about *allocation*, so it is proved with a
// counter rather than by inspection: a column family that never issues a range
// delete must leave this at zero across any number of reads and scans. Mirrors
// [`crate::memtable::snapshot_calls`], and compiles out of release builds.
#[cfg(debug_assertions)]
std::thread_local! {
    static MASK_SOURCES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Read the debug-build range-mask source counter.
#[doc(hidden)]
#[cfg(debug_assertions)]
pub fn mask_sources() -> usize {
    MASK_SOURCES.with(std::cell::Cell::get)
}

/// Reset the debug-build range-mask source counter.
#[doc(hidden)]
#[cfg(debug_assertions)]
pub fn reset_mask_sources() {
    MASK_SOURCES.with(|n| n.set(0));
}

#[inline]
fn note_mask_source() {
    #[cfg(debug_assertions)]
    MASK_SOURCES.with(|n| n.set(n.get() + 1));
}

/// One live range tombstone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Span {
    pub start: Vec<u8>,
    pub end: Vec<u8>,
    pub seq: u64,
}

/// One durable range-tombstone fragment: a half-open interval and every
/// sequence number covering it, newest first.
///
/// Fragments of one table are disjoint and sorted by `start`, which is what
/// lets a scan walk them with a single monotonic cursor and a point read find
/// its candidate with one binary search.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fragment {
    pub start: Vec<u8>,
    /// Exclusive upper bound. `end` is never itself deleted by this fragment.
    pub end: Vec<u8>,
    /// Covering sequences, strictly descending.
    pub seqs: Vec<u64>,
}

impl Fragment {
    /// Newest sequence covering this fragment.
    #[inline]
    pub fn max_seq(&self) -> u64 {
        self.seqs.first().copied().unwrap_or(0)
    }

    /// Oldest sequence covering this fragment.
    #[inline]
    pub fn min_seq(&self) -> u64 {
        self.seqs.last().copied().unwrap_or(0)
    }

    /// Newest covering sequence visible at `read_seq`, or `None`.
    ///
    /// `seqs` is descending, so the first entry at or below `read_seq` is the
    /// answer and the walk stops there.
    #[inline]
    fn visible_seq(&self, read_seq: u64) -> Option<u64> {
        self.seqs.iter().copied().find(|&s| s <= read_seq)
    }
}

/// Iterator over the fragments produced by [`RangeTombstoneSet::fragments`].
///
/// A concrete owning iterator rather than `impl Iterator`: the flush and
/// compaction paths store it, and the fragments must outlive the lock the set
/// was read under.
pub struct FragmentIter {
    inner: std::vec::IntoIter<Fragment>,
}

impl std::iter::Iterator for FragmentIter {
    type Item = Fragment;
    fn next(&mut self) -> Option<Fragment> {
        self.inner.next()
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl ExactSizeIterator for FragmentIter {}

impl std::fmt::Debug for FragmentIter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FragmentIter")
            .field("remaining", &self.inner.len())
            .finish()
    }
}

/// Spans ordered by `start`, plus the running maximum of `end` that bounds a
/// backward scan.
struct SetInner {
    /// The order of this set's keys: a family's comparator, or — in a unified
    /// memtable — a [`PrefixedOrder`] over the families in `bound`. Under the
    /// lock because the unified form is replaced when a family is bound; it
    /// only ever grows, so it agrees with every earlier one on the keys those
    /// could compare.
    cmp: ComparatorRef,
    /// Unified sets only: the families `cmp` knows, sorted by prefix. Exactly
    /// the prefixes this set holds a span under.
    bound: Vec<([u8; 8], ComparatorRef)>,
    spans: Vec<Span>,
    cache: Option<Arc<[Fragment]>>,
    resident: Option<Arc<()>>,
    retired: bool,
    builds: u64,
    /// `prefix_max_end[i]` is the greatest `end` among `spans[..=i]`.
    ///
    /// This is the bound the design calls "the set's longest span": a backward
    /// scan from the greatest `start <= key` may stop the moment
    /// `prefix_max_end[i] <= key`, because no span at or below `i` can reach
    /// past it. Without it a key below every span's `end` would walk the whole
    /// set.
    prefix_max_end: Vec<Vec<u8>>,
}

impl SetInner {
    fn new(cmp: ComparatorRef) -> SetInner {
        SetInner {
            cmp,
            bound: Vec::new(),
            spans: Vec::new(),
            cache: None,
            resident: None,
            retired: false,
            builds: 0,
            prefix_max_end: Vec::new(),
        }
    }
}

/// The comparator of every column family sharing a unified memtable, by the
/// family's durable id — the 8-byte prefix its keys carry there.
///
/// Seeded from the catalog before the unified WAL is replayed (replay runs
/// ahead of `ColumnFamily::load`, and a replayed span has to be ordered as its
/// family orders it), then kept in step with `DbInner::cf_by_id`. A family's
/// comparator is fixed for its life, so an entry never changes while the
/// family exists.
///
/// A leaf lock: taken with a range set's lock held (binding a family, below)
/// and with nothing else acquired under it.
#[derive(Debug, Default)]
pub(crate) struct FamilyComparators {
    by_id: RwLock<HashMap<u64, ComparatorRef>>,
}

impl FamilyComparators {
    pub(crate) fn set(&self, id: u64, cmp: ComparatorRef) {
        self.by_id.write().insert(id, cmp);
    }

    pub(crate) fn remove(&self, id: u64) {
        self.by_id.write().remove(&id);
    }

    fn get(&self, id: u64) -> Option<ComparatorRef> {
        self.by_id.read().get(&id).cloned()
    }
}

/// The order of a unified memtable's range tombstones: the 8-byte family id
/// by its bytes, then the user key under **that family's** comparator.
///
/// The memtable's point entries are ordered by their bytes alone, which is
/// enough for them: a point is found by exact lookup and each family's slice
/// is re-sorted before it is iterated or flushed. A range tombstone is an
/// interval, and an interval only means something in the order it was drawn
/// in — `[k7, k4)` of a `reverse` family is empty in byte order.
///
/// Immutable. A set binds a family the first time a span of it arrives and
/// swaps in a larger order; nothing is ever rebound or removed, so the order
/// of the keys a set already holds cannot change under it, whatever happens to
/// the family afterwards.
#[derive(Debug)]
struct PrefixedOrder {
    /// Sorted by prefix.
    families: Vec<([u8; 8], ComparatorRef)>,
}

impl Comparator for PrefixedOrder {
    fn compare(&self, a: &[u8], b: &[u8]) -> std::cmp::Ordering {
        match (a.split_first_chunk::<8>(), b.split_first_chunk::<8>()) {
            (Some((pa, ta)), Some((pb, tb))) => pa.cmp(pb).then_with(|| {
                match self.families.binary_search_by(|(p, _)| p.cmp(pa)) {
                    Ok(i) => self.families[i].1.compare(ta, tb),
                    // A prefix no span of this set carries: two probe keys,
                    // never a stored bound. Any total order does.
                    Err(_) => ta.cmp(tb),
                }
            }),
            // Shorter than a family id, which no writer produces. Byte order
            // keeps the whole a total order: such a key never ties with a
            // prefixed one.
            _ => a.cmp(b),
        }
    }

    fn name(&self) -> &str {
        "unified-ranges"
    }
}

/// The set of range tombstones a memtable holds beside its point shards.
///
/// **Never sharded by start key.** A lookup for `k` must find *every* covering
/// span, and a hash on `start` scatters exactly the spans that could cover a
/// given key. The set is small (one entry per `delete_range` call, not per
/// deleted key), so an ordered vector under one lock is both simpler and
/// faster than a concurrent structure here.
///
/// Two forms. A family's own memtable (and a transaction overlay) holds user
/// keys under that family's comparator. The unified memtable holds every
/// family's spans, each bound prefixed with its family's 8-byte id, under a
/// [`PrefixedOrder`]: one family's spans are one contiguous run, ordered as
/// that family orders them.
pub struct RangeTombstoneSet {
    /// `Some` for a unified memtable's set: where a family's comparator is
    /// looked up, once, when its first span arrives.
    families: Option<Arc<FamilyComparators>>,
    inner: RwLock<SetInner>,
    /// Span count, readable without taking the lock.
    ///
    /// This is the **zero-cost gate**: a column family that never issues a
    /// range delete pays one relaxed load per source per read and never touches
    /// the lock or allocates anything.
    len: AtomicUsize,
    hits: AtomicUsize,
    registry: OnceLock<Arc<FragmentRegistry>>,
}

impl std::fmt::Debug for RangeTombstoneSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeTombstoneSet")
            .field("spans", &self.len.load(Ordering::Relaxed))
            .finish()
    }
}

impl RangeTombstoneSet {
    pub(crate) fn new(cmp: ComparatorRef) -> RangeTombstoneSet {
        RangeTombstoneSet {
            families: None,
            inner: RwLock::new(SetInner::new(cmp)),
            len: AtomicUsize::new(0),
            hits: AtomicUsize::new(0),
            registry: OnceLock::new(),
        }
    }

    /// The set of a unified memtable: every bound it is handed carries its
    /// family's 8-byte id, and each family's spans are ordered by `families`'
    /// comparator for that id.
    pub(crate) fn prefixed(families: Arc<FamilyComparators>) -> RangeTombstoneSet {
        RangeTombstoneSet {
            families: Some(families),
            inner: RwLock::new(SetInner::new(Arc::new(PrefixedOrder {
                families: Vec::new(),
            }))),
            len: AtomicUsize::new(0),
            hits: AtomicUsize::new(0),
            registry: OnceLock::new(),
        }
    }

    /// Whether the set holds no span — the gate every read path checks first.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len.load(Ordering::Relaxed) == 0
    }

    /// Number of spans held.
    #[inline]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Relaxed)
    }

    /// Unified sets: give the family each of `keys` belongs to its place in
    /// the order, before the first span of it is stored.
    ///
    /// The comparator is read from the registry once and kept for the life of
    /// the set. An id no family owns — a span replayed from the WAL of a
    /// family since dropped — is ordered by its bytes: nothing reads it, the
    /// flush discards it, and the id stays unavailable to a new family for as
    /// long as this set holds it ([`holds_prefix`](Self::holds_prefix)).
    fn bind(&self, g: &mut SetInner, keys: [&[u8]; 2]) {
        let Some(families) = &self.families else {
            return;
        };
        let mut grew = false;
        for key in keys {
            let Some((prefix, _)) = key.split_first_chunk::<8>() else {
                continue;
            };
            if let Err(at) = g.bound.binary_search_by(|(p, _)| p.cmp(prefix)) {
                let cmp = families
                    .get(u64::from_be_bytes(*prefix))
                    .unwrap_or_else(crate::comparator::default_comparator);
                g.bound.insert(at, (*prefix, cmp));
                grew = true;
            }
        }
        if grew {
            g.cmp = Arc::new(PrefixedOrder {
                families: g.bound.clone(),
            });
        }
    }

    /// Insert `[start, end)` at `seq`.
    pub(crate) fn add(&self, start: &[u8], end: &[u8], seq: u64) {
        let mut g = self.inner.write();
        let g = &mut *g;
        g.cache = None;
        g.resident = None;
        self.bind(g, [start, end]);
        let cmp = &g.cmp;
        let at = g
            .spans
            .partition_point(|s| cmp.compare(&s.start, start).is_le());
        g.spans.insert(
            at,
            Span {
                start: start.to_vec(),
                end: end.to_vec(),
                seq,
            },
        );
        // Only the suffix from `at` can have changed, but the running maximum
        // is a fold, so recomputing it from `at` is the whole rest of the
        // vector anyway. Spans are rare; keeping this obviously correct beats
        // an in-place patch.
        g.prefix_max_end.truncate(at);
        let mut running: Option<Vec<u8>> = g.prefix_max_end.last().cloned();
        for i in at..g.spans.len() {
            let end = &g.spans[i].end;
            running = match running {
                Some(m) if cmp.compare(&m, end).is_ge() => Some(m),
                _ => Some(end.clone()),
            };
            g.prefix_max_end
                .push(running.clone().expect("set above on every arm"));
        }
        self.len.fetch_add(1, Ordering::Relaxed);
    }

    /// Greatest sequence at or below `read_seq` of a span covering `key`, or
    /// `None` when nothing visible covers it.
    pub(crate) fn covering_seq(&self, key: &[u8], read_seq: u64) -> Option<u64> {
        if self.is_empty() {
            return None;
        }
        let g = self.inner.read();
        let cmp = &g.cmp;
        // Spans with `start <= key`; anything above cannot start at or before
        // the key and so cannot cover it.
        let mut i = g
            .spans
            .partition_point(|s| cmp.compare(&s.start, key).is_le());
        let mut best: Option<u64> = None;
        while i > 0 {
            i -= 1;
            if cmp.compare(&g.prefix_max_end[i], key).is_le() {
                // No span at or below `i` reaches past `key`.
                break;
            }
            let s = &g.spans[i];
            if s.seq <= read_seq && cmp.compare(&s.end, key).is_gt() {
                best = Some(best.map_or(s.seq, |b: u64| b.max(s.seq)));
            }
        }
        best
    }

    /// Whether any span of this set has a bound starting with `prefix` — in a
    /// unified memtable, whether the family with that id still has a span
    /// here.
    ///
    /// Read off the spans themselves, not their fragments: a span of a family
    /// that was already gone when it arrived is ordered by its bytes and may
    /// fragment to nothing, yet it still occupies the id.
    pub(crate) fn holds_prefix(&self, prefix: &[u8; 8]) -> bool {
        if self.is_empty() {
            return false;
        }
        let g = self.inner.read();
        g.spans
            .iter()
            .any(|s| s.start.starts_with(prefix) || s.end.starts_with(prefix))
    }

    /// Fragment the set over `[lower, upper)`, `None` meaning unbounded.
    ///
    /// Boundaries are the sorted unique starts and ends clipped into the
    /// interval; each consecutive pair emits the stack of covering sequences,
    /// newest first, and adjacent fragments carrying identical stacks are
    /// merged so a uniform region costs one fragment however many spans built
    /// it.
    pub(crate) fn fragments(&self, lower: Option<&[u8]>, upper: Option<&[u8]>) -> FragmentIter {
        if self.is_empty() {
            return FragmentIter {
                inner: Vec::new().into_iter(),
            };
        }
        let g = self.inner.read();
        FragmentIter {
            inner: fragment_spans(&g.cmp, &g.spans, lower, upper).into_iter(),
        }
    }

    /// Bind committed sets before their first snapshot. Transaction overlays
    /// and standalone tests use a private registry instead.
    pub(crate) fn track_snapshots(&self, registry: &Arc<FragmentRegistry>) {
        let bound = self.registry.get_or_init(|| registry.clone());
        debug_assert!(Arc::ptr_eq(bound, registry));
    }

    /// A flushed set may remain owned by an iterator's point cursor. Its
    /// fragments are reader-retained even while that Memtable Arc still lives.
    pub(crate) fn retire(&self) {
        let mut g = self.inner.write();
        g.retired = true;
        g.resident = None;
        g.cache = None;
    }

    /// Full immutable fragments, shared until a range mutation invalidates them.
    pub(crate) fn fragment_snapshot(&self) -> Arc<[Fragment]> {
        if let Some(snapshot) = &self.inner.read().cache {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return snapshot.clone();
        }
        // Recheck under the mutation lock: concurrent cold readers build once,
        // and a writer cannot invalidate then be overwritten by an old build.
        let mut g = self.inner.write();
        if let Some(snapshot) = &g.cache {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return snapshot.clone();
        }
        let snapshot: Arc<[Fragment]> = fragment_spans(&g.cmp, &g.spans, None, None).into();
        g.builds += 1;
        g.resident = (!g.retired).then(|| Arc::new(()));
        self.registry.get_or_init(Default::default).register(
            &snapshot,
            g.resident.as_ref().map_or_else(Weak::new, Arc::downgrade),
        );
        g.cache = Some(snapshot.clone());
        snapshot
    }

    pub(crate) fn stats(&self) -> RangeCacheStats {
        let g = self.inner.read();
        RangeCacheStats {
            spans: g.spans.len() as u64,
            span_bytes: (g.spans.capacity() * std::mem::size_of::<Span>()
                + g.prefix_max_end.capacity() * std::mem::size_of::<Vec<u8>>()
                + g.spans
                    .iter()
                    .map(|s| s.start.capacity() + s.end.capacity())
                    .sum::<usize>()
                + g.prefix_max_end.iter().map(Vec::capacity).sum::<usize>())
                as u64,
            builds: g.builds,
            hits: self.hits.load(Ordering::Relaxed) as u64,
        }
    }

    /// Every span, in `start` order. Used by the WAL-replay and flush paths.
    #[cfg(test)]
    fn spans(&self) -> Vec<Span> {
        self.inner.read().spans.clone()
    }
}

/// Allocation estimates exclude allocator headers. Counters cover currently
/// live active/sealed memtables; retired generations reset when a set is freed.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct RangeCacheStats {
    pub spans: u64,
    pub span_bytes: u64,

    pub builds: u64,
    pub hits: u64,
}

impl std::ops::AddAssign for RangeCacheStats {
    fn add_assign(&mut self, other: Self) {
        self.spans += other.spans;
        self.span_bytes += other.span_bytes;

        self.builds += other.builds;
        self.hits += other.hits;
    }
}

/// DB-wide lifetime accounting, registered only on cold builds. It never
/// acquires a range-set lock; readers of an unchanged cache never lock it.
#[derive(Default)]
pub(crate) struct FragmentRegistry {
    snapshots: Mutex<Vec<TrackedFragment>>,
}

struct TrackedFragment {
    snapshot: Weak<[Fragment]>,
    resident: Weak<()>,
    bytes: u64,
}

impl FragmentRegistry {
    fn register(&self, snapshot: &Arc<[Fragment]>, resident: Weak<()>) {
        let mut snapshots = self.snapshots.lock();
        snapshots.retain(|s| s.snapshot.strong_count() != 0);
        snapshots.push(TrackedFragment {
            snapshot: Arc::downgrade(snapshot),
            resident,
            bytes: fragment_bytes(snapshot),
        });
    }

    /// Resident cache bytes and reader-retained bytes, including flushed sets.
    pub(crate) fn stats(&self) -> (u64, u64) {
        let mut snapshots = self.snapshots.lock();
        // A Weak keeps the Arc slice allocation itself alive after the last
        // reader drops its elements. Release dead Weak references before
        // reporting zero bytes, including on an otherwise idle database.
        snapshots.retain(|s| s.snapshot.strong_count() != 0);
        let (mut resident, mut retained) = (0, 0);
        for snapshot in snapshots.iter() {
            if snapshot.resident.strong_count() != 0 {
                resident += snapshot.bytes;
            } else {
                retained += snapshot.bytes;
            }
        }
        (resident, retained)
    }
}

fn fragment_bytes(frags: &[Fragment]) -> u64 {
    (std::mem::size_of_val(frags)
        + frags
            .iter()
            .map(|f| {
                f.start.capacity()
                    + f.end.capacity()
                    + f.seqs.capacity() * std::mem::size_of::<u64>()
            })
            .sum::<usize>()) as u64
}

/// Fragment an arbitrary (overlapping, unsorted-stack) span list over
/// `[lower, upper)`.
///
/// Shared by [`RangeTombstoneSet::fragments`] and compaction, which rebuilds a
/// span list out of its inputs' fragments and re-fragments it over the job
/// span.
pub(crate) fn fragment_spans(
    cmp: &ComparatorRef,
    spans: &[Span],
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Vec<Fragment> {
    let clip_low = |k: &[u8]| -> Vec<u8> {
        match lower {
            Some(l) if cmp.compare(k, l).is_lt() => l.to_vec(),
            _ => k.to_vec(),
        }
    };
    let clip_high = |k: &[u8]| -> Vec<u8> {
        match upper {
            Some(u) if cmp.compare(k, u).is_gt() => u.to_vec(),
            _ => k.to_vec(),
        }
    };

    let mut bounds: Vec<Vec<u8>> = Vec::with_capacity(spans.len() * 2);
    for s in spans {
        let a = clip_low(&s.start);
        let b = clip_high(&s.end);
        if cmp.compare(&a, &b).is_ge() {
            continue; // entirely outside the interval
        }
        bounds.push(a);
        bounds.push(b);
    }
    if bounds.is_empty() {
        return Vec::new();
    }
    bounds.sort_by(|a, b| cmp.compare(a, b));
    bounds.dedup_by(|a, b| cmp.compare(a, b).is_eq());

    let mut out: Vec<Fragment> = Vec::new();
    for pair in bounds.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        let mut seqs: Vec<u64> = spans
            .iter()
            .filter(|s| cmp.compare(&s.start, a).is_le() && cmp.compare(&s.end, b).is_ge())
            .map(|s| s.seq)
            .collect();
        if seqs.is_empty() {
            continue; // a gap between two disjoint spans
        }
        seqs.sort_unstable_by(|x, y| y.cmp(x));
        seqs.dedup();
        // Merge with the previous fragment when it abuts and carries the same
        // stack: a region covered by one span must not be split just because a
        // neighbouring span put a boundary inside it.
        if let Some(prev) = out.last_mut() {
            if prev.seqs == seqs && cmp.compare(&prev.end, a).is_eq() {
                prev.end = b.clone();
                continue;
            }
        }
        out.push(Fragment {
            start: a.clone(),
            end: b.clone(),
            seqs,
        });
    }
    out
}

/// Explode fragments back into one span per `(interval, seq)` pair, the input
/// [`fragment_spans`] takes.
/// The `SstMeta`/`FileMeta` range summary of a fragment list: the five fields a
/// catalog carries so the read path can gate on `range_count == 0` and the
/// gap-owner rule can consult `range_max_key` without opening the table.
///
/// One function so the two producers agree by construction: `Writer::finish`,
/// which knows the fragments it just wrote, and `attach_part`, which must
/// re-derive the summary from an incoming table's decoded aux section (a
/// disagreement there would leave a fragment installed but invisible, and the
/// data it hides would resurrect).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct RangeSummary {
    pub count: u64,
    pub min_seq: u64,
    pub max_seq: u64,
    pub min_key: Option<Vec<u8>>,
    pub max_key: Option<Vec<u8>>,
}

/// Summarize `frags` (sorted by `start`, as every producer and the reader's own
/// validation guarantee).
pub(crate) fn summarize(frags: &[Fragment]) -> RangeSummary {
    let (min_key, max_key) = match (frags.first(), frags.last()) {
        (Some(first), Some(last)) => (Some(first.start.clone()), Some(last.end.clone())),
        _ => (None, None),
    };
    RangeSummary {
        count: frags.len() as u64,
        min_seq: frags.iter().map(|f| f.min_seq()).min().unwrap_or(0),
        max_seq: frags.iter().map(|f| f.max_seq()).max().unwrap_or(0),
        min_key,
        max_key,
    }
}

pub(crate) fn spans_of_fragments(frags: &[Fragment]) -> Vec<Span> {
    let mut out = Vec::new();
    for f in frags {
        for &seq in &f.seqs {
            out.push(Span {
                start: f.start.clone(),
                end: f.end.clone(),
                seq,
            });
        }
    }
    out
}

// ---- what a table's fragment list must be, and one writer that got it wrong -

/// Whether `frags` is a list a table may hold under `cmp`: every fragment a
/// non-empty interval, sorted by `start`, disjoint.
///
/// Every fragment, the first included. The pairwise form of this test (each
/// fragment against its successor, and each successor's own bounds) never
/// looks at the first fragment's bounds, and a list starting with an inverted
/// fragment passed it.
pub(crate) fn fragments_well_formed(cmp: &ComparatorRef, frags: &[Fragment]) -> bool {
    frags.iter().all(|f| cmp.compare(&f.start, &f.end).is_lt())
        && frags
            .windows(2)
            .all(|w| cmp.compare(&w[0].end, &w[1].start).is_le())
}

/// Rebuild the fragment list of a table whose fragments were cut in **byte
/// order** for a family that is not ordered by bytes.
///
/// One writer produced such tables: the unified flush of ondaDB 0.9.0 to
/// 0.20.x, which kept every family's range tombstones in byte order
/// (CHANGELOG, the release after 0.20.1). It dropped each span that is an
/// empty interval in byte order and fragmented the rest at byte-order
/// boundaries, so its list is well formed in byte order and, as soon as two
/// spans of the family shared the memtable, usually not in the family's.
/// The caller has established exactly that: `frags` is well formed under byte
/// order and is not under `cmp`.
///
/// The reconstruction is exact, not a guess. A flush fragments whole spans,
/// unclipped, so a span `[s, e)` at sequence `q` reached the list as a run of
/// fragments that abut byte for byte from `s` to `e`, each carrying `q`. And
/// `q` names that one span: every range delete is a record of its own with a
/// sequence of its own (a commit gives each of its writes one slot, replay
/// keeps the sequences, and nothing but a flush ever hands a writer spans).
/// So each sequence's run is its span, the spans are the ones `delete_range`
/// accepted, and fragmenting them under `cmp` — with the function every flush
/// uses — is the list that flush should have written.
///
/// Anything that does not fit is `Corruption` rather than a best effort: a
/// sequence whose fragments are not one abutting run, or a rebuilt span that
/// is empty or inverted under `cmp`, which `delete_range` refuses.
pub(crate) fn salvage_byte_order_fragments(
    cmp: &ComparatorRef,
    frags: &[Fragment],
) -> Result<Vec<Fragment>> {
    let bad = |what: String| {
        OndaError::Corruption(format!(
            "sst: range fragments are in byte order and do not rebuild: {what}"
        ))
    };
    // One span per sequence, in order of first appearance.
    let mut spans: Vec<Span> = Vec::new();
    let mut open: HashMap<u64, usize> = HashMap::new();
    for f in frags {
        for &seq in &f.seqs {
            match open.get(&seq) {
                None => {
                    open.insert(seq, spans.len());
                    spans.push(Span {
                        start: f.start.clone(),
                        end: f.end.clone(),
                        seq,
                    });
                }
                // The list is sorted and disjoint in byte order, so a
                // fragment that starts where this run ends is the next one.
                Some(&i) if spans[i].end == f.start => spans[i].end = f.end.clone(),
                Some(_) => {
                    return Err(bad(format!(
                        "sequence {seq} covers two separate intervals"
                    )))
                }
            }
        }
    }
    if let Some(s) = spans.iter().find(|s| !cmp.compare(&s.start, &s.end).is_lt()) {
        return Err(bad(format!(
            "the span at sequence {} is empty under the table's comparator",
            s.seq
        )));
    }
    let rebuilt = fragment_spans(cmp, &spans, None, None);
    debug_assert!(fragments_well_formed(cmp, &rebuilt));
    Ok(rebuilt)
}

// ---- aux-section codec (section tag 1) -------------------------------------

/// Encode a fragment list as the aux block's section-1 payload.
///
/// ```text
/// payload  := count uvarint | fragment x count            (sorted by start)
/// fragment := slen uvarint | start | elen uvarint | end
///           | nseq uvarint | seq uvarint x nseq           (newest -> oldest)
/// ```
///
/// The section is CRC-covered by the enclosing `block.rs` frame, so it needs no
/// checksum of its own (invariant 4).
pub fn encode_fragments(frags: &[Fragment]) -> Vec<u8> {
    let mut b = Vec::new();
    append_uvarint(&mut b, frags.len() as u64);
    for f in frags {
        append_uvarint(&mut b, f.start.len() as u64);
        b.extend_from_slice(&f.start);
        append_uvarint(&mut b, f.end.len() as u64);
        b.extend_from_slice(&f.end);
        append_uvarint(&mut b, f.seqs.len() as u64);
        for &s in &f.seqs {
            append_uvarint(&mut b, s);
        }
    }
    b
}

/// Decode a section-1 payload written by [`encode_fragments`].
///
/// Every failure is `Corruption`: the enclosing block's CRC already verified,
/// so bytes that do not decode were written intact and contradict the format.
pub fn decode_fragments(mut p: &[u8]) -> Result<Vec<Fragment>> {
    let bad = || OndaError::Corruption("sst: malformed range-fragment section".into());
    let take = |p: &mut &[u8]| -> Result<Vec<u8>> {
        let (n, used) = uvarint(p).ok_or_else(bad)?;
        *p = &p[used..];
        let n = n as usize;
        if p.len() < n {
            return Err(bad());
        }
        let (v, rest) = p.split_at(n);
        *p = rest;
        Ok(v.to_vec())
    };
    let (count, used) = uvarint(p).ok_or_else(bad)?;
    p = &p[used..];
    let mut out = Vec::with_capacity((count as usize).min(4096));
    for _ in 0..count {
        let start = take(&mut p)?;
        let end = take(&mut p)?;
        let (nseq, used) = uvarint(p).ok_or_else(bad)?;
        p = &p[used..];
        if nseq == 0 {
            return Err(bad()); // a fragment with no covering sequence is not writable
        }
        let mut seqs = Vec::with_capacity((nseq as usize).min(4096));
        for _ in 0..nseq {
            let (s, used) = uvarint(p).ok_or_else(bad)?;
            p = &p[used..];
            seqs.push(s);
        }
        // The stack is strictly descending by construction; accepting any other
        // order would make `visible_seq`'s early exit silently wrong.
        if seqs.windows(2).any(|w| w[0] <= w[1]) {
            return Err(bad());
        }
        out.push(Fragment { start, end, seqs });
    }
    if !p.is_empty() {
        return Err(bad());
    }
    Ok(out)
}

// ---- read-side mask --------------------------------------------------------

/// Newest sequence at or below `read_seq` covering `key` in a **sorted,
/// disjoint** fragment list, by binary search. The point-read shape.
pub(crate) fn covering_seq_in(
    cmp: &ComparatorRef,
    frags: &[Fragment],
    key: &[u8],
    read_seq: u64,
) -> Option<u64> {
    if frags.is_empty() {
        return None;
    }
    // First fragment with `end > key`; fragments are disjoint, so it is the
    // only one that can contain the key.
    let i = frags.partition_point(|f| cmp.compare(&f.end, key).is_le());
    let f = frags.get(i)?;
    if cmp.compare(&f.start, key).is_gt() {
        return None;
    }
    f.visible_seq(read_seq)
}

/// A monotonic cursor over one source's fragments.
///
/// The scan shape: `covering_seq` walks the cursor to the key rather than
/// binary-searching, so a forward or backward scan costs amortized O(1) per
/// key however many fragments the source holds. Each cursor owns an Arc and
/// an independent window/index; nothing borrows a pinned block (invariant 8).
struct FragCursor {
    frags: Arc<[Fragment]>,
    idx: usize,
    window: std::ops::Range<usize>,
    /// `Some` for a unified memtable's fragments: the family id each bound in
    /// the window carries ahead of its user key.
    prefix: Option<[u8; 8]>,
}

impl FragCursor {
    /// Order a stored bound against a user key, under the family's comparator.
    fn compare(&self, cmp: &ComparatorRef, bound: &[u8], key: &[u8]) -> std::cmp::Ordering {
        match self.prefix {
            Some(prefix) => match bound.split_first_chunk::<8>() {
                Some((head, tail)) => head.cmp(&prefix).then_with(|| cmp.compare(tail, key)),
                None => bound.cmp(&prefix[..]),
            },
            None => cmp.compare(bound, key),
        }
    }

    fn covering_seq(&mut self, cmp: &ComparatorRef, key: &[u8], read_seq: u64) -> Option<u64> {
        while self.idx < self.window.end
            && self.compare(cmp, &self.frags[self.idx].end, key).is_le()
        {
            self.idx += 1;
        }
        while self.idx > self.window.start
            && self
                .compare(cmp, &self.frags[self.idx - 1].end, key)
                .is_gt()
        {
            self.idx -= 1;
        }
        if self.idx == self.window.end {
            return None;
        }
        let f = &self.frags[self.idx];
        if self.compare(cmp, &f.start, key).is_gt() {
            return None;
        }
        f.visible_seq(read_seq)
    }
}

/// Range-delete coverage across every source of one read.
///
/// Merging is max-over-sources, not a heap: only the greatest covering sequence
/// decides, so there is nothing to order.
#[derive(Default)]
pub(crate) struct RangeMask {
    sources: Vec<FragCursor>,
}

impl std::fmt::Debug for RangeMask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeMask")
            .field("sources", &self.sources.len())
            .finish()
    }
}

impl RangeMask {
    #[cfg(test)]
    pub(crate) fn push(&mut self, frags: Vec<Fragment>) {
        self.push_snapshot(
            frags.into(),
            &crate::comparator::default_comparator(),
            None,
            None,
        );
    }

    /// Select a window without copying fragments: those of `frags` reaching
    /// into `[lower, upper)`, `None` meaning unbounded.
    pub(crate) fn push_snapshot(
        &mut self,
        frags: Arc<[Fragment]>,
        cmp: &ComparatorRef,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) {
        let start = lower.map_or(0, |k| {
            frags.partition_point(|f| cmp.compare(&f.end, k).is_le())
        });
        let end = upper.map_or(frags.len(), |k| {
            frags.partition_point(|f| cmp.compare(&f.start, k).is_lt())
        });
        self.push_window(frags, start..end, None);
    }

    /// The unified form of [`push_snapshot`](Self::push_snapshot): `frags` is
    /// a unified memtable's snapshot, every family's fragments in one list
    /// with each bound behind its family's 8-byte id. Selects the family
    /// `prefix`'s run, then windows it to `[lower, upper)` — user keys, under
    /// `cmp`, that family's comparator. The fragments keep their prefixed
    /// storage; the cursor steps over the id as it compares.
    ///
    /// The run is found by the id's bytes alone and the bounds are applied
    /// inside it, never as one prefixed key against the whole list: an
    /// unbounded side is "the edge of the family", which no key spells under
    /// every comparator (the empty key is the least of byte order and the
    /// greatest of `reverse`).
    pub(crate) fn push_prefixed_snapshot(
        &mut self,
        frags: Arc<[Fragment]>,
        cmp: &ComparatorRef,
        prefix: [u8; 8],
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) {
        // A bound shorter than an id (which no writer produces) sorts by its
        // bytes, as `PrefixedOrder` has it, and belongs to no family.
        fn head(k: &[u8]) -> &[u8] {
            &k[..k.len().min(8)]
        }
        fn tail(k: &[u8]) -> &[u8] {
            k.get(8..).unwrap_or_default()
        }
        let first = frags.partition_point(|f| head(&f.start) < &prefix[..]);
        let run = &frags[first..];
        let run = &run[..run.partition_point(|f| head(&f.start) == &prefix[..])];
        let start = lower.map_or(0, |k| {
            run.partition_point(|f| cmp.compare(tail(&f.end), k).is_le())
        });
        let end = upper.map_or(run.len(), |k| {
            run.partition_point(|f| cmp.compare(tail(&f.start), k).is_lt())
        });
        self.push_window(frags, first + start..first + end, Some(prefix));
    }

    fn push_window(
        &mut self,
        frags: Arc<[Fragment]>,
        window: std::ops::Range<usize>,
        prefix: Option<[u8; 8]>,
    ) {
        if window.start < window.end {
            note_mask_source();
            crate::perf::bump(|p| p.range_sources += 1);
            self.sources.push(FragCursor {
                frags,
                idx: window.start,
                window,
                prefix,
            });
        }
    }

    /// Whether any source contributes a fragment.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }

    /// Greatest covering sequence at or below `read_seq` across every source.
    #[inline]
    pub(crate) fn covering_seq(
        &mut self,
        cmp: &ComparatorRef,
        key: &[u8],
        read_seq: u64,
    ) -> Option<u64> {
        if self.sources.is_empty() {
            return None;
        }
        let mut best: Option<u64> = None;
        for src in &mut self.sources {
            if let Some(s) = src.covering_seq(cmp, key, read_seq) {
                best = Some(best.map_or(s, |b: u64| b.max(s)));
            }
        }
        best
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::comparator::default_comparator;

    fn set() -> RangeTombstoneSet {
        RangeTombstoneSet::new(default_comparator())
    }

    fn frags(s: &RangeTombstoneSet) -> Vec<Fragment> {
        s.fragments(None, None).collect()
    }

    fn f(start: &str, end: &str, seqs: &[u64]) -> Fragment {
        Fragment {
            start: start.as_bytes().to_vec(),
            end: end.as_bytes().to_vec(),
            seqs: seqs.to_vec(),
        }
    }

    #[test]
    #[cfg(debug_assertions)]
    fn mask_source_probe_is_local_to_the_reading_thread() {
        reset_mask_sources();
        std::thread::spawn(|| {
            let mut mask = RangeMask::default();
            mask.push(vec![f("a", "z", &[1])]);
        })
        .join()
        .unwrap();
        assert_eq!(mask_sources(), 0);
    }

    #[test]
    fn unchanged_reads_share_fragment_storage() {
        let s = set();
        let cmp = default_comparator();
        s.add(b"a", b"m", 5);
        s.add(b"f", b"z", 10);
        let first = s.fragment_snapshot();
        for _ in 0..100 {
            let next = s.fragment_snapshot();
            assert!(
                Arc::ptr_eq(&first, &next),
                "unchanged reads rebuilt fragments"
            );
            let mut a = RangeMask::default();
            a.push_snapshot(next.clone(), &cmp, None, None);
            let mut b = RangeMask::default();
            b.push_snapshot(next, &cmp, None, None);
            assert_eq!(a.covering_seq(&cmp, b"x", 10), Some(10));
            assert_eq!(b.covering_seq(&cmp, b"b", 10), Some(5));
            assert_eq!(a.covering_seq(&cmp, b"b", 10), Some(5));
        }
        assert_eq!(s.stats().builds, 1);
        assert_eq!(s.stats().hits, 100);
    }

    #[test]
    fn overlapping_sources_keep_independent_windows() {
        let a = set();
        let cmp = default_comparator();
        let b = set();
        a.add(b"a", b"m", 5);
        b.add(b"f", b"z", 10);
        let mut mask = RangeMask::default();
        mask.push_snapshot(a.fragment_snapshot(), &cmp, Some(b"g"), Some(b"q"));
        mask.push_snapshot(b.fragment_snapshot(), &cmp, Some(b"g"), Some(b"q"));
        for (key, seq, want) in [
            (b"g", 4, None),
            (b"g", 5, Some(5)),
            (b"g", 10, Some(10)),
            (b"p", 9, None),
            (b"g", 9, Some(5)),
        ] {
            assert_eq!(mask.covering_seq(&cmp, key, seq), want);
        }
        assert!(Arc::ptr_eq(&mask.sources[0].frags, &a.fragment_snapshot()));
        assert!(Arc::ptr_eq(&mask.sources[1].frags, &b.fragment_snapshot()));
    }

    #[test]
    fn mutation_keeps_old_snapshot_and_accounts_retention() {
        let s = set();
        let cmp = default_comparator();
        s.add(b"a", b"z", 5);
        let old = s.fragment_snapshot();
        let bytes = s.registry.get().unwrap().stats().0;
        s.add(b"f", b"m", 10);
        assert_eq!(s.registry.get().unwrap().stats().1, bytes);
        let new = s.fragment_snapshot();
        assert!(!Arc::ptr_eq(&old, &new));
        for seq in [4, 5, 6, 9, 10, 11] {
            assert_eq!(
                covering_seq_in(&cmp, &old, b"h", seq),
                (seq >= 5).then_some(5)
            );
            assert_eq!(
                covering_seq_in(&cmp, &new, b"h", seq),
                if seq >= 10 {
                    Some(10)
                } else {
                    (seq >= 5).then_some(5)
                }
            );
        }
        assert_eq!(s.stats().builds, 2);
        drop(old);
        assert_eq!(s.registry.get().unwrap().stats().1, 0);
        assert_eq!(s.registry.get().unwrap().snapshots.lock().len(), 1);
        s.retire();
        drop(new);
        assert_eq!(s.registry.get().unwrap().stats(), (0, 0));
        assert!(s.registry.get().unwrap().snapshots.lock().is_empty());
    }

    #[test]
    fn empty_set_reports_is_empty() {
        let s = set();
        assert!(s.is_empty());
        assert_eq!(s.covering_seq(b"anything", u64::MAX), None);
        assert_eq!(frags(&s), Vec::new());
        s.add(b"a", b"b", 1);
        assert!(!s.is_empty());
    }

    #[test]
    fn covering_seq_finds_longest_span() {
        let s = set();
        // A long span inserted FIRST, then many short ones after it. The
        // backward walk must reach past all of them to find it.
        s.add(b"a", b"z", 10);
        for i in 0..8u8 {
            let k = [b'b' + i];
            let e = [b'b' + i, b'~'];
            s.add(&k, &e, 20 + u64::from(i));
        }
        // `m` is covered only by the long span.
        assert_eq!(s.covering_seq(b"m", u64::MAX), Some(10));
        // `c` is covered by both; the newest wins.
        assert_eq!(s.covering_seq(b"c", u64::MAX), Some(21));
    }

    #[test]
    fn covering_seq_respects_read_seq() {
        let s = set();
        s.add(b"a", b"z", 5);
        s.add(b"a", b"z", 50);
        assert_eq!(s.covering_seq(b"m", 100), Some(50));
        assert_eq!(s.covering_seq(b"m", 49), Some(5));
        assert_eq!(s.covering_seq(b"m", 4), None);
    }

    #[test]
    fn end_bound_is_exclusive() {
        let s = set();
        s.add(b"b", b"d", 7);
        assert_eq!(s.covering_seq(b"a", u64::MAX), None);
        assert_eq!(s.covering_seq(b"b", u64::MAX), Some(7));
        assert_eq!(s.covering_seq(b"c", u64::MAX), Some(7));
        assert_eq!(s.covering_seq(b"d", u64::MAX), None, "end is exclusive");
        // And the same through the fragment form.
        let fr = frags(&s);
        assert_eq!(fr, vec![f("b", "d", &[7])]);
        let cmp = default_comparator();
        assert_eq!(covering_seq_in(&cmp, &fr, b"d", u64::MAX), None);
        assert_eq!(covering_seq_in(&cmp, &fr, b"c", u64::MAX), Some(7));
    }

    #[test]
    fn fragments_split_at_unique_boundaries() {
        let s = set();
        s.add(b"a", b"m", 1);
        s.add(b"f", b"z", 2);
        assert_eq!(
            frags(&s),
            vec![f("a", "f", &[1]), f("f", "m", &[2, 1]), f("m", "z", &[2])]
        );
    }

    #[test]
    fn adjacent_fragments_with_equal_stacks_merge() {
        let s = set();
        // Two spans meeting exactly at `m` with the SAME sequence would split
        // at `m` naively; the stacks are equal so the fragments merge.
        s.add(b"a", b"m", 4);
        s.add(b"m", b"z", 4);
        assert_eq!(frags(&s), vec![f("a", "z", &[4])]);

        // A boundary introduced by an unrelated span inside a uniformly
        // covered region also merges away once that span is older *and*
        // identical — but not when the stacks differ.
        let s2 = set();
        s2.add(b"a", b"z", 4);
        s2.add(b"f", b"h", 9);
        assert_eq!(
            frags(&s2),
            vec![f("a", "f", &[4]), f("f", "h", &[9, 4]), f("h", "z", &[4])]
        );
    }

    #[test]
    fn fragments_are_clipped_to_the_requested_interval() {
        let s = set();
        s.add(b"a", b"z", 3);
        assert_eq!(
            s.fragments(Some(b"f"), Some(b"m")).collect::<Vec<_>>(),
            vec![f("f", "m", &[3])]
        );
        // A span entirely outside the interval contributes nothing.
        let s2 = set();
        s2.add(b"a", b"c", 3);
        assert_eq!(s2.fragments(Some(b"f"), Some(b"m")).count(), 0);
    }

    #[test]
    fn fragment_section_round_trips() {
        let want = vec![f("a", "f", &[9, 4, 1]), f("f", "m", &[7])];
        let got = decode_fragments(&encode_fragments(&want)).unwrap();
        assert_eq!(got, want);
        assert_eq!(
            decode_fragments(&encode_fragments(&[])).unwrap(),
            Vec::new()
        );
    }

    #[test]
    fn fragment_section_rejects_malformed_payloads() {
        let good = encode_fragments(&[f("a", "f", &[9, 4])]);
        // Truncated.
        assert!(decode_fragments(&good[..good.len() - 1]).is_err());
        // Trailing bytes past the promised count.
        let mut extra = good.clone();
        extra.push(0);
        assert!(decode_fragments(&extra).is_err());
        // An ascending (therefore un-writable) sequence stack.
        let bad = encode_fragments(&[Fragment {
            start: b"a".to_vec(),
            end: b"f".to_vec(),
            seqs: vec![1, 9],
        }]);
        assert!(decode_fragments(&bad).is_err());
    }

    // ---- the unified form: one set, every family in its own order -----------

    fn pk(id: u64, key: &[u8]) -> Vec<u8> {
        let mut k = id.to_be_bytes().to_vec();
        k.extend_from_slice(key);
        k
    }

    /// Three families sharing one set: byte order, its reverse, and
    /// case-insensitive. The ids are chosen so the reverse family sits between
    /// the other two.
    fn three_families() -> (Arc<FamilyComparators>, [(u64, ComparatorRef); 3]) {
        use crate::comparator::comparator_by_name;
        let families = [
            (3, comparator_by_name("memcmp").unwrap()),
            (4, comparator_by_name("reverse").unwrap()),
            (5, comparator_by_name("case_insensitive").unwrap()),
        ];
        let registry = FamilyComparators::default();
        for (id, cmp) in &families {
            registry.set(*id, cmp.clone());
        }
        (Arc::new(registry), families)
    }

    #[test]
    fn prefixed_order_is_the_family_order_behind_the_id() {
        let (registry, _) = three_families();
        let s = RangeTombstoneSet::prefixed(registry);
        // Valid only in the reverse family's order: descending bytes.
        s.add(&pk(4, b"k7"), &pk(4, b"k4"), 9);
        for (key, covered) in [("k8", false), ("k7", true), ("k5", true), ("k4", false)] {
            assert_eq!(
                s.covering_seq(&pk(4, key.as_bytes()), u64::MAX),
                covered.then_some(9),
                "{key}"
            );
            // The same bytes under another family's id are another key.
            assert_eq!(s.covering_seq(&pk(3, key.as_bytes()), u64::MAX), None);
            assert_eq!(s.covering_seq(&pk(5, key.as_bytes()), u64::MAX), None);
        }
        assert_eq!(
            frags(&s),
            vec![Fragment {
                start: pk(4, b"k7"),
                end: pk(4, b"k4"),
                seqs: vec![9],
            }]
        );
    }

    /// The oracle again, over three families with three orders in one set:
    /// the live set, each family's run of the fragment list, and a mask cursor
    /// walked both ways must all agree with a per-family brute force, and no
    /// family may see another's spans.
    #[test]
    fn prefixed_set_matches_a_per_family_oracle() {
        let (registry, families) = three_families();
        let keys: Vec<Vec<u8>> = [
            "A", "a", "Ab", "B", "b", "C", "c", "D", "d", "k1", "k4", "k7", "k9", "Z", "z",
        ]
        .iter()
        .map(|k| k.as_bytes().to_vec())
        .collect();
        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        for _round in 0..200 {
            let s = RangeTombstoneSet::prefixed(registry.clone());
            let mut oracle: Vec<(u64, Span)> = Vec::new();
            for i in 0..1 + next() % 8 {
                let (id, cmp) = &families[(next() % 3) as usize];
                let a = &keys[(next() % keys.len() as u64) as usize];
                let b = &keys[(next() % keys.len() as u64) as usize];
                // `delete_range` only admits `start < end` in the family's order.
                let (start, end) = match cmp.compare(a, b) {
                    std::cmp::Ordering::Less => (a, b),
                    std::cmp::Ordering::Greater => (b, a),
                    std::cmp::Ordering::Equal => continue,
                };
                let seq = 1 + i * 3;
                s.add(&pk(*id, start), &pk(*id, end), seq);
                oracle.push((
                    *id,
                    Span {
                        start: start.clone(),
                        end: end.clone(),
                        seq,
                    },
                ));
            }
            let snapshot = s.fragment_snapshot();
            for (id, cmp) in &families {
                let prefix = id.to_be_bytes();
                let run: Vec<&Fragment> = snapshot
                    .iter()
                    .filter(|f| f.start.starts_with(&prefix))
                    .collect();
                // What a flush writes into this family's table: sorted,
                // disjoint and non-empty in the family's order.
                for f in &run {
                    assert!(f.end.starts_with(&prefix), "a fragment crossed families");
                    assert!(cmp.compare(&f.start[8..], &f.end[8..]).is_lt(), "{f:?}");
                }
                for w in run.windows(2) {
                    assert!(
                        cmp.compare(&w[0].end[8..], &w[1].start[8..]).is_le(),
                        "family {id}: fragments overlap: {w:?}"
                    );
                }
                let want = |key: &[u8], read_seq: u64| {
                    oracle
                        .iter()
                        .filter(|(owner, sp)| {
                            owner == id
                                && sp.seq <= read_seq
                                && cmp.compare(&sp.start, key).is_le()
                                && cmp.compare(&sp.end, key).is_gt()
                        })
                        .map(|(_, sp)| sp.seq)
                        .max()
                };
                let mut sorted = keys.clone();
                sorted.sort_by(|a, b| cmp.compare(a, b));
                for read_seq in [0u64, 2, 5, 11, u64::MAX] {
                    let mut mask = RangeMask::default();
                    mask.push_prefixed_snapshot(snapshot.clone(), cmp, prefix, None, None);
                    for key in sorted.iter().chain(sorted.iter().rev()) {
                        let want = want(key, read_seq);
                        assert_eq!(
                            s.covering_seq(&pk(*id, key), read_seq),
                            want,
                            "family {id}: set disagrees at {key:?}@{read_seq} for {oracle:?}"
                        );
                        assert_eq!(
                            mask.covering_seq(cmp, key, read_seq),
                            want,
                            "family {id}: cursor disagrees at {key:?}@{read_seq} for {oracle:?}"
                        );
                    }
                    // A bounded window answers the same inside its bounds.
                    let (lo, hi) = (&sorted[3], &sorted[sorted.len() - 3]);
                    let mut mask = RangeMask::default();
                    mask.push_prefixed_snapshot(snapshot.clone(), cmp, prefix, Some(lo), Some(hi));
                    for key in &sorted[3..sorted.len() - 3] {
                        assert_eq!(
                            mask.covering_seq(cmp, key, read_seq),
                            want(key, read_seq),
                            "family {id}: bounded cursor disagrees at {key:?}@{read_seq}"
                        );
                    }
                }
            }
        }
    }

    /// A set binds a family's comparator when its first span arrives and keeps
    /// it: the family being dropped, or its id being given another comparator,
    /// cannot reorder spans the set already holds.
    #[test]
    fn a_bound_family_keeps_its_order_for_the_life_of_the_set() {
        let (registry, _) = three_families();
        let s = RangeTombstoneSet::prefixed(registry.clone());
        s.add(&pk(4, b"k7"), &pk(4, b"k4"), 9);
        registry.remove(4);
        s.add(&pk(4, b"k3"), &pk(4, b"k1"), 10);
        registry.set(4, default_comparator());
        s.add(&pk(4, b"k9"), &pk(4, b"k8"), 11);
        for (key, want) in [("k9", Some(11)), ("k8", None), ("k5", Some(9)), ("k2", Some(10))] {
            assert_eq!(s.covering_seq(&pk(4, key.as_bytes()), u64::MAX), want, "{key}");
        }
        assert_eq!(frags(&s).len(), 3);
    }

    /// A span whose family no longer exists when it arrives (replayed from the
    /// WAL of a dropped family) is ordered by its bytes. It may be an empty
    /// interval there and fragment to nothing, but it still holds its id.
    #[test]
    fn a_span_of_no_family_is_ordered_by_bytes_and_still_holds_its_id() {
        let (registry, _) = three_families();
        let s = RangeTombstoneSet::prefixed(registry);
        s.add(&pk(9, b"k7"), &pk(9, b"k4"), 9); // a reverse family's span, once
        s.add(&pk(4, b"k7"), &pk(4, b"k4"), 10);
        assert_eq!(s.covering_seq(&pk(9, b"k5"), u64::MAX), None);
        assert!(frags(&s).iter().all(|f| f.start.starts_with(&4u64.to_be_bytes())));
        assert!(s.holds_prefix(&9u64.to_be_bytes()));
        assert!(s.holds_prefix(&4u64.to_be_bytes()));
        assert!(!s.holds_prefix(&3u64.to_be_bytes()));
        // The family beside it is unaffected.
        assert_eq!(s.covering_seq(&pk(4, b"k5"), u64::MAX), Some(10));
    }

    /// Bounds shorter than a family id never come from a writer; they must
    /// still sort consistently, or one of them would break every search.
    #[test]
    fn prefixed_order_is_total_over_short_and_foreign_keys() {
        let (_, families) = three_families();
        let order = PrefixedOrder {
            families: families
                .iter()
                .map(|(id, cmp)| (id.to_be_bytes(), cmp.clone()))
                .collect(),
        };
        let mut keys: Vec<Vec<u8>> = vec![
            vec![],
            vec![0],
            vec![0; 7],
            4u64.to_be_bytes()[..7].to_vec(),
        ];
        for id in [3u64, 4, 5, 6] {
            for tail in ["", "A", "a", "B", "b", "k1", "k9"] {
                keys.push(pk(id, tail.as_bytes()));
            }
        }
        for a in &keys {
            for b in &keys {
                let ab = order.compare(a, b);
                assert_eq!(ab, order.compare(b, a).reverse(), "antisymmetry: {a:?} {b:?}");
                assert_eq!(ab.is_eq(), a == b, "Equal iff identical: {a:?} {b:?}");
                for c in &keys {
                    if ab.is_le() && order.compare(b, c).is_le() {
                        assert!(order.compare(a, c).is_le(), "not transitive: {a:?} {b:?} {c:?}");
                    }
                }
            }
        }
    }

    // ---- fragments cut in byte order for a family that is not ---------------

    fn span(start: &[u8], end: &[u8], seq: u64) -> Span {
        Span {
            start: start.to_vec(),
            end: end.to_vec(),
            seq,
        }
    }

    /// What the unified flush of 0.9.0-0.20.x wrote for `spans`: the ones that
    /// are not an empty interval in byte order, fragmented in byte order.
    fn old_flush(spans: &[Span]) -> (Vec<Span>, Vec<Fragment>) {
        let kept: Vec<Span> = spans.iter().filter(|s| s.start < s.end).cloned().collect();
        let list = fragment_spans(&default_comparator(), &kept, None, None);
        (kept, list)
    }

    #[test]
    fn well_formed_checks_every_fragment_the_first_included() {
        let cmp = crate::comparator::comparator_by_name("case_insensitive").unwrap();
        // `[B, a)` is inverted under the comparator and first in the list: the
        // one fragment a pairwise walk never examines.
        let list = vec![f("B", "a", &[2]), f("a", "c", &[2, 1]), f("c", "d", &[2])];
        assert!(fragments_well_formed(&default_comparator(), &list));
        assert!(!fragments_well_formed(&cmp, &list));
        assert!(!fragments_well_formed(&cmp, &[f("b", "b", &[1])]), "empty");
        assert!(!fragments_well_formed(&cmp, &[f("a", "c", &[1]), f("b", "d", &[2])]));
        assert!(fragments_well_formed(&cmp, &[f("a", "B", &[1]), f("B", "d", &[2])]));
        assert!(fragments_well_formed(&cmp, &[]));
    }

    #[test]
    fn salvage_rebuilds_the_spans_a_byte_order_list_was_cut_from() {
        // The accepted-and-misread shape.
        let cmp = crate::comparator::comparator_by_name("case_insensitive").unwrap();
        let spans = [span(b"a", b"c", 1), span(b"B", b"d", 2)];
        let (_, list) = old_flush(&spans);
        assert_eq!(
            list,
            vec![f("B", "a", &[2]), f("a", "c", &[2, 1]), f("c", "d", &[2])]
        );
        let rebuilt = salvage_byte_order_fragments(&cmp, &list).unwrap();
        assert_eq!(
            rebuilt,
            vec![f("a", "B", &[1]), f("B", "c", &[2, 1]), f("c", "d", &[2])]
        );
        // `Aa` sits in `[a, B)`: only the first span covers it.
        assert_eq!(covering_seq_in(&cmp, &rebuilt, b"Aa", u64::MAX), Some(1));

        // The unsorted shape: two `int64` spans on either side of zero.
        let cmp = crate::comparator::comparator_by_name("int64").unwrap();
        let i = |n: i64| n.to_be_bytes();
        let spans = [span(&i(1), &i(300), 8), span(&i(-300), &i(-1), 9)];
        let (_, list) = old_flush(&spans);
        assert!(!fragments_well_formed(&cmp, &list));
        assert_eq!(
            salvage_byte_order_fragments(&cmp, &list).unwrap(),
            fragment_spans(&cmp, &spans, None, None)
        );
    }

    #[test]
    fn salvage_refuses_what_no_flush_wrote() {
        let cmp = crate::comparator::comparator_by_name("case_insensitive").unwrap();
        // One sequence, two runs that do not abut: not one span.
        let e = salvage_byte_order_fragments(&cmp, &[f("B", "C", &[7]), f("a", "b", &[7])])
            .unwrap_err();
        assert_eq!(e.kind(), "corruption");
        assert!(e.to_string().contains("two separate intervals"), "{e}");
        // A span `delete_range` would have refused under the comparator.
        let e = salvage_byte_order_fragments(&cmp, &[f("B", "a", &[7])]).unwrap_err();
        assert_eq!(e.kind(), "corruption");
        assert!(e.to_string().contains("empty under the table's comparator"), "{e}");
    }

    /// The property the reader's rule rests on, over random span sets and
    /// three orders that are not byte order: the byte-order list of the spans
    /// an old flush kept is either well formed under the comparator — and is
    /// then exactly the comparator's own list — or it is not, and the salvage
    /// rebuilds exactly that list from it.
    #[test]
    fn a_byte_order_list_is_the_comparators_list_or_rebuilds_into_it() {
        use crate::comparator::{comparator_by_name, FnComparator};
        let ints: Vec<Vec<u8>> = [i64::MIN, -300, -2, -1, 0, 1, 2, 300, i64::MAX]
            .iter()
            .map(|n| n.to_be_bytes().to_vec())
            .collect();
        let words: Vec<Vec<u8>> = ["A", "a", "Aa", "Ab", "B", "b", "C", "c", "D", "d", "Z", "z"]
            .iter()
            .map(|k| k.as_bytes().to_vec())
            .collect();
        let counted: Vec<Vec<u8>> = ["k1", "k2", "k8", "k9", "k10", "k11", "k12", "k100"]
            .iter()
            .map(|k| k.as_bytes().to_vec())
            .collect();
        let shortlex: ComparatorRef = Arc::new(FnComparator::new("shortlex", |a, b| {
            a.len().cmp(&b.len()).then_with(|| a.cmp(b))
        }));
        let orders = [
            (comparator_by_name("int64").unwrap(), ints),
            (comparator_by_name("case_insensitive").unwrap(), words),
            (shortlex, counted),
        ];
        let mut rng = 0x5eed_1234_abcd_ef01u64;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let (mut same, mut rebuilt) = (0, 0);
        for (cmp, keys) in &orders {
            for _round in 0..400 {
                let mut spans = Vec::new();
                for i in 0..1 + next() % 5 {
                    let a = &keys[(next() % keys.len() as u64) as usize];
                    let b = &keys[(next() % keys.len() as u64) as usize];
                    // What `delete_range` admits: `start < end` in the order.
                    match cmp.compare(a, b) {
                        std::cmp::Ordering::Less => spans.push(span(a, b, 1 + i)),
                        std::cmp::Ordering::Greater => spans.push(span(b, a, 1 + i)),
                        std::cmp::Ordering::Equal => {}
                    }
                }
                let (kept, list) = old_flush(&spans);
                let want = fragment_spans(cmp, &kept, None, None);
                if fragments_well_formed(cmp, &list) {
                    assert_eq!(list, want, "{}: well formed and different", cmp.name());
                    same += 1;
                } else {
                    assert_eq!(
                        salvage_byte_order_fragments(cmp, &list).unwrap(),
                        want,
                        "{}: {spans:?}",
                        cmp.name()
                    );
                    rebuilt += 1;
                }
            }
        }
        assert!(same > 100 && rebuilt > 100, "{same} well formed, {rebuilt} rebuilt");
    }

    /// Brute-force oracle: every key of a small space, against every span the
    /// set holds. Both the live set and the fragment form must agree with it,
    /// which is what pins fragmentation as a *representation* change rather
    /// than a semantic one.
    #[test]
    fn random_spans_match_a_brute_force_oracle() {
        let cmp = default_comparator();
        let keys: Vec<Vec<u8>> = (0u8..16).map(|k| vec![b'a' + k]).collect();
        let mut rng = 0x1234_5678_9abc_def0u64;
        let mut next = || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        for _round in 0..200 {
            let s = set();
            let mut oracle: Vec<Span> = Vec::new();
            let n = 1 + (next() % 6) as usize;
            for i in 0..n {
                let a = (next() % 15) as usize;
                let b = a + 1 + (next() % (16 - a as u64 - 1)) as usize;
                let seq = 1 + i as u64 * 3;
                s.add(&keys[a], &keys[b], seq);
                oracle.push(Span {
                    start: keys[a].clone(),
                    end: keys[b].clone(),
                    seq,
                });
            }
            let fr = frags(&s);
            // Fragments must be sorted and disjoint.
            for w in fr.windows(2) {
                assert!(
                    cmp.compare(&w[0].end, &w[1].start).is_le(),
                    "fragments overlap: {w:?}"
                );
            }
            for read_seq in [0u64, 2, 5, 8, u64::MAX] {
                for key in &keys {
                    let want = oracle
                        .iter()
                        .filter(|sp| {
                            sp.seq <= read_seq
                                && cmp.compare(&sp.start, key).is_le()
                                && cmp.compare(&sp.end, key).is_gt()
                        })
                        .map(|sp| sp.seq)
                        .max();
                    assert_eq!(
                        s.covering_seq(key, read_seq),
                        want,
                        "set disagrees at {key:?}@{read_seq} for {:?}",
                        s.spans()
                    );
                    assert_eq!(
                        covering_seq_in(&cmp, &fr, key, read_seq),
                        want,
                        "fragments disagree at {key:?}@{read_seq} for {fr:?}"
                    );
                    // And the scan-shaped cursor, walked forward then backward.
                    let mut mask = RangeMask::default();
                    mask.push(fr.clone());
                    assert_eq!(mask.covering_seq(&cmp, key, read_seq), want);
                }
                // One cursor walked monotonically over the whole space, in both
                // directions, must match the per-key binary search.
                let mut mask = RangeMask::default();
                mask.push(fr.clone());
                for key in keys.iter().chain(keys.iter().rev()) {
                    assert_eq!(
                        mask.covering_seq(&cmp, key, read_seq),
                        covering_seq_in(&cmp, &fr, key, read_seq),
                        "cursor and binary search disagree at {key:?}"
                    );
                }
            }
        }
    }
}
