//! Durable prepared transactions (3.2): the in-memory half of two-phase
//! commit.
//!
//! ondaDB is a **participant**, never a coordinator: it holds the durable
//! prepare and resolves it by a stable external id, and every decision about
//! *whether* to commit belongs to the layer above. Nothing here ever aborts a
//! prepare on its own — not on a timeout, not at close, not at open.
//!
//! Two structures do the work. The [`PreparedRegistry`] holds every unresolved
//! prepare, keyed both by id (for resolve) and by what it reserves (for the
//! reservation check every commit performs under `commit_mu`): a point write
//! reserves `(cf_id, user key)`, a range delete the half-open span it deletes. [`WalGenState`]
//! holds the WAL generation pins: a generation may not be unlinked while a
//! prepare or a not-yet-durable decision still lives in it.
//!
//! The two are separate locks on purpose — the registry is taken inside
//! `commit_mu` on the write path, while the generation state is taken by flush
//! workers that hold no commit lock at all. They never nest: no code path holds
//! one while acquiring the other. See `docs/concurrency-and-safety.md`.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use crate::comparator::ComparatorRef;
use crate::error::{OndaError, Result};

/// One buffered write of a prepared transaction, as `(offset, len)` ranges into
/// the entry's arena.
///
/// The column family is named by its **durable** id (`ColumnFamily::id()`, the
/// FNV-1a of the name) and never by an `Arc` address: a dropped-and-recreated
/// family reuses the address but keeps the id, and the reservation must follow
/// the data, not the handle. Same key 3.3's lock manager will use.
#[derive(Debug, Clone)]
pub(crate) struct PreparedWrite {
    pub cf_id: u64,
    /// The user key; a range delete's start bound.
    pub key: (usize, usize),
    /// The value; a range delete's exclusive end bound, as a user key.
    pub value: (usize, usize),
    pub ttl: i64,
    /// Record kind; see [`crate::wal::Record::kind`].
    pub kind: u64,
}

impl PreparedWrite {
    /// Whether this write is a range delete (kind 5): `key` and `value` are
    /// then the span's bounds, and it reserves the span rather than a key.
    pub fn is_range(&self) -> bool {
        self.kind == crate::format::KIND_RANGE_DELETE
    }
}

/// One unresolved prepared transaction.
#[derive(Debug)]
pub(crate) struct PreparedEntry {
    pub id: [u8; 16],
    pub cf_ids: Vec<u64>,
    /// The transaction's arena, moved out of the `Txn` rather than copied.
    /// It never re-enters `txn::BUF_POOL`: pinning an up-to-32-MiB buffer in a
    /// thread-local for an unbounded prepare lifetime is exactly what the pool's
    /// caps exist to prevent.
    pub buf: Vec<u8>,
    pub writes: Vec<PreparedWrite>,
    /// `util::now_nanos` at prepare, for [`PreparedInfo::age`].
    pub prepared_at: i64,
    /// Charge against `Options::max_prepared_bytes`.
    pub bytes: usize,
    /// Unified WAL generation the prepare frame landed in.
    pub prepare_gen: u64,
}

impl PreparedEntry {
    /// This entry's writes as `(cf_id, key, value)` triples borrowed from the
    /// arena.
    pub fn records(&self) -> impl std::iter::Iterator<Item = (u64, &[u8], &[u8], &PreparedWrite)> {
        self.writes.iter().map(move |w| {
            (
                w.cf_id,
                &self.buf[w.key.0..w.key.0 + w.key.1],
                &self.buf[w.value.0..w.value.0 + w.value.1],
                w,
            )
        })
    }
}

/// Operator-visible description of one unresolved prepared transaction.
///
/// This is the whole of ondaDB's answer to an abandoned prepare: it reports,
/// and a human (or the coordinator) decides. Nothing is ever auto-aborted, so
/// `age` growing without bound is information, not a trigger.
#[derive(Debug, Clone)]
pub struct PreparedInfo {
    /// The coordinator-supplied id.
    pub id: [u8; 16],
    /// Time since the prepare was made durable. Measured from a wall clock, so
    /// it survives neither a clock step nor a reopen exactly; it is an operator
    /// signal, not a deadline.
    pub age: Duration,
    /// Bytes this prepare holds against
    /// [`Options::max_prepared_bytes`](crate::Options::max_prepared_bytes).
    pub bytes: usize,
    /// The column families the prepare touches, by
    /// [`ColumnFamily::id()`](crate::ColumnFamily::id).
    pub cf_ids: Vec<u64>,
}

/// What a reservation probe ran into.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Held {
    /// A key a prepared point write (or merge operand) reserves.
    Key(Vec<u8>),
    /// The half-open span `[start, end)` a prepared range delete reserves.
    Span { start: Vec<u8>, end: Vec<u8> },
}

impl std::fmt::Display for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Held::Key(key) => write!(f, "key {key:?}"),
            Held::Span { start, end } => write!(f, "key range [{start:?}, {end:?})"),
        }
    }
}

/// A reservation another writer collided with: who holds it, and what it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReservationHit {
    pub owner: [u8; 16],
    pub held: Held,
}

/// One span a prepared range delete holds: `[start, end)` of one family.
#[derive(Debug)]
struct ReservedSpan {
    start: Vec<u8>,
    end: Vec<u8>,
    owner: [u8; 16],
}

impl ReservedSpan {
    fn hit(&self) -> ReservationHit {
        ReservationHit {
            owner: self.owner,
            held: Held::Span {
                start: self.start.clone(),
                end: self.end.clone(),
            },
        }
    }
}

/// The spans reserved in one column family, ordered for a logarithmic probe.
///
/// A point write probes this on **every commit** made while a prepared range
/// delete is undecided, so the probe is a binary search rather than a walk:
/// `spans` is sorted by start bound, and `reach[i]` names the span among
/// `spans[..=i]` whose end is greatest. A key is covered exactly when the
/// widest-reaching span that starts at or before it ends after it, and that
/// span is then the witness — it starts at or before the key and ends past it.
/// The same argument answers "does anything overlap `[start, end)`" from the
/// spans starting before `end`. Nothing here assumes the spans are disjoint:
/// one transaction may hold overlapping spans, and recovery registers whatever
/// the log holds.
///
/// The order is the family's own comparator, held here because a registry
/// keyed by durable id has no handle to ask. It cannot go stale: a family's
/// comparator is fixed for its life (invariant 7), and a family an unresolved
/// prepare touches can be neither dropped nor cleared.
#[derive(Debug)]
struct CfSpans {
    cmp: ComparatorRef,
    spans: Vec<ReservedSpan>,
    reach: Vec<usize>,
}

impl CfSpans {
    fn new(cmp: ComparatorRef) -> CfSpans {
        CfSpans {
            cmp,
            spans: Vec::new(),
            reach: Vec::new(),
        }
    }

    /// Restore the order and the reach index after `spans` changed.
    ///
    /// A full rebuild rather than an incremental insert: it runs once per
    /// prepare, resolve or abort, never on the commit path, and a prefix
    /// maximum has to be recomputed from the change onward in any case.
    fn rebuild(&mut self) {
        let cmp = self.cmp.clone();
        self.spans.sort_by(|a, b| cmp.compare(&a.start, &b.start));
        self.reach.clear();
        let mut widest = 0usize;
        for (i, span) in self.spans.iter().enumerate() {
            if cmp.compare(&span.end, &self.spans[widest].end).is_gt() {
                widest = i;
            }
            self.reach.push(widest);
        }
    }

    /// The widest-reaching span among the first `n`, if `n > 0`.
    fn widest_of_first(&self, n: usize) -> Option<&ReservedSpan> {
        Some(&self.spans[self.reach[n.checked_sub(1)?]])
    }

    /// A reserved span covering `key`, if any.
    fn covering(&self, key: &[u8]) -> Option<&ReservedSpan> {
        let n = self
            .spans
            .partition_point(|s| self.cmp.compare(&s.start, key).is_le());
        self.widest_of_first(n)
            .filter(|s| self.cmp.compare(&s.end, key).is_gt())
    }

    /// A reserved span overlapping `[start, end)`, if any.
    fn overlapping(&self, start: &[u8], end: &[u8]) -> Option<&ReservedSpan> {
        let n = self
            .spans
            .partition_point(|s| self.cmp.compare(&s.start, end).is_lt());
        self.widest_of_first(n)
            .filter(|s| self.cmp.compare(&s.end, start).is_gt())
    }
}

/// Reservation registry: every unresolved prepare, by id and by what it holds.
///
/// Every field is guarded by the one mutex that wraps the registry
/// (`DbInner::prepared`). A reservation is *decided* under `commit_mu` as
/// well: a commit probes and applies, and a prepare validates and registers,
/// inside one `commit_mu` acquisition each, which is what makes
/// first-preparer-wins hold for a span exactly as it does for a key.
#[derive(Debug, Default)]
pub(crate) struct PreparedRegistry {
    by_id: HashMap<[u8; 16], PreparedEntry>,
    /// `(cf.id(), user key) -> owning transaction id`. First preparer wins.
    by_key: HashMap<(u64, Vec<u8>), [u8; 16]>,
    /// `cf.id() -> the spans prepared range deletes hold in that family`.
    /// Empty — not merely holding empty sets — whenever no prepared range
    /// delete is undecided, so the point path's extra probe is one
    /// `is_empty` in every database that never prepares one.
    spans: HashMap<u64, CfSpans>,
    /// Ids that are resolved but whose WAL generations are not both unlinked,
    /// each with its outcome (`true` committed, `false` aborted).
    ///
    /// An id may only be reused once its prepare *and* its decision are off
    /// disk: reusing it earlier would put two prepare frames with the same id
    /// in the replayed set, which recovery cannot disambiguate. The outcome
    /// answers a coordinator's retry: the same verb again is `Ok`, the other
    /// one `Conflict` — never an `Ok` for an outcome that did not happen.
    retiring: HashMap<[u8; 16], bool>,
    bytes: usize,
    max_bytes: usize,
}

impl PreparedRegistry {
    pub fn new(max_bytes: usize) -> PreparedRegistry {
        PreparedRegistry {
            max_bytes,
            ..Default::default()
        }
    }

    /// Number of unresolved prepares.
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    /// Whether nothing is reserved. The ordinary commit path's fast exit.
    pub fn is_empty(&self) -> bool {
        self.by_key.is_empty() && self.spans.is_empty()
    }

    /// The reservation a **point write** to `(cf_id, key)` collides with, if
    /// any: the key itself, reserved by a prepared point write, or a span a
    /// prepared range delete holds over it.
    ///
    /// The span has to refuse the write for the same reason the key does. The
    /// prepared delete takes its sequence at the decision, so a write let in
    /// under it now would be erased by a delete that was, to every caller,
    /// already in place when the write was acknowledged.
    pub fn conflict_for_key(&self, cf_id: u64, key: &[u8]) -> Option<ReservationHit> {
        // The probe allocates only when a key is reserved, and the ordinary
        // commit path checks `is_empty` before ever calling this.
        if !self.by_key.is_empty() {
            if let Some(owner) = self.by_key.get(&(cf_id, key.to_vec())) {
                return Some(ReservationHit {
                    owner: *owner,
                    held: Held::Key(key.to_vec()),
                });
            }
        }
        if self.spans.is_empty() {
            return None;
        }
        self.spans.get(&cf_id)?.covering(key).map(ReservedSpan::hit)
    }

    /// The transaction reserving `(cf_id, key)`, by key or by span.
    #[cfg(test)]
    pub fn owner_of(&self, cf_id: u64, key: &[u8]) -> Option<[u8; 16]> {
        self.conflict_for_key(cf_id, key).map(|hit| hit.owner)
    }

    /// The reservation a **range delete** of `[start, end)` in `cf_id`
    /// collides with, if any: a reserved span it overlaps, or a reserved key
    /// it covers, wherever in the interval that is.
    ///
    /// A range delete covering a reserved key is another writer changing it,
    /// so it has to be refused like a point write to that key — and a hash
    /// probe cannot answer a span. The reserved *keys* are therefore walked,
    /// which is what a hash map allows: the registry holds the writesets of
    /// the unresolved prepares (normally none), and range deletes are
    /// documented as rare and bulk. The reserved *spans* are probed in
    /// logarithmic time, as for a point. The ordinary point path never
    /// reaches here.
    pub fn conflict_for_span(
        &self,
        cf_id: u64,
        cmp: &ComparatorRef,
        start: &[u8],
        end: &[u8],
    ) -> Option<ReservationHit> {
        if let Some(span) = self
            .spans
            .get(&cf_id)
            .and_then(|spans| spans.overlapping(start, end))
        {
            return Some(span.hit());
        }
        self.by_key
            .iter()
            .find(|((cf, key), _)| {
                *cf == cf_id && cmp.compare(start, key).is_le() && cmp.compare(end, key).is_gt()
            })
            .map(|((_, key), id)| ReservationHit {
                owner: *id,
                held: Held::Key(key.clone()),
            })
    }

    /// Whether `id` names a live prepare, or one whose generations are still
    /// being retired.
    pub fn knows(&self, id: &[u8; 16]) -> bool {
        self.by_id.contains_key(id) || self.retiring.contains_key(id)
    }

    /// How `id` was decided, when it was resolved and its WAL generations are
    /// not yet unlinked: `Some(true)` committed, `Some(false)` aborted.
    ///
    /// This is what makes a coordinator retry idempotent: a second
    /// `commit_prepared` for an id committed in this state returns `Ok`
    /// without applying anything, rather than `NotFound`; for one aborted it
    /// returns `Conflict` (and `abort_prepared` the other way round).
    pub fn retired_outcome(&self, id: &[u8; 16]) -> Option<bool> {
        self.retiring.get(id).copied()
    }

    pub fn get(&self, id: &[u8; 16]) -> Option<&PreparedEntry> {
        self.by_id.get(id)
    }

    /// Bytes currently charged against the cap.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Reject `entry` if admitting it would exceed the byte cap.
    ///
    /// `TooLarge` rather than `MemoryLimit`: the doc comment on the former —
    /// "value or request exceeds a hard size limit" — is what this is, and
    /// `MemoryLimit` stays dead rather than gaining one caller.
    pub fn check_capacity(&self, bytes: usize) -> Result<()> {
        if self.bytes.saturating_add(bytes) > self.max_bytes {
            return Err(OndaError::TooLarge(format!(
                "prepared transaction of {bytes} bytes would take the database past \
                 max_prepared_bytes ({}); {} bytes are held by {} unresolved prepare(s)",
                self.max_bytes,
                self.bytes,
                self.by_id.len()
            )));
        }
        Ok(())
    }

    /// Register a prepare, reserving every key it writes and every span it
    /// deletes.
    ///
    /// The caller has already checked for overlap and for a duplicate id under
    /// `commit_mu`; this is the state change alone, so the check and the
    /// registration cannot be split by another writer.
    ///
    /// `cmp_of` gives the comparator of a family by its durable id. It is
    /// asked only for a family this prepare holds a range delete in and that
    /// holds no span yet.
    pub fn register(&mut self, entry: PreparedEntry, cmp_of: impl Fn(u64) -> ComparatorRef) {
        debug_assert!(!self.knows(&entry.id));
        let mut spanned: Vec<u64> = Vec::new();
        for (cf_id, key, value, write) in entry.records() {
            if !write.is_range() {
                self.by_key.insert((cf_id, key.to_vec()), entry.id);
                continue;
            }
            let spans = self
                .spans
                .entry(cf_id)
                .or_insert_with(|| CfSpans::new(cmp_of(cf_id)));
            // `[start, end)` with `end` at or before `start` holds no key, so
            // it reserves nothing. `delete_range` refuses it; only a frame no
            // writer produced can carry it here, and admitting it would let
            // the reach index name a span that covers nothing as a witness.
            if spans.cmp.compare(key, value).is_lt() {
                spans.spans.push(ReservedSpan {
                    start: key.to_vec(),
                    end: value.to_vec(),
                    owner: entry.id,
                });
            }
            if !spanned.contains(&cf_id) {
                spanned.push(cf_id);
            }
        }
        for cf_id in spanned {
            if let Some(spans) = self.spans.get_mut(&cf_id) {
                spans.rebuild();
            }
        }
        // No family may be left holding an empty set (see `spans`).
        self.spans.retain(|_, spans| !spans.spans.is_empty());
        self.bytes = self.bytes.saturating_add(entry.bytes);
        self.by_id.insert(entry.id, entry);
    }

    /// Force-register a prepare recovered from the WAL, past the byte cap.
    ///
    /// The cap governs *new* prepares. Refusing to open a database because of
    /// durable state already on disk is the wrong failure mode: the operator
    /// would have no way to see, let alone abort, what is blocking them.
    ///
    /// The spans of its range deletes are reserved here like its keys, so they
    /// are held again before the open returns and the first write can arrive.
    pub fn register_recovered(
        &mut self,
        entry: PreparedEntry,
        cmp_of: impl Fn(u64) -> ComparatorRef,
    ) {
        self.register(entry, cmp_of);
    }

    /// Whether the recovered set alone is over the cap (open still succeeds;
    /// this is what the caller reports).
    pub fn over_capacity(&self) -> bool {
        self.bytes > self.max_bytes
    }

    /// Drop a prepare's registration and everything it reserved — keys and
    /// spans — returning the entry so the caller can apply or discard its
    /// records.
    ///
    /// The id stays *retiring* until both its WAL generations are unlinked, so
    /// a coordinator cannot reuse it while two prepare frames could coexist on
    /// disk.
    pub fn resolve(&mut self, id: &[u8; 16], committed: bool) -> Option<PreparedEntry> {
        let entry = self.by_id.remove(id)?;
        let mut ranged = false;
        for (cf_id, key, _, write) in entry.records() {
            if write.is_range() {
                ranged = true;
                continue;
            }
            // Only if this transaction still owns it: a key is never handed
            // over, but being explicit keeps the map consistent under any
            // future overlap rule.
            if self.by_key.get(&(cf_id, key.to_vec())) == Some(id) {
                self.by_key.remove(&(cf_id, key.to_vec()));
            }
        }
        if ranged {
            self.spans.retain(|_, spans| {
                spans.spans.retain(|span| &span.owner != id);
                spans.rebuild();
                !spans.spans.is_empty()
            });
        }
        self.bytes = self.bytes.saturating_sub(entry.bytes);
        self.retiring.insert(*id, committed);
        Some(entry)
    }

    /// Mark an id recovery found resolved, or decided with no prepare frame
    /// left, as retiring: spent until every generation naming it is unlinked
    /// (the sweep reports it, and [`forget`](Self::forget) frees it).
    ///
    /// A recovered pair is never registered, so without this a reopen forgot
    /// that its frames are on disk; and a decision whose prepare's generation
    /// was retired first (the ordering `WalGenState` enforces) names an id no
    /// frame prepares. A new prepare under either id would sit in a later
    /// generation than a decision naming it, and the next recovery, which
    /// takes a prepare's newest decision, would read it as decided by that old
    /// one.
    ///
    /// `committed` is the decision's outcome. An id recovery found decided
    /// both ways keeps the outcome of its newest decision (`decision_for`).
    pub fn mark_retiring(&mut self, id: [u8; 16], committed: bool) {
        self.retiring.insert(id, committed);
    }

    /// Release a retiring id for reuse — called once its generations are gone.
    pub fn forget(&mut self, id: &[u8; 16]) {
        self.retiring.remove(id);
    }

    /// Every unresolved prepare, for [`crate::DB::list_prepared`].
    pub fn list(&self, now: i64) -> Vec<PreparedInfo> {
        let mut out: Vec<PreparedInfo> = self
            .by_id
            .values()
            .map(|e| PreparedInfo {
                id: e.id,
                age: Duration::from_nanos(now.saturating_sub(e.prepared_at).max(0) as u64),
                bytes: e.bytes,
                cf_ids: e.cf_ids.clone(),
            })
            .collect();
        // Stable output: a `HashMap` iteration order would make the operator
        // view reshuffle between two calls that observed the same state.
        out.sort_unstable_by_key(|i| i.id);
        out
    }

    /// Whether any unresolved prepare writes to `cf_id` — a key or a span.
    ///
    /// Asked of the writes, not of [`PreparedEntry::cf_ids`]: for a recovered
    /// prepare that list came from the frame, where nothing ties it to the
    /// records' prefixes (neither engine's decoder checks one against the
    /// other), and this answer is what lets a family be dropped.
    pub fn touches_cf(&self, cf_id: u64) -> bool {
        self.by_id
            .values()
            .any(|e| e.writes.iter().any(|w| w.cf_id == cf_id))
    }
}

/// A resolved prepare whose WAL generations are not both unlinked yet.
#[derive(Debug, Clone, Copy)]
struct Tombstone {
    id: [u8; 16],
    prepare_gen: u64,
    decision_gen: u64,
    prepare_deleted: bool,
    decision_deleted: bool,
    /// Whether this tombstone is counted in `block_b[prepare_gen]`: its
    /// decision's generation has not flushed yet. It is cleared once, when
    /// that generation flushes (a flushed generation stays flushed or in
    /// flight until it is gone).
    holds_prepare: bool,
}

/// WAL generation pins and the retirement sweep.
///
/// A unified WAL generation is normally unlinked as soon as the immutable it
/// backs has flushed and the catalog edit is durable (invariant 1). A prepare
/// breaks that: its frame lives in generation `P` and its decision in whatever
/// generation `D >= P` is current at resolve time, and unlinking `P` while `D`
/// is still unflushed would let a reopen see a prepare with no decision and
/// re-register a reservation for a transaction that already committed — a
/// coordinator retry would then apply the writeset a second time.
///
/// So the pin covers the **pair**, with one ordering rule: *the prepare is
/// unlinked before its decision, never the other way round.* A crash after
/// unlinking `P` leaves a decision for an unknown id, which recovery treats as
/// a no-op — safe, because `P` only went once `D` was flushed, i.e. once the
/// applied records were durable in L0.
///
/// **Cost.** The sweep runs under `wal_gens` from `commit_prepared` and
/// `abort_prepared`, which hold `commit_mu`, so no step may scan every
/// tombstone per generation. Each of the three retirement conditions is a
/// per-generation counter (`live`, `block_b`, `block_c`) kept current by the
/// events that move it, and each tombstone is indexed by both of its
/// generations; a generation whose counters may have reached zero is queued
/// in `dirty`. Every generation is checked once per event that touched it and
/// every tombstone is touched a bounded number of times, so a whole sweep is
/// linear in the generations and tombstones it retires.
#[derive(Debug, Default)]
pub(crate) struct WalGenState {
    /// Generations whose flush has persisted the catalog but whose files are
    /// withheld by a pin, by generation number.
    flushed: BTreeMap<u64, String>,
    /// Unresolved prepares per generation. A multiset: several prepares may
    /// share a generation, and each holds it independently.
    live: BTreeMap<u64, usize>,
    /// Tombstones by a key that is never reused.
    tombs: HashMap<u64, Tombstone>,
    next_tomb: u64,
    /// Tombstone keys by prepare generation and by decision generation. A key
    /// whose tombstone completed may linger in the other generation's list;
    /// both lists go when their generation is confirmed gone.
    by_prepare: HashMap<u64, Vec<u64>>,
    by_decision: HashMap<u64, Vec<u64>>,
    /// Condition (b) per prepare generation: tombstones whose decision's
    /// generation has not flushed.
    block_b: HashMap<u64, usize>,
    /// Condition (c) per decision generation: tombstones whose prepare's
    /// generation, a different one, is not gone.
    block_c: HashMap<u64, usize>,
    /// Tombstones per id: an id is free for reuse once none names it.
    named: HashMap<[u8; 16], usize>,
    /// Generations to re-check at the next sweep.
    dirty: std::collections::BTreeSet<u64>,
    /// Generations [`sweep`](Self::sweep) handed out whose unlink is not yet
    /// confirmed ([`confirm_unlinked`](Self::confirm_unlinked)). Their
    /// tombstones still count them present: a decision's generation must not
    /// be handed out while its prepare's is only *about* to be unlinked —
    /// another thread's sweep would otherwise unlink the decision first, and
    /// a crash between the two would leave a prepare with no decision.
    unlinking: std::collections::BTreeSet<u64>,
}

fn decrement<K: std::hash::Hash + Eq>(map: &mut HashMap<K, usize>, key: K) {
    if let std::collections::hash_map::Entry::Occupied(mut e) = map.entry(key) {
        *e.get_mut() -= 1;
        if *e.get() == 0 {
            e.remove();
        }
    } else {
        debug_assert!(false, "counter decremented below zero");
    }
}

impl WalGenState {
    /// Generation number of a unified WAL path, by the same rule
    /// `UnifiedStore::open` scans with (`unified-wal-<gen>.log`).
    ///
    /// A stripe suffix (`.s1`) never appears here: `imm.wal_paths` holds base
    /// paths, and `wal::remove_wal_files` expands them.
    pub fn gen_of_path(path: &str) -> Option<u64> {
        let name = path.rsplit('/').next()?;
        name.strip_prefix("unified-wal-")?
            .strip_suffix(".log")?
            .parse()
            .ok()
    }

    /// Pin `gen` for an unresolved prepare.
    pub fn pin(&mut self, gen: u64) {
        *self.live.entry(gen).or_insert(0) += 1;
    }

    /// Release a prepare's pin and record the pair, so the sweep can enforce
    /// "a decision is never retired before its prepare".
    ///
    /// Every call must be matched by an earlier [`pin`](Self::pin) of
    /// `prepare_gen`: the counter is a multiset, and an unmatched release would
    /// silently drop *another* transaction's pin on the same generation.
    /// Recovery resolves prepares it never pinned, and uses
    /// [`record_pair`](Self::record_pair) for exactly that reason.
    pub fn resolved(&mut self, id: [u8; 16], prepare_gen: u64, decision_gen: u64) {
        match self.live.get_mut(&prepare_gen) {
            Some(n) => {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    self.live.remove(&prepare_gen);
                    self.dirty.insert(prepare_gen);
                }
            }
            None => debug_assert!(false, "resolved generation {prepare_gen} was never pinned"),
        }
        self.record_pair(id, prepare_gen, decision_gen);
    }

    /// Record a resolved pair **without** releasing a pin.
    ///
    /// Recovery's path: a prepare whose decision was already on disk is never
    /// registered and never pinned, but its two generations still have to
    /// retire in the right order.
    pub fn record_pair(&mut self, id: [u8; 16], prepare_gen: u64, decision_gen: u64) {
        self.insert_tomb(id, prepare_gen, decision_gen, false);
    }

    /// Record a decision whose prepare frame recovery did not find: its
    /// prepare's generation was unlinked first, as the retirement order
    /// allows. Only the decision's generation is left to go; the id is
    /// reported retired once it has.
    pub fn record_orphan(&mut self, id: [u8; 16], decision_gen: u64) {
        self.insert_tomb(id, decision_gen, decision_gen, true);
    }

    fn insert_tomb(&mut self, id: [u8; 16], prepare_gen: u64, decision_gen: u64, prepare_deleted: bool) {
        let key = self.next_tomb;
        self.next_tomb += 1;
        // (b) a prepare's generation waits until its decision is flushed —
        // otherwise a crash would leave the phantom prepare this whole
        // mechanism exists to prevent. A decision's generation being unlinked
        // right now counts as flushed.
        let holds_prepare = !prepare_deleted
            && !self.flushed.contains_key(&decision_gen)
            && !self.unlinking.contains(&decision_gen);
        if holds_prepare {
            *self.block_b.entry(prepare_gen).or_insert(0) += 1;
        }
        // (c) a decision generation waits for its prepare. The
        // `prepare_gen != decision_gen` exclusion is what keeps the predicate
        // from being circular when the pair shares one generation: those two
        // retire atomically with the file.
        if prepare_gen != decision_gen && !prepare_deleted {
            *self.block_c.entry(decision_gen).or_insert(0) += 1;
        }
        self.tombs.insert(
            key,
            Tombstone {
                id,
                prepare_gen,
                decision_gen,
                prepare_deleted,
                decision_deleted: false,
                holds_prepare,
            },
        );
        self.by_prepare.entry(prepare_gen).or_default().push(key);
        // Under its decision generation too when the two are one: that
        // generation flushing is still what clears (b) for it.
        self.by_decision.entry(decision_gen).or_default().push(key);
        *self.named.entry(id).or_insert(0) += 1;
        self.dirty.insert(prepare_gen);
        self.dirty.insert(decision_gen);
    }

    /// Mark a flushed generation's files as withheld, pending the sweep.
    pub fn mark_flushed(&mut self, gen: u64, path: String) {
        if self.flushed.insert(gen, path).is_some() {
            return;
        }
        self.dirty.insert(gen);
        // Every prepare whose decision lives here stops waiting on (b).
        for key in self.by_decision.get(&gen).into_iter().flatten() {
            if let Some(t) = self.tombs.get_mut(key) {
                if t.holds_prepare {
                    t.holds_prepare = false;
                    decrement(&mut self.block_b, t.prepare_gen);
                    self.dirty.insert(t.prepare_gen);
                }
            }
        }
    }

    /// Whether `gen`'s files are currently withheld by a pin.
    pub fn is_withheld(&self, gen: u64) -> bool {
        self.flushed.contains_key(&gen)
    }

    /// Number of generations whose files the pins are withholding.
    pub fn withheld(&self) -> usize {
        self.flushed.len()
    }

    /// Hand out every generation that may be unlinked now, **in unlink
    /// order**, and mark it in flight.
    ///
    /// The caller unlinks them outside the lock — the order is the contract,
    /// so it is returned rather than left to the caller's iteration — makes
    /// the unlinks durable, and only then reports them with
    /// [`confirm_unlinked`](Self::confirm_unlinked). Until then a tombstone
    /// still counts its generation present, so no sweep, on this thread or
    /// another, hands out a decision's generation before its prepare's is
    /// gone from disk; the generations the confirmation frees come out of
    /// the next sweep (`DbInner::sweep_wal_gens` loops). Handing a
    /// generation out changes no other generation's conditions, so one pass
    /// over the queued generations finds them all.
    pub fn sweep(&mut self) -> Vec<(u64, String)> {
        let mut out = Vec::new();
        for gen in std::mem::take(&mut self.dirty) {
            if self.retirable(gen) {
                let path = self.flushed.remove(&gen).expect("retirable checked flushed");
                self.unlinking.insert(gen);
                out.push((gen, path));
            }
        }
        out
    }

    /// Record that `gens`, handed out by [`sweep`](Self::sweep), are unlinked
    /// and the unlinks durable, and return the ids no tombstone names any
    /// more: free for reuse.
    pub fn confirm_unlinked(&mut self, gens: &[u64]) -> Vec<[u8; 16]> {
        let mut freed = Vec::new();
        for &g in gens {
            if !self.unlinking.remove(&g) {
                debug_assert!(false, "generation {g} confirmed but never handed out");
                continue;
            }
            for key in self.by_prepare.remove(&g).unwrap_or_default() {
                let Some(t) = self.tombs.get_mut(&key) else { continue };
                if !t.prepare_deleted {
                    t.prepare_deleted = true;
                    if t.holds_prepare {
                        // Unreachable — a held prepare is not retirable — but
                        // keep the counter exact.
                        t.holds_prepare = false;
                        decrement(&mut self.block_b, g);
                    }
                    if t.prepare_gen != t.decision_gen {
                        decrement(&mut self.block_c, t.decision_gen);
                        self.dirty.insert(t.decision_gen);
                    }
                }
                if t.prepare_gen == t.decision_gen {
                    t.decision_deleted = true;
                }
                self.complete_if_done(key, &mut freed);
            }
            for key in self.by_decision.remove(&g).unwrap_or_default() {
                if let Some(t) = self.tombs.get_mut(&key) {
                    t.decision_deleted = true;
                    self.complete_if_done(key, &mut freed);
                }
            }
        }
        freed.sort_unstable();
        freed.dedup();
        freed
    }

    fn complete_if_done(&mut self, key: u64, freed: &mut Vec<[u8; 16]>) {
        let Some(t) = self.tombs.get(&key) else { return };
        if !(t.prepare_deleted && t.decision_deleted) {
            return;
        }
        let id = t.id;
        self.tombs.remove(&key);
        // An id is free once no tombstone names it: a retried decision, or an
        // orphan's decisions in several generations, leave one each.
        decrement(&mut self.named, id);
        if !self.named.contains_key(&id) {
            freed.push(id);
        }
    }


    /// Sweep, unlink and confirm until nothing more retires — what
    /// `DbInner::sweep_wal_gens` does, without the filesystem. Tests only.
    #[cfg(test)]
    pub fn sweep_all(&mut self) -> (Vec<String>, Vec<[u8; 16]>) {
        let (mut unlink, mut retired) = (Vec::new(), Vec::new());
        loop {
            let batch = self.sweep();
            if batch.is_empty() {
                return (unlink, retired);
            }
            let gens: Vec<u64> = batch.iter().map(|(g, _)| *g).collect();
            unlink.extend(batch.into_iter().map(|(_, p)| p));
            retired.extend(self.confirm_unlinked(&gens));
        }
    }

    /// Whether every retirement condition holds for `gen`: it is flushed
    /// and withheld, (a) no unresolved prepare lives in it, and conditions
    /// (b) and (c) (see [`insert_tomb`](Self::insert_tomb)) block it nowhere.
    fn retirable(&self, gen: u64) -> bool {
        self.flushed.contains_key(&gen)
            && !self.live.contains_key(&gen)
            && !self.block_b.contains_key(&gen)
            && !self.block_c.contains_key(&gen)
    }
}

/// One prepare recovered by pass 1, before any decision has been matched to it.
#[derive(Debug)]
pub(crate) struct RecoveredPrepare {
    pub id: [u8; 16],
    // The frame's family-id list is not kept: the records' prefixes say which
    // families a prepare writes, and they are what recovery routes by.
    /// Records exactly as the frame carried them: keys still cf-id prefixed,
    /// every `seq` the `0` sentinel.
    pub records: Vec<crate::wal::Record>,
    pub gen: u64,
}

/// One decision recovered by pass 1.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RecoveredDecision {
    pub id: [u8; 16],
    pub commit: Option<(u64, u64)>,
    pub gen: u64,
}

/// What pass 1 of recovery collected, handed across the open boundary.
///
/// Order-free by construction: the unified WAL is four-striped in every mode
/// but `SyncMode::Full`, `prepare` and `commit_prepared` are separate API calls
/// that commonly run on different threads, and `Wal::replay` states outright
/// that record order across stripes is not meaningful. So pass 1 *collects* and
/// pass 2 *resolves*; nothing anywhere depends on having seen a prepare before
/// its decision.
#[derive(Debug, Default)]
pub(crate) struct RecoveredPrepares {
    pub prepares: Vec<RecoveredPrepare>,
    pub decisions: Vec<RecoveredDecision>,
    /// A wavesdb unified log's prepared transactions: string ids and batches
    /// naming their families, so they resolve against the catalog
    /// (`DbInner::install_waves08_prepares`), never through the 16-byte-id
    /// path above.
    #[cfg(feature = "waves08")]
    pub waves08: Option<crate::waves08::wal::Prepares>,
}

impl RecoveredPrepares {
    /// Record a prepare frame. Two *unresolved* prepares with the same id
    /// cannot both be legal: an id is reusable only once its previous
    /// instance's frames are off disk, which `PreparedRegistry::knows` enforces
    /// at prepare time.
    pub fn add_prepare(&mut self, p: RecoveredPrepare) -> Result<()> {
        if self.prepares.iter().any(|q| q.id == p.id) {
            return Err(OndaError::Corruption(format!(
                "two prepare records share transaction id {:02x?}; an id may only be \
                 reused once the previous instance is resolved and its WAL generations \
                 are unlinked",
                p.id
            )));
        }
        self.prepares.push(p);
        Ok(())
    }

    pub fn add_decision(&mut self, d: RecoveredDecision) {
        self.decisions.push(d);
    }

    /// The newest decision for the prepare of `id` read from generation
    /// `prepare_gen`, or `None`.
    ///
    /// "Newest" is by generation: a retried `commit_prepared` after a crash can
    /// legitimately write a second decision in a later generation, and the
    /// later one is the one whose sequences were reserved most recently. Within
    /// one generation the stripes have no order, but a second decision in the
    /// *same* generation can only be a retry of an identical one — the entry is
    /// resolved before `commit_mu` is dropped.
    ///
    /// A decision in an **older** generation than the prepare is never its
    /// decision: a decision is appended after its prepare, so it lands in the
    /// prepare's generation or a later one. One there decided an earlier
    /// prepare under the same id, whose own generation was retired first (the
    /// order `WalGenState` enforces); a binary that let the id be prepared
    /// again left exactly that, and pairing the two read the new, undecided
    /// prepare as decided by the old one.
    pub fn decision_for(&self, id: &[u8; 16], prepare_gen: u64) -> Option<RecoveredDecision> {
        self.decisions
            .iter()
            .filter(|d| &d.id == id && d.gen >= prepare_gen)
            .max_by_key(|d| d.gen)
            .copied()
    }

    /// Every decision no surviving prepare pairs with (`decision_for`), once
    /// per `(id, generation)`, sorted by id and then generation: one whose
    /// prepare's generation retired first, one older than the prepare its id
    /// now names, and the earlier decisions of a pair, which a retry after a
    /// crash leaves in older generations. Each is a no-op whose generation
    /// still names its id (`WalGenState::record_orphan`).
    pub fn unpaired_decisions(&self) -> Vec<RecoveredDecision> {
        let paired: HashMap<[u8; 16], u64> = self
            .prepares
            .iter()
            .filter_map(|p| self.decision_for(&p.id, p.gen).map(|d| (p.id, d.gen)))
            .collect();
        let mut out: Vec<RecoveredDecision> = self
            .decisions
            .iter()
            .filter(|d| paired.get(&d.id) != Some(&d.gen))
            .copied()
            .collect();
        out.sort_unstable_by_key(|d| (d.id, d.gen));
        out.dedup_by_key(|d| (d.id, d.gen));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: u8, cf_id: u64, key: &[u8], bytes: usize) -> PreparedEntry {
        PreparedEntry {
            id: [id; 16],
            cf_ids: vec![cf_id],
            buf: key.to_vec(),
            writes: vec![PreparedWrite {
                cf_id,
                key: (0, key.len()),
                value: (key.len(), 0),
                ttl: 0,
                kind: crate::format::KIND_PUT,
            }],
            prepared_at: 0,
            bytes,
            prepare_gen: 0,
        }
    }

    fn bytewise(_cf_id: u64) -> ComparatorRef {
        crate::comparator::default_comparator()
    }

    /// A prepare of `id` holding one range delete per `(cf_id, start, end)`.
    fn ranged(id: u8, spans: &[(u64, &[u8], &[u8])]) -> PreparedEntry {
        let mut buf = Vec::new();
        let mut writes = Vec::new();
        for (cf_id, start, end) in spans {
            let key = (buf.len(), start.len());
            buf.extend_from_slice(start);
            let value = (buf.len(), end.len());
            buf.extend_from_slice(end);
            writes.push(PreparedWrite {
                cf_id: *cf_id,
                key,
                value,
                ttl: 0,
                kind: crate::format::KIND_RANGE_DELETE,
            });
        }
        let mut cf_ids: Vec<u64> = spans.iter().map(|s| s.0).collect();
        cf_ids.sort_unstable();
        cf_ids.dedup();
        PreparedEntry {
            id: [id; 16],
            cf_ids,
            buf,
            writes,
            prepared_at: 0,
            bytes: 1,
            prepare_gen: 0,
        }
    }

    /// A prepared range delete holds its whole half-open span, in its own
    /// family only: a point write anywhere inside it is refused, one at the
    /// exclusive end or before the start is not.
    #[test]
    fn a_span_reserves_every_key_it_covers() {
        let mut reg = PreparedRegistry::new(1 << 20);
        assert!(reg.is_empty());
        reg.register(ranged(1, &[(7, b"d", b"m")]), bytewise);
        assert!(!reg.is_empty(), "a span alone is a reservation");
        for inside in [&b"d"[..], b"da", b"k", b"lzzz"] {
            let hit = reg.conflict_for_key(7, inside).expect("inside the span");
            assert_eq!(hit.owner, [1u8; 16]);
            assert_eq!(
                hit.held,
                Held::Span {
                    start: b"d".to_vec(),
                    end: b"m".to_vec()
                }
            );
        }
        for outside in [&b"c"[..], b"czzz", b"m", b"ma", b"z"] {
            assert_eq!(reg.conflict_for_key(7, outside), None, "{outside:?}");
        }
        assert_eq!(reg.conflict_for_key(8, b"k"), None, "another family");
        // The start bound is covered by the span, not reserved as a key of
        // its own: nothing was put in the point map.
        assert!(reg.by_key.is_empty());
    }

    /// A range delete conflicts with a reserved span it overlaps anywhere, and
    /// with a reserved key it covers anywhere — not only at its start bound.
    #[test]
    fn a_range_writer_conflicts_with_spans_and_keys_it_touches() {
        let cmp = crate::comparator::default_comparator();
        let mut reg = PreparedRegistry::new(1 << 20);
        reg.register(ranged(1, &[(7, b"d", b"m")]), bytewise);
        reg.register(entry(2, 7, b"t", 1), bytewise);
        let owner = |start: &[u8], end: &[u8]| {
            reg.conflict_for_span(7, &cmp, start, end).map(|hit| hit.owner)
        };
        // Overlaps of every shape: left edge, right edge, inside, around.
        for (start, end) in [(&b"a"[..], &b"e"[..]), (b"l", b"p"), (b"f", b"g"), (b"a", b"p")] {
            assert_eq!(owner(start, end), Some([1u8; 16]), "[{start:?}, {end:?})");
        }
        // Half-open on both sides: touching is not overlapping.
        assert_eq!(owner(b"a", b"d"), None);
        assert_eq!(owner(b"m", b"p"), None);
        // The reserved key, covered in the middle of the interval.
        assert_eq!(owner(b"p", b"z"), Some([2u8; 16]));
        assert_eq!(owner(b"t", b"u"), Some([2u8; 16]));
        assert_eq!(owner(b"p", b"t"), None, "the end is exclusive");
        assert_eq!(reg.conflict_for_span(8, &cmp, b"a", b"z"), None, "another family");
    }

    /// The probe is a binary search over spans sorted by start, answered by
    /// the widest-reaching span to the left. That must stay exact when spans
    /// overlap and nest (one transaction may hold such), and after a resolve
    /// takes one owner's spans out from among the others.
    #[test]
    fn span_probes_stay_exact_across_overlap_and_release() {
        let cmp = crate::comparator::default_comparator();
        let mut reg = PreparedRegistry::new(1 << 20);
        // Owner 1: a wide span with a narrow one nested in it, and a far one.
        reg.register(ranged(1, &[(7, b"b", b"p"), (7, b"e", b"f"), (7, b"x", b"y")]), bytewise);
        // Owner 2: between them, in the same family; and another family.
        reg.register(ranged(2, &[(7, b"r", b"t"), (9, b"a", b"c")]), bytewise);
        let key_owner = |reg: &PreparedRegistry, cf, key: &[u8]| reg.owner_of(cf, key);
        // `g` lies past the nested span's end and is still covered by the wide
        // one that started earlier — the case a "last span starting at or
        // before the key" probe gets wrong.
        assert_eq!(key_owner(&reg, 7, b"g"), Some([1u8; 16]));
        assert_eq!(key_owner(&reg, 7, b"o"), Some([1u8; 16]));
        assert_eq!(key_owner(&reg, 7, b"q"), None);
        assert_eq!(key_owner(&reg, 7, b"s"), Some([2u8; 16]));
        assert_eq!(key_owner(&reg, 7, b"u"), None);
        assert_eq!(key_owner(&reg, 7, b"x"), Some([1u8; 16]));
        assert_eq!(key_owner(&reg, 9, b"b"), Some([2u8; 16]));
        assert_eq!(
            reg.conflict_for_span(7, &cmp, b"p", b"r").map(|h| h.owner),
            None,
            "the gap between the two owners"
        );

        // Compare every probe against a plain walk over the same spans.
        let all: [(u8, &[u8], &[u8]); 4] =
            [(1, b"b", b"p"), (1, b"e", b"f"), (1, b"x", b"y"), (2, b"r", b"t")];
        for k in b'a'..=b'z' {
            let want = all.iter().any(|(_, s, e)| *s <= &[k][..] && &[k][..] < *e);
            assert_eq!(reg.owner_of(7, &[k]).is_some(), want, "key {:?}", k as char);
            for end in k + 1..=b'z' {
                let want = all.iter().any(|(_, s, e)| *s < &[end][..] && &[k][..] < *e);
                let got = reg.conflict_for_span(7, &cmp, &[k], &[end]).is_some();
                assert_eq!(got, want, "[{:?}, {:?})", k as char, end as char);
            }
        }

        // Owner 1 resolves: its three spans go, owner 2's stay.
        reg.resolve(&[1u8; 16], true).expect("registered");
        for gone in [&b"g"[..], b"o", b"e", b"x"] {
            assert_eq!(reg.owner_of(7, gone), None, "{gone:?} was released");
        }
        assert_eq!(reg.owner_of(7, b"s"), Some([2u8; 16]));
        assert_eq!(reg.owner_of(9, b"b"), Some([2u8; 16]));
        reg.resolve(&[2u8; 16], true).expect("registered");
        assert!(reg.is_empty(), "no family is left holding an empty span set");
        assert!(reg.spans.is_empty());
    }

    /// The registry orders a family's spans by whatever comparator it is
    /// handed for that family, not by bytes. **The registry alone**: nothing
    /// here shows that the engine hands it the right comparator or that a
    /// range delete in such a family then deletes what the span reserved.
    /// The engine side is `tests/composition.rs`
    /// (`a_recovered_span_is_ordered_by_a_registered_comparator`).
    #[test]
    fn the_registry_orders_spans_by_the_comparator_it_is_given() {
        let reverse: ComparatorRef = std::sync::Arc::new(crate::comparator::ReverseBytewise);
        let mut reg = PreparedRegistry::new(1 << 20);
        // Under the reversed order `[m, d)` runs from m down to d, exclusive.
        let r = reverse.clone();
        reg.register(ranged(1, &[(7, b"m", b"d")]), move |_| r.clone());
        for inside in [&b"m"[..], b"k", b"e"] {
            assert_eq!(reg.owner_of(7, inside), Some([1u8; 16]), "{inside:?}");
        }
        for outside in [&b"n"[..], b"d", b"a"] {
            assert_eq!(reg.owner_of(7, outside), None, "{outside:?}");
        }
        assert!(reg.conflict_for_span(7, &reverse, b"p", b"l").is_some());
        assert!(reg.conflict_for_span(7, &reverse, b"d", b"a").is_none());
    }

    /// `touches_cf` answers from the writes. A recovered prepare's family
    /// list is whatever its frame said, and nothing ties that to the record
    /// prefixes — a family the list omits must still refuse its drop, and one
    /// it merely mentions must not.
    #[test]
    fn touches_cf_is_asked_of_the_writes_not_of_the_list() {
        let mut reg = PreparedRegistry::new(1 << 20);
        let mut point = entry(1, 7, b"k", 8);
        point.cf_ids = vec![99];
        reg.register(point, bytewise);
        let mut span = ranged(2, &[(8, b"a", b"c")]);
        span.cf_ids = Vec::new();
        reg.register(span, bytewise);
        assert!(reg.touches_cf(7), "a key in family 7");
        assert!(reg.touches_cf(8), "a span in family 8");
        assert!(!reg.touches_cf(99), "listed, never written");
        reg.resolve(&[1u8; 16], true).expect("registered");
        reg.resolve(&[2u8; 16], true).expect("registered");
        assert!(!reg.touches_cf(7) && !reg.touches_cf(8));
    }

    /// A span whose end does not sort after its start holds no key. No writer
    /// produces one; a log that carries it reserves nothing rather than
    /// poisoning the probe with a witness that covers nothing.
    #[test]
    fn an_empty_span_reserves_nothing() {
        let cmp = crate::comparator::default_comparator();
        let mut reg = PreparedRegistry::new(1 << 20);
        reg.register(ranged(1, &[(7, b"m", b"c"), (7, b"k", b"k")]), bytewise);
        assert!(reg.is_empty());
        assert_eq!(reg.len(), 1, "the prepare itself is still registered");
        assert_eq!(reg.conflict_for_span(7, &cmp, b"a", b"z"), None);
        assert_eq!(reg.owner_of(7, b"k"), None);
        reg.resolve(&[1u8; 16], true).expect("registered");
    }

    /// The reservation key is the CF's **durable** id, not its handle address.
    /// A dropped-and-recreated family reuses the `Arc` address (review finding
    /// L2's lesson) but keeps the FNV id, so a reservation must follow the id.
    #[test]
    fn registry_key_uses_durable_cf_id() {
        let (a, b) = (crate::unified::cf_id("alpha"), crate::unified::cf_id("beta"));
        assert_ne!(a, b);
        let mut reg = PreparedRegistry::new(1 << 20);
        reg.register(entry(1, a, b"shared-key", 10), bytewise);

        assert_eq!(reg.owner_of(a, b"shared-key"), Some([1u8; 16]));
        assert_eq!(
            reg.owner_of(b, b"shared-key"),
            None,
            "the same user key in another family is a different reservation"
        );
        // Re-deriving the id from the name yields the same key, which is what
        // makes the reservation survive a handle being dropped and recreated.
        assert_eq!(
            reg.owner_of(crate::unified::cf_id("alpha"), b"shared-key"),
            Some([1u8; 16])
        );
    }

    #[test]
    fn registry_byte_cap_rejects_with_too_large() {
        let mut reg = PreparedRegistry::new(100);
        reg.register(entry(1, 7, b"k1", 80), bytewise);
        assert!(reg.check_capacity(20).is_ok(), "exactly at the cap fits");
        let err = reg
            .check_capacity(21)
            .expect_err("21 more bytes is past the cap");
        assert_eq!(err.kind(), "too_large");
        assert_eq!(reg.len(), 1, "a refused prepare registers nothing");
    }

    #[test]
    fn registry_resolve_frees_bytes() {
        let mut reg = PreparedRegistry::new(100);
        reg.register(entry(1, 7, b"k1", 80), bytewise);
        assert_eq!(reg.bytes(), 80);
        assert!(reg.check_capacity(80).is_err());

        let got = reg.resolve(&[1u8; 16], true).expect("registered above");
        assert_eq!(got.bytes, 80);
        assert_eq!(reg.bytes(), 0);
        assert!(reg.is_empty(), "the reserved key is released too");
        assert!(reg.check_capacity(100).is_ok());
        // The id is not reusable until its generations are unlinked.
        assert!(reg.knows(&[1u8; 16]));
        reg.forget(&[1u8; 16]);
        assert!(!reg.knows(&[1u8; 16]));
    }

    /// The pin covers the PAIR. A generation holding a prepare is withheld
    /// until the decision's own generation has flushed, and then the prepare is
    /// unlinked strictly first.
    #[test]
    fn sweep_unlinks_prepare_before_decision() {
        let mut g = WalGenState::default();
        g.pin(3);
        g.mark_flushed(3, "unified-wal-3.log".into());
        assert!(g.sweep_all().0.is_empty(), "an unresolved prepare pins gen 3");

        g.resolved([9u8; 16], 3, 5);
        assert!(
            g.sweep_all().0.is_empty(),
            "gen 3 waits for the decision's generation to flush"
        );

        g.mark_flushed(5, "unified-wal-5.log".into());
        let (unlink, retired) = g.sweep_all();
        assert_eq!(
            unlink,
            vec!["unified-wal-3.log", "unified-wal-5.log"],
            "the prepare is unlinked before its decision"
        );
        assert_eq!(retired, vec![[9u8; 16]]);
        assert_eq!(g.withheld(), 0);
    }

    /// A decision whose prepare frame recovery did not find holds its id until
    /// its own generation is unlinked, and a generation holding only such
    /// orphans retires as soon as it is flushed and unpinned: the prepare it
    /// would wait for is already gone. Decisions of one id in two generations
    /// keep it spent until both are.
    #[test]
    fn an_orphan_decision_holds_its_id_until_its_generation_goes() {
        let mut g = WalGenState::default();
        g.record_orphan([7u8; 16], 5);
        g.record_orphan([7u8; 16], 6);
        g.pin(6); // a later undecided prepare keeps 6
        g.mark_flushed(5, "unified-wal-5.log".into());
        g.mark_flushed(6, "unified-wal-6.log".into());
        let (unlink, retired) = g.sweep_all();
        assert_eq!(unlink, vec!["unified-wal-5.log"]);
        assert!(retired.is_empty(), "the decision in 6 still names the id");

        g.resolved([8u8; 16], 6, 6);
        let (unlink, retired) = g.sweep_all();
        assert_eq!(unlink, vec!["unified-wal-6.log"]);
        assert_eq!(retired.len(), 2);
        assert!(retired.contains(&[7u8; 16]) && retired.contains(&[8u8; 16]));
        assert_eq!(g.withheld(), 0);
    }

    /// A prepare and its decision in the SAME generation retire atomically with
    /// the file — condition (c)'s exclusion. Without it the predicate is
    /// circular and the generation never retires.
    #[test]
    fn sweep_retires_same_generation_pair_atomically() {
        let mut g = WalGenState::default();
        g.pin(4);
        g.resolved([1u8; 16], 4, 4);
        g.mark_flushed(4, "unified-wal-4.log".into());
        let (unlink, retired) = g.sweep_all();
        assert_eq!(unlink, vec!["unified-wal-4.log"]);
        assert_eq!(retired, vec![[1u8; 16]]);
    }

    /// One generation may hold several prepares; each pins independently.
    #[test]
    fn sweep_waits_for_every_pin_on_a_generation() {
        let mut g = WalGenState::default();
        g.pin(2);
        g.pin(2);
        g.mark_flushed(2, "unified-wal-2.log".into());
        g.resolved([1u8; 16], 2, 2);
        assert!(g.sweep_all().0.is_empty(), "the second prepare still pins gen 2");
        g.resolved([2u8; 16], 2, 2);
        assert_eq!(g.sweep_all().0, vec!["unified-wal-2.log"]);
    }

    /// Recovery resolves prepares it never pinned. Doing that through
    /// `resolved` would decrement a counter another transaction's pin owns, and
    /// the generation would be unlinked with a live prepare still in it — found
    /// live by `prep_recovery_idempotent_across_opens`, where the second reopen
    /// lost the unresolved prepare entirely.
    #[test]
    fn recording_a_recovered_pair_does_not_release_another_pin() {
        let mut g = WalGenState::default();
        g.pin(0); // an unresolved prepare recovered from generation 0
        // ...and a second prepare in the same generation whose decision was
        // already on disk, so recovery resolves it without ever pinning.
        g.record_pair([2u8; 16], 0, 0);
        g.mark_flushed(0, "unified-wal-0.log".into());
        assert!(
            g.sweep_all().0.is_empty(),
            "generation 0 still holds an unresolved prepare"
        );
        g.resolved([1u8; 16], 0, 0);
        assert_eq!(g.sweep_all().0, vec!["unified-wal-0.log"]);
    }

    /// Unpinned generations retire immediately — the ordinary flush path must
    /// not become slower because the feature exists.
    #[test]
    fn sweep_retires_unpinned_generations_at_once() {
        let mut g = WalGenState::default();
        g.mark_flushed(1, "unified-wal-1.log".into());
        g.mark_flushed(2, "unified-wal-2.log".into());
        assert_eq!(
            g.sweep_all().0,
            vec!["unified-wal-1.log", "unified-wal-2.log"]
        );
    }

    #[test]
    fn generation_parses_out_of_the_path() {
        assert_eq!(
            WalGenState::gen_of_path("/tmp/db/unified-wal-17.log"),
            Some(17)
        );
        assert_eq!(WalGenState::gen_of_path("unified-wal-0.log"), Some(0));
        assert_eq!(WalGenState::gen_of_path("/tmp/db/wal-0.log"), None);
        assert_eq!(WalGenState::gen_of_path("/tmp/db/MANIFEST"), None);
    }

    #[test]
    fn duplicate_unresolved_prepare_id_is_corruption() {
        let mut r = RecoveredPrepares::default();
        let mk = |gen| RecoveredPrepare {
            id: [7u8; 16],
            records: Vec::new(),
            gen,
        };
        r.add_prepare(mk(1)).unwrap();
        let err = r.add_prepare(mk(2)).expect_err("an id may not be reused live");
        assert_eq!(err.kind(), "corruption");
    }

    /// A retried `commit_prepared` after a crash writes a second decision; the
    /// later generation is the one that names the sequences actually reserved.
    #[test]
    fn newest_decision_wins() {
        let mut r = RecoveredPrepares::default();
        r.add_decision(RecoveredDecision {
            id: [1u8; 16],
            commit: Some((10, 2)),
            gen: 1,
        });
        r.add_decision(RecoveredDecision {
            id: [1u8; 16],
            commit: Some((40, 2)),
            gen: 4,
        });
        assert_eq!(r.decision_for(&[1u8; 16], 0).unwrap().commit, Some((40, 2)));
        assert!(r.decision_for(&[2u8; 16], 0).is_none());
    }

    fn decision(id: u8, commit: bool, gen: u64) -> RecoveredDecision {
        RecoveredDecision {
            id: [id; 16],
            commit: commit.then_some((10 * gen, 1)),
            gen,
        }
    }

    fn prepare(id: u8, gen: u64) -> RecoveredPrepare {
        RecoveredPrepare {
            id: [id; 16],
            records: Vec::new(),
            gen,
        }
    }

    /// A decision in an older generation than the prepare its id names is not
    /// that prepare's: an earlier binary let a decided id be prepared again,
    /// and pairing them read the new, undecided prepare as decided. It is an
    /// unpaired no-op, as are a pair's earlier decisions and a decision whose
    /// prepare is gone; the pairing decision is not.
    #[test]
    fn a_decision_older_than_its_prepare_does_not_pair_with_it() {
        let mut r = RecoveredPrepares::default();
        // 1: committed in gen 2, prepared again in gen 5, undecided.
        r.add_prepare(prepare(1, 5)).unwrap();
        r.add_decision(decision(1, true, 2));
        // 2: prepared in gen 3, decided in gens 4 and 6 (a retry).
        r.add_prepare(prepare(2, 3)).unwrap();
        r.add_decision(decision(2, true, 4));
        r.add_decision(decision(2, true, 6));
        // 3: an orphan, its prepare's generation gone.
        r.add_decision(decision(3, false, 1));

        assert!(r.decision_for(&[1u8; 16], 5).is_none(), "1 is undecided");
        assert_eq!(r.decision_for(&[2u8; 16], 3).unwrap().gen, 6);
        let unpaired: Vec<([u8; 16], u64)> =
            r.unpaired_decisions().iter().map(|d| (d.id, d.gen)).collect();
        assert_eq!(unpaired, vec![([1u8; 16], 2), ([2u8; 16], 4), ([3u8; 16], 1)]);
    }

    /// The two-decision case end to end in the tombstones: a pair whose
    /// earlier decision's generation another prepare keeps on disk retires
    /// its pair, but the id stays spent until that earlier generation goes.
    #[test]
    fn a_pairs_earlier_decision_keeps_its_id_spent() {
        let mut g = WalGenState::default();
        g.record_pair([2u8; 16], 3, 6);
        g.record_orphan([2u8; 16], 4); // the earlier decision
        g.pin(4); // a later prepare keeps 4
        for gen in [3, 4, 6] {
            g.mark_flushed(gen, format!("unified-wal-{gen}.log"));
        }
        let (unlink, retired) = g.sweep_all();
        assert_eq!(unlink, vec!["unified-wal-3.log", "unified-wal-6.log"]);
        assert!(retired.is_empty(), "the decision in 4 still names the id");
        g.resolved([9u8; 16], 4, 4);
        let (unlink, retired) = g.sweep_all();
        assert_eq!(unlink, vec!["unified-wal-4.log"]);
        assert_eq!(retired, vec![[2u8; 16], [9u8; 16]]);
    }

    /// A generation a sweep handed out still counts present until its unlink
    /// is confirmed: a second sweep in between — another thread's — must not
    /// hand out the decision's generation of a prepare whose generation is
    /// only about to go, or the decision could be unlinked first and a crash
    /// leave the prepare without it.
    #[test]
    fn a_decision_generation_waits_for_its_prepares_unlink_to_be_confirmed() {
        let mut g = WalGenState::default();
        g.record_pair([1u8; 16], 3, 5);
        g.mark_flushed(5, "unified-wal-5.log".into());
        g.mark_flushed(3, "unified-wal-3.log".into());
        // The first sweep hands out the prepare's generation alone.
        let first = g.sweep();
        assert_eq!(first, vec![(3, "unified-wal-3.log".to_string())]);
        // Before it is confirmed, a concurrent sweep finds nothing.
        assert!(g.sweep().is_empty(), "the decision's generation was handed out before its prepare's was gone");
        // Confirmed, the decision's generation goes, and with it the id.
        assert!(g.confirm_unlinked(&[3]).is_empty());
        assert_eq!(g.sweep(), vec![(5, "unified-wal-5.log".to_string())]);
        assert_eq!(g.confirm_unlinked(&[5]), vec![[1u8; 16]]);
        assert_eq!(g.withheld(), 0);
    }

    /// The sweep is linear in the generations and tombstones it retires: it
    /// runs under `wal_gens` from `commit_prepared` and `abort_prepared`,
    /// which hold `commit_mu`, so a backlog of 2PC traffic must not stall
    /// every writer on a quadratic pass. Two shapes: many pairs on two
    /// generations, and a chain of generations — each the decision of one
    /// pair and the prepare of the next — that retires one generation per
    /// round. Rebuilding the conditions from every tombstone per generation
    /// takes minutes on the chain.
    #[test]
    fn the_sweep_is_linear_in_generations_and_tombstones() {
        let id_of = |i: u64| {
            let mut id = [0u8; 16];
            id[..8].copy_from_slice(&i.to_le_bytes());
            id
        };
        let bound = std::time::Duration::from_secs(3);

        const WIDE: u64 = 100_000;
        let mut g = WalGenState::default();
        for i in 0..WIDE {
            g.record_pair(id_of(i), 1, 2);
        }
        g.mark_flushed(1, "unified-wal-1.log".into());
        g.mark_flushed(2, "unified-wal-2.log".into());
        let start = std::time::Instant::now();
        let (unlink, retired) = g.sweep_all();
        let took = start.elapsed();
        assert_eq!(unlink, ["unified-wal-1.log", "unified-wal-2.log"]);
        assert_eq!(retired.len(), WIDE as usize);
        assert!(took < bound, "sweeping {WIDE} pairs took {took:?}");

        // Generation i holds the prepare of pair i and the decision of pair
        // i - 1, with a few pairs per link.
        const CHAIN: u64 = 50_000;
        const PER: u64 = 4;
        let mut g = WalGenState::default();
        for i in 0..CHAIN {
            for k in 0..PER {
                g.record_pair(id_of(i * PER + k), i, i + 1);
            }
        }
        for i in 0..=CHAIN {
            g.mark_flushed(i, format!("unified-wal-{i}.log"));
        }
        let start = std::time::Instant::now();
        let (unlink, retired) = g.sweep_all();
        let took = start.elapsed();
        let expected: Vec<String> = (0..=CHAIN).map(|i| format!("unified-wal-{i}.log")).collect();
        assert_eq!(unlink, expected, "a prepare's generation always goes first");
        assert_eq!(retired.len(), (CHAIN * PER) as usize);
        assert_eq!(g.withheld(), 0);
        assert!(took < bound, "sweeping a {CHAIN}-generation chain took {took:?}");
    }

    /// The retiring set keeps each id's outcome, so a retry is answered by
    /// what happened, not merely by having happened.
    #[test]
    fn retiring_remembers_the_outcome() {
        let mut reg = PreparedRegistry::new(usize::MAX);
        reg.mark_retiring([1u8; 16], true);
        reg.mark_retiring([2u8; 16], false);
        assert_eq!(reg.retired_outcome(&[1u8; 16]), Some(true));
        assert_eq!(reg.retired_outcome(&[2u8; 16]), Some(false));
        assert_eq!(reg.retired_outcome(&[3u8; 16]), None);
        assert!(reg.knows(&[2u8; 16]));
        reg.forget(&[2u8; 16]);
        assert!(!reg.knows(&[2u8; 16]));
    }
}
