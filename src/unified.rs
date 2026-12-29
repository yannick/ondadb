//! Unified memtable mode.
//!
//! Instead of a memtable + WAL per column family, the whole database shares one
//! memtable and one WAL.  Each entry's key is prefixed with an 8-byte big-endian
//! **column-family id** (`fnv64(name)`), so a single bytewise-ordered memtable
//! holds every CF's data grouped by id.  When the shared memtable fills, the
//! flush **splits it by CF** into per-CF L0 SSTables (the LSM levels stay
//! per-CF).  Recovery replays the single WAL and routes each record back to its
//! CF by prefix.
//!
//! Point reads work under any per-CF comparator (an exact prefixed-key lookup);
//! ordered iteration and flush re-sort a CF's slice with that CF's comparator.
//!
//! Range tombstones cannot be re-sorted after the fact: a span is an interval,
//! and `[start, end)` names a set of keys only in the order it was drawn in.
//! So the memtable's range set is **not** bytewise. It orders a bound by its
//! 8-byte id and then by the user key under the comparator of the family that
//! id belongs to ([`crate::range_tombstone::RangeTombstoneSet::prefixed`]),
//! looked up in [`UnifiedStore`]'s id → comparator registry. One family's
//! spans are then one contiguous run in that family's own order, which is what
//! a point read, a scan's mask and the flush's per-family fragments all read.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use crossbeam_channel::Sender;
use parking_lot::{Condvar, Mutex, RwLock};

use crate::column_family::{FlushJob, FlushSlot};
use crate::comparator::ComparatorRef;
use crate::config::Options;
use crate::error::Result;
use crate::memtable::{Entry, Lookup, MemIter, Memtable};
use crate::range_tombstone::FamilyComparators;
use crate::wal::{self, Wal};

/// The column-family id a name derives: FNV-1a-64 of its bytes, with the
/// standard offset basis ([`crate::format::FNV1A64_OFFSET_BASIS`]) — the same
/// id wavesdb derives. A manifest may override it per family
/// ([`crate::manifest::CfManifest::unified_id`]); 0.9's truncated-basis ids
/// survive only in `legacy_onda`.
pub(crate) fn cf_id(name: &str) -> u64 {
    crate::format::fnv1a64(name.as_bytes())
}

pub(crate) fn prefixed(id: u64, user_key: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(8 + user_key.len());
    k.extend_from_slice(&id.to_be_bytes());
    k.extend_from_slice(user_key);
    k
}

/// Lazy view of one column family's contiguous prefix inside a unified
/// bytewise memtable. Keys exposed to the merge iterator have the CF id
/// stripped; positioning adds it back and stops at either prefix boundary.
pub(crate) struct UnifiedMemIter {
    inner: MemIter,
    prefix: [u8; 8],
    valid: bool,
}

impl UnifiedMemIter {
    fn new(mem: Arc<Memtable>, id: u64) -> UnifiedMemIter {
        UnifiedMemIter {
            inner: mem.iter(),
            prefix: id.to_be_bytes(),
            valid: false,
        }
    }

    #[inline]
    fn refresh_valid(&mut self) {
        self.valid = self.inner.valid() && self.inner.user_key().starts_with(&self.prefix);
    }

    pub(crate) fn valid(&self) -> bool {
        self.valid
    }

    pub(crate) fn seek_to_first(&mut self) {
        self.inner.seek_ge(&self.prefix, u64::MAX);
        self.refresh_valid();
    }

    pub(crate) fn seek_to_last(&mut self) {
        if let Some(next) = u64::from_be_bytes(self.prefix).checked_add(1) {
            self.inner.seek_le(&next.to_be_bytes(), u64::MAX);
        } else {
            self.inner.seek_to_last();
        }
        self.refresh_valid();
    }

    pub(crate) fn seek_ge(&mut self, user_key: &[u8], seq: u64) {
        self.inner
            .seek_ge(&prefixed_key(self.prefix, user_key), seq);
        self.refresh_valid();
    }

    pub(crate) fn seek_le(&mut self, user_key: &[u8], seq: u64) {
        self.inner
            .seek_le(&prefixed_key(self.prefix, user_key), seq);
        self.refresh_valid();
    }

    pub(crate) fn next(&mut self) {
        self.inner.next();
        self.refresh_valid();
    }

    pub(crate) fn prev(&mut self) {
        self.inner.prev();
        self.refresh_valid();
    }

    pub(crate) fn user_key(&self) -> &[u8] {
        &self.inner.user_key()[8..]
    }

    pub(crate) fn key_prefix(&self) -> u64 {
        crate::sst::key_prefix8(self.user_key())
    }

    pub(crate) fn seq(&self) -> u64 {
        self.inner.seq()
    }

    pub(crate) fn ttl(&self) -> i64 {
        self.inner.ttl()
    }

    pub(crate) fn is_tombstone(&self) -> bool {
        self.inner.is_tombstone()
    }

    /// Record kind of the current entry; see [`crate::wal::Record::kind`].
    #[inline]
    pub(crate) fn kind(&self) -> u64 {
        self.inner.kind()
    }

    pub(crate) fn value_ref(&self) -> &[u8] {
        self.inner.value_ref()
    }
}

fn prefixed_key(prefix: [u8; 8], user_key: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + user_key.len());
    key.extend_from_slice(&prefix);
    key.extend_from_slice(user_key);
    key
}

/// A writer slot of a [`UnifiedStore`], released when dropped — on every
/// path out of the scope that took it, an early `?` included.
pub(crate) struct WriterSlot<'a>(&'a UnifiedStore);

impl Drop for WriterSlot<'_> {
    fn drop(&mut self) {
        self.0.exit_writer();
    }
}

/// A sealed unified memtable awaiting a split flush.
#[derive(Debug)]
pub(crate) struct UnifiedImm {
    pub mem: Arc<Memtable>,
    pub wal_paths: Vec<String>,
    /// What its split flush published, across every family it held; see
    /// [`FlushSlot`].
    pub(crate) flushed: Arc<FlushSlot>,
}

/// A unified rotation between its two halves
/// ([`UnifiedStore::prepare_rotation`] → [`UnifiedStore::complete_rotation`]).
/// Dropped instead of completed, it gives the claim back and removes the
/// unused segment — see `column_family::PreparedRotation`.
#[must_use = "complete the rotation; dropping it abandons the segment it opened"]
pub(crate) struct PreparedUnifiedRotation {
    store: Arc<UnifiedStore>,
    /// `(generation, path, segment)`; taken by `complete_rotation`.
    next: Option<(u64, String, Option<Arc<Wal>>)>,
}

impl Drop for PreparedUnifiedRotation {
    fn drop(&mut self) {
        let Some((_, new_path, new_wal)) = self.next.take() else {
            return;
        };
        // The segment first, the claim last: see `PreparedRotation`'s drop.
        if let Some(w) = new_wal {
            let _ = w.close();
        }
        if !self.store.read_only {
            wal::remove_wal_files(&new_path);
        }
        let mut g = self.store.rot.lock();
        g.preparing = false;
        self.store.cond.notify_all();
    }
}

struct UState {
    mem: Arc<Memtable>,
    wal: Option<Arc<Wal>>,
    wal_gen: u64,
    pending_wals: Vec<String>,
    imm: Vec<Arc<UnifiedImm>>,
}

struct RotState {
    active_writers: usize,
    /// Commits are gated: the rotator is draining writers and swapping the
    /// memtable/WAL pair.
    rotating: bool,
    /// A rotator is creating the next WAL segment. Serializes rotators (the
    /// next generation must stay stable) but does *not* gate commits: creating
    /// a segment fsyncs one header per stripe plus the directory, and commits
    /// keep landing in the current memtable/WAL meanwhile.
    preparing: bool,
}

/// The database-wide shared memtable + WAL.
pub(crate) struct UnifiedStore {
    dir: String,
    write_buffer_size: usize,
    sync_mode: crate::config::SyncMode,
    sync_interval: std::time::Duration,
    /// [`Options::wal_write_buffer_size`](crate::Options::wal_write_buffer_size).
    wal_buffer: usize,
    stall_threshold: usize,
    read_only: bool,
    state: RwLock<UState>,
    rot: Mutex<RotState>,
    cond: Condvar,
    flush_tx: Sender<FlushJob>,
    pending_flush: Arc<AtomicUsize>,
    /// Reserved for close-time backpressure bypass (parity with the per-CF path).
    #[allow(dead_code)]
    closing: Arc<AtomicBool>,
    /// DB-wide fail-stop flag, wired into every WAL this store opens.
    poison: Arc<crate::util::Poison>,
    /// DB-wide physical-sync counter, wired into every WAL this store opens.
    wal_syncs: Arc<std::sync::atomic::AtomicU64>,
    /// Every live family's comparator by its id: what orders a family's range
    /// tombstones in each memtable this store creates. Mirrors
    /// `DbInner::cf_by_id` ([`register_family`](Self::register_family)).
    families: Arc<FamilyComparators>,
    /// One stripe per segment whatever the sync mode: a managed-sequence
    /// database's commits are serialized, and one stream keeps what a crash
    /// leaves a prefix of them ([`Wal::open_ordered`]).
    one_wal_stream: bool,
    /// Closed segments [`sync_every_segment`](Self::sync_every_segment) has
    /// already fsynced.
    closed_syncs: wal::ClosedSegmentSyncs,
}

impl std::fmt::Debug for UnifiedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnifiedStore")
            .field("dir", &self.dir)
            .finish()
    }
}

fn wal_path(dir: &str, gen: u64) -> String {
    format!("{dir}/unified-wal-{gen}.log")
}

impl UnifiedStore {
    /// Open (and replay) the unified store. Returns the store, the highest
    /// sequence seen during replay, and everything **pass 1** of prepared-state
    /// recovery collected (3.2).
    ///
    /// Pass 1 only collects: it inserts no prepared record into the memtable and
    /// raises no watermark. The unified WAL is four-striped in every mode but
    /// `SyncMode::Full` and `prepare`/`commit_prepared` are separate API calls
    /// that commonly run on different threads, so a prepare and its decision
    /// have no recoverable relative order — matching them is
    /// `DbInner::resolve_recovered_prepares`'s job, once `DbInner` exists and
    /// `observe_seq` is callable.
    ///
    /// `families` holds the comparator of every family the catalog lists,
    /// keyed by the id its WAL keys carry. It has to be complete **before**
    /// the replay below: the `ColumnFamily` values are built after this
    /// returns, and a replayed range delete is ordered the moment it is
    /// inserted.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open(
        dir: &str,
        opts: &Options,
        flush_tx: Sender<FlushJob>,
        pending_flush: Arc<AtomicUsize>,
        closing: Arc<AtomicBool>,
        poison: Arc<crate::util::Poison>,
        wal_syncs: Arc<std::sync::atomic::AtomicU64>,
        format: crate::format::FormatProfile,
        caps: u64,
        wal_floor: u64,
        families: Arc<FamilyComparators>,
    ) -> Result<(Arc<UnifiedStore>, u64, crate::prepared::RecoveredPrepares)> {
        let mem = Memtable::unified(families.clone());
        let mut max_seq = 0;
        let mut recovered = crate::prepared::RecoveredPrepares::default();
        #[cfg(feature = "waves08")]
        let mut waves_prepares = crate::waves08::wal::Prepares::default();
        let mut gens = Vec::new();
        if let Ok(rd) = std::fs::read_dir(dir) {
            for e in rd.flatten() {
                let name = e.file_name();
                let name = name.to_string_lossy();
                if let Some(rest) = name.strip_prefix("unified-wal-") {
                    if let Some(num) = rest.strip_suffix(".log") {
                        if let Ok(g) = num.parse::<u64>() {
                            gens.push(g);
                        }
                    }
                }
            }
        }
        gens.sort_unstable();
        let mut replay_paths = Vec::new();
        for g in &gens {
            let p = wal_path(dir, *g);
            replay_paths.push(p.clone());
            // Below the replay floor every data record is already in a table
            // (or was, before compaction changed it), so only the control
            // records are read. The returned watermark still counts the skipped
            // records: `Wal::replay` derives it from every record it decodes.
            let data = *g >= wal_floor;
            let mut apply = |rec| {
                match rec {
                    crate::wal::ReplayRecord::Point(_) | crate::wal::ReplayRecord::RangeDelete { .. }
                        if !data => {}
                    crate::wal::ReplayRecord::Point(r) => {
                        mem.put(&r.key, r.value, r.seq, r.ttl, r.kind);
                    }
                    // Schema 2: both bounds carry the 8-byte cf-id prefix and
                    // are stored prefixed, exactly as point keys are — the
                    // unified memtable is keyed that way end to end, so
                    // nothing is stripped here. The range set reads the
                    // family off that prefix and orders the span as the
                    // family does.
                    crate::wal::ReplayRecord::RangeDelete { start, end, seq } => {
                        mem.add_range(&start, &end, seq);
                    }
                    // Pass 1. NOTHING is inserted into the memtable here: a
                    // prepared writeset is uncommitted and may yet be aborted.
                    crate::wal::ReplayRecord::Prepare {
                        id,
                        cf_ids: _,
                        records,
                    } => {
                        recovered.add_prepare(crate::prepared::RecoveredPrepare {
                            id,
                            records,
                            gen: *g,
                        })?;
                    }
                    crate::wal::ReplayRecord::Decision { id, commit } => {
                        recovered.add_decision(crate::prepared::RecoveredDecision {
                            id,
                            commit,
                            gen: *g,
                        });
                    }
                }
                Ok(())
            };
            let last = match format {
                // With the catalog's word: it decides whether a prepare frame
                // may hold a range delete (CAP_PREPARED_RANGE_DELETES).
                crate::format::FormatProfile::Epoch1 => {
                    Wal::replay_with_caps(&p, wal::SegmentId::unified(*g), caps, &mut apply)?
                }
                #[cfg(feature = "legacy-onda")]
                crate::format::FormatProfile::Onda09 => {
                    crate::legacy_onda::wal::replay(&p, &mut apply)?
                }
                #[cfg(feature = "waves08")]
                crate::format::FormatProfile::Waves08 => crate::waves08::wal::replay(
                    std::path::Path::new(&p),
                    crate::waves08::wal::Layout::Unified,
                    *g,
                    caps,
                    Some(&mut waves_prepares),
                    &mut apply,
                )?,
            };
            max_seq = max_seq.max(last);
        }
        #[cfg(feature = "waves08")]
        if format == crate::format::FormatProfile::Waves08 {
            recovered.waves08 = Some(waves_prepares);
        }
        // Never below the floor: a directory can carry one and no segment at
        // all (a checkpoint or backup copies the catalog but no WAL), and a
        // generation numbered below it would have its data skipped at the
        // next replay as already flushed.
        let next_gen = gens.last().map(|g| g + 1).unwrap_or(0).max(wal_floor);
        let wbs = if opts.unified_memtable_write_buffer_size > 0 {
            opts.unified_memtable_write_buffer_size
        } else {
            64 << 20
        };
        let (wal, pending) = if opts.read_only {
            (None, replay_paths)
        } else {
            let p = wal_path(dir, next_gen);
            let w = Wal::open_ordered(
                &p,
                opts.unified_memtable_sync_mode,
                opts.unified_memtable_sync_interval,
                wal::SegmentId::unified(next_gen),
                opts.wal_write_buffer_size,
                opts.managed_mode,
            )?;
            w.set_poison(poison.clone());
            w.set_sync_counter(wal_syncs.clone());
            let w = Arc::new(w);
            let mut pend = replay_paths;
            pend.push(p);
            (Some(w), pend)
        };
        let store = Arc::new(UnifiedStore {
            dir: dir.to_string(),
            write_buffer_size: wbs,
            sync_mode: opts.unified_memtable_sync_mode,
            sync_interval: opts.unified_memtable_sync_interval,
            wal_buffer: opts.wal_write_buffer_size,
            stall_threshold: opts.unified_memtable_stall_threshold.max(1),
            read_only: opts.read_only,
            state: RwLock::new(UState {
                mem,
                wal,
                wal_gen: next_gen,
                pending_wals: pending,
                imm: Vec::new(),
            }),
            rot: Mutex::new(RotState {
                active_writers: 0,
                rotating: false,
                preparing: false,
            }),
            cond: Condvar::new(),
            flush_tx,
            pending_flush,
            closing,
            poison,
            wal_syncs,
            families,
            one_wal_stream: opts.managed_mode,
            closed_syncs: wal::ClosedSegmentSyncs::default(),
        });
        Ok((store, max_seq, recovered))
    }

    /// Record a family's comparator under the id its keys carry here, before
    /// the family can be written to. Its comparator is fixed for its life.
    pub(crate) fn register_family(&self, id: u64, cmp: ComparatorRef) {
        self.families.set(id, cmp);
    }

    /// Forget a dropped (or cleared) family's id. Spans it left in a memtable
    /// keep the order they were inserted under — a range set binds a family
    /// once — and stay there, unread, until the flush discards them.
    pub(crate) fn forget_family(&self, id: u64) {
        self.families.remove(id);
    }

    /// The current WAL handle **and** the generation it belongs to, read in one
    /// acquisition.
    ///
    /// Both halves must come from the same `state.read()`: rotation replaces the
    /// handle and bumps the generation together, so reading them separately can
    /// name a generation the frame did not land in — and the pin bookkeeping
    /// would then withhold the wrong file. The handle is returned so the caller
    /// can `sync()` **it** rather than whatever `sync_wal` would re-clone; a
    /// frame written just before a rotation cannot be synced through the store.
    pub(crate) fn wal_handle(&self) -> (Option<Arc<Wal>>, u64) {
        let s = self.state.read();
        (s.wal.clone(), s.wal_gen)
    }

    /// Apply a committed batch (records carry their CF id) to the WAL + memtable.
    /// Records borrow the transaction's buffer.
    ///
    /// Under schema 2 **both** bounds carry the 8-byte big-endian cf-id prefix,
    /// exactly as point keys do. A span can never cross a cf-id boundary — both
    /// bounds come from one `delete_range` call on one column family, so they
    /// share a prefix by construction — and that is asserted at encode rather
    /// than assumed, because a crossing span would delete another family's keys.
    pub(crate) fn apply_with_ranges(
        self: &Arc<Self>,
        items: &[(u64, wal::RecordRef<'_>)],
        ranges: &[(u64, wal::RangeRef<'_>)],
    ) -> Result<()> {
        {
            let mut g = self.rot.lock();
            loop {
                let stalled = g.rotating
                    || (self.state.read().imm.len() >= self.stall_threshold
                        && !self.closing.load(Ordering::Relaxed));
                if stalled {
                    self.cond.wait(&mut g);
                } else {
                    break;
                }
            }
            g.active_writers += 1;
        }
        let (wal, mem) = {
            let s = self.state.read();
            (s.wal.clone(), s.mem.clone())
        };
        let res: Result<()> = (|| {
            // Build the id-prefixed keys in one scratch buffer, then borrowed
            // records pointing into it.
            let total: usize = items.iter().map(|(_, r)| 8 + r.key.len()).sum();
            let mut scratch = Vec::with_capacity(total);
            let mut ends = Vec::with_capacity(items.len());
            for (id, r) in items {
                scratch.extend_from_slice(&id.to_be_bytes());
                scratch.extend_from_slice(r.key);
                ends.push(scratch.len());
            }
            let mut start = 0usize;
            let mut recs = Vec::with_capacity(items.len());
            for ((_, r), &end) in items.iter().zip(&ends) {
                recs.push(wal::RecordRef {
                    key: &scratch[start..end],
                    ..*r
                });
                start = end;
            }
            // Range bounds are prefixed in their own scratch buffer, so the
            // point scratch above keeps its exact-size single allocation.
            let range_total: usize = ranges
                .iter()
                .map(|(_, r)| 16 + r.start.len() + r.end.len())
                .sum();
            let mut rscratch = Vec::with_capacity(range_total);
            let mut rends = Vec::with_capacity(ranges.len() * 2);
            for (id, r) in ranges {
                let prefix = id.to_be_bytes();
                rscratch.extend_from_slice(&prefix);
                rscratch.extend_from_slice(r.start);
                rends.push(rscratch.len());
                rscratch.extend_from_slice(&prefix);
                rscratch.extend_from_slice(r.end);
                rends.push(rscratch.len());
            }
            let mut prefixed = Vec::with_capacity(ranges.len());
            let mut start = 0usize;
            for ((_, r), pair) in ranges.iter().zip(rends.chunks(2)) {
                let (mid, end) = (pair[0], pair[1]);
                let range = wal::RangeRef {
                    start: &rscratch[start..mid],
                    end: &rscratch[mid..end],
                    seq: r.seq,
                };
                debug_assert_eq!(
                    range.start[..8],
                    range.end[..8],
                    "a range delete may never cross a cf-id prefix"
                );
                prefixed.push(range);
                start = end;
            }

            // No WAL means a read-only handle or a closed store. A commit is
            // refused there, as the per-CF apply refuses it: inserting into
            // the memtable alone would acknowledge a write that is in no log.
            let Some(w) = &wal else {
                return Err(crate::error::OndaError::ReadOnly("wal unavailable".into()));
            };
            {
                // Same split as the per-CF WAL: only a batch carrying a
                // non-point kind — 1.1's operand, or a 1.2 range fragment —
                // needs the kind-bearing envelope, so ordinary unified commits
                // keep their legacy frame bytes.
                if prefixed.is_empty()
                    && recs.iter().all(|r| crate::format::is_point_kind(r.kind))
                {
                    w.append_batch(&recs)?;
                } else {
                    let mut batch: Vec<wal::EnvelopeRecord<'_>> =
                        Vec::with_capacity(recs.len() + prefixed.len());
                    batch.extend(recs.iter().copied().map(wal::EnvelopeRecord::Point));
                    batch.extend(prefixed.iter().copied().map(wal::EnvelopeRecord::Range));
                    w.append_batch_envelope(wal::ENVELOPE_SCHEMA_UNIFIED, &batch)?;
                }
            }
            mem.put_batch(&recs);
            for r in &prefixed {
                mem.add_range(r.start, r.end, r.seq);
            }
            Ok(())
        })();
        {
            let mut g = self.rot.lock();
            g.active_writers -= 1;
            self.cond.notify_all();
        }
        res?;
        if mem.approx_size() >= self.write_buffer_size as i64 {
            // Not this commit's error: it is durable in the segment it was
            // written to, and a failed rotation has fail-stopped the database.
            let _ = self.rotate(false);
        }
        Ok(())
    }

    /// Start writing a **group** of committed point batches — one per commit
    /// the commit leader admitted, in sequence order: take a writer slot,
    /// encode one frame per batch (byte for byte the frame
    /// [`apply_with_ranges`](Self::apply_with_ranges) would write for it
    /// alone, invariant 3) and write them all in one write.
    ///
    /// The returned [`GroupWrite`] holds the writer slot, so every frame and
    /// every record of the group lands in one generation and its memtable
    /// (invariant 9). The records go into [`GroupWrite::mem`] — the leader's
    /// and, in the install phase, each owner's — strictly after this returned
    /// `Ok`: a failed write installs nothing. [`GroupWrite::finish`] releases
    /// the slot once every insert is done.
    ///
    /// Range deletes never come here: a commit holding one takes the
    /// single-commit path.
    pub(crate) fn begin_group(
        self: &Arc<Self>,
        batches: &[Vec<(u64, wal::RecordRef<'_>)>],
    ) -> Result<GroupWrite> {
        self.enter_writer();
        let (wal, mem) = {
            let s = self.state.read();
            (s.wal.clone(), s.mem.clone())
        };
        let write = GroupWrite {
            store: self.clone(),
            mem,
            done: false,
        };
        let Some(w) = &wal else {
            return Err(crate::error::OndaError::ReadOnly("wal unavailable".into()));
        };
        let frame_bytes: usize = batches
            .iter()
            .flatten()
            .map(|(_, r)| 40 + r.key.len() + r.value.len())
            .sum();
        let mut frames = Vec::with_capacity(frame_bytes);
        for batch in batches {
            with_prefixed(batch.iter(), |recs| {
                wal::encode_point_batch_into(&mut frames, wal::ENVELOPE_SCHEMA_UNIFIED, recs)
            });
        }
        w.append_frames(frames)?;
        Ok(write)
    }

    /// Apply an already-durable batch to the **memtable only**, each record at
    /// `start +` the ordinal its `seq` field carries (3.2).
    ///
    /// The one apply path a prepared commit uses — both `DB::commit_prepared`
    /// and recovery pass 2 go through here, so there is one code path and one
    /// set of tests. It is not [`apply_with_ranges`](Self::apply_with_ranges)
    /// with the WAL switched off: that method writes the WAL *and* the
    /// memtable, and replaying a prepared writeset through it would append a
    /// second full copy of the writeset, which recovery would then have to
    /// reconcile against the decision that already describes it. The durable
    /// record here is the decision frame the caller has already fsynced.
    ///
    /// The rotation gate and `active_writers` bookkeeping are the same as the
    /// ordinary apply's, because invariant 9 is the same: a rotation may not
    /// swap the memtable out from under a writer mid-batch.
    ///
    /// The `seq` field of each [`wal::RecordRef`] is not a sequence here — a
    /// prepared record carries the `0` sentinel on disk — but the record's
    /// ordinal in its prepare frame, and its real sequence is the decision's
    /// first plus that ordinal (see `insert_at`).
    /// Insert records recovery resolved after the WAL walk (a wavesdb log's
    /// committed prepares) into the active memtable, keys and bounds already
    /// family-prefixed, at the sequences they carry. Open-time only: nothing
    /// else holds the store yet, so no writer span is needed.
    #[cfg(feature = "waves08")]
    pub(crate) fn install_replayed(&self, records: Vec<wal::ReplayRecord>) {
        let mem = self.state.read().mem.clone();
        for rec in records {
            match rec {
                wal::ReplayRecord::Point(r) => mem.put(&r.key, r.value, r.seq, r.ttl, r.kind),
                wal::ReplayRecord::RangeDelete { start, end, seq } => mem.add_range(&start, &end, seq),
                wal::ReplayRecord::Prepare { .. } | wal::ReplayRecord::Decision { .. } => {
                    unreachable!("a resolved prepare installs data records only")
                }
            }
        }
    }

    /// Take a writer slot: wait out a rotation (and the immutable-count stall),
    /// then count this writer in. Rotation drains every slot before it swaps
    /// the memtable/WAL pair, so everything a slot holder writes lands in one
    /// generation and its memtable.
    fn enter_writer(&self) {
        let mut g = self.rot.lock();
        loop {
            let stalled = g.rotating
                || (self.state.read().imm.len() >= self.stall_threshold
                    && !self.closing.load(Ordering::Relaxed));
            if stalled {
                self.cond.wait(&mut g);
            } else {
                break;
            }
        }
        g.active_writers += 1;
    }

    fn exit_writer(&self) {
        let mut g = self.rot.lock();
        g.active_writers -= 1;
        self.cond.notify_all();
    }

    /// Take a writer slot and hold it until the guard drops.
    ///
    /// For a writer whose WAL frame and bookkeeping must land in one
    /// generation without touching the memtable: `Txn::prepare`, whose frame
    /// must be pinned in the generation that holds it before any flush of
    /// that generation can finish. Rotation waits for the slot, so while it
    /// is held [`wal_handle`](Self::wal_handle) names the generation every
    /// append goes to, and that generation cannot be sealed, flushed or
    /// unlinked.
    pub(crate) fn writer_slot(&self) -> WriterSlot<'_> {
        self.enter_writer();
        WriterSlot(self)
    }

    /// Insert a prepared writeset into `mem`, cf-id prefixed: the record whose
    /// `seq` field holds ordinal `i` installs at `start + i`.
    ///
    /// The ordinal is the record's position in its prepare frame, which is
    /// what the commit decision's block is counted over — so it is carried by
    /// the record rather than re-derived from this slice's order, and a caller
    /// that could not hand over every record still installs the rest at the
    /// sequences the decision gave them.
    ///
    /// A record of kind [`KIND_RANGE_DELETE`](crate::format::KIND_RANGE_DELETE)
    /// is a prepared range delete: `key` its start, `value` its exclusive
    /// end, both user keys of the one family the item names. It becomes a
    /// range tombstone at its own sequence, with both bounds behind that
    /// family's prefix as [`apply_with_ranges`](Self::apply_with_ranges)
    /// stores them — never a point entry under its start key.
    fn insert_at(mem: &Memtable, items: &[(u64, wal::RecordRef<'_>)], start: u64) {
        let is_range = |r: &wal::RecordRef<'_>| r.kind == crate::format::KIND_RANGE_DELETE;
        let total: usize = items
            .iter()
            .map(|(_, r)| 8 + r.key.len() + if is_range(r) { 8 + r.value.len() } else { 0 })
            .sum();
        let mut scratch = Vec::with_capacity(total);
        // Per item: where its prefixed key ends and, for a range delete, where
        // its prefixed end bound ends (equal for a point).
        let mut ends = Vec::with_capacity(items.len());
        for (id, r) in items {
            let prefix = id.to_be_bytes();
            scratch.extend_from_slice(&prefix);
            scratch.extend_from_slice(r.key);
            let key_end = scratch.len();
            if is_range(r) {
                scratch.extend_from_slice(&prefix);
                scratch.extend_from_slice(r.value);
            }
            ends.push((key_end, scratch.len()));
        }
        let mut at = 0usize;
        let mut recs = Vec::with_capacity(items.len());
        let mut ranges = Vec::new();
        for ((_, r), &(key_end, end)) in items.iter().zip(&ends) {
            let seq = start + r.seq;
            if is_range(r) {
                ranges.push((&scratch[at..key_end], &scratch[key_end..end], seq));
            } else {
                recs.push(wal::RecordRef {
                    key: &scratch[at..key_end],
                    seq,
                    ..*r
                });
            }
            at = end;
        }
        mem.put_batch(&recs);
        for (range_start, range_end, seq) in ranges {
            mem.add_range(range_start, range_end, seq);
        }
    }

    pub(crate) fn apply_memtable_only(
        self: &Arc<Self>,
        items: &[(u64, wal::RecordRef<'_>)],
        start: u64,
    ) -> Result<()> {
        self.enter_writer();
        // No fallible step here: the memtable insert cannot fail, so the body
        // runs straight through to the slot's release.
        let mem = self.state.read().mem.clone();
        Self::insert_at(&mem, items, start);
        self.exit_writer();
        if mem.approx_size() >= self.write_buffer_size as i64 {
            let _ = self.rotate(false);
        }
        Ok(())
    }

    /// Write a prepared transaction's decision durably and, for a commit,
    /// install its records at `start +` their ordinals — range deletes as range
    /// tombstones, see `insert_at` — **under one writer slot**, so
    /// the decision frame and the records share a generation. The replay floor
    /// depends on it: a commit decision found below the floor installs nothing,
    /// on the grounds that its records reached that generation's memtable,
    /// which was flushed. A rotation between the two steps would leave the
    /// records in the next memtable with the decision behind the floor, and a
    /// crash after the older flush would lose a committed transaction.
    ///
    /// Returns the decision's generation, for the pin bookkeeping, also on
    /// failure (`0` when the store has no WAL).
    ///
    /// The slot is the caller's, taken **before** the registry lock and held
    /// until the pair's tombstone is recorded (`DB::commit_prepared`,
    /// `DB::abort_prepared`): taking one waits out the immutable-count stall,
    /// which only a flush ends, and a flush's sweep takes the registry lock —
    /// waiting with it held deadlocked the two. And while the slot is held
    /// the decision's generation cannot be sealed, so no flush can unlink it
    /// before the tombstone that orders it after its prepare exists. The
    /// caller rotates after releasing it ([`rotate_if_full`](Self::rotate_if_full)).
    pub(crate) fn decide_in(
        &self,
        _slot: &WriterSlot<'_>,
        id: &[u8; 16],
        commit: Option<(u64, u64)>,
        items: &[(u64, wal::RecordRef<'_>)],
    ) -> (Result<()>, u64) {
        let (wal, gen, mem) = {
            let s = self.state.read();
            (s.wal.clone(), s.wal_gen, s.mem.clone())
        };
        let (res, gen) = match wal {
            None => (
                Err(crate::error::OndaError::InvalidDb("unified wal closed".into())),
                0,
            ),
            Some(wal) => (
                wal.append_decision(wal::ENVELOPE_SCHEMA_UNIFIED, id, commit)
                    .and_then(|()| wal.sync()),
                gen,
            ),
        };
        if res.is_ok() {
            if let Some((start, n)) = commit {
                if n > 0 {
                    Self::insert_at(&mem, items, start);
                }
            }
        }
        (res, gen)
    }

    /// Rotate if the active memtable is full: what a writer does after
    /// releasing its slot.
    pub(crate) fn rotate_if_full(self: &Arc<Self>) {
        let full = self.state.read().mem.approx_size() >= self.write_buffer_size as i64;
        if full {
            let _ = self.rotate(false);
        }
    }

    /// Resolve `user_key` for column family `id`.
    pub(crate) fn get(&self, id: u64, user_key: &[u8], read_seq: u64, now: i64) -> Lookup {
        let pk = prefixed(id, user_key);
        let s = self.state.read();
        let r = s.mem.get(&pk, read_seq, now);
        if r.found {
            return r;
        }
        for imm in s.imm.iter().rev() {
            let r = imm.mem.get(&pk, read_seq, now);
            if r.found {
                return r;
            }
        }
        Lookup::default()
    }

    /// The active memtable and every sealed one not yet flushed: what a
    /// compaction captures as sources above its inputs
    /// (`ColumnFamily::capture_above`).
    pub(crate) fn memtables(&self) -> Vec<Arc<Memtable>> {
        let s = self.state.read();
        std::iter::once(s.mem.clone())
            .chain(s.imm.iter().map(|i| i.mem.clone()))
            .collect()
    }

    /// Whether the shared store holds any range tombstone.
    ///
    /// One relaxed load per memtable — the unified half of the read path's
    /// zero-cost gate.
    pub(crate) fn has_ranges(&self) -> bool {
        let s = self.state.read();
        !s.mem.ranges().is_empty() || s.imm.iter().any(|i| !i.mem.ranges().is_empty())
    }

    /// Newest range-delete sequence at or below `read_seq` covering
    /// `(id, user_key)` in the shared store, or `None`.
    ///
    /// The store's spans are keyed exactly as its point entries are — cf-id
    /// prefix included — so one prefixed probe answers for the right family
    /// and a span can never reach across the prefix boundary into another.
    /// Behind the prefix the range set compares user keys with the family's
    /// own comparator, so the interval is the one `delete_range` validated.
    pub(crate) fn covering_seq(&self, id: u64, user_key: &[u8], read_seq: u64) -> Option<u64> {
        let s = self.state.read();
        // One relaxed load per memtable when the feature is unused.
        if s.mem.ranges().is_empty() && s.imm.iter().all(|i| i.mem.ranges().is_empty()) {
            return None;
        }
        let pk = prefixed(id, user_key);
        let mut best = s.mem.ranges().covering_seq(&pk, read_seq);
        for imm in &s.imm {
            if let Some(seq) = imm.mem.ranges().covering_seq(&pk, read_seq) {
                best = Some(best.map_or(seq, |b: u64| b.max(seq)));
            }
        }
        best
    }

    /// Add each shared store generation separately, windowed to this family.
    /// Cursors compare user keys without copying or stripping fragment storage.
    ///
    /// Used to build a scan's range mask. `cmp` is the family's comparator and
    /// the bounds are user keys in its order; the family's fragments are the
    /// run of each snapshot behind its id.
    pub(crate) fn add_range_sources(
        &self,
        mask: &mut crate::range_tombstone::RangeMask,
        id: u64,
        cmp: &ComparatorRef,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        registry: &Arc<crate::range_tombstone::FragmentRegistry>,
    ) {
        let s = self.state.read();
        for mem in std::iter::once(&s.mem).chain(s.imm.iter().map(|i| &i.mem)) {
            if !mem.ranges().is_empty() {
                mem.ranges().track_snapshots(registry);
                mask.push_prefixed_snapshot(
                    mem.ranges().fragment_snapshot(),
                    cmp,
                    id.to_be_bytes(),
                    lower,
                    upper,
                );
            }
        }
    }

    pub(crate) fn range_cache_stats(&self) -> crate::range_tombstone::RangeCacheStats {
        let s = self.state.read();
        let mut stats = s.mem.ranges().stats();
        for imm in &s.imm {
            stats += imm.mem.ranges().stats();
        }
        stats
    }

    /// Walk every version of `user_key` for column family `id` visible at
    /// `read_seq`, newest first, across the active store and its immutables.
    /// See [`crate::memtable::Memtable::chain`].
    ///
    /// Unlike [`get`](Self::get) this cannot stop at the first store that has
    /// the key: an operand chain can straddle a rotation, so the older
    /// immutables have to be walked too. Ordering across stores is restored by
    /// the caller, which sorts the gathered versions by sequence.
    pub(crate) fn chain(
        &self,
        id: u64,
        user_key: &[u8],
        read_seq: u64,
        now: i64,
        mut f: impl FnMut(u64, u64, Option<&[u8]>) -> bool,
    ) {
        let pk = prefixed(id, user_key);
        let s = self.state.read();
        let mut stop = false;
        s.mem.chain(&pk, read_seq, now, |seq, kind, value| {
            let go = f(seq, kind, value);
            stop = !go;
            go
        });
        for imm in s.imm.iter().rev() {
            if stop {
                return;
            }
            imm.mem.chain(&pk, read_seq, now, |seq, kind, value| {
                let go = f(seq, kind, value);
                stop = !go;
                go
            });
        }
    }

    /// Whether the active or any sealed shared memtable still holds a point
    /// entry or a range tombstone under the id `id`.
    ///
    /// Entries of a dropped or cleared family stay in the shared memtable (and
    /// its WAL, which replays them back into it) until the unified flush
    /// discards them as owned by nobody. An id this reports `true` for must not
    /// be handed to a new family: it would inherit them (plan C F5′).
    pub(crate) fn holds_cf(&self, id: u64) -> bool {
        let prefix = id.to_be_bytes();
        let s = self.state.read();
        std::iter::once(&s.mem)
            .chain(s.imm.iter().map(|i| &i.mem))
            .any(|mem| {
                let mut it = UnifiedMemIter::new(mem.clone(), id);
                it.seek_to_first();
                // The spans themselves, not their fragments: a span that
                // arrived after its family was gone may fragment to nothing
                // and still occupies the id.
                it.valid() || mem.ranges().holds_prefix(&prefix)
            })
    }

    /// Extract a column family's entries (prefix stripped) for an iterator
    /// overlay; ordering is the caller's responsibility.
    pub(crate) fn entries_for_cf(&self, id: u64) -> Vec<Entry> {
        let prefix = id.to_be_bytes();
        let mut out = Vec::new();
        let collect = |snap: Vec<Entry>, out: &mut Vec<Entry>| {
            for e in snap {
                if e.user_key.len() >= 8 && e.user_key[..8] == prefix {
                    out.push(Entry {
                        user_key: e.user_key[8..].to_vec(),
                        ..e
                    });
                }
            }
        };
        let s = self.state.read();
        collect(s.mem.snapshot(), &mut out);
        for imm in &s.imm {
            collect(imm.mem.snapshot(), &mut out);
        }
        out
    }

    /// Return one lazy prefix iterator for the active shared memtable and each
    /// immutable predecessor. Valid only for bytewise column-family ordering.
    pub(crate) fn iterators_for_cf(&self, id: u64) -> Vec<UnifiedMemIter> {
        let s = self.state.read();
        let mut out = Vec::with_capacity(1 + s.imm.len());
        out.push(UnifiedMemIter::new(s.mem.clone(), id));
        out.extend(
            s.imm
                .iter()
                .rev()
                .map(|imm| UnifiedMemIter::new(imm.mem.clone(), id)),
        );
        out
    }

    /// Seal the active memtable and enqueue a split flush.
    ///
    /// `Err` when the next WAL segment could not be opened: nothing was
    /// rotated and the database has fail-stopped, as for
    /// `ColumnFamily::rotate_memtable`.
    pub(crate) fn rotate(self: &Arc<Self>, force: bool) -> Result<()> {
        if let Some(next) = self.prepare_rotation(force)? {
            self.complete_rotation(next);
        }
        Ok(())
    }

    /// The first half of a rotation: claim it (`preparing`) and open the next
    /// WAL segment, without gating commits. `Ok(None)` when there is nothing
    /// to rotate. The caller owes [`complete_rotation`](Self::complete_rotation).
    /// Split from the swap for a checkpoint's cut, as
    /// `ColumnFamily::prepare_rotation` is, and with its rule for a segment
    /// that cannot be opened: the rotation does not happen, the claim is given
    /// back and the database fail-stops. Here a rotation completed without a
    /// WAL was worse than a family stuck "read-only": every later commit
    /// skipped its log append and was acknowledged.
    pub(crate) fn prepare_rotation(
        self: &Arc<Self>,
        force: bool,
    ) -> Result<Option<PreparedUnifiedRotation>> {
        let mut g = self.rot.lock();
        if g.rotating || g.preparing {
            // A rotation is already in flight, and a size-triggered caller
            // returns rather than wait for it, as in the per-CF rotation: the
            // next commit past the threshold asks again. It must not wait: it
            // is a committer holding `commit_mu`, and a checkpoint's cut keeps
            // its prepared rotation while it waits for that very lock.
            if !force {
                return Ok(None);
            }
            while g.rotating || g.preparing {
                self.cond.wait(&mut g);
            }
        }
        {
            let s = self.state.read();
            // Range tombstones alone are enough to rotate: they are not
            // point entries, so `is_empty` would drop them on the floor.
            if s.mem.is_empty_including_ranges() {
                return Ok(None);
            }
            if !force && s.mem.approx_size() < self.write_buffer_size as i64 {
                return Ok(None);
            }
        }
        g.preparing = true;
        // Open the next WAL before gating commits, as the per-CF rotation
        // does: creating a segment fsyncs a header per stripe and the
        // directory, and that must not extend the window during which new
        // commits are gated. Rotations are serialized by `preparing`, so
        // the next generation is stable.
        let new_gen = self.state.read().wal_gen + 1;
        let new_path = wal_path(&self.dir, new_gen);
        drop(g);
        // From here the claim is the guard's, as in the per-CF rotation.
        let mut prepared = PreparedUnifiedRotation {
            store: self.clone(),
            next: Some((new_gen, new_path.clone(), None)),
        };
        if !self.read_only {
            let opened = crate::util::fault::check(crate::util::fault::Call::WalOpen)
                .map_err(crate::error::OndaError::from)
                .and_then(|()| {
                    Wal::open_ordered(
                        &new_path,
                        self.sync_mode,
                        self.sync_interval,
                        wal::SegmentId::unified(new_gen),
                        self.wal_buffer,
                        self.one_wal_stream,
                    )
                });
            match opened {
                Ok(w) => {
                    w.set_poison(self.poison.clone());
                    w.set_sync_counter(self.wal_syncs.clone());
                    prepared.next = Some((new_gen, new_path, Some(Arc::new(w))));
                }
                Err(error) => {
                    self.poison.set(format!(
                        "unified memtable rotation could not open WAL segment {new_gen}: {error}"
                    ));
                    return Err(error);
                }
            }
        }
        Ok(Some(prepared))
    }

    /// The second half of a rotation: gate commits, swap the memtable for an
    /// empty one over the segment `prepare_rotation` opened, and enqueue the
    /// sealed one for its split flush.
    pub(crate) fn complete_rotation(self: &Arc<Self>, mut next: PreparedUnifiedRotation) {
        debug_assert!(Arc::ptr_eq(self, &next.store), "another store's rotation");
        let Some((new_gen, new_path, new_wal)) = next.next.take() else {
            return;
        };
        let imm = {
            let mut g = self.rot.lock();
            g.preparing = false;
            g.rotating = true;
            while g.active_writers > 0 {
                self.cond.wait(&mut g);
            }
            let old_wal;
            let imm;
            {
                let mut s = self.state.write();
                let old_mem =
                    std::mem::replace(&mut s.mem, Memtable::unified(self.families.clone()));
                imm = Arc::new(UnifiedImm {
                    mem: old_mem,
                    wal_paths: s.pending_wals.clone(),
                    flushed: Arc::default(),
                });
                s.imm.push(imm.clone());
                old_wal = s.wal.take();
                s.wal_gen = new_gen;
                s.wal = new_wal;
                s.pending_wals = vec![new_path];
            }
            if let Some(w) = old_wal {
                let _ = w.close();
            }
            g.rotating = false;
            self.cond.notify_all();
            imm
        };
        self.pending_flush.fetch_add(1, Ordering::SeqCst);
        let flushed = imm.flushed.clone();
        if self.flush_tx.send(FlushJob::Unified { imm }).is_err() {
            self.pending_flush.fetch_sub(1, Ordering::SeqCst);
            // As in the per-CF rotation: nobody will flush it.
            flushed.abandoned();
        }
    }

    /// The flush slots of the sealed immutables, oldest first: what a
    /// checkpoint's cut still has to wait for (`DbInner::cut_for_snapshot`).
    pub(crate) fn sealed_slots(&self) -> Vec<Arc<FlushSlot>> {
        let s = self.state.read();
        s.imm.iter().map(|imm| imm.flushed.clone()).collect()
    }

    /// Sealed immutables still waiting for a flush, oldest first. Read-only
    /// snapshot helper: with no flush worker, this is where a read-only open's
    /// WAL-replayed data stays.
    pub(crate) fn sealed(&self) -> Vec<Arc<UnifiedImm>> {
        self.state.read().imm.clone()
    }

    /// The lowest WAL generation still covered by an unflushed memtable other
    /// than `flushing`: every other sealed immutable, and the active memtable.
    /// It is the replay floor a flush of `flushing` may raise to. Flushes run
    /// on several workers and finish out of order, so a newer immutable must
    /// never move the floor past an older one still being written — hence the
    /// minimum over what is left, never `flushing`'s newest generation + 1.
    /// An immutable whose flush already committed but which is not yet removed
    /// only holds the floor back until the next flush; it never lets it run
    /// ahead.
    pub(crate) fn lowest_unflushed_gen(&self, flushing: &Arc<UnifiedImm>) -> u64 {
        let s = self.state.read();
        s.imm
            .iter()
            .filter(|imm| !Arc::ptr_eq(imm, flushing))
            .flat_map(|imm| imm.wal_paths.iter())
            .chain(s.pending_wals.iter())
            .filter_map(|p| crate::prepared::WalGenState::gen_of_path(p))
            .min()
            .unwrap_or(s.wal_gen)
    }

    /// The unified layout's
    /// [`ColumnFamily::await_flush_turn`](crate::column_family::ColumnFamily::await_flush_turn):
    /// wait until no sealed memtable older than `imm` is left, so every
    /// family's slice of it is published in seal order. `remove_imm` is the
    /// wake-up, and an older flush always reaches it, failed or not. `false`
    /// when `stop()` says the database fail-stopped: an older flush failed, and
    /// publishing past it would reorder.
    pub(crate) fn await_flush_turn(&self, imm: &Arc<UnifiedImm>, stop: impl Fn() -> bool) -> bool {
        let mut g = self.rot.lock();
        loop {
            if stop() {
                return false;
            }
            let s = self.state.read();
            if s.imm
                .iter()
                .position(|i| Arc::ptr_eq(i, imm))
                .is_none_or(|p| p == 0)
            {
                return true;
            }
            drop(s);
            // A fail-stop is not signalled on this condvar; the timeout bounds
            // how long a waiter takes to notice one.
            self.cond
                .wait_for(&mut g, std::time::Duration::from_millis(10));
        }
    }

    /// Remove a flushed immutable from the queue.
    pub(crate) fn remove_imm(&self, imm: &Arc<UnifiedImm>) {
        // Match the writer predicate's lock order (`rot` then `state`) so a
        // completion cannot notify between a writer's predicate check and wait.
        let _g = self.rot.lock();
        let mut s = self.state.write();
        if let Some(pos) = s.imm.iter().position(|i| Arc::ptr_eq(i, imm)) {
            imm.mem.ranges().retire();
            s.imm.remove(pos);
        }
        drop(s);
        self.cond.notify_all();
    }

    /// Make every frame appended so far durable: the active segment through
    /// its handle (write buffer flushed, every stripe fsynced), and every
    /// closed segment that still backs an unflushed memtable — sealed by a
    /// rotation, or replayed by this open — by path.
    ///
    /// The set is read under `rot`, which a rotation holds from the swap
    /// through the old segment's close: a segment is seen either as the
    /// active one or as closed with its buffer already handed to the OS,
    /// never in between. A handle that a rotation closes after the read
    /// reports `InvalidDb`; its segment is then a closed one like the rest.
    /// A segment a flush has since unlinked needs nothing: its records are
    /// in a table the catalog names (invariant 1).
    pub(crate) fn sync_every_segment(&self) -> crate::error::Result<()> {
        let (wal, active, mut closed) = {
            let _rot = self.rot.lock();
            let s = self.state.read();
            let active = wal_path(&self.dir, s.wal_gen);
            let closed: Vec<String> = s
                .imm
                .iter()
                .flat_map(|imm| imm.wal_paths.iter())
                .chain(s.pending_wals.iter())
                .filter(|path| **path != active)
                .cloned()
                .collect();
            (s.wal.clone(), active, closed)
        };
        match wal.map(|w| w.sync()) {
            Some(Ok(())) => {}
            Some(Err(crate::error::OndaError::InvalidDb(_))) | None => closed.push(active),
            Some(Err(e)) => return Err(e),
        }
        self.closed_syncs.sync(&closed)
    }

    /// fsync the active WAL (no-op when read-only / WAL-less).
    pub(crate) fn sync_wal(&self) -> crate::error::Result<()> {
        let wal = self.state.read().wal.clone();
        match wal {
            Some(w) => w.sync(),
            None => Ok(()),
        }
    }

    /// Close the active WAL's files while leaving the handle in place, so the
    /// next append fails with `InvalidDb` rather than being routed to a fresh
    /// WAL. Test lever; see `DB::close_unified_wal_for_tests`.
    pub(crate) fn close_wal_for_tests(&self) {
        if let Some(w) = self.state.read().wal.as_ref() {
            let _ = w.close();
        }
    }

    /// Close the active WAL (called on database close, after the queue drains).
    pub(crate) fn close(&self) {
        let mut s = self.state.write();
        if let Some(w) = s.wal.take() {
            let _ = w.close();
        }
    }
}

/// Split a sealed unified memtable's entries by column-family id, in key order.
/// Returns `(cf_id, entries)` pairs; entries keep the unified (bytewise) order.
pub(crate) fn split_by_cf(imm: &UnifiedImm) -> Vec<(u64, Vec<Entry>)> {
    let snap = imm.mem.snapshot(); // bytewise: grouped by 8-byte id prefix
    let mut groups: Vec<(u64, Vec<Entry>)> = Vec::new();
    for e in snap {
        if e.user_key.len() < 8 {
            continue;
        }
        let id = u64::from_be_bytes(e.user_key[..8].try_into().unwrap());
        let stripped = Entry {
            user_key: e.user_key[8..].to_vec(),
            ..e
        };
        match groups.last_mut() {
            Some((gid, v)) if *gid == id => v.push(stripped),
            _ => groups.push((id, vec![stripped])),
        }
    }
    groups
}

/// Split a sealed unified memtable's **range tombstones** by column-family id,
/// already fragmented and with the 8-byte prefix stripped.
///
/// A span never crosses a cf-id boundary (asserted at encode), so every
/// fragment belongs to exactly one family and the split is a partition. The
/// range set orders each family's spans by that family's comparator, so each
/// group comes out sorted and disjoint in the order of the table it is written
/// into — what `Writer::set_range_fragments` and a reader both require.
pub(crate) fn split_ranges_by_cf(
    imm: &UnifiedImm,
) -> Vec<(u64, Vec<crate::range_tombstone::Fragment>)> {
    if imm.mem.ranges().is_empty() {
        return Vec::new();
    }
    let mut groups: Vec<(u64, Vec<crate::range_tombstone::Fragment>)> = Vec::new();
    for mut f in imm.mem.ranges().fragments(None, None) {
        if f.start.len() < 8 {
            continue;
        }
        let id = u64::from_be_bytes(f.start[..8].try_into().unwrap());
        debug_assert_eq!(
            f.start[..8],
            f.end[..8],
            "a range fragment may never cross a cf-id prefix"
        );
        f.start.drain(..8);
        f.end.drain(..8);
        match groups.last_mut() {
            Some((gid, v)) if *gid == id => v.push(f),
            _ => groups.push((id, vec![f])),
        }
    }
    groups
}

/// A group write in progress ([`UnifiedStore::begin_group`]): holds the
/// writer slot and names the memtable the group's records go into.
pub(crate) struct GroupWrite {
    store: Arc<UnifiedStore>,
    mem: Arc<Memtable>,
    done: bool,
}

impl GroupWrite {
    /// Insert every record of the group (the batches `begin_group` wrote)
    /// with one memtable batch insert, which takes each shard lock once for
    /// the whole group rather than once per commit.
    pub(crate) fn install_all(&self, batches: &[Vec<(u64, wal::RecordRef<'_>)>]) {
        with_prefixed(batches.iter().flatten(), |recs| self.mem.put_batch(recs));
    }

    /// Every record is in: release the writer slot, then rotate if the
    /// memtable is full — not the group's error if that fails, as for a
    /// single commit (the commits are durable in the segment they went to,
    /// and a failed rotation has fail-stopped the database).
    pub(crate) fn finish(mut self) {
        self.done = true;
        self.store.exit_writer();
        if self.mem.approx_size() >= self.store.write_buffer_size as i64 {
            let _ = self.store.rotate(false);
        }
    }
}

impl Drop for GroupWrite {
    fn drop(&mut self) {
        // A failed write, or a panic: the slot still has to go back.
        if !self.done {
            self.store.exit_writer();
        }
    }
}

/// Call `f` with `batch`'s records, their keys behind the family-id prefix
/// (one scratch buffer for all of them).
fn with_prefixed<'r, 'a: 'r, R>(
    batch: impl Iterator<Item = &'r (u64, wal::RecordRef<'a>)> + Clone,
    f: impl FnOnce(&[wal::RecordRef<'_>]) -> R,
) -> R {
    let mut scratch = Vec::with_capacity(batch.clone().map(|(_, r)| 8 + r.key.len()).sum());
    for (id, r) in batch.clone() {
        scratch.extend_from_slice(&id.to_be_bytes());
        scratch.extend_from_slice(r.key);
    }
    let mut recs = Vec::new();
    let mut at = 0usize;
    for (_, r) in batch {
        let end = at + 8 + r.key.len();
        recs.push(wal::RecordRef {
            key: &scratch[at..end],
            ..*r
        });
        at = end;
    }
    f(&recs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::comparator::default_comparator;
    use crossbeam_channel::unbounded;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
    use std::time::Duration;

    fn record<'a>(key: &'a [u8], seq: u64) -> wal::RecordRef<'a> {
        wal::RecordRef {
            key,
            value: b"value",
            seq,
            ttl: 0,
            kind: crate::format::KIND_PUT,
        }
    }

    /// Schema 2 keeps the 8-byte big-endian CF id **inside** the key, so an
    /// envelope-written unified WAL replays into the memtable byte-for-byte the
    /// way the legacy one does — same prefixed key, same per-CF view.
    #[test]
    fn envelope_schema2_keeps_cf_prefix_in_key() {
        let dir = tempfile::tempdir().unwrap();
        let id = cf_id("posts");
        let path = wal_path(dir.path().to_str().unwrap(), 0);
        {
            let w = crate::wal::Wal::open(
                &path,
                crate::config::SyncMode::None,
                std::time::Duration::ZERO,
                crate::wal::SegmentId::unified(0),
            )
            .unwrap();
            let key = prefixed(id, b"hello");
            w.append_batch_enveloped(crate::wal::ENVELOPE_SCHEMA_UNIFIED, &[record(&key, 5)])
                .unwrap();
            w.close().unwrap();
        }

        let opts = Options {
            unified_memtable: true,
            ..Options::new(dir.path().to_str().unwrap())
        };
        let (flush_tx, _flush_rx) = unbounded();
        let (store, max_seq, _) = UnifiedStore::open(
            dir.path().to_str().unwrap(),
            &opts,
            flush_tx,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::util::Poison::new()),
            Arc::new(AtomicU64::new(0)),
            crate::format::FormatProfile::Epoch1,
            0,
            0,
            Arc::default(),
        )
        .unwrap();

        assert_eq!(max_seq, 5);
        // The replayed record reached the memtable under its prefixed key: the
        // per-CF view finds it, and it belongs to no other family.
        let hit = store.get(id, b"hello", u64::MAX, 0);
        assert!(
            hit.found,
            "the prefixed key must reach the memtable unchanged"
        );
        assert_eq!(hit.value, b"value");
        assert!(!store.get(cf_id("other"), b"hello", u64::MAX, 0).found);
    }

    /// Build a store with a large write buffer, so nothing rotates by accident.
    fn test_store(dir: &tempfile::TempDir) -> Arc<UnifiedStore> {
        test_store_with(dir, &[])
    }

    /// The same, for a catalog listing `families` (id and comparator).
    fn test_store_with(
        dir: &tempfile::TempDir,
        families: &[(u64, ComparatorRef)],
    ) -> Arc<UnifiedStore> {
        let registry = FamilyComparators::default();
        for (id, cmp) in families {
            registry.set(*id, cmp.clone());
        }
        let opts = Options {
            unified_memtable: true,
            ..Options::new(dir.path().to_str().unwrap())
        };
        let (flush_tx, flush_rx) = unbounded();
        // The receiver outlives the store, so a rotation's send cannot fail
        // silently and skew a test that is about the WAL rather than the flush.
        std::mem::forget(flush_rx);
        let (store, _, _) = UnifiedStore::open(
            dir.path().to_str().unwrap(),
            &opts,
            flush_tx,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::util::Poison::new()),
            Arc::new(AtomicU64::new(0)),
            crate::format::FormatProfile::Epoch1,
            0,
            0,
            Arc::new(registry),
        )
        .unwrap();
        store
    }

    fn range<'a>(start: &'a [u8], end: &'a [u8], seq: u64) -> wal::RangeRef<'a> {
        wal::RangeRef { start, end, seq }
    }

    /// A span of a `reverse` family is descending bytes. The store orders it
    /// by its family's comparator — live, in the fragments a flush splits out,
    /// in a scan's mask, and again after a replay, where the comparator comes
    /// from the catalog before any `ColumnFamily` exists.
    #[test]
    fn a_span_is_an_interval_of_its_familys_order() {
        let dir = tempfile::tempdir().unwrap();
        let reverse = crate::comparator::comparator_by_name("reverse").unwrap();
        let check = |store: &UnifiedStore| {
            let registry = Arc::new(crate::range_tombstone::FragmentRegistry::default());
            for (key, covered) in [(b"k8", false), (b"k7", true), (b"k5", true), (b"k4", false)] {
                assert_eq!(store.covering_seq(7, key, 10), covered.then_some(5), "{key:?}");
                // The byte-ordered family beside it sees nothing of it.
                assert_eq!(store.covering_seq(8, key, 10), None);
                // Unbounded on both sides: the edge of the family, which no
                // key spells in every order.
                let mut mask = crate::range_tombstone::RangeMask::default();
                store.add_range_sources(&mut mask, 7, &reverse, None, None, &registry);
                assert_eq!(mask.covering_seq(&reverse, key, 10), covered.then_some(5));
                let mut mask = crate::range_tombstone::RangeMask::default();
                store.add_range_sources(&mut mask, 8, &default_comparator(), None, None, &registry);
                assert!(mask.is_empty());
            }
        };
        {
            let store = test_store_with(&dir, &[(7, reverse.clone()), (8, default_comparator())]);
            store
                .apply_with_ranges(&[(8, record(b"k5", 4))], &[(7, range(b"k7", b"k4", 5))])
                .unwrap();
            check(&store);
            store.close();
        }
        let store = test_store_with(&dir, &[(7, reverse.clone()), (8, default_comparator())]);
        check(&store);
        store.rotate(true).unwrap();
        let imm = store.sealed().pop().expect("the rotation sealed the replayed memtable");
        assert_eq!(
            split_ranges_by_cf(&imm),
            vec![(
                7,
                vec![crate::range_tombstone::Fragment {
                    start: b"k7".to_vec(),
                    end: b"k4".to_vec(),
                    seqs: vec![5],
                }]
            )]
        );
    }

    /// A family created after the store opened is registered before it can be
    /// written to; one dropped is forgotten, and what it left behind keeps its
    /// id out of reach of a new family (plan C F5′) even when the span is an
    /// empty interval in the byte order a family-less span falls back to.
    #[test]
    fn a_family_is_ordered_from_its_registration_and_holds_its_id_after() {
        let dir = tempfile::tempdir().unwrap();
        let reverse = crate::comparator::comparator_by_name("reverse").unwrap();
        {
            let store = test_store(&dir);
            store.register_family(7, reverse.clone());
            store
                .apply_with_ranges(&[], &[(7, range(b"k7", b"k4", 5))])
                .unwrap();
            assert_eq!(store.covering_seq(7, b"k5", 10), Some(5));
            assert!(store.holds_cf(7));
            store.forget_family(7);
            assert_eq!(store.covering_seq(7, b"k5", 10), Some(5), "bound for the set's life");
            store.close();
        }
        // The catalog no longer lists the family: its replayed span belongs to
        // nobody, covers nothing, and still occupies the id.
        let store = test_store(&dir);
        assert_eq!(store.covering_seq(7, b"k5", 10), None);
        assert!(store.holds_cf(7));
        assert!(!store.holds_cf(8));
        store.rotate(true).unwrap();
        let imm = store.sealed().pop().unwrap();
        assert!(split_ranges_by_cf(&imm).is_empty(), "an empty interval is no fragment");
    }

    /// The replay floor a flush may raise to is the lowest generation of the
    /// memtables still unflushed — never past an older immutable when a newer
    /// one finishes first, as flush workers allow.
    #[test]
    fn the_floor_never_passes_an_older_unflushed_immutable() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(&dir);
        let gen = |s: &UnifiedStore| s.state.read().wal_gen;
        let first = gen(&store);
        store.apply_with_ranges(&[(7, record(b"a", 1))], &[]).unwrap();
        store.rotate(true).unwrap();
        store.apply_with_ranges(&[(7, record(b"b", 2))], &[]).unwrap();
        store.rotate(true).unwrap();
        let (older, newer) = {
            let s = store.state.read();
            assert_eq!(s.imm.len(), 2);
            (s.imm[0].clone(), s.imm[1].clone())
        };
        let active = gen(&store);
        assert_eq!(active, first + 2);
        // The newer one finishing first: held back by the older.
        assert_eq!(store.lowest_unflushed_gen(&newer), first);
        // The older one: up to the newer, still unflushed.
        assert_eq!(store.lowest_unflushed_gen(&older), first + 1);
        store.remove_imm(&older);
        // Then the newer one alone: up to the active memtable.
        assert_eq!(store.lowest_unflushed_gen(&newer), active);
    }

    #[test]
    fn cached_range_sources_survive_rotation_and_overlap() {
        let dir = tempfile::tempdir().unwrap();
        let opts = Options {
            unified_memtable: true,
            ..Options::new(dir.path().to_str().unwrap())
        };
        let (flush_tx, flush_rx) = unbounded();
        let (store, _, _) = UnifiedStore::open(
            dir.path().to_str().unwrap(),
            &opts,
            flush_tx,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::util::Poison::new()),
            Arc::new(AtomicU64::new(0)),
            crate::format::FormatProfile::Epoch1,
            0,
            0,
            Arc::default(),
        )
        .unwrap();
        store
            .apply_with_ranges(
                &[],
                &[(
                    7,
                    wal::RangeRef {
                        start: b"f",
                        end: b"z",
                        seq: 5,
                    },
                )],
            )
            .unwrap();
        let registry = Arc::new(crate::range_tombstone::FragmentRegistry::default());
        let mut old = crate::range_tombstone::RangeMask::default();
        store.add_range_sources(&mut old, 7, &default_comparator(), None, None, &registry);
        let old_bytes = registry.stats().0;
        store.rotate(true).unwrap();
        assert_eq!(store.state.read().imm.len(), 1);
        store
            .apply_with_ranges(
                &[],
                &[(
                    7,
                    wal::RangeRef {
                        start: b"a",
                        end: b"m",
                        seq: 10,
                    },
                )],
            )
            .unwrap();
        let cmp = default_comparator();
        for _ in 0..100 {
            let mut mask = crate::range_tombstone::RangeMask::default();
            store.add_range_sources(&mut mask, 7, &cmp, Some(b"g"), Some(b"y"), &registry);
            for (key, seq, want) in [
                (b"g", 5, Some(5)),
                (b"g", 10, Some(10)),
                (b"x", 10, Some(5)),
                (b"g", 9, Some(5)),
            ] {
                assert_eq!(mask.covering_seq(&cmp, key, seq), want);
            }
        }
        assert_eq!(old.covering_seq(&cmp, b"g", 10), Some(5));
        assert_eq!(store.range_cache_stats().builds, 2);
        assert_eq!(store.range_cache_stats().hits, 199);
        let bytes = old_bytes;
        let imm = match flush_rx.recv().unwrap() {
            FlushJob::Unified { imm } => imm,
            FlushJob::PerCf { .. } => panic!("expected unified flush"),
        };
        store.remove_imm(&imm);
        assert_eq!(registry.stats().1, bytes);
        drop(imm);
        assert_eq!(registry.stats().1, bytes);
        drop(old);
        assert_eq!(registry.stats().1, 0);
    }

    fn wal_len(dir: &tempfile::TempDir, gen: u64) -> u64 {
        let base = wal_path(dir.path().to_str().unwrap(), gen);
        (0..8)
            .map(|k| {
                let p = if k == 0 {
                    base.clone()
                } else {
                    format!("{base}.s{k}")
                };
                std::fs::metadata(p).map(|m| m.len()).unwrap_or(0)
            })
            .sum()
    }

    /// The whole reason `apply_memtable_only` exists: it must NOT append to the
    /// WAL. Replaying a prepared writeset through the ordinary apply would put a
    /// second full copy of it in the log, which recovery would then have to
    /// reconcile against the decision that already describes it.
    /// The two halves of a rotation, as a checkpoint's cut runs them: between
    /// them commits still land in the memtable being sealed, and a
    /// size-triggered rotation returns instead of waiting for the claim (its
    /// caller holds `commit_mu`, which the cut is waiting for).
    #[test]
    fn a_prepared_rotation_seals_what_was_committed_before_its_completion() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(&dir);
        let first = store.state.read().wal_gen;
        store.apply_with_ranges(&[(7, record(b"a", 1))], &[]).unwrap();
        let next = store.prepare_rotation(true).unwrap().expect("a non-empty memtable");
        assert!(store.rot.lock().preparing);
        assert_eq!(store.state.read().wal_gen, first, "nothing is swapped yet");

        store.apply_with_ranges(&[(7, record(b"b", 2))], &[]).unwrap();
        assert!(
            store.prepare_rotation(false).unwrap().is_none(),
            "a size-triggered rotation must return while one is in flight"
        );

        store.complete_rotation(next);
        let s = store.state.read();
        assert_eq!(s.wal_gen, first + 1);
        assert_eq!(s.imm.len(), 1);
        assert!(s.mem.is_empty_including_ranges());
        let sealed = s.imm[0].mem.snapshot();
        assert_eq!(sealed.len(), 2, "both commits are in the sealed memtable");
    }

    /// A prepared rotation that is dropped gives its claim back and leaves no
    /// segment behind: the store rotates again, at the same generation.
    #[test]
    fn a_dropped_prepared_rotation_is_abandoned_whole() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(&dir);
        let first = store.state.read().wal_gen;
        store.apply_with_ranges(&[(7, record(b"a", 1))], &[]).unwrap();
        let unused = wal_path(dir.path().to_str().unwrap(), first + 1);

        let next = store.prepare_rotation(true).unwrap().expect("a non-empty memtable");
        assert!(std::path::Path::new(&unused).exists(), "the segment is open");
        drop(next);
        assert!(!store.rot.lock().preparing, "the claim was given back");
        assert!(
            !std::path::Path::new(&unused).exists(),
            "the unused segment was left behind"
        );
        assert_eq!(store.state.read().imm.len(), 0, "nothing was sealed");

        // Not waiting for ever on the abandoned claim, and at the generation
        // the abandoned rotation had taken.
        store.rotate(true).unwrap();
        let s = store.state.read();
        assert_eq!(s.wal_gen, first + 1);
        assert_eq!(s.imm.len(), 1);
    }

    /// The claim is the last thing an abandoned rotation gives back. A forced
    /// rotation waiting for it opens the same generation's path: released
    /// before the unused segment was unlinked, the claim let the waiter adopt
    /// that segment as the active WAL, and the unlink then took it away under
    /// every commit that followed.
    #[test]
    fn a_dropped_prepared_rotation_releases_its_claim_after_its_segment() {
        for _ in 0..8 {
            let dir = tempfile::tempdir().unwrap();
            let store = test_store(&dir);
            let first = store.state.read().wal_gen;
            store.apply_with_ranges(&[(7, record(b"a", 1))], &[]).unwrap();
            let next = store.prepare_rotation(true).unwrap().expect("a non-empty memtable");
            let waiter = {
                let store = store.clone();
                std::thread::spawn(move || store.rotate(true).unwrap())
            };
            // Let the forced rotation reach its wait for the claim.
            std::thread::sleep(std::time::Duration::from_millis(20));
            drop(next);
            waiter.join().unwrap();

            assert_eq!(store.state.read().wal_gen, first + 1);
            let active = wal_path(dir.path().to_str().unwrap(), first + 1);
            assert!(
                std::path::Path::new(&active).exists(),
                "the active WAL segment was unlinked by the abandoned rotation"
            );
            // And it is the file commits go to.
            let before = wal_len(&dir, first + 1);
            store.apply_with_ranges(&[(7, record(b"b", 2))], &[]).unwrap();
            store.sync_wal().unwrap();
            assert!(wal_len(&dir, first + 1) > before, "a commit reached no file");
        }
    }

    #[test]
    fn apply_memtable_only_writes_no_wal() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(&dir);
        // An ordinary apply first, so the file is non-empty and a later append
        // would be visible as growth rather than as creation.
        store
            .apply_with_ranges(&[(7, record(b"committed", 1))], &[])
            .unwrap();
        let before = wal_len(&dir, 0);
        assert!(before > 0, "the ordinary apply wrote to the WAL");

        store
            .apply_memtable_only(&[(7, record(b"prepared", 0))], 2)
            .unwrap();
        assert_eq!(wal_len(&dir, 0), before, "the memtable-only apply wrote WAL");

        // ...and it did reach the memtable, at the sequence the caller named.
        let hit = store.get(7, b"prepared", u64::MAX, 0);
        assert!(hit.found);
        assert_eq!(hit.seq, 2, "the record lands at `start + slot`");
        assert!(!store.get(7, b"prepared", 1, 0).found, "and not below it");
    }

    /// Invariant 9: a writer holds `active_writers` for its whole apply, and a
    /// rotation waits for the drain before swapping the memtable. The
    /// memtable-only path does the same bookkeeping as the ordinary one, so a
    /// concurrent rotation blocks until it returns.
    #[test]
    fn apply_memtable_only_holds_active_writers() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(&dir);
        store
            .apply_with_ranges(&[(7, record(b"seed", 1))], &[])
            .unwrap();

        // Occupy the writer slot the way an in-flight apply does, then check
        // that a rotation cannot proceed.
        store.rot.lock().active_writers += 1;
        let rotator = store.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let join = std::thread::spawn(move || {
            rotator.rotate(true).unwrap();
            tx.send(()).unwrap();
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "a rotation must wait for the active writer to drain"
        );
        {
            let mut g = store.rot.lock();
            g.active_writers -= 1;
            store.cond.notify_all();
        }
        rx.recv_timeout(Duration::from_secs(2))
            .expect("the rotation proceeds once the writer drains");
        join.join().unwrap();
    }

    /// The records are in the memtable at their assigned sequences — the
    /// block's first plus the ordinal each record carries — so they become
    /// visible exactly when the caller publishes the range, not before.
    #[test]
    fn apply_memtable_only_is_visible_after_publish() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(&dir);
        store
            .apply_memtable_only(&[(7, record(b"a", 0)), (7, record(b"b", 1))], 10)
            .unwrap();

        // A reader at the pre-publication watermark sees nothing...
        assert!(!store.get(7, b"a", 9, 0).found);
        assert!(!store.get(7, b"b", 9, 0).found);
        // ...and one at the published watermark sees the whole block.
        assert!(store.get(7, b"a", 11, 0).found);
        assert!(store.get(7, b"b", 11, 0).found);
        assert_eq!(store.get(7, b"a", 11, 0).seq, 10);
        assert_eq!(store.get(7, b"b", 11, 0).seq, 11);
    }

    /// A prepared range delete installs as a range tombstone at the sequence
    /// of its own record, between the point writes around it, over its own
    /// family only — and leaves no point entry under its start bound.
    #[test]
    fn apply_memtable_only_installs_a_range_delete_at_its_ordinal() {
        let dir = tempfile::tempdir().unwrap();
        let store = test_store(&dir);
        let range = wal::RecordRef {
            key: b"k0",
            value: b"k8",
            seq: 1,
            ttl: 0,
            kind: crate::format::KIND_RANGE_DELETE,
        };
        store
            .apply_memtable_only(&[(7, record(b"k1", 0)), (7, range), (7, record(b"k6", 2))], 10)
            .unwrap();

        assert_eq!(store.covering_seq(7, b"k5", u64::MAX), Some(11));
        assert_eq!(store.covering_seq(7, b"k0", u64::MAX), Some(11), "the start is covered");
        assert_eq!(store.covering_seq(7, b"k8", u64::MAX), None, "the end is exclusive");
        assert_eq!(store.covering_seq(7, b"k5", 10), None, "not below its sequence");
        assert_eq!(store.covering_seq(8, b"k5", u64::MAX), None, "another family");
        assert!(!store.get(7, b"k0", u64::MAX, 0).found, "no point entry under the start");
        // The points keep their own ordinals on either side of it.
        assert_eq!(store.get(7, b"k1", u64::MAX, 0).seq, 10);
        assert_eq!(store.get(7, b"k6", u64::MAX, 0).seq, 12);
    }

    #[test]
    fn unified_writers_stall_at_the_immutable_threshold_and_resume_after_flush() {
        let dir = tempfile::tempdir().unwrap();
        let (flush_tx, flush_rx) = unbounded();
        let opts = Options {
            unified_memtable: true,
            unified_memtable_write_buffer_size: 1,
            unified_memtable_stall_threshold: 6,
            ..Options::new(dir.path().to_str().unwrap())
        };
        let (store, _, _) = UnifiedStore::open(
            dir.path().to_str().unwrap(),
            &opts,
            flush_tx,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicBool::new(false)),
            Arc::new(crate::util::Poison::new()),
            Arc::new(AtomicU64::new(0)),
            crate::format::FormatProfile::Epoch1,
            0,
            0,
            Arc::default(),
        )
        .unwrap();

        for seq in 1..=6 {
            let key = format!("key-{seq}");
            store
                .apply_with_ranges(&[(7, record(key.as_bytes(), seq))], &[])
                .unwrap();
        }

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let writer = store.clone();
        let join = std::thread::spawn(move || {
            let result = writer.apply_with_ranges(&[(7, record(b"blocked", 7))], &[]);
            done_tx.send(result).unwrap();
        });
        assert!(
            done_rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "the seventh immutable must stall its writer"
        );

        let imm = match flush_rx.recv_timeout(Duration::from_secs(1)).unwrap() {
            FlushJob::Unified { imm } => imm,
            FlushJob::PerCf { .. } => panic!("unexpected per-CF flush"),
        };
        store.remove_imm(&imm);
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("writer resumes after immutable removal")
            .unwrap();
        join.join().unwrap();
    }
}
