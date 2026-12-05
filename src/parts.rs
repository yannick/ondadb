//! Part lifecycle: DETACH / ATTACH / FREEZE and cross-tier moves for the
//! bottom-level parts introduced by [`partition_rules`](crate::ColumnFamilyConfig::partition_rules).
//!
//! A **part** is one partition's set of bottom-level SSTable file pairs (see the
//! parts & tiers design). These operations, like ClickHouse's, treat a part as
//! the unit of backup, retention, and tiering:
//!
//! - [`DB::detach_part`] removes a part from the catalog and moves its files
//!   aside; [`DB::attach_part`] brings one back in.
//! - [`DB::freeze_part`] hard-links a part into a standalone, independently
//!   openable directory.
//! - [`DB::move_part_to_tier`] relocates a part's files to another storage tier
//!   and flips its `tier` in the manifest (the substrate the later part-mover
//!   milestone drives from policy).
//!
//! **Not snapshot-consistent.** Like a ClickHouse `DETACH`, [`detach_part`] makes
//! the part's data vanish for *new* reads regardless of their snapshot sequence.
//! Iterators opened before the detach keep working: an iterator pins the part's
//! `Arc<SstHandle>` and its currently-loaded data block. Under `mmap-reads` the
//! reader's mmap keeps the moved file's pages valid indefinitely; on the default
//! buffered path, already-loaded blocks stay served from the pinned block, so a
//! scan in flight is unaffected — this is the same property compaction already
//! relies on when it unlinks input files out from under open iterators.
//!
//! All manifest-touching steps go through [`DbInner::catalog_txn`], whose
//! append-and-fsync of one `VersionEdit` to `MANIFEST-EDITS` is the commit
//! point (2.2; before it, the commit point was the whole-manifest rewrite
//! `DbInner::persist_manifest` still performs when `CAP_MANIFEST_EDITS` is
//! off). Either way the removal/insertion of a part's table ids is a single
//! crash-atomic record. The catalog is the source of truth: a crash
//! mid-operation can only leave orphan files, never route a reader to a file
//! that is not durably in place.

use std::path::Path;
use std::sync::Arc;

use crate::column_family::{BottomPart, ColumnFamily, SstHandle};
use crate::config::TierRule;
use crate::db::DB;
use crate::error::{OndaError, Result};
use crate::manifest::{manifest_path, CfManifest, Manifest, SstMeta, WalLayout};

/// Adopt an incoming table's range-tombstone summary (1.2, slice 11).
///
/// Both attach paths rebuild `SstMeta` from the reader rather than trusting a
/// foreign catalog, so the five `range_*` fields have to be re-derived from the
/// aux section the reader already decoded and CRC-verified. Getting this wrong
/// is silent: the read path gates on `range_count == 0`, so a summary that said
/// "no fragments" over a table that has them would stop the tombstones masking
/// and resurrect the data they hide. `summarize` is the same function
/// `Writer::finish` uses, so the derived summary is the one the exporter wrote.
///
/// Sequence lineage is the caller's to check, over points and fragments both:
/// a fragment sequence above this database's visible watermark is foreign
/// lineage exactly as a point's is, and `Reader::max_seq` is the point
/// maximum only — `SstMeta::top_seq` is the one that covers both.
pub(crate) fn adopt_range_summary(reader: &crate::sst::Reader, meta: &mut SstMeta) {
    let range = crate::range_tombstone::summarize(reader.range_fragments());
    meta.range_count = range.count;
    meta.range_min_seq = range.min_seq;
    meta.range_max_seq = range.max_seq;
    meta.range_min_key = range.min_key;
    meta.range_max_key = range.max_key;
}

use crate::range_lock::{KeyRange, RangeGuard};
use crate::sst::vlog_path_for;

/// Does an incoming table's **span** overlap one already staged for the bottom
/// level?
///
/// Span, not point bounds: since 1.2 a table's fragments may reach past its
/// last point key (they are clipped to the *output interval*, which extends
/// into the gap before the next table's first key). Two bottom-level tables
/// whose spans overlap would break the level->=1 disjointness the read path's
/// binary search and gap-owner rule depend on, so such a pair goes to L0, where
/// overlap is legal. The 0.8.2 check compared `min_key`/`max_key` only, which
/// was exact while every table was point-only.
fn staged_range_overlaps(
    cf: &ColumnFamily,
    staged_bottom: &[(Vec<u8>, Vec<u8>)],
    min_key: &[u8],
    max_key: &[u8],
) -> bool {
    let cmp = cf.cmp();
    staged_bottom.iter().any(|(staged_min, staged_max)| {
        cmp.compare(min_key, staged_max).is_le() && cmp.compare(staged_min, max_key).is_le()
    })
}

/// [`lock_partition_span`] generalized to an explicit key span, and made
/// non-blocking (1.2).
///
/// The partition variant below re-derives its span under the lock because a
/// compaction can widen a partition's extent; a caller that already knows the
/// exact keys it means — delete-only excise, which names table bounds — has
/// nothing to re-derive and only needs the same exclusion against compaction
/// and the part operations. `None` means an overlapping holder has it: excise
/// treats that as a veto rather than queueing behind a rewrite that may well
/// delete the same bytes itself.
pub(crate) fn try_lock_key_span(cf: &Arc<ColumnFamily>, range: KeyRange) -> Option<RangeGuard> {
    cf.range_locks.try_acquire(range)
}

/// Lock the key span covering `partition`'s bottom-level tables, so compaction
/// cannot rewrite them between the caller's snapshot and its removal.
///
/// Before 0.8.0 that exclusion came from `cf.compact_mu`, which compaction held
/// for a whole run. Compaction now holds only the range it rewrites, so these
/// operations have to name a range too, or they lose the guarantee entirely —
/// the failure being a tier move and a compaction rewriting the same bottom
/// tables, one of them installing tables whose inputs the other has unlinked.
///
/// The span is re-read under the lock: a compaction that finished between the
/// first read and the acquire may have widened the partition's extent. If it
/// did, widen and retry. Falls back to locking the whole keyspace, which is
/// always correct and is what the old `compact_mu` effectively did.
fn lock_partition_span(cf: &Arc<ColumnFamily>, partition: &str) -> RangeGuard {
    let cmp = cf.cmp();
    let span_of = |handles: &[Arc<SstHandle>]| -> Option<KeyRange> {
        let spans: Vec<(&[u8], &[u8])> = handles
            .iter()
            .map(|h| (h.meta.min_key.as_slice(), h.meta.max_key.as_slice()))
            .collect();
        KeyRange::union(spans, &cmp)
    };
    let within = |handles: &[Arc<SstHandle>], r: &KeyRange| -> bool {
        handles.iter().all(|h| {
            let lo_ok = r
                .min
                .as_ref()
                .is_none_or(|m| cmp.compare(&h.meta.min_key, m).is_ge());
            let hi_ok = r
                .max
                .as_ref()
                .is_none_or(|m| cmp.compare(&h.meta.max_key, m).is_le());
            lo_ok && hi_ok
        })
    };

    for _ in 0..4 {
        let Some(range) = span_of(&cf.bottom_partition_handles(partition)) else {
            // Nothing materialized: the caller will report NotFound, but it
            // must still do so under a lock, or a compaction could materialize
            // the part underneath the check.
            return cf.range_locks.acquire_blocking(KeyRange::all());
        };
        let guard = cf.range_locks.acquire_blocking(range.clone());
        if within(&cf.bottom_partition_handles(partition), &range) {
            return guard;
        }
        drop(guard); // extent grew under us; re-derive and try again
    }
    cf.range_locks.acquire_blocking(KeyRange::all())
}

/// One SSTable of an exported part, described independently of this database.
///
/// Everything here except [`content`](Self::content) is copied from the
/// catalog. `content` is read from the bytes, which is what makes the
/// description an *identity* rather than a summary: two databases can compare
/// parts without trusting each other's metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartTable {
    /// The table's file id **in the exporting database**. Local to that
    /// database and not an identity — see [`PartManifest`].
    pub id: u64,
    /// Smallest user key in the table.
    pub min_key: Vec<u8>,
    /// Largest user key in the table.
    pub max_key: Vec<u8>,
    /// Highest sequence number in the table.
    pub max_seq: u64,
    /// Live entries (including tombstones).
    pub num_entries: u64,
    /// Size of the key log in bytes.
    pub klog_size: u64,
    /// Size of the value log in bytes; `0` when the table has none.
    pub vlog_size: u64,
    /// Tier the bytes currently live on, or `None` for the default tier.
    pub tier: Option<String>,
    /// Tier-root-relative object path on a SHARED tier (A2), the name
    /// [`attach_part_by_ref`](crate::DB::attach_part_by_ref) mounts. `None`
    /// for default-tier and non-shared-tier tables — those are not mountable
    /// by reference. Deliberately excluded from the part digest: the digest
    /// identifies bytes, and a rename is not a rewrite.
    pub object: Option<String>,
    /// SHA-256 over the klog bytes followed by the vlog bytes — the table's
    /// content identity.
    pub content: [u8; 32],
}

/// A part, described so another database (or another process entirely) can
/// recognise it: its tables, their key ranges, and a digest over their bytes.
///
/// # Why this exists
///
/// A part is identified inside a database by its tables' **file ids**, which
/// are local counters — id 7 in one database has nothing to do with id 7 in
/// another. A consumer coordinating parts across machines (replicating them,
/// placing them in a shared object store, proving two replicas hold the same
/// bytes) needs an identity that travels, and until now had to maintain that
/// mapping itself, outside the engine that owns the facts.
///
/// [`digest`](Self::digest) is that identity. It covers every table's content
/// hash, key range and sequence bound, in a fixed order.
///
/// # It is a PHYSICAL identity, not a logical one
///
/// Read this before using the digest to decide anything.
///
/// The digest is independent of file ids, of file paths, of which tier the
/// bytes sit on, and of which database instance produced it: two databases
/// that performed the same writes produce the same digest, which is what makes
/// it usable across machines at all.
///
/// It is **not** independent of a database's write history. SSTable entries
/// carry sequence numbers, and those are database-global counters, so
/// unrelated earlier writes shift them and change the bytes. Two parts holding
/// logically identical data that arrived by different routes hash
/// *differently*.
///
/// So:
///
/// - **Right question:** "I am about to ship this part — does the peer already
///   have exactly these bytes?" The digest answers it, and answers it without
///   trusting either side's metadata.
/// - **Wrong question:** "Did two replicas independently rebuild the same
///   data?" The digest will say no even when they did. That comparison needs a
///   hash over *logical* content, which is the consumer's business, not the
///   engine's — only the consumer knows which parts of an entry are meaningful
///   to it.
///
/// Both tests for this live in `tests/parts.rs`, including one that asserts the
/// limitation, so a change that made the digest logical cannot land without
/// updating this paragraph.
///
/// # Cost
///
/// Exporting **reads every byte of the part** to hash it. That is the price of
/// an identity rather than an assertion, and it is deliberately not optional:
/// a metadata-only digest would compare catalog entries, which is precisely
/// the thing a consumer cannot afford to trust when it is checking whether two
/// machines agree. A part on a remote tier is hashed where it lives, through
/// that tier's backend, rather than being brought local first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartManifest {
    /// Column family the part belongs to.
    pub cf: String,
    /// The partition this part materialises.
    pub partition: String,
    /// The part's tables, ordered by `min_key` then `id` so the digest is
    /// independent of catalog iteration order.
    pub tables: Vec<PartTable>,
    /// SHA-256 over the canonical encoding of [`tables`](Self::tables).
    pub digest: [u8; 32],
}

impl PartManifest {
    /// Total bytes across every table of the part.
    pub fn size_bytes(&self) -> u64 {
        self.tables.iter().map(|t| t.klog_size + t.vlog_size).sum()
    }

    /// The digest as lowercase hex — the form a consumer names objects with.
    pub fn digest_hex(&self) -> String {
        self.digest.iter().map(|b| format!("{b:02x}")).collect()
    }
}

/// The result of a [`DB::detach_part`]: where the part's files now live and
/// which table ids were removed from the catalog. Pass [`DetachedPart::dir`] to
/// [`DB::attach_part`] to bring the part back.
#[derive(Debug, Clone)]
pub struct DetachedPart {
    /// The partition that was detached.
    pub partition: String,
    /// Directory now holding the detached file pairs
    /// (`<cf-dir>/detached/<partition>`).
    pub dir: String,
    /// Table ids removed from the catalog.
    pub table_ids: Vec<u64>,
    /// Absolute paths of every file moved into [`dir`](Self::dir).
    pub files: Vec<String>,
}

/// A semantic boundary in the crash-safe part-move protocol.
///
/// These events are emitted only by [`DB::move_part_to_tier_observed`]. The
/// ordinary mover does not allocate events or invoke a callback.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MovePhase {
    /// One complete destination object has received all source bytes, but its
    /// [`StorageWriter`](crate::storage::StorageWriter) has not been finished.
    CopyComplete {
        /// One-based object number within this part move.
        object_index: usize,
        /// Total destination objects in this part move.
        object_count: usize,
    },
    /// Every destination writer finished, so all copied objects are durable.
    DestinationSynced,
    /// The crash-atomic manifest durably names the destination tier.
    ManifestFlipped,
    /// Every source deletion was issued. A nonzero count means checkpoint or
    /// backup pinning deferred physical unlink; catalog authority has already
    /// moved to the destination.
    SourceDeleteFinished { remaining_files: usize },
}

impl MovePhase {
    /// Whether two observations name the same semantic boundary, ignoring its
    /// per-run counters. Useful for deterministic fault selection.
    pub fn same_kind(&self, other: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
    }
}

/// Run-bound identity accompanying one observed move boundary.
#[derive(Clone, Debug)]
pub struct MovePhaseEvent<'a> {
    pub cf_name: &'a str,
    pub partition: &'a str,
    pub destination_tier: &'a str,
    pub phase: MovePhase,
}

/// Synchronous observer for deterministic crash/fault harnesses.
///
/// The callback runs while the column-family compaction mutex is held. It may
/// block to coordinate a subprocess kill. Returning an error before
/// [`MovePhase::ManifestFlipped`] interrupts the move. At and after that durable
/// commit point the engine reports the event but deliberately ignores callback
/// errors: a diagnostic hook cannot turn a committed move into an apparent
/// failure. Production placement policy should use the unobserved mover APIs.
pub trait MovePhaseObserver: Send + Sync {
    fn observe(&self, event: &MovePhaseEvent<'_>) -> Result<()>;
}

impl DB {
    /// Detach the bottom-level part for `partition`: remove its tables from the
    /// catalog in one atomic manifest record and move their file pairs to
    /// `<cf-dir>/detached/<partition>` (linked there, the old names then
    /// retired like any obsolete table — at once, or when a checkpoint or
    /// backup that still names them is done). New reads no longer see the range;
    /// iterators opened beforehand are unaffected (see the [module
    /// docs](crate::parts) — this is **not** snapshot-consistent).
    ///
    /// Errors with [`NotFound`](OndaError::NotFound) if the partition has no
    /// materialized bottom-level tables (its data may still be in upper levels
    /// or the memtable; flush + compact first to fully materialize a part).
    pub fn detach_part(&self, cf: &Arc<ColumnFamily>, partition: &str) -> Result<DetachedPart> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        self.inner.poison.check()?;
        let _parts_op = self.inner.begin_parts_op();
        // Serialize against compaction so the bottom level cannot be rewritten
        // out from under us between snapshot and removal. Scoped to this
        // partition's span, so compaction elsewhere in the CF continues.
        let _range = lock_partition_span(cf, partition);

        let handles = cf.bottom_partition_handles(partition);
        if handles.is_empty() {
            return Err(OndaError::NotFound);
        }
        // A shared-tier table is an immutable publication other databases may
        // reference; unlinking or hard-linking it locally is either data loss
        // for a sharer or nonsense for a remote object (A2 — shared tiers are
        // delete-free and fs-free).
        if let Some(h) = handles.iter().find(|h| {
            h.meta.tier.as_deref().is_some_and(|t| {
                self.inner
                    .opts
                    .tiers
                    .iter()
                    .any(|d| d.name == t && d.shared)
            })
        }) {
            return Err(OndaError::InvalidArgs(format!(
                "part {partition:?} has table id {} on a shared tier — \
                 shared publications cannot be detached or frozen",
                h.meta.id
            )));
        }
        let ids: Vec<u64> = handles.iter().map(|h| h.meta.id).collect();

        // 1. Append and fsync ONE `RemoveTables` edit — that fsync is the
        //    atomic commit point (2.2; before it, the commit point was the
        //    manifest rewrite that followed the in-memory removal). Then
        //    2. drop the tables from the level set, so new reads stop seeing
        //    them. A crash after the fsync leaves the files in place but out of
        //    the catalog: harmless orphans, and a clean reopen. A crash before
        //    it leaves the part attached and every file where it was.
        let edit =
            crate::manifest_edit::VersionEdit::new(vec![crate::manifest_edit::Op::RemoveTables {
                cf: cf.name().to_string(),
                ids: ids.clone(),
            }]);
        self.inner.catalog_txn_for(cf, edit, |p| {
            cf.remove_bottom_tables(&ids, p);
        })?;

        // 3. Put the file pairs aside. Existing readers hold their own open
        //    descriptors/mmaps, so this doesn't disturb them.
        //
        //    Not a rename: the old path is an obsolete table's, and that goes
        //    through `remove_sst_file` like every other one (invariant 6). A
        //    checkpoint or backup cut before this detach names these tables
        //    and may still be copying them; renamed away, the copy failed on
        //    a missing file. So each file is linked into place (copied where
        //    a link cannot be made) and the old name is retired — at once
        //    when nothing is copying, when the pause ends otherwise.
        let dest_dir = format!("{}/detached/{}", cf.dir(), partition);
        std::fs::create_dir_all(&dest_dir)?;
        let mut files = Vec::new();
        for h in &handles {
            h.retire(); // a reader holding the handle keeps pinned fds; drop the cache entry
            let src_klog = cf.klog_path_for(&h.meta);
            let src_vlog = vlog_path_for(&src_klog);
            let dst_klog = format!("{dest_dir}/{}.klog", h.meta.id);
            let dst_vlog = format!("{dest_dir}/{}.vlog", h.meta.id);
            link_or_copy(&src_klog, &dst_klog)?;
            files.push(dst_klog);
            self.inner.remove_sst_file(&src_klog, h.meta.klog_size);
            if Path::new(&src_vlog).exists() {
                link_or_copy(&src_vlog, &dst_vlog)?;
                files.push(dst_vlog);
                self.inner.remove_sst_file(&src_vlog, h.meta.vlog_size);
            }
        }
        Ok(DetachedPart {
            partition: partition.to_string(),
            dir: dest_dir,
            table_ids: ids,
            files,
        })
    }

    /// Attach the part whose file pairs live in `dir` (e.g. a
    /// [`DetachedPart::dir`] or a [`freeze_part`](Self::freeze_part) slice).
    ///
    /// Every file is validated (footer magic + block CRCs, via the reader open)
    /// and must be **same-lineage**: its `max_seq` at or below the current
    /// visible sequence. Files whose sequences exceed the watermark — a foreign
    /// database's tables — are rejected (cross-database restore with sequence
    /// remapping is a later milestone). A part slots into the bottom level when
    /// its key range does not overlap a live bottom table, else into L0; either
    /// way it is copied in under fresh file ids (so the block cache, keyed by id,
    /// can never collide with an evicted file's blocks).
    ///
    /// On a **managed-sequence** database every table must lie at or below
    /// the discard floor as well ([`ManagedMode`](OndaError::ManagedMode)
    /// otherwise). A table does not say which floor its history was
    /// collapsed under: a part detached or frozen where the floor was 50
    /// holds one version of a key that had two below 50, and attached under
    /// a floor of 10 it would answer a read at 30 from that collapsed chain,
    /// with no `HistoryDiscarded` to say so. At or below this database's own
    /// floor there is nothing left to tell apart — every read is at or above
    /// it and sees each key's newest version, which any collapse keeps.
    ///
    /// Validation and copy happen for the whole directory before anything is
    /// installed: if any file is rejected, no partial state is published and the
    /// copies made so far are cleaned up.
    pub fn attach_part(&self, cf: &Arc<ColumnFamily>, dir: impl AsRef<Path>) -> Result<()> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        self.inner.poison.check()?;
        let _parts_op = self.inner.begin_parts_op();
        // Whole keyspace: the incoming tables' extent is not known until the
        // directory has been read and validated, and the `bottom_overlaps`
        // placement decision below has to be stable against compaction. An
        // attach is a rare administrative operation, so this costs no steady-
        // state concurrency — and it is what `compact_mu` already did here.
        let _range = cf.range_locks.acquire_blocking(KeyRange::all());

        let dir = dir.as_ref();
        let mut klogs: Vec<std::path::PathBuf> = std::fs::read_dir(dir)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().is_some_and(|x| x == "klog"))
            .collect();
        klogs.sort();
        if klogs.is_empty() {
            return Err(OndaError::InvalidArgs("no .klog files to attach".into()));
        }

        let visible = self.inner.visible_seq();
        // Read once: the floor only rises, so a table at or below this
        // reading stays at or below the floor.
        let discard_floor = self
            .inner
            .managed()
            .then(|| self.inner.managed.discard_seq());
        let default_storage = cf.tiers().storage_for(None);
        // (handle, at_bottom). Built and validated before anything is installed.
        let mut staged: Vec<(Arc<SstHandle>, bool)> = Vec::new();
        let mut staged_bottom: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        // dest paths copied so far, for cleanup on any rejection.
        let mut copied: Vec<String> = Vec::new();

        let result = (|| -> Result<()> {
            for src_klog in &klogs {
                let src_klog = src_klog.to_string_lossy().into_owned();
                let src_vlog = vlog_path_for(&src_klog);

                let new_id = self.inner.next_file_id();
                let dst_klog = cf.klog_path(new_id);
                let dst_vlog = vlog_path_for(&dst_klog);
                copied.push(dst_klog.clone());
                copy_into_storage(Path::new(&src_klog), &dst_klog, &default_storage)?;
                let has_vlog = Path::new(&src_vlog).exists();
                if has_vlog {
                    copied.push(dst_vlog.clone());
                    copy_into_storage(Path::new(&src_vlog), &dst_vlog, &default_storage)?;
                }

                // Open on the default tier: this validates footer magic + the
                // index/bloom CRCs, and gives us the key range and max_seq.
                let mut meta = SstMeta {
                    id: new_id,
                    ..Default::default()
                };
                let reader = cf.open_reader_for(&meta)?;
                // Re-derive the range summary and the point bounds before the
                // lineage check and the placement decision: the check needs
                // the fragments' sequences, and `span_min`/`span_max` read
                // exactly those fields — a bottom slot is only legal when the
                // incoming SPAN is disjoint from every live and staged one.
                adopt_range_summary(&reader, &mut meta);
                let top_seq = reader.max_seq().max(meta.range_max_seq);
                if top_seq > visible {
                    return Err(OndaError::InvalidArgs(format!(
                        "attach rejected: table max_seq {top_seq} exceeds visible sequence \
                         {visible} (foreign lineage; cross-database attach is not yet \
                         supported)"
                    )));
                }
                // The same `top_seq`: a range tombstone above the floor is
                // history above the floor as much as a point is.
                if let Some(floor) = discard_floor.filter(|&floor| top_seq > floor) {
                    return Err(OndaError::ManagedMode(format!(
                        "attach rejected: table max_seq {top_seq} is above the discard floor \
                         {floor}, and a part's history may have been collapsed under \
                         another floor; raise the floor past the part first"
                    )));
                }

                meta.min_key = reader.min_key().to_vec();
                meta.max_key = reader.max_key().to_vec();
                let cmp = cf.cmp();
                let (span_min, span_max) =
                    (meta.span_min(&cmp).to_vec(), meta.span_max(&cmp).to_vec());
                let at_bottom = !cf.bottom_overlaps(&span_min, &span_max)
                    && !staged_range_overlaps(cf, &staged_bottom, &span_min, &span_max);
                if at_bottom {
                    staged_bottom.push((span_min, span_max));
                }
                meta.level = if at_bottom {
                    cf.bottom_level_index() as u32
                } else {
                    0
                };
                meta.num_entries = reader.num_entries();
                meta.max_seq = reader.max_seq();
                meta.klog_size = file_len(&dst_klog);
                meta.vlog_size = if has_vlog { file_len(&dst_vlog) } else { 0 };
                // A bottom part is partition-clean, so its tag is recoverable
                // from any key it holds — resolved through the CF's scheme so a
                // derived partitioner tags attached parts the same way
                // compaction would have. L0 is never partition-clean, so leave
                // None.
                meta.partition = if at_bottom {
                    cf.partition_resolver_snapshot()?.name_of(&meta.min_key)
                } else {
                    None
                };
                // The attached data is being brought in now; give it a defined
                // age so the mover treats it as freshly written (it must age
                // `min_age` again before qualifying for a tier move).
                meta.max_entry_time = Some(crate::util::now_nanos());
                // `last_compaction_time` is deliberately left None (0.3): this
                // table was written by ANOTHER database, whose compaction
                // history this one does not own, so its age here is unknown —
                // and unknown is never eligible for a periodic rewrite.
                debug_assert!(meta.last_compaction_time.is_none());
                staged.push((cf.handle_for(meta), at_bottom));
            }
            Ok(())
        })();

        if let Err(e) = result {
            // Roll back: nothing was installed, so unlink the copies we made.
            for p in &copied {
                let _ = default_storage.delete(p);
            }
            return Err(e);
        }

        // The copies are finished and fsynced; ONE edit adds every table. On an
        // append/fsync failure nothing is published and the copies are unlinked,
        // exactly as the staging failure above does — the model for the whole
        // attach/ingest/clone family.
        let mut edit = crate::manifest_edit::VersionEdit::default();
        for (handle, _) in &staged {
            edit.push(crate::manifest_edit::Op::AddTable {
                cf: cf.name().to_string(),
                meta: handle.meta.clone(),
            });
        }
        if let Err(e) = self.inner.catalog_txn_for(cf, edit, |p| {
            for (handle, at_bottom) in staged {
                if at_bottom {
                    cf.insert_bottom_sorted(handle, p);
                } else {
                    cf.install_handles_l0(vec![handle], p);
                }
            }
        }) {
            for path in &copied {
                let _ = default_storage.delete(path);
            }
            return Err(e);
        }
        Ok(())
    }

    /// Mount another database's part from a SHARED tier — by reference, zero
    /// bytes copied (A2, `SPADINO-A2.md`).
    ///
    /// Every table of `part` must carry an [`object`](PartTable::object) name
    /// (i.e. the part was published onto a shared tier); `tier` must name a
    /// tier declared [`shared`](crate::TierDef::shared) on THIS database whose
    /// root is the same location the exporter's tier pointed at. Each table is
    /// registered in the catalog under a fresh local id whose paths resolve to
    /// the shared objects; the block cache stays collision-free because it is
    /// keyed by the per-process local id, which is never reused.
    ///
    /// # Lineage
    ///
    /// Unlike [`attach_part`](Self::attach_part), a foreign sequence lineage
    /// is ACCEPTED: the database adopts a sequence floor past the tables'
    /// `max_seq` (the recovery path's own mechanism), making the mounted
    /// entries visible to every snapshot taken after the attach. This is
    /// sound for the intended topology — immutable, single-writer parts,
    /// read-only sharers — and that topology is a CONTRACT: mounting a part
    /// whose writer still appends to it is unsupported.
    ///
    /// # Validation
    ///
    /// Each table's footer, index and bloom are opened and CRC-verified
    /// through the tier's backend (bounded reads — for an S3 tier a handful
    /// of range GETs, never a download), and the reader's own
    /// `num_entries`/`max_seq`/key range are cross-checked against the
    /// manifest's claims; any mismatch rejects the whole part with nothing
    /// installed. Byte-level identity is NOT re-verified here — that is
    /// [`export_part`](Self::export_part)'s job, priced honestly.
    pub fn attach_part_by_ref(
        &self,
        cf: &Arc<ColumnFamily>,
        part: &PartManifest,
        tier: &str,
    ) -> Result<()> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        self.inner.poison.check()?;
        // The mount adopts a foreign sequence lineage (`observe_seq` below);
        // a managed database's sequences come from one sequencer only.
        self.inner.refuse_if_managed(
            "DB::attach_part_by_ref (it adopts the part's sequence lineage)",
            "attach a copy with DB::attach_part, once the discard floor has passed its sequences",
        )?;
        let _parts_op = self.inner.begin_parts_op();
        let is_shared = self
            .inner
            .opts
            .tiers
            .iter()
            .any(|t| t.name == tier && t.shared);
        if !is_shared {
            return Err(OndaError::InvalidArgs(format!(
                "attach_part_by_ref: tier {tier:?} is not declared shared \
                 (TierDef::shared) on this database"
            )));
        }
        if part.tables.is_empty() {
            return Err(OndaError::InvalidArgs("empty part manifest".into()));
        }
        if let Some(t) = part.tables.iter().find(|t| t.object.is_none()) {
            return Err(OndaError::InvalidArgs(format!(
                "attach_part_by_ref: table id {} carries no object name — the \
                 part was not published onto a shared tier",
                t.id
            )));
        }
        // Whole keyspace, for the same reason as `attach_part`.
        let _range = cf.range_locks.acquire_blocking(KeyRange::all());

        // Stage and validate every table before installing anything.
        let mut staged: Vec<(Arc<SstHandle>, bool)> = Vec::new();
        let mut staged_bottom: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for t in &part.tables {
            let new_id = self.inner.next_file_id();
            let mut meta = SstMeta {
                id: new_id,
                tier: Some(tier.to_string()),
                object: t.object.clone(),
                ..Default::default()
            };
            // Opens through the tier's backend and CRC-verifies footer,
            // index and bloom — the same validation every reader open does.
            let reader = cf.open_reader_for(&meta)?;
            adopt_range_summary(&reader, &mut meta);
            if reader.num_entries() != t.num_entries
                || reader.max_seq() != t.max_seq
                || reader.min_key() != t.min_key.as_slice()
                || reader.max_key() != t.max_key.as_slice()
            {
                return Err(OndaError::InvalidArgs(format!(
                    "attach_part_by_ref: object {:?} disagrees with the part \
                     manifest (entries {} vs {}, max_seq {} vs {}) — wrong or \
                     stale manifest",
                    t.object.as_deref().unwrap_or(""),
                    reader.num_entries(),
                    t.num_entries,
                    reader.max_seq(),
                    t.max_seq,
                )));
            }
            meta.min_key = t.min_key.clone();
            meta.max_key = t.max_key.clone();
            let cmp = cf.cmp();
            let (span_min, span_max) = (meta.span_min(&cmp).to_vec(), meta.span_max(&cmp).to_vec());
            let at_bottom = !cf.bottom_overlaps(&span_min, &span_max)
                && !staged_range_overlaps(cf, &staged_bottom, &span_min, &span_max);
            if at_bottom {
                staged_bottom.push((span_min, span_max));
            }
            meta.level = if at_bottom {
                cf.bottom_level_index() as u32
            } else {
                0
            };
            meta.num_entries = t.num_entries;
            meta.max_seq = t.max_seq;
            meta.klog_size = t.klog_size;
            meta.vlog_size = t.vlog_size;
            meta.partition = if at_bottom {
                cf.partition_resolver_snapshot()?.name_of(&meta.min_key)
            } else {
                None
            };
            // Freshly mounted: the mover must not immediately re-move it, and
            // a shared-tier part is never moved by a sharer anyway (the mover
            // skips off-default parts by the tier filter).
            meta.max_entry_time = Some(crate::util::now_nanos());
            // No periodic age state (0.3), for the same reason a foreign mount
            // has none: this database neither wrote nor may rewrite it.
            debug_assert!(meta.last_compaction_time.is_none());
            staged.push((cf.handle_for(meta), at_bottom));
        }

        // Adopt the foreign lineage BEFORE the tables become visible, so no
        // read can see an entry above the visible sequence.
        // The staged metas, not the part manifest: a table's range tombstones
        // carry sequences too, and the manifest lists the point maximum only.
        let max_seq = staged
            .iter()
            .map(|(h, _)| h.meta.top_seq())
            .max()
            .unwrap_or(0);
        self.inner.observe_seq(max_seq);

        // Zero-copy: there is nothing to unlink on failure, so the rollback is
        // "discard the staged handles" — which is what not publishing them is.
        // Every table carries `object: Some(..)` (checked above), so every
        // `AddTable` here carries one too.
        let mut edit = crate::manifest_edit::VersionEdit::default();
        for (handle, _) in &staged {
            debug_assert!(handle.meta.object.is_some());
            edit.push(crate::manifest_edit::Op::AddTable {
                cf: cf.name().to_string(),
                meta: handle.meta.clone(),
            });
        }
        self.inner.catalog_txn_for(cf, edit, |p| {
            for (handle, at_bottom) in staged {
                if at_bottom {
                    cf.insert_bottom_sorted(handle, p);
                } else {
                    cf.install_handles_l0(vec![handle], p);
                }
            }
        })?;
        Ok(())
    }

    /// Describe the bottom-level part for `partition` as a
    /// [`PartManifest`] — its tables, their key ranges, and a digest over
    /// their bytes.
    ///
    /// Unlike [`freeze_part`](Self::freeze_part), which produces an openable
    /// *database directory*, this produces a *description*: nothing is
    /// written, nothing is linked, and the caller gets an identity it can send
    /// somewhere else. Use it to name a part in an external catalog, or to
    /// check that two databases hold the same part without shipping either.
    ///
    /// Deletions are paused for the duration, exactly as `freeze_part` and
    /// `checkpoint` do, so a concurrent compaction cannot unlink a file
    /// half-way through hashing it.
    ///
    /// Errors with [`NotFound`](OndaError::NotFound) if the partition has no
    /// materialized bottom-level tables (flush + compact first).
    ///
    /// **Reads the whole part.** See [`PartManifest`] for why that is the
    /// point rather than an oversight.
    pub fn export_part(&self, cf: &Arc<ColumnFamily>, partition: &str) -> Result<PartManifest> {
        self.inner.poison.check()?;
        let _parts_op = self.inner.begin_parts_op();
        let _pause = self.inner.pause_deletions();

        let mut handles = cf.bottom_partition_handles(partition);
        if handles.is_empty() {
            return Err(OndaError::NotFound);
        }
        // A fixed order, derived from the data rather than from however the
        // level happened to be laid out, so the digest is reproducible.
        handles.sort_by(|a, b| {
            a.meta
                .min_key
                .cmp(&b.meta.min_key)
                .then(a.meta.id.cmp(&b.meta.id))
        });

        let mut tables = Vec::with_capacity(handles.len());
        for h in &handles {
            let klog = cf.klog_path_for(&h.meta);
            let vlog = vlog_path_for(&klog);
            // Through the tier's own backend, so a part that lives on a remote
            // tier exports without being brought local first.
            let storage = cf.ctx.tiers.storage_for(h.meta.tier.as_deref());
            let mut hasher = <sha2::Sha256 as sha2::Digest>::new();
            hash_file(storage.as_ref(), &klog, h.meta.klog_size, &mut hasher)?;
            if h.meta.vlog_size > 0 {
                hash_file(storage.as_ref(), &vlog, h.meta.vlog_size, &mut hasher)?;
            }
            let content: [u8; 32] = <sha2::Sha256 as sha2::Digest>::finalize(hasher).into();
            tables.push(PartTable {
                id: h.meta.id,
                min_key: h.meta.min_key.clone(),
                max_key: h.meta.max_key.clone(),
                max_seq: h.meta.max_seq,
                num_entries: h.meta.num_entries,
                klog_size: h.meta.klog_size,
                vlog_size: h.meta.vlog_size,
                tier: h.meta.tier.clone(),
                object: h.meta.object.clone(),
                content,
            });
        }

        Ok(PartManifest {
            cf: cf.name().to_string(),
            partition: partition.to_string(),
            digest: part_digest(&tables),
            tables,
        })
    }

    /// Freeze the bottom-level part for `partition` into `dir`: hard-link its
    /// files and write a one-part manifest slice, producing a standalone,
    /// independently-openable database directory (mirrors
    /// [`checkpoint`](Self::checkpoint)'s deletion-pause discipline so a
    /// concurrent compaction cannot unlink a file mid-freeze).
    pub fn freeze_part(
        &self,
        cf: &Arc<ColumnFamily>,
        partition: &str,
        dir: impl AsRef<Path>,
    ) -> Result<()> {
        self.inner.poison.check()?;
        let _parts_op = self.inner.begin_parts_op();
        // Keep the part's files from being unlinked by a concurrent compaction
        // while we hard-link them (deferred deletion, same as checkpoint()).
        let _pause = self.inner.pause_deletions();

        let handles = cf.bottom_partition_handles(partition);
        if handles.is_empty() {
            return Err(OndaError::NotFound);
        }
        // A shared-tier table is an immutable publication other databases may
        // reference; unlinking or hard-linking it locally is either data loss
        // for a sharer or nonsense for a remote object (A2 — shared tiers are
        // delete-free and fs-free).
        if let Some(h) = handles.iter().find(|h| {
            h.meta.tier.as_deref().is_some_and(|t| {
                self.inner
                    .opts
                    .tiers
                    .iter()
                    .any(|d| d.name == t && d.shared)
            })
        }) {
            return Err(OndaError::InvalidArgs(format!(
                "part {partition:?} has table id {} on a shared tier — \
                 shared publications cannot be detached or frozen",
                h.meta.id
            )));
        }
        let dir = dir.as_ref();
        let cf_dir = dir.join(crate::format::cf_dir_name(cf.name()));
        std::fs::create_dir_all(&cf_dir)?;

        let mut metas: Vec<SstMeta> = Vec::new();
        let mut max_id = 0u64;
        for h in &handles {
            let src_klog = cf.klog_path_for(&h.meta);
            let src_vlog = vlog_path_for(&src_klog);
            let dst_klog = cf_dir.join(format!("{}.klog", h.meta.id));
            let dst_vlog = cf_dir.join(format!("{}.vlog", h.meta.id));
            let _ = std::fs::remove_file(&dst_klog);
            std::fs::hard_link(&src_klog, &dst_klog)?;
            if Path::new(&src_vlog).exists() {
                let _ = std::fs::remove_file(&dst_vlog);
                std::fs::hard_link(&src_vlog, &dst_vlog)?;
            }
            // The frozen copy is a self-contained default-tier snapshot, so drop
            // any tier annotation (the files live at the default location here).
            let mut meta = h.meta.clone();
            meta.tier = None;
            max_id = max_id.max(meta.id);
            metas.push(meta);
        }

        let caps = self
            .inner
            .caps_durable
            .load(std::sync::atomic::Ordering::SeqCst);
        // A managed slice names the last durable commit, as every catalog
        // of that database does (`write_snapshot`); the floor is read first.
        let managed = self.inner.managed.catalog_state(caps);
        let visible = managed.map_or_else(|| self.inner.visible_seq(), |(_, commit)| commit);
        let manifest = Manifest {
            next_file_id: max_id + 1,
            global_seq: visible,
            // A frozen slice is written as a plain snapshot with no edit log
            // (2.2): it is a one-shot artifact, never appended to.
            generation: 0,
            applied_through: 0,
            next_edit_id: 1,
            // Nor any WAL, so no floor.
            wal_floor: 0,
            // A managed database's slice is a managed database: its tables
            // hold sequences only that sequencer assigned, and the floor says
            // which of them are still whole.
            discard_seq: managed.map_or(0, |(discard, _)| discard),
            last_managed_commit: managed.map_or(0, |(_, commit)| commit),
            // A frozen slice is a standalone database with no shared tiers;
            // it mints its own nonce if it ever configures one.
            instance_nonce: None,
            // A frozen slice carries whatever capabilities its source database
            // had durably enabled: the tables it references were written under
            // them.
            caps,
            wal_layout: if self.inner.opts.unified_memtable {
                WalLayout::Unified
            } else {
                WalLayout::PerColumnFamily
            },
            cfs: vec![CfManifest {
                name: cf.name().to_string(),
                config: cf.effective_config().encode(),
                sstables: metas,
                unified_id: None,
            }],
        };
        manifest.save(manifest_path(dir))?;
        Ok(())
    }

    /// Move the bottom-level part for `partition` to storage tier `tier`
    /// (which must be configured in [`Options::tiers`](crate::Options::tiers)),
    /// or — with the reserved name `"ssd"` — back to the **default tier** (the
    /// database directory; see
    /// [`move_part_to_default_tier`](Self::move_part_to_default_tier)).
    ///
    /// Copy → fsync → flip the manifest `tier` in one record → delete the
    /// source (the plan's mover protocol). Reads are uninterrupted: the flip
    /// swaps the handles under the state write-lock, and in-flight reads finish
    /// on the old handles. This is the storage substrate for the policy-driven
    /// part mover of a later milestone; here it is the manual lever that proves
    /// cross-tier reads work.
    pub fn move_part_to_tier(
        &self,
        cf: &Arc<ColumnFamily>,
        partition: &str,
        tier: &str,
    ) -> Result<()> {
        self.inner
            .relocate_part(cf, partition, move_target(tier), None)
    }

    /// Demote the bottom-level part for `partition` off whatever named tier it
    /// lives on — local or S3 — back to the default tier (wavesdb `4fa392c`).
    ///
    /// The same crash-safe protocol as a move onto a tier: copy every file from
    /// its current backend into the database directory and make it durable,
    /// flip the catalog in one edit (the commit point), then retire the source
    /// through the deletion path checkpoints pause. A crash before the flip
    /// leaves the part where it was (the partial local copy is swept at the
    /// next open); a crash after it leaves a stale source copy, which the sweep
    /// also removes on a local tier. An object left on an S3 tier by such a
    /// crash is not swept (the S3 orphan gap documented for moves onto S3).
    ///
    /// Tables published on a **shared** tier are left where they are — a
    /// shared tier is delete-free — exactly as for moves onto a tier. A part
    /// already on the default tier is a no-op. Equivalent to
    /// `move_part_to_tier(cf, partition, "ssd")`.
    pub fn move_part_to_default_tier(&self, cf: &Arc<ColumnFamily>, partition: &str) -> Result<()> {
        self.inner.relocate_part(cf, partition, None, None)
    }

    /// Move one part while reporting every durability boundary to `observer`.
    ///
    /// This is the deterministic fault-harness form of
    /// [`move_part_to_tier`](Self::move_part_to_tier). It executes the exact
    /// same persistence helper and ordering; the observer cannot replace or
    /// acknowledge an engine mutation. Observer errors before the durable
    /// manifest flip are returned; errors at or after it are ignored so a
    /// committed move is never reported as failed.
    pub fn move_part_to_tier_observed(
        &self,
        cf: &Arc<ColumnFamily>,
        partition: &str,
        tier: &str,
        observer: &dyn MovePhaseObserver,
    ) -> Result<()> {
        self.inner
            .relocate_part(cf, partition, move_target(tier), Some(observer))
    }

    /// Run one full pass of the background part mover across every column family
    /// and return the number of parts relocated.
    ///
    /// For each bottom-level part the mover resolves the target tier from the
    /// CF's [`tier_rules`](crate::ColumnFamilyConfig::tier_rules) (longest prefix
    /// wins) and moves the part there when it is not already on that tier and its
    /// newest entry is older than the rule's
    /// [`min_age`](crate::config::TierRule::min_age). Each move uses the same
    /// crash-safe copy → fsync → manifest-flip → delete protocol as
    /// [`move_part_to_tier`](Self::move_part_to_tier) and is idempotent: a
    /// re-run once a part is placed is a no-op.
    ///
    /// This is the manual trigger (used by tests and callers that want a mover
    /// pass on demand); the same pass also runs on a background cadence
    /// ([`Options::part_mover_interval`](crate::Options::part_mover_interval))
    /// on the compaction worker.
    pub fn run_part_mover(&self) -> Result<usize> {
        self.inner.run_part_mover()
    }
}

impl crate::db::DbInner {
    /// The crash-safe cross-tier part move (the mover protocol, §10 of the parts
    /// & tiers plan). Shared by the manual
    /// [`DB::move_part_to_tier`](crate::DB::move_part_to_tier) lever and the
    /// policy-driven [`run_part_mover`](Self::run_part_mover).
    ///
    /// `tier == None` demotes the part to the default tier (F9). Sources are
    /// read through their own tier's [`Storage`](crate::storage::Storage), so
    /// the same protocol copies local→local, local→S3, S3→local and S3→S3.
    pub(crate) fn relocate_part(
        &self,
        cf: &Arc<ColumnFamily>,
        partition: &str,
        tier: Option<&str>,
        observer: Option<&dyn MovePhaseObserver>,
    ) -> Result<()> {
        if self.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        self.poison.check()?;
        let _parts_op = self.begin_parts_op();
        if !cf.tiers().is_known(tier) {
            return Err(OndaError::InvalidArgs(format!("unknown tier {tier:?}")));
        }
        // Observers and messages name the default tier by its reserved name.
        let tier_label = tier.unwrap_or(DEFAULT_TIER_NAME);
        // Scoped to this partition, so the background mover no longer stops
        // compaction across the whole column family while it copies.
        let _range = lock_partition_span(cf, partition);

        let handles = cf.bottom_partition_handles(partition);
        if handles.is_empty() {
            return Err(OndaError::NotFound);
        }
        // A retry may find all or part of the partition already on `tier`.
        // Reuse those handles in place: their source and destination paths are
        // identical, so passing them through `Storage::create` would truncate
        // live data. Moving only the remaining handles also heals a mixed-tier
        // part produced by a disjoint attach or partial bottom compaction.
        let shared_tier_names: Vec<String> = self
            .opts
            .tiers
            .iter()
            .filter(|t| t.shared)
            .map(|t| t.name.clone())
            .collect();
        let handles: Vec<_> = handles
            .into_iter()
            .filter(|handle| handle.meta.tier.as_deref() != tier)
            // A table on a SHARED tier is an immutable publication: moving it
            // would delete a source object another database may reference
            // (A2 — shared tiers are delete-free). Re-placement is the layer
            // above's job, by publishing anew.
            .filter(|handle| {
                handle
                    .meta
                    .tier
                    .as_deref()
                    .is_none_or(|t| !shared_tier_names.iter().any(|s| s == t))
            })
            .collect();
        if handles.is_empty() {
            return Ok(());
        }

        // The destination backend may be local or remote (S3); route all writes
        // through it so the same mover protocol serves both — only the `Storage`
        // impl differs (a local copy+fsync vs. a buffered single-shot PUT).
        let dest_storage = cf.tiers().storage_for(tier);
        let dest_cf_dir = cf.tiers().cf_dir(tier, cf.name());
        dest_storage.ensure_dir(&dest_cf_dir)?;
        // A2: on a SHARED tier, objects are named by the per-database instance
        // nonce so two databases pointed at one root cannot collide. On a
        // non-shared tier the legacy id-derived path is kept byte-for-byte.
        let shared = tier.is_some_and(|tier| self.opts.tiers.iter().any(|t| t.name == tier && t.shared));
        let nonce = if shared {
            let n = *self.instance_nonce.lock();
            Some(n.expect("a shared tier always mints the instance nonce at open"))
        } else {
            None
        };
        let object_for = |id: u64| -> Option<String> {
            nonce.map(|n| format!("{}/{n:016x}-{id}", crate::format::cf_dir_name(cf.name())))
        };

        // Copy every file to the target tier and open new handles there, before
        // touching the manifest — the part stays fully live on its current tier
        // until the flip.
        let object_count = handles
            .iter()
            .map(|handle| 1 + usize::from(self.source_has_vlog(cf, &handle.meta)))
            .sum();
        let mut object_index = 0;
        let mut new_handles: Vec<Arc<SstHandle>> = Vec::new();
        for h in &handles {
            let src_klog = cf.klog_path_for(&h.meta);
            let src_vlog = vlog_path_for(&src_klog);
            let src_storage = cf.tiers().storage_for(h.meta.tier.as_deref());
            let object = object_for(h.meta.id);
            let (dst_klog, dst_vlog) = match &object {
                Some(o) => {
                    let root = cf.tiers().root_for(tier);
                    (format!("{root}/{o}.klog"), format!("{root}/{o}.vlog"))
                }
                None => (
                    format!("{dest_cf_dir}/{}.klog", h.meta.id),
                    format!("{dest_cf_dir}/{}.vlog", h.meta.id),
                ),
            };
            object_index += 1;
            copy_to_storage(&src_storage, &src_klog, &dst_klog, &dest_storage, || {
                observe_move(
                    observer,
                    cf.name(),
                    partition,
                    tier_label,
                    MovePhase::CopyComplete {
                        object_index,
                        object_count,
                    },
                )
            })?;
            if self.source_has_vlog(cf, &h.meta) {
                object_index += 1;
                copy_to_storage(&src_storage, &src_vlog, &dst_vlog, &dest_storage, || {
                    observe_move(
                        observer,
                        cf.name(),
                        partition,
                        tier_label,
                        MovePhase::CopyComplete {
                            object_index,
                            object_count,
                        },
                    )
                })?;
            }
            let mut meta = h.meta.clone();
            meta.tier = tier.map(str::to_string);
            meta.object = object;
            new_handles.push(cf.handle_for(meta.clone()));
        }
        observe_move(
            observer,
            cf.name(),
            partition,
            tier_label,
            MovePhase::DestinationSynced,
        )?;

        // Flip: ONE edit carrying every `UpdateTable{Tier, Object}`, then the
        // swap. The edit record's fsync is the durable commit point that
        // records tier=<tier> for these ids (2.2; before it, the manifest
        // rewrite that followed the swap was). A partially applied flip is not
        // representable — the ops are one all-or-nothing record.
        let mut edit = crate::manifest_edit::VersionEdit::default();
        for handle in &new_handles {
            edit.push(crate::manifest_edit::Op::UpdateTable {
                cf: cf.name().to_string(),
                id: handle.meta.id,
                update: crate::manifest_edit::TableUpdate::relocation(
                    handle.meta.tier.clone(),
                    handle.meta.object.clone(),
                ),
            });
        }
        let swap_in = new_handles;
        self.catalog_txn_for(cf, edit, |p| cf.swap_bottom_tables(swap_in, p))?;
        observe_committed_move(
            observer,
            cf.name(),
            partition,
            tier_label,
            MovePhase::ManifestFlipped,
        );

        // Delete the now-obsolete source files. Crash before this leaves
        // harmless orphans on the source tier; the manifest already points
        // readers at the new tier. A local source is unlinked by path; an
        // object on a remote source tier (a demotion off S3) is deleted through
        // that tier's backend — both through the pausable deletion path.
        let mut deferred_remote = 0usize;
        for h in &handles {
            h.retire();
            let src_klog = cf.klog_path_for(&h.meta);
            let src_vlog = vlog_path_for(&src_klog);
            let has_vlog = self.source_has_vlog(cf, &h.meta);
            if self.tier_is_local(h.meta.tier.as_deref()) {
                self.remove_sst_file(&src_klog, h.meta.klog_size);
                if has_vlog {
                    self.remove_sst_file(&src_vlog, h.meta.vlog_size);
                }
            } else {
                let storage = cf.tiers().storage_for(h.meta.tier.as_deref());
                let mut retire = |path: &str, bytes: u64| {
                    if self.remove_tier_file(storage.clone(), path, bytes) {
                        deferred_remote += 1;
                    }
                };
                retire(&src_klog, h.meta.klog_size);
                if has_vlog {
                    retire(&src_vlog, h.meta.vlog_size);
                }
            }
        }
        let remaining_files = deferred_remote
            + handles
                .iter()
                .filter(|handle| self.tier_is_local(handle.meta.tier.as_deref()))
                .flat_map(|handle| {
                    let klog = cf.klog_path_for(&handle.meta);
                    let vlog = vlog_path_for(&klog);
                    [klog, vlog]
                })
                .filter(|path| Path::new(path).exists())
                .count();
        observe_committed_move(
            observer,
            cf.name(),
            partition,
            tier_label,
            MovePhase::SourceDeleteFinished { remaining_files },
        );
        Ok(())
    }

    /// Whether `tier` (`None` = default) keeps its files on a local filesystem,
    /// so they are addressed by path — probed with `Path::exists`, unlinked by
    /// the deletion worker, swept at open. An S3 or custom tier is not.
    /// Whether `tier` is declared [`shared`](crate::TierDef::shared): its
    /// objects are publications other databases may mount by reference.
    pub(crate) fn tier_is_shared(&self, tier: Option<&str>) -> bool {
        tier.is_some_and(|name| self.opts.tiers.iter().any(|t| t.name == name && t.shared))
    }

    pub(crate) fn tier_is_local(&self, tier: Option<&str>) -> bool {
        match tier {
            None => true,
            Some(name) => self
                .opts
                .tiers
                .iter()
                .find(|t| t.name == name)
                .is_none_or(|t| matches!(t.backend, crate::config::TierBackend::Local)),
        }
    }

    /// Whether the table's source has a value log to move. On a local tier the
    /// file itself answers (the pre-F9 rule, kept byte-for-byte); a remote
    /// object cannot be probed for free, so there the catalog's size does.
    fn source_has_vlog(&self, cf: &ColumnFamily, meta: &SstMeta) -> bool {
        if self.tier_is_local(meta.tier.as_deref()) {
            Path::new(&vlog_path_for(&cf.klog_path_for(meta))).exists()
        } else {
            meta.vlog_size > 0
        }
    }

    /// One full pass of the part mover; see
    /// [`DB::run_part_mover`](crate::DB::run_part_mover).
    pub(crate) fn run_part_mover(&self) -> Result<usize> {
        if self.opts.read_only {
            return Ok(0);
        }
        self.poison.check()?;
        let cfs: Vec<Arc<ColumnFamily>> = self.cfs.read().values().cloned().collect();
        let now = crate::util::now_nanos();
        let mut moved = 0usize;
        for cf in &cfs {
            let rules = cf.tier_rules();
            if rules.is_empty() {
                continue;
            }
            // Snapshot the bottom-level parts once, then act on each: the
            // relocate below re-snapshots the part's handles under the CF's
            // compaction lock, so a concurrent compaction between snapshot and
            // move can only make a part vanish (relocate then finds nothing and
            // is a no-op), never move stale data.
            for part in cf.bottom_parts() {
                let Some(target) = eligible_part_target(rules, &part, now) else {
                    continue;
                };
                match self.relocate_part(cf, &part.partition, Some(target), None) {
                    Ok(()) => moved += 1,
                    // A part that vanished (compacted/detached) between snapshot
                    // and move is a benign miss; a genuine durability failure has
                    // already poisoned the DB inside `catalog_txn`.
                    Err(OndaError::NotFound) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(moved)
    }
}

fn eligible_part_target<'a>(rules: &'a [TierRule], part: &BottomPart, now: i64) -> Option<&'a str> {
    let rule = crate::config::tier_for_key(rules, &part.min_key)?;
    // "ssd" denotes the default tier. Demotion exists (F9,
    // `move_part_to_default_tier`) but the policy pass deliberately does not
    // demote: a rule naming "ssd" has always meant "stop moving this range",
    // and turning it into "pull it back" would move data operators placed by
    // hand the moment they upgrade.
    let target = (rule.tier != "ssd").then_some(rule.tier.as_str())?;
    if part.tier.as_deref() == Some(target) {
        return None;
    }
    let newest = part.max_entry_time?;
    (now.saturating_sub(newest) > rule.min_age.as_nanos() as i64).then_some(target)
}

#[cfg(test)]
mod attach_copy_tests {
    use std::io::Write;

    use super::copy_into_writer;
    use crate::error::OndaError;
    use crate::storage::StorageWriter;

    struct FailingFinishWriter(Vec<u8>);

    impl Write for FailingFinishWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.write(buf)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl StorageWriter for FailingFinishWriter {
        fn finish(self: Box<Self>) -> crate::Result<()> {
            Err(std::io::Error::other("injected finish failure").into())
        }
    }

    #[test]
    fn attach_copy_propagates_storage_finish_failure() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("source.klog");
        std::fs::write(&src, b"sst bytes").unwrap();

        let err = copy_into_writer(&src, Box::new(FailingFinishWriter(Vec::new())))
            .expect_err("attach copy must not publish an unfinished object");
        assert!(matches!(err, OndaError::Io(_)));
    }
}

#[cfg(test)]
mod mover_policy_tests {
    use std::time::Duration;

    use super::eligible_part_target;
    use crate::column_family::BottomPart;
    use crate::config::TierRule;

    fn part(tier: Option<&str>, newest: Option<i64>) -> BottomPart {
        BottomPart {
            partition: "part".into(),
            min_key: b"logs/2026".to_vec(),
            tier: tier.map(str::to_owned),
            max_entry_time: newest,
        }
    }

    #[test]
    fn mover_policy_requires_a_named_different_and_old_enough_target() {
        let cold = TierRule {
            prefix: b"logs/".to_vec(),
            tier: "cold".into(),
            min_age: Duration::from_nanos(10),
        };
        let default = TierRule {
            tier: "ssd".into(),
            ..cold.clone()
        };

        assert_eq!(
            eligible_part_target(std::slice::from_ref(&cold), &part(None, Some(80)), 100),
            Some("cold")
        );
        assert_eq!(
            eligible_part_target(std::slice::from_ref(&cold), &part(None, Some(90)), 100),
            None
        );
        assert_eq!(
            eligible_part_target(std::slice::from_ref(&cold), &part(None, None), 100),
            None
        );
        assert_eq!(
            eligible_part_target(&[cold], &part(Some("cold"), Some(0)), 100),
            None
        );
        assert_eq!(
            eligible_part_target(&[default], &part(Some("cold"), Some(0)), 100),
            None
        );
    }
}

/// One materialized bottom-level partition, as reported by
/// [`DB::list_partitions`].
///
/// A partition appears here only once bottom compaction has cut a clean part on
/// its boundary. A rule or derived boundary that has been *configured* but whose
/// keys still live in upper (uncut) levels is not yet listed — which is exactly
/// what a consumer wants to verify: that its partitioner actually produced the
/// physical separation it intended, not merely that it was declared.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PartitionInfo {
    /// The partition name — the same string [`detach_part`](DB::detach_part),
    /// [`freeze_part`](DB::freeze_part) and
    /// [`move_part_to_tier`](DB::move_part_to_tier) address.
    pub partition: String,
    /// The smallest user key currently in the part.
    pub min_key: Vec<u8>,
    /// The storage tier the part lives on, or `None` for the default tier.
    pub tier: Option<String>,
}

impl DB {
    /// List the materialized bottom-level partitions of `cf`, read-only.
    ///
    /// This is how a consumer confirms its partitioner — rule-based or derived —
    /// actually cut the parts it intended: that no bottom part spans two of its
    /// logical partitions, and that the boundaries it expects exist. Without it
    /// a consumer can declare a `PartitionScheme` but has no way to check the
    /// result, which for a correctness-driven partitioner (a time bucket that
    /// must be independently droppable) is the property that actually matters.
    ///
    /// Only **bottom-level** parts are listed, because only bottom compaction
    /// cuts on partition boundaries; keys still in upper levels are not yet
    /// partition-clean and are deliberately excluded. A part that straddles
    /// tiers mid-move is omitted until the move settles, matching what the mover
    /// itself sees. Ordered by partition name for a stable listing.
    #[must_use]
    pub fn list_partitions(&self, cf: &Arc<ColumnFamily>) -> Vec<PartitionInfo> {
        let mut out: Vec<PartitionInfo> = cf
            .bottom_parts()
            .into_iter()
            .map(|p| PartitionInfo {
                partition: p.partition,
                min_key: p.min_key,
                tier: p.tier,
            })
            .collect();
        out.sort_by(|a, b| a.partition.cmp(&b.partition));
        out
    }

    /// Add a partition rule to a **live** column family, carving out a new named
    /// partition of the keyspace (see
    /// [`ColumnFamilyConfig::partition_rules`](crate::ColumnFamilyConfig::partition_rules)).
    ///
    /// **Write-side-only semantics.** The rule affects only *future* bottom-level
    /// compactions: the next compaction that reaches the bottom level cuts its
    /// output files on the new boundary. No existing data is rewritten — bottom
    /// SSTables already on disk keep whatever partition stamp they were cut with
    /// until a later compaction happens to touch them. So a freshly added rule
    /// does not immediately make its partition detachable/tierable; flush +
    /// compact first to materialize a clean part on the boundary.
    ///
    /// The rule is validated with the same check applied at CF creation
    /// ([`ColumnFamilyConfig::validate`](crate::ColumnFamilyConfig::validate)): an
    /// exact-duplicate prefix is rejected with [`OndaError::InvalidArgs`]. Nested
    /// prefixes are legal (longest-prefix-wins). The new rule set is persisted
    /// through [`DbInner::catalog_txn`] like every other catalog mutation, so it
    /// survives reopen; a compaction already in flight finishes on the rules it
    /// snapshotted at its start.
    ///
    /// Concurrent adds are safe: validation and the in-memory append happen under
    /// one lock, so a duplicate racing add is rejected rather than both landing.
    pub fn add_partition_rule(
        &self,
        cf: &Arc<ColumnFamily>,
        rule: crate::config::PartitionRule,
    ) -> Result<()> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        self.inner.poison.check()?;
        // Validate against the live rules, then publish inside the transaction.
        // `cf_lifecycle_mu` spans both halves, so a racing add validates against
        // the set this one is about to install rather than the one before it —
        // which is what the old single-lock validate-and-append gave.
        let _lifecycle = self.inner.cf_lifecycle_mu.lock();
        let candidate = cf.plan_partition_rule_addition(&rule)?;
        let edit =
            crate::manifest_edit::VersionEdit::new(vec![crate::manifest_edit::Op::SetCfConfig {
                name: cf.name().to_string(),
                config: candidate.encode(),
            }]);
        self.inner
            .catalog_txn(edit, |p| cf.append_partition_rule(rule, p))?;
        Ok(())
    }

    /// Remove the partition rule whose prefix exactly equals `prefix` from a live
    /// column family, then persist. Errors with [`OndaError::NotFound`] if no
    /// rule has that exact prefix.
    ///
    /// Symmetric with [`add_partition_rule`](Self::add_partition_rule) and equally
    /// write-side-only: future bottom compactions stop cutting on the boundary,
    /// but bottom parts already stamped with the removed partition keep those
    /// stamps (and stay detachable by name) until a later compaction merges them
    /// back into their neighbors.
    pub fn remove_partition_rule(&self, cf: &Arc<ColumnFamily>, prefix: &[u8]) -> Result<()> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        self.inner.poison.check()?;
        let _lifecycle = self.inner.cf_lifecycle_mu.lock();
        let candidate = cf.plan_partition_rule_removal(prefix)?;
        let edit =
            crate::manifest_edit::VersionEdit::new(vec![crate::manifest_edit::Op::SetCfConfig {
                name: cf.name().to_string(),
                config: candidate.encode(),
            }]);
        self.inner
            .catalog_txn(edit, |p| cf.remove_partition_rule(prefix, p))?;
        Ok(())
    }
}

/// Move `from` to `to`, falling back to copy + delete across filesystems.
/// Give the file at `from` a second name, `to`: a hard link, or a copy where
/// one cannot be made (another device). The caller retires `from`.
fn link_or_copy(from: &str, to: &str) -> Result<()> {
    if std::fs::hard_link(from, to).is_err() {
        std::fs::copy(from, to)?;
    }
    Ok(())
}

/// Copy `from` on `src_storage` to `to` on `storage`, durably committing the
/// destination before the manifest flip references it. For a local tier the
/// [`StorageWriter`](crate::storage::StorageWriter) streams and fsyncs (file +
/// parent dir); for an S3 tier it buffers and single-shot PUTs on finish. The
/// source is read through its own backend in bounded chunks, so a demotion off
/// S3 streams range GETs straight into the local file.
fn copy_to_storage(
    src_storage: &Arc<dyn crate::storage::Storage>,
    from: &str,
    to: &str,
    storage: &Arc<dyn crate::storage::Storage>,
    copied: impl FnOnce() -> Result<()>,
) -> Result<()> {
    use std::io::Write as _;
    let src = src_storage.open_read(from)?;
    let len = src.size()?;
    let mut dst = storage.create(to)?;
    let mut buf = vec![0u8; HASH_CHUNK.min(len.max(1) as usize)];
    let mut off = 0u64;
    while off < len {
        let n = HASH_CHUNK.min((len - off) as usize);
        src.read_exact_at(&mut buf[..n], off)?;
        dst.write_all(&buf[..n])?;
        off += n as u64;
    }
    copied()?;
    dst.finish()?;
    Ok(())
}

/// The reserved name of the implicit default tier (the database directory).
const DEFAULT_TIER_NAME: &str = "ssd";

/// Map a public tier argument to a move target: the reserved `"ssd"` is the
/// default tier (`None`), anything else a named tier.
fn move_target(tier: &str) -> Option<&str> {
    (tier != DEFAULT_TIER_NAME).then_some(tier)
}

fn copy_into_storage(
    from: &Path,
    to: &str,
    storage: &Arc<dyn crate::storage::Storage>,
) -> Result<()> {
    copy_into_writer(from, storage.create(to)?)
}

fn copy_into_writer(from: &Path, mut writer: Box<dyn crate::storage::StorageWriter>) -> Result<()> {
    let mut src = std::fs::File::open(from)?;
    std::io::copy(&mut src, &mut *writer)?;
    writer.finish()
}

fn observe_move(
    observer: Option<&dyn MovePhaseObserver>,
    cf_name: &str,
    partition: &str,
    destination_tier: &str,
    phase: MovePhase,
) -> Result<()> {
    match observer {
        Some(observer) => observer.observe(&MovePhaseEvent {
            cf_name,
            partition,
            destination_tier,
            phase,
        }),
        None => Ok(()),
    }
}

fn observe_committed_move(
    observer: Option<&dyn MovePhaseObserver>,
    cf_name: &str,
    partition: &str,
    destination_tier: &str,
    phase: MovePhase,
) {
    // The manifest already durably names the destination. Returning a hook
    // error now would tell callers the move failed even though retry/recovery
    // must treat it as committed.
    let _ = observe_move(observer, cf_name, partition, destination_tier, phase);
}

fn file_len(path: &str) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

/// Chunk size for [`hash_file`]. Large enough that a remote tier issues few
/// range GETs, small enough that hashing a multi-gigabyte part does not
/// allocate a multi-gigabyte buffer.
const HASH_CHUNK: usize = 1 << 20;

/// Feed `len` bytes of `path` into `hasher`, reading through `storage` so a
/// tier-resident file is hashed where it lives rather than being copied local.
fn hash_file(
    storage: &dyn crate::storage::Storage,
    path: &str,
    len: u64,
    hasher: &mut sha2::Sha256,
) -> Result<()> {
    use sha2::Digest as _;
    let handle = storage.open_read(path)?;
    let mut buf = vec![0u8; HASH_CHUNK.min(len.max(1) as usize)];
    let mut off = 0u64;
    while off < len {
        let n = HASH_CHUNK.min((len - off) as usize);
        let chunk = &mut buf[..n];
        handle.read_exact_at(chunk, off)?;
        hasher.update(&*chunk);
        off += n as u64;
    }
    Ok(())
}

/// SHA-256 over a canonical encoding of a part's tables.
///
/// Length-prefixed, fixed field order, big-endian lengths: two different table
/// lists cannot produce the same byte stream by shifting a boundary, which is
/// the classic way a naive concatenation becomes forgeable. The file **id** is
/// deliberately excluded — it is local to the exporting database, and
/// including it would make the same bytes hash differently on two machines,
/// defeating the entire purpose.
fn part_digest(tables: &[PartTable]) -> [u8; 32] {
    use sha2::Digest as _;
    let mut h = sha2::Sha256::new();
    h.update(b"ondadb/part/v1");
    h.update((tables.len() as u64).to_be_bytes());
    for t in tables {
        h.update(t.content);
        h.update(t.max_seq.to_be_bytes());
        h.update(t.num_entries.to_be_bytes());
        h.update(t.klog_size.to_be_bytes());
        h.update(t.vlog_size.to_be_bytes());
        h.update((t.min_key.len() as u64).to_be_bytes());
        h.update(&t.min_key);
        h.update((t.max_key.len() as u64).to_be_bytes());
        h.update(&t.max_key);
    }
    h.finalize().into()
}

#[cfg(test)]
mod derived_partition_tests {
    //! Structural properties of derived partitioning (A5).
    //!
    //! These live in-crate because they assert on `ColumnFamily::bottom_parts`,
    //! which is crate-private: the properties under test are about how
    //! compaction *cuts* files, which the public API deliberately does not
    //! expose.

    use std::sync::Arc;
    use std::time::Duration;

    use crate::{ColumnFamilyConfig, Options, PartitionFn, PartitionScheme, DB};

    /// Keys are `<name>\0\0<8-byte bucket><rest>`; a partition is one
    /// `(name, bucket)` pair — the shape this feature was asked for.
    #[derive(Debug)]
    struct NameAndBucket;

    impl NameAndBucket {
        fn key(name: &str, bucket: u64, rest: &str) -> Vec<u8> {
            let mut k = Vec::new();
            k.extend_from_slice(name.as_bytes());
            k.extend_from_slice(&[0, 0]);
            k.extend_from_slice(&bucket.to_be_bytes());
            k.extend_from_slice(rest.as_bytes());
            k
        }
    }

    impl PartitionFn for NameAndBucket {
        fn boundary_len(&self, key: &[u8]) -> usize {
            match key.windows(2).position(|w| w == [0, 0]) {
                Some(end) => (end + 2 + 8).min(key.len()),
                None => key.len(),
            }
        }
        fn name(&self, key: &[u8]) -> String {
            key[..self.boundary_len(key)]
                .iter()
                .map(|x| format!("{x:02x}"))
                .collect()
        }
        fn scheme_name(&self) -> &str {
            "test.name-and-bucket.v1"
        }
    }

    fn open(dir: &tempfile::TempDir) -> DB {
        let mut o = Options::new(dir.path().to_str().unwrap());
        o.partition_fns = vec![Arc::new(NameAndBucket)];
        DB::open(o).unwrap()
    }

    fn derived_cfg() -> ColumnFamilyConfig {
        ColumnFamilyConfig {
            partition_scheme: PartitionScheme::Derived(Arc::new(NameAndBucket)),
            l1_file_count_trigger: 1,
            ..ColumnFamilyConfig::default()
        }
    }

    /// Bottom compaction cuts a new file whenever the derived boundary changes.
    #[test]
    fn boundary_changes_cut_parts() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir);
        let cf = db.create_column_family("default", derived_cfg()).unwrap();

        for tenant in ["alpha", "beta", "gamma"] {
            for bucket in [1u64, 2] {
                for i in 0..4u32 {
                    db.put(
                        &cf,
                        &NameAndBucket::key(tenant, bucket, &format!("{i:03}")),
                        b"v",
                        Duration::ZERO,
                    )
                    .unwrap();
                }
            }
        }
        db.flush_memtable(&cf).unwrap();
        db.compact(&cf).unwrap();

        assert_eq!(
            cf.bottom_parts().len(),
            6,
            "each (tenant, bucket) pair is its own part"
        );
    }

    /// Every bottom part is a contiguous key range belonging to one partition.
    ///
    /// This is the property detach/attach, freeze and tiering all rest on: a
    /// part that spanned a boundary would move data belonging to another
    /// partition along with it.
    #[test]
    fn each_part_is_a_contiguous_key_range() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir);
        let cf = db.create_column_family("default", derived_cfg()).unwrap();

        for tenant in ["a", "b", "c"] {
            for bucket in [7u64, 9] {
                for i in 0..6u32 {
                    db.put(
                        &cf,
                        &NameAndBucket::key(tenant, bucket, &format!("{i:03}")),
                        b"v",
                        Duration::ZERO,
                    )
                    .unwrap();
                }
            }
        }
        db.flush_memtable(&cf).unwrap();
        db.compact(&cf).unwrap();

        let f = NameAndBucket;
        let parts = cf.bottom_parts();
        assert_eq!(parts.len(), 6);
        for p in &parts {
            // Check every SSTable in the part, not just the aggregate: a file
            // whose min and max keys resolve to different partitions has
            // spanned a boundary, which is exactly what must not happen.
            for h in cf.bottom_partition_handles(&p.partition) {
                assert_eq!(
                    f.name(&h.meta.min_key),
                    p.partition,
                    "min_key outside its part"
                );
                assert_eq!(
                    f.name(&h.meta.max_key),
                    p.partition,
                    "max_key outside its part — the file spans a boundary"
                );
            }
        }
    }

    /// Partition count is not bounded by the durable rule-vector ceiling.
    ///
    /// This is the whole reason the feature exists: 300 partitions is already
    /// past the 255-entry limit that constrains enumerated rules.
    #[test]
    fn partition_count_is_unbounded() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir);
        let cf = db.create_column_family("default", derived_cfg()).unwrap();

        for t in 0..300u32 {
            db.put(
                &cf,
                &NameAndBucket::key(&format!("t{t:04}"), 1, "x"),
                b"v",
                Duration::ZERO,
            )
            .unwrap();
        }
        db.flush_memtable(&cf).unwrap();
        db.compact(&cf).unwrap();

        assert_eq!(
            cf.bottom_parts().len(),
            300,
            "derived partitioning must not inherit the 255-rule ceiling"
        );
    }

    /// A column family whose scheme could not be resolved refuses to compact
    /// rather than silently cutting on rule boundaries.
    #[test]
    fn an_unresolved_scheme_refuses_to_partition() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cfg = ColumnFamilyConfig {
            partition_scheme: PartitionScheme::Unresolved("test.absent.v1".into()),
            l1_file_count_trigger: 1,
            ..ColumnFamilyConfig::default()
        };
        let cf = db.create_column_family("default", cfg).unwrap();
        db.put(&cf, b"k", b"v", Duration::ZERO).unwrap();
        db.flush_memtable(&cf).unwrap();

        let err = db.compact(&cf).expect_err("must not partition blindly");
        assert!(format!("{err:?}").contains("test.absent.v1"));
    }

    /// A `PartitionFn` that violates the prefix-determined contract: the key
    /// `xy` gets a 2-byte boundary while every other key under the `x` prefix
    /// gets 1, so the boundary `x` is finalized when we cross into `xy` and then
    /// reappears at `xz`. A correct (prefix-determined) partitioner cannot do
    /// this under sorted keys; this one is deliberately wrong.
    #[derive(Debug)]
    struct NonPrefixDetermined;

    impl PartitionFn for NonPrefixDetermined {
        fn boundary_len(&self, key: &[u8]) -> usize {
            if key == b"xy" {
                2
            } else {
                1.min(key.len())
            }
        }
        fn name(&self, key: &[u8]) -> String {
            key[..self.boundary_len(key)]
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect()
        }
        fn scheme_name(&self) -> &str {
            "test.non-prefix-determined.v1"
        }
    }

    /// The debug-only guard (Q2) catches a partitioner that reopens a finalized
    /// boundary — the misimplementation that would silently produce a bottom
    /// SSTable spanning two partitions. Release builds do not pay for this, so
    /// the test only asserts the behaviour under `debug_assertions`.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "not order-compatible")]
    fn a_non_order_compatible_partitioner_is_caught_in_debug() {
        let dir = tempfile::tempdir().unwrap();
        let mut o = Options::new(dir.path().to_str().unwrap());
        o.partition_fns = vec![Arc::new(NonPrefixDetermined)];
        let db = DB::open(o).unwrap();
        let cfg = ColumnFamilyConfig {
            partition_scheme: PartitionScheme::Derived(Arc::new(NonPrefixDetermined)),
            l1_file_count_trigger: 1,
            ..ColumnFamilyConfig::default()
        };
        let cf = db.create_column_family("default", cfg).unwrap();
        // Sorted order is x < xy < xz; xy's odd 2-byte boundary makes `x`
        // reappear at xz.
        for k in [b"x".as_slice(), b"xy".as_slice(), b"xz".as_slice()] {
            db.put(&cf, k, b"v", Duration::ZERO).unwrap();
        }
        db.flush_memtable(&cf).unwrap();
        let _ = db.compact(&cf);
    }
}
