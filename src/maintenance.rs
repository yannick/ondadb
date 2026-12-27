//! Maintenance operations: checkpoint, backup, column-family clone, and stats.
//!

use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use crate::column_family::{ColumnFamily, SstHandle};
use crate::db::DB;
use crate::error::{OndaError, Result};
use crate::manifest::SstMeta;
use crate::storage::Storage;
use crate::util::sync_parent_dir;

fn copy_storage_file(storage: &dyn Storage, src: &str, dst: &Path) -> Result<()> {
    let reader = storage.open_read(src)?;
    let size = reader.size()?;
    let mut file = std::fs::File::create(dst)?;
    let mut offset = 0u64;
    let mut buffer = vec![0u8; 256 << 10];
    while offset < size {
        let len = usize::try_from((size - offset).min(buffer.len() as u64))
            .expect("bounded copy chunk fits usize");
        reader.read_exact_at(&mut buffer[..len], offset)?;
        file.write_all(&buffer[..len])?;
        offset += len as u64;
    }
    file.sync_all()?;
    sync_parent_dir(dst)
}

pub(crate) fn place_storage_file(
    storage: &dyn Storage,
    src: &str,
    dst: &Path,
    prefer_hard_link: bool,
) -> Result<()> {
    match std::fs::remove_file(dst) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if prefer_hard_link && Path::new(src).exists() && std::fs::hard_link(src, dst).is_ok() {
        return sync_parent_dir(dst);
    }
    copy_storage_file(storage, src, dst)
}

/// One file a snapshot copies: its place in the snapshot (`cf-<cf>/<id>.<ext>`)
/// and where its bytes are read from now.
pub(crate) struct SnapshotFile {
    pub(crate) cf: String,
    pub(crate) id: u64,
    pub(crate) ext: &'static str,
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) src: String,
    pub(crate) size: u64,
}

/// See [`DB::plan_snapshot`].
pub(crate) struct SnapshotPlan {
    pub(crate) manifest: crate::manifest::Manifest,
    pub(crate) files: Vec<SnapshotFile>,
    pub(crate) cfs: Vec<Arc<ColumnFamily>>,
    /// The prepared transactions undecided at the cut, which the copy omits.
    pub(crate) omitted_prepares: Vec<[u8; 16]>,
}

/// Options for [`DB::checkpoint_with`] and [`DB::backup_with`].
#[derive(Debug, Clone, Default)]
pub struct CheckpointOptions {
    /// Refuse the copy, with [`OndaError::Busy`], while any prepared
    /// transaction is undecided, instead of proceeding without it.
    ///
    /// A copy holds no prepared state: a prepare's frame lives in a WAL
    /// generation no copy takes. By default the copy proceeds — an undecided
    /// prepare is not a commit, and a copy is a prefix of commit order — and
    /// reports what it left out ([`CheckpointReport::omitted_prepares`]), so
    /// that a participant with prepares always in flight can still be
    /// checkpointed (yoloDB 0.24, decision D-Q1). Set this to have the copy
    /// wait for a quiet moment instead (wavesdb's behaviour).
    pub refuse_undecided_prepares: bool,
}

/// What [`DB::checkpoint_with`] and [`DB::backup_with`] produced.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckpointReport {
    /// The ids of the prepared transactions that were undecided at the cut
    /// and so are not in the copy, sorted. A database opened from the copy
    /// knows none of them; the coordinator re-drives each against it (a
    /// commit becomes an ordinary write there, an abort is nothing to do).
    pub omitted_prepares: Vec<[u8; 16]>,
}

impl SnapshotPlan {
    /// Make the manifest snapshot-only before it is saved into a destination:
    /// a fresh generation, nothing applied, and no `MANIFEST-EDITS` beside it.
    /// It grows a log the first time it is opened writable and mutated.
    /// Copying the source's cursor instead would describe a log the
    /// destination does not have.
    pub(crate) fn finalize_manifest(&mut self) {
        self.manifest.generation = 1;
        self.manifest.applied_through = 0;
        self.manifest.next_edit_id = 1;
    }
}

/// Per-column-family statistics.
#[derive(Debug, Clone, Default)]
pub struct CfStats {
    pub name: String,
    pub num_levels: usize,
    /// `(file_count, bytes)` per level.
    pub levels: Vec<(usize, u64)>,
    pub num_entries: u64,
    pub num_tombstones: u64,
    /// Entries in the active + sealed memtables.
    pub memtable_entries: u64,
    /// `num_entries + memtable_entries` (see `ColumnFamily::approximate_len`).
    pub approximate_len: u64,
    pub flush_count: u64,
    pub compaction_count: u64,
    /// Subset of `compaction_count` that the periodic (age) trigger picked
    /// rather than a capacity trigger — see
    /// [`ColumnFamilyConfig::periodic_compaction_interval`](crate::config::ColumnFamilyConfig::periodic_compaction_interval).
    ///
    /// Zero for every database that leaves the option at its default, and the
    /// number an operator watches to tell idle reclamation from ingest-driven
    /// compaction. Counts completed jobs only: a job that failed leaves its
    /// input's stamp untouched, so the table stays eligible and is retried.
    pub periodic_compactions: u64,
    /// Subset of `compaction_count` picked by the tombstone-density trigger
    /// ([`ColumnFamilyConfig::tombstone_density_trigger`](crate::config::ColumnFamilyConfig::tombstone_density_trigger)).
    /// Completed jobs only; zero while the trigger is off.
    pub tombstone_density_compactions: u64,
    /// Number of manual or background compaction attempts that returned an
    /// error since this column family was opened.
    pub compaction_failures: u64,
    /// Most recently observed compaction error, if any.
    pub last_compaction_error: Option<String>,
    /// Point lookups served by this CF.
    pub point_reads: u64,
    /// SSTable probes skipped by a bloom-filter negative.
    pub bloom_skips: u64,
    /// SSTable probes actually issued.
    pub sst_probes: u64,
    /// Range-delete records (1.2) committed to this family since it was
    /// opened. Zero for every family that never calls `delete_range`.
    pub range_deletes: u64,
    /// Range-tombstone *fragments* across every catalogued table of this
    /// family — the durable cost of the deletes above, after flush and
    /// compaction have merged and clipped them.
    pub range_fragments: u64,
    /// Tables delete-only excise (1.2) has retired since this family was
    /// opened, and the klog+vlog bytes they held.
    ///
    /// Space reclaimed **without reading or rewriting** the data — a table every
    /// one of whose keys a durable range tombstone already deleted is removed by
    /// catalog edit alone. Compare against `compaction_count`: a bulk
    /// `delete_range` whose reclamation shows up here cost no read or write
    /// amplification at all, where the same delete expressed as point tombstones
    /// would have been paid for in full by compaction.
    pub excised_tables: u64,
    /// Bytes those tables held (`klog_size + vlog_size`).
    pub excised_bytes: u64,
    /// Markers the database-wide committed-span index currently holds.
    ///
    /// A database-wide number reported per family because that is where an
    /// operator looks: it grows with commit rate while a long-lived snapshot
    /// holds the prune floor down, and range commits wait when it reaches
    /// [`Options::span_index_capacity`](crate::config::Options::span_index_capacity).
    pub span_markers: usize,
    /// Bytes by which the levels exceed their capacities — the backlog
    /// compaction still owes. Writers pace against this once it passes
    /// `soft_pending_compaction_bytes` and block at
    /// `hard_pending_compaction_bytes`, so a value pinned near the hard limit
    /// means ingest is outrunning compaction.
    pub compaction_debt: u64,
    /// Spans the most recent **bounded** compaction job on this family ran
    /// (0.8). `1` means it ran as one merge — the default, and what a family
    /// excluded from spanning always reports. The single-span job classes
    /// ([`DB::compact`](crate::DB::compact)'s whole-level sweep, FIFO eviction)
    /// leave it alone rather than overwriting what the bounded jobs did.
    /// See [`Options::max_subcompactions`](crate::Options::max_subcompactions).
    pub span_count: u64,
    /// `max_span_bytes - min_span_bytes` for that job: how unevenly the
    /// boundary planner divided the work. Near zero is the goal; a large value
    /// on a multi-span job means the span boundaries did not track the input
    /// bytes, and the job took as long as its widest span.
    pub span_imbalance_bytes: u64,
}

/// Database-wide statistics.
#[derive(Debug, Clone, Default)]
pub struct DbStats {
    /// Range spans and estimated owned bytes in active/sealed memtables (unified counted once).
    pub range_memtable_spans: u64,
    pub range_memtable_bytes: u64,
    /// Resident memtable fragment snapshots, excluding allocator headers.
    /// SST-reader fragments and transaction overlays are not included.
    pub range_fragment_cache_bytes: u64,
    /// Memtable snapshots retained by readers after mutation or retirement.
    pub range_fragment_retained_bytes: u64,
    /// Builds/hits for currently live memtable sets; these reset as sets retire.
    pub range_fragment_cache_builds: u64,
    pub range_fragment_cache_hits: u64,
    pub num_column_families: usize,
    pub total_sstables: usize,
    pub total_bytes: u64,
    /// Klog data-block cache hits/misses. Vlog values share the same cache but
    /// are counted separately, so these keep meaning what they always did.
    pub block_cache_hits: u64,
    pub block_cache_misses: u64,
    /// Decoded vlog values served from the block cache
    /// (`max_cached_vlog_value_bytes`; always 0 when no family enables it).
    pub vlog_cache_hits: u64,
    pub vlog_cache_misses: u64,
    /// Bytes of the block cache currently held by decoded vlog values — the
    /// capacity vlog admission is taking from klog data blocks.
    pub vlog_cache_bytes: i64,
    /// How many deletion pauses are currently held (nesting depth; `0` = not
    /// paused). Checkpoint, backup, object-store checkpoints, the part mover
    /// and demotion each hold one for their duration, during which obsolete
    /// SSTable unlinks are queued instead of performed (wavesdb
    /// `DeletionsPaused`, reported here as a count rather than a flag).
    pub deletions_paused: u32,
    /// Obsolete files queued behind the pause, unlinked when the last pause is
    /// released. A number that climbs while `deletions_paused > 0` is the
    /// expected shape of a long backup on a write-heavy database, not a leak.
    pub deletions_queued: usize,
    /// Entries (either domain) the block cache evicted to stay under
    /// capacity. With background admission off (the default,
    /// [`Options::admit_background_scan_blocks`](crate::Options::admit_background_scan_blocks))
    /// only foreground reads insert, so compaction cannot drive this up.
    pub block_cache_evictions: u64,
    /// Bytes the block cache currently holds, both domains.
    pub block_cache_bytes: i64,
    /// Managed sequence mode (`Options::managed_mode`), counted since this
    /// open; all 0 on a database that allocates its own sequences. Commits
    /// admitted through `Txn::commit_at`, including ones that wrote nothing.
    pub managed_commits: u64,
    /// `commit_at` calls refused: a sequence out of order, or a conflict.
    /// Neither consumed its sequence.
    pub managed_rejected: u64,
    /// Reads asked for a sequence that is not visible yet.
    pub managed_reads_rejected: u64,
    /// Reads asked for a sequence below the discard floor.
    pub managed_history_discarded: u64,
    /// Times `DB::set_discard_seq` raised the floor.
    pub managed_discard_advances: u64,
    /// Requests SSTable opens issued for their metadata since this open,
    /// including size requests (stat or `HEAD`); see
    /// [`Options::table_open_tail_bytes`](crate::Options::table_open_tail_bytes).
    pub table_open_requests: u64,
    /// Bytes SSTable opens read for their metadata.
    pub table_open_bytes: u64,
    /// Bytes of SSTable opens' tail buffers no open-time block used.
    pub table_open_overread_bytes: u64,
}

impl ColumnFamily {
    /// Snapshot statistics for this column family.
    pub fn stats(&self) -> CfStats {
        let levels = self.level_summary();
        let (entries, tombs) = self.entry_counts();
        let (excised_tables, excised_bytes) = self.excised();
        CfStats {
            name: self.name().to_string(),
            num_levels: levels.len(),
            num_entries: entries,
            num_tombstones: tombs,
            memtable_entries: self.memtable_entries(),
            approximate_len: entries + self.memtable_entries(),
            flush_count: self.flush_count.load(std::sync::atomic::Ordering::Relaxed),
            compaction_count: self
                .compaction_count
                .load(std::sync::atomic::Ordering::Relaxed),
            periodic_compactions: self
                .periodic_compactions
                .load(std::sync::atomic::Ordering::Relaxed),
            tombstone_density_compactions: self
                .tombstone_density_compactions
                .load(std::sync::atomic::Ordering::Relaxed),
            compaction_failures: self
                .compaction_failures
                .load(std::sync::atomic::Ordering::Relaxed),
            last_compaction_error: self.last_compaction_error.lock().clone(),
            point_reads: self.point_reads.load(std::sync::atomic::Ordering::Relaxed),
            bloom_skips: self.bloom_skips.load(std::sync::atomic::Ordering::Relaxed),
            sst_probes: self.sst_probes.load(std::sync::atomic::Ordering::Relaxed),
            range_deletes: self.range_deletes(),
            range_fragments: self
                .table_metadata()
                .iter()
                .flatten()
                .map(|m| m.range_count)
                .sum(),
            excised_tables,
            excised_bytes,
            span_markers: self.span_marker_count(),
            compaction_debt: self
                .compaction_debt
                .load(std::sync::atomic::Ordering::Relaxed),
            span_count: self.span_count.load(std::sync::atomic::Ordering::Relaxed),
            span_imbalance_bytes: self
                .span_imbalance_bytes
                .load(std::sync::atomic::Ordering::Relaxed),
            levels,
        }
    }
}

impl DB {
    /// Database-wide statistics.
    pub fn stats(&self) -> DbStats {
        let cfs: Vec<Arc<ColumnFamily>> = self.inner.cfs.read().values().cloned().collect();
        let mut total_sstables = 0;
        let mut total_bytes = 0;
        for cf in &cfs {
            for (count, bytes) in cf.level_summary() {
                total_sstables += count;
                total_bytes += bytes;
            }
        }
        let bc = self.inner.ctx.bc.stats();
        let mut ranges = crate::range_tombstone::RangeCacheStats::default();
        for cf in &cfs {
            ranges += cf.range_cache_stats();
        }
        if let Some(u) = &self.inner.unified {
            ranges += u.range_cache_stats();
        }
        let (cache_bytes, retained_bytes) = self.inner.ctx.range_fragment_registry.stats();
        let (deletions_paused, deletions_queued) = self.inner.deletion_pause_state();
        let (managed, relaxed) = (&self.inner.managed, std::sync::atomic::Ordering::Relaxed);
        let (table_open_requests, table_open_bytes, table_open_overread_bytes) =
            self.inner.ctx.table_open.snapshot();
        DbStats {
            range_memtable_spans: ranges.spans,
            range_memtable_bytes: ranges.span_bytes,
            range_fragment_cache_bytes: cache_bytes,
            range_fragment_retained_bytes: retained_bytes,
            range_fragment_cache_builds: ranges.builds,
            range_fragment_cache_hits: ranges.hits,
            num_column_families: cfs.len(),
            total_sstables,
            total_bytes,
            block_cache_hits: bc.hits,
            block_cache_misses: bc.misses,
            vlog_cache_hits: bc.vlog_hits,
            vlog_cache_misses: bc.vlog_misses,
            vlog_cache_bytes: bc.vlog_bytes,
            deletions_paused,
            deletions_queued,
            block_cache_evictions: bc.evictions,
            block_cache_bytes: bc.bytes,
            managed_commits: managed.commits.load(relaxed),
            managed_rejected: managed.rejected.load(relaxed),
            managed_reads_rejected: managed.reads_rejected.load(relaxed),
            managed_history_discarded: managed.history_discarded.load(relaxed),
            managed_discard_advances: managed.discard_advances.load(relaxed),
            table_open_requests,
            table_open_bytes,
            table_open_overread_bytes,
        }
    }

    /// Create a checkpoint: a directory of hard-linked SSTables plus a copy of
    /// the manifest, openable as a database of its own.
    ///
    /// The checkpoint is the source at **one instant**: the commits it holds
    /// are a prefix of commit order across every column family, so a commit is
    /// never in it without the commits made before it, whichever families
    /// they wrote. A commit that returned before the call is in it; one that
    /// started after the call returned is not. No WAL is copied: every
    /// memtable is sealed at that instant and flushed, and commits wait only
    /// for the seal (see `docs/concurrency-and-safety.md` § Checkpoint cut).
    /// Creating, dropping and clearing a column family, and enabling a format
    /// capability, wait for those flushes. Dropping or clearing a family or
    /// detaching a part while the files are copied does not disturb the copy:
    /// it holds them as they were at that instant.
    ///
    /// A database that has fail-stopped refuses with
    /// [`OndaError::Poisoned`]: its memtables can no longer be flushed.
    ///
    /// Prepared transactions undecided at the cut are not in the copy; use
    /// [`checkpoint_with`](Self::checkpoint_with) to learn which, or to refuse
    /// instead. The copy's catalog carries no instance nonce (0.24): a
    /// database opened from it mints its own before it publishes to a shared
    /// tier, rather than colliding with its source's objects there.
    pub fn checkpoint(&self, dir: impl AsRef<Path>) -> Result<()> {
        self.snapshot_to(dir.as_ref(), true, &CheckpointOptions::default())
            .map(|_| ())
    }

    /// [`checkpoint`](Self::checkpoint) with [`CheckpointOptions`], reporting
    /// the prepared transactions the copy omits.
    pub fn checkpoint_with(
        &self,
        dir: impl AsRef<Path>,
        opts: &CheckpointOptions,
    ) -> Result<CheckpointReport> {
        self.snapshot_to(dir.as_ref(), true, opts)
    }

    /// Like [`checkpoint`](Self::checkpoint) but copies file bytes instead of
    /// hard-linking, producing a standalone backup. The same one instant of
    /// the source: the cut is taken first, the bytes are copied afterwards.
    pub fn backup(&self, dir: impl AsRef<Path>) -> Result<()> {
        self.snapshot_to(dir.as_ref(), false, &CheckpointOptions::default())
            .map(|_| ())
    }

    /// [`backup`](Self::backup) with [`CheckpointOptions`], reporting the
    /// prepared transactions the copy omits.
    pub fn backup_with(
        &self,
        dir: impl AsRef<Path>,
        opts: &CheckpointOptions,
    ) -> Result<CheckpointReport> {
        self.snapshot_to(dir.as_ref(), false, opts)
    }

    fn snapshot_to(
        &self,
        dir: &Path,
        hard_link: bool,
        opts: &CheckpointOptions,
    ) -> Result<CheckpointReport> {
        // Pause obsolete-file deletion so a concurrent compaction cannot unlink an
        // SSTable that the snapshot's manifest still references. Held until return.
        let _pause = self.inner.pause_deletions();
        let mut plan = self.plan_snapshot(opts.refuse_undecided_prepares)?;
        #[cfg(debug_assertions)]
        for cf in &plan.cfs {
            crate::db::cf_park::park_if_armed(cf, crate::db::cf_park::Point::SnapshotBeforeCopy);
        }

        std::fs::create_dir_all(dir)?;
        for cfm in &plan.manifest.cfs {
            std::fs::create_dir_all(dir.join(crate::format::cf_dir_name(&cfm.name)))?;
        }
        for f in &plan.files {
            let dst = dir.join(crate::format::cf_dir_name(&f.cf)).join(format!("{}.{}", f.id, f.ext));
            place_storage_file(f.storage.as_ref(), &f.src, &dst, hard_link)?;
        }
        if self.inner.opts.read_only {
            self.write_sealed_memtables(dir, &plan.cfs, &mut plan.manifest)?;
        }
        plan.finalize_manifest();
        plan.manifest.save(dir.join("MANIFEST"))?;
        Ok(CheckpointReport {
            omitted_prepares: plan.omitted_prepares,
        })
    }

    /// Everything a snapshot copies, gathered under the caller's
    /// `pause_deletions` guard (which must outlive every use of the plan: it is
    /// what keeps the listed source files on disk).
    ///
    /// The copy is **one instant of the source**: the commits it holds are a
    /// prefix of commit order across every family, never one family as of now
    /// and another as of a moment ago. `DbInner::cut_for_snapshot` seals every
    /// memtable inside one `commit_mu` critical section and captures the
    /// catalog there; this then waits, with no commit excluded, for exactly
    /// those memtables to flush and adds the tables they published. What the
    /// live catalog gains meanwhile — a later memtable's table, an ingestion,
    /// a compaction's output — is not in the copy; with deletions paused every
    /// file the cut names is still on disk whatever compaction retired since.
    /// `cf_lifecycle_mu` is held throughout, so no family is created, dropped
    /// or cleared between the cut and the last of its flushes, and so is the
    /// capability word (`DbInner::hold_capabilities`): a flush of the cut
    /// never writes a table using a capability the copy does not declare.
    ///
    /// A read-only source has no writer to cut against: its replayed memtables
    /// are only sealed here, and the caller writes them with
    /// `write_sealed_memtables`.
    ///
    /// The returned manifest already names every table at its
    /// snapshot-relative place (tier and object cleared), and `files` lists
    /// each `.klog` / non-empty `.vlog` with the backend and path it is read
    /// from — so a local checkpoint and an object-store checkpoint copy the
    /// exact same set.
    ///
    /// The copy's catalog never carries the source's instance nonce (yoloDB
    /// 0.24, spec § Q.3): a restored copy that kept it would publish to a
    /// shared tier under the same `<cfdir>/<nonce>-<id>` stems as its source,
    /// with ids counting up from the same point, and the two would overwrite
    /// each other's objects — the collision the nonce exists to prevent. An
    /// open of the copy mints its own when it declares a shared tier.
    ///
    /// `refuse_undecided_prepares` turns the omitted-prepare report into a
    /// refusal ([`OndaError::Busy`]): checked before anything is sealed, and
    /// again at the cut, where the set is exact.
    pub(crate) fn plan_snapshot(&self, refuse_undecided_prepares: bool) -> Result<SnapshotPlan> {
        let refuse = |ids: &[[u8; 16]]| -> Result<()> {
            if refuse_undecided_prepares && !ids.is_empty() {
                return Err(OndaError::Busy(format!(
                    "snapshot refused: {} prepared transaction(s) are undecided and a copy \
                     cannot carry them (CheckpointOptions::refuse_undecided_prepares); resolve \
                     them, or list them with DB::list_prepared",
                    ids.len()
                )));
            }
            Ok(())
        };
        let undecided_now = || -> Vec<[u8; 16]> { self.list_prepared().into_iter().map(|p| p.id).collect() };
        refuse(&undecided_now())?;
        let (mut manifest, cfs, mut omitted_prepares) = if self.inner.opts.read_only {
            let cfs: Vec<Arc<ColumnFamily>> = self.inner.cfs.read().values().cloned().collect();
            for cf in &cfs {
                cf.rotate_memtable(true)?;
            }
            // The unified store's replayed data as well, so that
            // `write_sealed_memtables` sees all of it.
            if let Some(u) = &self.inner.unified {
                u.rotate(true)?;
            }
            // `recover_catalog`, not `Manifest::load`: with 2.2's edit log the
            // snapshot on disk is only the whole catalog once the log has been
            // replayed into it, and a read-only source cannot force a
            // compaction — loading the bare snapshot would silently drop every
            // edit since the last one, which is what would make the
            // "read-only-capable backup" claim false.
            (
                crate::manifest_edit::recover_catalog(&self.inner.dir)?,
                cfs,
                // Nothing decides a prepare on a read-only handle.
                undecided_now(),
            )
        } else {
            let _lifecycle = self.inner.cf_lifecycle_mu.lock();
            // The cut's flushes write under the capability word its catalog
            // declares, so the word may not move until they are in.
            let _capabilities = self.inner.hold_capabilities();
            let cut = self.inner.cut_for_snapshot()?;
            // Before waiting on the cut's flushes: a refusal costs nothing
            // but the seals.
            refuse(&cut.undecided_prepares)?;
            let manifest =
                self.add_cut_flushes(cut.manifest, &cut.pending, cut.seq, cut.managed_commit)?;
            (manifest, cut.cfs, cut.undecided_prepares)
        };
        omitted_prepares.sort_unstable();
        manifest.instance_nonce = None;
        let mut files = Vec::new();
        for cfm in &mut manifest.cfs {
            let source_cf = cfs
                .iter()
                .find(|cf| cf.name() == cfm.name)
                .ok_or(OndaError::NotFound)?;
            for sst in &mut cfm.sstables {
                let storage = source_cf.tiers().storage_for(sst.tier.as_deref());
                let src_klog = source_cf.klog_path_for(sst);
                for (ext, src, size) in [
                    ("klog", src_klog.clone(), sst.klog_size),
                    ("vlog", crate::sst::vlog_path_for(&src_klog), sst.vlog_size),
                ] {
                    if ext == "vlog" && size == 0 {
                        continue;
                    }
                    files.push(SnapshotFile {
                        cf: cfm.name.clone(),
                        id: sst.id,
                        ext,
                        storage: storage.clone(),
                        src,
                        size,
                    });
                }
                sst.tier = None;
                sst.object = None;
            }
        }
        Ok(SnapshotPlan {
            manifest,
            files,
            cfs,
            omitted_prepares,
        })
    }

    /// Wait for the memtables a cut sealed and add the tables they flushed to
    /// to its catalog: the second half of `DbInner::cut_for_snapshot`.
    ///
    /// Each flush's tables are replayed as the `AddTable` ops its own catalog
    /// transaction appended, oldest memtable first, so every family's L0 ends
    /// in the order the source's had with nothing else published in between.
    /// None of them is in `manifest` yet: the cut left out every memtable
    /// whose flush had published.
    ///
    /// Fails rather than copy short: on a fail-stopped database, on a flush
    /// that ended without publishing, and when the workers stop under it.
    fn add_cut_flushes(
        &self,
        manifest: crate::manifest::Manifest,
        pending: &[Arc<crate::column_family::FlushSlot>],
        cut_seq: u64,
        managed_commit: Option<u64>,
    ) -> Result<crate::manifest::Manifest> {
        let mut edit = crate::manifest_edit::VersionEdit::default();
        for slot in pending {
            let tables = loop {
                match slot.outcome() {
                    Some(Some(tables)) => break tables,
                    Some(None) => {
                        // The usual reason is a fail-stop, and its message is
                        // the useful one.
                        self.inner.poison.check()?;
                        return Err(OndaError::Busy(
                            "snapshot: a memtable sealed for it was not flushed (its family \
                             was dropped, or the database is closing); nothing was copied"
                                .into(),
                        ));
                    }
                    None => {}
                }
                self.inner.poison.check()?;
                if self.inner.workers_stopped() && slot.outcome().is_none() {
                    return Err(OndaError::Busy(
                        "snapshot: the database closed before the memtables sealed for it \
                         were flushed; nothing was copied"
                            .into(),
                    ));
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            };
            for (cf, meta) in tables {
                edit.push(crate::manifest_edit::Op::AddTable {
                    cf: cf.clone(),
                    meta: meta.clone(),
                });
            }
        }
        // Checked once more with every flush in: in the pre-2.2 catalog path a
        // flush publishes before its manifest rewrite, and one whose rewrite
        // then failed has fail-stopped the database with its slot filled.
        self.inner.poison.check()?;
        // The cut's own sequence, not the one the snapshot was persisted with a
        // moment later: commits made since are not in the copy. For a managed
        // database that is its last commit that succeeded — the visible
        // sequence may be the skipped sequence of a commit that failed, which
        // no catalog names.
        let mut global_seq = managed_commit.unwrap_or(cut_seq);
        let mut next_file_id = manifest.next_file_id;
        let mut replayer = crate::manifest_edit::CatalogReplayer::new(manifest);
        replayer.apply(&edit)?;
        let mut manifest = replayer.finish();
        // As recovery reconciles them (rule r7): both dominate everything the
        // catalog names, a table's range tombstones included (`top_seq`). A
        // flush takes its file id when it runs, which is after the cut.
        for sst in manifest.cfs.iter().flat_map(|cfm| &cfm.sstables) {
            global_seq = global_seq.max(sst.top_seq());
            next_file_id = next_file_id.max(sst.id + 1);
        }
        manifest.global_seq = global_seq;
        manifest.next_file_id = next_file_id;
        if let Some(commit) = managed_commit {
            // The copy's tables hold every commit up to the cut's, synced, so
            // the copy names exactly that one. Its floor was staged under
            // `manifest_mu` before the cut took it, at or below a commit that
            // was durable then, so it is at or below this.
            debug_assert!(manifest.discard_seq <= commit);
            manifest.last_managed_commit = commit;
        }
        Ok(manifest)
    }

    /// Carry a read-only database's memtable data into a snapshot.
    ///
    /// A read-only open replays the WAL into memtables but runs no flush
    /// worker, so `flush_memtable` above only sealed that data — no table was
    /// written and the catalog does not know it. The snapshot has no WAL, so
    /// copying the catalog alone would silently drop every write that was only
    /// in the WAL. Instead each sealed memtable is written, **into the
    /// destination only**, as the L0 table a flush would have produced, and
    /// added to the destination catalog as the newest L0 entry of its family.
    /// The source directory is never written.
    ///
    /// The tables use the same writer and capability gates as a flush, so the
    /// destination needs nothing the source catalog did not already declare;
    /// ids come from this handle's counter, which starts above every id the
    /// source catalog holds, and `global_seq`/`next_file_id` are raised to
    /// cover what was written.
    pub(crate) fn write_sealed_memtables(
        &self,
        dir: &Path,
        cfs: &[Arc<ColumnFamily>],
        manifest: &mut crate::manifest::Manifest,
    ) -> Result<()> {
        // Per family, the new tables oldest first; prepended in reverse so the
        // catalog's L0 stays newest first.
        let mut added: Vec<(String, Vec<SstMeta>)> = Vec::new();
        let mut write = |cf: &ColumnFamily,
                         entries: &[crate::memtable::Entry],
                         fragments: Vec<crate::range_tombstone::Fragment>|
         -> Result<()> {
            let id = self.inner.next_file_id();
            let klog = dir
                .join(crate::format::cf_dir_name(cf.name()))
                .join(format!("{id}.klog"));
            let klog = klog.to_str().ok_or_else(|| {
                OndaError::InvalidArgs(format!("snapshot path {klog:?} is not UTF-8"))
            })?;
            if let Some(meta) = cf.write_detached_l0(klog, entries, fragments, id)? {
                match added.iter_mut().find(|(name, _)| name == cf.name()) {
                    Some((_, metas)) => metas.push(meta),
                    None => added.push((cf.name().to_string(), vec![meta])),
                }
            }
            Ok(())
        };
        // Per-family memtables hold data older than the unified store's (a
        // family only has them before a migration to the unified layout).
        for cf in cfs {
            for (entries, fragments) in cf.sealed_contents() {
                write(cf, &entries, fragments)?;
            }
        }
        if let Some(u) = &self.inner.unified {
            for imm in u.sealed() {
                let mut ranges = crate::unified::split_ranges_by_cf(&imm);
                let mut slices = crate::unified::split_by_cf(&imm);
                for (cf_id, _) in &ranges {
                    if !slices.iter().any(|(id, _)| id == cf_id) {
                        slices.push((*cf_id, Vec::new()));
                    }
                }
                for (cf_id, mut entries) in slices {
                    let Some(cf) = cfs.iter().find(|cf| cf.id() == cf_id) else {
                        continue;
                    };
                    let fragments = ranges
                        .iter_mut()
                        .find(|(id, _)| *id == cf_id)
                        .map(|(_, f)| std::mem::take(f))
                        .unwrap_or_default();
                    cf.sort_internal(&mut entries);
                    write(cf, &entries, fragments)?;
                }
            }
        }
        for (name, metas) in added {
            let cfm = manifest
                .cfs
                .iter_mut()
                .find(|cfm| cfm.name == name)
                .ok_or(OndaError::NotFound)?;
            for meta in metas {
                manifest.global_seq = manifest.global_seq.max(meta.top_seq());
                manifest.next_file_id = manifest.next_file_id.max(meta.id + 1);
                cfm.sstables.insert(0, meta);
            }
        }
        Ok(())
    }

    /// Clone a column family: create `dst` sharing `src`'s current SSTables via
    /// hard links.  Future writes to either are independent.
    pub fn clone_column_family(&self, src: &str, dst: &str) -> Result<Arc<ColumnFamily>> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        let src_cf = self.get_column_family(src).ok_or(OndaError::NotFound)?;
        self.flush_memtable(&src_cf)?;

        // Keep src's SSTables from being compacted away while we hard-link them.
        let _pause = self.inner.pause_deletions();

        // The destination family is created *and* populated by ONE edit
        // (`CreateCF` + `AddTable` x N), so it never exists on disk as an empty
        // catalog entry a crash could strand. That rules out routing through
        // `create_column_family`, which is a transaction of its own.
        let _lifecycle = self.inner.cf_lifecycle_mu.lock();
        if self.inner.cfs.read().contains_key(dst) {
            return Err(OndaError::Exists(dst.into()));
        }
        let config = src_cf.effective_config();
        let comparator =
            crate::db::comparator_for(&self.inner.opts, dst, &config.comparator_name)?;
        let dst_cf = crate::column_family::ColumnFamily::create(
            self.inner.ctx.clone(),
            dst.to_string(),
            self.inner.cf_dir(dst),
            config,
            comparator,
            self.inner.choose_unified_id(dst, &[]),
        )?;

        // Hard-link each src SSTable into dst under a fresh id.
        let src_metas: Vec<SstMeta> = src_cf.snapshot_ssts();
        let mut by_level: Vec<Vec<Arc<SstHandle>>> = Vec::new();
        let mut linked: Vec<std::path::PathBuf> = Vec::new();
        let mut new_metas: Vec<SstMeta> = Vec::new();
        let staging = (|| -> Result<()> {
            for meta in src_metas {
                let new_id = self.inner.next_file_id();
                let storage = src_cf.tiers().storage_for(meta.tier.as_deref());
                let src_klog = src_cf.klog_path_for(&meta);
                for (ext, source, size) in [
                    ("klog", src_klog.clone(), meta.klog_size),
                    ("vlog", crate::sst::vlog_path_for(&src_klog), meta.vlog_size),
                ] {
                    if ext == "vlog" && size == 0 {
                        continue;
                    }
                    let destination =
                        std::path::PathBuf::from(format!("{}/{new_id}.{ext}", dst_cf.dir()));
                    place_storage_file(storage.as_ref(), &source, &destination, true)?;
                    linked.push(destination);
                }
                let level = meta.level as usize;
                let mut new_meta = meta;
                new_meta.id = new_id;
                new_meta.tier = None;
                new_meta.object = None;
                while by_level.len() <= level {
                    by_level.push(Vec::new());
                }
                by_level[level].push(dst_cf.open_sst(new_meta.clone())?);
                new_metas.push(new_meta);
            }
            Ok(())
        })();
        if let Err(e) = staging {
            for path in &linked {
                let _ = std::fs::remove_file(path);
            }
            return Err(e);
        }
        if by_level.is_empty() {
            by_level.push(Vec::new());
        }
        let mut ops = vec![crate::manifest_edit::Op::CreateCf {
            name: dst.to_string(),
            config: dst_cf.effective_config().encode(),
        }];
        ops.extend(crate::db::unified_id_op(dst, dst_cf.id()));
        for meta in new_metas {
            ops.push(crate::manifest_edit::Op::AddTable {
                cf: dst.to_string(),
                meta,
            });
        }
        let published = dst_cf.clone();
        if let Err(e) = self
            .inner
            .catalog_txn(crate::manifest_edit::VersionEdit::new(ops), |p| {
                self.inner.register_cf(&published, p);
                published.install_levels(by_level, p);
            })
        {
            // Nothing was published; the hard links this call made are the only
            // trace, and they go.
            for path in &linked {
                let _ = std::fs::remove_file(path);
            }
            return Err(e);
        }
        Ok(dst_cf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ColumnFamilyConfig;
    use crate::Options;
    use std::time::Duration;

    /// `deletions_paused` is the nesting depth and `deletions_queued` the
    /// obsolete files held behind it; both drain when the last pause goes.
    #[test]
    fn deletion_pause_is_observable() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("c", ColumnFamilyConfig::default())
            .unwrap();
        for v in [b"1", b"2"] {
            db.put(&cf, b"k", v, Duration::ZERO).unwrap();
            db.flush_memtable(&cf).unwrap();
        }
        let s = db.stats();
        assert_eq!((s.deletions_paused, s.deletions_queued), (0, 0));

        let outer = db.inner.pause_deletions();
        let inner = db.inner.pause_deletions();
        db.compact(&cf).unwrap();
        let s = db.stats();
        assert_eq!(s.deletions_paused, 2);
        assert!(s.deletions_queued >= 2, "compaction inputs were not queued: {s:?}");

        drop(inner);
        let s = db.stats();
        assert_eq!(s.deletions_paused, 1);
        assert!(s.deletions_queued >= 2, "an inner release must not drain");

        drop(outer);
        let s = db.stats();
        assert_eq!((s.deletions_paused, s.deletions_queued), (0, 0));
        db.close().unwrap();
    }
}
