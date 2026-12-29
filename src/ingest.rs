//! Bulk ingestion: stream pre-sorted entries directly into L0 SSTables,
//! bypassing the WAL and memtable.
//!
//! The fast path for loading large sorted datasets (migrations, restores,
//! bench fills): no WAL write amplification, no memtable churn, no flush.
//! Entries must arrive in strictly ascending key order (per the CF's
//! comparator); files roll at the CF's `write_buffer_size`.
//!
//! Durability and visibility:
//! - Nothing is visible until [`Ingestion::finish`] installs every finished
//!   SSTable atomically and persists the manifest. On `Ok`, the ingested data
//!   is durable (each SSTable is fsynced by `Writer::finish` before the
//!   manifest references it — the same ordering the flush path uses).
//! - All entries share one commit sequence, reserved (and published) at
//!   `start_ingestion`. A snapshot taken *during* the ingestion therefore has
//!   a read sequence past it and will see the data once installed — the same
//!   visibility quirk fjall's ingestion has. Take snapshots before or after.
//! - Position therefore does not order sequences: the tables land at the top
//!   of L0, above writes committed during the load (newer) and below a
//!   memtable holding writes committed before it (older). Reads compare
//!   sequences; compaction asks the sources above its inputs before dropping
//!   anything at the bottom, and the ingestion pins the retention floor below
//!   its sequence while it loads (`docs/concurrency-and-safety.md` § Versions
//!   above a compaction's inputs).
//! - Dropping an `Ingestion` without `finish` aborts: the partially written
//!   files are deleted (they were never referenced by the manifest).

use std::sync::Arc;
use std::time::Duration;

use crate::column_family::{ColumnFamily, SstHandle};
use crate::db::{DbInner, DB};
use crate::error::{OndaError, Result};
use crate::sst::Writer;
use crate::util::now_nanos;

/// Streaming bulk loader for one column family. Create with
/// [`DB::start_ingestion`].
#[derive(Debug)]
pub struct Ingestion {
    db: Arc<DbInner>,
    cf: Arc<ColumnFamily>,
    seq: u64,
    /// The snapshot pin `start_ingestion` took below `seq`, released on drop
    /// (after `finish` installed the tables, or on abort).
    pin: Option<u64>,
    writer: Option<(Writer, u64)>, // (writer, file_id)
    /// Finished-but-not-installed tables, installed together in `finish`.
    done: Vec<Arc<SstHandle>>,
    /// klog paths of every file written so far, for abort cleanup.
    pending_files: Vec<String>,
    last_key: Option<Vec<u8>>,
    written: u64,
    cur_bytes: u64,
    roll_bytes: u64,
    finished: bool,
}

impl DB {
    /// Begin a bulk ingestion into `cf`. See the [`ingest`](crate::ingest) module
    /// docs for ordering, durability, and snapshot-visibility semantics.
    pub fn start_ingestion(&self, cf: &Arc<ColumnFamily>) -> Result<Ingestion> {
        if self.inner.opts.read_only {
            return Err(OndaError::ReadOnly("database is read-only".into()));
        }
        self.inner.poison.check()?;
        self.inner.refuse_if_managed(
            "DB::start_ingestion",
            "write through a transaction and Txn::commit_at",
        )?;
        // Pin the retention floor below the sequence about to be reserved, for
        // as long as the load runs. Everything committed from here on is newer
        // than the ingested versions, and a compaction that ran before they
        // land could otherwise drop such a write at the bottom — a delete, or
        // an operand folded onto no base — that must still hide or stack on
        // what arrives at `finish`. Pinned first, so no compaction can read a
        // floor at or above the reserved sequence before the pin exists.
        let pin = self.inner.acquire_visible_snapshot();
        // One commit sequence for the whole ingestion, published immediately so
        // the gap-free visibility cursor never stalls behind a long load.
        let seq = self.inner.reserve_seq(1);
        self.inner.publish_range(seq, seq + 1);
        Ok(Ingestion {
            db: self.inner.clone(),
            cf: cf.clone(),
            seq,
            pin: Some(pin),
            writer: None,
            done: Vec::new(),
            pending_files: Vec::new(),
            last_key: None,
            written: 0,
            cur_bytes: 0,
            roll_bytes: (cf.opts.write_buffer_size as u64).max(1 << 20),
            finished: false,
        })
    }
}

impl Ingestion {
    /// Append one key/value. Keys must be strictly ascending in the CF's
    /// comparator order. `ttl` of zero means no expiry.
    pub fn write(&mut self, key: &[u8], value: &[u8], ttl: Duration) -> Result<()> {
        self.add(key, value, ttl, false)
    }

    /// Append a tombstone, shadowing any older version of `key` already in the
    /// tree. Same ordering rule as [`write`](Self::write).
    pub fn write_tombstone(&mut self, key: &[u8]) -> Result<()> {
        self.add(key, &[], Duration::ZERO, true)
    }

    fn add(&mut self, key: &[u8], value: &[u8], ttl: Duration, tombstone: bool) -> Result<()> {
        // Ingest output is L0, exactly like a flush — and it is written on the
        // caller's thread. The guard belongs here as well as in `finish`,
        // because the writer flushes full blocks and vlog frames from `add`:
        // most of a bulk load's bytes leave the device before `finish` is ever
        // called.
        let _io = crate::ioctrl::scoped(crate::ioctrl::IoClass::Flush);
        if self.finished {
            return Err(OndaError::InvalidArgs("ingestion already finished".into()));
        }
        if let Some(last) = &self.last_key {
            if self.cf.comparator().compare(last, key) != std::cmp::Ordering::Less {
                return Err(OndaError::InvalidArgs(
                    "ingestion keys must be strictly ascending".into(),
                ));
            }
        }
        if self.writer.is_none() {
            let file_id = self.db.next_file_id();
            let expected = (self.roll_bytes / 64).clamp(1024, 1 << 22) as usize;
            let w = self.cf.new_sst_writer(file_id, expected)?;
            self.pending_files.push(self.cf.klog_path(file_id));
            self.writer = Some((w, file_id));
        }
        let ttl_abs = if ttl.is_zero() {
            0
        } else {
            now_nanos().saturating_add(ttl.as_nanos() as i64)
        };
        let (w, _) = self.writer.as_mut().expect("writer created above");
        w.add(
            key,
            value,
            self.seq,
            ttl_abs,
            crate::format::point_kind(tombstone, false),
        )?;
        self.last_key = Some(key.to_vec());
        self.written += 1;
        self.cur_bytes += (key.len() + value.len()) as u64;
        if self.cur_bytes >= self.roll_bytes {
            let (w, file_id) = self.writer.take().expect("current writer");
            self.done.push(self.cf.finish_writer_to_handle(w, file_id)?);
            self.cur_bytes = 0;
        }
        Ok(())
    }

    /// Finish the ingestion: fsync the last table, then publish every table
    /// into L0 in ONE catalog transaction. Returns the entry count.
    ///
    /// `finished` is set only once that transaction commits, so a failed append
    /// or fsync falls through to [`Drop`], which unlinks every table this
    /// ingestion wrote. Nothing was published, so no reader ever saw them.
    pub fn finish(mut self) -> Result<u64> {
        let _io = crate::ioctrl::scoped(crate::ioctrl::IoClass::Flush);
        if let Some((w, file_id)) = self.writer.take() {
            self.done.push(self.cf.finish_writer_to_handle(w, file_id)?);
        }
        // Shared with other ingestions and with compaction, exclusive with a
        // clear: from its witness to its edit no table enters the family, and
        // one that waited for the clear finds the family retired (its tables
        // go with Drop). Without the edit log a table is published before its
        // snapshot, so one installed meanwhile could otherwise become a
        // `t<id>` witness a crash takes back.
        let _gate = self.cf.ingest_gate.read();
        if !self.done.is_empty() {
            crate::parts::refuse_retiring(&self.db, &self.cf)?;
        }
        if !self.done.is_empty() {
            // The edit is built under `manifest_mu`, where each table's
            // periodic age is decided (`DbInner::stamp_for_install`).
            let handles = std::cell::RefCell::new(std::mem::take(&mut self.done));
            let (db, cf) = (&self.db, &self.cf);
            db.catalog_txn_for_built(
                cf,
                || {
                    let mut edit = crate::manifest_edit::VersionEdit::default();
                    for handle in handles.borrow_mut().iter_mut() {
                        *handle = db.stamp_for_install(cf, handle.clone());
                        edit.push(crate::manifest_edit::Op::AddTable {
                            cf: cf.name().to_string(),
                            meta: handle.meta.clone(),
                        });
                    }
                    edit
                },
                |p| cf.install_handles_l0(handles.take(), p),
                |_| {},
            )?;
            self.finished = true;
            // Bulk ingest must arm compaction, exactly as a memtable flush
            // does. It did not, and the consequence was not subtle: a
            // bulk-loaded store accumulated **14,051 L0 SSTables for a million
            // documents**, because nothing ever asked the compactor to look.
            // Every one of those tables is opened at startup with its block
            // index and bloom filter resident, which is how a reader reached
            // 12 GB before it finished opening.
            //
            // Same condition as the flush path (`db.rs`): FIFO column families
            // enforce their bound after every install, leveled ones wait for the
            // L0 file trigger. Sending is best-effort — a full or closed channel
            // means the compactor is busy or the database is shutting down, and
            // in both cases the next install will ask again.
            let fifo = self.cf.opts.compaction_style == crate::config::CompactionStyle::Fifo;
            if !self.db.closing.load(std::sync::atomic::Ordering::Relaxed)
                && (fifo || self.cf.l0_len() >= self.cf.opts.l1_file_count_trigger as usize)
            {
                let _ = self.db.ctx.compact_tx.send(Arc::clone(&self.cf));
            }
        }
        self.finished = true;
        self.pending_files.clear(); // referenced by the manifest now
                                    // Read-your-own-ingest: record this thread's floor exactly as
                                    // `Txn::commit` does. Without it, a fixed-snapshot transaction begun
                                    // right after `finish` could pin BELOW this ingestion's seq whenever
                                    // another thread's earlier-reserved commit still held the gap-free
                                    // watermark down — and a read-back of the just-ingested rows came up
                                    // SHORT. spada's seal verification hit exactly that ("materialized
                                    // key count differs from the prepared lane", intermittent, live
                                    // only, biased to its most frequently sealing segments) and spent
                                    // three fixes on its own side before the trail led here — the same
                                    // publication-gap family as the 0.7.4 self-conflict fix, on the
                                    // read side.
        self.db.note_thread_commit(self.seq);
        Ok(self.written)
    }
}

impl Drop for Ingestion {
    fn drop(&mut self) {
        if let Some(pin) = self.pin.take() {
            self.db.release_snapshot(pin);
        }
        if self.finished {
            return;
        }
        // Abort: none of these files ever entered the manifest, so plain
        // unlink is safe (checkpoint/backup only copy manifest-listed files).
        self.writer = None;
        self.done.clear();
        for klog in &self.pending_files {
            let _ = std::fs::remove_file(klog);
            let _ = std::fs::remove_file(klog.replace(".klog", ".vlog"));
        }
    }
}
