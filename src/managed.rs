//! Managed sequence mode (`CAP_MANAGED_MODE`): sequences are admitted, not
//! allocated.
//!
//! An ordinary database owns its sequence numbers: a commit takes the next
//! ones from `DbInner::reserve_seq`. A **managed** database owns none. An
//! external sequencer — a consensus log, a deterministic scheduler — decides
//! the order of commits and hands each one its sequence, and the engine's job
//! shrinks to three things:
//!
//! * **admission** ([`Txn::commit_at`](crate::Txn::commit_at)): accept a
//!   commit at the sequence it was given if that sequence is above everything
//!   admitted before, and refuse it otherwise, consuming nothing;
//! * **history** ([`DB::begin_at`], [`DB::snapshot_at`], [`DB::get_at_seq`]):
//!   answer a read at any sequence the sequencer names, without that reader
//!   having held a snapshot since;
//! * **the discard floor** ([`DB::set_discard_seq`]): the sequencer's durable
//!   promise never to read below a sequence again, which is the only thing
//!   that lets compaction reclaim a shadowed version.
//!
//! The mode is wavesdb's (its feature 3.1), with wavesdb's capability bit,
//! manifest section and error classes, implemented over ondaDB's bodies: the
//! common profile.
//!
//! # What is on disk
//!
//! Nothing new in the WAL or in a table. A managed commit is an ordinary
//! frame whose records **all carry the admitted sequence** — one sequence per
//! commit, where an ordinary commit gives each record its own — and replay
//! installs each record at the sequence it carries, as it always has. The
//! catalog carries the rest: the bit, and `discard_seq | last_managed_commit`
//! (manifest db section `0x8`, edit op 15 `SetManagedState`).
//!
//! # Gaps
//!
//! Sequences the sequencer never hands out are *intentional gaps*. Admission
//! is serialized by `commit_mu` and strictly increasing, so once sequence `s`
//! is admitted nothing can ever be written at a sequence in `(visible, s)`:
//! publishing `s` directly (`DbInner::observe_seq`) leaves the visible
//! sequence gap-free in the sense invariant 5 means — no reader can see `s`
//! while something at or below it is still unfinished — and never waiting on
//! a number nobody owns.
//!
//! # Locking
//!
//! Admission adds no lock: `commit_mu`, which every commit already holds from
//! validation through publication, is the admission order. The discard floor
//! has its own small mutex, `ManagedState::discard_mu`, taken **before**
//! `manifest_mu` and never with `commit_mu`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::column_family::ColumnFamily;
use crate::config::{IsolationLevel, Options};
use crate::db::{DbInner, DB};
use crate::error::{OndaError, Result};
use crate::format::{FormatProfile, CAP_MANAGED_MODE};
use crate::manifest::Manifest;
use crate::manifest_edit::{Op, VersionEdit};

/// A managed database's in-memory state. Present, and inert, in every
/// database: `enabled` is one relaxed load on the paths that ask.
pub(crate) struct ManagedState {
    /// Whether this handle is in managed mode. Set at open from the catalog,
    /// or once at creation after the bit is durable; never cleared.
    enabled: AtomicBool,
    /// The floor reads and compaction honour. Raised only **after** the
    /// catalog carrying it is durable: compaction reclaiming below a floor a
    /// crash could take back would leave readable sequences with holes.
    discard: AtomicU64,
    /// The floor a catalog snapshot carries: staged under `manifest_mu`
    /// before the edit that records it is appended, because that append may
    /// fold the edit into a fresh snapshot in the same critical section.
    /// At or above `discard`, never below.
    discard_durable: AtomicU64,
    /// Serializes [`DB::set_discard_seq`].
    discard_mu: Mutex<()>,
    pub(crate) commits: AtomicU64,
    pub(crate) rejected: AtomicU64,
    pub(crate) reads_rejected: AtomicU64,
    pub(crate) history_discarded: AtomicU64,
    pub(crate) discard_advances: AtomicU64,
}

impl ManagedState {
    pub(crate) fn new(enabled: bool, discard_seq: u64) -> ManagedState {
        ManagedState {
            enabled: AtomicBool::new(enabled),
            discard: AtomicU64::new(discard_seq),
            discard_durable: AtomicU64::new(discard_seq),
            discard_mu: Mutex::new(()),
            commits: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            reads_rejected: AtomicU64::new(0),
            history_discarded: AtomicU64::new(0),
            discard_advances: AtomicU64::new(0),
        }
    }

    /// The floor reads and compaction honour.
    pub(crate) fn discard_seq(&self) -> u64 {
        self.discard.load(Ordering::SeqCst)
    }

    /// What a catalog written under `caps_durable` records: the staged floor,
    /// and whether the catalog is a managed one at all. Called under
    /// `manifest_mu`.
    pub(crate) fn catalog_state(&self, caps_durable: u64) -> (u64, bool) {
        if caps_durable & CAP_MANAGED_MODE == 0 {
            return (0, false);
        }
        (self.discard_durable.load(Ordering::SeqCst), true)
    }
}

/// What an open has to do about managed mode, decided from the recovered
/// catalog before anything is built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ManagedOpen {
    /// Not a managed database, and not asked to be one.
    No,
    /// A managed database, opened as one.
    Existing,
    /// An empty directory being created as a managed database.
    Create,
}

/// Check that the catalog's durable mode and `Options::managed_mode` agree.
///
/// Runs before any column family is opened or WAL frame replayed, so a
/// mismatch refuses the open without the database having been touched. A
/// non-empty database is never converted: every sequence it holds was
/// allocated by the engine, and means nothing to a sequencer that would now
/// own the numbering.
pub(crate) fn check_open(
    manifest: &Manifest,
    opts: &Options,
    format: FormatProfile,
) -> Result<ManagedOpen> {
    let durable = manifest.caps & CAP_MANAGED_MODE != 0;
    if format != FormatProfile::Epoch1 {
        // A 0.9 or wavesdb directory is only ever read, at the visible
        // sequence. A managed wavesdb catalog needs no option for that; what
        // is refused is asking for the mode on a catalog that never had it.
        if opts.managed_mode && !durable {
            return Err(OndaError::InvalidArgs(
                "Options::managed_mode: this database was not created in managed sequence \
                 mode, and a read-only open of another format cannot enable it"
                    .into(),
            ));
        }
        return Ok(ManagedOpen::No);
    }
    match (durable, opts.managed_mode) {
        (false, false) => Ok(ManagedOpen::No),
        (true, true) => Ok(ManagedOpen::Existing),
        (true, false) => Err(OndaError::InvalidArgs(
            "this database uses managed sequence mode; open it with Options::managed_mode".into(),
        )),
        (false, true) if !manifest.cfs.is_empty() || manifest.global_seq > 0 => {
            Err(OndaError::InvalidArgs(
                "Options::managed_mode can only be set when creating an empty database; this \
                 one has column families or sequences no external sequencer assigned"
                    .into(),
            ))
        }
        (false, true) if opts.read_only => Err(OndaError::InvalidArgs(
            "Options::managed_mode cannot be enabled by a read-only open".into(),
        )),
        (false, true) => Ok(ManagedOpen::Create),
    }
}

/// Finish an open's managed-mode work, after recovery and before any worker
/// runs or the handle is returned.
pub(crate) fn finish_open(inner: &DbInner, manifest: &Manifest, open: ManagedOpen) -> Result<()> {
    match open {
        ManagedOpen::No => Ok(()),
        ManagedOpen::Existing => {
            // The catalog's own record of how far admission got. Tables and
            // the WAL usually say the same or more; they say less when the
            // last admitted commit wrote no record.
            inner.observe_seq(manifest.last_managed_commit);
            let (floor, visible) = (manifest.discard_seq, inner.visible_seq());
            if floor > visible {
                return Err(OndaError::Corruption(format!(
                    "managed mode: discard floor {floor} is above the recovered visible \
                     sequence {visible}"
                )));
            }
            // The span index starts empty at every open, so it records
            // nothing at or below what recovery found. A transaction begun
            // below this (`DB::begin_at`) cannot be validated against a
            // range delete from before the restart.
            inner.span_index.raise_horizon(visible);
            Ok(())
        }
        ManagedOpen::Create => {
            // The catalog was empty; the WAL must be too. A directory holding
            // WAL records and no catalog is not an empty database.
            let visible = inner.visible_seq();
            if visible != 0 {
                return Err(OndaError::InvalidArgs(format!(
                    "Options::managed_mode can only be set when creating an empty database; \
                     this directory's write-ahead log already holds sequence {visible}"
                )));
            }
            inner.enable_capability(CAP_MANAGED_MODE)?;
            inner.managed.enabled.store(true, Ordering::SeqCst);
            Ok(())
        }
    }
}

impl DbInner {
    /// Whether this database's sequences are admitted rather than allocated.
    #[inline]
    pub(crate) fn managed(&self) -> bool {
        self.managed.enabled.load(Ordering::Relaxed)
    }

    /// Refuse `what`, an operation that allocates a sequence, on a managed
    /// database.
    pub(crate) fn refuse_if_managed(&self, what: &str, instead: &str) -> Result<()> {
        if self.managed() {
            return Err(OndaError::ManagedMode(format!(
                "{what} allocates a sequence, and a managed database takes its sequences \
                 only from its caller; {instead}"
            )));
        }
        Ok(())
    }

    /// Refuse `what`, a managed API, on a database that allocates its own
    /// sequences.
    pub(crate) fn require_managed(&self, what: &str) -> Result<()> {
        if !self.managed() {
            return Err(OndaError::ManagedMode(format!(
                "{what} needs a database created with Options::managed_mode"
            )));
        }
        Ok(())
    }

    /// Compaction's version-collapse floor.
    ///
    /// Outside managed mode, the oldest live snapshot, as ever. In managed
    /// mode the discard floor joins as a permanent reader: the sequencer may
    /// come back for **any** sequence in `[discard_seq, visible]` without
    /// holding a snapshot, so nothing above the floor may be collapsed — and
    /// with no floor ever set (0), nothing at all.
    ///
    /// The floor is read **before** the snapshot registry. A historical
    /// reader registers its pin and then re-checks the floor
    /// ([`pin_at`](Self::pin_at)), and is refused if the floor has passed
    /// it; so a floor read here that is above some live reader was stored
    /// after that reader re-checked, hence after it registered, and the
    /// registry read that follows sees it. The other order has a window in
    /// which neither read covers the reader.
    pub(crate) fn retention_floor(&self) -> u64 {
        if !self.managed() {
            return self.oldest_snapshot();
        }
        let discard = self.managed.discard_seq();
        self.oldest_snapshot().min(discard)
    }

    /// Validate a caller-chosen read sequence: above the visible sequence the
    /// history does not exist yet, and below the discard floor it may already
    /// be gone — answering from a partly reclaimed version chain would be
    /// silent corruption, so it is refused.
    fn check_read_at(&self, seq: u64) -> Result<()> {
        let visible = self.visible_seq();
        if seq > visible {
            self.managed.reads_rejected.fetch_add(1, Ordering::Relaxed);
            return Err(OndaError::SequenceRejected(format!(
                "read sequence {seq} is above the visible sequence {visible}"
            )));
        }
        self.check_floor(seq)
    }

    fn check_floor(&self, seq: u64) -> Result<()> {
        let floor = self.managed.discard_seq();
        if seq < floor {
            self.managed
                .history_discarded
                .fetch_add(1, Ordering::Relaxed);
            return Err(OndaError::HistoryDiscarded(format!(
                "read sequence {seq} is below the discard floor {floor}"
            )));
        }
        Ok(())
    }

    /// Pin a snapshot at exactly `seq` for a historical reader. The pin is
    /// released with [`release_snapshot`](Self::release_snapshot).
    ///
    /// Register, **then** re-validate the floor: `set_discard_seq` refuses to
    /// pass a registered pin, so once the pin is in and the floor is still at
    /// or below `seq`, the history cannot be discarded under this reader.
    pub(crate) fn pin_at(&self, seq: u64, what: &str) -> Result<()> {
        self.require_managed(what)?;
        self.check_read_at(seq)?;
        self.acquire_snapshot_at(seq);
        if let Err(e) = self.check_floor(seq) {
            self.release_snapshot(seq);
            return Err(e);
        }
        Ok(())
    }

    /// Count one refused admission and build its error.
    pub(crate) fn sequence_rejected(&self, why: String) -> OndaError {
        self.managed.rejected.fetch_add(1, Ordering::Relaxed);
        OndaError::SequenceRejected(why)
    }

    /// Admission's sequence rule, under `commit_mu`: strictly above
    /// everything admitted before, and above the transaction's own view.
    pub(crate) fn check_admission(&self, seq: u64, read_seq: u64) -> Result<()> {
        let visible = self.visible_seq();
        if seq <= visible {
            return Err(self.sequence_rejected(format!(
                "commit sequence {seq} is not above the visible sequence {visible}"
            )));
        }
        if seq <= read_seq {
            return Err(self.sequence_rejected(format!(
                "commit sequence {seq} is not above the transaction's read sequence {read_seq}"
            )));
        }
        Ok(())
    }
}

impl DB {
    /// The visible sequence: the highest admitted (or, outside managed mode,
    /// allocated) commit whose writes every reader can see. In managed mode
    /// it is the value the next [`Txn::commit_at`](crate::Txn::commit_at)
    /// must exceed, and after a crash it is how the sequencer learns which
    /// commits survived.
    pub fn visible_seq(&self) -> u64 {
        self.inner.visible_seq()
    }

    /// Durably raise the discard floor to `seq`: the sequencer declares it
    /// will never again read below `seq`, so compaction may reclaim the
    /// versions only such a read could tell apart.
    ///
    /// Managed mode only ([`ManagedMode`](OndaError::ManagedMode) otherwise),
    /// and refused on a read-only handle ([`ReadOnly`](OndaError::ReadOnly)).
    /// The floor is monotonic: `seq` equal to the current floor is a no-op,
    /// and a `seq` below it, above the visible sequence, or above a live
    /// reader's sequence (a transaction, a [`SnapshotHandle`], an iterator
    /// being built — retry once it finishes) is
    /// [`SequenceRejected`](OndaError::SequenceRejected).
    ///
    /// The catalog edit carrying the new floor is fsynced **before** the
    /// floor takes effect, so compaction never reclaims history whose discard
    /// a crash could take back. If the write fails the database fail-stops,
    /// like any durability failure, and the floor a reopen finds is either
    /// the old one or the new one; nothing was reclaimed under the new one.
    ///
    /// [`SnapshotHandle`]: crate::snapshot::SnapshotHandle
    pub fn set_discard_seq(&self, seq: u64) -> Result<()> {
        let db = &self.inner;
        db.require_managed("DB::set_discard_seq")?;
        if db.opts.read_only {
            return Err(OndaError::ReadOnly(
                "the discard floor cannot be moved through a read-only handle".into(),
            ));
        }
        db.poison.check()?;
        let _g = db.managed.discard_mu.lock();
        let current = db.managed.discard_seq();
        if seq == current {
            return Ok(());
        }
        if seq < current {
            return Err(OndaError::SequenceRejected(format!(
                "discard floor {seq} would shrink the current floor {current}"
            )));
        }
        let visible = db.visible_seq();
        if seq > visible {
            return Err(OndaError::SequenceRejected(format!(
                "discard floor {seq} is above the visible sequence {visible}"
            )));
        }
        if let Some(reader) = db.snapshot_below(seq) {
            return Err(OndaError::SequenceRejected(format!(
                "a live reader at sequence {reader} holds history the floor {seq} would \
                 discard; retry once it finishes"
            )));
        }
        // Persist before exposing — the shape of a capability enable. The
        // staged floor is set inside the transaction, under `manifest_mu`:
        // the append may fold this very edit into a fresh snapshot, and that
        // snapshot has to carry it. Nothing is published by the transaction;
        // the floor readers and compaction consult moves only once it
        // returned `Ok`.
        //
        // The last-commit half is read there too, not out here: a snapshot
        // written by a concurrent catalog transaction records the visible
        // sequence of its own moment, and an edit built from an older reading
        // would then lower it — which the edit's own validation refuses.
        let res = db.catalog_txn_built(
            || {
                db.managed.discard_durable.store(seq, Ordering::SeqCst);
                Ok(VersionEdit::new(vec![Op::SetManagedState {
                    discard_seq: Some(seq),
                    last_managed_commit: Some(db.visible_seq()),
                }]))
            },
            |_| {},
            |_| {},
        );
        if let Err(e) = res {
            // The database has fail-stopped (or refused before staging, in
            // which case this restores what was there). No later catalog
            // write happens on this handle either way; the staged word goes
            // back so nothing in memory claims a floor that was not reached.
            db.managed.discard_durable.store(current, Ordering::SeqCst);
            return Err(e);
        }
        db.managed.discard.store(seq, Ordering::SeqCst);
        db.managed.discard_advances.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Begin a `Snapshot` transaction reading at exactly `read_seq`.
    ///
    /// Managed mode only. `read_seq` must not exceed the visible sequence
    /// ([`SequenceRejected`](OndaError::SequenceRejected)) nor lie below the
    /// discard floor ([`HistoryDiscarded`](OndaError::HistoryDiscarded)). The
    /// transaction pins `read_seq` for its life, exactly as an ordinary
    /// snapshot transaction pins the sequence it began at, and commits
    /// through [`Txn::commit_at`](crate::Txn::commit_at).
    pub fn begin_at(&self, read_seq: u64) -> Result<crate::Txn> {
        self.begin_at_with_isolation(read_seq, IsolationLevel::Snapshot)
    }

    /// [`begin_at`](Self::begin_at) at an explicit isolation level. Only
    /// `Snapshot` and `Serializable` are accepted
    /// ([`InvalidArgs`](OndaError::InvalidArgs) otherwise): the lower levels
    /// do not validate their writes against the sequence they read at, which
    /// contradicts reading at a fixed one.
    pub fn begin_at_with_isolation(
        &self,
        read_seq: u64,
        level: IsolationLevel,
    ) -> Result<crate::Txn> {
        self.inner.require_managed("DB::begin_at")?;
        if !matches!(
            level,
            IsolationLevel::Snapshot | IsolationLevel::Serializable
        ) {
            return Err(OndaError::InvalidArgs(format!(
                "DB::begin_at supports Snapshot and Serializable isolation, not {level:?}"
            )));
        }
        self.inner.pin_at(read_seq, "DB::begin_at")?;
        Ok(self.begin_pinned(level, read_seq))
    }

    /// Read `key` at exactly `seq`, with [`begin_at`](Self::begin_at)'s
    /// validation and without the weight of a transaction.
    /// [`NotFound`](OndaError::NotFound) when the key has no visible version
    /// at that sequence.
    ///
    /// (`get_at` already names the read through a
    /// [`SnapshotHandle`](crate::snapshot::SnapshotHandle); this is the same
    /// read at a sequence instead of a handle.)
    pub fn get_at_seq(&self, cf: &Arc<ColumnFamily>, key: &[u8], seq: u64) -> Result<Vec<u8>> {
        self.snapshot_at(seq)?.get(cf, key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(caps: u64, cfs: usize, global_seq: u64) -> Manifest {
        Manifest {
            caps,
            global_seq,
            cfs: (0..cfs)
                .map(|i| crate::manifest::CfManifest {
                    name: format!("cf{i}"),
                    ..Default::default()
                })
                .collect(),
            ..Manifest::default()
        }
    }

    fn opts(managed: bool, read_only: bool) -> Options {
        let mut o = Options::new("unused");
        o.managed_mode = managed;
        o.read_only = read_only;
        o
    }

    /// The open-mode table, row by row.
    #[test]
    fn open_mode_must_match_the_catalog() {
        let e1 = FormatProfile::Epoch1;
        let empty = manifest(0, 0, 0);
        let managed = manifest(CAP_MANAGED_MODE, 1, 9);
        assert_eq!(
            check_open(&empty, &opts(false, false), e1).unwrap(),
            ManagedOpen::No
        );
        assert_eq!(
            check_open(&empty, &opts(true, false), e1).unwrap(),
            ManagedOpen::Create
        );
        assert_eq!(
            check_open(&managed, &opts(true, false), e1).unwrap(),
            ManagedOpen::Existing
        );
        assert_eq!(
            check_open(&managed, &opts(true, true), e1).unwrap(),
            ManagedOpen::Existing
        );
        // An empty managed database (created, nothing committed) reopens.
        let fresh = manifest(CAP_MANAGED_MODE, 0, 0);
        assert_eq!(
            check_open(&fresh, &opts(true, false), e1).unwrap(),
            ManagedOpen::Existing
        );
        for (m, o) in [
            (&managed, opts(false, false)),          // managed, opened plain
            (&managed, opts(false, true)),           // ... read-only too
            (&manifest(0, 1, 0), opts(true, false)), // has a family
            (&manifest(0, 0, 3), opts(true, false)), // has sequences
            (&empty, opts(true, true)),              // read-only cannot create
        ] {
            let err = check_open(m, &o, e1).unwrap_err();
            assert_eq!(err.kind(), "invalid_args", "{err}");
        }
    }

    /// Another format's directory is read at the visible sequence only: a
    /// managed catalog needs no option, and the option cannot conjure one.
    #[cfg(feature = "waves08")]
    #[test]
    fn a_foreign_directory_is_never_opened_managed() {
        let w = FormatProfile::Waves08;
        let managed = manifest(CAP_MANAGED_MODE, 1, 9);
        for o in [opts(false, true), opts(true, true)] {
            assert_eq!(check_open(&managed, &o, w).unwrap(), ManagedOpen::No);
        }
        let plain = manifest(0, 1, 9);
        assert_eq!(
            check_open(&plain, &opts(false, true), w).unwrap(),
            ManagedOpen::No
        );
        let err = check_open(&plain, &opts(true, true), w).unwrap_err();
        assert_eq!(err.kind(), "invalid_args");
    }

    #[test]
    fn a_catalog_records_the_staged_floor_only_under_the_bit() {
        let s = ManagedState::new(true, 7);
        assert_eq!(s.catalog_state(CAP_MANAGED_MODE), (7, true));
        assert_eq!(s.catalog_state(0), (0, false));
        s.discard_durable.store(9, Ordering::SeqCst);
        assert_eq!(s.catalog_state(CAP_MANAGED_MODE), (9, true));
        assert_eq!(s.discard_seq(), 7, "the effective floor moves separately");
    }
}
