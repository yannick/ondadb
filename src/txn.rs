//! Transactions and the single-op convenience API.
//!
//! A transaction buffers writes until commit, at which point the database
//! assigns a contiguous block of sequence numbers, appends to each touched
//! column family's WAL and memtable, and publishes the batch.  Five isolation
//! levels are supported; `Snapshot`/`RepeatableRead`/`Serializable` pin a read
//! sequence at `begin`, and `Snapshot`/`Serializable` perform write-write conflict
//! detection on commit. `Serializable` additionally validates that every key read
//! *by point lookup* is unchanged since the snapshot — it does not track
//! range/iterator reads, so phantoms are not detected (it is not full SSI). See
//! [`IsolationLevel::Serializable`](crate::IsolationLevel).

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use crate::column_family::{ColumnFamily, CommitOp};
use crate::config::IsolationLevel;
use crate::db::{DbInner, DB};
use crate::error::{OndaError, Result};
use crate::iterator::Iterator;
use crate::memtable::Memtable;
use crate::perf::PerfContext;
use crate::util::now_nanos;
use crate::wal::RecordRef;

/// Per-column-family commit group: handle, WAL records (borrowing the txn
/// buffer), hook ops, and whether the CF has a commit hook installed (hook ops
/// are only built when it does).
type CfGroup<'a> = (
    Arc<ColumnFamily>,
    Vec<RecordRef<'a>>,
    Vec<crate::wal::RangeRef<'a>>,
    Vec<CommitOp>,
    bool,
);

/// `(offset, len)` range into the transaction's write buffer.
type BufRange = (usize, usize);

struct PreparedCommit {
    order: Vec<usize>,
}

/// One record of a prepare frame, as ranges into the prefixed scratch buffer.
struct PrefixedSlot {
    /// The cf-id-prefixed key; a range delete's start bound.
    key: BufRange,
    /// A range delete's cf-id-prefixed end bound; `None` for a point write,
    /// whose value stays in the transaction's own buffer.
    end: Option<BufRange>,
    /// Index into `Txn::writes`.
    write: usize,
}

struct CommitApplication {
    hooks: Vec<(Arc<ColumnFamily>, Vec<CommitOp>)>,
    error: Option<OndaError>,
}

/// Slice `buf` at `r`. A free function (not a method) so callers can hold other
/// borrows of the transaction at the same time.
#[inline]
fn buf_slice(buf: &[u8], r: BufRange) -> &[u8] {
    &buf[r.0..r.0 + r.1]
}

struct WriteEntry {
    cf: Arc<ColumnFamily>,
    key: BufRange,
    value: BufRange,
    ttl: i64,
    /// Record kind; see [`crate::wal::Record::kind`]. Kind 5 (1.2's range
    /// delete) means `key` holds `start` and `value` holds `end`, reusing the
    /// same two arena slots the wire format's generic `a`/`b` slots use; `ttl`
    /// is meaningless there and left at its default.
    kind: u64,
}

impl WriteEntry {
    #[inline]
    fn tombstone(&self) -> bool {
        self.kind == crate::format::KIND_DELETE || self.kind == crate::format::KIND_SINGLE_DELETE
    }
    #[inline]
    fn is_merge(&self) -> bool {
        self.kind == crate::format::KIND_MERGE
    }
    #[inline]
    fn is_range(&self) -> bool {
        self.kind == crate::format::KIND_RANGE_DELETE
    }
}

/// What a transaction's own buffer says about one key of a merge family.
struct BufferedChain {
    /// The last base the buffer holds for the key: `Some(Some(v))` a put,
    /// `Some(None)` a delete, `None` no buffered base at all.
    base: Option<Option<Vec<u8>>>,
    /// Operands buffered after that base, oldest first.
    operands: Vec<Vec<u8>>,
}

/// Where a transaction's point read is answered from; see
/// `Txn::plan_point_read`.
enum PlannedRead {
    /// This transaction's own buffered value.
    Buffered(BufRange),
    /// Deleted by this transaction (a buffered tombstone or range delete).
    Missing,
    /// The store, at this sequence.
    Store(u64),
}

/// Buffer length from which a transaction's point reads stop scanning its
/// buffer and build a [`WriteIndex`] instead. Below it a backward scan is a few
/// cache lines and cheaper than hashing; above it the scan makes N reads of N
/// own writes O(N²) (10k writes read back: ~140 ms scanning).
const WRITE_INDEX_MIN: usize = 32;

/// End of a [`WriteIndex`] chain.
const NO_WRITE: usize = usize::MAX;

/// A `Hasher` for keys that already are a 64-bit hash: [`WriteIndex`] maps
/// [`write_hash`] values, so hashing them a second time buys nothing.
#[derive(Default)]
struct Prehashed(u64);

impl std::hash::Hasher for Prehashed {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("WriteIndex only hashes u64 keys")
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
}

/// The hash a point write is filed under: its column family's identity (the
/// same `cf_id` every buffer comparison uses) and its key **bytes**.
///
/// Bytes, not the comparator, on purpose: the buffer has always matched a key
/// by byte equality (as does commit's `deduplicated_write_order`), even in a
/// family whose comparator would call two different byte strings equal. The
/// index keeps that semantics exactly; it changes how a match is found, never
/// what matches.
#[inline]
fn write_hash(id: usize, key: &[u8]) -> u64 {
    #[cfg(test)]
    if tests::COLLIDE_WRITE_HASHES.with(std::cell::Cell::get) {
        return 0;
    }
    xxhash_rust::xxh3::xxh3_64_with_seed(key, id as u64)
}

/// An index of a transaction's buffered point writes, so read-your-own-writes
/// does not scan the buffer.
///
/// It mirrors `Txn::writes` position for position. `newest` maps a
/// [`write_hash`] to the position of the newest point write (put, delete,
/// single delete or merge operand) with that hash, and `prev[i]` is the
/// position of the previous point write with write `i`'s hash ([`NO_WRITE`] for
/// none, and always for a range delete, which is an interval rather than a
/// version of a key). Walking `prev` from `newest` visits candidates newest
/// first; a candidate is a match only if its family and key bytes are equal,
/// so a hash collision costs one extra comparison and never a wrong answer.
///
/// Built lazily: the first point read of a transaction whose buffer holds
/// [`WRITE_INDEX_MIN`] writes builds it in one pass, so small and write-only
/// transactions never pay for it. From then on every append updates it, a
/// savepoint rollback unwinds exactly the writes it discards (newest first,
/// restoring each chain head), and every path that empties the buffer drops
/// it.
struct WriteIndex {
    newest: HashMap<u64, usize, std::hash::BuildHasherDefault<Prehashed>>,
    prev: Vec<usize>,
}

impl WriteIndex {
    fn build(buf: &[u8], writes: &[WriteEntry]) -> WriteIndex {
        let mut index = WriteIndex {
            newest: HashMap::with_capacity_and_hasher(writes.len(), Default::default()),
            prev: Vec::with_capacity(writes.len()),
        };
        for w in writes {
            index.push(buf, w);
        }
        index
    }

    /// File `w`, just appended at position `self.prev.len()`.
    fn push(&mut self, buf: &[u8], w: &WriteEntry) {
        let at = self.prev.len();
        if w.is_range() {
            self.prev.push(NO_WRITE);
            return;
        }
        let prev = self
            .newest
            .insert(write_hash(cf_id(&w.cf), buf_slice(buf, w.key)), at)
            .unwrap_or(NO_WRITE);
        self.prev.push(prev);
    }

    /// Forget every write from position `len` on. `writes` and `buf` must
    /// still hold them: their hashes are recomputed to find their chains.
    fn truncate(&mut self, buf: &[u8], writes: &[WriteEntry], len: usize) {
        for at in (len..self.prev.len()).rev() {
            let w = &writes[at];
            if w.is_range() {
                continue;
            }
            let hash = write_hash(cf_id(&w.cf), buf_slice(buf, w.key));
            // Unwinding newest first, so `at` is its chain's head.
            debug_assert_eq!(self.newest.get(&hash), Some(&at));
            match self.prev[at] {
                NO_WRITE => self.newest.remove(&hash),
                prev => self.newest.insert(hash, prev),
            };
        }
        self.prev.truncate(len);
    }
}

/// [`BufferedChain`], borrowed from the arena: one merged key's chain as a
/// scan's overlay builds it.
#[derive(Clone, Default)]
struct OverlayChain<'a> {
    key: &'a [u8],
    /// `Some(Some(v))` a buffered put, `Some(None)` a buffered delete.
    base: Option<Option<&'a [u8]>>,
    /// Operands buffered after that base, oldest first.
    operands: Vec<&'a [u8]>,
}

/// A transaction iterator's declared bounds, under its family's comparator:
/// which buffered writes its overlay can need. The same semantics the iterator
/// applies to the keys it yields (`Iterator::past_upper` / `below_lower`).
struct OverlayBounds<'a> {
    cmp: &'a crate::comparator::ComparatorRef,
    lower: std::ops::Bound<&'a [u8]>,
    upper: std::ops::Bound<&'a [u8]>,
}

impl OverlayBounds<'_> {
    /// Can the iterator yield `key`?
    fn contains(&self, key: &[u8]) -> bool {
        use std::ops::Bound;
        let above = match self.lower {
            Bound::Unbounded => true,
            Bound::Included(l) => self.cmp.compare(key, l).is_ge(),
            Bound::Excluded(l) => self.cmp.compare(key, l).is_gt(),
        };
        above
            && match self.upper {
                Bound::Unbounded => true,
                Bound::Included(u) => self.cmp.compare(key, u).is_le(),
                Bound::Excluded(u) => self.cmp.compare(key, u).is_lt(),
            }
    }

    /// Can the half-open span `[start, end)` cover a key the iterator can
    /// yield? Conservative at an exclusive lower bound (`end` just above it may
    /// leave no key between them), which only keeps a span that masks nothing.
    fn may_cover(&self, start: &[u8], end: &[u8]) -> bool {
        use std::ops::Bound;
        // `end` is exclusive, so a span ending at the lower bound covers
        // nothing inside it, whether that bound is inclusive or not.
        let above = match self.lower {
            Bound::Unbounded => true,
            Bound::Included(l) | Bound::Excluded(l) => self.cmp.compare(end, l).is_gt(),
        };
        above
            && match self.upper {
                Bound::Unbounded => true,
                Bound::Included(u) => self.cmp.compare(start, u).is_le(),
                Bound::Excluded(u) => self.cmp.compare(start, u).is_lt(),
            }
    }
}

/// A durably prepared transaction (3.2), named by the id its coordinator
/// supplied.
///
/// A receipt, not a handle: the transaction's state lives in the database and
/// survives this value, the process, and the machine. Resolve it with
/// [`DB::commit_prepared`] or [`DB::abort_prepared`], from any thread and after
/// any number of restarts. Dropping this value resolves nothing — that is the
/// point of a prepare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedTxn {
    /// The coordinator-supplied transaction id.
    pub id: [u8; 16],
}

/// A multi-operation transaction.
pub struct Txn {
    db: Arc<DbInner>,
    isolation: IsolationLevel,
    read_seq: u64,
    fixed: bool,
    snapshot_held: bool,
    /// Arena holding every buffered key and value back-to-back; `WriteEntry`
    /// stores ranges into it. One grow-only allocation instead of two `Vec`s
    /// per operation.
    buf: Vec<u8>,
    writes: Vec<WriteEntry>,
    /// Index of `writes`' point writes, once a read found the buffer large
    /// enough to need one; see [`WriteIndex`]. `None` means "scan".
    write_index: Option<WriteIndex>,
    /// Buffer length from which a point read builds `write_index`:
    /// [`WRITE_INDEX_MIN`], except in tests that pin it to always or never.
    write_index_min: usize,
    /// Positions in `writes` of the buffered range deletes, ascending. Kept
    /// always (not lazily): it is empty for every transaction that never
    /// called `delete_range`, and it is what lets a point read check the
    /// transaction's own spans without walking all of its point writes.
    range_writes: Vec<usize>,
    read_set: HashSet<(usize, Vec<u8>)>,
    /// First-insertion order for `read_set`, allowing savepoint rollback to
    /// remove only reads performed after that savepoint.
    read_log: Vec<(usize, Vec<u8>)>,
    /// CF handles for every key in `read_set`, so commit-time validation can call
    /// `peek_seq` even on CFs the transaction only read (never wrote).
    read_cfs: HashMap<usize, Arc<ColumnFamily>>,
    /// Named savepoints: `(name, writes_len, buf_len, read_log_len)`.
    savepoints: Vec<(String, usize, usize, usize)>,
    state: TxnState,
    /// This transaction's identity, and the wait-die age order (3.3): lower is
    /// older. Reassigned by [`reset`](Self::reset), because a reset transaction
    /// is a new transaction — a reused handle that stayed the oldest forever
    /// would starve every other transaction in the database.
    txn_id: u64,
    /// Whether this transaction takes point locks (3.3). Off unless it was
    /// begun with [`DB::begin_pessimistic`]; an optimistic transaction never
    /// touches the lock table, neither taking a lock nor waiting for one.
    pessimistic: bool,
    /// The sequence this transaction committed at, or `None` on every path that
    /// published nothing (3.3).
    ///
    /// It becomes the outgoing lock owner's `LockEntry::last_commit_seq` stamp,
    /// which is what lets the next holder wait out the publication gap instead
    /// of aborting on a write it cannot see yet. A rolled-back owner stamps
    /// nothing, because there is nothing to wait for.
    committed_at: Option<u64>,
}

/// Where a transaction sits in the shared state machine
/// (`active -> committed | rolled_back`, `active -> prepared -> committed |
/// aborted`).
///
/// Three states, not a `done` flag, because 3.2 adds a terminal-for-this-handle
/// state that is *not* finished: after [`Txn::prepare`] the transaction is
/// durable and still resolvable, just no longer this handle's to mutate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxnState {
    /// Buffering writes; every API is available.
    Active,
    /// Durably prepared. `prepare` consumes the `Txn`, so the mutating APIs are
    /// unreachable by ownership; the state exists so `Drop` knows not to
    /// release what the registry now owns.
    Prepared,
    /// Committed, rolled back, or dropped.
    Finished,
}

impl std::fmt::Debug for Txn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Txn")
            .field("txn_id", &self.txn_id)
            .field("isolation", &self.isolation)
            .field("pessimistic", &self.pessimistic)
            .field("read_seq", &self.read_seq)
            .field("writes", &self.writes.len())
            .finish()
    }
}

fn cf_id(cf: &Arc<ColumnFamily>) -> usize {
    Arc::as_ptr(cf) as usize
}

thread_local! {
    /// Recycled transaction write buffers. A fresh `Vec` grows by doubling —
    /// re-copying the accumulated payload — on every batch; a recycled buffer
    /// arrives with yesterday's capacity and never grows again in steady
    /// state.
    static BUF_POOL: std::cell::RefCell<Vec<Vec<u8>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Buffer-pool retention caps: don't pin unboundedly large one-off buffers,
/// and keep at most a few per thread.
const BUF_POOL_MAX_CAP: usize = 32 << 20;
const BUF_POOL_MAX_LEN: usize = 4;

fn take_buf() -> Vec<u8> {
    BUF_POOL
        .with(|p| p.borrow_mut().pop())
        .map(|mut b| {
            b.clear();
            b
        })
        .unwrap_or_default()
}

fn put_buf(buf: Vec<u8>) {
    if buf.capacity() == 0 || buf.capacity() > BUF_POOL_MAX_CAP {
        return;
    }
    BUF_POOL.with(|p| {
        let mut g = p.borrow_mut();
        if g.len() < BUF_POOL_MAX_LEN {
            g.push(buf);
        }
    });
}

/// Validate one `delete_range` call: capability, non-nil bounds, and
/// `start < end` under the column family's comparator.
///
/// The comparator matters: `start >= end` is asked of the CF's order, not of
/// the byte order, so a reversed-collation family accepts exactly the intervals
/// its own iterators would walk.
fn validate_range_bounds(
    db: &Arc<DbInner>,
    cf: &Arc<ColumnFamily>,
    start: &[u8],
    end: &[u8],
) -> Result<()> {
    if db.caps() & crate::format::CAP_RANGE_DELETES == 0 {
        return Err(OndaError::InvalidArgs(
            "range deletes require the CAP_RANGE_DELETES format capability;              call DB::enable_format_capabilities(ondadb::format::CAP_RANGE_DELETES)              once, before the first delete_range"
                .into(),
        ));
    }
    if start.is_empty() || end.is_empty() {
        return Err(OndaError::InvalidArgs(
            "delete_range bounds must be non-empty: an empty end would delete              nothing and an empty start is indistinguishable from absent"
                .into(),
        ));
    }
    if cf.partitions() && !cf.comparator().is_bytewise() {
        // yoloDB 0.24 (spec § Partitions and parts): a stamped table's
        // fragments lie in its partition, which compaction can only cut in
        // byte order. Under another order a partition has no half-open bounds
        // a fragment can carry, so the two features are refused together.
        return Err(OndaError::InvalidArgs(format!(
            "column family {:?} partitions its keys under the non-bytewise comparator {:?}; \
             range deletes need a bytewise comparator there",
            cf.name(),
            cf.comparator().name()
        )));
    }
    if !cf.comparator().compare(start, end).is_lt() {
        return Err(OndaError::InvalidArgs(format!(
            "delete_range start {start:?} must sort strictly before end {end:?}              under this column family's comparator (the interval is half-open)"
        )));
    }
    Ok(())
}

fn ttl_to_abs(ttl: Duration) -> i64 {
    if ttl.is_zero() {
        0
    } else {
        now_nanos().saturating_add(ttl.as_nanos() as i64)
    }
}

impl DB {
    /// Begin a transaction at the database's default isolation level,
    /// [`Options::default_isolation`](crate::Options::default_isolation)
    /// (`Snapshot` unless configured otherwise).
    pub fn begin(&self) -> Txn {
        self.begin_with_isolation(self.inner.opts.default_isolation)
    }

    /// Begin a transaction at a specific isolation level.
    pub fn begin_with_isolation(&self, level: IsolationLevel) -> Txn {
        self.begin_inner(level, false)
    }

    /// Begin a **pessimistic** transaction at the database's default isolation
    /// level (3.3), [`Options::default_isolation`](crate::Options::default_isolation)
    /// (`Snapshot` unless configured otherwise).
    ///
    /// See [`begin_pessimistic_with_isolation`](Self::begin_pessimistic_with_isolation)
    /// for what changes; everything else is [`begin`](Self::begin).
    pub fn begin_pessimistic(&self) -> Txn {
        self.begin_pessimistic_with_isolation(self.inner.opts.default_isolation)
    }

    /// Begin a **pessimistic** transaction: one that takes a point lock on
    /// every key it reads for update or writes, and **waits** for ownership
    /// instead of abort-retrying through optimistic validation (3.3).
    ///
    /// Opt-in, and off by default. Optimistic transactions are unchanged: they
    /// never take a lock, never wait for one, and at commit they validate
    /// exactly as before. Locks are advisory *pre-commit coordination* — MVCC
    /// remains the authority, so an ordinary optimistic writer that ignores the
    /// lock can still make a pessimistic transaction conflict.
    ///
    /// Three things change for the caller, and all three belong in an
    /// application's error handling:
    ///
    /// * **`put` can block.** It is an arena memcpy in an optimistic
    ///   transaction; here it may wait for another transaction's lock. Holding
    ///   a *foreign* lock (a `Mutex` of your own, say) across a `put` adds a
    ///   deadlock edge that wait-die does not cover — wait-die orders
    ///   transactions, not foreign locks.
    /// * **A conflict can surface from `put`, `merge` or `get_for_update`**,
    ///   not only from `commit`. Wait-die kills a transaction younger than the
    ///   lock's current holder immediately, with
    ///   [`Conflict`](crate::OndaError::Conflict); the caller retries with a
    ///   new transaction, exactly as it would after a commit conflict.
    /// * **At `Snapshot`, the transaction is no longer snapshot-isolated across
    ///   lock grants.** A grant refreshes the read snapshot — which is what
    ///   makes lock serialization actually prevent the abort — so reads taken
    ///   before an acquisition may be older than reads taken after it. Read
    ///   skew (G-single) becomes possible where snapshot isolation prevented
    ///   it. At `Serializable` the same situation becomes an earlier
    ///   `Conflict` instead, because the read set is revalidated before the
    ///   snapshot moves. [`RepeatableRead`](IsolationLevel::RepeatableRead)
    ///   never refreshes, so it keeps its snapshot — and can therefore still
    ///   lose an update it read before the grant.
    pub fn begin_pessimistic_with_isolation(&self, level: IsolationLevel) -> Txn {
        self.begin_inner(level, true)
    }

    fn begin_inner(&self, level: IsolationLevel, pessimistic: bool) -> Txn {
        let fixed = matches!(
            level,
            IsolationLevel::RepeatableRead
                | IsolationLevel::Snapshot
                | IsolationLevel::Serializable
        );
        // ReadCommitted floats on the read floor (read-your-own-writes);
        // fixed-snapshot levels pin the gap-free published watermark — but
        // never BELOW this thread's own last commit: a snapshot predating
        // the caller's own serial write makes the conflict check refuse
        // against itself (see `wait_visible_at_own_floor`). Gaps are
        // transient, so this waits them out rather than weakening the
        // conflict check. The pin is taken atomically with reading the
        // watermark (`acquire_fixed_snapshot`): reading it first and
        // registering it after would let a compaction choose a GC floor above
        // it in between and collect a version this snapshot must see.
        let read_seq = if fixed {
            self.inner.acquire_fixed_snapshot()
        } else {
            self.inner.read_floor_seq()
        };
        crate::db::snapshot_pin_hook();
        self.new_txn(level, pessimistic, fixed, read_seq)
    }

    /// A fixed-snapshot transaction over a pin the caller already registered
    /// at `read_seq` (managed mode's [`begin_at`](Self::begin_at)). The
    /// transaction owns the pin from here and releases it as any other.
    pub(crate) fn begin_pinned(&self, level: IsolationLevel, read_seq: u64) -> Txn {
        self.new_txn(level, false, true, read_seq)
    }

    /// The transaction value itself. `fixed` says `read_seq` is a registered
    /// pin, which the transaction then owns.
    fn new_txn(
        &self,
        level: IsolationLevel,
        pessimistic: bool,
        fixed: bool,
        read_seq: u64,
    ) -> Txn {
        Txn {
            db: self.inner.clone(),
            isolation: level,
            read_seq,
            fixed,
            snapshot_held: fixed,
            buf: take_buf(),
            writes: Vec::new(),
            write_index: None,
            write_index_min: WRITE_INDEX_MIN,
            range_writes: Vec::new(),
            read_set: HashSet::new(),
            read_log: Vec::new(),
            read_cfs: HashMap::new(),
            savepoints: Vec::new(),
            state: TxnState::Active,
            txn_id: self.inner.next_txn_id(),
            pessimistic,
            committed_at: None,
        }
    }

    /// Put a single key (auto-committed at ReadCommitted).
    pub fn put(
        &self,
        cf: &Arc<ColumnFamily>,
        key: &[u8],
        value: &[u8],
        ttl: Duration,
    ) -> Result<()> {
        let mut t = self.begin_with_isolation(IsolationLevel::ReadCommitted);
        t.put(cf, key, value, ttl)?;
        t.commit()
    }

    /// Get a single key at the latest committed sequence (raised to this
    /// thread's own last commit — read-your-own-writes).
    pub fn get(&self, cf: &Arc<ColumnFamily>, key: &[u8]) -> Result<Vec<u8>> {
        cf.get(key, self.inner.read_floor_seq())
    }

    /// [`get`](Self::get), **appending** the value to `out` instead of
    /// allocating one, so a caller can reuse one buffer across reads.
    ///
    /// Returns the value's length. On `NotFound` (missing, deleted, expired) or
    /// any error, `out` is exactly as it was. A hit performs no heap allocation
    /// beyond `out`'s own growth — the value is copied from the memtable's
    /// skiplist or the table's (cached) block straight into it — with one
    /// exception: a merge family's key whose newest version is an operand is
    /// folded by the operator, which produces a fresh value.
    pub fn get_into(&self, cf: &Arc<ColumnFamily>, key: &[u8], out: &mut Vec<u8>) -> Result<usize> {
        cf.get_into(key, self.inner.read_floor_seq(), out)
    }

    /// [`get`](Self::get), with the read path's [`PerfContext`] for this one
    /// operation.
    ///
    /// The counters are collected on the calling thread and cost nothing to the
    /// threads not measuring; see [`crate::perf`] for the thread-affinity rules.
    pub fn get_with_perf(
        &self,
        cf: &Arc<ColumnFamily>,
        key: &[u8],
    ) -> (Result<Vec<u8>>, PerfContext) {
        let scope = crate::perf::enter();
        let r = self.get(cf, key);
        (r, scope.finish())
    }

    /// Resolve many keys of one column family in a single pass.
    ///
    /// Returns one result per key, in input order, so `values.len() ==
    /// keys.len()`; an empty input yields an empty output. Duplicate keys keep
    /// their own positions and share the work underneath. Each result is what
    /// [`get`](Self::get) would have returned for that key — including
    /// [`OndaError::NotFound`] for a missing, deleted or TTL-expired key — with
    /// two differences that only a batch can have:
    ///
    /// * **One snapshot.** The whole batch reads at one sequence, against one
    ///   snapshot of the memtables and levels, with one clock reading for TTL.
    ///   A flush or compaction running concurrently cannot make two keys of the
    ///   same call disagree; N separate `get`s can.
    /// * **Isolated failures.** A table that fails to open or whose block fails
    ///   its checksum errors only the keys whose resolution needed it. A key a
    ///   strictly newer source had already resolved still returns its value,
    ///   where `get` propagates the error of every table it probes (it skips,
    ///   and so never fails on, only a table whose `max_seq` is at or below the
    ///   version it already holds).
    ///
    /// The win is deduplicated IO: candidate tables are opened and filtered
    /// once per table rather than once per key, and each distinct data block is
    /// fetched and decompressed once however many of the batch's keys land in
    /// it ([`PerfContext::multiget_blocks_deduped`] counts the savings). Bloom
    /// membership and the index binary search are inherently per key and stay
    /// per key.
    ///
    /// ```no_run
    /// # use ondadb::{DB, Options, ColumnFamilyConfig};
    /// # let db = DB::open(Options::new("/tmp/db")).unwrap();
    /// # let cf = db.create_column_family("default", ColumnFamilyConfig::default()).unwrap();
    /// for (key, value) in ["a".as_bytes(), b"b"].iter().zip(db.multi_get(&cf, &[b"a", b"b"])) {
    ///     match value {
    ///         Ok(v) => println!("{key:?} = {v:?}"),
    ///         Err(e) => println!("{key:?}: {e}"),
    ///     }
    /// }
    /// ```
    pub fn multi_get(&self, cf: &Arc<ColumnFamily>, keys: &[&[u8]]) -> Vec<Result<Vec<u8>>> {
        cf.multi_get(keys, self.inner.read_floor_seq())
    }

    /// [`multi_get`](Self::multi_get), with the read path's [`PerfContext`] for
    /// the batch as a whole.
    pub fn multi_get_with_perf(
        &self,
        cf: &Arc<ColumnFamily>,
        keys: &[&[u8]],
    ) -> (Vec<Result<Vec<u8>>>, PerfContext) {
        let scope = crate::perf::enter();
        let r = self.multi_get(cf, keys);
        (r, scope.finish())
    }

    /// Delete a single key (auto-committed at ReadCommitted).
    pub fn delete(&self, cf: &Arc<ColumnFamily>, key: &[u8]) -> Result<()> {
        let mut t = self.begin_with_isolation(IsolationLevel::ReadCommitted);
        t.delete(cf, key)?;
        t.commit()
    }

    /// Delete every key in the half-open comparator interval `[start, end)`
    /// (auto-committed at ReadCommitted).
    ///
    /// One record, whatever the interval covers — the point of the feature. The
    /// deletion is recorded at a single sequence number and masks every key in
    /// the range written **at or below** it; a later write to a covered key is
    /// visible again, exactly as it would be after a point tombstone.
    ///
    /// `end` is never itself deleted. Both bounds must be non-empty and
    /// `start` must sort strictly before `end` under `cf`'s comparator;
    /// anything else is [`OndaError::InvalidArgs`].
    ///
    /// The database must have durably enabled
    /// [`CAP_RANGE_DELETES`](crate::format::CAP_RANGE_DELETES) — see
    /// [`DB::enable_format_capabilities`] — before the first call. Enabling it
    /// is one-way and makes the database unreadable by binaries older than 1.2.
    ///
    /// A commit containing a range delete takes the database-wide commit lock
    /// even at [`IsolationLevel::ReadCommitted`], so its span check and its
    /// installation are atomic against every conflict-checking commit. Range
    /// commits are therefore measurably more expensive than point commits; they
    /// are meant to be rare and bulk.
    pub fn delete_range(&self, cf: &Arc<ColumnFamily>, start: &[u8], end: &[u8]) -> Result<()> {
        let mut t = self.begin_with_isolation(IsolationLevel::ReadCommitted);
        t.delete_range(cf, start, end)?;
        t.commit()
    }

    /// Append a merge operand for `key` (auto-committed at ReadCommitted).
    ///
    /// The point of the feature: this is one append, with no read of the
    /// current value and no conflict window around it, where the equivalent
    /// read-modify-write costs a snapshot `get` plus a write-write conflict
    /// check. `cf` must have been created with a
    /// [`merge_operator_name`](crate::ColumnFamilyConfig::merge_operator_name).
    pub fn merge(&self, cf: &Arc<ColumnFamily>, key: &[u8], operand: &[u8]) -> Result<()> {
        let mut t = self.begin_with_isolation(IsolationLevel::ReadCommitted);
        t.merge(cf, key, operand)?;
        t.commit()
    }
}

impl Txn {
    /// Buffer one write, taking its point lock first in pessimistic mode.
    ///
    /// **Upgrade on write**: any buffered write to a key this transaction does
    /// not already hold acquires its lock here, at buffer time, not at commit.
    /// That is what makes the lock cover the whole read-modify-write window
    /// rather than the instant of the commit, and it is why this is fallible
    /// where it used to return `()`.
    fn buffer(
        &mut self,
        cf: &Arc<ColumnFamily>,
        key: &[u8],
        value: &[u8],
        ttl: i64,
        kind: u64,
    ) -> Result<()> {
        if self.pessimistic {
            self.lock_key(cf, key)?;
        }
        let koff = self.buf.len();
        self.buf.extend_from_slice(key);
        let voff = self.buf.len();
        self.buf.extend_from_slice(value);
        self.push_write(WriteEntry {
            cf: cf.clone(),
            key: (koff, key.len()),
            value: (voff, value.len()),
            ttl,
            kind,
        });
        Ok(())
    }

    /// Append `w` to the buffer, keeping `range_writes` and a built
    /// `write_index` current. Every buffered write goes through here.
    fn push_write(&mut self, w: WriteEntry) {
        if w.is_range() {
            self.range_writes.push(self.writes.len());
        }
        if let Some(index) = &mut self.write_index {
            index.push(&self.buf, &w);
        }
        self.writes.push(w);
    }

    /// Empty the buffer's bookkeeping: `writes`, `range_writes` and the index.
    /// (The arena itself is each caller's business.)
    fn clear_writes(&mut self) {
        self.writes.clear();
        self.write_index = None;
        self.range_writes.clear();
    }

    /// Build `write_index` if the buffer has grown large enough to want one.
    /// Called by the `&mut` point-read entry points before they look anything
    /// up; the lookups themselves use the index when it exists and scan when
    /// it does not, so both paths answer identically.
    #[inline]
    fn ensure_write_index(&mut self) {
        if self.write_index.is_none() && self.writes.len() >= self.write_index_min {
            self.write_index = Some(WriteIndex::build(&self.buf, &self.writes));
        }
    }

    /// Pin the buffer length from which point reads index the buffer: 0
    /// indexes every buffer, `usize::MAX` none. Lets tests run one script
    /// through both lookup paths; not part of the API.
    #[doc(hidden)]
    pub fn set_write_index_min_for_tests(&mut self, min: usize) {
        self.write_index_min = min;
        if self.writes.len() < min {
            self.write_index = None;
        }
    }

    /// Position of the newest buffered point write (put, delete, single
    /// delete or merge operand) on `key` in column family `id`.
    fn newest_point_write(&self, id: usize, key: &[u8]) -> Option<usize> {
        let matches = |w: &WriteEntry| {
            !w.is_range() && cf_id(&w.cf) == id && buf_slice(&self.buf, w.key) == key
        };
        match &self.write_index {
            Some(index) => {
                let mut at = *index.newest.get(&write_hash(id, key))?;
                while at != NO_WRITE {
                    if matches(&self.writes[at]) {
                        return Some(at);
                    }
                    at = index.prev[at];
                }
                None
            }
            None => self.writes.iter().rposition(matches),
        }
    }

    /// The range deletes this transaction has buffered, as `(cf, start, end)`
    /// borrowed from the arena.
    fn buffered_ranges(
        &self,
    ) -> impl std::iter::Iterator<Item = (&Arc<ColumnFamily>, &[u8], &[u8])> {
        self.range_writes.iter().map(move |&at| {
            let w = &self.writes[at];
            (
                &w.cf,
                buf_slice(&self.buf, w.key),
                buf_slice(&self.buf, w.value),
            )
        })
    }

    /// Take (or wait for) the point lock on `key`, then refresh the snapshot if
    /// this transaction's level says a grant should move it.
    ///
    /// Only ever reached from a pessimistic transaction.
    fn lock_key(&mut self, cf: &Arc<ColumnFamily>, key: &[u8]) -> Result<()> {
        // A grant moves the read sequence; in managed mode that sequence is
        // the sequencer's to choose, and `commit_at` refuses the transaction
        // anyway. Refused here so the caller learns it at the first lock
        // rather than after doing the work.
        if self.db.managed() {
            return Err(OndaError::InvalidArgs(
                "pessimistic transactions are not supported in managed sequence mode".into(),
            ));
        }
        // The DURABLE column-family id, not `cf_id`'s pointer identity: a
        // family dropped and recreated reuses the allocation, and this is also
        // the id 3.2's reservation registry uses, so the two subsystems index
        // one space.
        match self.db.txn_locks.acquire(self.txn_id, cf.id(), key)? {
            // A grant: adopt what the outgoing owner published.
            Some(stamp) => self.refresh_snapshot(stamp),
            // Re-entrant. Nothing changed hands, so there is nothing to refresh
            // onto — and at `Serializable` the refresh revalidates the whole
            // read set, which a second write to a key already held must not pay
            // for on every call.
            None => Ok(()),
        }
    }

    /// Adopt a new read snapshot on a lock grant (3.3).
    ///
    /// Without this the feature buys nothing at the fixed levels: holding a
    /// lock does not move `read_seq`, so a transaction that waits politely for
    /// the hot key, is granted it, and commits still finds
    /// `peek_seq(key) > read_seq` and aborts on the very write it waited for.
    ///
    /// `stamp` is the sequence the outgoing owner committed at, or 0.
    ///
    /// Four steps, in this order:
    ///
    /// 1. Wait (bounded) for publication to reach `stamp`. Publication is
    ///    gap-free (invariant 5), so the wait is transient by construction and
    ///    the bound only guards a torn process — the same wait as
    ///    `wait_visible_at_own_floor` (`DbInner::wait_visible_at`).
    /// 2. Pin the candidate snapshot, `acquire_visible_snapshot()` — atomic
    ///    with reading the watermark — while the old one is still held, so
    ///    `oldest_snapshot()` never transiently jumps forward and lets
    ///    compaction GC a version this transaction still needs.
    /// 3. At `Serializable`, revalidate the read set against the **old**
    ///    snapshot. This is what makes the refresh sound: the reads are proven
    ///    unchanged at the new snapshot, so it is as if they had all happened
    ///    there. A changed read-set key returns `Conflict` now rather than
    ///    silently validating under an adopted snapshot. Validation must come
    ///    *after* step 2: a write validated-then-pinned could land in between,
    ///    below the adopted `read_seq`, where the commit-time check misses it.
    /// 4. Adopt the new snapshot and release the old one (or, if it did not
    ///    move or validation failed, release the candidate).
    ///
    /// `RepeatableRead` does not refresh: it runs no validation, so it has no
    /// conflict to avoid, and refreshing would break the one thing its contract
    /// promises. `ReadCommitted`/`ReadUncommitted` hold no snapshot at all.
    fn refresh_snapshot(&mut self, stamp: u64) -> Result<()> {
        if !matches!(
            self.isolation,
            IsolationLevel::Snapshot | IsolationLevel::Serializable
        ) {
            return Ok(());
        }
        self.db.wait_visible_at(stamp);
        // Pin the candidate snapshot *before* validating: every write at or
        // below `new_seq` is then already in the store, where the validation
        // against the old `read_seq` sees it, and every later write lands above
        // the adopted `read_seq`, where commit-time validation sees it.
        // Validating first and reading the watermark after left a window in
        // which a write to a read-set key was folded into the new snapshot
        // unvalidated. The pin is atomic with the watermark read, and the old
        // snapshot stays held until the new one is adopted, so
        // `oldest_snapshot()` never jumps past either.
        let new_seq = self.db.acquire_visible_snapshot();
        crate::db::snapshot_pin_hook();
        if self.isolation == IsolationLevel::Serializable {
            if let Err(e) = self.validate_read_conflicts() {
                self.db.release_snapshot(new_seq);
                return Err(e);
            }
        }
        if new_seq > self.read_seq && self.snapshot_held {
            let old = self.read_seq;
            self.read_seq = new_seq;
            self.db.release_snapshot(old);
        } else {
            self.db.release_snapshot(new_seq);
        }
        Ok(())
    }

    /// Take (or wait for) the lock on `key`, then read it (3.3).
    ///
    /// At `Snapshot` and `Serializable` the grant refreshes this transaction's
    /// snapshot — see
    /// [`DB::begin_pessimistic_with_isolation`](crate::DB::begin_pessimistic_with_isolation)
    /// for what that costs and buys. Returns
    /// [`Conflict`](OndaError::Conflict) if wait-die kills this transaction, or
    /// if the refresh's read-set revalidation fails at `Serializable`.
    ///
    /// Refused with [`InvalidArgs`](OndaError::InvalidArgs) on an optimistic
    /// transaction: there is no lock to take, and silently degrading to `get`
    /// would hand back a value the caller believes is protected.
    pub fn get_for_update(&mut self, cf: &Arc<ColumnFamily>, key: &[u8]) -> Result<Vec<u8>> {
        if self.state != TxnState::Active {
            return Err(OndaError::InvalidArgs(
                "transaction already finished".into(),
            ));
        }
        if !self.pessimistic {
            return Err(OndaError::InvalidArgs(
                "get_for_update requires a transaction begun with DB::begin_pessimistic \
                 or DB::begin_pessimistic_with_isolation"
                    .into(),
            ));
        }
        // BEFORE the read, and therefore before `get`'s buffered-write scan:
        // that scan returns early for a key this transaction already wrote, and
        // acquiring after it would let a transaction read a key it wrote
        // without ever holding the key's lock.
        self.lock_key(cf, key)?;
        self.get(cf, key)
    }

    /// Buffer a range delete of `[start, end)`.
    ///
    /// Validation is here rather than at commit because every failure mode is a
    /// property of the call alone: reversed or empty bounds, and the capability.
    /// The one check that *cannot* live here — a point write of this
    /// transaction landing inside this span — needs the whole write set and is
    /// made at commit ([`Txn::check_own_range_overlap`]).
    ///
    /// **Takes no lock, even in a pessimistic transaction (3.3).** What a range
    /// delete needs is a lock on the *interval*, and span locks are v2; a point
    /// lock on the start bound would protect one key and read as if it
    /// protected the span, which is worse than protecting nothing. So a
    /// pessimistic transaction that issues a range delete is, for that span,
    /// an ordinary optimistic writer: the span index decides its conflicts at
    /// commit exactly as it always has. This is also why `delete_range` does
    /// not go through [`buffer`](Self::buffer).
    pub fn delete_range(&mut self, cf: &Arc<ColumnFamily>, start: &[u8], end: &[u8]) -> Result<()> {
        if self.state != TxnState::Active {
            return Err(OndaError::InvalidArgs(
                "transaction already finished".into(),
            ));
        }
        validate_range_bounds(&self.db, cf, start, end)?;
        let soff = self.buf.len();
        self.buf.extend_from_slice(start);
        let eoff = self.buf.len();
        self.buf.extend_from_slice(end);
        self.push_write(WriteEntry {
            cf: cf.clone(),
            key: (soff, start.len()),
            value: (eoff, end.len()),
            ttl: 0,
            kind: crate::format::KIND_RANGE_DELETE,
        });
        Ok(())
    }

    /// Newest buffered range delete covering `key` in `cf`, if any.
    ///
    /// Read-your-writes for range deletes: a key covered by a span this
    /// transaction has buffered reads as absent, exactly as a buffered point
    /// tombstone does. One `any` over `range_writes`, which is empty for every
    /// transaction that never called `delete_range` — the point writes are
    /// never walked.
    fn own_range_covers(&self, cf: &Arc<ColumnFamily>, key: &[u8]) -> bool {
        let id = cf_id(cf);
        let cmp = cf.comparator();
        self.buffered_ranges().any(|(c, start, end)| {
            cf_id(c) == id && cmp.compare(start, key).is_le() && cmp.compare(end, key).is_gt()
        })
    }

    /// Reject a buffered point write that falls inside one of this
    /// transaction's own range spans.
    ///
    /// **Precise, not conservative**: `put(a)` beside `delete_range(m..z)` is
    /// accepted; only an actual containment is refused.
    ///
    /// The reason is write *ordering*, not ties.
    /// [`deduplicated_write_order`](Self::deduplicated_write_order) gives a key
    /// the slot of its **first** insertion while taking its **last** value, so
    /// `put(k,v1); delete_range(k..z); put(k,v2)` would put the range at a
    /// higher sequence than the put and mask `v2` — a value the caller wrote
    /// *after* the range delete. Sequences inside one commit are distinct by
    /// construction (`apply_prepared` assigns `start + slot`), so this is the
    /// only hazard, and v1 refuses it outright. A managed commit
    /// ([`commit_at`](Self::commit_at)) depends on the refusal for more: its
    /// records share one sequence, and a point write under a span of the same
    /// sequence would have no order against it at all.
    fn check_own_range_overlap(&self) -> Result<()> {
        for w in self.writes.iter().filter(|w| !w.is_range()) {
            let key = buf_slice(&self.buf, w.key);
            let id = cf_id(&w.cf);
            let cmp = w.cf.comparator();
            for (c, start, end) in self.buffered_ranges() {
                if cf_id(c) == id
                    && cmp.compare(start, key).is_le()
                    && cmp.compare(end, key).is_gt()
                {
                    return Err(OndaError::InvalidArgs(format!(
                        "write to key {key:?} falls inside this transaction's own \
                         range delete [{start:?}, {end:?}); v1 rejects the \
                         combination because the range would be ordered after \
                         the key's first write and could mask a later one"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Buffer a put.
    pub fn put(
        &mut self,
        cf: &Arc<ColumnFamily>,
        key: &[u8],
        value: &[u8],
        ttl: Duration,
    ) -> Result<()> {
        if self.state != TxnState::Active {
            return Err(OndaError::InvalidArgs(
                "transaction already finished".into(),
            ));
        }
        self.buffer(cf, key, value, ttl_to_abs(ttl), crate::format::KIND_PUT)
    }

    /// Buffer a delete (tombstone).
    pub fn delete(&mut self, cf: &Arc<ColumnFamily>, key: &[u8]) -> Result<()> {
        if self.state != TxnState::Active {
            return Err(OndaError::InvalidArgs(
                "transaction already finished".into(),
            ));
        }
        self.buffer(cf, key, &[], 0, crate::format::KIND_DELETE)
    }

    /// Buffer a single-delete marker for format compatibility. It currently
    /// has conservative ordinary-tombstone semantics; compaction does not yet
    /// implement the single-delete collapse optimization.
    pub fn single_delete(&mut self, cf: &Arc<ColumnFamily>, key: &[u8]) -> Result<()> {
        if self.state != TxnState::Active {
            return Err(OndaError::InvalidArgs(
                "transaction already finished".into(),
            ));
        }
        self.buffer(cf, key, &[], 0, crate::format::KIND_SINGLE_DELETE)
    }

    /// Buffer a merge operand for `key`.
    ///
    /// Operands compose rather than replace: the value a reader sees is
    /// `full_merge(key, base, operands-oldest-first)`. A merge conflicts
    /// exactly like a write on the same key under
    /// [`Snapshot`](crate::IsolationLevel::Snapshot) and
    /// [`Serializable`](crate::IsolationLevel::Serializable) — it *is* a write,
    /// and conflict detection reads the newest sequence of the key without
    /// looking at kinds at all.
    ///
    /// Operands carry no TTL in v1: a per-operand expiry would resurrect the
    /// base it was folded into.
    pub fn merge(&mut self, cf: &Arc<ColumnFamily>, key: &[u8], operand: &[u8]) -> Result<()> {
        if self.state != TxnState::Active {
            return Err(OndaError::InvalidArgs(
                "transaction already finished".into(),
            ));
        }
        if cf.merge_op().is_none() {
            return Err(OndaError::InvalidArgs(format!(
                "column family {:?} has no merge operator; set \
                 ColumnFamilyConfig::merge_operator_name when creating it",
                cf.name()
            )));
        }
        if !cf.merge_writes_enabled() {
            // Unreachable through `create_column_family`, which takes the
            // capability before the family exists; a read-only handle is the
            // one way to hold an operator without the permission to write one.
            return Err(OndaError::ReadOnly(
                "merge operands require CAP_MERGE_OPERANDS, which this database has not enabled"
                    .into(),
            ));
        }
        // A merge takes the key's lock in pessimistic mode, like any other
        // write, and the reason is that in this engine a merge *is* a write for
        // conflict purposes: `validate_write_conflicts` walks the whole write
        // order without looking at kinds, so an unlocked merge on a hot key
        // aborts at commit exactly as an unlocked put would. Exempting it would
        // hand the caller a pessimistic transaction that still loses the race
        // it opted in to avoid. (Operands do commute, so if
        // `validate_write_conflicts` ever stops checking them, this lock should
        // go with it — the two decisions are the same decision.)
        self.buffer(cf, key, operand, 0, crate::format::KIND_MERGE)
    }

    /// This transaction's buffered chain for `key` in column family `id`, in
    /// write order: the last base it buffered (if any) and every operand
    /// buffered after that base.
    ///
    /// `None` means the buffer says nothing about the key. `Some((None, ops))`
    /// means the buffer holds only operands, so the base still has to come from
    /// the store — which is exactly "overlay merges append to the buffered
    /// chain ahead of the committed ones".
    #[allow(clippy::type_complexity)]
    fn buffered_chain(&self, id: usize, key: &[u8]) -> Option<BufferedChain> {
        if let Some(index) = &self.write_index {
            return self.indexed_chain(index, id, key);
        }
        let mut seen = false;
        let mut base: Option<Option<Vec<u8>>> = None;
        let mut operands: Vec<Vec<u8>> = Vec::new();
        for w in &self.writes {
            // A range delete is an interval, not a version of its start bound:
            // matching it here read the *end* bound back as the key's value.
            // Its coverage is `own_range_covers`' job.
            if w.is_range() || cf_id(&w.cf) != id || buf_slice(&self.buf, w.key) != key {
                continue;
            }
            seen = true;
            if w.is_merge() {
                operands.push(buf_slice(&self.buf, w.value).to_vec());
            } else if w.tombstone() {
                base = Some(None);
                operands.clear();
            } else {
                base = Some(Some(buf_slice(&self.buf, w.value).to_vec()));
                operands.clear();
            }
        }
        seen.then_some(BufferedChain { base, operands })
    }

    /// [`buffered_chain`](Self::buffered_chain) through the index: walk the
    /// key's writes newest first, collecting operands until the first base,
    /// so the cost is the key's own chain rather than the whole buffer.
    fn indexed_chain(&self, index: &WriteIndex, id: usize, key: &[u8]) -> Option<BufferedChain> {
        let mut at = *index.newest.get(&write_hash(id, key))?;
        let mut seen = false;
        let mut base: Option<Option<Vec<u8>>> = None;
        let mut operands: Vec<Vec<u8>> = Vec::new();
        while at != NO_WRITE {
            let w = &self.writes[at];
            at = index.prev[at];
            if cf_id(&w.cf) != id || buf_slice(&self.buf, w.key) != key {
                continue;
            }
            seen = true;
            if w.is_merge() {
                operands.push(buf_slice(&self.buf, w.value).to_vec());
                continue;
            }
            base = Some(if w.tombstone() {
                None
            } else {
                Some(buf_slice(&self.buf, w.value).to_vec())
            });
            break;
        }
        // Collected newest first; the fold wants them oldest first.
        operands.reverse();
        seen.then_some(BufferedChain { base, operands })
    }

    /// Record that this transaction is about to read `key` from the store, and
    /// return the sequence to read it at.
    ///
    /// Under [`IsolationLevel::Serializable`] that record is the read set
    /// commit-time validation replays; under every other level it is a no-op.
    fn note_store_read(&mut self, cf: &Arc<ColumnFamily>, id: usize, key: &[u8]) -> u64 {
        if self.isolation == IsolationLevel::Serializable {
            let read = (id, key.to_vec());
            if self.read_set.insert(read.clone()) {
                self.read_log.push(read);
            }
            self.read_cfs.entry(id).or_insert_with(|| cf.clone());
        }
        if self.fixed {
            self.read_seq
        } else {
            self.db.read_floor_seq()
        }
    }

    /// Fold a buffered operand chain onto `committed`, the value the store
    /// resolves to (already folded over the committed operands, if any).
    fn fold_buffered(
        cf: &Arc<ColumnFamily>,
        key: &[u8],
        committed: Option<&[u8]>,
        operands: &[Vec<u8>],
    ) -> Result<Vec<u8>> {
        let op = cf.merge_op().expect("caller checked the operator");
        let refs: Vec<&[u8]> = operands.iter().map(Vec::as_slice).collect();
        op.full_merge(key, committed, &refs).map_err(|e| {
            OndaError::Corruption(format!(
                "merge operator {:?} failed for key {:?}: {e}",
                op.name(),
                String::from_utf8_lossy(key)
            ))
        })
    }

    /// Read a key, honoring the transaction's own buffered writes.
    pub fn get(&mut self, cf: &Arc<ColumnFamily>, key: &[u8]) -> Result<Vec<u8>> {
        self.ensure_write_index();
        let id = cf_id(cf);
        // Read-your-writes on a merge family: the buffered chain is resolved
        // first, and only a chain with no buffered base still needs the store —
        // in which case this *is* a read of the store and is recorded as one.
        if cf.merge_op().is_some() {
            if let Some(chain) = self.buffered_chain(id, key) {
                if chain.operands.is_empty() {
                    return match chain.base.expect("a chain with no operand has a base") {
                        Some(value) => Ok(value),
                        None => Err(OndaError::NotFound),
                    };
                }
                if let Some(base) = chain.base {
                    return Self::fold_buffered(cf, key, base.as_deref(), &chain.operands);
                }
                let rs = self.note_store_read(cf, id, key);
                let committed = match cf.get(key, rs) {
                    Ok(value) => Some(value),
                    Err(OndaError::NotFound) => None,
                    Err(e) => return Err(e),
                };
                return Self::fold_buffered(cf, key, committed.as_deref(), &chain.operands);
            }
        }
        match self.plan_point_read(cf, id, key) {
            PlannedRead::Buffered(r) => Ok(buf_slice(&self.buf, r).to_vec()),
            PlannedRead::Missing => Err(OndaError::NotFound),
            PlannedRead::Store(rs) => cf.get(key, rs),
        }
    }

    /// [`get`](Self::get), **appending** the value to `out` instead of
    /// allocating one; see [`DB::get_into`](crate::DB::get_into). Returns the
    /// value's length; on `NotFound` or an error `out` is unchanged.
    ///
    /// A value this transaction buffered is copied straight out of its arena.
    /// A merge family's key with buffered operands resolves through
    /// [`get`](Self::get) — the fold produces a fresh value regardless.
    pub fn get_into(&mut self, cf: &Arc<ColumnFamily>, key: &[u8], out: &mut Vec<u8>) -> Result<usize> {
        self.ensure_write_index();
        let id = cf_id(cf);
        if cf.merge_op().is_some() && self.buffered_chain(id, key).is_some() {
            let value = self.get(cf, key)?;
            out.extend_from_slice(&value);
            return Ok(value.len());
        }
        match self.plan_point_read(cf, id, key) {
            PlannedRead::Buffered(r) => {
                let value = buf_slice(&self.buf, r);
                out.extend_from_slice(value);
                Ok(value.len())
            }
            PlannedRead::Missing => Err(OndaError::NotFound),
            PlannedRead::Store(rs) => cf.get_into(key, rs, out),
        }
    }

    /// Everything a point read decides before it touches the store: the
    /// buffer (last write wins), this transaction's own range deletes, the
    /// `Serializable` read set, and the read sequence. Shared by `get` and
    /// `get_into` so the two cannot disagree.
    fn plan_point_read(&mut self, cf: &Arc<ColumnFamily>, id: usize, key: &[u8]) -> PlannedRead {
        // Read-your-writes: the latest buffered write wins.
        if let Some(at) = self.newest_point_write(id, key) {
            let w = &self.writes[at];
            if w.tombstone() {
                return PlannedRead::Missing;
            }
            return PlannedRead::Buffered(w.value);
        }
        // Read-your-writes for range deletes. Reached only when no buffered
        // point write matched: own-write overlap is rejected at commit, so the
        // two can never both apply to one key.
        if self.own_range_covers(cf, key) {
            return PlannedRead::Missing;
        }
        if self.isolation == IsolationLevel::Serializable {
            let read = (id, key.to_vec());
            if self.read_set.insert(read.clone()) {
                self.read_log.push(read);
            }
            self.read_cfs.entry(id).or_insert_with(|| cf.clone());
        }
        PlannedRead::Store(if self.fixed {
            self.read_seq
        } else {
            self.db.read_floor_seq()
        })
    }

    /// [`get`](Self::get), with the read path's [`PerfContext`] for this one
    /// operation.
    pub fn get_with_perf(
        &mut self,
        cf: &Arc<ColumnFamily>,
        key: &[u8],
    ) -> (Result<Vec<u8>>, PerfContext) {
        let scope = crate::perf::enter();
        let r = self.get(cf, key);
        (r, scope.finish())
    }

    /// [`DB::multi_get`](crate::DB::multi_get), honoring this transaction's own
    /// buffered writes.
    ///
    /// A key the transaction has written resolves from the buffer alone
    /// (last write wins, as in [`get`](Self::get)) and never reaches the store;
    /// the rest are resolved as one batch at the transaction's read sequence.
    /// Under [`IsolationLevel::Serializable`] this records exactly the read-set
    /// entries N [`get`](Self::get)s of the same keys would have — buffered
    /// keys excluded, since reading one's own write is not a read of the store.
    pub fn multi_get(&mut self, cf: &Arc<ColumnFamily>, keys: &[&[u8]]) -> Vec<Result<Vec<u8>>> {
        self.ensure_write_index();
        let id = cf_id(cf);
        // A merge family's buffer can hold operands that still need the store's
        // base, which the "buffered or pending, never both" split below cannot
        // express. Resolving those keys one by one loses the batch's block
        // dedup but keeps its semantics identical to N `get`s — and a batch
        // over a family with no operator is untouched.
        if cf.merge_op().is_some() && !self.writes.is_empty() {
            return keys.iter().map(|key| self.get(cf, key)).collect();
        }
        let mut out: Vec<Option<Result<Vec<u8>>>> = (0..keys.len()).map(|_| None).collect();
        // Indices still to resolve from the store, and their keys — built in
        // input order so the batch's results scatter straight back.
        let mut pending_idx: Vec<usize> = Vec::new();
        let mut pending: Vec<&[u8]> = Vec::new();

        for (i, key) in keys.iter().enumerate() {
            // Read-your-writes: the latest buffered write wins.
            if let Some(at) = self.newest_point_write(id, key) {
                let w = &self.writes[at];
                out[i] = Some(if w.tombstone() {
                    Err(OndaError::NotFound)
                } else {
                    Ok(buf_slice(&self.buf, w.value).to_vec())
                });
                continue;
            }
            if self.own_range_covers(cf, key) {
                out[i] = Some(Err(OndaError::NotFound));
                continue;
            }
            if self.isolation == IsolationLevel::Serializable {
                let read = (id, key.to_vec());
                if self.read_set.insert(read.clone()) {
                    self.read_log.push(read);
                }
                self.read_cfs.entry(id).or_insert_with(|| cf.clone());
            }
            pending_idx.push(i);
            pending.push(key);
        }

        let rs = if self.fixed {
            self.read_seq
        } else {
            self.db.read_floor_seq()
        };
        for (i, r) in pending_idx.into_iter().zip(cf.multi_get(&pending, rs)) {
            out[i] = Some(r);
        }
        out.into_iter()
            .map(|r| r.expect("every position is resolved from the buffer or the batch"))
            .collect()
    }

    /// [`multi_get`](Self::multi_get), with the read path's [`PerfContext`] for
    /// the batch as a whole.
    pub fn multi_get_with_perf(
        &mut self,
        cf: &Arc<ColumnFamily>,
        keys: &[&[u8]],
    ) -> (Vec<Result<Vec<u8>>>, PerfContext) {
        let scope = crate::perf::enter();
        let r = self.multi_get(cf, keys);
        (r, scope.finish())
    }

    /// Create a snapshot iterator over `cf` that includes this transaction's
    /// buffered writes.
    pub fn new_iterator(&self, cf: &Arc<ColumnFamily>) -> Iterator {
        self.new_iterator_bounded(cf, std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
    }

    /// Like [`new_iterator`](Self::new_iterator), with declared key bounds.
    ///
    /// SSTables whose key range lies entirely outside `[lower, upper]` are
    /// skipped at construction — for a scan touching a narrow key range this
    /// avoids opening (and seeking, i.e. reading a block of) every table in
    /// every level. The iterator also terminates at the bounds: forward
    /// iteration goes invalid at the first key past `upper`, backward at the
    /// first key below `lower`. Seeking outside the declared bounds yields
    /// unspecified (but memory-safe) results.
    pub fn new_iterator_bounded(
        &self,
        cf: &Arc<ColumnFamily>,
        lower: std::ops::Bound<&[u8]>,
        upper: std::ops::Bound<&[u8]>,
    ) -> Iterator {
        // A floating (read-committed) scan holds a transient pin while the
        // iterator is built: once built, the iterator owns its tables and
        // memtables, but until then a compaction could collect a version its
        // freshly read floor is entitled to.
        let (rs, _pin) = if self.fixed {
            (self.read_seq, None)
        } else {
            let (rs, pin) = self.db.pin_read_floor();
            (rs, Some(pin))
        };
        crate::db::snapshot_pin_hook();
        let id = cf_id(cf);
        // Read-only transactions (the overwhelmingly common case for scans)
        // must not construct a throwaway overlay memtable per iterator.
        let overlay: Option<Arc<Memtable>> = if self.writes.is_empty() {
            None
        } else {
            let bounds = OverlayBounds {
                cmp: cf.comparator(),
                lower,
                upper,
            };
            let built = if cf.merge_op().is_some() {
                self.merge_overlay(cf, id, rs, &bounds)
            } else {
                Ok(self.plain_overlay(cf, id, rs, &bounds))
            };
            match built {
                Ok(overlay) => overlay,
                Err(error) => return Iterator::failed(cf.comparator().clone(), error),
            }
        };
        cf.new_iterator(rs, overlay, (lower, upper))
    }

    /// Build the overlay memtable for a scan over a family without a merge
    /// operator: this transaction's writes of the family that `bounds` can
    /// reach, at `rs`, one version per key: its last write.
    ///
    /// Only reachable writes are copied — the iterator never yields a key
    /// outside its bounds, and copying the rest cost every scan in a large
    /// transaction O(all its writes) of inserts (wavesdb f5a5dc4). The pass
    /// itself is still O(buffer): the buffer is in write order and has no
    /// key-ordered index to seek, but an unreachable write costs one or two
    /// comparisons and no allocation.
    fn plain_overlay(
        &self,
        cf: &Arc<ColumnFamily>,
        id: usize,
        rs: u64,
        bounds: &OverlayBounds<'_>,
    ) -> Option<Arc<Memtable>> {
        let mut mem: Option<Arc<Memtable>> = None;
        // Newest first, one version per key: every overlay entry shares `rs`,
        // and a memtable's `(key, seq)` must be unique — the arena memtable
        // keeps a duplicate as a second node rather than replacing the first,
        // and a backward scan then surfaced the key's *first* buffered write.
        let mut seen: HashSet<&[u8]> = HashSet::new();
        for w in self.writes.iter().rev() {
            if cf_id(&w.cf) != id {
                continue;
            }
            let key = buf_slice(&self.buf, w.key);
            if w.is_range() {
                let end = buf_slice(&self.buf, w.value);
                if bounds.may_cover(key, end) {
                    // At `rs`, so the overlay's spans mask what the transaction
                    // can already see plus its own writes.
                    mem.get_or_insert_with(|| Memtable::new(cf.comparator().clone()))
                        .add_range(key, end, rs);
                }
            } else if bounds.contains(key) && seen.insert(key) {
                mem.get_or_insert_with(|| Memtable::new(cf.comparator().clone()))
                    .put_ref(key, buf_slice(&self.buf, w.value), rs, w.ttl, w.kind);
            }
        }
        mem
    }

    /// Build the overlay memtable for a scan over a merge family, from the
    /// writes `bounds` can reach (see [`plain_overlay`](Self::plain_overlay)).
    ///
    /// Every buffered write of this transaction lands at the same sequence
    /// (`rs`), which is what makes last-write-wins work for puts — the memtable
    /// simply overwrites the internal key. Operands cannot share a sequence
    /// that way: they compose, so a second one at the same key would replace
    /// the first instead of extending the chain. So the buffered chain is
    /// **pre-folded** here, one point read per key the transaction merged, and
    /// the overlay carries a single ordinary put per key. That keeps the merge
    /// iterator free of any overlay special case, at the cost of those reads —
    /// which the scan would have paid anyway.
    ///
    /// Bounding is per key, so a merged key inside the bounds keeps its whole
    /// chain. The chains are built in the same single pass, with the same
    /// rule as [`buffered_chain`](Self::buffered_chain): the last base, then
    /// every operand after it.
    fn merge_overlay(
        &self,
        cf: &Arc<ColumnFamily>,
        id: usize,
        rs: u64,
        bounds: &OverlayBounds<'_>,
    ) -> Result<Option<Arc<Memtable>>> {
        // Keys this transaction merged, in first-merge order, and their chains.
        // Byte equality, as `buffered_chain` and the point-read path use.
        let mut merged: HashMap<&[u8], usize> = HashMap::new();
        let mut reached: Vec<&WriteEntry> = Vec::new();
        for w in &self.writes {
            if cf_id(&w.cf) != id {
                continue;
            }
            let key = buf_slice(&self.buf, w.key);
            let reachable = if w.is_range() {
                bounds.may_cover(key, buf_slice(&self.buf, w.value))
            } else {
                bounds.contains(key)
            };
            if !reachable {
                continue;
            }
            if w.is_merge() {
                let next = merged.len();
                merged.entry(key).or_insert(next);
            }
            reached.push(w);
        }
        if reached.is_empty() {
            return Ok(None);
        }
        let mem = Memtable::new(cf.comparator().clone());
        let mut chains: Vec<OverlayChain<'_>> = vec![OverlayChain::default(); merged.len()];
        // The last write of each unmerged key: one overlay version per key, as
        // on the plain path.
        let mut last: HashMap<&[u8], &WriteEntry> = HashMap::new();
        for w in reached {
            let key = buf_slice(&self.buf, w.key);
            let value = buf_slice(&self.buf, w.value);
            if w.is_range() {
                // An interval, not a version of a key: it goes to the overlay's
                // span set at `rs`, as on the plain path.
                mem.add_range(key, value, rs);
                continue;
            }
            let Some(&slot) = merged.get(key) else {
                last.insert(key, w);
                continue;
            };
            let chain = &mut chains[slot];
            chain.key = key;
            if w.is_merge() {
                chain.operands.push(value);
            } else if w.tombstone() {
                chain.base = Some(None);
                chain.operands.clear();
            } else {
                chain.base = Some(Some(value));
                chain.operands.clear();
            }
        }
        // Everything unmerged replays exactly as the plain overlay does, TTL
        // and single-delete kind included.
        for (key, w) in last {
            mem.put_ref(key, buf_slice(&self.buf, w.value), rs, w.ttl, w.kind);
        }
        for OverlayChain {
            key,
            base,
            operands,
        } in chains
        {
            let committed = match base {
                Some(base) => base.map(<[u8]>::to_vec),
                // No buffered base: the chain continues into the store, which
                // `cf.get` folds for us.
                None => match cf.get(key, rs) {
                    Ok(value) => Some(value),
                    Err(OndaError::NotFound) => None,
                    Err(e) => return Err(e),
                },
            };
            if operands.is_empty() {
                // A base written *after* the last operand supersedes it.
                match committed {
                    Some(value) => mem.put_ref(key, &value, rs, 0, crate::format::KIND_PUT),
                    None => mem.put_ref(key, &[], rs, 0, crate::format::KIND_DELETE),
                }
                continue;
            }
            let operands: Vec<Vec<u8>> = operands.into_iter().map(<[u8]>::to_vec).collect();
            let folded = Self::fold_buffered(cf, key, committed.as_deref(), &operands)?;
            mem.put_ref(key, &folded, rs, 0, crate::format::KIND_PUT);
        }
        Ok(Some(mem))
    }

    /// Name a savepoint at the current buffer position.
    pub fn set_savepoint(&mut self, name: &str) -> Result<()> {
        self.savepoints.push((
            name.to_string(),
            self.writes.len(),
            self.buf.len(),
            self.read_log.len(),
        ));
        Ok(())
    }

    /// Roll back to a named savepoint, discarding writes made since.
    pub fn rollback_to_savepoint(&mut self, name: &str) -> Result<()> {
        let pos = self
            .savepoints
            .iter()
            .rposition(|(n, _, _, _)| n == name)
            .ok_or_else(|| OndaError::InvalidArgs(format!("no savepoint {name}")))?;
        let (_, wlen, blen, read_len) = self.savepoints[pos];
        // Unwind the index before the arena shrinks: it rehashes the
        // discarded keys to find their chains.
        if let Some(index) = &mut self.write_index {
            index.truncate(&self.buf, &self.writes, wlen);
        }
        let ranges_kept = self.range_writes.partition_point(|&at| at < wlen);
        self.range_writes.truncate(ranges_kept);
        self.writes.truncate(wlen);
        self.buf.truncate(blen);
        for read in &self.read_log[read_len..] {
            self.read_set.remove(read);
        }
        self.read_log.truncate(read_len);
        let live_cfs: HashSet<usize> = self.read_set.iter().map(|(id, _)| *id).collect();
        self.read_cfs.retain(|id, _| live_cfs.contains(id));
        self.savepoints.truncate(pos + 1);
        Ok(())
    }

    /// Release a named savepoint (and any nested after it).
    pub fn release_savepoint(&mut self, name: &str) -> Result<()> {
        let pos = self
            .savepoints
            .iter()
            .rposition(|(n, _, _, _)| n == name)
            .ok_or_else(|| OndaError::InvalidArgs(format!("no savepoint {name}")))?;
        self.savepoints.truncate(pos);
        Ok(())
    }

    /// [`deduplicated_write_order`](Self::deduplicated_write_order) for a
    /// transaction that buffered at least one merge operand.
    ///
    /// Operands **compose**, so collapsing a key to its last write would commit
    /// one operand and silently drop the rest — and would drop the delete in
    /// `delete(k); merge(k)`, which is the base the operand folds against. What
    /// is genuinely superseded is everything before the key's last *base*, so a
    /// key commits the run starting there: identical to the collapsed order
    /// whenever the run has length one, which is every key of every
    /// merge-free transaction.
    fn merge_aware_write_order(&self) -> Vec<usize> {
        let mut runs: Vec<Vec<usize>> = Vec::new();
        let mut slot_of: HashMap<(usize, &[u8]), usize, xxhash_rust::xxh3::Xxh3DefaultBuilder> =
            HashMap::with_capacity_and_hasher(
                self.writes.len(),
                xxhash_rust::xxh3::Xxh3DefaultBuilder::new(),
            );
        for (index, write) in self.writes.iter().enumerate() {
            // The exemption `deduplicated_write_order` makes, for the reason
            // it makes it: a range delete's `key` is its start bound, not a
            // key it writes. Entered in the map it would be replaced by a
            // second range delete from the same start (losing a whole span),
            // and would clear or be cleared by a point write to that key. It
            // is a run of its own, in the slot of its own position.
            if write.is_range() {
                runs.push(vec![index]);
                continue;
            }
            match slot_of.entry((cf_id(&write.cf), buf_slice(&self.buf, write.key))) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(runs.len());
                    runs.push(vec![index]);
                }
                std::collections::hash_map::Entry::Occupied(entry) => {
                    let run = &mut runs[*entry.get()];
                    if write.is_merge() {
                        run.push(index);
                    } else {
                        run.clear();
                        run.push(index);
                    }
                }
            }
        }
        runs.concat()
    }

    fn deduplicated_write_order(&self) -> Vec<usize> {
        if self.writes.len() == 1 {
            return vec![0];
        }
        // Only a merge family can produce writes that must not collapse, and
        // the scan is over writes the caller is about to iterate anyway.
        if self.writes.iter().any(WriteEntry::is_merge) {
            return self.merge_aware_write_order();
        }
        // Keys borrow the transaction arena: deduplication allocates only the
        // slot map and order vector, never key/value copies.
        let mut slot_of: HashMap<(usize, &[u8]), usize, xxhash_rust::xxh3::Xxh3DefaultBuilder> =
            HashMap::with_capacity_and_hasher(
                self.writes.len(),
                xxhash_rust::xxh3::Xxh3DefaultBuilder::new(),
            );
        let mut order = Vec::with_capacity(self.writes.len());
        for (index, write) in self.writes.iter().enumerate() {
            // Two range deletes sharing a start bound are distinct records, and
            // a range delete must never collapse into a point write whose key
            // happens to equal its start bound: both take their own slot, and
            // therefore their own sequence.
            if write.is_range() {
                order.push(index);
                continue;
            }
            match slot_of.entry((cf_id(&write.cf), buf_slice(&self.buf, write.key))) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(order.len());
                    order.push(index);
                }
                std::collections::hash_map::Entry::Occupied(entry) => {
                    order[*entry.get()] = index;
                }
            }
        }
        order
    }

    fn prepare_commit(&self) -> PreparedCommit {
        PreparedCommit {
            order: self.deduplicated_write_order(),
        }
    }

    fn validate_write_conflicts(&self, prepared: &PreparedCommit) -> Result<()> {
        for &index in &prepared.order {
            let write = &self.writes[index];
            let key = buf_slice(&self.buf, write.key);
            if write.cf.peek_seq(key)? > self.read_seq {
                return Err(OndaError::Conflict(format!(
                    "write-write conflict on key {:?}",
                    key.to_vec()
                )));
            }
        }
        Ok(())
    }

    fn validate_read_conflicts(&self) -> Result<()> {
        // A range delete leaves no point version at the keys it covers, so
        // `peek_seq` cannot see it; the span index can. This is still a point
        // check — only keys this transaction actually read — not phantom
        // protection. `None` until CAP_RANGE_DELETES, when no span can exist.
        let spans = self.db.span_index();
        for (id, key) in &self.read_set {
            let Some(cf) = self.read_cfs.get(id) else {
                continue;
            };
            if cf.peek_seq(key)? > self.read_seq {
                return Err(OndaError::Conflict("read-set changed".into()));
            }
            let covered = spans.and_then(|index| {
                index.point_conflict(cf.id(), cf.comparator(), key, self.read_seq)
            });
            if let Some(seq) = covered {
                return Err(OndaError::Conflict(format!(
                    "read of key {key:?} is covered by a range delete committed at \
                     sequence {seq}, after this transaction's snapshot"
                )));
            }
        }
        Ok(())
    }

    /// Conflict checks the span index owns, under `commit_mu`.
    ///
    /// A **range** writer conflicts with any overlapping marker newer than its
    /// read sequence — the only way to learn that something in the interval
    /// changed, since there is no key to `peek_seq`. A **point** writer
    /// additionally checks newer *covering range* markers; point-vs-point stays
    /// with `peek_seq`, which sees the maximum sequence at a key whatever wrote
    /// it.
    fn validate_span_conflicts(&self, prepared: &PreparedCommit) -> Result<()> {
        let Some(index) = self.db.span_index() else {
            return Ok(());
        };
        for &i in &prepared.order {
            let w = &self.writes[i];
            let cf = w.cf.id();
            let cmp = w.cf.comparator();
            let a = buf_slice(&self.buf, w.key);
            if w.is_range() {
                let b = buf_slice(&self.buf, w.value);
                if let Some(seq) = index.range_conflict(cf, cmp, a, b, self.read_seq) {
                    return Err(OndaError::Conflict(format!(
                        "range delete [{a:?}, {b:?}) overlaps a write committed at                          sequence {seq}, after this transaction's snapshot"
                    )));
                }
            } else if let Some(seq) = index.point_conflict(cf, cmp, a, self.read_seq) {
                return Err(OndaError::Conflict(format!(
                    "write to key {a:?} is covered by a range delete committed at                      sequence {seq}, after this transaction's snapshot"
                )));
            }
        }
        Ok(())
    }

    /// Validate a managed commit whose read sequence predates what the span
    /// index records.
    ///
    /// The index is pruned at the oldest live snapshot and starts empty at
    /// every open, which is enough for a transaction that began at the
    /// visible sequence: everything it could conflict with committed while
    /// its pin held the index. A transaction begun at a *historical* sequence
    /// ([`DB::begin_at`](crate::DB::begin_at)) can read below that record —
    /// after a restart every transaction a sequencer replays does — and then
    /// neither span check above has seen the range deletes in between.
    ///
    /// The tree has. A range delete above this transaction's read sequence
    /// is above its pin, hence above the retention floor, and compaction has
    /// dropped none of it: so each **point** key is checked against the
    /// tombstones themselves ([`ColumnFamily::peek_range_seq`]), exactly as
    /// `peek_seq` checks it against point versions. What the tree cannot
    /// answer cheaply is the question a **range delete** of this transaction
    /// asks — did anything in the span change — so that one still conflicts,
    /// conservative in the one safe direction, as the overflow watermark is.
    /// Nothing to check until CAP_RANGE_DELETES.
    fn check_span_horizon(&self, prepared: &PreparedCommit) -> Result<()> {
        let Some(index) = self.db.span_index() else {
            return Ok(());
        };
        let horizon = index.horizon();
        if self.read_seq >= horizon {
            return Ok(());
        }
        let covered = |cf: &Arc<ColumnFamily>, key: &[u8]| -> Result<Option<u64>> {
            Ok(cf.peek_range_seq(key)?.filter(|&seq| seq > self.read_seq))
        };
        for &i in &prepared.order {
            let w = &self.writes[i];
            if w.is_range() {
                return Err(OndaError::Conflict(format!(
                    "this transaction reads at sequence {}, below {horizon}, where the \
                     committed-span index no longer records what changed, so a write inside \
                     its range delete cannot be ruled out; retry from a newer read sequence",
                    self.read_seq
                )));
            }
            let key = buf_slice(&self.buf, w.key);
            if let Some(seq) = covered(&w.cf, key)? {
                return Err(OndaError::Conflict(format!(
                    "write to key {key:?} is covered by a range delete committed at \
                     sequence {seq}, after this transaction's snapshot"
                )));
            }
        }
        if self.isolation == IsolationLevel::Serializable {
            for (id, key) in &self.read_set {
                let Some(cf) = self.read_cfs.get(id) else {
                    continue;
                };
                if let Some(seq) = covered(cf, key)? {
                    return Err(OndaError::Conflict(format!(
                        "read of key {key:?} is covered by a range delete committed at \
                         sequence {seq}, after this transaction's snapshot"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Record this commit's writes in the span index. Called under `commit_mu`,
    /// after every record is installed.
    fn insert_span_markers(
        &self,
        prepared: &PreparedCommit,
        start: u64,
        step: u64,
        reservation: &mut crate::span_index::SpanReservation<'_>,
    ) {
        let Some(index) = self.db.span_index() else {
            return;
        };
        for (slot, &i) in prepared.order.iter().enumerate() {
            let w = &self.writes[i];
            let seq = start + slot as u64 * step;
            let a = buf_slice(&self.buf, w.key);
            if w.is_range() {
                index.insert_range(
                    reservation,
                    w.cf.id(),
                    a,
                    buf_slice(&self.buf, w.value),
                    seq,
                );
            } else {
                index.insert_point(reservation, w.cf.id(), a, seq);
            }
        }
    }

    /// Refuse this commit if a prepared transaction has reserved any key it
    /// writes or any span it touches (3.2). Called under `commit_mu`, before
    /// any level validation.
    ///
    /// This is what makes a successful `prepare` unable to lose a conflict
    /// later: from the moment it registers, every other writer at every
    /// isolation level is refused on its keys and inside the spans of its
    /// range deletes, so `commit_prepared` can only fail on durability.
    fn check_reservations(&self, prepared: &PreparedCommit) -> Result<()> {
        // One relaxed load in the steady state — no prepared transaction
        // anywhere — so neither branch below is reached.
        if !self.db.has_reservations() {
            return Ok(());
        }
        let reg = self.db.prepared.lock();
        if reg.is_empty() {
            return Ok(());
        }
        match self.reservation_hit(&reg, prepared) {
            Some(hit) => Err(OndaError::Conflict(format!(
                "{} is reserved by prepared transaction {:02x?}; the reservation is \
                 released by commit_prepared or abort_prepared",
                hit.held, hit.owner
            ))),
            None => Ok(()),
        }
    }

    /// The first reservation any write of this transaction collides with.
    ///
    /// One probe for the commit path and for `prepare`, so the two cannot
    /// disagree about what a reservation covers. A point write (or merge
    /// operand) collides with its own key and with a reserved span over it;
    /// a range delete collides with a reserved span it overlaps and with a
    /// reserved key it covers, anywhere in its interval — asking about its
    /// start bound alone would let it through both.
    fn reservation_hit(
        &self,
        reg: &crate::prepared::PreparedRegistry,
        prepared: &PreparedCommit,
    ) -> Option<crate::prepared::ReservationHit> {
        prepared.order.iter().find_map(|&i| {
            let w = &self.writes[i];
            let a = buf_slice(&self.buf, w.key);
            if w.is_range() {
                reg.conflict_for_span(
                    w.cf.id(),
                    w.cf.comparator(),
                    a,
                    buf_slice(&self.buf, w.value),
                )
            } else {
                reg.conflict_for_key(w.cf.id(), a)
            }
        })
    }

    fn validate_commit(&self, prepared: &PreparedCommit, needs_write_check: bool) -> Result<()> {
        if needs_write_check {
            self.validate_write_conflicts(prepared)?;
        }
        if self.isolation == IsolationLevel::Serializable {
            self.validate_read_conflicts()?;
        }
        Ok(())
    }

    /// Install the commit: record `slot` at sequence `start + slot * step`
    /// (`step` 1 for an allocated block, 0 for a managed commit).
    fn apply_prepared(
        &self,
        prepared: &PreparedCommit,
        start: u64,
        step: u64,
    ) -> CommitApplication {
        let mut hooks = Vec::new();
        let groups = self.group_records(prepared, start, step);
        let error = if let Some(unified) = &self.db.unified {
            Self::apply_unified_groups(unified, groups, &mut hooks)
        } else {
            Self::apply_per_cf_groups(groups, &mut hooks)
        };
        CommitApplication { hooks, error }
    }

    /// The commit's records by family, record `slot` at sequence
    /// `start + slot * step`, with the commit-hook ops of every family that
    /// has a hook.
    fn group_records(
        &self,
        prepared: &PreparedCommit,
        start: u64,
        step: u64,
    ) -> HashMap<usize, CfGroup<'_>> {
        let mut groups: HashMap<usize, CfGroup<'_>> = HashMap::with_capacity(1);
        for (slot, &index) in prepared.order.iter().enumerate() {
            let seq = start + slot as u64 * step;
            let write = &self.writes[index];
            let id = cf_id(&write.cf);
            let group = groups.entry(id).or_insert_with(|| {
                let has_hook = write.cf.has_commit_hook();
                (
                    write.cf.clone(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    has_hook,
                )
            });
            let key = buf_slice(&self.buf, write.key);
            let value = buf_slice(&self.buf, write.value);
            if write.is_range() {
                // Commit hooks describe point writes (`CommitOp` has one key
                // and one value); a range delete has two keys and no value, so
                // v1 does not surface it to hooks rather than inventing a
                // shape a hook could misread as a put.
                group.2.push(crate::wal::RangeRef {
                    start: key,
                    end: value,
                    seq,
                });
                continue;
            }
            if group.4 {
                group.3.push(CommitOp {
                    key: key.to_vec(),
                    value: value.to_vec(),
                    tombstone: write.tombstone(),
                    ttl: write.ttl,
                });
            }
            group.1.push(RecordRef {
                key,
                value,
                seq,
                ttl: write.ttl,
                kind: write.kind,
            });
        }
        groups
    }

    fn apply_unified_groups(
        unified: &Arc<crate::unified::UnifiedStore>,
        groups: HashMap<usize, CfGroup<'_>>,
        hooks: &mut Vec<(Arc<ColumnFamily>, Vec<CommitOp>)>,
    ) -> Option<OndaError> {
        let item_count: usize = groups
            .values()
            .map(|(_, records, _, _, _)| records.len())
            .sum();
        let range_count: usize = groups
            .values()
            .map(|(_, _, ranges, _, _)| ranges.len())
            .sum();
        let mut items = Vec::with_capacity(item_count);
        let mut ranges = Vec::with_capacity(range_count);
        for (_, (cf, records, cf_ranges, ops, has_hook)) in groups {
            let cf_id = cf.id();
            items.extend(records.into_iter().map(|record| (cf_id, record)));
            ranges.extend(cf_ranges.into_iter().map(|range| (cf_id, range)));
            if has_hook {
                hooks.push((cf, ops));
            }
        }
        unified.apply_with_ranges(&items, &ranges).err()
    }

    fn apply_per_cf_groups(
        groups: HashMap<usize, CfGroup<'_>>,
        hooks: &mut Vec<(Arc<ColumnFamily>, Vec<CommitOp>)>,
    ) -> Option<OndaError> {
        for (_, (cf, records, ranges, ops, has_hook)) in groups {
            if let Err(error) = cf.apply_commit_with_ranges(&records, &ranges) {
                return Some(error);
            }
            if has_hook {
                hooks.push((cf, ops));
            }
        }
        None
    }

    /// Commit the transaction.  Returns [`OndaError::Conflict`] on a
    /// serialization conflict (Snapshot/Serializable).
    ///
    /// On a managed-sequence database this is refused with
    /// [`ManagedMode`](OndaError::ManagedMode) — the sequence is the caller's
    /// to assign — and the transaction is left active, to be finished with
    /// [`commit_at`](Self::commit_at) or rolled back.
    pub fn commit(&mut self) -> Result<()> {
        if self.state != TxnState::Active {
            return Err(OndaError::InvalidArgs(
                "transaction already finished".into(),
            ));
        }
        self.db
            .refuse_if_managed("Txn::commit", "commit through Txn::commit_at")?;
        self.commit_assigned(None)
    }

    /// Admit this transaction's writes at `seq`, the commit sequence an
    /// external sequencer assigned (managed sequence mode).
    ///
    /// Admission is serialized and strictly increasing: `seq` must lie in
    /// `(0, u64::MAX)`, above the database's visible sequence and above this
    /// transaction's read sequence, or the commit is refused with
    /// [`SequenceRejected`](OndaError::SequenceRejected) and consumes nothing.
    /// Conflict validation is the ordinary optimistic check
    /// ([`Conflict`](OndaError::Conflict)); a conflict consumes nothing
    /// either, so the sequencer may hand `seq` to the next transaction.
    ///
    /// **Every record of the commit carries `seq`** — one sequence per commit,
    /// where an allocating commit gives each record its own. Sequences below
    /// `seq` that no commit took are gaps for good: the visible sequence moves
    /// to `seq` in one step. A transaction that would need two sequences for
    /// one key (more than one merge operand, or a merge after a write to the
    /// same key) is refused with `SequenceRejected`: split it across commits.
    ///
    /// An **empty** transaction consumes its sequence — the visible sequence
    /// advances to `seq` with nothing written. That advance is in memory
    /// until the catalog is next written after a WAL sync (a
    /// [`set_discard_seq`](crate::DB::set_discard_seq), a
    /// [`sync_wal`](crate::DB::sync_wal) followed by any catalog write, a
    /// close): after a crash the visible sequence is at least the
    /// last commit that wrote a record, and a lost empty commit's `seq` may
    /// be admitted again.
    ///
    /// The transaction is finished whatever the outcome, exactly as
    /// [`commit`](Self::commit) leaves it. After a failure *past* admission
    /// (a WAL error) `seq` is skipped in this process — the next commit must
    /// still exceed it — but it is not a commit: the catalog never records
    /// it, [`set_discard_seq`](crate::DB::set_discard_seq) refuses a floor
    /// above the last commit that succeeded, and a reopen recovers a visible
    /// sequence below `seq` unless the failed commit's frame had reached
    /// the log.
    ///
    /// Refused with:
    ///
    /// * [`ManagedMode`](OndaError::ManagedMode) on a database that allocates
    ///   its own sequences (the transaction is left active);
    /// * [`ReadOnly`](OndaError::ReadOnly) on a read-only handle;
    /// * [`InvalidArgs`](OndaError::InvalidArgs) for a transaction below
    ///   `Snapshot` isolation — it would not validate its writes against the
    ///   sequence it read at — and for a pessimistic one, whose lock grants
    ///   move the read sequence the sequencer fixed.
    pub fn commit_at(&mut self, seq: u64) -> Result<()> {
        if self.state != TxnState::Active {
            return Err(OndaError::InvalidArgs(
                "transaction already finished".into(),
            ));
        }
        self.db.require_managed("Txn::commit_at")?;
        if let Err(error) = self.check_managed_commit(seq) {
            self.state = TxnState::Finished;
            self.release();
            return Err(error);
        }
        let result = self.commit_assigned(Some(seq));
        let counter = match &result {
            Ok(()) => Some(&self.db.managed.commits),
            Err(OndaError::Conflict(_)) => Some(&self.db.managed.rejected),
            Err(_) => None,
        };
        if let Some(counter) = counter {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        result
    }

    /// What `commit_at` can refuse before taking any lock.
    fn check_managed_commit(&self, seq: u64) -> Result<()> {
        if self.db.opts.read_only {
            return Err(OndaError::ReadOnly(
                "cannot commit on a read-only database".into(),
            ));
        }
        if !matches!(
            self.isolation,
            IsolationLevel::Snapshot | IsolationLevel::Serializable
        ) {
            return Err(OndaError::InvalidArgs(format!(
                "Txn::commit_at needs Snapshot or Serializable isolation, not {:?}: a lower \
                 level does not validate its writes against the sequence it read at",
                self.isolation
            )));
        }
        if self.pessimistic {
            return Err(OndaError::InvalidArgs(
                "Txn::commit_at: pessimistic transactions are not supported in managed \
                 sequence mode"
                    .into(),
            ));
        }
        // u64::MAX is the engine's own "newest version" probe.
        if seq == 0 || seq == u64::MAX {
            return Err(self.db.sequence_rejected(format!(
                "commit sequence {seq} is outside (0, 2^64-1)"
            )));
        }
        Ok(())
    }

    /// Refuse a managed commit that would need more than one sequence.
    ///
    /// Every record of a managed commit carries the commit's one sequence, so
    /// two records for one key would be two versions at one sequence, with no
    /// order between them. Only a merge can produce that: every other write
    /// to a key replaces the buffered one
    /// ([`deduplicated_write_order`](Self::deduplicated_write_order)).
    fn check_single_sequence(&self, prepared: &PreparedCommit) -> Result<()> {
        if !self.writes.iter().any(WriteEntry::is_merge) {
            return Ok(());
        }
        let mut seen: HashSet<(usize, &[u8])> = HashSet::with_capacity(prepared.order.len());
        for &index in &prepared.order {
            let write = &self.writes[index];
            if write.is_range() {
                continue;
            }
            let key = buf_slice(&self.buf, write.key);
            if !seen.insert((cf_id(&write.cf), key)) {
                return Err(self.db.sequence_rejected(format!(
                    "the transaction holds more than one record for key {key:?} (merge \
                     operands compose, so each needs a sequence of its own) and a managed \
                     commit has exactly one; split it across commits"
                )));
            }
        }
        Ok(())
    }

    /// The commit core. `managed` is the admitted sequence of a managed
    /// commit, which every record then carries; `None` allocates one sequence
    /// per record.
    fn commit_assigned(&mut self, managed: Option<u64>) -> Result<()> {
        // Fail-stop: after a durability failure no new commit may be
        // acknowledged. The transaction stays usable for rollback.
        self.db.poison.check()?;
        self.state = TxnState::Finished;
        let needs_check = matches!(
            self.isolation,
            IsolationLevel::Snapshot | IsolationLevel::Serializable
        );

        if self.writes.is_empty() {
            if let Some(seq) = managed {
                // Nothing to log or install, but the sequence is consumed: the
                // external order assigned it to this (empty) transaction.
                let db = self.db.clone();
                let guard = db.commit_mu.lock();
                // Fail-stop again under the lock (see below): even an empty
                // commit consumes its sequence.
                if let Err(error) = db.poison.check() {
                    drop(guard);
                    self.release();
                    return Err(error);
                }
                if let Err(error) = db.check_admission(seq, self.read_seq) {
                    drop(guard);
                    self.release();
                    return Err(error);
                }
                db.observe_seq(seq);
                db.managed.note_committed(seq);
                db.note_thread_commit(seq);
                drop(guard);
            }
            self.read_set.clear();
            self.read_log.clear();
            self.read_cfs.clear();
            self.savepoints.clear();
            self.release();
            return Ok(());
        }
        let prepared = self.prepare_commit();
        if managed.is_some() {
            if let Err(error) = self.check_single_sequence(&prepared) {
                self.release();
                return Err(error);
            }
        }
        if self.db.unified.is_none() {
            let first_cf = cf_id(&self.writes[prepared.order[0]].cf);
            if prepared
                .order
                .iter()
                .skip(1)
                .any(|&index| cf_id(&self.writes[index].cf) != first_cf)
            {
                self.release();
                return Err(OndaError::InvalidArgs(
                    "multi-column-family transactions require unified_memtable=true for atomic commit"
                        .into(),
                ));
            }
        }
        let has_range = self.writes.iter().any(|w| w.is_range());
        if has_range {
            if let Err(error) = self.check_own_range_overlap() {
                self.release();
                return Err(error);
            }
        }
        // An allocating commit of point writes may be grouped (issue #62):
        // with two or more other committers inside it queues, and a leader
        // runs it with the others under one `commit_mu` critical section and
        // one WAL write. With fewer it goes on here, as before — grouping
        // buys nothing there (`group_commit` module docs) — holding its place
        // among the committers inside (`_entry`) to the end. A managed commit
        // never groups: its admission is an external order the queue would
        // add nothing to. Nor does a range delete, whose blocking span
        // reservation must be taken before `commit_mu` and whose overlap
        // rules are this path's.
        let queue_db = self.db.clone();
        let _entry = if managed.is_none() && !has_range {
            let entry = queue_db.commit_queue.enter();
            if entry.grouped {
                return self.commit_grouped(prepared);
            }
            Some(entry)
        } else {
            None
        };
        let db = self.db.clone();

        // The span index is inert until CAP_RANGE_DELETES is enabled, so a
        // database that never issues a range delete reserves nothing, takes no
        // lock here, and reaches `commit_mu` exactly as before.
        let tracked = db.caps() & crate::format::CAP_RANGE_DELETES != 0;
        // Capacity FIRST, with no other lock held: waiting for span-index room
        // under `commit_mu` would stall every Snapshot/Serializable commit in
        // the database behind one range writer, and could convoy against the
        // pruner.
        let mut reservation = match db.reserve_span_markers(
            if tracked { prepared.order.len() } else { 0 },
            has_range,
            self.snapshot_held.then_some(self.read_seq),
        ) {
            Ok(reservation) => reservation,
            Err(error) => {
                self.release();
                return Err(error);
            }
        };

        // EVERY commit takes `commit_mu` as of 3.2 (phase rule 5), at every
        // isolation level, including the single-op `DB::put`/`DB::delete` path
        // that took no lock at all before. The reason is the reservation check
        // below: putting it outside the lock is a TOCTOU — releasing the
        // registry lock before taking `commit_mu` leaves a window in which a
        // concurrent `prepare` registers between this commit's check and its
        // apply, and first-preparer-wins stops meaning anything. See RV-M3 in
        // `docs/plans/phase-3-transactions/plan.md` for the latency contract
        // this makes worse, deliberately.
        let _guard = db.commit_mu.lock();
        // Fail-stop, checked again now that the lock is held: the database
        // can be poisoned while a commit waits here — a group ahead of it
        // tore its WAL append, or unwound mid-install leaving its block
        // unpublished — and a commit that went on would append behind the
        // torn frame (lost at replay) or install above the gap, and return
        // `Ok`. Every write path re-checks after taking `commit_mu`.
        if let Err(error) = db.poison.check() {
            drop(_guard);
            self.release();
            return Err(error);
        }
        // Managed admission (`commit_mu` is the admission lock): checked
        // first, so a sequence that is not next in line is refused before any
        // conflict check can read as a verdict on the transaction.
        if let Some(seq) = managed {
            if let Err(error) = db.check_admission(seq, self.read_seq) {
                self.release();
                return Err(error);
            }
        }
        if let Err(error) = self.check_reservations(&prepared) {
            self.release();
            return Err(error);
        }
        if let Err(error) = self.validate_commit(&prepared, needs_check) {
            self.release();
            return Err(error);
        }
        if needs_check {
            if let Err(error) = self.validate_span_conflicts(&prepared) {
                self.release();
                return Err(error);
            }
        }
        if managed.is_some() {
            if let Err(error) = self.check_span_horizon(&prepared) {
                self.release();
                return Err(error);
            }
        }

        let n = prepared.order.len() as u64;
        // `step` is the distance between two records' sequences: 1 for a
        // block the engine allocated, 0 for a managed commit, whose records
        // all carry the admitted sequence.
        let (start, step, commit_seq) = match managed {
            Some(seq) => (seq, 0, seq),
            None => {
                let start = self.db.reserve_seq(n);
                (start, 1, start + n - 1)
            }
        };
        let application = self.apply_prepared(&prepared, start, step);
        // The reserved range must be published even when the apply failed:
        // the gap-free cursor (invariant 5) never advances past an
        // unpublished range, so skipping this would freeze `visible_seq`
        // forever — hiding every later commit from other threads, persisting
        // a stale `global_seq`, and losing/reusing sequences after reopen.
        // Publishing a failed range is safe: its records never reached the
        // WAL or memtable, so nothing unapplied becomes visible (the same
        // publish-before-data pattern `start_ingestion` uses).
        match managed {
            // Admission is serialized and strictly increasing, so nothing can
            // ever be written in `(visible, seq)`: that range is an
            // intentional gap, closed here in one step. Published on failure
            // too, for the reason above — the sequence is skipped, and the
            // next admission must exceed it.
            Some(seq) => self.db.observe_seq(seq),
            None => self.db.publish_range(start, start + n),
        }
        if let Some(error) = application.error {
            drop(_guard);
            self.release();
            return Err(error);
        }
        // The commit is applied: only now is its sequence one the catalog may
        // record. A failure above left it skipped — published, so the next
        // admission exceeds it, and never named as a commit.
        if let Some(seq) = managed {
            self.db.managed.note_committed(seq);
        }
        // Markers go in only after full installation, and still under
        // `commit_mu`, so a concurrent range writer either sees this commit or
        // is serialized behind it.
        match (tracked, &mut reservation) {
            (true, Some(reservation)) => {
                self.insert_span_markers(&prepared, start, step, reservation)
            }
            // A point-only commit that found the index full: it commits, but
            // the window it opened is no longer describable, so range writers
            // reading at or below `commit_seq` must conflict.
            (true, None) => {
                if let Some(index) = self.db.span_index() {
                    index.note_overflow(commit_seq);
                }
            }
            // `tracked` was read before `commit_mu`. A managed commit that
            // went unrecorded while CAP_RANGE_DELETES was being enabled is one
            // a historical transaction (`DB::begin_at` below this sequence)
            // could not be validated against, so the index is told how far
            // its record does not reach.
            (false, _) if managed.is_some() => {
                if let Some(index) = self.db.span_index() {
                    index.raise_horizon(commit_seq);
                }
            }
            (false, _) => {}
        }
        // Test-only rendezvous, still under `commit_mu` (debug builds only).
        #[cfg(debug_assertions)]
        if has_range {
            crate::db::commit_park::park_if_armed(self.db.instance_id);
        }
        self.db.note_thread_commit(commit_seq);
        // The stamp the next holder of this transaction's locks waits for. Set
        // only here, on the one path that published data.
        self.committed_at = Some(commit_seq);
        drop(_guard);
        // Unconsumed slots go back here as well as on the error paths; the
        // reservation's `Drop` is the backstop, this keeps the index from
        // holding capacity across the commit hooks below.
        drop(reservation);
        if tracked {
            self.db.prune_span_markers();
        }

        for (cf, ops) in &application.hooks {
            cf.run_commit_hook(commit_seq, ops);
        }
        self.clear_writes();
        self.read_set.clear();
        self.read_log.clear();
        self.read_cfs.clear();
        self.savepoints.clear();
        put_buf(std::mem::take(&mut self.buf));
        self.release();
        Ok(())
    }

    /// Whether this commit validates its writes (and, at `Serializable`, its
    /// reads) against what committed after its read sequence.
    fn validates_writes(&self) -> bool {
        matches!(
            self.isolation,
            IsolationLevel::Snapshot | IsolationLevel::Serializable
        )
    }

    /// A transaction with nothing in it, standing in for one whose contents
    /// are travelling through the group-commit queue. It holds no pin, no
    /// lock and no buffer, so dropping it releases nothing.
    fn hollow(db: Arc<DbInner>) -> Txn {
        Txn {
            db,
            isolation: IsolationLevel::ReadCommitted,
            read_seq: 0,
            fixed: false,
            snapshot_held: false,
            buf: Vec::new(),
            writes: Vec::new(),
            write_index: None,
            write_index_min: WRITE_INDEX_MIN,
            range_writes: Vec::new(),
            read_set: HashSet::new(),
            read_log: Vec::new(),
            read_cfs: HashMap::new(),
            savepoints: Vec::new(),
            state: TxnState::Finished,
            txn_id: 0,
            pessimistic: false,
            committed_at: None,
        }
    }

    /// Commit through the group-commit queue (issue #62).
    ///
    /// The transaction is moved into the queue whole and comes back run: the
    /// leader that runs it applies exactly the checks
    /// [`commit_assigned`](Self::commit_assigned) applies, in the same order,
    /// under `commit_mu` (see [`run_commit_group`]). What only the owning
    /// thread can do — its read-your-own-writes floor, which is thread-local,
    /// its commit hooks, the release of its pins and locks — happens here,
    /// after the leader has published, as the single-commit path does it
    /// after `commit_mu`.
    fn commit_grouped(&mut self, prepared: PreparedCommit) -> Result<()> {
        let db = self.db.clone();
        let weight = self.buf.len();
        let txn = Box::new(std::mem::replace(self, Txn::hollow(db.clone())));
        let job = GroupJob {
            txn,
            prepared,
            outcome: None,
        };
        let Some(job) = db.commit_queue.submit(job, weight, &mut run_commit_group) else {
            // The transaction was dropped by the leader's unwind, which
            // released its snapshot pin and its locks.
            return Err(OndaError::Unknown(
                "the group-commit leader running this commit panicked; its outcome is unknown"
                    .into(),
            ));
        };
        let GroupJob { txn, outcome, .. } = job;
        *self = *txn;
        let outcome = outcome.expect("a group leader finishes every job it returns");
        let commit_seq = match outcome.result {
            Ok(seq) => seq,
            Err(error) => {
                self.release();
                return Err(error);
            }
        };
        self.db.note_thread_commit(commit_seq);
        self.committed_at = Some(commit_seq);
        for (cf, ops) in &outcome.hooks {
            cf.run_commit_hook(commit_seq, ops);
        }
        self.clear_writes();
        self.read_set.clear();
        self.read_log.clear();
        self.read_cfs.clear();
        self.savepoints.clear();
        put_buf(std::mem::take(&mut self.buf));
        self.release();
        Ok(())
    }

    /// Record this grouped commit's writes in the span index, at sequences
    /// from `first`: after its records are installed and inside `commit_mu`,
    /// as the single-commit path does. A point commit never waits for
    /// span-index room: a full index costs it its markers, and the overflow
    /// watermark keeps range writers conservative.
    fn insert_group_markers(&self, prepared: &PreparedCommit, first: u64) {
        let Some(index) = self.db.span_index() else {
            return;
        };
        let n = prepared.order.len();
        match self.db.reserve_span_markers(n, false, None) {
            Ok(Some(mut reservation)) => {
                self.insert_span_markers(prepared, first, 1, &mut reservation)
            }
            _ => index.note_overflow(first + n as u64 - 1),
        }
    }

    /// Refuse a validating commit that conflicts with a commit **earlier in
    /// its own group**.
    ///
    /// The leader validates the whole group before it installs any of it, so
    /// `peek_seq` cannot see an earlier member's writes yet. Every such write
    /// is newer than this transaction's read sequence — it takes a sequence
    /// above everything visible — so it is exactly the conflict `peek_seq`
    /// would have reported had the two commits run one after the other:
    /// a write to a key this transaction writes, or, at `Serializable`, one
    /// it read. `written` holds the `(family id, key)` of every write the
    /// group has accepted so far. Point writes only: a commit with a range
    /// delete never joins a group, so no span changes inside one.
    fn check_group_conflicts(
        &self,
        prepared: &PreparedCommit,
        written: &HashSet<(u64, &[u8])>,
    ) -> Result<()> {
        if written.is_empty() {
            return Ok(());
        }
        for &index in &prepared.order {
            let write = &self.writes[index];
            let key = buf_slice(&self.buf, write.key);
            if written.contains(&(write.cf.id(), key)) {
                return Err(OndaError::Conflict(format!(
                    "write-write conflict on key {:?}",
                    key.to_vec()
                )));
            }
        }
        if self.isolation == IsolationLevel::Serializable {
            for (id, key) in &self.read_set {
                let Some(cf) = self.read_cfs.get(id) else {
                    continue;
                };
                if written.contains(&(cf.id(), key.as_slice())) {
                    return Err(OndaError::Conflict("read-set changed".into()));
                }
            }
        }
        Ok(())
    }

    /// Durably **prepare** this transaction under the coordinator-supplied
    /// `id`, the first phase of two-phase commit (3.2).
    ///
    /// Consumes the transaction. On `Ok` the writeset is on disk and every key
    /// it writes is reserved, together with the whole half-open span of every
    /// range delete it holds: no other writer, at any isolation level, can
    /// change them until the transaction is resolved with
    /// [`DB::commit_prepared`] or [`DB::abort_prepared`]. That is the guarantee
    /// a coordinator needs from a participant — **a prepare that returns `Ok`
    /// cannot subsequently lose a conflict**, so `commit_prepared` can only
    /// fail on durability.
    ///
    /// Nothing becomes visible. Prepared records are not applied to the
    /// memtable, not published, and reserve **no sequence number**: sequences
    /// are assigned at `commit_prepared`, so a prepare that never commits
    /// leaves no gap.
    ///
    /// Validation and reservation happen under one `commit_mu` acquisition, in
    /// that order, so a second overlapping `prepare` is refused rather than
    /// racing. The frame is fsynced before this returns, on the WAL handle it
    /// was appended to.
    ///
    /// Refused with:
    ///
    /// * [`InvalidArgs`](OndaError::InvalidArgs) in the per-column-family
    ///   layout — per-CF WALs cannot atomically establish a record across
    ///   independent logs — and for a transaction whose own range delete
    ///   covers one of its point writes, as [`commit`](Self::commit) refuses
    ///   it;
    /// * [`ReadOnly`](OndaError::ReadOnly) on a read-only handle
    ///   ([`DB::list_prepared`] still works);
    /// * [`Poisoned`](OndaError::Poisoned) on a fail-stopped database;
    /// * [`Exists`](OndaError::Exists) for an id that is still live, or whose
    ///   previous instance's WAL generations are not yet unlinked;
    /// * [`Conflict`](OndaError::Conflict) on level validation or on overlap
    ///   with another prepare's reservation — a key it holds, or a span one of
    ///   its range deletes holds;
    /// * [`TooLarge`](OndaError::TooLarge) past
    ///   [`Options::max_prepared_bytes`](crate::Options::max_prepared_bytes).
    ///
    /// **A range delete may be prepared** (0.23). Its record sits in the frame
    /// among the point writes, in write order, and installs at its own
    /// sequence when the transaction commits; until then no reader sees it and
    /// its span is reserved. The first prepare that holds one durably takes
    /// [`CAP_PREPARED_RANGE_DELETES`](crate::format::CAP_PREPARED_RANGE_DELETES)
    /// before its frame is written — a **one-way door**: from then on the
    /// database is refused by ondaDB and wavesdb releases before 0.23. A
    /// prepare without a range delete never takes it. The bit is taken ahead
    /// of validation, so it stays even if this prepare is then refused.
    ///
    /// **Cross-thread.** `commit_prepared` is a [`DB`] method and normally runs
    /// on another thread. `note_thread_commit` records the read-your-writes
    /// floor on the *committing* thread only, so the preparing thread does not
    /// read its own prepared write back through the read floor. That is
    /// accepted, not a bug.
    pub fn prepare(mut self, id: &[u8; 16]) -> Result<PreparedTxn> {
        let result = self.prepare_inner(id);
        // Whatever happened, this handle is done: on success the registry owns
        // the arena, on failure the writes are discarded. `Drop` runs next and
        // releases the snapshot.
        self.state = TxnState::Finished;
        if result.is_ok() {
            self.state = TxnState::Prepared;
        }
        result.map(|()| PreparedTxn { id: *id })
    }

    fn prepare_inner(&mut self, id: &[u8; 16]) -> Result<()> {
        if self.state != TxnState::Active {
            return Err(OndaError::InvalidArgs(
                "transaction already finished".into(),
            ));
        }
        self.db.poison.check()?;
        if self.db.opts.read_only {
            return Err(OndaError::ReadOnly(
                "cannot prepare a transaction on a read-only database".into(),
            ));
        }
        // A commit decision installs record `i` at `first + i`: a block of
        // sequences the engine allocates. A managed database has no block to
        // give, and the decision frame has no way to say "all at one
        // sequence", so the combination is refused before anything is
        // written.
        if self.db.managed() {
            return Err(OndaError::InvalidArgs(
                "prepared transactions are not supported in managed sequence mode: a commit \
                 decision installs its records over a block of sequences the engine \
                 allocates, and a managed database allocates none"
                    .into(),
            ));
        }
        // The capability is the *permission* to write kinds 16-18, taken once
        // and durably before the first byte using them exists — the same
        // contract `delete_range` has for kind 5. It is also what makes the
        // rollback story true: with the bit unset no control frame is ever
        // written, so the whole feature is inert on disk.
        if self.db.caps() & crate::format::CAP_TXN_DECISIONS == 0 {
            return Err(OndaError::InvalidArgs(
                "prepared transactions require the CAP_TXN_DECISIONS format capability; \
                 call DB::enable_format_capabilities(ondadb::format::CAP_TXN_DECISIONS) \
                 once, before the first prepare"
                    .into(),
            ));
        }
        // Mirrors `commit`'s multi-CF refusal, and for the same reason — except
        // that a prepare needs the shared log however many families it touches,
        // because the prepare and its decision are separate frames that must
        // land in one recoverable log.
        let Some(unified) = self.db.unified.clone() else {
            return Err(OndaError::InvalidArgs(
                "prepared transactions require unified_memtable=true for atomic commit".into(),
            ));
        };
        let prepared = self.prepare_commit();
        // Advisory here, authoritative under `commit_mu` below: a call that
        // cannot succeed should not open a one-way door on its way out.
        self.check_families_live(&prepared)?;
        if prepared.order.iter().any(|&i| self.writes[i].is_range()) {
            // The check `commit` makes, for the reason it makes it: the write
            // order gives a key the slot of its first write, so a range
            // delete issued between two writes of one key would be ordered
            // after both. Before the capability below, so a call that can
            // never succeed does not open a one-way door.
            self.check_own_range_overlap()?;
            // A range delete in a prepare frame is bytes a 0.20-0.22 reader
            // takes for corruption, so the permission is durable BEFORE the
            // frame exists (and with no lock held: it is a catalog write).
            // Only this branch takes it — a database that never prepares a
            // range delete never carries the bit and stays readable by those
            // releases. It is taken ahead of validation, so a prepare that
            // then loses a conflict leaves the bit and no frame, which is the
            // state a crash between the two leaves as well.
            if self.db.caps() & crate::format::CAP_PREPARED_RANGE_DELETES == 0 {
                self.db
                    .enable_capability(crate::format::CAP_PREPARED_RANGE_DELETES)?;
            }
        }
        // Build the writeset once, outside the lock: the cf-id-prefixed keys the
        // frame carries, and the registry entry that mirrors them.
        let (scratch, slots) = self.prefixed_writeset(&prepared);
        let mut cf_ids: Vec<u64> = prepared
            .order
            .iter()
            .map(|&i| self.writes[i].cf.id())
            .collect();
        cf_ids.sort_unstable();
        cf_ids.dedup();
        let bytes = crate::db::prepared_bytes(self.buf.len(), prepared.order.len());

        let _guard = self.db.commit_mu.lock();
        // Fail-stop, checked again under the lock (see `commit_assigned`).
        self.db.poison.check()?;
        // A drop or clear marks its family retiring under this lock, in the
        // critical section that found no prepare naming it; this is the other
        // half. From here to the registration the answer cannot change.
        self.check_families_live(&prepared)?;
        // Level validation FIRST, so a prepare that would have lost a conflict
        // at commit loses it here instead — the whole point of moving the
        // decision forward.
        let needs_check = matches!(
            self.isolation,
            IsolationLevel::Snapshot | IsolationLevel::Serializable
        );
        self.validate_commit(&prepared, needs_check)?;
        if needs_check {
            // The same span check `commit` makes: a point write covered by a
            // range delete committed after this transaction's snapshot has lost
            // its conflict, and a prepare must discover that here rather than
            // promise a commit it would have to refuse.
            self.validate_span_conflicts(&prepared)?;
        }
        {
            let reg = self.db.prepared.lock();
            if reg.knows(id) {
                return Err(OndaError::Exists(format!(
                    "prepared transaction {id:02x?} is already registered"
                )));
            }
            // First preparer wins, for a span as for a key: a point write
            // under another prepare's range delete, and a range delete over
            // another prepare's key or span, are refused here.
            if let Some(hit) = self.reservation_hit(&reg, &prepared) {
                return Err(OndaError::Conflict(format!(
                    "{} is already reserved by prepared transaction {:02x?}",
                    hit.held, hit.owner
                )));
            }
            reg.check_capacity(bytes)?;
        }

        // A writer slot, held from here to the pin below. The frame, the
        // registration and the pin are one step as far as a flush can tell:
        // rotation waits for the slot, so the generation this frame is
        // appended to cannot be sealed — let alone flushed and unlinked —
        // before it is pinned. Without it a rotation (`DB::flush_memtable`
        // takes no `commit_mu`) could seal the generation right after the
        // fsync below, and its flush could finish and unlink the files before
        // the pin existed: a prepare that returned `Ok` with no durable copy.
        // A rotation that won the other way closed the handle first, and the
        // append failed with "wal closed".
        let slot = unified.writer_slot();
        // The handle and the generation in ONE acquisition, and synced through
        // the handle rather than the store, as every control frame is.
        let (wal, prepare_gen) = unified.wal_handle();
        let wal = wal.ok_or_else(|| OndaError::InvalidDb("unified wal closed".into()))?;
        let recs: Vec<RecordRef<'_>> = slots
            .iter()
            .map(|slot| RecordRef {
                key: buf_slice(&scratch, slot.key),
                // A range delete's `b` slot is its end bound, which schema 2
                // spells behind the family prefix like the start.
                value: match slot.end {
                    Some(end) => buf_slice(&scratch, end),
                    None => buf_slice(&self.buf, self.writes[slot.write].value),
                },
                seq: 0, // the sentinel; `append_prepare` enforces it too
                ttl: self.writes[slot.write].ttl,
                kind: self.writes[slot.write].kind,
            })
            .collect();
        wal.append_prepare(
            crate::wal::ENVELOPE_SCHEMA_UNIFIED,
            id,
            &cf_ids,
            &recs,
        )?;
        // Durable before the registration: a reservation the WAL does not know
        // about would vanish on restart while the coordinator believed it held.
        wal.sync()?;
        let hook = self.db.prepare_durable_hook.lock().clone();
        if let Some(hook) = hook {
            hook();
        }

        let writes: Vec<crate::prepared::PreparedWrite> = prepared
            .order
            .iter()
            .map(|&i| {
                let w = &self.writes[i];
                crate::prepared::PreparedWrite {
                    cf_id: w.cf.id(),
                    key: w.key,
                    value: w.value,
                    ttl: w.ttl,
                    kind: w.kind,
                }
            })
            .collect();
        let entry = crate::prepared::PreparedEntry {
            id: *id,
            cf_ids,
            // The arena is MOVED, not copied and not recycled. The `Drop` that
            // follows calls `put_buf` on an empty `Vec`, which returns
            // immediately — and that bypass is required, not incidental:
            // pinning an up-to-32-MiB buffer in a thread-local for an unbounded
            // prepare lifetime is exactly what `BUF_POOL`'s caps prevent.
            buf: std::mem::take(&mut self.buf),
            writes,
            prepared_at: now_nanos(),
            bytes,
            prepare_gen,
        };
        let mut reg = self.db.prepared.lock();
        // A span is ordered by its family's comparator, which the registry —
        // keyed by durable id — takes from the handles this writeset holds.
        let writes = &self.writes;
        reg.register(entry, |cf_id| {
            writes
                .iter()
                .find(|w| w.cf.id() == cf_id)
                .map(|w| w.cf.comparator().clone())
                .unwrap_or_else(crate::comparator::default_comparator)
        });
        self.db.note_prepared_count(&reg);
        drop(reg);
        // The lock-to-reservation conversion (3.3 × 3.2), inside the same
        // `commit_mu` acquisition that registered the prepare. In-memory locks
        // are volatile and reservations are durable, so from this instant the
        // reservation is the authority and the lock is noise: a waiter granted
        // it would be granted a lock whose commit is guaranteed to fail against
        // the reservation it cannot see. Waking every waiter with `Conflict`
        // now is strictly better than granting it and refusing it later.
        if self.pessimistic {
            self.db.txn_locks.deny_all(self.txn_id);
        }
        self.db.wal_gens.lock().pin(prepare_gen);
        drop(slot);
        drop(_guard);
        self.clear_writes();
        self.read_set.clear();
        self.read_log.clear();
        self.read_cfs.clear();
        self.savepoints.clear();
        Ok(())
    }

    /// Refuse a writeset that names a family dropped or cleared since the
    /// write was buffered (`NotFound`, as every other use of a stale handle).
    ///
    /// An ordinary commit through a stale handle writes entries no family
    /// owns, which the next flush discards. A prepare cannot be let through
    /// the same way: it is a promise that the commit will apply, it holds
    /// reservations until then, and a family re-created under the same name
    /// takes the same derived id — the stale commit would land in it.
    fn check_families_live(&self, prepared: &PreparedCommit) -> Result<()> {
        let mut last: Option<&Arc<ColumnFamily>> = None;
        for &i in &prepared.order {
            let cf = &self.writes[i].cf;
            // Writes cluster by family; one lock per run of them.
            if last.is_some_and(|l| Arc::ptr_eq(l, cf)) {
                continue;
            }
            if cf.is_dropped() {
                return Err(OndaError::NotFound);
            }
            last = Some(cf);
        }
        Ok(())
    }

    /// The commit's keys with their 8-byte big-endian CF-id prefix, in one
    /// scratch buffer, plus one [`PrefixedSlot`] per record into it.
    ///
    /// Same shape `UnifiedStore::apply` builds, because the prepare frame's
    /// keys must be byte-identical to the ones the eventual apply writes. A
    /// range delete gets both bounds prefixed, as that apply prefixes them.
    fn prefixed_writeset(&self, prepared: &PreparedCommit) -> (Vec<u8>, Vec<PrefixedSlot>) {
        let total: usize = prepared
            .order
            .iter()
            .map(|&i| {
                let w = &self.writes[i];
                8 + w.key.1 + if w.is_range() { 8 + w.value.1 } else { 0 }
            })
            .sum();
        let mut scratch = Vec::with_capacity(total);
        let mut slots = Vec::with_capacity(prepared.order.len());
        for &i in &prepared.order {
            let w = &self.writes[i];
            let prefix = w.cf.id().to_be_bytes();
            let at = scratch.len();
            scratch.extend_from_slice(&prefix);
            scratch.extend_from_slice(buf_slice(&self.buf, w.key));
            let key = (at, scratch.len() - at);
            let end = w.is_range().then(|| {
                let at = scratch.len();
                scratch.extend_from_slice(&prefix);
                scratch.extend_from_slice(buf_slice(&self.buf, w.value));
                (at, scratch.len() - at)
            });
            slots.push(PrefixedSlot { key, end, write: i });
        }
        (scratch, slots)
    }

    /// The isolation level this transaction runs at — the one it was begun
    /// with, or the one [`reset`](Self::reset) last gave it.
    pub fn isolation(&self) -> IsolationLevel {
        self.isolation
    }

    /// The sequence this transaction reads at.
    ///
    /// The 3.3 snapshot refresh is only observable through it: whether a lock
    /// grant moved the snapshot is the difference between `Snapshot` and
    /// `RepeatableRead` in pessimistic mode.
    #[doc(hidden)]
    pub fn read_seq_for_tests(&self) -> u64 {
        self.read_seq
    }

    /// This transaction's wait-die id. Lower is older.
    #[doc(hidden)]
    pub fn txn_id_for_tests(&self) -> u64 {
        self.txn_id
    }

    /// Discard all buffered writes.
    pub fn rollback(&mut self) -> Result<()> {
        if self.state != TxnState::Active {
            return Ok(());
        }
        self.state = TxnState::Finished;
        self.clear_writes();
        self.read_set.clear();
        self.read_log.clear();
        self.read_cfs.clear();
        self.savepoints.clear();
        put_buf(std::mem::take(&mut self.buf));
        self.release();
        Ok(())
    }

    /// Reset the transaction for reuse at a (possibly new) isolation level.
    pub fn reset(&mut self, level: IsolationLevel) -> Result<()> {
        if self.state == TxnState::Active {
            self.rollback()?;
        }
        let fixed = matches!(
            level,
            IsolationLevel::RepeatableRead
                | IsolationLevel::Snapshot
                | IsolationLevel::Serializable
        );
        // Pinned atomically, exactly as `begin_inner` does.
        let read_seq = if fixed {
            self.db.acquire_fixed_snapshot()
        } else {
            self.db.read_floor_seq()
        };
        crate::db::snapshot_pin_hook();
        self.isolation = level;
        self.read_seq = read_seq;
        self.fixed = fixed;
        self.snapshot_held = fixed;
        self.clear_writes();
        if self.buf.capacity() == 0 {
            self.buf = take_buf();
        } else {
            self.buf.clear();
        }
        self.read_set.clear();
        self.read_log.clear();
        self.read_cfs.clear();
        self.savepoints.clear();
        self.state = TxnState::Active;
        // A reset transaction is a NEW transaction and must be younger than
        // everything already running: a reused handle that kept its original
        // id would only get older relative to the rest of the database and
        // would win every wait-die race forever.
        self.txn_id = self.db.next_txn_id();
        self.committed_at = None;
        Ok(())
    }

    /// The one funnel every terminal path goes through.
    ///
    /// `commit` has five distinct returns that each call this, `rollback` calls
    /// it, `reset` calls it via `rollback`, `Drop` calls it — and the poison
    /// check at the top of `commit` returns *without* calling it, relying on
    /// `Drop`. Lock release lives here rather than in those call sites for
    /// exactly that reason: wiring it into the explicit paths would miss the
    /// `Drop`-only one, and it must also be correct when the releasing thread
    /// is not the acquiring thread, since `Txn` is `Send` and may be dropped
    /// anywhere.
    fn release(&mut self) {
        if self.snapshot_held {
            self.db.release_snapshot(self.read_seq);
            self.snapshot_held = false;
        }
        if self.pessimistic {
            self.db.release_txn_locks(self.txn_id, self.committed_at);
            self.committed_at = None;
        }
    }
}

impl Drop for Txn {
    fn drop(&mut self) {
        self.clear_writes();
        // After `prepare` the arena belongs to the registry and `self.buf` is
        // the empty `Vec` `mem::take` left behind; `put_buf` returns
        // immediately on a zero-capacity buffer, so nothing is recycled.
        put_buf(std::mem::take(&mut self.buf));
        self.release();
    }
}

/// One commit in the group-commit queue (`DbInner::commit_queue`): the
/// transaction itself, moved out of its owner's handle for the trip, and what
/// the leader made of it.
pub(crate) struct GroupJob {
    /// Boxed: the job moves through the queue, the group and back, and a
    /// leader moving a whole `Txn` per hop measured ~10 % of its time.
    txn: Box<Txn>,
    prepared: PreparedCommit,
    outcome: Option<GroupOutcome>,
}

struct GroupOutcome {
    /// The commit's last sequence, or why it did not commit.
    result: Result<u64>,
    /// Commit-hook ops by family, for the owner to run after the commit.
    hooks: Vec<(Arc<ColumnFamily>, Vec<CommitOp>)>,
}

/// Run one group of commits: what a group-commit leader does, on whichever
/// thread leads (`group_commit::CommitQueue`).
///
/// Everything happens inside **one** `commit_mu` critical section, and each
/// commit meets the single-commit path's rules there:
///
/// 1. **Checks, per commit, in arrival order and in `commit_assigned`'s
///    order**: the prepared-transaction reservation probe (phase rule 5,
///    still under `commit_mu`, so no `prepare` can register between a check
///    and the apply), write and read validation, the span-index conflicts,
///    and then [`Txn::check_group_conflicts`] against the commits of the
///    group accepted before it — the conflicts `peek_seq` cannot see yet
///    because nothing of the group is installed. A commit that fails fails
///    alone; the others go on.
/// 2. **Sequences**: one block for the accepted commits, each taking the next
///    run of it in arrival order, so commit order is sequence order.
/// 3. **Write**: one frame per commit, all frames in one WAL write, holding
///    the writer slot (unified) or one writer count per family.
/// 4. **Install**: every commit's records, then its span markers, into the
///    memtable the write holds — only after the write succeeded.
/// 5. **Publish** the whole block — also when the write failed (the gap-free
///    cursor, invariant 5, must never stall on a range, and a failed write
///    installed nothing). If the install unwinds part-way, the block is
///    **not** published, so no reader sees a partly installed group, and the
///    database is poisoned: the frames are durable and the next open replays
///    them whole.
///
/// A checkpoint cut (`cut_for_snapshot`) takes `commit_mu` too, so it sees a
/// whole group or none of it: its copy is still a prefix of commit order.
fn run_commit_group(jobs: &mut [GroupJob]) {
    let n = jobs.len();
    let db = jobs[0].txn.db.clone();
    let guard = db.commit_mu.lock();

    // 1. Checks.
    let mut verdicts: Vec<Result<()>> = Vec::with_capacity(n);
    {
        let poisoned = db.poison.check().err();
        let any_validates = jobs.iter().any(|job| job.txn.validates_writes());
        let mut written: HashSet<(u64, &[u8])> = HashSet::new();
        for job in jobs.iter() {
            let (txn, prepared) = (&job.txn, &job.prepared);
            let validates = txn.validates_writes();
            let verdict = match &poisoned {
                // Fail-stop: a durability failure (possibly this leader's own
                // previous group) landed after these commits checked it.
                Some(error) => Err(error.duplicate()),
                None => txn
                    .check_reservations(prepared)
                    .and_then(|()| txn.validate_commit(prepared, validates))
                    .and_then(|()| {
                        if validates {
                            txn.validate_span_conflicts(prepared)?;
                            txn.check_group_conflicts(prepared, &written)?;
                        }
                        Ok(())
                    }),
            };
            if verdict.is_ok() && any_validates {
                for &index in &prepared.order {
                    let write = &txn.writes[index];
                    written.insert((write.cf.id(), buf_slice(&txn.buf, write.key)));
                }
            }
            verdicts.push(verdict);
        }
    }
    let total: u64 = jobs
        .iter()
        .zip(&verdicts)
        .filter(|(_, v)| v.is_ok())
        .map(|(job, _)| job.prepared.order.len() as u64)
        .sum();
    let mut firsts = vec![0u64; n];
    let mut hooks: Vec<Vec<(Arc<ColumnFamily>, Vec<CommitOp>)>> = Vec::new();
    let mut tracked = false;
    if total > 0 {
        // 2. Sequences.
        let start = db.reserve_seq(total);
        tracked = db.caps() & crate::format::CAP_RANGE_DELETES != 0;
        let mut next = start;
        for (i, job) in jobs.iter().enumerate() {
            if verdicts[i].is_ok() {
                firsts[i] = next;
                next += job.prepared.order.len() as u64;
            }
        }

        // 3 and 4. Write, install, markers. Until the block is published, an
        // unwind must not leave a database that looks healthy around a
        // partly installed group.
        struct Abort<'a>(&'a DbInner, bool);
        impl Drop for Abort<'_> {
            fn drop(&mut self) {
                if self.1 {
                    self.0.poison.set(
                        "a commit group unwound while its records were being installed; its \
                         frames are in the WAL, and the next open replays them"
                            .into(),
                    );
                }
            }
        }
        let mut abort = Abort(&db, true);
        hooks = write_and_install(&db, jobs, &firsts, &mut verdicts, tracked);

        // 5. Publish.
        db.publish_range(start, start + total);
        abort.1 = false;
    }
    drop(guard);
    if tracked {
        db.prune_span_markers();
    }
    for (i, (job, verdict)) in jobs.iter_mut().zip(verdicts).enumerate() {
        job.outcome = Some(match verdict {
            Err(error) => GroupOutcome {
                result: Err(error),
                hooks: Vec::new(),
            },
            Ok(()) => GroupOutcome {
                result: Ok(firsts[i] + job.prepared.order.len() as u64 - 1),
                hooks: hooks.get_mut(i).map(std::mem::take).unwrap_or_default(),
            },
        });
    }
}

/// Steps 3 and 4 of [`run_commit_group`], under `commit_mu`: encode and write
/// every accepted commit's frame, insert every record with one memtable batch
/// insert per write, then each commit's span markers. A commit whose write
/// failed gets the failure as its verdict and installs nothing. Returns each
/// commit's hook ops.
///
/// Each commit's records are grouped once, for its frame and its insert alike.
fn write_and_install(
    db: &DbInner,
    jobs: &[GroupJob],
    firsts: &[u64],
    verdicts: &mut [Result<()>],
    tracked: bool,
) -> Vec<Vec<(Arc<ColumnFamily>, Vec<CommitOp>)>> {
    let n = jobs.len();
    let mut hooks: Vec<Vec<(Arc<ColumnFamily>, Vec<CommitOp>)>> = (0..n).map(|_| Vec::new()).collect();
    let mut installed = vec![false; n];
    if let Some(unified) = &db.unified {
        let mut owners = Vec::with_capacity(n);
        let mut batches = Vec::with_capacity(n);
        for i in 0..n {
            if verdicts[i].is_err() {
                continue;
            }
            let job = &jobs[i];
            let mut items = Vec::with_capacity(job.prepared.order.len());
            for (_, (cf, records, _, ops, has_hook)) in
                job.txn.group_records(&job.prepared, firsts[i], 1)
            {
                let id = cf.id();
                items.extend(records.into_iter().map(|record| (id, record)));
                if has_hook {
                    hooks[i].push((cf, ops));
                }
            }
            owners.push(i);
            batches.push(items);
        }
        match unified.begin_group(&batches) {
            Ok(write) => {
                write.install_all(&batches);
                fire_install_faults(jobs, &owners);
                for &i in &owners {
                    installed[i] = true;
                }
                insert_markers(jobs, firsts, &installed, tracked);
                write.finish();
            }
            Err(error) => {
                for &i in &owners {
                    verdicts[i] = Err(error.duplicate());
                }
            }
        }
        return hooks;
    }
    // Per-family layout: every commit is single-family (checked before it
    // was queued); each family gets its commits' frames in one write, in
    // sequence order, and a family that fails fails only its own commits.
    type FamilyRun<'a> = (Arc<ColumnFamily>, Vec<usize>, Vec<Vec<RecordRef<'a>>>);
    let mut families: Vec<FamilyRun<'_>> = Vec::with_capacity(1);
    for i in 0..n {
        if verdicts[i].is_err() {
            continue;
        }
        let job = &jobs[i];
        for (_, (cf, records, _, ops, has_hook)) in job.txn.group_records(&job.prepared, firsts[i], 1)
        {
            if has_hook {
                hooks[i].push((cf.clone(), ops));
            }
            match families.iter_mut().find(|(c, ..)| Arc::ptr_eq(c, &cf)) {
                Some((_, owners, batches)) => {
                    owners.push(i);
                    batches.push(records);
                }
                None => families.push((cf, vec![i], vec![records])),
            }
        }
    }
    let mut writes = Vec::with_capacity(families.len());
    for (cf, owners, batches) in &families {
        match cf.begin_group(batches) {
            Ok(write) => {
                write.install_all(batches);
                fire_install_faults(jobs, owners);
                for &i in owners {
                    installed[i] = true;
                }
                writes.push(write);
            }
            Err(error) => {
                for &i in owners {
                    verdicts[i] = Err(error.duplicate());
                }
            }
        }
    }
    insert_markers(jobs, firsts, &installed, tracked);
    for write in writes {
        write.finish();
    }
    hooks
}

fn insert_markers(jobs: &[GroupJob], firsts: &[u64], installed: &[bool], tracked: bool) {
    if !tracked {
        return;
    }
    for i in (0..jobs.len()).filter(|&i| installed[i]) {
        jobs[i].txn.insert_group_markers(&jobs[i].prepared, firsts[i]);
    }
}

/// The test-only fault point of the install phase: after a write's records
/// are in its memtable, before the group is published (debug builds only).
fn fire_install_faults(jobs: &[GroupJob], owners: &[usize]) {
    #[cfg(debug_assertions)]
    for &i in owners {
        install_fault::fire(&jobs[i].txn, &jobs[i].prepared);
    }
    #[cfg(not(debug_assertions))]
    let _ = (jobs, owners);
}

/// Test-only fault injection inside the install phase (debug builds only):
/// make the install of a commit writing a given key unwind, or park until
/// released, to test a failure mid-install and a crash mid-install.
#[cfg(debug_assertions)]
pub(crate) mod install_fault {
    use super::{buf_slice, PreparedCommit, Txn};

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    pub(crate) enum Fault {
        /// Unwind (panic) in the install.
        Unwind,
        /// Sleep forever in the install (a crash test kills the process).
        Park,
    }

    static ARMED: parking_lot::Mutex<Option<(u64, Vec<u8>, Fault)>> = parking_lot::Mutex::new(None);

    /// Arm `fault` for the next install, in database `instance`, of a commit
    /// writing `key`. One shot.
    pub(crate) fn arm(instance: u64, key: &[u8], fault: Fault) {
        *ARMED.lock() = Some((instance, key.to_vec(), fault));
    }

    pub(super) fn fire(txn: &Txn, prepared: &PreparedCommit) {
        let fault = {
            let mut armed = ARMED.lock();
            let hit = armed.as_ref().is_some_and(|(instance, key, _)| {
                *instance == txn.db.instance_id
                    && prepared
                        .order
                        .iter()
                        .any(|&i| buf_slice(&txn.buf, txn.writes[i].key) == key.as_slice())
            });
            if !hit {
                return;
            }
            armed.take().map(|(_, _, fault)| fault)
        };
        match fault {
            Some(Fault::Unwind) => panic!("injected group-commit install failure"),
            Some(Fault::Park) => loop {
                std::thread::sleep(std::time::Duration::from_secs(3600));
            },
            None => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ColumnFamilyConfig;
    use crate::Options;

    thread_local! {
        /// Files every buffered write under one hash, so `WriteIndex` chains
        /// hold every key and family and each lookup must skip non-matches.
        pub(super) static COLLIDE_WRITE_HASHES: std::cell::Cell<bool> =
            const { std::cell::Cell::new(false) };
    }

    /// With every write hashed alike, the index is one chain through the whole
    /// buffer: lookups must still find exactly the newest write of their own
    /// family and key bytes, and a savepoint rollback must restore the chain
    /// head across interleaved keys.
    #[test]
    fn write_index_survives_total_hash_collision() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let a = db
            .create_column_family("a", ColumnFamilyConfig::default())
            .unwrap();
        let b = db
            .create_column_family("b", ColumnFamilyConfig::default())
            .unwrap();
        db.put(&a, b"k1", b"stored", Duration::ZERO).unwrap();
        COLLIDE_WRITE_HASHES.with(|c| c.set(true));
        let mut t = db.begin();
        t.set_write_index_min_for_tests(0);
        for i in 0..50u32 {
            let k = format!("k{}", i % 7);
            t.put(&a, k.as_bytes(), format!("a{i}").as_bytes(), Duration::ZERO)
                .unwrap();
            t.put(&b, k.as_bytes(), format!("b{i}").as_bytes(), Duration::ZERO)
                .unwrap();
            // Built on the first read, then maintained by every append.
            assert_eq!(t.get(&a, k.as_bytes()).unwrap(), format!("a{i}").as_bytes());
        }
        assert!(t.write_index.is_some());
        assert!(t.write_index.as_ref().unwrap().newest.len() == 1);
        t.set_savepoint("s").unwrap();
        t.delete(&a, b"k1").unwrap();
        t.put(&b, b"k1", b"later", Duration::ZERO).unwrap();
        t.put(&a, b"new", b"n", Duration::ZERO).unwrap();
        assert!(matches!(t.get(&a, b"k1"), Err(OndaError::NotFound)));
        assert_eq!(t.get(&b, b"k1").unwrap(), b"later");
        t.rollback_to_savepoint("s").unwrap();
        // k1 was last written at i = 43 (the largest i < 50 with i % 7 == 1).
        assert_eq!(t.get(&a, b"k1").unwrap(), b"a43");
        assert_eq!(t.get(&b, b"k1").unwrap(), b"b43");
        assert!(matches!(t.get(&a, b"new"), Err(OndaError::NotFound)));
        assert!(matches!(t.get(&a, b"absent"), Err(OndaError::NotFound)));
        let got = t.multi_get(&b, &[b"k6".as_slice(), b"k0".as_slice()]);
        assert_eq!(got[0].as_ref().unwrap(), b"b48");
        assert_eq!(got[1].as_ref().unwrap(), b"b49");
        COLLIDE_WRITE_HASHES.with(|c| c.set(false));
        t.rollback().unwrap();
        assert!(t.write_index.is_none());
    }

    #[test]
    fn reset_fixed_snapshot_waits_for_own_commit_floor() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let mut txn = db.begin_with_isolation(IsolationLevel::ReadCommitted);
        let reserved = db.inner.reserve_seq(1);
        db.inner.note_thread_commit(reserved);

        let barrier = Arc::new(std::sync::Barrier::new(2));
        let helper_barrier = barrier.clone();
        let inner = db.inner.clone();
        let helper = std::thread::spawn(move || {
            helper_barrier.wait();
            std::thread::sleep(Duration::from_millis(100));
            inner.publish_range(reserved, reserved + 1);
        });
        barrier.wait();

        txn.reset(IsolationLevel::Snapshot).unwrap();
        assert!(
            txn.read_seq >= reserved,
            "reset pinned {} below this thread's own commit floor {reserved}",
            txn.read_seq
        );
        helper.join().unwrap();
        txn.rollback().unwrap();
        db.close().unwrap();
    }

    /// The gap a fixed snapshot waits out is as long as the commit holding
    /// it open, and that commit may be stalled on a flush. The wait used to
    /// give up after one second and pin below the caller's own commit; a
    /// read-back of rows the thread had just ingested then came up short
    /// (seen on a slow CI disk in `tests/snapshot_self_conflict.rs`).
    #[test]
    fn a_fixed_snapshot_outwaits_a_commit_stalled_for_seconds() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        // Another thread's commit: reserved, and published only after 1.5 s.
        let stalled = db.inner.reserve_seq(1);
        // This thread's own commit, reserved after it and already complete.
        let own = db.inner.reserve_seq(1);
        db.inner.publish_range(own, own + 1);
        db.inner.note_thread_commit(own);
        assert!(db.inner.visible_seq() < own, "the gap must be open");

        let inner = db.inner.clone();
        let helper = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1500));
            inner.publish_range(stalled, stalled + 1);
        });

        let begun = std::time::Instant::now();
        let mut txn = db.begin_with_isolation(IsolationLevel::Snapshot);
        assert!(
            txn.read_seq >= own,
            "pinned {} below this thread's own commit {own} after {:?}",
            txn.read_seq,
            begun.elapsed()
        );
        helper.join().unwrap();
        txn.rollback().unwrap();
        db.close().unwrap();
    }

    #[test]
    fn txn_ids_are_monotonic_and_unique() {
        // Mirrors `database_instance_ids_are_monotonic_and_unique`: wait-die
        // needs a total order, and a repeated id would mean "the holder is the
        // requester" for two different transactions.
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(DB::open(Options::new(dir.path().to_str().unwrap())).unwrap());
        let mut threads = Vec::new();
        for _ in 0..8 {
            let db = db.clone();
            threads.push(std::thread::spawn(move || {
                (0..125)
                    .map(|_| db.begin_with_isolation(IsolationLevel::ReadCommitted).txn_id)
                    .collect::<Vec<u64>>()
            }));
        }
        let mut ids: Vec<u64> = threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect();
        assert_eq!(ids.len(), 1000);
        // Each thread's own ids increase; across threads the counter is shared,
        // so the union must simply be distinct.
        ids.sort_unstable();
        let before = ids.len();
        ids.dedup();
        assert_eq!(ids.len(), before, "two transactions shared an id");
        assert!(ids[0] >= 1, "0 is reserved for 'no owner'");
    }

    #[test]
    fn reset_assigns_a_younger_txn_id() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let mut txn = db.begin();
        let first = txn.txn_id;
        txn.reset(IsolationLevel::Snapshot).unwrap();
        assert!(
            txn.txn_id > first,
            "a reset transaction must be younger: {} -> {}",
            first,
            txn.txn_id
        );
        txn.rollback().unwrap();
        db.close().unwrap();
    }

    /// A lock grant hands over a stamp that publication has not reached yet.
    /// The refresh must wait it out rather than adopt a watermark that excludes
    /// the very write it waited for — and must not hang doing so.
    ///
    /// In-module because it needs `reserve_seq`/`publish_range` to hold the
    /// gap-free cursor down on purpose.
    #[test]
    fn refresh_waits_out_publication_gap() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("default", ColumnFamilyConfig::default())
            .unwrap();
        db.put(&cf, b"k", b"v0", Duration::ZERO).unwrap();

        // A third party holds an EARLIER range unpublished, so the cursor
        // cannot advance past it however many commits complete above.
        let held = db.inner.reserve_seq(1);
        // Begun BEFORE the write it is going to wait for, so its own snapshot
        // is stale by construction and only the refresh can save it.
        let mut next = db.begin_pessimistic();
        let mut writer = db.begin_pessimistic();
        writer.put(&cf, b"k", b"v1", Duration::ZERO).unwrap();
        writer.commit().unwrap();
        let visible = db.inner.visible_seq();
        assert!(
            visible < held,
            "the gap should still be open: visible {visible}, held {held}"
        );

        let inner = db.inner.clone();
        let opener = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            inner.publish_range(held, held + 1);
        });
        // The grant refreshes onto the committed write once the gap closes.
        assert_eq!(next.get_for_update(&cf, b"k").unwrap(), b"v1");
        next.put(&cf, b"k", b"v2", Duration::ZERO).unwrap();
        next.commit().expect("no conflict across a publication gap");
        opener.join().unwrap();
        db.close().unwrap();
    }

    #[test]
    fn prepared_write_order_is_last_write_wins_in_first_key_order() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("default", ColumnFamilyConfig::default())
            .unwrap();
        let mut txn = db.begin();
        txn.put(&cf, b"a", b"first", Duration::ZERO).unwrap();
        txn.put(&cf, b"b", b"only", Duration::ZERO).unwrap();
        txn.put(&cf, b"a", b"last", Duration::ZERO).unwrap();

        assert_eq!(txn.deduplicated_write_order(), vec![2, 1]);
    }

    #[test]
    fn txn_buf_reused_across_batches() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("default", ColumnFamilyConfig::default())
            .unwrap();
        // First batch grows a fresh buffer...
        let mut t = db.begin_with_isolation(IsolationLevel::ReadCommitted);
        assert_eq!(t.buf.capacity(), 0, "first txn on this thread starts cold");
        for i in 0..1000u32 {
            t.put(&cf, &i.to_be_bytes(), &[0u8; 100], Duration::ZERO)
                .unwrap();
        }
        let grown = t.buf.capacity();
        assert!(grown >= 1000 * 104);
        t.commit().unwrap();
        // ...the second arrives with that capacity from the pool: no growth.
        let mut t2 = db.begin_with_isolation(IsolationLevel::ReadCommitted);
        assert_eq!(t2.buf.capacity(), grown, "buffer not recycled");
        for i in 0..1000u32 {
            t2.put(&cf, &i.to_be_bytes(), &[0u8; 100], Duration::ZERO)
                .unwrap();
        }
        assert_eq!(t2.buf.capacity(), grown, "recycled buffer regrew");
        t2.commit().unwrap();
    }

    // ---- snapshot pin races ----------------------------------------------
    //
    // Every reader that picks a read sequence must make it visible to
    // compaction's `oldest_snapshot()` before a compaction can run past it.
    // Each test parks a reader (on its own thread) at `snapshot_pin_hook` —
    // right after it chose its sequence — and runs put + flush + compact on
    // this thread meanwhile. Without the pin, the compaction collects `v1`,
    // the version the reader's sequence entitles it to, and the key vanishes.

    use std::sync::mpsc;

    /// A database whose `k` is `v1`, flushed to a table so a later compaction
    /// can merge (and, unpinned, collect) it.
    fn race_fixture(dir: &std::path::Path) -> (Arc<DB>, Arc<ColumnFamily>) {
        let db = DB::open(Options::new(dir.to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("c", ColumnFamilyConfig::default())
            .unwrap();
        db.put(&cf, b"k", b"v1", Duration::ZERO).unwrap();
        db.flush_memtable(&cf).unwrap();
        (Arc::new(db), cf)
    }

    /// Shadow `k`'s `v1` and compact, so an unpinned `v1` is collected.
    fn shadow_and_compact(db: &DB, cf: &Arc<ColumnFamily>) {
        db.put(cf, b"k", b"v2", Duration::ZERO).unwrap();
        db.flush_memtable(cf).unwrap();
        db.compact(cf).unwrap();
    }

    /// Run `reader` on its own thread. `reader` is handed `arm`, which arms
    /// that thread's one-shot pin hook; when the hook fires, `racer` runs here
    /// while the reader is parked, and the reader resumes afterwards.
    fn race_pin<T: Send + 'static>(
        reader: impl FnOnce(&dyn Fn()) -> T + Send + 'static,
        racer: impl FnOnce(),
    ) -> T {
        let (paused_tx, paused_rx) = mpsc::channel::<()>();
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let handle = std::thread::spawn(move || {
            let resume_rx = std::sync::Mutex::new(Some(resume_rx));
            let arm = move || {
                let paused_tx = paused_tx.clone();
                let resume_rx = resume_rx.lock().unwrap().take().expect("armed twice");
                crate::db::set_snapshot_pin_hook(move || {
                    paused_tx.send(()).unwrap();
                    resume_rx.recv().unwrap();
                });
            };
            reader(&arm)
        });
        paused_rx
            .recv()
            .expect("the reader never reached its snapshot pin hook");
        racer();
        resume_tx.send(()).unwrap();
        handle.join().unwrap()
    }

    /// `begin` must call `arm` right before the call whose pin is under test.
    fn fixed_begin_race(begin: fn(&DB, &dyn Fn()) -> Txn) {
        let dir = tempfile::tempdir().unwrap();
        let (db, cf) = race_fixture(dir.path());
        let (rdb, rcf) = (db.clone(), cf.clone());
        let got = race_pin(
            move |arm| {
                let mut t = begin(&rdb, arm);
                t.get(&rcf, b"k")
            },
            || shadow_and_compact(&db, &cf),
        );
        assert_eq!(
            got.as_deref().ok(),
            Some(&b"v1"[..]),
            "a compaction between choosing and pinning the snapshot collected its version"
        );
    }

    #[test]
    fn begin_snapshot_pins_before_compaction_can_collect() {
        fixed_begin_race(|db, arm| {
            arm();
            db.begin_with_isolation(IsolationLevel::Snapshot)
        });
    }

    #[test]
    fn begin_repeatable_read_pins_before_compaction_can_collect() {
        fixed_begin_race(|db, arm| {
            arm();
            db.begin_with_isolation(IsolationLevel::RepeatableRead)
        });
    }

    #[test]
    fn begin_pessimistic_pins_before_compaction_can_collect() {
        fixed_begin_race(|db, arm| {
            arm();
            db.begin_pessimistic_with_isolation(IsolationLevel::Serializable)
        });
    }

    #[test]
    fn reset_pins_before_compaction_can_collect() {
        fixed_begin_race(|db, arm| {
            let mut t = db.begin_with_isolation(IsolationLevel::ReadCommitted);
            arm();
            t.reset(IsolationLevel::Snapshot).unwrap();
            t
        });
    }

    #[test]
    fn read_committed_iterator_pins_while_it_builds() {
        let dir = tempfile::tempdir().unwrap();
        let (db, cf) = race_fixture(dir.path());
        let (rdb, rcf) = (db.clone(), cf.clone());
        let seen = race_pin(
            move |arm| {
                let t = rdb.begin_with_isolation(IsolationLevel::ReadCommitted);
                arm();
                let mut it = t.new_iterator(&rcf);
                it.seek_to_first();
                let mut out = Vec::new();
                while it.valid() {
                    out.push((it.key().to_vec(), it.value().to_vec()));
                    it.next();
                }
                out
            },
            || shadow_and_compact(&db, &cf),
        );
        assert_eq!(seen, vec![(b"k".to_vec(), b"v1".to_vec())]);
    }

    #[test]
    fn tailing_iterator_pins_while_it_builds() {
        let dir = tempfile::tempdir().unwrap();
        let (db, cf) = race_fixture(dir.path());
        let (rdb, rcf) = (db.clone(), cf.clone());
        let seen = race_pin(
            move |arm| {
                arm();
                let mut tail = rdb.new_tailing_iterator(&rcf);
                tail.seek_to_first();
                let mut out = Vec::new();
                while tail.valid() {
                    out.push((tail.key().to_vec(), tail.value().to_vec()));
                    tail.next();
                }
                out
            },
            || shadow_and_compact(&db, &cf),
        );
        assert_eq!(seen, vec![(b"k".to_vec(), b"v1".to_vec())]);
    }

    #[test]
    fn tailing_refresh_pins_while_it_builds() {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("c", ColumnFamilyConfig::default())
            .unwrap();
        db.put(&cf, b"a", b"x", Duration::ZERO).unwrap();
        let db = Arc::new(db);
        let (rdb, rcf) = (db.clone(), cf.clone());
        let seen = race_pin(
            move |arm| {
                let mut tail = rdb.new_tailing_iterator(&rcf);
                tail.seek_to_first();
                assert_eq!(tail.key(), b"a");
                tail.next();
                assert!(!tail.valid());
                // Advance the floor past the segment, with `k = v1` on disk.
                rdb.put(&rcf, b"k", b"v1", Duration::ZERO).unwrap();
                rdb.flush_memtable(&rcf).unwrap();
                arm();
                assert!(tail.refresh(), "the refreshed segment lost k");
                (tail.key().to_vec(), tail.value().to_vec())
            },
            || shadow_and_compact(&db, &cf),
        );
        assert_eq!(seen, (b"k".to_vec(), b"v1".to_vec()));
    }

    /// A lock-grant refresh at `Serializable` must not adopt a snapshot that
    /// includes a write to a read-set key it never validated: a write landing
    /// between the validation and the adoption would sit at or below the new
    /// `read_seq`, where the commit-time validation cannot see it.
    #[test]
    fn serializable_refresh_cannot_adopt_an_unvalidated_write() {
        let dir = tempfile::tempdir().unwrap();
        let (db, cf) = race_fixture(dir.path());
        let (rdb, rcf) = (db.clone(), cf.clone());
        let outcome = race_pin(
            move |arm| {
                let mut t = rdb.begin_pessimistic_with_isolation(IsolationLevel::Serializable);
                assert_eq!(t.get(&rcf, b"k").unwrap(), b"v1");
                arm();
                t.refresh_snapshot(0)?;
                t.put(&rcf, b"z", b"derived-from-v1", Duration::ZERO)?;
                t.commit()
            },
            || db.put(&cf, b"k", b"v2", Duration::ZERO).unwrap(),
        );
        assert!(
            matches!(outcome, Err(OndaError::Conflict(_))),
            "committed a Serializable txn whose read of k was overwritten: {outcome:?}"
        );
    }

    /// The overlay holds only what the iterator's bounds can reach: one point
    /// write and the one span that straddles the bounds, out of a buffer of
    /// thousands (wavesdb f5a5dc4) — and an unbounded overlay still holds all.
    #[test]
    fn overlay_holds_only_reachable_writes() {
        use std::ops::Bound;
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        db.enable_format_capabilities(crate::format::CAP_RANGE_DELETES)
            .unwrap();
        let cf = db
            .create_column_family("d", ColumnFamilyConfig::default())
            .unwrap();
        let mut t = db.begin();
        for i in 0..2_000u32 {
            let k = format!("k{i:05}");
            t.put(&cf, k.as_bytes(), b"v", Duration::ZERO).unwrap();
        }
        for i in 0..100u32 {
            let (s, e) = (format!("r{i:03}a"), format!("r{i:03}b"));
            t.delete_range(&cf, s.as_bytes(), e.as_bytes()).unwrap();
        }
        // Straddles the lower bound below.
        t.delete_range(&cf, b"k01000a", b"k01000c").unwrap();
        let bounds = OverlayBounds {
            cmp: cf.comparator(),
            lower: Bound::Included(b"k01000b"),
            upper: Bound::Included(b"k01001"),
        };
        let mem = t.plain_overlay(&cf, cf_id(&cf), 1, &bounds).unwrap();
        assert_eq!(mem.num_entries(), 1);
        assert_eq!(mem.ranges().len(), 1);

        let none = OverlayBounds {
            cmp: cf.comparator(),
            lower: Bound::Included(b"x"),
            upper: Bound::Unbounded,
        };
        assert!(t.plain_overlay(&cf, cf_id(&cf), 1, &none).is_none());

        let all = OverlayBounds {
            cmp: cf.comparator(),
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        };
        let mem = t.plain_overlay(&cf, cf_id(&cf), 1, &all).unwrap();
        assert_eq!(mem.num_entries(), 2_000);
        assert_eq!(mem.ranges().len(), 101);
        t.rollback().unwrap();
        db.close().unwrap();
    }

    fn group_job(txn: Txn) -> GroupJob {
        let prepared = txn.prepare_commit();
        GroupJob {
            txn: Box::new(txn),
            prepared,
            outcome: None,
        }
    }

    fn outcome(job: &GroupJob) -> &Result<u64> {
        &job.outcome.as_ref().expect("the leader finished the job").result
    }

    /// One group, run by hand: a later validating member that writes (or, at
    /// `Serializable`, read) a key an earlier member wrote is refused — the
    /// earlier write is not installed yet when the group is validated, so
    /// `peek_seq` cannot report it — and the refused members fail alone:
    /// the others commit at consecutive sequences, and only their records
    /// are published.
    #[test]
    fn a_group_refuses_conflicts_with_its_own_earlier_members_alone() {
        for unified in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut opts = Options::new(dir.path().to_str().unwrap());
            opts.unified_memtable = unified;
            let db = DB::open(opts).unwrap();
            let cf = db
                .create_column_family("c", ColumnFamilyConfig::default())
                .unwrap();
            db.put(&cf, b"k", b"0", Duration::ZERO).unwrap();
            let before = db.inner.visible_seq();

            // All four begin before any of them commits.
            let mut first = db.begin_with_isolation(IsolationLevel::ReadCommitted);
            first.put(&cf, b"k", b"first", Duration::ZERO).unwrap();
            let mut writer = db.begin_with_isolation(IsolationLevel::Snapshot);
            writer.put(&cf, b"k", b"lost", Duration::ZERO).unwrap();
            let mut reader = db.begin_with_isolation(IsolationLevel::Serializable);
            assert_eq!(reader.get(&cf, b"k").unwrap(), b"0");
            reader.put(&cf, b"elsewhere", b"skewed", Duration::ZERO).unwrap();
            let mut bystander = db.begin_with_isolation(IsolationLevel::Snapshot);
            bystander.put(&cf, b"z", b"z", Duration::ZERO).unwrap();
            bystander.put(&cf, b"y", b"y", Duration::ZERO).unwrap();

            let mut jobs: Vec<GroupJob> = [first, writer, reader, bystander]
                .into_iter()
                .map(group_job)
                .collect();
            run_commit_group(&mut jobs);

            assert_eq!(*outcome(&jobs[0]).as_ref().unwrap(), before + 1);
            assert!(matches!(outcome(&jobs[1]), Err(OndaError::Conflict(_))));
            assert!(matches!(outcome(&jobs[2]), Err(OndaError::Conflict(_))));
            // Two records, the next two sequences: the refused members took
            // none.
            assert_eq!(*outcome(&jobs[3]).as_ref().unwrap(), before + 3);
            assert_eq!(db.inner.visible_seq(), before + 3, "unified={unified}");
            assert_eq!(db.get(&cf, b"k").unwrap(), b"first");
            assert_eq!(db.get(&cf, b"z").unwrap(), b"z");
            assert!(db.get(&cf, b"elsewhere").is_err());
            drop(jobs);
            db.close().unwrap();
        }
    }

    /// Run `op` on another thread while this one holds `commit_mu`, and poison
    /// the database once `op` has had ample time to block on the lock — the
    /// state a commit is in when the group ahead of it tears its WAL append or
    /// unwinds mid-install. Returns what `op` returned. (If `op` had not reached
    /// the lock yet, its first poison check refuses it anyway: the test can
    /// only pass spuriously, never fail spuriously.)
    fn poisoned_while_waiting_for_commit_mu(
        db: &DB,
        op: impl FnOnce() -> Result<()> + Send,
    ) -> Result<()> {
        let guard = db.inner.commit_mu.lock();
        std::thread::scope(|scope| {
            let handle = scope.spawn(op);
            std::thread::sleep(Duration::from_millis(200));
            db.inner
                .poison
                .set("simulated failure of the commit group ahead".into());
            drop(guard);
            handle.join().unwrap()
        })
    }

    fn assert_poisoned(what: &str, result: Result<()>) {
        assert!(
            matches!(result, Err(OndaError::Poisoned(_))),
            "{what}: a write that waited on commit_mu while the database was poisoned must \
             be refused, got {result:?}"
        );
    }

    /// Every write path re-checks the fail-stop flag after it takes `commit_mu`:
    /// the database can be poisoned while a writer waits for the lock (a group
    /// ahead of it tore its WAL append, or unwound mid-install with its block
    /// unpublished), and a writer that went on would append behind the torn
    /// frame, or install above the unpublished block, and return `Ok`.
    #[test]
    fn every_write_path_rechecks_poison_under_commit_mu() {
        let open = |unified: bool, managed: bool, caps: u64| {
            let dir = tempfile::tempdir().unwrap();
            let mut opts = Options::new(dir.path().to_str().unwrap());
            opts.unified_memtable = unified;
            opts.managed_mode = managed;
            let db = DB::open(opts).unwrap();
            if caps != 0 {
                db.enable_format_capabilities(caps).unwrap();
            }
            let cf = db
                .create_column_family("c", ColumnFamilyConfig::default())
                .unwrap();
            (dir, db, cf)
        };
        for unified in [false, true] {
            let layout = if unified { "unified" } else { "per-cf" };

            let (_dir, db, cf) = open(unified, false, 0);
            let result = poisoned_while_waiting_for_commit_mu(&db, || {
                db.put(&cf, b"k", b"v", Duration::ZERO)
            });
            assert_poisoned(&format!("{layout} put"), result);
            assert!(db.get(&cf, b"k").is_err(), "{layout} put installed nothing");

            let (_dir, db, cf) = open(unified, false, crate::format::CAP_RANGE_DELETES);
            let result = poisoned_while_waiting_for_commit_mu(&db, || {
                db.delete_range(&cf, b"a", b"z")
            });
            assert_poisoned(&format!("{layout} delete_range"), result);
        }

        // Prepared transactions (unified layout only).
        let id = [9u8; 16];
        let (_dir, db, cf) = open(true, false, crate::format::CAP_TXN_DECISIONS);
        let mut t = db.begin();
        t.put(&cf, b"p", b"v", Duration::ZERO).unwrap();
        let result = poisoned_while_waiting_for_commit_mu(&db, move || t.prepare(&id).map(|_| ()));
        assert_poisoned("prepare", result);

        for commit in [true, false] {
            let (_dir, db, cf) = open(true, false, crate::format::CAP_TXN_DECISIONS);
            let mut t = db.begin();
            t.put(&cf, b"p", b"v", Duration::ZERO).unwrap();
            t.prepare(&id).unwrap();
            let result = poisoned_while_waiting_for_commit_mu(&db, || {
                if commit {
                    db.commit_prepared(&id)
                } else {
                    db.abort_prepared(&id)
                }
            });
            assert_poisoned(if commit { "commit_prepared" } else { "abort_prepared" }, result);
        }

        // Managed commits, with records and empty (which consumes its sequence).
        for empty in [false, true] {
            let (_dir, db, cf) = open(true, true, 0);
            let mut t = db.begin_with_isolation(IsolationLevel::Snapshot);
            if !empty {
                t.put(&cf, b"m", b"v", Duration::ZERO).unwrap();
            }
            let result = poisoned_while_waiting_for_commit_mu(&db, move || t.commit_at(5));
            assert_poisoned(if empty { "empty commit_at" } else { "commit_at" }, result);
            assert_eq!(db.inner.visible_seq(), 0, "a refused managed commit consumes nothing");
        }
    }
}
