# Concurrency & safety

The default build is `#![deny(unsafe_code)]`, with one localized audited
exception for Linux `clock_gettime(CLOCK_REALTIME_COARSE)` in `util.rs`. The
`unsafe-fastpath` feature additionally permits exactly two implementation areas
— `memtable_arena.rs` and the mmap paths in `sst/reader.rs` / `sst/mod.rs` —
whose contracts are spelled out below. Adding unsafe anywhere else needs a
documented contract here and a strong measured justification.

## Fail-stop poisoning (`util::Poison`)

After a failed fsync the kernel may have dropped the dirty pages it could not
persist, so retrying can silently lose already-acknowledged data. Any
durability failure — WAL fsync (group commit, interval thread, manual
`sync_wal`), a failed or partial WAL frame write (any append: commit, group,
prepare, decision — every append goes to one stream, so a torn frame would
end replay before every later one), a group-commit install that unwinds, a
background flush, or a manifest persist — trips one DB-wide flag. From then
on every write fails with `OndaError::Poisoned` (reads keep working);
`DB::poisoned()` reports the first failure's reason.

**Every write path checks the flag again after it takes `commit_mu`** (the
single-commit path, the group leader, `Txn::prepare`, `commit_prepared`,
`abort_prepared`, an empty managed commit), not only before: the database
can be poisoned while a writer waits for the lock — a group ahead of it tore
its append, or unwound with its block unpublished — and a writer that went
on would append behind the torn frame, or install above the unpublished
block, and return `Ok` (`txn::tests::every_write_path_rechecks_poison_under_commit_mu`,
`a_torn_wal_append_fail_stops_the_database`). The only recovery is reopening the database. Exception: a
flush that fails because its CF was dropped/cleared mid-flight does not poison
(the failure is expected — its directory is gone).

## MVCC

- `DbInner::next_seq` (AtomicU64): commit reserves `[start, start+n)` via
  `reserve_seq`.
  A managed database (§ Managed sequence mode) never reserves: its caller
  admits each commit at a sequence it chose, and `observe_seq` publishes it.
- `DbInner::visible` + `PublishState { cursor, completed }`: `publish_range`
  records completed ranges and advances `visible` **gap-free** — a commit's
  records become readable only when every earlier sequence has also completed.
  Readers snapshot `visible_seq()`; nothing ever reads at `next_seq`.
- Snapshots: `snapshots: Mutex<BTreeMap<seq, refcount>>`;
  Repeatable-Read/Snapshot/Serializable txns pin their `read_seq` via
  `acquire_fixed_snapshot` (own-floor wait + `acquire_visible_snapshot`) and
  `release_snapshot`. Compaction's version GC keeps every version newer than
  `oldest_snapshot()` — and, in a managed database, at or above its discard
  floor: `DbInner::retention_floor` (§ Managed sequence mode).
  A removal at the bottom (or a fold) also needs nothing older above the
  job's inputs: `FrozenJob::may_remove` (§ Versions above a compaction's
  inputs) — position does not order sequences beside an ingestion.
  A standalone `SnapshotHandle` (`DB::snapshot`, `snapshot.rs`) is one more
  entry in the same map: it pins through `acquire_visible_snapshot`, which reads
  `visible_seq()` **under** the `snapshots` lock (the lock `oldest_snapshot()`
  holds while it reads the watermark), so no compaction can pick a GC floor
  above the pin in the window between reading the watermark and registering
  it. Clones share one pin (`Arc`); the last drop releases it. Excise and
  span-index pruning key off `oldest_snapshot()` too, so a handle holds them
  back exactly as a transaction does. **Every** pin is taken this way — there
  is no two-step "read the watermark, then register it" left: transaction
  `begin`/`reset`, the pessimistic grant refresh, `SnapshotHandle`, and the
  transient `pin_read_floor` guard that read-committed `Txn` iterators and
  tailing-iterator segments hold only while they build (once built, an
  iterator owns its tables and memtables). A read at a sequence chosen and
  pinned in two steps could have its version collected by a compaction running
  in between (regressions: `txn::tests::*_pins_*`, deterministic via the
  `cfg(test)` `snapshot_pin_hook`).
  Point reads (`DB::get`, read-committed `Txn::get`) still read the floor and
  then their sources without a pin: that window spans a whole flush **and**
  a compaction of the key between two instructions, and closing it on the
  point-read hot path would put the `snapshots` mutex on every `get`. Known,
  not fixed.
- Shared read resources (`read_resources.rs`): `BlockCache` and `TableCache`
  are *views* — `Arc` storage plus a namespace id — and both key on
  `(namespace, file id)`, so leased databases share one budget without ever
  aliasing two databases' table ids. `ReadResources::state` (a leaf mutex)
  counts leases per namespace. A leased database's `close` skips closing its
  readers (`CfCtx::shared_reads`: another open of the same namespace may be
  reading through them) and drops the lease last; the last lease of a
  namespace purges that namespace's readers (closing their file handles) and
  blocks, and after `ReadResources::close` the last lease empties all three
  caches. Only read-only opens may lease — a writer's compaction would delete
  files a shared reader holds.
- Isolation (`txn.rs`): `DB::begin` uses `Options::default_isolation`
  (default `Snapshot`, not persisted); ReadUncommitted/ReadCommitted read live `visible_seq`;
  the pinned levels read their snapshot. Snapshot+Serializable serialize
  commit-time validation under `commit_mu` and abort with `Conflict` on
  write-write conflicts (first-committer-wins). **Serializable validates point
  reads only** (`read_set`/`read_cfs`) — range scans are not tracked; phantoms
  are possible and this is documented API behavior, not a bug to "fix"
  silently.
- **Read-your-own-writes floor** (`de50da9`): `visible_seq` advances gap-free,
  so while another thread's earlier-reserved commit is in flight, a thread's
  own completed commit sits *above* the watermark and a ReadCommitted `get()`
  right after `put()` returned the PREVIOUS value. `THREAD_COMMIT_FLOOR` (a
  thread-local keyed by a process-monotonic `DbInner::instance_id`) gives ReadCommitted point reads and
  iterators `max(visible_seq, own_floor)`. Fixed-snapshot levels keep the
  gap-free watermark on purpose — the floor may sit inside a publication gap,
  which is acceptable for read-committed but not for repeatable reads.

### The own-floor wait

A fixed snapshot (`RepeatableRead`, `Snapshot`, `Serializable`, a
`SnapshotHandle`) cannot use the floor: it would sit inside a publication gap.
It waits instead, in `DbInner::wait_visible_at_own_floor`, until the watermark
has reached its thread's own last commit, and only then pins. Without the wait
a transaction conflicts with its own earlier serial write, and a scan begun
right after `Ingestion::finish` misses the rows it just ingested.

The gap closes when the commit holding the cursor down publishes, and that
commit may be **stalled on a flush**: `ColumnFamily::apply_commit_with_ranges`
waits for the sealed-memtable queue inside the apply, after the range was
reserved. So the wait is as long as a write stall, not as long as a WAL append.
Until 0.20.0 it gave up after one second and pinned the plain watermark, which
a flush on a slow disk outlasts (seen as 2 short read-backs in 147 on Linux CI,
`tests/snapshot_self_conflict.rs`). The bound is now `OWN_FLOOR_WAIT`, 30
seconds: it guards only a range that is never published and a closing
database, and an expiry is logged. The wait spins for 2 ms and then sleeps in
200 µs steps, so a `begin` behind a stalled writer costs no CPU. The grant of
a pessimistic lock uses the same wait (`Txn::refresh_snapshot`).

### Known defect: the floor does not fully hold under `unsafe-fastpath`

`tests/read_your_writes.rs::get_sees_own_put_under_concurrent_writes` fails
intermittently, **but only with `--features unsafe-fastpath`**. The failure is
not the lost-write assertion the test was written for: it panics on the `Err`
arm with **`get failed: NotFound`** — a `get` returns NotFound for a key the
same thread just successfully `put`.

Measured with 8 concurrent copies of the test binary: **2/48 on v0.6.0, 1/48 on
v0.5.0**. Never reproduced running the test alone (0/8 isolated, 0/24 under
synthetic CPU load) — it needs real multi-process contention. Failures land
within 0.06–0.20 s, i.e. in the first handful of the 50,000 iterations, which
points at an early/rotation window rather than slow drift.

**Pre-existing, not a 0.6.0 regression** — v0.5.0 reproduces it. Recorded here
rather than silently carried: the default (safe) build is unaffected, and no
consumer that builds with default features is exposed.

**Narrowed 2026-07-28 by two measured experiments** (the diagnostics were
throwaway; the reproduction lives in `tests/read_your_writes.rs`):

1. **It is transient, not a lost write.** Re-reading the key immediately after
   the failure returns the correct value, and so does a read after a
   `yield_now`. So nothing is dropped or overwritten — a read momentarily fails
   to see data that is present the whole time. This is a read-visibility
   defect, not a durability one.
2. **Rotation, flush, compaction and the SSTable path are all excluded.** With
   `write_buffer_size` raised to 2 GiB, so the memtable can never rotate and no
   flush or L0 install can occur, the failure still reproduces. It is therefore
   inside the arena memtable itself — `ArenaShard::get` / `find_ge` /
   `descend` / `insert_node` — and not in any interaction with the rest of the
   engine. The unified store is likewise not involved: `unified_memtable`
   defaults to `false`.

What has been checked and found sound: the arena is chunked with boxed
fixed-size chunks, so node pointers never move; inserts are serialized by the
arena lock; the link loop publishes each level with `Release` against the
reader's `Acquire`; `ColumnFamily::get` takes one consistent
`(mem, imms, tables)` snapshot under the state read lock; rotation swaps the
memtable and pushes the imm under a single `state.write()`; and both flush
paths install the SSTable *before* removing the immutable.

Still unexplained, and the place to look next: `self.height` is stored and
loaded `Relaxed` and is raised *before* the new node's levels are linked. Each
individual interleaving traced by hand so far comes out correct, so either the
argument has a hole or the race is elsewhere in the traversal — `cmp_node`'s
8-byte prefix shortcut and the shard selection used by `put` versus `get` are
the two unexamined candidates.

## Lock inventory (order within = acquisition order; never invert)

| Lock | Guards | Held across |
|---|---|---|
| `DbInner::commit_queue` (Mutex, plus one Mutex+Condvar per waiting commit) | the group-commit queue (issue #62, `group_commit.rs`): pending jobs (leadership and the count of committers inside are atomics beside it) | one push, one take of a batch, or one leadership hand-off. A **leaf**: nothing is acquired under it, it is never taken with `commit_mu` held, and the leader takes `commit_mu` only after releasing it. A follower waits on its own slot holding no engine lock (only what its transaction already held — its snapshot pin, its 3.3 point locks — exactly as it held them while waiting for `commit_mu` before) |
| `DbInner::commit_mu` | **every** commit, at every isolation level (3.2 phase rule 5); before that, only Snapshot/Serializable validation + apply and any commit containing a range delete (1.2) | reservation check → conflict check → apply → publish → span-marker insert; for a group-commit leader, all of that for every commit of its group, checks first, then one WAL write for the group (§ Group commit). In `commit_prepared` it additionally spans the **decision fsync**. A checkpoint's cut (`DbInner::cut_for_snapshot`) holds it across the seal of every memtable — one WAL segment close per memtable that holds writes, never the flushes — see § Checkpoint cut |
| `DbInner::prepared` (Mutex) | the prepared-transaction reservation registry (3.2) | one hash probe on the commit path; the whole of `Txn::prepare`'s validate-and-register; the whole of `commit_prepared`/`abort_prepared` including their decision fsync. Taken **inside** `commit_mu`, never outside it on a write path, and never while `wal_gens` is held (`wal_gens` may be taken inside it). `commit_prepared` and `abort_prepared` take a unified writer slot first and hold it across: no path waits for a writer slot while holding it |
| `DbInner::txn_locks` (Mutex + per-entry Condvars) | point locks held by pessimistic transactions (3.3) | one acquire, one release, or one mass wake. A **leaf** on the acquisition path: `acquire` parks holding nothing else, and a parked waiter holds the table mutex only between wake-ups. The one nesting is `commit_mu` → `txn_locks` (`Txn::prepare`'s lock-to-reservation conversion, and `commit`'s early returns, which call `release` under the guard); **never** the reverse |
| `DbInner::wal_gens` (Mutex) | unified WAL generation pins and the retirement sweep (3.2) | one pin, one release, or one sweep. A **leaf**: nothing is taken inside it. Taken alone, or inside `prepared` (a resolve recording its tombstone, a sweep confirming unlinks); the unlinking and the directory fsync happen with neither held |
| `DbInner::span_index` (Mutex+Condvar) | committed-span markers (1.2) | one check, one insert, or one prune; **never held across IO**. Also taken alone, ahead of `commit_mu`, for a range commit's (blocking) capacity reservation; a grouped point commit's reservation is the non-blocking `try_reserve`, taken by the leader under `commit_mu` |
| `ManagedState::discard_mu` (Mutex, `managed.rs`) | the discard floor's check-then-persist | the whole of `DB::set_discard_seq`: the monotonicity checks, the WAL sync that makes the last commit durable (`sync_admitted`), the live-reader check that turns readers away, the `catalog_txn_built` that makes the floor durable, and the store that exposes it. Taken holding nothing; **before** each family's and the unified store's `rot` → `state` (read) → the WAL stripe mutexes (the sync, one log at a time, all released before the next step), **before** `snapshots` (one critical section) and **before** `manifest_mu`, never after any of them. No commit, read or compaction path takes it — they read the floor as an atomic |
| `DbInner::cf_lifecycle_mu` (2.2) | the catalog-shape changes that validate before they publish: CF create / create-many / drop / clear, partition-rule add/remove, `alter_column_family` | validation → `catalog_txn` → publish. Taken **before** `manifest_mu`, never after. Also held by a checkpoint or backup from before its cut until the memtables it sealed are flushed (`DB::plan_snapshot`), so no family is created, dropped or cleared in between; it is then taken **before** `commit_mu`, and no commit path takes it |
| `DbInner::enable_mu` | the capability word against concurrent `enable_capability` calls | one enable: staging → snapshot write → switch, taking `manifest_mu` under it. Also held by a checkpoint or backup, after `cf_lifecycle_mu` and before `commit_mu`, from before its cut until the cut's flushes are in (`DbInner::hold_capabilities`): those flushes read the live word. No commit, flush or compaction path takes it |
| `DbInner::manifest_mu` | manifest rebuild + save; under `CAP_MANIFEST_EDITS` also the edit append, the publish step and the snapshot-compaction trigger | whole `persist_manifest`, a whole `catalog_txn`, or a whole capability enable (`enable_capability`: staging, snapshot write and the switch of the capability word, so no transaction lands between them); a checkpoint's cut holds it across its seals, the snapshot write and the catalog load |
| `DbInner::publish` (Mutex) | publish cursor | short |
| `DbInner::file_deletion.paused` | pause counter + deferred-delete list | short; `pause_deletions` returns an RAII guard. Never held across the unlink or the channel send |
| `DbInner::file_deletion.worker.{tx,handle}` | deletion-queue sender / join handle | one unbounded `send` (never blocks) or one `take`; the join in `drain_deletions` happens with neither held |
| `ColumnFamily::rot` (Mutex+Condvar) | `active_writers`, `rotating`, `preparing`, `retiring`, `writes_closed` (a clear flushing first), `flushes` (in-flight flush claims) | gate checks, rotation drain; a drop's/clear's `begin_retire` waits on its condvar (holding `cf_lifecycle_mu`, nothing else) for in-flight rotations and flush claims; a flush's `await_flush_turn` waits on it (holding nothing else) for older memtables to publish. `publish_flush` takes it inside `manifest_mu` and before `state`, so nothing may take `manifest_mu` while holding `rot` |
| `ColumnFamily::state` (RwLock) | memtable/WAL handles, imm queue, levels | read: clone handles; write: swap/install — keep short |
| `ColumnFamily::compact_mu` (Mutex) | whole-CF compaction operations | manual compaction sweep and FIFO eviction; acquired before the whole-keyspace range lock |
| `ColumnFamily::range_locks` | key ranges being rewritten | bounded compaction jobs use non-blocking acquisition, and **recheck their inputs against the level set once the lock is held** (`compaction::lock_job`: the inputs were chosen before the lock, so another job on the range may have retired them or added to the target level in between; a stale choice is dropped, never run); attach takes the whole keyspace; detach and part moves block on the affected partition span, including copy + manifest flip; delete-only excise (1.2) uses `parts::try_lock_key_span` — non-blocking over the union of its candidates' **span** bounds, held across revalidation, the catalog transaction and file retirement |
| `ColumnFamily::live_partition_rules` (RwLock) | the live partition-rule set | one read acquisition to validate a candidate set, one write acquisition to append/remove it inside the transaction's publish step. Exclusion between concurrent duplicate adds comes from `cf_lifecycle_mu`, which spans both (exactly one wins) |
| `ColumnFamily::live_tuning` (`tuning::TuningCell`, RwLock of an `Arc<LiveTuning>`) | the live alterable options (`alter_column_family`) | a leaf: readers clone the `Arc` and release at once (a job keeps its snapshot, never the lock); the one writer is `publish_tuning`, inside the transaction's publish step under `manifest_mu`, which also stores the commit-path mirrors (soft/hard limits) and the shared vlog cache limit before releasing it. Nothing is acquired while it is held |
| `Wal::qstate` / per-stripe file mutexes | group-commit queue / file appends | one frame write |
| `ArenaShard::arena` (Mutex) | skip-list structure per shard | one batch group's inserts |
| `RangeTombstoneSet::inner` (RwLock) | one memtable's range tombstones, their fragment cache and — in the unified memtable — the comparators bound to its families | one insert, one probe, or one fragment build |
| `FamilyComparators` (RwLock, `UnifiedStore::families`) | the unified layout's family id → comparator registry | one map lookup or update. A **leaf**: read with a range set's write lock held (binding a family at its first span), written from `register_cf`/`unregister_cf` inside a catalog transaction's publish step and never with a range set's lock held |
| `commit_hook` (Mutex) | hook fn | hook invocation |
| `DbInner::span_permits` (Mutex&lt;usize&gt;) | count of free compaction **span workers** (0.8) | one non-blocking take/release; never held across IO |
| `CfCtx::block_reads` (`util::Semaphore`, Mutex&lt;usize&gt; + Condvar) | free permits for batched-get data-block reads on slow tiers (P5, `Options::max_concurrent_block_reads`) | the **permit** (not the mutex) is held across exactly one `read_data_block`; the mutex only for take/release. A **leaf**: a permit holder takes no engine lock — the read path below it only touches the block cache's shard locks and the storage backend. `multi_get` holds no CF lock while it waits (its source snapshot is `Arc`s taken earlier) |
| `DiskCache::state` (Mutex, `local_cache.rs`, P8) | the local disk cache's bookkeeping (entry sizes, LRU order, byte total) | one map update per lookup/admission/eviction; **never held across file IO** (entry reads, writes, renames and unlinks happen outside it). A leaf: taken from a reader's block-miss path, which holds no engine lock |
| `<dir>/LOCK` (OS advisory file lock) | whole DB directory against other processes/handles | entire open→close lifetime; exclusive for read-write, shared for read-only opens; second open fails with `OndaError::Locked` |

Order among the four that meet: `cf_lifecycle_mu` → `manifest_mu` → `cfs` →
`ColumnFamily::state`. `catalog_txn` runs its publish closure while holding
`manifest_mu`, and `write_snapshot` takes `cfs.read()` under the same lock, so
**no caller may hold `cfs.write()` across a catalog transaction** — that is why
`create_column_family` and friends serialize on `cf_lifecycle_mu` instead of on
the registry lock they used before 2.2.

`commit_mu` sits between the first two: `cf_lifecycle_mu` → `commit_mu` →
`manifest_mu`, **never the reverse**. A drop or clear takes `commit_mu` under
`cf_lifecycle_mu` for one short critical section
(`DbInner::retire_unless_prepared`, below) and releases it before its catalog
transaction; a commit that has to write the catalog (`Txn::prepare` taking a
capability does so before the lock) never asks for `cf_lifecycle_mu`.
A checkpoint's cut takes the longest chain in the engine, all of it in that
direction: `cf_lifecycle_mu` → `enable_mu` → `commit_mu` → `manifest_mu` →
`ColumnFamily::rot` → `state` (§ Checkpoint cut).

Other safe patterns used: rotation drops `rot` while opening the next WAL file;
commit runs hooks after dropping `commit_mu`, and so does `commit_prepared`.

### Prepared transactions: the registry and the pins (3.2)

Two pieces of state, two locks, nested only one way: **`prepared` → `wal_gens`**,
never the reverse. Three paths nest them, all for one reason — an id's
retiring mark (in `prepared`) and the tombstones that keep it spent (in
`wal_gens`) must change together, or an id is free for an instant while frames
naming it are on disk:

- `commit_prepared` and `abort_prepared` record the pair's tombstone
  (`WalGenState::resolved`) before releasing `prepared`, so from the moment the
  entry leaves the registry a tombstone names the id. Both take a **writer
  slot before `prepared`** and hold it until the tombstone is recorded
  (`UnifiedStore::decide_in`): taking a slot waits out the immutable-count
  stall, which only a finishing flush ends, and a flush's sweep takes
  `prepared` before its memtable leaves the queue — waiting for the slot
  under `prepared` deadlocked the two, and every commit behind `commit_mu`.
  Holding the slot to the tombstone keeps the decision's generation from
  being sealed until something orders it after its prepare's; released
  first, a flush could unlink the decision's generation while the prepare's
  stayed, and the next open found the transaction undecided;
- recovery marks an id retiring and records its pair under both;
- `sweep_wal_gens` confirms its unlinks and releases the ids that frees under
  both, skipping an id still registered. Released between the two, an id
  whose older tombstone (an old binary's reused id) retired could be resolved
  in between, its new retiring mark then dropped by the sweep's `forget`: a
  retry answered `NotFound` and a new prepare reused the id with the old
  frames on disk, which the next open refused as `Corruption`.

**`DbInner::prepared` — the reservation registry.** `Txn::prepare` validates at
the transaction's own isolation level, checks the registry for overlap (keys
and, below, spans), checks the
id, checks the byte cap, appends and fsyncs the prepare frame, registers and
pins the frame's generation — all under **one** `commit_mu` acquisition, and
the last four under one **writer slot** of the unified store
(`UnifiedStore::writer_slot`). `commit_mu` keeps other commits out; the slot
keeps *rotation* out, which `commit_mu` does not (`DB::flush_memtable` takes
no commit lock): without it a rotation could seal the generation between the
fsync and the pin and its flush unlink the files, leaving a prepare that
returned `Ok` with no durable copy. From that moment the reserved keys are
protected from every other writer, which is what makes the central guarantee
true: *a `prepare` that returns `Ok` cannot subsequently lose a conflict*, so
`commit_prepared` can only fail on durability.

Phase rule 5 is the other half: **every** commit checks the registry, under
`commit_mu`. That extends `commit_mu` to `ReadUncommitted`, `ReadCommitted` and
`RepeatableRead`, which took no lock before 3.2 — including every single-op
`DB::put`/`DB::delete`, which begins a `ReadCommitted` transaction. Putting the
check outside the lock would be a TOCTOU: releasing the registry lock before
taking `commit_mu` leaves a window in which a concurrent `prepare` registers
between an ordinary commit's check and its apply, and first-preparer-wins stops
meaning anything.

The steady state — no prepared transaction anywhere — costs one relaxed load:
`DbInner::prepared_live` is written only under `commit_mu`, so a commit reading
it under the same lock cannot see a stale zero, and the registry mutex is never
touched. The check is also **non-blocking**: it never waits on a prepared owner,
so an abandoned prepare degrades one key range rather than the whole write path.

**Span reservations (`CAP_PREPARED_RANGE_DELETES`).** A prepared range delete
reserves its half-open interval exactly as a prepared point write reserves its
key, and the registry holds the two side by side: `by_key`, a hash of
`(cf id, key)`, and `spans`, one `CfSpans` per family that has any — the
family's reserved spans **sorted by start under that family's comparator**,
with a prefix-maximum index over their ends (`reach`), so both questions are a
binary search rather than a walk:

| Writer | Probe | Refused when |
|---|---|---|
| point write (put, delete, single delete, merge) | `conflict_for_key` | the key is in `by_key`, or `start <= key < end` for a reserved span of its family |
| range delete | `conflict_for_span` | it overlaps a reserved span of its family, or covers a key in `by_key` (a linear walk of the reserved keys, as before bit 12) |

Both run from `Txn::reservation_hit`, which `Txn::check_reservations` (the
rule-5 funnel of every commit) and `Txn::prepare` share, so every commit path
— `DB::put`/`delete`/`merge`/`delete_range`, a transaction at any isolation
level, and a later prepare — meets the same answer. No new
lock: spans live behind the `prepared` mutex and are added (`register`),
re-added by recovery (`register_recovered`, before the database accepts a
write) and removed (`resolve`) under `commit_mu`, in the same critical
sections as the point reservations of their transaction, so a span and the
keys prepared with it appear and disappear together. `prepared_live` counts
transactions, not keys, so the no-prepare fast path is unchanged; with a
prepare outstanding a point writer pays one hash lookup for its family's span
set on top of the `by_key` probe, and `O(log n)` comparisons only when that
family has reserved spans.

The comparator is the family's own and must be known when a span registers.
Recovery registers before the families are loaded (pass 2 runs ahead of
`cf_by_id`), so it resolves the comparator from the catalog's config blob by
the family's stored unified id; an id the catalog does not name falls back to
bytewise order, which only a prepare for a since-dropped family can reach. An
empty span (`start >= end` under the comparator) reserves nothing, as it
deletes nothing.

`commit_prepared` installs record `i` at `first + i` through
`UnifiedStore::decide_in` — a range delete by `Memtable::add_range`, a
point by `put_batch` — and inserts no span-index markers: it calls
`SpanIndex::note_overflow(first + n - 1)`, which makes every Snapshot or
Serializable writer that read below the block conflict, for points and ranges
alike. That is coarser than a marker per record and never unsound.

**Drop and clear against a prepare.** A family named by an unresolved prepare
— a key or a span — refuses `drop_column_family` and `clear_column_family`
with `Busy`: the commit still to come would otherwise apply to nobody, or,
since a family re-created under the same name takes the same derived id, to
its successor. Both decisions are made under `commit_mu`. The drop or clear
runs `DbInner::retire_unless_prepared`: *no prepare writes to this family*
(`PreparedRegistry::touches_cf`) and *mark it retiring*, in one critical
section; `Txn::prepare` checks `ColumnFamily::is_dropped` for every family of
its writeset in the critical section that registers it (`NotFound` through a
stale handle). So a prepare that registered first is seen, and one that comes
after sees the mark — checked under the registry mutex alone, a prepare could
register between the look and the drop. The wait for the family's in-flight
rotations and flushes (`begin_retire`) stays outside `commit_mu`: it can last
a flush, and every commit in the database takes that lock.

`touches_cf` is asked of the registered **writes**, and a recovered prepare's
`cf_ids` are rebuilt from its records' prefixes: the family-id list in a
prepare frame is not checked against the records by either engine's decoder,
so nothing that decides whether a family may go trusts it.

**Known gaps** (documented, not closed here):

- Bulk ingestion and `attach_part` do not probe the reservation registry. A
  table ingested over a reserved key or span lands, exactly as it lands beside
  an ordinary range delete racing it; the prepared commit then installs above
  or below it by sequence as usual.
- `by_key` is a hash of the key's bytes. Under a comparator whose equality is
  coarser than byte equality, a different spelling of a reserved key is not
  refused by the point probe. (A reserved *span* is probed with the
  comparator and does not have this gap.)

**Measured cost** (`bench-results/3.2/2026-08-30/`), and it has two faces:

- **Uncontended**: below the measurement floor — median per-op p50 moved 0.3%,
  against a 41–54% run-to-run spread within each arm.
- **8 concurrent writers**: a **~3× throughput regression** (2,206 → 730
  ops/sec median) and 4.1× worse p99. Real, not noise: the base arm varies +92%
  (machine-limited) while the 3.2 arm varies +27% (lock-limited), and the two
  distributions do not overlap.

The regression is *not* the registry probe — that is one relaxed load when no
prepare is outstanding. It is that `commit_mu` is held across the whole apply,
so eight `ReadCommitted` writers that previously ran their WAL append and
memtable insert concurrently now serialize all of it. That is the price rule 5
charges, and it cannot be lowered by moving the check: outside the lock it is a
TOCTOU. Lowering it means shrinking the critical section — write intents or a
second publication protocol — which is RV-M3's job, not 3.2's. This measurement
is what turns RV-M3 from a deferred theoretical item into one with a price.

Group commit (issue #62, § Group commit) since amortizes that serialization
instead of shrinking it: the lock and everything inside it stay, but one
acquisition and one WAL write serve a whole group of commits, and 8
unbuffered single-op writers commit ~2× as fast as before it.

**Latency (RV-M3, stated not hidden).** `commit_prepared` holds `commit_mu`
across an fsync, inside a reserved-but-unpublished window, so `visible_seq`
cannot advance past the reserved block until the fsync returns — and every
concurrent fixed-isolation `begin`/`reset` meanwhile spins in
`wait_visible_at_own_floor` (a short spin, then 200 µs sleeps, bounded at 30
seconds; see § The own-floor wait). This
makes RV-M3 worse, deliberately. The fix, if the numbers demand one, is RV-M3
itself (write intents, or a second publication protocol), not a weakening of the
ordering: the validation-to-apply exclusion `commit_mu` provides is exactly what
the reservation depends on. `commit_prepared` also holds `prepared` across that
fsync, so `list_prepared` blocks for its duration; a resolve-then-write order
would instead let a same-process retry answer `Ok` for a transaction whose
decision never reached disk.

**`DbInner::wal_gens` — the generation pins.** The prepare frame lives in unified
WAL generation `P` and the decision lands in whatever generation `D ≥ P` is
current at resolve time. Pinning only `P` is a **data bug**: `D`'s immutable can
flush and unlink first, and a crash then leaves a prepare with no decision, so
recovery re-registers a reservation for a transaction that already committed and
a coordinator retry applies the whole writeset again at fresh sequences.

So the pin covers the pair. `flush_unified` hands its paths to
`DbInner::retire_wal_paths` instead of unlinking them — **per path, not per
immutable**, because the first immutable after an open carries every replayed
generation plus the new one, and routinely bundles a pinned generation with
unpinned ones. A withheld generation `G` retires when all of:

- **(a)** no *unresolved* prepare has `prepare_gen == G`;
- **(b)** every resolved pair with `prepare_gen == G` has its decision's
  generation flushed or already deleted;
- **(c)** every resolved pair with `decision_gen == G` **and**
  `prepare_gen != G` has had its prepare unlinked already.

Condition (c) is the ordering rule: **the prepare is unlinked before its
decision, never the other way round.** A crash after unlinking `P` leaves a
decision for an unknown id, which recovery treats as a no-op — safe, because `P`
only went once `D` had flushed, i.e. once the applied records were durable in
L0. The `prepare_gen != G` exclusion keeps the predicate from being circular
when a pair shares one generation; those two retire atomically with the file.

The sweep runs after every flush, every resolve and every abort, in rounds of
two phases (issue #95). `WalGenState::sweep` hands out the generations that
may go now and marks them *in flight*; the caller unlinks them outside the
lock, **fsyncs the directory**, and only then reports them with
`confirm_unlinked`, which is when their tombstones count them gone. What that
frees — a decision's generation waiting on its prepare's — comes out of the
next round. So no sweep, on this thread or another, hands out a decision's
generation while its prepare's is only about to be unlinked, and no decision's
unlink is issued before the prepare's is durable: a power cut keeps any subset
of the unlinks since the last fsync, and without the fsync between them it
could keep the decision's and lose the prepare's. A failed unlink (anything
but a missing file, `wal::try_remove_wal_files`) or a failed fsync confirms
nothing of its round; the generations stay in flight and what waits on them
stays on disk until the next open. Rule (b) counts an in-flight decision generation as
flushed. `tests/wal_sweep_race.rs` records the order of unlinks and fsyncs
(`db::sweep_trace`).

The sweep runs under `commit_mu` on the resolve paths, so it never scans every
tombstone per generation: conditions (a)-(c) are per-generation counters kept
current by the events that move them (a pin, a resolve, a flush, a
confirmation), tombstones are indexed by both generations, and only the
generations an event touched are re-checked. A sweep is linear in the
generations and tombstones it retires
(`prepared::tests::the_sweep_is_linear_in_generations_and_tombstones`).

A resolved pair's id stays *retiring* — unusable for a new prepare — until both
its generations are unlinked. Reusing it earlier would put two prepare frames
with one id in the replayed set, which recovery cannot disambiguate (and rejects
as `Corruption`). The rule holds across a reopen: recovery marks retiring every
pair it finds and every **orphan decision** — one whose prepare's generation was
unlinked first, which the retirement order allows and replay treats as a no-op
(spec `epoch1.md` § Kinds 16–18) — until the decision's generation is unlinked
too (`PreparedRegistry::mark_retiring`, `WalGenState::record_orphan`). Without
it, a new prepare under the orphan's id sat in a later generation than that old
decision, and the next recovery, which takes a prepare's newest decision, read
the new prepare as decided by it.

**The replay floor (`CAP_WAL_FLOOR`).** Before it, a pinned generation was
re-replayed whole on the next open, and that was not merely a cost: re-inserting
versions a flush had already written resurrected a key whose put and later
tombstone compaction had dropped together (the tombstone's generation unlinked,
the put's kept by the prepare), and brought back a merge chain the same way.
Counting one version per `(key, seq)` (ondaDB #34) only covers exact copies.
Now `DbInner::wal_floor` is the lowest generation whose data replays; below it
`UnifiedStore::open` installs control records only, and a commit decision found
there installs nothing (`resolve_recovered_prepares`, `Prepares::finish` for
wavesdb logs). Three rules keep it sound:

- **Computed under `manifest_mu`.** `flush_unified` builds its edit in
  `catalog_txn_built`'s closure, where `next_wal_floor` reads the store's
  `lowest_unflushed_gen` (a `state.read()` nested inside `manifest_mu`; no path
  takes `manifest_mu` holding the store's state lock) and compares it with the
  durable value. Flush workers finish out of order, so the floor is the
  minimum over every *other* unflushed memtable, never the flushed one's newest
  generation + 1; the publish closure stores it, before a snapshot written in
  the same critical section reads it.
- **One writer slot per commit decision.** `UnifiedStore::decide_in`
  appends the decision, fsyncs it and inserts the records under one
  `active_writers` slot. Split across a rotation, the records would sit in the
  next memtable while the floor passed the decision's generation.
- **Only a flush moves it.** A flush that publishes no edit moves nothing.

What remains of the cost: a pinned generation is still read on every open (for
its control records), and above the floor it is replayed as before.
Re-insertion there is **observably** idempotent, not structurally so, and the
two backends differ: `SkipMap::insert` replaces at `(key, seq)`, while
`ArenaShard::put` always links a new node that shadows identically. Reads agree;
memory and `approx_size` do not. Every idempotency test therefore runs in
**both** feature configurations.

An abandoned prepare pins its generation forever. That is the intended
operator-visible failure mode: `DB::list_prepared` reports id, age and bytes, and
nothing is ever auto-aborted.

**The pin registry and `DeletionPause` stay separate** and do not unify.
`DeletionPause` guards SSTable unlinking for checkpoint/backup (invariant 6,
routed through `remove_sst_file`), while WAL files have always been deleted by a
bare `wal::remove_wal_files` on both flush paths. Merging them would put an
unbounded, coordinator-driven hold on SST deletion.

**Recovery is a two-pass, order-free scan.** The unified WAL is four-striped in
every mode but `SyncMode::Full`, stripe choice is per-thread, and `prepare` and
`commit_prepared` are separate API calls that commonly run on different threads
— so a prepare frame and its decision land in different stripe files with no
recoverable relative order. "Replay frames in order" is not available, and
requiring `SyncMode::Full` to buy it would be a silent, expensive configuration
constraint. Pass 1 (inside `UnifiedStore::open`) collects every prepare and every
decision and inserts **nothing** into the memtable; pass 2
(`DbInner::resolve_recovered_prepares`, called from `build_db_inner` right after
`observe_seq(unified_max_seq)`) matches them. A commit decision raises the
watermark to `commit_seq + count - 1` **before** applying, so a decision whose
records fail to apply has still reserved its sequences.

### Pessimistic transaction locks (3.3)

`DbInner::txn_locks` (`src/txn_lock.rs`) is a per-database table of **point
locks**, taken only by transactions begun with `DB::begin_pessimistic` /
`begin_pessimistic_with_isolation`. An optimistic transaction never touches it:
it takes no lock, waits for none, and validates at commit exactly as before.
The table is empty and untouched in every database that never opts in.

It is **not** `ColumnFamily::range_locks`. That is the compaction/parts span
lock: no per-owner identity, background waiters, span-shaped. This one has an
owner (the transaction id), a deadlock rule, and a hand-off order. The two
never meet.

**Key.** `(cf.id(), key)` — the durable column-family id, not
`txn::cf_id`'s pointer identity. A family dropped and recreated reuses the
allocation (the bug L2 fixed for `THREAD_COMMIT_FLOOR`), and this is also the
key 3.2's reservation registry uses, so the two subsystems index one space.

**Wait-die.** Ids come from one `DbInner::txn_ids` counter, so lower is
strictly older and a tie is impossible. A requester **older** than the holder
waits; a **younger** one dies at once with `Conflict`. Equal ids mean the
holder *is* the requester — a re-entrant acquisition, granted immediately.
Waits therefore always point older→younger, a cycle would need the id order to
cycle, and there is no cycle detection and no lock ordering imposed on callers.
`Txn::reset` re-mints the id: a reset transaction is a new transaction, and a
reused handle that stayed the oldest would win every race forever.

FIFO hand-off costs one extra rule. Waiters queue in arrival order, not age
order, so handing the lock to the front of the queue can leave a *younger*
waiter behind an older new holder — the one edge wait-die forbids, and enough
to deadlock against a second key (holder T5, waiters T2 then T4: T5 releases to
T2, and T4 would now wait on T2 while T2 may already be waiting on T4
elsewhere). A hand-off therefore **denies** every remaining waiter younger than
the new holder, with the same `Conflict` it would have got had it arrived an
instant later. FIFO order survives among the rest.

**Two consequences for callers**, both in the API docs and the release notes: a
conflict can now surface from `put`/`merge`/`get_for_update` rather than only
from `commit`, and **`put` can block** — a caller holding a foreign lock across
one gains a deadlock edge wait-die does not cover, because wait-die orders
transactions, not foreign locks.

**Snapshot refresh on grant — the semantic.** Holding a lock does not move
`read_seq`, so without this the feature buys nothing at the fixed levels: a
transaction waits politely for the hot key, is granted it, and
`validate_write_conflicts` then finds `peek_seq(key) > read_seq` — the
predecessor's write, committed while it waited — and aborts on the very thing
it waited for. Measured: with the refresh disabled the two-thread hot-key test
takes 85 commit conflicts over 2,000 rounds; with it, zero.

So at `Snapshot` and `Serializable` a successful acquisition refreshes the
transaction's snapshot, in this order:

1. The outgoing owner stamps its entry with the sequence it committed at
   (`LockEntry::last_commit_seq`, from `Txn::committed_at`); a rolled-back owner
   stamps nothing. A stamped entry outlives its owner's release while
   publication has not reached it, because the *next* holder of that key needs
   it whether or not it was queued at the time.
2. On grant the new owner waits (bounded, the same `DbInner::wait_visible_at`
   that `wait_visible_at_own_floor` uses) for `visible_seq() >= last_commit_seq`.
   Publication is gap-free (invariant 5), so this is transient by construction
   and the bound only guards a torn process.
3. The new snapshot is pinned (`acquire_visible_snapshot`) **before**
   `release_snapshot(old)`, so `oldest_snapshot()` never transiently jumps
   forward and lets compaction GC a version this transaction still needs.
4. At `Serializable`, `validate_read_conflicts` then re-runs against the
   **old** `read_seq`. That is what makes the refresh sound: the reads are
   proven unchanged at the new snapshot, so it is as if they had all happened
   there. It must follow step 3: validating first and reading the watermark
   after let a write to a read-set key land in between, at or below the
   adopted `read_seq`, where commit-time validation cannot see it
   (`serializable_refresh_cannot_adopt_an_unvalidated_write`).

What it costs, stated plainly:

- **A pessimistic `Snapshot` transaction is no longer snapshot-isolated across
  lock grants.** Read skew (G-single) becomes possible where snapshot isolation
  prevented it. That is the documented semantic, not a bug
  (`snapshot_refresh_admits_read_skew` pins it).
- At `Serializable`, step 3 turns the same situation into an *earlier* abort.
  Pessimistic `Serializable` is therefore not conflict-free in general — only
  for write-write contention with an unchanged read set.
- `RepeatableRead` does **not** refresh: it runs no validation, so it has no
  conflict to avoid, and refreshing would break the one thing its contract
  promises. The consequence is that a `RepeatableRead` transaction can still
  lose an update it read before the grant — the lock made the writes ordered,
  but it cannot make a stale read fresh. Locks add ordering, not isolation
  (`repeatable_read_keeps_its_snapshot_and_can_lose_an_update`).
- The conflict-free guarantee holds **between transactions that both take the
  lock**. `peek_seq` reads at `u64::MAX` and can see an in-flight, unpublished
  write, so an ordinary optimistic writer ignoring the lock can still make a
  pessimistic transaction abort. Locks are advisory *pre-commit* coordination;
  MVCC remains the authority.

**Composition with prepared transactions (3.2).** In-memory locks are volatile;
reservations are durable. At `prepare` — inside the same `commit_mu`
acquisition that registers it — the transaction's locks are dropped and every
waiter on them is woken with `Conflict` rather than granted a lock whose commit
is guaranteed to fail against the reservation it cannot see. After a crash only
the reservation exists: a new pessimistic transaction takes the lock and its
*commit* is refused until a coordinator resolves the prepare, so a waiter is
told no rather than left hanging on an owner that is never coming back.

**Release.** `Txn::release` is the one funnel: commit's five returns, rollback,
reset, `Drop`, and the poison check that returns *without* calling release and
relies on `Drop`. Release must be correct when the releasing thread is not the
acquiring one — `Txn` is `Send`. `DB::close` shuts the table down (waiters woken
with `InvalidDb`, later acquisitions refused); fail-stop wakes waiters with
`Poisoned` but leaves the table usable, because a poisoned database still lets a
transaction buffer writes and fail at `commit` and 3.3 does not move that
failure earlier.

**Measured cost, and it is the uncomfortable one**
(`bench-results/3.3/2026-08-31/`). The conflict-free guarantee holds everywhere
— zero commit conflicts in all 20 benchmark runs against thousands optimistic —
but on retry-corrected *throughput* a tight begin-acquire-commit loop on one key
is **0.61x** at two threads and **0.17x** at eight. The reason is wait-die's
direction: it kills the **younger** requester, ids increase, and a tight-loop
requester is essentially always the younger party, so the "older waits" arm
almost never runs and the mode degenerates into spin-abort-retry. Give the
transaction some life before it asks for the lock (sixteen unrelated reads) and
ages mix, deaths per successful round fall from ~33 to ~5.6, throughput reaches
parity and p99 improves 3.8x. **So: use pessimistic mode for transactions that
do real work around a contended key, not for a one-key increment loop** — and
do not "fix" the loop case by tuning. The two things that would change it are
design changes, both out of scope: retaining a restarted transaction's timestamp
(the textbook wait-die formulation, which the plan explicitly rejected for
`reset`), or switching to wound-wait.

**Not in v1:** span locks (`lock_range`), and therefore range deletes take no
lock at all — a point lock on a start bound would protect one key while reading
as if it protected the span. Phantom protection is unchanged and still out of
scope.

### Range deletes and the committed-span index (1.2)

The index answers the one question a range delete needs and `peek_seq` cannot:
*did anything in `[start, end)` change since my snapshot?* It is **inert until
`CAP_RANGE_DELETES` is enabled** — `DbInner::span_index()` returns `None`, and
the commit path pays one relaxed load of the capability word.

Three rules, in the order they matter:

1. **`span_index` sits after `commit_mu` and before `manifest_mu`.** It is
   acquired while `commit_mu` is held (the conflict check and the marker
   insert, which is what makes them atomic against each other) and alone
   (pruning, and the capacity reservation). It is never acquired before
   `commit_mu` *on the commit path*.

2. **The capacity wait happens BEFORE `commit_mu`, with no other lock held.**
   Waiting under `commit_mu` would stall every Snapshot/Serializable commit in
   the database behind one range writer, and could convoy against the pruner.
   The reservation is an RAII guard: unconsumed slots go back on every exit
   path, including a conflict, an apply failure and a panic.
   Only a *range* commit waits for room. A point commit never does: it takes
   `try_reserve`, which either succeeds at once or raises the overflow
   watermark — so a group-commit leader takes it for each of its point commits
   under `commit_mu`, after installing them, without waiting on anything
   (§ Group commit).

3. **A commit containing a range delete takes `commit_mu` even at
   ReadCommitted.** Point-only commits keep today's behavior exactly. This
   makes deferred review item **M3** (`commit_mu` latency) measurably worse for
   range commits, and that is accepted: range commits are the rare, bulk
   operation, and the alternative is a per-key conflict domain the engine does
   not have. `bench-results/1.2/` carries the baseline M3's eventual fix will
   be measured against.

**Bounded, never blocking a point write.** Capacity is freed by pruning, pruning
is driven by the oldest live snapshot, and nothing guarantees that snapshot ever
advances — a Snapshot transaction can even be its own prune floor. So the wait
is bounded three ways: it is skipped outright when the caller's own snapshot is
the floor, it expires after `CAPACITY_WAIT`, and a **point** commit never waits
at all. A commit that cannot be indexed raises an *overflow watermark* instead:
both conflict checks report a conflict for any reader at or below it. That is
conservative in exactly one direction — it can refuse a commit that would have
been safe, never admit one that would not.

**Serializable read validation asks the index too.** A range delete leaves no
point version at the keys it covers, so `peek_seq` over the read set cannot see
it; `validate_read_conflicts` therefore also runs `point_conflict` for every key
the transaction read. That is a point check over keys actually read, not
phantom protection, and it inherits the overflow watermark: a Serializable
transaction reading below it conflicts, like any point writer would. The check
runs wherever read validation does — at commit, at prepare, and on a
pessimistic lock grant (there without `commit_mu`, taking the index mutex
alone, which rule 1 permits).

The index holds no durable state. A reopen with no active transactions starts
empty, which is correct: every marker described a window that no live
transaction can still be reading in.
(A managed database can begin a transaction *below* the
visible sequence, so there the index also keeps a horizon — § Managed sequence
mode.)

### Range fragments and the read paths

`RangeTombstoneSet` (`range_tombstone.rs`) sits beside the point shards in each
`Memtable`, under its own `RwLock`, and is **never sharded by start key** — a
lookup for `k` must find every covering span, and a hash on `start` scatters
exactly the spans that could cover it. `is_empty()` is one relaxed load, which
is the gate every read path checks first.

**The unified memtable's set orders each family's spans by that family's
comparator.** Its bounds carry the family's 8-byte id; the set compares the id
by its bytes and what follows under the comparator bound to that id
(`PrefixedOrder`). The comparator is looked up in the store's
`FamilyComparators` once, under the set's write lock, when the first span of
the family arrives, and the set then holds it in an immutable order object that
is only ever replaced by a larger one. Two things follow. A read takes no lock
beyond the set's own, as before. And the order of what a set already holds
cannot change under it: a family that is dropped, or an id that is later given
to a family with another comparator, leaves the spans already inserted exactly
where they were — a comparator that changed mid-life would break every binary
search over that family's run, and `sort_by` may panic on an inconsistent
order. A family's comparator is fixed for its life (invariant 7), so the
binding is the family's order whenever the family existed at the insert; an id
no family owns is ordered by its bytes, read by nobody, and discarded by the
flush. `UnifiedStore::holds_cf` keeps such an id from being handed to a new
family while the span is there, and reads the spans themselves to decide — in
byte order a `reverse` family's span is an empty interval and yields no
fragment.

Point entries of the unified memtable stay in byte order: only an exact lookup
and a per-family re-sort ever read them, which is why the 8-byte prefix
shortcut is valid there and is **not** used by the range set.

Scan cursors (`RangeMask`) hold **owned** bounds copied out of their source, so
invariant 8's pinned-block lifetimes are untouched: a fragment cursor never
borrows from a `Block`. The mask is built from the **same** `state` snapshot as
the iterator's children, so a flush landing mid-construction cannot leave a scan
reading points whose covering fragments it never collected.

### Managed sequence mode (`managed.rs`)

A managed database (`Options::managed_mode`, `CAP_MANAGED_MODE`) takes every
commit sequence from its caller. Nothing in it calls `reserve_seq`; the paths
that would (below) refuse by name. The mode is settled from the catalog alone,
before a family is opened or a WAL frame replayed (`managed::check_open`), and
it is one-way: created empty and managed, or never managed.

**Admission** (`Txn::commit_at(seq)`). `commit_mu` *is* the admission lock —
the same one every commit has taken since 3.2, held across the same span — so
admission adds no lock and no ordering. Under it, in order:

1. `seq > visible_seq()` and `seq > read_seq`, else `SequenceRejected`
   (`DbInner::check_admission`). Checked first, so a sequence that is not next
   in line is never reported as a conflict;
2. the reservation probe (always empty: `prepare` is refused), the ordinary
   conflict validation, the span checks, and the span-horizon check below. A
   failure here consumes nothing — the sequencer may hand `seq` to the next
   transaction;
3. apply: one WAL frame, every record at `seq` (`apply_prepared` with
   `step = 0`), where an allocating commit gives record `i` the sequence
   `start + i`;
4. publish: `observe_seq(seq)` moves `next_seq`, the publish cursor and
   `visible` to `seq` in one step, on the failure path too;
5. on success only, `ManagedState::committed` is set to `seq`
   (`note_committed`, still under `commit_mu`).

A commit that failed after admission has consumed its sequence in this
process — `visible` is past it, so the sequencer cannot hand it out again —
but it is **not a commit**: `committed` stays where it was, and that word,
never `visible`, is what the catalog is allowed to learn (§ What the catalog
may claim, below). After such a failure and a reopen the visible sequence is
below the failed one, unless the failure came after the frame reached the
log, in which case replay finds the frame and the commit happened.

Invariant 5 holds by construction rather than by the completed-range
bookkeeping: admission is serialized and strictly increasing, so no sequence in
`(visible, seq)` can ever be written — that range is an intentional gap, closed
at the moment it is passed, and `visible_seq()` neither stalls behind it nor
exposes anything unfinished. `publish_range` and `observe_seq` never run
against each other in one database: a managed one has no `reserve_seq` caller.

*One sequence per commit* is what the mode costs. Two records for one key in
one commit would be two versions at one internal key with no order between
them, so `commit_at` refuses the only transaction that can hold them — more
than one merge operand for a key, or an operand after a write to it
(`Txn::check_single_sequence`, `SequenceRejected`) — and relies on the existing
refusal of a point write under the transaction's own span
(`check_own_range_overlap`), which a managed commit now needs for a second
reason. Two **range deletes** of one commit are not such a pair, even when
they overlap, repeat or nest: two tombstones at one sequence over the same
keys say the same thing, so there is no order to miss, and the union is
deleted at the commit's sequence. Nothing special-cases it — the memtable
set holds both spans, and the fragmenter (`fragment_spans`) deduplicates a
fragment's sequence stack, which keeps it strictly descending as the table
reader requires
(`overlapping_range_deletes_in_one_commit_delete_their_union`).
`commit_at` accepts `Snapshot` and `Serializable` only: the levels
below do not validate their writes against the sequence they read at.

An **empty** transaction consumes its sequence and is a commit like any other
(`visible` and `committed` advance, nothing is written). It has no frame, so
that advance reaches disk only with the next catalog write, as
`last_managed_commit` (`docs/formats.md` § Managed-sequence state); after a
crash the visible sequence is at least the last commit that wrote a record
and reached the disk.

**What the catalog may claim.** A reopen believes `last_managed_commit`: the
visible sequence it recovers is at least that. So the catalog never records
the in-memory visible sequence. Three words in `ManagedState`:

- `committed` — the highest sequence whose commit returned `Ok`; after an
  open, the recovered visible sequence;
- `committed_durable` — a reading of `committed` taken **before** a flush and
  fsync of every WAL segment that then succeeded. The only thing a catalog
  write records, as `last_managed_commit` and as the snapshot's `global_seq`
  (the open seeds the visible sequence from that field, so it is held to the
  same bound);
- the sync point is `DbInner::sync_admitted`, which raises the second to the
  first. It is a no-op when the two are equal, does nothing on a read-only
  handle, raises nothing on a fail-stopped one, and fail-stops if a sync
  fails.

The value is captured before the sync because a commit that lands while the
sync runs may or may not be covered by it. `sync_admitted` runs holding no
lock a commit, a rotation or a catalog write takes, and **before**
`manifest_mu`, never under it: the fsyncs are the
slow part, and the catalog write only needs a value that was true when they
finished. Its callers are `set_discard_seq` (required: its edit names the
commit), `persist_manifest` (best effort — close, checkpoint, backup and a
capability enable), and `DB::sync_wal`. A catalog write that does not come
through it — a flush's or a compaction's edit, whether it folds into a
snapshot or, before 2.2, is one — records the watermark of the last call
that did, which is older, never wrong. Recovery covers what such a snapshot
leaves out (`docs/formats.md` § Recovery, step 7): a table's `max_seq`
raises the recovered sequence on its own.

"Every WAL segment" is every segment that backs an unflushed memtable
(`UnifiedStore::sync_every_segment`, `ColumnFamily::sync_every_segment`): the
active one through its handle, and the closed ones — sealed by a rotation,
whose close result rotation discards, or replayed by this open and never
fsynced by this process — **by path** (`wal::sync_closed_segment`, once each:
`wal::ClosedSegmentSyncs`). The set is read under `rot` and `state.read()`,
which a rotation holds from the swap through the old segment's close, so a
segment is seen either as the active one or as closed with its buffer already
handed to the OS. A segment a flush has since unlinked needs nothing
(invariant 1).

**Reads at a sequence** (`DB::snapshot_at`, `begin_at`, `get_at_seq`) are pins
in the ordinary snapshot registry, at a sequence the caller chose instead of
the visible one. Above `visible_seq()` they are `SequenceRejected`; below the
discard floor they are `HistoryDiscarded` — a distinct error, because the
answer there could come from a version chain compaction has half reclaimed.
The floor is read and the pin registered in **one** critical section of the
registry (`DbInner::pin_at` → `acquire_snapshot_at`), the same one
`set_discard_seq` decides in.

**The discard floor** (`DB::set_discard_seq`). Three words, each at or above
the next: `discard_readers`, below which a historical read is refused;
`discard_durable`, what the catalog encoder writes; and `discard`, what
compaction consults and `DB::discard_seq` reports. Under
`ManagedState::discard_mu`, in order:

1. refuse a floor that would shrink, pass `visible_seq()`, or pass
   `committed` — a sequence a failed commit skipped is visible and applied
   nowhere, and a floor above the last real commit would be above what a
   reopen recovers;
2. `sync_admitted`: the edit names the last commit beside the floor, so that
   commit is made durable first;
3. `raise_reader_floor`: under the registry lock, find no pin below the new
   floor and store `discard_readers` (`unless_pinned_below`). A pin below it
   refuses the call (`SequenceRejected`), and from this store on a reader
   below it is `HistoryDiscarded`;
4. one `catalog_txn_built`, staging `discard_durable` and building the
   `SetManagedState` edit **under `manifest_mu`** (the edit's last-commit
   half must not be older than a snapshot a concurrent transaction wrote, and
   a snapshot folded into this very transaction must carry the new floor);
5. only after it returned `Ok` does `discard` move.

A crash can therefore take back a floor nobody acted on, never one compaction
already used. Failure fail-stops, as every catalog write does, and puts
`discard_durable` and `discard_readers` back.

**The retention floor** is `min(oldest_snapshot(), discard_seq)`
(`DbInner::retention_floor`), read by every consumer that used to read
`oldest_snapshot()` to decide what history is dead: compaction's version
collapse, tombstone and expired-value drops, merge folding, the density
pickers, and delete-only excise. No pin is ever below the floor read there:
`discard` moves only after `discard_readers` went up in a critical section of
the registry that found no pin below it, and a reader registers under that
same lock, refused once `discard_readers` has passed it. So a pin is either
seen by the floor, which is then refused, or sees the floor, and is refused
itself — there is no window in which neither covers the reader
(`the_floor_never_passes_a_reader_that_got_in`). The floor is still read
**before** the registry, so each half is a lower bound of its own moment.
With no floor ever set (0), nothing is collapsed at all: a managed database
retains its whole history until told otherwise. Span-index pruning still keys
off `oldest_snapshot()` alone — the index is about live transactions, not
history — which is what the horizon is for:

**The span horizon.** The committed-span index is pruned at the oldest live
pin and starts empty at every open, which is exact for a transaction that
began at the visible sequence. `begin_at` can begin below what the index still
records. `SpanIndex::horizon` is the highest sequence at or below which the
index's record is incomplete (raised by every prune, by an open of a managed
database, and when `CAP_RANGE_DELETES` is enabled). Every tracked commit
prunes, so in practice the horizon follows the oldest live pin, and after a
restart it is the recovered visible sequence: a sequencer replaying commits
at their original read sequences is below it as a matter of course. A managed
commit whose read sequence is below the horizon is therefore validated
against the range tombstones themselves (`Txn::check_span_horizon`): each
point write, and under `Serializable` each read key, asks the memtables and
tables for the newest tombstone covering it (`ColumnFamily::peek_range_seq`)
and is a `Conflict` if that is above the read sequence — the answer the index
would have given, at the price of a read per key. A transaction that holds a
**range delete** of its own cannot be validated that way (the question is
then every point write in the span since the read sequence, which only the
index answers) and is a `Conflict` below the horizon, always. A pin taken
before the pruning passes is never below the horizon. Inert without
`CAP_RANGE_DELETES`.

**Recovery.** Replay re-admits: every record goes back at the sequence its
frame recorded, in either layout, and the visible sequence is the maximum of
the tables', the WAL's and the catalog's `last_managed_commit`. Nothing is
renumbered and nothing is allocated. A floor above the recovered visible
sequence is `Corruption`: it names history the directory lost.

A managed database writes **one WAL stream per segment** (`Wal::open_ordered`,
in every `SyncMode`), where an ordinary one stripes a non-`Full` segment
across `WAL_STRIPES` files by committing thread. Stripes lose their tails
independently, so a crash could keep the frame at 12 and drop the one at 11:
a recovered history with a hole below its top, which a sequencer that takes
`visible_seq()` as "everything up to here survived" cannot detect. With one
stream a torn tail drops a suffix, and what is recovered is a **prefix** of
what was admitted. Replay still reads every stripe a segment has (a directory
written before this rule, or by wavesdb), and `Wal::replay_checked` asserts
the one thing only a managed log promises — within a stripe file, data
sequences never decrease — as `Corruption`.

That prefix guarantee is per log. Under the **unified layout** there is one
log, so it holds for the database. Under the **per-family layout** each
family has its own segment and loses its own tail: after a crash, family A
may hold the commit at 12 while family B lost the commit at 11. (A commit
never spans families there — `commit_at` refuses one, as `commit` does — so
each commit is still whole or absent.) Nothing orders one family's log
against another's on disk, and managed mode does not change that: each family
recovers a prefix of *its own* commits, and `visible_seq()` after such a
crash can be above a commit another family lost. Prefix recovery across
families needs `SyncMode::Full` on every family — an acknowledged commit is
then durable, and admission is serialized, so only the one in flight can be
missing — or the unified layout; `Options::managed_mode` says so.

**What is refused, and why.**

| Operation | Error | Reason |
|---|---|---|
| `Txn::commit`; `DB::put` / `delete` / `merge` / `delete_range` | `ManagedMode` | they allocate. `Txn::commit` leaves the transaction active, to be finished with `commit_at` |
| `DB::start_ingestion` | `ManagedMode` | reserves a sequence for the ingested table |
| `DB::attach_part_by_ref` | `ManagedMode` | adopts a foreign sequence lineage (`observe_seq(max_seq)`) |
| `DB::attach_part` of a table whose `max_seq` is above the discard floor | `ManagedMode` | the copy was compacted under another database's floor (or none): between that floor and its top it may hold one collapsed version where this database promises every one, and a read there would answer from the wrong version. At or below this floor no read can tell the difference. Above the visible sequence it is refused as before |
| `Txn::prepare`, `DB::commit_prepared` | `InvalidArgs`, `ManagedMode` | a commit decision installs record `i` at `first + i`, a block the engine allocates; the decision frame cannot say "all at one sequence". wavesdb has `CommitPreparedAt`; ondaDB refuses the participant role in this mode until the frame can carry it |
| pessimistic transactions (any lock, and `commit_at`) | `InvalidArgs` | a lock grant moves the read sequence to the outgoing owner's commit (`refresh_snapshot`); in managed mode the read sequence is the sequencer's |
| `commit_at` below `Snapshot` isolation; `begin_at` likewise | `InvalidArgs` | no validation against the read sequence |
| `managed_mode` with `migrate_to_unified` | `InvalidArgs` | the migration reopens in the old layout and flushes; a managed database is created in the layout it keeps |
| `managed_mode` on a database with a family or a sequence; on a read-only handle of a non-managed one; on a 0.9 directory, or a wavesdb one whose catalog is not managed | `InvalidArgs` | the mode is chosen at creation |
| a managed database opened without `managed_mode` | `InvalidArgs` | so no caller allocates into a sequencer's history by accident. The one open that needs no option is the read-only open of a managed **wavesdb** directory (below): nothing can allocate through it |
| `enable_format_capabilities(CAP_MANAGED_MODE)` on a non-managed database | `InvalidArgs` | as above |
| `commit_at`, `begin_at`, `snapshot_at`, `get_at_seq`, `set_discard_seq` on a non-managed database | `ManagedMode` | |

**A managed wavesdb directory** (`FormatProfile::Waves08`, read-only by
construction — `waves08::open_read_only`) opens as a managed read-only
database: `managed::check_open` returns `Existing` for it from the catalog
alone, with or without `Options::managed_mode`, and `finish_open` treats it
as it treats this engine's own (the catalog's last commit is observed, a
floor above the recovered visible sequence is `Corruption`). Reads at a
sequence are then the ordinary ones — `HistoryDiscarded` below the floor
wavesdb recorded, `SequenceRejected` above the visible sequence — over
wavesdb's tables, whose blocks are normalized to this engine's entry layout
with their sequences. Everything that writes is refused as on any read-only
handle. The option is not required because its reason does not apply, and
because a tool that opens a directory it did not write cannot be expected
to know the mode beforehand; this engine's own managed directory still
needs it, read-only included. Test:
`a_managed_fixture_reads_at_every_retained_sequence`
(`tests/wavesdb_epoch1_fixtures.rs`).

**What is unchanged.** Flush, compaction, checkpoint, backup, clone, detach,
tier moves and both WAL layouts work as before (`attach_part` is narrowed,
above); a checkpoint or backup is a managed database with the floor of its
cut and, as `last_managed_commit`, the last commit that had succeeded at the
cut (`DbInner::cut_for_snapshot` reads `committed` under `commit_mu`;
`add_cut_flushes` writes it into the copy's catalog). That is not the value
the source's own catalog holds at that moment, `committed_durable`, in either
direction: the copy's tables hold commits the source has not synced yet, and
a commit made and synced after `commit_mu` was released is not in the copy.
A frozen part's slice manifest records the source's durable commit
(`freeze_part`). `Options::sst_sync_follows_wal` is refused at open: rule 5
needs every table synced. Two things act on wall-clock time and
therefore ignore sequences entirely, the floor included: a value past its TTL
is absent at every sequence, and FIFO compaction evicts whole tables by age.
Dropping or clearing a family removes its history at every sequence. A caller
that needs history kept must not ask for those.

### Background-wait rule and its one exception (0.6)

`ioctrl::charge` can **block** a background thread waiting for IO credit (see
"Background IO limiter" below). No background wait may hold `commit_mu`,
`rot`/`state`, or a WAL file mutex — those are on the foreground write path, and
parking a compaction under one would convert a bandwidth limit into a write
stall.

**Explicit exception: a compaction job's own range lock.** `lock_job` returns a
`RangeGuard` held for the whole job (`compact_inputs`: "the caller owns input
selection *and* the range lock covering every input"), so every `charge()` in a
compaction read or write blocks with that lock held. This is deliberate and
safe: the range lock *is* that job's unit of exclusion — it exists to keep other
compaction jobs off the same span, and **no foreground read or write path
acquires it**. Waiting under it delays only work that was already excluded.
`run_manual` and `run_fifo` additionally hold `cf.compact_mu` and a
whole-keyspace range lock for the same reason and with the same justification.
Every other lock in the inventory above stays off-limits to a background wait.

### Background IO limiter (`ioctrl.rs`, 0.6)

`IoClass` lives in a `const`-initialized thread-local `Cell`, so the foreground
fast path is one TLS load. Workers set their class once at spawn
(`onda-flush` → `Flush`, `onda-compact-{n}` → `Compaction`; the part mover
shares the compaction worker and correctly inherits `Compaction`). The three
paths that run background-sized IO on the *caller's* thread — `run_manual`,
`DB::flush_memtable`, and `Ingestion::{add, finish}` — install the class with an
`ioctrl::scoped` guard, which restores in LIFO order and restores while
unwinding.

The limiter object is **not** thread-local: it is DB-scoped, carried by
`DbInner`, `CfCtx`, every `Reader` and every `Writer`, so two databases in one
process pace independently and the default (`None`) is one nil check.

Blocking points, all of them `TokenBucket::charge`:

| Site | Charged |
|---|---|
| `Reader::read_data_block` / `read_data_block_local` | framed block length, on a block-cache miss or the first mmap touch of a block (the `verified` bit); a cache hit and a re-read cost nothing |
| `Reader::read_vlog_into` | frame length (value + v2 header), at the funnel both the mmap and buffered paths pass through |
| `Writer::flush_block`, `write_meta_block` | framed block length, before the write is issued |
| `Writer::write_vlog` | frame length, before the write is issued |

`IoClass::Foreground` never waits — `charge` returns immediately for it — and
the WAL is never charged at all: it is foreground durability, not background
bandwidth. Charges are split into `MAX_CHARGE_CHUNK` (1 MiB) pieces so a value
larger than the bucket capacity still completes and cancellation stays
observable.

**Both terminal transitions wake every waiter.** `DbInner::fail_stop` (which all
production `poison.set` calls now route through) and `DB::close` call
`cancel_background_io`, which sets the bucket's `cancelled` flag and wakes its
condvar; every subsequent charge is free. `close` cancels **first**, before the
`pending_flush` spin-wait, because that wait would otherwise last as long as the
configured rate says the final flush's bytes take — and after close is called
there is no foreground latency left to protect. `SystemClock::wait` additionally
caps a single park at 50 ms, so even a lost wakeup cannot hang a waiter.

### Deletion worker (`db.rs`, 0.6-B)

A fourth blocking point: the `onda-delete` thread charges
`max(file size, DELETE_METADATA_BYTES)` under `IoClass::ObsoleteDelete` before
each unlink. It exists only when
`Options::obsolete_delete_bytes_per_second` is non-zero; at the default of 0
`remove_sst_file` unlinks on the caller's thread with no channel and no thread,
exactly as before 0.6.

The worker **holds no engine lock while it waits**, which is why it needs no
exception to the background-wait rule: it is handed a path and a byte count and
never touches CF state, the manifest, or the levels. `remove_sst_file` releases
the `paused` mutex before dispatching, so a paced queue can never delay a
compaction that is retiring files, nor a `pause_deletions` taken concurrently.

Ordering obligations:

- **A pause still wins.** While `paused.disabled > 0` a retirement goes to the
  pending list and is *not* queued; the last guard drop dispatches it. Backup
  and checkpoint correctness rests on this and is unchanged by pacing.
- **`close` drains before releasing `LOCK`.** `cancel_background_io` (first
  thing in `close`) frees the worker's bucket, then — after the flush and
  compaction workers are joined, so nothing can enqueue more —
  `drain_deletions` drops the sender and joins the thread. The worker's
  `for task in rx` loop ends only when the queue is empty, so every queued file
  is gone before the directory lock is. Late retirements after that point
  unlink inline; nothing is dropped.
- **Poison does not hang it.** `fail_stop` routes through
  `cancel_background_io`, so a worker parked on credit a dying database will
  never grant is released immediately.

FIFO is the queue's discipline but not a correctness requirement: file ids are
never reused, so no retirement can depend on an earlier one having run.

**Paths are reused, by part moves.** A table keeps its id across a move and
every tier names its files by id, so a part moved away and back is written to
the paths its first move's source deletion names, and that deletion may still
be queued (paused, or behind the worker). Every deferred deletion therefore
checks two things when it runs, not when it is queued:

- **`MoveClaims`**: a move claims each destination path before writing it,
  and a deletion skips a path claimed after the deletion was queued. The
  check and a "deleting" mark are taken together under the claims mutex; the
  delete runs outside it, and a claim of a path being deleted waits for it to
  finish, so a slow delete (S3, with retries) can never land on a copy written
  after the claim. This is
  what protects an object on a remote tier, which has no identity to compare.
  Claims are dropped once no queued deletion predates them.
- **Identity**: a local deletion records the file's (device, inode) when it is
  queued and skips another file under the name. A move onto a local tier
  (decided by the tier's backend kind, never by the `is_object_store` read
  hint) writes its destination to `<name>.move-tmp` and renames it into place, so a re-created
  path is always another inode; it never truncates a file a reader or a queued
  deletion still names.

Either guard alone keeps a local file; both are kept so a remote object and a
local file each have one that does not depend on the other.
### Compaction span workers and their permit pool (0.8)

`Options::max_subcompactions` (default `1`) lets **one** compaction job split
its user-key range into half-open spans and merge them concurrently. The shape
is deliberately narrow:

- **Boundaries are user keys and the spans are half-open**, so every version of
  one user key lands in exactly one span. That is what makes each span's own
  `VersionRetention` correct: it never sees a partial version chain.
  `plan_spans` is pure over table metadata — partition cuts where the job writes
  bottom output, target-table `min_key`s otherwise — and is comparator-aware
  throughout. A partitioned job under a non-bytewise comparator stays
  single-span, because "a partition boundary prefix is the first key of its
  partition" is a bytewise argument.
- **Job-wide decisions are frozen once**, before any span starts, in `FrozenJob`
  (`bottom`, `oldest_snapshot`, `now`, `carry_entry_time`, the partition
  resolver, the compaction filter). Two spans re-deriving `bottom` or the
  resolver independently could straddle a concurrent change and cut differently
  out of one input set.
- **Span 0 runs inline on the coordinator's own thread**; the rest run on
  `std::thread::scope` threads named `onda-span-{n}`, so every one of them is
  joined before the job returns — on the error path as much as the happy one.
  Each sets `IoClass::Compaction` with an `ioctrl::scoped` guard at entry: a
  fresh thread defaults to `Foreground`, and without the guard every byte a span
  moved would escape the 0.6 limiter.
- **One shared cancel flag** in `FrozenJob`, polled once per entry. The first
  failure sets it; siblings stop rather than finish megabytes of doomed output.
- **One install.** Spans hold no lock of their own — the job's single
  `RangeGuard` already excludes everyone else from the whole span — and nothing
  reaches the level set until every span has succeeded: outputs are concatenated
  in span order, debug-asserted sorted and disjoint, installed with **one**
  `install_compaction_outputs`, then persisted with one `persist_manifest`.
  A reader therefore sees either all of the inputs or all of the outputs.
  Failure anywhere removes every output file directly (none reached the
  manifest): a partial span through `CompactionOutputBuilder`'s abort-on-drop, a
  *finished* sibling's tables explicitly, since `finish()` has already taken
  them out of the builder's reach.
- **Persist failure rolls the install back** (`rollback_compaction_outputs`)
  before the outputs are unlinked, so the level set goes back to naming the
  inputs the manifest still names. Inputs are re-inserted at their own recorded
  level rather than from a pre-install snapshot, which would also undo whatever
  a concurrent flush added meanwhile.

**The permit pool is sized independently of the compaction worker count, and a
coordinator consumes nothing from it.** `DbInner::span_permits` holds
`max_subcompaction_workers` permits (default: `num_compaction_threads`), and a
job takes `spans - 1` of them. The coordinator is an `onda-compact-{n}` thread
that is going to do a share of the merge itself, and `num_compaction_threads`
already accounts for it. Sizing one pool for both silently no-ops at the
defaults: with two compaction threads, two concurrent jobs would consume both
permits as coordinators and no span worker could ever run
(`coordinators_do_not_consume_span_permits` pins this).

Acquisition **never blocks**. A job takes what is free and degrades to fewer
spans, ultimately to one, so the background-wait rule above is not stretched any
further: no thread ever parks on this pool while holding its range lock.
Permits are released when the job joins its workers, including on the error
path, and the surplus is released early when the boundary planner finds fewer
useful cuts than the permits allow.

## Rotation protocol (`ColumnFamily::rotate_memtable`)

Writers: under `rot`, wait while `rotating || imm.len() >= stall_threshold`,
then `active_writers += 1`; clone `(wal, mem)` under `state.read()`; do WAL +
memtable work with **no CF locks held**; then `active_writers -= 1` + notify.

Rotator: if a rotation is already in flight, size-triggered callers return
(only `force` callers wait) — in the unified store as well, where a
size-triggered caller is a committer holding `commit_mu` and must not wait for
a claim a checkpoint's cut holds while it waits for that lock. A rotation has
two halves. `prepare_rotation` claims it (`preparing`) and **opens the next WAL
generation with `rot` released**; commits keep landing in the current memtable
meanwhile. `complete_rotation` sets `rotating`, waits `active_writers == 0`,
swaps memtable+WAL under `state.write()`, closes the old WAL, clears
`rotating`, notifies, and enqueues the flush job. `rotate_memtable` (unified:
`rotate`) runs one after the other; only the cut runs every family's first
half before any second half. A prepared rotation that is dropped instead of
completed closes and unlinks the segment it opened and **then** gives its
claim back: a forced rotation waiting for the claim opens the same
generation's path, and let in first it adopted the files about to be unlinked
as the active WAL.

**A rotation that cannot open its next segment does not happen.**
`prepare_rotation` returns the error, gives the claim back, leaves the memtable
and its WAL as they are, and fail-stops the database, as a failed WAL append or
fsync does. `flush_memtable`, a checkpoint's cut and `close` return it; a commit
whose size asked for the rotation stays acknowledged (it is durable in the
segment it was written to) and the next commit is refused as `Poisoned`. Through
0.20.1 the failed open was swallowed and the rotation completed with
`wal = None`: in the per-family layout every later write to the family failed
with `ReadOnly("wal unavailable")`, and in the unified store every later
commit skipped its log append and was acknowledged anyway. The unified apply
now refuses a commit when the store has no WAL, as the per-family one always
did. Injected through `util::fault::Call::WalOpen`; tests in
`tests/wal_rotation_failure.rs`.

Consequences agents rely on:
- An imm memtable has no writers, ever. `FlushMerge`/`ShardCursor` and
  `Memtable::snapshot` assume this.
- A record's WAL write and memtable insert happen under one `active_writers`
  span, so rotation can never split a batch across memtables (its WAL
  generation always covers its memtable).

### Drop / clear against rotation, flush and table edits (0.10.1)

`drop_column_family` and `clear_column_family` call
`ColumnFamily::begin_retire` before their catalog edit: under `rot` it sets
`retiring` and waits until no rotation (`rotating || preparing`) and no flush
claim (`flushes > 0`) is in flight. From the mark on, `rotate_memtable` returns
without sealing — and a rotation that was creating its next segment abandons it
— and `begin_flush` refuses, so the flush job (per-CF, or the family's slice of
a unified flush) discards the memtable instead of writing it. A flush claim is
held from before the table is written until after its edit is appended. Without
this a rotation created its next WAL in a directory the drop had just removed,
or in the *re-created* family's directory when the name was reused (a write
through the stale handle then succeeded and replayed into the new family), and
a flush either failed (fail-stopping a unified database) or appended an
`AddTable` naming the replacement.

Every other table edit of one family — compaction, FIFO eviction, excise, part
detach/attach/move, ingest — goes through `DbInner::catalog_txn_for`, which
under `manifest_mu` refuses (`NotFound`, nothing appended) unless the issuing
handle is still the registered instance. The drop's own table list is built
under the same lock (`catalog_txn_built`), so every edit lands either before
the `DropCF` and inside its list, or not at all. A compaction is *not* waited
for: it runs to its install and is refused there. `flush_memtable` through a
dropped handle is `NotFound`. `abort_retire` undoes the mark if the drop's own
edit fails.

**A clear flushes the family before its edit.** The family's own WAL
segments live in the directory the clear wipes *after* its edit is durable,
so a crash between the two left them for the reopen to replay into the
family the catalog says is empty. `clear_column_family` therefore first
calls `ColumnFamily::close_to_writes` (sets `writes_closed` under `rot`:
`apply_commit_with_ranges` and a group's `begin_group` refuse with
`NotFound` from then on, while
rotation and flush still run) and waits there until no commit holds a writer
slot: a rotation drains writers only when it has a memtable to seal, so on
an empty one a commit still inside its WAL append would land in the old
segment after the flush, then flushes
the family's own memtable through the ordinary path and waits for every
flush of it: each flush's edit is durable before its WAL goes (invariant 1).
Only then does it check prepares, `begin_retire` and append its edit. A crash
before the edit leaves the old family whole, its data in tables; after it,
only tables the catalog no longer names and the rotation's empty segment.
An empty memtable skips the rotation, so the flush costs nothing then. Under
the unified layout the family's own memtable is empty unless it predates
`migrate_to_unified`; its shared-store entries are kept out by the fresh
unified id (F5′). `abort_retire` clears `writes_closed` too. Test:
`tests/engine_regressions.rs`
(`clear_killed_after_its_edit_does_not_replay_the_old_wal`).

**A clear removes the old incarnation's files after `catalog_txn_built`
returns.** Its publish step unregisters the old family and registers the new
one in the same directory, the new WAL starting one generation above the
old one's newest (`ColumnFamily::create_at`); the old tables (through
`retire_table_files`) and WAL segments go in
`DbInner::remove_incarnation_files`, once the transaction is durable, together
with the family's `detached/` parts (as a drop removes them). Without
the edit log the transaction publishes *before* it writes the snapshot, and
the publish step used to wipe the directory: a crash between the wipe and the
snapshot left a catalog naming tables that were gone, and the open failed.
Every other publish step leaves file removal to its caller after the
transaction returns (drop, detach, compaction inputs, FIFO, excise). Test:
`clear_killed_after_its_wipe_reopens_empty`, with and without the edit log.

### Flush publication order

Flush workers (`num_flush_threads`, default 4) write sealed memtables in
parallel, but **publish them in seal order**: before its `catalog_txn`, a flush
waits in `ColumnFamily::await_flush_turn` (unified:
`UnifiedStore::await_flush_turn`) until its memtable is the oldest left in the
`imm` queue. Publishing whichever finished first resurrected deleted keys: a
newer table holding a tombstone was published, compacted to the bottom (where
the tombstone is dropped), and the older table holding the put then landed in
L0 above the output. The edit log replays the same order, so a reopen kept the
key. Regression tests: `tests/flush_order.rs`.

Why it cannot deadlock: the flush queue is FIFO, so an older memtable's job is
taken before a newer one's, and the older flush never waits on a newer one.
Rotation is the only producer of `imm` entries and always enqueues a job; the
publish step (`publish_flush`, `remove_imm`) is the only consumer and notifies
the condvar under `rot`, so the waiter's check-then-wait cannot miss it. The
two ways an older flush can end without publishing release the waiter instead:
`retiring` (a drop or clear; the older flush skipped its memtable, and the
waiter holds a flush claim `begin_retire` is waiting for) and a fail-stop
(an older flush failed). Either way the waiter publishes nothing and keeps its
WAL; its written table is an orphan the open sweeps. The fail-stop is not
signalled on the condvar, so the wait polls it every 10 ms.

### Versions above a compaction's inputs (`AboveInputs`, `FrozenJob::may_remove`)

Seal-order publication keeps position and sequence in step for flushes. An
ingestion does not: it carries the sequence reserved at `start_ingestion` and
is installed at the top of L0 at `finish`, so its table can sit **above** data
committed while it loaded (newer than it) and **below** a memtable holding data
committed before it started (older than it), and that memtable's table lands
above it too — after a crash, through WAL replay. Reads compare sequences and
never cared. Compaction did: a bottom job dropped a tombstone, a single-delete
or an expired value, folded an operand suffix onto no base, let the filter
remove a value outright, or dropped a range fragment's last sequence, each on
the assumption that nothing older than the removed version exists outside its
inputs — and the older version above them came back, durably. Found as a
`multi_get` that disagreed with the `get` after it in
`point_read_early_exit_matches_exhaustive`: a background compaction landed
between the two, and the batch's `NotFound` was the right answer.

**The rule** (AGENTS.md invariant 12), beside the retention floor of § MVCC:
every removal that nothing in the job's own inputs replaces goes through
`FrozenJob::may_remove`. It allows the removal only if the version (or the
fragment's sequence) is at or below the job's retention floor **and** no source
positioned above the inputs holds a version older than it
(`AboveInputs::holds_older`; `holds_older_in` for a fragment's interval). The
floor half is `DbInner::retention_floor` unchanged — in managed mode already the
lower of the oldest pin and the discard floor — so the two compose as a
conjunction. The removals: the bottom tombstone/single-delete and expired-value
drops (`Retention::DropIfNothingOlderAbove`, decided by the caller), a fold onto
its base, a fold onto no base at the bottom (`flush_pending`), a bottom filter
removal (otherwise written as a tombstone, as above the bottom), and a bottom
fragment drop. Collapsing versions *below* a kept one needs no such check: the
kept version still shadows whatever older sits above. Excise needs none either:
it retires only point tables whose every version is older than a durable
fragment that stays, so anything older elsewhere stays masked by that fragment.

**The sources** are captured once per job that may make one of those
removals (`ColumnFamily::capture_above`, from `FrozenJob::new`): the shared
store's memtables, then — under one `state` read — the family's memtables, L0's
tables that are not inputs, and the levels between L0 and the target. The order
matters twice. The retention floor is read **before** the capture, and the
capture need not share the pick's lock: a source published after the pick is
either in the capture (published before it), or came out of a memtable the
capture holds (a flush after it), or holds only versions newer than the floor
(a commit after the floor was read) — and a table above the inputs cannot be
compacted away meanwhile, because every job that could move it overlaps this
one's range lock. An ingestion that will land later pins the floor below its
own sequence from `start_ingestion` to finish or drop (`Ingestion::pin`, taken
with `acquire_visible_snapshot` *before* `reserve_seq`, so no floor can be read
at or above the reserved sequence before the pin exists); in managed mode
ingestion is refused, so the pin never arises there. And the shared store is
read before the family's state because a unified flush installs its table
before it removes the sealed memtable.

**The cost.** A source whose sequences are known to be at or above the version
in question is skipped without a probe: a memtable by `Memtable::min_seq` (one
relaxed load and compare per insert or batch to maintain), and every table a
flush or an ingestion of this process wrote by `SstHandle::seq_floor` (the
writer's minimum; in memory only, no format field carries it). That covers every
source above an L0→L1 job in the ordinary flow, so the common case asks nothing.
A table loaded at open, attached, or written by a compaction has no bound and is
asked: per removed version, a bloom check on each such table above that
contains the key (one per sorted level, every overlapping L0 table), and on a
hit a point lookup below the version's sequence; readers are opened once per
job. Measured worst case (`compaction::tests::reopened_bottom_tombstone_compaction_bench`,
`--release`, 7 alternating runs): a bottom job dropping 200,000 tombstones and
their puts with one reopened table spanning the same keys above it took 58.8 ms
against 51.6 ms before (median 56.3 against 54.3 ms) — some 35 ns per dropped
tombstone. Without a reopen, or with nothing above, the job is unchanged.

**What is deferred, and when it is reclaimed.** A removal is refused only when
an older version of that key really sits above — beside an ingestion, or a
replayed WAL generation's duplicate. The kept version is then an ordinary
version; the next compaction that has the older version among its inputs (once
that memtable has flushed and its table has moved down) removes both, as it
would have without the ingestion (`tests/ingest_resurrection.rs` checks the
family empties). Not repaired: a version an older release already dropped this
way.

Regression tests: `tests/ingest_resurrection.rs` and
`compaction::tests::a_bottom_job_under_*`.

### Checkpoint cut (`DbInner::cut_for_snapshot`)

A checkpoint, a backup and an object-store checkpoint copy tables and no WAL,
so what the copy holds is what reached tables. The contract: **the commits in a
copy are a prefix of the source's commit order**, across every column family —
the source as it was at one instant, the cut. Through 0.20.1 the families were
flushed one after another with commits running, so the copy held each family
at a different moment: a commit to the family flushed first could be missing
while a later commit to a family flushed afterwards was present (an index entry
without its row). The unified layout was not affected, since one rotation seals
every family and one catalog edit publishes the split.

The protocol, in `DB::plan_snapshot`:

1. `cf_lifecycle_mu`, then `enable_mu` (`DbInner::hold_capabilities`), both
   held to the end of step 5.
2. No commit excluded yet: `prepare_rotation` on every memtable that holds
   writes (each family's own, and the unified store's). This is the half of a
   rotation that creates a WAL segment and fsyncs it.
3. `commit_mu`, then `manifest_mu`. `complete_rotation` on each: the memtable
   swap and the old segment's close. Every commit applies under `commit_mu`
   (3.2 phase rule 5), so each is wholly in a sealed memtable or wholly after
   the cut. A memtable that was empty in step 2 and has taken a commit since is
   rotated here in full.
4. Still in that critical section, the **flush slots** of the sealed memtables
   whose flush has not published are collected. `commit_mu` is released; under
   the same `manifest_mu` acquisition the snapshot is persisted and loaded back
   with `recover_catalog` — the catalog at the cut.
5. With no lock but `cf_lifecycle_mu`, wait for exactly those slots and add the
   tables they name to the loaded catalog, as the `AddTable` ops their own
   catalog transactions appended, oldest memtable first.
6. Copy the files that catalog names (the caller's `pause_deletions` keeps them
   on disk whatever compaction retires meanwhile).

**Why the catalog is taken at the cut and not after the flushes.** Between the
cut and its last flush the source moves on: a later memtable is sealed, flushed
and published; a bulk ingestion lands; a compaction merges tables from both
sides of the cut. None of that can be told apart, or taken back out, in the
live catalog afterwards. So each sealed memtable carries a `FlushSlot`
(`ImmMemtable::flushed`, `UnifiedImm::flushed`) that its flush fills **inside
the catalog transaction's publish step**, under `manifest_mu`, with the tables
it added. The cut reads the catalog and the slots under that same lock, so a
sealed memtable is in the catalog or in the pending list, never both and never
neither — a unified memtable stays in its queue for a moment after its tables
are published, which is why the slot and not the queue decides. A flush that
ends without publishing (a failed write, a fail-stop, workers gone) marks its
slot abandoned, and the checkpoint fails rather than copy a catalog without it.

**Why it cannot deadlock.** The chain is `cf_lifecycle_mu` → `enable_mu` →
`commit_mu` → `manifest_mu` → `rot` → `state`: the documented direction
throughout (`publish_flush` takes `rot` then `state` under `manifest_mu`;
`enable_capability` takes `enable_mu` holding nothing and `manifest_mu` under
it), and no commit, flush or compaction path takes `cf_lifecycle_mu` or
`enable_mu`. What the critical section waits for needs none
of its locks: `active_writers` to drain (writers hold a slot only inside their
commit, so none is active), or another thread's rotation in flight (`rot` and
`state` only). What the cut holds while it *waits for* `commit_mu` is its
prepared rotations, and nothing holding `commit_mu` waits for those: a
commit's size-triggered rotation returns when one is in flight, and a writer
stalled on a long flush queue or on compaction debt waits for flushes and
compactions, which take neither. The flushes of step 5 need no lock the waiter
holds — `cf_lifecycle_mu` is not taken by any worker — and with it held no
family can start retiring, which is the one thing that makes
`await_flush_turn` give up.

**What writers pay.** Commits wait for step 3 and for nothing else: one WAL
segment close per memtable that holds writes (per-family layout: one per
family written since its last flush; unified: one), plus whatever catalog
transaction `manifest_mu` is waited for behind. That is what an ordinary
size-triggered rotation already costs minus the segment creation, which the
cut does ahead of the lock. No flush is waited for under `commit_mu`, which is
also what the background-wait rule requires: flush IO can be parked on the
limiter, WAL IO never is. Measured on the development machine (macOS, where
every fsync is `F_FULLFSYNC`; a `--release` build, one writer, a
checkpoint every 100 ms): 55–150 ms for 2 families and 180–370 ms for 8 in the
per-family layout, 27–54 ms for 8 families in the unified layout. Sealing with
the segment created under the lock measured 290–460 ms and 730–1500 ms.
Creating, dropping and clearing a family, and enabling a format capability,
wait for the whole of steps 1–5.

**Why the capability word is held.** The cut's catalog declares the word as it
stood at the cut, and the cut's memtables are flushed afterwards by writers
that read the **live** word (`ColumnFamily::writer_opts`). A capability
enabled in between — prefix-delta blocks, say — was used by a table of the
copy whose `MANIFEST` did not declare it, the one thing a capability exists to
rule out. Declaring the later word in the copy would not be the database at
the cut either: an enable may carry a catalog change (`prepare_capability`
stamps every table for `CAP_PERIODIC_AGE`) that the copy would then hold by
halves. So no capability is taken between the cut and its last flush.

**The copy's files (step 6).** `cf_lifecycle_mu` is released before the files
are copied, so the source's catalog moves on while they are read: compaction
retires tables of the cut, a family is dropped or cleared, a part is detached.
The copy is unaffected because every one of those retires its table files
through `remove_sst_file`, which the copy's `pause_deletions` defers
(invariant 6). Through 0.20.1 three paths went around it: a drop and a clear
removed the family's directory outright, and `detach_part` renamed the part's
files away; a copy cut with those tables in it failed on a missing file
(before its `MANIFEST`, so nothing claimed to be whole). Now a drop or clear
under a pause hands the family's default-tier tables to the deferred list and
removes the rest of the directory at once — the old WAL must not be found by
a family re-created under the name — and a detach links each file into
`detached/<partition>`, commits, and retires the old name. None of them waits for the
copy. A family dropped under a pause leaves its directory behind, empty once
the pause ends, unless the name is reused: removing it later would race a
family created into it, and an open ignores the directory of a family its
catalog does not name. (`DbInner::remove_family_files` reads the pause once,
which is exact for a snapshot: the drop holds `cf_lifecycle_mu`, the snapshot
takes it for its cut and pauses before that.)

Two more things changed with the cut. A **fail-stopped** database refuses a
checkpoint (`Poisoned`): its memtables will never be flushed, and the old code
copied the catalog without them. And `recover_catalog` runs under
`manifest_mu`; read outside it, a snapshot compaction between its two file
reads left a snapshot older than the log's base, which it reports as
`Corruption`.

Tests: `tests/checkpoint_cut.rs`.
**A flush that panics is a flush that failed.** `flush_worker` runs each job
under `catch_unwind` and fail-stops the database with the panic's message. A
flush can panic through code that is not the engine's (a registered
comparator) as well as through an assertion, and unwinding out of the worker
used to strand three pieces of bookkeeping, each with a waiter: the pending
flush counts `DB::close` and `flush_memtable` poll (both hung), the family's
flush claim `begin_retire` waits for, and the seal-order turn of every later
memtable. The counts and the claims are now released by guards
(`process_flush_job`'s `Counted`, `FlushClaim`), and the fail-stop releases the
turn. The sealed memtable stays in the queue, readable, and its WAL stays on
disk: the next open replays it.

Unified rotation uses the same `rot → state` lock order. Writers additionally
wait while the sealed unified queue is at
`Options::unified_memtable_stall_threshold`; `remove_imm` takes `rot` before
removing from `state` and notifying, so a completion cannot be lost between a
writer's predicate check and its condition-variable wait.

## Memtable

16 shards (`NUM_SHARDS`), routed by `xxh3(user_key)`. Default build: one
`crossbeam_skiplist::SkipMap<IKey, Val>` per shard (lock-free); `IKey` avoids
a comparator `Arc` clone and virtual calls for the byte-wise default.
`put_batch` counting-sorts a committed batch into per-shard runs and updates
the shared `approx_size`/`num_entries`/`max_seq` atomics **once per batch**.

### `ArenaShard` (unsafe-fastpath) — the unsafe contract

- Nodes live in chunked arenas (`Box<[MaybeUninit<Node>; CHUNK]>`) that never
  move or free individual nodes; all nodes drop with the shard.
- **Single writer per shard**: the `arena` Mutex serializes structural
  changes; `put_group` inserts a whole per-shard run under one acquisition,
  with nodes fully constructed *before* the lock.
- Publication: a node is fully initialized, then linked bottom-up with
  `Release` stores; readers traverse with `Acquire` loads — they can never see
  a partially built node. Following any loaded pointer is sound because nodes
  are never freed while the shard lives.
- `Node` packs `user_key || !seq || value` in ONE allocation (`data`,
  split at `klen`), plus an inline `kprefix: u64` (zero-padded big-endian
  first 8 key bytes) and `nseq: u64` so most probes never touch `data`'s
  cache line. `MAX_HEIGHT = 8` (shards are bounded by
  `write_buffer_size / 16`).
- `ShardCursor` hands out `&'a [u8]` borrows of node data tied to the shard
  borrow — only valid because flush runs on sealed memtables (no writer) and
  nodes are immortal until drop.

### The 8-byte prefix-compare trick (used in 4 places)

`key_prefix8(k)` = first `min(8, len)` key bytes, zero-padded, as a big-endian
u64. If two prefixes differ, their comparison equals the byte-wise key
comparison; if equal, you MUST fall through to the full comparison (zero
padding makes short keys prefix-equal to their extensions). **Only valid when
`Comparator::is_bytewise()`** — every use is gated: `ArenaShard::cmp_node`,
`MergingIter::before`, `Iterator::top_in_group`, `FlushMerge::before`.

## Merge iterator pinning (`iterator.rs`)

`Iterator::key()/value()` return borrowed slices. Sources:
- Memtable entries: copied into the reused `key`/`val` buffers (`Buffered`).
- Inline SSTable entries: borrowed from a pinned `Block` held in
  `pinned_key[child]` / `pinned_val[child]`.

Rules (each encodes a bug we actually hit):
1. **Separate key and value pin arrays.** The group key is captured from the
   newest entry; the *visible* value may come from an older version in a later
   block of the same child. One shared slot would evict the key's block.
2. **Per-child slots, refreshed only on block transition**
   (`Block::same_backing`: `Arc::ptr_eq`, plus the window offset for mmaps).
   Cloning the shared mmap `Arc` per *entry* caused cross-thread refcount
   contention and a measured 3× scan regression — never reintroduce per-entry
   pin churn.
3. Pins are only mutated inside `capture_group_key`/`capture_value`, which run
   during `advance_*`; between advances the returned slices are stable.

## SSTable reader (unsafe-fastpath mmap contract)

`Reader::open` mmaps the klog (and lazily the vlog). Sound because a finished
SSTable is immutable: ondaDB never writes to it after `Writer::finish`, and
compaction/deferred deletion only *unlink* it — pages stay valid while the
mmap holds the inode. `Block::Mapped` views carry the `Arc<Mmap>` so they
outlive the reader if needed.

**Retired tables stay readable to their holders.** An iterator opens every
table it reads at construction and holds the `Arc<Reader>`; compaction may
retire and unlink those tables before the iterator finishes. The mmap'd klog
holds its inode, but buffered reads (the default build) and the lazily mapped
vlog re-acquire the file **by path** through the shared `FileCache`, so an
unlinked path used to fail the iterator's next uncached block with `NotFound`.
`Reader::pin_files` now takes the klog and vlog descriptors into the reader
for the rest of its life, and runs exactly where a held reader stops being
reachable from the catalog: `SstHandle::close` (retirement, before the unlink)
and `TableCache` eviction, each only when `Arc::strong_count > 1` — someone
in flight still holds it. A pinned descriptor therefore exists only for the
lifetime of that holder, and every table still in the catalog stays under the
`max_open_sstables` descriptor bound. Pinned by
`tests/engine_regressions.rs::open_iterator_survives_*`.

A read looks at the pin, and only without one opens the path, so the pin can
land between the two: the retiring thread pins and unlinks while the read is
descheduled, and the read's open then fails with `NotFound` beside a pinned
descriptor (0.23.6 and earlier, about one run in fifty of
`compaction::tests::point_reads_during_multi_span_compaction` under load).
`Reader::pinned_or_open` therefore looks at the pin again when the path open
fails: a failure caused by the unlink comes after it, so after the pin.

CRC-once bitmap: `Reader::verified` (one bit per data block, AtomicU64 words).
First reader of a block verifies its CRC (`block_payload`), sets the bit with
`AcqRel`; later readers use `block_payload_preverified`. Immutability of the
file makes this sound; the bit is only set after a successful verify.

## Unsynced tables (`Options::sst_sync_follows_wal`)

Off by default, and then invariant 1 holds without exception: every table is
synced (klog, vlog, directory) inside `Writer::finish`, before its catalog edit.

Opted in, a **flush or compaction** of a family whose WAL runs under
`SyncMode::None` skips those three fsyncs (`ColumnFamily::sync_tables`; the WAL
is the family's own in the per-family layout and the shared one in the unified
layout). Everything else is unchanged: the catalog edit is still appended and
fsynced, the WAL is still removed only after it, and `Full` and `Interval`
families, bulk ingestion, checkpoints, backups, part moves and the format
upgrade sync as always (they build their writer through
`ColumnFamily::new_writer`, which never follows the option).

What that trades away is the ordering the invariant exists for. After a power
failure or an OS crash the durable catalog can name a table whose bytes never
reached the disk, and the WAL that held the same data is gone: the open fails
(`Corruption` or an I/O error) instead of coming up without the last commits,
and `DB::sync_wal` is no longer a durability point for such a family. A process
crash loses nothing, since the page cache outlives the process. It is for data
that can be rebuilt. `DB::table_sync_count` counts the tables that were synced;
`tests/sst_sync.rs` pins who follows the option and who does not.

## Group commit (`group_commit.rs`, `txn.rs` `run_commit_group`; issue #62)

Every commit applies under `commit_mu` (3.2 phase rule 5), so before group
commit eight threads doing single-op `DB::put` convoyed on that one lock, each
paying a lock handoff and its own WAL `write` inside it, and aggregate
throughput *fell* as threads were added. Group commit keeps the lock and the
critical section's contents and amortizes them: when enough commits contend,
they queue in front of `commit_mu`, and one **leader** runs a whole group of
them inside one critical section, with one WAL write for the group. It is
option 2 of the issue. Option 1 (WAL append and memtable insert outside the
lock) is RV-M3's write-intent design and was not taken: it changes what a
validator can see, where grouping changes nothing a validator sees.

**Who may group.** Every allocating commit of point writes —
`DB::put`/`delete`/`merge`, `Txn::commit` at every isolation level,
pessimistic transactions included — in both layouts and every sync mode
(under `Full` a group shares one fsync). Two kinds never group and take
`commit_mu` per commit as before: a commit holding a **range delete** (its
span reservation blocks for room and must be taken before `commit_mu`; its
overlap rules and the test-only commit park live there), and a **managed**
commit (`commit_at`: its admission is an external order that grouping would
add nothing to). Prepares, commit decisions, ingestion and attach are not
commits of this kind and are untouched.

**Adaptive entry** (`CommitQueue::enter`). A committer counts the committers
already inside. With at most one other it takes `commit_mu` itself and runs
the single-commit path, byte for byte the 0.23.7 code: two writers never
form a group (one always waits), and serving the other writer's commit from
a leader cost a third of two-writer throughput with a WAL buffer, queueing
from the second writer instead of the third ~45 %. With two or more others
it queues. Both kinds of commit run under `commit_mu` and write to the same
WAL stream, so they interleave exactly as two single commits do.

**The queue** (`CommitQueue`). A grouped committer moves its transaction
(boxed, so the leader moves a pointer, not a `Txn`) into a job, pushes it,
and tries to take leadership with one compare-and-swap; if it gets it, it
leads, else it waits on its own slot: a short spin, then `yield_now` for up
to 200 µs, then a park on the slot's condvar (the flag is set under the slot
mutex, so a parking waiter cannot miss its wake). The yield phase matters: a
parked waiter costs the leader a wake syscall and returns late with its next
commit, which keeps groups small — with a spin-then-park policy more than
half of all waiters parked and 8 writers lost a third of their throughput.
A leader takes queued jobs oldest first, up to 1 MiB of payload
(`MAX_GROUP_BYTES`, always at least one: a group is published only when its
last commit is installed, so grouping large commits would only delay each
one's visibility), runs them, hands each back, and repeats while jobs keep
arriving, for at most 32 groups or 200 µs; then it promotes the oldest
waiter, so no thread commits other threads' work indefinitely and a `Full`
leader, whose every group is an fsync, does not hold its own caller for
dozens. Releasing leadership clears the flag and then rechecks the queue;
an enqueuer pushes and then tries the flag; both sequentially consistent,
so a pushed job always ends up with a leader. A leader that panics marks
its group's jobs abandoned (their owners get an error; the transactions
were dropped by the unwind, which released their pins and locks) and
passes leadership on.

**What the leader does, under one `commit_mu` acquisition** (`run_commit_group`):

1. **Checks, per commit, in arrival order, in `commit_assigned`'s order**: the
   reservation probe (`check_reservations`), write/read validation
   (`validate_commit`), the span-index conflicts, then
   `check_group_conflicts`. A commit that fails fails alone; the rest of the
   group goes on.
2. **One sequence block** for the accepted commits, each taking the next run
   of it in arrival order.
3. **Write**: one frame per commit, encoded back to back into one buffer and
   written with one `write` (`Wal::append_frames`), holding the writer slot
   (`UnifiedStore::begin_group`) or one `active_writers` count per family
   (`ColumnFamily::begin_group`, one write per family). Per-family write
   pacing (soft compaction debt) sleeps once per commit of the group, as it
   slept once per commit before.
4. **Install**: every record of the write with one memtable batch insert
   (each shard lock taken once for the group), then each commit's span
   markers. Records reach the memtable only after the write succeeded. The
   size-triggered rotation check runs once per group, after the slot is
   released, so a memtable may pass its size by up to one group (at most
   1 MiB of payload beyond the first commit).
5. **Publish** the whole block — also on a failed write (the gap-free cursor
   must never stall on a range, and a failed write installed nothing). If
   the install **unwinds** part-way, the block is *not* published, so no
   reader sees a partly installed group, and the database is poisoned: the
   frames are durable, and the next open replays the whole group.

The owner then sets its read-your-own-writes floor (thread-local, so it must
be the owner), runs its commit hooks and releases its pins and locks — after
`commit_mu`, as the single-commit path does.

**No parallel install.** Handing each accepted commit back to its owner to
insert its own records — still inside the leader's critical section and
writer slot, the leader publishing once every owner reported — was built
and measured: 30-50 % *slower* at 4 and 8 writers in all four
configurations. The leader waits for the slowest owner to notice the
hand-back, insert and report, and that round trip costs far more than the
~0.3 µs insert it parallelizes, worst when cores are oversubscribed.

**Why it is safe, invariant by invariant.**

- **Phase rule 5 (reservation check under `commit_mu`).** Each commit is
  probed inside the same critical section that applies it; no `prepare` can
  register between a probe and its apply, because `prepare` needs `commit_mu`.
  The check is not moved, only batched.
- **Conflict validation.** The leader validates the whole group before
  installing any of it, so `peek_seq` cannot see an earlier member's write.
  `check_group_conflicts` closes exactly that hole: every write the group has
  accepted so far takes a sequence above everything visible, hence above any
  member's read sequence, so a later validating member that writes one of
  those keys (or, at `Serializable`, read one) is refused — the verdict
  `peek_seq` would have given had the two commits run one after the other.
  Span conflicts need nothing extra: no range delete is ever in a group, and a
  point marker is never the newer side of a point writer's span check.
  (`a_group_refuses_conflicts_with_its_own_earlier_members_alone`,
  `snapshot_increments_never_lose_an_update`; both fail with the check
  removed.)
- **Invariant 3 (one frame per committed batch).** Each commit is its own
  frame with its own header and CRC; the group buffer is a run of whole frames
  and replay cannot tell it from frames appended one by one. A torn group
  write drops a suffix of whole commits.
- **Invariant 5 (gap-free visibility).** The block is published after the
  whole group is installed, under `commit_mu`, by `publish_range`, which only
  ever advances the gap-free cursor; refused commits reserved nothing. After N
  single-record commits `visible_seq` has moved by exactly N, with 2 writers
  and with 8 (`concurrent_commits_are_installed_published_and_durable`). An
  install that unwinds leaves the block unpublished and the database
  poisoned (`an_install_that_unwinds_poisons_and_publishes_nothing`).
- **Invariant 9 (rotation).** A group holds one writer slot / `active_writers`
  count from before its write to after its last memtable insert, so all of it
  lands in one generation and its memtable; rotation drains it like any
  writer.
- **Replay floor.** Unaffected: the floor moves only in a flush's catalog
  edit, and a group's frames and records share one generation (above).
- **Checkpoint cut (invariant 11).** The cut seals every memtable inside one
  `commit_mu` critical section, and a group is applied inside one: the cut
  sees all of a group or none of it, so the copy is still a prefix of commit
  order.
- **Per-family layout.** A multi-family commit is refused before it is queued,
  as before. Families of one group are written independently; a family whose
  write fails fails only its own commits.
- **Crash contract.** Every non-`Full` append now goes to **stripe 0** (see
  § WAL concurrency): one stream in commit order, grouped and single commits
  alike. Under a WAL buffer a process crash therefore loses a suffix of the
  commits. Without a buffer a commit is acknowledged only after its write
  returned, so a process crash loses no acknowledged commit. The crash tests
  kill a child with `SIGKILL` mid-stream, and mid-install with a leader
  parked between its group's insert and its publish, and check a per-writer
  prefix and, unbuffered, every acknowledged commit
  (`a_killed_process_recovers_a_prefix_per_writer_*`,
  `a_kill_mid_install_recovers_a_prefix_per_writer_*`).
- **A failed WAL write poisons** — a group's or any single append's
  (`Shared::write_frames`): it may have landed some frames whole, which would
  replay although their commits were refused, and every later frame would
  sit behind a torn one. And every write path re-checks the flag after it
  takes `commit_mu` (§ Fail-stop poisoning), so no commit that waited behind
  the failure appends after it.

**Measured** (`tests/commit_scaling_bench.rs`; table in AGENTS.md § Known
cost; data in `bench-results/group-commit/2026-12-27/`). Against 0.23.7, no
thread count in any of the four configurations (per-family/unified × WAL
buffer off/256 KiB) is more than 2.3 % below, and 8 writers commit 1.64-2.03×
as fast. Tuning results recorded so they are not re-tried blind: handing the
lead to a lone waiter instead of serving it cost 25-45 % at two writers; a
leader that keeps leading for up to 8-32 groups beat one that hands off after
1 or 2 by 10-30 %; spin counts of 64, 512 and 2048 before yielding made no
difference; boxing the queued `Txn` was worth ~15 % at 8 buffered writers.

## WAL concurrency

Non-Full modes: **every append goes to stripe 0**, under its file mutex — a
group-commit leader's whole group in one write (§ Group commit), every other
append (a single commit, a prepare, a decision) encoded by its own thread.
Every commit appends under `commit_mu`, so the per-thread stripes of earlier
versions bought no concurrency; one stream makes a lost tail a suffix of
commit order. The other stripe files are still created and always replayed,
for directories written before. Full mode: single stripe + group commit (leader drains
`qstate.queue`, one write + one `sync_data`, wakes followers over bounded
channels). `Wal::close` is idempotent and `&self` (callable through `Arc`).

A **managed** database opens every segment with one stripe, whatever the
mode (`Wal::open_ordered`): stripes lose their tails independently, and a
sequencer needs a recovered log to be a prefix of what it admitted
(§ Managed sequence mode, Recovery). Admission is serialized by `commit_mu`
there, so the stripes bought no concurrency to give up.

**User-space write buffer** (`Options::wal_write_buffer_size`, off by
default; wavesdb `WALWriteBufferSize`). Non-Full modes only — `Full` ignores
it, because every commit is written and fsynced before it is acknowledged.
Each stripe owns its buffer, inside the stripe's existing `Mutex<Option<Stripe>>`,
so there is no new lock and no new ordering: the committing thread appends its
whole encoded frame to its stripe's buffer under the stripe mutex, flushing the
buffer first if the frame would overflow it (a frame at least as large as the
buffer is written directly, after that flush — frame order within a stripe is
preserved). Rules:

- **Whole frames only.** The buffer never holds part of a frame, so a flush is
  one `write` of complete frames; a crash tearing it leaves a torn frame at the
  tail, which replay discards by CRC (invariant 3 is untouched —
  `torn_buffered_flush_replays_a_prefix_of_whole_batches` cuts a flush at every
  byte).
- **Every fsync flushes first.** `Wal::sync` (hence `DB::sync_wal`, and the
  prepare/decision path, which syncs the very handle it appended to) flushes
  each stripe's buffer under that stripe's mutex before `sync_data`. So 3.2's
  "forced durable" frames stay forced durable, and a prepare also carries every
  ordinary commit buffered before it to disk.
- **Rotation and close flush.** `Wal::close` flushes then fsyncs each stripe;
  rotation closes the old WAL after the writer drain (invariant 9), so every
  frame of the sealed memtable reaches the old generation's files before the
  flush job is queued. `close` flushes every stripe even after one fails and
  **poisons** on a failed flush: rotation discards `close`'s result, and those
  frames were acknowledged.
- **Background flusher.** A buffered WAL always has the `onda-wal-sync` thread —
  under `None` too, where it only flushes (no fsync) — so a cold buffer reaches
  the OS within one sync interval. It takes the stripe mutexes one at a time,
  like `sync`.
- **A failed buffered write poisons** and the buffer is dropped, not retried: a
  partial write may have landed part of it, and rewriting would put a second
  copy of a frame head after a torn one.
- `Wal::size` is logical (buffered bytes included) — rotation sizing does not
  change meaning.

What the buffer costs is the documented trade: an acknowledged commit still in
a buffer is lost with the **process**, not only with the machine. Nothing else
reads a live WAL file (checkpoints and backups flush memtables into SSTables,
recovery happens before any writer exists), so no reader can observe the gap.

The WAL layout is persisted in the manifest. Explicit per-CF→unified migration
recovers and flushes all legacy memtables while the manifest still says
per-CF, then flips the manifest to unified before the first unified open accepts
writes. A crash before the flip repeats legacy recovery; a crash after it opens
the unified layout over already-durable SSTables.

## Delete-only excise (`excise.rs`, 1.2)

Excise removes catalogued tables without reading them, so its whole safety
argument is about what it is allowed to observe and when. Ordering: plan over a
level snapshot with no lock held → `parts::try_lock_key_span` over the union of
the candidates' **span** bounds (`meta.span_min`/`span_max`, so a fragment
reaching past a point bound is inside the lock) → **replan under that lock and
drop to the intersection** → one `RemoveTables` edit through `catalog_txn` →
`compaction::retire_tables`, which is `DbInner::remove_sst_file` per file half
(invariant 6: defer-aware, so a checkpoint in progress keeps the bytes).

The lock is taken non-blocking on purpose. An overlapping holder is a
compaction or a part operation that may well rewrite or delete the same bytes
itself, and excise is opportunistic: `Ok(0)` is a normal answer. The same is
true of the `parts_in_flight` gate, of a foreign mount overlapping the
candidate's span, and of a live snapshot below the tombstone's sequence.

In-flight reads are unaffected for the reason compaction already relies on:
they finish on the `Arc<SstHandle>`s and pinned blocks they already hold. Excise
is therefore **not snapshot-consistent** in the same sense `detach_part` is not
— but unlike `detach_part` it never changes an answer, because it only removes
tables every one of whose keys a visible tombstone already deletes.

A failed catalog transaction **fail-stops the database**. With the edit log on,
nothing was published and a reopen reads the pre-excise catalog; without it, the
pre-capability path published before the snapshot write (it has to — the
snapshot is rebuilt from live state), so the in-memory view is already the
post-excise one and a later snapshot may make it durable. Both states are
consistent catalogs whose files were never unlinked, and both are exactly what
`detach_part` has always produced.

## Part lifecycle & the part mover (`parts.rs`)

Ordering all part operations follow: ONE `VersionEdit` appended and fsynced by
`DbInner::catalog_txn` (the crash-atomic commit point since 2.2; before it, the
whole-manifest rewrite `persist_manifest` still performs when
`CAP_MANIFEST_EDITS` is off) → the in-memory swap under `state.write()`, inside
that transaction's publish closure → only then touch files.

Every part operation also holds a `DbInner::begin_parts_op` guard for its whole
duration, bumping an `AtomicU64`. It is not a lock and excludes nothing among
the part operations themselves — their range locks do that. It exists so
delete-only excise (1.2) can decline to run beside phases those range locks do
not span end to end: `attach_part` copies bytes before it knows which range it
will claim, and a tier move flips a manifest entry after its files have already
been relocated.
In-flight reads are never interrupted — they finish on the `Arc<SstHandle>`s
(and pinned blocks / mmaps) they already hold, the same lifetime argument
compaction uses when unlinking inputs. `detach_part` is therefore **not
snapshot-consistent** by design: new reads lose the range immediately,
whatever their snapshot seq; pre-existing iterators keep it.

The mover pass (`DbInner::run_part_mover`) snapshots `bottom_parts()` under
`state.read()`, then `lock_partition_span` re-reads and locks the selected
partition's current key range before each move. A compaction that wins the race
first changes the re-snapshot; a move that wins blocks overlapping compaction
for copy + manifest flip. Disjoint ranges remain concurrent. `mover_running`
serializes scheduled/manual mover passes.

The periodic-compaction scan (0.3, `DbInner::run_periodic_scan`) shares the same
worker and the same shape: `periodic_running` is an `AtomicBool` guarded by
`compare_exchange(false, true, SeqCst, SeqCst)` before the pass and
`store(false, SeqCst)` after, mirroring `mover_running` field for field. Without
it every compaction worker would independently walk the same levels and enqueue
the same column family each derived interval. The pass holds no lock of its own:
it reads level snapshots through `with_levels` and only *sends* on the compact
channel, so the picker re-derives eligibility under its normal locks. The
`DbInner::clock` it reads is a `Mutex<ClockFn>` whose closure is cloned out
before it is called, so a clock cannot deadlock on its own lock.

`DB::move_part_to_tier_observed` is the deterministic crash-test form of the
same mover. Its synchronous `MovePhaseObserver` runs under the partition range lock at four
semantic boundaries: copied bytes before each destination writer finishes, all
destination objects durable, manifest flip durable, and source cleanup issued.
An observer may block for an external subprocess kill. An injected error before
the manifest phase aborts and reopen selects the source. Callback errors at or
after `ManifestFlipped` are ignored because the destination is already durably
committed; cleanup continues and the API reports success. A lost response is
safe to retry: live handles already on the requested tier are reused without
copying, while any remaining handles are moved. This also heals a mixed-tier
part created by attaching a disjoint bottom table. Never install an observer on
an ordinary latency-sensitive production move.

## S3Storage runtime & blocking contract (`storage_s3.rs`, feature `s3`)

ondaDB has no async runtime; rust-s3 is async. Each `S3Storage` owns a
dedicated **multi-thread tokio runtime** (2 worker threads) and drives every
request with `Runtime::block_on` from whatever engine thread calls in —
point-read threads on a block-cache miss, the compaction worker (mover pass,
compaction reads of S3-resident inputs), and `DB::open` (reader opens).
Contract:

- **Concurrent `block_on` from many engine threads is supported** — that is
  precisely what a multi-thread runtime permits (a `current_thread` runtime
  would deadlock here; do not "simplify" to one).
- Engine threads **block** for the full network round-trip. No engine lock
  is held across a *read* (`read_exact_at` is called from the reader's
  block-miss path, outside all locks), but a part move holds its partition range
  lock across the copy loop — S3 PUT latency stalls overlapping compaction,
  accepted because moves are rare and background.
- Never call `S3Storage` methods from inside the tokio runtime's own worker
  context (`block_on` would panic); nothing in the engine does — all callers
  are plain std threads.
- **Retries stay inside the backend** (0.4.1): each `block_on` is wrapped in
  a bounded retry (4 attempts, 25/50/100 ms backoff) that fires **only** on
  transport-level `S3Error::Hyper`/`S3Error::Io` — never on an HTTP status,
  which this backend reports as `Ok` with a non-2xx code. The engine thread
  simply blocks a little longer on a retried request; no engine-visible
  state changes between attempts, and every request the backend issues is
  idempotent (unique never-reused object ids, whole-object single PUTs), so
  a retry after an ambiguous transport failure can at worst overwrite an
  identical object. Callers must not add their own retry layers on top —
  the worst-case added latency under total outage is bounded (~175 ms of
  backoff plus the request timeouts) and already accounted for in the
  part-move range-lock stall analysis above.
- `S3ReadHandle` holds no OS resource (`release` is a no-op); handles are
  cheap to construct and never go through the `FileCache`, so the
  `max_open_sstables` bound does not apply to S3-resident tables.
- The runtime lives as long as its `S3Storage` (shared `Arc` into every
  handle/writer), i.e. as long as the `TierRegistry` — dropped only when the
  DB closes.

## Background workers

`spawn_workers`: `num_flush_threads.max(1)` flush workers plus
`num_compaction_threads.max(1)` compaction workers, fed
by unbounded crossbeam channels, polling with 50 ms tick to observe `stop`.
A compaction worker may additionally spawn scoped `onda-span-{n}` threads for
the length of one job (0.8, off by default) — they are joined inside the job,
so they never outlive it and `close` has nothing extra to wait for.
`DB::close`: set `closing` → **cancel the background IO limiter** (0.6: so the
drain below cannot wait on a rate) → rotate every CF (+unified) with `force` →
spin until `pending_flush == 0` → set `stop`, join workers → final
`persist_manifest` → close WALs/readers. `DB::clone` increments an explicit
public-handle count; `DB::drop` closes only when that count reaches zero.
Worker-held `Arc<DbInner>` references therefore cannot keep the directory lock
after the final public `DB` handle is dropped.
