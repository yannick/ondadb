# Changelog

## 0.24.1 — 2026-12-29

### Fixed

- **A power cut could bring a decided prepared transaction back undecided**
  (issue #95). The sweep unlinked a prepare's WAL generation and then its
  decision's with no directory fsync between them, so the second removal
  could reach the disk without the first: a prepare frame without its
  decision, which the next open registered as undecided. The sweep now runs
  in rounds — hand out, unlink, fsync the directory, confirm — and a
  generation counts as gone only once confirmed, so a decision's generation is
  unlinked only after its prepare's unlink is durable, by this thread or any
  other sweep. A failed fsync confirms nothing (the files stay until the next
  open). `tests/wal_sweep_race.rs` records the order of unlinks and fsyncs
  (`a_decisions_unlink_follows_a_fsync_covering_its_prepares`) and guards the
  two-phase handout against concurrent sweeps.

- **A failed WAL unlink no longer counts as done.** The sweep discarded
  every unlink error, so an `EIO` or `EPERM` on a prepare's generation let its
  decision's generation go next and the id be freed, with the prepare frame
  still on disk: the next open found the transaction undecided. Any error but
  a missing file now leaves the whole round unconfirmed until the next open
  (`wal::try_remove_wal_files`; `a_failed_unlink_confirms_nothing`).

- **A flush could unlink a decision's WAL generation before its prepare's.**
  `commit_prepared` released the decision's writer slot before recording the
  pair that orders the two generations, and `abort_prepared` wrote its
  decision under no slot at all, so a flush in between could seal, flush and
  unlink the decision's generation while the prepare's stayed: undecided
  after a reopen. Both now hold a writer slot from before the decision to
  the record, taken before the registry lock
  (`a_decisions_generation_waits_for_its_tombstone`).

- **A live prepare's id could be freed for reuse** while its frames were on
  disk. With an id an older binary had reused, a sweep retiring the old
  decision released the id after `commit_prepared` of the live prepare had
  marked it retiring, so a retry was answered `NotFound` and a new prepare
  under the id was accepted, which the next open refused as `Corruption`. A
  resolve now records its tombstone before releasing the registry, and the
  sweep releases ids under the registry lock, skipping registered ones
  (`docs/concurrency-and-safety.md` § Prepared transactions: the registry and
  the pins).

- **The WAL-generation sweep is linear in the generations and tombstones it
  retires**, which 0.24.0 claimed but did not deliver: it still rebuilt its
  conditions from every tombstone per retired generation, so a chain of
  50,000 generations — each the decision of one pair and the prepare of the
  next — did not finish in five minutes, under `commit_mu`. Each retirement
  condition is now a per-generation counter, tombstones are indexed by both
  generations, and only the generations an event touched are re-checked.
  `prepared::tests::the_sweep_is_linear_in_generations_and_tombstones`
  replaces 0.24.0's `the_sweep_is_linear_in_its_tombstones`.

## 0.24.0 — 2026-12-29

The 0.24 line: yoloDB 0.24 rows P, Q and V2, group commit, the clear fixes
(a crash inside a clear keeps neither its old data nor its detached parts),
range fragments kept inside their outputs and partitions, the open-time
repair of a level that is not span-disjoint, prepared ids kept spent across
a reopen, and two data-loss fixes for parts moved away and back. What an
application must check before it upgrades — every part digest
changes, two new one-way capability bits, new public struct fields, attach
and checkpoint behaviour — is in `UPGRADE.md` § Upgrading to 0.24.

### Parts and checkpoints (yoloDB 0.24 rows P and Q)

yoloDB 0.24 rows P (parts) and Q (object-store checkpoints), ondaDB side
(yolodb-format `spec/epoch1.md` § Parts, tiers and partitions (0.24) and
§ Object-store checkpoints (0.24), `spec/semantics.md` § Partitions and parts
and § Copies; rationale and decisions D-P1–D-P4, D-Q1 in
`spec/proposals/0.24-parts-checkpoints-values.md`, whose § numbers the
entries below cite).

#### Fixed

- **Data loss: a part moved away and back while a deletion was still queued
  lost its files.** A table keeps its id across a part move and every tier
  names its files by id, so a part moved off a tier and back (or off the
  default tier and back) is written to exactly the paths its first move's
  source deletion names. That deletion is queued at the first move's commit
  and runs later — when a deletion pause ends (a checkpoint, backup, detach,
  export or freeze running meanwhile) or when the paced deletion worker
  reaches it — and unlinked the live copy then; reads went on through open
  descriptors until the next open failed with `NotFound`. A move now claims
  every destination path before writing it, and a deferred deletion skips a
  path claimed after it was queued (`db::MoveClaims`, bounded by the
  deletions still queued). The check and a "deleting" mark are one step; the
  delete runs outside the lock (an S3 DELETE is a round trip), and a claim of
  a path being deleted waits until the delete is done; a local deletion also records the file's identity
  (device, inode) and skips another file under the name; and a move onto a local tier (by the tier's backend kind) writes
  its destination to `<name>.move-tmp` and renames it into place instead
  of truncating it; S3 and custom backends write the key directly (a crash leaves the scratch file, which the open-time
  sweep removes). Tests: `parts::move_back_tests` (a deletion pause, both
  directions; an object deletion; a deletion queued after the claim still
  runs; claims stay bounded) and `tests/parts.rs`
  `move_back_while_the_paced_delete_worker_is_behind` (a gated deletion
  worker).

- **`export_part` failed on a part of wavesdb's own bodies with separated
  values.** A read-only open of a wavesdb directory exported such a part by
  hashing `<id>.vlog`, which a native table does not have, and failed with
  `Io(NotFound)`. In the native profile a table's value files are the shared
  `.blob` files its catalog entry references (wavesdb's sst section `0x100`;
  spec § Part digest): the export now reads those from the wavesdb catalog and
  hashes each, in ascending id, a file shared by two tables into both, and
  checks each file's size against the catalog's blob list (`Corruption` on a
  mismatch). The digest then equals wavesdb's own `ExportPart` of the same
  directory, pinned by `tests/wavesdb_parts.rs` over a fixture wavesdb wrote
  (`tests/fixtures/wavesdb-parts/`, with its generator). Found by the
  yolodb-format harness (`parts`, `wavesdb-native -> ondadb`).
- **A detached part could delete another database's keys outside its
  partition.** A bottom compaction that cuts on partitions clipped range
  fragments only to each output's owned interval, which reaches past the
  partition into the gap before the next output's first key; while a
  snapshot or a managed discard floor kept a fragment at the bottom, the part
  stamped with that partition carried it, and attached elsewhere it deleted
  the target's keys in the default partition and the next one (yoloDB 0.24,
  spec `semantics.md` § Partitions and parts: a stamped table's range
  fragments lie in its partition). Compaction now clips at partition regions:
  an output keeps the pieces in its points' regions, and every other piece
  goes to a fragments-only table of its region (stamped under rules,
  unstamped in the default partition and under a derived scheme). Attach
  stamps a table only when its fragments lie in its partition too, and no
  longer takes a span that merely touches a bottom table at a fragment `end`
  for an overlap, so a re-attached part comes back stamped at the bottom. A
  partitioned family whose comparator is not bytewise refuses range deletes
  (`InvalidArgs`), since its partitions have no bounds a fragment can carry,
  and refuses a partition rule once it holds range tombstones. A push-down
  and the job range lock take tables by span, not by point keys, so a
  fragments-only table (whose point bounds are its first key) is never left
  out of a job that writes inside its fragments; attach gives such a table
  those bounds too instead of the empty keys its reader reports, which made
  a re-attached or mounted fragments-only part land in L0 unstamped.
  `tests/partition_fragments.rs`.

- **`attach_part` refuses a table whose `.vlog` is missing or too short.** A
  missing `<id>.vlog` beside a klog was taken to mean "no separated values",
  so a part copied without its `.vlog` attached and then failed every read
  of a separated value. Attach now reads the table's entries once and
  requires the `.vlog` to hold the highest value frame any of them points
  at, refusing the part with `InvalidArgs` before anything is installed.

- **Data loss: a crash during `detach_part` could delete the whole part.**
  Detach committed first — one `RemoveTables` edit — and linked the files into
  `detached/<partition>` afterwards, without fsyncing the links or the
  directory. A crash between the two left the part's files under ids the
  catalog no longer named, and the next read-write open's orphan sweep
  deleted them: the part was gone from both the catalog and `detached/`.
  Detach now **links, then commits** (spec § P.6): the directory carries an
  empty `.detach-incomplete` marker while each file gets its second name (a
  hard link, or an exclusively created and fsynced copy), the directory is
  fsynced, the marker is removed and fsynced, and only then does the edit
  remove the part. A marked directory is debris that the next detach clears
  and `attach_part` refuses; an empty one counts as absent; a complete one is
  never overwritten (`Exists`). Deletions are paused for the whole detach. The
  edit also always carries a `SetGlobalSeq` of at least the part's highest
  sequence: with the edit log on, a crash right after the detach
  otherwise recovered a sequence below the part's, handed those sequences out
  again, and refused the part's re-attach as foreign lineage. That includes a
  detach in the first life after a crash, whose recovered sequence the files
  on disk did not yet record. Every row of the
  crash matrix is a test that kills a child process at that boundary
  (`tests/detach_crash.rs`, both catalog modes; hook:
  `DB::detach_part_observed` / `DetachPhaseObserver`).
- **A partition name is one path component** (spec § P.2): 1–255 bytes, no
  `/`, `\` or NUL, not `.` or `..`. A rule named `../x` used to detach outside
  the family directory. Rules are checked when created or added
  (`InvalidArgs`), names a derived scheme returns fail the compaction that
  would stamp them, and every part operation checks its argument. Rules from
  before this release keep working for compaction and can be removed; the
  part mover skips their parts. New: `config::validate_partition_name`.
- **A crashed or failed `freeze_part` no longer opens as an empty database.**
  The freeze writes `.freeze-incomplete` first and removes it after the
  `MANIFEST`; `DB::open` refuses a directory holding it (`InvalidArgs`),
  read-only or not. A retry into the same directory completes it, also after
  a crash between the `MANIFEST` and the marker's removal; a directory
  holding a `MANIFEST` and no marker is refused (`Exists`). A part on
  a non-shared tier is now frozen by copying through its tier's backend
  instead of failing to hard-link.
- **Checkpoints and backups no longer copy the instance nonce** (spec § Q.3).
  A restored copy that declared the same shared tier published under its
  source's `cf-<name>/<nonce>-<id>` stems, with ids counting up from the same
  point, and the two overwrote each other's objects. Local checkpoints,
  backups and object-store checkpoints all drop it; the copy mints its own
  when it declares a shared tier, and `restore_from_object_store` clears one
  an older checkpoint still carries.
- **`attach_part` stamps a table only when it lies wholly inside one
  partition** — both ends in it and no boundary between them (spec § P.7).
  It stamped by `min_key` alone, mis-stamping a table a boundary falls inside.

#### Changed

- **The part digest changed (decision D-P1).** `export_part` now computes the
  yoloDB part digest (spec § P.4), the same in ondaDB and wavesdb for the
  same bytes: preamble `yolodb/part/v1` (was `ondadb/part/v1`), every field
  read from the table's bytes (sizes as hashed, `max_seq` and `num_entries`
  from the footer, keys from the index; the catalog is only a cross-check, a
  size mismatch is `Corruption`), tables ordered by `min_key` as bytes then by
  `content` (was: then by id). **Every digest differs from 0.23's**; a
  consumer that recorded digests must re-export. `PartTable`'s fields are the
  ones hashed. New: `PART_DIGEST_PREAMBLE`. Check values pinned in
  `parts::digest_tests`. No serialized part descriptor (D-P2).
- **Attach rules** (spec § P.7): only entries named `<id>.klog` (decimal, no
  leading zero) are tables — a stray `x.klog` is ignored; a directory holding
  `.detach-incomplete` is refused; before anything is copied, a table of
  wavesdb's native body profile is refused as `UnsupportedFormat`, and a table
  using a format capability the target has not enabled is refused as
  `UnsupportedFormat` (it used to be catalogued under a word that did not declare
  it; enable the capability first).
- **`attach_part` stamps `last_compaction_time` with the attach time**
  (decision D-P3, under `CAP_PERIODIC_AGE`): the copy is data this database
  owns, and periodic compaction now revisits it. `attach_part_by_ref` still
  leaves it unset.
- **`attach_part_by_ref`** also checks the claimed `klog_size`, and refuses an
  object already mounted on the tier — in any family — or named twice by the
  part, with `Exists` (spec § P.8).
- **`detach_part` refuses a part with a table on any named tier**, not only a
  shared one: it links files in the family directory. Move it back with
  `move_part_to_default_tier` first.
- **Undecided prepared transactions at a checkpoint are reported (decision
  D-Q1).** A copy still proceeds without them (their frames live in WAL
  generations no copy takes) and now says which: `DB::checkpoint_with` /
  `DB::backup_with` take `CheckpointOptions` and return a `CheckpointReport`
  with `omitted_prepares`; `ObjectCheckpoint::omitted_prepares` does the same
  for object-store checkpoints. `refuse_undecided_prepares` (on both option
  structs) refuses with `Busy` instead. `ObjectCheckpoint` and
  `ObjectCheckpointOptions` gained a field each.
- D-P4 is ondaDB's existing behaviour: a family whose derived partition scheme
  is not registered opens, and compaction and part operations refuse.

### Value-file dictionaries and groups (yoloDB 0.24 row V2)

The ondaDB side of row V2 (yolodb-format `spec/epoch1.md` § vlog layout, § Value-file
dictionaries, § Value-file groups; rationale in
`spec/proposals/0.24-parts-checkpoints-values.md` § V2).

#### Added

- **Dictionaries and compression groups in per-table value files** (yoloDB
  0.24, divergence row V2; `docs/formats.md` § Value-file dictionaries,
  § Value-file groups), read and write, in every build — the common-profile
  code lives in the new `value_file.rs`, outside the `waves08` feature, and
  wavesdb's shared blob files now decode through it too.
  - **Dictionaries** (`CAP_VLOG_DICTIONARIES`, bit 13; config tag 36
    `vlog_dictionary_bytes`, tag 37 `vlog_dictionary_train_bytes`): each flush
    or compaction samples its first 2 MiB (by default) of zstd values, trains
    one RFC 8878 dictionary with libzstd's `ZDICT`, and codes every later value
    against it as codec 7; every table the job writes after that embeds its own
    copy (a value file never refers to another file's dictionary).
  - **Groups** (`CAP_VLOG_GROUPS_PER_TABLE`, bit 14; tag 38
    `vlog_group_bytes`): separated values of at most half the target are
    compressed together in one group frame, addressed by klog entries flagged
    `0x08` with `vlog_off u64 | in_group_off uvarint`, in the base, extended and
    prefix-delta entry layouts.
  - Both are **off by default** (decided, D-V1). Creating or altering a family
    with tag 36 or 38 non-zero takes its bit first, persist-before-use; the
    bits are one-way and make the directory unreadable by every 0.23 binary
    (`UnsupportedFormat` at open). All three tags are alterable
    (`ColumnFamilyTuning::vlog_dictionary_bytes`, `vlog_dictionary_train_bytes`,
    `vlog_group_bytes`); turning one off keeps the bit, and compaction rewrites
    the tables without the extra, because it copies values, never pointers.
  - `Writer::finish` now seals the `.vlog` — closes the open group, rewrites
    the header in place when it holds a dictionary or a group, fsyncs it —
    before it writes the klog footer.
  - `WriterOptions` gains `vlog: ValueFileOptions` (`Default` writes neither
    extra); `value_file::VlogDictionary` is the per-job trainer
    (`VlogDictionary::from_trained` for a fixed dictionary).
  - Measured on schema-sharing JSON against plain zstd: a 16 KiB dictionary
    saves 35 % at 1 KiB values, 13 % at 4 KiB and 4 % at 16 KiB; groups of 16
    values save 45 %, 18 % and 1 %. An uncached point read of a 4 KiB value
    costs 5.5x the ungrouped one with 64 KiB groups and 20x with 256 KiB
    groups; with the groups in the block cache it is faster than ungrouped
    (`docs/performance.md` § Value-file dictionaries and groups).
  - Golden corpus for wavesdb to vendor: `tests/fixtures/epoch1-vlog/`
    (`tests/epoch1_vlog_corpus.rs`); every row of the spec's error table has a
    test (`tests/vlog_extras.rs`).

#### Changed

- `KNOWN_CAPS` is `0x78FF` (was `0x18FF`); `format::KNOWN_CAPS_0_23` keeps the
  old mask. `sst_footer::TABLE_CAPS` is `0x600F`.
- Codec id 7 in a klog block frame or a config codec field (tags 2, 13, 17) is
  now `Corruption`, not `UnsupportedFormat`: no writer of any version puts it
  there. `Compression::from_codec_id(7)` returns `Corruption`.
- A value file's dictionary must be an RFC 8878 dictionary (magic, non-zero
  id) that libzstd accepts; a dictionary it rejects is `Corruption` where the
  wavesdb reader used to panic in `DDict::create`.
- The value-frame codec byte is resolved only after the frame's CRC passed.
- `compress::decompress` bounds every codec's output by the claimed raw length:
  deflate reads at most one byte past it, and a snappy stream whose declared
  length differs is refused before decoding. Both used to expand a valid-CRC
  frame without limit (deflate) or allocate whatever the stream declared
  (snappy), and group frames feed up to 64 MiB into them. Overrun is
  `Corruption`. Test: `tests/decompression_bound.rs`, under a peak-allocation
  tracking allocator.
- Decoded groups are cached under their own `BlockDomain::VlogGroup`, so a
  pointer naming the wrong kind of frame misses rather than being served a
  slice of a cached value (or tripping an assertion on a cached group). A
  cached value of the wrong length is `Corruption`, not a `debug_assert`.

### Group commit (#62)

Engine-internal; no format change.

#### Changed

- **Contended commits are grouped: one `commit_mu` critical section and one
  WAL write for many commits (#62).** Every commit has applied under
  `commit_mu` since 3.2 (phase rule 5), WAL `write` included, so concurrent
  single-op `DB::put`s convoyed on it and aggregate throughput *fell* as
  writers were added (marekvs measured 139k ops/s at 1 thread, 54-65k at 8,
  under `SyncMode::Interval`). Now an allocating commit of point writes that
  finds two or more other committers inside queues, and one leader runs
  every queued commit inside one critical section: the same checks in the
  same order per commit (reservation probe, validation, span conflicts), one
  sequence block, one frame per commit with all frames in one write, one
  memtable batch insert, one publish. A commit that fails its checks fails
  alone. A validating commit is also checked against the writes of the
  commits ahead of it in its group, which are not installed yet when it is
  validated (`Txn::check_group_conflicts`). With fewer contenders a commit
  takes the single-commit path unchanged — two writers never form a group,
  and the plain lock handoff serves them better. Range-delete and managed
  (`commit_at`) commits never group. Both layouts, every sync mode (under
  `Full` a group shares one fsync).
  - **Every non-`Full` WAL append now goes to stripe 0**, one stream in
    commit order, so a process crash under a WAL buffer loses a suffix of
    the commits rather than an arbitrary subset. The other stripe files are
    still created and replayed, for directories written before; nothing on
    disk changes format.
  - **Any failed or partial WAL frame write now poisons the database** —
    a single commit's, a group's, a prepare's or a decision's, in every
    sync mode (before, only a buffered flush or an fsync did): with every
    append in one stream, a commit acknowledged behind a torn frame would be
    lost at the next open. A group whose install unwinds poisons too, and is
    not published (its frames replay whole at the next open).
  - **Every write path re-checks poison after taking `commit_mu`** — the
    single-commit path, `Txn::prepare`, `commit_prepared`, `abort_prepared`,
    an empty managed commit — not only before: a writer that waited on the
    lock while the commit ahead of it failed would otherwise append behind
    its torn frame, or install above its unpublished block, and return `Ok`.
    Tests: `txn::tests::every_write_path_rechecks_poison_under_commit_mu`,
    `tests/group_commit.rs` `a_torn_wal_append_fail_stops_the_database`
    (`DB::arm_wal_torn_write_for_tests`, debug builds).
  - Measured with `tests/commit_scaling_bench.rs` (ignored; N threads ×
    single-op `DB::put`, 100 B values, `SyncMode::Interval`), medians of 5
    runs interleaved with 0.23.7 on a RAM disk (table in AGENTS.md § Known
    cost, data in `bench-results/group-commit/2026-12-27/`): 8 writers commit
    2.0× as fast with the WAL buffer off (~186k → ~376k) and 1.64-1.74× with
    a 256 KiB buffer; no thread count in any configuration is more than 2.3 %
    below 0.23.7.
  - A parallel install phase (each owner inserting its own records inside
    the leader's section) was built and measured 30-50 % slower at 4-8
    writers, and is not in. The invariant-by-invariant argument is in
    `docs/concurrency-and-safety.md` § Group commit.
  - Tests: `tests/group_commit.rs` — concurrency with 2 and 8 writers across
    layouts, sync modes and buffer settings with exact `visible_seq`
    accounting; a reserved key failing only its own commits; `Snapshot`
    increments losing no update; `SIGKILL` crash tests mid-stream and with a
    leader parked mid-install; an install that unwinds
    (`DB::arm_group_install_fault_for_tests`, debug builds) —
    `txn::tests::a_group_refuses_conflicts_with_its_own_earlier_members_alone`
    and `group_commit::tests`. `tests/surrealkv_suite.rs`'s
    `zero_length_wal_replays_as_empty` now pins the single stream.
  - A release build no longer warns about an unused import in `wal.rs` (#79).

### Clearing a family

A per-family clear flushes the family before its catalog edit (yolodb-format
`spec/semantics.md` § Clearing a family). Engine-internal; no format change.

#### Fixed

- **A clear killed between its catalog edit and its directory wipe no longer
  brings the cleared data back.** In the per-family layout the family's own
  WAL segments live in the directory `clear_column_family` wipes after its
  edit is durable; a crash in between left them, and the reopen replayed the
  old incarnation's unflushed writes into the family the catalog said was
  empty (yolodb-format's clear gap, found from wavesdb's compat clear, which
  had the same order). The clear now refuses further commits to the family
  (`NotFound`, a stale handle) and flushes it through the ordinary path
  before its edit, so the flush's edit is durable and its WAL removed first:
  a crash before the clear's edit leaves the family whole, one after it only
  tables the catalog no longer names. An empty memtable costs nothing. The
  unified layout is unchanged (its leftovers carry the old unified id); only
  a family's own memtable from before `migrate_to_unified` is flushed there.
  Test: `engine_regressions::clear_killed_after_its_edit_does_not_replay_the_old_wal`,
  which kills a child process at that boundary
  (`DB::clear_column_family_observed`, doc-hidden).
  The clear also waits for commits already holding a writer slot before it
  rotates: on an empty memtable the rotation drains nobody, and such a
  commit finished into the old segment after the flush. Test:
  `drop_rotation::clear_drains_a_commit_in_flight_on_an_empty_memtable`.
- **A clear killed after its directory wipe, in a database without the
  manifest edit log, no longer leaves a database that refuses to open.**
  Without `CAP_MANIFEST_EDITS` a catalog transaction publishes before it
  writes the snapshot, and the clear's publish step removed the family's
  directory: a crash in between left a catalog naming tables that were gone,
  and the open failed with `NotFound`. The new incarnation now takes the
  directory beside the old one (its WAL a generation above the old one's), and
  the old tables and WAL segments are removed only after the transaction
  returned — after the snapshot or the edit is durable. The other
  transactions that remove files (drop, detach, compaction inputs, FIFO
  eviction, excise) already removed them after the transaction returned.
  Test: `engine_regressions::clear_killed_after_its_wipe_reopens_empty`, with
  and without the edit log.
  As before, a clear removes the family's `detached/` parts, as a drop does
  (test: `parts::clear_removes_the_detached_part_directory`).
- **A clear interrupted by a crash no longer leaves the family's detached
  parts behind** (#94; yolodb-format `spec/epoch1.md` § A clear's detached
  parts, #50 and #52). A clear removed `detached/` only after its catalog
  change was durable, and nothing at the next open removed a leftover, so a
  crash in between left the parts attachable to the cleared family and in
  the way of its next detach of the same partition (a complete
  `detached/<p>` is never overwritten). It also removed a `detached/` the new incarnation
  could have started meanwhile. A clear now renames `detached` to
  `detached.clearing-<witness>` before its edit and removes the journal
  after it. The witness is something the edit changes, in canonical decimal:
  `u<old unified id>` in the unified layout, `t<highest table id>` in the
  per-family layout, `none` for a per-family family holding no table. A
  read-write open removes the journal when the catalog no longer holds the
  witness and renames it back otherwise; two journals, an uncommitted
  journal beside a live `detached`, or a malformed witness is `Corruption`;
  a read-only open touches nothing. From the witness to the edit no
  compaction, detach, attach, attach-by-ref or ingestion runs on the family:
  one that waited finds it retiring and is refused with `NotFound`.
  A failed edit whose durability is unknown leaves its journal for the
  open, and a clear first resolves a journal an earlier clear failed to
  remove.
  wavesdb writes and resolves the same names (wavesdb #117), so either
  engine settles a journal the other left. Test:
  `tests/clear_detached_crash.rs` (a child-process kill at every boundary,
  both layouts, with and without the edit log). A drop has the same window;
  it leaves only an unowned directory, and is a known gap.

#### Added

- **`ClearPoint::Durable`** (doc-hidden test lever of
  `DB::clear_column_family_observed`) is now reported once a clear's catalog
  change is durable, in either catalog form, and before anything of the old
  incarnation is removed: the boundary yolodb-format's harness crashes a
  writer at. `Publishing` is that boundary only with the edit log. Covered by
  `engine_regressions::clear_killed_after_its_wipe_reopens_empty`.

### Range deletes and compaction

Engine-internal; no format change. yolodb-format `spec/epoch1.md` states the
rule (#47): a level ≥ 1 is span-disjoint, range fragments included.

#### Fixed

- **A directory wavesdb wrote could be read with deleted keys back.** wavesdb
  in compat mode before 0.24 kept a compaction's range fragment whole in one
  output while later tables of the level lay inside its span; a point read
  looks for a covering fragment only in the table to the key's left, so the
  keys under the rest of the fragment came back. Every open now checks that
  each level >= 1 is span-disjoint, from the catalog alone: a read-only open
  refuses a directory that is not as `Corruption`, and a read-write open
  repairs it first, compacting each overlapping run into its own level at
  retention floor 0, which drops nothing (`tests/span_overlap_repair.rs`,
  over a directory wavesdb `adce57c` wrote). A directory of wavesdb's own
  bodies opens read-only only, so one with such a level is refused until
  wavesdb itself repairs it. A run holding a foreign mount, which is never
  rewritten, keeps the mount and moves its other tables to L0. A table with
  no points now ends its span at its last fragment end, exclusive, even where
  its `max_key` equals that end, so such a table beside one starting there is
  not taken for an overlap. ondaDB before 0.20.1 could leave such a level too
  (two overlapping tables from its stale-compaction race), in 0.9 directories
  as well: the format upgrade reads its source and verifies its rebuild
  without the refusal, and the read-write open after the swap repairs it
  (`upgrade::tests::a_09_directory_with_an_overlapping_level_upgrades_and_is_repaired`);
  a read-only open of a 0.9 directory refuses it and names the upgrade.

- **A point read could return a version a range delete had removed.** A
  compaction's first output owned its fragments from the job span's lower
  edge, so it kept pieces below its first point key; a point read looks for a
  covering fragment only in the table to the key's left, which below a
  level's first table is none, and it returned the older version underneath
  while a scan hid the key. Those pieces now go to a fragments-only table of
  their own (`compaction::tests::a_non_bottom_output_keeps_no_fragment_below_its_first_key`).

#### Added

- **Every compaction checks its install** (#91, #92): a job whose outputs
  would meet a table of their level ≥ 1 that it did not take, fragments
  included, fails with `Corruption` before anything is installed, and its
  outputs are removed. This runs in release builds too, not only as a
  `debug_assert`.

### Prepared transactions

Engine-internal; no format change. Recovery of a directory an older binary
left with a reused prepare id is pinned by `tests/fixtures/prepared-reused-id/`.

#### Fixed

- **A prepared transaction id stays spent across a reopen while a decision
  naming it is on disk.** A decision's generation can outlive its prepare's
  (a later undecided prepare keeps it), and after a reopen nothing
  remembered the id: `Txn::prepare` accepted it again, and the next recovery
  paired the new, undecided prepare with the old decision. Below the replay
  floor that installed nothing, so an acknowledged prepare vanished and a
  later `commit_prepared` was answered as a retry of the old one. Recovery
  now marks such ids, and the ids of every pair it finds, retiring until
  the generations naming them are unlinked; the prepare is refused with
  `Exists` (`tests/prepared_orphan_reuse.rs`, a child-process crash test;
  `prepared::tests::an_orphan_decision_holds_its_id_until_its_generation_goes`).
  Recovery also no longer pairs a prepare with a decision in an older
  generation than its own, which is never its decision: a directory an older
  binary left with a reused id recovers the new prepare undecided, with its
  own writeset (`tests/fixtures/prepared-reused-id/`, written by `6f300a6`).
  A pair's earlier decisions and any decision older than its id's prepare
  keep the id spent until their generations go.

- **A retried `commit_prepared` of an aborted transaction, or `abort_prepared`
  of a committed one, now fails with `Conflict`** instead of answering `Ok`.
  The retiring set remembers each id's outcome, in the process that decided
  and after a reopen; the same verb again is still `Ok`
  (`a_retry_is_answered_by_the_outcome_across_a_reopen`).

- **The WAL-generation sweep is linear in its tombstones.** It runs under
  `wal_gens` from `commit_prepared` and `abort_prepared`, which hold
  `commit_mu`; finding the retirable generation and the ids a retirement
  frees rescanned every tombstone per tombstone, so 100,000 resolved pairs
  took 21 s to sweep in a debug build and stalled every writer
  (`prepared::tests::the_sweep_is_linear_in_its_tombstones`).

### Reading wavesdb directories

#### Fixed

- **A read-only open of a native wavesdb directory no longer refuses a
  decision whose prepare frame is gone.** wavesdb retires a prepare's WAL
  generation before its decision's, so a later undecided prepare, or a crash
  between the two unlinks, leaves such a decision, and `waves08` replay
  (`Prepares::fold`) refused the directory as `Corruption` ("a decision names
  …, which this log never prepared"). It is now a no-op, as in the common
  profile (yolodb-format `epoch1.md` § Kinds 16–18): a commit raises the
  recovered watermark and an abort does nothing. A decision read before its
  own prepare is still `Corruption`. Tests:
  `wavesdb_epoch1_fixtures::an_orphan_decision_is_a_no_op` (the
  `unified-prepared` fixture with a later generation of an orphan commit and
  abort, read-only open and scan) and `waves08::wal::tests::an_orphan_decision_is_a_no_op`.

## 0.23.7 — 2026-12-27

### Fixed

- **A read racing a compaction no longer fails with `NotFound`.** A reader
  whose table a compaction retires gets its files pinned before they are
  unlinked, but a read that had already looked for the pin, found none and
  was descheduled before opening the path reached it after the unlink, and
  failed — about one run in fifty of
  `compaction::tests::point_reads_during_multi_span_compaction` under load,
  on every release with retirement pinning. The reader now looks at the pin
  again when the path open fails (`Reader::pinned_or_open`). Tests:
  `sst::reader::tests::a_path_lost_after_the_pin_falls_back_to_it`; the
  compaction test passed 640 of 640 stressed runs, against 4 failures in 160
  before.
- **Reopening a database right after `close` no longer fails with `Locked`
  while another thread spawns a process.** The directory lock belongs to the
  `LOCK` file's open description, which a child process shares from the fork
  until its exec closes it; releasing the lock by closing our descriptor left
  it with the child's copy for that instant, and a reopen then failed (Linux;
  macOS spawns without the window). Seen on CI in
  `range_delete::unified_range_fragments_of_one_flush_follow_the_family_comparator`,
  beside tests that spawn crash helpers. The lock is now released by an
  explicit unlock, which frees every copy of the description, as wavesdb's
  already was (`db::DirLock`; a format upgrade's clone handed to the
  database it opens still keeps the lock until the last copy goes). Test:
  `db::tests::dir_lock_release_reaches_every_copy_of_the_description`.

## 0.23.6 — 2026-12-14

### Fixed

- **Directory fsyncs no longer fail on Windows.** They opened the directory
  with `File::open` and called `sync_all`, which Windows refuses on a
  read-only handle (`FlushFileBuffers` needs write access, "Access is
  denied"). `util::sync_dir` is now the one directory fsync — `upgrade.rs`'s
  private copy and `LocalStorageWriter::finish`'s inline one go through it —
  and is a no-op on non-unix platforms: NTFS journals directory metadata, and
  Pebble, Badger and wavesdb make the same choice. Two by-path file fsyncs had
  the same shape (a closed WAL segment's stripes, a format upgrade's carried
  foreign files); they now open through `util::open_for_sync`, which opens
  for writing on Windows. Unix is unchanged. This is the same fix as wavesdb's;
  ondadb does not yet build for Windows (its positional reads use
  `std::os::unix::fs::FileExt`), so it removes one obstacle rather than adding
  Windows support. Tests: `util::tests`, including
  `no_sync_on_a_read_only_open_outside_util`, which fails on any new fsync of a
  `File::open` handle outside `util.rs`.

## 0.23.5 — 2026-12-09

### Fixed

- **The learned table-open hint no longer reads the largest table's metadata
  for every table of a family.** 0.23.3 learned one hint per family, the
  largest of its recent metadata regions; a family whose tables come in two
  sizes — yolosearch's compacted (~42 MB) and fresh (~10 MB) postings tables
  — then read ~690 KB to open every table, where the small ones need
  ~200 KB. Measured by yolosearch on wavesdb 0.23.3 (the same design) over a
  67-segment index on S3: table-open bytes rose from 38.2 MB (0.23.2) to
  55.4 MB, over-read from 2.2 MB to 19.4 MB. `TableOpenHint` now keys what
  it learned by table size class (the power of two the size falls in) and
  remembers its last 16 opens: a table reads 1.25 × the largest recent
  region of its own class, or, for a class not seen yet, the nearest class's
  scaled by the ratio of the sizes (one more request when that falls short).
  `TableOpenHint::record` and `effective` take the table size. Tests:
  `table_open::tests::learned_hint_is_kept_per_size_class` (yolosearch's
  measured regions), `tests/table_open_tail.rs`
  (`shared_hint_learns_each_table_size`).

## 0.23.4 — 2026-12-08

### Dependencies: rust-s3 0.39, lru 0.19

No API or format change.

- **rust-s3 0.35 → 0.39** (`s3` feature). This drops the end-of-life
  rustls 0.21 / hyper 0.14 stack and with it RUSTSEC advisories against
  rustls 0.21, rustls-webpki 0.101 and quick-xml 0.32 (now rustls 0.23,
  reqwest 0.12, hyper 1). TLS is unchanged per target: native-tls on macOS,
  rustls elsewhere. Transient errors from the new reqwest transport are still
  retried.
- **lru 0.12 → 0.19**, for RUSTSEC-2026-0253 and RUSTSEC-2026-0002.
- The lockfile is refreshed to the latest semver-compatible releases.
- Verified: the S3 tier tests pass against an S3-compatible server (RustFS).

## 0.23.3 — 2026-12-08

### Table opens: the learned hint is shared and may shrink

yolosearch's R8, from its round-trip measurements of the one-read open (made
on wavesdb 0.23.2, which has the same design; wavesdb 0.23.3 carries the same
change). No format change.

- **Read-only databases leasing one `ReadResources` share the learned
  table-open hint by family name.** A process serving many small databases
  of one shape — one per index segment — opens each family's table about
  once per database, so a hint per database never learned anything and every
  open read the whole `table_open_tail_bytes`. At most 4096 names are shared
  (`read_resources::MAX_SHARED_TAIL_HINTS`); past that a family learns on
  its own. `ReadResourceStats::tail_hint_families` counts them. Databases
  with private caches are unchanged.
- **The learned hint may go below `table_open_tail_bytes`.** After two
  opens a family reads 1.25 × the largest of its last eight metadata regions,
  at least 1 KiB (`table_open::MIN_LEARNED_TAIL_BYTES`), where it used to
  read at least the option. Growing past the option still takes one open, and
  the learned part is still capped at 1 MiB (or the option, when larger).
  Measured on a 4000-key segment opened from an object store
  (`tests/table_open_tail.rs`, `learned_hint_is_shared_across_read_resources`):
  16,384 bytes per open unlearned, 7,632 learned, one request either way.

## 0.23.2 — 2026-12-08

### Opening a table in one read (object stores)

yolosearch's request `docs/requests/2026-12-08-table-open-in-one-read.md`,
filed identically against wavesdb. No format change: tables are byte-identical,
and either engine opens the other's tables as before.

- **No size request for a table the catalog describes (R1).**
  `Storage::open_read_sized(path, len)` opens a handle with the catalog's
  `klog_size`; the S3 backend answers `size()` from it, so a cold open sends no
  `HEAD` (`S3Metrics::heads` now counts only unsized opens). The default
  implementation is `open_read`: a local `fstat` stays, which keeps a truncated
  local file a `Corruption` at its footer. `ReadHandle::knows_size` (default
  `false`) says whether `size()` would cost a request. `CachedStorage` and the
  remote-checkpoint storage forward both.
- **A speculative tail read (R2, R3, R5).** A table on a backend that reports
  `Storage::is_object_store()` (new, default `false`; `S3Storage` says `true`)
  reads its last `min(size, max(96, hint))` bytes first and decodes every
  open-time block inside them — footer, aux, Bloom, flat index or B+tree
  nodes — with the same decode and CRC check as a block read on its own.
  Whatever the tail missed is **one** further request, `[lowest missing offset,
  tail start)`; a B+tree index costs at most one per level. With the hint at 0
  the open is the old one, request for request. Local tables and the mmap path
  are unchanged; a 0.9 table always opens the old way. The tail buffer is
  dropped at the end of the open: every decoded structure is a copy.
- **`Options::table_open_tail_bytes`** (default 16 KiB; `0` = off). Not
  persisted, database-wide: unlike the request's R4 there is **no per-family
  override**, which would need a new config TLV tag (a format and registry
  change). Each column family instead **learns** a hint: the larger of the
  configured one and 1.25 × the largest metadata region of its last eight opens,
  capped at 1 MiB (a configured hint above that is kept). The learned hint never
  turns the tail read on.
- **Observability (R6).** `PerfContext` and `DbStats` gain `table_open_requests`
  (size requests included), `table_open_bytes` and `table_open_overread_bytes`;
  `Reader::open_stats()` reports the same per open, with the table's metadata
  region. `Reader::open_with_options` and `ondadb::table_open` expose the
  open to callers that build readers themselves. `DbStats` and `PerfContext`
  literals need `..Default::default()`.
- Measured: a cold point read of a table on S3 costs 2 range GETs and no HEAD,
  against 4 GETs with `table_open_tail_bytes = 0` and 4 GETs plus a HEAD
  before; a 3-level B+tree over 70 000 blocks opens in 2 requests instead of
  279 (`docs/performance.md`).

## 0.23.1 — 2026-12-06

### Altering a live column family

- **`DB::alter_column_family(cf, ColumnFamilyTuning)`** changes a defined subset
  of a live family's options, durably and without a reopen, and returns the
  resulting effective config: the maintenance triggers
  (`periodic_compaction_interval`, `tombstone_density_trigger`,
  `tombstone_density_min_entries`), the write-side policy (`compression`,
  `compression_per_level`, `enable_prefix_delta_keys`), the vlog value cache
  limit (`max_cached_vlog_value_bytes`) and write pacing
  (`soft_pending_compaction_bytes`, `hard_pending_compaction_bytes`). The
  fields of one call are validated together with the rest of the config and
  land in one `SetCfConfig` catalog edit, durable before any reader sees the
  new values; a call that changes nothing writes nothing, so reconciling on
  every open is free. No format change: every option already had its config
  tag, and a 0.23.0 binary reads an altered directory.
- **What takes effect when.** Write-side options apply to tables written
  after the call; nothing is rewritten (`compact_range` does that on request).
  A job already running finishes on the values it started with: every
  compaction, flush and ingestion writer now reads the alterable options once,
  at construction. A changed interval or density option schedules the family's
  compaction once, so an idle family is re-evaluated without a write; the
  periodic scan cadence is recomputed over all families, so a lengthened or
  disabled interval also stops costing scans. Raising or disabling the hard
  limit releases writers parked on it. A changed vlog cache limit drops the
  family's readers from the table cache; a reader an open iterator holds keeps
  the old limit until released.
- **Refusals.** `ReadOnly` on a read-only handle (including every 0.9 or wavesdb
  directory opened read-only), `Poisoned`, `NotFound` for a dropped or cleared
  family, `InvalidArgs` for a config that fails validation (a periodic interval
  on FIFO, a negative density trigger, soft above hard, a vlog limit below the
  separation threshold) or for turning prefix-delta on without
  `CAPS_PREFIX_DELTA_WRITE` — the call never claims a capability. A periodic
  interval without `CAP_PERIODIC_AGE` is persisted and stays inert, as at
  create. Allowed in managed sequence mode.
- **`ColumnFamilyTuning`** is `#[non_exhaustive]` with chainable setters;
  **`ColumnFamilyTuning::diff(current, desired)`** returns the tuning that moves
  one config to the other plus the names of the create-only fields that differ.
- **Fix:** `add_partition_rule` / `remove_partition_rule` built their edit from
  the create-time config plus the live rules; they now start from the
  effective config, so a rule change cannot revert an earlier alter on disk.

## 0.23.0 — 2026-12-05

### Managed sequence mode

- **`Options::managed_mode`**: a database whose commit sequences come from its
  caller instead of the engine — the write side of what wavesdb 3.1 calls
  managed mode, in the common profile (ondaDB's table bodies, WAL layouts 1
  and 2, edit-log schema 1). Chosen when the database is created empty,
  recorded as `CAP_MANAGED_MODE` (bit 7), one-way, and every later open must
  ask for it again; a mismatch either way is `InvalidArgs`.
- **Admission.** `Txn::commit_at(seq)` admits a transaction at the sequence an
  external sequencer assigned. Admission is serialized and strictly
  increasing; sequences that were skipped are closed as gaps at once, so
  `visible_seq()` stays gap-free and never waits. Every record of the commit
  carries `seq`. A sequence out of order is `SequenceRejected` and a conflict
  is the ordinary `Conflict`; neither consumes the sequence. `Txn::commit`,
  the single-op `DB::put`/`delete`/`merge`/`delete_range`, ingestion and
  by-reference part mounts refuse with `ManagedMode`. `DB::attach_part`
  refuses a table above the discard floor the same way: a copy was
  compacted under another floor, and may hold one collapsed version where
  this database promises every one.
- **A failed commit is not a commit.** A commit that fails after admission
  (a WAL error) leaves its sequence skipped for the life of the handle and
  is recorded nowhere: the catalog's `last_managed_commit` is the highest
  sequence whose `commit_at` returned `Ok`, a floor above that is
  `SequenceRejected`, and a reopen recovers a visible sequence below the
  failed one unless its frame had reached the log.
- **History.** `DB::snapshot_at(seq)`, `DB::begin_at(seq)` and
  `DB::get_at_seq(cf, key, seq)` read at a caller-chosen sequence; above the
  visible sequence they are `SequenceRejected`, below the discard floor
  `HistoryDiscarded`. A transaction begun below what the committed-span
  index still records (after a restart: any replayed transaction) has its
  point writes validated against the range tombstones in the tree; only one
  holding a range delete of its own is a `Conflict` there.
- **A managed wavesdb directory is a managed read-only database.** A
  read-only open of a wavesdb directory whose catalog is managed used to
  answer at the visible sequence only, and refuse `get_at_seq`,
  `snapshot_at` and `begin_at` with `ManagedMode`. It now reads at any
  sequence from the floor wavesdb recorded to the visible sequence, with
  the same two refusals outside it. `Options::managed_mode` is not needed
  for that open (the catalog decides; nothing can allocate through it) and
  is accepted when set.
- **The discard floor.** `DB::set_discard_seq(seq)` durably declares that
  nothing below `seq` will be read again; `DB::discard_seq()` and
  `DB::visible_seq()` report the two ends of what is retained. Compaction
  collapses versions at `min(oldest snapshot, discard floor)`, so with no
  floor set a managed database keeps every version it was given. The call
  **fsyncs the WAL** before its catalog edit, and turns readers away from
  below the new floor before that edit: a reader that got in is never
  passed by the floor.
- **Durability.** The catalog never names a commit a crash could take back:
  `last_managed_commit` (and a managed snapshot's `global_seq`) is the last
  successful commit as of a completed flush-and-fsync of every WAL segment,
  not the in-memory visible sequence. A managed database writes **one WAL
  stream per segment** in every sync mode, so a log that loses its tail
  loses a suffix of what was admitted, never a commit below a surviving one.
  That is per log: under the per-family layout families lose their tails
  independently, and a recovered history that is a prefix across families
  needs `SyncMode::Full` on every family or the unified layout. In managed
  mode `DB::sync_wal` syncs every segment that backs an unflushed memtable,
  not only the active one. `Options::sst_sync_follows_wal` is refused with
  managed mode (`InvalidArgs`): an unsynced table is a commit the catalog
  names and a power failure takes back.
- **Copies.** A checkpoint or backup of a managed database is managed, with
  the floor of the moment it was cut, and its `last_managed_commit` is the
  last commit that had succeeded at the cut: the copy holds every commit up
  to that one in synced tables (an empty commit included) and none after it,
  whatever the source's own catalog could name at that moment.
- **On disk**: manifest database section `0x8` (`discard_seq`,
  `last_managed_commit`) and edit op 15 `SetManagedState`, both wavesdb's
  encodings byte for byte (`docs/formats.md` § Managed-sequence state); no new
  WAL or table byte. Record kinds 32 and 33 stay reserved and unwritten.
- **Not supported in this mode, and refused**: prepared transactions (a commit
  decision installs its records over a block of sequences the engine
  allocates) and pessimistic transactions (a lock grant moves the read
  sequence). A managed commit holds one record per key: two merge operands for
  one key in one transaction are `SequenceRejected`. Range deletes of one
  commit may overlap; their union is deleted at the commit's sequence.
  `docs/concurrency-and-safety.md` § Managed sequence mode has the full table.
- New error variants `OndaError::ManagedMode` (`-19`), `SequenceRejected`
  (`-20`) and `HistoryDiscarded` (`-21`); new `DbStats` counters
  `managed_commits`, `managed_rejected`, `managed_reads_rejected`,
  `managed_history_discarded`, `managed_discard_advances`.

### Changes

- **A table of the other body profile is `Corruption`, not `UnsupportedFormat`.**
  A table whose footer declares wavesdb bodies inside a database of ondaDB
  bodies, or the reverse in a wavesdb directory opened read-only, is a file
  that does not belong to its catalog: the catalog's capability word decides
  the body profile for the whole database. Both directions now report
  `Corruption`, as `yolodb-format` `spec/epoch1.md` § Body profile requires and
  as wavesdb does. Before, both were `UnsupportedFormat`. Nothing on disk
  changes.

### Added

- **A prepared transaction may hold a range delete**
  (`CAP_PREPARED_RANGE_DELETES`, capability bit 12; `yolodb-format` divergence
  row L, byte-compatible with wavesdb). `Txn::prepare` used to refuse a
  transaction holding `delete_range` with `InvalidArgs`; it now writes the
  range delete into the prepare frame as a kind-5 record — both bounds behind
  the family's 8-byte prefix, sequence 0 — between the point records, in the
  order the transaction wrote them.
  - **The span is reserved** from the prepare to its decision, as a prepared
    key is: a put, delete, single delete or merge inside it, a range delete
    overlapping it, and a later prepare of either are refused with `Conflict`
    at every isolation level, including the single-operation `DB::put` /
    `delete` / `merge` / `delete_range`; a prepared range delete over another
    prepare's key or span is refused the same way. A read-write open that
    recovers an undecided prepare holds its spans again before the first write.
  - **`commit_prepared`** installs record `i` at the decision's first sequence
    `+ i`, the range delete as a range tombstone at its own sequence;
    **`abort_prepared`** installs nothing and releases the span. Replay does
    the same from the decision, and below the replay floor installs neither
    the points nor the range delete. `list_prepared` is unchanged.
  - **A one-way door, opened only by use.** The first prepare holding a range
    delete takes bit 12 durably before its frame is written (ahead of
    validation: a prepare that then loses a conflict has still taken it), and
    from then on a 0.20–0.22 binary refuses the database as
    `UnsupportedFormat`. A database that prepares only point writes never
    carries the bit. It implies `CAP_TXN_DECISIONS` and `CAP_RANGE_DELETES`
    (and through them `CAP_EXTENDED_RECORDS` and `CAP_WAL_FLOOR`), is
    database-level only, and can be taken by hand with
    `DB::enable_format_capabilities`. `KNOWN_CAPS` is `0x187F`.
  - **Fail closed.** A prepare frame holding a kind-5 record in a database
    without the bit is `Corruption`, as is one with a modifier, an empty bound,
    or bounds behind different family prefixes. A wavesdb-native catalog
    (`CAP_WAVES08_BODIES`) carrying bit 12 is `UnsupportedFormat`.
    A prepare frame holding a *point* record whose key is shorter than the
    family prefix is `Corruption` as well, where recovery used to skip the
    record: the decision counts its block over every record of the frame, so
    a skipped one shifted the sequence of each record after it — in the live
    `commit_prepared` and not in replay. No writer produces such a frame
    (`Wal::append_prepare` now refuses it with `InvalidArgs`), and wavesdb
    reads it the same way.
  - Unchanged: a range delete and a point write it covers in one transaction
    are still refused together (`InvalidArgs`), at `prepare` as at `commit`.
    The frame itself may order them — the other engine may write that — and
    both installers honour the order.
  - API: `Wal::replay_with_caps` (replay under a catalog capability word;
    `Wal::replay` is the empty word), `format::implied_caps`,
    `format::check_caps_within`.
  - Fixtures, additive (existing files byte-identical): the WAL corpus gains
    `unified-wal-9.log`, the directory corpus `unified-prepared-ranges/`;
    wavesdb's vendored copies need re-vendoring to pick them up. See
    `UPGRADE.md` § 4, `docs/formats.md` § Kinds 16–18 and
    `docs/concurrency-and-safety.md` § Prepared transactions.

- **`Options::sst_sync_follows_wal`: unsynced tables for an unsynced WAL.**
  Off by default. When it is set, a memtable flush or a compaction of a family
  whose WAL runs `SyncMode::None` writes its tables without the `fsync` of the
  klog, the vlog and the family directory. Such a family already gives up its
  recent writes at a power failure; this lets it give up the cost of syncing
  the tables too, which is most of a flush on a slow disk. What it costs: after
  a power failure the catalog can name a table whose bytes never reached the
  disk, and the open then fails with `Corruption` instead of replaying the WAL,
  because the WAL segment the table replaced is already gone. Use it only where
  losing the whole database to a power failure is acceptable (caches, test
  fixtures, rebuildable indexes). A process crash loses nothing: the page cache
  survives it. Ingestion, checkpoints and backups, the format upgrade and
  every family with a synced WAL always sync, and the catalog edit is always
  fsynced. Not persisted and no format change. `DB::table_sync_count` reports
  how many tables were synced. See `docs/concurrency-and-safety.md` § Unsynced
  tables.

### Deprecated

- **The 0.9 readers are deprecated and will be removed in 0.28.0.** That is
  `src/legacy_onda/` (the default-on feature `legacy-onda`): the decoders for
  an ondaDB 0.9.x directory, `legacy_onda::open_read_only`,
  `Options::format_upgrade` and the automatic upgrade at `DB::open`, and
  `yolodb upgrade`. The window is five minor versions, the same one wavesdb
  gives its legacy containers. Until then nothing changes except one line on
  stderr when a 0.9 directory is opened read-only. Before 0.28.0, open every
  0.9 database once read-write with a release from 0.10 to 0.27, or run
  `yolodb upgrade <path>`; from 0.28.0 on a 0.9 directory is refused as
  `UnsupportedFormat` and only an older release can convert it. `UPGRADE.md`
  § Deprecated has the details.

### Fixes

- **A point read no longer fails when compaction retires a table it picked.**
  A point read clones its table handles and opens their readers after
  releasing the state lock; a compaction unlinking a table in between left the
  handle pointing at a missing path, and the read failed with `NotFound`
  (seen as a flaky `point_reads_during_multi_span_compaction`).
  `SstHandle::retire` now leaves such a holder a reader with pinned
  descriptors before the unlink; compaction, FIFO eviction and tier moves use
  it.
- **In the unified layout, a range delete was read in byte order instead of
  the family's order.** Affected: a database opened with
  `Options::unified_memtable`, a column family whose comparator is not byte
  order (`reverse`, `int64`, `case_insensitive`, or one registered in
  `Options::comparators`), and `delete_range` on it, directly or in a
  transaction. Not affected: the per-family layout, and families ordered like
  bytes (`memcmp`, `lexicographic`, and `uint64`, which is byte order for
  every key). The shared memtable keeps each family's keys behind an 8-byte
  family id and ordered its range tombstones by the bytes of those prefixed
  bounds. A range delete was therefore either ignored or applied to the keys
  byte order puts between its bounds, which under most orders is a different
  set: keys inside the range stayed and **keys outside it were deleted**.
  Which of the two depended on the comparator and the bounds:
  - A span that is an empty interval in byte order was **acknowledged and
    ignored**: every `delete_range` of a `reverse` family (its order is byte
    order turned round, so every valid interval is empty in bytes), an `int64`
    span across zero, `[k9, k12)` under a shorter-first comparator.
    `delete_range` returned `Ok`, every read kept returning the keys, and the
    next flush dropped the span for good.
  - Any other span **deleted the wrong keys** for as long as it was in the
    memtable: under `case_insensitive`, `[a, c)` left `B` and `Ab` readable,
    and `[B, d)` hid `Z` and `a`, which are outside it; under a shorter-first
    comparator `[k1, k8)` hid `k10`, `k11`, `k12` and `k100`. Those keys read
    as deleted, and a compaction was free to drop them.
    A scan with bounds could miss the span altogether, because the bounds
    were placed in byte order too: an `int64` scan starting at a negative key
    returned the keys a span of positive keys had deleted. A flush of a
    memtable holding **one** such span of the family wrote it correctly, so
    the reads changed at the flush.
  - A flush of a memtable holding **two or more** such spans of the family
    split them at byte-order boundaries. The table it published either fails
    every read of the family with `Corruption: sst: range fragments are
    unsorted, overlapping or empty` (two `int64` spans on either side of
    zero), or is accepted and misread: under `case_insensitive`, after
    `[a, c)` and then `[B, d)`, a key such as `Aa`, which only the first
    covers, reads as deleted by the second, so a put of it made between the
    two deletes is hidden. In a debug build the same flush panicked the flush
    thread and `DB::close` then waited forever.
  - A dropped family whose only trace in the shared memtable was an ignored
    span did not hold its id, so a family re-created under the same name
    could be given it back.

  The conflict checks were not affected: the committed-span index always
  compared in the family's order.

  The shared memtable's range set now orders a bound by its family id and then
  by the user key under that family's comparator (`Memtable::unified`,
  `RangeTombstoneSet::prefixed`), looked up by id in a registry that is seeded
  from the catalog before the WAL is replayed. Point reads, scans, the
  fragments a flush writes, the replay and a read-only open's checkpoint all
  read that one order. Point entries are ordered as before, and nothing on
  disk changes format.

  **After upgrading:**
  - A range delete that is still in the unified WAL is **applied at the next
    open**, at its own sequence. That is a database that was not closed
    cleanly: a clean close flushes the shared memtable and releases its WAL.
    Keys the delete covers that were written before it are deleted from then
    on, although the old version returned them until the restart; writes made
    after it are untouched. The delete was acknowledged, so this is the result
    the caller asked for, but data that was readable becomes unreadable at the
    upgrade. The same holds for a 0.9 directory whose unified WAL holds such a
    span when it is upgraded.
  - A range delete the old version ignored and has since flushed is gone:
    its frame was released with the WAL. Issue it again.
  - A table the old version wrote with misordered fragments is read in the
    family's order from this release on; see the next entry.
  - Keys the old version hid although they were outside the range come back
    with the corrected span (in the WAL or in such a table), unless a
    compaction had already dropped them.

- **A table whose range fragments an older unified flush cut in byte order is
  read in the family's order.** This is the on-disk half of the entry above:
  the tables that flush wrote when two or more spans of one family shared a
  memtable. The spans they were cut from can be recovered exactly — a flush
  writes whole spans, each sequence names one `delete_range`, so every
  sequence's run of byte-abutting fragments is its span — and the reader now
  does that when it opens such a table, then fragments the spans in the
  family's order with the function a flush uses
  (`range_tombstone::salvage_byte_order_fragments`).
  - The family whose reads failed with `Corruption: sst: range fragments are
    unsorted, overlapping or empty` reads again, the points flushed beside
    the spans included.
  - The table that was accepted and misread is read as the two deletes meant.
  - The catalog's range summary of such a table was derived from the byte
    order list too (`int64`: "from 1 to -1"), and the read path trusts it to
    decide whether a table is asked at all. It is corrected when the table is
    loaded; without that the rebuilt fragments would not have been consulted
    for most keys.

  The rebuild is in memory: nothing is rewritten at open. A compaction of the
  family rewrites the table with the fragments in the family's order
  (`DB::compact`), and the first time a process loads such a table it says so
  in one line on stderr. The corrected summary reaches the catalog with its
  next snapshot.

  It applies to exactly this shape: a table ondaDB wrote (the epoch-1 format,
  or a 0.9 table read through the 0.9 decoders; never a wavesdb table), a
  family whose comparator is not byte order, a fragment list that is well
  formed in byte order and not in the family's. Everything else stays
  `Corruption`,
  including a list in byte order that no set of spans explains. And the check
  itself is now complete, which is a fix of its own: it compared each fragment
  with its successor and never looked at the first fragment's own bounds, so
  a list starting with an inverted fragment passed. Every fragment must now
  be a non-empty interval in the family's order, in every format the reader
  opens.

  A **0.9 directory** can hold the same tables: 0.9.x had the same flush. It
  is read the same way. A read-only open (`FormatUpgrade::ReadOnlyLegacy`)
  answers as the deletes meant, and the format upgrade, on `DB::open` or by
  `yolodb upgrade`, transcodes the rebuilt lists, so the epoch-1 directory it
  writes holds them in the family's order and needs no rebuilding. Before,
  the upgrade failed on a table of the first kind with the `Corruption`
  above, and carried one of the second kind over as it was.

  What it cannot bring back: a table of the misread kind that an older
  release has already compacted (the output is well formed and wrong, and the
  keys it hid may be gone), and the spans the old flush dropped.

- **A flush that panicked hung `DB::close`.** A panic in a flush worker (a
  comparator of the caller's, a failed assertion) unwound out of the worker
  with the job's bookkeeping undone: `DB::close` and `flush_memtable` waited
  for a flush count nothing would lower, and a later drop of the family
  waited for a flush claim nobody held. The worker now catches the panic and
  treats it as a failed flush: the database fail-stops with the panic's
  message, the calls return, the sealed memtable stays readable and its WAL
  stays for the next open. Found through the entry above, where a debug
  build's assertion fired in the flush thread.

- **A table published across the enabling of `CAP_PERIODIC_AGE` had no age.**
  Enabling the capability stamps every table in the level set. A flush, an
  ingestion or a compaction that was writing at that moment had built its
  table with the capability off and published it afterwards, so the table
  carried no age, and a table with no age is never eligible for periodic
  compaction: it stayed out of the trigger's reach until some other
  compaction rewrote it. Nothing was lost and no read was wrong. The age of a
  new table is now decided when it is installed, under the lock the enable
  holds from its staging to the switch of the capability
  (`DbInner::stamp_for_install`). Found by a CI run on Linux
  (`periodic_enable_stamps_local_tables_once`).

- **A flushed range delete could be lost from view after a crash.** With the
  edit log on, a flush's catalog edit names its table and nothing else, and
  recovery took
  the database's sequence from each table's `max_seq`, which counts point
  entries only. When a range delete was the newest commit in the flushed
  memtable and the process died before the next catalog snapshot, the
  database reopened *below* the tombstone: every key the delete covered read
  as its old value, and the next commits were handed the tombstone's own
  sequence and the ones under it, so a fresh write could land at or under the
  span and be hidden by it. Recovery rule 7 now takes the higher of `max_seq`
  and `range_max_seq` (`SstMeta::top_seq`; `yolodb-format` `spec/epoch1.md`
  says the same, and wavesdb applies it to directories ondaDB wrote). Three
  other readers of the point maximum had the same blind spot and use the same
  rule now: `DB::sstables_since` left a table whose only newer record was a
  range delete out of an incremental backup; `attach_part` checked only the
  points of an incoming table against the visible sequence; and a snapshot of
  a read-only source set its sequence from the points alone. Nothing on disk
  changes. Found by the review of managed sequence mode.

- **A checkpoint or backup could hold a later commit without an earlier
  one.** `DB::checkpoint`, `DB::backup` and `DB::checkpoint_to_object_store`
  copy no WAL: they flush, then copy the tables. They flushed the column
  families one after another while commits went on, so with more than one
  family in the per-family layout (`unified_memtable = false`, the default)
  the copy held each family at a different moment. A commit to the family
  flushed first could be missing from the copy while a commit made after it,
  to a family flushed later, was there: a copy the source never looked like,
  for example an index entry whose row is absent. Each family on its own was
  always whole, a single-family database was not affected, and neither was the
  unified layout, whose one rotation seals every family together. The copy is
  now one instant of the source: every memtable is sealed inside one
  `commit_mu` critical section, the catalog is taken there, and the copy is
  that catalog plus the tables those memtables flush to, whatever the source
  writes, ingests or compacts while they are written. The commits in a copy
  are a prefix of commit order across all families. What it costs: commits
  wait while the memtables are sealed, one WAL segment close per family
  written since its last flush (one in all under the unified layout), and no
  longer than that — the flushes are not waited for under the lock. Measured
  on macOS, where every fsync is a full device flush: 30 to 50 ms per such
  family. Creating, dropping and clearing a family, and enabling a format
  capability, wait for the checkpoint's flushes (a capability enabled while
  they run would be used by a table of the copy whose catalog does not declare
  it). A fail-stopped database now refuses a checkpoint with `Poisoned`
  instead of copying a catalog without its unflushed memtables, and a
  checkpoint can no longer fail with a spurious `Corruption` when a manifest
  snapshot compaction ran while it read the catalog. Nothing on disk changes.
  See `docs/concurrency-and-safety.md` § Checkpoint cut; tests in
  `tests/checkpoint_cut.rs`.
- **A memtable rotation that could not open its next WAL segment went on
  without a log.** When the open failed (a full disk, no file descriptors
  left) the error was dropped and the rotation completed with no WAL behind
  the new memtable. Under the unified layout (`unified_memtable = true`) every
  commit after that skipped the log and was acknowledged all the same, and
  nothing was fail-stopped: those writes were in no log, and a crash before
  their memtable was flushed lost them. In the per-family layout every later write to that family failed with
  `ReadOnly("wal unavailable")` until the database was reopened. A rotation
  that cannot open its segment now does not happen: the memtable and its WAL
  stay as they are and the database fail-stops, as it does for a failed WAL
  write or fsync. `flush_memtable`, a checkpoint and `close` return the error;
  the commit whose size asked for the rotation stays acknowledged (it is
  durable in the segment it was written to) and the next one is refused with
  `Poisoned`. Reopen to recover; nothing acknowledged is lost. See
  `docs/concurrency-and-safety.md` § Rotation protocol; tests in
  `tests/wal_rotation_failure.rs`.
- **Dropping or clearing a column family, or detaching a part, made a running
  checkpoint or backup fail.** A copy pauses the deletion of obsolete tables
  so that every file its catalog names stays on disk while it is read.
  `drop_column_family` and `clear_column_family` removed the family's
  directory regardless, and `detach_part` renamed the part's files away, so a
  copy that had been cut with those tables in it failed with a missing file
  (before its `MANIFEST` was written: no partial copy was left). All three now
  go through the pause like a compaction does: the tables stay until the copy
  is done and are removed then, the copy holds the family or part as it was at
  the cut, and the drop, clear or detach does not wait. A detach now links the
  files into `detached/<partition>` and unlinks the old names instead of
  renaming them (a copy where a hard link cannot be made). A family dropped
  while a copy runs leaves its empty directory behind.
- **A transaction holding a merge operand could drop a range delete.** A
  transaction that buffers a merge operand orders its writes by per-key runs,
  and that ordering keyed a range delete by its start bound as if it were a
  point write to that key. Two range deletes with the same start in one
  transaction therefore collapsed into the later one:
  `delete_range(a, z); delete_range(a, c); merge(zz, op)` committed only
  `[a, c)`, and the keys of `[c, z)` stayed, in both WAL layouts. A
  transaction without a merge operand was never affected — its ordering had
  the exemption this one lacked. A range delete is now a record of its own in
  both (`Txn::merge_aware_write_order`). Nothing on disk changes. Found by the
  review of prepared range deletes, where the same order feeds the prepare
  frame and the span reservations.

- **A count or a length inside a verified frame could panic the reader.** A
  CRC proves that bytes are the ones written, not that they are sane, and
  four decoders sized an allocation from a field as it stood:
  - a WAL **control frame**'s record count (prepare, commit and abort frames):
    a count of `2^62` panicked with "capacity overflow" at open, and a smaller
    lie asked for gigabytes. A count the payload cannot hold is now
    `Corruption` (every record takes at least five bytes);
  - a WAL **frame length**, which is read ahead of the CRC: a torn tail
    claiming 4 GiB sized a 4 GiB buffer before the read came back short. The
    buffer now grows with the bytes that arrive;
  - an SSTable **index**'s entry count and the **block handles** its entries
    name (flat and B+tree): both are now checked against the block and the
    file they sit in when the table is opened, so a block read never sizes its
    buffer from an unchecked handle;
  - a **separated value**'s logical length: reserving it is now fallible
    (`Corruption` for a length no buffer can have, `Memory` when the allocator
    refuses), ahead of the reservation and of the decompressor that sizes its
    output from it.

  None of these is reachable from bytes ondaDB or wavesdb write; each needs a
  damaged or foreign file whose checksum still holds. The manifest, the edit
  log, the range fragment section and the wavesdb decoders already capped
  their counts. Nothing on disk changes. Found by the review of prepared
  range deletes.

- **A flush racing a prepare could unlink the generation holding it.**
  `Txn::prepare` appended and fsynced its frame, and only afterwards
  registered the prepare and pinned its WAL generation, holding no writer
  slot in between. A rotation that takes no commit lock (`DB::flush_memtable`
  does not) could seal that generation right after the fsync, and its flush
  could finish and unlink the files before the pin existed: the prepare
  returned `Ok`, held its reservation until the process ended, and was gone
  after a restart. A rotation that won the other way closed the handle first
  and the prepare failed with "wal closed". The window is a few instructions
  wide and needs a concurrent explicit flush. A prepare now holds a writer
  slot from before its append until its generation is pinned
  (`UnifiedStore::writer_slot`), as a commit decision already did for its
  frame and its records, so rotation waits for it. Nothing on disk changes.
  Found by the review of prepared range deletes.

- **A drop or clear could pass a prepare in flight.** `drop_column_family`
  and `clear_column_family` refuse a family an unresolved prepared
  transaction names, but looked under the registry mutex alone, while a
  prepare registers under the commit lock: a prepare registering just after
  the look left its reservation, and its commit still to come, for a family
  that was gone. A family then re-created under the same name takes the same
  derived id and would have received that commit. The same end state was
  reachable without a race, by preparing through a handle obtained before
  the drop. Now the drop or clear decides and marks the family retiring in
  one commit-lock critical section, and `Txn::prepare` refuses a writeset
  naming a dropped or cleared family with `NotFound`, under the same lock
  (lock order `cf_lifecycle_mu` → `commit_mu` → `manifest_mu`). The decision
  is also taken from the prepare's records rather than from the family-id
  list its frame carries, which no decoder checks against them; for a
  recovered prepare `list_prepared` reports the families its records name.
  Nothing on disk changes. Found by the review of prepared range deletes.

- **A hostile B+tree index could run the stack out at open.** The B+tree
  index (`use_btree`) is read by following stored offsets from node to node,
  and the walk recursed exactly as the bytes directed: a node naming itself
  or an ancestor never returned, a long chain of single-child nodes overflowed
  the stack, and a lattice of shared children was walked once per path. Each
  node of such a table is CRC-valid. The walk now holds the index to what a
  bottom-up tree is — a child lies wholly before its parent, at most 64
  levels, and the nodes walked are together no longer than the file — and
  refuses anything else as `Corruption`. No table ondaDB or wavesdb writes is
  affected. Nothing on disk changes. Found by the review of prepared range
  deletes.

- **A malformed commit decision reached arithmetic, or installed a
  transaction beside its own block.** Two things recovery took on trust from
  a prepared transaction's commit decision, a frame whose CRC says only that
  its bytes are the ones written:
  - its block, `commit_seq + count - 1`: one that overflows a `u64` panicked a
    debug build and wrapped in a release build, moving the watermark to a
    small number. It is now `Corruption` at decode, the writer refuses to
    produce it, and every later use forms the sum through one checked
    function (`wal::decision_block_end`);
  - its count against the prepare it resolves: the count moved the watermark
    while the prepare's record count decided how many sequences the install
    took, and nothing compared them. A count of zero over a prepare of two
    records installed both and reserved neither, so the next two commits were
    handed sequences already in the memtable. A commit decision whose count
    is not its prepare's record count is now `Corruption` at the open, as
    wavesdb has it, and nothing is installed.

  The read-only wavesdb decoder formed `commit_seq + 1` for a commit at the
  last sequence; it no longer does. Neither engine writes any of these.
  Nothing on disk changes. Found by the review of prepared range deletes.

- **A compaction could bring back a version an ingestion had replaced or
  deleted.** An ingestion carries the sequence reserved when it *starts* and
  lands at the top of L0 when it *finishes*, so its table can sit above
  writes committed while it loaded and below a memtable holding writes from
  before it. Reads compare sequences and were right. A compaction to the
  bottom level was not: it dropped a tombstone, a single-delete or an expired value, folded
  merge operands onto no base, let the compaction filter remove a value, or
  dropped a range delete, each on the assumption that nothing older than
  that version existed outside its inputs. Three ways it went wrong: an
  ingested tombstone (or expired value) was dropped while the memtable above
  it still held the key's older version, which came back; a delete, range
  delete or merge operand committed during the load was dropped or folded
  before the ingested value it hid or stacked on had arrived, so the ingested
  value read through it; and, after the load, the same with the ingested
  table sitting above the table those writes flushed to. Durable once
  compacted, and it survived a reopen. Now an ingestion pins the retention
  floor below its sequence while it loads, and each of those compaction
  decisions first asks the sources above its inputs — memtables, L0 tables
  that are not inputs, the levels between — whether they hold an older
  version of the key, and keeps the version if one does
  (`docs/concurrency-and-safety.md` § Versions above a compaction's inputs).
  One function makes that decision for every kind of removal
  (`FrozenJob::may_remove`, AGENTS.md invariant 12). A deferred removal is
  made by the next compaction that has the older version among its inputs.
  Cost: every memtable and every table a flush or ingestion of this process
  wrote carries a sequence lower bound that skips the question, so an
  ordinary job asks nothing; a table loaded at open, attached or rewritten
  by a compaction costs a bloom probe per removed version (measured worst
  case after a reopen: about 35 ns per dropped tombstone, a bottom job of
  200,000 of them 14% slower on the mean). Nothing on disk changes; a
  version an older release dropped this way is not brought back.
  Found in CI as an intermittent mismatch in the randomized read oracle
  (`point_read_early_exit_matches_exhaustive`): `multi_get` answered
  `NotFound` for a key an ingestion had deleted, a background compaction
  then dropped the tombstone, and the `get` right after it read the
  memtable's older merge operand. Tests in `tests/ingest_resurrection.rs`.

## 0.20.1 — 2026-12-04

A fix release, four fixes. Upgrade if you run more than one flush worker, which
is the default: 0.20.0 and earlier can bring a deleted key back. The other
three were found while the release was prepared: two by the first CI runs on
Linux, one while managed sequence mode was written. Nothing on disk changes,
and 0.20.0 and 0.20.1 open each other's directories.

### Documentation

- **Stale plans corrected.** `docs/plans/README.md` and `implementation-plan.md`
  are marked historical (3.2/3.3 shipped in 0.9.0; "readable forever" was
  superseded by format epoch 1) and point at the consolidated roadmap in
  `yolodb-format`; plan C's status reflects parity, P9 (O_DIRECT) is recorded
  as not implemented, and `PLAN-perf-gaps.md` task 6 records its revert.
- **`UPGRADE.md`**: moving from 0.9.x or 0.10.x to 0.20.x — the one-time format
  upgrade, API changes, one-way capabilities (`CAP_WAL_FLOOR`), rollback and
  wavesdb interoperability.

### Fixes

- **A compaction could run on tables another compaction had already
  retired.** A job chose its input tables first and took its range lock
  second, and never looked again. Two pickers on one family (two compaction
  workers, or `DB::compact`'s triggered rounds beside a background worker)
  could choose the same L0 window; when the first finished and released the
  lock before the second asked for it, the second held a job over tables no
  longer in the catalog. It then failed with `NotFound` on an unlinked file
  (how it was found: `DB::compact` on Linux CI), or, with the files still
  open, merged them again and installed the result beside the first job's
  output, leaving two overlapping tables in a level that must be disjoint.
  The same window let a job push down past a table that had just arrived in
  its target level. A job now checks its inputs and its target overlap
  under the lock and is dropped when either moved
  (`compaction::lock_job`).
- **A fixed snapshot could miss its own thread's last commit.** `begin` at
  `RepeatableRead`, `Snapshot` or `Serializable` waits for publication to reach
  the calling thread's last commit before it pins, but gave up after one
  second. A commit on another thread that was stalled on a flush for longer
  (it holds its reserved sequences through the stall) made the wait expire,
  and the snapshot was pinned below the caller's own write: a scan right after
  `Ingestion::finish` came up short, and a serial rewriter could conflict with
  itself. The same wait guards the snapshot refresh on a pessimistic lock
  grant. The bound is now 30 seconds, an expiry is logged, and the wait sleeps
  instead of spinning once it has lasted 2 ms
  (`docs/concurrency-and-safety.md` § The own-floor wait). Found by the first
  CI runs on Linux.
- **An expired value could hand its key back to the version it replaced.**
  Compaction drops an expired value at the bottom level. It did so even when
  the value was newer than the oldest live snapshot, while keeping the older
  version under it for that snapshot — so once the expired one was gone, the
  key read as the older value again, for every reader and after a reopen. It
  needed a snapshot held across a bottom-level compaction of a key rewritten
  with a TTL. The drop is now limited to versions at or below the retention
  floor, where the versions under it go with it. Nothing on disk changes.
- **A deleted key could come back.** Flush workers published their tables in
  the order they finished writing, not the order the memtables were sealed. A
  newer table holding a delete could be published first and compacted to the
  bottom level, which drops the tombstone; the older table holding the put then
  landed in L0 above it, and the key was readable again, also after a reopen.
  Any database running more than one flush worker (the default is four) could
  hit it, in both layouts, when a compaction ran between two flushes finishing
  out of order. Flushes still write in parallel but now publish in seal order
  (`docs/concurrency-and-safety.md` § Flush publication order). Nothing on disk
  changes. wavesdb had the same bug and fixed it in its 0.21.0.
- **Retired tables on named and S3 tiers are deleted where they live.**
  Compaction inputs, FIFO evictions and the tables of a dropped or cleared
  family were deleted at their default-tier path, which missed any table on a
  named tier: a local tier kept the files and an S3 tier kept the objects, for
  good. Every such removal now goes through `DbInner::retire_table_files`,
  which deletes on the table's own tier through its `Storage` and never on a
  shared tier (a sharer may have mounted the objects).
- **The startup orphan sweep covers S3.** `sweep_move_orphans` walked tier
  directories with `std::fs`, so the residue of a tier move that crashed on an
  S3 tier was never collected. It now lists and deletes through each tier's
  backend, skipping shared tiers and read-only backends. A crash between a
  compaction's catalog edit and its input delete still strands the inputs on a
  named tier (unknown ids there are left alone); see `docs/parts-and-tiers.md`.

## 0.20.0 — yoloDB parity with wavesdb 0.20.0

The parity release: ondaDB 0.20.0 and wavesdb 0.20.0 write yoloDB format
epoch 1 as specified, open each other's directories read-write, and agree on
every cell of the yolodb-format cross-engine harness, handoffs between the
two included. It adds the unified WAL's replay floor, which a database with
prepared transactions takes at its next read-write open; a binary older than
this release refuses such a database as `UnsupportedFormat`.

### Format

- **The unified WAL's replay floor, `CAP_WAL_FLOOR` (bit 11).** The catalog
  records the lowest unified WAL generation whose data records replay
  (manifest db section `0x10`, edit op 14 `SetWalFloor`), raised by every
  unified flush in the same edit as its tables. Below it, a reopen reads only
  prepares and decisions. `CAP_TXN_DECISIONS` implies the bit; a database that
  took `CAP_TXN_DECISIONS` before this release takes it at its next read-write
  open, and until then replays as before, logging a warning when it recovers a
  prepare from an older generation. A binary without the bit refuses such a
  database as `UnsupportedFormat`. wavesdb's native schema-2 op 19 is read
  too. Spec: yolodb-format `epoch1.md` § Replay floor.

### Fixes

- **A generation kept by a prepare no longer brings back deleted data.** A
  unified WAL generation that an undecided prepare keeps past its flush was
  replayed whole on every open. Where compaction had since dropped a put
  together with the tombstone above it (whose generation was unlinked), the
  put came back; a merge chain came back the same way, and a committed prepare
  whose decision sat in such a generation was installed again. The replay
  floor above ends it.
- **A prepared commit's decision and its records share a generation.** The
  decision was appended and synced under one writer slot and the records
  inserted under another, so a rotation could fall between them. Harmless
  before the replay floor; with it, a crash after the older generation's flush
  would have lost the commit. Both steps now hold one slot.
- **An open never appends below the replay floor.** A checkpoint or backup
  copies the catalog, floor included, but no WAL segment, and an open numbered
  its new generation from the segments alone — from 0, below the floor — so a
  crash before the copy's first flush dropped its writes at replay. An open
  now appends at `max(newest segment + 1, floor)`. The test lever that stops
  `commit_prepared` after the decision now poisons the database, as the crash
  it models would end it.
- **A flushed merge operand no longer counts twice after a reopen.** A
  unified WAL generation that an undecided prepare pins is replayed whole on
  every open, including records an earlier flush already wrote to a table.
  For a put that is the same version twice, but a merge operand was folded in
  once per copy: `base|x` read back as `base|x|x`, and the next flush and
  compaction made it permanent. Point reads, iterators and compaction now
  count one version per sequence. The same applies to a wavesdb directory read
  read-only, whose retained WAL holds a committed prepare that is also in a
  table. Found by the yolodb-format harness's new `prepared` scenario.
- **A replayed operand no longer takes its own folded copy as its base.**
  When compaction had folded the chain before the reopen, the table holds the
  version as a put (`base|x` at `x`'s sequence) while the replay puts the
  operand `x` back in the memtable. Iterators skipped a second copy only when
  it was an operand too, so a forward scan took the put as the base and read
  `base|x|x`, while a point read and a reverse scan read `base|x`. Every later
  copy of a sequence is now skipped whatever its kind; the newest source's copy
  counts, as on the point-read path.
- **`close` on a read-only handle no longer refuses with `Busy`** while
  prepared transactions are unresolved. Such a handle cannot resolve them
  (`commit_prepared` is `ReadOnly` there), so the refusal could never be acted
  on; the prepares stay on disk for the next writer, as before.
- **`flush_memtable` flushes under the unified layout.** It rotated only the
  family's own memtable, which that layout leaves empty, and returned having
  flushed nothing. It now seals the shared memtable and waits for its flush,
  so every family with pending writes gets its table.

## 0.10.2

### Custom comparators can be registered

- **`Options::comparators` registers custom comparators by name**, as
  `Options::merge_fns` does for merge operators. Before, a family could only
  name one of the six built-ins: `create_column_family` refused any other
  name, so `FnComparator` could not be attached to a family at all. A family
  now records its comparator's name; creating or opening one whose name is
  neither a built-in nor registered is `InvalidArgs`, and a registry with an
  empty name, a built-in's name or a duplicate is refused at open. This closes
  yolodb-format divergence T1 for ondaDB (wavesdb has the same registry since
  0.8.11).
- **A refused open writes nothing.** Every comparator, merge-operator and
  derived-partitioner name in the catalog is now resolved before the open
  creates anything. Under the unified layout a refused open used to leave an
  empty new WAL generation behind (harmless, but a write by an open that
  failed).

### Licensing

- **`Cargo.toml` no longer declares `MPL-2.0`**, which was a leftover from the
  initial scaffolding and was never shipped with a licence text. The crate is
  proprietary: `license-file = "LICENSE"`, which reads "Proprietary, ask
  Yannick for a licence."

### Documentation

- **The canonical format spec and registry now live in `yolodb-format`**
  (`spec/epoch1.md`, `spec/registry.md`). `docs/formats.md` and
  `docs/format-registry.md` are now ondaDB's mirrors, and a new number is
  assigned there first.
- **Plan C records the parity release.** Once step 2d is done, ondaDB and
  wavesdb both release 0.20.0 and share the minor version from then on;
  until then neither releases 0.20.0 or above.

## 0.10.1

### Transactions: read-your-own-writes no longer scans the whole buffer

- **`Txn::get` / `get_into` / `multi_get` and the merge-chain fold are indexed.**
  Every point read of a transaction's own writes scanned its entire buffer
  (and every read also walked all buffered writes looking for range deletes),
  so writing N keys and reading them back was O(N²). A transaction whose
  buffer holds ≥ 32 writes now builds, on its first point read, a hash index
  of its point writes (`xxh3(cf, key bytes)` → newest write, plus a per-write
  link to the previous write with the same hash, which the merge chain walks
  newest first). Appends keep it current, a savepoint rollback unwinds exactly
  the discarded writes, and commit/rollback/reset/prepare drop it. Buffered
  range deletes are tracked in their own position list, so a point read checks
  only the spans. Keys still match by **byte equality**, as the buffer always
  did (also under a non-bytewise comparator); spans still use the comparator.
  Measured (`tests/txn_index_bench.rs`, release + `unsafe-fastpath`, median of
  5): 10k writes then 10k `get`s 138.6 ms → 0.37 ms; 50k: 3533 ms → 4.8 ms;
  50k merge operands read back 6342 ms → 7.2 ms. Transactions of 1-8 writes
  are unchanged (they never build the index).
- **Fix: a buffered range delete read back as a value on a merge family.** The
  buffered-chain scan matched a range delete whose *start* bound equalled the
  key and returned its *end* bound as the key's value (`delete_range(a, z)`
  then `get(a)` → `"z"`). It now skips range deletes; coverage is decided by
  the span check, as on every other family.

### A transaction iterator's overlay is bounded to the iterator's range

- **Perf: `Txn::new_iterator_bounded` copies only the buffered writes its
  bounds can reach** (port of wavesdb f5a5dc4). The overlay used to receive
  every buffered write and range delete of the family, so each scan inside a
  transaction of N writes paid N memtable inserts. Point writes outside
  `[lower, upper]` and range deletes that cannot cover a key inside it are now
  skipped, under the family's comparator, on both the plain and the
  merge-operator paths; a merged key inside the bounds keeps its whole chain.
  An unbounded iterator copies everything, as before. The pass over the buffer
  is still O(buffer) — it is in write order with no key-ordered index — but an
  unreachable write now costs a comparison, not an insert. The merge path also
  builds its chains in one pass instead of one buffer scan per merged key.
  Measured (`tests/txn_overlay_bench.rs`, release + `unsafe-fastpath`, median
  of 5): 10,000 puts each followed by a one-key bounded scan 5.59 s -> 0.27 s;
  1,000 of them 54 ms -> 9.9 ms; iterator creation over a 100,000-write buffer
  15.8 ms -> 0.52 ms; the merge-family variant, 3,000 operands, 46.9 s ->
  0.041 s.
- **Fix (`unsafe-fastpath`): a key written more than once in a transaction
  scanned backward as its first write.** Every overlay entry shares the read
  sequence, and the arena memtable keeps an equal `(key, seq)` as a second node
  instead of replacing the first, so a backward scan could return a superseded
  value or resurrect a key the transaction had since deleted. The overlay now
  holds one version per key — its last write.
- **Fix: a transaction's own range delete on a merge family.** The merge
  overlay replayed a buffered range delete as a point put of its end key at its
  start key, and `Txn::get` read it the same way through the buffered chain: a
  scan showed `start => end` and did not mask the span, and `get(start)`
  returned the end key (`delete_range(k33, k38)` read back as `k33 => "k38"`,
  with `k34`..`k37` still visible). Range deletes are now spans in the overlay
  and are never part of a key's buffered chain; regression test
  `own_range_delete_is_a_span_not_a_value` (both family kinds, both
  directions, bounded and unbounded).
- **Fix (debug builds): the SSTable writer's fragment-order assertion** used
  byte order instead of the family's comparator, so flushing two range deletes
  on a `reverse` family panicked the flush thread (and `flush_memtable` then
  waited forever). Release builds were unaffected.
- **Known, not fixed:** a transaction scan does not mask the committed version
  at exactly its read sequence (the newest write when it began) under its own
  range delete, while `Txn::get` does; see the ignored
  `own_span_masks_the_newest_committed_write` in `tests/txn_bounded_overlay.rs`.

### Fixed: dropping a column family while it rotates, flushes or compacts

`drop_column_family` and `clear_column_family` did not wait for, or fence off,
the family's background work (the bug wavesdb fixed in 63e084f). Reproduced
deterministically in `tests/drop_rotation.rs`, each outcome on the old code:

- a memtable rotation in flight created its next WAL after the drop — when the
  name was re-created, **in the new family's directory**, so a write through
  the stale handle succeeded and replayed into the new family on reopen;
- the dropped memtable's flush wrote its table into the new family's directory
  and appended an `AddTable` naming it: **the dropped data reappeared** in the
  re-created (or cleared) family after a crash;
- under the unified layout a flush slice of a family dropped mid-flush failed
  and **fail-stopped the whole database**;
- a compaction installing after the drop appended its edit after the `DropCF`,
  and the next open refused it (`RemoveTables: table N absent`): **the database
  no longer opened** after a crash.

Now a drop or clear marks the family retiring and waits for an in-flight
rotation or flush first; a retiring family is neither rotated nor flushed (its
memtable goes with it); every other table edit of a family is refused unless the
issuing handle is still the registered one (`DbInner::catalog_txn_for`), and the
drop's table list is read under `manifest_mu`. `flush_memtable` through a
dropped family's handle now returns `NotFound`. See
`docs/concurrency-and-safety.md`, "Drop / clear against rotation, flush and
table edits".

### Comparators: `Equal` means byte-identical; `int64` is a total order

- **`case_insensitive` breaks ties on the raw bytes.** Keys that differ only
  in letter case used to compare `Equal`. Point reads match keys by their bytes
  (bloom filter, memtable, table and transaction-buffer lookups), while scans
  group keys by the comparator, so the two disagreed: `get("K10")` missed a
  stored `k10`, a later `put("K10")` was invisible to `get("k10")`, and a scan
  showed one entry. Case variants are now distinct, adjacent keys
  (`"K10" < "k10"`), and `get` and scans agree. The ordering otherwise is
  unchanged.
- **`int64` was not transitive once key lengths mixed.** It compared two 8-byte
  keys as signed integers and every other pair byte-wise, so `1 < "z" < -1 < 1`.
  A table holding such keys could be misordered, and `get` missed keys a scan
  still showed. Negative 8-byte keys now sort just below the 8-byte zero key,
  and every other pair keeps its byte-wise order. A family whose keys are all
  8 bytes, or that holds no negative 8-byte key, orders exactly as before.
- **The `Comparator` contract now says it:** a comparator may return `Equal`
  only for byte-identical keys, and must be a total order. Every built-in is
  checked exhaustively for antisymmetry, transitivity and byte identity.
  `tests/comparator_semantics.rs` checks that `get` agrees with a scan for
  every built-in, in both layouts, before and after a flush.
- **Compatibility:** no byte format changes, and the comparator names are
  unchanged. Only data that was already misordered can be affected:
  - a `case_insensitive` family holding two spellings of one key;
  - an `int64` family mixing negative 8-byte keys with keys of other lengths.

  Rewrite such a family (scan it into a fresh family) to be certain.

## 0.10.0 — Breaking: yoloDB format epoch 1

**ondaDB moves onto yoloDB format epoch 1**, the on-disk format family ondaDB
and wavesdb converge on (plan C step 1). Every persisted identifier changes,
so a directory written by this release is not readable by 0.9.x. **A 0.9.x
database is upgraded automatically on open**: rebuilt in a sibling directory,
verified entry by entry against the source, then swapped into place by a
journaled rename, with the 0.9 directory kept as a backup
(`Options::format_upgrade` = `Auto` by default; `Forbid` refuses and
`ReadOnlyLegacy` opens it read-only as it is; `yolodb upgrade <path>` does the
same offline). Any failure before the swap leaves the 0.9.x directory
untouched. The crate is still
`ondadb`; only the format changed. See `docs/formats.md` and the registry in
`docs/format-registry.md`.

**Measured** (interleaved `onda_bench` A/B against 0.9.1, `unsafe-fastpath`,
8 threads, 4M ops, 6 rounds, fresh database per run, same-round median
ratios): put 0.97 (0.94–1.00 in every round — a consistent ~3%; not yet
profiled — CRC32-C on small WAL frames and the WAL segment-header fsync are
the suspects),
cold get 1.06 (1.02–1.09, point reads stopping early by table `max_seq`),
forward scan 0.96 and backward scan 0.98 (within this machine's noise).

### Breaking: the format epoch

- **CRC32-C everywhere.** `encoding::checksum` now computes CRC32-C (the `crc32c`
  crate: hardware CRC on aarch64 and x86-64). 0.9 documented CRC32-C but computed
  CRC-32/IEEE; every artifact's checksum changes.
- **SSTable footer** — 96 bytes, magic `YOLOST01`, `format_version` 1, a CRC32-C
  over the footer (0.9's was unchecksummed), a table **capability word**, and the
  aux-block handle inside the footer. Footer flags are only `0x01` bloom and
  `0x02` btree: restart trailers are on **every** data block
  (`WriterOptions::restart_interval = 0` is refused), vlog frames have one
  format, and extended/prefix-delta/range meaning moved into the capability word.
- **Value logs** start with a 32-byte `YOLODBVL` header; frame offsets are
  absolute (the first frame is at 32).
- **Codec ids**: LZ4 (and `Lz4Fast`) is stored as **6** — the same raw LZ4 block
  bytes 0.9 stored as 2. Ids **2 and 4 are burned** (0.9 LZ4 / wavesdb zstd) and
  refused as `UnsupportedFormat`; 7 (zstd-dict) and 8 (brotli) are reserved.
  `Compression::from_u8` is replaced by `Compression::codec_id` /
  `Compression::from_codec_id`.
- **Bloom blocks**: the hash id leads (`1 | m | k | words`); only xxh3 filters
  exist in epoch 1.
- **MANIFEST** — magic `YOLODBMF`, version 1, the capability word as a fixed
  `u64` header field, and every optional field (WAL layout, nonce, edit cursor,
  partition/tier/object/max-entry-time, age stamps, range summaries) as a
  **flagged section** under a strict mask, replacing the positional tails and
  `ONDA*` tagged tails. A new per-CF **unified id** section (`CfManifest::unified_id`)
  is stored only when the id diverges from FNV-1a-64 of the name.
- **MANIFEST-EDITS** — a 32-byte `YOLODBED` header; record framing unchanged
  (under CRC32-C).
- **WAL segments** — every stripe file starts with a 32-byte `YOLODBWL` header
  (version, layout, generation), written and fsynced before the first frame.
  Replay refuses a segment without one as `UnsupportedFormat` at byte 0; a
  zero-length file or a torn header is an empty segment. `Wal::open` and
  `Wal::replay` take a `wal::SegmentId`.
- **CF config blob** — a `YOLODBCF` TLV (`tag | len | value`, ascending tags,
  defaults elided, durations in **nanoseconds**). Unknown tags are **preserved**
  on a decode→encode round trip (`ColumnFamilyConfig::unknown_config_tags`).
  Decoding is strict: `ColumnFamilyConfig::decode` now returns `Result`.
- **Unified CF ids** use the correct FNV-1a-64 offset basis
  (`14695981039346656037`, as wavesdb); 0.9 dropped a digit.
- Error taxonomy, everywhere: malformed bytes are `Corruption`; an unknown
  version, flag, capability bit, codec, kind or config enum value is
  `UnsupportedFormat`.

### Reading 0.9.x databases

- The 0.9 decoders are frozen, decode-only, in `ondadb::legacy_onda`, behind the
  new **default-on** cargo feature `legacy-onda`. `legacy_onda::open_read_only`
  opens a 0.9 directory read-only through the engine — tables, WAL tails
  (per-CF or unified), merge operands, range tombstones and the edit log — which
  is the source side of the planned automatic upgrade. Without the feature a 0.9
  directory is a hard `UnsupportedFormat` refusal.

### Clear under the unified layout (plan C F5′)

- `clear_column_family` now works under the unified WAL layout (it was refused).
  The cleared family takes a fresh unified id, persisted in the same catalog
  edit by the new `SetCFUnifiedId` op (edit-log op code 13; a binary without it
  refuses such a log as `Corruption`), so the old id's entries in the shared
  memtable and WAL belong to no family and are discarded by the unified flush,
  including after a crash. Refused with `Busy` while a prepared transaction
  names the family. Rename stays a non-goal.
- Fixes a latent resurrection: dropping a family and re-creating the same name
  before a unified flush used to hand the new family the old one's unflushed
  entries (same derived id). A new family now takes a fresh id whenever the
  derived one still owns entries.

### Automatic upgrade of 0.9.x databases (plan C §1.3)

- `DB::open` on a 0.9 directory **upgrades it to epoch 1** by default:
  `Options::format_upgrade` = `FormatUpgrade::Auto` (default) | `Forbid`
  (`UnsupportedFormat`, nothing written) | `ReadOnlyLegacy` (read it as it is).
  A read-only open never upgrades. `Options::format_upgrade_verify`
  (`Scan` default | `Counts`) and `Options::format_upgrade_keep_backup`
  (default `true`) tune it; `DB::last_format_upgrade()` returns an
  `UpgradeReport` (bytes, duration, backup path, counts).
- The rebuild runs beside the database (`.<name>.yolo-upgrade-<nonce>/`) under
  the source's exclusive `LOCK`, transcodes every table one-for-one (same id,
  level, partition and age stamps; raw entries incl. tombstones, single
  deletes, merge operands, TTLs and range fragments), writes the replayed WAL
  tail as L0 tables, writes the epoch-1 `MANIFEST` last, verifies the result
  against the source, and swaps it in with two renames under a durable
  `YOLODBUJ` journal. A crash at any step is completed or rolled back by the
  next open; any failure before the swap leaves the 0.9 directory
  byte-identical. The old directory stays as `.<name>.pre-yolo-<nonce>/`.
- Refused with the new `OndaError::FormatUpgradeUnsupported`: tables on a
  named tier or object store, and unresolved prepared transactions. Too little
  free space is `Io(StorageFull)` before anything is written.
- Also refused, before anything is written: a database directory that is a
  **mount point** or a **symlink**. The swap renames the directory within its
  parent: Linux refuses to rename a mount point, macOS renames it with the
  volume still attached (so the rebuilt database, staged on the parent's
  filesystem, would replace it *off the volume*), and a symlink would be moved
  instead of its target. A container that mounts its volume *at* the database
  path must move the database into a subdirectory first (marekvs 0.3.5 does
  this on start: `<data_dir>/db`).
- New binary **`yolodb upgrade <path> [--verify scan|counts] [--no-backup]`**
  runs the same protocol offline with progress output; it needs none of the
  application's merge operators (operands are copied, never folded).
- `ondadb::upgrade::{upgrade, upgrade_observed, open_observed}`,
  `UpgradeObserver` / `UpgradePhase` (the crash matrix's fault hook),
  `manifest::is_onda09_dir`. New dependency on unix: `rustix` (`fs`, for
  `statvfs`; already in the tree via `tempfile`).

### Other

- `docs/format-registry.md` is now the yoloDB registry; `src/format.rs` pins every
  epoch-1 number with a `const` assertion and a golden test, and
  `tests/fixtures/epoch1/` is the frozen corpus. The 0.9 corpus moved to
  `tests/fixtures/legacy-onda/`, with three whole 0.9.1 database directories.
- The unified WAL rotation opens its next segment before draining writers, as
  the per-CF rotation already did, so the segment-header fsync does not extend
  the write gate.

### Fixed

- **Snapshot pins are atomic everywhere.** Transaction `begin`/`reset` read
  the published watermark and registered it as a snapshot in two steps; a
  compaction choosing its GC floor in between could collect the version the
  new snapshot was entitled to, so the key read as missing. Every pin now goes through
  `acquire_visible_snapshot`, which reads the watermark under the snapshot
  lock. Read-committed transaction iterators and tailing-iterator segments had
  the same window between reading their floor and pinning their sources, and
  now hold a transient pin while they build.
- **Pessimistic `Serializable` grant refresh** validated the read set first
  and read the new watermark after, so a write to a read-set key landing in
  between was adopted into the snapshot unvalidated and the transaction
  committed a stale read. The candidate snapshot is now pinned before the
  validation.
- **Fix: an open iterator no longer fails when compaction unlinks its
  tables.** Buffered reads re-opened a table by path on every uncached block,
  so an iterator created before a compaction hit `NotFound` on the first
  uncached block after the compaction retired its inputs — breaking the
  documented "open iterators pin the pre-compaction files" contract (mmap
  builds were affected only for vlog values). `Reader::pin_files` now holds
  the descriptors of a retired or cache-evicted reader that a caller still
  holds. Previously masked in practice by compaction admitting every input
  block into the block cache.

### Ported from wavesdb (plan C step 1, §1.4)

#### Observability (wavesdb `DeletionsPaused`/`DeletionsQueued`, `ReadStats`, F13)

- `DbStats::deletions_paused` (nesting depth of the obsolete-file deletion
  pause; wavesdb reports a flag) and `DbStats::deletions_queued` (files held
  behind it) make a checkpoint or backup's hold on space reclamation visible.
- **Read profiling**: `DB::enable_read_profiling(bool)` / `read_stats()` /
  `read_profiling_enabled()`. `ReadStats` counts profiled point reads,
  `multi_get` calls and keys, and iterator positioning calls, and carries the
  summed read-path mechanism counters as a `PerfContext` (bloom checks and
  negatives, memtable/table probes, block-cache hits, block fetches, bytes,
  vlog reads) — the same counters, gathered by running each profiled operation
  in a private perf scope rather than by a second set of bumps. A caller's own
  `PerfContext` scope still sees everything. Off, a point read or batch pays
  one relaxed atomic load; an iterator decides at construction.

#### Wide-column entities (wavesdb `entity.go`, F11)

- `DB::put_entity` / `get_entity` / `get_columns` and the same three on `Txn`
  store a set of named byte columns under one key as one ordinary value — the
  wavesdb entity frame v1 (`WVE1`), reproduced byte for byte (golden frames in
  `tests/entity.rs` come from wavesdb's own encoder). `ondadb::entity` has the
  codec (`encode_entity`, `decode_entity`, `decode_entity_into`,
  `sort_columns`) and the limits. No engine or on-disk change; the frame is
  registered in `docs/format-registry.md` as a value-level format.
- New error variant `OndaError::NotEntity` (code -18) for a value that is not
  an entity frame. `get_columns` is an ondaDB convenience (wavesdb has none):
  a projection that still reads and verifies the whole frame.

#### Object-store checkpoints (wavesdb `CheckpointToObjectStore`)

- `DB::checkpoint_to_object_store(store, prefix, &ObjectCheckpointOptions)`
  uploads `<prefix>/cf-<name>/<id>.{klog,vlog}` then `<prefix>/MANIFEST`
  last (the commit marker); incremental via `parent`; `receipts` gives
  create-if-absent publication with per-object size + SHA-256 receipts.
  Returns an `ObjectCheckpoint { global_seq, next_file_id, tables,
  receipts }`. A read-only source is accepted (its WAL-only data is written
  as L0 tables in a scratch dir, per 0.9.1's snapshot rule).
- `restore_from_object_store(store, prefix, dir)` — MANIFEST fetched first,
  written last; `NotFound` when the prefix holds no checkpoint.
- `open_remote_checkpoint(store, prefix, opts)` — lazy, read-only mount:
  one MANIFEST GET, then range GETs; sizes seeded from the MANIFEST.
- Internal: `snapshot_to` is split into `plan_snapshot` + placement, so local
  and object checkpoints copy the identical file set. No on-disk format
  change: the MANIFEST bytes are the ones a local checkpoint writes.

#### Demote a part to the default tier (wavesdb `4fa392c`)

- `DB::move_part_to_default_tier(cf, partition)`; `move_part_to_tier` and
  `move_part_to_tier_observed` accept the reserved name `"ssd"` for the
  same thing (it was an "unknown tier" error before). Same crash-safe
  protocol as a move onto a tier; sources are now read through their own
  tier's `Storage`, so a part on S3 comes back via range GETs and its S3
  objects are deleted through the tier's backend, still behind
  `pause_deletions`. The policy mover does not demote (an `"ssd"` rule still
  only stops moves).
- `tests/s3_tier.rs`: prefixes are now unique per test (pid + counter), so
  parallel S3 tests no longer collide on macOS's microsecond clock.

#### Incremental-backup diff (wavesdb `SSTablesSince`)

- `DB::live_sstables()`, `DB::sstables_since(seq)` and
  `DB::sstables_diff(&prior)` (new module `checkpoint`, types
  `CheckpointTable`, `TableSetDiff`). `sstables_since` is wavesdb's
  `max_seq > seq` filter; it cannot see a compaction that rewrites only old
  data, so `sstables_diff` — by `(cf, id)` identity, reporting `added` and
  `removed` — is the one an incremental backup should use.

#### S3 parity with wavesdb v0.8.2–v0.8.6 (feature `s3`)

- `S3Config` gains `session_token`, `anonymous`, `profile` and `read_only`,
  and derives `Default`. Credential precedence: explicit keys (+ token) >
  anonymous > named profile (no fallback) > default chain (env → shared file
  → web-identity STS → instance metadata, resolved lazily).
  `S3Config::credential_source()` and `S3CredentialSource` expose the choice.
  **Source-compatibility note:** a struct literal of `S3Config` must now end
  in `..S3Config::default()`.
- `read_only` refuses writes locally with `OndaError::ReadOnly`; no bucket
  probe or create happens in any mode.
- Uploads send `x-amz-checksum-sha256` and check the store's echo.
- `Storage` gains default-implemented `put_object` (returns an `ObjectInfo`
  receipt), `create_if_absent` (`CreateOutcome`), `list_prefixes`
  (`PrefixPage`, paginated child-prefix listing) and `is_read_only`;
  `LocalStorage` and `S3Storage` implement them. A 404 now surfaces as
  `io::ErrorKind::NotFound` (`storage::is_not_found`). `S3Metrics` gains
  `lists`.
- Fixed the `--features s3` test build (a stale 4-tuple destructure of
  `Reader::get`).

#### Added

- **Shared read resources** (wavesdb `ReadResources`, `23648c8`,
  `f6b3def`): `ReadResources::new(ReadResourceOptions { block_cache_bytes,
  max_open_files, max_open_readers, max_reader_bytes })` builds one block
  cache, file-handle cache and reader cache that any number of **read-only**
  opens lease through `Options::read_resources`, so N immutable databases
  share one budget instead of N. Cache keys are namespaced per lease
  (`Options::read_cache_namespace`, default the directory's canonical path),
  so identical table ids in different databases never alias. A writable open
  with resources is `InvalidArgs`; `close()` refuses new leases and the caches
  are emptied when the last leased database closes. `stats()` reports block
  hits/misses/evictions/entries/bytes, reader-cache stats, open files,
  leases and closing. `CacheStats` gains `evictions`.
- **`get_into`** caller-buffer point reads on `DB`, `Txn` and
  `SnapshotHandle`: the value is appended to a caller-owned `Vec<u8>` (its
  length is returned; a miss leaves the buffer unchanged), so a reused buffer
  makes a hit allocation-free for the value — from the memtable and from a
  cached table block alike. Same candidate pass as `get`, so results are
  identical (checked by the randomized read oracle).
- **Standalone read snapshots** (wavesdb `SnapshotHandle`): `DB::snapshot()`
  returns a refcounted `SnapshotHandle` that pins its sequence exactly as a
  `Snapshot` transaction does, so compaction retains every version it can
  see until the last clone drops. Read through `SnapshotHandle::{get,
  multi_get, new_iterator, new_iterator_bounded}` or `DB::get_at` /
  `DB::new_iterator_at`; a handle from another database is `InvalidArgs`.
  The pin is registered atomically with reading the watermark.
- **`Options::default_isolation`** (wavesdb `d789912`): the isolation level
  `DB::begin` and `DB::begin_pessimistic` use. Defaults to `Snapshot`, so
  nothing changes unless it is set; not persisted. `Txn::isolation()` reports
  a transaction's level. The per-family `default_isolation_level` stays
  reserved (a transaction spans families, so no family's setting could decide).

#### Compaction

- **`DB::compact_range(cf, lower, upper)`** (plan C F3, wavesdb
  `CompactRange`): manual compaction of the tables whose span reaches into
  `Bound`-style bounds, level by level to the bottom, through the ordinary job
  path (catalog transaction, retention, partition cuts), holding the family's
  range lock like `DB::compact`; returns when done. `ReadOnly` on a read-only
  handle. See `docs/compaction-and-write-pacing.md`.
- **`DB::purge()` / `DB::purge_column_family(cf)`** (plan C F4, wavesdb
  `Purge`/`PurgeColumnFamily`): flush, then `compact_range` over the whole
  family, so overwritten versions, tombstones and expired TTL entries not
  pinned by a snapshot are reclaimed and the data ends in the bottom level.

- **Tombstone-density trigger wired** (plan C P4). `ColumnFamilyConfig::
  tombstone_density_trigger` / `tombstone_density_min_entries`, declared but
  read by nothing until now, compact a table whose tombstone fraction reaches
  the trigger even when no size trigger fires: below capacity work, above
  periodic work, densest first, through the ordinary bounded job (a bottom
  table in place, once the oldest snapshot has passed it). Default `0.0`
  (off). Both are now **persisted** as config TLV tags 34 and 35 (registered
  in `docs/format-registry.md`); `validate` rejects a NaN or negative
  trigger. A delete-heavy flush now wakes the compaction worker. New
  `CfStats::tombstone_density_compactions`.
- The config-blob encoder now merges preserved unknown tags into tag order
  instead of appending them — required as soon as a known tag (34, 35) sits
  above a reserved one (33), or a blob carrying 33 would re-encode out of
  order and be refused by its own decoder.

#### Defaults

- **Graduated default codecs** (plan C P10, wavesdb's default):
  `ColumnFamilyConfig::compression_per_level` now defaults to
  `[None, Lz4, Zstd]` — L0 raw, L1 LZ4, L2 and deeper Zstd — instead of
  empty (uniform `compression`, `None`). **Source-behaviour note:** a config
  built as `ColumnFamilyConfig { compression: X, ..Default::default() }` no
  longer applies `X` everywhere, because a non-empty per-level list overrides
  `compression`; add `compression_per_level: Vec::new()` for a uniform codec.
  **Existing databases are unaffected:** config TLV tag 13 is now written
  whenever the list is non-empty (not elided as a default), and an absent tag
  13 decodes as the empty list — so a family created before this change keeps
  its uniform codec, and a new family records the graduated list explicitly.
  The 0.9 legacy decoder uses the same baseline. `onda_bench -compression X`
  still means uniform `X`; `-compression graduated` measures the default.
  Provisional numbers (`tests/codec_defaults_bench.rs`, 400k text-like
  136-byte values compacted to L2, `unsafe-fastpath` release, heavily loaded
  machine, 2 alternating runs): on-disk **65.6 MB → 21.0 MB (−68%)**, point
  reads of cold-in-cache blocks **~0.45M/s vs ~0.8–1.0M/s** (Zstd decompression
  per block miss), full scans within noise (11.3–13.0M vs 12.5–14.0M keys/s),
  load+compaction time within noise. To be re-measured on a quiet machine.

#### Performance

- **User-space WAL write buffer** (wavesdb `WALWriteBufferSize`, plan C P6):
  `Options::wal_write_buffer_size` (bytes, default `0` = off, not persisted)
  coalesces whole frames per WAL stripe — per-CF and unified — into one
  `write` when the buffer fills, on every sync-interval tick (a flush-only
  thread runs under `SyncMode::None` too), and before every fsync
  (`sync_wal`, prepare and decision frames), rotation and close. `SyncMode::Full`
  ignores it. **Durability trade:** an acknowledged commit still in the
  buffer is lost on a *process* crash (unbuffered `None` loses it only on
  power loss); batch atomicity and frame bytes are unchanged, and a crash
  tearing a buffered write replays a prefix of whole batches. A failed
  buffered write poisons the database. `Wal::open_buffered`,
  `Wal::flush_buffer` and `Wal::write_calls` are the WAL-level API;
  `onda_bench -wal_buffer <bytes>`. Provisional (loaded machine, 5 runs,
  1 thread, 1 put per commit, 200k ops, `SyncMode::None`): 8.6k–32k ops/s
  unbuffered vs 166k–387k ops/s with 256 KiB.
- **Local disk cache for remote tiers** (wavesdb `LocalCachePath`, `f28aecc`,
  plan C P8): `Options::local_cache_path` / `local_cache_max_bytes` (bytes,
  `0` = unbounded; not persisted). Every non-local tier (S3, custom, remote
  checkpoint mounts) reads its `.klog`/`.vlog` range reads through a bounded,
  LRU, on-disk cache below the block cache, so blocks evicted from memory and
  every read after a restart skip the range GET. Each entry file carries its
  key and a CRC32-C; a torn or corrupt entry is a miss that reads through and
  heals, never wrong bytes. Entries are namespaced by `read_cache_namespace`
  or by the directory plus its `LOCK` file's identity, so a re-created
  database never sees its predecessor's entries. New module `local_cache`
  (`DiskCache`, `CachedStorage`, `LocalCacheStats`), `DB::local_cache_stats`.
  Verified against MinIO (`tests/s3_tier.rs`,
  `local_disk_cache_serves_s3_blocks_across_restart`: zero range GETs on a
  warm restart with the block cache off).
- **Bloom auto-allocation** (wavesdb `BloomAutoAllocate`, plan C P7):
  `ColumnFamilyConfig::bloom_auto_allocate` (default `false`) sizes each new
  table's filter at `bloom_fpr × level_size_ratio^(level − bottom)`, floored
  at `config::BLOOM_AUTO_FLOOR` (1e-4, or `bloom_fpr` if lower) — the bottom
  level keeps `bloom_fpr`, upper levels get stronger filters. Persisted as
  **config TLV tag 33** (the slot epoch 1 reserved for it; `format::cf_config::tag::BLOOM_AUTO_ALLOCATE`,
  `MAX_KNOWN` is now 33; `RESERVED_BLOOM_AUTO_ALLOCATE` stays as an alias).
  Mutually exclusive with `bloom_fpr_per_level` (`validate` refuses both).
  New `ColumnFamilyConfig::bloom_fpr_in_shape(level, bottom, bottom_level)`,
  `config::bloom_auto_fpr`, `Reader::bloom_bits`. No capability bit: the
  filters are ordinary filters, and an epoch-1 binary without P7 keeps tag 33
  as a preserved-unknown tag and writes uniform filters. Opt-in for the reason
  `docs/performance.md` gives for per-level rates.
- **MultiGet bounded parallel block reads** (wavesdb
  `MaxConcurrentBlockReads`, plan C P5): `Options::max_concurrent_block_reads`
  (default 8; 0/1 = sequential; not persisted) bounds, database-wide, the
  data-block reads batched gets keep in flight on **slow tiers** (storage with
  `supports_mmap() == false`: S3, custom, `without_mmap`). A table plan with
  at least four cold slow-tier blocks fetches them on scoped threads, a window
  of `4 × bound` blocks at a time; local tables and warm blocks keep the
  sequential path unchanged, as does `get`. Answers are identical; errors
  stay per key (a failed block fails exactly its keys — wavesdb's contract).
  `PerfContext` gains `multiget_parallel_reads` and `multiget_io_waits`
  (worker counters merge into the caller's scope). Provisional: a 152-key cold
  batch against a 2 ms-per-read tier took 404 ms at bound 1 and 60 ms at 8
  (best of 5, loaded machine).
- **Point reads stop early by table `max_seq`** (wavesdb `5ef39df`). `get`
  and `multi_get` skip a candidate table whose `max_seq` is at or below the
  version already in hand (point hit, tombstone, or covering range delete),
  so a memtable hit reads no table and an L0 hit reads nothing older.
  Results are unchanged (randomized oracle against the exhaustive walk); a
  corrupt table older than the answer is no longer probed, so it no longer
  fails the read.
- **Background reads no longer admit into the block cache** (wavesdb
  `ac16c8a`). A read on a background thread — compaction and its span
  workers, the part mover, ingest validation, i.e. any `ioctrl::IoClass`
  other than `Foreground` — still looks blocks and vlog values up in the
  cache, but a hit does not refresh the entry's CLOCK bit, a miss is not
  inserted, and neither is counted in `hits`/`misses`. One large compaction
  therefore no longer cycles the cache and hands the hot set back cold
  (`tests/cache_admission.rs`: zero evictions and zero hot-set misses across a
  compaction of a family 17× the cache, against a flushed hot set with the old
  policy). `Options::admit_background_scan_blocks` (default `false`, not
  persisted) restores the old behaviour. `DbStats` gains
  `block_cache_evictions` and `block_cache_bytes`.

## 0.9.1

**Shared-bug corrective release.** Five defects that wavesdb fixed after
ondaDB's last audit of it (`1a052a4..v0.8.6`) were checked against ondaDB;
four were present and are fixed here, each with a regression test that failed
first. No on-disk byte and no public signature changes: a 0.9.1 database is a
0.9.0 database, and rolling back is a binary swap.

### Correctness and durability

- **Compaction no longer loses data on a read error.** An SSTable iterator
  that hit a bad block or I/O error looked exhausted, so compaction merged
  the rest of the job without that input's remaining entries, installed the
  short output and retired the inputs (a reproduction kept 813 of 2,000
  keys). The job now fails before any output is installed and the inputs
  stay. The same pattern is fixed in user scans, where `Iterator::err()`
  now reports a child's failure instead of the walk ending early, and in
  merge-chain point reads. (wavesdb `eacc833`)
- **A compaction size cut never splits one key's versions** across two
  output tables. A point read probes only the first matching table in a
  level, so a snapshot read of an older version in the second table
  returned `NotFound`. An output may now exceed `target_file_size` by one
  key's version chain. (wavesdb `fc32015`)
- **Checkpoint and backup of a read-only database keep WAL-only data.** A
  read-only open replays the WAL into memtables but runs no flush, so the
  copy silently lacked those records (a deleted key came back). The
  snapshot now writes the sealed memtables as the destination's newest L0
  tables, touching only the destination.
- **A range delete over a key a `Serializable` transaction read is a
  conflict.** Validation checked point versions only; it now also asks the
  span index. This is still point-read validation, not phantom protection.
  (wavesdb `3591223`)

### Scheduling

- Periodic (age) compaction takes at most four jobs per pass, then
  re-queues its family, so a whole database aging at once no longer holds a
  worker for its entire backlog. Capacity work is unaffected. (wavesdb
  `887f8ad`)

## 0.9.0

**The wavesdb roadmap, phases 0-3.** Sixteen features, in twenty commits, across
the runtime, the record-kind system, the on-disk formats and the transaction
layer. The theme is
extensibility with an escape hatch: everything that changes a stored byte is
gated behind a manifest capability bit, nothing is enabled by default, and an
upgraded database keeps writing 0.8.2 bytes until an operator asks otherwise.

### Breaking changes

- `wal::Record`, `wal::RecordRef`, `memtable::Entry`, `sst::Writer::add` and
  `PointResult` carry a single `kind: u64` where they carried
  `(tombstone: bool, single_delete: bool)`. The pair could express
  `single_delete && !tombstone`, a state no writer produces; the kind cannot.
  `Record::tombstone()` and `single_delete()` remain as accessors.
- `wal` replay callbacks take a `ReplayRecord` enum rather than a `Record`, so a
  kind this binary does not implement can never be replayed as a put.
- `flags::DELTA_SEQ` is removed and `0x08` is reserved-unknown. Entry flags,
  footer flags and manifest tags now **fail closed**: bytes naming a feature
  this binary lacks are the new `OndaError::UnsupportedFormat` (code `-16`),
  distinct from `Corruption`.

### Format capabilities (all opt-in, all one-way)

`DB::enable_format_capabilities` persists a capability bit before the first byte
using it exists. Seven bits are defined, pinned for wavesdb compatibility and
never reused: `CAP_EXTENDED_RECORDS`, `CAP_MERGE_OPERANDS`, `CAP_RANGE_DELETES`,
`CAP_PREFIX_DELTA`, `CAP_MANIFEST_EDITS`, `CAP_PERIODIC_AGE`,
`CAP_TXN_DECISIONS`. Record kinds are pinned the same way (1 put, 2 delete,
3 single-delete, 4 merge, 5 range delete, 6-15 reserved, 16-31 transaction
control, 32-63 reserved, above 63 never assigned).

A database that enables nothing is byte-identical to 0.8.2 and remains readable
by 0.8.2. That is what makes every feature below individually rollback-safe.

### Transactions

- **Merge operators (1.1).** `DB::merge(cf, key, operand)` and
  `Txn::merge(..)` append a merge operand with no read of the current value and
  no conflict window; the operand is folded against everything below it at read
  time by the family's registered `MergeOperator`. Measured against the
  equivalent Get+Put at equal durability: 1.15x uncontended, **3.02x
  contended**, with zero retries against 1,231-2,278. Compaction folds operand
  suffixes at or below the oldest snapshot (`Options::enable_merge_folding`, a
  rollout switch), which keeps read cost flat where an unfolded 160k-operand
  chain costs 8.8x. A family with no operator runs exactly the pre-1.1 code on
  the point-read path; its scans measure 1.05x, reported honestly and left
  unexplained rather than guessed at.
- **Range tombstones (1.2).** `DB::delete_range(cf, start, end)` records the
  deletion of a half-open comparator interval **once**, at a single sequence,
  instead of one tombstone per key. Honored on every read path, in flush
  fragmentation, in compaction retention and in conflict detection. A commit
  holding a span takes the database-wide commit lock at every isolation level,
  so its span check and its installation are atomic; range commits are meant to
  be rare and bulk.
- **Delete-only excise (1.2).** Retires a whole SSTable by catalog edit, without
  reading a byte of it, when durable fragments prove every key it holds is
  already deleted. Runs as a pre-pass in the compaction picker and as
  `DB::excise_covered(cf)`; reports through `CfStats::excised_tables` /
  `excised_bytes`.
- **Prepared transactions (3.2).** `Txn::prepare(&id)` durably prepares a
  transaction; `DB::commit_prepared` / `abort_prepared` / `list_prepared`
  resolve it by a stable external id, across a process restart. A
  storage-engine **participant** only: no coordinator election, no consensus, no
  timeout decisions, and nothing is ever aborted automatically. A `prepare` that
  returns `Ok` cannot subsequently lose a conflict. Unified layout only.
- **Pessimistic locking (3.3).** `DB::begin_pessimistic` /
  `begin_pessimistic_with_isolation` begin a transaction that takes a **point
  lock** on every key it writes or reads through the new
  `Txn::get_for_update(cf, key)`, and waits for ownership instead of
  abort-retrying. Opt-in per transaction and off by default; an optimistic
  transaction is unchanged and never touches the lock table. Deadlock freedom is
  **wait-die** on a new per-database transaction id: an older requester waits, a
  younger one dies immediately with `Conflict`. Three consequences a caller has
  to plan for:
  - **`put` can block**, where it was an arena memcpy. Holding a foreign lock
    across one adds a deadlock edge wait-die does not cover — it orders
    transactions, not foreign locks.
  - **A conflict can surface from `put`, `merge` or `get_for_update`**, not only
    from `commit`. That is wait-die killing the younger transaction, and the
    caller retries exactly as it would after a commit conflict.
  - **At `Snapshot`, a lock grant refreshes the read snapshot.** Without it the
    feature buys nothing — the transaction waits for the hot key, is granted it,
    and still aborts on the write it waited for (measured: 85 commit conflicts
    over 2,000 contended rounds without the refresh, zero with it). The price is
    that pessimistic `Snapshot` is no longer snapshot-isolated across grants:
    read skew becomes possible. `Serializable` revalidates its read set before
    adopting the new snapshot, turning the same situation into an earlier abort.
    `RepeatableRead` never refreshes, so it keeps its snapshot and can still lose
    an update it read before the grant — locks add ordering, not isolation.
  Span locks are **not** in v1, so a range delete in a pessimistic transaction
  takes no lock at all. A `prepare` converts the transaction's locks into 3.2
  reservations and wakes every waiter with `Conflict`, because from that instant
  the durable reservation is the authority. **The throughput case is not made** —
  see "Measurement honesty" below and `bench-results/3.3/2026-08-31/`.

### Reads

- **MultiGet (0.4).** `DB::multi_get` / `Txn::multi_get` resolve N keys of one
  family in one snapshot-consistent pass, with one block fetch and one
  decompression per distinct block however many of the batch's keys land in it.
  Batches of 16-256 run 2.4x-3.4x faster than the equivalent sequential `get`s
  at equal cache state; batch size 1 is unchanged.
- **Tailing iterators (0.9).** `DB::new_tailing_iterator(cf)` is a forward-only
  cursor over an append-only keyspace that can be advanced past its own end
  rather than rebuilt per poll: 12.4 ns per idle poll against 427.7 ns to
  rebuild. Deliberately not a change feed — a refreshed tail observes only keys
  strictly greater than its last yielded key.
- **Per-level Bloom policy (0.1).** `bloom_fpr_per_level` and
  `optimize_filters_for_hits`, both defaulting to today's behaviour.
- **vlog value cache (0.5).** Per-family `max_cached_vlog_value_bytes`
  (default 0 = off) caches decoded vlog values. It carries a correctness fix
  that stays regardless: the block cache's key now names a `BlockDomain`, so a
  klog block and a vlog frame at the same offset of the same file can no longer
  alias.
- **PerfContext (0.10).** Caller-owned, per-operation read-path counters —
  bloom probes, memtable and SSTable probes, block-cache hits and misses, bytes
  decompressed, vlog reads, iterator seeks and steps — so a performance claim
  can be attributed to a mechanism instead of inferred from wall time. No
  DB-wide atomic is touched; the nil path is one thread-local load and a
  compare.

### Compaction and IO

- **Minimum-overlap-ratio picking (0.2).** Within a level, candidates are
  visited cheapest-first by overlap bytes per byte of candidate. On a fixture
  with varying key density, compaction bytes per ingested byte fall from 2.768
  to 2.452 — 4.7x the run-to-run noise band. On a uniform fixture the effect is
  0.2%, which is recorded rather than hidden: once a tree settles there is
  nothing to choose between candidates.
- **Parallel subcompactions (0.8).** One large bounded compaction may partition
  its key range into half-open spans merged concurrently into **one** atomic
  install. Off by default (`max_subcompactions = 1`).
- **Periodic compaction (0.3).** `periodic_compaction_interval` revisits tables
  after a configured age so an idle family reclaims expired TTL entries,
  tombstones and shadowed versions. Backed by a new durable
  `SstMeta::last_compaction_time` under `CAP_PERIODIC_AGE` — deliberately not
  `max_entry_time`, which the part mover's `min_age` gate needs to mean
  something else.
- **Background IO classes and rate limiter (0.6).** Bounds background bandwidth
  so flush and compaction cannot monopolise the device, with a work-conserving
  token bucket and an injectable clock (so every pacing assertion is exact and
  instant rather than spending the wall time it simulates). Obsolete-file
  deletion is a paced worker of its own. All rates default to 0 = off.

### Formats

- **Prefix-delta data blocks (2.1).** Each data-block user key is stored as the
  bytes it does not share with its predecessor, behind `FOOTER_PREFIX_DELTA` and
  a per-family option. A space-for-CPU trade, opt-in.
- **Manifest edit log (2.2).** `MANIFEST-EDITS` replaces O(catalog) full
  manifest rewrites with a periodic snapshot plus an append-only log of
  numbered, CRC-framed catalog edits. **Every catalog mutation now goes through
  `DbInner::catalog_txn`**, which makes the edit durable before it publishes and
  hands the publish closure a token — publishing outside a transaction no longer
  compiles. Two prerequisites landed with it and matter on their own:
  `Manifest::save`'s post-rename directory fsync propagates its error instead of
  discarding it, and `close()` no longer discards its final persist result.
- **Strict legacy decoding (1.0).** A frozen corpus of 0.8.2-generated fixtures
  (`tests/fixtures/phase1/`) is committed and pinned *before* any strictness
  landed, and every fail-closed check above is proven against it. Per-decoder
  fuzz corpora seeded from those fixtures found two hardening fixes: the entry
  decoder's offset arithmetic is now checked, and the manifest's count fields no
  longer pre-allocate unbounded capacity.

### Cross-feature rules

Two rules exist only where features meet, and belong to no single feature's
author. They are implemented once each and pinned in `tests/composition.rs`:

- A range delete is, for one key, a **deleted base at its sequence**. A merge
  chain's operands above the span survive and fold onto nothing; operands at or
  below it, and the base under them, are masked. This holds identically for
  point reads, batch reads, both scan directions and compaction.
- A prepare frame carries a **merge operand** but never a range delete. An
  operand is one key and one value, which is what the replay path has a shape
  for; two keys and no value is not, and `Txn::prepare` refuses it at the API
  rather than letting replay discover it.
- A pessimistic transaction's **point lock becomes a durable reservation at
  `prepare`**, on the same `(cf_id, key)` pair and inside the same `commit_mu`
  acquisition, and every waiter is woken with `Conflict` rather than granted a
  lock whose commit is guaranteed to fail. After a crash only the reservation
  exists: a new transaction takes the lock and is refused at *commit* until a
  coordinator resolves the prepare, so nobody hangs on a crashed owner.
- A pessimistic **merge** takes its key's lock and a pessimistic **range
  delete** takes none. A merge is a write for conflict purposes in this engine,
  so an unlocked one would abort at commit exactly as an unlocked put would; a
  range delete needs a lock on the *interval*, and a point lock on its start
  bound would protect one key while reading as if it protected the span.

### Measurement honesty

This machine is thermally noisy (±15-20% run-to-run, worse under sustained
load), and several of these features were measured while sibling builds were
running. Where a benchmark did not decisively meet its acceptance criterion the
feature ships **default-off** and its `bench-results/<feature>/<date>/summary.md`
records what a valid re-measurement would require, rather than reporting a
number nobody believes. That applies to 0.1 (miss-heavy), 0.5, 0.6, 0.8, 0.9's
streaming phase and 2.2's write-time ratio.

**3.3 is the one that missed its throughput criterion outright, and it ships
anyway** because it is opt-in per transaction and its *correctness* criterion is
met unconditionally: zero commit conflicts in every pessimistic run, against
thousands in every optimistic one. On retry-corrected throughput a tight
begin-acquire-commit loop on one key is **0.61x** at two threads and **0.17x** at
eight; p99 is 3.2-3.8x better at two threads and in a realistic transaction
shape, and 3.0x worse in the eight-thread tight loop. The cause is understood and
written down: wait-die kills the *younger* requester, and in a tight loop the
requester is always the younger party, so the "older waits" arm almost never runs
and the mode degenerates into spin-abort-retry.
`bench-results/3.3/2026-08-31/README.md` has the tables and names the two design
alternatives (retaining a restarted transaction's timestamp; wound-wait) that
would be expected to change it.

The S3-gated acceptance arms of 0.4 and 0.5 were **not run** — no
`ONDADB_S3_ENDPOINT` was available — and are not claimed.

## 0.8.2

**August 2026 code-review corrective release.** This release closes the five
highest-severity findings, hardens recovery and transaction edge cases, and
incorporates the published 0.8.1 per-column-family data-block-size work while
preserving the `v0.8.1` release ancestry.

### Correctness and durability

- Backup, checkpoint, and column-family clone now resolve tiered tables and
  create self-contained, durable default-tier copies. Their manifests no
  longer point at source-tier objects that were not copied.
- Classic and by-reference part attach validate input tables against each
  other as well as live bottom-level tables. Mutually overlapping input is
  routed to overlap-tolerant L0 instead of violating leveled-read ordering.
- Attach finishes and syncs destination storage before its manifest flip.
- Newly created WAL stripes fsync their parent directory, closing the crash
  window in which an acknowledged full-sync commit could lose its directory
  entry.
- Transactions spanning more than one column family are now rejected in the
  per-CF WAL layout. Use `unified_memtable = true` when atomic cross-CF commits
  are required; unified mode records the entire commit in one WAL frame.

### Recovery, transactions, and operations

- Startup removes unreferenced SST output left in the default tier by a crash;
  the documented named-tier/S3 orphan-GC gaps remain.
- Manifest levels above 64 are rejected before allocation.
- Serializable savepoint rollback now discards later read dependencies, and
  transaction reset preserves the caller's publication floor.
- Thread-local commit floors use stable database instance ids rather than
  reusable allocation addresses.
- Exact transaction-overlay ties have an explicit, tested overlay-first rule.
- `flush_memtable(cf)` waits only for that CF's flushes, and background
  compaction honors `num_compaction_threads`.
- `CfStats` now reports a compaction failure count and latest error instead of
  silently discarding failures.

### Performance and configuration

- Unified bytewise iteration uses lazy prefix-bounded cursors instead of
  cloning the entire shared memtable. The review probe's median iterator setup
  fell from 51,439 ns to 1,864 ns (27.6x); custom comparators retain the
  materialized re-sort required by their ordering.
- From 0.8.1, `ColumnFamilyConfig::data_block_size` controls flush, ingestion,
  and compaction output per family. It defaults to the historical 4 KiB and is
  persisted in the optional `ONDABLK1` config tail; existing SSTables remain
  self-describing and require no migration.
- Inactive public tuning fields are now documented as reserved/ignored rather
  than implying mechanisms that do not exist. `single_delete` documentation
  states its current conservative tombstone behavior.

The complete finding-by-finding disposition, including measured no-change and
deferred architectural items, is in
[`docs/code-review-2026-08-resolution.md`](docs/code-review-2026-08-resolution.md).

## 0.8.1

**Per-family data block size (SPADINO-A10).** Added
`ColumnFamilyConfig::data_block_size`, defaulting to the historical 4 KiB, as a
write-side policy used by flush, ingestion, and compaction. The optional
`ONDABLK1` config tail preserves non-default values without changing legacy
default encodings.

## 0.8.0

**Sustained writes.** Compaction jobs are bounded, writers pace against
compaction debt, and `close()` no longer pays off a backlog it never reported.
No format migration: a 0.7.8 database opens unchanged.

### What was wrong

Compaction took the **whole** source level plus every target-level file it
overlapped. Under random keys an L0 file spans nearly the entire keyspace, so
each L0→L1 push-down rewrote all of L1, and each L1→L2 all of L2 — the work in
one job grew with the dataset.

Nothing in the write path knew. `l0_queue_stall_threshold` gates on sealed
memtables awaiting **flush**, and flush was never the bottleneck: isolating the
phases showed the flush queue draining in ~130 ms whether 5M or 20M records had
been written. So ingest ran at memtable speed however far compaction had fallen
behind, and the debt surfaced at close.

Measured on a 24-core M2 Ultra (16 B keys, 100 B values, 8 threads), the
reported Put rate sat flat at ~4.6M ops/s from 5M through 20M records while the
close that followed it went **2.5 s → 10.8 s → 35 s**. The rate an application
measured was one the engine could not sustain, and the gap widened with the
dataset.

### What changed

- **Bounded jobs.** A compaction takes one file from the source level plus only
  the target files its range overlaps — about
  `target_file_size * (1 + level_size_ratio)` regardless of level size. A
  per-level cursor sweeps the keyspace so successive jobs advance instead of
  re-picking the head. L0 takes the **oldest** `l1_file_count_trigger` files,
  which is safe because `levels[0]` is newest-first and reads walk it in that
  order, so a version left in a newer L0 file still shadows the copy pushed
  down.
- **`target_file_size` and `l1_base_bytes`** are new `ColumnFamilyConfig`
  fields, held apart from `write_buffer_size`. They had all been the same value,
  so L1 held exactly **one** file whose range covered everything beneath it:
  partial compaction was not merely unimplemented, the geometry made it
  impossible. Defaults 16 MiB and 256 MiB, giving ~16 files in L1.
- **Write pacing.** `soft_pending_compaction_bytes` (default 2 GiB) delays each
  commit in proportion to the excess; `hard_pending_compaction_bytes` (8 GiB)
  blocks until a compaction completes. Debt is a gauge cached on the column
  family and refreshed by flush and compaction, so the write path reads one
  atomic rather than walking every level. Readable via
  `CfStats::compaction_debt`.
- **Range locks (`range_lock.rs`)** replace `cf.compact_mu` as the exclusion
  mechanism. Compaction `try_acquire`s and picks other work when a range is
  held; `detach_part`, `attach_part`, `attach_part_by_ref` and `relocate_part`
  `acquire_blocking` over their span. **This part is load-bearing for
  correctness:** those four relied on `compact_mu` so the bottom level could not
  be rewritten between their snapshot and their removal, and when compaction
  stopped taking that mutex they had to name a range or lose the guarantee — the
  failure being a tier move and a compaction rewriting the same bottom tables,
  one unlinking the other's inputs. `compact_mu` now guards only whole-CF
  operations (the `DB::compact` sweep, FIFO eviction), which additionally take
  the whole keyspace. Lock order is always `compact_mu` → range lock.
- **The background part mover** blocks only its own partition instead of the
  whole column family, and runs one pass at a time now that several compaction
  workers exist. A foreign mount (`attach_part_by_ref`) no longer blocks its
  entire level — only the ranges that actually overlap it.
- **`finish_compactions_on_close` works.** It was declared in `Options` and read
  by nothing: the compaction worker tested its stop flag only when its queue ran
  dry, so close drained the backlog whatever the setting said. Default stays
  `false`; leftover debt is legal LSM state the next open resumes from.

### Results

Same machine and workload. "Settled" counts the close that follows the ingest,
which is the rate at which records actually become durable SSTables:

| Records | 0.7.8 close | 0.8.0 close | 0.7.8 settled | 0.8.0 settled | |
|---|---|---|---|---|---|
| 5M  | 2 702 ms  | 1 086 ms | 1.36M ops/s | 2.15M ops/s | 1.6x |
| 10M | 10 916 ms | 428 ms   | 0.77M ops/s | 3.45M ops/s | 4.5x |
| 20M | 36 666 ms | 1 195 ms | 0.49M ops/s | 3.45M ops/s | 7.0x |

The ratio is not the point — the **shape** is. 0.7.8 halved its settled rate
each time the data doubled (1.36M → 0.77M → 0.49M); 0.8.0 holds it flat past
10M. The gain therefore keeps growing with dataset size, which is what "the
work in one job grew with the dataset" costs you.

Peak Put barely moves (~4.6M → ~4.0-4.4M ops/s): the ingest path was never the
problem, and pacing only engages once debt is real.

### Reads, and the trade-off this makes

On a settled tree the new geometry costs nothing. Cold `Get` over 5M records is
**1.41M ops/s against 0.7.8's 1.40M** (3 runs each), and scans are equal or
better — smaller SSTables did not hurt point reads, because levels below L0 are
disjoint and binary-searched, so one file is probed per level regardless of how
many it holds.

What *does* change is the state a database is in immediately after opening. A
close that abandons compaction leaves L0 deeper, and L0 files overlap, so a
point read probes **every** one of them — read cost is linear in L0 depth.
Reading straight after such a close, with compaction still catching up:

| | L0 files when reads begin | cold Get |
|---|---|---|
| default (close abandons compaction) | 6 | ~0.78M ops/s |
| `finish_compactions_on_close = true` | 2 | ~1.41M ops/s |

This is the deferred work becoming visible somewhere, and the choice is which
somewhere. If your workload loads a dataset, closes, reopens and immediately
serves point reads, set `finish_compactions_on_close = true` — that restores
0.7.8's behaviour exactly, at the cost of a ~3.2 s close (0.7.8: 2.5 s; the
difference is the extra write amplification partial merges incur, since
overlapping target files are re-merged more often). For a long-running database
compaction keeps up and the distinction does not arise.

An earlier attempt to fix this by ranking L0 above equally-overfull deeper
levels in the picker was **reverted**: it changed nothing, because the L0 depth
in question is what `close()` left behind and reads begin before any compaction
has had a chance to run. Measured identical at 6 files with and without it.

### Compatibility

The new geometry rides in a tagged manifest tail (`ONDACMP1`) emitted only when
it differs from the defaults, so a config left alone still encodes byte-for-byte
as earlier releases wrote it and a pre-0.8.0 manifest decodes to the new
defaults. Verified end to end: a database written by the released 0.7.8 binary
opens under 0.8.0 with all records readable, and recompacting it under the new
picker loses nothing. Existing SSTables keep their old sizes until compaction
re-cuts them.

310 tests green, including `tests/sustained_writes.rs`.

## 0.7.8

**Attach-by-reference over shared tiers (A2)**, plus a target-conditional S3 TLS
backend. Non-shared tiers are byte-for-byte unchanged from 0.7.7 in every
persisted structure and every path; a database that never declares a shared tier
is indistinguishable from before.

- **Shared tiers and zero-copy attach — `TierDef::shared()` +
  `DB::attach_part_by_ref`.** This expresses a one-writer / many-disposable-reader
  topology directly: one database seals immutable parts onto an object store and N
  query databases mount them without copying a byte. Three things made it
  impossible before, each addressed here:

  - **Object naming no longer collides.** A move onto a *shared* tier names each
    file `cf-{cf}/{instance:016x}-{id}` relative to the tier root, where
    `instance` is a per-database nonce minted once and persisted. Two databases
    pointed at one root can no longer overwrite each other's objects (before, tier
    paths derived from the per-database file id, so both eventually moved *their*
    id 7). Moves onto non-shared tiers keep the legacy id-derived path exactly.
  - **`attach_part_by_ref` copies nothing.** It registers an exported
    `PartManifest`'s tables in the catalog under fresh local ids that resolve to
    the shared objects. Each table's footer/index/bloom is opened and CRC-verified
    through the tier backend (the same validation `Reader::open` always does), and
    the manifest's `num_entries`/`max_seq` claims are cross-checked against the
    footer — a mismatch rejects the whole part, nothing installed. The target
    adopts the part's sequence lineage via the recovery path's `observe_seq`, so a
    fresh (empty) database can attach foreign-lineage parts that `attach_part`
    would refuse.
  - **Shared tiers are delete-free.** The engine never deletes an object on a
    shared tier: the mover will not move a part *off* one, `detach`/`freeze` refuse
    shared publications, the startup orphan sweep skips shared roots, and
    compaction's obsolete-input deletion resolves default-tier paths only.
    Reclaiming shared objects is the coordinating layer's job (as with the
    "no internal object CAS" rule) — without this, one sharer's hygiene would be
    another's data loss.

  **A sharer never compacts mounted parts.** A2's read-only-sharer safety argument
  held for the mover but not for local compaction: the LSM could pick mounted
  (foreign-nonce) tables as compaction triggers or inputs and silently rebuild
  shared bytes as local tables. `is_foreign_mount` now excludes them from both,
  and a push-down that would overlap a mounted table in the target level aborts.
  Pinned by `a_sharer_never_compacts_mounted_parts`.

  **Persistence.** Two new tagged manifest-tail sections following the `ONDAWAL1`
  precedent: `ONDAOBJ1` (per-CF table→object names, emitted only when some table
  carries an object) and `ONDAINS1` (the 8-byte instance nonce, emitted once
  minted). `PartTable.object` carries the name through `export_part` but is
  excluded from the part digest — a rename is not a rewrite. A manifest carrying
  neither tag is byte-identical to a pre-A2 encoding; a pre-A2 binary refuses a
  tagged manifest fail-stop (checksummed unknown tail → corruption error), the
  same downgrade posture as the 0.3.0 tier tail. New public surface:
  `TierDef::shared`, `DB::attach_part_by_ref`, `SstMeta::object`,
  `PartTable::object`. Full guide in `docs/parts-and-tiers.md`; the design
  rationale is `SPADINO-A2.md`. Mutable sharing remains documented as unsupported
  — the safety argument is that a shared part is immutable and single-writer.

- **The S3 TLS backend is target-conditional (feature `s3`).** macOS links
  native-tls (Security.framework): rustls' native-roots loader panics
  (`InvalidCertificate(BadEncoding)`) on a keychain holding an unparseable
  trust-store cert — and it hit live on a macOS host talking *plain HTTP* to a
  MinIO endpoint, where TLS should not even engage. Every other target — including
  musl, which the static from-scratch CI images and spada's builds link against —
  returns to tokio-rustls-tls. The `s3` feature activates whichever backend
  matches the target; no API or format change.

## 0.7.7

**Large values were re-checksummed on every read, and a 4 GiB one was written
corrupt.** Two vlog defects, one performance and one silent-corruption.

- **A vlog frame's CRC is now verified once per open reader, not once per
  read.** A klog data block has had CRC-once semantics for a while; a vlog frame
  never did, so every read of a large value re-checksummed the entire stored
  payload. That checksum is most of the read: CRC32-C runs at ~6.3 GB/s on the
  baseline machine, so a 5 MB value spent ~800 µs per read re-verifying bytes it
  had already verified. Measured repeat-read throughput (median of 3, same
  build, `tests/vlog_read_bench.rs`): with mmap reads **6.97 → 45.1 GB/s** at
  400 KiB and **6.52 → 47.3 GB/s** at 5 MiB; on the buffered `pread` path
  **4.85 → 9.29** and **3.87 → 6.47 GB/s**. Unlike the klog bitmap this covers
  both paths.

  Semantics are unchanged in the direction that matters: the first read of every
  frame verifies, a frame that fails verification is never marked, and re-opening
  the table re-verifies. The mark is a bounded direct-mapped set of frame offsets
  (8 KiB, allocated on a reader's first vlog read), not a bitmap — a vlog frame
  has no dense index to number bits by, and a collision costs a re-verification
  rather than a skipped one.

- **Vlog values are still not cached in the block cache**, now on purpose and on
  evidence: caching them measured a **32% regression** on the mmap path (the
  value gets memcpy'd out of an `Arc` instead of straight from the mapping) and a
  3.1× win on the buffered path that is paid for by evicting ~256 klog blocks per
  MiB of value to avoid re-reading what the OS page cache already holds. The full
  table and the one case that would change the answer (remote `s3` tiers, where a
  miss is an HTTP GET) are in `docs/performance.md`.

- **A value whose stored form reached 4 GiB was silently truncated.** The frame
  header stores the payload length in a `u32` and the writer cast to it, so a
  ≥4 GiB stored payload wrapped to a small length: the CRC then covered bytes no
  reader would read, and the following frame's offset pointed inside this one's
  payload — a table corrupt from the moment it was written, with no error
  anywhere. `Writer` now refuses such a value with `OndaError::TooLarge`. The
  limit is on the stored (post-compression) bytes, so a larger value that
  compresses under the limit is still accepted.

- **The v2 frame layout is now documented** (`docs/formats.md` described only
  v1), including the stored-length invariant. The reader enforces it: a v2 frame
  whose header claims more stored bytes than the value's logical length is
  rejected as corrupt instead of driving a blind allocation of up to 4 GiB.

## 0.7.6

**A read-back of just-ingested rows could come up short — read-your-own-ingest.**
This completes the fix started in 0.7.4.

- **A fixed snapshot begun right after `Ingestion::finish` could pin below the
  ingestion's sequence.** The 0.7.4 fix made a fixed-snapshot begin wait for the
  thread's *own* commit floor, but only `Txn::commit` recorded that floor; the
  ingestion path (reserve + publish at `start_ingestion`) never did. So a fixed
  snapshot opened immediately after an ingestion finished could pin *below* the
  ingestion's seq whenever another thread's earlier-reserved commit was holding
  the gap-free watermark down — and a read of the just-ingested rows through that
  snapshot came back short.

  The ingestion path now notes its thread's commit floor the same way
  `Txn::commit` does. This was a live-only, intermittent failure: spada's seal
  verification read it as segment corruption ("materialized key count differs from
  the prepared lane") for two days, surviving three fixes on its own side. The
  stress test reproduces 9–15% short reads per run before the fix and zero after.

## 0.7.5

**The open-reader cache is now bounded in bytes, and bounded by default.**

- **BEHAVIOUR CHANGE — `Options::max_open_reader_bytes` defaults to 1 GiB.**
  There was no byte bound before; a store that relied on that now has a
  ceiling. Set it to `0` to restore the old unbounded-in-bytes behaviour. The
  count bound (`max_open_readers`, default 512) is unchanged in both value and
  meaning.

- **Why a count was not enough.** `max_open_readers` bounds memory only if
  readers cost the same, and they do not: per-reader resident cost (block index
  plus bloom filter) tracks the table's key count. Measured on spada's staging
  cluster on 2026-08-09, it varied about **30x with segment size alone** — under
  a megabyte per reader at 256-document segments, about 20 MB at 8192-document
  segments. spada's configured count of 4096 did not change; the memory it
  implied went from a few hundred megabytes to roughly 10 GiB, and nodes OOMed
  repeatedly. Nothing in a count could have expressed that, because the count
  was never the constraint. (spada `decisions.md` S-161; the original count
  bound is S-122/S-123.)

- **Both bounds are enforced.** The cache evicts least-recently-used readers
  until the open count is within `max_open_readers` **and** their resident bytes
  are within `max_open_reader_bytes`. Either bound set to `0`/unlimited leaves
  the other in force. Victims are chosen by recency, not by size: evicting the
  largest reader would free the budget fastest and then re-open the most
  expensive table.

- **The budget bounds what the cache pins, not the process peak.** Eviction
  drops the cache's `Arc`; a caller mid-read keeps its own, so the reader lives
  until that caller is done. Peak is `max_open_reader_bytes` plus the bytes of
  concurrent in-flight readers — the same honest caveat the count bound has
  always carried, now stated in bytes.

- **A budget below one reader's cost keeps one reader**, rather than emptying
  the cache and re-opening on every access. `DB::table_cache_bytes` will then
  read above the budget, which is where an operator should see it.

- New API, all additive: `Options::max_open_reader_bytes`,
  `DB::table_cache_bytes() -> (resident, budget)`,
  `DB::set_max_open_reader_bytes`, `TableCache::with_byte_budget`,
  `TableCache::byte_stats`, `TableCache::set_max_bytes`, and
  `table_cache::DEFAULT_MAX_OPEN_READER_BYTES`. `TableCache::new` keeps its
  signature and stays byte-unbounded.

## 0.7.4

- **A fixed snapshot never predates its own thread's last commit.**

## 0.7.3

**Committed writes could be silently lost.** This fixes the durability bug
recorded as a known issue in 0.7.1, and it was never a WAL bug.

- **A compaction could discard a table a concurrent flush had just installed.**
  The level-set swap was a non-atomic read-modify-write: compaction read the
  levels under a read lock, built a replacement, dropped the lock, and then
  overwrote the whole vector. A flush finishing in that window inserted its new
  L0 table and had it thrown away by the overwrite.

  Nothing deleted the orphaned file — it had never been a compaction input — so
  the bytes stayed on disk while the level set, and the manifest persisted
  immediately afterwards, no longer referenced them. Worse, the flush that
  produced that table had already reclaimed its WAL, correctly, against an
  earlier manifest that *did* contain it. So the data existed in exactly one
  place that nothing would ever read.

  The rebuild now happens inside a single exclusive lock (`update_levels`), and
  the target level is re-derived from live state rather than from a
  pre-compaction snapshot, so a table arriving mid-compaction survives instead
  of being overwritten. A debug assertion makes the invariant loud: a table may
  leave the level set only if it was one of that compaction's inputs.

  **Measured:** `writes_progress_after_crash_recovery_with_wal_backlog` failed
  2 runs in 8 before and 0 in 16 after. The signature was always the same —
  one contiguous run of ~122 keys, a single memtable generation, gone. Whole
  generations vanishing rather than scattered keys is what pointed at a table,
  not at frames.

  Found by instrumenting the swap: it reported dropping non-input table 10, and
  the first missing key was then located inside `10.klog`, on disk, absent from
  the manifest.

## 0.7.2

Read-path concurrency and cost. Everything in 0.7.1 plus the work that had been
sitting on the `parts-and-tiers` branch — which is what the consumer actually
compiled against, so this release makes the tag match reality.

- **The table cache stops serializing reads.** It was one process-global
  `Mutex`, and its *hit* path wrote a recency tick — so a cache hit took an
  exclusive lock, shared by every column family. Measured on an 8-core box,
  point-read throughput through the engine was **flat from 1 to 8 threads**
  with SSTables present, and scaled 4.6x with none: the difference was this
  lock. It is now sixteen shards with second-chance (CLOCK) replacement; a hit
  takes a shard **read** lock and one relaxed bit store. The `max_open` bound
  stays **global and exact** via a shared open count with rotating cross-shard
  eviction — it is a memory contract (0.7.0), so sharding it would have been a
  regression dressed as a speedup.
- **TTL checks use `CLOCK_REALTIME_COARSE`.** A precise `SystemTime::now` per
  get measured ~2 % of warm reads.
- **`uvarint` gains 3- and 4-byte fast paths.** Real sequence numbers made
  every block decode fall into the general byte loop.
- **`new_iterator` binary-searches sorted levels** for the overlapping run
  instead of testing every table in the column family — O(log n + overlap) per
  level.

No format change and no API change.

## 0.7.1

One bug fix, and it is a large one: **bloom filters were effectively off for the
whole steady-state database.**

- **A filter is sized from the keys actually written, not from a caller's
  guess.** `Bloom::new` allocates a fixed bit array that cannot grow, and the
  SSTable writer sized it from `WriterOptions::expected_entries` *before seeing
  a single key* — so every caller had to guess, and both guessed wrong:
  compaction passed a hardcoded `4096` for every table it produced, and bulk
  ingestion divided a byte target by an assumed 64-byte entry.

  A compacted table holding a million entries therefore carried a filter
  designed for four thousand. Every bit ends up set, so `may_contain` answers
  "maybe" to everything — strictly worse than no filter at all, because the
  bytes are still built, written, loaded into memory and hashed against on
  every lookup, and nothing is ever skipped. Because a leveled LSM keeps nearly
  all of its data in compacted levels, this meant blooms did nothing for the
  steady state. Measured on a real consumer store with 33.5M entries in one
  column family: **400,000 point reads for keys that provably did not exist
  produced zero bloom skips.**

  The fix removes the guess rather than improving it. The writer buffers one
  hash per key and builds the filter in `finish()` from the count it actually
  wrote, so no caller can size a filter wrongly; `expected_entries` survives
  only as a capacity hint for that buffer. Identical data through
  ingest / put / compact now measures **99.0 % skips on all three paths**
  (was 100 % / 99 % / **0 %**), and the filters get *smaller*: 9.59 bits/key
  against the 9.6 the 0.01 target implies, where the old L0 tables were
  over-provisioned at 17.4.

  **Cost:** 8 bytes per entry buffered until `finish`, bounded by the writer's
  roll target rather than by the store — at a 64 MiB target and the smallest
  entries a real consumer writes (~21 bytes), a full table is ~3.2M entries and
  the buffer peaks near 26 MB, for one writer at a time.

  No format change: a filter written by 0.7.0 is still readable, it was simply
  useless. Existing tables get correct filters as compaction rewrites them.
  Pinned by `tests/bloom_survives_compaction.rs`.

**Known issue, pre-existing and not fixed here.**
`writes_progress_after_crash_recovery_with_wal_backlog` fails intermittently:
after a crash with a WAL backlog, a reopened database counted **8,878 of 9,000**
keys — 122 writes lost across the crash boundary. Measured at **2 failures in 8
runs, and the same 2 in 8 at v0.7.0**, so this release neither introduces nor
worsens it; it was already present in 0.7.0 as shipped. It is recorded here
because an intermittent *durability* failure is the wrong thing to leave as an
unexplained red test, and because the rate means roughly one CI run in four will
show it. Not diagnosed: whether the loss is in WAL replay or in the flush of
recovered generations.

**Diagnosed and fixed in 0.7.3** — and it was neither of those. The WAL was
reclaimed correctly; a concurrent compaction discarded the flushed table.

## 0.7.0

Memory and compaction. Two behaviour changes and one changed default, all
driven by a consumer that reached **10 GB resident and was killed by the kernel
opening a 48 GiB store**, before serving a single request.

- **Bounded open readers (`Options::max_open_readers`, default 512).** Opening
  an SSTable eagerly loads its whole block index and bloom filter, and both stay
  resident while the reader does. `ColumnFamily::open` opened *every* table named
  in the manifest and never closed one, so resident memory was proportional to
  **total stored bytes** rather than to the working set — paid at startup,
  whether or not a table was ever read.

  This is RocksDB's mechanism, which this engine had omitted while copying its
  eager per-table load: *"If `cache_index_and_filter_blocks` is false (which is
  default), the number of index/filter blocks is controlled by option
  `max_open_files`."* `SstHandle` no longer owns a reader; it holds the
  information to re-open one and asks a shared least-recently-used `TableCache`.

  Closing is safe because a reader is a pure, re-derivable view of an immutable
  file: it costs a re-open and cannot change an answer. **Memory is bounded by
  `max_open` plus concurrent in-flight readers**, not by `max_open` alone — an
  in-flight caller holds an `Arc`, so eviction drops only the cache's reference.
  Measured on the store above: 6.6 GB at ten seconds into startup became 784 MB,
  and flat rather than climbing.

  **`Iterator` behaviour change:** `new_iterator` cannot return a `Result`, so a
  reader that fails to open now yields an iterator that is invalid and carries
  the error on `err()`. **Callers that walk `while it.valid()` without checking
  `err()` will read a failed scan as an empty one.** Omitting the table instead
  would return a short answer that looks complete, which is worse; but the
  contract is now load-bearing where it previously could not fire.

- **Bulk ingest arms compaction.** `Ingestion::finish` installed its L0 tables,
  persisted the manifest, and omitted the `compact_tx` send that a memtable
  flush performs — so a bulk-loaded store grew one permanent L0 table per
  ingestion and nothing ever asked the compactor to look. A real store reached
  **14,051 L0 tables for a million documents**; rebuilt with this fix, the same
  corpus shape produced **58**. Verified by removal: with the send deleted, the
  test reports "after 12 bulk-ingested tables, L0 still holds 12 files".

- **`DEFAULT_BLOCK_SIZE` 4 KiB → 16 KiB.** Every data block costs one resident
  index entry. Measured afterwards at ~3 % of the resident total (the bloom
  filter dominates an un-compacted store by 32×), so this is a small win
  honestly labelled: it scales the index down by a constant and bounds nothing.
  Existing files are unaffected — block size is a property of the file that
  wrote it. Callers doing many small random point reads should set
  `SstOptions::block_size` down.

- **New accounting:** `Reader::resident_bytes`/`resident_breakdown`,
  `ColumnFamily::resident_reader_bytes`, `ColumnFamily::l0_file_count`,
  `DB::table_cache_stats`, `DB::reader_memory`, `DB::set_max_open_readers`.
  Added *before* optimising, because this memory grew to dominate while being
  invisible, and two successive diagnoses were wrong without it.

**Not in this release:** the vlog value cache. It is a latency fix that *adds*
memory, and it should not land before resident memory is settled.


## 0.6.0

Two additive changes, no API or format break. Minor bump for the new public
surface: `DB::export_part` (plus the `PartManifest`/`PartTable` types) and
unified-mode's `unified_memtable_stall_threshold` and `migrate_to_unified`.

- **Part export (`DB::export_part`)** — new method returning a `PartManifest`:
  a part's tables (key ranges, sequence bounds, sizes, tier) plus a SHA-256
  content digest, computed by reading the bytes. Where `freeze_part` produces
  an openable *database directory*, this produces a *description* a caller can
  send elsewhere. Motivation: inside a database a part is identified by its
  tables' file ids, which are local counters, so a consumer coordinating parts
  across machines had to maintain a content→part mapping itself, outside the
  engine that owns the facts.

  The digest is a **physical** identity, and the documentation says so
  prominently because the stronger reading is the natural one to assume: it is
  independent of file ids, paths, tier and database instance (two databases
  that did the same writes agree), but *not* of write history, since SSTable
  entries carry database-global sequence numbers. It answers "does the peer
  already have exactly these bytes?" and deliberately does not answer "did two
  replicas independently rebuild the same data?" — that needs a hash over
  logical content, which only the consumer can compute. Both properties have
  tests, including one asserting the limitation, so a change that made the
  digest logical cannot land without updating the docs with it.

  A remote-tier part is hashed through its own tier backend rather than being
  pulled local; a tier move leaves the digest unchanged. Deletions are paused
  for the duration, the same discipline as `checkpoint`/`freeze_part`.

- **Unified WAL durability hardening** — unified memtable mode now has bounded
  immutable backpressure (`unified_memtable_stall_threshold`, default 6),
  persists its WAL layout in the manifest, rejects accidental
  per-CF/unified reopen mismatches, and supports an explicit crash-safe per-CF
  migration via `migrate_to_unified`. A cross-CF transaction in unified
  `SyncMode::Full` remains one checksummed WAL frame and now has a regression
  test proving it performs exactly one physical WAL sync and survives reopen.

## 0.5.0

Three additive changes, no API or format break. Minor bump: two new public
`DB` methods (the durability-inspection hooks).

- **Durability-inspection hooks** — new `DB::column_family_config(name)`
  returns a column family's *effective* durable configuration (what a reopen
  restores, including live-added partition rules), and
  `DB::wal_sync_count()` counts successful physical `sync_data()` calls
  across every WAL the DB opens (per-CF, unified, and post-rotation; wired
  like the poison flag, so rotation never resets it). Motivation: a consumer
  whose correctness depends on `SyncMode::Full` (spada's raft O1 boundary)
  can now *verify* the recorded mode instead of assuming the config it
  opened with, and tests can assert on real physical syncs — under
  `SyncMode::None` the counter never advances, which is exactly what a
  durability test should pin. Added by the spada raft-correctness
  remediation (its S-077/S-082 decisions).

- **Batch column-family creation** — new
  `DB::create_column_families(&[(&str, ColumnFamilyConfig)])` creates a batch
  of CFs and persists the manifest **once** for the whole batch instead of
  once per CF. Semantics are identical to N sequential `create_column_family`
  calls (handles returned in input order); all names are validated up front
  (length, comparator, config, collisions against existing CFs, duplicates
  within the batch), so a conflicting batch creates nothing and never
  persists, and the registry write lock is held across the batch so a
  concurrent creator can never observe it half-built. Motivation: each
  per-CF creation ran a full manifest rebuild + persist — a temp-file
  `sync_all()` (`F_FULLFSYNC` on macOS) plus a directory fsync — and the
  manifest is a full rebuild over all CFs, so after N creations the last
  write already contained everything the first N−1 wrote. A consumer opening
  11 CFs at boot paid ~22 fsyncs for the information content of 2; measured
  209.8 ms per-CF vs **22.5 ms batched** for 11 CFs (median of 8, real
  `F_FULLFSYNC`, ~9.3×). The single-CF path is untouched. Deliberately *not*
  done: lazy WAL materialization — `Wal::open` performs no fsync in any sync
  mode (WAL creation was never the cost), and deferring it would complicate
  the crash-consistency-critical commit/rotation path to save ~22 ms of file
  creates.
- **S3 backend: bounded retry on transport errors** (feature `s3`) —
  every request the backend issues is wrapped in a bounded retry: up to 4
  attempts, 25/50/100 ms backoff, retrying **only** transport-level
  `S3Error::Hyper`/`S3Error::Io`. This closes the hyper 0.14 keep-alive
  reuse race (hyperium/hyper#2136): rust-s3 0.35's tokio backend drives a
  raw `hyper::Client` with a 90 s idle pool and no retry, so a store (or a
  NAT in front of it) that drops a pooled idle connection first kills the
  next request mid-flight with `IncompleteMessage` — a bodied PUT is the
  most exposed because hyper will not replay it. Retrying is sound because
  every operation this backend performs is idempotent by construction:
  part objects use unique never-reused ids and are written whole (single
  PUT), and reads/HEAD/COPY/DELETE/LIST are idempotent by nature. HTTP
  status failures surface as `Ok` with a non-2xx code and can never
  trigger a retry; nothing non-idempotent exists to be retried.

## 0.4.0

Derived-partitioning milestone (A5). Additive — no manifest or API break; a
rules-only column family encodes byte-for-byte as before.

- Partitions may be computed from the key by a consumer-supplied `PartitionFn`
  (`PartitionScheme::Derived`) rather than enumerated in `partition_rules`. The
  partition becomes a *function* of the key, which is what a consumer keying by
  `(namespace, cluster_key)` needs — its partition count is a function of the
  data, not a list anyone can write out in advance. Persisted by scheme name and
  resolved on open through `Options::partition_fns`, mirroring comparators; a
  missing or mismatched implementation is a hard error, never a silent fallback
  to rule-based cutting.
- `DB::list_partitions` returns the materialized bottom-level partitions
  (`PartitionInfo`), read-only, so a consumer can verify its partitioner
  produced the physical separation it intended.
- Debug-only guard in bottom compaction against a `PartitionFn` that is not
  order-compatible — the misimplementation that would otherwise produce a bottom
  SSTable spanning two partitions. No release-build cost.

## 0.3.2

- Derived partitioning (A5) landed (see 0.4.0 for the consumer-facing
  additions and hardening that finalized it).
- Zero-materialization flush merge.

## 0.3.1

- Make part-tier move retries safe after a lost post-commit response, including
  partitions containing a mix of already-moved and off-target SSTables.
- Add deterministic move-phase observation for crash and durability testing.
- Preserve more than 255 per-level compression, compression-rule, partition,
  and tier policies without breaking manifests written by ondaDB 0.3.0.
- Release the database directory lock when the final public `DB` handle drops.
