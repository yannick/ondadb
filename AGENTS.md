# ondaDB — Agent Guide

ondaDB is a safe-Rust LSM key/value engine. 
Single crate, ~9k lines, no async runtime — std threads +
crossbeam channels. 

Deep documentation (read the one that matches your task):

| Doc | Covers |
|---|---|
| `docs/architecture.md` | Module map, write/read/flush/compaction/recovery data flow |
| `docs/formats.md` | Every on-disk byte (yoloDB format epoch 1): WAL segments and frames, SSTable klog/vlog, manifest + `MANIFEST-EDITS`, config TLV, internal keys; appendix on the 0.9 formats |
| `docs/format-registry.md` | The yoloDB registry: every magic, version, flag, capability bit, kind, codec id, TLV tag and edit op. Mirror of `yolodb-format` `spec/registry.md`, which is canonical: new numbers are assigned there first |
| `docs/concurrency-and-safety.md` | Lock inventory & ordering, MVCC, rotation protocol, S3 runtime/blocking contract, all `unsafe` contracts |
| `docs/parts-and-tiers.md` | User-facing guide to partitions, parts and storage tiers (0.3.0): concepts, worked examples, S3 setup, operational notes |
| `docs/performance.md` | Fast paths, benchmark methodology, known measurement artifacts |

## Build, test, verify

```sh
cargo build                                    # default: deny unsafe; one audited Linux clock call
cargo build --features unsafe-fastpath         # mmap reads + arena memtable
cargo test                                     # must pass in ALL THREE configs
cargo test --features unsafe-fastpath
cargo test --no-default-features               # without legacy-onda and waves08 (the foreign decoders)
cargo clippy --all-targets -- -D warnings      # must be clean in ALL THREE configs
cargo clippy --all-targets --features unsafe-fastpath -- -D warnings
cargo clippy --all-targets --no-default-features -- -D warnings
cargo build --features s3                      # the S3 tier compiles
```

`just gate` runs all seven and checks each test binary for `test result: ok`
(`scripts/gate.sh`; `just --list` shows the narrower recipes: `test-safe`,
`test-fast`, `test-nodefault`, `test-file <name>`, `lint`, `test-s3`).

**Every change must keep all three feature configurations green** — the builds
compile different code: `memtable_arena.rs` and the mmap paths exist only under
`unsafe-fastpath`, and `src/legacy_onda/` (read-only 0.9.x decoders, default-on
feature `legacy-onda`) and `src/waves08/` (read-only wavesdb decoders, default-on
feature `waves08`) exist only with default features. CI
(`.github/workflows/ci.yml`, GitHub only) runs the same seven commands
through `scripts/gate.sh`, spread over parallel jobs with `GATE_ONLY` and on a
pinned toolchain; raise the pin together with the fixes a newer clippy asks
for.

When scripting the gate, check each test binary for the *presence of*
`test result: ok`, not the *absence of* `FAILED`, and never pipe `cargo test`
through `tail` — it shows only the last binary's result and silently hides a
failure in any earlier one. A known intermittent `unsafe-fastpath` failure
(`read_your_writes`, see `docs/concurrency-and-safety.md`) was masked this way.

Benchmarks (harness lives in `../bench`, compares 4 engines):

```sh
cd ../bench && ./run_bench.sh                  # one-shot side-by-side table
cd ../bench && RUNS=3 ./bench_graphs.sh        # single-config report + CSV
cd ../bench && ./bench_matrix.sh               # 5 key/value-size configs + HTML report
./target/release/onda_bench -ops 1000000 -threads 8   # onda alone (build with
   # cargo build --release --features unsafe-fastpath --bin onda_bench)
```

Benchmark results are **thermally noisy** on this machine (±15–20% run-to-run;
worse after sustained load). Never conclude from one run; compare same-run
ratios between engines, not absolute numbers across sessions. See
`docs/performance.md` for the full methodology and known artifacts.

## Critical invariants (violating any of these is a data-loss bug)

1. **Durability ordering on flush**: SSTable written → `sync_all` on klog+vlog →
   parent-dir fsync (all inside `Writer::finish`) → **the catalog edit appended
   and fsynced to `MANIFEST-EDITS`** (`DbInner::catalog_txn`) → only if that
   returned `Ok` may WAL files be deleted (`wal::remove_wal_files`). Same
   ordering for compaction: edit fsync before input-file deletion.
   Snapshot compaction is a **space optimization and never a durability
   precondition** — nothing keys off a snapshot write. Without
   `CAP_MANIFEST_EDITS` there is no log and `catalog_txn` falls back to the
   pre-2.2 full rewrite (`DbInner::persist_manifest`), which is then the gate;
   the ordering is otherwise identical.
   The one opt-out is `Options::sst_sync_follows_wal` (default off): a flush
   or compaction of a `SyncMode::None` family then skips the table fsyncs,
   and only those — the edit is still fsynced before the WAL goes. It gives
   up exactly this invariant against power loss and is documented as such
   (`docs/concurrency-and-safety.md` § Unsynced tables); never widen it to a
   synced family, to ingestion, checkpoints, part moves or the upgrade.
   Every catalog mutation goes through `catalog_txn`, which publishes **after**
   the durable edit and hands the publish closure a `db::Publish` token. The six
   level-set primitives (`install_handles_l0`, `update_levels`, `install_levels`,
   `remove_bottom_tables`, `insert_bottom_sorted`, `swap_bottom_tables`), the
   `remove_l0_tables`/`publish_flush` halves, the CF-registry insert/remove and
   the partition-rule append/remove all demand that token, so publishing outside
   a transaction does not compile. The one documented exception is
   `DbInner::prepare_capability`, which publishes through a full snapshot
   rewrite because it is the path that turns the edit log on.
2. **Manifest writes are serialized** by `DbInner::manifest_mu`; `Manifest::save`
   is temp-file + fsync + rename + dir-fsync (the dir fsync propagates its
   error). Never write the manifest outside `persist_manifest`. Under 2.2's
   `CAP_MANIFEST_EDITS` the same lock covers edit-log appends *and* snapshot
   compaction, in one critical section: compaction renames a fresh
   `MANIFEST-EDITS` over the live one, so a record appended in between would be
   silently lost. `DbInner::catalog_txn` is the only thing that may append.
3. **WAL batch atomicity**: one frame per committed batch. Replay must never
   surface a partial batch (frame CRC covers the whole payload).
4. **Every stored byte is checksummed**, with **CRC32-C** (Castagnoli,
   `encoding::checksum` via the `crc32c` crate — pinned by the check value
   `"123456789"` → `0xE3069283`): WAL segment headers and frames, SSTable
   blocks and the 96-byte footer, vlog headers and values (per-value CRC
   prefix), manifest (whole-file), edit-log header and every edit record.
   (ondaDB 0.9.x claimed CRC32-C but computed CRC-32/IEEE, and left its SST
   footer unchecksummed; IEEE now exists only in `legacy_onda` to read 0.9
   files.) Blocks, vlog headers and vlog frames are verified **at least once per open
   reader** — never fewer (the first read always checks, and a frame that fails
   is never marked verified), and re-verified on re-open. Adding a new persisted
   structure without a checksum is a regression.
5. **Sequence visibility is gap-free**: readers only see `visible_seq()`;
   `publish_range` advances it only when every lower range has completed. Never
   read at `next_seq`.
6. **Obsolete SSTable deletion goes through `DbInner::remove_sst_file`** so
   checkpoint/backup can pin the file set (`pause_deletions`). A bare
   `fs::remove_file` on an SST is a bug — and so is removing its directory
   (a drop or clear: `DbInner::remove_family_files`) or renaming it away (a
   detach links, commits, then retires the old name).
7. **Comparator stability**: a CF's comparator defines its on-disk order and is
   persisted by name in the CF config blob (TLV tag 1); a name that is neither
   a built-in nor registered in `Options::comparators` refuses the open
   (`preflight_catalog_names`, before anything is written), never falls back to
   `memcmp`. The 8-byte **key-prefix compare trick**
   (used in the memtable, merge iterator, and flush merge) is only valid when
   `Comparator::is_bytewise()` — every prefix shortcut must fall through to the
   full comparison on prefix equality and must be gated on `bytewise`.
8. **Pinned-block lifetime**: the merge iterator returns `key()`/`value()`
   slices borrowed from per-child pinned `Block`s (`pinned_key`/`pinned_val` in
   `iterator.rs`). Key and value pins are separate arrays — the winning value
   may live in a later block than the group key; sharing a pin slot would
   invalidate one of them. Pins are refreshed only on block transitions —
   per-entry `Arc` clones of shared mmaps caused a measured 3× scan regression
   (see `docs/performance.md`).
9. **Rotation protocol**: writers hold `active_writers` for their entire
   `apply_commit`; rotation waits for drain before swapping the memtable. A
   sealed (imm) memtable is immutable — the zero-materialization flush cursors
   depend on it. A rotation that cannot open its next WAL segment does not
   happen (`prepare_rotation` returns the error and fail-stops): a memtable
   never takes a commit without a WAL behind it.
10. **Format-upgrade swap** (`upgrade.rs`): the 0.9 source directory is
   **never written before the swap** (only its `LOCK` is taken, exclusively,
   for the whole run); the rebuild's `MANIFEST` is written last; the swap
   journal is written only **after** verification passed, and it is the only
   thing that may authorize renaming the source. Every crash-recovery branch
   either rolls a *complete* rebuild forward or renames the untouched source
   back — none deletes the source or the backup (only `format_upgrade_keep_backup
   = false` does, after the upgraded database opened). A read-only open writes
   neither a journal nor a 0.9 directory.
11. **A checkpoint or backup is one cut across every family**
   (`DbInner::cut_for_snapshot`, `DB::plan_snapshot`): the commits in the copy
   are a prefix of commit order. Every memtable is sealed inside **one**
   `commit_mu` critical section and the catalog is taken there, under
   `manifest_mu`; the copy is that catalog plus the tables the sealed
   memtables flush to, which each flush reports in its memtable's `FlushSlot`
   from inside its catalog transaction. Never seal or flush the families one
   by one with commits running (a later commit to one family lands in the copy
   without an earlier one to another), never read the copy's tables back out
   of the live catalog after the flushes (a later memtable, an ingestion or a
   compaction is in it by then), and never wait for a flush while holding
   `commit_mu`. The capability word is held (`enable_mu`) from the cut to
   its last flush, because those flushes write under the live word and the
   copy declares the cut's. See `docs/concurrency-and-safety.md` §
   Checkpoint cut.
12. **Position does not order sequences, so "bottom" never proves "nothing
   older".** An ingestion carries the sequence reserved at its start and lands
   at the top of L0 at its finish: a table can sit above newer data and below
   older data. Reads compare sequences. Compaction must too: every removal
   that nothing in the job's own inputs replaces — a bottom tombstone,
   single-delete or expired-value drop, a fold (onto its base or onto no
   base), a bottom filter removal, a bottom range-fragment drop — goes through
   **`FrozenJob::may_remove`**, which allows it only at or below the
   retention floor and only if no source above the inputs (`AboveInputs`:
   memtables, non-input L0 tables, the levels between) holds an older version
   it would uncover. A new kind of removal goes through it too. The sources
   are captured after the retention floor is read, and an ingestion pins the
   floor below its sequence from `start_ingestion` to finish or drop. Excise
   needs neither: the fragment that justifies it stays. See
   `docs/concurrency-and-safety.md` § Versions above a compaction's inputs.

## Conventions

- All on-disk integers little-endian; varints are LEB128 (`encoding.rs`).
- Tests live in-module (`#[cfg(test)]`) plus integration tests in `tests/`
  (`db.rs`, `sst.rs`, `maintenance.rs`, `unified.rs`). Corruption/crash
  regressions get integration tests (see `corrupt_vlog_value_is_detected`,
  `concurrent_manifest_writes_survive_reopen`,
  `backup_consistent_during_compaction` for the pattern).
- Comments explain *why*; keep density similar to surrounding code.
- Performance work: profile first (`sample <pid>` on macOS during a bench
  phase), change one thing, re-measure ≥5 runs, and revert honestly if it
  regresses. Both previous regressions in this repo's history were caught
  this way.

## On-disk format: yoloDB epoch 1

Since 0.10 ondaDB writes **yoloDB format epoch 1** (plan C,
`docs/plans/phase-c-yolodb-convergence/plan.md`): the magics `YOLOST01` (SST
footer), `YOLODBMF` (manifest), `YOLODBED` (edit log), `YOLODBWL` (WAL segment
header), `YOLODBVL` (vlog header) and `YOLODBCF` (config TLV), CRC32-C
everywhere, restart trailers on every data block, codec id 6 for LZ4 (2 and 4
burned), a leading bloom hash tag and the correct FNV-1a-64 basis for unified
CF ids. `src/format.rs` is the single home for every number, each pinned by a
`const` assertion and a golden test (`tests/epoch1_golden.rs` over
`tests/fixtures/epoch1/`; `tests/epoch1_edit_corpus.rs` pins an edit log using
all 13 schema-1 ops and the catalog recovery makes of it, and
`tests/epoch1_wal_corpus.rs` WAL segments in both layouts with what replay
yields; wavesdb vendors both). `tests/epoch1_managed_corpus.rs` pins a
managed catalog (`tests/fixtures/epoch1-managed/`). `tests/ondadb_dir_fixtures.rs` freezes whole
directories (`tests/fixtures/ondadb-dirs/`: both layouts, closed and crashed
with striped WAL tails, prepares committed, aborted and undecided — with and
without range deletes in them) with each
family's scan, for wavesdb's read-only open of an ondaDB directory;
`docs/format-registry.md` mirrors the registry, whose canonical copy is
`spec/registry.md` in `yolodb-format`. Fail closed: malformed bytes are
`Corruption`; an unknown version, flag, capability bit, codec, kind or config
enum value is `UnsupportedFormat`. One capability bit is the exception: a
table whose footer declares the other body profile than its catalog
(`CAP_WAVES08_BODIES` set or missing) is `Corruption`, because no writer
produces a directory of both bodies and no binary could read one.

A 0.9.x directory is **not** readable by the epoch-1 engine. The frozen 0.9
decoders live in `src/legacy_onda/` (default-on feature `legacy-onda`,
decode-only, pinned by `tests/fixtures/legacy-onda/`), and
`legacy_onda::open_read_only` opens a 0.9 database read-only through the
engine. `DB::open` **upgrades a 0.9 directory automatically** (plan C §1.3,
`upgrade.rs`, `Options::format_upgrade` = `Auto` | `Forbid` |
`ReadOnlyLegacy`): a one-for-one transcode into a sibling directory, verified,
then swapped in under a journal that the next open resolves after a crash;
`yolodb upgrade <path>` runs it offline. Never add a 0.9 *encoder* outside a
`#[cfg(test)]` fixture builder.

**The 0.9 readers are deprecated** (announced in 0.23.0, removed in 0.28.0, a
window of five minor versions; `UPGRADE.md`). Until 0.28.0 they are maintained
like the rest: keep `legacy_onda` decode-only and green, and do not remove any
of it early. wavesdb retires its legacy containers on the same schedule.

A **wavesdb** directory is an epoch-1 container with wavesdb 0.8 bodies
(`CAP_WAVES08_BODIES`, plan C step 2c). `Manifest::decode` refuses it as
`UnsupportedFormat` naming wavesdb before checking any other bit: ondaDB never
opens one read-write. `DB::open` with `Options::read_only` dispatches one to
`waves08::open_read_only` (`FormatProfile::Waves08`, family directories
spelled `cf_<name>`, the layout taken from the catalog); a managed-sequence
catalog opens as a **managed read-only database**, with or without
`Options::managed_mode` (`managed::check_open`): `DB::discard_seq` is its
floor, checked at or below the recovered visible sequence, and
`get_at_seq` / `snapshot_at` / `begin_at` read from the floor up. Its decoders live in `src/waves08/` (default-on feature
`waves08`, decode-only, checked against `tests/fixtures/wavesdb-epoch1/`, which
wavesdb itself wrote), and dispatch is on the whole body profile, never one
section or bit at a time. Never add a wavesdb *encoder*.

## Optional format capabilities

Eleven `CAP_*` bits in the manifest's capability word gate the optional
artifacts. Each is **opt-in and one-way**: `DB::enable_format_capabilities`
persists the bit before the first byte using it exists, and from then on the
database is unreadable by a binary that does not implement it
(`CAP_MANAGED_MODE` is the one bit that call refuses: it is taken only by the
open that creates the database). Each SSTable also
declares the subset its bytes use in its footer's capability word.

| Bit | Capability | Turns on |
|---|---|---|
| `1<<0` | `CAP_EXTENDED_RECORDS` | Kind-bearing WAL envelopes and SSTable entries (1.0) |
| `1<<1` | `CAP_MERGE_OPERANDS` | Kind 4, merge operands (1.1); taken automatically when a family with a merge operator is created |
| `1<<2` | `CAP_RANGE_DELETES` | Kind 5, range tombstones and the SSTable aux fragment section (1.2); implies `CAP_EXTENDED_RECORDS` |
| `1<<3` | `CAP_PREFIX_DELTA` | Prefix-delta data blocks (2.1) |
| `1<<4` | `CAP_MANIFEST_EDITS` | The `MANIFEST-EDITS` log (2.2) |
| `1<<5` | `CAP_PERIODIC_AGE` | Durable `last_compaction_time` (0.3) |
| `1<<6` | `CAP_TXN_DECISIONS` | Kinds 16-18, prepared transactions (3.2); implies `CAP_EXTENDED_RECORDS` and `CAP_WAL_FLOOR` |
| `1<<7` | `CAP_MANAGED_MODE` | Managed sequence mode: the manifest's managed-state section (db `0x8`) and edit op 15. Taken by `Options::managed_mode` when the database is created empty, never later; every later open must set the option again |
| `1<<11` | `CAP_WAL_FLOOR` | The unified WAL's replay floor (manifest db section `0x10`, edit op 14); taken by an older `CAP_TXN_DECISIONS` database at its next read-write open |
| `1<<12` | `CAP_PREPARED_RANGE_DELETES` | Kind 5 inside a prepare frame (0.23); implies `CAP_TXN_DECISIONS` and `CAP_RANGE_DELETES`; database-level only (never in a table footer); taken automatically, ahead of validation, by the first `Txn::prepare` holding a range delete — a database that prepares only point writes never carries it |
| `1<<13` | `CAP_VLOG_DICTIONARIES` | A per-table `.vlog` may hold one RFC 8878 zstd dictionary frame (header flag `0x1`) and codec-7 value and group frames (0.24, row V2); table- and database-level; taken automatically when a family is created or altered with `vlog_dictionary_bytes` (tag 36) non-zero — off by default (D-V1) |
| `1<<14` | `CAP_VLOG_GROUPS_PER_TABLE` | A per-table `.vlog` may hold compression group frames (header flag `0x2`), addressed by klog entries flagged `0x08` with `vlog_off u64 \| in_group_off uvarint` in all three entry layouts (0.24, row V2); table- and database-level, needs no `CAP_EXTENDED_RECORDS`; taken automatically with `vlog_group_bytes` (tag 38) non-zero |

The values are **pinned for wavesdb compatibility** and never reused, as are
the record kinds (1 put, 2 delete, 3 single-delete, 4 merge, 5 range delete,
6-15 reserved data kinds, 16-31 transaction control, 32-63 reserved,
`> 63` never assigned). A kind above 63 is `Corruption` — no writer of any
vintage produces it; an assigned kind this binary does not implement is
`UnsupportedFormat`. That split is the whole point of the reservation, and
`src/format.rs` is where it is enforced.

## Where the newer features live

| Feature | Module | Notes |
|---|---|---|
| Merge operators (1.1) | `column_family.rs` (`fold_point_chain`), `iterator.rs` (`resolve_merging_group`), `compaction.rs` (`PendingFold`) | Folding is a space/read optimization, never a correctness requirement; `Options::enable_merge_folding` is its rollout switch |
| Range tombstones (1.2) | `range_tombstone.rs`, `span_index.rs` | A commit holding a span takes `commit_mu` at every isolation level. A span is an interval of its family's comparator everywhere, the unified memtable included: its points are ordered by bytes, its range set by family id and then by that family's comparator (`Memtable::unified`, `RangeTombstoneSet::prefixed`; `docs/concurrency-and-safety.md` § Range fragments). Never compare a prefixed bound, or place a scan bound, in byte order. Tests: `tests/range_delete.rs` (`*_follow*_the_family_comparator`). Tables the unified flush of 0.9.0-0.20.x wrote with fragments cut in byte order are rebuilt at open (`salvage_byte_order_fragments`, `Reader::range_fragments_salvaged`) and loaded with a corrected range summary (`ColumnFamily::load`); 0.9 tables qualify like epoch-1 ones (the upgrade transcodes the rebuilt list), wavesdb tables never. The frozen directories in `tests/fixtures/unified-byte-order-fragments/` were written by commit 7a4f6c5 and by v0.9.1 and cannot be regenerated (`tests/unified_fragment_salvage.rs`). Every level >= 1 is span-disjoint, fragments included: every open checks it from the catalog (`compaction::overlapping_runs`), a read-only open refuses a level that is not as `Corruption`, and a read-write open re-cuts each overlapping run in place at retention floor 0 before serving anything (`repair_overlapping_levels`; wavesdb compat before 0.24 wrote such levels; `tests/span_overlap_repair.rs`) |
| Delete-only excise (1.2) | `excise.rs` | Retires a whole table by catalog edit without reading it |
| Prepared transactions (3.2) | `prepared.rs`, `txn.rs`, `db.rs` | Unified layout only. A prepare may hold range deletes (`CAP_PREPARED_RANGE_DELETES`): spans are reserved in `prepared.rs` (`CfSpans`), probed through `Txn::reservation_hit`, installed by `unified.rs` (`insert_at`) at first sequence + ordinal |
| Pessimistic locking (3.3) | `txn_lock.rs`, `txn.rs`, `db.rs` | Opt-in per transaction (`DB::begin_pessimistic`); point locks only, wait-die, and a snapshot refresh on grant that costs `Snapshot` its read-skew guarantee |
| Group commit (issue #62) | `group_commit.rs` (`CommitQueue`, `Entry`), `txn.rs` (`commit_grouped`, `run_commit_group`, `write_and_install`, `check_group_conflicts`), `unified.rs` and `column_family.rs` (`begin_group`, `GroupWrite`/`CfGroupWrite`), `wal.rs` (`append_frames`; every append to stripe 0) | Allocating point commits group when two or more other committers are inside (otherwise the single-commit path, unchanged); range-delete and managed commits never group. One leader runs a group in one `commit_mu` critical section with one WAL write; see the Known-cost paragraph below and `docs/concurrency-and-safety.md` § Group commit. Tests: `tests/group_commit.rs` (`SIGKILL` crash tests, mid-install crash and unwind via `DB::arm_group_install_fault_for_tests`), `txn::tests::a_group_refuses_conflicts_with_its_own_earlier_members_alone`; bench: `tests/commit_scaling_bench.rs` |
| Managed sequence mode | `managed.rs`, `txn.rs` (`commit_at`, `commit_assigned`), `snapshot.rs` (`snapshot_at`), `manifest_edit.rs` (`SetManagedState`) | The caller assigns every commit sequence; see the section below. Tests: `tests/managed_mode.rs`, `tests/epoch1_managed_corpus.rs` |
| Prefix-delta blocks (2.1) | `sst/mod.rs` (`encode_entry_delta`) | |
| Value-file dictionaries and groups (0.24, row V2) | `value_file.rs` (header, dictionary frame, codec 7, group header, `VlogDictionary` trainer), `sst/writer.rs` (`write_separated`, `adopt_dictionary`, `add_to_group`, the header rewrite in `finish`), `sst/reader.rs` (`read_grouped_into`, `vlog_dictionary`), `sst/mod.rs` (`check_vlog_header`, `decode_entry_in` and the other `*_in` decoders), `column_family.rs` (`value_file_opts`) | Shared with `waves08::blob`, never behind the `waves08` feature. The `.vlog` is sealed (group closed, header rewritten, fsynced) before the klog footer exists. One trainer per flush or compaction job; every table carries its own dictionary copy. Values are copied by compaction, never their pointers. An entry decoder of a table whose footer has bit 14 must be the `*_in(.., grouped = true)` form: the plain ones refuse `0x08`. Tests: `tests/vlog_extras.rs` (every error-table row), `tests/epoch1_vlog_corpus.rs` over `tests/fixtures/epoch1-vlog/` (wavesdb vendors it) |
| Manifest edit log (2.2) | `manifest_edit.rs` | See invariants 1 and 2 |
| PerfContext (0.10) | `perf.rs` | |
| Read profiling (F13) | `read_profile.rs` | DB-wide opt-in aggregate of `PerfContext` counters; off = one relaxed load per read |
| IO classes / rate limiter (0.6) | `ioctrl.rs` | |
| Table open in one read | `table_open.rs` (`TableOpenOptions`, `TableOpenHint`, `TableOpenPolicy`), `sst/reader.rs` (`MetaIo`, `Reader::open_with_options`), `storage.rs` (`open_read_sized`, `is_object_store`, `ReadHandle::knows_size`) | A table on an object store opens sized (no `HEAD`) with one speculative tail read plus at most one top-up (a B+tree: one per level), every block still CRC-checked from whichever read held it; `Options::table_open_tail_bytes` (0 = the old open), a per-family learned hint, kept per table size class (powers of two: metadata grows with the table) and shared by name across the databases leasing one `ReadResources`; it may go below the option after two opens, `table_open_*` in `PerfContext`/`DbStats`. Local tables and mmap untouched. Tests: `tests/table_open_tail.rs` |
| Tailing iterators (0.9) | `tailing.rs` | |
| Live column-family tuning | `tuning.rs` (`ColumnFamilyTuning`, `LiveTuning`, `TuningCell`), `db.rs` (`alter_column_family`, `recompute_periodic_check`), `column_family.rs` (`plan_tuning`, `publish_tuning`, `evict_cached_readers`) | `opts` is the create-time config; every reader of an alterable option goes through `ColumnFamily::tuning()`, once per job (a grep test in `tuning.rs` enforces it), and every encoder through `effective_config()`. Tests: `tests/alter_column_family.rs`, `tests/composition.rs` (`alter_racing_*`, `managed_mode_allows_alter_column_family`) |
| Clear under the unified layout (F5′) | `db.rs` (`clear_column_family`, `DbInner::choose_unified_id`), `unified.rs` (`holds_cf`), `manifest_edit.rs` (`SetCfUnifiedId`) | Every name→id lookup uses the family's **stored** id (`ColumnFamily::id`, `cf_by_id`); `unified::cf_id(name)` is only the default. Tests: `tests/unified_clear.rs`. A clear moves the family's `detached` aside to `detached.clearing-<witness>` before its edit, the witness something the edit changes (`u<old id>` unified, `t<highest table id>` or `none` per-family), and an open removes or restores it by whether the catalog still holds the witness (`clear_journal.rs`; `tests/clear_detached_crash.rs`). A unified clear never keeps its family's id: `u<id>` rests on it |
| 0.9 → epoch-1 upgrade (plan C §1.3) | `upgrade.rs`, `legacy_onda/`, `src/bin/yolodb.rs` | See invariant 10; crash matrix in `tests/format_upgrade.rs` (fault hook: `UpgradeObserver`) |
| Parts and object-store checkpoints (yoloDB 0.24 rows P, Q) | `parts.rs` (`detach_part_inner`, `prepare_detach_dir`, `describe_table`, `part_digest`), `config.rs` (`validate_partition_name`, `PartitionResolver::confined_name`), `upgrade.rs` (`refuse_incomplete_freeze`), `maintenance.rs` (`plan_snapshot`, `CheckpointOptions`) | **Detach links, then commits**: `.detach-incomplete` while linking, links and directory fsynced, marker removed, then one `RemoveTables` (+ always a `SetGlobalSeq(max(part top, DbInner::catalog_global_seq))`, so a crash cannot reopen below the part's sequences; the mark may exceed what disk holds after a crash-reopen, so never skip the op because of it) — never commit first, or the open's orphan sweep deletes the part. A complete `detached/<p>` is never overwritten. Partition names are one path component, checked at rule add, at derived-name stamping and at every part operation. A stamped table's range fragments lie in its partition: a partitioned bottom job clips fragments at partition regions (`PartitionResolver::region_of`, `CompactionOutputBuilder::emit_fragment_tables`; a fragments-only table's `max_key` is its first key), attach stamps by points and fragments (`attach_stamp`) and reads a fragment `end` as exclusive (`spans_overlap`), and a partitioned non-bytewise family refuses range deletes (`tests/partition_fragments.rs`). Freeze writes `.freeze-incomplete` first, `MANIFEST` last; open refuses the marker. The part digest is yoloDB's (`yolodb/part/v1`, fields from the bytes, `min_key` bytes then `content`). A table of wavesdb's bodies hashes the `.blob` files its wavesdb catalog entry references, not a `.vlog` (`native_value_files`; `tests/wavesdb_parts.rs`). No copy carries the instance nonce; a copy reports the prepares undecided at its cut (`omitted_prepares`) or refuses on request. Tests: `tests/detach_crash.rs` (child-process kill per matrix row), `tests/parts.rs`, `tests/object_checkpoint.rs`, `parts::digest_tests` |
| Wide-column entities (F11) | `entity.rs` | Value-level frame shared with wavesdb (`WVE1`); no engine change |
| wavesdb catalogs, read-only (plan C 2c) | `waves08/` (`manifest.rs`, `edit_log.rs` schema 2, `config.rs` JSON) | `waves08::recover_catalog`; tests in `tests/waves08_catalog.rs` |
| wavesdb SSTables, read-only (plan C 2c) | `waves08/block.rs`, `waves08/blob.rs`, `sst/reader.rs` (`FormatProfile::Waves08`, `read_separated_into`), `sst/mod.rs` (`EntryLayout::Waves08`) | Each data block is normalized once, before the block cache, into one ondaDB-shaped layout; no mmap. Separated values resolve from the family blob files (value and group frames) through `Reader::read_separated_into`, the only value-read funnel. Brotli (codec 8, decode-only `brotli-decompressor`) is `waves08/codec.rs`'s; codec 7 (zstd with the file's dictionary) is shared with the common profile since 0.24 and decoded by `value_file.rs`. Neither is ever a `Compression` variant: `Compression::from_codec_id(7)` is `Corruption`. |
| wavesdb WAL replay, read-only (plan C 2c) | `waves08/wal.rs`, `column_family.rs` and `unified.rs` (the `Waves08` replay arms), `db.rs` (`install_waves08_prepares`) | Layouts 3 and 4, legacy and `0xff` envelope frames, checked against the catalog word as wavesdb admits them. wavesdb prepares carry string ids and name their families, so they never enter `RecoveredPrepares`' 16-byte path: `Prepares::finish` resolves them after every generation is read — a commit installs at `commit_seq - span + 1 + ordinal`, an undecided prepare stays invisible and is not registered. A committed spill (kind 19) is `UnsupportedFormat` |
| wavesdb read-only open (plan C 2c) | `waves08/mod.rs` (`open_read_only`), `upgrade.rs` (`open_observed` dispatch), `format.rs` (`FormatProfile::cf_dir_name`), `managed.rs` (`check_open`: a managed catalog is a managed read-only database) | Every fixture scans to wavesdb's own `expected.json` (`tests/wavesdb_epoch1_fixtures.rs`); the directory is left byte-identical apart from `LOCK`; the managed fixture is read at every retained sequence |

**Cross-feature rules live in `tests/composition.rs`**, not in either feature's
own file: a range delete is, for one key, a *deleted base at its sequence* (so a
merge chain's operands above the span survive and fold onto nothing), a
prepare frame carries a merge operand exactly as it carries a put, and a
prepare frame carries a range delete too (`CAP_PREPARED_RANGE_DELETES`):
record `i` installs at the decision's first sequence `+ i`, so the range delete
masks the frame's earlier records and not its later ones, and its span is
reserved against every other writer from the prepare to its decision, across
a crash (`Txn::prepare` itself refuses a range delete covering a point write
of its own transaction, as `commit` does — only a foreign frame holds that
pair). Adding a feature that interacts with an existing one belongs there.

## Known non-goals / out of scope (documented, not missing by accident)

Read replicas, Spooky compaction + Dynamic Capacity Adaptation (classic leveled
is implemented), range compaction, `Serializable` phantom protection (point-read
validation only — documented on `IsolationLevel::Serializable`),
rename/hot-reconfig of column families, write-amp statistics. Also: coordinator
election, consensus and automatic abort for prepared transactions (3.2 is a
*participant* only), **span locks** and phantom protection for pessimistic
transactions (3.3 is point locks only — a range delete in a pessimistic
transaction takes no lock at all; the span a *prepared* range delete reserves
is a registry entry probed at commit, not a lock anyone waits on),
large-transaction private spill, and tiered/lazy-leveling compaction. In
**managed sequence mode**: prepared and pessimistic transactions (both refused
there), and more than one record per key in one commit.

**Two-phase commit (3.2) is implemented** and is no longer a non-goal:
`Txn::prepare` / `DB::commit_prepared` / `abort_prepared` / `list_prepared`,
behind `CAP_TXN_DECISIONS` (which implies `CAP_EXTENDED_RECORDS`), unified
layout only. ondaDB is a **participant**,
never a coordinator — it holds durable prepared state and resolves it by a
stable external id; election, consensus and timeout decisions are ayu's layer,
and **nothing is ever aborted automatically**. Two consequences bind every
change to the write path: every commit now takes `commit_mu` and probes the
reservation registry (phase rule 5 — including the single-op `put`/`delete`
path, which took no lock before), and a unified WAL generation may not be
unlinked while a prepare or a not-yet-durable decision lives in it. A prepared
transaction may hold **range deletes** (`CAP_PREPARED_RANGE_DELETES`): the
registry (`prepared.rs`) keeps each family's reserved spans sorted by start
under that family's comparator, beside the point map, under the same mutex and
decided under the same `commit_mu`, so the rule-5 probe answers "is this key
inside a reserved span" and "does this span touch a reservation" for every
commit path. Three rules bind a change here: a prepare holds a **writer slot**
from its append to the pin of its generation (`UnifiedStore::writer_slot` —
rotation takes no `commit_mu`), and a decision holds one, taken **before** the
registry lock, from before its append to its tombstone
(`UnifiedStore::decide_in`; a slot waits out the stall a flush's sweep must
end, and a flush's sweep takes the registry lock); a drop or clear decides "no prepare names this
family" and marks it retiring under `commit_mu`
(`DbInner::retire_unless_prepared`), where `Txn::prepare` refuses a retiring
family, in the lock order `cf_lifecycle_mu` → `commit_mu` → `manifest_mu`;
and no path may skip a record of a prepare frame, because record `i` installs
at the decision's first sequence `+ i` in both installers. Not covered:
ingestion and `attach_part` do not probe the registry. See
`docs/concurrency-and-safety.md` § Prepared transactions.

**The replay floor** (`CAP_WAL_FLOOR`, `docs/formats.md` § Replay floor)
keeps such a kept generation from bringing back what a flush already wrote:
replaying it whole resurrected keys whose tombstone compaction had since
dropped. Every unified flush's catalog edit raises `wal_floor` to the lowest
generation of any *other* unflushed memtable (computed under `manifest_mu`,
because flushes finish out of order), and below it replay reads control
records only. Two rules follow for the write path: a flush's edit is the only
place the floor moves, and a commit decision and its memtable insert share
one writer slot (`UnifiedStore::decide_in`) — split across a rotation,
the floor would pass the decision while its records sat in an unflushed
memtable. An open appends at `max(newest segment + 1, wal_floor)`, never
below the floor: a checkpoint or backup carries the floor but no segment.
Tests: `tests/composition.rs` (`pinned_generation_replay_*`,
`a_commit_decision_below_the_floor_installs_nothing`,
`a_checkpoint_appends_at_its_floor`).

**Known cost, measured:** rule 5 is free for a single writer but cost **~3×
write throughput at 8 concurrent writers** (`bench-results/3.2/2026-08-30/`),
because `commit_mu` is held across the whole apply and the three low isolation
levels never took it before. Do not "fix" this by moving the reservation check
outside the lock — that is the TOCTOU the rule exists to close. Shrinking the
critical section is RV-M3's job.

**Group commit (issue #62) amortizes the lock instead of shrinking it.** An
allocating point commit that finds two or more other committers inside
queues for a leader, which runs a whole group of commits inside one
`commit_mu` critical section — every check of every commit still under the
lock, in the same order — with one WAL write for the group; with fewer, it
takes the single-commit path as before (`group_commit.rs`,
`Txn::commit_grouped`, `run_commit_group`; `docs/concurrency-and-safety.md`
§ Group commit). Four rules bind later changes: a new commit-time check goes
into `run_commit_group` as well as `commit_assigned`, in the same position; a
validating check that reads the store must also look at the writes of the
commits ahead of it in the group (`Txn::check_group_conflicts` does this for
`peek_seq`), because none of the group is installed while it is validated;
every non-`Full` WAL append goes to stripe 0 (one stream in commit order),
so any failed frame write poisons the database and every write path
re-checks poison after taking `commit_mu`; and a group whose install unwinds
is not published and poisons the database.
Single-op `DB::put`, 100 B values, `SyncMode::Interval`, medians of 5 runs
interleaved with 0.23.7 (`tests/commit_scaling_bench.rs`, release,
`unsafe-fastpath`, on a RAM disk because sibling sessions saturated the SSD;
ops/s, before → after; `bench-results/group-commit/2026-12-27/`):

| layout, WAL buffer | 1 thread | 2 | 4 | 8 |
|---|---|---|---|---|
| per-CF, off | 320k → 313k | 225k → 226k | 196k → 263k | 189k → **380k** (2.01×) |
| unified, off | 293k → 298k | 218k → 218k | 181k → 254k | 183k → **372k** (2.03×) |
| per-CF, 256 KiB | 1347k → 1356k | 1000k → 1049k | 545k → 550k | 342k → **596k** (1.74×) |
| unified, 256 KiB | 1123k → 1153k | 894k → 916k | 466k → 525k | 362k → **595k** (1.64×) |

No configuration is more than 2.3 % below 0.23.7 at any thread count. Two
designs were built and rejected on measurement: a parallel install phase
(owners inserting their own records inside the leader's section: 30-50 %
slower at 4-8 writers) and grouping from the second writer (two writers
never form a group; ~30-45 % slower than the plain lock handoff they now
use). Genuinely conflicting writers still validate serially — that is
RV-M3's.

**Managed sequence mode is implemented** (`Options::managed_mode`,
`CAP_MANAGED_MODE`, `managed.rs`) and is no longer a non-goal: the caller
assigns every commit sequence (`Txn::commit_at`), reads at any sequence it
still retains (`DB::snapshot_at` / `begin_at` / `get_at_seq`), and moves a
durable discard floor (`DB::set_discard_seq`). It is wavesdb 3.1's managed
mode in the common profile, with wavesdb's catalog bytes. Six rules bind
every later change:

1. **Nothing in a managed database allocates a sequence.** A new write path
   either commits through `Txn::commit_assigned(Some(seq))` or starts with
   `DbInner::refuse_if_managed`. Admission is `commit_mu` plus
   `check_admission`, and publication is `observe_seq(seq)` — which is safe
   only because no `reserve_seq`/`publish_range` caller exists beside it.
2. **One sequence per commit, one record per key.** Every record of a managed
   commit carries the admitted sequence, so anything that would put two
   versions of one key in one commit must be refused before the WAL
   (`check_single_sequence`, `check_own_range_overlap`). Overlapping range
   deletes in one commit are allowed: they delete their union at the one
   sequence, which holds only while `fragment_spans` deduplicates a
   fragment's sequences.
3. **What history is dead is `DbInner::retention_floor()`**, never
   `oldest_snapshot()` read directly: compaction's collapse, tombstone and TTL
   drops, folding, the density pickers and excise all go through it, and it
   reads the discard floor *before* the snapshot registry. No pin is ever
   below it: a reader checks the floor and registers in one critical section
   of the registry (`pin_at`), the same one in which `set_discard_seq` finds
   no pin below the new floor and turns readers away (`raise_reader_floor`).
   Span-index pruning is the one deliberate
   exception, and `SpanIndex::horizon` is what makes that safe for a
   transaction begun below the visible sequence: below it, point writes are
   validated against the range tombstones in the tree
   (`Txn::check_span_horizon`), and a transaction holding a range delete
   conflicts.
4. **The floor is durable before it is used.** `set_discard_seq` stages
   `discard_durable`, commits a `SetManagedState` edit through
   `catalog_txn_built`, and only then moves the word readers and compaction
   consult.
5. **The catalog never names a commit a crash could take back.**
   `last_managed_commit` and a managed snapshot's `global_seq` are
   `ManagedState::committed_durable`, never `visible_seq()`: the highest
   commit that returned `Ok` (`note_committed`, so a commit that failed
   after admission is not in it) as read **before** a flush and fsync of
   every WAL segment that then succeeded (`DbInner::sync_admitted`, called
   before `manifest_mu`, never under it). A new catalog write that must
   name a newer commit calls `sync_admitted` first; one that does not just
   records the watermark.
6. **A managed segment is one WAL stream** (`Wal::open_ordered`), so a torn
   tail drops a suffix of what was admitted. Replay still reads every
   stripe a segment has. Across the logs of the per-family layout nothing
   orders the tails; that hole is documented
   (`Options::managed_mode`), not closed.

Refused in this mode, each with its reason in
`docs/concurrency-and-safety.md` § Managed sequence mode: `Txn::commit` and
the single-op writes, ingestion, `attach_part_by_ref`, `attach_part` of a
table above the discard floor, prepared transactions,
pessimistic transactions, `commit_at` below `Snapshot` isolation, and
`migrate_to_unified`. Tests: `tests/managed_mode.rs`,
`tests/epoch1_managed_corpus.rs`, and the cross-feature rules in
`tests/composition.rs` (`managed_*`, `a_managed_*`,
`a_historical_writer_below_the_span_index_is_validated_against_the_tables`).
The crash tests in `tests/managed_mode.rs` kill a child process
(`managed_crash_helper`, `run_crash`) with the database open; a test that
only drops the handle is not a crash test, because `Drop` closes.

**S3 tiering (P7, behind the `s3` feature)** is implemented: `S3Storage`
(`storage_s3.rs`) is a no-mmap `Storage` backend that reads SSTable blocks with
HTTP range GETs (fronted by the block cache — a cold block is one GET, a warm one
none) and writes objects with single-shot PUTs. A `TierDef::s3(...)` tier plugs
into the existing part-mover/flip protocol unchanged. Every published-table
removal (compaction inputs, FIFO eviction, drop, clear) goes through
`DbInner::retire_table_files`, which deletes on the table's own tier through
its `Storage` and never on a shared tier; `sweep_move_orphans` lists and
deletes through each tier's `Storage`, so crash-mid-move residue on S3 is swept
at open. Remaining gap: a crash between a compaction's catalog edit and its
input delete leaves inputs whose ids the manifest no longer knows, and the sweep
deletes unknown ids on the default tier only (a named tier's root may hold files
this database does not own) — storage only, reads are never affected.
ondaDB needs **no internal object CAS**: part objects use unique, never-reused ids
(one writer per key) and the commit point is the *local* manifest's fsync+rename,
not an S3 object — CAS on a shared S3 pointer is ayu's layer, not the engine's.
S3 tests are gated by `ONDADB_S3_ENDPOINT` (see `storage_s3.rs` / `tests/s3_tier.rs`).
Full feature guide: `docs/parts-and-tiers.md`.
