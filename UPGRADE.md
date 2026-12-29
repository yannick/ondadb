# Upgrading ondaDB

This guide covers moving an application and its databases from ondaDB
**0.9.x** to **0.24.x**, the yoloDB parity line. It is about what you have to
do; `CHANGELOG.md` has the full list of what changed and why.

| From | To | On-disk format | What you do |
|---|---|---|---|
| 0.9.x | 0.24.x | 0.9 → yoloDB epoch 1 (breaking) | Plan the one-time upgrade below; fix the API breaks. Upgrade before 0.28.0, which no longer reads 0.9 |
| 0.10.x | 0.24.x | unchanged, plus one capability bit taken at open | Read [Rollback](#rollback-and-mixed-versions) before you deploy |
| 0.20.x | 0.24.x | unchanged; two new one-way bits, taken only by features you use | Add arms for three new `OndaError` variants and the new `DbStats` fields ([API changes](#2-api-changes)); read [Range deletes in the unified layout](#range-deletes-in-the-unified-layout-0230) if it applies |
| 0.23.x | 0.24.x | unchanged; two new one-way bits, taken only if you turn on value-file dictionaries or groups | Re-export any part digests you stored; add the new struct fields; read [Upgrading to 0.24](#upgrading-to-024) |
| 0.24.x | 0.24.y | unchanged | Nothing |

## In short

1. A 0.9.x database is **rebuilt into the new format the first time 0.20
   opens it read-write**. It is verified first, and the old directory is kept
   as a backup. Budget the free space and time it needs.
2. After that first open, **no 0.9.x binary can read the database**. Keep the
   backup until you are sure you will not roll back.
3. A database with prepared transactions takes `CAP_WAL_FLOOR` at its first
   0.20 read-write open, after which **0.10.x binaries refuse it too**.
4. A handful of public APIs changed shape; the compiler finds all of them.
5. ondaDB 0.20 and wavesdb 0.20 share format epoch 1; which directories each
   opens read-write is in [wavesdb interoperability](#wavesdb-interoperability).

## 1. The format change (0.9.x → epoch 1)

0.10.0 moved ondaDB onto **yoloDB format epoch 1**, the format ondaDB and
wavesdb share. Every magic, checksum and header changed:

- CRC32-C everywhere. 0.9 documented CRC32-C but computed CRC-32/IEEE.
- New magics: `YOLOST01`, `YOLODBMF`, `YOLODBED`, `YOLODBWL`, `YOLODBVL`,
  `YOLODBCF`.
- A checksummed SST footer, headers on WAL segments and value logs, and a TLV
  config blob.

Nothing in a 0.9 directory can be read in place. `docs/formats.md` is the
byte-level reference.

### What happens on first open

With the default `Options::format_upgrade = FormatUpgrade::Auto`,
`DB::open` on a 0.9 directory:

1. takes the source's `LOCK` exclusively and **never writes to the source**;
2. rebuilds it in a sibling directory, `.<name>.yolo-upgrade-<nonce>/`.
   Every table is transcoded one-for-one (same id, level, partition and age
   stamps; tombstones, merge operands, TTLs and range deletes copied as they
   are), and the WAL tail becomes L0 tables;
3. verifies the rebuild against the source (`FormatUpgradeVerify::Scan` by
   default: entry counts, maximum sequence and a streaming compare);
4. swaps it into place with two renames under a durable journal, keeping the
   old directory as `.<name>.pre-yolo-<nonce>/`;
5. opens the result normally. `DB::last_format_upgrade()` returns an
   `UpgradeReport` (bytes, duration, backup path, counts).

A crash at any step is finished or rolled back by the next open. Any failure
before the swap leaves the 0.9 directory byte-identical.

### Before you deploy

- **Free space.** The rebuild needs roughly the database's size again, next
  to it, on the same filesystem. Too little is `Io(StorageFull)`, raised
  before anything is written.
- **Time.** The rebuild reads and writes every byte, and the default verify
  reads both copies again. On a large database, run it offline:

  ```sh
  yolodb upgrade /var/lib/app/db               # same protocol, with progress
  yolodb upgrade /var/lib/app/db --verify counts   # faster, weaker verify
  ```

  `yolodb` needs none of your merge operators, because operands are copied,
  never folded.
- **Directory layout.** The swap renames the database directory inside its
  parent, so it refuses a directory that is a **mount point** or a
  **symlink**. If your container mounts a volume *at* the database path, move
  the database into a subdirectory first (for example `<volume>/db`) and
  point the application there.
- **Refused cases** (`OndaError::FormatUpgradeUnsupported`, nothing
  written):
  - tables on a named tier or an object store. Demote them to the default
    tier with 0.9 first;
  - unresolved prepared transactions. Commit or abort them with 0.9 first.

### Choosing the behaviour

| `Options::format_upgrade` | Effect on a 0.9 directory |
|---|---|
| `Auto` (default) | Upgrade as above, then open |
| `Forbid` | `UnsupportedFormat`, nothing written. Use it where an unattended upgrade is not acceptable |
| `ReadOnlyLegacy` | Open it read-only as it is, through the frozen 0.9 decoders |

A read-only open never upgrades. `Options::format_upgrade_keep_backup = false`
deletes the backup once the upgraded database has opened. Leave it `true`
until you have stopped needing a rollback.

The 0.9 decoders live behind the default-on cargo feature `legacy-onda`. If
you build with `default-features = false`, a 0.9 directory is a hard
`UnsupportedFormat`, with no upgrade and no read-only open. Keep the feature on
until every database has been upgraded.

### Deprecated: the 0.9 readers are removed in 0.28.0

The 0.9 decoders are deprecated as of **0.23.0** and will be removed in
**0.28.0**, five minor versions later. With them go everything that reads a
0.9 directory: the automatic upgrade on open, `yolodb upgrade`,
`FormatUpgrade::ReadOnlyLegacy`, `legacy_onda::open_read_only` and the
`legacy-onda` feature itself. From 0.28.0 a 0.9 directory is
`UnsupportedFormat` in every build.

What to do before then: open each 0.9 database once read-write with any
release from 0.10.0 to 0.27.x, or run `yolodb upgrade <path>` on it. That is
the whole migration; an upgraded directory needs nothing further, and a
database you only read through `ReadOnlyLegacy` has to be upgraded too. A
read-only open of a 0.9 directory prints one line to stderr saying so.

wavesdb retires its legacy 0.8 containers on the same schedule (the two
engines share the minor version), so 0.28.0 reads and writes epoch 1 only in
both.

## 2. API changes

All of these are compile errors or `Result`s the compiler makes you handle.
None changes behaviour silently.

| Was (0.9.x) | Now | Since |
|---|---|---|
| `Compression::from_u8(u8) -> Option<_>` | `Compression::from_codec_id(u8) -> Result<_>` and `Compression::codec_id()`. LZ4 is stored as id **6**; ids 2 and 4 are refused | 0.10.0 |
| `ColumnFamilyConfig::decode(&[u8]) -> ColumnFamilyConfig` | returns `Result<ColumnFamilyConfig>` (strict decode) | 0.10.0 |
| `Wal::open` / `Wal::replay` by generation number | take a `wal::SegmentId` | 0.10.0 |
| — | new error variant `OndaError::FormatUpgradeUnsupported` (code `-17`). An exhaustive `match` on `OndaError` needs an arm | 0.10.0 |
| a family could name only a built-in comparator | `Options::comparators` registers custom ones by name. A name that is neither built-in nor registered refuses the open (`InvalidArgs`), before anything is written | 0.10.2 |
| `flush_memtable` under the unified layout flushed nothing | it seals the shared memtable and waits for its flush | 0.20.0 |
| `close` on a read-only handle with unresolved prepares returned `Busy` | it closes; the prepares stay on disk for the next writer | 0.20.0 |
| — | new error variants `OndaError::ManagedMode` (`-19`), `SequenceRejected` (`-20`) and `HistoryDiscarded` (`-21`), returned only by the managed-sequence API. An exhaustive `match` on `OndaError` needs arms | 0.23.0 |
| — | `DbStats` gained five `managed_*` counters. A struct literal without `..Default::default()` needs them | 0.23.0 |

A family with a custom comparator must register it in `Options::comparators`
under the same name on **every** open, as with `Options::merge_fns`.

## 3. Behaviour changes worth checking

- **Comparators (0.10.1).** `case_insensitive` now breaks ties on the raw
  bytes, so `"K10"` and `"k10"` are two adjacent keys, no longer one.
  `int64` is now a total order when key lengths are mixed. The byte format did
  not change; only data that was already misordered is affected:
  - a `case_insensitive` family holding two spellings of one key;
  - an `int64` family mixing negative 8-byte keys with keys of other lengths.

  If you have either, scan the family into a fresh one.
- **Clear under the unified layout (0.10.0)** now works (it was refused). The
  cleared family takes a fresh unified id. It is refused with `Busy` while a
  prepared transaction names the family.
- **Dropping or clearing a family** now waits for, and fences off, its
  in-flight rotation, flush and compaction (0.10.1). `flush_memtable` through
  a dropped family's handle returns `NotFound`.

## 4. Capabilities: one-way switches

Optional format features are capability bits in the manifest
(`AGENTS.md` § Optional format capabilities). Each is **opt-in and one-way**:
once a database has a bit, a binary that does not implement it refuses the
database as `UnsupportedFormat`. The upgrade itself takes no new bits beyond
what the 0.9 database already had, with one exception, below.

**`CAP_WAL_FLOOR` (bit 11, 0.20.0).** The unified WAL's replay floor. It
fixes data that a prepare-pinned WAL generation brought back after
compaction had deleted it. A database with `CAP_TXN_DECISIONS`, i.e. one that
has used prepared transactions, takes this bit **automatically at its first
read-write open by 0.20**. Until then it replays as before and logs a warning
if it recovers a prepare from an older generation. After that, 0.10.x
binaries refuse the database. A database that never used prepared
transactions is not affected.

**`CAP_MANAGED_MODE` (bit 7, 0.23).** Managed sequence mode: the caller
assigns every commit sequence. Nothing takes this bit for you — only
`Options::managed_mode` on the open that **creates** a database does, and an
existing database with data can never become managed (nor a managed one
ordinary). A managed database must be opened with the option every time, and
a binary older than this one refuses it as `UnsupportedFormat`. A managed
database writes each WAL segment as one stream in every sync mode, and
`set_discard_seq`, close, checkpoint and backup fsync the WAL before they
write the catalog, whatever the family's `SyncMode`; under the per-family
layout a recovered history that is a prefix across families needs
`SyncMode::Full` or the unified layout. See
`docs/concurrency-and-safety.md` § Managed sequence mode.

**`CAP_PREPARED_RANGE_DELETES` (bit 12, 0.23).** A second one-way door, and
this one opens **only if you walk through it**: the first `Txn::prepare` of a
transaction that holds a range delete takes the bit, durably, before it writes
the prepare frame. Opening a database with 0.23 does not take it, nor does
preparing point writes, nor a range delete committed without a prepare. Once
it is set, 0.20–0.22 binaries (and wavesdb before its matching release)
refuse the database as `UnsupportedFormat`, for good — the bit stays after
every such prepare is decided. It is taken ahead of the prepare's validation,
so a prepare that then fails with `Conflict` has still set it. Before 0.23
such a prepare was refused with `InvalidArgs`; code that relied on that
refusal to keep range deletes out of prepared transactions must now check for
itself. `DB::enable_format_capabilities(CAP_PREPARED_RANGE_DELETES)` takes the
bit ahead of time (it implies `CAP_TXN_DECISIONS`, `CAP_RANGE_DELETES`,
`CAP_EXTENDED_RECORDS` and `CAP_WAL_FLOOR`); the automatic path still needs
`CAP_TXN_DECISIONS` and `CAP_RANGE_DELETES` enabled by hand first, as a
prepare and a range delete each always did.

**`CAP_VLOG_DICTIONARIES` (bit 13) and `CAP_VLOG_GROUPS_PER_TABLE` (bit 14),
0.24.** Dictionaries and compression groups in a table's own `.vlog`. Like
bit 12, they open only if you walk through them: creating or altering a family
with `vlog_dictionary_bytes` or `vlog_group_bytes` non-zero takes the bit.
After that, 0.23 binaries and wavesdb before 0.24 refuse the database as
`UnsupportedFormat`. Setting the option back to zero keeps the bit. See
[Upgrading to 0.24](#upgrading-to-024).

## Rollback and mixed versions

- **Back to 0.9.x after an upgrade.** Stop the application, move the upgraded
  directory aside, rename `.<name>.pre-yolo-<nonce>/` back to `<name>`, and
  start the 0.9 binary. Writes made after the upgrade are not in the backup.
  Without the backup (`format_upgrade_keep_backup = false` or
  `--no-backup`), there is no way back: 0.9 cannot read epoch 1.
- **Back to 0.10.x from 0.20.** Possible only for a database that has not
  taken `CAP_WAL_FLOOR`, i.e. one that never used prepared transactions.
- **Back to 0.20–0.22 from 0.23.** Possible only for a database that has not
  taken `CAP_PREPARED_RANGE_DELETES`, i.e. one that never prepared a
  transaction holding a range delete. `DB::format_capabilities() & (1 << 12)`
  answers it.
- **Back to 0.23 from 0.24.** Possible only for a database that has not
  taken bit 13 or 14 (`DB::format_capabilities() & 0x6000 == 0`). Part
  digests recorded by 0.24 do not match what 0.23 exports.
- **Never run two versions against one directory at once.** The `LOCK` file
  prevents it within one host; do not share a directory across hosts.
- **Rolling deploys.** Upgrade the binary everywhere before you rely on a
  0.20-only capability. Where an unattended upgrade is not acceptable, deploy
  with `FormatUpgrade::Forbid`, then run `yolodb upgrade` per database in a
  maintenance window.

## wavesdb interoperability

From 0.20.0, ondaDB and wavesdb 0.20.0 write the same epoch-1 format and agree
on every cell of the `yolodb-format` cross-engine harness, handoffs included:

- an ondaDB directory opens read-write in wavesdb 0.20;
- a wavesdb 0.20 database created with `FormatCompat` (epoch 1 as specified,
  ondaDB's bodies) opens read-write in ondaDB;
- a wavesdb 0.20 database in its default format (epoch-1 containers with
  wavesdb's own bodies, `CAP_WAVES08_BODIES`) opens in ondaDB **read-only
  only**, via `Options::read_only` (decoders behind the default-on feature
  `waves08`). A read-write open refuses it as `UnsupportedFormat` naming
  wavesdb;
- a wavesdb directory still in the legacy 0.8 containers does not open in
  ondaDB at all. Let wavesdb 0.20 convert it first;
- prepared transactions resolve across engines: either can commit or abort a
  prepare the other wrote — from 0.23, with wavesdb's matching release, a
  prepare holding range deletes too (`CAP_PREPARED_RANGE_DELETES`; both
  engines must implement the bit before either writes one).
- from 0.24, with wavesdb 0.24: a part detached, frozen, exported or
  published by either engine attaches, opens, mounts by reference and digests
  identically in the other, and a family with value-file dictionaries or
  groups (bits 13, 14) is read and written by both.

## Upgrading to 0.24

0.24 adds yoloDB 0.24's rows P (parts), Q (object-store checkpoints) and V2
(value-file dictionaries and groups), plus group commit. The on-disk format
is unchanged unless you turn on a value-file extra (below). A 0.23 database
opens in 0.24 with nothing to do, and stays readable by 0.23 until it takes
bit 13 or 14. Check these points before you deploy.

### Part digests change

**Every digest `export_part` returns differs from 0.23's.** The digest is now
yoloDB's, the same in ondaDB and wavesdb for the same bytes. It uses the
preamble `yolodb/part/v1` (was `ondadb/part/v1`), and every field is read
from the table's bytes. Tables are ordered by `min_key` as bytes, then by
content hash.

If you stored digests, for deduplication, as object names or as receipts,
re-export the parts with 0.24 and replace them. Do not compare a 0.23 digest
with a 0.24 one.

### Two new one-way capability bits (13 and 14)

`format::KNOWN_CAPS` is `0x78FF` (was `0x18FF`, kept as `KNOWN_CAPS_0_23`).

- **Bit 13:** `CAP_VLOG_DICTIONARIES`, zstd dictionaries in a table's own
  `.vlog`.
- **Bit 14:** `CAP_VLOG_GROUPS_PER_TABLE`, compression groups in a table's
  own `.vlog`.

Both are off by default. Creating or altering a family with
`vlog_dictionary_bytes` (tag 36) or `vlog_group_bytes` (tag 38) non-zero
takes the bit, durably, before the first byte that uses it.

**From then on, every 0.23 binary refuses the database** as
`UnsupportedFormat`, and so does every wavesdb release before 0.24. Turning
the option off again keeps the bit. Leave both options at zero until every
binary that may open the database is 0.24.

A klog block or a config codec field holding codec id 7 is now `Corruption`,
not `UnsupportedFormat`: no writer puts it there.

### Public structs gained fields

A struct literal without `..Default::default()` stops compiling:

| Struct | New fields |
|---|---|
| `ColumnFamilyConfig` | `vlog_dictionary_bytes`, `vlog_dictionary_train_bytes`, `vlog_group_bytes` (`usize`, 0 = off) |
| `ColumnFamilyTuning` | the same three, as `Option<usize>` (alterable live) |
| `sst::WriterOptions` | `vlog: ValueFileOptions` (`Default` writes neither extra) |
| `ObjectCheckpointOptions` | `refuse_undecided_prepares` |
| `ObjectCheckpoint` | `omitted_prepares` |

New APIs; nothing existing changed signature:

- `DB::checkpoint_with` and `DB::backup_with`, with `CheckpointOptions` and
  `CheckpointReport`;
- `DB::detach_part_observed`, `DetachPhase*`;
- `DETACH_INCOMPLETE_MARKER`, `FREEZE_INCOMPLETE_MARKER`,
  `PART_DIGEST_PREAMBLE`;
- `config::validate_partition_name`;
- `value_file::VlogDictionary`.

### Detach, attach and freeze

- **A detached part's directory is never overwritten.**
  - Detach now links the files into `detached/<partition>` first, then
    commits.
  - A directory that already holds a complete part refuses the detach with
    `Exists`.
  - A directory still marked `.detach-incomplete` is debris from a crash: the
    next detach clears it, and `attach_part` refuses it.
  - An empty directory counts as absent.
- **`detach_part` refuses a part with a table on any named tier**, not only a
  shared one. Call `move_part_to_default_tier` first.
- **Partition names** must be 1–255 bytes of UTF-8 with no `/`, `\` or NUL,
  and must not be `.` or `..`.
  - New rules and part-operation arguments are checked (`InvalidArgs`).
  - A name returned by a derived scheme that fails the check fails the
    compaction that would stamp it.
  - Rules from before 0.24 keep working for compaction and can still be
    removed. The part mover skips their parts.
- **Attach is stricter before it copies anything:**

  | Case | Now |
  |---|---|
  | an entry not named `<id>.klog` (decimal, no leading zero) | ignored |
  | a directory holding `.detach-incomplete` | refused |
  | a table of wavesdb's native body profile | `UnsupportedFormat` |
  | a table using a capability the database has not enabled | `UnsupportedFormat` (0.23 catalogued it). Call `enable_format_capabilities` first |
  | a table whose `.vlog` is missing or too short for its entries | `InvalidArgs` |

- **Attach stamping:** a table is stamped with a partition only when it lies
  wholly inside it. Under `CAP_PERIODIC_AGE`, `attach_part` stamps
  `last_compaction_time` with the attach time, so periodic compaction
  revisits the copy.
- **`attach_part_by_ref`** also checks the claimed `klog_size`. It refuses an
  object already mounted in any family of the database, or named twice by
  the part, with `Exists`.
- **Freeze** writes `.freeze-incomplete` first and removes it after the
  `MANIFEST`.
  - `DB::open` refuses a directory holding the marker (`InvalidArgs`).
  - A retry into that directory completes the freeze.
  - A directory holding a `MANIFEST` and no marker refuses the freeze with
    `Exists`.

- **Moves write a local destination through `<name>.move-tmp`**, renamed into
  place, and a deletion that was queued before a part moved back no longer
  takes the moved-back copy. A crash can leave a `.move-tmp` file; the next
  read-write open removes it.

### Checkpoints and backups (D-Q1)

- **No copy carries the instance nonce any more**: local checkpoints,
  backups, frozen parts and object-store checkpoints. A copy that declares a
  shared tier mints its own nonce, so it never publishes under its source's
  object names. `restore_from_object_store` clears a nonce an older
  checkpoint still carries.
- **Undecided prepared transactions at the cut are reported, not silently
  dropped.**
  - A copy still proceeds without them, as before.
  - `checkpoint_with` / `backup_with` return their ids in
    `CheckpointReport::omitted_prepares`, and `ObjectCheckpoint` reports them
    the same way.
  - Set `refuse_undecided_prepares` to get `Busy` instead.
  - `checkpoint` and `backup` behave as in 0.23.

### Group commit and the WAL

- **Every WAL append not under `SyncMode::Full` now goes to stripe 0**, one
  stream in commit order. A process crash with a WAL buffer therefore loses a
  suffix of the commits, never an arbitrary subset. The other stripe files
  are still created and replayed, and the bytes are unchanged, so 0.23 opens
  a directory 0.24 wrote.
- **Any failed or partial WAL frame write now poisons the database**, in
  every sync mode: a commit's, a group's, a prepare's or a decision's.
  Before, only a failed buffered flush or fsync did. A storage error you used
  to see as one failed commit now fail-stops the handle. Reopen to recover.
- Contended commits (three or more committers) share one `commit_mu`
  section, one WAL write and, under `Full`, one fsync. No API changes.

### Clearing a family

`clear_column_family` now flushes the family before its catalog edit. A clear
of a family with a large memtable therefore takes longer. Commits to the
family that arrive during the clear fail with `NotFound`, as through a stale
handle.

A clear also takes the family's detached parts with it across a crash
(ondaDB #94; yoloDB `epoch1.md` § A clear's detached parts, yolodb-format #50
and #52). Before its edit it renames `<cfdir>/detached` to
`detached.clearing-<witness>`, and the next read-write open either removes
that journal (the clear committed) or renames it back (it did not), so a
reopen holds the cleared family without its parts or the old family with
them, never both. What to check:

- **Part operations racing a clear are refused.** A `detach_part`,
  `attach_part`, `attach_part_by_ref` or ingestion that waited for a clear
  finds the family retiring and fails with `NotFound`, as through a stale
  handle; retry it against the new incarnation if you meant to.
- **A `detached.clearing-*` directory is the engine's.** Do not remove or
  rename it by hand. Two of them in one family, or one that would be renamed
  back beside a live `detached/`, is `Corruption` at open. A read-only open
  leaves it alone.
- **Settle a crashed clear with 0.24 before rolling back.** An older binary
  does not know the journal: after a crash inside a clear it neither removes
  the parts nor puts them back. Open the directory read-write once with 0.24
  (or with wavesdb 0.24, which resolves the same journal) first.
- A drop still removes its directory, `detached/` included, after its edit;
  a crash in between leaves an unowned directory on disk. That is a known
  gap, storage only.

### Range deletes, partitions and comparators

- **A partitioned family whose comparator is not bytewise refuses range
  deletes, in both directions.** `delete_range` on such a family is
  `InvalidArgs`, and so is adding a partition rule to a family that already
  holds range tombstones. Its partitions have no byte bounds a fragment could
  carry, so a stamped part could otherwise carry fragments past its partition.
  Bytewise families are unaffected.
- **A stamped table's range fragments lie in its partition.** Compaction now
  clips fragments at partition regions, and pieces outside an output's
  points go to fragments-only tables of their own region. Through 0.23, a
  part detached while a snapshot or a discard floor kept a fragment at the
  bottom could carry it past its partition and delete keys of the database it
  was attached to. Parts exported by 0.23 under those conditions should be
  re-exported from 0.24.
- **Point reads no longer return a version a range delete removed** below a
  level's first table: such fragments now get a fragments-only table.
- **Every level ≥ 1 must be span-disjoint, fragments included** (yoloDB
  epoch1.md, the spec rule from yolodb-format #47). A level that breaks it
  (wavesdb's compat writer before 0.24 could produce one) is repaired by the
  next read-write open, before it serves anything, and refused as
  `Corruption` by a read-only open, which writes nothing (ondaDB #92). Open
  such a directory read-write once with 0.24 before serving it read-only.
  - A 0.9 directory with such a level (ondaDB before 0.20.1 could leave one)
    still upgrades: the upgrade reads and verifies without the check, and the
    read-write open after the swap repairs it. A read-only open of the 0.9
    directory refuses it and names the upgrade.
  - A directory of wavesdb's own bodies opens read-only only, so one with
    such a level is refused until wavesdb 0.24 repairs it.
  - A run that holds a foreign mount keeps the mount; the repair moves the
    run's other tables to L0.

### Prepared transactions

A prepared-transaction id now stays spent for as long as any decision naming
it is still in a WAL generation on disk, in the process that decided it and
after a reopen (ondaDB #93). Three answers change:

| Call | Through 0.23 | 0.24 |
|---|---|---|
| `Txn::prepare` of an id decided before a reopen, its decision still on disk | accepted; the next recovery could pair it with the old decision and lose it | `Exists` |
| `commit_prepared` / `abort_prepared` retried after a reopen, same verb as the decision | `NotFound` | `Ok` |
| the opposite verb (`commit_prepared` of an aborted id, `abort_prepared` of a committed one) | `Ok` in-process, `NotFound` after a reopen | `Conflict` |

Once every generation naming the id is unlinked, it is free again and both
calls answer `NotFound`, as before. A coordinator that reused ids quickly
should either use fresh ids or treat `Exists` as "still settling". A
directory an older binary left with a reused id recovers the newer prepare
undecided, with its own writeset.

### Reading wavesdb directories

A read-only open of a native wavesdb directory no longer refuses a decision
whose prepare frame is gone, which wavesdb leaves when it retires a prepare's
WAL generation before its decision's. It is a no-op, as in the common
profile.

## Range deletes in the unified layout (0.23.0)

Read this if you open databases with `Options::unified_memtable`, have a
column family whose comparator is not byte order (`reverse`, `int64`,
`case_insensitive`, or one you registered), and call `delete_range` on it.
Nobody else is affected: not the per-family layout, and not families ordered
like bytes (`memcmp`, `lexicographic`, `uint64`).

Releases 0.9.0 to 0.20.1 read such a range delete in byte order. Depending on
the comparator and the bounds, the delete was acknowledged and did nothing, or
it deleted the keys byte order puts between its bounds, which leaves keys
inside the range readable and deletes keys **outside** it. `CHANGELOG.md` has
the cases. 0.23.0 reads every range delete in the family's
order. What you see when you upgrade depends on where the delete was when the
old version last touched it:

1. **Flushed and dropped: gone, issue it again.** A range delete that is an
   empty interval in byte order (every one on a `reverse` family, an `int64`
   one across zero) was dropped at the first flush of the shared memtable.
   The call returned `Ok`, the keys are still there, and nothing on disk
   records the delete. No release can recover it. If you know which ranges
   you deleted, delete them again after upgrading.
2. **Still in the WAL: applied at the next open.** If the database was not
   closed cleanly (a clean close flushes), its unified WAL can still hold
   range deletes the old version ignored or misapplied. The new version
   replays them correctly: keys in the range that were written before the
   delete are gone from then on, although the old version returned them
   until it stopped, and keys the old version wrongly hid come back. That is
   what the delete asked for, but it changes what reads return across the
   upgrade. The same happens when a 0.9 directory with such a WAL is
   upgraded.
3. **Flushed into a table: read correctly again.** When two or more range
   deletes of one family shared a memtable, the old flush wrote them into the
   family's table cut at byte-order boundaries. Depending on the comparator,
   every read of the family then failed with `Corruption: sst: range fragments
   are unsorted, overlapping or empty`, or the table was accepted and some
   keys read as deleted that were not. From this release on such a table is
   read as the deletes meant, without rewriting it; the first time a process
   loads one it prints one line on stderr. Run `DB::compact` on the family to
   rewrite its tables in the family's order.

Two limits:

- Keys the old version wrongly deleted are back only if their versions are
  still on disk. A compaction by the old version may have dropped them.
- A table of the second kind that the old version already compacted cannot
  be told from a correct one any more.

A **0.9 directory** is covered by all of this: 0.9.x had the same flush. Its
WAL is replayed correctly when it is upgraded, and tables of the third kind
are read as the deletes meant, by a read-only open of the 0.9 directory and by
the upgrade, which writes them into the new directory in the family's order
(before this release the upgrade failed on a family whose reads failed with
`Corruption`). Nothing to compact afterwards.

Nothing on disk changes format. An older release reads every table this
release writes and keeps refusing or misreading the ones it wrote itself; going
back to it brings the bug back for new range deletes. wavesdb does not read
the old tables either: it refuses both kinds as corrupt until it is taught the
same rule (`docs/formats.md` § Aux block and the range-fragment section).

## Fixes in 0.20.1

- **A deleted key could come back.** With more than one flush worker (the
  default is four), a newer table holding a delete could be published before
  an older one holding the put; a compaction in between dropped the tombstone
  and the key was readable again, also after a reopen. Flushes now publish in
  the order their memtables were sealed. A key already resurrected by 0.20.0
  or earlier stays visible: the tombstone is gone from disk, so delete it
  again if you know which keys were affected.
- **A compaction could run on tables another compaction had already
  retired.** With more than one compaction worker, or `DB::compact` called
  while background compaction ran, two jobs could choose the same input
  tables. The second then either failed (`DB::compact` returned an I/O
  `NotFound`, or the family's compaction-failure counter rose) or merged the
  same tables twice and left two overlapping tables in one level. The
  duplicate holds the same versions as the first output, so no committed
  write was lost by it; a later compaction over that key range merges the
  two again. Nothing needs doing after the upgrade.
- **A fixed snapshot could miss its own thread's last commit.** While another
  thread's commit was stalled on a flush for more than a second, a
  `RepeatableRead`, `Snapshot` or `Serializable` transaction begun right after
  your own commit or `Ingestion::finish` could be pinned below it: a read-back
  came up short, or a serial rewriter got a conflict with itself. The data was
  never missing and a retry saw it. The wait now lasts as long as the stall
  (up to 30 seconds, logged on expiry), so `begin` can block for the length of
  a write stall where it used to return after one second.
- **Named and S3 tiers no longer leak retired tables.** Compaction inputs,
  FIFO evictions and the tables of a dropped or cleared family on a named
  tier used to be deleted at their default-tier path, which missed. On S3 the
  objects stayed for good. The startup orphan sweep now also lists S3 tiers.
  Objects already leaked before the fix are not reclaimed automatically; see
  `docs/parts-and-tiers.md` § Crash residue and table retirement for the
  bucket audit.
- **An expired value no longer resurrects the version under it.** With a
  snapshot held across a bottom-level compaction, a key rewritten with a TTL
  could read as its previous value again once the newer one expired and was
  dropped. A database this happened to holds the older version as its newest
  one; nothing marks it, so if you rely on TTL overwrites and hold long
  snapshots, re-write or delete the affected keys.
