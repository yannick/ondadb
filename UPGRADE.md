# Upgrading ondaDB

This guide covers moving an application and its databases from ondaDB
**0.9.x** to **0.20.x**, the yoloDB parity line. It is about what you have to
do; `CHANGELOG.md` has the full list of what changed and why.

| From | To | On-disk format | What you do |
|---|---|---|---|
| 0.9.x | 0.20.x | 0.9 → yoloDB epoch 1 (breaking) | Plan the one-time upgrade below; fix the API breaks |
| 0.10.x | 0.20.x | unchanged, plus one capability bit taken at open | Read [Rollback](#rollback-and-mixed-versions) before you deploy |
| 0.20.x | 0.20.y | unchanged | Nothing |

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
| — | new error variants `OndaError::ManagedMode` (`-19`), `SequenceRejected` (`-20`) and `HistoryDiscarded` (`-21`), returned only by the managed-sequence API. An exhaustive `match` on `OndaError` needs arms | unreleased |
| — | `DbStats` gained five `managed_*` counters. A struct literal without `..Default::default()` needs them | unreleased |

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

**`CAP_MANAGED_MODE` (bit 7, unreleased).** Managed sequence mode: the caller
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

## Rollback and mixed versions

- **Back to 0.9.x after an upgrade.** Stop the application, move the upgraded
  directory aside, rename `.<name>.pre-yolo-<nonce>/` back to `<name>`, and
  start the 0.9 binary. Writes made after the upgrade are not in the backup.
  Without the backup (`format_upgrade_keep_backup = false` or
  `--no-backup`), there is no way back: 0.9 cannot read epoch 1.
- **Back to 0.10.x from 0.20.** Possible only for a database that has not
  taken `CAP_WAL_FLOOR`, i.e. one that never used prepared transactions.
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
  prepare the other wrote.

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
