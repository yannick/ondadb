# Parts & tiers — feature guide

How to carve a column family's keyspace into named **partitions**, treat each
partition's bottom-level data as a **part** (detach / attach / freeze it like a
ClickHouse part), and place parts on storage **tiers** — a second disk, an NFS
mount, or an S3 bucket — by an age-based policy or by hand. New in 0.3.0.

Internals live in `docs/architecture.md` (§ Partitions, § Storage tiers,
§ Part lifecycle, § Part mover, § S3 tier); on-disk encodings in
`docs/formats.md` (§ Append-tolerant tail); locking/blocking contracts in
`docs/concurrency-and-safety.md`. This file is the user-facing guide: concepts,
worked examples, operational notes. All snippets use real API names verified
against the code; they are illustrative (`no_run`-style) — they need real
directories/endpoints to execute.

## Concepts: partition → part → tier

| Term | What it is | Declared / recorded by |
|---|---|---|
| **partition** | A named slice of the keyspace, by key prefix; longest matching prefix wins, un-ruled keys form the implicit default partition | `ColumnFamilyConfig::partition_rules` (`PartitionRule { prefix, name }`) |
| **part** | One partition's set of **bottom-level** SSTable file pairs. Bottom compaction cuts its output at partition boundaries, so a part is always partition-clean; upper levels and the memtable stay mixed | `SstMeta::partition`, stamped by bottom compaction |
| **tier** | A named storage location parts can live on: a directory on some mount, an S3 prefix, or a caller-built backend. The DB directory is the implicit default tier, reserved name `"ssd"` | `Options::tiers` (`TierDef`); per-table placement in `SstMeta::tier` |

Three consequences to internalize before using any of it:

- **Partition rules are write-side-only policy.** They shape files written by
  *future* bottom compactions; nothing is rewritten when rules change. A part
  only exists once flush + compaction have materialized bottom files on the
  boundary.
- **Only the bottom level is partitioned.** Fresh writes sit in the
  memtable/L0/upper levels regardless of partition; detach/freeze/move act on
  the bottom part only. `detach_part` errors `NotFound` if a partition has no
  bottom tables yet — flush + compact first.
- **The local manifest is the commit point** for every catalog change (detach,
  attach, tier flip). It is rewritten crash-atomically (temp file + fsync +
  rename); a crash mid-operation leaves at worst orphan files, never a reader
  routed to a missing file.

## Defining partitions

```rust
use std::time::Duration;
use ondadb::{ColumnFamilyConfig, Options, PartitionRule, DB};

let db = DB::open(Options::new("/data/onda"))?;
let cf = db.create_column_family(
    "default",
    ColumnFamilyConfig {
        partition_rules: vec![
            PartitionRule { prefix: b"img/".to_vec(), name: "img".into() },
            // Nesting is legal — longest prefix wins, so img/thumb/* resolves
            // to "thumb", every other img/* to "img". Only an exact-duplicate
            // prefix is rejected (ColumnFamilyConfig::validate).
            PartitionRule { prefix: b"img/thumb/".to_vec(), name: "thumb".into() },
            PartitionRule { prefix: b"log/".to_vec(), name: "log".into() },
        ],
        ..ColumnFamilyConfig::default()
    },
)?;

// Keys route by prefix; anything else lands in the implicit default partition.
db.put(&cf, b"img/2026/07/cat.jpg", b"...", Duration::ZERO)?;
db.put(&cf, b"img/thumb/cat.jpg", b"...", Duration::ZERO)?;
db.put(&cf, b"log/2026-07-18", b"...", Duration::ZERO)?;
db.put(&cf, b"users/42", b"...", Duration::ZERO)?;   // default partition

// A part materializes when the data reaches the bottom level:
db.flush_memtable(&cf)?;
db.compact(&cf)?;
// Now cf has partition-clean bottom parts "img", "thumb", "log" (plus the
// default part) — each detachable / freezable / tierable by name.
# Ok::<(), ondadb::OndaError>(())
```

`partition_rules` are persisted in the manifest's per-CF config blob, so a
reopened DB does not need them re-supplied.

## Adding (and removing) partition rules live

`DB::add_partition_rule` carves a new partition out of a **running** column
family — no reopen, no rewrite:

```rust
use ondadb::PartitionRule;

// Take effect on the NEXT bottom compaction (write-side-only): existing
// bottom files keep their stamps until a compaction re-cuts them.
db.add_partition_rule(&cf, PartitionRule {
    prefix: b"metrics/".to_vec(),
    name: "metrics".into(),
})?;

// Even with metrics/ data already at the bottom, no file is stamped
// "metrics" until a re-cut:
assert!(db.detach_part(&cf, "metrics").is_err());

db.put(&cf, b"metrics/cpu", b"0.7", std::time::Duration::ZERO)?;
db.flush_memtable(&cf)?;
db.compact(&cf)?;                // re-cuts the bottom on the new boundary
db.detach_part(&cf, "metrics")?; // now it is a part
# Ok::<(), ondadb::OndaError>(())
```

- An exact-duplicate prefix fails with `OndaError::InvalidArgs` ("duplicate");
  concurrent adds are race-free (validation + append under one lock — exactly
  one of two racing duplicate adds wins).
- The new rule is persisted immediately (manifest rewrite) and survives
  reopen; a compaction already in flight finishes on the rules it snapshotted.
- A partition name is **one path component** (0.24, yoloDB spec § P.2): 1 to
  255 bytes of UTF-8, no `/`, `\` or NUL, and neither `.` nor `..` — it
  becomes the directory `detached/<partition>`. A rule with any other name is
  refused with `InvalidArgs` when it is created or added (a rule named `../x`
  once detached outside the family directory), as is any other name passed to
  a part operation. A name a **derived** scheme returns is checked the same
  way, and a bad one fails the compaction that would have stamped it. A rule
  created before 0.24 keeps working for compaction, and can be removed; its
  parts can no longer be named by a part operation.
- `DB::remove_partition_rule(&cf, b"metrics/")` is the symmetric inverse:
  future bottom compactions stop cutting on the boundary, but already-stamped
  parts keep their names (and stay detachable) until a later compaction merges
  them back.

## Part lifecycle: detach, attach, freeze

```rust
use ondadb::DetachedPart;

// DETACH: link the part's file pairs into <cf-dir>/detached/img, then drop
// it from the catalog in one atomic manifest record.
let d: DetachedPart = db.detach_part(&cf, "img")?;
println!(
    "partition {} → {} ({} tables, files: {:?})",
    d.partition, d.dir, d.table_ids.len(), d.files
);
assert!(db.get(&cf, b"img/2026/07/cat.jpg").is_err()); // hidden for new reads

// ATTACH it elsewhere. The target must be the SAME LINEAGE: attach validates
// every file (footer magic + CRCs) and rejects tables whose max_seq exceeds
// the target's visible sequence — so "another DB" means a checkpoint, backup
// or clone of this one, not an arbitrary foreign database.
db.checkpoint("/data/onda-copy")?;
let db2 = DB::open(ondadb::Options::new("/data/onda-copy"))?;
let cf2 = db2.get_column_family("default").unwrap();
db2.attach_part(&cf2, &d.dir)?;      // validated, copied in under fresh ids
assert_eq!(db2.get(&cf2, b"img/2026/07/cat.jpg")?, b"...");

// ...or simply re-attach into the source DB:
db.attach_part(&cf, &d.dir)?;
# Ok::<(), ondadb::OndaError>(())
```

Attach placement: a part whose key range does not overlap any live bottom
table slots straight into the bottom level; an overlapping one goes to L0 (L0
tolerates overlap) and merges down normally. Validation and copy are
all-or-nothing — one bad file rejects the whole directory and removes the
copies already made.

In a **managed-sequence** database (`Options::managed_mode`) attach has one
more condition: every table's `max_seq` must be at or below the target's
discard floor, or the attach is `ManagedMode`. A managed database promises
every version at or above its floor, and a part does not say which floor it
was compacted under — a copy that came through a checkpoint with a higher
floor holds one collapsed version where the target would have to answer for
several. That includes re-attaching a part into the database it was detached
from: raise the floor past the part's sequences first
(`DB::set_discard_seq`).

**Detach links, then commits** (0.24, yoloDB spec § P.6). The directory holds
an empty `.detach-incomplete` marker while the files are linked (each a hard
link, or an exclusively created and fsynced copy, then the directory
fsynced); the marker goes, durably, and only then does the one catalog edit
remove the part. The originals are retired afterwards through the deletion
path. Before 0.24 the edit came first and the links after: a crash between
them left the files under ids the catalog no longer named, and the next open's
orphan sweep deleted the whole part. Now:

| Crash after | Catalog | `detached/<p>` | Next open | Retry of the detach | `attach_part` of the directory |
|---|---|---|---|---|---|
| collecting the part | listed | absent | clean | proceeds | — |
| `mkdir`, before the marker | listed | empty | clean | proceeds | refused (no tables) |
| the marker or any link | listed | marker present, partial | clean (`detached/` is never swept) | clears the directory, proceeds | refused (`InvalidArgs`: marker) |
| removing the marker | listed | complete, no marker | clean | refused (`Exists`): a **stalled** detach — remove the directory to retry | would hold every entry twice; don't |
| the catalog edit | removed | complete | sweeps the originals (the links keep the bytes) | `NotFound` (nothing left to detach) | proceeds |

A detach directory that already holds a part — a completed detach, possibly
the only copy of its data — is never overwritten: a second detach of the same
partition is refused with `Exists` until the directory is removed (attaching
does not remove it). The detach's edit also records the part's sequences in
the catalog, so a crash right after it cannot reopen the database below them.

Detach refuses a part with a table on **any** named tier (not only a shared
one): it is hard links inside the family directory. Move the part back with
`move_part_to_default_tier` first.

Attach rules (0.24, yoloDB spec § P.7): a directory holding
`.detach-incomplete` is refused; only entries named `<id>.klog` (decimal, no
leading zero) are tables, each with its `<id>.vlog` beside it, and a directory
with none is refused; before anything is copied, a table of wavesdb's native
body profile is refused (`UnsupportedFormat`), and so is a table using a
format capability the target has not enabled (`UnsupportedFormat`; enable it with
`enable_format_capabilities` first). A table placed at the bottom is stamped
with its partition only when it lies **wholly** inside one under the target's
scheme — both ends in it and no boundary between them; otherwise it is
installed unstamped. With `CAP_PERIODIC_AGE`, an attached table's periodic
age starts at the attach (decision D-P3), so periodic compaction revisits it
like any table this database wrote; before 0.24 it was never eligible.

**Detach is not snapshot-consistent** (deliberately, like ClickHouse's
`DETACH`): the part vanishes for every *new* read regardless of its snapshot
sequence. Iterators opened *before* the detach are unaffected — they pin the
part's SSTable handles and blocks, so an in-flight scan completes normally.

```rust
// FREEZE: hard-link the part + a one-part manifest slice into `dir`,
// producing a standalone, independently openable database. The live part is
// untouched (freeze is the cheap "export a partition" primitive).
db.freeze_part(&cf, "log", "/backups/log-2026-07-18")?;
let frozen = DB::open(ondadb::Options::new("/backups/log-2026-07-18"))?;
let fcf = frozen.get_column_family("default").unwrap();
assert_eq!(fcf.name(), "default"); // only the log part's data is inside
# Ok::<(), ondadb::OndaError>(())
```

`freeze_part` doubles as a non-destructive probe: it returns
`OndaError::NotFound` when no bottom part carries that partition name.

A freeze writes in the order of yoloDB spec § P.9 (0.24): an empty
`.freeze-incomplete` marker, made durable; every file (linked, or copied
through its tier's backend where it cannot be); the one-family `MANIFEST`
(no tier or object sections, no nonce, no edit log, the source's capability
word); then the marker comes up. `DB::open` refuses a directory holding the
marker (`InvalidArgs`), read-only or not: without it, a freeze that crashed or
failed part-way has no `MANIFEST` and would open as an **empty** database,
whose new tables would take ids over the leftover links into the source's live
files. Retrying the freeze into the same directory completes it, even one that died
after its `MANIFEST` and before removing the marker; a directory that holds a
`MANIFEST` and no marker is refused with `Exists`.

Limitation: detach uses local filesystem links and therefore operates on parts
resident on the **default tier**. Freeze copies a part on a non-shared tier
through that tier's backend. Classic attach reads a local detached directory
and writes durable copies through the default-tier storage backend. A part on
a shared tier cannot be detached or frozen.

## Describing a part: `export_part`

`freeze_part` produces an openable *database directory*. `export_part` produces
a *description* — nothing is written, nothing is linked, and you get an
identity you can send somewhere else:

```rust,no_run
# use ondadb::{DB, Options};
# let db = DB::open(Options::new("/tmp/onda-export")).unwrap();
# let cf = db.get_column_family("default").unwrap();
let part = db.export_part(&cf, "log")?;

println!("{} tables, {} bytes", part.tables.len(), part.size_bytes());
println!("identity: {}", part.digest_hex());

for t in &part.tables {
    println!(
        "  {:?}..{:?} on {}",
        String::from_utf8_lossy(&t.min_key),
        String::from_utf8_lossy(&t.max_key),
        t.tier.as_deref().unwrap_or("default")
    );
}
# Ok::<(), ondadb::OndaError>(())
```

Why it exists: inside a database a part is identified by its tables' **file
ids**, which are local counters — id 7 here has nothing to do with id 7
anywhere else. A consumer coordinating parts across machines (replicating them,
placing them in a shared object store, checking whether a peer already holds
one) needs an identity that survives leaving the database, and otherwise has to
maintain that mapping itself, outside the engine that owns the facts.

**The digest is the yoloDB part digest** (0.24, spec § P.4), the same in
ondaDB and wavesdb for the same bytes:

```text
content = SHA-256(klog bytes ‖ the table's .vlog bytes, when it has one)
digest  = SHA-256("yolodb/part/v1" ‖ u64be(table count) ‖ for each table:
            content ‖ u64be(max_seq) ‖ u64be(num_entries) ‖ u64be(klog bytes)
            ‖ u64be(vlog bytes) ‖ u64be(len) ‖ min_key ‖ u64be(len) ‖ max_key)
```

Every field is read from the table's bytes — the sizes are the files', the
footer gives `max_seq` and `num_entries`, the index the first and last point
keys — and the tables are ordered by `min_key` as unsigned bytes, then by
`content` (never by the comparator, never by the local id). **The value
changed in 0.24**: 0.23 and earlier hashed the preamble `ondadb/part/v1`, took
the sizes and keys from the catalog, and broke `min_key` ties by id. A digest
recorded by an older release does not match a 0.24 export of the same bytes.
There is still no serialized part descriptor (decision D-P2): the caller
carries the `PartManifest`.

**The digest is a physical identity, not a logical one.** It is independent of
file ids, paths, tier, and database instance: two databases that performed the
same writes produce the same digest. It is *not* independent of write history —
SSTable entries carry sequence numbers, which are database-global counters, so
unrelated earlier writes shift them and change the bytes. Two parts holding
logically identical data that arrived by different routes hash differently.

| Question | `digest` answers it? |
|---|---|
| "Does the peer already have exactly these bytes?" | **Yes** — and without trusting either side's metadata |
| "Did two replicas independently rebuild the same data?" | **No** — it will say no even when they did |

The second needs a hash over *logical* content, which only the consumer can
compute: only it knows which parts of an entry are meaningful to it.

Cost: exporting reads every byte of the part to hash it. That is the price of
an identity rather than an assertion. A part on a remote tier is hashed where
it lives, through that tier's backend, rather than being pulled local first —
and a move between tiers does not change the digest, because it relocates bytes
without changing them.

Deletions are paused for the duration (the same discipline as `checkpoint` and
`freeze_part`), so a concurrent compaction cannot unlink a file mid-hash.
Returns `OndaError::NotFound` when the partition has no materialized
bottom-level tables.

## Local multi-tier setup + age policy

Declare tiers in `Options`, pin partitions to them with per-CF `tier_rules`,
and let the background part mover do the placement:

```rust
use std::time::Duration;
use ondadb::{ColumnFamilyConfig, Options, PartitionRule, TierDef, TierRule, DB};

let mut opts = Options::new("/data/onda");
opts.tiers = vec![
    // A second local disk; mmap reads allowed (the default for TierDef::new).
    TierDef::new("hdd", "/mnt/hdd/onda"),
    // An NFS-style mount: without_mmap() forces the buffered pread path +
    // block cache, which is what you want on a slow/remote filesystem.
    TierDef::new("cold", "/mnt/nfs/onda").without_mmap(),
];
// The mover pass runs on the compaction worker at this cadence (default 30s;
// Duration::ZERO disables the schedule — DB::run_part_mover still works).
opts.part_mover_interval = Duration::from_secs(60);

let db = DB::open(opts)?;
let cf = db.create_column_family(
    "default",
    ColumnFamilyConfig {
        partition_rules: vec![
            PartitionRule { prefix: b"img/".to_vec(), name: "img".into() },
            PartitionRule { prefix: b"log/".to_vec(), name: "log".into() },
        ],
        tier_rules: vec![
            // Longest matching prefix wins, exactly like partition_rules.
            // A part moves only once its newest entry (SstMeta::max_entry_time)
            // is older than min_age; compaction carries the stamp forward, so
            // rewriting cold data does not reset its age.
            TierRule { prefix: b"img/".to_vec(), tier: "hdd".into(),
                       min_age: Duration::from_secs(7 * 24 * 3600) },
            TierRule { prefix: b"log/".to_vec(), tier: "cold".into(),
                       min_age: Duration::from_secs(30 * 24 * 3600) },
        ],
        ..ColumnFamilyConfig::default()
    },
)?;

// Manual levers (also what tests use):
let moved: usize = db.run_part_mover()?;          // one full pass, all CFs
db.move_part_to_tier(&cf, "img", "hdd")?;         // move one part now
# Ok::<(), ondadb::OndaError>(())
```

Deterministic crash harnesses can call `DB::move_part_to_tier_observed` with a
`MovePhaseObserver`. It executes the same mover and reports, synchronously,
each object-copy completion before `StorageWriter::finish`, completion of all
destination syncs, the durable manifest flip, and completion/deferment of
source deletion. Blocking at a boundary lets a subprocess controller kill the
process without timing sleeps. Returning an error stops the move only before
`ManifestFlipped`; at and after that durable commit point hook errors are
ignored, cleanup continues, and the call reports success. Retrying a move after
a lost response is idempotent: tables already on the target tier are reused and
only off-target tables are copied. The same rule safely heals a mixed-tier part
created by attaching a disjoint bottom table. This API is an observation/fault
seam only: it cannot replace the manifest commit,
and normal policy/manual moves pay no callback or event-allocation cost.

Notes:

- Both rule sets persist in the manifest; a reopened DB re-applies them. The
  `Options::tiers` list itself is **not** persisted — supply the same
  `TierDef`s on every open (the manifest records *which* tier each table is
  on; `Options` records where each tier *is*).
- Moves are crash-safe (copy → durable finish → manifest flip → delete
  source) and idempotent; local orphans from a crash mid-move are swept at
  the next open. Reads never block on a move — the flip swaps handles and
  in-flight reads finish on the old ones.
- The background mover only moves parts **onto** named tiers. A rule with
  `tier: "ssd".into()` (the reserved default-tier name) stops future moves
  but does not move a part back — that stays true.
- **Demotion is manual (0.9.2):** `db.move_part_to_default_tier(&cf, "img")`
  — or `move_part_to_tier(&cf, "img", "ssd")` — brings a part back from any
  named tier, local or S3, through the same copy → durable finish → catalog
  flip → source delete protocol (the source is read with range GETs when it
  is on S3, and the S3 objects are deleted through the tier afterwards, via
  the same pausable deletion path). A crash before the flip leaves the part
  where it was and its partial local copy is swept at open; a crash after it
  leaves a stale source copy, swept at open on a local or S3 tier. Tables
  published on a **shared** tier never move.
- A partition with no tier rule stays wherever it was written (the default
  tier — compaction output always lands there).

## S3 tier end-to-end (feature `s3`)

Enable the feature (it pulls network deps; the core build stays lean):

```toml
[dependencies]
ondadb = { version = "0.20", features = ["s3"] }
```

Then define the tier — `S3Config` + `TierDef::s3`. For MinIO (and any
endpoint that addresses buckets by path, not subdomain) set `path_style`:

```rust
use std::time::Duration;
use ondadb::{ColumnFamilyConfig, Options, PartitionRule, S3Config, TierDef, TierRule, DB};

let s3cfg = S3Config {
    bucket: "archive".into(),
    region: "us-east-1".into(),               // any string MinIO accepts
    endpoint: "http://192.168.65.11:9000".into(),
    access_key: "minioadmin".into(),
    secret_key: "minioadmin".into(),
    path_style: true,                         // required by MinIO
    ..S3Config::default()                     // session_token, anonymous, profile, read_only
};

let mut opts = Options::new("/data/onda");
// The tier root is an IN-BUCKET KEY PREFIX, not a filesystem path: this
// part's files become objects archive:/onda-prod/cf-default/<id>.klog.
// mmap is forced off for S3 tiers.
opts.tiers = vec![TierDef::s3("s3", "onda-prod", s3cfg)];
// S3 tiers lean hard on the block cache (below) — size it up.
opts.block_cache_size = 512 << 20;

let db = DB::open(opts)?;
let cf = db.create_column_family(
    "default",
    ColumnFamilyConfig {
        partition_rules: vec![
            PartitionRule { prefix: b"img/".to_vec(), name: "img".into() },
        ],
        tier_rules: vec![
            TierRule { prefix: b"img/".to_vec(), tier: "s3".into(),
                       min_age: Duration::from_secs(30 * 24 * 3600) },
        ],
        ..ColumnFamilyConfig::default()
    },
)?;
// From here everything is the ordinary flow: once an img/ part's newest entry
// is 30 days old, the mover PUTs its files to the bucket, flips the manifest,
// deletes the local copies — and db.get(&cf, b"img/...") keeps working,
// served by range GETs through the block cache.
# Ok::<(), ondadb::OndaError>(())
```

What actually happens on the wire:

- **Writes** (a part move onto the tier): each file is streamed into a
  buffering `StorageWriter` and committed as **one single-shot PUT** on
  `finish()`. Objects are written whole and never appended — a part file is
  produced by exactly one compaction or copy.
- **Reads**: opening a reader costs **one range GET**: no HEAD, because the
  size comes from the catalog's `klog_size`, and one read of the table's
  last `Options::table_open_tail_bytes` (default 16 KiB), which holds the
  footer, aux block, Bloom filter and index of most tables. A table whose
  metadata is larger costs one more GET (a B+tree index: at most one per
  level), and each family learns from its recent opens so the next table
  asks for enough (see "Table opens" below). After that, every block-cache
  miss on a data block is **exactly one HTTP range GET** of that ~4 KiB framed block,
  and a warm block is zero network. No query ever downloads a whole file.
  `S3Storage::metrics()` (`S3Metrics { range_gets, range_get_bytes, puts,
  heads }`) exposes the counters.
- **Block-cache sizing**: on a local tier the cache saves a pread; on S3 it
  saves a network round-trip, so it is the entire read-latency story. Budget
  the cache against the *working set of S3-resident blocks* (indexes and
  blooms are held by the reader; data blocks compete for the cache). If S3
  reads matter to you, hundreds of MB (`Options::block_cache_size`, default
  64 MiB) is money well spent; watch `range_gets` to confirm your hit rate.

### Table opens on an object store

A cold open of a table used to be a chain of dependent round trips: a `HEAD`
for the size, the 96-byte footer, then the aux block, the Bloom filter and
the index one after another (a B+tree index node by node), each waiting for
the one before. Every epoch-1 writer puts all of those after the last data
block, in one range that ends at the end of the file, so the open now reads
that range speculatively:

- the size is the catalog's, passed to the backend
  (`Storage::open_read_sized`), so `S3Metrics::heads` stays 0 for tables the
  catalog describes;
- the first GET is the last `min(size, max(96, hint))` bytes, and every
  open-time block wholly inside it is decoded from it — with its CRC checked,
  exactly as if read on its own;
- whatever it missed is fetched in **one** more GET, `[lowest missing
  offset, start of the buffer)`; a B+tree index costs at most one more per
  level, all of a level's nodes in one range;
- `hint` is `Options::table_open_tail_bytes` (default 16 KiB), replaced per
  column family by 1.25 × the largest metadata region of its last sixteen
  opens of the table's size class (the power of two its size falls in) — or
  of the nearest class seen, scaled by size — at most 1 MiB: the first table
  of a family costs at most two GETs, the next ones one.

Measured on S3 (`tests/s3_tier.rs`, `cold_open_on_s3_is_one_get_and_no_head`):
a cold point read of a part's table costs 2 range GETs (open + data block)
with the default, 4 with `table_open_tail_bytes = 0` (footer, Bloom, index,
block), and 5 before this change (the same plus a HEAD).

It applies only to backends that report `Storage::is_object_store()` —
`S3Storage`, and a custom backend that opts in; a local table keeps the
footer-only open, where a `pread` costs nothing worth saving. There is no
per-family override of the option (it would need a new config TLV tag); the
learned hint covers what one would: after two opens a family reads 1.25 × its
largest recent metadata region for the table's size class (at least 1 KiB),
less than the option when its metadata is small, and a family whose tables
come in several sizes reads each size's own region. Read-only databases leasing one `ReadResources` share the
learned hint by family name (`ReadResourceStats::tail_hint_families`), so a
process serving many small databases of one shape learns across them. `0` is the old open exactly, for
measuring against. `PerfContext` and `DbStats` report `table_open_requests`
(size requests included), `table_open_bytes` and `table_open_overread_bytes`
(tail bytes no block used), and `Reader::open_stats` the same per open.

### S3 credentials, read-only buckets and listing (0.9.2)

`S3Config` picks **one** credential source, in this order
(`S3Config::credential_source()` reports the choice without any I/O):

| # | Configured | Behaviour |
|---|---|---|
| 1 | `access_key` + `secret_key` (+ optional `session_token`) | Static keys. The token is what temporary credentials (SSO, IRSA, an instance or assumed role) need; before 0.9.2 it was always sent empty. |
| 2 | `anonymous: true` | Unsigned requests, for public-read buckets. Beats a profile and the chain. |
| 3 | `profile: Some(name)` | That section of the shared credentials file (`AWS_SHARED_CREDENTIALS_FILE`, default `~/.aws/credentials`) and **nothing else**: a missing profile fails at `S3Storage::new`, it never falls back to the environment. |
| 4 | nothing | Default chain: `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN` → the shared file (section `AWS_PROFILE`, else `default`) → web-identity STS (`AWS_ROLE_ARN` + `AWS_WEB_IDENTITY_TOKEN_FILE`) → ECS/EC2 instance metadata. Resolved **on the first request**, so opening a database never blocks on a metadata service; expiring credentials are refreshed by rust-s3. |

Half a key pair, or a `session_token` without keys, is refused with
`InvalidArgs`.

`read_only: true` refuses every write (`create`, `put_object`,
`create_if_absent`, `delete`, `rename`) locally with `OndaError::ReadOnly`,
before any request. ondaDB never probes or creates the bucket in either mode,
so a principal holding only `s3:GetObject` + `s3:ListBucket` can read.

Every PUT carries `x-amz-checksum-sha256`; the store recomputes the digest of
what arrived and refuses a mismatch, and its echo is compared with what was
sent. `Storage::put_object` returns the result as an `ObjectInfo { size,
sha256, store_checksum, store_verified }`. `Storage::create_if_absent` is the
conditional form (`If-None-Match: *`), and `Storage::list_prefixes(prefix,
token, limit)` lists the immediate child prefixes one page at a time (the
delimiter listing `list` does not expose) — the cheap way to discover
checkpoint prefixes in a bucket. A 404 surfaces as `io::ErrorKind::NotFound`
(`ondadb::storage::is_not_found`), the same as a missing local file.

## Custom tier backends (`TierBackend::Custom`)

`TierDef::custom` injects a caller-built `Storage` for a tier — the engine
uses it verbatim (and forces the no-mmap read path). This is the seam for
interposing a decorator in front of a remote backend, e.g. a read-through
block/object cache like ayu's foyer layer:

```rust
use std::sync::Arc;
use ondadb::storage::{ReadHandle, Storage, StorageWriter};
use ondadb::{Result, S3Config, S3Storage, TierDef};

/// Sketch: a read-through cache over any inner Storage. Writes pass straight
/// through; open_read wraps the inner handle with one that consults a local
/// cache before delegating a range read.
#[derive(Debug)]
struct CachingStorage {
    inner: Arc<dyn Storage>,
    // + your cache handle (disk/LRU/foyer/...)
}

impl Storage for CachingStorage {
    fn open_read(&self, path: &str) -> Result<Arc<dyn ReadHandle>> {
        let inner = self.inner.open_read(path)?;
        Ok(Arc::new(CachingReadHandle { inner /*, cache key = path */ }))
    }
    fn create(&self, path: &str) -> Result<Box<dyn StorageWriter>> {
        self.inner.create(path)               // write-through
    }
    fn ensure_dir(&self, dir: &str) -> Result<()> { self.inner.ensure_dir(dir) }
    fn delete(&self, path: &str) -> Result<()> { self.inner.delete(path) }   // + invalidate
    fn rename(&self, from: &str, to: &str) -> Result<()> { self.inner.rename(from, to) }
    fn list(&self, dir: &str) -> Result<Vec<String>> { self.inner.list(dir) }
    fn supports_mmap(&self) -> bool { false } // Custom tiers never mmap anyway
    fn release(&self, path: &str) { self.inner.release(path) }
    // Optional, for a remote backend: open with the catalog's size (no size
    // request), and take the one-request table open (Options::table_open_tail_bytes).
    fn open_read_sized(&self, path: &str, len: u64) -> Result<Arc<dyn ReadHandle>> {
        let inner = self.inner.open_read_sized(path, len)?;
        Ok(Arc::new(CachingReadHandle { inner }))
    }
    fn is_object_store(&self) -> bool { self.inner.is_object_store() }
}

struct CachingReadHandle { inner: Arc<dyn ReadHandle> }
impl ReadHandle for CachingReadHandle {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        // hit? copy from cache : { self.inner.read_exact_at(buf, offset)?; insert }
        self.inner.read_exact_at(buf, offset)
    }
    fn size(&self) -> Result<u64> { self.inner.size() }
}

// Wire it in: wrap the real S3 backend and hand the wrapper to the tier.
fn s3_cached_tier(s3cfg: &S3Config) -> ondadb::Result<TierDef> {
    let s3 = S3Storage::new(s3cfg)?;             // Arc<S3Storage>
    let cached: Arc<dyn Storage> = Arc::new(CachingStorage { inner: s3 });
    Ok(TierDef::custom("s3-cached", "onda-prod", cached))
}
// opts.tiers = vec![s3_cached_tier(&s3cfg)?];
```

Contract for implementors: all methods take absolute paths/keys built by the
engine's `TierRegistry` (`<tier root>/cf-<name>/<id>.klog`); `read_exact_at`
is positional and a short read is an error; `create(...).finish()` must make
the object durable (it runs *before* the manifest flip that publishes it);
`delete` of a missing object must succeed; implementations must be
`Send + Sync` — engine threads call concurrently.

## Local disk cache for remote tiers (`Options::local_cache_path`, P8)

The built-in version of the decorator sketched above (wavesdb
`LocalCachePath`, `f28aecc`). Set a directory — and, usually, a bound:

```rust
let mut opts = Options::new("/data/db");
opts.tiers = vec![TierDef::s3("s3", "onda-prod", s3cfg)];
opts.local_cache_path = Some("/nvme/onda-cache".into());
opts.local_cache_max_bytes = 50 << 30; // 50 GiB; 0 = unbounded
```

What it does:

- **Which reads.** Every tier that is not a plain local directory — S3 and
  `TierDef::custom` backends, including an `open_remote_checkpoint` mount — is
  wrapped in `local_cache::CachedStorage`. Range reads of **table objects**
  (`.klog`, `.vlog`) are looked up on local disk first; a miss is fetched from
  the tier and admitted. Everything else (a remote checkpoint's `MANIFEST`,
  listings, writes) passes straight through, because only table objects are
  immutable once written. Reads larger than `local_cache::MAX_ENTRY_BYTES`
  (4 MiB — whole-object copies during a demotion or checkpoint) are not
  admitted.
- **Where it sits.** Below the in-memory block cache: a block memory still
  holds never reaches it. It pays on blocks memory evicted and on every read
  after a restart — the second process to open the database reads warm.
- **Crash safety.** An entry is written to a temp file and renamed into place,
  never fsynced; each entry file carries its full key and a CRC32-C over
  everything. A torn, truncated, or bit-flipped entry fails verification, is
  deleted, and the read goes to the tier — a damaged cache costs GETs, never
  wrong bytes. (The reader's own per-block CRC still runs on top.) Stray and
  temp files are removed when the cache is opened.
- **Namespacing.** Entries are keyed by `(namespace, object path, offset,
  length)`. The namespace is `Options::read_cache_namespace` when set — the
  same promise as for `ReadResources`: databases under one name hold
  byte-identical tables under the same ids — else the database directory's
  canonical path plus the inode and birth time of its `LOCK` file. The second
  half matters: a database wiped and re-created in the same directory restarts
  its table ids and may overwrite its old objects at the same keys, and must not
  see the old entries (`tests/local_cache.rs`,
  `a_recreated_database_does_not_see_the_old_entries`).
- **Bound and eviction.** `local_cache_max_bytes` counts whole entry files;
  least-recently-used entries are evicted after each admission. Bookkeeping is
  in memory, rebuilt at open from a directory listing (entries sit in a
  two-level hex tree named by SHA-256 of the key). A smaller bound on a later
  open applies at once.
- **Sharing.** Many databases in one process may name one directory — they
  share one bound and one bookkeeping (`DiskCache::open` returns the live
  instance). Two processes may share a directory safely (every entry is
  verified on read) but each only accounts for what it has seen, so give each
  process its own directory if the bound matters.
- **Observability.** `DB::local_cache_stats()` → `LocalCacheStats { entries,
  bytes, max_bytes, hits, misses, admits, evictions, corrupt }`.

Nothing here is persisted in the database, and the cache directory must not be
inside a database directory. Deleting it at any time is safe.

## Shared tiers & attach-by-reference (A2, 0.7.8)

`TierDef::shared()` declares a tier's root shared between databases, enabling
the one-writer / many-read-only-sharers topology (`SPADINO-A2.md`):

```rust,no_run
# use ondadb::{ColumnFamilyConfig, Options, TierDef, DB};
// Publisher and sharers all declare the SAME root, shared:
let mut opts = Options::new("/data/onda-node2");
opts.tiers = vec![TierDef::new("cas", "/mnt/shared/onda").shared()];
let db2 = DB::open(opts)?;
let cf2 = db2.create_column_family("default", ColumnFamilyConfig::default())?;

// The publisher exported this after moving the part onto the shared tier:
// let part = db1.export_part(&cf1, "img")?;   (tables now carry object names)
# let part: ondadb::PartManifest = unimplemented!();
db2.attach_part_by_ref(&cf2, &part, "cas")?;   // zero bytes copied
# Ok::<(), ondadb::OndaError>(())
```

What `shared()` changes, precisely:

- **Object naming.** A part move onto a shared tier names each file
  `cf-{cf}/{instance:016x}-{id}.klog` relative to the tier root, where
  `instance` is a per-database nonce minted once (persisted in the manifest).
  Two databases sharing a root cannot collide. Moves onto non-shared tiers
  keep the legacy `cf-{cf}/{id}.klog` path exactly.
- **`attach_part_by_ref`** registers an exported part's tables under fresh
  local ids that resolve to the shared objects. Footers/indexes/blooms are
  CRC-verified through the tier's backend (bounded reads); the target adopts
  the part's sequence lineage (fresh databases can mount anything). The block
  cache stays collision-free: it keys on the per-process local id. The
  claims checked against each object include its klog size (0.24), and an
  object already mounted on that tier — by any family — is refused with
  `Exists`. A mount carries no periodic age: it is never compacted here.
- **Shared tiers are delete-free.** The mover will not move a part OFF a
  shared tier, detach/freeze refuse shared publications, the startup orphan
  sweep skips shared roots, and compaction's obsolete-input deletion never
  touches them. Reclaiming shared objects belongs to the layer above (the
  consumer's GC) — one sharer's hygiene must not be another's data loss.

The safety argument is immutability: a shared part is produced by exactly one
compaction in exactly one database and never appended. **Mutable sharing is
unsupported.** A sharer that wants the data writable copies it in with the
classic `attach_part` instead.

Downgrade caveat: a manifest carrying object names (or the instance nonce) is
refused by pre-A2 binaries (checksummed unknown tail → corruption error, fail
stop). A database that never declares a shared tier never writes either tag.

## Delete-only excise vs. detaching a part (1.2)

`detach_part` is a metadata-only range drop at **partition** granularity: an
operator names the partition, and its bottom-level tables leave the catalog in
one crash-atomic record. Delete-only excise fills the **sub-part** granularity.
Nobody names anything: a `delete_range` writes one range tombstone, compaction
carries it down as durable fragments, and any table every one of whose keys
those fragments already delete is retired by catalog edit — at any level, with
no read and no rewrite.

```rust
// after a bulk delete, reclaim the space now rather than waiting for the
// background pre-pass
let reclaimed = db.excise_covered(&cf)?;   // tables retired
let stats = cf.stats();
println!("{} tables, {} bytes", stats.excised_tables, stats.excised_bytes);
```

Background compaction runs the same pass ahead of its capacity work, so a call
is never required. `Ok(0)` is an ordinary answer and never an error: excise is
opportunistic and declines rather than waits.

**What excise will not touch, and why it matters here.**

| Situation | Behavior |
| --- | --- |
| Table on a **named or shared tier** | Refused. Named tiers are outside excise's tested scope (deletion itself is tier-aware now, so this could be narrowed). A shared tier is a delete-free publication others may reference. |
| Table mounted by `attach_part_by_ref` | Refused — a foreign mount is another database's publication. A foreign mount merely *overlapping* the candidate's span is also a veto. |
| Any part operation in flight | Refused for its duration (detach / attach / freeze / export / tier move). |
| A compaction or part operation holding an overlapping range | Refused; the lock is taken non-blocking. |
| A live snapshot older than the tombstone | Refused until it closes — that reader can still see the data. |

Practical consequence for a tiered database: move parts to cold storage *after*
the deletes they will never need again have been reclaimed, not before. A part
that reaches a named tier stops being excisable, and its space then comes back
only through compaction.

**Attaching a part that carries range tombstones** is supported: both attach
paths re-derive the table's range summary from its own aux section (the same
`summarize` the writer used) rather than trusting a foreign catalog, and the
bottom-level placement check compares **span** bounds — a table's fragments may
reach past its last point key, and two bottom tables with overlapping spans
would break the level-≥1 disjointness reads depend on. An incoming table whose
span overlaps a live or already-staged one goes to L0, where overlap is legal.

## Object-store checkpoints (0.9.2)

`DB::checkpoint_to_object_store(store, prefix, &opts)` writes a checkpoint to
any `Storage` — an `S3Storage`, or a `LocalStorage` rooted anywhere:

```text
<prefix>/cf-<name>/<id>.klog      every live table
<prefix>/cf-<name>/<id>.vlog      when the table has a value log
<prefix>/MANIFEST                 uploaded LAST: the commit marker
```

- It cuts the database at one instant (the commits in a checkpoint are a
  prefix of commit order across every column family, as for a local
  `checkpoint`), pauses obsolete-file deletion for the whole upload, and
  copies exactly the file set a local `checkpoint` would (tables on any tier
  are read where they live). The MANIFEST is the same snapshot-only catalog: no
  tier placement, no edit log. A read-only source is accepted; its
  WAL-replayed memtables are written as new L0 tables into a local scratch
  directory and uploaded, never into the source.
- **No MANIFEST ⇒ no checkpoint.** An interrupted upload leaves table objects
  but no MANIFEST; `restore_from_object_store` and `open_remote_checkpoint`
  then return `OndaError::NotFound`, not corruption.
- **Incremental:** `ObjectCheckpointOptions { parent: Some(previous), .. }`
  skips objects the previous checkpoint of the same prefix uploaded and
  rewrites the MANIFEST with the full set. Only the latest checkpoint in a
  prefix is restorable. `DB::sstables_diff(&previous.tables)` shows what
  will be shipped.
- **Receipts:** `receipts: true` publishes with create-if-absent
  (`If-None-Match: *` on S3) and returns an `ObjectReceipt { key, size,
  sha256, store_checksum, store_verified }` per object, MANIFEST first. An
  object already in place is accepted only if its size and SHA-256 match
  (so a retry is idempotent); otherwise the call fails with
  `OndaError::Exists`. Not combinable with `parent`.
- **The MANIFEST object** (0.24, yoloDB spec § Q.2–Q.3) is an ordinary
  epoch-1 `MANIFEST` with no tier or object section on any table, an edit-log
  cursor of exactly generation 1, applied 0, next edit 1, and **no instance
  nonce**. No other key belongs to a checkpoint (no `MANIFEST-EDITS`, WAL,
  `LOCK` or receipts object), and a reader ignores keys the MANIFEST does not
  name.
- **No copy carries its source's instance nonce** (0.24) — object-store
  checkpoints, local checkpoints and backups alike. Through 0.23 they did: a
  restored copy that declared the same shared tier published under the same
  `cf-<name>/<nonce>-<id>` stems as its source, with ids counting up from the
  same point, and the two overwrote each other's objects. A database opened
  from a copy mints its own nonce when it declares a shared tier, and a
  restore clears a nonce an older checkpoint still carries.
- **Prepared transactions** undecided at the cut are not in a checkpoint (their
  frames live in WAL generations a copy does not take). By default the
  checkpoint proceeds and reports their ids in
  `ObjectCheckpoint::omitted_prepares`, so a coordinator can re-drive them
  against a restored copy (decision D-Q1);
  `ObjectCheckpointOptions::refuse_undecided_prepares` refuses with `Busy`
  instead. Local copies have the same choice through `DB::checkpoint_with` /
  `DB::backup_with` and `CheckpointOptions`, which return a
  `CheckpointReport`.
- `restore_from_object_store(store, prefix, dir)` refuses a `dir` that already
  holds a `MANIFEST`, downloads the MANIFEST first but writes it into `dir`
  **last**, after every table is durable (temp file, fsync, rename, directory
  fsync) and size-checked against it.
- `open_remote_checkpoint(store, prefix, opts)` (requires
  `opts.read_only`) downloads only the MANIFEST into `opts.path`, places
  every table on a shared tier named `__ondadb_remote_checkpoint__` rooted
  at `prefix`, and opens the database. Reads are range GETs through the
  block cache; reader sizes come from the MANIFEST, so no HEAD per table.
  A read-only `S3Config` (and `anonymous`) is enough.

## Operational notes

**Durability model.** The commit point for every part/tier operation is the
*local* manifest (crash-atomic temp-file + fsync + rename), never a remote
object. ondaDB deliberately has no S3 object CAS: part objects have unique,
never-reused ids with a single writer each, so plain PUTs are safe, and any
shared-pointer coordination (multi-writer S3 pointer CAS) belongs to the
layer above the engine. Consequence: an S3 bucket alone is not a backup — a
usable copy of a tiered database is the DB directory (manifest + WAL + hot
parts) *plus* the tier objects.

`DB::backup`, `DB::checkpoint`, and `DB::clone_column_family` are the exception
to that operational shorthand: each resolves every source table through its
configured tier, writes a durable copy into the destination's default tier,
and clears the copied table's tier/object metadata. Their output is therefore
self-contained and reopens without the source tier configuration or objects.

**Crash residue and table retirement.** A crash mid-move strands either a
copy on the target tier (before the manifest flip) or the source files
(after it). At `DB::open` the sweep lists every non-shared tier through its
backend (a directory listing locally, a LIST on S3) and deletes manifest-known
table ids found on the wrong tier; on the **default tier** it also deletes
unreferenced SST file pairs left by a crash before a manifest install.
Retiring a published table — a compaction input, a FIFO eviction, a dropped
or cleared family — deletes it on its own tier through that tier's backend,
and never on a shared tier, whose objects a sharer may have mounted.

Up to 0.20.0, both the sweep and every retirement resolved default-tier
paths only, so compacting an S3-resident part, dropping a family with S3
parts, or a crash mid-move stranded objects for good. One crash window still
leaks: a crash between a compaction's catalog edit and its input delete
leaves inputs whose ids the manifest no longer knows, and on a named tier the
sweep deliberately leaves unknown ids alone (its root may hold files this
database does not own). That is *storage only* — the manifest is the source
of truth, reads are never affected. To reclaim it, audit the bucket: list
`<root>/cf-<name>/` and delete any `<id>.klog`/`.vlog` the current manifest
does not reference at all. Do not run the audit against a manifest older than
the bucket listing, and never on a shared tier.

**Transient network failures (0.5.0).** Every S3 request carries a bounded
in-backend retry — 4 attempts, 25/50/100 ms backoff, transport-level errors
only (`Hyper`/`Io`; an HTTP 4xx/5xx is never retried). This absorbs the
hyper keep-alive reuse race, whose signature is an *intermittent*
`connection closed before message completed` on an endpoint that otherwise
works (the classic tell: `aws` CLI succeeds against the same
endpoint/credentials while a PUT from the engine fails). If you see that
error *persist* through the retries, the problem is real connectivity, not
the race. Do not wrap engine calls in an outer retry layer — puts are
idempotent and already retried where the failure is visible.

**Downgrade caveat.** Pre-0.3.0 binaries open a 0.3.0 database fine but
re-encode the manifest **without** the partition/tier/max-entry-time tail on
their first flush or compaction (see `docs/formats.md`). Partition stamps
regrow on the next bottom compaction; the **tier column does not** — after a
downgrade-then-upgrade, tier-resident parts resolve to default-tier paths
where no file exists, and the DB fails to open its readers. Never run a
pre-0.3.0 binary against a database with parts on a named tier; for
untiered databases a downgrade merely forgets partition stamps temporarily.

**Testing against MinIO.** The S3 suite compiles under `--features s3` and
no-ops unless an endpoint is configured, so plain `cargo test --features s3`
stays green offline. Against a real MinIO:

```sh
ONDADB_S3_ENDPOINT=http://192.168.65.11:9000 \
ONDADB_S3_KEY=<access-key> ONDADB_S3_SECRET=<secret> ONDADB_S3_BUCKET=<bucket> \
  cargo test --features s3 --test s3_tier -- --nocapture --test-threads=1
```

(`ONDADB_S3_REGION` optional, default `us-east-1`. The same variables drive
the in-module tests in `storage_s3.rs`: `cargo test --features s3 s3_`.)
The suite exercises the full loop: mover pass onto the tier, read-back via
bounded range GETs, idempotent re-run, reopen persistence — and asserts via
`S3Metrics` that a point read fetches individual blocks, never whole files.
