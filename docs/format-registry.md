# yoloDB format registry

ondaDB and wavesdb are converging on **one on-disk format family, yoloDB**
(plan C, `docs/plans/phase-c-yolodb-convergence/plan.md`). Each engine may keep
specialities as optional capabilities, but every number either engine writes
into a shared artifact comes from this page. The failure this registry exists
to prevent is not a missing feature but a **silent misread** — the same number
meaning two different things in two engines that read each other's files.

This page describes **format epoch 1**, which ondaDB 0.10 writes. The numbers
are enforced, not merely documented: `src/format.rs` pins each one with a
`const _: () = assert!(...)` (a collision fails the **build**) and with the
golden tests `format::tests::epoch1_identifiers_are_pinned` and
`tests/epoch1_golden.rs` (a renumbering fails a test).

> **Canonical copy:** since plan C step 2a the registry lives in the shared
> `yolodb-format` repository (`github.com/yannick/yolodb-format`,
> `spec/registry.md`). This page is ondaDB's mirror of it. **Assign there, then
> implement:** a new number lands in `yolodb-format` first, then in
> `src/format.rs` and this page in the same ondaDB change. A number that is
> written down and unimplemented costs nothing; a number implemented and not
> written down is the failure mode above.

## Checksum

Every epoch-1 checksum is **CRC32-C** (Castagnoli, reflected polynomial
`0x82F63B78`; check value `"123456789"` → `0xE3069283`). ondaDB 0.9 documented
CRC32-C but computed CRC-32/IEEE (`0xCBF43926`); that polynomial is used only by
the read-only `legacy_onda` decoders.

## Magics and versions

Every magic is exactly 8 printable ASCII bytes filling a `u64` slot, followed by
a version that counts revisions **within** the epoch. A new magic is minted only
for a future epoch break (`YOLOST02`, …); plan C step 2 lands as epoch 1,
version 2.

| Artifact | Magic | Version | Where | Replaces (0.9) |
| --- | --- | ---: | --- | --- |
| SSTable footer | `YOLOST01` | `format_version` u32 = 1 | last 8 bytes of `.klog` | `WAVESST1` (u64) |
| `MANIFEST` | `YOLODBMF` | u32 = 1 | offset 0 | `WVMF` (u32), v1/v2 |
| `MANIFEST-EDITS` | `YOLODBED` | schema u32 = 1 | offset 0 | `ONDE` (u32) |
| WAL segment | `YOLODBWL` | u32 = 1 | offset 0 of every stripe | *(no header)* |
| Value log (`.vlog`) | `YOLODBVL` | u32 = 1 | offset 0 | *(no header)* |
| CF config blob | `YOLODBCF` | u32 = 1 | offset 0 of the blob | positional + `ONDA*` tails |
| Format-upgrade swap journal | `YOLODBUJ` | u32 = 1 | offset 0 of `<parent>/.<name>.yolo-upgrade.journal` | *(new; states `1` swapping, `2` done)* |
| Catalog pointer (`MANIFEST-CURRENT`, object store) | `YOLODBMC` | u32 = 1 | offset 0 | wavesdb `WDMC` (u32); wavesdb speciality, row R |
| Large-transaction spill chunk | `WVSPILL1` | as wavesdb defines it | offset 0 of a chunk file | *reserved to wavesdb* (row O); kept as is, never in a checkpoint |

The value-file magic `YOLODBVL` heads both kinds of value file: ondaDB's
per-table `.vlog` and wavesdb's shared `<id>.blob` (`CAP_VALUES_SHARED_BLOBS`).
Their headers and value frames are the same bytes; a klog entry's pointer says
which file it addresses. The swap journal is shared too: wavesdb's
legacy-to-epoch-1 migrator (step 2b) writes the same `YOLODBUJ` body as
ondaDB's 0.9 upgrade, so either engine can resolve an interrupted swap.

wavesdb's 0.8 containers (`WAVESST2` footer, `WVMF` manifest, `WDME` edit
log, `WVB2` blob header, headerless WAL and v1 blob files) are *legacy-wavesdb*.
In an epoch-1 position they are `UnsupportedFormat` naming wavesdb's migrator,
exactly as 0.9 ondaDB magics are.

An unknown version is `UnsupportedFormat`. A 0.9 magic in an epoch-1 position
is `UnsupportedFormat` naming the upgrade path; any other foreign magic is
`Corruption` (a WAL segment without a header is `UnsupportedFormat`, refused at
byte 0).

## SSTable footer (96 bytes)

| Off | Field | Notes |
| ---: | --- | --- |
| 0 | index handle: `off u64 \| len u64` | |
| 16 | bloom handle: `off u64 \| len u64` | `(0, 0)` iff no `FLAG_BLOOM` |
| 32 | `num_entries u64` | |
| 40 | `max_seq u64` | |
| 48 | `flags u32` | see below; strict mask |
| 52 | `format_version u32` = 1 | |
| 56 | capability word `u64` | the table's subset, see below |
| 64 | aux handle: `off u64 \| len u64` | `(0, 0)` when no aux block |
| 80 | `crc32c u32` over bytes 0..80 | |
| 84 | reserved `u32` = 0 | non-zero is `Corruption` |
| 88 | magic `YOLOST01` | |

### Footer flags (shared allocation)

| Bit | Meaning |
| --- | --- |
| `0x01` | a bloom block is present |
| `0x02` | the index is a B+tree root |
| others | unassigned — `UnsupportedFormat` |

Footer flags carry **no format meaning** in epoch 1. 0.9's `0x04` (restart
trailers) became unconditional, its `0x08` (vlog v2 frames) became the only vlog
frame, and its `0x10`/`0x20` (extended entries, prefix-delta) moved into the
capability word — which also retires the 0.9/wavesdb collision where `0x04` and
`0x08` meant different things in the two engines.

### Table capability word

A table declares, in its footer, the capability bits a reader needs to decode
it: a subset of `TABLE_CAPS = CAP_EXTENDED_RECORDS | CAP_MERGE_OPERANDS |
CAP_RANGE_DELETES | CAP_PREFIX_DELTA | CAP_VLOG_GROUPING |
CAP_VALUES_SHARED_BLOBS | CAP_WAVES08_BODIES`. A bit outside `KNOWN_CAPS` is
`UnsupportedFormat`; a known database-level bit, a **record-level** bit
(`CAP_MERGE_OPERANDS`, `CAP_RANGE_DELETES`, `CAP_PREFIX_DELTA`) without
`CAP_EXTENDED_RECORDS` — unless the word carries `CAP_WAVES08_BODIES`, whose
blocks declare their encoding per block and which wavesdb 0.8 wrote as
prefix-delta tables, merge operands included, without the extended bit —
`CAP_VLOG_GROUPING` without `CAP_VALUES_SHARED_BLOBS`,
or `CAP_RANGE_DELETES` disagreeing with the aux block's range section is
`Corruption`. The three value and body bits do not need extended records: a
wavesdb table of base entries can still point into shared blob files.

*Assigned (0.24, row V2; `epoch1.md` § Format capabilities).* `TABLE_CAPS`
gains bits 13 and 14, which need no extended records either. In a footer
word, either bit beside bit 9 or bit 10 is `Corruption`. ondaDB implements
both since 0.24 (`sst::check_table_caps`).

## Capability bits (manifest header word, table footer word)

| Bit | Meaning | ondaDB | wavesdb |
| --- | --- | --- | --- |
| 0 | extended (kind-bearing) records | `CAP_EXTENDED_RECORDS` | `CapExtendedRecords` |
| 1 | merge operands | `CAP_MERGE_OPERANDS` | `CapMergeOperands` |
| 2 | range deletes | `CAP_RANGE_DELETES` | `CapRangeDeletes` |
| 3 | prefix-delta blocks | `CAP_PREFIX_DELTA` | `CapPrefixDeltaBlocks` |
| 4 | manifest edit log | `CAP_MANIFEST_EDITS` | `CapManifestEdits` |
| 5 | periodic age stamps | `CAP_PERIODIC_AGE` | `CapPeriodicAge` |
| 6 | transaction decisions | `CAP_TXN_DECISIONS` | `CapTxnDecisions` |
| 7 | managed sequence mode | `CAP_MANAGED_MODE` | `CapManagedMode` |
| 8 | vlog compression grouping | *reserved to wavesdb* | `CapVlogGrouping` |
| 9 | values in shared blob files | read-only (step 2c) | `CapValuesSharedBlobs` (step 2b) |
| 10 | wavesdb native bodies | read-only (step 2c) | `CapWaves08Bodies` (step 2b; native profile since 2d) |
| 11 | unified WAL replay floor | `CAP_WAL_FLOOR` | `CapWALFloor` |
| 12 | range deletes in a prepare frame | `CAP_PREPARED_RANGE_DELETES` | `CapPreparedRangeDeletes` |
| 13 | dictionaries in per-table value files | `CAP_VLOG_DICTIONARIES` (0.24, read and write) | `CapVlogDictionaries` (0.24, compat mode) |
| 14 | compression groups in per-table value files | `CAP_VLOG_GROUPS_PER_TABLE` (0.24, read and write) | `CapVlogGroupsPerTable` (0.24, compat mode) |

**Bits 13 and 14** are *assigned (0.24, row V2)*. The bytes are in
`epoch1.md` § vlog layout (here: `formats.md` § Value-file dictionaries,
§ Value-file groups), and the rationale is in the spec's
`proposals/0.24-parts-checkpoints-values.md` § V2.1. Both are common profile
only, and each is a database bit and a table bit. Neither bit implies another.

- **Bit 13** lets a per-table `.vlog` set header flag `0x1`, hold one
  dictionary frame, and hold codec-7 value frames.
- **Bit 14** lets a per-table `.vlog` set header flag `0x2` and hold group
  frames, which klog entries address with entry flag / modifier `0x08`.

Each bit is taken automatically, persist-before-use, when a family is created
or altered with CF config tag 36 (bit 13) or tag 38 (bit 14) set non-zero.

Either bit beside bit 10 in a catalog word is `UnsupportedFormat`, following
bit 12's precedent (`waves08::KNOWN_CAPS` excludes both). Bit 8 is not reused
because wavesdb 0.23 knows it: it would report a per-table footer carrying bit
8 as `Corruption` rather than refuse the database at open as
`UnsupportedFormat`. `KNOWN_CAPS` is `0x18FF` through 0.23 and `0x78FF` from
0.24 (`format::KNOWN_CAPS_0_23` keeps the older mask for tests of what a 0.23
binary does).

Shared blob files in wavesdb's native profile keep their 2b rules: their
dictionaries need no bit beyond bit 9, and their groups need bits 8 and 9.

Bits 0–6 were assigned identically by both engines independently. 7 was
wavesdb's alone until ondaDB implemented managed sequence mode in the common
profile (below). 8 is a wavesdb speciality; ondaDB reserves it so it cannot
assign it to anything else.

**Bit 7, `CAP_MANAGED_MODE`** (both profiles; divergence row N). The database
allocates no sequence numbers: an external sequencer admits each commit at a
sequence it chose, and history at or above a durable **discard floor** stays
readable without a snapshot. The bit is taken when the database is **created
empty** in managed mode, never later, and never dropped; every later open must
ask for managed mode again. It gates the manifest's managed-sequence section
(db `0x8`) and the edit op that moves it (`SetManagedState`: 15 in schema 1,
16 in schema 2). Database-level only: never in a table's footer word. It adds
no WAL byte: a managed commit is an ordinary frame whose records all carry
the admitted sequence, and record kinds 32 and 33 stay unwritten (§ Record
kinds). An engine that does not implement the mode refuses the database
(`UnsupportedFormat`); one that implements it only for the other profile
refuses the write open and may open read-only. The rules are `yolodb-format`
`spec/semantics.md` § Managed sequences; the bytes are `docs/formats.md`
§ Managed-sequence state.

**Bit 9, `CAP_VALUES_SHARED_BLOBS`** (plan C row V, native speciality). A
table's value pointers (entry flag `0x04`) address a **shared blob file**
`<id>.blob` with a 16-byte `blob_id u64 | offset u64` pair instead of the
table's own `.vlog` with an 8-byte offset; the catalog carries each family's
blob list and each table's blob references (manifest sections cf `0x2`, sst
`0x100`). Blob files are shared between tables and reclaimed by blob GC.
ondaDB **reads** it since step 2c, in a read-only open of a wavesdb directory;
writing it needs blob GC, so the common profile never does.

**Bit 10, `CAP_WAVES08_BODIES`** (native speciality since step 2d; introduced
as interim in step 2b). The directory or table keeps the bodies wavesdb 0.8
wrote inside epoch-1 containers:

- data blocks: the `0xff` block header, no restart trailer in full-key blocks,
  wavesdb's prefix-delta entry layout with its `WDBL` trailer (rows B, C, D);
- CF config blobs: JSON (row G);
- merge statistics in the catalog (sst section `0x80`).

The exact bytes are wavesdb's `docs/format-compatibility.md` at `657a57d`
(v0.8.12), which this bit freezes. Everything else in such a table or
directory is epoch 1: footer, aux block, Bloom, index, block frames, value-file
header and frames, manifest container and sections.

Step 2d made **epoch 1 as specified** the common profile (ondaDB's bodies,
which wavesdb writes in compat mode, `FormatCompat`), so this bit was not
retired: it is wavesdb's **native** profile, the bodies it writes outside
compat mode. Only wavesdb writes it. ondaDB opens such a directory
**read-only** (step 2c) and never read-write; an engine that implements
neither refuses it (`UnsupportedFormat`). The profile is decided once per
directory, from the catalog, and every table's footer must agree with it: a
table whose footer claims the other profile is `Corruption`.

**Bit 11, `CAP_WAL_FLOOR`** (common profile, the 0.20 parity release). The
database records the unified WAL's replay floor (db section `0x10`, edit op
14 in schema 1 and 19 in schema 2): generations below it replay their
control records only, so a generation a prepare keeps on disk past its flush
cannot bring back versions compaction has since changed. `CAP_TXN_DECISIONS`
implies it. Database-level only: never in a table's footer word. The rules
are `epoch1.md` § Replay floor.

**Bit 12, `CAP_PREPARED_RANGE_DELETES`** (common profile, the 0.23 minor;
divergence row L). A prepare frame (kind 16) may hold kind-5 records, the
range deletes of the transaction it prepares. It implies `CAP_TXN_DECISIONS`
(and so bits 0 and 11) and `CAP_RANGE_DELETES`, and is taken before the first
such frame is written. Database-level only: never in a table's footer word.
wavesdb's native profile needs no bit for this, since its own prepare body
always could hold a range delete; the bit is for ondaDB's frames, which both
engines write in the common profile — so ondaDB's read-only open of a native
catalog (`waves08::KNOWN_CAPS`, still `0xFFF`) refuses the bit beside
`CAP_WAVES08_BODIES` as `UnsupportedFormat`. The bytes are `epoch1.md`
§ Kinds 16–18, the reservation rule `semantics.md` § Range deletes.

## Manifest sections

The manifest's optional fields are **flagged sections** in ascending bit order,
each under a strict mask (unknown bit: `UnsupportedFormat`). Layout:
`docs/formats.md` § MANIFEST.

| Word | Bit | Section | Payload |
| --- | --- | --- | --- |
| db (u32) | `0x1` | unified WAL layout | none |
| db | `0x2` | instance nonce | `u64` |
| db | `0x4` | edit-log cursor | `generation u64 \| applied_through u64 \| next_edit_id u64` |
| db | `0x8` | managed-sequence state | `discard_seq u64 \| last_managed_commit u64` (requires `CAP_MANAGED_MODE`; present when either is non-zero, never with both 0) |
| db | `0x10` | unified WAL replay floor | `generation u64`, the lowest generation whose data replays (requires `CAP_WAL_FLOOR` and `0x1`; never 0) |
| cf (uvarint) | `0x1` | unified CF id | `u64`, only when ≠ FNV-1a-64(name) |
| cf | `0x2` | shared blob files | `count \| (blob_id \| size \| live_bytes)*`, uvarints, ascending id (requires `CAP_VALUES_SHARED_BLOBS`) |
| sst (uvarint) | `0x01` | partition | string |
| sst | `0x02` | tier | string |
| sst | `0x04` | object stem | string |
| sst | `0x08` | `max_entry_time` | uvarint (`i64` as `u64`) |
| sst | `0x10` | `last_compaction_time` | uvarint (requires `CAP_PERIODIC_AGE`) |
| sst | `0x20` | range summary | `count \| min_seq \| max_seq \| min_key* \| max_key*` (requires `CAP_RANGE_DELETES`) |
| sst | `0x40` | table capability word | uvarint, ≠ 0; must equal the footer's word and be a subset of the database's |
| sst | `0x80` | merge statistics | `merge_count \| longest_chain` uvarints (requires `CAP_WAVES08_BODIES`; row F decides whether it joins the common profile) |
| sst | `0x100` | shared blob references | `count \| (blob_id \| raw_bytes)*`, uvarints, ascending id (requires `CAP_VALUES_SHARED_BLOBS`) |

A section that requires a bit the database word lacks is `Corruption`:
nothing writes the section before the bit is durable.

## WAL segment layouts

| Byte (segment header offset 12) | Layout | Envelope schema |
| ---: | --- | ---: |
| 1 | one WAL per column family | 1 |
| 2 | unified (cf-id-prefixed keys) | 2 |
| 3 | wavesdb 0.8, one WAL per column family | wavesdb envelope (requires `CAP_WAVES08_BODIES`) |
| 4 | wavesdb 0.8, unified | wavesdb envelope, per-record `cf_id` (requires `CAP_WAVES08_BODIES`) |

Layouts 3 and 4 carry wavesdb's base records and its `0xff | schema=1 | count |
env_flags | …` envelope unchanged (row J converges the envelope, row L the
control records). The segment header, its CRC and the torn-header rules are
the same for every layout.

## Record kinds (WAL envelope, extended SST entries)

| Kind | Meaning | ondaDB | wavesdb |
| ---: | --- | --- | --- |
| 1–5 | put, delete, single-delete, merge, range delete | yes | yes |
| 6–15 | reserved for future data kinds | — | — |
| 16–18 | prepare, commit decision, abort decision | yes | yes |
| 19 | large-transaction spill descriptor | *reserved to wavesdb* | `KindSpillDescriptor` |
| 20–31 | reserved for further transaction control | — | — |
| 32 | managed-sequence ownership | reserved, never written | `KindManagedOwnership` (reserved, never written) |
| 33 | managed-sequence discard floor | reserved, never written | `KindManagedDiscardFloor` (reserved, never written) |
| 34–63 | reserved | — | — |
| > 63 | never assigned — `Corruption`, not `UnsupportedFormat` | — | — |

Kinds 32 and 33 were set aside for managed sequence mode and **have no body**:
no writer of either engine, in either profile, produces them. Managed mode
needs no control record, because every data record already carries its
sequence (the admitted one) and the discard floor lives in the catalog
(manifest db section `0x8`, edit op `SetManagedState`). They stay reserved so
that a later revision can define them; until then ondaDB refuses one as
`UnsupportedFormat` (an assigned kind it does not implement) and wavesdb
admits the number under `CapManagedMode` without ever writing it.

## Entry flags (the flags byte, and the extended modifier word)

| Bit | Meaning | Status |
| --- | --- | --- |
| `0x01` | tombstone | shared |
| `0x02` | has TTL | shared (also a modifier) |
| `0x04` | value in the vlog | shared (also a modifier) |
| `0x08` | wavesdb `FlagVlogGrouped` | **reserved to wavesdb**; ondaDB rejects it. *Assigned (0.24, row V2): shared as `VLOG_GROUPED` in common-profile tables under bit 14, where the value suffix becomes `vlog_off u64 \| in_group_off uvarint`* |
| `0x10` | single-delete | shared |
| `0x20`–`0x80` | unassigned — do not assign; use kinds | — |

ondaDB once named `0x08` `DELTA_SEQ`, an encoding no writer ever produced;
wavesdb independently assigned it to grouped vlog pointers and writes it, so the
bit is wavesdb's. ondaDB's rejection is correct and must stay: it cannot
decompress a group, and failing closed beats misreading a pointer.
Since 0.24 the bit is shared: ondaDB decodes and writes it in a table whose
footer declares bit 14 (`format::check_entry_flags_in`), beside `HAS_VLOG`,
and still rejects it everywhere else — in a table without bit 14 and in every
WAL record.

## Compression codec ids

Stored per block frame and per vlog frame.

| Id | Codec | Epoch 1 |
| ---: | --- | --- |
| 0 | none | written and read |
| 1 | snappy | written and read |
| **2** | ***burned*** — LZ4 in ondaDB 0.9, zstd in wavesdb | never written; `UnsupportedFormat` |
| 3 | zstd | written and read |
| **4** | ***burned*** — LZ4-fast in ondaDB 0.9, zstd in wavesdb | never written; `UnsupportedFormat` |
| 5 | raw deflate | written and read |
| 6 | raw LZ4 block (`lz4_flex`) | written and read (ondaDB `Lz4` and `Lz4Fast`) |
| 7 | zstd with a per-file dictionary | value frames only, in a value file whose header sets flag `0x1` (step 2b, wavesdb). *Assigned (0.24, row V2): also in per-table `.vlog` value and group frames under bit 13. Never in a klog block frame, and never a configured codec (`Corruption`)* |
| 8 | brotli | reserved (plan C row S) |

Ids 2 and 4 are permanently unassigned: each meant a different codec in each
engine, so neither can ever reuse them. Tag-6 bytes are identical to ondaDB
0.9's tag-2 bytes, which is why moving LZ4 cost one constant.

## Bloom filter hash ids

The hash id **leads** the bloom block: `hash u8 | m uvarint | k uvarint | words
u64 LE`, with `1 ≤ m < 2^32` and `1 ≤ k ≤ 30`.

| Id | Hash | Epoch 1 |
| ---: | --- | --- |
| 0 | ondaDB 0.9 FNV-1a (truncated offset basis) | never written; `UnsupportedFormat` |
| 1 | xxh3-64, seed 0, over the user key | written and read |

## Value-log header flags

`flags u32` at offset 12 of the value-file header. An unknown bit is
`UnsupportedFormat`; reserved bytes not claimed by a set flag must be zero
(`Corruption`).

| Bit | Meaning | Header bytes it claims |
| --- | --- | --- |
| `0x1` | the file carries a trained zstd dictionary | 16: `dict_off u64`, 24: `dict_len u32` — the dictionary frame's offset and dictionary length |
| `0x2` | the file holds at least one compression-group frame | none |

Both are written by wavesdb for shared blob files (step 2b, behind
`CAP_VALUES_SHARED_BLOBS`; grouping also behind `CAP_VLOG_GROUPING`). Plan C
row V2 opens them to per-table `.vlog` files. The frames they announce:

```
dictionary frame:  crc32c(dict) u32 | dict_len u32 | dict             (stored raw)
group frame:       crc32c(stored) u32 | codec u8 | stored_len u32 | raw_len u32 | stored
```

A value frame tagged codec 7 is decoded against the file's dictionary; a file
without `0x1` holding one is `Corruption`. A grouped entry (entry flag `0x08`)
addresses a group frame and carries a uvarint in-group offset after its
pointer. The dictionary frame sits after the frames written before training
and is written once; `dict_off ≥ 32` and the frame must lie inside the file.
A shared blob file's header is written when the file is created, with flags 0,
and rewritten once, in place and fsynced, when the file is sealed — the only
point at which the dictionary's location and the presence of groups are known.
No entry pointing at a group or a codec-7 frame is published before the seal,
so a reader that needs either always sees the sealed header.

A wavesdb 0.8 blob header (`WVB2`) stored `dict_id u32` at offset 20; no reader
ever read it, so epoch 1 drops it.

*Assigned (0.24, row V2; the bytes are in `epoch1.md` § vlog layout).*
Per-table `.vlog` files may use both flags:

- flag `0x1` needs footer bit 13;
- flag `0x2` needs footer bit 14.

The frames are unchanged. 0.24 adds these rules:

- The dictionary must be an RFC 8878 § 5 zstd dictionary, starting with the
  magic `0xEC30A437`.
- A codec-7 zstd frame either omits the dictionary ID or carries the
  dictionary's own ID.
- A per-table file never refers to a dictionary in another file.
- A grouped pointer into a file without flag `0x2` is `Corruption`, in both
  profiles.
- The header is rewritten when the per-table writer finishes, before the
  `.vlog` fsync.

## Unified column-family id

FNV-1a-64 of the CF name with the standard offset basis `14695981039346656037`
and prime `1099511628211` — the same function wavesdb uses. A manifest may
override it per family (the CF section above). ondaDB 0.9 used the basis
`1469598103934665603` (one digit short); that survives only in `legacy_onda`.

## CF config TLV tags

`YOLODBCF | version u32 | (tag uvarint, len uvarint, value)*`, tags strictly
ascending, defaults elided, **unknown tags preserved** verbatim across a
decode→encode round trip. Durations are **nanoseconds**. Scalars are one
minimal uvarint; booleans one byte `0`/`1`; codec values are codec ids.

| Tag | Field | Value |
| ---: | --- | --- |
| 1 | `comparator_name` | UTF-8 |
| 2 | `compression` | codec id (u8) |
| 3 | `write_buffer_size` | uvarint |
| 4 | `level_size_ratio` | uvarint |
| 5 | `klog_value_threshold` | uvarint |
| 6 | `enable_bloom_filter` | bool |
| 7 | `bloom_fpr` | f64 bits (u64 LE) |
| 8 | `l1_file_count_trigger` | uvarint |
| 9 | `l0_queue_stall_threshold` | uvarint |
| 10 | `use_btree` | bool |
| 11 | `sync_mode` | u8: 0 none, 1 full, 2 interval |
| 12 | `sync_interval` | uvarint ns |
| 13 | `compression_per_level` | codec id per level. **Never elided when non-empty; absent = empty** (uniform tag 2), whatever the in-memory default — see below |
| 14 | `compaction_style` | u8: 0 leveled, 1 FIFO |
| 15 | `fifo_max_bytes` | uvarint |
| 16 | `fifo_ttl` | uvarint ns |
| 17 | `compression_rules` | `count \| (prefix* \| codec u8)*` |
| 18 | `partition_rules` | `count \| (prefix* \| name*)*` |
| 19 | `tier_rules` | `count \| (prefix* \| tier* \| min_age ns uvarint)*` |
| 20 | `partition_scheme` (derived-scheme name) | UTF-8 |
| 21 | `target_file_size` | uvarint |
| 22 | `l1_base_bytes` | uvarint |
| 23 | `soft_pending_compaction_bytes` | uvarint |
| 24 | `hard_pending_compaction_bytes` | uvarint |
| 25 | `data_block_size` | uvarint, non-zero |
| 26 | `max_cached_vlog_value_bytes` | uvarint |
| 27 | `bloom_fpr_per_level` | f64 bits (u64 LE) per level, each in (0, 1) |
| 28 | `optimize_filters_for_hits` | bool |
| 29 | `periodic_compaction_interval` | uvarint ns |
| 30 | `enable_prefix_delta_keys` | bool |
| 31 | `block_restart_interval` | uvarint in [1, 1024] |
| 32 | `merge_operator_name` | UTF-8 |
| 33 | `bloom_auto_allocate` (plan C P7, wavesdb `BloomAutoAllocate`) | bool; mutually exclusive with tag 27 (`validate`) |
| 34 | `tombstone_density_trigger` | f64 bits (u64 LE), finite and ≥ 0 |
| 35 | `tombstone_density_min_entries` | uvarint |
| 36 | `vlog_dictionary_bytes` | *assigned (0.24, row V2)*: uvarint ≤ 64 MiB. Non-zero turns per-table dictionaries on and takes bit 13 |
| 37 | `vlog_dictionary_train_bytes` | *assigned (0.24, row V2)*: uvarint, the sample budget. 0 means the writer's default (ondaDB: 2 MiB) |
| 38 | `vlog_group_bytes` | *assigned (0.24, row V2)*: uvarint ≤ 64 MiB, the raw group target. Non-zero turns per-table grouping on and takes bit 14 |

Tag 13 is the one exception to "defaults elided": its default moved from the
empty list to `[None, LZ4, Zstd]` (plan C P10), so a blob written before the
change (tag absent) must keep meaning *empty*. Encoders therefore write tag 13
whenever the list is non-empty — the default included — and decoders read an
absent tag 13 as an empty list. The 0.9 legacy decoder applies the same rule.

Unknown and reserved tags are preserved **in tag order**, merged among the
known ones on re-encode — a tag reserved below the highest known one would otherwise be appended
out of order, and the decoder refuses an out-of-order blob.

## Edit-log op codes

| Code | Op | Code | Op |
| ---: | --- | ---: | --- |
| 1 | `AddTable` | 7 | `SetNextFileID` |
| 2 | `RemoveTable` | 8 | `SetGlobalSeq` |
| 3 | `UpdateTable` | 9 | `SetWalLayout` |
| 4 | `CreateCF` | 10 | `SetNonce` |
| 5 | `DropCF` | 11 | `SetCapability` |
| 6 | `SetCFConfig` | 12 | `RemoveTables` |
| | | 13 | `SetCFUnifiedId` (plan C F5′) |
| | | 14 | `SetWalFloor` (requires `CAP_WAL_FLOOR`) |
| | | 15 | `SetManagedState` (requires `CAP_MANAGED_MODE`) |

16–63 are unassigned (`Corruption` naming the op index); ≥ 64 never assigned.
`UpdateTable` field-mask bits: `0x01` level, `0x02` tier, `0x04` object, `0x08`
partition, `0x10` max_entry_time, `0x20` last_compaction_time, present values in
ascending bit order. Plan C step 2 row I merges this table with wavesdb's
18-op `WDME` table.

### Edit-log schemas

The `MANIFEST-EDITS` header's `schema` word names the op table its records
use; the header and the record framing are the same for every schema.

| Schema | Op table | Writer |
| ---: | --- | --- |
| 1 | the table above | ondaDB |
| 2 | wavesdb's 18 ops, payloads as wavesdb 0.8 encodes them (requires `CAP_WAVES08_BODIES`) | wavesdb (step 2b) |

Schema 2's op codes, for the record (row I merges the two tables):

| Code | Op | Code | Op | Code | Op |
| ---: | --- | ---: | --- | ---: | --- |
| 1 | `AddTable` | 7 | `CreateCF` | 13 | `SetWALLayout` |
| 2 | `RemoveTable` | 8 | `DropCF` | 14 | `SetNonce` |
| 3 | `UpdateTable` | 9 | `RenameCF` | 15 | `SetCapability` |
| 4 | `AddBlob` | 10 | `SetCFConfig` | 16 | `SetManagedState` |
| 5 | `UpdateBlob` | 11 | `SetNextFileID` | 17 | `TxnDecision` |
| 6 | `RemoveBlob` | 12 | `SetGlobalSeq` | 18 | `SetRun` |
| | | | | 19 | `SetWALFloor` (as schema 1's 14) |

The same code means a different op in each schema (4 is `CreateCF` in schema 1
and `AddBlob` in schema 2), which is why a reader dispatches on the schema
word, never on the codes.

Schema 1's 15 and schema 2's 16 are the same op, `SetManagedState`, with the
same payload (`mask uvarint \| [discard_seq uvarint] \| [last_managed_commit
uvarint]`, mask `0x1` and `0x2`); only the code differs: each table took its
own next free code, and a reader never maps codes across schemas.

## Parts and object-store checkpoints (0.24)

*Assigned (0.24, rows P and Q)* in the canonical registry; the rules are in
`spec/epoch1.md` § Parts, tiers and partitions and § Object-store checkpoints
(rationale: `spec/proposals/0.24-parts-checkpoints-values.md`), and
**implemented by ondaDB 0.24** (`docs/formats.md` § Parts and object-store
checkpoints). The two rows add no capability bit, edit op or manifest section;
their catalog bytes are already epoch 1. What they fix are the constants and
names below.

| Item | Value |
| --- | --- |
| part digest preamble | the 14 ASCII bytes `yolodb/part/v1`, replacing ondaDB's `ondadb/part/v1` and wavesdb's `wavesdb/part/v1` (decision D-P1); `parts::PART_DIGEST_PREAMBLE` |
| part digest check value, zero tables | `4ec8b4316601ed284adee3359d3d1300d46d6290c2e3293ecea96e569ad89fc5` |
| detached-part directory | `<cfdir>/detached/<partition>/` holding `<id>.klog`, plus `<id>.vlog` (common) or `<blob_id>.blob` (native) |
| detach marker | `.detach-incomplete`, an empty file present while a detach links its files; `parts::DETACH_INCOMPLETE_MARKER` |
| freeze marker | `.freeze-incomplete`, an empty file. An open of a directory that holds it is refused; `parts::FREEZE_INCOMPLETE_MARKER` |
| object-store checkpoint keys | `<prefix>/MANIFEST`, written last, and `<prefix>/<cfdir>/<id>.klog`, plus `<id>.vlog` (common) or `<blob_id>.blob` (native). No other key belongs to a checkpoint |

## Aux-block section tags

| Tag | Section |
| ---: | --- |
| 1 | range-delete fragments |
| 2.. | unassigned — `UnsupportedFormat` at open |

## Value-level formats (shared with wavesdb)

These live **inside values**, not in any engine artifact: no capability bit,
record kind or manifest change gates them, and the engine never inspects a
value to decide whether it is one. They are registered here because both
engines read and write the same bytes, so a number in them is as shared as any
above.

### Wide-column entity frame, version 1 (ondaDB `src/entity.rs`, wavesdb `internal/entity/entity.go`)

| Offset | Size | Field | Rule |
| --- | --- | --- | --- |
| 0 | 4 | magic | ASCII `WVE1` |
| 4 | 1 | version | `1`; anything else ⇒ `NotEntity` |
| 5 | 1 | flags | `0`; anything else ⇒ `NotEntity` (reserved for a future header-only checksum variant) |
| 6 | 4 | header length `H` | `14 + directory bytes`; `14 ≤ H ≤ len − 4` |
| 10 | 4 | column count `N` | `N ≤ 4096` and `10·N ≤ H − 14` |
| 14 | `H − 14` | directory | `N × (nameOff u32, nameLen varint, valOff u32, valLen varint)`, ending exactly at `H` |
| `H` | `len − H − 4` | payload | `name₀ value₀ name₁ value₁ …`, packed in directory order, no gaps |
| `len − 4` | 4 | checksum | CRC32-C over `[0, len − 4)` |

Little-endian; varints are LEB128 of at most 5 bytes and at most `u32::MAX`.
Offsets are relative to `H`; names are 1–4096 bytes and unique; the whole frame
is at most 64 MiB. The frame is canonical (decode → encode is the identity).
Error classes: structure ⇒ `NotEntity`, checksum only ⇒ `Corruption` (the CRC
is checked last). Pinned by `tests/entity.rs`, whose golden frames were
produced by wavesdb's own `EncodeEntity`.
