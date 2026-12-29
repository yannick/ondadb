# On-disk formats — yoloDB format epoch 1

Every persisted byte, exactly. All fixed-width integers are **little-endian**;
varints are unsigned LEB128 (`uvarint`) or zig-zag LEB128 (`varint`) — see
`encoding.rs`. The integrity checksum everywhere is **CRC32-C** (Castagnoli;
`encoding::checksum`, the `crc32c` crate, check value `"123456789"` →
`0xE3069283`).

This is **format epoch 1** of the yoloDB family (plan C,
`docs/plans/phase-c-yolodb-convergence/plan.md`), which ondaDB writes from
0.10. Every magic, version, flag, capability bit, kind, codec id and config
tag named here is registered in [`format-registry.md`](format-registry.md) and
pinned in `src/format.rs` by a `const` assertion and a golden test; the byte
corpus is `tests/fixtures/epoch1/` (`tests/epoch1_golden.rs`). The ondaDB 0.9
formats this epoch replaced are summarized in the appendix; they are read only
by `src/legacy_onda/`.

The engine-neutral specification is `spec/epoch1.md` in the shared
`yolodb-format` repository (`github.com/yannick/yolodb-format`), with the same
golden corpus under `corpus/epoch1/`. This file is ondaDB's copy, plus the two
ondaDB-only sections (upgrading a 0.9 directory, the 0.9 appendix). A format
change lands in `yolodb-format` first (spec, registry, corpus), then here, in
the registry mirror, in the golden corpus and in a release note.

## Internal keys (`format.rs`)

```
internal_key = user_key || big_endian(!seq)        (TRAILER_SIZE = 8)
```

Complementing the sequence makes **higher seqs sort first** within a user key
under plain byte-wise comparison of the trailer, so a forward seek to
`(user_key, !read_seq)` lands on the newest visible version. Internal order
everywhere is `(user_key asc via the CF comparator, seq desc)` —
`sst::cmp_internal` is the reference implementation.

Entry flag bits (`format::flags`, shared by WAL + SSTable):
`TOMBSTONE=0x01, HAS_TTL=0x02, HAS_VLOG=0x04, SINGLE_DELETE=0x10`.
`KNOWN_ENTRY_FLAGS = 0x17` is the mask every entry may carry. `0x08` is
`VLOG_GROUPED` (0.24, row V2; wavesdb's `FlagVlogGrouped`, shared): valid
only in an SSTable entry of a table whose footer declares
`CAP_VLOG_GROUPS_PER_TABLE`, and only beside `HAS_VLOG` (§ Grouped value
pointer); `Corruption` anywhere else, every WAL record included. It once
named a `DELTA_SEQ` encoding no writer ever produced. Flags are modifiers,
never an extensibility mechanism — new record semantics get a record *kind*,
not a spare bit.

**Strict decoding** (`format::check_entry_flags`, called by both
`wal::decode_record` and `sst::decode_entry`). An entry is rejected as
`Corruption` when it sets a bit outside `KNOWN_ENTRY_FLAGS`, or carries a
combination no writer can produce:

| Rejected | Why unproducible |
|---|---|
| `flags & !0x17` | no writer ever sets those bits |
| `SINGLE_DELETE` without `TOMBSTONE` | a single-delete *is* a tombstone |
| `TOMBSTONE` with `HAS_VLOG` | `Writer::add` separates a value only when `!tombstone` |

The three encode sites — `memtable::flag_bits`, `wal::encode_record_body`,
`sst::encode_entry` — all build their byte through
`format::normalized_entry_flags`, which repairs both invariants (and
debug-asserts them first). That normalization is what makes the decode-side
strictness safe: `wal::RecordRef` is public, so a caller outside the crate can
construct `{ tombstone: false, single_delete: true }`, and writing bytes we then
refuse to read would turn a caller's mistake into an unopenable database.

### Error taxonomy

| Error | Meaning | Examples |
|---|---|---|
| `Corruption` (code `-5`) | the bytes contradict a format this binary *does* implement | unknown entry-flag bit, `SINGLE_DELETE` without `TOMBSTONE`, a manifest section a writer cannot produce, a record that fails to decode inside a CRC-valid WAL frame, a table whose footer declares the other body profile than its catalog, any checksum mismatch outside a torn tail |
| `UnsupportedFormat` (code `-16`) | the bytes are well-formed but name a feature this binary does not implement | an unknown artifact version, a footer flag outside `0x03`, a capability bit outside `KNOWN_CAPS`, an unknown manifest section flag, a burned or unimplemented codec id, an assigned-but-unimplemented record kind (`< 64`), an unknown WAL envelope schema or segment layout, an unknown SST aux-section tag, an unknown config enum value, and any 0.9 artifact (read through `legacy_onda`) |

A record kind **≥ 64 is `Corruption`, not `UnsupportedFormat`**: that range is
never assigned to anything, so those bytes cannot have come from a newer writer.

A **torn tail** is neither: a short header, a short payload or a frame CRC
mismatch is the expected residue of a crash mid-write and ends that WAL stripe
cleanly (`Ok`).

### Format capabilities (`format.rs`)

A capability is the durable *permission* to write a newer artifact, taken once —
before the first byte using it exists — through
`DB::enable_format_capabilities`. The database's word is the fixed `caps u64`
field of the manifest header; each SSTable additionally declares the subset its
own bytes use in its footer's capability word (§ Footer).

| Bit | Symbol | Owner feature |
|---:|---|---|
| `1 << 0` | `CAP_EXTENDED_RECORDS` | 1.0 — kind-bearing record envelopes |
| `1 << 1` | `CAP_MERGE_OPERANDS` | 1.1 |
| `1 << 2` | `CAP_RANGE_DELETES` | 1.2 |
| `1 << 3` | `CAP_PREFIX_DELTA` | 2.1 |
| `1 << 4` | `CAP_MANIFEST_EDITS` | 2.2 |
| `1 << 5` | `CAP_PERIODIC_AGE` | 0.3 |
| `1 << 6` | `CAP_TXN_DECISIONS` | 3.2 — prepare/decision records; implies `CAP_EXTENDED_RECORDS` and `CAP_WAL_FLOOR` |
| `1 << 7` | `CAP_MANAGED_MODE` | managed sequence mode (§ Managed-sequence state); taken only by the open that creates the database |
| `1 << 11` | `CAP_WAL_FLOOR` | the unified WAL's replay floor (§ Replay floor) |
| `1 << 12` | `CAP_PREPARED_RANGE_DELETES` | 3.2 with 1.2 — a prepare frame may hold range deletes (§ Kinds 16–18); implies `CAP_TXN_DECISIONS` and `CAP_RANGE_DELETES`; taken by the first such `Txn::prepare` |
| `1 << 13` | `CAP_VLOG_DICTIONARIES` | 0.24 — a per-table `.vlog` may carry a dictionary and codec-7 frames (§ Value-file dictionaries); table- and database-level |
| `1 << 14` | `CAP_VLOG_GROUPS_PER_TABLE` | 0.24 — a per-table `.vlog` may carry group frames, addressed by grouped entries (§ Value-file groups); table- and database-level |

`KNOWN_CAPS = 0x18FF` through 0.23 and `0x78FF` from 0.24 (bits 8–10 are
wavesdb's native profile, in the registry).

Bits 13 and 14 are common-profile only. Each is taken automatically, through
the enable protocol below, when a family is created or altered
(`DB::create_column_family(s)`, `DB::alter_column_family`) with config tag 36
(bit 13) or tag 38 (bit 14) non-zero — the `CAP_MERGE_OPERANDS` precedent —
and a writer uses one only while the database holds it
(`ColumnFamily::value_file_opts`). Neither bit implies another, and neither
needs `CAP_EXTENDED_RECORDS` in a footer. Either bit beside
`CAP_WAVES08_BODIES` in a catalog word is `UnsupportedFormat`; in a footer
word, either bit beside bit 9 or bit 10 is `Corruption`. The values are an interoperability contract with wavesdb:
a bit is never renumbered, only retired. Enabling is **one-way and idempotent**.
A bit outside `KNOWN_CAPS` in a manifest or a footer is `UnsupportedFormat`.

The enable protocol (`DbInner::enable_capability`) is persist-before-use:
refuse a poisoned or read-only database → return `Ok` if the bits are already
active → stage them into `caps_durable` and `persist_manifest` → only then flip
the `caps` word write paths check. The two words exist precisely so the encoder
never writes a bit the database is already using, and never omits one it is.
A failed persist fail-stops the database, leaves `caps` untouched, and rolls the
staged word back: a reopen sees the pre-enable state.

### Record kinds and modifiers (`format.rs`)

The legacy flags byte is nearly exhausted (five of eight bits), so extended
records carry a **kind** instead:

| Kind | Meaning | Owner |
|---:|---|---|
| 1 | put | 1.0 |
| 2 | delete | 1.0 |
| 3 | single_delete | 1.0 |
| 4 | merge operand | 1.1 |
| 5 | range delete | 1.2 |
| 6–15 | reserved (data kinds) | — |
| 16 | prepare | 3.2 |
| 17 | commit decision | 3.2 |
| 18 | abort decision | 3.2 |
| 19–31 | reserved (transaction control) | — |
| 32–63 | reserved | — |
| ≥ 64 | **never assigned** | — |

Modifiers keep the legacy bit values so an extended entry and a legacy entry
describe the same thing with the same numbers: `HAS_TTL = 0x02`,
`HAS_VLOG = 0x04` (SSTable only), `modifiers::KNOWN = 0x06`. `TOMBSTONE` and
`SINGLE_DELETE` are *not* modifiers — they are kinds 2 and 3. An unknown
modifier bit is `Corruption`: modifiers are not capability-gated, so no writer
of any vintage may set one.

The byte patterns these rules accept are pinned by the epoch-1 golden corpus in
`tests/fixtures/epoch1/` (`tests/epoch1_golden.rs`), which the live encoders
must reproduce byte for byte and which the tests decode by hand. Those files
change only by an explicit, reviewed regeneration (the `#[ignore]`d
`regenerate_epoch1_fixtures`).

## WAL (`wal.rs`)

File set per generation (a generation = one memtable lifetime; its files are a
*segment*):

```
wal-<gen>.log            stripe 0 — its presence marks the generation
wal-<gen>.log.s1 .. .s3  stripes 1..3   (only for SyncMode::None/Interval,
                         and never in a managed database)
```

`SyncMode::Full` uses a single stripe so group commit can amortize the fsync.
Committing threads own a sticky stripe (`my_stripe`), eliminating file-mutex
convoys. Replay reads all stripes; cross-stripe order is immaterial (seq
decides visibility). Deletion must use `wal::remove_wal_files(base)`.

### Segment header (32 bytes, offset 0 of every stripe file)

```
off len field
  0   8 magic "YOLODBWL"
  8   4 version u32 = 1
 12   1 layout u8          1 = per column family (envelope schema 1)
                           2 = unified            (envelope schema 2)
 13   3 reserved = 0
 16   8 generation u64     must equal the <gen> in the file name
 24   4 reserved = 0
 28   4 crc32c u32 over bytes 0..28
```

Frames start at offset 32. `Wal::open(path, mode, interval, SegmentId)` writes
the header into every new stripe and **fsyncs it before the open returns**, so
no frame is ever appended ahead of a durable header. That ordering is what makes
the torn-header rule safe:

| First bytes of a stripe | Replay | Reopen for append |
|---|---|---|
| zero-length file (created, never written) | empty | header written |
| a short prefix of the magic, or all zero, shorter than 32 bytes | empty (torn header) | truncated, header rewritten |
| exactly 32 bytes, CRC mismatch or all zero | empty (torn header) | truncated, header rewritten |
| anything else without the magic — a 0.9 WAL is frames from byte 0 | `UnsupportedFormat` at byte 0 | `UnsupportedFormat` |
| unknown version, unknown layout byte | `UnsupportedFormat` | same |
| CRC mismatch with frames behind it; reserved bytes set; a layout or generation other than the file's name and place say | `Corruption` | same |

A torn header can only sit on a file holding no frame, because the header was
durable before the first frame was written — so treating it as empty loses
nothing, exactly as a torn tail loses nothing.

Frame — **one frame per committed batch** (atomic replay unit):

```
[payload_len u32][crc32c(payload) u32][payload]
```

Payload = records back-to-back, each:

```
flags u8 | key_len uvarint | val_len uvarint | seq uvarint
| ttl varint (only if HAS_TTL) | key bytes | value bytes
```

Replay (`Wal::replay`) splits the two tail cases:

- short/torn header, short payload, or CRC mismatch ⇒ **clean end of that
  stripe** (`Ok(last_seq)`) — the expected crash residue;
- a record that fails to decode *inside* a CRC-verified frame ⇒
  **`Err(Corruption)`** propagated out of `Wal::replay`. Those bytes reached
  disk intact and still contradict the format, so swallowing them would hide
  real corruption behind the crash-recovery path.

A frame with `payload_len == 0` is legitimate (`Wal::append_batch(&[])` is
public API) and is skipped; replay continues with the frames behind it. A frame
is applied all-or-nothing. WAL bytes are never compressed.

Replay callbacks receive a `wal::ReplayRecord`, not a bare `Record`: later
record kinds are not all point writes, so callers match on the kind rather than
assume one.

### Envelope payload (`CAP_EXTENDED_RECORDS`)

The frame is unchanged; the **first payload byte** selects the form:

```
payload[0] == 0xFF  →  envelope
otherwise           →  legacy record stream (strictly masked flags byte)
```

`0xFF` is safe as a discriminator: a legacy payload starts with a flags byte and
no writer produces one above `KNOWN_ENTRY_FLAGS` (`0x17`).

```
envelope := 0xFF | schema uvarint | count uvarint | record × count

schema 1 = per-CF layout   (keys are user keys)
schema 2 = unified layout  (keys carry the 8-byte big-endian CF-id prefix
                            INSIDE the key, exactly as the legacy unified
                            layout writes them — there is no separate cf-id
                            field: a LEB128 id would cost more than the fixed
                            8 bytes already there)

record := kind uvarint | modifiers uvarint
        | alen uvarint          ← legacy klen slot
        | blen uvarint          ← legacy vlen slot
        | seq uvarint
        | ttl varint            (only if modifiers & HAS_TTL)
        | a bytes               ← legacy key slot
        | b bytes               ← legacy value slot
```

The legacy field order is preserved deliberately, so `append_batch`'s exact
frame-size precompute survives as a one-line variation. The slots are named
generically because kind 5 puts a range's `(start, end)` in them rather than
`(key, value)`; for kinds 1–4 they are `(key, value)`, and a delete has
`blen = 0`. A point record costs **+1 byte** versus legacy (the kind uvarint;
modifiers replace the flags byte), plus 3 bytes of envelope header per frame.

Writer rule: envelopes are emitted iff `caps & CAP_EXTENDED_RECORDS != 0` — a
per-database decision, never a per-frame one — and **replay accepts both forms
forever**, so a file written across an enable replays whole. Decode errors:
unknown `schema` → `UnsupportedFormat`; `kind > 63` → `Corruption`; an assigned
but unimplemented kind → `UnsupportedFormat`; unknown modifier bit →
`Corruption`; a `count` that disagrees with the payload in either direction →
`Corruption`, so an envelope frame can never deliver a partial batch.

A database enables no capability by default and therefore writes no envelopes.
Emission is decided **per batch, not per database**: `ColumnFamily::apply_commit`
(and `UnifiedStore::apply`) writes an envelope frame iff the batch carries
something the legacy record cannot spell — a record whose kind is not a point
kind (1.1's merge operand) or a range delete (1.2). `Wal::append_batch_enveloped`
is the codec entry point for a point-only batch, `append_batch_envelope` for one
mixing points and ranges. Checking the batch rather than the database keeps every
ordinary commit byte-identical to what 0.8.2 wrote, including on a family that
merely *has* a merge operator.

#### Kind 5 — range delete (1.2)

```
record := 5 | 0 (no modifiers) | alen uvarint | blen uvarint | seq uvarint
        | a bytes (= start) | b bytes (= end)
```

No TTL and no vlog: a range tombstone has no value to expire or separate, so a
non-zero modifier word here is `Corruption`, as is an empty bound (an empty
`end` would delete nothing and an empty `start` is indistinguishable from
absent). The interval is half-open — `end` is never itself deleted.

**Schema 1** carries user keys. **Schema 2** carries the 8-byte big-endian
cf-id prefix on **both** bounds, exactly as it does on a point key; a span can
never cross a cf-id boundary, because both bounds come from one `delete_range`
call on one column family, and that is asserted at encode rather than assumed.

In both schemas the interval is one of the **family's comparator**: `start`
sorts strictly before `end` in that order, which need not be byte order (a
`reverse` family's `[k7, k4)` is a valid record), and under schema 2 that is
the order of what follows the prefix. A reader must resolve the family from
the prefix and apply the span in the family's order. ondaDB 0.9.0 to 0.20.1
replayed a schema-2 span in byte order instead (CHANGELOG, the release after
0.20.1): the frames those versions wrote are correct and replay correctly now.

A commit holding a range delete writes **one** envelope frame carrying both
kinds. One frame, because WAL batch atomicity (invariant 3) is per frame — two
frames could replay half a commit.

#### Kinds 16–18 — transaction control (3.2)

Durable prepared transactions write three frame shapes, all **schema 2**
(unified layout only: per-CF WALs cannot atomically establish a record across
independent logs). They are gated by `CAP_TXN_DECISIONS`, which
`enable_format_capabilities` expands to include `CAP_EXTENDED_RECORDS` — a
control record *is* a kind-bearing envelope record, so enabling one without the
other would authorize bytes the manifest does not describe. Both land in one
manifest write. With the bit unset, `Txn::prepare` is refused with
`InvalidArgs` naming the call that turns it on, and **no control frame is ever
written**: that is what makes the feature inert on disk before it is enabled.

**Every control record carries `seq = 0`.** `Wal::replay_file` derives its
high-water mark from record sequences, and that value becomes
`inner.observe_seq(unified_max_seq)`. A prepare frame must never raise the
watermark: its records are not committed and may yet be aborted. `0` is an
unambiguous sentinel — a real record can never carry it (`next_seq` starts at
`manifest.global_seq + 1 ≥ 1`) and `observe_seq` already returns early on it.
The watermark for a *committed* prepare comes from the decision instead, in
recovery pass 2, via an explicit `observe_seq(commit_seq + count - 1)`.

**Kind 16 — prepare.** One frame, `count = 1 + N`:

| # | kind | modifiers | alen | blen | seq | a | b |
|---|---|---|---|---|---|---|---|
| 0 | 16 | 0 | 16 | `8*C` | 0 | the 16-byte transaction id | `C` CF ids, `u64` **LE** each |
| 1..N | 1 / 2 / 3 / 4 | `HAS_TTL`? | `8+len(uk)` | value len | 0 | `cf_id` **BE** ‖ user key | value (kind 4: the operand) |
| 1..N | 5 | 0 | `8+len(start)` | `8+len(end)` | 0 | `cf_id` **BE** ‖ start | the same `cf_id` **BE** ‖ exclusive end |

One frame for the id and the whole writeset, because a prepare is atomic exactly
as a commit is: a torn tail must drop both together, never leave a registered
reservation with half a writeset behind it. The cf-id list is little-endian
because it is a *payload* integer list; the prefix inside each key stays
big-endian because that is what orders the unified memtable.

A **kind-5 record** in a prepare frame is a range delete the transaction
holds, in the bytes § Kind 5 gives it under schema 2 — no modifiers, both
bounds non-empty and behind the same cf-id prefix — with `seq = 0`. It needs
`CAP_PREPARED_RANGE_DELETES` (bit 12), which `Txn::prepare` takes durably
before it writes the first such frame: a binary of 0.20–0.22 reads a prepare
frame holding anything but a point write or a merge operand as `Corruption`,
and the bit makes it refuse the database as `UnsupportedFormat` before it
reads a WAL at all. The bit is database-level, never in a table footer: once
the prepare commits, the tombstone reaches tables under `CAP_RANGE_DELETES`
like any other. The records keep the order the transaction wrote them in,
points and ranges interleaved, because record `i` installs at
`commit_seq + i` (kind 17) — a range delete masks the frame's earlier records
it covers and not its later ones. `Txn::prepare` never writes a frame where
that matters (a range delete covering a point write of its own transaction is
`InvalidArgs`, as at `commit`), but the other engine's frame may, and both
installers honour the order.

**Kind 17 — commit decision.** One frame, `count = 1`:

| # | kind | modifiers | alen | blen | seq | a | b |
|---|---|---|---|---|---|---|---|
| 0 | 17 | 0 | 16 | 16 | 0 | id | `commit_seq u64 LE` ‖ `count u64 LE` |

`commit_seq` is the **first** sequence of the reserved block and `count` the
record count. Carrying both makes the decision self-sufficient: replay can raise
the watermark to `commit_seq + count - 1` without having found the prepare
frame. Without that, a crash between the decision fsync and the memtable apply
would leave no record carrying those sequences, `next_seq` would restart below
`commit_seq`, and the next ordinary commit would **reuse** them — a direct
violation of invariant 5.

`count` **is** the prepare's record count, and recovery holds the pair to it:
a commit decision whose count differs from the number of records in the
prepare it resolves is `Corruption` at the open, on either side of the replay
floor, as in wavesdb. The count moves the watermark and the record count is
how many sequences the install takes; fewer counted than installed would hand
the next commits sequences already in the memtable.

**Kind 18 — abort decision.** One frame, `count = 1`: kind 18, `alen = 16`
(the id), `blen = 0`.

**Frame-shape rules, enforced at decode.** A control frame is decoded as a
*unit*, so recovery never infers grouping from callback adjacency:

- a frame whose first record is kind 16 holds exactly one kind-16 record
  followed by records of kinds 1/2/3/4 and, in a database with
  `CAP_PREPARED_RANGE_DELETES`, kind 5, every record with `seq == 0` — any
  other kind, a kind 5 without the bit, or any non-zero sequence, is
  `Corruption`;
- a kind-5 record in a prepare frame has no modifier, and each bound is the
  8-byte cf-id prefix followed by at least one byte, the same prefix on both —
  anything else is `Corruption`, as is one under schema 1;
- every other record of a schema-2 prepare frame has a key of at least the
  8-byte cf-id prefix (exactly the prefix is a family's empty key) — a shorter
  one is `Corruption`, never skipped: the decision counts its block over every
  record of the frame, so a dropped record would shift each one after it;
- a frame whose first record is kind 17 or 18 has `count == 1` and `seq == 0`,
  and its `b` slot is exactly 16 bytes (17) or empty (18);
- a commit decision's block fits the sequence space: `commit_seq + count - 1`
  does not overflow a `u64` (an empty block, `count = 0`, is any
  `commit_seq`) — otherwise `Corruption`, and the writer refuses to produce
  it;
- a control kind appearing anywhere but as a frame's **first** record is
  `Corruption` — it names a placement no writer produces;
- an id that is not 16 bytes, or a cf-id list whose length is not a multiple of
  8, is `Corruption`.

The cf-id list is **not** checked against the records' prefixes, by ondaDB or
by wavesdb: it is a summary the writer derives from them. Recovery therefore
takes nothing from it — a prepare's families are the ones its records'
prefixes name (`list_prepared`, and the check that refuses a drop or clear of
a family a prepare writes to).

The dispatch costs one uvarint peek per frame on the data path: the decoder
reads the first record's kind and only then chooses the control path, rather
than materializing every frame's records before classifying it.

## SSTable (`sst/`)

Two files: `<id>.klog` (always) and `<id>.vlog` (created lazily on the first
value with `len >= klog_value_threshold`, default 512 — WiscKey separation).

### klog layout

```
[data block 0] … [data block N-1] [bloom block?] [aux block?] [index block(s)] [footer 96B]
```

**The metadata region.** Every block the opener reads (aux, Bloom, the flat
index or every B+tree node) lies after the last data block, so those blocks
and the footer form one contiguous range ending at EOF; a B+tree's levels are
written bottom-up, each left to right. wavesdb's epoch-1 writer keeps the same
property (its order inside the region may differ). Readers rely on it only as
an optimization — a table open reads that range speculatively in one request
(`Options::table_open_tail_bytes`, `src/table_open.rs`) and falls back to one
read per block for anything outside it — so it is not a format rule a reader
may refuse a table for, and no byte changed when the open started using it.

Every block (data/bloom/aux/index) is framed by `block.rs`:

```
[codec u8][comp_len u32][raw_len u32][crc32c(payload) u32][payload]
```

`codec` is an epoch-1 codec id (§ Codec ids); if compression does not shrink a
block it is stored with codec `0`. The CRC covers the stored payload, and it is
checked **before** the codec byte is interpreted, so a flipped codec byte is
`Corruption` and only an intact frame naming an unimplemented codec is
`UnsupportedFormat`. Data blocks target `ColumnFamilyConfig::data_block_size` raw
bytes (default 4 KiB), counting the restart trailer the block will carry — it
rides inside the framed payload, so a block cut on its entries alone overshoots
the target by `4 * R + 4`. Block handles make each file self-describing, so
changing the policy does not affect reads of existing tables.

**Every data block carries a restart trailer** (0.9 made it optional behind a
footer flag):

```
entries … | restart_off u32 × R | R u32
```

one anchor per `restart_interval` entries (`ColumnFamilyConfig::
block_restart_interval`, default 8, in `[1, 1024]`; `WriterOptions::
restart_interval = 0` — 0.9's "no trailer" — is refused). The first anchor is
at offset 0, anchors strictly increase, and point reads and seeks binary-search
them.

The entry layout is table-level and read from the footer's **capability word**:
without `CAP_EXTENDED_RECORDS` the *base* layout below; with it the extended
layout; with `CAP_PREFIX_DELTA` as well, the prefix-delta layout.

Base data-block entry (`sst::encode_entry` / `decode_entry`):

```
flags u8 | key_len uvarint | val_len uvarint | seq uvarint
| ttl varint (if HAS_TTL) | key bytes
| value bytes            (inline; if !HAS_VLOG)
| vlog_off u64           (if HAS_VLOG; val_len = logical value length)
```

Entries are appended in internal order; each block's index separator is the
block's **last** `(user_key, seq)` (shortened under a bytewise comparator).

**Grouped value pointer** (`CAP_VLOG_GROUPS_PER_TABLE`, 0.24). In a table
whose footer declares bit 14, an entry may set `VLOG_GROUPED` (`0x08`) — in
the flags byte of the base layout, or in the modifier word of the extended and
prefix-delta layouts — always together with `HAS_VLOG`. In every layout its
value suffix then becomes:

```
| vlog_off u64 | in_group_off uvarint
```

`vlog_off` addresses a group frame (§ Value-file groups), `val_len` is the
member's raw length, and the member is
`payload[in_group_off .. in_group_off + val_len]`. `0x08` without footer bit
14, or without `HAS_VLOG`, is `Corruption`. This is wavesdb's
`FlagVlogGrouped` with an 8-byte pointer in place of its 16-byte
`(blob_id, offset)`. `DecEntry` keeps the group frame in `vlog_off` and the
flag in `flags`; the in-group offset is re-read from the block
(`DecEntry::in_group`), so the decoded entry stays the size it was.

#### Extended entry layout (`CAP_EXTENDED_RECORDS` in the footer word)

When the footer declares `CAP_EXTENDED_RECORDS`, **every** data-block entry in
the table uses the kind-bearing layout instead:

```
kind uvarint | modifiers uvarint | key_len uvarint | val_len uvarint
| seq uvarint | ttl varint (if modifiers & HAS_TTL) | key bytes
| value bytes | vlog_off u64   (as above, on modifiers & HAS_VLOG)
```

The choice is **table-level**, not per-block: a block carries no header byte of
its own, so a per-block decision would be its own format change (plan C step 2,
row B). `Reader::open` resolves the layout once from the footer and threads it
to every `decode_entry`. Block framing, compression, the restart trailer and the
index are untouched — entry boundaries still come from `decode_entry`'s returned
`next`.

#### Merge operands (kind 4, `CAP_MERGE_OPERANDS`)

A **merge operand** is a record that does not replace older versions of its key:
it composes with them. It is written as an ordinary extended entry with
`kind = 4`, its operand bytes in the value slot, and no TTL modifier — v1 puts
no expiry on an operand, because a per-operand expiry would resurrect the base
it was folded into.

Writer rule, the same shape as prefix-delta's: a family emits kind 4 only when
it has a merge operator **and** the database durably holds
`CAPS_MERGE_WRITE = CAP_EXTENDED_RECORDS | CAP_MERGE_OPERANDS`. Because the kind
exists only inside the extended entry, a family with an operator writes extended
tables from flush, ingestion and compaction alike; `Writer::add` refuses a
non-point kind on a base-layout table rather than emitting bytes that say
something else. A table that holds an operand declares `CAP_MERGE_OPERANDS` in
its footer word.

**The fold rule.** For key `k` at `read_seq`, over the versions of `k`
newest-first, considering only `seq <= read_seq`:

1. collect kind-4 entries into a list as they are seen;
2. the **base** is the first put, delete or single-delete met: a put gives
   `existing = Some(value)`, a delete (or a TTL-expired put) gives
   `existing = None`; versions older than the base are ignored;
3. sources exhausted without a base is also `existing = None`;
4. reverse the collected operands to oldest-first and return
   `full_merge(k, existing, &operands)`;
5. a group with **no** operand resolves exactly as it did before 1.1 — no
   operator call and no allocation.

`existing = None` and `Some(b"")` are a real distinction, and the same one the
point-read path already carries as found/deleted.

The operator is identified by *name*, persisted in the column family's config
blob (TLV tag 32, `merge_operator_name`) and re-resolved from
`Options::merge_fns` at every open. A stored name with no registered
implementation fails the open — never a silent fallback, which would read every
stored operand back as its own raw bytes. The stored name always wins, and
`create_column_family` on an existing family returns `Exists`, so folding with a
different operator than wrote the operands is unreachable through the API.

**Compaction folding.** Compaction may collapse a chain into the value it folds
to, writing one kind-1 entry that carries the **newest sequence the folded
suffix represented**. It is a space-and-read optimization, never a durability or
correctness requirement, and it is fenced by four rules:

* only a contiguous suffix wholly **at or below `oldest_snapshot`** folds — a
  live snapshot between two operands would otherwise read a different value;
* a suffix that meets no base among the job's inputs folds only at the
  **bottom** level, where "no base" really is `existing = None`; above it, the
  base may live deeper and the operands are written back unchanged;
* a base carrying a **live TTL** is not a fold target: the folded value would
  either inherit an expiry that also deletes the operands' contribution or lose
  one that must apply;
* a **foreign mount** among the inputs disables folding for the job (structurally
  impossible today — both input-selection paths filter mounts out — but folding
  is the one thing here that rewrites history, so it re-checks).

Retention is kind-aware in the same code that lets kind 4 reach compaction
(`VersionRetention::decide`): the "keep exactly one version at or below
`oldest_snapshot`" rule holds only for point kinds, so an operand neither
consumes that slot nor sets the flag, a bottom-level tombstone terminating a
live chain is not reclaimed, the bottom TTL drop never applies to an operand,
and an operand is not bloom-filter-eligible. Everything *older* than a chain's
base is still dropped exactly as before.

#### Prefix-delta entry layout (`CAP_PREFIX_DELTA` in the footer word)

When the footer declares `CAP_PREFIX_DELTA`, **every** data-block entry stores
only the key bytes it does not share with its predecessor
(`sst::encode_entry_delta` / `decode_entry_delta`):

```
kind uvarint | modifiers uvarint | shared_len uvarint | suffix_len uvarint
| val_len uvarint | seq uvarint | ttl varint (if modifiers & HAS_TTL)
| suffix bytes
| value bytes | vlog_off u64   (as above, on modifiers & HAS_VLOG)
```

The user key is `prev_key[..shared_len] ++ suffix`. This is the extended layout
with `key_len` split into `shared_len | suffix_len`; nothing else moves, and
that order is load-bearing twice: `kind`/`modifiers` stay first so `HAS_TTL` is
resolved before the `ttl` slot, and every varint precedes every
variable-length field so a decoder can bounds-check `shared_len`, `suffix_len`
and `val_len` **before** any memcpy.

`prev_key` is reset to empty at the start of every block *and* at every restart
anchor, so **every offset the restart array names decodes with
`shared_len = 0`** and is self-contained. That is what keeps the anchor binary
search free of materialization, and what makes bidirectional iteration
possible at all. Sharing never crosses a block boundary or an anchor.

The bit requires `CAP_EXTENDED_RECORDS` (the layout is defined only over the
extended entry); a footer declaring one without the other is `Corruption` — no
writer can produce it. Every block has anchors in epoch 1, so the 0.9 rule
"prefix-delta requires the restart flag" is now structural. Nothing else
changes: the restart trailer, the index block, the B+tree index, the bloom
block, block framing and the vlog are untouched.

Decoder validation rules, each with its own corruption test
(`tests/prefix_delta.rs`):

1. `shared_len <= prev_key.len()`, checked before the reconstruction memcpy.
2. `shared_len == 0` at every offset the restart array names.
3. A non-empty block has at least one anchor; the first is at offset 0; the
   offsets strictly increase and stay inside the entries region.
4. `suffix_len` and `val_len` fit the remaining entries-region bytes.
5. A restart run's walk lands exactly on the next anchor — and the last run's
   on the end of the entries region, so nothing sits between the last entry and
   the trailer.
6. `CAP_PREFIX_DELTA` without `CAP_EXTENDED_RECORDS` in the footer word.
7. Reconstructed keys are non-decreasing within a block. Exact under byte-wise
   ordering, which is where it is enforced; a custom comparator defines its own
   order, and threading a `ComparatorRef` vtable call into the per-entry decode
   would cost every scan (AGENTS.md invariant 7).

**Reading a delta table.** A key exists contiguously nowhere in the block, so
`SstIterator::key_block_ref` returns `None` and the merge iterator copies the
key into `CurKey::Buffered` — the path memtable children already take. Values
are unaffected: an inline value is still one contiguous run of block bytes and
keeps its pin (AGENTS.md invariant 8). Positioning enters through the restart
array (`restart_lower_bound`) and one materialized run; forward stepping needs
only a running previous-key buffer, since an anchor's `shared_len = 0` truncates
it away by itself.

Writing is gated on **both** `CAP_EXTENDED_RECORDS` and `CAP_PREFIX_DELTA` plus
`ColumnFamilyConfig::enable_prefix_delta_keys`. Turning the option off stops new
delta blocks; tables already written stay readable, in any level, part,
checkpoint or attach — the footer's capability word is read from the artifact,
never from the manifest.

### vlog layout

A 32-byte header, then concatenated per-value frames addressed by `vlog_off`
(the frame's absolute file offset, so every offset is ≥ 32):

```
header:      0 magic "YOLODBVL" | 8 version u32 = 1 | 12 flags u32
            | 16 dict_off u64 (flag 0x1, else 0) | 24 dict_len u32 (flag 0x1, else 0)
            | 28 crc32c u32 over bytes 0..28
frame:       [crc32c(stored) u32][codec u8][stored_len u32][stored]                (9-byte header)
dictionary:  [crc32c(dict) u32][dict_len u32][dict]                                (8-byte header, 0.24)
group:       [crc32c(stored) u32][codec u8][stored_len u32][raw_len u32][stored]   (13-byte header, 0.24)
```

The header is written when the writer creates the file (on its first large
value) and validated by the reader on its first vlog access — magic and CRC
`Corruption`, version and flags `UnsupportedFormat`, reserved bytes `Corruption`
— once per open reader, like the block and frame checksums. A frame offset below
32 is `Corruption`.

The `flags` word was 0 through 0.23. Since 0.24 it may carry two flags: `0x1`,
a dictionary (§ Value-file dictionaries), under footer bit 13; `0x2`, groups
(§ Value-file groups), under footer bit 14. Any other bit is
`UnsupportedFormat`. The reader checks the flags against its table's footer
word (`sst::check_vlog_header`).

The payload is the value compressed with `codec`, or the raw value with codec
`0` when compression would not shrink it — so **the stored length never exceeds
the logical value length** (`val_len` in the klog entry), and a frame claiming
otherwise is corrupt. `stored_len` is a `u32`: the writer refuses a value whose
stored form reaches 4 GiB (`OndaError::TooLarge`) rather than truncate the
field, which would leave the CRC covering bytes no reader reads and the next
frame's offset pointing inside this one.

The frame CRC covers the stored bytes and is verified **once per frame per open
reader** (`Reader::verify_vlog_frame`), on both the file and mmap paths — the
same "immutable file, check it once" rule the klog's per-block `verified` bitmap
uses, and the same limit: a frame is re-verified when the table is re-opened, not
when it is re-read. A frame that fails is never marked, so corruption keeps being
reported on every subsequent read.

Epoch 1 has exactly one **value** frame format (0.9 had two, selected by a
footer flag). The dictionary frame and the group frame below are additional
frame kinds that the header flags announce. The shared decoding — header
rules, dictionary loading, codec 7, the group header — lives in
`value_file.rs`, outside the `waves08` feature; wavesdb's shared blob files
(`waves08::blob`) use the same code.

#### Value-file dictionaries (`CAP_VLOG_DICTIONARIES`, 0.24)

With header flag `0x1`, bytes 16..28 carry `dict_off u64` (the offset of the
dictionary **frame**, that is, of its CRC word) and `dict_len u32` (the
dictionary's byte length). Without the flag those 12 bytes are zero. The file
holds exactly one dictionary frame, `crc32c(dict) u32 | dict_len u32 | dict`,
stored raw.

- `dict` is a zstd dictionary in the format of **RFC 8878 § 5**: the magic
  `0xEC30A437` (bytes `37 A4 30 EC`), a non-zero dictionary id, entropy tables,
  then content. A raw-content dictionary is not allowed. The training
  algorithm is not format; ondaDB trains with libzstd's `ZDICT`
  (`zstd::dict::from_samples`).
- A value frame or group frame with codec 7 is a zstd frame compressed with
  this dictionary. Its frame header either omits the dictionary id or carries
  this dictionary's.

Writer rules (`sst::Writer`, `value_file::VlogDictionary`): at most one
dictionary frame, at a frame boundary outside any open group, at offset ≥ 32;
codec-7 frames only after it, and only for values whose configured codec is
zstd (3); at most 64 MiB. **A value file never refers to a dictionary in
another file**: one flush or compaction trains once (from its first
`vlog_dictionary_train_bytes` of zstd values, default 2 MiB, written plain
while it samples) and every later table of the job embeds its own copy, at
offset 32. That keeps every table, and therefore every part, self-contained.

Reader rule: the dictionary is loaded once per open reader, the first time a
codec-7 frame is decoded (`Reader::vlog_dictionary`), after its frame is
bounded against the file, its length checked against the header and its CRC
verified.

#### Value-file groups (`CAP_VLOG_GROUPS_PER_TABLE`, 0.24)

With header flag `0x2`, the file holds at least one group frame,
`crc32c(stored) u32 | codec u8 | stored_len u32 | raw_len u32 | stored`. The
payload is the concatenation of every member value's raw bytes, with no
lengths and no separators; `stored` is the payload encoded with `codec`; the
CRC covers `stored`; `0 < stored_len ≤ raw_len ≤ 64 MiB`; `codec` may be 7
only in a file with flag `0x1`.

Grouped entries address the group frame by its offset (§ Grouped value
pointer). Which values are grouped and when a group closes is the writer's
choice: ondaDB groups a separated value when `2 × val_len ≤ vlog_group_bytes`
(tag 38; wavesdb's `shouldGroup`), and closes the open group before it would
pass the target, when a value with a different codec (or dictionary use)
arrives, when an ungrouped value or the dictionary frame is written, and when
the file is finished. Only the half-target bound and the 64 MiB limit are
format. A decompressed group is kept (the last group each thread read, and the
block cache when the family caches vlog values that large), so a scan
decompresses each group once.

#### Sealing a `.vlog` that uses either flag

The header is written at creation with flags 0, as always. `Writer::finish`
then, in order: closes any open group and flushes; if the file holds a
dictionary or a group, rewrites the header **in place** at offset 0 (flags,
`dict_off`, `dict_len`, CRC); fsyncs the `.vlog`; and only then writes the klog
footer, fsyncs the klog and the directory — the catalog edit follows, as for
every table (invariant 1). No klog that points into the file exists before
that, so a reader never sees an unsealed header. The footer declares bit 13
iff the header sets `0x1`, and bit 14 iff some entry is grouped (then the
header sets `0x2`).

#### Value-file errors

| Condition | Error |
|---|---|
| header flag outside `0x3` | `UnsupportedFormat` |
| flag `0x1` without footer bit 13, flag `0x2` without footer bit 14 | `Corruption` |
| bytes 16..28 non-zero without `0x1` | `Corruption` |
| with `0x1`: `dict_off < 32`, `dict_len = 0`, `dict_len > 64 MiB`, or the frame outside the file | `Corruption` |
| the frame's `dict_len` unequal to the header's, or a dictionary CRC mismatch | `Corruption` |
| a dictionary without the RFC 8878 magic (or with id 0), or one the decoder rejects | `Corruption` |
| a codec-7 frame in a file without `0x1`, or naming another dictionary id | `Corruption` |
| a grouped entry without footer bit 14 or without `HAS_VLOG`, or pointing into a file without `0x2` | `Corruption` |
| a group frame with a length outside `0 < stored_len ≤ raw_len ≤ 64 MiB` | `Corruption` |
| `in_group_off + val_len > raw_len`, checked **before** decompressing | `Corruption` |
| a group CRC mismatch, or a decompressed length ≠ `raw_len` | `Corruption` |
| codec 7 in a klog block frame, or as a configured codec (config tags 2, 13, 17) | `Corruption` |
| bit 13 or 14 in a footer word beside bit 9 or 10 | `Corruption` |
| bit 13 or 14 in a catalog word beside bit 10 | `UnsupportedFormat` |

Every dictionary frame and group frame is CRC-checked at least once per open
reader, like a value frame. Each row has a test in `tests/vlog_extras.rs`
(`header_rows`, `codec7_without_a_dictionary`, `group_rows`, `footer_rows`)
or beside its decoder; the frozen files are `tests/fixtures/epoch1-vlog/`
(`tests/epoch1_vlog_corpus.rs`).

### Index

Flat (default): one entry per data block —

```
min_key_len uvarint | min_key | count uvarint |
{ sep_key_len uvarint | sep_key | seq uvarint | offset uvarint | length uvarint } × count
```

B+tree (`use_btree = true`, "hybrid klog"): bottom-up tree of meta blocks,
fanout 256 (`BTREE_FANOUT`). Node: `node_type u8 (1=leaf, 0=internal)` |
*(root only)* `min_key_len uvarint | min_key` | `count uvarint` | entries
(leaf: separator+seq+data-block handle; internal: separator+child handle).
The reader walks the tree at open and rebuilds the flat in-memory index —
`use_btree` changes the on-disk index layout only, not the engine.

The tree is the one structure in a table that is read by following stored
offsets from block to block, so the walk holds it to what a bottom-up tree
is, and anything else is `Corruption`: a child handle lies wholly before its
parent (`child.offset + child.length <= parent.offset` — which no cycle can
satisfy), the tree is at most 64 levels deep (`MAX_BTREE_DEPTH`), and the
nodes walked are together no longer than the klog (a node reached by two
paths is counted twice). Every handle an index names, flat or tree, lies
inside the klog, and an entry count fits the block that states it.

### Footer (fixed 96 bytes at EOF)

```
offset  field
 0..16  index handle        off u64 | len u64
16..32  bloom handle        off u64 | len u64     (0, 0 iff no FLAG_BLOOM)
32..40  num_entries u64
40..48  max_seq u64
48..52  flags u32           FLAG_BLOOM = 0x01, FLAG_BTREE = 0x02
52..56  format_version u32 = 1
56..64  capability word u64 (the table's subset of TABLE_CAPS)
64..80  aux handle          off u64 | len u64     (0, 0 when no aux block)
80..84  crc32c u32 over bytes 0..80
84..88  reserved u32 = 0
88..96  magic "YOLOST01"
```

`sst::decode_footer` checks, in order, and fails closed:

| Check | Error |
|---|---|
| magic is 0.9's `WAVESST1` | `UnsupportedFormat` (read it through `legacy_onda`) |
| magic is anything else | `Corruption` |
| `format_version != 1` | `UnsupportedFormat` — the CRC position is the version's to define |
| CRC32-C over bytes 0..80 | `Corruption` |
| reserved word non-zero | `Corruption` |
| a flag outside `0x03` | `UnsupportedFormat` |
| `CAP_WAVES08_BODIES` disagreeing with the catalog's word (the table has the other engine's bodies) | `Corruption`: checked before the unknown-bit rule, see below |
| a capability bit outside `KNOWN_CAPS` | `UnsupportedFormat` |
| a database-level bit (`CAP_MANIFEST_EDITS`, `CAP_PERIODIC_AGE`, `CAP_TXN_DECISIONS`), or a table bit without `CAP_EXTENDED_RECORDS` | `Corruption` |
| any handle past the footer, `FLAG_BLOOM` disagreeing with the bloom handle, an empty aux handle with an offset | `Corruption` |
| `CAP_RANGE_DELETES` disagreeing with the aux block's range section (checked at open) | `Corruption` |

**Body profile.** A directory has one body profile, the one its catalog
declares (`CAP_WAVES08_BODIES` present or absent, registry § bit 10), and
every table in it declares the same in its footer. A table that declares the
other is `Corruption` in both directions, in a read-only open too. It is not
`UnsupportedFormat`, although the bit is outside the reader's known mask in
one of the two directions: that class tells the caller a binary implementing
more could read the directory, and none can, because no writer produces a
directory of both bodies and decoders are chosen for the whole directory.
The file itself is intact and would decode by the profile it names, so this
check is the only thing between a swapped-in table and a silent misread
(a block without restarts read as one with them loses entries).

The flags carry no format meaning (plan C §1.1.3): restarts became
unconditional, one vlog frame format remains, and the extended/prefix-delta/
range meaning moved into the capability word. The footer is checksummed — 0.9's
was not.

### Aux block and the range-fragment section (tag 1, 1.2)

Every table's footer carries the aux-block handle (0.9 put it in 16 bytes ahead
of the footer, and only for extended tables). The block it addresses is
`block.rs`-framed like every other block, so its bytes are CRC-covered
(invariant 4), and its payload is a tagged section list:

```
aux payload := section_count uvarint | section × count
section     := tag u8 | len uvarint | payload[len]
tag 1 = range-delete fragments (1.2)
tag 2.. reserved
```

An unknown section tag fails the **open** with `UnsupportedFormat`: the block is
intact and names a feature this binary does not implement, and a silently
skipped section would be a silently missing range delete. A table carrying a
range section declares `CAP_RANGE_DELETES` in its footer word, and only such a
table does.

Section 1's payload:

```
payload  := count uvarint | fragment × count            (sorted by start)
fragment := slen uvarint | start | elen uvarint | end
          | nseq uvarint | seq uvarint × nseq           (newest → oldest)
```

Fragments of one table are **disjoint, sorted by `start`, and non-empty**, with
strictly descending sequence stacks — a file claiming otherwise is `Corruption`,
because the read path's binary search and its monotonic scan cursor both depend
on those properties. Tables with no fragments carry no aux block at all
(`aux_off = aux_len = 0` in the footer).

All three properties are stated **in the order of the table's comparator**,
never in byte order, and hold for every fragment: `start` sorts strictly
before `end`, and each fragment's `end` at or before its successor's `start`.
A `reverse` family's list is descending bytes. (Until the release after
0.20.1 the reader compared each fragment with its successor only, and so
never examined the first fragment's own bounds.)

**One accommodation: byte-order lists of ondaDB 0.9.0 to 0.20.x.** The unified
flush of those releases cut every family's fragments in byte order
(CHANGELOG). For a family whose comparator is not byte order it dropped each
span that is an empty interval in byte order and split the others at
byte-order boundaries, so its table can hold a list that breaks the rule
above: unsorted (`int64`, `[1, 300)` and `[-300, -1)` are stored in that
order), or starting with an inverted fragment (`case_insensitive`, `[a, c)@1`
and `[B, d)@2` are stored as `[B, a){2} [a, c){2,1} [c, d){2}`). The catalog's
range summary of such a table (§ Manifest, `range_min_key`/`range_max_key`)
was taken from the same list: the least `start` and greatest `end` in byte
order.

A reader MAY accept such a table, and ondaDB does, under exactly these
conditions: ondaDB wrote the table (the epoch-1 format with ondaDB bodies, or
the 0.9 format, whose reader applies the same rule on the way into the
upgrade); its comparator is not byte order; the list is not well formed in
the comparator's order; the same list **is** well formed in byte order. It
then rebuilds the list instead of using it:

1. Every sequence names one range delete, and a flush writes whole spans, so
   the fragments carrying a sequence are one run in which each `end` equals
   the next `start` byte for byte. That run, first `start` to last `end`, is
   the span. A sequence with two runs is `Corruption`.
2. A span that is not a non-empty interval in the comparator's order is
   `Corruption` (no `delete_range` accepted it).
3. The spans are fragmented in the comparator's order, as a flush does.

The rebuilt list replaces the stored one for every use, and the range summary
is derived from it rather than read from the catalog. The file is not
rewritten; a compaction writes the table in the comparator's order, and so
does the format upgrade of a 0.9 directory, which transcodes and verifies the
rebuilt list. Any list that fits none of this stays `Corruption`.

**Where fragments come from.** A flush emits its memtable's range tombstones
fragmented over the whole keyspace — one L0 file, one owned interval — in the
order of the table's comparator. A unified flush does the same per family: the
shared memtable keeps each family's spans in that family's order behind its id
(`docs/architecture.md` § Write path), and the flush strips the id. (The
unified flush of ondaDB 0.9.0 to 0.20.x fragmented in byte order instead; the
accommodation above is for the tables it wrote.) A
compaction merges its inputs' fragments over the job span and **clips** each
output's copy to the interval that output owns:

```
[ o_1.min_key  , o_2.min_key )        for i = 1
[ o_i.min_key  , o_{i+1}.min_key )    for 1 < i < n
[ o_n.min_key  , job.span_max ]       for i = n   (extended up to the job span)
```

Clipping is not an optimization. Level-≥1 point disjointness is what lets
`find_overlapping` binary-search `max_key`/`min_key` and return **at most one**
table per level; unclipped fragment bounds would let two adjacent tables both
cover a key, and the search would return one of them arbitrarily — a covering
tombstone would be missed and deleted data would resurrect.

**Nothing below an output's first key.** The pieces of the job's fragments
below its first output's first point key (`[job.span_min, o_1.min_key)`) go to
a fragments-only table of their own, whose `min_key` and `max_key` are its
first key. A point read looks for a covering fragment only in the table to the
key's left (`ColumnFamily::gap_owner`); for a key below a level's first table
that is no table, so a first output reaching down from its first key hid the
key from scans while gets returned the older version underneath.

**A level ≥ 1 is span-disjoint, and an open enforces it** (spec `epoch1.md`
§ Where fragments come from). A table's span is its points and fragments
together (`SstMeta::span_min`/`span_max`, a fragment `end` exclusive), and the
tables of every level ≥ 1 have pairwise disjoint spans. wavesdb in compat
mode before 0.24 did not clip, so a directory it wrote can hold a table whose
fragment reaches over the tables after it. Every open checks each level ≥ 1
from the catalog alone (`compaction::overlapping_runs`). A read-only open
refuses such a directory as `Corruption` naming the level (except the format
upgrade's own opens of its 0.9 source and of the rebuild it verifies,
`OverlapCheck::Defer`: the read-write open after the swap repairs); a read-write open
repairs it before it serves anything or starts a worker
(`compaction::repair_overlapping_levels`): each overlapping run, closed over
spans, is compacted into its own level at retention floor 0, without folding
or the filter, so it drops nothing and only re-cuts. A run that holds a foreign mount
(`attach_part_by_ref`), which is never rewritten, keeps the mount in place and
moves its other tables to L0 by catalog edit alone (`demote_to_l0`): L0
allows overlap and reads compare sequences across it. A table without points
ends its span at its last fragment `end`, exclusive, whatever its `max_key`
says (`SstMeta::span_max_is_exclusive`). Tests:
`tests/span_overlap_repair.rs`, over `tests/fixtures/wavesdb-span-overlap/`,
which wavesdb `adce57c` wrote.

**A bottom job that cuts on partitions clips at partition regions too**
(yoloDB 0.24, spec `semantics.md` § Partitions and parts). Owned intervals
alone reach past a partition: the gap before the next output's first key
belongs to the earlier output. A region is the byte interval in which the
partition cannot change: between consecutive rule edges (each prefix `p` and
`succ(p)`), or `[b, succ(b))` for a derived boundary `b`. An output keeps the
pieces from its first point key to the end of its points' regions; every other
piece goes, cut at region edges, to a fragments-only table per region, stamped
with the region's rule partition, unstamped in the default partition and under
a derived scheme. Such a table's `max_key` is its first key, so a point read
finds its fragments as the gap owner and its exclusive end never claims the
next table's first key. A job also cuts its points where a fragment lies
between the regions of the current output and the next key, so no table's
bounds enclose another's fragment. Only a bytewise family has such regions; a
partitioned family of any other comparator refuses range deletes
(`InvalidArgs`). Attach stamps a table only when its fragments lie in one
region with its points, and treats a fragment `end` as exclusive when it
decides whether a span overlaps the bottom level.

The consequence to keep in mind when reading `SstMeta`: `range_min_key` may sort
**below** `min_key` and `range_max_key` **above** `max_key` — the gap between an
output's last point key and the next output's first belongs to the earlier
output. Both stay inside the job span.

### Bloom filter (`bloom.rs`)

Classic k-hash (double hashing from one xxh3-64 of the user key, seed 0), sized
from the keys a table actually holds × the level's false-positive rate. Stored
as a meta block, referenced by the footer:

```
hash u8 = 1 (xxh3-64) | m uvarint | k uvarint | words u64 LE × ceil(m / 64)
```

The hash id **leads** (wavesdb's layout; 0.9 trailed it). Probing is
`bit_i = (h1 + i·h2) mod m` with `h1 = h as u32`, `h2 = (h >> 32) as u32`, bits
LSB-first in u64 words — identical in both engines. `Bloom::decode` refuses a
hash id other than 1 as `UnsupportedFormat` (0 is 0.9's FNV) and `m` outside
`[1, 2^32)`, `k` outside `[1, 30]`, a short word array or trailing bytes as
`Corruption`.

### Codec ids

| Id | Codec |
|---:|---|
| 0 | none |
| 1 | snappy |
| 2 | **burned** (0.9 LZ4 / wavesdb zstd) — `UnsupportedFormat` |
| 3 | zstd |
| 4 | **burned** (0.9 LZ4-fast / wavesdb zstd) — `UnsupportedFormat` |
| 5 | raw deflate |
| 6 | raw LZ4 block — `Compression::Lz4` and `Lz4Fast` both write it |
| 7 | zstd with the file's dictionary — value and group frames only: in a per-table `.vlog` under `CAP_VLOG_DICTIONARIES` (§ Value-file dictionaries), in a wavesdb shared blob file under `CAP_VALUES_SHARED_BLOBS`. Never in a klog block, never a configured codec: there it is `Corruption` |
| 8 | brotli — reserved |

`Compression` is an API enum; `Compression::codec_id` / `from_codec_id` are the
only mapping to and from the byte.

## MANIFEST (`manifest.rs`)

Whole file, CRC32-C over everything before the trailing 4-byte CRC:

```
off  field
  0  magic "YOLODBMF"
  8  version u32 = 1
 12  caps u64                       the database's capability word
 20  db_flags u32                   sections present (strict mask)
 24  next_file_id u64
 32  global_seq u64
 40  [0x2 DB_INSTANCE_NONCE]  nonce u64
     [0x4 DB_EDIT_LOG]        generation u64 | applied_through u64 | next_edit_id u64
     [0x8 DB_MANAGED_STATE]   discard_seq u64 | last_managed_commit u64
                              (§ Managed-sequence state)
     [0x10 DB_WAL_FLOOR]      generation u64   (§ Replay floor)
     cf_count uvarint
     per CF:  cf_flags uvarint | name* | config* | [0x1 CF_UNIFIED_ID] id u64
              | sst_count uvarint
       per SST: id, level, num_entries, num_tombstones, max_seq, klog_size,
                vlog_size (all uvarint) | min_key* | max_key*
                | sst_flags uvarint
                | [0x01 SST_PARTITION]            name*
                | [0x02 SST_TIER]                 name*
                | [0x04 SST_OBJECT]               stem*
                | [0x08 SST_MAX_ENTRY_TIME]       uvarint (i64 as u64)
                | [0x10 SST_LAST_COMPACTION_TIME] uvarint (i64 as u64)
                | [0x20 SST_RANGE]                range_count | range_min_seq
                                                  | range_max_seq | min_key* | max_key*
                | [0x40 SST_TABLE_CAPS]           caps uvarint (≠ 0, equal to the
                                                  footer's word, ⊆ the database's)
     crc32c u32
```

(`*` = uvarint length + bytes.) `DB_UNIFIED_WAL` (`0x1`) has no payload: its
presence is the unified WAL layout. `SST_TABLE_CAPS` is a cross-check of the
footer: a reader that opens the table compares the two, and a mismatch is
`Corruption`. wavesdb writes it for every table. ondaDB reads and keeps it but
does not write it. The wavesdb-only sections (cf `0x2`, sst `0x80`
and `0x100`) are in the registry; a reader that does not implement one refuses
its bit as unknown. Every optional field is a **flagged
section**, present in ascending bit order exactly when its value differs from
the empty default — the discipline wavesdb's v3/v4 manifest proved out,
replacing 0.9's positional tails and `ONDA*` 8-byte tagged tails (whose
"tagged sections force the positional ones" rule was load-bearing and a
silent-corruption hazard). `Manifest::save` is crash-atomic: write
`MANIFEST.tmp` → `sync_all` → rename over `MANIFEST` → parent-dir fsync. The
temp path is fixed, so all saves MUST be serialized by `DbInner::manifest_mu`
(a past data-loss bug). A missing manifest is an empty database.

**Decoding** checks the whole-file CRC first — any flipped bit is `Corruption`
— then fails closed:

| Condition | Error |
|---|---|
| 0.9 magic `WVMF` | `UnsupportedFormat` (read through `legacy_onda`) |
| any other foreign magic, CRC mismatch, truncation, trailing bytes after the last CF | `Corruption` |
| version ≠ 1; a capability bit outside `KNOWN_CAPS`; an unknown db / cf / sst flag bit | `UnsupportedFormat` |
| `DB_EDIT_LOG` at the empty default `(0, 0, 1)`, or with `next_edit_id ≠ applied_through + 1` | `Corruption` |
| `SST_LAST_COMPACTION_TIME` without `CAP_PERIODIC_AGE`; `SST_RANGE` without `CAP_RANGE_DELETES` | `Corruption` — nothing stamps a table before the bit is durable |
| a range summary naming zero fragments, an empty bound, or `min_seq > max_seq` | `Corruption` |
| `CF_UNIFIED_ID` equal to FNV-1a-64 of the name | `Corruption` — the derived id is never written |
| `DB_WAL_FLOOR` without `CAP_WAL_FLOOR` or without `DB_UNIFIED_WAL`, or at its empty default 0 | `Corruption` |
| `DB_MANAGED_STATE` without `CAP_MANAGED_MODE`, or with both words 0 | `Corruption` |
| a table level above `u32`, invalid UTF-8 in a name | `Corruption` |

The config blob is the `ColumnFamilyConfig::encode` TLV (§ Config blob);
partition and tier rules travel inside it.

### Managed-sequence state (`DB_MANAGED_STATE`, `CAP_MANAGED_MODE`)

A database created with `Options::managed_mode` allocates no sequence: its
caller admits each commit at a sequence it chose (`Txn::commit_at`) and reads
back any sequence at or above a durable **discard floor**
(`DB::set_discard_seq`). The rules are `docs/concurrency-and-safety.md`
§ Managed sequence mode; these are the bytes. They are wavesdb's, so that
either engine can read the other's managed catalog in the common profile.

- **The bit.** `CAP_MANAGED_MODE` (`1 << 7`) is taken by the open that creates
  the database, through the ordinary persist-before-use enable, and never
  afterwards: `DB::enable_format_capabilities` refuses it on a database that
  did not start managed. It is database-level — never in a table's footer
  word — and the manifest is the only place the mode is recorded.
- **The section.** Database flag `0x8`, two fixed `u64`s after the edit cursor
  and before the replay floor: `discard_seq`, then `last_managed_commit`.
  Present exactly when either is non-zero (the flagged-section rule), so a
  managed database that has admitted nothing has the bit and no section, and
  one that has commits and no floor has a section whose first word is 0. With
  both words 0, or without the bit, the section is `Corruption`.
- **`discard_seq`** is the floor: history below it may have been reclaimed.
  It only rises.
- **`last_managed_commit`** is the highest commit that **succeeded and is
  durable**: the last sequence whose `commit_at` returned `Ok` (an empty
  one included), as read before a flush and fsync of every WAL segment that
  then completed (`DbInner::sync_admitted`). It is never the in-memory
  visible sequence, which also counts a commit that failed after admission
  and commits whose frames are still in a write buffer or the page cache: a
  reopen believes this word, so it may name nothing a crash could take
  back. A managed snapshot's `global_seq` is the same value, for the same
  reason. Both are in every snapshot, and the word is in every
  `SetManagedState` edit. It
  exists for the commits that leave no other trace (an empty transaction
  consumes its sequence and writes nothing): recovery raises the global
  sequence to it (§ Recovery, step 7), which is what keeps `discard_seq` at or below
  what a reopen calls visible. It is a lower bound, not a log: a commit
  admitted after the last synced catalog write is recovered from its WAL
  frame or its table, and an empty one not at all.
- **The edit.** Op 15, `SetManagedState`: `mask uvarint`, then the values the
  mask names as uvarints in ascending bit order — `0x1` `discard_seq`, `0x2`
  `last_managed_commit`. The payload is byte for byte that of wavesdb's
  schema-2 op 16; only the code differs. A mask of 0 or with any other bit is
  `Corruption`. Preconditions: `CAP_MANAGED_MODE` durable (an earlier op of
  the same edit counts), neither value decreases, and the resulting
  `discard_seq <= last_managed_commit`. `set_discard_seq` writes both fields in
  one edit, after syncing the WAL, and built under `manifest_mu` so its
  last-commit half cannot be older than a snapshot a concurrent transaction
  wrote. A floor above the last commit that succeeded is refused, so the
  third precondition holds for the value written and not only for the
  visible sequence.
- **No WAL byte.** A managed commit is an ordinary frame, in either layout,
  whose records all carry the admitted sequence; there is no ownership record
  and no floor record. Kinds 32 and 33, once set aside for those, have no body
  and are never written. A managed database writes **one stripe per
  segment** in every sync mode (§ WAL), so within one log a torn tail drops a
  suffix of what was admitted and never a commit below a surviving one
  (across the logs of the per-family layout nothing orders the tails:
  `docs/concurrency-and-safety.md` § Managed sequence mode, Recovery);
  replay reads whatever stripes a segment has. What managed mode adds to
  replay is an assertion:
  within one stripe file a data record's sequence never decreases, and a log
  that says otherwise is `Corruption` (`Wal::replay_checked`).
- **No table byte.** Tables are unchanged. Compaction keeps every version at
  or above `min(oldest snapshot, discard_seq)`, so a managed table simply
  holds more versions of a key than an allocating database's would.

The corpus is `tests/fixtures/epoch1-managed/` (`tests/epoch1_managed_corpus.rs`):
a snapshot with the section, the same catalog without it and with a zero
floor, and an edit log using all three masks.

### Per-table fields

`partition` is set for bottom-level files compaction cut on a partition
boundary, and for a table `attach_part` places at the bottom wholly inside one
partition (both ends in it and no boundary between them); its value is a
partition name — 1 to 255 bytes of UTF-8 without `/`, `\` or NUL, neither `.`
nor `..` — which the engine checks when a rule is added and when a derived
scheme returns it (0.24; a stamp from before 0.24 is read as it is); `tier` names the storage tier holding a part (`None` = the database
directory); `object` is the tier-root-relative stem of a table on a **shared**
tier (`cf-{cf}/{instance:016x}-{id}`, or adopted verbatim by
`attach_part_by_ref`); `max_entry_time` is the approximate wall-clock age the
part mover's `TierRule::min_age` gate reads (carried as the maximum over a
compaction's inputs).

`last_compaction_time` is the wall-clock time a table was last *written by a
compaction* — deliberately not `max_entry_time`, which carries forward and would
leave a just-rewritten table instantly re-eligible for periodic compaction. It
is persisted only under `CAP_PERIODIC_AGE`; unknown (`None`) is never eligible.

| Site | Stamp |
|---|---|
| `ColumnFamily::finish_writer_to_handle` (flush + ingest) | the injectable clock's reading |
| every output of one compaction (`CompactionOutputBuilder`) | one reading taken at job freeze, shared by all outputs |
| `parts.rs::relocate_part` (tier move/copy) | unchanged — the meta is cloned, the stamp rides along |
| `DB::attach_part` | the injectable clock's reading at the attach (0.24, decision D-P3): the copy is data this database now owns. Before 0.24 it was left `None`, and so never eligible |
| `DB::attach_part_by_ref` | left `None`: a mount is never compacted here |
| the `CAP_PERIODIC_AGE` enable transition | `None` → the enable time, for local non-mounted tables, **in the same manifest write** that persists the capability |
| the install of a flush, ingestion or compaction output built before the enable (`DbInner::stamp_for_install`) | `None` → the injectable clock's reading at the install, decided under `manifest_mu` |

The **range summary** is the catalog's view of a table's aux range section: how
many fragments it holds, the lowest and highest sequence in any stack, and the
lowest `start` / highest `end` it owns. The read path's gap-owner rule needs
`range_count` and `range_max_key` before any reader is opened, `gather_target`
needs the span bounds to size a compaction job, and delete-only excise reads
`range_count`; `attach_part` and `attach_part_by_ref` re-derive all five fields
from the incoming table's decoded aux section rather than trusting a foreign
catalog. `range_min_key` may sort **below** `min_key` and `range_max_key`
**above** `max_key` — fragments are clipped to the output *interval*, which
reaches past a table's first and last point key.

### The unified column-family id (`CF_UNIFIED_ID`)

Under the unified WAL layout every key in the shared WAL and memtable carries an
8-byte big-endian column-family id. It defaults to **FNV-1a-64 of the name**
(the standard offset basis `14695981039346656037`, as wavesdb computes it); a
family whose id diverges from that stores it here — and it is how a 0.9
directory opened through `legacy_onda` keeps the truncated-basis ids its WAL
keys carry.

A divergent id is written by plan C F5′. `clear_column_family` under the
unified layout gives the family a **fresh random id**, so every entry the
shared memtable and WAL still hold under the old id is owned by no family: no
read sees it, and the unified flush — which routes by each family's *stored*
id, never by a hash of its name — discards it, also when a reopen replays it
from the WAL. `create_column_family` (and clone) keep the derived id unless it
is live, still owns entries in the shared memtable (a dropped incarnation's), or
a prepared transaction withholds a WAL generation; then they take a fresh one
too. Every such id is persisted by the `SetCFUnifiedId` edit (op 13) in the same
record as the `CreateCF`, or by the snapshot when the edit log is off.

### Config blob (`ColumnFamilyConfig::encode`, `config_blob.rs`)

```
blob  := magic "YOLODBCF" | version u32 = 1 | entry*
entry := tag uvarint | len uvarint | value[len]
```

One tag per durable `ColumnFamilyConfig` field (the table is in
[`format-registry.md`](format-registry.md#cf-config-tlv-tags)). Entries are in
**strictly ascending** tag order; a field at its default is **elided** —
except `compression_per_level` (tag 13), written whenever non-empty because
its default moved in 0.10 and an absent tag 13 must keep meaning *empty* — so a
default family's blob is the 12-byte header plus tag 13; durations are **nanoseconds**.
Scalars are exactly one minimal uvarint, booleans one byte `0`/`1`, codec
fields epoch-1 codec ids, lists `count uvarint | item*` with no bytes left over.

A tag this binary does not know is **preserved**: `decode` keeps it on
`ColumnFamilyConfig::unknown_config_tags` and the next `encode` writes it back
verbatim, merged into tag order (an unknown tag can sit *below* a known one — the
reserved tag 33 under the known 34 and 35), so rewriting a family's config never strips an option a newer binary
— or another yoloDB engine — stored there (plan C step 2 row G). Everything else
is strict, because the blob sits inside a CRC-verified manifest or edit record:
a wrong magic, a short entry, a tag out of order or repeated, tag 0, or a known
tag whose value does not parse is `Corruption`; an unknown version or a known
tag naming an enum value this binary lacks (a codec, a sync mode, a compaction
style) is `UnsupportedFormat`. This replaces 0.9's lenient positional decoder,
which fell back to defaults on anything it did not understand — and read
wavesdb's JSON config as a 123-byte comparator name.

The merge operator and the derived partition scheme are persisted by **name**
(tags 32 and 20) and re-resolved from `Options::merge_fns` /
`Options::partition_fns` at every open. A stored name with no registered
implementation fails the open — never a silent fallback, which would read every
stored operand back as its own raw bytes. The stored name always wins.

## Unified-memtable WAL (`unified.rs`)

Same WAL format with layout byte 2; file names `unified-wal-<gen>.log[.sN]`;
record keys carry the 8-byte big-endian CF-id prefix (§ The unified column-family
id). Split flush strips the prefix and re-sorts each CF's slice with that CF's
comparator. A range delete's bounds carry the prefix too and are an interval of
the family's order behind it (§ Kind 5), so replay orders a span by its
family's comparator, never by the bytes of the prefixed bounds. The manifest's
`DB_UNIFIED_WAL` flag prevents reopening a non-empty
database under a different WAL layout.

Generations are numbered consecutively: a rotation opens `gen + 1`, and an open
appends to `max(max(gen) + 1, wal_floor)` (§ Replay floor; 0 when there is
neither a segment nor a floor). A memtable covers a contiguous run of generations —
the first memtable after an open covers every replayed generation plus the new
one — and memtables never share a generation.

### Replay floor (`DB_WAL_FLOOR`, `CAP_WAL_FLOOR`)

A flushed generation is normally unlinked once the flush's catalog edit is
durable. One that holds an undecided prepare, or a decision whose prepare is
still on disk, is kept (§ Kinds 16–18). Replaying a kept generation whole would
put versions a flush already wrote back into the memtable, and once compaction
has folded or dropped what shadowed them a read changes: a merge base folded
into a put at an operand's sequence comes back as the operand alone, and a put
whose tombstone was dropped together with it comes back to life. The floor
records which generations' data is already in tables.

- **The field.** `wal_floor` is the lowest unified generation whose data
  records are not known to be in tables. In every generation below it, each
  data record (kinds 1–5) is in a table, or was in one before compaction
  removed it. Absent means 0: every generation replays whole.
- **Writing it.** A unified flush's catalog edit carries `SetWalFloor(f)`
  beside its `AddTable` ops, so the floor and the tables become durable in one
  record (one snapshot without `CAP_MANIFEST_EDITS`). `f` is the lowest
  generation covered by any memtable **other than the one being flushed** that
  is not yet flushed — the active memtable and every other sealed one. Flushes
  run concurrently and may finish out of order, so `f` is never "the flushed
  memtable's newest generation + 1": a newer memtable finishing first must not
  move the floor past an older one still being written. The edit omits the op
  when `f` is not above the current floor, and the floor is computed and
  appended under the lock that serializes catalog edits, so the values a log
  holds increase strictly. A flush that publishes no edit (a failed slice)
  moves no floor.
- **Replay.** A generation `g < wal_floor` is read for its control records
  only. Prepares and decisions are recovered exactly as above; a data record
  is not installed, but its sequence still raises the recovered watermark. A
  commit decision found in such a generation installs nothing: its records
  reached the memtable of that generation, which has been flushed. The prepare
  it names is still resolved as committed and its reservation released. A
  generation at or above the floor replays as before.
- **The writer rule this depends on.** A commit decision's frame and the
  memtable insert of its records happen under **one writer slot** — the
  count a rotation drains before it swaps the memtable and WAL — so both land
  in one generation. Appending the decision, releasing the slot and inserting
  under a second one lets a rotation fall between them: the records go into
  the next memtable, the floor passes the decision's generation when it
  flushes, and a crash before the next flush loses a committed transaction.
- **An install that did not finish.** If inserting a durable commit's
  records fails partway (an engine that streams a large transaction's records
  from elsewhere can fail there), the decision's generation must stay on disk
  and at or above the floor for the rest of the process, or the process must
  stop making catalog edits. Otherwise a flush of that memtable moves the
  floor past a decision whose records it holds only in part, and recovery,
  finding the decision below the floor, installs nothing.
- **Retirement** is unchanged. A generation below the floor is unlinked unless
  a prepare or a decision pins it.
- **Opening never appends below the floor.** A directory can hold a floor and
  no segment at or above it: a checkpoint or backup copies the catalog but no
  WAL. An open that numbered its generation from the segments alone would
  start below the floor, and the next replay would skip that generation's data
  as already flushed. The new generation is `max(max(gen) + 1, wal_floor)`.
- **The capability.** `DB_WAL_FLOOR` and `SetWalFloor` need `CAP_WAL_FLOOR`
  (bit 11). An engine without it refuses the database as `UnsupportedFormat`,
  rather than replaying into the failure above. The bit is taken with
  `CAP_TXN_DECISIONS`, which expands to include it, because only a prepare can
  keep a flushed generation on disk. A database that holds `CAP_TXN_DECISIONS`
  without it (written before the floor existed) takes it at its next
  read-write open, before that open's first flush. A read-only open never takes
  it.
- **Databases without a floor.** Until the bit is durable such a database
  replays every generation whole, as before. An engine logs a warning when it
  recovers an undecided prepare from a generation older than the newest
  without a floor, because that generation may hold versions compaction has
  since changed. Nothing is refused.

## `MANIFEST-EDITS` (2.2)

A full `MANIFEST` rewrite costs O(catalog) bytes and one fsync per structural
change — 12.4 MiB per persist at 100k parts, paid by every flush. With
`CAP_MANIFEST_EDITS` the durable catalog becomes a **periodic snapshot**
(`MANIFEST`) plus an **append-only log of numbered edits** (`MANIFEST-EDITS`).
Without the capability no log file is created and the manifest is rewritten in
full.

### Snapshot cursor (`DB_EDIT_LOG`)

The snapshot's `DB_EDIT_LOG` section — `generation | applied_through |
next_edit_id` — is present only when the triple differs from `(0, 0, 1)` (a
checkpoint or backup destination is stamped generation 1 with nothing applied). `applied_through` is the highest edit id the
snapshot already contains; `generation` is **informational only** (see
Recovery). `next_edit_id != applied_through + 1` is `Corruption`.

### `MANIFEST-EDITS` header (fixed 32 bytes, at offset 0)

```
off  len  field
  0    8  magic "YOLODBED"
  8    4  schema u32 = 1
 12    8  base_applied_through u64   — no record in this file has id <= this
 20    8  snapshot_generation  u64   — informational only
 28    4  crc32c u32 over bytes [0, 28)
```

A file shorter than 32 bytes, a foreign magic or a bad header CRC is
`Corruption`; an unknown schema, and 0.9's `ONDE` log, are `UnsupportedFormat` —
never a torn tail. The header is written once, by snapshot compaction, and
fsynced before any record.

### Record framing (records begin at offset 32, contiguous)


```
off  len   field
  0    4   len u32 LE    — payload byte count; the record occupies 8 + len bytes
  4    4   crc32c u32    — over the payload
  8  len   payload

payload:  edit_id u64 LE | op_count uvarint | op × op_count
op:       op_code uvarint | op payload
```

`len` is capped at `MAX_EDIT_RECORD_BYTES` = 64 MiB, checked **before any
allocation**.

The shape matches the WAL's `[len][crc][payload]` but the torn-tail contract is
the **opposite**, and the WAL's helpers must not be reused here: `wal::replay`
treats any unreadable trailing frame as a clean tail, whereas here only an
**EOF-truncated** frame header or payload ends replay cleanly. A complete record
with a bad CRC, an unknown op code, an out-of-sequence id or a failed
precondition is `Corruption`.

### Op payloads

`opt<T>` is `0x00` (None) or `0x01` followed by `T`; `str` is a length-prefixed
byte string, UTF-8 validated on decode. `sst_meta` mirrors the `SstMeta`
declaration order exactly, so the inventory guard reads as a field-by-field walk:

```
sst_meta: id, level, num_entries, num_tombstones, max_seq, klog_size,
          vlog_size (all uvarint) | min_key* | max_key*
        | partition opt<str> | tier opt<str>
        | max_entry_time opt<varint> | object opt<str>
        | last_compaction_time opt<varint>
        | range_count | range_min_seq | range_max_seq (uvarint)
        | range_min_key opt<bytes> | range_max_key opt<bytes>
```

The range summary (`range_*`, 1.2) is written for every table, without a
presence byte; a table with no range tombstones has `range_count` 0 and both
keys absent.

`UpdateTable`'s field mask is a uvarint bitset whose present values follow in
**ascending bit order**; a mask of 0, or a bit above `0x20`, is `Corruption`:

```
0x01 Level uvarint | 0x02 Tier opt<str> | 0x04 Object opt<str>
0x08 Partition opt<str> | 0x10 MaxEntryTime opt<varint>
0x20 LastCompactionTime opt<varint>
```

| code | op | payload | precondition |
| ---: | --- | --- | --- |
| 1 | `AddTable` | cf str, sst_meta | cf exists; id absent from it |
| 2 | `RemoveTable` | cf str, id, expected_level | id present at that level |
| 3 | `UpdateTable` | cf str, id, mask, values | id present in cf |
| 4 | `CreateCF` | name str, config bytes | name absent |
| 5 | `DropCF` | name str | name present; the same edit removed all its tables |
| 6 | `SetCFConfig` | name str, config bytes | name present |
| 7 | `SetNextFileID` | value uvarint | `value >= current` |
| 8 | `SetGlobalSeq` | value uvarint | `value >= current` |
| 9 | `SetWalLayout` | unified u8 (0/1) | one-way, per-CF → unified |
| 10 | `SetNonce` | nonce u64 | not yet minted |
| 11 | `SetCapability` | bits u64 | `KNOWN_CAPS` only |
| 12 | `RemoveTables` | cf str, count, id × count | every id present in cf |
| 13 | `SetCFUnifiedId` | name str, id u64 | name present; applied as "no override" when `id` is the derived FNV |
| 14 | `SetWalFloor` | generation uvarint | `CAP_WAL_FLOOR` durable; unified layout; `value > current` (§ Replay floor) |
| 15 | `SetManagedState` | mask uvarint (`0x1` discard_seq, `0x2` last_managed_commit), then the present values as uvarints in ascending bit order | `CAP_MANAGED_MODE` durable; mask ≠ 0 and ⊆ `0x3`; neither value decreases; resulting `discard_seq <= last_managed_commit` (§ Managed-sequence state) |

Codes 16..63 are unassigned and reject as `Corruption` naming the code and the
op index; codes ≥ 64 are never assigned, mirroring the WAL's kind rule.

Column families are **name-keyed**: `CfManifest.name` is a CF's only catalog
identity (`unified::cf_id` is a WAL routing hash and is never a catalog
identity). Partition rules and tier rules are **not** manifest fields — they
travel inside the opaque `CfManifest.config` blob, so `CreateCF`/`SetCFConfig`
carry them.

Applying an edit is **all-or-nothing**: `apply_edit` validates every op against
a candidate that costs O(edit), then mutates. A failed precondition leaves the
manifest untouched.

### Snapshot compaction

Entirely under `manifest_mu`, with `N` = the last durable edit id:

1. write `MANIFEST.tmp` {generation `G+1`, `applied_through = N`,
   `next_edit_id = N+1`, full catalog}, fsync;
2. rename over `MANIFEST`, fsync the directory;
3. write `MANIFEST-EDITS.tmp` {header with `base_applied_through = N`}, fsync;
4. rename over `MANIFEST-EDITS`, fsync the directory again.

The live log is **never truncated in place**. A crash between steps 2 and 4
leaves the new snapshot beside the old log, which is consistent because replay
skips ids at or below `applied_through`. Both temp files are unlinked at open,
before anything is loaded, and are never read — a leftover temp is a crash
artifact, not state. The trigger, checked after each append in the same critical
section: `edit_bytes > max(4 MiB, snapshot_bytes)` or `edit_count > 4096`.

### Recovery

1. load and CRC-verify `MANIFEST` (a CRC-invalid one fails `DB::open`; a missing
   one is an empty database);
2. a log present without `CAP_MANIFEST_EDITS` in the snapshot is `Corruption` —
   a newer binary wrote state this one cannot interpret;
3. verify the log header and accept **iff
   `header.base_applied_through <= snapshot.applied_through`**. That is the
   whole predicate. `snapshot_generation` carries no decision power: the legal
   crash-between-steps-2-and-4 state has the snapshot at `G+1` while the
   surviving log still says `G`, so requiring equality would reject a consistent
   database;
4. record ids must be contiguous from `base_applied_through + 1`; ids at or
   below `applied_through` are skipped, the rest applied. A gap or a duplicate
   is `Corruption`;
5. an EOF-truncated frame ends replay cleanly; everything else is `Corruption`
   (see the framing note above). Reopening for append truncates the partial
   frame away, so the next record is reachable rather than stranded behind it;
6. a missing log is valid — it is the state before the first append, and the
   state a fresh backup/checkpoint destination is handed;
7. reconcile `next_file_id >= max table id + 1` and `global_seq >= max(max_seq,
   range_max_seq)` over every table — a table's range tombstones carry
   sequences its footer `max_seq` (the point maximum) does not count, and a
   flush's edit is `AddTable` alone, so the range summary is the only durable
   record of a range delete that was the newest commit in its memtable — and,
   for a managed catalog, `global_seq >= last_managed_commit`
   (§ Managed-sequence state);
8. read-only opens replay the log but never compact it and never write to it —
   not even the temp-file sweep.

## Parts and object-store checkpoints (yoloDB 0.24, rows P and Q)

None of these structures has a capability bit, edit op or manifest section of
its own: their catalog bytes are epoch 1's. What 0.24 fixes are the names,
the digest and the orders below (normative in yoloDB `spec/epoch1.md` § Parts, tiers and partitions (0.24)
and § Object-store checkpoints (0.24), and `spec/semantics.md` § Partitions
and parts and § Copies; rationale in
`spec/proposals/0.24-parts-checkpoints-values.md`; the constants are in
`docs/format-registry.md`).

### Part digest (`parts.rs::part_digest`)

```
content = SHA-256( klog bytes ‖ the table's .vlog bytes, if it has one )
digest  = SHA-256(
    "yolodb/part/v1"                 14 ASCII bytes, no terminator
  ‖ u64be(table_count)
  ‖ per table, in order:
        content (32) ‖ u64be(max_seq) ‖ u64be(num_entries)
      ‖ u64be(klog_bytes) ‖ u64be(value_bytes)
      ‖ u64be(len) ‖ min_key ‖ u64be(len) ‖ max_key )
```

The one big-endian structure in the format. Every field is read from the
table's bytes: `max_seq` and `num_entries` from the footer (offsets 40 and
32), the sizes are what was hashed, and `min_key` / `max_key` are the first
and last point entry's user keys (empty for a table with none); the catalog is
a cross-check only (a size mismatch is `Corruption`). Tables are ordered by
`min_key` as unsigned bytes, then by `content`. Id, path, tier, object, family
and partition name are not in it. Check values: no tables
`4ec8b4316601ed284adee3359d3d1300d46d6290c2e3293ecea96e569ad89fc5`; one table
with `content = 11×32`, `max_seq 7`, `num_entries 2`, `klog_bytes 100`,
`value_bytes 0`, `min_key "a"`, `max_key "b"`
`19620fbb8ff944bdc7fa3d478315ead8fbb408d0ee219a94539b736a7fe9d9e8`
(`parts::digest_tests`). ondaDB 0.23 and earlier hashed `ondadb/part/v1`
over catalog fields with an id tie-break, so every digest changed. The digest
is never stored; there is no serialized part descriptor (decision D-P2).

### Detached part directory

```
<db>/cf-<name>/detached/<partition>/
    .detach-incomplete     empty; present only while a detach is linking
    <id>.klog              one per table, named by its id in the detaching database
    <id>.vlog              beside its klog, when the table has one
```

No catalog, digest or descriptor file. A detach creates the directory and the
marker (both fsynced, and the parents), links each file in ascending id (a hard
link, or an exclusively created, fsynced copy), fsyncs the directory, removes
the marker and fsyncs again, and only then appends the one `RemoveTables`
record (with a `SetGlobalSeq` of at least the part's highest sequence); the originals are retired through the deletion path after it.
A directory with the marker is debris (cleared by the next detach, refused by
attach); an empty one counts as absent; any other existing one is refused with
`Exists`. No open, sweep, checkpoint or backup walks into `detached/`. Attach
takes exactly the entries named `<id>.klog` (decimal, no leading zero).

**A clear's journal** (`clear_journal.rs`; spec `epoch1.md` § A clear's
detached parts). A clear takes the family's detached parts with it, but only
once its catalog change is durable. So, with the family flushed and quiesced
(no commit, no flush, and `compact_mu` and the whole range lock held, so no
compaction or part operation), it picks a witness its own edit changes, and
renames `detached` to `detached.clearing-<witness>`:
- `u<id>` in the unified layout, `<id>` the family's unified id in decimal,
  which the edit replaces (a cleared family never keeps it);
- `t<id>` in the per-family layout when the family holds tables, `<id>` the
  highest table id, which the edit's `RemoveTables` removes;
- `none` in the per-family layout when it holds no table: the catalog is then
  the same before and after the edit.

It fsyncs the family directory (a failure of that fsync fail-stops the
database and leaves the journal for the next open), makes its edit durable, and only then removes
the journal and fsyncs again. A read-write open, before it serves anything,
removes the journal when the catalog no longer holds the witness (or it is
`none`) and renames it back to `detached` otherwise. Two journals in one
family, a journal beside a live `detached` that it would restore, or a
witness of none of the three forms is `Corruption`. A read-only open never
touches it. wavesdb writes and resolves the same names by the same rule. A detach, attach or attach-by-ref that waited for the clear's range lock
finds the family retiring and is refused (`NotFound`); compaction, FIFO
eviction, excise and part moves take range locks the clear holds. An ingestion
holds the family's `ingest_gate` shared across its catalog transaction and
the clear holds it exclusively, so none installs a table from the witness to
the edit, and one that waited finds the family retiring (`NotFound`); the
gate, not the range lock, so ingestions never queue behind compactions. The
witness is also read under `manifest_mu`, where every table in the levels is
durable (without the edit log a table is published ahead of its snapshot,
but inside that lock). A failed edit renames the journal back only when the
edit is known not to be durable (the database is not poisoned); otherwise the
next open resolves it. A poisoned database refuses a further clear before it
resolves anything, and refuses the witness itself (a transaction that failed
after publishing left tables the disk may not hold); a detach, attach or
ingestion that waited on a failed clear is refused by the poison too. A clear first resolves a journal an earlier clear
failed to remove.

### Frozen part

A database directory laid out as a checkpoint, written in this order: an empty
`.freeze-incomplete` (fsynced, and the directory), every file, the one-family
`MANIFEST` (temp file, fsync, rename, directory fsync) — no tier or object
section, no nonce, no `DB_EDIT_LOG`, the source's capability word — then the
marker is removed and the directory fsynced. `DB::open` refuses a directory
holding `.freeze-incomplete` (`InvalidArgs`) before reading anything else in
it: without the marker a crashed freeze has no `MANIFEST`, and a missing
`MANIFEST` is an empty database.

### Object-store checkpoint (`checkpoint.rs`)

```
<prefix>/MANIFEST                  the commit marker, uploaded last
<prefix>/cf-<name>/<id>.klog       every table the MANIFEST names
<prefix>/cf-<name>/<id>.vlog       every table whose vlog_size > 0
```

`<prefix>` has its trailing `/` trimmed. No other key belongs to a checkpoint
(no `MANIFEST-EDITS`, WAL, `LOCK` or receipts object); a reader ignores keys
the `MANIFEST` does not name, and a prefix without one holds no checkpoint
(`NotFound`). The `MANIFEST` object is a whole epoch-1 `MANIFEST` with no sst
`0x02` / `0x04` section, `DB_EDIT_LOG` exactly `(1, 0, 1)`, **no
`DB_INSTANCE_NONCE`**, the source's durable capability word at the cut and
`global_seq` at least every table's highest sequence and at most the cut.
`DB_WAL_FLOOR` is carried. A restore refuses a directory holding a
`MANIFEST`, downloads every object durably and checks its length against the
catalog (`Corruption` otherwise), and writes `MANIFEST` last.

No copy carries the source's nonce: local checkpoints and backups are
written the same way, and a frozen part never did. A restored copy that kept
it would publish to a shared tier under its source's object stems.
Undecided prepared transactions are not in any copy; the copy reports their
ids (`CheckpointReport::omitted_prepares`, `ObjectCheckpoint::omitted_prepares`)
or, on request, refuses (decision D-Q1).

## Upgrading a 0.9 directory (`upgrade.rs`, plan C §1.3)

`DB::open` recognizes a 0.9 directory by its `MANIFEST`'s first four bytes
(`WVMF`, `manifest::is_onda09_dir` — compiled in every build, so a binary
without `legacy-onda` refuses it as `UnsupportedFormat` naming the feature).
`Options::format_upgrade` then decides: `Auto` (default) rebuilds, `Forbid`
refuses, `ReadOnlyLegacy` — and every read-only open — reads it through
`legacy_onda` as it is. `yolodb upgrade <path>` (`src/bin/yolodb.rs`) runs the
same protocol offline.

**The rebuild writes no new format.** Every table is transcoded one-for-one
into an ordinary epoch-1 table with the **same id and level**, its
`partition`, `max_entry_time` and `last_compaction_time` carried from the 0.9
catalog; the raw internal entries are copied (sequence, TTL, kind — so
tombstones, single deletes and unfolded merge operands — and value) together
with the table's range fragments. The WAL tail replayed into memtables is
written as the L0 tables a flush would have produced (newest first in L0, fresh
ids). The epoch-1 catalog keeps the `CAP_*` word, WAL layout, nonce, edit
cursor and each family's config (converted to TLV); every family's unified id
reverts to the derived FNV of its name, since no WAL survives the rebuild. Its
`MANIFEST` is written last. Top-level entries the engine does not own are
copied across; `LOCK`, `MANIFEST*`, `unified-wal-*` and `cf-*` are re-derived.

**Siblings of `<parent>/<name>`**, all on the database's own filesystem:

| Name | What |
|---|---|
| `.<name>.yolo-upgrade-<nonce16>/` | the rebuild; holds an empty `UPGRADE-IN-PROGRESS` marker from creation until the swap is `done` |
| `.<name>.pre-yolo-<nonce16>/` | the untouched 0.9 directory after the swap (the backup), kept unless `format_upgrade_keep_backup = false` |
| `.<name>.yolo-upgrade.journal` | the swap journal (below); `.journal.tmp` is its atomic-replace temp |

**Swap journal** (`format::upgrade_journal`), replaced atomically (temp, fsync,
rename, parent fsync) on every state change:

```
0  magic "YOLODBUJ"   8 bytes
8  version u32 = 1
12 state u8           1 = swapping, 2 = done
13 (len u32, utf8) x3 database name, upgrade-dir name, backup-dir name
.. crc32c u32         over every preceding byte
```

Names only, never paths; a decoded journal is `Corruption` unless the database
name is its own and the other two are plain file names carrying the protocol's
prefixes, so a damaged journal cannot direct a rename or delete elsewhere.

**Protocol** — the source is never modified before step 6:

1. `P/LOCK` exclusive for the whole run (`Locked` if a 0.9 process or another
   handle holds it).
2. Preflight, in order: requested WAL layout vs the catalog's (`InvalidArgs`);
   any table with a `tier` or `object` (`FormatUpgradeUnsupported`); the source
   opened read-only under the held lock, and any unresolved prepared
   transaction (`FormatUpgradeUnsupported` — never aborted automatically);
   free space on the parent filesystem ≥ the source's bytes + max(10 %,
   16 MiB) (`Io(StorageFull)`).
3. Create `U`, write + fsync the marker, take `U/LOCK` exclusive, fsync `U` and
   the parent.
4. Transcode, write the replayed memtables, copy foreign entries, write the
   `MANIFEST` (temp + fsync + rename + fsync of `U`).
5. Verify: reopen `U` read-only (epoch 1) and require the same table set per
   family, equal entry and fragment counts, equal maximum sequence, a read
   sequence ≥ the catalog's `global_seq`, and — under `Scan` — every rebuilt
   table equal, entry by entry and fragment by fragment, to the table or
   memtable it came from. Any failure in 2–5 removes `U` and returns the error;
   the source is byte-identical (only a missing `LOCK` may have been created).
6. Journal `swapping` → rename `P` → backup, fsync parent → rename `U` → `P`,
   fsync parent → journal `done`, marker removed, fsync `P`. After the open:
   the backup (if not kept) and then the journal are removed.

**Crash recovery** runs first in every `DB::open` (and `yolodb upgrade`). With
a journal present, a read-write open takes the lock of whichever of backup,
`P`, `U` exists (the live upgrader holds both the source's and `U`'s — a live
swap is `Locked`), re-reads the journal and:

| Journal | Found | Action |
|---|---|---|
| `done` | anything | drop the marker from `P`; cleanup after the open |
| `swapping` | `U` complete (`MANIFEST` recovers, every listed table present at its size) | roll forward: rename `P` → backup if not yet, `U` → `P`, mark `done` |
| `swapping` | no `U`, `P` and backup both present, `P` a complete epoch-1 database | mark `done` (both renames happened) |
| `swapping` | otherwise | roll back: backup → `P` if `P` is missing, delete `U`, delete the journal — the open then upgrades afresh |

A read-only open never writes: it ignores a `done` journal and refuses a
`swapping` one. Without a journal, an upgrade sweeps stale `U` directories (the
marker is the proof they are the protocol's) before it starts.

## Appendix: the ondaDB 0.9 formats (read only by `legacy_onda`)

Epoch 1 replaced every 0.9 container; the 0.9 decoders live, frozen and
decode-only, in `src/legacy_onda/` behind the default-on `legacy-onda` cargo
feature, pinned against `tests/fixtures/legacy-onda/` (byte corpus plus three
database directories written by 0.9.1). `legacy_onda::open_read_only` opens a
0.9 directory read-only through the engine; building without the feature makes
every 0.9 artifact a hard `UnsupportedFormat`.

| Artifact | 0.9 | Epoch 1 |
|---|---|---|
| checksum | CRC-32/**IEEE** (documented as CRC32-C) | CRC32-C |
| SST footer | 64 B, magic `WAVESST1` u64, unchecksummed, flag byte `0x01` bloom `0x02` btree `0x04` restarts `0x08` vlog-v2 `0x10` extended `0x20` prefix-delta; aux handle in the 16 bytes before it (extended tables only) | 96 B, `YOLOST01`, CRC32-C, flags bloom/btree only, capability word, aux handle inside |
| restart trailer | optional (flag `0x04`) | every block |
| vlog | no header; v1 `crc \| value` or v2 frames | 32-byte header; v2 frames only |
| bloom | `m \| k \| words \| [tag]`, absent tag = FNV (basis `1469598103934665603`) | `tag \| m \| k \| words`, xxh3 only |
| codec ids | 0–5, `2`/`4` = LZ4 | 0, 1, 3, 5, `6` = LZ4; 2/4 burned |
| MANIFEST | `WVMF` u32, v1/v2 by capability, positional body + positional tails + `ONDA*` tagged tails | `YOLODBMF`, one version, flagged sections |
| MANIFEST-EDITS | 28-byte `ONDE` u32 header | 32-byte `YOLODBED` header, same record framing |
| WAL | no header | 32-byte `YOLODBWL` segment header |
| config blob | positional fields + `ONDA*` tails, µs durations, lenient | `YOLODBCF` TLV, ns durations, strict, unknown tags preserved |
| unified CF id | FNV-1a with the truncated basis | FNV-1a-64 (correct basis), overridable per CF |
