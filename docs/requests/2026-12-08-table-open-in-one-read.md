# Request: open a table in one read, not a chain of them

Date: 2026-12-08. From: yolosearch (moving to wavesdb `v0.23.1`).
Status: implemented (PR #63). Filed identically against wavesdb and ondaDB: both engines
read the yoloDB epoch-1 table format, so the change and its tests should be
shared. Nothing on disk changes.

## Problem

A table opened over an object store pays for its metadata as a chain of
requests. Each request waits for the previous one, because each step learns
where the next one is. Against S3 one request is a round trip of 10–100 ms, so
the chain, not the byte count, is the cost of a cold open.

Measured with a recording object store on one yolosearch term-dictionary
table (`cf_terms`, epoch 1, 64 KiB blocks, no Bloom filter), wavesdb
`v0.23.1`, one cold point lookup:

```
off=225098 len=96     footer
off=224860 len=238    index      (waits for the footer)
off=0      len=17132  data block (waits for the index)
```

That is three dependent round trips. Of them, two are open-time metadata, and
together they are 334 bytes. A yolosearch query touches several families in
each of hundreds of segments, so this chain is on the critical path of every
cold query.

### What each engine does today

**wavesdb** (`internal/sst/reader.go`, `OpenReaderFromContext`, `loadIndexAndBloom`, `openEpoch1`):

1. It reads the last `format.FooterSize` (96) bytes and decodes the footer.
   The size comes from the catalog (`KlogSize`), so no stat request is made.
2. If the footer names an aux block, it reads it.
3. If the footer names a Bloom filter, it reads it.
4. It reads the index. For a B+tree index it walks the tree one node at a
   time, root to leaves (`loadBTree`).

Steps 2–4 are issued one after another, although the footer already gave
every handle and the blocks do not depend on each other.

**ondaDB** (`src/sst/reader.rs`, the open path around line 408):

1. `storage.open_read(path)` returns a handle that does not know the size.
   `f.size()` on the S3 backend is a `HEAD` request (`src/storage_s3.rs`,
   `S3ReadHandle::size`), although the manifest records `klog_size`.
2. It reads the 96-byte tail.
3. It reads aux, Bloom, and index (or B+tree nodes) one after another, as
   wavesdb does.

So ondaDB pays one more round trip than wavesdb before the first byte of
metadata.

### Why one read is enough

An epoch-1 writer puts every open-time block at the end of the file, after
the last data block, in this order:

```
[data blocks …][Bloom][index or B+tree, root last][aux][footer]
```

(wavesdb `internal/sst/writer.go`, `Finish` and `finishEpoch1`; ondaDB writes
the same container.) The metadata region is one contiguous range that ends at
the end of the file. One read of the last N bytes, with N at least the size
of that region, gives the opener everything it reads today, in one round
trip.

## What we are asking for

R1 to R6 are the request. R7 is a later, optional format change.

### R1. Open with a known size

The open path takes the size from the catalog and never issues a stat or
`HEAD` request for a table the catalog describes. wavesdb already does this.
ondaDB needs a way to pass the size to the read handle, for example
`Storage::open_read_sized(path, len)` or a size argument on `open_read`, fed
from `SstMeta.klog_size`. A stat remains the fallback for a table with no
recorded size.

### R2. Read the tail speculatively

The opener's first read is the last `T` bytes of the file, where:

```
T = min(size, max(FOOTER_SIZE, tail_hint))
```

It decodes the footer from the end of that buffer. Every open-time block
(aux, Bloom, flat index, B+tree nodes) whose whole frame lies inside the
buffer is decoded from the buffer and is not read again.

### R3. At most one more read for whatever the tail missed

If some open-time blocks lie partly or wholly before the buffer, the opener
reads them in one further request: the range from the lowest missing offset
up to the start of the buffer. The region is contiguous, so this is always
one range. A table with a flat index therefore opens in at most two requests
whatever `tail_hint` is, and in one request when the hint was large enough.

A B+tree index costs at most one further request per tree level that is not
in the buffer. All nodes of one level are requested at the same time: as one
range when they are adjacent, which a bottom-up writer makes them, and
otherwise concurrently.

### R4. Choose the hint well, and learn it

Over-reading costs bytes on every cold open, so a fixed large hint is wrong.
A table's metadata ranges from a few hundred bytes to megabytes (large
Bloom filters). We ask for:

- **A configured starting hint.** In wavesdb, `Options.TableOpenTailBytes`.
  In ondaDB, `Options::table_open_tail_bytes`. A database-wide default can be
  overridden per family.
  - Proposed default for store-backed sources: 16 KiB.
  - Local files keep the footer-only read: a local `pread` costs nothing worth
    saving, and this keeps the local path exactly as it is.
- **A learned hint per family.** After each open, the opener records the
  size of the table's metadata region: `size - lowest open-time block offset`.
  The next open in the same family uses the larger of the configured hint and
  1.25 × the largest region seen recently, capped at, say, 1 MiB.
  - Tables in one family share a writer configuration, so their regions are
    similar in size.
  - The first table of a family costs at most two requests. Later ones cost one.

### R5. Requests that do not depend on each other are issued together

This holds even with no hint. When the footer names more than one open-time
block outside the buffer, the opener reads them in the single R3 request, or
at least concurrently, never one after another.

### R6. Observability

Both engines report, per open and summed in their perf and stats counters,
under the same names:

- `table_open_requests`: requests issued by the open, including the size
  request when there is one;
- `table_open_bytes`: bytes read by the open;
- `table_open_overread_bytes`: bytes of the tail buffer that no open-time
  block used.

A consumer cannot tune the hint, or show the change worked, without these.

### R7. Optional, later: the exact length in the catalog

If R4's learned hint still over-reads measurably, the catalog's per-table
record could carry the length of the metadata region, so that the first read
is exact. That is a format change to the epoch-1 catalog: it needs the spec,
a capability decision, and both engines. Do it only if R6 shows over-read
that matters.

## Invariants the change must keep

- **No format change.** Tables written before and after the change are
  byte-identical, and either engine opens the other's tables as it does today.
- **The same decoded state.** An open through the tail buffer produces the same
  footer, aux, Bloom, and index state as the current open. Every block's
  CRC is still checked. Codec refusals (epoch-1 codec ids, ondaDB body
  checks) still apply.
- **The same refusals.** A truncated file, a footer that points outside the
  file, a handle that overlaps the footer, or a CRC failure is refused with
  the same error class as today, wherever in the buffer the bad bytes are.
- **No extra memory held.** The tail buffer is released when the open finishes.
  The reader keeps only the decoded structures it keeps today. A
  borrowed slice of the buffer must not outlive the open: ondaDB's slices and
  any wavesdb decode that aliases its input are the places to check.
- **Hint 0 means today's behaviour.** A footer-only read, then the same requests
  as before. This gives a same-binary control for measurement.

## Tests we would expect (both engines; cross-engine where possible)

Use a recording source that logs every request (offset, length), and
`HEAD`/stat calls separately:

1. **Flat index inside the hint.** Exactly one request at open, no stat.
2. **Flat index larger than the hint.** Exactly two requests. The second
   covers exactly `[lowest missing offset, tail start)`.
3. **Bloom, index, and aux, all outside the hint.** Still two requests (R3 and R5).
4. **B+tree of depth d.** At most `1 + d` requests. At most one request per level.
5. **Hint larger than the file.** One request for the whole file.
6. **Learned hint.** Open two tables of one family in sequence. The second open
   is one request even when the first needed two.
7. **Corruption rows.** A truncated tail, a footer handle outside the file, a
   handle overlapping the footer, and a flipped CRC byte in a block inside the
   tail buffer: the same errors as the current open.
8. **Hint 0.** The request log equals the current open's, request for request.
9. **Cross-engine.** A table written by each engine, opened by the other with
   the hint on, decodes to the same state as with the hint off.

## Expected effect for yolosearch

Today a cold table open costs two dependent requests in wavesdb (three in
ondaDB with the `HEAD`), plus one per extra metadata block. With R1–R5 it
costs one. A cold query opens one table per family it touches, in every
segment it reads, so this takes one to two round trips off every segment's
critical path. The bytes added are bounded by the hint, about 16 KiB per
first open of a family, minus the 334 bytes read today.

yolosearch will measure this with its round-trip-depth metric before and after
the pin that brings it in.
