//! SSTable reader: point lookups and ordered iteration over a finished SSTable.

use std::sync::atomic::{AtomicU64, Ordering as AtOrd};
use std::sync::{Arc, OnceLock};

use super::{
    cmp_internal, decode_aux_sections, decode_delta_anchor_in, decode_entry_delta_in,
    decode_entry_in,
    restart_lower_bound, validate_delta_restarts, vlog_path_for, Block, BlockHandle, EntryLayout,
    IndexEntry, SstIterator, VlogFrames, FOOTER_SIZE, VLOG_FRAME_HDR_LEN, VLOG_HEADER_LEN,
};
use crate::bloom::Bloom;
use crate::cache::{BlockCache, BlockDomain};
use crate::comparator::ComparatorRef;
use crate::config::Compression;
use crate::encoding::{read_u32, uvarint};
use crate::error::{OndaError, Result};
use crate::format::FormatProfile;
use crate::storage::{ReadHandle, Storage};
use crate::table_open::{TableOpenOptions, TableOpenStats};

/// Reads a finished SSTable.  The footer, index and bloom filter are loaded on
/// open; data blocks are read on demand through the block cache (or, under
/// `mmap-reads`, served zero-copy from an mmap of the klog file).
pub struct Reader {
    klog_path: String,
    vlog_path: String,
    /// The klog's length in bytes, taken once at open: what bounds every
    /// block handle the index names (`index_handle`).
    klog_len: u64,
    storage: Arc<dyn Storage>,
    bc: Arc<BlockCache>,
    file_id: u64,
    cmp: ComparatorRef,

    pub(crate) index: Vec<IndexEntry>,
    min_key: Vec<u8>,
    max_key: Vec<u8>,
    num_entries: u64,
    max_seq: u64,
    bloom: Option<Bloom>,
    /// Data blocks carry the restart-offset trailer. Always true for an
    /// epoch-1 table; a 0.9 table could omit it.
    has_restarts: bool,
    /// The value-log frame layout: epoch 1's (a 32-byte file header, then
    /// possibly compressed frames), or one of 0.9's two.
    vlog: VlogFrames,
    /// The epoch-1 vlog header, validated against the footer word (once per
    /// open reader, like the block and frame checksums). Set only after a
    /// check passes.
    vlog_header: OnceLock<crate::value_file::Header>,
    /// The vlog's dictionary, loaded and CRC-checked the first time a
    /// codec-7 frame needs it (0.24, row V2). A load that fails is not
    /// remembered, so every such frame reports it.
    vlog_dict: OnceLock<Arc<crate::value_file::Dict>>,
    /// This reader's process-unique id: the key of the per-thread
    /// last-group slot ([`LAST_GROUP`]), which a dropped reader's successor
    /// at the same address must never hit.
    uid: u64,
    /// The footer declares
    /// [`CAP_VLOG_GROUPS_PER_TABLE`](crate::format::CAP_VLOG_GROUPS_PER_TABLE):
    /// entries may carry the grouped flag. Table-level, like `entry_layout`.
    grouped: bool,
    /// Data-block entry layout, resolved once from the footer's capability
    /// word. Table-level by construction, so every block of this file decodes
    /// the same way.
    entry_layout: EntryLayout,
    /// Data-block entries are prefix-delta encoded (`CAP_PREFIX_DELTA` in the
    /// footer word). Table-level, like [`Self::entry_layout`].
    prefix_delta: bool,
    /// The table's footer capability word.
    table_caps: u64,
    /// `cmp.is_bytewise()`, resolved once: the delta decoder's in-block order
    /// check is exact only under byte-wise ordering (AGENTS.md invariant 7).
    bytewise: bool,
    /// The format family this table is decoded as — checksums, codec ids and
    /// footer layout. Always [`FormatProfile::Epoch1`] except for a 0.9 table
    /// opened through `legacy_onda`.
    profile: FormatProfile,
    /// Aux-block handle (`(0, 0)` when the table has none). `None` only for a
    /// 0.9 table without the extended layout, which had nowhere to put one.
    aux_handle: Option<BlockHandle>,
    /// Range-tombstone fragments from aux section 1 (1.2), decoded once at
    /// open: sorted by `start`, disjoint, each with its covering sequences
    /// newest-first. Empty for every legacy and point-only table, which is what
    /// makes the read path's gate a single `is_empty` test.
    ///
    /// Held as owned data rather than a borrowed block: the read path hands
    /// storage to cursors that outlive any pinned block (invariant 8), and one
    /// table's fragment list is orders of magnitude smaller than its point
    /// stream.
    fragments: Arc<[crate::range_tombstone::Fragment]>,
    /// Whether `fragments` was rebuilt at open from a list cut in byte order
    /// (see [`range_fragments_salvaged`](Self::range_fragments_salvaged)).
    fragments_salvaged: bool,
    /// What this reader's open cost (R6), kept for the caller to read.
    open_stats: TableOpenStats,

    /// Background-IO admission, or `None` when unlimited. Charged on the paths
    /// that actually issue device IO — a cache hit and an already-faulted mmap
    /// block cost nothing and are charged nothing.
    limiter: Option<Arc<dyn crate::ioctrl::IoLimiter>>,

    /// Vlog frames whose CRC this reader has already verified, as a bounded
    /// direct-mapped set of frame offsets ([`VLOG_SLOT_EMPTY`] = free slot).
    /// Same reasoning as the klog `verified` bitmap below — the file is
    /// immutable, so a frame only needs checking on its first read — but it
    /// cannot use the same representation: a data block has a dense small id
    /// (its index position), whereas a vlog frame is addressed only by byte
    /// offset and frames are variable-length (a value just over
    /// `klog_value_threshold` is tens of bytes; a document is megabytes), so
    /// there is no frame count to size a bitmap from and no byte granule
    /// smaller than every frame. Storing the offsets bounds it instead: a
    /// collision costs a re-verification, never a false "verified", because a
    /// slot holds the offset it verified and only an exact match skips the
    /// checksum.
    ///
    /// Unlike the klog bitmap this covers the buffered `pread` path too: that
    /// path re-reads and re-verifies on every get, while the non-mmap klog path
    /// caches the decompressed block and so never re-verifies anyway.
    ///
    /// Allocated on the first vlog read, so tables without large values — and
    /// tables whose large values are never touched — pay nothing. Per-reader
    /// resident bytes are the dominant memory term at scale (see
    /// [`resident_bytes`](Self::resident_bytes)); the 8 KiB this costs a reader
    /// that does touch its vlog is *not* counted there, which reports what is
    /// loaded eagerly at open.
    vlog_verified: OnceLock<Box<[AtomicU64]>>,

    /// Byte ceiling on a decoded vlog value this reader admits to the block
    /// cache (`ColumnFamilyConfig::max_cached_vlog_value_bytes`); 0 disables
    /// vlog value caching. Fixed at open — a `Reader` is immutable and shared
    /// behind an `Arc`, and the setting is per-family durable state, so there
    /// is nothing to reconfigure without reopening the table.
    vlog_cache_limit: usize,

    /// The table's descriptors, held for the rest of this reader's life once
    /// [`pin_files`](Self::pin_files) runs — which the engine does when the
    /// table is retired (or its reader evicted) while a caller still holds the
    /// reader.
    ///
    /// Buffered reads otherwise re-acquire the file **by path** through the
    /// shared file cache on every block, so a table's readable lifetime was its
    /// *path's* lifetime: once compaction retired it and unlinked the path, an
    /// iterator opened before the compaction failed its next uncached block
    /// with `NotFound`, breaking the documented "open iterators pin the
    /// pre-compaction files" contract. (Under `mmap-reads` the klog mapping
    /// already held the inode; its lazily-mapped vlog did not.) Pinning only
    /// then keeps the file-descriptor budget where `max_open_sstables` puts it
    /// for every table still in the catalog: a pinned descriptor exists only
    /// while an in-flight user holds a reader nothing else can reach.
    pinned_klog: OnceLock<Arc<dyn crate::storage::ReadHandle>>,
    pinned_vlog: OnceLock<Arc<dyn crate::storage::ReadHandle>>,
    /// A wavesdb table's family blob files, which hold its separated values
    /// in place of a vlog. `None` for every other table.
    #[cfg(feature = "waves08")]
    blobs: Option<crate::waves08::blob::Blobs>,

    #[cfg(feature = "mmap-reads")]
    klog_mmap: Option<Arc<memmap2::Mmap>>,
    #[cfg(feature = "mmap-reads")]
    vlog_mmap: parking_lot::Mutex<Option<Arc<memmap2::Mmap>>>,
    /// One bit per data block: set once the block's CRC has been verified.
    /// SSTable bytes are immutable, so each block only needs checking on its
    /// first read — not on every read by every scanning thread.
    #[cfg(feature = "mmap-reads")]
    verified: Vec<std::sync::atomic::AtomicU64>,
}

impl std::fmt::Debug for Reader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reader")
            .field("klog_path", &self.klog_path)
            .field("num_entries", &self.num_entries)
            .field("blocks", &self.index.len())
            .finish()
    }
}

fn corrupt() -> OndaError {
    OndaError::Corruption("sst: corruption detected".into())
}

/// Source of [`Reader::uid`].
static NEXT_READER_UID: AtomicU64 = AtomicU64::new(1);

/// `(reader uid, frame offset, decompressed group)`.
type LastGroup = Option<(u64, u64, Arc<[u8]>)>;

thread_local! {
    /// The last group frame this thread decompressed, keyed by
    /// `(reader uid, frame offset)`. A scan reads a group's members in a
    /// row, and this makes that one decompression per group even where the
    /// block cache is off or will not admit — compaction's background
    /// reads never admit, and without it would decompress a group once per
    /// member. Per thread rather than per reader, so the memory it pins is
    /// bounded by the threads reading groups (one group, at most 64 MiB, each),
    /// not by the number of open tables.
    static LAST_GROUP: std::cell::RefCell<LastGroup> =
        const { std::cell::RefCell::new(None) };
}

/// Slots in a reader's vlog CRC-verified set (see `Reader::vlog_verified`).
/// Power of two so the index is a mask. 1024 slots is 8 KiB per reader that
/// touches its vlog, and covers every frame of a default-target (64 MiB)
/// table whose values are 64 KiB or larger; smaller values collide sooner,
/// which only means re-verifying a cheaper checksum.
const VLOG_VERIFIED_SLOTS: usize = 1024;

/// Sentinel for a slot that has verified nothing. No frame can start at
/// `u64::MAX` — the offset is a position in a file.
const VLOG_SLOT_EMPTY: u64 = u64::MAX;

/// `(value, seq, found, deleted, kind)` for one key in one table. `pub(crate)` so
/// the batched planner in `column_family.rs` can name what the block walk it
/// drives by hand returns.
pub(crate) type PointResult = (Option<Vec<u8>>, u64, bool, bool, u64);

/// The deepest B+tree index the reader follows, root included.
///
/// The walk recurses once per level, and the levels are whatever the bytes
/// say. A tree in which every internal node has at least two children is at
/// most 64 deep over any number of blocks a `u64` can count (the writer's
/// fan-out of 256 gives eight), so no table a writer produces comes near
/// this, and a table that does is refused before it can run the stack out.
const MAX_BTREE_DEPTH: usize = 64;

/// The fewest bytes one index entry can take. A leaf or flat-index entry is a
/// key length, a sequence and a block handle's offset and length, one uvarint
/// byte each with an empty key; an internal B+tree entry has no sequence.
const MIN_LEAF_ENTRY_BYTES: usize = 4;
const MIN_INTERNAL_ENTRY_BYTES: usize = 3;

/// Refuse an index entry count the rest of its block cannot hold.
///
/// The count is read from a CRC-verified block, which proves the bytes are
/// the ones written and nothing about what they say. It sizes the index
/// vector, so it is checked against the bytes that follow before it does: a
/// count of `2^62` was a "capacity overflow" panic, and a smaller lie a
/// request for gigabytes, where both are `Corruption`.
fn check_index_count(count: u64, remaining: usize, min_entry_bytes: usize) -> Result<()> {
    if count > (remaining / min_entry_bytes) as u64 {
        return Err(OndaError::Corruption(format!(
            "sst: index block promises {count} entries in {remaining} bytes"
        )));
    }
    Ok(())
}

/// Make room in `out` for a separated value of `len` bytes, or say why not.
///
/// `len` is the logical length a table entry claims for a value stored
/// elsewhere, so nothing bounds it but the entry itself. `Vec::reserve` on a
/// length no buffer can have panics; here that is `Corruption` (no value is
/// longer than `isize::MAX`), and an allocator that refuses a possible length
/// is `Memory` — an error either way, never a panic or an abort.
pub(crate) fn reserve_value(out: &mut Vec<u8>, len: usize) -> Result<()> {
    if out.try_reserve(len).is_ok() {
        return Ok(());
    }
    if out.len().checked_add(len).is_none_or(|total| total > isize::MAX as usize) {
        return Err(OndaError::Corruption(format!(
            "sst: an entry claims a separated value of {len} bytes"
        )));
    }
    Err(OndaError::Memory(format!(
        "sst: cannot allocate {len} bytes for a separated value"
    )))
}

fn append_vlog_payload(
    compression: Compression,
    payload: &[u8],
    expected_len: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    if compression == Compression::None {
        if payload.len() != expected_len {
            return Err(corrupt());
        }
        out.extend_from_slice(payload);
        return Ok(());
    }
    // The codecs size their output from `expected_len`, the entry's own
    // claim; ask for that room here first, where a refusal is an error.
    reserve_value(out, expected_len)?;
    let raw = crate::compress::decompress(compression, payload, expected_len)?;
    if raw.len() != expected_len {
        return Err(corrupt());
    }
    out.extend_from_slice(&raw);
    Ok(())
}

/// A data block borrowed for the duration of one point read: either an owned
/// (cached/decompressed) block or, under `mmap-reads`, a plain slice into
/// the reader's mmap — no refcount traffic per get.
pub(crate) enum BlockRef<'a> {
    Owned(Arc<[u8]>),
    #[allow(dead_code)] // only constructed under mmap-reads
    Mapped(&'a [u8]),
}

impl BlockRef<'_> {
    #[inline]
    pub(crate) fn bytes(&self) -> &[u8] {
        match self {
            BlockRef::Owned(a) => a,
            BlockRef::Mapped(s) => s,
        }
    }
}

impl Reader {
    /// Heap bytes this reader holds **resident for the lifetime of the CF**:
    /// the block index and the bloom filter, both loaded eagerly at open.
    ///
    /// Accounting exists because this is the dominant memory term at scale and
    /// it was previously invisible. A 48 GiB store of 14,051 SSTables at the
    /// 4 KiB default block size carries ~12 million index entries, each with a
    /// heap-allocated key — and every one is loaded at open, before a single
    /// read, whether or not that table is ever touched.
    pub fn resident_bytes(&self) -> usize {
        // A Vec<u8> key costs its header plus its bytes plus allocator
        // rounding; count the header and bytes and treat the rest as noise.
        let index: usize = self
            .index
            .iter()
            .map(|e| std::mem::size_of::<IndexEntry>() + e.user_key.len())
            .sum();
        let bloom = self.bloom.as_ref().map_or(0, |b| b.resident_bytes());
        index + bloom + self.min_key.len() + self.max_key.len()
    }

    /// `(index bytes, bloom bytes, index entries)` — so the split can be
    /// reported rather than inferred.
    pub fn resident_breakdown(&self) -> (usize, usize, usize) {
        let index: usize = self
            .index
            .iter()
            .map(|e| std::mem::size_of::<IndexEntry>() + e.user_key.len())
            .sum();
        let bloom = self.bloom.as_ref().map_or(0, |b| b.resident_bytes());
        (index, bloom, self.index.len())
    }

    /// Open the SSTable at `klog_path` on `storage`. `file_id` must be unique
    /// per file for block-cache keying. When `storage.supports_mmap()` is false
    /// (a slow/remote tier), the reader never mmaps and every read goes through
    /// the buffered `pread` path plus the block cache.
    ///
    /// `vlog_cache_limit` is the family's `max_cached_vlog_value_bytes`: the
    /// largest decoded vlog value this reader may admit to the block cache,
    /// or 0 to never cache vlog values.
    pub fn open(
        klog_path: &str,
        storage: Arc<dyn Storage>,
        bc: Arc<BlockCache>,
        file_id: u64,
        cmp: ComparatorRef,
        vlog_cache_limit: usize,
    ) -> Result<Arc<Reader>> {
        Reader::open_with_limiter(klog_path, storage, bc, file_id, cmp, vlog_cache_limit, None)
    }

    /// Like [`open`](Self::open), but the reader charges the bytes it fetches
    /// against `limiter` under the reading thread's
    /// [`IoClass`](crate::ioctrl::IoClass).
    pub fn open_with_limiter(
        klog_path: &str,
        storage: Arc<dyn Storage>,
        bc: Arc<BlockCache>,
        file_id: u64,
        cmp: ComparatorRef,
        vlog_cache_limit: usize,
        limiter: Option<Arc<dyn crate::ioctrl::IoLimiter>>,
    ) -> Result<Arc<Reader>> {
        Reader::open_profiled(
            klog_path,
            storage,
            bc,
            file_id,
            cmp,
            vlog_cache_limit,
            limiter,
            FormatProfile::Epoch1,
        )
    }

    /// Like [`open_with_limiter`](Self::open_with_limiter), decoding the table
    /// as format family `profile`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_profiled(
        klog_path: &str,
        storage: Arc<dyn Storage>,
        bc: Arc<BlockCache>,
        file_id: u64,
        cmp: ComparatorRef,
        vlog_cache_limit: usize,
        limiter: Option<Arc<dyn crate::ioctrl::IoLimiter>>,
        profile: FormatProfile,
    ) -> Result<Arc<Reader>> {
        Reader::open_with_options(
            klog_path,
            storage,
            bc,
            file_id,
            cmp,
            vlog_cache_limit,
            limiter,
            profile,
            &TableOpenOptions::default(),
        )
    }

    /// Like [`open_with_limiter`](Self::open_with_limiter), decoding the table
    /// as format family `profile` and fetching its metadata as `open` says:
    /// with a known size (no stat or `HEAD`) and a speculative tail read (see
    /// [`crate::table_open`]). What the open cost is
    /// [`open_stats`](Self::open_stats).
    #[allow(clippy::too_many_arguments)]
    pub fn open_with_options(
        klog_path: &str,
        storage: Arc<dyn Storage>,
        bc: Arc<BlockCache>,
        file_id: u64,
        cmp: ComparatorRef,
        vlog_cache_limit: usize,
        limiter: Option<Arc<dyn crate::ioctrl::IoLimiter>>,
        profile: FormatProfile,
        open: &TableOpenOptions,
    ) -> Result<Arc<Reader>> {
        let mut r = Reader {
            klog_path: klog_path.to_string(),
            vlog_path: vlog_path_for(klog_path),
            klog_len: 0,
            storage,
            bc,
            file_id,
            cmp,
            limiter,
            index: Vec::new(),
            min_key: Vec::new(),
            max_key: Vec::new(),
            num_entries: 0,
            max_seq: 0,
            bloom: None,
            has_restarts: true,
            vlog: VlogFrames::Epoch1,
            vlog_header: OnceLock::new(),
            vlog_dict: OnceLock::new(),
            uid: NEXT_READER_UID.fetch_add(1, AtOrd::Relaxed),
            grouped: false,
            entry_layout: EntryLayout::Base,
            prefix_delta: false,
            table_caps: 0,
            bytewise: false,
            profile,
            aux_handle: None,
            fragments: Arc::from([]),
            fragments_salvaged: false,
            open_stats: TableOpenStats::default(),
            vlog_verified: OnceLock::new(),
            vlog_cache_limit,
            pinned_klog: OnceLock::new(),
            pinned_vlog: OnceLock::new(),
            #[cfg(feature = "waves08")]
            blobs: None,
            #[cfg(feature = "mmap-reads")]
            klog_mmap: None,
            #[cfg(feature = "mmap-reads")]
            vlog_mmap: parking_lot::Mutex::new(None),
            #[cfg(feature = "mmap-reads")]
            verified: Vec::new(),
        };
        r.bytewise = r.cmp.is_bytewise();
        // R1: a size the catalog recorded is handed to the backend, which then
        // asks for none; only a table opened without one costs a stat or HEAD.
        let f = match open.size.filter(|&n| n > 0) {
            Some(n) => r.storage.open_read_sized(klog_path, n)?,
            None => r.storage.open_read(klog_path)?,
        };
        let stat = !f.knows_size();
        let size = f.size()?;
        r.klog_len = size;
        // The tail read relies on every open-time block lying in one range
        // that ends at EOF, which epoch 1's writers (ondaDB's and wavesdb's)
        // guarantee. A 0.9 table opens as it always has.
        let tail_hint = match profile {
            FormatProfile::Epoch1 => open.effective_tail(size),
            #[cfg(feature = "waves08")]
            FormatProfile::Waves08 => open.effective_tail(size),
            #[cfg(feature = "legacy-onda")]
            FormatProfile::Onda09 => 0,
        };
        // The last FOOTER_SIZE bytes hold either family's footer: epoch 1's is
        // 96 bytes, 0.9's is 64 plus a 16-byte aux handle ahead of it. With a
        // tail hint the first read is longer and ends at the same byte.
        let mut io = MetaIo::start(&*f, size, tail_hint, stat)?;
        let footer = match profile {
            FormatProfile::Epoch1 => super::decode_footer(io.footer(), size)?,
            #[cfg(feature = "legacy-onda")]
            FormatProfile::Onda09 => crate::legacy_onda::sst::table_footer(io.footer(), size)?,
            #[cfg(feature = "waves08")]
            FormatProfile::Waves08 => super::decode_waves08_footer(io.footer(), size)?,
        };
        // R3/R5: every footer-named block the tail missed, in one request.
        // In a B+tree table the nodes below the root lie between these
        // blocks, so the range is not theirs alone.
        let named: Vec<BlockHandle> = [footer.aux, footer.bloom, Some(footer.index)]
            .into_iter()
            .flatten()
            .collect();
        io.prefetch(&named, !footer.btree)?;
        r.num_entries = footer.num_entries;
        r.max_seq = footer.max_seq;
        r.has_restarts = footer.restarts;
        r.vlog = footer.vlog;
        r.entry_layout = footer.entry_layout();
        #[cfg(feature = "waves08")]
        if r.entry_layout == EntryLayout::Waves08 {
            r.blobs = Some(crate::waves08::blob::Blobs::beside(klog_path, r.storage.clone()));
        }
        r.prefix_delta = footer.prefix_delta();
        r.table_caps = footer.caps;
        r.grouped = profile == FormatProfile::Epoch1
            && footer.caps & crate::format::CAP_VLOG_GROUPS_PER_TABLE != 0;
        r.aux_handle = footer.aux;
        if let Some(handle) = footer.aux.filter(|h| h.length > 0) {
            // Decoded at open, not lazily: an aux block naming a section this
            // binary does not implement must fail the open, not surface later
            // as a silently missing range delete.
            let (payload, _) = io.block(handle, profile)?;
            let mut fragments = Vec::new();
            for (tag, section) in decode_aux_sections(&payload)? {
                if tag == crate::sst::AUX_SECTION_RANGE {
                    fragments = crate::range_tombstone::decode_fragments(section)?;
                }
            }
            // Fragments are written sorted, disjoint and non-empty under the
            // table's comparator; the read path's binary search and its
            // monotonic cursor both depend on it, so a file that claims
            // otherwise is corrupt.
            if !crate::range_tombstone::fragments_well_formed(&r.cmp, &fragments) {
                // With one exception, which is not corruption but the output
                // of a released writer: the unified flush of ondaDB 0.9.0 to
                // 0.20.x cut a family's fragments in byte order. A list that
                // is well formed in byte order, in a table ondaDB wrote for a
                // family that is not ordered by bytes, is that writer's, and
                // the spans it was cut from can be recovered exactly
                // (`salvage_byte_order_fragments`). In memory only: the file
                // stays as it is until a compaction, or the format upgrade,
                // rewrites it. Never for a byte-ordered family, where failing
                // the check and passing it are the same test, and never for
                // another engine's table. A 0.9 table qualifies like an
                // epoch-1 one: the flush was the same, and the upgrade reads
                // its source through this reader, so it transcodes the
                // rebuilt list and verifies against it.
                let ondadb_wrote_it = match profile {
                    FormatProfile::Epoch1 => true,
                    #[cfg(feature = "legacy-onda")]
                    FormatProfile::Onda09 => true,
                    #[cfg(feature = "waves08")]
                    FormatProfile::Waves08 => false,
                };
                let byte_order = crate::comparator::default_comparator();
                if !ondadb_wrote_it
                    || r.bytewise
                    || !crate::range_tombstone::fragments_well_formed(&byte_order, &fragments)
                {
                    return Err(OndaError::Corruption(
                        "sst: range fragments are unsorted, overlapping or empty".into(),
                    ));
                }
                fragments =
                    crate::range_tombstone::salvage_byte_order_fragments(&r.cmp, &fragments)?;
                r.fragments_salvaged = true;
            }
            r.fragments = fragments.into();
        }
        // An epoch-1 table declares its range fragments in its capability word,
        // in both directions: fragments without the bit, or the bit without
        // fragments, is bytes no writer produces. wavesdb's writer holds the
        // same rule; only a 0.9 table had no word to declare them in.
        let declares_caps = match profile {
            FormatProfile::Epoch1 => true,
            #[cfg(feature = "waves08")]
            FormatProfile::Waves08 => true,
            #[cfg(feature = "legacy-onda")]
            FormatProfile::Onda09 => false,
        };
        if declares_caps
            && (footer.caps & crate::format::CAP_RANGE_DELETES != 0) != !r.fragments.is_empty()
        {
            return Err(OndaError::Corruption(
                "sst: range fragments disagree with the footer's CAP_RANGE_DELETES".into(),
            ));
        }

        if let Some(bloom) = footer.bloom {
            let (raw, _) = io.block(bloom, profile)?;
            r.bloom = Some(match profile {
                FormatProfile::Epoch1 => Bloom::decode(&raw)?,
                #[cfg(feature = "legacy-onda")]
                FormatProfile::Onda09 => crate::legacy_onda::sst::decode_bloom(&raw)?,
                #[cfg(feature = "waves08")]
                FormatProfile::Waves08 => Bloom::decode(&raw)?,
            });
        }
        if footer.btree {
            // Hybrid klog: the index handle points at the B+tree root. Walk the
            // tree (root → ... → leaves) to rebuild the in-memory flat index.
            r.load_btree(&mut io, footer.index)?;
        } else {
            let (idx_raw, _) = io.block(footer.index, profile)?;
            r.decode_index(&idx_raw)?;
        }
        // The buffer goes here; the reader keeps only what it decoded.
        let stats = io.finish();
        r.open_stats = stats;
        if let Some(h) = &open.hint {
            h.record(r.klog_len, stats.metadata_region);
        }
        if let Some(c) = &open.counters {
            c.add(&stats);
        }
        crate::perf::bump(|p| {
            p.table_open_requests += stats.requests;
            p.table_open_bytes += stats.bytes;
            p.table_open_overread_bytes += stats.overread_bytes;
        });

        // SAFETY (`mmap-reads`): the klog is an immutable, finished SSTable;
        // ondaDB never writes to it after `finish`, and compaction only *unlinks*
        // it (the pages stay valid while this mapping holds the inode). The mmap
        // is owned by the Reader, so views into it live exactly as long as it.
        // A tier that reports `supports_mmap() == false` opts out entirely:
        // `klog_mmap` stays `None` and every read falls through to the buffered
        // `pread` path below. So does a wavesdb table: its blocks must be
        // normalized before anything walks them, so none is ever read in place.
        #[cfg(feature = "mmap-reads")]
        if r.storage.supports_mmap() && !r.normalizes_blocks() {
            let file = f
                .as_file()
                .expect("a tier reporting supports_mmap() must back reads with a local file");
            let mmap = unsafe { memmap2::Mmap::map(file)? };
            // Hint the kernel to start paging the file in now: SSTables are
            // read-hot right after open (recovery, point gets, scans), and
            // asynchronous prefault at open is much cheaper than faulting
            // 4 KiB at a time inside the read loops.
            let _ = mmap.advise(memmap2::Advice::WillNeed);
            r.klog_mmap = Some(Arc::new(mmap));
            let words = r.index.len().div_ceil(64);
            r.verified = (0..words)
                .map(|_| std::sync::atomic::AtomicU64::new(0))
                .collect();
        }
        Ok(Arc::new(r))
    }

    /// A block handle named by the index, refused unless it lies inside the
    /// klog. The footer's own handles are checked when the footer is decoded;
    /// these come from index blocks, and `read_block_at` sizes its buffer
    /// from the length, so a handle is bounded here, once, at open — not on
    /// every block read.
    fn index_handle(&self, offset: u64, length: u64) -> Result<BlockHandle> {
        if offset > self.klog_len || length > self.klog_len - offset {
            return Err(OndaError::Corruption(format!(
                "sst: index names a block at {offset}+{length}, past the end of a {}-byte klog",
                self.klog_len
            )));
        }
        Ok(BlockHandle { offset, length })
    }

    fn decode_index(&mut self, mut p: &[u8]) -> Result<()> {
        let (mk_len, n) = uvarint(p).ok_or_else(corrupt)?;
        p = &p[n..];
        let mk_len = mk_len as usize;
        if p.len() < mk_len {
            return Err(corrupt());
        }
        self.min_key = p[..mk_len].to_vec();
        p = &p[mk_len..];
        let (count, n) = uvarint(p).ok_or_else(corrupt)?;
        p = &p[n..];
        check_index_count(count, p.len(), MIN_LEAF_ENTRY_BYTES)?;
        self.index = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let (klen, n) = uvarint(p).ok_or_else(corrupt)?;
            p = &p[n..];
            let klen = klen as usize;
            if p.len() < klen {
                return Err(corrupt());
            }
            let key = p[..klen].to_vec();
            p = &p[klen..];
            let (seq, n) = uvarint(p).ok_or_else(corrupt)?;
            p = &p[n..];
            let (off, n) = uvarint(p).ok_or_else(corrupt)?;
            p = &p[n..];
            let (length, n) = uvarint(p).ok_or_else(corrupt)?;
            p = &p[n..];
            let handle = self.index_handle(off, length)?;
            self.index.push(IndexEntry {
                user_key: key,
                seq,
                handle,
            });
        }
        self.max_key = self
            .index
            .last()
            .map(|e| e.user_key.clone())
            .unwrap_or_else(|| self.min_key.clone());
        Ok(())
    }

    /// Reconstruct the flat index from a B+tree (hybrid klog) by walking from the
    /// root down to the leaves in key order.
    ///
    /// The one structure in a table that is read by following stored offsets
    /// from block to block, so the walk is bounded by what a tree is rather
    /// than by what the bytes say (each node is CRC-valid on its own, which
    /// says nothing about how they link):
    ///
    /// - **a child lies wholly before its parent.** The index is written
    ///   bottom-up, every node after the nodes it names, so offsets strictly
    ///   fall along any path — which no cycle can satisfy;
    /// - **at most [`MAX_BTREE_DEPTH`] levels**, the recursion's own bound;
    /// - **the nodes together are no longer than the klog.** A tree's nodes
    ///   are disjoint blocks of one file. A node reached by two paths is
    ///   walked, and charged, twice, so a lattice of shared children — few
    ///   nodes, exponentially many paths — runs out of file instead of time.
    fn load_btree(&mut self, io: &mut MetaIo<'_>, root: BlockHandle) -> Result<()> {
        let mut unclaimed = self.klog_len;
        self.walk_btree_node(io, root, 0, &mut unclaimed)?;
        self.max_key = self
            .index
            .last()
            .map(|e| e.user_key.clone())
            .unwrap_or_else(|| self.min_key.clone());
        Ok(())
    }

    /// One node of [`load_btree`](Self::load_btree)'s walk: `depth` levels
    /// below the root, with `unclaimed` bytes of the klog not yet taken by a
    /// node walked before it.
    fn walk_btree_node(
        &mut self,
        io: &mut MetaIo<'_>,
        h: BlockHandle,
        depth: usize,
        unclaimed: &mut u64,
    ) -> Result<()> {
        let bad = |why: String| OndaError::Corruption(format!("sst: B+tree index {why}"));
        if depth >= MAX_BTREE_DEPTH {
            return Err(bad(format!("is deeper than {MAX_BTREE_DEPTH} levels")));
        }
        *unclaimed = unclaimed.checked_sub(h.length).ok_or_else(|| {
            bad(format!(
                "nodes are longer together than the {}-byte klog: a node is shared between parents",
                self.klog_len
            ))
        })?;
        let is_root = depth == 0;
        let (block, _) = io.block(h, self.profile)?;
        let mut p = &block[..];
        if p.is_empty() {
            return Err(corrupt());
        }
        let node_type = p[0];
        p = &p[1..];
        if is_root {
            let (mk_len, n) = uvarint(p).ok_or_else(corrupt)?;
            p = &p[n..];
            let mk_len = mk_len as usize;
            if p.len() < mk_len {
                return Err(corrupt());
            }
            self.min_key = p[..mk_len].to_vec();
            p = &p[mk_len..];
        }
        let (count, n) = uvarint(p).ok_or_else(corrupt)?;
        p = &p[n..];
        if node_type == 1 {
            // Leaf: (sep, seq, data_off, data_len) per entry.
            check_index_count(count, p.len(), MIN_LEAF_ENTRY_BYTES)?;
            for _ in 0..count {
                let (klen, n) = uvarint(p).ok_or_else(corrupt)?;
                p = &p[n..];
                let klen = klen as usize;
                if p.len() < klen {
                    return Err(corrupt());
                }
                let key = p[..klen].to_vec();
                p = &p[klen..];
                let (seq, n) = uvarint(p).ok_or_else(corrupt)?;
                p = &p[n..];
                let (off, n) = uvarint(p).ok_or_else(corrupt)?;
                p = &p[n..];
                let (length, n) = uvarint(p).ok_or_else(corrupt)?;
                p = &p[n..];
                let handle = self.index_handle(off, length)?;
                self.index.push(IndexEntry {
                    user_key: key,
                    seq,
                    handle,
                });
            }
        } else {
            // Internal: (sep, child_off, child_len) per entry; descend in order.
            check_index_count(count, p.len(), MIN_INTERNAL_ENTRY_BYTES)?;
            let mut children = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let (klen, n) = uvarint(p).ok_or_else(corrupt)?;
                p = &p[n..];
                let klen = klen as usize;
                if p.len() < klen {
                    return Err(corrupt());
                }
                p = &p[klen..]; // separator (unused for the full walk)
                let (off, n) = uvarint(p).ok_or_else(corrupt)?;
                p = &p[n..];
                let (length, n) = uvarint(p).ok_or_else(corrupt)?;
                p = &p[n..];
                let child = self.index_handle(off, length)?;
                // `index_handle` bounded the sum by the klog, so it cannot
                // overflow.
                if child.offset + child.length > h.offset {
                    return Err(bad(format!(
                        "node at {} names a child at {}+{}, which does not lie before it",
                        h.offset, child.offset, child.length
                    )));
                }
                children.push(child);
            }
            // R3: a writer lays a level out left to right, after the level
            // below and before the one above, so the first group of a level
            // the buffer misses is its lowest: one request for it covers the
            // whole level, and every later group of it is already held.
            io.prefetch(&children, false)?;
            for child in children {
                self.walk_btree_node(io, child, depth + 1, unclaimed)?;
            }
        }
        Ok(())
    }

    pub(crate) fn comparator(&self) -> &ComparatorRef {
        &self.cmp
    }

    /// Data-block entry layout of this table (see [`EntryLayout`]).
    #[inline]
    pub(crate) fn entry_layout(&self) -> EntryLayout {
        self.entry_layout
    }

    /// Whether this table's data-block entries are prefix-delta encoded
    /// (`CAP_PREFIX_DELTA` in the footer word).
    #[inline]
    pub(crate) fn prefix_delta(&self) -> bool {
        self.prefix_delta
    }

    /// Whether this table's comparator orders byte-wise, which is what makes
    /// the delta decoder's in-block order check exact.
    #[inline]
    pub(crate) fn bytewise(&self) -> bool {
        self.bytewise
    }

    /// Whether this table's entries may be grouped (footer bit 14): the
    /// `grouped` argument of every entry decode of this table.
    #[inline]
    pub(crate) fn grouped(&self) -> bool {
        self.grouped
    }

    /// This table's range-tombstone fragments (1.2); empty for a point-only
    /// table.
    pub fn range_fragments(&self) -> &[crate::range_tombstone::Fragment] {
        &self.fragments
    }

    pub(crate) fn range_fragment_snapshot(&self) -> Arc<[crate::range_tombstone::Fragment]> {
        self.fragments.clone()
    }

    /// Whether [`range_fragments`](Self::range_fragments) is not the list the
    /// file stores but the one rebuilt from it at open.
    ///
    /// True only for a table the unified flush of ondaDB 0.9.0 to 0.20.x wrote
    /// for a family whose comparator is not byte order: that flush cut the
    /// fragments in byte order. Every reader of this table — point reads,
    /// scans, compaction, excise — sees the rebuilt list, so the next rewrite
    /// of the table is canonical; the catalog's range summary of such a table
    /// was derived from the stored list and is corrected where the table is
    /// loaded (`ColumnFamily::load`).
    pub fn range_fragments_salvaged(&self) -> bool {
        self.fragments_salvaged
    }

    /// Newest sequence at or below `read_seq` of a fragment covering `key`.
    ///
    /// One binary search, and an immediate `None` for a table with no
    /// fragments — the point-read shape of the zero-cost gate.
    #[inline]
    pub fn covering_seq(&self, key: &[u8], read_seq: u64) -> Option<u64> {
        if self.fragments.is_empty() {
            return None;
        }
        crate::range_tombstone::covering_seq_in(&self.cmp, &self.fragments, key, read_seq)
    }

    /// What this reader's open cost: requests (including a size request),
    /// bytes, and bytes of the tail buffer no open-time block used.
    pub fn open_stats(&self) -> TableOpenStats {
        self.open_stats
    }

    /// This table's aux-block handle as `(offset, length)`: `Some((0, 0))`
    /// when it has no aux block. `None` only for a 0.9 table without the
    /// extended layout, which had no handle at all.
    pub fn aux_block_handle(&self) -> Option<(u64, u64)> {
        self.aux_handle.map(|h| (h.offset, h.length))
    }

    /// Read (and decompress if needed) data block `i`.
    ///
    /// Under `mmap-reads`, an *uncompressed* block is returned as a
    /// zero-copy view into the mmap; compressed blocks are decompressed once and
    /// cached.  Otherwise the block is read through the block cache.
    pub(crate) fn read_data_block(&self, i: usize) -> Result<Block> {
        let h = self.index[i].handle;

        #[cfg(feature = "mmap-reads")]
        if let Some(mmap) = &self.klog_mmap {
            let start = h.offset as usize;
            let end = start + h.length as usize;
            // Verify each block's CRC exactly once per open reader (the file is
            // immutable): first toucher pays the checksum, everyone after reads
            // the already-validated bytes.
            let (word, bit) = (i / 64, 1u64 << (i % 64));
            let seen = self.verified[word].load(AtOrd::Acquire) & bit != 0;
            let parsed = if seen {
                crate::block::block_payload_for(self.profile, &mmap[start..end], false)?
            } else {
                // First touch of this block in this reader: the same point at
                // which the CRC is paid is the point at which the pages are
                // actually faulted in, so it is the mmap analogue of a cache
                // miss and the only place worth charging.
                crate::ioctrl::charge(&self.limiter, h.length);
                let p = crate::block::block_payload_for(self.profile, &mmap[start..end], true)?;
                self.verified[word].fetch_or(bit, AtOrd::AcqRel);
                p
            };
            let (alg, payload, raw_len, _total) = parsed;
            if alg == Compression::None {
                // Zero-copy: point straight at the mapped raw bytes. No cache
                // traffic at all, so neither a hit nor a miss is recorded.
                crate::perf::bump(|p| p.block_read_bytes += raw_len as u64);
                let payload_start = start + crate::block::BLOCK_HEADER;
                return Ok(Block::Mapped {
                    mmap: mmap.clone(),
                    start: payload_start,
                    len: raw_len,
                });
            }
            // Compressed: decompress once, cache the owned result — unless
            // this is a background scan, which reads through the cache but
            // never admits (`BlockCache::admits_current_thread`).
            let (cached, admit) = self.bc.lookup(self.file_id, h.offset, BlockDomain::Klog);
            if let Some(raw) = cached {
                crate::perf::bump(|p| p.block_cache_hits += 1);
                return Ok(Block::Owned(raw));
            }
            crate::perf::bump(|p| {
                p.block_misses += 1;
                p.block_read_bytes += h.length;
            });
            // No IO charge here: under an mmap these bytes were already faulted
            // in (and charged) at the first-touch branch above, and a later
            // cache miss costs a decompression, not a device read. Charging
            // again would double-count every compressed block's first read.
            let raw = crate::compress::decompress(alg, payload, raw_len)?;
            crate::perf::bump(|p| p.bytes_decompressed += raw.len() as u64);
            let arc: Arc<[u8]> = Arc::from(raw.into_boxed_slice());
            if admit {
                self.bc
                    .put(self.file_id, h.offset, BlockDomain::Klog, arc.clone());
            }
            return Ok(Block::Owned(arc));
        }

        let (cached, admit) = self.bc.lookup(self.file_id, h.offset, BlockDomain::Klog);
        if let Some(raw) = cached {
            crate::perf::bump(|p| p.block_cache_hits += 1);
            return Ok(Block::Owned(raw));
        }
        crate::perf::bump(|p| {
            p.block_misses += 1;
            p.block_read_bytes += h.length;
        });
        // Charged before the read is issued, so a job cancelled while waiting
        // never consumes the bandwidth it queued for.
        crate::ioctrl::charge(&self.limiter, h.length);
        let f = self.klog_file()?;
        let (raw, alg) = read_block_at(&*f, h.offset, h.length, self.profile)?;
        if alg != Compression::None {
            crate::perf::bump(|p| p.bytes_decompressed += raw.len() as u64);
        }
        // Normalized before it is cached, so a cache hit is already in the
        // one layout the decoders walk and the rewrite is paid once per load.
        #[cfg(feature = "waves08")]
        let raw = if self.normalizes_blocks() {
            crate::waves08::block::normalize(&raw, self.bytewise)?
        } else {
            raw
        };
        let arc: Arc<[u8]> = Arc::from(raw.into_boxed_slice());
        if admit {
            self.bc
                .put(self.file_id, h.offset, BlockDomain::Klog, arc.clone());
        }
        Ok(Block::Owned(arc))
    }

    /// Whether reading data block `i` would go to a **slow** storage backend:
    /// the table sits on a tier that reports `supports_mmap() == false` (S3,
    /// a caller's custom backend, a local tier marked `without_mmap`) and the
    /// block is not in the block cache. The batched point-read planner fans
    /// only such reads out to parallel workers; everything else keeps the
    /// sequential path, where a thread hand-off would cost more than the read.
    pub(crate) fn block_read_is_remote(&self, i: usize) -> bool {
        if self.storage.supports_mmap() {
            return false;
        }
        let off = self.index[i].handle.offset;
        !self.bc.contains(self.file_id, off, BlockDomain::Klog)
    }

    /// Like [`read_data_block`](Self::read_data_block), but for callers that
    /// consume the block within the reader's lifetime: the mmap fast path
    /// returns a borrowed slice instead of bumping the mmap's `Arc` refcount
    /// on every point read.
    pub(crate) fn read_data_block_local(&self, i: usize) -> Result<BlockRef<'_>> {
        #[cfg(feature = "mmap-reads")]
        if let Some(mmap) = &self.klog_mmap {
            let h = self.index[i].handle;
            let start = h.offset as usize;
            let end = start + h.length as usize;
            let (word, bit) = (i / 64, 1u64 << (i % 64));
            let seen = self.verified[word].load(AtOrd::Acquire) & bit != 0;
            let parsed = if seen {
                crate::block::block_payload_for(self.profile, &mmap[start..end], false)?
            } else {
                crate::ioctrl::charge(&self.limiter, h.length);
                let p = crate::block::block_payload_for(self.profile, &mmap[start..end], true)?;
                self.verified[word].fetch_or(bit, AtOrd::AcqRel);
                p
            };
            let (alg, _payload, raw_len, _total) = parsed;
            if alg == Compression::None {
                crate::perf::bump(|p| p.block_read_bytes += raw_len as u64);
                let payload_start = start + crate::block::BLOCK_HEADER;
                return Ok(BlockRef::Mapped(
                    &mmap[payload_start..payload_start + raw_len],
                ));
            }
        }
        self.read_data_block(i).map(|b| match b {
            Block::Owned(a) => BlockRef::Owned(a),
            #[cfg(feature = "mmap-reads")]
            Block::Mapped { .. } => unreachable!("uncompressed mmap handled above"),
        })
    }

    /// Whether this is a wavesdb table, whose data blocks are rewritten by
    /// `waves08::block::normalize` on load.
    #[inline]
    pub(crate) fn normalizes_blocks(&self) -> bool {
        self.entry_layout == EntryLayout::Waves08
    }

    /// Split a data block's decompressed bytes into its entries region and its
    /// restart-offset array (empty for legacy blocks without the trailer).
    pub(crate) fn split_block<'a>(&self, raw: &'a [u8]) -> Result<(&'a [u8], &'a [u8])> {
        if !self.has_restarts {
            return Ok((raw, &[]));
        }
        if raw.len() < 4 {
            return Err(corrupt());
        }
        let count = read_u32(&raw[raw.len() - 4..]) as usize;
        let trailer = count
            .checked_mul(4)
            .and_then(|t| t.checked_add(4))
            .filter(|&t| t <= raw.len())
            .ok_or_else(corrupt)?;
        let entries_end = raw.len() - trailer;
        let (entries, restarts) = (&raw[..entries_end], &raw[entries_end..raw.len() - 4]);
        if self.prefix_delta {
            // Decoder validation rule 3. A delta block is unreadable without a
            // sound anchor array — every seek and every reverse step enters
            // through one — so it is checked here, at the single point every
            // reader splits a block, rather than at each of the four entry
            // points. One `u32` per `restart_interval` entries makes this ~10
            // comparisons for a 4 KiB block at the default.
            validate_delta_restarts(entries.len(), restarts)?;
        }
        Ok((entries, restarts))
    }

    /// Number of data blocks in this table. A [`find_block`](Self::find_block)
    /// result at or above this means the key sorts past the last block.
    #[inline]
    pub fn data_block_count(&self) -> usize {
        self.index.len()
    }

    /// Whether this table's data blocks are prefix-delta encoded (2.1).
    ///
    /// Public because the property is *self-describing*: a detached, frozen or
    /// mounted table answers this from its own footer, with no manifest
    /// involved, and an operator inspecting a loose klog should be able to ask.
    pub fn is_prefix_delta(&self) -> bool {
        self.prefix_delta
    }

    /// The table's capability word (epoch 1: from its footer), which says
    /// which entry layout and aux sections a reader must implement.
    pub fn table_caps(&self) -> u64 {
        self.table_caps
    }

    /// Length of the key log in bytes, as the open measured it (or as the
    /// caller sized it).
    pub fn klog_len(&self) -> u64 {
        self.klog_len
    }

    /// Index of the first data block whose last key is `>= (user_key, seq)`.
    pub(crate) fn find_block(&self, user_key: &[u8], seq: u64) -> usize {
        crate::perf::bump(|p| p.index_seeks += 1);
        let (mut lo, mut hi) = (0, self.index.len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            let e = &self.index[mid];
            if cmp_internal(&self.cmp, &e.user_key, e.seq, user_key, seq).is_lt() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// This table's bloom hash of `user_key`, or `None` when it has no filter.
    /// Compute once and pass to [`bloom_may_contain_hash`](Self::bloom_may_contain_hash).
    #[inline]
    pub(crate) fn bloom_hash(&self, user_key: &[u8]) -> Option<u64> {
        self.bloom.as_ref().map(|b| b.hash_of(user_key))
    }

    /// Whether the bloom filter admits a key by its precomputed
    /// [`bloom_hash`](Self::bloom_hash) (`true` when there is no filter).
    #[inline]
    pub(crate) fn bloom_may_contain_hash(&self, h: Option<u64>) -> bool {
        match (&self.bloom, h) {
            (Some(b), Some(h)) => b.may_contain_hash(h),
            _ => true,
        }
    }

    /// Resolve `user_key` as of `read_seq`, including this reader's bloom
    /// check. `found` indicates a version exists in this SSTable; `deleted`
    /// indicates a tombstone or expired entry. The column-family read path
    /// hashes once across candidate tables and therefore calls
    /// [`get_unfiltered`](Self::get_unfiltered) after pre-filtering instead.
    pub fn get(&self, user_key: &[u8], read_seq: u64, now: i64) -> Result<PointResult> {
        if let Some(b) = &self.bloom {
            if !b.may_contain(user_key) {
                return Ok((None, 0, false, false, crate::format::KIND_PUT));
            }
        }
        self.get_unfiltered(user_key, read_seq, now)
    }

    /// Entry offset to start scanning from for `(user_key, read_seq)`.
    ///
    /// `pub(crate)`: the batch point-read path fetches a block once and then
    /// runs this plus [`scan_point_entry`](Self::scan_point_entry) per key
    /// against it, which is exactly the work
    /// [`get_unfiltered`](Self::get_unfiltered) does for a single key.
    pub(crate) fn restart_scan_offset(
        &self,
        raw: &[u8],
        restarts: &[u8],
        user_key: &[u8],
        read_seq: u64,
    ) -> Result<usize> {
        if restarts.len() < 8 {
            return Ok(0);
        }
        // Find the first restart entry >= target, then scan from its
        // predecessor so the target cannot lie in a skipped interval. Restart
        // anchors are self-contained in both layouts (a delta anchor has
        // `shared_len == 0`), so the search needs no key materialization at all.
        let restart_off = |i: usize| read_u32(&restarts[i * 4..]) as usize;
        let lo = restart_lower_bound(restarts.len() / 4, |i| {
            let off = restart_off(i);
            let (entry, _) = if self.prefix_delta {
                decode_delta_anchor_in(raw, off, self.grouped)?
            } else {
                decode_entry_in(raw, self.entry_layout, self.grouped, off)?
            };
            Ok(cmp_internal(
                &self.cmp,
                entry.user_key(raw),
                entry.seq,
                user_key,
                read_seq,
            )
            .is_lt())
        })?;
        Ok(if lo > 0 { restart_off(lo - 1) } else { 0 })
    }

    /// Walk a block's entries from `offset` for the newest version of
    /// `user_key` visible at `read_seq`. See
    /// [`restart_scan_offset`](Self::restart_scan_offset) for why this is
    /// `pub(crate)`.
    pub(crate) fn scan_point_entry(
        &self,
        raw: &[u8],
        offset: usize,
        user_key: &[u8],
        read_seq: u64,
        now: i64,
    ) -> Result<PointResult> {
        let mut value = Vec::new();
        let (seq, found, deleted, kind) =
            self.scan_point_entry_into(raw, offset, user_key, read_seq, now, &mut value)?;
        Ok(((found && !deleted).then_some(value), seq, found, deleted, kind))
    }

    /// [`scan_point_entry`](Self::scan_point_entry), **appending** a live
    /// value to `out` instead of returning it — the caller-buffer read
    /// (`DB::get_into`). Returns `(seq, found, deleted, kind)`; `out` is
    /// untouched unless the entry is found and live.
    pub(crate) fn scan_point_entry_into(
        &self,
        raw: &[u8],
        mut offset: usize,
        user_key: &[u8],
        read_seq: u64,
        now: i64,
        out: &mut Vec<u8>,
    ) -> Result<(u64, bool, bool, u64)> {
        // Delta blocks need a running previous key; legacy blocks borrow each
        // key straight out of the block and allocate nothing.
        let mut scratch = Vec::new();
        while offset < raw.len() {
            let (entry, next) = if self.prefix_delta {
                decode_entry_delta_in(raw, offset, &mut scratch, self.bytewise, self.grouped)?
            } else {
                decode_entry_in(raw, self.entry_layout, self.grouped, offset)?
            };
            let entry_key: &[u8] = if self.prefix_delta {
                &scratch
            } else {
                entry.user_key(raw)
            };
            if cmp_internal(&self.cmp, entry_key, entry.seq, user_key, read_seq).is_lt() {
                offset = next;
                continue;
            }
            if self.cmp.compare(entry_key, user_key) != std::cmp::Ordering::Equal {
                break;
            }
            if entry.tombstone() || (entry.ttl != 0 && entry.ttl <= now) {
                return Ok((entry.seq, true, true, u64::from(entry.kind)));
            }
            if entry.has_vlog() {
                // Exact reservation: the value's length is known, so the one
                // growth (if any) is to precisely what it needs. Fallible,
                // because the length is the entry's own claim.
                reserve_value(out, entry.val_len)?;
                self.read_separated_into(raw, &entry, out)?;
            } else {
                out.extend_from_slice(entry.inline_value(raw));
            }
            return Ok((entry.seq, true, false, u64::from(entry.kind)));
        }
        Ok((0, false, false, crate::format::KIND_PUT))
    }

    /// [`get`](Self::get) without the bloom check, for callers that have
    /// already consulted the filter (see `ColumnFamily::get`).
    pub(crate) fn get_unfiltered(
        &self,
        user_key: &[u8],
        read_seq: u64,
        now: i64,
    ) -> Result<PointResult> {
        let bi = self.find_block(user_key, read_seq);
        if bi >= self.index.len() {
            return Ok((None, 0, false, false, crate::format::KIND_PUT));
        }
        let block = self.read_data_block_local(bi)?;
        let (raw, restarts) = self.split_block(block.bytes())?;
        let offset = self.restart_scan_offset(raw, restarts, user_key, read_seq)?;
        self.scan_point_entry(raw, offset, user_key, read_seq, now)
    }

    /// [`get_unfiltered`](Self::get_unfiltered), appending a live value to
    /// `out`; see [`scan_point_entry_into`](Self::scan_point_entry_into).
    pub(crate) fn get_unfiltered_into(
        &self,
        user_key: &[u8],
        read_seq: u64,
        now: i64,
        out: &mut Vec<u8>,
    ) -> Result<(u64, bool, bool, u64)> {
        let bi = self.find_block(user_key, read_seq);
        if bi >= self.index.len() {
            return Ok((0, false, false, crate::format::KIND_PUT));
        }
        let block = self.read_data_block_local(bi)?;
        let (raw, restarts) = self.split_block(block.bytes())?;
        let offset = self.restart_scan_offset(raw, restarts, user_key, read_seq)?;
        self.scan_point_entry_into(raw, offset, user_key, read_seq, now, out)
    }

    /// The slot that can hold "the frame at `off` is verified", allocating the
    /// set on first use.
    fn vlog_verified_slot(&self, off: u64) -> &AtomicU64 {
        let table = self.vlog_verified.get_or_init(|| {
            (0..VLOG_VERIFIED_SLOTS)
                .map(|_| AtomicU64::new(VLOG_SLOT_EMPTY))
                .collect()
        });
        // Fibonacci hash: consecutive frames are strided by the value size, so
        // the low bits alone would cluster for any regular value size.
        let i =
            (off.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize & (VLOG_VERIFIED_SLOTS - 1);
        &table[i]
    }

    /// Check the frame at `off` against its stored CRC, at most once per frame
    /// per open reader.
    ///
    /// The mark is published only after a checksum *passes*, so a frame that
    /// fails is never recorded as verified and every later read re-checks it
    /// (and fails again). A racing pair of readers either both verify — the
    /// stores are identical — or one sees the other's mark; a `u64` store
    /// cannot tear, so no reader ever observes a half-written offset.
    #[inline]
    fn verify_vlog_frame(&self, off: u64, payload: &[u8], want: u32) -> Result<()> {
        let slot = self.vlog_verified_slot(off);
        if slot.load(AtOrd::Acquire) == off {
            return Ok(());
        }
        if self.profile.checksum(payload) != want {
            return Err(corrupt());
        }
        slot.store(off, AtOrd::Release);
        Ok(())
    }

    /// Whether this table's vlog frames carry a codec byte and a stored length
    /// (epoch 1, and 0.9's "v2").
    #[inline]
    fn framed_vlog(&self) -> bool {
        match self.vlog {
            VlogFrames::Epoch1 => true,
            #[cfg(feature = "legacy-onda")]
            VlogFrames::Onda09V2 => true,
            #[cfg(feature = "legacy-onda")]
            VlogFrames::Onda09V1 => false,
        }
    }

    /// Validate the epoch-1 vlog header once per open reader — against this
    /// table's footer word, which must declare every flag the header sets —
    /// and refuse a frame offset that points into it. `header` reads the
    /// file's first [`VLOG_HEADER_LEN`] bytes; it runs only until a check
    /// passes.
    #[inline]
    fn check_vlog_frame_offset(
        &self,
        off: u64,
        header: impl FnOnce() -> Result<Vec<u8>>,
    ) -> Result<()> {
        if self.vlog != VlogFrames::Epoch1 {
            return Ok(());
        }
        if off < VLOG_HEADER_LEN as u64 {
            return Err(OndaError::Corruption(format!(
                "sst: vlog offset {off} points into the vlog header"
            )));
        }
        if self.vlog_header.get().is_none() {
            let h = super::check_vlog_header(&header()?, self.table_caps)?;
            let _ = self.vlog_header.set(h);
        }
        Ok(())
    }

    /// The vlog header [`check_vlog_frame_offset`](Self::check_vlog_frame_offset)
    /// validated, reading it through the file if no read has yet.
    fn vlog_header(&self) -> Result<crate::value_file::Header> {
        if let Some(h) = self.vlog_header.get() {
            return Ok(*h);
        }
        let file = self.vlog_file()?;
        self.check_vlog_frame_offset(VLOG_HEADER_LEN as u64, || {
            let mut h = vec![0u8; VLOG_HEADER_LEN];
            file.read_exact_at(&mut h, 0)?;
            Ok(h)
        })?;
        self.vlog_header
            .get()
            .copied()
            .ok_or_else(|| OndaError::Corruption("sst: vlog header unavailable".into()))
    }

    /// The vlog's dictionary, loaded once per open reader on the first
    /// codec-7 frame: the header must announce one, its frame must lie
    /// inside the file, and its length, CRC and RFC 8878 shape must check.
    fn vlog_dictionary(&self) -> Result<Arc<crate::value_file::Dict>> {
        if let Some(d) = self.vlog_dict.get() {
            return Ok(d.clone());
        }
        let h = self.vlog_header()?;
        if !h.has_dictionary() {
            return Err(OndaError::Corruption(
                "sst: a codec-7 frame in a vlog without a dictionary".into(),
            ));
        }
        let file = self.vlog_file()?;
        crate::value_file::check_dict_frame_bounds(&h, file.size()?)?;
        let len = crate::format::vlog_header::DICT_FRAME_HDR + h.dict_len as usize;
        crate::ioctrl::charge(&self.limiter, len as u64);
        let mut frame = vec![0u8; len];
        file.read_exact_at(&mut frame, h.dict_off)?;
        let d = Arc::new(crate::value_file::load_dict(&frame, h.dict_len)?);
        let _ = self.vlog_dict.set(d.clone());
        Ok(d)
    }

    /// Decode a checksummed value-frame payload of codec id `codec` into
    /// exactly `len` bytes appended to `out`. Codec 7 is decoded with the
    /// file's dictionary and exists only in an epoch-1 vlog; every other id
    /// goes through the profile's codec table.
    fn decode_vlog_payload(
        &self,
        codec: u8,
        payload: &[u8],
        len: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        if codec == crate::format::codec::ZSTD_DICT && self.vlog == VlogFrames::Epoch1 {
            let dict = self.vlog_dictionary()?;
            reserve_value(out, len)?;
            let raw = crate::value_file::decode_with_dict(&dict, payload, len)?;
            out.extend_from_slice(&raw);
            return Ok(());
        }
        append_vlog_payload(self.profile.codec(codec)?, payload, len, out)
    }

    #[cfg(feature = "mmap-reads")]
    fn read_vlog_from_mmap(&self, off: u64, len: usize, out: &mut Vec<u8>) -> Result<bool> {
        if !self.storage.supports_mmap() {
            return Ok(false);
        }
        let mmap = self.vlog_mmap_handle()?;
        self.check_vlog_frame_offset(off, || Ok(mmap[..VLOG_HEADER_LEN.min(mmap.len())].to_vec()))?;
        let Ok(start) = usize::try_from(off) else {
            return Ok(false);
        };
        if self.framed_vlog() {
            let Some(header_end) = start.checked_add(VLOG_FRAME_HDR_LEN) else {
                return Ok(false);
            };
            let Some(header) = mmap.get(start..header_end) else {
                return Ok(false);
            };
            let want = read_u32(&header[0..4]);
            let codec = header[4];
            let payload_len = read_u32(&header[5..9]) as usize;
            if payload_len > len {
                return Err(corrupt());
            }
            let Some(payload_end) = header_end.checked_add(payload_len) else {
                return Ok(false);
            };
            let Some(payload) = mmap.get(header_end..payload_end) else {
                return Ok(false);
            };
            // The checksum before the codec byte is trusted.
            self.verify_vlog_frame(off, payload, want)?;
            self.decode_vlog_payload(codec, payload, len, out)?;
            return Ok(true);
        }
        // 0.9 "v1": `crc | raw value`, no codec byte.
        let Some(value_end) = start
            .checked_add(4)
            .and_then(|value_start| value_start.checked_add(len))
        else {
            return Ok(false);
        };
        let Some(frame) = mmap.get(start..value_end) else {
            return Ok(false);
        };
        let want = read_u32(&frame[..4]);
        let value = &frame[4..];
        self.verify_vlog_frame(off, value, want)?;
        out.extend_from_slice(value);
        Ok(true)
    }

    fn read_vlog_from_file(&self, off: u64, len: usize, out: &mut Vec<u8>) -> Result<()> {
        let file = self.vlog_file()?;
        self.check_vlog_frame_offset(off, || {
            let mut h = vec![0u8; VLOG_HEADER_LEN];
            file.read_exact_at(&mut h, 0)?;
            Ok(h)
        })?;
        if self.framed_vlog() {
            let mut header = [0u8; VLOG_FRAME_HDR_LEN];
            file.read_exact_at(&mut header, off)?;
            let want = read_u32(&header[0..4]);
            let codec = header[4];
            let payload_len = read_u32(&header[5..9]) as usize;
            // Bound allocation before a corrupt header can request up to 4 GiB.
            // Writers store compressed bytes only when shorter than the raw
            // value, so a larger payload cannot be valid.
            if payload_len > len {
                return Err(corrupt());
            }
            let mut payload = vec![0u8; payload_len];
            file.read_exact_at(&mut payload, off + VLOG_FRAME_HDR_LEN as u64)?;
            // The checksum before the codec byte is trusted.
            self.verify_vlog_frame(off, &payload, want)?;
            return self.decode_vlog_payload(codec, &payload, len, out);
        }
        // 0.9 "v1": `crc | raw value`, no codec byte.
        let mut crc = [0u8; 4];
        file.read_exact_at(&mut crc, off)?;
        let want = read_u32(&crc);
        let start = out.len();
        out.resize(start + len, 0);
        file.read_exact_at(&mut out[start..], off + 4)?;
        if let Err(error) = self.verify_vlog_frame(off, &out[start..], want) {
            out.truncate(start);
            return Err(error);
        }
        Ok(())
    }

    /// Append the `len`-byte member at `in_group` of the group frame at `off`
    /// to `out` (0.24, row V2). The vlog header must announce groups; the
    /// group header is bounded, and the member checked against it, **before**
    /// anything is decompressed; the frame's CRC is verified before its codec
    /// byte is trusted. A decompressed group is kept (the last one per thread,
    /// and in the block cache when the family caches vlog values of its size),
    /// so a scan over a group's members decompresses it once.
    fn read_grouped_into(
        &self,
        off: u64,
        in_group: u64,
        len: usize,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        if self.vlog != VlogFrames::Epoch1 {
            return Err(OndaError::Corruption(
                "sst: a grouped pointer outside an epoch-1 vlog".into(),
            ));
        }
        let file = self.vlog_file()?;
        self.check_vlog_frame_offset(off, || {
            let mut h = vec![0u8; VLOG_HEADER_LEN];
            file.read_exact_at(&mut h, 0)?;
            Ok(h)
        })?;
        if !self.vlog_header()?.has_groups() {
            return Err(OndaError::Corruption(
                "sst: a grouped pointer into a vlog without groups".into(),
            ));
        }
        let remembered = LAST_GROUP.with(|slot| {
            slot.borrow()
                .as_ref()
                .filter(|(uid, o, _)| *uid == self.uid && *o == off)
                .map(|(_, _, g)| g.clone())
        });
        let admit = self.bc.admits_current_thread();
        let group = match remembered {
            Some(g) => g,
            None => {
                let cached = if self.vlog_cache_limit > 0 {
                    if admit {
                        self.bc.get(self.file_id, off, BlockDomain::Vlog)
                    } else {
                        self.bc.peek(self.file_id, off, BlockDomain::Vlog)
                    }
                } else {
                    None
                };
                let g = match cached {
                    Some(g) => {
                        crate::perf::bump(|p| p.vlog_cache_hits += 1);
                        g
                    }
                    None => self.load_group(&*file, off, in_group, len, admit)?,
                };
                LAST_GROUP.with(|slot| *slot.borrow_mut() = Some((self.uid, off, g.clone())));
                g
            }
        };
        crate::value_file::check_member(in_group, len, group.len() as u32)?;
        let start = in_group as usize;
        out.extend_from_slice(&group[start..start + len]);
        Ok(())
    }

    /// Read, verify and decompress the group frame at `off`.
    fn load_group(
        &self,
        file: &dyn ReadHandle,
        off: u64,
        in_group: u64,
        len: usize,
        admit: bool,
    ) -> Result<Arc<[u8]>> {
        let mut hdr = [0u8; crate::format::vlog_header::GROUP_FRAME_HDR];
        file.read_exact_at(&mut hdr, off)?;
        let g = crate::value_file::decode_group_header(&hdr)?;
        // Before anything is read or decompressed: a pointer that drifted
        // onto the wrong frame is caught here.
        crate::value_file::check_member(in_group, len, g.raw_len)?;
        crate::ioctrl::charge(&self.limiter, u64::from(g.stored_len) + hdr.len() as u64);
        let mut stored = vec![0u8; g.stored_len as usize];
        file.read_exact_at(&mut stored, off + hdr.len() as u64)?;
        self.verify_vlog_frame(off, &stored, g.crc)?;
        let mut raw = Vec::new();
        self.decode_vlog_payload(g.codec, &stored, g.raw_len as usize, &mut raw)?;
        crate::perf::bump(|p| {
            p.vlog_reads += 1;
            p.vlog_read_bytes += u64::from(g.raw_len);
        });
        let group: Arc<[u8]> = Arc::from(raw.into_boxed_slice());
        if admit
            && self.vlog_cache_limit > 0
            && group.len() <= self.vlog_cache_limit
            && self.bc.enabled()
        {
            self.bc.put(self.file_id, off, BlockDomain::Vlog, group.clone());
        }
        Ok(group)
    }

    /// Append the separated value of entry `e` (decoded from `raw`) to
    /// `out`: from this table's vlog — a value frame, or a member of a group
    /// frame — or, for a wavesdb table, from the family blob file its pointer
    /// names. The one funnel every value read takes, so no caller can read a
    /// blob pointer or a group pointer as a vlog offset.
    pub(crate) fn read_separated_into(
        &self,
        raw: &[u8],
        e: &super::DecEntry,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        #[cfg(feature = "waves08")]
        if let Some(blobs) = &self.blobs {
            let (id, off, group) = crate::waves08::block::decode_pointer(raw, e.val_start)?;
            let ctx = crate::waves08::blob::ReadCtx {
                bc: &self.bc,
                value_cache_limit: self.vlog_cache_limit,
                limiter: &self.limiter,
            };
            return blobs.read_into(&ctx, id, off, group, e.val_len, out);
        }
        if let Some(at) = e.in_group(raw)? {
            reserve_value(out, e.val_len)?;
            return self.read_grouped_into(e.vlog_off, at, e.val_len, out);
        }
        self.read_vlog_into(e.vlog_off, e.val_len as u64, out)
    }

    /// Append a vlog value to `out`, verifying its CRC32-C frame prefix and
    /// decompressing v2 frames. `off` is the frame start, `length` the
    /// logical (uncompressed) value length.
    pub(crate) fn read_vlog_into(&self, off: u64, length: u64, out: &mut Vec<u8>) -> Result<()> {
        if self.normalizes_blocks() {
            // A wavesdb pointer names a shared blob file, not this table's
            // vlog; reading `off` here would return another value's bytes.
            // Every value read goes through `read_separated_into`, so this
            // is a caller that bypassed it.
            return Err(OndaError::Corruption(
                "sst: a wavesdb blob pointer read as a vlog offset".into(),
            ));
        }
        let len = usize::try_from(length).map_err(|_| corrupt())?;
        // Consult the cache *before* the mmap attempt. A v2 frame is
        // decompressed on every mmap read — `vlog_verified` memoizes only the
        // checksum — so under `mmap-reads` this lookup is the one thing that
        // can remove the decompression, not just the I/O.
        // Background scans read through the value cache too, and never admit
        // (same rule as data blocks).
        let admit = self.bc.admits_current_thread();
        if self.vlog_cache_limit > 0 {
            let cached = if admit {
                self.bc.get(self.file_id, off, BlockDomain::Vlog)
            } else {
                self.bc.peek(self.file_id, off, BlockDomain::Vlog)
            };
            if let Some(cached) = cached {
                // The domain tag makes the key unambiguous, so this can only
                // differ if the cache handed back something that was never
                // this frame. Trip loudly in debug; in release refuse the read
                // and drop the entry rather than return the wrong bytes.
                debug_assert_eq!(cached.len(), len, "vlog cache entry length");
                if cached.len() != len {
                    self.bc.remove(self.file_id, off, BlockDomain::Vlog);
                    return Err(corrupt());
                }
                out.extend_from_slice(&cached);
                crate::perf::bump(|p| p.vlog_cache_hits += 1);
                return Ok(());
            }
        }
        // Where this value's bytes start, so admission sees exactly the decode
        // and nothing the caller had already buffered.
        let start = out.len();
        // Charged before the read is issued, and at the funnel both paths pass
        // through: charging inside `read_vlog_from_file` alone would leave every
        // vlog read unpaced under `mmap-reads`, the configuration that reads the
        // most. The header is included because the frame is what leaves the
        // device, not the value.
        crate::ioctrl::charge(&self.limiter, length + VLOG_FRAME_HDR_LEN as u64);
        #[cfg(feature = "mmap-reads")]
        let served = self.read_vlog_from_mmap(off, len, out)?;
        #[cfg(not(feature = "mmap-reads"))]
        let served = false;
        if !served {
            self.read_vlog_from_file(off, len, out)?;
        }
        // One logical read per resolved value, whichever path served it —
        // counted here so the mmap fallback cannot double-count.
        crate::perf::bump(|p| {
            p.vlog_reads += 1;
            p.vlog_read_bytes += length;
        });
        // Admit only here, at the single join point of the two decode paths, so
        // both configs share one admission rule — and only after a complete
        // decode: every error above returned, so nothing cancelled, truncated
        // or CRC-failed can reach this line. An oversized value bypasses
        // without the copy `Arc::from` would cost.
        if admit && self.vlog_cache_limit > 0 && len <= self.vlog_cache_limit && self.bc.enabled()
        {
            let decoded = &out[start..];
            debug_assert_eq!(decoded.len(), len, "decoded vlog value length");
            self.bc
                .put(self.file_id, off, BlockDomain::Vlog, Arc::from(decoded));
        }
        Ok(())
    }

    /// Lazily mmap the vlog file (created only when large values exist).
    #[cfg(feature = "mmap-reads")]
    fn vlog_mmap_handle(&self) -> Result<Arc<memmap2::Mmap>> {
        let mut guard = self.vlog_mmap.lock();
        if let Some(m) = guard.as_ref() {
            return Ok(m.clone());
        }
        let f = self.vlog_file()?;
        let file = f
            .as_file()
            .expect("a tier reporting supports_mmap() must back reads with a local file");
        // SAFETY: the vlog of a finished SSTable is immutable (see `open`).
        let mmap = Arc::new(unsafe { memmap2::Mmap::map(file)? });
        let _ = mmap.advise(memmap2::Advice::WillNeed);
        *guard = Some(mmap.clone());
        Ok(mmap)
    }

    /// A bidirectional iterator over this SSTable.
    pub fn iter(self: &Arc<Self>) -> SstIterator {
        SstIterator::new(self.clone())
    }

    pub fn min_key(&self) -> &[u8] {
        &self.min_key
    }
    pub fn max_key(&self) -> &[u8] {
        &self.max_key
    }
    /// Size of this table's bloom filter in bits, or `None` if it was written
    /// without one.
    pub fn bloom_bits(&self) -> Option<u64> {
        self.bloom.as_ref().map(|b| b.bits())
    }

    pub fn num_entries(&self) -> u64 {
        self.num_entries
    }
    pub fn max_seq(&self) -> u64 {
        self.max_seq
    }
    pub fn file_id(&self) -> u64 {
        self.file_id
    }
    pub fn klog_path(&self) -> &str {
        &self.klog_path
    }
    pub fn vlog_path(&self) -> &str {
        &self.vlog_path
    }

    /// Evict this file's handles from the file cache.
    pub fn close(&self) {
        self.storage.release(&self.klog_path);
        self.storage.release(&self.vlog_path);
    }

    /// The klog descriptor: the pinned one if [`pin_files`](Self::pin_files)
    /// ran, otherwise the shared file cache's by path.
    fn klog_file(&self) -> Result<Arc<dyn crate::storage::ReadHandle>> {
        Self::pinned_or_open(&self.pinned_klog, || self.storage.open_read(&self.klog_path))
    }

    /// The vlog descriptor; see [`klog_file`](Self::klog_file).
    fn vlog_file(&self) -> Result<Arc<dyn crate::storage::ReadHandle>> {
        Self::pinned_or_open(&self.pinned_vlog, || self.storage.open_read(&self.vlog_path))
    }

    /// The pinned descriptor, or one opened by path.
    ///
    /// The pin is looked at again when the path open fails. Pinning and the
    /// unlink it protects against run on the retiring thread, `pin_files`
    /// first; a read that found no pin and was then descheduled before its
    /// open reaches the path after the unlink, and failed with `NotFound` while
    /// the pinned descriptor it should have used already existed (the
    /// intermittent `point_reads_during_multi_span_compaction` failure, about
    /// one run in fifty under load). An open that fails because the file is
    /// gone happens after the unlink, so after the pin: the second look finds
    /// it. Any other failure with no pin is the read's own error.
    fn pinned_or_open(
        pin: &OnceLock<Arc<dyn crate::storage::ReadHandle>>,
        open: impl FnOnce() -> Result<Arc<dyn crate::storage::ReadHandle>>,
    ) -> Result<Arc<dyn crate::storage::ReadHandle>> {
        if let Some(h) = pin.get() {
            return Ok(h.clone());
        }
        match open() {
            Ok(h) => Ok(h),
            Err(e) => match pin.get() {
                Some(h) => Ok(h.clone()),
                None => Err(e),
            },
        }
    }

    /// Hold this table's klog and vlog descriptors for the rest of the
    /// reader's life, so reads keep working after the paths are unlinked.
    ///
    /// Must run **before** the table's files are removed — it opens them by
    /// path. A missing vlog is not an error (most tables have none), and
    /// neither is a failed klog open: the reader then behaves as before, and
    /// the read that needs the file reports the error.
    pub(crate) fn pin_files(&self) {
        if self.pinned_klog.get().is_none() {
            if let Ok(h) = self.storage.open_read(&self.klog_path) {
                let _ = self.pinned_klog.set(h);
            }
        }
        if self.pinned_vlog.get().is_none() {
            if let Ok(h) = self.storage.open_read(&self.vlog_path) {
                let _ = self.pinned_vlog.set(h);
            }
        }
    }
}

/// Decode the block frame `buf` (exactly one frame), returning the raw bytes
/// **and the algorithm the frame was stored with** — a caller cannot otherwise
/// tell a decompression from a raw copy, and `perf::bytes_decompressed` must
/// count only the former. The frame's CRC is verified here, whichever read the
/// bytes came from. The result is always a fresh allocation: nothing decoded
/// borrows `buf`, which is what lets an open drop its tail buffer.
fn decode_block_frame(buf: &[u8], profile: FormatProfile) -> Result<(Vec<u8>, Compression)> {
    #[cfg(feature = "waves08")]
    if profile == FormatProfile::Waves08 {
        return crate::waves08::codec::read_block(buf);
    }
    let (alg, payload, raw_len, _total) = crate::block::block_payload_for(profile, buf, true)?;
    let raw = crate::compress::decompress(alg, payload, raw_len)?;
    if raw.len() != raw_len {
        return Err(OndaError::Corruption("block: raw length mismatch".into()));
    }
    Ok((raw, alg))
}

/// Read and decode the framed block at `off` (see [`decode_block_frame`]).
fn read_block_at(
    f: &dyn ReadHandle,
    off: u64,
    length: u64,
    profile: FormatProfile,
) -> Result<(Vec<u8>, Compression)> {
    let mut buf = vec![0u8; length as usize];
    f.read_exact_at(&mut buf, off)?;
    decode_block_frame(&buf, profile)
}

/// The most a table open buffers of its file: the metadata region of any
/// table a writer produces is far below it (a Bloom filter for millions of
/// keys is a few MiB). A top-up that would grow the buffer past it is not
/// made, and the blocks are read one by one instead, as with no tail at all.
const MAX_OPEN_BUFFER: u64 = 64 << 20;

/// Bytes between the open-time blocks a top-up tolerates. A writer puts them
/// back to back; a range that is mostly something else (a layout no writer
/// produces) is not worth one request, and is read block by block instead.
const TOP_UP_SLACK: u64 = 4 << 10;

/// The reads of one table open (`docs/requests/2026-12-08-table-open-in-one-read.md`).
///
/// Holds `buf`, the bytes `[buf_start, size)` of the klog: first the
/// speculative tail, then grown downwards by top-ups. An open-time block whose
/// whole frame lies inside it is decoded from it; any other is read on its
/// own, as before. With no tail (`tail == false`) the buffer is the footer and
/// nothing else is served from it, so the requests are today's, one for one.
///
/// Dropped at the end of the open: every decode copies out of it.
struct MetaIo<'a> {
    f: &'a dyn ReadHandle,
    size: u64,
    tail: bool,
    buf: Vec<u8>,
    buf_start: u64,
    /// `[start, end)` of every frame served from `buf`, and the footer.
    used: Vec<(u64, u64)>,
    lowest: u64,
    requests: u64,
    bytes: u64,
}

impl<'a> MetaIo<'a> {
    /// Issue the first read: `T = min(size, max(FOOTER_SIZE, tail_hint))`
    /// bytes from the end. `stat` is whether learning `size` cost a request.
    fn start(f: &'a dyn ReadHandle, size: u64, tail_hint: usize, stat: bool) -> Result<Self> {
        let want = (tail_hint.max(FOOTER_SIZE) as u64).min(size);
        let mut buf = vec![0u8; want as usize];
        f.read_exact_at(&mut buf, size - want)?;
        let footer = size.min(FOOTER_SIZE as u64);
        Ok(MetaIo {
            f,
            size,
            tail: tail_hint > 0,
            buf,
            buf_start: size - want,
            used: vec![(size - footer, size)],
            lowest: size - footer,
            requests: u64::from(stat) + 1,
            bytes: want,
        })
    }

    /// The last `min(size, FOOTER_SIZE)` bytes: either family's footer.
    fn footer(&self) -> &[u8] {
        let n = (self.size.min(FOOTER_SIZE as u64)) as usize;
        &self.buf[self.buf.len() - n..]
    }

    /// Whether `h`'s frame lies wholly in the buffer.
    fn holds(&self, h: BlockHandle) -> bool {
        self.tail
            && h.offset >= self.buf_start
            && h.offset
                .checked_add(h.length)
                .is_some_and(|end| end <= self.size)
    }

    /// Grow the buffer down to `lo` in one request.
    fn top_up(&mut self, lo: u64) -> Result<()> {
        let len = self.buf_start - lo;
        if len == 0 || self.size - lo > MAX_OPEN_BUFFER {
            return Ok(());
        }
        let mut more = vec![0u8; len as usize];
        self.f.read_exact_at(&mut more, lo)?;
        self.requests += 1;
        self.bytes += len;
        more.extend_from_slice(&self.buf);
        self.buf = more;
        self.buf_start = lo;
        Ok(())
    }

    /// R3/R5: fetch every block of `hs` the buffer does not hold in **one**
    /// request, `[lowest missing offset, buffer start)`. With `contiguous`, only
    /// when the blocks fill that range but for [`TOP_UP_SLACK`] bytes — the
    /// footer's own blocks, which a writer puts back to back; a B+tree level
    /// is a range of nodes the parent does not name all of, so it is bounded
    /// by [`MAX_OPEN_BUFFER`] alone.
    ///
    /// Only an optimization: a block it does not cover is read on its own by
    /// [`block`](Self::block), with the same decode and the same errors. A
    /// handle that runs past the file is never "missing" here, so the request
    /// stays inside the file and the bad handle fails where it fails today.
    fn prefetch(&mut self, hs: &[BlockHandle], contiguous: bool) -> Result<()> {
        if !self.tail {
            return Ok(());
        }
        let mut missing: Vec<(u64, u64)> = hs
            .iter()
            .filter(|h| h.length > 0 && h.offset < self.buf_start)
            .filter_map(|h| {
                let end = h.offset.checked_add(h.length)?;
                (end <= self.size).then_some((h.offset, end.min(self.buf_start)))
            })
            .collect();
        let Some(lo) = missing.iter().map(|&(s, _)| s).min() else {
            return Ok(());
        };
        if contiguous {
            let covered = union_len(&mut missing);
            if (self.buf_start - lo) - covered > TOP_UP_SLACK {
                return Ok(());
            }
        }
        self.top_up(lo)
    }

    /// Read and decode the open-time block `h`: from the buffer when it holds
    /// the whole frame, else with a read of its own.
    fn block(&mut self, h: BlockHandle, profile: FormatProfile) -> Result<(Vec<u8>, Compression)> {
        self.lowest = self.lowest.min(h.offset);
        if self.holds(h) {
            let at = (h.offset - self.buf_start) as usize;
            self.used.push((h.offset, h.offset + h.length));
            return decode_block_frame(&self.buf[at..at + h.length as usize], profile);
        }
        self.requests += 1;
        self.bytes += h.length;
        read_block_at(self.f, h.offset, h.length, profile)
    }

    /// What the open cost. Consumes the reads, and with them the buffer.
    fn finish(self) -> crate::table_open::TableOpenStats {
        let buf_start = self.buf_start;
        let mut used: Vec<(u64, u64)> = self
            .used
            .iter()
            .filter_map(|&(s, e)| {
                let s = s.max(buf_start);
                (s < e).then_some((s, e))
            })
            .collect();
        let used = union_len(&mut used);
        crate::table_open::TableOpenStats {
            requests: self.requests,
            bytes: self.bytes,
            overread_bytes: (self.buf.len() as u64).saturating_sub(used),
            metadata_region: self.size - self.lowest.min(self.size),
        }
    }
}

/// Total length of the union of the half-open ranges in `r` (sorts `r`).
fn union_len(r: &mut [(u64, u64)]) -> u64 {
    r.sort_unstable();
    let mut total = 0;
    let mut cur: Option<(u64, u64)> = None;
    for &(s, e) in r.iter() {
        match cur {
            Some((cs, ce)) if s <= ce => cur = Some((cs, ce.max(e))),
            Some((cs, ce)) => {
                total += ce - cs;
                cur = Some((s, e));
            }
            None => cur = Some((s, e)),
        }
    }
    if let Some((cs, ce)) = cur {
        total += ce - cs;
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{BlockCache, FileCache};
    use crate::comparator::default_comparator;
    use crate::config::Compression;
    use crate::sst::{Writer, WriterOptions};
    use crate::storage::LocalStorage;

    fn local() -> Arc<dyn Storage> {
        LocalStorage::new(Arc::new(FileCache::new(4)), cfg!(feature = "mmap-reads"))
    }

    /// A read that found no pin, then lost its path to a retirement that
    /// pinned first, uses the pin; with no pin the open's error stands.
    #[test]
    fn a_path_lost_after_the_pin_falls_back_to_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.vlog");
        std::fs::write(&path, b"bytes").unwrap();
        let storage = local();
        let pinned = storage.open_read(path.to_str().unwrap()).unwrap();
        let gone = || -> Result<Arc<dyn crate::storage::ReadHandle>> {
            Err(std::io::Error::from(std::io::ErrorKind::NotFound).into())
        };

        let pin = OnceLock::new();
        let got = Reader::pinned_or_open(&pin, || {
            // The retiring thread runs between the first look and the open.
            let _ = pin.set(pinned.clone());
            gone()
        })
        .expect("the pin set during the open serves the read");
        assert!(Arc::ptr_eq(&got, &pinned));

        let empty = OnceLock::new();
        assert!(Reader::pinned_or_open(&empty, gone).is_err());
    }

    fn small_reader(dir: &std::path::Path, n: usize) -> Arc<Reader> {
        let klog = dir.join("t.klog");
        let klog = klog.to_str().unwrap();
        let mut w = Writer::new(
            klog,
            WriterOptions {
                compression: Compression::None,
                compression_rules: Vec::new(),
                cmp: default_comparator(),
                enable_bloom: true,
                bloom_fpr: Some(0.01),
                klog_value_threshold: 512,
                block_size: 512,
                expected_entries: n,
                use_btree: false,
                restart_interval: 8,
                extended_entries: false,
                prefix_delta: false,
                vlog: Default::default(),
            },
        )
        .unwrap();
        for i in 0..n {
            let k = format!("key{i:06}");
            w.add(
                k.as_bytes(),
                b"value",
                (i + 1) as u64,
                0,
                crate::format::KIND_PUT,
            )
            .unwrap();
        }
        w.finish().unwrap();
        Reader::open(
            klog,
            local(),
            Arc::new(BlockCache::new(1 << 20)),
            1,
            default_comparator(),
            0,
        )
        .unwrap()
    }

    /// A B+tree node of `children`, framed and appended to `klog`: an
    /// internal node of `(offset, length)` child handles, or — `leaf` — a
    /// leaf whose entries name data blocks. The root carries an empty min key.
    fn push_btree_node(klog: &mut Vec<u8>, leaf: bool, root: bool, children: &[(u64, u64)]) -> BlockHandle {
        use crate::encoding::append_uvarint;
        let mut p = vec![u8::from(leaf)];
        if root {
            append_uvarint(&mut p, 0);
        }
        append_uvarint(&mut p, children.len() as u64);
        for &(offset, length) in children {
            append_uvarint(&mut p, 1);
            p.push(b'k');
            if leaf {
                append_uvarint(&mut p, 1); // seq
            }
            append_uvarint(&mut p, offset);
            append_uvarint(&mut p, length);
        }
        let offset = klog.len() as u64;
        let length = crate::block::write_block(klog, Compression::None, &p).unwrap() as u64;
        BlockHandle { offset, length }
    }

    /// Open a klog that is nothing but the B+tree nodes `build` appends and a
    /// footer naming the root it returns: every byte CRC-valid.
    fn open_btree_of(build: impl FnOnce(&mut Vec<u8>) -> BlockHandle) -> Result<Arc<Reader>> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.klog");
        let mut klog = Vec::new();
        let index = build(&mut klog);
        klog.extend_from_slice(&crate::sst::encode_footer(&crate::sst::FooterFields {
            index,
            bloom: None,
            num_entries: 0,
            max_seq: 0,
            btree: true,
            caps: 0,
            aux: None,
        }));
        std::fs::write(&path, klog).unwrap();
        Reader::open(
            path.to_str().unwrap(),
            local(),
            Arc::new(BlockCache::new(1 << 20)),
            1,
            default_comparator(),
            0,
        )
    }

    /// The B+tree index is the one on-disk structure read by following stored
    /// offsets from node to node, and the walk recursed as the bytes told it
    /// to: a node naming itself or an ancestor never returned, a chain of
    /// single-child nodes ran the stack out, and a lattice of shared children
    /// was walked once per path. Every node here is CRC-valid. A tree is
    /// written bottom-up, so a child lies wholly before its parent; no writer
    /// nests deeper than `MAX_BTREE_DEPTH`; and a tree's nodes are disjoint
    /// blocks, so together they are no longer than the file.
    #[test]
    fn a_btree_index_is_walked_within_structural_bounds() {
        let corrupt = |r: Result<Arc<Reader>>, what: &str| {
            let err = r.err().unwrap_or_else(|| panic!("{what}: the table opened"));
            assert_eq!(err.kind(), "corruption", "{what}: {err}");
        };
        // What a writer produces, in miniature: leaves, then their parent.
        let r = open_btree_of(|k| {
            let a = push_btree_node(k, true, false, &[]);
            let b = push_btree_node(k, true, false, &[]);
            push_btree_node(k, false, true, &[(a.offset, a.length), (b.offset, b.length)])
        })
        .expect("a bottom-up tree");
        assert!(r.index.is_empty());
        // Deep, and still a tree: single-child nodes up to the limit.
        let chain = |levels: usize| {
            move |k: &mut Vec<u8>| {
                let mut h = push_btree_node(k, true, false, &[]);
                for level in 1..levels {
                    h = push_btree_node(k, false, level + 1 == levels, &[(h.offset, h.length)]);
                }
                h
            }
        };
        open_btree_of(chain(MAX_BTREE_DEPTH)).expect("as deep as the limit");
        corrupt(open_btree_of(chain(MAX_BTREE_DEPTH + 1)), "one level past the limit");
        corrupt(open_btree_of(chain(200_000)), "a chain as deep as the file is long");

        // A node naming itself. Its handle is known before it is written:
        // a 13-byte frame header over a 7-byte payload, at offset 0.
        corrupt(
            open_btree_of(|k| {
                let h = push_btree_node(k, false, true, &[(0, 20)]);
                assert_eq!((h.offset, h.length), (0, 20), "the node names itself");
                h
            }),
            "a node that is its own child",
        );
        // Two nodes naming each other: the root at 0 (20 bytes), its child
        // after it at 20 (19 bytes: no min key).
        corrupt(
            open_btree_of(|k| {
                let root = push_btree_node(k, false, true, &[(20, 19)]);
                let child = push_btree_node(k, false, false, &[(0, 20)]);
                assert_eq!((root.offset, root.length, child.offset, child.length), (0, 20, 20, 19));
                root
            }),
            "a child naming its parent",
        );
        // No cycle, but the child lies after its parent: not written bottom-up.
        corrupt(
            open_btree_of(|k| {
                let root = push_btree_node(k, false, true, &[(20, 15)]);
                let leaf = push_btree_node(k, true, false, &[]);
                assert_eq!((leaf.offset, leaf.length), (20, 15));
                root
            }),
            "a child written after its parent",
        );
        // A lattice: forty levels of two nodes, each naming both nodes of the
        // level below. Bottom-up and shallow, and 2^41 paths from the root.
        corrupt(
            open_btree_of(|k| {
                let mut level = [push_btree_node(k, true, false, &[]), push_btree_node(k, true, false, &[])];
                for _ in 0..40 {
                    let both = [(level[0].offset, level[0].length), (level[1].offset, level[1].length)];
                    level = [push_btree_node(k, false, false, &both), push_btree_node(k, false, false, &both)];
                }
                let both = [(level[0].offset, level[0].length), (level[1].offset, level[1].length)];
                push_btree_node(k, false, true, &both)
            }),
            "children shared between parents",
        );
    }
    #[test]
    fn restart_trailer_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let r = small_reader(dir.path(), 500);
        assert!(r.has_restarts, "footer flag must be set");
        for i in 0..500 {
            let k = format!("key{i:06}");
            let (v, _, found, deleted, ..) = r.get(k.as_bytes(), u64::MAX, 0).unwrap();
            assert!(found && !deleted, "missing {k}");
            assert_eq!(v.unwrap(), b"value");
        }
        for probe in ["key00000", "key0005000", "aaa", "zzz"] {
            let (_, _, found, ..) = r.get(probe.as_bytes(), u64::MAX, 0).unwrap();
            assert!(!found, "phantom hit for {probe}");
        }
    }

    #[test]
    fn get_after_bloom_equivalent() {
        let dir = tempfile::tempdir().unwrap();
        let r = small_reader(dir.path(), 500);
        for probe in ["key000000", "key000499", "key000250", "nope", "zzz"] {
            let a = r.get(probe.as_bytes(), u64::MAX, 0).unwrap();
            let b = r.get_unfiltered(probe.as_bytes(), u64::MAX, 0).unwrap();
            assert_eq!(a, b, "get vs get_unfiltered diverge for {probe}");
        }
    }

    /// The index's entry count, each entry's block handle and a separated
    /// value's logical length all sit inside CRC-verified blocks — which
    /// proves the bytes are the ones written, not that they are sane. Each
    /// used to size an allocation as it stood: a count or a length of `2^62`
    /// panicked with "capacity overflow" instead of failing the read.
    #[test]
    fn index_and_value_lengths_never_size_an_allocation_unchecked() {
        let dir = tempfile::tempdir().unwrap();
        let mut r = small_reader(dir.path(), 50);
        let klog_len = std::fs::metadata(dir.path().join("t.klog")).unwrap().len();
        let reader = Arc::get_mut(&mut r).expect("the only handle");

        // An index of `count` entries, the first one's handle as given.
        let index = |count: u64, off: u64, length: u64| {
            let mut p = Vec::new();
            crate::encoding::append_uvarint(&mut p, 1);
            p.push(b'a'); // min key
            crate::encoding::append_uvarint(&mut p, count);
            crate::encoding::append_uvarint(&mut p, 1);
            p.push(b'k');
            crate::encoding::append_uvarint(&mut p, 9); // seq
            crate::encoding::append_uvarint(&mut p, off);
            crate::encoding::append_uvarint(&mut p, length);
            p
        };
        reader.decode_index(&index(1, 0, 16)).expect("one entry inside the file");
        for count in [2, 1 << 32, 1 << 62, u64::MAX] {
            let err = reader.decode_index(&index(count, 0, 16)).expect_err("a count the block cannot hold");
            assert_eq!(err.kind(), "corruption", "count {count}: {err}");
        }
        for (off, length) in [(0, klog_len + 1), (klog_len, 1), (1, 1 << 62), (u64::MAX, 1), (1 << 62, 1 << 62)] {
            let err = reader
                .decode_index(&index(1, off, length))
                .expect_err("a handle past the end of the file");
            assert_eq!(err.kind(), "corruption", "handle ({off}, {length}): {err}");
        }
        assert!(check_index_count(3, 9, 3).is_ok());
        assert_eq!(check_index_count(4, 9, 3).unwrap_err().kind(), "corruption");

        // A separated value: the claimed length reserves fallibly, and a
        // compressed frame is never asked to inflate to a length no buffer
        // can have.
        let mut out = b"prefix".to_vec();
        // Longer than any buffer can be: corruption. Possible in principle
        // and beyond every address space: the allocator's refusal, reported.
        for (len, class) in [
            (usize::MAX, "corruption"),
            (usize::MAX / 2 + 1, "corruption"),
            (1 << 62, "memory"),
        ] {
            let err = reserve_value(&mut out, len).expect_err("no value is this long");
            assert_eq!(err.kind(), class, "{len}: {err}");
            for codec in [Compression::Lz4, Compression::Zstd, Compression::Flate] {
                let payload = crate::compress::compress(codec, &b"abcdefgh".repeat(64)).unwrap();
                let err = append_vlog_payload(codec, &payload, len, &mut out)
                    .expect_err("a frame cannot inflate to this");
                assert_eq!(err.kind(), class, "{codec:?}, {len}: {err}");
            }
        }
        assert_eq!(out, b"prefix");
        reserve_value(&mut out, 4096).unwrap();
        assert!(out.capacity() >= 6 + 4096);
    }
    #[test]
    fn vlog_payload_append_is_atomic_on_a_length_mismatch() {
        let mut out = b"prefix".to_vec();

        append_vlog_payload(Compression::None, b"value", 5, &mut out).unwrap();
        assert_eq!(out, b"prefixvalue");

        let before = out.clone();
        assert!(append_vlog_payload(Compression::None, b"short", 7, &mut out).is_err());
        assert_eq!(out, before, "a corrupt frame must not append partial data");
    }

    /// Build a table at `path` with `opts`, filling it with prefix-heavy keys.
    fn write_table(path: &str, opts: WriterOptions, n: usize) {
        let mut w = Writer::new(path, opts).unwrap();
        for i in 0..n {
            let k = format!("tenant/alpha/cluster/{:04}/segment", i);
            w.add(
                k.as_bytes(),
                b"value",
                (i + 1) as u64,
                0,
                crate::format::KIND_PUT,
            )
            .unwrap();
        }
        w.finish().unwrap();
    }

    fn delta_opts(restart_interval: usize) -> WriterOptions {
        WriterOptions {
            compression: Compression::None,
            compression_rules: Vec::new(),
            cmp: default_comparator(),
            enable_bloom: false,
            bloom_fpr: None,
            klog_value_threshold: 1 << 20,
            block_size: 512,
            expected_entries: 128,
            use_btree: false,
            restart_interval,
            extended_entries: false,
            prefix_delta: true,
            vlog: Default::default(),
        }
    }

    /// Rewrite the 96-byte footer of the klog at `path` through `f`, then
    /// re-seal its CRC32-C unless `keep_crc` — so a test can reach the checks
    /// behind the checksum.
    fn patch_footer(path: &str, keep_crc: bool, f: impl Fn(&mut [u8])) {
        use crate::format::sst_footer::CRC;
        let mut bytes = std::fs::read(path).unwrap();
        let at = bytes.len() - FOOTER_SIZE;
        f(&mut bytes[at..]);
        if !keep_crc {
            let crc = crate::encoding::checksum(&bytes[at..at + CRC]);
            bytes[at + CRC..at + CRC + 4].copy_from_slice(&crc.to_le_bytes());
        }
        std::fs::write(path, bytes).unwrap();
    }

    fn open_at(path: &str) -> Result<Arc<Reader>> {
        Reader::open(
            path,
            local(),
            Arc::new(BlockCache::new(1 << 20)),
            9,
            default_comparator(),
            0,
        )
    }

    /// The epoch-1 footer, byte for byte, decoded by hand from the layout in
    /// `format::sst_footer` rather than through `decode_footer`.
    #[test]
    fn footer_bytes_are_the_documented_layout() {
        use crate::format::sst_footer as f;
        let dir = tempfile::tempdir().unwrap();
        let klog = dir.path().join("f.klog");
        let klog = klog.to_str().unwrap();
        write_table(klog, delta_opts(8), 64);
        let bytes = std::fs::read(klog).unwrap();
        let ft = &bytes[bytes.len() - 96..];
        let u32_at = |o: usize| u32::from_le_bytes(ft[o..o + 4].try_into().unwrap());
        let u64_at = |o: usize| u64::from_le_bytes(ft[o..o + 8].try_into().unwrap());
        assert_eq!(&ft[88..96], b"YOLOST01");
        assert_eq!(u32_at(52), 1, "format_version");
        assert_eq!(u32_at(48), 0, "no bloom, no btree");
        assert_eq!(u64_at(56), 0x09, "CAP_EXTENDED_RECORDS | CAP_PREFIX_DELTA");
        assert_eq!(u64_at(32), 64, "num_entries");
        assert_eq!(u64_at(40), 64, "max_seq");
        assert_eq!((u64_at(64), u64_at(72)), (0, 0), "no aux block");
        assert_eq!(u32_at(84), 0, "reserved");
        assert_eq!(u32_at(80), crate::encoding::checksum(&ft[..80]));
        // The index handle addresses the block right ahead of the footer.
        assert_eq!(u64_at(0) + u64_at(8), bytes.len() as u64 - 96);
        let r = open_at(klog).unwrap();
        assert_eq!(r.table_caps(), 0x09);
        assert!(r.is_prefix_delta());
        let _ = (f::SIZE, f::MAGIC);
    }

    /// Every epoch-1 footer corruption row fails closed with the right kind.
    #[test]
    fn footer_corruption_rows_fail_closed() {
        use crate::format::sst_footer::*;
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("base.klog");
        let base = base.to_str().unwrap();
        write_table(base, delta_opts(8), 64);
        let original = std::fs::read(base).unwrap();
        let klog = dir.path().join("t.klog");
        let klog = klog.to_str().unwrap();
        let case = |keep_crc: bool, f: &dyn Fn(&mut [u8])| -> String {
            std::fs::write(klog, &original).unwrap();
            patch_footer(klog, keep_crc, f);
            open_at(klog)
                .expect_err("must be refused")
                .kind()
                .to_string()
        };
        // A bit flip anywhere the CRC covers.
        for at in [0usize, 20, 33, 44, 49, 57, 70] {
            assert_eq!(case(true, &|b| b[at] ^= 0x04), "corruption", "flip at {at}");
        }
        // Magic: a foreign one is corruption; 0.9's is a named refusal.
        assert_eq!(case(true, &|b| b[MAGIC_AT] = b'X'), "corruption");
        assert_eq!(
            case(true, &|b| b[MAGIC_AT..]
                .copy_from_slice(&0x5741_5645_5353_5431u64.to_le_bytes())),
            "unsupported_format"
        );
        // Unknown format version.
        assert_eq!(case(false, &|b| b[VERSION] = 2), "unsupported_format");
        // Reserved word.
        assert_eq!(case(false, &|b| b[RESERVED] = 1), "corruption");
        // Unknown flag bit.
        assert_eq!(case(false, &|b| b[FLAGS] |= 0x04), "unsupported_format");
        // Unknown capability bit / a database-level bit / a bit without its
        // prerequisite.
        assert_eq!(case(false, &|b| b[CAPS + 1] |= 0x01), "unsupported_format");
        assert_eq!(case(false, &|b| b[CAPS] |= 0x10), "corruption");
        assert_eq!(case(false, &|b| b[CAPS] = 0x08), "corruption");
        // Declaring range fragments the aux block does not hold.
        assert_eq!(case(false, &|b| b[CAPS] |= 0x04), "corruption");
        // Bloom flag without a bloom handle.
        assert_eq!(case(false, &|b| b[FLAGS] |= 0x01), "corruption");
        // A handle past the end of the file.
        assert_eq!(case(false, &|b| b[AUX + 15] = 0x7F), "corruption");
        assert_eq!(case(false, &|b| b[INDEX + 7] = 0x7F), "corruption");
        // Truncation: shorter than a footer, and a footer cut in half.
        std::fs::write(klog, &original[..40]).unwrap();
        assert_eq!(open_at(klog).unwrap_err().kind(), "corruption");
        std::fs::write(klog, &original[..original.len() - 48]).unwrap();
        assert_eq!(open_at(klog).unwrap_err().kind(), "corruption");
    }

    /// The footer decoder is total over arbitrary bytes.
    #[test]
    fn fuzz_footer_never_panics() {
        let dir = tempfile::tempdir().unwrap();
        let klog = dir.path().join("f.klog");
        let klog = klog.to_str().unwrap();
        write_table(klog, delta_opts(8), 32);
        let bytes = std::fs::read(klog).unwrap();
        let tail = bytes[bytes.len() - FOOTER_SIZE..].to_vec();
        let mut rng = crate::util::FuzzRng::new(0xF007_E4F0_07E4_0001);
        for _ in 0..20_000 {
            let t = crate::util::fuzz_mutate(&mut rng, &tail);
            let _ = super::super::decode_footer(&t, bytes.len() as u64);
            let _ = super::super::decode_footer(&t, t.len() as u64);
        }
    }

    /// The vlog header is validated before the first frame is trusted, and a
    /// frame offset pointing into it is refused.
    #[test]
    fn vlog_header_is_checked_once_and_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let klog = dir.path().join("v.klog");
        let klog_s = klog.to_str().unwrap();
        let mut w = Writer::new(
            klog_s,
            WriterOptions {
                klog_value_threshold: 16,
                ..delta_opts(8)
            },
        )
        .unwrap();
        w.add(b"a", &[b'x'; 100], 1, 0, crate::format::KIND_PUT)
            .unwrap();
        w.finish().unwrap();
        let vlog = klog.with_extension("vlog");
        let vbytes = std::fs::read(&vlog).unwrap();
        assert_eq!(&vbytes[..8], b"YOLODBVL");
        assert_eq!(u32::from_le_bytes(vbytes[8..12].try_into().unwrap()), 1);
        assert_eq!(
            u32::from_le_bytes(vbytes[28..32].try_into().unwrap()),
            crate::encoding::checksum(&vbytes[..28])
        );
        let (v, ..) = open_at(klog_s).unwrap().get(b"a", u64::MAX, 0).unwrap();
        assert_eq!(v.unwrap(), vec![b'x'; 100]);
        for (at, kind) in [
            (0usize, "corruption"),
            (8, "unsupported_format"),
            // Flag 0x1 is known since 0.24: without footer bit 13 (and with a
            // zero dictionary offset) it is damage.
            (12, "corruption"),
            (20, "corruption"),
            (29, "corruption"),
        ] {
            let mut bad = vbytes.clone();
            bad[at] ^= 0x01;
            if at != 29 && at != 0 {
                let crc = crate::encoding::checksum(&bad[..28]);
                bad[28..32].copy_from_slice(&crc.to_le_bytes());
            }
            std::fs::write(&vlog, &bad).unwrap();
            let err = open_at(klog_s)
                .unwrap()
                .get(b"a", u64::MAX, 0)
                .expect_err("a bad vlog header must fail the read");
            assert_eq!(err.kind(), kind, "flip at {at}");
        }
    }

    /// The batch point-read planner in `column_family.rs` drives the reader's
    /// block walk itself (one block fetch for many keys) instead of calling
    /// `get_unfiltered` per key. This pins that the hand-driven sequence is
    /// equivalent to the packaged one, so the two cannot drift.
    #[test]
    fn get_unfiltered_matches_manual_block_walk() {
        const NOW: i64 = 1_000_000;
        let dir = tempfile::tempdir().unwrap();
        let klog = dir.path().join("walk.klog");
        let klog = klog.to_str().unwrap();
        let mut w = Writer::new(
            klog,
            WriterOptions {
                compression: Compression::None,
                compression_rules: Vec::new(),
                cmp: default_comparator(),
                enable_bloom: true,
                bloom_fpr: Some(0.01),
                klog_value_threshold: 512,
                block_size: 256, // several blocks, so `find_block` matters
                expected_entries: 200,
                use_btree: false,
                restart_interval: 4,
                extended_entries: false,
                prefix_delta: false,
                vlog: Default::default(),
            },
        )
        .unwrap();
        for i in 0..200u64 {
            let k = format!("key{i:04}");
            let seq = i + 1;
            match i % 4 {
                // A tombstone, an expired-TTL entry, and two live values.
                1 => w.add(k.as_bytes(), b"", seq, 0, crate::format::KIND_DELETE),
                2 => w.add(
                    k.as_bytes(),
                    b"expired",
                    seq,
                    NOW - 1,
                    crate::format::KIND_PUT,
                ),
                _ => w.add(k.as_bytes(), b"live", seq, 0, crate::format::KIND_PUT),
            }
            .unwrap();
        }
        w.finish().unwrap();
        let r = Reader::open(
            klog,
            local(),
            Arc::new(BlockCache::new(1 << 20)),
            1,
            default_comparator(),
            0,
        )
        .unwrap();

        let mut probes: Vec<String> = (0..200u64).map(|i| format!("key{i:04}")).collect();
        // Absent keys before, inside and after the table's range.
        probes.extend(["aaa".into(), "key0000x".into(), "zzz".into()]);
        for probe in &probes {
            let probe = probe.as_bytes();
            let want = r.get_unfiltered(probe, u64::MAX, NOW).unwrap();
            let bi = r.find_block(probe, u64::MAX);
            let got = if bi >= r.data_block_count() {
                (None, 0, false, false, crate::format::KIND_PUT)
            } else {
                let block = r.read_data_block_local(bi).unwrap();
                let (raw, restarts) = r.split_block(block.bytes()).unwrap();
                let off = r
                    .restart_scan_offset(raw, restarts, probe, u64::MAX)
                    .unwrap();
                r.scan_point_entry(raw, off, probe, u64::MAX, NOW).unwrap()
            };
            assert_eq!(
                got,
                want,
                "manual walk diverged for {}",
                String::from_utf8_lossy(probe)
            );
        }
    }
}
