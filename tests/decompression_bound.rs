//! A value-file frame whose CRC is valid but whose stream expands past the
//! length it claims is `Corruption`, for every codec, and is found out
//! without allocating the expansion.
//!
//! The binary installs a global allocator that records the largest single
//! allocation on each thread, so "no large allocation" is asserted, not
//! assumed. Group frames (0.24, row V2) are the route under test: up to
//! 64 MiB of stored bytes reach the codecs through them.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;

use ondadb::cache::{BlockCache, FileCache};
use ondadb::comparator::default_comparator;
use ondadb::config::Compression;
use ondadb::encoding::checksum;
use ondadb::sst::{Reader, ValueFileOptions, Writer, WriterOptions};
use ondadb::storage::LocalStorage;

struct Peak;

thread_local! {
    static PEAK: Cell<usize> = const { Cell::new(0) };
}

fn note(size: usize) {
    // `try_with`: allocations during thread-local teardown are not counted.
    let _ = PEAK.try_with(|p| p.set(p.get().max(size)));
}

unsafe impl GlobalAlloc for Peak {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Peak = Peak;

/// The largest single allocation `f` makes on this thread.
fn peak<R>(f: impl FnOnce() -> R) -> (R, usize) {
    PEAK.with(|p| p.set(0));
    let r = f();
    (r, PEAK.with(Cell::get))
}

/// What a group frame claims to hold. Larger than the members that point
/// into it, smaller than any expansion below.
const CLAIMED_RAW: u32 = 256 << 10;

/// A grouped table: keys `k00`..`k09`, 300-byte values, all in the first
/// group (codec 0) at vlog offset 32.
fn grouped_table(dir: &Path) -> std::path::PathBuf {
    let klog = dir.join("t.klog");
    let opts = WriterOptions {
        compression: Compression::None,
        compression_rules: Vec::new(),
        cmp: default_comparator(),
        enable_bloom: false,
        bloom_fpr: None,
        klog_value_threshold: 64,
        block_size: 4096,
        expected_entries: 16,
        use_btree: false,
        restart_interval: 8,
        extended_entries: false,
        prefix_delta: false,
        vlog: ValueFileOptions {
            group_bytes: 8192,
            dictionary: None,
        },
    };
    let mut w = Writer::new(klog.to_str().unwrap(), opts).unwrap();
    for i in 0..10u64 {
        w.add(
            format!("k{i:02}").as_bytes(),
            &[b'v'; 300],
            i + 1,
            0,
            ondadb::format::KIND_PUT,
        )
        .unwrap();
    }
    w.finish().unwrap();
    klog
}

/// Replace the first group frame with `codec | stored`, claiming
/// [`CLAIMED_RAW`] bytes, under a valid CRC.
fn plant(klog: &Path, codec: u8, stored: &[u8]) {
    assert!(
        stored.len() as u32 <= CLAIMED_RAW,
        "a stored length above raw_len is caught earlier"
    );
    let vlog = klog.with_extension("vlog");
    let old = std::fs::read(&vlog).unwrap();
    let mut b = old[..32].to_vec();
    b.extend_from_slice(&checksum(stored).to_le_bytes());
    b.push(codec);
    b.extend_from_slice(&(stored.len() as u32).to_le_bytes());
    b.extend_from_slice(&CLAIMED_RAW.to_le_bytes());
    b.extend_from_slice(stored);
    std::fs::write(&vlog, b).unwrap();
}

#[test]
fn an_expanding_group_is_corruption_without_a_large_allocation() {
    let zeros = |n: usize| vec![0u8; n];
    // Each stream decodes to far more than CLAIMED_RAW.
    let bombs: Vec<(&str, u8, Vec<u8>)> = vec![
        (
            "deflate",
            5,
            ondadb::compress::compress(Compression::Flate, &zeros(64 << 20)).unwrap(),
        ),
        (
            "zstd",
            3,
            ondadb::compress::compress(Compression::Zstd, &zeros(64 << 20)).unwrap(),
        ),
        (
            "lz4",
            6,
            ondadb::compress::compress(Compression::Lz4, &zeros(16 << 20)).unwrap(),
        ),
        // Snappy declares its length up front: 4 MiB here.
        (
            "snappy",
            1,
            ondadb::compress::compress(Compression::Snappy, &zeros(4 << 20)).unwrap(),
        ),
    ];
    for (name, codec, stored) in bombs {
        let dir = tempfile::tempdir().unwrap();
        let klog = grouped_table(dir.path());
        plant(&klog, codec, &stored);
        drop(stored);
        let r = Reader::open(
            klog.to_str().unwrap(),
            LocalStorage::new(Arc::new(FileCache::new(4)), cfg!(feature = "mmap-reads")),
            Arc::new(BlockCache::new(0)),
            1,
            default_comparator(),
            0,
        )
        .unwrap();
        let (res, biggest) = peak(|| r.get(b"k03", u64::MAX, 0));
        let e = res.expect_err(name);
        assert_eq!(e.kind(), "corruption", "{name}: {e}");
        assert!(
            biggest <= 2 * CLAIMED_RAW as usize,
            "{name}: a {biggest}-byte allocation for a {CLAIMED_RAW}-byte claim"
        );
    }
}

/// The same bound on the plain codec entry point, which klog blocks and
/// ungrouped value frames reach too.
#[test]
fn decompress_is_bounded_by_raw_len_for_every_codec() {
    let big = vec![7u8; 4 << 20];
    for alg in [
        Compression::Snappy,
        Compression::Lz4,
        Compression::Zstd,
        Compression::Flate,
    ] {
        let stored = ondadb::compress::compress(alg, &big).unwrap();
        let (res, biggest) = peak(|| ondadb::compress::decompress(alg, &stored, 1000));
        assert_eq!(
            res.map(|v| v.len()).unwrap_err().kind(),
            "corruption",
            "{alg:?}"
        );
        assert!(
            biggest < 64 << 10,
            "{alg:?}: a {biggest}-byte allocation for a 1000-byte claim"
        );
        // And the exact length still decodes.
        assert_eq!(
            ondadb::compress::decompress(alg, &stored, big.len()).unwrap(),
            big
        );
    }
}
