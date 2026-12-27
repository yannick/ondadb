//! Opening a table in one read (`docs/requests/2026-12-08-table-open-in-one-read.md`).
//!
//! Every test opens tables through a recording [`Storage`] that logs each read
//! `(offset, length)` and, separately, each size request (a stat or `HEAD`).
//! The test names are shared with wavesdb's implementation of the same request.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use ondadb::cache::{BlockCache, FileCache};
use ondadb::comparator::{default_comparator, ComparatorRef};
use ondadb::config::Compression;
use ondadb::format::FormatProfile;
use ondadb::range_tombstone::Fragment;
use ondadb::sst::{Reader, Writer, WriterOptions};
use ondadb::storage::{CreateOutcome, ObjectInfo, ReadHandle, StorageWriter};
use ondadb::table_open::{TableOpenHint, TableOpenOptions, DEFAULT_TABLE_OPEN_TAIL_BYTES};
use ondadb::{LocalStorage, OndaError, Storage};

const FOOTER: u64 = 96;

// ---- the recording storage -------------------------------------------------

#[derive(Debug, Default)]
struct Log {
    reads: Mutex<Vec<(String, u64, u64)>>,
    sizes: Mutex<Vec<String>>,
}

impl Log {
    fn take(&self) -> (Vec<(String, u64, u64)>, Vec<String>) {
        (
            std::mem::take(&mut *self.reads.lock().unwrap()),
            std::mem::take(&mut *self.sizes.lock().unwrap()),
        )
    }
}

/// A local directory standing in for an object store, logging every request.
#[derive(Debug)]
struct Rec {
    inner: Arc<LocalStorage>,
    log: Arc<Log>,
    object_store: bool,
}

impl Rec {
    fn new(object_store: bool) -> Arc<Rec> {
        Arc::new(Rec {
            inner: LocalStorage::new(Arc::new(FileCache::new(64)), false),
            log: Arc::default(),
            object_store,
        })
    }

    fn handle(&self, path: &str, known: Option<u64>) -> ondadb::Result<Arc<dyn ReadHandle>> {
        Ok(Arc::new(RecHandle {
            inner: self.inner.open_read(path)?,
            path: path.to_string(),
            log: self.log.clone(),
            known,
        }))
    }
}

struct RecHandle {
    inner: Arc<dyn ReadHandle>,
    path: String,
    log: Arc<Log>,
    known: Option<u64>,
}

impl ReadHandle for RecHandle {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> ondadb::Result<()> {
        self.log
            .reads
            .lock()
            .unwrap()
            .push((self.path.clone(), offset, buf.len() as u64));
        self.inner.read_exact_at(buf, offset)
    }
    fn size(&self) -> ondadb::Result<u64> {
        if let Some(n) = self.known {
            return Ok(n);
        }
        self.log.sizes.lock().unwrap().push(self.path.clone());
        self.inner.size()
    }
    fn knows_size(&self) -> bool {
        self.known.is_some()
    }
}

impl Storage for Rec {
    fn open_read(&self, path: &str) -> ondadb::Result<Arc<dyn ReadHandle>> {
        self.handle(path, None)
    }
    fn open_read_sized(&self, path: &str, len: u64) -> ondadb::Result<Arc<dyn ReadHandle>> {
        self.handle(path, Some(len))
    }
    fn create(&self, path: &str) -> ondadb::Result<Box<dyn StorageWriter>> {
        self.inner.create(path)
    }
    fn ensure_dir(&self, dir: &str) -> ondadb::Result<()> {
        self.inner.ensure_dir(dir)
    }
    fn delete(&self, path: &str) -> ondadb::Result<()> {
        self.inner.delete(path)
    }
    fn rename(&self, from: &str, to: &str) -> ondadb::Result<()> {
        self.inner.rename(from, to)
    }
    fn list(&self, dir: &str) -> ondadb::Result<Vec<String>> {
        self.inner.list(dir)
    }
    fn supports_mmap(&self) -> bool {
        false
    }
    fn release(&self, path: &str) {
        self.inner.release(path)
    }
    fn put_object(&self, path: &str, data: &[u8]) -> ondadb::Result<ObjectInfo> {
        self.inner.put_object(path, data)
    }
    fn create_if_absent(&self, path: &str, data: &[u8]) -> ondadb::Result<CreateOutcome> {
        self.inner.create_if_absent(path, data)
    }
    fn is_object_store(&self) -> bool {
        self.object_store
    }
}

// ---- tables ------------------------------------------------------------------

#[derive(Clone)]
struct Shape {
    btree: bool,
    bloom: bool,
    fragments: bool,
    prefix_delta: bool,
    compression: Compression,
    block_size: usize,
    n: usize,
}

impl Shape {
    fn flat(n: usize) -> Shape {
        Shape {
            btree: false,
            bloom: false,
            fragments: false,
            prefix_delta: false,
            compression: Compression::None,
            block_size: 64,
            n,
        }
    }
}

fn key(i: usize) -> Vec<u8> {
    format!("tenant/{:03}/key/{i:07}", i % 7).into_bytes()
}

/// Write a table of `shape` at `path`, returning its size.
fn write(path: &Path, shape: &Shape) -> u64 {
    let opts = WriterOptions {
        compression: shape.compression,
        compression_rules: Vec::new(),
        cmp: default_comparator(),
        enable_bloom: shape.bloom,
        bloom_fpr: shape.bloom.then_some(0.01),
        klog_value_threshold: 64,
        block_size: shape.block_size,
        expected_entries: shape.n,
        use_btree: shape.btree,
        restart_interval: 4,
        extended_entries: shape.fragments || shape.prefix_delta,
        prefix_delta: shape.prefix_delta,
        vlog: Default::default(),
    };
    let mut w = Writer::new(path.to_str().unwrap(), opts).unwrap();
    if shape.fragments {
        w.set_range_fragments(vec![
            Fragment {
                start: b"tenant/001/".to_vec(),
                end: b"tenant/001/key/0000500".to_vec(),
                seqs: vec![9_000_000, 3],
            },
            Fragment {
                start: b"tenant/004/key/1".to_vec(),
                end: b"tenant/005/".to_vec(),
                seqs: vec![9_000_001],
            },
        ]);
    }
    let mut keys: Vec<Vec<u8>> = (0..shape.n).map(key).collect();
    keys.sort();
    for (i, k) in keys.iter().enumerate() {
        // Every tenth value is long enough to go to the vlog.
        let v = if i % 10 == 0 {
            vec![b'v'; 200]
        } else {
            format!("value-{i}").into_bytes()
        };
        w.add(k, &v, (i + 1) as u64, 0, ondadb::format::KIND_PUT)
            .unwrap();
    }
    w.finish().unwrap().klog_size
}

fn open_profiled(
    path: &Path,
    storage: Arc<dyn Storage>,
    cmp: ComparatorRef,
    profile: FormatProfile,
    open: &TableOpenOptions,
) -> ondadb::Result<Arc<Reader>> {
    Reader::open_with_options(
        path.to_str().unwrap(),
        storage,
        Arc::new(BlockCache::new(1 << 20)),
        1,
        cmp,
        0,
        None,
        profile,
        open,
    )
}

fn open(
    path: &Path,
    storage: Arc<dyn Storage>,
    open: &TableOpenOptions,
) -> ondadb::Result<Arc<Reader>> {
    open_profiled(
        path,
        storage,
        default_comparator(),
        FormatProfile::Epoch1,
        open,
    )
}

fn sized(size: u64, tail: usize) -> TableOpenOptions {
    TableOpenOptions {
        size: Some(size),
        tail_bytes: tail,
        ..Default::default()
    }
}

/// The footer's handles `(index, bloom, aux)` as `(offset, length)`, read by
/// hand from the file (`docs/formats.md` § SSTable footer).
fn footer_handles(path: &Path) -> [(u64, u64); 3] {
    let b = std::fs::read(path).unwrap();
    let f = &b[b.len() - FOOTER as usize..];
    let h = |at: usize| {
        (
            u64::from_le_bytes(f[at..at + 8].try_into().unwrap()),
            u64::from_le_bytes(f[at + 8..at + 16].try_into().unwrap()),
        )
    };
    [h(0), h(16), h(64)]
}

/// The lowest offset of a footer-named block.
fn lowest_named(path: &Path) -> u64 {
    footer_handles(path)
        .iter()
        .filter(|h| h.1 > 0)
        .map(|h| h.0)
        .min()
        .unwrap()
}

/// Everything an open decodes, and everything a reader then answers.
#[derive(Debug, PartialEq)]
struct State {
    min_key: Vec<u8>,
    max_key: Vec<u8>,
    num_entries: u64,
    max_seq: u64,
    bloom_bits: Option<u64>,
    fragments: Vec<Fragment>,
    caps: u64,
    aux: Option<(u64, u64)>,
    blocks: usize,
    resident: (usize, usize, usize),
    scan: Vec<(Vec<u8>, u64, u64, String)>,
    gets: Vec<String>,
}

fn state(r: &Arc<Reader>) -> State {
    let mut scan = Vec::new();
    let mut it = r.iter();
    it.seek_to_first();
    while it.valid() {
        scan.push((
            it.user_key().to_vec(),
            it.seq(),
            it.kind(),
            format!("{:?}", it.value()),
        ));
        it.next();
    }
    let gets = scan
        .iter()
        .map(|(k, ..)| format!("{:?}", r.get(k, u64::MAX, 0)))
        .chain(std::iter::once(format!(
            "{:?}",
            r.get(b"absent-key", u64::MAX, 0)
        )))
        .collect();
    State {
        min_key: r.min_key().to_vec(),
        max_key: r.max_key().to_vec(),
        num_entries: r.num_entries(),
        max_seq: r.max_seq(),
        bloom_bits: r.bloom_bits(),
        fragments: r.range_fragments().to_vec(),
        caps: r.table_caps(),
        aux: r.aux_block_handle(),
        blocks: r.data_block_count(),
        resident: r.resident_breakdown(),
        scan,
        gets,
    }
}

/// Only the reads of `path`, as `(offset, length)`.
fn reads_of(log: &[(String, u64, u64)], path: &Path) -> Vec<(u64, u64)> {
    let p = path.to_str().unwrap();
    log.iter()
        .filter(|(q, ..)| q == p)
        .map(|&(_, o, l)| (o, l))
        .collect()
}

// ---- the request's tests -----------------------------------------------------

#[test]
fn flat_index_inside_hint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("1.klog");
    let size = write(
        &path,
        &Shape {
            bloom: true,
            ..Shape::flat(300)
        },
    );
    assert!(
        size > DEFAULT_TABLE_OPEN_TAIL_BYTES as u64,
        "the tail must not be the whole file"
    );
    let rec = Rec::new(true);
    let r = open(
        &path,
        rec.clone(),
        &sized(size, DEFAULT_TABLE_OPEN_TAIL_BYTES),
    )
    .unwrap();
    let (reads, sizes) = rec.log.take();
    let t = DEFAULT_TABLE_OPEN_TAIL_BYTES as u64;
    assert_eq!(
        reads_of(&reads, &path),
        vec![(size - t, t)],
        "one request: the tail"
    );
    assert!(sizes.is_empty(), "a sized open asks for no size: {sizes:?}");
    let s = r.open_stats();
    assert_eq!((s.requests, s.bytes), (1, t));
    assert_eq!(s.overread_bytes, t - (size - lowest_named(&path)));
}

#[test]
fn flat_index_larger_than_hint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("1.klog");
    let size = write(&path, &Shape::flat(2000));
    let [index, ..] = footer_handles(&path);
    let hint = 512u64;
    assert!(index.1 > hint, "the index must not fit the hint");
    let rec = Rec::new(true);
    let r = open(&path, rec.clone(), &sized(size, hint as usize)).unwrap();
    let (reads, sizes) = rec.log.take();
    let tail_start = size - hint;
    assert_eq!(
        reads_of(&reads, &path),
        vec![(tail_start, hint), (index.0, tail_start - index.0)],
        "the tail, then exactly [lowest missing offset, tail start)"
    );
    assert!(sizes.is_empty());
    assert_eq!(r.open_stats().requests, 2);
    assert_eq!(
        r.open_stats().overread_bytes,
        0,
        "the index and footer fill the buffer"
    );
}

#[test]
fn all_blocks_outside_hint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("1.klog");
    let shape = Shape {
        bloom: true,
        fragments: true,
        ..Shape::flat(2000)
    };
    let size = write(&path, &shape);
    let [index, bloom, aux] = footer_handles(&path);
    assert!(bloom.1 > 0 && aux.1 > 0);
    // None of Bloom, index and aux lies wholly inside the tail.
    let hint = 100u64;
    for h in [index, bloom, aux] {
        assert!(h.0 < size - hint, "{h:?} must not fit the hint");
    }
    let rec = Rec::new(true);
    let r = open(&path, rec.clone(), &sized(size, hint as usize)).unwrap();
    let (reads, _) = rec.log.take();
    let lo = index.0.min(bloom.0).min(aux.0);
    assert_eq!(
        reads_of(&reads, &path),
        vec![(size - hint, hint), (lo, size - hint - lo)],
        "Bloom, index and aux in one further request"
    );
    let control = open(&path, Rec::new(true), &sized(size, 0)).unwrap();
    assert_eq!(
        control.open_stats().requests,
        4,
        "hint 0: footer, aux, Bloom, index"
    );
    assert_eq!(state(&r), state(&control));
}

#[test]
fn btree_depth() {
    // (entries, levels): one-entry blocks under a 256-way fan-out give a root
    // over leaves, and a root over internal nodes over leaves.
    for (n, depth) in [(2_000usize, 2u64), (70_000, 3)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1.klog");
        let shape = Shape {
            btree: true,
            block_size: 1,
            ..Shape::flat(n)
        };
        let size = write(&path, &shape);
        let control = open(&path, Rec::new(true), &sized(size, 0)).unwrap();
        assert_eq!(control.data_block_count(), n, "one entry per block");
        let control_requests = control.open_stats().requests;
        assert!(control_requests > 1 + depth, "hint 0 walks node by node");

        let rec = Rec::new(true);
        let r = open(&path, rec.clone(), &sized(size, 100)).unwrap();
        let (reads, _) = rec.log.take();
        let reads = reads_of(&reads, &path);
        assert!(
            reads.len() as u64 <= 1 + depth,
            "depth {depth}: {} requests: {reads:?}",
            reads.len()
        );
        // One per level: each top-up ends where the buffer began, and they
        // never overlap.
        for w in reads.windows(2) {
            assert_eq!(w[1].0 + w[1].1, w[0].0, "{reads:?}");
        }
        assert_eq!(r.open_stats().requests, reads.len() as u64);
        assert_eq!(state(&r), state(&control), "depth {depth}");
    }
}

#[test]
fn hint_larger_than_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("1.klog");
    let size = write(
        &path,
        &Shape {
            bloom: true,
            fragments: true,
            ..Shape::flat(50)
        },
    );
    let rec = Rec::new(true);
    let r = open(&path, rec.clone(), &sized(size, 1 << 20)).unwrap();
    let (reads, sizes) = rec.log.take();
    assert_eq!(
        reads_of(&reads, &path),
        vec![(0, size)],
        "one request for the whole file"
    );
    assert!(sizes.is_empty());
    assert_eq!(r.open_stats().bytes, size);
    let control = open(&path, Rec::new(true), &sized(size, 0)).unwrap();
    assert_eq!(state(&r), state(&control));
}

#[test]
fn learned_hint() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("1.klog");
    let b = dir.path().join("2.klog");
    let shape = Shape {
        bloom: true,
        ..Shape::flat(2000)
    };
    let (size_a, size_b) = (write(&a, &shape), write(&b, &shape));
    let hint = Arc::new(TableOpenHint::new());
    let rec = Rec::new(true);
    let opts = |size| TableOpenOptions {
        size: Some(size),
        tail_bytes: 512,
        hint: Some(hint.clone()),
        counters: None,
    };
    let first = open(&a, rec.clone(), &opts(size_a)).unwrap();
    assert_eq!(
        first.open_stats().requests,
        2,
        "the first table of a family"
    );
    let second = open(&b, rec.clone(), &opts(size_b)).unwrap();
    assert_eq!(
        second.open_stats().requests,
        1,
        "the second opens in one read"
    );
    let (reads, _) = rec.log.take();
    assert_eq!(reads_of(&reads, &b).len(), 1);
    // The learned hint never turns the tail read on.
    let off = open(
        &b,
        rec.clone(),
        &TableOpenOptions {
            tail_bytes: 0,
            ..opts(size_b)
        },
    )
    .unwrap();
    assert!(off.open_stats().requests > 1);
}

/// The error an open of `path` fails with, at `tail` bytes.
fn open_err(path: &Path, size: Option<u64>, tail: usize) -> OndaError {
    let o = TableOpenOptions {
        size,
        tail_bytes: tail,
        ..Default::default()
    };
    open(path, Rec::new(true), &o).expect_err("the open must fail")
}

fn assert_same_class(path: &Path, size: Option<u64>, what: &str) {
    let today = open_err(path, size, 0);
    for tail in [100, 4096, DEFAULT_TABLE_OPEN_TAIL_BYTES, 1 << 20] {
        let e = open_err(path, size, tail);
        assert_eq!(
            std::mem::discriminant(&e),
            std::mem::discriminant(&today),
            "{what}, tail {tail}: {e:?} where hint 0 gave {today:?}"
        );
    }
}

/// Rewrite the footer of `path` with `f`, then reseal its CRC.
fn patch_footer(path: &Path, f: impl Fn(&mut [u8])) {
    let mut b = std::fs::read(path).unwrap();
    let n = b.len();
    let footer = &mut b[n - FOOTER as usize..];
    f(footer);
    let crc = ondadb::encoding::checksum(&footer[..80]);
    footer[80..84].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(path, b).unwrap();
}

#[test]
fn corruption_rows() {
    let dir = tempfile::tempdir().unwrap();
    let shape = Shape {
        bloom: true,
        fragments: true,
        ..Shape::flat(300)
    };
    let fresh = |name: &str| {
        let p = dir.path().join(name);
        let size = write(&p, &shape);
        (p, size)
    };

    // A truncated tail: opened by stat, and opened with the catalog's size.
    let (p, size) = fresh("1.klog");
    let f = std::fs::OpenOptions::new().write(true).open(&p).unwrap();
    f.set_len(size - 40).unwrap();
    assert_same_class(&p, None, "truncated, stat");
    assert_same_class(&p, Some(size), "truncated, sized");
    assert!(matches!(open_err(&p, None, 0), OndaError::Corruption(_)));

    // A footer handle that points outside the file.
    let (p, size) = fresh("2.klog");
    patch_footer(&p, |f| f[0..8].copy_from_slice(&(size * 2).to_le_bytes()));
    assert_same_class(&p, Some(size), "handle outside the file");
    assert!(matches!(
        open_err(&p, Some(size), 0),
        OndaError::Corruption(_)
    ));

    // A handle that overlaps the footer.
    let (p, size) = fresh("3.klog");
    patch_footer(&p, |f| {
        f[0..8].copy_from_slice(&(size - FOOTER - 10).to_le_bytes());
        f[8..16].copy_from_slice(&20u64.to_le_bytes());
    });
    assert_same_class(&p, Some(size), "handle overlapping the footer");

    // A flipped byte inside each open-time block, all inside the tail buffer.
    for (which, name) in [(0usize, "index"), (1, "bloom"), (2, "aux")] {
        let (p, size) = fresh(&format!("flip-{name}.klog"));
        let h = footer_handles(&p)[which];
        assert!(size - h.0 <= DEFAULT_TABLE_OPEN_TAIL_BYTES as u64);
        let mut b = std::fs::read(&p).unwrap();
        b[(h.0 + h.1 - 1) as usize] ^= 0x40;
        std::fs::write(&p, b).unwrap();
        assert_same_class(&p, Some(size), &format!("flipped byte in the {name}"));
        assert!(matches!(
            open_err(&p, Some(size), 0),
            OndaError::Corruption(_)
        ));
    }
}

#[test]
fn hint_zero_is_today() {
    for shape in [
        Shape::flat(300),
        Shape {
            bloom: true,
            fragments: true,
            ..Shape::flat(2000)
        },
        Shape {
            btree: true,
            block_size: 1,
            ..Shape::flat(2000)
        },
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1.klog");
        let size = write(&path, &shape);

        // Today's open: `Reader::open`, no size, no tail.
        let rec = Rec::new(true);
        let before = Reader::open(
            path.to_str().unwrap(),
            rec.clone(),
            Arc::new(BlockCache::new(1 << 20)),
            1,
            default_comparator(),
            0,
        )
        .unwrap();
        let (today, today_sizes) = rec.log.take();
        assert_eq!(today_sizes.len(), 1, "today's open stats the file");
        assert_eq!(before.open_stats().requests, today.len() as u64 + 1);

        // Hint 0, unsized: the same requests, size request included.
        let r = open(&path, rec.clone(), &TableOpenOptions::default()).unwrap();
        let (reads, sizes) = rec.log.take();
        assert_eq!(reads, today, "request for request");
        assert_eq!(sizes, today_sizes);
        assert_eq!(state(&r), state(&before));
        rec.log.take();

        // Hint 0, sized: the same reads, and no size request.
        let r = open(&path, rec.clone(), &sized(size, 0)).unwrap();
        let (reads, sizes) = rec.log.take();
        assert_eq!(reads, today);
        assert!(sizes.is_empty());
        assert_eq!(r.open_stats().requests, today.len() as u64);
        assert_eq!(r.open_stats().overread_bytes, 0);
    }
}

/// Every epoch-1 table of the frozen corpora: `(klog, comparator, profile)`.
fn fixture_tables() -> Vec<(PathBuf, ComparatorRef, FormatProfile)> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    #[cfg_attr(not(feature = "waves08"), allow(unused_mut))]
    let mut out: Vec<_> = ["base.klog", "delta.klog", "ranges.klog"]
        .iter()
        .map(|n| {
            (
                root.join("epoch1").join(n),
                default_comparator(),
                FormatProfile::Epoch1,
            )
        })
        .collect();
    #[cfg(feature = "waves08")]
    {
        let mut fixtures: Vec<_> = std::fs::read_dir(root.join("wavesdb-epoch1"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.is_dir())
            .collect();
        fixtures.sort();
        for fixture in fixtures {
            let dir = fixture.join("db");
            let catalog = ondadb::waves08::recover_catalog(&dir).unwrap();
            for cf in &catalog.cfs {
                let cfg = ondadb::waves08::config::decode(&cf.config).unwrap();
                let cmp = ondadb::comparator::comparator_by_name(&cfg.comparator_name)
                    .unwrap_or_else(|| panic!("comparator {:?}", cfg.comparator_name));
                for t in &cf.tables {
                    let klog = dir
                        .join(FormatProfile::Waves08.cf_dir_name(&cf.name))
                        .join(format!("{}.klog", t.meta.id));
                    out.push((klog, cmp.clone(), FormatProfile::Waves08));
                }
            }
        }
    }
    out
}

#[test]
fn cross_engine() {
    let mut tables = 0;
    let mut wavesdb = 0;
    for (path, cmp, profile) in fixture_tables() {
        let size = std::fs::metadata(&path).unwrap().len();
        let what = path.display().to_string();
        let off = open_profiled(&path, Rec::new(true), cmp.clone(), profile, &sized(size, 0))
            .unwrap_or_else(|e| panic!("{what}: {e}"));
        let control = state(&off);
        let region = off.open_stats().metadata_region;
        for tail in [100usize, 4096, DEFAULT_TABLE_OPEN_TAIL_BYTES, 1 << 20] {
            let rec = Rec::new(true);
            let r = open_profiled(&path, rec.clone(), cmp.clone(), profile, &sized(size, tail))
                .unwrap_or_else(|e| panic!("{what}, tail {tail}: {e}"));
            let (reads, sizes) = rec.log.take();
            assert_eq!(state(&r), control, "{what}, tail {tail}");
            assert!(sizes.is_empty(), "{what}");
            // The contiguous-tail rule: a hint covering the metadata region
            // opens in one request, and a shorter one in at most two (these
            // tables carry flat indexes).
            let want = if region <= tail.max(96) as u64 { 1 } else { 2 };
            assert_eq!(
                reads_of(&reads, &path).len(),
                want,
                "{what}, tail {tail}, region {region}: {reads:?}"
            );
            assert_eq!(r.open_stats().metadata_region, region, "{what}");
        }
        tables += 1;
        if profile != FormatProfile::Epoch1 {
            wavesdb += 1;
        }
    }
    assert!(tables >= 3);
    if cfg!(feature = "waves08") {
        assert!(wavesdb > 10, "every wavesdb fixture table: {wavesdb}");
    }
}

#[test]
fn decoded_state_is_the_same_for_every_writer_config() {
    let dir = tempfile::tempdir().unwrap();
    let mut i = 0;
    let mut by_requests: BTreeMap<u64, usize> = BTreeMap::new();
    for btree in [false, true] {
        for bloom in [false, true] {
            for fragments in [false, true] {
                for prefix_delta in [false, true] {
                    for compression in [
                        Compression::None,
                        Compression::Snappy,
                        Compression::Lz4,
                        Compression::Zstd,
                        Compression::Flate,
                    ] {
                        i += 1;
                        let shape = Shape {
                            btree,
                            bloom,
                            fragments,
                            prefix_delta,
                            compression,
                            block_size: 128,
                            n: 1500,
                        };
                        let path = dir.path().join(format!("{i}.klog"));
                        let size = write(&path, &shape);
                        let control = state(&open(&path, Rec::new(true), &sized(size, 0)).unwrap());
                        for tail in [100usize, 1024, DEFAULT_TABLE_OPEN_TAIL_BYTES, 1 << 20] {
                            let r = open(&path, Rec::new(true), &sized(size, tail)).unwrap();
                            assert_eq!(
                                state(&r),
                                control,
                                "btree {btree} bloom {bloom} fragments {fragments} \
                                 delta {prefix_delta} {compression:?} tail {tail}"
                            );
                            *by_requests.entry(r.open_stats().requests).or_default() += 1;
                        }
                    }
                }
            }
        }
    }
    // A flat index never needs more than two; a two-level tree three.
    assert!(by_requests.keys().all(|&n| n <= 3), "{by_requests:?}");
}

/// The engine: tables of a database on an object store open sized and in one
/// request, and the counters say so.
#[test]
fn engine_opens_store_tables_in_one_request() {
    use ondadb::checkpoint::{open_remote_checkpoint, ObjectCheckpointOptions};
    use ondadb::{ColumnFamilyConfig, Options, DB};
    use std::time::Duration;

    let src = tempfile::tempdir().unwrap();
    let bucket = tempfile::tempdir().unwrap();
    let local = tempfile::tempdir().unwrap();
    let prefix = bucket.path().join("ckpt").to_str().unwrap().to_string();
    let store = Rec::new(true);

    let db = DB::open(Options::new(src.path().to_str().unwrap())).unwrap();
    let cf = db
        .create_column_family("default", ColumnFamilyConfig::default())
        .unwrap();
    for batch in 0..3u32 {
        for i in 0..200u32 {
            let k = format!("k{batch}-{i:05}");
            db.put(
                &cf,
                k.as_bytes(),
                format!("v{i}").as_bytes(),
                Duration::ZERO,
            )
            .unwrap();
        }
        db.flush_memtable(&cf).unwrap();
    }
    db.checkpoint_to_object_store(store.as_ref(), &prefix, &ObjectCheckpointOptions::default())
        .unwrap();
    db.close().unwrap();

    for tail in [DEFAULT_TABLE_OPEN_TAIL_BYTES, 0] {
        let mut o = Options::new(local.path().join(format!("m{tail}")).to_str().unwrap());
        o.read_only = true;
        o.table_open_tail_bytes = tail;
        store.log.take();
        let remote = open_remote_checkpoint(store.clone(), &prefix, o).unwrap();
        let cf = remote.get_column_family("default").unwrap();
        store.log.take();
        let scope = ondadb::perf::enter();
        for batch in 0..3u32 {
            assert_eq!(
                remote
                    .get(&cf, format!("k{batch}-00007").as_bytes())
                    .unwrap(),
                b"v7"
            );
        }
        let perf = scope.finish();
        let stats = remote.stats();
        let (reads, sizes) = store.log.take();
        assert!(
            sizes.iter().all(|p| !p.ends_with(".klog")),
            "no table open asks for a size: {sizes:?}"
        );
        let tables = remote.live_sstables().len() as u64;
        assert_eq!(tables, 3);
        assert_eq!(stats.table_open_requests, perf.table_open_requests);
        assert_eq!(stats.table_open_bytes, perf.table_open_bytes);
        if tail > 0 {
            assert_eq!(
                stats.table_open_requests, tables,
                "one request per table: {reads:?}"
            );
            assert!(stats.table_open_overread_bytes > 0);
        } else {
            // Footer, then the index: the Bloom filter (on by default) too.
            assert!(stats.table_open_requests >= 2 * tables, "{reads:?}");
            assert_eq!(stats.table_open_overread_bytes, 0);
        }
        remote.close().unwrap();
    }
}

/// A local table keeps the footer-only open whatever the option says.
#[test]
fn local_tables_keep_the_footer_only_open() {
    use ondadb::{ColumnFamilyConfig, Options, DB};
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let mut o = Options::new(dir.path().to_str().unwrap());
    o.table_open_tail_bytes = 1 << 20;
    let db = DB::open(o.clone()).unwrap();
    let cf = db
        .create_column_family("default", ColumnFamilyConfig::default())
        .unwrap();
    db.put(&cf, b"a", b"1", Duration::ZERO).unwrap();
    db.flush_memtable(&cf).unwrap();
    db.close().unwrap();
    let db = DB::open(o).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(db.get(&cf, b"a").unwrap(), b"1");
    let s = db.stats();
    assert!(
        s.table_open_requests >= 3,
        "stat, footer, then blocks: {s:?}"
    );
    assert_eq!(s.table_open_overread_bytes, 0);
    assert!(s.table_open_bytes < 1 << 20);
    db.close().unwrap();
}

/// The learned hint is shared across the databases leasing one
/// `ReadResources`, by family name (yolosearch's R8; wavesdb's
/// `TestTableOpenTail_SharedAcrossReadResourcesDatabases`): a deployment of
/// many small read-only databases of one shape opens each family's table
/// about once per database, so only a hint shared across them learns — and
/// once it has, a family whose metadata is small reads less than the
/// configured hint, still in one request.
#[test]
fn learned_hint_is_shared_across_read_resources() {
    use ondadb::checkpoint::{open_remote_checkpoint, ObjectCheckpointOptions};
    use ondadb::{ColumnFamilyConfig, Options, ReadResourceOptions, ReadResources, DB};
    use std::time::Duration;

    let src = tempfile::tempdir().unwrap();
    let bucket = tempfile::tempdir().unwrap();
    let local = tempfile::tempdir().unwrap();
    let prefix = bucket.path().join("seg").to_str().unwrap().to_string();
    let store = Rec::new(true);

    let db = DB::open(Options::new(src.path().to_str().unwrap())).unwrap();
    let cf = db
        .create_column_family("terms", ColumnFamilyConfig::default())
        .unwrap();
    let val = vec![b'p'; 48];
    for i in 0..4000u32 {
        db.put(&cf, format!("term{i:07}").as_bytes(), &val, Duration::ZERO)
            .unwrap();
    }
    db.flush_memtable(&cf).unwrap();
    db.checkpoint_to_object_store(store.as_ref(), &prefix, &ObjectCheckpointOptions::default())
        .unwrap();
    db.close().unwrap();

    // One cold read through a fresh read-only database; what its table open
    // cost.
    let cold = |name: &str, shared: Option<&Arc<ReadResources>>| {
        let mut o = Options::new(local.path().join(name).to_str().unwrap());
        o.read_only = true;
        if let Some(r) = shared {
            o.read_resources = Some(r.clone());
            // A namespace per database: none reuses another's reader.
            o.read_cache_namespace = Some(name.to_string());
        }
        let remote = open_remote_checkpoint(store.clone(), &prefix, o).unwrap();
        let cf = remote.get_column_family("terms").unwrap();
        let scope = ondadb::perf::enter();
        assert_eq!(remote.get(&cf, b"term0000042").unwrap(), val);
        let perf = scope.finish();
        remote.close().unwrap();
        assert!(
            perf.table_open_requests > 0,
            "{name}: the read opened no table"
        );
        (
            perf.table_open_requests,
            perf.table_open_bytes,
            perf.table_open_overread_bytes,
        )
    };

    let configured = DEFAULT_TABLE_OPEN_TAIL_BYTES as u64;
    let shared = ReadResources::new(ReadResourceOptions::default());
    let opens: Vec<_> = (0..4)
        .map(|i| cold(&format!("seg{i}"), Some(&shared)))
        .collect();
    for (i, &(req, bytes, _)) in opens[..2].iter().enumerate() {
        assert_eq!(
            (req, bytes),
            (1, configured),
            "database {i}, before the family learned"
        );
    }
    for (i, &(req, bytes, over)) in opens[2..].iter().enumerate() {
        assert_eq!(req, 1, "database {}, learned", i + 2);
        assert!(
            bytes < configured && bytes >= 1 << 10,
            "database {}, learned: read {bytes} bytes",
            i + 2
        );
        assert!(
            over * 2 <= bytes,
            "database {}: overread {over} of {bytes}",
            i + 2
        );
    }
    assert_eq!(shared.stats().tail_hint_families, 1);
    eprintln!(
        "4000-key segment: unlearned {} bytes ({} overread), learned {} bytes ({} overread)",
        opens[0].1, opens[0].2, opens[3].1, opens[3].2
    );

    // The control: databases with private caches learn nothing from one
    // another.
    for i in 0..3 {
        let (_, bytes, _) = cold(&format!("own{i}"), None);
        assert_eq!(bytes, configured, "private database {i}");
    }
}

/// A family whose metadata is larger than the configured hint learns upward
/// through the shared hint after one open: the next database opens in one
/// request where the first needed two.
#[test]
fn shared_hint_grows_past_a_small_configured_hint() {
    use ondadb::checkpoint::{open_remote_checkpoint, ObjectCheckpointOptions};
    use ondadb::{ColumnFamilyConfig, Options, ReadResourceOptions, ReadResources, DB};
    use std::time::Duration;

    let src = tempfile::tempdir().unwrap();
    let bucket = tempfile::tempdir().unwrap();
    let local = tempfile::tempdir().unwrap();
    let prefix = bucket.path().join("seg").to_str().unwrap().to_string();
    let store = Rec::new(true);
    let db = DB::open(Options::new(src.path().to_str().unwrap())).unwrap();
    let cf = db
        .create_column_family("terms", ColumnFamilyConfig::default())
        .unwrap();
    for i in 0..4000u32 {
        db.put(
            &cf,
            format!("term{i:07}").as_bytes(),
            b"posting",
            Duration::ZERO,
        )
        .unwrap();
    }
    db.flush_memtable(&cf).unwrap();
    db.checkpoint_to_object_store(store.as_ref(), &prefix, &ObjectCheckpointOptions::default())
        .unwrap();
    db.close().unwrap();

    let shared = ReadResources::new(ReadResourceOptions::default());
    let cold = |name: &str| {
        let mut o = Options::new(local.path().join(name).to_str().unwrap());
        o.read_only = true;
        o.table_open_tail_bytes = 128;
        o.read_resources = Some(shared.clone());
        o.read_cache_namespace = Some(name.to_string());
        let remote = open_remote_checkpoint(store.clone(), &prefix, o).unwrap();
        let cf = remote.get_column_family("terms").unwrap();
        let scope = ondadb::perf::enter();
        remote.get(&cf, b"term0000042").unwrap();
        let perf = scope.finish();
        remote.close().unwrap();
        perf.table_open_requests
    };
    assert_eq!(
        cold("a"),
        2,
        "unlearned: the metadata is larger than 128 bytes"
    );
    assert_eq!(cold("b"), 1, "learned in the next database");
}

/// One family, two table sizes — yolosearch's compacted and fresh segments
/// (wavesdb's `TestTableOpenTail_SharedHintLearnsEachTableSize`). Opened
/// alternately through one `ReadResources`, each size learns its own metadata
/// region: once learned every open is one request, and a small table reads
/// far less than a large one instead of the large one's region.
#[test]
fn shared_hint_learns_each_table_size() {
    use ondadb::checkpoint::{open_remote_checkpoint, ObjectCheckpointOptions};
    use ondadb::{ColumnFamilyConfig, Options, ReadResourceOptions, ReadResources, DB};
    use std::time::Duration;

    let bucket = tempfile::tempdir().unwrap();
    let local = tempfile::tempdir().unwrap();
    let store = Rec::new(true);
    let segment = |name: &str, keys: u32| {
        let src = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(src.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("terms", ColumnFamilyConfig::default())
            .unwrap();
        let val = vec![b'p'; 48];
        for i in 0..keys {
            db.put(&cf, format!("term{i:07}").as_bytes(), &val, Duration::ZERO)
                .unwrap();
        }
        db.flush_memtable(&cf).unwrap();
        let prefix = bucket.path().join(name).to_str().unwrap().to_string();
        db.checkpoint_to_object_store(store.as_ref(), &prefix, &ObjectCheckpointOptions::default())
            .unwrap();
        db.close().unwrap();
        prefix
    };
    let small = segment("small", 4000);
    let big = segment("big", 40000);

    let shared = ReadResources::new(ReadResourceOptions::default());
    let cold = |prefix: &str, name: &str| {
        let mut o = Options::new(local.path().join(name).to_str().unwrap());
        o.read_only = true;
        o.read_resources = Some(shared.clone());
        o.read_cache_namespace = Some(name.to_string());
        let remote = open_remote_checkpoint(store.clone(), prefix, o).unwrap();
        let cf = remote.get_column_family("terms").unwrap();
        let scope = ondadb::perf::enter();
        remote.get(&cf, b"term0000042").unwrap();
        let perf = scope.finish();
        remote.close().unwrap();
        perf
    };
    let mut last = None;
    for i in 0..4 {
        let b = cold(&big, &format!("big{i}"));
        let s = cold(&small, &format!("small{i}"));
        last = Some((b, s));
    }
    let (b, s) = last.unwrap();
    assert_eq!(
        (b.table_open_requests, s.table_open_requests),
        (1, 1),
        "learned opens are one request each"
    );
    assert!(
        s.table_open_bytes * 3 <= b.table_open_bytes,
        "the small table read {} bytes, the big one {}: the small size did not learn its own region",
        s.table_open_bytes,
        b.table_open_bytes
    );
    for (name, p) in [("big", &b), ("small", &s)] {
        assert!(
            p.table_open_overread_bytes * 3 <= p.table_open_bytes,
            "{name}: overread {} of {}",
            p.table_open_overread_bytes,
            p.table_open_bytes
        );
    }
    eprintln!(
        "learned: big table {} bytes ({} overread), small table {} bytes ({} overread)",
        b.table_open_bytes, b.table_open_overread_bytes, s.table_open_bytes, s.table_open_overread_bytes
    );
}
