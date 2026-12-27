//! Dictionaries and compression groups in per-table value files (yoloDB 0.24,
//! row V2): the writer and reader round trip in every entry layout, every row
//! of the spec's error table (`docs/formats.md` § Value-file errors) fails
//! closed with its error class, and the database takes the two capability
//! bits — persist-before-use — when a family is created or altered with tag
//! 36 or 38 non-zero.
//!
//! The frozen golden files wavesdb vendors are pinned in
//! `tests/epoch1_vlog_corpus.rs`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ondadb::cache::{BlockCache, FileCache};
use ondadb::comparator::default_comparator;
use ondadb::config::Compression;
use ondadb::encoding::checksum;
use ondadb::format::{
    vlog_header, wavesdb_reserved, CAPS_VLOG_EXTRAS, CAP_EXTENDED_RECORDS, CAP_PREFIX_DELTA,
    CAP_VLOG_DICTIONARIES, CAP_VLOG_GROUPS_PER_TABLE, KNOWN_CAPS_0_23,
};
use ondadb::sst::{Reader, ValueFileOptions, Writer, WriterOptions};
use ondadb::storage::LocalStorage;
use ondadb::value_file::VlogDictionary;
use ondadb::{ColumnFamily, ColumnFamilyConfig, ColumnFamilyTuning, Options, DB};

// ---- table helpers ------------------------------------------------------------

/// `(key, value)` pairs, in key order.
type Data = Vec<(Vec<u8>, Vec<u8>)>;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Layout {
    Base,
    Extended,
    Delta,
}

const LAYOUTS: [Layout; 3] = [Layout::Base, Layout::Extended, Layout::Delta];

fn wopts(layout: Layout, compression: Compression, vlog: ValueFileOptions) -> WriterOptions {
    WriterOptions {
        compression,
        compression_rules: Vec::new(),
        cmp: default_comparator(),
        enable_bloom: false,
        bloom_fpr: None,
        klog_value_threshold: 64,
        block_size: 1024,
        expected_entries: 256,
        use_btree: false,
        restart_interval: 8,
        extended_entries: layout != Layout::Base,
        prefix_delta: layout == Layout::Delta,
        vlog,
    }
}

/// A schema-sharing JSON document of about `size` bytes.
fn doc(i: u32, size: usize) -> Vec<u8> {
    let mut s = format!(
        "{{\"id\":{i},\"user\":\"user-{:04}\",\"region\":\"eu-{}\",\"active\":{},\"tags\":[",
        i % 997,
        i % 7,
        i.is_multiple_of(2)
    );
    let mut j = 0;
    while s.len() + 40 < size {
        s.push_str(&format!("\"tag-{:03}-{}\",", (i + j) % 211, j % 5));
        j += 1;
    }
    s.push_str("\"end\"]}");
    while s.len() < size {
        s.push(' ');
    }
    s.into_bytes()
}

/// `(key, value)`: a mix of inline values, groupable vlog values and one
/// vlog value too large to group.
fn entries(n: u32) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..n)
        .map(|i| {
            let key = format!("key/{i:06}").into_bytes();
            let value = match i % 10 {
                0 => b"small inline".to_vec(),
                7 => doc(i, 3000), // ungrouped at a 4 KiB target
                _ => doc(i, 300 + (i as usize % 5) * 100),
            };
            (key, value)
        })
        .collect()
}

fn write(dir: &Path, name: &str, opts: WriterOptions, data: &[(Vec<u8>, Vec<u8>)]) -> PathBuf {
    let klog = dir.join(format!("{name}.klog"));
    let mut w = Writer::new(klog.to_str().unwrap(), opts).unwrap();
    for (i, (k, v)) in data.iter().enumerate() {
        w.add(k, v, i as u64 + 1, 0, ondadb::format::KIND_PUT)
            .unwrap();
    }
    w.finish().unwrap();
    klog
}

fn vlog_of(klog: &Path) -> PathBuf {
    klog.with_extension("vlog")
}

fn open_with(klog: &Path, cache: usize, limit: usize) -> ondadb::Result<Arc<Reader>> {
    Reader::open(
        klog.to_str().unwrap(),
        LocalStorage::new(Arc::new(FileCache::new(8)), cfg!(feature = "mmap-reads")),
        Arc::new(BlockCache::new(cache as i64)),
        7,
        default_comparator(),
        limit,
    )
}

fn open(klog: &Path) -> Arc<Reader> {
    open_with(klog, 1 << 20, 0).unwrap()
}

/// Every `(key, value)` of the table, in order.
fn scan(r: &Arc<Reader>) -> ondadb::Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    let mut it = r.iter();
    it.seek_to_first();
    while it.valid() {
        out.push((it.user_key().to_vec(), it.value()?));
        it.next();
    }
    if let Some(e) = it.err() {
        let m = e.to_string();
        return Err(match e.kind() {
            "unsupported_format" => ondadb::OndaError::UnsupportedFormat(m),
            _ => ondadb::OndaError::Corruption(m),
        });
    }
    Ok(out)
}

/// The first error a full scan, then a point read of every key, reports.
fn first_error(klog: &Path, data: &[(Vec<u8>, Vec<u8>)]) -> Option<ondadb::OndaError> {
    let r = match open_with(klog, 0, 0) {
        Ok(r) => r,
        Err(e) => return Some(e),
    };
    if let Err(e) = scan(&r) {
        return Some(e);
    }
    for (k, _) in data {
        if let Err(e) = r.get(k, u64::MAX, 0) {
            return Some(e);
        }
    }
    None
}

fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}

fn footer_caps(klog: &Path) -> u64 {
    let b = std::fs::read(klog).unwrap();
    u64_at(&b, b.len() - 96 + 56)
}

/// Rewrite the footer's capability word, resealing the footer CRC.
fn set_footer_caps(klog: &Path, caps: u64) {
    let mut b = std::fs::read(klog).unwrap();
    let f = b.len() - 96;
    b[f + 56..f + 64].copy_from_slice(&caps.to_le_bytes());
    let crc = checksum(&b[f..f + 80]);
    b[f + 80..f + 84].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(klog, b).unwrap();
}

/// Patch the vlog with `f`, then reseal the header CRC.
fn patch_vlog(klog: &Path, f: impl FnOnce(&mut Vec<u8>)) {
    let path = vlog_of(klog);
    let mut b = std::fs::read(&path).unwrap();
    f(&mut b);
    let crc = checksum(&b[..28]);
    b[28..32].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(&path, b).unwrap();
}

fn reseal_dict_frame(b: &mut [u8]) {
    let off = u64_at(b, 16) as usize;
    let len = u32_at(b, 24) as usize;
    let crc = checksum(&b[off + 8..off + 8 + len]);
    b[off..off + 4].copy_from_slice(&crc.to_le_bytes());
}

fn assert_kind(e: Option<ondadb::OndaError>, kind: &str, what: &str) {
    match e {
        Some(e) => {
            eprintln!("ROW {what}: {e}");
            assert_eq!(e.kind(), kind, "{what}: {e}")
        }
        None => panic!("{what}: no error"),
    }
}

fn trained(target: usize) -> Arc<VlogDictionary> {
    let samples: Vec<Vec<u8>> = (0..400).map(|i| doc(i, 500)).collect();
    let bytes = zstd::dict::from_samples(&samples, target).unwrap();
    VlogDictionary::from_trained(bytes).unwrap()
}

fn grouped(bytes: usize) -> ValueFileOptions {
    ValueFileOptions {
        group_bytes: bytes,
        dictionary: None,
    }
}

// ---- round trips --------------------------------------------------------------

/// Groups in every entry layout, with and without compression: every value
/// reads back by scan and by point read, the footer declares bit 14 and the
/// header flag 0x2, and a value over half the target stays ungrouped.
#[test]
fn groups_round_trip_in_every_layout() {
    let dir = tempfile::tempdir().unwrap();
    let data = entries(200);
    for layout in LAYOUTS {
        for codec in [Compression::None, Compression::Zstd, Compression::Lz4] {
            let name = format!("{layout:?}-{codec:?}");
            let klog = write(
                dir.path(),
                &name,
                wopts(layout, codec, grouped(4096)),
                &data,
            );
            let caps = footer_caps(&klog);
            assert_ne!(caps & CAP_VLOG_GROUPS_PER_TABLE, 0, "{name}");
            assert_eq!(caps & CAP_VLOG_DICTIONARIES, 0, "{name}");
            assert_eq!(
                caps & CAP_PREFIX_DELTA != 0,
                layout == Layout::Delta,
                "{name}"
            );
            let v = std::fs::read(vlog_of(&klog)).unwrap();
            assert_eq!(
                u32_at(&v, 12),
                vlog_header::FLAG_GROUPED,
                "{name}: header flags"
            );
            assert_eq!(&v[16..28], &[0u8; 12], "{name}");
            for (cache, limit) in [(0, 0), (1 << 20, 1 << 20)] {
                let r = open_with(&klog, cache, limit).unwrap();
                assert_eq!(scan(&r).unwrap(), data, "{name}");
                for (k, want) in &data {
                    let (got, ..) = r.get(k, u64::MAX, 0).unwrap();
                    assert_eq!(got.as_deref(), Some(want.as_slice()), "{name}");
                }
            }
        }
    }
}

/// A family with grouping on but no value small enough writes an ordinary
/// table: no bit 14, header flags 0.
#[test]
fn no_member_no_group_bit() {
    let dir = tempfile::tempdir().unwrap();
    let data: Vec<_> = (0..20u32)
        .map(|i| (format!("k{i:03}").into_bytes(), doc(i, 3000)))
        .collect();
    let klog = write(
        dir.path(),
        "t",
        wopts(Layout::Base, Compression::Zstd, grouped(4096)),
        &data,
    );
    assert_eq!(footer_caps(&klog) & CAPS_VLOG_EXTRAS, 0);
    assert_eq!(u32_at(&std::fs::read(vlog_of(&klog)).unwrap(), 12), 0);
    assert_eq!(scan(&open(&klog)).unwrap(), data);
}

/// A trained dictionary: the frame at offset 32, codec-7 value frames, header
/// flag 0x1 with its offset and length, footer bit 13 — and the values read
/// back in every layout.
#[test]
fn dictionaries_round_trip_in_every_layout() {
    let dir = tempfile::tempdir().unwrap();
    let data = entries(120);
    for layout in LAYOUTS {
        let dict = trained(4096);
        let want = dict.trained_bytes().unwrap();
        let vlog = ValueFileOptions {
            group_bytes: 0,
            dictionary: Some(dict),
        };
        let name = format!("{layout:?}");
        let klog = write(
            dir.path(),
            &name,
            wopts(layout, Compression::Zstd, vlog),
            &data,
        );
        let caps = footer_caps(&klog);
        assert_ne!(caps & CAP_VLOG_DICTIONARIES, 0, "{name}");
        assert_eq!(caps & CAP_VLOG_GROUPS_PER_TABLE, 0, "{name}");
        let v = std::fs::read(vlog_of(&klog)).unwrap();
        assert_eq!(u32_at(&v, 12), vlog_header::FLAG_DICTIONARY);
        assert_eq!(u64_at(&v, 16), 32, "the dictionary is the first frame");
        assert_eq!(u32_at(&v, 24) as usize, want.len());
        assert_eq!(u32_at(&v, 32), checksum(&want));
        assert_eq!(&v[40..40 + want.len()], &want[..]);
        // The first value frame after it is codec 7.
        assert_eq!(v[40 + want.len() + 4], 7, "{name}: codec 7");
        assert_eq!(scan(&open(&klog)).unwrap(), data, "{name}");
    }
}

/// A dictionary trained inside the job: values before the budget are plain
/// zstd, the frame lands at a later frame boundary, and the next table of
/// the same job embeds its own copy at offset 32.
#[test]
fn a_job_trains_once_and_every_later_table_carries_a_copy() {
    let dir = tempfile::tempdir().unwrap();
    let job = VlogDictionary::new(4096, 32 << 10);
    let data: Vec<_> = (0..300u32)
        .map(|i| (format!("k{i:05}").into_bytes(), doc(i, 400)))
        .collect();
    let opts = || {
        wopts(
            Layout::Extended,
            Compression::Zstd,
            ValueFileOptions {
                group_bytes: 0,
                dictionary: Some(job.clone()),
            },
        )
    };
    let first = write(dir.path(), "first", opts(), &data);
    let second = write(dir.path(), "second", opts(), &data);
    let dict = job.trained_bytes().expect("the budget was reached");
    let v1 = std::fs::read(vlog_of(&first)).unwrap();
    let v2 = std::fs::read(vlog_of(&second)).unwrap();
    assert!(
        u64_at(&v1, 16) > 32,
        "trained mid-file: the frame follows the sampled values"
    );
    assert_eq!(v1[36], 3, "values before the dictionary are plain zstd");
    assert_eq!(u64_at(&v2, 16), 32, "a later table embeds the copy first");
    for v in [&v1, &v2] {
        let off = u64_at(v, 16) as usize;
        assert_eq!(&v[off + 8..off + 8 + dict.len()], &dict[..]);
    }
    for t in [&first, &second] {
        assert_eq!(scan(&open(t)).unwrap(), data);
    }
}

/// Dictionaries and groups together: group frames coded with codec 7.
#[test]
fn dictionary_coded_groups_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let data = entries(200);
    for layout in LAYOUTS {
        let vlog = ValueFileOptions {
            group_bytes: 4096,
            dictionary: Some(trained(4096)),
        };
        let klog = write(
            dir.path(),
            &format!("{layout:?}"),
            wopts(layout, Compression::Zstd, vlog),
            &data,
        );
        let caps = footer_caps(&klog);
        assert_eq!(caps & CAPS_VLOG_EXTRAS, CAPS_VLOG_EXTRAS);
        let v = std::fs::read(vlog_of(&klog)).unwrap();
        assert_eq!(u32_at(&v, 12), 3);
        let first_group = 40 + u32_at(&v, 24) as usize;
        assert_eq!(v[first_group + 4], 7, "a codec-7 group frame");
        assert_eq!(scan(&open(&klog)).unwrap(), data);
    }
}

// ---- the error table ----------------------------------------------------------

/// A groups-only table (base layout, codec 0 groups) and its data.
fn grouped_table(dir: &Path, name: &str) -> (PathBuf, Data) {
    let data = entries(60);
    let klog = write(
        dir,
        name,
        wopts(Layout::Base, Compression::None, grouped(4096)),
        &data,
    );
    (klog, data)
}

/// A dictionary-only table (zstd values) and its data.
fn dict_table(dir: &Path, name: &str) -> (PathBuf, Data) {
    let data = entries(60);
    let vlog = ValueFileOptions {
        group_bytes: 0,
        dictionary: Some(trained(4096)),
    };
    let klog = write(
        dir,
        name,
        wopts(Layout::Base, Compression::Zstd, vlog),
        &data,
    );
    (klog, data)
}

#[test]
fn header_rows() {
    let dir = tempfile::tempdir().unwrap();
    // Header flag outside 0x3: a newer format.
    let (t, d) = grouped_table(dir.path(), "flag4");
    patch_vlog(&t, |b| b[12] |= 0x4);
    assert_kind(first_error(&t, &d), "unsupported_format", "flag 0x4");
    // Flag 0x1 without footer bit 13.
    let (t, d) = dict_table(dir.path(), "nobit13");
    set_footer_caps(&t, footer_caps(&t) & !CAP_VLOG_DICTIONARIES);
    assert_kind(first_error(&t, &d), "corruption", "0x1 without bit 13");
    // Flag 0x2 without footer bit 14 (the grouped entries then fail too; the
    // header check is the one a plain value read meets first).
    let (t, d) = grouped_table(dir.path(), "nobit14");
    set_footer_caps(&t, footer_caps(&t) & !CAP_VLOG_GROUPS_PER_TABLE);
    assert_kind(first_error(&t, &d), "corruption", "0x2 without bit 14");
    // Bytes 16..28 non-zero without 0x1.
    let (t, d) = grouped_table(dir.path(), "reserved");
    patch_vlog(&t, |b| b[20] = 1);
    assert_kind(first_error(&t, &d), "corruption", "reserved bytes");
    // With 0x1: dict_off < 32, dict_len 0, dict_len > 64 MiB, frame outside.
    type Patch = Box<dyn Fn(&mut Vec<u8>)>;
    let rows: Vec<(&str, Patch)> = vec![
        (
            "dict_off 31",
            Box::new(|b: &mut Vec<u8>| b[16..24].copy_from_slice(&31u64.to_le_bytes())),
        ),
        (
            "dict_len 0",
            Box::new(|b: &mut Vec<u8>| b[24..28].copy_from_slice(&0u32.to_le_bytes())),
        ),
        (
            "dict_len > 64 MiB",
            Box::new(|b: &mut Vec<u8>| {
                b[24..28].copy_from_slice(&((64u32 << 20) + 1).to_le_bytes())
            }),
        ),
        (
            "frame outside the file",
            Box::new(|b: &mut Vec<u8>| {
                let past = b.len() as u64;
                b[16..24].copy_from_slice(&past.to_le_bytes());
            }),
        ),
        (
            "frame dict_len unequal to the header's",
            Box::new(|b: &mut Vec<u8>| {
                let n = u32_at(b, 24) - 1;
                b[24..28].copy_from_slice(&n.to_le_bytes());
            }),
        ),
        ("dictionary CRC", Box::new(|b: &mut Vec<u8>| b[32] ^= 1)),
        (
            "no RFC 8878 magic",
            Box::new(|b: &mut Vec<u8>| {
                b[40] = 0;
                reseal_dict_frame(b);
            }),
        ),
        (
            "tables the decoder rejects",
            Box::new(|b: &mut Vec<u8>| {
                for x in &mut b[48..112] {
                    *x = 0xff;
                }
                reseal_dict_frame(b);
            }),
        ),
        (
            "frames naming another dictionary id",
            Box::new(|b: &mut Vec<u8>| {
                b[44] ^= 0x5a;
                reseal_dict_frame(b);
            }),
        ),
    ];
    for (what, patch) in rows {
        let (t, d) = dict_table(dir.path(), &what.replace(' ', "_"));
        patch_vlog(&t, |b| patch(b));
        assert_kind(first_error(&t, &d), "corruption", what);
    }
}

/// A codec-7 frame in a file without 0x1: a plain zstd table whose first
/// value frame's codec byte is turned into 7 (the frame CRC covers only the
/// stored bytes, so only the dictionary rule can catch it).
#[test]
fn codec7_without_a_dictionary() {
    let dir = tempfile::tempdir().unwrap();
    let data = entries(40);
    let t = write(
        dir.path(),
        "plain",
        wopts(Layout::Base, Compression::Zstd, ValueFileOptions::default()),
        &data,
    );
    patch_vlog(&t, |b| {
        assert_eq!(b[36], 3);
        b[36] = 7;
    });
    assert_kind(first_error(&t, &data), "corruption", "codec 7 without 0x1");
}

#[test]
fn group_rows() {
    let dir = tempfile::tempdir().unwrap();
    // A grouped entry pointing into a file without 0x2 (bit 14 still declared).
    let (t, d) = grouped_table(dir.path(), "noflag");
    patch_vlog(&t, |b| b[12] = 0);
    assert_kind(
        first_error(&t, &d),
        "corruption",
        "grouped pointer without 0x2",
    );
    // The first group frame is at 32: crc | codec | stored_len | raw_len.
    type Patch = Box<dyn Fn(&mut Vec<u8>)>;
    let put = |at: usize, v: u32| -> Patch {
        Box::new(move |b: &mut Vec<u8>| b[at..at + 4].copy_from_slice(&v.to_le_bytes()))
    };
    let rows: Vec<(&str, Patch)> = vec![
        ("stored_len 0", put(37, 0)),
        ("raw_len 0", put(41, 0)),
        ("stored_len > raw_len", put(41, 1)),
        ("raw_len > 64 MiB", put(41, (64 << 20) + 1)),
        ("group CRC", Box::new(|b: &mut Vec<u8>| b[45] ^= 1)),
    ];
    for (what, patch) in rows {
        let (t, d) = grouped_table(dir.path(), &what.replace(' ', "_"));
        patch_vlog(&t, |b| patch(b));
        assert_kind(first_error(&t, &d), "corruption", what);
    }
    // A decompressed length unequal to raw_len: a zstd group whose raw_len
    // claims one byte more than the frame decodes to.
    let data = entries(60);
    let t = write(
        dir.path(),
        "zgroups",
        wopts(Layout::Base, Compression::Zstd, grouped(4096)),
        &data,
    );
    patch_vlog(&t, |b| {
        assert_eq!(b[36], 3, "a zstd group");
        let r = u32_at(b, 41) + 1;
        b[41..45].copy_from_slice(&r.to_le_bytes());
    });
    assert_kind(first_error(&t, &data), "corruption", "decoded length");
    // A member past raw_len, refused **before** anything is decompressed:
    // raw_len shrunk to the stored length, and a point read of the first
    // group's last member (its offset is past that).
    let t = write(
        dir.path(),
        "zgroups2",
        wopts(Layout::Base, Compression::Zstd, grouped(4096)),
        &data,
    );
    patch_vlog(&t, |b| {
        let s = u32_at(b, 37);
        b[41..45].copy_from_slice(&s.to_le_bytes());
    });
    let e = open_with(&t, 0, 0)
        .unwrap()
        .get(b"key/000006", u64::MAX, 0)
        .unwrap_err();
    assert_eq!(e.kind(), "corruption");
    assert!(e.to_string().contains("outside"), "{e}");
}

/// Footer words: the V2 bits beside bit 9 or bit 10, and a grouped entry in a
/// table whose footer lacks bit 14 (its vlog header still says 0x2, so the
/// entry decode is what refuses it).
#[test]
fn footer_rows() {
    let dir = tempfile::tempdir().unwrap();
    for (bit, name) in [
        (wavesdb_reserved::CAP_VALUES_SHARED_BLOBS, "bit 9"),
        (wavesdb_reserved::CAP_WAVES08_BODIES, "bit 10"),
    ] {
        let (t, d) = grouped_table(dir.path(), &name.replace(' ', "_"));
        set_footer_caps(&t, footer_caps(&t) | bit);
        assert_kind(first_error(&t, &d), "corruption", name);
    }
    let (t, d) = grouped_table(dir.path(), "entry");
    set_footer_caps(&t, 0);
    let r = open(&t);
    let e = scan(&r).unwrap_err();
    assert_eq!(e.kind(), "corruption", "{e}");
    let _ = d;
    // Bit 14 alone needs no extended records; bit 13 neither.
    let (t, _) = grouped_table(dir.path(), "base14");
    assert_eq!(footer_caps(&t) & CAP_EXTENDED_RECORDS, 0);
}

/// Every dictionary and group frame is CRC-checked at least once per open
/// reader: a frame damaged after a first good read is caught by a new reader.
#[test]
fn frames_are_verified_on_every_open_reader() {
    let dir = tempfile::tempdir().unwrap();
    let (t, d) = grouped_table(dir.path(), "g");
    assert_eq!(scan(&open(&t)).unwrap(), d);
    patch_vlog(&t, |b| b[45] ^= 1);
    assert!(first_error(&t, &d).is_some());
}

// ---- the database: bits, compaction, alter -------------------------------------

fn all_klogs(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|x| x == "klog") {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

fn manifest_caps(dir: &Path) -> u64 {
    let b = std::fs::read(dir.join("MANIFEST")).unwrap();
    u64_at(&b, 12)
}

fn load(db: &DB, cf: &Arc<ColumnFamily>, n: u32) {
    for i in 0..n {
        db.put(
            cf,
            format!("k{i:06}").as_bytes(),
            &doc(i, 600),
            Duration::ZERO,
        )
        .unwrap();
    }
}

fn check(db: &DB, cf: &Arc<ColumnFamily>, n: u32) {
    for i in (0..n).step_by(7) {
        assert_eq!(
            db.get(cf, format!("k{i:06}").as_bytes()).unwrap(),
            doc(i, 600)
        );
    }
    let txn = db.begin();
    let mut it = txn.new_iterator(cf);
    it.seek_to_first();
    let mut i = 0;
    while it.valid() {
        assert_eq!(it.key(), format!("k{i:06}").as_bytes());
        assert_eq!(it.value(), doc(i, 600).as_slice());
        i += 1;
        it.next();
    }
    assert_eq!(i, n);
}

fn v2_config() -> ColumnFamilyConfig {
    ColumnFamilyConfig {
        compression: Compression::Zstd,
        compression_per_level: Vec::new(),
        klog_value_threshold: 128,
        vlog_dictionary_bytes: 4096,
        vlog_dictionary_train_bytes: 64 << 10,
        vlog_group_bytes: 8 << 10,
        ..ColumnFamilyConfig::default()
    }
}

/// Creating a family with tags 36 and 38 takes bits 13 and 14 before it
/// exists; a 0.23 binary's mask refuses the resulting word as
/// `UnsupportedFormat`; flush and compaction write tables that use both and
/// read back, before and after a reopen.
#[test]
fn creating_a_family_takes_both_bits_and_tables_use_them() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    assert_eq!(db.format_capabilities() & CAPS_VLOG_EXTRAS, 0);
    let cf = db.create_column_family("docs", v2_config()).unwrap();
    assert_eq!(
        db.format_capabilities() & CAPS_VLOG_EXTRAS,
        CAPS_VLOG_EXTRAS
    );
    assert_eq!(
        manifest_caps(dir.path()) & CAPS_VLOG_EXTRAS,
        CAPS_VLOG_EXTRAS,
        "durable"
    );
    // What a 0.23 binary does with this catalog word: refuse it at open.
    let e =
        ondadb::format::check_caps_within(manifest_caps(dir.path()), KNOWN_CAPS_0_23).unwrap_err();
    assert_eq!(e.kind(), "unsupported_format");
    load(&db, &cf, 600);
    db.flush_memtable(&cf).unwrap();
    load(&db, &cf, 600); // overwrite, so compaction has work
    db.flush_memtable(&cf).unwrap();
    db.compact_range(&cf, std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
        .unwrap();
    check(&db, &cf, 600);
    let tables = all_klogs(dir.path());
    assert!(!tables.is_empty());
    for t in &tables {
        assert_eq!(footer_caps(t) & CAPS_VLOG_EXTRAS, CAPS_VLOG_EXTRAS, "{t:?}");
    }
    db.close().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.get_column_family("docs").unwrap();
    check(&db, &cf, 600);
    let cfg = db.column_family_config("docs").unwrap();
    assert_eq!(
        (
            cfg.vlog_dictionary_bytes,
            cfg.vlog_dictionary_train_bytes,
            cfg.vlog_group_bytes
        ),
        (4096, 64 << 10, 8 << 10)
    );
    db.close().unwrap();
}

/// Altering tag 38 on takes bit 14 first; turning it off keeps the bit and
/// compaction rewrites the tables without groups — values are copied, never
/// their pointers.
#[test]
fn alter_takes_the_bit_and_turning_off_rewrites_on_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let base = ColumnFamilyConfig {
        compression: Compression::Zstd,
        compression_per_level: Vec::new(),
        klog_value_threshold: 128,
        ..ColumnFamilyConfig::default()
    };
    let cf = db.create_column_family("docs", base).unwrap();
    assert_eq!(
        db.format_capabilities() & CAPS_VLOG_EXTRAS,
        0,
        "off by default (D-V1)"
    );
    db.alter_column_family(&cf, ColumnFamilyTuning::default().vlog_group_bytes(8 << 10))
        .unwrap();
    assert_eq!(
        db.format_capabilities() & CAPS_VLOG_EXTRAS,
        CAP_VLOG_GROUPS_PER_TABLE
    );
    assert_eq!(
        manifest_caps(dir.path()) & CAPS_VLOG_EXTRAS,
        CAP_VLOG_GROUPS_PER_TABLE
    );
    load(&db, &cf, 400);
    db.flush_memtable(&cf).unwrap();
    assert!(all_klogs(dir.path())
        .iter()
        .all(|t| footer_caps(t) & CAP_VLOG_GROUPS_PER_TABLE != 0));
    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default()
            .vlog_group_bytes(0)
            .vlog_dictionary_bytes(4096)
            .vlog_dictionary_train_bytes(32 << 10),
    )
    .unwrap();
    assert_eq!(
        db.format_capabilities() & CAPS_VLOG_EXTRAS,
        CAPS_VLOG_EXTRAS,
        "one-way"
    );
    db.compact_range(&cf, std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
        .unwrap();
    for t in all_klogs(dir.path()) {
        assert_eq!(
            footer_caps(&t) & CAP_VLOG_GROUPS_PER_TABLE,
            0,
            "{t:?}: regrouped"
        );
        assert_ne!(
            footer_caps(&t) & CAP_VLOG_DICTIONARIES,
            0,
            "{t:?}: retrained"
        );
    }
    check(&db, &cf, 400);
    db.close().unwrap();
}

/// Values above 64 MiB in tags 36 or 38 are refused at create, as is the
/// configured codec 7 (it has no `Compression` variant to name it).
#[test]
fn oversized_tags_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    for cfg in [
        ColumnFamilyConfig {
            vlog_dictionary_bytes: (64 << 20) + 1,
            ..ColumnFamilyConfig::default()
        },
        ColumnFamilyConfig {
            vlog_group_bytes: (64 << 20) + 1,
            ..ColumnFamilyConfig::default()
        },
    ] {
        let e = db.create_column_family("x", cfg).unwrap_err();
        assert_eq!(e.kind(), "invalid_args", "{e}");
    }
    assert_eq!(
        db.format_capabilities() & CAPS_VLOG_EXTRAS,
        0,
        "nothing taken"
    );
    db.close().unwrap();
}

/// A scan decompresses each group once even with no block cache (the
/// per-thread last-group slot), while the frames it reads stay one per group
/// rather than one per member.
#[test]
fn a_scan_decompresses_each_group_once() {
    let dir = tempfile::tempdir().unwrap();
    let data: Data = (0..64u32)
        .map(|i| (format!("k{i:04}").into_bytes(), doc(i, 500)))
        .collect();
    let klog = write(
        dir.path(),
        "g",
        wopts(Layout::Base, Compression::Zstd, grouped(4096)),
        &data,
    );
    let r = open_with(&klog, 0, 0).unwrap();
    let scope = ondadb::perf::enter();
    assert_eq!(scan(&r).unwrap(), data);
    let p = scope.finish();
    // 64 values of 500 bytes in 4 KiB groups: 8 per group, 8 groups.
    assert_eq!(p.vlog_reads, 8, "{p:?}");
}

/// The klog offset of the 8-byte vlog pointer of `key`'s entry in the first
/// data block of a base-layout, codec-0 table.
fn pointer_at(klog_bytes: &[u8], key: &[u8]) -> usize {
    let at = klog_bytes
        .windows(key.len())
        .position(|w| w == key)
        .expect("the key is in the first block");
    at + key.len()
}

/// Point `key`'s entry at vlog offset `off`, resealing the first block's CRC.
fn repoint(klog: &Path, key: &[u8], off: u64) {
    let mut b = std::fs::read(klog).unwrap();
    assert_eq!(b[0], 0, "a raw first block");
    let p = pointer_at(&b, key);
    b[p..p + 8].copy_from_slice(&off.to_le_bytes());
    let stored = u32_at(&b, 1) as usize;
    let crc = checksum(&b[13..13 + stored]);
    b[9..13].copy_from_slice(&crc.to_le_bytes());
    std::fs::write(klog, b).unwrap();
}

/// Values and groups are cached in different domains, so a pointer that
/// names the wrong kind of frame misses the other kind's cache entry and
/// meets the frame itself, which refuses it: never a slice of a cached value
/// served as a group member, and never an assertion on a length mismatch.
#[test]
fn a_pointer_at_the_wrong_kind_of_frame_never_hits_the_other_cache() {
    let dir = tempfile::tempdir().unwrap();
    let (klog, data) = grouped_table(dir.path(), "both");
    // key 1 is grouped (its group frame is at 32); key 7 is ungrouped.
    let raw = std::fs::read(&klog).unwrap();
    let value_frame = u64_at(&raw, pointer_at(&raw, b"key/000007"));
    assert!(value_frame > 32);
    let get = |r: &Arc<Reader>, k: &[u8]| r.get(k, u64::MAX, 0);

    // A grouped pointer at a value frame that is in the value cache.
    let a = dir.path().join("a.klog");
    std::fs::copy(&klog, &a).unwrap();
    std::fs::copy(vlog_of(&klog), vlog_of(&a)).unwrap();
    repoint(&a, b"key/000001", value_frame);
    let r = open_with(&a, 64 << 20, 1 << 20).unwrap();
    let (v, ..) = get(&r, b"key/000007").unwrap();
    assert_eq!(
        v.as_deref(),
        Some(data[7].1.as_slice()),
        "cached as a value"
    );
    let e = get(&r, b"key/000001").expect_err("a group read of a value frame");
    assert_eq!(e.kind(), "corruption", "{e}");

    // An ungrouped pointer at a group frame that is in the group cache.
    let b = dir.path().join("b.klog");
    std::fs::copy(&klog, &b).unwrap();
    std::fs::copy(vlog_of(&klog), vlog_of(&b)).unwrap();
    repoint(&b, b"key/000007", 32);
    let r = open_with(&b, 64 << 20, 1 << 20).unwrap();
    let (v, ..) = get(&r, b"key/000001").unwrap();
    assert_eq!(
        v.as_deref(),
        Some(data[1].1.as_slice()),
        "the group is cached"
    );
    let e = get(&r, b"key/000007").expect_err("a value read of a group frame");
    assert_eq!(e.kind(), "corruption", "{e}");
}

/// Attach admits a table only if the database's word holds its footer word
/// (spec § Attach, step 3): a part whose `.vlog` uses groups or a dictionary
/// is refused as `UnsupportedFormat` by a database without the bit, before
/// anything is copied, and attaches once the bit is enabled.
#[test]
fn attach_refuses_a_part_using_a_bit_the_database_lacks() {
    for (name, bit) in [
        ("groups", CAP_VLOG_GROUPS_PER_TABLE),
        ("dict", CAP_VLOG_DICTIONARIES),
    ] {
        let part = tempfile::tempdir().unwrap();
        let data = entries(80);
        let vlog = if bit == CAP_VLOG_GROUPS_PER_TABLE {
            grouped(4096)
        } else {
            ValueFileOptions {
                group_bytes: 0,
                dictionary: Some(trained(4096)),
            }
        };
        let klog = write(
            part.path(),
            "1",
            wopts(Layout::Base, Compression::Zstd, vlog),
            &data,
        );
        assert_eq!(footer_caps(&klog) & CAPS_VLOG_EXTRAS, bit, "{name}");

        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db
            .create_column_family("docs", ColumnFamilyConfig::default())
            .unwrap();
        assert_eq!(db.format_capabilities() & CAPS_VLOG_EXTRAS, 0);
        let e = db.attach_part(&cf, part.path()).unwrap_err();
        assert_eq!(e.kind(), "unsupported_format", "{name}: {e}");
        assert!(
            all_klogs(dir.path()).is_empty(),
            "{name}: nothing was copied"
        );

        // Same lineage: the part's sequences (1..=80) are below the
        // database's visible sequence.
        for i in 0..100u32 {
            db.put(&cf, format!("other/{i}").as_bytes(), b"x", Duration::ZERO)
                .unwrap();
        }
        db.enable_format_capabilities(bit).unwrap();
        db.attach_part(&cf, part.path()).unwrap();
        for (k, v) in &data {
            assert_eq!(&db.get(&cf, k).unwrap(), v, "{name}");
        }
        db.close().unwrap();
    }
}
