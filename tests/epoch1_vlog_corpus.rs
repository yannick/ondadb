//! The frozen corpus of 0.24's value-file extras (row V2): per-table `.vlog`
//! files with a dictionary and with compression groups, and grouped klogs in
//! all three entry layouts. wavesdb vendors `tests/fixtures/epoch1-vlog/`.
//!
//! | Files | What |
//! |---|---|
//! | `groups-base.{klog,vlog}` | base entries, codec-0 groups (`0x08` in the flags byte) |
//! | `groups-extended.{klog,vlog}` | extended entries, codec-0 groups (`0x08` in the modifier word) |
//! | `groups-delta.{klog,vlog}` | prefix-delta entries, codec-0 groups |
//! | `dict.{klog,vlog}` | base entries, zstd values coded with the file's dictionary (codec 7) |
//! | `dict-groups.{klog,vlog}` | extended entries, codec-7 groups and codec-7 values |
//! | `dict.zdict` | the dictionary both `dict*` files embed, as its raw bytes |
//! | `expected.tsv` | every entry: `key \t seq \t kind \t ttl \t hex(value)` |
//!
//! The three `groups-*` variants hold no compressed byte, so the live encoder
//! must reproduce them exactly. The `dict*` variants hold zstd frames, whose
//! bytes belong to the libzstd version that wrote them: they are frozen,
//! decoded by hand and read back, never regenerated in a test.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use ondadb::cache::{BlockCache, FileCache};
use ondadb::comparator::default_comparator;
use ondadb::config::Compression;
use ondadb::encoding::checksum;
use ondadb::format::{
    CAP_EXTENDED_RECORDS, CAP_PREFIX_DELTA, CAP_VLOG_DICTIONARIES, CAP_VLOG_GROUPS_PER_TABLE,
};
use ondadb::sst::{Reader, ValueFileOptions, Writer, WriterOptions};
use ondadb::storage::LocalStorage;
use ondadb::value_file::VlogDictionary;

fn fixture_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/epoch1-vlog")
}

fn fixture(name: &str) -> Vec<u8> {
    let path = fixture_dir().join(name);
    std::fs::read(&path).unwrap_or_else(|e| panic!("missing fixture {}: {e}", path.display()))
}

fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}

fn uvarint(b: &[u8], mut p: usize) -> (u64, usize) {
    let start = p;
    let (mut value, mut shift) = (0u64, 0u32);
    loop {
        let byte = b[p];
        p += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return (value, p - start);
        }
        shift += 7;
    }
}

// ---- generator ------------------------------------------------------------------

/// `(key, value, seq, ttl, kind)`.
type Entry = (Vec<u8>, Vec<u8>, u64, i64, u64);

/// A schema-sharing record of exactly `len` bytes.
fn record(i: u32, len: usize) -> Vec<u8> {
    let mut s = format!(
        "{{\"order\":{i},\"customer\":\"c-{:03}\",\"items\":[",
        i % 13
    );
    let mut j = 0;
    while s.len() < len {
        s.push_str(&format!(
            "{{\"sku\":\"s-{:02}\",\"qty\":{}}},",
            (i + j) % 17,
            j % 4
        ));
        j += 1;
    }
    s.truncate(len);
    s.into_bytes()
}

/// Inline values, deletes, groupable vlog values (with and without a TTL) and
/// vlog values too large to group, under one tenant prefix so prefix-delta
/// keys share bytes.
fn entries() -> Vec<Entry> {
    (0..48u32)
        .map(|i| {
            let key = format!("order/{i:05}").into_bytes();
            let seq = u64::from(i) + 1;
            match i % 8 {
                0 => (
                    key,
                    format!("inline-{i}").into_bytes(),
                    seq,
                    0,
                    ondadb::format::KIND_PUT,
                ),
                1 => (key, Vec::new(), seq, 0, ondadb::format::KIND_DELETE),
                6 => (key, record(i, 700), seq, 0, ondadb::format::KIND_PUT),
                7 => (
                    key,
                    record(i, 200),
                    seq,
                    1_900_000_000_000_000_000,
                    ondadb::format::KIND_PUT,
                ),
                n => (
                    key,
                    record(i, 100 + 60 * n as usize),
                    seq,
                    0,
                    ondadb::format::KIND_PUT,
                ),
            }
        })
        .collect()
}

/// Group target: a value of at most 512 bytes is grouped; the 700-byte ones
/// are not.
const GROUP_BYTES: usize = 1024;

fn options(
    extended: bool,
    delta: bool,
    compression: Compression,
    vlog: ValueFileOptions,
) -> WriterOptions {
    WriterOptions {
        compression,
        compression_rules: Vec::new(),
        cmp: default_comparator(),
        enable_bloom: false,
        bloom_fpr: None,
        klog_value_threshold: 64,
        block_size: 1024,
        expected_entries: 64,
        use_btree: false,
        restart_interval: 4,
        extended_entries: extended,
        prefix_delta: delta,
        vlog,
    }
}

fn dictionary() -> Arc<VlogDictionary> {
    VlogDictionary::from_trained(fixture("dict.zdict")).unwrap()
}

/// `(name, options)` of every variant; `None` options mean frozen.
fn variants(dict: Option<Arc<VlogDictionary>>) -> Vec<(&'static str, WriterOptions)> {
    let groups = || ValueFileOptions {
        group_bytes: GROUP_BYTES,
        dictionary: None,
    };
    let mut v = vec![
        (
            "groups-base",
            options(false, false, Compression::None, groups()),
        ),
        (
            "groups-extended",
            options(true, false, Compression::None, groups()),
        ),
        (
            "groups-delta",
            options(true, true, Compression::None, groups()),
        ),
    ];
    if let Some(d) = dict {
        v.push((
            "dict",
            options(
                false,
                false,
                Compression::Zstd,
                ValueFileOptions {
                    group_bytes: 0,
                    dictionary: Some(d.clone()),
                },
            ),
        ));
        v.push((
            "dict-groups",
            options(
                true,
                false,
                Compression::Zstd,
                ValueFileOptions {
                    group_bytes: GROUP_BYTES,
                    dictionary: Some(d),
                },
            ),
        ));
    }
    v
}

fn write(dir: &Path, name: &str, opts: WriterOptions) {
    let klog = dir.join(format!("{name}.klog"));
    let mut w = Writer::new(klog.to_str().unwrap(), opts).unwrap();
    for (k, v, seq, ttl, kind) in entries() {
        w.add(&k, &v, seq, ttl, kind).unwrap();
    }
    w.finish().unwrap();
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn expected_tsv() -> String {
    entries()
        .iter()
        .map(|(k, v, seq, ttl, kind)| {
            format!(
                "{}\t{seq}\t{kind}\t{ttl}\t{}\n",
                String::from_utf8_lossy(k),
                hex(v)
            )
        })
        .collect()
}

const REPRODUCIBLE: &[&str] = &[
    "groups-base.klog",
    "groups-base.vlog",
    "groups-extended.klog",
    "groups-extended.vlog",
    "groups-delta.klog",
    "groups-delta.vlog",
];

#[test]
#[ignore = "regenerates committed fixtures; run manually for a reviewed format change"]
fn regenerate_epoch1_vlog_fixtures() {
    let dir = fixture_dir();
    std::fs::create_dir_all(&dir).unwrap();
    // The dictionary is trained once and kept: the `dict*` files embed it.
    if !dir.join("dict.zdict").exists() {
        let samples: Vec<Vec<u8>> = (0..600).map(|i| record(i, 300)).collect();
        let d = zstd::dict::from_samples(&samples, 2048).unwrap();
        std::fs::write(dir.join("dict.zdict"), d).unwrap();
    }
    for (name, opts) in variants(Some(dictionary())) {
        write(&dir, name, opts);
    }
    std::fs::write(dir.join("expected.tsv"), expected_tsv()).unwrap();
}

/// The live encoder reproduces every byte of the codec-0 variants, and the
/// expected entries are the generator's.
#[test]
fn the_encoder_reproduces_the_grouped_corpus() {
    let tmp = tempfile::tempdir().unwrap();
    for (name, opts) in variants(None) {
        write(tmp.path(), name, opts);
    }
    for name in REPRODUCIBLE {
        let produced = std::fs::read(tmp.path().join(name)).unwrap();
        let committed = fixture(name);
        assert_eq!(produced.len(), committed.len(), "{name}: length moved");
        let diff = produced.iter().zip(&committed).position(|(a, b)| a != b);
        assert_eq!(diff, None, "{name}: bytes diverge at offset {diff:?}");
    }
    assert_eq!(
        String::from_utf8(fixture("expected.tsv")).unwrap(),
        expected_tsv()
    );
}

// ---- hand decoding --------------------------------------------------------------

#[test]
fn footers_declare_the_bits_their_bytes_use() {
    for (name, caps) in [
        ("groups-base", CAP_VLOG_GROUPS_PER_TABLE),
        (
            "groups-extended",
            CAP_EXTENDED_RECORDS | CAP_VLOG_GROUPS_PER_TABLE,
        ),
        (
            "groups-delta",
            CAP_EXTENDED_RECORDS | CAP_PREFIX_DELTA | CAP_VLOG_GROUPS_PER_TABLE,
        ),
        ("dict", CAP_VLOG_DICTIONARIES),
        (
            "dict-groups",
            CAP_EXTENDED_RECORDS | CAP_VLOG_DICTIONARIES | CAP_VLOG_GROUPS_PER_TABLE,
        ),
    ] {
        let b = fixture(&format!("{name}.klog"));
        let f = &b[b.len() - 96..];
        assert_eq!(&f[88..96], b"YOLOST01");
        assert_eq!(u32_at(f, 80), checksum(&f[..80]), "{name}");
        assert_eq!(u64_at(f, 56), caps, "{name}: capability word");
    }
}

/// The 32-byte headers, rewritten at seal: flags, `dict_off`, `dict_len`,
/// CRC; then the frame each one names.
#[test]
fn vlog_headers_and_first_frames_decode_by_hand() {
    let dict = fixture("dict.zdict");
    assert_eq!(&dict[..4], &[0x37, 0xA4, 0x30, 0xEC], "RFC 8878 magic");
    assert_ne!(u32_at(&dict, 4), 0, "a non-zero dictionary id");
    for (name, flags) in [
        ("groups-base", 2u32),
        ("groups-extended", 2),
        ("groups-delta", 2),
        ("dict", 1),
        ("dict-groups", 3),
    ] {
        let v = fixture(&format!("{name}.vlog"));
        assert_eq!(&v[..8], b"YOLODBVL");
        assert_eq!(u32_at(&v, 8), 1, "{name}: version");
        assert_eq!(u32_at(&v, 12), flags, "{name}: flags");
        assert_eq!(u32_at(&v, 28), checksum(&v[..28]), "{name}: header crc");
        let mut first = 32;
        if flags & 1 != 0 {
            assert_eq!(u64_at(&v, 16), 32, "{name}: the dictionary frame is first");
            assert_eq!(u32_at(&v, 24) as usize, dict.len(), "{name}: dict_len");
            assert_eq!(u32_at(&v, 32), checksum(&dict), "{name}: dictionary crc");
            assert_eq!(
                u32_at(&v, 36) as usize,
                dict.len(),
                "{name}: frame dict_len"
            );
            assert_eq!(&v[40..40 + dict.len()], &dict[..], "{name}");
            first = 40 + dict.len();
        } else {
            assert_eq!(&v[16..28], &[0u8; 12], "{name}: no dictionary, zero bytes");
        }
        // The first value lands at the first frame; key 2 is grouped and key
        // 6 is not, so a grouped file starts with a group frame.
        if flags & 2 != 0 {
            // crc | codec | stored_len | raw_len | stored
            let codec = v[first + 4];
            let stored = u32_at(&v, first + 5) as usize;
            let raw = u32_at(&v, first + 9) as usize;
            assert!(stored > 0 && stored <= raw && raw <= 64 << 20, "{name}");
            assert_eq!(
                u32_at(&v, first),
                checksum(&v[first + 13..first + 13 + stored]),
                "{name}"
            );
            if flags & 1 != 0 {
                assert_eq!(codec, 7, "{name}: a codec-7 group");
            } else {
                assert_eq!((codec, stored), (0, raw), "{name}: a raw group");
                // The payload is the members' raw bytes, concatenated: keys 2..=4 (220 + 280 + 340
                // bytes; key 5's 400 would pass the 1 KiB target).
                let want: Vec<u8> = entries()[2..5].iter().flat_map(|e| e.1.clone()).collect();
                assert_eq!(raw, want.len(), "{name}: the first group holds keys 2..=4");
                assert_eq!(&v[first + 13..first + 13 + raw], &want[..], "{name}");
            }
        } else {
            assert_eq!(v[first + 4], 7, "{name}: a codec-7 value frame");
        }
    }
}

/// The first grouped entry of each layout, by hand: the grouped flag (in the
/// flags byte or the modifier word), the pointer to the first group frame,
/// and the in-group offset 0.
#[test]
fn grouped_entries_decode_by_hand() {
    for (name, layout) in [
        ("groups-base", 0),
        ("groups-extended", 1),
        ("groups-delta", 2),
    ] {
        let b = fixture(&format!("{name}.klog"));
        assert_eq!(b[0], 0, "codec 0 block");
        let raw_len = u32_at(&b, 5) as usize;
        let block = &b[13..13 + raw_len];
        let count = u32_at(block, block.len() - 4) as usize;
        let e = &block[..block.len() - 4 - 4 * count];
        // Skip entries 0 (inline) and 1 (delete) by decoding generically.
        let mut p = 0;
        let mut prev_key: Vec<u8> = Vec::new();
        for i in 0..3 {
            let (fl, n) = if layout == 0 {
                (u64::from(e[p]), 1)
            } else {
                let (kind, a) = uvarint(e, p);
                let (mods, c) = uvarint(e, p + a);
                let _ = kind;
                (mods, a + c)
            };
            p += n;
            let (klen, shared) = if layout == 2 {
                let (shared, a) = uvarint(e, p);
                p += a;
                let (suffix, c) = uvarint(e, p);
                p += c;
                (suffix as usize, shared as usize)
            } else {
                let (k, a) = uvarint(e, p);
                p += a;
                (k as usize, 0)
            };
            let (vlen, a) = uvarint(e, p);
            p += a;
            let (_seq, a) = uvarint(e, p);
            p += a;
            if fl & 0x02 != 0 {
                let (_, a) = uvarint(e, p);
                p += a;
            }
            let mut key = prev_key[..shared].to_vec();
            key.extend_from_slice(&e[p..p + klen]);
            p += klen;
            prev_key = key.clone();
            if i < 2 {
                // Entry 0 inline, entry 1 a delete: no pointer.
                assert_eq!(fl & 0x0C, 0, "{name}: entry {i}");
                if i == 0 {
                    p += vlen as usize;
                }
                continue;
            }
            assert_eq!(key, b"order/00002", "{name}");
            assert_eq!(fl & 0x0C, 0x0C, "{name}: HAS_VLOG | VLOG_GROUPED");
            assert_eq!(
                vlen as usize,
                entries()[2].1.len(),
                "{name}: the member's raw length"
            );
            assert_eq!(
                u64_at(e, p),
                32,
                "{name}: vlog_off names the first group frame"
            );
            assert_eq!(uvarint(e, p + 8), (0, 1), "{name}: in_group_off 0");
        }
    }
}

/// Every variant reads back through the production reader, by scan and by
/// point read, to `expected.tsv`.
#[test]
fn every_variant_reads_back() {
    let tsv = String::from_utf8(fixture("expected.tsv")).unwrap();
    let rows: Vec<Vec<&str>> = tsv.lines().map(|l| l.split('\t').collect()).collect();
    let unhex = |s: &str| -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    };
    let tmp = tempfile::tempdir().unwrap();
    for name in [
        "groups-base",
        "groups-extended",
        "groups-delta",
        "dict",
        "dict-groups",
    ] {
        let klog = tmp.path().join(format!("{name}.klog"));
        std::fs::write(&klog, fixture(&format!("{name}.klog"))).unwrap();
        std::fs::write(
            klog.with_extension("vlog"),
            fixture(&format!("{name}.vlog")),
        )
        .unwrap();
        let r = Reader::open(
            klog.to_str().unwrap(),
            LocalStorage::new(Arc::new(FileCache::new(4)), cfg!(feature = "mmap-reads")),
            Arc::new(BlockCache::new(1 << 20)),
            1,
            default_comparator(),
            0,
        )
        .unwrap();
        let mut it = r.iter();
        it.seek_to_first();
        for row in &rows {
            assert!(it.valid(), "{name}");
            assert_eq!(it.user_key(), row[0].as_bytes(), "{name}");
            assert_eq!(it.seq().to_string(), row[1], "{name}");
            assert_eq!(it.kind().to_string(), row[2], "{name}");
            assert_eq!(it.ttl().to_string(), row[3], "{name}");
            if !it.is_tombstone() {
                assert_eq!(it.value().unwrap(), unhex(row[4]), "{name}: {}", row[0]);
                let (v, ..) = r.get(row[0].as_bytes(), u64::MAX, 0).unwrap();
                assert_eq!(v.unwrap(), unhex(row[4]), "{name}: point read {}", row[0]);
            }
            it.next();
        }
        assert!(!it.valid(), "{name}: extra entries");
    }
}
