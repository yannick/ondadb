//! The ondaDB directory corpus (plan C step 2c): whole databases exactly as
//! ondaDB writes them, for the other engine's read-only open.
//!
//! `tests/fixtures/ondadb-dirs/` is committed to git and vendored by wavesdb,
//! whose reader of ondaDB directories must scan every family to the same
//! answer. It is the mirror of `tests/fixtures/wavesdb-epoch1/`: each fixture
//! is `db/` (the directory, LOCK removed), `meta.json` (writer, layout,
//! whether it crashed, the containers it must hold) and `expected.json`
//! (every family's scan as the writer read it: the row count, the first and
//! last key, and the SHA-256 of `hex(key)=hex(value)\n` over the whole scan,
//! wavesdb's `digestScan`). `SHA256SUMS` pins the bytes.
//!
//! - `percf-caps`: the per-family layout with every capability it can use —
//!   extended records, merge operands, range deletes, prefix-delta blocks and
//!   the edit log — a reverse and an int64 comparator, a merge operator,
//!   single deletes, TTLs, entities, values in per-table `.vlog` files and a
//!   codec per family. Stopped without a close, its last round committed from
//!   several threads, so the WAL tail is spread over the stripes `.s1`-`.s3`.
//! - `percf-plain`: no capability at all — legacy flag-byte WAL records,
//!   base-format tables, no edit log — closed.
//! - `unified`: the unified layout with range deletes, closed.
//! - `unified-prepared`: the unified layout with 3.2 prepared transactions —
//!   committed (one in a flushed generation, so its decision outlives its
//!   prepare), aborted and one left undecided, whose writes a reader must not
//!   show — stopped without a close, striped.
//! - `unified-prepared-ranges`: the same shape under
//!   `CAP_PREPARED_RANGE_DELETES` — every prepare holds range deletes between
//!   point writes: committed (one in a flushed generation), aborted and one
//!   left undecided, whose spans a reader must keep reserved and whose
//!   decision either engine may make.
//!
//! The bytes are not reproducible (file ids, nonces and stripe placement
//! follow the run), so the generator is not a golden test: regenerate with
//! `ONDADB_DIR_FIXTURES=1 cargo test --test ondadb_dir_fixtures -- --ignored`
//! only for a reviewed format change, then re-vendor wavesdb's copy.
//! `ONDADB_DIR_FIXTURES=<fixture name>` writes that one fixture and leaves the
//! others byte-identical — how a new fixture is added, since the older ones
//! are frozen as the release that wrote them left them (`unified-prepared`
//! predates the replay floor on purpose).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ondadb::config::{ColumnFamilyConfig, Compression, SyncMode};
use ondadb::entity::EntityColumn;
use ondadb::format::{
    CAP_EXTENDED_RECORDS, CAP_MANIFEST_EDITS, CAP_MERGE_OPERANDS, CAP_PREFIX_DELTA,
    CAP_PREPARED_RANGE_DELETES, CAP_RANGE_DELETES, CAP_TXN_DECISIONS, CAP_WAL_FLOOR,
};
use ondadb::{ColumnFamily, Options, DB};
use sha2::{Digest, Sha256};

const FIXTURES: &[&str] = &[
    "percf-caps",
    "percf-plain",
    "unified",
    "unified-prepared",
    "unified-prepared-ranges",
];

fn fixture_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ondadb-dirs")
}

/// The merge operator the `merged` family is written with: the operands
/// concatenated onto the base, as wavesdb's fixture `fixture.append` does.
#[derive(Debug)]
struct Append;

impl ondadb::MergeOperator for Append {
    fn name(&self) -> &str {
        "fixture.append"
    }

    fn full_merge(&self, _key: &[u8], existing: Option<&[u8]>, operands: &[&[u8]]) -> Result<Vec<u8>, String> {
        let mut out = existing.unwrap_or_default().to_vec();
        for o in operands {
            out.extend_from_slice(o);
        }
        Ok(out)
    }
}

fn options(dir: &Path, unified: bool) -> Options {
    let mut o = Options::new(dir.to_str().unwrap());
    o.merge_fns = vec![Arc::new(Append)];
    o.num_compaction_threads = 1;
    o.unified_memtable = unified;
    // Not Full: a Full WAL is a single stripe, and the crashed fixtures exist
    // to spread their tails over all four.
    o.unified_memtable_sync_mode = SyncMode::None;
    o
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Every family's scan at the latest snapshot, as (hex key, hex value) rows.
fn scan_all(db: &DB) -> BTreeMap<String, Vec<(String, String)>> {
    let snap = db.snapshot();
    let mut out = BTreeMap::new();
    for name in db.list_column_families() {
        let cf = db.get_column_family(&name).unwrap();
        let mut it = snap.new_iterator(&cf);
        it.seek_to_first();
        let mut rows = Vec::new();
        while it.valid() {
            rows.push((hex(it.key()), hex(it.value())));
            it.next();
        }
        assert!(it.err().is_none(), "{name}: {:?}", it.err());
        out.insert(name, rows);
    }
    out
}

/// `expected.json` for a scan, byte for byte: families in name order, one
/// space of indent per level, as wavesdb's `e1WriteJSON` writes its own.
fn render_expected(scan: &BTreeMap<String, Vec<(String, String)>>) -> String {
    let mut s = String::from("{\n");
    for (i, (name, rows)) in scan.iter().enumerate() {
        let mut h = Sha256::new();
        for (k, v) in rows {
            h.update(format!("{k}={v}\n"));
        }
        let (first, last) = match (rows.first(), rows.last()) {
            (Some(f), Some(l)) => (f.0.as_str(), l.0.as_str()),
            _ => ("", ""),
        };
        let sep = if i + 1 == scan.len() { "" } else { "," };
        write!(
            s,
            " \"{name}\": {{\n  \"rows\": {},\n  \"first\": \"{first}\",\n  \"last\": \"{last}\",\n  \"sha256\": \"{}\"\n }}{sep}\n",
            rows.len(),
            hex(&h.finalize())
        )
        .unwrap();
    }
    s.push_str("}\n");
    s
}

struct Meta {
    unified: bool,
    crashed: bool,
    containers: &'static [&'static str],
}

fn render_meta(m: &Meta, writer: &str) -> String {
    let containers: Vec<String> = m.containers.iter().map(|c| format!("  \"{c}\"")).collect();
    format!(
        "{{\n \"writer\": \"{writer}\",\n \"unified\": {},\n \"crashed\": {},\n \"containers\": [\n{}\n ]\n}}\n",
        m.unified,
        m.crashed,
        containers.join(",\n")
    )
}

/// A value large enough for the table's `.vlog`, distinct per (round, i).
fn big_value(round: usize, i: usize) -> Vec<u8> {
    let mut v = format!("{round}.{i}:").into_bytes();
    let words = ["alpha ", "bravo ", "charlie ", "delta ", "echo ", "foxtrot "];
    let mut n = round * 7919 + i;
    while v.len() < 700 + i % 300 {
        v.extend_from_slice(words[n % words.len()].as_bytes());
        n = n.wrapping_mul(2_654_435_761).wrapping_add(1) >> 3;
    }
    v
}

const CENTURY: Duration = Duration::from_secs(100 * 365 * 24 * 3600);

fn family(db: &DB, name: &str, cfg: ColumnFamilyConfig) -> Arc<ColumnFamily> {
    db.create_column_family(name, cfg).unwrap()
}

fn cfg(compression: Compression, sync: SyncMode) -> ColumnFamilyConfig {
    ColumnFamilyConfig {
        compression,
        compression_per_level: Vec::new(),
        sync_mode: sync,
        ..ColumnFamilyConfig::default()
    }
}

/// One round of per-family writes, on the calling thread.
fn percf_round(db: &DB, fams: &[Arc<ColumnFamily>], round: usize, keys: std::ops::Range<usize>, caps: bool) {
    let (plain, num) = (&fams[0], &fams[1]);
    for i in keys {
        let k = format!("key{i:05}").into_bytes();
        let v = if i % 2 == 0 { big_value(round, i) } else { format!("value-{round}-{i}").into_bytes() };
        db.put(plain, &k, &v, Duration::ZERO).unwrap();
        let n = ((i as i64 - 100) * (round as i64 + 1)).to_be_bytes();
        db.put(num, &n, &v, Duration::ZERO).unwrap();
        if i % 7 == round {
            db.delete(plain, &k).unwrap();
        }
        if i % 11 == 0 {
            db.put(plain, format!("ttl{i:04}").as_bytes(), &v, CENTURY).unwrap();
        }
        if i % 31 == 0 {
            let cols = [EntityColumn::new("a", v[..8].to_vec()), EntityColumn::new("b", i.to_string())];
            db.put_entity(plain, format!("ent{i:04}").as_bytes(), &cols, Duration::ZERO).unwrap();
        }
        if caps {
            let (rev, merged) = (&fams[2], &fams[3]);
            db.put(rev, &k, &v, Duration::ZERO).unwrap();
            db.merge(merged, &k[..7], format!("+{round}.{i}").as_bytes()).unwrap();
        }
    }
}

fn gen_percf(dir: &Path, caps: bool) -> (Meta, BTreeMap<String, Vec<(String, String)>>) {
    let db = DB::open(options(dir, false)).unwrap();
    // The crashed fixture's WAL is striped; the closed one keeps Full.
    let sync = if caps { SyncMode::None } else { SyncMode::Full };
    if caps {
        db.enable_format_capabilities(
            CAP_EXTENDED_RECORDS | CAP_MERGE_OPERANDS | CAP_RANGE_DELETES | CAP_PREFIX_DELTA | CAP_MANIFEST_EDITS,
        )
        .unwrap();
    }
    let mut fams = vec![
        family(&db, "plain", ColumnFamilyConfig { klog_value_threshold: 256, ..cfg(Compression::Zstd, sync) }),
        family(
            &db,
            "num",
            ColumnFamilyConfig { comparator_name: "int64".into(), ..cfg(Compression::Snappy, sync) },
        ),
    ];
    if caps {
        fams.push(family(
            &db,
            "rev",
            ColumnFamilyConfig {
                comparator_name: "reverse".into(),
                enable_prefix_delta_keys: true,
                ..cfg(Compression::Lz4, sync)
            },
        ));
        fams.push(family(
            &db,
            "merged",
            ColumnFamilyConfig { merge_operator_name: Some("fixture.append".into()), ..cfg(Compression::Flate, sync) },
        ));
    }
    let rounds = if caps { 3 } else { 2 };
    for round in 0..rounds {
        let last = round + 1 == rounds;
        if last && caps {
            // The tail: four threads, so ondaDB hands each its own stripe.
            std::thread::scope(|s| {
                for t in 0..4 {
                    let (db, fams) = (&db, &fams);
                    s.spawn(move || percf_round(db, fams, round, t * 50..t * 50 + 50, true));
                }
            });
        } else {
            percf_round(&db, &fams, round, 0..200, caps);
        }
        let mut txn = db.begin();
        txn.single_delete(&fams[0], format!("key{:05}", 10 + round).as_bytes()).unwrap();
        txn.commit().unwrap();
        if caps {
            let (lo, hi) = (format!("key{:05}", 50 + round * 40), format!("key{:05}", 60 + round * 40));
            db.delete_range(&fams[0], lo.as_bytes(), hi.as_bytes()).unwrap();
        }
        if last {
            break;
        }
        for cf in &fams {
            db.flush_memtable(cf).unwrap();
        }
        if round == 0 {
            for cf in &fams {
                db.compact(cf).unwrap();
            }
        }
    }
    let scan = scan_all(&db);
    if caps {
        db.sync_wal().unwrap();
        // No close: the WAL tail is what a crash leaves.
        std::mem::forget(db);
        (
            Meta {
                unified: false,
                crashed: true,
                containers: &["YOLODBMF", "YOLODBED", "YOLOST01", "YOLODBVL", "YOLODBWL", "wal-tail", "wal-stripe"],
            },
            scan,
        )
    } else {
        db.close().unwrap();
        (Meta { unified: false, crashed: false, containers: &["YOLODBMF", "YOLOST01", "YOLODBVL", "YOLODBWL"] }, scan)
    }
}

fn txn_id(name: &str) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[..name.len()].copy_from_slice(name.as_bytes());
    id
}

fn gen_unified(dir: &Path, prepared: bool) -> (Meta, BTreeMap<String, Vec<(String, String)>>) {
    let db = DB::open(options(dir, true)).unwrap();
    let mut caps = CAP_EXTENDED_RECORDS | CAP_RANGE_DELETES | CAP_MANIFEST_EDITS;
    if prepared {
        caps |= CAP_TXN_DECISIONS;
    }
    db.enable_format_capabilities(caps).unwrap();
    let x = family(&db, "x", ColumnFamilyConfig::default());
    let y = family(&db, "y", ColumnFamilyConfig::default());
    for round in 0..2 {
        let write = |range: std::ops::Range<usize>| {
            for i in range {
                let k = format!("u{i:04}").into_bytes();
                let v = if i % 13 == 0 { big_value(round, i) } else { format!("v{round}-{i}").into_bytes() };
                db.put(&x, &k, &v, Duration::ZERO).unwrap();
                db.put(&y, &k, &v, Duration::ZERO).unwrap();
            }
        };
        if round == 1 && prepared {
            std::thread::scope(|s| {
                for t in 0..4 {
                    let write = &write;
                    s.spawn(move || write(t * 40..t * 40 + 40));
                }
            });
        } else {
            write(0..160);
        }
        let (lo, hi) = (format!("u{:04}", 20 + round * 30), format!("u{:04}", 30 + round * 30));
        db.delete_range(&x, lo.as_bytes(), hi.as_bytes()).unwrap();
        if prepared {
            let mut txn = db.begin();
            txn.put(&x, format!("prepared{round}").as_bytes(), b"committed", Duration::ZERO).unwrap();
            txn.put(&y, format!("prepared{round}").as_bytes(), b"committed", Duration::ZERO).unwrap();
            let id = txn_id(&format!("fixture-{round}"));
            txn.prepare(&id).unwrap();
            db.commit_prepared(&id).unwrap();
            let mut txn = db.begin();
            txn.put(&x, format!("aborted{round}").as_bytes(), b"never-visible", Duration::ZERO).unwrap();
            let id = txn_id(&format!("aborted-{round}"));
            txn.prepare(&id).unwrap();
            db.abort_prepared(&id).unwrap();
        }
        if round == 0 {
            // DB::flush_memtable rotates only the family's own memtable, which
            // the unified layout leaves empty; seal the shared one instead.
            db.rotate_unified_for_tests();
            while db.pending_flushes_for_tests() > 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
    if !prepared {
        let scan = scan_all(&db);
        db.close().unwrap();
        return (
            Meta { unified: true, crashed: false, containers: &["YOLODBMF", "YOLODBED", "YOLOST01", "YOLODBVL", "YOLODBWL"] },
            scan,
        );
    }
    // An undecided prepare: its writes are invisible to the scan, and a
    // reader must keep them so.
    let mut txn = db.begin();
    txn.put(&x, b"undecided", b"never-visible", Duration::ZERO).unwrap();
    txn.delete(&y, b"u0001").unwrap();
    txn.prepare(&txn_id("undecided")).unwrap();
    let scan = scan_all(&db);
    db.sync_wal().unwrap();
    std::mem::forget(db);
    (
        Meta {
            unified: true,
            crashed: true,
            containers: &["YOLODBMF", "YOLODBED", "YOLOST01", "YOLODBVL", "YOLODBWL", "wal-tail", "wal-stripe"],
        },
        scan,
    )
}

/// Keys only this round's prepares touch, so a range delete decided in a
/// flushed generation is still what the final scan shows: `r<round>-<i>`.
fn range_key(round: usize, i: usize) -> Vec<u8> {
    format!("r{round}-{i:02}").into_bytes()
}

/// `unified-prepared-ranges`: prepared transactions holding range deletes
/// (`CAP_PREPARED_RANGE_DELETES`, taken by the first of them), each between
/// point writes of its own transaction that it does not cover.
fn gen_unified_ranges(dir: &Path) -> (Meta, BTreeMap<String, Vec<(String, String)>>) {
    let db = DB::open(options(dir, true)).unwrap();
    db.enable_format_capabilities(
        CAP_EXTENDED_RECORDS | CAP_RANGE_DELETES | CAP_MANIFEST_EDITS | CAP_TXN_DECISIONS,
    )
    .unwrap();
    assert_eq!(db.format_capabilities() & CAP_PREPARED_RANGE_DELETES, 0);
    let x = family(&db, "x", ColumnFamilyConfig::default());
    let y = family(&db, "y", ColumnFamilyConfig::default());
    for round in 0..2 {
        let write = |range: std::ops::Range<usize>| {
            for i in range {
                let k = format!("u{i:04}").into_bytes();
                let v = if i % 13 == 0 { big_value(round, i) } else { format!("v{round}-{i}").into_bytes() };
                db.put(&x, &k, &v, Duration::ZERO).unwrap();
                db.put(&y, &k, &v, Duration::ZERO).unwrap();
            }
        };
        if round == 1 {
            std::thread::scope(|s| {
                for t in 0..4 {
                    let write = &write;
                    s.spawn(move || write(t * 40..t * 40 + 40));
                }
            });
        } else {
            write(0..160);
        }
        for i in 0..30 {
            db.put(&x, &range_key(round, i), format!("x{round}-{i}").as_bytes(), Duration::ZERO).unwrap();
            db.put(&y, &range_key(round, i), format!("y{round}-{i}").as_bytes(), Duration::ZERO).unwrap();
        }
        // Committed: a put, a range delete in each family, a put. Round 0's
        // is flushed below, so its decision outlives its prepare.
        let mut txn = db.begin();
        txn.put(&x, format!("prepared{round}-a").as_bytes(), b"committed", Duration::ZERO).unwrap();
        txn.delete_range(&x, &range_key(round, 3), &range_key(round, 9)).unwrap();
        txn.delete_range(&y, &range_key(round, 12), &range_key(round, 15)).unwrap();
        txn.put(&y, format!("prepared{round}-z").as_bytes(), b"committed", Duration::ZERO).unwrap();
        let id = txn_id(&format!("ranged-{round}"));
        txn.prepare(&id).unwrap();
        assert_ne!(db.format_capabilities() & CAP_PREPARED_RANGE_DELETES, 0, "taken by the first");
        db.commit_prepared(&id).unwrap();
        // Aborted: its span is never deleted.
        let mut txn = db.begin();
        txn.delete_range(&x, &range_key(round, 20), &range_key(round, 25)).unwrap();
        txn.put(&y, format!("aborted{round}").as_bytes(), b"never-visible", Duration::ZERO).unwrap();
        let id = txn_id(&format!("aborted-{round}"));
        txn.prepare(&id).unwrap();
        db.abort_prepared(&id).unwrap();
        if round == 0 {
            db.rotate_unified_for_tests();
            while db.pending_flushes_for_tests() > 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
    // An undecided prepare: a reader must show none of it and keep both spans
    // reserved; whoever decides it deletes `[r1-26, r1-29)` in x and
    // `[u0100, u0110)` in y, or nothing.
    let mut txn = db.begin();
    txn.delete_range(&x, &range_key(1, 26), &range_key(1, 29)).unwrap();
    txn.put(&x, b"undecided", b"never-visible", Duration::ZERO).unwrap();
    txn.delete_range(&y, b"u0100", b"u0110").unwrap();
    txn.prepare(&txn_id("undecided")).unwrap();
    let scan = scan_all(&db);
    db.sync_wal().unwrap();
    std::mem::forget(db);
    (
        Meta {
            unified: true,
            crashed: true,
            containers: &["YOLODBMF", "YOLODBED", "YOLOST01", "YOLODBVL", "YOLODBWL", "wal-tail", "wal-stripe"],
        },
        scan,
    )
}

fn walk(dir: &Path, root: &Path, out: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            walk(&path, root, out);
        } else {
            out.push(path.strip_prefix(root).unwrap().to_str().unwrap().replace('\\', "/"));
        }
    }
}

/// Which containers `dir` holds: an 8-byte magic at the head of `MANIFEST`,
/// `MANIFEST-EDITS`, a `.vlog` or a WAL stripe, `YOLOST01` at the tail of a
/// `.klog`; `wal-tail` for a stripe holding a frame past its 32-byte header,
/// `wal-stripe` when that stripe is not stripe 0.
fn containers(dir: &Path) -> std::collections::BTreeSet<&'static str> {
    let mut files = Vec::new();
    walk(dir, dir, &mut files);
    let mut found = std::collections::BTreeSet::new();
    for f in files {
        let b = std::fs::read(dir.join(&f)).unwrap();
        let base = f.rsplit('/').next().unwrap();
        let head = |m: &[u8]| b.len() >= 8 && &b[..8] == m;
        if base == "MANIFEST" && head(b"YOLODBMF") {
            found.insert("YOLODBMF");
        } else if base == "MANIFEST-EDITS" && head(b"YOLODBED") {
            found.insert("YOLODBED");
        } else if base.ends_with(".klog") && b.len() >= 8 && &b[b.len() - 8..] == b"YOLOST01" {
            found.insert("YOLOST01");
        } else if base.ends_with(".vlog") && head(b"YOLODBVL") {
            found.insert("YOLODBVL");
        } else if base.contains("wal-") && head(b"YOLODBWL") {
            found.insert("YOLODBWL");
            if b.len() > 32 {
                found.insert("wal-tail");
                if !base.ends_with(".log") {
                    found.insert("wal-stripe");
                }
            }
        }
    }
    found
}

fn sha256sums(root: &Path) -> String {
    let mut files = Vec::new();
    walk(root, root, &mut files);
    files.retain(|f| f != "SHA256SUMS");
    files.sort();
    let mut out = String::new();
    for f in files {
        writeln!(out, "{}  {f}", hex(&Sha256::digest(std::fs::read(root.join(&f)).unwrap()))).unwrap();
    }
    out
}

#[test]
#[ignore = "regenerates committed fixtures; run manually for a reviewed format change"]
fn regenerate_dir_corpus() {
    let Some(which) = std::env::var_os("ONDADB_DIR_FIXTURES") else {
        return;
    };
    // "1" is the whole corpus; a fixture's name is that fixture alone.
    let which = which.to_string_lossy().into_owned();
    assert!(
        which == "1" || FIXTURES.contains(&which.as_str()),
        "ONDADB_DIR_FIXTURES={which}: neither 1 nor one of {FIXTURES:?}"
    );
    let writer = format!("ondadb {}", env!("CARGO_PKG_VERSION"));
    let root = fixture_root();
    for name in FIXTURES {
        if which != "1" && which != *name {
            continue;
        }
        let dst = root.join(name);
        let _ = std::fs::remove_dir_all(&dst);
        let dir = dst.join("db");
        let (meta, scan) = match *name {
            "percf-caps" => gen_percf(&dir, true),
            "percf-plain" => gen_percf(&dir, false),
            "unified" => gen_unified(&dir, false),
            "unified-prepared" => gen_unified(&dir, true),
            "unified-prepared-ranges" => gen_unified_ranges(&dir),
            _ => unreachable!(),
        };
        let _ = std::fs::remove_file(dir.join("LOCK"));
        std::fs::write(dst.join("meta.json"), render_meta(&meta, &writer)).unwrap();
        std::fs::write(dst.join("expected.json"), render_expected(&scan)).unwrap();
        let found = containers(&dir);
        for c in meta.containers {
            assert!(found.contains(c), "{name}: holds no {c}");
        }
    }
    std::fs::write(root.join("SHA256SUMS"), sha256sums(&root)).unwrap();
}

/// Every file is listed in `SHA256SUMS` with its digest, and nothing else is.
#[test]
fn the_corpus_matches_sha256sums() {
    let root = fixture_root();
    let committed = std::fs::read_to_string(root.join("SHA256SUMS")).expect("SHA256SUMS");
    assert_eq!(committed, sha256sums(&root), "the files on disk are not the ones SHA256SUMS pins");
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let path = entry.unwrap().path();
        let to = dst.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_dir(&path, &to);
        } else {
            std::fs::copy(&path, &to).unwrap();
        }
    }
}

/// Each fixture still holds the containers its `meta.json` promises, and
/// ondaDB reopens it — replaying a crashed tail across its stripes and
/// resolving the prepares — to exactly the scan it wrote down.
#[test]
fn every_fixture_reopens_to_its_expected_scan() {
    for name in FIXTURES {
        let src = fixture_root().join(name);
        let meta = std::fs::read_to_string(src.join("meta.json")).unwrap();
        let found = containers(&src.join("db"));
        for c in ["YOLODBMF", "YOLODBED", "YOLOST01", "YOLODBVL", "YOLODBWL", "wal-tail", "wal-stripe"] {
            if meta.contains(&format!("\"{c}\"")) {
                assert!(found.contains(c), "{name}: holds no {c}");
            }
        }
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("db");
        copy_dir(&src.join("db"), &dir);
        let mut o = options(&dir, meta.contains("\"unified\": true"));
        o.read_only = true;
        let db = DB::open(o).unwrap_or_else(|e| panic!("{name}: {e:?}"));
        let want = std::fs::read_to_string(src.join("expected.json")).unwrap();
        assert_eq!(render_expected(&scan_all(&db)), want, "{name}");
        let prepared: Vec<_> = db.list_prepared().iter().map(|p| p.id).collect();
        if name.starts_with("unified-prepared") {
            // Recovered and registered, never shown; a close refuses while
            // it is undecided, so the handle is dropped as a participant
            // leaves one.
            assert_eq!(prepared, vec![txn_id("undecided")], "{name}");
            drop(db);
        } else {
            assert!(prepared.is_empty(), "{name}");
            db.close().unwrap();
        }
    }
}

/// `unified-prepared` predates the replay floor: it holds `CAP_TXN_DECISIONS`
/// without `CAP_WAL_FLOOR`. A read-write open takes the bit before its first
/// flush, still shows exactly the fixture's scan and still recovers the
/// undecided prepare; the flush after it records a floor, and the next open
/// reads the same.
#[test]
fn a_pre_floor_directory_takes_the_floor_on_a_read_write_open() {
    let src = fixture_root().join("unified-prepared");
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("db");
    copy_dir(&src.join("db"), &dir);
    let before = ondadb::manifest_edit::recover_catalog(&dir).unwrap();
    assert_ne!(before.caps & CAP_TXN_DECISIONS, 0);
    assert_eq!(before.caps & CAP_WAL_FLOOR, 0, "the fixture predates the floor");
    let want = std::fs::read_to_string(src.join("expected.json")).unwrap();
    {
        let db = DB::open(options(&dir, true)).unwrap();
        assert_ne!(db.format_capabilities() & CAP_WAL_FLOOR, 0);
        assert_eq!(render_expected(&scan_all(&db)), want);
        assert_eq!(
            db.list_prepared().iter().map(|p| p.id).collect::<Vec<_>>(),
            vec![txn_id("undecided")]
        );
        // Under the unified layout this flushes the shared memtable.
        db.flush_memtable(&db.get_column_family("x").unwrap()).unwrap();
        drop(db);
    }
    let after = ondadb::manifest_edit::recover_catalog(&dir).unwrap();
    assert_ne!(after.caps & CAP_WAL_FLOOR, 0);
    assert!(after.wal_floor > 0, "the flush recorded a floor");
    let db = DB::open(options(&dir, true)).unwrap();
    assert_eq!(render_expected(&scan_all(&db)), want);
    assert_eq!(db.list_prepared().len(), 1);
    drop(db);
}

/// A table of wavesdb's bodies swapped into an ondaDB directory is
/// `Corruption`, in every build. The file is intact and would decode by the
/// profile its footer names, so only the profile check stands between it and
/// a silent misread; and it is not `UnsupportedFormat`, because no binary
/// reads a directory of both bodies (spec § Body profile). wavesdb gives both
/// directions the same class (`TestForeignBodiedTableIsRefused`); the mirror
/// case is in `tests/wavesdb_epoch1_fixtures.rs`.
#[test]
fn a_wavesdb_table_in_an_ondadb_directory_is_corruption() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("db");
    copy_dir(&fixture_root().join("percf-caps").join("db"), &dir);
    let foreign = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/wavesdb-epoch1/percf-caps/db/cf_plain/12.klog");
    std::fs::copy(foreign, dir.join("cf-plain").join("5.klog")).unwrap();

    let mut o = options(&dir, false);
    o.read_only = true;
    // The refusal may come from the open or from the first read of the table;
    // either way it is the first error, and its class is what is pinned.
    let is_refusal = |e: &ondadb::OndaError| {
        assert!(
            matches!(e, ondadb::OndaError::Corruption(m) if m.contains("in a database of ondaDB bodies")),
            "{e:?}"
        );
    };
    let db = match DB::open(o) {
        Ok(db) => db,
        Err(e) => return is_refusal(&e),
    };
    let snap = db.snapshot();
    let cf = db.get_column_family("plain").unwrap();
    let mut it = snap.new_iterator(&cf);
    it.seek_to_first();
    while it.valid() {
        it.next();
    }
    is_refusal(it.err().expect("a wavesdb table read as one of ondaDB's"));
}

/// `unified-prepared-ranges` carries `CAP_PREPARED_RANGE_DELETES` with what it
/// implies, and its undecided prepare is whole after the crash: a read-write
/// open reserves both spans and the key, a commit deletes exactly the two
/// spans and installs the put, an abort changes nothing.
#[test]
fn the_prepared_range_delete_fixture_resolves_both_ways() {
    let src = fixture_root().join("unified-prepared-ranges");
    let want = std::fs::read_to_string(src.join("expected.json")).unwrap();
    for commit in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("db");
        copy_dir(&src.join("db"), &dir);
        let caps = ondadb::manifest_edit::recover_catalog(&dir).unwrap().caps;
        assert_eq!(
            caps & ondadb::format::implied_caps(CAP_PREPARED_RANGE_DELETES),
            ondadb::format::implied_caps(CAP_PREPARED_RANGE_DELETES),
            "the catalog word {caps:#x}"
        );

        let db = DB::open(options(&dir, true)).unwrap();
        let before = scan_all(&db);
        assert_eq!(render_expected(&before), want);
        let (x, y) = (db.get_column_family("x").unwrap(), db.get_column_family("y").unwrap());
        for (cf, key) in [(&x, &b"r1-27"[..]), (&y, b"u0105"), (&x, b"undecided")] {
            let err = db.put(cf, key, b"v", Duration::ZERO).expect_err("reserved by the recovered prepare");
            assert_eq!(err.kind(), "conflict", "{key:?}: {err}");
        }
        assert_eq!(db.delete_range(&y, b"u0109", b"u0200").unwrap_err().kind(), "conflict");
        // The exclusive ends are free; writing them back changes nothing.
        db.put(&x, b"r1-29", b"x1-29", Duration::ZERO).unwrap();
        assert_eq!(scan_all(&db), before);

        if commit {
            db.commit_prepared(&txn_id("undecided")).unwrap();
        } else {
            db.abort_prepared(&txn_id("undecided")).unwrap();
        }
        assert!(db.list_prepared().is_empty());
        let mut expected = before.clone();
        if commit {
            let hex_in = |lo: &[u8], hi: &[u8]| {
                let (lo, hi) = (hex(lo), hex(hi));
                move |row: &(String, String)| !(row.0 >= lo && row.0 < hi)
            };
            let rows_x = expected.get_mut("x").unwrap();
            let n = rows_x.len();
            rows_x.retain(hex_in(b"r1-26", b"r1-29"));
            assert_eq!(rows_x.len(), n - 3, "the fixture holds the three keys the span deletes");
            rows_x.push((hex(b"undecided"), hex(b"never-visible")));
            rows_x.sort();
            let rows_y = expected.get_mut("y").unwrap();
            let n = rows_y.len();
            rows_y.retain(hex_in(b"u0100", b"u0110"));
            assert_eq!(rows_y.len(), n - 10);
        }
        assert_eq!(scan_all(&db), expected, "commit={commit}");
        db.close().unwrap();
        let db = DB::open(options(&dir, true)).unwrap();
        assert_eq!(scan_all(&db), expected, "commit={commit}, reopened");
        db.close().unwrap();
    }
}
