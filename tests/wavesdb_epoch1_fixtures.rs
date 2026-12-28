//! The wavesdb epoch-1 corpus (plan C step 2c): databases exactly as a pinned
//! wavesdb revision writes them, in yoloDB epoch-1 containers with wavesdb's
//! own bodies (`CAP_WAVES08_BODIES`).
//!
//! `tests/fixtures/wavesdb-epoch1/` is copied byte for byte from wavesdb
//! `testdata/epoch1-waves/`; its generator is frozen there and run by
//! `scripts/epoch1-fixtures.sh` in a worktree of the pinned revision. Each
//! fixture is `db/` (the directory, LOCK removed), `meta.json` (writer,
//! layout, whether it crashed) and `expected.json` (every family's scan, as
//! the writer read it). `SHA256SUMS` pins the bytes, so a fixture cannot drift
//! from the copy yolodb-format mirrors, and a read-only `DB::open` of each
//! must scan to `expected.json`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

fn fixture_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/wavesdb-epoch1")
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

/// Every file is listed in `SHA256SUMS` with its digest, and every listed
/// file exists: an added, removed or rewritten fixture file fails here.
#[test]
fn fixtures_match_sha256sums() {
    let root = fixture_root();
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).expect("SHA256SUMS");
    let mut want = BTreeMap::new();
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap_or_else(|| panic!("malformed line {line:?}"));
        assert!(want.insert(name.to_string(), digest.to_string()).is_none(), "{name} listed twice");
    }
    let mut files = Vec::new();
    walk(&root, &root, &mut files);
    files.retain(|f| f != "SHA256SUMS");
    files.sort();
    let listed: Vec<_> = want.keys().cloned().collect();
    assert_eq!(files, listed, "the files on disk are not the ones SHA256SUMS lists");
    for (name, digest) in &want {
        let got: String = Sha256::digest(std::fs::read(root.join(name)).unwrap())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(&got, digest, "{name} does not match SHA256SUMS");
    }
}

/// The five fixtures are all there, each with its three parts and a wavesdb
/// directory: an epoch-1 snapshot, never a LOCK.
#[test]
fn every_fixture_is_complete() {
    let root = fixture_root();
    for name in ["percf-caps", "percf-closed", "unified", "unified-prepared", "managed"] {
        let dir = root.join(name);
        for part in ["meta.json", "expected.json", "db/MANIFEST"] {
            assert!(dir.join(part).is_file(), "{name}: missing {part}");
        }
        assert!(!dir.join("db/LOCK").exists(), "{name}: a LOCK was vendored");
        let manifest = std::fs::read(dir.join("db/MANIFEST")).unwrap();
        assert_eq!(&manifest[..8], b"YOLODBMF", "{name}: MANIFEST is not an epoch-1 snapshot");
    }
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

/// Every file under `dir` but the LOCK, with its bytes.
fn snapshot(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut files = Vec::new();
    walk(dir, dir, &mut files);
    files
        .into_iter()
        .filter(|f| f != "LOCK")
        .map(|f| {
            let b = std::fs::read(dir.join(&f)).unwrap();
            (f, b)
        })
        .collect()
}

/// A read-write open of a wavesdb directory is `UnsupportedFormat` naming
/// wavesdb, whatever features are built — and it writes nothing first (only
/// the LOCK every open takes), so the refusal costs the directory nothing.
#[test]
fn a_read_write_open_is_refused_untouched() {
    for name in ["percf-caps", "percf-closed", "unified", "unified-prepared", "managed"] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("db");
        copy_dir(&fixture_root().join(name).join("db"), &dir);
        let before = snapshot(&dir);
        let err = match ondadb::DB::open(ondadb::Options::new(dir.to_str().unwrap())) {
            Ok(_) => panic!("{name}: a wavesdb directory opened read-write"),
            Err(e) => e,
        };
        assert!(
            matches!(&err, ondadb::OndaError::UnsupportedFormat(m) if m.contains("wavesdb")),
            "{name}: {err:?}"
        );
        assert!(before == snapshot(&dir), "{name}: the refused open changed the directory");
    }
}

/// The merge operator the `merged` families were written with: the fixture
/// generator's append, which concatenates the operands onto the base.
#[cfg(feature = "waves08")]
#[derive(Debug)]
struct Append;

#[cfg(feature = "waves08")]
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

#[cfg(feature = "waves08")]
fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[cfg(feature = "waves08")]
fn open_read_only(dir: &Path) -> ondadb::Result<ondadb::DB> {
    let mut opts = ondadb::Options::new(dir.to_str().unwrap());
    opts.read_only = true;
    opts.merge_fns = vec![std::sync::Arc::new(Append)];
    ondadb::DB::open(opts)
}

/// Every fixture opens read-only through `DB::open` — the layout taken from
/// the catalog, not the options — and every family scans to exactly what
/// wavesdb read back when it wrote it: the row count, the first and last key,
/// and the digest of `hex(key)=hex(value)\n` over the whole scan (wavesdb's
/// `digestScan`). That covers both WAL layouts, a crashed tail, undecided and
/// decided prepares, merge chains, a reversed comparator, grouped and shared
/// value files, and codecs 7 and 8. Point reads agree with the scan at both
/// ends, and the directory is byte-for-byte what was copied in, apart from
/// the LOCK — a write on the handle is the engine's usual read-only no-op.
#[cfg(feature = "waves08")]
#[test]
fn every_fixture_reads_as_wavesdb_wrote_it() {
    for name in ["percf-caps", "percf-closed", "unified", "unified-prepared", "managed"] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("db");
        copy_dir(&fixture_root().join(name).join("db"), &dir);
        let before = snapshot(&dir);
        let expected: serde_json::Value =
            serde_json::from_slice(&std::fs::read(fixture_root().join(name).join("expected.json")).unwrap()).unwrap();
        let expected = expected.as_object().unwrap();

        let db = open_read_only(&dir).unwrap_or_else(|e| panic!("{name}: {e:?}"));
        let mut families = db.list_column_families();
        families.sort();
        let mut want_families: Vec<_> = expected.keys().cloned().collect();
        want_families.sort();
        assert_eq!(families, want_families, "{name}: families");

        for cf_name in &families {
            let want = &expected[cf_name];
            let cf = db.get_column_family(cf_name).unwrap();
            let snap = db.snapshot();
            let mut it = snap.new_iterator(&cf);
            it.seek_to_first();
            let mut h = Sha256::new();
            let mut rows = 0u64;
            let (mut first, mut last) = (None, None);
            while it.valid() {
                h.update(format!("{}={}\n", hex(it.key()), hex(it.value())));
                if first.is_none() {
                    first = Some((it.key().to_vec(), it.value().to_vec()));
                }
                last = Some((it.key().to_vec(), it.value().to_vec()));
                rows += 1;
                it.next();
            }
            assert!(it.err().is_none(), "{name}/{cf_name}: {:?}", it.err());
            assert_eq!(rows, want["rows"].as_u64().unwrap(), "{name}/{cf_name}: rows");
            assert_eq!(hex(&h.finalize()), want["sha256"].as_str().unwrap(), "{name}/{cf_name}: digest");
            for (end, row) in [("first", first), ("last", last)] {
                let (key, value) = row.unwrap_or_else(|| panic!("{name}/{cf_name}: empty"));
                assert_eq!(hex(&key), want[end].as_str().unwrap(), "{name}/{cf_name}: {end} key");
                assert_eq!(db.get(&cf, &key).unwrap(), value, "{name}/{cf_name}: point read of the {end} key");
            }
        }

        let cf = db.get_column_family(&families[0]).unwrap();
        let _ = db.put(&cf, b"x", b"y", std::time::Duration::ZERO);
        db.close().unwrap();
        assert!(before == snapshot(&dir), "{name}: the read-only open changed the directory");
    }
}

/// A managed-sequence wavesdb database carries its discard floor into the
/// handle — the catalog's, at or below everything the open made visible —
/// and no other database has one.
#[cfg(feature = "waves08")]
#[test]
fn the_managed_discard_floor_is_carried() {
    for name in ["percf-caps", "percf-closed", "unified", "unified-prepared", "managed"] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("db");
        copy_dir(&fixture_root().join(name).join("db"), &dir);
        let catalog = ondadb::waves08::recover_catalog(&dir).unwrap();
        let db = open_read_only(&dir).unwrap();
        if name == "managed" {
            assert!(catalog.discard_seq > 0, "the managed fixture has no floor");
            assert_eq!(db.discard_seq(), Some(catalog.discard_seq));
            assert!(catalog.discard_seq <= db.visible_seq_for_tests(), "{name}: floor above visible");
        } else {
            assert_eq!(db.discard_seq(), None, "{name}");
        }
        db.close().unwrap();
    }
}

/// `waves08::open_read_only` is for wavesdb directories only.
#[cfg(feature = "waves08")]
#[test]
fn waves_open_refuses_other_directories() {
    let tmp = tempfile::tempdir().unwrap();
    let epoch1 = tmp.path().join("epoch1");
    ondadb::DB::open(ondadb::Options::new(epoch1.to_str().unwrap())).unwrap().close().unwrap();
    let mut opts = ondadb::Options::new(epoch1.to_str().unwrap());
    opts.read_only = true;
    let err = match ondadb::waves08::open_read_only(opts) {
        Ok(_) => panic!("an epoch-1 directory opened as wavesdb"),
        Err(e) => e,
    };
    assert!(matches!(err, ondadb::OndaError::InvalidArgs(_)), "{err:?}");
}

/// A table of ondaDB's bodies swapped into a wavesdb directory is
/// `Corruption`: the mirror of `a_wavesdb_table_in_an_ondadb_directory_is_corruption`
/// (`tests/ondadb_dir_fixtures.rs`), and the class wavesdb gives both
/// directions. It used to be `UnsupportedFormat`, which told the caller a
/// newer binary might read the directory; none can (spec § Body profile).
#[cfg(feature = "waves08")]
#[test]
fn an_ondadb_table_in_a_wavesdb_directory_is_corruption() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("db");
    copy_dir(&fixture_root().join("percf-caps").join("db"), &dir);
    let foreign =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ondadb-dirs/percf-caps/db/cf-plain/5.klog");
    std::fs::copy(foreign, dir.join("cf_plain").join("12.klog")).unwrap();

    // The refusal may come from the open or from the first read of the table;
    // either way it is the first error, and its class is what is pinned.
    let is_refusal = |e: &ondadb::OndaError| {
        assert!(
            matches!(e, ondadb::OndaError::Corruption(m) if m.contains("in a database of wavesdb bodies")),
            "{e:?}"
        );
    };
    let db = match open_read_only(&dir) {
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
    is_refusal(it.err().expect("an ondaDB table read as one of wavesdb's"));
}

/// A managed wavesdb directory opened read-only is a managed, read-only
/// database: a reader may name any sequence from the discard floor to the
/// visible sequence, and is refused outside that range with the two errors
/// managed mode has for it. `Options::managed_mode` is not needed for this
/// open — the catalog says what the directory is, and nothing can allocate
/// through a read-only handle of a format this engine never writes — and is
/// accepted when given.
///
/// `expected.json` records the scan at the visible sequence only; the
/// history is the frozen generator's (wavesdb `e1GenManaged`): key `m%04d`
/// for `i` in `0..100` is put as `v0-<i>` at `1007 + 7i` and again as
/// `v1-<i>` at `1707 + 7i`, each round flushed to a table of its own, and
/// the floor is then set 50 below the last commit. The catalog and the
/// scan at the top are checked against the fixture before the history is.
#[cfg(feature = "waves08")]
#[test]
fn a_managed_fixture_reads_at_every_retained_sequence() {
    const FLOOR: u64 = 2350;
    const TOP: u64 = 2400;
    let key = |i: u64| format!("m{i:04}").into_bytes();
    let value_at = |i: u64, seq: u64| {
        let round = u64::from(1707 + 7 * i <= seq);
        format!("v{round}-{i}").into_bytes()
    };
    for asked in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("db");
        copy_dir(&fixture_root().join("managed").join("db"), &dir);
        let before = snapshot(&dir);
        let catalog = ondadb::waves08::recover_catalog(&dir).unwrap();
        assert_eq!((catalog.discard_seq, catalog.last_managed_commit), (FLOOR, TOP));

        let mut opts = ondadb::Options::new(dir.to_str().unwrap());
        opts.read_only = true;
        opts.managed_mode = asked;
        let db = ondadb::DB::open(opts).unwrap_or_else(|e| panic!("asked={asked}: {e:?}"));
        let cf = db.get_column_family("m").unwrap();
        assert_eq!(db.discard_seq(), Some(FLOOR), "asked={asked}");
        assert_eq!(db.visible_seq(), TOP, "asked={asked}");

        // The floor itself, the first commit above it, one between two
        // commits, and both ends of the top: every key at each.
        for seq in [FLOOR, FLOOR + 1, 2357, 2372, 2379, TOP - 1, TOP] {
            let snap = db.snapshot_at(seq).unwrap_or_else(|e| panic!("snapshot_at({seq}): {e:?}"));
            assert_eq!(snap.seq(), seq);
            let mut it = snap.new_iterator(&cf);
            it.seek_to_first();
            let mut txn = db.begin_at(seq).unwrap();
            for i in 0..100 {
                let (k, want) = (key(i), value_at(i, seq));
                assert_eq!(db.get_at_seq(&cf, &k, seq).unwrap(), want, "get_at_seq {i} at {seq}");
                assert_eq!(snap.get(&cf, &k).unwrap(), want, "snapshot {i} at {seq}");
                assert_eq!(txn.get(&cf, &k).unwrap(), want, "transaction {i} at {seq}");
                assert!(it.valid(), "scan at {seq} ends before key {i}");
                assert_eq!((it.key(), it.value()), (&k[..], &want[..]), "scan {i} at {seq}");
                it.next();
            }
            assert!(!it.valid() && it.err().is_none(), "scan at {seq}: {:?}", it.err());
        }
        // The fixture's own claim: at the top, every key is the second round's.
        assert_eq!(db.get(&cf, &key(99)).unwrap(), b"v1-99");
        assert_eq!(db.get_at_seq(&cf, &key(92), FLOOR).unwrap(), b"v0-92");
        assert_eq!(db.get_at_seq(&cf, &key(92), FLOOR + 1).unwrap(), b"v1-92");

        // Below the floor the history may be gone; above the top it is not
        // there yet. Two errors, through each way of naming a sequence.
        for (seq, want) in [(FLOOR - 1, "history_discarded"), (0, "history_discarded"), (TOP + 1, "sequence_rejected")] {
            assert_eq!(db.get_at_seq(&cf, &key(0), seq).unwrap_err().kind(), want, "get_at_seq({seq})");
            assert_eq!(db.snapshot_at(seq).map(|_| ()).unwrap_err().kind(), want, "snapshot_at({seq})");
            assert_eq!(db.begin_at(seq).map(|_| ()).unwrap_err().kind(), want, "begin_at({seq})");
        }

        // Read-only still: the floor does not move, nothing is admitted, and
        // the directory is what was copied in.
        assert_eq!(db.set_discard_seq(TOP).unwrap_err().kind(), "readonly");
        let mut txn = db.begin_at(TOP).unwrap();
        let _ = txn.put(&cf, b"x", b"y", std::time::Duration::ZERO);
        assert!(txn.commit_at(TOP + 1).is_err());
        assert_eq!(db.visible_seq(), TOP);
        db.close().unwrap();
        assert!(before == snapshot(&dir), "asked={asked}: the read-only open changed the directory");
    }

    // A wavesdb database that is not managed has no history to name, and the
    // option cannot make it one.
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("db");
    copy_dir(&fixture_root().join("unified").join("db"), &dir);
    let db = open_read_only(&dir).unwrap();
    assert_eq!(db.snapshot_at(1).map(|_| ()).unwrap_err().kind(), "managed_mode");
    db.close().unwrap();
    let mut opts = ondadb::Options::new(dir.to_str().unwrap());
    opts.read_only = true;
    opts.managed_mode = true;
    assert_eq!(ondadb::DB::open(opts).map(|_| ()).unwrap_err().kind(), "invalid_args");
}

/// A decision whose prepare frame no surviving generation carries is a no-op
/// in wavesdb's native profile too (yolodb-format epoch1.md § Kinds 16–18): a
/// prepare's generation is retired before its decision's, so a later undecided
/// prepare, or a crash between the two unlinks, leaves one. The
/// `unified-prepared` fixture gets a later generation holding an orphan commit
/// and an orphan abort, as wavesdb's own frames: the read-only open succeeds,
/// every family scans exactly as wavesdb read it back, and the orphan commit's
/// sequence raises the recovered watermark.
#[cfg(feature = "waves08")]
#[test]
fn an_orphan_decision_is_a_no_op() {
    use ondadb::encoding::{append_u32, append_uvarint, checksum};
    use ondadb::format::wal_segment::{HEADER_LEN, LAYOUT_WAVES08_UNIFIED, MAGIC, VERSION};
    let control = |kind: u64, id: &[u8], seq: u64| -> Vec<u8> {
        // wavesdb's envelope frame (marker 0xff, schema 1) of one extended
        // record: kind, no modifiers, family 0, the id as key, no value.
        let mut p = vec![0xffu8];
        for v in [1, 1, 0, kind, 0, 0, id.len() as u64] {
            append_uvarint(&mut p, v);
        }
        p.extend_from_slice(id);
        append_uvarint(&mut p, 0);
        append_uvarint(&mut p, seq);
        let mut f = Vec::new();
        append_u32(&mut f, p.len() as u32);
        append_u32(&mut f, checksum(&p));
        f.extend_from_slice(&p);
        f
    };
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("db");
    copy_dir(&fixture_root().join("unified-prepared").join("db"), &dir);
    let mut seg = vec![0u8; HEADER_LEN];
    seg[..8].copy_from_slice(&MAGIC);
    seg[8..12].copy_from_slice(&VERSION.to_le_bytes());
    seg[12] = LAYOUT_WAVES08_UNIFIED;
    seg[16..24].copy_from_slice(&2u64.to_le_bytes());
    let crc = checksum(&seg[..28]);
    seg[28..].copy_from_slice(&crc.to_le_bytes());
    const ORPHAN_COMMIT_SEQ: u64 = 1_000_000;
    seg.extend(control(ondadb::format::KIND_COMMIT_DECISION, b"orphan-commit", ORPHAN_COMMIT_SEQ));
    seg.extend(control(ondadb::format::KIND_ABORT_DECISION, b"orphan-abort", 0));
    std::fs::write(dir.join("unified-wal-2.log"), &seg).unwrap();

    let expected: serde_json::Value = serde_json::from_slice(
        &std::fs::read(fixture_root().join("unified-prepared").join("expected.json")).unwrap(),
    )
    .unwrap();
    let db = open_read_only(&dir).unwrap_or_else(|e| panic!("the orphan decisions refused the open: {e:?}"));
    for (cf_name, want) in expected.as_object().unwrap() {
        let cf = db.get_column_family(cf_name).unwrap();
        let snap = db.snapshot();
        let mut it = snap.new_iterator(&cf);
        it.seek_to_first();
        let mut h = Sha256::new();
        let mut rows = 0u64;
        while it.valid() {
            h.update(format!("{}={}\n", hex(it.key()), hex(it.value())));
            rows += 1;
            it.next();
        }
        assert!(it.err().is_none(), "{cf_name}: {:?}", it.err());
        assert_eq!(rows, want["rows"].as_u64().unwrap(), "{cf_name}: rows");
        assert_eq!(hex(&h.finalize()), want["sha256"].as_str().unwrap(), "{cf_name}: digest");
    }
    assert!(
        db.visible_seq() >= ORPHAN_COMMIT_SEQ,
        "the orphan commit did not raise the watermark: {}",
        db.visible_seq()
    );
    db.close().unwrap();
}
