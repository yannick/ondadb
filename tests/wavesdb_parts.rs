//! A part of wavesdb's own bodies, exported by ondaDB (spec § Part digest).
//!
//! In the native profile a table's value files are the shared `.blob` files
//! its catalog entry references (wavesdb's sst section `0x100`), not a
//! per-table `.vlog`. An export of such a part through a read-only open must
//! hash those, and so give wavesdb's own digest for the same bytes: the
//! digest is a physical identity either engine can check.
//!
//! `tests/fixtures/wavesdb-parts/` holds `db/` (a wavesdb directory, LOCK
//! removed) whose family `events` is cut into three stamped parts, two of
//! them with separated values, and `expected.json` with wavesdb's own
//! `ExportPart` of each. `generate.go` beside them is the frozen generator
//! (run against the wavesdb revision `expected.json` names); `SHA256SUMS`
//! pins the bytes.
#![cfg(feature = "waves08")]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use ondadb::{OndaError, Options, DB};
use sha2::{Digest, Sha256};

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/wavesdb-parts")
}

fn walk(dir: &Path, root: &Path, out: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            walk(&path, root, out);
        } else {
            out.push(
                path.strip_prefix(root)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .replace('\\', "/"),
            );
        }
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

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn expected() -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(fixture().join("expected.json")).unwrap()).unwrap()
}

/// A read-only open of a scratch copy of the fixture's database.
fn open_copy() -> (tempfile::TempDir, DB) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("db");
    copy_dir(&fixture().join("db"), &dir);
    let mut opts = Options::new(dir.to_str().unwrap());
    opts.read_only = true;
    let db = DB::open(opts).expect("read-only open of the wavesdb directory");
    (tmp, db)
}

#[test]
fn fixture_matches_sha256sums() {
    let root = fixture();
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut want = BTreeMap::new();
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert!(
            want.insert(name.to_string(), digest.to_string()).is_none(),
            "{name} listed twice"
        );
    }
    let mut files = Vec::new();
    walk(&root, &root, &mut files);
    files.retain(|f| f != "SHA256SUMS");
    files.sort();
    assert_eq!(files, want.keys().cloned().collect::<Vec<_>>());
    for (name, digest) in &want {
        assert_eq!(
            &hex(&Sha256::digest(std::fs::read(root.join(name)).unwrap())),
            digest,
            "{name}"
        );
    }
    assert!(!root.join("db/LOCK").exists(), "a LOCK was vendored");
}

/// Every part exports to wavesdb's digest, table by table, and at least one
/// table hashes value files (the case that read a missing `.vlog` before).
#[test]
fn native_parts_export_to_wavesdbs_digest() {
    let (_tmp, db) = open_copy();
    let want = expected();
    let cf = db
        .get_column_family(want["family"].as_str().unwrap())
        .expect("family");
    let mut with_values = 0;
    for (partition, part) in want["parts"].as_object().unwrap() {
        let got = db
            .export_part(&cf, partition)
            .unwrap_or_else(|e| panic!("export of {partition}: {e:?}"));
        let tables = part["tables"].as_array().unwrap();
        assert_eq!(got.tables.len(), tables.len(), "{partition}: table count");
        for (g, w) in got.tables.iter().zip(tables) {
            assert_eq!(
                hex(&g.content),
                w["content"].as_str().unwrap(),
                "{partition}: content"
            );
            assert_eq!(
                hex(&g.min_key),
                w["min_key"].as_str().unwrap(),
                "{partition}: min_key"
            );
            assert_eq!(
                hex(&g.max_key),
                w["max_key"].as_str().unwrap(),
                "{partition}: max_key"
            );
            assert_eq!(
                g.max_seq,
                w["max_seq"].as_u64().unwrap(),
                "{partition}: max_seq"
            );
            assert_eq!(
                g.num_entries,
                w["num_entries"].as_u64().unwrap(),
                "{partition}: num_entries"
            );
            assert_eq!(
                g.klog_size,
                w["klog_bytes"].as_u64().unwrap(),
                "{partition}: klog bytes"
            );
            assert_eq!(
                g.vlog_size,
                w["value_bytes"].as_u64().unwrap(),
                "{partition}: value bytes"
            );
            with_values += usize::from(g.vlog_size > 0);
        }
        assert_eq!(
            got.digest_hex(),
            part["digest"].as_str().unwrap(),
            "{partition}: digest"
        );
    }
    assert!(
        with_values >= 2,
        "the fixture should have tables with blob files, has {with_values}"
    );
    db.close().unwrap();
}

/// The blob files are read, not assumed: a missing one fails the export, and
/// one whose size differs from the catalog's is `Corruption`.
#[test]
fn a_missing_or_resized_blob_file_fails_the_export() {
    let want = expected();
    let family = want["family"].as_str().unwrap();
    // The partition whose tables have value files.
    let partition = want["parts"]
        .as_object()
        .unwrap()
        .iter()
        .find(|(_, p)| {
            p["tables"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["value_bytes"].as_u64().unwrap() > 0)
        })
        .map(|(name, _)| name.clone())
        .unwrap();

    for damage in ["remove", "grow"] {
        let (tmp, db) = open_copy();
        let cf = db.get_column_family(family).unwrap();
        let blobs: Vec<PathBuf> =
            std::fs::read_dir(tmp.path().join("db").join(format!("cf_{family}")))
                .unwrap()
                .map(|e| e.unwrap().path())
                .filter(|p| p.extension().is_some_and(|x| x == "blob"))
                .collect();
        assert!(!blobs.is_empty());
        for b in &blobs {
            if damage == "remove" {
                std::fs::remove_file(b).unwrap();
            } else {
                let mut bytes = std::fs::read(b).unwrap();
                bytes.push(0);
                std::fs::write(b, bytes).unwrap();
            }
        }
        match db.export_part(&cf, &partition) {
            Ok(m) => panic!("{damage}: exported {}", m.digest_hex()),
            Err(OndaError::Corruption(_)) if damage == "grow" => {}
            Err(e) if damage == "remove" => {
                assert!(!matches!(e, OndaError::Corruption(_)), "{damage}: {e:?}")
            }
            Err(e) => panic!("{damage}: {e:?}"),
        }
    }
}
