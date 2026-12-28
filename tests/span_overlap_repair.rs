//! A level >= 1 whose tables' spans overlap (yoloDB epoch 1 § Where fragments
//! come from): a read-only open refuses it, a read-write open repairs it
//! before it serves anything, and the repair changes no read.
//!
//! `tests/fixtures/wavesdb-span-overlap/db` was written by wavesdb main
//! `adce57c` in compat mode, through the yolodb-format harness's wavesdb
//! driver running scenario `hull_push_down` as a single writer (harness
//! `b7b4b96`). wavesdb before 0.24 did not clip a compaction's range
//! fragments to its outputs: its level 1 holds table 17 (points `b12..b17`)
//! with the whole fragment `[b12, y12)`, and the tables after it, `b18..b23`
//! and `y00..y23`, lie inside that span. A reader that consults the table to a
//! key's left for a covering fragment then sees `y00..y11` again. The layout
//! depends on wavesdb's background compaction timing, so the directory is
//! frozen rather than regenerated; `SHA256SUMS` pins it.
//!
//! The directory is a managed-mode database that ended in a crash, so its
//! last commits are in the WAL tail. What it holds, at the sequences written:
//!
//! - 10: `b00..b23` and `y00..y23`, each `v10` and the padding;
//! - 11: a range delete `[b12, y12)`;
//! - 20..34: `m<r><i>` (value `v<seq>` and the padding) and `c<r><i>` (value
//!   `v<seq>`), for `r` in 0..3 and `i` in 0..5, at `seq = 20 + 5r + i`;
//! - 35: `b15 = v-back` and `y20 = v-new`.

use std::collections::BTreeMap;
use std::path::Path;

use ondadb::{Options, DB};

const PAD: &str = "-0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
const FIXTURE: &str = "tests/fixtures/wavesdb-span-overlap/db";

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for e in std::fs::read_dir(src).unwrap() {
        let e = e.unwrap();
        let to = dst.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &to);
        } else {
            std::fs::copy(e.path(), &to).unwrap();
        }
    }
}

fn options(path: &Path, read_only: bool) -> Options {
    let mut opts = Options::new(path.to_str().unwrap());
    opts.managed_mode = true;
    opts.read_only = read_only;
    opts
}

/// What a reader at `seq` sees.
fn expected(seq: u64) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut want = BTreeMap::new();
    let mut put = |k: String, v: String| {
        want.insert(k.into_bytes(), v.into_bytes());
    };
    for p in ["b", "y"] {
        for i in 0..24 {
            put(format!("{p}{i:02}"), format!("v10{PAD}"));
        }
    }
    if seq >= 11 {
        want.retain(|k, _| !(k.as_slice() >= b"b12".as_slice() && k.as_slice() < b"y12".as_slice()));
    }
    let mut put = |k: String, v: String| {
        want.insert(k.into_bytes(), v.into_bytes());
    };
    for r in 0..3u64 {
        for i in 0..5u64 {
            let s = 20 + 5 * r + i;
            if s <= seq {
                put(format!("m{r}{i}"), format!("v{s}{PAD}"));
                put(format!("c{r}{i}"), format!("v{s}"));
            }
        }
    }
    if seq >= 35 {
        put("b15".into(), "v-back".into());
        put("y20".into(), "v-new".into());
    }
    want
}

/// Every read the harness makes of the family, at `seq`: a forward and a
/// reverse scan, and a point read of every key any version ever had plus a
/// few that never existed.
fn check(db: &DB, seq: u64, what: &str) {
    let cf = db.get_column_family("w").unwrap();
    let want = expected(seq);
    let snap = db.snapshot_at(seq).unwrap();
    let mut it = snap.new_iterator(&cf);
    it.seek_to_first();
    let mut forward = BTreeMap::new();
    while it.valid() {
        forward.insert(it.key().to_vec(), it.value().to_vec());
        it.next();
    }
    assert!(it.err().is_none(), "{what}: scan at {seq}");
    assert_eq!(forward, want, "{what}: scan at {seq}");
    it.seek_to_last();
    let mut reverse = Vec::new();
    while it.valid() {
        reverse.push(it.key().to_vec());
        it.prev();
    }
    assert!(it.err().is_none(), "{what}: reverse scan at {seq}");
    assert_eq!(reverse, want.keys().rev().cloned().collect::<Vec<_>>(), "{what}: reverse scan at {seq}");
    drop(it);
    drop(snap);
    let all = expected(u64::MAX - 1).into_keys().chain(expected(10).into_keys());
    let absent = ["a", "b115", "x99", "y115", "z"].map(|k| k.as_bytes().to_vec());
    for key in all.chain(absent) {
        let got = match db.get_at_seq(&cf, &key, seq) {
            Ok(v) => Some(v),
            Err(e) if e.kind() == "not_found" => None,
            Err(e) => panic!("{what}: get {:?} at {seq}: {e}", String::from_utf8_lossy(&key)),
        };
        assert_eq!(
            got.as_ref(),
            want.get(&key),
            "{what}: get {:?} at {seq}",
            String::from_utf8_lossy(&key)
        );
    }
}

/// Whether every level >= 1 of `w` is span-disjoint, as the catalog says.
fn levels_disjoint(db: &DB) -> bool {
    let cf = db.get_column_family("w").unwrap();
    cf.table_metadata().iter().skip(1).all(|level| {
        let mut level = level.clone();
        level.sort_by(|a, b| a.min_key.cmp(&b.min_key));
        level.windows(2).all(|w| {
            let (a, b) = (&w[0], &w[1]);
            let (end, exclusive) = match &a.range_max_key {
                Some(k) if k > &a.max_key => (k.clone(), true),
                _ => (a.max_key.clone(), false),
            };
            let start = match &b.range_min_key {
                Some(k) if k < &b.min_key => k.clone(),
                _ => b.min_key.clone(),
            };
            if exclusive { start >= end } else { start > end }
        })
    })
}

fn fixture_copy() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    copy_dir(Path::new(FIXTURE), dir.path());
    dir
}

#[test]
fn a_read_only_open_refuses_a_span_overlapping_level() {
    let dir = fixture_copy();
    let err = match DB::open(options(dir.path(), true)) {
        Ok(_) => panic!("a read-only open served a level whose spans overlap"),
        Err(e) => e,
    };
    assert_eq!(err.kind(), "corruption", "{err}");
    let message = err.to_string();
    assert!(message.contains("level 1"), "{message}");
    assert!(message.contains("read-write open repairs it"), "{message}");
    // It wrote nothing: the directory is still the fixture.
    let mut before: Vec<_> = walk(Path::new(FIXTURE));
    let mut after: Vec<_> = walk(dir.path());
    after.retain(|(name, _)| name != "LOCK");
    before.sort();
    after.sort();
    assert_eq!(before, after);
}

#[test]
fn a_read_write_open_repairs_a_span_overlapping_level_and_changes_no_read() {
    let dir = fixture_copy();
    {
        let db = DB::open(options(dir.path(), false)).unwrap();
        assert!(levels_disjoint(&db), "the open left a level whose spans overlap");
        for seq in [10, 11, 22, 34, 35] {
            check(&db, seq, "repaired");
        }
        db.close().unwrap();
    }
    // The repair is durable: a read-only open accepts the directory now and
    // reads the same.
    let db = DB::open(options(dir.path(), true)).unwrap();
    assert!(levels_disjoint(&db));
    for seq in [10, 11, 22, 34, 35] {
        check(&db, seq, "reopened read-only");
    }
}

#[test]
fn a_repaired_directory_stays_disjoint_through_compaction() {
    let dir = fixture_copy();
    let db = DB::open(options(dir.path(), false)).unwrap();
    let cf = db.get_column_family("w").unwrap();
    db.compact(&cf).unwrap();
    assert!(levels_disjoint(&db));
    for seq in [10, 11, 35] {
        check(&db, seq, "compacted");
    }
}

fn walk(root: &Path) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for e in std::fs::read_dir(&dir).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_dir() {
                stack.push(e.path());
            } else {
                let name = e.path().strip_prefix(root).unwrap().to_string_lossy().into_owned();
                out.push((name, std::fs::read(e.path()).unwrap()));
            }
        }
    }
    out
}

mod mount {
    //! An overlapping run that holds a foreign mount (`attach_part_by_ref`),
    //! which is never rewritten: the open moves the run's other tables to L0
    //! instead of refusing, so the database still opens and reads right.

    use std::time::Duration;

    use ondadb::manifest::{manifest_path, Manifest};
    use ondadb::{ColumnFamilyConfig, Options, PartitionRule, TierDef, DB};

    fn cfg() -> ColumnFamilyConfig {
        ColumnFamilyConfig {
            partition_rules: vec![PartitionRule {
                prefix: b"img/".to_vec(),
                name: "img".into(),
            }],
            min_levels: 2,
            l1_file_count_trigger: 1,
            ..ColumnFamilyConfig::default()
        }
    }

    fn open(dir: &std::path::Path, shared: &std::path::Path, read_only: bool) -> ondadb::Result<DB> {
        let mut opts = Options::new(dir.to_str().unwrap());
        opts.tiers = vec![TierDef::new("cas", shared.to_str().unwrap()).shared()];
        opts.read_only = read_only;
        DB::open(opts)
    }

    fn get(db: &DB, key: &str) -> Option<Vec<u8>> {
        let cf = db.get_column_family("default").unwrap();
        match db.get(&cf, key.as_bytes()) {
            Ok(v) => Some(v),
            Err(e) if e.kind() == "not_found" => None,
            Err(e) => panic!("get {key}: {e}"),
        }
    }

    #[test]
    fn a_run_holding_a_foreign_mount_moves_its_other_tables_to_l0() {
        let shared = tempfile::tempdir().unwrap();
        let d1 = tempfile::tempdir().unwrap();
        let d2 = tempfile::tempdir().unwrap();

        // The publisher seals part `img` onto the shared tier.
        let db1 = open(d1.path(), shared.path(), false).unwrap();
        let cf1 = db1.create_column_family("default", cfg()).unwrap();
        for k in ["img/1", "img/3", "img/5"] {
            db1.put(&cf1, k.as_bytes(), b"mounted", Duration::ZERO).unwrap();
        }
        db1.flush_memtable(&cf1).unwrap();
        db1.compact(&cf1).unwrap();
        db1.move_part_to_tier(&cf1, "img", "cas").unwrap();
        let part = db1.export_part(&cf1, "img").unwrap();

        // The sharer mounts it at the bottom, then writes a key inside its
        // span, which flushes to L0.
        let (mount_id, local_id) = {
            let db2 = open(d2.path(), shared.path(), false).unwrap();
            let cf2 = db2.create_column_family("default", cfg()).unwrap();
            // A bottom level of its own first, so the mount lands at the bottom.
            db2.put(&cf2, b"z", b"local", Duration::ZERO).unwrap();
            db2.flush_memtable(&cf2).unwrap();
            db2.compact(&cf2).unwrap();
            db2.attach_part_by_ref(&cf2, &part, "cas").unwrap();
            db2.put(&cf2, b"img/4", b"local", Duration::ZERO).unwrap();
            db2.flush_memtable(&cf2).unwrap();
            let levels = cf2.table_metadata();
            let bottom = levels.len() - 1;
            assert!(bottom > 0, "{levels:?}");
            let mount = levels[bottom].iter().find(|t| t.min_key == b"img/1").expect("the mount is at the bottom").id;
            let local = levels[0].first().expect("the flush is in L0").id;
            db2.close().unwrap();
            (mount, local)
        };

        // A writer that broke the rule: the local table at the mount's level.
        let path = manifest_path(d2.path());
        let mut manifest = Manifest::load(&path).unwrap();
        let cf = manifest.cfs.iter_mut().find(|c| c.name == "default").unwrap();
        let bottom = cf.sstables.iter().find(|t| t.id == mount_id).unwrap().level;
        cf.sstables.iter_mut().find(|t| t.id == local_id).unwrap().level = bottom;
        manifest.save(&path).unwrap();
        let _ = std::fs::remove_file(d2.path().join("MANIFEST-EDITS"));

        // Read-only: refused, naming the level.
        let err = open(d2.path(), shared.path(), true).map(|_| ()).unwrap_err();
        assert_eq!(err.kind(), "corruption", "{err}");
        assert!(err.to_string().contains(&format!("level {bottom}")), "{err}");

        // Read-write: opens, the local table is in L0, the mount where it was.
        let db2 = open(d2.path(), shared.path(), false).unwrap();
        let cf2 = db2.get_column_family("default").unwrap();
        let levels = cf2.table_metadata();
        assert!(levels[0].iter().any(|t| t.id == local_id), "{levels:?}");
        assert!(levels[bottom as usize].iter().any(|t| t.id == mount_id), "{levels:?}");
        assert!(!levels[bottom as usize].iter().any(|t| t.id == local_id), "{levels:?}");
        for (k, want) in [("img/1", Some("mounted")), ("img/4", Some("local")), ("img/5", Some("mounted")), ("img/2", None), ("z", Some("local"))] {
            assert_eq!(get(&db2, k).as_deref(), want.map(str::as_bytes), "{k}");
        }
        db2.close().unwrap();

        // Durable, and a read-only open now accepts it.
        let db2 = open(d2.path(), shared.path(), true).unwrap();
        assert_eq!(get(&db2, "img/4").as_deref(), Some(&b"local"[..]));
        assert_eq!(get(&db2, "img/3").as_deref(), Some(&b"mounted"[..]));
    }
}
