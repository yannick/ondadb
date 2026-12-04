//! Frozen bytes of a managed-sequence catalog (`CAP_MANAGED_MODE`, common
//! profile): the manifest's managed-state section (database flag `0x8`) and
//! edit op 15, `SetManagedState`, and the catalog `recover_catalog` makes of
//! them.
//!
//! `tests/fixtures/epoch1-managed/` is committed to git. The section is
//! wavesdb's byte for byte, and op 15's payload is the payload of wavesdb's
//! schema-2 op 16, so a wavesdb reader of the common profile must arrive at
//! `EXPECTED` from the same bytes. The cases are the ones a reader can get
//! wrong:
//! - a `SetManagedState` at or below the snapshot's `applied_through` is
//!   skipped, even one that would lower the floor;
//! - each field alone (mask `0x1`, mask `0x2`) and both (mask `0x3`);
//! - the last managed commit raises the reconciled global sequence when no
//!   table reaches it;
//! - a managed catalog that never set either value has **no** section
//!   (`MANIFEST-EMPTY`), and one with only a last commit has a section whose
//!   floor is 0 (`MANIFEST-NO-FLOOR`);
//! - a torn tail ends replay cleanly.
//!
//! Regenerate with `cargo test --test epoch1_managed_corpus -- --ignored` for
//! a reviewed format change only.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use ondadb::config::{Compression, SyncMode};
use ondadb::format::{CAP_EXTENDED_RECORDS, CAP_MANAGED_MODE, CAP_MANIFEST_EDITS};
use ondadb::manifest::{CfManifest, Manifest, SstMeta, WalLayout};
use ondadb::manifest_edit::{
    open_log_for_append, recover_catalog, EditLog, EditLogHeader, Op, VersionEdit,
};

fn fixture_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/epoch1-managed")
}

const FILES: &[&str] = &[
    "MANIFEST",
    "MANIFEST-EDITS",
    "MANIFEST-EMPTY",
    "MANIFEST-NO-FLOOR",
    "EXPECTED",
];

const CAPS: u64 = CAP_EXTENDED_RECORDS | CAP_MANIFEST_EDITS | CAP_MANAGED_MODE;

fn table(id: u64, level: u32, max_seq: u64) -> SstMeta {
    SstMeta {
        id,
        level,
        num_entries: 10 * id,
        num_tombstones: id,
        max_seq,
        klog_size: 4096 * id,
        vlog_size: 0,
        min_key: format!("k{id}a").into_bytes(),
        max_key: format!("k{id}z").into_bytes(),
        partition: None,
        tier: None,
        max_entry_time: None,
        object: None,
        last_compaction_time: None,
        range_count: 0,
        range_min_seq: 0,
        range_max_seq: 0,
        range_min_key: None,
        range_max_key: None,
        table_caps: None,
    }
}

fn config() -> Vec<u8> {
    ondadb::ColumnFamilyConfig {
        compression: Compression::None,
        compression_per_level: Vec::new(),
        sync_mode: SyncMode::Full,
        ..Default::default()
    }
    .encode()
}

/// The snapshot the edit log continues: floor 40, last admitted commit 100.
fn snapshot() -> Manifest {
    Manifest {
        next_file_id: 5,
        global_seq: 100,
        generation: 2,
        applied_through: 2,
        next_edit_id: 3,
        wal_floor: 0,
        discard_seq: 40,
        last_managed_commit: 100,
        wal_layout: WalLayout::Unified,
        instance_nonce: None,
        caps: CAPS,
        cfs: vec![CfManifest {
            name: "default".into(),
            config: config(),
            sstables: vec![table(4, 1, 90)],
            unified_id: None,
        }],
    }
}

/// A managed database just created: the bit, and nothing to say yet.
fn empty() -> Manifest {
    Manifest {
        discard_seq: 0,
        last_managed_commit: 0,
        global_seq: 0,
        next_file_id: 1,
        cfs: Vec::new(),
        ..snapshot()
    }
}

/// Commits admitted, no floor ever set.
fn no_floor() -> Manifest {
    Manifest {
        discard_seq: 0,
        last_managed_commit: 7,
        global_seq: 7,
        ..empty()
    }
}

fn state(discard_seq: Option<u64>, last_managed_commit: Option<u64>) -> Op {
    Op::SetManagedState {
        discard_seq,
        last_managed_commit,
    }
}

fn edits() -> Vec<(u64, VersionEdit)> {
    vec![
        // Inside the snapshot: skipped, never validated. Applied, it would
        // lower the floor from 40 and be refused.
        (2, VersionEdit::new(vec![state(Some(5), None)])),
        // The floor alone (mask 0x1).
        (3, VersionEdit::new(vec![state(Some(60), None)])),
        // The last commit alone (mask 0x2). No table reaches 250: recovery
        // raises the global sequence to it.
        (4, VersionEdit::new(vec![state(None, Some(250))])),
        // Both (mask 0x3), in the edit of the flush that made them true. The
        // values are two-byte uvarints, so the order of the fields shows.
        (
            5,
            VersionEdit::new(vec![
                Op::AddTable {
                    cf: "default".into(),
                    meta: table(5, 0, 300),
                },
                Op::SetNextFileId(6),
                state(Some(250), Some(300)),
            ]),
        ),
    ]
}

/// A torn tail: a record header promising more payload than the file holds.
const TORN_TAIL: [u8; 11] = [64, 0, 0, 0, 0xde, 0xad, 0xbe, 0xef, 1, 2, 3];

fn generate(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    empty().save(dir.join("MANIFEST-EMPTY")).unwrap();
    no_floor().save(dir.join("MANIFEST-NO-FLOOR")).unwrap();
    snapshot().save(dir.join("MANIFEST")).unwrap();
    {
        let mut log = EditLog::create(
            dir,
            EditLogHeader {
                base_applied_through: 1,
                snapshot_generation: 1,
            },
        )
        .unwrap();
        for (id, e) in edits() {
            log.append(id, &e).unwrap();
        }
    }
    let path = dir.join("MANIFEST-EDITS");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.extend_from_slice(&TORN_TAIL);
    std::fs::write(&path, bytes).unwrap();
    let m = recover_catalog(dir).unwrap();
    std::fs::write(dir.join("EXPECTED"), dump(&m)).unwrap();
}

/// A line-oriented dump both engines can print.
fn dump(m: &Manifest) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "next_file_id {}", m.next_file_id);
    let _ = writeln!(s, "global_seq {}", m.global_seq);
    let _ = writeln!(s, "applied_through {}", m.applied_through);
    let _ = writeln!(s, "next_edit_id {}", m.next_edit_id);
    let _ = writeln!(s, "wal_unified {}", m.wal_layout == WalLayout::Unified);
    let _ = writeln!(s, "caps {:#x}", m.caps);
    let _ = writeln!(s, "discard_seq {}", m.discard_seq);
    let _ = writeln!(s, "last_managed_commit {}", m.last_managed_commit);
    for cf in &m.cfs {
        let _ = writeln!(s, "cf {}", cf.name);
        for t in &cf.sstables {
            let _ = writeln!(
                s,
                "  table {} level {} max_seq {}",
                t.id, t.level, t.max_seq
            );
        }
    }
    s
}

#[test]
#[ignore = "regenerates committed fixtures; run manually for a reviewed format change"]
fn regenerate_managed_corpus() {
    let tmp = tempfile::tempdir().unwrap();
    generate(tmp.path());
    std::fs::create_dir_all(fixture_dir()).unwrap();
    for name in FILES {
        std::fs::copy(tmp.path().join(name), fixture_dir().join(name)).unwrap();
    }
}

/// The live encoders, and recovery, reproduce every committed byte.
#[test]
fn the_managed_corpus_is_reproduced() {
    let tmp = tempfile::tempdir().unwrap();
    generate(tmp.path());
    for name in FILES {
        let produced = std::fs::read(tmp.path().join(name)).unwrap();
        let committed = std::fs::read(fixture_dir().join(name)).unwrap();
        assert!(
            produced == committed,
            "{name} moved; if this is a deliberate format change, run \
             `cargo test --test epoch1_managed_corpus -- --ignored`"
        );
    }
}

/// The section, byte by byte, in the committed manifest: database flag `0x8`
/// in the header's flag word, then `discard_seq u64 | last_managed_commit
/// u64` after the fixed fields and the edit cursor.
#[test]
fn the_managed_state_section_is_where_the_spec_puts_it() {
    use ondadb::format::manifest_file::{DB_EDIT_LOG, DB_MANAGED_STATE, DB_UNIFIED_WAL};

    let bytes = std::fs::read(fixture_dir().join("MANIFEST")).unwrap();
    assert_eq!(&bytes[..8], b"YOLODBMF");
    let flags = u32::from_le_bytes(bytes[20..24].try_into().unwrap());
    assert_eq!(flags, DB_UNIFIED_WAL | DB_EDIT_LOG | DB_MANAGED_STATE);
    assert_eq!(DB_MANAGED_STATE, 0x8);
    // Fixed part (magic, version, caps, flags, next_file_id, global_seq: 40
    // bytes) | edit cursor (24) | section.
    let at = 40 + 24;
    assert_eq!(
        u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap()),
        40
    );
    assert_eq!(
        u64::from_le_bytes(bytes[at + 8..at + 16].try_into().unwrap()),
        100
    );

    // No section at all while there is nothing to record...
    let bytes = std::fs::read(fixture_dir().join("MANIFEST-EMPTY")).unwrap();
    let flags = u32::from_le_bytes(bytes[20..24].try_into().unwrap());
    assert_eq!(flags & DB_MANAGED_STATE, 0);
    let m = Manifest::load(fixture_dir().join("MANIFEST-EMPTY")).unwrap();
    assert_eq!(m.caps, CAPS);
    assert_eq!((m.discard_seq, m.last_managed_commit), (0, 0));

    // ...and a floor of 0 beside a last commit is a section, not an absence.
    let bytes = std::fs::read(fixture_dir().join("MANIFEST-NO-FLOOR")).unwrap();
    let flags = u32::from_le_bytes(bytes[20..24].try_into().unwrap());
    assert_ne!(flags & DB_MANAGED_STATE, 0);
    let m = Manifest::load(fixture_dir().join("MANIFEST-NO-FLOOR")).unwrap();
    assert_eq!((m.discard_seq, m.last_managed_commit), (0, 7));
}

/// Op 15's three payload shapes, as they sit in the committed log.
#[test]
fn op_15_payloads_are_in_the_committed_log() {
    let log = std::fs::read(fixture_dir().join("MANIFEST-EDITS")).unwrap();
    let has = |needle: &[u8]| log.windows(needle.len()).any(|w| w == needle);
    // code | mask uvarint | values as uvarints, in ascending bit order.
    assert!(has(&[15, 0x1, 60]), "floor alone");
    assert!(has(&[15, 0x2, 0xFA, 0x01]), "last commit alone (250)");
    assert!(
        has(&[15, 0x3, 0xFA, 0x01, 0xAC, 0x02]),
        "both: floor 250, then last commit 300"
    );
}

/// What the corpus is for, stated outright rather than only snapshotted.
#[test]
fn the_committed_catalog_recovers_as_documented() {
    let tmp = tempfile::tempdir().unwrap();
    for name in ["MANIFEST", "MANIFEST-EDITS"] {
        std::fs::copy(fixture_dir().join(name), tmp.path().join(name)).unwrap();
    }
    let m = recover_catalog(tmp.path()).unwrap();
    assert_eq!((m.applied_through, m.next_edit_id), (5, 6));
    assert_eq!(m.caps, CAPS);
    // Edit 2 (floor 5) was inside the snapshot and never applied.
    assert_eq!((m.discard_seq, m.last_managed_commit), (250, 300));
    assert_eq!((m.next_file_id, m.global_seq), (6, 300));
    assert_eq!(
        std::fs::read_to_string(fixture_dir().join("EXPECTED")).unwrap(),
        dump(&m)
    );

    // Stopping after edit 4: no table reaches 250, the last commit does.
    let log = std::fs::read(tmp.path().join("MANIFEST-EDITS")).unwrap();
    let needle = [15u8, 0x3, 0xFA, 0x01, 0xAC, 0x02];
    let cut = log.windows(needle.len()).position(|w| w == needle).unwrap();
    std::fs::write(tmp.path().join("MANIFEST-EDITS"), &log[..cut]).unwrap();
    let m = recover_catalog(tmp.path()).unwrap();
    assert_eq!(m.applied_through, 4, "the cut record is a torn tail");
    assert_eq!((m.discard_seq, m.last_managed_commit), (60, 250));
    assert_eq!(m.global_seq, 250, "raised past the tables' 90");
}

/// The engine opens the committed catalog as the managed database it
/// describes: floor, admission point and mode.
#[test]
fn the_engine_opens_the_committed_catalog() {
    let tmp = tempfile::tempdir().unwrap();
    for name in ["MANIFEST", "MANIFEST-EDITS"] {
        std::fs::copy(fixture_dir().join(name), tmp.path().join(name)).unwrap();
    }
    // The corpus names tables it does not carry; drop them from the catalog
    // the same way the corpus built it, by an edit.
    {
        let m = recover_catalog(tmp.path()).unwrap();
        let ids: Vec<u64> = m.cfs[0].sstables.iter().map(|t| t.id).collect();
        // Truncates the torn tail away, as a writable open does.
        let mut log = open_log_for_append(tmp.path()).unwrap().unwrap();
        log.append(
            m.next_edit_id,
            &VersionEdit::new(vec![Op::RemoveTables {
                cf: "default".into(),
                ids,
            }]),
        )
        .unwrap();
    }
    let mut opts = ondadb::Options::new(tmp.path().to_str().unwrap());
    opts.unified_memtable = true;
    assert_eq!(
        ondadb::DB::open(opts.clone()).err().map(|e| e.kind()),
        Some("invalid_args"),
        "a managed catalog is not opened as an allocating database"
    );
    // The corpus is a catalog, not a directory: the family it names needs
    // somewhere to live.
    std::fs::create_dir(tmp.path().join(ondadb::format::cf_dir_name("default"))).unwrap();
    opts.managed_mode = true;
    let db = ondadb::DB::open(opts).unwrap();
    assert_eq!(db.discard_seq(), Some(250));
    assert_eq!(db.visible_seq(), 300);
    let cf = db.get_column_family("default").unwrap();
    let mut t = db.begin();
    t.put(&cf, b"k", b"v", std::time::Duration::ZERO).unwrap();
    assert_eq!(t.commit_at(300).unwrap_err().kind(), "sequence_rejected");
    let mut t = db.begin();
    t.put(&cf, b"k", b"v", std::time::Duration::ZERO).unwrap();
    t.commit_at(301).unwrap();
    assert_eq!(
        db.get_at_seq(&cf, b"k", 249).unwrap_err().kind(),
        "history_discarded"
    );
    db.close().unwrap();
}
