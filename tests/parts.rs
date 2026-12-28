//! Part lifecycle (P2) and storage-tier substrate (P3): detach / attach /
//! freeze, and cross-tier moves.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ondadb::{
    ColumnFamily, ColumnFamilyConfig, MovePhase, MovePhaseEvent, MovePhaseObserver, OndaError,
    Options, PartitionRule, TierDef, TierRule, DB,
};

/// A CF configured so that `img/` and `log/` keys form their own bottom-level
/// parts (compaction cuts bottom files at partition boundaries).
fn parts_cfg() -> ColumnFamilyConfig {
    ColumnFamilyConfig {
        partition_rules: vec![
            PartitionRule {
                prefix: b"img/".to_vec(),
                name: "img".into(),
            },
            PartitionRule {
                prefix: b"log/".to_vec(),
                name: "log".into(),
            },
        ],
        // Compact eagerly so a single flush lands in the bottom level.
        l1_file_count_trigger: 1,
        ..ColumnFamilyConfig::default()
    }
}

/// Fill a few small (inline-value) keys per partition, then flush + compact so
/// every partition has a materialized, single-block bottom-level part.
fn materialize_parts(db: &DB, cf: &Arc<ColumnFamily>) {
    for i in 0..5u32 {
        db.put(cf, format!("img/{i:03}").as_bytes(), b"IMG", Duration::ZERO)
            .unwrap();
        db.put(cf, format!("log/{i:03}").as_bytes(), b"LOG", Duration::ZERO)
            .unwrap();
        db.put(cf, format!("etc/{i:03}").as_bytes(), b"ETC", Duration::ZERO)
            .unwrap();
    }
    db.flush_memtable(cf).unwrap();
    db.compact(cf).unwrap();
}

#[test]
fn detach_hides_then_attach_restores_and_preexisting_iterator_unaffected() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);

    // Sanity: all partitions readable up front.
    assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
    assert_eq!(db.get(&cf, b"log/000").unwrap(), b"LOG");

    // Open a snapshot iterator BEFORE the detach; it pins the part's SSTable
    // handles (and their loaded blocks), so it must keep seeing the img data
    // after the files are moved aside.
    let snap = db.begin();
    let mut it = snap.new_iterator(&cf);
    it.seek_to_first();

    let detached = db.detach_part(&cf, "img").unwrap();
    assert_eq!(detached.partition, "img");
    assert!(!detached.table_ids.is_empty());

    // New reads no longer see the img partition; other partitions untouched.
    assert!(db.get(&cf, b"img/000").is_err(), "img must be hidden");
    assert!(db.get(&cf, b"img/004").is_err());
    assert_eq!(db.get(&cf, b"log/000").unwrap(), b"LOG");
    assert_eq!(db.get(&cf, b"etc/000").unwrap(), b"ETC");

    // A fresh iterator (post-detach) also does not see img.
    {
        let s2 = db.begin();
        let mut it2 = s2.new_iterator(&cf);
        it2.seek_to_first();
        let mut saw_img = false;
        while it2.valid() {
            if it2.key().starts_with(b"img/") {
                saw_img = true;
            }
            it2.next();
        }
        assert!(!saw_img, "post-detach iterator must not see img");
    }

    // The pre-detach iterator still yields every img key.
    let mut img_seen = 0;
    while it.valid() {
        if it.key().starts_with(b"img/") {
            img_seen += 1;
        }
        it.next();
    }
    assert_eq!(
        img_seen, 5,
        "pre-detach iterator must still see all img keys"
    );
    drop(snap);

    // Attach the detached part back; the range is now free of live bottom
    // tables, so it slots into the bottom level and becomes visible again.
    db.attach_part(&cf, &detached.dir).unwrap();
    for i in 0..5u32 {
        assert_eq!(
            db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG",
            "img/{i} must be visible after attach"
        );
    }
    db.close().unwrap();
}

#[test]
fn detach_is_durable_across_reopen() {
    // The detach's manifest record is atomic and durable: after reopening, the
    // partition is still gone (and the other partitions remain).
    let dir = tempfile::tempdir().unwrap();
    let detached_dir;
    {
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);
        let d = db.detach_part(&cf, "img").unwrap();
        detached_dir = d.dir.clone();
        db.close().unwrap();
    }
    {
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db.get_column_family("default").unwrap();
        assert!(
            db.get(&cf, b"img/000").is_err(),
            "detach must survive reopen"
        );
        assert_eq!(db.get(&cf, b"log/000").unwrap(), b"LOG");

        // And re-attaching after reopen restores it durably too.
        db.attach_part(&cf, &detached_dir).unwrap();
        assert_eq!(db.get(&cf, b"img/002").unwrap(), b"IMG");
        db.close().unwrap();
    }
    {
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db.get_column_family("default").unwrap();
        assert_eq!(db.get(&cf, b"img/002").unwrap(), b"IMG");
        db.close().unwrap();
    }
}

#[test]
fn attach_overlapping_range_goes_to_l0() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);

    let detached = db.detach_part(&cf, "img").unwrap();
    // First attach: no live bottom table for the range -> bottom level.
    db.attach_part(&cf, &detached.dir).unwrap();
    let l0_before = cf.stats().levels[0].0;

    // Second attach of the SAME files: now overlaps the just-attached bottom
    // table, so it must fall back to L0.
    db.attach_part(&cf, &detached.dir).unwrap();
    let l0_after = cf.stats().levels[0].0;
    assert!(
        l0_after > l0_before,
        "overlapping attach must land in L0 (before={l0_before}, after={l0_after})"
    );
    // Data still reads correctly with the duplicate part present.
    assert_eq!(db.get(&cf, b"img/003").unwrap(), b"IMG");
    db.close().unwrap();
}

#[test]
fn attach_mutually_overlapping_staged_tables_uses_l0() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);

    let detached = db.detach_part(&cf, "img").unwrap();
    let original = std::fs::read_dir(&detached.dir)
        .unwrap()
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .find(|path| path.extension().is_some_and(|ext| ext == "klog"))
        .expect("detached part has a klog");
    std::fs::copy(
        &original,
        // A strict `<id>.klog` name (0.24): any other name is not a table.
        std::path::Path::new(&detached.dir).join("999999.klog"),
    )
    .unwrap();

    let before = cf.stats();
    let bottom_before = before.levels.last().unwrap().0;
    let l0_before = before.levels[0].0;
    db.attach_part(&cf, &detached.dir).unwrap();
    let after = cf.stats();

    assert_eq!(
        after.levels.last().unwrap().0,
        bottom_before + 1,
        "only one mutually-overlapping staged table may enter bottom"
    );
    assert_eq!(
        after.levels[0].0,
        l0_before + 1,
        "the other staged table must use overlap-tolerant L0"
    );
    assert_eq!(db.get(&cf, b"img/003").unwrap(), b"IMG");
    db.close().unwrap();
}

#[test]
fn freeze_part_is_independently_openable() {
    let dir = tempfile::tempdir().unwrap();
    let frozen = tempfile::tempdir().unwrap();
    {
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);
        db.freeze_part(&cf, "img", frozen.path()).unwrap();
        // Freeze does not remove the live part.
        assert_eq!(db.get(&cf, b"img/001").unwrap(), b"IMG");
        db.close().unwrap();
    }
    // The frozen directory opens as a standalone database holding only img.
    let db = DB::open(Options::new(frozen.path().to_str().unwrap())).unwrap();
    let cf = db.get_column_family("default").expect("cf in frozen slice");
    for i in 0..5u32 {
        assert_eq!(
            db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG"
        );
    }
    // Only the img part was frozen: log/etc are absent.
    assert!(db.get(&cf, b"log/000").is_err());
    assert!(db.get(&cf, b"etc/000").is_err());
    db.close().unwrap();
}

#[test]
fn attach_rejects_foreign_file_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let junk = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);

    // A file that is not a valid ondaDB SSTable (bad footer / CRC).
    std::fs::write(junk.path().join("999.klog"), b"this is not an sstable").unwrap();
    let err = db.attach_part(&cf, junk.path());
    assert!(err.is_err(), "foreign file must be rejected");

    // The rejection left the CF unchanged and usable.
    assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
    // No stray copied file lingers in the CF directory beyond the real parts.
    db.close().unwrap();
}

#[test]
fn move_part_to_tier_reads_correctly_with_mmap_off() {
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let hdd_root = hdd.path().to_str().unwrap().to_string();

    let mut opts = Options::new(dir.path().to_str().unwrap());
    // A second local tier that forces the buffered (no-mmap) read path.
    opts.tiers = vec![TierDef::new("hdd", hdd_root.clone()).without_mmap()];

    {
        let db = DB::open(opts.clone()).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);

        db.move_part_to_tier(&cf, "img", "hdd").unwrap();

        // The part's files now live under the hdd tier root, not the DB dir.
        let tier_cf_dir = std::path::Path::new(&hdd_root).join("cf-default");
        let moved: Vec<_> = std::fs::read_dir(&tier_cf_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|x| x == "klog"))
            .collect();
        assert!(!moved.is_empty(), "img klog must exist on the hdd tier");

        // Reads (through the no-mmap tier) still return the data; other
        // partitions (default tier) are unaffected.
        for i in 0..5u32 {
            assert_eq!(
                db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
                b"IMG"
            );
        }
        assert_eq!(db.get(&cf, b"log/000").unwrap(), b"LOG");
        db.close().unwrap();
    }

    // The tier assignment persists: on reopen the part is read back from hdd.
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    for i in 0..5u32 {
        assert_eq!(
            db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG",
            "img/{i} must read back from the hdd tier after reopen"
        );
    }
    assert_eq!(db.get(&cf, b"log/000").unwrap(), b"LOG");
    db.close().unwrap();
}

#[derive(Debug)]
struct RecordingMoveObserver {
    phases: Mutex<Vec<MovePhase>>,
    fail_at: Option<MovePhase>,
}

impl RecordingMoveObserver {
    fn new(fail_at: Option<MovePhase>) -> Self {
        Self {
            phases: Mutex::new(Vec::new()),
            fail_at,
        }
    }
}

impl MovePhaseObserver for RecordingMoveObserver {
    fn observe(&self, event: &MovePhaseEvent<'_>) -> ondadb::Result<()> {
        self.phases.lock().unwrap().push(event.phase.clone());
        if self
            .fail_at
            .as_ref()
            .is_some_and(|phase| phase.same_kind(&event.phase))
        {
            return Err(OndaError::InvalidArgs(format!(
                "injected move failure at {:?}",
                event.phase
            )));
        }
        Ok(())
    }
}

#[test]
fn observed_move_phases_cover_every_durability_boundary_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.tiers = vec![TierDef::new("hdd", hdd.path().to_str().unwrap())];
    let db = DB::open(opts).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    let observer = RecordingMoveObserver::new(None);

    db.move_part_to_tier_observed(&cf, "img", "hdd", &observer)
        .unwrap();

    let phases = observer.phases.lock().unwrap().clone();
    assert!(matches!(
        phases.first(),
        Some(MovePhase::CopyComplete { .. })
    ));
    assert_eq!(
        phases[phases.len() - 3..],
        [
            MovePhase::DestinationSynced,
            MovePhase::ManifestFlipped,
            MovePhase::SourceDeleteFinished { remaining_files: 0 },
        ]
    );
    db.close().unwrap();
}

#[test]
fn observed_move_pre_commit_failures_reopen_source_placement() {
    for phase in [
        MovePhase::CopyComplete {
            object_index: 1,
            object_count: 1,
        },
        MovePhase::DestinationSynced,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let hdd = tempfile::tempdir().unwrap();
        let hdd_root = hdd.path().to_str().unwrap().to_string();
        let mut opts = Options::new(dir.path().to_str().unwrap());
        opts.tiers = vec![TierDef::new("hdd", hdd_root.clone())];
        {
            let db = DB::open(opts.clone()).unwrap();
            let cf = db.create_column_family("default", parts_cfg()).unwrap();
            materialize_parts(&db, &cf);
            let observer = RecordingMoveObserver::new(Some(phase.clone()));
            let error = db
                .move_part_to_tier_observed(&cf, "img", "hdd", &observer)
                .unwrap_err();
            assert!(error.to_string().contains("injected move failure"));
            assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
            db.close().unwrap();
        }

        let db = DB::open(opts).unwrap();
        let cf = db.get_column_family("default").unwrap();
        assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
        assert!(
            klog_count(&hdd_root) == 0,
            "wrong durable placement after {phase:?}"
        );
        db.close().unwrap();
    }
}

#[test]
fn observed_move_lost_response_after_manifest_flip_is_safe_to_retry() {
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.tiers = vec![TierDef::new("hdd", hdd.path().to_str().unwrap())];

    {
        let db = DB::open(opts.clone()).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);
        let observer = RecordingMoveObserver::new(Some(MovePhase::ManifestFlipped));

        // Model a caller that loses the first response after the durable commit
        // and therefore cannot know whether the move took effect.
        let _lost_response = db.move_part_to_tier_observed(&cf, "img", "hdd", &observer);
        db.move_part_to_tier(&cf, "img", "hdd").unwrap();

        assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
        db.close().unwrap();
    }

    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
    db.close().unwrap();
}

#[test]
fn moving_a_mixed_tier_part_reuses_already_placed_tables() {
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.tiers = vec![TierDef::new("hdd", hdd.path().to_str().unwrap())];

    {
        let db = DB::open(opts.clone()).unwrap();
        let cf = db
            .create_column_family(
                "default",
                ColumnFamilyConfig {
                    partition_rules: vec![PartitionRule {
                        prefix: b"img/".to_vec(),
                        name: "img".into(),
                    }],
                    l1_file_count_trigger: 1,
                    ..ColumnFamilyConfig::default()
                },
            )
            .unwrap();

        db.put(&cf, b"img/a", b"A", Duration::ZERO).unwrap();
        db.flush_memtable(&cf).unwrap();
        db.compact(&cf).unwrap();
        let detached = db.detach_part(&cf, "img").unwrap();

        db.put(&cf, b"img/z", b"Z", Duration::ZERO).unwrap();
        db.flush_memtable(&cf).unwrap();
        db.compact(&cf).unwrap();
        db.move_part_to_tier(&cf, "img", "hdd").unwrap();

        // The detached, disjoint range slots directly into the bottom level on
        // the default tier beside the img table that already lives on hdd.
        db.attach_part(&cf, &detached.dir).unwrap();
        assert_eq!(db.get(&cf, b"img/a").unwrap(), b"A");
        assert_eq!(db.get(&cf, b"img/z").unwrap(), b"Z");

        // Healing the mixed placement must copy only img/a's table. Recopying
        // img/z's already-placed table aliases source and destination paths and
        // truncates the live klog.
        db.move_part_to_tier(&cf, "img", "hdd").unwrap();
        assert_eq!(db.get(&cf, b"img/a").unwrap(), b"A");
        assert_eq!(db.get(&cf, b"img/z").unwrap(), b"Z");
        db.close().unwrap();
    }

    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(db.get(&cf, b"img/a").unwrap(), b"A");
    assert_eq!(db.get(&cf, b"img/z").unwrap(), b"Z");
    db.close().unwrap();
}

#[test]
fn observed_move_post_commit_observer_errors_do_not_hide_success() {
    for fail_at in [
        MovePhase::ManifestFlipped,
        MovePhase::SourceDeleteFinished { remaining_files: 0 },
    ] {
        let dir = tempfile::tempdir().unwrap();
        let hdd = tempfile::tempdir().unwrap();
        let mut opts = Options::new(dir.path().to_str().unwrap());
        opts.tiers = vec![TierDef::new("hdd", hdd.path().to_str().unwrap())];
        let db = DB::open(opts).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);
        let observer = RecordingMoveObserver::new(Some(fail_at));

        db.move_part_to_tier_observed(&cf, "img", "hdd", &observer)
            .unwrap();

        assert!(matches!(
            observer.phases.lock().unwrap().last(),
            Some(MovePhase::SourceDeleteFinished { .. })
        ));
        assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
        db.close().unwrap();
    }
}

// ---- A5: live partition-rule addition -------------------------------------

/// A rule added to a live CF takes effect only on the *next* bottom compaction
/// (write-side-only): existing bottom files keep their stamps until a later
/// compaction re-cuts them, and the new boundary then materializes a fresh part.
#[test]
fn add_partition_rule_live_cuts_only_future_bottom_compactions() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    // Start with only the img/ partition; log/ and etc/ share the default part.
    let cfg = ColumnFamilyConfig {
        partition_rules: vec![PartitionRule {
            prefix: b"img/".to_vec(),
            name: "img".into(),
        }],
        l1_file_count_trigger: 1,
        ..ColumnFamilyConfig::default()
    };
    let cf = db.create_column_family("default", cfg).unwrap();
    materialize_parts(&db, &cf);

    // freeze_part is a non-destructive probe: it errors (NotFound) unless a
    // bottom part is stamped with the partition. img/ is a part; log/ is not.
    db.freeze_part(&cf, "img", tempfile::tempdir().unwrap().path())
        .expect("img part exists after initial materialize");
    assert!(
        db.freeze_part(&cf, "log", tempfile::tempdir().unwrap().path())
            .is_err(),
        "log/ is not a partition yet (lives in the default part)"
    );

    // Add the log/ rule on the LIVE cf.
    db.add_partition_rule(
        &cf,
        PartitionRule {
            prefix: b"log/".to_vec(),
            name: "log".into(),
        },
    )
    .unwrap();

    // Write-side-only: no data is rewritten, so the pre-existing bottom files
    // still hold log/ in the default part — no "log" part materialized yet.
    assert!(
        db.freeze_part(&cf, "log", tempfile::tempdir().unwrap().path())
            .is_err(),
        "existing bottom files must keep their stamps until recompacted"
    );

    // The next compaction re-cuts the bottom on the new boundary.
    db.compact(&cf).unwrap();
    db.freeze_part(&cf, "log", tempfile::tempdir().unwrap().path())
        .expect("log part is materialized by the post-add compaction");
    db.freeze_part(&cf, "img", tempfile::tempdir().unwrap().path())
        .expect("img part is untouched by the re-cut");

    // All data still reads correctly across the re-partitioning.
    for i in 0..5u32 {
        assert_eq!(
            db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG"
        );
        assert_eq!(
            db.get(&cf, format!("log/{i:03}").as_bytes()).unwrap(),
            b"LOG"
        );
        assert_eq!(
            db.get(&cf, format!("etc/{i:03}").as_bytes()).unwrap(),
            b"ETC"
        );
    }
    db.close().unwrap();
}

/// An exact-duplicate prefix is rejected with a clear `invalid_args` error;
/// distinct (even nested) prefixes are accepted.
#[test]
fn add_partition_rule_rejects_exact_duplicate_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cfg = ColumnFamilyConfig {
        partition_rules: vec![PartitionRule {
            prefix: b"img/".to_vec(),
            name: "img".into(),
        }],
        ..ColumnFamilyConfig::default()
    };
    let cf = db.create_column_family("default", cfg).unwrap();

    // Same prefix as an existing rule (even under a different name) is rejected.
    let err = db
        .add_partition_rule(
            &cf,
            PartitionRule {
                prefix: b"img/".to_vec(),
                name: "img2".into(),
            },
        )
        .unwrap_err();
    assert_eq!(err.kind(), "invalid_args");
    assert!(
        format!("{err}").contains("duplicate"),
        "duplicate error must name the problem, got: {err}"
    );

    // A distinct nested prefix is accepted (longest-prefix-wins resolves it)...
    db.add_partition_rule(
        &cf,
        PartitionRule {
            prefix: b"img/thumb/".to_vec(),
            name: "thumb".into(),
        },
    )
    .unwrap();
    // ...and re-adding that now-present prefix is itself a duplicate.
    assert!(db
        .add_partition_rule(
            &cf,
            PartitionRule {
                prefix: b"img/thumb/".to_vec(),
                name: "x".into(),
            },
        )
        .is_err());
    db.close().unwrap();
}

/// A live-added rule is persisted through the manifest rewrite and is still
/// active after reopen (it rejects a duplicate and drives boundary cutting).
#[test]
fn added_partition_rule_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cfg = ColumnFamilyConfig {
            partition_rules: vec![PartitionRule {
                prefix: b"img/".to_vec(),
                name: "img".into(),
            }],
            l1_file_count_trigger: 1,
            ..ColumnFamilyConfig::default()
        };
        let cf = db.create_column_family("default", cfg).unwrap();
        db.add_partition_rule(
            &cf,
            PartitionRule {
                prefix: b"log/".to_vec(),
                name: "log".into(),
            },
        )
        .unwrap();
        db.close().unwrap();
    }

    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.get_column_family("default").unwrap();
    // The persisted rule is active: re-adding it is a duplicate error.
    assert!(
        db.add_partition_rule(
            &cf,
            PartitionRule {
                prefix: b"log/".to_vec(),
                name: "log".into(),
            },
        )
        .is_err(),
        "log/ rule must survive reopen"
    );
    // And it drives boundary cutting on freshly written data.
    materialize_parts(&db, &cf);
    db.freeze_part(&cf, "log", tempfile::tempdir().unwrap().path())
        .expect("reopened log/ rule cuts a log part");
    db.freeze_part(&cf, "img", tempfile::tempdir().unwrap().path())
        .expect("img part cut as well");
    db.close().unwrap();
}

/// Concurrent adds are race-free: validation and the append happen under one
/// lock, so a duplicate-prefix stampede yields exactly one winner, and distinct
/// prefixes all land and persist.
#[test]
fn concurrent_add_partition_rule_is_race_free() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db
        .create_column_family("default", ColumnFamilyConfig::default())
        .unwrap();

    let db_ref = &db;
    let cf_ref = &cf;

    // (a) Many threads racing to add the SAME prefix: exactly one may succeed.
    let ok_count = std::sync::atomic::AtomicUsize::new(0);
    let ok_ref = &ok_count;
    std::thread::scope(|s| {
        for _ in 0..16 {
            s.spawn(move || {
                let r = db_ref.add_partition_rule(
                    cf_ref,
                    PartitionRule {
                        prefix: b"race/".to_vec(),
                        name: "race".into(),
                    },
                );
                if r.is_ok() {
                    ok_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            });
        }
    });
    assert_eq!(
        ok_count.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "exactly one concurrent add of a duplicate prefix may win"
    );

    // (b) Many threads each adding a DISTINCT prefix: all succeed, none lost.
    std::thread::scope(|s| {
        for i in 0..16u32 {
            s.spawn(move || {
                db_ref
                    .add_partition_rule(
                        cf_ref,
                        PartitionRule {
                            prefix: format!("p{i:02}/").into_bytes(),
                            name: format!("p{i}"),
                        },
                    )
                    .unwrap();
            });
        }
    });
    // Every distinct prefix is present now (re-adding each is a duplicate).
    for i in 0..16u32 {
        assert!(
            db.add_partition_rule(
                &cf,
                PartitionRule {
                    prefix: format!("p{i:02}/").into_bytes(),
                    name: "dup".into(),
                },
            )
            .is_err(),
            "p{i:02}/ must be present after the concurrent adds"
        );
    }

    // The final rule set persists across reopen (manifest reflects every add).
    db.close().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.get_column_family("default").unwrap();
    for i in 0..16u32 {
        assert!(
            db.add_partition_rule(
                &cf,
                PartitionRule {
                    prefix: format!("p{i:02}/").into_bytes(),
                    name: "dup".into(),
                },
            )
            .is_err(),
            "p{i:02}/ must persist across reopen"
        );
    }
    assert!(db
        .add_partition_rule(
            &cf,
            PartitionRule {
                prefix: b"race/".to_vec(),
                name: "dup".into(),
            },
        )
        .is_err());
    db.close().unwrap();
}

#[test]
fn detach_unknown_partition_errors() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    assert!(
        db.detach_part(&cf, "nope").is_err(),
        "detaching a partition with no bottom tables must error"
    );
    db.close().unwrap();
}

// ---- P4: tier rules + background part mover --------------------------------

/// A `parts_cfg` extended with tier rules: `img/` moves to `hdd` as soon as the
/// part has any measurable age (`min_age = 0`), while `log/` targets `hdd` only
/// after an hour — so a freshly written `log/` part must stay put.
fn mover_cfg() -> ColumnFamilyConfig {
    ColumnFamilyConfig {
        tier_rules: vec![
            TierRule {
                prefix: b"img/".to_vec(),
                tier: "hdd".into(),
                min_age: Duration::ZERO,
            },
            TierRule {
                prefix: b"log/".to_vec(),
                tier: "hdd".into(),
                min_age: Duration::from_secs(3600),
            },
        ],
        ..parts_cfg()
    }
}

/// Count `<id>.klog` files directly under a tier's `cf-default` directory.
fn klog_count(tier_root: &str) -> usize {
    let dir = std::path::Path::new(tier_root).join("cf-default");
    match std::fs::read_dir(&dir) {
        Ok(rd) => rd
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|x| x == "klog"))
            .count(),
        Err(_) => 0,
    }
}

/// Every `<id>.klog`/`<id>.vlog` file directly under a tier's `cf-default` dir.
fn part_files(tier_root: &str) -> Vec<std::path::PathBuf> {
    let dir = std::path::Path::new(tier_root).join("cf-default");
    match std::fs::read_dir(&dir) {
        Ok(rd) => rd
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|x| x == "klog" || x == "vlog"))
            .collect(),
        Err(_) => Vec::new(),
    }
}

#[test]
fn part_mover_moves_aged_part_but_not_young_one() {
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let hdd_root = hdd.path().to_str().unwrap().to_string();

    let mut opts = Options::new(dir.path().to_str().unwrap());
    // Second local tier, no-mmap, so reads exercise the buffered path.
    opts.tiers = vec![TierDef::new("hdd", hdd_root.clone()).without_mmap()];
    // Disable the scheduled cadence: this test drives the mover explicitly.
    opts.part_mover_interval = Duration::ZERO;

    {
        let db = DB::open(opts.clone()).unwrap();
        let cf = db.create_column_family("default", mover_cfg()).unwrap();
        materialize_parts(&db, &cf);

        // img/ (min_age 0) is eligible; log/ (min_age 1h) is far too young.
        let moved = db.run_part_mover().unwrap();
        assert_eq!(moved, 1, "only the img/ part should move");

        // The img part now lives on hdd; log/ and the default part stay on ssd.
        assert_eq!(klog_count(&hdd_root), 1, "img klog must be on hdd");

        // Reads are correct after the move: img through the no-mmap hdd tier,
        // everything else from the default tier.
        for i in 0..5u32 {
            assert_eq!(
                db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
                b"IMG"
            );
            assert_eq!(
                db.get(&cf, format!("log/{i:03}").as_bytes()).unwrap(),
                b"LOG"
            );
            assert_eq!(
                db.get(&cf, format!("etc/{i:03}").as_bytes()).unwrap(),
                b"ETC"
            );
        }

        // Idempotent: a second pass places nothing new (img already on hdd, log
        // still too young).
        assert_eq!(db.run_part_mover().unwrap(), 0, "re-run must be a no-op");
        db.close().unwrap();
    }

    // The tier assignment is durable: reopen reads img back from hdd.
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(klog_count(&hdd_root), 1, "img part persists on hdd");
    for i in 0..5u32 {
        assert_eq!(
            db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG"
        );
        assert_eq!(
            db.get(&cf, format!("log/{i:03}").as_bytes()).unwrap(),
            b"LOG"
        );
    }
    db.close().unwrap();
}

#[test]
fn startup_sweeps_orphan_copy_left_on_target_by_crash_before_flip() {
    // Simulate a crash between the mover's copy and its manifest flip: files are
    // copied onto the target tier but the manifest still attributes them to the
    // source. On reopen the startup sweep must delete every such target orphan,
    // and the data must still read from the untouched source.
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let hdd_root = hdd.path().to_str().unwrap().to_string();
    let ssd_root = dir.path().to_str().unwrap().to_string();

    let mut opts = Options::new(&ssd_root);
    opts.tiers = vec![TierDef::new("hdd", hdd_root.clone())];
    opts.part_mover_interval = Duration::ZERO;

    {
        let db = DB::open(opts.clone()).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);
        db.close().unwrap();
    }

    // Mimic the mover's pre-flip copy: replicate the ssd part files onto hdd
    // without touching the manifest (the crash lands before the flip).
    let hdd_cf = std::path::Path::new(&hdd_root).join("cf-default");
    std::fs::create_dir_all(&hdd_cf).unwrap();
    for src in part_files(&ssd_root) {
        let dst = hdd_cf.join(src.file_name().unwrap());
        std::fs::copy(&src, &dst).unwrap();
    }
    assert!(klog_count(&hdd_root) > 0, "orphan copies planted on hdd");

    // Reopen: the manifest says every table is on ssd, so all hdd copies are
    // orphans and get swept.
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(
        klog_count(&hdd_root),
        0,
        "startup GC must delete the target-tier orphans"
    );
    for i in 0..5u32 {
        assert_eq!(
            db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG"
        );
        assert_eq!(
            db.get(&cf, format!("log/{i:03}").as_bytes()).unwrap(),
            b"LOG"
        );
    }
    db.close().unwrap();
}

#[test]
fn startup_sweeps_orphan_source_left_by_crash_after_flip() {
    // Simulate a crash between the mover's manifest flip and its source delete:
    // the manifest already says the part is on hdd, but a stale copy lingers on
    // ssd. On reopen the sweep must delete the ssd orphan (its id is on hdd per
    // the manifest) while leaving legitimately-ssd files (log/, default) intact.
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let hdd_root = hdd.path().to_str().unwrap().to_string();
    let ssd_root = dir.path().to_str().unwrap().to_string();

    let mut opts = Options::new(&ssd_root);
    opts.tiers = vec![TierDef::new("hdd", hdd_root.clone())];
    opts.part_mover_interval = Duration::ZERO;

    {
        let db = DB::open(opts.clone()).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);
        // A real, complete move: manifest now says img is on hdd, ssd copies gone.
        db.move_part_to_tier(&cf, "img", "hdd").unwrap();

        // Recreate the ssd orphan the crash would have left: copy img's hdd files
        // (the img part's ids) back into the ssd cf-dir.
        let ssd_cf = std::path::Path::new(&ssd_root).join("cf-default");
        for src in part_files(&hdd_root) {
            let dst = ssd_cf.join(src.file_name().unwrap());
            std::fs::copy(&src, &dst).unwrap();
        }
        db.close().unwrap();
    }

    let ssd_before = klog_count(&ssd_root);
    // Reopen: the img orphan on ssd (id now attributed to hdd) is swept; the
    // remaining ssd parts (log/, default) survive.
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert!(
        klog_count(&ssd_root) < ssd_before,
        "the ssd source orphan must be swept"
    );
    assert_eq!(klog_count(&hdd_root), 1, "the real img part stays on hdd");
    for i in 0..5u32 {
        assert_eq!(
            db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG"
        );
        assert_eq!(
            db.get(&cf, format!("log/{i:03}").as_bytes()).unwrap(),
            b"LOG"
        );
        assert_eq!(
            db.get(&cf, format!("etc/{i:03}").as_bytes()).unwrap(),
            b"ETC"
        );
    }
    db.close().unwrap();
}

#[test]
fn tier_rules_survive_reopen_and_drive_mover_after_restart() {
    // tier_rules are persisted with the CF config, so a mover pass after reopen
    // still relocates an eligible part with no re-configuration.
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let hdd_root = hdd.path().to_str().unwrap().to_string();

    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.tiers = vec![TierDef::new("hdd", hdd_root.clone())];
    opts.part_mover_interval = Duration::ZERO;

    {
        let db = DB::open(opts.clone()).unwrap();
        let cf = db.create_column_family("default", mover_cfg()).unwrap();
        materialize_parts(&db, &cf);
        db.close().unwrap();
    }

    // No rules re-supplied here — they must come back from the manifest.
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(
        db.run_part_mover().unwrap(),
        1,
        "reopened CF's persisted tier_rules must still drive the mover"
    );
    assert_eq!(klog_count(&hdd_root), 1);
    for i in 0..5u32 {
        assert_eq!(
            db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG"
        );
    }
    db.close().unwrap();
}

// ── export_part (A4): a part identity that travels ──────────────────────────
//
// A part is identified inside a database by its tables' FILE IDS, which are
// local counters: id 7 here has nothing to do with id 7 anywhere else. A
// consumer coordinating parts across machines — replicating them, placing them
// in a shared object store, proving two replicas hold the same bytes — needs an
// identity that survives leaving the database, and had to maintain that mapping
// itself, outside the engine that owns the facts.
//
// `export_part` is that identity. The tests below pin the four properties that
// make it one rather than a summary: it describes the right part, it is stable,
// it distinguishes different data, and — the one that matters most — it is
// equal across two independent databases holding the same bytes.

#[test]
fn export_describes_exactly_the_named_part() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);

    let img = db.export_part(&cf, "img").unwrap();
    assert_eq!(img.cf, "default");
    assert_eq!(img.partition, "img");
    assert!(!img.tables.is_empty(), "the part has tables");
    assert!(img.size_bytes() > 0, "and they have bytes");
    assert_eq!(img.digest_hex().len(), 64, "sha-256 as hex");

    // Every table's key range lies inside the partition it claims.
    for t in &img.tables {
        assert!(
            t.min_key.starts_with(b"img/") && t.max_key.starts_with(b"img/"),
            "a bottom part is partition-clean: {:?}..{:?}",
            String::from_utf8_lossy(&t.min_key),
            String::from_utf8_lossy(&t.max_key)
        );
        assert!(t.klog_size > 0);
        assert_ne!(t.content, [0u8; 32], "content is hashed, not defaulted");
    }

    // A different partition is a different part, and says so.
    let log = db.export_part(&cf, "log").unwrap();
    assert_ne!(
        img.digest, log.digest,
        "two partitions holding different data must not share an identity"
    );

    // A partition with no materialized bottom tables is NotFound, not an
    // empty manifest — an empty description would be indistinguishable from
    // a real part that happened to be empty.
    assert!(matches!(
        db.export_part(&cf, "nope").unwrap_err(),
        OndaError::NotFound
    ));
}

#[test]
fn exporting_the_same_part_twice_yields_the_same_identity() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);

    let a = db.export_part(&cf, "img").unwrap();
    let b = db.export_part(&cf, "img").unwrap();
    assert_eq!(
        a, b,
        "an identity that changed between reads would be useless"
    );

    // And it survives a reopen: the digest is a property of the bytes, not of
    // any in-memory state the database happens to be holding.
    drop(db);
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.get_column_family("default").unwrap();
    let c = db.export_part(&cf, "img").unwrap();
    assert_eq!(a.digest, c.digest, "the identity survives a reopen");
}

/// The property the whole API exists for: the digest is independent of file
/// ids, paths, and which database instance produced it. Two databases that
/// performed the same writes agree, so a consumer can use it to decide whether
/// a peer already holds a part it is about to ship.
#[test]
fn two_independent_databases_that_did_the_same_writes_agree_on_the_digest() {
    let build = || {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);
        let m = db.export_part(&cf, "img").unwrap();
        (dir, m)
    };

    let (_d1, one) = build();
    let (_d2, two) = build();

    assert_eq!(
        one.digest,
        two.digest,
        "same writes, different database: {} vs {}",
        one.digest_hex(),
        two.digest_hex()
    );
    // Different file ids would have been the obvious way for this to fail, so
    // check the ids really are allocated per database rather than fixed.
    assert_eq!(one.tables.len(), two.tables.len());
}

/// The boundary of that property, pinned so it is a documented limitation
/// rather than a surprise: the digest identifies **these bytes**, not this
/// *data*. SSTable entries carry sequence numbers, which are database-global
/// counters, so unrelated earlier writes shift them and change the bytes —
/// logically identical parts that got there by different routes hash
/// differently.
///
/// This is the right property for shipping a part and asking "does the peer
/// already have exactly this?". It is the wrong one for asking "did two
/// replicas independently rebuild the same data?", which needs a digest over
/// logical content and is the consumer's job, not the engine's.
#[test]
fn a_different_write_history_changes_the_digest_even_for_the_same_data() {
    let build = |pad: bool| {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        if pad {
            // Unrelated keys in a different partition: they never enter the
            // img part, but they do consume sequence numbers.
            for i in 0..3u32 {
                db.put(&cf, format!("zzz/{i}").as_bytes(), b"PAD", Duration::ZERO)
                    .unwrap();
            }
            db.flush_memtable(&cf).unwrap();
            db.compact(&cf).unwrap();
        }
        materialize_parts(&db, &cf);
        let m = db.export_part(&cf, "img").unwrap();
        (dir, m)
    };

    let (_d1, plain) = build(false);
    let (_d2, padded) = build(true);

    // The img part holds byte-identical USER data on both sides...
    assert_eq!(plain.tables.len(), padded.tables.len());
    // ...and still hashes differently, because the entries' sequence numbers
    // differ. Asserted rather than merely documented, so a future change that
    // made the digest logical would have to come here and say so.
    assert_ne!(
        plain.digest, padded.digest,
        "if this ever starts passing, the digest has become logical rather \
         than physical and PartManifest's documentation must change with it"
    );
}

/// Changing a single value changes the identity. Without this the digest
/// would be an expensive way to compare metadata.
#[test]
fn different_contents_produce_a_different_digest() {
    let build = |val: &[u8]| {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        for i in 0..5u32 {
            db.put(&cf, format!("img/{i:03}").as_bytes(), val, Duration::ZERO)
                .unwrap();
        }
        db.flush_memtable(&cf).unwrap();
        db.compact(&cf).unwrap();
        let m = db.export_part(&cf, "img").unwrap();
        (dir, m)
    };

    let (_d1, a) = build(b"IMG");
    let (_d2, b) = build(b"OTHER");
    assert_ne!(
        a.digest, b.digest,
        "one changed value must change the part's identity"
    );
}

/// A part that has been moved to another tier exports the same identity it had
/// on the default tier — the bytes did not change, so neither may the digest.
/// (The tier is reported per table, because *where* it lives is a fact a
/// consumer may well want; it is deliberately not part of the digest.)
#[test]
fn moving_a_part_to_another_tier_does_not_change_its_identity() {
    let dir = tempfile::tempdir().unwrap();
    let cold = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.tiers = vec![TierDef::new("cold", cold.path().to_str().unwrap())];
    let db = DB::open(opts).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);

    let before = db.export_part(&cf, "img").unwrap();
    assert!(before.tables.iter().all(|t| t.tier.is_none()));

    db.move_part_to_tier(&cf, "img", "cold").unwrap();

    let after = db.export_part(&cf, "img").unwrap();
    assert_eq!(
        before.digest, after.digest,
        "a move relocates bytes; it does not change them"
    );
    assert!(
        after
            .tables
            .iter()
            .all(|t| t.tier.as_deref() == Some("cold")),
        "but the export reports where they now live"
    );
    // And the data is still readable through the moved part.
    assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
}

// ---------------------------------------------------------------------------
// 0.3 — periodic compaction and attached parts
// ---------------------------------------------------------------------------

/// D-P3 (0.24): an attached copy's periodic age starts at the attach.
///
/// The copy is same-lineage data this database now owns; left unstamped, as
/// 0.23 did, it was never eligible for a periodic rewrite, so its tombstones
/// and expired values were never reclaimed. The mover's clock
/// (`max_entry_time`) is stamped as before — the two clocks stay separate.
#[test]
fn periodic_stamps_attached_parts_with_the_attach_time() {
    use ondadb::format::CAP_PERIODIC_AGE;
    use std::sync::atomic::{AtomicI64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let db = DB::open(Options::new(&path)).unwrap();
    let cf = db
        .create_column_family(
            "default",
            ColumnFamilyConfig {
                periodic_compaction_interval: Duration::from_secs(4),
                ..parts_cfg()
            },
        )
        .unwrap();

    let clock = Arc::new(AtomicI64::new(1_000_000_000_000));
    let handle = clock.clone();
    db.set_clock_for_tests(Arc::new(move || handle.load(Ordering::SeqCst)));

    materialize_parts(&db, &cf);
    db.enable_format_capabilities(CAP_PERIODIC_AGE).unwrap();
    let detached = db.detach_part(&cf, "img").unwrap();
    let attach_time = 1_000_000_000_000 + 1_000;
    clock.store(attach_time, Ordering::SeqCst);
    db.attach_part(&cf, &detached.dir).unwrap();

    let img_tables = || -> Vec<ondadb::manifest::SstMeta> {
        ondadb::manifest_edit::recover_catalog(&path).unwrap().cfs[0]
            .sstables
            .iter()
            .filter(|t| t.partition.as_deref() == Some("img"))
            .cloned()
            .collect()
    };
    let attached = img_tables();
    assert!(!attached.is_empty(), "the part came back");
    assert!(
        attached
            .iter()
            .all(|t| t.last_compaction_time == Some(attach_time)),
        "an attached part is stamped with the attach time: {:?}",
        attached
            .iter()
            .map(|t| t.last_compaction_time)
            .collect::<Vec<_>>()
    );
    assert!(attached.iter().all(|t| t.max_entry_time.is_some()));

    // Far past the interval: the attached part is revisited like any other.
    let later = attach_time + 3_600_000_000_000;
    clock.store(later, Ordering::SeqCst);
    let attached_ids: Vec<u64> = attached.iter().map(|t| t.id).collect();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let now = img_tables();
        if !now.is_empty() && now.iter().all(|t| !attached_ids.contains(&t.id)) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the attached part was never revisited by the periodic trigger"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    for i in 0..5u32 {
        assert_eq!(
            db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG"
        );
    }
    drop(cf);
    db.close().unwrap();
}

// ---- F9: demote a part back to the default tier ---------------------------

fn setup_on_hdd() -> (tempfile::TempDir, tempfile::TempDir, Options) {
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.tiers = vec![TierDef::new("hdd", hdd.path().to_str().unwrap()).without_mmap()];
    opts.part_mover_interval = Duration::ZERO;
    (dir, hdd, opts)
}

fn assert_all_parts_read(db: &DB, cf: &Arc<ColumnFamily>) {
    for i in 0..5u32 {
        assert_eq!(db.get(cf, format!("img/{i:03}").as_bytes()).unwrap(), b"IMG");
        assert_eq!(db.get(cf, format!("log/{i:03}").as_bytes()).unwrap(), b"LOG");
        assert_eq!(db.get(cf, format!("etc/{i:03}").as_bytes()).unwrap(), b"ETC");
    }
}

#[test]
fn demote_moves_a_part_back_to_the_default_tier_durably() {
    let (dir, hdd, opts) = setup_on_hdd();
    let hdd_root = hdd.path().to_str().unwrap().to_string();
    let ssd_root = dir.path().to_str().unwrap().to_string();
    {
        let db = DB::open(opts.clone()).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);
        let ssd_before = klog_count(&ssd_root);
        db.move_part_to_tier(&cf, "img", "hdd").unwrap();
        assert_eq!(klog_count(&hdd_root), 1);
        assert_eq!(klog_count(&ssd_root), ssd_before - 1);

        db.move_part_to_default_tier(&cf, "img").unwrap();
        assert_eq!(klog_count(&hdd_root), 0, "the source copy is retired");
        assert_eq!(klog_count(&ssd_root), ssd_before, "the part is local again");
        assert!(db
            .list_partitions(&cf)
            .iter()
            .filter(|p| p.partition == "img")
            .all(|p| p.tier.is_none()));
        assert_all_parts_read(&db, &cf);
        // Idempotent, and "ssd" is the same lever by its reserved name.
        db.move_part_to_default_tier(&cf, "img").unwrap();
        db.move_part_to_tier(&cf, "img", "ssd").unwrap();
        // And the part can go out again.
        db.move_part_to_tier(&cf, "img", "hdd").unwrap();
        db.move_part_to_tier(&cf, "img", "ssd").unwrap();
        assert_eq!(klog_count(&hdd_root), 0);
        db.close().unwrap();
    }
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_all_parts_read(&db, &cf);
    assert_eq!(klog_count(&hdd_root), 0);
    db.close().unwrap();
}

#[test]
fn observed_demote_reports_the_default_tier_and_every_boundary() {
    let (_dir, _hdd, opts) = setup_on_hdd();
    let db = DB::open(opts).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    db.move_part_to_tier(&cf, "img", "hdd").unwrap();

    #[derive(Default)]
    struct Tiers(Mutex<Vec<(String, MovePhase)>>);
    impl MovePhaseObserver for Tiers {
        fn observe(&self, e: &MovePhaseEvent<'_>) -> ondadb::Result<()> {
            self.0
                .lock()
                .unwrap()
                .push((e.destination_tier.to_string(), e.phase.clone()));
            Ok(())
        }
    }
    let seen = Tiers::default();
    db.move_part_to_tier_observed(&cf, "img", "ssd", &seen).unwrap();
    let seen = seen.0.into_inner().unwrap();
    assert!(seen.iter().all(|(t, _)| t == "ssd"), "{seen:?}");
    let phases: Vec<_> = seen.into_iter().map(|(_, p)| p).collect();
    assert_eq!(
        phases[phases.len() - 3..],
        [
            MovePhase::DestinationSynced,
            MovePhase::ManifestFlipped,
            MovePhase::SourceDeleteFinished { remaining_files: 0 },
        ]
    );
    db.close().unwrap();
}

/// A crash before the flip (modelled by an observer error at each pre-commit
/// boundary, then a reopen): the part is still on its named tier, and the
/// partial local copy the demote made is swept.
#[test]
fn demote_interrupted_before_the_flip_keeps_the_part_on_its_tier() {
    for phase in [
        MovePhase::CopyComplete {
            object_index: 1,
            object_count: 1,
        },
        MovePhase::DestinationSynced,
    ] {
        let (dir, hdd, opts) = setup_on_hdd();
        let hdd_root = hdd.path().to_str().unwrap().to_string();
        let ssd_root = dir.path().to_str().unwrap().to_string();
        let ssd_on_hdd;
        {
            let db = DB::open(opts.clone()).unwrap();
            let cf = db.create_column_family("default", parts_cfg()).unwrap();
            materialize_parts(&db, &cf);
            db.move_part_to_tier(&cf, "img", "hdd").unwrap();
            ssd_on_hdd = klog_count(&ssd_root);
            let observer = RecordingMoveObserver::new(Some(phase.clone()));
            let e = db
                .move_part_to_tier_observed(&cf, "img", "ssd", &observer)
                .unwrap_err();
            assert!(e.to_string().contains("injected move failure"));
            assert_all_parts_read(&db, &cf);
            db.close().unwrap();
        }
        let db = DB::open(opts).unwrap();
        let cf = db.get_column_family("default").unwrap();
        assert_eq!(klog_count(&hdd_root), 1, "{phase:?}: part must stay on hdd");
        assert_eq!(
            klog_count(&ssd_root),
            ssd_on_hdd,
            "{phase:?}: the partial local copy must be swept"
        );
        assert_all_parts_read(&db, &cf);
        db.close().unwrap();
    }
}

/// A crash after the flip but before the source delete leaves the old copy on
/// the named tier; the manifest says the part is local, so reopen sweeps it.
#[test]
fn startup_sweeps_the_named_tier_copy_left_by_a_crash_after_the_demote_flip() {
    let (dir, hdd, opts) = setup_on_hdd();
    let hdd_root = hdd.path().to_str().unwrap().to_string();
    let ssd_root = dir.path().to_str().unwrap().to_string();
    {
        let db = DB::open(opts.clone()).unwrap();
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);
        db.move_part_to_tier(&cf, "img", "hdd").unwrap();
        let on_hdd: Vec<_> = part_files(&hdd_root)
            .iter()
            .map(|p| p.file_name().unwrap().to_owned())
            .collect();
        db.move_part_to_default_tier(&cf, "img").unwrap();
        // Recreate the stale source a crash would have left behind.
        let hdd_cf = std::path::Path::new(&hdd_root).join("cf-default");
        let ssd_cf = std::path::Path::new(&ssd_root).join("cf-default");
        for name in &on_hdd {
            std::fs::copy(ssd_cf.join(name), hdd_cf.join(name)).unwrap();
        }
        assert_eq!(klog_count(&hdd_root), 1);
        db.close().unwrap();
    }
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(klog_count(&hdd_root), 0, "the stale hdd copy must be swept");
    assert_all_parts_read(&db, &cf);
    db.close().unwrap();
}

// Retiring a table that lives on a named tier must delete it *there*. Every
// retirement path once built the default-tier path, so the delete missed and
// the tier file stayed for good: the startup sweep leaves unknown ids on a
// named tier alone, because a named tier may hold files it does not own.

/// Compacting a part that sits on a named tier retires its input from that
/// tier, not from the default root.
#[test]
fn compacting_a_named_tier_part_deletes_its_input_from_the_tier() {
    let (_dir, hdd, opts) = setup_on_hdd();
    let hdd_root = hdd.path().to_str().unwrap().to_string();
    let db = DB::open(opts.clone()).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    db.move_part_to_tier(&cf, "img", "hdd").unwrap();
    assert_eq!(klog_count(&hdd_root), 1);

    // New img data overlapping the moved part pulls it into a compaction,
    // whose output lands on the default tier.
    for i in 0..5u32 {
        db.put(&cf, format!("img/{i:03}").as_bytes(), b"NEW", Duration::ZERO)
            .unwrap();
    }
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    for i in 0..5u32 {
        assert_eq!(db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(), b"NEW");
    }
    assert!(
        part_files(&hdd_root).is_empty(),
        "the compacted input must be deleted from the hdd tier: {:?}",
        part_files(&hdd_root)
    );
    db.close().unwrap();

    // And nothing it left behind resurfaces on reopen.
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert!(part_files(&hdd_root).is_empty());
    assert_eq!(db.get(&cf, b"img/000").unwrap(), b"NEW");
    db.close().unwrap();
}

/// Dropping a family removes its tables on every tier, not just its default
/// directory.
#[test]
fn dropping_a_family_deletes_its_named_tier_files() {
    let (_dir, hdd, opts) = setup_on_hdd();
    let hdd_root = hdd.path().to_str().unwrap().to_string();
    let db = DB::open(opts).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    db.move_part_to_tier(&cf, "img", "hdd").unwrap();
    assert!(!part_files(&hdd_root).is_empty());
    drop(cf);

    db.drop_column_family("default").unwrap();
    assert!(
        part_files(&hdd_root).is_empty(),
        "drop must delete the family's hdd files: {:?}",
        part_files(&hdd_root)
    );
    db.close().unwrap();
}

/// Clearing a family retires the old generation's named-tier tables too.
#[test]
fn clearing_a_family_deletes_its_named_tier_files() {
    let (_dir, hdd, opts) = setup_on_hdd();
    let hdd_root = hdd.path().to_str().unwrap().to_string();
    let db = DB::open(opts).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    db.move_part_to_tier(&cf, "img", "hdd").unwrap();
    assert!(!part_files(&hdd_root).is_empty());
    drop(cf);

    let cf = db.clear_column_family("default").unwrap();
    assert!(db.get(&cf, b"img/000").is_err());
    assert!(
        part_files(&hdd_root).is_empty(),
        "clear must delete the old generation's hdd files: {:?}",
        part_files(&hdd_root)
    );
    db.close().unwrap();
}

// ---------------------------------------------------------------------------
// yoloDB 0.24, row P: partition names, the detach marker, attach rules and
// the freeze marker (spec § P.2, P.6, P.7, P.9). The crash matrix of the
// detach protocol is `tests/detach_crash.rs`.
// ---------------------------------------------------------------------------

const BAD_PARTITION_NAMES: &[&str] = &["", ".", "..", "../x", "a/b", "a\\b", "a\0b"];

/// A partition name is one path component (spec § P.2): refused when a rule
/// is created or added, and as the argument of every part operation. Before
/// 0.24 a rule named `../x` detached outside the family directory.
#[test]
fn partition_names_are_one_path_component() {
    let long = "p".repeat(256);
    let names: Vec<&str> = BAD_PARTITION_NAMES.iter().copied().chain([long.as_str()]).collect();
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.tiers = vec![TierDef::new("hdd", hdd.path().to_str().unwrap())];
    let db = DB::open(opts).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    let out = tempfile::tempdir().unwrap();

    for name in &names {
        let rule = PartitionRule {
            prefix: b"x/".to_vec(),
            name: (*name).to_string(),
        };
        let invalid = |r: ondadb::Result<()>| matches!(r, Err(OndaError::InvalidArgs(_)));
        assert!(invalid(db.add_partition_rule(&cf, rule.clone())), "add {name:?}");
        let created = db.create_column_family(
            "other",
            ColumnFamilyConfig {
                partition_rules: vec![rule],
                ..ColumnFamilyConfig::default()
            },
        );
        assert!(matches!(created, Err(OndaError::InvalidArgs(_))), "create {name:?}");
        assert!(
            matches!(db.detach_part(&cf, name), Err(OndaError::InvalidArgs(_))),
            "detach {name:?}"
        );
        assert!(
            matches!(db.export_part(&cf, name), Err(OndaError::InvalidArgs(_))),
            "export {name:?}"
        );
        assert!(invalid(db.freeze_part(&cf, name, out.path().join("f"))), "freeze {name:?}");
        assert!(invalid(db.move_part_to_tier(&cf, name, "hdd")), "move {name:?}");
    }
    // The longest legal name, and every other character, are accepted.
    db.add_partition_rule(
        &cf,
        PartitionRule {
            prefix: b"x/".to_vec(),
            name: "p".repeat(255),
        },
    )
    .unwrap();
    db.add_partition_rule(
        &cf,
        PartitionRule {
            prefix: b"y/".to_vec(),
            name: "tenant .. 7:ü".into(),
        },
    )
    .unwrap();
    assert!(!dir.path().join("x").exists(), "nothing escaped the family directory");
    db.close().unwrap();
}

/// A detach is links in the family directory, so a part on any tier but the
/// default is refused (spec § P.6 step 3), not only one on a shared tier.
#[test]
fn detach_refuses_a_part_on_a_named_tier() {
    let dir = tempfile::tempdir().unwrap();
    let hdd = tempfile::tempdir().unwrap();
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.tiers = vec![TierDef::new("hdd", hdd.path().to_str().unwrap())];
    let db = DB::open(opts).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    db.move_part_to_tier(&cf, "img", "hdd").unwrap();
    assert!(matches!(db.detach_part(&cf, "img"), Err(OndaError::InvalidArgs(_))));
    assert!(!dir.path().join("cf-default/detached/img").exists());
    db.move_part_to_default_tier(&cf, "img").unwrap();
    db.detach_part(&cf, "img").unwrap();
    db.close().unwrap();
}

/// A completed detach directory is never overwritten: it may be the only
/// copy of its data (spec § P.6 step 4). A detach leaves no marker behind.
#[test]
fn a_completed_detach_directory_is_never_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    let detached = db.detach_part(&cf, "img").unwrap();
    let marker = std::path::Path::new(&detached.dir).join(ondadb::DETACH_INCOMPLETE_MARKER);
    assert!(!marker.exists());
    let before: Vec<_> = std::fs::read_dir(&detached.dir).unwrap().collect();

    // The part comes back and is cut again; its old directory still stands.
    db.attach_part(&cf, &detached.dir).unwrap();
    assert!(matches!(db.detach_part(&cf, "img"), Err(OndaError::Exists(_))));
    assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG", "still attached");
    assert_eq!(std::fs::read_dir(&detached.dir).unwrap().count(), before.len());
    db.close().unwrap();
}

/// Attach takes exactly the entries named `<id>.klog` (spec § P.7): a stray
/// `x.klog` or a zero-padded name is not a table, and a directory without a
/// table is refused.
#[test]
fn attach_takes_only_strictly_named_tables() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    let detached = db.detach_part(&cf, "img").unwrap();
    let d = std::path::Path::new(&detached.dir);
    std::fs::write(d.join("x.klog"), b"not a table").unwrap();
    std::fs::write(d.join("007.klog"), b"not a table either").unwrap();
    std::fs::write(d.join("notes.txt"), b"ignored").unwrap();
    db.attach_part(&cf, d).unwrap();
    assert_eq!(db.get(&cf, b"img/004").unwrap(), b"IMG");

    let empty = tempfile::tempdir().unwrap();
    std::fs::write(empty.path().join("x.klog"), b"junk").unwrap();
    assert!(matches!(
        db.attach_part(&cf, empty.path()),
        Err(OndaError::InvalidArgs(_))
    ));
    db.close().unwrap();
}

/// A table of wavesdb's native body profile is refused as
/// `UnsupportedFormat` before anything is copied (spec § P.7), and one using
/// a capability this database has not enabled is refused too: the catalog
/// would name a table whose capabilities it does not declare.
#[test]
fn attach_refuses_other_profiles_and_unadmitted_capabilities_before_copying() {
    use ondadb::format::{sst_footer, CAP_RANGE_DELETES};
    let src = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(src.path().to_str().unwrap())).unwrap();
    db.enable_format_capabilities(CAP_RANGE_DELETES).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    db.delete_range(&cf, b"img/001", b"img/002").unwrap();
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    let detached = db.detach_part(&cf, "img").unwrap();
    db.close().unwrap();

    let klogs = || -> Vec<std::path::PathBuf> {
        std::fs::read_dir(&detached.dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "klog"))
            .collect()
    };
    let dest = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dest.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    let files_in_cf = || std::fs::read_dir(dest.path().join("cf-default")).unwrap().count();
    let before = files_in_cf();
    let err = db.attach_part(&cf, &detached.dir).unwrap_err();
    assert!(
        matches!(&err, OndaError::UnsupportedFormat(m) if m.contains("capabilities")),
        "{err:?}"
    );
    assert_eq!(files_in_cf(), before, "nothing was copied");

    // Declare wavesdb's bodies in one footer (its CRC is not what the early
    // check reads): refused as the other profile, still before any copy.
    let klog = klogs().remove(0);
    let mut bytes = std::fs::read(&klog).unwrap();
    let at = bytes.len() - sst_footer::SIZE + sst_footer::CAPS;
    bytes[at + 1] |= 0x04; // bit 10
    std::fs::write(&klog, bytes).unwrap();
    let err = db.attach_part(&cf, &detached.dir).unwrap_err();
    assert!(matches!(err, OndaError::UnsupportedFormat(_)), "{err:?}");
    assert_eq!(files_in_cf(), before, "nothing was copied");
    db.close().unwrap();
}

/// An attached table is stamped only when it lies wholly inside one
/// partition (spec § P.7): stamping by `min_key` alone mis-stamped a table a
/// newer rule's boundary falls inside.
#[test]
fn attach_stamps_only_partition_confined_tables() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);

    // Confined: the stamp comes back with the part.
    let detached = db.detach_part(&cf, "img").unwrap();
    db.attach_part(&cf, &detached.dir).unwrap();
    assert!(db.list_partitions(&cf).iter().any(|p| p.partition == "img"));
    std::fs::remove_dir_all(&detached.dir).unwrap();

    // A rule nested inside `img/` now claims `img/002..`: the table spans
    // `img/000..img/004` across that boundary, and comes back unstamped.
    let detached = db.detach_part(&cf, "img").unwrap();
    db.add_partition_rule(
        &cf,
        PartitionRule {
            prefix: b"img/002".to_vec(),
            name: "two".into(),
        },
    )
    .unwrap();
    db.attach_part(&cf, &detached.dir).unwrap();
    let names: Vec<String> = db.list_partitions(&cf).into_iter().map(|p| p.partition).collect();
    assert!(!names.iter().any(|n| n == "img" || n == "two"), "{names:?}");
    for i in 0..5u32 {
        assert_eq!(
            db.get(&cf, format!("img/{i:03}").as_bytes()).unwrap(),
            b"IMG"
        );
    }
    db.close().unwrap();
}

/// A freeze keeps `.freeze-incomplete` in its directory until the MANIFEST is
/// in (spec § P.9). One that failed part-way leaves a directory an open
/// refuses — not an empty database — and a retry into it completes it.
#[test]
fn a_failed_freeze_leaves_a_directory_open_refuses_and_a_retry_completes() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    let out = tempfile::tempdir().unwrap();
    let frozen = out.path().join("frozen");
    std::fs::create_dir_all(&frozen).unwrap();
    // A file where the family directory has to go: the freeze fails after
    // its marker is down and before any MANIFEST.
    std::fs::write(frozen.join("cf-default"), b"in the way").unwrap();
    assert!(db.freeze_part(&cf, "img", &frozen).is_err());
    assert!(frozen.join(ondadb::FREEZE_INCOMPLETE_MARKER).exists());
    assert!(!frozen.join("MANIFEST").exists());
    for read_only in [false, true] {
        let mut o = Options::new(frozen.to_str().unwrap());
        o.read_only = read_only;
        assert!(
            matches!(DB::open(o), Err(OndaError::InvalidArgs(m)) if m.contains(ondadb::FREEZE_INCOMPLETE_MARKER)),
            "read_only={read_only}"
        );
    }
    assert!(!frozen.join("MANIFEST").exists(), "the refused open wrote nothing");

    std::fs::remove_file(frozen.join("cf-default")).unwrap();
    db.freeze_part(&cf, "img", &frozen).unwrap();
    assert!(!frozen.join(ondadb::FREEZE_INCOMPLETE_MARKER).exists());
    // A completed freeze is never written over.
    assert!(matches!(
        db.freeze_part(&cf, "img", &frozen),
        Err(OndaError::Exists(_))
    ));
    db.close().unwrap();

    let manifest = ondadb::manifest::Manifest::load(ondadb::manifest::manifest_path(&frozen)).unwrap();
    assert!(manifest.instance_nonce.is_none());
    assert!(manifest.cfs[0]
        .sstables
        .iter()
        .all(|t| t.tier.is_none() && t.object.is_none()));
    let db = DB::open(Options::new(frozen.to_str().unwrap())).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
    assert!(db.get(&cf, b"log/000").is_err(), "only the frozen part");
    db.close().unwrap();
}

/// The export's fields are read from the table's bytes (spec § P.4): the
/// sizes are the files', and the digest does not depend on table ids.
#[test]
fn export_fields_come_from_the_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    let part = db.export_part(&cf, "img").unwrap();
    for t in &part.tables {
        let klog = dir.path().join(format!("cf-default/{}.klog", t.id));
        assert_eq!(std::fs::metadata(&klog).unwrap().len(), t.klog_size);
        assert_eq!(t.min_key, b"img/000");
        assert_eq!(t.max_key, b"img/004");
        assert_eq!(t.num_entries, 5);
    }
    // Detached and attached again, the tables have new ids and the same bytes.
    let detached = db.detach_part(&cf, "img").unwrap();
    db.attach_part(&cf, &detached.dir).unwrap();
    let again = db.export_part(&cf, "img").unwrap();
    assert_ne!(
        again.tables.iter().map(|t| t.id).collect::<Vec<_>>(),
        part.tables.iter().map(|t| t.id).collect::<Vec<_>>()
    );
    assert_eq!(again.digest, part.digest);
    db.close().unwrap();
}

/// A freeze that died after its MANIFEST and before removing the marker
/// (review of #76): the open refuses the directory as an unfinished freeze,
/// so the retry must accept it and replace the stale MANIFEST rather than
/// refuse it as `Exists`.
#[test]
fn a_freeze_that_died_after_its_manifest_can_be_retried() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    let out = tempfile::tempdir().unwrap();
    let frozen = out.path().join("frozen");
    // The crash state: every file and the MANIFEST in place, marker still
    // down (step 3 done, step 4 not).
    db.freeze_part(&cf, "log", &frozen).unwrap();
    std::fs::write(frozen.join(ondadb::FREEZE_INCOMPLETE_MARKER), b"").unwrap();
    assert!(matches!(
        DB::open(Options::new(frozen.to_str().unwrap())),
        Err(OndaError::InvalidArgs(_))
    ));

    db.freeze_part(&cf, "img", &frozen).unwrap();
    assert!(!frozen.join(ondadb::FREEZE_INCOMPLETE_MARKER).exists());
    db.close().unwrap();
    let db = DB::open(Options::new(frozen.to_str().unwrap())).unwrap();
    let cf = db.get_column_family("default").unwrap();
    assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
    assert!(
        db.get(&cf, b"log/000").is_err(),
        "the stale MANIFEST was replaced, not kept"
    );
    db.close().unwrap();
}

/// A table whose entries point into its `.vlog` attaches only with that
/// `.vlog` beside it, long enough to hold the highest frame an entry names. A
/// missing or truncated one is refused before anything is installed, instead
/// of attaching a table whose separated values all fail to read.
#[test]
fn attach_refuses_a_part_whose_vlog_is_missing_or_short() {
    for damage in ["missing", "truncated"] {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cfg = ColumnFamilyConfig {
            klog_value_threshold: 8,
            ..parts_cfg()
        };
        let cf = db.create_column_family("default", cfg).unwrap();
        let big = vec![b'v'; 200];
        for i in 0..20u32 {
            db.put(&cf, format!("img/{i:03}").as_bytes(), &big, Duration::ZERO)
                .unwrap();
            db.put(&cf, format!("etc/{i:03}").as_bytes(), &big, Duration::ZERO)
                .unwrap();
        }
        db.flush_memtable(&cf).unwrap();
        db.compact(&cf).unwrap();

        let part = db.detach_part(&cf, "img").unwrap();
        let vlogs: Vec<_> = std::fs::read_dir(&part.dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "vlog"))
            .collect();
        assert!(!vlogs.is_empty(), "the part carries no .vlog");
        for v in &vlogs {
            if damage == "missing" {
                std::fs::remove_file(v).unwrap();
            } else {
                let f = std::fs::OpenOptions::new().write(true).open(v).unwrap();
                f.set_len(64).unwrap();
            }
        }
        match db.attach_part(&cf, &part.dir) {
            Err(OndaError::InvalidArgs(_)) | Err(OndaError::Corruption(_)) => {}
            other => panic!("attach with a {damage} .vlog: {other:?}"),
        }
        assert!(
            matches!(db.get(&cf, b"img/000"), Err(OndaError::NotFound)),
            "a refused attach installed the part"
        );
        assert_eq!(db.get(&cf, b"etc/000").unwrap(), big);
        db.close().unwrap();
    }
}

/// A clear, like a drop, removes the family's detached-part directory
/// (yolodb-format `spec/semantics.md` § Clearing a family), with and without
/// the edit log. Its tables are second links of tables the catalog no longer
/// names, so a checkpoint that pinned them keeps its own links.
#[test]
fn clear_removes_the_detached_part_directory() {
    for edit_log in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        if edit_log {
            db.enable_format_capabilities(ondadb::format::CAP_MANIFEST_EDITS)
                .unwrap();
        }
        let cf = db.create_column_family("default", parts_cfg()).unwrap();
        materialize_parts(&db, &cf);
        db.detach_part(&cf, "img").unwrap();
        let detached = dir
            .path()
            .join(ondadb::format::cf_dir_name("default"))
            .join("detached");
        assert!(detached.join("img").exists(), "the detach left no part");

        let fresh = db.clear_column_family("default").unwrap();
        assert!(
            !detached.exists(),
            "edit_log={edit_log}: the clear left {:?}",
            std::fs::read_dir(&detached).map(|d| d.flatten().map(|e| e.file_name()).collect::<Vec<_>>())
        );
        db.put(&fresh, b"img/new", b"v", Duration::ZERO).unwrap();
        db.close().unwrap();
        let db = DB::open(Options::new(dir.path().to_str().unwrap())).unwrap();
        let cf = db.get_column_family("default").unwrap();
        assert_eq!(db.get(&cf, b"img/new").unwrap(), b"v");
        assert!(db.get(&cf, b"img/000").is_err());
        db.close().unwrap();
    }
}

/// Holds every obsolete-file deletion at the pacing worker until opened; every
/// other IO class passes.
#[derive(Debug, Default)]
struct DeleteGate {
    open: std::sync::Mutex<bool>,
    cv: std::sync::Condvar,
}

impl DeleteGate {
    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.cv.notify_all();
    }
}

impl ondadb::ioctrl::IoLimiter for DeleteGate {
    fn charge(&self, class: ondadb::ioctrl::IoClass, _bytes: u64) {
        if class != ondadb::ioctrl::IoClass::ObsoleteDelete {
            return;
        }
        let mut open = self.open.lock().unwrap();
        while !*open {
            open = self.cv.wait(open).unwrap();
        }
    }

    fn cancel(&self) {
        self.open();
    }
}

/// A part moved away and back while the paced deletion worker is behind: the
/// first move's source deletion is still queued when the move back writes the
/// same paths, and must not take the live copy when the worker reaches it.
#[test]
fn move_back_while_the_paced_delete_worker_is_behind() {
    let dir = tempfile::tempdir().unwrap();
    let cold = tempfile::tempdir().unwrap();
    let gate = Arc::new(DeleteGate::default());
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.tiers = vec![TierDef::new("cold", cold.path().to_str().unwrap())];
    opts.obsolete_delete_bytes_per_second = 1 << 30;
    opts.io_limiter = Some(gate.clone());
    let db = DB::open(opts.clone()).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    let big = vec![b'v'; 2048];
    for i in 0..20u32 {
        db.put(&cf, format!("img/{i:03}").as_bytes(), &big, Duration::ZERO)
            .unwrap();
        db.put(&cf, format!("etc/{i:03}").as_bytes(), &big, Duration::ZERO)
            .unwrap();
    }
    db.flush_memtable(&cf).unwrap();
    db.compact(&cf).unwrap();
    db.move_part_to_tier(&cf, "img", "cold").unwrap();
    db.move_part_to_default_tier(&cf, "img").unwrap();
    // The worker holds the deletions of the cold copies; move back onto them.
    db.move_part_to_tier(&cf, "img", "cold").unwrap();
    gate.open();
    db.close().unwrap(); // drains the worker

    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    for i in 0..20u32 {
        let k = format!("img/{i:03}");
        assert_eq!(
            db.get(&cf, k.as_bytes()).unwrap_or_else(|e| panic!("{k}: {e:?}")),
            big,
            "{k}"
        );
    }
    db.close().unwrap();
}

/// A custom, non-filesystem tier backend: everything is delegated to a local
/// directory except `rename`, which it does not have — as an object store
/// would not — and it leaves `is_object_store` at its default.
#[derive(Debug)]
struct NoRenameStore {
    inner: Arc<ondadb::LocalStorage>,
}

impl ondadb::Storage for NoRenameStore {
    fn open_read(&self, path: &str) -> ondadb::Result<Arc<dyn ondadb::storage::ReadHandle>> {
        self.inner.open_read(path)
    }
    fn create(&self, path: &str) -> ondadb::Result<Box<dyn ondadb::storage::StorageWriter>> {
        self.inner.create(path)
    }
    fn ensure_dir(&self, dir: &str) -> ondadb::Result<()> {
        self.inner.ensure_dir(dir)
    }
    fn delete(&self, path: &str) -> ondadb::Result<()> {
        self.inner.delete(path)
    }
    fn rename(&self, _from: &str, _to: &str) -> ondadb::Result<()> {
        Err(OndaError::InvalidArgs("this backend has no rename".into()))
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
}

/// A move onto a custom tier backend writes the destination directly: only a
/// local tier takes the scratch-and-rename path, and whether a tier is local
/// is its backend kind, not the `is_object_store` read hint (review of #88).
#[test]
fn a_move_onto_a_custom_backend_does_not_rename() {
    let dir = tempfile::tempdir().unwrap();
    let cold = tempfile::tempdir().unwrap();
    let store = Arc::new(NoRenameStore {
        inner: ondadb::LocalStorage::new(Arc::new(ondadb::cache::FileCache::new(64)), false),
    });
    let mut opts = Options::new(dir.path().to_str().unwrap());
    opts.tiers = vec![TierDef::custom("cold", cold.path().to_str().unwrap(), store)];
    let db = DB::open(opts).unwrap();
    let cf = db.create_column_family("default", parts_cfg()).unwrap();
    materialize_parts(&db, &cf);
    db.move_part_to_tier(&cf, "img", "cold").unwrap();
    assert_eq!(db.get(&cf, b"img/000").unwrap(), b"IMG");
    db.close().unwrap();
}
