//! `DB::alter_column_family`: changing the alterable options of a live family.
//!
//! The cross-feature rules — racing a partition-rule change or a drop, and
//! managed sequence mode — live in `tests/composition.rs`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ondadb::format::{
    CAPS_PREFIX_DELTA_WRITE, CAP_MANIFEST_EDITS, CAP_PERIODIC_AGE, CAP_PREFIX_DELTA,
};
use ondadb::manifest_edit::{decode_records, edit_log_path};
use ondadb::util::fault;
use ondadb::{
    ColumnFamily, ColumnFamilyConfig, ColumnFamilyTuning, CompactionStyle, Compression, Options, DB,
};

fn options(dir: &Path) -> Options {
    Options::new(dir.to_str().unwrap())
}

fn open(dir: &Path) -> DB {
    DB::open(options(dir)).unwrap()
}

/// A database with one family, `default`, created with `cfg`; with the edit
/// log on when `edits`.
fn create(dir: &Path, cfg: ColumnFamilyConfig, edits: bool) -> (DB, Arc<ColumnFamily>) {
    let db = open(dir);
    let cf = db.create_column_family("default", cfg).unwrap();
    if edits {
        db.enable_format_capabilities(CAP_MANIFEST_EDITS).unwrap();
    }
    (db, cf)
}

/// Records in the live edit log.
fn edit_records(dir: &Path) -> usize {
    let data = std::fs::read(edit_log_path(dir)).unwrap();
    decode_records(&data).unwrap().0.len()
}

fn kind<T: std::fmt::Debug>(r: ondadb::Result<T>) -> &'static str {
    match r {
        Ok(_) => "ok",
        Err(e) => e.kind(),
    }
}

/// The alterable fields of a config, for comparing two of them.
fn alterable(c: &ColumnFamilyConfig) -> String {
    format!(
        "periodic={:?} density={}/{} codec={:?} per_level={:?} delta={} vlog={} soft={} hard={}",
        c.periodic_compaction_interval,
        c.tombstone_density_trigger,
        c.tombstone_density_min_entries,
        c.compression,
        c.compression_per_level,
        c.enable_prefix_delta_keys,
        c.max_cached_vlog_value_bytes,
        c.soft_pending_compaction_bytes,
        c.hard_pending_compaction_bytes
    )
}

fn wait_until(timeout: Duration, mut f: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    f()
}

/// Every `.klog` under `dir`.
fn klogs(dir: &Path) -> BTreeSet<PathBuf> {
    let mut out = BTreeSet::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap().flatten() {
            let p = e.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|x| x == "klog") {
                out.insert(p);
            }
        }
    }
    out
}

fn size(p: &Path) -> u64 {
    std::fs::metadata(p).unwrap().len()
}

/// Flush `cf` and return the one table the flush wrote.
fn flush_one(db: &DB, cf: &Arc<ColumnFamily>, dir: &Path) -> PathBuf {
    let before = klogs(dir);
    db.flush_memtable(cf).unwrap();
    let new: Vec<PathBuf> = klogs(dir).difference(&before).cloned().collect();
    assert_eq!(new.len(), 1, "one flush, one table: {new:?}");
    new.into_iter().next().unwrap()
}

fn open_table(klog: &Path) -> Arc<ondadb::sst::Reader> {
    let id: u64 = klog.file_stem().unwrap().to_str().unwrap().parse().unwrap();
    ondadb::sst::Reader::open(
        klog.to_str().unwrap(),
        ondadb::storage::LocalStorage::new(
            Arc::new(ondadb::cache::FileCache::new(4)),
            cfg!(feature = "mmap-reads"),
        ),
        Arc::new(ondadb::cache::BlockCache::new(1 << 20)),
        id,
        ondadb::comparator::default_comparator(),
        0,
    )
    .unwrap()
}

fn put_range(db: &DB, cf: &Arc<ColumnFamily>, prefix: &str, n: u32, value: &[u8]) {
    for i in 0..n {
        db.put(
            cf,
            format!("{prefix}{i:05}").as_bytes(),
            value,
            Duration::ZERO,
        )
        .unwrap();
    }
}

/// Every field, altered at once, is what the call returns, what
/// `column_family_config` reports, and what a reopen restores — through the
/// edit log and through the pre-2.2 full rewrite (whose snapshot is built from
/// `effective_config`), in both WAL layouts. A config tag this binary does not
/// know rides along untouched.
#[test]
fn every_field_survives_reopen() {
    for edits in [false, true] {
        for unified in [false, true] {
            let what = format!("edits={edits} unified={unified}");
            let dir = tempfile::tempdir().unwrap();
            let mut opts = options(dir.path());
            opts.unified_memtable = unified;
            let db = DB::open(opts.clone()).unwrap();
            let cf = db
                .create_column_family(
                    "default",
                    ColumnFamilyConfig {
                        unknown_config_tags: vec![(1000, vec![7, 7])],
                        ..ColumnFamilyConfig::default()
                    },
                )
                .unwrap();
            let mut caps = CAPS_PREFIX_DELTA_WRITE;
            if edits {
                caps |= CAP_MANIFEST_EDITS;
            }
            db.enable_format_capabilities(caps).unwrap();
            db.put(&cf, b"k", b"v", Duration::ZERO).unwrap();
            let tuning = ColumnFamilyTuning::default()
                .periodic_compaction_interval(Duration::from_secs(3600))
                .tombstone_density_trigger(0.4)
                .tombstone_density_min_entries(77)
                .compression(Compression::Zstd)
                .compression_per_level(vec![
                    Compression::None,
                    Compression::Snappy,
                    Compression::Zstd,
                ])
                .enable_prefix_delta_keys(true)
                .max_cached_vlog_value_bytes(4096)
                .soft_pending_compaction_bytes(1 << 30)
                .hard_pending_compaction_bytes(1 << 31);
            let returned = db.alter_column_family(&cf, tuning.clone()).unwrap();
            let want = ColumnFamilyConfig {
                periodic_compaction_interval: Duration::from_secs(3600),
                tombstone_density_trigger: 0.4,
                tombstone_density_min_entries: 77,
                compression: Compression::Zstd,
                compression_per_level: vec![
                    Compression::None,
                    Compression::Snappy,
                    Compression::Zstd,
                ],
                enable_prefix_delta_keys: true,
                max_cached_vlog_value_bytes: 4096,
                soft_pending_compaction_bytes: 1 << 30,
                hard_pending_compaction_bytes: 1 << 31,
                ..ColumnFamilyConfig::default()
            };
            assert_eq!(alterable(&returned), alterable(&want), "{what}: returned");
            assert_eq!(
                alterable(&db.column_family_config("default").unwrap()),
                alterable(&want),
                "{what}: live"
            );
            // The family keeps working under the new settings.
            db.flush_memtable(&cf).unwrap();
            assert_eq!(db.get(&cf, b"k").unwrap(), b"v");
            drop(cf);
            db.close().unwrap();

            let db = DB::open(opts).unwrap();
            let back = db.column_family_config("default").unwrap();
            assert_eq!(alterable(&back), alterable(&want), "{what}: reopened");
            assert_eq!(back.unknown_config_tags, vec![(1000, vec![7, 7])], "{what}");
            let cf = db.get_column_family("default").unwrap();
            assert_eq!(db.get(&cf, b"k").unwrap(), b"v");
            // The same request again is a no-op after the reopen too.
            let again = db.alter_column_family(&cf, tuning).unwrap();
            assert_eq!(alterable(&again), alterable(&want), "{what}");
            drop(cf);
            db.close().unwrap();
        }
    }
}

/// A call that changes nothing writes nothing: no edit record, and without
/// the edit log no manifest rewrite. That is what makes reconciling on every
/// open free.
#[test]
fn a_no_op_call_writes_nothing() {
    // With the edit log: count records.
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(
        dir.path(),
        ColumnFamilyConfig {
            compression: Compression::Lz4,
            ..ColumnFamilyConfig::default()
        },
        true,
    );
    let before = edit_records(dir.path());
    let current = cf.config();
    db.alter_column_family(&cf, ColumnFamilyTuning::default())
        .unwrap();
    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default()
            .periodic_compaction_interval(Duration::ZERO)
            .soft_pending_compaction_bytes(current.soft_pending_compaction_bytes)
            // One codec id, the same bytes: not a change.
            .compression(Compression::Lz4Fast),
    )
    .unwrap();
    let (diff, _) = ColumnFamilyTuning::diff(&current, &cf.config());
    assert!(diff.is_empty());
    db.alter_column_family(&cf, diff).unwrap();
    assert_eq!(
        edit_records(dir.path()),
        before,
        "no-op calls append nothing"
    );
    // A real change is exactly one record.
    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default()
            .periodic_compaction_interval(Duration::from_secs(60))
            .tombstone_density_trigger(0.5),
    )
    .unwrap();
    assert_eq!(edit_records(dir.path()), before + 1, "one call, one edit");
    drop(cf);
    db.close().unwrap();

    // Without it: the manifest is not rewritten (a rewrite renames a fresh
    // file over it, so its inode would change).
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let (db, cf) = create(dir.path(), ColumnFamilyConfig::default(), false);
        let path = ondadb::manifest::manifest_path(dir.path());
        let ino = std::fs::metadata(&path).unwrap().ino();
        db.alter_column_family(
            &cf,
            ColumnFamilyTuning::default().tombstone_density_trigger(0.0),
        )
        .unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), ino, "no rewrite");
        db.alter_column_family(
            &cf,
            ColumnFamilyTuning::default().tombstone_density_trigger(0.3),
        )
        .unwrap();
        assert_ne!(
            std::fs::metadata(&path).unwrap().ino(),
            ino,
            "a change rewrites"
        );
        drop(cf);
        db.close().unwrap();
    }
}

/// One invalid field fails the whole call: nothing changes in memory, in the
/// edit log, or after a reopen.
#[test]
fn a_call_with_one_invalid_field_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(dir.path(), ColumnFamilyConfig::default(), true);
    let before = cf.config();
    let records = edit_records(dir.path());
    let refused = [
        ColumnFamilyTuning::default()
            .periodic_compaction_interval(Duration::from_secs(60))
            .tombstone_density_trigger(-1.0),
        ColumnFamilyTuning::default()
            .compression(Compression::Zstd)
            .tombstone_density_trigger(f64::NAN),
        ColumnFamilyTuning::default()
            .tombstone_density_min_entries(5)
            .soft_pending_compaction_bytes(10)
            .hard_pending_compaction_bytes(5),
        // Below klog_value_threshold (512): could never cache anything.
        ColumnFamilyTuning::default()
            .hard_pending_compaction_bytes(1 << 40)
            .max_cached_vlog_value_bytes(100),
    ];
    for tuning in refused {
        assert_eq!(
            kind(db.alter_column_family(&cf, tuning.clone())),
            "invalid_args",
            "{tuning:?}"
        );
        assert_eq!(alterable(&cf.config()), alterable(&before), "{tuning:?}");
    }
    assert_eq!(edit_records(dir.path()), records);
    assert!(db.poisoned().is_none(), "a refused call does not fail-stop");
    drop(cf);
    db.close().unwrap();
    let db = open(dir.path());
    assert_eq!(
        alterable(&db.column_family_config("default").unwrap()),
        alterable(&before)
    );
    db.close().unwrap();
}

const T0: i64 = 1_000_000_000_000;
/// Derives the one-second scan cadence, the floor.
const INTERVAL: Duration = Duration::from_secs(4);

fn fake_clock(db: &DB) -> Arc<AtomicI64> {
    let now = Arc::new(AtomicI64::new(T0));
    let handle = now.clone();
    db.set_clock_for_tests(Arc::new(move || handle.load(Ordering::SeqCst)));
    now
}

/// A family created without periodic compaction starts it when the interval
/// is altered on — no reopen — and stops when it is altered back to zero.
#[test]
fn periodic_compaction_starts_and_stops_with_the_interval() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(
        dir.path(),
        ColumnFamilyConfig {
            l1_file_count_trigger: 64,
            ..ColumnFamilyConfig::default()
        },
        false,
    );
    let clock = fake_clock(&db);
    put_range(&db, &cf, "k", 200, b"value");
    db.flush_memtable(&cf).unwrap();
    db.enable_format_capabilities(CAP_PERIODIC_AGE).unwrap();
    clock.store(T0 + 10 * INTERVAL.as_nanos() as i64, Ordering::SeqCst);
    // Old enough, but the family has no interval: nothing happens.
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(cf.stats().periodic_compactions, 0);

    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default().periodic_compaction_interval(INTERVAL),
    )
    .unwrap();
    assert!(
        wait_until(Duration::from_secs(20), || cf.stats().periodic_compactions
            >= 1),
        "the altered interval starts periodic work: {:?}",
        cf.stats()
    );

    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default().periodic_compaction_interval(Duration::ZERO),
    )
    .unwrap();
    // Let a job picked just before the change finish.
    std::thread::sleep(Duration::from_millis(1000));
    let settled = cf.stats().periodic_compactions;
    // Everything is old again, and a fresh table joins it.
    put_range(&db, &cf, "m", 50, b"value");
    db.flush_memtable(&cf).unwrap();
    clock.store(T0 + 1000 * INTERVAL.as_nanos() as i64, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(2500));
    assert_eq!(
        cf.stats().periodic_compactions,
        settled,
        "a zero interval stops periodic work"
    );
    assert_eq!(db.get(&cf, b"k00007").unwrap(), b"value");
    drop(cf);
    db.close().unwrap();
}

/// Switching the density trigger on with no further writes gets an idle,
/// tombstone-dense family compacted: the call schedules the pick itself.
#[test]
fn the_density_trigger_wakes_an_idle_family() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(
        dir.path(),
        ColumnFamilyConfig {
            l1_file_count_trigger: 64,
            ..ColumnFamilyConfig::default()
        },
        false,
    );
    put_range(&db, &cf, "k", 1_000, b"value");
    db.flush_memtable(&cf).unwrap();
    for i in 0..900u32 {
        db.delete(&cf, format!("k{i:05}").as_bytes()).unwrap();
    }
    db.flush_memtable(&cf).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(cf.stats().tombstone_density_compactions, 0, "trigger off");
    assert_eq!(cf.stats().num_tombstones, 900);

    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default()
            .tombstone_density_trigger(0.5)
            .tombstone_density_min_entries(100),
    )
    .unwrap();
    assert!(
        wait_until(Duration::from_secs(60), || {
            let s = cf.stats();
            s.tombstone_density_compactions >= 1 && s.num_tombstones == 0
        }),
        "the altered trigger reclaims without a write: {:?}",
        cf.stats()
    );
    assert!(db.get(&cf, b"k00000").is_err());
    assert_eq!(db.get(&cf, b"k00950").unwrap(), b"value");
    drop(cf);
    db.close().unwrap();
}

/// A new codec applies to tables written after the call; the old table still
/// reads; a full compaction rewrites everything with the new codec.
#[test]
fn compression_applies_to_new_tables_and_old_ones_still_read() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(
        dir.path(),
        ColumnFamilyConfig {
            compression: Compression::None,
            compression_per_level: Vec::new(),
            l1_file_count_trigger: 64,
            ..ColumnFamilyConfig::default()
        },
        true,
    );
    // Inline (below the 512-byte separation threshold) and very compressible.
    let value = "abcdefgh".repeat(40);
    put_range(&db, &cf, "a", 1_000, value.as_bytes());
    let raw = flush_one(&db, &cf, dir.path());
    let raw_size = size(&raw);

    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default().compression(Compression::Zstd),
    )
    .unwrap();
    put_range(&db, &cf, "b", 1_000, value.as_bytes());
    let packed = flush_one(&db, &cf, dir.path());
    assert!(
        size(&packed) * 3 < raw_size,
        "the new table is Zstd: {} vs {raw_size}",
        size(&packed),
    );
    assert_eq!(db.get(&cf, b"a00010").unwrap(), value.as_bytes());
    assert_eq!(db.get(&cf, b"b00010").unwrap(), value.as_bytes());

    db.compact_range(&cf, std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
        .unwrap();
    let total: u64 = klogs(dir.path()).iter().map(|p| size(p)).sum();
    assert!(
        !klogs(dir.path()).contains(&raw),
        "the uncompressed table was rewritten"
    );
    // Both key sets, compressed, are smaller than one of them raw: nothing
    // was carried over in the old codec.
    assert!(total < raw_size, "only the new codec remains: {total}");
    for i in (0..1_000u32).step_by(97) {
        assert_eq!(
            db.get(&cf, format!("a{i:05}").as_bytes()).unwrap(),
            value.as_bytes()
        );
        assert_eq!(
            db.get(&cf, format!("b{i:05}").as_bytes()).unwrap(),
            value.as_bytes()
        );
    }
    drop(cf);
    db.close().unwrap();
}

/// Turning prefix-delta on needs the capability already held; once on, new
/// tables are delta tables beside readable old ones; turning it off stops new
/// delta tables and keeps the capability.
#[test]
fn prefix_delta_follows_the_capability() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(
        dir.path(),
        ColumnFamilyConfig {
            l1_file_count_trigger: 64,
            ..ColumnFamilyConfig::default()
        },
        true,
    );
    let on = ColumnFamilyTuning::default().enable_prefix_delta_keys(true);
    assert_eq!(
        kind(db.alter_column_family(&cf, on.clone())),
        "invalid_args"
    );
    assert!(!cf.config().enable_prefix_delta_keys);
    assert_eq!(
        db.format_capabilities() & CAP_PREFIX_DELTA,
        0,
        "never claimed"
    );

    put_range(&db, &cf, "a", 100, b"value");
    let legacy = flush_one(&db, &cf, dir.path());
    assert!(!open_table(&legacy).is_prefix_delta());

    db.enable_format_capabilities(CAPS_PREFIX_DELTA_WRITE)
        .unwrap();
    db.alter_column_family(&cf, on).unwrap();
    put_range(&db, &cf, "b", 100, b"value");
    let delta = flush_one(&db, &cf, dir.path());
    assert!(open_table(&delta).is_prefix_delta(), "new tables are delta");
    assert_eq!(db.get(&cf, b"a00042").unwrap(), b"value");
    assert_eq!(db.get(&cf, b"b00042").unwrap(), b"value");

    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default().enable_prefix_delta_keys(false),
    )
    .unwrap();
    put_range(&db, &cf, "c", 100, b"value");
    let after = flush_one(&db, &cf, dir.path());
    assert!(
        !open_table(&after).is_prefix_delta(),
        "off stops new delta tables"
    );
    assert!(
        open_table(&delta).is_prefix_delta(),
        "old delta tables stay"
    );
    assert_eq!(
        db.format_capabilities() & CAP_PREFIX_DELTA,
        CAP_PREFIX_DELTA,
        "the capability stays claimed"
    );
    for k in [&b"a00001"[..], b"b00001", b"c00001"] {
        assert_eq!(db.get(&cf, k).unwrap(), b"value");
    }
    drop(cf);
    db.close().unwrap();
}

/// A changed vlog cache limit reaches the family's readers at once: the call
/// drops them from the table cache, so the next read opens a reader with the
/// new limit. An iterator already holding the old reader keeps reading.
#[test]
fn the_vlog_cache_limit_reaches_open_readers() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(dir.path(), ColumnFamilyConfig::default(), true);
    // Separated into the vlog (above the 512-byte threshold).
    let big = vec![b'x'; 4000];
    db.put(&cf, b"big", &big, Duration::ZERO).unwrap();
    db.put(&cf, b"big2", &big, Duration::ZERO).unwrap();
    db.flush_memtable(&cf).unwrap();
    let read = |db: &DB| {
        let scope = ondadb::perf::enter();
        assert_eq!(db.get(&cf, b"big").unwrap(), big);
        scope.finish()
    };
    read(&db);
    assert_eq!(read(&db).vlog_cache_hits, 0, "caching is off");

    // An iterator pinning the current (limit 0) reader across the change.
    let txn = db.begin();
    let mut it = txn.new_iterator(&cf);
    it.seek_to_first();
    assert!(it.valid());
    assert_eq!(it.key(), b"big");

    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default().max_cached_vlog_value_bytes(1 << 20),
    )
    .unwrap();
    read(&db);
    assert_eq!(
        read(&db).vlog_cache_hits,
        1,
        "the reader opened after the change caches"
    );
    // The held reader still serves its iterator.
    assert_eq!(it.value(), &big[..]);
    it.next();
    assert!(it.valid());
    assert_eq!(it.key(), b"big2");
    assert_eq!(it.value(), &big[..]);
    drop(it);
    drop(txn);

    // And back off.
    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default().max_cached_vlog_value_bytes(0),
    )
    .unwrap();
    read(&db);
    assert_eq!(read(&db).vlog_cache_hits, 0, "off again");
    drop(cf);
    db.close().unwrap();
}

/// A writer parked on the hard pending-compaction ceiling proceeds when the
/// ceiling is raised, and again when it is disabled.
#[test]
fn raising_or_disabling_the_hard_limit_releases_parked_writers() {
    let dir = tempfile::tempdir().unwrap();
    // FIFO with no eviction never merges L0, so the debt (L0 bytes once there
    // are more files than `l1_file_count_trigger`) stays put: only the call
    // can release the writer.
    let (db, cf) = create(
        dir.path(),
        ColumnFamilyConfig {
            compaction_style: CompactionStyle::Fifo,
            l1_file_count_trigger: 1,
            soft_pending_compaction_bytes: 0,
            hard_pending_compaction_bytes: 1,
            ..ColumnFamilyConfig::default()
        },
        true,
    );
    for round in 0..2 {
        put_range(&db, &cf, &format!("r{round}-"), 50, b"value");
        db.flush_memtable(&cf).unwrap();
    }
    let db = Arc::new(db);
    let parked = |key: &'static [u8]| {
        let (db, cf) = (db.clone(), cf.clone());
        let h = std::thread::spawn(move || db.put(&cf, key, b"v", Duration::ZERO));
        std::thread::sleep(Duration::from_millis(300));
        assert!(!h.is_finished(), "the writer is parked on the hard limit");
        h
    };

    let h = parked(b"first");
    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default().hard_pending_compaction_bytes(1 << 40),
    )
    .unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || h.is_finished()),
        "raised"
    );
    h.join().unwrap().unwrap();

    // Lowered again, a new writer parks; disabled, it proceeds.
    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default().hard_pending_compaction_bytes(1),
    )
    .unwrap();
    let h = parked(b"second");
    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default().hard_pending_compaction_bytes(0),
    )
    .unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || h.is_finished()),
        "disabled"
    );
    h.join().unwrap().unwrap();
    assert_eq!(db.get(&cf, b"first").unwrap(), b"v");
    assert_eq!(db.get(&cf, b"second").unwrap(), b"v");
    drop(cf);
    Arc::try_unwrap(db).ok().unwrap().close().unwrap();
}

#[test]
fn a_read_only_handle_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(dir.path(), ColumnFamilyConfig::default(), true);
    drop(cf);
    db.close().unwrap();
    let mut opts = options(dir.path());
    opts.read_only = true;
    let db = DB::open(opts).unwrap();
    let cf = db.get_column_family("default").unwrap();
    let tuning = ColumnFamilyTuning::default().tombstone_density_trigger(0.5);
    assert_eq!(
        kind(db.alter_column_family(&cf, tuning.clone())),
        "readonly"
    );
    // Even a no-op: the handle cannot write, whatever it would write.
    assert_eq!(
        kind(db.alter_column_family(&cf, ColumnFamilyTuning::default())),
        "readonly"
    );
    assert_eq!(cf.config().tombstone_density_trigger, 0.0);
}

#[test]
fn a_poisoned_database_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(dir.path(), ColumnFamilyConfig::default(), true);
    db.fail_stop_for_tests("test");
    assert_eq!(
        kind(db.alter_column_family(
            &cf,
            ColumnFamilyTuning::default().tombstone_density_trigger(0.5)
        )),
        "poisoned"
    );
    assert_eq!(cf.config().tombstone_density_trigger, 0.0);
}

#[test]
fn a_fifo_family_refuses_a_periodic_interval() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(
        dir.path(),
        ColumnFamilyConfig {
            compaction_style: CompactionStyle::Fifo,
            ..ColumnFamilyConfig::default()
        },
        true,
    );
    assert_eq!(
        kind(db.alter_column_family(
            &cf,
            ColumnFamilyTuning::default().periodic_compaction_interval(Duration::from_secs(60))
        )),
        "invalid_args"
    );
    // The other options are fine on FIFO.
    db.alter_column_family(
        &cf,
        ColumnFamilyTuning::default().compression(Compression::Zstd),
    )
    .unwrap();
    drop(cf);
    db.close().unwrap();
}

/// A handle to a dropped family, or to the family a clear replaced, is
/// `NotFound` — even for a call that would change nothing. The cleared
/// family's new handle keeps the old family's altered config.
#[test]
fn a_dropped_or_cleared_family_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let (db, cf) = create(dir.path(), ColumnFamilyConfig::default(), true);
    let tuning = ColumnFamilyTuning::default().tombstone_density_trigger(0.5);
    db.alter_column_family(&cf, tuning.clone()).unwrap();
    let fresh = db.clear_column_family("default").unwrap();
    assert_eq!(
        kind(db.alter_column_family(&cf, tuning.clone())),
        "not_found"
    );
    assert_eq!(
        kind(db.alter_column_family(&cf, ColumnFamilyTuning::default())),
        "not_found"
    );
    assert_eq!(
        fresh.config().tombstone_density_trigger,
        0.5,
        "clear keeps it"
    );
    db.alter_column_family(
        &fresh,
        ColumnFamilyTuning::default().tombstone_density_trigger(0.25),
    )
    .unwrap();
    db.drop_column_family("default").unwrap();
    assert_eq!(kind(db.alter_column_family(&fresh, tuning)), "not_found");
    drop((cf, fresh));
    db.close().unwrap();
    let db = open(dir.path());
    assert!(db.get_column_family("default").is_none());
    db.close().unwrap();
}

/// The edit's append fails: the database fail-stops, the old config stays in
/// memory, and a reopen reads the old config from disk. Without the edit log
/// the pre-2.2 path publishes before its rewrite, so a failed rewrite rolls
/// the published values back.
#[test]
fn a_failed_catalog_write_leaves_the_old_config() {
    for edits in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (db, cf) = create(dir.path(), ColumnFamilyConfig::default(), edits);
        let before = cf.config();
        // The edit log's append writes once; the full rewrite's rename is
        // its commit point.
        if edits {
            fault::fail_nth(fault::Call::Write, 1);
        } else {
            fault::fail_nth(fault::Call::Rename, 1);
        }
        let res = db.alter_column_family(
            &cf,
            ColumnFamilyTuning::default()
                .compression(Compression::Zstd)
                .periodic_compaction_interval(Duration::from_secs(60))
                .hard_pending_compaction_bytes(1 << 40),
        );
        fault::clear();
        assert_eq!(kind(res), "io", "edits={edits}");
        assert!(db.poisoned().is_some(), "edits={edits}: fail-stopped");
        assert_eq!(
            alterable(&cf.config()),
            alterable(&before),
            "edits={edits}: memory"
        );
        drop(cf);
        drop(db);
        let db = open(dir.path());
        assert_eq!(
            alterable(&db.column_family_config("default").unwrap()),
            alterable(&before),
            "edits={edits}: disk"
        );
        db.close().unwrap();
    }
}

/// A 0.9 directory opened read-only (`legacy_onda::open_read_only`) has
/// family handles, and they are refused as read-only. (Opened read-write, a
/// 0.9 directory is upgraded first, so no family handle exists before the
/// directory is epoch 1.)
#[cfg(feature = "legacy-onda")]
#[test]
fn a_legacy_read_only_open_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("db");
    copy_dir(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/legacy-onda/db-percf"),
        &dir,
    );
    let db = ondadb::legacy_onda::open_read_only(options(&dir)).unwrap();
    let name = db.list_column_families().into_iter().next().unwrap();
    let cf = db.get_column_family(&name).unwrap();
    assert_eq!(
        kind(db.alter_column_family(
            &cf,
            ColumnFamilyTuning::default().compression(Compression::Zstd)
        )),
        "readonly"
    );
}

/// A wavesdb directory only ever opens read-only, so the call is refused.
#[cfg(feature = "waves08")]
#[test]
fn a_wavesdb_open_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("db");
    copy_dir(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/wavesdb-epoch1/percf-caps/db"),
        &dir,
    );
    let mut opts = options(&dir);
    opts.read_only = true;
    opts.merge_fns = vec![Arc::new(Append)];
    let db = DB::open(opts).unwrap();
    let name = db.list_column_families().into_iter().next().unwrap();
    let cf = db.get_column_family(&name).unwrap();
    assert_eq!(
        kind(db.alter_column_family(
            &cf,
            ColumnFamilyTuning::default().compression(Compression::Zstd)
        )),
        "readonly"
    );
}

/// The merge operator the wavesdb fixtures' `merged` families were written
/// with (`tests/wavesdb_epoch1_fixtures.rs`); the open refuses a family whose
/// operator is not registered.
#[cfg(feature = "waves08")]
#[derive(Debug)]
struct Append;

#[cfg(feature = "waves08")]
impl ondadb::MergeOperator for Append {
    fn name(&self) -> &str {
        "fixture.append"
    }

    fn full_merge(
        &self,
        _key: &[u8],
        existing: Option<&[u8]>,
        operands: &[&[u8]],
    ) -> Result<Vec<u8>, String> {
        let mut out = existing.unwrap_or_default().to_vec();
        for o in operands {
            out.extend_from_slice(o);
        }
        Ok(out)
    }
}

#[cfg(any(feature = "legacy-onda", feature = "waves08"))]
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
