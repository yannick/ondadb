//! Live tuning of an existing column family ([`DB::alter_column_family`]).
//!
//! A family's [`ColumnFamilyConfig`] is fixed at creation, except for the
//! subset this module names: the maintenance triggers, the write-side codec
//! and block policy, the vlog value cache limit and the write-pacing limits.
//! None of them defines the meaning of bytes already on disk, so changing one
//! needs no rewrite and no new capability: the config blob already carries
//! each of them, and `SetCfConfig` already replaces the blob.
//!
//! Two types:
//!
//! * [`ColumnFamilyTuning`] — the public request, every field optional;
//! * `LiveTuning` — the family's current values of the alterable fields, held
//!   by [`ColumnFamily`](crate::ColumnFamily) as one immutable snapshot behind
//!   a lock (`TuningCell`).
//!
//! **`ColumnFamily::opts` keeps the create-time (or open-time) config, and no
//! production code reads an alterable field from it.** Every reader goes
//! through the cell's accessors, and a job (a compaction, a flush, an ingest
//! writer) takes one snapshot at construction, so a change mid-job cannot
//! produce a table with mixed settings. `tests::no_production_reader_of_an_alterable_field_reads_opts`
//! keeps that true.
//!
//! [`DB::alter_column_family`]: crate::DB::alter_column_family
//! [`ColumnFamilyConfig`]: crate::ColumnFamilyConfig

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;

use crate::config::{ColumnFamilyConfig, Compression};

/// Changes to apply to a live column family with
/// [`DB::alter_column_family`](crate::DB::alter_column_family). `None` leaves
/// a field as it is.
///
/// Marked `#[non_exhaustive]` so a later release can make more options
/// alterable without breaking callers. Build one from `Default` with the
/// chainable setters, or set the public fields on a `Default` value:
///
/// ```
/// use std::time::Duration;
/// use ondadb::{ColumnFamilyTuning, Compression};
///
/// let tuning = ColumnFamilyTuning::default()
///     .periodic_compaction_interval(Duration::from_secs(24 * 3600))
///     .compression_per_level(vec![Compression::None, Compression::Zstd]);
/// assert_eq!(tuning.compression, None);
///
/// let mut by_field = ColumnFamilyTuning::default();
/// by_field.tombstone_density_trigger = Some(0.5);
/// assert!(!by_field.is_empty());
/// ```
///
/// What each field takes effect on:
///
/// | Field | Takes effect |
/// |---|---|
/// | `periodic_compaction_interval` | The next periodic scan; inert without [`CAP_PERIODIC_AGE`](crate::format::CAP_PERIODIC_AGE) |
/// | `tombstone_density_trigger`, `tombstone_density_min_entries` | The next compaction pick for the family, which the call schedules |
/// | `compression`, `compression_per_level` | Tables written after the call |
/// | `enable_prefix_delta_keys` | Tables written after the call; turning it on needs [`CAPS_PREFIX_DELTA_WRITE`](crate::format::CAPS_PREFIX_DELTA_WRITE) |
/// | `max_cached_vlog_value_bytes` | Readers opened after the call; the call drops the family's cached readers |
/// | `soft_pending_compaction_bytes`, `hard_pending_compaction_bytes` | The next commit; raising or disabling the hard limit wakes parked writers |
/// | `vlog_dictionary_bytes`, `vlog_dictionary_train_bytes`, `vlog_group_bytes` | Jobs (flushes, compactions, ingestions) started after the call; turning a size on takes its capability bit first |
///
/// A job that started before the call (a compaction, a flush, an ingestion's
/// writer) finishes on the values it read when it started.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct ColumnFamilyTuning {
    /// [`ColumnFamilyConfig::periodic_compaction_interval`]. Persisted even
    /// while [`CAP_PERIODIC_AGE`](crate::format::CAP_PERIODIC_AGE) is not
    /// held, exactly as `create_column_family` persists it; until the
    /// capability is enabled no table carries an age and the option is inert.
    /// Invalid on a FIFO family.
    ///
    /// Tables are judged by their existing `last_compaction_time`, so
    /// shortening the interval can make many tables eligible at once.
    pub periodic_compaction_interval: Option<Duration>,
    /// [`ColumnFamilyConfig::tombstone_density_trigger`]; finite and `>= 0`.
    pub tombstone_density_trigger: Option<f64>,
    /// [`ColumnFamilyConfig::tombstone_density_min_entries`].
    pub tombstone_density_min_entries: Option<u64>,
    /// [`ColumnFamilyConfig::compression`]. Each block carries its own codec
    /// byte, so a family whose levels mix codecs reads as before; nothing is
    /// rewritten. `Lz4Fast` is stored as `Lz4` (one codec id, the same bytes),
    /// so it reads back as `Lz4`.
    pub compression: Option<Compression>,
    /// [`ColumnFamilyConfig::compression_per_level`]. Empty means "use
    /// `compression` for every level".
    pub compression_per_level: Option<Vec<Compression>>,
    /// [`ColumnFamilyConfig::enable_prefix_delta_keys`]. Turning it **on** is
    /// refused with [`InvalidArgs`](crate::OndaError::InvalidArgs) unless the
    /// database already holds
    /// [`CAPS_PREFIX_DELTA_WRITE`](crate::format::CAPS_PREFIX_DELTA_WRITE):
    /// the call never claims a capability. Turning it off only stops new delta
    /// tables; existing ones stay readable and the capability stays claimed.
    pub enable_prefix_delta_keys: Option<bool>,
    /// [`ColumnFamilyConfig::max_cached_vlog_value_bytes`]; `0` or at least
    /// `klog_value_threshold`.
    ///
    /// The limit is copied into a table's reader when the reader opens. On a
    /// change the call drops the family's readers from the table cache, so
    /// the next read opens them with the new limit; a reader that an
    /// in-flight read or an open iterator already holds keeps the old limit
    /// until it is released (it is never invalidated under its holder).
    pub max_cached_vlog_value_bytes: Option<usize>,
    /// [`ColumnFamilyConfig::soft_pending_compaction_bytes`]; `0` disables
    /// pacing.
    pub soft_pending_compaction_bytes: Option<u64>,
    /// [`ColumnFamilyConfig::hard_pending_compaction_bytes`]; `0` disables the
    /// hard stop. Must not be below a non-zero soft limit.
    pub hard_pending_compaction_bytes: Option<u64>,
    /// [`ColumnFamilyConfig::vlog_dictionary_bytes`]; at most 64 MiB. Turning
    /// it on (non-zero) takes
    /// [`CAP_VLOG_DICTIONARIES`](crate::format::CAP_VLOG_DICTIONARIES) first,
    /// durably and for good. Turning it off stops new dictionaries; existing
    /// tables stay readable, and compaction rewrites them without one.
    pub vlog_dictionary_bytes: Option<usize>,
    /// [`ColumnFamilyConfig::vlog_dictionary_train_bytes`].
    pub vlog_dictionary_train_bytes: Option<usize>,
    /// [`ColumnFamilyConfig::vlog_group_bytes`]; at most 64 MiB. Turning it on
    /// takes [`CAP_VLOG_GROUPS_PER_TABLE`](crate::format::CAP_VLOG_GROUPS_PER_TABLE)
    /// first, durably and for good. Turning it off stops new grouping.
    pub vlog_group_bytes: Option<usize>,
}

impl ColumnFamilyTuning {
    /// Set [`periodic_compaction_interval`](Self::periodic_compaction_interval).
    pub fn periodic_compaction_interval(mut self, v: Duration) -> Self {
        self.periodic_compaction_interval = Some(v);
        self
    }

    /// Set [`tombstone_density_trigger`](Self::tombstone_density_trigger).
    pub fn tombstone_density_trigger(mut self, v: f64) -> Self {
        self.tombstone_density_trigger = Some(v);
        self
    }

    /// Set [`tombstone_density_min_entries`](Self::tombstone_density_min_entries).
    pub fn tombstone_density_min_entries(mut self, v: u64) -> Self {
        self.tombstone_density_min_entries = Some(v);
        self
    }

    /// Set [`compression`](Self::compression).
    pub fn compression(mut self, v: Compression) -> Self {
        self.compression = Some(v);
        self
    }

    /// Set [`compression_per_level`](Self::compression_per_level).
    pub fn compression_per_level(mut self, v: Vec<Compression>) -> Self {
        self.compression_per_level = Some(v);
        self
    }

    /// Set [`enable_prefix_delta_keys`](Self::enable_prefix_delta_keys).
    pub fn enable_prefix_delta_keys(mut self, v: bool) -> Self {
        self.enable_prefix_delta_keys = Some(v);
        self
    }

    /// Set [`max_cached_vlog_value_bytes`](Self::max_cached_vlog_value_bytes).
    pub fn max_cached_vlog_value_bytes(mut self, v: usize) -> Self {
        self.max_cached_vlog_value_bytes = Some(v);
        self
    }

    /// Set [`soft_pending_compaction_bytes`](Self::soft_pending_compaction_bytes).
    pub fn soft_pending_compaction_bytes(mut self, v: u64) -> Self {
        self.soft_pending_compaction_bytes = Some(v);
        self
    }

    /// Set [`hard_pending_compaction_bytes`](Self::hard_pending_compaction_bytes).
    pub fn hard_pending_compaction_bytes(mut self, v: u64) -> Self {
        self.hard_pending_compaction_bytes = Some(v);
        self
    }

    /// Set [`vlog_dictionary_bytes`](Self::vlog_dictionary_bytes).
    pub fn vlog_dictionary_bytes(mut self, v: usize) -> Self {
        self.vlog_dictionary_bytes = Some(v);
        self
    }

    /// Set [`vlog_dictionary_train_bytes`](Self::vlog_dictionary_train_bytes).
    pub fn vlog_dictionary_train_bytes(mut self, v: usize) -> Self {
        self.vlog_dictionary_train_bytes = Some(v);
        self
    }

    /// Set [`vlog_group_bytes`](Self::vlog_group_bytes).
    pub fn vlog_group_bytes(mut self, v: usize) -> Self {
        self.vlog_group_bytes = Some(v);
        self
    }

    /// Whether every field is `None`.
    pub fn is_empty(&self) -> bool {
        *self == ColumnFamilyTuning::default()
    }

    /// The tuning that moves `current` to `desired`, covering only the
    /// alterable fields, and the names of the other fields that differ.
    ///
    /// An alterable field is `Some` only where the two configs differ, so
    /// applying the result to a family whose config is `current` changes
    /// exactly what differs — and applying it on every open is a no-op once
    /// the family matches. Codecs are compared by their stored id (`Lz4` and
    /// `Lz4Fast` are the same codec), floats by their bits.
    ///
    /// The second value lists, by field name, every create-only setting in
    /// which the two differ, so a caller holding a full desired config can
    /// warn that the persisted value stays in effect. `partition_rules` is in
    /// that list when it differs: it is changed through
    /// [`DB::add_partition_rule`](crate::DB::add_partition_rule) and
    /// [`DB::remove_partition_rule`](crate::DB::remove_partition_rule), not
    /// by this type. `merge_operator` is compared by
    /// [`merge_operator_name`](ColumnFamilyConfig::merge_operator_name) and
    /// `partition_scheme` by its scheme name; `unknown_config_tags` is
    /// bookkeeping and never compared.
    pub fn diff(
        current: &ColumnFamilyConfig,
        desired: &ColumnFamilyConfig,
    ) -> (ColumnFamilyTuning, Vec<&'static str>) {
        let mut t = ColumnFamilyTuning::default();
        if current.periodic_compaction_interval != desired.periodic_compaction_interval {
            t.periodic_compaction_interval = Some(desired.periodic_compaction_interval);
        }
        if current.tombstone_density_trigger.to_bits()
            != desired.tombstone_density_trigger.to_bits()
        {
            t.tombstone_density_trigger = Some(desired.tombstone_density_trigger);
        }
        if current.tombstone_density_min_entries != desired.tombstone_density_min_entries {
            t.tombstone_density_min_entries = Some(desired.tombstone_density_min_entries);
        }
        if current.compression.codec_id() != desired.compression.codec_id() {
            t.compression = Some(desired.compression);
        }
        if codec_ids(&current.compression_per_level) != codec_ids(&desired.compression_per_level) {
            t.compression_per_level = Some(desired.compression_per_level.clone());
        }
        if current.enable_prefix_delta_keys != desired.enable_prefix_delta_keys {
            t.enable_prefix_delta_keys = Some(desired.enable_prefix_delta_keys);
        }
        if current.max_cached_vlog_value_bytes != desired.max_cached_vlog_value_bytes {
            t.max_cached_vlog_value_bytes = Some(desired.max_cached_vlog_value_bytes);
        }
        if current.soft_pending_compaction_bytes != desired.soft_pending_compaction_bytes {
            t.soft_pending_compaction_bytes = Some(desired.soft_pending_compaction_bytes);
        }
        if current.hard_pending_compaction_bytes != desired.hard_pending_compaction_bytes {
            t.hard_pending_compaction_bytes = Some(desired.hard_pending_compaction_bytes);
        }
        if current.vlog_dictionary_bytes != desired.vlog_dictionary_bytes {
            t.vlog_dictionary_bytes = Some(desired.vlog_dictionary_bytes);
        }
        if current.vlog_dictionary_train_bytes != desired.vlog_dictionary_train_bytes {
            t.vlog_dictionary_train_bytes = Some(desired.vlog_dictionary_train_bytes);
        }
        if current.vlog_group_bytes != desired.vlog_group_bytes {
            t.vlog_group_bytes = Some(desired.vlog_group_bytes);
        }
        (t, create_only_differences(current, desired))
    }

    /// Overlay the `Some` fields onto `cfg`. Codecs are normalized to the
    /// variant their stored id decodes to, so the in-memory value is the one
    /// a reopen will read back.
    pub(crate) fn apply_to(&self, cfg: &mut ColumnFamilyConfig) {
        if let Some(v) = self.periodic_compaction_interval {
            cfg.periodic_compaction_interval = v;
        }
        if let Some(v) = self.tombstone_density_trigger {
            cfg.tombstone_density_trigger = v;
        }
        if let Some(v) = self.tombstone_density_min_entries {
            cfg.tombstone_density_min_entries = v;
        }
        if let Some(v) = self.compression {
            cfg.compression = normalize_codec(v);
        }
        if let Some(v) = &self.compression_per_level {
            cfg.compression_per_level = v.iter().copied().map(normalize_codec).collect();
        }
        if let Some(v) = self.enable_prefix_delta_keys {
            cfg.enable_prefix_delta_keys = v;
        }
        if let Some(v) = self.max_cached_vlog_value_bytes {
            cfg.max_cached_vlog_value_bytes = v;
        }
        if let Some(v) = self.soft_pending_compaction_bytes {
            cfg.soft_pending_compaction_bytes = v;
        }
        if let Some(v) = self.hard_pending_compaction_bytes {
            cfg.hard_pending_compaction_bytes = v;
        }
        if let Some(v) = self.vlog_dictionary_bytes {
            cfg.vlog_dictionary_bytes = v;
        }
        if let Some(v) = self.vlog_dictionary_train_bytes {
            cfg.vlog_dictionary_train_bytes = v;
        }
        if let Some(v) = self.vlog_group_bytes {
            cfg.vlog_group_bytes = v;
        }
    }
}

fn codec_ids(v: &[Compression]) -> Vec<u8> {
    v.iter().map(|c| c.codec_id()).collect()
}

/// The variant a stored codec id decodes to. Every variant has an id this
/// binary decodes, so the fallback is unreachable; it keeps the input rather
/// than panic.
fn normalize_codec(c: Compression) -> Compression {
    Compression::from_codec_id(c.codec_id()).unwrap_or(c)
}

/// Names of the create-only fields in which `a` and `b` differ.
fn create_only_differences(a: &ColumnFamilyConfig, b: &ColumnFamilyConfig) -> Vec<&'static str> {
    // Destructured so that adding a field to `ColumnFamilyConfig` fails to
    // compile here until someone decides which list it belongs on.
    let ColumnFamilyConfig {
        write_buffer_size,
        level_size_ratio,
        min_levels,
        dividing_level_offset,
        klog_value_threshold,
        data_block_size,
        enable_prefix_delta_keys: _,
        block_restart_interval,
        max_cached_vlog_value_bytes: _,
        vlog_dictionary_bytes: _,
        vlog_dictionary_train_bytes: _,
        vlog_group_bytes: _,
        compression: _,
        compression_per_level: _,
        compression_rules,
        partition_rules,
        partition_scheme,
        merge_operator_name,
        merge_operator: _,
        tier_rules,
        enable_bloom_filter,
        bloom_fpr,
        bloom_fpr_per_level,
        optimize_filters_for_hits,
        bloom_auto_allocate,
        enable_block_indexes,
        index_sample_ratio,
        block_index_prefix_len,
        sync_mode,
        sync_interval,
        comparator_name,
        comparator_ctx_str,
        skip_list_max_level,
        skip_list_probability,
        default_isolation_level,
        min_disk_space,
        l1_file_count_trigger,
        l0_queue_stall_threshold,
        tombstone_density_trigger: _,
        tombstone_density_min_entries: _,
        use_btree,
        compaction_style,
        fifo_max_bytes,
        fifo_ttl,
        periodic_compaction_interval: _,
        target_file_size,
        l1_base_bytes,
        soft_pending_compaction_bytes: _,
        hard_pending_compaction_bytes: _,
        unknown_config_tags: _,
    } = a;
    let mut out = Vec::new();
    let mut check = |differs: bool, name: &'static str| {
        if differs {
            out.push(name);
        }
    };
    let bits = |v: &[f64]| v.iter().map(|f| f.to_bits()).collect::<Vec<_>>();
    check(
        *write_buffer_size != b.write_buffer_size,
        "write_buffer_size",
    );
    check(*level_size_ratio != b.level_size_ratio, "level_size_ratio");
    check(*min_levels != b.min_levels, "min_levels");
    check(
        *dividing_level_offset != b.dividing_level_offset,
        "dividing_level_offset",
    );
    check(
        *klog_value_threshold != b.klog_value_threshold,
        "klog_value_threshold",
    );
    check(*data_block_size != b.data_block_size, "data_block_size");
    check(
        *block_restart_interval != b.block_restart_interval,
        "block_restart_interval",
    );
    check(
        *compression_rules != b.compression_rules,
        "compression_rules",
    );
    check(*partition_rules != b.partition_rules, "partition_rules");
    check(
        scheme_name(partition_scheme) != scheme_name(&b.partition_scheme),
        "partition_scheme",
    );
    check(
        *merge_operator_name != b.merge_operator_name,
        "merge_operator",
    );
    check(*tier_rules != b.tier_rules, "tier_rules");
    check(
        *enable_bloom_filter != b.enable_bloom_filter,
        "enable_bloom_filter",
    );
    check(bloom_fpr.to_bits() != b.bloom_fpr.to_bits(), "bloom_fpr");
    check(
        bits(bloom_fpr_per_level) != bits(&b.bloom_fpr_per_level),
        "bloom_fpr_per_level",
    );
    check(
        *optimize_filters_for_hits != b.optimize_filters_for_hits,
        "optimize_filters_for_hits",
    );
    check(
        *bloom_auto_allocate != b.bloom_auto_allocate,
        "bloom_auto_allocate",
    );
    check(
        *enable_block_indexes != b.enable_block_indexes,
        "enable_block_indexes",
    );
    check(
        *index_sample_ratio != b.index_sample_ratio,
        "index_sample_ratio",
    );
    check(
        *block_index_prefix_len != b.block_index_prefix_len,
        "block_index_prefix_len",
    );
    check(*sync_mode != b.sync_mode, "sync_mode");
    check(*sync_interval != b.sync_interval, "sync_interval");
    check(*comparator_name != b.comparator_name, "comparator_name");
    check(
        *comparator_ctx_str != b.comparator_ctx_str,
        "comparator_ctx_str",
    );
    check(
        *skip_list_max_level != b.skip_list_max_level,
        "skip_list_max_level",
    );
    check(
        skip_list_probability.to_bits() != b.skip_list_probability.to_bits(),
        "skip_list_probability",
    );
    check(
        *default_isolation_level != b.default_isolation_level,
        "default_isolation_level",
    );
    check(*min_disk_space != b.min_disk_space, "min_disk_space");
    check(
        *l1_file_count_trigger != b.l1_file_count_trigger,
        "l1_file_count_trigger",
    );
    check(
        *l0_queue_stall_threshold != b.l0_queue_stall_threshold,
        "l0_queue_stall_threshold",
    );
    check(*use_btree != b.use_btree, "use_btree");
    check(*compaction_style != b.compaction_style, "compaction_style");
    check(*fifo_max_bytes != b.fifo_max_bytes, "fifo_max_bytes");
    check(*fifo_ttl != b.fifo_ttl, "fifo_ttl");
    check(*target_file_size != b.target_file_size, "target_file_size");
    check(*l1_base_bytes != b.l1_base_bytes, "l1_base_bytes");
    out
}

fn scheme_name(s: &crate::config::PartitionScheme) -> Option<String> {
    match s {
        crate::config::PartitionScheme::Rules => None,
        crate::config::PartitionScheme::Derived(f) => Some(f.scheme_name().to_string()),
        crate::config::PartitionScheme::Unresolved(n) => Some(n.clone()),
    }
}

/// A family's current values of the alterable fields: one immutable snapshot.
///
/// Readers take the whole snapshot ([`TuningCell::snapshot`]) and keep it for
/// the job, so two fields one job reads can never come from two different
/// calls.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LiveTuning {
    pub(crate) periodic_compaction_interval: Duration,
    pub(crate) tombstone_density_trigger: f64,
    pub(crate) tombstone_density_min_entries: u64,
    pub(crate) compression: Compression,
    pub(crate) compression_per_level: Vec<Compression>,
    pub(crate) enable_prefix_delta_keys: bool,
    pub(crate) max_cached_vlog_value_bytes: usize,
    pub(crate) soft_pending_compaction_bytes: u64,
    pub(crate) hard_pending_compaction_bytes: u64,
    pub(crate) vlog_dictionary_bytes: usize,
    pub(crate) vlog_dictionary_train_bytes: usize,
    pub(crate) vlog_group_bytes: usize,
}

impl LiveTuning {
    /// The alterable fields of `cfg`.
    pub(crate) fn of(cfg: &ColumnFamilyConfig) -> LiveTuning {
        LiveTuning {
            periodic_compaction_interval: cfg.periodic_compaction_interval,
            tombstone_density_trigger: cfg.tombstone_density_trigger,
            tombstone_density_min_entries: cfg.tombstone_density_min_entries,
            compression: cfg.compression,
            compression_per_level: cfg.compression_per_level.clone(),
            enable_prefix_delta_keys: cfg.enable_prefix_delta_keys,
            max_cached_vlog_value_bytes: cfg.max_cached_vlog_value_bytes,
            soft_pending_compaction_bytes: cfg.soft_pending_compaction_bytes,
            hard_pending_compaction_bytes: cfg.hard_pending_compaction_bytes,
            vlog_dictionary_bytes: cfg.vlog_dictionary_bytes,
            vlog_dictionary_train_bytes: cfg.vlog_dictionary_train_bytes,
            vlog_group_bytes: cfg.vlog_group_bytes,
        }
    }

    /// Write these values over `cfg`'s alterable fields — the inverse of
    /// [`of`](Self::of), used by `ColumnFamily::effective_config`.
    pub(crate) fn write_into(&self, cfg: &mut ColumnFamilyConfig) {
        cfg.periodic_compaction_interval = self.periodic_compaction_interval;
        cfg.tombstone_density_trigger = self.tombstone_density_trigger;
        cfg.tombstone_density_min_entries = self.tombstone_density_min_entries;
        cfg.compression = self.compression;
        cfg.compression_per_level = self.compression_per_level.clone();
        cfg.enable_prefix_delta_keys = self.enable_prefix_delta_keys;
        cfg.max_cached_vlog_value_bytes = self.max_cached_vlog_value_bytes;
        cfg.soft_pending_compaction_bytes = self.soft_pending_compaction_bytes;
        cfg.hard_pending_compaction_bytes = self.hard_pending_compaction_bytes;
        cfg.vlog_dictionary_bytes = self.vlog_dictionary_bytes;
        cfg.vlog_dictionary_train_bytes = self.vlog_dictionary_train_bytes;
        cfg.vlog_group_bytes = self.vlog_group_bytes;
    }

    /// The codec for a table written into `level`, by
    /// [`ColumnFamilyConfig::compression_for_level`]'s rule.
    pub(crate) fn compression_for_level(&self, level: u32) -> Compression {
        crate::config::level_compression(self.compression, &self.compression_per_level, level)
    }

    /// Whether the tombstone-density trigger is on.
    pub(crate) fn density_enabled(&self) -> bool {
        self.tombstone_density_trigger > 0.0 && !self.tombstone_density_trigger.is_nan()
    }
}

/// The live tuning of one family.
///
/// The snapshot is authoritative. Two of its values are mirrored into atomics
/// because they are read on every commit (`pace_for_compaction_debt`,
/// `over_hard_compaction_limit`), where a lock acquisition shared by every
/// writer of the family would be a contended cache line; the third mirror is
/// the vlog cache limit, shared with every `TableRef` the family hands out so
/// a reader opened after a change sees the new value. All three are written
/// under the snapshot's write lock, after the snapshot itself. A commit may
/// read the soft limit of one call and the hard limit of the next; that only
/// shapes one commit's pacing delay, and the hard-limit wait re-reads the hard
/// limit on every wake.
#[derive(Debug)]
pub(crate) struct TuningCell {
    current: RwLock<Arc<LiveTuning>>,
    soft_debt: AtomicU64,
    hard_debt: AtomicU64,
    vlog_cache_limit: Arc<AtomicUsize>,
}

impl TuningCell {
    pub(crate) fn new(cfg: &ColumnFamilyConfig) -> TuningCell {
        let t = LiveTuning::of(cfg);
        TuningCell {
            soft_debt: AtomicU64::new(t.soft_pending_compaction_bytes),
            hard_debt: AtomicU64::new(t.hard_pending_compaction_bytes),
            vlog_cache_limit: Arc::new(AtomicUsize::new(t.max_cached_vlog_value_bytes)),
            current: RwLock::new(Arc::new(t)),
        }
    }

    /// The current values. A job takes this once and keeps it.
    pub(crate) fn snapshot(&self) -> Arc<LiveTuning> {
        Arc::clone(&self.current.read())
    }

    pub(crate) fn soft_pending_compaction_bytes(&self) -> u64 {
        self.soft_debt.load(Ordering::Relaxed)
    }

    pub(crate) fn hard_pending_compaction_bytes(&self) -> u64 {
        self.hard_debt.load(Ordering::Relaxed)
    }

    /// The shared vlog cache limit every `TableRef` of the family carries.
    pub(crate) fn vlog_cache_limit(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.vlog_cache_limit)
    }

    /// Install `next`, returning the values it replaced. Callers reach this
    /// only through `ColumnFamily::publish_tuning`, which demands the
    /// `Publish` token.
    pub(crate) fn replace(&self, next: LiveTuning) -> Arc<LiveTuning> {
        let mut cur = self.current.write();
        self.soft_debt
            .store(next.soft_pending_compaction_bytes, Ordering::Relaxed);
        self.hard_debt
            .store(next.hard_pending_compaction_bytes, Ordering::Relaxed);
        // SeqCst: the table cache re-reads it under a shard lock to decide
        // whether a reader it just opened may be cached (`TableCache::get`).
        self.vlog_cache_limit
            .store(next.max_cached_vlog_value_bytes, Ordering::SeqCst);
        std::mem::replace(&mut *cur, Arc::new(next))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diff_of_equal_configs_is_empty() {
        let a = ColumnFamilyConfig::default();
        let (t, others) = ColumnFamilyTuning::diff(&a, &a.clone());
        assert!(t.is_empty());
        assert!(others.is_empty());
    }

    #[test]
    fn diff_splits_alterable_from_create_only() {
        let a = ColumnFamilyConfig::default();
        let b = ColumnFamilyConfig {
            periodic_compaction_interval: Duration::from_secs(60),
            tombstone_density_trigger: 0.25,
            compression: Compression::Zstd,
            compression_per_level: Vec::new(),
            max_cached_vlog_value_bytes: 4096,
            hard_pending_compaction_bytes: 1 << 40,
            write_buffer_size: 1 << 20,
            comparator_name: "other".into(),
            ..ColumnFamilyConfig::default()
        };
        let (t, others) = ColumnFamilyTuning::diff(&a, &b);
        assert_eq!(
            t,
            ColumnFamilyTuning::default()
                .periodic_compaction_interval(Duration::from_secs(60))
                .tombstone_density_trigger(0.25)
                .compression(Compression::Zstd)
                .compression_per_level(Vec::new())
                .max_cached_vlog_value_bytes(4096)
                .hard_pending_compaction_bytes(1 << 40)
        );
        assert_eq!(others, vec!["write_buffer_size", "comparator_name"]);
        // Applying the diff to `a` yields `b`'s alterable values.
        let mut c = a.clone();
        t.apply_to(&mut c);
        assert_eq!(LiveTuning::of(&c), LiveTuning::of(&b));
    }

    /// `Lz4Fast` is stored as `Lz4`: a desired `Lz4Fast` against a persisted
    /// `Lz4` is no change, or a caller reconciling on every open would write
    /// a manifest edit every time.
    #[test]
    fn diff_compares_codecs_by_stored_id() {
        let a = ColumnFamilyConfig {
            compression: Compression::Lz4,
            compression_per_level: vec![Compression::Lz4],
            ..ColumnFamilyConfig::default()
        };
        let b = ColumnFamilyConfig {
            compression: Compression::Lz4Fast,
            compression_per_level: vec![Compression::Lz4Fast],
            ..ColumnFamilyConfig::default()
        };
        assert!(ColumnFamilyTuning::diff(&a, &b).0.is_empty());
        let mut c = ColumnFamilyConfig::default();
        ColumnFamilyTuning::default()
            .compression(Compression::Lz4Fast)
            .apply_to(&mut c);
        assert_eq!(
            c.compression,
            Compression::Lz4,
            "normalized to the stored id"
        );
    }

    #[test]
    fn live_tuning_round_trips_through_a_config() {
        let src = ColumnFamilyConfig {
            periodic_compaction_interval: Duration::from_secs(5),
            tombstone_density_trigger: 0.75,
            tombstone_density_min_entries: 9,
            compression: Compression::Snappy,
            compression_per_level: vec![Compression::None, Compression::Flate],
            enable_prefix_delta_keys: true,
            max_cached_vlog_value_bytes: 1 << 20,
            soft_pending_compaction_bytes: 1,
            hard_pending_compaction_bytes: 2,
            ..ColumnFamilyConfig::default()
        };
        let live = LiveTuning::of(&src);
        let mut dst = ColumnFamilyConfig::default();
        live.write_into(&mut dst);
        assert_eq!(LiveTuning::of(&dst), live);
        assert_eq!(live.compression_for_level(0), Compression::None);
        assert_eq!(live.compression_for_level(7), Compression::Flate);
    }

    #[test]
    fn replace_updates_the_mirrors() {
        let cell = TuningCell::new(&ColumnFamilyConfig::default());
        let limit = cell.vlog_cache_limit();
        let mut next = (*cell.snapshot()).clone();
        next.soft_pending_compaction_bytes = 11;
        next.hard_pending_compaction_bytes = 22;
        next.max_cached_vlog_value_bytes = 4096;
        let old = cell.replace(next.clone());
        assert_eq!(*old, LiveTuning::of(&ColumnFamilyConfig::default()));
        assert_eq!(*cell.snapshot(), next);
        assert_eq!(cell.soft_pending_compaction_bytes(), 11);
        assert_eq!(cell.hard_pending_compaction_bytes(), 22);
        assert_eq!(limit.load(Ordering::SeqCst), 4096);
    }

    /// The rule this module rests on: no production code reads an alterable
    /// field out of `ColumnFamily::opts` (or a `cf.opts` / `self.opts`
    /// binding of it). Those reads would see the value the family was created
    /// or opened with, not the live one. Tests, the config codecs and the
    /// constructors that seed the live state are the only legitimate readers,
    /// and none of them goes through a family's `opts`.
    #[test]
    fn no_production_reader_of_an_alterable_field_reads_opts() {
        const FIELDS: [&str; 11] = [
            "vlog_dictionary",
            "vlog_group_bytes",
            "periodic_compaction_interval",
            "tombstone_density_trigger",
            "tombstone_density_min_entries",
            "compression_per_level",
            "compression_for_level",
            "compression_for_key",
            "enable_prefix_delta_keys",
            "max_cached_vlog_value_bytes",
            "pending_compaction_bytes",
        ];
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut offenders = Vec::new();
        let mut stack = vec![root];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                if path.extension().is_none_or(|e| e != "rs") {
                    continue;
                }
                let text = std::fs::read_to_string(&path).unwrap();
                // Production code only: stop at the first test module (a
                // `#[cfg(test)]` item that is not a `mod` is production-adjacent
                // and stays in).
                let prod = text.split("#[cfg(test)]\nmod ").next().unwrap_or("");
                // `cf.opts` (also `src_cf.opts`, ...) names a family's config
                // anywhere; `self.opts` does only inside `ColumnFamily`
                // (elsewhere it is `Options` or `WriterOptions`).
                let mut bindings = vec!["cf.opts"];
                if path.ends_with("column_family.rs") {
                    bindings.push("self.opts");
                }
                let lines: Vec<&str> = prod.lines().collect();
                for (n, line) in lines.iter().enumerate() {
                    let code = line.split("//").next().unwrap_or("");
                    for opts in &bindings {
                        let Some(at) = code.find(opts) else {
                            continue;
                        };
                        // A chain may continue on the next line
                        // (`cf.opts\n    .field`).
                        let next = lines.get(n + 1).map_or("", |l| l.trim());
                        let rest = format!("{}{}", &code[at + opts.len()..], next);
                        // `.compression` alone is the uniform codec; the
                        // `compression_rules` form is create-only.
                        let plain_codec = rest.starts_with(".compression")
                            && !rest.starts_with(".compression_rules");
                        let field = rest
                            .strip_prefix('.')
                            .and_then(|r| {
                                r.split(|c: char| !c.is_alphanumeric() && c != '_').next()
                            })
                            .unwrap_or("");
                        if plain_codec || FIELDS.iter().any(|f| field.contains(f)) {
                            offenders.push(format!(
                                "{}:{}: {}",
                                path.display(),
                                n + 1,
                                line.trim()
                            ));
                        }
                    }
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "alterable fields read from a family's create-time `opts` (use \
             `ColumnFamily::tuning()` or its accessors):\n{}",
            offenders.join("\n")
        );
    }
}
