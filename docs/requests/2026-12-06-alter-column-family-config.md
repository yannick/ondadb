# Feature request: change tuning options of an existing column family

- **Requested by:** marekvs (v0.4.0, pinned to ondaDB `v0.23.0`)
- **Date:** 2026-12-06
- **Status:** implemented (unreleased, after 0.23.0) as
  `DB::alter_column_family(&self, cf, ColumnFamilyTuning) -> Result<ColumnFamilyConfig>`
  and `ColumnFamilyTuning::diff`; all three phases
- **Working name:** `DB::set_column_family_maintenance` (shipped as `alter_column_family`)

All file and line references are to ondaDB at tag `v0.23.0`
(`ba891d5`). Everything below comes from reading the source; none of it has
been prototyped.

## Problem

A column family's configuration is fixed at the moment it is created.

- `DB::create_column_family` returns `OndaError::Exists` for a name that is
  already registered (`src/db.rs`, `create_column_family`).
- On reopen the family is rebuilt from the config blob in the manifest; the
  caller has no way to pass a new one.
- `ColumnFamily::opts` is a plain immutable field
  (`src/column_family.rs:999`) and every consumer reads it directly.
- The manifest already has an op that replaces a family's config blob,
  `Op::SetCfConfig` (`src/manifest_edit.rs:246`), with replay and
  precondition handling in place (`:1140`, `:1324`). Only
  `DB::add_partition_rule` and `DB::remove_partition_rule` emit it
  (`src/parts.rs:1553`, `:1579`).

So an embedder that exposes these options as operator settings can only apply
them to a brand-new data directory. On an existing directory the setting is
silently ignored.

### What this breaks in marekvs today

marekvs builds a `ColumnFamilyConfig` from its environment on every start, but
only uses it when the family does not exist yet
(`crates/marekvs-engine/src/store.rs:581-588`). Consequences:

- `MAREKVS_PERIODIC_COMPACTION_SECS` (default 24 h) has no effect on a data
  directory created before the knob existed, or when changed later. The
  directory keeps whatever interval it was created with, which may be zero
  (off).
- `MAREKVS_VLOG_VALUE_CACHE_BYTES` and `MAREKVS_PREFIX_DELTA_KEYS` have the
  same limitation.
- Two planned knobs cannot be rolled out or rolled back on a running fleet:
  the tombstone-density trigger and per-level compression.

The only workaround is to wipe the node and re-bootstrap it.

## Goal

A public call that changes a defined subset of a live family's options,
durably, without reopening the database, and that is cheap and safe to call on
every open.

Non-goals:

- Changing options that define the meaning of existing data: comparator,
  merge operator, partition scheme, compaction style, `klog_value_threshold`,
  `use_btree`.
- Rewriting existing tables. Write-side options apply to tables written after
  the call; the caller forces a rewrite with `compact_range` or
  `purge_column_family` if it wants one.
- Changing database-wide `Options`.

## Proposed API

```rust
/// Changes to apply to a live column family. `None` leaves a field as it is.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct ColumnFamilyTuning {
    // Phase 1: maintenance triggers
    pub periodic_compaction_interval: Option<Duration>,
    pub tombstone_density_trigger: Option<f64>,
    pub tombstone_density_min_entries: Option<u64>,

    // Phase 2: write-side policy and caches
    pub compression: Option<Compression>,
    pub compression_per_level: Option<Vec<Compression>>,
    pub enable_prefix_delta_keys: Option<bool>,
    pub max_cached_vlog_value_bytes: Option<usize>,

    // Phase 3 (optional): write pacing
    pub soft_pending_compaction_bytes: Option<u64>,
    pub hard_pending_compaction_bytes: Option<u64>,
}

impl DB {
    /// Apply `tuning` to `cf`, durably, and return the resulting effective
    /// config. A call that changes nothing writes nothing.
    pub fn set_column_family_maintenance(
        &self,
        cf: &Arc<ColumnFamily>,
        tuning: ColumnFamilyTuning,
    ) -> Result<ColumnFamilyConfig>;
}
```

Naming: once phase 2 lands the call covers more than maintenance, so
`alter_column_family` may be the better public name. The request does not
depend on the name.

A convenience for embedders that hold a full desired config would also help:

```rust
impl ColumnFamilyTuning {
    /// The tuning that moves `current` to `desired`, covering only the
    /// alterable fields. Differences in other fields are returned as names so
    /// the caller can warn about them.
    pub fn diff(current: &ColumnFamilyConfig, desired: &ColumnFamilyConfig)
        -> (ColumnFamilyTuning, Vec<&'static str>);
}
```

This lets marekvs write one reconcile step at open instead of a comparison per
knob, and gives it the list of create-only settings that differ so it can log
them.

## Semantics

### General

- **Atomic.** All fields in one call are validated together and published in
  one manifest edit. On any error nothing changes, in memory or on disk.
- **Durable before visible.** The edit goes through `catalog_txn_for`, like
  every other catalog change, so the new config is in the manifest before any
  reader of the option can see it. `catalog_txn_for` is preferred over the
  plain `catalog_txn` the partition-rule calls use, because it refuses the
  edit when `cf` is no longer the registered instance of its name (dropped or
  cleared concurrently).
- **Idempotent.** If the candidate config equals the current effective config,
  return `Ok` without a manifest edit. This matters because embedders will
  call it on every start.
- **Serialized.** Hold `cf_lifecycle_mu` across plan and publish, as
  `add_partition_rule` does, so two concurrent calls, or a call racing a
  partition-rule change, do not both build their candidate from the old
  config and lose one of the updates.
- **Validation.** Build the candidate by overlaying the tuning on
  `effective_config()` and run `ColumnFamilyConfig::validate()` on the whole
  thing. That reuses the existing checks: periodic interval is invalid on a
  FIFO family, the density trigger must be finite and non-negative, the soft
  limit must not exceed the hard limit, the vlog cache limit must not be
  below `klog_value_threshold`.
- **Unknown tags survive.** The candidate starts from the current config, so
  `unknown_config_tags` round-trips unchanged.
- **Errors.** `ReadOnly` on a read-only handle (including a remote checkpoint
  opened read-only), `Poisoned` on a fail-stopped database, `NotFound` for a
  dropped family, `InvalidArgs` for a failed validation or an unsupported
  transition (see prefix-delta below).

### Per field

| Field | Takes effect | Notes |
|---|---|---|
| `periodic_compaction_interval` | Next periodic scan | Needs `CAP_PERIODIC_AGE`; see below. Tables are judged by their existing `last_compaction_time`, so shortening the interval can make many tables eligible at once. |
| `tombstone_density_trigger`, `tombstone_density_min_entries` | Next compaction pick for the family | Enabling it does not schedule a pick by itself; see "Waking the picker". |
| `compression`, `compression_per_level` | Tables written after the call | Each block carries its own codec byte, so mixed tables are already readable. No rewrite is triggered. |
| `enable_prefix_delta_keys` | Tables written after the call | Turning it **on** requires `CAPS_PREFIX_DELTA_WRITE` to be held already; return `InvalidArgs` otherwise, do not claim the capability implicitly. Turning it **off** is allowed: it only stops new delta tables, existing ones stay readable and the capability stays claimed. |
| `max_cached_vlog_value_bytes` | Tables opened after the call | The limit is copied into each table's reader at open (`src/column_family.rs:1172`, `:1194`), so already-open readers keep the old value until evicted from the table cache. Document this, or evict the family's readers on change. |
| `soft_pending_compaction_bytes`, `hard_pending_compaction_bytes` | Next commit | Raising or disabling the hard limit must call `notify_debt_waiters()` so writers parked on the old ceiling re-evaluate. |

### Periodic compaction specifics

- With the interval set but `CAP_PERIODIC_AGE` not held, the option is inert
  (`src/compaction.rs:536`, `src/db.rs:1954`). The call should succeed and
  persist the value, matching what `create_column_family` does, and the doc
  comment should say so. An embedder enables the capability separately.
- The scan cadence is a database-wide cache, `DbInner::periodic_check`, that
  `note_periodic_cf` only ever lowers (`fetch_min`, `src/db.rs:1939`).
  - When the interval is set or shortened, call `note_periodic_cf` so the
    cadence drops. The worker loop reloads `periodic_check` on every
    iteration (`src/db.rs:5278`), so no wake-up is needed as long as the loop
    does not block for longer than the new cadence. That should be checked.
  - When the interval is lengthened or disabled, either recompute the minimum
    across all families or leave the cadence as it is. Leaving it costs a
    cheap scan that finds nothing; recomputing is tidier.

### Waking the picker

Density work is evaluated only when the family's compaction runs, which
happens after a flush or a compaction. A family that is idle when the trigger
is switched on would not be looked at until its next write. After a successful
change to either density field or to the periodic interval, send the family on
`compact_tx` once (the same `try_send` the periodic scan uses) so the picker
re-evaluates it under the new settings.

## Implementation sketch

1. **Live values.** `opts` stays as the create-time config. Add the alterable
   fields as live state on `ColumnFamily`, following the existing
   `live_partition_rules` pattern (`src/column_family.rs:1007`):
   - scalars as atomics (`AtomicU64` nanoseconds for the interval, `AtomicU64`
     bit pattern for the `f64` trigger, and so on);
   - the compression settings behind an `RwLock` or `ArcSwap`, read once per
     writer construction.

2. **Read sites to move off `cf.opts`.** These are the non-test, non-legacy
   readers found by grep; each should go through a small accessor so no site
   reads `opts` for an alterable field:

   | Field | Sites |
   |---|---|
   | `periodic_compaction_interval` | `src/db.rs:1934`, `:1961`; `src/compaction.rs:536`, `:672` |
   | `tombstone_density_trigger` | `src/compaction.rs:560`, `:589` |
   | `tombstone_density_min_entries` | `src/compaction.rs:570`, `:599` |
   | `compression`, `compression_per_level` | `compression_for_level()` callers, including `src/column_family.rs:2218` (`writer_opts`) and the compaction writer options near `src/compaction.rs:2995` |
   | `enable_prefix_delta_keys` | `src/column_family.rs:2212`; `src/compaction.rs:2989` |
   | `max_cached_vlog_value_bytes` | `src/column_family.rs:1172`, `:1194`, `:1338` |
   | `soft_pending_compaction_bytes` | `src/column_family.rs:1559` |
   | `hard_pending_compaction_bytes` | `src/column_family.rs:1538`, `:1567` |

   A compaction should read each value once at job construction so a change
   mid-job cannot produce a table with mixed settings.

3. **`effective_config()`** (`src/column_family.rs:4067`) overlays the live
   values in addition to the live partition rules. Every path that re-encodes
   the config already goes through it (snapshot rebuild, `freeze_part`, family
   copy and clear), so they pick the change up without further work. This is
   also what makes the pre-`CAP_MANIFEST_EDITS` path correct: that path
   rebuilds the manifest snapshot from live state after the publish closure
   runs.

4. **Plan and publish**, mirroring `plan_partition_rule_addition` /
   `append_partition_rule`:

   ```rust
   let _lifecycle = self.inner.cf_lifecycle_mu.lock();
   let candidate = cf.plan_tuning(&tuning)?;      // overlay + validate
   if candidate == cf.effective_config() { return Ok(candidate); }
   let edit = VersionEdit::new(vec![Op::SetCfConfig {
       name: cf.name().to_string(),
       config: candidate.encode(),
   }]);
   self.inner.catalog_txn_for(cf, edit, |p| cf.publish_tuning(&tuning, p))?;
   // post-publish: note_periodic_cf, notify_debt_waiters, compact_tx.try_send
   ```

5. **No format change.** `SetCfConfig` and every config TLV tag involved
   already exist, so no new capability bit is needed and a v0.23.0 binary can
   reopen a directory altered by a newer one.

## Tests

- Reopen round trip: alter each field, close, reopen, check
  `column_family_config`.
- Idempotence: a no-op call appends no manifest edit (compare edit-log length
  or manifest generation).
- Atomicity: a tuning with one valid and one invalid field changes nothing.
- Periodic: create with interval zero, write and flush, alter to a short
  interval under the injectable clock, see `CfStats::periodic_compactions`
  advance without a reopen. And the reverse: alter to zero, see it stop.
- Density: create with the trigger off, build a tombstone-dense table, switch
  the trigger on with no further writes, see
  `CfStats::tombstone_density_compactions` advance (covers "Waking the
  picker").
- Compression: alter, flush, check the new table's codec and that old tables
  still read; then a full `compact_range` leaves only the new codec.
- Prefix-delta: turning it on without the capability is `InvalidArgs`; with
  the capability, new tables are delta and old ones still read; turning it
  off stops new delta tables.
- Hard limit: a writer parked on the hard ceiling proceeds after the ceiling
  is raised.
- Concurrency: alter racing `add_partition_rule`, both changes survive; alter
  racing `drop_column_family` returns `NotFound` and leaves no stray edit.
- Error paths: read-only handle, poisoned database, FIFO family with a
  periodic interval.
- Crash: fail the manifest append, check that memory and disk both show the
  old config after reopen.

## Open questions

1. **Scope of the first release.** Phase 1 alone unblocks
   `MAREKVS_PERIODIC_COMPACTION_SECS` and the tombstone-density knob. Phase 2
   is needed for the compression knob. Shipping phase 1 first is fine for
   marekvs, as long as the struct is `#[non_exhaustive]` so later fields are
   not a breaking change.
2. **`max_cached_vlog_value_bytes` on open readers.** Lazy (document it) or
   eager (evict the family's readers)?
3. **Scan cadence on lengthen/disable.** Recompute or leave?
4. **Other candidates.** `l1_file_count_trigger`, `l0_queue_stall_threshold`,
   `target_file_size`, `l1_base_bytes`, `bloom_fpr*` and `sync_mode` are also
   policy rather than data definition. They are left out here because marekvs
   has no need for them yet, and some (`sync_mode` especially) deserve their
   own review.
5. **Legacy directories.** Whether the call needs any handling for a
   directory still in a pre-epoch-1 layout, or whether such directories are
   always upgraded before a family handle exists. Not checked.
6. **Name.** `set_column_family_maintenance` or `alter_column_family`.

## How marekvs would use it

At `Store::open`, after `get_column_family` returns an existing family:

1. Read `db.column_family_config(name)`.
2. Build the desired config from the environment, as today.
3. Call `ColumnFamilyTuning::diff`, apply the tuning, and log each field that
   changed with its old and new value.
4. Warn once for each create-only field that differs, naming the persisted
   value as the one in effect.
5. Export the effective values as metrics, so a dashboard shows what the
   engine is running with rather than what the environment asked for.
