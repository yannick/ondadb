# Group commit (issue #62) — 2026-12-27

`tests/commit_scaling_bench.rs`: N OS threads x single-op `DB::put` on one
family, 100 B values, `SyncMode::Interval`, WAL buffer off (0) and on
(256 KiB), both layouts. Release build, `--features unsafe-fastpath`, Apple
M-series laptop (12 cores).

**Venue: a RAM disk** (`hdiutil attach -nomount ram://4194304`, APFS,
`TMPDIR` pointed at it). Sibling sessions were running fsync-heavy test
suites the whole day (disk0 at 7-8k IOPS, load average 10-35), which made
`write(2)` take milliseconds and SSD numbers swing 10x within one
configuration. The RAM disk removes device contention but keeps each
`write`'s syscall and VFS cost, which is what group commit amortizes. On the
SSD of the issue (139k ops/s at one thread, i.e. a costlier `write`), the
unbuffered gain should be at least as large; that was not measured.

**Method:** `ab.sh 5` alternates the 0.23.6 binary (`base`, origin/main
711f52e plus this bench file) and the group-commit binary (`new`) run by run,
each run covering every configuration, so a thermal or load swing hits both
alike. Medians of 5. Raw rows: `interval-ramdisk-raw.txt`; medians:
`interval-ramdisk-medians.txt`.

| layout, WAL buffer | 1 thread | 2 | 4 | 8 |
|---|---|---|---|---|
| per-CF, off | 326k → 312k | 226k → 273k | 200k → 312k | 198k → 381k (1.92×) |
| unified, off | 316k → 300k | 223k → 274k | 189k → 309k | 184k → 371k (2.02×) |
| per-CF, 256 KiB | 1468k → 1197k | 1077k → 756k | 532k → 652k | 347k → 548k (1.58×) |
| unified, 256 KiB | 1242k → 1206k | 961k → 728k | 468k → 672k | 339k → 565k (1.67×) |

**Profiles** (`sample`, 8 writers, unbuffered, RAM disk). Before: the issue's
own profile (~88 % of writer time in `parking_lot` `lock_slow` under
`commit_assigned`); not re-taken here. After, with a 64-spin-then-park wait: more than half of all
waiters parked, the leader spent its time in `psynch_cvsignal` waking them,
groups averaged 4 at 8 writers and throughput was ~250k. Yielding for up to
200 µs before parking cut parks from ~230k to ~50 per 400k commits and gave
the numbers above. The leader is then busy ~86 % of the time, 55 % of it in
the group's `write`.

**Tuning runs** (3 reps each, 4 and 8 writers): `max-rounds-1-2-8-raw.txt`
(groups a leader runs before handing off: 8 beat 1 and 2 by 10-30 %) and
`max-rounds-8-32-raw.txt` (32 equal or slightly better; shipped as 32 groups
or 200 µs, whichever first). Handing the lead to a lone waiter instead of
serving it cost 25-45 % at two writers and was reverted; spin counts of 64,
512 and 2048 before yielding made no measurable difference.
