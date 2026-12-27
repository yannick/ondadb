# Group commit (issue #62) — 2026-12-27

`tests/commit_scaling_bench.rs`: N OS threads x single-op `DB::put` on one
family, 100 B values, `SyncMode::Interval`, WAL buffer off (0) and on
(256 KiB), both layouts. Release build, `--features unsafe-fastpath`, Apple
M-series laptop (12 cores).

**Venue: a RAM disk** (`hdiutil attach -nomount ram://4194304`, APFS,
`TMPDIR` pointed at it). Sibling sessions were running fsync-heavy test
suites the whole day (disk0 at 7-8k IOPS, load average 6-35), which made
`write(2)` take milliseconds and SSD numbers swing 10x within one
configuration. The RAM disk removes device contention but keeps each
`write`'s syscall and VFS cost, which is what group commit amortizes. SSD
numbers were not measured.

**Method:** `ab.sh 5` (`BASE=… NEW=…`) alternates the 0.23.7 binary (`base`,
origin/main 818f97a plus this bench file) and the group-commit binary (`new`)
run by run, each run covering every configuration, so a thermal or load swing
hits both alike. Medians of 5. Raw rows: `interval-ramdisk-raw.txt`; medians:
`interval-ramdisk-medians.txt`.

| layout, WAL buffer | 1 thread | 2 | 4 | 8 |
|---|---|---|---|---|
| per-CF, off | 320k → 313k (−2.3 %) | 225k → 226k | 196k → 263k | 189k → 380k (2.01×) |
| unified, off | 293k → 298k | 218k → 218k | 181k → 254k | 183k → 372k (2.03×) |
| per-CF, 256 KiB | 1347k → 1356k | 1000k → 1049k | 545k → 550k | 342k → 596k (1.74×) |
| unified, 256 KiB | 1123k → 1153k | 894k → 916k | 466k → 525k | 362k → 595k (1.64×) |

Acceptance (team lead): no thread count in any configuration more than ~5 %
below 0.23.7 — worst is −2.3 % (per-CF unbuffered, 1 thread) — and 8 threads
≥ 1.5× in all four — lowest is 1.64×.

## How the design got here (all on the same RAM disk, A/B or same-binary)

1. **First version** (PR #78 as first opened): every point commit through the
   queue. 8 threads 1.6-2.0×, but 2 writers −24-30 % and 1 writer −3-18 %
   with the buffer on: a leader serving the one other writer's commit (cold
   caches) loses to a plain lock handoff, and queue bookkeeping costs a single
   writer ~50-150 ns.
2. **Adaptive entry**: a commit queues only with two or more other committers
   inside; otherwise it takes the single-commit path. Two writers queueing
   from the second writer instead (threshold 1) cost 30-45 %
   (`threshold-and-parallel-install-raw.txt`, `at1-*` vs `at2-*`).
3. **Parallel install** (owners insert their own records inside the leader's
   section; the leader publishes when all reported): 30-50 % *slower* at 4
   and 8 writers in every configuration (`ins1` vs `ins0` in the same file).
   Removed.
4. **Leader cost**: computing each commit's records once (not once for the
   frame and again for the insert), one memtable batch insert per group, and
   boxing the queued `Txn` (a leader moving whole `Txn`s spent ~11 % in
   `memmove`) took 8 buffered writers from ~1.45× to ~1.7×.

**Profiles** (`sample`, 8 writers, RAM disk). With a 64-spin-then-park wait,
more than half of all waiters parked and the leader spent its time waking
them; yielding for up to 200 µs before parking cut parks from ~230k to ~50
per 400k commits. In the final buffered 8-writer run the leader role is busy
~98 % of the time — it is the limit — split between the memtable insert,
record grouping and the WAL write.

**Tuning runs** (3 reps each): `max-rounds-1-2-8-raw.txt` and
`max-rounds-8-32-raw.txt` (groups a leader runs before handing off: 8 beat 1
and 2 by 10-30 %, 32 as good or better; shipped as 32 groups or 200 µs).
Handing the lead to a lone waiter instead of serving it cost 25-45 % at two
writers; spin counts of 64, 512 and 2048 before yielding made no difference.
These two files were taken on the first version (before adaptive entry).
