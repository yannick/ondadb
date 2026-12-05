# ondaDB forward roadmap

> **Historical (frozen at the 0.8.2 baseline).** Everything here through Wave D
> shipped (0.9.0–0.10.x), and plan C then moved both engines onto yoloDB format
> epoch 1 (0.20.0). The live, code-verified status of every item, for ondaDB and
> wavesdb together, is the consolidated roadmap: `ROADMAP.md` in
> `yolodb-format`.

These documents adapt the wavesdb forward roadmap (audited 2026-08-29 at
`1a052a4`) to **ondaDB 0.8.2** (`3afc3c1`). They are design plans, not release
promises: a feature moves to execution only after its prerequisite design
decisions and benchmark harness exist.

Wave 0 — the August 2026 code review's corrective work — **landed in 0.8.2**
([`../code-review-2026-08-resolution.md`](../code-review-2026-08-resolution.md));
M5 (manifest rewrite cost) was then closed by feature 2.2 in 0.9.0. Only M3
(`commit_mu` latency) remains open, and it no longer merely remains — 3.2
measured its price at ~3× commit throughput under eight threads. What would
reverse that, and 3.3's own measured regression, is
[`phase-3-transactions/features/34-commit-path-contention.md`](phase-3-transactions/features/34-commit-path-contention.md).
Neither gates entry to a wave.

Start with:

- [`implementation-plan.md`](implementation-plan.md) — dependency waves, the
  pinned capability/kind registry, the identifier contract, effort, release
  gates, and the execution protocol for agentic workers.
- [`../wavesdb-feature-assessment.md`](../wavesdb-feature-assessment.md) — why
  each wavesdb feature was adopted, adapted, or skipped for ondaDB.
- [`../code-review-2026-08-resolution.md`](../code-review-2026-08-resolution.md)
  — what 0.8.2 fixed, and the two items it deliberately deferred.

| Area | Directory | Scope | Compatibility impact |
| --- | --- | --- | --- |
| Runtime and observability | [`phase-0-runtime/`](phase-0-runtime/plan.md) | Nine runtime features (0.7 rejected); periodic compaction needs the capability framework | none, except 0.1/0.5's appended `ONDA*` config-blob tails (old blobs still decode) and 0.3's new `SstMeta` field behind `CAP_PERIODIC_AGE` |
| Record semantics | [`phase-1-record-kinds/`](phase-1-record-kinds/plan.md) | strict decoding, capability-gated manifest v2, merge operands, range tombstones and excise | manifest v2 + `FORMAT_CAPS_TAG`; WAL record envelopes; `FOOTER_EXTENDED_BLOCK` (table-level); `CAP_MERGE_OPERANDS`, `CAP_RANGE_DELETES` |
| Storage formats | [`phase-2-formats/`](phase-2-formats/plan.md) | prefix-delta data blocks and the manifest edit log | `FOOTER_PREFIX_DELTA` (table-level) under `CAP_PREFIX_DELTA`; a second manifest artifact (`ONDE` edit log) under `CAP_MANIFEST_EDITS` |
| Transactions | [`phase-3-transactions/`](phase-3-transactions/plan.md) | durable 2PC (unified layout), pessimistic locks, and 3.4 — reversing the commit-path regressions the first two measured | WAL control records (kinds 16–31) under `CAP_TXN_DECISIONS`; 2PC requires the unified WAL layout. 3.3 and 3.4 are in-memory only |
| wavesdb compatibility | [`phase-w-wavesdb-compat/`](phase-w-wavesdb-compat/plan.md) | read wavesdb 0.8.6 checkpoints (local + object store) through a read-only foreign format profile; import; optional live-dir replay; plus shared correctness fixes (wave S) | none to ondaDB's native format — reader-only `WAVESST2`/WVMF-v2–v4/`WVB2` profile selected per artifact |
| yoloDB convergence (Plan C) | [`phase-c-yolodb-convergence/`](phase-c-yolodb-convergence/plan.md) | step 1: ondaDB moves to yoloDB format epoch 1 (footer magic `YOLOST01`, CRC32-C) and ports wavesdb's speed/function features; step 2: shared spec with wavesdb — common profile + native specialities as capability bits | **breaking**: new epoch; 0.9.x auto-upgraded on open (rebuild in new dir, swap) |

Every capability bit, record kind, and footer flag above has a pinned value in
[`implementation-plan.md` § Capability and kind registry](implementation-plan.md#capability-and-kind-registry);
wavesdb reconciles to those values.

Feature numbers intentionally match the wavesdb roadmap (0.x runtime, 1.x
record kinds, 2.x formats, 3.x transactions) so the two plans and the
assessment cross-reference cleanly. Where a wavesdb plan transfers nearly
as-is, the ondaDB document cites it and records only the deltas.

**Rejected (decision recorded, not scheduled):** 0.7 global memtable budget —
`Options::max_memory_usage` stays a documented-reserved field. The budget check
would sit inside the `commit_mu` window that review item M3 already indicts,
and no consumer is asking for it.
[`phase-0-runtime/features/07-global-memory-budget.md`](phase-0-runtime/features/07-global-memory-budget.md)
records the reasons and what would reopen it.

**Deferred (no feature doc; revisit when the named prerequisite exists):**
large-txn
private spill (needs 3.2's decision records), tiered/lazy-leveling compaction
(needs 2.2 run identity; spike-only), wide-column entities (value-level API, no
engine change — take wavesdb 4.2 as-is if wanted), WAL failover (needs a fault
model), trace/replay and io_uring (self-contained spikes; see assessment §4).
Managed sequence mode was on this list and has since shipped
(`Options::managed_mode`; `docs/concurrency-and-safety.md` § Managed sequence
mode).

3.2 (durable 2PC) and 3.3 (pessimistic locking) **shipped in 0.9.0** (Wave D).
What remains of phase 3 is 3.4, commit-path contention.
