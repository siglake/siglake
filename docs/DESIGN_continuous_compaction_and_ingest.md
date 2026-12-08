# DESIGN — Continuous leveled compaction + 1TB/hour ingest

Status: DESIGN (2026-06-30). Motivated by the 1TB runs. Owner: perf/compaction arc.

> **Forward plan:** the sequenced adoptions this arc feeds into — per-tier
> cadence, a write-amplification bound, the page-bounded merge, and a dedicated
> compaction service.

## Standing invariants (decided 2026-07-02, see the plan doc §5)

- **Level/maturity is computed at plan time, never persisted.** A file's level
  derives from its manifest byte size (`LevelPolicy::level_of`); its rewrite
  generation derives from its file name. No lifecycle state is stored that could
  disagree with policy (the reference series' "born mature, never merged" bug
  class is unrepresentable). If that ever changes, add a startup audit asserting
  no file is persisted-mature while policy-immature.
- **The rows-conserved commit guard is per-merge-kind.** Today every merge is a
  pure rewrite and the guard is exact (`in_rows == out_rows`, asserted before
  commit). Future aggregating merge kinds (rollup, LWW dedup) must declare their
  own invariant (`out_rows ≤ in_rows` + group-count cross-checks where available)
  and be sized on **decoded** bytes, not compressed file bytes — never silently
  waive the exact guard.
- **Result caches are snapshot-keyed, never TTL-expired.** The aggregate-result
  caches are pure functions of `(table, snapshot, query)` and invalidate on
  commit. A TTL'd whole-result cache silently serves stale leading-edge answers
  and is prohibited — freshness at the leading edge is a core product property.
  The SQL result cache's `snapshot` is the whole metadata **generation**
  (snapshot id + current schema id, from one loaded metadata): an additive
  `migrate-schema` changes the served column set and commits no snapshot, so
  snapshot-only identity would leave the pre-migration columns replaying until
  the next data commit (#2494). Invalidation is unchanged — both ids advance on
  their commit and the superseded key is never asked for again.

## Why

The 1TB runs exposed two coupled problems:

1. **Compaction starves under sustained writes.** The compactor's `run_loop`
   reclusters *only when ingest is idle* ("so it never contends with the commit
   hot path" — its own comment). Logging workloads are bursty **but always have a
   baseline write rate**, so the idle window never comes: in the 1TB runs recluster
   ran *zero* during ~8h of ingest and `live_files` grew unbounded (→4492). A
   degraded layout degrades queries (more files scanned, ordered-scan refuses →
   `match_all` full sorts, windowed boundary scans hit more files).

2. **Whole-partition merges are too big to run online.** Even after the
   bounded-fan-in tiered-merge fix removed the OOM, the latest run shows a single
   600-file / 22 GB day-bin taking **1–2h** to recluster (`merge_tiers_total`
   advancing, `removed_total` still 0 after 2.5h). A multi-hour merge cannot run
   concurrently with writes without either stalling ingest or never finishing.

The deploy intentionally uses giant single-bin merges (`MAX_FILES=600`,
`MAX_PASS=1TB`) to disjoin a whole overlapping cluster in one pass — the 200G bench
fix for "consolidates but doesn't disjoin". That trades *online-ability* for
*one-shot disjointness*. The right answer is the **LSM/leveled** model: many
*small, bounded, frequent* compactions that progressively disjoin, so work is
amortized and always-online.

**Goals:** (A) compaction runs continuously alongside a baseline write rate,
keeping `live_files` bounded; (B) 1TB ingest in ≤1 hour.

---

## Part A — Continuous leveled compaction

### A.1 Model: size-tiered levels (LSM-style)

Organize a table's data files into **levels** by role/size; each compaction merges
a *bounded* set of files from level `i` → level `i+1`:

| level | produced by | size | time layout |
|---|---|---|---|
| **L0** | WAL drain | ~WAL-batch (small, ~tens of MB) | arrival-order, **overlapping** |
| **L1** | merge of L0 | ~256 MB | sorted runs, locally disjoint |
| **L2** | merge of L1 | ~1–2 GB | larger disjoint runs |
| **L3** | merge of L2 | ~8–16 GB | fully time-disjoint |

Key properties:

- **Bounded per-compaction work.** A compaction merges at most `fanin` files of one
  level (≤64, the tiered-merge cap) → seconds–minutes, never the 1–2h giant merge.
- **Progressive disjointness.** L0 is overlapping; each level-up merge runs the
  existing gap-aware packer over a *bounded* input, emitting disjoint runs at the
  next level. Disjointness is reached by *iteration across levels*, not one giant
  pass — so we keep the 200G-round guarantee without the giant bin.
- **Bounded file count.** Per-level trigger: compact level `i` when it has
  `> max_files(i)` files (or `> max_bytes(i)`). With `max_files` small per level,
  L0 can never pile to 600 — it's drained up to L1 continuously.

**Level tracking.** Store a file's level as an Iceberg data-file property
(`siglake.level`) stamped at write (drain → L0, merge-to-`i+1` → that level). The
scheduler reads levels from the manifest (cheap; already loaded). No schema change.

### A.2 Concurrent scheduler (the starvation fix)

Replace "drain, then recluster-if-idle" with **two concurrent, budgeted tasks**:

- **Drain task** — WAL → Iceberg L0 commits. Keeps its freshness priority.
- **Compaction task** — a continuous loop: pick the highest-*pressure* level
  (most files over its `max_files`), do ONE bounded `Li → Li+1` compaction, repeat.
  Runs **always**, not only at idle.

Coexistence without starving the commit path:

- **Resource budget.** Compaction is capped: bounded fan-in (≤64 decoders),
  bounded merge concurrency (1–2 in flight), and an optional CPU/IO share. Peak
  memory is one bounded merge (the tiered cap), so it can't OOM or balloon.
  **Update (2026-07-07):** bins beyond the merge fan-in no longer tier through
  intermediate files (which re-wrote every byte once per tier). The default is
  the **page-bounded plan merge**: a timestamps-only read per input builds an
  RLE `MergeRun` plan (gallop-based; near-disjoint inputs collapse to one run
  each, so plans shrink as data ages), then execution walks the plan in
  `SIGLAKE_MERGE_CHUNK_ROWS`-row chunks (default 512 Ki), re-opening each
  contributing input with a `RowSelection` against cached metadata — the
  offset index prunes the body GET to covered pages, whole runs assemble as
  zero-copy slices, fragments interleave. Decoded memory is bounded by the
  chunk, **independent of fan-in** (600 overlapping inputs cost the same
  resident memory as 6), and no reader state persists between chunks. The
  tiered path remains behind `SIGLAKE_RECLUSTER_TIERED_MERGE=1`. Plan-phase
  cost is 8 bytes/row of timestamps; a pipelined next-chunk prefetch is the
  known follow-on if chunk-sequential fetch shows up in bench latency.
  **Update (2026-10-11):** the packaged 1Gi combined role does not overlap a
  drain cycle with a re-clustering pass. Each independently bounded path takes
  one shared decoded-work permit for its full lifetime. Before each OOM kill,
  the retained field logs show a sub-128 MiB decoded WAL admission followed by
  a page-bounded merge plan; they do not establish which allocation crossed the
  cgroup limit or prove the two decoded working sets were live together. The
  source scheduler allowed that overlap, so the permit removes it. Blocking WAL
  readers retain the permit after asynchronous cancellation until their decoded
  batches drop. Waiting for the permit is outside the drain watchdog, leaving
  the loop free to service the re-clustering watchdog. Larger and unlimited
  processes keep the concurrent plan.
  **Update (2026-10-13):** the unchanged packaged profile still OOM-killed both
  A8 arms after the permit and one-chunk prefetch fixes. The row64 failure
  planned 18 inputs / 3,837,995 rows at 524,288 rows per chunk, then sized its
  output row group at 135,847 rows from a measured 494 B/row. Across the
  recovered row64 Parquet files, footer-uncompressed width is 408.8 B/row and
  one decoded 3,575,459-row file is 494.2 B/row (1.209x). A 1Gi process now
  gives implicit page-bounded fetched input the same 128 MiB share as decoded
  WAL admission: footer width is multiplied by 5/4, then the share is divided
  by that estimate to resolve `chunk_rows`. This changes the retained A8 shape
  from 524,288 to 262,144 rows per chunk. Explicit
  `SIGLAKE_MERGE_CHUNK_ROWS` values remain authoritative, and processes above
  1Gi keep 524,288 rows. The evidence prices a retained allocation; it does not
  identify which allocation caused either kernel kill. The production-path
  constrained regression now writes 18 wide input files / 540,000 rows, races
  that page-bounded merge with a real 30,000-row WAL drain behind the packaged
  decoded-work permit, and reads every committed value back. It observed
  271,777,792 bytes RSS before the raced operations and 862,609,408 bytes at
  peak in a system-allocator test binary, below 1Gi, with exact timestamp, field, NULL, duplicate and
  omission checks passing. Shipped jemalloc retention and full-field merge-plan
  residency remain unqualified by this test; the mean-width estimate and
  1,024-row floor do not establish a hard byte ceiling.
  **Allocator continuation (2026-10-13):** The A9 row256 field failed at
  1GiB after planning 261,632-row input chunks and 543,391-row output groups.
  Before the merge, sampled allocator resident memory was about 511 MB while
  active memory was about 17 MB. This suggests allocator retention may consume
  useful headroom; it does not identify those bytes as dirty pages or establish
  the cause of the later kill. Input and writer memory grew during the merge.
  When a <=1Gi process acquires the re-cluster permit it now requests an all-arena
  dirty-page purge and records before/after allocator and cgroup bytes. Readout
  or purge errors are reported without panicking. A shipped-allocator unit test
  exercises reclamation after medium-buffer churn, not the full field workload.
  The purge leaves decay settings unchanged; the configured decay interval is
  not a guaranteed upper bound on resident-page lifetime. Admission latency,
  live input/writer residency and fresh canonical 1GiB acceptance remain open.
  **Dispatch continuation (2026-10-15):** a successful 64-input rewrite can
  leave a later bin below both the in-RAM byte/row caps and the 64-input fan-in.
  On the retained reconstruction, eight original files totalled about 1.88M
  rows / 155 MB compressed. Both old choices were allocation risks at 1Gi:
  whole-bin decode plus concat and sort, or one open Parquet decoder per input.
  Bins at or below the packaged memory limit now take the page-bounded executor
  before either allocation begins, including bins at or below fan-in, when the
  effective timestamp key has a supported Arrow type and every selected file
  explicitly reports zero nulls and typed, ordered lower/upper bounds for it.
  Bound conversion to nanoseconds must be exact and exclude `i64::MIN`.
  Nullable, unknown-statistics, out-of-range and generic sort inputs keep the
  prior path. The explicit >fan-in tiered escape hatch still wins. A structured
  INFO event records selected files, rows, bytes, path, cgroup limit, effective
  limit and eligibility reason before input decode. The constrained regression
  runs a 64-input / 58-chunk page merge, then separate small-bin continuations
  that would otherwise select whole-bin and slice-streaming paths. It samples
  RSS below 1Gi and checks every raw value, exact timestamp, NULL and duplicate
  once.
  This regression is scaled source evidence, not canonical field acceptance.

- **Backpressure-aware sharing.** A shared signal from the WAL queue depth
  (`siglake_ingest_backpressure_*`, already exported): if drain falls behind (WAL
  growing), compaction throttles (fewer concurrent merges) to yield IO; if L0 piles
  up (compaction behind), it gets more budget. The commit path always wins ties —
  freshness first — but compaction never drops to zero.
- **Commit coordination.** Drain and compaction both commit to one Iceberg table.
  They already serialize through the catalog's optimistic concurrency; the
  vendored `update_table_with_base` retries on conflict. Compaction commits are
  rare relative to drain and touch disjoint files, so conflicts are infrequent.

This is still inside the existing **separate compactor deployment**
(`deployment-compactor.yaml`); A.2 makes its *internal* scheduling concurrent.
Splitting compaction into its *own* service (independent scaling) is a later option
(A.5) once we measure whether one budgeted compactor keeps pace.

### A.3 Write amplification & cost

Leveling rewrites each row ~`O(levels)` ≈ 3–4× total (vs the giant scheme's ~1×
but un-runnable-online). That extra write IO is the explicit, bounded price of
always-online compaction — standard LSM economics, and far cheaper than an
unbounded un-compacted layout's *read* amplification at query time.

### A.4 Increments (each ships compiling + tested)

- **A.4.1 — Concurrent + bounded compaction (build first).** Decouple drain and
  recluster into concurrent tasks; remove idle-gating; cap each recluster pass to a
  small bounded bin (≤64 files / a few hundred MB) so it finishes in seconds–minutes
  and runs continuously. This alone keeps `live_files` bounded under sustained
  writes (the immediate fix), using the *existing* drain-to-quiescence iteration to
  reach disjointness over many small passes.
- **A.4.2 — Explicit levels** ✅ *(built; pending 1TB validation).* Level is
  **size-derived** (not a stored `siglake.level`: Iceberg `DataFile` has no
  arbitrary-property map, and the byte size is already in the manifest the
  scheduler loads) — `LevelPolicy::level_of(bytes)` counts the ascending
  `level_ceilings` a file meets (default `[128 MiB, 1 GiB, 8 GiB]` → L0/L1/L2/L3).
  `IcebergContext::recluster_pass_leveled` picks each partition's **most-pressured**
  level (most files ≥ `trigger_files`, ties → lowest level so L0 drains first) and
  merges a bounded `max_fanin` of its files toward the next level's size via the
  existing gap-aware packer — so each compaction is seconds–minutes, not the giant
  whole-partition merge. Wired through the compactor behind
  `SIGLAKE_COMPACTOR_LEVELED=1` (`ReclusterConfig::levels`); ladder/trigger/fan-in
  tunable via `SIGLAKE_COMPACTOR_LEVEL_{CEILINGS_MB,TRIGGER_FILES,MAX_FANIN}`.
  Observability: `siglake_table_level_files{level}` (per-level live count) +
  `siglake_compactor_level_compactions_total{level}`.
- **A.4.3 — Backpressure-aware budget** from WAL queue depth. ✅ *(first slice)*
  The 200G leveled run proved this is **required, not optional**: A.4.2 held
  `live_files` bounded but starved the drain (11 K-segment backlog, ~8 K rows/s)
  because the loop ran a leveled pass every cycle regardless of backlog. `run_loop`
  now skips **all** maintenance for a cycle when `pending_sealed_total()` exceeds
  `SIGLAKE_COMPACTOR_MAX_SEALED_FOR_RECLUSTER` (default 256) — the commit path wins
  under load, compaction runs in the lulls. Counter
  `siglake_compactor_maintenance_skipped_backpressure_total`.
  **Graded budget** ✅ (2nd slice): the gated 200G re-run showed the hard on/off
  gate lets files grow during *sustained* ingest (real count hit ~778 because
  compaction was fully suppressed until the lull). So under backlog the loop no
  longer skips outright — it runs ONE *throttled* pass (`max_bins_per_pass=1`, a
  single bounded merge) every `SIGLAKE_COMPACTOR_BACKPRESSURE_COMPACT_EVERY`
  (default 4) backlogged cycles and drains on the rest, keeping files bounded
  without re-starving the drain (`..._throttled_backpressure_total`). And
  `IcebergContext::sample_live_file_gauges()` runs on a 30 s timer so
  `siglake_table_live_data_files` stays fresh during ingest (it froze at 1 while
  the gate suppressed the passes that update it). The count is read from the
  current snapshot's summary (`total-data-files`, O(1)) each cycle, so it is
  exact even on a 2B-row table whose manifest tree the sampler cannot walk
  inside its per-table budget (`SIGLAKE_GAUGE_TABLE_TIMEOUT_SECS`, default 20 s;
  the 2026-08-03 1TB round froze it at 886 for a whole settle). The gauges that
  need per-file sizes and bounds — `siglake_table_level_files`,
  `siglake_table_leading_edge_small_{files,bytes}`, `siglake_table_overlap_depth`
  — still come from the walk and can lag: `siglake_table_gauges_sampled_at_seconds`
  is set only when a table's walk completes, and
  `siglake_table_gauge_table_timeouts_total` counts the walks that did not.
  Remaining: a catalog-claim-mode backlog signal (`peek_pending` instead of
  `sealed/` listing).
  Measured on the 2026-07-01 200G leveled-compaction round.
  - **Un-interruptible polls under `tokio::time::timeout` (#1165 audit,
    2026-09-06).** The mechanism #1002 hit is general: a `tokio::time::timeout`
    fires only between polls of its inner future, and an in-memory cache hit
    resolves *inside* the poll. The fork's `InputFile::read` and
    `CachingFileRead::read` served object-cache hits synchronously, so a loop of
    `load_manifest(..).await` over a warm cache, a `buffer_unordered` footer
    sweep over a warm `FooterCache` (every polled future `Ready`, the collect
    loops), or a fully cached page scan was one poll that no wrapping timeout
    could cut until it ended. Fix chosen: every cache hit that stands in for
    I/O spends one unit of tokio's cooperative budget
    (`tokio::task::coop::consume_budget`), in the fork's two object-cache hit
    paths and in siglake's three `FooterCache` wrappers. A task yields only once
    its per-poll budget (128) is gone, so an all-hit loop yields every 128 reads
    and every existing timeout above it becomes enforceable at that granularity,
    while a read path with a handful of hits pays a thread-local decrement on
    top of the `format!` key, `Mutex` lock, `HashMap` get and counter it already
    paid. Rejected: a per-site `Instant` deadline at each caller (a dozen
    sites, and it cannot reach the fork's page reads). Kept: #1002's per-manifest
    deadline check plus `yield_now` in `live_data_files_within` — finer than the
    128-hit budget, and it also bounds a cold walk with fast I/O. Not changed:
    the moka `ObjectCache` hits inside the fork's `plan_files`, which run on a
    spawned producer behind bounded channels (the caller's await is a channel
    receive).

    **Warm-path measurement (2026-09-06, #1187): within noise.** Native
    loopback, SQLite catalog + `file://` warehouse, exact release builds at
    `6a6fd80` (before) and `1d4d458` (after). The live table had 3,000 one-row
    files; each plan trial made 20 small append commits and measured the first
    exact Tier-2 query on the new snapshot. The footer arm made 30 same-snapshot
    windowed `GROUP BY host` requests per trial with result caching, the 2-D
    aggregate and prewarming off; 2,900 files/request hit `FooterCache` (100
    no-bound files took the boundary path). There were two independent fixture
    restores per arm: 40 plan samples and 60 footer requests per arm. Values are
    milliseconds; “delta” is after minus before, centered across the two trial
    quantiles, and “repeat noise” is the largest same-commit difference between
    trial 1 and trial 2.

    | Warm measurement | before T1 / T2 | after T1 / T2 | centered delta | repeat noise |
    |---|---:|---:|---:|---:|
    | `iceberg_scan_cost` `plan_files` p50 | 1131.25 / 1106.64 | 1072.99 / 1128.32 | -18.28 | 55.33 |
    | `iceberg_scan_cost` `plan_files` p95 | 1137.45 / 1253.68 | 1142.15 / 1144.72 | -52.13 | 116.23 |
    | file-list `plan_files` p50 | 1107.29 / 1097.42 | 1093.16 / 1228.06 | +58.26 | 134.90 |
    | file-list `plan_files` p95 | 1117.92 / 1226.60 | 1267.53 / 1280.66 | +101.84 | 108.68 |
    | footer request wall p50 | 68.57 / 79.97 | 78.31 / 75.14 | +2.46 | 11.40 |
    | footer request wall p95 | 77.17 / 86.61 | 93.89 / 81.25 | +5.68 | 12.64 |

    The server-reported footer latency agrees (centered p50/p95 deltas
    +2.48/+5.71 ms, repeat noise 11.26/12.60 ms). Each after-before delta is
    smaller than its observed repeat noise, and all four trials performed the
    same work (87,000 footer hits/trial and ~328,272 raw object-cache hits).
    Keep the per-hit spend; an every-Nth-hit counter is not justified by this
    measurement.

    Every production `tokio::time::timeout` / watchdog, with what its inner
    future iterates and the disposition:

    | Site | Inner future iterates | Can it return `Pending`? | Disposition |
    |---|---|---|---|
    | compactor `bounded(drain_watchdog, run_expire_once)` | `list_indexes`, per-table `load_table`, expire commit | yes: catalog and object-store I/O, no cached-object loop | not needed |
    | compactor `timeout(limit, run_once)` (drain cycle) | WAL listing and claims, segment reads, Parquet writes, commits | yes: all I/O; leveled planning is not inside the drain cycle (next row) | not needed |
    | compactor recluster watchdog (progress-guarded `JoinHandle::abort`) | `recluster_pass_leveled` → `live_data_files` → `live_data_files_within(None)`, then bin merges | yes: `yield_now` per manifest since #1002 (the abort lands there), merges are I/O | covered by #1002 |
    | compactor `timeout(30 s, sample_live_file_gauges)` | per table `load_table`, then the walk | yes: deadline + `yield_now` per manifest | covered by #1002 |
    | `iceberg.rs` `timeout(per_table, live_data_files_within(deadline))` | one snapshot's manifests | yes: deadline + `yield_now` per manifest | the #1002 template |
    | `iceberg.rs` `reachable_files` (no wrapper; CLI `gc-orphans` only) | every retained snapshot's manifest list and manifests via `load_manifest*` directly | before: not on a warm cache; now each hit spends budget | fork change; nothing above it to enforce |
    | `iceberg.rs` `live_file_scan_tasks_cached` miss → fork `plan_files` | manifests via the moka `ObjectCache` | yes: spawned producer behind bounded channels; the caller awaits a receive, the producer parks on a full channel | not needed |
    | `iceberg.rs` footer sweeps: `warm_query_caches_sharing`, `date_histogram` Tier-2, windowed `GROUP BY` Tier-2, `grouped_counts_from_files`, grouped numeric AVG | `buffer_unordered` over the cached time-bucket / group-count / grouped-numeric readers | before: a fully warm `FooterCache` set (≤ its 4,096-entry cap) was one poll; a miss does a `metadata()` HEAD (I/O) | `FooterCache` hits spend budget; byte-range hits spend budget (fork) |
    | `iceberg.rs` `scan_cost` | `live_data_files_cached` (hit: one `Arc` clone; miss: the walk), then an in-memory prune over `DataFile`s | walk yields per manifest (#1002); the prune is µs per file, bounded by the live-file count | not needed |
    | query-server `timeout(cycle_cap, warm_all_query_caches)` | the footer sweep above per table, `cached_side_aggregates` (one read), `warm_group_counts` (`plan_files` + Tier-2) | yes, after this change | covered |
    | query-server `timeout(warm_probe_timeout, LIMIT 1 probe)` | DataFusion collect; footer and page reads through `CachingFileRead` | before: a fully cached single-partition probe was one poll; now byte-range hits spend budget | fork change |
    | `sql.rs` `timeout(resolved.timeout, distributed_inner)` | `estimate` → `scan_cost`; the Tier-1/Tier-2 battery (rows above); fan-out HTTP | yes, after this change | covered |
    | `sql.rs` `apply_timeout` (local estimate, battery, render), `timeout(.., collect_fut)` (batch), `timeout(collect_deadline, collect)` (shard) | local cost/metadata reads, then DataFusion collects with `CancelOnDrop`; multi-partition plans run behind DataFusion's spawned partition pumps, single-partition reads go through `CachingFileRead` | yes, after this change | local scope covered by #1185; cache hits covered by #1165 |
    | `sql.rs` `SQL_RESULT_CACHE_WAIT` and the 5 s waiter; `query_provider.rs` `settle_scan_partitions` | `Notify` waits | yes, by construction | not needed |

    The separate single-pod scope gap found by this audit is fixed by #1185:
    `estimate`, every asynchronous Tier-1/Tier-2 battery stage, and execution
    now share one absolute request deadline. `CancelOnDrop` remains armed while
    the battery runs, so a timed-out footer sweep cannot continue unobserved.
- **A.4.4 (optional)** — dedicated compaction service (own deployment + scaling).
- **A.4.5 — Constrained continuation dispatch** ✅ *(source; packaged
  qualification pending).* Bins at or below the packaged 1Gi limit use
  page-bounded execution before whole-bin or per-input-decoder allocation only
  with a supported effective timestamp key whose manifest bounds prove
  null-free, ordered, lossless nanosecond conversion away from `i64::MIN`.
  Nullable, unknown-statistics or out-of-range keys, generic sort orders and
  explicit >fan-in tiering retain their prior dispatch. The pre-decode event
  records the selected geometry, path and eligibility reason; the scaled
  64-input then two-small-bin regression retains RSS and exact row parity
  evidence.
- **A.4.6 — Built-in audit maintenance** ✅ *(source; duration qualification
  pending).* The same automatic snapshot-expiry and bounded flat or leveled
  re-clustering passes now visit the optional `query_audit` table with its own
  schema, timestamp sort and bloom columns. Per-table failures remain isolated.
  The regression compares all 14 columns, including nulls and duplicate rows,
  accepts a fresh append after maintenance, checks exact status aggregates, and
  bounds retained snapshots.
  This does not reclaim old `metadata.json` objects; the duration rerun must
  measure total physical growth rather than infer it from snapshot counts.

### A.5 Validation

Add a **sustained-ingest** harness mode: ingest continuously while sampling
`live_data_files`, query p50/p99, and `recluster_files_removed_total`. Success =
`live_files` stays bounded (not monotonically growing) and query latency stays flat
*during* ingest — not just after a settle window.

---

## Part B — 1TB ingest in ≤1 hour

1TB = 2.02 B rows; 1h ⇒ **~560 K rows/s sustained** committed-to-queryable. Current
drain is ~28–90 K/s and degrades. Order: exhaust single-node levers, then scale.

### B.1 Single-node levers (measure each)

- **B.1.1 — Shrink `metadata.json`.** `group_counts` still lives in the snapshot
  summary (~120 MB at 1TB across snapshots); each commit's `load_table` re-reads it.
  Move it to the side object too (like the 2a/2b aggregates already are). Directly
  speeds every commit. *(Highest-ROI, smallest change.)*
- **B.1.2 — Defer heavy footer/index work off the drain write.** Drain writes
  *minimal* L0 Parquet (timestamp-sorted + group-count footer only — cheap); the
  inverted-index Puffin + raw-bloom are built by **compaction** at L1+ (where data
  is consolidated anyway). Removes the per-drain-write index cost from the hot path.
- **B.1.3 — Parallel drain.** Multiple concurrent WAL→Iceberg drain workers (the
  WAL is already per-tenant/segment-sharded). Iceberg optimistic concurrency +
  `update_table_with_base` handle parallel commits; UUID filenames avoid dup-check.
  The decoded-memory corrections in #6744 and #6750 admit uncompressed Arrow
  IPC bytes, not compressed WAL file lengths. The filesystem path applies the
  sum across its workers. The catalog-claim path fetches physical windows with
  concurrent GETs, preflights every fetched frame, and commits decoded-byte
  subgroups with their own exact consumed-proof entries. At the packaged 1Gi
  limit the decoded input target is 128 MiB; the 1024 MiB shipped in-flight
  setting caps that target for larger compactors. One oversized segment is
  admitted alone for progress, so neither value is a hard memory guarantee.
- **B.1.4 — Larger commits.** Raise the drain batch (bytes/segments) to amortize
  the per-commit `load_table` + manifest + catalog cost over more rows. *(Knob
  exists: `SIGLAKE_COMMIT_BATCH_TARGET_MB`, default-on at 32 MiB since round 60;
  the leveled 1TB run bumps it to amortize further.)*
- **B.1.5 — Commit-reload elision** ✅ *shipped as **lever-2*** (round 59,
  AWS-validated): the vendored `iceberg-catalog-sql`
  `Catalog::update_table_with_base` drops the redundant per-commit
  `metadata.json` re-read and tightens the optimistic lock. Nothing further
  needed here.

### B.2 Horizontal scale (if levers fall short)

KEDA already scales ingester + query on saturation. Scale the **drain** the same
way (request-rate / WAL-depth ScaledObject), and size the bench node up
(m6i.16xlarge needs a vCPU-quota bump). Target measured per-worker drain rate ×
workers ≥ 560 K/s.

### B.3 Note

B depends on A: a faster drain produces L0 files faster, which only stays
query-able if compaction keeps up — so continuous leveled compaction (A) is the
prerequisite for sustained high-rate ingest.

---

## Sequencing

1. **A.4.1** concurrent + bounded compaction → 1TB re-run, validate `live_files`
   stays bounded *during* ingest (not just at settle). **← building now.**
2. **B.1.1** move `group_counts` to the side object (commit speedup).
3. **A.4.2** explicit levels; **B.1.2–B.1.5** ingest levers; measure toward 1TB/h.
4. Scale (A.4.4 / B.2) only after single-node levers are exhausted.


## December 2026: resource-aware drain scaling investigation

Status: investigation and experiment specification, 2026-12-08. No adaptive
controller or new deployment default is implemented by this section. The
Hippodrome billion-row baseline remains pinned at `da53c533` while a separately
provisioned machine tests the existing controls. Manager task: 8457.

### What the current code actually does

The filesystem dispatcher in `Compactor::run_once_at` maintains a
`FuturesUnordered` set and continuously tops up completed batches. However,
`SIGLAKE_DRAIN_CONCURRENCY` defaults to **1**, is read at cycle entry, and has no
CPU-utilization feedback. Raising it overlaps asynchronous operations; it does
not make every stage execute on another CPU core.

`commit_batches` performs managed-field carrier mapping and concatenation
synchronously inside that dispatcher. Sorting, inline inverted-index building,
and some Parquet encoding also run inline in the storage future. In contrast,
WAL readers, promotion extraction and aggregate preparation already offload
some work. The mapping/encoding distinction matters: putting several futures
in one set does not parallelize their synchronous sections.

`drain_decoded_budget_bytes` currently computes approximately
`min(operator_ceiling, clamp(memory_limit / 8, 64 MiB, 1 GiB))`. The **1 GiB
upper bound is in the resolver**, not just the default environment setting;
raising `SIGLAKE_DRAIN_INFLIGHT_BUDGET_MB` alone cannot exceed it. Claim selection
then divides this shared target by worker count. On the observed workload a
64-segment batch decodes to about 0.47 GiB. Two workers can retain that batch
size; four or eight workers generally select smaller batches. More workers can
therefore increase files, catalog commits and later compaction work.

The catalog-claim implementation is a separate scheduler. It overlaps segment
GETs (`SIGLAKE_DRAIN_FETCH_CONCURRENCY`, default 16), then processes decoded
subgroups. It does not use the filesystem dispatcher or its worker setting.
Neither a filesystem-mode worker increase nor a local-WAL result demonstrates
fleet scaling. Multiple filesystem drain processes are not the proposed
scale-out mechanism: changing to catalog claims requires the documented WAL
ownership handover and mirrored data.

The combined loop awaits `run_expire_once` before its next drain cycle. In the
billion-row baseline, this path consumed 4,581.90 / 11,105.23 observed loop
seconds (41.3%) at 23:22 UTC. Recent drain groups took 30–33 seconds, followed
by 40–62 seconds in the expiry path. The compactor averaged 0.382 CPU cores
across a 631-second interval on a 16-vCPU machine. These measurements identify
serialization, not exhausted CPU capacity.

`RetireObsoleteStatisticsAction` calls `retained_live_data_file_paths`, which
sequentially reads retained snapshot manifest lists and unique manifests. It
already deduplicates manifest paths within a pass. This is a concrete candidate
for the low-CPU expiry cost; the current stage timer does not prove its share.
The filesystem baseline does not have catalog-claim configuration, so
`compact_acknowledged_proofs` returns immediately there. Do not attribute the
expiry span to that cleanup or to S3 object deletion without further evidence.

### First experiments, before adding a controller

1. Replay identical sealed WAL with fixed filesystem concurrency 1, 2, 4 and 8.
   Hold source revision, schema, indexing, hardware, total memory budget and
   decoded-input budget fixed. Report batch geometry as well as rows/second.
2. Compare the combined role with the existing separate drain/maintenance
   roles, keeping their **combined** memory allowance fixed. Do not claim that
   disabling maintenance altogether is sustainable ingest performance. Separate
   processes have separate internal admission state; equal total cgroup limits
   do not make their decoded-memory gates one shared cross-process semaphore.
   Attribute a split-role result to the deployment as a whole and report its
   observed simultaneous memory use.
3. Time expiry substeps and their object reads. Evaluate bounded concurrent
   manifest reads and safe early exit once every candidate statistics file is
   proved live. Any cache must be bounded and keyed by immutable metadata
   identity; current live files alone cannot justify retiring an index still
   referenced by a retained older snapshot.
4. Move the measured CPU-heavy preparation stages to a bounded worker pool,
   then repeat the same sweep. Offloading alone is not proof of throughput gain.
   Keep decoded memory and the consumed-WAL ownership attached to every child,
   including completed output waiting to be joined.

The local pilot uses a debug build, local files and SQLite, and checks an exact
three-million-row replay (the first source million repeated three times).
It can expose the concurrency mechanism and fragmentation, but supplies no AWS
speedup claim. The separate cloud pilot uses the first original 100 million
rows, a pinned release build, m8gd.4xlarge, Postgres, NVMe WAL and S3. Its trials
fork the same empty catalog/table identities into independent object prefixes
and replay the same sealed WAL. Timed drain completion is distinct from final
layout settlement; exact count and source-derived grouped checks are required
before considering any throughput number. The billion-row head-to-head remains
the final workload qualification.

The completed local pilot ran three balanced-order repetitions per setting:

| Drain workers | Median wall (range), seconds | Median CPU cores | Peak RSS, GiB | Output files |
| --- | --- | --- | --- | --- |
| 1 | 243.92 (243.70–245.28) | 1.082 | 1.882 | 8 |
| 2 | 242.26 (242.21–243.68) | 1.085 | 2.739 | 8 |
| 4 | 242.98 (242.78–247.51) | 1.081 | 2.407 | 16 |

All nine runs passed the exact three-million-row count and full multiset check
of Timestamp, ServiceName, SeverityText and Body. Differences in median time
were below 1%; this experiment does not establish a useful speedup. Four
workers doubled output files and increased live Parquet bytes from 116,561,762
to 118,353,930 (1.54%). Peak RSS is the maximum observed process RSS across the
three repetitions, not a container memory cap. The result supports separating
batch geometry from concurrency and investigating CPU offload before adding
an idle-CPU controller. It does not predict the S3/Postgres release-build result.

An isolated CPU-preparation prototype on `experiment/drain-scaling-20261208`
then replayed the identical sealed WAL in twelve further runs: three repeats
each of prototype concurrency 1/2/4 and a one-worker existing-code control.
The measured prototype revision was `63ceccb`; mapping and concatenation run
in blocking jobs whose input and completed output retain an `AppendWorkGuard`.
No batch-size, decoded-budget, indexing or maintenance setting changed.

| Workers | Existing median wall, seconds | Prototype median wall (range), seconds | Speedup at same worker count | Prototype median CPU cores | Prototype maximum peak RSS, GiB |
| --- | --- | --- | --- | --- | --- |
| 1 | 243.92 | 243.05 (242.50–243.17) | 1.004× | 1.081 | 2.336 |
| 2 | 242.26 | 157.31 (156.73–157.37) | 1.540× | 1.698 | 3.227 |
| 4 | 242.98 | 117.20 (116.89–117.23) | 2.073× | 2.285 | 3.564 |

The repeated one-worker control had a 243.78-second median (242.47–244.48).
All twenty-one local replays passed exact counts and the complete four-field
multiset check. Output geometry stayed identical at each worker count: eight
files for one/two workers and sixteen for four. Offloading makes the existing
worker setting useful in this local mechanism test, at a higher memory peak;
it does not solve the batch-fragmentation or serial-maintenance costs.

The cloud experiment is still required before drawing a production conclusion.
Its first setup used an outdated loader archive without carrier aliases and
was disqualified when source timestamp validation exposed ingestion-time values.
The corrected seed uses the same loader binary as the billion-row baseline;
every sealed WAL header must lie inside the source nanosecond range and the
global bounds must match exactly. Each completed trial also checks stored
microsecond timestamp bounds and the source-derived grouped counts/sums.
Keep the rejected run and all validation errors as evidence, not performance
observations. An unrelated AWS credential-provider timeout during untimed
validation is tracked separately from drain speed.

The corrected AWS fixed-concurrency sweep finished on December 8. Five of six
registered arms passed the pilot's source checks; the eight-worker arm failed
untimed timestamp validation after three credential-signing HTTP 500 responses.
Its observed drain time is retained but excluded from speedup comparisons.

| Baseline mode | Drain wall, seconds | Mean engine CPU cores | Compactor CPU seconds | Live files at observed gate |
| --- | --- | --- | --- | --- |
| Combined, 1 worker, first | 1,154.80 | 0.859 | 990.34 | 262 |
| Combined, 2 workers | 1,024.39 | 0.973 | 995.52 | 262 |
| Combined, 4 workers | 1,136.73 | 0.885 | 1,003.64 | 502 |
| Combined, 1 worker, repeat | 1,160.76 | 0.857 | 993.90 | 262 |
| Separate drain/maintenance, 4 workers | 1,013.40 | 1.575 | 1,593.50 | 374 |

The one-worker controls differ by 0.52%. Relative to their median, two workers
improved throughput by 13.0%; four combined workers improved it by only 1.9%.
The four-worker batch median shrank from 482.83 to 249.70 MiB decoded, with
91.6% more files and higher observed expiry time. More configured workers did
not translate into more CPU use in the combined role.

Separating roles improved throughput by 14.2% over the one-worker median, but
used about 61% more compactor CPU work. Its sampled simultaneous container
memory peak was 9.12 GiB, versus 2.45–2.51 GiB in the one-worker controls.
Combined trials had a 40 GiB compactor limit; split roles had 28 GiB for drain
and 12 GiB for maintenance. The internal decoded-admission budgets are separate
per process, not a single shared budget. Separate maintenance also rewrote
files before the drain gate, so its 374-file layout is not an append-only
geometry comparison. Each non-control setting has only one cloud repetition.

These timings cover a preloaded WAL through committed rows and pending-zero,
including process startup, but exclude client ingestion and final compaction
settlement. The query server was stopped throughout measured draining. The
split arm needed one permitted credential-only retry during untimed timestamp
validation; all attempts remain recorded. This cloud baseline supports the
CPU-offload experiment, not a default-concurrency increase. The registered
follow-up uses the final owned-guard prototype, ARM release qualification and
interleaved two-worker controls on the same host and sealed seed.

The full-load capture at 968.86 million committed rows records 15,861.52
seconds of expiry against 27,524.16 completed loop seconds (57.6%). Since the
earlier 539.86-million-row capture, the increments are 11,279.62 and 16,418.93
seconds respectively (68.7%). These are nested wall timers, not CPU shares.
They show why the smaller replay's CPU improvement cannot be extrapolated to
the whole load; faster draining also changes the frequency of maintenance.

The next metadata experiment should keep the retention policy fixed:

- Reuse S3 operators within one immutable storage configuration and credential
  identity. The existing signer caches credentials, but constructing a new
  operator for each storage operation creates a new signer. Qualify expiration,
  refresh failures, aliases, endpoint isolation and serialization before raising
  metadata request concurrency.
- Cache bounded, immutable manifest contents or their alive-file sets, keyed by
  table/storage identity and immutable object identity. Do not cache a table's
  mutable union of reachable files across commits. Recompute that union from
  the refreshed retained-snapshot set on every transaction retry.
- Deduplicate requests and bound concurrent manifest-list/manifest reads. A
  partial traversal or read failure must never become proof that an index is
  obsolete. A fast path may stop once all candidate statistics are proved live;
  retirement still requires examining every relevant retained reference.
- Test retained old snapshots, mixed live/retired statistics, unknown blob
  formats, missing properties, concurrent commits and failed reads. Measure
  metadata requests, provider loads, wall time, memory and retry counts against
  the identical frozen history. Then qualify total load-to-settlement time.

The full billion-row run exposes another metadata bottleneck after draining.
The first five completed rewrite transactions spent 444.94 seconds inside
`Transaction::commit`, excluding time waiting for the shared table commit
semaphore. Source inspection shows that each removal rewrite serially loads
all manifests in the current snapshot, even when the bin removes only three
to six data files. Other merge workers queue behind that commit. This is a
source-confirmed mechanism, not a measured attribution of every request.

Extend the metadata experiment to rewrite commits: reuse operators first,
share a bounded cache of immutable manifests, and qualify bounded concurrent
reads while retaining the proof that every requested removal was live on the
refreshed transaction base. Consider grouping nonoverlapping completed bins
into a single transaction only with explicit conflict/retry and row-conservation
tests. Measure semaphore wait separately from commit work. More merge workers
alone cannot parallelize a serialized full-manifest walk.

The first ARM CPU-offload arm with one worker passed the 100-million-row source
checks in 1,170.75 seconds, with 262 live files. This does not establish a speed
improvement over the original one-worker controls. Cgroup peak memory was
6.39 GiB versus 2.81 GiB in the first control. At completed-cycle boundaries,
median allocator resident memory was 4,590.63 MiB versus 1,377.06 MiB, while
live allocated memory was only about 15 versus 13 MiB. Cgroup memory includes
file cache; allocator resident memory is a separate observation, not RSS.

This introduces a memory qualification requirement before any adaptive rollout.
Investigate whether worker reuse, arena retention or delayed decay explains
the additional residency. Compare a bounded dedicated preparation pool and
allocator background reclamation in separate registered experiments, changing
one factor at a time. Preserve ownership through cancellation and measure
actual cgroup pressure, allocator allocated/active/resident bytes and CPU cost.
The existing constrained decoded-work handoff reclamation is not a universal
peak-memory bound. Do not interpret available decoded-byte permits as proof
that enough process memory remains for another worker.

The first two-worker ARM prototype arm completed the same source checks in
757.68 seconds versus 1,022.37 for its interleaved two-worker control: 34.9%
higher committed throughput. Compactor CPU work was 1,020.86 versus 1,000.22
seconds (2.1% more); mean engine CPU rose from 0.979 to 1.349 cores. Both
produced 262 files. Cgroup peak memory rose from 3.53 to 7.28 GiB. The second
control and prototype repetition remain pending, so this is preliminary.

A useful next experiment separates preparation parallelism from append-batch
concurrency: map independent source segments within a batch on a bounded CPU
pool, then concatenate and commit the original-sized batch. That may use spare
cores without dividing the decoded budget into smaller output files. Preserve
input order/schema, charge all retained input and prepared output until every
child releases ownership, and bound queued jobs as well as active workers.
Compare fixed outer batch concurrency with several inner preparation widths;
do not change batch width and CPU width together. Measure allocator residency
and deferred compaction work, not just current rows/second. This design has
not been implemented or measured.

### Completed CPU preparation cloud comparison

All six registered CPU-study arms completed the same 100-million-row replay
and source checks on the independent m8gd.4xlarge host. Both repeated controls
and both two-worker prototype runs produced 262 files. The measurements exclude
client ingestion and final compaction, and the source count/grouped sums and
timestamp bounds are not a full row-multiset or 57-query qualification.

| Configuration | Drain seconds | Mean engine cores | Compactor cgroup peak GiB | Live files |
|---|---:|---:|---:|---:|
| Baseline, two workers, repeat A | 1,022.37 | 0.979 | 3.53 | 262 |
| Baseline, two workers, repeat B | 1,018.34 | 0.979 | 3.52 | 262 |
| CPU preparation, one worker | 1,170.75 | 0.875 | 6.39 | 262 |
| CPU preparation, two workers, repeat A | 757.68 | 1.349 | 7.28 | 262 |
| CPU preparation, two workers, repeat B | 759.69 | 1.346 | 7.08 | 262 |
| CPU preparation, four workers | 639.28 | 1.604 | 6.59 | 502 |

Two-worker medians are 1,020.35 versus 758.68 seconds: **34.5% higher drain
throughput**, with roughly 2.3% more compactor CPU work and the same file count.
Median cgroup peak doubles from 3.52 to 7.18 GiB; it includes file cache and is
not equivalent to anonymous RSS. The four-worker result is faster but divides
the decoded budget into smaller batches and produces 91.6% more files. These
short replay results cannot establish the full-load settlement improvement;
late-history expiry and serialized rewrite commits remain separate bottlenecks.
No OOM or poisoned segments were observed. Untimed credential retries remain in
the evidence; two repetitions do not support statistical-significance claims.

The next CPU experiment should keep batch geometry fixed and compare a bounded
dedicated preparation pool with the existing shared blocking pool. Source shows
WAL reads and preparation both use Tokio `spawn_blocking`; a batch can submit
64 read jobs. Preparation moving among those workers/allocator arenas is a
plausible retention mechanism, not a proven cause. Instrument worker reuse,
active/queued jobs and allocator allocated/active/resident bytes, alongside
cgroup memory pressure. Test background reclamation separately. Preserve owned
input and output admission across cancellation. This evidence supports further
opt-in qualification; it does not justify an adaptive controller or new default.

Artifacts: manager investigation `20261207-hippodrome/drain-cloud/analysis-cpu-final/`
contains per-arm CSV/JSON and resource summaries; `plots-cpu-final/` contains PNG
and SVG comparisons. All six original archives are retained. Deployed source is
baseline `da53c53` plus the compactor-only patch from `c321462`, with the source
and image hashes recorded in the study registration.

### Proposed adaptive policy

Start with an opt-in mode and an explicit maximum. Preserve fixed-concurrency
configuration as an override. Use **backlog/freshness and measured throughput**
as the objective; spare CPU is an opportunity signal, not an instruction to
keep adding workers.

- Resolve usable CPU from affinity/cpuset and container quota, rather than the
  host's physical core count. Sample CPU use and throttling, current/peak memory,
  memory pressure, decoded admission, object-store waits, catalog conflicts,
  completed rows and oldest pending age. Missing or stale samples hold the
  target rather than being interpreted as idle resources.
- Keep a stable per-batch decoded target. Choose worker count separately from
  batch size so each probe changes one dimension. A later resource-derived
  memory ceiling must reserve space for encoding, indexing, caches and
  maintenance; replacing the current 1 GiB clamp needs explicit qualification.
- When backlog persists, resources have headroom and there is no elevated
  pressure/error signal, probe one additional worker. Allow the probe to finish
  enough comparable batches; retain it only if committed throughput improves
  without materially worsening memory, retries, file count or query freshness.
  Use hysteresis and a cooldown. Thresholds such as a 30-second observation
  window or a 5% gain are experiment parameters, not established defaults.
- Reduce the target on pressure, CPU throttling, sustained commit contention,
  stalled progress or diminishing throughput. Let existing work finish;
  shrinking concurrency must not abandon a claimed WAL batch. At an empty
  backlog, return toward the minimum.
- Bound CPU workers, asynchronous I/O and catalog commits separately. Give
  tenants/indexes fair admission. A busy table must not monopolize the queue,
  and nested per-segment readers must not multiply into an unbounded pool.

Admission must use owned byte permits spanning the **real allocation lifetime**,
not merely the lifetime of an async future. `spawn_blocking` work can outlive a
cancelled parent. Preserve the existing `DecodedWorkLease`/`AppendWorkGuard`
semantics and extend them to any new worker/output queues; do not release input
budget while detached work retains it. The existing oversized-segment exception
is not a hard peak-memory guarantee and must remain visible in the controller's
contract. Keep the packaged 1 GiB shared drain/recluster gate intact.

### Acceptance and rollout

First establish a useful fixed setting; then compare adaptive scheduling with
that setting under low/high backlog, bursty ingestion, constrained CPU/memory,
slow S3 and catalog contention. A higher CPU percentage is insufficient. Record
acknowledged-to-committed latency, settled load wall time, rows/CPU-second,
occupied-node cost, peak memory, object requests/bytes, catalog retries,
files/committed-row, compaction work and concurrent query latency.

Correctness gates include exact source counts and aggregates, concurrent
same-table commits, mixed schemas/indexes, table recreation, failure/retry,
restart recovery and cancellation while a blocking child holds memory. Query
answers must remain correct across WAL/committed transitions and after
compaction. No OOM, stranded claim or false proof retirement is acceptable.
Promote a default only after the representative full workload and sustained
mixed-load qualification, not from the fastest short pilot.

### Parallel preparation for filesystem drain

Setting `SIGLAKE_DRAIN_PARALLEL_PREPARE=1` moves carrier mapping and Arrow
concatenation to blocking workers for batches with a decoded-memory permit.
The worker holds that permit through cancellation and until its output passes
to the writer. The default runs preparation inline. The 100-million-row
two-worker trial raised committed throughput by 34.9% and raised sampled peak
memory from 3.11 GiB to 6.32 GiB. Final compaction and primary object-storage
durability are measured separately in the release benchmark.
