# Full-text search — 0.5.0 development

Started 5 December 2026 on `release/0.5.0`, based on main `42dc394`.
This is an implementation branch, not a release declaration. Package versions
remain unchanged until the release scope and qualification are complete.

Manager tasks: #8432 owns the first slice; #8433 tracks WAL admission, #8434
the complete versioned analyzer, and #8435 discovery/storage qualification.

The direction is native SQL search over Siglake's existing storage. Preserve
existing analyzer and index semantics while making them discoverable. A new
analyzer must be explicit and versioned; changing tokenization under existing
index metadata can silently omit matching rows.

## First slice: analyzer inspection and semantic baseline

- Implement `search_analyze(text, analyzer)` in the existing SQL function
  registry, using the canonical tokenizer and a bounded diagnostic input.
- Expose legacy token truncation without changing matching/indexed bytes.
- Pin independently specified examples for punctuation, case, Unicode,
  short words, raw/empty input, stemming and the 63/64/65-token boundary.
- Verify SQL execution, argument refusals and unchanged legacy matching.
- Publish [the search reference](FULL_TEXT_SEARCH.md), including the actual
  committed-only text-filter limitation on the WAL path.

The first slice also tests authenticated local/transparent SQL HTTP routing
in process. It does not qualify distributed delivery, indexed-versus-scan
equivalence, fresh text matching, a new analyzer, or search latency.

## Mapped-field pruning repair (7 December, #8453)

Hippodrome preparation found that planner extraction started with the reader's
legacy `raw` binding, preventing mapped fields such as `Body` from using their
postings. Extraction now starts unbound and retains one consistent field per
hint; the reader's legacy default stays compatible. The regression reproduces
correct answers with a full scan before the fix and verifies scan reduction
after it, plus phrase residuals, stemming, legacy fields and mixed-field AND/OR.
Mapped `LIKE` remains on the scan path, including matches after token 64.

This repair is separate from the frozen Hippodrome baseline. Its full-corpus
latency and storage qualification remain pending; the analyzer, WAL and
migration work below is still required.

## Next: visibility and complete versioned analysis

1. Define bounded allocation admission for text-match filters over sealed WAL
   batches, including query token preparation and document verification.
   Prove stored-only, WAL-only and mixed results against independent expected
   row identities, before and after drain. Preserve owner/deletion isolation,
   exact consumed-segment exclusion and refusal behavior.
2. Specify an opt-in analyzer that processes all accepted content, including
   Unicode and query-size policy. Existing analyzer names keep their current
   behavior. Decide byte/token ceilings and explicit refusal semantics before
   implementing the new evaluator.
3. Carry analyzer identity/version through field metadata, index sidecars and
   cache keys. Mixed legacy/new/unindexed files must use a correct evaluator
   or explicitly refuse; incompatible indexes must never prove absence.
4. Add field/default-search discovery and plan/response metadata describing
   actual analyzer, acceleration and visibility/degradation. Capabilities
   must reflect the selected table and execution, not only function presence.

## Then: native index and release qualification

Qualify scan and indexed row identities/counts across multiple row groups,
missing/corrupt indexes, retained snapshots, compaction, backfill, deletion and
analyzer migration. Include cancellation, memory admission, prefix fan-out and
multi-tenant contention. Run HTTP and distributed-query parity on the exact
candidate. Use the same corpus and snapshot/WAL generation for comparisons.

Measure newest-first and rare-term workloads with explicit cache states,
memory/storage/request costs and indexing overhead. Enable acceleration only
where correctness and resource gates pass. Remote provider runs are separate
from local tests. Do not import historical benchmark numbers as new results.

Phrase positions, proximity, BM25, highlighting, fuzzy search and a Tantivy
sidecar remain later decisions driven by measured requirements. Quickwit is
not introduced as a second authoritative store.

## Ingestion and search qualification for 0.5.0

The one-billion-row load took 68,469.91 seconds from the archived start through
confirmed final compaction. The matched-precision target is 2,454.24 seconds
on 16 vCPUs and 64 GiB. The compacted baseline contains 530 Parquet files and
no published Body postings. Its first 14 count queries produced 18 correct
responses, 23 timeouts and one error across 42 attempts.

| Work | Qualification |
| --- | --- |
| Publish mapped Arrow batches into object-backed Iceberg tables. Charge reading, mapping, staging, indexing and publication to the load. | Query all source rows after discarding the ingest process and staging files. Replay the same and partially overlapping units. Verify exact multiplicities, residual values and table identity across retries. |
| Preserve sorted input when actual values satisfy the declared order. Group contiguous units to approach final file size during the first write. | Record final file sizes, temporal overlap, rewritten rows and bytes, commit retries, and time until a subsequent clean compaction pass. Repeat with unordered input and batches spanning partition boundaries. |
| Share S3 transports and signers per configuration, and avoid opening manifests with proven-disjoint file membership. Reuse immutable liveness information during expiry. | Measure requests, bytes, commit wait, retained history, late-arriving appends, expiring credentials and unrelated table incarnations. |
| Publish bounded Body postings with the snapshot for both append and rewrite. Selective reads fetch the blocks required by the query. | Census every live data file and its index coverage. Check each answer against the source, including phrase boundaries, exact counts and timestamp ties. Measure query latency, GETs, bytes, memory and CPU for each workload. |
| Attribute CPU time and memory to the adapter, engine and catalog. Bound preparation, writer jobs and staging separately. | Compare matched 1M, 100M and then independent 1B runs. Record spill, cgroup memory peaks and compaction work during ingest and after the last acknowledgment. |

Release qualification uses the original input file and a declared timestamp
precision. The timed load starts before source conversion. Record last
acknowledgment, visibility of all rows, last layout change and confirmed
quiescence separately. Sampled peaks, current live bytes, total physical bytes
including history, object counts and modeled costs retain their units and scope.

For queries, record every cold and hot attempt, comparison settings, cache
resets and source validation. Use all 57 comparison queries across three
rounds with three attempts each. Preserve each timeout, error and incorrect
answer. Report latency for individual queries alongside geometric means.
Compare a candidate against a reference measured at the same scale, precision
and resource limit. Bounds such as zero errors and full source coverage
require equality. Report unavailable counters and unmeasured workloads
explicitly.

The published per-query measurements also cover 20 workloads outside the
57-query aggregate. One counts pairs of terms at a specified phrase slop.
Nineteen rank the top 100 matches by relevance, including Boolean, phrase,
prefix and regular-expression filters. Measure these in a separate comparison
group. Register an independent position and ranking oracle, including term
frequency, document length, corpus statistics, ties, and row multiplicities.
All 77 workloads with published reference timings contribute to the
per-workload release assessment. Keep the 15 without timings visible in the
92-query registry.
