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
