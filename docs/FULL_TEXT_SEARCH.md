# Full-text search

Siglake searches analyzed tokens through SQL. Combine text predicates with
ordinary timestamp, service and attribute filters. These predicates are distinct
from substring `LIKE` and regular-expression matching.

```sql
SELECT timestamp, raw
FROM events
WHERE match_terms(raw, 'connection refused')
ORDER BY timestamp DESC
LIMIT 20;
```

| Function | Meaning |
| --- | --- |
| `match_terms(text, query)` / `match(text, query)` | Every analyzed query token occurs in the analyzed text. |
| `match_any(text, query)` | At least one analyzed query token occurs. |
| `match_phrase(text, query)` | Query tokens occur next to one another, in order, in the analyzed text. |
| `match_prefix(text, query)` | A text token starts with at least one analyzed query token. |
| `search(query)` | Rewrite to `match_terms` over configured default search fields, ORed together. All query tokens must occur in one field. |

`search()` requires supported single-table WHERE shapes and configured
`default_search_fields`; it does not provide a Lucene query-string grammar.
CTEs, joins and subqueries are outside that rewrite's supported domain.
`match_prefix` is token-prefix matching, not phrase-prefix or wildcard syntax.
There is no phrase slop parameter or relevance score. Use explicit ordering
when order matters.

## Measure proximity between two words (0.5.0)

`word_pair_distance(text, first, second)` returns the minimum positional
displacement from an adjacent, ordered pair of literal words. Adjacent words
in order have distance zero. Each intervening word adds one. Reversing the
pair adds two. Both matches must occupy distinct positions. A missing pair
or null input produces SQL NULL. The function compares case-folded words
using Unicode lowercase and counts every alphanumeric word, including
one-character words, through the end of the string.

```sql
SELECT count(*) FROM logs WHERE word_pair_distance(body, 'failed', 'order') <= 2;
```

## Score term and phrase matches

SQL can rank rows by relevance using statistics from the same table snapshot.
`text_frequency(body, 'payment failed')` counts adjacent, case-folded word
sequences across the entire body, including overlapping matches.
`text_token_count(body)` returns the number of Unicode alphanumeric words.
Both preserve SQL NULL for a missing body.

`bm25_idf(document_frequency, document_count)` calculates the inverse document
frequency. `bm25_score(frequency, document_length, average_length, weight)`
returns the BM25 contribution with k1 = 1.2 and b = 0.75. For a phrase, use its
occurrence count and the sum of its constituent term weights. Add contributions
for matching clauses after applying the query's inclusion and exclusion rules.
Supply a document length of 1 when the field was indexed without length norms.
Use a consistent statistics scope for all scored rows.

```sql
WITH docs AS (
  SELECT id, text_token_count(body) AS dl, text_frequency(body, 'payment') AS tf
  FROM events
), corpus AS (
  SELECT count(*) AS n, count(*) FILTER (WHERE tf > 0) AS df,
         avg(coalesce(dl, 0)) AS avgdl
  FROM docs
)
SELECT id, bm25_score(tf, dl, avgdl, bm25_idf(df, n)) AS score
FROM docs CROSS JOIN corpus
WHERE tf > 0
ORDER BY score DESC, id
LIMIT 100;
```

## Inspect an analyzer (0.5.0)

`search_analyze(text, analyzer)` returns a UTF-8 JSON string describing the
existing analyzer's output. Both arguments must be non-null constant strings;
the function is for inspecting a query or sample, not bulk column processing.

```sql
SELECT search_analyze('ERROR terror err-or a ab abc', 'default');
```

```json
{
  "analyzer": "default",
  "tokens": ["error", "terror", "err", "abc"],
  "truncated": false,
  "token_limit": 64
}
```

The text limit is 16,384 UTF-8 bytes, checked before token allocation. The
analyzer name is limited to 32 bytes; `default`, `raw` and `stem` are accepted
case-insensitively with surrounding whitespace ignored. Unknown names, NULLs,
row-dependent inputs and oversized values are errors. Diagnostics do not echo input
text in their own error messages. Input limits apply to this inspection
function; they do not change ingestion or existing matching limits.

`truncated` means additional eligible tokens were excluded by the first-64
prefix. It does **not** describe dropped short words, punctuation or non-ASCII
characters, nor prove index coverage, freshness or completeness of search
results. With `raw`, `token_limit` is JSON null and `truncated` is false.
The return value is a JSON string inside a SQL result, not a new HTTP endpoint.

Choose the analyzer from the target field's mapping. `search_analyze` uses the
explicit argument and does not inspect a table or infer a field's analyzer.
Normal match predicates use the field's tokenizer metadata, defaulting to
`default` when no recognized tokenizer metadata is available.

## Current analyzer contract

| Analyzer | Behavior |
| --- | --- |
| `default` | Split at non-ASCII-alphanumeric characters, keep pieces of at least three bytes, lowercase ASCII, and retain the first 64 eligible tokens in order, including repeats. |
| `raw` | Keep the entire input as one token and lowercase ASCII. Punctuation, spaces and non-ASCII characters remain. This is not case-sensitive byte equality. |
| `stem` | Select the same first-64 prefix as `default`, then apply the existing guarded English suffix rules. This is limited suffix processing, not a multilingual analyzer. |

Examples pin details that matter when interpreting a query:

- `error` does not token-match `terror`; `match_prefix` has separate semantics.
- `a`, `ab`, Chinese-only text and emoji yield no `default` tokens.
- `CAFÉ café café` yields `caf`, `caf`, `cafe` under `default`: there is no
  Unicode normalization or Unicode word segmentation.
- `running boxes gas was` yields `runn`, `box`, `gas`, `was` under `stem`.
- Phrase adjacency is measured after tokenization: short discarded words do
  not preserve a gap. It does not necessarily mean contiguous original text.
- The cap applies to documents **and queries**. A target occurring only after
  the first 64 eligible document tokens does not match today. An overlong query
  also uses its first 64 tokens. Inspection makes that truncation observable;
  it does not remove it or introduce new search semantics.
- An empty analyzed query is refused by match functions. The legacy `raw`
  analyzer is an exception: even empty input produces one empty token. NULL
  document cells evaluate false; query NULLs are not valid search inputs.

## Indexing and fresh data

Existing indexes prune candidate rows; residual predicates determine exact
matches. A phrase candidate set is not positional proof. Missing or unusable
acceleration must preserve the matching contract through the ordinary path.
Mapped text fields use their declared tokenizer and field-specific postings
for eligible match predicates. The 0.5.0 planner fix removes an accidental
binding to the legacy `raw` field; an HTTP regression checks actual scan-row
reduction as well as correct answers, including mixed-field AND/OR predicates.
Mapped-field `LIKE` keeps the scan path: whole-string substring matching can
see text beyond the legacy index's 64-token prefix. Indexing policy and sidecar
formats are unchanged; end-to-end latency still requires benchmark qualification.

Freshly acknowledged ingestion is not a search-visibility promise. The WAL
union admits only expressions whose allocation is bounded; current text-match
UDF filters are outside that admission whitelist and retain the committed-only
fallback. Their rows become searchable after drain commits them. Other WAL
ownership, capacity and corruption refusals can also select committed data.
See [limitations](LIMITATIONS.md) for those boundaries. Analyzer inspection
does not query storage and cannot certify that a particular row is searchable.

The [0.5.0 implementation plan](PLAN_full_text_search_0.5.0.md) tracks the
versioned complete analyzer, bounded WAL matching and storage qualification.

## Configuring a mapped index

Declare the event clock, searchable text, and dimensions on each index. The
same writer and query server can serve indexes with different field names
and column orders. For example, a manufacturing log index can use this mapping.

```json
{
  "index_id": "plant-log",
  "doc_mapping": {
    "timestamp_field": "ObservedAt",
    "default_search_fields": ["Detail"],
    "tag_fields": ["Cell", "Priority"],
    "field_mappings": [
      {"name": "Cell", "type": "text", "tokenizer": "raw"},
      {"name": "Detail", "type": "text", "tokenizer": "default"},
      {"name": "Priority", "type": "long"},
      {"name": "ObservedAt", "type": "datetime", "required": true}
    ]
  }
}
```

On indexed files, positional postings belong to each tokenized field. Joint
term summaries use up to three declared text tags, in tag order, plus the
event clock. An exact histogram or window count must prove which clock it
covers. A second datetime column can have a different distribution. When
metadata cannot prove the answer, the query reads the underlying data.

For unordered result pages, the writer can store samples of physical rows.
Enable `SIGLAKE_PREVIEW_READS=1` for readers and for writers that should
build the samples, or set `SIGLAKE_PREVIEW_WRITES` explicitly on writers.
The projection takes the event clock first, then default search fields,
eligible tags, and remaining tokenized text, up to eight fields. Up to three
projected string or integer tags provide sample diversity. Extra fields and
selective predicates can require reading data pages. New samples and
summaries appear as files are written or compacted.

With `SIGLAKE_PARQUET_AUTO_STRING_ENCODING=1` on a writer, text and JSON
columns keep their dictionaries. For row groups whose dictionary fills, the
writer compares compressed samples using the two fallback encodings, plain
and delta byte array. The trial covers at most 4,096 rows and 128 KiB of input per column,
with 1 MiB of input shared across the writer's trials. Plain encoding must
save at least 128 bytes and 5 percent. The first batch can differ from later
rows, so the estimate can vary across files. To pin the physical choice,
set `doc_mapping.parquet_plain_string_fields` on that index. An explicit
empty list retains dictionary encoding across its strings.


## Physical coverage and cold reads

The managed table mapping identifies the search, timestamp and tag fields.
The positional writer and frequent phrase summaries are separate opt-in features.
Enable positional writes with `SIGLAKE_POSITIONAL_INDEX_WRITES=1` and phrase
summaries with `SIGLAKE_POSITIONAL_PHRASE_SUMMARIES=1` on writers configured
for segmented indexing. Readers use `SIGLAKE_POSITIONAL_INDEX_ONLY=1` for the
positional count path. Capture writer and reader settings with the workload.

For an eligible exact count the reader combines file-level answers. When a
file has a stored count for the phrase, it contributes that count. Remaining
files can use positions and their snapshot-bound layout descriptor, including
descriptors stored in packed statistics. Files without a usable index may need
a projected Parquet scan of the original predicate. Queries with unsupported
predicates or delete coverage can take the ordinary SQL path. An explain plan
and query statistics provide execution context. Origin reads distinguish
Parquet data, manifests and index metadata.

The phrase writer samples up to 4,096 rows from the first populated group and
chooses repeated sequences two to eight words long. Its per-length entry
limits differ. A stable, repeated template can yield exact counts from a few
metadata reads. New vocabulary later in a file, free-form prompts and many
small files can require considerably more reads. Enable the profile after
measuring its write cost, retained metadata and cold queries on representative
data. Its latency on a settled single-client log table does not predict
concurrent OTLP ingest or arbitrary text search.
