# Design: metric sample table layout

Status: **declared for 0.6.0.** This slice declares schemas, batch builders,
partitioning, and sort order. It does not create or register a table and does
not add an ingest or query route.

Metric identity is stored in the series registry. Sample rows carry the
16-byte `series_key` plus `metric_name`; the name remains available for common
predicates and dictionary encoding. The Iceberg namespace supplies tenancy, so
none of these tables has a tenant column.

## Schemas

Every top-level field has the `PARQUET:field_id` shown below. `timestamp` is a
required microsecond UTC timestamp computed by flooring the point's OTLP
nanoseconds. The required `timestamp_ns` sibling retains that value verbatim.
List elements have separate Iceberg field ids after the top-level range.

### `metric_points`

| field id | column | Arrow type | required | meaning |
|---:|---|---|:---:|---|
| 1 | `timestamp` | timestamp microsecond UTC | yes | point time, floored from nanoseconds |
| 2 | `timestamp_ns` | Int64 | yes | point `time_unix_nano` verbatim |
| 3 | `series_key` | FixedSizeBinary(16) | yes | canonical series key |
| 4 | `metric_name` | Utf8 | yes | metric name |
| 5 | `start_time_ns` | Int64 | no | start time; OTLP zero is null |
| 6 | `value_int` | Int64 | no | integer gauge or sum value |
| 7 | `value_double` | Float64 | no | double gauge or sum value |
| 8 | `flags` | Int32 | yes | raw OTLP data-point flags; bit 1 means no recorded value |

Exactly one value column is set. Integer samples are not promoted to double.

### `metric_histograms`

| field id | column | Arrow type | required | meaning |
|---:|---|---|:---:|---|
| 1 | `timestamp` | timestamp microsecond UTC | yes | point time, floored from nanoseconds |
| 2 | `timestamp_ns` | Int64 | yes | point `time_unix_nano` verbatim |
| 3 | `series_key` | FixedSizeBinary(16) | yes | canonical series key |
| 4 | `metric_name` | Utf8 | yes | metric name |
| 5 | `start_time_ns` | Int64 | no | start time; OTLP zero is null |
| 6 | `kind` | Int32 | yes | 1 explicit, 2 exponential, 3 summary |
| 7 | `count` | Int64 | yes | sample count |
| 8 | `sum` | Float64 | no | sample sum |
| 9 | `min` | Float64 | no | explicit or exponential minimum |
| 10 | `max` | Float64 | no | explicit or exponential maximum |
| 11 | `explicit_bounds` | List\<Float64\> | no | explicit histogram bounds |
| 12 | `bucket_counts` | List\<Int64\> | no | explicit histogram bucket counts |
| 13 | `scale` | Int32 | no | exponential histogram scale |
| 14 | `zero_count` | Int64 | no | exponential zero count |
| 15 | `zero_threshold` | Float64 | no | exponential zero threshold |
| 16 | `positive_offset` | Int32 | no | positive bucket offset |
| 17 | `positive_counts` | List\<Int64\> | no | positive bucket counts |
| 18 | `negative_offset` | Int32 | no | negative bucket offset |
| 19 | `negative_counts` | List\<Int64\> | no | negative bucket counts |
| 20 | `quantiles` | List\<Float64\> | no | summary quantiles |
| 21 | `quantile_values` | List\<Float64\> | no | summary quantile values |
| 22 | `flags` | Int32 | yes | raw OTLP data-point flags; bit 1 means no recorded value |

Columns belonging to another `kind` are null. Counts use signed Int64 because
the Iceberg Arrow converter refuses UInt64. Bounds remain lists in this slice;
a bounds dictionary is deferred until repeated-layout measurements justify its
extra registry and join cost. The list element field ids are 23 through 28 in
column order: `explicit_bounds`, `bucket_counts`, `positive_counts`,
`negative_counts`, `quantiles`, and `quantile_values`.

### `metric_exemplars`

| field id | column | Arrow type | required | meaning |
|---:|---|---|:---:|---|
| 1 | `timestamp` | timestamp microsecond UTC | yes | exemplar time, floored from nanoseconds |
| 2 | `timestamp_ns` | Int64 | yes | exemplar time verbatim |
| 3 | `series_key` | FixedSizeBinary(16) | yes | canonical series key |
| 4 | `metric_name` | Utf8 | yes | metric name |
| 5 | `point_timestamp_ns` | Int64 | yes | timestamp of the point carrying the exemplar |
| 6 | `value_int` | Int64 | no | integer exemplar value |
| 7 | `value_double` | Float64 | no | double exemplar value |
| 8 | `trace_id` | FixedSizeBinary(16) | no | trace correlation id |
| 9 | `span_id` | FixedSizeBinary(8) | no | span correlation id |
| 10 | `filtered_attributes` | Utf8 | no | JSON object, following the `events.attributes` convention |

Trace and span ids belong to the exemplar row and never enter series identity.

## Partition spec

All three tables use:

```text
day(timestamp) AS day_ts
bucket[8](series_key) AS series_bucket
```

Eight buckets cap one flush at eight files for each day it touches. That count
must be requalified under #8471's churn workload before it changes. Equality
and `IN` predicates on a series key project to one or more bucket values, so
manifests can discard unrelated buckets.

## Sort order

All three tables declare ascending, identity, nulls-last order on:

```text
series_key, timestamp, timestamp_ns
```

Putting `series_key` first keeps one series in a contiguous range. A series
range read first prunes to one bucket through manifests, then uses
`series_key` row-group min/max values to retain a small set of row groups. A
time-led order would spread that series across every row group.

Two existing timestamp-order optimizations decline these tables:

- The compactor's streaming merge requires a timestamp lead. Its
  `declared_timestamp_merge_direction` check refuses a series-led order, so
  metric tables use read-concat-rewrite reclustering until a series-aware merge
  exists.
- Ordered-browse early stop requires scan output ordered by time.
  `scan_output_ordering` refuses the series-led declaration, so metric browse
  queries use the ordinary scan path.

Both are capability refusals with an existing correct fallback, not write or
query errors.

## Later slices

The following 0.6.0 slices own runtime behavior:

- table creation and SQL registration beside the query server's `BUILT_IN`
  table list;
- the metric WAL directory and recent/persisted union, following
  `UnionEventsProvider`;
- reset-aware rate and merged-bucket distribution functions registered under
  `register_udfs`;
- exemplar joins to metric points and traces.
