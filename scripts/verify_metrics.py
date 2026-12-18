#!/usr/bin/env python3
"""Check a siglake metrics table from outside, against what the generator counted.

    verify_metrics.py <table location> <summary.json>

The summary is what `siglake gen-metrics --summary` wrote for the payload
file the table was loaded from. The table is read with DuckDB's Iceberg
reader, which shares no code with siglake. Prints one JSON line: each check,
and what was read.
"""
import json
import sys
import time

import duckdb

location = sys.argv[1].rstrip("/")
said = json.load(open(sys.argv[2]))
out = {"location": location, "shape": "metrics"}

con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
if location.startswith("s3://"):
    con.execute("CREATE SECRET (TYPE S3, PROVIDER credential_chain, REGION 'us-west-2')")
    hint = con.execute(f"SELECT content FROM read_text('{location}/metadata/version-hint.text')").fetchone()[0]
else:
    hint = open(f"{location}/metadata/version-hint.text").read()
version = int(hint.strip())
metadata = f"{location}/metadata/v{version}.metadata.json"
out["metadata_version"] = version
T = f"iceberg_scan('{metadata}')"

started = time.time()
columns = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM {T}").fetchall()}
out["columns"] = len(columns)
out["types"] = {name: columns.get(name) for name in ("value_double", "is_monotonic", "bucket_counts", "explicit_bounds", "exemplars", "point_attributes")}
out["data_files"] = con.execute(f"SELECT count(*) FROM iceberg_metadata('{metadata}') WHERE status <> 'DELETED'").fetchone()[0]

row = con.execute(
    f"""SELECT count(*), min(timestamp_ns), max(timestamp_ns),
               count(value_int), sum(value_int)::HUGEINT, count(value_double),
               sum(count)::HUGEINT, sum(list_sum(bucket_counts))::HUGEINT, sum(list_sum(positive_counts))::HUGEINT,
               sum(len(quantile_values)), sum(len(exemplars)),
               count(DISTINCT resource_attributes['service.instance.id']),
               count(*) FILTER (epoch_us(timestamp) <> timestamp_ns // 1000),
               count(*) FILTER (resource_attributes['service.name'] <> service_name OR scope_name = ''),
               count(*) FILTER (metric_type IN ('gauge', 'sum') AND (value_int IS NULL) = (value_double IS NULL)),
               count(*) FILTER (metric_type NOT IN ('gauge', 'sum') AND (value_int IS NOT NULL OR value_double IS NOT NULL)),
               count(*) FILTER (metric_type IN ('gauge', 'sum') AND (count IS NOT NULL OR sum IS NOT NULL OR len(bucket_counts) > 0)),
               count(*) FILTER (metric_type = 'histogram' AND (len(bucket_counts) <> len(explicit_bounds) + 1 OR list_sum(bucket_counts) <> count)),
               count(*) FILTER (metric_type = 'histogram' AND count > 0 AND (min IS NULL OR max IS NULL OR min > max OR sum < min)),
               count(*) FILTER (metric_type = 'exponential_histogram' AND (scale <> 3 OR list_sum(positive_counts) <> count OR len(negative_counts) > 0)),
               count(*) FILTER (metric_type <> 'exponential_histogram' AND (scale IS NOT NULL OR zero_count IS NOT NULL OR len(positive_counts) > 0)),
               count(*) FILTER (metric_type = 'summary' AND (len(quantiles) <> 3 OR len(quantile_values) <> 3)),
               count(*) FILTER (metric_type <> 'summary' AND len(quantiles) > 0),
               count(*) FILTER (is_monotonic AND metric_type <> 'sum'),
               count(*) FILTER (aggregation_temporality NOT IN (0, 1, 2) OR (aggregation_temporality <> 0) <> (metric_type IN ('sum', 'histogram', 'exponential_histogram'))),
               count(*) FILTER (aggregation_temporality = 2 AND start_timestamp_ns >= timestamp_ns),
               count(*) FILTER (metric_unit = '' OR metric_description = '')
        FROM {T}"""
).fetchone()
(points, min_ns, max_ns, ints, int_sum, doubles, count_sum, bucket_sum, positive_sum, quantile_values, exemplars, instances, bad_micros, bad_service, bad_number,
 number_elsewhere, distribution_on_number, bad_histogram, bad_bounds, bad_exponential, exponential_elsewhere, bad_summary, quantiles_elsewhere, bad_monotonic, bad_temporality,
 bad_start, unnamed) = row
read = {
    "points": points, "min_time_ns": min_ns, "max_time_ns": max_ns, "value_int_points": ints, "value_int_sum": int(int_sum), "value_double_points": doubles,
    "count_sum": int(count_sum), "bucket_counts_sum": int(bucket_sum), "positive_counts_sum": int(positive_sum), "quantile_values": int(quantile_values),
    "exemplars": int(exemplars), "instances": instances,
}
out["read"] = read
checks = {key: read[key] == said[key] for key in read}
checks["timestamp_is_the_time_in_microseconds"] = bad_micros == 0
checks["service_name_is_the_resource_attribute"] = bad_service == 0
# A gauge's or a sum's point has one number, and no other kind has one.
checks["numbers_are_in_one_column"] = bad_number == 0 and number_elsewhere == 0 and distribution_on_number == 0
# A histogram has one more count than bounds, and the counts add up to its count.
checks["histograms_add_up"] = bad_histogram == 0 and bad_bounds == 0
checks["exponential_histograms_add_up"] = bad_exponential == 0 and exponential_elsewhere == 0
checks["summaries_have_their_quantiles"] = bad_summary == 0 and quantiles_elsewhere == 0
checks["how_points_add_up_is_said"] = bad_monotonic == 0 and bad_temporality == 0 and bad_start == 0 and unnamed == 0

for key, column in (("by_type", "metric_type"), ("by_metric", "metric_name"), ("by_service", "service_name")):
    checks[key] = dict(con.execute(f"SELECT {column}, count(*) FROM {T} GROUP BY 1").fetchall()) == said[key]

# Series: a metric of an instance with one set of attributes.
t = time.time()
series = con.execute(f"SELECT count(DISTINCT hash(metric_name, resource_attributes['service.instance.id'], point_attributes::VARCHAR, coalesce(point_attributes_int::VARCHAR, ''))) FROM {T}").fetchone()[0]
out["series"] = {"read": series, "seconds": round(time.time() - t, 2)}
checks["series"] = series == said["series"]

# One series by its attributes: its points, and the last count it gave.
t = time.time()
sample = con.execute(
    f"""SELECT count(*), max(count), count(DISTINCT start_timestamp_ns) FROM {T}
        WHERE metric_name = '{said["sample_metric"]}' AND resource_attributes['service.instance.id'] = '{said["sample_instance"]}'
          AND point_attributes['http.route'] = '{said["sample_route"]}' AND point_attributes_int['http.response.status_code'] = 200"""
).fetchone()
out["sample_series"] = {"instance": said["sample_instance"], "route": said["sample_route"], "points": sample[0], "seconds": round(time.time() - t, 2)}
checks["sample_series"] = sample == (said["sample_points"], said["sample_last_count"], 1)

# An exemplar names the request it was of.
named = con.execute(
    f"""SELECT count(*), count(*) FILTER (e.trace_id IS NULL OR e.span_id IS NULL OR e.value_double IS NULL OR e.value_int IS NOT NULL OR e.time_ns > timestamp_ns)
        FROM (SELECT timestamp_ns, unnest(exemplars) AS e FROM {T} WHERE len(exemplars) > 0)"""
).fetchone()
checks["exemplars_name_their_requests"] = named == (said["exemplars"], 0)

out["checks"] = checks
out["ok"] = all(checks.values())
out["seconds"] = round(time.time() - started, 1)
print(json.dumps(out))
