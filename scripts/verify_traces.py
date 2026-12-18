#!/usr/bin/env python3
"""Check a siglake traces table from outside, against what the generator counted.

    verify_traces.py <table location> <summary.json>

The summary is what `siglake gen-traces --summary` wrote for the payload file
the table was loaded from. The table is read with DuckDB's Iceberg reader,
which shares no code with siglake. Prints one JSON line: each check, and what
was read.
"""
import json
import sys
import time

import duckdb

location = sys.argv[1].rstrip("/")
said = json.load(open(sys.argv[2]))
out = {"location": location, "shape": "traces"}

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
out["events_type"] = columns.get("events")
out["links_type"] = columns.get("links")
out["data_files"] = con.execute(f"SELECT count(*) FROM iceberg_metadata('{metadata}') WHERE status <> 'DELETED'").fetchone()[0]

row = con.execute(
    f"""SELECT count(*), count(DISTINCT trace_id), count(*) FILTER (status_code = 2),
               sum(len(events)), count(*) FILTER (len(events) > 0), sum(len(links)),
               min(timestamp_ns), max(timestamp_ns), sum(duration_ns)::HUGEINT,
               count(*) FILTER (parent_span_id IS NULL),
               count(*) FILTER (epoch_us(timestamp) <> timestamp_ns // 1000),
               count(*) FILTER (duration_ns <> end_timestamp_ns - timestamp_ns),
               count(*) FILTER (trace_id IS NULL OR span_id IS NULL),
               count(*) FILTER (span_kind = 2 AND span_attributes['http.route'] IS NOT NULL),
               count(*) FILTER (status_code = 2 AND list_contains(list_transform(events, e -> e.name), 'exception')),
               count(*) FILTER (status_code = 2 AND status_message = ''),
               count(*) FILTER (resource_attributes['service.name'] <> service_name),
               count(DISTINCT resource_attributes['host.name']),
               count(*) FILTER (scope_name = '')
        FROM {T}"""
).fetchone()
(spans, traces, errors, events, with_events, links, min_ns, max_ns, duration, roots, bad_micros, bad_duration, no_ids, routed, error_events,
 error_unsaid, bad_service, hosts, unscoped) = row
read = {
    "spans": spans, "traces": traces, "error_spans": errors, "events": int(events), "spans_with_events": with_events, "links": int(links),
    "min_start_ns": min_ns, "max_start_ns": max_ns, "duration_ns_sum": int(duration), "roots": roots, "hosts": hosts,
}
out["read"] = read
checks = {key: read[key] == said[key] for key in ("spans", "traces", "error_spans", "events", "spans_with_events", "links", "min_start_ns", "max_start_ns", "duration_ns_sum")}
# A trace has one span without a parent.
checks["roots"] = roots == said["traces"]
checks["timestamp_is_the_start_in_microseconds"] = bad_micros == 0
checks["duration_is_end_less_start"] = bad_duration == 0
checks["every_span_has_its_ids"] = no_ids == 0
# Every span a server made has its route among its attributes.
checks["server_spans_have_routes"] = routed == said["by_kind"]["2"]
# Every failed span says why, in its status and in an event.
checks["errors_have_exception_events"] = error_events == said["error_spans"] and error_unsaid == 0
checks["service_name_is_the_resource_attribute"] = bad_service == 0 and unscoped == 0

by_service = dict(con.execute(f"SELECT service_name, count(*) FROM {T} GROUP BY 1").fetchall())
checks["by_service"] = by_service == said["by_service"]
by_kind = {str(kind): n for kind, n in con.execute(f"SELECT span_kind, count(*) FROM {T} GROUP BY 1").fetchall()}
checks["by_kind"] = by_kind == said["by_kind"]

# One trace, by its id: its spans, and that they are one tree.
sample = said["sample_trace_id"]
t = time.time()
tree = con.execute(
    f"""SELECT count(*), count(*) FILTER (parent_span_id IS NULL),
               count(*) FILTER (parent_span_id IS NOT NULL AND parent_span_id NOT IN (SELECT span_id FROM {T} WHERE trace_id = from_hex('{sample}')))
        FROM {T} WHERE trace_id = from_hex('{sample}')"""
).fetchone()
out["sample_trace"] = {"id": sample, "spans": tree[0], "seconds": round(time.time() - t, 2)}
checks["sample_trace"] = tree == (said["sample_trace_spans"], 1, 0)

# A link names another trace, and carries its own attributes.
links_read = con.execute(
    f"""SELECT count(*), count(*) FILTER (l.trace_id IS NULL OR l.span_id IS NULL OR l.trace_id = s.trace_id),
               count(*) FILTER (l.attributes['messaging.operation.type'] = 'process')
        FROM (SELECT trace_id, unnest(links) AS l FROM {T} WHERE len(links) > 0) s"""
).fetchone()
checks["links_name_other_traces"] = links_read == (said["links"], 0, said["links"])

out["checks"] = checks
out["ok"] = all(checks.values())
out["seconds"] = round(time.time() - started, 1)
print(json.dumps(out))
