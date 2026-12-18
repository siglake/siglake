#!/usr/bin/env bash
# senders_check.sh <label>
#
# Senders that are not ours. Run ON a node with docker and the test catalog
# (/data/pg/url). The OpenTelemetry Collector (the contrib distribution) and
# the OpenTelemetry project's load generator, telemetrygen, each from the
# project's own image, send logs, spans and metric points to a server here:
#
#   through the Collector, the same batches by six exporters at once, each
#     to a workspace of its own: OTLP/HTTP as protobuf with gzip (<label>p),
#     OTLP/HTTP as JSON (<label>j), OTLP/HTTP as protobuf with zstd
#     (<label>z), OTLP/gRPC (<label>g), the OTel-Arrow exporter
#     (<label>a), which asks for an Arrow stream, is told there is none
#     here and is to go on as OTLP/gRPC by itself, and OTLP/HTTP by a way
#     on which answers are lost (<label>l; scripts/answers_lost.py): the
#     server takes a request, the Collector hears nothing and sends it
#     again with its settings as they come, and the server is to know it
#   telemetrygen by itself, over gRPC (<label>d) and over HTTP (<label>e)
#   the Collector's own host metrics, as real gauges and sums (<label>h)
#   the lines of a file the Collector reads as they are, one of them not
#     UTF-8, and a line added six seconds later (<label>t): the server
#     mends the record and tells the Collector with its next export
#
# scripts/senders_check.py then asks the tables: every exporter's workspace
# holds what the Collector says it sent that exporter, the six hold the
# same rows, a span's parent is in its trace, and the Collector reports no
# failed export. The line appended to /data/results/senders-check.jsonl has
# "same" true when all was so; the tables are then taken out of the catalog
# and the directory again.
#
# The containers get a network of their own and reach the server at the
# host's address on it. Nothing of this node is given to them but the file
# of settings and the file of lines under /data/scratch/senders-<label>.
set -uo pipefail
L="${1:?a label}"
S="${SIGLAKE_BIN:-/data/target/release/siglake}"
COLLECTOR_IMAGE="${COLLECTOR_IMAGE:-otel/opentelemetry-collector-contrib:latest}"
TELEMETRYGEN_IMAGE="${TELEMETRYGEN_IMAGE:-ghcr.io/open-telemetry/opentelemetry-collector-contrib/telemetrygen:latest}"
N_TRACES="${N_TRACES:-2000}"; N_LOGS="${N_LOGS:-5000}"; N_METRICS="${N_METRICS:-2000}"; TRACE_RATE="${TRACE_RATE:-400}"
R=/data/results; mkdir -p "$R" /data/scratch
D="/data/scratch/senders-$L"
HERE="$(cd "$(dirname "$0")" && pwd)"
PORT=4341; LOST=4342; ASK=127.0.0.1:7341; NET="senders-$L"; COL="otelcol-$L"
if [[ -e "$D" ]]; then echo "$D is there already"; exit 1; fi
for port in 4341 4342 7341 18888; do
  if curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/"; then echo "something answers at port $port already"; exit 1; fi
done
mkdir -p "$D/wal" "$D/scratch"
export SIGLAKE_CATALOG="$(cat /data/pg/url)"
# The tables are in a directory of the node, or under SENDERS_ROOT where it names a store (gs://bucket/prefix).
ROOT="${SENDERS_ROOT:-file://$D/tables}"
for w in p j z g a d e h t l; do "$S" create-workspace "$L$w" --tables-root "$ROOT" > /dev/null || { echo "workspace $L$w could not be made"; exit 1; }; done
"$S" ingest --listen "0.0.0.0:$PORT" --sink null --tables-root "$ROOT" --max-tables 32 --wal-dir "$D/wal" --scratch-dir "$D/scratch" > "$D/server.log" 2>&1 &
PS=$!
"$S" query --listen "$ASK" --follow-ms 500 > "$D/reader.log" 2>&1 &
PQ=$!
for _ in $(seq 300); do
  if curl -sf -o /dev/null "http://127.0.0.1:$PORT/healthz" && curl -sf -o /dev/null "http://$ASK/readyz"; then break; fi
  sleep 0.1
done
# The way on which answers are lost: of the requests it has not seen before, every fourth, eight times at the most.
python3 "$HERE/answers_lost.py" "$LOST" "127.0.0.1:$PORT" "$D/lost.json" > "$D/lost.log" 2>&1 &
PL=$!
echo "$L server and reader ready $(date -u +%H:%M:%S)"

exporter() {  # name, kind, workspace, more lines
  cat <<YAML
  $1:
    endpoint: $2
    headers: {siglake-workspace: $3}
$4
YAML
}
cat > "$D/collector.yaml" <<YAML
receivers:
  otlp:
    protocols:
      grpc: {endpoint: 0.0.0.0:4317}
  filelog/told:
    include: [/told/lines.log]
    start_at: beginning
    encoding: utf8-raw
    poll_interval: 500ms
  hostmetrics:
    collection_interval: 5s
    scrapers: {cpu: {}, memory: {}, load: {}, network: {}}
processors:
  batch: {timeout: 1s, send_batch_size: 512}
exporters:
$(exporter otlphttp/proto "http://host.docker.internal:$PORT" "${L}p" "")
$(exporter otlphttp/json "http://host.docker.internal:$PORT" "${L}j" "    encoding: json")
$(exporter otlphttp/zstd "http://host.docker.internal:$PORT" "${L}z" "    compression: zstd")
$(exporter otlp/grpc "host.docker.internal:$PORT" "${L}g" "    tls: {insecure: true}")
$(exporter otelarrow/arrow "host.docker.internal:$PORT" "${L}a" "    tls: {insecure: true}")
$(exporter otlphttp/host "http://host.docker.internal:$PORT" "${L}h" "")
$(exporter otlphttp/told "http://host.docker.internal:$PORT" "${L}t" "")
$(exporter otlphttp/lost "http://host.docker.internal:$LOST" "${L}l" "")
service:
  telemetry:
    metrics:
      level: detailed
      readers:
        - pull:
            exporter:
              prometheus: {host: 0.0.0.0, port: 8888}
  pipelines:
    traces: {receivers: [otlp], processors: [batch], exporters: [otlphttp/proto, otlphttp/json, otlphttp/zstd, otlp/grpc, otelarrow/arrow, otlphttp/lost]}
    logs: {receivers: [otlp], processors: [batch], exporters: [otlphttp/proto, otlphttp/json, otlphttp/zstd, otlp/grpc, otelarrow/arrow, otlphttp/lost]}
    metrics: {receivers: [otlp], processors: [batch], exporters: [otlphttp/proto, otlphttp/json, otlphttp/zstd, otlp/grpc, otelarrow/arrow, otlphttp/lost]}
    metrics/host: {receivers: [hostmetrics], processors: [batch], exporters: [otlphttp/host]}
    logs/told: {receivers: [filelog/told], processors: [batch], exporters: [otlphttp/told]}
YAML
# Two lines for the Collector to read as they are: the second is no text.
mkdir -p "$D/told"; printf 'a line that is text\n\xff\xfe a line that is not\n' > "$D/told/lines.log"; chmod 755 "$D/told"; chmod 644 "$D/told/lines.log"
sudo docker network create "$NET" > /dev/null || { echo "no network"; kill "$PS" "$PQ"; exit 1; }
sudo docker pull -q "$COLLECTOR_IMAGE" > "$D/pull.log" 2>&1; sudo docker pull -q "$TELEMETRYGEN_IMAGE" >> "$D/pull.log" 2>&1
sudo docker run --rm "$COLLECTOR_IMAGE" --version > "$D/collector.version" 2>&1
sudo docker image inspect --format '{{index .RepoDigests 0}}' "$COLLECTOR_IMAGE" "$TELEMETRYGEN_IMAGE" > "$D/images.txt" 2>&1
sudo docker run -d --name "$COL" --network "$NET" --add-host host.docker.internal:host-gateway -p 127.0.0.1:18888:8888 \
  -v "$D/collector.yaml:/etc/otelcol-contrib/config.yaml:ro" -v "$D/told:/told:ro" "$COLLECTOR_IMAGE" > /dev/null
# A third line once the first two are sent and decoded: the export that is told of them.
(sleep 6; printf 'a line after them\n' >> "$D/told/lines.log") &
PT=$!
for _ in $(seq 100); do curl -sf -o /dev/null http://127.0.0.1:18888/metrics && break; sleep 0.2; done
if ! sudo docker ps --format '{{.Names}}' | grep -qx "$COL"; then echo "the Collector did not stay up:"; sudo docker logs "$COL" 2>&1 | tail -n 20; fi
echo "$L Collector: $(head -n 1 "$D/collector.version") $(date -u +%H:%M:%S)"

gen() {  # where, signal, its flags...
  local where="$1" signal="$2" rate=0; shift 2
  # Spans go through the SDK's queue, which leaves out what it has no room for: unthrottled, telemetrygen
  # delivered 1,074 to 1,674 of 2,000 traces, to the Collector as to the server. Logs and points it sends whole.
  [[ "$signal" == traces ]] && rate="$TRACE_RATE"
  sudo docker run --rm --network "$NET" --add-host host.docker.internal:host-gateway "$TELEMETRYGEN_IMAGE" "$signal" --service "$L-svc" --workers 1 --rate "$rate" "$@" >> "$D/telemetrygen.$where.log" 2>&1
  echo "telemetrygen $where $signal rc $?" >> "$D/telemetrygen.rc"
}
# Through the Collector.
gen collector traces --otlp-endpoint "$COL:4317" --otlp-insecure --traces "$N_TRACES" --child-spans 1
gen collector logs --otlp-endpoint "$COL:4317" --otlp-insecure --logs "$N_LOGS"
for kind in Gauge Sum Histogram; do gen collector metrics --otlp-endpoint "$COL:4317" --otlp-insecure --metrics "$N_METRICS" --metric-type "$kind"; done
# By itself: gRPC, then HTTP.
gen grpc traces --otlp-endpoint "host.docker.internal:$PORT" --otlp-insecure --otlp-header "siglake-workspace=\"${L}d\"" --traces "$N_TRACES" --child-spans 1
gen grpc logs --otlp-endpoint "host.docker.internal:$PORT" --otlp-insecure --otlp-header "siglake-workspace=\"${L}d\"" --logs "$N_LOGS"
for kind in Gauge Sum Histogram; do gen grpc metrics --otlp-endpoint "host.docker.internal:$PORT" --otlp-insecure --otlp-header "siglake-workspace=\"${L}d\"" --metrics "$N_METRICS" --metric-type "$kind"; done
gen http traces --otlp-http --otlp-endpoint "host.docker.internal:$PORT" --otlp-insecure --otlp-header "siglake-workspace=\"${L}e\"" --traces "$N_TRACES" --child-spans 1
gen http logs --otlp-http --otlp-endpoint "host.docker.internal:$PORT" --otlp-insecure --otlp-header "siglake-workspace=\"${L}e\"" --logs "$N_LOGS"
for kind in Gauge Sum Histogram; do gen http metrics --otlp-http --otlp-endpoint "host.docker.internal:$PORT" --otlp-insecure --otlp-header "siglake-workspace=\"${L}e\"" --metrics "$N_METRICS" --metric-type "$kind"; done
cat "$D/telemetrygen.rc"
# What the Collector says it sent, once it has stopped moving for the telemetrygen pipelines.
sent() { curl -s http://127.0.0.1:18888/metrics | grep -E '^otelcol_exporter_(sent|send_failed|enqueue_failed)_' | grep -v 'otlphttp/host' | LC_ALL=C sort; }
wait "$PT" 2>/dev/null
# The Collector sends again what it had no answer to after five seconds or so, and later each time: until each has come again.
for _ in $(seq 90); do
  python3 -c 'import json, sys; lost = json.load(open(sys.argv[1])); sys.exit(0 if lost["came_again"] == lost["answers_taken_away"] else 1)' "$D/lost.json" 2>/dev/null && break
  sleep 1
done
before=""; for _ in $(seq 60); do now="$(sent)"; [[ -n "$now" && "$now" == "$before" ]] && break; before="$now"; sleep 2; done
curl -s http://127.0.0.1:18888/metrics > "$D/collector.metrics"
curl -s "http://127.0.0.1:$PORT/metrics" > "$D/server.metrics"
sudo docker logs "$COL" > "$D/collector.log" 2>&1
python3 "$HERE/senders_check.py" "$L" "$ASK" "$D" "$N_TRACES" "$N_LOGS" "$N_METRICS" "$R/senders-check.jsonl"
sudo docker rm -f "$COL" > /dev/null 2>&1; sudo docker network rm "$NET" > /dev/null 2>&1
kill -TERM "$PQ" "$PS" "$PL" 2>/dev/null; wait "$PQ" "$PS" "$PL" 2>/dev/null
grep -ciE 'panic' "$D/server.log" "$D/reader.log" | sed "s/^/$L panics in /"
for w in p j z g a d e h t l; do for t in logs traces metrics; do "$S" catalog forget "$L$w.$t" > /dev/null 2>&1; done; done
if tail -n 1 "$R/senders-check.jsonl" | grep -q '"same": true'; then python3 -c 'import shutil, sys; shutil.rmtree(sys.argv[1])' "$D"; fi
echo "SENDERS-CHECK-DONE $L $(date -u +%H:%M:%S)"
