//! Made-up metrics for load tests, written as a payload file of
//! `ExportMetricsServiceRequest`s.
//!
//! There is no corpus of metrics among the benchmark's data, so these are
//! generated: a fixed set of services, each with a few instances, and each
//! instance exporting the same few dozen series every interval, as an
//! OpenTelemetry SDK does: gauges, sums, histograms with explicit bounds
//! and a few exemplars, exponential histograms and a summary. The same seed
//! makes the same file. A request holds the exports of many instances, as
//! a collector's batch does.
//!
//! What it writes is also counted, so that a table loaded from the file can
//! be checked from outside: see [`Summary`].

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::Result;
use clap::Args;
use serde::Serialize;

use crate::bench::compress;
use crate::payload_file::{Encoding, PayloadWriter};
use crate::pb::{put_bytes, put_fixed64, put_varint, put_varint_field};

#[derive(Args, Debug)]
pub struct PointGenArgs {
    /// The payload file to write.
    #[arg(long)]
    pub out: PathBuf,
    /// Data points to write, give or take one instance's export.
    #[arg(long, default_value_t = 10_000_000)]
    pub points: u64,
    /// Data points in a request, at least.
    #[arg(long, default_value_t = 2000)]
    pub batch_points: usize,
    #[arg(long, default_value_t = 40)]
    pub services: usize,
    /// Instances of each service.
    #[arg(long, default_value_t = 3)]
    pub instances: usize,
    /// Routes each service serves: a series of the request histogram each,
    /// and one more for every fourth, which also fails.
    #[arg(long, default_value_t = 8)]
    pub routes: usize,
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// When the first export is made, in seconds since 1970.
    #[arg(long, default_value_t = 1_758_585_600)]
    pub start_secs: u64,
    /// Seconds between one export of an instance and its next.
    #[arg(long, default_value_t = 10.0)]
    pub interval_secs: f64,
    /// Compress each request body: none, gzip or zstd.
    #[arg(long, default_value = "none")]
    pub encoding: Encoding,
    /// Where to write what was generated, as JSON. Printed when not given.
    #[arg(long)]
    pub summary: Option<PathBuf>,
}

/// What the file holds, for checking a table loaded from it.
#[derive(Debug, Default, Serialize)]
pub struct Summary {
    pub points: u64,
    pub requests: u64,
    /// Uncompressed bytes of the requests.
    pub otlp_bytes: u64,
    /// Series: a metric of an instance with one set of attributes.
    pub series: u64,
    pub instances: u64,
    pub min_time_ns: u64,
    pub max_time_ns: u64,
    pub by_type: BTreeMap<String, u64>,
    pub by_metric: BTreeMap<String, u64>,
    pub by_service: BTreeMap<String, u64>,
    /// Points with a whole number for a value, and the sum of the numbers.
    pub value_int_points: u64,
    pub value_int_sum: i64,
    pub value_double_points: u64,
    /// The sum of `count` over histograms, exponential histograms and
    /// summaries.
    pub count_sum: u64,
    /// The sums of every element of `bucket_counts` and `positive_counts`,
    /// and how many quantiles the summaries give.
    pub bucket_counts_sum: u64,
    pub positive_counts_sum: u64,
    pub quantile_values: u64,
    pub exemplars: u64,
    /// One series to look for: the request histogram of one instance on one
    /// route, how many points it has and the last count it gave.
    pub sample_metric: String,
    pub sample_instance: String,
    pub sample_route: String,
    pub sample_points: u64,
    pub sample_last_count: u64,
}

/// splitmix64.
struct Rng(u64);

impl Rng {
    #[inline]
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number below `n`, which is at most 2^32.
    #[inline]
    fn below(&mut self, n: usize) -> usize {
        (((self.next() >> 32) * n as u64) >> 32) as usize
    }

    #[inline]
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Normally distributed around 0 with deviation 1.
    fn gauss(&mut self) -> f64 {
        let (a, b) = (self.unit().max(1e-12), self.unit());
        (-2.0 * a.ln()).sqrt() * (std::f64::consts::TAU * b).cos()
    }

    /// Around `median`, most within a few times of it.
    fn around(&mut self, median: f64, spread: f64) -> f64 {
        median * (spread * self.gauss()).exp()
    }
}

const SERVICE_NAMES: [&str; 24] = [
    "frontend", "checkout", "cart", "catalog", "payment", "shipping", "quote", "recommendation", "ad", "email", "currency", "accounting", "fraud-detection", "inventory",
    "search", "session", "pricing", "review", "notification", "identity", "gateway", "ledger", "image", "profile",
];
const RESOURCES: [&str; 12] = ["items", "orders", "users", "carts", "payments", "quotes", "shipments", "products", "reviews", "sessions", "invoices", "offers"];
const METHODS: [&str; 4] = ["GET", "GET", "POST", "PUT"];
const POOLS: [(&str, &str); 6] = [
    ("G1 Eden Space", "heap"),
    ("G1 Old Gen", "heap"),
    ("G1 Survivor Space", "heap"),
    ("Metaspace", "non_heap"),
    ("CodeCache", "non_heap"),
    ("Compressed Class Space", "non_heap"),
];
const SCOPES: [(&str, &str); 3] = [("io.opentelemetry.runtime-telemetry", "2.4.0"), ("io.opentelemetry.http", "2.4.0"), ("app", "1.0.0")];
const LANGUAGES: [&str; 4] = ["java", "go", "python", "nodejs"];
const ZONES: [&str; 3] = ["us-west-2a", "us-west-2b", "us-west-2c"];
const SCHEMA_URL: &[u8] = b"https://opentelemetry.io/schemas/1.34.0";
/// The bounds an SDK gives a histogram of seconds when it is told none.
const BOUNDS: [f64; 14] = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0];
const QUANTILES: [f64; 3] = [0.5, 0.9, 0.99];

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    GaugeInt,
    GaugeDouble,
    /// Cumulative, of whole numbers.
    SumInt { monotonic: bool },
    /// Of each interval alone.
    SumDoubleDelta,
    Histogram,
    Exponential,
    Summary,
}

impl Kind {
    /// The field of `Metric` that holds the points, the name the table
    /// gives the kind, and the field of a point its attributes are.
    fn fields(self) -> (u32, &'static str, u32) {
        match self {
            Kind::GaugeInt | Kind::GaugeDouble => (5, crate::points::GAUGE, 7),
            Kind::SumInt { .. } | Kind::SumDoubleDelta => (7, crate::points::SUM, 7),
            Kind::Histogram => (9, crate::points::HISTOGRAM, 9),
            Kind::Exponential => (10, crate::points::EXPONENTIAL_HISTOGRAM, 1),
            Kind::Summary => (11, crate::points::SUMMARY, 7),
        }
    }
}

struct MetricDef {
    scope: usize,
    name: &'static str,
    description: &'static str,
    unit: &'static str,
    kind: Kind,
}

const SERVER_DURATION: usize = 4;
const METRICS: [MetricDef; 11] = [
    MetricDef { scope: 0, name: "jvm.memory.used", description: "Measure of memory used.", unit: "By", kind: Kind::GaugeInt },
    MetricDef { scope: 0, name: "jvm.cpu.recent_utilization", description: "Recent CPU utilization for the process as reported by the JVM.", unit: "1", kind: Kind::GaugeDouble },
    MetricDef { scope: 0, name: "jvm.thread.count", description: "Number of executing platform threads.", unit: "{thread}", kind: Kind::SumInt { monotonic: false } },
    MetricDef { scope: 0, name: "gc.pause.seconds", description: "Time spent in garbage collection pauses.", unit: "s", kind: Kind::Summary },
    MetricDef { scope: 1, name: "http.server.request.duration", description: "Duration of HTTP server requests.", unit: "s", kind: Kind::Histogram },
    MetricDef { scope: 1, name: "http.server.active_requests", description: "Number of active HTTP server requests.", unit: "{request}", kind: Kind::SumInt { monotonic: false } },
    MetricDef { scope: 1, name: "http.client.request.duration", description: "Duration of HTTP client requests.", unit: "s", kind: Kind::Histogram },
    MetricDef { scope: 2, name: "app.requests.processed", description: "Requests the service has finished, by outcome.", unit: "{request}", kind: Kind::SumInt { monotonic: true } },
    MetricDef { scope: 2, name: "app.queue.depth", description: "Items waiting in a queue.", unit: "{item}", kind: Kind::GaugeInt },
    MetricDef { scope: 2, name: "rpc.server.duration", description: "Duration of inbound RPCs.", unit: "ms", kind: Kind::Exponential },
    MetricDef { scope: 2, name: "app.bytes.sent", description: "Bytes written to clients in the interval.", unit: "By", kind: Kind::SumDoubleDelta },
];

/// One metric of one instance with one set of attributes, and where its
/// numbers stand.
struct Series {
    /// Its attributes, encoded as the fields of its kind of point.
    attrs: Vec<u8>,
    int: i64,
    counts: Vec<u64>,
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
    /// What its observations lie around.
    median: f64,
}

struct Instance {
    service: usize,
    /// Its resource, encoded.
    resource: Vec<u8>,
    /// When its process started: when its cumulative series did.
    start_ns: u64,
    /// How far into each interval it exports.
    offset_ns: u64,
    /// By metric, in the order of [`METRICS`].
    series: Vec<Vec<Series>>,
}

struct Generator {
    rng: Rng,
    names: Vec<String>,
    instances: Vec<Instance>,
    /// The instances in the order they export within an interval.
    order: Vec<usize>,
    next: usize,
    round: u64,
    start_ns: u64,
    interval_ns: u64,
    /// Each scope, encoded.
    scopes: Vec<Vec<u8>>,
    /// The request being filled, and how many points it holds.
    request: Vec<u8>,
    buffered: usize,
    summary: Summary,
    by_type: [u64; 5],
    by_metric: [u64; METRICS.len()],
    by_service: Vec<u64>,
    /// The instance and the route of the series the summary names.
    sample: usize,
    point: Vec<u8>,
    data: Vec<u8>,
    metric: Vec<u8>,
    scope_metrics: Vec<u8>,
    resource_metrics: Vec<u8>,
    packed: Vec<u8>,
    part: Vec<u8>,
    indexes: Vec<i32>,
}

/// Append a `KeyValue` whose value is a string as field `field` of `out`.
fn put_text(out: &mut Vec<u8>, field: u32, key: &str, value: &str) {
    let (mut any, mut kv) = (Vec::new(), Vec::new());
    put_bytes(&mut any, 1, value.as_bytes());
    put_bytes(&mut kv, 1, key.as_bytes());
    put_bytes(&mut kv, 2, &any);
    put_bytes(out, field, &kv);
}

/// Append a `KeyValue` whose value is an integer as field `field` of `out`.
fn put_number(out: &mut Vec<u8>, field: u32, key: &str, value: u64) {
    let (mut any, mut kv) = (Vec::new(), Vec::new());
    put_varint_field(&mut any, 3, value);
    put_bytes(&mut kv, 1, key.as_bytes());
    put_bytes(&mut kv, 2, &any);
    put_bytes(out, field, &kv);
}

/// A `sint32` as its varint.
fn zigzag(n: i32) -> u64 {
    u64::from(((n << 1) ^ (n >> 31)) as u32)
}

impl Generator {
    fn new(args: &PointGenArgs) -> Generator {
        let mut rng = Rng(args.seed);
        let n = args.services.max(2);
        let per_service = args.instances.max(1);
        let routes = args.routes.max(1);
        let names: Vec<String> = (0..n)
            .map(|s| match s / SERVICE_NAMES.len() {
                0 => SERVICE_NAMES[s].to_string(),
                round => format!("{}-{round}", SERVICE_NAMES[s % SERVICE_NAMES.len()]),
            })
            .collect();
        let start_ns = args.start_secs * 1_000_000_000;
        let interval_ns = (args.interval_secs.max(0.001) * 1e9) as u64;
        let series = |attrs: Vec<u8>, int: i64, median: f64| Series { attrs, int, counts: Vec::new(), count: 0, sum: 0.0, min: f64::INFINITY, max: f64::NEG_INFINITY, median };
        let mut instances = Vec::with_capacity(n * per_service);
        for (s, name) in names.iter().enumerate() {
            for i in 0..per_service {
                let mut resource = Vec::new();
                let mut put = |key: &str, value: &str| put_text(&mut resource, 1, key, value);
                put("service.name", name);
                put("service.namespace", "shop");
                put("service.version", &format!("1.{}.{}", s % 9, s % 4));
                put("service.instance.id", &format!("{name}-{i}"));
                put("host.name", &format!("ip-10-{}-{}-{}", s % 250, i % 250, 10 + (s * 7 + i) % 200));
                put("k8s.pod.name", &format!("{name}-{:05x}-{i}", s * 4099 + 77));
                put("k8s.namespace.name", "shop");
                put("deployment.environment.name", "production");
                put("cloud.region", "us-west-2");
                put("cloud.availability_zone", ZONES[(s + i) % ZONES.len()]);
                put("telemetry.sdk.language", LANGUAGES[s % LANGUAGES.len()]);
                put("telemetry.sdk.name", "opentelemetry");
                put("telemetry.sdk.version", "1.40.0");

                let mut by_metric: Vec<Vec<Series>> = Vec::with_capacity(METRICS.len());
                for (m, def) in METRICS.iter().enumerate() {
                    let field = def.kind.fields().2;
                    let mut of: Vec<Series> = Vec::new();
                    match m {
                        0 => {
                            for (p, (pool, kind)) in POOLS.iter().enumerate() {
                                let mut attrs = Vec::new();
                                put_text(&mut attrs, field, "jvm.memory.pool.name", pool);
                                put_text(&mut attrs, field, "jvm.memory.type", kind);
                                of.push(series(attrs, (64 << 20) * (p as i64 + 1), 0.0));
                            }
                        }
                        2 => {
                            for daemon in ["true", "false"] {
                                let mut attrs = Vec::new();
                                put_text(&mut attrs, field, "jvm.thread.daemon", daemon);
                                of.push(series(attrs, 0, 0.0));
                            }
                        }
                        3 => {
                            let mut attrs = Vec::new();
                            put_text(&mut attrs, field, "jvm.gc.name", "G1 Young Generation");
                            of.push(series(attrs, 0, 0.004 + 0.001 * (s % 5) as f64));
                        }
                        SERVER_DURATION => {
                            for r in 0..routes {
                                let resource = RESOURCES[(s + r) % RESOURCES.len()];
                                let route = match (r % 2, r / RESOURCES.len()) {
                                    (0, 0) => format!("/api/v1/{resource}"),
                                    (_, 0) => format!("/api/v1/{resource}/{{id}}"),
                                    (_, round) => format!("/api/v{}/{resource}/{{id}}", round + 1),
                                };
                                for status in [200u64, 500] {
                                    if status == 500 && r % 4 != 0 {
                                        continue;
                                    }
                                    let mut attrs = Vec::new();
                                    put_text(&mut attrs, field, "http.request.method", METHODS[(s + r) % METHODS.len()]);
                                    put_text(&mut attrs, field, "http.route", &route);
                                    put_number(&mut attrs, field, "http.response.status_code", status);
                                    let mut one = series(attrs, 0, 0.02 * (1 + (s + r) % 7) as f64);
                                    one.counts = vec![0; BOUNDS.len() + 1];
                                    of.push(one);
                                }
                            }
                        }
                        5 => {
                            for method in ["GET", "POST"] {
                                let mut attrs = Vec::new();
                                put_text(&mut attrs, field, "http.request.method", method);
                                of.push(series(attrs, 0, 0.0));
                            }
                        }
                        6 => {
                            for c in 1..=2 {
                                let mut attrs = Vec::new();
                                put_text(&mut attrs, field, "http.request.method", "GET");
                                put_text(&mut attrs, field, "server.address", &names[(s + c) % n]);
                                let mut one = series(attrs, 0, 0.015 * (1 + (s + c) % 5) as f64);
                                one.counts = vec![0; BOUNDS.len() + 1];
                                of.push(one);
                            }
                        }
                        7 => {
                            for outcome in ["ok", "error"] {
                                for tier in ["free", "pro", "enterprise"] {
                                    let mut attrs = Vec::new();
                                    put_text(&mut attrs, field, "outcome", outcome);
                                    put_text(&mut attrs, field, "tenant.tier", tier);
                                    of.push(series(attrs, 0, 0.0));
                                }
                            }
                        }
                        8 => {
                            for queue in ["ingest", "export"] {
                                let mut attrs = Vec::new();
                                put_text(&mut attrs, field, "queue", queue);
                                of.push(series(attrs, 0, 0.0));
                            }
                        }
                        9 => {
                            for method in ["Charge", "Refund", "Quote"] {
                                let mut attrs = Vec::new();
                                put_text(&mut attrs, field, "rpc.service", &format!("shop.{name}"));
                                put_text(&mut attrs, field, "rpc.method", method);
                                of.push(series(attrs, 0, 8.0 * (1 + s % 6) as f64));
                            }
                        }
                        _ => of.push(series(Vec::new(), 0, 0.0)),
                    }
                    by_metric.push(of);
                }
                instances.push(Instance {
                    service: s,
                    resource,
                    start_ns: start_ns - (1 + rng.below(86_400) as u64) * 1_000_000_000,
                    offset_ns: rng.next() % interval_ns.max(1),
                    series: by_metric,
                });
            }
        }
        let mut order: Vec<usize> = (0..instances.len()).collect();
        order.sort_by_key(|&i| instances[i].offset_ns);
        let scopes = SCOPES
            .iter()
            .map(|(name, version)| {
                let mut scope = Vec::new();
                put_bytes(&mut scope, 1, name.as_bytes());
                put_bytes(&mut scope, 2, version.as_bytes());
                scope
            })
            .collect();
        let sample = 4usize.min(instances.len() - 1);
        let summary = Summary {
            min_time_ns: u64::MAX,
            series: instances.iter().map(|instance| instance.series.iter().map(|of| of.len() as u64).sum::<u64>()).sum(),
            instances: instances.len() as u64,
            sample_metric: METRICS[SERVER_DURATION].name.to_string(),
            sample_instance: format!("{}-{}", names[instances[sample].service], sample % per_service),
            sample_route: format!("/api/v1/{}", RESOURCES[instances[sample].service % RESOURCES.len()]),
            ..Default::default()
        };
        Generator {
            rng,
            by_service: vec![0; names.len()],
            names,
            instances,
            order,
            next: 0,
            round: 0,
            start_ns,
            interval_ns,
            scopes,
            request: Vec::new(),
            buffered: 0,
            summary,
            by_type: [0; 5],
            by_metric: [0; METRICS.len()],
            sample,
            point: Vec::new(),
            data: Vec::new(),
            metric: Vec::new(),
            scope_metrics: Vec::new(),
            resource_metrics: Vec::new(),
            packed: Vec::new(),
            part: Vec::new(),
            indexes: Vec::new(),
        }
    }

    /// One export of instance `i` in the interval that starts at `round_ns`:
    /// a `ResourceMetrics` appended to the request.
    fn export(&mut self, i: usize, round_ns: u64) {
        let Generator { rng, instances, scopes, request, summary, by_type, by_metric, by_service, point, data, metric, scope_metrics, resource_metrics, packed, part, indexes, .. } = self;
        let (sample, interval_ns) = (self.sample, self.interval_ns);
        let instance = &mut instances[i];
        let time = round_ns + instance.offset_ns + rng.below(5_000_000) as u64;
        summary.min_time_ns = summary.min_time_ns.min(time);
        summary.max_time_ns = summary.max_time_ns.max(time);
        let mut points = 0u64;
        resource_metrics.clear();
        put_bytes(resource_metrics, 1, &instance.resource);
        for (scope, encoded) in scopes.iter().enumerate() {
            scope_metrics.clear();
            put_bytes(scope_metrics, 1, encoded);
            for (m, def) in METRICS.iter().enumerate() {
                if def.scope != scope {
                    continue;
                }
                let (data_field, _, _) = def.kind.fields();
                data.clear();
                for (k, series) in instance.series[m].iter_mut().enumerate() {
                    point.clear();
                    point.extend_from_slice(&series.attrs);
                    match def.kind {
                        Kind::GaugeInt => {
                            series.int = match m {
                                0 => (series.int + rng.below(1 << 21) as i64 - (1 << 20)).clamp(1 << 20, 1 << 33),
                                _ => rng.below(500) as i64,
                            };
                            put_fixed64(point, 3, time);
                            put_fixed64(point, 6, series.int as u64);
                            summary.value_int_points += 1;
                            summary.value_int_sum += series.int;
                            by_type[0] += 1;
                        }
                        Kind::GaugeDouble => {
                            put_fixed64(point, 3, time);
                            put_fixed64(point, 4, rng.unit().to_bits());
                            summary.value_double_points += 1;
                            by_type[0] += 1;
                        }
                        Kind::SumInt { monotonic } => {
                            series.int = if monotonic { series.int + rng.below(50) as i64 } else { 20 + rng.below(30) as i64 };
                            put_fixed64(point, 2, instance.start_ns);
                            put_fixed64(point, 3, time);
                            put_fixed64(point, 6, series.int as u64);
                            summary.value_int_points += 1;
                            summary.value_int_sum += series.int;
                            by_type[1] += 1;
                        }
                        Kind::SumDoubleDelta => {
                            put_fixed64(point, 2, time.saturating_sub(interval_ns));
                            put_fixed64(point, 3, time);
                            put_fixed64(point, 4, (rng.unit() * 1e6).round().to_bits());
                            summary.value_double_points += 1;
                            by_type[1] += 1;
                        }
                        Kind::Histogram => {
                            let mut last = 0.0;
                            for _ in 0..rng.below(12) {
                                let seconds = rng.around(series.median, 0.9).clamp(0.0005, 30.0);
                                series.counts[BOUNDS.partition_point(|&bound| bound < seconds)] += 1;
                                series.count += 1;
                                series.sum += seconds;
                                series.min = series.min.min(seconds);
                                series.max = series.max.max(seconds);
                                last = seconds;
                            }
                            put_fixed64(point, 2, instance.start_ns);
                            put_fixed64(point, 3, time);
                            put_fixed64(point, 4, series.count);
                            put_fixed64(point, 5, series.sum.to_bits());
                            packed.clear();
                            for &count in &series.counts {
                                packed.extend_from_slice(&count.to_le_bytes());
                            }
                            put_bytes(point, 6, packed);
                            packed.clear();
                            for bound in BOUNDS {
                                packed.extend_from_slice(&bound.to_bits().to_le_bytes());
                            }
                            put_bytes(point, 7, packed);
                            if series.count > 0 {
                                put_fixed64(point, 11, series.min.to_bits());
                                put_fixed64(point, 12, series.max.to_bits());
                            }
                            // Now and then the request the last observation
                            // was of is named.
                            if m == SERVER_DURATION && last > 0.0 && rng.below(50) == 0 {
                                part.clear();
                                put_fixed64(part, 2, time - rng.below(1_000_000_000) as u64);
                                put_fixed64(part, 3, last.to_bits());
                                put_bytes(part, 4, &rng.next().to_le_bytes());
                                packed.clear();
                                packed.extend_from_slice(&rng.next().to_le_bytes());
                                packed.extend_from_slice(&rng.next().to_le_bytes());
                                put_bytes(part, 5, packed);
                                put_bytes(point, 8, part);
                                summary.exemplars += 1;
                            }
                            summary.count_sum += series.count;
                            summary.bucket_counts_sum += series.count;
                            by_type[2] += 1;
                            if m == SERVER_DURATION && i == sample && k == 0 {
                                summary.sample_points += 1;
                                summary.sample_last_count = series.count;
                            }
                        }
                        Kind::Exponential => {
                            // Scale 3: eight buckets to each doubling.
                            indexes.clear();
                            let mut sum = 0.0;
                            for _ in 0..1 + rng.below(16) {
                                let ms = rng.around(series.median, 0.8).clamp(0.01, 60_000.0);
                                sum += ms;
                                indexes.push((ms.log2() * 8.0).floor() as i32);
                            }
                            let (low, high) = (*indexes.iter().min().expect("an observation"), *indexes.iter().max().expect("an observation"));
                            packed.clear();
                            for index in low..=high {
                                put_varint(packed, indexes.iter().filter(|&&at| at == index).count() as u64);
                            }
                            part.clear();
                            put_varint_field(part, 1, zigzag(low));
                            put_bytes(part, 2, packed);
                            put_fixed64(point, 2, time.saturating_sub(interval_ns));
                            put_fixed64(point, 3, time);
                            put_fixed64(point, 4, indexes.len() as u64);
                            put_fixed64(point, 5, sum.to_bits());
                            put_varint_field(point, 6, zigzag(3));
                            put_bytes(point, 8, part);
                            summary.count_sum += indexes.len() as u64;
                            summary.positive_counts_sum += indexes.len() as u64;
                            by_type[3] += 1;
                        }
                        Kind::Summary => {
                            let pauses = rng.below(4) as u64;
                            series.count += pauses;
                            series.sum += pauses as f64 * series.median;
                            put_fixed64(point, 2, instance.start_ns);
                            put_fixed64(point, 3, time);
                            put_fixed64(point, 4, series.count);
                            put_fixed64(point, 5, series.sum.to_bits());
                            for (q, quantile) in QUANTILES.iter().enumerate() {
                                part.clear();
                                put_fixed64(part, 1, quantile.to_bits());
                                put_fixed64(part, 2, (series.median * (1 + q * q) as f64 * (0.9 + 0.2 * rng.unit())).to_bits());
                                put_bytes(point, 6, part);
                            }
                            summary.count_sum += series.count;
                            summary.quantile_values += QUANTILES.len() as u64;
                            by_type[4] += 1;
                        }
                    }
                    put_bytes(data, 1, point);
                    by_metric[m] += 1;
                    points += 1;
                }
                match def.kind {
                    Kind::SumInt { monotonic } => {
                        put_varint_field(data, 2, 2);
                        put_varint_field(data, 3, u64::from(monotonic));
                    }
                    Kind::SumDoubleDelta => {
                        put_varint_field(data, 2, 1);
                        put_varint_field(data, 3, 1);
                    }
                    Kind::Histogram => put_varint_field(data, 2, 2),
                    Kind::Exponential => put_varint_field(data, 2, 1),
                    Kind::GaugeInt | Kind::GaugeDouble | Kind::Summary => {}
                }
                metric.clear();
                put_bytes(metric, 1, def.name.as_bytes());
                put_bytes(metric, 2, def.description.as_bytes());
                put_bytes(metric, 3, def.unit.as_bytes());
                put_bytes(metric, data_field, data);
                put_bytes(scope_metrics, 2, metric);
            }
            put_bytes(scope_metrics, 3, SCHEMA_URL);
            put_bytes(resource_metrics, 2, scope_metrics);
        }
        put_bytes(resource_metrics, 3, SCHEMA_URL);
        put_bytes(request, 1, resource_metrics);
        by_service[instance.service] += points;
        summary.points += points;
        self.buffered += points as usize;
    }

    /// Fill the next request: instances export in turn until it holds
    /// `batch` points or `total` points have been made in all. Returns the
    /// points it holds, none when there is nothing left to make.
    fn request(&mut self, total: u64, batch: usize) -> u32 {
        self.request.clear();
        self.buffered = 0;
        while self.summary.points < total && self.buffered < batch {
            let i = self.order[self.next];
            self.export(i, self.start_ns + self.round * self.interval_ns);
            self.next += 1;
            if self.next == self.order.len() {
                self.next = 0;
                self.round += 1;
            }
        }
        self.buffered as u32
    }

    /// What was made, with the counts under their names.
    fn finish(mut self) -> Summary {
        let kinds = [crate::points::GAUGE, crate::points::SUM, crate::points::HISTOGRAM, crate::points::EXPONENTIAL_HISTOGRAM, crate::points::SUMMARY];
        self.summary.by_type = kinds.iter().zip(self.by_type).map(|(kind, n)| (kind.to_string(), n)).collect();
        self.summary.by_metric = METRICS.iter().zip(self.by_metric).map(|(def, n)| (def.name.to_string(), n)).collect();
        self.summary.by_service = self.names.iter().zip(&self.by_service).map(|(name, n)| (name.clone(), *n)).collect();
        self.summary
    }
}

pub fn run_point_gen(args: PointGenArgs) -> Result<()> {
    let started = std::time::Instant::now();
    let mut generator = Generator::new(&args);
    let mut writer = PayloadWriter::create(&args.out, args.encoding)?;
    loop {
        let rows = generator.request(args.points, args.batch_points.max(1));
        if rows == 0 {
            break;
        }
        generator.summary.requests += 1;
        generator.summary.otlp_bytes += generator.request.len() as u64;
        writer.write(&compress(args.encoding, &generator.request)?, rows, generator.request.len() as u32)?;
    }
    let (frames, bytes) = (writer.frames, writer.bytes);
    writer.finish()?;
    let summary = generator.finish();
    eprintln!(
        "wrote {} points of {} series of {} instances in {frames} requests: {} OTLP bytes, {:.1} a point, {bytes} in the file, in {:.1} s",
        summary.points,
        summary.series,
        summary.instances,
        summary.otlp_bytes,
        summary.otlp_bytes as f64 / summary.points.max(1) as f64,
        started.elapsed().as_secs_f64()
    );
    let json = serde_json::to_string(&summary)?;
    match &args.summary {
        Some(path) => std::fs::write(path, json + "\n")?,
        None => println!("{json}"),
    }
    Ok(())
}

fn test_args(points: u64, seed: u64) -> PointGenArgs {
    PointGenArgs {
        out: PathBuf::new(),
        points,
        batch_points: 500,
        services: 12,
        instances: 2,
        routes: 8,
        seed,
        start_secs: 1_758_585_600,
        interval_secs: 10.0,
        encoding: Encoding::Identity,
        summary: None,
    }
}

/// Data points as the generator makes them, decoded as the table holds
/// them, with what the generator counted: for the tests of what is done
/// with a batch of points, here and in the reader.
#[doc(hidden)]
pub fn generated(points: u64, seed: u64) -> (arrow::array::RecordBatch, Summary) {
    let args = test_args(points, seed);
    let mut generator = Generator::new(&args);
    let (mut decoder, mut builder) = (crate::points::PointDecoder::new(), crate::points::PointBatchBuilder::new());
    loop {
        let rows = generator.request(args.points, args.batch_points);
        if rows == 0 {
            break;
        }
        assert_eq!(crate::points::count_data_points(&generator.request).unwrap(), u64::from(rows));
        assert_eq!(decoder.decode(&generator.request, &mut builder), rows as usize);
        generator.summary.requests += 1;
        generator.summary.otlp_bytes += generator.request.len() as u64;
    }
    (builder.finish().0, generator.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::points::col;
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{Float64Type, Int64Type};

    #[test]
    fn generated_metrics_decode_to_the_points_that_were_counted() {
        let (batch, summary) = generated(20_000, 7);
        assert_eq!(batch.num_rows() as u64, summary.points);
        assert!((20_000..20_100).contains(&summary.points), "{}", summary.points);
        assert_eq!(summary.instances, 24);
        // Every instance has the same series: 36 with eight routes.
        assert_eq!(summary.series, 24 * 36);

        let column = |name: &str| batch.column_by_name(name).unwrap().clone();
        let mut by_type: BTreeMap<String, u64> = BTreeMap::new();
        for kind in column(col::METRIC_TYPE).as_string::<i32>().iter() {
            *by_type.entry(kind.unwrap().to_string()).or_default() += 1;
        }
        assert_eq!(by_type, summary.by_type);
        assert_eq!(by_type.len(), 5);
        let mut by_metric: BTreeMap<String, u64> = BTreeMap::new();
        for name in column(col::METRIC_NAME).as_string::<i32>().iter() {
            *by_metric.entry(name.unwrap().to_string()).or_default() += 1;
        }
        assert_eq!(by_metric, summary.by_metric);
        let mut by_service: BTreeMap<String, u64> = BTreeMap::new();
        for name in column(col::SERVICE_NAME).as_string::<i32>().iter() {
            *by_service.entry(name.unwrap().to_string()).or_default() += 1;
        }
        assert_eq!(by_service, summary.by_service);

        let ints = column(col::VALUE_INT);
        let ints = ints.as_primitive::<Int64Type>();
        assert_eq!((ints.len() - ints.null_count()) as u64, summary.value_int_points);
        assert_eq!(ints.iter().flatten().sum::<i64>(), summary.value_int_sum);
        let doubles = column(col::VALUE_DOUBLE);
        assert_eq!((doubles.len() - doubles.null_count()) as u64, summary.value_double_points);
        assert_eq!(column(col::COUNT).as_primitive::<Int64Type>().iter().flatten().sum::<i64>() as u64, summary.count_sum);
        let sum_of = |name: &str| column(name).as_list::<i32>().values().as_primitive::<Int64Type>().values().iter().sum::<i64>() as u64;
        assert_eq!(sum_of(col::BUCKET_COUNTS), summary.bucket_counts_sum);
        assert_eq!(sum_of(col::POSITIVE_COUNTS), summary.positive_counts_sum);
        assert_eq!(column(col::QUANTILE_VALUES).as_list::<i32>().values().len() as u64, summary.quantile_values);
        assert_eq!(column(col::QUANTILES).as_list::<i32>().values().as_primitive::<Float64Type>().values()[..3], QUANTILES);
        assert_eq!(column(col::EXEMPLARS).as_list::<i32>().values().len() as u64, summary.exemplars);
        assert!(summary.exemplars > 0);

        let times = column(col::TIMESTAMP_NS);
        let times = times.as_primitive::<Int64Type>().values();
        assert_eq!(*times.iter().min().unwrap() as u64, summary.min_time_ns);
        assert_eq!(*times.iter().max().unwrap() as u64, summary.max_time_ns);

        // The series the summary names: its points, and the last count.
        let (names, counts) = (column(col::METRIC_NAME), column(col::COUNT));
        let (resource, point) = (column(col::RESOURCE_ATTRIBUTES), column(col::POINT_ATTRIBUTES));
        let has = |map: &arrow::array::MapArray, row: usize, key: &str, value: &str| {
            let entries = map.value(row);
            let (keys, values) = (entries.column(0).as_string::<i32>(), entries.column(1).as_string::<i32>());
            (0..entries.len()).any(|i| keys.value(i) == key && values.value(i) == value)
        };
        // The status code is sent as a number, and kept as one.
        let numbers = column(col::POINT_ATTRIBUTES_TYPED[0]);
        let has_number = |row: usize, key: &str, value: i64| {
            let map = numbers.as_map();
            let (keys, values) = (crate::batch::map_keys(map), map.values().as_primitive::<Int64Type>());
            (map.value_offsets()[row] as usize..map.value_offsets()[row + 1] as usize).any(|i| keys.value(i) == key && values.value(i) == value)
        };
        let rows: Vec<usize> = (0..batch.num_rows())
            .filter(|&row| {
                names.as_string::<i32>().value(row) == summary.sample_metric
                    && has(resource.as_map(), row, "service.instance.id", &summary.sample_instance)
                    && has(point.as_map(), row, "http.route", &summary.sample_route)
                    && has_number(row, "http.response.status_code", 200)
            })
            .collect();
        assert_eq!(rows.len() as u64, summary.sample_points);
        assert!(summary.sample_points > 10);
        assert_eq!(counts.as_primitive::<Int64Type>().value(*rows.last().unwrap()) as u64, summary.sample_last_count);
    }

    #[test]
    fn the_same_seed_makes_the_same_points() {
        let (a, b, other) = (generated(3_000, 3).0, generated(3_000, 3).0, generated(3_000, 4).0);
        assert_eq!(a, b);
        assert_ne!(a, other);
    }

    #[test]
    fn a_written_file_holds_the_requests_that_were_counted() {
        let dir = std::env::temp_dir().join(format!("siglake-pointgen-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (out, summary) = (dir.join("points.otlp"), dir.join("points.json"));
        run_point_gen(PointGenArgs { out: out.clone(), summary: Some(summary.clone()), ..test_args(5_000, 1) }).unwrap();
        let counted: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&summary).unwrap()).unwrap();
        let payloads = crate::payload_file::PayloadFile::open(&out).unwrap();
        assert_eq!(payloads.len() as u64, counted["requests"].as_u64().unwrap());
        let (mut rows, mut bytes) = (0u64, 0u64);
        for i in 0..payloads.len() {
            let frame = payloads.frame(i);
            assert_eq!(crate::points::count_data_points(&frame.body).unwrap(), u64::from(frame.rows));
            rows += u64::from(frame.rows);
            bytes += frame.body.len() as u64;
        }
        assert_eq!(rows, counted["points"].as_u64().unwrap());
        assert_eq!(bytes, counted["otlp_bytes"].as_u64().unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }
}
