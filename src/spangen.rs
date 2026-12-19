//! Made-up traces for load tests, written as a payload file of
//! `ExportTraceServiceRequest`s.
//!
//! There is no corpus of traces among the benchmark's data, so these are
//! generated: a fixed set of services, each with a few instances and a few
//! operations, and traces that are trees of server, client, database and
//! internal spans across them. The same seed makes the same file. A request
//! holds the spans of many resources, as a collector's batch does.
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
use crate::pb::{put_bytes, put_fixed32, put_fixed64, put_varint_field};

#[derive(Args, Debug)]
pub struct SpanGenArgs {
    /// Payload file to write.
    #[arg(long)]
    pub out: PathBuf,
    /// Spans to write, to the end of the trace that reaches the number.
    #[arg(long, default_value_t = 10_000_000)]
    pub spans: u64,
    /// Spans per request, about.
    #[arg(long, default_value_t = 2000)]
    pub batch_spans: usize,
    /// Services.
    #[arg(long, default_value_t = 40)]
    pub services: usize,
    /// Instances of each service: each is a resource of its own.
    #[arg(long, default_value_t = 3)]
    pub instances: usize,
    /// The same seed makes the same file.
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// When the first trace starts, in seconds since 1970. The default is
    /// 2025-09-23T00:00:00Z.
    #[arg(long, default_value_t = 1_758_585_600)]
    pub start_secs: u64,
    /// The seconds over which the traces start.
    #[arg(long, default_value_t = 1800.0)]
    pub seconds: f64,
    /// Compress each request body: none, gzip or zstd.
    #[arg(long, default_value = "none")]
    pub encoding: Encoding,
    /// Write what was generated here, as one JSON object.
    #[arg(long)]
    pub summary: Option<PathBuf>,
    /// Give each resource attributes that are no strings, as a process's
    /// own resource has them: `process.pid` and
    /// `k8s.container.restart_count` whole numbers, `process.cpu.limit` a
    /// decimal and `k8s.node.spot` a boolean; and each scope a whole
    /// number, `build`. Without it a file is what it was before the
    /// generator could.
    #[arg(long)]
    pub typed_resources: bool,
}

/// What a file holds, counted as it was written.
#[derive(Debug, Default, Serialize)]
pub struct Summary {
    pub spans: u64,
    pub traces: u64,
    pub requests: u64,
    /// Bytes of the requests before compression.
    pub otlp_bytes: u64,
    /// Spans whose status is an error.
    pub error_spans: u64,
    pub events: u64,
    pub spans_with_events: u64,
    pub links: u64,
    pub min_start_ns: u64,
    pub max_start_ns: u64,
    pub duration_ns_sum: u64,
    pub by_service: BTreeMap<String, u64>,
    /// By span kind, as OTLP numbers them.
    pub by_kind: BTreeMap<u32, u64>,
    /// One trace to look for: its id in hex, and how many spans it has.
    pub sample_trace_id: String,
    pub sample_trace_spans: u64,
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

    #[inline]
    fn chance(&mut self, p: f64) -> bool {
        self.unit() < p
    }

    /// Normally distributed around 0 with deviation 1.
    fn gauss(&mut self) -> f64 {
        let (a, b) = (self.unit().max(1e-12), self.unit());
        (-2.0 * a.ln()).sqrt() * (std::f64::consts::TAU * b).cos()
    }

    /// Nanoseconds around `median_ms`, most within a few times of it.
    fn duration(&mut self, median_ms: f64, spread: f64) -> u64 {
        ((median_ms.ln() + spread * self.gauss()).exp().clamp(0.05, 30_000.0) * 1e6) as u64
    }

    fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
        &of[self.below(of.len())]
    }
}

const SERVICE_NAMES: [&str; 24] = [
    "frontend", "gateway", "checkout", "cart", "payment", "shipping", "inventory", "catalog", "search", "recommendation", "auth", "user", "email", "notification",
    "ad", "currency", "quote", "fraud", "ledger", "orders", "pricing", "reviews", "media", "geo",
];
const RESOURCES: [&str; 12] = ["items", "orders", "users", "carts", "payments", "quotes", "shipments", "products", "reviews", "sessions", "invoices", "offers"];
const METHODS: [&str; 4] = ["GET", "GET", "POST", "PUT"];
const DB_SYSTEMS: [&str; 3] = ["postgresql", "mysql", "redis"];
const DB_OPERATIONS: [&str; 4] = ["SELECT", "SELECT", "INSERT", "UPDATE"];
const INTERNAL: [&str; 8] = ["validate", "serialize", "authorize", "render", "price", "rank", "dedupe", "enrich"];
const AGENTS: [&str; 6] = [
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64; rv:127.0) Gecko/20100101 Firefox/127.0",
    "okhttp/4.12.0",
    "python-requests/2.32.3",
    "Go-http-client/2.0",
];
const ERRORS: [(&str, &str); 8] = [
    ("java.net.SocketTimeoutException", "Read timed out"),
    ("io.grpc.StatusRuntimeException", "UNAVAILABLE: upstream connect error or disconnect/reset before headers"),
    ("org.postgresql.util.PSQLException", "ERROR: deadlock detected"),
    ("java.lang.IllegalStateException", "cart is empty"),
    ("redis.clients.jedis.exceptions.JedisConnectionException", "Unexpected end of stream"),
    ("PaymentDeclinedError", "card was declined by the issuer"),
    ("context.DeadlineExceeded", "context deadline exceeded"),
    ("ValidationError", "quantity must be greater than zero"),
];
const SCOPES: [(&str, &str); 3] = [("io.opentelemetry.http", "2.4.0"), ("io.opentelemetry.jdbc", "2.4.0"), ("app", "1.0.0")];
const LANGUAGES: [&str; 4] = ["java", "go", "python", "nodejs"];
const ZONES: [&str; 3] = ["us-west-2a", "us-west-2b", "us-west-2c"];

struct Service {
    name: String,
    /// Method and route of each operation it serves.
    routes: Vec<(&'static str, String)>,
    /// Its database and the tables it reads, if it has one.
    db: Option<(&'static str, Vec<&'static str>)>,
    /// The services it calls.
    calls: Vec<usize>,
}

/// The spans of one scope of one resource, waiting for the next request.
#[derive(Default)]
struct Bucket {
    spans: Vec<u8>,
}

struct Generator {
    rng: Rng,
    services: Vec<Service>,
    instances: usize,
    /// Each resource, encoded: `instances` of each service, in order.
    resources: Vec<Vec<u8>>,
    /// Each scope, encoded.
    scopes: Vec<Vec<u8>>,
    /// By resource and scope.
    buckets: Vec<Bucket>,
    buffered: usize,
    summary: Summary,
    span: Vec<u8>,
    kv: Vec<u8>,
    any: Vec<u8>,
    part: Vec<u8>,
    text: String,
}

/// Append a `KeyValue` whose value is a string as field `field` of `out`.
fn put_text(out: &mut Vec<u8>, field: u32, key: &str, value: &str, kv: &mut Vec<u8>, any: &mut Vec<u8>) {
    any.clear();
    put_bytes(any, 1, value.as_bytes());
    kv.clear();
    put_bytes(kv, 1, key.as_bytes());
    put_bytes(kv, 2, any);
    put_bytes(out, field, kv);
}

/// Append a `KeyValue` whose value is a decimal as field `field` of `out`.
fn put_decimal(out: &mut Vec<u8>, field: u32, key: &str, value: f64, kv: &mut Vec<u8>, any: &mut Vec<u8>) {
    any.clear();
    put_fixed64(any, 4, value.to_bits());
    kv.clear();
    put_bytes(kv, 1, key.as_bytes());
    put_bytes(kv, 2, any);
    put_bytes(out, field, kv);
}

/// Append a `KeyValue` whose value is a boolean as field `field` of `out`.
fn put_truth(out: &mut Vec<u8>, field: u32, key: &str, value: bool, kv: &mut Vec<u8>, any: &mut Vec<u8>) {
    any.clear();
    put_varint_field(any, 2, u64::from(value));
    kv.clear();
    put_bytes(kv, 1, key.as_bytes());
    put_bytes(kv, 2, any);
    put_bytes(out, field, kv);
}

/// Append a `KeyValue` whose value is an integer as field `field` of `out`.
fn put_number(out: &mut Vec<u8>, field: u32, key: &str, value: u64, kv: &mut Vec<u8>, any: &mut Vec<u8>) {
    any.clear();
    put_varint_field(any, 3, value);
    kv.clear();
    put_bytes(kv, 1, key.as_bytes());
    put_bytes(kv, 2, any);
    put_bytes(out, field, kv);
}

impl Generator {
    fn new(args: &SpanGenArgs) -> Generator {
        let mut rng = Rng(args.seed);
        let n = args.services.max(2);
        let instances = args.instances.max(1);
        // The first services are the edge. Every service past it is called
        // by one before it, so that all of them are reached, and every
        // service calls two after it.
        let mut calls: Vec<Vec<usize>> = vec![Vec::new(); n];
        for s in n.min(3)..n {
            calls[rng.below(s)].push(s);
        }
        for (s, calls) in calls.iter_mut().enumerate().take(n - 1) {
            for _ in 0..2 {
                calls.push(s + 1 + rng.below(n - s - 1));
            }
        }
        let mut services = Vec::with_capacity(n);
        for (s, calls) in calls.into_iter().enumerate() {
            let name = match s / SERVICE_NAMES.len() {
                0 => SERVICE_NAMES[s].to_string(),
                round => format!("{}-{round}", SERVICE_NAMES[s % SERVICE_NAMES.len()]),
            };
            let routes = (0..6)
                .map(|i| {
                    let resource = RESOURCES[(s + i) % RESOURCES.len()];
                    let method = METHODS[(s + i) % METHODS.len()];
                    (method, if i % 2 == 0 { format!("/api/v1/{resource}") } else { format!("/api/v1/{resource}/{{id}}") })
                })
                .collect();
            let db = (s % 5 != 0).then(|| (DB_SYSTEMS[s % DB_SYSTEMS.len()], (0..3).map(|i| RESOURCES[(s + 2 * i) % RESOURCES.len()]).collect()));
            services.push(Service { name, routes, db, calls });
        }
        let (mut kv, mut any) = (Vec::new(), Vec::new());
        let mut resources = Vec::with_capacity(n * instances);
        for (s, service) in services.iter().enumerate() {
            for i in 0..instances {
                let mut r = Vec::new();
                let host = format!("ip-10-{}-{}-{}", s % 250, i, 10 + (s * 7 + i) % 200);
                let mut put = |key: &str, value: &str| put_text(&mut r, 1, key, value, &mut kv, &mut any);
                put("service.name", &service.name);
                put("service.namespace", "shop");
                put("service.version", &format!("1.{}.{}", s % 9, s % 4));
                put("service.instance.id", &format!("{}-{i}", service.name));
                put("host.name", &host);
                put("k8s.pod.name", &format!("{}-{:05x}-{i}", service.name, s * 4099 + 77));
                put("k8s.namespace.name", "shop");
                put("deployment.environment.name", "production");
                put("cloud.region", "us-west-2");
                put("cloud.availability_zone", ZONES[(s + i) % ZONES.len()]);
                put("telemetry.sdk.language", LANGUAGES[s % LANGUAGES.len()]);
                put("telemetry.sdk.name", "opentelemetry");
                put("telemetry.sdk.version", "1.40.0");
                if args.typed_resources {
                    // A pid a few instances share, restarts most have none
                    // of, four limits and one node in three a spot node.
                    put_number(&mut r, 1, "process.pid", (1 + (s * 7 + i * 13) % 40) as u64, &mut kv, &mut any);
                    put_number(&mut r, 1, "k8s.container.restart_count", ((s + i) % 5 / 4 * (1 + s % 3)) as u64, &mut kv, &mut any);
                    put_decimal(&mut r, 1, "process.cpu.limit", [0.25, 0.5, 1.0, 2.0][(s + i) % 4], &mut kv, &mut any);
                    put_truth(&mut r, 1, "k8s.node.spot", (s + i) % 3 == 0, &mut kv, &mut any);
                }
                resources.push(r);
            }
        }
        let scopes = SCOPES
            .iter()
            .map(|(name, version)| {
                let mut scope = Vec::new();
                put_bytes(&mut scope, 1, name.as_bytes());
                put_bytes(&mut scope, 2, version.as_bytes());
                if args.typed_resources {
                    put_number(&mut scope, 3, "build", 1000 + name.len() as u64, &mut kv, &mut any);
                }
                scope
            })
            .collect();
        let buckets = (0..n * instances * SCOPES.len()).map(|_| Bucket::default()).collect();
        let summary = Summary { min_start_ns: u64::MAX, ..Default::default() };
        Generator { rng, services, instances, resources, scopes, buckets, buffered: 0, summary, span: Vec::new(), kv: Vec::new(), any: Vec::new(), part: Vec::new(), text: String::new() }
    }

    fn id<const N: usize>(&mut self) -> [u8; N] {
        let mut id = [0u8; N];
        for chunk in id.chunks_mut(8) {
            let bytes = self.rng.next().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
        id[0] |= 1;
        id
    }

    /// One trace that starts at `start`. Returns its id and how many spans it has.
    fn trace(&mut self, start: u64) -> ([u8; 16], u64) {
        let trace_id: [u8; 16] = self.id();
        // The edge takes most of the traffic, the first service most of all.
        let edge = self.services.len().min(3);
        let service = if self.rng.chance(0.6) { 0 } else { self.rng.below(edge) };
        let duration = self.rng.duration(40.0, 0.9);
        let mut left = 60u32;
        let before = self.summary.spans;
        let mut fails = self.rng.chance(0.015);
        self.served(&trace_id, None, service, start, duration, 0, &mut left, &mut fails);
        self.summary.traces += 1;
        (trace_id, self.summary.spans - before)
    }

    /// A span of `kind` of `service`, written into the bucket of one of its
    /// instances and of `scope`. `attributes` are its own, encoded as field 9.
    #[allow(clippy::too_many_arguments)]
    fn emit(&mut self, trace_id: &[u8; 16], span_id: &[u8; 8], parent: Option<&[u8; 8]>, service: usize, scope: usize, name: &str, kind: u32, start: u64, duration: u64, attributes: &[u8], error: Option<usize>) {
        let span = &mut self.span;
        span.clear();
        put_bytes(span, 1, trace_id);
        put_bytes(span, 2, span_id);
        if self.rng.chance(0.02) {
            put_bytes(span, 3, b"rojo=00f067aa0ba902b7");
        }
        if let Some(parent) = parent {
            put_bytes(span, 4, parent);
        }
        put_bytes(span, 5, name.as_bytes());
        put_varint_field(span, 6, u64::from(kind));
        put_fixed64(span, 7, start);
        put_fixed64(span, 8, start + duration);
        span.extend_from_slice(attributes);
        let mut events = 0u64;
        let linked = kind == 2 && self.rng.chance(0.005);
        if let Some(which) = error {
            let (kind, message) = ERRORS[which];
            let part = &mut self.part;
            part.clear();
            put_fixed64(part, 1, start + duration - duration / 8);
            put_bytes(part, 2, b"exception");
            put_text(part, 3, "exception.type", kind, &mut self.kv, &mut self.any);
            put_text(part, 3, "exception.message", message, &mut self.kv, &mut self.any);
            self.text.clear();
            for frame in 0..4 {
                use std::fmt::Write;
                let _ = writeln!(self.text, "\tat shop.{}.Handler.{}(Handler.java:{})", self.services[service].name, INTERNAL[(which + frame) % INTERNAL.len()], 40 + 17 * frame + which);
            }
            put_text(part, 3, "exception.stacktrace", &self.text, &mut self.kv, &mut self.any);
            put_bytes(span, 11, part);
            events += 1;
            // status: message, then code ERROR.
            part.clear();
            put_bytes(part, 2, message.as_bytes());
            put_varint_field(part, 3, 2);
            put_bytes(span, 15, part);
            self.summary.error_spans += 1;
        } else if self.rng.chance(0.06) {
            let part = &mut self.part;
            part.clear();
            put_fixed64(part, 1, start + duration / 3);
            let name = *self.rng.pick(&["cache.miss", "retry", "queue.wait"]);
            put_bytes(part, 2, name.as_bytes());
            put_number(part, 3, "attempt", 1 + self.rng.below(3) as u64, &mut self.kv, &mut self.any);
            put_bytes(span, 11, part);
            events += 1;
        }
        if linked {
            let other = [self.rng.next() | 1, self.rng.next(), self.rng.next() | 1];
            let part = &mut self.part;
            part.clear();
            put_bytes(part, 1, &[other[0].to_le_bytes(), other[1].to_le_bytes()].concat());
            put_bytes(part, 2, &other[2].to_le_bytes());
            put_text(part, 4, "messaging.operation.type", "process", &mut self.kv, &mut self.any);
            put_fixed32(part, 6, 1);
            put_bytes(span, 13, part);
            self.summary.links += 1;
        }
        put_fixed32(span, 16, 1);

        let instance = self.rng.below(self.instances);
        let bucket = &mut self.buckets[(service * self.instances + instance) * SCOPES.len() + scope];
        put_bytes(&mut bucket.spans, 2, span);
        self.buffered += 1;

        let s = &mut self.summary;
        s.spans += 1;
        s.events += events;
        s.spans_with_events += u64::from(events > 0);
        s.min_start_ns = s.min_start_ns.min(start);
        s.max_start_ns = s.max_start_ns.max(start);
        s.duration_ns_sum += duration;
        *s.by_kind.entry(kind).or_default() += 1;
        match s.by_service.get_mut(&self.services[service].name) {
            Some(n) => *n += 1,
            None => {
                s.by_service.insert(self.services[service].name.clone(), 1);
            }
        }
    }

    /// A request served by `service`, and under it what serving it takes:
    /// calls to other services, queries, and work of its own. Returns
    /// whether it failed.
    #[allow(clippy::too_many_arguments)]
    fn served(&mut self, trace_id: &[u8; 16], parent: Option<&[u8; 8]>, service: usize, start: u64, duration: u64, depth: u32, left: &mut u32, fails: &mut bool) -> bool {
        *left = left.saturating_sub(1);
        let span_id: [u8; 8] = self.id();
        let children = match (depth >= 4 || *left < 4, self.rng.below(100)) {
            (true, _) => 0,
            (_, 0..=19) => 0,
            (_, 20..=54) => 1,
            (_, 55..=79) => 2,
            (_, 80..=92) => 3,
            _ => 5,
        };
        let mut failed = false;
        let slice = duration / (children as u64 + 1);
        for child in 0..children {
            if *left == 0 {
                break;
            }
            let child_start = start + slice / 2 + slice * child as u64;
            let child_duration = (slice as f64 * (0.3 + 0.6 * self.rng.unit())) as u64;
            let calls = &self.services[service].calls;
            let what = self.rng.below(100);
            if what < 45 && !calls.is_empty() {
                let callee = calls[self.rng.below(calls.len())];
                failed |= self.called(trace_id, &span_id, service, callee, child_start, child_duration, depth + 1, left, fails);
            } else if what < 80 && self.services[service].db.is_some() {
                failed |= self.queried(trace_id, &span_id, service, child_start, child_duration, left, fails);
            } else {
                *left = left.saturating_sub(1);
                let id: [u8; 8] = self.id();
                let name = format!("{}.{}", self.services[service].name, self.rng.pick(&INTERNAL));
                let mut attributes = Vec::new();
                put_text(&mut attributes, 9, "code.function.name", &name, &mut self.kv, &mut self.any);
                put_number(&mut attributes, 9, "thread.id", 1 + self.rng.below(64) as u64, &mut self.kv, &mut self.any);
                self.emit(trace_id, &id, Some(&span_id), service, 2, &name, 1, child_start, child_duration, &attributes, None);
            }
        }
        // A leaf of a trace that is to fail fails; what called it fails
        // with it, most of the time.
        if children == 0 && *fails {
            *fails = false;
            failed = true;
        }
        let failed = failed && (children == 0 || self.rng.chance(0.6));
        let (method, route) = {
            let routes = &self.services[service].routes;
            let (method, route) = &routes[self.rng.below(routes.len())];
            (*method, route.clone())
        };
        let path = route.replace("{id}", &format!("{}", self.rng.below(5_000_000)));
        let name = format!("{method} {route}");
        let mut attributes = Vec::new();
        let (kv, any) = (&mut self.kv, &mut self.any);
        put_text(&mut attributes, 9, "http.request.method", method, kv, any);
        put_text(&mut attributes, 9, "http.route", &route, kv, any);
        put_text(&mut attributes, 9, "url.path", &path, kv, any);
        let status = if failed { 500 } else if self.rng.chance(0.01) { 404 } else { 200 };
        put_number(&mut attributes, 9, "http.response.status_code", status, kv, any);
        put_text(&mut attributes, 9, "server.address", &format!("{}.shop.internal", self.services[service].name), kv, any);
        put_text(&mut attributes, 9, "network.protocol.version", "1.1", kv, any);
        if depth == 0 {
            put_text(&mut attributes, 9, "client.address", &format!("203.0.{}.{}", self.rng.below(250), self.rng.below(250)), kv, any);
            put_text(&mut attributes, 9, "user_agent.original", self.rng.pick(&AGENTS), kv, any);
            put_text(&mut attributes, 9, "user.id", &format!("u-{}", self.rng.below(5_000_000)), kv, any);
        }
        let error = failed.then(|| self.rng.below(ERRORS.len()));
        self.emit(trace_id, &span_id, parent, service, 0, &name, 2, start, duration, &attributes, error);
        failed
    }

    /// A call from `service` to `callee`: the client's span, and under it
    /// what the callee does.
    #[allow(clippy::too_many_arguments)]
    fn called(&mut self, trace_id: &[u8; 16], parent: &[u8; 8], service: usize, callee: usize, start: u64, duration: u64, depth: u32, left: &mut u32, fails: &mut bool) -> bool {
        *left = left.saturating_sub(1);
        let span_id: [u8; 8] = self.id();
        let network = duration / 20;
        let failed = self.served(trace_id, Some(&span_id), callee, start + network, duration - 2 * network, depth, left, fails);
        let host = format!("{}.shop.internal", self.services[callee].name);
        let mut attributes = Vec::new();
        let (kv, any) = (&mut self.kv, &mut self.any);
        put_text(&mut attributes, 9, "http.request.method", "POST", kv, any);
        put_text(&mut attributes, 9, "url.full", &format!("http://{host}:8080/api/v1"), kv, any);
        put_text(&mut attributes, 9, "server.address", &host, kv, any);
        put_number(&mut attributes, 9, "server.port", 8080, kv, any);
        put_number(&mut attributes, 9, "http.response.status_code", if failed { 500 } else { 200 }, kv, any);
        let error = failed.then(|| self.rng.below(ERRORS.len()));
        self.emit(trace_id, &span_id, Some(parent), service, 0, "POST", 3, start, duration, &attributes, error);
        failed
    }

    /// A query `service` sends its database.
    #[allow(clippy::too_many_arguments)]
    fn queried(&mut self, trace_id: &[u8; 16], parent: &[u8; 8], service: usize, start: u64, duration: u64, left: &mut u32, fails: &mut bool) -> bool {
        *left = left.saturating_sub(1);
        let span_id: [u8; 8] = self.id();
        let (system, table) = {
            let (system, tables) = self.services[service].db.as_ref().expect("a service that queries has a database");
            (*system, tables[self.rng.below(tables.len())])
        };
        let operation = *self.rng.pick(&DB_OPERATIONS);
        let failed = *fails && self.rng.chance(0.3);
        if failed {
            *fails = false;
        }
        let name = format!("{operation} {table}");
        let mut attributes = Vec::new();
        let (kv, any) = (&mut self.kv, &mut self.any);
        put_text(&mut attributes, 9, "db.system.name", system, kv, any);
        put_text(&mut attributes, 9, "db.namespace", &self.services[service].name, kv, any);
        put_text(&mut attributes, 9, "db.operation.name", operation, kv, any);
        put_text(&mut attributes, 9, "db.collection.name", table, kv, any);
        let text = match operation {
            "SELECT" => format!("SELECT * FROM {table} WHERE id = ?"),
            "INSERT" => format!("INSERT INTO {table} (id, body, updated_at) VALUES (?, ?, ?)"),
            _ => format!("UPDATE {table} SET body = ?, updated_at = ? WHERE id = ?"),
        };
        put_text(&mut attributes, 9, "db.query.text", &text, kv, any);
        put_text(&mut attributes, 9, "server.address", &format!("{}-db.shop.internal", self.services[service].name), kv, any);
        put_number(&mut attributes, 9, "db.response.returned_rows", self.rng.below(50) as u64, kv, any);
        let error = failed.then_some(2);
        self.emit(trace_id, &span_id, Some(parent), service, 1, &name, 3, start, duration, &attributes, error);
        failed
    }

    /// The spans waiting, as one `ExportTraceServiceRequest`, and how many
    /// they are.
    fn request(&mut self, out: &mut Vec<u8>) -> u32 {
        out.clear();
        let (mut resource_spans, mut scope_spans) = (Vec::new(), Vec::new());
        for (r, resource) in self.resources.iter().enumerate() {
            let buckets = &mut self.buckets[r * SCOPES.len()..(r + 1) * SCOPES.len()];
            if buckets.iter().all(|bucket| bucket.spans.is_empty()) {
                continue;
            }
            resource_spans.clear();
            put_bytes(&mut resource_spans, 1, resource);
            for (bucket, scope) in buckets.iter_mut().zip(&self.scopes) {
                if bucket.spans.is_empty() {
                    continue;
                }
                scope_spans.clear();
                put_bytes(&mut scope_spans, 1, scope);
                scope_spans.extend_from_slice(&bucket.spans);
                put_bytes(&mut scope_spans, 3, b"https://opentelemetry.io/schemas/1.34.0");
                put_bytes(&mut resource_spans, 2, &scope_spans);
                bucket.spans.clear();
            }
            put_bytes(&mut resource_spans, 3, b"https://opentelemetry.io/schemas/1.34.0");
            put_bytes(out, 1, &resource_spans);
        }
        std::mem::take(&mut self.buffered) as u32
    }
}

pub fn run_span_gen(args: SpanGenArgs) -> Result<()> {
    let started = std::time::Instant::now();
    let mut generator = Generator::new(&args);
    let mut writer = PayloadWriter::create(&args.out, args.encoding)?;
    let mut request = Vec::new();
    let (start_ns, over_ns) = (args.start_secs * 1_000_000_000, args.seconds.max(1.0) * 1e9);
    let mut flush = |generator: &mut Generator, writer: &mut PayloadWriter| -> Result<()> {
        let rows = generator.request(&mut request);
        if rows > 0 {
            generator.summary.requests += 1;
            generator.summary.otlp_bytes += request.len() as u64;
            writer.write(&compress(args.encoding, &request)?, rows, request.len() as u32)?;
        }
        Ok(())
    };
    let mut sample: Option<([u8; 16], u64)> = None;
    while generator.summary.spans < args.spans {
        // Traces start one after another over the time asked for, a little
        // apart from where an even pace would put them.
        let at = generator.summary.spans as f64 / args.spans.max(1) as f64 * over_ns;
        let start = start_ns + at as u64 + generator.rng.below(1_000_000) as u64;
        let (trace_id, spans) = generator.trace(start);
        // The first trace of a few spans past the first thousand: one to
        // look for in the table.
        if sample.is_none() && generator.summary.traces > 1000 && spans >= 5 {
            sample = Some((trace_id, spans));
        }
        if generator.buffered >= args.batch_spans {
            flush(&mut generator, &mut writer)?;
        }
    }
    flush(&mut generator, &mut writer)?;
    let (frames, bytes) = (writer.frames, writer.bytes);
    writer.finish()?;
    let mut summary = generator.summary;
    if let Some((trace_id, spans)) = sample {
        summary.sample_trace_id = trace_id.iter().map(|b| format!("{b:02x}")).collect();
        summary.sample_trace_spans = spans;
    }
    eprintln!(
        "wrote {} spans of {} traces in {frames} requests: {} OTLP bytes, {:.1} a span, {bytes} in the file, in {:.1} s",
        summary.spans,
        summary.traces,
        summary.otlp_bytes,
        summary.otlp_bytes as f64 / summary.spans.max(1) as f64,
        started.elapsed().as_secs_f64()
    );
    let json = serde_json::to_string(&summary)?;
    match &args.summary {
        Some(path) => std::fs::write(path, json + "\n")?,
        None => println!("{json}"),
    }
    Ok(())
}

/// Spans as the generator makes them, decoded as the table holds them: for
/// the tests of what is done with a batch of spans, here and in the
/// reader.
#[doc(hidden)]
pub fn generated(spans: u64, seed: u64) -> arrow::array::RecordBatch {
    let args = SpanGenArgs {
        out: PathBuf::new(),
        spans,
        batch_spans: 500,
        services: 12,
        instances: 2,
        seed,
        start_secs: 1_758_585_600,
        seconds: 60.0,
        encoding: Encoding::Identity,
        summary: None,
        typed_resources: true,
    };
    let mut generator = Generator::new(&args);
    let (mut decoder, mut builder) = (crate::spans::SpanDecoder::new(), crate::spans::SpanBatchBuilder::new());
    let mut request = Vec::new();
    while generator.summary.spans < spans {
        generator.trace(args.start_secs * 1_000_000_000 + generator.summary.spans * 1_000_000);
        if generator.buffered >= args.batch_spans {
            generator.request(&mut request);
            decoder.decode(&request, &mut builder);
        }
    }
    generator.request(&mut request);
    decoder.decode(&request, &mut builder);
    builder.finish().0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::payload_file::PayloadFile;
    use crate::spans::{col, SpanBatchBuilder, SpanDecoder};
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::{Int32Type, Int64Type};

    #[test]
    fn generated_traces_decode_to_the_spans_that_were_counted() {
        let dir = std::env::temp_dir().join(format!("siglake-spangen-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (out, summary) = (dir.join("spans.otlp"), dir.join("spans.json"));
        let args = |seed: u64, out: &std::path::Path| SpanGenArgs {
            out: out.to_path_buf(),
            spans: 20_000,
            batch_spans: 500,
            services: 30,
            instances: 2,
            seed,
            start_secs: 1_758_585_600,
            seconds: 60.0,
            encoding: Encoding::Zstd,
            summary: Some(summary.clone()),
            typed_resources: false,
        };
        run_span_gen(args(7, &out)).unwrap();
        let said: serde_json::Value = serde_json::from_slice(&std::fs::read(&summary).unwrap()).unwrap();
        let spans = said["spans"].as_u64().unwrap();
        assert!((20_000..20_060).contains(&spans), "{spans} spans");

        let file = PayloadFile::open(&out).unwrap();
        assert_eq!((file.total_rows(), file.len() as u64), (spans, said["requests"].as_u64().unwrap()));
        let (mut decoder, mut builder) = (SpanDecoder::new(), SpanBatchBuilder::new());
        let mut raw = 0u64;
        for i in 0..file.len() {
            let frame = file.frame(i);
            let payload = zstd::stream::decode_all(&frame.body[..]).unwrap();
            assert_eq!(crate::otlp::count_log_records(&payload).unwrap(), u64::from(frame.rows));
            assert_eq!(decoder.decode(&payload, &mut builder), frame.rows as usize);
            raw += payload.len() as u64;
        }
        assert_eq!(raw, said["otlp_bytes"].as_u64().unwrap());
        let (batch, info) = builder.finish();
        assert_eq!(batch.num_rows() as u64, spans);
        assert_eq!((info.min_ts_ns as u64, info.max_ts_ns as u64), (said["min_start_ns"].as_u64().unwrap(), said["max_start_ns"].as_u64().unwrap()));

        // What the table would hold is what the generator counted.
        let int = |name: &str| batch.column_by_name(name).unwrap().as_primitive::<Int32Type>().clone();
        let long = |name: &str| batch.column_by_name(name).unwrap().as_primitive::<Int64Type>().clone();
        assert_eq!(int(col::STATUS_CODE).values().iter().filter(|&&code| code == 2).count() as u64, said["error_spans"].as_u64().unwrap());
        assert!(said["error_spans"].as_u64().unwrap() > 20);
        assert_eq!(long(col::DURATION_NS).values().iter().map(|&d| d as u64).sum::<u64>(), said["duration_ns_sum"].as_u64().unwrap());
        let events = batch.column_by_name(col::EVENTS).unwrap().as_list::<i32>();
        assert_eq!(events.values().len() as u64, said["events"].as_u64().unwrap());
        assert_eq!((0..events.len()).filter(|&row| events.value_length(row) > 0).count() as u64, said["spans_with_events"].as_u64().unwrap());
        assert_eq!(batch.column_by_name(col::LINKS).unwrap().as_list::<i32>().values().len() as u64, said["links"].as_u64().unwrap());
        let services = batch.column_by_name(col::SERVICE_NAME).unwrap().as_string::<i32>();
        let mut by_service: BTreeMap<String, u64> = BTreeMap::new();
        services.iter().flatten().for_each(|name| *by_service.entry(name.to_string()).or_default() += 1);
        assert_eq!(serde_json::to_value(&by_service).unwrap(), said["by_service"]);
        assert_eq!(by_service.len(), 30);
        let mut by_kind: BTreeMap<String, u64> = BTreeMap::new();
        int(col::SPAN_KIND).values().iter().for_each(|kind| *by_kind.entry(kind.to_string()).or_default() += 1);
        assert_eq!(serde_json::to_value(&by_kind).unwrap(), said["by_kind"]);

        // Every span but a trace's first has a parent, and the parent is a
        // span of the same trace.
        let (traces, ids, parents) = (
            batch.column_by_name(col::TRACE_ID).unwrap().as_fixed_size_binary(),
            batch.column_by_name(col::SPAN_ID).unwrap().as_fixed_size_binary(),
            batch.column_by_name(col::PARENT_SPAN_ID).unwrap().as_fixed_size_binary(),
        );
        let known: std::collections::HashSet<(&[u8], &[u8])> = (0..batch.num_rows()).map(|row| (traces.value(row), ids.value(row))).collect();
        assert_eq!(known.len(), batch.num_rows());
        let roots = (0..batch.num_rows()).filter(|&row| parents.is_null(row)).count() as u64;
        assert_eq!(roots, said["traces"].as_u64().unwrap());
        assert!((0..batch.num_rows()).all(|row| parents.is_null(row) || known.contains(&(traces.value(row), parents.value(row)))));
        // The trace to look for has the spans it is said to have.
        let sample = said["sample_trace_id"].as_str().unwrap();
        let hex = |id: &[u8]| id.iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!((0..batch.num_rows()).filter(|&row| hex(traces.value(row)) == sample).count() as u64, said["sample_trace_spans"].as_u64().unwrap());

        // The same seed makes the same file, another seed another.
        let (again, other) = (dir.join("again.otlp"), dir.join("other.otlp"));
        run_span_gen(args(7, &again)).unwrap();
        run_span_gen(args(8, &other)).unwrap();
        assert!(std::fs::read(&out).unwrap() == std::fs::read(&again).unwrap());
        assert!(std::fs::read(&out).unwrap() != std::fs::read(&other).unwrap());
        std::fs::remove_dir_all(&dir).unwrap();

        // Asked to, the generator gives each resource a pid, a count of
        // restarts, a limit and whether its node is a spot node, and each
        // scope a build: numbers and a boolean, which keep their types.
        let typed = generated(2_000, 3);
        let keys_of = |batch: &arrow::array::RecordBatch, name: &str| -> (Vec<String>, usize) {
            // A map no span was sent a value of is no column of the batch.
            let Some(map) = batch.column_by_name(name) else { return (Vec::new(), 0) };
            let mut keys: Vec<String> = crate::batch::map_keys(map.as_map()).iter().flatten().map(str::to_string).collect();
            let entries = keys.len();
            keys.sort_unstable();
            keys.dedup();
            (keys, entries)
        };
        let named = |keys: &[&str]| keys.iter().map(|key| key.to_string()).collect::<Vec<_>>();
        let rows = typed.num_rows();
        assert_eq!(keys_of(&typed, "resource_attributes_int"), (named(&["k8s.container.restart_count", "process.pid"]), 2 * rows));
        assert_eq!(keys_of(&typed, "resource_attributes_double"), (named(&["process.cpu.limit"]), rows));
        assert_eq!(keys_of(&typed, "resource_attributes_bool"), (named(&["k8s.node.spot"]), rows));
        assert_eq!(keys_of(&typed, "scope_attributes_int"), (named(&["build"]), rows));
        assert_eq!((keys_of(&typed, "scope_attributes_double").1, keys_of(&typed, "scope_attributes_bool").1), (0, 0));
        // And not asked, none: a span's own numbers are all that are.
        assert_eq!((keys_of(&batch, "resource_attributes_int").1, keys_of(&batch, "resource_attributes_bool").1, keys_of(&batch, "scope_attributes_int").1), (0, 0, 0));
        assert!(keys_of(&batch, "span_attributes_int").0.contains(&"http.response.status_code".to_string()));
    }
}
