//! `siglake s3-bench`: how fast this machine can put objects into the store.
//!
//! The ingest pipeline uploads far less than the store accepts, so its own
//! runs say nothing about where the store would start to bind. This uploads
//! incompressible objects of a fixed size as fast as a given number of
//! concurrent puts allows and reports the rate.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use bytes::Bytes;
use clap::Args;
use object_store::{ObjectStoreExt, PutPayload};
use serde::Serialize;

use crate::bench::append_result;
use crate::sink::{SinkSpec, Store};

#[derive(Args, Debug)]
pub struct S3BenchArgs {
    /// Where to put the objects: s3://bucket/prefix or file:///dir.
    #[arg(long)]
    pub sink: SinkSpec,
    #[arg(long, default_value = "us-west-2")]
    pub region: String,
    #[arg(long, default_value_t = 20)]
    pub object_mb: usize,
    /// Puts in flight at once.
    #[arg(long, default_value_t = 32)]
    pub concurrency: usize,
    #[arg(long, default_value_t = 20.0)]
    pub seconds: f64,
    #[arg(long, default_value_t = 8)]
    pub io_threads: usize,
    #[arg(long, default_value = "")]
    pub label: String,
    #[arg(long)]
    pub out: Option<std::path::PathBuf>,
}

#[derive(Debug, Serialize)]
struct S3BenchResult {
    label: String,
    object_mb: usize,
    concurrency: usize,
    seconds: f64,
    objects: u64,
    mb_per_s: f64,
    objects_per_s: f64,
    put_ms_p50: f64,
    put_ms_p99: f64,
    errors: u64,
}

pub fn run_s3_bench(args: S3BenchArgs) -> Result<()> {
    let Some(store) = Store::open(&args.sink, &args.region)? else { bail!("give a real sink, not null") };
    // Incompressible, so nothing along the way can shrink it.
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let body: Vec<u8> = (0..(args.object_mb << 20) / 8)
        .flat_map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()
        })
        .collect();
    let body = Bytes::from(body);

    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(args.io_threads.max(1)).enable_all().build()?;
    let stop = Arc::new(AtomicBool::new(false));
    let (objects, errors) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let run = uuid::Uuid::now_v7().simple().to_string();
    let started = Instant::now();
    let mut latencies: Vec<u32> = rt.block_on(async {
        let mut tasks = Vec::new();
        for task in 0..args.concurrency {
            let (store, body, stop, objects, errors, run) =
                (store.clone(), body.clone(), stop.clone(), objects.clone(), errors.clone(), run.clone());
            tasks.push(tokio::spawn(async move {
                let mut lat = Vec::new();
                let mut n = 0u64;
                while !stop.load(Relaxed) {
                    let key = store.key(&format!("s3bench/{run}/{task:03}-{n:06}.bin"));
                    let t = Instant::now();
                    match store.store.put(&key, PutPayload::from(body.clone())).await {
                        Ok(_) => {
                            lat.push(t.elapsed().as_millis() as u32);
                            objects.fetch_add(1, Relaxed);
                        }
                        Err(_) => {
                            errors.fetch_add(1, Relaxed);
                        }
                    }
                    // Keep the bucket small: the object has served its purpose.
                    let _ = store.store.delete(&key).await;
                    n += 1;
                }
                lat
            }));
        }
        tokio::time::sleep(Duration::from_secs_f64(args.seconds)).await;
        stop.store(true, Relaxed);
        let mut all = Vec::new();
        for task in tasks {
            all.extend(task.await.unwrap_or_default());
        }
        all
    });
    // The clock stops when the last put returns, so the rate is every object
    // put over all the time it took, stragglers included.
    let seconds = started.elapsed().as_secs_f64();
    latencies.sort_unstable();
    let pct = |p: f64| latencies.get(((latencies.len().max(1) - 1) as f64 * p) as usize).copied().unwrap_or(0) as f64;
    let done = objects.load(Relaxed);
    let result = S3BenchResult {
        label: args.label.clone(),
        object_mb: args.object_mb,
        concurrency: args.concurrency,
        seconds,
        objects: done,
        mb_per_s: done as f64 * (body.len() as f64 / 1e6) / seconds,
        objects_per_s: done as f64 / seconds,
        put_ms_p50: pct(0.5),
        put_ms_p99: pct(0.99),
        errors: errors.load(Relaxed),
    };
    append_result(&args.out, &result)
}
