//! siglake: a prototype OTLP ingest path.
//!
//! OTLP requests are accepted by per-core ingest threads, grouped into
//! segments, and handed to shared-nothing workers that decode the protobuf
//! straight into columns, encode Parquet, and upload it. A committer folds the
//! finished files into Iceberg snapshots off the hot path.

pub mod aggregates;
pub mod allowed;
pub mod avro;
pub mod batch;
pub mod behind;
pub mod bench;
pub mod catalog;
pub mod claims;
pub mod commit;
pub mod commitbench;
pub mod compact;
pub mod convert;
pub mod descriptors;
pub mod engine;
pub mod fold;
pub mod faults;
pub mod heap;
pub mod held;
pub mod iceberg;
pub mod index;
pub mod keys;
pub mod limits;
pub mod indexbench;
pub mod loadgen;
#[cfg(test)]
mod damaged;
#[cfg(test)]
mod malformed;
#[cfg(test)]
mod stops;
pub mod merge;
pub mod merger;
pub mod metrics;
pub mod ndjson;
pub mod otlp;
pub mod otlp_json;
pub mod pack;
pub mod parquet_out;
pub mod payload_file;
pub mod pb;
pub mod repairs;
pub mod pipeline;
pub mod pointgen;
pub mod points;
pub mod processor;
pub mod retime;
pub mod room;
pub mod version;
pub mod s3bench;
pub mod seen;
pub mod seg2;
pub mod server;
pub mod sink;
pub mod spangen;
pub mod spans;
pub mod payload_json;
pub mod stretch;
pub mod tally;
pub mod tokens;
pub mod upkeep;
pub mod wal;
pub mod wire;
mod work;
