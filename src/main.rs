use anyhow::Result;
use clap::{Parser, Subcommand};

#[global_allocator]
static GLOBAL: siglake::heap::Counted = siglake::heap::Counted::new();

#[derive(Parser)]
#[command(name = "siglake", version = siglake::version::version(), about = "OTLP in, Parquet and Iceberg out: ingest and compaction")]
struct Cli {
    /// Where a merge puts by the sections of an index that it cannot send
    /// to the store yet: a directory on a local disk, made if it is not
    /// there. `none` holds them in memory. Without this, a directory in the
    /// system's place for temporary files: name a directory on a disk where
    /// that place is itself held in memory.
    #[arg(long, global = true, value_name = "DIR")]
    scratch_dir: Option<std::path::PathBuf>,
    /// The mebibytes of its sources' rows a merge may have read from the
    /// store and not yet written (64). Less is less memory a merge under
    /// way, and a merge that may take longer.
    #[arg(long, global = true, value_name = "MIB")]
    merge_read_ahead_mib: Option<u64>,
    /// The parts of a merged file, of 16 MiB each, on their way to the
    /// store at once (4). Less is less memory a merge under way, and a
    /// merge that may take longer.
    #[arg(long, global = true, value_name = "N")]
    merge_uploads: Option<usize>,
    /// A merge copies its sources' row groups as they are, but those of
    /// fewer rows than this (65536) that follow one another it reads and
    /// writes again as groups of about 262144, in the same order: a table
    /// fed slowly is otherwise left in the small groups it was written in.
    /// 0 copies every row group.
    #[arg(long, global = true, value_name = "ROWS")]
    merge_small_group_rows: Option<usize>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Convert a slice of the source corpus into a file of OTLP requests.
    Prep(siglake::bench::PrepArgs),
    /// Write a file of OTLP trace requests, made up from a seed.
    GenTraces(siglake::spangen::SpanGenArgs),
    /// Write a payload file of generated OTLP metrics requests.
    GenMetrics(siglake::pointgen::PointGenArgs),
    /// Convert NDJSON log documents into a file of OTLP request payloads.
    PrepNdjson(siglake::ndjson::NdjsonArgs),
    /// Drive the worker pool from a payload file, with no network.
    Bench(siglake::bench::BenchArgs),
    /// Time the text-index builders alone on decoded files.
    IndexBench(siglake::indexbench::IndexBenchArgs),
    /// Run the OTLP endpoint.
    Serve(siglake::server::ServeArgs),
    /// Send OTLP log requests to a server.
    Loadgen(siglake::loadgen::LoadgenArgs),
    /// Rewrite a payload file so that its records' times span many days.
    StretchTime(siglake::stretch::StretchArgs),
    /// Write a payload file's requests again as OTLP's JSON.
    PayloadJson(siglake::payload_json::PayloadJsonArgs),
    /// Measure how fast this machine can put objects into the store.
    S3Bench(siglake::s3bench::S3BenchArgs),
    /// Many writers committing to one table, and nothing else.
    CommitBench(siglake::commitbench::CommitBenchArgs),
    /// Put a table's small data files together into large ones.
    Merge(siglake::merge::MergeArgs),
    /// Keep a table compacted from a machine of its own.
    Compact(siglake::compact::CompactArgs),
    /// Write the list of a table's files that a reader gets in one request.
    FileList(siglake::merge::FileListArgs),
    /// Take old versions of a table, and the files they alone name, out of the store.
    Upkeep(siglake::upkeep::UpkeepArgs),
    /// Gather the rows of a table's common terms from the index of every file into one object.
    Pack(siglake::pack::PackArgs),
    /// What the catalog that SIGLAKE_CATALOG names holds, and tables put into it or taken out.
    Catalog(siglake::catalog::CatalogArgs),
    /// Make a table under the root that servers of several tables write, ahead of any request for it.
    MakeTable(siglake::server::MakeTableArgs),
    /// Make a workspace's tables of logs, traces and metrics under that root.
    MakeWorkspace(siglake::server::MakeWorkspaceArgs),
    /// Say how long a table keeps its rows, or write down how long it is to.
    Retention(siglake::server::RetentionArgs),
}

fn main() -> Result<()> {
    // Before anything else: see the module.
    siglake::processor::check();
    siglake::heap::count_if_asked();
    // Before any thread: see the module.
    if let Err(err) = siglake::descriptors::make_room() {
        eprintln!("no room was made for file descriptors ahead of need: {err}");
    }
    let cli = Cli::parse();
    if let Some(dir) = cli.scratch_dir {
        siglake::merge::set_scratch((dir.as_os_str() != "none").then_some(dir));
    }
    siglake::merge::set_held(cli.merge_read_ahead_mib.map(|mib| mib << 20), cli.merge_uploads);
    if let Some(rows) = cli.merge_small_group_rows {
        siglake::merge::set_small_group_rows(rows);
    }
    match cli.command {
        Command::Prep(args) => siglake::bench::run_prep(args),
        Command::GenTraces(args) => siglake::spangen::run_span_gen(args),
        Command::GenMetrics(args) => siglake::pointgen::run_point_gen(args),
        Command::PrepNdjson(args) => siglake::ndjson::run_prep_ndjson(args),
        Command::Bench(args) => siglake::bench::run_bench(args),
        Command::IndexBench(args) => siglake::indexbench::run_index_bench(args),
        Command::Serve(args) => siglake::server::run_serve(args),
        Command::Loadgen(args) => siglake::loadgen::run_loadgen(args),
        Command::StretchTime(args) => siglake::stretch::run_stretch(args),
        Command::PayloadJson(args) => siglake::payload_json::run_payload_json(args),
        Command::S3Bench(args) => siglake::s3bench::run_s3_bench(args),
        Command::CommitBench(args) => siglake::commitbench::run_commit_bench(args),
        Command::Merge(args) => siglake::merge::run_merge(args),
        Command::Compact(args) => siglake::compact::run_compact(args),
        Command::FileList(args) => siglake::merge::run_file_list(args),
        Command::Upkeep(args) => siglake::upkeep::run_upkeep(args),
        Command::Pack(args) => siglake::pack::run_pack(args),
        Command::Catalog(args) => siglake::catalog::run_catalog(args),
        Command::MakeTable(args) => siglake::server::run_make_table(args),
        Command::MakeWorkspace(args) => siglake::server::run_make_workspace(args),
        Command::Retention(args) => siglake::server::run_retention(args),
    }
}
