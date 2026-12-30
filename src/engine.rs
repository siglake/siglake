//! Wiring shared by `serve` and `bench`: the I/O runtime, the uploader, the
//! worker pool and the committer.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Args;

use crate::batch::{Partition, Shape};
use crate::behind::{Behind, By, Refusal};
use crate::commit::{spawn_committer, CommitConfig, CommitterHandle};
use crate::index::IndexSet;
use crate::merge::Policy;
use crate::merger::MergeConfig;
use crate::upkeep::UpkeepConfig;
use crate::metrics::Metrics;
use crate::parquet_out::{Codec, ParquetOptions, RowOrder};
use crate::pipeline::{Pipeline, PipelineConfig, SegmentSender, Stage};
use crate::sink::{IndexAttach, SinkSpec, Store, UploadOptions, Uploader};

fn default_workers() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4)
}

/// What `--merge-keep-mb` is where the process has the memory for it.
pub const MERGE_KEEP_MIB: u64 = 4096;

/// What `--merge-keep-mb` is unless told, in a process that may count on
/// so many bytes: [`MERGE_KEEP_MIB`] from 32 GiB up, and below that a
/// sixteenth of the memory, or a quarter of what there is beyond 16 GiB
/// where that is more, so that it falls to the sixteenth without a step.
/// A MiB kept is several resident ([`EngineArgs::merge_keep_mb`]): a
/// server of four workers in 8 GiB that kept an eighth was killed for
/// memory at its first merge of merged files, and held with a sixteenth.
/// Memory that could not be read (zero) leaves the default as it is.
pub fn merge_keep_for(may_count_on: u64) -> u64 {
    match may_count_on >> 20 {
        0 => MERGE_KEEP_MIB,
        mib => MERGE_KEEP_MIB.min((mib / 16).max((mib / 4).saturating_sub(MERGE_KEEP_MIB))),
    }
}

/// How many merges run at once where nobody said (`--merge-jobs`): three, two
/// where the process may count on less than 8 GiB and one under 5.3 (5,462
/// MiB). A merge holds up to 4 MiB of each section of each of its sources'
/// indexes, and rows that do not compress have indexes of about their own
/// size: one of 55 such files is a gigabyte, whatever the memory.
fn merge_jobs_for(may_count_on: u64) -> usize {
    match may_count_on >> 20 {
        0 => 3,
        mib => (mib as usize * 3 / 8192).clamp(1, 3),
    }
}

/// The MiB of requests that a worker's batch ends at where nobody said
/// (`--batch-mb`): one of long rows is held four times over while it is
/// written, as its rows, those in order, their index and their file, and the
/// requests that wait behind it are beside. Three workers are counted at the
/// least: with one or two there are the merges beside as well, and as many
/// batches as tables take rows at once, since a table's first is held back by
/// none.
pub(crate) fn batch_mb_for(workers: usize, may_count_on: u64) -> usize {
    match may_count_on >> 20 {
        0 => 512,
        mib => (mib as usize / workers.max(3) / 7).clamp(64, 512),
    }
}

#[derive(Args, Debug, Clone)]
pub struct EngineArgs {
    /// Worker threads that decode, sort, encode and hand off files.
    #[arg(long, default_value_t = default_workers())]
    pub workers: usize,
    /// Flush a worker's batch at this many rows. Memory per worker grows with
    /// it; throughput does not.
    #[arg(long, default_value_t = 1 << 19)]
    pub batch_rows: usize,
    /// Flush a worker's batch at this many MiB of decoded OTLP. Unless told,
    /// 512, or a seventh of the memory the process may use for each worker
    /// where that is less, of which three are counted at the least (146 with
    /// one worker in 3 GiB, 438 with three in 9).
    #[arg(long)]
    pub batch_mb: Option<usize>,
    /// The MiB that a server's requests, batches, files on their way and
    /// merges may hold together before its batches end sooner and wait for
    /// one another to be written, and its merges for them, ten seconds at the
    /// most: a target and not a bound, which the process may be over. Unless
    /// told, three quarters of the memory the process may use less 16 MiB for
    /// each worker, and half of that memory at the least. While what is held
    /// is less this changes nothing. 0 for no such target.
    #[arg(long)]
    pub ingest_memory_mb: Option<usize>,
    /// The most different terms the text of one row group of a file may
    /// hold (a file is one row group unless --row-group-rows is under the
    /// rows of a batch, or long values of its resources or scopes end one
    /// sooner: --dictionary-page-mib): a file is ended where its rows hold as
    /// many, and the batch's rows after them begin another, in the same
    /// commit. A
    /// worker builds a file's index of terms in a table of them, which
    /// rows whose words are mostly their own (ids, addresses, encoded
    /// bytes) fill by the row, and this holds that table to a quarter of a
    /// GiB a worker, half a GiB with what puts its terms in order and
    /// places their rows. A term longer than sixteen bytes holds several
    /// times what a shorter one does and counts as four. A worker whose
    /// file was cut takes fewer rows a batch from then on, and more again
    /// when its files hold few terms. Rows with eight or more words of
    /// their own each (two, where the words are longer than sixteen bytes)
    /// are cut at the default batch and written as two to three times the
    /// files. A file of the logs of the two corpora this was measured on
    /// holds a tenth of the default at the most with every term counted as
    /// one, so under four tenths of it however many of its terms are
    /// longer than sixteen bytes, and is not cut. Zero is no bound; any
    /// other value under 1048576 is refused, since a bound near what
    /// ordinary files hold ends every file early: a file of those logs as
    /// full as the fullest would reach 1048576 were five in nine of its
    /// terms longer than sixteen bytes. It bounds the text column's terms
    /// in the index of words by row group (seg2 or seg3 in --index; the
    /// default holds seg3): not --index inverted or all, not the values of
    /// attributes and fields, not the filter of a file's terms (term-bloom
    /// in --index, which the default does not hold) where the file has
    /// several row groups, and not the files that a fold makes of late
    /// rows, in a server that merges or in a compactor.
    #[arg(long, default_value_t = crate::pipeline::MAX_FILE_TERMS, value_parser = crate::pipeline::file_terms_asked)]
    pub max_file_terms: usize,
    /// Flush a worker's batch when its oldest row is this many seconds old.
    #[arg(long, default_value_t = 5.0)]
    pub max_batch_age_secs: f64,
    /// Keep rows in arrival order instead of sorting each file by timestamp.
    /// The same as --order arrival.
    #[arg(long)]
    pub no_sort: bool,
    /// The order of the rows in each file: time, arrival, service (by
    /// service name, then time), service-severity (service name, severity
    /// number, time), service-severity-text (service name, severity number,
    /// severity text, time), service-severity-body (service name, severity
    /// number, severity text, how the text begins without its numbers and
    /// identifiers, time) or service-scope-severity (service name, scope
    /// name, severity number, severity text, time).
    ///
    /// The default is service-severity-body. It puts the rows of one service and
    /// severity together, and within them the rows whose text begins alike,
    /// in time order: rows written from one pattern hold the same words, so
    /// the rows of a common word are a few long runs. The index is a third
    /// smaller than with the rows of a service and severity in time order
    /// (service-severity-text, the default before), the table a twentieth
    /// smaller, and a question reads less; sorting by the text costs ingest
    /// about 8%.
    #[arg(long, overrides_with = "order")]
    pub order: Option<RowOrder>,
    /// Parquet compression: zstd[:level], snappy, lz4 or none.
    #[arg(long, default_value = "zstd")]
    pub codec: Codec,
    /// Rows per Parquet row group.
    #[arg(long, default_value_t = 1 << 20)]
    pub row_group_rows: usize,
    /// Rows per page of the columns that are maps of attributes. A row
    /// found through its file's keys is read to be checked, and what is
    /// read of a map is the page the row is in: fewer rows a page make that
    /// less, and a file's list of its pages longer.
    #[arg(long, default_value_t = ParquetOptions::default().map_page_rows)]
    pub map_page_rows: usize,
    /// Keep, for each column chunk, the least and greatest key and value of
    /// each map of attributes and how many are missing. Off: they are of
    /// every key of every row together, and of every value under any key,
    /// so no reader can leave a file out by them, and keeping them compares
    /// every entry of every row as it is written.
    #[arg(long, default_value_t = false, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "map_statistics")]
    pub map_statistics: bool,
    /// The most mebibytes of distinct values a column's dictionary may hold
    /// in one row group. A column whose values outgrow it has the rest of
    /// that row group's values written each in full.
    #[arg(long, default_value_t = ParquetOptions::default().dictionary_page_bytes >> 20)]
    pub dictionary_page_mib: usize,
    /// Carry what a resource and a scope say, their attributes, names and
    /// versions, and a metric's description and unit, from the decoder to the
    /// file with each string kept once, the rows holding numbers: the rows of
    /// one resource repeat it, and the strings are neither copied for each nor
    /// looked up again when the file is written. On
    /// unless `--repeated-maps=false`; and always for the rest of a request
    /// that is more than one batch holds.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "repeated_maps")]
    pub repeated_maps: bool,
    /// How many rows of a file as ingest writes it must hold an attribute
    /// for it to be a term of the file's index, which needs no checking;
    /// the rows of the others are found through the file's keys.
    #[arg(long, default_value_t = 16)]
    pub attribute_term_rows: u32,
    /// Indexes built for each file: none, all, or a comma-separated list of
    /// time-buckets, group-counts, trigram, inverted (and trigram-ref,
    /// inverted-ref for the original algorithms).
    ///
    /// The default is what the read path answers from: rows per time
    /// bucket and per value of the counted columns, every word with where
    /// it stands, the values of the service, severity and scope columns,
    /// each row's minute, and in a table of spans the rows of each trace,
    /// and attribute values by the table's shape. Logs
    /// and spans have those of the resource and of the scope
    /// (`resource-attributes`): what a pod, a host or a deployment is
    /// asked for by. A table of metric data points has those of every
    /// attribute (`attributes`), since a series is asked for by them. A
    /// list given here is the whole of what is built: one without either
    /// word has no attribute values. `none` writes Parquet alone, at a
    /// higher rate and with every question a scan. Whatever the list, a
    /// word is a run of letters and digits of any script (`any-script`,
    /// which a table's own list then names).
    #[arg(long, overrides_with = "index", value_parser = IndexSet::asked)]
    pub index: Option<IndexSet>,
    /// How far workers take each batch: decode, encode or full.
    #[arg(long, default_value = "full")]
    pub stage: Stage,
    /// Where files go: null, file:///dir, s3://bucket/prefix or gs://bucket/prefix.
    #[arg(long, default_value = "null")]
    pub sink: SinkSpec,
    #[arg(long, default_value = "us-west-2")]
    pub region: String,
    /// The table's name in the catalog, namespace.name, where a catalog
    /// keeps it (SIGLAKE_CATALOG): `default.` and the last part of the
    /// table's location when not given.
    #[arg(long)]
    pub catalog_table: Option<String>,
    /// Make the table anew where the files of one lie that the catalog does
    /// not have: after `siglake catalog forget`, or a catalog's database put
    /// back to before the table was made. Without this no table is made over
    /// them, and `siglake catalog point` puts the one that was there back.
    /// With it upkeep deletes the old one's files, with their rows. For one
    /// start of the server whose own table it is (`--sink`), or for `siglake
    /// create-table`. It is never for the tables that requests name: a server
    /// that has only those does not start with it. Take it out again after.
    #[arg(long)]
    pub make_over_old_files: bool,

    /// Go on from the version of a table that the catalog names where a later
    /// one was made, without what was committed in that: after the catalog's
    /// database was put back to an earlier time. Without this such a table is
    /// not opened, and `siglake catalog point` has the catalog name the later
    /// one again. It is for every table that is opened: give it for one start.
    #[arg(long)]
    pub go_on_from_older_version: bool,
    /// Uploads in flight before workers block.
    #[arg(long, default_value_t = 32)]
    pub max_uploads: usize,
    /// The MiB of files on their way to the store at once, for all the
    /// tables of the server together, before workers block: 4096, or an
    /// eighth of the memory the process may use where that is less. One
    /// larger than this goes by itself.
    #[arg(long, default_value_t = crate::metrics::an_eighth_at_most(4 << 10, crate::metrics::memory_bytes()) as usize)]
    pub max_uploads_mb: usize,
    /// The MiB of files on their way to the store, of all the tables
    /// together, past which the requests for a table are answered 429 while
    /// the store takes none of that table's files: a quarter of
    /// --max-uploads-mb unless told. A file the store refuses is held and
    /// tried until it is taken; this is what keeps such a table from taking
    /// the room of the others, whose files the store takes. 0: its requests
    /// are taken for as long as there is room for any, and the other tables
    /// then wait with it.
    #[arg(long)]
    pub refused_uploads_mb: Option<usize>,
    /// Threads for object-store and catalog I/O.
    #[arg(long, default_value_t = 4)]
    pub io_threads: usize,
    /// Seconds between catalog commits.
    #[arg(long, default_value_t = COMMIT_INTERVAL_SECS)]
    pub commit_interval_secs: f64,
    /// The table written. `otel`: logs, a column per OTLP field, attributes
    /// as maps. `traces`: a row per span. `metrics`: a row per data point.
    #[arg(long, default_value = "otel")]
    pub shape: Shape,
    /// How the table's files are divided: `none`, or `day` for one UTC day
    /// of `timestamp` per file.
    #[arg(long, default_value = "none")]
    pub partition: Partition,
    /// Write a batch's late rows, those of other days than nearly all of the
    /// batch, to a file of their own, listed and merged apart from the
    /// rest, so that the files of rows that came on time each keep to a
    /// short span of time. On unless `--late-files=false`. A table divided
    /// by day has no need of it.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "late_files")]
    pub late_files: bool,
    /// Record each file's per-column sizes, value and null counts and bounds
    /// in the table's manifests, as siglake 0.5's writer does. On unless
    /// `--column-stats=false`: other engines read them to leave files out.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "column_stats")]
    pub column_stats: bool,
    /// Where a data file's index file is recorded: `manifest` for an object
    /// of its own named in the data file's manifest entry, or `statistics`
    /// for one object per commit listed in the table's statistics, which is
    /// where siglake 0.5's reader looks.
    #[arg(long, default_value = "manifest")]
    pub index_attach: IndexAttach,
    /// Skip the Iceberg catalog: files are uploaded and counted, not committed.
    #[arg(long)]
    pub no_catalog: bool,
    /// Keep table-wide aggregates (rows per time bucket, per value of the
    /// counted columns, and the two crossed) current with every commit. Needs
    /// the time-buckets and group-counts indexes, and is left out where
    /// they are not built. On unless `--table-aggregates=false`.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "table_aggregates")]
    pub table_aggregates: bool,
    /// Put the files of commits together into larger ones behind ingest, as
    /// `siglake merge` does afterwards, by Quickwit's merge policy. On unless
    /// `--merge=false`: a table of the small files ingest commits is slow to
    /// ask. Merging them as it went took 7% of the committed rate of the
    /// billion-row load.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "merge")]
    pub merge: bool,
    /// Rows a merged file aims for.
    #[arg(long, default_value_t = 10_000_000)]
    pub merge_target_rows: u64,
    /// Commits of about one size are merged once there are this many...
    #[arg(long, default_value_t = 10)]
    pub merge_factor: usize,
    /// ...and at most this many at once.
    #[arg(long, default_value_t = 12)]
    pub max_merge_factor: usize,
    /// Commits of fewer rows than this are all of the smallest size.
    #[arg(long, default_value_t = 100_000)]
    pub merge_min_level_rows: u64,
    /// Merged files whose newest row is at least `--merge-old-after-secs`
    /// behind the table's newest are put together once more, by
    /// `--merge-old-jobs` merges at once at most, into files of about this
    /// many rows: a table of many days is
    /// then asked through fewer files, and its newest day's files stay as
    /// they are. Zero for never. A billion rows of ninety days loaded
    /// with it took 4% longer and 7% more processor time, its merges
    /// ending two minutes after the load, and were left in 29 files
    /// where there were 110; ten billion were left in 210.
    #[arg(long, default_value_t = 40_000_000)]
    pub merge_old_target_rows: u64,
    /// The most stored bytes the sources of one merged file come to, in
    /// GiB, their indexes not counted: a merge stops short of it, and a
    /// file of half as much or more is left as it is, whatever its rows.
    /// Zero for no bound. Rows of a few hundred bytes never meet it; very
    /// wide rows are left in more, smaller files than the targets in rows
    /// ask for.
    #[arg(long, default_value_t = 128.0)]
    pub merge_max_file_gib: f64,
    #[arg(long, default_value_t = 86_400.0)]
    pub merge_old_after_secs: f64,
    /// Late rows are folded into their days, by whoever puts the files of
    /// days long past together: a file of late rows of several days is
    /// written again once it is not small, or is old, each day's rows to
    /// files of their own, and a day's late rows are then merged with one
    /// another only. A question about one day opens that day's late rows
    /// and no other day's, and a table that keeps its rows for a time lets
    /// late rows go with their days. It costs the late rows being read
    /// and written once more. On unless `--merge-fold-late=false`, in a
    /// table with enough late rows a day (`--merge-fold-day-rows`).
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "merge_fold_late")]
    pub merge_fold_late: bool,
    /// The late rows a day a table is to hold before its late rows are
    /// folded into their days: its rows in files of late rows over the
    /// days from the oldest of them to the newest. Below it a day's late
    /// rows make a small file, and a question about every day opens one
    /// more file for each day: on a billion rows of ninety days with
    /// 390,000 late rows a day, folded all the same, the questions bounded
    /// in time were answered 7 to 14% sooner together and the others took
    /// 22 to 42% longer. 0 folds whatever the table holds.
    #[arg(long, default_value_t = 2_500_000)]
    pub merge_fold_day_rows: u64,
    /// Merges of old files under way at once, at most. A table has one
    /// beside an ingest that keeps every processor busy, and one more for
    /// every two processors the server leaves idle, up to this many: a
    /// server at rest, or one taking rows at half of what it could, catches
    /// up with the old files that wait on the processors it is not using.
    /// All the tables together have no more at work than half of the
    /// processors, or than one and one more for every two idle where that is
    /// more, and one on fewer than four processors. Beyond the first they
    /// begin only while they need together no more than a quarter of the
    /// machine's memory. A billion rows of ninety days from sixteen senders,
    /// which keep every processor busy, loaded at the same rate within 2%
    /// with this at four and at one, with one such merge at a time while
    /// rows came, and the merges ended 98 s after the last row where they
    /// took 153. From three senders, which left two processors idle, 2.71M
    /// rows/s against 2.80M, and the merges ended 23 s after the last row
    /// where they took 194.
    #[arg(long, default_value_t = 4)]
    pub merge_old_jobs: usize,
    /// Rows that wait for merges of old files and for folds of late rows from
    /// which on the server catches up before it takes more: those merges and
    /// folds then have as many places as --merge-old-jobs, no more than half
    /// the processors, whether any is idle or not, until a tenth as many rows
    /// wait. Counted over all its tables. Ten billion rows of ninety days from
    /// sixteen senders, on sixteen processors, were taken 4% more slowly for it
    /// (2.71M rows/s against 2.83M, the mean of two loads of 1.0.3), with no
    /// more than 540M to 554M rows waiting at any time in three such loads where
    /// 1.4 and 2.1 billion waited at the last row and more with every second, and
    /// the table was at rest 4.3 to 4.4 minutes after its last commit where it
    /// took 45. A billion never came to it. And from which on a table is behind,
    /// until fewer than half as many are yet to be merged: the log says so when
    /// one has been for five minutes, and when it no longer is, and
    /// `siglake_tables_behind` counts them. 0: the merges and folds have what the
    /// ingest leaves idle, however many rows wait, and the log says it at
    /// 500,000,000.
    #[arg(long, default_value_t = crate::behind::BEHIND_ROWS)]
    pub merge_old_behind_rows: u64,
    /// Rows of one table that wait so from which on its requests are told to
    /// send again (429 with Retry-After, UNAVAILABLE over gRPC), once each
    /// has waited for --max-wait-secs, if the rows have not come down for
    /// --merge-old-refuse-after-secs, until a merge brings them down or fewer
    /// wait. 0: never. For a server that is sent more than it can merge for
    /// hours, by senders that keep what they have for as long: one that gives
    /// up drops it. Rows of merges that fail count, so where they go on
    /// failing it lasts until they are mended. A table that is opened with as
    /// many has its requests told so at once, until fewer wait; one that is
    /// with more than twice as many, once they have grown.
    #[arg(long, default_value_t = crate::behind::REFUSED_ROWS)]
    pub merge_old_refuse_rows: u64,
    /// Seconds for which those rows have not come down before a table's
    /// requests are told so: they have where fewer are yet to be merged than
    /// at any time since --merge-old-refuse-rows did wait. A day's rows that
    /// fall due at one moment, when a row comes that is dated ahead or the first
    /// after a day without any, come down with every merge that goes through,
    /// and the table's requests are taken; those of a server that is sent more
    /// than it can merge do not. Longer than one merge of old files or fold
    /// takes on the machine. What comes in as long may wait beyond the rows
    /// said. 0: at once.
    #[arg(long, default_value_t = crate::behind::REFUSED_AFTER_SECS)]
    pub merge_old_refuse_after_secs: f64,
    /// Seconds after another server's last commit at which the server that
    /// keeps the table (the one whose turn it is to look over the store,
    /// see --upkeep) takes that server for gone and merges the commits it
    /// left, as that server would have once its rows had stopped. A server
    /// merges the commits that bear its name and no others, so the last
    /// commits of one that never comes back would stay as small as it left
    /// them; Quickwit's merge planner, too, takes only the splits its own
    /// node made. Zero never takes them. A server that comes back under
    /// its name merges its own again.
    #[arg(long, default_value_t = 1800.0)]
    pub merge_left_secs: f64,
    /// Merged files being built at once: each takes a processor while its
    /// index is merged. The default is 3, or 2 where the process may use
    /// less than 8 GiB of memory and 1 under 5.3 (5,462 MiB), where the
    /// merges of old files and the folds of late rows take turns with it as
    /// well.
    #[arg(long, default_value_t = merge_jobs_for(crate::metrics::memory_bytes()))]
    pub merge_jobs: usize,
    /// Threads for the merges' object-store I/O.
    #[arg(long, default_value_t = 2)]
    pub merge_threads: usize,
    /// MiB of committed files kept in memory until their commit is merged,
    /// so that a merge reads nothing back from the store. Zero keeps none.
    /// A server that writes several tables keeps this much for all of
    /// them together. The default is 4096 where the process may use 32 GiB
    /// or more (its container's limit, or the machine's memory), and less
    /// below that: a sixteenth of what it may use, or a quarter of what it
    /// has beyond 16 GiB where that is more. Files that wait for their
    /// commit are kept up to as much again, counted apart, and what a
    /// merge needs beside the files it took is in neither count: a MiB of
    /// this was between 2.5 and 6 MiB resident under a load at full rate.
    #[arg(long, default_value_t = merge_keep_for(crate::metrics::memory_bytes()))]
    pub merge_keep_mb: u64,
    /// MiB of the write-ahead log that may be behind rows written to the
    /// store and not yet committed to their tables. A commit that cannot
    /// be made, with the catalog away or the store refusing, leaves rows
    /// waiting for as long as that lasts, and the server goes on taking
    /// rows into its log meanwhile: past this much the workers wait, and
    /// then the requests, so that the log's disk is not filled. Of the
    /// files that wait, no more than --merge-keep-mb are kept in memory
    /// for their merges. A server that writes several tables has this
    /// much for all of them together. Told nothing: half of what the log's
    /// disk has for it when the server starts, what is free there and what
    /// the log's directory holds already, not of the disk's size; it does not
    /// follow what other data does on the disk afterwards. 65536 with no log.
    #[arg(long)]
    pub max_uncommitted_mb: Option<usize>,
    /// After this many seconds with no rows committed, the commits the
    /// merge policy would have wait for more like them are merged as well,
    /// so a table at rest is not left with the small files of its last
    /// minutes. A file such a merge made is written again only once as many
    /// new rows wait beside it as it holds. Zero never does it.
    #[arg(long, default_value_t = MERGE_QUIET_SECS)]
    pub merge_quiet_secs: f64,
    /// The table has a compactor (`siglake compact`): this server merges
    /// the commits it has just made, whose bytes it still holds, and
    /// leaves the rest to it. The files of days long past are not put
    /// together here, what a writer that left had waiting is not taken,
    /// and the store is not looked over, whatever --merge-old-target-rows,
    /// --merge-left-secs and --retention-secs say. Old snapshots still
    /// leave the metadata with this server's commits (--upkeep-keep-secs).
    #[arg(long)]
    pub compactor: bool,
    /// This server's name among the servers writing the table. Its commits
    /// bear the name, and with --merge it merges the commits that bear it
    /// and no others, so two servers must not share one. The host's name
    /// when not given, as a Quickwit node's id is.
    #[arg(long)]
    pub writer: Option<String>,
    /// Take old versions of the table out of the store as it goes: their
    /// metadata and, where merged files took the place of others, the files
    /// replaced. Without it nothing is ever deleted. On unless
    /// `--upkeep=false`.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "upkeep")]
    pub upkeep: bool,
    /// Seconds a version of the table is kept after another has taken its
    /// place: a question that began on it may still be reading its files.
    /// Quickwit keeps a split it has marked for deletion 32 minutes.
    #[arg(long, default_value_t = 1920.0)]
    pub upkeep_keep_secs: f64,
    /// Seconds between looks over the store. Quickwit's collector runs
    /// every ten minutes.
    #[arg(long, default_value_t = 600.0)]
    pub upkeep_interval_secs: f64,
    /// Files no version of the table names are deleted once they are this
    /// many seconds older than the oldest version kept: Quickwit's day for
    /// a split that was stored and never published. Zero leaves them.
    /// It is to be longer than any merge or fold takes, whose files are
    /// stored before the commit that names them: one that took longer would
    /// put files in the table that are gone.
    #[arg(long, default_value_t = 86_400.0)]
    pub upkeep_orphan_secs: f64,
    /// Seconds the table keeps a row, by the row's own time. A commit's
    /// files leave the table once the newest row of every one of them is
    /// older, at the next look over the store by the server that keeps the
    /// table, and leave the store when the version that named them is
    /// retired: Quickwit's retention policy, which drops a split by the end
    /// of its time range. Needs --upkeep. Zero, the default, keeps every
    /// row.
    #[arg(long, default_value_t = 0.0)]
    pub retention_secs: f64,
}

/// What a file's index holds when `--index` is not given, before the
/// attribute values of the table's shape ([`EngineArgs::index_set`]).
/// The seconds between a server's commits, and those it waits before it
/// merges what a table gone quiet has waiting, where it is told neither:
/// what a sender that waits for a table at rest takes a server to have
/// that does not say (`siglake loadgen --wait-merged`).
pub const COMMIT_INTERVAL_SECS: f64 = 5.0;
pub const MERGE_QUIET_SECS: f64 = 30.0;

pub const DEFAULT_INDEX: &str = "time-buckets,group-counts,seg3,positions,fields,minutes,keys,any-script";

impl EngineArgs {
    /// What the server's merges are planned by, as these settings say.
    pub(crate) fn merge_policy(&self) -> Policy {
        Policy {
            target_rows: self.merge_target_rows,
            merge_factor: self.merge_factor,
            max_merge_factor: self.max_merge_factor,
            min_level_rows: self.merge_min_level_rows,
            old_target_rows: if self.compactor { 0 } else { self.merge_old_target_rows },
            old_after_ns: (self.merge_old_after_secs * 1e9) as i64,
            fold_late: self.merge_fold_late && !self.compactor,
            max_file_bytes: Policy::bytes_of_gib(self.merge_max_file_gib),
        }
    }

    /// The store of the table these settings name, as its catalog keeps it
    /// when there is one. `None`: no table (`--sink null`).
    pub fn table_store(&self) -> Result<Option<Store>> {
        Ok(match (Store::open(&self.sink, &self.region)?, &self.catalog_table) {
            (Some(store), Some(name)) => match store.pointer.clone() {
                Some(pointer) => Some(store.in_catalog(pointer.catalog.clone(), crate::catalog::TableName::parse(name)?)),
                None => Some(store),
            },
            (store, _) => store,
        })
    }

    /// What a table these settings make is made as.
    pub fn table_options(&self) -> crate::iceberg::TableOptions {
        let index = self.index_set();
        crate::iceberg::TableOptions {
            shape: self.shape,
            partition: self.partition,
            sorted: self.row_order() == RowOrder::Time,
            positions: index.positions,
            fields: index.fields,
            minutes: index.minutes,
            attributes: index.attributes_of(),
            index: Some(index),
            over_old: self.make_over_old_files,
            from_older: self.go_on_from_older_version,
        }
    }

    /// The indexes to build: those asked for, or the default of the shape.
    pub fn index_set(&self) -> IndexSet {
        self.index.unwrap_or_else(|| {
            let list = match self.shape {
                Shape::Metrics => format!("{DEFAULT_INDEX},attributes"),
                Shape::Otel | Shape::Traces => format!("{DEFAULT_INDEX},resource-attributes"),
            };
            list.parse().expect("the default list of indexes parses")
        })
    }

    /// The order of the rows in each file.
    pub fn row_order(&self) -> RowOrder {
        if self.no_sort {
            RowOrder::Arrival
        } else {
            self.order.unwrap_or(RowOrder::UNSAID)
        }
    }

    /// How a file of the table is encoded, where its index holds `index`.
    pub fn parquet_options(&self, index: &crate::index::IndexSet) -> ParquetOptions {
        ParquetOptions {
            codec: self.codec,
            row_group_rows: self.row_group_rows,
            map_page_rows: self.map_page_rows,
            record_map_pages: index.attributes_of() != crate::index::Attributes::Resource,
            map_statistics: self.map_statistics,
            dictionary_page_bytes: self.dictionary_page_mib << 20,
            ..Default::default()
        }
    }

    /// The name this server writes the table under: the one given, or the
    /// host's up to its first dot.
    pub fn writer_name(&self) -> Option<String> {
        let given = self.writer.as_deref().and_then(crate::iceberg::writer_name);
        given.or_else(|| crate::iceberg::writer_name(host_name()?.split('.').next()?))
    }
}

pub(crate) fn host_name() -> Option<String> {
    let mut name = [0u8; 256];
    // Safety: the buffer is ours and its length is passed.
    if unsafe { libc::gethostname(name.as_mut_ptr().cast(), name.len()) } != 0 {
        return None;
    }
    let end = name.iter().position(|byte| *byte == 0).unwrap_or(name.len());
    String::from_utf8(name[..end].to_vec()).ok()
}

pub struct Engine {
    pub metrics: Arc<Metrics>,
    /// The threads of uploads and commits: the engine's own, or those of
    /// every table of its server.
    io: Arc<Threads>,
    pipeline: Pipeline,
    committer: CommitterHandle,
    pub store: Option<Store>,
    /// The runtime merges behind ingest run on, when there are any.
    merge_rt: Option<Arc<Threads>>,
    held: Arc<crate::held::Held>,
    #[cfg(test)]
    pub(crate) places: crate::merger::Places,
}

#[cfg(test)]
thread_local! {
    /// Whether an engine a test starts on its thread has a place for a merge
    /// of fresh files taken from the first, for the test to give back.
    pub(crate) static PLACE_HELD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The threads of a runtime, which one engine has to itself or the tables
/// of a server have together.
struct Threads(Option<tokio::runtime::Runtime>);

impl Threads {
    fn new(threads: usize, name: &str) -> Result<Arc<Threads>> {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(threads.max(1)).thread_name(name).enable_all().build()?;
        Ok(Arc::new(Threads(Some(runtime))))
    }

    fn runtime(&self) -> &tokio::runtime::Runtime {
        self.0.as_ref().expect("the runtime is there until it is dropped")
    }

    /// Let go of the threads and, where no other engine has them, wait
    /// until they have ended. From a thread that is no task's.
    fn end(self: Arc<Self>) {
        if let Ok(mut alone) = Arc::try_unwrap(self) {
            drop(alone.0.take());
        }
    }
}

impl Drop for Threads {
    /// Whoever lets go of shared threads last may be a task, which cannot
    /// wait for threads to end: they are told to and left to it.
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// What the tables of one server share, each having an engine of its own:
/// how many of their workers hold rows at once, the places for merged
/// files being built, and the threads of their uploads, commits and merges
/// (`--io-threads`, `--merge-threads`): as many as a server of one table
/// has, where each table had as many to itself and a server of 300 tables
/// some 1,900 such threads, each with memory of its own. With the memory
/// for requests held as they arrived and the bytes of committed files kept
/// for merges, which the server counts for all its tables together, these
/// are what keeps a server of many tables to the memory and the processors
/// of a server of one.
#[derive(Clone)]
pub struct Shared {
    busy: Arc<crate::pipeline::Busy>,
    held: Arc<crate::held::Held>,
    merge_places: crate::merger::Places,
    waiting: Arc<crate::sink::Waiting>,
    io: Arc<Threads>,
    merge: Arc<Threads>,
    sends: Arc<crate::commit::Sends>,
}

/// The places a server's merges and folds take, of every table of it: one for
/// all where one merge is made at once and the memory is for one.
fn merge_places(args: &EngineArgs) -> crate::merger::Places {
    let places = match args.merge_jobs {
        1 if merge_jobs_for(crate::metrics::memory_bytes()) == 1 => crate::merger::Places::one(),
        jobs => crate::merger::Places::new(jobs, args.merge_old_jobs),
    };
    places.catching_up_from(args.merge_old_behind_rows)
}

/// What the tables of a server share of what waits for the store and for
/// their commits.
fn waiting(args: &EngineArgs) -> Arc<crate::sink::Waiting> {
    crate::sink::Waiting::new(args.max_uncommitted_mb.unwrap_or(crate::sink::Waiting::MIB), args.merge_keep_mb << 20, args.max_uploads_mb).refusing_at(args.refused_uploads_mb)
}

/// What the ingest side of a server may hold (`--ingest-memory-mb`), and
/// what the parts of it that the engine knows of do.
fn held(args: &EngineArgs, metrics: &Arc<Metrics>, places: &crate::merger::Places, waiting: &Arc<crate::sink::Waiting>) -> Arc<crate::held::Held> {
    let most = args.ingest_memory_mb.map_or_else(|| crate::held::allowance(crate::metrics::memory_bytes(), args.workers), |mib| (mib as u64) << 20);
    let (kept, asked, on_their_way) = (metrics.clone(), places.clone(), waiting.clone());
    let held = crate::held::Held::new(most, metrics.clone(), move || {
        let files = [&kept.merge_held_bytes, &kept.uncommitted_kept_bytes].map(|gauge| gauge.load(std::sync::atomic::Ordering::Relaxed)).iter().sum::<u64>();
        files + asked.need() + (u64::from(on_their_way.on_their_way()) << 20)
    });
    places.held_to(&held);
    waiting.held_to(&held);
    held.watched()
}

impl Shared {
    /// For a server whose tables are all written as `args` say.
    pub fn new(args: &EngineArgs, metrics: &Arc<Metrics>) -> Result<Shared> {
        let (merge_places, waiting) = (merge_places(args), waiting(args));
        Ok(Shared {
            busy: crate::pipeline::Busy::new(args.workers),
            held: held(args, metrics, &merge_places, &waiting),
            merge_places,
            waiting,
            io: Threads::new(args.io_threads, "io")?,
            merge: Threads::new(args.merge_threads, "merge")?,
            sends: Default::default(),
        })
    }

    /// How many of the server's workers hold rows now.
    pub fn busy(&self) -> usize {
        self.busy.now()
    }
}

impl Engine {
    pub fn start(args: &EngineArgs, metrics: Arc<Metrics>) -> Result<Engine> {
        Self::start_logged(args, metrics, None)
    }

    /// [`Engine::start`] for a server with the write-ahead log `log`: its
    /// commits say which segments of the log they cover.
    pub fn start_logged(args: &EngineArgs, metrics: Arc<Metrics>, log: Option<crate::commit::Log>) -> Result<Engine> {
        Self::start_shared(args, metrics, log, None, None)
    }

    /// [`Engine::start_logged`] for one table of a server that writes
    /// several: `shared` is what they have together, and `mended` where
    /// what is mended inside this table's records is counted for it.
    pub fn start_shared(
        args: &EngineArgs,
        metrics: Arc<Metrics>,
        log: Option<crate::commit::Log>,
        shared: Option<&Shared>,
        mended: Option<Arc<crate::repairs::Mended>>,
    ) -> Result<Engine> {
        crate::index::ATTRIBUTE_TERM_ROWS.store(args.attribute_term_rows, std::sync::atomic::Ordering::Relaxed);
        let index = args.index_set();
        // Said here and not of the first file: its rows are acknowledged by
        // then, and the server ends of it at every start.
        let io = match shared {
            Some(shared) => shared.io.clone(),
            None => Threads::new(args.io_threads, "io")?,
        };
        // Aggregates are kept where the indexes they are added up from are built.
        let table_aggregates = args.table_aggregates && index.time_buckets && index.group_counts;
        let store = args.table_store()?;
        // Merges have a runtime of their own: their work is not to stand in
        // the way of uploads and commits.
        let merge_rt = match (args.merge && store.is_some() && !args.no_catalog, shared) {
            (true, Some(shared)) => Some(shared.merge.clone()),
            (true, None) => Some(Threads::new(args.merge_threads, "merge")?),
            (false, _) => None,
        };
        // Said in /stats: how long after the last commit the merges of a
        // table gone quiet begin, for a sender that waits for them.
        if merge_rt.is_some() {
            metrics.merge_quiet_ms.store((args.merge_quiet_secs.max(0.0) * 1e3) as u64, std::sync::atomic::Ordering::Relaxed);
        }

        let places = shared.map_or_else(|| merge_places(args), |shared| shared.merge_places.clone());
        #[cfg(test)]
        if PLACE_HELD.get() {
            places.hold();
        }
        let waiting = shared.map_or_else(|| waiting(args), |shared| shared.waiting.clone());
        let held = shared.map_or_else(|| held(args, &metrics, &places, &waiting), |shared| shared.held.clone());
        let (done_tx, done_rx) = flume::unbounded();
        // The table, as the log names it.
        let place = store.as_ref().map_or(String::new(), |store| store.url.clone());
        let refusal = Refusal { from: args.merge_old_refuse_rows, after: Duration::from_secs_f64(args.merge_old_refuse_after_secs.max(0.0)) };
        let behind = merge_rt.is_some().then(|| Behind::new(place.clone(), By::Server(args.merge_old_jobs), args.merge_old_behind_rows, refusal, metrics.clone()));
        let uploader = Arc::new(Uploader::new(
            io.runtime().handle().clone(),
            store.clone(),
            &UploadOptions { max_in_flight: args.max_uploads, index_attach: args.index_attach, keep: merge_rt.is_some() && args.merge_keep_mb > 0, ..Default::default() },
            metrics.clone(),
            done_tx,
            waiting,
        ));
        let committer = spawn_committer(
            io.runtime().handle(),
            CommitConfig {
                interval: Duration::from_secs_f64(args.commit_interval_secs),
                catalog: !args.no_catalog,
                sorted: args.row_order() == RowOrder::Time,
                shape: args.shape,
                partition: args.partition,
                column_stats: args.column_stats,
                aggregates: table_aggregates,
                positions: index.positions,
                fields: index.fields,
                minutes: index.minutes,
                attributes: index.attributes_of(),
                index: Some(index),
                over_old: args.make_over_old_files,
                from_older: args.go_on_from_older_version,
                merge: merge_rt.as_ref().map(|rt| MergeConfig {
                    policy: args.merge_policy(),
                    jobs: args.merge_jobs,
                    old_jobs: args.merge_old_jobs,
                    fetches: 16,
                    keep_bytes: args.merge_keep_mb << 20,
                    left_after: (args.merge_left_secs > 0.0 && !args.compactor).then(|| Duration::from_secs_f64(args.merge_left_secs)),
                    quiet: (args.merge_quiet_secs > 0.0).then(|| Duration::from_secs_f64(args.merge_quiet_secs)),
                    runtime: rt.runtime().handle().clone(),
                    fold: Some(crate::fold::Fold { index, parquet: ParquetOptions { order: args.row_order(), ..args.parquet_options(&index) }, day_rows: args.merge_fold_day_rows, room: crate::fold::room() }),
                }),
                upkeep: (args.upkeep && store.is_some() && !args.no_catalog).then(|| UpkeepConfig {
                    keep: Duration::from_secs_f64(args.upkeep_keep_secs),
                    interval: Duration::from_secs_f64(args.upkeep_interval_secs),
                    orphans_after: (args.upkeep_orphan_secs > 0.0).then(|| Duration::from_secs_f64(args.upkeep_orphan_secs)),
                    retention: (args.retention_secs > 0.0).then(|| Duration::from_secs_f64(args.retention_secs)),
                    anothers: false,
                }),
                compactor: args.compactor,
                writer: args.writer_name(),
                log,
                sends: shared.map_or_else(Default::default, |shared| shared.sends.clone()),
                one_of_several: shared.is_some(),
                merge_places: Some(places.clone()),
                behind: behind.clone(),
            },
            store.clone(),
            done_rx,
            metrics.clone(),
        )?;
        let pipeline = Pipeline::start(
            PipelineConfig {
                shape: args.shape,
                partition: args.partition,
                workers: args.workers,
                batch_rows: args.batch_rows,
                batch_bytes: args.batch_mb.unwrap_or_else(|| batch_mb_for(args.workers, crate::metrics::memory_bytes())) << 20,
                max_batch_age: Duration::from_secs_f64(args.max_batch_age_secs),
                order: args.row_order(),
                parquet: args.parquet_options(&index),
                stage: args.stage,
                index,
                max_file_terms: args.max_file_terms,
                table: place,
                queue_depth: (args.workers * 4).max(16),
                late_files: args.late_files,
                repeated_maps: args.repeated_maps,
                busy: shared.map(|shared| shared.busy.clone()),
                held: Some(held.clone()),
                leave: crate::pipeline::LEAVE,
                column_bytes: crate::room::BATCH_BYTES,
                mended,
                behind,
            },
            uploader,
            metrics.clone(),
        )?;
        Ok(Engine {
            metrics,
            io,
            pipeline,
            committer,
            store,
            merge_rt,
            held,
            #[cfg(test)]
            places,
        })
    }

    pub fn sender(&self) -> SegmentSender {
        self.pipeline.sender()
    }

    /// The memory that the tables of the server are held to together.
    pub(crate) fn held(&self) -> &Arc<crate::held::Held> {
        &self.held
    }

    /// The log segments this server's last commit before this start put in
    /// the table, as the table records them ([`crate::wal::record`]).
    pub fn logged(&self) -> Option<&str> {
        self.committer.logged()
    }

    /// Whether the table was opened at an older version than was made of it
    /// ([`crate::iceberg::Table::went_back`]).
    pub fn went_back(&self) -> bool {
        self.committer.went_back()
    }

    /// Whether nothing is committed to the table for now, since its catalog
    /// names an older version than this server has.
    pub fn is_set_back(&self) -> bool {
        self.committer.is_set_back()
    }

    /// Whether files are merged behind ingest here (`--merge`, with a store
    /// and a catalog): only then is any file kept for its merge, whatever
    /// `--merge-keep-mb` says.
    pub fn merges(&self) -> bool {
        self.merge_rt.is_some()
    }

    /// Flush every worker, finish every upload, make the final commit.
    pub fn shutdown(self) -> Result<()> {
        // Workers flush and exit; that drops the last uploader handle once
        // in-flight uploads finish, which ends the committer's input.
        self.committer.stops();
        self.pipeline.shutdown();
        let (store, committer) = (self.store, self.committer);
        let (done, left) = self.io.runtime().block_on(closed(store.as_ref(), committer));
        if let Some(left) = left {
            eprintln!("{left}");
        }
        // Every merge has ended by now.
        if let Some(merge_rt) = self.merge_rt {
            merge_rt.end();
        }
        self.io.end();
        done
    }
}

/// What the close of a table waits for once its workers have flushed. The
/// committer drains its input and makes its last commit. Then the names
/// this table's commits write again, where a write of one was put off;
/// and the uploads of this table that nothing waits for any more, 20 s at
/// the most ([`Store::uploads_settled`]). A file of rows a part of which
/// failed is given up by a task of its own, and what was sending it went
/// on after its 10 s: a server that stopped under that task left the
/// parts in the store. Both waits are for this table's, and not for every
/// table's of a server that closes one of many and goes on.
///
/// A server that merges has waited for those uploads already, as its
/// merger closed the table, and has said then what it left
/// ([`CommitterHandle::join`]): they are waited for once and spoken of
/// once. Returns how the committer ended, and what there is to say of
/// uploads left.
async fn closed(store: Option<&Store>, committer: CommitterHandle) -> (Result<()>, Option<String>) {
    let done = committer.join().await;
    let mut left = None;
    if let Some(store) = store {
        store.rewrites_settled().await;
        if !matches!(done, Ok(true)) {
            left = store.uploads_settled().await;
        }
    }
    (done.map(|_| ()), left)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering::Relaxed;

    /// What the parts of ingest hold beside the batches is in the count of
    /// the server's: the files kept for merges, what the merges at work need
    /// and the files on their way to the store. And what the process holds
    /// is looked at.
    #[test]
    fn the_parts_of_ingest_are_in_the_servers_count() {
        #[derive(clap::Parser)]
        struct Program {
            #[command(flatten)]
            engine: EngineArgs,
        }
        let args = |mib: &str| <Program as clap::Parser>::try_parse_from(["siglake", "--ingest-memory-mb", mib, "--max-uploads-mb", "4096"]).unwrap().engine;
        let metrics = Arc::new(Metrics::default());
        let shared = Shared::new(&args("100000"), &metrics).unwrap();
        assert_eq!(shared.held.said_for_tests(), 0);
        for (gauge, bytes) in [(&metrics.merge_held_bytes, 3 << 20), (&metrics.uncommitted_kept_bytes, 5 << 20)] {
            gauge.store(bytes, Relaxed);
            assert_eq!(shared.held.said_for_tests(), bytes);
            gauge.store(0, Relaxed);
        }
        let need = shared.merge_places.needs_for_tests(&metrics, 7 << 20);
        assert_eq!(shared.held.said_for_tests(), 7 << 20);
        drop(need);
        let on_their_way = shared.waiting.on_their_way_for_tests(11);
        assert_eq!(shared.held.said_for_tests(), 11 << 20);
        drop(on_their_way);
        assert_eq!(shared.held.said_for_tests(), 0);
        drop(shared);
        // One that may hold a MiB is short of it at once.
        let metrics = Arc::new(Metrics::default());
        let shared = Shared::new(&args("1"), &metrics).unwrap();
        let began = std::time::Instant::now();
        while metrics.memory_short.load(Relaxed) == 0 && began.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(5));
        }
        drop(shared);
        assert_eq!(metrics.memory_short.load(Relaxed), 1);
    }

    #[test]
    fn what_is_kept_for_merges_follows_the_memory_only_under_32_gib() {
        // From 32 GiB up, what it was whatever the memory.
        for gib in [32u64, 48, 61, 64, 512] {
            assert_eq!(merge_keep_for(gib << 30), 4096, "{gib} GiB");
        }
        assert_eq!(merge_keep_for(63_099 << 20), 4096);
        assert_eq!(merge_keep_for(0), 4096);
        // A sixteenth in a small container, and no step on the way up.
        assert_eq!(merge_keep_for(8 << 30), 512);
        assert_eq!(merge_keep_for(16 << 30), 1024);
        assert_eq!(merge_keep_for(24 << 30), 2048);
        assert_eq!(merge_keep_for(1 << 30), 64);
        let by_gib: Vec<u64> = (1..=40).map(|gib| merge_keep_for(gib << 30)).collect();
        assert!(by_gib.windows(2).all(|two| two[0] <= two[1] && two[1] - two[0] <= 256), "{by_gib:?}");
        // The flag's own default is that of this process's memory.
        #[derive(clap::Parser)]
        struct Program {
            #[command(flatten)]
            engine: EngineArgs,
        }
        let told_nothing = <Program as clap::Parser>::try_parse_from(["siglake"]).unwrap().engine;
        assert_eq!(told_nothing.merge_keep_mb, merge_keep_for(crate::metrics::memory_bytes()));
    }

    #[test]
    fn a_batch_follows_the_memory_of_a_worker_only_under_three_and_a_half_gib() {
        assert_eq!([(3, 9), (16, 48), (8, 16), (4, 8), (16, 1)].map(|(workers, gib)| batch_mb_for(workers, gib << 30)), [438, 438, 292, 292, 64]);
        // One worker and two have no more of it than three.
        assert_eq!([(1, 3), (2, 3), (1, 6), (2, 6), (1, 9), (1, 12)].map(|(workers, gib)| batch_mb_for(workers, gib << 30)), [146, 146, 292, 292, 438, 512]);
        // 16 workers of a machine of 64 GiB, which counts 61.6 of them.
        assert_eq!([(16, 63_099 << 20), (3, 21 << 29), (4, 14 << 30), (1, 0)].map(|(workers, bytes)| batch_mb_for(workers, bytes)), [512; 4]);
    }

    #[test]
    fn a_small_server_makes_fewer_merges_at_once() {
        assert_eq!([1, 3, 4, 5, 6, 7, 8, 48].map(|gib| merge_jobs_for(gib << 30)), [1, 1, 1, 1, 2, 2, 3, 3]);
        assert_eq!([5_461, 5_462, 8_191, 8_192].map(|mib| merge_jobs_for(mib << 20)), [1, 2, 2, 3]);
        assert_eq!(merge_jobs_for(0), 3);
        #[derive(clap::Parser)]
        struct Program {
            #[command(flatten)]
            engine: EngineArgs,
        }
        let jobs = |args: &[&str]| <Program as clap::Parser>::try_parse_from([&["siglake"], args].concat()).unwrap().engine.merge_jobs;
        assert_eq!((jobs(&[]), jobs(&["--merge-jobs", "5"])), (merge_jobs_for(crate::metrics::memory_bytes()), 5));
    }

    /// `--max-file-terms` as a server is started with it: no bound at 0,
    /// and no bound so low that ordinary files would be ended by it.
    #[test]
    fn the_most_terms_of_a_file_is_no_bound_or_no_fewer_than_ordinary_files_hold() {
        #[derive(clap::Parser)]
        struct Program {
            #[command(flatten)]
            engine: EngineArgs,
        }
        let asked = |terms: &str| <Program as clap::Parser>::try_parse_from(["siglake", "--max-file-terms", terms]).map(|program| program.engine.max_file_terms);
        assert_eq!(<Program as clap::Parser>::try_parse_from(["siglake"]).unwrap().engine.max_file_terms, 4_194_304);
        assert_eq!(asked("0").unwrap(), 0);
        assert_eq!((asked("1048576").unwrap(), asked("8388608").unwrap()), (crate::pipeline::LEAST_FILE_TERMS, 1 << 23));
        for under in ["1", "3", "4096", "1048575"] {
            let refused = asked(under).err().unwrap_or_else(|| panic!("{under} was taken")).to_string();
            assert!(refused.contains("no fewer than 1048576 different terms, or 0 for no bound"), "{under}: {refused}");
        }
        assert!(asked("many").is_err() && asked("-1").is_err() && asked("").is_err());
    }

    /// A worker names its table in what it says of the table's files in
    /// the log, and it is the engine that tells the table's pipeline the
    /// place: the store's, and none where there is no store.
    #[test]
    fn an_engine_tells_its_pipeline_the_tables_place() {
        #[derive(clap::Parser)]
        struct Program {
            #[command(flatten)]
            engine: EngineArgs,
        }
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let started = |sink: &str| {
            let args = <Program as clap::Parser>::try_parse_from(["siglake", "--sink", sink, "--workers", "1"]).unwrap().engine;
            Engine::start(&args, Arc::new(Metrics::default())).unwrap()
        };
        let under = format!("named-{}", std::process::id());
        let engine = started(&format!("file://{}/{under}", crate::sink::MEMORY_FOR_TESTS));
        let place = engine.store.as_ref().expect("a store").url.clone();
        assert_eq!(place, format!("memory:///{under}"));
        assert_eq!(engine.pipeline.table(), place);
        engine.shutdown().unwrap();
        let engine = started("null");
        assert!(engine.store.is_none() && engine.pipeline.table().is_empty());
        engine.shutdown().unwrap();
    }

    /// A table that a server closes waits for its own uploads that nothing
    /// waits for any more, whether the server merges or not: once, 20 s at
    /// the most, and it says how many it leaves. Here an upload of the
    /// table is let go of with a part on its way, into a store that
    /// answers nothing to the giving up, and the table is closed as a
    /// server closes it, by a clock that stands still while anything is at
    /// work. A table with no such upload waits for nothing.
    #[test]
    fn a_table_that_a_server_closes_waits_for_its_uploads_whether_the_server_merges_or_not() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        let twenty = Duration::from_secs(20);
        let near = |waited: Duration, bound: Duration| waited >= bound && waited < bound + Duration::from_secs(1);
        // Whether the server merges, whether an upload of the table is
        // let go of, how long the close then takes, and whether what it
        // leaves is the close's to say: a merger has said it itself.
        for (merges, lets_go, takes, says) in [(false, false, Duration::ZERO, false), (false, true, twenty, true), (true, true, twenty, false), (true, false, Duration::ZERO, false)] {
            let (store, sent) = crate::sink::tests::Sent::over(u64::MAX);
            sent.silent.store(true, Relaxed);
            sent.slow_ms.store(3_600_000, Relaxed);
            let merge = merges.then(|| MergeConfig { policy: Policy::default(), jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 0, left_after: None, quiet: None, runtime: runtime.handle().clone(), fold: None });
            let cfg = CommitConfig {
                interval: Duration::from_secs(5),
                catalog: true,
                sorted: true,
                shape: Shape::Otel,
                partition: Partition::None,
                column_stats: false,
                aggregates: false,
                positions: false,
                fields: false,
                minutes: false,
                attributes: Default::default(),
                index: None,
                over_old: false,
                from_older: false,
                merge,
                upkeep: None,
                compactor: false,
                writer: None,
                log: None,
                sends: Default::default(),
                one_of_several: false,
                merge_places: None,
                behind: None,
            };
            let (files, input) = flume::unbounded();
            let committer = spawn_committer(runtime.handle(), cfg, Some(store.clone()), input, Arc::new(Metrics::default())).unwrap();
            let (took, (done, left)) = runtime.block_on(async {
                if lets_go {
                    let mut upload = crate::sink::Upload::begin(&store, &store.key("data/let-go.parquet"), 1024).await.unwrap();
                    upload.put(bytes::Bytes::from(vec![7u8; 1024]));
                    drop(upload);
                }
                // The server's workers have flushed, and the committer's
                // input ends.
                drop(files);
                let began = tokio::time::Instant::now();
                let ended = closed(Some(&store), committer).await;
                (began.elapsed(), ended)
            });
            done.unwrap();
            assert!(near(took, takes), "merges {merges}, lets go {lets_go}: {took:?}, {left:?}");
            assert_eq!(left.is_some(), says, "merges {merges}, lets go {lets_go}: {left:?}");
            if let Some(left) = left {
                assert!(left.starts_with("1 uploads of the table at memory:///sent/") && left.contains("still being ended or given up 20 s after it was closed") && !left.contains("left to the store"), "{left}");
            }
        }
    }
}
