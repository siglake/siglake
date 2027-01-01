//! Process-wide counters and the per-second reporter.
//!
//! Counters are bumped once per request, segment or file, never per row, so a
//! single shared struct of relaxed atomics costs nothing measurable.

use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

macro_rules! counters {
    ($($(#[$doc:meta])* $name:ident),* $(,)?) => {
        #[derive(Default)]
        pub struct Metrics {
            $($(#[$doc])* pub $name: AtomicU64,)*
            /// The versions apart at upkeep's last look of each table, by
            /// the table's address: `upkeep_versions_apart` is their sum.
            pub versions_apart: std::sync::Mutex<std::collections::HashMap<String, u64>>,
            /// Whether the server was told to stop. No counter: it is here
            /// because every table's committer has these.
            pub leaving: AtomicBool,
        }

        /// A point-in-time copy of every counter, plus process CPU and memory.
        #[derive(Debug, Clone, Default, Serialize, Deserialize)]
        #[serde(default)]
        pub struct Snapshot {
            pub unix_ms: u64,
            pub cpu_user_s: f64,
            pub cpu_sys_s: f64,
            pub rss_bytes: u64,
            $(pub $name: u64,)*
        }

        impl Metrics {
            pub fn snapshot(&self) -> Snapshot {
                let (cpu_user_s, cpu_sys_s) = cpu_seconds();
                let mut snapshot = Snapshot {
                    unix_ms: unix_ms(),
                    cpu_user_s,
                    cpu_sys_s,
                    rss_bytes: rss_bytes(),
                    $($name: self.$name.load(Relaxed),)*
                };
                // Counted where the store is wrapped, which has no Metrics.
                snapshot.store_faults = crate::faults::total();
                // And these where such a name is written, by whichever table's handle.
                let rewrites = crate::sink::rewrites_counted();
                snapshot.rewrites_put_off = rewrites.put_off;
                snapshot.rewrites_sent_again = rewrites.sent_again;
                snapshot.rewrites_refused_for_anothers = rewrites.refused_for_anothers;
                snapshot.rewrites_refused_for_too_many = rewrites.refused_for_too_many;
                snapshot.rewrites_late = rewrites.late;
                snapshot.rewrites_given_up = rewrites.given_up;
                snapshot.rewrites_left = rewrites.left;
                [snapshot.looks_lost_after_put, snapshot.looks_lost_after_walk, snapshot.versions_taken_back, snapshot.versions_listed] = crate::iceberg::looks_counted();
                snapshot.file_lists_passed_over = crate::iceberg::lists_passed_over();
                [snapshot.commits_in_doubt, snapshot.rows_in_doubt] = crate::iceberg::in_doubt();
                snapshot.commits_past_another_record = crate::iceberg::past_another_record();
                [snapshot.tables_set_back, snapshot.catalog_set_backs] = crate::iceberg::set_back();
                snapshot.catalog_locks_waited_out = crate::catalog::locks_waited_out();
                // And these by the allocator.
                snapshot.heap_committed_bytes = crate::heap::committed_bytes();
                snapshot.heap_live_bytes = crate::heap::live_bytes();
                snapshot
            }
        }
    };
}

counters! {
    /// Requests acknowledged.
    requests,
    /// Requests refused (malformed, too large, unsupported).
    rejected,
    /// Of those, the ones told to send again because the server had no
    /// room for them in as long as a request may wait (--max-wait-secs).
    refused_full,
    /// And the ones told to send again because their workspace had sent
    /// what it may for now (--limits).
    refused_limit,
    /// And the ones told to send again because the store takes none of
    /// their table's files and as much waits for it as may meanwhile
    /// (--refused-uploads-mb); and how many tables the store refuses so now
    /// (gauge).
    refused_store,
    tables_refused_by_store,
    /// And the ones told to send again because too many rows of their
    /// table wait for merges of old files and for folds
    /// (--merge-old-refuse-rows); and how many tables are held so now
    /// (gauge, [`crate::behind`]).
    refused_behind,
    tables_refused_behind,
    /// Requests acknowledged with a partial success that told their
    /// sender what had been mended in its earlier ones.
    partial_success,
    /// Requests that had been taken before and were not taken again
    /// ([`crate::seen`]): answered as taken, and counted here and not among
    /// the requests acknowledged. And the rows they held.
    sent_twice,
    sent_twice_rows,
    /// How long acknowledged requests waited for room before they were
    /// taken, in all and the longest of them.
    request_wait_ns,
    request_wait_max_ns,
    /// Segments closed and on their way into the workers' queue, which was
    /// full when they were closed (gauge).
    segments_handing,
    /// Connections accepted.
    connections,
    /// Faults put into the store's answers, when the environment asks for
    /// them ([`crate::faults`]): none otherwise.
    store_faults,
    /// What became of the writes of the names every commit writes again,
    /// where the store takes a write of a name only so often and they are
    /// not written as any object is (Google Cloud Storage, see
    /// [`crate::sink::Rewrites`]): none elsewhere. Writes put off to a
    /// task; sends of one an earlier send of which had failed; writes the
    /// store refused because another writer's had come first, and for
    /// there being too many; writes the store had not answered in the time
    /// a commit waits; times a name had taken no write for a minute, once
    /// for each minute it lasted; and names still behind the table when
    /// the wait for them at a table's close or the program's end ran out.
    rewrites_put_off,
    rewrites_sent_again,
    rewrites_refused_for_anothers,
    rewrites_refused_for_too_many,
    rewrites_late,
    rewrites_given_up,
    rewrites_left,
    /// On tables kept by their own directories ([`crate::iceberg::looks_counted`]):
    /// looks after a put, and after a walk along the versions' names,
    /// that did not find the version they began at as it was; versions of
    /// this process's own taken away again, put at a name upkeep had
    /// freed; listings made to find a table's newest version.
    looks_lost_after_put,
    looks_lost_after_walk,
    versions_taken_back,
    versions_listed,
    /// Lists of a table's files that were there and could not be read, or
    /// did not count the rows they say, and were passed over for the
    /// manifests; and the times a damaged manifest was left out when others
    /// were gathered ([`crate::iceberg::lists_passed_over`]).
    file_lists_passed_over,
    /// What the allocator says it holds of the system's memory (on Linux
    /// with what it has given back still counted), and the bytes
    /// allocated and not freed when those are counted (gauges, see
    /// [`crate::heap`]).
    heap_committed_bytes,
    heap_live_bytes,
    /// Connections whose sender was asked to open another because they had
    /// reached their age (--max-connection-age-secs).
    connections_aged,
    /// Log records in acknowledged requests.
    records_in,
    /// Decoded OTLP payload bytes in acknowledged requests.
    bytes_in,
    /// Bytes as received on the wire, before decompression.
    wire_bytes_in,
    /// Segments handed to the workers.
    segments,
    /// Segments waiting for a worker (gauge).
    queue_depth,
    /// Rows decoded into column buffers.
    rows_decoded,
    /// OTLP bytes decoded into column buffers.
    bytes_decoded,
    /// What the decoders mended in records they did not refuse
    /// ([`crate::repairs`]): texts that were not UTF-8, fields cut short,
    /// and ids that were not of their length.
    repaired_text,
    repaired_cut,
    repaired_ids,
    /// Parquet files encoded.
    files_encoded,
    /// Rows in encoded files.
    rows_encoded,
    /// Bytes of encoded Parquet.
    parquet_bytes,
    /// Files durably stored.
    files_uploaded,
    /// Rows in durably stored files.
    rows_uploaded,
    /// Bytes durably stored.
    bytes_uploaded,
    /// Uploads in progress (gauge).
    uploads_in_flight,
    /// Failed upload attempts that were retried.
    upload_retries,
    /// Catalog commits.
    commits,
    /// Commits that found a request of their rows not yet in the
    /// write-ahead log, and waited for it: the log's disk was behind the
    /// store ([`crate::wal::Synced`]).
    commits_waited_for_log,
    /// Catalog commit attempts that lost the race and retried.
    commit_conflicts,
    /// The wait between this server's commits as it stands, which grows on a
    /// table many servers write to (gauge), and the longest it has been.
    commit_pace_ms,
    commit_pace_max_ms,
    /// Commits whose answer was lost and of which the table no longer said
    /// whether they were made, of rows and of any other kind
    /// ([`crate::iceberg::NotKnown`]); and the rows of those that were to
    /// add any, which a server without a write-ahead log does not put in
    /// again: they are in the table or they are lost.
    commits_in_doubt,
    rows_in_doubt,
    /// Commits of rows made where the table bore another record of their
    /// server's log than its own, by a server told not to stop at that
    /// (`--wal-stop-at-another-record=false`): their rows may be in the
    /// table twice ([`crate::iceberg::NotOurs`]).
    commits_past_another_record,
    /// Tables of which the catalog names an older version than this program
    /// has, or one made without it, when it was last asked (gauge): nothing
    /// is committed to them until that is over ([`crate::iceberg::SetBack`]).
    /// And how often it came to that.
    tables_set_back,
    catalog_set_backs,
    /// What was asked of the catalog's database and ended there undone, since
    /// it waited for longer than it may, as a rule for what another session
    /// has locked ([`crate::catalog::LOCK_WAIT`]). It is asked again.
    catalog_locks_waited_out,
    /// Rows visible in the table.
    rows_committed,
    /// Files visible in the table.
    files_committed,
    /// Worker time decoding protobuf into columns.
    decode_ns,
    /// Worker time sorting batches.
    sort_ns,
    /// Rows written to files of late rows, and the worker time spent taking
    /// batches that held any apart.
    late_rows,
    late_ns,
    /// Files a worker ended before its batch's rows did, because the text
    /// of their rows held as many different terms as one file's index is
    /// built from (--max-file-terms): the rows after them went on in
    /// another file.
    files_cut_by_terms,
    /// Files a worker ended inside a request, because the request's rows
    /// had filled what one batch's columns may hold: the rows after them
    /// went on in another file.
    files_cut_by_bytes,
    /// Worker time encoding Parquet.
    encode_ns,
    /// Worker time building indexes.
    index_ns,
    /// Of that: the per-minute row counts.
    index_time_buckets_ns,
    /// Of that: the rows per distinct value of the grouped columns.
    index_group_counts_ns,
    /// Of that: the trigram blooms over the body.
    index_trigram_ns,
    /// Of that: the inverted index over the body, including its compression.
    index_inverted_ns,
    /// Of that: the bloom over the body's whole terms.
    index_term_bloom_ns,
    /// Bytes the indexes added to Parquet footers.
    index_footer_bytes,
    /// Bytes of index sidecar files.
    index_sidecar_bytes,
    /// Distinct terms in the inverted indexes, summed over files.
    index_terms,
    /// Postings in the inverted indexes.
    index_postings,
    /// Words whose positions the indexes hold, and the bytes of the sidecar
    /// files that are positions.
    index_words,
    index_positions_bytes,
    index_fields_ns,
    /// Of the index time: listing the rows of each attribute. Attributes
    /// that are terms, summed over files, the rows listed under those, and
    /// the rows listed under attributes among the files' keys.
    index_attributes_ns,
    index_attribute_terms,
    index_attribute_rows,
    index_attribute_keyed_rows,
    /// Bytes of the files' keys.
    index_keys_bytes,
    /// Worker time blocked because the upload queue was full.
    upload_wait_ns,
    /// Batches of rows stored and not yet committed to their table, now.
    uncommitted_batches,
    /// Bytes of the write-ahead log behind them, now.
    uncommitted_log_bytes,
    /// The most that may be (--max-uncommitted-mb).
    uncommitted_log_limit_bytes,
    /// Bytes of their files kept in memory for their merges, now.
    uncommitted_kept_bytes,
    /// Worker time blocked because as much of the log was behind rows not
    /// yet committed as may be.
    uncommitted_wait_ns,
    /// Worker time waiting for input.
    idle_ns,
    /// Sum of individual upload durations.
    upload_ns,
    /// Sum of catalog commit durations.
    commit_ns,
    /// Of that: merging, encoding and storing the table's aggregates.
    aggregate_ns,
    /// Bytes of the aggregates objects that commits named.
    aggregate_bytes,
    /// Index files recorded in the table with their data files.
    index_files_committed,
    /// Of the commit time: gathering a commit's index files into one object
    /// and storing it, when they are listed in the table's statistics.
    statistics_ns,
    /// Bytes of those objects.
    statistics_bytes,
    /// Bytes of the table metadata files that commits wrote.
    metadata_bytes,
    /// After commits: writing the list of the table's files for readers, and
    /// the bytes of those lists.
    file_list_ns,
    file_list_bytes,
    /// Merges behind ingest that are planned or running (gauge).
    merges_in_flight,
    /// How long a server that merges waits, with no rows committed, before
    /// it puts together what a table gone quiet has waiting
    /// (--merge-quiet-secs), in milliseconds (gauge; zero where it never
    /// does). Said for whoever waits for a table to be at rest, as `siglake
    /// loadgen --wait-merged` does: nothing under way before this long
    /// after the last commit is not yet a table at rest.
    merge_quiet_ms,
    /// Bytes of committed files held in memory for their merges (gauge).
    merge_held_bytes,
    /// What the merges under way are taken to need of memory (gauge).
    merge_need_bytes,
    /// What the batches of all the tables hold, those being written with
    /// what that takes ([`crate::held`]); how many wait to be written until
    /// there is room, and for how long they have; and the batches that were
    /// ended sooner for want of it.
    batches_held_bytes,
    batches_waiting,
    batches_waited_ns,
    batches_cut_by_memory,
    /// How often the allocator was asked to give back what it keeps, for
    /// the process held what the server may (`--ingest-memory-mb`); and
    /// whether it holds most of that when it has (gauge, one or none).
    memory_given_back,
    memory_short,
    /// Merges whose files took their sources' place in the table, and the
    /// snapshots that did it.
    merges,
    merge_commits,
    /// Merges that failed, or whose files the table could not take. Where
    /// another writer had taken commits of some of several put in it
    /// together, that is only those: the others go in without them.
    merge_failures,
    /// Merges ended where they were because another writer had taken a
    /// commit of theirs out of the table: what they were making could not
    /// have been put there. None of them has failed, and one given up for its
    /// table being closed is not counted here.
    merges_overtaken,
    /// Merges that failed and wait to be made again (gauge): each is kept
    /// out of the plans for a while, longer each time it fails, while the
    /// table's other merges go on.
    merges_waiting_after_failure,
    /// Merges whose files are in the table that the bound on a merged
    /// file's stored bytes shaped (--merge-max-file-gib): one that stopped
    /// short of the rows it would have taken, or made a file that for its
    /// bytes no merge takes again though its rows are few enough.
    merges_bound_by_bytes,
    /// Merges refused because the index of the file would have held more
    /// of one word's positions than an index holds of one word, 4 GiB
    /// before compression: before a row of theirs was read, by what their
    /// sources' directories say. It is not a failure. The table's merges
    /// are held to fewer stored bytes for it, a gibibyte at the least,
    merges_refused_for_positions,
    /// in so many tables here (gauge), to so many bytes, theirs summed
    /// (gauge): of one table, what --merge-max-file-gib would be set to
    /// for it, and of several no one table's. It is found again after a
    /// start at the first merge of files left for it alone.
    merge_tables_bound_for_positions,
    merge_bound_for_positions_bytes,
    /// Times a worker that had nothing to do let go of what it keeps
    /// between batches.
    workers_rested,
    /// Times a worker that had joined for a backlog ended, nothing having
    /// waited for it since.
    workers_left,
    /// Files merges made, the files they were made of, and of those the
    /// ones whose bytes were still in memory.
    merged_files,
    merge_source_files,
    merge_from_memory,
    /// Rows in merged files that the table names.
    rows_merged,
    /// Merges of files of days long past into larger ones: those under way
    /// (gauge), those whose file is in the table, the files they were made
    /// of and their rows. Counted apart from the merges behind ingest.
    old_merges_in_flight,
    /// Rows of the merges of old files that are due and not at work
    /// (gauge): those that had not begun at the server's last plan, and
    /// those begun that wait for a place among the ones the server's
    /// tables share. How far behind those merges are.
    old_rows_waiting,
    /// Rows of the merges of old files and folds that failed and have not
    /// gone through since, but those that are due again and counted above
    /// (gauge): they wait as well, whether the next try is under way or is
    /// yet to be made.
    old_rows_failed,
    /// Tables that are behind (gauge, [`crate::behind`]): those the log says
    /// are, in which `--merge-old-behind-rows` of those rows or more waited
    /// and that have not caught up in the five minutes since; and at once
    /// those whose senders are told to send again.
    tables_behind,
    /// Whether a server's merges of old files and folds are given places
    /// whatever its processors are doing, for how many rows wait for them
    /// in all its tables (gauge, [`crate::merger::CatchUp`]).
    old_merges_catching_up,
    /// Folds that have a place and wait for their part of what the
    /// process's folds may put by at one time (`--merge-fold-room-mib`), or
    /// for as much to be free on the disk beside what others were given,
    /// and their rows (gauges). They are among the merges of old files in
    /// flight and not among the rows that wait.
    folds_waiting_for_room,
    fold_rows_waiting_for_room,
    /// Rows of the merges under way, of either kind, those waiting for a
    /// place among them (gauge). With the rows above, what a compactor has
    /// before it.
    merge_rows_under_way,
    old_merges,
    old_source_files,
    old_rows_merged,
    /// Writers that have left the table whose commits this server, which
    /// keeps the table, merges as its own (gauge at its last plan), and
    /// the merges of their commits it has begun.
    left_writers,
    left_merges,
    /// Tables a compactor of a catalog's namespaces has found and works on
    /// (gauge), and those of them it keeps now, which are the ones it
    /// merges: over the compactors that share a namespace these add up to
    /// its tables, less any that wait for a compactor that is gone.
    compactor_tables,
    compactor_tables_kept,
    /// Named tables a server of several has open (gauge), and those it has
    /// closed since it started: for want of requests, or to give way to
    /// another when it had as many open as it may.
    tables_open,
    tables_closed,
    /// Bytes of merged files and their indexes.
    merge_bytes,
    /// Merge time, summed over merges that overlap: fetching sources,
    /// putting row groups together, merging indexes, storing, committing.
    merge_fetch_ns,
    merge_splice_ns,
    /// Rows of small row groups that merges wrote again as larger ones.
    merge_again_rows,
    merge_index_ns,
    /// Of the merging of indexes: waiting for sources' indexes to come from
    /// the store, and sending what had been put by after the last term.
    merge_index_wait_ns,
    merge_index_pour_ns,
    merge_store_ns,
    merge_commit_ns,
    /// Upkeep: commits that only took old snapshots out of the metadata;
    /// looks over the store, and those that failed; versions retired;
    /// objects and bytes deleted, and of those objects the ones no version
    /// named; deletes that failed; and the time the looks took.
    expire_commits,
    upkeep_runs,
    upkeep_failures,
    upkeep_versions,
    upkeep_objects,
    upkeep_bytes,
    upkeep_orphans,
    upkeep_failed_deletes,
    upkeep_ns,
    /// Versions that are not of their table's line, at upkeep's last look
    /// of each table without a catalog this process keeps (gauge, see
    /// [`crate::upkeep::retire`]): left where they are until someone acts.
    upkeep_versions_apart,
    /// Of the versions retired, those whose manifest list was not in the
    /// store: releases up to 1.0.4 could delete one, see
    /// [`crate::upkeep::retire`].
    upkeep_versions_without_a_list,
    /// Retention: snapshots that took commits past it out of the table,
    /// and the files, rows and bytes that left with them.
    retention_commits,
    retention_files,
    retention_rows,
    retention_bytes,
    /// Gathering: snapshots that listed settled commits' files in fewer
    /// manifests, and the manifests and files so listed again.
    gather_commits,
    gather_manifests,
    gather_files,
    /// Folds: files of late rows of several days written again, each day's
    /// rows to files of their own ([`crate::fold`]). The folds done, the
    /// rows they wrote, and the files they wrote them to.
    folds,
    fold_rows,
    fold_files,
    /// Folds not made because their rows, with every value written out, are
    /// more than there is room for ([`crate::fold::Room`]), and those rows,
    /// which stay in the files they were in: since this server started.
    folds_left,
    fold_rows_left,
    /// Merges that held in memory what they would have put by, where that
    /// is on the disk of the server's log and the disk has too little
    /// beside what the log may come to ([`crate::merge::room_to_put_by`]):
    /// since this server started.
    merges_put_by_in_memory,
    /// Bytes appended to the write-ahead log.
    wal_bytes,
    /// Write-ahead log sync calls.
    wal_syncs,
    /// Files of the log that a start found damaged and went on from, and
    /// the bytes of them it left out, which may have held acknowledged
    /// requests: since this server started. Then the bytes of the files
    /// kept as they were found under `damaged` in the log's directory
    /// (gauge), by this start or an earlier one, until somebody clears
    /// them away: read at the start, when a file is kept, and twice a
    /// minute.
    wal_damaged_files,
    wal_damaged_bytes,
    wal_damaged_kept_bytes,
    /// Segments whose rows were committed before their writer had finished
    /// with their files, which the writer then let go of: the log's disk
    /// stalled for longer than a segment takes to its commit.
    wal_files_let_go_late,
}

/// One holder's part of a figure that says how things stand now, where
/// several holders make it up: each table a server writes has a merger of
/// its own, and what the server shows of them is the sum.
#[derive(Default)]
pub struct Part(AtomicU64);

impl Part {
    /// This holder's part is `now`: `gauge` moves by what that changes.
    pub fn set(&self, gauge: &AtomicU64, now: u64) {
        let before = self.0.swap(now, Relaxed);
        gauge.fetch_add(now.wrapping_sub(before), Relaxed);
    }
}

pub fn unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// User and system CPU seconds used by this process so far.
pub fn cpu_seconds() -> (f64, f64) {
    let Ok(stat) = std::fs::read_to_string("/proc/self/stat") else { return (0.0, 0.0) };
    // The command name can contain spaces; everything after the last ')' is
    // space separated, starting with the state field (field 3).
    let Some(rest) = stat.rfind(')').map(|i| &stat[i + 1..]) else { return (0.0, 0.0) };
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let ticks = |i: usize| fields.get(i).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    // utime and stime are fields 14 and 15; Linux reports them in 100 Hz ticks.
    (ticks(11) / 100.0, ticks(12) / 100.0)
}

#[cfg(test)]
thread_local! {
    /// What [`memory_bytes`] says on a test's thread, if it is not zero.
    pub(crate) static MEMORY_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The memory this process may count on: the machine's, or the limit of the
/// control group it runs in where that is less, which is what a container
/// is given under Kubernetes. As good as none where neither can be read.
pub fn memory_bytes() -> u64 {
    #[cfg(test)]
    if MEMORY_HERE.get() > 0 {
        return MEMORY_HERE.get();
    }
    let machine = std::fs::read_to_string("/proc/meminfo").ok().and_then(|info| machine_bytes(&info)).unwrap_or(0);
    lesser(machine, group_limit())
}

/// [`memory_bytes`], and whether it is a control group's limit and not the
/// machine's memory.
pub fn memory_and_whence() -> (u64, bool) {
    let machine = std::fs::read_to_string("/proc/meminfo").ok().and_then(|info| machine_bytes(&info)).unwrap_or(0);
    whence(machine, group_limit())
}

/// What a process may use on a machine of `machine` bytes of memory (zero
/// where it could not be read) whose control groups hold it to `group`
/// (none where they hold it to nothing), and whether that is the groups'
/// limit and not the machine's memory.
fn whence(machine: u64, group: Option<u64>) -> (u64, bool) {
    (lesser(machine, group), group.is_some_and(|limit| machine == 0 || limit < machine))
}

/// A default of so many MiB where the process has the memory for it: that,
/// or an eighth of what the process may count on where an eighth is less.
/// For the requests a server holds as they arrived, which a default
/// written for a large machine would let take a fifth of a small
/// container. Memory that could not be read (zero) leaves the default as
/// it is.
pub fn an_eighth_at_most(default_mib: u64, may_count_on: u64) -> u64 {
    match may_count_on {
        0 => default_mib,
        bytes => default_mib.min((bytes >> 20) / 8),
    }
}

/// `MemTotal` of `/proc/meminfo`, in bytes.
fn machine_bytes(info: &str) -> Option<u64> {
    info.lines()
        .find_map(|l| l.strip_prefix("MemTotal:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
        .map(|kb| kb * 1024)
}

/// The machine's memory, or the group's limit where there is one and it is
/// less (or the machine's could not be read).
fn lesser(machine: u64, group: Option<u64>) -> u64 {
    match group {
        Some(limit) if machine == 0 || limit < machine => limit,
        _ => machine,
    }
}

/// The least memory limit among the control groups this process is in,
/// from its own up to the root. `None` where no group has one or none can
/// be read, as on a machine without control groups.
fn group_limit() -> Option<u64> {
    const ROOT: &str = "/sys/fs/cgroup";
    // Version 2 names one group for the process, `0::/path`. Inside a
    // container the path is `/` and the root is the container's own group.
    let groups = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let own = groups.lines().find_map(|line| line.strip_prefix("0::")).map(str::trim).filter(|path| !path.contains(".."));
    let mut least: Option<u64> = None;
    if let Some(path) = own {
        let mut dir = std::path::Path::new(ROOT).join(path.trim_start_matches('/'));
        loop {
            if let Some(limit) = std::fs::read_to_string(dir.join("memory.max")).ok().and_then(|text| limit_of(&text)) {
                least = Some(least.map_or(limit, |least| least.min(limit)));
            }
            if dir.as_path() == std::path::Path::new(ROOT) || !dir.pop() {
                break;
            }
        }
    }
    // Version 1 keeps the memory controller's files in a directory of its own.
    least.or_else(|| std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes").ok().and_then(|text| limit_of(&text)))
}

/// What a control group's limit file says: bytes, or no limit, which
/// version 2 writes as `max` and version 1 as a number no machine has.
fn limit_of(text: &str) -> Option<u64> {
    text.trim().parse::<u64>().ok().filter(|limit| *limit > 0 && *limit < (1 << 60))
}

pub fn rss_bytes() -> u64 {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else { return 0 };
    status
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
        .map(|kb| kb * 1024)
        .unwrap_or(0)
}

/// Rates between two snapshots.
#[derive(Debug, Clone, Serialize)]
pub struct Rates {
    pub seconds: f64,
    pub rows_in_per_s: f64,
    pub mb_in_per_s: f64,
    pub rows_decoded_per_s: f64,
    pub rows_encoded_per_s: f64,
    pub rows_uploaded_per_s: f64,
    pub rows_committed_per_s: f64,
    pub parquet_mb_per_s: f64,
    pub uploaded_mb_per_s: f64,
    pub cpu_cores: f64,
    pub cpu_sys_cores: f64,
}

pub fn rates(a: &Snapshot, b: &Snapshot) -> Rates {
    let secs = ((b.unix_ms.saturating_sub(a.unix_ms)) as f64 / 1000.0).max(1e-9);
    let per_s = |x: u64, y: u64| (y.saturating_sub(x)) as f64 / secs;
    const MB: f64 = 1_000_000.0;
    Rates {
        seconds: secs,
        rows_in_per_s: per_s(a.records_in, b.records_in),
        mb_in_per_s: per_s(a.bytes_in, b.bytes_in) / MB,
        rows_decoded_per_s: per_s(a.rows_decoded, b.rows_decoded),
        rows_encoded_per_s: per_s(a.rows_encoded, b.rows_encoded),
        rows_uploaded_per_s: per_s(a.rows_uploaded, b.rows_uploaded),
        rows_committed_per_s: per_s(a.rows_committed, b.rows_committed),
        parquet_mb_per_s: per_s(a.parquet_bytes, b.parquet_bytes) / MB,
        uploaded_mb_per_s: per_s(a.bytes_uploaded, b.bytes_uploaded) / MB,
        cpu_cores: ((b.cpu_user_s + b.cpu_sys_s) - (a.cpu_user_s + a.cpu_sys_s)) / secs,
        cpu_sys_cores: (b.cpu_sys_s - a.cpu_sys_s) / secs,
    }
}

/// Every counter as Prometheus reads them: a line each, under the name
/// `siglake_<counter>`, untyped. What a machine that decides how many
/// servers there are to be is given to read.
pub fn prometheus(snapshot: &Snapshot) -> String {
    let mut text = crate::version::metric("siglake");
    if let Ok(serde_json::Value::Object(fields)) = serde_json::to_value(snapshot) {
        for (name, value) in fields {
            if let Some(number) = value.as_f64() {
                text.push_str(&format!("siglake_{name} {number}\n"));
            }
        }
    }
    text
}

/// Print one line per interval to stderr and, when `log` is given, append the
/// raw snapshot as a JSON line. Returns a flag that stops the reporter.
pub fn spawn_reporter(metrics: Arc<Metrics>, interval: Duration, log: Option<std::fs::File>) -> Arc<AtomicBool> {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = stop.clone();
    std::thread::Builder::new()
        .name("reporter".into())
        .spawn(move || {
            let mut log = log;
            let start = Instant::now();
            let mut prev = metrics.snapshot();
            while !stop_flag.load(Relaxed) {
                std::thread::sleep(interval);
                let now = metrics.snapshot();
                let r = rates(&prev, &now);
                eprintln!(
                    "[{:>5.0}s] in {:>9.0} rows/s {:>7.1} MB/s | decoded {:>9.0} encoded {:>9.0} uploaded {:>9.0} committed {:>9.0} rows/s | parquet {:>6.1} MB/s | cpu {:>5.2} (sys {:>4.2}) | queue {} uploads {} rss {:.1}G",
                    start.elapsed().as_secs_f64(),
                    r.rows_in_per_s,
                    r.mb_in_per_s,
                    r.rows_decoded_per_s,
                    r.rows_encoded_per_s,
                    r.rows_uploaded_per_s,
                    r.rows_committed_per_s,
                    r.parquet_mb_per_s,
                    r.cpu_cores,
                    r.cpu_sys_cores,
                    now.queue_depth,
                    now.uploads_in_flight,
                    now.rss_bytes as f64 / 1e9,
                );
                if let Some(f) = log.as_mut() {
                    let _ = serde_json::to_writer(&mut *f, &now);
                    let _ = f.write_all(b"\n");
                }
                prev = now;
            }
        })
        .expect("spawn reporter");
    stop
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_default_is_an_eighth_of_the_memory_where_that_is_less() {
        // Sixteen threads and workers want 1,536 MiB of requests held.
        for gib in [16u64, 32, 48, 61, 64, 512] {
            assert_eq!(an_eighth_at_most(1536, gib << 30), 1536, "{gib} GiB");
        }
        assert_eq!(an_eighth_at_most(1536, 8 << 30), 1024);
        assert_eq!(an_eighth_at_most(1536, 1 << 30), 128);
        // Memory that could not be read changes nothing.
        assert_eq!(an_eighth_at_most(1536, 0), 1536);
        let (bytes, of_a_group) = memory_and_whence();
        assert_eq!(bytes, memory_bytes());
        assert!(!of_a_group || group_limit() == Some(bytes));
    }

    #[test]
    fn the_memory_is_a_groups_only_where_a_group_has_less_than_the_machine() {
        // No group that holds the process to anything: the machine's.
        assert_eq!(whence(64 << 30, None), (64 << 30, false));
        // A group under the machine: the group's limit, and said to be.
        assert_eq!(whence(64 << 30, Some(8 << 30)), (8 << 30, true));
        // A group over the machine, or at it, holds the process to nothing
        // the machine does not.
        assert_eq!(whence(64 << 30, Some(128 << 30)), (64 << 30, false));
        assert_eq!(whence(64 << 30, Some(64 << 30)), (64 << 30, false));
        // The machine's memory not read: a group's limit is all there is.
        assert_eq!(whence(0, Some(8 << 30)), (8 << 30, true));
        assert_eq!(whence(0, None), (0, false));
    }

    #[test]
    fn memory_is_the_lesser_of_the_machine_and_its_group() {
        assert_eq!(machine_bytes("MemTotal:       65536000 kB\nMemFree:  1 kB\n"), Some(65_536_000 * 1024));
        assert_eq!(machine_bytes("MemFree:  1 kB\n"), None);
        // No limit: version 2 says so in a word, version 1 in a number.
        assert_eq!(limit_of("max\n"), None);
        assert_eq!(limit_of("9223372036854771712\n"), None);
        assert_eq!(limit_of("0\n"), None);
        assert_eq!(limit_of("4294967296\n"), Some(4 << 30));
        // A container given 4 GiB on a machine of 64 counts on 4.
        assert_eq!(lesser(64 << 30, Some(4 << 30)), 4 << 30);
        assert_eq!(lesser(64 << 30, Some(128 << 30)), 64 << 30);
        assert_eq!(lesser(64 << 30, None), 64 << 30);
        assert_eq!(lesser(0, Some(4 << 30)), 4 << 30);
        assert_eq!(lesser(0, None), 0);
        // Whatever this machine says, it is not more than the machine has.
        let machine = std::fs::read_to_string("/proc/meminfo").ok().and_then(|info| machine_bytes(&info)).unwrap_or(0);
        assert!(memory_bytes() <= machine || machine == 0);
    }
}
