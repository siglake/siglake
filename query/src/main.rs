use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Args, Parser, Subcommand};
use siglake_query::{Engine, Options};

#[global_allocator]
static GLOBAL: siglake_query::whose::Apart<siglake::heap::Counted> = siglake_query::whose::Apart(siglake::heap::Counted::new());

#[derive(Parser)]
#[command(name = "siglake-query", version = siglake::version::version(), about = "SQL over the tables siglake writes")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct Common {
    /// A table of log records to serve, as name=location: hippo=s3://bucket/prefix, hippo=gs://bucket/prefix or logs=file:///dir. Repeatable.
    /// With a catalog (SIGLAKE_CATALOG) a table may be told by the name the
    /// catalog keeps it under and not by its location: logs=acme.logs. And
    /// with one, a question may name any table the catalog keeps as
    /// namespace.table, told here or not: the reader finds it when it is
    /// first asked, so it may be started with no table at all.
    #[arg(long = "table")]
    tables: Vec<String>,
    /// A table of spans to serve, as name=location. Repeatable.
    #[arg(long = "traces-table")]
    traces_tables: Vec<String>,
    /// A table of metric data points to serve, as name=location. Repeatable.
    #[arg(long = "metrics-table")]
    metrics_tables: Vec<String>,
    #[arg(long, default_value = "us-west-2")]
    region: String,
    /// Streams a scan reads its row groups in: the reads of the store in the
    /// air at once. Under a sort that keeps the latest or the earliest few
    /// rows, the scans of rows the table's indexes chose are held to 32 of
    /// them between them, or to one each where the scans are more than
    /// 32, whatever the threads, since every stream begins a row group
    /// before the sort can say it is not needed; scans told of fewer have
    /// the fewer. Where they have no more than 48 row groups, or the sort
    /// keeps as many rows as all its scans are given to read, they have
    /// the streams they would have under any other sort. So has a scan
    /// that checks the rows it reads, by anything asked of them that the
    /// indexes did not answer and that is not a bound of the time, before
    /// a time or after it. And so has a scan of rows found by reading
    /// their times first, a stream for each row group that holds one,
    /// unless it is given more than 32 row groups beside those to read
    /// under the sort's own word, as a sort by timestamp_ns over many rows
    /// of one microsecond is.
    #[arg(long, default_value_t = 128)]
    scan_partitions: usize,
    /// Index files asked at once.
    #[arg(long, default_value_t = 256)]
    lookups: usize,
    /// The least bytes read from the end of an index file to open it. Of a
    /// large file a 256th is read, which holds its directory.
    #[arg(long, default_value_t = 48 << 10)]
    index_tail_bytes: u64,
    /// Bytes read from the end of a data file for its footer.
    #[arg(long, default_value_t = 64 << 10)]
    footer_hint_bytes: usize,
    /// Worker threads, and DataFusion's partitions. Default: one per core.
    #[arg(long)]
    threads: Option<usize>,
    /// Send a ranged read of the store again when it has not finished after
    /// this many milliseconds at the latest, and a millisecond more for each
    /// 64 KiB it asks for, and use whichever finishes first. Sooner where
    /// recent reads say it is slow already (--second-request-percent), and
    /// no more of them than --second-request-share allows. 0: never.
    #[arg(long, default_value_t = 60)]
    second_request_ms: u64,
    /// How many ranged reads there are to each one that may be sent a
    /// second time: 5 lets one read in five be sent twice, so that a store
    /// slow for every read is not asked twice for all of them.
    #[arg(long, default_value_t = 5)]
    second_request_share: u64,
    /// Send a ranged read again once it has taken longer than this many in
    /// a hundred of the recent reads did and a quarter longer than the
    /// usual one, and after --second-request-ms at the latest. 0: after
    /// --second-request-ms always.
    #[arg(long, default_value_t = 90)]
    second_request_percent: u64,
    /// Times the S3 client sends a failed request again before the query
    /// fails. It waits 100 ms or more before each.
    #[arg(long, default_value_t = 6)]
    store_retries: usize,
    /// Threads that do nothing but talk to the store. 0: requests are made
    /// on the threads that compute the answer.
    #[arg(long, default_value_t = 0)]
    io_threads: usize,
    /// The MiB all the questions under way may hold together for what they
    /// work with: the groups they count, the rows they sort or join, and
    /// the sets of rows a file's index puts together and chooses for them
    /// (a bit a row of the file each). One that needs more is given up
    /// (507), and nothing is put on a disk to hold more. What is being
    /// read of the tables' files is not counted, nor is an answer being
    /// sent. Told nothing: half of the memory the reader may count on,
    /// which is the machine's or the limit of the container it runs in,
    /// beyond what it keeps between questions (the three caches below). 0:
    /// no most, and a question that needs more than the machine has ends
    /// the reader.
    #[arg(long)]
    questions_memory_mib: Option<usize>,
    /// MiB the scans of all the questions under way may hold together of
    /// the row groups they are reading: what is fetched of each, the pages
    /// opened and the batches of rows on their way, none of which is in
    /// what the questions are counted to hold. A row group waits for room
    /// and no question is given up for want of it: with little room a scan
    /// reads fewer row groups at once. Told nothing: a quarter of the
    /// memory the reader may count on beyond what it keeps between
    /// questions. 0: no bound, and scans enough at once end the reader.
    #[arg(long)]
    scans_memory_mib: Option<usize>,
    /// MiB of memory the reader holds past which its scans start no row
    /// group while another is being read: they wait for memory to be given
    /// back, whatever holds it, with one row group at a time going on.
    /// What the reader holds is its resident memory, read as it is. Told
    /// nothing: four fifths of the memory the reader may count on. 0: no
    /// such mark.
    #[arg(long)]
    memory_high_mib: Option<usize>,
    /// MiB of memory the reader holds past which no question is counted
    /// more for what it works with: the one that asks for more is given up
    /// (507, kind `memory`), whatever the counts say, so that the reader
    /// is not ended with every question it has under way. Told nothing:
    /// fifteen sixteenths of the memory the reader may count on. 0: no
    /// such mark.
    #[arg(long)]
    memory_full_mib: Option<usize>,
    /// Do not give a question up once the reader is past that mark. Without
    /// this the question that holds the most is (507, kind `memory`), as the
    /// allocator tells it, whether it asks for more or not: some steps take
    /// memory that they do not count, and the system ends a reader that
    /// goes past its limit, with every question it is answering. With this
    /// only a question that asks for more is refused past the mark.
    #[arg(long)]
    no_memory_watch: bool,
    /// Milliseconds ahead that the reader's memory is reckoned for that, at
    /// the pace it grows, once it holds half the mark: a question that is
    /// given up stops a moment later, and takes more until then. With more
    /// than 0 questions are given up that would have fitted.
    #[arg(long, default_value_t = 0)]
    memory_ahead_ms: u64,
    /// How many questions that were refused for memory may wait for what others
    /// hold, each to be begun again in its turn where there is room for it. One
    /// that waits is not counted among those answered at once. 0: one that is
    /// refused is told so at once (507). Two for each thread, with
    /// `--memory-high-mib` at the value of `--memory-full-mib`, is what was tried.
    /// To be tried, and not recommended: a question that is begun again and
    /// refused a second time waits until `--memory-wait-ms` is over and is then
    /// refused, even when nothing else holds memory.
    #[arg(long, default_value_t = 0)]
    memory_waiting: usize,
    /// The most milliseconds such a question waits, from when it was first
    /// refused: past that it is told that it was.
    #[arg(long, default_value_t = siglake_query::turns::LONGEST.as_millis() as u64)]
    memory_wait_ms: u64,
    /// The most MiB that a function may be asked to make one value of, as
    /// repeat('x', 2000000000) and range(0, 2000000000) are: one that is asked
    /// for more is refused (400), and one that is asked for what the reader has
    /// not left is given up (507, kind `memory`), before it makes any. Told
    /// nothing: a fifth of the memory the reader may count on. 0: as much as
    /// is left.
    #[arg(long)]
    longest_value_mib: Option<u64>,
    /// MiB of text that a batch of long rows is to hold, where a question
    /// reads many: rows of 100 KB are then read and put together some 300 at
    /// a time, and not by the 8,192 that others are, of which no count is
    /// kept. Less holds less and is slower.
    #[arg(long, default_value_t = 32)]
    batch_text_mib: u64,
    /// The most groups that a question with a grouping, an order and a limit
    /// (the latest 100 different messages) keeps alone: what they take is
    /// reserved before the first row, on every thread, whether there are as
    /// many or not. One with a higher limit keeps every group there is, and
    /// is counted what they take. 0: every such question does.
    #[arg(long, default_value_t = 10_000)]
    best_groups: usize,
    /// MiB a row group's reader may keep of the columns a filter looked
    /// at, so as not to read them again for the answer. It is kept for
    /// each row group being read and counted nowhere; measured, a question
    /// took as long without it.
    #[arg(long, default_value_t = 0, hide = true)]
    predicate_cache_mib: usize,
    /// Milliseconds the store's addresses are kept before they are asked
    /// for again; S3's are good for 5,000. 0: they are asked for with each
    /// connection.
    #[arg(long, default_value_t = 5000)]
    addresses_kept_ms: u64,
    /// Connections to the store kept open with nothing to do.
    #[arg(long, default_value_t = 1024)]
    idle_connections: usize,
    /// Requests one read of an index file's ranges keeps out at once.
    #[arg(long, default_value_t = 64)]
    ranges_at_once: usize,
    /// Ranged reads of the store out at once, over every question: one
    /// past so many waits for one to finish. 0: as many as are asked for.
    #[arg(long, default_value_t = 1024)]
    gets_at_once: usize,
    /// Read each table's files from its manifests, four rounds of requests,
    /// even when its version has a file list, which is two.
    #[arg(long)]
    no_file_list: bool,
    /// For a query that sorts by time and keeps a few rows, read every row
    /// the filters choose, as DataFusion plans it, and not only the files
    /// that can hold the rows it keeps.
    #[arg(long)]
    no_newest_first: bool,
    /// For such a query, read every row group of the files that can hold
    /// its rows, and not only the row groups whose times reach them. No
    /// times are then read first to find its rows (--no-read-times).
    #[arg(long)]
    no_row_group_times: bool,
    /// For such a query, read every chosen row of the row groups whose
    /// times reach its rows, and not only the pages whose times do. No
    /// times are then read first to find its rows (--no-read-times).
    #[arg(long)]
    no_page_times: bool,
    /// For such a query, read every chosen row of the pages whose times
    /// reach its rows, and do not first read the times of the row groups
    /// that end latest to find which rows those are.
    #[arg(long)]
    no_read_times: bool,
    /// The times are read first for a scan left more than 48 row groups,
    /// which reads them one after another on a few streams. Read them for
    /// a scan of no more as well, where it would otherwise fetch this many
    /// MiB: such a scan has a stream for each row group, up to
    /// --scan-partitions, and with as many asks for all its row groups at
    /// once, so that the times are a round of requests before it, which
    /// pays where bytes cost more than a round does. 0: for every such
    /// query. The 48 are counted of the row groups a query's time range
    /// holds whole, whose times are the ones read. A query whose range
    /// ends inside files has a second scan, of the row groups it ends
    /// within, and the few streams are for the two together: it may be
    /// held to them and have no times read unless it is told so here.
    #[arg(long, value_name = "MIB")]
    read_times_from_mib: Option<u64>,
    /// Read each table for the first time from its version hint, two
    /// rounds of requests, even when its writer keeps the newest file list
    /// under a fixed name, which is one.
    #[arg(long)]
    no_first_list: bool,
    /// Ask for a data file's footer only once its index has chosen rows of
    /// it, and not beside the index when a few files are asked.
    #[arg(long)]
    no_footers_ahead: bool,
    /// Read the times of the rows of a file a time range cuts through, and
    /// do not ask the file's index which rows lie in the range's minutes.
    #[arg(long)]
    no_minute_ranges: bool,
    /// Count rows by minute, hour or day by reading the time of every row
    /// the filters choose, as DataFusion plans it, even when the table's
    /// indexes list their rows by minute.
    #[arg(long)]
    no_minute_counts: bool,
    /// Check a comparison of the severity number row by row, even when the
    /// table's indexes list their rows by severity number.
    #[arg(long)]
    no_severity_index: bool,
    /// Read every dictionary block a prefix or pattern could be in, even
    /// when an index says which characters the words of each block hold.
    #[arg(long)]
    no_block_characters: bool,
    /// Find every term in its dictionary block, even when an index's
    /// directory lists the terms stored on their own with where their
    /// postings are.
    #[arg(long)]
    no_own_terms: bool,
    /// Ask every file's index for every question, even where the table has
    /// a term pack that holds the question's terms for all of them.
    #[arg(long)]
    no_term_packs: bool,
    /// Count from the terms' rows even where a term pack's tally has the
    /// count.
    #[arg(long)]
    no_tallies: bool,
    /// Open index files with a guess at how many bytes at their ends hold
    /// their directories, even where the table says.
    #[arg(long)]
    no_index_tails: bool,
    /// Mebibytes of dictionary blocks kept in memory between questions, so
    /// that a later question about a term in one of them asks the store only
    /// for the term's rows. 0: every question reads its blocks from the store.
    #[arg(long, default_value_t = 256)]
    dictionary_cache_mb: usize,
    /// Mebibytes of what questions read of index and data files kept in
    /// memory between questions, by file and byte range: a term's rows and
    /// positions, the pages of the columns a scan read. A file is never
    /// written twice, so a range kept is the range in the store. Quickwit's
    /// searcher keeps 1500 MB of such ranges. 0: every question reads what
    /// it needs from the store.
    #[arg(long, default_value_t = 1500)]
    storage_cache_mb: u64,
    /// The longest range of a data file kept among those ranges, in KiB. A
    /// column of a row group read whole is megabytes: a scan of a table
    /// reads more of them than may be kept, each one kept pushes out what
    /// the questions that read little come back to, and the reader holds
    /// more memory than it counts while they come and go. A megabyte comes
    /// from the store in one request. 0: a range of any length is kept.
    #[arg(long, default_value_t = 1024)]
    storage_cache_range_kib: u64,
    /// Keep nothing of the contents of a table's data and index files
    /// between questions: no byte ranges and no dictionary blocks. A
    /// question asked again then reads again what it read of them the
    /// first time. The files' metadata stays within `--metadata-cache-mb`,
    /// which is the rule the published Hippodrome figures were measured
    /// under: data caches off, metadata caches as each system has them.
    #[arg(long)]
    keep_no_data: bool,
    /// Mebibytes of the files' metadata, which is index directories and
    /// Parquet footers, kept in memory between questions; past it, those
    /// asked for longest ago are let go when a question ends. Quickwit's
    /// searcher keeps 500 MB of its splits' footers. 0: none, and with
    /// `--keep-no-data` only the table's version and its list of files
    /// outlive a question.
    #[arg(long, default_value_t = 500)]
    metadata_cache_mb: u64,
    /// The tables found in the catalog that the reader keeps, those it was
    /// started with not among them: of each its version, its list of files,
    /// what is held of those files' metadata, and what was counted of it.
    /// Past so many, those asked about longest ago are let go of when a
    /// question ends, none that a question holds among them. A question
    /// that names one again finds it in the catalog again, as it is there
    /// then, and waits for that. 0: every table that was ever asked about.
    #[arg(long, default_value_t = siglake_query::TABLES_KEPT)]
    tables_kept: usize,
    /// How much those tables may hold together of themselves, in MiB: what
    /// every table takes, its list of files, and the directories of its term
    /// packs, and not what `--metadata-cache-mb` counts. Past it those asked
    /// about longest ago are let go of as by `--tables-kept`, but for the
    /// sixteen asked about last, however large. Of a reader with a catalog it
    /// is counted to what is kept between questions, by which
    /// `--questions-memory-mib` and `--scans-memory-mib` are chosen where they
    /// are not told. 0: any number. Default: one part in 32 of the memory the
    /// reader may use.
    #[arg(long)]
    tables_kept_mib: Option<u64>,
    /// Read of a data file's page indexes only where its pages are, and not
    /// what it says of the values in each: a scan then passes pages by on
    /// the rows the index chose alone.
    #[arg(long)]
    no_column_index: bool,
    /// Hold of every index directory only the first term of every eighth
    /// dictionary block, from the start and not only when the metadata held
    /// is more than --metadata-cache-mb allows: a question then reads the
    /// entries of the blocks it needs beside the blocks.
    #[arg(long)]
    index_runs: bool,
    /// Read every footer of a data file with all it says of every column
    /// and keep none packed, as footers were held before they were held
    /// compact: for measuring what that saves.
    #[arg(long)]
    whole_footers: bool,
    /// How an index file is opened. `whole`: by its whole directory, most
    /// of a megabyte for ten million rows, which then answers a question
    /// about a common word or a value with no request. `first`: by the
    /// first level of its directory, some kilobytes, after which every
    /// question about a word reads the few blocks it sorts among, one
    /// round more for a common word. `auto`: whole while the table's
    /// directories are together within --index-first-past-mb, by the first
    /// level past that, where reading them all takes longer than a round.
    #[arg(long, default_value = "auto")]
    index_open: String,
    /// Mebibytes of index directories a table may have, all its files
    /// together, and still have them read whole under --index-open auto.
    #[arg(long, default_value_t = 256)]
    index_first_past_mb: u64,
    /// Mebibytes a second ranged reads are asked of the store at, so that
    /// what a question reads does not arrive faster than the machine's
    /// network allowance lets in. The default suits a machine allowed 15
    /// Gbit/s in bursts, which is where it was measured; one with a smaller
    /// allowance wants a lower rate. 0: reads are sent as they are asked for.
    #[arg(long, default_value_t = 1200)]
    store_mib_per_s: u64,
    /// Mebibytes that may be asked of the store at once after a quiet
    /// spell, before the rate applies.
    #[arg(long, default_value_t = 16)]
    store_burst_mib: u64,
    /// Mebibytes a question's scans may read, by its plan, past which it
    /// is a long question; one that has read as much is a long one from
    /// then on, whatever its plan said. The bytes are the most the scans
    /// may read: a question whose scans all sit under a sort or a limit
    /// that keeps a few rows is not long by them, for those scans stop
    /// early. 0: no question is long by its bytes. With this, --long-rows
    /// and --long-after-s all 0, as they are by default, no question is
    /// held apart and the --long-… flags below do nothing.
    #[arg(long, default_value_t = 0)]
    long_mib: u64,
    /// Rows a question's scans may hand a grouping, by its plan, past
    /// which it is a long question. 0: none is long by its rows.
    #[arg(long, default_value_t = 0)]
    long_rows: u64,
    /// Seconds a question may run before it is counted a long one, looked
    /// at when it reads of the store. 0: none is long by its time.
    #[arg(long, default_value_t = 0.0)]
    long_after_s: f64,
    /// Long questions answered at once: one more waits --long-wait-ms for
    /// a place and is then told to come back (503, with Retry-After). A
    /// question that becomes long while it runs is not stopped. 0: as
    /// many as come.
    #[arg(long, default_value_t = 0)]
    long_questions: usize,
    /// Milliseconds a long question waits for a place before it is told to
    /// come back.
    #[arg(long, default_value_t = 2000)]
    long_wait_ms: u64,
    /// Partitions a long question is planned for. 0: as many as any
    /// question (--threads).
    #[arg(long, default_value_t = 0)]
    long_partitions: usize,
    /// Streams a long question's scan reads its row groups in. 0: as many
    /// as any question's (--scan-partitions).
    #[arg(long, default_value_t = 0)]
    long_scan_partitions: usize,
    /// Threads of their own that long questions' rows are read on. 0: the
    /// reader's, as what is said of long questions was measured. They are
    /// no wall: a long question's plan is made on the reader's threads; a
    /// connection to the store that one of these threads opens is driven
    /// by it for whoever uses the connection next; and what a long
    /// question holds of the scans' room and of memory comes back when
    /// one of these threads lets go of it. Not measured under load.
    #[arg(long, default_value_t = 0)]
    long_threads: usize,
    /// The niceness of those threads, 0 to 19: with as many of them as the
    /// reader has threads and 19 here, a long question has every processor
    /// no other question wants.
    #[arg(long, default_value_t = 0)]
    long_nice: i32,
    /// The seconds a question may take to be planned, as they are reckoned
    /// before it is: one that would take longer is refused (400), and the
    /// words say what of it is too much. A reckoning, and no meter: most of
    /// what comes near it holds half a GiB or less while it is planned, with
    /// the allocator's huge pages off, and some questions hold several times
    /// that; more as this is raised. Each scan in a plan holds some 1 kB beside
    /// that for each row group of its table. A plan that is being made is ended
    /// between two of its steps, by --max-seconds too, and not within one, which
    /// has a processor and what it holds to its end. 0: a question is planned
    /// whatever it takes.
    #[arg(long, default_value_t = siglake_query::chains::DEFAULT_SECONDS)]
    max_planning_seconds: f64,
    /// How many parts there may be to go through again for each file that a
    /// question opens: the operators, columns and values of what it filters by,
    /// with every column written out as what it stands for, and what a column
    /// that is made by many casts is asked for its type. Past it the longest
    /// columns are worked out for every row and then asked. 0: any number.
    #[arg(long, default_value_t = siglake_query::made_first::PARTS)]
    max_filter_parts: usize,
}

#[derive(Subcommand)]
enum Command {
    /// Serve SQL over HTTP.
    Serve {
        #[command(flatten)]
        common: Common,
        /// Milliseconds between looks for a newer version of each table,
        /// which questions are answered from once it is read. 0: the tables
        /// stay as the first question found them.
        #[arg(long, default_value_t = 1000)]
        follow_ms: u64,
        #[arg(long, default_value = "127.0.0.1:7280")]
        listen: SocketAddr,
        /// The file of tokens: with it a question is answered only if it
        /// bears one of them (`Authorization: Bearer <token>`) that may ask
        /// of every workspace whose tables it names. Default: the file the
        /// environment's SIGLAKE_TOKENS names, and without either every
        /// question is answered.
        #[arg(long)]
        tokens: Option<std::path::PathBuf>,
        /// What the reader holds requests to: an origin whose pages may
        /// ask it and read what they are answered
        /// (`https://app.example.com`, as a browser names it, with its
        /// scheme), or a name the reader may be asked under
        /// (`reader.internal`, or `.internal` for every name under it; the
        /// name alone, without a port); may be given more than once.
        /// Default: what the environment's SIGLAKE_ALLOW lists, with
        /// commas between, which is left out whole where this is given.
        /// What is written without a scheme is a name, whatever was
        /// meant, and once any name is listed a request under a name that
        /// is not listed is refused: the reader says when it starts what
        /// it took as origins and what as names. A reader without tokens
        /// refuses (403) a request that bears an Origin not listed, at
        /// every address and by every method; and, where it listens on
        /// loopback only or once any name is listed, a request under a
        /// name that is neither `localhost`, an address in figures nor
        /// listed (`.localhost` lists the names under `localhost`). A
        /// client that is no browser bears no Origin, and is refused for
        /// none. Neither does what a page has a browser fetch by GET
        /// without reading it (an image, a frame): under a known name
        /// that is answered, unread. A reader with tokens refuses no
        /// Origin but at `/mcp`, since a page has no token; it holds a
        /// request to its name once a name is listed, at every address,
        /// those that ask for no token among them; and a page of a listed
        /// origin is told that it may read its answers.
        #[arg(long, value_name = "ORIGIN|NAME", value_parser = siglake::allowed::listed)]
        allow: Vec<siglake::allowed::Listed>,
        /// Do not read the program into memory before listening. A process
        /// started on a machine that holds none of its file, as a benchmark
        /// that empties the page cache starts it, then waits on the disk in
        /// its first question for each part of the program that question is
        /// the first to use: 57 ms of a cold question, measured.
        #[arg(long)]
        no_program_read: bool,
        /// Leave the table of the process's open files to grow when it is
        /// full. It has room for 64 at first, and growing it in a process
        /// with threads holds every thread that opens a connection for tens
        /// of milliseconds: 44 ms of a first question that asks more than
        /// fifty files, measured.
        #[arg(long)]
        no_descriptor_room: bool,
        /// Leave the TLS library to seed its random generator when the
        /// first connection to the store is opened, inside the first
        /// question, and not before listening.
        #[arg(long)]
        no_random_seed: bool,
        /// Say ready as soon as the process listens, with no table read:
        /// the first question then reads the table's version and its list
        /// of files before anything else. Without this they are read when
        /// the process starts and it says ready once they are, as a
        /// searcher is ready once it holds its list of splits.
        #[arg(long)]
        ready_unread: bool,
        /// Before listening, ask each table's store for an object that is
        /// not there, outside the table, to know that the store can be
        /// reached: that fetches the credentials and leaves a connection
        /// open, which the first question otherwise waits for. Off unless
        /// asked for: it took 4 ms off a first question, measured, and
        /// without it the server has asked its store nothing when its first
        /// question comes.
        #[arg(long)]
        store_check: bool,
        /// The most bytes of a question's body: a longer one is refused
        /// (413) and not read.
        #[arg(long, default_value_t = 1 << 20)]
        max_question_bytes: usize,
        /// The seconds a question may run, to its last row: then it is
        /// given up (504) and the reading for it ends. A question may ask
        /// for less (`timeout_ms`). 0: as long as it takes.
        #[arg(long, default_value_t = 300.0)]
        max_seconds: f64,
        /// The most rows of an answer sent whole, which the reader holds
        /// whole in memory before it sends it: an answer of more is cut
        /// there and says so (`truncated`). A question may ask for fewer
        /// (`max_rows`). An answer asked for a line at a time (`Accept:
        /// application/x-ndjson`) is held a batch at a time and has no most
        /// but the question's own. 0: no most.
        #[arg(long, default_value_t = 100_000)]
        max_rows: usize,
        /// The most bytes of an answer's rows where it is sent whole, as
        /// they are sent: an answer of more is refused (507) once that many
        /// were made. The reader holds such an answer twice over while it
        /// makes the reply (what a look at a table's attributes found, in
        /// what was measured, two to four times where it is 10,000 long
        /// keys and three to seven where it is as many long values; where
        /// little is counted more times over, and little in all), and as
        /// many of them as are asked for at once. An answer sent as its
        /// rows are read has no most. 0: no most.
        #[arg(long, default_value_t = siglake_query::server::ANSWER_BYTES)]
        max_answer_bytes: usize,
        /// The most questions answered at once: one more is told to come
        /// back in a second (503). Told nothing: four for each thread the
        /// reader answers with, past which the answers a second fall and
        /// every answer waits longer. 0: no most. What a reader can answer
        /// at once depends on the questions;
        /// `siglake_query_questions_under_way` is what to scale on.
        #[arg(long)]
        max_questions: Option<u64>,
        /// Do not answer the Model Context Protocol. Without this the
        /// reader answers it itself at `/mcp` (POST), to whoever it would
        /// answer a question: the same token, held to the same workspaces,
        /// and a call of a tool what it would be at the reader's other
        /// addresses with that token.
        #[arg(long)]
        no_mcp: bool,
        /// The most rows a call at `/mcp` may ask for in its answer. Told
        /// nothing, a call is answered 100.
        #[arg(long, default_value_t = 10_000)]
        mcp_max_rows: u64,
        /// The most bytes of rows a call at `/mcp` may ask for in its
        /// answer. The reader holds an answer whole until it is sent: its
        /// rows twice over, and up to three times where they are full of
        /// what JSON escapes. Told nothing, a call is answered 32,768.
        #[arg(long, default_value_t = 1 << 20, value_parser = clap::value_parser!(u64).range(1..))]
        mcp_max_bytes: u64,
        /// The file of limits, as a server is given: of it a reader takes
        /// `questions_at_once`, the most questions reading a workspace's
        /// tables that it answers at once, and one more is told to come
        /// back (429). Default: the file the environment's SIGLAKE_LIMITS
        /// names, and without either no workspace is held to anything.
        #[arg(long)]
        limits: Option<std::path::PathBuf>,
        /// Threads beside those it answers with, which sleep until some of
        /// those have been in one turn of a question for half a second, as
        /// working out a costly column over many rows is one, and are let in
        /// for them then, so that others are answered meanwhile. A question
        /// that is long to plan needs none: its plan is made beside the threads
        /// that answer. Told nothing, none.
        #[arg(long)]
        spare_threads: Option<usize>,
        /// Say at `/healthz` that the reader is not well (503), to be started
        /// again, once so many questions whose askers are gone are still at
        /// work, each with a thread. Told nothing: one more than three
        /// quarters of the threads it answers with. 0: never.
        #[arg(long)]
        unwell_at: Option<usize>,
        /// The file of the secret the readers of this deployment are all
        /// started with: with it the reader is told that it has peers, and
        /// answers a part of a question to a reader that shows that it has
        /// the same. The secret itself is sent to nobody. Whoever has it may
        /// read every table of these readers: it is kept as a token for
        /// every workspace is. The file is read once, when the reader
        /// starts, and holds one line of 32 bytes or more, which are to be
        /// random (`openssl rand -hex 32` makes one). Default: the
        /// file the environment's SIGLAKE_PEER_SECRET_FILE names, and
        /// without either the reader answers no part and knows of none.
        #[arg(long)]
        peer_secret: Option<std::path::PathBuf>,
        /// Threads the parts of other readers' questions are answered with,
        /// beside those this reader answers its own askers with
        /// (--threads), which no part is given: so whatever its peers send
        /// it, its own askers have every one of those. They share the
        /// processors. Told nothing, half as many as --threads. Fewer leave
        /// more of the processors to the reader's own askers and make its
        /// peers wait longer for the parts it answers.
        #[arg(long)]
        parts_threads: Option<usize>,
        /// The most parts of other readers' questions answered at once, in
        /// places of their own beside --max-questions: one more is not
        /// taken, and the reader that asked for it runs it itself. Told
        /// nothing: four for each of --parts-threads. 0: no most.
        #[arg(long)]
        parts_at_once: Option<u64>,
        /// Mebibytes that requests of other readers for parts may hold
        /// together while they come, before they are opened: until then
        /// nothing says that a reader of this deployment sent one. One that
        /// there is no room for is refused before any of it is read, and the
        /// reader that sent it runs the part itself. One is some thousand
        /// bytes, and a quarter of a mebibyte more than --max-question-bytes
        /// at the most: that much there is always room for. 0: no most.
        #[arg(long, default_value_t = siglake_query::server::PEER_REQUESTS_BYTES >> 20)]
        peer_requests_mib: u64,
        /// Mebibytes that the versions of all tables may hold together which
        /// are kept for parts of other readers' questions: the version this
        /// reader left last, and those that readers which have followed a
        /// table less far or further ask at. A list of 190,000 files takes
        /// 100. A part that is asked at a version there is no room for is run
        /// by the reader that asked. 0: no most.
        #[arg(long, default_value_t = 256)]
        parts_versions_mib: u64,
        /// The other readers of this deployment, by their addresses
        /// (http://host:port), with commas between them or the flag given
        /// again, each address one reader's and not a balancer's of
        /// several: this reader asks them for parts of its questions, each
        /// for a part of a table's rows, and puts what they give with its
        /// own part. It names the others and not itself, they are started
        /// with the same secret (--peer-secret), and they read the same
        /// tables. Without it every question is this reader's own.
        #[arg(long, value_delimiter = ',')]
        peers: Vec<String>,
        /// The other readers of this deployment, by a name that answers
        /// the address of every reader (http://name:port), as the name of
        /// a headless Service does: in place of --peers, for readers that
        /// are added and taken away while the deployment runs. The name
        /// is looked up every 5 seconds, and each address it answers is
        /// asked which reader it is before it is asked for a part: so the
        /// name may answer this reader too, and a reader of another
        /// release, and neither is asked. While its lookups fail the
        /// peers of its last answer are kept for 30 seconds, and then the
        /// reader answers alone until the name answers again.
        #[arg(long, conflicts_with = "peers")]
        peers_name: Option<String>,
        /// Seconds a peer that was asked for a part may give nothing of
        /// it, not even that it is there, which one that works says every
        /// half second: then this reader runs the part itself, and asks
        /// that peer for no other until it has said that it is there. So a
        /// question waits no longer than this for a reader that is gone or
        /// stands still. 0: as long as the question may take.
        #[arg(long, default_value_t = 3.0)]
        peers_silent_seconds: f64,
        /// Mebibytes a question is forecast to read, by the files of its
        /// table that its times do not leave out, from which it is asked
        /// of the peers in parts: one that reads less is answered by this
        /// reader alone, and costs no asking. A count by one column or by
        /// a stretch of time that the indexes group, with no condition but
        /// a time, is forecast by the part of each of those files that
        /// lies in its time. 0: every question that can
        /// be asked in parts is, but for the counts that
        /// --parts-from-files leaves to this reader.
        #[arg(long, default_value_t = 1024)]
        parts_from_mib: u64,
        /// Files whose indexes a count has to ask, from which it is asked
        /// of the peers in parts, where the dictionaries of those indexes
        /// alone tell it: how many rows hold one word or one value, or lie
        /// in whole minutes. One that has fewer to ask is answered by this
        /// reader alone: asked again, it gains nothing by more readers, though
        /// the first time it may. As many as --lookups unless told. 0: such a
        /// count goes by --parts-from-mib alone.
        #[arg(long)]
        parts_from_files: Option<usize>,
    },
    /// Run one query and print its reply.
    Sql {
        #[command(flatten)]
        common: Common,
        /// Run it this many times in the one process.
        #[arg(long, default_value_t = 1)]
        repeat: usize,
        /// Print the plan instead of running it.
        #[arg(long)]
        explain: bool,
        query: String,
    },
    /// Time ranged reads of one object, in several streams, each stream
    /// reading one range after another: what a scan's reads cost when
    /// nothing else is done with them.
    Probe {
        /// The table location: s3://bucket/prefix or gs://bucket/prefix.
        #[arg(long)]
        location: String,
        #[arg(long, default_value = "us-west-2")]
        region: String,
        /// The object, relative to the location; or with a trailing `*`,
        /// every object whose name starts so, read in turn.
        #[arg(long)]
        file: String,
        /// Wait this long between one read of a stream and its next.
        #[arg(long, default_value_t = 0)]
        pause_ms: u64,
        #[arg(long, default_value_t = 16)]
        streams: usize,
        #[arg(long, default_value_t = 40)]
        reads: usize,
        #[arg(long, default_value_t = 130_000)]
        bytes: u64,
    },
}

/// The engine of a reader told `common`, whose versions kept for parts may hold `versions_for_parts` bytes.
fn engine(common: &Common, versions_for_parts: u64) -> Result<(Engine, usize)> {
    let threads = common.threads.unwrap_or_else(|| std::thread::available_parallelism().map_or(8, |n| n.get())).max(1);
    let named = |tables: &[String], flag: &str| {
        tables
            .iter()
            .map(|t| t.split_once('=').map(|(name, location)| (name.to_string(), location.to_string())).with_context(|| format!("{flag} takes name=location, got {t:?}")))
            .collect::<Result<Vec<_>>>()
    };
    let traces = named(&common.traces_tables, "--traces-table")?;
    let points = named(&common.metrics_tables, "--metrics-table")?;
    let tables = [named(&common.tables, "--table")?, traces.clone(), points.clone()].concat();
    if tables.is_empty() && siglake::catalog::Catalog::from_env()?.is_none() {
        anyhow::bail!("no table is told (--table, --traces-table, --metrics-table) and SIGLAKE_CATALOG names no catalog to find tables in");
    }
    let may_count_on = siglake::metrics::memory_bytes();
    let tables_kept_bytes = siglake_query::held::tables_most_for(common.tables_kept_mib, may_count_on);
    // What it keeps between questions, all of it full: of a reader that finds tables in a catalog, them too.
    let of_tables = if siglake::catalog::Catalog::from_env()?.is_some() { tables_kept_bytes } else { 0 };
    let kept = of_tables + (common.metadata_cache_mb << 20) + if common.keep_no_data { 0 } else { (common.storage_cache_mb << 20) + ((common.dictionary_cache_mb as u64) << 20) };
    let options = Options {
        region: common.region.clone(),
        scan_partitions: common.scan_partitions,
        lookups: common.lookups,
        index_tail_bytes: common.index_tail_bytes,
        footer_hint_bytes: common.footer_hint_bytes,
        target_partitions: threads,
        second_request_ms: common.second_request_ms,
        second_request_share: common.second_request_share,
        second_request_percent: common.second_request_percent,
        store_retries: common.store_retries,
        io_threads: common.io_threads,
        questions_memory_bytes: siglake_query::held::most_for(common.questions_memory_mib, may_count_on, kept),
        scans_memory_bytes: siglake_query::held::scans_most_for(common.scans_memory_mib, may_count_on, kept),
        memory_high_bytes: siglake_query::held::high_for(common.memory_high_mib, may_count_on),
        memory_full_bytes: siglake_query::held::full_for(common.memory_full_mib, may_count_on),
        memory_waiting: common.memory_waiting,
        memory_wait_ms: common.memory_wait_ms,
        longest_value_bytes: siglake_query::asked::longest_for(common.longest_value_mib, may_count_on),
        batch_text_bytes: common.batch_text_mib.max(1).saturating_mul(1 << 20),
        best_groups: common.best_groups,
        memory_watch: !common.no_memory_watch,
        memory_ahead_ms: common.memory_ahead_ms,
        predicate_cache_bytes: Some(common.predicate_cache_mib << 20),
        addresses_kept_ms: common.addresses_kept_ms,
        idle_connections: common.idle_connections,
        ranges_at_once: common.ranges_at_once,
        gets_at_once: common.gets_at_once,
        file_list: !common.no_file_list,
        newest_first: !common.no_newest_first,
        row_group_times: !common.no_row_group_times,
        page_times: !common.no_page_times,
        read_times: !common.no_read_times,
        read_times_from_bytes: common.read_times_from_mib.map_or(u64::MAX, |mib| mib.saturating_mul(1 << 20)),
        first_list: !common.no_first_list,
        footers_ahead: !common.no_footers_ahead,
        minute_ranges: !common.no_minute_ranges,
        minute_counts: !common.no_minute_counts,
        severity_index: !common.no_severity_index,
        block_characters: !common.no_block_characters,
        own_terms: !common.no_own_terms,
        term_packs: !common.no_term_packs,
        tallies: !common.no_tallies,
        index_tails: !common.no_index_tails,
        dictionary_cache_bytes: common.dictionary_cache_mb << 20,
        storage_cache_bytes: common.storage_cache_mb << 20,
        storage_cache_range_bytes: common.storage_cache_range_kib << 10,
        keep_data: !common.keep_no_data,
        metadata_cache_bytes: common.metadata_cache_mb << 20,
        tables_kept: common.tables_kept,
        tables_kept_bytes,
        column_index: !common.no_column_index,
        index_runs: common.index_runs,
        whole_footers: common.whole_footers,
        short_copies: true,
        index_first: match common.index_open.as_str() {
            "auto" => None,
            "whole" => Some(false),
            "first" => Some(true),
            other => anyhow::bail!("--index-open takes auto, whole or first, got {other:?}"),
        },
        index_first_past_bytes: common.index_first_past_mb << 20,
        traces_tables: traces.into_iter().map(|(name, _)| name).collect(),
        metrics_tables: points.into_iter().map(|(name, _)| name).collect(),
        store_bytes_a_second: common.store_mib_per_s << 20,
        store_burst_bytes: common.store_burst_mib << 20,
        lanes: siglake_query::lanes::Settings {
            long_bytes: common.long_mib << 20,
            long_rows: common.long_rows,
            long_after: (common.long_after_s > 0.0).then(|| std::time::Duration::from_secs_f64(common.long_after_s)),
            at_once: common.long_questions,
            wait: std::time::Duration::from_millis(common.long_wait_ms),
            partitions: common.long_partitions,
            scan_streams: common.long_scan_partitions,
            threads: common.long_threads,
            nice: common.long_nice.clamp(0, 19),
        },
        max_planning_seconds: common.max_planning_seconds,
        versions_for_parts_bytes: versions_for_parts,
        max_filter_parts: common.max_filter_parts,
    };
    Ok((Engine::new(&tables, &options)?, threads))
}

fn main() -> Result<()> {
    // Before anything else: see the module.
    siglake::processor::check();
    siglake::heap::count_if_asked();
    let cli = Cli::parse();
    // Before any thread: a first question opens a connection to the store
    // for each file of its table, at once.
    if !matches!(cli.command, Command::Serve { no_descriptor_room: true, .. }) {
        if let Err(err) = siglake::descriptors::make_room() {
            eprintln!("no room was made for file descriptors ahead of need: {err}");
        }
    }
    match cli.command {
        Command::Serve { common, follow_ms, listen, tokens, no_program_read, no_descriptor_room: _, no_random_seed, ready_unread, store_check, max_question_bytes, max_seconds, max_rows, max_answer_bytes, max_questions, no_mcp, mcp_max_rows, mcp_max_bytes, limits: held_to, allow, spare_threads, unwell_at, peer_secret, parts_threads, parts_at_once, peer_requests_mib, parts_versions_mib, peers: asks_of, peers_name, peers_silent_seconds, parts_from_mib, parts_from_files } => {
            let mut limits = siglake_query::server::Limits {
                question_bytes: max_question_bytes,
                time: (max_seconds > 0.0).then(|| std::time::Duration::from_secs_f64(max_seconds)),
                rows: (max_rows > 0).then_some(max_rows),
                answer_bytes: (max_answer_bytes > 0).then_some(max_answer_bytes),
                at_once: None,
                parts_at_once: None,
                peer_requests_bytes: (peer_requests_mib > 0).then(|| peer_requests_mib.saturating_mul(1 << 20)),
                taken: siglake_query::server::TAKEN,
            };
            let tokens = siglake::tokens::Tokens::named(tokens.as_deref())?;
            let allowed = siglake::allowed::named(allow)?;
            let peers_of_the_environment = std::env::var_os(siglake_query::shared::PEER_SECRET_ENV).filter(|named| !named.is_empty()).map(std::path::PathBuf::from);
            let peers = siglake_query::shared::Peers::named(peer_secret.as_deref(), peers_of_the_environment.as_deref())?;
            let silent = silent_told(peers_silent_seconds)?;
            let from_files = counting_from(parts_from_files, common.lookups);
            let asks = match peers_name.as_deref() {
                Some(name) => Some(asks_by_name(peers.as_deref(), name, parts_from_mib, from_files, silent)?),
                None => asks_named(peers.as_deref(), &asks_of, parts_from_mib, from_files, silent)?,
            };
            let held_to = siglake_query::server::limits_taken(held_to.as_deref(), std::env::var_os(siglake::limits::LIMITS_ENV).filter(|named| !named.is_empty()).map(std::path::PathBuf::from))?;
            if !no_program_read {
                let (bytes, took) = siglake_query::program::read();
                eprintln!("read {} MiB of the program in {:.0} ms", bytes >> 20, took.as_secs_f64() * 1e3);
            }
            if !no_random_seed {
                eprintln!("seeded the random generator in {:.0} ms", siglake_query::program::seed_random().as_secs_f64() * 1e3);
            }
            let (engine, threads) = engine(&common, parts_versions_mib.saturating_mul(1 << 20))?;
            let engine = Arc::new(engine);
            match engine.questions_memory_limit() {
                0 => eprintln!("the questions under way may hold any amount of memory together"),
                most => eprintln!("the questions under way may hold {} MiB together", most >> 20),
            }
            match engine.scans_memory() {
                None => eprintln!("their scans may hold any amount of the row groups they read"),
                Some(scans) if scans.high == 0 => eprintln!("their scans may hold {} MiB of the row groups they read, and a row group waits for room", scans.most >> 20),
                Some(scans) => eprintln!("their scans may hold {} MiB of the row groups they read, and a row group waits for room; past {} MiB held by the reader none is started while another is read", scans.most >> 20, scans.high >> 20),
            }
            if let (full @ 1.., _) = engine.memory_full() {
                eprintln!("past {} MiB held by the reader a question that asks for more memory is given up", full >> 20);
            }
            limits.at_once = siglake_query::held::at_once_for(max_questions, threads);
            match limits.at_once {
                None => eprintln!("any number of questions are answered at once"),
                Some(most) => eprintln!("{most} questions are answered at once, and one more is told to come back"),
            }
            let parts_threads = siglake_query::home::threads_for(parts_threads, threads);
            limits.parts_at_once = siglake_query::held::at_once_for(parts_at_once, parts_threads);
            if !no_mcp {
                eprintln!("the Model Context Protocol is answered at /mcp, to whoever a question is answered");
            }
            let at_work = siglake_query::server::Threads::of(threads, spare_threads, unwell_at);
            let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(threads + at_work.spare).thread_stack_size(siglake_query::chains::STACK_BYTES).enable_all().build()?;
            let served = runtime.block_on(async {
                if store_check {
                    let (took, said) = engine.reach_stores().await;
                    eprintln!("asked the store in {:.0} ms", took.as_secs_f64() * 1e3);
                    for said in said {
                        eprintln!("{said}");
                    }
                }
                if follow_ms > 0 {
                    engine.follow(std::time::Duration::from_millis(follow_ms));
                }
                let endpoint = siglake_query::server::Endpoint::held_to(engine.clone(), tokens, ready_unread, limits, held_to);
                if let Some(peers) = peers {
                    let most = limits.parts_at_once.map_or("any number".to_string(), |most| most.to_string());
                    eprintln!("the reader has peers: a part of a question is answered to a reader that shows it has their secret, {most} at once, with {parts_threads} threads beside the {threads} the reader answers its own askers with");
                    endpoint.answers_parts(peers);
                    endpoint.threads_of_parts(parts_threads);
                }
                if let Some(asks) = asks {
                    let asked = match &peers_name {
                        Some(name) => format!("those that {name} answers, looked up every {} s", siglake_query::asking::LOOKED_UP_EVERY.as_secs()),
                        None => asks_of.join(", "),
                    };
                    let counts = match asks.counted_from() {
                        0 => String::new(),
                        from => format!("; of a count that dictionaries alone tell, where it has {from} indexes or more to ask as well"),
                    };
                    eprintln!("the reader asks its peers for parts of a question forecast to read {parts_from_mib} MiB or more{counts}: {asked}");
                    asks.looks_up();
                    engine.asks_parts(asks);
                }
                endpoint.mcp.told(siglake_query::server::mcp::Settings::of(!no_mcp, mcp_max_rows, mcp_max_bytes, limits.time));
                endpoint.allows(allowed);
                endpoint.threads(at_work);
                siglake_query::server::serve(endpoint, listen).await
            });
            if served.is_ok() {
                // Told to end, and the answers under way have been sent:
                // nothing is held that must be put away in order.
                std::process::exit(0);
            }
            served
        }
        Command::Sql { common, repeat, explain, query } => {
            let (engine, threads) = engine(&common, 0)?;
            let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(threads).thread_stack_size(siglake_query::chains::STACK_BYTES).enable_all().build()?;
            // On a thread of the runtime's, which has the stack a question
            // may need, and not on this one, which has the system's.
            runtime.block_on(runtime.spawn(async move {
                if explain {
                    println!("{}", engine.explain(&query).await?);
                    return Ok(());
                }
                for _ in 0..repeat.max(1) {
                    println!("{}", engine.run(&query).await?.to_json()?);
                }
                Ok(())
            }))?
        }
        Command::Probe { location, region, file, pause_ms, streams, reads, bytes } => {
            use object_store::ObjectStoreExt;
            let spec: siglake::sink::SinkSpec = location.parse()?;
            let store = siglake::sink::Store::open(&spec, &region)?.context("give a location to read from")?;
            let threads = std::thread::available_parallelism().map_or(8, |n| n.get());
            let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build()?;
            runtime.block_on(async move {
                use futures::TryStreamExt;
                let objects: Vec<(object_store::path::Path, u64)> = match file.strip_suffix('*') {
                    Some(prefix) => {
                        let (dir, name) = prefix.rsplit_once('/').unwrap_or(("", prefix));
                        let listed: Vec<object_store::ObjectMeta> = store.store.list(Some(&store.key(dir))).try_collect().await?;
                        listed.into_iter().filter(|o| o.location.filename().is_some_and(|f| f.starts_with(name)) && o.size > bytes).map(|o| (o.location, o.size)).collect()
                    }
                    None => {
                        let key = store.key(&file);
                        let size = store.store.head(&key).await?.size;
                        vec![(key, size)]
                    }
                };
                anyhow::ensure!(!objects.is_empty() && objects.iter().all(|(_, size)| *size > bytes), "nothing large enough to read");
                let objects = Arc::new(objects);
                let started = std::time::Instant::now();
                let mut tasks = Vec::new();
                for stream in 0..streams {
                    let (store, objects) = (store.store.clone(), objects.clone());
                    tasks.push(tokio::spawn(async move {
                        let mut times = Vec::with_capacity(reads);
                        for read in 0..reads {
                            let n = stream * reads + read;
                            let (key, size) = &objects[n % objects.len()];
                            let start = (n as u64).wrapping_mul(7_919_993_017) % (size - bytes);
                            let t = std::time::Instant::now();
                            let got = store.get_range(key, start..start + bytes).await?;
                            anyhow::ensure!(got.len() as u64 == bytes, "a short read");
                            times.push(t.elapsed().as_secs_f64() * 1e3);
                            if pause_ms > 0 {
                                tokio::time::sleep(std::time::Duration::from_millis(pause_ms)).await;
                            }
                        }
                        anyhow::Ok(times)
                    }));
                }
                // Each stream's first read opens its connection: kept apart.
                let (mut first, mut later) = (Vec::new(), Vec::new());
                for task in tasks {
                    let times = task.await??;
                    first.extend(times.iter().take(1).copied());
                    later.extend(times.iter().skip(1).copied());
                }
                let seconds = started.elapsed().as_secs_f64();
                let summary = |mut v: Vec<f64>| {
                    v.sort_by(f64::total_cmp);
                    let at = |q: f64| v.get(((v.len() as f64 - 1.0) * q).round() as usize).copied().unwrap_or(0.0);
                    serde_json::json!({"reads": v.len(), "mean_ms": v.iter().sum::<f64>() / v.len().max(1) as f64, "p50_ms": at(0.5), "p90_ms": at(0.9), "p99_ms": at(0.99), "max_ms": at(1.0)})
                };
                println!("{}", serde_json::json!({"objects": objects.len(), "streams": streams, "bytes": bytes, "pause_ms": pause_ms, "seconds": seconds, "first_read": summary(first), "later_reads": summary(later)}));
                Ok(())
            })
        }
    }
}

/// How long a peer may give nothing of a part, from the seconds `serve` was
/// told (`--peers-silent-seconds`): 0 is for as long as the question may
/// take. A peer that works says so twice a second, and what it says may come
/// late: less than a second is refused, by which peers that work would be
/// taken for gone.
fn silent_told(seconds: f64) -> Result<Option<std::time::Duration>> {
    match seconds {
        0.0 => Ok(None),
        seconds if (1.0..=86_400.0).contains(&seconds) => Ok(Some(std::time::Duration::from_secs_f64(seconds))),
        _ => anyhow::bail!("--peers-silent-seconds is 1 or more, up to a day, or 0 for as long as a question may take: {seconds} is neither"),
    }
}

/// How many indexes a count has to ask, where their dictionaries alone tell
/// it, for `serve` to ask its peers for parts of it: what it was told
/// (`--parts-from-files`), and else as many as it asks at once (`--lookups`),
/// since of fewer none waits until another is answered.
fn counting_from(told: Option<usize>, lookups: usize) -> usize {
    told.unwrap_or(lookups.max(1))
}

/// The readers `serve` asks for the parts of its questions, from what it
/// was told: their addresses (`--peers`), the deployment's secret, the
/// mebibytes a question is forecast to read from which it is asked in
/// parts, and the indexes a count has to ask from which it is. None where
/// no address was given. The readers it asks answer a part to a reader that
/// shows it has the secret, and to no other: without it the addresses are no
/// setting, and a reader that asked would be refused each time. A peer may
/// give nothing of a part for as long as `silent`.
fn asks_named(secret: Option<&siglake_query::shared::Peers>, named: &[String], from_mib: u64, from_files: usize, silent: Option<std::time::Duration>) -> Result<Option<std::sync::Arc<siglake_query::asking::Asks>>> {
    match (secret, named.is_empty()) {
        (_, true) => Ok(None),
        (Some(secret), false) => Ok(Some(std::sync::Arc::new(siglake_query::asking::Asks::named(named, secret, from_mib.saturating_mul(1 << 20))?.counting_from(from_files).silent_for(silent)))),
        (None, false) => anyhow::bail!("--peers names readers that answer a part of a question only to one that shows it has the deployment's secret: give --peer-secret as well, or name its file in {}", siglake_query::shared::PEER_SECRET_ENV),
    }
}

/// The readers `serve` asks for the parts of its questions where it was
/// told the name that answers them (`--peers-name`) in place of their
/// addresses: as [`asks_named`], and refused without the secret as that
/// is.
fn asks_by_name(secret: Option<&siglake_query::shared::Peers>, name: &str, from_mib: u64, from_files: usize, silent: Option<std::time::Duration>) -> Result<std::sync::Arc<siglake_query::asking::Asks>> {
    match secret {
        Some(secret) => Ok(std::sync::Arc::new(siglake_query::asking::Asks::by_name(name, secret, from_mib.saturating_mul(1 << 20))?.counting_from(from_files).silent_for(silent))),
        None => anyhow::bail!("--peers-name names readers that answer a part of a question only to one that shows it has the deployment's secret: give --peer-secret as well, or name its file in {}", siglake_query::shared::PEER_SECRET_ENV),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_peer_may_be_silent_for_a_second_or_more_or_as_long_as_a_question_takes() {
        assert_eq!([0.0, 1.0, 3.0].map(|seconds| silent_told(seconds).unwrap()), [None, Some(std::time::Duration::from_secs(1)), Some(std::time::Duration::from_secs(3))]);
        for refused in [0.5, -1.0, f64::NAN, f64::INFINITY] {
            assert!(silent_told(refused).unwrap_err().to_string().contains("--peers-silent-seconds is 1 or more"), "{refused}");
        }
    }

    /// A reader told nothing of its longest value has a fifth of the memory
    /// it may count on for one: more is the question's fault. Told 0 it has
    /// none, and the same question is refused for memory.
    #[test]
    fn a_reader_told_nothing_of_its_longest_value_has_a_fifth_of_its_memory_for_one() {
        let may_count_on = siglake::metrics::memory_bytes();
        // Where that cannot be read there is no most.
        if may_count_on == 0 {
            return;
        }
        // One list of as many bytes as the reader may count on.
        let sql = format!("select array_length(range(0, {})) as n", may_count_on / 8);
        let most = format!("this reader makes none of more than {} (--longest-value-mib)", may_count_on / siglake_query::asked::LONGEST);
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).thread_stack_size(siglake_query::chains::STACK_BYTES).enable_all().build().unwrap();
        for (told, the_questions) in [(None, true), (Some("0"), false)] {
            let table = format!("logs=file://{}", std::env::temp_dir().join("siglake-query-no-table").display());
            let flags = told.map(|mib| ["--longest-value-mib", mib]).into_iter().flatten();
            let Command::Sql { common, .. } = Cli::try_parse_from(["siglake-query", "sql", "--table", table.as_str()].into_iter().chain(flags).chain(["select 1"])).unwrap().command else { panic!("not the command that asks") };
            let (engine, _) = engine(&common, 0).unwrap();
            let sql = sql.clone();
            let refused = runtime.block_on(runtime.spawn(async move { engine.run_within(&sql, siglake_query::Within::default()).await.map(|answer| answer.to_json().unwrap()) })).unwrap();
            match (&refused, the_questions) {
                (Err(siglake_query::Unanswered::Question(why)), true) => assert!(why.to_string().contains(&most), "{why}"),
                (Err(siglake_query::Unanswered::Memory(_)), false) => {}
                _ => panic!("told {told:?}: {refused:?}"),
            }
        }
    }

    #[test]
    fn serve_asks_the_readers_it_is_told_of_and_none_without_the_secret() {
        let told = |flags: &[&str]| match Cli::try_parse_from(["siglake-query", "serve"].iter().chain(flags)).map_err(|err| err.to_string())?.command {
            Command::Serve { common, peers, parts_from_mib, parts_from_files, .. } => Ok::<_, String>((peers, parts_from_mib, counting_from(parts_from_files, common.lookups))),
            _ => Err("not the command that serves".to_string()),
        };
        // Told nothing: it asks nobody, and would ask from a gibibyte, and for a count of dictionaries from
        // as many indexes as it asks at once.
        assert_eq!(told(&[]), Ok((Vec::new(), 1024, 256)));
        // That number is the reader's own lookups at once, whatever they are, or what it is told: 0 is for
        // every count. A reader told to ask none at once asks one, as its scans do.
        for (flags, from_files) in [(&["--lookups", "64"][..], 64), (&["--lookups", "0"], 1), (&["--lookups", "64", "--parts-from-files", "300"], 300), (&["--parts-from-files", "0"], 0)] {
            assert_eq!(told(flags).unwrap().2, from_files, "{flags:?}");
        }
        let (named, from_mib, from_files) = told(&["--peers", "http://10.0.0.2:7280,http://10.0.0.3:7280", "--peers", "http://10.0.0.4:7280", "--parts-from-mib", "0", "--parts-from-files", "300"]).unwrap();
        assert_eq!((named.len(), from_mib, from_files), (3, 0, 300));
        let secret = siglake_query::shared::Peers::of(b"what the readers were all started with").unwrap();
        // With the secret they are the readers it asks; without an address it asks none.
        assert_eq!(asks_named(Some(&secret), &named, from_mib, from_files, None).unwrap().expect("readers to ask").counted_from(), 300);
        assert!(asks_named(Some(&secret), &[], from_mib, from_files, None).unwrap().is_none() && asks_named(None, &[], from_mib, from_files, None).unwrap().is_none());
        // Addresses without the secret are refused, in words that say what is missing; and what is no address, in words that say which.
        let refused = asks_named(None, &named, from_mib, from_files, None).unwrap_err().to_string();
        assert!(refused.contains("--peer-secret") && refused.contains("SIGLAKE_PEER_SECRET_FILE"), "{refused}");
        let refused = asks_named(Some(&secret), &["10.0.0.2:7280".to_string()], from_mib, from_files, None).unwrap_err().to_string();
        assert!(refused.contains("a peer's address") && refused.contains("10.0.0.2:7280"), "{refused}");
        // And more readers than a question has parts for, with this one's own.
        let many: Vec<String> = (0..4096).map(|nth| format!("http://10.0.{}.{}:7280", nth / 256, nth % 256)).collect();
        assert!(asks_named(Some(&secret), &many[..4095], from_mib, from_files, None).unwrap().is_some());
        let refused = asks_named(Some(&secret), &many, from_mib, from_files, None).unwrap_err().to_string();
        assert!(refused.contains("4096 peers are named") && refused.contains("4096 parts at the most"), "{refused}");
    }

    #[test]
    fn serve_asks_the_readers_that_a_name_answers_in_place_of_addresses() {
        let told = |flags: &[&str]| match Cli::try_parse_from(["siglake-query", "serve"].iter().chain(flags)).map_err(|err| err.to_string())?.command {
            Command::Serve { peers, peers_name, .. } => Ok::<_, String>((peers, peers_name)),
            _ => Err("not the command that serves".to_string()),
        };
        let name = "http://siglake-query-peers:7280";
        assert_eq!(told(&[]), Ok((Vec::new(), None)));
        assert_eq!(told(&["--peers-name", name]), Ok((Vec::new(), Some(name.to_string()))));
        // One or the other: a reader is told its peers' addresses or the name that answers them.
        let refused = told(&["--peers-name", name, "--peers", "http://10.0.0.2:7280"]).unwrap_err();
        assert!(refused.contains("--peers-name") && refused.contains("cannot be used with"), "{refused}");
        // With the secret the name's readers are those it asks; without it the name is refused as
        // addresses are, in words that say what is missing.
        let secret = siglake_query::shared::Peers::of(b"what the readers were all started with").unwrap();
        assert_eq!(asks_by_name(Some(&secret), name, 1024, 300, None).unwrap().counted_from(), 300);
        let refused = asks_by_name(None, name, 1024, 256, None).unwrap_err().to_string();
        assert!(refused.contains("--peers-name") && refused.contains("--peer-secret") && refused.contains("SIGLAKE_PEER_SECRET_FILE"), "{refused}");
        // A name is given as http: what is behind it is reached at its addresses, which no
        // certificate is for. And what is no address of a name is refused in words that say so.
        let refused = asks_by_name(Some(&secret), "https://siglake-query-peers:7280", 1024, 256, None).unwrap_err().to_string();
        assert!(refused.contains("http://name:port") && refused.contains("is sealed with what their secret makes"), "{refused}");
        let refused = asks_by_name(Some(&secret), "siglake-query-peers:7280", 1024, 256, None).unwrap_err().to_string();
        assert!(refused.contains("the peers' name") && refused.contains("siglake-query-peers:7280"), "{refused}");
    }

    /// What `serve` was told of the Model Context Protocol: whether not to
    /// answer it, and the most rows and bytes of a call.
    fn told(flags: &[&str]) -> Result<(bool, u64, u64), String> {
        let cli = Cli::try_parse_from(["siglake-query", "serve"].iter().chain(flags)).map_err(|err| err.to_string())?;
        match cli.command {
            Command::Serve { no_mcp, mcp_max_rows, mcp_max_bytes, .. } => Ok((no_mcp, mcp_max_rows, mcp_max_bytes)),
            _ => Err("not the command that serves".to_string()),
        }
    }

    #[test]
    fn serve_is_told_of_the_model_context_protocol_in_three_flags() {
        // Told nothing: answered, and a call given 10,000 rows and 1 MiB of them at the most.
        assert_eq!(told(&[]), Ok((false, 10_000, 1 << 20)));
        let all = told(&["--no-mcp", "--mcp-max-rows", "5", "--mcp-max-bytes", "4096"]);
        assert_eq!(all, Ok((true, 5, 4096)));
        assert_eq!(told(&["--mcp-max-rows", "0"]).map(|told| told.1), Ok(0));
        // A call's bytes are one or more, and its rows a number.
        for (flags, why) in [(["--mcp-max-bytes", "0"], "'0'"), (["--mcp-max-rows", "many"], "'many'")] {
            let refused = told(&flags).unwrap_err();
            assert!(refused.contains(why) && refused.contains(flags[0]), "{flags:?}: {refused}");
        }
        // There is no flag that lists an origin for the protocol alone: `--allow` lists it, for every address.
        let refused = told(&["--mcp-origin", "https://app.example.com"]).unwrap_err();
        assert!(refused.contains("--mcp-origin"), "{refused}");
        // What they come to is what the protocol is answered with.
        let (no_mcp, most_rows, most_bytes) = all.unwrap();
        let settings = siglake_query::server::mcp::Settings::of(!no_mcp, most_rows, most_bytes, Some(std::time::Duration::from_secs(20)));
        assert!(!settings.served);
        assert_eq!((settings.limits.most_rows, settings.limits.most_bytes, settings.limits.most_seconds), (5, 4096, 20));
    }

    #[test]
    fn serve_is_told_what_is_allowed_by_one_flag() {
        use siglake::allowed::Listed;
        let serve = |flags: &[&str]| -> Result<Vec<Listed>, String> {
            let cli = Cli::try_parse_from(["siglake-query", "serve"].iter().chain(flags)).map_err(|err| err.to_string())?;
            match cli.command {
                Command::Serve { allow, .. } => Ok(allow),
                _ => Err("not the command that serves".to_string()),
            }
        };
        // Told nothing: nothing is allowed.
        assert_eq!(serve(&[]), Ok(Vec::new()));
        // An origin, a name, and every name under one; each kept as a request is held to it. What has no scheme is a name, whatever was meant.
        let allow = serve(&["--allow", "https://app.example.com:443/", "--allow", "Reader.Internal", "--allow", ".svc.cluster.local", "--allow", "grafana.example.com"]).unwrap();
        assert_eq!(allow, [Listed::Origin("https://app.example.com".to_string()), Listed::Name("reader.internal".to_string()), Listed::Under(".svc.cluster.local".to_string()), Listed::Name("grafana.example.com".to_string())]);
        // What is neither an origin nor a name is refused where it is written, with why.
        for (written, why) in [("null", "cannot be listed"), ("localhost:3000", "has a port"), ("https://app.example.com/dash", "a path"), ("*.internal", "a star")] {
            let refused = serve(&["--allow", written]).unwrap_err();
            assert!(refused.contains(why) && refused.contains("--allow"), "{written}: {refused}");
        }
        // The help names the environment's list and says that the flag takes its place whole, and that what has no scheme is a name.
        let help = Cli::try_parse_from(["siglake-query", "serve", "--help"]).err().expect("the help, in place of what was told").to_string();
        let help = help.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(help.contains("--allow <ORIGIN|NAME>") && help.contains("SIGLAKE_ALLOW") && help.contains("left out whole where this is given") && help.contains("without a scheme is a name") && !help.contains("--mcp-origin"), "{help}");
    }
}
