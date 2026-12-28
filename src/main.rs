use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::{anyhow, Result};
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};

#[global_allocator]
static GLOBAL: siglake::heap::Counted = siglake::heap::Counted::new();

#[derive(Parser)]
#[command(name = "siglake", version = siglake::version::version(), about = "OTLP in, Parquet and Iceberg out, SQL over them: ingest, compaction and query")]
struct Cli {
    /// Where a merge puts by the sections of an index that it cannot send
    /// to the store yet: a directory on a local disk, made if it is not
    /// there. `none` holds them in memory. Without this, `merge-scratch` in
    /// the log's directory (`--wal-dir`) of `siglake ingest`, and for the
    /// other commands, or a server without a log, a directory in the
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
    /// fewer rows than this (65536), and under 8 MiB stored, that follow
    /// one another it reads and writes again as groups of about 262144
    /// rows, or of 32 MiB stored where that is fewer rows, in the same
    /// order: a table fed slowly is otherwise left in the small groups it
    /// was written in. 0 copies every row group.
    #[arg(long, global = true, value_name = "ROWS")]
    merge_small_group_rows: Option<usize>,
    /// The mebibytes the folds of late rows of this process may have put by
    /// at one time where merges put by what they cannot send yet
    /// (`--scratch-dir`). Late rows wait there with every value written out,
    /// and what a request says once for all of its rows is there once for
    /// each. A fold is given its part of this before it reads a row, a third
    /// of what its rows come to written out so (256 MiB at the least, or all
    /// they come to), and one whose part is not free waits for another to
    /// end: so many are made at once as have their parts in it together. One
    /// that has put by as much as its part writes the files of the day it has
    /// the most of, and goes on. Late rows that come to more than eight times
    /// this with every value written out (64 GiB at the least), and to more
    /// than 64 times what they are stored, are not folded: they stay in the
    /// files they are in, which hold several days, and the log says so. When
    /// not given: a quarter of the disk, or half of the memory this process
    /// may use where that is less, 32768 at the most and 8192 at the least, or
    /// half of a disk under 16 GiB; and an eighth of that memory, 8192 at the
    /// most, where the place is held in memory. The eight times are then 64
    /// GiB.
    #[arg(long, global = true, value_name = "MIB", value_parser = clap::value_parser!(u64).range(1..))]
    merge_fold_room_mib: Option<u64>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    // The roles.
    /// Take OTLP in, as logs, traces and metrics, and write it to tables: the ingest role.
    #[command(alias = "serve", display_order = 1)]
    Ingest(siglake::server::ServeArgs),
    /// Keep tables compacted from a machine of its own: the compaction role.
    #[command(display_order = 2)]
    Compact(siglake::compact::CompactArgs),
    /// Answer SQL over the tables, over HTTP: the query role.
    ///
    /// The reader is a program of its own, `siglake-query`, and this one
    /// becomes it: what follows `query` is given to `siglake-query serve`
    /// as it stands, so `siglake query --help` is the reader's own help.
    /// The reader's program is looked for beside this one and nowhere
    /// else.
    #[command(display_order = 3, disable_help_flag = true)]
    Query {
        /// What the reader is told: `siglake query --help` lists it.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, value_name = "ARGUMENTS")]
        arguments: Vec<OsString>,
    },

    // What asks a reader: the client's commands (`client/`), which are in
    // the program built of that crate alone as well. They are listed after
    // the roles, in the order of `CLIENTS`.
    #[command(flatten)]
    Client(siglake_client::Command),

    // What is done to tables and to the catalog.
    // 1.0.0 named these two `make-workspace` and `make-table`: those names
    // are still taken, and are in no help.
    /// Create a workspace's tables of logs, traces and metrics under that root.
    #[command(display_order = 20, alias = "make-workspace")]
    CreateWorkspace(siglake::server::MakeWorkspaceArgs),
    /// Create a table under the root that servers of several tables write, ahead of any request for it.
    #[command(display_order = 21, alias = "make-table")]
    CreateTable(siglake::server::MakeTableArgs),
    /// Say how long a table keeps its rows, or write down how long it is to.
    #[command(display_order = 22)]
    Retention(siglake::server::RetentionArgs),
    /// What the catalog that SIGLAKE_CATALOG names holds, and tables put into it or taken out.
    #[command(display_order = 23)]
    Catalog(siglake::catalog::CatalogArgs),
    /// Put a table's small data files together into large ones.
    #[command(display_order = 24)]
    Merge(siglake::merge::MergeArgs),
    /// Take old versions of a table, and the files they alone name, out of the store.
    #[command(display_order = 25)]
    Upkeep(siglake::upkeep::UpkeepArgs),
    /// Gather the rows of a table's common terms from the index of every file into one object.
    #[command(display_order = 26)]
    Pack(siglake::pack::PackArgs),
    /// Write the list of a table's files that a reader gets in one request.
    #[command(display_order = 27)]
    FileList(siglake::merge::FileListArgs),

    // The tools that make payloads and measure: there, and not listed.
    /// Convert a slice of the source corpus into a file of OTLP requests.
    #[command(hide = true)]
    Prep(siglake::bench::PrepArgs),
    /// Convert NDJSON log documents into a file of OTLP request payloads.
    #[command(hide = true)]
    PrepNdjson(siglake::ndjson::NdjsonArgs),
    /// Write a file of OTLP trace requests, made up from a seed.
    #[command(hide = true)]
    GenTraces(siglake::spangen::SpanGenArgs),
    /// Write a payload file of generated OTLP metrics requests.
    #[command(hide = true)]
    GenMetrics(siglake::pointgen::PointGenArgs),
    /// Write a payload file's requests again as OTLP's JSON.
    #[command(hide = true)]
    PayloadJson(siglake::payload_json::PayloadJsonArgs),
    /// Rewrite a payload file so that its records' times span many days.
    #[command(hide = true)]
    StretchTime(siglake::stretch::StretchArgs),
    /// Send OTLP log requests to a server.
    #[command(hide = true)]
    Loadgen(siglake::loadgen::LoadgenArgs),
    /// Drive the worker pool from a payload file, with no network.
    #[command(hide = true)]
    Bench(siglake::bench::BenchArgs),
    /// Time the text-index builders alone on decoded files.
    #[command(hide = true)]
    IndexBench(siglake::indexbench::IndexBenchArgs),
    /// Measure how fast this machine can put objects into the store.
    #[command(hide = true)]
    S3Bench(siglake::s3bench::S3BenchArgs),
    /// Many writers committing to one table, and nothing else.
    #[command(hide = true)]
    CommitBench(siglake::commitbench::CommitBenchArgs),
}

/// The client's commands, in the order the help lists them: what asks a
/// reader. The names are the client's own (`siglake_client::Command`), and
/// a test holds this list to them.
const CLIENTS: [&str; 7] = ["sql", "tables", "describe", "explain", "status", "mcp", "profile"];

/// The command line of the client's commands by themselves: what
/// `siglake sql` and the others are read by, as the program built of the
/// client alone reads them. None of this program's own flags is among
/// them, and what is refused is said the client's way.
#[derive(Parser)]
#[command(name = "siglake", version = siglake::version::version(), about = "Ask siglake: logs, traces and metrics, in SQL")]
struct Asks {
    #[command(subcommand)]
    command: siglake_client::Command,
}

/// Whether the first thing this program is told is a command of the
/// client's.
fn asks_a_reader(mut told: impl Iterator<Item = OsString>) -> bool {
    told.next();
    told.next().is_some_and(|first| CLIENTS.iter().any(|name| first == *name))
}

/// A command and the commands under it without what a merge is told in
/// their help.
fn without_merges(command: clap::Command) -> clap::Command {
    let mut command = command.mut_args(|arg| if arg.is_global_set() { arg.hide(true) } else { arg });
    let under: Vec<String> = command.get_subcommands().map(|under| under.get_name().to_string()).collect();
    for name in under {
        command = command.mut_subcommand(name, without_merges);
    }
    command
}

/// The command line. What a merge is told, which every command of this
/// program takes, is left out of the help `siglake help query` prints, and
/// of the help of the client's commands: the reader takes none of it, and
/// a command that asks a reader merges nothing. The client's commands are
/// listed after the roles and before what is done to tables.
fn command() -> clap::Command {
    let mut command = Cli::command();
    for (at, name) in CLIENTS.iter().enumerate() {
        command = command.mut_subcommand(name, |asks| asks.display_order(10 + at));
    }
    command.build();
    for name in std::iter::once("query").chain(CLIENTS) {
        command = command.mut_subcommand(name, without_merges);
    }
    command
}

/// The reader's program, which `siglake query` becomes.
const READER: &str = "siglake-query";

/// What follows `query` where that is the first thing this program is
/// told: the reader's arguments as they stand, its `--help` among them.
fn readers_arguments(mut told: impl Iterator<Item = OsString>) -> Option<Vec<OsString>> {
    told.next()?;
    (told.next()? == "query").then(|| told.collect())
}

/// Where the reader's program is looked for: beside this one, and nowhere
/// else. A program found by a search of PATH could be any release's.
fn readers_program(this: &Path) -> PathBuf {
    this.with_file_name(READER)
}

/// What is said where it is not there.
fn no_reader(looked: &Path) -> String {
    format!("siglake query starts the reader's program, {READER}, which is looked for beside this one and nowhere else: there is none at {}", looked.display())
}

/// What the reader's program is started with: `serve` and what was told
/// after `query`, as it stands. Asked its version and nothing else, it is
/// the program that says it, as `siglake-query --version`: `serve` has no
/// version of its own to say.
fn readers_command(arguments: Vec<OsString>) -> Vec<OsString> {
    if matches!(arguments.as_slice(), [only] if only == "--version" || only == "-V") {
        return arguments;
    }
    std::iter::once(OsString::from("serve")).chain(arguments).collect()
}

/// Become the reader: `siglake-query serve` with these arguments, in place
/// of this process, so that what started `siglake query` has the reader
/// itself to signal and to wait for. Comes back only where that could not
/// be done, with why.
fn become_reader(arguments: Vec<OsString>) -> anyhow::Error {
    use std::os::unix::process::CommandExt;
    let this = match std::env::current_exe() {
        Ok(this) => this,
        Err(err) => return anyhow!("siglake query starts the reader's program, {READER}, from beside this one, and where this one is could not be told: {err}"),
    };
    let program = readers_program(&this);
    if !program.is_file() {
        return anyhow::Error::msg(no_reader(&program));
    }
    let err = std::process::Command::new(&program).args(readers_command(arguments)).exec();
    anyhow!("the reader's program at {} could not be started: {err}", program.display())
}

/// What is said of an error this program ends on, and its exit code: as a
/// `main` that returns the error says it.
fn ended(err: anyhow::Error) -> ExitCode {
    eprintln!("Error: {err:?}");
    ExitCode::FAILURE
}

fn main() -> ExitCode {
    // `siglake query`, before anything else: what this program does as it
    // starts is for its own commands, and the reader does its own (it
    // checks the processor, and makes room in its table of open files
    // unless it is told not to, which room made here would undo: the table
    // is kept by the program this one becomes).
    if let Some(arguments) = readers_arguments(std::env::args_os()) {
        return ended(become_reader(arguments));
    }
    // Before anything else of this program's own: see the module. What
    // follows is built for the processor it looks for, the client's
    // commands with the rest.
    siglake::processor::check();
    // A command of the client's, before anything a server needs as it
    // starts: it asks a reader somewhere and does none of a server's work,
    // so the heap is not counted for it and no room is made for
    // descriptors. It ends with the client's own exit codes, and a command
    // line it refuses is said the client's way: as words for a person, as
    // one line of JSON for a program.
    if asks_a_reader(std::env::args_os()) {
        return match Asks::try_parse() {
            Ok(asks) => siglake_client::run(asks.command),
            Err(refused) => siglake_client::refuse(refused),
        };
    }
    served().unwrap_or_else(ended)
}

/// Where this process's merges put by what they cannot send yet, if that
/// is said here ([`siglake::merge::set_scratch`]): where `--scratch-dir`
/// says, or for a server with a log on the disk of its log. The system's
/// place for temporary files is held in memory on many, and what a
/// server's merges put by there ended it in a small container.
fn scratch_told(cli: &Cli) -> Option<Option<std::path::PathBuf>> {
    match (&cli.scratch_dir, &cli.command) {
        (Some(dir), _) => Some((dir.as_os_str() != "none").then(|| dir.clone())),
        (None, Command::Ingest(args)) => args.wal().map(|dir| Some(dir.join(siglake::merge::SCRATCH_IN_LOG))),
        (None, _) => None,
    }
}

/// Every other command: this program's own.
fn served() -> Result<ExitCode> {
    siglake::heap::count_if_asked();
    // Before any thread: see the module.
    if let Err(err) = siglake::descriptors::make_room() {
        eprintln!("no room was made for file descriptors ahead of need: {err}");
    }
    let cli = Cli::from_arg_matches(&command().get_matches()).unwrap_or_else(|err| err.exit());
    if let Some(dir) = scratch_told(&cli) {
        siglake::merge::set_scratch(dir);
    }
    siglake::merge::set_held(cli.merge_read_ahead_mib.map(|mib| mib << 20), cli.merge_uploads);
    if let Some(rows) = cli.merge_small_group_rows {
        siglake::merge::set_small_group_rows(rows);
    }
    if let Some(mib) = cli.merge_fold_room_mib {
        siglake::fold::set_room(mib << 20);
    }
    match cli.command {
        // Told something of this program's own before a command of the client's: it is run all the same,
        // and what a merge was told is nothing to it.
        Command::Client(asks) => return Ok(siglake_client::run(asks)),
        Command::Ingest(args) => siglake::server::run_serve(args),
        Command::Compact(args) => siglake::compact::run_compact(args),
        // Told something of this program's own before `query`: the reader is given the rest all the same,
        // in a process that has made this program's room for descriptors by then.
        Command::Query { arguments } => Err(become_reader(arguments)),
        Command::CreateWorkspace(args) => siglake::server::run_make_workspace(args),
        Command::CreateTable(args) => siglake::server::run_make_table(args),
        Command::Retention(args) => siglake::server::run_retention(args),
        Command::Catalog(args) => siglake::catalog::run_catalog(args),
        Command::Merge(args) => siglake::merge::run_merge(args),
        Command::Upkeep(args) => siglake::upkeep::run_upkeep(args),
        Command::Pack(args) => siglake::pack::run_pack(args),
        Command::FileList(args) => siglake::merge::run_file_list(args),
        Command::Prep(args) => siglake::bench::run_prep(args),
        Command::PrepNdjson(args) => siglake::ndjson::run_prep_ndjson(args),
        Command::GenTraces(args) => siglake::spangen::run_span_gen(args),
        Command::GenMetrics(args) => siglake::pointgen::run_point_gen(args),
        Command::PayloadJson(args) => siglake::payload_json::run_payload_json(args),
        Command::StretchTime(args) => siglake::stretch::run_stretch(args),
        Command::Loadgen(args) => siglake::loadgen::run_loadgen(args),
        Command::Bench(args) => siglake::bench::run_bench(args),
        Command::IndexBench(args) => siglake::indexbench::run_index_bench(args),
        Command::S3Bench(args) => siglake::s3bench::run_s3_bench(args),
        Command::CommitBench(args) => siglake::commitbench::run_commit_bench(args),
    }
    .map(|()| ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn told(words: &[&str]) -> Result<Cli, clap::Error> {
        let matches = command().try_get_matches_from(std::iter::once("siglake").chain(words.iter().copied()))?;
        Cli::from_arg_matches(&matches)
    }

    /// The help of one command, as `siglake help <command>` prints it.
    fn help_of(name: &str) -> String {
        command().find_subcommand_mut(name).unwrap().render_long_help().to_string()
    }

    /// What the reader is given of a command line whose first word is the program's name.
    fn given(words: &[&str]) -> Option<Vec<OsString>> {
        readers_arguments(words.iter().map(OsString::from))
    }

    #[test]
    fn the_command_line_is_sound() {
        Cli::command().debug_assert();
        command().debug_assert();
    }

    #[test]
    fn each_role_is_a_command() {
        assert!(matches!(told(&["ingest", "--sink", "file:///tmp/t"]).map(|cli| cli.command), Ok(Command::Ingest(_))));
        assert!(matches!(told(&["compact", "--table", "file:///tmp/t"]).map(|cli| cli.command), Ok(Command::Compact(_))));
        assert!(matches!(told(&["query", "--table", "logs=file:///tmp/t"]).map(|cli| cli.command), Ok(Command::Query { .. })));
        // What a merge may hold is told before the command or after it.
        assert!(told(&["--merge-uploads", "2", "compact", "--table", "file:///tmp/t"]).is_ok());
        assert!(told(&["compact", "--table", "file:///tmp/t", "--merge-uploads", "2"]).is_ok());
        assert!(told(&["read"]).is_err());
    }

    #[test]
    fn ingest_is_still_answered_to_as_serve() {
        // The name 1.0.0 had for it, kept for a release and not listed.
        assert!(matches!(told(&["serve", "--sink", "file:///tmp/t"]).map(|cli| cli.command), Ok(Command::Ingest(_))));
        // A server with a log puts by on its disk unless told otherwise; the
        // other commands, and a server without a log, where they did.
        let scratch = |words: &[&str]| scratch_told(&told(words).unwrap());
        let log = ["ingest", "--sink", "file:///tmp/t", "--wal-dir", "/data/wal"];
        assert_eq!(scratch(&log), Some(Some(std::path::PathBuf::from("/data/wal/merge-scratch"))));
        assert_eq!(scratch(&[&log[..], &["--scratch-dir", "/data/s"]].concat()), Some(Some(std::path::PathBuf::from("/data/s"))));
        assert_eq!(scratch(&[&log[..], &["--scratch-dir", "none"]].concat()), Some(None));
        assert_eq!(scratch(&[&log[..], &["--no-wal"]].concat()), None);
        assert_eq!(scratch(&["merge", "--table", "file:///tmp/t"]), None);
        let help = command().render_help().to_string();
        assert!(!help.lines().any(|line| line.trim_start().starts_with("serve")), "{help}");
    }

    #[test]
    fn a_table_and_a_workspace_are_created_and_the_names_of_1_0_0_are_still_taken() {
        let help = command().render_help().to_string();
        for (now, before, named) in [("create-table", "make-table", "acme.logs"), ("create-workspace", "make-workspace", "acme")] {
            for word in [now, before] {
                let cli = told(&[word, named, "--tables-root", "file:///tmp/t"]).unwrap_or_else(|why| panic!("{word}: {why}"));
                match (now, cli.command) {
                    ("create-table", Command::CreateTable(_)) | ("create-workspace", Command::CreateWorkspace(_)) => {}
                    _ => panic!("{word} was read as another command"),
                }
            }
            // The name of 1.0.0 is in no help, and the command's own help is under its name of now.
            assert!(help.contains(now) && !help.contains(before), "{help}");
            assert!(help_of(now).contains("--tables-root") && !help_of(now).contains(before), "{now}");
        }
    }

    #[test]
    fn help_lists_the_roles_first_and_no_tool() {
        let help = command().render_help().to_string();
        let listed: Vec<&str> = help
            .lines()
            .skip_while(|line| !line.starts_with("Commands:"))
            .skip(1)
            .take_while(|line| line.starts_with("  "))
            .filter_map(|line| line.split_whitespace().next())
            .collect();
        assert_eq!(
            listed,
            ["ingest", "compact", "query", "sql", "tables", "describe", "explain", "status", "mcp", "profile", "create-workspace", "create-table", "retention", "catalog", "merge", "upkeep", "pack", "file-list", "help"],
            "{help}"
        );
        // The tools that make payloads and measure are there, and not listed.
        for tool in ["prep", "gen-traces", "gen-metrics", "prep-ndjson", "bench", "index-bench", "loadgen", "stretch-time", "payload-json", "s3-bench", "commit-bench"] {
            assert!(command().find_subcommand(tool).is_some_and(|command| command.is_hide_set()), "{tool}");
        }
    }

    #[test]
    fn query_gives_the_reader_what_follows_it_as_it_stands() {
        // As it is started: `query` first, and all after it the reader's, its help and what this program would take for its own.
        let all = ["siglake", "query", "--table", "logs=s3://bucket/logs", "--listen", "0.0.0.0:7280", "--scratch-dir", "/tmp/s", "--help", "-h", "--version", "--no-such-thing"];
        assert_eq!(given(&all), Some(all[2..].iter().map(OsString::from).collect()));
        assert_eq!(given(&["siglake", "query"]), Some(vec![]));
        // Not another command's word of that name, nor a program told nothing.
        assert_eq!(given(&["siglake", "ingest", "query"]), None);
        assert_eq!(given(&["siglake", "--merge-uploads", "2", "query"]), None);
        assert_eq!(given(&["siglake"]), None);
        assert_eq!(given(&[]), None);
        // Told something of its own first, this program gives the reader the rest all the same.
        let Command::Query { arguments } = told(&["--merge-uploads", "2", "query", "--listen", "0.0.0.0:7280", "--help", "--no-such-thing"]).unwrap().command else { panic!("not the reader") };
        assert_eq!(arguments, ["--listen", "0.0.0.0:7280", "--help", "--no-such-thing"].map(OsString::from));
        let Command::Query { arguments } = told(&["--merge-uploads", "2", "query"]).unwrap().command else { panic!("not the reader") };
        assert!(arguments.is_empty());
    }

    #[test]
    fn the_readers_program_is_looked_for_beside_this_one() {
        assert_eq!(readers_program(Path::new("/usr/local/bin/siglake")), Path::new("/usr/local/bin/siglake-query"));
        assert_eq!(readers_program(Path::new("/data/target/release/siglake")), Path::new("/data/target/release/siglake-query"));
        // Where it is not there, what is said names where it was looked for.
        let said = no_reader(Path::new("/opt/siglake/siglake-query"));
        assert!(said.ends_with("there is none at /opt/siglake/siglake-query") && said.contains("beside this one and nowhere else"), "{said}");
    }

    #[test]
    fn what_a_merge_is_told_is_not_in_querys_help() {
        let flags = ["--scratch-dir", "--merge-read-ahead-mib", "--merge-uploads", "--merge-small-group-rows"];
        let (ingest, compact, query) = (help_of("ingest"), help_of("compact"), help_of("query"));
        for flag in flags {
            assert!(ingest.contains(flag) && compact.contains(flag), "{flag}");
            assert!(!query.contains(flag), "{flag} in {query}");
        }
        // It says whose help to ask for instead, and what it starts.
        assert!(query.contains("siglake query --help") && query.contains("siglake-query serve"), "{query}");
    }

    #[test]
    fn asked_its_version_alone_the_readers_program_says_it() {
        let asked = |words: &[&str]| readers_command(words.iter().map(OsString::from).collect());
        // `serve` has no version to say: the program has.
        assert_eq!(asked(&["--version"]), ["--version"].map(OsString::from));
        assert_eq!(asked(&["-V"]), ["-V"].map(OsString::from));
        // Anything else is the reader's to run on, as it stands.
        assert_eq!(asked(&[]), ["serve"].map(OsString::from));
        assert_eq!(asked(&["--help"]), ["serve", "--help"].map(OsString::from));
        assert_eq!(asked(&["--table", "logs=s3://bucket/logs"]), ["serve", "--table", "logs=s3://bucket/logs"].map(OsString::from));
        assert_eq!(asked(&["--version", "--listen", "0.0.0.0:7280"]), ["serve", "--version", "--listen", "0.0.0.0:7280"].map(OsString::from));
        // And it is what follows `query` that is so read, where `query` is the first thing told.
        assert_eq!(given(&["siglake", "query", "--version"]).map(readers_command), Some(vec![OsString::from("--version")]));
    }

    #[test]
    fn the_clients_commands_are_this_programs_too() {
        // The names kept here are the client's own, in its order.
        let clients = <siglake_client::Command as Subcommand>::augment_subcommands(clap::Command::new("siglake"));
        let theirs: Vec<&str> = clients.get_subcommands().map(|command| command.get_name()).collect();
        assert_eq!(theirs, CLIENTS);
        Asks::command().debug_assert();
        // Told first, such a command is read as the client alone reads it, before this program does anything of its own.
        let first = |words: &[&str]| asks_a_reader(words.iter().map(OsString::from));
        for name in CLIENTS {
            assert!(first(&["siglake", name]), "{name}");
        }
        assert!(first(&["siglake", "sql", "select 1", "--format", "json"]));
        assert!(!first(&["siglake", "ingest", "sql"]) && !first(&["siglake", "query", "sql"]) && !first(&["siglake", "help", "sql"]));
        assert!(!first(&["siglake", "--merge-uploads", "2", "sql"]) && !first(&["siglake"]) && !first(&[]));
        let asked = |words: &[&str]| Asks::try_parse_from(std::iter::once("siglake").chain(words.iter().copied()));
        assert!(matches!(asked(&["sql", "select 1"]).map(|asks| asks.command), Ok(siglake_client::Command::Sql(_))));
        assert!(matches!(asked(&["profile", "list"]).map(|asks| asks.command), Ok(siglake_client::Command::Profile(_))));
        // What a merge is told is no flag of theirs, and a server's command is none of theirs.
        assert!(asked(&["sql", "select 1", "--merge-uploads", "2"]).is_err());
        assert!(asked(&["ingest", "--sink", "file:///tmp/t"]).is_err());
        // Told something of this program's own first, it is the same command all the same.
        assert!(matches!(told(&["--merge-uploads", "2", "sql", "select 1"]).map(|cli| cli.command), Ok(Command::Client(siglake_client::Command::Sql(_)))));
        assert!(matches!(told(&["status"]).map(|cli| cli.command), Ok(Command::Client(siglake_client::Command::Status(_)))));
    }

    #[test]
    fn what_a_merge_is_told_is_in_no_help_of_the_clients_and_the_clients_flags_in_no_other() {
        let merges = ["--scratch-dir", "--merge-read-ahead-mib", "--merge-uploads", "--merge-small-group-rows"];
        for name in CLIENTS {
            let help = help_of(name);
            for flag in merges {
                assert!(!help.contains(flag), "{flag} in the help of {name}: {help}");
            }
        }
        // Nor in the help of a command under one of them.
        let mut whole = command();
        let set = whole.find_subcommand_mut("profile").unwrap().find_subcommand_mut("set").unwrap().render_long_help().to_string();
        for flag in merges {
            assert!(!set.contains(flag), "{flag} in the help of profile set: {set}");
        }
        // The client's own help of the same command says the same flags of its own.
        let mut alone = Asks::command();
        alone.build();
        let theirs = alone.find_subcommand_mut("sql").unwrap().render_long_help().to_string();
        for flag in ["--endpoint", "--token-stdin", "--format", "--max-rows", "--errors"] {
            assert!(theirs.contains(flag) && help_of("sql").contains(flag), "{flag}");
        }
        // And what the client is told is told to no server.
        for server in ["ingest", "compact", "merge", "upkeep", "catalog"] {
            let help = help_of(server);
            for flag in ["--token-stdin", "--max-rows", "--errors"] {
                assert!(!help.contains(flag), "{flag} in the help of {server}");
            }
        }
    }
}
