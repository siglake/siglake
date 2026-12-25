//! The commands: what is asked of a reader from a command line.
//!
//! An answer goes to standard output and nothing else does. Failures and
//! notices go to standard error, as words for a person or as one line of
//! JSON each for a program.

use std::io::{IsTerminal, Read};
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Args, Subcommand, ValueEnum};

use crate::ask::{self, Asked, Form, Rows};
use crate::config::{self, parse_time, Connection, Environment, Profile, Profiles};
use crate::failure::{report, Errors, Failure, Kind, Saying};
use crate::http::{Client, Target, DEFAULT_WAIT};
use crate::mcp::McpArgs;
use crate::out::Sink;
use crate::stops::Stops;
use crate::render::{cell_of, counted, json_plain, plain, Expanded, Table};

/// The rows of an answer whose most nobody said.
pub const DEFAULT_ROWS: u64 = 1000;
/// How long past a question's own time the client waits to be told.
const GRACE: Duration = Duration::from_secs(5);

/// What the client does. The one program takes these in beside its servers.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Ask a question in SQL
    #[command(after_help = "Examples:\n  siglake sql \"select service_name, count(*) from acme.logs group by 1 order by 2 desc\"\n  siglake sql -f question.sql --format parquet -o answer.parquet\n  siglake sql 'select count(*) from acme.logs where service_name = $1' --value cart\n  echo \"select count(*) from acme.traces\" | siglake sql --format json\n\nThe answer goes to standard output and nothing else does. An answer cut at its most rows\nsays so on standard error, and a failure says its kind there and in the exit code.")]
    Sql(SqlArgs),
    /// The tables a question may name
    Tables(TablesArgs),
    /// A table's columns and their types
    Describe(DescribeArgs),
    /// A question's plan, without reading a row
    Explain(ExplainArgs),
    /// Whether the reader is there, is ready, and takes the token
    Status(StatusArgs),
    /// An MCP server on standard input and output, for an agent's host to start
    #[command(after_help = "Five tools that only read: list_tables, describe_table, find_attributes, query_sql, explain_query;\nand a guide to the tables and the SQL as the resource siglake://query-guide. The token is SIGLAKE_TOKEN's,\na --token-file's or a profile's. docs/mcp.md says how a host is told of it.")]
    Mcp(McpArgs),
    /// The addresses and tokens kept for later
    #[command(subcommand)]
    Profile(ProfileCommand),
}

/// The forms of an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Format {
    /// Columns in line, for a person
    Table,
    /// RFC 4180, the first line the columns' names
    Csv,
    /// One JSON object, which the reader sends whole
    Json,
    /// Lines of JSON, as the reader writes them
    Ndjson,
    /// An Arrow IPC stream
    Arrow,
    /// A Parquet file
    Parquet,
}

impl Format {
    fn form(self) -> Option<Form> {
        match self {
            Format::Table => None,
            Format::Csv => Some(Form::Csv),
            Format::Json => Some(Form::Json),
            Format::Ndjson => Some(Form::Ndjson),
            Format::Arrow => Some(Form::Arrow),
            Format::Parquet => Some(Form::Parquet),
        }
    }

    /// The form a file's name says.
    fn of_name(path: &Path) -> Option<Format> {
        match path.extension()?.to_str()?.to_ascii_lowercase().as_str() {
            "csv" => Some(Format::Csv),
            "json" => Some(Format::Json),
            "ndjson" | "jsonl" => Some(Format::Ndjson),
            "arrow" | "arrows" => Some(Format::Arrow),
            "parquet" => Some(Format::Parquet),
            "txt" => Some(Format::Table),
            _ => None,
        }
    }
}

/// The most rows of an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Most {
    All,
    Rows(u64),
}

/// How long a command waits for the reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wait {
    For(Duration),
    NoEnd,
}

fn parse_wait(text: &str) -> Result<Wait, String> {
    match text.trim() {
        "none" => Ok(Wait::NoEnd),
        time => parse_time(time).map(Wait::For).map_err(|wrong| format!("{wrong}, or none to wait without end")),
    }
}

impl Wait {
    fn time(self) -> Option<Duration> {
        match self {
            Wait::For(time) => Some(time),
            Wait::NoEnd => None,
        }
    }
}

/// The times of a question, from what was said of its time: what the reader
/// is sent as the question's own, how long the client waits for the whole
/// answer, and how long for the answer to begin and for each part of it.
fn times(said: Option<Wait>) -> (Option<Duration>, Option<Duration>, Option<Duration>) {
    match said {
        // The reader's own most applies, and the client waits as long as
        // that is unless the reader's operator said otherwise.
        None => (None, None, Some(DEFAULT_WAIT)),
        Some(Wait::For(time)) => (Some(time), Some(time + GRACE), Some(time + GRACE)),
        Some(Wait::NoEnd) => (None, None, None),
    }
}

/// A wait of the client's own that ran out, with what to do about it where
/// no time was said.
fn late(failure: Failure, said: Option<Wait>) -> Failure {
    if failure.kind == Kind::Time && failure.status.is_none() && failure.hint.is_none() && said.is_none() {
        return failure.hint(format!("unless told, the client waits {DEFAULT_WAIT:?} for a reply to begin and for each part of it, which is as long as a reader lets a question run unless its operator said otherwise: --timeout <time> gives the question that long, --timeout none waits without end"));
    }
    failure
}

fn parse_most(text: &str) -> Result<Most, String> {
    match text.trim() {
        "all" => Ok(Most::All),
        number => number.replace([',', '_'], "").parse().map(Most::Rows).map_err(|_| format!("{text:?} is neither a number of rows nor all")),
    }
}

/// How an answer is taken, for the commands that have rows for an answer.
#[derive(Debug, Clone, Args)]
pub struct AnswerArgs {
    /// The answer's form. Unless said: a table on a terminal, CSV anywhere
    /// else, and with --output what the file's name says
    #[arg(long, value_enum, value_name = "FORM", help_heading = "The answer")]
    pub format: Option<Format>,
    /// Write the answer to a file in place of standard output. The file is
    /// there only if the answer is whole. What is no file (/dev/stdout, a
    /// pipe) is written to as it is
    #[arg(short, long, value_name = "FILE", help_heading = "The answer")]
    pub output: Option<PathBuf>,
    /// The most rows of the answer, or all. Unless said: 1000, and all with
    /// --output. An answer that was cut says so on standard error
    #[arg(long, value_name = "N|all", value_parser = parse_most, help_heading = "The answer")]
    pub max_rows: Option<Most>,
    /// Give the question up after this long: 30s, 500ms, 2m. Unless said
    /// the reader's own most applies, and the client waits 305s for the
    /// answer to begin and for each part of it; none waits without end
    #[arg(long, value_name = "TIME|none", value_parser = parse_wait, help_heading = "The answer")]
    pub timeout: Option<Wait>,
    /// Times to ask again when the reader says to: it is busy, or its
    /// catalog or its store is away
    #[arg(long, value_name = "N", default_value_t = 2, help_heading = "The answer")]
    pub retry: u32,
    /// A table with a line for each column of each row. Done unasked when a
    /// table is wider than the terminal
    #[arg(short = 'x', long, help_heading = "The answer")]
    pub expanded: bool,
    /// The widest a table's cell is shown, in characters, 0 for no most.
    /// Unless said: 64 in a table of columns
    #[arg(long, value_name = "N", help_heading = "The answer")]
    pub max_cell_width: Option<usize>,
    /// Say on standard error how many rows there were and what answering took
    #[arg(long, help_heading = "The answer")]
    pub stats: bool,
    /// Say nothing on standard error but failures
    #[arg(short, long, help_heading = "The answer")]
    pub quiet: bool,
}

/// The values a question names as `$1`, `$2`, which are sent beside its SQL.
#[derive(Debug, Clone, Default, Args)]
pub struct ValuesArgs {
    /// A value that the question names as $1, and with each one more $2, $3:
    /// a text, sent beside the SQL and never read as SQL. Write the question
    /// in single quotes, or the shell reads $1 as its own
    #[arg(long, value_name = "TEXT", allow_hyphen_values = true, help_heading = "The question's values")]
    pub value: Vec<String>,
    /// All of them as one list in JSON, where some are numbers, true, false
    /// or null: '["cart", 20]'
    #[arg(long, value_name = "JSON", value_parser = parse_values, conflicts_with = "value", help_heading = "The question's values")]
    pub values: Option<Values>,
}

/// A list of values as it was given.
#[derive(Debug, Clone, PartialEq)]
pub struct Values(Vec<serde_json::Value>);

fn parse_values(text: &str) -> Result<Values, String> {
    match serde_json::from_str(text) {
        Ok(serde_json::Value::Array(values)) => Ok(Values(values)),
        Ok(_) => Err("it is no list: write [\"cart\", 20]".into()),
        Err(err) => Err(format!("it is not JSON ({err}): write [\"cart\", 20]")),
    }
}

impl ValuesArgs {
    fn sent(self) -> Vec<serde_json::Value> {
        match self.values {
            Some(Values(values)) => values,
            None => self.value.into_iter().map(serde_json::Value::String).collect(),
        }
    }
}

#[derive(Debug, Args)]
pub struct SqlArgs {
    /// The question: one SQL statement. Without it, and without --file, it
    /// is read from standard input
    pub question: Option<String>,
    /// Read the question from a file
    #[arg(short = 'f', long, value_name = "FILE", conflicts_with = "question")]
    pub file: Option<PathBuf>,
    #[command(flatten)]
    pub values: ValuesArgs,
    #[command(flatten)]
    pub answer: AnswerArgs,
    #[command(flatten)]
    pub connection: Connection,
    #[command(flatten)]
    pub say: Saying,
}

#[derive(Debug, Args)]
pub struct TablesArgs {
    /// The reader's own list, as JSON, in place of a name a line
    #[arg(long)]
    pub json: bool,
    /// How long to wait for the reader's reply to begin, and for each part
    /// of it; none waits without end
    #[arg(long, value_name = "TIME|none", default_value = "30s", value_parser = parse_wait)]
    pub timeout: Wait,
    /// Times to ask again when the reader says to
    #[arg(long, value_name = "N", default_value_t = 2)]
    pub retry: u32,
    #[command(flatten)]
    pub connection: Connection,
    #[command(flatten)]
    pub say: Saying,
}

#[derive(Debug, Args)]
pub struct DescribeArgs {
    /// The table, as `siglake tables` names it: workspace.table
    pub table: String,
    #[command(flatten)]
    pub answer: AnswerArgs,
    #[command(flatten)]
    pub connection: Connection,
    #[command(flatten)]
    pub say: Saying,
}

#[derive(Debug, Args)]
pub struct ExplainArgs {
    /// The question: one SQL statement. Without it, and without --file, it
    /// is read from standard input
    pub question: Option<String>,
    /// Read the question from a file
    #[arg(short = 'f', long, value_name = "FILE", conflicts_with = "question")]
    pub file: Option<PathBuf>,
    #[command(flatten)]
    pub values: ValuesArgs,
    /// Give the plan up after this long: 30s, 500ms, 2m. Unless said the
    /// client waits 305s for it; none waits without end
    #[arg(long, value_name = "TIME|none", value_parser = parse_wait)]
    pub timeout: Option<Wait>,
    /// Times to ask again when the reader says to
    #[arg(long, value_name = "N", default_value_t = 2)]
    pub retry: u32,
    #[command(flatten)]
    pub connection: Connection,
    #[command(flatten)]
    pub say: Saying,
}

#[derive(Debug, Args)]
pub struct StatusArgs {
    /// As one JSON object
    #[arg(long)]
    pub json: bool,
    /// How long to wait for each of the reader's replies; none waits
    /// without end
    #[arg(long, value_name = "TIME|none", default_value = "10s", value_parser = parse_wait)]
    pub timeout: Wait,
    #[command(flatten)]
    pub connection: Connection,
    #[command(flatten)]
    pub say: Saying,
}

#[derive(Debug, Subcommand)]
pub enum ProfileCommand {
    /// Keep an address under a name, and a token for it; or change what is kept
    Set {
        /// The profile's name
        name: String,
        /// The reader's address. Needed for a new profile
        #[arg(long, value_name = "URL")]
        endpoint: Option<String>,
        /// Read the token from standard input and keep it in the profiles file
        #[arg(long, conflicts_with_all = ["token_file", "no_token"])]
        token_stdin: bool,
        /// Keep the path of a file that holds the token, read anew each time
        #[arg(long, value_name = "FILE", conflicts_with = "no_token")]
        token_file: Option<PathBuf>,
        /// Take the profile's token away
        #[arg(long)]
        no_token: bool,
        /// Certificates to trust for this address in place of the system's, as a PEM file
        #[arg(long, value_name = "FILE", conflicts_with = "no_ca_file")]
        ca_file: Option<PathBuf>,
        /// Go back to the system's certificates
        #[arg(long)]
        no_ca_file: bool,
        #[command(flatten)]
        say: Saying,
    },
    /// The profiles kept, and which is in use. A token is never shown
    List {
        /// As one JSON object
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        say: Saying,
    },
    /// Use a profile from now on
    Use {
        name: String,
        #[command(flatten)]
        say: Saying,
    },
    /// Take a profile away, its token with it
    Remove {
        name: String,
        #[command(flatten)]
        say: Saying,
    },
}

impl Command {
    fn errors(&self) -> Errors {
        match self {
            Command::Sql(args) => args.say.errors,
            Command::Tables(args) => args.say.errors,
            Command::Describe(args) => args.say.errors,
            Command::Explain(args) => args.say.errors,
            Command::Status(args) => args.say.errors,
            Command::Mcp(args) => args.say.errors,
            Command::Profile(ProfileCommand::Set { say, .. } | ProfileCommand::List { say, .. } | ProfileCommand::Use { say, .. } | ProfileCommand::Remove { say, .. }) => say.errors,
        }
    }
}

/// Say what the command line's own parser refused, and give the exit code:
/// 2, the code of the kind `usage`. Help and the version are not refusals.
///
/// The parser's words are for a person. Where failures are said as JSON
/// (`--errors json`, `SIGLAKE_ERRORS=json`, or standard error not a
/// terminal) the refusal is one line of JSON as every other failure is.
pub fn refuse(refused: clap::Error) -> std::process::ExitCode {
    use clap::error::ErrorKind;
    if matches!(refused.kind(), ErrorKind::DisplayHelp | ErrorKind::DisplayVersion | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand) {
        let _ = refused.print();
        return std::process::ExitCode::from(if refused.use_stderr() { Kind::Usage.code() } else { 0 });
    }
    let said: Vec<String> = std::env::args().collect();
    let how = said.iter().position(|argument| argument == "--errors").and_then(|at| said.get(at + 1).cloned()).or_else(|| said.iter().find_map(|argument| argument.strip_prefix("--errors=").map(str::to_string))).or_else(|| std::env::var("SIGLAKE_ERRORS").ok());
    let errors = match how.as_deref() {
        Some("json") => Errors::Json,
        Some("text") => Errors::Text,
        _ => Errors::Auto,
    };
    if !errors.json() {
        let _ = refused.print();
        return std::process::ExitCode::from(Kind::Usage.code());
    }
    let words = refused.render().to_string();
    let mut lines = words.lines().map(str::trim).filter(|line| !line.is_empty());
    let first = lines.next().unwrap_or("the command line was refused");
    let usage = lines.find(|line| line.starts_with("Usage:")).map(str::to_string);
    let mut failure = Failure::usage(first.strip_prefix("error: ").unwrap_or(first));
    failure.hint = Some(match usage {
        Some(usage) => format!("{usage} (--help says more)"),
        None => "--help says more".to_string(),
    });
    std::process::ExitCode::from(report(&failure, Errors::Json))
}

/// Run a command to its end and give the process's exit code: 0, or the
/// failure's own (`failure::Kind::code`).
pub fn run(command: Command) -> std::process::ExitCode {
    let errors = command.errors();
    let ended = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
        Ok(runtime) => runtime.block_on(dispatch(command)),
        Err(err) => Err(Failure::new(Kind::Failed, format!("could not start: {err}"))),
    };
    match ended {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(failure) => std::process::ExitCode::from(report(&failure, errors)),
    }
}

async fn dispatch(command: Command) -> Result<(), Failure> {
    match command {
        Command::Sql(args) => sql(args).await,
        Command::Tables(args) => tables(args).await,
        Command::Describe(args) => describe(args).await,
        Command::Explain(args) => explain(args).await,
        Command::Status(args) => status(args).await,
        Command::Mcp(args) => crate::mcp::serve(args).await,
        Command::Profile(command) => profile(command),
    }
}

/// The client for a command's connection arguments.
///
/// A token that goes over plain `http` to another machine is said so, once
/// for a command: it is sent, as many readers inside a cluster are asked
/// that way, and whoever sends it there is told what that means.
pub(crate) fn client_for(connection: &Connection, stdin_token: Option<String>, says: &Says) -> Result<(Client, config::Resolved), Failure> {
    let environment = Environment::read()?;
    let resolved = connection.resolve(&environment, stdin_token)?;
    let client = Client::new(&resolved)?;
    if client.sends_a_token_in_the_clear() {
        let words = format!("the token goes to {} over http and not https: whatever is between this machine and that one can read it", client.target.host_header());
        says.note(serde_json::json!({"notice": "token_in_the_clear", "endpoint": client.target.url(), "message": words}), &words);
    }
    Ok((client, resolved))
}

/// What is said on standard error beside failures.
pub(crate) struct Says {
    pub(crate) errors: Errors,
    pub(crate) quiet: bool,
}

impl Says {
    pub(crate) fn note(&self, json: serde_json::Value, words: &str) {
        if self.quiet {
            return;
        }
        if self.errors.json() {
            eprintln!("{}", json_plain(&json.to_string()));
        } else {
            eprintln!("siglake: {}", plain(words));
        }
    }
}

/// The question a command was given: its argument, its file, or standard input.
fn question(argument: Option<&str>, file: Option<&Path>, connection: &Connection) -> Result<(String, Option<String>), Failure> {
    let from_stdin = file.is_none() && matches!(argument, None | Some("-"));
    if from_stdin && connection.token_stdin {
        return Err(Failure::usage("the question and the token cannot both come from standard input: give the question as an argument or with --file, or the token with --token-file or SIGLAKE_TOKEN"));
    }
    let token = if connection.token_stdin { Some(config::token_from_stdin()?) } else { None };
    let text = if let Some(file) = file {
        std::fs::read_to_string(file).map_err(|err| Failure::usage(format!("could not read the question from {}: {err}", file.display())))?
    } else if from_stdin {
        if std::io::stdin().is_terminal() {
            return Err(Failure::usage("no question: give one as an argument (siglake sql \"select ...\"), with --file, or on standard input"));
        }
        let mut text = String::new();
        std::io::stdin().lock().read_to_string(&mut text).map_err(|err| Failure::usage(format!("could not read the question from standard input: {err}")))?;
        text
    } else {
        argument.unwrap_or_default().to_string()
    };
    if text.trim().is_empty() {
        return Err(Failure::usage("the question is empty"));
    }
    Ok((text, token))
}

/// How an answer ended, whatever its form.
#[derive(Debug, Default)]
struct Outcome {
    rows: Option<u64>,
    /// `None` where it could not be told.
    truncated: Option<bool>,
    stats: Option<String>,
}

async fn sql(args: SqlArgs) -> Result<(), Failure> {
    let (query, token) = question(args.question.as_deref(), args.file.as_deref(), &args.connection)?;
    let (client, _) = client_for(&args.connection, token, &Says { errors: args.say.errors, quiet: args.answer.quiet })?;
    answer(&client, query, args.values.sent(), &args.answer, args.say.errors, Some(DEFAULT_ROWS)).await.map_err(tables_are)
}

/// Where the tables there are are to be had, said with a question the
/// reader refused for a table that is not there (a reader from 1.0.1 says
/// so itself, and its words name the table).
fn tables_are(failure: Failure) -> Failure {
    match failure.kind {
        Kind::Table if failure.hint.is_none() => failure.hint(TABLES_ARE),
        _ => failure,
    }
}

const TABLES_ARE: &str = "siglake tables lists the tables there are";

async fn describe(args: DescribeArgs) -> Result<(), Failure> {
    let token = if args.connection.token_stdin { Some(config::token_from_stdin()?) } else { None };
    let (client, _) = client_for(&args.connection, token, &Says { errors: args.say.errors, quiet: args.answer.quiet })?;
    let client = client.waiting(times(args.answer.timeout).2);
    match answer(&client, format!("DESCRIBE {}", ask::quoted(&args.table)), Vec::new(), &args.answer, args.say.errors, None).await {
        // A reader from 1.0.1 says it itself (404, kind `table`), and
        // nothing more is asked to know it. The tables there are are said
        // with it to a person, for one request more; a program is told
        // where they are to be had, and asks if it wants them.
        Err(failure) if failure.kind == Kind::Table => {
            let near = if args.say.errors.json() { None } else { ask::tables(&client, 0).await.ok() };
            let hint = match &near {
                Some((tables, _)) => tables_near(&args.table, &tables.iter().map(|table| table.name.as_str()).collect::<Vec<_>>(), "siglake tables"),
                None => TABLES_ARE.to_string(),
            };
            Err(not_there(&args.table, &failure, hint))
        }
        // A reader of 1.0.0 says a question it could not answer: its list
        // says whether it was the table.
        Err(failure) if failure.kind == Kind::Question => Err(no_such_table(&client, &args.table, failure, "siglake tables").await),
        // Beside the columns, to a person: a program that wants it asks for
        // it (`GET /api/v1/tables/<name>`). The columns are the answer, and
        // a reader that does not say this, as one before 1.0.3, is no failure.
        Ok(()) if for_people(&args.answer) => {
            if let Ok(kept) = ask::kept(&client, &args.table, 0).await {
                let words = kept.words();
                Says { errors: args.say.errors, quiet: args.answer.quiet }.note(serde_json::json!({"notice": "retention", "table": args.table, "retention_seconds": kept.retention_seconds, "message": words}), &words);
            }
            Ok(())
        }
        ended => ended,
    }
}

/// Whether the answer is drawn as a table on standard output, and what may
/// be said beside it is wanted.
fn for_people(args: &AnswerArgs) -> bool {
    let to_file = args.output.as_deref().is_some_and(|path| path.as_os_str() != "-");
    !args.quiet && !to_file && args.format.map_or(args.expanded || std::io::stdout().is_terminal(), |format| format == Format::Table)
}

/// This client's words for one table that is not there, where the reader
/// said so of a question about that table alone.
pub(crate) fn not_there(table: &str, failure: &Failure, hint: impl Into<String>) -> Failure {
    Failure { reader_kind: failure.reader_kind.clone(), status: failure.status, ..Failure::new(Kind::Table, format!("no table named {table:?}")).hint(hint) }
}

/// A question about one table was refused as a question: when the reader's
/// own list has no such table, that is what is said, with the tables there
/// are. `all` is where the whole list is to be had, as the asker would ask
/// for it.
pub(crate) async fn no_such_table(client: &Client, table: &str, failure: Failure, all: &str) -> Failure {
    let Ok((tables, _)) = ask::tables(client, 0).await else { return failure };
    if tables.iter().any(|there| there.name == table) {
        return failure;
    }
    let names: Vec<&str> = tables.iter().map(|table| table.name.as_str()).collect();
    Failure { reader_kind: failure.reader_kind, status: failure.status, ..Failure::new(Kind::Table, format!("no table named {table:?}")).hint(tables_near(table, &names, all)) }
}

/// The tables there are, said to one who asked for a table that is not
/// among them: those of the workspace asked of first, as the likeliest
/// meant, and twenty at the most.
fn tables_near(table: &str, names: &[&str], all: &str) -> String {
    const MOST: usize = 20;
    if names.is_empty() {
        return "no table is there for this token to ask of".to_string();
    }
    let workspace_of = |name: &str| name.split_once('.').map(|(workspace, _)| workspace.to_string());
    let asked = workspace_of(table);
    let mut near: Vec<&str> = names.to_vec();
    // A stable sort: within each half the reader's own order is kept.
    near.sort_by_key(|name| asked.is_none() || workspace_of(name) != asked);
    let own = near.iter().filter(|name| asked.is_some() && workspace_of(name) == asked).count();
    let shown = &near[..near.len().min(MOST)];
    let more = if near.len() > shown.len() { format!(", and {} more ({all})", near.len() - shown.len()) } else { String::new() };
    match (&asked, own) {
        (Some(workspace), 0) if names.iter().any(|name| name.contains('.')) => format!("no table of a workspace {workspace:?} is there for this token to ask of. The tables are: {}{more}", shown.join(", ")),
        _ => format!("the tables are: {}{more}", shown.join(", ")),
    }
}

/// Ask, and write the answer where and how the arguments say.
async fn answer(client: &Client, query: String, values: Vec<serde_json::Value>, args: &AnswerArgs, errors: Errors, default_rows: Option<u64>) -> Result<(), Failure> {
    let says = Says { errors, quiet: args.quiet };
    let stdout_is_terminal = std::io::stdout().is_terminal();
    let file = args.output.as_deref().filter(|path| path.as_os_str() != "-");
    let format = match (args.format, file) {
        (Some(format), _) => format,
        (None, Some(path)) => Format::of_name(path).ok_or_else(|| Failure::usage(format!("the name of {} does not say a form (.csv, .json, .ndjson, .arrow, .parquet): say one with --format", path.display())))?,
        (None, None) if stdout_is_terminal || args.expanded => Format::Table,
        (None, None) => Format::Csv,
    };
    if matches!(format, Format::Arrow | Format::Parquet) && file.is_none() && stdout_is_terminal {
        return Err(Failure::usage("an Arrow stream or a Parquet file is not text for a terminal: name a file with --output, or send standard output somewhere"));
    }
    let (max_rows, unsaid) = match args.max_rows {
        Some(Most::All) => (None, false),
        Some(Most::Rows(rows)) => (Some(rows), false),
        None if file.is_some() => (None, false),
        None => (default_rows, default_rows.is_some()),
    };
    let (sent, whole, wait) = times(args.timeout);
    let client = &client.waiting(wait);
    let asked = Asked { query, values, max_rows, timeout: sent };
    // With a file named, the signals that end a command are heard from
    // before anything is written beside its name.
    let mut stops = file.and_then(|_| Stops::watch());
    let mut sink = match file {
        Some(path) => Sink::file(path)?,
        None => Sink::stdout(),
    };
    let work = async {
        let work = async {
            match format.form() {
                None => table(client, &asked, args, &mut sink, stdout_is_terminal).await,
                Some(form) => passed(client, &asked, form, args.retry, &mut sink, &says).await,
            }
        };
        match (whole, sent) {
            (Some(whole), Some(timeout)) => match tokio::time::timeout(whole, work).await {
                Ok(ended) => ended,
                Err(_) => Err(Failure::new(Kind::Time, format!("no answer within {timeout:?}, and the reader did not say it had given the question up"))),
            },
            _ => work.await,
        }
    };
    let ended = match &mut stops {
        None => Ok(work.await),
        Some(stops) => tokio::select! {
            ended = work => Ok(ended),
            signal = stops.next() => Err(signal),
        },
    };
    let ended = match ended {
        Ok(ended) => ended,
        Err(signal) => {
            // The answer is not whole. What was written of it beside the
            // file's name is taken away, and the command ends as the
            // signal ends one, without a word.
            drop(sink);
            crate::stops::ended_by(signal)
        }
    };
    let outcome = ended.map_err(|failure| late(failure, args.timeout))?;
    sink.finish()?;
    // Nothing is beside the file's name any more: from here a signal ends
    // the command as it ends any.
    drop(stops);

    if outcome.truncated == Some(true) {
        let rows = outcome.rows.map(counted).unwrap_or_else(|| "its most".into());
        let why = if unsaid {
            format!("{} is the most unless told: --max-rows <n>, or --max-rows all", counted(DEFAULT_ROWS))
        } else if max_rows.is_some_and(|most| outcome.rows.is_none_or(|rows| rows >= most)) {
            "--max-rows said so".to_string()
        } else {
            "the reader sends no more rows in an answer sent whole (its --max-rows): another --format has no such most".to_string()
        };
        says.note(serde_json::json!({"notice": "truncated", "row_count": outcome.rows, "max_rows": max_rows, "message": format!("the answer was cut at {rows} rows and there are more: {why}")}), &format!("the answer was cut at {rows} rows and there are more: {why}"));
    }
    if args.stats {
        let stats = outcome.stats.as_deref().and_then(|stats| serde_json::from_str::<serde_json::Value>(stats).ok());
        let mut words = match outcome.rows {
            Some(rows) => format!("{} rows", counted(rows)),
            None => "the reader's count of the rows did not arrive".to_string(),
        };
        if let Some(stats) = &stats {
            if let Some(elapsed) = stats.get("elapsed_ms").and_then(serde_json::Value::as_f64) {
                words.push_str(&format!(" in {elapsed} ms"));
            }
            if let (Some(gets), Some(bytes)) = (stats.get("gets").and_then(serde_json::Value::as_u64), stats.get("bytes").and_then(serde_json::Value::as_u64)) {
                words.push_str(&format!(", {} reads of the store, {} bytes", counted(gets), counted(bytes)));
            }
        }
        says.note(serde_json::json!({"notice": "stats", "row_count": outcome.rows, "truncated": outcome.truncated, "stats": stats}), &words);
    } else if format == Format::Table && !says.errors.json() && std::io::stderr().is_terminal() {
        if let Some(rows) = outcome.rows {
            says.note(serde_json::Value::Null, &format!("{} row{}", counted(rows), if rows == 1 { "" } else { "s" }));
        }
    }
    Ok(())
}

async fn table(client: &Client, asked: &Asked, args: &AnswerArgs, sink: &mut Sink, stdout_is_terminal: bool) -> Result<Outcome, Failure> {
    let mut rows = Rows::open(client, asked, args.retry).await?;
    let width = if stdout_is_terminal && !sink.is_file() { terminal_size::terminal_size().map(|(width, _)| width.0 as usize) } else { None };
    let (most_aligned, most_expanded) = match args.max_cell_width {
        Some(most) => (most, most),
        None => (64, 0),
    };
    let expanded = if args.expanded { Expanded::Always } else { Expanded::Auto };
    let columns = rows.columns.clone();
    let mut table = Table::new(columns.clone(), most_aligned, most_expanded, expanded, width);
    let mut out = String::new();
    while let Some(batch) = rows.next().await? {
        for row in &batch {
            table.push(columns.iter().map(|column| cell_of(row.get(column).map(|value| &**value))).collect(), &mut out);
        }
        if !out.is_empty() {
            sink.write(out.as_bytes())?;
            sink.flush()?;
            out.clear();
        }
    }
    table.finish(&mut out);
    sink.write(out.as_bytes())?;
    let end = rows.end().cloned().unwrap_or_default();
    Ok(Outcome { rows: Some(end.row_count), truncated: Some(end.truncated), stats: end.stats })
}

async fn passed(client: &Client, asked: &Asked, form: Form, retries: u32, sink: &mut Sink, says: &Says) -> Result<Outcome, Failure> {
    let passed = ask::pass(client, asked, form, retries, sink).await?;
    if form == Form::Json && sink.wrote > 0 {
        // The reader ends its JSON without a line end; a terminal and `wc` want one.
        sink.write(b"\n")?;
    }
    let mut outcome = Outcome { rows: passed.row_count, truncated: passed.truncated, stats: passed.stats };
    if !form.says_its_own_end() && outcome.truncated.is_none() {
        // What the reader says after the reply did not arrive: something on
        // the way takes no trailers. What can still be known is said, and
        // nothing is guessed.
        outcome.rows = passed.counted;
        outcome.truncated = match (asked.max_rows, passed.counted) {
            (None, _) => Some(false),
            (Some(most), Some(counted)) if counted < most => Some(false),
            _ => None,
        };
        if outcome.truncated.is_none() {
            let most = asked.max_rows.map(counted).unwrap_or_default();
            let words = format!("whether the answer was cut at {most} rows is not known: the reader says it after the reply, and that did not arrive (something between here and the reader drops HTTP trailers). --format ndjson says it in its last line");
            says.note(serde_json::json!({"notice": "truncation_unknown", "row_count": passed.counted, "max_rows": asked.max_rows, "message": words}), &words);
        }
    }
    Ok(outcome)
}

async fn tables(args: TablesArgs) -> Result<(), Failure> {
    let token = if args.connection.token_stdin { Some(config::token_from_stdin()?) } else { None };
    let (client, _) = client_for(&args.connection, token, &Says { errors: args.say.errors, quiet: false })?;
    let client = client.waiting(args.timeout.time());
    let (tables, body) = ask::tables(&client, args.retry).await?;
    let mut sink = Sink::stdout();
    if args.json {
        sink.write(&body)?;
        if body.last() != Some(&b'\n') {
            sink.write(b"\n")?;
        }
    } else {
        for table in &tables {
            sink.write(format!("{}\n", plain(&table.name)).as_bytes())?;
        }
    }
    sink.finish()?;
    if tables.is_empty() && !args.json {
        Says { errors: args.say.errors, quiet: false }.note(serde_json::json!({"notice": "no_tables", "message": "no table is there for this token to ask of"}), "no table is there for this token to ask of");
    }
    Ok(())
}

async fn explain(args: ExplainArgs) -> Result<(), Failure> {
    let (query, token) = question(args.question.as_deref(), args.file.as_deref(), &args.connection)?;
    let (client, _) = client_for(&args.connection, token, &Says { errors: args.say.errors, quiet: false })?;
    let (sent, whole, wait) = times(args.timeout);
    let client = client.waiting(wait);
    let asked = Asked { query, values: args.values.sent(), max_rows: None, timeout: sent };
    let planned = match (whole, sent) {
        (Some(whole), Some(timeout)) => tokio::time::timeout(whole, ask::explain(&client, &asked, args.retry)).await.map_err(|_| Failure::new(Kind::Time, format!("no plan within {timeout:?}")))?,
        _ => ask::explain(&client, &asked, args.retry).await,
    };
    let plan = planned.map_err(|failure| tables_are(late(failure, args.timeout)))?;
    let mut sink = Sink::stdout();
    sink.write(plan.as_bytes())?;
    if !plan.ends_with('\n') {
        sink.write(b"\n")?;
    }
    sink.finish()
}

async fn status(args: StatusArgs) -> Result<(), Failure> {
    let token = if args.connection.token_stdin { Some(config::token_from_stdin()?) } else { None };
    let (client, resolved) = client_for(&args.connection, token, &Says { errors: args.say.errors, quiet: false })?;
    let client = client.waiting(args.timeout.time());
    let ready = ask::ready(&client).await?;
    let release = ask::release(&client).await;
    let asking = ask::tables(&client, 0).await.map(|(tables, _)| tables.len());
    // Only where a question may be asked at all: one is asked to see.
    let trailers = if asking.is_ok() { ask::trailers_arrive(&client).await } else { None };
    let mut sink = Sink::stdout();
    if args.json {
        let asking_json = match &asking {
            Ok(count) => serde_json::json!({"allowed": true, "tables": count}),
            Err(failure) => serde_json::json!({"allowed": false, "kind": failure.kind.name(), "error": failure.message}),
        };
        let report = serde_json::json!({
            "endpoint": client.target.url(),
            "said_by": resolved.said_by,
            "ready": ready.is_ok(),
            "not_ready": ready.as_ref().err(),
            "reader": release.as_ref().map(|(version, commit)| serde_json::json!({"version": version, "commit": commit})),
            "token_sent": client.has_token(),
            "asking": asking_json,
            "trailers": trailers,
            "client": env!("CARGO_PKG_VERSION"),
        });
        sink.write(format!("{}\n", json_plain(&report.to_string())).as_bytes())?;
    } else {
        let mut lines = vec![format!("endpoint  {}  ({})", client.target.url(), resolved.said_by)];
        lines.push(match &release {
            Some((version, Some(commit))) => format!("reader    {version} ({commit})"),
            Some((version, None)) => format!("reader    {version}"),
            None => "reader    does not say its release".to_string(),
        });
        lines.push(match &ready {
            Ok(()) => "ready     yes".to_string(),
            Err(words) => format!("ready     no: {words}"),
        });
        let token = if client.has_token() { "with a token" } else { "without a token" };
        lines.push(match &asking {
            Ok(count) => format!("asking    allowed {token}, of {count} table{}", if *count == 1 { "" } else { "s" }),
            Err(failure) => format!("asking    refused {token}: {}", failure.message),
        });
        match trailers {
            Some(true) => lines.push("trailers  arrive: the count of an answer's rows, and whether it was cut, in every form".to_string()),
            Some(false) => lines.push("trailers  do not arrive: something between here and the reader drops what it says after a reply, so the count of rows and whether an answer was cut are not said for CSV, Arrow and Parquet (--format ndjson says them in its last line)".to_string()),
            None => {}
        }
        lines.push(format!("client    {}", env!("CARGO_PKG_VERSION")));
        // The reader's release, its words and its refusal are a reader's:
        // each line is shown as one line, with nothing a terminal acts on.
        let lines: Vec<String> = lines.iter().map(|line| plain(line)).collect();
        sink.write(format!("{}\n", lines.join("\n")).as_bytes())?;
    }
    sink.finish()?;
    if let Err(words) = ready {
        return Err(Failure::new(Kind::NotReady, format!("the reader at {} is not ready: {words}", client.target.url())).status(503));
    }
    asking.map(|_| ())
}

fn profile(command: ProfileCommand) -> Result<(), Failure> {
    let path = config::path()?;
    let unknown = |name: &str, profiles: &Profiles| {
        let there: Vec<&str> = profiles.profiles.keys().map(String::as_str).collect();
        Failure::config(format!("no profile named {name:?} in {}", path.display())).hint(if there.is_empty() { "none is kept there".to_string() } else { format!("the profiles there are: {}", there.join(", ")) })
    };
    match command {
        ProfileCommand::Set { name, endpoint, token_stdin, token_file, no_token, ca_file, no_ca_file, say: _ } => {
            if name.trim().is_empty() || name.chars().any(|c| c.is_whitespace() || c.is_control()) {
                return Err(Failure::usage("a profile's name is letters, digits and marks, without spaces"));
            }
            // The token is read before the file is held: a person may be typing it.
            let token = if token_stdin { Some(config::token_from_stdin()?) } else { None };
            let token_file = match token_file {
                Some(file) => {
                    let file = std::path::absolute(&file).unwrap_or(file);
                    config::token_in(&file, &format!("the token file {}", file.display()))?;
                    Some(file)
                }
                None => None,
            };
            let said = Profiles::change(&path, |profiles| {
                let is_new = !profiles.profiles.contains_key(&name);
                let mut profile = match profiles.profiles.get(&name) {
                    Some(profile) => profile.clone(),
                    None => Profile { endpoint: endpoint.clone().ok_or_else(|| Failure::usage(format!("profile {name:?} is new: say its address with --endpoint")))?, ..Profile::default() },
                };
                let mut taken_away = None;
                if let Some(endpoint) = &endpoint {
                    let endpoint = endpoint.trim();
                    Target::parse(endpoint)?;
                    // A token is kept for an address. At another address it
                    // is another reader's to be given, or nobody's: it does
                    // not go there because the profile's name stayed.
                    if !config::same_endpoint(endpoint, &profile.endpoint) && (profile.token.is_some() || profile.token_file.is_some()) && token.is_none() && token_file.is_none() && !no_token {
                        taken_away = Some(std::mem::replace(&mut profile.endpoint, String::new()));
                        profile.token = None;
                        profile.token_file = None;
                    }
                    profile.endpoint = endpoint.to_string();
                }
                Target::parse(&profile.endpoint)?;
                if let Some(token) = token {
                    profile.token = Some(token);
                    profile.token_file = None;
                } else if let Some(file) = token_file {
                    profile.token = None;
                    profile.token_file = Some(file);
                } else if no_token {
                    profile.token = None;
                    profile.token_file = None;
                }
                if let Some(file) = ca_file {
                    profile.ca_file = Some(std::path::absolute(&file).unwrap_or(file));
                } else if no_ca_file {
                    profile.ca_file = None;
                }
                let token = match (&profile.token, &profile.token_file, taken_away) {
                    (Some(_), _, _) => "with a token".to_string(),
                    (None, Some(file), _) => format!("with the token of {}", file.display()),
                    (None, None, Some(was)) => format!("without a token (the one kept was for {was} and was taken away with that address: --token-stdin or --token-file gives this one's)"),
                    (None, None, None) => "without a token".to_string(),
                };
                let endpoint = profile.endpoint.clone();
                profiles.profiles.insert(name.clone(), profile);
                let in_use = if profiles.current.is_none() || profiles.current.as_ref().is_some_and(|current| !profiles.profiles.contains_key(current)) {
                    profiles.current = Some(name.clone());
                    true
                } else {
                    profiles.current.as_deref() == Some(name.as_str())
                };
                Ok(format!("profile {name} {}: {endpoint}, {token}{}", if is_new { "kept" } else { "changed" }, if in_use { ", in use" } else { "" }))
            })?;
            println!("{said}");
            Ok(())
        }
        ProfileCommand::List { json, say: _ } => {
            let profiles = Profiles::read(&path)?;
            let token_of = |profile: &Profile| match (&profile.token, &profile.token_file) {
                (Some(_), _) => "kept",
                (None, Some(_)) => "file",
                (None, None) => "none",
            };
            if json {
                let list: Vec<serde_json::Value> = profiles.profiles.iter().map(|(name, profile)| serde_json::json!({"name": name, "endpoint": profile.endpoint, "token": token_of(profile), "token_file": profile.token_file, "ca_file": profile.ca_file, "in_use": profiles.current.as_deref() == Some(name.as_str())})).collect();
                println!("{}", serde_json::json!({"file": path, "current": profiles.current, "profiles": list}));
            } else {
                for (name, profile) in &profiles.profiles {
                    let mark = if profiles.current.as_deref() == Some(name.as_str()) { "*" } else { " " };
                    let token = match (&profile.token, &profile.token_file) {
                        (Some(_), _) => "a token kept".to_string(),
                        (None, Some(file)) => format!("the token of {}", file.display()),
                        (None, None) => "no token".to_string(),
                    };
                    println!("{mark} {name}  {}  {token}", profile.endpoint);
                }
                if profiles.profiles.is_empty() {
                    eprintln!("siglake: no profile is kept in {}", path.display());
                }
            }
            Ok(())
        }
        ProfileCommand::Use { name, say: _ } => {
            let endpoint = Profiles::change(&path, |profiles| {
                if !profiles.profiles.contains_key(&name) {
                    return Err(unknown(&name, profiles));
                }
                profiles.current = Some(name.clone());
                Ok(profiles.profiles[&name].endpoint.clone())
            })?;
            println!("profile {name} in use: {endpoint}");
            Ok(())
        }
        ProfileCommand::Remove { name, say: _ } => {
            let was_in_use = Profiles::change(&path, |profiles| {
                if profiles.profiles.remove(&name).is_none() {
                    return Err(unknown(&name, profiles));
                }
                let was_in_use = profiles.current.as_deref() == Some(name.as_str());
                if was_in_use {
                    profiles.current = None;
                }
                Ok(was_in_use)
            })?;
            println!("profile {name} taken away{}", if was_in_use { ": no profile is in use now (siglake profile use <name>)" } else { "" });
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tables_said_to_one_who_asked_for_none_of_them() {
        let names: Vec<String> = (0..30).map(|n| format!("other{n:02}.logs")).chain(["acme.logs".to_string(), "acme.traces".to_string()]).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let hint = tables_near("acme.nope", &names, "siglake tables");
        assert!(hint.starts_with("the tables are: acme.logs, acme.traces, other00.logs, "), "{hint}");
        assert!(hint.ends_with("other17.logs, and 12 more (siglake tables)"), "{hint}");
        let hint = tables_near("nobody.logs", &names[..3], "list_tables");
        assert_eq!(hint, "no table of a workspace \"nobody\" is there for this token to ask of. The tables are: other00.logs, other01.logs, other02.logs");
        assert_eq!(tables_near("logs", &["logs", "spans"], "siglake tables"), "the tables are: logs, spans");
        assert_eq!(tables_near("acme.logs", &[], "siglake tables"), "no table is there for this token to ask of");
    }

    #[test]
    fn a_question_without_a_time_still_has_an_end_unless_told_to_have_none() {
        assert_eq!(parse_wait("none").unwrap(), Wait::NoEnd);
        assert_eq!(parse_wait("90s").unwrap(), Wait::For(Duration::from_secs(90)));
        assert!(parse_wait("never").unwrap_err().contains("none"));
        let five = Duration::from_secs(5);
        // Nothing said: nothing sent, and the client waits as long as a reader's own most and a little.
        assert_eq!(times(None), (None, None, Some(Duration::from_secs(305))));
        assert_eq!(times(Some(Wait::For(five))), (Some(five), Some(five * 2), Some(five * 2)));
        assert_eq!(times(Some(Wait::NoEnd)), (None, None, None));
        // The client's own wait that ran out says how to wait longer; a reader's own word for time does not.
        let waited = Failure::new(Kind::Time, "no reply from http://127.0.0.1:7280 within 305s");
        assert!(late(waited.clone(), None).hint.unwrap().contains("--timeout none"));
        assert!(late(waited.clone(), Some(Wait::For(five))).hint.is_none());
        assert!(late(waited.status(504), None).hint.is_none());
        assert!(late(Failure::new(Kind::Question, "no"), None).hint.is_none());
    }

    #[test]
    fn a_most_is_a_number_or_all() {
        assert_eq!(parse_most("all").unwrap(), Most::All);
        assert_eq!(parse_most("0").unwrap(), Most::Rows(0));
        assert_eq!(parse_most("10,000").unwrap(), Most::Rows(10_000));
        assert_eq!(parse_most("1_000_000").unwrap(), Most::Rows(1_000_000));
        for wrong in ["", "-1", "many", "1.5", "ALL"] {
            assert!(parse_most(wrong).is_err(), "{wrong:?}");
        }
    }

    #[test]
    fn a_files_name_says_its_form() {
        for (name, format) in [("a.csv", Format::Csv), ("b.PARQUET", Format::Parquet), ("c.arrow", Format::Arrow), ("d.arrows", Format::Arrow), ("e.json", Format::Json), ("f.ndjson", Format::Ndjson), ("g.jsonl", Format::Ndjson), ("h.txt", Format::Table)] {
            assert_eq!(Format::of_name(Path::new(name)), Some(format), "{name}");
        }
        assert_eq!(Format::of_name(Path::new("answer")), None);
        assert_eq!(Format::of_name(Path::new("answer.xlsx")), None);
    }
}
