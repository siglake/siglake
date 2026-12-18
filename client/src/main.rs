//! `siglake`, the client alone: the build for a developer's machine and for
//! an agent's. The servers are in the release for Linux and in the image.

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use siglake_client::failure::{report, Errors, Failure, Kind};

#[derive(Parser)]
#[command(
    name = "siglake",
    version = siglake_client::version(),
    about = "Ask siglake: logs, traces and metrics, in SQL",
    after_help = "An answer goes to standard output and nothing else does. A failure says its kind on\nstandard error and in the exit code: docs/cli.md lists them.\n\nThis build holds the client. The servers (ingest, compact, query, serve) are in the\nrelease for Linux and in the image ghcr.io/siglake/siglake."
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    #[command(flatten)]
    Client(siglake_client::Command),
    /// Not in this build: the server that takes telemetry in
    #[command(disable_help_flag = true)]
    Ingest {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
        rest: Vec<String>,
    },
    /// Not in this build: the server that merges a table's files
    #[command(disable_help_flag = true)]
    Compact {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
        rest: Vec<String>,
    },
    /// Not in this build: the reader, which answers questions
    #[command(disable_help_flag = true)]
    Query {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
        rest: Vec<String>,
    },
    /// Not in this build: the servers together
    #[command(disable_help_flag = true)]
    Serve {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
        rest: Vec<String>,
    },
}

/// A server's command, asked of the build that holds none.
fn absent(command: &str) -> ExitCode {
    let failure = Failure::new(Kind::Absent, format!("siglake {command} is a server, and this build holds the client only"))
        .hint("the servers are in the release for Linux (siglake-<version>-linux-arm64.tar.gz and -amd64) and in the image ghcr.io/siglake/siglake; this build asks them: siglake sql, tables, describe, explain, status, mcp");
    let errors = match std::env::var("SIGLAKE_ERRORS").as_deref() {
        Ok("json") => Errors::Json,
        Ok("text") => Errors::Text,
        _ => Errors::Auto,
    };
    ExitCode::from(report(&failure, errors))
}

fn main() -> ExitCode {
    match Cli::try_parse() {
        Ok(Cli { command: Commands::Client(command) }) => siglake_client::run(command),
        Ok(Cli { command: Commands::Ingest { .. } }) => absent("ingest"),
        Ok(Cli { command: Commands::Compact { .. } }) => absent("compact"),
        Ok(Cli { command: Commands::Query { .. } }) => absent("query"),
        Ok(Cli { command: Commands::Serve { .. } }) => absent("serve"),
        Err(refused) => siglake_client::refuse(refused),
    }
}
