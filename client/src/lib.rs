//! The siglake client: what asks a reader (`docs/sql-endpoint.md`) from a
//! command line, and for an agent as an MCP server.
//!
//! [`Command`] is what the client does and [`run`] does it; the program
//! that holds the servers takes the same commands in beside its own. The
//! modules under them are the client's parts, for a program that would ask
//! a reader itself: [`http::Client`] and [`ask`].

pub mod ask;
pub mod cli;
pub mod config;
pub mod failure;
pub mod http;
pub mod mcp;
pub mod out;
pub mod render;
pub mod stops;

pub use cli::{refuse, run, Command};
pub use failure::{Failure, Kind};

/// The release's number.
pub const NUMBER: &str = env!("CARGO_PKG_VERSION");

/// The number, and the commit the program was built from where the build
/// was told it (`SIGLAKE_COMMIT`, as the servers' builds are): what
/// `--version` prints, in the form the servers print theirs.
pub fn version() -> &'static str {
    static VERSION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    VERSION.get_or_init(|| match option_env!("SIGLAKE_COMMIT").filter(|commit| !commit.is_empty()) {
        Some(commit) => format!("{NUMBER} ({commit})"),
        None => NUMBER.to_string(),
    })
}
