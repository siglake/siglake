//! What can go wrong, by kind: the kind is what a program reads (an exit code,
//! and a word in a line of JSON), the words are for a person.

use std::io::IsTerminal;

use crate::render::{json_plain, plain};

/// A kind of failure. Each has a word and an exit code of its own, and
/// neither changes between releases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The reader itself failed, or something no other kind names.
    Failed,
    /// The command was not said as it must be.
    Usage,
    /// The SQL: it does not parse, names what is not there, or would change something.
    Question,
    /// No token the reader knows, or one that may not ask of the workspace.
    Token,
    /// The reader refused the request's shape, or has no such path.
    Request,
    /// The question is longer than the reader takes.
    Size,
    /// The question ran as long as it may.
    Time,
    /// As many questions are under way as may be: ask again.
    Busy,
    /// The question needs more memory than questions may hold.
    Memory,
    /// The reader could not reach its catalog: ask again.
    Catalog,
    /// A read from the reader's store failed: ask again.
    Store,
    /// The reader could not be reached.
    Connect,
    /// The reply ended before it was whole.
    Incomplete,
    /// The client's own settings: a profile, a file of tokens, an address.
    Config,
    /// What answered is not a reader, or said what a reader does not say.
    Reply,
    /// The reader is there and not yet ready.
    NotReady,
    /// The answer could not be written where it was to go.
    Output,
    /// No table of that name.
    Table,
    /// A command this build does not hold.
    Absent,
}

impl Kind {
    pub const ALL: [Kind; 19] = [
        Kind::Failed,
        Kind::Usage,
        Kind::Question,
        Kind::Token,
        Kind::Request,
        Kind::Size,
        Kind::Time,
        Kind::Busy,
        Kind::Memory,
        Kind::Catalog,
        Kind::Store,
        Kind::Connect,
        Kind::Incomplete,
        Kind::Config,
        Kind::Reply,
        Kind::NotReady,
        Kind::Output,
        Kind::Table,
        Kind::Absent,
    ];

    /// The exit code. 0 is an answer; 2 is also what the command line's own
    /// parser exits with.
    pub fn code(self) -> u8 {
        match self {
            Kind::Failed => 1,
            Kind::Usage => 2,
            Kind::Question => 3,
            Kind::Token => 4,
            Kind::Request => 5,
            Kind::Size => 6,
            Kind::Time => 7,
            Kind::Busy => 8,
            Kind::Memory => 9,
            Kind::Catalog => 10,
            Kind::Store => 11,
            Kind::Connect => 12,
            Kind::Incomplete => 13,
            Kind::Config => 14,
            Kind::Reply => 15,
            Kind::NotReady => 16,
            Kind::Output => 17,
            Kind::Table => 18,
            Kind::Absent => 19,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Kind::Failed => "failed",
            Kind::Usage => "usage",
            Kind::Question => "question",
            Kind::Token => "token",
            Kind::Request => "request",
            Kind::Size => "size",
            Kind::Time => "time",
            Kind::Busy => "busy",
            Kind::Memory => "memory",
            Kind::Catalog => "catalog",
            Kind::Store => "store",
            Kind::Connect => "connect",
            Kind::Incomplete => "incomplete",
            Kind::Config => "config",
            Kind::Reply => "reply",
            Kind::NotReady => "not_ready",
            Kind::Output => "output",
            Kind::Table => "table",
            Kind::Absent => "absent",
        }
    }

    /// The kind a reader's own word names (`docs/sql-endpoint.md`). A word
    /// this client does not know is `Failed`: a newer reader's.
    pub fn of_reader(word: &str) -> Kind {
        match word {
            "question" => Kind::Question,
            "token" => Kind::Token,
            "request" => Kind::Request,
            "size" => Kind::Size,
            "time" => Kind::Time,
            "busy" => Kind::Busy,
            "memory" => Kind::Memory,
            "catalog" => Kind::Catalog,
            "store" => Kind::Store,
            // A reader from 1.0.1 says a table that is not there by a kind
            // of its own (404), which is this client's kind of that name.
            "table" => Kind::Table,
            _ => Kind::Failed,
        }
    }

    /// Nothing is wrong with the question: the same one asked again may be
    /// answered.
    pub fn ask_again(self) -> bool {
        matches!(self, Kind::Busy | Kind::Catalog | Kind::Store)
    }
}

/// A failure: its kind, and words for a person.
#[derive(Debug, Clone)]
pub struct Failure {
    pub kind: Kind,
    pub message: String,
    /// The reader's own word for it, when the reader said one.
    pub reader_kind: Option<String>,
    /// The HTTP status of the reply that said it.
    pub status: Option<u16>,
    /// Seconds after which the reader asks to be asked again.
    pub retry_after: Option<u64>,
    /// What to do about it, when the client can say.
    pub hint: Option<String>,
    /// The other end of standard output went away (`| head`): the command
    /// ends without a word and without an error.
    pub closed: bool,
}

impl Failure {
    pub fn new(kind: Kind, message: impl Into<String>) -> Failure {
        Failure { kind, message: message.into(), reader_kind: None, status: None, retry_after: None, hint: None, closed: false }
    }

    pub fn hint(mut self, hint: impl Into<String>) -> Failure {
        self.hint = Some(hint.into());
        self
    }

    pub fn status(mut self, status: u16) -> Failure {
        self.status = Some(status);
        self
    }

    /// Standard output's reader has gone.
    pub fn closed() -> Failure {
        Failure { closed: true, ..Failure::new(Kind::Output, "standard output was closed") }
    }

    pub fn usage(message: impl Into<String>) -> Failure {
        Failure::new(Kind::Usage, message)
    }

    pub fn config(message: impl Into<String>) -> Failure {
        Failure::new(Kind::Config, message)
    }

    /// The failure as one line of JSON: `error` and `kind` as a reader says
    /// them, and beside them the exit code and what else is known.
    pub fn to_json(&self) -> String {
        let mut line = serde_json::Map::new();
        line.insert("error".into(), self.message.clone().into());
        line.insert("kind".into(), self.kind.name().into());
        line.insert("exit".into(), self.kind.code().into());
        if let Some(word) = self.reader_kind.as_deref().filter(|word| *word != self.kind.name()) {
            line.insert("reader_kind".into(), word.into());
        }
        if let Some(status) = self.status {
            line.insert("status".into(), status.into());
        }
        if let Some(seconds) = self.retry_after {
            line.insert("retry_after_s".into(), seconds.into());
        }
        if let Some(hint) = &self.hint {
            line.insert("hint".into(), hint.clone().into());
        }
        // Keys in the order a person reads them, whatever order a map keeps.
        let order = ["error", "kind", "exit", "reader_kind", "status", "retry_after_s", "hint"];
        let parts: Vec<String> = order.iter().filter_map(|key| line.get(*key).map(|value| format!("{}:{}", serde_json::Value::from(*key), value))).collect();
        // The words may be a reader's, or name what a table holds: the line
        // may be read on a terminal, and is sent nothing a terminal acts on.
        json_plain(&format!("{{{}}}", parts.join(",")))
    }

    /// The failure in words for a person: one line, and the hint on a line
    /// of its own. Whatever the words hold that a terminal would act on or
    /// hide is written as its escape: they may be a reader's own.
    pub fn to_text(&self) -> String {
        match &self.hint {
            Some(hint) => format!("siglake: {}\n  {}", plain(&self.message), plain(hint)),
            None => format!("siglake: {}", plain(&self.message)),
        }
    }
}

/// How failures and notices are said on standard error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Errors {
    /// JSON when standard error is not a terminal, words when it is.
    Auto,
    /// One line of JSON each.
    Json,
    /// Words.
    Text,
}

impl Errors {
    pub fn json(self) -> bool {
        match self {
            Errors::Json => true,
            Errors::Text => false,
            Errors::Auto => !std::io::stderr().is_terminal(),
        }
    }
}

/// What every command takes about how it speaks on standard error.
#[derive(Debug, Clone, clap::Args)]
pub struct Saying {
    /// How failures and notices are said on standard error: as words, or as
    /// one line of JSON each. auto is JSON when standard error is not a
    /// terminal
    #[arg(long, env = "SIGLAKE_ERRORS", value_enum, default_value = "auto", value_name = "HOW")]
    pub errors: Errors,
}

/// Say a failure on standard error and give its exit code.
pub fn report(failure: &Failure, errors: Errors) -> u8 {
    if failure.closed {
        return 0;
    }
    if errors.json() {
        eprintln!("{}", failure.to_json());
    } else {
        eprintln!("{}", failure.to_text());
    }
    failure.kind.code()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kind_has_its_own_word_and_code() {
        let mut codes: Vec<u8> = Kind::ALL.iter().map(|kind| kind.code()).collect();
        let mut names: Vec<&str> = Kind::ALL.iter().map(|kind| kind.name()).collect();
        codes.sort_unstable();
        names.sort_unstable();
        let (count_codes, count_names) = (codes.len(), names.len());
        codes.dedup();
        names.dedup();
        assert_eq!((codes.len(), names.len()), (count_codes, count_names));
        assert!(codes.iter().all(|code| (1..=125).contains(code)), "a shell keeps 0 for success and 126 and above for itself");
    }

    #[test]
    fn a_readers_words_are_kinds() {
        for word in ["question", "token", "request", "size", "time", "busy", "memory", "catalog", "store", "table"] {
            assert_eq!(Kind::of_reader(word).name(), word);
        }
        assert_eq!(Kind::of_reader("failed"), Kind::Failed);
        assert_eq!(Kind::of_reader("a kind of a later release"), Kind::Failed);
        assert!(Kind::Busy.ask_again() && Kind::Catalog.ask_again() && Kind::Store.ask_again() && !Kind::Question.ask_again());
    }

    #[test]
    fn a_failure_is_one_line_of_json() {
        let mut failure = Failure::new(Kind::Busy, "as many questions are being answered as may be at once: ask again").status(503);
        failure.retry_after = Some(1);
        failure.reader_kind = Some("busy".into());
        let line = failure.to_json();
        assert!(!line.contains('\n'));
        let read: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(read["kind"], "busy");
        assert_eq!(read["exit"], 8);
        assert_eq!(read["status"], 503);
        assert_eq!(read["retry_after_s"], 1);
        assert!(read.get("reader_kind").is_none(), "said only where it differs from the kind");
        assert!(line.starts_with("{\"error\":"));
        let newer = Failure { reader_kind: Some("quota".into()), ..Failure::new(Kind::Failed, "no") };
        assert_eq!(serde_json::from_str::<serde_json::Value>(&newer.to_json()).unwrap()["reader_kind"], "quota");
    }
}
