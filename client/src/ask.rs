//! What a reader is asked and what it answers: `docs/sql-endpoint.md`, from
//! the asker's side.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use serde::Deserialize;
use serde_json::value::RawValue;

use crate::failure::{Failure, Kind};
use crate::http::{Client, Reply};
use crate::out::Sink;

/// A question as the reader takes it.
#[derive(Debug, Clone)]
pub struct Asked {
    pub query: String,
    /// What it names as `$1`, `$2`, in that order: sent beside the SQL and
    /// never as a part of it.
    pub values: Vec<serde_json::Value>,
    /// The most rows of the answer; `None` sets no most.
    pub max_rows: Option<u64>,
    /// After which the reader gives the question up.
    pub timeout: Option<Duration>,
}

impl Asked {
    pub fn body(&self) -> Vec<u8> {
        let mut body = serde_json::Map::new();
        body.insert("query".into(), self.query.clone().into());
        // A reader before 1.0.3 refuses the key: it is sent where it says anything.
        if !self.values.is_empty() {
            body.insert("values".into(), self.values.clone().into());
        }
        if let Some(rows) = self.max_rows {
            body.insert("max_rows".into(), rows.into());
        }
        if let Some(timeout) = self.timeout {
            body.insert("timeout_ms".into(), (timeout.as_millis().clamp(1, u64::MAX as u128) as u64).into());
        }
        serde_json::Value::Object(body).to_string().into_bytes()
    }
}

/// The forms a reader sends an answer in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    Json,
    Ndjson,
    Csv,
    Arrow,
    Parquet,
}

impl Form {
    pub fn accept(self) -> &'static str {
        match self {
            Form::Json => "application/json",
            Form::Ndjson => "application/x-ndjson",
            Form::Csv => "text/csv",
            Form::Arrow => "application/vnd.apache.arrow.stream",
            Form::Parquet => "application/vnd.apache.parquet",
        }
    }

    /// The form counts its own rows and says what went wrong in itself;
    /// the others say it after the reply, to an asker that takes trailers.
    pub fn says_its_own_end(self) -> bool {
        matches!(self, Form::Json | Form::Ndjson)
    }

    pub fn binary(self) -> bool {
        matches!(self, Form::Arrow | Form::Parquet)
    }
}

#[derive(Deserialize)]
struct Said {
    error: String,
    kind: String,
}

/// The most bytes read of a reply that is not an answer.
pub const MOST_REFUSAL: usize = 1024 * 1024;

/// The most bytes held of one line of an answer, and of one row of a line
/// of rows, unless a caller holds less: a reader's own batch of rows is not
/// held whole, and nothing a reader writes on one line is as long as this.
pub const MOST_HELD: usize = 64 * 1024 * 1024;

/// The failure a reply that is not an answer says.
///
/// A reader's own words are shown; a body that is not a reader's error is
/// not, whoever sent it: a gateway's page, a login form.
pub async fn refused(client: &Client, reply: &mut Reply) -> Failure {
    let status = reply.status;
    let retry_after = reply.header("retry-after").and_then(|seconds| seconds.trim().parse::<u64>().ok());
    let is_json = reply.content_type() == "application/json";
    // A reader's words for a question that names a column that is not
    // there list the columns that are, which of a wide table is long.
    let said = match reply.collect(MOST_REFUSAL).await {
        Ok(Some(body)) if is_json => serde_json::from_slice::<Said>(&body).ok(),
        Ok(None) if is_json => {
            return Failure::new(Kind::Reply, format!("HTTP {status} from {}, in more words than are read of a refusal ({MOST_REFUSAL} bytes)", client.target.url())).status(status);
        }
        _ => None,
    };
    let Some(said) = said else {
        return Failure::new(Kind::Reply, format!("HTTP {status} from {}, and not in a reader's words", client.target.url())).status(status).hint("is the address a siglake reader's?");
    };
    let kind = Kind::of_reader(&said.kind);
    let mut failure = Failure { reader_kind: Some(said.kind), retry_after, ..Failure::new(kind, said.error).status(status) };
    failure.hint = match kind {
        Kind::Token if status == 401 && !client.has_token() => Some(match &client.token_withheld {
            Some(profile) => format!("no token was sent: profile {profile} has one, and it is kept for that profile's own address"),
            None => "no token was sent: SIGLAKE_TOKEN, --token-file, --token-stdin or a profile gives one".to_string(),
        }),
        kind if kind.ask_again() => Some("nothing is wrong with the question: ask again".to_string()),
        _ => None,
    };
    failure
}

/// Send a request and return its reply when it is an answer (200). When the
/// reader says to ask again (busy, its catalog or its store away), ask
/// again after the time it names, `retries` times at the most.
pub async fn send(client: &Client, method: http::Method, path: &str, accept: Option<&str>, body: Option<&[u8]>, trailers: bool, retries: u32) -> Result<Reply, Failure> {
    let mut asked_again = 0;
    loop {
        let mut reply = client.send(method.clone(), path, accept, body.map(<[u8]>::to_vec), trailers).await?;
        if reply.status == 200 {
            return Ok(reply);
        }
        let failure = refused(client, &mut reply).await;
        if failure.kind.ask_again() && asked_again < retries {
            asked_again += 1;
            tokio::time::sleep(Duration::from_secs(failure.retry_after.unwrap_or(1).clamp(1, 30))).await;
            continue;
        }
        return Err(failure);
    }
}

fn not_the_form(client: &Client, reply: &Reply, wanted: &str) -> Failure {
    Failure::new(Kind::Reply, format!("{} answered with {:?} where {wanted} was asked for", client.target.url(), reply.content_type())).status(reply.status).hint("is the address a siglake reader's, and of a release that has this form?")
}

/// One row of an answer read as JSON: its columns' values as the reader
/// wrote them, digit for digit. A column with no value is not in it.
pub type Row = HashMap<String, Box<RawValue>>;

#[derive(Deserialize)]
struct Line {
    columns: Option<Vec<String>>,
    rows: Option<Vec<Row>>,
    row_count: Option<u64>,
    truncated: Option<bool>,
    stats: Option<Box<RawValue>>,
    error: Option<String>,
    kind: Option<String>,
}

/// How an answer ended, in the reader's count.
#[derive(Debug, Clone, Default)]
pub struct End {
    pub row_count: u64,
    pub truncated: bool,
    /// The reader's `stats`, as JSON.
    pub stats: Option<String>,
}

fn failed_after_rows(error: String, kind: String, rows: u64) -> Failure {
    let mut failure = Failure::new(Kind::of_reader(&kind), error);
    failure.reader_kind = Some(kind);
    failure.hint = Some(format!("the reader gave the question up after sending {rows} rows: they are not the whole answer"));
    failure
}

/// What a line of the answer is taken for as its bytes arrive.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Reading {
    /// Not known yet: the line's first bytes.
    Head,
    /// A line read whole: the columns, the end, a failure.
    Whole,
    /// A line of rows, between two of them.
    Between,
    /// Inside one row.
    Row,
    /// After the last row of a line, to the line's end.
    Tail,
}

/// A part of the answer in the order it arrived.
enum Piece {
    Rows(Vec<Row>),
    Line(Line),
}

/// Lines of JSON taken apart as they arrive. A line of rows
/// (`{"rows":[{...},{...}]}`) is as long as the reader's batch, megabytes
/// of it, so it is not held: each row is read when its own last byte has
/// arrived, and the rows before it have been given on by then. Any other
/// line is short and is read whole, and so is a line of rows written some
/// other way than a reader of this release writes it.
struct Splitter {
    reading: Reading,
    /// How much of `ROWS` the line's first bytes have matched.
    head: usize,
    line: Vec<u8>,
    row: Vec<u8>,
    depth: u32,
    in_string: bool,
    escaped: bool,
    /// The most bytes held of a line read whole, and of one row: what does
    /// not end within them is not held to see whether it ever does.
    most_line: usize,
    most_row: usize,
    /// It was a row that was longer than is held.
    row_over: bool,
}

impl Splitter {
    const ROWS: &'static [u8] = b"{\"rows\":[";

    fn new(most: usize) -> Splitter {
        Splitter { reading: Reading::Head, head: 0, line: Vec::new(), row: Vec::new(), depth: 0, in_string: false, escaped: false, most_line: most, most_row: most, row_over: false }
    }

    fn not_a_readers(what: impl std::fmt::Display) -> Failure {
        Failure::new(Kind::Reply, format!("a line of the answer is not what a reader writes: {what}"))
    }

    fn a_line_too_long(&mut self) -> Failure {
        self.line = Vec::new();
        Failure::new(Kind::Reply, format!("a line of the answer is longer than {} bytes and has not ended: no more of it is held", self.most_line))
    }

    fn a_row_too_long(&mut self) -> Failure {
        self.row = Vec::new();
        self.row_over = true;
        Failure::new(Kind::Reply, format!("a row of the answer is longer than {} bytes and has not ended: no more of it is held", self.most_row))
    }

    fn a_line(&mut self, pieces: &mut VecDeque<Piece>) -> Result<(), Failure> {
        let line = std::mem::take(&mut self.line);
        self.reading = Reading::Head;
        self.head = 0;
        if line.iter().all(u8::is_ascii_whitespace) {
            return Ok(());
        }
        let line: Line = serde_json::from_slice(&line).map_err(Self::not_a_readers)?;
        pieces.push_back(Piece::Line(line));
        Ok(())
    }

    fn a_row(&mut self, pieces: &mut VecDeque<Piece>) -> Result<(), Failure> {
        let row: Row = serde_json::from_slice(&self.row).map_err(Self::not_a_readers)?;
        self.row.clear();
        match pieces.back_mut() {
            Some(Piece::Rows(rows)) => rows.push(row),
            _ => pieces.push_back(Piece::Rows(vec![row])),
        }
        Ok(())
    }

    fn feed(&mut self, bytes: &[u8], pieces: &mut VecDeque<Piece>) -> Result<(), Failure> {
        let mut at = 0;
        while at < bytes.len() {
            match self.reading {
                Reading::Head => {
                    let byte = bytes[at];
                    at += 1;
                    if byte == b'\n' {
                        self.a_line(pieces)?;
                        continue;
                    }
                    if byte.is_ascii_whitespace() {
                        // Before a line's first byte it is no part of the
                        // line; within its first bytes it is kept, and counted.
                        if !self.line.is_empty() {
                            self.line.push(byte);
                            if self.line.len() > self.most_line {
                                return Err(self.a_line_too_long());
                            }
                        }
                        continue;
                    }
                    self.line.push(byte);
                    if byte != Self::ROWS[self.head] {
                        self.reading = Reading::Whole;
                        continue;
                    }
                    self.head += 1;
                    if self.head == Self::ROWS.len() {
                        self.line.clear();
                        self.reading = Reading::Between;
                    }
                }
                Reading::Whole => {
                    let end = bytes[at..].iter().position(|byte| *byte == b'\n');
                    let more = end.unwrap_or(bytes.len() - at);
                    if self.line.len() + more > self.most_line {
                        return Err(self.a_line_too_long());
                    }
                    self.line.extend_from_slice(&bytes[at..at + more]);
                    at += more;
                    if end.is_some() {
                        at += 1;
                        self.a_line(pieces)?;
                    }
                }
                Reading::Between => {
                    let byte = bytes[at];
                    match byte {
                        b'{' => {
                            // The row's own bytes are taken by `Row`, this one among them.
                            self.reading = Reading::Row;
                            self.depth = 0;
                            self.in_string = false;
                            self.escaped = false;
                            continue;
                        }
                        b']' => self.reading = Reading::Tail,
                        b',' => {}
                        byte if byte.is_ascii_whitespace() && byte != b'\n' => {}
                        _ => return Err(Self::not_a_readers("its rows are not a list of objects")),
                    }
                    at += 1;
                }
                Reading::Row => {
                    let from = at;
                    let mut ended = false;
                    while at < bytes.len() {
                        let byte = bytes[at];
                        at += 1;
                        if self.in_string {
                            if self.escaped {
                                self.escaped = false;
                            } else if byte == b'\\' {
                                self.escaped = true;
                            } else if byte == b'"' {
                                self.in_string = false;
                            }
                            continue;
                        }
                        match byte {
                            b'"' => self.in_string = true,
                            b'{' | b'[' => self.depth += 1,
                            b'}' | b']' => {
                                self.depth -= 1;
                                if self.depth == 0 {
                                    ended = true;
                                    break;
                                }
                            }
                            b'\n' => return Err(Self::not_a_readers("a line ended inside a row")),
                            _ => {}
                        }
                    }
                    if self.row.len() + (at - from) > self.most_row {
                        return Err(self.a_row_too_long());
                    }
                    self.row.extend_from_slice(&bytes[from..at]);
                    if ended {
                        self.a_row(pieces)?;
                        self.reading = Reading::Between;
                    }
                }
                Reading::Tail => match bytes[at..].iter().position(|byte| *byte == b'\n') {
                    Some(end) => {
                        at += end + 1;
                        self.reading = Reading::Head;
                        self.head = 0;
                    }
                    None => at = bytes.len(),
                },
            }
        }
        Ok(())
    }

    /// The reply has ended: a last line without its line end is still a line.
    fn finish(&mut self, pieces: &mut VecDeque<Piece>) -> Result<(), Failure> {
        match self.reading {
            Reading::Head | Reading::Whole => self.a_line(pieces),
            // A line of rows that did not end: the caller finds no last line and says so.
            Reading::Between | Reading::Row | Reading::Tail => Ok(()),
        }
    }
}

/// An answer read some rows at a time (the reader's lines of JSON), as they
/// arrive: what is held is what one read of the connection brought.
pub struct Rows {
    reply: Reply,
    splitter: Splitter,
    pieces: VecDeque<Piece>,
    ended: bool,
    pub columns: Vec<String>,
    end: Option<End>,
    seen: u64,
    /// What went wrong in the bytes last read, said once the rows that came
    /// whole before it have been given.
    failed: Option<Failure>,
}

impl Rows {
    /// Ask, holding of one line or one row `MOST_HELD` bytes at the most.
    pub async fn open(client: &Client, asked: &Asked, retries: u32) -> Result<Rows, Failure> {
        Rows::open_within(client, asked, retries, MOST_HELD).await
    }

    /// Ask, holding of one line or one row `most` bytes at the most: a line
    /// or a row that has not ended within them is a failure of the kind
    /// `reply`, and is not held to see how long it grows.
    pub async fn open_within(client: &Client, asked: &Asked, retries: u32, most: usize) -> Result<Rows, Failure> {
        let reply = send(client, http::Method::POST, "/api/v1/sql", Some(Form::Ndjson.accept()), Some(&asked.body()), false, retries).await?;
        if reply.content_type() != Form::Ndjson.accept() {
            return Err(not_the_form(client, &reply, "lines of JSON"));
        }
        let mut rows = Rows { reply, splitter: Splitter::new(most), pieces: VecDeque::new(), ended: false, columns: Vec::new(), end: None, seen: 0, failed: None };
        while rows.pieces.is_empty() && rows.more().await? {}
        if rows.pieces.is_empty() {
            if let Some(failure) = rows.failed.take() {
                return Err(failure);
            }
        }
        match rows.pieces.pop_front() {
            Some(Piece::Line(Line { columns: Some(columns), .. })) => rows.columns = columns,
            Some(Piece::Line(Line { error: Some(error), kind, .. })) => return Err(failed_after_rows(error, kind.unwrap_or_default(), 0)),
            Some(_) => return Err(Failure::new(Kind::Reply, "the answer's first line does not name its columns, as a reader's does")),
            None => return Err(Failure::new(Kind::Incomplete, "the reply ended before it named the answer's columns")),
        }
        Ok(rows)
    }

    /// Read more of the reply; false when it has ended.
    async fn more(&mut self) -> Result<bool, Failure> {
        if self.ended {
            return Ok(false);
        }
        match self.reply.chunk().await? {
            Some(chunk) => {
                if let Err(failure) = self.splitter.feed(&chunk, &mut self.pieces) {
                    // No more is read. The rows that came whole before it
                    // in the same bytes are given first.
                    self.ended = true;
                    self.failed = Some(failure);
                }
            }
            None => {
                self.splitter.finish(&mut self.pieces)?;
                self.ended = true;
            }
        }
        Ok(true)
    }

    /// From here on hold `most` bytes of one row at the most.
    pub fn hold_of_a_row(&mut self, most: usize) {
        self.splitter.most_row = most;
    }

    /// The failure `next` gave was a row longer than is held of one.
    pub fn a_row_was_too_long(&self) -> bool {
        self.splitter.row_over
    }

    /// The next rows; `None` when the answer has ended whole, after which
    /// `end` says how.
    pub async fn next(&mut self) -> Result<Option<Vec<Row>>, Failure> {
        loop {
            if self.end.is_some() {
                return Ok(None);
            }
            match self.pieces.pop_front() {
                Some(Piece::Rows(rows)) | Some(Piece::Line(Line { rows: Some(rows), .. })) => {
                    self.seen += rows.len() as u64;
                    return Ok(Some(rows));
                }
                Some(Piece::Line(Line { row_count: Some(row_count), truncated, stats, .. })) => {
                    self.end = Some(End { row_count, truncated: truncated.unwrap_or(false), stats: stats.map(|stats| stats.get().to_string()) });
                    return Ok(None);
                }
                Some(Piece::Line(Line { error: Some(error), kind, .. })) => return Err(failed_after_rows(error, kind.unwrap_or_default(), self.seen)),
                Some(Piece::Line(_)) => return Err(Failure::new(Kind::Reply, "a line of the answer is not one a reader writes")),
                None => {
                    if let Some(failure) = self.failed.take() {
                        return Err(failure);
                    }
                    if !self.more().await? {
                        return Err(Failure::new(Kind::Incomplete, format!("the reply ended before its last line, after {} rows: the answer is not whole", self.seen)));
                    }
                }
            }
        }
    }

    pub fn end(&self) -> Option<&End> {
        self.end.as_ref()
    }
}

/// What is known of an answer passed through as the reader sent it.
#[derive(Debug, Clone, Default)]
pub struct Passed {
    /// The reader's count of the rows, where it said one.
    pub row_count: Option<u64>,
    /// Whether the reader cut the answer, where it said.
    pub truncated: Option<bool>,
    pub stats: Option<String>,
    /// The rows of a CSV answer as this client counted them.
    pub counted: Option<u64>,
    pub bytes: u64,
}

/// The top level of one JSON object as it goes by: whether it says
/// `truncated`, and its `row_count`. Nothing is held of the object.
#[derive(Default)]
struct TopLevel {
    depth: u32,
    in_string: bool,
    escaped: bool,
    expects_key: bool,
    reading_key: bool,
    key: Vec<u8>,
    named: Vec<u8>,
    capturing: bool,
    scalar: Vec<u8>,
    truncated: Option<bool>,
    row_count: Option<u64>,
    /// The object was opened and closed: it is whole.
    closed: bool,
}

impl TopLevel {
    fn scalar_ends(&mut self) {
        self.capturing = false;
        match self.named.as_slice() {
            b"truncated" => self.truncated = Some(self.scalar == b"true"),
            b"row_count" => self.row_count = std::str::from_utf8(&self.scalar).ok().and_then(|text| text.parse().ok()),
            _ => {}
        }
    }

    fn feed(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if self.in_string {
                if self.escaped {
                    self.escaped = false;
                } else if byte == b'\\' {
                    self.escaped = true;
                } else if byte == b'"' {
                    self.in_string = false;
                    if self.reading_key {
                        self.reading_key = false;
                        self.named = std::mem::take(&mut self.key);
                    }
                    continue;
                }
                if self.reading_key && self.key.len() < 64 {
                    self.key.push(byte);
                }
                continue;
            }
            match byte {
                b'"' => {
                    self.in_string = true;
                    if self.depth == 1 && self.expects_key {
                        self.expects_key = false;
                        self.reading_key = true;
                        self.key.clear();
                    } else if self.depth == 1 {
                        self.capturing = false;
                    }
                }
                b'{' | b'[' => {
                    if self.depth == 1 {
                        self.capturing = false;
                    }
                    self.depth += 1;
                    if self.depth == 1 {
                        self.expects_key = true;
                    }
                }
                b'}' | b']' => {
                    if self.depth == 1 && self.capturing {
                        self.scalar_ends();
                    }
                    if self.depth == 1 {
                        self.closed = true;
                    }
                    self.depth = self.depth.saturating_sub(1);
                }
                b':' if self.depth == 1 => {
                    self.capturing = true;
                    self.scalar.clear();
                }
                b',' if self.depth == 1 => {
                    if self.capturing {
                        self.scalar_ends();
                    }
                    self.expects_key = true;
                }
                byte if byte.is_ascii_whitespace() => {}
                byte => {
                    if self.depth == 1 && self.capturing && self.scalar.len() < 32 {
                        self.scalar.push(byte);
                    }
                }
            }
        }
    }
}

/// The last line of lines of JSON as they go by. A line of rows is long and
/// is not held; the last line is short.
#[derive(Default)]
struct LastLine {
    line: Vec<u8>,
    over: bool,
    last: Option<Vec<u8>>,
}

impl LastLine {
    const HELD: usize = 64 * 1024;

    fn feed(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            match bytes.iter().position(|byte| *byte == b'\n') {
                Some(at) => {
                    self.take(&bytes[..at]);
                    if !self.line.iter().all(u8::is_ascii_whitespace) || self.over {
                        self.last = if self.over { None } else { Some(std::mem::take(&mut self.line)) };
                    }
                    self.line.clear();
                    self.over = false;
                    bytes = &bytes[at + 1..];
                }
                None => {
                    self.take(bytes);
                    break;
                }
            }
        }
    }

    fn take(&mut self, bytes: &[u8]) {
        if self.over || self.line.len() + bytes.len() > Self::HELD {
            self.over = true;
            self.line.clear();
        } else {
            self.line.extend_from_slice(bytes);
        }
    }

    fn ended(mut self) -> Option<Line> {
        if self.over {
            return None;
        }
        if !self.line.iter().all(u8::is_ascii_whitespace) {
            self.last = Some(std::mem::take(&mut self.line));
        }
        serde_json::from_slice(&self.last?).ok()
    }
}

/// The records of CSV as it goes by: its line ends that are not inside
/// quotes.
#[derive(Default)]
struct CsvRecords {
    in_quotes: bool,
    records: u64,
    open: bool,
}

impl CsvRecords {
    fn feed(&mut self, bytes: &[u8]) {
        let Some(last) = bytes.last() else { return };
        if !self.in_quotes && !bytes.contains(&b'"') {
            self.records += bytes.iter().filter(|byte| **byte == b'\n').count() as u64;
        } else {
            for &byte in bytes {
                match byte {
                    b'"' => self.in_quotes = !self.in_quotes,
                    b'\n' if !self.in_quotes => self.records += 1,
                    _ => {}
                }
            }
        }
        self.open = *last != b'\n' || self.in_quotes;
    }

    /// The rows: the records but for the first, which names the columns.
    fn rows(&self) -> u64 {
        (self.records + u64::from(self.open)).saturating_sub(1)
    }
}

/// The first and the last bytes of an Arrow stream or a Parquet file as it
/// goes by. Each form ends in a way of its own, so a reply that was ended
/// short and then closed as if it were whole (which HTTP alone cannot tell)
/// is still seen for what it is.
#[derive(Default)]
struct Ends {
    first: Vec<u8>,
    last: Vec<u8>,
}

impl Ends {
    const ARROW_END: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];
    const PARQUET: &'static [u8] = b"PAR1";

    fn feed(&mut self, bytes: &[u8]) {
        if self.first.len() < 4 {
            let take = (4 - self.first.len()).min(bytes.len());
            self.first.extend_from_slice(&bytes[..take]);
        }
        if bytes.len() >= 8 {
            self.last.clear();
            self.last.extend_from_slice(&bytes[bytes.len() - 8..]);
        } else {
            self.last.extend_from_slice(bytes);
            let over = self.last.len().saturating_sub(8);
            self.last.drain(..over);
        }
    }

    fn whole(&self, form: Form) -> bool {
        match form {
            Form::Arrow => self.last == Self::ARROW_END,
            Form::Parquet => self.first == Self::PARQUET && self.last.ends_with(Self::PARQUET) && self.last.len() == 8,
            _ => true,
        }
    }
}

enum Watch {
    Json(TopLevel),
    Ndjson(LastLine),
    Csv(CsvRecords),
    Binary(Ends),
}

/// Ask, and write the answer to `sink` in the form the reader sends it,
/// as it arrives. Nothing of it is held.
///
/// The answer is whole only if this returns `Ok`: lines of JSON by their
/// last line, the other forms by a reply that ended as HTTP ends one, and
/// beside that an object of JSON by its closing, an Arrow stream and a
/// Parquet file by the marks they end with. CSV has no end of its own.
pub async fn pass(client: &Client, asked: &Asked, form: Form, retries: u32, sink: &mut Sink) -> Result<Passed, Failure> {
    let trailers = !form.says_its_own_end();
    let mut reply = send(client, http::Method::POST, "/api/v1/sql", Some(form.accept()), Some(&asked.body()), trailers, retries).await?;
    if reply.content_type() != form.accept() {
        return Err(not_the_form(client, &reply, form.accept()));
    }
    let mut watch = match form {
        Form::Json => Watch::Json(TopLevel::default()),
        Form::Ndjson => Watch::Ndjson(LastLine::default()),
        Form::Csv => Watch::Csv(CsvRecords::default()),
        Form::Arrow | Form::Parquet => Watch::Binary(Ends::default()),
    };
    let mut passed = Passed::default();
    loop {
        let chunk = match reply.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(mut failure) => {
                if trailers && failure.kind == Kind::Incomplete {
                    failure.hint = Some(format!("{} bytes had arrived. The reader gave the question up after its first rows (its time, its memory, or a failure of its own), or the connection broke: this form has no place to say which. The same question with --format ndjson is told", passed.bytes));
                }
                return Err(failure);
            }
        };
        match &mut watch {
            Watch::Json(top) => top.feed(&chunk),
            Watch::Ndjson(last) => last.feed(&chunk),
            Watch::Csv(records) => records.feed(&chunk),
            Watch::Binary(ends) => ends.feed(&chunk),
        }
        passed.bytes += chunk.len() as u64;
        sink.write(&chunk)?;
    }
    match watch {
        Watch::Json(top) => {
            if !top.closed {
                return Err(Failure::new(Kind::Incomplete, "the reply ended before its JSON object did: the answer is not whole"));
            }
            passed.row_count = top.row_count;
            passed.truncated = top.truncated;
        }
        Watch::Ndjson(last) => match last.ended() {
            Some(Line { row_count: Some(row_count), truncated, stats, .. }) => {
                passed.row_count = Some(row_count);
                passed.truncated = Some(truncated.unwrap_or(false));
                passed.stats = stats.map(|stats| stats.get().to_string());
            }
            Some(Line { error: Some(error), kind, .. }) => return Err(failed_after_rows(error, kind.unwrap_or_default(), 0).hint("the reader gave the question up after its first rows: what was written is not the whole answer")),
            _ => return Err(Failure::new(Kind::Incomplete, "the reply ended before its last line: the answer is not whole")),
        },
        Watch::Csv(records) => passed.counted = Some(records.rows()),
        Watch::Binary(ends) => {
            if !ends.whole(form) {
                let what = if form == Form::Arrow { "an Arrow stream ends with its own mark" } else { "a Parquet file begins and ends with its own mark" };
                return Err(Failure::new(Kind::Incomplete, format!("the reply ended as if whole, and what arrived is not: {what}, and it is not there")).hint("something between here and the reader ended the reply short and did not say so"));
            }
        }
    }
    if trailers {
        passed.row_count = reply.trailer("siglake-row-count").and_then(|count| count.trim().parse().ok()).or(passed.row_count);
        passed.truncated = reply.trailer("siglake-truncated").map(|truncated| truncated.trim() == "true");
        passed.stats = reply.trailer("siglake-stats").map(str::to_string);
    }
    Ok(passed)
}

#[derive(Debug, Clone, Deserialize, serde::Serialize, PartialEq, Eq)]
pub struct TableName {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
}

#[derive(Deserialize)]
struct Tables {
    tables: Vec<TableName>,
}

/// The tables a question with this token may name, and the reader's reply as it sent it.
pub async fn tables(client: &Client, retries: u32) -> Result<(Vec<TableName>, Vec<u8>), Failure> {
    let mut reply = send(client, http::Method::GET, "/api/v1/tables", Some("application/json"), None, false, retries).await?;
    let body = reply.collect(64 * 1024 * 1024).await?.ok_or_else(|| Failure::new(Kind::Reply, "the list of tables is longer than 64 MiB"))?;
    let tables: Tables = serde_json::from_slice(&body).map_err(|_| not_the_form(client, &reply, "a list of tables"))?;
    Ok((tables.tables, body))
}

/// Which attributes a table has, or which values stand under one, as a
/// reader tells them: each as it is written there.
#[derive(Deserialize)]
pub struct Attributes {
    #[serde(alias = "values")]
    pub keys: Vec<Box<RawValue>>,
    pub truncated: bool,
    pub complete: bool,
    /// What made the list incomplete, a line for each.
    pub incomplete: Vec<Box<RawValue>>,
    pub complete_since: Option<String>,
    /// The times of the first and the last row of what the list is told
    /// from.
    pub first_time: Option<String>,
    pub last_time: Option<String>,
    pub stats: Option<Box<RawValue>>,
}

/// The keys of a table's attributes, or with a `key` in `body` the values
/// under it. A reply longer than `most` bytes is not held.
pub async fn attributes(client: &Client, body: &serde_json::Map<String, serde_json::Value>, retries: u32, most: usize) -> Result<Attributes, Failure> {
    let path = if body.contains_key("key") { "/api/v1/attributes/values" } else { "/api/v1/attributes" };
    let mut reply = send(client, http::Method::POST, path, Some("application/json"), Some(&serde_json::to_vec(body).unwrap_or_default()), false, retries).await?;
    let told = reply.collect(most).await?.ok_or_else(|| Failure::new(Kind::Reply, format!("the list is longer than {most} bytes")))?;
    serde_json::from_slice(&told).map_err(|_| not_the_form(client, &reply, "a list of attributes"))
}

/// How long a table keeps its rows, as the table says it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct Kept {
    /// 0 is for ever; `None` where the table does not say.
    #[serde(deserialize_with = "Option::deserialize")]
    pub retention_seconds: Option<u64>,
}

impl Kept {
    pub fn words(self) -> String {
        const EACH: [(u64, &str); 4] = [(86_400, "day"), (3_600, "hour"), (60, "minute"), (1, "second")];
        match self.retention_seconds {
            None => "the table does not say how long it keeps its rows: as long as the program that keeps it is told".into(),
            Some(0) => "the table keeps its rows for ever".into(),
            Some(seconds) => {
                // In the largest unit that says it whole.
                let (of, unit) = EACH.into_iter().find(|(of, _)| seconds % of == 0).unwrap_or((1, "second"));
                format!("the table keeps its rows for {} {unit}{}", seconds / of, if seconds == of { "" } else { "s" })
            }
        }
    }
}

/// How long `table` keeps its rows. A reader before 1.0.3 has no such
/// address, and its reply is a failure like another.
pub async fn kept(client: &Client, table: &str, retries: u32) -> Result<Kept, Failure> {
    let mut reply = send(client, http::Method::GET, &format!("/api/v1/tables/{}", in_a_path(table)), Some("application/json"), None, false, retries).await?;
    let body = reply.collect(MOST_REFUSAL).await?.unwrap_or_default();
    serde_json::from_slice(&body).map_err(|_| not_the_form(client, &reply, "a table"))
}

/// A question's plan, as text. It reads no row.
pub async fn explain(client: &Client, asked: &Asked, retries: u32) -> Result<String, Failure> {
    let mut reply = send(client, http::Method::POST, "/api/v1/explain", Some("text/plain"), Some(&asked.body()), false, retries).await?;
    if reply.content_type() != "text/plain" {
        return Err(not_the_form(client, &reply, "a plan as text"));
    }
    let body = reply.collect(64 * 1024 * 1024).await?.ok_or_else(|| Failure::new(Kind::Reply, "the plan is longer than 64 MiB"))?;
    String::from_utf8(body).map_err(|_| Failure::new(Kind::Reply, "the plan is not text"))
}

/// A question's plan, of which `most` bytes at the most are read and held:
/// the plan's first bytes, and whether they are the whole of it.
pub async fn explain_first(client: &Client, asked: &Asked, retries: u32, most: usize) -> Result<(String, bool), Failure> {
    let mut reply = send(client, http::Method::POST, "/api/v1/explain", Some("text/plain"), Some(&asked.body()), false, retries).await?;
    if reply.content_type() != "text/plain" {
        return Err(not_the_form(client, &reply, "a plan as text"));
    }
    let mut plan: Vec<u8> = Vec::new();
    let mut whole = true;
    while let Some(chunk) = reply.chunk().await? {
        let room = most - plan.len();
        if chunk.len() > room {
            plan.extend_from_slice(&chunk[..room]);
            whole = false;
            break;
        }
        plan.extend_from_slice(&chunk);
    }
    match String::from_utf8(plan) {
        Ok(plan) => Ok((plan, whole)),
        // Cut inside a character: the plan to the character before.
        Err(cut) if !whole && cut.utf8_error().error_len().is_none() => {
            let to = cut.utf8_error().valid_up_to();
            let mut plan = cut.into_bytes();
            plan.truncate(to);
            Ok((String::from_utf8(plan).unwrap_or_default(), false))
        }
        Err(_) => Err(Failure::new(Kind::Reply, "the plan is not text")),
    }
}

/// The most characters shown of what answers at `/readyz` in place of `ok`.
pub const READY_WORDS: usize = 160;

/// Whether the reader says it is ready, and its words when it is not.
///
/// A reader says why it is not ready in plain text, and so may a gateway
/// in front of one that is away: nothing tells the two apart, so only a
/// short piece of the words is given, their first.
pub async fn ready(client: &Client) -> Result<Result<(), String>, Failure> {
    let mut reply = client.send(http::Method::GET, "/readyz", None, None, false).await?;
    let status = reply.status;
    let body = reply.first(4096).await;
    let text = String::from_utf8_lossy(&body);
    let words = text.trim();
    match status {
        200 if words == "ok" => Ok(Ok(())),
        503 if reply.content_type() == "text/plain" => Ok(Err(if words.chars().count() > READY_WORDS { format!("{}…", words.chars().take(READY_WORDS).collect::<String>()) } else { words.to_string() })),
        _ => Err(Failure::new(Kind::Reply, format!("HTTP {status} from {}/readyz, and not as a reader says whether it is ready", client.target.url())).status(status).hint("is the address a siglake reader's?")),
    }
}

/// Whether what the reader says after a reply arrives here: a question of
/// one row is asked as CSV, and the reply's trailers looked for. `None`
/// when the question could not be asked. A reader says them to every asker
/// who takes them, so `Some(false)` is something on the way that drops them.
pub async fn trailers_arrive(client: &Client) -> Option<bool> {
    let asked = Asked { query: "select 1 as one".into(), values: Vec::new(), max_rows: Some(1), timeout: Some(Duration::from_secs(10)) };
    let mut reply = send(client, http::Method::POST, "/api/v1/sql", Some(Form::Csv.accept()), Some(&asked.body()), true, 0).await.ok()?;
    if reply.content_type() != Form::Csv.accept() {
        return None;
    }
    while reply.chunk().await.ok()?.is_some() {}
    Some(reply.trailer("siglake-row-count").is_some())
}

/// The release the reader says it is, and the commit it was built at where
/// it says one.
///
/// A reader from 1.0.1 says both at `GET /api/v1/version`, which is open as
/// `/readyz` is. A reader of 1.0.0 has no such path (404), and says them
/// only at `/metrics` (`siglake_query_build_info`), which is then asked.
pub async fn release(client: &Client) -> Option<(String, Option<String>)> {
    // A release is a few characters, and no more is taken for one.
    let short = |word: &str| word.chars().take(64).collect::<String>();
    let mut reply = client.send(http::Method::GET, "/api/v1/version", Some("application/json"), None, false).await.ok()?;
    if reply.status == 200 {
        #[derive(Deserialize)]
        struct Version {
            version: String,
            commit: Option<String>,
        }
        let body = reply.collect(64 * 1024).await.ok()??;
        let said: Version = serde_json::from_slice(&body).ok()?;
        return Some((short(&said.version), said.commit.filter(|commit| !commit.is_empty()).map(|commit| short(&commit))));
    }
    if reply.status != 404 {
        return None;
    }
    drop(reply);
    let mut reply = client.send(http::Method::GET, "/metrics", None, None, false).await.ok()?;
    if reply.status != 200 {
        return None;
    }
    let body = reply.collect(16 * 1024 * 1024).await.ok()??;
    let text = String::from_utf8_lossy(&body);
    let line = text.lines().find(|line| line.starts_with("siglake_query_build_info{"))?;
    let label = |name: &str| {
        let from = line.find(&format!("{name}=\""))? + name.len() + 2;
        let to = line[from..].find('"')? + from;
        Some(short(&line[from..to]))
    };
    Some((label("version")?, label("commit").filter(|commit| !commit.is_empty())))
}

/// A table's name as SQL says it whatever its letters: each part between
/// double quotes.
pub fn quoted(table: &str) -> String {
    table.split('.').map(|part| format!("\"{}\"", part.replace('"', "\"\""))).collect::<Vec<_>>().join(".")
}

/// A name as one part of a request's path: every byte that a path may have
/// a use for is said by its number, so that `/`, a space, `%` and `?` are the
/// name's own.
pub fn in_a_path(name: &str) -> String {
    let said = |byte: u8| match byte {
        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => char::from(byte).to_string(),
        byte => format!("%{byte:02X}"),
    };
    name.bytes().map(said).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_one_part_of_a_path_whatever_its_letters() {
        for (name, said) in [("acme.logs", "acme.logs"), ("a/b", "a%2Fb"), ("a b", "a%20b"), ("50%", "50%25"), ("who?", "who%3F"), ("a#b\r\n", "a%23b%0D%0A"), ("stra\u{df}e", "stra%C3%9Fe"), ("", "")] {
            assert_eq!(in_a_path(name), said);
        }
    }

    #[test]
    fn how_long_rows_are_kept_is_said_in_the_largest_unit_that_says_it() {
        for (seconds, said) in [("null", "does not say"), ("0", "for ever"), ("1", "for 1 second"), ("90", "for 90 seconds"), ("3600", "for 1 hour"), ("86400", "for 1 day"), ("2592000", "for 30 days"), ("93600", "for 26 hours")] {
            let kept: Kept = serde_json::from_str(&format!(r#"{{"name": "acme.logs", "retention_seconds": {seconds}}}"#)).unwrap();
            assert!(kept.words().contains(said), "{seconds}: {}", kept.words());
        }
        assert!(serde_json::from_str::<Kept>("{}").is_err(), "a reply that does not say is not one that says there is no word");
    }

    /// The rows and the other lines that bytes fed in these parts come to.
    fn split(parts: &[&[u8]]) -> Result<(Vec<String>, Vec<String>), Failure> {
        let mut splitter = Splitter::new(MOST_HELD);
        let mut pieces = VecDeque::new();
        for part in parts {
            splitter.feed(part, &mut pieces)?;
        }
        splitter.finish(&mut pieces)?;
        let (mut rows, mut lines) = (Vec::new(), Vec::new());
        for piece in pieces {
            match piece {
                Piece::Rows(some) => rows.extend(some.iter().map(|row| {
                    let mut cells: Vec<String> = row.iter().map(|(key, value)| format!("{key}={}", value.get())).collect();
                    cells.sort();
                    cells.join(";")
                })),
                Piece::Line(line) => lines.push(match line {
                    Line { columns: Some(columns), .. } => format!("columns {}", columns.join(",")),
                    Line { row_count: Some(count), truncated, .. } => format!("end {count} {truncated:?}"),
                    Line { error: Some(error), kind, .. } => format!("error {error} {kind:?}"),
                    Line { rows: Some(rows), .. } => format!("rows held whole: {}", rows.len()),
                    _ => "other".to_string(),
                }),
            }
        }
        Ok((rows, lines))
    }

    #[test]
    fn lines_of_rows_are_taken_apart_a_row_at_a_time_wherever_the_bytes_break() {
        let answer = concat!(
            "{\"columns\":[\"a\",\"b\",\"c\"]}\n",
            "{\"rows\":[{\"a\":1,\"b\":\"x\"},{\"a\":18446744073709551615,\"b\":\"a } brace, a ] bracket, a \\\" quote, a \\\\\",\"c\":{\"k\":[1,{\"n\":null}],\"}\":\"{\"}},{}]}\n",
            "{\"rows\":[]}\n",
            "\n",
            "{ \"rows\" : [ {\"a\":2.50} , {\"b\":\"\u{65e5}\u{672c}\\u00e9\\n\"} ] }\n",
            "{\"rows\":[{\"a\":3}],\"later\":{\"key\":[1,2]}}\n",
            "{\"row_count\":6,\"truncated\":true,\"stats\":{\"elapsed_ms\":1.5}}\n",
        )
        .as_bytes();
        let whole = split(&[answer]).unwrap();
        assert_eq!(
            whole.0,
            vec![
                "a=1;b=\"x\"".to_string(),
                "a=18446744073709551615;b=\"a } brace, a ] bracket, a \\\" quote, a \\\\\";c={\"k\":[1,{\"n\":null}],\"}\":\"{\"}".to_string(),
                "".to_string(),
                "a=2.50".to_string(),
                "b=\"\u{65e5}\u{672c}\\u00e9\\n\"".to_string(),
                "a=3".to_string(),
            ],
            "each value is the reader's own bytes"
        );
        assert_eq!(whole.1, vec!["columns a,b,c".to_string(), "end 6 Some(true)".to_string()]);
        // A byte at a time, and broken in two at every place.
        let bytes: Vec<&[u8]> = answer.chunks(1).collect();
        assert_eq!(split(&bytes).unwrap(), whole);
        for at in 0..answer.len() {
            assert_eq!(split(&[&answer[..at], &answer[at..]]).unwrap(), whole, "broken at {at}");
        }
        for size in [2, 3, 7, 16, 61] {
            let parts: Vec<&[u8]> = answer.chunks(size).collect();
            assert_eq!(split(&parts).unwrap(), whole, "in parts of {size}");
        }
    }

    #[test]
    fn a_line_of_rows_written_another_way_is_read_whole_and_what_is_not_a_readers_is_refused() {
        // A key before the rows: not this release's reader, and still its rows.
        let (rows, lines) = split(&[b"{\"batch\":1,\"rows\":[{\"a\":1},{\"a\":2}]}\n{\"error\":\"gave up\",\"kind\":\"time\"}"]).unwrap();
        assert!(rows.is_empty());
        assert_eq!(lines, vec!["rows held whole: 2".to_string(), "error gave up Some(\"time\")".to_string()], "and a last line without its end is a line");
        // A reply that ends inside a line of rows gives the rows that were whole, and no last line.
        let (rows, lines) = split(&[b"{\"columns\":[\"a\"]}\n{\"rows\":[{\"a\":1},{\"a\":2},{\"a\""]).unwrap();
        assert_eq!((rows.len(), lines.len()), (2, 1));
        for wrong in [&b"{\"rows\":[1,2]}\n"[..], b"{\"rows\":[{\"a\":1}\n,{\"a\":2}]}\n", b"{\"rows\":[{\"a\":\n1}]}\n", b"{\"rows\":[{\"a\":}]}\n", b"<html>\n", b"{\"rows\":[{\"a\":1}{\"a\"}]}\n"] {
            let failure = split(&[wrong]).unwrap_err();
            assert_eq!(failure.kind, Kind::Reply, "{:?}", String::from_utf8_lossy(wrong));
        }
    }

    #[test]
    fn what_is_held_of_a_line_and_of_a_row_has_a_most() {
        let mut splitter = Splitter::new(32);
        let mut pieces = VecDeque::new();
        // White space before a line is no part of it, however much there is.
        splitter.feed(&[b' '; 4096], &mut pieces).unwrap();
        splitter.feed(b"\t\r", &mut pieces).unwrap();
        assert!(splitter.line.is_empty() && splitter.row.is_empty());
        splitter.feed(b"{\"columns\":[\"a\"]}\n", &mut pieces).unwrap();
        assert_eq!(pieces.len(), 1);
        // A row within the most, and one past it.
        splitter.feed(b"{\"rows\":[{\"a\":\"twenty-four bytes\"},", &mut pieces).unwrap();
        assert_eq!(pieces.len(), 2);
        let failure = splitter.feed(b"{\"a\":\"0123456789012345678901234567890123456789", &mut pieces).unwrap_err();
        assert_eq!(failure.kind, Kind::Reply);
        assert!(failure.message.contains("a row of the answer is longer than 32 bytes"), "{failure:?}");
        assert!(splitter.row_over && splitter.row.capacity() == 0, "and nothing of it is kept");

        // A line that is not rows, past the most; and one whose first bytes are white space without end.
        let spaces = [b"{".as_slice(), &[b' '; 64]].concat();
        for long in [&b"{\"columns\":[\"0123456789\",\"0123456789\",\"0123456789\"]}\n"[..], &spaces[..]] {
            let mut splitter = Splitter::new(32);
            let failure = splitter.feed(long, &mut VecDeque::new()).unwrap_err();
            assert_eq!(failure.kind, Kind::Reply);
            assert!(failure.message.contains("a line of the answer is longer than 32 bytes") && !splitter.row_over, "{failure:?}");
            assert_eq!(splitter.line.capacity(), 0);
        }
        // The same a byte at a time.
        let mut splitter = Splitter::new(32);
        let mut pieces = VecDeque::new();
        let fed: Result<Vec<()>, Failure> = b"{\"error\":\"0123456789012345678901234567890123456789\"}".chunks(1).map(|byte| splitter.feed(byte, &mut pieces)).collect();
        assert_eq!(fed.unwrap_err().kind, Kind::Reply);
    }

    #[test]
    fn the_ends_of_an_arrow_stream_and_of_a_parquet_file() {
        let fed = |parts: &[&[u8]]| {
            let mut ends = Ends::default();
            for part in parts {
                ends.feed(part);
            }
            ends
        };
        assert!(fed(&[b"schema, batches", &Ends::ARROW_END]).whole(Form::Arrow));
        assert!(fed(&[b"schema", &[0xff, 0xff, 0xff], &[0xff, 0, 0], &[0, 0]]).whole(Form::Arrow), "the mark in pieces");
        assert!(!fed(&[b"schema, batches"]).whole(Form::Arrow));
        assert!(!fed(&[&Ends::ARROW_END, b"x"]).whole(Form::Arrow));
        assert!(!fed(&[]).whole(Form::Arrow));
        assert!(fed(&[b"PA", b"R1 groups footer PA", b"R1"]).whole(Form::Parquet));
        assert!(!fed(&[b"PAR1 groups"]).whole(Form::Parquet));
        assert!(!fed(&[b"PAR1"]).whole(Form::Parquet), "the one mark is not both");
        assert!(!fed(&[b"groups footer PAR1"]).whole(Form::Parquet));
        assert!(fed(&[b"anything"]).whole(Form::Csv));
    }

    #[test]
    fn a_question_is_the_three_keys_and_no_other() {
        let asked = Asked { query: "select 1".into(), values: Vec::new(), max_rows: Some(0), timeout: Some(Duration::from_millis(1500)) };
        let body: serde_json::Value = serde_json::from_slice(&asked.body()).unwrap();
        assert_eq!(body, serde_json::json!({"query": "select 1", "max_rows": 0, "timeout_ms": 1500}));
        let bare = Asked { query: "select \"a\"\n".into(), values: Vec::new(), max_rows: None, timeout: None };
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&bare.body()).unwrap(), serde_json::json!({"query": "select \"a\"\n"}));
        let short = Asked { query: "x".into(), values: Vec::new(), max_rows: None, timeout: Some(Duration::from_micros(10)) };
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&short.body()).unwrap()["timeout_ms"], 1, "the reader takes no 0");
    }

    #[test]
    fn the_top_of_a_json_answer_is_read_as_it_goes_by() {
        let answer = br#"{"columns":["a","truncated"],"row_count":2,"rows":[{"a":"\"truncated\":true","truncated":false},{"m":{"truncated":true,"row_count":9}}],"stats":{"elapsed_ms":1.5,"truncated":true},"truncated":true}"#;
        for piece in [1, 2, 3, 7, answer.len()] {
            let mut top = TopLevel::default();
            for chunk in answer.chunks(piece) {
                top.feed(chunk);
            }
            assert_eq!((top.row_count, top.truncated), (Some(2), Some(true)), "in pieces of {piece}");
        }
        let mut spaced = TopLevel::default();
        spaced.feed(b"{ \"truncated\" : false ,\n \"row_count\" : 12 }\n");
        assert_eq!((spaced.row_count, spaced.truncated), (Some(12), Some(false)));
        let mut none = TopLevel::default();
        none.feed(br#"{"rows":[{"truncated":true}]}"#);
        assert_eq!((none.row_count, none.truncated), (None, None));
    }

    #[test]
    fn the_last_line_is_kept_and_long_lines_are_not() {
        let mut lines = LastLine::default();
        lines.feed(b"{\"columns\":[\"a\"]}\n{\"rows\":[");
        lines.feed(&vec![b'x'; 200_000]);
        lines.feed(b"]}\n{\"row_count\":3,\"trun");
        // Whatever the reader says of answering is handed on as it said it, what this client does not know among it.
        lines.feed(b"cated\":true,\"stats\":{\"elapsed_ms\":2,\"one_reader\":\"few_indexes\",\"indexes_to_ask\":14}}\n");
        let end = lines.ended().unwrap();
        assert_eq!((end.row_count, end.truncated, end.stats.unwrap().get()), (Some(3), Some(true), "{\"elapsed_ms\":2,\"one_reader\":\"few_indexes\",\"indexes_to_ask\":14}"));

        let mut failed = LastLine::default();
        failed.feed(b"{\"columns\":[\"a\"]}\n{\"error\":\"out of time\",\"kind\":\"time\"}");
        let end = failed.ended().unwrap();
        assert_eq!((end.error.as_deref(), end.kind.as_deref()), (Some("out of time"), Some("time")));

        let mut cut = LastLine::default();
        cut.feed(b"{\"columns\":[\"a\"]}\n{\"rows\":[");
        cut.feed(&vec![b'x'; 200_000]);
        assert!(cut.ended().is_none(), "a reply that ends inside its rows has no last line");
        let mut after_rows = LastLine::default();
        after_rows.feed(b"{\"columns\":[\"a\"]}\n{\"rows\":[{\"a\":1}]}\n");
        let end = after_rows.ended().unwrap();
        assert!(end.row_count.is_none() && end.rows.is_some(), "and one that ends after a line of rows has rows for its last");
    }

    #[test]
    fn csv_rows_are_counted_through_quotes() {
        let csv = b"a,b\n1,\"two\nlines\"\n,\n\"q\"\"uote\",\"\"\n\n";
        for piece in [1, 2, 5, csv.len()] {
            let mut records = CsvRecords::default();
            for chunk in csv.chunks(piece) {
                records.feed(chunk);
            }
            assert_eq!(records.rows(), 4, "in pieces of {piece}");
        }
        let mut open = CsvRecords::default();
        open.feed(b"a\n1\n2");
        assert_eq!(open.rows(), 2, "a last row without its line end is a row");
        let mut only = CsvRecords::default();
        only.feed(b"a,b\n");
        assert_eq!(only.rows(), 0);
        assert_eq!(CsvRecords::default().rows(), 0);
    }

    #[test]
    fn a_table_is_named_between_quotes() {
        assert_eq!(quoted("acme.logs"), "\"acme\".\"logs\"");
        assert_eq!(quoted("logs"), "\"logs\"");
        assert_eq!(quoted("my-ws.Audit\"x"), "\"my-ws\".\"Audit\"\"x\"");
    }
}
