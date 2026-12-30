//! A catalog: where a table's current metadata is, kept outside the table.
//!
//! A table by itself needs none. Its directory is its catalog, and a commit
//! is a create-if-absent put of the next metadata version (see
//! [`crate::iceberg`]). A catalog keeps, for a table known by a name, the
//! location of its current metadata file, and a commit is the swap of that
//! location for the next, made only if it is still the one the committer
//! built on. Other engines find the table there by its name, and commit to
//! it by the same swap.
//!
//! The first catalog is a Postgres database holding the two tables that
//! Iceberg's JDBC catalog keeps, as pyiceberg's SQL catalog and
//! iceberg-rust's do: `iceberg_tables`, a row a table, and
//! `iceberg_namespace_properties`. A table written through it is one those
//! engines open by name. The rest of the program asks three things of a
//! catalog (where a table's metadata is, the swap, and the tables of a
//! namespace), so that another store can stand behind them; a catalog held
//! in memory does, for tests and for a program run by itself.
//!
//! A catalog also says which writer keeps a table for now (the one that
//! does its merges and upkeep, see [`crate::iceberg::Table::keep_as`]), in a
//! table of its own, `siglake_keepers`: by the table's own directory that is
//! a property of the table, and every renewal of it a new metadata version.
//!
//! Under a catalog a metadata file is named as Iceberg's catalogs name it,
//! `metadata/<version>-<uuid>.metadata.json`: two committers trying for one
//! version write two files, and the swap says which of them the table is.
//!
//! A program is given its catalog by the environment, so that every one of
//! them reads the same: `SIGLAKE_CATALOG`, a `postgres://` URL, and
//! optionally `SIGLAKE_CATALOG_TABLE`, the table's `namespace.name`, which is
//! otherwise `default.` and the last part of the table's location. A URL
//! that says `sslmode=require` is reached over TLS, with the server's
//! certificate checked against the machine's authorities and those of the
//! file `SIGLAKE_CATALOG_CA` names, which is how a database whose
//! certificate is signed by its provider's own authority is reached.
//! `SIGLAKE_CATALOG_LOCK_SECS` is how long a statement waits there for what
//! another session has locked ([`LOCK_WAIT`]).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use clap::{Args, Subcommand};
use serde_json::json;
use tokio::sync::{OwnedSemaphorePermit, RwLock, Semaphore};
use tokio_postgres::error::{Severity, SqlState};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use object_store::ObjectStoreExt;

use crate::sink::{SinkSpec, Store};

/// The name every table and namespace row is kept under: one database may
/// hold several catalogs.
pub const CATALOG_NAME: &str = "siglake";

/// A table's name in a catalog.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableName {
    pub namespace: String,
    pub table: String,
}

impl TableName {
    /// `namespace.name`; the namespace may itself have dots.
    pub fn parse(name: &str) -> Result<TableName> {
        match name.rsplit_once('.') {
            Some((namespace, table)) if !namespace.is_empty() && !table.is_empty() => Ok(TableName { namespace: namespace.to_string(), table: table.to_string() }),
            _ => bail!("a table in a catalog is named namespace.name, not {name:?}"),
        }
    }

    /// The name a table has when none is given: `default.` and the last
    /// part of its location.
    pub fn of_location(url: &str) -> Result<TableName> {
        let last = url.trim_end_matches('/').rsplit('/').next().unwrap_or_default();
        let table: String = last.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' }).collect();
        if table.is_empty() {
            bail!("the location {url} has no last part to name its table by");
        }
        Ok(TableName { namespace: "default".to_string(), table })
    }
}

impl std::fmt::Display for TableName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.namespace, self.table)
    }
}

/// The location of the table whose current metadata is at `metadata`: what
/// the file is under the `metadata/` of.
pub fn location_of(metadata: &str) -> Option<&str> {
    let (location, file) = metadata.rsplit_once("/metadata/")?;
    (!location.is_empty() && !file.contains('/')).then_some(location)
}

/// Where the table the catalog keeps as `table` is, for a program that is
/// told a table by its name and not by its location. Asked on a runtime of
/// its own, for callers that have none yet: not for one that runs on one.
pub fn located(catalog: &Catalog, table: &TableName) -> Result<String> {
    let asking = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    let Some(metadata) = asking.block_on(catalog.current(table))? else { bail!("the catalog at {} has no table {table}", catalog.place()) };
    match location_of(&metadata) {
        Some(location) => Ok(location.to_string()),
        None => bail!("the catalog names {metadata} for {table}, which is under no table's metadata/"),
    }
}

/// Where a table's current metadata is, and the version its name says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct At {
    pub version: u64,
    pub location: String,
}

/// The version a metadata file's name says: 12 for
/// `00012-<uuid>.metadata.json`, and for `v12.metadata.json`.
pub fn version_of(location: &str) -> Option<u64> {
    let name = location.rsplit('/').next()?.strip_suffix(".metadata.json")?;
    match name.strip_prefix('v') {
        Some(digits) => digits.parse().ok(),
        None => {
            let (digits, id) = name.split_once('-')?;
            uuid::Uuid::parse_str(id).ok()?;
            digits.parse().ok()
        }
    }
}

/// A name for the metadata file of `version` that no other attempt at it
/// has, relative to the table's location.
pub fn metadata_name(version: u64) -> String {
    format!("metadata/{version:05}-{}.metadata.json", uuid::Uuid::now_v7())
}

enum Kept {
    /// A Postgres database. The connection is made when first needed and
    /// again when it is lost.
    Postgres { url: String, client: RwLock<Option<Arc<Connection>>>, lock_wait: Duration },
    Memory { tables: Mutex<HashMap<TableName, String>>, keepers: Mutex<HashMap<TableName, (String, i64)>>, compactors: Mutex<HashMap<(String, String), i64>>, away: std::sync::atomic::AtomicBool },
}

fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

/// The catalog could not be reached. Nothing is said by that of any table,
/// and it may be otherwise in a moment: who asked is to ask again.
#[derive(Debug)]
pub struct Away(String);

impl Away {
    /// For what was said of it, where that is all that is carried on.
    pub fn said(what: impl Into<String>) -> Away {
        Away(what.into())
    }
}

impl std::fmt::Display for Away {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Away {}

/// Whether `err` is of the catalog being away, or was caused by it: its
/// database not reached, the connection to it lost, the database stopping
/// or starting, or a statement ended there because it waited for too long
/// ([`waited_out`]). Not what the URL says wrongly, who it says we are, or
/// what else the database answers.
pub fn away(err: &anyhow::Error) -> bool {
    let lost = |of: &tokio_postgres::Error| {
        of.is_closed()
            || std::error::Error::source(of).is_some_and(|cause| cause.is::<std::io::Error>())
            || of.code().is_some_and(|state| matches!(state.code(), "57P01" | "57P02" | "57P03"))
    };
    waited_out(err) || err.chain().any(|cause| cause.is::<Away>() || cause.downcast_ref::<tokio_postgres::Error>().is_some_and(lost))
}

/// Whether `err` is of a statement that the catalog's database ended before
/// it was done, since it had waited for as long as it may ([`LOCK_WAIT`]):
/// nothing of it was done, and it is asked again.
pub fn waited_out(err: &anyhow::Error) -> bool {
    ended_for(err).is_some()
}

/// The same, with what it was ended for: a lock of another session's, or all
/// that it waited for together.
fn ended_for(err: &anyhow::Error) -> Option<&SqlState> {
    let codes = err.chain().filter_map(|cause| cause.downcast_ref::<tokio_postgres::Error>()?.code());
    codes.into_iter().find(|code| [&SqlState::LOCK_NOT_AVAILABLE, &SqlState::QUERY_CANCELED].contains(code))
}

/// Said of a swap that was never sent: there was no connection for it.
#[derive(Debug)]
struct NotSent;

impl std::fmt::Display for NotSent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the swap was not sent")
    }
}

/// Whether a swap that failed with `err` may have been made all the same.
/// Not where there was no connection to send it over, nor where the
/// database answered that it was not: that it takes no changes for now, or
/// none from this program, that it has no room, that the row was held for
/// too long. It may have been where no answer came, and where the answer is
/// one that can come after the change was made ([`says_no`]).
pub fn may_have_been_made(err: &anyhow::Error) -> bool {
    let answered = |of: &tokio_postgres::Error| of.as_db_error().is_some_and(|said| says_no(said.parsed_severity(), said.code().code()));
    !err.is::<NotSent>() && !err.chain().any(|cause| cause.downcast_ref::<tokio_postgres::Error>().is_some_and(answered))
}

/// Whether what a database answers a statement with, by how grave it calls
/// it and by its code, says that the statement was not done. Of an error it
/// does: the database has taken back what the statement did before it says
/// so. Not of what ends the connection or the database itself: one that
/// cannot write its own log as it makes the change gives the code of a full
/// disk or of a permission, and may find the change made when it is back.
/// Nor where the answer does not say how grave it is. And of the errors not
/// those of a connection that broke (class 08), of a database that is
/// stopping (57P) or in which something broke (58, XX), and the one that
/// says that it is not known (40003): a go-between that lost its database
/// answers with such errors too.
fn says_no(severity: Option<Severity>, state: &str) -> bool {
    severity == Some(Severity::Error) && state != "40003" && !["08", "57P", "58", "XX"].iter().any(|class| state.starts_with(class))
}

/// A catalog of tables.
pub struct Catalog {
    kept: Kept,
    /// When a try to connect to its database last ran out of time.
    silent: Mutex<Option<std::time::Instant>>,
    /// The places of the changes that wait for a lock ([`ASIDE`]).
    aside: Arc<Semaphore>,
    #[cfg(test)]
    lost: Mutex<Option<Arc<LostAnswer>>>,
    /// Swaps that wait in the database, see [`Fate::Late`].
    #[cfg(test)]
    late: Mutex<Vec<(TableName, Option<String>, String)>>,
    /// How often it was asked where a table is, and for a swap.
    #[cfg(test)]
    pub(crate) asked: std::sync::atomic::AtomicU64,
    /// What it answers for now when it is asked where a table is, see
    /// [`Catalog::answer_with`].
    #[cfg(test)]
    behind: Mutex<Option<String>>,
    /// The swaps sent to it, answered or not.
    #[cfg(test)]
    pub(crate) sent: std::sync::atomic::AtomicU64,
}

/// What became of a swap whose answer was lost.
#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) enum Fate {
    /// It was done.
    #[default]
    Done,
    /// It never came to the catalog.
    NotDone,
    /// It waits there, as behind another's lock, and is done right before
    /// the next that anybody asks for.
    Late,
    /// It waits there as well, and behind those that wait already: none of
    /// them is done for it.
    Queued,
    /// It was never sent: the question of where the table is, which comes
    /// before it, did not come to the catalog. So many questions are
    /// answered first.
    NotAsked(u32),
}

/// For tests: an answer that does not come. What was asked is done, or what
/// `fate` says, and whoever asked is told, when the test says so, that the
/// connection was lost: between the two the test does what others do
/// meanwhile.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct LostAnswer {
    fate: Fate,
    /// The questions answered before the one that is not.
    answered: std::sync::atomic::AtomicU32,
    done: tokio::sync::Notify,
    over: tokio::sync::Notify,
}

#[cfg(test)]
impl LostAnswer {
    pub(crate) fn of(fate: Fate) -> LostAnswer {
        LostAnswer { fate, ..Default::default() }
    }

    /// In the place of the answer: what was asked is done, and this is what
    /// is said of it once the test has had its time.
    pub(crate) async fn instead(&self) -> Away {
        self.done.notify_one();
        self.over.notified().await;
        Away::said("the connection was lost before the answer came")
    }

    /// Until what was asked is done.
    pub(crate) async fn done(&self) {
        self.done.notified().await
    }

    pub(crate) fn fate(&self) -> Fate {
        self.fate
    }

    /// Whether a question of where a table is, asked now, is the one that is
    /// not answered.
    fn is_of_this_question(&self) -> bool {
        matches!(self.fate, Fate::NotAsked(before) if self.answered.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == before)
    }

    /// Whoever waits for the answer waits no longer.
    pub(crate) fn over(&self) {
        self.over.notify_one()
    }
}

/// How long the database may take over a connection, and over an answer
/// once it is asked. A database that refuses is known at once. One that
/// takes a connection and says nothing, or whose answers stop coming, as
/// behind a network that drops what it is sent, is known by the clock
/// alone: past these the connection is let go and whoever asked is told
/// the catalog is away ([`Away`]), which every one of them knows what to do
/// about. What a catalog is asked is a row by its key, answered in
/// milliseconds.
const CONNECT_WITHIN: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 5 });
const ANSWER_WITHIN: Duration = Duration::from_secs(if cfg!(test) { 5 } else { 10 });
/// After a try to connect that ran out of time, none tries for this long.
const TRY_AGAIN_AFTER: Duration = Duration::from_secs(1);

/// How long a statement waits in the database for what another session has
/// locked there, unless `SIGLAKE_CATALOG_LOCK_SECS` says otherwise. Past it
/// the database ends the statement, says so, and nothing of it was done.
///
/// It bounds what is left behind. A statement that nobody waits for any
/// more goes on waiting in the database, with its connection, for as long as
/// the lock is held, and is then done: whoever asked has let that connection
/// go and asked again on another, once every ten seconds, or has been killed
/// and started anew. So the answer is awaited for longer than a lock is
/// ([`answers_within`]).
///
/// That is of one lock. A statement can wait for several, one after the
/// other: for its table's, for its turn at a row that others wait for too,
/// and then for that row. So it is ended as a whole as well, just before
/// its answer would be given up ([`ends_within`]).
pub const LOCK_WAIT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 5 });

/// How long a change waits for a lock on the connection that all tables of a
/// program are asked over, where what is asked for the others waits behind
/// it. Where that was not enough it is sent again on a connection of its
/// own, and has [`LOCK_WAIT`] there.
const SHARED_LOCK_WAIT: Duration = Duration::from_millis(100);

/// The most connections of their own that changes of a program have at once.
/// One more waits for its turn, for no longer than it may wait for its lock.
const ASIDE: usize = 3;

/// The most connections that a program has to the catalog's database: the
/// one it asks over, and those of the changes that wait for a lock. One that
/// the database gives no answer on is let go of and counts no more, but for
/// those of the changes, whose places are not given again until it has.
pub const CONNECTIONS: usize = 1 + ASIDE;

/// How long an answer is awaited where a statement waits for a lock for
/// `lock_wait`: long enough to be told that it did.
fn answers_within(lock_wait: Duration) -> Duration {
    ANSWER_WITHIN.max(lock_wait.saturating_add(ANSWER_WITHIN / 2))
}

/// How long a statement may take in all: it is ended before nobody waits
/// for its answer any more.
fn ends_within(lock_wait: Duration) -> Duration {
    answers_within(lock_wait) - ANSWER_WITHIN / 10
}

/// The statements of this process that waited for as long as one may, and
/// were ended for it.
static WAITED_OUT: AtomicU64 = AtomicU64::new(0);

pub fn locks_waited_out() -> u64 {
    WAITED_OUT.load(Ordering::Relaxed)
}

/// What `SIGLAKE_CATALOG_LOCK_SECS` says.
fn lock_wait(said: Option<&str>) -> Result<Duration> {
    let Some(said) = said.map(str::trim).filter(|said| !said.is_empty()) else { return Ok(LOCK_WAIT) };
    match said.parse::<f64>() {
        Ok(secs) if (0.0..=3600.0).contains(&secs) => Ok(Duration::from_secs_f64(secs)),
        _ => bail!("SIGLAKE_CATALOG_LOCK_SECS is a number of seconds up to 3600, or 0 for no bound, not {said:?}"),
    }
}

/// A value of a statement, written into its text.
enum Value<'a> {
    Text(&'a str),
    Number(i64),
    Texts(&'a [String]),
}

use Value::{Number, Text, Texts};

/// `said` as a text of the database's language, whatever its setting of
/// `standard_conforming_strings`, as libpq writes one.
fn quoted(said: &str) -> Result<String> {
    if said.contains('\0') {
        bail!("{said:?} has a byte in it that the catalog's database takes in no text");
    }
    let doubled = said.replace('\'', "''");
    Ok(match said.contains('\\') {
        true => format!(" E'{}'", doubled.replace('\\', "\\\\")),
        false => format!("'{doubled}'"),
    })
}

/// `sql` with each `$1`, `$2` in it written out.
fn written(sql: &str, values: &[Value<'_>]) -> Result<String> {
    let mut out = String::with_capacity(sql.len() + 256);
    let mut parts = sql.split('$');
    out.push_str(parts.next().unwrap_or_default());
    for part in parts {
        let digits = part.bytes().take_while(u8::is_ascii_digit).count();
        let value = part[..digits].parse::<usize>().ok().and_then(|n| values.get(n.checked_sub(1)?)).with_context(|| format!("a value for ${part}"))?;
        match value {
            Text(said) => out.push_str(&quoted(said)?),
            Number(said) => out.push_str(&format!("({said})")),
            Texts(all) => out.push_str(&format!("ARRAY[{}]::text[]", all.iter().map(|said| quoted(said)).collect::<Result<Vec<_>>>()?.join(","))),
        }
        out.push_str(&part[digits..]);
    }
    Ok(out)
}

/// `sql`, which waits for no lock for longer than `lock_wait`, and ends
/// within [`ends_within`]: that is set for the transaction that the
/// statements of one request are, and is gone with it. A database's
/// connection may be another's before and after, where a pooler hands them
/// round between transactions, so neither what a connection is opened with
/// nor a setting of its session would do. With nothing to wait for it is
/// `sql` as it is.
fn bounded(sql: &str, lock_wait: Duration) -> String {
    match lock_wait.is_zero() {
        true => sql.to_string(),
        false => format!("SELECT set_config('lock_timeout', '{}ms', true), set_config('statement_timeout', '{}ms', true); {sql}", lock_wait.as_millis().max(1), ends_within(lock_wait).as_millis()),
    }
}

/// What the database answers, unless that takes longer than it may.
async fn answered<T>(within: Duration, asked: impl std::future::Future<Output = Result<T, tokio_postgres::Error>>) -> Result<T> {
    match tokio::time::timeout(within, asked).await {
        Ok(answer) => Ok(answer?),
        Err(_) => Err(anyhow::Error::new(Away::said(format!("the catalog did not answer in {} s", within.as_secs())))),
    }
}

/// A connection to the catalog's database, and when it last gave an answer.
struct Connection {
    client: Client,
    heard: Mutex<Option<std::time::Instant>>,
}

impl std::ops::Deref for Connection {
    type Target = Client;

    fn deref(&self) -> &Client {
        &self.client
    }
}

/// The connection as a catalog asks it: each answer within its time, and
/// the connection let go when none came to anybody meanwhile, so that the
/// next to ask makes another and does not wait on this one. One that answers
/// others is kept: what was asked waits behind theirs, as those of several
/// tables do while all of them are locked, and would be left there with each
/// connection let go of.
struct Asked<'a> {
    client: Arc<Connection>,
    slot: &'a RwLock<Option<Arc<Connection>>>,
    lock_wait: Duration,
    url: &'a str,
    aside: &'a Arc<Semaphore>,
}

/// A row of an answer, each value as the database writes it.
struct Row(tokio_postgres::SimpleQueryRow);

impl Row {
    fn text(&self, column: usize) -> Option<String> {
        self.0.get(column).map(str::to_string)
    }

    fn said(&self, column: usize) -> String {
        self.text(column).unwrap_or_default()
    }

    fn number(&self, column: usize) -> Result<i64> {
        self.0.get(column).and_then(|said| said.parse().ok()).context("the catalog's database did not answer with a number")
    }
}

/// The rows of an answer, and how many rows its statement changed. Of the
/// last statement: the one before it says how long to wait.
fn read(answer: Vec<SimpleQueryMessage>) -> (Vec<Row>, u64) {
    let (mut rows, mut changed) = (Vec::new(), 0);
    for said in answer {
        match said {
            SimpleQueryMessage::RowDescription(_) => rows.clear(),
            SimpleQueryMessage::Row(row) => rows.push(Row(row)),
            SimpleQueryMessage::CommandComplete(rows) => changed = rows,
            _ => {}
        }
    }
    (rows, changed)
}

impl Asked<'_> {
    /// One request, one transaction, one answer, over the connection that
    /// all share.
    async fn ask(&self, sql: &str, lock_wait: Duration) -> Result<Vec<SimpleQueryMessage>> {
        let (within, sent) = (answers_within(lock_wait), std::time::Instant::now());
        let answer = answered(within, self.client.simple_query(&bounded(sql, lock_wait))).await;
        let silent = answer.as_ref().is_err_and(|err| err.is::<Away>());
        if !silent {
            *self.client.heard.lock().expect("the last answer") = Some(std::time::Instant::now());
        } else if self.client.heard.lock().expect("the last answer").is_none_or(|heard| heard < sent) {
            let mut slot = self.slot.write().await;
            // Unless another has taken its place already.
            if slot.as_ref().is_some_and(|held| Arc::ptr_eq(held, &self.client)) {
                eprintln!("the catalog did not answer in {} s: its connection is let go", within.as_secs());
                *slot = None;
            }
        }
        answer
    }

    /// The same over a connection of its own, for what waits for a lock and
    /// would have the other tables wait behind it. `None`: it did not come to
    /// that within the time it may wait, as where all the places are taken
    /// ([`ASIDE`]). Where the database takes no other connection, or takes it
    /// and says nothing, it waits on the shared one after all.
    async fn ask_aside(&self, sql: &str) -> Option<Result<Vec<SimpleQueryMessage>>> {
        let until = tokio::time::Instant::now() + self.lock_wait;
        let place = tokio::time::timeout_at(until, self.aside.clone().acquire_owned()).await.ok()?.ok()?;
        let url = self.url.to_string();
        // Within its own time, whoever waits for it: its place goes with it.
        let own = home().spawn(async move { tokio::time::timeout(CONNECT_WITHIN, connect(&url, Some(place))).await });
        let own = tokio::time::timeout_at(until, own).await.ok()?;
        let left = until.saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero() {
            return None;
        }
        Some(match own {
            Ok(Ok(Ok(own))) => answered(answers_within(left), own.simple_query(&bounded(sql, left))).await,
            _ => self.ask(sql, left).await,
        })
    }

    /// The rows that are asked for. What another session has locked of them
    /// it has locked of every table's, so nothing is won by asking aside.
    async fn query(&self, sql: &str, values: &[Value<'_>]) -> Result<Vec<Row>> {
        let sql = written(sql, values)?;
        Ok(read(told(self.ask(&sql, self.lock_wait).await, self.lock_wait)?).0)
    }

    async fn query_opt(&self, sql: &str, values: &[Value<'_>]) -> Result<Option<Row>> {
        Ok(self.query(sql, values).await?.into_iter().next())
    }

    /// A change, and how many rows it changed. One that meets a lock was not
    /// made there, and is sent again aside.
    async fn execute(&self, sql: &str, values: &[Value<'_>]) -> Result<u64> {
        // What cannot be written is not sent, and a swap of it was not made.
        let sql = written(sql, values).context(NotSent)?;
        let answer = if self.lock_wait <= SHARED_LOCK_WAIT {
            self.ask(&sql, self.lock_wait).await
        } else {
            match self.ask(&sql, SHARED_LOCK_WAIT).await {
                Err(locked) if ended_for(&locked) == Some(&SqlState::LOCK_NOT_AVAILABLE) => self.ask_aside(&sql).await.unwrap_or(Err(locked)),
                answer => answer,
            }
        };
        Ok(read(told(answer, self.lock_wait)?).1)
    }
}

/// An answer, with what is to be said where it is that the statement waited
/// for too long, which is counted here.
fn told<T>(answer: Result<T>, lock_wait: Duration) -> Result<T> {
    answer.map_err(|err| {
        let said = match ended_for(&err) {
            Some(code) if *code == SqlState::LOCK_NOT_AVAILABLE && lock_wait.is_zero() => "another session of the catalog's database has it locked".to_string(),
            Some(code) if *code == SqlState::LOCK_NOT_AVAILABLE => format!("another session of the catalog's database has it locked, and this waited for {} s", lock_wait.as_secs_f64()),
            Some(_) => "the catalog's database ended this before it was done".to_string(),
            None => return err,
        };
        WAITED_OUT.fetch_add(1, Ordering::Relaxed);
        err.context(said)
    })
}

impl std::fmt::Debug for Catalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Catalog({})", self.place())
    }
}

/// Where the program's connections to the database live: a thread of their
/// own, for as long as the program runs. A connection is one for all of a
/// program's tables, and each table of a server has runtimes of its own
/// that end when the table is closed. A connection made on one of those
/// would end with it, under whatever another table was asking the catalog
/// at that moment; and a commit the catalog cannot be asked about stops
/// the server.
fn home() -> &'static tokio::runtime::Handle {
    static HOME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    HOME.get_or_init(|| tokio::runtime::Builder::new_multi_thread().worker_threads(1).thread_name("catalog").enable_all().build().expect("a thread for the catalog's connections"))
        .handle()
}

/// A connection to the database at `url`: in the clear unless the URL asks
/// for more than `sslmode=prefer`, and then over TLS with the server's
/// certificate and name checked. Its socket belongs to the runtime this is
/// run on, so it is run at [`home`]. The `place` that it takes is its own until
/// it has ended, and not only until nobody asks over it: what was asked last
/// may wait in the database still.
async fn connect(url: &str, place: Option<OwnedSemaphorePermit>) -> Result<Client> {
    use tokio_postgres::config::SslMode;
    let mut config: tokio_postgres::Config = url.parse().context("read the catalog's URL")?;
    // Unless the URL says: a machine that does not answer is given up, the
    // connection is asked after when it has been quiet for ten seconds,
    // and what was sent and not acknowledged ends it.
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(CONNECT_WITHIN);
    }
    if config.get_tcp_user_timeout().is_none() {
        config.tcp_user_timeout(ANSWER_WITHIN);
    }
    config.keepalives_idle(std::time::Duration::from_secs(10)).keepalives_interval(std::time::Duration::from_secs(5)).keepalives_retries(2);
    let lost = |err: tokio_postgres::Error| eprintln!("the connection to the catalog was lost: {err}");
    if matches!(config.get_ssl_mode(), SslMode::Disable | SslMode::Prefer) {
        let (client, connection) = config.connect(NoTls).await?;
        tokio::spawn(async move {
            let _place = place;
            if let Err(err) = connection.await {
                lost(err);
            }
        });
        return Ok(client);
    }
    let mut roots = rustls::RootCertStore::empty();
    for authority in rustls_native_certs::load_native_certs().certs {
        // One the machine holds that cannot be read is not the database's.
        let _ = roots.add(authority);
    }
    if let Ok(path) = std::env::var("SIGLAKE_CATALOG_CA") {
        use rustls::pki_types::pem::PemObject;
        let authorities = rustls::pki_types::CertificateDer::pem_file_iter(&path).map_err(|err| anyhow!("read the authorities in {path}: {err}"))?;
        for authority in authorities {
            roots.add(authority.map_err(|err| anyhow!("read the authorities in {path}: {err}"))?).with_context(|| format!("an authority in {path}"))?;
        }
    }
    // rustls deprecates this provider because it has no post-quantum key exchange. It is the one the lock files
    // name and every release was tested with, and it is changed on purpose, with them, not by the way.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .context("the TLS versions")?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let (client, connection) = config.connect(tokio_postgres_rustls::MakeRustlsConnect::new(tls)).await?;
    tokio::spawn(async move {
        let _place = place;
        if let Err(err) = connection.await {
            lost(err);
        }
    });
    Ok(client)
}

/// A database URL as it may be printed.
fn without_password(url: &str) -> String {
    match (url.find("://"), url.rfind('@')) {
        (Some(scheme), Some(at)) if at > scheme => format!("{}{}", &url[..scheme + 3], &url[at + 1..]),
        _ => url.to_string(),
    }
}

const CREATE: &str = "
CREATE TABLE IF NOT EXISTS iceberg_tables (
    catalog_name VARCHAR(255) NOT NULL,
    table_namespace VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    metadata_location VARCHAR(1000),
    previous_metadata_location VARCHAR(1000),
    iceberg_type VARCHAR(5),
    PRIMARY KEY (catalog_name, table_namespace, table_name));
CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
    catalog_name VARCHAR(255) NOT NULL,
    namespace VARCHAR(255) NOT NULL,
    property_key VARCHAR(255),
    property_value VARCHAR(1000),
    PRIMARY KEY (catalog_name, namespace, property_key));
CREATE TABLE IF NOT EXISTS siglake_keepers (
    catalog_name VARCHAR(255) NOT NULL,
    table_namespace VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    writer VARCHAR(255) NOT NULL,
    until_ms BIGINT NOT NULL,
    PRIMARY KEY (catalog_name, table_namespace, table_name));";

/// The compactors at work on the catalog's tables, each with a namespace it
/// works on (the empty name: every namespace) until a time by the
/// database's clock. Made by the first compactor that says it is at work:
/// a program that only reads the catalog is asked for nothing of it.
const COMPACTORS: &str = "
CREATE TABLE IF NOT EXISTS siglake_compactors (
    catalog_name VARCHAR(255) NOT NULL,
    name VARCHAR(255) NOT NULL,
    table_namespace VARCHAR(255) NOT NULL,
    until_ms BIGINT NOT NULL,
    PRIMARY KEY (catalog_name, name, table_namespace));";

/// Asks nothing but whether the three tables are there.
const THERE: &str = "SELECT 1 FROM iceberg_tables LIMIT 0; SELECT 1 FROM iceberg_namespace_properties LIMIT 0; SELECT 1 FROM siglake_keepers LIMIT 0";

/// The database's clock in milliseconds: the one clock every writer's claim
/// is measured by.
const DB_NOW_MS: &str = "(extract(epoch FROM clock_timestamp()) * 1000)::bigint";

impl Catalog {
    /// A catalog in the Postgres database at `url`. Nothing is asked of the
    /// database until the catalog is first used.
    pub fn postgres(url: &str) -> Arc<Catalog> {
        Self::postgres_waiting(url, LOCK_WAIT)
    }

    /// The same, where a statement waits for a lock for `lock_wait`, or for
    /// as long as the database lets it with nothing.
    pub fn postgres_waiting(url: &str, lock_wait: Duration) -> Arc<Catalog> {
        Arc::new(Catalog { kept: Kept::Postgres { url: url.to_string(), client: RwLock::new(None), lock_wait }, silent: Default::default(), aside: Arc::new(Semaphore::new(ASIDE)), #[cfg(test)] lost: Default::default(), #[cfg(test)] late: Default::default(), #[cfg(test)] asked: Default::default(), #[cfg(test)] behind: Default::default(), #[cfg(test)] sent: Default::default() })
    }

    /// A catalog that lives and dies with the program.
    pub fn memory() -> Arc<Catalog> {
        Arc::new(Catalog { kept: Kept::Memory { tables: Mutex::new(HashMap::new()), keepers: Mutex::new(HashMap::new()), compactors: Mutex::new(HashMap::new()), away: Default::default() }, silent: Default::default(), aside: Arc::new(Semaphore::new(ASIDE)), #[cfg(test)] lost: Default::default(), #[cfg(test)] late: Default::default(), #[cfg(test)] asked: Default::default(), #[cfg(test)] behind: Default::default(), #[cfg(test)] sent: Default::default() })
    }

    /// For tests: whether a catalog held in memory is away from now on, as
    /// one in a database is that cannot be reached. It is asked where
    /// tables are, and says nothing.
    #[doc(hidden)]
    pub fn go_away(&self, gone: bool) {
        if let Kept::Memory { away, .. } = &self.kept {
            away.store(gone, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// For tests: the answer to the next commit's swap is lost, or that to a
    /// question before it ([`LostAnswer`]).
    #[cfg(test)]
    pub(crate) fn lose_an_answer(&self, fate: Fate) -> Arc<LostAnswer> {
        let answer = Arc::new(LostAnswer::of(fate));
        *self.lost.lock().expect("the answer to lose") = Some(answer.clone());
        answer
    }

    /// Of the swaps that wait in the database the last is done first: which
    /// is next where the first has gone is the database's to say.
    #[cfg(test)]
    pub(crate) fn turn_the_queue(&self) {
        self.late.lock().expect("the late swaps").reverse();
    }

    /// No answer is lost that was to be and has not been.
    #[cfg(test)]
    pub(crate) fn lose_none(&self) {
        *self.lost.lock().expect("the answer to lose") = None;
    }

    /// From now on every question of where a table is is answered with
    /// `before`, as by a copy of the database that is behind it, and with
    /// where it is once that is none. A swap is of the database itself.
    #[cfg(test)]
    pub(crate) fn answer_with(&self, before: Option<String>) {
        *self.behind.lock().expect("where the table was") = before;
    }

    fn there(away: &std::sync::atomic::AtomicBool) -> Result<()> {
        match away.load(std::sync::atomic::Ordering::SeqCst) {
            true => Err(anyhow::Error::new(Away::said("connect to the catalog: refused"))),
            false => Ok(()),
        }
    }

    /// The same catalog over a connection of its own, as another program
    /// has it. One held in memory is itself.
    pub fn another(self: &Arc<Catalog>) -> Arc<Catalog> {
        match &self.kept {
            Kept::Postgres { url, lock_wait, .. } => Catalog::postgres_waiting(url, *lock_wait),
            Kept::Memory { .. } => self.clone(),
        }
    }

    /// Where the catalog is, as it may be printed.
    pub fn place(&self) -> String {
        match &self.kept {
            Kept::Postgres { url, .. } => without_password(url),
            Kept::Memory { .. } => "memory".to_string(),
        }
    }

    /// The catalog tests run against: the Postgres database that
    /// `SIGLAKE_TEST_CATALOG` names, and one held in memory without it.
    #[cfg(test)]
    pub fn for_tests() -> Arc<Catalog> {
        match std::env::var("SIGLAKE_TEST_CATALOG") {
            Ok(url) if !url.trim().is_empty() => Catalog::postgres(url.trim()),
            _ => Catalog::memory(),
        }
    }

    /// The catalog the environment names, when it names one.
    pub fn from_env() -> Result<Option<Arc<Catalog>>> {
        static NAMED: std::sync::OnceLock<Option<Arc<Catalog>>> = std::sync::OnceLock::new();
        let url = match std::env::var("SIGLAKE_CATALOG") {
            Ok(url) if !url.trim().is_empty() => url,
            _ => return Ok(None),
        };
        if !(url.starts_with("postgres://") || url.starts_with("postgresql://")) {
            bail!("SIGLAKE_CATALOG is a postgres:// URL, not {:?}", without_password(&url));
        }
        let lock_wait = lock_wait(std::env::var("SIGLAKE_CATALOG_LOCK_SECS").ok().as_deref())?;
        // One for the program: its tables share the connection.
        Ok(NAMED.get_or_init(|| Some(Catalog::postgres_waiting(&url, lock_wait))).clone())
    }

    async fn client<'a>(&'a self, url: &'a str, slot: &'a RwLock<Option<Arc<Connection>>>, lock_wait: Duration) -> Result<Asked<'a>> {
        let over = |client: &Arc<Connection>| Asked { client: client.clone(), slot, lock_wait, url, aside: &self.aside };
        if let Some(client) = slot.read().await.as_ref().filter(|client| !client.is_closed()) {
            return Ok(over(client));
        }
        let mut held = slot.write().await;
        if let Some(client) = held.as_ref().filter(|client| !client.is_closed()) {
            return Ok(over(client));
        }
        // One connects at a time, and for a second after a try that ran out
        // of time none tries: whoever asks then is told what it found. With
        // a database that takes a connection and says nothing each try is
        // seconds long, and the last of many waiting would wait for them
        // all. One that refuses is known at once, and is tried each time.
        let last = *self.silent.lock().expect("the catalog's last try");
        if last.is_some_and(|at| at.elapsed() < TRY_AGAIN_AFTER) {
            return Err(anyhow::Error::new(Away::said(format!("the catalog at {} could not be reached a moment ago", without_password(url)))));
        }
        let began = std::time::Instant::now();
        let made = async {
            let to = url.to_string();
            let client = home()
                .spawn(async move { tokio::time::timeout(CONNECT_WITHIN, connect(&to, None)).await })
                .await
                .context("the catalog's thread")?
                .unwrap_or_else(|_| Err(anyhow::Error::new(Away::said(format!("no connection in {} s", CONNECT_WITHIN.as_secs())))))
                .with_context(|| format!("connect to the catalog at {}", without_password(url)))?;
            // The tables are made by the first program to find them missing, and
            // only then: one that may read the catalog and nothing else is not
            // asked to make anything. Two making them at once: one of them is
            // told they are there already, and they are.
            let within = answers_within(lock_wait);
            let (there, create) = (bounded(THERE, lock_wait), bounded(CREATE, lock_wait));
            if let Err(missing) = answered(within, client.batch_execute(&there)).await {
                // Nor where one of them is locked: it is there.
                if missing.is::<Away>() || waited_out(&missing) {
                    return told(Err(missing), lock_wait).with_context(|| format!("ask the catalog at {}", without_password(url)));
                }
                if let Err(first) = answered(within, client.batch_execute(&create)).await {
                    answered(within, client.batch_execute(&create)).await.map_err(|_| first).context("make the catalog's tables")?;
                }
            }
            anyhow::Ok(Arc::new(Connection { client, heard: Default::default() }))
        };
        match made.await {
            Ok(client) => {
                let asked = over(&client);
                *held = Some(client);
                Ok(asked)
            }
            Err(err) => {
                if began.elapsed() >= TRY_AGAIN_AFTER {
                    *self.silent.lock().expect("the catalog's last try") = Some(std::time::Instant::now());
                }
                Err(err)
            }
        }
    }

    /// Whether the catalog answers now: what a program that takes requests
    /// waits for before it says it is ready, as without it there is no
    /// table it could find.
    pub async fn reached(&self) -> Result<()> {
        match &self.kept {
            Kept::Memory { .. } => Ok(()),
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                client.query("SELECT 1", &[]).await.context("ask the catalog whether it is there")?;
                Ok(())
            }
        }
    }

    /// Where the table's current metadata is. `None`: the catalog has no
    /// such table.
    pub async fn current(&self, table: &TableName) -> Result<Option<String>> {
        #[cfg(test)]
        {
            self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let lost = self.lost.lock().expect("the answer to lose").take_if(|answer| answer.is_of_this_question());
            if let Some(answer) = lost {
                return Err(anyhow::Error::new(answer.instead().await));
            }
            if let Some(before) = self.behind.lock().expect("where the table was").clone() {
                return Ok(Some(before));
            }
        }
        match &self.kept {
            Kept::Memory { tables, away, .. } => Self::there(away).map(|()| tables.lock().expect("the catalog").get(table).cloned()),
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                let row = client
                    .query_opt(
                        "SELECT metadata_location FROM iceberg_tables WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3 AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL)",
                        &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table)],
                    )
                    .await
                    .with_context(|| format!("ask the catalog for {table}"))?;
                Ok(row.and_then(|row| row.text(0)))
            }
        }
    }

    /// Make `next` the table's metadata if it is still `expected`; with no
    /// `expected`, if the catalog has no such table yet. Says whether it
    /// did: `false` is another committer's swap having come first.
    pub async fn swap(&self, table: &TableName, expected: Option<&str>, next: &str) -> Result<bool> {
        #[cfg(test)]
        self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        match &self.kept {
            Kept::Memory { tables, .. } => {
                let mut tables = tables.lock().expect("the catalog");
                if tables.get(table).map(String::as_str) != expected {
                    return Ok(false);
                }
                tables.insert(table.clone(), next.to_string());
                Ok(true)
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await.context(NotSent)?;
                let changed = match expected {
                    Some(expected) => client
                        .execute(
                            "UPDATE iceberg_tables SET metadata_location = $1, previous_metadata_location = $2 WHERE catalog_name = $3 AND table_namespace = $4 AND table_name = $5 AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL) AND metadata_location = $2",
                            &[Text(next), Text(expected), Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table)],
                        )
                        .await,
                    None => {
                        client
                            .execute(
                                "INSERT INTO iceberg_namespace_properties (catalog_name, namespace, property_key, property_value) VALUES ($1, $2, 'exists', 'true') ON CONFLICT DO NOTHING",
                                &[Text(CATALOG_NAME), Text(&table.namespace)],
                            )
                            .await
                            .with_context(|| format!("note the namespace of {table} in the catalog"))?;
                        client
                            .execute(
                                "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type) VALUES ($1, $2, $3, $4, NULL, 'TABLE') ON CONFLICT DO NOTHING",
                                &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table), Text(next)],
                            )
                            .await
                    }
                };
                Ok(changed.with_context(|| format!("swap the metadata of {table} in the catalog"))? == 1)
            }
        }
    }

    /// The namespaces that have a table, in order.
    pub async fn namespaces(&self) -> Result<Vec<String>> {
        match &self.kept {
            Kept::Memory { tables, .. } => {
                let all: std::collections::BTreeSet<String> = tables.lock().expect("the catalog").keys().map(|name| name.namespace.clone()).collect();
                Ok(all.into_iter().collect())
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                let rows = client
                    .query(
                        "SELECT DISTINCT table_namespace FROM iceberg_tables WHERE catalog_name = $1 AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL) AND metadata_location IS NOT NULL ORDER BY table_namespace",
                        &[Text(CATALOG_NAME)],
                    )
                    .await
                    .context("list the namespaces of the catalog")?;
                Ok(rows.iter().map(|row| row.said(0)).collect())
            }
        }
    }

    /// Where the metadata of every table of `namespaces` is: one statement,
    /// however many the tables. What a program that follows many tables
    /// asks each time it looks, where a statement for each would be as
    /// many a second as it has tables, twice over.
    pub async fn currents(&self, namespaces: &[String]) -> Result<Vec<(TableName, String)>> {
        match &self.kept {
            Kept::Memory { tables, away, .. } => Self::there(away).map(|()| tables.lock().expect("the catalog").iter().filter(|(name, _)| namespaces.contains(&name.namespace)).map(|(name, at)| (name.clone(), at.clone())).collect()),
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                let rows = client
                    .query(
                        "SELECT table_namespace, table_name, metadata_location FROM iceberg_tables WHERE catalog_name = $1 AND table_namespace = ANY($2) AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL) AND metadata_location IS NOT NULL",
                        &[Text(CATALOG_NAME), Texts(namespaces)],
                    )
                    .await
                    .context("ask the catalog where its tables are")?;
                Ok(rows.iter().map(|row| (TableName { namespace: row.said(0), table: row.said(1) }, row.said(2))).collect())
            }
        }
    }

    /// The tables of a namespace, each with where its metadata is.
    pub async fn tables(&self, namespace: &str) -> Result<Vec<(TableName, String)>> {
        match &self.kept {
            Kept::Memory { tables, .. } => {
                let mut all: Vec<_> = tables.lock().expect("the catalog").iter().filter(|(name, _)| name.namespace == namespace).map(|(name, at)| (name.clone(), at.clone())).collect();
                all.sort_by(|a, b| a.0.table.cmp(&b.0.table));
                Ok(all)
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                let rows = client
                    .query(
                        "SELECT table_name, metadata_location FROM iceberg_tables WHERE catalog_name = $1 AND table_namespace = $2 AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL) AND metadata_location IS NOT NULL ORDER BY table_name",
                        &[Text(CATALOG_NAME), Text(namespace)],
                    )
                    .await
                    .with_context(|| format!("list the tables of {namespace} in the catalog"))?;
                Ok(rows.iter().map(|row| (TableName { namespace: namespace.to_string(), table: row.said(0) }, row.said(1))).collect())
            }
        }
    }

    /// Every table the catalog keeps, by namespace and then by name.
    pub async fn every_table(&self) -> Result<Vec<TableName>> {
        match &self.kept {
            Kept::Memory { tables, .. } => {
                let mut all: Vec<TableName> = tables.lock().expect("the catalog").keys().cloned().collect();
                all.sort_by(|a, b| (&a.namespace, &a.table).cmp(&(&b.namespace, &b.table)));
                Ok(all)
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                let rows = client
                    .query(
                        "SELECT table_namespace, table_name FROM iceberg_tables WHERE catalog_name = $1 AND (iceberg_type = 'TABLE' OR iceberg_type IS NULL) AND metadata_location IS NOT NULL",
                        &[Text(CATALOG_NAME)],
                    )
                    .await
                    .context("list the tables of the catalog")?;
                // Put in order here: the database's own order is its collation's.
                let mut all: Vec<TableName> = rows.iter().map(|row| TableName { namespace: row.said(0), table: row.said(1) }).collect();
                all.sort_by(|a, b| (&a.namespace, &a.table).cmp(&(&b.namespace, &b.table)));
                Ok(all)
            }
        }
    }

    /// Take the table's row out of the catalog. Its files stay where they
    /// are. Says whether there was one.
    pub async fn forget(&self, table: &TableName) -> Result<bool> {
        match &self.kept {
            Kept::Memory { tables, keepers, .. } => {
                keepers.lock().expect("the catalog").remove(table);
                Ok(tables.lock().expect("the catalog").remove(table).is_some())
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                client
                    .execute("DELETE FROM siglake_keepers WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3", &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table)])
                    .await
                    .with_context(|| format!("take the keeper of {table} out of the catalog"))?;
                let gone = client
                    .execute("DELETE FROM iceberg_tables WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3", &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table)])
                    .await
                    .with_context(|| format!("take {table} out of the catalog"))?;
                Ok(gone == 1)
            }
        }
    }

    /// Ask that `writer` be the one that keeps the table for `lease_ms`
    /// from now, and say who keeps it after the asking and for how many
    /// milliseconds more: `writer`, when nobody did, when it did already
    /// (and now for the whole of `lease_ms` again) or when another's time
    /// had run out; otherwise the other, left as it was. The time is the
    /// catalog's own, so that the clocks of two writers do not come into it.
    pub async fn keep(&self, table: &TableName, writer: &str, lease_ms: i64) -> Result<Option<(String, i64)>> {
        match &self.kept {
            Kept::Memory { keepers, .. } => {
                let mut keepers = keepers.lock().expect("the catalog");
                let now = now_ms();
                if keepers.get(table).is_none_or(|(holder, until)| holder == writer || *until <= now) {
                    keepers.insert(table.clone(), (writer.to_string(), now + lease_ms));
                }
                Ok(keepers.get(table).map(|(holder, until)| (holder.clone(), until - now)))
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                client
                    .execute(
                        &format!(
                            "INSERT INTO siglake_keepers AS k (catalog_name, table_namespace, table_name, writer, until_ms) VALUES ($1, $2, $3, $4, {DB_NOW_MS} + $5) \
                             ON CONFLICT (catalog_name, table_namespace, table_name) DO UPDATE SET writer = EXCLUDED.writer, until_ms = EXCLUDED.until_ms \
                             WHERE k.writer = EXCLUDED.writer OR k.until_ms <= {DB_NOW_MS}"
                        ),
                        &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table), Text(writer), Number(lease_ms)],
                    )
                    .await
                    .with_context(|| format!("ask the catalog to keep {table}"))?;
                let row = client
                    .query_opt(
                        &format!("SELECT writer, until_ms - {DB_NOW_MS} FROM siglake_keepers WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3"),
                        &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table)],
                    )
                    .await
                    .with_context(|| format!("ask the catalog who keeps {table}"))?;
                row.map(|row| Ok((row.said(0), row.number(1)?))).transpose()
            }
        }
    }

    /// Say that the compactor `name` is at work on the tables of
    /// `namespaces`, or of every namespace where none is named, for
    /// `lease_ms` more, and ask which compactors are at work: every one
    /// that has said so and whose time has not run out, `name` among them,
    /// each with a namespace it works on, the empty name standing for
    /// every namespace. The compactors of a namespace deal its tables among
    /// themselves by this list ([`crate::compact::owner`]), so each says it
    /// again well within its time. The database keeps the list in a table
    /// of its own, which the first compactor to ask makes.
    pub async fn compactors(&self, name: &str, namespaces: &[String], lease_ms: i64) -> Result<Vec<(String, String)>> {
        let of: Vec<String> = if namespaces.is_empty() { vec![String::new()] } else { namespaces.to_vec() };
        match &self.kept {
            Kept::Memory { compactors, .. } => {
                let mut compactors = compactors.lock().expect("the catalog");
                let now = now_ms();
                for namespace in of {
                    compactors.insert((name.to_string(), namespace), now + lease_ms);
                }
                compactors.retain(|_, until| *until > now);
                let mut all: Vec<(String, String)> = compactors.keys().cloned().collect();
                all.sort();
                Ok(all)
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                let said = format!(
                    "INSERT INTO siglake_compactors (catalog_name, name, table_namespace, until_ms) \
                     SELECT $1::varchar, $2::varchar, namespace, {DB_NOW_MS} + $4::bigint FROM unnest($3::text[]) AS namespace \
                     ON CONFLICT (catalog_name, name, table_namespace) DO UPDATE SET until_ms = EXCLUDED.until_ms"
                );
                let first = client.execute(&said, &[Text(CATALOG_NAME), Text(name), Texts(&of), Number(lease_ms)]).await;
                if first.as_ref().is_err_and(waited_out) {
                    first.context("tell the catalog of this compactor")?;
                } else if first.is_err() {
                    // The table is not there yet, as far as can be told: made, and said again.
                    // Two compactors that start together both make it, and the database
                    // tells one of them so: by then it is there.
                    if let Err(first) = client.execute(COMPACTORS, &[]).await {
                        client.execute(COMPACTORS, &[]).await.map_err(|_| first).context("make the catalog's table of compactors")?;
                    }
                    client.execute(&said, &[Text(CATALOG_NAME), Text(name), Texts(&of), Number(lease_ms)]).await.context("tell the catalog of this compactor")?;
                }
                client
                    .execute(&format!("DELETE FROM siglake_compactors WHERE catalog_name = $1 AND until_ms <= {DB_NOW_MS}"), &[Text(CATALOG_NAME)])
                    .await
                    .context("forget the compactors that are gone")?;
                let rows = client
                    .query("SELECT name, table_namespace FROM siglake_compactors WHERE catalog_name = $1 ORDER BY name, table_namespace", &[Text(CATALOG_NAME)])
                    .await
                    .context("ask the catalog for its compactors")?;
                Ok(rows.iter().map(|row| (row.said(0), row.said(1))).collect())
            }
        }
    }

    /// Take the compactor `name` off that list as it leaves, so that the
    /// others have its tables at their next ask and not when its time runs
    /// out.
    pub async fn compactor_gone(&self, name: &str) -> Result<()> {
        match &self.kept {
            Kept::Memory { compactors, .. } => {
                compactors.lock().expect("the catalog").retain(|(compactor, _), _| compactor != name);
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                // No table of compactors is no compactor to take off it.
                let _ = client.execute("DELETE FROM siglake_compactors WHERE catalog_name = $1 AND name = $2", &[Text(CATALOG_NAME), Text(name)]).await;
            }
        }
        Ok(())
    }

    /// Give the table up as `writer` leaves, so that the next to ask has it
    /// at once. Says whether `writer` was the one that kept it.
    pub async fn give_up(&self, table: &TableName, writer: &str) -> Result<bool> {
        match &self.kept {
            Kept::Memory { keepers, .. } => {
                let mut keepers = keepers.lock().expect("the catalog");
                let held = keepers.get(table).is_some_and(|(holder, _)| holder == writer);
                if held {
                    keepers.remove(table);
                }
                Ok(held)
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                let gone = client
                    .execute(
                        "DELETE FROM siglake_keepers WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3 AND writer = $4",
                        &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table), Text(writer)],
                    )
                    .await
                    .with_context(|| format!("give up {table} in the catalog"))?;
                Ok(gone == 1)
            }
        }
    }
}

/// One table's place in a catalog: what a store of the table's files carries
/// when the table's current metadata is recorded there.
#[derive(Debug)]
pub struct Pointer {
    pub catalog: Arc<Catalog>,
    pub table: TableName,
    /// The metadata file of each version this program has met, relative to
    /// the table's location: its own commits, the versions it has loaded,
    /// and those a walk back from the current one has found.
    files: Mutex<HashMap<u64, String>>,
}

impl Pointer {
    pub fn new(catalog: Arc<Catalog>, table: TableName) -> Arc<Pointer> {
        Arc::new(Pointer { catalog, table, files: Mutex::new(HashMap::new()) })
    }

    /// Say, the first time a program asks the catalog for a table, that it
    /// is kept there and under which name: the name is the one the table
    /// is asked for by, whatever its store was first opened as. Of the
    /// first ten thousand tables: which were said is remembered, and a
    /// program that is asked for more goes on for as long as it runs.
    fn say(&self) {
        const MOST: usize = 10_000;
        static SAID: Mutex<Option<std::collections::HashSet<String>>> = Mutex::new(None);
        let mut said = SAID.lock().expect("the tables said");
        let said = said.get_or_insert_with(Default::default);
        if matches!(self.catalog.kept, Kept::Postgres { .. }) && said.len() < MOST && said.insert(self.table.to_string()) {
            eprintln!("the table {} is kept in the catalog at {}", self.table, self.catalog.place());
        }
    }

    /// Where the table's current metadata is, with its version. `None`: the
    /// catalog has no such table.
    pub async fn current(&self) -> Result<Option<At>> {
        self.say();
        let Some(location) = self.catalog.current(&self.table).await? else { return Ok(None) };
        let version = version_of(&location).with_context(|| format!("the catalog names {location} for {}, which is not named as a metadata file is", self.table))?;
        Ok(Some(At { version, location }))
    }

    pub async fn swap(&self, expected: Option<&str>, next: &str) -> Result<bool> {
        #[cfg(test)]
        {
            self.catalog.sent.fetch_add(1, Ordering::SeqCst);
            let lost = self.catalog.lost.lock().expect("the answer to lose").take_if(|answer| !matches!(answer.fate, Fate::NotAsked(_)));
            if lost.as_ref().is_none_or(|answer| answer.fate != Fate::Queued) {
                let late = std::mem::take(&mut *self.catalog.late.lock().expect("the late swaps"));
                for (table, expected, next) in late {
                    self.catalog.swap(&table, expected.as_deref(), &next).await?;
                }
            }
            if let Some(answer) = lost {
                match answer.fate {
                    Fate::Done => drop(self.catalog.swap(&self.table, expected, next).await?),
                    Fate::NotDone | Fate::NotAsked(_) => {}
                    Fate::Late | Fate::Queued => self.catalog.late.lock().expect("the late swaps").push((self.table.clone(), expected.map(str::to_owned), next.to_owned())),
                }
                return Err(anyhow::Error::new(answer.instead().await));
            }
        }
        self.catalog.swap(&self.table, expected, next).await
    }

    /// Remember where the metadata of `version` is.
    pub fn note(&self, version: u64, relative: &str) {
        self.files.lock().expect("the versions met").insert(version, relative.to_string());
    }

    /// Where the metadata of `version` is, if this program has met it.
    pub fn file(&self, version: u64) -> Option<String> {
        self.files.lock().expect("the versions met").get(&version).cloned()
    }
}

/// `siglake catalog`: what the catalog that `SIGLAKE_CATALOG` names says, and
/// the two changes to it that are not a commit.
#[derive(Args, Debug)]
pub struct CatalogArgs {
    #[command(subcommand)]
    pub action: CatalogAction,
}

#[derive(Subcommand, Debug)]
pub enum CatalogAction {
    /// The tables of a namespace, each with where its metadata is.
    List {
        #[arg(default_value = "default")]
        namespace: String,
    },
    /// The namespaces that have a table.
    Namespaces,
    /// Where one table's metadata is: what another engine is given to read
    /// the table without the catalog.
    Where {
        /// namespace.name
        name: String,
    },
    /// Put into the catalog a table that is kept by the names in its own
    /// directory, at its newest version and as it is: that version's
    /// metadata is written once more under a name such as a catalog gives
    /// (another engine tells the next version's name from it), and nothing
    /// else of the table is written. From then on its writers go through
    /// the catalog, all of them: one left going by the directory would make
    /// versions that no reader of the catalog sees.
    Register {
        /// The table's location, s3://bucket/prefix, gs://bucket/prefix or file:///dir.
        #[arg(long)]
        sink: SinkSpec,
        #[arg(long, default_value = "us-west-2")]
        region: String,
        /// namespace.name; `default.` and the last part of the location when not given.
        #[arg(long)]
        name: Option<String>,
    },
    /// Take a table out of the catalog. Its files stay where they are.
    Forget {
        /// namespace.name
        name: String,
    },
}

pub fn run_catalog(args: CatalogArgs) -> Result<()> {
    let Some(catalog) = Catalog::from_env()? else { bail!("SIGLAKE_CATALOG names no catalog") };
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    rt.block_on(async {
        match args.action {
            CatalogAction::List { namespace } => {
                for (table, location) in catalog.tables(&namespace).await? {
                    println!("{}", json!({"table": table.to_string(), "metadata_location": location, "version": version_of(&location)}));
                }
            }
            CatalogAction::Namespaces => {
                for namespace in catalog.namespaces().await? {
                    println!("{}", json!({"namespace": namespace}));
                }
            }
            CatalogAction::Where { name } => {
                let table = TableName::parse(&name)?;
                let Some(location) = catalog.current(&table).await? else { bail!("the catalog at {} has no table {table}", catalog.place()) };
                println!("{}", json!({"table": table.to_string(), "metadata_location": location, "version": version_of(&location)}));
            }
            CatalogAction::Register { sink, region, name } => {
                let Some(store) = Store::open(&sink, &region)? else { bail!("give the table's location, not null") };
                // The table as its directory has it, whatever the catalog says.
                let store = Store { pointer: None, ..store };
                let table = match name {
                    Some(name) => TableName::parse(&name)?,
                    None => TableName::of_location(&store.url)?,
                };
                let Some(newest) = crate::iceberg::versions_to_the_newest(&store).await?.last().copied() else { bail!("{} holds no table kept by its own directory", store.url) };
                if catalog.current(&table).await?.is_some() {
                    bail!("the catalog at {} has a table {table} already", catalog.place());
                }
                let from = store.key(&format!("metadata/v{newest}.metadata.json"));
                let document = store.store.get(&from).await.with_context(|| format!("get {from}"))?.bytes().await?;
                let relative = metadata_name(newest);
                store.store.put(&store.key(&relative), document.into()).await.with_context(|| format!("put {relative}"))?;
                let location = store.url_for(&relative);
                if !catalog.swap(&table, None, &location).await? {
                    let _ = store.store.delete(&store.key(&relative)).await;
                    bail!("the catalog at {} has a table {table} already", catalog.place());
                }
                println!("{}", json!({"table": table.to_string(), "metadata_location": location, "version": newest}));
            }
            CatalogAction::Forget { name } => {
                let table = TableName::parse(&name)?;
                println!("{}", json!({"table": table.to_string(), "forgotten": catalog.forget(&table).await?}));
            }
        }
        Ok(())
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn a_metadata_file_says_its_version() {
        assert_eq!(version_of("s3://b/t/metadata/v12.metadata.json"), Some(12));
        assert_eq!(version_of("s3://b/t/metadata/00012-2cd22b57-5127-4198-92ba-e4e67c79821b.metadata.json"), Some(12));
        assert_eq!(version_of("metadata/1234567-2cd22b57-5127-4198-92ba-e4e67c79821b.metadata.json"), Some(1234567));
        assert_eq!(version_of("metadata/00012-not-a-uuid.metadata.json"), None);
        assert_eq!(version_of("metadata/v12.files.json.zst"), None);
        let name = metadata_name(7);
        assert!(name.starts_with("metadata/00007-"));
        assert_eq!(version_of(&name), Some(7));
        assert_ne!(name, metadata_name(7));
    }

    #[test]
    fn a_table_is_where_its_metadata_is_under() {
        assert_eq!(location_of("s3://bucket/root/acme/logs/metadata/00012-0192f3a1.metadata.json"), Some("s3://bucket/root/acme/logs"));
        assert_eq!(location_of("file:///data/t/metadata/v3.metadata.json"), Some("file:///data/t"));
        assert_eq!(location_of("s3://bucket/root/acme/logs/00012.metadata.json"), None);
        assert_eq!(location_of("s3://bucket/metadata/old/00012.metadata.json"), None);
    }

    #[test]
    fn a_table_is_named_by_its_namespace() {
        assert_eq!(TableName::parse("a.b.logs").unwrap(), TableName { namespace: "a.b".into(), table: "logs".into() });
        assert!(TableName::parse("logs").is_err());
        assert_eq!(TableName::of_location("s3://bucket/runs/h1b-12131934/").unwrap().to_string(), "default.h1b_12131934");
        assert_eq!(without_password("postgres://siglake:secret@db:5432/catalog"), "postgres://db:5432/catalog");
    }

    /// Of a swap that no connection could be had for, and of one that the
    /// database said it did not make, nothing is in doubt. Of one whose
    /// connection broke, or whose database is going down, it is.
    #[tokio::test]
    async fn a_swap_that_was_never_sent_or_was_refused_was_not_made() {
        let nobody = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let err = Catalog::postgres(&format!("postgres://nobody@{nobody}/none")).swap(&fresh("tests"), Some("a"), "b").await.unwrap_err();
        assert!(away(&err) && !may_have_been_made(&err), "{err:#}");
        assert!(may_have_been_made(&anyhow::Error::new(Away::said("no answer"))));
        for refused in ["25006", "42501", "53100", "55P03", "57014", "40001"] {
            assert!(says_no(Some(Severity::Error), refused), "{refused}");
        }
        for unsaid in ["08006", "08P01", "40003", "57P01", "57P02", "57P03", "58030", "XX000"] {
            assert!(!says_no(Some(Severity::Error), unsaid), "{unsaid}");
        }
        // The same codes from a database that falls over as it makes the
        // change, from one or a go-between that ends the connection, and
        // from one that does not say how grave it is.
        for (severity, state) in [(Some(Severity::Panic), "53100"), (Some(Severity::Panic), "53000"), (Some(Severity::Panic), "42501"), (Some(Severity::Fatal), "57014"), (None, "25006")] {
            assert!(!says_no(severity, state), "{severity:?} {state}");
        }
    }

    #[test]
    fn a_value_is_written_into_a_statement_as_the_database_reads_it() {
        assert_eq!(quoted("s3://b/t").unwrap(), "'s3://b/t'");
        assert_eq!(quoted("it's").unwrap(), "'it''s'");
        assert_eq!(quoted(r"a\'; b").unwrap(), r" E'a\\''; b'");
        assert!(quoted("a\0b").is_err());
        // What one value says is not read for the place of another.
        let all = ["x".to_string(), "y'".to_string()];
        assert_eq!(written("a = $1 AND b = ANY($2) AND c > $3::bigint AND d = $1", &[Text("$2"), Texts(&all), Number(-7)]).unwrap(), "a = '$2' AND b = ANY(ARRAY['x','y''']::text[]) AND c > (-7)::bigint AND d = '$2'");
        assert_eq!(written("a = ANY($1)", &[Texts(&[])]).unwrap(), "a = ANY(ARRAY[]::text[])");
        assert!(written("a = $2", &[Text("x")]).is_err());
        assert!(written("a = $0", &[Text("x")]).is_err());
    }

    #[test]
    fn a_statement_waits_for_a_lock_for_as_long_as_is_said() {
        for unsaid in [None, Some(""), Some(" ")] {
            assert_eq!(lock_wait(unsaid).unwrap(), LOCK_WAIT);
        }
        assert_eq!(lock_wait(Some("2.5")).unwrap(), Duration::from_millis(2500));
        assert_eq!(lock_wait(Some("0")).unwrap(), Duration::ZERO);
        for wrong in ["-1", "3601", "NaN", "5s", "inf"] {
            assert!(format!("{:#}", lock_wait(Some(wrong)).unwrap_err()).contains(&format!("{wrong:?}")), "{wrong}");
        }
        assert_eq!(bounded("SELECT 1", Duration::ZERO), "SELECT 1");
        assert_eq!(bounded("SELECT 1", Duration::from_secs(7)), "SELECT set_config('lock_timeout', '7000ms', true), set_config('statement_timeout', '9000ms', true); SELECT 1");
        // Nothing would be no bound at all.
        assert!(bounded("SELECT 1", Duration::from_micros(3)).contains("'1ms'"));
        // Whoever asked is there to be told of it.
        for secs in [0, 1, 5, 60] {
            let (lock, whole, answer) = (Duration::from_secs(secs), ends_within(Duration::from_secs(secs)), answers_within(Duration::from_secs(secs)));
            assert!(answer >= ANSWER_WITHIN && whole < answer && whole >= lock + Duration::from_secs(2), "{secs}: {whole:?} of {answer:?}");
        }
    }

    /// A database of a test's own beside the one at `url`: what is locked in
    /// it keeps no other test waiting.
    pub(crate) async fn own_database(url: &str) -> String {
        let name = format!("own_{}", uuid::Uuid::now_v7().simple());
        crate::iceberg::tests::session(url).await.batch_execute(&format!("CREATE DATABASE {name}")).await.unwrap();
        let (place, settings) = url.split_once('?').map_or((url, String::new()), |(place, settings)| (place, format!("?{settings}")));
        format!("{}/{name}{settings}", place.rsplit_once('/').unwrap().0)
    }

    pub(crate) async fn drop_database(url: &str, own: &str) {
        let name = own.split('?').next().unwrap().rsplit('/').next().unwrap();
        crate::iceberg::tests::session(url).await.batch_execute(&format!("DROP DATABASE {name} WITH (FORCE)")).await.unwrap();
    }

    /// In a real database, where `SIGLAKE_TEST_CATALOG` names one, with
    /// everything in it locked and then with one row: whatever the catalog
    /// asks waits for no longer than it may, is ended there and says so.
    /// That is told as a catalog that is away, and a swap of it was not
    /// made. The connection stays, and has no setting left on it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn whatever_is_asked_waits_for_a_lock_no_longer_than_it_may() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, own) = (url.trim(), own_database(url.trim()).await);
        let lock_wait = Duration::from_millis(500);
        let catalog = Catalog::postgres_waiting(&own, lock_wait);
        let (table, new) = (fresh("one"), fresh("one"));
        assert!(catalog.swap(&table, None, "a").await.unwrap());
        assert!(catalog.keep(&table, "w", 60_000).await.unwrap().is_some());
        catalog.compactors("c", &[], 60_000).await.unwrap();
        let slot = match &catalog.kept {
            Kept::Postgres { client, .. } => client,
            Kept::Memory { .. } => unreachable!(),
        };
        let connection = slot.read().await.clone().unwrap();
        let holder = crate::iceberg::tests::session(&own).await;

        // Each with what it waits for: every row, or the row that a swap
        // changes, or the one that another is putting in.
        let everything = "LOCK TABLE iceberg_tables, iceberg_namespace_properties, siglake_keepers, siglake_compactors IN ACCESS EXCLUSIVE MODE".to_string();
        let row = |of: &str| format!("SELECT 1 FROM {of} FOR UPDATE");
        let put = format!("INSERT INTO iceberg_tables VALUES ('{CATALOG_NAME}', '{}', '{}', 'x', NULL, 'TABLE')", new.namespace, new.table);
        let mut waited = 0;
        for (locked_by, asks) in [(everything, &["current", "currents", "namespaces", "tables", "every", "swap", "new", "keep", "give up", "forget", "compactors", "anew"][..]), (row("siglake_keepers"), &["keep", "give up"]), (row("iceberg_tables"), &["swap", "forget"]), (row("siglake_compactors"), &["compactors"]), (put, &["new"])] {
            holder.batch_execute(&format!("BEGIN; {locked_by}")).await.unwrap();
            for ask in asks {
                let (from, before) = (std::time::Instant::now(), locks_waited_out());
                let err = match *ask {
                    "current" => catalog.current(&table).await.map(drop),
                    "currents" => catalog.currents(&[table.namespace.clone()]).await.map(drop),
                    "namespaces" => catalog.namespaces().await.map(drop),
                    "tables" => catalog.tables(&table.namespace).await.map(drop),
                    "every" => catalog.every_table().await.map(drop),
                    "swap" => catalog.swap(&table, Some("a"), "b").await.map(drop),
                    "new" => catalog.swap(&new, None, "b").await.map(drop),
                    "keep" => catalog.keep(&table, "w", 60_000).await.map(drop),
                    "give up" => catalog.give_up(&table, "w").await.map(drop),
                    "forget" => catalog.forget(&table).await.map(drop),
                    "compactors" => catalog.compactors("c", &[], 60_000).await.map(drop),
                    _ => catalog.another().reached().await,
                }
                .expect_err(ask);
                let (took, said) = (from.elapsed(), format!("{err:#}"));
                assert!(took >= lock_wait && took < lock_wait * 2, "{ask}, {locked_by}: {took:?}");
                assert!(said.contains("another session of the catalog's database has it locked, and this waited for 0.5 s"), "{ask}: {said}");
                assert!(waited_out(&err) && away(&err) && !may_have_been_made(&err), "{ask}: {said}");
                assert!(locks_waited_out() > before, "{ask}");
                waited += 1;
            }
            let others = holder.query_one("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state <> 'idle'", &[]).await.unwrap();
            assert_eq!(others.get::<_, i64>(0), 0, "{locked_by}");
            holder.batch_execute("ROLLBACK").await.unwrap();
        }
        assert_eq!(waited, 18);
        // Let go of, all of it is as it was, over the same connection.
        assert_eq!(catalog.current(&table).await.unwrap().as_deref(), Some("a"));
        assert_eq!(catalog.current(&new).await.unwrap(), None);
        assert!(catalog.swap(&table, Some("a"), "b").await.unwrap());
        assert_eq!(catalog.keep(&table, "w", 60_000).await.unwrap().unwrap().0, "w");
        assert!(slot.read().await.as_ref().is_some_and(|held| Arc::ptr_eq(held, &connection)));
        for setting in ["lock_timeout", "statement_timeout"] {
            assert_eq!(connection.query_one(&format!("SHOW {setting}"), &[]).await.unwrap().get::<_, String>(0), "0");
        }
        // And whatever a name has in it, it is that name.
        let odd = TableName { namespace: r"it's \ $1 'x".to_string(), table: "ä\n--".to_string() };
        assert!(catalog.swap(&odd, None, r"a\'b").await.unwrap());
        assert_eq!(catalog.current(&odd).await.unwrap().as_deref(), Some(r"a\'b"));
        assert_eq!(catalog.tables(&odd.namespace).await.unwrap(), [(odd.clone(), r"a\'b".to_string())]);
        assert!(catalog.forget(&odd).await.unwrap());
        // But for one that no text of the database can have: that is not
        // sent, and the swap is known not to have been made.
        let none = catalog.swap(&TableName { table: "a\0b".to_string(), ..odd }, Some("a"), "b").await.unwrap_err();
        assert!(!may_have_been_made(&none) && !away(&none), "{none:#}");
        drop_database(url, &own).await;
    }

    /// In a real database: a swap that waits for its table, then for its turn
    /// at a row, and then for the row, for less than it may for each but for
    /// longer than its answer is awaited in all, is ended there before that.
    /// It is told so, and nothing of it is left behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_statement_that_waits_for_one_lock_after_another_ends_before_its_answer_is_given_up() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, own) = (url.trim(), own_database(url.trim()).await);
        let catalog = Catalog::postgres(&own);
        let table = fresh("queued");
        assert!(catalog.swap(&table, None, "a").await.unwrap());
        let session = || crate::iceberg::tests::session(&own);
        let (holds, first_in_turn, locks, looker) = (session().await, session().await, session().await, session().await);
        let row = format!("SELECT 1 FROM iceberg_tables WHERE table_name = '{}' FOR UPDATE", table.table);
        holds.batch_execute(&format!("BEGIN; {row}")).await.unwrap();
        // Of the table: what keeps changes out, and not those who only hold a row.
        locks.batch_execute("BEGIN; LOCK TABLE iceberg_tables IN SHARE MODE").await.unwrap();
        first_in_turn.batch_execute("SET lock_timeout = 3300").await.unwrap();
        let begun = std::time::Instant::now();
        let turn = tokio::spawn(async move { first_in_turn.batch_execute(&row).await.unwrap_err() });
        let lets_go = tokio::spawn(async move {
            tokio::time::sleep(LOCK_WAIT * 17 / 20).await;
            locks.batch_execute("ROLLBACK").await.unwrap();
        });
        let err = catalog.swap(&table, Some("a"), "b").await.unwrap_err();
        let took = begun.elapsed();
        assert!(took > LOCK_WAIT * 2 && took < ANSWER_WITHIN, "{took:?}");
        assert!(waited_out(&err) && away(&err) && !may_have_been_made(&err), "{err:#}");
        assert!(format!("{err:#}").contains("the catalog's database ended this before it was done"), "{err:#}");
        assert_eq!(turn.await.unwrap().code(), Some(&SqlState::LOCK_NOT_AVAILABLE));
        lets_go.await.unwrap();
        let waits = looker.query_one("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'", &[]).await.unwrap();
        assert_eq!(waits.get::<_, i64>(0), 0);
        holds.batch_execute("ROLLBACK").await.unwrap();
        assert!(catalog.swap(&table, Some("a"), "b").await.unwrap());
        drop_database(url, &own).await;
    }

    /// In a real database, while all of it is locked: of three who ask on the
    /// one connection each waits behind the one before, and the third for
    /// longer than its answer is awaited. It is told so, and the connection,
    /// which answered the others, is kept: what is left on it is ended there
    /// in its turn, and nothing is left with a connection that nobody has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_connection_that_answers_others_is_kept_where_one_waited_in_vain() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, own) = (url.trim(), own_database(url.trim()).await);
        let catalog = Catalog::postgres(&own);
        let table = fresh("queued");
        assert!(catalog.swap(&table, None, "a").await.unwrap());
        let Kept::Postgres { client: slot, .. } = &catalog.kept else { unreachable!() };
        let connection = slot.read().await.clone().unwrap();
        let (locks, looker) = (crate::iceberg::tests::session(&own).await, crate::iceberg::tests::session(&own).await);
        let mut mine: Vec<i32> = Vec::new();
        for session in [&locks, &looker] {
            mine.push(session.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0));
        }
        let others = || async { looker.query_one("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> ALL($1)", &[&mine]).await.unwrap().get::<_, i64>(0) };
        locks.batch_execute("BEGIN; LOCK TABLE iceberg_tables IN ACCESS EXCLUSIVE MODE").await.unwrap();
        let begun = std::time::Instant::now();
        let ask = || async {
            let err = catalog.current(&table).await.unwrap_err();
            (waited_out(&err), away(&err), begun.elapsed().as_millis() as u64)
        };
        let (one, two, three) = tokio::join!(ask(), ask(), ask());
        let mut told = [one, two, three];
        told.sort_by_key(|(.., at)| *at);
        assert_eq!(told.map(|(waited_out, away, _)| (waited_out, away)), [(true, true), (true, true), (false, true)], "{told:?}");
        assert!(told[2].2 < (ANSWER_WITHIN + Duration::from_millis(500)).as_millis() as u64, "{told:?}");
        assert_eq!(others().await, 1);
        assert!(slot.read().await.as_ref().is_some_and(|held| Arc::ptr_eq(held, &connection)));
        locks.batch_execute("ROLLBACK").await.unwrap();
        assert_eq!(catalog.current(&table).await.unwrap().as_deref(), Some("a"));
        assert_eq!(others().await, 1);
        drop_database(url, &own).await;
    }

    /// In a real database, with the rows of five tables held: their changes
    /// wait for them on no more connections than a program may have, those
    /// of a sixth table go on, and each of the five is told that its wait was
    /// in vain, be it for the row or for its turn. A change that nobody
    /// waits for any more has its place until the database has ended it. Let
    /// go of, all are made, over the one connection.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn while_five_tables_are_locked_a_sixth_goes_on_and_the_connections_are_few() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, run) = (url.trim(), format!("aside_{}", uuid::Uuid::now_v7().simple()));
        let catalog = Catalog::postgres(&format!("{url}{}application_name={run}", if url.contains('?') { '&' } else { '?' }));
        let (held, free): (Vec<_>, _) = ((0..5).map(|_| fresh(&run)).collect(), fresh("free"));
        for table in held.iter().chain([&free]) {
            assert!(catalog.swap(table, None, "a").await.unwrap());
        }
        let (holder, looker) = (crate::iceberg::tests::session(url).await, crate::iceberg::tests::session(url).await);
        let sessions = || async { looker.query_one("SELECT count(*) FROM pg_stat_activity WHERE application_name = $1", &[&run]).await.unwrap().get::<_, i64>(0) as usize };
        assert_eq!((sessions().await, CONNECTIONS), (1, 4));
        holder.batch_execute("BEGIN").await.unwrap();
        assert_eq!(holder.query("SELECT 1 FROM iceberg_tables WHERE table_namespace = $1 FOR UPDATE", &[&run]).await.unwrap().len(), 5);

        let swap = |table: &TableName| {
            let (catalog, table) = (catalog.clone(), table.clone());
            tokio::spawn(async move {
                let from = std::time::Instant::now();
                (catalog.swap(&table, Some("a"), "b").await, from.elapsed())
            })
        };
        // Of those that wait, the first three are left alone after a while,
        // and two more come: their places are not free yet.
        let left: Vec<_> = held[..3].iter().map(swap).collect();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(sessions().await, CONNECTIONS);
        left.iter().for_each(|swap| swap.abort());
        let before = locks_waited_out();
        let waiting: Vec<_> = held.iter().map(swap).collect();
        let (from, mut at, mut most, mut slowest) = (std::time::Instant::now(), "a".to_string(), 0, Duration::ZERO);
        for n in 0.. {
            let (asked, next) = (std::time::Instant::now(), format!("s{n}"));
            assert!(catalog.swap(&free, Some(&at), &next).await.unwrap());
            (at, slowest, most) = (next, slowest.max(asked.elapsed()), most.max(sessions().await));
            if from.elapsed() > LOCK_WAIT * 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(most, CONNECTIONS);
        assert!(slowest < Duration::from_millis(900), "{slowest:?}");
        for swap in waiting {
            let (told, took) = swap.await.unwrap();
            let err = told.unwrap_err();
            assert!(waited_out(&err) && !may_have_been_made(&err), "{err:#}");
            assert!(took >= LOCK_WAIT && took < LOCK_WAIT * 3 / 2, "{took:?}");
        }
        assert!(locks_waited_out() >= before + 5);
        holder.batch_execute("ROLLBACK").await.unwrap();
        for table in &held {
            assert!(catalog.swap(table, Some("a"), "b").await.unwrap());
            assert!(catalog.forget(table).await.unwrap());
        }
        assert!(catalog.forget(&free).await.unwrap());
        let from = std::time::Instant::now();
        while sessions().await != 1 {
            assert!(from.elapsed() < Duration::from_secs(5), "{} are left", sessions().await);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// In a real database that takes no other connection of a program, or
    /// takes it and says nothing: a change that meets a lock waits for it on
    /// the one there is, for as long as it may, and is made there where it is
    /// let go of before that. The place it had for another is free again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn where_no_other_connection_is_to_be_had_a_change_waits_on_the_one_there_is() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        for says_nothing in [false, true] {
            let way = crate::iceberg::tests::Way::to(url.trim()).await;
            let (catalog, table) = (Catalog::postgres(&way.url), fresh("alone"));
            assert!(catalog.swap(&table, None, "a").await.unwrap());
            way.takes_no_more(says_nothing);
            let holder = crate::iceberg::tests::session(url.trim()).await;
            for (held_for, made) in [(LOCK_WAIT * 2, false), (LOCK_WAIT / 2, true)] {
                holder.batch_execute("BEGIN").await.unwrap();
                assert_eq!(holder.query("SELECT 1 FROM iceberg_tables WHERE table_namespace = $1 AND table_name = $2 FOR UPDATE", &[&table.namespace, &table.table]).await.unwrap().len(), 1);
                let from = std::time::Instant::now();
                let lets_go = async {
                    tokio::time::sleep(held_for).await;
                    holder.batch_execute("ROLLBACK").await.unwrap();
                };
                let ((told, took), ()) = tokio::join!(async { (catalog.swap(&table, Some("a"), "b").await, from.elapsed()) }, lets_go);
                assert!(took >= held_for.min(LOCK_WAIT) && took < held_for.min(LOCK_WAIT) + Duration::from_millis(700), "{says_nothing}: {took:?}");
                assert_eq!(told.is_ok_and(|swapped| swapped), made, "{says_nothing}");
            }
            assert!(catalog.forget(&table).await.unwrap());
            assert_eq!(catalog.aside.available_permits(), ASIDE, "{says_nothing}");
        }
    }

    /// A name no other test, and no earlier run of this one, has used: the
    /// database the tests may be given outlives them.
    pub(crate) fn fresh(namespace: &str) -> TableName {
        TableName { namespace: namespace.to_string(), table: format!("t_{}", uuid::Uuid::now_v7().simple()) }
    }

    async fn swaps(catalog: Arc<Catalog>) {
        let namespace = format!("ns_{}", uuid::Uuid::now_v7().simple());
        let table = fresh(&namespace);
        assert_eq!(catalog.current(&table).await.unwrap(), None);
        assert!(!catalog.swap(&table, Some("a"), "b").await.unwrap());
        assert!(catalog.swap(&table, None, "a").await.unwrap());
        assert!(!catalog.swap(&table, None, "b").await.unwrap());
        assert!(catalog.swap(&table, Some("a"), "b").await.unwrap());
        assert!(!catalog.swap(&table, Some("a"), "c").await.unwrap());
        assert_eq!(catalog.current(&table).await.unwrap().as_deref(), Some("b"));
        assert_eq!(catalog.tables(&namespace).await.unwrap(), vec![(table.clone(), "b".to_string())]);
        // Asked of several namespaces at once, one of them without tables.
        let other = fresh(&format!("{namespace}_other"));
        assert!(catalog.swap(&other, None, "o").await.unwrap());
        let mut all = catalog.currents(&[namespace.clone(), other.namespace.clone(), format!("{namespace}_none")]).await.unwrap();
        all.sort_by(|a, b| a.1.cmp(&b.1));
        assert_eq!(all, vec![(table.clone(), "b".to_string()), (other.clone(), "o".to_string())]);
        assert_eq!(catalog.currents(&[]).await.unwrap(), vec![]);
        assert!(catalog.forget(&other).await.unwrap());
        let every = catalog.every_table().await.unwrap();
        assert!(every.contains(&table) && every.windows(2).all(|pair| (&pair[0].namespace, &pair[0].table) <= (&pair[1].namespace, &pair[1].table)), "{every:?}");

        // Thirty-two at once for the place after `b`, each over a
        // connection of its own: one of them has it.
        let tries: Vec<_> = (0..32)
            .map(|n| {
                let (catalog, table) = (catalog.another(), table.clone());
                tokio::spawn(async move { catalog.swap(&table, Some("b"), &format!("c{n}")).await.unwrap().then_some(n) })
            })
            .collect();
        let mut won = Vec::new();
        for attempt in tries {
            won.extend(attempt.await.unwrap());
        }
        assert_eq!(won.len(), 1, "{won:?}");
        assert_eq!(catalog.current(&table).await.unwrap(), Some(format!("c{}", won[0])));

        assert!(catalog.forget(&table).await.unwrap());
        assert!(!catalog.forget(&table).await.unwrap());
        assert_eq!(catalog.current(&table).await.unwrap(), None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_swap_lands_only_on_what_was_expected() {
        swaps(Catalog::memory()).await;
        // And in the database the tests are given, when they are given one.
        if std::env::var("SIGLAKE_TEST_CATALOG").is_ok_and(|url| !url.trim().is_empty()) {
            swaps(Catalog::for_tests()).await;
        }
    }

    async fn keeps(catalog: Arc<Catalog>) {
        let table = fresh("keepers");
        let holder = |held: Option<(String, i64)>| held.map(|(holder, left)| (holder, left > 0));
        // Nobody keeps it: the first to ask does.
        assert_eq!(holder(catalog.keep(&table, "a", 60_000).await.unwrap()), Some(("a".to_string(), true)));
        // Another asking is told who has it, and how long is left of that.
        let (name, left) = catalog.another().keep(&table, "b", 60_000).await.unwrap().unwrap();
        assert!(name == "a" && left > 50_000 && left <= 60_000, "{name} {left}");
        // Its own asking again is the whole of the time again.
        let (name, left) = catalog.keep(&table, "a", 300_000).await.unwrap().unwrap();
        assert!(name == "a" && left > 290_000, "{name} {left}");
        // Only the one that keeps it gives it up, and then it is anyone's.
        assert!(!catalog.give_up(&table, "b").await.unwrap());
        assert!(catalog.give_up(&table, "a").await.unwrap());
        // (Half a second: on a machine busy with the other tests, the
        // answer itself has taken longer than forty milliseconds.)
        assert_eq!(holder(catalog.keep(&table, "b", 500).await.unwrap()), Some(("b".to_string(), true)));
        // And a time that has run out is anyone's.
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        assert_eq!(holder(catalog.keep(&table, "a", 60_000).await.unwrap()), Some(("a".to_string(), true)));
        assert!(catalog.give_up(&table, "a").await.unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_database_that_cannot_be_reached_is_away() {
        // Nothing listens there.
        let refused = Catalog::postgres("postgres://127.0.0.1:1/none").current(&fresh("away")).await.unwrap_err();
        assert!(away(&refused), "{refused:#}");
        assert!(away(&anyhow::Error::new(Away::said("refused")).context("w.logs")));
        // A URL that cannot be read, and what is none of the catalog's.
        let unread = Catalog::postgres("postgres://127.0.0.1:port/none").current(&fresh("away")).await.unwrap_err();
        assert!(!away(&unread), "{unread:#}");
        assert!(!away(&anyhow!("the store")));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_database_that_takes_a_connection_and_says_nothing_is_away() {
        // The system takes connections for a listener nobody accepts from,
        // and nothing is ever said on them.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let catalog = Catalog::postgres(&format!("postgres://siglake@127.0.0.1:{}/none", listener.local_addr().unwrap().port()));
        let began = std::time::Instant::now();
        let table = fresh("silent");
        let (one, other) = tokio::join!(catalog.current(&table), catalog.current(&table));
        let took = began.elapsed();
        for answer in [one, other] {
            let err = answer.unwrap_err();
            assert!(away(&err), "{err:#}");
        }
        // Both in the time of one try: the one that waited behind the
        // other was told what it found, and so is one that asks just after.
        assert!(took >= CONNECT_WITHIN && took < CONNECT_WITHIN * 2 - std::time::Duration::from_millis(200), "{took:?}");
        let just_after = std::time::Instant::now();
        assert!(away(&catalog.reached().await.unwrap_err()));
        assert!(just_after.elapsed() < std::time::Duration::from_millis(200), "{:?}", just_after.elapsed());
        // And asked a second later, it tries again.
        tokio::time::sleep(TRY_AGAIN_AFTER).await;
        let again = std::time::Instant::now();
        assert!(away(&catalog.current(&table).await.unwrap_err()));
        assert!(again.elapsed() >= CONNECT_WITHIN, "{:?}", again.elapsed());
        // A catalog that is there is reached.
        Catalog::memory().reached().await.unwrap();
        if std::env::var("SIGLAKE_TEST_CATALOG").is_ok_and(|url| !url.trim().is_empty()) {
            Catalog::for_tests().reached().await.unwrap();
        }
        drop(listener);
    }

    /// Over TLS, when the tests are given a database that speaks it:
    /// `SIGLAKE_TEST_CATALOG_TLS`, a URL with `sslmode=require`, and
    /// `SIGLAKE_CATALOG_CA` for the authority that signed its certificate.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_catalog_is_reached_over_tls() {
        let Ok(url) = std::env::var("SIGLAKE_TEST_CATALOG_TLS") else { return };
        assert!(url.contains("sslmode=require"), "the URL does not ask for TLS");
        swaps(Catalog::postgres(&url)).await;
        // And not by a program that does not know the authority.
        if let Ok(ca) = std::env::var("SIGLAKE_CATALOG_CA") {
            std::env::remove_var("SIGLAKE_CATALOG_CA");
            let unknown = Catalog::postgres(&url).current(&fresh("tls")).await;
            std::env::set_var("SIGLAKE_CATALOG_CA", ca);
            assert!(unknown.is_err(), "a certificate nobody vouches for was taken");
        }
    }

    async fn lists(catalog: Arc<Catalog>) {
        // Namespaces of this test's own: the database may have compactors
        // of other namespaces at work, which are none of its business.
        let ns = |name: &str| format!("{name}_{}", uuid::Uuid::now_v7().simple());
        let (one, two) = (ns("one"), ns("two"));
        let of = |all: Vec<(String, String)>, namespace: &str| -> Vec<String> { all.into_iter().filter(|(_, of)| of == namespace).map(|(name, _)| name).collect() };
        let (a, b, c) = (ns("a"), ns("b"), ns("c"));
        let said = catalog.compactors(&b, &[one.clone(), two.clone()], 60_000).await.unwrap();
        assert_eq!((of(said.clone(), &one), of(said, &two)), (vec![b.clone()], vec![b.clone()]));
        // Another, of one of the two namespaces, as another program says it.
        let said = catalog.another().compactors(&a, std::slice::from_ref(&one), 150).await.unwrap();
        assert_eq!((of(said.clone(), &one), of(said, &two)), (vec![a.clone(), b.clone()], vec![b.clone()]));
        // Its time runs out, and it is on the list no longer.
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let said = catalog.compactors(&b, &[one.clone(), two.clone()], 60_000).await.unwrap();
        assert_eq!(of(said, &one), vec![b.clone()]);
        // One that leaves is off it at once, for every namespace it had.
        let said = catalog.compactors(&c, std::slice::from_ref(&two), 60_000).await.unwrap();
        assert_eq!((of(said.clone(), &one), of(said, &two)), (vec![b.clone()], vec![b.clone(), c.clone()]));
        catalog.compactor_gone(&b).await.unwrap();
        let said = catalog.compactors(&c, std::slice::from_ref(&two), 60_000).await.unwrap();
        assert_eq!((of(said.clone(), &one), of(said, &two)), (vec![], vec![c.clone()]));
        catalog.compactor_gone(&c).await.unwrap();
    }

    /// A table of a server has runtimes of its own, which end when it is
    /// closed: the catalog's connection, which the server's tables share,
    /// is the same one afterwards.
    #[test]
    fn a_connection_outlives_the_runtime_it_was_first_asked_from() {
        let catalog = Catalog::for_tests();
        let table = TableName::parse(&format!("outlives_{}.t", uuid::Uuid::now_v7().simple())).unwrap();
        let held = |rt: &tokio::runtime::Runtime| match &catalog.kept {
            Kept::Postgres { client, .. } => rt.block_on(client.read()).clone(),
            Kept::Memory { .. } => None,
        };
        let first = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        assert_eq!(first.block_on(catalog.current(&table)).unwrap(), None);
        let before = held(&first);
        drop(first);
        let second = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        assert_eq!(second.block_on(catalog.current(&table)).unwrap(), None);
        match (before, held(&second)) {
            (Some(before), Some(after)) => assert!(Arc::ptr_eq(&before, &after) && !after.is_closed(), "the connection was made again"),
            (None, None) => {}
            _ => panic!("a connection came or went"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_compactor_is_listed_until_its_time_runs_out_or_it_leaves() {
        lists(Catalog::memory()).await;
        // One of every namespace is listed under the empty name.
        let catalog = Catalog::memory();
        assert_eq!(catalog.compactors("all", &[], 60_000).await.unwrap(), [("all".to_string(), String::new())]);
        if std::env::var("SIGLAKE_TEST_CATALOG").is_ok_and(|url| !url.trim().is_empty()) {
            lists(Catalog::for_tests()).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_writer_at_a_time_keeps_a_table() {
        keeps(Catalog::memory()).await;
        if std::env::var("SIGLAKE_TEST_CATALOG").is_ok_and(|url| !url.trim().is_empty()) {
            keeps(Catalog::for_tests()).await;
        }
    }
}
