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
//! And it keeps what the compactors of one table say to each other, in two
//! tables more: `siglake_asks`, where the one that keeps a table asks for
//! help with its merges, and `siglake_claims`, where whoever begins a merge
//! says which of the table's commits it is of ([`Catalog::claim`]). Neither
//! is there before something asks or claims. A merge is put in its table by
//! the swap alone, which is right without them: they keep two from the same
//! work, and no row in its place.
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

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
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
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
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
    Memory { tables: Mutex<HashMap<TableName, String>>, keepers: Mutex<HashMap<TableName, (String, i64)>>, compactors: Mutex<HashMap<(String, String), i64>>, said: Mutex<Said>, away: std::sync::atomic::AtomicBool },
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
/// or starting, or a statement ended there because it waited for too long,
/// now or a moment ago ([`waited_out`]). Not what the URL says wrongly, who
/// it says we are, or what else the database answers.
pub fn away(err: &anyhow::Error) -> bool {
    let lost = |of: &tokio_postgres::Error| {
        of.is_closed()
            || std::error::Error::source(of).is_some_and(|cause| cause.is::<std::io::Error>())
            || of.code().is_some_and(|state| matches!(state.code(), "57P01" | "57P02" | "57P03"))
    };
    waited_out(err) || err.chain().any(|cause| cause.is::<Away>() || cause.downcast_ref::<tokio_postgres::Error>().is_some_and(lost))
}

/// A lock wait that ended a try a moment ago, remembered so callers asking
/// within [`TRY_AGAIN_AFTER`] see a lock wait and retry without waiting on
/// the database or counting a second statement.
#[derive(Debug)]
struct Locked(String);

impl std::fmt::Display for Locked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Locked {}

/// What a slow failed try in `Catalog::client` found, kept for
/// [`TRY_AGAIN_AFTER`] so callers behind it see the same kind of failure.
#[derive(Clone, Copy)]
enum Silent {
    Away,
    Locked,
}

/// Whether `err` is of a statement that the catalog's database ended before
/// it was done, since it had waited for as long as it may ([`LOCK_WAIT`]):
/// nothing of it was done, and it is asked again. Or of what was not sent,
/// since a try a moment before it ended so (`Locked`).
pub fn waited_out(err: &anyhow::Error) -> bool {
    ended_for(err).is_some() || err.chain().any(|cause| cause.is::<Locked>())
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
    /// When a slow try to connect or check its database last failed, and
    /// whether it was for a lock wait or something else.
    silent: Mutex<Option<(std::time::Instant, Silent)>>,
    /// The places of the changes that wait for a lock ([`ASIDE`]).
    aside: Arc<Semaphore>,
    /// What this program knows of the tables of asks and claims:
    /// [`UNKNOWN`], [`SEEN`] or [`READY`].
    said: AtomicU8,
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
    /// How far a test has turned the clock that asks and claims go by, of a
    /// catalog held in memory.
    #[cfg(test)]
    ahead: std::sync::atomic::AtomicI64,
    /// See [`Catalog::lag`].
    #[cfg(test)]
    lags: Mutex<Option<(u32, String)>>,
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
/// After a try to connect that took this long and failed, none tries for
/// this long.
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

    /// A change, and how many rows it changed.
    async fn execute(&self, sql: &str, values: &[Value<'_>]) -> Result<u64> {
        Ok(self.change(sql, values).await?.1)
    }

    /// The same with the rows it answers with, or a question that is not to
    /// have the commits wait behind it. One that meets a lock was not made
    /// there, and is sent again aside.
    async fn change(&self, sql: &str, values: &[Value<'_>]) -> Result<(Vec<Row>, u64)> {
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
        Ok(read(told(answer, self.lock_wait)?))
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

/// The tables whose keepers ask other compactors for help, each until a
/// time by the database's clock. Made, with that of the claims, by the first
/// program that asks or claims.
const ASKS: &str = "
CREATE TABLE IF NOT EXISTS siglake_asks (
    catalog_name VARCHAR(255) NOT NULL,
    table_namespace VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    keeper VARCHAR(255) NOT NULL,
    rows_waiting BIGINT NOT NULL,
    settings TEXT NOT NULL,
    most_bytes BIGINT NOT NULL,
    scheme BIGINT NOT NULL,
    until_ms BIGINT NOT NULL,
    PRIMARY KEY (catalog_name, table_namespace, table_name))";

/// The commits that are being merged, each by the one that claimed it, until
/// a time by the database's clock. A holder that is none is refused: by that
/// a claim is of all the commits of a task or of none ([`Catalog::claim`]).
const CLAIMS: &str = "
CREATE TABLE IF NOT EXISTS siglake_claims (
    catalog_name VARCHAR(255) NOT NULL,
    table_namespace VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    manifest TEXT NOT NULL,
    holder VARCHAR(255) NOT NULL,
    start_number BIGINT NOT NULL,
    row_count BIGINT NOT NULL,
    until_ms BIGINT NOT NULL,
    PRIMARY KEY (catalog_name, table_namespace, table_name, manifest))";

/// Nothing yet of the two tables above; that they are there; and that they
/// are, and that what had run out long ago is out of them.
const UNKNOWN: u8 = 0;
const SEEN: u8 = 1;
const READY: u8 = 2;

/// What has run out for so long is taken out of the two tables by the next
/// program that asks or claims for the first time: what one that died left,
/// of commits that no plan sees any more or of a table that is gone.
const LONG_AGO_MS: i64 = 24 * 3600 * 1000;

/// The scheme by which compactors share a table's merges, which an ask
/// names: one that knows another alone leaves the table to those that know
/// this one.
pub const SCHEME: i64 = 1;

/// Who claims: a compactor by its name, and by a number made at each start.
/// One that is started again under its name has not the merges its claims
/// were for, and those are not its own any more: they run out.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Claimant {
    pub name: String,
    pub start: i64,
}

impl Claimant {
    /// A start of `name`, with its number.
    pub fn new(name: &str) -> Claimant {
        Claimant { name: name.to_string(), start: uuid::Uuid::now_v7().as_u128() as i64 & i64::MAX }
    }
}

/// What the one that keeps a table asks help with, as the catalog has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ask {
    pub table: TableName,
    pub keeper: String,
    /// The rows that wait to be merged and that nobody has begun on.
    pub rows: u64,
    /// The settings its plan goes by: who goes by others leaves the table
    /// alone.
    pub settings: String,
    /// The stored bytes the sources of one merged file may come to where a
    /// merge of the table was refused for more, the least that anyone has
    /// said; nought is no bound.
    pub most_bytes: u64,
    pub scheme: i64,
    /// For how much longer it stood when the catalog was asked, by the
    /// catalog's clock: nought or less has run out.
    pub left_ms: i64,
}

/// A commit that is claimed, as the catalog has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    pub table: TableName,
    pub manifest: String,
    pub by: Claimant,
    pub rows: u64,
    /// Until when, by the catalog's clock, and for how much longer that was
    /// when the catalog was asked: nought or less has run out.
    pub until_ms: i64,
    pub left_ms: i64,
}

impl Claim {
    /// The claim as it stood: whoever made it, renewed since, it is another.
    pub(crate) fn stood(&self) -> String {
        format!("{} {} {}", self.by.start, self.until_ms, self.manifest)
    }
}

/// The asks and the claims of a whole catalog, by table and by manifest, as
/// one answer has them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Standing {
    pub asks: Vec<Ask>,
    pub claims: Vec<Claim>,
}

/// The same held in memory: of a table its ask, and of a commit its claim,
/// each with nothing yet in `left_ms`, and until when the ask is.
#[derive(Default)]
struct Said {
    asks: BTreeMap<TableName, (Ask, i64)>,
    claims: BTreeMap<(TableName, String), Claim>,
}

impl Said {
    /// What ran out long before `now` is gone.
    fn clear(&mut self, now: i64) {
        self.asks.retain(|_, (_, until)| *until > now - LONG_AGO_MS);
        self.claims.retain(|_, claim| claim.until_ms > now - LONG_AGO_MS);
    }
}

/// The lesser of two bounds of which nought is none.
fn least(one: u64, other: u64) -> u64 {
    match (one, other) {
        (0, bound) | (bound, 0) => bound,
        (one, other) => one.min(other),
    }
}

/// The same in a statement, of an ask that is there and of `said`.
fn least_said(said: &str) -> String {
    format!("COALESCE(LEAST(NULLIF(k.most_bytes, 0), NULLIF({said}, 0)), 0)")
}

/// The longest pause before a table that is said to be there and is not found
/// is made once more. Each is twice the one before it.
const LONGEST_PAUSE: Duration = Duration::from_secs(2);

/// Makes a table that was not found, by `make`. Of several programs that make
/// it at once all but one are told that it is there, which may be a moment
/// before the database finds it for them: tried again at once, they are told
/// so again. So they are to try again, after a pause.
async fn made<T, F: std::future::Future<Output = Result<T>>>(make: impl Fn() -> F) -> Result<()> {
    let mut pause = Duration::from_millis(10);
    while let Err(err) = make().await {
        let there = code_of(&err).is_some_and(|code| [&SqlState::UNIQUE_VIOLATION, &SqlState::DUPLICATE_OBJECT, &SqlState::DUPLICATE_TABLE].contains(&code));
        if !there || pause > LONGEST_PAUSE {
            return Err(err);
        }
        tokio::time::sleep(pause).await;
        pause *= 2;
    }
    Ok(())
}

/// The code of the database's own error in `err`.
fn code_of(err: &anyhow::Error) -> Option<&SqlState> {
    err.chain().find_map(|cause| cause.downcast_ref::<tokio_postgres::Error>()?.code())
}

/// Whether the database refused a claim for a commit that has become
/// another's: it has no holder for that, and so none is to be had. A row that
/// is refused for another column is no claim of anybody's, as where the table
/// was made with a column more that is to be filled.
fn is_anothers(err: &anyhow::Error) -> bool {
    let said = err.chain().find_map(|cause| cause.downcast_ref::<tokio_postgres::Error>()?.as_db_error());
    said.is_some_and(|said| *said.code() == SqlState::NOT_NULL_VIOLATION && said.column() == Some("holder"))
}

/// `err` with what was asked and, where it is that the database's user may
/// not, what the user is to be given.
fn with_the_right(err: anyhow::Error, asked: &str) -> anyhow::Error {
    let may_not = code_of(&err) == Some(&SqlState::INSUFFICIENT_PRIVILEGE);
    err.context(match (may_not, asked.starts_with("CREATE")) {
        (false, _) => asked.to_string(),
        (true, true) => format!("{asked}: the catalog's user may not make a table in the database's schema: GRANT CREATE ON SCHEMA for it, or have siglake_asks and siglake_claims made by one who may and GRANT SELECT, INSERT, UPDATE, DELETE on both"),
        (true, false) => format!("{asked}: the catalog's user may not: GRANT SELECT, INSERT, UPDATE, DELETE on siglake_asks and siglake_claims for it"),
    })
}

/// Asks nothing but whether the three tables are there.
const THERE: &str = "SELECT 1 FROM iceberg_tables LIMIT 0; SELECT 1 FROM iceberg_namespace_properties LIMIT 0; SELECT 1 FROM siglake_keepers LIMIT 0";

/// Asked for a role that may not read one of the three: whether it may make
/// tables where it would make them, in the first schema of its search path that
/// it may use. Answered with no row where one of the three is not there. It
/// makes nothing, waits for no lock on them and needs no right to them.
const MAY_MAKE: &str = "SELECT has_schema_privilege(current_schema(), 'CREATE') WHERE to_regclass('iceberg_tables') IS NOT NULL AND to_regclass('iceberg_namespace_properties') IS NOT NULL AND to_regclass('siglake_keepers') IS NOT NULL";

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
        Arc::new(Catalog { kept: Kept::Postgres { url: url.to_string(), client: RwLock::new(None), lock_wait }, silent: Default::default(), aside: Arc::new(Semaphore::new(ASIDE)), said: AtomicU8::new(UNKNOWN), #[cfg(test)] lost: Default::default(), #[cfg(test)] late: Default::default(), #[cfg(test)] asked: Default::default(), #[cfg(test)] behind: Default::default(), #[cfg(test)] sent: Default::default(), #[cfg(test)] ahead: Default::default(), #[cfg(test)] lags: Default::default() })
    }

    /// A catalog that lives and dies with the program.
    pub fn memory() -> Arc<Catalog> {
        Arc::new(Catalog { kept: Kept::Memory { tables: Mutex::new(HashMap::new()), keepers: Mutex::new(HashMap::new()), compactors: Mutex::new(HashMap::new()), said: Default::default(), away: Default::default() }, silent: Default::default(), aside: Arc::new(Semaphore::new(ASIDE)), said: AtomicU8::new(UNKNOWN), #[cfg(test)] lost: Default::default(), #[cfg(test)] late: Default::default(), #[cfg(test)] asked: Default::default(), #[cfg(test)] behind: Default::default(), #[cfg(test)] sent: Default::default(), #[cfg(test)] ahead: Default::default(), #[cfg(test)] lags: Default::default() })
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

    /// For tests: so many questions of where a table is are answered with
    /// `before` from here on, as in a copy of the database that lags. What
    /// is changed is changed in the database itself.
    #[cfg(test)]
    pub(crate) fn lag(&self, questions: u32, before: &str) {
        *self.lags.lock().expect("the copy that lags") = Some((questions, before.to_string()));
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
        // One connects at a time, and for a second after a slow failure none
        // tries: whoever asks then is told what that try found. With a
        // database that says nothing or holds a lock each try is seconds
        // long, and the last of many waiting would wait for them all. One
        // that refuses is known at once, and is tried each time.
        if let Some((at, what)) = *self.silent.lock().expect("the catalog's last try") {
            if at.elapsed() < TRY_AGAIN_AFTER {
                let url = without_password(url);
                return Err(match what {
                    Silent::Locked => anyhow::Error::new(Locked(format!("the catalog at {url} was locked a moment ago"))),
                    Silent::Away => anyhow::Error::new(Away::said(format!("the catalog at {url} could not be reached a moment ago"))),
                });
            }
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
            // The tables are made by the first program to find them missing. One
            // that may read all three and nothing else is not asked to make
            // anything.
            let within = answers_within(lock_wait);
            let (there, create) = (bounded(THERE, lock_wait), bounded(CREATE, lock_wait));
            if let Err(missing) = answered(within, client.batch_execute(&there)).await {
                // Nor where one of them is locked, or the database gave no
                // answer. A role that may not read one of them goes on where
                // it may make tables: it may be one that this program never
                // asks for. Nothing is made for it while all three are there,
                // since the making looks only in the first schema of the path.
                // Where that is a schema of the role's own it would make three
                // more there, empty, and the role would find those from then
                // on. One that may not make tables either is told of the table
                // that it may not read, as that is the right it lacks.
                let ask = || format!("ask the catalog at {}", without_password(url));
                let denied = code_of(&missing) == Some(&SqlState::INSUFFICIENT_PRIVILEGE);
                if !denied && code_of(&missing) != Some(&SqlState::UNDEFINED_TABLE) {
                    return told(Err(missing), lock_wait).with_context(ask);
                }
                let may_make = match denied {
                    true => told(answered(within, client.simple_query(&bounded(MAY_MAKE, lock_wait))).await, lock_wait).map(|said| read(said).0.first().map(|row| row.said(0) == "t")).with_context(ask)?,
                    false => None,
                };
                match may_make {
                    Some(true) => {}
                    Some(false) => return Err(missing).with_context(ask),
                    // One of them is not there.
                    None => {
                        let tables = told(made(|| answered(within, client.batch_execute(&create))).await, lock_wait).context("make the catalog's tables");
                        if denied && tables.as_ref().is_err_and(|err| code_of(err) == Some(&SqlState::INSUFFICIENT_PRIVILEGE)) {
                            return Err(missing).with_context(ask);
                        }
                        tables?;
                    }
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
                // Keep the pause for every slow failure, remembering whether
                // it was a lock wait so callers within TRY_AGAIN_AFTER retry
                // without piling up behind the database or counting twice.
                if began.elapsed() >= TRY_AGAIN_AFTER {
                    let what = if waited_out(&err) { Silent::Locked } else { Silent::Away };
                    *self.silent.lock().expect("the catalog's last try") = Some((std::time::Instant::now(), what));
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
            if let Some((questions, before)) = self.lags.lock().expect("the copy that lags").as_mut().filter(|(questions, _)| *questions > 0) {
                *questions -= 1;
                return Ok(Some(before.clone()));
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

    /// The name of a table that the catalog has at `place`, where that is
    /// another than `table`.
    pub async fn another_at(&self, table: &TableName, place: &str) -> Result<Option<TableName>> {
        let place = place.trim_end_matches('/');
        // Two statements, however many the namespaces: each workspace is one.
        let all = self.currents(&self.namespaces().await?).await?;
        Ok(all.into_iter().find(|(other, at)| other != table && location_of(at).is_some_and(|at| at.trim_end_matches('/') == place)).map(|(other, _)| other))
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

    /// Take the table's row out of the catalog, and in the same change what
    /// is asked and claimed of it, where that is kept. Its files stay where
    /// they are. Says whether there was one.
    pub async fn forget(&self, table: &TableName) -> Result<bool> {
        match &self.kept {
            Kept::Memory { tables, keepers, said, .. } => {
                keepers.lock().expect("the catalog").remove(table);
                let mut said = said.lock().expect("the catalog");
                said.asks.remove(table);
                said.claims.retain(|(of, _), _| of != table);
                Ok(tables.lock().expect("the catalog").remove(table).is_some())
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                client
                    .execute("DELETE FROM siglake_keepers WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3", &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table)])
                    .await
                    .with_context(|| format!("take the keeper of {table} out of the catalog"))?;
                let row = "DELETE FROM iceberg_tables WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3";
                let with_what_is_said = format!(
                    "WITH own AS (SELECT manifest FROM siglake_claims WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3 ORDER BY manifest FOR UPDATE), \
                     claims AS (DELETE FROM siglake_claims WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3 AND manifest IN (SELECT manifest FROM own)), \
                     asks AS (DELETE FROM siglake_asks WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3) \
                     {row}"
                );
                let mut gone = match self.said_there(&client).await? {
                    true => client.execute(&with_what_is_said, &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table)]).await,
                    false => client.execute(row, &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table)]).await,
                };
                // A user who has no right to those two may have it to the
                // table, and what is said of it runs out. So it is where
                // they have been taken away meanwhile.
                if gone.as_ref().is_err_and(|err| code_of(err).is_some_and(|code| [&SqlState::INSUFFICIENT_PRIVILEGE, &SqlState::UNDEFINED_TABLE].contains(&code))) {
                    gone = client.execute(row, &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table)]).await;
                }
                Ok(gone.with_context(|| format!("take {table} out of the catalog"))? == 1)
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
                    made(|| client.execute(COMPACTORS, &[])).await.context("make the catalog's table of compactors")?;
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

/// What compactors that share a table's merges say to each other. All of it
/// is until a time by the catalog's clock, which each statement reads for
/// itself, and each statement is a transaction: nothing of it is held by a
/// connection. Each is sent as a change is, and waits for a lock on a
/// connection of its own: a commit of the program needs nothing of these two
/// tables, and is not to wait behind what is locked of them. The places for
/// those that wait ([`ASIDE`]) are the commits' too.
impl Catalog {
    /// The time a catalog held in memory goes by here.
    fn now(&self) -> i64 {
        #[cfg(test)]
        return now_ms() + self.ahead.load(Ordering::SeqCst);
        #[cfg(not(test))]
        now_ms()
    }

    /// Whether the tables of asks and claims are there, asked until they
    /// are and not after.
    async fn said_there(&self, client: &Asked<'_>) -> Result<bool> {
        if self.said.load(Ordering::Relaxed) != UNKNOWN {
            return Ok(true);
        }
        let there = client
            .query("SELECT count(*) FROM (VALUES (to_regclass('siglake_asks')), (to_regclass('siglake_claims'))) AS said (is_there) WHERE is_there IS NOT NULL", &[])
            .await
            .context("ask the catalog whether it has asks and claims")?
            .first()
            .context("the catalog's database did not say")?
            .number(0)?
            == 2;
        if there {
            self.said.store(SEEN, Ordering::Relaxed);
        }
        Ok(there)
    }

    /// The same for one that asks or claims, which makes them where they are
    /// not. Where they are, it takes out what has run out long ago, once.
    async fn said_ready(&self, client: &Asked<'_>) -> Result<()> {
        if self.said.load(Ordering::Relaxed) == READY {
            return Ok(());
        }
        if self.said_there(client).await? {
            let clear = format!(
                "WITH asks AS (DELETE FROM siglake_asks WHERE catalog_name = $1 AND until_ms <= {DB_NOW_MS} - $2::bigint) \
                 DELETE FROM siglake_claims WHERE catalog_name = $1 AND until_ms <= {DB_NOW_MS} - $2::bigint"
            );
            self.of_the_said(client.execute(&clear, &[Text(CATALOG_NAME), Number(LONG_AGO_MS)]).await, "DELETE FROM siglake_asks and siglake_claims what has run out long ago")?;
        } else {
            for (table, name) in [(ASKS, "CREATE TABLE siglake_asks"), (CLAIMS, "CREATE TABLE siglake_claims")] {
                made(|| client.execute(table, &[])).await.map_err(|err| with_the_right(err, name))?;
            }
        }
        self.said.store(READY, Ordering::Relaxed);
        Ok(())
    }

    /// The answer to a statement on the two tables, with what was asked
    /// where it is an error. Where they are gone they are looked for, or
    /// made, again by the next.
    fn of_the_said<T>(&self, answer: Result<T>, asked: &str) -> Result<T> {
        if answer.as_ref().is_err_and(|err| code_of(err) == Some(&SqlState::UNDEFINED_TABLE)) {
            self.said.store(UNKNOWN, Ordering::Relaxed);
        }
        answer.map_err(|err| with_the_right(err, asked))
    }

    /// Claim the commits of a task for `lease_ms` from now, each given by its
    /// manifest with its rows: all of them, or none. Says whether `by` has
    /// them. One that is its own already is claimed anew.
    ///
    /// A commit that another has claimed is not to be had, and one whose
    /// claim has run out is not either, as its holder may be about to renew
    /// it: but for those of `gone`, which are had as they stood there, once
    /// they have run out. Which those are is for whoever asks to say.
    ///
    /// It is one statement. Where a commit is another's to begin with it
    /// changes nothing. Where one became another's while the statement ran
    /// it is refused for that row, and with it the database takes back all
    /// it had done: so nothing is ever left of a claim that was not had, not
    /// by a program that dies either.
    ///
    /// Where the answer is lost the commits may be claimed and nobody knows
    /// it. They are to be let go of, or run out: they are renewed only by one
    /// that names them.
    pub async fn claim(&self, table: &TableName, by: &Claimant, commits: &[(String, u64)], gone: &[Claim], lease_ms: i64) -> Result<bool> {
        // In the order of their names, each once.
        let commits: BTreeMap<&String, u64> = commits.iter().map(|(manifest, rows)| (manifest, *rows)).collect();
        let gone: Vec<String> = gone.iter().filter(|claim| claim.table == *table).map(Claim::stood).collect();
        match &self.kept {
            Kept::Memory { said, away, .. } => {
                Self::there(away)?;
                let (now, mut said) = (self.now(), said.lock().expect("the catalog"));
                said.clear(now);
                let free = |claim: &Claim| claim.by == *by || (claim.until_ms <= now && gone.contains(&claim.stood()));
                if commits.keys().any(|manifest| said.claims.get(&(table.clone(), manifest.to_string())).is_some_and(|claim| !free(claim))) {
                    return Ok(false);
                }
                for (manifest, rows) in commits {
                    let claim = Claim { table: table.clone(), manifest: manifest.clone(), by: by.clone(), rows, until_ms: now + lease_ms, left_ms: 0 };
                    said.claims.insert((table.clone(), manifest.clone()), claim);
                }
                Ok(true)
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                self.said_ready(&client).await?;
                let free = format!("(k.holder = $4 AND k.start_number = $5) OR (k.until_ms <= {DB_NOW_MS} AND k.start_number || ' ' || k.until_ms || ' ' || k.manifest = ANY($8::text[]))");
                let claim = format!(
                    "INSERT INTO siglake_claims AS k (catalog_name, table_namespace, table_name, manifest, holder, start_number, row_count, until_ms) \
                     SELECT $1::varchar, $2::varchar, $3::varchar, task.manifest, $4::varchar, $5::bigint, task.row_count::bigint, (SELECT {DB_NOW_MS}) + $9::bigint \
                     FROM unnest($6::text[], $7::text[]) AS task (manifest, row_count) \
                     WHERE NOT EXISTS (SELECT 1 FROM siglake_claims AS k WHERE k.catalog_name = $1 AND k.table_namespace = $2 AND k.table_name = $3 AND k.manifest = ANY($6::text[]) AND NOT ({free})) \
                     ORDER BY task.manifest \
                     ON CONFLICT (catalog_name, table_namespace, table_name, manifest) DO UPDATE \
                     SET holder = CASE WHEN {free} THEN EXCLUDED.holder END, start_number = EXCLUDED.start_number, row_count = EXCLUDED.row_count, until_ms = EXCLUDED.until_ms"
                );
                let (manifests, rows): (Vec<String>, Vec<String>) = commits.iter().map(|(manifest, rows)| (manifest.to_string(), rows.to_string())).unzip();
                match client.execute(&claim, &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table), Text(&by.name), Number(by.start), Texts(&manifests), Texts(&rows), Texts(&gone), Number(lease_ms)]).await {
                    Err(err) if is_anothers(&err) => Ok(false),
                    claimed => Ok(self.of_the_said(claimed, &format!("INSERT INTO siglake_claims commits of {table}"))? == manifests.len() as u64),
                }
            }
        }
    }

    /// Claim again, for `lease_ms` from now, those of `held` that `by` has
    /// claimed, of whatever tables, by one statement. Says which they are. A
    /// claim that had run out is its holder's again where nobody has taken
    /// it. One that another has taken is not, nor one that is gone: it is
    /// missing from the answer, and nothing is claimed for it.
    pub async fn renew(&self, by: &Claimant, held: &[(TableName, String)], lease_ms: i64) -> Result<Vec<(TableName, String)>> {
        match &self.kept {
            Kept::Memory { said, away, .. } => {
                Self::there(away)?;
                let (now, mut said) = (self.now(), said.lock().expect("the catalog"));
                let mut renewed = Vec::new();
                for commit in held {
                    if let Some(claim) = said.claims.get_mut(commit).filter(|claim| claim.by == *by) {
                        claim.until_ms = now + lease_ms;
                        renewed.push(commit.clone());
                    }
                }
                Ok(renewed)
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                if !self.said_there(&client).await? {
                    return Ok(Vec::new());
                }
                let same = |one: &str, other: &str| format!("{one}.table_namespace = {other}.table_namespace AND {one}.table_name = {other}.table_name AND {one}.manifest = {other}.manifest");
                let renew = format!(
                    "WITH own AS (SELECT k.table_namespace, k.table_name, k.manifest FROM siglake_claims AS k \
                     JOIN unnest($4::text[], $5::text[], $6::text[]) AS held (table_namespace, table_name, manifest) ON {} \
                     WHERE k.catalog_name = $1 AND k.holder = $2 AND k.start_number = $3 ORDER BY k.table_namespace, k.table_name, k.manifest FOR UPDATE OF k) \
                     UPDATE siglake_claims AS k SET until_ms = (SELECT {DB_NOW_MS}) + $7::bigint FROM own WHERE k.catalog_name = $1 AND {} \
                     RETURNING k.table_namespace, k.table_name, k.manifest",
                    same("k", "held"),
                    same("k", "own")
                );
                let of = |part: fn(&(TableName, String)) -> &String| held.iter().map(part).cloned().collect::<Vec<String>>();
                let (namespaces, tables, manifests) = (of(|(table, _)| &table.namespace), of(|(table, _)| &table.table), of(|(_, manifest)| manifest));
                let renewed = client.change(&renew, &[Text(CATALOG_NAME), Text(&by.name), Number(by.start), Texts(&namespaces), Texts(&tables), Texts(&manifests), Number(lease_ms)]).await;
                let (renewed, _) = self.of_the_said(renewed, "UPDATE siglake_claims until when they are")?;
                Ok(renewed.iter().map(|row| (TableName { namespace: row.said(0), table: row.said(1) }, row.said(2))).collect())
            }
        }
    }

    /// Let go of the commits of a task that `by` has claimed, once what was
    /// made of them is in the table or it is given up: no other's, whoever
    /// has them now. Says how many it had.
    pub async fn let_go(&self, table: &TableName, by: &Claimant, manifests: &[String]) -> Result<u64> {
        match &self.kept {
            Kept::Memory { said, away, .. } => {
                Self::there(away)?;
                let mut said = said.lock().expect("the catalog");
                let before = said.claims.len();
                said.claims.retain(|_, claim| claim.table != *table || claim.by != *by || !manifests.contains(&claim.manifest));
                Ok((before - said.claims.len()) as u64)
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                if !self.said_there(&client).await? {
                    return Ok(0);
                }
                // In the order in which they are claimed and renewed: two
                // that come to the same rows wait for each other's in turn.
                let own = "catalog_name = $1 AND table_namespace = $2 AND table_name = $3 AND holder = $4 AND start_number = $5";
                let let_go = format!(
                    "WITH own AS (SELECT manifest FROM siglake_claims WHERE {own} AND manifest = ANY($6::text[]) ORDER BY manifest FOR UPDATE) \
                     DELETE FROM siglake_claims WHERE {own} AND manifest IN (SELECT manifest FROM own)"
                );
                self.of_the_said(client.execute(&let_go, &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table), Text(&by.name), Number(by.start), Texts(manifests)]).await, &format!("DELETE FROM siglake_claims commits of {table}"))
            }
        }
    }

    /// Ask, as the one that keeps the table, for help with `rows` rows that
    /// wait, for `lease_ms` from now: in the place of whatever was asked for
    /// it before. A bound on a merged file's bytes that is there already
    /// stays where it is the lesser. Says what the bound is now, nought
    /// where there is none.
    pub async fn ask(&self, table: &TableName, keeper: &str, rows: u64, settings: &str, most_bytes: u64, lease_ms: i64) -> Result<u64> {
        match &self.kept {
            Kept::Memory { said, away, .. } => {
                Self::there(away)?;
                let (now, mut said) = (self.now(), said.lock().expect("the catalog"));
                said.clear(now);
                let most_bytes = least(most_bytes, said.asks.get(table).map_or(0, |(ask, _)| ask.most_bytes));
                let ask = Ask { table: table.clone(), keeper: keeper.to_string(), rows, settings: settings.to_string(), most_bytes, scheme: SCHEME, left_ms: 0 };
                said.asks.insert(table.clone(), (ask, now + lease_ms));
                Ok(most_bytes)
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                self.said_ready(&client).await?;
                let ask = format!(
                    "INSERT INTO siglake_asks AS k (catalog_name, table_namespace, table_name, keeper, rows_waiting, settings, most_bytes, scheme, until_ms) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, {DB_NOW_MS} + $9::bigint) \
                     ON CONFLICT (catalog_name, table_namespace, table_name) DO UPDATE SET keeper = EXCLUDED.keeper, rows_waiting = EXCLUDED.rows_waiting, settings = EXCLUDED.settings, \
                     most_bytes = {}, scheme = EXCLUDED.scheme, until_ms = EXCLUDED.until_ms \
                     RETURNING most_bytes",
                    least_said("EXCLUDED.most_bytes")
                );
                let asked = client.change(&ask, &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table), Text(keeper), Number(rows as i64), Text(settings), Number(most_bytes as i64), Number(SCHEME), Number(lease_ms)]).await;
                let (rows, _) = self.of_the_said(asked, &format!("INSERT INTO siglake_asks for {table}"))?;
                rows.first().map_or(Ok(most_bytes), |row| Ok(row.number(0)? as u64))
            }
        }
    }

    /// Say in the ask for a table that a merge of it was refused, and is to
    /// be of `most_bytes` at the most: whoever found it out says it, and it
    /// is no more than what was said before. Says whether there is an ask.
    pub async fn ask_for_less(&self, table: &TableName, most_bytes: u64) -> Result<bool> {
        match &self.kept {
            Kept::Memory { said, away, .. } => {
                Self::there(away)?;
                let mut said = said.lock().expect("the catalog");
                Ok(said.asks.get_mut(table).map(|(ask, _)| ask.most_bytes = least(ask.most_bytes, most_bytes)).is_some())
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                if !self.said_there(&client).await? {
                    return Ok(false);
                }
                let less = format!("UPDATE siglake_asks AS k SET most_bytes = {} WHERE k.catalog_name = $1 AND k.table_namespace = $2 AND k.table_name = $3", least_said("$4::bigint"));
                let said = client.execute(&less, &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table), Number(most_bytes as i64)]).await;
                Ok(self.of_the_said(said, &format!("UPDATE siglake_asks for {table}"))? == 1)
            }
        }
    }

    /// Take the ask for a table away, as the `keeper` that made it: not
    /// another's that asks since. Says whether there was one of its own.
    pub async fn ask_no_more(&self, table: &TableName, keeper: &str) -> Result<bool> {
        match &self.kept {
            Kept::Memory { said, away, .. } => {
                Self::there(away)?;
                let mut said = said.lock().expect("the catalog");
                let own = said.asks.get(table).is_some_and(|(ask, _)| ask.keeper == keeper);
                if own {
                    said.asks.remove(table);
                }
                Ok(own)
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                if !self.said_there(&client).await? {
                    return Ok(false);
                }
                let gone = client.execute("DELETE FROM siglake_asks WHERE catalog_name = $1 AND table_namespace = $2 AND table_name = $3 AND keeper = $4", &[Text(CATALOG_NAME), Text(&table.namespace), Text(&table.table), Text(keeper)]).await;
                Ok(self.of_the_said(gone, &format!("DELETE FROM siglake_asks for {table}"))? == 1)
            }
        }
    }

    /// Every ask and every claim of the catalog, of all its tables: one
    /// question, and before anything has asked or claimed another in its
    /// place. What has run out is among them, and is told by `left_ms`: all
    /// of an answer is measured by one reading of the catalog's clock.
    pub async fn standing(&self) -> Result<Standing> {
        let mut standing = Standing::default();
        match &self.kept {
            Kept::Memory { said, away, .. } => {
                Self::there(away)?;
                let (now, said) = (self.now(), said.lock().expect("the catalog"));
                standing.asks.extend(said.asks.values().map(|(ask, until)| Ask { left_ms: until - now, ..ask.clone() }));
                standing.claims.extend(said.claims.values().map(|claim| Claim { left_ms: claim.until_ms - now, ..claim.clone() }));
            }
            Kept::Postgres { url, client, lock_wait } => {
                let client = self.client(url, client, *lock_wait).await?;
                if !self.said_there(&client).await? {
                    return Ok(standing);
                }
                // A claim is told from an ask by its manifest.
                let all = format!(
                    "WITH clock AS (SELECT {DB_NOW_MS} AS now_ms) \
                     SELECT table_namespace, table_name, '' AS manifest, keeper, rows_waiting, until_ms, until_ms - now_ms, settings, most_bytes, scheme FROM siglake_asks, clock WHERE catalog_name = $1 \
                     UNION ALL \
                     SELECT table_namespace, table_name, manifest, holder, row_count, until_ms, until_ms - now_ms, '', 0, start_number FROM siglake_claims, clock WHERE catalog_name = $1"
                );
                let (rows, _) = self.of_the_said(client.change(&all, &[Text(CATALOG_NAME)]).await, "SELECT FROM siglake_asks and siglake_claims")?;
                for row in rows {
                    let table = TableName { namespace: row.said(0), table: row.said(1) };
                    let (manifest, name, rows) = (row.said(2), row.said(3), row.number(4)?);
                    let (until_ms, left_ms, number) = (row.number(5)?, row.number(6)?, row.number(9)?);
                    match manifest.is_empty() {
                        true => standing.asks.push(Ask { table, keeper: name, rows: rows as u64, settings: row.said(7), most_bytes: row.number(8)? as u64, scheme: number, left_ms }),
                        false => standing.claims.push(Claim { table, manifest, by: Claimant { name, start: number }, rows: rows as u64, until_ms, left_ms }),
                    }
                }
                standing.asks.sort_by(|a, b| a.table.cmp(&b.table));
                standing.claims.sort_by(|a, b| (&a.table, &a.manifest).cmp(&(&b.table, &b.manifest)));
            }
        }
        Ok(standing)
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
/// the three changes to it that are not a commit.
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
    /// Take a table out of the catalog. Its files stay where they are, and
    /// no table is made over them.
    Forget {
        /// namespace.name
        name: String,
    },
    /// Have the catalog name this metadata file for a table: one that it no
    /// longer has, or one that it has at another version, as after its
    /// database was put back. The file, and every file the version names,
    /// is seen to be in the store first. Where the catalog has the table at
    /// another version, kill every server and compactor of it before
    /// (SIGKILL), but those that say that they go on once the catalog names
    /// this version, and start every reader again after: what is committed on
    /// the version that the catalog names until then is out of the table,
    /// and a server that is told to stop first commits what its log holds.
    Point {
        /// namespace.name
        name: String,
        /// The whole of its location, as `where` prints one and as a program
        /// that refuses to go on says it.
        metadata_location: String,
        #[arg(long, default_value = "us-west-2")]
        region: String,
    },
}

/// Have `catalog` name the newest version of the table that is kept by the
/// names in the directory of `store`, under a name as a catalog's have.
async fn register(catalog: &Catalog, table: &TableName, store: Store) -> Result<serde_json::Value> {
    // The table as its directory has it, whatever the catalog says.
    let store = Store { pointer: None, ..store };
    let Some(newest) = crate::iceberg::versions_to_the_newest(&store).await?.last().copied() else { bail!("{} holds no table kept by its own directory", store.url) };
    if catalog.current(table).await?.is_some() {
        bail!("the catalog at {} has a table {table} already", catalog.place());
    }
    if let Some(other) = catalog.another_at(table, &store.url).await? {
        bail!("the catalog at {} has the table at {} as {other}: one table is not kept under two names", catalog.place(), store.url);
    }
    // In a catalog once, it has gone on there, and the names in its directory
    // stand where they stood then.
    if let Some(later) = crate::iceberg::newest_of_a_catalog(&store).await?.filter(|later| *later > newest) {
        bail!("the table at {} was kept in a catalog since, up to version {later}, and the names in its own directory say version {newest}: siglake catalog point puts it back", store.url);
    }
    let from = store.key(&format!("metadata/v{newest}.metadata.json"));
    let document = store.store.get(&from).await.with_context(|| format!("get {from}"))?.bytes().await?;
    let relative = metadata_name(newest);
    store.store.put(&store.key(&relative), document.into()).await.with_context(|| format!("put {relative}"))?;
    let location = store.url_for(&relative);
    if !catalog.swap(table, None, &location).await? {
        let _ = store.store.delete(&store.key(&relative)).await;
        bail!("the catalog at {} has a table {table} already", catalog.place());
    }
    Ok(json!({"table": table.to_string(), "metadata_location": location, "version": newest}))
}

/// Have `catalog` name the metadata file at `location` for `table`, and say
/// what it named before.
pub(crate) async fn point(catalog: &Arc<Catalog>, table: &TableName, location: &str, region: &str) -> Result<serde_json::Value> {
    let (Some(place), Some(version)) = (location_of(location), version_of(location)) else { bail!("{location} is not the location of a table's metadata file") };
    let relative = location[place.len()..].trim_start_matches('/');
    if relative.starts_with("metadata/v") {
        bail!("{location} is of a table kept by the names in its own directory: siglake catalog register puts one into the catalog");
    }
    let sink: SinkSpec = place.parse()?;
    // A directory is made for a store that is opened.
    if matches!(&sink, SinkSpec::Local(dir) if !dir.is_dir()) {
        bail!("{location} is not there");
    }
    let Some(store) = Store::open(&sink, region)? else { bail!("give the location of a metadata file, not null") };
    let store = store.in_catalog(catalog.clone(), table.clone());
    point_at(catalog, table, location, place, relative, version, store).await
}

async fn point_at(catalog: &Arc<Catalog>, table: &TableName, location: &str, place: &str, relative: &str, version: u64, store: Store) -> Result<serde_json::Value> {
    // Two tables at one place would delete each other's files.
    if let Some(other) = catalog.another_at(table, place).await? {
        bail!("the catalog at {} has the table at {place} as {other}: one table is not kept under two names", catalog.place());
    }
    let was = catalog.current(table).await?;
    if let Some(was) = was.as_deref().filter(|was| location_of(was) != Some(place)) {
        bail!("the catalog at {} has the table {table} at another place, {was}: take it out first, with siglake catalog forget", catalog.place());
    }
    let rows = crate::iceberg::whole_at(&store, relative).await?;
    if was.as_deref() != Some(location) && !catalog.swap(table, was.as_deref(), location).await? {
        bail!("the catalog at {} came to say something else of {table} meanwhile, and is left as it is: a server or a compactor of the table is running", catalog.place());
    }
    crate::iceberg::lists_of_no_version(&store, relative).await.with_context(|| {
        format!("the catalog names version {version} of {table} now, and the lists of files of no version were not all deleted: do not run siglake catalog point again with this file, or it may put the table back if a server has committed since")
    })?;
    if let Err(err) = crate::iceberg::list_again(&store).await {
        eprintln!("the catalog names version {version} of {table} now. The list of its files was not written, which its next server does: {err:#}");
    }
    Ok(json!({"table": table.to_string(), "metadata_location": location, "version": version, "rows": rows, "before": was, "version_before": was.as_deref().and_then(version_of)}))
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
                let table = match name {
                    Some(name) => TableName::parse(&name)?,
                    None => TableName::of_location(&store.url)?,
                };
                println!("{}", register(&catalog, &table, store).await?);
            }
            CatalogAction::Point { name, metadata_location, region } => {
                println!("{}", point(&catalog, &TableName::parse(&name)?, &metadata_location, &region).await?);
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

    /// A table kept by the names in its own directory is put into a catalog
    /// once. Its directory goes on naming the version it had then, and once
    /// the table has gone on in the catalog and has been taken out of it,
    /// that one is not put back for the newest; nor is the table put there
    /// under a second name.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_that_went_on_in_a_catalog_is_not_registered_as_it_was() {
        use crate::iceberg::{read_snapshot, tests::{all_under, there}, Table, TableOptions};
        let dir = std::env::temp_dir().join(format!("siglake-catalog-register-{}", uuid::Uuid::now_v7().simple()));
        let catalog = Catalog::for_tests();
        let [name, second] = ["r", "s"].map(|of| TableName { namespace: "tests".to_string(), table: format!("{of}_{}", uuid::Uuid::now_v7().simple()) });
        let own = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(own.clone(), TableOptions::default()).await.unwrap();
        table.append(&[there(&own, "f1", 7).await], None).await.unwrap();
        assert_eq!(register(&catalog, &name, own.clone()).await.unwrap()["version"], json!(2));
        // Taken out again with nothing committed since, it is put there as before.
        assert!(catalog.forget(&name).await.unwrap());
        assert_eq!(register(&catalog, &name, own.clone()).await.unwrap()["version"], json!(2));

        let store = own.clone().in_catalog(catalog.clone(), name.clone());
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.append(&[there(&own, "f2", 5).await], None).await.unwrap();
        let (at, before) = (catalog.current(&name).await.unwrap().unwrap(), all_under(&dir));
        let said = format!("{:#}", register(&catalog, &second, own.clone()).await.unwrap_err());
        assert!(said.contains(&format!("has the table at {} as {name}: one table is not kept under two names", own.url)), "{said}");
        assert!(catalog.forget(&name).await.unwrap());
        for name in [&name, &second] {
            let said = format!("{:#}", register(&catalog, name, own.clone()).await.unwrap_err());
            assert!(said.contains("was kept in a catalog since, up to version 3, and the names in its own directory say version 2: siglake catalog point puts it back"), "{said}");
            assert!(catalog.current(name).await.unwrap().is_none());
        }
        assert!(all_under(&dir) == before);
        point(&catalog, &name, &at, "us-west-2").await.unwrap();
        assert_eq!(read_snapshot(&store, crate::batch::Shape::Otel).await.unwrap().unwrap().rows, 120);
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// `siglake catalog point`: a catalog is told to name a version of a
    /// table that it no longer has, or has at an earlier version, and the
    /// table is as it was then. It is told so only of a version that is there
    /// whole, of a table that no other name is given to, and on the condition
    /// of what it said before. The lists of files of the versions that are
    /// out of the table's line from then on are taken away, and a list under
    /// the version's own number that is another's.
    #[tokio::test(flavor = "current_thread")]
    async fn a_catalog_is_pointed_at_a_version_that_is_there_whole() {
        use crate::iceberg::{read_snapshot, tests::there, Table, TableOptions};
        let dir = std::env::temp_dir().join(format!("siglake-catalog-point-{}", uuid::Uuid::now_v7().simple()));
        let catalog = Catalog::for_tests();
        let name = TableName { namespace: "tests".to_string(), table: format!("p_{}", uuid::Uuid::now_v7().simple()) };
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap().in_catalog(catalog.clone(), name.clone());
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut at = vec![catalog.current(&name).await.unwrap().unwrap()];
        for (n, tens) in [(1, 7), (2, 5), (3, 3)] {
            table.append(&[there(&store, &format!("f{n}"), tens).await], None).await.unwrap();
            at.push(catalog.current(&name).await.unwrap().unwrap());
        }
        let rows = async || read_snapshot(&store, crate::batch::Shape::Otel).await.unwrap().map(|table| (table.version, table.rows));
        let to = async |location: &str| point(&catalog, &name, location, "us-west-2").await.map_err(|err| format!("{err:#}"));
        let lists = || {
            let mut names: Vec<String> = std::fs::read_dir(dir.join("metadata")).unwrap().map(|entry| entry.unwrap().file_name().into_string().unwrap()).filter(|name| name.ends_with(".files.json.zst")).collect();
            names.sort();
            names
        };

        // Gone from the catalog, and had back.
        assert!(catalog.forget(&name).await.unwrap());
        let said = to(&at[3]).await.unwrap();
        assert_eq!(said, json!({"table": name.to_string(), "metadata_location": at[3], "version": 4, "rows": 150, "before": null, "version_before": null}));
        assert_eq!(rows().await, Some((4, 150)));
        assert_eq!(lists(), ["current.files.json.zst", "v1.files.json.zst", "v2.files.json.zst", "v3.files.json.zst", "v4.files.json.zst"]);
        // Put back by two versions, and forward again. And told the same twice.
        assert!(catalog.swap(&name, Some(&at[3]), &at[1]).await.unwrap());
        for before in [(1, 2), (3, 4)] {
            let said = to(&at[3]).await.unwrap();
            assert_eq!((&said["before"], &said["version_before"], &said["rows"]), (&json!(at[before.0]), &json!(before.1), &json!(150)));
        }
        assert_eq!(rows().await, Some((4, 150)));

        // Another line, made from version 2, comes to the same number: which
        // of the two the table goes on with, the other's lists are gone.
        assert!(catalog.swap(&name, Some(&at[3]), &at[1]).await.unwrap());
        let mut other = Table::open_or_create(store.clone(), TableOptions { from_older: true, ..TableOptions::default() }).await.unwrap();
        for n in [4, 5, 6] {
            other.append(&[there(&store, &format!("f{n}"), 1).await], None).await.unwrap();
        }
        assert_eq!(rows().await, Some((5, 100)));
        // The list of a gathered manifest's files is of no version.
        std::fs::write(dir.join("metadata/m-g0.files.json.zst"), b"of a gathered manifest").unwrap();
        // The other's list of the same number goes too, and not only where the table's own can be written in its place.
        crate::iceberg::lists_of_no_version(&store, at[3].strip_prefix(&format!("{}/", store.url)).unwrap()).await.unwrap();
        assert_eq!(lists(), ["m-g0.files.json.zst", "v1.files.json.zst", "v2.files.json.zst", "v3.files.json.zst"]);
        assert_eq!(to(&at[3]).await.unwrap()["version_before"], json!(5));
        assert_eq!(lists(), ["current.files.json.zst", "m-g0.files.json.zst", "v1.files.json.zst", "v2.files.json.zst", "v3.files.json.zst", "v4.files.json.zst"]);
        assert_eq!(rows().await, Some((4, 150)));

        // Not whole: a file of rows is gone, though the version before it needs it not.
        let gone = dir.join("data/f3.parquet");
        let kept = std::fs::read(&gone).unwrap();
        std::fs::remove_file(&gone).unwrap();
        assert_eq!(to(&at[2]).await.unwrap()["rows"], json!(120));
        let said = to(&at[3]).await.unwrap_err();
        assert!(said.contains(&format!("version 4 of the table at {} is not whole: files that it names and that are not in the store: 1, data/f3.parquet among them", store.url)), "{said}");
        assert_eq!(catalog.current(&name).await.unwrap().as_ref(), Some(&at[2]), "and the catalog says what it said");
        std::fs::write(&gone, kept).unwrap();

        // What is no metadata file of a catalog's table, is not there, or is of another place.
        for (location, says) in [
            ("s3://bucket/table/00012.metadata.json".to_string(), "is not the location of a table's metadata file"),
            (format!("{}/metadata/v4.metadata.json", store.url), "siglake catalog register"),
            (format!("{}/metadata/00009-2cd22b57-5127-4198-92ba-e4e67c79821b.metadata.json", store.url), "is not in the store"),
            (format!("{}-not/metadata/00009-2cd22b57-5127-4198-92ba-e4e67c79821b.metadata.json", store.url), "is not there"),
        ] {
            let said = to(&location).await.unwrap_err();
            assert!(said.contains(says), "{says:?} is not in {said:?}");
        }
        assert!(!dir.with_file_name(format!("{}-not", dir.file_name().unwrap().to_str().unwrap())).exists(), "a place that is not there is not made");
        // One table has one name, and one name one place.
        let second = TableName { table: format!("{}_2", name.table), ..name.clone() };
        let said = format!("{:#}", point(&catalog, &second, &at[3], "us-west-2").await.unwrap_err());
        assert!(said.contains(&format!("as {name}: one table is not kept under two names")), "{said}");
        assert!(catalog.swap(&name, Some(&at[2]), "file:///elsewhere/metadata/00001-2cd22b57-5127-4198-92ba-e4e67c79821b.metadata.json").await.unwrap());
        let said = to(&at[3]).await.unwrap_err();
        assert!(said.contains(&format!("has the table {name} at another place")), "{said}");
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// When deleting stale file lists fails after `catalog.swap` already
    /// succeeded, `point` says that the catalog now names the target version
    /// and warns not to re-run the same command.
    #[tokio::test(flavor = "current_thread")]
    async fn a_point_whose_lists_are_not_deleted_says_the_catalog_moved() {
        use crate::iceberg::tests::of_three_commits;
        let (dir, store, catalog, name, table) = of_three_commits().await;
        let before = crate::iceberg::tests::named_before(&table, 2);
        let place = location_of(&before).unwrap();
        let relative = before[place.len()..].trim_start_matches('/');
        let faulty = Store { store: crate::faults::failing(store.store.clone(), "delete=1"), ..store.clone() };
        let err = point_at(&catalog, &name, &before, place, relative, 2, faulty).await.unwrap_err();
        let said = format!("{err:#}");
        assert_eq!(catalog.current(&name).await.unwrap().as_deref(), Some(before.as_str()));
        assert!(said.contains(&format!("the catalog names version 2 of {name} now")) && said.contains("do not run siglake catalog point again"), "{said}");
        assert!(dir.join("metadata/v4.files.json.zst").exists());
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).unwrap();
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
            // The database says that a statement was ended a moment before it is done with it. One that waits on
            // does so for as long as the lock is held, which it is to the end of this.
            let others = async || {
                let at_work = "SELECT string_agg(concat_ws(' ', backend_type, state, wait_event_type, query), '; ') FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state <> 'idle'";
                holder.query_one(at_work, &[]).await.unwrap().get::<_, Option<String>>(0)
            };
            let from = std::time::Instant::now();
            while others().await.is_some() && from.elapsed() < lock_wait / 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(others().await, None, "{locked_by}");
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

    /// A database that closes the connection after `TRY_AGAIN_AFTER` (not a
    /// timeout) still holds back concurrent and immediate retries for
    /// `TRY_AGAIN_AFTER` so callers do not queue up waiting in turn.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_database_that_closes_late_is_not_tried_again_at_once() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else { break };
                tokio::spawn(async move {
                    let mut buf = [0u8; 512];
                    let _ = socket.read(&mut buf).await;
                    // AuthenticationOk + ReadyForQuery ('I'), then hold past TRY_AGAIN_AFTER before closing.
                    let _ = socket.write_all(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I']).await;
                    let _ = socket.read(&mut buf).await;
                    tokio::time::sleep(TRY_AGAIN_AFTER + Duration::from_millis(100)).await;
                });
            }
        });
        let catalog = Catalog::postgres(&format!("postgres://siglake@127.0.0.1:{port}/none?sslmode=disable"));
        let table = fresh("closes_late");
        let began = std::time::Instant::now();
        let (one, other) = tokio::join!(catalog.current(&table), catalog.current(&table));
        let took = began.elapsed();
        for answer in [one, other] {
            let err = answer.unwrap_err();
            assert!(away(&err) && !waited_out(&err), "{err:#}");
        }
        assert!(took >= TRY_AGAIN_AFTER && took < TRY_AGAIN_AFTER + Duration::from_millis(700), "{took:?}");
        let just_after = std::time::Instant::now();
        let err = catalog.reached().await.unwrap_err();
        assert!(away(&err) && !waited_out(&err), "{err:#}");
        assert!(just_after.elapsed() < Duration::from_millis(200), "{:?}", just_after.elapsed());
        server.abort();
    }

    /// In a real database, where `SIGLAKE_TEST_CATALOG` names one: a start
    /// that waits out a lock for longer than `TRY_AGAIN_AFTER` is answered as
    /// locked at once (without counting a second statement) within the pause,
    /// a role that may not read the tables is not asked to make them, and a
    /// lock wait while making them is counted and told as one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_start_against_a_locked_or_denied_catalog_is_tried_again_and_told() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, own) = (url.trim(), own_database(url.trim()).await);
        // Longer than TRY_AGAIN_AFTER so the lock wait enters the pause window.
        let lock_wait = Duration::from_millis(1100);
        Catalog::postgres_waiting(&own, lock_wait).reached().await.unwrap();
        let (holder, table) = (crate::iceberg::tests::session(&own).await, fresh("locked_start"));

        // A lock wait on THERE is answered as locked immediately within TRY_AGAIN_AFTER without counting again.
        let catalog = Catalog::postgres_waiting(&own, lock_wait);
        holder.batch_execute("BEGIN; LOCK TABLE iceberg_tables IN ACCESS EXCLUSIVE MODE").await.unwrap();
        let before = locks_waited_out();
        let first = catalog.current(&table).await.unwrap_err();
        assert!(waited_out(&first) && locks_waited_out() > before && format!("{first:#}").contains("ask the catalog"), "{first:#}");
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (at, before) = (std::time::Instant::now(), locks_waited_out());
        let second = catalog.current(&table).await.unwrap_err();
        assert!(waited_out(&second) && away(&second) && locks_waited_out() == before, "{second:#}");
        assert!(at.elapsed() < Duration::from_millis(200), "{:?}", at.elapsed());
        // Once the pause expires and the lock is gone, the next try goes through.
        tokio::time::sleep(TRY_AGAIN_AFTER).await;
        holder.batch_execute("ROLLBACK").await.unwrap();
        assert_eq!(catalog.current(&table).await.unwrap(), None);

        // Permission denied on THERE does not fall through to CREATE.
        let user = format!("reader_{}", uuid::Uuid::now_v7().simple());
        let password = uuid::Uuid::now_v7().simple().to_string();
        holder.batch_execute(&format!("CREATE ROLE {user} LOGIN PASSWORD '{password}'")).await.unwrap();
        let place = own.split_once('@').map_or_else(|| own.split_once("://").unwrap().1, |(_, place)| place);
        let denied = Catalog::postgres_waiting(&format!("postgres://{user}:{password}@{place}"), lock_wait).current(&table).await.unwrap_err();
        let said = format!("{denied:#}");
        assert!(code_of(&denied) == Some(&SqlState::INSUFFICIENT_PRIVILEGE) && said.contains("ask the catalog") && !said.contains("make the catalog's tables"), "{said}");

        // A lock wait during CREATE is counted, told, and remembered as locked within TRY_AGAIN_AFTER.
        holder.batch_execute("DROP TABLE siglake_keepers").await.unwrap();
        holder.batch_execute("BEGIN; CREATE TABLE siglake_keepers (x int)").await.unwrap();
        let creating = Catalog::postgres_waiting(&own, lock_wait);
        let before = locks_waited_out();
        let first = creating.current(&table).await.unwrap_err();
        assert!(waited_out(&first) && locks_waited_out() > before && format!("{first:#}").contains("make the catalog's tables"), "{first:#}");
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (at, before) = (std::time::Instant::now(), locks_waited_out());
        let second = creating.current(&table).await.unwrap_err();
        assert!(waited_out(&second) && away(&second) && locks_waited_out() == before, "{second:#}");
        assert!(at.elapsed() < Duration::from_millis(200), "{:?}", at.elapsed());
        tokio::time::sleep(TRY_AGAIN_AFTER).await;
        holder.batch_execute("ROLLBACK").await.unwrap();
        assert_eq!(creating.current(&table).await.unwrap(), None);
        drop(holder);

        drop_database(url, &own).await;
        crate::iceberg::tests::session(url).await.batch_execute(&format!("DROP ROLE {user}")).await.unwrap();
    }

    /// A role that may connect to the database at `own`, and the URL with
    /// which it does.
    async fn own_role(holder: &Client, own: &str) -> (String, String) {
        let (user, password) = (format!("reader_{}", uuid::Uuid::now_v7().simple()), uuid::Uuid::now_v7().simple().to_string());
        holder.batch_execute(&format!("CREATE ROLE {user} LOGIN PASSWORD '{password}'")).await.unwrap();
        let place = own.split_once('@').map_or_else(|| own.split_once("://").unwrap().1, |(_, place)| place);
        let url = format!("postgres://{user}:{password}@{place}");
        (user, url)
    }

    /// Where the three tables of a catalog are in the database, by schema.
    async fn the_three(holder: &Client) -> Vec<String> {
        let rows = holder.query("SELECT schemaname || '.' || tablename FROM pg_tables WHERE tablename IN ('iceberg_tables', 'iceberg_namespace_properties', 'siglake_keepers') ORDER BY 1", &[]).await.unwrap();
        rows.iter().map(|row| row.get(0)).collect()
    }

    const IN_PUBLIC: [&str; 3] = ["public.iceberg_namespace_properties", "public.iceberg_tables", "public.siglake_keepers"];

    /// In a real database, where `SIGLAKE_TEST_CATALOG` names one: a role
    /// that may make tables and may not read one of the three connects, and is
    /// answered of what it may read. A reader that lacks the right to
    /// `siglake_keepers` asks for it only as it connects, and whoever gave it
    /// its rights may not know.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_role_that_may_make_tables_goes_on_where_it_may_not_read_one() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, own) = (url.trim(), own_database(url.trim()).await);
        let table = fresh("denied");
        assert!(Catalog::postgres(&own).swap(&table, None, "a").await.unwrap());
        let holder = crate::iceberg::tests::session(&own).await;
        let (user, as_user) = own_role(&holder, &own).await;
        holder.batch_execute(&format!("GRANT CREATE ON SCHEMA public TO {user}; GRANT SELECT ON iceberg_tables TO {user}")).await.unwrap();
        for (may, may_not) in [("iceberg_namespace_properties", "siglake_keepers"), ("siglake_keepers", "iceberg_namespace_properties")] {
            holder.batch_execute(&format!("GRANT SELECT ON {may} TO {user}; REVOKE ALL ON {may_not} FROM {user}")).await.unwrap();
            let answer = Catalog::postgres(&as_user).current(&table).await;
            assert_eq!(answer.unwrap_or_else(|err| panic!("without {may_not}: {err:#}")).as_deref(), Some("a"));
        }
        assert_eq!(the_three(&holder).await, IN_PUBLIC);
        drop(holder);
        drop_database(url, &own).await;
        crate::iceberg::tests::session(url).await.batch_execute(&format!("DROP ROLE {user}")).await.unwrap();
    }

    /// The same of a role that may make tables in a schema of its own name
    /// alone, the first of its search path. It has none there after a start:
    /// it would find those and no longer the catalog's, in which its tables
    /// are. What it may not read it is told of when it asks for it, and has
    /// the answer once it may.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_role_with_a_schema_of_its_own_is_given_no_second_catalog() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, own) = (url.trim(), own_database(url.trim()).await);
        let table = fresh("denied");
        assert!(Catalog::postgres(&own).swap(&table, None, "a").await.unwrap());
        let holder = crate::iceberg::tests::session(&own).await;
        let (user, as_user) = own_role(&holder, &own).await;
        holder.batch_execute(&format!("CREATE SCHEMA {user} AUTHORIZATION {user}")).await.unwrap();
        let listed = vec![(table.clone(), "a".to_string())];
        for may_not in ["siglake_keepers", "iceberg_tables"] {
            holder.batch_execute(&format!("GRANT SELECT ON iceberg_tables, iceberg_namespace_properties, siglake_keepers TO {user}; REVOKE ALL ON {may_not} FROM {user}")).await.unwrap();
            let catalog = Catalog::postgres(&as_user);
            let answer = catalog.tables("denied").await;
            assert_eq!(the_three(&holder).await, IN_PUBLIC, "without {may_not}");
            match may_not {
                "iceberg_tables" => assert!(format!("{:#}", answer.unwrap_err()).contains("permission denied for table iceberg_tables")),
                _ => assert_eq!(answer.unwrap(), listed),
            }
            holder.batch_execute(&format!("GRANT SELECT ON {may_not} TO {user}")).await.unwrap();
            assert_eq!(catalog.tables("denied").await.unwrap(), listed);
            assert_eq!(catalog.another().tables("denied").await.unwrap(), listed);
        }
        drop(holder);
        drop_database(url, &own).await;
        crate::iceberg::tests::session(url).await.batch_execute(&format!("DROP ROLE {user}")).await.unwrap();
    }

    /// The same of a role that may not make tables: it is told which one it may
    /// not read. That it may make none is not what it is told, as it needs no
    /// right to that. Nor is it where all that it does is read-only, as in a
    /// copy of the database, which refuses the making for another reason.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_role_that_may_neither_read_nor_make_a_table_is_told_which() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, own) = (url.trim(), own_database(url.trim()).await);
        Catalog::postgres(&own).reached().await.unwrap();
        let holder = crate::iceberg::tests::session(&own).await;
        // Before Postgres 15 every role may make tables in `public`. It is the
        // schema of this test's own database, so no other test misses that.
        holder.batch_execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC").await.unwrap();
        let (user, as_user) = own_role(&holder, &own).await;
        for (given, may_not) in [
            (format!("GRANT SELECT ON iceberg_namespace_properties TO {user}"), "iceberg_tables"),
            (format!("GRANT SELECT ON iceberg_tables TO {user}"), "siglake_keepers"),
            (format!("ALTER ROLE {user} SET default_transaction_read_only = on"), "siglake_keepers"),
        ] {
            holder.batch_execute(&given).await.unwrap();
            let denied = Catalog::postgres(&as_user).reached().await.unwrap_err();
            let said = format!("{denied:#}");
            assert!(code_of(&denied) == Some(&SqlState::INSUFFICIENT_PRIVILEGE) && said.starts_with("ask the catalog at ") && said.contains(&format!("permission denied for table {may_not}")), "{said}");
            assert!(!said.contains("schema") && !said.contains("make the catalog's tables"), "{said}");
        }
        assert_eq!(the_three(&holder).await, IN_PUBLIC);
        drop(holder);
        drop_database(url, &own).await;
        crate::iceberg::tests::session(url).await.batch_execute(&format!("DROP ROLE {user}")).await.unwrap();
    }

    /// The same where another of the three is not there at all. It is made, as
    /// by any program that finds one missing, where the role may make tables,
    /// and a role that may not is told what it may not read. One that has no
    /// schema to make a table in finds none of the three, and is refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_that_is_missing_is_made_for_a_role_that_may_not_read_another() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, own) = (url.trim(), own_database(url.trim()).await);
        Catalog::postgres(&own).reached().await.unwrap();
        let holder = crate::iceberg::tests::session(&own).await;
        let (user, as_user) = own_role(&holder, &own).await;
        holder.batch_execute(&format!("REVOKE CREATE ON SCHEMA public FROM PUBLIC; DROP TABLE siglake_keepers; GRANT SELECT ON iceberg_tables TO {user}")).await.unwrap();
        let said = format!("{:#}", Catalog::postgres(&as_user).reached().await.unwrap_err());
        assert!(said.starts_with("ask the catalog at ") && said.contains("permission denied for table iceberg_namespace_properties") && !said.contains("schema"), "{said}");
        assert_eq!(the_three(&holder).await, IN_PUBLIC[..2]);
        holder.batch_execute(&format!("GRANT CREATE ON SCHEMA public TO {user}")).await.unwrap();
        Catalog::postgres(&as_user).reached().await.unwrap();
        assert_eq!(the_three(&holder).await, IN_PUBLIC);
        holder.batch_execute(&format!("ALTER ROLE {user} SET search_path = nowhere")).await.unwrap();
        let said = format!("{:#}", Catalog::postgres(&as_user).reached().await.unwrap_err());
        assert!(said.starts_with("make the catalog's tables") && said.contains("no schema has been selected to create in"), "{said}");
        assert_eq!(the_three(&holder).await, IN_PUBLIC);
        drop(holder);
        drop_database(url, &own).await;
        crate::iceberg::tests::session(url).await.batch_execute(&format!("DROP ROLE {user}")).await.unwrap();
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

/// What is asked and claimed, in the catalog held in memory and in the
/// database that `SIGLAKE_TEST_CATALOG` names, by the same tests.
#[cfg(test)]
pub(crate) mod said {
    pub(crate) use super::tests::fresh;
    use super::*;
    use crate::iceberg::tests::session;
    use std::future::Future;

    pub(crate) const MINUTE: i64 = 60_000;

    /// What goes over connections to a database: each message that asks for
    /// something, in turn, and each error that comes back.
    #[derive(Default)]
    struct Sent {
        messages: Mutex<Vec<String>>,
        errors: Mutex<Vec<String>>,
    }

    impl Sent {
        /// A way to the database at `url` over which this is taken down.
        async fn to(url: &str) -> (String, Arc<Sent>) {
            let (who, place) = url.split_once('@').expect("who asks");
            let (at, database) = place.split_once('/').expect("a database");
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let way = format!("{who}@{}/{database}", listener.local_addr().unwrap());
            let (at, sent) = (at.to_string(), Arc::new(Sent::default()));
            let taken = sent.clone();
            tokio::spawn(async move {
                loop {
                    let (client, _) = listener.accept().await.unwrap();
                    let database = tokio::net::TcpStream::connect(&at).await.unwrap();
                    client.set_nodelay(true).unwrap();
                    database.set_nodelay(true).unwrap();
                    let ((asks, told), (answers, asked), sent) = (client.into_split(), database.into_split(), taken.clone());
                    tokio::spawn(async move {
                        // The first message of a client says no kind.
                        let there = Self::passed(asks, asked, false, |kind, said| match kind {
                            // What it says who it is by, and that it ends.
                            b'p' | b'X' => {}
                            _ => sent.messages.lock().unwrap().push(format!("{}{}", char::from(kind), String::from_utf8_lossy(said).trim_end_matches('\0'))),
                        });
                        let back = Self::passed(answers, told, true, |kind, said| {
                            if kind == b'E' {
                                sent.errors.lock().unwrap().push(String::from_utf8_lossy(said).replace('\0', " "));
                            }
                        });
                        tokio::select! {
                            _ = there => {}
                            _ = back => {}
                        }
                    });
                }
            });
            (way, sent)
        }

        /// What comes from the one goes to the other, and each message whole
        /// to `take`, with its kind.
        async fn passed(mut from: tokio::net::tcp::OwnedReadHalf, mut to: tokio::net::tcp::OwnedWriteHalf, mut kinds: bool, take: impl Fn(u8, &[u8])) {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (mut held, mut bytes) = (Vec::new(), vec![0u8; 1 << 16]);
            while let Ok(read @ 1..) = from.read(&mut bytes).await {
                // Taken down before it is passed on: whoever has an answer
                // finds what it asked here.
                held.extend_from_slice(&bytes[..read]);
                loop {
                    let head = if kinds { 1 } else { 0 };
                    let Some(length) = held.get(head..head + 4) else { break };
                    let end = head + u32::from_be_bytes(length.try_into().unwrap()) as usize;
                    if held.len() < end {
                        break;
                    }
                    if kinds {
                        take(held[0], &held[head + 4..end]);
                    }
                    kinds = true;
                    held.drain(..end);
                }
                if to.write_all(&bytes[..read]).await.is_err() {
                    break;
                }
            }
        }

        /// The statements sent since this was last asked. Each was one message
        /// with its values in it, and with how long it may wait said for that
        /// one transaction: nothing was prepared, and nothing is left on the
        /// connection.
        fn since(&self) -> Vec<String> {
            let bound = |said: &str| Some(said.strip_prefix("QSELECT set_config('lock_timeout', '")?.split_once("ms', true), set_config('statement_timeout', '")?.1.split_once("ms', true); ")?.1.to_string());
            let sent = std::mem::take(&mut *self.messages.lock().unwrap());
            sent.iter().map(|said| bound(said).filter(|statement| !statement.contains("set_config")).unwrap_or_else(|| panic!("no statement with its bound: {said}"))).collect()
        }
    }

    /// A schema of a test's own in the database the tests are given, in which
    /// the database's clock is one the test turns.
    pub(crate) struct Database {
        /// The way to it, by which everything is taken down, and its name.
        url: String,
        sent: Arc<Sent>,
        schema: String,
        /// What the test asks of the database by itself.
        own: Client,
    }

    impl Database {
        async fn new() -> Option<Database> {
            let given = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty())?;
            let (own, schema) = (session(given.trim()).await, format!("said_{}", uuid::Uuid::now_v7().simple()));
            // The name is found there before it is among the database's own.
            own.batch_execute(&format!(
                "CREATE SCHEMA {schema}; CREATE TABLE {schema}.turned (ms BIGINT NOT NULL); INSERT INTO {schema}.turned VALUES (0); \
                 CREATE FUNCTION {schema}.clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE \
                 AS 'SELECT pg_catalog.clock_timestamp() + (SELECT ms FROM {schema}.turned) * interval ''1 millisecond'''"
            ))
            .await
            .unwrap();
            let (way, sent) = Sent::to(given.trim()).await;
            Some(Database { url: Self::within(&way, &schema), sent, schema, own })
        }

        fn within(url: &str, schema: &str) -> String {
            format!("{url}{}options=-c%20search_path%3D{schema}%2Cpg_catalog", if url.contains('?') { '&' } else { '?' })
        }

        /// The tables that are in it, but for the test's own.
        async fn tables(&self) -> Vec<String> {
            let rows = self.own.query("SELECT tablename::text FROM pg_tables WHERE schemaname = $1 AND tablename <> 'turned' ORDER BY 1", &[&self.schema]).await.unwrap();
            rows.iter().map(|row| row.get(0)).collect()
        }

        async fn gone(&self) {
            self.own.batch_execute(&format!("DROP SCHEMA {} CASCADE", self.schema)).await.unwrap();
        }
    }

    /// A catalog, and what a test does to it from outside.
    pub(crate) struct Here {
        pub(crate) catalog: Arc<Catalog>,
        database: Option<Database>,
    }

    impl Here {
        /// The same test in both catalogs, the second where there is one.
        pub(crate) async fn in_both<F: Future<Output = ()>>(test: impl Fn(Arc<Here>) -> F) {
            test(Arc::new(Here { catalog: Catalog::memory(), database: None })).await;
            let Some(here) = Self::in_a_database().await else { return };
            test(here.clone()).await;
            here.database.as_ref().unwrap().gone().await;
        }

        pub(crate) async fn in_a_database() -> Option<Arc<Here>> {
            let database = Database::new().await?;
            Some(Arc::new(Here { catalog: Catalog::postgres(&database.url), database: Some(database) }))
        }

        /// The clock that asks and claims go by is so much further on.
        pub(crate) async fn turn(&self, ms: i64) {
            self.catalog.ahead.fetch_add(ms, Ordering::SeqCst);
            if let Some(database) = &self.database {
                assert_eq!(database.own.execute(&format!("UPDATE {}.turned SET ms = ms + $1", database.schema), &[&ms]).await.unwrap(), 1);
            }
        }

        /// Whatever goes by that clock is not answered from now on, or is
        /// again: the catalog in memory is away, and the database has a time
        /// that is none.
        pub(crate) async fn goes_away(&self, away: bool) {
            match (&self.catalog.kept, &self.database) {
                (Kept::Memory { away: is, .. }, _) => is.store(away, Ordering::SeqCst),
                (_, Some(database)) => {
                    let ms: i64 = if away { 400_000_000_000_000_000 } else { -400_000_000_000_000_000 };
                    assert_eq!(database.own.execute(&format!("UPDATE {}.turned SET ms = ms + $1", database.schema), &[&ms]).await.unwrap(), 1);
                }
                _ => unreachable!(),
            }
        }

        pub(crate) fn in_memory(&self) -> bool {
            self.database.is_none()
        }

        /// The test is done with its database.
        pub(crate) async fn gone(&self) {
            self.database.as_ref().unwrap().gone().await
        }

        /// Another session of the database, which has locked or changed what
        /// `said` does and is not done with it.
        pub(crate) async fn another_session(&self, said: &str) -> Client {
            let other = session(std::env::var("SIGLAKE_TEST_CATALOG").unwrap().trim()).await;
            other.batch_execute(&format!("SET search_path = {}, pg_catalog", self.database.as_ref().unwrap().schema)).await.unwrap();
            other.batch_execute(&format!("BEGIN; {said}")).await.unwrap();
            other
        }

        /// The answer to `asks` where it comes to what another session has
        /// changed and is not done with, and waits: that ends with `ends`. It
        /// waits where all of the program ask, or `aside`, on a connection of
        /// its own.
        async fn met<T: Send + 'static>(&self, theirs: &str, ends: &str, aside: bool, asks: impl Future<Output = Result<T>> + Send + 'static) -> T {
            let other = self.another_session(theirs).await;
            let pid: i32 = other.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
            // What a session sees of the others stands still in a transaction.
            let looker = session(std::env::var("SIGLAKE_TEST_CATALOG").unwrap().trim()).await;
            let waits = async || looker.query_one("SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))", &[&pid]).await.unwrap().get::<_, i64>(0) > 0;
            let asks = tokio::spawn(asks);
            while (aside && self.catalog.aside.available_permits() == ASIDE) || !waits().await {
                assert!(!asks.is_finished(), "it waits for the other's");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other.batch_execute(ends).await.unwrap();
            asks.await.unwrap().unwrap()
        }

        /// The commits of `table` that are claimed, each with who by.
        async fn held(&self, table: &TableName) -> Vec<(String, Claimant)> {
            self.standing().await.claims.into_iter().filter(|claim| claim.table == *table).map(|claim| (claim.manifest, claim.by)).collect()
        }

        pub(crate) async fn standing(&self) -> Standing {
            self.catalog.standing().await.unwrap()
        }

        /// How many statements were sent since this was last asked. In
        /// memory there are none to count.
        pub(crate) fn sent(&self) -> Option<usize> {
            self.database.as_ref().map(|database| database.sent.since().len())
        }
    }

    /// A task of these commits, each of a thousand rows.
    pub(crate) fn task(commits: &[&str]) -> Vec<(String, u64)> {
        commits.iter().map(|commit| (commit.to_string(), 1000)).collect()
    }

    pub(crate) fn names(commits: &[&str]) -> Vec<String> {
        commits.iter().map(|commit| commit.to_string()).collect()
    }

    fn by(who: &Claimant, commits: &[&str]) -> Vec<(String, Claimant)> {
        commits.iter().map(|commit| (commit.to_string(), who.clone())).collect()
    }

    /// Where one commit of a task is another's, whichever it is, nothing of
    /// the task is claimed; where none is, all of it. And of four that ask at
    /// the same moment exactly one has the task they all want, and where each
    /// wants a commit that the next wants too, each has all or nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_task_is_claimed_whole_or_not_at_all() {
        Here::in_both(async |here: Arc<Here>| {
            let (table, other) = (fresh("said"), fresh("said"));
            let [a, b, c, d] = ["a", "b", "c", "d"].map(Claimant::new);
            assert!(here.catalog.claim(&table, &a, &task(&["m3", "m4", "m5"]), &[], MINUTE).await.unwrap());
            // None of the catalog's tables was there.
            if let Some(database) = &here.database {
                assert_eq!(std::mem::take(&mut *database.sent.errors.lock().unwrap()).len(), 1);
            }
            for others in [["m1", "m2", "m3"], ["m2", "m4", "m6"], ["m5", "m6", "m7"]] {
                assert!(!here.catalog.another().claim(&table, &b, &task(&others), &[], MINUTE).await.unwrap(), "{others:?}");
                assert_eq!(here.held(&table).await, by(&a, &["m3", "m4", "m5"]), "{others:?}");
            }
            // A refusal of what another had before is no error of the
            // database's, which would be a line of its log each time.
            if let Some(database) = &here.database {
                assert_eq!(*database.sent.errors.lock().unwrap(), Vec::<String>::new());
            }
            assert!(here.catalog.another().claim(&table, &b, &task(&["m1", "m2", "m6", "m7"]), &[], MINUTE).await.unwrap());
            assert!(here.catalog.claim(&other, &b, &task(&["m3", "m4", "m5"]), &[], MINUTE).await.unwrap(), "of another table");
            // What is one's own already is claimed with what is not, and a
            // commit that is named twice is one.
            assert!(here.catalog.claim(&table, &a, &task(&["m5", "m8", "m8"]), &[], MINUTE).await.unwrap());
            let all = here.standing().await.claims;
            assert!(all.iter().all(|claim| claim.rows == 1000 && claim.left_ms > MINUTE - 10_000 && claim.left_ms <= MINUTE), "{all:?}");
            assert_eq!(here.held(&other).await, by(&b, &["m3", "m4", "m5"]));
            assert_eq!(here.held(&table).await.into_iter().filter(|(_, by)| *by == a).collect::<Vec<_>>(), by(&a, &["m3", "m4", "m5", "m8"]));

            // Each over a connection of its own.
            let catalogs = [here.catalog.another(), here.catalog.another(), here.catalog.another(), here.catalog.another()];
            for (round, tasks) in [[["n1", "n2", "n3"]; 4], [["n1", "n2", "n3"], ["n3", "n4", "n5"], ["n5", "n6", "n7"], ["n7", "n8", "n1"]]].into_iter().cycle().take(8).enumerate() {
                let table = fresh("said");
                let tries: Vec<_> = catalogs
                    .iter()
                    .zip([&a, &b, &c, &d])
                    .zip(tasks)
                    .map(|((catalog, who), commits)| {
                        let (catalog, who, table) = (catalog.clone(), who.clone(), table.clone());
                        tokio::spawn(async move { catalog.claim(&table, &who, &task(&commits), &[], MINUTE).await.unwrap().then_some((who, commits)) })
                    })
                    .collect();
                let mut had = Vec::new();
                for tried in tries {
                    had.extend(tried.await.unwrap());
                }
                let mut right: Vec<(String, Claimant)> = had.iter().flat_map(|(who, commits)| by(who, commits)).collect();
                right.sort_by(|a, b| a.0.cmp(&b.0));
                assert_eq!(here.held(&table).await, right, "round {round}: what is held is what those have that were told so");
                assert!(if round % 2 == 0 { had.len() == 1 } else { had.len() == 1 || had.len() == 2 }, "round {round}: {had:?}");
            }
        })
        .await;
    }

    /// A commit that becomes another's while the statement that claims it
    /// runs, after the statement has found it free and has claimed one before
    /// it: the claim is not had, and nothing of it is left. Where the other
    /// takes its own back it is had. In the database alone: in memory there
    /// is no meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claim_of_which_a_commit_becomes_anothers_meanwhile_is_taken_back_whole() {
        let Some(here) = Here::in_a_database().await else { return };
        let (table, a, b) = (fresh("said"), Claimant::new("a"), Claimant::new("b"));
        assert!(here.catalog.claim(&table, &a, &task(&["m0"]), &[], MINUTE).await.unwrap());
        let theirs = format!("INSERT INTO siglake_claims VALUES ('{CATALOG_NAME}', '{}', '{}', 'm2', 'b', {}, 1000, {DB_NOW_MS} + {MINUTE})", table.namespace, table.table, b.start);
        for (ends, had, aside) in [("COMMIT", false, false), ("ROLLBACK", true, false), ("COMMIT", false, true), ("ROLLBACK", true, true)] {
            let (catalog, of, who) = (here.catalog.clone(), table.clone(), a.clone());
            assert_eq!(here.met(&theirs, ends, aside, async move { catalog.claim(&of, &who, &task(&["m3", "m2", "m1"]), &[], MINUTE).await }).await, had, "{ends}, aside: {aside}");
            let mut right = by(&a, &["m0"]);
            right.extend(if had { by(&a, &["m1", "m2", "m3"]) } else { by(&b, &["m2"]) });
            assert_eq!(here.held(&table).await, right, "{ends}, aside: {aside}");
            assert_eq!(here.catalog.let_go(&table, &b, &names(&["m2"])).await.unwrap(), u64::from(!had));
            assert_eq!(here.catalog.let_go(&table, &a, &names(&["m1", "m2", "m3"])).await.unwrap(), if had { 3 } else { 0 });
        }
        here.gone().await;
    }

    /// Of claims that have run out, where what their holder does and what one
    /// does that has seen them stand so meet at one commit, whichever comes
    /// second goes by what the first has done: a claim of it as it stood is
    /// refused once the holder has renewed it, and nothing of it is left; and
    /// once the other has it a renewal comes back short by that one and a
    /// letting go leaves it. Where the first takes its own back the second
    /// has what it asked for.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn where_a_renewal_a_claim_and_a_letting_go_meet_the_second_goes_by_the_first() {
        let Some(here) = Here::in_a_database().await else { return };
        let (a, b) = (Claimant::new("a"), Claimant::new("b"));
        for (ends, done, aside) in [("COMMIT", true, false), ("ROLLBACK", false, false), ("COMMIT", true, true), ("ROLLBACK", false, true)] {
            let said = format!("{ends}, aside: {aside}");
            for second in ["claim", "renew", "let go"] {
                let table = fresh("said");
                assert!(here.catalog.claim(&table, &a, &task(&["m1", "m2"]), &[], MINUTE).await.unwrap());
                here.turn(MINUTE).await;
                let stood: Vec<_> = here.standing().await.claims.into_iter().filter(|claim| claim.table == table).collect();
                let of = format!("until_ms = {DB_NOW_MS} + {MINUTE} WHERE table_name = '{}'", table.table);
                let (renewed, taken) = (format!("UPDATE siglake_claims SET {of}"), format!("UPDATE siglake_claims SET holder = 'b', start_number = {}, {of} AND manifest = 'm2'", b.start));
                let (catalog, of, first, other) = (here.catalog.clone(), table.clone(), a.clone(), b.clone());
                let right = match second {
                    "claim" => {
                        let had = here.met(&renewed, ends, aside, async move { catalog.claim(&of, &other, &task(&["m0", "m1", "m2"]), &stood, MINUTE).await }).await;
                        assert_eq!(had, !done, "{said}");
                        if done { by(&a, &["m1", "m2"]) } else { by(&b, &["m0", "m1", "m2"]) }
                    }
                    "renew" => {
                        let own = ["m1", "m2"].map(|manifest| (table.clone(), manifest.to_string()));
                        let mut had = here.met(&taken, ends, aside, async move { catalog.renew(&first, &own, 2 * MINUTE).await }).await;
                        had.sort();
                        assert_eq!(had.into_iter().map(|(_, manifest)| manifest).collect::<Vec<_>>(), if done { vec!["m1"] } else { vec!["m1", "m2"] }, "{said}");
                        let left: Vec<_> = here.standing().await.claims.into_iter().filter(|claim| claim.table == table).map(|claim| claim.left_ms > MINUTE).collect();
                        assert_eq!(left, [true, !done], "{said}");
                        if done { [by(&a, &["m1"]), by(&b, &["m2"])].concat() } else { by(&a, &["m1", "m2"]) }
                    }
                    _ => {
                        let gone = here.met(&taken, ends, aside, async move { catalog.let_go(&of, &first, &names(&["m1", "m2"])).await }).await;
                        assert_eq!(gone, if done { 1 } else { 2 }, "{said}");
                        if done { by(&b, &["m2"]) } else { Vec::new() }
                    }
                };
                assert_eq!(here.held(&table).await, right, "{second}, {said}");
            }
        }
        here.gone().await;
    }

    /// A claim that the database refuses for something else than its holder is
    /// an error, and not one of another's: here the table has a column more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claim_that_is_refused_for_another_column_is_not_said_to_be_anothers() {
        let Some(here) = Here::in_a_database().await else { return };
        let (table, a) = (fresh("said"), Claimant::new("a"));
        assert_eq!(here.catalog.ask(&table, "a", 1, "", 0, MINUTE).await.unwrap(), 0);
        let other = here.another_session("ALTER TABLE siglake_claims ADD COLUMN more BIGINT NOT NULL").await;
        other.batch_execute("COMMIT").await.unwrap();
        let err = here.catalog.claim(&table, &a, &task(&["m1"]), &[], MINUTE).await.unwrap_err();
        assert!(format!("{err:#}").contains("\"more\"") && !away(&err) && !may_have_been_made(&err), "{err:#}");
        here.gone().await;
    }

    /// Of programs that claim for the first time at the same moment, where the
    /// two tables are not there, each makes them or is told that they are, and
    /// each has what it claims.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_first_to_claim_make_the_tables_and_all_of_them_have_what_they_claim() {
        for _ in 0..3 {
            let Some(here) = Here::in_a_database().await else { return };
            here.catalog.reached().await.unwrap();
            let (table, all) = (fresh("said"), ["a", "b", "c", "d"].map(|name| (here.catalog.another(), Claimant::new(name))));
            for (catalog, _) in &all {
                catalog.reached().await.unwrap();
            }
            let claims = all.each_ref().map(|(catalog, who)| {
                let (catalog, who, table) = (catalog.clone(), who.clone(), table.clone());
                tokio::spawn(async move { catalog.claim(&table, &who, &task(&[who.name.as_str()]), &[], MINUTE).await })
            });
            for claim in claims {
                assert!(claim.await.unwrap().unwrap());
            }
            let right: Vec<_> = all.iter().map(|(_, who)| (who.name.clone(), who.clone())).collect();
            assert_eq!(here.held(&table).await, right);
            here.database.as_ref().unwrap().gone().await;
        }
    }

    /// In the database, with one claim locked by another session and then with
    /// the two tables: whatever asks or claims, or reads or takes out what is,
    /// waits for no longer than it may, is ended there and says so. It was not
    /// done, and a claim is not said to be another's for it. Meanwhile the
    /// commits of another table go on, over the connection that all of a
    /// program ask over. Let go of, everything is as it was, and is done.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn what_asks_and_claims_wait_for_is_waited_for_no_longer_than_it_may_and_by_no_commit() {
        let Some(here) = Here::in_a_database().await else { return };
        let lock_wait = Duration::from_secs(1);
        let catalog = Catalog::postgres_waiting(&here.database.as_ref().unwrap().url, lock_wait);
        let (table, busy, a, b) = (fresh("said"), fresh("said"), Claimant::new("a"), Claimant::new("b"));
        for table in [&table, &busy] {
            assert!(catalog.swap(table, None, "0").await.unwrap());
        }
        assert_eq!(catalog.ask(&table, "a", 1, "", 9, MINUTE).await.unwrap(), 9);
        assert!(catalog.claim(&table, &a, &task(&["m1", "m2"]), &[], MINUTE).await.unwrap());
        let said = async || {
            let mut said = here.standing().await;
            said.asks.iter_mut().for_each(|ask| ask.left_ms = 0);
            said.claims.iter_mut().for_each(|claim| claim.left_ms = 0);
            said
        };
        let (before, own) = (said().await, ["m1", "m2"].map(|manifest| (table.clone(), manifest.to_string())));
        let ask = |what: &'static str| {
            let (catalog, table, a, own) = (catalog.clone(), table.clone(), a.clone(), own.clone());
            async move {
                match what {
                    "claim" => catalog.claim(&table, &a, &task(&["m1", "m2", "m3"]), &[], 2 * MINUTE).await.map(|had| assert!(had)),
                    "renew" => catalog.renew(&a, &own, 2 * MINUTE).await.map(|renewed| assert_eq!(renewed.len(), 2)),
                    "look" => catalog.standing().await.map(|standing| assert_eq!((standing.asks.len(), standing.claims.len()), (1, 3))),
                    "ask" => catalog.ask(&table, "a", 2, "", 8, 2 * MINUTE).await.map(|bound| assert_eq!(bound, 8)),
                    "ask for less" => catalog.ask_for_less(&table, 7).await.map(|there| assert!(there)),
                    "ask no more" => catalog.ask_no_more(&table, "a").await.map(|own| assert!(own)),
                    "let go" => catalog.let_go(&table, &a, &names(&["m1", "m2", "m3"])).await.map(|own| assert_eq!(own, 3)),
                    _ => catalog.forget(&table).await.map(|there| assert!(there)),
                }
            }
        };
        let all = ["claim", "renew", "look", "ask", "ask for less", "ask no more", "let go", "forget"];
        let mut at = 0;
        // Of those that wait for one row each has it to itself. For a table
        // three wait at once, as many as may.
        for (locks, asks) in [
            ("SELECT 1 FROM siglake_claims WHERE manifest = 'm2' FOR UPDATE", vec![&["claim"][..], &["renew"], &["let go"], &["forget"]]),
            ("LOCK TABLE siglake_asks, siglake_claims IN ACCESS EXCLUSIVE MODE", all.chunks(ASIDE).collect()),
        ] {
            let other = here.another_session(locks).await;
            if asks[0].len() == 1 {
                // What is another's is told to be at once, locked or not.
                assert!(!catalog.claim(&table, &b, &task(&["m2", "m3"]), &[], MINUTE).await.unwrap());
            }
            for together in asks {
                let from = std::time::Instant::now();
                let waiting: Vec<_> = together.iter().map(|what| tokio::spawn({ let ask = ask(*what); async move { (ask.await, from.elapsed()) } })).collect();
                let mut slowest = Duration::ZERO;
                while !waiting.iter().all(|one| one.is_finished()) {
                    let asked = std::time::Instant::now();
                    assert!(catalog.swap(&busy, Some(&at.to_string()), &(at + 1).to_string()).await.unwrap());
                    (at, slowest) = (at + 1, slowest.max(asked.elapsed()));
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                assert!(slowest < lock_wait * 3 / 4, "{together:?}: a commit waited {slowest:?}");
                for (what, one) in together.iter().zip(waiting) {
                    let (told, took) = one.await.unwrap();
                    let err = told.expect_err(what);
                    let said = format!("{err:#}");
                    assert!(took >= lock_wait && took < lock_wait * 2, "{what}, {locks}: {took:?}");
                    assert!(waited_out(&err) && away(&err) && !may_have_been_made(&err), "{what}: {said}");
                    assert!(said.contains("another session of the catalog's database has it locked, and this waited for 1 s"), "{what}: {said}");
                }
            }
            other.batch_execute("ROLLBACK").await.unwrap();
            assert_eq!(said().await, before, "{locks}");
            assert_eq!(catalog.current(&table).await.unwrap().as_deref(), Some("0"));
        }
        for what in all {
            ask(what).await.unwrap();
        }
        assert_eq!(here.standing().await, Standing::default());
        here.gone().await;
    }

    /// Whatever a name, or a setting, has in it, it is asked and claimed by
    /// that. What no text of the database can have in it is refused, and
    /// nothing is sent.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn whatever_a_name_has_in_it_it_is_asked_and_claimed_by_it() {
        Here::in_both(async |here: Arc<Here>| {
            let odd = |name: &str| format!("{name} it's \\ $1 ''\\' \"x\" {{}},\n--ä");
            let table = TableName { namespace: odd("n"), table: odd("t") };
            let (a, b) = (Claimant::new(&odd("a")), Claimant::new(&odd("b")));
            let manifests = [odd("m1"), odd("m2")];
            let commits = manifests.clone().map(|manifest| (manifest, 1000));
            let own = manifests.clone().map(|manifest| (table.clone(), manifest));
            assert!(here.catalog.swap(&table, None, "a").await.unwrap());
            assert!(here.catalog.claim(&table, &a, &commits, &[], MINUTE).await.unwrap());
            assert!(!here.catalog.claim(&table, &b, &commits, &[], MINUTE).await.unwrap());
            let mut renewed = here.catalog.renew(&a, &own, MINUTE).await.unwrap();
            renewed.sort();
            assert_eq!(renewed, own);
            here.turn(MINUTE).await;
            assert!(here.catalog.claim(&table, &b, &commits, &here.standing().await.claims, MINUTE).await.unwrap());
            assert_eq!(here.catalog.ask(&table, &a.name, 1, &odd("settings"), 7, MINUTE).await.unwrap(), 7);
            assert!(here.catalog.ask_for_less(&table, 5).await.unwrap());
            let standing = here.standing().await;
            assert_eq!(standing.asks, [Ask { table: table.clone(), keeper: a.name.clone(), rows: 1, settings: odd("settings"), most_bytes: 5, scheme: SCHEME, left_ms: standing.asks[0].left_ms }]);
            assert_eq!(standing.claims.iter().map(|claim| (claim.table.clone(), claim.manifest.clone())).collect::<Vec<_>>(), own);
            assert!(standing.claims.iter().all(|claim| claim.by == b));
            assert_eq!(here.catalog.let_go(&table, &a, &manifests).await.unwrap(), 0);
            assert_eq!(here.catalog.let_go(&table, &b, &manifests[..1]).await.unwrap(), 1);
            assert!(here.catalog.forget(&table).await.unwrap());
            assert_eq!(here.standing().await, Standing::default());
            if here.in_memory() {
                return;
            }
            here.sent();
            let (none, nobody) = ("a\0b".to_string(), Claimant::new("a\0b"));
            let nowhere = TableName { namespace: "said".to_string(), table: none.clone() };
            for refused in [
                here.catalog.claim(&table, &a, &[(none.clone(), 1), ("m1".to_string(), 1)], &[], MINUTE).await.map(drop),
                here.catalog.claim(&nowhere, &a, &commits, &[], MINUTE).await.map(drop),
                here.catalog.renew(&nobody, &own, MINUTE).await.map(drop),
                here.catalog.let_go(&table, &a, &[none.clone()]).await.map(drop),
                here.catalog.ask(&table, "a", 1, &none, 0, MINUTE).await.map(drop),
                here.catalog.ask_no_more(&table, &none).await.map(drop),
            ] {
                let err = refused.unwrap_err();
                assert!(format!("{err:#}").contains("takes in no text") && !away(&err) && !may_have_been_made(&err), "{err:#}");
            }
            assert_eq!(here.sent(), Some(0));
        })
        .await;
    }

    /// Whoever is told that a table of the catalog's is there while the
    /// database does not find it asks again, and not at once alone: that is so
    /// for a moment of a table that another has just made. Here the name is
    /// that of a type, and is taken for as long as the test wants it to be:
    /// of the tables of any catalog, of the compactors' and of the claims'.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_table_that_is_said_to_be_there_and_is_not_found_is_asked_for_again() {
        let Some(here) = Here::in_a_database().await else { return };
        let database = here.database.as_ref().unwrap();
        for (n, name) in ["siglake_keepers", "siglake_compactors", "siglake_claims"].into_iter().enumerate() {
            database.own.batch_execute(&format!("CREATE TYPE {}.{name} AS ENUM ()", database.schema)).await.unwrap();
            database.sent.errors.lock().unwrap().clear();
            let asks = tokio::spawn({
                let (catalog, table, a) = (here.catalog.clone(), fresh("said"), Claimant::new("a"));
                async move {
                    match n {
                        0 => catalog.reached().await,
                        1 => catalog.compactors("a", &[], MINUTE).await.map(|all| assert_eq!(all.len(), 1)),
                        _ => catalog.claim(&table, &a, &task(&["m1"]), &[], MINUTE).await.map(|had| assert!(had)),
                    }
                }
            });
            // The first two are told besides that there is no such table.
            let taken = || database.sent.errors.lock().unwrap().iter().filter(|said| said.contains("42710") || said.contains("23505")).count();
            while taken() < 3 {
                assert!(!asks.is_finished(), "{name} is asked for again: {:?}", database.sent.errors.lock().unwrap());
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            database.own.batch_execute(&format!("DROP TYPE {}.{name}", database.schema)).await.unwrap();
            asks.await.unwrap().unwrap();
            assert!(database.tables().await.contains(&name.to_string()));
        }
        here.gone().await;
    }

    /// The claims of one start, of whatever tables, are claimed again by one
    /// statement. Its answer is short by exactly those that another has taken
    /// meanwhile, or that are gone, and those stay as they are. One that had
    /// run out and that nobody took is its holder's again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn claims_are_renewed_by_one_question_which_says_whose_they_are_still() {
        Here::in_both(async |here: Arc<Here>| {
            let (one, other, forgotten) = (fresh("said"), fresh("said"), fresh("said"));
            let (a, again, b) = (Claimant::new("a"), Claimant::new("a"), Claimant::new("b"));
            let of = |table: &TableName, commits: &[&str]| commits.iter().map(|commit| (table.clone(), commit.to_string())).collect::<Vec<_>>();
            let sorted = |mut commits: Vec<(TableName, String)>| {
                commits.sort();
                commits
            };
            for (table, commits) in [(&one, ["m1", "m2", "m3"]), (&other, ["m1", "m2", "m3"]), (&forgotten, ["m1", "m2", "m3"])] {
                assert!(here.catalog.claim(table, &a, &task(&commits), &[], MINUTE).await.unwrap());
            }
            assert!(here.catalog.claim(&one, &b, &task(&["m4"]), &[], MINUTE).await.unwrap());
            let held = [of(&one, &["m1", "m2", "m3"]), of(&other, &["m1", "m2", "m3"]), of(&forgotten, &["m1", "m2", "m3"])].concat();
            here.turn(MINUTE / 2).await;
            here.sent();
            assert_eq!(sorted(here.catalog.renew(&a, &held, MINUTE).await.unwrap()), sorted(held.clone()));
            assert!(here.sent().is_none_or(|sent| sent == 1));
            let left = async || here.standing().await.claims.into_iter().map(|claim| (claim.by, claim.left_ms > MINUTE - 10_000)).collect::<Vec<_>>();
            assert_eq!(left().await.into_iter().filter(|(by, whole)| *by == a && *whole).count(), 9);
            assert!(left().await.contains(&(b.clone(), false)), "another's is not renewed with them");
            // They have run out, but the ones the other claims. It takes one
            // of them, and one of the tables is forgotten.
            here.turn(MINUTE).await;
            let gone: Vec<_> = here.standing().await.claims.into_iter().filter(|claim| claim.table == other && claim.manifest == "m2").collect();
            assert!(here.catalog.claim(&other, &b, &task(&["m2"]), &gone, 10 * MINUTE).await.unwrap());
            here.catalog.swap(&forgotten, None, "a").await.unwrap();
            assert!(here.catalog.forget(&forgotten).await.unwrap());
            // Not those of another start of the name, whatever it says it has.
            assert_eq!(here.catalog.renew(&again, &held, MINUTE).await.unwrap(), []);
            assert_eq!(left().await.into_iter().filter(|(by, whole)| *by == a && *whole).count(), 0);
            let right = [of(&one, &["m1", "m2", "m3"]), of(&other, &["m1", "m3"])].concat();
            assert_eq!(sorted(here.catalog.renew(&a, &held, MINUTE).await.unwrap()), sorted(right.clone()));
            let standing = here.standing().await.claims;
            let theirs: Vec<_> = standing.iter().filter(|claim| claim.by == a).map(|claim| (claim.table.clone(), claim.manifest.clone())).collect();
            assert_eq!(theirs, sorted(right));
            assert!(standing.iter().filter(|claim| claim.by == a).all(|claim| claim.left_ms > MINUTE - 10_000));
            assert_eq!(standing.iter().filter(|claim| claim.by == b).map(|claim| (claim.manifest.as_str(), claim.left_ms > MINUTE)).collect::<Vec<_>>(), if one < other { [("m4", false), ("m2", true)] } else { [("m2", true), ("m4", false)] });
            // Of what it names alone, though it has more.
            here.turn(MINUTE / 2).await;
            assert_eq!(here.catalog.renew(&a, &of(&one, &["m1"]), MINUTE).await.unwrap(), of(&one, &["m1"]));
            assert_eq!(left().await.into_iter().filter(|(by, whole)| *by == a && *whole).count(), 1);
        })
        .await;
    }

    /// A claim stands until a time of the catalog's own clock, which may be
    /// a day from the program's, and for as long as it was asked for. Then it
    /// has run out. It is not had by another for that alone, as its holder
    /// may be about to renew it: but by one that says of it that it had run
    /// out, as it stood. One that stands is not had by that, nor one that
    /// was claimed anew since.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claim_stands_until_a_time_of_the_catalogs_own_clock() {
        Here::in_both(async |here: Arc<Here>| {
            let (table, a, b) = (fresh("said"), Claimant::new("a"), Claimant::new("b"));
            let both = task(&["m1", "m2"]);
            for turned in [0, 24 * 60 * MINUTE] {
                here.turn(turned).await;
                assert!(here.catalog.claim(&table, &a, &both, &[], MINUTE).await.unwrap());
                let claims = here.standing().await.claims;
                assert!(claims.len() == 2 && claims.iter().all(|claim| claim.left_ms > MINUTE - 10_000 && claim.left_ms <= MINUTE), "{turned}: {claims:?}");
                assert_eq!(claims[0].until_ms, claims[1].until_ms, "one time for the task");
                // Named by another while it stands.
                assert!(!here.catalog.claim(&table, &b, &both, &claims, MINUTE).await.unwrap());
                here.turn(MINUTE).await;
                let claims = here.standing().await.claims;
                assert!(claims.len() == 2 && claims.iter().all(|claim| claim.left_ms <= 0 && claim.left_ms > -10_000), "{turned}: {claims:?}");
                assert!(!here.catalog.claim(&table, &b, &both, &[], MINUTE).await.unwrap());
                assert!(!here.catalog.claim(&table, &b, &both, &claims[..1], MINUTE).await.unwrap(), "of the other it does not say so");
                assert_eq!(here.held(&table).await, by(&a, &["m1", "m2"]));
                // Its holder has it for as long again.
                assert!(here.catalog.claim(&table, &a, &both, &[], MINUTE).await.unwrap());
                here.turn(MINUTE).await;
                assert!(!here.catalog.claim(&table, &b, &both, &claims, MINUTE).await.unwrap(), "it was claimed anew after that");
                let claims = here.standing().await.claims;
                assert!(here.catalog.claim(&table, &b, &both, &claims, MINUTE).await.unwrap());
                assert_eq!(here.held(&table).await, by(&b, &["m1", "m2"]));
                assert_eq!(here.catalog.let_go(&table, &b, &names(&["m1", "m2"])).await.unwrap(), 2);
            }
        })
        .await;
    }

    /// A compactor that is started again under its name has not what the one
    /// before it had claimed: it neither claims it, nor lets go of it, before
    /// it has run out. Nor has the one before what the other has claimed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_starts_under_one_name_do_not_share_their_claims() {
        Here::in_both(async |here: Arc<Here>| {
            let (table, first, again) = (fresh("said"), Claimant::new("c"), Claimant::new("c"));
            assert!(first.name == again.name && first.start != again.start && first.start > 0 && again.start > 0);
            assert!(here.catalog.claim(&table, &first, &task(&["m1", "m2"]), &[], MINUTE).await.unwrap());
            assert!(!here.catalog.claim(&table, &again, &task(&["m2", "m3"]), &[], MINUTE).await.unwrap());
            assert_eq!(here.catalog.let_go(&table, &again, &names(&["m1", "m2"])).await.unwrap(), 0);
            assert_eq!(here.held(&table).await, by(&first, &["m1", "m2"]));
            here.turn(MINUTE).await;
            assert!(!here.catalog.claim(&table, &again, &task(&["m2", "m3"]), &[], MINUTE).await.unwrap());
            let claims = here.standing().await.claims;
            assert!(here.catalog.claim(&table, &again, &task(&["m2", "m3"]), &claims, MINUTE).await.unwrap());
            assert!(!here.catalog.claim(&table, &first, &task(&["m1", "m2"]), &[], MINUTE).await.unwrap());
            assert_eq!(here.catalog.let_go(&table, &first, &names(&["m1", "m2", "m3"])).await.unwrap(), 1);
            assert_eq!(here.held(&table).await, by(&again, &["m2", "m3"]));
        })
        .await;
    }

    /// The commits of one task are let go of by whoever holds them, and no
    /// others of its own, of another table, or of another's: not where they
    /// were its own, ran out, and another has them now.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claim_is_let_go_of_by_its_holder_and_by_nobody_else() {
        Here::in_both(async |here: Arc<Here>| {
            let (table, other) = (fresh("said"), fresh("said"));
            let [a, b] = ["a", "b"].map(Claimant::new);
            // Nothing to let go of, and nothing is made for it.
            assert_eq!(here.catalog.let_go(&table, &a, &names(&["m1"])).await.unwrap(), 0);
            for (table, commits) in [(&table, ["m1", "m2"]), (&table, ["m3", "m4"]), (&other, ["m1", "m2"])] {
                assert!(here.catalog.claim(table, &a, &task(&commits), &[], MINUTE).await.unwrap());
            }
            assert_eq!(here.catalog.let_go(&table, &b, &names(&["m1", "m2"])).await.unwrap(), 0);
            assert_eq!(here.catalog.let_go(&table, &a, &names(&["m1", "m2"])).await.unwrap(), 2);
            assert_eq!(here.catalog.let_go(&table, &a, &names(&["m1", "m2"])).await.unwrap(), 0);
            assert_eq!((here.held(&table).await, here.held(&other).await), (by(&a, &["m3", "m4"]), by(&a, &["m1", "m2"])));
            // What was let go of is anybody's at once.
            assert!(here.catalog.claim(&table, &b, &task(&["m1", "m2"]), &[], MINUTE).await.unwrap());
            here.turn(MINUTE).await;
            let claims = here.standing().await.claims;
            assert!(here.catalog.claim(&table, &b, &task(&["m3"]), &claims, MINUTE).await.unwrap());
            assert_eq!(here.catalog.let_go(&table, &a, &names(&["m3", "m4"])).await.unwrap(), 1);
            assert_eq!(here.held(&table).await, by(&b, &["m1", "m2", "m3"]));
        })
        .await;
    }

    /// An ask is one row for a table. It is renewed by its keeper, replaced by
    /// the next, and taken away by the one that made it; it stands until a
    /// time of the catalog's. The bound on a merged file is the least that
    /// anybody has said for as long as there is an ask, and nought says none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_ask_is_its_keepers_and_keeps_the_least_bound_that_anybody_said() {
        Here::in_both(async |here: Arc<Here>| {
            let (table, other) = (fresh("said"), fresh("said"));
            let (one, two) = ("{\"target_rows\":1}", "it's {\"two\": \"\\\\\"}");
            assert!(!here.catalog.ask_no_more(&table, "a").await.unwrap());
            assert!(!here.catalog.ask_for_less(&table, 5 << 30).await.unwrap());
            assert_eq!(here.catalog.ask(&table, "a", 250_000_000, one, 0, 2 * MINUTE).await.unwrap(), 0);
            assert_eq!(here.catalog.ask(&other, "a", 1, two, 7, 2 * MINUTE).await.unwrap(), 7);
            let of = async |table: &TableName| here.standing().await.asks.into_iter().find(|ask| ask.table == *table);
            let ask = of(&table).await.unwrap();
            assert!(ask.left_ms > 2 * MINUTE - 10_000 && ask.left_ms <= 2 * MINUTE, "{ask:?}");
            let right = Ask { table: table.clone(), keeper: "a".to_string(), rows: 250_000_000, settings: one.to_string(), most_bytes: 0, scheme: 1, left_ms: ask.left_ms };
            assert_eq!(ask, right);
            // Whoever finds a bound out says it: what it said, what the
            // keeper says with its next ask, and what is then the bound.
            for (found, says, bound) in [(None, 0, 0), (Some(8 << 30), 0, 8 << 30), (Some(9 << 30), 0, 8 << 30), (None, 6 << 30, 6 << 30), (None, 7 << 30, 6 << 30), (Some(0), 0, 6 << 30), (Some(5 << 30), 6 << 30, 5 << 30)] {
                if let Some(found) = found {
                    assert!(here.catalog.another().ask_for_less(&table, found).await.unwrap());
                }
                assert_eq!(here.catalog.ask(&table, "a", 3, one, says, MINUTE).await.unwrap(), bound, "{found:?} {says}");
                let ask = of(&table).await.unwrap();
                assert_eq!((ask.rows, ask.most_bytes, ask.left_ms <= MINUTE), (3, bound, true), "{found:?} {says}");
            }
            // Its time runs out, and it is there still.
            here.turn(MINUTE).await;
            assert!(of(&table).await.unwrap().left_ms <= 0 && of(&other).await.unwrap().left_ms > 0);
            // The next keeper's takes its place, and is not the first's.
            assert_eq!(here.catalog.another().ask(&table, "b", 4, two, 0, MINUTE).await.unwrap(), 5 << 30);
            let ask = of(&table).await.unwrap();
            assert_eq!((ask.keeper.as_str(), ask.rows, ask.settings.as_str(), ask.left_ms > 0), ("b", 4, two, true));
            assert!(!here.catalog.ask_no_more(&table, "a").await.unwrap());
            assert!(here.catalog.ask_no_more(&table, "b").await.unwrap());
            assert!(!here.catalog.ask_no_more(&table, "b").await.unwrap());
            assert_eq!((of(&table).await, of(&other).await.unwrap().settings.as_str()), (None, two));
            // A new ask has no bound but its own.
            assert_eq!(here.catalog.ask(&table, "a", 1, one, 0, MINUTE).await.unwrap(), 0);
        })
        .await;
    }

    /// All asks and claims of the catalog are had by one question, however
    /// many the tables, once they are there; before that by one that asks
    /// whether they are. What has run out is among them and is told by the
    /// catalog's own clock.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn all_asks_and_claims_are_read_by_one_question() {
        Here::in_both(async |here: Arc<Here>| {
            here.catalog.reached().await.unwrap();
            here.sent();
            for _ in 0..2 {
                assert_eq!(here.standing().await, Standing::default());
                assert!(here.sent().is_none_or(|sent| sent == 1));
            }
            let mut tables = [fresh("said-1"), fresh("said-2"), fresh("said-2")];
            tables.sort();
            let (a, b, other) = (Claimant::new("a"), Claimant::new("b"), here.catalog.another());
            for (n, table) in tables.iter().enumerate() {
                other.ask(table, "a", n as u64, "", 0, MINUTE * (n as i64 + 1)).await.unwrap();
                assert!(other.claim(table, if n == 1 { &b } else { &a }, &task(&["m2", "m1"]), &[], MINUTE * (n as i64 + 1)).await.unwrap());
            }
            here.turn(MINUTE + MINUTE / 2).await;
            here.sent();
            // The first finds that they are there, and none asks that again.
            for questions in [2, 1, 1] {
                let standing = here.standing().await;
                assert!(here.sent().is_none_or(|sent| sent == questions));
                let asks: Vec<_> = standing.asks.iter().map(|ask| (&ask.table, ask.rows, ask.left_ms > 0)).collect();
                assert_eq!(asks, [(&tables[0], 0, false), (&tables[1], 1, true), (&tables[2], 2, true)]);
                let claims: Vec<_> = standing.claims.iter().map(|claim| (&claim.table, claim.manifest.as_str(), &claim.by, claim.left_ms > 0)).collect();
                let right: Vec<_> = tables.iter().zip([(&a, false), (&b, true), (&a, true)]).flat_map(|(table, (by, stands))| ["m1", "m2"].map(|manifest| (table, manifest, by, stands))).collect();
                assert_eq!(claims, right);
                // One reading of the clock for all of the answer.
                assert!(standing.claims.windows(2).all(|two| two[0].until_ms - two[0].left_ms == two[1].until_ms - two[1].left_ms), "{standing:?}");
            }
        })
        .await;
    }

    /// A table that is taken out of the catalog takes what is asked and
    /// claimed of it along, in the same change, whoever takes it out and
    /// whether or not it has stood in the catalog; and nothing of another.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn what_is_asked_and_claimed_of_a_table_goes_with_it() {
        Here::in_both(async |here: Arc<Here>| {
            let (table, other, none) = (fresh("said"), fresh("said"), fresh("said"));
            for table in [&table, &other] {
                assert!(here.catalog.swap(table, None, "a").await.unwrap());
            }
            // Nothing is asked of any table yet.
            assert!(!here.catalog.another().forget(&none).await.unwrap());
            if let Some(database) = &here.database {
                assert_eq!(database.tables().await, ["iceberg_namespace_properties", "iceberg_tables", "siglake_keepers"]);
            }
            let (a, b) = (Claimant::new("a"), Claimant::new("b"));
            for table in [&table, &other, &none] {
                here.catalog.ask(table, "a", 1, "", 0, MINUTE).await.unwrap();
                assert!(here.catalog.claim(table, &a, &task(&["m1", "m2"]), &[], MINUTE).await.unwrap());
                assert!(here.catalog.claim(table, &b, &task(&["m3"]), &[], MINUTE).await.unwrap());
            }
            here.sent();
            assert!(here.catalog.another().forget(&table).await.unwrap());
            if let Some(database) = &here.database {
                let sent = database.sent.since();
                let last = sent.last().unwrap();
                assert!(["siglake_claims", "siglake_asks", "iceberg_tables"].iter().all(|of| last.contains(&format!("DELETE FROM {of}"))), "one change: {sent:#?}");
            }
            assert!(!here.catalog.forget(&none).await.unwrap());
            assert_eq!(here.catalog.current(&table).await.unwrap(), None);
            let standing = here.standing().await;
            assert_eq!((standing.asks.len(), standing.claims.len()), (1, 3), "{standing:?}");
            assert!(standing.asks[0].table == other && standing.claims.iter().all(|claim| claim.table == other), "{standing:?}");
        })
        .await;
    }

    /// What has run out for a day is taken out by the next program that asks
    /// or claims for the first time, of whatever table it is and whoever's it
    /// was; what has run out for less stays, for its holder may come back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn what_ran_out_long_ago_is_cleared_by_the_next_to_begin() {
        Here::in_both(async |here: Arc<Here>| {
            let [long, lately, own] = [fresh("said"), fresh("said"), fresh("said")];
            let (a, b) = (Claimant::new("a"), Claimant::new("b"));
            // Half a day apart, each for a minute.
            for table in [&long, &lately] {
                here.catalog.ask(table, "a", 1, "", 0, MINUTE).await.unwrap();
                assert!(here.catalog.claim(table, &a, &task(&["m1", "m2"]), &[], MINUTE).await.unwrap());
                here.turn(LONG_AGO_MS / 2 + MINUTE).await;
            }
            let of = async || {
                let standing = here.standing().await;
                [&long, &lately, &own].map(|table| (standing.asks.iter().filter(|ask| ask.table == *table).count(), standing.claims.iter().filter(|claim| claim.table == *table).count()))
            };
            assert_eq!(of().await, [(1, 2), (1, 2), (0, 0)]);
            assert!(here.catalog.another().claim(&own, &b, &task(&["m1"]), &[], 10 * LONG_AGO_MS).await.unwrap());
            assert_eq!(of().await, [(0, 0), (1, 2), (0, 1)]);
            here.turn(LONG_AGO_MS / 2).await;
            here.catalog.another().ask(&own, "b", 1, "", 0, MINUTE).await.unwrap();
            assert_eq!(of().await, [(0, 0), (0, 0), (1, 1)]);
        })
        .await;
    }

    /// Everything that is asked and claimed holds where each question goes by
    /// a connection that has asked nothing before, as behind a go-between that
    /// hands connections round between transactions: nothing of it is held by
    /// a connection, and no statement leaves anything in one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn asks_and_claims_hold_when_each_question_goes_by_another_connection() {
        Here::in_both(async |here: Arc<Here>| {
            let (table, a, b) = (fresh("said"), Claimant::new("a"), Claimant::new("b"));
            let next = || here.catalog.another();
            assert_eq!(next().ask(&table, "a", 9, "", 8, MINUTE).await.unwrap(), 8);
            assert!(next().claim(&table, &a, &task(&["m1", "m2"]), &[], MINUTE).await.unwrap());
            assert!(!next().claim(&table, &b, &task(&["m2", "m3"]), &[], MINUTE).await.unwrap());
            assert!(next().claim(&table, &a, &task(&["m1", "m2"]), &[], MINUTE).await.unwrap());
            assert!(next().ask_for_less(&table, 7).await.unwrap());
            assert_eq!(next().ask(&table, "a", 9, "", 8, MINUTE).await.unwrap(), 7);
            assert_eq!(next().let_go(&table, &b, &names(&["m1", "m2"])).await.unwrap(), 0);
            let standing = next().standing().await.unwrap();
            assert_eq!((standing.asks.len(), standing.claims.len()), (1, 2));
            assert_eq!(next().let_go(&table, &a, &names(&["m1", "m2"])).await.unwrap(), 2);
            assert!(next().ask_no_more(&table, "a").await.unwrap());
            assert_eq!(next().standing().await.unwrap(), Standing::default());
            if let Some(database) = &here.database {
                let sent = database.sent.since();
                let of_a_session = |said: &str| ["BEGIN", "SET ", "SELECT SET_CONFIG", "PREPARE", "LISTEN", "LOCK ", "DECLARE", "CREATE TEMP"].iter().any(|word| said.trim_start().to_uppercase().starts_with(word)) || said.to_lowercase().contains("advisory");
                assert!(sent.iter().filter(|said| said.contains("siglake_asks") || said.contains("siglake_claims")).all(|said| !of_a_session(said)), "{sent:#?}");
            }
        })
        .await;
    }

    /// Where the database's user may not make the two tables, whoever asks or
    /// claims is told which statement was refused and what to grant, and it
    /// alone: all else that is asked of the catalog is answered as before,
    /// over the same connection. So it is where they were made by another and
    /// the user has no right to them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_user_who_may_not_is_told_what_to_grant_and_all_else_goes_on() {
        let Some(here) = Here::in_a_database().await else { return };
        let database = here.database.as_ref().unwrap();
        let (schema, password) = (&database.schema, uuid::Uuid::now_v7().simple().to_string());
        // The three tables of any catalog are there, and the user's to use.
        here.catalog.reached().await.unwrap();
        let user = format!("user_{schema}");
        database
            .own
            .batch_execute(&format!(
                "CREATE ROLE {user} LOGIN PASSWORD '{password}'; GRANT USAGE ON SCHEMA {schema} TO {user}; GRANT SELECT ON {schema}.turned TO {user}; \
                 GRANT SELECT, INSERT, UPDATE, DELETE ON {schema}.iceberg_tables, {schema}.iceberg_namespace_properties, {schema}.siglake_keepers TO {user}"
            ))
            .await
            .unwrap();
        let (_, place) = database.url.split_once('@').unwrap();
        let theirs = Catalog::postgres(&format!("postgres://{user}:{password}@{place}"));
        let (table, a) = (fresh("said"), Claimant::new("a"));
        assert!(theirs.swap(&table, None, "a").await.unwrap());
        let connection = async || match &theirs.kept {
            Kept::Postgres { client, .. } => client.read().await.clone().unwrap(),
            Kept::Memory { .. } => unreachable!(),
        };
        let first = connection().await;
        for made in [false, true] {
            if made {
                // By another user.
                assert!(here.catalog.claim(&table, &Claimant::new("b"), &task(&["m9"]), &[], MINUTE).await.unwrap());
            }
            let claim = theirs.claim(&table, &a, &task(&["m1"]), &[], MINUTE).await.unwrap_err();
            let ask = theirs.ask(&table, "a", 1, "", 0, MINUTE).await.unwrap_err();
            for said in [format!("{claim:#}"), format!("{ask:#}")] {
                let (statement, right) = if made { ("DELETE FROM siglake_asks", "GRANT SELECT, INSERT, UPDATE, DELETE") } else { ("CREATE TABLE siglake_asks", "GRANT CREATE ON SCHEMA") };
                assert!(said.contains(statement) && said.contains(right) && said.contains("permission denied"), "{said}");
            }
            assert!(!away(&claim) && !away(&ask));
            // Nothing there is nothing to read, and what is another's is not.
            match (made, theirs.standing().await) {
                (false, read) => assert_eq!(read.unwrap(), Standing::default()),
                (true, read) => assert!(format!("{:#}", read.unwrap_err()).contains("GRANT SELECT")),
            }
            assert_eq!(theirs.current(&table).await.unwrap().as_deref(), Some("a"));
            assert_eq!(theirs.keep(&table, "a", MINUTE).await.unwrap().map(|(holder, _)| holder).as_deref(), Some("a"));
            assert!(theirs.give_up(&table, "a").await.unwrap());
            assert!(theirs.swap(&table, Some("a"), "b").await.unwrap() && theirs.swap(&table, Some("b"), "a").await.unwrap());
            let more = fresh("said");
            assert!(theirs.swap(&more, None, "m").await.unwrap() && theirs.forget(&more).await.unwrap());
            assert!(Arc::ptr_eq(&first, &connection().await));
        }
        // Given what the words say, it asks and claims.
        database.own.batch_execute(&format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {schema}.siglake_asks, {schema}.siglake_claims TO {user}")).await.unwrap();
        assert!(theirs.claim(&table, &a, &task(&["m1"]), &[], MINUTE).await.unwrap());
        assert_eq!(theirs.ask(&table, "a", 1, "", 0, MINUTE).await.unwrap(), 0);
        assert_eq!((theirs.standing().await.unwrap().claims.len(), theirs.let_go(&table, &a, &names(&["m1"])).await.unwrap()), (2, 1));
        // Or, where they are not there, makes them.
        database.own.batch_execute(&format!("DROP TABLE {schema}.siglake_asks, {schema}.siglake_claims; GRANT CREATE ON SCHEMA {schema} TO {user}")).await.unwrap();
        assert!(theirs.standing().await.is_err(), "they were there a moment ago");
        assert!(theirs.claim(&table, &a, &task(&["m1"]), &[], MINUTE).await.unwrap());
        assert_eq!(theirs.standing().await.unwrap().claims.len(), 1);
        database.gone().await;
        database.own.batch_execute(&format!("DROP ROLE {user}")).await.unwrap();
    }

    /// A server that starts, commits, looks whether it keeps the table and
    /// ends, and a compactor that does, ask the database for what they asked
    /// it before there was anything to ask or claim by: these statements, so
    /// many times. Neither makes a table for it.
    #[test]
    fn an_ordinary_start_commit_look_and_end_send_the_catalog_no_more_than_they_did() {
        use crate::batch::{Partition, Shape};
        use crate::commit::{spawn_committer, CommitConfig};
        #[derive(clap::Parser)]
        struct Cli {
            #[command(flatten)]
            args: crate::compact::CompactArgs,
        }
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let Some(here) = runtime.block_on(Here::in_a_database()) else { return };
        let database = here.database.as_ref().unwrap();
        let sent = || {
            let mut kinds: std::collections::BTreeMap<String, usize> = Default::default();
            for said in database.sent.since() {
                let of = ["siglake_keepers", "siglake_compactors", "iceberg_namespace_properties", "iceberg_tables"].into_iter().find(|of| said.contains(of)).unwrap_or("nothing of ours");
                let all = said.contains("siglake_keepers") && said.contains("iceberg_tables");
                *kinds.entry(format!("{} {}", said.split_whitespace().next().unwrap(), if all { "the three" } else { of })).or_default() += 1;
            }
            kinds.into_iter().collect::<Vec<_>>()
        };
        let right = |counts: &[(&str, usize)]| counts.iter().map(|(kind, count)| (kind.to_string(), *count)).collect::<Vec<_>>();
        let dir = std::env::temp_dir().join(format!("siglake-said-{}", uuid::Uuid::now_v7().simple()));
        let (table, metrics) = (fresh("said"), Arc::new(crate::metrics::Metrics::default()));
        let spec: SinkSpec = format!("file://{}", dir.join("t").display()).parse().unwrap();
        let hour = std::time::Duration::from_secs(3600);
        for start in 0..2 {
            let store = Store::open(&spec, "us-west-2").unwrap().unwrap().in_catalog(here.catalog.another(), table.clone());
            let cfg = CommitConfig {
                interval: hour,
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
                merge: None,
                upkeep: Some(crate::upkeep::UpkeepConfig { keep: hour, interval: std::time::Duration::ZERO, orphans_after: None, retention: None, anothers: false }),
                compactor: false,
                writer: Some("server".to_string()),
                log: None,
                one_of_several: false,
                merge_places: None,
                behind: None,
                sends: Default::default(),
            };
            let rows = crate::room::tests::said_by_resources(Shape::Otel, b"a", 10, 10);
            let made = crate::parquet_out::encode(&rows, &crate::parquet_out::writer_properties(&Default::default(), Shape::Otel).unwrap(), 0, Vec::new()).unwrap();
            let file = crate::sink::StoredFile { relative_path: format!("data/{start}.parquet"), size: 4, index: None, index_tail: 0, index_blob: None, summary: None, metadata: made.metadata.clone(), rows: 10, min_ts_ns: 0, max_ts_ns: 0, day: None, tokens: crate::pipeline::BatchTokens::new(Vec::new(), 1, None), kept: None, waits: None };
            let (send, input) = flume::unbounded();
            let committer = spawn_committer(runtime.handle(), cfg, Some(store), input, metrics.clone()).unwrap();
            // It commits, and asks whether it keeps the table, as it ends.
            send.send(file).unwrap();
            drop(send);
            runtime.block_on(committer.join()).unwrap();
            // Three of those that ask where the table is are of the look, before anything of it: whether the catalog
            // names an older version than the server has, by which version the look goes, and whether a later was made.
            // The look goes on beside the commit: where that is made between the last of them and the list of files that
            // is read for it, the list is of a later version, and it is asked once more whether that is named now.
            let sent = sent();
            let beside = sent.iter().any(|(kind, count)| kind == "SELECT iceberg_tables" && *count == 9);
            let each = [("INSERT siglake_keepers", 1), ("SELECT iceberg_tables", 8 + usize::from(beside)), ("SELECT siglake_keepers", 1), ("SELECT the three", 1), ("UPDATE iceberg_tables", 1)];
            // The first makes the catalog's tables, and its own in it.
            let made = [("CREATE the three", 1), ("INSERT iceberg_namespace_properties", 1), ("INSERT iceberg_tables", 1)];
            assert_eq!(sent, right(&if start == 0 { [made.as_slice(), &each].concat() } else { each.to_vec() }), "the server's start {start}");
        }
        assert_eq!(metrics.rows_committed.load(Ordering::Relaxed), 20);
        assert!(runtime.block_on(here.catalog.give_up(&table, "server")).unwrap());
        database.sent.since();
        let args = <Cli as clap::Parser>::parse_from(["x", "--namespace", &table.namespace, "--name", "c1", "--find-secs", "0.2", "--look-secs", "0.05", "--until-idle-secs", "0.3"]).args;
        let report = runtime.block_on(crate::compact::compact_namespaces(here.catalog.another(), &args, Arc::new(Default::default()))).unwrap();
        let (asks, looks) = (report["asks"].as_u64().unwrap() as usize, report["of_tables"][0]["looks"].as_u64().unwrap() as usize);
        let all = [
            ("CREATE siglake_compactors", 1),
            ("DELETE siglake_compactors", asks + 1),
            ("DELETE siglake_keepers", 1),
            // The first is told that there is no such table yet.
            ("INSERT siglake_compactors", asks + 1),
            ("INSERT siglake_keepers", 1),
            ("SELECT iceberg_tables", asks + looks + 3),
            ("SELECT siglake_compactors", asks),
            ("SELECT siglake_keepers", 1),
            ("SELECT the three", 1),
        ];
        assert_eq!(sent(), right(&all), "the compactor, of {asks} asks and {looks} looks");
        assert_eq!(runtime.block_on(database.tables()), ["iceberg_namespace_properties", "iceberg_tables", "siglake_compactors", "siglake_keepers"]);
        runtime.block_on(database.gone());
        std::fs::remove_dir_all(&dir).ok();
    }
}
