//! A reader that asks its peers for the parts of a question
//! ([`crate::asking`]), in deployments of two and of four readers of one
//! table. The readers are in the test's process, and each takes what
//! another asks of it as it takes any request ([`handle`]); the last test
//! has a wire between them.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::{Request, Response, StatusCode};
use serde_json::{json, Value};
use siglake::tokens::Tokens;
use siglake_client::http::{Client, Fault, Handed, Takes};

use super::parts::{peer, places_free, told, SECRET};
use super::tests::{every_thread_of, given_back, lines, metric, sent, served, settled};
use super::{handle, Endpoint, Limits};
use crate::asking::{Asking, Asks, Name};
use crate::forms::PART_ROWS;
use crate::shared::tests::{gave, held_to, of_streams, opened, order_of, planned_of, reader, sorted, time, uncut, Order, GATHERED};
use crate::shared::{Peers, WHO};
use crate::short::tests::{made_as, put_as, put_with, put_without_index, records};
use crate::{Engine, Within};

/// How long a reader of these tests leaves out a peer that gave no part,
/// unless the test says: longer than a test takes.
const LONG: Duration = Duration::from_secs(600);

/// What takes a request for `endpoint` in the test's process, as a
/// connection to the reader would.
fn takes(endpoint: &Arc<Endpoint>) -> Takes {
    let endpoint = endpoint.clone();
    Arc::new(move |request: Request<Full<Bytes>>| -> Pin<Box<dyn Future<Output = Response<Handed>> + Send>> {
        let endpoint = endpoint.clone();
        Box::pin(async move {
            let response = match handle(endpoint, request).await {
                Ok(response) => response,
                Err(never) => match never {},
            };
            response.map(|body| body.map_err(|cut| Box::new(cut) as Fault).boxed_unsync())
        })
    })
}

/// The same with what is asked changed on the way by `changed`: a reader
/// that does not take a part as it was asked. Nothing but a reader of the
/// deployment could change it, so one stands between the two: it is asked,
/// and asks `endpoint`.
fn takes_as(endpoint: &Arc<Endpoint>, changed: impl Fn(&mut Value) + Send + Sync + 'static) -> Takes {
    let (takes, changed) = (takes(endpoint), Arc::new(changed));
    let answers: Takes = Arc::new(move |request: Request<Full<Bytes>>| -> Pin<Box<dyn Future<Output = Response<Handed>> + Send>> {
        let (takes, changed) = (takes.clone(), changed.clone());
        Box::pin(async move {
            let body = request.into_body().collect().await.expect("a body held whole").to_bytes();
            let mut asked: Value = serde_json::from_slice(&body).expect("a question");
            changed(&mut asked);
            crate::door::tests::asked(SECRET.as_bytes(), |request| takes(request), Request::post(WHO), Bytes::from(asked.to_string())).await
        })
    });
    crate::door::tests::a_peer(SECRET.as_bytes(), "one between two readers", siglake::version::version(), answers)
}

/// `endpoint` as a reader that asks reaches it, with what is asked changed
/// on the way by `changed`.
fn reached_as(endpoint: &Arc<Endpoint>, changed: impl Fn(&mut Value) + Send + Sync + 'static) -> Client {
    Client::within(takes_as(endpoint, changed), None)
}

/// Another reader of the table under `dir`.
async fn another(dir: &Path) -> Engine {
    opened(dir, of_streams(4)).await
}

/// The readers of a deployment that are asked for parts: each answers of
/// the one table made under `dir`, and was told that it has peers.
struct Readers {
    dir: PathBuf,
    asked: Vec<Arc<Endpoint>>,
}

impl Readers {
    /// Of a deployment of `of` readers, one of which asks: so one fewer
    /// here. The table is made under a directory of `name`'s.
    async fn of(name: &str, of: usize) -> Readers {
        let dir = std::env::temp_dir().join(format!("siglake-asks-{name}-{of}-{}", std::process::id()));
        let mut asked = vec![peer(reader(&dir).await)];
        for _ in 2..of {
            asked.push(peer(another(&dir).await));
        }
        Readers { dir, asked }
    }

    /// The last of them, and what a reader that asks calls it.
    fn last(&self) -> (&Arc<Endpoint>, String) {
        (self.asked.last().unwrap(), format!("reader {}", self.asked.len()))
    }

    /// Each of them as a reader that asks reaches it, by what it is
    /// called.
    fn clients(&self) -> Vec<(String, Client)> {
        self.asked.iter().enumerate().map(|(nth, reader)| (format!("reader {}", nth + 1), Client::within(takes(reader), None))).collect()
    }

    /// A reader of the same table that asks `clients` for the parts of
    /// every question forecast to read `floor` bytes or more, and leaves a
    /// peer that gave no part out for `left_out`.
    async fn asking(&self, clients: Vec<(String, Client)>, floor: u64, left_out: Duration) -> Arc<Endpoint> {
        let engine = another(&self.dir).await;
        engine.asks_parts(Arc::new(Asks::of(clients, &Peers::of(SECRET.as_bytes()).unwrap(), floor, left_out)));
        peer(engine)
    }

    /// One that asks each of them as it is, for the parts of every
    /// question that can be asked in parts.
    async fn asker(&self) -> Arc<Endpoint> {
        self.asking(self.clients(), 0, LONG).await
    }

    /// The same, but for a count that the dictionaries of fewer indexes
    /// than `indexes` tell.
    async fn asker_counting_from(&self, floor: u64, indexes: usize) -> Arc<Endpoint> {
        let engine = another(&self.dir).await;
        engine.asks_parts(Arc::new(Asks::of(self.clients(), &Peers::of(SECRET.as_bytes()).unwrap(), floor, LONG).counting_from(indexes)));
        peer(engine)
    }

    /// The same, with the last of them reached as `last` says.
    async fn asker_with(&self, last: Client, left_out: Duration) -> Arc<Endpoint> {
        let mut clients = self.clients();
        clients.last_mut().unwrap().1 = last;
        self.asking(clients, 0, left_out).await
    }

    /// A reader of the same table that has no peers.
    async fn alone(&self) -> Arc<Endpoint> {
        Endpoint::new(Arc::new(another(&self.dir).await), None, true, Limits::default())
    }

    /// The questions each of them has taken, parts of questions among
    /// them, once none is under way there: a reader counts a part when the
    /// task that answers it lets go of it, which may be a moment after the
    /// reader that asked has its answer.
    async fn taken(&self) -> Vec<u64> {
        for reader in &self.asked {
            settled(reader).await;
        }
        self.asked.iter().map(|reader| metric(reader, "siglake_query_questions")).collect()
    }

    /// None of them counts a question as failed, once none is under way
    /// there: a part that the reader which asked let go of is none.
    async fn none_failed(&self) {
        for (nth, reader) in self.asked.iter().enumerate() {
            settled(reader).await;
            assert_eq!(metric(reader, "siglake_query_questions_failed"), 0, "reader {}", nth + 1);
        }
    }

    /// No question is under way at any of them, and none of what they were
    /// asked failed or was refused.
    async fn all_answered(&self) {
        for (nth, reader) in self.asked.iter().enumerate() {
            settled(reader).await;
            let counted = (metric(reader, "siglake_query_questions_under_way"), metric(reader, "siglake_query_questions_failed"), metric(reader, "siglake_query_questions_refused"));
            assert_eq!(counted, (0, 0, 0), "reader {}", nth + 1);
        }
    }

    fn gone(self) {
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

/// What `reader` answers to `sql`, sent whole: its rows, each as text, in
/// the order given, and what it says of answering.
async fn answered(reader: &Arc<Endpoint>, sql: &str) -> (Vec<String>, Value) {
    let (status, reply) = sent(reader, Request::post("/api/v1/sql"), &json!({"query": sql}).to_string()).await;
    assert_eq!(status, StatusCode::OK, "{sql}: {reply}");
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply["truncated"], false, "{sql}");
    (reply["rows"].as_array().unwrap().iter().map(Value::to_string).collect(), reply["stats"].clone())
}

/// The same, sent as its rows are read: the rows that came, and the last
/// line, which says of an answer how many rows it has and of a failure
/// what went wrong.
async fn streamed(reader: &Arc<Endpoint>, sql: &str) -> (Vec<String>, Value) {
    let (status, said) = lines(reader, &json!({"query": sql}).to_string()).await;
    assert_eq!(status, StatusCode::OK, "{sql}: {said:?}");
    let rows = said.iter().filter_map(|line| line.get("rows")).flat_map(|rows| rows.as_array().unwrap().iter().map(Value::to_string)).collect();
    (rows, said.last().unwrap().clone())
}

/// The rows as they are held to another reader's: in their order where the
/// question says one, and in any otherwise.
fn held(sql: &str, rows: Vec<String>) -> Vec<String> {
    if sql.contains("order by") {
        rows
    } else {
        sorted(rows)
    }
}

/// How a question was asked in parts, as what is said of answering it
/// says: of how many, where its plan was cut, how many of the parts its
/// reader ran in a peer's place, and how many of its peers' parts are in
/// the sums of what answering it took: every part that a peer answered.
fn parts(of: usize, cut: &str, run_here: usize) -> Value {
    json!({"of": of, "cut": cut, "run_here": run_here, "summed": of - 1 - run_here})
}

/// The same without the last. A sort that keeps more rows than a batch
/// has is done when it has its rows, which may be before it has asked a
/// part for its last: how many of the parts had said what they took by
/// then is as the rows fell.
fn without_summed(mut parts: Value) -> Value {
    parts.as_object_mut().expect("how a question was asked in parts").remove("summed");
    parts
}

/// Why a reader that has peers answered a question alone, as what is said
/// of answering it says.
fn left(stats: &Value) -> Option<&str> {
    assert!(stats.get("parts").is_none(), "{stats}");
    stats.get("one_reader").map(|why| why.as_str().expect("a word"))
}

/// How many indexes a question had to ask, where its reader told that before
/// it asked them, as what is said of answering it says.
fn to_ask(stats: &Value) -> Option<u64> {
    stats.get("indexes_to_ask").map(|many| many.as_u64().expect("a number"))
}

/// A question whose plan is cut at an aggregate's first step, and one cut
/// at a sort that keeps a few rows by what is not the table's time: the
/// two that the tests of the rules ask.
const STATES: &str = GATHERED[1].1;
const SORTED: &str = GATHERED[2].1;

/// The questions of these tests that a reader asks in parts, each with
/// where its plan is cut: the cuts of [`crate::shared`] but the cut at
/// rows, which is left to one reader wherever it is met.
fn asked_in_parts() -> Vec<(&'static str, String)> {
    let between = format!("timestamp_ns >= {} and timestamp_ns < {}", time(250), time(1_650));
    vec![
        ("states", STATES.to_string()),
        ("states", format!("select service_name, severity_text, count(*) as n, min(timestamp_ns) as first from logs where {between} group by service_name, severity_text")),
        ("states", "select count(distinct trace_id) as traces, count(*) as n from logs where log_attributes['model'] = 'm1'".to_string()),
        ("states", "select service_name, approx_distinct(trace_id) as traces, approx_percentile_cont(severity_number, 0.5) as middle, count(*) as n from logs group by service_name".to_string()),
        // The table's rows set against rows given in the question: nothing is told of it before its plan is made.
        ("states", "select v.label, count(*) as n from logs join (values ('svc-0', 'zero'), ('svc-2', 'two')) as v(service, label) on logs.service_name = v.service group by v.label order by v.label".to_string()),
        ("sorted", "select l.body from logs as l join (values ('svc-0'), ('svc-2')) as v(service) on l.service_name = v.service order by l.body desc limit 10".to_string()),
        ("sorted", SORTED.to_string()),
        ("sorted", "select body, length(body) as letters from logs order by letters desc, body limit 10".to_string()),
        // Of few files, the first and the last of them in part: of four parts one reads a single row group that the time cuts.
        // And so of each row with each of given ones, where the plans of the parts have the columns in two orders.
        ("sorted", format!("select body, service_name from logs where timestamp_ns >= {} and timestamp_ns < {} order by body limit 7", time(900), time(1_950))),
        ("sorted", format!("select l.body, v.n, l.service_name from logs as l cross join (values (2), (1)) as v(n) where timestamp_ns >= {} and timestamp_ns < {} order by l.body, v.n desc limit 7", time(900), time(1_950))),
        ("counts", GATHERED[3].1.to_string()),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_asked_in_parts_is_answered_as_by_one_reader_at_each_cut() {
    for of in [2, 4] {
        let readers = Readers::of("cuts", of).await;
        let (asker, alone) = (readers.asker().await, readers.alone().await);
        let questions = asked_in_parts();
        for (nth, (cut, sql)) in questions.iter().enumerate() {
            let (whole, of_one) = answered(&alone, sql).await;
            assert!(!whole.is_empty() && of_one.get("parts").is_none(), "{sql}: {of_one}");
            // Sent whole, and as its rows are read.
            let (rows, stats) = answered(&asker, sql).await;
            assert_eq!(held(sql, rows), held(sql, whole.clone()), "{of} readers: {sql}");
            assert_eq!((&stats["parts"], stats.get("asked_again_alone")), (&parts(of, cut, 0), None), "{of} readers: {sql}");
            let (rows, last) = streamed(&asker, sql).await;
            assert_eq!(held(sql, rows), held(sql, whole.clone()), "{of} readers: {sql}");
            assert_eq!((&last["stats"]["parts"], last["row_count"].as_u64()), (&parts(of, cut, 0), Some(whole.len() as u64)), "{of} readers: {sql}");
            // Each of the others was asked for a part of each, and no more.
            assert_eq!(readers.taken().await, vec![2 * (nth as u64 + 1); of - 1], "{of} readers: {sql}");
            // What is said of its plan is the sum of its parts', which is what one reader's plan
            // leaves to read: of the question and of its table alike.
            let planned = |stats: &Value| ["files", "row_groups", "rows", "bytes"].map(|key| stats["planned"][key].as_u64().unwrap());
            assert_eq!(planned(&stats), planned(&of_one), "{of} readers: {sql}");
            let of_its_table = |key: &str| stats[key].as_u64().unwrap_or(0);
            assert_eq!([of_its_table("files_to_read"), of_its_table("row_groups_to_read"), of_its_table("rows_to_read"), of_its_table("bytes_to_read")], planned(&stats), "{of} readers: {sql}: {stats}");
            // And so of what was read of the store, by readers that had read nothing before: no
            // less in all the parts than one reader reads.
            if nth == 0 {
                let read = |stats: &Value| stats["read_bytes"].as_u64().unwrap();
                assert!(read(&of_one) > 0 && read(&stats) >= read(&of_one), "{of} readers: {} bytes read in parts and {} by one reader", read(&stats), read(&of_one));
            }
        }
        readers.all_answered().await;
        settled(&asker).await;
        assert_eq!((metric(&asker, "siglake_query_questions"), metric(&asker, "siglake_query_questions_failed")), (2 * questions.len() as u64, 0));
        // Counted by the reader that asked: each question asked in parts, twice, and its parts asked
        // of the others, none of which it ran itself and none of which was lost. And by each of the
        // others: the parts among its questions, none refused.
        let asked = 2 * questions.len() as u64;
        assert_eq!(asker.engine.parts_asked(), [asked, asked * (of as u64 - 1), 0, 0], "{of} readers");
        assert_eq!((measured(&asker, "siglake_query_questions_in_parts").await, measured(&asker, "siglake_query_parts_asked").await), (asked, asked * (of as u64 - 1)), "{of} readers");
        assert_eq!((measured(&asker, "siglake_query_parts_run_here").await, measured(&asker, "siglake_query_parts_lost").await), (0, 0), "{of} readers");
        for reader in &readers.asked {
            assert_eq!((metric(reader, "siglake_query_parts_for_peers"), metric(reader, "siglake_query_parts_refused")), (asked, 0), "{of} readers");
        }
        assert_eq!((metric(&asker, "siglake_query_parts_for_peers"), metric(&alone, "siglake_query_parts_for_peers")), (0, 0), "{of} readers");
        readers.gone();
    }
}

/// Questions that keep a few rows by what is not the table's time and give
/// columns names of their own, or ask something of the few: over a time
/// that begins and ends inside files and reaches into few of them.
fn named_by_the_question() -> Vec<String> {
    let few = format!("timestamp_ns >= {} and timestamp_ns < {}", time(900), time(1_950));
    vec![
        format!("select body as message, service_name as service from logs where {few} order by message limit 7"),
        format!("select service_name as body, body as service_name from logs where {few} order by service_name limit 7"),
        format!("with few as (select service_name as service, body as message from logs where {few}) select message, service from few order by service desc, message limit 7"),
        format!("select service_name, count(*) as n from (select body, service_name from logs where {few} order by body limit 30) as few group by service_name order by service_name"),
    ]
}

/// The parts of such a question have its columns by one name where they are
/// cut, the table's, whatever each has to read, and so fit: it is asked in
/// parts, answered as one reader answers it, and no reader is left out.
#[tokio::test(flavor = "multi_thread")]
async fn a_question_that_names_its_columns_is_asked_in_parts() {
    for of in [2, 3, 4] {
        let readers = Readers::of("as", of).await;
        let (asker, alone) = (readers.asker().await, readers.alone().await);
        for sql in named_by_the_question() {
            let (rows, stats) = answered(&asker, &sql).await;
            assert_eq!((rows, stats.get("parts")), (answered(&alone, &sql).await.0, Some(&parts(of, "sorted", 0))), "{of} readers: {sql}");
            assert_eq!(measured(&asker, "siglake_query_peers_at_hand").await, of as u64 - 1, "{of} readers: {sql}");
        }
        assert!(asker.engine.parts_not_given().iter().all(|(_, parts)| *parts == 0), "{of} readers: {:?}", asker.engine.parts_not_given());
        readers.gone();
    }
}

/// The values a question names go with its parts: every reader puts them
/// where the question names them, and plans the question it would be with
/// them written out.
#[tokio::test(flavor = "multi_thread")]
async fn a_question_with_values_beside_it_is_asked_in_parts_as_with_them_written_out() {
    let (from, to) = (time(250), time(1_650));
    let questions = [
        ("states",
         "select service_name, severity_text, count(*) as n, min(timestamp_ns) as first from logs where timestamp_ns >= $1 and timestamp_ns < $2 group by service_name, severity_text".to_string(),
         json!([from, to]),
         format!("select service_name, severity_text, count(*) as n, min(timestamp_ns) as first from logs where timestamp_ns >= {from} and timestamp_ns < {to} group by service_name, severity_text")),
        ("states",
         "select $1 as said, count(distinct trace_id) as traces, sum($4 * severity_number) as less, sum($5 * severity_number) as part, count(*) as n from logs where log_attributes[$2] = $3 or body = $1 or body = $6 group by $1 || ''".to_string(),
         json!(["it's -- a '; $2", "model", "m1", -2, 0.5, null]),
         "select 'it''s -- a ''; $2' as said, count(distinct trace_id) as traces, sum(-2 * severity_number) as less, sum(0.5 * severity_number) as part, count(*) as n from logs where log_attributes['model'] = 'm1' or body = 'it''s -- a ''; $2' or body = null group by 'it''s -- a ''; $2' || ''".to_string()),
        ("sorted",
         "select body, length(body) as letters from logs order by letters desc, body limit $1".to_string(),
         json!([10]),
         "select body, length(body) as letters from logs order by letters desc, body limit 10".to_string()),
    ];
    for of in [2, 4] {
        let readers = Readers::of("values", of).await;
        let (asker, alone) = (readers.asker().await, readers.alone().await);
        for (cut, sql, values, written) in &questions {
            let (whole, _) = answered(&alone, written).await;
            assert!(!whole.is_empty(), "{written}");
            let (status, reply) = sent(&asker, Request::post("/api/v1/sql"), &json!({"query": sql, "values": values}).to_string()).await;
            assert_eq!(status, StatusCode::OK, "{sql}: {reply}");
            let reply: Value = serde_json::from_str(&reply).unwrap();
            let rows = reply["rows"].as_array().unwrap().iter().map(Value::to_string).collect();
            assert_eq!(held(sql, rows), held(sql, whole), "{of} readers: {sql}");
            assert_eq!(reply["stats"]["parts"], parts(of, cut, 0), "{of} readers: {sql}: {}", reply["stats"]);
        }
        readers.none_failed().await;
        readers.gone();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_that_gains_nothing_by_parts_is_asked_of_nobody() {
    for of in [2, 4] {
        let readers = Readers::of("alone", of).await;
        let (asker, alone) = (readers.asker().await, readers.alone().await);
        // Told from the question before anybody is asked: no table of the reader's, rows with nothing
        // to stop at, a few rows by the table's time, a window over the rows; and one row of the whole
        // table, which the list of its files answers.
        let before_asking = [
            "select 1 as one",
            "select count(*) as n from generate_series(1, 10)",
            "select timestamp_ns, severity_text from logs",
            "select body from logs where service_name = 'svc-1' order by timestamp desc",
            "select body, timestamp_ns from logs where service_name = 'svc-1' order by timestamp_ns desc limit 10",
            "select body, row_number() over (order by timestamp_ns) as nth from logs where service_name = 'svc-2'",
            "select count(*) as n from logs",
            "select count(*) as n, min(timestamp_ns) as oldest, max(timestamp_ns) as newest from logs",
            // An aggregate whose groups are lists as long as their rows are: two distinct counts, and one beside a
            // mean; a middle value; and the values themselves.
            "select service_name, count(distinct body) as bodies, count(distinct trace_id) as traces from logs group by service_name",
            "select count(distinct trace_id) as traces, avg(severity_number) as mean from logs where log_attributes['model'] = 'm1'",
            "select service_name, median(timestamp_ns) as middle from logs group by service_name",
            "select service_name, array_length(array_agg(body)) as bodies from logs group by service_name",
        ];
        for sql in before_asking {
            let ((rows, stats), (whole, _)) = (answered(&asker, sql).await, answered(&alone, sql).await);
            let why = if sql.starts_with("select count(*)") && sql.ends_with("from logs") { "list" } else { "kind" };
            assert_eq!((held(sql, rows), left(&stats)), (held(sql, whole), Some(why)), "{of} readers: {sql}");
        }
        assert_eq!(readers.taken().await, vec![0; of - 1], "{of} readers");
        // Told by the plan of the reader's own part, while the others are being asked already: a plan
        // with no place to cut; and, where the question tells nothing because the table's rows are set
        // against rows it gives, a cut at a sort that keeps every row, or a few by the table's time.
        // The asking is let go of.
        let against = "select l.body from logs as l join (values ('svc-0', 'zero'), ('svc-2', 'two')) as v(service, label) on l.service_name = v.service";
        let by_the_cut = [
            (against.to_string(), "pairs handed on: no place to cut"),
            (format!("{against} order by v.label, l.body"), "sorted, and every row crosses"),
            (format!("{against} order by l.timestamp_ns desc limit 10"), "a few rows by the table's time"),
        ];
        for (sql, _) in uncut().into_iter().chain(by_the_cut) {
            let ((rows, stats), (whole, _)) = (answered(&asker, &sql).await, answered(&alone, &sql).await);
            assert_eq!((rows.len(), left(&stats)), (whole.len(), Some("kind")), "{of} readers: {sql}");
            // Whichever rows come first are whichever reader's.
            if !sql.contains("limit") {
                assert_eq!(held(&sql, rows), held(&sql, whole), "{of} readers: {sql}");
            }
        }
        // What was asked of the others meanwhile was let go of, wherever each had come to with its part:
        // that is no question any of them failed.
        readers.none_failed().await;
        // None of that leaves a peer out: the next question that gains by parts is asked of them all.
        let (rows, stats) = answered(&asker, STATES).await;
        assert_eq!((sorted(rows), &stats["parts"]), (sorted(answered(&alone, STATES).await.0), &parts(of, "states", 0)), "{of} readers");

        // The floor. What a question is forecast to read is the bytes of the files its times do not
        // leave out: of the whole table for one that names no time, and of the last file alone for one
        // of its last rows. A reader whose floor is the table asks the first in parts and not the
        // second; one whose floor is a byte more asks neither.
        let table = asker.engine.tables()[0].1.forecast(&[], false).await.unwrap().bytes;
        let late = format!("select service_name, count(distinct trace_id) as traces from logs where timestamp_ns >= {} group by service_name", time(2_000));
        let whole_of = |sql: &str| {
            let (alone, sql) = (alone.clone(), sql.to_string());
            async move { sorted(answered(&alone, &sql).await.0) }
        };
        let at_the_table = readers.asking(readers.clients(), table, LONG).await;
        let (rows, stats) = answered(&at_the_table, STATES).await;
        assert_eq!((sorted(rows), &stats["parts"]), (whole_of(STATES).await, &parts(of, "states", 0)), "{of} readers");
        let (rows, stats) = answered(&at_the_table, &late).await;
        assert_eq!((sorted(rows), left(&stats)), (whole_of(&late).await, Some("reads_little")), "{of} readers");
        // The same of one that says so of the table's time as it is told, and not of its nanoseconds.
        let late_told = format!("select service_name, count(distinct trace_id) as traces from logs where timestamp >= {} group by service_name", crate::shared::tests::at(2_000));
        let (rows, stats) = answered(&at_the_table, &late_told).await;
        assert_eq!((sorted(rows), stats.get("parts")), (whole_of(&late_told).await, None), "{of} readers");
        assert_eq!(whole_of(&late_told).await, whole_of(&late).await);
        // And of one whose nanosecond is in the midst of a microsecond, which no comparison of the table's
        // time says exactly: the microseconds its rows are in leave out the same files.
        let late_within = format!("select service_name, count(distinct trace_id) as traces from logs where timestamp_ns > {} group by service_name", time(2_000) - 500);
        let (rows, stats) = answered(&at_the_table, &late_within).await;
        assert_eq!((sorted(rows), stats.get("parts")), (whole_of(&late).await, None), "{of} readers");
        let above_it = readers.asking(readers.clients(), table + 1, LONG).await;
        let asked_until_here = readers.taken().await;
        let (rows, stats) = answered(&above_it, STATES).await;
        assert_eq!((sorted(rows), stats.get("parts")), (whole_of(STATES).await, None), "{of} readers");
        assert_eq!(readers.taken().await, asked_until_here, "{of} readers");
        readers.gone();
    }
}

/// Questions of the table's five files by what answers them, each with how
/// many indexes a reader tells beforehand that it has to ask, where their
/// dictionaries alone answer it: files of the rows 0 to 499, 500 to 799, 800
/// to 1,499, 1,500 to 1,899 and 1,900 to 2,299, a second apart, whose minutes
/// begin with row 40 and each sixtieth after it.
fn told_beforehand() -> Vec<(&'static str, String, Option<u64>)> {
    let counted = |of: &str| format!("select count(*) as n from logs where {of}");
    let between = |from: usize, to: usize| format!("timestamp_ns >= {} and timestamp_ns < {}", time(from), time(to));
    vec![
        ("a word", counted("word_terms(body, 'answered')"), Some(5)),
        ("a word of one row", counted("word_terms(body, '000042')"), Some(5)),
        ("a word of no row", counted("word_terms(body, 'refused')"), Some(5)),
        ("the rows without a word", counted("not word_terms(body, '000042')"), Some(5)),
        ("a value of a column", counted("service_name = 'svc-1'"), Some(5)),
        ("the rows with another value", counted("service_name <> 'svc-1'"), Some(5)),
        ("a word, and more made of the count", format!("{} having count(*) > 1 order by n limit 1", counted("word_terms(body, 'answered')").replace("count(*)", "count(*) + 1")), Some(5)),
        ("a word, of rows a question within gives", "select count(1) as n from (select body, trace_id from logs where word_terms(body, 'answered')) as l".to_string(), Some(5)),
        ("a word in files the time takes whole", counted(&format!("word_terms(body, 'answered') and timestamp_ns >= {}", time(1_500))), Some(2)),
        ("minutes, whole at both ends", counted(&between(1_000, 2_200)), Some(2)),
        ("minutes up to the table's end", counted(&format!("timestamp_ns >= {}", time(1_000))), Some(1)),
        ("a time that cuts no file", counted(&between(800, 1_900)), Some(0)),
        ("a time with no file", counted(&format!("timestamp_ns >= {}", time(9_000))), Some(0)),
        // Lists of rows are read of the indexes, or rows of the files.
        ("a word in a file the time cuts", counted(&format!("word_terms(body, 'answered') and timestamp_ns >= {}", time(1_000))), None),
        ("two words", counted("word_terms(body, 'call answered')"), None),
        ("one of two values", counted("service_name in ('svc-0', 'svc-1')"), None),
        ("a word and a value", counted("word_terms(body, 'answered') and service_name = 'svc-1'"), None),
        ("words that follow one another", counted("word_phrase(body, 'call 000042')"), None),
        ("a value of an attribute", counted("log_attributes['model'] = 'm1'"), None),
        ("an attribute's value of few rows", counted("log_attributes['host.name'] = 'nowhere'"), None),
        ("a time that ends within a minute", counted(&between(1_010, 2_200)), None),
        ("a nanosecond within a microsecond", counted(&format!("timestamp_ns > {}", time(1_000) - 500)), None),
        ("a stretch of a column's values", counted("service_name >= 'svc-1' and service_name < 'svc-2'"), None),
        ("what no index answers", counted("length(body) > 20"), None),
        ("a word, and what no index answers", counted("word_terms(body, 'answered') and length(body) > 20"), None),
        // Something is done for each row found, or for each group of them.
        ("a column's rows that hold a value", "select count(trace_id) as n from logs where word_terms(body, 'answered')".to_string(), None),
        ("a sum over the rows", "select sum(severity_number) as n from logs where word_terms(body, 'answered')".to_string(), None),
        ("a count of each group", "select service_name, count(*) as n from logs where word_terms(body, 'answered') group by service_name".to_string(), None),
        ("a count of each group, of no column", "select random() < 2 as each, count(*) as n from logs where word_terms(body, 'answered') group by each".to_string(), None),
        ("a sum of no column", "select sum(2) as n from logs where word_terms(body, 'answered')".to_string(), None),
        ("the most of one value", "select max(2) as n from logs where word_terms(body, 'answered')".to_string(), None),
        ("a count, and a sum of no column", "select count(*) as n, sum(2) as twice from logs where word_terms(body, 'answered')".to_string(), None),
        ("a count of what is made for each row", "select count(made) as n from (select random() < 2 as made from logs where word_terms(body, 'answered')) as l".to_string(), None),
        ("the most of what is made for each row", "select max(made) as n from (select random() < 2 as made from logs where word_terms(body, 'answered')) as l".to_string(), None),
        ("rows chosen by chance", counted("word_terms(body, 'answered') and random() < 2"), None),
        ("rows set against rows given", "select count(*) as n from logs cross join (values (1), (2)) as v(one) where word_terms(body, 'answered')".to_string(), None),
    ]
}

/// What a reader tells beforehand of the indexes a count has to ask is what
/// its scan then does: so many files are asked, each for a count, and no
/// list of an index's rows is read, and no row. Where it tells nothing, one
/// of the two is, or something is done with each row.
#[tokio::test(flavor = "multi_thread")]
async fn how_many_indexes_a_count_asks_is_told_before_they_are_asked() {
    let readers = Readers::of("told", 2).await;
    let mut wrong = Vec::new();
    for (what, sql, told) in told_beforehand() {
        // Each asked of readers that have read nothing: what is kept is not read again.
        let (asker, alone) = (readers.asker_counting_from(0, usize::MAX).await, readers.alone().await);
        let ((rows, stats), (whole, did)) = (answered(&asker, &sql).await, answered(&alone, &sql).await);
        assert_eq!(held(&sql, rows), held(&sql, whole), "{what}: {sql}");
        // A count that is 0 is left out of what is said.
        let count = |key: &str| did.get(key).and_then(Value::as_u64).unwrap_or(0);
        let (asked, lists, read) = (count("files_asked") + count("files_by_minute"), count("postings_blocks"), count("rows_to_read") + count("rows_read_for_times"));
        let says = ["one_reader", "indexes_to_ask", "parts", "gets", "bytes"].map(|key| &stats[key]);
        let of_one = json!(if told == Some(0) { "list" } else { "few_indexes" });
        let as_told = match told {
            // The question is the asked reader's own, which does what one that has no peers does for it.
            Some(told) => (asked, lists, read) == (told, 0, 0) && says == [&of_one, &json!(told), &Value::Null, &did["gets"], &did["bytes"]],
            // Every other question is asked in parts, however few indexes it asks.
            None => says[..2] == [&Value::Null, &Value::Null] && says[2]["of"] == 2,
        };
        if !as_told {
            wrong.push(format!("{what}, told {told:?}: {asked} indexes asked, {lists} blocks of lists and {read} rows read; {says:?}"));
        }
        // Nothing is said of either of a reader that has no peers.
        assert_eq!((left(&did), to_ask(&did)), (None, None), "{what}: {did}");
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    // Whole minutes are counted by the dictionaries where the reader asks them for minutes, and else by the
    // times of the files' rows.
    let of_times = opened(&readers.dir, crate::Options { minute_ranges: false, ..of_streams(4) }).await;
    of_times.asks_parts(Arc::new(Asks::of(readers.clients(), &Peers::of(SECRET.as_bytes()).unwrap(), 0, LONG).counting_from(usize::MAX)));
    let (_, minutes, _) = told_beforehand().into_iter().find(|(what, ..)| *what == "minutes, whole at both ends").unwrap();
    let (_, stats) = answered(&peer(of_times), &minutes).await;
    assert_eq!((stats.get("one_reader"), stats.get("indexes_to_ask"), &stats["parts"]["of"]), (None, None, &json!(2)), "{stats}");
    // A table whose indexes hold the values of attributes, and do not say where words stand, so that they hold
    // none of one letter or two, nor the minutes its rows are in. An attribute's value that few rows hold is among
    // a file's keys and not in its dictionary; a short word beside another is looked for in the rows that hold the
    // other; and which rows are in some minutes is told by their times.
    let of_this = siglake::iceberg::TableOptions { fields: true, attributes: siglake::index::Attributes::All, ..Default::default() };
    let (location, store, mut table) = made_as(&readers.dir, "unplaced", of_this).await;
    put_with(&store, &mut table, "a", &records(0, 300, "prompt"), siglake::batch::Shape::Otel, true, &siglake::parquet_out::ParquetOptions::default(), "time-buckets,group-counts,seg3,fields,attributes").await;
    let minutes = format!("timestamp_ns >= {}", time(100));
    let of_values = vec![("word_terms(body, 'answered')", Some(1)), ("word_terms(body, 'answered no')", None), ("service_name = 'svc-1'", Some(1)), ("log_attributes['model'] = 'm1'", None), (minutes.as_str(), None)];
    // And one whose indexes have the minutes, with a file that the table names no index of: its rows' times are read.
    let of_this = siglake::iceberg::TableOptions { positions: true, fields: true, minutes: true, ..Default::default() };
    let (without, store, mut table) = made_as(&readers.dir, "unindexed", of_this).await;
    put_without_index(&store, &mut table, "a", &records(0, 300, "prompt"), &siglake::parquet_out::ParquetOptions::default()).await;
    for (location, asked) in [(location, of_values), (without, vec![(minutes.as_str(), None)])] {
        let of_it = || Engine::with_catalog(&[("logs".to_string(), location.clone())], &of_streams(4), None).unwrap();
        let asks = Asks::of(vec![("reader 1".to_string(), Client::within(takes(&peer(of_it())), None))], &Peers::of(SECRET.as_bytes()).unwrap(), 0, LONG).counting_from(usize::MAX);
        let engine = of_it();
        engine.asks_parts(Arc::new(asks));
        let asker = peer(engine);
        for (of, told) in asked {
            let (_, stats) = answered(&asker, &format!("select count(*) as n from logs where {of}")).await;
            assert_eq!((to_ask(&stats), stats.get("parts").is_some()), (told, told.is_none()), "{location}: {of}: {stats}");
        }
    }
    readers.gone();
}

/// A count of a grouping's rows is none of these counts, where the indexes
/// count the grouping as well: what it asks of them is the grouping's work,
/// which is not told beforehand, and of its groups there is no list. It is
/// the asked reader's own by its kind, whatever the number.
#[tokio::test(flavor = "multi_thread")]
async fn a_count_of_a_groupings_rows_says_nothing_of_the_indexes_it_asks() {
    let readers = Readers::of("groupings", 2).await;
    for grouping in [
        "select distinct service_name from logs".to_string(),
        "select service_name from logs where word_terms(body, 'answered') group by service_name".to_string(),
        "select service_name, severity_text, count(*) as many from logs where word_terms(body, 'call answered') group by service_name, severity_text".to_string(),
        "select date_trunc('hour', timestamp) as hour from logs where word_terms(body, 'answered') group by hour".to_string(),
        format!("select date_trunc('minute', timestamp) as minute from logs where timestamp_ns >= {} group by minute", time(1_010)),
    ] {
        let sql = format!("select count(*) as n from ({grouping}) as groups");
        let (whole, did) = answered(&readers.alone().await, &sql).await;
        let count = |key: &str| did.get(key).and_then(Value::as_u64).unwrap_or(0);
        assert!(count("files_asked") + count("files_by_minute") > 0, "{sql}: {did}");
        for number in [usize::MAX, 0] {
            let (rows, stats) = answered(&readers.asker_counting_from(0, number).await, &sql).await;
            assert_eq!((&rows, left(&stats), to_ask(&stats)), (&whole, Some("kind"), None), "from {number}: {sql}");
        }
    }
    readers.gone();
}

/// A count that dictionaries alone tell is asked of the peers from as many
/// indexes as the reader was told, and of nobody below that; told 0, however
/// few it asks. Every other question is asked as it was, whatever that number
/// is, and a question that reads less than the reader's floor is told by that
/// first. Each answer is one reader's.
#[tokio::test(flavor = "multi_thread")]
async fn a_count_that_dictionaries_tell_is_asked_in_parts_from_so_many_indexes() {
    for of in [2, 4] {
        let readers = Readers::of("counted", of).await;
        let alone = readers.alone().await;
        let counts: Vec<(&str, String, u64)> = told_beforehand().into_iter().filter_map(|(what, sql, told)| Some((what, sql, told?))).collect();
        // The number and one more. A count that asks no index is answered by the list, whatever the number.
        for (what, sql, indexes) in &counts {
            let whole = answered(&alone, sql).await.0;
            let from = *indexes as usize;
            let until_here = readers.taken().await;
            let (rows, stats) = answered(&readers.asker_counting_from(0, from + 1).await, sql).await;
            assert_eq!((&rows, left(&stats), to_ask(&stats)), (&whole, Some(if from == 0 { "list" } else { "few_indexes" }), Some(*indexes)), "{of} readers: {what}");
            assert_eq!(readers.taken().await, until_here, "{of} readers: {what}: nobody is asked for a part");
            // As many as the number, and any number where every count is asked in parts.
            for number in [from, 0] {
                let (rows, stats) = answered(&readers.asker_counting_from(0, number).await, sql).await;
                assert_eq!((&rows, &stats["parts"], &stats["indexes_to_ask"], stats.get("one_reader")), (&whole, &parts(of, "states", 0), &json!(indexes), None), "{of} readers, from {number}: {what}");
            }
        }
        // No number keeps another question from the peers, whatever it is cut at.
        let asker = readers.asker_counting_from(0, usize::MAX).await;
        for (cut, sql) in asked_in_parts() {
            let ((rows, stats), (whole, _)) = (answered(&asker, &sql).await, answered(&alone, &sql).await);
            assert_eq!((held(&sql, rows), &stats["parts"]), (held(&sql, whole), &parts(of, cut, 0)), "{of} readers: {sql}");
            assert_eq!((stats.get("one_reader"), stats.get("indexes_to_ask")), (None, None), "{of} readers: {sql}");
        }
        // The floor is looked at first, and says so: with what was told of the indexes beside it.
        let table = asker.engine.tables()[0].1.forecast(&[], false).await.unwrap().bytes;
        let above_it = readers.asker_counting_from(table + 1, 1).await;
        for (what, sql, indexes) in &counts {
            let (_, stats) = answered(&above_it, sql).await;
            assert_eq!((left(&stats), to_ask(&stats)), (Some("reads_little"), Some(*indexes)), "{of} readers: {what}");
        }
        readers.none_failed().await;
        readers.gone();
    }
}

/// A count by the values of one column or by stretches of minutes, of a time
/// and nothing else, is weighed by the part of each file that lies in its
/// time: it is the asked reader's own where that comes to less than the
/// reader's floor, and is asked in parts from there on. One of a word, one
/// by two columns and one of the whole table are weighed by every file there
/// is. Each answer is one reader's.
#[tokio::test(flavor = "multi_thread")]
async fn a_count_by_one_column_is_weighed_by_the_part_of_each_file_its_time_takes() {
    for of in [2, 4] {
        let readers = Readers::of("weighed", of).await;
        let alone = readers.alone().await;
        // The rows of a second each, from 210 s into the 699 of one file to 150 into the 399 of the next.
        let between = format!("timestamp_ns >= {} and timestamp_ns < {}", time(1_010), time(1_650));
        let size = |name: &str| std::fs::metadata(readers.dir.join(format!("logs/data/{name}.parquet"))).unwrap().len() as u128;
        let second = 1_000_000_000;
        let taken = (size("e") * (489 * second + 1) / (699 * second + 1) + size("b") * (150 * second) / (399 * second + 1)) as u64;
        let table: u64 = ["a", "b", "c", "d", "e"].into_iter().map(|name| size(name) as u64).sum();
        assert!(taken > 0 && taken + 1 < table);
        let (at_it, above_it) = (readers.asker_counting_from(taken, 0).await, readers.asker_counting_from(taken + 1, 0).await);
        let (at_the_table, above_the_table) = (readers.asker_counting_from(table, 0).await, readers.asker_counting_from(table + 1, 0).await);
        let by = |what: &str, chosen: &str| format!("select {what}, count(*) as n from logs{chosen} group by 1");
        for sql in [
            by("service_name", &format!(" where {between}")),
            by("date_trunc('minute', timestamp) as minute", &format!(" where {between}")),
            by("date_trunc('hour', timestamp) as hour", &format!(" where {between}")),
            format!("select distinct service_name from logs where {between}"),
            format!("{} having count(*) > 1 order by n desc, service_name limit 2", by("service_name", &format!(" where {between}"))),
        ] {
            let whole = answered(&alone, &sql).await.0;
            assert!(!whole.is_empty(), "{sql}");
            let (rows, stats) = answered(&at_it, &sql).await;
            assert_eq!((sorted(rows), &stats["parts"], stats.get("one_reader")), (sorted(whole.clone()), &parts(of, "counts", 0), None), "{of} readers: {sql}");
            let until_here = readers.taken().await;
            let (rows, stats) = answered(&above_it, &sql).await;
            assert_eq!((sorted(rows), left(&stats), to_ask(&stats)), (sorted(whole), Some("reads_little"), None), "{of} readers: {sql}");
            assert_eq!(readers.taken().await, until_here, "{of} readers: {sql}: nobody is asked for a part");
        }
        for sql in [by("service_name", ""), by("service_name", &format!(" where word_terms(body, 'answered') and {between}")), format!("select service_name, severity_text, count(*) as n from logs where {between} group by 1, 2")] {
            let whole = answered(&alone, &sql).await.0;
            let (rows, stats) = answered(&at_the_table, &sql).await;
            assert_eq!((sorted(rows), &stats["parts"]), (sorted(whole.clone()), &parts(of, "counts", 0)), "{of} readers: {sql}");
            let (rows, stats) = answered(&above_the_table, &sql).await;
            assert_eq!((sorted(rows), left(&stats)), (sorted(whole), Some("reads_little")), "{of} readers: {sql}");
        }
        readers.none_failed().await;
        readers.gone();
    }
}

/// A part that the asked reader was to run itself may be one it cannot plan
/// either, at the version the question was asked at: the question is then its
/// own, of the version it has come to. Here a peer gives no part, and the
/// table has moved on meanwhile, under a reader that keeps no version it has
/// left.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_the_asked_reader_cannot_plan_itself_leaves_it_the_question() {
    let readers = Readers::of("moved-on", 2).await;
    let sql = "select count(*) as n from logs where word_terms(body, 'answered')";
    let that_asks: Arc<std::sync::OnceLock<Arc<Endpoint>>> = Arc::default();
    let moved_on: Takes = {
        let gives_none = takes(&Endpoint::new(Arc::new(another(&readers.dir).await), None, true, Limits::default()));
        let (that_asks, dir) = (that_asks.clone(), readers.dir.clone());
        Arc::new(move |request: Request<Full<Bytes>>| -> Pin<Box<dyn Future<Output = Response<Handed>> + Send>> {
            let (gives_none, that_asks, dir) = (gives_none.clone(), that_asks.clone(), dir.clone());
            Box::pin(async move {
                let logs = that_asks.get().expect("the reader that asks").engine.tables()[0].1.clone();
                // Its own part is planned of the version there is: it has asked an index of that.
                let began = Instant::now();
                while logs.work.files_asked.load(Relaxed) == 0 {
                    assert!(began.elapsed() < Duration::from_secs(60), "the reader that asks plans no part of its own");
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                let (_, store, mut table) = made_as(&dir, "logs", siglake::iceberg::TableOptions::default()).await;
                put_as(&store, &mut table, "late", &records(2_300, 100, "prompt"), siglake::batch::Shape::Otel, true, &siglake::parquet_out::ParquetOptions::default()).await;
                logs.follow().await.unwrap().expect("a later version");
                gives_none(request).await
            })
        })
    };
    let engine = opened(&readers.dir, crate::Options { versions_for_parts_bytes: 1, ..of_streams(4) }).await;
    engine.asks_parts(Arc::new(Asks::of(vec![("reader 1".to_string(), Client::within(moved_on, None))], &Peers::of(SECRET.as_bytes()).unwrap(), 0, LONG)));
    let asker = peer(engine);
    assert!(that_asks.set(asker.clone()).is_ok());
    let before = answered(&readers.alone().await, sql).await.0;
    let (rows, stats) = answered(&asker, sql).await;
    assert_eq!((&rows, left(&stats), to_ask(&stats)), (&answered(&readers.alone().await, sql).await.0, Some("refused"), Some(5)), "{stats}");
    assert_ne!(rows, before, "the later version's rows are counted");
    settled(&asker).await;
    // It had been begun in parts, one of them asked of the peer and then this reader's, and is counted so.
    assert_eq!((asker.engine.parts_asked(), metric(&asker, "siglake_query_questions_failed")), ([1, 1, 1, 0], 0));
    readers.gone();
}

/// What a request for a part says, changed so that the reader it reaches
/// answers another part than it was asked for, or none; with what such a
/// reader is in words.
fn mistaken() -> Vec<(&'static str, fn(&mut Value))> {
    fn each_version(asked: &mut Value, change: fn(&mut Value)) {
        for (_, at) in asked["share"]["versions"].as_object_mut().unwrap() {
            change(at);
        }
    }
    let all: [(&'static str, fn(&mut Value)); 6] = [
        ("of another build", |asked| asked["share"]["build"] = json!("another build")),
        ("without the version", |asked| each_version(asked, |at| at["version"] = json!(at["version"].as_u64().unwrap() + 1_000))),
        ("at another list of the version's files", |asked| each_version(asked, |at| at["list"] = json!("0123456789abcdef"))),
        ("planning at another instant", |asked| asked["share"]["asked_ns"] = json!(asked["share"]["asked_ns"].as_i64().unwrap() + 1)),
        ("cutting its plan elsewhere", |asked| asked["query"] = json!(GATHERED[1].2)),
        ("giving other columns", |asked| asked["query"] = json!("select service_name, count(*) as n from logs group by service_name")),
    ];
    all.to_vec()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_that_does_not_come_as_asked_is_run_by_the_reader_that_asked() {
    for of in [2, 4] {
        let readers = Readers::of("rules", of).await;
        let alone = readers.alone().await;
        let (whole, whole_sorted) = (sorted(answered(&alone, STATES).await.0), answered(&alone, SORTED).await.0);
        let (last, _) = readers.last();
        // Readers that give no part, each reached in the place of the last of the deployment's: one
        // that was not told it has peers, one of another deployment's secret, one that answers as
        // many parts at once as it may, which here is none; and the last itself, mistaken.
        let dir = &readers.dir;
        let not_told = Endpoint::new(Arc::new(another(dir).await), None, true, Limits::default());
        let of_another_secret = Endpoint::new(Arc::new(another(dir).await), None, true, Limits::default());
        of_another_secret.answers_parts(Arc::new(Peers::of(b"what the readers of another deployment were started with").unwrap()));
        let busy = told(Endpoint::new(Arc::new(another(dir).await), None, true, Limits { parts_at_once: Some(0), ..Limits::default() }));
        let mut cases: Vec<(&str, Client)> = vec![
            ("not told that it has peers", Client::within(takes(&not_told), None)),
            ("of another secret", Client::within(takes(&of_another_secret), None)),
            ("busy", Client::within(takes(&busy), None)),
        ];
        cases.extend(mistaken().into_iter().map(|(what, changed)| (what, reached_as(last, changed))));
        for (what, client) in cases {
            // One that planned on the same terms and gave what does not fit is no worse a reader for it.
            let unfit = ["cutting its plan elsewhere", "giving other columns"].contains(&what);
            let asker = readers.asker_with(client, LONG).await;
            // The answer is one reader's, of as many parts as there are readers, one of them run here.
            let (rows, stats) = answered(&asker, STATES).await;
            assert_eq!((sorted(rows), &stats["parts"], stats.get("asked_again_alone")), (whole.clone(), &parts(of, "states", 1), None), "{of} readers, the last {what}");
            // And the reader is left out of the question after it: asked of the others, where there are any.
            // One whose part did not fit is asked for its part of that one too, which fits no better here.
            let (rows, stats) = answered(&asker, SORTED).await;
            let among = if unfit { Some(parts(of, "sorted", 1)) } else { (of > 2).then(|| parts(of - 1, "sorted", 0)) };
            assert_eq!((rows, stats.get("parts")), (whole_sorted.clone(), among.as_ref()), "{of} readers, the last {what}");
            assert_eq!(stats.get("one_reader"), (of == 2 && !unfit).then_some(&json!("no_peer")), "{of} readers, the last {what}");
            settled(&asker).await;
            assert_eq!(metric(&asker, "siglake_query_questions_failed"), 0, "{of} readers, the last {what}");
            // Counted by the reader that asked: the questions it asked in parts, their parts asked
            // of the others, the one of them it ran itself, and none lost.
            let (questions, asked, run_here) = match unfit {
                true => (2, 2 * (of as u64 - 1), 2),
                false if of > 2 => (2, 2 * of as u64 - 3, 1),
                false => (1, 1, 1),
            };
            assert_eq!(asker.engine.parts_asked(), [questions, asked, run_here, 0], "{of} readers, the last {what}");
            assert_eq!(asker.engine.parts_not_given().iter().find(|(why, _)| *why == "question").map(|(_, parts)| *parts), Some(if unfit { 2 } else { 0 }), "{of} readers, the last {what}");
        }
        // A part cut elsewhere that gives the very columns of the reader's own cut is told by the words of
        // its cut alone: a sort that keeps a row more. Nothing of it is taken, and its part is run here.
        let asker = readers.asker_with(reached_as(last, |asked| asked["query"] = json!(GATHERED[2].2)), LONG).await;
        let (rows, stats) = answered(&asker, SORTED).await;
        assert_eq!((rows, &stats["parts"]), (whole_sorted.clone(), &parts(of, "sorted", 1)), "{of} readers, the last keeping a row more of its sort");
        // Left out for no time at all, it is asked again each time, and each time its part is run here.
        let asker = readers.asker_with(reached_as(last, mistaken()[0].1), Duration::ZERO).await;
        for _ in 0..3 {
            let (rows, stats) = answered(&asker, STATES).await;
            assert_eq!((sorted(rows), &stats["parts"]), (whole.clone(), &parts(of, "states", 1)), "{of} readers");
        }
        // Whatever the last reader was asked through the mistaken askings, the others answered as asked.
        for reader in &readers.asked[..of - 2] {
            settled(reader).await;
            assert_eq!((metric(reader, "siglake_query_questions_failed"), metric(reader, "siglake_query_questions_refused")), (0, 0), "{of} readers");
        }
        readers.gone();
    }
}

/// A reader that finds itself at the address of a peer asks itself for no
/// part, and runs that one as a part that did not come is.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_asks_itself_for_no_part() {
    let readers = Readers::of("own", 3).await;
    let whole = sorted(answered(&readers.alone().await, STATES).await.0);
    // A reader with two addresses to ask, of which the last reaches the reader itself.
    let own = Arc::new(Peers::of(SECRET.as_bytes()).unwrap());
    let asker = Endpoint::new(Arc::new(another(&readers.dir).await), None, true, Limits::default());
    asker.answers_parts(own.clone());
    let mut clients = readers.clients();
    clients.last_mut().unwrap().1 = Client::within(takes(&asker), None);
    asker.engine.asks_parts(Arc::new(Asks::of(clients, &own, 0, LONG)));
    // Were the part taken, it would be a question of the reader that waits for it: the answer is
    // given a time, so that the test fails where it would wait.
    let (rows, stats) = tokio::time::timeout(Duration::from_secs(60), answered(&asker, STATES)).await.expect("a reader waited for a part of its own asking");
    assert_eq!((sorted(rows), &stats["parts"]), (whole, &parts(3, "states", 1)));
    settled(&asker).await;
    // It said which reader it is, and was not asked for the part: counted as one it ran in a peer's place.
    assert_eq!((metric(&asker, "siglake_query_questions_refused"), metric(&asker, "siglake_query_parts_refused"), metric(&asker, "siglake_query_questions_failed")), (0, 0, 0));
    assert_eq!(asker.engine.parts_asked(), [1, 2, 1, 0]);
    // The other reader gave its part, to a reader of another id than its own.
    assert_eq!(readers.taken().await[0], 1);
    readers.all_answered().await;
    readers.gone();
}

/// `endpoint` as a reader that asks reaches it while `there` says it is
/// there. Once it is not, what a reader that has gone leaves at its
/// address: nothing that answers as a reader.
fn reached_while(endpoint: &Arc<Endpoint>, there: &Arc<AtomicBool>) -> Client {
    let (reader, there) = (takes(endpoint), there.clone());
    let takes: Takes = Arc::new(move |request: Request<Full<Bytes>>| -> Pin<Box<dyn Future<Output = Response<Handed>> + Send>> {
        match there.load(Relaxed) {
            true => reader(request),
            false => Box::pin(async { Response::builder().status(502).body(Full::new(Bytes::from_static(b"nothing answers here")).map_err(|never| -> Fault { match never {} }).boxed_unsync()).unwrap() }),
        }
    });
    Client::within(takes, None)
}

/// What `reader` says of `name` at `/metrics`.
async fn measured(reader: &Arc<Endpoint>, name: &str) -> u64 {
    let (status, text) = sent(reader, Request::get("/metrics"), "").await;
    assert_eq!(status, StatusCode::OK);
    text.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok()).unwrap_or_else(|| panic!("{name} in {text}"))
}

/// The names at `/metrics` of what `reader` says there.
async fn names_measured(reader: &Arc<Endpoint>) -> std::collections::BTreeSet<String> {
    let (status, text) = sent(reader, Request::get("/metrics"), "").await;
    assert_eq!(status, StatusCode::OK);
    text.lines().filter(|line| !line.starts_with('#')).map(|line| line.split([' ', '{']).next().unwrap().to_string()).collect()
}

/// A reader told of no peer says at `/metrics` what a reader without peers
/// said before there were any: no line of parts or of peers. One that
/// answers parts says the lines of those, and one that asks for them the
/// lines of that besides.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_told_of_no_peer_says_nothing_of_peers_at_metrics() {
    let readers = Readers::of("said", 2).await;
    let answered = ["parts_under_way", "parts_for_peers", "parts_refused", "parts_refused_without_secret", "peer_requests_bytes", "peer_requests_refused", "versions_for_parts_bytes", "parts_threads", "parts_left_at_work"];
    let asked = ["peers_at_hand", "peers_lookups_failed", "questions_in_parts", "parts_asked", "parts_run_here", "parts_lost", "parts_not_given"];
    let of = |names: &[&str]| -> std::collections::BTreeSet<String> { names.iter().map(|name| format!("siglake_query_{name}")).collect() };
    let alone = names_measured(&readers.alone().await).await;
    assert!(alone.iter().all(|name| !name.contains("peer") && !name.contains("part")), "{alone:?}");
    // Each of the others says the same, and its own lines beside them.
    let answers = names_measured(&readers.asked[0]).await;
    assert_eq!(answers, alone.union(&of(&answered)).cloned().collect());
    let asks = names_measured(&readers.asker().await).await;
    assert_eq!(asks, answers.union(&of(&asked)).cloned().collect());
    readers.gone();
}

/// The readers of a deployment come and go while questions are asked of
/// one that looks them up by their name. Every question is answered as
/// one reader answers it, and none fails: a reader that came is asked from
/// the lookup that first answers it, one that went without a word gives
/// one part less, which the reader that asked runs, and is asked for none
/// after.
#[tokio::test(flavor = "multi_thread")]
async fn readers_come_and_go_by_their_name_while_questions_are_asked() {
    let readers = Readers::of("named", 4).await;
    let alone = readers.alone().await;
    let whole = [(STATES, held(STATES, answered(&alone, STATES).await.0)), (SORTED, held(SORTED, answered(&alone, SORTED).await.0))];
    // The reader that is asked is one of the deployment: its name answers its own address too.
    // A peer that gave no part is left out for no time, so what keeps it from being asked again
    // is that it has not said again which reader it is.
    let (own, name) = (Arc::new(Peers::of(SECRET.as_bytes()).unwrap()), Name::default());
    let asks = Arc::new(name.asks(&own, Duration::ZERO));
    let engine = another(&readers.dir).await;
    engine.asks_parts(asks.clone());
    let asker = Endpoint::new(Arc::new(engine), None, true, Limits::default());
    asker.answers_parts(own.clone());
    let there: Vec<Arc<AtomicBool>> = (0..3).map(|_| Arc::new(AtomicBool::new(true))).collect();
    name.at("10.0.0.1:7280", Client::within(takes(&asker), None));
    for (nth, reader) in readers.asked.iter().enumerate() {
        name.at(&format!("10.0.0.{}:7280", nth + 2), reached_while(reader, &there[nth]));
    }
    let (itself, first, second, third) = ("10.0.0.1:7280", "10.0.0.2:7280", "10.0.0.3:7280", "10.0.0.4:7280");
    // A question asked now: answered as one reader answers it, and of how many parts, with how
    // many of them run by the reader that was asked.
    let asked_now = || async {
        let (rows, stats) = answered(&asker, STATES).await;
        assert_eq!(held(STATES, rows), whole[0].1);
        stats.get("parts").map(|parts| (parts["of"].as_u64().unwrap(), parts["run_here"].as_u64().unwrap()))
    };
    let counted = || async { (measured(&asker, "siglake_query_peers_at_hand").await, measured(&asker, "siglake_query_peers_lookups_failed").await) };

    // The name is not answered yet: the reader answers alone, and says that its lookup failed.
    asks.looked_up().await;
    assert_eq!((counted().await, asked_now().await), ((0, 1), None));

    // From here on questions are asked on two tasks, one after another, until the test has done.
    let done = Arc::new(AtomicBool::new(false));
    let asking: Vec<_> = (0..2)
        .map(|_| {
            let (asker, done, whole) = (asker.clone(), done.clone(), whole.clone());
            tokio::spawn(async move {
                let mut asked = Vec::new();
                while !done.load(Relaxed) {
                    for (sql, whole) in &whole {
                        let (rows, stats) = answered(&asker, sql).await;
                        assert_eq!(&held(sql, rows), whole, "{sql}");
                        asked.push(stats.get("parts").map(|parts| (parts["of"].as_u64().unwrap(), parts["run_here"].as_u64().unwrap())));
                    }
                }
                asked
            })
        })
        .collect();

    // The readers come one after another: each is asked from the lookup that first answers it.
    for (answered_by, of) in [(vec![itself, first], 2), (vec![itself, first, second], 3), (vec![itself, first, second, third], 4)] {
        name.answers(&answered_by);
        asks.looked_up().await;
        assert_eq!((counted().await, asked_now().await), ((of - 1, 1), Some((of, 0))));
    }
    // The first goes without a word, and its name answers it still. The question that finds it gone
    // runs its part; whichever that was, it is asked for no part after.
    there[0].store(false, Relaxed);
    let found = asked_now().await;
    assert!(found == Some((4, 1)) || found == Some((3, 0)), "{found:?}");
    assert_eq!((asked_now().await, counted().await), (Some((3, 0)), (2, 1)));
    // Looked up, it does not say which reader it is; and then its name answers it no more.
    asks.looked_up().await;
    assert_eq!((asked_now().await, counted().await), (Some((3, 0)), (2, 1)));
    name.answers(&[itself, second, third]);
    asks.looked_up().await;
    assert_eq!((asked_now().await, counted().await), (Some((3, 0)), (2, 1)));
    // It comes back, and is asked again.
    there[0].store(true, Relaxed);
    name.answers(&[itself, first, second, third]);
    asks.looked_up().await;
    assert_eq!((asked_now().await, counted().await), (Some((4, 0)), (3, 1)));
    // The name answers nobody but the reader that is asked: it answers alone again.
    name.answers(&[itself]);
    asks.looked_up().await;
    assert_eq!((asked_now().await, counted().await), (None, (0, 1)));

    done.store(true, Relaxed);
    let mut asked = Vec::new();
    for asking in asking {
        asked.extend(asking.await.unwrap());
    }
    // Every question the tasks asked was answered, as one reader answers it; they were asked alone
    // and in two, three and four parts, as the readers were at hand; and no more of them ran a part
    // of the reader that went than were asked at once.
    let run_here = asked.iter().filter(|parts| parts.is_some_and(|(_, run_here)| run_here > 0)).count();
    assert!(asked.iter().all(|parts| parts.is_none_or(|(of, run_here)| (2..=4).contains(&of) && run_here <= 1)) && run_here <= 2, "{asked:?}");
    settled(&asker).await;
    assert_eq!(metric(&asker, "siglake_query_questions_failed"), 0);
    readers.none_failed().await;
    readers.gone();
}

/// A question asked in parts is of the lane of the whole question, as a
/// part sent to its reader would be: classed by what the plan of the
/// reader's own part forecasts of the whole, with a place among the long
/// questions where it is one, and planned again for their partitions.
#[tokio::test(flavor = "multi_thread")]
async fn a_question_asked_in_parts_is_of_the_lane_of_the_whole_question() {
    use datafusion::physical_plan::ExecutionPlanProperties;
    let readers = Readers::of("lane", 2).await;
    // The plan of a question's answer as a reader that asks makes it: how many streams it has, whether its
    // question is held apart as a long one, and the rows the plan of the reader's own part leaves its scans
    // to read, which are counted to the question as they are where a reader plans one alone.
    let planned_by = |asker: &Arc<Endpoint>| {
        let engine = asker.engine.clone();
        async move {
            let (question, mine) = (engine.lanes.question(), engine.mine());
            let frame = crate::shared::tests::asked(&engine, STATES).await;
            let asking = Asking { words: STATES.into(), workspaces: None, until: None };
            let planned = engine.planned_for(frame, &question, &mine, Some(&asking));
            let (plan, _, divided) = crate::parquet_io::PLANNED_FOR.scope(question.share().clone(), planned).await.unwrap_or_else(|why| panic!("{why}"));
            assert!(divided.is_some(), "the question was to be asked in parts");
            (plan.output_partitioning().partition_count(), question.is_long(), question.planned()[2])
        }
    };
    // A reader that holds no question apart. What is said of answering says of the plan what both parts'
    // plans leave to read, and that the plan of the reader's own part hands its rows to a grouping.
    let plain = readers.asker().await;
    let (rows, stats) = answered(&plain, STATES).await;
    let whole = sorted(rows);
    assert!(stats["parts"] == parts(2, "states", 0) && stats["planned"]["grouped"] == true && stats.get("long_by").is_none(), "{stats}");
    let (both, own) = (stats["planned"]["rows"].as_u64().unwrap(), planned_by(&plain).await.2);
    assert!(0 < own && own < both, "{own} rows in the plan of the reader's own part, {both} in both: {stats}");
    // One row of the whole table that the table's list does not answer has its whole plan made first, to see
    // whether it does. What is said of its plan is of the two parts all the same, each counted once.
    let (_, stats) = answered(&plain, "select min(body) as first, max(body) as last from logs").await;
    assert_eq!((&stats["parts"], stats["planned"]["rows"].as_u64()), (&parts(2, "states", 0), Some(both)), "{stats}");
    // A reader that holds a question apart as a long one when a grouping is handed more than so many rows,
    // answers one such at a time, and plans them for one partition.
    let held_apart = |long_rows: u64| {
        let lanes = crate::lanes::Settings { long_rows, at_once: 1, wait: Duration::from_millis(50), partitions: 1, ..crate::lanes::Settings::default() };
        let (dir, clients) = (readers.dir.clone(), readers.clients());
        async move {
            let engine = opened(&dir, crate::Options { lanes, ..of_streams(4) }).await;
            engine.asks_parts(Arc::new(Asks::of(clients, &Peers::of(SECRET.as_bytes()).unwrap(), 0, LONG)));
            peer(engine)
        }
    };
    // What a reader knows of the whole question is what its own part forecasts: its rows, times the parts. A
    // reader whose count is that many holds the question no longer apart than one row more would be, and a
    // reader whose count is a row less holds it apart. The answer is the same from both; and what is said of
    // the long one's plan is the plan made for it last, counted once.
    let (short, long) = (held_apart(2 * own).await, held_apart(2 * own - 1).await);
    for (asker, long_by) in [(&short, None), (&long, Some("rows"))] {
        let (rows, stats) = answered(asker, STATES).await;
        assert_eq!((sorted(rows), &stats["parts"], stats["long_by"].as_str(), stats["planned"]["rows"].as_u64()), (whole.clone(), &parts(2, "states", 0), long_by, Some(both)), "{stats}");
    }

    // The plan of a long question's answer is made again for a long question's partitions, as the plan of a
    // question that is one reader's is: one, where the reader's questions have four. Its own part's rows
    // are counted once, of the plan made last.
    places_free(&long).await;
    let ((wide, plain_long, _), narrow) = (planned_by(&plain).await, planned_by(&long).await);
    assert!(wide > 1 && !plain_long && narrow == (1, true, own), "{wide} streams and long {plain_long} on a reader that holds no question apart, {narrow:?} on one that does");

    // And where every place among the long ones is taken, the question waits for one as long as a question
    // may and is told to come back. What it asked of its peer by then is let go of.
    places_free(&long).await;
    let held = long.engine.rows_within(STATES, Within::default()).await.unwrap_or_else(|why| panic!("{why}"));
    assert_eq!(long.engine.lanes().places_taken(), 1);
    let (status, reply) = sent(&long, Request::post("/api/v1/sql"), &json!({"query": STATES}).to_string()).await;
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!((status, reply["kind"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("long")), "{reply}");
    drop(held);
    places_free(&long).await;
    let (rows, stats) = answered(&long, STATES).await;
    assert_eq!((sorted(rows), &stats["parts"], stats["long_by"].as_str()), (whole, &parts(2, "states", 0), Some("rows")), "{stats}");
    // Whatever was let go of on the way, the peer failed at nothing.
    readers.none_failed().await;
    readers.gone();
}

/// The plans of `engine` hand rows on in batches of `rows`, where a reader
/// hands them on in thousands: a table of the tests' size then comes in
/// more than one.
fn in_batches_of(engine: &Engine, rows: usize) {
    engine.ctx.state_ref().write().config_mut().options_mut().set("datafusion.execution.batch_size", &rows.to_string()).unwrap();
}

/// A reader that asks each of `readers` as it is, and hands rows on in
/// batches of 64.
async fn in_small_batches(readers: &Readers) -> Arc<Endpoint> {
    let asker = readers.asker().await;
    in_batches_of(&asker.engine, 64);
    asker
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_lost_when_some_of_it_had_come_is_asked_again_alone_or_fails_naming_its_reader() {
    for of in [2, 4] {
        let readers = Readers::of("lost", of).await;
        let alone = readers.alone().await;
        let (last, called) = readers.last();
        // A sort that keeps more rows than a batch has, by what the files do not hold in order: its
        // first rows are given when each part's first rows have come.
        let long = "select body, timestamp_ns % 97 as mark from logs order by mark, body limit 600";
        let (whole, whole_long) = (sorted(answered(&alone, STATES).await.0), answered(&alone, long).await.0);
        assert_eq!(whole_long.len(), 600);
        in_batches_of(&last.engine, 64);
        // While every reader answers, it is answered in parts.
        let (rows, stats) = answered(&in_small_batches(&readers).await, long).await;
        assert_eq!((rows, without_summed(stats["parts"].clone())), (whole_long.clone(), without_summed(parts(of, "sorted", 0))), "{of} readers");

        // The last reader's reading ends after the first batch of each part it answers, as one that
        // panics does: the part's reply says so after the rows of that batch.
        *last.reading_ends_after.lock().unwrap() = Some(1);
        // An answer sent whole: nothing of it was given, so it is asked again of the asked reader
        // alone, which says so; and the reader that lost the part is left out of the next.
        let asker = readers.asker().await;
        let (rows, stats) = answered(&asker, STATES).await;
        assert_eq!((sorted(rows), stats.get("parts"), &stats["asked_again_alone"]), (whole.clone(), None, &json!(true)), "{of} readers");
        assert_eq!(left(&stats), None, "{of} readers");
        // Counted by the reader that asked: one question asked in parts, its parts, and the one lost.
        assert_eq!(asker.engine.parts_asked(), [1, of as u64 - 1, 0, 1], "{of} readers");
        let (rows, stats) = answered(&asker, STATES).await;
        let among = (of > 2).then(|| parts(of - 1, "states", 0));
        assert_eq!((sorted(rows), stats.get("parts"), stats.get("asked_again_alone")), (whole.clone(), among.as_ref(), None), "{of} readers");
        settled(&asker).await;
        assert_eq!(metric(&asker, "siglake_query_questions_failed"), 0);
        // Nor of a count that dictionaries alone tell is anything said of what was told of it before a part
        // of it was lost: the answer is of the asking that followed.
        let counted = "select count(*) as n from logs where word_terms(body, 'answered')";
        let (rows, stats) = answered(&readers.asker().await, counted).await;
        assert_eq!((rows, left(&stats), to_ask(&stats), &stats["asked_again_alone"]), (answered(&alone, counted).await.0, None, None, &json!(true)), "{of} readers");
        // An answer sent as its rows are read, of an aggregate: its first rows are the end of every
        // part, so the loss is met before any was given. The same.
        let (rows, last_line) = streamed(&readers.asker().await, STATES).await;
        assert_eq!((sorted(rows), last_line["stats"].get("parts"), &last_line["stats"]["asked_again_alone"]), (whole.clone(), None, &json!(true)), "{of} readers");
        // And one whose first rows were given when the part was lost: the question fails, once, in
        // words that name the reader and the part. What was given of it are rows of its answer. A
        // part of a sort that keeps a few rows has a batch handed on when the next has come, so
        // the reading ends after the second.
        *last.reading_ends_after.lock().unwrap() = Some(2);
        let asker = in_small_batches(&readers).await;
        let (rows, last_line) = streamed(&asker, long).await;
        assert_eq!((last_line["kind"].as_str(), last_line.get("row_count")), (Some("peer"), None), "{of} readers: {last_line}");
        let said = last_line["error"].as_str().unwrap();
        assert!(said.contains(&format!("part {} of {of}", of - 1)) && said.contains(&called) && said.contains("after some of its rows had come"), "{said}");
        assert!(!rows.is_empty() && rows.len() < 600 && rows[..] == whole_long[..rows.len()], "{of} readers: {} rows", rows.len());
        settled(&asker).await;
        assert_eq!(metric(&asker, "siglake_query_questions_failed"), 1);
        // Asked again, it is answered without that reader.
        let (rows, last_line) = streamed(&asker, long).await;
        let among = (of > 2).then(|| without_summed(parts(of - 1, "sorted", 0)));
        assert_eq!((rows, last_line["stats"].get("parts").cloned().map(without_summed), last_line["row_count"].as_u64()), (whole_long.clone(), among, Some(600)), "{of} readers");
        readers.gone();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_reads_what_its_questions_token_may_and_no_reader_is_sent_the_token() {
    for of in [2, 4] {
        let readers = Readers::of("token", of).await;
        let path = std::env::temp_dir().join(format!("siglake-asks-tokens-{of}-{}.json", std::process::id()));
        std::fs::write(
            &path,
            r#"{"tokens": [
                {"name": "dashboards", "token": "ask-acme", "ask": ["acme"]},
                {"name": "of the table", "token": "ask-default", "ask": ["acme", "default"]},
                {"name": "operators", "token": "all of it", "send": ["*"], "ask": ["*"]}
            ]}"#,
        )
        .unwrap();
        let tokens = Arc::new(Tokens::open(&path).unwrap());
        // Readers that answer nobody without a token, and a part to none but a peer.
        let mut closed = Vec::new();
        for _ in 1..of {
            closed.push(told(Endpoint::new(Arc::new(another(&readers.dir).await), Some(tokens.clone()), true, Limits::default())));
        }
        let clients = |closed: &[Arc<Endpoint>]| -> Vec<(String, Client)> { closed.iter().enumerate().map(|(nth, reader)| (format!("reader {}", nth + 1), Client::within(takes(reader), None))).collect() };
        let taken = |closed: &[Arc<Endpoint>]| -> Vec<u64> { closed.iter().map(|reader| metric(reader, "siglake_query_questions")).collect() };
        let whole = sorted(answered(&readers.alone().await, STATES).await.0);
        let asked_with = |reader: &Arc<Endpoint>, token: &'static str| {
            let reader = reader.clone();
            async move {
                let (status, reply) = sent(&reader, Request::post("/api/v1/sql").header("authorization", format!("Bearer {token}")), &json!({"query": STATES}).to_string()).await;
                (status, serde_json::from_str::<Value>(&reply).unwrap())
            }
        };
        let rows_of = |reply: &Value| sorted(reply["rows"].as_array().unwrap().iter().map(Value::to_string).collect());

        // One of them asks the others, and says what its asker may read: each gives its part. What they are
        // sent is kept.
        let arrived: Arc<Mutex<Vec<Value>>> = Arc::default();
        let keeping = closed
            .iter()
            .enumerate()
            .map(|(nth, reader)| {
                let arrived = arrived.clone();
                let reader = takes_as(reader, move |asked| arrived.lock().unwrap().push(asked.clone()));
                let bare: Takes = Arc::new(move |request: Request<Full<Bytes>>| {
                    assert!(!request.headers().contains_key("authorization") && !format!("{request:?}").contains("all of it"), "{request:?}");
                    reader(request)
                });
                (format!("reader {}", nth + 1), Client::within(bare, None))
            })
            .collect();
        let engine = another(&readers.dir).await;
        engine.asks_parts(Arc::new(Asks::of(keeping, &Peers::of(SECRET.as_bytes()).unwrap(), 0, LONG)));
        let asker = told(Endpoint::new(Arc::new(engine), Some(tokens.clone()), true, Limits::default()));
        let (status, reply) = asked_with(&asker, "all of it").await;
        assert_eq!((status, rows_of(&reply), &reply["stats"]["parts"]), (StatusCode::OK, whole.clone(), &parts(of, "states", 0)), "{of} readers");
        assert_eq!(taken(&closed), vec![1; of - 1]);
        let (status, reply) = asked_with(&asker, "ask-default").await;
        assert_eq!((status, rows_of(&reply), &reply["stats"]["parts"]), (StatusCode::OK, whole.clone(), &parts(of, "states", 0)), "{of} readers");
        for closed in &closed {
            settled(closed).await;
        }
        assert_eq!(taken(&closed), vec![2; of - 1]);
        let told = std::mem::take(&mut *arrived.lock().unwrap());
        let of_each: Vec<&Value> = told.iter().map(|asked| &asked["workspaces"]).collect();
        assert_eq!(of_each, [vec![&Value::Null; of - 1], vec![&json!(["acme", "default"]); of - 1]].concat(), "{of} readers");
        assert!(told.iter().all(|asked| !asked.to_string().contains("ask-default")));
        // A token that is not for the table's workspace is refused by the reader it was shown to, and
        // nobody is asked for it.
        let (status, reply) = asked_with(&asker, "ask-acme").await;
        assert_eq!((status, reply["kind"].as_str()), (StatusCode::FORBIDDEN, Some("token")), "{of} readers");
        assert_eq!((taken(&closed), arrived.lock().unwrap().len()), (vec![2; of - 1], 0));

        // The others take what a peer says of its asker at its word: one that answers anybody says that its
        // asker may read everything, and each gives its part.
        let open = readers.asking(clients(&closed), 0, LONG).await;
        let (rows, stats) = answered(&open, STATES).await;
        assert_eq!((sorted(rows), &stats["parts"]), (whole.clone(), &parts(of, "states", 0)), "{of} readers");
        std::fs::remove_file(&path).unwrap();
        readers.gone();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_peer_is_asked_for_a_part_of_its_own_of_one_question_at_one_instant() {
    for of in [2, 4] {
        let readers = Readers::of("asked", of).await;
        // What each reader was asked, as it arrived.
        let arrived: Arc<Mutex<Vec<Value>>> = Arc::default();
        let clients = readers
            .asked
            .iter()
            .enumerate()
            .map(|(nth, reader)| {
                let arrived = arrived.clone();
                (format!("reader {}", nth + 1), reached_as(reader, move |asked| arrived.lock().unwrap().push(asked.clone())))
            })
            .collect();
        let asker = readers.asking(clients, 0, LONG).await;
        let before = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as i64;
        let (status, reply) = sent(&asker, Request::post("/api/v1/sql"), &json!({"query": STATES, "timeout_ms": 20_000}).to_string()).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        let after = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as i64;
        let mut arrived = arrived.lock().unwrap().clone();
        arrived.sort_by_key(|asked| asked["share"]["part"].as_u64());
        // The question's own words; a part for each, counted from 1, the reader that asks having part 0.
        assert_eq!(arrived.len(), of - 1);
        for (nth, asked) in arrived.iter().enumerate() {
            assert_eq!((asked["query"].as_str(), asked["share"]["part"].as_u64(), asked["share"]["of"].as_u64()), (Some(STATES), Some(nth as u64 + 1), Some(of as u64)), "{asked}");
            // One instant, within the question's own time; one version of the table, which is the
            // one the reader that asks holds; and the time the question had left, which is less than
            // it was given, with what a part has more than its question.
            let instant = asked["share"]["asked_ns"].as_i64().unwrap();
            assert!(before <= instant && instant <= after, "{asked}");
            assert_eq!((&asked["share"]["asked_ns"], &asked["share"]["versions"]), (&arrived[0]["share"]["asked_ns"], &arrived[0]["share"]["versions"]));
            let (left, more) = (asked["timeout_ms"].as_u64().unwrap(), crate::shared::PART_OVER.as_millis() as u64);
            assert!(left > more && left <= 20_000 + more, "{asked}");
        }
        let (name, at) = asker.engine.tables()[0].1.asked_at().await.unwrap();
        assert_eq!(arrived[0]["share"]["versions"][&name]["version"].as_u64(), Some(at.version), "{}", arrived[0]);
        readers.gone();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_reader_of_a_deployment_asks_the_others_and_a_part_is_asked_on_to_nobody() {
    for of in [2, 4] {
        let dir = std::env::temp_dir().join(format!("siglake-asks-mesh-{of}-{}", std::process::id()));
        let mut readers = vec![peer(reader(&dir).await)];
        for _ in 1..of {
            readers.push(peer(another(&dir).await));
        }
        // Each is told of every other, as the readers of a deployment are started.
        for (nth, reader) in readers.iter().enumerate() {
            let others = readers.iter().enumerate().filter(|(other, _)| *other != nth).map(|(other, reader)| (format!("reader {other}"), Client::within(takes(reader), None))).collect();
            reader.engine.asks_parts(Arc::new(Asks::of(others, &Peers::of(SECRET.as_bytes()).unwrap(), 0, LONG)));
        }
        let alone = Endpoint::new(Arc::new(another(&dir).await), None, true, Limits::default());
        let whole = sorted(answered(&alone, STATES).await.0);
        for reader in &readers {
            let (rows, stats) = answered(reader, STATES).await;
            assert_eq!((sorted(rows), &stats["parts"]), (whole.clone(), &parts(of, "states", 0)), "{of} readers");
        }
        // Each answered its own question and a part of each of the others', and asked nobody for a
        // part of a part.
        for reader in &readers {
            settled(reader).await;
            let counted = (metric(reader, "siglake_query_questions"), metric(reader, "siglake_query_questions_failed"), metric(reader, "siglake_query_questions_refused"));
            assert_eq!(counted, (of as u64, 0, 0), "{of} readers");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Wait until `reader` has as many questions under way as `many`, for no
/// longer than a test may.
fn under_way(reader: &Endpoint, many: u64) {
    let began = Instant::now();
    while metric(reader, "siglake_query_questions_under_way") != many && began.elapsed() < Duration::from_secs(20) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(metric(reader, "siglake_query_questions_under_way"), many);
}

#[test]
fn a_part_comes_over_a_wire_and_its_reader_is_let_go_of_with_the_question() {
    let test = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let dir = std::env::temp_dir().join(format!("siglake-asks-wire-{}", std::process::id()));
    let asked = peer(test.block_on(reader(&dir)));
    let (at, questions) = served(asked.clone(), 2);
    // A reader started with the other's address.
    let engine = test.block_on(another(&dir));
    engine.asks_parts(Arc::new(Asks::named(&[format!("http://{at}")], &Peers::of(SECRET.as_bytes()).unwrap(), 0).unwrap()));
    let asker = peer(engine);
    let alone = Endpoint::new(Arc::new(test.block_on(another(&dir))), None, true, Limits::default());
    for (cut, sql) in [("states", STATES), ("sorted", SORTED)] {
        let ((rows, stats), (whole, _)) = (test.block_on(answered(&asker, sql)), test.block_on(answered(&alone, sql)));
        assert_eq!((held(sql, rows), &stats["parts"]), (held(sql, whole), &parts(2, cut, 0)), "{sql}");
    }
    under_way(&asked, 0);
    assert_eq!((metric(&asked, "siglake_query_questions"), metric(&asked, "siglake_query_questions_failed")), (2, 0));

    // The other reader's part is planned, and its rows do not come. Whoever asked the question goes
    // away: the part is let go of with the question, and the reader that worked on it is told by its
    // connection, which is closed.
    *asked.reading_waits.lock().unwrap() = Some(("letters", 0));
    let waiting = test.spawn({
        let asker = asker.clone();
        async move { sent(&asker, Request::post("/api/v1/sql"), &json!({"query": STATES}).to_string()).await.0 }
    });
    under_way(&asked, 1);
    under_way(&asker, 1);
    waiting.abort();
    under_way(&asker, 0);
    under_way(&asked, 0);
    *asked.reading_waits.lock().unwrap() = None;
    // The part is counted there as ended and not as failed: the question's failure is the reader's it was asked of.
    assert_eq!((metric(&asked, "siglake_query_questions"), metric(&asked, "siglake_query_questions_failed")), (3, 0));
    assert_eq!(metric(&asker, "siglake_query_questions_failed"), 1);

    // The same where the question's time is over and its asker waits: the reader it was asked of says
    // so and lets go of the part, whose own time is a little longer. The part is no failure of its
    // reader's and was not out of its time; and its reader is asked for the next question's part.
    *asked.reading_waits.lock().unwrap() = Some(("letters", 0));
    let (status, reply) = test.block_on(sent(&asker, Request::post("/api/v1/sql"), &json!({"query": STATES, "timeout_ms": 300}).to_string()));
    assert!(status == StatusCode::GATEWAY_TIMEOUT && reply.contains(r#""kind":"time""#), "{status}: {reply}");
    under_way(&asker, 0);
    under_way(&asked, 0);
    *asked.reading_waits.lock().unwrap() = None;
    let counted = |reader: &Endpoint| ["siglake_query_questions", "siglake_query_questions_failed", "siglake_query_questions_out_of_time"].map(|name| metric(reader, name));
    assert_eq!((counted(&asked), counted(&asker)), ([4, 0, 0], [4, 2, 1]));
    let (_, stats) = test.block_on(answered(&asker, STATES));
    assert_eq!(&stats["parts"], &parts(2, "states", 0));

    // And the other reader is away: nothing listens where it was. Its part is run here.
    crate::joined::end(questions, Duration::from_secs(2));
    let (rows, stats) = test.block_on(answered(&asker, STATES));
    assert_eq!((sorted(rows), &stats["parts"]), (sorted(test.block_on(answered(&alone, STATES)).0), &parts(2, "states", 1)));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A peer that is there and stands still, as one does whose threads for
/// parts are all in turns that do not end, says nothing of the part it was
/// asked for: the part is run by the reader that asked, no later than a peer
/// may be silent, and the questions that follow are asked of that peer for
/// none, until it says that it answers them. One that works says so, and is
/// waited for.
#[test]
fn a_question_does_not_wait_for_a_peer_that_says_nothing() {
    let test = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let dir = std::env::temp_dir().join(format!("siglake-asks-still-{}", std::process::id()));
    let asked = peer(test.block_on(reader(&dir)));
    *asked.there_told.lock().unwrap() = Some(Duration::from_millis(50));
    let (at, questions) = served(asked.clone(), 2);
    let silent = Duration::from_millis(1_000);
    let engine = test.block_on(another(&dir));
    let peers = Peers::of(SECRET.as_bytes()).unwrap();
    let client = Client::new(&siglake_client::config::Resolved { endpoint: format!("http://{at}"), token: None, ca_file: None, said_by: "the test".into(), token_withheld: None, connect_timeout: Duration::from_secs(1) }).unwrap();
    let asks = Arc::new(Asks::of(vec![("the other".to_string(), client)], &peers, 0, Duration::from_millis(50)).silent_for(Some(silent)));
    engine.asks_parts(asks.clone());
    let asker = peer(engine);
    let whole = test.block_on(answered(&asker, STATES));
    assert_eq!(whole.1["parts"], parts(2, "states", 0));

    // Its part is planned and its rows do not come, which its reader says: the question waits for it for
    // several times as long as a peer may be silent, to the end of its own time.
    *asked.reading_waits.lock().unwrap() = Some(("letters", 0));
    let (status, reply) = test.block_on(sent(&asker, Request::post("/api/v1/sql"), &json!({"query": STATES, "timeout_ms": 3_500}).to_string()));
    assert!(status == StatusCode::GATEWAY_TIMEOUT, "{status}: {reply}");
    assert_eq!(asker.engine.parts_asked(), [2, 2, 0, 0]);
    *asked.reading_waits.lock().unwrap() = None;

    // Every thread it answers parts with is taken: nothing comes of the part, and the question is answered.
    let threads = asked.parts_on.get().unwrap().clone();
    let taken = every_thread_of(&threads, threads.metrics().num_workers());
    let began = Instant::now();
    let within = async { tokio::time::timeout(Duration::from_secs(60), answered(&asker, STATES)).await.expect("the question does not wait for the peer") };
    let (rows, stats) = test.block_on(within);
    assert_eq!((sorted(rows), &stats["parts"]), (sorted(whole.0.clone()), &parts(2, "states", 1)));
    assert!((silent..5 * silent).contains(&began.elapsed()), "{:?}", began.elapsed());
    assert!(asker.engine.parts_not_given().contains(&("silent", 1)), "{:?}", asker.engine.parts_not_given());
    // The questions that follow are asked of nobody, well after the time a peer is left out for: it is
    // there, and answers no part.
    std::thread::sleep(Duration::from_millis(1_500));
    assert_eq!(asks.at_hand().len(), 0);
    assert!(test.block_on(answered(&asker, STATES)).1.get("parts").is_none());
    // Its threads are free again, which it is asked: it is a peer as before.
    drop(taken);
    let began = Instant::now();
    while asks.at_hand().is_empty() && began.elapsed() < Duration::from_secs(20) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(test.block_on(answered(&asker, STATES)).1["parts"], parts(2, "states", 0));
    crate::joined::end(questions, Duration::from_secs(2));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Questions of a table that is there already, each planned by a reader
/// that asks its peers for parts, and what its plan gives held to what the
/// plan of a reader without peers gives. Nothing is written to the table,
/// and nothing is registered anywhere.
///
/// `SIGLAKE_PARTS_TABLE` is the table, as `name=location`, and
/// `SIGLAKE_PARTS_QUESTIONS` a file of questions, a JSON list of
/// `{"id", "sql"}`; `SIGLAKE_PARTS_ONLY` names the ones to ask, by their
/// ids. The deployments are of 2 and of 4 readers (`SIGLAKE_PARTS_OF`, to
/// say others), all in this process: the readers that are asked take what
/// is asked of them through their handlers, as a peer's request with the
/// deployment's secret. The plan is the one a reader makes for a question
/// of its own ([`Engine::planned_for`]): of the parts put together where
/// the question is asked in parts, and the reader's own where the
/// question is left to it, which is held to the other reader's plan all
/// the same. `SIGLAKE_PARTS_FLOOR` is the bytes a question is forecast to
/// read from which it is asked in parts (0: every question that may be).
///
/// A line of JSON a question is printed, and appended to
/// `SIGLAKE_PARTS_OUT` where that names a file: what came of the question
/// (`equal`: asked in parts and the same; `left to one reader`: the same,
/// and no deployment was asked for a part; `differs`; `the whole plan
/// failed`; `failed`), the whole plan's rows and seconds, and of each
/// deployment how the question was divided, how its answer was told to
/// be the same, and its seconds. No more than
/// `SIGLAKE_PARTS_MOST_ROWS` rows of an answer are held (200,000): of an
/// answer of more, the count of its rows and a sum of them are compared.
/// A whole plan that has not answered within
/// `SIGLAKE_PARTS_MOST_SECONDS` (300) is not held to anything.
/// `SIGLAKE_PARTS_MOST_BYTES` is the memory each reader's questions may
/// hold (0: no most).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "reads the table SIGLAKE_PARTS_TABLE names"]
async fn the_questions_of_a_table_that_is_there_asked_of_peers_answer_as_the_whole_plan() {
    let named = |name: &str| std::env::var(name).ok().filter(|said| !said.trim().is_empty());
    let table = named("SIGLAKE_PARTS_TABLE").expect("SIGLAKE_PARTS_TABLE: the table, as name=location");
    let (name, location) = table.split_once('=').expect("SIGLAKE_PARTS_TABLE: name=location");
    let questions = std::fs::read_to_string(named("SIGLAKE_PARTS_QUESTIONS").expect("SIGLAKE_PARTS_QUESTIONS: a file of questions")).unwrap();
    let questions: Vec<Value> = serde_json::from_str(&questions).expect("a JSON list of questions");
    let only: Option<Vec<String>> = named("SIGLAKE_PARTS_ONLY").map(|only| only.split(',').map(|id| id.trim().to_string()).collect());
    let counts: Vec<usize> = named("SIGLAKE_PARTS_OF").map_or(vec![2, 4], |counts| counts.split(',').map(|of| of.trim().parse().expect("SIGLAKE_PARTS_OF: counts of readers")).collect());
    assert!(counts.iter().all(|of| *of >= 2), "SIGLAKE_PARTS_OF: a deployment that asks has two readers or more");
    let most: usize = named("SIGLAKE_PARTS_MOST_ROWS").map_or(200_000, |most| most.parse().expect("SIGLAKE_PARTS_MOST_ROWS: a count of rows"));
    let within = Duration::from_secs(named("SIGLAKE_PARTS_MOST_SECONDS").map_or(300, |most| most.parse().expect("SIGLAKE_PARTS_MOST_SECONDS: seconds")));
    let bytes: usize = named("SIGLAKE_PARTS_MOST_BYTES").map_or(0, |most| most.parse().expect("SIGLAKE_PARTS_MOST_BYTES: bytes"));
    let floor: u64 = named("SIGLAKE_PARTS_FLOOR").map_or(0, |floor| floor.parse().expect("SIGLAKE_PARTS_FLOOR: bytes"));
    let mut out = named("SIGLAKE_PARTS_OUT").map(|out| std::fs::OpenOptions::new().create(true).append(true).open(out).unwrap());
    let reader_of = || Engine::with_catalog(&[(name.to_string(), location.to_string())], &crate::Options { questions_memory_bytes: bytes, ..crate::Options::default() }, None).unwrap();
    // The reader without peers; the readers that are asked for parts, as many as the largest deployment
    // has beside the one that asks; and for each deployment a reader that asks the first of those. A
    // reader that gave no part is asked the next question all the same.
    let alone = reader_of();
    let asked: Vec<Arc<Endpoint>> = (1..counts.iter().copied().max().unwrap_or(2)).map(|_| told(Endpoint::new(Arc::new(reader_of()), None, true, Limits { time: Some(within * 4), ..Limits::default() }))).collect();
    let askers: Vec<(usize, Engine)> = counts
        .iter()
        .map(|&of| {
            let clients = asked[..of - 1].iter().enumerate().map(|(nth, reader)| (format!("reader {}", nth + 1), Client::within(takes(reader), None))).collect();
            let asker = reader_of();
            asker.asks_parts(Arc::new(Asks::of(clients, &Peers::of(SECRET.as_bytes()).unwrap(), floor, Duration::ZERO)));
            (of, asker)
        })
        .collect();
    let mut differing = Vec::new();
    for question in &questions {
        let (id, sql) = (question["id"].as_str().expect("a question's id"), question["sql"].as_str().expect("a question's sql"));
        if only.as_ref().is_some_and(|only| !only.iter().any(|only| only == id)) {
            continue;
        }
        let mut line = json!({"id": id, "sql": sql, "table": location});
        let ended = async {
            alone.load_named(sql).await.map_err(|err| format!("{err:#}"))?;
            let frame = alone.asked(sql, None).await.map_err(|err| err.to_string())?;
            let (question, whole) = planned_of(&frame, None).await.map_err(|err| err.to_string())?;
            let (order, kept) = order_of(&question);
            let keys = match &order {
                Order::By(keys) => keys.clone(),
                _ => Vec::new(),
            };
            let whole = match gave(whole, alone.ctx.task_ctx(), &keys, most, within).await {
                Ok(whole) => whole,
                Err(why) => {
                    line["whole"] = json!({"failed": why});
                    return Ok("the whole plan failed");
                }
            };
            line["whole"] = json!({"rows": whole.rows, "seconds": whole.seconds});
            let (mut same, mut in_parts) = (true, false);
            for (of, asker) in &askers {
                asker.load_named(sql).await.map_err(|err| format!("{err:#}"))?;
                let frame = asker.asked(sql, None).await.map_err(|err| err.to_string())?;
                let asked_of = asker.lanes.question();
                let began = Instant::now();
                // As a reader plans a question of its own: what the plan reads is the question's.
                let came = crate::parquet_io::PLANNED_FOR
                    .scope(asked_of.share().clone(), async {
                        // The question's count of what it holds, kept until its rows are read.
                        let mine = asker.mine();
                        let asking = Asking { words: sql.into(), workspaces: None, until: None };
                        let (plan, task, divided) = asker.planned_for(frame, &asked_of, &mine, Some(&asking)).await.map_err(|err| err.to_string())?;
                        let planned = began.elapsed().as_secs_f64();
                        let together = gave(plan, task, &keys, most, within * 4).await?;
                        Ok::<_, String>((together, divided.map(|divided| divided.said()), planned))
                    })
                    .await;
                line[format!("asked_{of}")] = match came {
                    Ok((together, divided, planned)) => {
                        let (held, how) = held_to(&whole, &together, &order, kept);
                        same &= held;
                        in_parts |= divided.is_some();
                        json!({"same": held, "how": how, "rows": together.rows, "seconds": together.seconds, "planned_seconds": planned, "parts": divided})
                    }
                    Err(why) => {
                        same = false;
                        json!({"same": false, "how": why})
                    }
                };
            }
            Ok::<_, String>(match (same, in_parts) {
                (false, _) => "differs",
                (true, true) => "equal",
                (true, false) => "left to one reader",
            })
        };
        let outcome = match ended.await {
            Ok(outcome) => outcome,
            Err(why) => {
                line["failed"] = why.into();
                "failed"
            }
        };
        line["outcome"] = outcome.into();
        if matches!(outcome, "differs" | "failed") {
            differing.push(line.to_string());
        }
        println!("{line}");
        if let Some(out) = &mut out {
            use std::io::Write as _;
            writeln!(out, "{line}").unwrap();
        }
    }
    // What the readers that were asked say of it: the parts they took, and those they failed or refused.
    for (nth, reader) in asked.iter().enumerate() {
        settled(reader).await;
        let counted = (metric(reader, "siglake_query_questions"), metric(reader, "siglake_query_questions_failed"), metric(reader, "siglake_query_questions_refused"));
        println!("reader {}: {} parts taken, {} failed, {} refused", nth + 1, counted.0, counted.1, counted.2);
    }
    assert!(differing.is_empty(), "{} of the questions were not answered by a reader that asks its peers as by one that has none:\n{}", differing.len(), differing.join("\n"));
}

/// What `reader` replies to `asked`, sent whole: its status, and the kind
/// and the words of what went wrong.
async fn refused(reader: &Arc<Endpoint>, asked: Value) -> (StatusCode, String, String) {
    let (status, reply) = sent(reader, Request::post("/api/v1/sql"), &asked.to_string()).await;
    let reply: Value = serde_json::from_str(&reply).unwrap();
    let said = |key: &str| reply[key].as_str().unwrap_or_else(|| panic!("{status} {reply}")).to_string();
    (status, said("kind"), said("error"))
}

/// Numbers that no row has, for a question to look for: `many` of them.
fn listed(many: usize) -> String {
    (1_000..1_000 + many).map(|n| n.to_string()).collect::<Vec<_>>().join(", ")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_is_refused_in_parts_as_the_reader_alone_refuses_it() {
    for of in [2, 4] {
        let readers = Readers::of("refused", of).await;
        let (asker, alone) = (readers.asker().await, readers.alone().await);
        let deep = format!("select service_name, count(distinct trace_id) as n from logs where {}severity_number > 0{} group by service_name", "(".repeat(3_000), ")".repeat(3_000));
        let long = format!("select service_name, count(distinct trace_id) as n from logs where severity_number in ({}) group by service_name", listed(40_000));
        // Refused before anyone is asked for a part of it, by the same words.
        for (sql, status, kind, words) in [
            ("select service_name, count(* from logs group by service_name", StatusCode::BAD_REQUEST, "question", ""),
            ("select none_such, count(*) as n from logs group by none_such", StatusCode::BAD_REQUEST, "question", "none_such"),
            ("select service_name, count(*) as n from none_such group by service_name", StatusCode::NOT_FOUND, "table", "none_such"),
            ("insert into logs select * from logs", StatusCode::BAD_REQUEST, "question", ""),
            ("create table more as select service_name, count(*) as n from logs group by service_name", StatusCode::BAD_REQUEST, "question", ""),
            (&deep, StatusCode::BAD_REQUEST, "question", ""),
            (&long, StatusCode::BAD_REQUEST, "question", "--max-planning-seconds"),
        ] {
            let (in_parts, whole) = (refused(&asker, json!({"query": sql})).await, refused(&alone, json!({"query": sql})).await);
            assert_eq!(in_parts, whole, "{of} readers: {}", &sql[..sql.len().min(200)]);
            assert_eq!((in_parts.0, in_parts.1.as_str(), in_parts.2.contains(words)), (status, kind, true), "{of} readers: {in_parts:?}");
        }
        assert_eq!(readers.taken().await, vec![0; of - 1], "{of} readers");
        // One that fails as its rows are read fails wherever they are: what a peer says of its part
        // is not the answer's, the part is run here, and this reader says what it says alone.
        let cast = "select service_name, max(cast(body as bigint)) as n from logs group by service_name";
        let (in_parts, whole) = (refused(&asker, json!({"query": cast})).await, refused(&alone, json!({"query": cast})).await);
        assert_eq!((in_parts.0, &in_parts.1), (whole.0, &whole.1), "{of} readers: {in_parts:?}, {whole:?}");
        assert!(in_parts.2.contains("ast") && whole.2.contains("ast"), "{of} readers: {in_parts:?}, {whole:?}");
        // One whose time is over while a peer has not begun to reply.
        let silent: Takes = Arc::new(|_| Box::pin(std::future::pending()));
        let waits = readers.asker_with(Client::within(silent, None), LONG).await;
        let asked = json!({"query": STATES, "timeout_ms": 400});
        let (status, kind, _) = refused(&waits, asked).await;
        assert_eq!((status, kind.as_str()), (StatusCode::GATEWAY_TIMEOUT, "time"), "{of} readers");
        // None of it leaves a peer out, or anything behind.
        settled(&asker).await;
        let (rows, stats) = answered(&asker, STATES).await;
        assert_eq!((sorted(rows), &stats["parts"]), (sorted(answered(&alone, STATES).await.0), &parts(of, "states", 0)), "{of} readers");
        assert_eq!(asker.engine.questions_memory(), 0, "{of} readers");
        readers.gone();
    }
}

/// Each reader holds a part to its own bound of what is planned, and the
/// asker the question to its own before anyone is asked.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_is_planned_within_the_bound_of_the_reader_that_plans_it() {
    let readers = Readers::of("planned", 2).await;
    let alone = readers.alone().await;
    let of_at_most = |seconds: f64| opened(&readers.dir, crate::Options { max_planning_seconds: seconds, ..of_streams(4) });
    let looks_for = |many: usize| format!("select service_name, count(distinct trace_id) as traces from logs where severity_number in (9, {}) group by service_name", listed(many));
    let sql = looks_for(2_700);
    let whole = sorted(answered(&alone, &sql).await.0);
    assert!(!whole.is_empty());
    // A peer that plans less than its asker refuses its part, as it refuses the question asked of it.
    let less = peer(of_at_most(0.03).await);
    let (status, kind, words) = refused(&less, json!({"query": sql})).await;
    assert_eq!((status, kind.as_str(), words.contains("--max-planning-seconds")), (StatusCode::BAD_REQUEST, "question", true), "{words}");
    let asker = readers.asking(vec![("reader 1".to_string(), Client::within(takes(&less), None))], 0, LONG).await;
    let (rows, stats) = answered(&asker, &sql).await;
    assert_eq!((sorted(rows), &stats["parts"]), (whole.clone(), &parts(2, "states", 1)));
    // That was for the question's sake, and the next is asked of it.
    let (_, stats) = answered(&asker, STATES).await;
    assert_eq!(stats["parts"], parts(2, "states", 0));
    // An asker that plans less than its peers refuses the question, and asks none of them.
    let asker_of = |engine: Engine| {
        engine.asks_parts(Arc::new(Asks::of(readers.clients(), &Peers::of(SECRET.as_bytes()).unwrap(), 0, LONG)));
        peer(engine)
    };
    let asker = asker_of(of_at_most(0.03).await);
    let (status, kind, _) = refused(&asker, json!({"query": sql})).await;
    assert_eq!((status, kind.as_str(), readers.taken().await), (StatusCode::BAD_REQUEST, "question", vec![0]));
    let (_, stats) = answered(&asker, STATES).await;
    assert_eq!((&stats["parts"], readers.taken().await), (&parts(2, "states", 0), vec![1]));

    // One that a reader plans and that is long to plan is its own, however long it may take there: by
    // what is written, by the plan made of it, and by that plan as it is optimized.
    let steps = |many: usize| (1..=many).map(|n| format!("t{n} as (select case when a > 1 then a + 1 else a end as a, b from t{})", n - 1)).collect::<Vec<_>>().join(", ");
    let cases = |many: usize| format!("with t0 as (select severity_number as a, length(body) as b from logs), {} select max(a) as a, max(b) as b from t{many}", steps(many));
    let sets = |many: usize| format!("select count(*) as n, max(length(body)) as l from logs group by cube({})", (1..=many).map(|n| format!("severity_number + {n}")).collect::<Vec<_>>().join(", "));
    let mut asked = 1;
    for (seconds, sql, by_each) in [(10.0, looks_for(4_000), false), (0.0, looks_for(2_700), true), (0.0, looks_for(4_000), false), (10.0, cases(6), true), (10.0, cases(8), false), (10.0, sets(4), true), (10.0, sets(8), false)] {
        let (rows, stats) = answered(&asker_of(of_at_most(seconds).await), &sql).await;
        assert_eq!(sorted(rows), sorted(answered(&alone, &sql).await.0), "{}", &sql[..90]);
        asked += u64::from(by_each);
        assert_eq!((stats.get("parts").is_some(), readers.taken().await), (by_each, vec![asked]), "{seconds}: {}", &sql[..90]);
        assert_eq!(stats.get("one_reader"), (!by_each).then_some(&json!("long_to_plan")), "{seconds}: {}", &sql[..90]);
    }
    readers.gone();
}

/// What takes a request in the place of `endpoint` and replies as it does
/// up to the columns of its part, and then as `then` makes of them: what
/// comes, one after another, and whether the reply is cut short there or
/// goes on with nothing more coming.
fn begins_as(endpoint: &Arc<Endpoint>, cut_short: bool, then: impl Fn(Bytes) -> Vec<Bytes> + Send + Sync + 'static) -> Client {
    let (takes, then) = (takes(endpoint), Arc::new(then));
    let replies: Takes = Arc::new(move |request: Request<Full<Bytes>>| -> Pin<Box<dyn Future<Output = Response<Handed>> + Send>> {
        let (takes, then) = (takes.clone(), then.clone());
        Box::pin(async move {
            let asks = request.into_body().collect().await.expect("a body held whole").to_bytes();
            let (head, body) = crate::door::tests::asked(SECRET.as_bytes(), |request| takes(request), Request::post(WHO), asks).await.into_parts();
            let came = body.collect().await.expect("a reply that is whole").to_bytes();
            // A frame begins with its kind and eight bytes of its length.
            let columns = 9 + u64::from_le_bytes(came[1..9].try_into().unwrap()) as usize;
            let sent = futures::stream::iter(then(came.slice(..columns)).into_iter().map(|sent| Ok(Frame::data(sent))));
            let body = match cut_short {
                true => StreamBody::new(sent.chain(futures::stream::iter([Err(Fault::from("cut by the test"))]))).boxed_unsync(),
                false => StreamBody::new(sent.chain(futures::stream::pending())).boxed_unsync(),
            };
            Response::from_parts(head, body)
        })
    });
    Client::within(crate::door::tests::a_peer(SECRET.as_bytes(), "a reader whose reply is changed", siglake::version::version(), replies), None)
}

/// What a reader's peers send it is counted to the question it is for, and
/// a question that has no room for its parts together is answered by the
/// reader alone, or refused as the reader alone refuses it.
#[tokio::test(flavor = "multi_thread")]
async fn a_question_with_no_room_for_its_parts_is_asked_of_the_reader_alone() {
    for of in [2, 4] {
        let readers = Readers::of("room", of).await;
        let held_to = |bytes: usize| opened(&readers.dir, crate::Options { questions_memory_bytes: bytes, ..of_streams(1) });
        let asking = |engine: Engine, clients: Vec<(String, Client)>| {
            engine.asks_parts(Arc::new(Asks::of(clients, &Peers::of(SECRET.as_bytes()).unwrap(), 0, LONG)));
            peer(engine)
        };
        // What it holds at the most alone, of a reader that holds it to nothing.
        for (cut, sql) in [("sorted", "select body, trace_id from logs order by trace_id, body limit 1000"), ("states", "select trace_id, body, count(*) as n, max(timestamp_ns) as last from logs group by trace_id, body order by trace_id, body")] {
            let (alone, asker) = (peer(held_to(0).await), asking(held_to(0).await, readers.clients()));
            let (whole, _) = answered(&alone, sql).await;
            let (rows, stats) = answered(&asker, sql).await;
            assert_eq!((&rows, without_summed(stats["parts"].clone())), (&whole, without_summed(parts(of, cut, 0))), "{of} readers: {sql}");
            let most_alone = alone.engine.questions_memory_peak();
            assert!(most_alone > 0);
            // Whatever there is room for alone is answered, in parts or by the reader alone: what it
            // takes in parts is more or less, by which of the replies come first.
            for eighths in 1..=6 {
                let room = most_alone + most_alone * eighths / 8;
                let asker = asking(held_to(room).await, readers.clients());
                assert_eq!(answered(&asker, sql).await.0, whole, "{of} readers: {room} bytes, and {most_alone} alone: {sql}");
                assert_eq!(streamed(&asker, sql).await.0, whole, "{of} readers: {room} bytes, and {most_alone} alone: {sql}");
                settled(&asker).await;
                assert_eq!((metric(&asker, "siglake_query_questions"), metric(&asker, "siglake_query_questions_failed")), (2, 0), "{of} readers: {sql}");
                // A sort has its rows before its parts have ended: what came of them is given back a moment later.
                given_back(&asker).await;
            }
            // One that may not hold what it takes alone either is refused as it is alone. (Of an
            // aggregate each part gives what it has when it may hold no more, and goes on: in parts
            // it may be answered where the reader alone has no room.)
            if cut != "sorted" {
                continue;
            }
            let few = most_alone / 8;
            let (asker, alone) = (asking(held_to(few).await, readers.clients()), peer(held_to(few).await));
            for reader in [&asker, &alone] {
                let (status, kind, words) = refused(reader, json!({"query": sql})).await;
                assert_eq!((status, kind.as_str()), (StatusCode::INSUFFICIENT_STORAGE, "memory"), "{of} readers: {words}");
                settled(reader).await;
                let counted = ["siglake_query_questions", "siglake_query_questions_failed", "siglake_query_questions_out_of_memory"].map(|name| metric(reader, name));
                assert_eq!((counted, reader.engine.questions_memory()), ([1, 1, 1], 0), "{of} readers");
            }
        }

        // A peer whose reply says that more follows than the question may hold: no byte of it is waited
        // for. Said with its columns, the question is this reader's own before its plan is made; said
        // after them, it is asked again of the reader alone, which says so.
        let whole = sorted(answered(&readers.alone().await, STATES).await.0);
        let more = Bytes::from([&[PART_ROWS][..], &(1u64 << 30).to_le_bytes()].concat());
        for (after, again) in [(false, None), (true, Some(&json!(true)))] {
            let (mut clients, more) = (readers.clients(), more.clone());
            clients.last_mut().unwrap().1 = begins_as(readers.last().0, false, move |columns| if after { vec![columns, more.clone()] } else { vec![[columns, more.clone()].concat().into()] });
            let asker = asking(held_to(64 << 20).await, clients);
            let (rows, stats) = answered(&asker, STATES).await;
            assert_eq!((&sorted(rows), stats.get("parts"), stats.get("asked_again_alone")), (&whole, None, again), "{of} readers");
            // Why it was this reader's from the first; of one asked again, that it was says it all.
            assert_eq!(stats.get("one_reader"), again.is_none().then_some(&json!("no_room")), "{of} readers");
            let (rows, last) = streamed(&asker, STATES).await;
            assert_eq!((&sorted(rows), last["stats"].get("parts"), last["stats"].get("asked_again_alone")), (&whole, None, again), "{of} readers");
            // It is no lack of the peer's, which is asked again the next time as every other is.
            settled(&asker).await;
            assert_eq!((asker.engine.parts_asked(), asker.engine.questions_memory()), ([2, 2 * (of as u64 - 1), 0, 0], 0), "{of} readers");
        }
        readers.gone();
    }
}

/// `ends(n)`, which gives its number back; and once each time `once` is set,
/// it ends the question for `why` in its place.
fn ends(once: &Arc<AtomicBool>, why: fn() -> datafusion::error::DataFusionError) -> datafusion::logical_expr::ScalarUDF {
    let (once, int) = (once.clone(), datafusion::arrow::datatypes::DataType::Int64);
    let gives = move |values: &[datafusion::logical_expr::ColumnarValue]| match once.swap(false, Relaxed) {
        true => Err(why()),
        false => Ok(values[0].clone()),
    };
    datafusion::logical_expr::create_udf("ends", vec![int.clone()], int, datafusion::logical_expr::Volatility::Immutable, Arc::new(gives))
}

/// A question asked in parts of which a step that puts them together is
/// refused what it was to make is asked again of the reader alone, in
/// whatever form its answer is sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_question_with_no_memory_to_put_its_parts_together_is_asked_again_alone_in_every_form() {
    for of in [2, 4] {
        let readers = Readers::of("no-memory", of).await;
        // In order, so that no row is sent before each stream of the last step has worked out its own: a question is
        // asked again only where none was.
        let sql = "select service_name, ends(count(*)) as n, min(timestamp_ns) as first from logs group by service_name order by service_name";
        let whole = sorted(answered(&readers.alone().await, &sql.replace("ends(count(*))", "count(*)")).await.0);
        let asker = readers.asker().await;
        let refused = || datafusion::error::DataFusionError::External(Box::new(crate::asked::Refused::Memory("a grouping was to make 16 MiB at one time, and the reader has not so much memory left".into())));
        let (never, once) = (Arc::default(), Arc::default());
        readers.asked.iter().for_each(|reader| reader.engine.ctx.register_udf(ends(&never, refused)));
        asker.engine.ctx.register_udf(ends(&once, refused));
        let (rows, stats) = answered(&asker, sql).await;
        assert_eq!((sorted(rows), &stats["parts"], stats.get("asked_again_alone")), (whole.clone(), &parts(of, "states", 0), None), "{of} readers");
        once.store(true, Relaxed);
        let (rows, stats) = answered(&asker, sql).await;
        assert_eq!((sorted(rows), stats.get("parts"), &stats["asked_again_alone"]), (whole.clone(), None, &json!(true)), "{of} readers");
        once.store(true, Relaxed);
        let (rows, last) = streamed(&asker, sql).await;
        assert_eq!((sorted(rows), last["stats"].get("parts"), &last["stats"]["asked_again_alone"]), (whole.clone(), None, &json!(true)), "{of} readers: {last}");
        settled(&asker).await;
        assert_eq!((metric(&asker, "siglake_query_questions"), metric(&asker, "siglake_query_questions_failed"), once.load(Relaxed)), (3, 0, false), "{of} readers");
        readers.gone();
    }
}

/// A question asked again of the reader alone is planned as one that was not
/// asked before: what is worked out as the plan is made is counted from
/// nothing, and as what a plan will hold, and not as what one that is run
/// makes ([`crate::given_up::Question::plans`]). In both forms of an answer.
#[tokio::test(flavor = "multi_thread")]
async fn the_plan_of_a_question_asked_again_is_counted_anew() {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::{create_udf, ColumnarValue, Volatility};
    let readers = Readers::of("counted-anew", 2).await;
    // `noted(text)` is the bytes of a constant text, worked out as a plan is made: it notes whether the
    // question is taken for one that is run, and what was worked out for its plan so far.
    let noted = |notes: &Arc<Mutex<Vec<(bool, u64)>>>| {
        let notes = notes.clone();
        let says = move |values: &[ColumnarValue]| {
            let question = crate::whose::here().expect("a question's work");
            notes.lock().unwrap().push((question.is_run(), question.planned(0, 0)));
            datafusion::arrow::compute::kernels::length::length(&values[0].clone().into_array(1)?).map(ColumnarValue::Array).map_err(Into::into)
        };
        create_udf("noted", vec![DataType::Utf8], DataType::Int32, Volatility::Immutable, Arc::new(says))
    };
    let refused = || datafusion::error::DataFusionError::ResourcesExhausted("no more than this".into());
    let (notes, once) = (Arc::default(), Arc::default());
    let asker = readers.asker().await;
    readers.asked[0].engine.ctx.register_udf(noted(&Arc::default()));
    readers.asked[0].engine.ctx.register_udf(ends(&Arc::default(), refused));
    asker.engine.ctx.register_udf(noted(&notes));
    asker.engine.ctx.register_udf(ends(&once, refused));
    // In order, as above.
    let sql = "select service_name, ends(count(*)) as n, min(timestamp_ns) as first from logs where length(body) < noted(repeat('x', 1000000)) group by service_name order by service_name";
    // A text of a million letters, made of one of one.
    const MADE: u64 = 999_999;
    let taken = || std::mem::take(&mut *notes.lock().unwrap());
    let (whole, stats) = answered(&asker, sql).await;
    assert_eq!((&stats["parts"], stats.get("asked_again_alone")), (&parts(2, "states", 0), None));
    let in_parts = taken();
    assert!(in_parts.first() == Some(&(false, MADE)) && in_parts.iter().all(|(runs, _)| !runs), "{in_parts:?}");
    // Once more as it is planned for its parts, and then as it is planned alone.
    let whole = sorted(whole);
    let anew = |form: &str| {
        let both = taken();
        assert!(both.len() > in_parts.len() && both[..in_parts.len()] == in_parts, "{form}: {both:?}");
        assert_eq!(both[in_parts.len()], (false, MADE), "{form}: {both:?}");
        assert!(both.iter().all(|(runs, _)| !runs), "{form}: {both:?}");
    };
    once.store(true, Relaxed);
    let (rows, stats) = answered(&asker, sql).await;
    assert_eq!((sorted(rows), &stats["asked_again_alone"]), (whole.clone(), &json!(true)));
    anew("whole");
    once.store(true, Relaxed);
    let (rows, last) = streamed(&asker, sql).await;
    assert_eq!((sorted(rows), &last["stats"]["asked_again_alone"]), (whole, &json!(true)), "{last}");
    anew("as lines");
    readers.gone();
}

/// A reader near the most memory it may hold gives up a part as it gives
/// up a question of its own, and gives up a question it asked its peers
/// for the parts of as one it did not.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_near_its_most_memory_gives_up_a_part_as_any_question() {
    for of in [2, 4] {
        let readers = Readers::of("near", of).await;
        let whole = sorted(answered(&readers.alone().await, STATES).await.0);
        // A mark of one byte, set when the reader has read the table's list: every question is past it.
        let near = || async {
            let engine = Engine::with_catalog(&[("logs".to_string(), format!("file://{}", readers.dir.join("logs").display()))], &crate::Options { memory_full_bytes: 1, ..of_streams(4) }, None).unwrap();
            engine.load_named(STATES).await.unwrap();
            engine
        };
        // One more reader beside the others is near it. Its part is refused, or ends, for memory.
        let reader = peer(near().await);
        let mut clients = readers.clients();
        clients.push((format!("reader {of}"), Client::within(takes(&reader), None)));
        let asker = readers.asking(clients, 0, LONG).await;
        let (rows, stats) = answered(&asker, STATES).await;
        assert_eq!((sorted(rows), &stats["parts"]), (whole.clone(), &parts(of + 1, "states", 1)), "{of} readers");
        settled(&reader).await;
        assert_eq!(metric(&reader, "siglake_query_questions_out_of_memory"), 1, "{of} readers");
        // It is asked for a part of the next all the same: an asker whose questions need more than there is
        // would have every peer left out, and everybody's questions with one reader.
        assert_eq!(answered(&asker, STATES).await.1["parts"], parts(of + 1, "states", 1), "{of} readers");
        assert!(asker.engine.parts_not_given().contains(&("memory", 2)), "{of} readers: {:?}", asker.engine.parts_not_given());

        // The reader that asks is near it. The question is given up, or refused as it asks for more.
        let engine = near().await;
        engine.asks_parts(Arc::new(Asks::of(readers.clients(), &Peers::of(SECRET.as_bytes()).unwrap(), 0, LONG)));
        let asker = peer(engine);
        let (status, kind, words) = refused(&asker, json!({"query": STATES})).await;
        assert_eq!((status, kind.as_str()), (StatusCode::INSUFFICIENT_STORAGE, "memory"), "{of} readers: {words}");
        settled(&asker).await;
        assert_eq!((metric(&asker, "siglake_query_questions_out_of_memory"), asker.engine.questions_memory()), (1, 0), "{of} readers");
        readers.gone();
    }
}

/// How a reader would answer a question, and how it did, is told of that
/// reader's own plan.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_asked_of_a_plan_is_asked_of_nobody_else() {
    let readers = Readers::of("explained", 2).await;
    let asker = readers.asker().await;
    for sql in [format!("explain {STATES}"), format!("explain analyze {STATES}"), format!("explain format tree {SORTED}")] {
        let (rows, stats) = answered(&asker, &sql).await;
        assert!(!rows.is_empty() && stats.get("parts").is_none(), "{sql}: {stats}");
    }
    assert_eq!((readers.taken().await, asker.engine.parts_asked()), (vec![0], [0; 4]));
    readers.gone();
}

/// `seen(text)`, which gives its text back and notes the most rows it was
/// handed at once of a megabyte each.
#[derive(Debug, Clone)]
struct Seen(Arc<AtomicUsize>);

impl PartialEq for Seen {
    fn eq(&self, other: &Seen) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Seen {}

impl std::hash::Hash for Seen {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for Seen {
    fn name(&self) -> &str {
        "seen"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        static ANY: std::sync::LazyLock<datafusion::logical_expr::Signature> = std::sync::LazyLock::new(|| datafusion::logical_expr::Signature::any(1, datafusion::logical_expr::Volatility::Immutable));
        &ANY
    }

    fn return_type(&self, of: &[datafusion::arrow::datatypes::DataType]) -> datafusion::error::Result<datafusion::arrow::datatypes::DataType> {
        Ok(of[0].clone())
    }

    fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
        let text = args.args[0].clone().into_array(args.number_rows)?;
        let first = datafusion::arrow::compute::kernels::length::length(&text.slice(0, text.len().min(1)))?;
        let long = datafusion::arrow::util::display::array_value_to_string(&first, 0).is_ok_and(|bytes| bytes == (1 << 20).to_string());
        self.0.fetch_max(if long { text.len() } else { 0 }, Relaxed);
        Ok(datafusion::logical_expr::ColumnarValue::Array(text))
    }
}

/// Where rows each say a megabyte, the steps over them are handed as few at
/// a time in a part as in a question answered by one reader: in a peer's
/// part, and in the part that the reader that asked runs in a peer's place,
/// whether or not its own part has such rows.
#[tokio::test(flavor = "multi_thread")]
async fn parts_of_rows_that_say_long_things_are_read_a_few_rows_at_a_time() {
    let dir = std::env::temp_dir().join(format!("siglake-asks-long-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    // The first part is the older file's in one table, and the newer's in the other: one of the two has
    // its long rows in the part that is asked of the peer.
    let mut tables = Vec::new();
    for (table, long) in [("first", "a"), ("second", "b")] {
        let (location, store, mut made) = crate::short::tests::made(&dir, table).await;
        for file in ["a", "b"] {
            let rows = if file == long { crate::short::tests::of_a_long_value(0..2_100) } else { crate::short::tests::records(0, 3_000, "prompt") };
            crate::short::tests::put_as(&store, &mut made, file, &rows, siglake::batch::Shape::Otel, false, &siglake::parquet_out::ParquetOptions::default()).await;
        }
        tables.push((table.to_string(), location));
    }
    // A reader, and the most rows its steps were handed at once.
    let another = || {
        let (engine, most) = (Engine::with_catalog(&tables, &of_streams(4), None).unwrap(), Arc::new(AtomicUsize::new(0)));
        engine.ctx.register_udf(Seen(most.clone()).into());
        (peer(engine), most)
    };
    let asking = |client: Client| {
        let (asker, most) = another();
        asker.engine.asks_parts(Arc::new(Asks::of(vec![("a peer".to_string(), client)], &Peers::of(SECRET.as_bytes()).unwrap(), 0, LONG)));
        (asker, most)
    };
    let (alone, by_itself) = another();
    let mut in_place = 0;
    for (table, _) in &tables {
        let sql = format!("select sum(length(seen(k))) as l, count(*) as n from (select resource_attributes['k'] as k, body from {table}) where concat(k, body) <> 'x'");
        let whole = answered(&alone, &sql).await.0;
        let few = by_itself.swap(0, Relaxed);
        assert!((1..=64).contains(&few), "{few} rows at once: {sql}");
        // A part from the other; and that part lost when its reply had begun.
        let (other, others) = another();
        let (asker, own) = asking(Client::within(takes(&other), None));
        let (rows, stats) = answered(&asker, &sql).await;
        assert!(rows == whole && stats["parts"] == parts(2, "states", 0), "{sql}: {rows:?}, {stats}");
        // One of the two parts has the long rows.
        let (own, others) = (own.load(Relaxed), others.load(Relaxed));
        assert!(own.min(others) == 0 && own.max(others) == few, "{own} rows at once and {others} of the peer's, {few} of a reader alone: {sql}");
        in_place += usize::from(others > 0);
        let (asker, most) = asking(begins_as(&other, true, |columns| vec![columns]));
        let (rows, stats) = answered(&asker, &sql).await;
        assert!(rows == whole && stats["parts"] == parts(2, "states", 1) && stats.get("asked_again_alone").is_none(), "{sql}: {rows:?}, {stats}");
        assert_eq!(most.load(Relaxed), few, "{sql}");
    }
    assert_eq!(in_place, 1);
    std::fs::remove_dir_all(&dir).unwrap();
}
