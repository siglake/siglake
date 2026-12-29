//! A part of a question, asked of a reader as another reader of its
//! deployment would ask it, and held to what [`crate::shared`] says of a
//! reader that answers one. Here the tests ask; a reader that asks is in
//! the tests beside these ([`super::asks`]).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use bytes::Bytes;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use http_body_util::{BodyExt, Full};
use hyper::http::request::Builder;
use hyper::{Method, Request, Response, StatusCode};
use serde_json::{json, Value};
use siglake::tokens::Tokens;

use super::tests::{endpoint, every_thread_of, get, given_back, metric, over_the_wire, post, served, settled};
use super::{handle, Body, Endpoint, Limits};
use crate::door::{Asks, Door, Opens, Shown};
use crate::forms::tests::frames_of;
use crate::forms::PART_ROWS;
use crate::shared::tests::{an_hour_on, asked, asked_at, at, at_three_versions, gave, given, held_to, of_streams, opened, order_of, planned, planned_of, reader, said, sorted, time, uncut, work, Order, GATHERED, ROWS};
use crate::shared::{cut_of, At, Gathering, Kind, Peers, Sent, Share, CUT, PEER, REFUSED, TERMS, WHO};
use crate::{Engine, Within};

/// The instant the tests' parts say their question was asked at, where
/// they do not say: now, as a reader that asks says it of a question it
/// has just taken. A reader holds a part to that
/// ([`Sent::asked_lately`]).
fn when() -> SystemTime {
    SystemTime::now()
}

/// The secret the readers of the tests' deployment were all started with.
pub(super) const SECRET: &str = "what the readers of the tests were all started with";

/// What a part's reply says it is.
const A_PART: &str = "application/vnd.siglake.part";

/// `endpoint`, told that it has peers.
///
/// What it says of a part it says by a status for a minute, however slow
/// the machine of the tests is, and not in a reply that has begun.
pub(super) fn told(endpoint: Arc<Endpoint>) -> Arc<Endpoint> {
    *endpoint.there_told.lock().unwrap() = Some(Duration::from_secs(60));
    endpoint.answers_parts(Arc::new(Peers::of(SECRET.as_bytes()).unwrap()));
    endpoint
}

/// A reader that answers from `engine` and was told that it has peers.
pub(super) fn peer(engine: Engine) -> Arc<Endpoint> {
    told(Endpoint::new(Arc::new(engine), None, true, Limits::default()))
}

/// The request of another reader of the tests' deployment that asks for a
/// part, before it bears anything: what is asked with it is sealed, and the
/// reply opened, by [`begun`].
fn as_a_peer() -> Builder {
    Request::post(WHO)
}

/// `asks`, a part's request as the tests write one, with what it says of
/// its question's asker where it says nothing: that they may read every
/// workspace.
fn said_whole(asks: &str) -> String {
    asks.strip_prefix('{').map_or_else(|| asks.to_string(), |rest| format!(r#"{{"workspaces": null, {rest}"#))
}

/// What `endpoint` replies to another reader of the deployment that asks
/// for the part that `asks` says, as that reader has it once it is opened.
async fn begun(endpoint: &Arc<Endpoint>, request: Builder, asks: &str) -> Response<Body> {
    let sends = |request| {
        let endpoint = endpoint.clone();
        async move { handle(endpoint, request).await.unwrap_or_else(|never| match never {}) }
    };
    crate::door::tests::asked(SECRET.as_bytes(), sends, request, said_whole(asks).into()).await
}

/// What the reader that serves at `at` shows to the one that `door` is of,
/// and the bytes it was asked with.
fn shown_by(at: std::net::SocketAddr, door: &Door) -> (Asks, Shown) {
    let (met, borne) = door.asks();
    let said = over_the_wire(at, format!("GET {WHO} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n{PEER}: {borne}\r\n\r\n"));
    let shown = door.shown(&met, &serde_json::from_str(said.split_once("\r\n\r\n").unwrap().1).unwrap()).expect("a peer");
    (met, shown)
}

/// The same over a wire, of the reader that serves at `at`: the bytes of
/// the request, and what opens the reply. The reader has said which it is
/// by then.
fn sealed_for(at: std::net::SocketAddr, asks: &str) -> (Vec<u8>, Opens) {
    let door = Door::of(SECRET.as_bytes()).unwrap();
    let (met, shown) = shown_by(at, &door);
    let (borne, sealed, opens) = door.seals(&met, &shown, said_whole(asks).as_bytes());
    let head = format!("POST {WHO} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n{PEER}: {borne}\r\ncontent-length: {}\r\n\r\n", sealed.len());
    ([head.into_bytes(), sealed].concat(), opens)
}

/// The head of a request for a part of `long` bytes, or of one that does not
/// say how long it is, which bears what a peer's does.
fn borne_for(at: std::net::SocketAddr, long: Option<usize>) -> String {
    let door = Door::of(SECRET.as_bytes()).unwrap();
    let (met, shown) = shown_by(at, &door);
    let borne = door.sends(&met, &shown, long.unwrap_or(0) as u64);
    let long = long.map_or("transfer-encoding: chunked".to_string(), |long| format!("content-length: {long}"));
    format!("POST {WHO} HTTP/1.1\r\nhost: localhost\r\n{PEER}: {borne}\r\n{long}\r\n\r\n")
}

/// `sent` on a connection of its own, which stays open.
fn sent(at: std::net::SocketAddr, sent: &[u8]) -> std::net::TcpStream {
    let mut asker = std::net::TcpStream::connect(at).unwrap();
    asker.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    std::io::Write::write_all(&mut asker, sent).unwrap();
    asker
}

/// What comes back on `asker` until its connection is closed, of which
/// there is some.
fn told_on(asker: &mut std::net::TcpStream) -> String {
    let mut reply = Vec::new();
    let _ = std::io::Read::read_to_end(asker, &mut reply);
    assert!(!reply.is_empty(), "nothing came, and the connection was not closed on a reply");
    String::from_utf8_lossy(&reply).into_owned()
}

/// Wait until what `/metrics` says as `name` is `value`.
fn comes_to(endpoint: &Endpoint, name: &str, value: u64) {
    let began = Instant::now();
    while metric(endpoint, name) != value {
        assert!(began.elapsed() < Duration::from_secs(20), "{name} is {} and does not come to {value}", metric(endpoint, name));
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// What has come of a reply sent in chunks after its head, `body`: out of
/// the chunks that have come whole, each a length in hexadecimal on a line
/// and as many bytes.
fn unchunked(body: &[u8]) -> Vec<u8> {
    let (mut sent, mut rest) = (Vec::new(), body);
    while let Some(line) = rest.windows(2).position(|end| end == b"\r\n") {
        let Some(length) = std::str::from_utf8(&rest[..line]).ok().and_then(|length| usize::from_str_radix(length.trim(), 16).ok()) else { break };
        let chunk = line + 2;
        if length == 0 || rest.len() < chunk + length + 2 {
            break;
        }
        sent.extend_from_slice(&rest[chunk..chunk + length]);
        rest = &rest[chunk + length + 2..];
    }
    sent
}

/// The body that asks for the part of `sql` that `share` says.
fn body(sql: &str, share: &Value) -> String {
    json!({"query": sql, "share": share}).to_string()
}

/// `share`, with `key` said as `value`.
fn with(share: &Value, key: &str, value: Value) -> Value {
    let mut share = share.clone();
    share.as_object_mut().unwrap().insert(key.to_string(), value);
    share
}

/// What a reader replied: its status, what the reply says it is, and
/// every byte of it. `Err` for a reply that was cut short, and for one of
/// more than `most` bytes, which is not taken to its end.
async fn taken(endpoint: &Arc<Endpoint>, request: Builder, body: &str, most: usize) -> Result<(StatusCode, String, Bytes), String> {
    let of_a_peer = request.uri_ref().is_some_and(|uri| uri.path() == WHO) && request.method_ref() == Some(&Method::POST);
    let response = match of_a_peer {
        true => begun(endpoint, request, body).await,
        false => handle(endpoint.clone(), request.body(Full::new(Bytes::from(body.to_string()))).unwrap()).await.unwrap(),
    };
    let (status, is) = (response.status(), response.headers().get("content-type").unwrap().to_str().unwrap().to_string());
    let (mut reply, mut body) = (Vec::new(), response.into_body());
    while let Some(next) = body.frame().await {
        let Ok(next) = next else { return Err(format!("the reply was cut short after {} bytes", reply.len())) };
        reply.extend_from_slice(&next.into_data().unwrap_or_default());
        if reply.len() > most {
            return Err(format!("{MORE_THAN_HELD}: a reply of more than {most} bytes"));
        }
    }
    Ok((status, is, Bytes::from(reply)))
}

/// What is said of a reply that is not taken to its end for its length.
const MORE_THAN_HELD: &str = "more than is held here";

/// The same, of a reply that is whole whatever its length.
async fn replied(endpoint: &Arc<Endpoint>, request: Builder, body: &str) -> (StatusCode, String, Bytes) {
    taken(endpoint, request, body, usize::MAX).await.unwrap_or_else(|why| panic!("{body}: {why}"))
}

/// A part as it came to the reader that asked for it.
struct Came {
    /// The terms it was planned on, and the words of its cut.
    terms: String,
    cut: String,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    /// How it ended, where its reply says.
    ended: Option<Value>,
}

impl Came {
    fn rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    /// What its last frame says, which it has.
    fn ended(&self) -> &Value {
        self.ended.as_ref().expect("a part's reply says how it ended")
    }
}

/// A part's reply, read as the reader that asked for the part reads it:
/// the frames, the Arrow stream they hold as far as it came, what is said
/// beside its schema, and how the part ended where the reply says.
fn came_of(reply: &[u8]) -> Result<Came, String> {
    let (stream, ended) = frames_of(reply)?;
    let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(stream), None).map_err(|err| err.to_string())?;
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<RecordBatch>, _>>().map_err(|err| err.to_string())?;
    let beside = |key: &str| schema.metadata().get(key).cloned().ok_or_else(|| format!("the reply does not say {key} beside its schema"));
    let ended = ended.map(|ended| serde_json::from_str(&ended).map_err(|err| format!("{err}: {ended}"))).transpose()?;
    Ok(Came { terms: beside(TERMS)?, cut: beside(CUT)?, schema, batches, ended })
}

/// The same, of a reply that is a part's.
fn came(reply: &[u8]) -> Came {
    came_of(reply).unwrap_or_else(|why| panic!("{why}"))
}

/// The part of `sql` that `share` says, which `endpoint` answers.
async fn part(endpoint: &Arc<Endpoint>, sql: &str, share: &Value) -> Came {
    let (status, is, reply) = replied(endpoint, as_a_peer(), &body(sql, share)).await;
    assert_eq!((status, is.as_str()), (StatusCode::OK, A_PART), "{sql}: {}", String::from_utf8_lossy(&reply));
    came(&reply)
}

/// Wait until no place among the long questions is taken at `endpoint`,
/// which is held to. A place is let go of when the task that answers its
/// question lets go of the question: for a reply sent as it is read, a
/// moment after its last bytes were taken ([`settled`]). A test that asks
/// a long one next, of a reader that waits for a place no longer than a
/// moment, waits here first.
pub(super) async fn places_free(endpoint: &Endpoint) {
    let began = Instant::now();
    while endpoint.engine.lanes().places_taken() > 0 && began.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(endpoint.engine.lanes().places_taken(), 0, "a place among the long questions is let go of when its question ends");
}

/// What a reader that gives no answer says: its status, the kind, and
/// the words.
async fn unanswered(endpoint: &Arc<Endpoint>, request: Builder, body: &str) -> (StatusCode, String, String) {
    let (status, is, reply) = replied(endpoint, request, body).await;
    assert_eq!(is, "application/json", "{body}: {status}");
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    (status, reply["kind"].as_str().unwrap().to_string(), reply["error"].as_str().unwrap().to_string())
}

/// The part of `sql` that `share` says, which `endpoint` refuses: the
/// words of the refusal, of a status and a kind of its own.
async fn refused(endpoint: &Arc<Endpoint>, sql: &str, share: &Value) -> String {
    let (status, kind, why) = unanswered(endpoint, as_a_peer(), &body(sql, share)).await;
    assert_eq!((status, kind.as_str()), (StatusCode::CONFLICT, "part"), "{sql}: {why}");
    assert!(why.starts_with(REFUSED), "{sql}: {why}");
    why
}

/// The answer to `sql` in `of` parts, put together as a reader that asks
/// would: its own part, `own`, is planned by `asking`, here; every other
/// part is asked of `peer` and comes as its reply. Each part that came is
/// held to the asking reader's own by its terms and its cut where the
/// parts are put together ([`Gathering`]), and by its columns here. With
/// the answer's rows, as lines in their order, the parts that came.
async fn together(asking: &Engine, peer: &Arc<Endpoint>, sql: &str, of: usize, own: usize, asked: SystemTime, versions: &BTreeMap<String, At>) -> (Vec<String>, Vec<Came>) {
    let share = Share::new(own, of, asked, versions.clone()).unwrap();
    let (question, plan) = planned(asking, sql, Some(&share)).await;
    let cut = cut_of(&question, &plan).unwrap().unwrap_or_else(|| panic!("{sql}: no place to cut"));
    let columns = cut.below().schema();
    let said_of = |schema: &SchemaRef| -> Vec<String> { schema.fields().iter().map(|field| format!("{} {}", field.name(), field.data_type())).collect() };
    let mut gathering = Gathering::of(&share, cut);
    let mut parts = Vec::new();
    for part_of in (0..of).filter(|part| *part != own) {
        let came = part(peer, sql, &said(part_of, of, asked, versions)).await;
        // The columns are the cut's own, each of the type the asking reader's plan has it in.
        assert_eq!(said_of(&came.schema), said_of(&columns), "{sql}: part {part_of}");
        let batches: Vec<RecordBatch> = came.batches.iter().map(|batch| RecordBatch::try_new(columns.clone(), batch.columns().to_vec()).unwrap()).collect();
        let rows: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(&[batches], columns.clone(), None).unwrap();
        gathering.take(part_of, &came.terms, &came.cut, rows).unwrap_or_else(|err| panic!("{sql}: part {part_of}: {err}"));
        parts.push(came);
    }
    (sorted(given(asking, gathering.over().unwrap()).await), parts)
}

/// The answer to `sql` by one reader.
async fn alone(engine: &Engine, sql: &str) -> Vec<String> {
    sorted(given(engine, planned(engine, sql, None).await.1).await)
}

/// Which reader it is, a reader says to one that shows that it is of its
/// deployment, once it is ready to answer, and to nobody else; and shows as
/// much of itself with it.
#[tokio::test]
async fn a_reader_says_which_reader_it_is_to_its_deployment_once_it_is_ready() {
    let door = Door::of(SECRET.as_bytes()).unwrap();
    let who = || {
        let (asks, borne) = door.asks();
        (asks, Request::get(WHO).header(PEER, borne))
    };
    // One that was not told it has peers knows the path no more than any other it does not answer.
    let reader = endpoint(Limits::default());
    for request in [who().1, Request::post(WHO)] {
        let response = handle(reader.clone(), request.body(Full::<Bytes>::default()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    // Told, it says its id and its build, and shows that it has the secret.
    let peers = Arc::new(Peers::of(SECRET.as_bytes()).unwrap());
    reader.answers_parts(peers.clone());
    let (asks, request) = who();
    let (status, is, said) = replied(&reader, request, "").await;
    assert_eq!((status, is.as_str()), (StatusCode::OK, "application/json"));
    let shown = door.shown(&asks, &serde_json::from_slice(&said).unwrap()).expect("a peer");
    assert_eq!((shown.id.as_str(), shown.build.as_str()), (peers.id(), siglake::version::version()));
    // The id is the reader's own: 32 hex digits, which another reader started with the same secret
    // does not have.
    let id = peers.id();
    assert!(id.len() == 32 && id.bytes().all(|digit| digit.is_ascii_hexdigit()) && id != Peers::of(SECRET.as_bytes()).unwrap().id(), "{id}");
    // To a request that shows nothing, one that shows that it has another secret, one that says the
    // secret itself, and one that bears two such headers, it says nothing of itself. Each is counted.
    let other = Door::of(b"what the readers of another deployment were started with").unwrap();
    for request in [Request::get(WHO), Request::get(WHO).header(PEER, other.asks().1), Request::get(WHO).header(PEER, SECRET), who().1.header(PEER, who().1.headers_ref().unwrap()[PEER].clone())] {
        let (status, kind, why) = unanswered(&reader, request, "").await;
        assert_eq!((status, kind.as_str()), (StatusCode::FORBIDDEN, "part"), "{why}");
        assert!(!why.contains(id) && why.contains("--peer-secret"), "{why}");
    }
    assert_eq!(metric(&reader, "siglake_query_parts_refused_without_secret"), 4);
    // A reader that has not read its tables is none to ask for a part yet, and says so until it has.
    let unready = Endpoint::new(Arc::new(Engine::with_catalog(&[], &crate::Options::default(), None).unwrap()), None, false, Limits::default());
    unready.answers_parts(peers.clone());
    let (status, kind, _) = unanswered(&unready, who().1, "").await;
    assert_eq!((status, kind.as_str()), (StatusCode::SERVICE_UNAVAILABLE, "busy"));
    unready.engine.read_tables().await.unwrap();
    assert_eq!(replied(&unready, who().1, "").await.0, StatusCode::OK);
}

/// What a peer was heard to say is answered to nobody who says it again: not
/// which reader this is, and no body is waited for that bears it. Nor is a
/// peer whose clock is another, which is told so. Each is counted.
#[test]
fn whoever_says_again_what_a_peer_said_is_told_nothing_and_has_nothing_read() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-heard-{}", std::process::id()));
    let engine = tokio::runtime::Runtime::new().unwrap().block_on(reader(&dir));
    let asked = told(Endpoint::new(Arc::new(engine), None, true, Limits::default()));
    let (at, questions) = served(asked.clone(), 2);
    let door = Door::of(SECRET.as_bytes()).unwrap();
    let get = |borne: &str| over_the_wire(at, format!("GET {WHO} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n{PEER}: {borne}\r\n\r\n"));
    let over = |said: &str, nth: u64| {
        assert!(said.starts_with("HTTP/1.1 409") && said.contains(r#""kind":"part""#) && said.contains("clocks"), "{said}");
        assert!(!said.contains("with\""), "{said}");
        assert_eq!(metric(&asked, r#"siglake_query_peer_requests_refused{why="over"}"#), nth);
    };
    let borne = door.asks().1;
    assert!(get(&borne).starts_with("HTTP/1.1 200"));
    over(&get(&borne), 1);
    over(&get(&borne), 2);
    for (nth, clock) in [(3, SystemTime::now() - Duration::from_secs(31)), (4, SystemTime::now() + Duration::from_secs(40))] {
        over(&get(&door.asks_at(clock).1), nth);
    }
    // The head of a request that was heard, before its peer's own has come to its end and after: the body it
    // says is not waited for.
    let head = borne_for(at, Some(1 << 20));
    let peers = sent(at, head.as_bytes());
    comes_to(&asked, "siglake_query_peer_requests_bytes", 1 << 20);
    over(&told_on(&mut sent(at, head.as_bytes())), 5);
    drop(peers);
    comes_to(&asked, "siglake_query_peer_requests_bytes", 0);
    over(&told_on(&mut sent(at, head.as_bytes())), 6);
    // Of another length it is nobody's, and what a reader is heard to answer makes none.
    let longer = head.replace(&format!("content-length: {}", 1 << 20), &format!("content-length: {}", (1 << 20) + 1));
    let (met, shown) = shown_by(at, &door);
    let (both, _) = door.sends(&met, &shown, 5).rsplit_once('.').map(|(both, shows)| (both.to_string(), shows.to_string())).unwrap();
    let made_of_it = |shows: &str| format!("POST {WHO} HTTP/1.1\r\nhost: localhost\r\n{PEER}: {both}{shows}\r\ncontent-length: 5\r\n\r\n");
    for head in [longer, made_of_it(""), made_of_it("."), made_of_it(&format!(".{}", borne.split_once('.').unwrap().1))] {
        let began = Instant::now();
        assert!(told_on(&mut sent(at, head.as_bytes())).starts_with("HTTP/1.1 403"), "{head}");
        assert!(began.elapsed() < super::COMES_WITHIN, "it was waited for");
    }
    crate::joined::end(questions, Duration::from_secs(5));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The paths of the API know nothing of parts, whether or not their reader
/// has peers: what `"share"` is told there is what any key is that is not
/// known, in whatever form the answer is asked for.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_is_asked_for_nowhere_but_at_the_readers_own_path() {
    let share = said(0, 2, when(), &BTreeMap::new());
    for reader in [endpoint(Limits::default()), told(endpoint(Limits::default()))] {
        let (status, kind, unknown) = unanswered(&reader, Request::post("/api/v1/sql"), r#"{"query": "select 1", "shard": 2}"#).await;
        assert_eq!((status, kind.as_str()), (StatusCode::BAD_REQUEST, "request"));
        for path in ["/api/v1/sql", "/api/v1/explain"] {
            for request in [Request::post(path), Request::post(path).header(PEER, SECRET), Request::post(path).header(PEER, Door::of(SECRET.as_bytes()).unwrap().asks().1)] {
                let (status, kind, why) = unanswered(&reader, request, &body("select 1", &share)).await;
                assert_eq!((status, kind.as_str(), why.as_str()), (StatusCode::BAD_REQUEST, "request", unknown.replace("shard", "share").as_str()), "{path}");
            }
        }
        // A part's form is none that an answer is asked for in.
        let forms = [
            (None, "application/json"),
            (Some("application/json"), "application/json"),
            (Some("application/x-ndjson"), "application/x-ndjson"),
            (Some("text/csv"), "text/csv; charset=utf-8; header=present"),
            (Some("application/vnd.apache.arrow.stream"), "application/vnd.apache.arrow.stream"),
            (Some("application/vnd.apache.parquet"), "application/vnd.apache.parquet"),
            (Some(A_PART), "application/json"),
        ];
        for (accept, is) in forms {
            let asks = || accept.into_iter().fold(Request::post("/api/v1/sql"), |request, accept| request.header("accept", accept));
            let (status, _, why) = unanswered(&reader, asks(), &body("select 1", &share)).await;
            assert_eq!((status, why.as_str()), (StatusCode::BAD_REQUEST, unknown.replace("shard", "share").as_str()), "{accept:?}");
            let (status, said, reply) = replied(&reader, asks(), r#"{"query": "select 1 as one"}"#).await;
            assert_eq!((status, said.as_str(), reply.is_empty()), (StatusCode::OK, is, false), "{accept:?}");
        }
        assert_eq!(metric(&reader, "siglake_query_parts_refused_without_secret"), 0);
    }
}

/// A part is answered to a request that a reader of the deployment sealed
/// for this one, lately and once, and nothing of any other is looked at.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_is_answered_to_a_reader_of_the_deployment_and_to_nobody_else() {
    let reader = told(endpoint(Limits::default()));
    let asks = said_whole(&body("select 1", &said(0, 2, when(), &BTreeMap::new())));
    let door = Door::of(SECRET.as_bytes()).unwrap();
    // What `door`'s reader sends for what `asks` says, once `reader` has said which it is.
    let sealed = || async {
        let (met, borne) = door.asks();
        let (_, _, said) = replied(&reader, Request::get(WHO).header(PEER, borne), "").await;
        let shown = door.shown(&met, &serde_json::from_slice(&said).unwrap()).unwrap();
        door.seals(&met, &shown, asks.as_bytes())
    };
    let send = |borne: Vec<String>, sealed: Vec<u8>| {
        let reader = reader.clone();
        async move {
            let request = borne.into_iter().fold(Request::post(WHO), |request, borne| request.header(PEER, borne));
            let response = handle(reader, request.body(Full::new(Bytes::from(sealed))).unwrap()).await.unwrap();
            let (status, is) = (response.status(), response.headers()["content-type"].to_str().unwrap().to_string());
            (status, is, response.into_body().collect().await.unwrap().to_bytes())
        }
    };
    let refused = |(status, is, said): (StatusCode, String, Bytes), with: StatusCode| {
        assert_eq!((status, is.as_str()), (with, "application/json"), "{said:?}");
        let said: Value = serde_json::from_slice(&said).unwrap();
        assert_eq!(said["kind"], "part");
    };
    // Sealed for it, the part is taken up: this one is of a question that reads no table, which has no
    // place to cut, and is refused as a part is, in a reply that is sealed.
    let (borne, request, mut opens) = sealed().await;
    let (status, is, said) = send(vec![borne.clone()], request.clone()).await;
    assert_eq!((status, is.as_str()), (StatusCode::CONFLICT, crate::shared::SEALED));
    let mut plain = Vec::new();
    opens.take(b"409", &said, &mut plain).unwrap();
    let said = String::from_utf8(plain).unwrap();
    assert!(opens.whole() && said.contains(REFUSED) && said.contains("no place to cut"), "{said}");
    // Sent again, by whoever heard it, it is not.
    refused(send(vec![borne], request).await, StatusCode::CONFLICT);
    // Nor is what bears nothing, the secret itself, what a reader asks with, or what it bears twice; nor
    // what is not sealed, or was changed, or was sealed for another reader of the deployment.
    let another = told(endpoint(Limits::default()));
    let (borne, request, _) = sealed().await;
    for (borne, request) in [
        (vec![], request.clone()),
        (vec![SECRET.to_string()], request.clone()),
        (vec![SECRET.to_string()], asks.clone().into_bytes()),
        (vec![door.asks().1], request.clone()),
        (vec![borne.clone(), borne.clone()], request.clone()),
        (vec![borne.clone()], asks.clone().into_bytes()),
        (vec![borne.clone()], Vec::new()),
    ] {
        refused(send(borne, request).await, StatusCode::FORBIDDEN);
    }
    let elsewhere = handle(another.clone(), Request::post(WHO).header(PEER, &borne).body(Full::new(Bytes::from(request.clone()))).unwrap()).await.unwrap();
    assert_eq!(elsewhere.status(), StatusCode::FORBIDDEN);
    // None of that was a use of it. What is let in was changed on its way, and none is after it.
    assert_eq!(send(vec![borne], request).await.1, crate::shared::SEALED);
    let (borne, request, _) = sealed().await;
    let mut changed = request.clone();
    changed[9] ^= 1;
    refused(send(vec![borne.clone()], changed).await, StatusCode::FORBIDDEN);
    refused(send(vec![borne], request).await, StatusCode::CONFLICT);
    // A body that does not say how long it is is not taken in.
    let endless = http_body_util::StreamBody::new(futures::stream::pending::<Result<hyper::body::Frame<Bytes>, super::Cut>>());
    let response = tokio::time::timeout(Duration::from_secs(20), handle(reader.clone(), Request::post(WHO).body(endless).unwrap())).await.expect("a body that is not taken in").unwrap();
    assert_eq!(response.status(), StatusCode::LENGTH_REQUIRED);
    // A reader is told once that it has peers: told again, it still answers to the first secret.
    reader.answers_parts(Arc::new(Peers::of(b"what the readers of another deployment were started with").unwrap()));
    assert_eq!(unanswered(&reader, as_a_peer(), &asks).await.0, StatusCode::CONFLICT);
    // Nothing that shows no peer was begun as a question: three parts were, which had no place to cut and
    // are no questions that failed. The rest are counted by themselves, by why.
    settled(&reader).await;
    assert_eq!((metric(&reader, "siglake_query_questions"), metric(&reader, "siglake_query_questions_failed"), metric(&reader, "siglake_query_questions_refused")), (0, 0, 3));
    assert_eq!(metric(&reader, "siglake_query_parts_refused_without_secret"), 7 + 1);
    assert_eq!(["length", "room", "late", "over"].map(|why| metric(&reader, &format!("siglake_query_peer_requests_refused{{why=\"{why}\"}}"))), [1, 0, 0, 2]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_for_a_part_that_is_not_read_is_refused_as_any_body_is() {
    let reader = told(endpoint(Limits::default()));
    let share = said(1, 4, when(), &BTreeMap::new());
    let without = |key: &str| {
        let mut share = share.clone();
        share.as_object_mut().unwrap().remove(key);
        share
    };
    let wrong = [
        json!(4),
        without("part"),
        without("build"),
        with(&share, "parts", json!(4)),
        with(&share, "part", json!(4)),
        with(&share, "of", json!(0)),
        with(&share, "asked_ns", json!("now")),
        with(&share, "versions", json!({"t": 7})),
        // Nothing is said of the lane the whole question is of: each reader tells that from its own part.
        with(&share, "long_by", json!("rows")),
    ];
    for share in wrong {
        let (status, kind, why) = unanswered(&reader, as_a_peer(), &body("select 1", &share)).await;
        assert_eq!((status, kind.as_str()), (StatusCode::BAD_REQUEST, "request"), "{share}: {why}");
        assert!(why.contains(r#""share" is {"part": k, "of": n"#) || why.starts_with("there is no part "), "{share}: {why}");
    }
    // A part is not cut at a count of rows, and says a key that is not known no more than a question does. What
    // its asker may read is said, and said as names: that nothing was said of it is not that they may read
    // everything.
    let of_a_part = |key: &str, value: Value| {
        let mut asks = json!({"query": "select 1", "share": share, "workspaces": null});
        asks[key] = value;
        asks
    };
    let mut unsaid = of_a_part("query", json!("select 1"));
    unsaid.as_object_mut().unwrap().remove("workspaces");
    for asks in [of_a_part("max_rows", json!(10)), of_a_part("shard", json!(2)), of_a_part("workspaces", json!("acme")), of_a_part("workspaces", json!([7])), of_a_part("workspaces", json!(true)), of_a_part("query", json!(4)), unsaid, json!(4)] {
        assert!(super::part_asked(asks.to_string().as_bytes(), &Limits::default()).is_err_and(|why| why.contains("a part is asked for with")), "{asks}");
    }
    let (status, kind, _) = unanswered(&reader, as_a_peer(), &of_a_part("max_rows", json!(10)).to_string()).await;
    assert_eq!((status, kind.as_str()), (StatusCode::BAD_REQUEST, "request"));
    // Its time is its own to say, as any question's.
    let timed = json!({"query": "select 1", "share": share, "timeout_ms": 5000}).to_string();
    assert_eq!(unanswered(&reader, as_a_peer(), &timed).await.0, StatusCode::CONFLICT);
    settled(&reader).await;
    assert_eq!((metric(&reader, "siglake_query_questions"), metric(&reader, "siglake_query_questions_failed")), (0, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_answers_the_part_it_is_sent_and_the_parts_put_together_are_the_answer() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-answered-{}", std::process::id()));
    // Two readers of one table: one is asked the question, and asks the other for parts.
    let asking = reader(&dir).await;
    let peer = peer(opened(&dir, of_streams(4)).await);
    let (table, held) = asked_at(&asking).await;
    let told = BTreeMap::from([(table.clone(), held)]);
    let mut answered = 0;
    for (kind, sql, _) in GATHERED {
        let whole = alone(&asking, sql).await;
        assert!(!whole.is_empty(), "{sql}");
        // Told the version the reader that asks holds, and told none, where the part is planned at the
        // version its reader holds, which here is the same.
        for versions in [&told, &BTreeMap::new()] {
            // Whichever part is the asking reader's own.
            for own in [0, 2] {
                let (answer, parts) = together(&asking, &peer, sql, 3, own, when(), versions).await;
                assert_eq!(answer, whole, "{sql}: asked of the reader of part {own}");
                for came in &parts {
                    // What it says beside its columns: the terms every part of the question was planned on,
                    // which say the version and its list of files, and the cut, which says its kind.
                    assert!(came.terms.starts_with("3 parts; ") && came.terms.contains(&format!("{table}@{held} by ")), "{sql}: {}", came.terms);
                    assert!(came.cut.starts_with(&format!("{kind} ")), "{sql}: {}", came.cut);
                    // And how it ended is the last of its reply: with every row it gave, counted.
                    let ended = came.ended();
                    assert_eq!((ended["row_count"].as_u64(), &ended["truncated"], ended.get("error")), (Some(came.rows() as u64), &json!(false), None), "{sql}: {ended}");
                    assert!(ended["stats"]["elapsed_ms"].as_f64().is_some() && ended["stats"]["planned"]["files"].as_u64().is_some(), "{sql}: {ended}");
                    // What it hands on is put together across its reader's streams first: each of the three
                    // groups once, and of a sort that keeps twenty rows no more than twenty.
                    let most = match kind {
                        Kind::States => 3,
                        Kind::Sorted => 20,
                        Kind::Rows | Kind::Counts => ROWS,
                    };
                    assert!(came.rows() <= most, "{sql}: {} rows", came.rows());
                    answered += 1;
                }
                assert!(parts.iter().all(|came| came.terms == parts[0].terms && came.cut == parts[0].cut), "{sql}");
            }
        }
        // Of two parts, the other reader's has rows, and of the table's rows it has some and not all.
        let (answer, parts) = together(&asking, &peer, sql, 2, 0, when(), &told).await;
        answered += 1;
        assert_eq!(answer, whole, "{sql}: in two parts");
        assert!(parts[0].rows() > 0 && (kind != Kind::Rows || parts[0].rows() < ROWS), "{sql}: {} rows", parts[0].rows());
    }
    // A part's reply is in a part's form whatever its request says it accepts, and over HTTP/1.0 as
    // well, where an answer as CSV or as an Arrow stream is not sent: a part says its end in its
    // last frame, so one that was cut short is told from a whole one where the connection ends both.
    let share = said(1, 2, when(), &told);
    for version in [hyper::Version::HTTP_11, hyper::Version::HTTP_10] {
        for accept in ["application/x-ndjson", "application/vnd.apache.arrow.stream", "text/csv"] {
            let (status, is, reply) = replied(&peer, as_a_peer().version(version).header("accept", accept), &body(GATHERED[1].1, &share)).await;
            assert_eq!((status, is.as_str()), (StatusCode::OK, A_PART), "{version:?} {accept}");
            assert!(came(&reply).rows() > 0 && came(&reply).ended.is_some(), "{version:?} {accept}");
            answered += 1;
        }
    }
    // The same question of the reader's own is still not sent so over HTTP/1.0.
    let (status, kind, _) = unanswered(&peer, Request::post("/api/v1/sql").version(hyper::Version::HTTP_10).header("accept", "text/csv"), &json!({"query": GATHERED[1].1}).to_string()).await;
    assert_eq!((status, kind.as_str()), (StatusCode::BAD_REQUEST, "request"));
    // Each was a question of the reader's, answered.
    settled(&peer).await;
    assert_eq!((metric(&peer, "siglake_query_questions"), metric(&peer, "siglake_query_questions_failed"), metric(&peer, "siglake_query_questions_refused")), (answered, 0, 0));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_is_not_cut_at_the_count_of_rows_an_answer_sent_whole_is_cut_at() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-rows-{}", std::process::id()));
    // A reader that sends no more than five rows of an answer sent whole.
    let peer = told(Endpoint::new(Arc::new(reader(&dir).await), None, true, Limits { rows: Some(5), ..Limits::default() }));
    let sql = GATHERED[0].1;
    let (status, _, reply) = replied(&peer, Request::post("/api/v1/sql"), &json!({"query": sql}).to_string()).await;
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!((status, reply["row_count"].as_u64(), &reply["truncated"]), (StatusCode::OK, Some(5), &json!(true)), "{reply}");
    // A part is every row its plan gives where it is cut: what it leaves out, the answer is without.
    let came = part(&peer, sql, &said(0, 1, when(), &BTreeMap::new())).await;
    assert_eq!((came.rows(), &came.ended()["truncated"]), (ROWS, &json!(false)), "{}", came.ended());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn every_part_of_a_question_sent_has_the_now_it_was_asked_at() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-now-{}", std::process::id()));
    let asking = reader(&dir).await;
    // A reader that lets a question run as long as it takes, and so holds the instant a part's
    // question was asked to no time before its own clock's.
    let peer = told(Endpoint::new(Arc::new(opened(&dir, of_streams(4)).await), None, true, Limits { time: None, ..Limits::default() }));
    // Asked a quarter of an hour after record 1,000's time, whenever the reader that is sent a part
    // plans it: its clock says a time years later.
    let asked = UNIX_EPOCH + Duration::from_nanos(time(1_000) as u64) + Duration::from_secs(900);
    let sql = "select body from logs where timestamp > now() - interval '15 minutes'";
    let since = alone(&asking, &format!("select body from logs where timestamp > {}", at(1_000))).await;
    assert_eq!(since.len(), ROWS - 1_001);
    for own in [0, 1] {
        let (answer, parts) = together(&asking, &peer, sql, 2, own, asked, &BTreeMap::new()).await;
        assert_eq!(answer, since, "asked of the reader of part {own}");
        assert!(parts[0].terms.contains(&format!("asked at {};", time(1_000) + 900_000_000_000)), "{}", parts[0].terms);
    }
    // The one instant that nanoseconds in 64 bits say and that is no date is refused, and is no fault of the reader's.
    let far = with(&said(0, 2, when(), &BTreeMap::new()), "asked_ns", json!(i64::MIN));
    assert!(refused(&peer, sql, &far).await.contains("292 years"));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_asked_by_a_reader_of_another_build_is_refused_before_anything_is_read_for_it() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-build-{}", std::process::id()));
    let peer = peer(reader(&dir).await);
    let before = work(&peer.engine);
    let another = with(&said(0, 2, when(), &BTreeMap::new()), "build", json!("0.0.0 (another)"));
    let why = refused(&peer, GATHERED[1].1, &another).await;
    assert!(why.contains("[0.0.0 (another)]") && why.contains(&format!("[{}]", siglake::version::version())), "{why}");
    // Nothing of the table was asked for it. Nor was the question read at all: one that names a table
    // there is none of, or that is no question, is refused for its build before it is told so.
    assert_eq!(work(&peer.engine), before);
    for sql in ["select count(*) from nowhere group by nothing", "not a question"] {
        refused(&peer, sql, &another).await;
    }
    // Refused, which is counted as that and as nothing else: no question that failed.
    settled(&peer).await;
    assert_eq!((metric(&peer, "siglake_query_questions"), metric(&peer, "siglake_query_questions_failed"), metric(&peer, "siglake_query_questions_refused")), (0, 0, 3));
    // Of this build, the same part is answered.
    assert!(part(&peer, GATHERED[1].1, &said(0, 2, when(), &BTreeMap::new())).await.rows() > 0);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_of_a_question_that_was_not_asked_lately_is_refused_before_anything_is_read_for_it() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-lately-{}", std::process::id()));
    let peer = peer(reader(&dir).await);
    let sql = GATHERED[1].1;
    let (longest, apart) = (Limits::default().time.unwrap(), crate::shared::CLOCKS_APART);
    let asked_at = |asked: SystemTime| said(0, 2, asked, &BTreeMap::new());
    // Asked now, a while ago within what a question may run here, and a little after now, as a
    // reader says whose clock is ahead: answered.
    for asked in [SystemTime::now(), SystemTime::now() - longest / 2, SystemTime::now() + apart / 2] {
        assert!(part(&peer, sql, &asked_at(asked)).await.rows() > 0);
    }
    // Asked longer ago than a question may run here, or further after now than two readers' clocks
    // are apart: refused as a part is, in words that say why.
    let before = work(&peer.engine);
    let long_ago = refused(&peer, sql, &asked_at(SystemTime::now() - longest - apart - Duration::from_secs(1))).await;
    assert!(long_ago.contains("s ago by this reader's clock") && long_ago.contains("may run 300 s here"), "{long_ago}");
    let ahead = refused(&peer, sql, &asked_at(SystemTime::now() + apart + Duration::from_secs(60))).await;
    assert!(ahead.contains("s from now by this reader's clock"), "{ahead}");
    // Nothing of the table was asked for it. Nor was the question read at all: one that names a table
    // there is none of, or that is no question, is refused for its instant before it is told so.
    for sql in ["select count(*) from nowhere group by nothing", "not a question"] {
        refused(&peer, sql, &asked_at(UNIX_EPOCH)).await;
    }
    assert_eq!(work(&peer.engine), before);
    // Refused, which is counted as that and as nothing else: no question that failed.
    settled(&peer).await;
    assert_eq!((metric(&peer, "siglake_query_questions"), metric(&peer, "siglake_query_questions_failed"), metric(&peer, "siglake_query_questions_refused")), (3, 0, 4));
    // A reader that lets a question run as long as it takes holds the instant to no time before
    // now, and still to none after it.
    let untimed = told(Endpoint::new(Arc::new(opened(&dir, of_streams(4)).await), None, true, Limits { time: None, ..Limits::default() }));
    assert!(part(&untimed, sql, &asked_at(UNIX_EPOCH + Duration::from_secs(1))).await.rows() > 0);
    assert!(refused(&untimed, sql, &asked_at(SystemTime::now() + apart + Duration::from_secs(60))).await.contains("s from now by this reader's clock"));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_is_answered_at_the_version_it_is_told_and_refused_where_that_cannot_be() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-told-{}", std::process::id()));
    let ([early, _middle, late], _table, _store) = at_three_versions(&dir).await;
    let (table, at_early) = asked_at(&early).await;
    let at_late = asked_at(&late).await.1;
    assert!(at_early.version < at_late.version);
    // The reader that is asked for parts holds the latest version; the one that asks holds the first.
    let peer = peer(late);
    let told = BTreeMap::from([(table.clone(), at_early)]);
    for (kind, sql, _) in GATHERED {
        let (whole, newest) = (alone(&early, sql).await, alone(&peer.engine, sql).await);
        // The two versions answer otherwise (the few rows a sort keeps may be the same ones).
        assert!(kind == Kind::Sorted || whole != newest, "{sql}");
        for own in [0, 1] {
            let (answer, parts) = together(&early, &peer, sql, 2, own, when(), &told).await;
            assert_eq!(answer, whole, "{sql}: asked of the reader of part {own}");
            assert!(parts[0].terms.contains(&format!("{table}@{at_early} by ")), "{sql}: {}", parts[0].terms);
        }
    }
    settled(&peer).await;
    let answered = metric(&peer, "siglake_query_questions");
    assert_eq!((answered, metric(&peer, "siglake_query_questions_refused")), (8, 0));

    // What this reader does not answer as it was asked is refused with a status of its own, in words
    // that say why, and is no question that failed.
    let sql = GATHERED[1].1;
    let told_at = |at: At| said(0, 2, when(), &BTreeMap::from([(table.clone(), at)]));
    // A version the store has none of.
    let gone = At { version: at_late.version + 5, ..at_late };
    assert!(refused(&peer, sql, &told_at(gone)).await.contains(&format!("the store has no version {}", gone.version)));
    // A version near the last a number says, where one more is none: the store has none of them, and
    // the reader says so of each as of any other, with nothing gone wrong on the way.
    let far = [u64::MAX, u64::MAX - 1, i64::MAX as u64 + 1];
    for version in far {
        let refusal = refused(&peer, sql, &told_at(At { version, ..at_late })).await;
        assert!(refusal.contains(&format!("the store has no version {version}")), "{refusal}");
    }
    // One more than a number says, one below none, and one that is no whole number are no versions:
    // such a request is not read.
    let (as_told, said_at) = (body(sql, &told_at(at_late)), format!("\"version\":{}", at_late.version));
    assert_eq!(as_told.matches(&said_at).count(), 1, "{as_told}");
    for no_version in ["18446744073709551616", "-1", "1.5", "\"7\""] {
        let (status, kind, why) = unanswered(&peer, as_a_peer(), &as_told.replace(&said_at, &format!("\"version\":{no_version}"))).await;
        assert_eq!((status, kind.as_str()), (StatusCode::BAD_REQUEST, "request"), "{no_version}: {why}");
    }
    // Another list of a version's files than this reader's: nothing is asked of the table's files for it.
    let before = work(&peer.engine);
    let other = At { list: at_late.list ^ 1, ..at_late };
    assert!(refused(&peer, sql, &told_at(other)).await.contains("this reader's list of that version is another"));
    assert_eq!(work(&peer.engine), before);
    // A table that is not among those whose versions were told.
    let unnamed = said(0, 2, when(), &BTreeMap::from([("0000000000000000".to_string(), at_late)]));
    assert!(refused(&peer, sql, &unnamed).await.contains("not among the tables whose versions it was asked at"));
    // A plan with no place to cut, whatever keeps it from having one.
    let mut refusals = 3 + far.len() as u64;
    for (sql, why) in uncut() {
        let refusal = refused(&peer, &sql, &said(1, 2, when(), &BTreeMap::new())).await;
        assert!(refusal.contains("no place to cut"), "{sql} ({why}): {refusal}");
        refusals += 1;
    }
    settled(&peer).await;
    assert_eq!((metric(&peer, "siglake_query_questions"), metric(&peer, "siglake_query_questions_failed"), metric(&peer, "siglake_query_questions_refused")), (answered, 0, refusals));
    // What is wrong with the question itself is told as it is of any question.
    let (status, kind, _) = unanswered(&peer, as_a_peer(), &body("select nothing from logs", &said(0, 2, when(), &BTreeMap::new()))).await;
    assert_eq!((status, kind.as_str()), (StatusCode::BAD_REQUEST, "question"));
    let (status, kind, _) = unanswered(&peer, as_a_peer(), &body("select count(*) from nowhere", &said(0, 2, when(), &BTreeMap::new()))).await;
    assert_eq!((status, kind.as_str()), (StatusCode::NOT_FOUND, "table"));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn how_a_part_ended_is_the_last_of_its_reply_whatever_ended_it() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-ended-{}", std::process::id()));
    let peer = peer(reader(&dir).await);
    let sql = GATHERED[1].1;
    let share = said(0, 2, when(), &BTreeMap::new());
    // Answered: its rows, counted.
    let whole = part(&peer, sql, &share).await;
    assert_eq!(whole.ended()["row_count"].as_u64(), Some(whole.rows() as u64));
    assert!(whole.rows() > 0);
    let said_wrong = |came: &Came| (came.ended()["kind"].as_str().map(str::to_string), came.ended().get("row_count").cloned());

    // Its first rows could not be written: the reply has begun, with its schema, and says what went wrong.
    *peer.writing_fails_at.lock().unwrap() = Some(1);
    let failed = part(&peer, sql, &share).await;
    *peer.writing_fails_at.lock().unwrap() = None;
    assert_eq!((failed.rows(), said_wrong(&failed)), (0, (Some("failed".to_string()), None)), "{}", failed.ended());
    assert_eq!((&failed.terms, &failed.cut), (&whole.terms, &whole.cut));

    // The reading ended without a word after its first rows, as one that panics does: so says the reply.
    *peer.reading_ends_after.lock().unwrap() = Some(1);
    let ended = part(&peer, sql, &share).await;
    *peer.reading_ends_after.lock().unwrap() = None;
    assert!(ended.rows() > 0 && ended.rows() <= whole.rows(), "{} rows of {}", ended.rows(), whole.rows());
    assert_eq!(said_wrong(&ended), (Some("failed".to_string()), None), "{}", ended.ended());
    assert!(ended.ended()["error"].as_str().unwrap().contains("ended before the answer did"), "{}", ended.ended());

    // The part's time was over while its rows were being read: the threads that take requests say so.
    // The time is long enough for the first rows on a machine that is busy with other things; the
    // reading then waits it out.
    *peer.reading_waits.lock().unwrap() = Some(("letters", 1));
    let timed = |ms: u64| json!({"query": sql, "share": share, "timeout_ms": ms}).to_string();
    let (status, is, reply) = replied(&peer, as_a_peer(), &timed(1500)).await;
    *peer.reading_waits.lock().unwrap() = None;
    assert_eq!((status, is.as_str()), (StatusCode::OK, A_PART));
    let late = came(&reply);
    assert!(late.rows() > 0 && late.rows() <= whole.rows(), "{} rows of {}", late.rows(), whole.rows());
    assert_eq!(said_wrong(&late), (Some("time".to_string()), None), "{}", late.ended());

    // And before any row. The reply has begun by then, with the part's columns, its terms and its cut:
    // a reader that asks waits for as much of every part before it makes a plan of the answer, and
    // does not wait for a part's first rows, which of an aggregate are the end of its work. So this
    // too is said in the last frame, and not by a status as it is of a question that is no part.
    *peer.reading_waits.lock().unwrap() = Some(("letters", 0));
    let (status, is, reply) = replied(&peer, as_a_peer(), &timed(300)).await;
    *peer.reading_waits.lock().unwrap() = None;
    assert_eq!((status, is.as_str()), (StatusCode::OK, A_PART));
    let none = came(&reply);
    assert_eq!((none.rows(), said_wrong(&none)), (0, (Some("time".to_string()), None)), "{}", none.ended());
    assert_eq!((&none.terms, &none.cut), (&whole.terms, &whole.cut));
    settled(&peer).await;
    assert_eq!((metric(&peer, "siglake_query_questions"), metric(&peer, "siglake_query_questions_failed"), metric(&peer, "siglake_query_questions_out_of_time")), (5, 4, 2));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// How many questions `reader` has counted as ended and as failed, once
/// it has counted `ended` as ended: a question is counted when the task
/// that answers it lets go of it, which for one that was let go of is at
/// the end of that task's turn.
async fn ended_and_failed(reader: &Arc<Endpoint>, ended: u64) -> (u64, u64) {
    let began = Instant::now();
    while metric(reader, "siglake_query_questions") < ended && began.elapsed() < Duration::from_secs(20) {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    settled(reader).await;
    (metric(reader, "siglake_query_questions"), metric(reader, "siglake_query_questions_failed"))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_let_go_of_by_the_reader_that_asked_for_it_is_no_question_that_failed() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-let-go-{}", std::process::id()));
    let plain = peer(reader(&dir).await);
    let sql = GATHERED[1].1;
    let share = said(0, 2, when(), &BTreeMap::new());

    // Let go of when its columns had come and its rows had not: the reader that asked has what it needs
    // of its question, or found the question to be its own, or lost its asker. Ended, and not failed.
    *plain.reading_waits.lock().unwrap() = Some(("letters", 0));
    let response = begun(&plain, as_a_peer(), &body(sql, &share)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut reply = response.into_body();
    assert!(reply.frame().await.is_some_and(|columns| columns.is_ok()));
    assert_eq!(metric(&plain, "siglake_query_questions_under_way"), 1);
    drop(reply);
    assert_eq!(ended_and_failed(&plain, 1).await, (1, 0));

    // A question that is no part, let go of as its rows come, has an asker that went without its answer:
    // it failed, as it did before there were parts.
    *plain.reading_waits.lock().unwrap() = Some(("letters", 1));
    let whole = Request::post("/api/v1/sql").header("accept", "application/x-ndjson").body(Full::new(Bytes::from(json!({"query": sql}).to_string()))).unwrap();
    let response = handle(plain.clone(), whole).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut reply = response.into_body();
    assert!(reply.frame().await.is_some_and(|rows| rows.is_ok()));
    drop(reply);
    *plain.reading_waits.lock().unwrap() = None;
    assert_eq!(ended_and_failed(&plain, 2).await, (2, 1));

    // Let go of before its reply began, as its plan is made. A reader that asks lets go so of every part of
    // a question that the plan of its own part shows to be its own.
    let slow = peer(opened(&dir, of_streams(4)).await);
    *slow.engine.slow_to_begin.lock().unwrap() = Some(Duration::from_millis(500));
    let waiting = tokio::spawn({
        let (slow, asks) = (slow.clone(), body(sql, &share));
        async move { begun(&slow, as_a_peer(), &asks).await }
    });
    let began = Instant::now();
    while metric(&slow, "siglake_query_parts_under_way") == 0 {
        assert!(began.elapsed() < Duration::from_secs(20), "the part did not come to have a place");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    waiting.abort();
    assert!(waiting.await.is_err_and(|ended| ended.is_cancelled()));
    assert_eq!((ended_and_failed(&slow, 1).await, metric(&slow, "siglake_query_questions_refused")), ((1, 0), 0));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A part whose time was over is a question that failed, and stays one
/// though its reply is let go of before its reading has come to end. The
/// threads questions are answered on are all taken when the time is over,
/// so the reading cannot end until the reader that asked has taken the
/// reply to its last frame and closed.
#[test]
fn a_part_out_of_time_is_a_question_that_failed_however_late_its_reading_ends() {
    use std::io::{Read, Write};
    let test = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    // The threads are to be taken while the part still has time. On a machine too busy for that its time is
    // over first, and the reading is ended on a thread that was still free: such a trial says that the part
    // failed, and nothing of a reading that cannot end. It is made again, of a reader of its own.
    for trial in 0.. {
        let dir = std::env::temp_dir().join(format!("siglake-parts-late-{}-{trial}", std::process::id()));
        let peer = peer(test.block_on(reader(&dir)));
        let (at, questions) = served(peer.clone(), 2);
        // Its columns come, and its rows do not.
        *peer.reading_waits.lock().unwrap() = Some(("letters", 0));
        let asks = json!({"query": GATHERED[1].1, "share": said(0, 2, when(), &BTreeMap::new()), "timeout_ms": 500}).to_string();
        let (asks, mut opens) = sealed_for(at, &asks);
        let mut asker = std::net::TcpStream::connect(at).unwrap();
        asker.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        asker.write_all(&asks).unwrap();
        let (mut reply, mut some) = (Vec::new(), [0u8; 4096]);
        while !reply.windows(4).any(|end| end == b"\r\n\r\n") {
            let read = asker.read(&mut some).unwrap();
            assert!(read > 0, "the reply ended before it began: {}", String::from_utf8_lossy(&reply));
            reply.extend_from_slice(&some[..read]);
        }
        // On a machine busier still the part's time is over before its plan is made, and its reply never
        // begins as a part's: it says that the time is over, in the status. Such a trial says nothing
        // either, and is made again.
        if reply.starts_with(b"HTTP/1.1 504") {
            drop(asker);
            *peer.reading_waits.lock().unwrap() = None;
            crate::joined::end(questions, Duration::from_secs(2));
            std::fs::remove_dir_all(&dir).unwrap();
            assert!(trial < 9, "the part's reply did not begin within its time, ten times over");
            continue;
        }
        assert!(reply.starts_with(b"HTTP/1.1 200"), "{}", String::from_utf8_lossy(&reply));
        // The reply has begun. From here no thread is free to end the reading: the time is said to be over,
        // and counted so, before the reading is ended for it, and it was not yet said when both were taken.
        let parts = peer.parts_on.get().unwrap();
        let taken = every_thread_of(parts, parts.metrics().num_workers());
        let in_time = metric(&peer, "siglake_query_questions_out_of_time") == 0;
        asker.read_to_end(&mut reply).unwrap();
        let (head, mut said) = (reply.windows(4).position(|end| end == b"\r\n\r\n").unwrap(), Vec::new());
        opens.take(b"200", &unchunked(&reply[head + 4..]), &mut said).unwrap();
        let said = String::from_utf8_lossy(&said);
        assert!(said.contains(r#""kind":"time""#), "{said}");
        drop(asker);
        if in_time {
            assert_eq!((metric(&peer, "siglake_query_questions"), metric(&peer, "siglake_query_questions_out_of_time")), (0, 1));
        }
        drop(taken);
        assert_eq!(test.block_on(ended_and_failed(&peer, 1)), (1, 1));
        *peer.reading_waits.lock().unwrap() = None;
        crate::joined::end(questions, Duration::from_secs(2));
        std::fs::remove_dir_all(&dir).unwrap();
        if in_time {
            break;
        }
        assert!(trial < 9, "the threads were not taken within a part's time, ten times over");
    }
}

#[test]
fn a_part_may_take_a_little_longer_than_a_question_of_the_readers_own() {
    let (two, more) = (Duration::from_secs(2), crate::shared::PART_OVER);
    let share = said(1, 4, when(), &BTreeMap::new());
    let time_of = |limits: Limits, body: Value| match body.get("share") {
        Some(_) => super::part_asked(said_whole(&body.to_string()).as_bytes(), &limits),
        None => super::asked(body.to_string().as_bytes(), &limits, false),
    }
    .map(|asked| asked.within.time);
    let gives_two = Limits { time: Some(two), ..Limits::default() };
    // Told more than this reader gives, and told nothing: what it gives a question of its own, and
    // the little more, by which the reader of its question is the one to say that the time is over.
    assert_eq!(time_of(gives_two, json!({"query": "select 1", "share": share, "timeout_ms": 60_000})), Ok(Some(two + more)));
    assert_eq!(time_of(gives_two, json!({"query": "select 1", "share": share})), Ok(Some(two + more)));
    // Told less than that: what it is told, which is what its question has left and the little more.
    assert_eq!(time_of(gives_two, json!({"query": "select 1", "share": share, "timeout_ms": 2_900})), Ok(Some(Duration::from_millis(2_900))));
    assert_eq!(time_of(gives_two, json!({"query": "select 1", "share": share, "timeout_ms": 500})), Ok(Some(Duration::from_millis(500))));
    // A question of the reader's own has no more than it had.
    assert_eq!(time_of(gives_two, json!({"query": "select 1", "timeout_ms": 60_000})), Ok(Some(two)));
    assert_eq!(time_of(gives_two, json!({"query": "select 1"})), Ok(Some(two)));
    // And a reader that gives a question as long as it takes gives a part what it is told, or as long.
    let gives_any = Limits { time: None, ..Limits::default() };
    assert_eq!(time_of(gives_any, json!({"query": "select 1", "share": share, "timeout_ms": 60_000})), Ok(Some(Duration::from_secs(60))));
    assert_eq!(time_of(gives_any, json!({"query": "select 1", "share": share})), Ok(None));
}

/// What the asker of a part's question may read is what the reader that
/// asks says, which held the question to its token: the part's plan is held
/// to it, and no token of the asker's is asked for.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_reads_what_its_reader_says_that_its_asker_may() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-token-{}", std::process::id()));
    let engine = reader(&dir).await;
    let path = std::env::temp_dir().join(format!("siglake-parts-tokens-{}.json", std::process::id()));
    std::fs::write(&path, r#"{"tokens": [{"name": "operators", "token": "all of it", "send": ["*"], "ask": ["*"]}]}"#).unwrap();
    let closed = told(Endpoint::new(Arc::new(engine), Some(Arc::new(Tokens::open(&path).unwrap())), true, Limits::default()));
    let (sql, share) = (GATHERED[1].1, said(0, 2, when(), &BTreeMap::new()));
    let of = closed.engine.workspaces_asked(sql).unwrap();
    assert_eq!(of.len(), 1);
    let asks = |workspaces: Value| json!({"query": sql, "share": share, "workspaces": workspaces}).to_string();
    let counted = |closed: &Endpoint| ["siglake_query_questions_refused", "siglake_query_questions", "siglake_query_questions_failed"].map(|name| metric(closed, name));
    for (workspaces, may) in [(json!(null), true), (json!(of), true), (json!(["acme", of.iter().next()]), true), (json!(["*"]), true), (json!(["acme"]), false), (json!([]), false)] {
        settled(&closed).await;
        let before = counted(&closed);
        let (status, is, reply) = replied(&closed, as_a_peer(), &asks(workspaces.clone())).await;
        settled(&closed).await;
        if may {
            assert_eq!((status, is.as_str()), (StatusCode::OK, A_PART), "{workspaces}");
            assert!(came(&reply).rows() > 0);
            assert_eq!(counted(&closed), [before[0], before[1] + 1, before[2]]);
        } else {
            // Refused by the tables that its plan reads, before anything of a part is sent, and counted as a
            // question so refused.
            let said: Value = serde_json::from_slice(&reply).unwrap();
            assert_eq!((status, &said["kind"]), (StatusCode::FORBIDDEN, &json!("token")), "{workspaces}");
            assert!(said["error"].as_str().unwrap().contains(crate::NOT_FOR), "{said}");
            assert_eq!(counted(&closed), [before[0] + 1, before[1], before[2]]);
        }
    }
    // Where the plan's tables are not looked at, nothing else holds a part to it.
    use std::sync::atomic::Ordering::Relaxed;
    closed.engine.plan_unread.store(true, Relaxed);
    assert_eq!(replied(&closed, as_a_peer(), &asks(json!(["acme"]))).await.0, StatusCode::OK);
    closed.engine.plan_unread.store(false, Relaxed);
    // A token is asked of a question as ever, and shows no peer.
    assert_eq!(unanswered(&closed, Request::post("/api/v1/sql"), &json!({"query": sql}).to_string()).await.0, StatusCode::UNAUTHORIZED);
    let with_a_token = Request::get(WHO).header("authorization", "Bearer all of it");
    assert_eq!(unanswered(&closed, with_a_token, "").await.0, StatusCode::FORBIDDEN);
    std::fs::remove_file(&path).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Parts have places of their own beside those of the reader's own askers,
/// whose questions are answered whatever the parts take, as parts are
/// whatever they take. A part more than may be answered at once is told
/// so, and is the business of the reader that asked for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_has_a_place_among_the_parts_answered_at_once_and_takes_none_of_an_askers() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-places-{}", std::process::id()));
    let limits = Limits { at_once: Some(1), parts_at_once: Some(1), ..Limits::default() };
    let reader = told(Endpoint::new(Arc::new(reader(&dir).await), None, true, limits));
    let (sql, share) = (GATHERED[1].1, said(0, 2, when(), &BTreeMap::new()));
    let under_way = |reader: &Endpoint| (metric(reader, "siglake_query_questions_under_way"), metric(reader, "siglake_query_parts_under_way"));
    // A part whose first rows have come, and no more.
    *reader.reading_waits.lock().unwrap() = Some(("letters", 1));
    let response = begun(&reader, as_a_peer(), &body(sql, &share)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut reply = response.into_body();
    for _ in 0..2 {
        assert!(reply.frame().await.is_some_and(|frame| frame.is_ok()));
    }
    // It is among the questions under way, which is what a deployment is scaled on, and among the parts.
    assert_eq!(under_way(&reader), (1, 1));
    // An asker's question has the place there is for one meanwhile; and one more is told to come back.
    let long = r#"{"query": "select sum(value % 7) as n from generate_series(1, 1000000000000)", "timeout_ms": 1500}"#;
    let first = tokio::spawn({
        let reader = reader.clone();
        async move { replied(&reader, Request::post("/api/v1/sql"), long).await.0 }
    });
    while under_way(&reader).0 < 2 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let (status, kind, why) = unanswered(&reader, Request::post("/api/v1/sql"), r#"{"query": "select 1 as one"}"#).await;
    assert_eq!((status, kind.as_str()), (StatusCode::SERVICE_UNAVAILABLE, "busy"), "{why}");
    assert_eq!((metric(&reader, "siglake_query_questions_refused"), metric(&reader, "siglake_query_parts_refused")), (1, 0));
    // One more part is told that there is no place for it: counted as a question told to come back, and as a
    // part that was.
    let response = begun(&reader, as_a_peer(), &body(sql, &share)).await;
    assert_eq!((response.status(), response.headers().get("retry-after").map(|after| after.as_bytes())), (StatusCode::SERVICE_UNAVAILABLE, Some(&b"1"[..])));
    let said: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(said["kind"] == "busy" && said["error"].as_str().unwrap().contains("parts of other readers' questions"), "{said}");
    assert_eq!((metric(&reader, "siglake_query_questions_refused"), metric(&reader, "siglake_query_parts_refused")), (2, 1));
    // The part let go of, its place is free while the asker's question goes on: the next part is answered.
    drop(reply);
    *reader.reading_waits.lock().unwrap() = None;
    let began = Instant::now();
    while under_way(&reader).1 > 0 && began.elapsed() < Duration::from_secs(20) {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(under_way(&reader), (1, 0));
    assert!(part(&reader, sql, &share).await.rows() > 0);
    assert_eq!(first.await.unwrap(), StatusCode::GATEWAY_TIMEOUT);
    settled(&reader).await;
    assert_eq!(under_way(&reader), (0, 0));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_is_of_the_lane_of_the_whole_question_as_its_own_plan_forecasts_it() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-lane-{}", std::process::id()));
    // A reader that holds no question apart, of which a part's reply says what the part's own plan hands its
    // grouping.
    let plain = peer(reader(&dir).await);
    let sql = GATHERED[1].1;
    let own = |came: &Came| {
        let stats = &came.ended()["stats"];
        assert!(stats["planned"]["grouped"] == true && stats.get("long_by").is_none(), "{stats}");
        stats["planned"]["rows"].as_u64().unwrap()
    };
    // A reader that holds a question apart as a long one when a grouping is handed more than so many rows, answers
    // one such at a time, and plans them for one partition.
    let held_apart = |long_rows: u64| {
        let lanes = crate::lanes::Settings { long_rows, at_once: 1, wait: Duration::from_millis(50), partitions: 1, ..crate::lanes::Settings::default() };
        opened(&dir, crate::Options { lanes, ..of_streams(4) })
    };

    // A part is classed by the whole question, and what a reader knows of that is what its part forecasts: its own
    // rows, times the parts. A reader whose count is that many holds the part no longer apart than one row more
    // would be, and a reader whose count is a row less holds it apart: in two parts and in four.
    for of in [2, 4] {
        let share = said(0, of, when(), &BTreeMap::new());
        let rows = own(&part(&plain, sql, &share).await);
        assert!(rows > 0, "part 0 of {of}");
        for (long_rows, long_by) in [(of as u64 * rows, None), (of as u64 * rows - 1, Some("rows"))] {
            let reader = peer(held_apart(long_rows).await);
            let came = part(&reader, sql, &share).await;
            assert_eq!(came.ended()["stats"]["long_by"].as_str(), long_by, "part 0 of {of}, long from {long_rows} rows: {}", came.ended());
        }
    }

    // A reader whose count the whole question's rows are over, and the rows of its part of two are not: the whole
    // question is a long one there, and so is the part, which is in every way the part a reader without lanes
    // gives.
    let share = said(0, 2, when(), &BTreeMap::new());
    let short = part(&plain, sql, &share).await;
    let rows = own(&short);
    assert!((rows as usize) < ROWS);
    let apart = peer(held_apart(rows).await);
    let (status, _, reply) = replied(&apart, Request::post("/api/v1/sql"), &json!({"query": sql}).to_string()).await;
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!((status, reply["stats"]["long_by"].as_str()), (StatusCode::OK, Some("rows")), "{reply}");
    places_free(&apart).await;
    let long = part(&apart, sql, &share).await;
    assert_eq!(long.ended()["stats"]["long_by"].as_str(), Some("rows"), "{}", long.ended());
    assert_eq!((long.rows(), &long.terms, &long.cut), (short.rows(), &short.terms, &short.cut));

    // A part that is long has its plan made again for a long question's partitions, as a whole question has.
    let streams = |reader: &Arc<Endpoint>| {
        let (engine, share) = (reader.engine.clone(), share.clone());
        async move {
            let sent = Sent::of(&share).unwrap();
            let (question, mine) = (engine.lanes.question(), engine.mine());
            // What the plan's scans are left with is counted to the question, as it is where a reader plans one.
            let planned = engine.part_planned_for(asked(&engine, sql).await, &sent, &question, &mine);
            let (plan, _, _) = crate::parquet_io::PLANNED_FOR.scope(question.share().clone(), planned).await.unwrap_or_else(|why| panic!("{why}"));
            (plan.output_partitioning().partition_count(), question.is_long())
        }
    };
    places_free(&apart).await;
    assert_eq!((streams(&plain).await, streams(&apart).await), ((4, false), (1, true)));

    // With the reader's own long question at the only place for one, a long part has the place there is for
    // parts, and gives it back.
    places_free(&apart).await;
    let own_long = apart.engine.rows_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{why}"));
    assert_eq!(apart.engine.lanes().places_taken(), 1);
    assert_eq!(part(&apart, sql, &share).await.rows(), short.rows());
    drop(own_long);
    // And where another part has that, it is told to come back, without a wait: the reader that asked for it
    // waits meanwhile. A part of a question that is not long is answered, as a short question is, and so is
    // a long question of the reader's own.
    places_free(&apart).await;
    let held = apart.engine.part_known(sql, Within::default(), Sent::of(&share).unwrap(), None).await.unwrap_or_else(|why| panic!("{why}"));
    assert_eq!(apart.engine.lanes().places_taken(), 1);
    drop(apart.engine.rows_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{why}")));
    let response = begun(&apart, as_a_peer(), &body(sql, &share)).await;
    assert!(response.status() == StatusCode::SERVICE_UNAVAILABLE && response.headers().contains_key("retry-after"), "{}", response.status());
    let reply: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(reply["kind"] == "long" && reply["error"].as_str().unwrap().contains("none ended in 0 ms"), "{reply}");
    assert!(part(&apart, GATHERED[0].1, &share).await.rows() > 0);
    drop(held);
    places_free(&apart).await;
    assert_eq!(part(&apart, sql, &share).await.rows(), short.rows());
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_said_twice_is_read_as_the_last_of_them_in_the_body_and_in_the_part() {
    let reader = told(endpoint(Limits::default()));
    let share = said(0, 2, when(), &BTreeMap::new());
    // The question itself, said twice: the last is answered.
    let (status, _, reply) = replied(&reader, Request::post("/api/v1/sql"), r#"{"query": "select 1 as one", "query": "select 2 as two"}"#).await;
    let reply: Value = serde_json::from_slice(&reply).unwrap();
    assert_eq!((status, &reply["rows"]), (StatusCode::OK, &json!([{"two": 2}])), "{reply}");
    // The part, said twice in the body: the last is the part asked for. One that is no part's request
    // is not read where another comes after it, and is where it is the last. This question reads no
    // table, so its part is refused as a part is: it was read as one.
    let twice = |first: &Value, second: &Value| format!(r#"{{"query": "select 1", "share": {first}, "share": {second}}}"#);
    let (status, kind, why) = unanswered(&reader, as_a_peer(), &twice(&json!(4), &share)).await;
    assert_eq!((status, kind.as_str()), (StatusCode::CONFLICT, "part"), "{why}");
    let (status, kind, why) = unanswered(&reader, as_a_peer(), &twice(&share, &json!(4))).await;
    assert_eq!((status, kind.as_str()), (StatusCode::BAD_REQUEST, "request"), "{why}");
    // A key of the part's own, said twice: the last. Part 9 of 2 is none, and part 0 is one.
    let said = share.to_string();
    let (first, last) = (format!(r#"{{"part": 9, {}"#, &said[1..]), format!(r#"{}, "part": 9}}"#, &said[..said.len() - 1]));
    let asks = |share: &str| format!(r#"{{"query": "select 1", "share": {share}}}"#);
    let (status, kind, why) = unanswered(&reader, as_a_peer(), &asks(&first)).await;
    assert_eq!((status, kind.as_str()), (StatusCode::CONFLICT, "part"), "{first}: {why}");
    let (status, kind, why) = unanswered(&reader, as_a_peer(), &asks(&last)).await;
    assert_eq!((status, kind.as_str()), (StatusCode::BAD_REQUEST, "request"), "{last}: {why}");
    assert!(why.starts_with("there is no part 9 of 2"), "{why}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_of_no_rows_and_a_part_of_rows_without_columns_are_parts_as_any() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-empty-{}", std::process::id()));
    let peer = peer(reader(&dir).await);
    let share = |part: usize| said(part, 2, when(), &BTreeMap::new());
    // No row of the table is the question's: each part says its columns, its terms and its cut, gives
    // no row, and says that it ended with none. At the cut of rows, and at the first step of an
    // aggregate that groups, which has no group to give.
    let none = [
        "select timestamp_ns, body from logs where service_name = 'svc-9'",
        "select service_name, sum(length(body)) as letters, max(timestamp_ns) as last from logs where service_name = 'svc-9' group by service_name",
    ];
    for sql in none {
        assert!(alone(&peer.engine, sql).await.is_empty(), "{sql}");
        for part_of in [0, 1] {
            let came = part(&peer, sql, &share(part_of)).await;
            assert_eq!((came.rows(), came.ended()["row_count"].as_u64(), came.ended().get("error")), (0, Some(0), None), "{sql}: part {part_of}: {}", came.ended());
            assert!(!came.schema.fields().is_empty() && !came.terms.is_empty() && !came.cut.is_empty(), "{sql}: part {part_of}");
        }
    }
    // Rows without columns, which a question may ask for (`select from`): one reader answers as many
    // as the table has.
    let whole = peer.engine.run("select from logs").await.unwrap_or_else(|why| panic!("{why:#}"));
    assert_eq!((whole.columns.len(), whole.rows), (0, ROWS));
    // Each part of it is rows of no columns, counted: some of the table's rows and not all, and the two
    // parts' rows together are the table's.
    let mut rows = Vec::new();
    for part_of in [0, 1] {
        let came = part(&peer, "select from logs", &share(part_of)).await;
        assert_eq!((came.schema.fields().len(), came.ended()["row_count"].as_u64(), came.ended().get("error")), (0, Some(came.rows() as u64), None), "part {part_of}: {}", came.ended());
        assert!(came.batches.iter().all(|batch| batch.num_columns() == 0));
        rows.push(came.rows());
    }
    assert!(rows.iter().all(|rows| *rows > 0 && *rows < ROWS) && rows.iter().sum::<usize>() == ROWS, "{rows:?}");
    // And of those, none: a part of no rows and of no columns.
    for part_of in [0, 1] {
        let came = part(&peer, "select from logs where service_name = 'svc-9'", &share(part_of)).await;
        assert_eq!((came.rows(), came.schema.fields().len(), came.ended()["row_count"].as_u64(), came.ended().get("error")), (0, 0, Some(0), None), "part {part_of}: {}", came.ended());
    }
    settled(&peer).await;
    assert_eq!((metric(&peer, "siglake_query_questions"), metric(&peer, "siglake_query_questions_failed"), metric(&peer, "siglake_query_questions_refused")), (8, 0, 0));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The file of limits that holds every workspace to one question at
/// once, and where it is.
fn one_at_once(what: &str) -> (std::path::PathBuf, Arc<siglake::limits::Limits>) {
    let path = std::env::temp_dir().join(format!("siglake-parts-limits-{what}-{}.json", std::process::id()));
    std::fs::write(&path, r#"{"default": {"questions_at_once": 1}}"#).unwrap();
    let limits = Arc::new(siglake::limits::Limits::open(&path).unwrap());
    (path, limits)
}

/// The questions under way at `reader` that read the tables of the
/// workspace `default`, which the tests' table is of.
fn placed(reader: &Endpoint) -> u64 {
    reader.served.placed.lock().unwrap().get("default").copied().unwrap_or(0)
}

/// Wait until none is, which is held to: a question gives its
/// workspace's place back when the task that answers it lets go of it,
/// a moment after it is counted as ended.
async fn unplaced(reader: &Endpoint) {
    let began = Instant::now();
    while placed(reader) > 0 && began.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(reader.served.placed.lock().unwrap().is_empty(), "a workspace's place is given back when its question ends");
}

/// A workspace is held to so many questions at once by the reader each was
/// asked of: a part of one takes no place among its workspace's here, waits
/// for none, and keeps none of the workspace's own questions from theirs.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_takes_no_place_among_its_workspaces_questions() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-workspace-{}", std::process::id()));
    let (path, held_to) = one_at_once("workspace");
    let reader = told(Endpoint::held_to(Arc::new(reader(&dir).await), None, true, Limits::default(), Some(held_to)));
    let (sql, share) = (GATHERED[1].1, said(0, 2, when(), &BTreeMap::new()));
    let whole = json!({"query": sql}).to_string();
    // A part whose first rows have come, and no more.
    *reader.reading_waits.lock().unwrap() = Some(("letters", 1));
    let response = begun(&reader, as_a_peer(), &body(sql, &share)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut held = response.into_body();
    for _ in 0..2 {
        assert!(held.frame().await.is_some_and(|frame| frame.is_ok()));
    }
    *reader.reading_waits.lock().unwrap() = None;
    assert_eq!((placed(&reader), metric(&reader, "siglake_query_parts_under_way")), (0, 1));
    // A question of the workspace's own has the workspace's one place meanwhile.
    let (status, _, reply) = replied(&reader, Request::post("/api/v1/sql"), &whole).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&reply));
    drop(held);
    // And with that place taken, by a question that runs as long as it may, a part is answered; another
    // question of the workspace's is told to come back.
    let long = r#"{"query": "select sum(value % 7) as n from generate_series(1, 1000000000000) where value > (select count(*) from logs)", "timeout_ms": 1500}"#;
    let first = tokio::spawn({
        let reader = reader.clone();
        async move { replied(&reader, Request::post("/api/v1/sql"), long).await.0 }
    });
    while placed(&reader) == 0 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(part(&reader, sql, &share).await.rows() > 0);
    assert_eq!(unanswered(&reader, Request::post("/api/v1/sql"), &whole).await.0, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(first.await.unwrap(), StatusCode::GATEWAY_TIMEOUT);
    settled(&reader).await;
    unplaced(&reader).await;
    assert_eq!((metric(&reader, "siglake_query_workspace_questions_refused"), metric(&reader, "siglake_query_parts_for_peers"), metric(&reader, "siglake_query_parts_refused")), (1, 2, 0));
    std::fs::remove_file(&path).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_that_needs_more_than_questions_may_hold_is_given_up_as_a_question_is() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-memory-{}", std::process::id()));
    drop(reader(&dir).await);
    let share = said(0, 2, when(), &BTreeMap::new());
    // A part of a question that counts how many bodies its rows have, and how many traces, holds each
    // of them until its last row is read: the first step of an aggregate of one group gives what it
    // holds at its end, and nothing before. (The first step of one that groups gives what it has when
    // it may hold no more, and goes on; and a count of the values of one column alone, beside a count
    // of the rows, is planned as a grouping by that column.) A part of the question that counts the
    // services holds three names. What each holds at the most, by a reader that holds its questions
    // to nothing and reads in one stream, so that the most is the same each time.
    let (few, apart) = ("select count(distinct service_name) as services, count(*) as n from logs", "select count(distinct body) as bodies, count(distinct trace_id) as traces from logs");
    let unheld = peer(opened(&dir, of_streams(1)).await);
    assert!(part(&unheld, few, &share).await.rows() > 0);
    let little = unheld.engine.questions_memory_peak();
    let whole = part(&unheld, apart, &share).await;
    let most = unheld.engine.questions_memory_peak();
    assert!(whole.rows() > 0 && little > 0 && most > 2 * little, "{little} bytes, and {most}");
    // A reader whose questions may hold less than that together, and more than the other part needs.
    let limit = (little + most) / 2;
    let held = peer(opened(&dir, crate::Options { questions_memory_bytes: limit, ..of_streams(1) }).await);
    assert_eq!(held.engine.questions_memory_limit(), limit);
    assert!(part(&held, few, &share).await.rows() > 0);
    // The part is given up. Its reply had begun, with the part's columns, its terms and its cut, as a
    // part's does once its plan is made: so what went wrong is said in the last frame, and by the
    // kind a question given up for memory has.
    let (status, is, reply) = replied(&held, as_a_peer(), &body(apart, &share)).await;
    assert_eq!((status, is.as_str()), (StatusCode::OK, A_PART));
    let given_up = came(&reply);
    assert_eq!((given_up.rows(), given_up.ended()["kind"].as_str(), given_up.ended().get("row_count")), (0, Some("memory"), None), "{}", given_up.ended());
    assert_eq!((&given_up.terms, &given_up.cut), (&whole.terms, &whole.cut));
    // What it held is given back, and the most the questions held is within what they may.
    let began = Instant::now();
    while held.engine.questions_memory() > 0 {
        assert!(began.elapsed() < Duration::from_secs(20), "{} bytes are held still after a part given up", held.engine.questions_memory());
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(held.engine.questions_memory_peak() <= limit, "{} of {limit}", held.engine.questions_memory_peak());
    // The part that holds little is answered there after it as before it.
    assert!(part(&held, few, &share).await.rows() > 0);
    settled(&held).await;
    let counted = ["siglake_query_questions", "siglake_query_questions_failed", "siglake_query_questions_out_of_memory", "siglake_query_questions_refused"].map(|name| metric(&held, name));
    assert_eq!(counted, [3, 1, 1, 0]);
    // What a part's rows are worked out with is counted to the part's question, as a question's is: that is
    // how the reply above waited for what its part held, and how a part let go of is given no more.
    {
        let sent = Sent::of(&share).unwrap();
        let (question, mine) = (held.engine.lanes.question(), held.engine.mine());
        let planned = held.engine.part_planned_for(asked(&held.engine, few).await, &sent, &question, &mine);
        let (_plan, task, _) = crate::parquet_io::PLANNED_FOR.scope(question.share().clone(), planned).await.unwrap_or_else(|why| panic!("{why}"));
        let step = datafusion::execution::memory_pool::MemoryConsumer::new("a step of a part").register(&task.runtime_env().memory_pool);
        let before = mine.own().held();
        step.grow(1024);
        assert_eq!(mine.own().held(), before + 1024, "what a part's step took was not counted to the part's question");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// How many frames of a part's reply are whole in `came`: the columns are
/// the first, and each batch of rows is one more.
fn frames_come(came: &[u8]) -> usize {
    // A frame is its kind, its length in eight bytes, and as many bytes.
    let (mut frames, mut rest) = (0, came);
    while rest.len() >= 9 {
        let length = u64::from_le_bytes(rest[1..9].try_into().unwrap()) as usize;
        if rest.len() - 9 < length {
            break;
        }
        frames += 1;
        rest = &rest[9 + length..];
    }
    frames
}

/// The reader that asked for a part goes while the part's reply comes: its
/// connection is closed with the part's first rows taken and the rest not
/// read yet. The part's question is ended with that, and gives back all it
/// had: its place among the parts answered at once, and its place among
/// the long ones. Each is the only one this reader has for parts, so the
/// next part is answered only where each was given back.
#[test]
fn a_part_whose_asker_went_while_its_reply_came_gives_back_every_place_it_had() {
    use std::io::{Read, Write};
    let test = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let dir = std::env::temp_dir().join(format!("siglake-parts-went-{}", std::process::id()));
    let (sql, share) = (GATHERED[1].1, said(0, 2, when(), &BTreeMap::new()));
    // What the part's plan hands its grouping, by a reader that holds no question apart.
    let plain = peer(test.block_on(reader(&dir)));
    let short = test.block_on(part(&plain, sql, &share));
    let rows = short.ended()["stats"]["planned"]["rows"].as_u64().unwrap();
    // A reader that answers one part at once, and one long one, which the part is there: the whole question
    // is forecast at twice its rows.
    let lanes = crate::lanes::Settings { long_rows: rows, at_once: 1, wait: Duration::from_millis(50), partitions: 1, ..crate::lanes::Settings::default() };
    let engine = test.block_on(opened(&dir, crate::Options { lanes, ..of_streams(4) }));
    let reader = told(Endpoint::new(Arc::new(engine), None, true, Limits { parts_at_once: Some(1), ..Limits::default() }));
    let (at, questions) = served(reader.clone(), 2);
    let places = |reader: &Endpoint| (metric(reader, "siglake_query_parts_under_way"), reader.engine.lanes().places_taken());
    assert_eq!(places(&reader), (0, 0));

    // Its first rows come, and no more.
    *reader.reading_waits.lock().unwrap() = Some(("letters", 1));
    let asks = body(sql, &share);
    let (sealed, mut opens) = sealed_for(at, &asks);
    let mut asker = std::net::TcpStream::connect(at).unwrap();
    asker.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    asker.write_all(&sealed).unwrap();
    let (mut reply, mut some, mut came, mut taken) = (Vec::new(), [0u8; 4096], Vec::new(), 0);
    loop {
        if let Some(head) = reply.windows(4).position(|end| end == b"\r\n\r\n") {
            let sent = unchunked(&reply[head + 4..]);
            opens.take(b"200", &sent[taken..], &mut came).unwrap();
            taken = sent.len();
        }
        if frames_come(&came) >= 2 {
            break;
        }
        let read = asker.read(&mut some).unwrap();
        assert!(read > 0, "the reply ended before its first rows: {}", String::from_utf8_lossy(&reply));
        reply.extend_from_slice(&some[..read]);
    }
    assert!(reply.starts_with(b"HTTP/1.1 200"), "{}", String::from_utf8_lossy(&reply));
    // The part is under way, with every place it has.
    assert_eq!(places(&reader), (1, 1));
    // While it is, no other part is begun here.
    let (status, kind, why) = test.block_on(unanswered(&reader, as_a_peer(), &asks));
    assert_eq!((status, kind.as_str()), (StatusCode::SERVICE_UNAVAILABLE, "busy"), "{why}");

    // Its asker goes.
    drop(asker);
    // The part is ended, and is no question this reader failed; nothing is under way, and every place
    // is free.
    assert_eq!(test.block_on(ended_and_failed(&reader, 1)), (1, 0));
    test.block_on(places_free(&reader));
    assert_eq!(places(&reader), (0, 0));
    *reader.reading_waits.lock().unwrap() = None;
    // So the next part is answered, whole and as the long one it is.
    let next = test.block_on(part(&reader, sql, &share));
    assert_eq!((next.rows(), next.ended()["stats"]["long_by"].as_str()), (short.rows(), Some("rows")), "{}", next.ended());
    test.block_on(settled(&reader));
    test.block_on(places_free(&reader));
    assert_eq!(places(&reader), (0, 0));
    assert_eq!((metric(&reader, "siglake_query_questions"), metric(&reader, "siglake_query_questions_failed"), metric(&reader, "siglake_query_questions_refused")), (2, 0, 1));
    crate::joined::end(questions, Duration::from_secs(2));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The rows of a part that wait for the reader that asked to take them are
/// counted to the part's question, for as long as they wait: a reader that
/// is slow to take them holds them in the memory of the one that answers.
#[tokio::test(flavor = "multi_thread")]
async fn what_waits_to_be_taken_of_a_parts_reply_is_counted_until_it_is() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-wait-{}", std::process::id()));
    drop(reader(&dir).await);
    let of = async |questions_memory_bytes: usize| peer(opened(&dir, crate::Options { questions_memory_bytes, ..of_streams(1) }).await);
    let (sql, share) = (GATHERED[0].1, said(0, 1, when(), &BTreeMap::new()));
    let asks = body(sql, &share);
    // The frames of its rows, of a reply that is taken as it comes.
    let reader = of(0).await;
    let (_, _, reply) = replied(&reader, as_a_peer(), &asks).await;
    let (mut frames, mut rest) = (Vec::new(), &reply[..]);
    while !rest.is_empty() {
        let whole = 9 + u64::from_le_bytes(rest[1..9].try_into().unwrap()) as usize;
        if rest[0] == PART_ROWS {
            frames.push(whole);
        }
        rest = &rest[whole..];
    }
    // The first is the columns.
    let frames = &frames[1..];
    assert!(frames.len() > 4, "{} frames of rows", frames.len());
    given_back(&reader).await;
    let holds = async |bytes: usize| {
        let began = Instant::now();
        while reader.engine.questions_memory() != bytes && began.elapsed() < Duration::from_secs(20) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(reader.engine.questions_memory(), bytes);
    };
    // What the plan holds, of a part whose first rows do not come: it is made when the columns are said.
    *reader.reading_waits.lock().unwrap() = Some(("severity_text", 0));
    let response = begun(&reader, as_a_peer(), &asks).await;
    let mut waiting = response.into_body();
    waiting.frame().await.unwrap().unwrap();
    let plan = reader.engine.questions_memory();
    drop(waiting);
    *reader.reading_waits.lock().unwrap() = None;
    given_back(&reader).await;
    // Of a reply that is not taken two frames wait, the columns among them, and the next has no place.
    let response = begun(&reader, as_a_peer(), &asks).await;
    holds(plan + frames[0] + frames[1]).await;
    let taken = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(came(&taken).rows(), came(&reply).rows());
    given_back(&reader).await;
    // A part whose question may hold its plan and not what waits is refused as a question is, in its last frame.
    let few = of(plan + frames[0] / 2).await;
    let reply = part(&few, sql, &share).await;
    assert_eq!((reply.rows(), &reply.ended()["kind"]), (0, &json!("memory")), "{}", reply.ended());
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A part whose plan takes a while to make has a reply all the same, which
/// begins and says that its reader is there; and what the part comes to is
/// said in it then, whatever that is.
#[tokio::test(flavor = "multi_thread")]
async fn a_parts_reply_begins_without_waiting_long_and_says_that_its_reader_is_there() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-there-{}", std::process::id()));
    let reader = peer(reader(&dir).await);
    let (sql, share) = (GATHERED[1].1, said(0, 2, when(), &BTreeMap::new()));
    let quick = part(&reader, sql, &share).await;
    let there = |reply: &[u8]| {
        let (mut rest, mut kinds) = (reply, Vec::new());
        while !rest.is_empty() {
            kinds.push(rest[0]);
            rest = &rest[9 + u64::from_le_bytes(rest[1..9].try_into().unwrap()) as usize..];
        }
        kinds
    };
    *reader.there_told.lock().unwrap() = Some(Duration::from_millis(20));
    *reader.engine.slow_to_begin.lock().unwrap() = Some(Duration::from_millis(300));
    let (status, is, reply) = replied(&reader, as_a_peer(), &body(sql, &share)).await;
    assert_eq!((status, is.as_str()), (StatusCode::OK, A_PART));
    // That it is there comes first, more than once, and the part after it.
    let kinds = there(&reply);
    assert!(kinds.starts_with(&[crate::forms::PART_THERE; 3]) && kinds.contains(&crate::forms::PART_ROWS), "{kinds:?}");
    let slow = came(&reply);
    assert_eq!((slow.rows(), &slow.terms, &slow.cut), (quick.rows(), &quick.terms, &quick.cut));
    settled(&reader).await;
    // A part that is refused, for its version and for its question, is refused in the reply that has begun,
    // and counted as one refused by a status is.
    let (table, held) = asked_at(&reader.engine).await;
    let far = said(0, 2, when(), &BTreeMap::from([(table, At { version: held.version + 5, ..held })]));
    let counted = || ["siglake_query_parts_refused", "siglake_query_parts_for_peers"].map(|name| metric(&reader, name));
    for (sql, share, kind, more) in [(sql, &far, "part", [1, 0]), ("select no_such_column from logs", &share, "question", [0, 1])] {
        let before = counted();
        let (status, is, reply) = replied(&reader, as_a_peer(), &body(sql, share)).await;
        assert_eq!((status, is.as_str()), (StatusCode::OK, A_PART), "{sql}");
        let (rows, ended) = frames_of(&reply).unwrap();
        let ended: Value = serde_json::from_str(&ended.expect("how it ended")).unwrap();
        assert!(rows.is_empty() && ended["kind"] == kind && ended["error"].is_string(), "{sql}: {ended}");
        settled(&reader).await;
        assert_eq!(counted(), [before[0] + more[0], before[1] + more[1]], "{sql}");
    }
    // A reader that waits for rows says so for as long as it does.
    *reader.engine.slow_to_begin.lock().unwrap() = None;
    *reader.reading_waits.lock().unwrap() = Some(("letters", 0));
    let mut waits = begun(&reader, as_a_peer(), &body(sql, &share)).await.into_body();
    let mut kinds = Vec::new();
    while kinds.len() < 12 {
        kinds.push(waits.frame().await.unwrap().unwrap().into_data().unwrap()[0]);
    }
    assert_eq!(kinds.iter().filter(|kind| **kind == crate::forms::PART_THERE).count(), 11, "{kinds:?}");
    *reader.reading_waits.lock().unwrap() = None;
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `holds(text)`, which gives its text back once it is let: a step that
/// keeps its thread for as long as the test says, as one does whose work
/// over a batch of rows takes minutes.
#[derive(Debug, Clone, Default)]
struct Holds(Arc<Held>);

#[derive(Debug, Default)]
struct Held {
    /// How many threads are held now, and whether they are let go.
    threads: std::sync::atomic::AtomicUsize,
    let_go: std::sync::atomic::AtomicBool,
}

impl PartialEq for Holds {
    fn eq(&self, other: &Holds) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Holds {}

impl std::hash::Hash for Holds {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for Holds {
    fn name(&self) -> &str {
        "holds"
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        static ANY: std::sync::LazyLock<datafusion::logical_expr::Signature> = std::sync::LazyLock::new(|| datafusion::logical_expr::Signature::any(1, datafusion::logical_expr::Volatility::Immutable));
        &ANY
    }

    fn return_type(&self, of: &[datafusion::arrow::datatypes::DataType]) -> datafusion::error::Result<datafusion::arrow::datatypes::DataType> {
        Ok(of[0].clone())
    }

    fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
        use std::sync::atomic::Ordering::SeqCst;
        self.0.threads.fetch_add(1, SeqCst);
        while !self.0.let_go.load(SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.0.threads.fetch_sub(1, SeqCst);
        Ok(args.args[0].clone())
    }
}

/// A request at the readers' own path may be anybody's until it is opened,
/// whatever it bears. One longer than a part's may be, or that does not say
/// how long it is, is refused by its head: none of it is waited for.
#[test]
fn a_request_for_a_part_is_refused_by_its_length_before_any_of_it_is_read() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-length-{}", std::process::id()));
    let engine = tokio::runtime::Runtime::new().unwrap().block_on(reader(&dir));
    let asked = told(Endpoint::new(Arc::new(engine), None, true, Limits { question_bytes: 1000, ..Limits::default() }));
    let (at, questions) = served(asked.clone(), 2);
    let most = 1000 + super::BESIDE_A_QUESTION;
    for (long, status, nth) in [(Some(most + 1), "413", 1), (Some(usize::MAX >> 1), "413", 2), (None, "411", 3)] {
        let began = Instant::now();
        let said = told_on(&mut sent(at, borne_for(at, long).as_bytes()));
        assert!(said.starts_with(&format!("HTTP/1.1 {status}")), "{long:?}: {said}");
        assert!(began.elapsed() < super::COMES_WITHIN, "{long:?}: it was waited for");
        assert_eq!(metric(&asked, r#"siglake_query_peer_requests_refused{why="length"}"#), nth);
        assert_eq!(metric(&asked, "siglake_query_peer_requests_bytes"), 0);
    }
    // One as long as may be is waited for.
    let waits = sent(at, borne_for(at, Some(most)).as_bytes());
    comes_to(&asked, "siglake_query_peer_requests_bytes", most as u64);
    drop(waits);
    comes_to(&asked, "siglake_query_peer_requests_bytes", 0);
    crate::joined::end(questions, Duration::from_secs(5));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Requests that are coming take the room of what they say they are before
/// any of them is read, and one more than there is room for is refused at
/// once. So whoever begins thousands of them and ends none has the reader
/// hold what it was told and no more. The room of one that ends or is let go
/// of is the next one's.
#[test]
fn requests_for_parts_that_are_coming_hold_no_more_than_they_may() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-room-{}", std::process::id()));
    let engine = tokio::runtime::Runtime::new().unwrap().block_on(reader(&dir));
    let asked = told(Endpoint::new(Arc::new(engine), None, true, Limits { peer_requests_bytes: Some(4 << 20), ..Limits::default() }));
    let (at, questions) = served(asked.clone(), 2);
    let (bytes, refused) = ("siglake_query_peer_requests_bytes", r#"siglake_query_peer_requests_refused{why="room"}"#);
    // Of a mebibyte each and not a byte of it sent: four are let in.
    let mut coming: Vec<_> = (0..4).map(|_| sent(at, borne_for(at, Some(1 << 20)).as_bytes())).collect();
    comes_to(&asked, bytes, 4 << 20);
    for nth in 1..=3 {
        let began = Instant::now();
        let said = told_on(&mut sent(at, borne_for(at, Some(1 << 20)).as_bytes()));
        assert!(said.starts_with("HTTP/1.1 503") && said.contains(r#""kind":"busy""#), "{said}");
        assert!(began.elapsed() < super::COMES_WITHIN, "it was waited for");
        assert_eq!((metric(&asked, bytes), metric(&asked, refused)), (4 << 20, nth));
    }
    // A short one takes no less than its connection does.
    drop(coming.pop());
    comes_to(&asked, bytes, 3 << 20);
    let short = sent(at, borne_for(at, Some(1)).as_bytes());
    comes_to(&asked, bytes, (3 << 20) + super::LEAST_OF_A_REQUEST);
    drop(short);
    comes_to(&asked, bytes, 3 << 20);
    // A peer's is answered in what is left, and its room given back once it is opened, however long it is
    // answered.
    let asks = |sql: &str| sealed_for(at, &body(sql, &said(0, 2, when(), &BTreeMap::new()))).0;
    *asked.engine.slow_to_begin.lock().unwrap() = Some(Duration::from_secs(3));
    let slow = sent(at, &asks(GATHERED[1].1));
    comes_to(&asked, "siglake_query_parts_under_way", 1);
    assert_eq!((metric(&asked, bytes), metric(&asked, "siglake_query_parts_under_way")), (3 << 20, 1));
    *asked.engine.slow_to_begin.lock().unwrap() = None;
    drop(slow);
    let said_to_a_peer = told_on(&mut sent(at, &asks(GATHERED[1].1)));
    assert!(said_to_a_peer.starts_with("HTTP/1.1 200"), "{said_to_a_peer}");
    assert_eq!((metric(&asked, bytes), metric(&asked, refused)), (3 << 20, 3));
    // The reader's own askers have nothing to do with it.
    let own = over_the_wire(at, post("application/json", &json!({"query": GATHERED[1].1}).to_string()));
    assert!(own.starts_with("HTTP/1.1 200"), "{own}");
    drop(coming);
    comes_to(&asked, bytes, 0);
    crate::joined::end(questions, Duration::from_secs(5));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Where the reader is told of less room than one request may need, there is
/// room for one: no question's parts are refused for their length alone.
#[test]
fn there_is_room_for_one_request_for_a_part_however_little_is_told() {
    let served = Arc::new(super::Served::default());
    let most = (Limits::default().question_bytes + super::BESIDE_A_QUESTION) as u64;
    let room = |told: Option<u64>, long: u64| served.room_for(long, super::room_told(told, most as usize));
    let one = room(Some(1), most).expect("room for one");
    assert!(room(Some(1), 1).is_none());
    // And no most is none.
    let others: Vec<_> = (0..100).map(|_| room(None, most).expect("no most")).collect();
    drop((one, others));
    assert!(room(Some(1), most).is_some());
}

/// A request that does not come to its end is let go of when its time is
/// over, with its room; and one whose connection ends before then, at once.
/// Each is counted.
#[test]
fn a_request_for_a_part_has_a_time_to_come_in() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-comes-{}", std::process::id()));
    let engine = tokio::runtime::Runtime::new().unwrap().block_on(reader(&dir));
    let asked = told(Endpoint::new(Arc::new(engine), None, true, Limits::default()));
    *asked.comes_within_told.lock().unwrap() = Some(Duration::from_millis(300));
    let (at, questions) = served(asked.clone(), 2);
    let mut slow = sent(at, borne_for(at, Some(1 << 20)).as_bytes());
    comes_to(&asked, "siglake_query_peer_requests_bytes", 1 << 20);
    // It goes on coming, a byte at a time.
    let mut sends = slow.try_clone().unwrap();
    let drips = std::thread::spawn(move || while std::io::Write::write_all(&mut sends, b"x").is_ok() {
        std::thread::sleep(Duration::from_millis(20));
    });
    let said = told_on(&mut slow);
    assert!(said.starts_with("HTTP/1.1 408"), "{said}");
    drips.join().unwrap();
    comes_to(&asked, "siglake_query_peer_requests_bytes", 0);
    assert_eq!(metric(&asked, r#"siglake_query_peer_requests_refused{why="late"}"#), 1);
    let mut cut = sent(at, borne_for(at, Some(1 << 20)).as_bytes());
    comes_to(&asked, "siglake_query_peer_requests_bytes", 1 << 20);
    std::io::Write::write_all(&mut cut, &[b'x'; 1000]).unwrap();
    cut.shutdown(std::net::Shutdown::Write).unwrap();
    comes_to(&asked, "siglake_query_peer_requests_bytes", 0);
    assert_eq!((metric(&asked, r#"siglake_query_peer_requests_refused{why="ended"}"#), metric(&asked, r#"siglake_query_peer_requests_refused{why="late"}"#)), (1, 1));
    crate::joined::end(questions, Duration::from_secs(5));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Parts of a question whose step keeps its thread for minutes take the
/// threads that parts have at the reader they are asked of, and none of
/// those it answers its own askers with, long questions and others: those
/// are answered meanwhile, by what the parts were reading as well, and what
/// the reader says of itself says which threads are held.
#[test]
fn parts_that_do_not_give_their_threads_back_take_none_of_the_readers_own_askers() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-hold-{}", std::process::id()));
    drop(tokio::runtime::Runtime::new().unwrap().block_on(reader(&dir)));
    for threads_of_parts in [1, 2] {
        // Nothing of the table is read yet, and long questions have a thread of their own.
        let lanes = crate::lanes::Settings { long_rows: 1, threads: 1, ..crate::lanes::Settings::default() };
        let logs = format!("file://{}", dir.join("logs").display());
        let engine = Engine::with_catalog(&[("logs".to_string(), logs)], &crate::Options { lanes, ..of_streams(4) }, None).unwrap();
        let holds = Holds::default();
        engine.ctx.register_udf(holds.clone().into());
        let asked = told(Endpoint::new(Arc::new(engine), None, true, Limits::default()));
        asked.threads_of_parts(threads_of_parts);
        let (at, questions) = served(asked.clone(), 2);
        let held = "select service_name, count(*) as n from logs where holds(body) <> 'x' group by service_name";
        let mut askers = Vec::new();
        for part in 0..2 {
            let (asks, _) = sealed_for(at, &body(held, &said(part, 2, when(), &BTreeMap::new())));
            let mut asker = std::net::TcpStream::connect(at).unwrap();
            std::io::Write::write_all(&mut asker, &asks).unwrap();
            askers.push(asker);
        }
        // Every thread that parts have is held, and no other comes to be.
        let threads = || holds.0.threads.load(std::sync::atomic::Ordering::SeqCst);
        let began = Instant::now();
        while threads() < threads_of_parts && began.elapsed() < Duration::from_secs(20) {
            std::thread::sleep(Duration::from_millis(2));
        }
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(threads(), threads_of_parts);
        // The reader's own askers are answered: a short question and a long one, of the rows the parts read.
        for sql in ["select count(*) as n from logs where body <> 'x'", "select service_name, count(*) as n from logs where body <> 'x' group by service_name"] {
            let reply = over_the_wire(at, post("application/json", &json!({"query": sql, "timeout_ms": 10_000}).to_string()));
            assert!(reply.starts_with("HTTP/1.1 200"), "with {threads_of_parts} threads for parts: {sql}: {reply}");
        }
        assert!(over_the_wire(at, get("/healthz")).starts_with("HTTP/1.1 200"));
        // Those that asked for the parts go, and the parts' threads are held as they were.
        drop(askers);
        let said = over_the_wire(at, get("/metrics"));
        for line in [format!("siglake_query_parts_threads {threads_of_parts}"), "siglake_query_questions_left_at_work 0".into()] {
            assert!(said.lines().any(|said| said == line), "{line} in {said}");
        }
        holds.0.let_go.store(true, std::sync::atomic::Ordering::SeqCst);
        crate::joined::end(questions, Duration::from_secs(5));
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A part is read on the threads its reader answers its own askers with, as
/// they are, whatever threads it is answered on. So a reader that has none of
/// those to give, held as they are by a question of its own, does not say of
/// a part that it is there, nor when it is asked: whoever asked for the part
/// waits no longer than for one that is gone.
#[test]
fn a_reader_whose_own_threads_are_all_held_does_not_say_that_it_is_there() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-held-{}", std::process::id()));
    let engine = tokio::runtime::Runtime::new().unwrap().block_on(reader(&dir));
    let asked = told(Endpoint::new(Arc::new(engine), None, true, Limits::default()));
    asked.threads_of_parts(2);
    *asked.there_told.lock().unwrap() = Some(Duration::from_millis(50));
    let (at, questions) = served(asked.clone(), 2);
    let takes_parts = || {
        let borne = Door::of(SECRET.as_bytes()).unwrap().asks().1;
        over_the_wire(at, format!("GET {WHO}?{} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n{PEER}: {borne}\r\n\r\n", crate::shared::TAKES_PARTS))
    };
    assert!(takes_parts().starts_with("HTTP/1.1 200"));
    let (asks, mut opens) = sealed_for(at, &body(GATHERED[1].1, &said(0, 2, when(), &BTreeMap::new())));
    let (lets_go, held) = std::sync::mpsc::channel::<()>();
    let held = Arc::new(std::sync::Mutex::new(held));
    let (taken, are_taken) = std::sync::mpsc::channel();
    for _ in 0..2 {
        let (held, taken) = (held.clone(), taken.clone());
        questions.spawn(async move {
            taken.send(()).unwrap();
            // Both wait here: one for the word, and one for the other.
            let _ = held.lock().map(|held| held.recv());
        });
    }
    (0..2).for_each(|_| are_taken.recv_timeout(Duration::from_secs(20)).unwrap());
    let said = takes_parts();
    assert!(said.starts_with("HTTP/1.1 503") && said.contains("busy"), "{said}");
    let mut asker = std::net::TcpStream::connect(at).unwrap();
    std::io::Write::write_all(&mut asker, &asks).unwrap();
    asker.set_read_timeout(Some(Duration::from_millis(1500))).unwrap();
    // The head of a reply may come, and nothing of a part.
    let (mut reply, mut some, began) = (Vec::new(), [0u8; 4096], Instant::now());
    let ended = loop {
        match std::io::Read::read(&mut asker, &mut some) {
            Ok(0) => break None,
            // One that goes on saying that it is there is not waited for to end.
            Ok(read) if began.elapsed() < Duration::from_secs(5) => reply.extend_from_slice(&some[..read]),
            Ok(_) => break Some(std::io::ErrorKind::TimedOut),
            Err(none) => break Some(none.kind()),
        }
    };
    assert!(matches!(ended, Some(std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut)), "{ended:?}: {}", String::from_utf8_lossy(&reply));
    assert!(reply.is_empty() || reply.ends_with(b"\r\n\r\n"), "{}", String::from_utf8_lossy(&reply));
    // Given their threads back it answers, the part that was asked for among the rest.
    drop(lets_go);
    asker.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
    std::io::Read::read_to_end(&mut asker, &mut reply).unwrap();
    let (head, mut plain) = (reply.windows(4).position(|end| end == b"\r\n\r\n").unwrap(), Vec::new());
    opens.take(b"200", &unchunked(&reply[head + 4..]), &mut plain).unwrap();
    assert!(came_of(&plain).unwrap().rows() > 0);
    assert!(takes_parts().starts_with("HTTP/1.1 200"));
    crate::joined::end(questions, Duration::from_secs(5));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A part of `sql` asked of `endpoint` and taken whole: with it the bytes
/// of its reply and the seconds from the asking to the reply's end. `Err`
/// says what came in its place, or what of the reply is not a whole part.
async fn asked_for(endpoint: &Arc<Endpoint>, sql: &str, share: &Value, most: usize) -> Result<(Came, usize, f64), String> {
    let began = Instant::now();
    let (status, is, reply) = taken(endpoint, as_a_peer(), &body(sql, share), most).await?;
    if (status, is.as_str()) != (StatusCode::OK, A_PART) {
        return Err(format!("{status}: {}", String::from_utf8_lossy(&reply[..reply.len().min(600)])));
    }
    let came = came_of(&reply)?;
    let seconds = began.elapsed().as_secs_f64();
    match &came.ended {
        Some(ended) if ended.get("error").is_none() && ended["row_count"].as_u64() == Some(came.rows() as u64) => Ok((came, reply.len(), seconds)),
        Some(ended) => Err(format!("{} rows came of a part that ended so: {ended}", came.rows())),
        None => Err(format!("{} rows came of a part whose reply does not say how it ended", came.rows())),
    }
}

/// Questions of a table that is there already, answered in parts as a
/// reader that asks would have them answered: its own part is planned
/// here, every other part is asked of another reader of the table through
/// that reader's handler, as a peer's request, and comes as its reply;
/// what the parts give together is held to what the whole plan gives.
/// READ ONLY: nothing is written to the table, and nothing is registered
/// anywhere. The parts are asked one after another, so the seconds of
/// each are of a part alone on the machine.
///
/// `SIGLAKE_PARTS_TABLE` is the table, as `name=location`, under the name
/// the questions call it by; `SIGLAKE_PARTS_QUESTIONS` a file of them, a
/// JSON list of objects with an `id` and the `sql`; `SIGLAKE_PARTS_ONLY`
/// the ids to ask, where not all; `SIGLAKE_PARTS_OF` the counts of parts
/// each is asked in (2, 4 and 7 unless told). `SIGLAKE_PARTS_OUT` is a
/// file a line of JSON is added to for each question: what came of it
/// (`outcome`: `equal` or `differs` where the parts' answer was held to
/// the whole plan's, `not all held` where it was for some counts and the
/// parts of another were more than the test holds, `no cut` where the
/// plan has no place to cut and the other reader refused its part for
/// that, `the whole plan failed`, `failed`), the whole plan's rows and
/// seconds, and under `sent_<n>`, for each count: whether the answers
/// were the same (no value where the parts were not all held) and how
/// that was told, and of each part asked its rows, the bytes of its
/// reply and its seconds.
///
/// An answer of more rows than `SIGLAKE_PARTS_MOST_ROWS` (200,000) is
/// held by the count of its rows and a sum of them; a whole plan that has
/// not answered within `SIGLAKE_PARTS_MOST_SECONDS` (300) is not held to
/// anything; `SIGLAKE_PARTS_MOST_BYTES` (no most, unless told) is the
/// memory the questions of each reader may hold; and where the replies
/// to the parts of one asking are of more bytes between them than
/// `SIGLAKE_PARTS_MOST_REPLY` (2 GiB), the part that passes it is not
/// taken to its end and that asking is held to nothing: the test holds
/// every part's rows before it puts them together, which no reader that
/// asks would.
///
/// With `SIGLAKE_PARTS_WHOLE_AT`, the location of a table at rest that is
/// the table as it was at an earlier version: the whole plan is of that
/// table, and the parts are of the table itself, each told the earlier
/// version, by two readers that hold a later one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "reads the table SIGLAKE_PARTS_TABLE names"]
async fn the_parts_sent_of_questions_of_a_table_that_is_there_answer_as_the_whole_plan() {
    let named = |name: &str| std::env::var(name).ok().filter(|said| !said.trim().is_empty());
    let table = named("SIGLAKE_PARTS_TABLE").expect("SIGLAKE_PARTS_TABLE: the table, as name=location");
    let (name, location) = table.split_once('=').expect("SIGLAKE_PARTS_TABLE: name=location");
    let questions = std::fs::read_to_string(named("SIGLAKE_PARTS_QUESTIONS").expect("SIGLAKE_PARTS_QUESTIONS: a file of questions")).unwrap();
    let questions: Vec<Value> = serde_json::from_str(&questions).expect("a JSON list of questions");
    let only: Option<Vec<String>> = named("SIGLAKE_PARTS_ONLY").map(|only| only.split(',').map(|id| id.trim().to_string()).collect());
    let counts: Vec<usize> = named("SIGLAKE_PARTS_OF").map_or(vec![2, 4, 7], |counts| counts.split(',').map(|of| of.trim().parse().expect("SIGLAKE_PARTS_OF: counts of parts")).collect());
    let most: usize = named("SIGLAKE_PARTS_MOST_ROWS").map_or(200_000, |most| most.parse().expect("SIGLAKE_PARTS_MOST_ROWS: a count of rows"));
    let within = Duration::from_secs(named("SIGLAKE_PARTS_MOST_SECONDS").map_or(300, |most| most.parse().expect("SIGLAKE_PARTS_MOST_SECONDS: seconds")));
    let bytes: usize = named("SIGLAKE_PARTS_MOST_BYTES").map_or(0, |most| most.parse().expect("SIGLAKE_PARTS_MOST_BYTES: bytes"));
    let most_of_a_reply: usize = named("SIGLAKE_PARTS_MOST_REPLY").map_or(2 << 30, |most| most.parse().expect("SIGLAKE_PARTS_MOST_REPLY: bytes"));
    let mut out = named("SIGLAKE_PARTS_OUT").map(|out| std::fs::OpenOptions::new().create(true).append(true).open(out).unwrap());
    let reader_of = |location: &str| Engine::with_catalog(&[(name.to_string(), location.to_string())], &crate::Options { questions_memory_bytes: bytes, ..crate::Options::default() }, None).unwrap();
    // The reader that is asked the question, and the one it asks for parts: two readers of the one table.
    let asking = reader_of(location);
    let answering = told(Endpoint::new(Arc::new(reader_of(location)), None, true, Limits { time: Some(within * 4), ..Limits::default() }));
    let earlier = named("SIGLAKE_PARTS_WHOLE_AT").map(|location| reader_of(&location));
    let mut differing = Vec::new();
    for question in &questions {
        let (id, sql) = (question["id"].as_str().expect("a question's id"), question["sql"].as_str().expect("a question's sql"));
        if only.as_ref().is_some_and(|only| !only.iter().any(|only| only == id)) {
            continue;
        }
        let mut line = json!({"id": id, "sql": sql, "table": location});
        let ended = async {
            asking.load_named(sql).await.map_err(|err| format!("{err:#}"))?;
            let frame = asking.asked(sql, None).await.map_err(|err| err.to_string())?;
            // The whole plan: the asking reader's own, or the plan of the reader of the table as it was.
            let (of_whole, whole_frame) = match &earlier {
                Some(earlier) => {
                    earlier.load_named(sql).await.map_err(|err| format!("{err:#}"))?;
                    (earlier, earlier.asked(sql, None).await.map_err(|err| err.to_string())?)
                }
                None => (&asking, frame.clone()),
            };
            let (question, whole) = planned_of(&whole_frame, None).await.map_err(|err| err.to_string())?;
            // Every part is asked at the instant the whole plan was, and at the versions the asking
            // reader holds: or, of the table as it was, at the version that one is at.
            let asked_at: SystemTime = whole_frame.clone().into_parts().0.execution_props().query_execution_start_time.map_or_else(SystemTime::now, SystemTime::from);
            let versions = match &earlier {
                Some(earlier) => {
                    let (at, held) = (earlier.tables()[0].1.snapshot().expect("the table as it was, read").0, asking.tables()[0].1.snapshot().expect("the table, read").0);
                    (line["at"], line["held"]) = (at.into(), held.into());
                    // Both readers as readers that answered from that version: a part is planned at
                    // no version earlier than its reader answered from when its question was asked.
                    for reader in [&asking, answering.engine.as_ref()] {
                        reader.tables()[0].1.left_at(at, an_hour_on());
                    }
                    let (table, at) = asking.tables()[0].1.asked_at_version(at).await.map_err(|err| err.to_string())?;
                    BTreeMap::from([(table, at)])
                }
                None => {
                    let first = Share::new(0, 1, asked_at, BTreeMap::new()).map_err(|err| err.to_string())?;
                    planned_of(&frame, Some(&first)).await.map_err(|err| err.to_string())?;
                    first.versions()
                }
            };
            let (order, kept) = order_of(&question);
            let keys = match &order {
                Order::By(keys) => keys.clone(),
                _ => Vec::new(),
            };
            let whole = match gave(whole, of_whole.ctx.task_ctx(), &keys, most, within).await {
                Ok(whole) => whole,
                Err(why) => {
                    line["whole"] = json!({"failed": why});
                    return Ok("the whole plan failed");
                }
            };
            line["whole"] = json!({"rows": whole.rows, "seconds": whole.seconds});
            let (mut same, mut all_held) = (true, true);
            for of in counts.iter().copied() {
                let share = Share::new(0, of, asked_at, versions.clone()).map_err(|err| err.to_string())?;
                let (asked, plan) = planned_of(&frame, Some(&share)).await.map_err(|err| err.to_string())?;
                let Some(cut) = cut_of(&asked, &plan).map_err(|err| err.to_string())? else {
                    // No place to cut here: the other reader finds none either, and says so of a part.
                    let (status, _, reply) = taken(&answering, as_a_peer(), &body(sql, &said(of - 1, of, asked_at, &versions)), most_of_a_reply).await?;
                    let reply = String::from_utf8_lossy(&reply[..reply.len().min(600)]).to_string();
                    line["cut"] = "none".into();
                    return match status == StatusCode::CONFLICT && reply.contains(REFUSED) && reply.contains("no place to cut") {
                        true => Ok("no cut"),
                        false => Err(format!("no place to cut here, and the reader asked for part {} of {of} says {status}: {reply}", of - 1)),
                    };
                };
                (line["cut"], line["reads"]) = (cut.kind().to_string().into(), cut.reads().into());
                let columns = cut.below().schema();
                let mut gathering = Gathering::of(&share, cut);
                let (mut parts, mut how, mut replies) = (Vec::new(), None, 0usize);
                for part in 1..of {
                    let (came, reply, seconds) = match asked_for(&answering, sql, &said(part, of, asked_at, &versions), most_of_a_reply.saturating_sub(replies)).await {
                        Ok(came) => came,
                        Err(why) => {
                            how = Some(format!("part {part}: {why}"));
                            break;
                        }
                    };
                    replies += reply;
                    parts.push(json!({"part": part, "rows": came.rows(), "bytes": reply, "seconds": seconds, "long_by": came.ended()["stats"].get("long_by")}));
                    let batches: Result<Vec<RecordBatch>, _> = came.batches.iter().map(|batch| RecordBatch::try_new(columns.clone(), batch.columns().to_vec())).collect();
                    let put = batches.map_err(|err| err.to_string()).and_then(|batches| {
                        let rows: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(&[batches], columns.clone(), None).map_err(|err| err.to_string())?;
                        gathering.take(part, &came.terms, &came.cut, rows).map_err(|err| err.to_string())
                    });
                    if let Err(why) = put {
                        how = Some(format!("part {part}: {why}"));
                        break;
                    }
                }
                let (held, how, rows, seconds) = match how {
                    // More than the test holds is no word on the answer.
                    Some(how) if how.contains(MORE_THAN_HELD) => (None, how, None, None),
                    Some(how) => (Some(false), how, None, None),
                    None => match gave(gathering.over().map_err(|err| err.to_string())?, asking.ctx.task_ctx(), &keys, most, within * 4).await {
                        Ok(together) => {
                            let (held, how) = held_to(&whole, &together, &order, kept);
                            (Some(held), how, Some(together.rows), Some(together.seconds))
                        }
                        Err(why) => (Some(false), why, None, None),
                    },
                };
                same &= held != Some(false);
                all_held &= held.is_some();
                line[format!("sent_{of}")] = json!({"same": held, "how": how, "rows": rows, "seconds": seconds, "asked": parts});
            }
            Ok::<_, String>(match (same, all_held) {
                (false, _) => "differs",
                (true, false) => "not all held",
                (true, true) => "equal",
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
    assert!(differing.is_empty(), "{} of the questions were not answered in parts that were sent as whole:\n{}", differing.len(), differing.join("\n"));
}

/// Whatever a reader refuses of a question asked of it, it refuses of a
/// part of the question, in the same words and of the same kind; and it is
/// there for the next.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_of_a_question_a_reader_refuses_is_refused_as_the_question_is() {
    let dir = std::env::temp_dir().join(format!("siglake-parts-refused-{}", std::process::id()));
    let peer = peer(reader(&dir).await);
    let share = said(0, 2, when(), &BTreeMap::new());
    let list = |many: usize| (0..many).map(|n| n.to_string()).collect::<Vec<_>>().join(", ");
    let of = |what: String| format!("select service_name, count(distinct trace_id) as n from logs where {what} group by service_name");
    let steps: Vec<String> = (1..=22).map(|n| format!("t{n} as (select struct(a, a) as a from t{})", n - 1)).collect();
    for (sql, status, kind) in [
        ("select from logs where".to_string(), StatusCode::BAD_REQUEST, "question"),
        ("select none_such from logs".to_string(), StatusCode::BAD_REQUEST, "question"),
        ("select count(*) from none_such".to_string(), StatusCode::NOT_FOUND, "table"),
        ("insert into logs select * from logs".to_string(), StatusCode::BAD_REQUEST, "question"),
        ("copy logs to 'file:///tmp/siglake-a-copy-that-is-never-made.parquet'".to_string(), StatusCode::BAD_REQUEST, "question"),
        ("create external table more stored as parquet location 'file:///tmp/'".to_string(), StatusCode::BAD_REQUEST, "question"),
        ("set datafusion.execution.batch_size = 1".to_string(), StatusCode::BAD_REQUEST, "question"),
        // More than is planned: too deep, too long, and what doubles with each step.
        (of(format!("{}severity_number > 0{}", "(".repeat(20_000), ")".repeat(20_000))), StatusCode::BAD_REQUEST, "question"),
        (of(format!("{}true", "not ".repeat(20_000))), StatusCode::BAD_REQUEST, "question"),
        (of(format!("severity_number in ({})", list(40_000))), StatusCode::BAD_REQUEST, "question"),
        (format!("with t0 as (select body as a from logs), {} select count(*) from t22", steps.join(", ")), StatusCode::BAD_REQUEST, "question"),
    ] {
        let said = &sql[..sql.len().min(120)];
        let whole = unanswered(&peer, Request::post("/api/v1/sql"), &json!({"query": sql}).to_string()).await;
        let part = unanswered(&peer, as_a_peer(), &body(&sql, &share)).await;
        assert_eq!((whole.0, whole.1.as_str()), (status, kind), "{said}: {whole:?}");
        assert_eq!(part, whole, "{said}");
    }
    assert!(part(&peer, GATHERED[1].1, &share).await.rows() > 0);
    settled(&peer).await;
    assert_eq!((metric(&peer, "siglake_query_questions_under_way"), peer.engine.questions_memory()), (0, 0));
    std::fs::remove_dir_all(&dir).unwrap();
}
