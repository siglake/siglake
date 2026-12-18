//! The client against a reader made of bytes: replies written by hand to a
//! socket, so that each can be exactly the reply a case is about. What a
//! real reader does is checked against one, on a machine that has one
//! (`scripts/cli_check.sh` of the benchmark rig).

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use siglake_client::ask::{self, Asked, Form, Rows};
use siglake_client::config::Resolved;
use siglake_client::failure::Kind;
use siglake_client::http::Client;
use siglake_client::mcp::{Limits, Server};
use siglake_client::out::Sink;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// What a connection is answered with.
#[derive(Clone)]
struct Canned {
    bytes: Vec<u8>,
    /// Hold the connection open after the bytes, as a reader does that has more to send.
    hold: bool,
}

fn reply(bytes: impl Into<Vec<u8>>) -> Canned {
    Canned { bytes: bytes.into(), hold: false }
}

struct Fake {
    addr: SocketAddr,
    /// The requests as they arrived, a text each.
    seen: Arc<Mutex<Vec<String>>>,
}

impl Fake {
    /// Answer the connections in turn with `replies`, and any after them with the last.
    async fn start(replies: Vec<Canned>) -> Fake {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = seen.clone();
        tokio::spawn(async move {
            let mut turn = 0;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else { break };
                let canned = replies[turn.min(replies.len() - 1)].clone();
                turn += 1;
                let record = record.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buffer = [0u8; 4096];
                    let body_from = loop {
                        let Ok(read) = socket.read(&mut buffer).await else { return };
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&buffer[..read]);
                        if let Some(at) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                            break at + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&request[..body_from]).to_lowercase();
                    let length: usize = head.lines().find_map(|line| line.strip_prefix("content-length:")).map(|length| length.trim().parse().unwrap()).unwrap_or(0);
                    while request.len() < body_from + length {
                        let Ok(read) = socket.read(&mut buffer).await else { return };
                        if read == 0 {
                            return;
                        }
                        request.extend_from_slice(&buffer[..read]);
                    }
                    record.lock().unwrap().push(String::from_utf8_lossy(&request).into_owned());
                    let _ = socket.write_all(&canned.bytes).await;
                    let _ = socket.flush().await;
                    if canned.hold {
                        // Until the asker goes.
                        while matches!(socket.read(&mut buffer).await, Ok(read) if read > 0) {}
                    }
                });
            }
        });
        Fake { addr, seen }
    }

    fn client(&self, token: Option<&str>) -> Client {
        let resolved = Resolved {
            endpoint: format!("http://{}", self.addr),
            token: token.map(str::to_string),
            ca_file: None,
            said_by: "a test".into(),
            token_withheld: None,
            connect_timeout: Duration::from_secs(5),
        };
        Client::new(&resolved).unwrap()
    }

    fn requests(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

fn head(status: &str, content_type: &str, more: &str) -> String {
    format!("HTTP/1.1 {status}\r\ncontent-type: {content_type}\r\n{more}")
}

/// A body sent in chunks, as a reader sends what it reads; `trailers` after
/// it, or the plain end.
fn chunked(status: &str, content_type: &str, parts: &[&str], trailers: &[(&str, &str)]) -> Vec<u8> {
    let mut bytes = head(status, content_type, "transfer-encoding: chunked\r\n").into_bytes();
    if !trailers.is_empty() {
        let names: Vec<&str> = trailers.iter().map(|(name, _)| *name).collect();
        bytes.extend_from_slice(format!("trailer: {}\r\n", names.join(", ")).as_bytes());
    }
    bytes.extend_from_slice(b"\r\n");
    for part in parts {
        bytes.extend_from_slice(format!("{:x}\r\n{part}\r\n", part.len()).as_bytes());
    }
    bytes.extend_from_slice(b"0\r\n");
    for (name, value) in trailers {
        bytes.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
    }
    bytes.extend_from_slice(b"\r\n");
    bytes
}

/// The same with no end: the reader closed the connection in the middle.
fn cut_short(content_type: &str, parts: &[&str]) -> Vec<u8> {
    let mut bytes = head("200 OK", content_type, "transfer-encoding: chunked\r\n\r\n").into_bytes();
    for part in parts {
        bytes.extend_from_slice(format!("{:x}\r\n{part}\r\n", part.len()).as_bytes());
    }
    bytes
}

fn whole(status: &str, content_type: &str, more: &str, body: &str) -> Vec<u8> {
    format!("{}content-length: {}\r\n\r\n{body}", head(status, content_type, more), body.len()).into_bytes()
}

/// A reply sent with its length, of bytes that need not be text.
fn whole_bytes(content_type: &str, body: &[u8]) -> Vec<u8> {
    let mut reply = format!("{}content-length: {}\r\n\r\n", head("200 OK", content_type, ""), body.len()).into_bytes();
    reply.extend_from_slice(body);
    reply
}

const ARROW_END: &[u8] = &[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

fn run<T>(test: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(test)
}

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("siglake-client-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir.join(name)
}

fn asked(max_rows: Option<u64>) -> Asked {
    Asked { query: "select a, b from t".into(), max_rows, timeout: Some(Duration::from_secs(5)) }
}

const CSV: &[&str] = &["a,b\n1,\"two\nlines\"\n", "2,\n"];

#[test]
fn what_a_reader_says_after_a_reply_is_read() {
    run(async {
        let trailers = [("siglake-row-count", "2"), ("siglake-truncated", "true"), ("siglake-stats", "{\"elapsed_ms\":1.5}")];
        let fake = Fake::start(vec![reply(chunked("200 OK", "text/csv", CSV, &trailers))]).await;
        let path = scratch("trailers.csv");
        let mut sink = Sink::file(&path).unwrap();
        let passed = ask::pass(&fake.client(Some("s3cret-token")), &asked(Some(2)), Form::Csv, 0, &mut sink).await.unwrap();
        sink.finish().unwrap();
        assert_eq!((passed.row_count, passed.truncated, passed.stats.as_deref()), (Some(2), Some(true), Some("{\"elapsed_ms\":1.5}")));
        assert_eq!(passed.counted, Some(2), "and the client's own count of the rows agrees");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), CSV.concat(), "the bytes are the reader's");

        let request = fake.requests().remove(0);
        let lower = request.to_lowercase();
        assert!(request.starts_with("POST /api/v1/sql HTTP/1.1\r\n"), "{request}");
        assert!(lower.contains("\r\naccept: text/csv\r\n") && lower.contains("\r\nte: trailers\r\n") && lower.contains("\r\nauthorization: bearer s3cret-token\r\n"), "{request}");
        assert!(lower.contains("\r\ncontent-type: application/json\r\n") && lower.contains("\r\nuser-agent: siglake-client/"), "{request}");
        let body: Value = serde_json::from_str(request.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(body, json!({"query": "select a, b from t", "max_rows": 2, "timeout_ms": 5000}));
    });
}

#[test]
fn a_reply_whose_trailers_were_dropped_on_the_way_says_less_and_no_more() {
    run(async {
        // As through something that passes the body on and not what follows it.
        let fake = Fake::start(vec![reply(chunked("200 OK", "text/csv", CSV, &[]))]).await;
        let path = scratch("no-trailers.csv");
        let mut sink = Sink::file(&path).unwrap();
        let passed = ask::pass(&fake.client(None), &asked(Some(2)), Form::Csv, 0, &mut sink).await.unwrap();
        sink.finish().unwrap();
        assert_eq!((passed.row_count, passed.truncated, passed.stats), (None, None, None), "nothing is made up");
        assert_eq!(passed.counted, Some(2));
        assert!(!fake.requests()[0].to_lowercase().contains("authorization"), "no token, no header");

        // The same sent with its length, as something that holds the whole reply sends it on.
        let fake = Fake::start(vec![reply(whole_bytes("application/vnd.apache.arrow.stream", &[b"ARROW-BYTES", ARROW_END].concat()))]).await;
        let path = scratch("no-trailers.arrow");
        let mut sink = Sink::file(&path).unwrap();
        let passed = ask::pass(&fake.client(None), &asked(None), Form::Arrow, 0, &mut sink).await.unwrap();
        sink.finish().unwrap();
        assert_eq!((passed.row_count, passed.truncated, passed.counted, passed.bytes), (None, None, None, 19));
    });
}

#[test]
fn a_reply_ended_short_and_closed_as_if_whole_is_seen_by_the_forms_own_end() {
    run(async {
        // What something that holds a reply and sends on what it got would
        // make of a reader's reply that ended short: HTTP says it is whole.
        for (name, form, body, whole) in [
            ("hidden.arrow", Form::Arrow, b"ARROW-BYTES-AND-NO-END".to_vec(), false),
            ("hidden-small.arrow", Form::Arrow, b"ARR".to_vec(), false),
            ("hidden.parquet", Form::Parquet, b"PAR1 some row groups and no footer".to_vec(), false),
            ("hidden-other.parquet", Form::Parquet, b"<html>PAR1".to_vec(), false),
            ("hidden.json", Form::Json, b"{\"columns\":[\"a\"],\"rows\":[{\"a\":1},{\"a\"".to_vec(), false),
            ("empty.json", Form::Json, b"".to_vec(), false),
            ("whole.parquet", Form::Parquet, b"PAR1 row groups, a footer PAR1".to_vec(), true),
            ("whole.arrow", Form::Arrow, ARROW_END.to_vec(), true),
            ("whole.json", Form::Json, b"{\"columns\":[\"a\"],\"rows\":[{\"a\":\"}\"}],\"row_count\":1,\"truncated\":false}".to_vec(), true),
            // CSV has no end of its own: what HTTP calls whole is all that can be known.
            ("unknowable.csv", Form::Csv, b"a,b\n1,".to_vec(), true),
        ] {
            let fake = Fake::start(vec![reply(whole_bytes(form.accept(), &body))]).await;
            let path = scratch(name);
            let mut sink = Sink::file(&path).unwrap();
            let passed = ask::pass(&fake.client(None), &asked(None), form, 0, &mut sink).await;
            match passed {
                Ok(_) => assert!(whole, "{name} was taken for whole"),
                Err(failure) => {
                    assert!(!whole, "{name}: {failure:?}");
                    assert_eq!(failure.kind, Kind::Incomplete, "{name}: {failure:?}");
                    drop(sink);
                    assert!(!path.exists(), "{name}");
                }
            }
        }
    });
}

#[test]
fn a_reply_that_ends_short_is_a_failure_and_leaves_no_file() {
    run(async {
        for (name, form, canned) in [
            ("short.csv", Form::Csv, cut_short("text/csv", CSV)),
            ("short.parquet", Form::Parquet, cut_short("application/vnd.apache.parquet", &["PAR1....."])),
            ("short.arrow", Form::Arrow, format!("{}content-length: 100\r\n\r\nonly-this-much", head("200 OK", "application/vnd.apache.arrow.stream", "")).into_bytes()),
            ("short.ndjson", Form::Ndjson, chunked("200 OK", "application/x-ndjson", &["{\"columns\":[\"a\"]}\n", "{\"rows\":[{\"a\":1}]}\n"], &[])),
            ("short.json", Form::Json, cut_short("application/json", &["{\"columns\":[\"a\"],\"row_count\":1,\"truncated\":false,\"rows\":[{\"a\""])),
        ] {
            let fake = Fake::start(vec![reply(canned)]).await;
            let path = scratch(name);
            let mut sink = Sink::file(&path).unwrap();
            let failure = ask::pass(&fake.client(None), &asked(None), form, 0, &mut sink).await.unwrap_err();
            assert_eq!(failure.kind, Kind::Incomplete, "{name}: {failure:?}");
            assert_eq!(failure.kind.code(), 13);
            drop(sink);
            assert!(!path.exists(), "{name}: what was written is not kept as if it were the answer");
            let beside: Vec<_> = std::fs::read_dir(path.parent().unwrap()).unwrap().filter_map(|entry| entry.ok()).filter(|entry| entry.file_name().to_string_lossy().contains(name)).collect();
            assert!(beside.is_empty(), "{name}: nor is the part of it: {beside:?}");
        }
    });
}

#[test]
fn lines_of_json_say_their_own_end() {
    run(async {
        let lines = ["{\"columns\":[\"a\",\"b\"]}\n{\"rows\":[{\"a\":1766286889111324000,\"b\":\"x\"},{\"a\":2}]}\n", "{\"rows\":[{\"b\":\"y\"}]}\n{\"row_count\":3,\"truncated\":true,\"stats\":{\"elapsed_ms\":2.5,\"gets\":3}}\n"];
        let fake = Fake::start(vec![reply(chunked("200 OK", "application/x-ndjson", &lines, &[]))]).await;
        let client = fake.client(None);
        let mut rows = Rows::open(&client, &asked(Some(3)), 0).await.unwrap();
        assert_eq!(rows.columns, ["a", "b"]);
        let first = rows.next().await.unwrap().unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(first[0]["a"].get(), "1766286889111324000", "a number is kept digit for digit");
        assert!(!first[1].contains_key("b"), "no value is no key");
        assert_eq!(rows.next().await.unwrap().unwrap().len(), 1);
        assert!(rows.next().await.unwrap().is_none());
        let end = rows.end().unwrap();
        assert_eq!((end.row_count, end.truncated, end.stats.as_deref()), (3, true, Some("{\"elapsed_ms\":2.5,\"gets\":3}")));
        assert!(fake.requests()[0].to_lowercase().contains("\r\naccept: application/x-ndjson\r\n"));
        assert!(!fake.requests()[0].to_lowercase().contains("\r\nte:"), "this form needs nothing said after it");

        // The same passed through says the same.
        let fake = Fake::start(vec![reply(chunked("200 OK", "application/x-ndjson", &lines, &[]))]).await;
        let path = scratch("lines.ndjson");
        let mut sink = Sink::file(&path).unwrap();
        let passed = ask::pass(&fake.client(None), &asked(Some(3)), Form::Ndjson, 0, &mut sink).await.unwrap();
        sink.finish().unwrap();
        assert_eq!((passed.row_count, passed.truncated), (Some(3), Some(true)));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), lines.concat());

        // A question the reader gave up after its first rows: its last line says so.
        let failed = ["{\"columns\":[\"a\"]}\n{\"rows\":[{\"a\":1}]}\n", "{\"error\":\"the question ran for 2 s, as long as it may\",\"kind\":\"time\"}\n"];
        let fake = Fake::start(vec![reply(chunked("200 OK", "application/x-ndjson", &failed, &[]))]).await;
        let client = fake.client(None);
        let mut rows = Rows::open(&client, &asked(None), 0).await.unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().len(), 1);
        let failure = rows.next().await.unwrap_err();
        assert_eq!((failure.kind, failure.message.as_str()), (Kind::Time, "the question ran for 2 s, as long as it may"));
        assert!(failure.hint.unwrap().contains("after sending 1 rows"));
        let fake = Fake::start(vec![reply(chunked("200 OK", "application/x-ndjson", &failed, &[]))]).await;
        let mut sink = Sink::file(&scratch("failed.ndjson")).unwrap();
        assert_eq!(ask::pass(&fake.client(None), &asked(None), Form::Ndjson, 0, &mut sink).await.unwrap_err().kind, Kind::Time);
    });
}

#[test]
fn a_whole_json_answer_says_whether_it_was_cut() {
    run(async {
        let body = "{\"columns\":[\"a\"],\"row_count\":2,\"truncated\":true,\"stats\":{\"elapsed_ms\":1.0},\"rows\":[{\"a\":\"\\\"truncated\\\":false\"},{\"a\":2}]}";
        let fake = Fake::start(vec![reply(whole("200 OK", "application/json", "", body))]).await;
        let path = scratch("whole.json");
        let mut sink = Sink::file(&path).unwrap();
        let passed = ask::pass(&fake.client(None), &asked(None), Form::Json, 0, &mut sink).await.unwrap();
        sink.finish().unwrap();
        assert_eq!((passed.row_count, passed.truncated), (Some(2), Some(true)));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), body);
    });
}

#[test]
fn a_readers_words_are_shown_and_nobody_elses() {
    run(async {
        let said = "{\"error\":\"Schema error: No field named nope. Valid fields are a, b.\",\"kind\":\"question\"}";
        let fake = Fake::start(vec![reply(whole("400 Bad Request", "application/json", "", said))]).await;
        let mut sink = Sink::file(&scratch("refused.csv")).unwrap();
        let failure = ask::pass(&fake.client(None), &asked(None), Form::Csv, 0, &mut sink).await.unwrap_err();
        assert_eq!((failure.kind, failure.status, failure.kind.code()), (Kind::Question, Some(400), 3));
        assert_eq!(failure.message, "Schema error: No field named nope. Valid fields are a, b.");

        // Something in front of the reader answered in its place.
        for (status, content_type, body) in [
            ("502 Bad Gateway", "text/html", "<html><body>upstream SECRET-INTERNAL-NAME failed</body></html>"),
            ("404 Not Found", "application/json", "{\"message\":\"no route SECRET-INTERNAL-NAME\"}"),
            ("200 OK", "text/html", "<html>SECRET-INTERNAL-NAME sign in</html>"),
        ] {
            let fake = Fake::start(vec![reply(whole(status, content_type, "", body))]).await;
            let mut sink = Sink::file(&scratch("not-a-reader.csv")).unwrap();
            let failure = ask::pass(&fake.client(None), &asked(None), Form::Csv, 0, &mut sink).await.unwrap_err();
            assert_eq!((failure.kind, failure.kind.code()), (Kind::Reply, 15), "{status}");
            assert!(!failure.to_json().contains("SECRET-INTERNAL-NAME") && !failure.to_text().contains("SECRET-INTERNAL-NAME"), "{status}: {}", failure.to_json());
        }

        // A kind a later reader may say, which this release does not know.
        let fake = Fake::start(vec![reply(whole("429 Too Many Requests", "application/json", "", "{\"error\":\"this token has asked enough for now\",\"kind\":\"quota\"}"))]).await;
        let failure = ask::tables(&fake.client(None), 0).await.unwrap_err();
        assert_eq!((failure.kind, failure.reader_kind.as_deref(), failure.status), (Kind::Failed, Some("quota"), Some(429)));
        assert!(failure.to_json().contains("\"reader_kind\":\"quota\""), "{}", failure.to_json());

        // Each of the reader's kinds, by the status it goes with.
        for (status, word, kind, code) in [
            ("400 Bad Request", "request", Kind::Request, 5),
            ("401 Unauthorized", "token", Kind::Token, 4),
            ("403 Forbidden", "token", Kind::Token, 4),
            ("413 Payload Too Large", "size", Kind::Size, 6),
            ("504 Gateway Timeout", "time", Kind::Time, 7),
            ("507 Insufficient Storage", "memory", Kind::Memory, 9),
            ("500 Internal Server Error", "failed", Kind::Failed, 1),
        ] {
            let fake = Fake::start(vec![reply(whole(status, "application/json", "", &format!("{{\"error\":\"words\",\"kind\":\"{word}\"}}")))]).await;
            let failure = ask::explain(&fake.client(None), &asked(None), 0).await.unwrap_err();
            assert_eq!((failure.kind, failure.kind.code(), failure.message.as_str()), (kind, code, "words"), "{status}");
            if status.starts_with("401") {
                assert!(failure.hint.unwrap().contains("no token was sent"));
            }
        }
    });
}

#[test]
fn a_reader_that_says_to_ask_again_is_asked_again() {
    run(async {
        for (word, kind, code) in [("busy", Kind::Busy, 8), ("catalog", Kind::Catalog, 10), ("store", Kind::Store, 11)] {
            let again = reply(whole("503 Service Unavailable", "application/json", "retry-after: 1\r\n", &format!("{{\"error\":\"come back\",\"kind\":\"{word}\"}}")));
            let answer = reply(whole("200 OK", "application/json", "", "{\"tables\":[{\"name\":\"acme.logs\",\"workspace\":\"acme\",\"table\":\"logs\"}]}"));

            let fake = Fake::start(vec![again.clone(), answer.clone()]).await;
            let failure = ask::tables(&fake.client(None), 0).await.unwrap_err();
            assert_eq!((failure.kind, failure.kind.code(), failure.retry_after, failure.status), (kind, code, Some(1), Some(503)));
            assert_eq!(fake.requests().len(), 1);

            let fake = Fake::start(vec![again, answer]).await;
            let began = std::time::Instant::now();
            let (tables, _) = ask::tables(&fake.client(None), 2).await.unwrap();
            assert_eq!(tables[0].name, "acme.logs");
            assert_eq!(fake.requests().len(), 2);
            assert!(began.elapsed() >= Duration::from_millis(900), "after the time the reader named");
        }
    });
}

#[test]
fn nothing_there_and_something_that_is_not_http() {
    run(async {
        // A port nothing listens on.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let resolved = Resolved { endpoint: format!("http://{addr}"), token: None, ca_file: None, said_by: "a test".into(), token_withheld: None, connect_timeout: Duration::from_secs(2) };
        let failure = ask::tables(&Client::new(&resolved).unwrap(), 0).await.unwrap_err();
        assert_eq!((failure.kind, failure.kind.code()), (Kind::Connect, 12));
        assert!(failure.hint.unwrap().contains("a test"));

        let fake = Fake::start(vec![reply("SSH-2.0-OpenSSH_9.6\r\n")]).await;
        let failure = ask::tables(&fake.client(None), 0).await.unwrap_err();
        assert!(matches!(failure.kind, Kind::Reply | Kind::Incomplete), "{failure:?}");

        let fake = Fake::start(vec![reply("")]).await;
        let failure = ask::tables(&fake.client(None), 0).await.unwrap_err();
        assert_eq!(failure.kind, Kind::Incomplete, "{failure:?}");
    });
}

#[test]
fn readiness_and_the_release_are_read_where_a_reader_says_them() {
    run(async {
        let fake = Fake::start(vec![reply(whole("200 OK", "text/plain", "", "ok\n"))]).await;
        assert_eq!(ask::ready(&fake.client(None)).await.unwrap(), Ok(()));
        let fake = Fake::start(vec![reply(whole("503 Service Unavailable", "text/plain", "", "reading the tables, or waiting for the catalog\n"))]).await;
        assert_eq!(ask::ready(&fake.client(None)).await.unwrap(), Err("reading the tables, or waiting for the catalog".to_string()));
        let fake = Fake::start(vec![reply(whole("200 OK", "text/html", "", "<html>ok</html>"))]).await;
        assert_eq!(ask::ready(&fake.client(None)).await.unwrap_err().kind, Kind::Reply);

        let metrics = "# TYPE siglake_query_build_info gauge\nsiglake_query_build_info{version=\"1.0.1\",commit=\"d228566\"} 1\nsiglake_query_questions 4\n";
        let fake = Fake::start(vec![reply(whole("200 OK", "text/plain", "", metrics))]).await;
        assert_eq!(ask::release(&fake.client(None)).await, Some(("1.0.1".to_string(), Some("d228566".to_string()))));
        let fake = Fake::start(vec![reply(whole("200 OK", "text/plain", "", "siglake_query_build_info{version=\"1.0.0\",commit=\"\"} 1\n"))]).await;
        assert_eq!(ask::release(&fake.client(None)).await, Some(("1.0.0".to_string(), None)));
        let fake = Fake::start(vec![reply(whole("200 OK", "text/plain", "", "up 1\n"))]).await;
        assert_eq!(ask::release(&fake.client(None)).await, None);
    });
}

fn call(id: u64, name: &str, arguments: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {"name": name, "arguments": arguments}})
}

/// A tool's result: what it said, as the text and as the structured content.
async fn called(server: &Server, name: &str, arguments: Value) -> (Value, Value) {
    let line = server.answer(&call(1, name, arguments)).await.unwrap();
    assert!(!line.contains('\n'), "a message is one line");
    let answer: Value = serde_json::from_str(&line).unwrap();
    let result = answer["result"].clone();
    assert!(result.is_object(), "{answer}");
    (result.clone(), serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap_or(Value::Null))
}

#[test]
fn a_tools_answer_is_cut_at_its_rows_and_at_its_bytes_and_says_so() {
    run(async {
        let limits = Limits { rows: 2, bytes: 4096, seconds: 5, most_rows: 3, most_bytes: 8192, most_seconds: 10 };
        let rows: Vec<String> = (0..50).map(|n| format!("{{\"n\":{n},\"body\":\"{}\"}}", "x".repeat(100))).collect();
        let cut_by_rows = format!("{{\"columns\":[\"n\",\"body\",\"at\"]}}\n{{\"rows\":[{{\"n\":1,\"body\":\"a\",\"at\":1766286889111324000}},{{\"n\":2,\"at\":2}}]}}\n{{\"row_count\":2,\"truncated\":true,\"stats\":{{\"elapsed_ms\":3.5,\"gets\":3,\"acme.logs.rows_to_read\":9}}}}\n");
        let fake = Fake::start(vec![reply(chunked("200 OK", "application/x-ndjson", &[&cut_by_rows], &[]))]).await;
        let server = Server::new(fake.client(Some("tok")), limits, 0);
        let (result, said) = called(&server, "query_sql", json!({"sql": "select n, body, at from t"})).await;
        assert_eq!(result["isError"], false);
        assert_eq!(result["structuredContent"], said, "the text is the structured content, serialized");
        assert_eq!(said["columns"], json!(["n", "body", "at"]));
        assert_eq!(said["rows"], json!([[1, "a", "1766286889111324000"], [2, null, 2]]));
        assert_eq!((said["row_count"].as_u64(), said["truncated"].as_bool(), said["truncated_by"].as_str()), (Some(2), Some(true), Some("rows")));
        assert!(said["notice"].as_str().unwrap().contains("max_rows up to 3"), "{said}");
        assert_eq!(said["stats"], json!({"elapsed_ms": 3.5}));
        let body: Value = serde_json::from_str(fake.requests()[0].split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(body, json!({"query": "select n, body, at from t", "max_rows": 2, "timeout_ms": 5000}), "the limits a call does not say are the server's own");

        // A call may raise them as far as the operator lets, and no further.
        let fake = Fake::start(vec![reply(chunked("200 OK", "application/x-ndjson", &[&cut_by_rows], &[]))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (_, said) = called(&server, "query_sql", json!({"sql": "select 1", "max_rows": 500, "timeout_seconds": 60, "max_bytes": 1_000_000})).await;
        let body: Value = serde_json::from_str(fake.requests()[0].split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!((body["max_rows"].as_u64(), body["timeout_ms"].as_u64()), (Some(3), Some(10_000)));
        assert!(said["notice"].as_str().unwrap().contains("max_rows 500 was asked for") && said["notice"].as_str().unwrap().contains("max_rows is at the most this server gives, 3"), "{said}");

        // Bytes: 50 rows of some 115 bytes each are more than 4096, and the reader would send more yet.
        let long = format!("{{\"columns\":[\"n\",\"body\"]}}\n{{\"rows\":[{}]}}\n", rows.join(","));
        let fake = Fake::start(vec![Canned { bytes: cut_short("application/x-ndjson", &[&long]), hold: true }]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (result, said) = called(&server, "query_sql", json!({"sql": "select n, body from t", "max_rows": 3})).await;
        assert_eq!(result["isError"], false);
        let text = result["content"][0]["text"].as_str().unwrap();
        let held = said["rows"].as_array().unwrap().len();
        assert!(held > 20 && held < 50, "{held}");
        assert!(text.len() < 4096 + 600, "the rows are within the bytes, and what stands around them is short: {}", text.len());
        assert_eq!((said["row_count"].as_u64(), said["truncated"].as_bool(), said["truncated_by"].as_str()), (Some(held as u64), Some(true), Some("bytes")));
        assert!(said["notice"].as_str().unwrap().contains("max_bytes up to 8192"), "{said}");
        assert!(said.get("stats").is_none());

        // A first row that alone is over: no row, and words that say why.
        let fake = Fake::start(vec![Canned { bytes: cut_short("application/x-ndjson", &[&long]), hold: true }]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (_, said) = called(&server, "query_sql", json!({"sql": "select n, body from t", "max_bytes": 50})).await;
        assert_eq!((said["rows"].as_array().unwrap().len(), said["truncated_by"].as_str()), (0, Some("bytes")));
        assert!(said["notice"].as_str().unwrap().contains("the first row alone is"), "{said}");

        // An answer that fits says nothing of cutting.
        let whole_answer = "{\"columns\":[\"n\"]}\n{\"rows\":[{\"n\":41}]}\n{\"row_count\":1,\"truncated\":false,\"stats\":{\"elapsed_ms\":0.4}}\n";
        let fake = Fake::start(vec![reply(chunked("200 OK", "application/x-ndjson", &[whole_answer], &[]))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (result, said) = called(&server, "query_sql", json!({"sql": "select count(*) as n from t"})).await;
        assert_eq!(said, json!({"columns": ["n"], "rows": [[41]], "row_count": 1, "truncated": false, "stats": {"elapsed_ms": 0.4}}));
        assert_eq!(result["content"][0]["text"], "{\"columns\":[\"n\"],\"rows\":[\n[41]\n],\"row_count\":1,\"truncated\":false,\"stats\":{\"elapsed_ms\":0.4}}");
    });
}

#[test]
fn a_tools_failure_says_its_kind_and_the_readers_words() {
    run(async {
        let limits = Limits::default();
        let said = "{\"error\":\"Schema error: No field named nope.\",\"kind\":\"question\"}";
        let fake = Fake::start(vec![reply(whole("400 Bad Request", "application/json", "", said))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        for (tool, arguments) in [("query_sql", json!({"sql": "select nope from t"})), ("explain_query", json!({"sql": "select nope from t"}))] {
            let (result, said) = called(&server, tool, arguments).await;
            assert_eq!(result["isError"], true, "{tool}");
            assert!(result.get("structuredContent").is_none());
            assert_eq!(said, json!({"error": "Schema error: No field named nope.", "kind": "question"}), "{tool}");
        }

        // A table that is not there: the question is refused, and the list of tables says why.
        let tables = "{\"tables\":[{\"name\":\"acme.logs\",\"workspace\":\"acme\",\"table\":\"logs\"},{\"name\":\"acme.traces\",\"workspace\":\"acme\",\"table\":\"traces\"}]}";
        let fake = Fake::start(vec![reply(whole("400 Bad Request", "application/json", "", "{\"error\":\"table 'acme.log' not found\",\"kind\":\"question\"}")), reply(whole("200 OK", "application/json", "", tables))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (result, said) = called(&server, "describe_table", json!({"table": "acme.log"})).await;
        assert_eq!(result["isError"], true);
        assert_eq!((said["kind"].as_str(), said["reader_kind"].as_str()), (Some("table"), Some("question")));
        assert!(said["hint"].as_str().unwrap().contains("acme.logs, acme.traces"), "{said}");
        assert!(fake.requests()[0].contains("DESCRIBE \\\"acme\\\".\\\"log\\\""), "{}", fake.requests()[0]);

        for (status, word, hint) in [("504 Gateway Timeout", "time", "timeout_seconds"), ("507 Insufficient Storage", "memory", "fewer groups"), ("401 Unauthorized", "token", "no token was sent"), ("503 Service Unavailable", "busy", "ask again")] {
            let fake = Fake::start(vec![reply(whole(status, "application/json", "retry-after: 1\r\n", &format!("{{\"error\":\"words\",\"kind\":\"{word}\"}}")))]).await;
            let server = Server::new(fake.client(None), limits, 0);
            let (result, said) = called(&server, "query_sql", json!({"sql": "select 1"})).await;
            assert_eq!(result["isError"], true);
            assert_eq!((said["kind"].as_str(), said["error"].as_str()), (Some(word), Some("words")));
            assert!(said["hint"].as_str().unwrap().contains(hint), "{said}");
        }

        // The other tools, answered.
        let fake = Fake::start(vec![reply(whole("200 OK", "application/json", "", tables))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (result, said) = called(&server, "list_tables", json!({})).await;
        assert_eq!(said, json!({"tables": ["acme.logs", "acme.traces"], "count": 2, "truncated": false}));
        assert_eq!(result["structuredContent"], said);

        let described = "{\"columns\":[\"column_name\",\"data_type\",\"is_nullable\"]}\n{\"rows\":[{\"column_name\":\"timestamp\",\"data_type\":\"Timestamp(µs, \\\"UTC\\\")\",\"is_nullable\":\"NO\"},{\"column_name\":\"body\",\"data_type\":\"Utf8\",\"is_nullable\":\"YES\"}]}\n{\"row_count\":2,\"truncated\":false,\"stats\":{\"elapsed_ms\":0.2}}\n";
        let fake = Fake::start(vec![reply(chunked("200 OK", "application/x-ndjson", &[described], &[]))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let (result, said) = called(&server, "describe_table", json!({"table": "acme.logs"})).await;
        assert_eq!(said, json!({"table": "acme.logs", "columns": [{"name": "timestamp", "type": "Timestamp(µs, \"UTC\")", "nullable": false}, {"name": "body", "type": "Utf8", "nullable": true}], "count": 2, "truncated": false}));
        assert_eq!(result["structuredContent"], said);

        let plan = "ProjectionExec: expr=[count(*)]\n  AggregateExec: mode=Final\n";
        let fake = Fake::start(vec![reply(whole("200 OK", "text/plain", "", plan))]).await;
        let server = Server::new(fake.client(None), limits, 0);
        let line = server.answer(&call(9, "explain_query", json!({"sql": "select count(*) from acme.logs"}))).await.unwrap();
        let answer: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(answer["result"]["content"][0]["text"], plan, "the plan is given as the text it is");
        assert_eq!(answer["result"]["structuredContent"], json!({"plan": plan, "truncated": false}));
        assert!(fake.requests()[0].starts_with("POST /api/v1/explain HTTP/1.1\r\n"));
    });
}
