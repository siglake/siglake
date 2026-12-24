//! What the tests share: a reader made of bytes, replies written by hand to
//! a socket so that each can be exactly the reply a case is about, and the
//! program run as a shell or an agent's host runs it.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::SocketAddr;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use siglake_client::ask::Asked;
use siglake_client::config::Resolved;
use siglake_client::http::Client;
use siglake_client::mcp::Server;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// What a connection is answered with.
#[derive(Clone, Default)]
pub struct Canned {
    pub bytes: Vec<u8>,
    /// Hold the connection open after the bytes, as a reader does that has more to send.
    pub hold: bool,
    /// After the bytes, these again and again, until so many of them have
    /// been written or the asker has gone.
    pub pour: Option<(Vec<u8>, usize)>,
}

pub fn reply(bytes: impl Into<Vec<u8>>) -> Canned {
    Canned { bytes: bytes.into(), ..Canned::default() }
}

/// The bytes, and then nothing, with the connection kept open.
pub fn holding(bytes: impl Into<Vec<u8>>) -> Canned {
    Canned { bytes: bytes.into(), hold: true, pour: None }
}

/// A peer that takes the request and says nothing.
pub fn silent() -> Canned {
    holding("")
}

/// The bytes, and then `again` over and over, `most` bytes of it at the most.
pub fn pouring(bytes: impl Into<Vec<u8>>, again: &[u8], most: usize) -> Canned {
    Canned { bytes: bytes.into(), hold: false, pour: Some((again.to_vec(), most)) }
}

#[derive(Clone, Default)]
struct Told {
    /// The requests as they arrived, a text each.
    seen: Arc<Mutex<Vec<String>>>,
    /// The connections the asker ended while this end still had them open.
    closed: Arc<AtomicUsize>,
    /// The connections taken.
    taken: Arc<AtomicUsize>,
    /// The bytes poured into all of them.
    poured: Arc<AtomicUsize>,
}

pub struct Fake {
    pub addr: SocketAddr,
    told: Told,
}

/// Answer the connections in turn with `replies`, and any after them with the last.
async fn serve(listener: tokio::net::TcpListener, replies: Vec<Canned>, told: Told) {
    let mut turn = 0;
    loop {
        let Ok((mut socket, _)) = listener.accept().await else { break };
        let canned = replies[turn.min(replies.len() - 1)].clone();
        turn += 1;
        let told = told.clone();
        told.taken.fetch_add(1, Ordering::SeqCst);
        tokio::spawn(async move {
            let mut request = Vec::new();
            let mut buffer = [0u8; 4096];
            let gone = |told: &Told| {
                told.closed.fetch_add(1, Ordering::SeqCst);
            };
            let body_from = loop {
                let Ok(read) = socket.read(&mut buffer).await else { return gone(&told) };
                if read == 0 {
                    return gone(&told);
                }
                request.extend_from_slice(&buffer[..read]);
                if let Some(at) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                    break at + 4;
                }
            };
            let head = String::from_utf8_lossy(&request[..body_from]).to_lowercase();
            let length: usize = head.lines().find_map(|line| line.strip_prefix("content-length:")).map(|length| length.trim().parse().unwrap()).unwrap_or(0);
            while request.len() < body_from + length {
                let Ok(read) = socket.read(&mut buffer).await else { return gone(&told) };
                if read == 0 {
                    return gone(&told);
                }
                request.extend_from_slice(&buffer[..read]);
            }
            told.seen.lock().unwrap().push(String::from_utf8_lossy(&request).into_owned());
            let _ = socket.write_all(&canned.bytes).await;
            let _ = socket.flush().await;
            if let Some((again, most)) = &canned.pour {
                let mut wrote = 0;
                while wrote < *most {
                    if socket.write_all(again).await.is_err() {
                        return gone(&told);
                    }
                    wrote += again.len();
                    told.poured.fetch_add(again.len(), Ordering::SeqCst);
                }
            }
            if canned.hold {
                // Until the asker goes.
                while matches!(socket.read(&mut buffer).await, Ok(read) if read > 0) {}
                gone(&told);
            }
        });
    }
}

impl Fake {
    /// A reader on the runtime of the test that starts it.
    pub async fn start(replies: Vec<Canned>) -> Fake {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let told = Told::default();
        tokio::spawn(serve(listener, replies, told.clone()));
        Fake { addr, told }
    }

    /// A reader on a thread of its own, for a test that runs the program and waits for it.
    pub fn apart(replies: Vec<Canned>) -> Fake {
        let told = Told::default();
        let (said, heard) = std::sync::mpsc::channel();
        let theirs = told.clone();
        std::thread::spawn(move || {
            run(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                said.send(listener.local_addr().unwrap()).unwrap();
                serve(listener, replies, theirs).await;
            })
        });
        Fake { addr: heard.recv().unwrap(), told }
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn client(&self, token: Option<&str>) -> Client {
        let resolved = Resolved { endpoint: self.url(), token: token.map(str::to_string), ca_file: None, said_by: "a test".into(), token_withheld: None, connect_timeout: Duration::from_secs(5) };
        Client::new(&resolved).unwrap()
    }

    pub fn requests(&self) -> Vec<String> {
        self.told.seen.lock().unwrap().clone()
    }

    pub fn closed(&self) -> usize {
        self.told.closed.load(Ordering::SeqCst)
    }

    pub fn taken(&self) -> usize {
        self.told.taken.load(Ordering::SeqCst)
    }

    pub fn poured(&self) -> usize {
        self.told.poured.load(Ordering::SeqCst)
    }

    /// Whether the asker has ended `count` connections within `within`.
    pub async fn closed_within(&self, count: usize, within: Duration) -> bool {
        let until = Instant::now() + within;
        while self.closed() < count {
            if Instant::now() > until {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        true
    }

    /// The same for a test that is not on a runtime.
    pub fn closed_soon(&self, count: usize, within: Duration) -> bool {
        soon(within, || self.closed() >= count)
    }
}

/// Whether `so` comes true within `within`.
pub fn soon(within: Duration, so: impl Fn() -> bool) -> bool {
    let until = Instant::now() + within;
    while !so() {
        if Instant::now() > until {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    true
}

pub fn head(status: &str, content_type: &str, more: &str) -> String {
    format!("HTTP/1.1 {status}\r\ncontent-type: {content_type}\r\n{more}")
}

/// A body sent in chunks, as a reader sends what it reads; `trailers` after
/// it, or the plain end.
pub fn chunked(status: &str, content_type: &str, parts: &[&str], trailers: &[(&str, &str)]) -> Vec<u8> {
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
pub fn cut_short(content_type: &str, parts: &[&str]) -> Vec<u8> {
    let mut bytes = head("200 OK", content_type, "transfer-encoding: chunked\r\n\r\n").into_bytes();
    for part in parts {
        bytes.extend_from_slice(format!("{:x}\r\n{part}\r\n", part.len()).as_bytes());
    }
    bytes
}

pub fn whole(status: &str, content_type: &str, more: &str, body: &str) -> Vec<u8> {
    format!("{}content-length: {}\r\n\r\n{body}", head(status, content_type, more), body.len()).into_bytes()
}

/// A reply sent with its length, of bytes that need not be text.
pub fn whole_bytes(content_type: &str, body: &[u8]) -> Vec<u8> {
    let mut reply = format!("{}content-length: {}\r\n\r\n", head("200 OK", content_type, ""), body.len()).into_bytes();
    reply.extend_from_slice(body);
    reply
}

/// The head of a reply whose body is whatever follows until the connection ends.
pub fn unending(status: &str, content_type: &str, begun: &str) -> Vec<u8> {
    format!("{}\r\n{begun}", head(status, content_type, "")).into_bytes()
}

pub const ARROW_END: &[u8] = &[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

pub fn run<T>(test: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(test)
}

/// A path in a directory of this run of the tests.
pub fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("siglake-client-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir.join(name)
}

/// A new, empty directory of this run of the tests.
pub fn scratch_dir(name: &str) -> std::path::PathBuf {
    let dir = scratch(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub fn asked(max_rows: Option<u64>) -> Asked {
    Asked { query: "select a, b from t".into(), values: Vec::new(), max_rows, timeout: Some(Duration::from_secs(5)) }
}

pub fn call(id: u64, name: &str, arguments: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {"name": name, "arguments": arguments}})
}

/// A tool's result: what it said, as the text and as the structured content.
pub async fn called(server: &Server, name: &str, arguments: Value) -> (Value, Value) {
    let line = server.answer(&call(1, name, arguments)).await.unwrap();
    assert!(!line.contains('\n'), "a message is one line");
    let answer: Value = serde_json::from_str(&line).unwrap();
    let result = answer["result"].clone();
    assert!(result.is_object(), "{answer}");
    (result.clone(), serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap_or(Value::Null))
}

/// The program, with nothing of this machine's own settings and nothing on
/// its standard input.
pub fn siglake(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_siglake"));
    command.args(args);
    for name in ["SIGLAKE_ENDPOINT", "SIGLAKE_PROFILE", "SIGLAKE_TOKEN", "SIGLAKE_CA_FILE", "SIGLAKE_ERRORS", "XDG_CONFIG_HOME"] {
        command.env_remove(name);
    }
    command.env("SIGLAKE_CONFIG", scratch("no-profiles.toml"));
    command.stdin(Stdio::null());
    command
}

/// How a run of the program ended.
#[derive(Debug)]
pub struct Ran {
    /// The exit code; `None` when it was killed, by a signal or for running past its time.
    pub code: Option<i32>,
    pub out: Vec<u8>,
    pub err: String,
    pub took: Duration,
    /// It ran past its time and was killed.
    pub late: bool,
}

impl Ran {
    pub fn out(&self) -> String {
        String::from_utf8_lossy(&self.out).into_owned()
    }

    /// Standard error as the one line of JSON it is.
    pub fn failure(&self) -> Value {
        serde_json::from_str(self.err.lines().last().unwrap_or("")).unwrap_or_else(|_| panic!("standard error is not a line of JSON: {:?}", self.err))
    }
}

/// Everything a pipe gives, read on a thread of its own.
fn drained(mut pipe: impl Read + Send + 'static) -> std::thread::JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let mut all = Vec::new();
        let _ = pipe.read_to_end(&mut all);
        all
    })
}

/// A started run: wait for its end with `ended`.
pub struct Running {
    pub child: Child,
    out: Option<std::thread::JoinHandle<Vec<u8>>>,
    err: Option<std::thread::JoinHandle<Vec<u8>>>,
    began: Instant,
}

pub fn started(mut command: Command) -> Running {
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let out = child.stdout.take().map(drained);
    let err = child.stderr.take().map(drained);
    Running { child, out, err, began: Instant::now() }
}

impl Running {
    pub fn is_running(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }

    /// Send the run a signal by its name, as `kill` takes it: TERM, INT.
    pub fn signal(&self, name: &str) {
        assert!(Command::new("kill").arg(format!("-{name}")).arg(self.child.id().to_string()).status().unwrap().success());
    }

    /// Wait for the end, `within` at the most, and kill a run that is later.
    pub fn ended(mut self, within: Duration) -> Ran {
        let until = Instant::now() + within;
        let mut late = false;
        let status = loop {
            match self.child.try_wait().unwrap() {
                Some(status) => break status,
                None if Instant::now() > until => {
                    late = true;
                    let _ = self.child.kill();
                    break self.child.wait().unwrap();
                }
                None => std::thread::sleep(Duration::from_millis(5)),
            }
        };
        let took = self.began.elapsed();
        let out = self.out.take().map(|out| out.join().unwrap()).unwrap_or_default();
        let err = self.err.take().map(|err| err.join().unwrap()).unwrap_or_default();
        Ran { code: if late { None } else { status.code() }, out, err: String::from_utf8_lossy(&err).into_owned(), took, late }
    }
}

/// Run the program to its end, `within` at the most.
pub fn ran(command: Command, within: Duration) -> Ran {
    started(command).ended(within)
}

/// `siglake mcp` as a host has it: a line in, a line out.
/// The MCP server as a host starts it. Its standard output is read only as
/// far as the test hears: a few lines ahead, and what a pipe holds.
pub struct Mcp {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: std::sync::mpsc::Receiver<String>,
}

impl Mcp {
    pub fn start(endpoint: &str, args: &[&str]) -> Mcp {
        let mut command = siglake(&["mcp", "--endpoint", endpoint]);
        command.args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null());
        let mut child = command.spawn().unwrap();
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let (said, lines) = std::sync::mpsc::sync_channel(4);
        std::thread::spawn(move || {
            for line in stdout.lines() {
                let Ok(line) = line else { break };
                if said.send(line).is_err() {
                    break;
                }
            }
        });
        Mcp { child, stdin, lines }
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Its standard input, for a test that writes to it from a thread of its own.
    pub fn take_stdin(&mut self) -> ChildStdin {
        self.stdin.take().unwrap()
    }

    pub fn say_bytes(&mut self, line: &[u8]) {
        let stdin = self.stdin.as_mut().unwrap();
        stdin.write_all(line).unwrap();
        stdin.write_all(b"\n").unwrap();
        stdin.flush().unwrap();
    }

    pub fn say(&mut self, message: Value) {
        self.say_bytes(message.to_string().as_bytes());
    }

    /// The next line the server writes, as it wrote it; `None` when none comes within `within`.
    pub fn hear_line(&self, within: Duration) -> Option<String> {
        self.lines.recv_timeout(within).ok()
    }

    pub fn hear(&self, within: Duration) -> Option<Value> {
        let line = self.hear_line(within)?;
        Some(serde_json::from_str(&line).unwrap_or_else(|_| panic!("not a line of JSON: {line}")))
    }

    /// End its input and wait for it to end, `within` at the most: its exit code, or `None` for one that had to be killed.
    pub fn end(mut self, within: Duration) -> Option<i32> {
        drop(self.stdin.take());
        let until = Instant::now() + within;
        loop {
            match self.child.try_wait().unwrap() {
                Some(status) => return status.code(),
                None if Instant::now() > until => {
                    let _ = self.child.kill();
                    let _ = self.child.wait();
                    return None;
                }
                None => std::thread::sleep(Duration::from_millis(5)),
            }
        }
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
