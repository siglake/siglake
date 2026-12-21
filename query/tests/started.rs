//! The reader's program, started as a person starts it: what it says when
//! it starts, and whom it answers then, of what it was told where it was
//! started (`--allow`) or by its environment (`SIGLAKE_ALLOW`).
//!
//! The tests beside the code hold the rule and the reader's door. These
//! hold what only the program shows: that it tells the door what it was
//! told, by the flag or by the environment, and that its lines are said.
//!
//! Each start listens on a port the system picks (on loopback, but for
//! the one test of what a reader that listens wider says), has for its
//! table a directory of the test's own with nothing in it, and asks
//! nothing of any network. A program started here is ended when its test
//! ends, however the test ends.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The program told to serve with `flags` after its own, in an
/// environment that says nothing to it but what `environment` does.
fn serving(dir: &Path, flags: &[&str], environment: &[(&str, &str)]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_siglake-query"));
    // Nothing of the table is read before a question names it, no newer
    // version of it is looked for, and the program is not read into
    // memory first: a start takes as long as the process does to begin.
    command.args(["serve", "--ready-unread", "--follow-ms", "0", "--no-program-read", "--table"]).arg(format!("logs=file://{}", dir.display())).args(flags);
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("SIGLAKE_") {
            command.env_remove(name);
        }
    }
    command.envs(environment.iter().copied());
    command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::piped());
    command
}

/// A directory of one test's own, made anew.
fn directory(what: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("siglake-query-started-{what}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A reader that was started and listens.
struct Started {
    child: Option<Child>,
    /// What it has said (its standard error), a line each, and who reads it.
    said: Arc<Mutex<Vec<String>>>,
    reading: Option<std::thread::JoinHandle<()>>,
    dir: PathBuf,
    /// Where this machine reaches it.
    at: SocketAddr,
}

impl Started {
    /// End the program, and give everything it said from its start to
    /// its end.
    fn ended(mut self) -> Vec<String> {
        self.end();
        let said = std::mem::take(&mut *self.said.lock().unwrap());
        said
    }

    fn end(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        // Its standard error ends with it, and so does the reading.
        if let Some(reading) = self.reading.take() {
            let _ = reading.join();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Drop for Started {
    /// Whatever became of the test: also one that failed.
    fn drop(&mut self) {
        self.end();
    }
}

/// The reader started with `flags`, once it says where it listens.
fn started(what: &str, flags: &[&str], environment: &[(&str, &str)]) -> Started {
    let dir = directory(what);
    let mut child = serving(&dir, flags, environment).spawn().unwrap();
    let its_words = child.stderr.take().unwrap();
    let said = Arc::new(Mutex::new(Vec::new()));
    let reading = {
        let said = said.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(its_words).lines().map_while(Result::ok) {
                said.lock().unwrap().push(line);
            }
        })
    };
    let mut started = Started { child: Some(child), said, reading: Some(reading), dir, at: SocketAddr::from(([127, 0, 0, 1], 0)) };
    let began = Instant::now();
    let port = loop {
        let port = started.said.lock().unwrap().iter().find_map(|line| line.strip_prefix("siglake-query listening on ")?.rsplit(':').next()?.parse::<u16>().ok());
        if let Some(port) = port {
            break port;
        }
        let ended = started.child.as_mut().unwrap().try_wait().unwrap();
        assert!(ended.is_none() && began.elapsed() < Duration::from_secs(60), "the reader did not come to listen ({ended:?}): {:#?}", started.said.lock().unwrap());
        std::thread::sleep(Duration::from_millis(10));
    };
    // One that listens on every address is reached on loopback's.
    started.at = SocketAddr::from(([127, 0, 0, 1], port));
    started
}

/// What comes back to a request of HTTP/1.1 on a connection of its own:
/// its first line, `lines` after it, and `body`.
fn asked(at: SocketAddr, first: &str, lines: &[&str], body: &str) -> String {
    let mut stream = TcpStream::connect_timeout(&at, Duration::from_secs(10)).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let lines: String = lines.iter().map(|line| format!("{line}\r\n")).collect();
    stream.write_all(format!("{first}\r\n{lines}content-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).unwrap();
    // What came before the connection ended, however it ended: one that
    // is refused is answered before anything more of it is read.
    let mut reply = Vec::new();
    let _ = stream.read_to_end(&mut reply);
    String::from_utf8_lossy(&reply).into_owned()
}

fn status(reply: &str) -> &str {
    reply.split(' ').nth(1).unwrap_or_default()
}

/// A reader on loopback told of the origin `https://app.example.com` and
/// of the name `reader.internal`, however it was told, holds what is
/// asked at `at` to them.
fn holds_requests_to_what_it_was_told(at: SocketAddr) {
    // Under the listed name, which it would refuse had the list not reached its door, under an address in figures and under the machine's own name: answered.
    let at_itself = format!("host: {at}");
    for host in ["host: reader.internal:7280", at_itself.as_str(), "host: LOCALHOST"] {
        let reply = asked(at, "GET /api/v1/version HTTP/1.1", &[host], "");
        assert_eq!(status(&reply), "200", "{host}: {reply}");
    }
    // Under another name, one under localhost among them: refused, with the name and the flag.
    for name in ["evil.example", "x.localhost"] {
        let host = format!("host: {name}:7280");
        let reply = asked(at, "GET /api/v1/version HTTP/1.1", &[host.as_str()], "");
        assert!(status(&reply) == "403" && reply.contains(&format!("({name})")) && reply.contains("--allow"), "{name}: {reply}");
    }
    // A page of the listed origin is answered and told that it may read; a page of another is refused, with its origin and the flag.
    let reply = asked(at, "GET /api/v1/version HTTP/1.1", &["host: reader.internal", "origin: https://app.example.com"], "").to_ascii_lowercase();
    assert!(status(&reply) == "200" && reply.contains("access-control-allow-origin: https://app.example.com"), "{reply}");
    let reply = asked(at, "GET /api/v1/version HTTP/1.1", &["host: reader.internal", "origin: https://evil.example"], "");
    assert!(status(&reply) == "403" && reply.contains("(https://evil.example)") && reply.contains("--allow"), "{reply}");
    // The protocol's address holds a request's origin to the same list, in the same words.
    let reply = asked(at, "POST /mcp HTTP/1.1", &["host: reader.internal", "origin: https://evil.example", "content-type: application/json"], "");
    assert!(status(&reply) == "403" && reply.contains("(https://evil.example)") && reply.contains("--allow"), "{reply}");
    let reply = asked(at, "POST /mcp HTTP/1.1", &["host: reader.internal", "origin: https://app.example.com", "content-type: application/json"], "{}").to_ascii_lowercase();
    assert!(status(&reply) != "403" && reply.contains("access-control-allow-origin: https://app.example.com"), "{reply}");
}

/// And it said so when it started: each thing as what it was taken for.
fn said_what_it_was_told(said: &[String]) {
    assert!(said.iter().any(|line| line.starts_with("origins listed (--allow): https://app.example.com. ")), "{said:#?}");
    assert!(said.iter().any(|line| line.starts_with("names listed (--allow): reader.internal. ")), "{said:#?}");
    // On loopback, and with a name listed, nothing is read under a name a page has pointed at the reader, and no line says that anything is.
    assert!(!said.iter().any(|line| line.contains("no token is asked for")), "{said:#?}");
}

#[test]
fn told_by_the_flag_what_is_allowed_the_program_says_it_and_holds_requests_to_it() {
    let reader = started("flag", &["--listen", "127.0.0.1:0", "--allow", "https://app.example.com", "--allow", "reader.internal"], &[]);
    holds_requests_to_what_it_was_told(reader.at);
    said_what_it_was_told(&reader.ended());
}

#[test]
fn told_by_the_environment_where_no_flag_is_given_the_program_does_the_same() {
    let reader = started("environment", &["--listen", "127.0.0.1:0"], &[("SIGLAKE_ALLOW", "https://app.example.com, reader.internal")]);
    holds_requests_to_what_it_was_told(reader.at);
    said_what_it_was_told(&reader.ended());
}

#[test]
fn given_the_flag_the_program_leaves_out_the_whole_of_what_the_environment_lists() {
    let reader = started("in-its-place", &["--listen", "127.0.0.1:0", "--allow", "other.internal"], &[("SIGLAKE_ALLOW", "https://app.example.com, reader.internal")]);
    let at = reader.at;
    assert_eq!(status(&asked(at, "GET /api/v1/version HTTP/1.1", &["host: other.internal"], "")), "200");
    assert_eq!(status(&asked(at, "GET /api/v1/version HTTP/1.1", &["host: reader.internal"], "")), "403");
    assert_eq!(status(&asked(at, "GET /api/v1/version HTTP/1.1", &["host: other.internal", "origin: https://app.example.com"], "")), "403");
    let said = reader.ended();
    assert!(said.iter().any(|line| line.starts_with("names listed (--allow): other.internal. ")), "{said:#?}");
    assert!(!said.iter().any(|line| line.contains("origins listed") || line.contains("reader.internal")), "{said:#?}");
}

#[test]
fn told_nothing_and_listening_beyond_its_machine_the_program_says_what_a_page_can_read_of_it() {
    let reader = started("wider", &["--listen", "0.0.0.0:0"], &[]);
    // No name is held: a page reads by GET under a name it has pointed here. Its POST bears its origin, and is refused.
    assert_eq!(status(&asked(reader.at, "GET /api/v1/version HTTP/1.1", &["host: evil.example:7280"], "")), "200");
    assert_eq!(status(&asked(reader.at, "POST /api/v1/sql HTTP/1.1", &["host: evil.example:7280", "origin: http://evil.example:7280"], "")), "403");
    let said = reader.ended();
    let open: Vec<&String> = said.iter().filter(|line| line.contains("no token is asked for")).collect();
    assert_eq!(open.len(), 1, "{said:#?}");
    // What is read, what closes it, and what tokens leave open.
    assert!(open[0].contains("can read by GET") && open[0].contains("(--allow)") && open[0].contains("(--tokens)") && open[0].contains("/readyz, /api/v1/version and /metrics"), "{said:#?}");
    assert!(!said.iter().any(|line| line.contains("listed (--allow)")), "{said:#?}");
}

#[test]
fn told_nothing_on_loopback_the_program_holds_a_request_to_its_name_and_has_no_such_line_to_say() {
    let reader = started("loopback", &["--listen", "127.0.0.1:0"], &[]);
    assert_eq!(status(&asked(reader.at, "GET /api/v1/version HTTP/1.1", &["host: localhost:7280"], "")), "200");
    for host in ["host: evil.example", "host: x.localhost"] {
        assert_eq!(status(&asked(reader.at, "GET /api/v1/version HTTP/1.1", &[host], "")), "403", "{host}");
    }
    let said = reader.ended();
    assert!(!said.iter().any(|line| line.contains("no token is asked for") || line.contains("listed (--allow)")), "{said:#?}");
}

#[test]
fn what_the_environment_lists_that_cannot_be_listed_stops_the_program_with_why() {
    let dir = directory("stops");
    let mut child = serving(&dir, &["--listen", "127.0.0.1:0"], &[("SIGLAKE_ALLOW", "reader.internal, null")]).spawn().unwrap();
    // It ends of itself, and soon; one that went on to serve is ended here, and has failed.
    let began = Instant::now();
    let ended = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if began.elapsed() > Duration::from_secs(30) {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut said = String::new();
    let _ = child.stderr.take().unwrap().read_to_string(&mut said);
    let _ = std::fs::remove_dir_all(&dir);
    assert!(ended.is_some_and(|status| !status.success()) && said.contains("SIGLAKE_ALLOW") && said.contains("cannot be listed") && !said.contains("listening on"), "{ended:?}: {said}");
}
