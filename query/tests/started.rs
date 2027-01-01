//! The reader's program, started as a person starts it: what it says when
//! it starts, and whom it answers then, of what it was told where it was
//! started (`--allow`, and in one test `--tokens`) or by its environment
//! (`SIGLAKE_ALLOW`).
//!
//! The tests beside the code hold the rule and the reader's door. These
//! hold what only the program shows: that it tells the door what it was
//! told, by the flag or by the environment, and that its lines are said.
//! And two hold what only a process shows: that the program goes on when
//! it has no descriptor left to take a connection with, and that it ends
//! when it is told to, whatever its threads are at.
//!
//! Each start listens on a port the system picks (on loopback, but for
//! the one test of what a reader that listens wider says), has for its
//! table a directory of the test's own with nothing in it (one test has
//! another beside it, of a few records), and asks nothing of any network.
//! A program started here is ended when its test ends, however the test
//! ends.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The program told to serve with `flags` after its own, in an
/// environment that says nothing to it but what `environment` does.
fn serving(dir: &Path, flags: &[&str], environment: &[(&str, &str)]) -> Command {
    told(Command::new(env!("CARGO_BIN_EXE_siglake-query")), dir, flags, environment)
}

/// The same in a process that may have `room` descriptors open at once
/// and no more: a shell lowers its own limit and becomes the program.
fn serving_with_room(room: u32, dir: &Path, flags: &[&str]) -> Command {
    let mut shell = Command::new("sh");
    shell.arg("-c").arg(format!("ulimit -n {room} && exec \"$0\" \"$@\"")).arg(env!("CARGO_BIN_EXE_siglake-query"));
    told(shell, dir, flags, &[])
}

/// `command`, which is the program or becomes it, told to serve.
fn told(mut command: Command, dir: &Path, flags: &[&str], environment: &[(&str, &str)]) -> Command {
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
    started_as(what, |dir| serving(dir, flags, environment))
}

/// The reader started as `command` says for a directory, once it says
/// where it listens.
fn started_as(what: &str, command: impl FnOnce(&Path) -> Command) -> Started {
    let dir = directory(what);
    let mut child = command(&dir).spawn().unwrap();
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
/// its first line, `lines` after it, and `body`. The request asks that
/// the connection be ended after the reply, and the reply is read to that
/// end. A read that fails before it (no reply in the time, a connection
/// cut) fails the test here, with what had come: it is no empty reply
/// for a test to judge.
fn asked(at: SocketAddr, first: &str, lines: &[&str], body: &str) -> String {
    let mut stream = TcpStream::connect_timeout(&at, Duration::from_secs(10)).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let lines: String = lines.iter().map(|line| format!("{line}\r\n")).collect();
    stream.write_all(format!("{first}\r\n{lines}content-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).as_bytes()).unwrap();
    let mut reply = Vec::new();
    if let Err(why) = stream.read_to_end(&mut reply) {
        panic!("{first}: the reply was not read to its end ({why}); {} bytes of it had come: {}", reply.len(), String::from_utf8_lossy(&reply));
    }
    String::from_utf8_lossy(&reply).into_owned()
}

fn status(reply: &str) -> &str {
    reply.split(' ').nth(1).unwrap_or_default()
}

/// The body of a reply that was sent in parts, its parts put together.
fn in_parts(reply: &str) -> String {
    let mut rest = reply.split_once("\r\n\r\n").map_or("", |(_, body)| body);
    let mut whole = String::new();
    while let Some((length, after)) = rest.split_once("\r\n") {
        match usize::from_str_radix(length, 16) {
            Ok(length) if length > 0 && length <= after.len() => {
                whole.push_str(&after[..length]);
                rest = after[length..].strip_prefix("\r\n").unwrap_or_default();
            }
            _ => break,
        }
    }
    whole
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
fn told_of_tokens_and_of_a_name_the_program_holds_every_request_to_the_name_before_it_asks_for_a_token() {
    let dir = directory("tokens-file");
    let tokens = dir.join("tokens.json");
    std::fs::write(&tokens, r#"{"tokens": [{"name": "operators", "token": "all of it", "ask": ["*"]}]}"#).unwrap();
    let reader = started("tokens", &["--listen", "127.0.0.1:0", "--tokens", tokens.to_str().unwrap(), "--allow", "reader.internal"], &[]);
    let at = reader.at;
    let question = r#"{"query": "select 1 as n"}"#;
    // Under a name that was not listed every request is refused for the name, in the words such a refusal has: where no token is asked
    // for and where one is, with a token, with one the file does not name or with none, and none is asked for a token.
    for (first, body) in [("GET /api/v1/version HTTP/1.1", ""), ("GET /stats HTTP/1.1", ""), ("POST /api/v1/sql HTTP/1.1", question)] {
        for bearer in [None, Some("authorization: Bearer nobody's"), Some("authorization: Bearer all of it")] {
            let lines: Vec<&str> = ["host: evil.example:7280"].into_iter().chain(bearer).collect();
            let reply = asked(at, first, &lines, body);
            assert!(status(&reply) == "403" && reply.contains("(evil.example)") && reply.contains("--allow"), "{first} {bearer:?}: {reply}");
            assert!(!reply.to_ascii_lowercase().contains("www-authenticate"), "{first} {bearer:?}: {reply}");
        }
    }
    // Under the listed name what asks for no token is answered, and what asks for one is asked for it, and answered with it.
    assert_eq!(status(&asked(at, "GET /api/v1/version HTTP/1.1", &["host: reader.internal:7280"], "")), "200");
    for (first, body) in [("GET /stats HTTP/1.1", ""), ("POST /api/v1/sql HTTP/1.1", question)] {
        let reply = asked(at, first, &["host: reader.internal"], body);
        assert!(status(&reply) == "401" && reply.to_ascii_lowercase().contains("www-authenticate: bearer"), "{first}: {reply}");
    }
    let reply = asked(at, "POST /api/v1/sql HTTP/1.1", &["host: reader.internal", "authorization: Bearer all of it", "accept: text/csv"], question);
    assert!(status(&reply) == "200" && in_parts(&reply) == "n\n1\n", "{reply}");
    let said = reader.ended();
    let _ = std::fs::remove_dir_all(&dir);
    // It said the name as a name, and that the name is held with a token as without; and nothing of being open, which it is not.
    assert!(said.iter().any(|line| line.starts_with("names listed (--allow): reader.internal. ") && line.ends_with("and under no other name, with a token or without")), "{said:#?}");
    assert!(!said.iter().any(|line| line.contains("no token is asked for") || line.contains("origins listed")), "{said:#?}");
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
    assert!(open[0].contains("can read by GET") && open[0].contains("(--allow)") && open[0].contains("(--tokens)") && open[0].contains("/readyz, /healthz, /api/v1/version and /metrics"), "{said:#?}");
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

/// From how many indexes its peers are asked for parts of a count is what
/// the program was told, in the readers it goes on to ask, whether they are
/// named by their addresses or found by a name: it says at its start what
/// those are to go by.
#[test]
fn told_from_how_many_indexes_its_peers_are_asked_the_program_asks_them_so() {
    let dir = directory("peers");
    let secret = dir.join("secret");
    std::fs::write(&secret, "the readers of this deployment know one another by these words\n").unwrap();
    let secret = secret.to_str().unwrap();
    for (which, peers) in [("by-address", ["--peers", "http://127.0.0.1:1"]), ("by-name", ["--peers-name", "http://localhost:1"])] {
        for (told, says) in [(&[][..], Some("; of a count that dictionaries alone tell, where it has 256 indexes or more to ask as well: ")), (&["--parts-from-files", "300"], Some("where it has 300 indexes or more to ask as well: ")), (&["--lookups", "64"], Some("where it has 64 indexes or more to ask as well: ")), (&["--parts-from-files", "0"], None)] {
            let flags = [&["--listen", "127.0.0.1:0", "--peer-secret", secret], &peers[..], told].concat();
            let said = started(which, &flags, &[]).ended();
            let line = said.iter().find(|line| line.starts_with("the reader asks its peers for parts of a question forecast to read 1024 MiB or more")).unwrap_or_else(|| panic!("{flags:?}: {said:#?}"));
            assert!(says.map_or_else(|| !line.contains("indexes"), |says| line.contains(says)), "{flags:?}: {line}");
        }
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `n` of `one`, with `between` them.
fn chain(n: usize, one: &dyn Fn(usize) -> String, between: &str) -> String {
    (0..n).map(one).collect::<Vec<_>>().join(between)
}

/// `last` asked of `n` `with`s, each `step` of the one before it (`PREV`).
fn withs(n: usize, step: &str, last: &str) -> String {
    let each = chain(n, &|i| format!("t{} as ({})", i + 1, step.replace("PREV", &format!("t{i}"))), ", ");
    format!("with t0 as (select value as a from range(0, 2)), {each} {}", last.replace("LAST", &format!("t{n}")))
}

/// A question asked of `reader`: its status, and its rows or what it says.
fn ask(reader: &Started, lines: &[&str], sql: &str) -> (String, String) {
    let sql = sql.replace('"', "\\\"");
    let lines: Vec<&str> = ["host: localhost", "accept: text/csv", "content-type: application/json"].iter().chain(lines).copied().collect();
    let reply = asked(reader.at, "POST /api/v1/sql HTTP/1.1", &lines, &format!("{{\"query\": \"{sql}\"}}"));
    (status(&reply).to_string(), if status(&reply) == "200" { in_parts(&reply) } else { reply })
}

/// A chain is a tree as deep as it is long, and a thread that goes down one
/// deeper than its stack ends the process, not the question: in 1.0.0 and
/// 1.0.1 a sum of 1,000 terms did. One that is too long is refused, and the
/// longest there may be are answered, by one program that goes on. With
/// tokens a question is parsed on the threads that take connections, to see
/// what it asks of before it waits for its turn. The readers are told to plan
/// for ten seconds: at what they do untold, some of these are refused for how
/// long they take, before they are as deep as they may be.
#[test]
fn a_long_chain_is_refused_or_answered_and_the_program_goes_on() {
    let tokens = directory("chains-tokens");
    let file = tokens.join("tokens.json");
    std::fs::write(&file, r#"{"tokens": [{"name": "operators", "token": "all of it", "ask": ["*"]}]}"#).unwrap();
    let open = started("chains", &["--listen", "127.0.0.1:0", "--long-threads", "1", "--max-planning-seconds", "10"], &[]);
    let held = started("chains-held", &["--listen", "127.0.0.1:0", "--long-threads", "1", "--max-planning-seconds", "10", "--tokens", file.to_str().unwrap()], &[]);
    let few = "from range(0, 10)";
    for (reader, bearer) in [(&open, &[] as &[&str]), (&held, &["authorization: Bearer all of it"])] {
        let ask = |sql: &str| ask(reader, bearer, sql);
        for (sql, most, answer) in [
            (&(|n| format!("select {} as n", chain(n, &|_| "1".into(), "+"))) as &dyn Fn(usize) -> String, 1_990, "1990"),
            (&|n| format!("select count(*) as n {few} where {}", chain(n, &|i| format!("value = {i}"), " or ")), 1_990, "10"),
            (&|n| format!("select count(*) as n {few} as t where {}", chain(n, &|i| format!("t.value = {i}"), " or ")), 1_990, "10"),
            (&|n| format!("select count(*) as n {few} where {}", chain(n, &|i| format!("map(['k'], [value])['k'] = {i}"), " or ")), 990, "10"),
            (&|n| format!("select count(*) as n {few} where {}", chain(n, &|i| format!("value <> {}", i + 9), " and ")), 1_990, "9"),
            (&|n| format!("select length({}) as n from range(0, 1)", chain(n, &|_| "cast(value as varchar)".into(), "||")), 1_990, "1990"),
            (&|n| format!("select 7{} as n", chain(n, &|i| if i % 2 == 0 { "::int" } else { "::bigint" }.into(), "")), 1_990, "7"),
            (&|n| format!("select max(a) as n from ({})", chain(n, &|i| format!("select {i} as a"), " union all ")), 498, "497"),
            (&|n| format!("select max(a) as n from ({})", chain(n, &|i| format!("select {i} as a"), " except ")), 498, "0"),
            (&|n| withs(n, "select a + 1 as a from PREV", "select max(a) as n from LAST"), 490, "491"),
            (&|n| withs(n, "from PREV", "select count(*) as n from LAST"), 490, "2"),
            (&|n| format!("select count(*) as n from range(0, 10) t {}", chain(n, &|i| format!("join range(0, 10) t{i} on t{i}.value = t.value"), " ")), 490, "10"),
        ] {
            // As long as one may be: what is a little under the bounds is
            // answered, and the answer is right.
            assert_eq!(ask(&sql(most)), ("200".to_string(), format!("n\n{answer}\n")));
            // Read, and gone through, and refused after that.
            let (status, said) = ask(&sql(2 * most + 100));
            assert!(status == "400" && said.contains("the question is too long a chain"), "{}: {said}", 2 * most + 100);
            let (status, said) = ask(&sql(20_000));
            assert!(status == "400" && said.contains("the question is too long a chain"), "20,000: {said}");
        }
    }
    drop(held.ended());
    let _ = std::fs::remove_dir_all(&tokens);
    // What is short and comes to much, or is deep where a count of its
    // words does not see it: a few hundred bytes each but for the last.
    let twice = "select a + a as a from PREV";
    let ask = |sql: &str| ask(&open, &[], sql);
    for (sql, says) in [
        (withs(2, &format!("select a{} as a from PREV", " + 1".repeat(1_990)), "select count(*) as n from LAST where a = 1"), "too long a chain"),
        (withs(40, "select a from PREV union all select a from PREV", "select count(*) as n from LAST"), "too large to be planned"),
        (format!("select value between 0 and 1{} as n {few}", " between false and true".repeat(40)), "too large to be planned"),
        (format!("select {}value{} as n {few}", "coalesce(".repeat(40), ", 0)".repeat(40)), "write out twice or more what is in them"),
        (format!("select {}value{} as n {few}", "length(".repeat(26), "::varchar)".repeat(26)), "write out twice or more what is in them"),
        (format!("select {}value{} as n {few}", "cast(".repeat(32), " = 1 as bigint)".repeat(32)), "too large to be planned"),
        (format!("select count(*) as n {few} group by cube ({})", chain(40, &|i| format!("value + {i}"), ", ")), "sets of columns, and 10000 is the most"),
        (format!("select count(*) as n from (select value as a, value + 1 as b {few}) group by {}", chain(400, &|_| "a + b".into(), "+")), "sorted, grouped or matched by"),
        (format!("select case {} end as n from (select value = 1 as b {few})", chain(20_000, &|_| "when b then true".into(), " ")), "too long a chain"),
        // What nothing asks, and what the parser goes down or over by itself.
        (withs(40, "select a from PREV union all select a from PREV", "select 1 as n"), "too large to be planned"),
        (withs(18, "select named_struct('x', a, 'y', a) as a from PREV", "select a as n from LAST"), "too large to be planned"),
        (withs(40, "select [struct(a, a)] as a from PREV", "select 1 as n"), "too large to be planned"),
        (format!("explain {}", withs(40, "select first_value(struct(a, a)) as a from PREV", "select count(*) as n from LAST")), "too large to be planned"),
        (format!("create table x as {}", withs(40, "select [struct(a, a)] as a from PREV", "select a from LAST")), "CREATE is not answered"),
        (withs(12, "select x.a from PREV x join PREV y on x.a = y.a", "select count(*) as n from LAST"), "too many joins"),
        (format!("{}select 1 as n{}", "with q as (".repeat(40), ") select n from q".repeat(40)), "too many `with`s in one another"),
        (format!("select {}'a'{} as n", "position(".repeat(40), ")".repeat(40)), "too many `position(` in one another"),
        ("explain ".repeat(100_000) + "select 1", "of another EXPLAIN"),
        (format!("select arrow_cast(null, '{}Int32{}') as n", "List(".repeat(100_000), ")".repeat(100_000)), "100000 levels"),
    ] {
        let (status, said) = ask(&sql);
        assert!(status == "400" && said.contains(says), "{}: {said}", &sql[..80.min(sql.len())]);
    }
    // Forty that double a column are answered, whether rows are kept by it or
    // not: written out it is of 2 to the 40th parts, and it is made first. And
    // so is the program: it is the one that was started.
    assert_eq!(ask(&withs(40, twice, "select count(*) as n from LAST where a = 1")), ("200".to_string(), "n\n0\n".to_string()));
    assert_eq!(ask(&withs(40, twice, "select max(a) as n from LAST")), ("200".to_string(), format!("n\n{}\n", 1u64 << 40)));
    assert_eq!(ask(&withs(40, twice, "select a as n from LAST order by a")), ("200".to_string(), format!("n\n0\n{}\n", 1u64 << 40)));
    // A type of nearly as many levels as one may have.
    assert_eq!(ask(&format!("select arrow_cast(null, '{}Int32{}') is null as n", "List(".repeat(990), ")".repeat(990))), ("200".to_string(), "n\ntrue\n".to_string()));
    assert_eq!(ask("select 1 as n"), ("200".to_string(), "n\n1\n".to_string()));
}

/// The command line asks on a thread like the server's, and not on the one
/// the program begins on: its stack is the system's, and a question of 1,990
/// casts ended the program there.
#[test]
fn a_question_asked_from_the_command_line_has_the_same_stack() {
    let dir = directory("command");
    let run = |sql: String| {
        let table = format!("logs=file://{}", dir.display());
        let ran = Command::new(env!("CARGO_BIN_EXE_siglake-query")).args(["sql", "--table", &table]).arg(sql).stdin(Stdio::null()).output().unwrap();
        (ran.status.code(), String::from_utf8_lossy(&ran.stdout).into_owned() + &String::from_utf8_lossy(&ran.stderr))
    };
    for one in ["::int", "::bigint::int", " is null"] {
        let of = |n: usize| format!("select 1{} as n", one.repeat(n / one.matches("::").count().max(1)));
        let (code, said) = run(of(1_990));
        assert!(code == Some(0) && said.contains("\"n\":"), "{one}: {code:?}: {said}");
        let (code, said) = run(of(10_000));
        assert!(code == Some(1) && said.contains("the question is too long a chain"), "{one}: {code:?}: {said}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every thread that may parse a question, or walk or plan or answer one,
/// has the stack the bounds were measured with: read of the started program,
/// as Linux says where each thread stands and what is mapped around it.
#[cfg(target_os = "linux")]
#[test]
fn every_thread_that_reads_a_question_has_the_stack_for_it() {
    let reader = started("stacks", &["--listen", "127.0.0.1:0", "--long-threads", "1"], &[]);
    assert_eq!(ask(&reader, &[], "select count(*) as n from range(0, 10)").0, "200");
    let process = format!("/proc/{}", reader.child.as_ref().unwrap().id());
    // A thread that has only begun has the name of the one that began it, and what
    // answered need not have waited for the one thread of the long questions: on a
    // machine with much else to do that may begin later. All are looked at once each
    // kind goes by its own name.
    let kinds = ["siglake-http", "siglake-long", "tokio-rt-worker"];
    let began = Instant::now();
    loop {
        let threads = std::fs::read_dir(format!("{process}/task")).unwrap();
        let named: Vec<_> = threads.filter_map(|thread| std::fs::read_to_string(thread.ok()?.path().join("comm")).ok()).collect();
        if kinds.iter().all(|kind| named.iter().any(|name| name.trim() == *kind)) {
            break;
        }
        assert!(began.elapsed() < Duration::from_secs(10), "not every kind of thread has begun: {named:?}");
        std::thread::sleep(Duration::from_millis(1));
    }
    let mut seen = std::collections::BTreeSet::new();
    for thread in std::fs::read_dir(format!("{process}/task")).unwrap() {
        let thread = thread.unwrap().path();
        let named = || std::fs::read_to_string(thread.join("comm")).map(|name| name.trim().to_string()).unwrap_or_default();
        let name = named();
        if !kinds.contains(&name.as_str()) {
            continue;
        }
        // The call it waits in, its arguments, and its stack's end; or that
        // it runs, which is over in a moment.
        let at = (0..1_000).find_map(|_| {
            let call = std::fs::read_to_string(thread.join("syscall")).ok()?;
            let at = call.split_whitespace().nth(7).and_then(|at| u64::from_str_radix(at.trim_start_matches("0x"), 16).ok());
            if at.is_none() {
                std::thread::sleep(Duration::from_millis(1));
            }
            at
        });
        // One that has only begun may have taken its own name since.
        if named() != name {
            continue;
        }
        let at = at.unwrap_or_else(|| panic!("{name} never waits"));
        let maps = std::fs::read_to_string(format!("{process}/maps")).unwrap();
        let mapped = maps.lines().find_map(|line| {
            let (from, to) = line.split_whitespace().next()?.split_once('-')?;
            let (from, to) = (u64::from_str_radix(from, 16).ok()?, u64::from_str_radix(to, 16).ok()?);
            (from..to).contains(&at).then_some(to - from)
        });
        assert!(mapped.unwrap() >= 60 << 20, "{name} has {} KiB", mapped.unwrap() >> 10);
        seen.insert(name);
    }
    assert_eq!(seen.iter().map(String::as_str).collect::<Vec<_>>(), kinds);
}

/// An answer sent whole is held whole, so one that is too long is refused
/// before the memory for it is taken: 1.0.1 took what there was, and the
/// system ended it. The first here would be 2 GB, twice over while the reply
/// is made of it; the others are one row, which is written whole or not, and
/// the last two hold one text in many places.
///
/// The first reader has that bound alone: what a step is about to make is not
/// asked for, nor is one value held to a length, for by these some are refused
/// first, and which depends on the memory of the machine. The second has them
/// as they are untold: there each is refused as well, by one or another.
#[test]
fn an_answer_too_long_to_be_sent_whole_is_refused_before_its_memory_is_taken() {
    let one = "arrow_cast(repeat('x', 1000000 + value), 'Utf8View')";
    let of = |letters: u64, rows: u64| format!("select repeat('x', {letters} + value % 2) as s from range(0, {rows})");
    let long = [of(20_000, 100_000), of(300_000_000, 1), format!("select array_repeat({one}, 3000) as s from range(0, 1)"), format!("select map(['k'], [array_repeat(named_struct('a', {one}), 3000)]) as s from range(0, 1)")];
    for (name, bounds) in [("long", &["--memory-full-mib", "0", "--longest-value-mib", "0"][..]), ("long-untold", &[])] {
        // One thread: each makes a batch of the rows, whatever becomes of them.
        let reader = started(name, &[&["--listen", "127.0.0.1:0", "--threads", "1", "--max-answer-bytes", "50000000"], bounds].concat(), &[]);
        let ask = |sql: &str| asked(reader.at, "POST /api/v1/sql HTTP/1.1", &["host: localhost", "content-type: application/json"], &format!("{{\"query\": \"{sql}\"}}"));
        for reply in long.iter().map(|sql| ask(sql)) {
            let refused = if bounds.is_empty() { ["507", "400"].contains(&status(&reply)) } else { status(&reply) == "507" && reply.contains("50000000 bytes") };
            assert!(refused, "{name}, {} bytes: {}", reply.len(), &reply[..reply.len().min(1000)]);
        }
        // The most the process has held, as Linux says it.
        if let Ok(said) = std::fs::read_to_string(format!("/proc/{}/status", reader.child.as_ref().unwrap().id())) {
            let most: u64 = said.lines().find_map(|line| line.strip_prefix("VmHWM:")?.split_whitespace().next()?.parse().ok()).unwrap();
            assert!(most < 900 << 10, "{name}: the reader has held {most} KiB");
        }
        let reply = ask(&of(20_000, 1_000));
        assert!(status(&reply) == "200" && reply.len() > 20_000_000, "{name}, {} bytes: {}", reply.len(), &reply[..reply.len().min(1000)]);
    }
}

/// A question that takes more memory than the reader may hold is refused,
/// and the reader goes on: it answers the others, or refuses one that asks
/// for more in that moment, and has its memory back after. The greedy one
/// here keeps the different ones of 40 million numbers over a window, which it
/// neither counts as it takes them nor asks for before. The watch of the reader's memory gives it up, unless a step of
/// it asks for more between two looks and is refused first, so it is asked
/// until the watch has: without the watch it never is.
///
/// How much the reader held at the most is printed and not judged. The
/// watch looks every few milliseconds, and no step is stopped in the
/// middle: what sixteen threads take meanwhile, and what the step they are
/// in takes to its end, has no bound that holds on every machine. Of runs
/// with the mark at 1 GiB most held 1.2, and some over 3.
#[test]
fn a_question_that_takes_more_than_the_reader_may_hold_is_given_up_and_the_others_go_on() {
    let reader = started("watched", &["--listen", "127.0.0.1:0", "--memory-full-mib", "1024", "--memory-ahead-ms", "150"], &[]);
    // Lists of texts, as were asked here before, are refused now before they are made.
    // This rests on `array_agg(distinct ...)` over a window not asking for what it
    // keeps before it keeps it: the day that step asks first, this one is refused
    // as the first was, and the watch is to be given another question here.
    let greedy = "select max(array_length(l)) as n from (select array_agg(distinct value) over (partition by value % 7) as l from range(0, 40000000))";
    let short = "select sum(value) as n from range(0, 100000)";
    let answered = |(status, said): &(String, String)| status == "200" && said.contains("4999950000");
    // In the reader's words, or in those of the step that asked.
    let refused = |(status, said): &(String, String)| status == "507" && said.contains("\"kind\":\"memory\"");
    std::thread::scope(|threads| {
        let others = threads.spawn(|| (0..200).map(|_| ask(&reader, &[], short)).collect::<Vec<_>>());
        let given_up = (0..10).any(|_| {
            let told = ask(&reader, &[], greedy);
            assert!(refused(&told), "{}: {}", told.0, &told.1[..told.1.len().min(1000)]);
            told.1.contains("the question was given up: it held")
        });
        assert!(given_up, "refused ten times, and given up by the watch in none");
        for told in others.join().unwrap() {
            assert!(answered(&told) || refused(&told), "{told:?}");
        }
    });
    // What it held comes back as its tasks end.
    let began = Instant::now();
    loop {
        let told = ask(&reader, &[], short);
        if answered(&told) {
            break;
        }
        assert!(refused(&told) && began.elapsed() < Duration::from_secs(20), "{told:?}");
        std::thread::sleep(Duration::from_millis(50));
    }
    let counted = asked(reader.at, "GET /metrics HTTP/1.1", &["host: localhost"], "");
    assert!(counted.contains("\nsiglake_query_memory_full_given_up ") && !counted.contains("\nsiglake_query_memory_full_given_up 0\n"), "{counted}");
    // As Linux says it.
    if let Ok(said) = std::fs::read_to_string(format!("/proc/{}/status", reader.child.as_ref().unwrap().id())) {
        eprintln!("the most the reader held, with its mark at 1024 MiB: {}", said.lines().find_map(|line| line.strip_prefix("VmHWM:")).unwrap_or_default().trim());
    }
}

/// One step of a plan's making is one turn of a thread, and is not ended when
/// its asker is gone: in 1.0.1 as many plans without an end as a reader had
/// threads kept it from every answer after them. Here are eight, as many as
/// it answers at once, of a reader with four threads and none to spare. It
/// plans four of them at once, each beside its threads. Half of their askers
/// go, and the others are told that their time is over; and those that
/// waited to be planned are gone with that.
#[test]
fn questions_whose_plans_have_no_end_keep_no_other_from_its_answer_and_the_reader_says_how_many_they_are() {
    // With the bounds as a reader has them untold, such a question is refused
    // before it is planned: this is of one that gets through all the same.
    let reader = started("endless", &["--listen", "127.0.0.1:0", "--threads", "4", "--max-questions", "8", "--unwell-at", "4", "--max-planning-seconds", "0", "--max-filter-parts", "0"], &[]);
    let steps = chain(20, &|i| format!("t{} as (select cast(cast(a as varchar) in ('1', '2') as int) as a, b from t{i})", i + 1), ", ");
    let endless = format!("with t0 as (select 1 as a, 2 as b), {steps} select a from t20 where a = 1 or false limit 1");
    let get = |path: &str| asked(reader.at, &format!("GET {path} HTTP/1.1"), &["host: localhost"], "");
    assert_eq!(status(&get("/healthz")), "200");
    std::thread::scope(|threads| {
        for goes in [true, false].repeat(4) {
            let (endless, at) = (&endless, reader.at);
            threads.spawn(move || {
                let lines = ["host: localhost", "content-type: application/json"];
                if goes {
                    let body = format!("{{\"query\": \"{endless}\"}}");
                    let mut stream = TcpStream::connect_timeout(&at, Duration::from_secs(10)).unwrap();
                    stream.write_all(format!("POST /api/v1/sql HTTP/1.1\r\n{}\r\ncontent-length: {}\r\n\r\n{body}", lines.join("\r\n"), body.len()).as_bytes()).unwrap();
                    std::thread::sleep(Duration::from_secs(3));
                } else {
                    let reply = asked(at, "POST /api/v1/sql HTTP/1.1", &lines, &format!("{{\"query\": \"{endless}\", \"timeout_ms\": 3000}}"));
                    assert_eq!(status(&reply), "504", "{reply}");
                }
            });
        }
    });
    // Their places are given back, and there is a thread for others.
    let began = Instant::now();
    while ask(&reader, &[], "select sum(value) as n from range(0, 100000)").1 != "n\n4999950000\n" {
        assert!(began.elapsed() < Duration::from_secs(20), "no other question is answered");
        std::thread::sleep(Duration::from_millis(20));
    }
    while !get("/metrics").contains("\nsiglake_query_questions_left_at_work 4\n") {
        assert!(began.elapsed() < Duration::from_secs(20), "{}", get("/metrics"));
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!((status(&get("/healthz")), status(&get("/readyz"))), ("503", "503"));
    // The reader counts them and then says so: one that is ended between the two
    // has not said it.
    let of_them = |line: &String| line.contains("whose asker is gone is still at work");
    while !reader.said.lock().unwrap().iter().any(of_them) {
        assert!(began.elapsed() < Duration::from_secs(20), "{:#?}", reader.said.lock().unwrap());
        std::thread::sleep(Duration::from_millis(20));
    }
    // The log says how long the first of them is, and nothing that it asked.
    let said = reader.ended();
    let of_them: Vec<&String> = said.iter().filter(|line| of_them(line)).collect();
    assert!(of_them.len() == 1 && of_them[0].contains(&format!("{} bytes, sha256 ", endless.len())), "{said:#?}");
    assert!(!said.iter().any(|line| line.contains("varchar")), "{said:#?}");
}

/// The seconds of a processor that the process `pid` has had since it
/// began, for itself and the system for it, every thread of it: Linux
/// says them in `/proc/<pid>/stat`, in hundredths of a second. `None`
/// where there is no such file.
fn processor_seconds(pid: u32) -> Option<f64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // What follows the program's name, which stands in brackets and may
    // hold anything: the process's state first, and the two times twelfth
    // and thirteenth.
    let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    let hundredths = |field: usize| fields.get(field)?.parse::<f64>().ok();
    Some((hundredths(11)? + hundredths(12)?) / 100.0)
}

/// Whether a thread named `name` of the process `pid` has work: Linux says of
/// each thread, in `/proc/<pid>/task/<thread>/stat`, that it runs (`R`), and
/// says the same of one that would and waits for a processor, however long
/// others have them all. One that has nothing to do sleeps (`S`).
fn has_work(pid: u32, name: &str) -> bool {
    let threads = std::fs::read_dir(format!("/proc/{pid}/task")).expect("the reader's threads");
    let stats = threads.filter_map(|thread| std::fs::read_to_string(thread.ok()?.path().join("stat")).ok());
    // The name stands in brackets, and what the thread is at after it.
    stats.filter(|stat| stat.contains(&format!(" ({name}) R "))).count() > 0
}

/// A reader with no descriptor left cannot take the next connection.
/// It says so, once and not for each try, goes on, and takes
/// connections again when it has descriptors: 1.0.1 ended there, and
/// what it was answering with it.
///
/// And it waits between its tries. The connection it could not take
/// goes on waiting, so the listener stays ready and a reader that tried
/// again at once would have one of its threads do nothing else: the
/// processor time the whole process has had is read before and after a
/// second of this, and is to be far under the second that such a thread
/// takes. (On Linux, where the reader's tests are run; elsewhere the
/// time cannot be read so, and that part is left out.)
#[test]
fn with_no_descriptor_left_the_program_says_that_it_cannot_take_a_connection_and_takes_them_again_when_it_can() {
    const ROOM: u32 = 64;
    let mut reader = started_as("room", |dir| serving_with_room(ROOM, dir, &["--listen", "127.0.0.1:0"]));
    // Twice the connections it has room for, and nothing asked on any.
    // The system ends each handshake itself and keeps the connection
    // until the program takes it, so every one of them is made.
    let held: Vec<TcpStream> = (0..2 * ROOM).map(|n| TcpStream::connect_timeout(&reader.at, Duration::from_secs(10)).unwrap_or_else(|why| panic!("connection {n}: {why}"))).collect();
    let could_not = |reader: &Started| reader.said.lock().unwrap().iter().filter(|line| line.contains("a connection could not be taken")).count();
    // It says that it could not take one, with why and that it goes on.
    let began = Instant::now();
    while could_not(&reader) == 0 {
        let ended = reader.child.as_mut().unwrap().try_wait().unwrap();
        assert!(ended.is_none() && began.elapsed() < Duration::from_secs(30), "the reader did not say that it could not take a connection ({ended:?}): {:#?}", reader.said.lock().unwrap());
        std::thread::sleep(Duration::from_millis(10));
    }
    // A second on, which is some ten tries more: it is there, has said
    // it once, and has had next to nothing of a processor meanwhile.
    let pid = reader.child.as_ref().unwrap().id();
    let (before, began) = (processor_seconds(pid), Instant::now());
    std::thread::sleep(Duration::from_secs(1));
    let (after, passed) = (processor_seconds(pid), began.elapsed().as_secs_f64());
    let ended = reader.child.as_mut().unwrap().try_wait().unwrap();
    assert!(ended.is_none(), "the reader ended ({ended:?}): {:#?}", reader.said.lock().unwrap());
    assert_eq!(could_not(&reader), 1, "{:#?}", reader.said.lock().unwrap());
    let said = reader.said.lock().unwrap().iter().find(|line| line.contains("a connection could not be taken")).cloned().unwrap();
    assert!(said.contains("os error") && said.contains("the reader goes on") && said.contains("tries again every") && said.contains("waits in the system's queue"), "{said}");
    if cfg!(target_os = "linux") {
        let had = after.expect("the reader's processor time after") - before.expect("the reader's processor time before");
        assert!(had < passed / 4.0, "the reader had {had:.2} s of a processor in {passed:.2} s in which it could take no connection: it does not wait between its tries");
    }
    // The connections let go of, it has descriptors again: one made now
    // is taken and what is asked on it answered.
    drop(held);
    let host = format!("host: {}", reader.at);
    let reply = asked(reader.at, "GET /api/v1/version HTTP/1.1", &[host.as_str()], "");
    assert_eq!(status(&reply), "200", "{reply}");
    drop(reader.ended());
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

/// A table new in `dir`, of four records that are not alike.
fn four_records(dir: &Path) {
    use object_store::ObjectStoreExt;
    use siglake::batch::{LogBatchBuilder, Shape};
    use siglake::iceberg::{DataFile, Table, TableOptions};
    use siglake::parquet_out::{encode_as, writer_properties, ParquetOptions};
    use siglake::sink::{SinkSpec, Store};
    const FIRST: i64 = 1_700_000_000_000_000_000;
    let mut records = LogBatchBuilder::new();
    for n in 0..4 {
        records.push_timestamp(FIRST + n);
        records.observed_ns.push(0);
        records.trace_id.push(&[]);
        records.span_id.push(&[]);
        records.flags.push(0);
        records.sev_num.push(9);
        records.body.push(format!("record {n}").as_bytes());
        for text in [&mut records.sev_text, &mut records.event_name] {
            text.push(b"");
        }
        for said in [&mut records.service, &mut records.res_schema_url, &mut records.scope_schema_url, &mut records.scope_name, &mut records.scope_version] {
            said.push(b"");
        }
        for (texts, typed) in [(&mut records.log_attrs, &mut records.log_typed), (&mut records.res_attrs, &mut records.res_typed), (&mut records.scope_attrs, &mut records.scope_typed)] {
            texts.end_row();
            typed.end_row();
        }
    }
    let file = encode_as(&records.finish().0, &writer_properties(&ParquetOptions::default(), Shape::Otel).unwrap(), 0, Vec::new(), false).unwrap();
    let making = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    making.block_on(async {
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let path = "data/four.parquet";
        store.store.put(&store.key(path), file.bytes.clone().into()).await.unwrap();
        let file = DataFile { path: store.url_for(path), size: file.bytes.len() as u64, rows: 4, min_ts_ns: FIRST, max_ts_ns: FIRST + 3, sorted: true, day: None, stats: None, index: None, index_blob: None };
        table.append(&[file], None).await.unwrap();
    });
}

/// A reader told to end does not wait for a thread of its long questions
/// that is at work: it ends in the time it gives the answers under way, of
/// which there is none here, and not when the thread does. The question is
/// over for its asker, whose time was short, and one step of it goes on for
/// far longer than this test does: two texts of some 50,000 letters are
/// compared letter by letter, four times in one turn.
#[test]
fn a_reader_told_to_end_does_not_wait_for_a_long_questions_thread_at_work() {
    let records = directory("long-thread-records");
    four_records(&records);
    let table = format!("four=file://{}", records.display());
    let mut reader = started("long-thread", &["--table", &table, "--long-rows", "1", "--long-threads", "2", "--listen", "127.0.0.1:0"], &[]);
    let host = format!("host: {}", reader.at);
    let question = r#"{"query": "select severity_number, sum(levenshtein(repeat(body, 6000), repeat(body, 5999))) as far from four group by severity_number", "timeout_ms": 1000}"#;
    let reply = asked(reader.at, "POST /api/v1/sql HTTP/1.1", &[host.as_str(), "content-type: application/json"], question);
    assert_eq!(status(&reply), "504", "{reply}");
    let told = asked(reader.at, "GET /metrics HTTP/1.1", &[host.as_str()], "");
    assert!(told.contains("siglake_query_long_questions{by=\"rows\"} 1\n"), "{told}");
    // Its thread is at work still, on a machine that has a processor for it
    // and on one that has not: a step that is over leaves it asleep. It is at
    // the last look as well, or the reader would have nothing to wait for.
    let pid = reader.child.as_ref().unwrap().id();
    if cfg!(target_os = "linux") {
        let looks: Vec<bool> = (0..25)
            .map(|_| {
                std::thread::sleep(Duration::from_millis(20));
                has_work(pid, "siglake-long")
            })
            .collect();
        let at_work = looks.iter().filter(|at_work| **at_work).count();
        assert!(at_work > looks.len() / 2 && looks[looks.len() - 1], "a thread of the long questions had work at {at_work} of these looks in half a second: the question's step is over: {looks:?}");
    }
    let asked = Instant::now();
    assert!(Command::new("kill").arg("-TERM").arg(pid.to_string()).status().unwrap().success());
    let ended = loop {
        if let Some(status) = reader.child.as_mut().unwrap().try_wait().unwrap() {
            break status;
        }
        assert!(asked.elapsed() < Duration::from_secs(30), "the reader did not end");
        std::thread::sleep(Duration::from_millis(5));
    };
    let took = asked.elapsed();
    assert!(ended.success() && took < Duration::from_secs(5), "{ended:?} after {took:?}: {:#?}", reader.ended());
    let _ = std::fs::remove_dir_all(&records);
}
