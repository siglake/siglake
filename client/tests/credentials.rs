//! Tokens: what holds one, where one goes, and where one is never written.

mod common;

use std::os::unix::fs::PermissionsExt;
use std::process::Stdio;
use std::time::Duration;

use common::*;
use serde_json::Value;
use siglake_client::config::{Connection, Environment, Profile, Profiles};

const WAIT: Duration = Duration::from_secs(20);
const TOKEN: &str = "sk-test-0123456789abcdef";

fn with_stdin(mut command: std::process::Command, text: &str) -> Ran {
    use std::io::Write;
    command.stdin(Stdio::piped());
    let mut running = started(command);
    running.child.stdin.take().unwrap().write_all(text.as_bytes()).unwrap();
    running.ended(WAIT)
}

fn notices(err: &str) -> Vec<Value> {
    err.lines().filter_map(|line| serde_json::from_str::<Value>(line).ok()).filter(|line| line.get("notice").is_some()).collect()
}

#[test]
fn a_token_over_plain_http_to_another_machine_is_said_once() {
    // An address of the range kept for examples: nothing answers there, and what is said is said before asking.
    let away = "http://192.0.2.1:9";
    let short = ["--connect-timeout", "300ms", "--errors", "json"];
    for command in [vec!["sql", "select 1"], vec!["tables"], vec!["describe", "acme.logs"], vec!["explain", "select 1"], vec!["status"]] {
        let mut with_token = siglake(&[&command[..], &["--endpoint", away], &short].concat());
        with_token.env("SIGLAKE_TOKEN", TOKEN);
        let ran_with = ran(with_token, WAIT);
        let said = notices(&ran_with.err);
        assert_eq!(said.len(), 1, "{command:?}: {}", ran_with.err);
        assert_eq!((said[0]["notice"].as_str(), said[0]["endpoint"].as_str()), (Some("token_in_the_clear"), Some(away)), "{command:?}");
        assert!(said[0]["message"].as_str().unwrap().contains("192.0.2.1:9 over http"), "{}", said[0]);
        assert!(!ran_with.err.contains(TOKEN) && !ran_with.out().contains(TOKEN), "{command:?}: the token is not said");
        assert_eq!(ran_with.failure()["kind"], "connect", "{command:?}: and the command goes on to ask");

        // Without a token nothing goes in the clear.
        let without = ran(siglake(&[&command[..], &["--endpoint", away], &short].concat()), WAIT);
        assert_eq!(notices(&without.err).len(), 0, "{command:?}: {}", without.err);
    }
    // Not over https, and not to this machine by any of its names.
    for quiet in ["https://192.0.2.1:9", "http://127.0.0.1:1", "http://localhost:1", "http://LOCALHOST.:1", "http://[::1]:1", "http://127.8.9.10:1", "http://reader.localhost:1", "http://[::ffff:127.0.0.1]:1"] {
        let mut command = siglake(&[&["sql", "select 1", "--endpoint", quiet], &short[..]].concat());
        command.env("SIGLAKE_TOKEN", TOKEN);
        let ran = ran(command, WAIT);
        assert_eq!(notices(&ran.err).len(), 0, "{quiet}: {}", ran.err);
    }
    // To a name that is not this machine's it is; -q leaves it out; in words it is words.
    for (more, count) in [(vec![], 1), (vec!["-q"], 0)] {
        let mut command = siglake(&[&["sql", "select 1", "--endpoint", "http://localhost.example.com:9", "--connect-timeout", "300ms", "--errors", "json"], &more[..]].concat());
        command.env("SIGLAKE_TOKEN", TOKEN);
        let ran = ran(command, WAIT);
        assert_eq!(notices(&ran.err).len(), count, "{more:?}: {}", ran.err);
    }
    let mut in_words = siglake(&["sql", "select 1", "--endpoint", away, "--connect-timeout", "300ms", "--errors", "text"]);
    in_words.env("SIGLAKE_TOKEN", TOKEN);
    let ran_words = ran(in_words, WAIT);
    assert!(ran_words.err.starts_with("siglake: the token goes to 192.0.2.1:9 over http and not https"), "{}", ran_words.err);

    // The MCP server says it where it starts, on standard error, and serves.
    let mut mcp = siglake(&["mcp", "--endpoint", away, "--errors", "json"]);
    mcp.env("SIGLAKE_TOKEN", TOKEN);
    let ran_mcp = with_stdin(mcp, "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n");
    assert_eq!((ran_mcp.code, notices(&ran_mcp.err).len()), (Some(0), 1), "{ran_mcp:?}");
    assert_eq!(ran_mcp.out().trim(), "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}");
}

#[test]
fn a_token_file_is_read_as_far_as_a_token_may_be_long() {
    let dir = scratch_dir("token-files");
    // Longer than any token: refused, and not sent.
    let long = dir.join("long");
    std::fs::write(&long, "a".repeat(1024 * 1024)).unwrap();
    let fake = Fake::apart(vec![reply(whole("200 OK", "text/csv", "", "n\n1\n"))]);
    let ran_long = ran(siglake(&["sql", "select 1", "--endpoint", &fake.url(), "--token-file", long.to_str().unwrap()]), WAIT);
    assert_eq!(ran_long.code, Some(14), "{:?} {}", ran_long.code, &ran_long.err[..ran_long.err.len().min(300)]);
    assert!(ran_long.failure()["error"].as_str().unwrap().contains("is longer than 65536 bytes"), "{}", &ran_long.err[..300.min(ran_long.err.len())]);
    assert_eq!(fake.requests().len(), 0);
    // And a profile is not given such a file to keep.
    let config = dir.join("config.toml");
    let mut set = siglake(&["profile", "set", "work", "--endpoint", "http://127.0.0.1:1", "--token-file", long.to_str().unwrap()]);
    set.env("SIGLAKE_CONFIG", &config);
    assert_eq!(ran(set, WAIT).code, Some(14));
    assert!(!config.exists());

    // Who else may read a token file is not looked at: a mounted secret is often readable by all, by design.
    let mounted = dir.join("mounted");
    std::fs::write(&mounted, format!("{TOKEN}\n")).unwrap();
    std::fs::set_permissions(&mounted, std::fs::Permissions::from_mode(0o644)).unwrap();
    let fake = Fake::apart(vec![reply(whole("200 OK", "text/csv", "", "n\n1\n"))]);
    let ran_mounted = ran(siglake(&["sql", "select 1", "--endpoint", &fake.url(), "--token-file", mounted.to_str().unwrap()]), WAIT);
    assert_eq!(ran_mounted.code, Some(0), "{ran_mounted:?}");
    assert!(fake.requests()[0].to_lowercase().contains(&format!("authorization: bearer {TOKEN}")));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_token_from_standard_input_is_its_first_line_and_not_cut_short() {
    use std::io::Write;
    // The line ends and the command asks the reader with it: it does not
    // wait for standard input itself to end.
    let fake = Fake::apart(vec![reply(whole("200 OK", "text/csv", "", "n\n1\n"))]);
    let mut command = siglake(&["sql", "select 1", "--endpoint", &fake.url(), "--token-stdin"]);
    command.stdin(Stdio::piped());
    let mut running = started(command);
    let mut input = running.child.stdin.take().unwrap();
    input.write_all(format!("{TOKEN}\n").as_bytes()).unwrap();
    input.flush().unwrap();
    let done = running.ended(WAIT);
    assert_eq!(done.code, Some(0), "{done:?}");
    let asked = fake.requests();
    assert_eq!(asked.len(), 1, "{done:?}");
    assert!(asked[0].to_lowercase().contains(&format!("authorization: bearer {TOKEN}")));
    drop(input);

    // A line longer than a token may be is refused, and nothing is asked of
    // the reader: the command ends as soon as it has read its limit, and
    // what is left of the line is not written.
    let fake = Fake::apart(vec![reply(whole("200 OK", "text/csv", "", "n\n1\n"))]);
    let mut command = siglake(&["sql", "select 1", "--endpoint", &fake.url(), "--token-stdin", "--errors", "json"]);
    command.stdin(Stdio::piped());
    let mut running = started(command);
    let mut input = running.child.stdin.take().unwrap();
    let long = format!("{}\n", "a".repeat(70_000));
    let writing = std::thread::spawn(move || {
        let _ = input.write_all(long.as_bytes());
    });
    let done = running.ended(WAIT);
    writing.join().unwrap();
    assert_eq!(done.code, Some(14), "{done:?}");
    assert!(done.failure()["error"].as_str().unwrap().contains("longer than 65536 bytes"), "{}", done.err);
    assert_eq!(fake.requests().len(), 0);
}

#[test]
fn a_profile_given_another_address_does_not_keep_the_token_of_the_first() {
    let dir = scratch_dir("moved");
    let config = dir.join("config.toml");
    let profile = |args: &[&str]| {
        let mut command = siglake(&[&["profile"], args].concat());
        command.env("SIGLAKE_CONFIG", &config);
        command
    };
    let kept = || Profiles::read(&config).unwrap().profiles["work"].clone();
    let set = with_stdin(profile(&["set", "work", "--endpoint", "https://ask.example.com/teama", "--token-stdin"]), &format!("{TOKEN}\n"));
    assert_eq!((set.code, set.out().trim()), (Some(0), "profile work kept: https://ask.example.com/teama, with a token, in use"), "{set:?}");

    // The same address said again, in other letters: the token stays.
    let same = ran(profile(&["set", "work", "--endpoint", "HTTPS://ASK.example.com:443/teama/"]), WAIT);
    assert_eq!(same.code, Some(0), "{same:?}");
    assert!(same.out().contains("with a token"), "{}", same.out());
    assert_eq!(kept().token.as_deref(), Some(TOKEN));

    // Another address and no token for it: the kept one is taken away, and the command says so.
    let moved = ran(profile(&["set", "work", "--endpoint", "https://ask.example.com/TeamA"]), WAIT);
    assert_eq!(moved.code, Some(0), "{moved:?}");
    assert!(moved.out().contains("without a token (the one kept was for HTTPS://ASK.example.com:443/teama/ and was taken away with that address"), "{}", moved.out());
    assert_eq!((kept().token, kept().token_file, kept().endpoint.as_str()), (None, None, "https://ask.example.com/TeamA"));
    assert!(!std::fs::read_to_string(&config).unwrap().contains(TOKEN));

    // Another address with its own token in the same command keeps that one; so does the path of a token's file.
    let own = with_stdin(profile(&["set", "work", "--endpoint", "https://other.example.com", "--token-stdin"]), "another-token\n");
    assert_eq!(own.code, Some(0), "{own:?}");
    assert_eq!(kept().token.as_deref(), Some("another-token"));
    let file = dir.join("token");
    std::fs::write(&file, TOKEN).unwrap();
    assert_eq!(ran(profile(&["set", "work", "--token-file", file.to_str().unwrap()]), WAIT).code, Some(0));
    let again = ran(profile(&["set", "work", "--endpoint", "http://127.0.0.1:7280"]), WAIT);
    assert!(again.out().contains("was taken away with that address"), "{}", again.out());
    assert_eq!((kept().token, kept().token_file), (None, None));
    // An address that is none is refused, and nothing of what is kept is changed for it.
    assert_eq!(ran(profile(&["set", "work", "--endpoint", "ask.example.com"]), WAIT).code, Some(14));
    assert_eq!(kept().endpoint, "http://127.0.0.1:7280");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn what_is_written_out_of_a_profile_for_a_person_has_no_token_in_it() {
    let dir = scratch_dir("written-out");
    let config = dir.join("config.toml");
    let mut profiles = Profiles { current: Some("work".into()), ..Profiles::default() };
    let mut work = Profile { endpoint: "https://ask.example.com".into(), token: Some(TOKEN.into()), ..Profile::default() };
    // What a later release keeps there may be as secret.
    work.other.insert("refresh".into(), toml::Value::String("sk-later-secret".into()));
    profiles.profiles.insert("work".into(), work.clone());
    profiles.other.insert("session".into(), toml::Value::String("sk-later-secret".into()));
    profiles.write(&config).unwrap();
    assert!(std::fs::read_to_string(&config).unwrap().contains(TOKEN), "the file keeps it");

    let connection = Connection { endpoint: None, profile: None, token_file: None, token_stdin: false, ca_file: None, connect_timeout: Duration::from_secs(10) };
    let resolved = connection.resolve(&Environment { token: None, config: config.clone() }, None).unwrap();
    assert_eq!(resolved.token.as_deref(), Some(TOKEN));
    for written in [format!("{profiles:?}"), format!("{profiles:#?}"), format!("{work:?}"), format!("{resolved:?}"), format!("{resolved:#?}"), format!("{:?}", Some(&resolved))] {
        assert!(!written.contains(TOKEN) && !written.contains("sk-later-secret"), "{written}");
        assert!(written.contains("ask.example.com") && written.contains("not shown"), "{written}");
    }
    assert!(format!("{profiles:?}").contains("\"refresh\"") && format!("{profiles:?}").contains("\"session\""), "the names of what it does not know are");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_profiles_file_is_changed_by_one_command_at_a_time() {
    let dir = scratch_dir("locked");
    let config = dir.join("config.toml");
    let profile = |args: &[&str]| {
        let mut command = siglake(&[&["profile"], args].concat());
        command.env("SIGLAKE_CONFIG", &config);
        command
    };
    assert_eq!(ran(profile(&["set", "first", "--endpoint", "http://127.0.0.1:1"]), WAIT).code, Some(0));

    // Twenty-four commands at once, each keeping a profile of its own: none is lost.
    let running: Vec<Running> = (0..24).map(|n| started(profile(&["set", &format!("p{n:02}"), "--endpoint", &format!("http://127.0.0.1:{}", 7000 + n)]))).collect();
    for run in running {
        let ran = run.ended(WAIT);
        assert_eq!(ran.code, Some(0), "{ran:?}");
    }
    let kept = Profiles::read(&config).unwrap();
    assert_eq!(kept.profiles.len(), 25, "{:?}", kept.profiles.keys().collect::<Vec<_>>());
    assert_eq!(kept.current.as_deref(), Some("first"));

    // While another holds the lock a command waits, and changes the file when it is let.
    let lock = std::fs::OpenOptions::new().write(true).open(dir.join(".config.toml.lock")).expect("the lock is a file beside the profiles file");
    lock.lock().unwrap();
    let mut waiting = started(profile(&["use", "p07"]));
    std::thread::sleep(Duration::from_millis(500));
    assert!(waiting.is_running(), "it waits for the lock");
    assert_eq!(Profiles::read(&config).unwrap().current.as_deref(), Some("first"), "and has changed nothing yet");
    // One that only reads does not wait.
    let listed = ran(profile(&["list", "--json"]), WAIT);
    assert_eq!(listed.code, Some(0), "{listed:?}");
    lock.unlock().unwrap();
    assert_eq!(waiting.ended(WAIT).code, Some(0));
    assert_eq!(Profiles::read(&config).unwrap().current.as_deref(), Some("p07"));

    // Nothing is left beside the file but the lock, and both are the owner's alone.
    let mut names: Vec<String> = std::fs::read_dir(&dir).unwrap().map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned()).collect();
    names.sort();
    assert_eq!(names, [".config.toml.lock", "config.toml"]);
    assert_eq!(std::fs::metadata(&config).unwrap().permissions().mode() & 0o777, 0o600);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_profiles_file_that_is_a_link_is_written_where_the_link_leads() {
    let dir = scratch_dir("linked");
    std::fs::create_dir(dir.join("dotfiles")).unwrap();
    let (link, target) = (dir.join("config.toml"), dir.join("dotfiles").join("siglake.toml"));
    std::os::unix::fs::symlink("dotfiles/siglake.toml", &link).unwrap();
    let profile = |args: &[&str]| {
        let mut command = siglake(&[&["profile"], args].concat());
        command.env("SIGLAKE_CONFIG", &link);
        command
    };
    // Not there yet, and then there.
    for (name, count) in [("one", 1), ("two", 2)] {
        let set = ran(profile(&["set", name, "--endpoint", "http://127.0.0.1:1"]), WAIT);
        assert_eq!(set.code, Some(0), "{set:?}");
        assert!(std::fs::symlink_metadata(&link).unwrap().file_type().is_symlink(), "the link is still a link");
        assert_eq!(Profiles::read(&target).unwrap().profiles.len(), count, "and the profiles are where it leads");
        assert_eq!(std::fs::metadata(&target).unwrap().permissions().mode() & 0o777, 0o600);
    }
    let mut beside: Vec<String> = std::fs::read_dir(dir.join("dotfiles")).unwrap().map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned()).collect();
    beside.sort();
    assert_eq!(beside, [".siglake.toml.lock", "siglake.toml"]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_reader_that_sends_the_asker_elsewhere_is_not_followed_and_the_token_goes_nowhere_else() {
    for status in ["301 Moved Permanently", "302 Found", "307 Temporary Redirect", "308 Permanent Redirect"] {
        let elsewhere = Fake::apart(vec![reply(whole("200 OK", "text/csv", "", "n\n1\n"))]);
        let location = format!("location: {}/api/v1/sql\r\n", elsewhere.url());
        let first = Fake::apart(vec![reply(whole(status, "text/html", &location, "<a href=\"elsewhere\">moved</a>"))]);
        let mut command = siglake(&["sql", "select 1", "--format", "csv", "--endpoint", &first.url(), "--errors", "json"]);
        command.env("SIGLAKE_TOKEN", TOKEN);
        let ran = ran(command, WAIT);
        assert_eq!((ran.code, ran.failure()["kind"].as_str(), ran.failure()["status"].as_u64()), (Some(15), Some("reply"), status[..3].parse().ok()), "{status}: {ran:?}");
        assert_eq!(first.requests().len(), 1, "{status}: asked once");
        assert!(first.requests()[0].to_lowercase().contains("authorization: bearer sk-test-"), "{status}");
        assert_eq!(elsewhere.taken(), 0, "{status}: and nothing went where it pointed, the token least of all");
        assert!(!ran.err.contains(TOKEN) && ran.out.is_empty(), "{status}: {ran:?}");
    }
}

#[test]
fn a_token_that_is_refused_is_in_nothing_the_command_says() {
    for (status, kind, words) in [("401 Unauthorized", "token", "no token this reader knows"), ("403 Forbidden", "token", "the token is not for workspace acme")] {
        let refusal = whole(status, "application/json", "", &serde_json::json!({"error": words, "kind": kind}).to_string());
        for command in [vec!["sql", "select 1"], vec!["tables"], vec!["describe", "acme.logs"], vec!["explain", "select 1"]] {
            for errors in ["json", "text"] {
                let fake = Fake::apart(vec![reply(refusal.clone()), reply(refusal.clone())]);
                let mut asked = siglake(&[&command[..], &["--endpoint", &fake.url(), "--errors", errors]].concat());
                asked.env("SIGLAKE_TOKEN", TOKEN);
                let ran = ran(asked, WAIT);
                assert_eq!(ran.code, Some(4), "{status} {command:?}: {ran:?}");
                assert!(ran.err.contains(words), "{status} {command:?}: the reader's words are said: {}", ran.err);
                assert!(!ran.err.contains(TOKEN) && !ran.out().contains(TOKEN), "{status} {command:?} {errors}: {ran:?}");
                assert!(fake.requests()[0].contains(TOKEN), "it was sent");
            }
        }
        // And status, which says where it asks and with what, says the token to nobody.
        for more in [vec![], vec!["--json"]] {
            let ready = reply(whole("200 OK", "text/plain", "", "ok"));
            let version = reply(whole("200 OK", "application/json", "", "{\"program\":\"siglake-query\",\"version\":\"1.0.1\",\"commit\":null}"));
            let fake = Fake::apart(vec![ready, version, reply(refusal.clone())]);
            let mut asked = siglake(&[&["status", "--endpoint", &fake.url(), "--errors", "json"], &more[..]].concat());
            asked.env("SIGLAKE_TOKEN", TOKEN);
            let ran = ran(asked, WAIT);
            assert_eq!(ran.code, Some(4), "{status}: {ran:?}");
            assert!(!ran.err.contains(TOKEN) && !ran.out().contains(TOKEN), "{status} {more:?}: {ran:?}");
            assert!(ran.out().contains(words), "{}", ran.out());
        }
    }
}
