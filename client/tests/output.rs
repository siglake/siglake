//! `-o FILE`: a file is there only when the answer is whole, keeps what the
//! file before it was allowed, and what is no file is never replaced.

mod common;

use std::io::Read;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use common::*;
use siglake_client::out::Sink;

const WAIT: Duration = Duration::from_secs(20);
const SOON: Duration = Duration::from_secs(5);
const CSV: &str = "n\n1\n2\n";

fn csv() -> Canned {
    reply(chunked("200 OK", "text/csv", &[CSV], &[("x-siglake-row-count", "2"), ("x-siglake-truncated", "false")]))
}

fn names_in(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned()).collect();
    names.sort();
    names
}

fn mode_of(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o7777
}

#[test]
fn what_is_no_file_is_written_to_and_never_replaced() {
    let dir = scratch_dir("special");

    // The place where nothing is kept.
    let fake = Fake::apart(vec![csv()]);
    let ran_null = ran(siglake(&["sql", "select 1", "--format", "csv", "-o", "/dev/null", "--endpoint", &fake.url()]), WAIT);
    assert_eq!((ran_null.code, ran_null.out.len()), (Some(0), 0), "{ran_null:?}");
    assert!(std::fs::metadata("/dev/null").unwrap().file_type().is_char_device());

    // Standard output by its name, where it is a pipe.
    let fake = Fake::apart(vec![csv()]);
    let ran_stdout = ran(siglake(&["sql", "select 1", "--format", "csv", "-o", "/dev/stdout", "--endpoint", &fake.url()]), WAIT);
    assert_eq!((ran_stdout.code, ran_stdout.out()), (Some(0), CSV.to_string()), "{ran_stdout:?}");

    // And where it is a file that already holds something: it is added to, as standard output is, and is the same file after.
    let log = dir.join("log.txt");
    std::fs::write(&log, "what was there\n").unwrap();
    let inode = std::fs::metadata(&log).unwrap().ino();
    let fake = Fake::apart(vec![csv()]);
    let mut command = siglake(&["sql", "select 1", "--format", "csv", "-o", "/dev/stdout", "--endpoint", &fake.url()]);
    command.stdout(std::fs::OpenOptions::new().append(true).open(&log).unwrap()).stderr(Stdio::piped());
    let ended = command.spawn().unwrap().wait_with_output().unwrap();
    assert_eq!(ended.status.code(), Some(0), "{}", String::from_utf8_lossy(&ended.stderr));
    assert_eq!(std::fs::read_to_string(&log).unwrap(), format!("what was there\n{CSV}"));
    assert_eq!(std::fs::metadata(&log).unwrap().ino(), inode);

    // A FIFO, with a program reading it.
    let fifo = dir.join("answers");
    assert!(Command::new("mkfifo").arg(&fifo).status().unwrap().success());
    let (read, heard) = std::sync::mpsc::channel();
    let from = fifo.clone();
    std::thread::spawn(move || {
        let mut all = String::new();
        let _ = std::fs::File::open(from).and_then(|mut fifo| fifo.read_to_string(&mut all));
        let _ = read.send(all);
    });
    let fake = Fake::apart(vec![csv()]);
    let running = started(siglake(&["sql", "select 1", "--format", "csv", "-o", fifo.to_str().unwrap(), "--endpoint", &fake.url()]));
    let got = heard.recv_timeout(WAIT);
    if got.is_err() {
        // Nothing was written to it: let its reader go.
        let _ = std::fs::OpenOptions::new().write(true).open(&fifo);
    }
    let ran_fifo = running.ended(WAIT);
    assert_eq!((ran_fifo.code, got.ok().as_deref()), (Some(0), Some(CSV)), "{ran_fifo:?}");
    assert!(std::fs::metadata(&fifo).unwrap().file_type().is_fifo(), "it is still the FIFO it was");
    assert_eq!(names_in(&dir), ["answers", "log.txt"], "and nothing was made beside it");

    // A directory is no place for an answer.
    let fake = Fake::apart(vec![csv()]);
    let ran_dir = ran(siglake(&["sql", "select 1", "--format", "csv", "-o", dir.to_str().unwrap(), "--endpoint", &fake.url()]), WAIT);
    assert_eq!(ran_dir.code, Some(17), "{ran_dir:?}");
    assert!(ran_dir.failure()["error"].as_str().unwrap().ends_with("is a directory"), "{}", ran_dir.err);
    assert_eq!(fake.requests().len(), 0, "and the reader is not asked for it");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_file_keeps_the_mode_it_had_and_a_link_is_written_through() {
    let dir = scratch_dir("modes");
    for mode in [0o640, 0o600, 0o664, 0o444] {
        let path = dir.join(format!("answer-{mode:o}.csv"));
        std::fs::write(&path, "an older answer").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        let fake = Fake::apart(vec![csv()]);
        let ran = ran(siglake(&["sql", "select 1", "-o", path.to_str().unwrap(), "--endpoint", &fake.url()]), WAIT);
        assert_eq!(ran.code, Some(0), "{ran:?}");
        assert_eq!((std::fs::read_to_string(&path).unwrap(), mode_of(&path)), (CSV.to_string(), mode), "{mode:o}");
    }
    // A new file is what any new file is: its owner reads and writes it.
    let new = dir.join("new.csv");
    let fake = Fake::apart(vec![csv()]);
    assert_eq!(ran(siglake(&["sql", "select 1", "-o", new.to_str().unwrap(), "--endpoint", &fake.url()]), WAIT).code, Some(0));
    assert_eq!(mode_of(&new) & 0o700, 0o600, "{:o}", mode_of(&new));

    // A name that is a link, to a file elsewhere and to one not there yet.
    std::fs::create_dir(dir.join("kept")).unwrap();
    for (link, target) in [("latest.csv", "kept/answer.csv"), ("first.csv", "kept/not-yet.csv")] {
        let (link, target) = (dir.join(link), dir.join(target));
        if target.ends_with("answer.csv") {
            std::fs::write(&target, "an older answer").unwrap();
            std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o640)).unwrap();
        }
        std::os::unix::fs::symlink(target.strip_prefix(&dir).unwrap(), &link).unwrap();
        let fake = Fake::apart(vec![csv()]);
        let ran = ran(siglake(&["sql", "select 1", "-o", link.to_str().unwrap(), "--endpoint", &fake.url()]), WAIT);
        assert_eq!(ran.code, Some(0), "{ran:?}");
        assert!(std::fs::symlink_metadata(&link).unwrap().file_type().is_symlink(), "{} is still a link", link.display());
        assert_eq!(std::fs::read_to_string(&target).unwrap(), CSV, "and the answer is where it leads");
    }
    assert_eq!(mode_of(&dir.join("kept/answer.csv")), 0o640);
    assert_eq!(names_in(&dir.join("kept")), ["answer.csv", "not-yet.csv"], "nothing is left beside them");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_part_beside_a_file_has_a_name_nobody_can_put_there_first() {
    let dir = scratch_dir("parts");
    let path = dir.join("answer.csv");
    // Another user of the directory, who knows the client's process and
    // what it is asked to write, puts a link where a part made of those
    // would be, to a file of the one who runs the client.
    let theirs = dir.join("victim.txt");
    std::fs::write(&theirs, "not the client's to write").unwrap();
    let foretold = dir.join(format!(".answer.csv.{}.part", std::process::id()));
    std::os::unix::fs::symlink(&theirs, &foretold).unwrap();

    let mut first = Sink::file(&path).unwrap();
    let mut second = Sink::file(&path).unwrap();
    let parts: Vec<String> = names_in(&dir).into_iter().filter(|name| name.ends_with(".part") && *name != foretold.file_name().unwrap().to_string_lossy()).collect();
    assert_eq!(parts.len(), 2, "two answers on their way to one name are two parts: {parts:?}");
    for part in &parts {
        let digits = part.strip_prefix(".answer.csv.").and_then(|part| part.strip_suffix(".part")).unwrap();
        assert!(digits.len() == 16 && digits.bytes().all(|digit| digit.is_ascii_hexdigit()), "{part}");
        assert_eq!(mode_of(&dir.join(part)) & 0o111, 0, "{part}");
    }
    first.write(b"the first\n").unwrap();
    second.write(b"the second\n").unwrap();
    first.finish().unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "the first\n");
    second.finish().unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "the second\n", "each whole, the later in place of the earlier");
    assert!(std::fs::symlink_metadata(&path).unwrap().file_type().is_file());
    assert_eq!(std::fs::read_to_string(&theirs).unwrap(), "not the client's to write");
    assert_eq!(names_in(&dir), [foretold.file_name().unwrap().to_string_lossy().into_owned(), "answer.csv".into(), "victim.txt".into()]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_command_that_is_interrupted_leaves_no_part_of_a_file() {
    for (name, number) in [("TERM", 15), ("INT", 2), ("HUP", 1)] {
        let dir = scratch_dir(&format!("interrupted-{name}"));
        let path = dir.join("answer.csv");
        std::fs::write(&path, "an older answer").unwrap();
        // A reader that sends the beginning of an answer and then nothing.
        let fake = Fake::apart(vec![holding(cut_short("text/csv", &["n\n1\n"]))]);
        let mut running = started(siglake(&["sql", "select 1", "-o", path.to_str().unwrap(), "--timeout", "60s", "--endpoint", &fake.url()]));
        assert!(soon(SOON, || fake.requests().len() == 1 && names_in(&dir).iter().any(|name| name.ends_with(".part"))), "the answer is on its way: {:?}", names_in(&dir));
        std::thread::sleep(Duration::from_millis(200));
        assert!(running.is_running());
        running.signal(name);
        let status = loop {
            match running.child.try_wait().unwrap() {
                Some(status) => break status,
                None => std::thread::sleep(Duration::from_millis(5)),
            }
        };
        let ran = running.ended(WAIT);
        assert_eq!(names_in(&dir), ["answer.csv"], "{name}: nothing is left beside the file");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "an older answer", "{name}: and the file is what it was");
        assert_eq!((status.signal(), ran.err.as_str(), ran.out.len()), (Some(number), "", 0), "{name}: ended as the signal ends a command, without a word");
        assert!(fake.closed_soon(1, SOON), "{name}: and the question is given up at the reader");
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn a_reader_of_a_pipe_that_goes_away_ends_the_command_without_a_word() {
    // What `-o >(head -1)` is: a pipe by a name, whose reader takes a line and leaves.
    let dir = scratch_dir("pipe-closed");
    let fifo = dir.join("answers");
    assert!(Command::new("mkfifo").arg(&fifo).status().unwrap().success());
    let from = fifo.clone();
    let (read, heard) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut first = [0u8; 2];
        let _ = std::fs::File::open(from).and_then(|mut fifo| fifo.read_exact(&mut first));
        let _ = read.send(first);
    });
    let rows = "1,some text of a row\n".repeat(64 * 1024);
    let fake = Fake::apart(vec![reply(chunked("200 OK", "text/csv", &["n,t\n", &rows, &rows], &[]))]);
    let running = started(siglake(&["sql", "select 1", "--format", "csv", "-o", fifo.to_str().unwrap(), "--endpoint", &fake.url()]));
    let ran = running.ended(WAIT);
    let first = heard.recv_timeout(Duration::from_secs(1)).ok();
    assert_eq!((ran.code, ran.err.as_str(), first.as_ref()), (Some(0), "", Some(b"n,")), "{:?} {:?}", ran.code, ran.err);
    assert!(std::fs::metadata(&fifo).unwrap().file_type().is_fifo());
    std::fs::remove_dir_all(dir).unwrap();
}
