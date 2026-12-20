//! What a workspace may send a server a second: limits, kept in a file.
//!
//! A server that is given the file (`--limits`, or the environment's
//! `SIGLAKE_LIMITS`) holds every workspace to what the file says of it, or
//! to what the file says of the workspaces it does not name. One that is
//! given no file holds none to anything. The file is JSON:
//!
//! ```json
//! {"default": {"mib_per_second": 64, "rows_per_second": 500000},
//!  "workspaces": {
//!    "acme": {"mib_per_second": 512, "burst_seconds": 5},
//!    "ours": {}
//!  }}
//! ```
//!
//! `mib_per_second` is of the requests' protobuf once decompressed, which
//! is what `siglake_bytes_in` counts, whatever they were sent as.
//! `rows_per_second` is of log records, spans and data points together. A
//! workspace is held to each that is given: one named with neither (`ours`
//! above) is held to nothing, whatever `default` says, and with no
//! `default` the workspaces the file does not name are held to nothing.
//!
//! A workspace that has sent less than it may has that to send at once,
//! up to `burst_seconds` seconds' worth (one, unless the file says
//! another). A request is taken while the workspace has anything left,
//! whatever the request's size, and what it takes beyond that is owed: a
//! request larger than a second's worth is taken, and the requests after
//! it are refused until it is paid for. So over any long time a workspace
//! is taken at its rate and no faster, and no request is too large for a
//! limit. One refused is answered 429, as a request is that a full server
//! has no room for, and its sender sends it again.
//!
//! Whether a request is taken does not depend on what is in it, so a
//! server asks ([`Limits::may_send`]) before it decompresses or counts the
//! request, and one refused costs it the reading and no more. What a
//! request held is counted against its workspace once it is taken
//! ([`Limits::took`]): requests that arrive together are all taken while
//! anything is left, and all owed for afterwards.
//!
//! The limit is this server's own. Of several servers each holds a
//! workspace to it, so that a workspace whose senders are spread over
//! three is taken at three times the rate; one limit for a whole fleet
//! needs the servers to tell each other what they take, which they do not.
//!
//! The file is looked at again every couple of seconds and read again when
//! it has changed, as the tokens' file is: in Kubernetes, by changing the
//! ConfigMap it is mounted from. A workspace whose limit changed starts
//! with a burst's worth. A file that does not parse changes nothing.
//!
//! The same file says what a workspace may ask of a reader that is given
//! it: `questions_at_once`, the most questions that read the workspace's
//! tables which one reader answers at once ([`Limits::of`]). A server
//! takes no notice of it and a reader none of the rates, so one file
//! serves both. It is each reader's own, as a rate is each server's.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};

use anyhow::{ensure, Context, Result};
use serde::Deserialize;

/// The environment variable that names the file when `--limits` does not.
pub const LIMITS_ENV: &str = "SIGLAKE_LIMITS";

/// Milliseconds between two looks at the file.
const LOOK_EVERY_MS: u64 = 2_000;

/// What one workspace may send a second.
#[derive(Deserialize, Clone, Copy, Debug, Default, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Limit {
    /// MiB of protobuf, decompressed.
    #[serde(default)]
    pub mib_per_second: Option<f64>,
    /// Rows of the three kinds together.
    #[serde(default)]
    pub rows_per_second: Option<f64>,
    /// How many seconds' worth may be sent at once after sending less.
    #[serde(default)]
    pub burst_seconds: Option<f64>,
    /// The most questions reading the workspace's tables that a reader
    /// answers at once. Nothing to a server.
    #[serde(default)]
    pub questions_at_once: Option<u64>,
}

impl Limit {
    /// Whether it holds a workspace to anything.
    fn any(&self) -> bool {
        self.mib_per_second.is_some() || self.rows_per_second.is_some()
    }

    fn burst(&self) -> f64 {
        self.burst_seconds.unwrap_or(1.0)
    }

    fn checked(&self, of: &str) -> Result<()> {
        for (what, rate) in [("mib_per_second", self.mib_per_second), ("rows_per_second", self.rows_per_second), ("burst_seconds", self.burst_seconds)] {
            if let Some(rate) = rate {
                ensure!(rate.is_finite() && rate > 0.0, "{what} of {of} is {rate}: it is a number above zero, or left out");
            }
        }
        ensure!(self.questions_at_once != Some(0), "questions_at_once of {of} is 0: it is a whole number above zero, or left out");
        Ok(())
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct LimitsFile {
    #[serde(default)]
    default: Limit,
    #[serde(default)]
    workspaces: HashMap<String, Limit>,
}

fn parse(text: &str) -> Result<LimitsFile> {
    let file: LimitsFile =
        serde_json::from_str(text).context("the limits are {\"default\": {\"mib_per_second\", \"rows_per_second\", \"burst_seconds\", \"questions_at_once\"}, \"workspaces\": {\"<name>\": {the same}}}")?;
    file.default.checked("the default")?;
    for (name, limit) in &file.workspaces {
        limit.checked(&format!("the workspace {name:?}"))?;
    }
    Ok(file)
}

/// A request that is not taken for now: its workspace has sent what it may.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Over {
    /// Seconds until the workspace has something left again.
    pub seconds: f64,
}

/// What a workspace has left to send, in bytes and in rows: below zero is
/// what it owes.
struct Left {
    limit: Limit,
    bytes: f64,
    rows: f64,
    at: Instant,
}

impl Left {
    /// A workspace that has sent nothing: a burst's worth to send.
    fn new(limit: Limit, now: Instant) -> Left {
        let burst = limit.burst();
        Left { limit, bytes: limit.mib_per_second.unwrap_or(0.0) * 1048576.0 * burst, rows: limit.rows_per_second.unwrap_or(0.0) * burst, at: now }
    }

    /// Count what has come back since it was last asked, and say whether
    /// the workspace has anything left.
    fn may_send(&mut self, now: Instant) -> Result<(), Over> {
        let passed = now.saturating_duration_since(self.at).as_secs_f64();
        self.at = now;
        let burst = self.limit.burst();
        let mut wait = 0f64;
        if let Some(mib) = self.limit.mib_per_second {
            let rate = mib * 1048576.0;
            self.bytes = (self.bytes + passed * rate).min(rate * burst);
            if self.bytes <= 0.0 {
                wait = wait.max(-self.bytes / rate);
            }
        }
        if let Some(rate) = self.limit.rows_per_second {
            self.rows = (self.rows + passed * rate).min(rate * burst);
            if self.rows <= 0.0 {
                wait = wait.max(-self.rows / rate);
            }
        }
        let short = (self.limit.mib_per_second.is_some() && self.bytes <= 0.0) || (self.limit.rows_per_second.is_some() && self.rows <= 0.0);
        match short {
            true => Err(Over { seconds: wait }),
            false => Ok(()),
        }
    }

    fn took(&mut self, rows: u64, bytes: u64) {
        self.bytes -= bytes as f64;
        self.rows -= rows as f64;
    }
}

/// What the file says, and what each workspace that has sent has left.
struct Held {
    file: LimitsFile,
    left: HashMap<String, Left>,
    /// How many requests of each workspace were refused, for every
    /// workspace that was ever held to anything.
    refused: BTreeMap<String, u64>,
}

/// The limits of a file, kept current with it.
pub struct Limits {
    path: PathBuf,
    held: Mutex<Held>,
    /// The file as it was when it was last read: when it was written and
    /// how long it is.
    read_as: Mutex<Option<(Option<SystemTime>, u64)>>,
    /// When the file is looked at next, in unix milliseconds.
    look_at: AtomicU64,
}

impl Limits {
    /// The limits of the file `given`, or of the one the environment names
    /// when none is given. `None`: no file is named, and nothing is limited.
    pub fn named(given: Option<&Path>) -> Result<Option<Arc<Limits>>> {
        let path = given.map(Path::to_path_buf).or_else(|| std::env::var_os(LIMITS_ENV).filter(|v| !v.is_empty()).map(PathBuf::from));
        path.map(|path| Limits::open(&path).map(Arc::new)).transpose()
    }

    /// The limits of the file at `path`, which has to be there and parse.
    pub fn open(path: &Path) -> Result<Limits> {
        let text = std::fs::read_to_string(path).with_context(|| format!("read the limits at {}", path.display()))?;
        let file = parse(&text).with_context(|| format!("the limits at {}", path.display()))?;
        eprintln!("limits at {}: {}", path.display(), said(&file));
        Ok(Limits {
            path: path.to_path_buf(),
            held: Mutex::new(Held { file, left: HashMap::new(), refused: BTreeMap::new() }),
            read_as: Mutex::new(written(path)),
            look_at: AtomicU64::new(crate::metrics::unix_ms() + LOOK_EVERY_MS),
        })
    }

    /// Whether a request for `workspace` is taken now: it is unless the
    /// workspace has sent what it may, and then the refusal is counted.
    /// `workspace` is whatever the request's headers said, and nothing is
    /// kept of a name nothing was ever taken for.
    pub fn may_send(&self, workspace: &str) -> Result<(), Over> {
        self.look();
        self.may_send_at(Instant::now(), workspace)
    }

    fn may_send_at(&self, now: Instant, workspace: &str) -> Result<(), Over> {
        let mut held = self.held.lock().expect("the limits");
        // One that has sent nothing yet owes nothing.
        let Some(left) = held.left.get_mut(workspace) else { return Ok(()) };
        let may = left.may_send(now);
        if may.is_err() {
            *held.refused.entry(workspace.to_string()).or_default() += 1;
        }
        may
    }

    /// Count `rows` rows of `bytes` bytes, taken for `workspace`, against
    /// what it may send.
    pub fn took(&self, workspace: &str, rows: u64, bytes: u64) {
        self.took_at(Instant::now(), workspace, rows, bytes)
    }

    fn took_at(&self, now: Instant, workspace: &str, rows: u64, bytes: u64) {
        let mut held = self.held.lock().expect("the limits");
        let Held { file, left, refused } = &mut *held;
        if let Some(left) = left.get_mut(workspace) {
            return left.took(rows, bytes);
        }
        let limit = file.workspaces.get(workspace).copied().unwrap_or(file.default);
        if limit.any() {
            left.entry(workspace.to_string()).or_insert_with(|| Left::new(limit, now)).took(rows, bytes);
            refused.entry(workspace.to_string()).or_default();
        }
    }

    /// What the file says of `workspace` now: its own limit, or the one of
    /// the workspaces the file does not name. A reader asks it for each
    /// question, of each workspace the question reads.
    pub fn of(&self, workspace: &str) -> Limit {
        self.look();
        let held = self.held.lock().expect("the limits");
        held.file.workspaces.get(workspace).copied().unwrap_or(held.file.default)
    }

    /// Ask and count at once, as a server does for each request in turn.
    #[cfg(test)]
    fn take_at(&self, now: Instant, workspace: &str, rows: u64, bytes: u64) -> Result<(), Over> {
        self.may_send_at(now, workspace)?;
        self.took_at(now, workspace, rows, bytes);
        Ok(())
    }

    #[cfg(test)]
    fn take(&self, workspace: &str, rows: u64, bytes: u64) -> Result<(), Over> {
        self.look();
        self.take_at(Instant::now(), workspace, rows, bytes)
    }

    /// How many requests of each workspace were refused, as /metrics says
    /// it: a line for every workspace that has been held to anything.
    pub fn refused_text(&self, text: &mut String) {
        for (workspace, refused) in &self.held.lock().expect("the limits").refused {
            text.push_str(&format!("siglake_workspace_refused_limit{{workspace=\"{workspace}\"}} {refused}\n"));
        }
    }

    /// Read the file again if it has changed since it was read, looking no
    /// more often than every [`LOOK_EVERY_MS`]: one thread looks, the
    /// others go on with the limits there are.
    fn look(&self) {
        let (now, due) = (crate::metrics::unix_ms(), self.look_at.load(Relaxed));
        if now < due || self.look_at.compare_exchange(due, now + LOOK_EVERY_MS, Relaxed, Relaxed).is_err() {
            return;
        }
        let mut read_as = self.read_as.lock().expect("the limits' file");
        let now_as = written(&self.path);
        if *read_as == now_as {
            return;
        }
        match std::fs::read_to_string(&self.path).map_err(anyhow::Error::from).and_then(|text| parse(&text)) {
            Ok(file) => {
                eprintln!("the limits at {} were changed: {}", self.path.display(), said(&file));
                let mut held = self.held.lock().expect("the limits");
                // What a workspace has left stays where its limit does.
                let limit_of = |name: &str| file.workspaces.get(name).copied().unwrap_or(file.default);
                // What a reader takes of the file is no change of what a
                // workspace may send: one that differs in that alone keeps
                // what it has left.
                held.left.retain(|name, left| {
                    let (mut was, now) = (left.limit, limit_of(name));
                    was.questions_at_once = now.questions_at_once;
                    left.limit = now;
                    was == now
                });
                held.file = file;
            }
            Err(err) => eprintln!("the limits at {} were changed and could not be read, so those before stay: {err:#}", self.path.display()),
        }
        // Either way: it is not read again until it changes again.
        *read_as = now_as;
    }

    /// Look at the file now, whenever it was last looked at.
    #[cfg(test)]
    fn look_now(&self) {
        self.look_at.store(0, Relaxed);
        self.look();
    }
}

/// What a file holds, for the server's log.
fn said(file: &LimitsFile) -> String {
    let one = |limit: &Limit| match (limit.mib_per_second, limit.rows_per_second, limit.questions_at_once) {
        (None, None, None) => "nothing".to_string(),
        (mib, rows, questions) => [mib.map(|mib| format!("{mib} MiB/s")), rows.map(|rows| format!("{rows} rows/s")), questions.map(|questions| format!("{questions} questions at once"))]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join(" and "),
    };
    format!("{} workspaces named, the others held to {}", file.workspaces.len(), one(&file.default))
}

/// When the file was written and how long it is. `None`: it is not there.
fn written(path: &Path) -> Option<(Option<SystemTime>, u64)> {
    let meta = std::fs::metadata(path).ok()?;
    Some((meta.modified().ok(), meta.len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn file(what: &str, text: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("siglake-limits-test-{what}-{}.json", uuid::Uuid::now_v7().simple()));
        std::fs::write(&path, text).unwrap();
        path
    }

    const MIB: u64 = 1 << 20;

    #[test]
    fn a_workspace_is_taken_at_its_rate_and_no_faster() {
        let path = file("rate", r#"{"default": {"mib_per_second": 4}, "workspaces": {"acme": {"rows_per_second": 1000, "mib_per_second": 100}, "ours": {}}}"#);
        let limits = Limits::open(&path).unwrap();
        let began = Instant::now();
        let at = |ms: u64| began + Duration::from_millis(ms);
        // A workspace the file does not name is held to the default: a
        // second's worth at once, and then nothing until some has come back.
        assert_eq!(limits.take_at(at(0), "other", 10, 3 * MIB), Ok(()));
        assert_eq!(limits.take_at(at(0), "other", 10, 3 * MIB), Ok(()));
        // It owes 2 MiB: half a second at its rate.
        assert_eq!(limits.take_at(at(0), "other", 10, MIB), Err(Over { seconds: 0.5 }));
        assert_eq!(limits.take_at(at(250), "other", 10, MIB), Err(Over { seconds: 0.25 }));
        // Refused, it was not counted: after the half second and a little it sends again.
        assert_eq!(limits.take_at(at(501), "other", 10, MIB), Ok(()));
        // Each workspace by itself, and by each of what it is held to: rows here.
        assert_eq!(limits.take_at(at(0), "acme", 1000, MIB), Ok(()));
        assert_eq!(limits.take_at(at(0), "acme", 1, 1), Err(Over { seconds: 0.0 }));
        assert_eq!(limits.take_at(at(1), "acme", 5000, 1), Ok(()));
        // The five thousand rows are five seconds' worth: owed.
        let over = limits.take_at(at(1001), "acme", 1, 1).unwrap_err();
        assert!((over.seconds - 4.0).abs() < 0.01, "{over:?}");
        assert_eq!(limits.take_at(at(5002), "acme", 1, 1), Ok(()));
        // Requests that arrive together are all taken while anything is
        // left, and all owed for.
        assert_eq!(limits.may_send_at(at(5002), "acme"), Ok(()));
        assert_eq!(limits.may_send_at(at(5002), "acme"), Ok(()));
        limits.took_at(at(5002), "acme", 600, 1);
        limits.took_at(at(5002), "acme", 600, 1);
        let over = limits.may_send_at(at(5002), "acme").unwrap_err();
        assert!((over.seconds - 1.199).abs() < 0.01, "{over:?}");
        // One named with neither is held to nothing, whatever the default.
        for _ in 0..100 {
            assert_eq!(limits.take_at(at(0), "ours", 1 << 30, 1 << 40), Ok(()));
        }
        // What is not sent is kept for a second's worth and no more: after
        // a minute of nothing, four MiB at once and not 240.
        assert_eq!(limits.take_at(at(100_000), "other", 1, 4 * MIB), Ok(()));
        assert!(limits.take_at(at(100_000), "other", 1, 1).is_err());
        // Over ten seconds of asking a hundred times a second, what is taken is the rate.
        let mut taken = 0u64;
        for tick in 0..1000u64 {
            if limits.take_at(at(200_000 + tick * 10), "other", 1, MIB / 4).is_ok() {
                taken += MIB / 4;
            }
        }
        // Ten seconds at 4 MiB a second, and the second's worth it began with.
        assert!((40 * MIB..=45 * MIB).contains(&taken), "{} MiB", taken / MIB);
        // Refusals are counted by workspace, for each that was held to
        // anything; nothing is kept of a name nothing was taken for.
        assert_eq!(limits.may_send_at(at(0), "nobody"), Ok(()));
        let mut text = String::new();
        limits.refused_text(&mut text);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2, "{text}");
        assert_eq!(lines[0], "siglake_workspace_refused_limit{workspace=\"acme\"} 3");
        assert!(lines[1].starts_with("siglake_workspace_refused_limit{workspace=\"other\"} "), "{text}");
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn a_burst_is_as_many_seconds_worth_as_the_file_says() {
        let path = file("burst", r#"{"workspaces": {"acme": {"rows_per_second": 100, "burst_seconds": 5}}}"#);
        let limits = Limits::open(&path).unwrap();
        let began = Instant::now();
        assert_eq!(limits.take_at(began, "acme", 499, 0), Ok(()));
        assert_eq!(limits.take_at(began, "acme", 1, 0), Ok(()));
        assert!(limits.take_at(began, "acme", 1, 0).is_err());
        // With no default, a workspace that is not named is held to nothing.
        assert_eq!(limits.take_at(began, "other", u64::MAX, u64::MAX), Ok(()));
        assert_eq!(limits.take_at(began, "other", u64::MAX, u64::MAX), Ok(()));
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn the_file_is_read_again_when_it_changes() {
        let path = file("changed", r#"{"default": {"rows_per_second": 10}}"#);
        let limits = Limits::open(&path).unwrap();
        // Each takes two seconds' worth at once, and owes one.
        assert_eq!(limits.take("acme", 20, 0), Ok(()));
        assert!(limits.take("acme", 1, 0).is_err());
        assert_eq!(limits.take("other", 20, 0), Ok(()));
        // The workspace is given more: it starts with a burst's worth of
        // the new limit. One whose limit did not change owes what it owed.
        std::fs::write(&path, r#"{"default": {"rows_per_second": 10}, "workspaces": {"acme": {"rows_per_second": 1000000}}}"#).unwrap();
        limits.look_now();
        assert_eq!(limits.take("acme", 1000, 0), Ok(()));
        assert!(limits.take("other", 1, 0).is_err());
        // A file that does not parse changes nothing.
        std::fs::write(&path, r#"{"default": {"rows_per_second": 10}, "workspaces": {"acme": {"rows_a_second": 5}}}"#).unwrap();
        limits.look_now();
        assert_eq!(limits.take("acme", 1000, 0), Ok(()));
        // And one that says nothing lifts every limit.
        std::fs::write(&path, "{}").unwrap();
        limits.look_now();
        assert_eq!(limits.take("other", 1 << 40, 1 << 40), Ok(()));
        assert_eq!(limits.take("other", 1 << 40, 1 << 40), Ok(()));
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn what_a_workspace_may_ask_at_once_is_a_readers_and_nothing_to_a_server() {
        let path = file("asks", r#"{"default": {"questions_at_once": 8}, "workspaces": {"acme": {"questions_at_once": 2, "mib_per_second": 1}, "ours": {}}}"#);
        let limits = Limits::open(&path).unwrap();
        // A reader is told each workspace's own, and the default of one the file does not name.
        assert_eq!((limits.of("acme").questions_at_once, limits.of("ours").questions_at_once, limits.of("another").questions_at_once), (Some(2), None, Some(8)));
        // A server holds a workspace to its rates alone: one with none sends what it likes.
        let now = Instant::now();
        for _ in 0..3 {
            limits.take_at(now, "another", 1_000_000, 64 * MIB).unwrap();
        }
        limits.take_at(now, "acme", 1, 2 * MIB).unwrap();
        assert!(limits.take_at(now, "acme", 1, 1).is_err());
        // Changed, a reader is told the new one the next time it asks.
        std::fs::write(&path, r#"{"workspaces": {"acme": {"questions_at_once": 16}}}"#).unwrap();
        limits.look_now();
        assert_eq!((limits.of("acme").questions_at_once, limits.of("another").questions_at_once), (Some(16), None));
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn what_is_wrong_in_the_file_is_said() {
        for (text, says) in [
            (r#"{"default": {"mib_per_second": 0}}"#, "mib_per_second of the default is 0"),
            (r#"{"workspaces": {"acme": {"rows_per_second": -5}}}"#, "rows_per_second of the workspace \"acme\" is -5"),
            (r#"{"workspaces": {"acme": {"burst_seconds": 0}}}"#, "burst_seconds of the workspace \"acme\" is 0"),
            (r#"{"workspaces": {"acme": {"questions_at_once": 0}}}"#, "questions_at_once of the workspace \"acme\" is 0"),
            (r#"{"default": {"questions_at_once": 2.5}}"#, "the limits are"),
            (r#"{"defaults": {}}"#, "the limits are"),
            (r#"{"workspaces": {"acme": {"mb_per_second": 5}}}"#, "the limits are"),
            ("not json", "the limits are"),
        ] {
            let path = file("wrong", text);
            let err = format!("{:#}", Limits::open(&path).err().expect(text));
            assert!(err.contains(says), "{text}: {err}");
            std::fs::remove_file(&path).unwrap();
        }
        assert!(Limits::open(Path::new("/nonexistent/limits.json")).is_err());
    }

    #[test]
    fn a_change_of_what_a_workspace_may_ask_at_once_leaves_it_what_it_had_left_to_send() {
        let path = file("asks-alone", r#"{"workspaces": {"acme": {"questions_at_once": 2, "mib_per_second": 1}}}"#);
        let limits = Limits::open(&path).unwrap();
        let now = Instant::now();
        limits.take_at(now, "acme", 1, 2 * MIB).unwrap();
        assert!(limits.take_at(now, "acme", 1, 1).is_err());
        // A reader's limit changed and nothing else: acme has sent what it
        // has sent, and is given no burst anew.
        std::fs::write(&path, r#"{"workspaces": {"acme": {"questions_at_once": 16, "mib_per_second": 1}}}"#).unwrap();
        limits.look_now();
        assert_eq!(limits.of("acme").questions_at_once, Some(16));
        assert!(limits.take_at(now, "acme", 1, 1).is_err());
        // A change of what it may send is one.
        std::fs::write(&path, r#"{"workspaces": {"acme": {"questions_at_once": 16, "mib_per_second": 100}}}"#).unwrap();
        limits.look_now();
        limits.take_at(now, "acme", 1, 1).unwrap();
        std::fs::remove_file(&path).unwrap();
    }
}
