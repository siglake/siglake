//! Where the client asks, and with which token: the command line, the
//! environment and the profiles file, in that order.
//!
//! A token is never taken as an argument's value: arguments are read by
//! every user of the machine (`ps`) and kept by shells.

use std::collections::BTreeMap;
use std::io::{BufRead, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::failure::Failure;

/// The reader's own default (`--listen`), on this machine.
pub const DEFAULT_ENDPOINT: &str = "http://127.0.0.1:7280";

/// What every command that asks a reader takes.
#[derive(Debug, Clone, clap::Args)]
pub struct Connection {
    /// The reader's address, as http://host:port or https://host[:port][/path]
    #[arg(long, env = "SIGLAKE_ENDPOINT", value_name = "URL", help_heading = "Where to ask")]
    pub endpoint: Option<String>,
    /// A profile of the profiles file, in place of the one in use
    #[arg(long, env = "SIGLAKE_PROFILE", value_name = "NAME", help_heading = "Where to ask")]
    pub profile: Option<String>,
    /// A file holding the token and nothing else. Without it the token is
    /// SIGLAKE_TOKEN's, or the profile's
    #[arg(long, value_name = "FILE", conflicts_with = "token_stdin", help_heading = "Where to ask")]
    pub token_file: Option<PathBuf>,
    /// Read the token from standard input
    #[arg(long, help_heading = "Where to ask")]
    pub token_stdin: bool,
    /// Certificates to trust in place of the system's, as a PEM file
    #[arg(long, env = "SIGLAKE_CA_FILE", value_name = "FILE", help_heading = "Where to ask")]
    pub ca_file: Option<PathBuf>,
    /// How long to wait for a connection
    #[arg(long, value_name = "TIME", default_value = "10s", value_parser = parse_time, help_heading = "Where to ask")]
    pub connect_timeout: Duration,
}

/// A length of time as a person writes it: `30s`, `500ms`, `2m`, `1h`, or
/// seconds as a bare number.
pub fn parse_time(text: &str) -> Result<Duration, String> {
    let text = text.trim();
    let (number, unit) = match text.find(|c: char| !(c.is_ascii_digit() || c == '.')) {
        Some(at) => text.split_at(at),
        None => (text, "s"),
    };
    let number: f64 = number.parse().map_err(|_| format!("{text:?} is not a length of time: write 30s, 500ms, 2m or 1h"))?;
    let seconds = match unit.trim() {
        "ms" => number / 1000.0,
        "s" => number,
        "m" => number * 60.0,
        "h" => number * 3600.0,
        other => return Err(format!("{other:?} is not a unit of time: write ms, s, m or h")),
    };
    if !(seconds.is_finite() && seconds > 0.0 && seconds <= 86_400.0 * 365.0) {
        return Err(format!("{text:?} is not a length of time above nothing"));
    }
    Ok(Duration::from_secs_f64(seconds))
}

/// The profiles file. Keys this release does not know are kept as they are
/// when the file is written again: a later release's, or another layer's.
#[derive(Default, Clone, Serialize, Deserialize, PartialEq)]
pub struct Profiles {
    /// The profile in use when none is named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub profiles: BTreeMap<String, Profile>,
    #[serde(flatten)]
    pub other: BTreeMap<String, toml::Value>,
}

#[derive(Default, Clone, Serialize, Deserialize, PartialEq)]
pub struct Profile {
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_file: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<PathBuf>,
    #[serde(flatten)]
    pub other: BTreeMap<String, toml::Value>,
}

/// In place of a token wherever one would be written out for a person to
/// read: in a log, a panic's words, a test's failure.
struct NotShown;

impl std::fmt::Debug for NotShown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<a token, not shown>")
    }
}

// What a profile holds is written out without its token, and without what
// this release does not know the meaning of, which may be as secret: the
// names of those are given and not what they hold.
impl std::fmt::Debug for Profile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Profile")
            .field("endpoint", &self.endpoint)
            .field("token", &self.token.as_ref().map(|_| NotShown))
            .field("token_file", &self.token_file)
            .field("ca_file", &self.ca_file)
            .field("other", &self.other.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl std::fmt::Debug for Profiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Profiles").field("current", &self.current).field("profiles", &self.profiles).field("other", &self.other.keys().collect::<Vec<_>>()).finish()
    }
}

/// Where the profiles file is: `SIGLAKE_CONFIG`, else
/// `$XDG_CONFIG_HOME/siglake/config.toml`, else `~/.config/siglake/config.toml`.
pub fn path() -> Result<PathBuf, Failure> {
    let said = |name: &str| std::env::var_os(name).filter(|value| !value.is_empty()).map(PathBuf::from);
    if let Some(path) = said("SIGLAKE_CONFIG") {
        return Ok(path);
    }
    if let Some(dir) = said("XDG_CONFIG_HOME").filter(|dir| dir.is_absolute()) {
        return Ok(dir.join("siglake").join("config.toml"));
    }
    match said("HOME") {
        Some(home) => Ok(home.join(".config").join("siglake").join("config.toml")),
        None => Err(Failure::config("no home directory to keep profiles in: set SIGLAKE_CONFIG to a file's path")),
    }
}

impl Profiles {
    /// Read the file at `path`. No file is no profiles. A file others can
    /// read or write is refused: it may hold a token.
    pub fn read(path: &Path) -> Result<Profiles, Failure> {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Profiles::default()),
            Err(err) => return Err(Failure::config(format!("could not read {}: {err}", path.display()))),
        };
        only_the_owners(path)?;
        let profiles: Profiles = toml::from_str(&text).map_err(|err| Failure::config(format!("{} is not a profiles file: {}", path.display(), first_line(&err.to_string()))))?;
        for (name, profile) in &profiles.profiles {
            if profile.token.is_some() && profile.token_file.is_some() {
                return Err(Failure::config(format!("profile {name:?} of {} has both a token and a token_file: keep one", path.display())));
            }
        }
        Ok(profiles)
    }

    /// Where the file itself is, a link to it followed, and its directory,
    /// which is made if it is not there: for its owner alone, as only then
    /// is it the client's to say whose it is.
    fn place(path: &Path) -> Result<(PathBuf, PathBuf, String), Failure> {
        let wrong = |what: &str, err: std::io::Error| Failure::config(format!("could not {what} {}: {err}", path.display()));
        let target = crate::out::through_links(path).map_err(|err| wrong("find", err))?;
        let name = target.file_name().ok_or_else(|| Failure::config(format!("{} is not a file's name", path.display())))?.to_string_lossy().into_owned();
        let dir = target.parent().filter(|dir| !dir.as_os_str().is_empty()).unwrap_or(Path::new(".")).to_path_buf();
        if !dir.exists() {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new().recursive(true).mode(0o700).create(&dir).map_err(|err| wrong("make the directory of", err))?;
        }
        Ok((target, dir, name))
    }

    /// Write the file whole, readable by its owner alone, by way of a file
    /// beside it so that a reader of the old one never finds half a new
    /// one. A file that is a link is written where the link leads.
    pub fn write(&self, path: &Path) -> Result<(), Failure> {
        use std::os::unix::fs::OpenOptionsExt;
        let wrong = |what: &str, err: std::io::Error| Failure::config(format!("could not {what} {}: {err}", path.display()));
        let text = toml::to_string_pretty(self).map_err(|err| Failure::config(format!("the profiles could not be written as TOML: {err}")))?;
        let (target, dir, name) = Profiles::place(path)?;
        let mut tried = 0;
        let (mut file, beside) = loop {
            // A name nobody can have put there first, and never one that is there.
            let beside = dir.join(format!(".{name}.{}.part", crate::out::unguessable()));
            match std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&beside) {
                Ok(file) => break (file, beside),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists && tried < 16 => tried += 1,
                Err(err) => return Err(wrong("write beside", err)),
            }
        };
        let written = file.write_all(text.as_bytes()).and_then(|()| file.sync_all()).and_then(|()| std::fs::rename(&beside, &target));
        if let Err(err) = written {
            let _ = std::fs::remove_file(&beside);
            return Err(wrong("write", err));
        }
        Ok(())
    }

    /// Read the file, change what it holds and write it again, with no
    /// other command doing the same between the reading and the writing:
    /// of two that change it at once without that, each writes what it
    /// read, and what the other changed is lost. Nothing is written when
    /// `change` fails.
    ///
    /// What is held is a lock on a file beside the profiles file
    /// (`.<name>.lock`), which is left there. Reading alone takes no lock:
    /// the file is put in place whole.
    pub fn change<T>(path: &Path, change: impl FnOnce(&mut Profiles) -> Result<T, Failure>) -> Result<T, Failure> {
        use std::os::unix::fs::OpenOptionsExt;
        let (_, dir, name) = Profiles::place(path)?;
        let beside = dir.join(format!(".{name}.lock"));
        let wrong = |err: std::io::Error| Failure::config(format!("could not hold {} while {} is changed: {err}", beside.display(), path.display()));
        // Never through a link: nothing is made or opened but beside the file.
        let lock = std::fs::OpenOptions::new().write(true).create(true).truncate(false).mode(0o600).custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32).open(&beside).map_err(wrong)?;
        lock.lock().map_err(wrong)?;
        let mut profiles = Profiles::read(path)?;
        let changed = change(&mut profiles)?;
        profiles.write(path)?;
        Ok(changed)
    }
}

#[cfg(unix)]
fn only_the_owners(path: &Path) -> Result<(), Failure> {
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(path).map_err(|err| Failure::config(format!("could not read {}: {err}", path.display())))?.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(Failure::config(format!("{} can be read or written by others (mode {mode:03o}), and it may hold a token", path.display())).hint(format!("chmod 600 {}", path.display())));
    }
    Ok(())
}

#[cfg(not(unix))]
fn only_the_owners(_path: &Path) -> Result<(), Failure> {
    Ok(())
}

fn first_line(text: &str) -> &str {
    text.lines().find(|line| !line.trim().is_empty()).unwrap_or(text).trim()
}

/// A token as a header carries it: visible ASCII, no spaces.
pub fn token_of(text: &str, from: &str) -> Result<String, Failure> {
    let token = text.trim();
    if token.is_empty() {
        return Err(Failure::config(format!("{from} holds no token")));
    }
    if !token.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
        return Err(Failure::config(format!("the token of {from} has a character no header carries: a token is letters, digits and marks, without spaces")));
    }
    Ok(token.to_string())
}

/// The most bytes read of what is to hold a token and nothing else.
pub const MOST_TOKEN: u64 = 64 * 1024;

/// The token a file holds. No more of the file is read than a token may be
/// long. Who else may read the file is not looked at: a secret mounted
/// into a container is often readable by all in it, by design, and the
/// file is its keeper's to guard.
pub(crate) fn token_in(path: &Path, from: &str) -> Result<String, Failure> {
    let wrong = |err: std::io::Error| Failure::config(format!("could not read the token file {}: {err}", path.display()));
    let mut text = String::new();
    std::fs::File::open(path).map_err(wrong)?.take(MOST_TOKEN + 1).read_to_string(&mut text).map_err(wrong)?;
    if text.len() as u64 > MOST_TOKEN {
        return Err(Failure::config(format!("the token file {} is longer than {MOST_TOKEN} bytes: it is to hold a token and nothing else", path.display())));
    }
    token_of(&text, from)
}

/// A terminal that does not show what is typed, until this is dropped or
/// the command is ended by a signal: either way it is put back as it was.
struct Unshown {
    was: rustix::termios::Termios,
    _heard: Option<crate::stops::PutBack>,
}

impl Unshown {
    fn begin() -> std::io::Result<Unshown> {
        use rustix::termios::{tcgetattr, tcsetattr, LocalModes, OptionalActions};
        let was = tcgetattr(std::io::stdin())?;
        let mut unshown = was.clone();
        unshown.local_modes.remove(LocalModes::ECHO);
        // The end of the line is shown still: what is said next begins a line.
        unshown.local_modes.insert(LocalModes::ECHONL);
        let back = was.clone();
        let heard = crate::stops::before_ending(move || {
            let _ = tcsetattr(std::io::stdin(), OptionalActions::Now, &back);
        });
        tcsetattr(std::io::stdin(), OptionalActions::Flush, &unshown)?;
        Ok(Unshown { was, _heard: heard })
    }
}

impl Drop for Unshown {
    fn drop(&mut self) {
        let _ = rustix::termios::tcsetattr(std::io::stdin(), rustix::termios::OptionalActions::Now, &self.was);
    }
}

/// The first line of a stream that holds a token, of no more than
/// [`MOST_TOKEN`] bytes: nothing past that line is read.
fn token_read(input: impl BufRead, from: &str) -> Result<String, Failure> {
    let mut line = String::new();
    input.take(MOST_TOKEN + 1).read_line(&mut line).map_err(|err| Failure::config(format!("could not read the token from {from}: {err}")))?;
    if line.len() as u64 > MOST_TOKEN {
        return Err(Failure::config(format!("the token from {from} is longer than {MOST_TOKEN} bytes: it is to hold a token and nothing else")));
    }
    token_of(line.lines().next().unwrap_or(""), from)
}

/// A token from standard input: its first line, of no more than
/// [`MOST_TOKEN`] bytes. At a terminal a person types it: it is asked for,
/// and not shown as it is typed.
pub fn token_from_stdin() -> Result<String, Failure> {
    // Where the terminal cannot be kept from showing it, it is not asked for.
    // Kept until the line is read, whichever thing is read first.
    let _unshown = if std::io::stdin().is_terminal() {
        let unshown = Unshown::begin().map_err(|err| Failure::config(format!("could not keep the terminal from showing the token as it is typed: {err}")))?;
        let mut stderr = std::io::stderr();
        let _ = stderr.write_all(b"Token: ").and_then(|()| stderr.flush());
        Some(unshown)
    } else {
        None
    };
    token_read(std::io::stdin().lock(), "standard input")
}

/// Where a command asks, worked out.
#[derive(Clone)]
pub struct Resolved {
    pub endpoint: String,
    pub token: Option<String>,
    pub ca_file: Option<PathBuf>,
    /// Who said the endpoint, in words: for a message about not reaching it.
    pub said_by: String,
    /// The profile's token was held back: the endpoint is not the profile's.
    pub token_withheld: Option<String>,
    pub connect_timeout: Duration,
}

impl std::fmt::Debug for Resolved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Resolved")
            .field("endpoint", &self.endpoint)
            .field("token", &self.token.as_ref().map(|_| NotShown))
            .field("ca_file", &self.ca_file)
            .field("said_by", &self.said_by)
            .field("token_withheld", &self.token_withheld)
            .field("connect_timeout", &self.connect_timeout)
            .finish()
    }
}

/// What the environment says of the token, apart from the command line.
pub struct Environment {
    pub token: Option<String>,
    pub config: PathBuf,
}

impl Environment {
    pub fn read() -> Result<Environment, Failure> {
        Ok(Environment { token: std::env::var("SIGLAKE_TOKEN").ok().filter(|token| !token.trim().is_empty()), config: path()? })
    }
}

impl Connection {
    /// The endpoint and the token for this command.
    ///
    /// The endpoint: `--endpoint` or `SIGLAKE_ENDPOINT`, else the profile's,
    /// else the reader's default on this machine. The profile: `--profile`
    /// or `SIGLAKE_PROFILE`, else the file's `current`. The token:
    /// `--token-stdin` or `--token-file`, else `SIGLAKE_TOKEN`, else the
    /// profile's, and the profile's only to the profile's own endpoint: a
    /// token is not sent to an address it was not kept for.
    pub fn resolve(&self, environment: &Environment, stdin_token: Option<String>) -> Result<Resolved, Failure> {
        let profiles = Profiles::read(&environment.config)?;
        let named = self.profile.as_deref().filter(|name| !name.is_empty());
        let profile = match named.or(profiles.current.as_deref()) {
            Some(name) => match profiles.profiles.get(name) {
                Some(profile) => Some((name.to_string(), profile.clone())),
                None if named.is_some() => {
                    let there: Vec<&str> = profiles.profiles.keys().map(String::as_str).collect();
                    let hint = if there.is_empty() { format!("no profile is kept in {}: siglake profile set {name} --endpoint <url>", environment.config.display()) } else { format!("the profiles there are: {}", there.join(", ")) };
                    return Err(Failure::config(format!("no profile named {name:?}")).hint(hint));
                }
                // The file's own `current` names a profile that was taken away: as with none.
                None => None,
            },
            None => None,
        };
        let explicit = self.endpoint.as_deref().map(str::trim).filter(|endpoint| !endpoint.is_empty());
        let (endpoint, said_by, own) = match (explicit, &profile) {
            (Some(endpoint), Some((name, profile))) if same_endpoint(endpoint, &profile.endpoint) => (endpoint.to_string(), format!("profile {name}"), true),
            (Some(endpoint), _) => (endpoint.to_string(), "--endpoint or SIGLAKE_ENDPOINT".to_string(), false),
            (None, Some((name, profile))) => (profile.endpoint.clone(), format!("profile {name}"), true),
            (None, None) => (DEFAULT_ENDPOINT.to_string(), "the default, as no endpoint was said (--endpoint, SIGLAKE_ENDPOINT, or a profile: siglake profile set)".to_string(), false),
        };
        let mut token_withheld = None;
        let token = if let Some(token) = stdin_token {
            Some(token)
        } else if let Some(file) = &self.token_file {
            Some(token_in(file, &format!("--token-file {}", file.display()))?)
        } else if let Some(token) = &environment.token {
            Some(token_of(token, "SIGLAKE_TOKEN")?)
        } else {
            match &profile {
                Some((name, profile)) if own => match (&profile.token, &profile.token_file) {
                    (Some(token), _) => Some(token_of(token, &format!("profile {name}"))?),
                    (None, Some(file)) => Some(token_in(file, &format!("profile {name}'s token_file {}", file.display()))?),
                    (None, None) => None,
                },
                Some((name, profile)) if profile.token.is_some() || profile.token_file.is_some() => {
                    token_withheld = Some(name.clone());
                    None
                }
                _ => None,
            }
        };
        let ca_file = self.ca_file.clone().or_else(|| profile.as_ref().filter(|_| own).and_then(|(_, profile)| profile.ca_file.clone()));
        Ok(Resolved { endpoint, token, ca_file, said_by, token_withheld, connect_timeout: self.connect_timeout })
    }
}

/// Whether two addresses are one reader's: the same scheme and host, in
/// whatever case they are written, the same port, with the scheme's own
/// where none is written, and the same path before the reader's own, to
/// the letter. Behind one gateway `/teama` and `/TeamA` may be two readers,
/// and what is no address at all is the same as nothing.
pub(crate) fn same_endpoint(one: &str, other: &str) -> bool {
    match (crate::http::Target::parse(one), crate::http::Target::parse(other)) {
        (Ok(one), Ok(other)) => one == other,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::Kind;

    fn connection() -> Connection {
        Connection { endpoint: None, profile: None, token_file: None, token_stdin: false, ca_file: None, connect_timeout: Duration::from_secs(10) }
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("siglake-client-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn kept() -> Profiles {
        let mut profiles = Profiles { current: Some("prod".into()), ..Profiles::default() };
        profiles.profiles.insert("prod".into(), Profile { endpoint: "https://ask.example.com".into(), token: Some("prod-token".into()), ..Profile::default() });
        profiles.profiles.insert("dev".into(), Profile { endpoint: "http://127.0.0.1:7281".into(), ..Profile::default() });
        profiles
    }

    #[test]
    fn times_are_read_as_written() {
        assert_eq!(parse_time("30s").unwrap(), Duration::from_secs(30));
        assert_eq!(parse_time("30").unwrap(), Duration::from_secs(30));
        assert_eq!(parse_time("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse_time("2m").unwrap(), Duration::from_secs(120));
        assert_eq!(parse_time("1.5h").unwrap(), Duration::from_secs(5400));
        for wrong in ["", "0", "0s", "-1s", "5 parsecs", "s", "1e9h"] {
            assert!(parse_time(wrong).is_err(), "{wrong:?}");
        }
    }

    #[test]
    fn a_profiles_file_is_the_owners_alone_and_keeps_what_it_does_not_know() {
        let dir = scratch("profiles");
        let path = dir.join("deep").join("config.toml");
        assert_eq!(Profiles::read(&path).unwrap(), Profiles::default(), "no file is no profiles");
        let mut profiles = kept();
        profiles.other.insert("later".into(), toml::Value::String("kept".into()));
        profiles.profiles.get_mut("prod").unwrap().other.insert("account".into(), toml::Value::String("a-1".into()));
        profiles.write(&path).unwrap();
        assert_eq!(Profiles::read(&path).unwrap(), profiles);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
            assert_eq!(std::fs::metadata(path.parent().unwrap()).unwrap().permissions().mode() & 0o777, 0o700);
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
            let refused = Profiles::read(&path).unwrap_err();
            assert_eq!(refused.kind, Kind::Config);
            assert!(refused.message.contains("by others") && refused.hint.as_deref().unwrap().starts_with("chmod 600 "), "{refused:?}");
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_profiles_file_that_cannot_be_read_is_refused_without_a_word_of_its_token() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("unsound");
        let path = dir.join("config.toml");
        // Each is wrong on the very line that holds the token, or about the
        // token itself: what a parser says of a file it cannot read is the
        // line it stopped at.
        for (unsound, why) in [
            ("[profiles.prod]\nendpoint = \"https://ask.example.com\"\ntoken = \"prod-token\n", "a text that does not end"),
            ("[profiles.prod]\nendpoint = \"https://ask.example.com\"\ntoken = \"prod-token\" token_file = 5\n", "two keys on a line"),
            ("[profiles.prod]\nendpoint = \"https://ask.example.com\"\ntoken = [\"prod-token\"]\n", "a token that is a list"),
            ("[profiles.prod]\nendpoint = \"https://ask.example.com\"\ntoken = \"prod-token\"\ntoken = \"prod-token-2\"\n", "a token said twice"),
            ("[profiles.prod]\nendpoint = \"https://ask.example.com\"\ntoken = \"prod-token\"\ntoken_file = \"/prod-token-file\"\n", "a token and a file of one"),
            ("[profiles.prod]\ntoken = \"prod-token\"\n", "no endpoint"),
        ] {
            std::fs::write(&path, unsound).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
            let refused = Profiles::read(&path).expect_err(why);
            assert_eq!(refused.kind, Kind::Config, "{why}");
            let said = format!("{} {} {refused:?}", refused.to_json(), refused.to_text());
            assert!(!said.contains("prod-token"), "{why}: {said}");
            assert!(!said.contains('\n') || said.matches('\n').count() <= 1, "{why}: no line of the file is said back: {said}");
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn the_command_line_wins_over_the_environment_and_that_over_the_profile() {
        let dir = scratch("resolve");
        let environment = Environment { token: None, config: dir.join("config.toml") };
        kept().write(&environment.config).unwrap();

        // The profile in use, with its token.
        let plain = connection().resolve(&environment, None).unwrap();
        assert_eq!((plain.endpoint.as_str(), plain.token.as_deref(), plain.said_by.as_str()), ("https://ask.example.com", Some("prod-token"), "profile prod"));

        // Another profile named: its endpoint, and it has no token.
        let dev = Connection { profile: Some("dev".into()), ..connection() }.resolve(&environment, None).unwrap();
        assert_eq!((dev.endpoint.as_str(), dev.token), ("http://127.0.0.1:7281", None));

        // An endpoint that is not the profile's: the profile's token stays at home.
        let elsewhere = Connection { endpoint: Some("https://elsewhere.example.net".into()), ..connection() }.resolve(&environment, None).unwrap();
        assert_eq!((elsewhere.endpoint.as_str(), elsewhere.token, elsewhere.token_withheld.as_deref()), ("https://elsewhere.example.net", None, Some("prod")));

        // The profile's own endpoint said again is the profile's.
        let again = Connection { endpoint: Some("https://ask.example.com/".into()), ..connection() }.resolve(&environment, None).unwrap();
        assert_eq!(again.token.as_deref(), Some("prod-token"));

        // The environment's token goes where the command says, and a file's wins over it.
        let with_env = Environment { token: Some("env-token".into()), config: environment.config.clone() };
        let sent = Connection { endpoint: Some("https://elsewhere.example.net".into()), ..connection() }.resolve(&with_env, None).unwrap();
        assert_eq!((sent.token.as_deref(), sent.token_withheld), (Some("env-token"), None));
        let file = dir.join("token");
        std::fs::write(&file, "file-token\n").unwrap();
        let from_file = Connection { token_file: Some(file.clone()), ..connection() }.resolve(&with_env, None).unwrap();
        assert_eq!(from_file.token.as_deref(), Some("file-token"));
        let from_stdin = Connection { token_file: Some(file), ..connection() }.resolve(&with_env, Some("stdin-token".into())).unwrap();
        assert_eq!(from_stdin.token.as_deref(), Some("stdin-token"));

        // A profile that is not there, named: refused, with those that are.
        let none = Connection { profile: Some("nope".into()), ..connection() }.resolve(&environment, None).unwrap_err();
        assert_eq!(none.kind, Kind::Config);
        assert!(none.hint.unwrap().contains("dev, prod"));

        // Nothing said and nothing kept: the reader's default here.
        let empty = Environment { token: None, config: dir.join("none.toml") };
        let default = connection().resolve(&empty, None).unwrap();
        assert_eq!((default.endpoint.as_str(), default.token), (DEFAULT_ENDPOINT, None));
        assert!(default.said_by.starts_with("the default"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_token_is_what_a_header_carries() {
        assert_eq!(token_of("  abc-DEF_123.~\n", "x").unwrap(), "abc-DEF_123.~");
        for wrong in ["", "  \n", "two words", "tab\there", "naïve", "line\nbreak"] {
            assert_eq!(token_of(wrong, "x").unwrap_err().kind, Kind::Config, "{wrong:?}");
        }
    }

    /// A stream that holds one line and no more: to be read past its line end
    /// is an error, as a stream that waits for input it is not to have.
    struct OneLine {
        bytes: &'static [u8],
        at: usize,
    }

    impl std::io::Read for OneLine {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            if self.at == self.bytes.len() {
                return Err(std::io::Error::other("read past the token's line"));
            }
            let n = (self.bytes.len() - self.at).min(out.len());
            out[..n].copy_from_slice(&self.bytes[self.at..self.at + n]);
            self.at += n;
            Ok(n)
        }
    }

    impl std::io::BufRead for OneLine {
        fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
            if self.at == self.bytes.len() {
                return Err(std::io::Error::other("read past the token's line"));
            }
            Ok(&self.bytes[self.at..])
        }

        fn consume(&mut self, amount: usize) {
            self.at += amount;
        }
    }

    #[test]
    fn a_token_line_is_the_first_line_and_read_no_further() {
        // The token is the first line: what follows it is not read, and the
        // stream need not end after its line end.
        assert_eq!(token_read(std::io::Cursor::new(&b"abc-DEF\nsecond line\n"[..]), "x").unwrap(), "abc-DEF");
        assert_eq!(token_read(OneLine { bytes: &b"abc-DEF\n"[..], at: 0 }, "x").unwrap(), "abc-DEF");
        // A last line without its line end is a token too.
        assert_eq!(token_read(std::io::Cursor::new(&b"abc-DEF"[..]), "x").unwrap(), "abc-DEF");
        assert_eq!(token_read(std::io::Cursor::new(&b"  abc-DEF  \nother"[..]), "x").unwrap(), "abc-DEF");
    }

    #[test]
    fn a_token_line_longer_than_a_token_may_be_is_refused() {
        // As much as a token may be is a token; one byte more, or a line of
        // that many bytes and its line end, is refused.
        let longest = "a".repeat(MOST_TOKEN as usize);
        assert_eq!(token_read(std::io::Cursor::new(longest.as_bytes()), "x").unwrap().len(), MOST_TOKEN as usize);
        for over in [format!("{longest}\n"), "a".repeat(MOST_TOKEN as usize + 1)] {
            let refused = token_read(std::io::Cursor::new(over.as_bytes()), "x").unwrap_err();
            assert_eq!(refused.kind, Kind::Config);
            assert!(refused.message.contains("longer than 65536 bytes"), "{refused:?}");
        }
    }
}
