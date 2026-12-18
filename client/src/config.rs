//! Where the client asks, and with which token: the command line, the
//! environment and the profiles file, in that order.
//!
//! A token is never taken as an argument's value: arguments are read by
//! every user of the machine (`ps`) and kept by shells.

use std::collections::BTreeMap;
use std::io::Read;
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
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
pub struct Profiles {
    /// The profile in use when none is named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub profiles: BTreeMap<String, Profile>,
    #[serde(flatten)]
    pub other: BTreeMap<String, toml::Value>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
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

    /// Write the file whole, readable by its owner alone, by way of a file
    /// beside it so that a reader of the old one never finds half a new one.
    pub fn write(&self, path: &Path) -> Result<(), Failure> {
        let wrong = |what: &str, err: std::io::Error| Failure::config(format!("could not {what} {}: {err}", path.display()));
        let text = toml::to_string_pretty(self).map_err(|err| Failure::config(format!("the profiles could not be written as TOML: {err}")))?;
        let dir = path.parent().filter(|dir| !dir.as_os_str().is_empty()).unwrap_or(Path::new("."));
        if !dir.exists() {
            let mut make = std::fs::DirBuilder::new();
            make.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                make.mode(0o700);
            }
            make.create(dir).map_err(|err| wrong("make the directory of", err))?;
        }
        let beside = dir.join(format!(".config.toml.{}", std::process::id()));
        let _ = std::fs::remove_file(&beside);
        let mut open = std::fs::OpenOptions::new();
        open.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            open.mode(0o600);
        }
        let written = open.open(&beside).and_then(|mut file| {
            use std::io::Write;
            file.write_all(text.as_bytes())?;
            file.sync_all()
        });
        if let Err(err) = written.and_then(|()| std::fs::rename(&beside, path)) {
            let _ = std::fs::remove_file(&beside);
            return Err(wrong("write", err));
        }
        Ok(())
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

fn token_in(path: &Path, from: &str) -> Result<String, Failure> {
    let text = std::fs::read_to_string(path).map_err(|err| Failure::config(format!("could not read the token file {}: {err}", path.display())))?;
    token_of(&text, from)
}

/// A token from standard input: its first line.
pub fn token_from_stdin() -> Result<String, Failure> {
    let mut text = String::new();
    std::io::stdin().lock().take(64 * 1024).read_to_string(&mut text).map_err(|err| Failure::config(format!("could not read the token from standard input: {err}")))?;
    token_of(text.lines().next().unwrap_or(""), "standard input")
}

/// Where a command asks, worked out.
#[derive(Debug, Clone)]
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
}
