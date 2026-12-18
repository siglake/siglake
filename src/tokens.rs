//! Who may send to a workspace and who may ask of it: tokens, kept in a file.
//!
//! A server or a reader that is given the file (`--tokens`, or the
//! environment's `SIGLAKE_TOKENS`) takes a request only if it bears a token
//! the file names (`Authorization: Bearer <token>`), and only for a
//! workspace the token is for. One that is given no file takes every
//! request, as on a network of its own.
//!
//! The file is JSON, a list of tokens, each with the workspaces it may send
//! to and those it may ask of (`*` for all of them):
//!
//! ```json
//! {"tokens": [
//!   {"name": "acme-collector", "token": "…", "send": ["acme"]},
//!   {"name": "acme-dashboards", "sha256": "…", "ask": ["acme", "shared"]},
//!   {"name": "operators", "token": "…", "send": ["*"], "ask": ["*"]}
//! ]}
//! ```
//!
//! `token` is the token itself. `sha256` is the SHA-256 of it in hex
//! instead, for a file that is kept where the tokens themselves should not
//! be. A token is looked up by its hash either way, so that how long the
//! answer takes says nothing of how near a guess was.
//!
//! The file is looked at again every couple of seconds and read again when
//! it has changed, so a token is added or taken away without a restart: in
//! Kubernetes, by changing the Secret the file is mounted from. A file that
//! does not parse changes nothing: the tokens read before stay.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, RwLock};
use std::time::SystemTime;

use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use sha2::{Digest, Sha256};

/// The environment variable that names the file when `--tokens` does not.
pub const TOKENS_ENV: &str = "SIGLAKE_TOKENS";

/// Milliseconds between two looks at the file.
const LOOK_EVERY_MS: u64 = 2_000;

/// What a request wants of a workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Right {
    Send,
    Ask,
}

/// Why a request is not taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Denied {
    /// It bears no token, or one the file does not name: HTTP's 401.
    NoToken,
    /// Its token is not for this in this workspace: HTTP's 403.
    NotFor,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileToken {
    name: String,
    token: Option<String>,
    sha256: Option<String>,
    #[serde(default)]
    send: Vec<String>,
    #[serde(default)]
    ask: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokensFile {
    tokens: Vec<FileToken>,
}

/// What one token may do.
struct Grant {
    send: Vec<String>,
    ask: Vec<String>,
}

impl Grant {
    fn may(&self, right: Right, workspace: &str) -> bool {
        let of = match right {
            Right::Send => &self.send,
            Right::Ask => &self.ask,
        };
        of.iter().any(|named| named == "*" || named == workspace)
    }
}

/// The tokens of a file, each under its hash.
#[derive(Default)]
struct Grants {
    by_hash: HashMap<[u8; 32], Grant>,
}

fn hash_of(token: &[u8]) -> [u8; 32] {
    let mut hash = [0u8; 32];
    hash.copy_from_slice(&Sha256::digest(token)[..]);
    hash
}

fn unhex(text: &str) -> Option<[u8; 32]> {
    let text = text.trim().as_bytes();
    if text.len() != 64 {
        return None;
    }
    let digit = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
    let mut hash = [0u8; 32];
    for (byte, pair) in hash.iter_mut().zip(text.chunks_exact(2)) {
        *byte = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(hash)
}

fn parse(text: &str) -> Result<Grants> {
    let file: TokensFile = serde_json::from_str(text).context("the tokens are {\"tokens\": [{\"name\", \"token\" or \"sha256\", \"send\", \"ask\"}]}")?;
    let mut by_hash = HashMap::new();
    for told in file.tokens {
        let hash = match (&told.token, &told.sha256) {
            (Some(token), None) => {
                ensure!(!token.trim().is_empty(), "the token {:?} is empty", told.name);
                hash_of(token.trim().as_bytes())
            }
            (None, Some(hex)) => unhex(hex).with_context(|| format!("the sha256 of the token {:?} is not 64 hex digits", told.name))?,
            _ => bail!("the token {:?} has one of `token` and `sha256`, not both and not neither", told.name),
        };
        if by_hash.insert(hash, Grant { send: told.send, ask: told.ask }).is_some() {
            bail!("the token {:?} is the same as one before it", told.name);
        }
    }
    Ok(Grants { by_hash })
}

/// The token of an `Authorization` header: what follows `Bearer`.
fn bearer(value: &[u8]) -> Option<&[u8]> {
    const SCHEME: &[u8] = b"bearer ";
    if value.len() <= SCHEME.len() || !value[..SCHEME.len()].eq_ignore_ascii_case(SCHEME) {
        return None;
    }
    let token = &value[SCHEME.len()..];
    let begin = token.iter().position(|b| !b.is_ascii_whitespace())?;
    let end = token.iter().rposition(|b| !b.is_ascii_whitespace())?;
    Some(&token[begin..=end])
}

/// The tokens of a file, kept current with it.
pub struct Tokens {
    path: PathBuf,
    grants: RwLock<Arc<Grants>>,
    /// The file as it was when it was last read: when it was written and
    /// how long it is.
    read_as: Mutex<Option<(Option<SystemTime>, u64)>>,
    /// When the file is looked at next, in unix milliseconds.
    look_at: AtomicU64,
}

impl Tokens {
    /// The tokens of the file `given`, or of the one the environment names
    /// when none is given. `None`: no file is named, and everything is open.
    pub fn named(given: Option<&Path>) -> Result<Option<Arc<Tokens>>> {
        let path = given.map(Path::to_path_buf).or_else(|| std::env::var_os(TOKENS_ENV).filter(|v| !v.is_empty()).map(PathBuf::from));
        path.map(|path| Tokens::open(&path).map(Arc::new)).transpose()
    }

    /// The tokens of the file at `path`, which has to be there and parse.
    pub fn open(path: &Path) -> Result<Tokens> {
        let text = std::fs::read_to_string(path).with_context(|| format!("read the tokens at {}", path.display()))?;
        let grants = parse(&text).with_context(|| format!("the tokens at {}", path.display()))?;
        eprintln!("{} tokens at {}: a request needs one", grants.by_hash.len(), path.display());
        Ok(Tokens {
            path: path.to_path_buf(),
            grants: RwLock::new(Arc::new(grants)),
            read_as: Mutex::new(written(path)),
            look_at: AtomicU64::new(crate::metrics::unix_ms() + LOOK_EVERY_MS),
        })
    }

    /// Whether a request with this `Authorization` header may do `right` in
    /// `workspace`.
    pub fn check(&self, authorization: Option<&[u8]>, right: Right, workspace: &str) -> Result<(), Denied> {
        self.check_all(authorization, right, std::iter::once(workspace))
    }

    /// The same for a request that is about several workspaces: in each of
    /// them. One about none needs a token all the same.
    pub fn check_all<'a>(&self, authorization: Option<&[u8]>, right: Right, workspaces: impl IntoIterator<Item = &'a str>) -> Result<(), Denied> {
        self.look();
        let token = authorization.and_then(bearer).ok_or(Denied::NoToken)?;
        let grants = self.grants.read().expect("the tokens").clone();
        let grant = grants.by_hash.get(&hash_of(token)).ok_or(Denied::NoToken)?;
        match workspaces.into_iter().all(|workspace| grant.may(right, workspace)) {
            true => Ok(()),
            false => Err(Denied::NotFor),
        }
    }

    /// The workspaces a request with this `Authorization` header may do
    /// `right` in, as its token's grant names them: `*` among them is every
    /// workspace, and none is a token for the other right alone. A request
    /// with no token the file names is denied, as anywhere.
    pub fn workspaces(&self, authorization: Option<&[u8]>, right: Right) -> Result<Vec<String>, Denied> {
        self.look();
        let token = authorization.and_then(bearer).ok_or(Denied::NoToken)?;
        let grants = self.grants.read().expect("the tokens").clone();
        let grant = grants.by_hash.get(&hash_of(token)).ok_or(Denied::NoToken)?;
        Ok(match right {
            Right::Send => grant.send.clone(),
            Right::Ask => grant.ask.clone(),
        })
    }

    /// Read the file again if it has changed since it was read, looking no
    /// more often than every [`LOOK_EVERY_MS`]: one thread looks, the
    /// others go on with the tokens there are.
    fn look(&self) {
        let (now, due) = (crate::metrics::unix_ms(), self.look_at.load(Relaxed));
        if now < due || self.look_at.compare_exchange(due, now + LOOK_EVERY_MS, Relaxed, Relaxed).is_err() {
            return;
        }
        let mut read_as = self.read_as.lock().expect("the tokens' file");
        let now_as = written(&self.path);
        if *read_as == now_as {
            return;
        }
        match std::fs::read_to_string(&self.path).map_err(anyhow::Error::from).and_then(|text| parse(&text)) {
            Ok(grants) => {
                eprintln!("the tokens at {} were changed: {} of them now", self.path.display(), grants.by_hash.len());
                *self.grants.write().expect("the tokens") = Arc::new(grants);
            }
            Err(err) => eprintln!("the tokens at {} were changed and could not be read, so those before stay: {err:#}", self.path.display()),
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

/// When the file was written and how long it is. `None`: it is not there.
fn written(path: &Path) -> Option<(Option<SystemTime>, u64)> {
    let meta = std::fs::metadata(path).ok()?;
    Some((meta.modified().ok(), meta.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(what: &str, text: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("siglake-tokens-test-{what}-{}.json", uuid::Uuid::now_v7().simple()));
        std::fs::write(&path, text).unwrap();
        path
    }

    #[test]
    fn a_token_is_for_what_the_file_says_and_for_nothing_else() {
        // The SHA-256 of "abc", as the standard gives it.
        let abc = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        let text = format!(
            r#"{{"tokens": [
                {{"name": "collector", "token": "send-acme", "send": ["acme"]}},
                {{"name": "dashboards", "sha256": "{abc}", "ask": ["acme", "shared"]}},
                {{"name": "operators", "token": "all of it", "send": ["*"], "ask": ["*"]}}
            ]}}"#
        );
        let path = file("grants", &text);
        let tokens = Tokens::open(&path).unwrap();
        let may = |header: Option<&str>, right, workspace| tokens.check(header.map(str::as_bytes), right, workspace);
        assert_eq!(may(Some("Bearer send-acme"), Right::Send, "acme"), Ok(()));
        assert_eq!(may(Some("bearer   send-acme  "), Right::Send, "acme"), Ok(()));
        assert_eq!(may(Some("Bearer send-acme"), Right::Send, "other"), Err(Denied::NotFor));
        assert_eq!(may(Some("Bearer send-acme"), Right::Ask, "acme"), Err(Denied::NotFor));
        assert_eq!(may(Some("Bearer abc"), Right::Ask, "shared"), Ok(()));
        assert_eq!(may(Some("Bearer abc"), Right::Send, "shared"), Err(Denied::NotFor));
        assert_eq!(may(Some("Bearer all of it"), Right::Send, "anything"), Ok(()));
        assert_eq!(may(Some("Bearer all of it"), Right::Ask, "anything"), Ok(()));
        // No token, another scheme, one the file does not name, the hash given for the token.
        for header in [None, Some("send-acme"), Some("Basic send-acme"), Some("Bearer "), Some("Bearer send-acm"), Some(&format!("Bearer {abc}")[..])] {
            assert_eq!(may(header, Right::Send, "acme"), Err(Denied::NoToken), "{header:?}");
        }
        // A question about several workspaces needs each of them.
        let both = |header: &str, of: [&str; 2]| tokens.check_all(Some(header.as_bytes()), Right::Ask, of);
        assert_eq!(both("Bearer abc", ["acme", "shared"]), Ok(()));
        assert_eq!(both("Bearer abc", ["acme", "other"]), Err(Denied::NotFor));
        // What a token is for, as a list.
        let of = |header: &str, right| tokens.workspaces(Some(header.as_bytes()), right);
        assert_eq!(of("Bearer abc", Right::Ask), Ok(vec!["acme".to_string(), "shared".to_string()]));
        assert_eq!(of("Bearer abc", Right::Send), Ok(vec![]));
        assert_eq!(of("Bearer all of it", Right::Ask), Ok(vec!["*".to_string()]));
        assert_eq!(of("Bearer nobodys", Right::Ask), Err(Denied::NoToken));
        assert_eq!(tokens.workspaces(None, Right::Ask), Err(Denied::NoToken));
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn a_file_that_says_too_little_or_too_much_is_no_file_of_tokens() {
        for text in [
            r#"{"tokens": [{"name": "a", "send": ["x"]}]}"#,
            r#"{"tokens": [{"name": "a", "token": "t", "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}]}"#,
            r#"{"tokens": [{"name": "a", "sha256": "ba78"}]}"#,
            r#"{"tokens": [{"name": "a", "token": " "}]}"#,
            r#"{"tokens": [{"name": "a", "token": "t"}, {"name": "b", "token": "t"}]}"#,
            r#"{"tokens": [{"name": "a", "token": "t", "sends": ["x"]}]}"#,
            r#"[]"#,
        ] {
            assert!(parse(text).is_err(), "{text}");
        }
        assert_eq!(parse(r#"{"tokens": []}"#).unwrap().by_hash.len(), 0);
    }

    #[test]
    fn a_changed_file_is_read_again_and_one_that_does_not_parse_changes_nothing() {
        let path = file("changed", r#"{"tokens": [{"name": "a", "token": "first", "send": ["acme"]}]}"#);
        let tokens = Tokens::open(&path).unwrap();
        let may = |token: &str| tokens.check(Some(format!("Bearer {token}").as_bytes()), Right::Send, "acme");
        assert_eq!((may("first"), may("second")), (Ok(()), Err(Denied::NoToken)));
        // Another token in its place, in a file of another length.
        std::fs::write(&path, r#"{"tokens": [{"name": "b", "token": "second", "send": ["acme", "more"]}]}"#).unwrap();
        // Not looked at yet: a look is every couple of seconds.
        assert_eq!(may("first"), Ok(()));
        tokens.look_now();
        assert_eq!((may("first"), may("second")), (Err(Denied::NoToken), Ok(())));
        std::fs::write(&path, "not a file of tokens").unwrap();
        tokens.look_now();
        assert_eq!((may("first"), may("second")), (Err(Denied::NoToken), Ok(())));
        // Gone, as while it is being put in place: the same.
        std::fs::remove_file(&path).unwrap();
        tokens.look_now();
        assert_eq!(may("second"), Ok(()));
    }
}
