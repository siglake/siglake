//! Whom a program that answers over HTTP answers: not what a web page's
//! script sends it where it asks for no token, unless it was told of the
//! page; and nothing under a name it does not know, where names are held.
//!
//! A program that listens on an address answers whoever reaches the
//! address, and a page open in a browser on the same machine or inside the
//! same network reaches it: the browser makes the page's requests from
//! where the browser runs. Two things of a request show such a page, and
//! [`Allowed::judge`] holds a request to both before anything else of it
//! is looked at:
//!
//! - The `Origin` a browser sends: with what a page's script asks of
//!   another site so as to read the reply (`fetch`, `XMLHttpRequest`),
//!   and with every request of a page that is neither GET nor HEAD,
//!   whatever it asks. A client that is no browser sends none. A request
//!   that bears one not listed is refused.
//! - The name the request asks under (`Host`, and `:authority` where the
//!   request is of HTTP/2). A page can point a name of its own at an
//!   address inside the network and ask under it. To the browser that is
//!   the page's own site: a GET bears no `Origin`, and its reply is the
//!   page's to read. The name is then the page's, and it is a name: an
//!   address in figures is one a browser asks no name server about. Where
//!   the program listens on loopback only, a request under a name that is
//!   neither the machine's own nor listed is refused. The machine's own
//!   is `localhost` and no name under it: not every browser answers
//!   `x.localhost` itself, and one that asks a name server about it can
//!   be pointed anywhere. Where the program listens wider it is asked
//!   under names nobody wrote here (a Service's in a cluster, a
//!   container's), so the name is held only once names are listed.
//!
//! Neither shows what a page has the browser fetch by GET without
//! reading it: an image, a script, a frame, a navigation, a `fetch` told
//! `no-cors`. A browser sends no `Origin` with those. Under a name that
//! is known such a request is answered: the page reads nothing of the
//! reply, and the work of the answer is done all the same.
//! `Sec-Fetch-Site`, by which a browser says what kind of request it
//! makes, is not looked at here.
//!
//! A program that asks for a token refuses no request for its origin: a
//! page has no token unless it was given one. Told of no name it holds
//! none either, and told of nothing at all it is touched by nothing here
//! ([`Allowed::holds_to_nothing`]). Once a name is listed it holds every
//! request to the name it asks under, as a program without tokens does
//! and before a token is looked at: what such a program says to anyone
//! without a token is read under a pointed name like anything else. What
//! is listed as an origin does one thing there, as everywhere: a page of
//! a listed origin is told that it may read what it is answered
//! ([`Allowed::said`]), and its asking whether it may ask is answered
//! before a token is asked for, since a browser sends that asking without
//! one.
//!
//! Nothing here knows a body or a program: a method, an address and
//! headers come in, and a verdict or headers go out.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering::Relaxed};

use hyper::header::{HeaderMap, HeaderValue, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS, ACCESS_CONTROL_MAX_AGE, ACCESS_CONTROL_REQUEST_HEADERS, ACCESS_CONTROL_REQUEST_METHOD, HOST, ORIGIN, VARY};
use hyper::{Method, Uri};

/// The environment's list of what is allowed, read where the program is
/// given none: origins and names as `--allow` takes them, with commas or
/// spaces between.
pub const ALLOW_ENV: &str = "SIGLAKE_ALLOW";

/// What a page of a listed origin may read of a reply's headers, besides
/// the ones a browser lets every page read (`Content-Type` and
/// `Content-Length` among them): when to come back, that a token is asked
/// for, which methods an address takes, and the session of the Model
/// Context Protocol where one is given.
pub const READ: &str = "Retry-After, WWW-Authenticate, Allow, Mcp-Session-Id";

/// The methods a page of a listed origin is told it may ask by.
pub const METHODS: &str = "GET, POST";

/// For how many seconds a browser may keep the answer to a page's asking
/// whether it may ask, and not ask again.
pub const KEPT_SECS: u64 = 600;

/// The most bytes of header names a page may ask to send and be told that
/// it may: a longer asking is told of none.
pub const HEADERS_AT_MOST: usize = 1024;

/// How many bytes of what an asker sent a refusal says back to it.
const SHOWN_AT_MOST: usize = 200;

/// Where the program listens, as far as it has said: nowhere yet, on
/// loopback only, or wider.
const LOOPBACK: u8 = 1;
const WIDER: u8 = 2;

/// One thing a program is told is allowed (`--allow`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Listed {
    /// An origin whose pages may ask and read, as a browser names it.
    Origin(String),
    /// A name the program may be asked under.
    Name(String),
    /// Every name under this one, which is written with its dot before it.
    Under(String),
}

/// An origin as a program is told of one: a scheme, a host and, where it
/// is not the scheme's own, a port, as a browser names the page that asks.
/// One written with the slash an address bar shows is the same, and so is
/// one of `http` or `https` written with the port that is the scheme's own
/// (80, 443), which a browser leaves out: each is kept as a browser sends
/// it. What its form shows to be no origin (no scheme, no host, a port
/// that is none, a path or more after it) could never be what a browser
/// sends, and a program started with it would refuse the pages it was
/// meant to answer without a word of why: it is refused here, where it is
/// written. So is `null`, which has no scheme: it is what a browser sends
/// for a page with no origin of its own, whoever wrote the page. The host
/// itself is not judged: one no browser would write (an address of IPv6
/// written at length, `127.1`, one with `%` escapes, words in brackets) is
/// taken as it is written, and matches no request.
pub fn origin(written: &str) -> Result<String, String> {
    let origin = written.trim();
    let origin = origin.strip_suffix('/').filter(|rest| !rest.ends_with(":/")).unwrap_or(origin);
    let not_one = |why: &str| Err(format!("an origin is a scheme, a host and a port where the scheme has not its own, as a browser sends it (https://app.example.com): {why}"));
    let Some((scheme, rest)) = origin.split_once("://") else {
        return not_one("this one has no scheme");
    };
    if scheme.is_empty() || !scheme.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.')) {
        return not_one("this one's scheme is none");
    }
    if rest.is_empty() {
        return not_one("this one has no host");
    }
    if let Some(byte) = rest.bytes().find(|byte| matches!(byte, b'/' | b'?' | b'#' | b'@') || !(0x21..=0x7e).contains(byte)) {
        return not_one(match byte {
            b'/' => "this one has a path",
            b'?' | b'#' => "this one has more than an address after its host",
            b'@' => "this one names a user",
            _ => "this one has a character no origin has",
        });
    }
    // The host, and the port after it where one is written. An address of
    // IPv6 is in brackets, its colons with it.
    let (host, port) = if rest.starts_with('[') {
        let Some(end) = rest.find(']') else {
            return not_one("this one's host begins an address in brackets and does not end it");
        };
        match rest[end + 1..].strip_prefix(':') {
            Some(port) => (&rest[..=end], Some(port)),
            None if rest.len() == end + 1 => (rest, None),
            None => return not_one("this one has more after its host than a port"),
        }
    } else {
        match rest.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (rest, None),
        }
    };
    if host.is_empty() || host == "[]" {
        return not_one("this one has no host");
    }
    let Some(port) = port else {
        return Ok(origin.to_string());
    };
    if port.is_empty() {
        return not_one("this one has a colon and no port after it");
    }
    // The port as the number it is: a browser writes no zeros before it.
    let Some(number) = port.parse::<u16>().ok().filter(|number| *number > 0 && port.bytes().all(|digit| digit.is_ascii_digit())) else {
        return not_one("this one's port is no number a port has");
    };
    let the_schemes_own = match scheme.to_ascii_lowercase().as_str() {
        "http" => Some(80),
        "https" => Some(443),
        _ => None,
    };
    Ok(if the_schemes_own == Some(number) { format!("{scheme}://{host}") } else { format!("{scheme}://{host}:{number}") })
}

/// One thing that is allowed, as it is written where a program is started
/// (`--allow`). With `://` in it, an origin ([`origin`]). Without, a name
/// the program is asked under: the name alone, in any case, with no port
/// (it is asked under the name at whatever port) and no path; with a dot
/// before it, every name under it and not the name itself (`.localhost`
/// is how the names under `localhost` are listed, none of which is known
/// without). What was meant as an origin and written without its scheme
/// is a name, and is held as one. An address in figures may be written
/// as a name: a request under one is answered without it, so it names
/// nothing new, and like any name it has the names of requests held
/// where they were not: by a program that listens wider than loopback,
/// and by one that asks for a token. `null` is neither: see [`origin`].
pub fn listed(written: &str) -> Result<Listed, String> {
    let written = written.trim();
    if written.contains("://") {
        return origin(written).map(Listed::Origin);
    }
    let not_one = |why: &str| Err(format!("what is allowed is an origin as a browser sends it (https://app.example.com), or a name the program is asked under (reader.internal, or .internal for every name under it): {why}"));
    if written.eq_ignore_ascii_case("null") {
        return not_one("`null` is what a browser sends for a page with no origin of its own (a file, a frame set apart), whoever wrote the page, and it cannot be listed");
    }
    if written.parse::<IpAddr>().is_ok() || written.strip_prefix('[').and_then(|rest| rest.strip_suffix(']')).is_some_and(|inner| inner.parse::<Ipv6Addr>().is_ok()) {
        return Ok(Listed::Name(written.to_ascii_lowercase()));
    }
    let name = written.strip_suffix('.').unwrap_or(written);
    let (under, rest) = match name.strip_prefix('.') {
        Some(rest) => (true, rest),
        None => (false, name),
    };
    if rest.is_empty() {
        return not_one("this one names nothing");
    }
    if let Some(byte) = rest.bytes().find(|byte| !(byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_'))) {
        return not_one(match byte {
            b':' => "this one has a port, and a name is asked under at whatever port: write the name alone, or the origin with its scheme before it",
            b'/' | b'?' | b'#' => "this one has a path",
            b'@' => "this one names a user",
            b'*' => "this one has a star: every name under another is written with a dot before it (.internal)",
            _ => "this one has a character no name has",
        });
    }
    if rest.split('.').any(str::is_empty) {
        return not_one("this one has a dot with nothing beside it");
    }
    if rest.len() > 253 {
        return not_one("this one is longer than a name is");
    }
    let name = name.to_ascii_lowercase();
    Ok(if under { Listed::Under(name) } else { Listed::Name(name) })
}

/// What a list written in one line allows: each thing as [`listed`] reads
/// it, with commas or spaces between.
pub fn listed_in(text: &str) -> Result<Vec<Listed>, String> {
    text.split(|between: char| between == ',' || between.is_whitespace()).filter(|written| !written.is_empty()).map(listed).collect()
}

/// What is allowed: `given` where the program was given any, and else what
/// the environment lists ([`ALLOW_ENV`]). The two are not put together:
/// given anything, the environment's list is left out whole.
pub fn named(given: Vec<Listed>) -> anyhow::Result<Vec<Listed>> {
    given_or(given, std::env::var(ALLOW_ENV))
}

/// [`named`], of what the environment was found to say.
fn given_or(given: Vec<Listed>, environment: Result<String, std::env::VarError>) -> anyhow::Result<Vec<Listed>> {
    if !given.is_empty() {
        return Ok(given);
    }
    match environment {
        Ok(text) => listed_in(&text).map_err(|why| anyhow::anyhow!("what the environment's {ALLOW_ENV} allows: {why}")),
        Err(std::env::VarError::NotPresent) => Ok(Vec::new()),
        Err(std::env::VarError::NotUnicode(_)) => Err(anyhow::anyhow!("what the environment's {ALLOW_ENV} allows cannot be read as text")),
    }
}

/// What an asker sent, as a refusal says it back: its first bytes, and
/// nothing in them that would end a line or move a terminal.
pub fn shown(written: &[u8]) -> String {
    let mut shown: String = String::from_utf8_lossy(&written[..written.len().min(SHOWN_AT_MOST)]).chars().map(|one| if one.is_control() { '\u{fffd}' } else { one }).collect();
    if written.len() > SHOWN_AT_MOST {
        shown.push('…');
    }
    shown
}

/// Whether a program that listens on `address` is reached from its own
/// machine only: 127.0.0.0/8 and ::1, and the first written as an address
/// of IPv6.
pub fn loopback(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => address.is_loopback(),
        IpAddr::V6(address) => address.is_loopback() || address.to_ipv4_mapped().is_some_and(|address| address.is_loopback()),
    }
}

/// What a request says it asks under.
#[derive(Debug, PartialEq, Eq)]
enum Under<'a> {
    /// Nothing: no name, or one with nothing in it.
    Nothing,
    /// An address in figures.
    Address,
    /// A name, without its port and without the dot that may end it.
    Name(&'a str),
    /// What is neither, and no browser sends.
    Neither,
}

/// Whether a host is an address in figures: one of IPv4 as it is written,
/// or any host whose last part is a number (in digits, or in sixteens
/// after `0x`). A browser reads each of those as an address or as nothing
/// at all, and asks no name server about it: no page can point one
/// anywhere.
fn in_figures(host: &str) -> bool {
    if host.parse::<Ipv4Addr>().is_ok() {
        return true;
    }
    let last = host.rsplit('.').next().unwrap_or(host);
    let sixteens = last.strip_prefix("0x").or_else(|| last.strip_prefix("0X"));
    !last.is_empty() && (last.bytes().all(|digit| digit.is_ascii_digit()) || sixteens.is_some_and(|rest| rest.bytes().all(|digit| digit.is_ascii_hexdigit())))
}

/// What a request asks under, of what its `Host` or its `:authority` says:
/// a host, and a port after it or none.
fn asked_under(written: &[u8]) -> Under<'_> {
    let Ok(written) = std::str::from_utf8(written) else {
        return Under::Neither;
    };
    // An authority may name a user before its host, and the host is what
    // comes after.
    let written = written.trim();
    let written = written.rsplit_once('@').map_or(written, |(_, host)| host);
    if let Some(rest) = written.strip_prefix('[') {
        // An address of IPv6 is in brackets, the zone of a link's address
        // after it where one is written.
        let Some((inner, after)) = rest.split_once(']') else {
            return Under::Neither;
        };
        let address = inner.split_once('%').map_or(inner, |(address, _)| address);
        let a_port_or_none = after.is_empty() || after.strip_prefix(':').is_some_and(|port| port.bytes().all(|digit| digit.is_ascii_digit()));
        return if a_port_or_none && address.parse::<Ipv6Addr>().is_ok() { Under::Address } else { Under::Neither };
    }
    let host = match written.rsplit_once(':') {
        Some((host, port)) if !host.contains(':') && port.bytes().all(|digit| digit.is_ascii_digit()) => host,
        Some(_) if written.parse::<Ipv6Addr>().is_ok() => return Under::Address,
        Some(_) => return Under::Neither,
        None => written,
    };
    let host = host.strip_suffix('.').unwrap_or(host);
    if host.is_empty() {
        Under::Nothing
    } else if in_figures(host) {
        Under::Address
    } else {
        Under::Name(host)
    }
}

/// Whether `name` is under `over`, which begins with its dot: longer than
/// it and ending in it, in any case.
fn under(name: &str, over: &str) -> bool {
    name.len() > over.len() && name.as_bytes()[name.len() - over.len()..].eq_ignore_ascii_case(over.as_bytes())
}

/// Why a request is refused, with what of it was: said back to its asker,
/// so only as [`shown`] has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// It bears this origin, which is not listed.
    Origin(String),
    /// It asks under this name, which is neither the machine's own nor
    /// listed.
    Name(String),
    /// It bears this many `Host` headers, and so asks under no one name.
    Hosts(usize),
}

impl Refused {
    /// The refusal in words, for the reply's body: what was refused and
    /// the flag that lists it. The words hold what the asker sent, and are
    /// for a body of plain text or of JSON and no other.
    pub fn words(&self, program: &str) -> String {
        match self {
            Refused::Origin(origin) => format!("the request bears an Origin ({origin}), as one a browser makes for a page does, and this {program} was told of no such origin where it was started (--allow)"),
            Refused::Name(name) => format!("the request asks under a name ({name}) that is neither this machine's own (localhost, an address in figures) nor one this {program} was told of where it was started (--allow): a page in a browser can ask under a name it has pointed here"),
            Refused::Hosts(hosts) => format!("the request bears {hosts} Host headers, and this {program} holds a request to the one name it asks under (--allow)"),
        }
    }
}

/// What becomes of a request.
#[derive(Debug, PartialEq, Eq)]
pub enum Judged {
    /// It is answered. `Some`: it is a page's of this listed origin, and
    /// its reply says that the page may read it ([`Allowed::said`]).
    Answered(Option<HeaderValue>),
    /// A page of a listed origin asks whether it may ask: these headers,
    /// with 204 and no body, are its whole answer.
    MayAsk(HeaderMap),
    /// It is refused (403), and nothing of it is read.
    Refused(Refused),
}

/// Whom a program answers.
#[derive(Debug)]
pub struct Allowed {
    /// What the program calls itself in a refusal's words.
    program: &'static str,
    origins: Vec<String>,
    names: Vec<String>,
    /// The names every name under which is allowed, each with its dot
    /// before it.
    under: Vec<String>,
    /// Whether the program asks for a token: then no request is refused
    /// here for its origin, and none for its name until a name is listed.
    tokens: bool,
    /// Where the program listens ([`LOOPBACK`], [`WIDER`]): nothing until
    /// it says, and until then it is held as one on loopback is.
    listens: AtomicU8,
    /// How many requests were refused for their origin, and for their name.
    refused: [AtomicU64; 2],
}

impl Allowed {
    /// What `program` (a word for it, as its refusals say it) was told is
    /// allowed, and whether it asks for a token.
    pub fn of(program: &'static str, listed: impl IntoIterator<Item = Listed>, tokens: bool) -> Allowed {
        let mut allowed = Allowed { program, origins: Vec::new(), names: Vec::new(), under: Vec::new(), tokens, listens: AtomicU8::new(0), refused: Default::default() };
        for listed in listed {
            let (among, one) = match listed {
                Listed::Origin(origin) => (&mut allowed.origins, origin),
                Listed::Name(name) => (&mut allowed.names, name),
                Listed::Under(name) => (&mut allowed.under, name),
            };
            if !among.contains(&one) {
                among.push(one);
            }
        }
        allowed
    }

    /// Said once the program listens, of each address it listens on: it
    /// listens on loopback only if every one is loopback's.
    pub fn listens_on(&self, bound: SocketAddr) {
        self.listens.fetch_max(if loopback(bound.ip()) { LOOPBACK } else { WIDER }, Relaxed);
    }

    /// Whether nothing here touches a request or its reply: the program
    /// asks for a token and was told of nothing, neither an origin nor a
    /// name. Its replies are then what they would be without any of this.
    pub fn holds_to_nothing(&self) -> bool {
        self.tokens && self.origins.is_empty() && !self.names_listed()
    }

    fn lists(&self, origin: &HeaderValue) -> bool {
        self.origins.iter().any(|known| known.as_bytes().eq_ignore_ascii_case(origin.as_bytes()))
    }

    /// Whether a request under `name` is answered: the machine's own name
    /// for itself, which is `localhost` and no name under it, or one that
    /// is listed.
    fn knows(&self, name: &str) -> bool {
        name.eq_ignore_ascii_case("localhost") || self.names.iter().any(|known| known.eq_ignore_ascii_case(name)) || self.under.iter().any(|over| under(name, over))
    }

    fn names_listed(&self) -> bool {
        !self.names.is_empty() || !self.under.is_empty()
    }

    /// Whether the name a request asks under is held to anything: once
    /// names are listed, always, with tokens as without; told of none, by
    /// a program that asks for no token and listens on loopback only.
    fn names_held(&self) -> bool {
        self.names_listed() || (!self.tokens && self.listens.load(Relaxed) != WIDER)
    }

    /// Why a request is refused for what it asks under, if it is. Each
    /// name it bears is held: a request of HTTP/2 may bear a `Host` beside
    /// its `:authority`, and one of HTTP/1.1 an address in its first line.
    fn refused_for_its_name(&self, at: &Uri, headers: &HeaderMap) -> Option<Refused> {
        let mut hosts = headers.get_all(HOST).iter();
        let host = hosts.next().map(HeaderValue::as_bytes);
        let more = hosts.count();
        if more > 0 {
            return Some(Refused::Hosts(more + 1));
        }
        let authority = at.authority().map(|authority| authority.as_str().as_bytes());
        for written in host.into_iter().chain(authority) {
            match asked_under(written) {
                Under::Nothing | Under::Address => {}
                Under::Name(name) if self.knows(name) => {}
                Under::Name(name) => return Some(Refused::Name(shown(name.as_bytes()))),
                Under::Neither => return Some(Refused::Name(shown(written))),
            }
        }
        None
    }

    /// What becomes of a request, of its method, the address it asks at
    /// and its headers: asked before anything else of the request is
    /// looked at. `origin_held_there`: where the request goes holds its
    /// origin to the same list itself and says so in its own words, so it
    /// is not refused for its origin here.
    ///
    /// Each `Origin` header that came is held, and one that says nothing
    /// names no origin that is listed.
    pub fn judge(&self, method: &Method, at: &Uri, headers: &HeaderMap, origin_held_there: bool) -> Judged {
        let (mut page, mut not_listed) = (None, None);
        for origin in headers.get_all(ORIGIN) {
            page = page.or(Some(origin));
            if not_listed.is_none() && !self.lists(origin) {
                not_listed = Some(origin);
            }
        }
        // A page has no token: where one is asked for, no origin is
        // refused here.
        if let (Some(origin), false, false) = (not_listed, self.tokens, origin_held_there) {
            self.refused[0].fetch_add(1, Relaxed);
            return Judged::Refused(Refused::Origin(shown(origin.as_bytes())));
        }
        if self.names_held() {
            if let Some(refused) = self.refused_for_its_name(at, headers) {
                self.refused[1].fetch_add(1, Relaxed);
                return Judged::Refused(refused);
            }
        }
        match page.filter(|_| not_listed.is_none()) {
            // What a browser sends before a request it would not make
            // unasked: answered here, and never sent on.
            Some(page) if method == Method::OPTIONS && headers.contains_key(ACCESS_CONTROL_REQUEST_METHOD) => Judged::MayAsk(may_ask(page, headers)),
            page => Judged::Answered(page.cloned()),
        }
    }

    /// Why a request is refused for its origin where the origin of every
    /// request is held, whether or not the program asks for a token, as
    /// the address of the Model Context Protocol has it: the first
    /// `Origin` it bears that is not listed. Whoever asks this counts the
    /// refusal; nothing is counted here.
    pub fn refused_for_its_origin(&self, headers: &HeaderMap) -> Option<Refused> {
        headers.get_all(ORIGIN).iter().find(|origin| !self.lists(origin)).map(|origin| Refused::Origin(shown(origin.as_bytes())))
    }

    /// What a reply says besides, to a request that was [`Judged::Answered`]
    /// with `page` or refused (`None`). Where origins are listed every
    /// reply says that it may differ by the request's origin, for whatever
    /// keeps replies; one to a page of a listed origin says that the page
    /// may read it, and which of its headers. No reply says that a request
    /// may bear what the browser keeps for the program's address (cookies,
    /// a password), and none says that any origin may read. The origin a
    /// reply names is the request's own `Origin`, byte for byte as it
    /// came, which is a listed one in whatever case the browser wrote it.
    pub fn said(&self, page: Option<&HeaderValue>, reply: &mut HeaderMap) {
        if self.origins.is_empty() {
            return;
        }
        reply.append(VARY, HeaderValue::from_static("Origin"));
        if let Some(page) = page {
            reply.insert(ACCESS_CONTROL_ALLOW_ORIGIN, page.clone());
            reply.insert(ACCESS_CONTROL_EXPOSE_HEADERS, HeaderValue::from_static(READ));
        }
    }

    /// The lines of `/metrics` that count what was refused here, each
    /// name begun with `program`'s. A program that asks for a token
    /// refuses no origin here and has no line for origins; it has the
    /// line for names once a name is listed, and until then neither.
    pub fn counted(&self, program: &str) -> String {
        let names = format!("{program}_requests_refused{{why=\"name\"}} {}\n", self.refused[1].load(Relaxed));
        match (self.tokens, self.names_listed()) {
            (true, false) => String::new(),
            (true, true) => names,
            (false, _) => format!("{program}_requests_refused{{why=\"origin\"}} {}\n{names}", self.refused[0].load(Relaxed)),
        }
    }

    /// What the program says once it listens ([`Allowed::listens_on`]), a
    /// line each: what it was told is allowed, each thing said as what it
    /// was taken for, an origin or a name; and what is open where it asks
    /// for no token, listens wider than loopback and holds no name.
    /// `by_get`: what of the program a GET reads, in words.
    /// `without_a_token`: what of that it says to anyone where it asks for
    /// a token, which tokens therefore do not close.
    pub fn said_at_start(&self, by_get: &str, without_a_token: &str) -> Vec<String> {
        let (mut said, program) = (Vec::new(), self.program);
        if !self.origins.is_empty() {
            let reads = if self.tokens { "may read what it is answered, and is asked for a token as anyone is" } else { "is answered, and may read what it is answered" };
            said.push(format!("origins listed (--allow): {}. A page of one {reads}", self.origins.join(", ")));
        }
        let names: Vec<&str> = self.names.iter().chain(&self.under).map(String::as_str).collect();
        if !names.is_empty() {
            let tokens = if self.tokens { ", with a token or without" } else { "" };
            said.push(format!("names listed (--allow): {}. A request is answered under these (under every name beneath one written with a dot before it), under localhost or under an address in figures, and under no other name{tokens}", names.join(", ")));
        } else if !self.tokens && self.listens.load(Relaxed) == WIDER {
            said.push(format!("no token is asked for and this {program} listens beyond its own machine: a page in a browser inside that network can read by GET {by_get}, under a name it has pointed at this address. Listing the names the {program} is asked under closes that (--allow). Tokens (--tokens) close it but for {without_a_token}, which listing the names closes there as well"));
        }
        said
    }
}

/// The whole answer to a page of the listed origin `page` that asks
/// whether it may ask: that it may, by which methods, with which of the
/// headers it asked to send (all of them, where its asking is one line of
/// header names within [`HEADERS_AT_MOST`], and else none), and for how
/// long the browser may keep this. Two things of the request are said
/// back in it as they came: its `Origin`, which is a listed one, and that
/// line, which holds the characters header names are made of, commas and
/// spaces, and nothing else.
fn may_ask(page: &HeaderValue, headers: &HeaderMap) -> HeaderMap {
    let mut said = HeaderMap::new();
    said.insert(ACCESS_CONTROL_ALLOW_ORIGIN, page.clone());
    said.insert(VARY, HeaderValue::from_static("Origin, Access-Control-Request-Method, Access-Control-Request-Headers"));
    said.insert(ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static(METHODS));
    let mut asked = headers.get_all(ACCESS_CONTROL_REQUEST_HEADERS).iter();
    if let (Some(asked), None) = (asked.next(), asked.next()) {
        if asked.len() <= HEADERS_AT_MOST && asked.as_bytes().iter().all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~, ".contains(byte)) {
            said.insert(ACCESS_CONTROL_ALLOW_HEADERS, asked.clone());
        }
    }
    said.insert(ACCESS_CONTROL_MAX_AGE, HeaderValue::from(KEPT_SECS));
    said
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::header::ACCESS_CONTROL_ALLOW_CREDENTIALS;

    /// A program that asks for no token and listens on `bound`, told that
    /// `listed` is allowed.
    fn open(listed: &[&str], bound: &str) -> Allowed {
        told(listed, false, bound)
    }

    fn told(listed: &[&str], tokens: bool, bound: &str) -> Allowed {
        let allowed = Allowed::of("reader", listed.iter().map(|written| super::listed(written).unwrap()), tokens);
        allowed.listens_on(bound.parse().unwrap());
        allowed
    }

    /// What becomes of a request by `method` at `at` with `headers`.
    fn judged(allowed: &Allowed, method: &str, at: &str, headers: &[(&str, &str)]) -> Judged {
        let mut sent = HeaderMap::new();
        for (name, value) in headers {
            sent.append(hyper::header::HeaderName::from_bytes(name.as_bytes()).unwrap(), HeaderValue::from_bytes(value.as_bytes()).unwrap());
        }
        allowed.judge(&Method::from_bytes(method.as_bytes()).unwrap(), &at.parse().unwrap(), &sent, false)
    }

    fn answered(judged: &Judged) -> bool {
        matches!(judged, Judged::Answered(None))
    }

    const LOOPBACK_ONLY: &str = "127.0.0.1:7280";
    const EVERYWHERE: &str = "0.0.0.0:7280";

    #[test]
    fn what_is_allowed_is_an_origin_or_a_name_and_null_is_neither() {
        // With a scheme, an origin, kept as a browser sends it.
        assert_eq!(listed(" https://App.example.com:443/ "), Ok(Listed::Origin("https://App.example.com".to_string())));
        assert_eq!(listed("http://localhost:3000"), Ok(Listed::Origin("http://localhost:3000".to_string())));
        // Without, a name, in small letters and without the dot that may end it; with a dot before it, every name under it.
        assert_eq!(listed("Reader.Internal."), Ok(Listed::Name("reader.internal".to_string())));
        assert_eq!(listed(".svc.cluster.local"), Ok(Listed::Under(".svc.cluster.local".to_string())));
        assert_eq!(listed("my_reader"), Ok(Listed::Name("my_reader".to_string())));
        assert_eq!(listed(".LocalHost"), Ok(Listed::Under(".localhost".to_string())));
        // What was meant as an origin and written without its scheme is a name, and is held as one.
        assert_eq!(listed("grafana.example.com"), Ok(Listed::Name("grafana.example.com".to_string())));
        // An address in figures is a name like another.
        for address in ["10.0.0.5", "::1", "[::1]", "localhost"] {
            assert_eq!(listed(address), Ok(Listed::Name(address.to_string())), "{address}");
        }
        // What is neither is refused where it is written, with why.
        for (written, why) in [
            ("null", "cannot be listed"),
            ("NULL", "cannot be listed"),
            ("localhost:3000", "has a port"),
            ("reader.internal/api", "a path"),
            ("*.internal", "a star"),
            ("user@reader", "names a user"),
            ("reader internal", "no name has"),
            ("reader..internal", "nothing beside it"),
            (".", "names nothing"),
            ("", "names nothing"),
            ("https://app.example.com/dash", "a path"),
            ("null://", "no host"),
        ] {
            let refused = listed(written).unwrap_err();
            assert!(refused.contains(why), "{written}: {refused}");
        }
        assert!(listed(&"a".repeat(254)).unwrap_err().contains("longer than a name"));
        // A list in one line, as the environment has it.
        assert_eq!(listed_in("https://app.example.com, reader.internal  .internal,"), Ok(vec![Listed::Origin("https://app.example.com".to_string()), Listed::Name("reader.internal".to_string()), Listed::Under(".internal".to_string())]));
        assert_eq!(listed_in(" "), Ok(Vec::new()));
        assert!(listed_in("reader.internal,null").unwrap_err().contains("cannot be listed"));
    }

    #[test]
    fn an_origin_no_browser_could_send_is_refused_where_it_is_written() {
        for (written, is) in [
            ("https://app.example.com", "https://app.example.com"),
            (" https://App.Example.com/ ", "https://App.Example.com"),
            ("http://localhost:7280", "http://localhost:7280"),
            ("vscode-webview://0a1b", "vscode-webview://0a1b"),
            // A port that is not the scheme's own is the origin's, as the number it is.
            ("https://app.example.com:8443", "https://app.example.com:8443"),
            ("https://app.example.com:08443/", "https://app.example.com:8443"),
            ("http://app.example.com:443", "http://app.example.com:443"),
            ("http://[::1]:7280", "http://[::1]:7280"),
            ("http://[::1]", "http://[::1]"),
            // The scheme's own, which a browser leaves out, is left out.
            ("https://app.example.com:443", "https://app.example.com"),
            ("HTTP://localhost:80/", "HTTP://localhost"),
            ("https://[2001:db8::1]:443", "https://[2001:db8::1]"),
            ("other://host:443", "other://host:443"),
        ] {
            assert_eq!(origin(written).as_deref(), Ok(is), "{written}");
        }
        for (written, why) in [
            ("app.example.com", "no scheme"),
            ("", "no scheme"),
            ("null", "no scheme"),
            ("*", "no scheme"),
            ("://app.example.com", "scheme is none"),
            ("https://", "no host"),
            ("https://app.example.com/mcp", "a path"),
            ("https://app.example.com/?page=1", "a path"),
            ("https://app.example.com?page=1", "more than an address"),
            ("https://app.example.com#top", "more than an address"),
            ("https://someone@app.example.com", "names a user"),
            ("https://app example.com", "a character no origin has"),
            ("https://:8443", "no host"),
            ("https://[]:8443", "no host"),
            ("https://app.example.com:", "no port after it"),
            ("https://app.example.com:https", "no number a port has"),
            ("https://app.example.com:+443", "no number a port has"),
            ("https://app.example.com:99999", "no number a port has"),
            ("https://app.example.com:0", "no number a port has"),
            ("https://app.example.com:443:443", "no number a port has"),
            ("https://[::1", "does not end it"),
            ("https://[::1]7280", "more after its host than a port"),
        ] {
            let refused = origin(written).unwrap_err();
            assert!(refused.contains(why) && refused.contains("https://app.example.com"), "{written}: {refused}");
        }
    }

    #[test]
    fn what_the_environment_lists_is_allowed_where_the_program_was_given_nothing() {
        use std::env::VarError;
        let says = |text: &str| Ok::<String, VarError>(text.to_string());
        let given = vec![Listed::Name("reader.internal".to_string())];
        // Given anything, the environment's list is left out whole, what it lists that could not be listed with it.
        assert_eq!(given_or(given.clone(), says("https://app.example.com")).unwrap(), given);
        assert_eq!(given_or(given.clone(), says("null")).unwrap(), given);
        assert_eq!(given_or(Vec::new(), says("https://app.example.com/, .Internal")).unwrap(), vec![Listed::Origin("https://app.example.com".to_string()), Listed::Under(".internal".to_string())]);
        assert!(given_or(Vec::new(), says("")).unwrap().is_empty());
        assert!(given_or(Vec::new(), Err(VarError::NotPresent)).unwrap().is_empty());
        // What it lists that cannot be listed stops the program, and the words say where it was written.
        let why = given_or(Vec::new(), says("reader.internal null")).unwrap_err().to_string();
        assert!(why.contains("SIGLAKE_ALLOW") && why.contains("cannot be listed"), "{why}");
        assert!(given_or(Vec::new(), Err(VarError::NotUnicode(std::ffi::OsString::from("x")))).unwrap_err().to_string().contains("SIGLAKE_ALLOW"));
        assert_eq!(ALLOW_ENV, "SIGLAKE_ALLOW");
    }

    #[test]
    fn a_request_asks_under_a_name_an_address_or_nothing() {
        for (written, under) in [
            ("localhost", Under::Name("localhost")),
            ("LocalHost.:7280", Under::Name("LocalHost")),
            ("evil.example:7280", Under::Name("evil.example")),
            ("reader.internal.", Under::Name("reader.internal")),
            ("user@evil.example", Under::Name("evil.example")),
            ("127.0.0.1", Under::Address),
            ("127.0.0.1:7280", Under::Address),
            ("127.0.0.1.:7280", Under::Address),
            ("10.1.2.3:", Under::Address),
            ("[::1]:7280", Under::Address),
            ("[::1]", Under::Address),
            ("[fe80::1%eth0]:7280", Under::Address),
            ("::1", Under::Address),
            // What a browser reads as an address and asks no name server about.
            ("127.1:7280", Under::Address),
            ("2130706433", Under::Address),
            ("0x7f.1", Under::Address),
            ("evil.example.123", Under::Address),
            // A last part in sixteens is a number as one in digits is, in either case of its letters.
            ("evil.example.0x7f:7280", Under::Address),
            ("0X7F000001", Under::Address),
            ("reader.0xAb.", Under::Address),
            ("", Under::Nothing),
            ("  ", Under::Nothing),
            (":7280", Under::Nothing),
            (".", Under::Nothing),
            ("[::1", Under::Neither),
            ("[evil.example]:80", Under::Neither),
            ("[::1]evil.example", Under::Neither),
            ("[::1]:http", Under::Neither),
            ("evil.example:80:80", Under::Neither),
            ("evil.example:http", Under::Neither),
        ] {
            assert_eq!(asked_under(written.as_bytes()), under, "{written:?}");
        }
        assert_eq!(asked_under(b"evil\xff.example"), Under::Neither);
        // A number's look in the middle of a name makes no address of it.
        assert_eq!(asked_under(b"127.0.0.1.evil.example"), Under::Name("127.0.0.1.evil.example"));
        assert_eq!(asked_under(b"0x7f.evil"), Under::Name("0x7f.evil"));
        // Nor is a last part that only begins as one in sixteens does.
        assert_eq!(asked_under(b"evil.0xzz"), Under::Name("evil.0xzz"));
        assert_eq!(asked_under(b"evil.x7f"), Under::Name("evil.x7f"));
        // A host that ends in two dots has a last part with nothing in it, which is no number: it is a name, and no address.
        assert_eq!(asked_under(b"evil.example..:7280"), Under::Name("evil.example."));
        assert_eq!(asked_under(b"127.0.0.1.."), Under::Name("127.0.0.1."));
        assert_eq!(asked_under(b"localhost.."), Under::Name("localhost."));
    }

    #[test]
    fn a_client_that_is_no_browser_is_answered_under_whatever_name_reaches_the_program() {
        // It bears no Origin. Where the program listens wider than loopback and was told nothing, under any name: a Service's, a container's, the machine's.
        let everywhere = open(&[], EVERYWHERE);
        for host in ["reader.observability.svc.cluster.local:7280", "reader:7280", "ip-10-0-0-5.internal", "10.0.0.5:7280", "[fd00::5]:7280", "localhost:7280", ""] {
            for (method, at) in [("GET", "/stats"), ("POST", "/api/v1/sql"), ("POST", "/mcp"), ("HEAD", "/readyz")] {
                assert!(answered(&judged(&everywhere, method, at, &[("host", host)])), "{method} {at} under {host:?}");
            }
        }
        // With no Host at all, as a request of HTTP/1.0 is.
        assert!(answered(&judged(&everywhere, "GET", "/stats", &[])));
        // On loopback, under what the machine calls itself: an address in figures, and localhost in any case.
        let loopback = open(&[], LOOPBACK_ONLY);
        for host in ["127.0.0.1:7280", "127.0.0.1", "127.8.9.10:7280", "[::1]:7280", "localhost:7280", "LOCALHOST", "localhost.", "Localhost.:7280", "10.0.0.5:7280", "127.1:7280", "0x7f.1:7280", ""] {
            assert!(answered(&judged(&loopback, "POST", "/api/v1/sql", &[("host", host)])), "{host:?}");
        }
        assert!(answered(&judged(&loopback, "GET", "/stats", &[])));
        assert_eq!(loopback.counted("siglake_query"), "siglake_query_requests_refused{why=\"origin\"} 0\nsiglake_query_requests_refused{why=\"name\"} 0\n");
    }

    #[test]
    fn only_localhost_itself_is_the_machines_own_name_and_a_name_under_it_is_listed_like_any_other() {
        // Not every browser answers a name under localhost itself, and what asks a name server about one can be pointed anywhere.
        let loopback = open(&[], LOOPBACK_ONLY);
        for host in ["reader.localhost:7280", "a.b.LOCALHOST.", "x.localhost", "localhost.localhost", "localhost..", "evil.example.."] {
            assert!(matches!(judged(&loopback, "GET", "/stats", &[("host", host)]), Judged::Refused(Refused::Name(_))), "{host}");
        }
        assert_eq!(judged(&loopback, "GET", "/stats", &[("host", "Reader.LocalHost.:7280")]), Judged::Refused(Refused::Name("Reader.LocalHost".to_string())));
        for host in ["localhost", "LOCALHOST:7280", "localhost."] {
            assert!(answered(&judged(&loopback, "GET", "/stats", &[("host", host)])), "{host}");
        }
        // Listed with its dot, every name under it is known, on loopback and wider; and no name that only ends alike.
        for bound in [LOOPBACK_ONLY, EVERYWHERE] {
            let under_it = open(&[".localhost"], bound);
            for host in ["reader.localhost:7280", "a.b.LOCALHOST.", "localhost", "127.0.0.1:7280"] {
                assert!(answered(&judged(&under_it, "GET", "/stats", &[("host", host)])), "{bound}: {host}");
            }
            for host in ["evil.example", "evillocalhost", "localhost.evil.example"] {
                assert!(matches!(judged(&under_it, "GET", "/stats", &[("host", host)]), Judged::Refused(Refused::Name(_))), "{bound}: {host}");
            }
        }
        // Listed alone, one name under it is known and no other.
        let one = open(&["reader.localhost"], LOOPBACK_ONLY);
        assert!(answered(&judged(&one, "GET", "/stats", &[("host", "reader.localhost:7280")])));
        assert!(matches!(judged(&one, "GET", "/stats", &[("host", "other.localhost")]), Judged::Refused(Refused::Name(_))));
    }

    #[test]
    fn what_a_page_of_another_site_sends_is_refused_for_its_origin() {
        for bound in [LOOPBACK_ONLY, EVERYWHERE] {
            let allowed = open(&[], bound);
            // Asked by a script of the page, read or not: a POST, and a GET that the page would read.
            for (method, at) in [("POST", "/api/v1/sql"), ("POST", "/api/v1/explain"), ("GET", "/stats"), ("GET", "/api/v1/tables"), ("GET", "/no/such/path"), ("OPTIONS", "/api/v1/sql"), ("DELETE", "/stats")] {
                for origin in ["https://evil.example", "http://localhost:7280", "http://127.0.0.1:7280", "null", ""] {
                    assert_eq!(judged(&allowed, method, at, &[("host", "127.0.0.1:7280"), ("origin", origin)]), Judged::Refused(Refused::Origin(origin.to_string())), "{bound}: {method} {at} from {origin:?}");
                }
            }
            // Its asking whether it may ask is refused like the rest, and told nothing.
            assert_eq!(judged(&allowed, "OPTIONS", "/api/v1/sql", &[("origin", "https://evil.example"), ("access-control-request-method", "POST"), ("access-control-request-headers", "content-type")]), Judged::Refused(Refused::Origin("https://evil.example".to_string())));
            assert_eq!(allowed.counted("siglake_query"), "siglake_query_requests_refused{why=\"origin\"} 36\nsiglake_query_requests_refused{why=\"name\"} 0\n");
        }
    }

    #[test]
    fn what_a_page_has_the_browser_fetch_without_an_origin_is_answered_and_told_nothing_of_reading() {
        // An image or a script a page of another site names: a GET with no Origin, under the program's own address. It is answered, and
        // nothing in the reply lets the page read it.
        let allowed = open(&["https://app.example.com"], LOOPBACK_ONLY);
        let judged = judged(&allowed, "GET", "/stats", &[("host", "127.0.0.1:7280"), ("sec-fetch-site", "cross-site"), ("sec-fetch-mode", "no-cors")]);
        assert_eq!(judged, Judged::Answered(None));
        let mut reply = HeaderMap::new();
        allowed.said(None, &mut reply);
        assert!(!reply.contains_key(ACCESS_CONTROL_ALLOW_ORIGIN) && !reply.contains_key(ACCESS_CONTROL_EXPOSE_HEADERS), "{reply:?}");
    }

    #[test]
    fn a_page_that_points_a_name_of_its_own_here_is_refused_by_its_origin_or_by_the_name() {
        // To the browser the page and the program are one site then. Its POST bears the page's origin all the same, wherever the program listens.
        for bound in [LOOPBACK_ONLY, EVERYWHERE] {
            let allowed = open(&[], bound);
            assert_eq!(judged(&allowed, "POST", "/api/v1/sql", &[("host", "evil.example:7280"), ("origin", "http://evil.example:7280")]), Judged::Refused(Refused::Origin("http://evil.example:7280".to_string())), "{bound}");
        }
        // Its GET bears none: on loopback it is refused for the name it asks under.
        let loopback = open(&[], LOOPBACK_ONLY);
        for at in ["/stats", "/api/v1/tables", "/metrics", "/held", "/heap", "/no/such/path"] {
            assert_eq!(judged(&loopback, "GET", at, &[("host", "evil.example:7280")]), Judged::Refused(Refused::Name("evil.example".to_string())), "{at}");
        }
        assert_eq!(loopback.counted("siglake_query"), "siglake_query_requests_refused{why=\"origin\"} 0\nsiglake_query_requests_refused{why=\"name\"} 6\n");
        // Wider, with no name listed, it is answered, and the page reads the reply: the road that is open until names are listed or tokens are asked for.
        let everywhere = open(&[], EVERYWHERE);
        assert!(answered(&judged(&everywhere, "GET", "/stats", &[("host", "evil.example:7280")])));
        // With a name listed, whatever it is, it is closed: the listed name, the machine's own and addresses are answered, and no other.
        for listed in [&["reader.internal"][..], &[".internal"], &["localhost"], &["10.0.0.5"]] {
            let named = open(listed, EVERYWHERE);
            assert_eq!(judged(&named, "GET", "/stats", &[("host", "evil.example:7280")]), Judged::Refused(Refused::Name("evil.example".to_string())), "{listed:?}");
            for host in ["10.0.0.5:7280", "localhost:7280", "[fd00::5]:7280"] {
                assert!(answered(&judged(&named, "GET", "/stats", &[("host", host)])), "{listed:?}: {host}");
            }
        }
    }

    #[test]
    fn a_listed_name_is_answered_and_a_name_under_a_listed_one_and_no_name_that_only_ends_alike() {
        let allowed = open(&["Reader.Internal", ".svc.cluster.local"], EVERYWHERE);
        for host in ["reader.internal:7280", "READER.internal.", "reader.observability.svc.cluster.local:7280", "a.SVC.cluster.local"] {
            assert!(answered(&judged(&allowed, "GET", "/stats", &[("host", host)])), "{host}");
        }
        for host in ["other.internal", "evilreader.internal", "reader.internal.evil.example", "svc.cluster.local", "evilsvc.cluster.local", "xsvc.cluster.local:7280", "localhost.evil.example", "evillocalhost"] {
            assert_eq!(judged(&allowed, "GET", "/stats", &[("host", host)]), Judged::Refused(Refused::Name(host.split(':').next().unwrap().to_string())), "{host}");
        }
    }

    #[test]
    fn what_stands_before_a_program_on_loopback_and_hands_on_the_name_it_was_asked_under_is_refused_until_the_name_is_listed() {
        // A proxy on the same machine that keeps the outer Host, or a name the machine's own file gives 127.0.0.1.
        let told_nothing = open(&[], LOOPBACK_ONLY);
        for host in ["logs.example.com", "reader.internal:7280", "myreader"] {
            assert!(matches!(judged(&told_nothing, "POST", "/api/v1/sql", &[("host", host)]), Judged::Refused(Refused::Name(_))), "{host}");
        }
        let told = open(&["logs.example.com", "myreader"], LOOPBACK_ONLY);
        for host in ["logs.example.com", "myreader:7280", "127.0.0.1:7280"] {
            assert!(answered(&judged(&told, "POST", "/api/v1/sql", &[("host", host)])), "{host}");
        }
        // And a backend that hands the browser's Origin on is refused until the origin is listed.
        assert_eq!(judged(&told, "POST", "/api/v1/sql", &[("host", "127.0.0.1:7280"), ("origin", "https://dash.example.com")]), Judged::Refused(Refused::Origin("https://dash.example.com".to_string())));
        let told = open(&["https://dash.example.com"], LOOPBACK_ONLY);
        assert_eq!(judged(&told, "POST", "/api/v1/sql", &[("host", "127.0.0.1:7280"), ("origin", "https://dash.example.com")]), Judged::Answered(Some(HeaderValue::from_static("https://dash.example.com"))));
    }

    #[test]
    fn the_name_is_read_of_the_host_and_of_the_authority_and_more_than_one_host_is_refused() {
        let loopback = open(&["reader.internal"], LOOPBACK_ONLY);
        // HTTP/2 names where it asks in `:authority`, which is the authority of the request's address here.
        assert_eq!(judged(&loopback, "GET", "http://evil.example:7280/stats", &[]), Judged::Refused(Refused::Name("evil.example".to_string())));
        for at in ["http://127.0.0.1:7280/stats", "http://localhost:7280/stats", "http://[::1]:7280/stats", "http://reader.internal/stats", "https://READER.internal:7280/stats"] {
            assert!(answered(&judged(&loopback, "GET", at, &[])), "{at}");
        }
        // Each name that came is held: a Host beside the authority, either of them.
        assert_eq!(judged(&loopback, "GET", "http://127.0.0.1:7280/stats", &[("host", "evil.example")]), Judged::Refused(Refused::Name("evil.example".to_string())));
        assert_eq!(judged(&loopback, "GET", "http://evil.example/stats", &[("host", "127.0.0.1:7280")]), Judged::Refused(Refused::Name("evil.example".to_string())));
        // More than one Host is no one name, whatever each says.
        assert_eq!(judged(&loopback, "GET", "/stats", &[("host", "127.0.0.1:7280"), ("host", "127.0.0.1:7280")]), Judged::Refused(Refused::Hosts(2)));
        assert_eq!(judged(&loopback, "GET", "/stats", &[("host", "localhost"), ("host", "evil.example"), ("host", "reader.internal")]), Judged::Refused(Refused::Hosts(3)));
        // What is neither a name nor an address is refused, and said back as far as it is fit to be.
        assert_eq!(judged(&loopback, "GET", "/stats", &[("host", "[evil.example]:80")]), Judged::Refused(Refused::Name("[evil.example]:80".to_string())));
        assert_eq!(loopback.counted("siglake_query"), "siglake_query_requests_refused{why=\"origin\"} 0\nsiglake_query_requests_refused{why=\"name\"} 6\n");
        // Where no name is held, neither is their number.
        let everywhere = open(&[], EVERYWHERE);
        assert!(answered(&judged(&everywhere, "GET", "/stats", &[("host", "a"), ("host", "b")])));
    }

    #[test]
    fn a_program_listens_on_loopback_only_where_every_address_it_listens_on_is_loopbacks() {
        for (bound, only) in [("127.0.0.1:7280", true), ("127.8.9.10:7280", true), ("[::1]:7280", true), ("[::ffff:127.0.0.1]:7280", true), ("0.0.0.0:7280", false), ("[::]:7280", false), ("10.0.0.5:7280", false), ("[fd00::5]:7280", false), ("[::ffff:10.0.0.5]:7280", false), ("128.0.0.1:7280", false)] {
            assert_eq!(loopback(bound.parse::<SocketAddr>().unwrap().ip()), only, "{bound}");
            let allowed = open(&[], bound);
            assert_eq!(matches!(judged(&allowed, "GET", "/stats", &[("host", "evil.example")]), Judged::Refused(_)), only, "{bound}");
        }
        // One that has not said where it listens is held as one on loopback is.
        let unsaid = Allowed::of("reader", [], false);
        assert!(matches!(judged(&unsaid, "GET", "/stats", &[("host", "evil.example")]), Judged::Refused(Refused::Name(_))));
        // One that listens on two addresses listens wider if either is, in whichever order they are said.
        for bound in [["127.0.0.1:7280", "0.0.0.0:4317"], ["0.0.0.0:4317", "127.0.0.1:7280"]] {
            let both = Allowed::of("server", [], false);
            bound.iter().for_each(|bound| both.listens_on(bound.parse().unwrap()));
            assert!(answered(&judged(&both, "GET", "/stats", &[("host", "evil.example")])), "{bound:?}");
        }
    }

    #[test]
    fn a_page_of_a_listed_origin_is_answered_and_told_that_it_may_read() {
        let allowed = open(&["https://App.Example.com/", "http://localhost:3000"], LOOPBACK_ONLY);
        for (origin, at) in [("https://app.example.com", "/stats"), ("http://localhost:3000", "/api/v1/sql"), ("HTTPS://APP.example.com", "/mcp")] {
            let page = HeaderValue::from_str(origin).unwrap();
            assert_eq!(judged(&allowed, "POST", at, &[("host", "127.0.0.1:7280"), ("origin", origin)]), Judged::Answered(Some(page.clone())), "{origin}");
            let mut reply = HeaderMap::new();
            reply.insert("content-type", HeaderValue::from_static("application/json"));
            allowed.said(Some(&page), &mut reply);
            // The origin as the page's browser sent it, which is what the browser holds the reply to; never every origin, and never what the browser keeps for the address.
            assert_eq!(reply.get(ACCESS_CONTROL_ALLOW_ORIGIN), Some(&page));
            assert_eq!(reply.get(VARY).map(HeaderValue::as_bytes), Some(&b"Origin"[..]));
            assert_eq!(reply.get(ACCESS_CONTROL_EXPOSE_HEADERS).map(HeaderValue::as_bytes), Some(READ.as_bytes()));
            assert!(!reply.contains_key(ACCESS_CONTROL_ALLOW_CREDENTIALS) && reply.len() == 4, "{reply:?}");
        }
        // Another origin, one that only begins or ends alike, the same with another port or scheme: refused.
        for origin in ["https://app.example.com.evil.example", "https://evil.example/https://app.example.com", "http://app.example.com", "https://app.example.com:8443", "http://localhost:3001", "http://localhost", "null"] {
            assert!(matches!(judged(&allowed, "GET", "/stats", &[("origin", origin)]), Judged::Refused(Refused::Origin(_))), "{origin}");
        }
        // Where two came, each is held; the same one twice is the one.
        assert!(matches!(judged(&allowed, "GET", "/stats", &[("origin", "https://app.example.com"), ("origin", "https://evil.example")]), Judged::Refused(Refused::Origin(_))));
        assert!(matches!(judged(&allowed, "GET", "/stats", &[("origin", "https://evil.example"), ("origin", "https://app.example.com")]), Judged::Refused(Refused::Origin(_))));
        assert!(matches!(judged(&allowed, "GET", "/stats", &[("origin", "https://app.example.com"), ("origin", "https://APP.example.com")]), Judged::Answered(Some(_))));
        // A reply to a request that bears no origin says that replies differ by it, and no more; and where no origin is listed, nothing.
        let mut reply = HeaderMap::new();
        allowed.said(None, &mut reply);
        assert_eq!(reply.iter().map(|(name, value)| (name.as_str(), value.as_bytes())).collect::<Vec<_>>(), [("vary", &b"Origin"[..])]);
        let mut reply = HeaderMap::new();
        open(&["reader.internal"], LOOPBACK_ONLY).said(None, &mut reply);
        assert!(reply.is_empty(), "{reply:?}");
        // A listed origin's page is held to the name it asks under like any asker.
        assert!(matches!(judged(&allowed, "GET", "/stats", &[("host", "evil.example"), ("origin", "https://app.example.com")]), Judged::Refused(Refused::Name(_))));
    }

    #[test]
    fn a_listed_page_that_asks_whether_it_may_ask_is_told_that_it_may_and_no_other_is_told_anything() {
        let allowed = open(&["https://app.example.com"], LOOPBACK_ONLY);
        let asking = [("host", "127.0.0.1:7280"), ("origin", "https://app.example.com"), ("access-control-request-method", "POST"), ("access-control-request-headers", "authorization, content-type,mcp-protocol-version")];
        let Judged::MayAsk(said) = judged(&allowed, "OPTIONS", "/api/v1/sql", &asking) else {
            panic!("not told that it may ask");
        };
        let mut said: Vec<(&str, &str)> = said.iter().map(|(name, value)| (name.as_str(), value.to_str().unwrap())).collect();
        said.sort();
        assert_eq!(
            said,
            [
                ("access-control-allow-headers", "authorization, content-type,mcp-protocol-version"),
                ("access-control-allow-methods", "GET, POST"),
                ("access-control-allow-origin", "https://app.example.com"),
                ("access-control-max-age", "600"),
                ("vary", "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"),
            ]
        );
        // It asked to send no header of its own: told of none.
        let Judged::MayAsk(said) = judged(&allowed, "OPTIONS", "/stats", &asking[..3]) else {
            panic!("not told that it may ask");
        };
        assert!(!said.contains_key(ACCESS_CONTROL_ALLOW_HEADERS) && said.len() == 4, "{said:?}");
        // What it asked to send is said back only where it is one line of header names of no great length.
        let long = format!("x-a{}", ", x-a".repeat(HEADERS_AT_MOST / 5 + 1));
        for headers in [long.as_str(), "content-type\u{e9}", "content-type; x", "x-a(b)"] {
            let Judged::MayAsk(said) = judged(&allowed, "OPTIONS", "/stats", &[asking[1], asking[2], ("access-control-request-headers", headers)]) else {
                panic!("not told that it may ask");
            };
            assert!(!said.contains_key(ACCESS_CONTROL_ALLOW_HEADERS), "{headers}");
        }
        let Judged::MayAsk(said) = judged(&allowed, "OPTIONS", "/stats", &[asking[1], asking[2], ("access-control-request-headers", "x-a"), ("access-control-request-headers", "x-b")]) else {
            panic!("not told that it may ask");
        };
        assert!(!said.contains_key(ACCESS_CONTROL_ALLOW_HEADERS));
        let at_most = "a".repeat(HEADERS_AT_MOST);
        let Judged::MayAsk(said) = judged(&allowed, "OPTIONS", "/stats", &[asking[1], asking[2], ("access-control-request-headers", at_most.as_str())]) else {
            panic!("not told that it may ask");
        };
        assert_eq!(said.get(ACCESS_CONTROL_ALLOW_HEADERS).map(HeaderValue::len), Some(HEADERS_AT_MOST));
        // An OPTIONS that asks for no method is no such asking, and goes where any request goes; so does every other method.
        assert!(matches!(judged(&allowed, "OPTIONS", "/stats", &asking[..2]), Judged::Answered(Some(_))));
        assert!(matches!(judged(&allowed, "POST", "/stats", &asking), Judged::Answered(Some(_))));
        // One that bears no origin is no page's, and one of an origin not listed is refused.
        assert_eq!(judged(&allowed, "OPTIONS", "/stats", &[asking[0], asking[2]]), Judged::Answered(None));
        assert!(matches!(judged(&allowed, "OPTIONS", "/stats", &[("origin", "https://evil.example"), asking[2]]), Judged::Refused(Refused::Origin(_))));
        // Nor is a listed page told that it may ask under a name that is not held.
        assert!(matches!(judged(&allowed, "OPTIONS", "/stats", &[("host", "evil.example"), asking[1], asking[2]]), Judged::Refused(Refused::Name(_))));
    }

    #[test]
    fn a_program_that_asks_for_a_token_refuses_no_origin_and_told_of_no_name_holds_none() {
        // Told nothing: nothing here touches a request or its reply.
        let told_nothing = told(&[], true, LOOPBACK_ONLY);
        assert!(told_nothing.holds_to_nothing());
        // Told of an origin and of no name: its page is told that it may read, and may ask whether it may ask; no other origin is refused, since the
        // token is asked of each, and no name is held, on loopback either.
        let page = told(&["https://app.example.com"], true, LOOPBACK_ONLY);
        assert!(!page.holds_to_nothing());
        for allowed in [&told_nothing, &page] {
            for (method, at) in [("GET", "/stats"), ("POST", "/api/v1/sql"), ("OPTIONS", "/api/v1/sql")] {
                for headers in [&[("host", "evil.example:7280")][..], &[("origin", "https://evil.example")], &[("origin", "null"), ("host", "evil.example")], &[("host", "a"), ("host", "b")], &[("origin", "https://evil.example"), ("access-control-request-method", "POST")], &[("origin", "https://app.example.com"), ("origin", "https://evil.example")]] {
                    assert_eq!(judged(allowed, method, at, headers), Judged::Answered(None), "{method} {at} {headers:?}");
                }
            }
            assert_eq!(allowed.counted("siglake_query"), "");
        }
        let listed = HeaderValue::from_static("https://app.example.com");
        assert_eq!(judged(&page, "POST", "/api/v1/sql", &[("host", "evil.example"), ("origin", "https://app.example.com")]), Judged::Answered(Some(listed.clone())));
        assert!(matches!(judged(&page, "OPTIONS", "/api/v1/sql", &[("origin", "https://app.example.com"), ("access-control-request-method", "POST")]), Judged::MayAsk(_)));
        // The program told nothing answers its page as it answers anyone: no origin is listed, so none is a listed page's.
        assert_eq!(judged(&told_nothing, "POST", "/api/v1/sql", &[("origin", "https://app.example.com")]), Judged::Answered(None));
        let mut reply = HeaderMap::new();
        told_nothing.said(None, &mut reply);
        assert!(reply.is_empty(), "{reply:?}");
    }

    #[test]
    fn a_program_that_asks_for_a_token_holds_a_listed_name_as_one_without_does() {
        for bound in [LOOPBACK_ONLY, EVERYWHERE] {
            let names = told(&["reader.internal"], true, bound);
            assert!(!names.holds_to_nothing());
            // At every address, those that ask for no token among them, and whatever token a request bears: the name is held before a token is looked at.
            for (method, at) in [("GET", "/readyz"), ("GET", "/metrics"), ("GET", "/api/v1/version"), ("GET", "/stats"), ("POST", "/api/v1/sql")] {
                assert_eq!(judged(&names, method, at, &[("host", "evil.example:7280"), ("authorization", "Bearer all of it")]), Judged::Refused(Refused::Name("evil.example".to_string())), "{bound}: {method} {at}");
                for host in ["reader.internal:7280", "READER.internal.", "localhost", "10.0.0.5:7280", "[::1]:7280", ""] {
                    assert!(answered(&judged(&names, method, at, &[("host", host)])), "{bound}: {method} {at} under {host:?}");
                }
            }
            assert_eq!(judged(&names, "GET", "/readyz", &[("host", "a"), ("host", "b")]), Judged::Refused(Refused::Hosts(2)), "{bound}");
            // No origin is refused there, as nowhere with tokens: under a known name the request goes on, to be asked for its token.
            assert_eq!(judged(&names, "POST", "/api/v1/sql", &[("host", "reader.internal"), ("origin", "https://evil.example")]), Judged::Answered(None), "{bound}");
            assert!(matches!(judged(&names, "POST", "/api/v1/sql", &[("host", "evil.example"), ("origin", "https://evil.example")]), Judged::Refused(Refused::Name(_))), "{bound}");
            // What was refused for its name is counted, and there is no line for origins, of which none is refused.
            assert_eq!(names.counted("siglake_query"), "siglake_query_requests_refused{why=\"name\"} 7\n", "{bound}");
            // No reply is touched where no origin is listed.
            let mut reply = HeaderMap::new();
            names.said(None, &mut reply);
            assert!(reply.is_empty(), "{bound}: {reply:?}");
        }
        // Every name under a listed one, and a listed origin's page is held to the name it asks under like any asker.
        let both = told(&[".internal", "https://app.example.com"], true, EVERYWHERE);
        assert!(matches!(judged(&both, "GET", "/stats", &[("host", "evil.example"), ("origin", "https://app.example.com")]), Judged::Refused(Refused::Name(_))));
        assert_eq!(judged(&both, "GET", "/stats", &[("host", "a.internal"), ("origin", "https://app.example.com")]), Judged::Answered(Some(HeaderValue::from_static("https://app.example.com"))));
        assert_eq!(both.counted("siglake_query"), "siglake_query_requests_refused{why=\"name\"} 1\n");
    }

    #[test]
    fn where_the_origin_of_every_request_is_held_the_first_that_is_not_listed_is_what_is_refused() {
        // As the protocol's address asks it, of a program with tokens as of one without.
        for tokens in [false, true] {
            let allowed = told(&["https://app.example.com"], tokens, LOOPBACK_ONLY);
            let of = |origins: &[&str]| {
                let mut sent = HeaderMap::new();
                for origin in origins {
                    sent.append(ORIGIN, HeaderValue::from_str(origin).unwrap());
                }
                allowed.refused_for_its_origin(&sent)
            };
            assert_eq!(of(&[]), None, "{tokens}");
            assert_eq!(of(&["https://app.example.com"]), None, "{tokens}");
            assert_eq!(of(&["HTTPS://APP.example.com", "https://app.example.com"]), None, "{tokens}");
            assert_eq!(of(&["https://evil.example"]), Some(Refused::Origin("https://evil.example".to_string())), "{tokens}");
            assert_eq!(of(&["https://app.example.com", "null", "https://evil.example"]), Some(Refused::Origin("null".to_string())), "{tokens}");
            assert_eq!(of(&[""]), Some(Refused::Origin(String::new())), "{tokens}");
            // Nothing is counted here: whoever asks counts what it refuses.
            assert!(!allowed.counted("siglake_query").contains("why=\"origin\"} 3"), "{tokens}");
        }
        // Told of none, every origin is one that is not listed.
        let told_nothing = told(&[], true, EVERYWHERE);
        let mut sent = HeaderMap::new();
        sent.append(ORIGIN, HeaderValue::from_static("http://localhost:7280"));
        assert_eq!(told_nothing.refused_for_its_origin(&sent), Some(Refused::Origin("http://localhost:7280".to_string())));
    }

    #[test]
    fn where_a_request_goes_may_hold_its_origin_itself_and_its_name_is_held_here_all_the_same() {
        let allowed = open(&["https://app.example.com"], LOOPBACK_ONLY);
        let held_there = |headers: &[(&str, &str)]| {
            let mut sent = HeaderMap::new();
            for (name, value) in headers {
                sent.append(hyper::header::HeaderName::from_bytes(name.as_bytes()).unwrap(), HeaderValue::from_bytes(value.as_bytes()).unwrap());
            }
            allowed.judge(&Method::POST, &"/mcp".parse().unwrap(), &sent, true)
        };
        // An origin not listed is not refused here, and is no listed page's: it goes on, to be refused there.
        assert_eq!(held_there(&[("host", "127.0.0.1:7280"), ("origin", "https://evil.example")]), Judged::Answered(None));
        assert_eq!(held_there(&[("origin", "https://app.example.com"), ("origin", "https://evil.example")]), Judged::Answered(None));
        assert_eq!(held_there(&[("origin", "https://app.example.com")]), Judged::Answered(Some(HeaderValue::from_static("https://app.example.com"))));
        assert_eq!(held_there(&[("host", "evil.example"), ("origin", "https://evil.example")]), Judged::Refused(Refused::Name("evil.example".to_string())));
        assert_eq!(allowed.counted("siglake_query"), "siglake_query_requests_refused{why=\"origin\"} 0\nsiglake_query_requests_refused{why=\"name\"} 1\n");
    }

    #[test]
    fn a_refusal_says_what_was_refused_and_the_flag_and_no_more_of_it_than_is_fit() {
        let origin = Refused::Origin("https://evil.example".to_string()).words("reader");
        assert!(origin.contains("(https://evil.example)") && origin.contains("--allow") && origin.contains("this reader"), "{origin}");
        // The words are true of a program that asks for a token as of one that asks for none: the protocol's address says them of both.
        assert!(!origin.contains("token"), "{origin}");
        let name = Refused::Name("evil.example".to_string()).words("server");
        assert!(name.contains("(evil.example)") && name.contains("--allow") && name.contains("this server"), "{name}");
        let hosts = Refused::Hosts(2).words("reader");
        assert!(hosts.contains("2 Host headers") && hosts.contains("--allow"), "{hosts}");
        // What the asker sent is said back in its first bytes, with nothing that ends a line.
        assert_eq!(shown(b"https://evil.example"), "https://evil.example");
        assert_eq!(shown(b"a\r\nb\x1b[2J\x00c"), "a\u{fffd}\u{fffd}b\u{fffd}[2J\u{fffd}c");
        assert_eq!(shown(b"\xff\xfe"), "\u{fffd}\u{fffd}");
        let long = shown(&[b'a'; 4096]);
        assert_eq!((long.chars().count(), long.ends_with('…')), (SHOWN_AT_MOST + 1, true));
        let allowed = open(&[], LOOPBACK_ONLY);
        let long = format!("https://{}.example", "a".repeat(4096));
        let Judged::Refused(Refused::Origin(said)) = judged(&allowed, "GET", "/stats", &[("origin", long.as_str())]) else {
            panic!("not refused");
        };
        assert_eq!(said.chars().count(), SHOWN_AT_MOST + 1);
    }

    #[test]
    fn a_program_says_at_start_what_it_was_told_as_what_it_took_it_for_and_what_is_open() {
        let (by_get, without) = ("what it says of itself", "what it says to anyone");
        // No token, wider than loopback, no name listed: what a page can read is said, what closes it, and what tokens leave open.
        let (nothing, an_origin): (&[&str], &[&str]) = (&[], &["https://app.example.com"]);
        for listed in [nothing, an_origin] {
            let said = open(listed, EVERYWHERE).said_at_start(by_get, without);
            let open_line = said.last().unwrap();
            assert!(open_line.contains("no token is asked for") && open_line.contains("can read by GET what it says of itself") && open_line.contains("--allow") && open_line.contains("--tokens") && open_line.contains("but for what it says to anyone"), "{said:?}");
            assert_eq!(said.len(), 1 + listed.len());
        }
        // On loopback, with a name listed, or with tokens, nothing is open that way and no such line is said.
        for allowed in [open(&[], LOOPBACK_ONLY), open(&[], "[::1]:7280"), open(&["reader.internal"], EVERYWHERE), open(&[".internal"], EVERYWHERE), told(&[], true, EVERYWHERE), told(&["reader.internal"], true, EVERYWHERE), Allowed::of("reader", [], false)] {
            let said = allowed.said_at_start(by_get, without);
            assert!(!said.iter().any(|said| said.contains("no token is asked for")), "{said:?}");
        }
        assert!(open(&[], LOOPBACK_ONLY).said_at_start(by_get, without).is_empty());
        assert!(told(&[], true, EVERYWHERE).said_at_start(by_get, without).is_empty());
        // What it was told is said back as what it was taken for: with a scheme an origin, and without one a name, whatever was meant.
        let said = open(&["https://app.example.com", "http://localhost:3000", "reader.internal", ".internal", "grafana.example.com"], EVERYWHERE).said_at_start(by_get, without);
        assert_eq!(said.len(), 2);
        assert!(said[0].starts_with("origins listed (--allow): https://app.example.com, http://localhost:3000. ") && said[0].contains("is answered, and may read"), "{said:?}");
        assert!(said[1].starts_with("names listed (--allow): reader.internal, grafana.example.com, .internal. ") && said[1].contains("under no other name"), "{said:?}");
        // A name listed where a token is asked for is held all the same, and that is said; a listed origin's page is asked for its token.
        let said = told(&["reader.internal", "https://app.example.com"], true, EVERYWHERE).said_at_start(by_get, without);
        assert!(said.len() == 2 && said[0].contains("is asked for a token") && said[1].starts_with("names listed (--allow): reader.internal. ") && said[1].ends_with("under no other name, with a token or without"), "{said:?}");
    }
}
