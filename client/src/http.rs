//! One request to a reader over HTTP/1.1, and its reply as it arrives.
//!
//! A connection carries one request. A question in hand is ended by closing
//! its connection, which is how a reader knows its asker has gone, and a
//! reply that ends before HTTP says its body is whole is told from one that
//! is: the forms that have no last line of their own are whole only then.
//!
//! No request waits without end unless it is told to: for a connection,
//! for a reply to begin, and for each part of a reply there is a time after
//! which the request is given up and its connection closed.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::header::{HeaderMap, HeaderValue};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

use crate::config::Resolved;
use crate::failure::{Failure, Kind};

/// A reader's address, taken apart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub https: bool,
    /// The host as a name or an address, an IPv6 address without its brackets.
    pub host: String,
    pub port: u16,
    /// What stands before the reader's own paths, for a reader behind a
    /// path of a gateway: empty, or `/something` with no slash at its end.
    pub prefix: String,
}

impl Target {
    pub fn parse(url: &str) -> Result<Target, Failure> {
        let wrong = |why: &str| Failure::config(format!("{url:?} is not a reader's address: {why}")).hint("an address is http://host:port or https://host[:port][/path]");
        let url = url.trim();
        let (https, rest) = if let Some(rest) = strip_prefix_ignore_case(url, "https://") {
            (true, rest)
        } else if let Some(rest) = strip_prefix_ignore_case(url, "http://") {
            (false, rest)
        } else {
            return Err(wrong("it begins with neither http:// nor https://"));
        };
        if rest.split(['/', '?', '#']).next().unwrap_or("").contains('@') {
            // Not said back: what stands before the @ is a secret.
            return Err(Failure::config("the reader's address has a name or a password in it, and none is taken there: a reader is given a token").hint("an address is http://host:port or https://host[:port][/path]"));
        }
        if rest.contains(['?', '#']) {
            return Err(wrong("it has a query or a fragment"));
        }
        if rest.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(wrong("it has a space in it"));
        }
        let (authority, path) = match rest.find('/') {
            Some(at) => rest.split_at(at),
            None => (rest, ""),
        };
        let (host, port) = if let Some(inside) = authority.strip_prefix('[') {
            let Some((host, after)) = inside.split_once(']') else { return Err(wrong("its [ is not closed")) };
            match after.strip_prefix(':') {
                Some(port) => (host, Some(port)),
                None if after.is_empty() => (host, None),
                None => return Err(wrong("what follows ] is not a port")),
            }
        } else {
            match authority.rsplit_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            }
        };
        if host.is_empty() {
            return Err(wrong("it names no host"));
        }
        let port = match port {
            Some(port) => port.parse::<u16>().ok().filter(|port| *port != 0).ok_or_else(|| wrong("its port is not a number from 1 to 65535"))?,
            None if https => 443,
            None => 80,
        };
        Ok(Target { https, host: host.to_ascii_lowercase(), port, prefix: path.trim_end_matches('/').to_string() })
    }

    /// The address is of this machine: what is sent there passes no wire.
    pub fn is_this_machine(&self) -> bool {
        let host = self.host.trim_end_matches('.');
        host == "localhost" || host.ends_with(".localhost") || host.parse::<std::net::IpAddr>().is_ok_and(|address| address.to_canonical().is_loopback())
    }

    /// What the `Host` header says: the port only where it is not the scheme's own.
    pub fn host_header(&self) -> String {
        let host = if self.host.contains(':') { format!("[{}]", self.host) } else { self.host.clone() };
        if self.port == if self.https { 443 } else { 80 } {
            host
        } else {
            format!("{host}:{}", self.port)
        }
    }

    pub fn url(&self) -> String {
        format!("{}://{}{}", if self.https { "https" } else { "http" }, self.host_header(), self.prefix)
    }
}

fn strip_prefix_ignore_case<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
    let head = text.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix).then(|| &text[prefix.len()..])
}

trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

/// What a command asks a reader through.
#[derive(Clone)]
pub struct Client {
    pub target: Target,
    token: Option<String>,
    tls: Option<Arc<rustls::ClientConfig>>,
    connect_timeout: Duration,
    /// How long to wait for a reply to begin, and for each part of one
    /// after the part before; `None` waits without end.
    wait: Option<Duration>,
    said_by: String,
    /// The profile whose token was held back from this endpoint, for the
    /// words of a reply that asks for one.
    pub token_withheld: Option<String>,
}

pub const AGENT: &str = concat!("siglake-client/", env!("CARGO_PKG_VERSION"));

/// How long a request waits for its reply to begin, and for each part of
/// it, unless told: as long as a reader lets a question run unless its
/// operator said otherwise (its `--max-seconds`, 300), and five seconds
/// more, in which a reader that gave a question up then has said so.
pub const DEFAULT_WAIT: Duration = Duration::from_secs(305);

/// The task that drives a connection, ended with whatever holds this: a
/// request given up, for its time or because its asker went away, closes
/// its connection there and then, and the reader ends the question.
struct Driven(tokio::task::JoinHandle<()>);

impl Drop for Driven {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Client {
    pub fn new(resolved: &Resolved) -> Result<Client, Failure> {
        let target = Target::parse(&resolved.endpoint)?;
        let tls = if target.https { Some(Arc::new(trust(resolved.ca_file.as_deref())?)) } else { None };
        Ok(Client { target, token: resolved.token.clone(), tls, connect_timeout: resolved.connect_timeout, wait: Some(DEFAULT_WAIT), said_by: resolved.said_by.clone(), token_withheld: resolved.token_withheld.clone() })
    }

    /// The same client, waiting this long for a reply to begin and for each
    /// part of one; `None` waits without end.
    pub fn waiting(&self, wait: Option<Duration>) -> Client {
        Client { wait, ..self.clone() }
    }

    /// How long this client waits for a reply to begin and for each part of one.
    pub fn wait(&self) -> Option<Duration> {
        self.wait
    }

    pub fn has_token(&self) -> bool {
        self.token.is_some()
    }

    /// A token goes with each request, over a wire, as it is: whatever is
    /// between this machine and the reader's can read it.
    pub fn sends_a_token_in_the_clear(&self) -> bool {
        self.token.is_some() && !self.target.https && !self.target.is_this_machine()
    }

    fn unreachable(&self, why: impl std::fmt::Display) -> Failure {
        Failure::new(Kind::Connect, format!("could not reach the reader at {}: {why}", self.target.url())).hint(format!("the address is {}", self.said_by))
    }

    async fn connect(&self) -> Result<Box<dyn Stream>, Failure> {
        let dial = TcpStream::connect((self.target.host.as_str(), self.target.port));
        let tcp = match tokio::time::timeout(self.connect_timeout, dial).await {
            Ok(Ok(tcp)) => tcp,
            Ok(Err(err)) => return Err(self.unreachable(err)),
            Err(_) => return Err(self.unreachable(format!("no connection within {:?}", self.connect_timeout))),
        };
        let _ = tcp.set_nodelay(true);
        // A peer that has gone without a word (a machine switched off, a
        // path that drops what it carries) is found by TCP's own probes,
        // also by a client told to wait without end.
        let probes = socket2::TcpKeepalive::new().with_time(Duration::from_secs(60)).with_interval(Duration::from_secs(15));
        let _ = socket2::SockRef::from(&tcp).set_tcp_keepalive(&probes);
        let Some(tls) = &self.tls else { return Ok(Box::new(tcp)) };
        let name = rustls::pki_types::ServerName::try_from(self.target.host.clone()).map_err(|_| self.unreachable("its host is not a name a certificate can be for"))?;
        let shake = tokio_rustls::TlsConnector::from(tls.clone()).connect(name, tcp);
        match tokio::time::timeout(self.connect_timeout, shake).await {
            Ok(Ok(stream)) => Ok(Box::new(stream)),
            Ok(Err(err)) => Err(self.unreachable(format!("TLS: {err}"))),
            Err(_) => Err(self.unreachable(format!("no TLS session within {:?}", self.connect_timeout))),
        }
    }

    /// Send one request on a connection of its own and return the reply
    /// once its status and headers are read. `path` is the reader's own
    /// (`/api/v1/sql`). With `trailers` the reader is told that what it says
    /// after a reply is taken.
    pub async fn send(&self, method: http::Method, path: &str, accept: Option<&str>, body: Option<Vec<u8>>, trailers: bool) -> Result<Reply, Failure> {
        let stream = self.connect().await?;
        let (mut sender, connection) = hyper::client::conn::http1::Builder::new()
            .handshake::<_, Full<Bytes>>(TokioIo::new(stream))
            .await
            .map_err(|err| self.unreachable(err))?;
        let driven = Driven(tokio::spawn(async move {
            let _ = connection.await;
        }));
        let mut request = http::Request::builder()
            .method(method)
            .uri(format!("{}{}", self.target.prefix, path))
            .header(http::header::HOST, self.target.host_header())
            .header(http::header::USER_AGENT, AGENT);
        if let Some(accept) = accept {
            request = request.header(http::header::ACCEPT, accept);
        }
        if trailers {
            // RFC 9110, 10.1.4: TE is said with the connection option of its name.
            request = request.header(http::header::TE, "trailers").header(http::header::CONNECTION, "TE");
        }
        if let Some(token) = &self.token {
            let mut bearer = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Failure::config("the token has a character no header carries"))?;
            bearer.set_sensitive(true);
            request = request.header(http::header::AUTHORIZATION, bearer);
        }
        let request = match body {
            Some(body) => request.header(http::header::CONTENT_TYPE, "application/json").body(Full::new(Bytes::from(body))),
            None => request.body(Full::new(Bytes::new())),
        }
        .map_err(|err| Failure::new(Kind::Failed, format!("the request could not be made: {err}")))?;
        let sent = sender.send_request(request);
        let response = match self.wait {
            Some(wait) => match tokio::time::timeout(wait, sent).await {
                Ok(response) => response,
                Err(_) => return Err(Failure::new(Kind::Time, format!("no reply from {} within {wait:?}", self.target.url()))),
            },
            None => sent.await,
        };
        let response = match response {
            Ok(response) => response,
            Err(err) => {
                return Err(if err.is_incomplete_message() || err.is_closed() || err.is_canceled() {
                    Failure::new(Kind::Incomplete, format!("the reader at {} closed the connection without a reply", self.target.url()))
                } else {
                    Failure::new(Kind::Reply, format!("what answered at {} did not answer as HTTP: {err}", self.target.url())).hint("is the address a siglake reader's?")
                });
            }
        };
        let (parts, body) = response.into_parts();
        Ok(Reply { status: parts.status.as_u16(), headers: parts.headers, body, trailers: None, ended: false, idle: self.wait, driven, _sender: sender })
    }
}

/// The certificates a reader's are checked against: the system's, or the
/// file's in their place.
fn trust(ca_file: Option<&Path>) -> Result<rustls::ClientConfig, Failure> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::CertificateDer;
    let mut roots = rustls::RootCertStore::empty();
    match ca_file {
        Some(path) => {
            let wrong = |why: String| Failure::config(format!("the certificates of {} could not be read: {why}", path.display()));
            let found = CertificateDer::pem_file_iter(path).map_err(|err| wrong(err.to_string()))?;
            for certificate in found {
                roots.add(certificate.map_err(|err| wrong(err.to_string()))?).map_err(|err| wrong(err.to_string()))?;
            }
            if roots.is_empty() {
                return Err(wrong("it holds no certificate".into()));
            }
        }
        None => {
            let found = rustls_native_certs::load_native_certs();
            for certificate in found.certs {
                let _ = roots.add(certificate);
            }
            if roots.is_empty() {
                let why = found.errors.first().map(|err| err.to_string()).unwrap_or_else(|| "none were found".into());
                return Err(Failure::config(format!("the system's certificates could not be read: {why}")).hint("--ca-file, SIGLAKE_CA_FILE or SSL_CERT_FILE names a PEM file of certificates to trust"));
            }
        }
    }
    // rustls deprecates this provider because it has no post-quantum key
    // exchange. It is the one the servers use (`src/catalog.rs`), it builds
    // for every machine the client is built for with a C compiler alone,
    // and it is changed with theirs, on purpose.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| Failure::new(Kind::Failed, format!("TLS could not be set up: {err}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(config)
}

/// A reply: its status and headers, and its body as it arrives.
pub struct Reply {
    pub status: u16,
    pub headers: HeaderMap,
    body: Incoming,
    trailers: Option<HeaderMap>,
    ended: bool,
    /// How long to wait for each part of the body.
    idle: Option<Duration>,
    /// The connection goes with the reply: a question still under way ends.
    driven: Driven,
    _sender: hyper::client::conn::http1::SendRequest<Full<Bytes>>,
}

impl Reply {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|value| value.to_str().ok())
    }

    /// The media type, without its parameters, in lower case.
    pub fn content_type(&self) -> String {
        self.header("content-type").unwrap_or("").split(';').next().unwrap_or("").trim().to_ascii_lowercase()
    }

    /// The next bytes of the body; `None` once the body has ended as HTTP
    /// ends one. A body that ends otherwise is a failure of the kind
    /// `incomplete`.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>, Failure> {
        loop {
            if self.ended {
                return Ok(None);
            }
            let frame = match self.idle {
                Some(idle) => match tokio::time::timeout(idle, self.body.frame()).await {
                    Ok(frame) => frame,
                    Err(_) => {
                        self.ended = true;
                        self.driven.0.abort();
                        return Err(Failure::new(Kind::Time, format!("the reply stopped: nothing more of it arrived within {idle:?}")));
                    }
                },
                None => self.body.frame().await,
            };
            match frame {
                None => {
                    self.ended = true;
                    return Ok(None);
                }
                Some(Ok(frame)) => match frame.into_data() {
                    Ok(data) if data.is_empty() => continue,
                    Ok(data) => return Ok(Some(data)),
                    Err(frame) => {
                        if let Ok(trailers) = frame.into_trailers() {
                            self.trailers = Some(trailers);
                        }
                    }
                },
                Some(Err(err)) => {
                    self.ended = true;
                    return Err(Failure::new(Kind::Incomplete, format!("the reply ended short: {err}")));
                }
            }
        }
    }

    /// What the reader said after the body, once the body has ended.
    pub fn trailer(&self, name: &str) -> Option<&str> {
        self.trailers.as_ref()?.get(name)?.to_str().ok()
    }

    pub fn has_trailers(&self) -> bool {
        self.trailers.is_some()
    }

    /// The body's first bytes, `most` of them at the most. No more is read.
    pub async fn first(&mut self, most: usize) -> Vec<u8> {
        let mut first = Vec::new();
        while first.len() < most {
            match self.chunk().await {
                Ok(Some(chunk)) => first.extend_from_slice(&chunk[..chunk.len().min(most - first.len())]),
                _ => break,
            }
        }
        first
    }

    /// The whole body, when it is `most` bytes or fewer; `Ok(None)` when it is longer.
    pub async fn collect(&mut self, most: usize) -> Result<Option<Vec<u8>>, Failure> {
        let mut whole = Vec::new();
        while let Some(chunk) = self.chunk().await? {
            if whole.len() + chunk.len() > most {
                return Ok(None);
            }
            whole.extend_from_slice(&chunk);
        }
        Ok(Some(whole))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_are_taken_apart() {
        let plain = Target::parse("http://127.0.0.1:7280").unwrap();
        assert_eq!(plain, Target { https: false, host: "127.0.0.1".into(), port: 7280, prefix: String::new() });
        assert_eq!((plain.host_header().as_str(), plain.url().as_str()), ("127.0.0.1:7280", "http://127.0.0.1:7280"));
        let named = Target::parse(" HTTPS://Ask.Example.com/siglake/ ").unwrap();
        assert_eq!(named, Target { https: true, host: "ask.example.com".into(), port: 443, prefix: "/siglake".into() });
        assert_eq!((named.host_header().as_str(), named.url().as_str()), ("ask.example.com", "https://ask.example.com/siglake"));
        let six = Target::parse("http://[::1]:7280/").unwrap();
        assert_eq!((six.host.as_str(), six.port, six.host_header().as_str()), ("::1", 7280, "[::1]:7280"));
        assert_eq!(Target::parse("http://[fe80::1]").unwrap().port, 80);
        assert_eq!(Target::parse("https://host:8443").unwrap().host_header(), "host:8443");
        for wrong in ["", "host:7280", "ftp://host", "http://", "http://:7280", "http://host:0", "http://host:port", "http://host:70000", "http://user:secret@host", "http://host/a?b=c", "http://host/#x", "http://ho st", "http://[::1", "http://[::1]x"] {
            let refused = Target::parse(wrong).unwrap_err();
            assert_eq!(refused.kind, Kind::Config, "{wrong:?}");
            assert!(!refused.to_json().contains("secret"), "a password in an address is not said back");
        }
    }
}
