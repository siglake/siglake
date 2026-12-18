//! `https`: whose certificate a reader's is checked against, and that a
//! reader whose certificate does not hold is told nothing.

mod common;

use std::io::{Read, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair, KeyUsagePurpose};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

const WAIT: Duration = Duration::from_secs(20);
const TOKEN: &str = "sk-test-0123456789abcdef";

/// One who signs certificates, made for this run of the tests.
struct Authority {
    certificate: rcgen::Certificate,
    key: KeyPair,
}

impl Authority {
    fn new(name: &str) -> Authority {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.distinguished_name.push(DnType::CommonName, name);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign, KeyUsagePurpose::DigitalSignature];
        Authority { certificate: params.self_signed(&key).unwrap(), key }
    }

    /// Its certificate as a PEM file, for `--ca-file`.
    fn pem_at(&self, path: &std::path::Path) -> String {
        std::fs::write(path, self.certificate.pem()).unwrap();
        path.to_str().unwrap().to_string()
    }

    /// A reader's certificate for `names`, signed by this one; `over` is one whose days ended in 2021.
    fn signs(&self, names: &[&str], over: bool) -> (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(names.iter().map(|name| name.to_string()).collect::<Vec<_>>()).unwrap();
        params.distinguished_name.push(DnType::CommonName, names[0]);
        if over {
            params.not_before = rcgen::date_time_ymd(2020, 1, 1);
            params.not_after = rcgen::date_time_ymd(2021, 1, 1);
        }
        let certificate = params.signed_by(&key, &self.certificate, &self.key).unwrap();
        (vec![certificate.der().clone()], PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())))
    }
}

/// A reader behind TLS: it answers every question with one row, and keeps what it was sent.
struct Behind {
    port: u16,
    seen: Arc<Mutex<Vec<String>>>,
    came: Arc<AtomicUsize>,
}

impl Behind {
    fn start((chain, key): (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)) -> Behind {
        // The provider the client itself uses (`src/http.rs` says why).
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ServerConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap().with_no_client_auth().with_single_cert(chain, key).unwrap();
        let config = Arc::new(config);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (seen, came) = (Arc::new(Mutex::new(Vec::new())), Arc::new(AtomicUsize::new(0)));
        let (theirs, counted) = (seen.clone(), came.clone());
        std::thread::spawn(move || {
            for tcp in listener.incoming() {
                let Ok(tcp) = tcp else { continue };
                counted.fetch_add(1, Ordering::SeqCst);
                let _ = tcp.set_read_timeout(Some(Duration::from_secs(5)));
                let mut stream = rustls::StreamOwned::new(rustls::ServerConnection::new(config.clone()).unwrap(), tcp);
                let mut request = Vec::new();
                let mut some = [0u8; 4096];
                while !whole_request(&request) {
                    match stream.read(&mut some) {
                        Ok(0) | Err(_) => break,
                        Ok(read) => request.extend_from_slice(&some[..read]),
                    }
                }
                if request.is_empty() {
                    // The asker left at the certificate: it sent nothing.
                    continue;
                }
                theirs.lock().unwrap().push(String::from_utf8_lossy(&request).into_owned());
                let _ = stream.write_all(&whole("200 OK", "text/csv", "connection: close\r\n", "n\n1\n"));
                stream.conn.send_close_notify();
                let _ = stream.flush();
            }
        });
        Behind { port, seen, came }
    }

    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }

    /// Ask it one question as the program does, with a token, at `host`.
    fn asked(&self, host: &str, more: &[&str], roots: Option<&str>) -> Ran {
        let endpoint = format!("https://{host}:{}", self.port);
        let mut command = siglake(&[&["sql", "select 1", "--format", "csv", "--endpoint", &endpoint, "--errors", "json"], more].concat());
        command.env("SIGLAKE_TOKEN", TOKEN);
        // What the system trusts, for this command: nothing, unless a test says what.
        command.env("SSL_CERT_FILE", roots.unwrap_or("/dev/null")).env_remove("SSL_CERT_DIR");
        ran(command, WAIT)
    }
}

fn whole_request(request: &[u8]) -> bool {
    let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") else { return false };
    let head = String::from_utf8_lossy(&request[..end]).to_lowercase();
    let length = head.lines().find_map(|line| line.strip_prefix("content-length:")).and_then(|length| length.trim().parse::<usize>().ok()).unwrap_or(0);
    request.len() >= end + 4 + length
}

/// The command did not reach a reader it trusts, and said nothing of the token.
fn refused_at_the_certificate(ran: &Ran, why: &str) {
    assert_eq!(ran.code, Some(12), "{why}: {ran:?}");
    let failure = ran.failure();
    assert_eq!(failure["kind"], "connect", "{why}: {failure}");
    assert!(failure["error"].as_str().unwrap().contains("TLS"), "{why}: {failure}");
    assert!(!ran.err.contains(TOKEN) && ran.out.is_empty(), "{why}: {ran:?}");
}

#[test]
fn a_reader_is_asked_only_when_its_certificate_holds() {
    let dir = scratch_dir("tls");
    let authority = Authority::new("the test's own authority");
    let ca = authority.pem_at(&dir.join("ca.pem"));

    // One that holds: for this name and this address, signed by one who is trusted.
    let good = Behind::start(authority.signs(&["localhost", "127.0.0.1"], false));
    for host in ["localhost", "127.0.0.1"] {
        let ran = good.asked(host, &["--ca-file", &ca], None);
        assert_eq!((ran.code, ran.out().as_str()), (Some(0), "n\n1\n"), "{host}: {ran:?}");
    }
    assert_eq!(good.seen().len(), 2);
    assert!(good.seen().iter().all(|request| request.to_lowercase().contains(&format!("authorization: bearer {}", TOKEN.to_lowercase()))), "the token goes to a reader that is trusted");

    // A certificate for another name, though the one who signed it is trusted.
    let other_name = Behind::start(authority.signs(&["reader.example.com"], false));
    refused_at_the_certificate(&other_name.asked("localhost", &["--ca-file", &ca], None), "a certificate for another name");
    refused_at_the_certificate(&other_name.asked("127.0.0.1", &["--ca-file", &ca], None), "a certificate for a name, asked at an address");
    // One whose days are over.
    let over = Behind::start(authority.signs(&["localhost"], true));
    refused_at_the_certificate(&over.asked("localhost", &["--ca-file", &ca], None), "a certificate whose days are over");
    // One signed by nobody who is trusted: by another authority, and by itself.
    let stranger = Authority::new("another authority");
    let unknown = Behind::start(stranger.signs(&["localhost"], false));
    refused_at_the_certificate(&unknown.asked("localhost", &["--ca-file", &ca], None), "a certificate signed by another");
    for behind in [&other_name, &over, &unknown] {
        assert!(behind.came.load(Ordering::SeqCst) >= 1, "it was reached");
        assert_eq!(behind.seen().len(), 0, "and was sent nothing: no question and no token");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ca_file_is_trusted_in_place_of_the_systems_certificates_and_not_beside_them() {
    let dir = scratch_dir("tls-roots");
    let (systems, named) = (Authority::new("what the system trusts"), Authority::new("what --ca-file names"));
    let (systems_pem, named_pem) = (systems.pem_at(&dir.join("system.pem")), named.pem_at(&dir.join("named.pem")));
    let by_system = Behind::start(systems.signs(&["localhost"], false));
    let by_named = Behind::start(named.signs(&["localhost"], false));

    // Without --ca-file the system's are what is trusted (here SSL_CERT_FILE says which they are).
    let ran = by_system.asked("localhost", &[], Some(&systems_pem));
    assert_eq!(ran.code, Some(0), "{ran:?}");
    refused_at_the_certificate(&by_named.asked("localhost", &[], Some(&systems_pem)), "one the system does not trust");

    // With it, the file's are, and the system's are not any more.
    let ran = by_named.asked("localhost", &["--ca-file", &named_pem], Some(&systems_pem));
    assert_eq!(ran.code, Some(0), "{ran:?}");
    refused_at_the_certificate(&by_system.asked("localhost", &["--ca-file", &named_pem], Some(&systems_pem)), "one the system trusts and the file does not");
    assert_eq!((by_system.seen().len(), by_named.seen().len()), (1, 1));

    // The same from the environment and from a profile.
    let mut command = siglake(&["sql", "select 1", "--format", "csv", "--endpoint", &format!("https://localhost:{}", by_named.port)]);
    command.env("SIGLAKE_CA_FILE", &named_pem).env("SSL_CERT_FILE", &systems_pem);
    assert_eq!(ran_ok(command), "n\n1\n");

    // A file that holds no certificate is refused before anything is asked.
    let empty = dir.join("empty.pem");
    std::fs::write(&empty, "not a certificate\n").unwrap();
    let ran = by_named.asked("localhost", &["--ca-file", empty.to_str().unwrap()], None);
    assert_eq!((ran.code, ran.failure()["kind"].as_str()), (Some(14), Some("config")), "{ran:?}");
    assert_eq!(by_named.seen().len(), 2);
    std::fs::remove_dir_all(dir).unwrap();
}

fn ran_ok(command: std::process::Command) -> String {
    let ran = ran(command, WAIT);
    assert_eq!(ran.code, Some(0), "{ran:?}");
    ran.out()
}
