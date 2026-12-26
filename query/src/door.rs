//! What two readers of a deployment show each other before either says
//! anything, and how what they say then is kept from everybody else.
//!
//! Every reader of a deployment was started with one secret
//! ([`crate::shared::Peers`]). No reader ever sends it: what answers at a
//! peer's address, or under the name the peers are looked up by, may be
//! something else, and whatever carries the bytes between two readers may
//! read them. What is sent is made of the secret, one way, and of bytes
//! that were never used before:
//!
//! 1. The reader that asks sends 32 random bytes and the time by its clock,
//!    with a proof over them that it has the secret (`GET /peer`,
//!    [`Door::asks`]). It is answered within [`GOOD_FOR`] of that time,
//!    either way, and once while the reader runs and its clock goes forward:
//!    what it answered it keeps in memory for twice as long by a clock of its
//!    own. Started anew, or with its clock set back by more than half a
//!    minute, it may answer it once more; what it says then opens nothing, since a
//!    request is let in by a proof that only the secret makes (step 3).
//! 2. The reader that is asked says which reader it is and of which build,
//!    with bytes of its own and a proof made over all of it and over the
//!    asker's bytes ([`Door::answers`]). So the proof is of now, and was
//!    made by a reader that has the secret: before the asker has held it to
//!    that ([`Door::shown`]) it has said nothing of any question.
//! 3. The part is asked for in a request that is sealed whole (`POST
//!    /peer`): its words, the versions of its tables, and what the
//!    question's asker may read. The key is made of the secret and of the
//!    bytes of both, so it opens one request, and the reader that opens it
//!    knows by that who sent it and that it was sent now. The token the
//!    question came with is not in it: the reader that was asked has held
//!    the question to it, and says what it allows. Before any of it is read
//!    it shows what it is: it bears a proof over the bytes of both and over
//!    its length ([`Door::gave`]), and lets in one request
//!    ([`Door::lets_in`]).
//! 4. The reply is sealed in pieces, each by its place, with a second key
//!    made of the same: a piece that is changed, left out, sent twice or
//!    sent in another's place is not opened, nor is one of a reply whose
//!    status was changed.
//!
//! The bytes of the reader that is asked say when they were made, and are
//! good for [`GOOD_FOR`] and for one request. So whoever hears what is said
//! and says it again is answered nothing by it that opens anything, and
//! not a byte of a request is taken from them; nor, but as step 1 says, is
//! it told which reader this is. What a reader keeps for
//! that is the bytes of what it let in, for as long as they would be good,
//! and it lets in what was made with the secret: nobody else has it keep
//! anything.
//!
//! What this does not keep: that two readers speak, when, and how much; and
//! that somebody who can answer in a reader's place, or stands between two,
//! can keep them from speaking. The reader that was asked runs the parts
//! itself then. And a secret that can be guessed can be tried against a
//! proof by whoever has heard one: it is to be random
//! ([`crate::shared::SECRET_LEAST`]).

use std::collections::{HashSet, VecDeque};
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aws_lc_rs::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM, NONCE_LEN};
use aws_lc_rs::{hkdf, hmac, rand};
use bytes::Bytes;
use hyper::body::{Body, Frame};
use hyper::StatusCode;
use serde_json::{json, Value};

/// How long the bytes a reader gave with its proof are good for: a request
/// that is sealed with them comes a moment after, on another connection.
/// And how far from the time by this reader's clock one may say that it
/// asks: several times what the clocks of two readers that answer each
/// other's parts may be apart ([`crate::shared::CLOCKS_APART`]).
const GOOD_FOR: Duration = Duration::from_secs(30);

/// What a reader asks with: random bytes, and before them when they were
/// made, in milliseconds since the first of 1970.
const RANDOM: usize = 16;
const ASKS_WITH: usize = MADE + 2 * RANDOM;
/// What the reader that answers does: when they were made, in milliseconds
/// since it started; random bytes; and its own mark on both and on the
/// asker's.
const MADE: usize = 8;
const MARK: usize = 32;
const ANSWERS_WITH: usize = MADE + RANDOM + MARK;

/// The most bytes that are sealed in one piece: whoever opens one holds it
/// whole before it knows that it is what was sent.
const PIECE: usize = 256 << 10;
/// Before a piece: how many bytes it is, sealed.
const PIECE_HEAD: usize = 4;

/// What a reader shows other readers with, and holds them to.
pub(crate) struct Door {
    /// For the proofs of those that ask, and of those that answer: one is
    /// never taken for the other.
    asks: hmac::Key,
    answers: hmac::Key,
    /// And for those of requests that ask for a part.
    sends: hmac::Key,
    /// What the keys of each request and its reply are made of.
    sealed: hkdf::Prk,
    /// This reader's own mark on the bytes it gave: made when it started,
    /// and no other reader's.
    own: hmac::Key,
    began: Instant,
    /// The askings that were answered, and the requests that were let in.
    answered: Mutex<Used>,
    let_in: Mutex<Used>,
}

/// The random bytes of what was used, for as long as it would be good:
/// oldest first, and each to be found.
#[derive(Default)]
struct Used {
    when: VecDeque<(Instant, [u8; RANDOM])>,
    which: HashSet<[u8; RANDOM]>,
}

impl Used {
    /// Whether what has the bytes `which` is used `now` for the first time.
    /// It is good no longer than `good_for` from now.
    fn first(&mut self, which: &[u8], now: Instant, good_for: Duration) -> bool {
        let which: [u8; RANDOM] = which.try_into().expect("so many bytes");
        while let Some((_, old)) = self.when.front().copied().filter(|(when, _)| now.saturating_duration_since(*when) >= good_for) {
            self.when.pop_front();
            self.which.remove(&old);
        }
        let first = self.which.insert(which);
        if first {
            self.when.push_back((now, which));
        }
        first
    }
}

/// The bytes a reader asked with, which its peer's answer is held to.
pub(crate) struct Asks([u8; ASKS_WITH]);

/// The bytes of both readers that a request for a part bears, once they are
/// known to be so ([`Door::gave`]).
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Given {
    asks: [u8; ASKS_WITH],
    with: [u8; ANSWERS_WITH],
}

/// What a reader that answered has shown: that it has the secret, that it
/// answers this asking, and which reader it is.
pub(crate) struct Shown {
    pub(crate) id: String,
    pub(crate) build: String,
    with: [u8; ANSWERS_WITH],
}

/// Why a request was not let in, or not opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shut {
    /// It does not show that its sender has the secret.
    NotShown,
    /// What it bears is good no longer, or was used.
    Over,
}

impl Door {
    pub(crate) fn of(secret: &[u8]) -> anyhow::Result<Door> {
        let none = |_| anyhow::anyhow!("no random bytes were given for what the reader shows its peers");
        let made = hkdf::Salt::new(hkdf::HKDF_SHA256, b"siglake: the readers of one deployment").extract(secret);
        let key = |of: &'static [u8]| hmac::Key::from(made.expand(&[of], hmac::HMAC_SHA256).expect("a key of 32 bytes"));
        let mut own = [0u8; 32];
        rand::fill(&mut own).map_err(none)?;
        let sealed = hkdf::Prk::from(made.expand(&[b"what is sealed"], hkdf::HKDF_SHA256).expect("a key of 32 bytes"));
        Ok(Door { asks: key(b"a reader that asks"), answers: key(b"a reader that answers"), sends: key(b"a reader that sends a request"), sealed, own: hmac::Key::new(hmac::HMAC_SHA256, &own), began: Instant::now(), answered: Mutex::default(), let_in: Mutex::default() })
    }

    /// A reader asks another which it is: the bytes it asks with, and what
    /// its request bears ([`crate::shared::PEER`]).
    pub(crate) fn asks(&self) -> (Asks, String) {
        self.asks_at(SystemTime::now())
    }

    /// The same, of a reader whose clock says `clock`.
    pub(crate) fn asks_at(&self, clock: SystemTime) -> (Asks, String) {
        let mut asks = [0u8; ASKS_WITH];
        asks[..MADE].copy_from_slice(&by(clock).to_le_bytes());
        rand::fill(&mut asks[MADE..]).expect("random bytes, as there were when the reader started");
        let shows = hmac::sign(&self.asks, &asks);
        (Asks(asks), format!("{}.{}", hex(&asks), hex(shows.as_ref())))
    }

    /// The bytes of a request that bears `borne`, where it shows that its
    /// sender has the secret, that it was made about the time that `clock`
    /// says, and where it is the first that bears them.
    pub(crate) fn asked(&self, borne: &[u8], now: Instant, clock: SystemTime) -> Result<Asks, Shut> {
        let [asks, shows] = each(borne).ok_or(Shut::NotShown)?;
        let asks: [u8; ASKS_WITH] = asks.try_into().map_err(|_| Shut::NotShown)?;
        hmac::verify(&self.asks, &asks, &shows).map_err(|_| Shut::NotShown)?;
        let made = u64::from_le_bytes(asks[..MADE].try_into().expect("eight bytes"));
        if made.abs_diff(by(clock)) >= GOOD_FOR.as_millis() as u64 {
            return Err(Shut::Over);
        }
        // Of a reader whose clock is ahead of this one's it is good for so much longer.
        if !self.answered.lock().expect("what was used").first(&asks[MADE..MADE + RANDOM], now, 2 * GOOD_FOR) {
            return Err(Shut::Over);
        }
        Ok(Asks(asks))
    }

    /// What this reader, `id` of the build `build`, says to one that asked
    /// with `asks`.
    pub(crate) fn answers(&self, asks: &Asks, id: &str, build: &str, now: Instant) -> Value {
        let mut with = [0u8; ANSWERS_WITH];
        with[..MADE].copy_from_slice(&(now.saturating_duration_since(self.began).as_millis() as u64).to_le_bytes());
        rand::fill(&mut with[MADE..MADE + RANDOM]).expect("random bytes, as there were when the reader started");
        let mark = self.mark(&with[..MADE + RANDOM], asks);
        with[MADE + RANDOM..].copy_from_slice(mark.as_ref());
        let shows = hmac::sign(&self.answers, &said(asks, &with, id, build));
        json!({"id": id, "build": build, "with": hex(&with), "shows": hex(shows.as_ref())})
    }

    /// This reader's own mark on bytes it gives to one that asked with
    /// `asks`.
    fn mark(&self, given: &[u8], asks: &Asks) -> hmac::Tag {
        hmac::sign(&self.own, &[given, &asks.0].concat())
    }

    /// What `answer` shows to a reader that asked with `asks`. `None`: not
    /// that whoever sent it has the secret and answers this asking.
    pub(crate) fn shown(&self, asks: &Asks, answer: &Value) -> Option<Shown> {
        let of = |key: &str| answer.get(key)?.as_str();
        let (id, build, with, shows) = (of("id")?, of("build")?, unhex(of("with")?.as_bytes())?, unhex(of("shows")?.as_bytes())?);
        let with: [u8; ANSWERS_WITH] = with.try_into().ok()?;
        hmac::verify(&self.answers, &said(asks, &with, id, build), &shows).ok()?;
        Some(Shown { id: id.to_string(), build: build.to_string(), with })
    }

    /// `request`, sealed for the reader that has `shown` itself to one that
    /// asked with `asks`: what bears the bytes of both, what is sent, and
    /// what opens the reply.
    pub(crate) fn seals(&self, asks: &Asks, shown: &Shown, request: &[u8]) -> (String, Vec<u8>, Opens) {
        let (request_by, reply_by) = self.keys(&asks.0, &shown.with);
        let mut sealed = Vec::new();
        let mut seals = Seals { key: request_by, nth: 0 };
        for piece in request.chunks(PIECE) {
            seals.piece(b"", piece, &mut sealed);
        }
        (self.sends(asks, shown, sealed.len() as u64), sealed, Opens { key: reply_by, nth: 0, held: Vec::new() })
    }

    /// What a request of `long` bytes bears: the bytes of both, and a proof
    /// over them and its length that a peer sends it.
    pub(crate) fn sends(&self, asks: &Asks, shown: &Shown, long: u64) -> String {
        let shows = hmac::sign(&self.sends, &[&asks.0[..], &shown.with, &long.to_le_bytes()].concat());
        format!("{}.{}.{}", hex(&asks.0), hex(&shown.with), hex(shows.as_ref()))
    }

    /// The bytes that a request of `long` bytes bears in `borne`, where they
    /// show that a peer sends it: this reader gave them to one that asked,
    /// and gave them lately, and whoever has the secret put them to a request
    /// so long. So nothing of any other request is taken in to be looked at,
    /// nor a mebibyte in the place of a peer's few thousand bytes.
    pub(crate) fn gave(&self, borne: &[u8], long: u64, now: Instant) -> Result<Given, Shut> {
        let [asks, with, shows] = each(borne).ok_or(Shut::NotShown)?;
        let (asks, with): ([u8; ASKS_WITH], [u8; ANSWERS_WITH]) = (asks.try_into().map_err(|_| Shut::NotShown)?, with.try_into().map_err(|_| Shut::NotShown)?);
        // Bytes this reader gave, to this asker: another reader's are none here, nor are those it gave
        // before it was last started.
        hmac::verify(&self.own, &[&with[..MADE + RANDOM], &asks[..]].concat(), &with[MADE + RANDOM..]).map_err(|_| Shut::NotShown)?;
        hmac::verify(&self.sends, &[&asks[..], &with, &long.to_le_bytes()].concat(), &shows).map_err(|_| Shut::NotShown)?;
        let made = self.began + Duration::from_millis(u64::from_le_bytes(with[..MADE].try_into().expect("eight bytes")));
        if now.saturating_duration_since(made) >= GOOD_FOR {
            return Err(Shut::Over);
        }
        Ok(Given { asks, with })
    }

    /// The request that bears `given` is let in, before any of it is read:
    /// it, and no other that bears the same, which whoever heard it may
    /// send.
    pub(crate) fn lets_in(&self, given: &Given, now: Instant) -> Result<(), Shut> {
        match self.let_in.lock().expect("what was used").first(&given.with[MADE..MADE + RANDOM], now, GOOD_FOR) {
            true => Ok(()),
            false => Err(Shut::Over),
        }
    }

    /// The request `sealed` that bore `given`, opened, and what seals its
    /// reply.
    pub(crate) fn opens(&self, given: &Given, sealed: &[u8]) -> Result<(Vec<u8>, Seals), Shut> {
        let (request_by, reply_by) = self.keys(&given.asks, &given.with);
        let mut opens = Opens { key: request_by, nth: 0, held: Vec::new() };
        let mut request = Vec::new();
        opens.take(b"", sealed, &mut request).map_err(|_| Shut::NotShown)?;
        if !opens.held.is_empty() || opens.nth == 0 {
            return Err(Shut::NotShown);
        }
        Ok((request, Seals { key: reply_by, nth: 0 }))
    }

    /// The keys of one request and of its reply.
    fn keys(&self, asks: &[u8; ASKS_WITH], with: &[u8; ANSWERS_WITH]) -> (LessSafeKey, LessSafeKey) {
        let key = |of: &'static [u8]| LessSafeKey::new(UnboundKey::from(self.sealed.expand(&[of, asks, with], &AES_256_GCM).expect("a key of 32 bytes")));
        (key(b"a request"), key(b"a reply"))
    }
}

/// What a reader that answers makes its proof over: each of so many bytes
/// and no other number, or with their number before them.
fn said(asks: &Asks, with: &[u8; ANSWERS_WITH], id: &str, build: &str) -> Vec<u8> {
    let of = |text: &str| [&(text.len() as u64).to_le_bytes(), text.as_bytes()].concat();
    [&asks.0[..], with, &of(id), &of(build)].concat()
}

/// Seals what is said one way, piece by piece.
pub(crate) struct Seals {
    key: LessSafeKey,
    nth: u64,
}

impl Seals {
    /// The next piece, `plain`, sealed with what is `beside` it, at the end
    /// of `sealed`.
    fn piece(&mut self, beside: &[u8], plain: &[u8], sealed: &mut Vec<u8>) {
        sealed.extend_from_slice(&((plain.len() + AES_256_GCM.tag_len()) as u32).to_le_bytes());
        let begins = sealed.len();
        sealed.extend_from_slice(plain);
        let tag = self.key.seal_in_place_separate_tag(place(self.nth), Aad::from(beside), &mut sealed[begins..]).expect("a piece that is not too long");
        self.nth += 1;
        sealed.extend_from_slice(tag.as_ref());
    }

    /// The next of `left`, as much as goes in one piece, taken from it and
    /// sealed with what is `beside` it.
    pub(crate) fn next(&mut self, beside: &[u8], left: &mut Bytes) -> Bytes {
        let plain = left.split_to(left.len().min(PIECE));
        let mut sealed = Vec::with_capacity(PIECE_HEAD + plain.len() + AES_256_GCM.tag_len());
        self.piece(beside, &plain, &mut sealed);
        Bytes::from(sealed)
    }
}

/// Opens it, in whatever stretches it comes.
pub(crate) struct Opens {
    key: LessSafeKey,
    nth: u64,
    /// Of a piece that has not come whole.
    held: Vec<u8>,
}

impl Opens {
    /// The bytes that came next, `sealed`: what they say goes to the end of
    /// `plain`. `Err`: they are not what the other reader sent, or not in
    /// its place, with what is `beside` them.
    pub(crate) fn take(&mut self, beside: &[u8], sealed: &[u8], plain: &mut Vec<u8>) -> Result<(), &'static str> {
        const CHANGED: &str = "it is not sealed as a peer seals what it says: something between the two readers changed it, or another than the peer sent it";
        self.held.extend_from_slice(sealed);
        let mut at = 0;
        while let Some(head) = self.held.get(at..at + PIECE_HEAD) {
            let long = u32::from_le_bytes(head.try_into().expect("four bytes")) as usize;
            if long > PIECE + AES_256_GCM.tag_len() {
                return Err(CHANGED);
            }
            let Some(piece) = self.held.get_mut(at + PIECE_HEAD..at + PIECE_HEAD + long) else { break };
            plain.extend_from_slice(self.key.open_in_place(place(self.nth), Aad::from(beside), piece).map_err(|_| CHANGED)?);
            self.nth += 1;
            at += PIECE_HEAD + long;
        }
        self.held.drain(..at);
        Ok(())
    }

    /// How many pieces were opened.
    pub(crate) fn opened(&self) -> u64 {
        self.nth
    }

    /// Whether what came ends where a piece does.
    pub(crate) fn whole(&self) -> bool {
        self.held.is_empty()
    }
}

/// What a piece's place makes of a key that seals no other piece there.
fn place(nth: u64) -> Nonce {
    let mut place = [0u8; NONCE_LEN];
    place[..8].copy_from_slice(&nth.to_le_bytes());
    Nonce::assume_unique_for_key(place)
}

/// A reply, sealed for the reader that asked as its bytes are taken: each
/// piece with the reply's status, which is not sealed itself.
pub(crate) struct Sealing<B> {
    body: B,
    seals: Seals,
    status: StatusCode,
    /// What is still to be sealed of the bytes that were taken last.
    left: Bytes,
}

impl<B> Sealing<B> {
    pub(crate) fn of(body: B, seals: Seals, status: StatusCode) -> Sealing<B> {
        Sealing { body, seals, status, left: Bytes::new() }
    }
}

impl<B: Body<Data = Bytes> + Unpin> Body for Sealing<B> {
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
        let this = &mut *self;
        while this.left.is_empty() {
            match std::task::ready!(Pin::new(&mut this.body).poll_frame(cx)) {
                Some(Ok(frame)) => this.left = frame.into_data().unwrap_or_default(),
                Some(Err(cut)) => return Poll::Ready(Some(Err(cut))),
                None => return Poll::Ready(None),
            }
        }
        Poll::Ready(Some(Ok(Frame::data(this.seals.next(this.status.as_str().as_bytes(), &mut this.left)))))
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(digits: &[u8]) -> Option<Vec<u8>> {
    let digit = |digit: u8| (digit as char).to_digit(16).map(|digit| digit as u8);
    if digits.len() % 2 != 0 {
        return None;
    }
    digits.chunks(2).map(|two| Some(digit(two[0])? << 4 | digit(two[1])?)).collect()
}

/// So many as a header bears and no other number, with a dot between each
/// and the next.
fn each<const OF: usize>(borne: &[u8]) -> Option<[Vec<u8>; OF]> {
    let of: Vec<&[u8]> = borne.trim_ascii().split(|byte| *byte == b'.').take(OF + 1).collect();
    of.into_iter().map(unhex).collect::<Option<Vec<_>>>()?.try_into().ok()
}

/// The time that `clock` says, in milliseconds since the first of 1970.
fn by(clock: SystemTime) -> u64 {
    clock.duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

#[cfg(test)]
pub(crate) mod tests {
    use std::future::Future;

    use http_body_util::combinators::UnsyncBoxBody;
    use http_body_util::{BodyExt, Full};
    use hyper::header::{HeaderValue, CONTENT_TYPE};
    use hyper::http::request::Builder;
    use hyper::{Method, Request, Response};
    use siglake_client::http::Takes;

    use super::*;
    use crate::shared::{PEER, SEALED, WHO};

    /// A reply, opened as its bytes are taken. One that was not sealed is
    /// as it came.
    struct Opened<B> {
        body: B,
        opens: Option<Opens>,
        status: StatusCode,
    }

    impl<B: Body<Data = Bytes> + Unpin> Body for Opened<B> {
        type Data = Bytes;
        type Error = B::Error;

        fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
            let this = &mut *self;
            loop {
                let next = std::task::ready!(Pin::new(&mut this.body).poll_frame(cx));
                let (Some(opens), Some(Ok(frame))) = (&mut this.opens, &next) else { return Poll::Ready(next) };
                let mut plain = Vec::new();
                opens.take(this.status.as_str().as_bytes(), frame.data_ref().expect("bytes"), &mut plain).expect("what a peer sealed");
                if !plain.is_empty() {
                    return Poll::Ready(Some(Ok(Frame::data(Bytes::from(plain)))));
                }
            }
        }
    }

    /// The request `sealed` that bears `borne`, let in by `door` and opened.
    fn opened_by(door: &Door, borne: &[u8], sealed: &[u8], now: Instant) -> Result<(Vec<u8>, Seals), Shut> {
        let given = door.gave(borne, sealed.len() as u64, now)?;
        door.lets_in(&given, now)?;
        door.opens(&given, sealed)
    }

    /// What a reader, which `sends` takes a request to, replies to `asks`
    /// from one that was started with `secret`: opened, and as what it is
    /// then. A reader that does not say which it is has replied that.
    pub(crate) async fn asked<B, F>(secret: &[u8], sends: impl Fn(Request<Full<Bytes>>) -> F, request: Builder, asks: Bytes) -> Response<UnsyncBoxBody<Bytes, B::Error>>
    where
        B: Body<Data = Bytes> + Unpin + Send + 'static,
        B::Error: std::fmt::Debug,
        F: Future<Output = Response<B>>,
    {
        let door = Door::of(secret).unwrap();
        let (met, borne) = door.asks();
        let reply = sends(Request::get(WHO).header(PEER, borne).body(Full::default()).unwrap()).await;
        if reply.status() != StatusCode::OK {
            return reply.map(BodyExt::boxed_unsync);
        }
        let said = reply.into_body().collect().await.unwrap().to_bytes();
        let shown = door.shown(&met, &serde_json::from_slice(&said).unwrap()).expect("a peer");
        let (borne, sealed, opens) = door.seals(&met, &shown, &asks);
        let (mut head, body) = sends(request.header(PEER, borne).body(Full::new(Bytes::from(sealed))).unwrap()).await.into_parts();
        let sealed = head.headers.get(CONTENT_TYPE).is_some_and(|is| is == SEALED);
        if sealed {
            let is = if head.status == StatusCode::OK { crate::forms::Form::Part.content_type() } else { "application/json" };
            head.headers.insert(CONTENT_TYPE, HeaderValue::from_static(is));
        }
        let status = head.status;
        Response::from_parts(head, Opened { body, opens: sealed.then_some(opens), status }.boxed_unsync())
    }

    /// A reader started with `secret`, of the id `id` and the build `build`,
    /// as far as one that asks it for a part knows: it says which it is, and
    /// a request that is sealed for it is opened and given to `answers`,
    /// whose reply is sealed.
    pub(crate) fn a_peer(secret: &[u8], id: &str, build: &str, answers: Takes) -> Takes {
        let (door, id, build) = (std::sync::Arc::new(Door::of(secret).unwrap()), id.to_string(), build.to_string());
        std::sync::Arc::new(move |request| {
            assert_eq!(request.uri().path(), WHO);
            let (door, answers) = (door.clone(), answers.clone());
            let borne = request.headers().get(PEER).map(|borne| borne.as_bytes().to_vec()).unwrap_or_default();
            let get = request.method() == Method::GET;
            let said = get.then(|| door.asked(&borne, Instant::now(), SystemTime::now()).ok()).flatten().map(|asks| door.answers(&asks, &id, &build, Instant::now()).to_string());
            Box::pin(async move {
                let whole = |status: StatusCode, said: String| Response::builder().status(status).body(Full::new(Bytes::from(said)).map_err(|never| match never {}).boxed_unsync()).unwrap();
                if get {
                    return said.map_or_else(|| whole(StatusCode::FORBIDDEN, String::new()), |said| whole(StatusCode::OK, said));
                }
                let sealed = request.into_body().collect().await.unwrap().to_bytes();
                let Ok((asks, seals)) = opened_by(&door, &borne, &sealed, Instant::now()) else { return whole(StatusCode::FORBIDDEN, String::new()) };
                let (mut head, body) = answers(Request::post(WHO).body(Full::new(Bytes::from(asks))).unwrap()).await.into_parts();
                head.headers.insert(CONTENT_TYPE, HeaderValue::from_static(SEALED));
                let status = head.status;
                Response::from_parts(head, Sealing::of(body, seals, status).boxed_unsync())
            })
        })
    }

    const SECRET: &[u8] = b"what the readers of the tests were all started with";

    /// Two readers of one deployment, and one of another.
    fn readers() -> [Door; 3] {
        [Door::of(SECRET).unwrap(), Door::of(SECRET).unwrap(), Door::of(b"what the readers of another deployment were started with").unwrap()]
    }

    /// One reader asked the other, which answered.
    fn met(asker: &Door, asked: &Door, now: Instant) -> (Asks, Shown) {
        let (asks, borne) = asker.asks();
        let answer = asked.answers(&asked.asked(borne.as_bytes(), now, SystemTime::now()).expect("a peer"), "b", "1.0", now);
        let shown = asker.shown(&asks, &answer).expect("a peer");
        (asks, shown)
    }

    #[test]
    fn two_readers_of_one_deployment_open_what_the_other_sealed() {
        let ([asker, asked, _], now) = (readers(), Instant::now());
        let (asks, shown) = met(&asker, &asked, now);
        assert_eq!((shown.id.as_str(), shown.build.as_str()), ("b", "1.0"));
        // A request of more than a piece, and a reply in pieces, however they come.
        let request: Vec<u8> = (0..PIECE + 1_000).map(|n| (n % 251) as u8).collect();
        let (borne, sealed, mut opens) = asker.seals(&asks, &shown, &request);
        assert_eq!(sealed.len(), request.len() + 2 * (PIECE_HEAD + AES_256_GCM.tag_len()));
        let (opened, mut seals) = opened_by(&asked, borne.as_bytes(), &sealed, now).unwrap();
        assert!(opened == request);
        let said = [Bytes::from_static(b"the columns"), Bytes::from(vec![7u8; 2 * PIECE + 5]), Bytes::from_static(b"the end")];
        let mut reply = Vec::new();
        for said in &said {
            let mut left = said.clone();
            while !left.is_empty() {
                reply.extend_from_slice(&seals.next(b"200", &mut left));
            }
        }
        let mut came = Vec::new();
        for bytes in reply.chunks(1_000) {
            opens.take(b"200", bytes, &mut came).unwrap();
        }
        assert!(opens.whole() && came == said.concat());
        // Nothing of the request is in what was sent, and no secret in what either bore.
        let near = |text: &[u8], part: &[u8]| text.windows(part.len()).any(|bytes| bytes == part);
        assert!(!near(&sealed, &request[..16]) && !near(borne.as_bytes(), &SECRET[..12]) && !near(&reply, b"the columns"));
    }

    #[test]
    fn what_was_made_without_the_secret_shows_nothing() {
        let ([asker, asked, other], now, clock) = (readers(), Instant::now(), SystemTime::now());
        // Another deployment's reader asks: it is not answered. And it answers: it is not believed.
        assert_eq!(asked.asked(other.asks().1.as_bytes(), now, clock).err(), Some(Shut::NotShown));
        let (asks, borne) = asker.asks();
        let theirs = other.answers(&Asks(asks.0), "b", "1.0", now);
        assert!(asker.shown(&asks, &theirs).is_none());
        // What a reader asks with is no answer to itself, and an answer to another asking, or one of which
        // anything was changed, is none to this.
        let answer = asked.answers(&asked.asked(borne.as_bytes(), now, clock).unwrap(), "b", "1.0", now);
        let own = borne.split_once('.').unwrap().1;
        for (key, value) in [("shows", json!(own)), ("id", json!("c")), ("build", json!("1.1")), ("id", json!("b1")), ("with", json!(hex(&[0u8; ANSWERS_WITH]))), ("with", json!("00")), ("shows", json!("")), ("id", json!(4))] {
            let mut changed = answer.clone();
            changed[key] = value;
            assert!(asker.shown(&asks, &changed).is_none(), "{key}");
        }
        assert!(asker.shown(&asker.asks().0, &answer).is_none() && asker.shown(&asks, &answer).is_some());
        for nothing in ["", ".", "00.00", "a.b", "zz.zz", &borne[1..], &borne[..borne.len() - 1], &borne.replace('.', "")] {
            assert_eq!(asked.asked(nothing.as_bytes(), now, clock).err(), Some(Shut::NotShown), "{nothing}");
            assert_eq!(asked.gave(nothing.as_bytes(), 0, now).err(), Some(Shut::NotShown), "{nothing}");
        }
        // Nor is what a reader asks with, or what it was answered, what its request bears.
        let shown = asker.shown(&asks, &answer).unwrap();
        let theirs = format!("{}.{}", hex(&asks.0), hex(&shown.with));
        for heard in [borne.clone(), theirs.clone(), format!("{theirs}.{own}"), format!("{theirs}.{}", answer["shows"].as_str().unwrap()), format!("{theirs}.")] {
            assert_eq!(asked.gave(heard.as_bytes(), 100, now).err(), Some(Shut::NotShown), "{heard}");
        }
        assert!(asked.gave(asker.sends(&asks, &shown, 100).as_bytes(), 100, now).is_ok());
        // Of another length it is none either.
        for long in [0, 99, 101, 1 << 20] {
            assert_eq!(asked.gave(asker.sends(&asks, &shown, 100).as_bytes(), long, now).err(), Some(Shut::NotShown), "{long}");
        }
    }

    #[test]
    fn whoever_hears_a_reader_ask_is_answered_nothing_by_asking_so_again() {
        let ([asker, asked, _], now, clock) = (readers(), Instant::now(), SystemTime::now());
        let of = |borne: &str, now, clock| asked.asked(borne.as_bytes(), now, clock).map(|_| ());
        // Once, and never again: not while it would be good, and not when it is forgotten.
        let borne = asker.asks_at(clock).1;
        assert_eq!(of(&borne, now, clock), Ok(()));
        let second = Duration::from_secs(1);
        for later in [Duration::ZERO, second, GOOD_FOR - second, GOOD_FOR, 2 * GOOD_FOR, 100 * GOOD_FOR] {
            assert_eq!(of(&borne, now + later, clock + later), Err(Shut::Over), "{later:?}");
        }
        // One that was heard and never came is good for no longer than its time.
        let borne = asker.asks_at(clock).1;
        assert_eq!(of(&borne, now + GOOD_FOR, clock + GOOD_FOR), Err(Shut::Over));
        // The clocks of two readers may be apart, either way: what one ahead asks with is remembered for as
        // long as it is good.
        let apart = GOOD_FOR - second;
        assert_eq!(of(&asker.asks_at(clock - apart).1, now, clock), Ok(()));
        let ahead = asker.asks_at(clock + apart).1;
        assert_eq!(of(&ahead, now, clock), Ok(()));
        // And others ask meanwhile.
        for later in [apart, 2 * apart] {
            assert_eq!(of(&asker.asks_at(clock + later).1, now + later, clock + later), Ok(()));
            assert_eq!(of(&ahead, now + later, clock + later), Err(Shut::Over), "{later:?}");
        }
        assert_eq!(of(&asker.asks_at(clock + GOOD_FOR).1, now, clock), Err(Shut::Over));
        // What was used is forgotten, and what nobody could have used was never kept.
        let long_after = 10 * GOOD_FOR;
        assert_eq!(of(&asker.asks_at(clock + long_after).1, now + long_after, clock + long_after), Ok(()));
        assert_eq!(asked.answered.lock().unwrap().which.len(), 1);
    }

    #[test]
    fn a_request_is_let_in_once_and_for_a_while_and_by_the_reader_it_was_sealed_for() {
        let ([asker, asked, other], now) = (readers(), Instant::now());
        let sealed = |now: Instant| {
            let (asks, shown) = met(&asker, &asked, now);
            asker.seals(&asks, &shown, b"a part of a question")
        };
        let (borne, request, _) = sealed(now);
        let (borne, long) = (borne.as_bytes(), request.len() as u64);
        // The asker itself, a third reader of the deployment and one of another have not given those bytes.
        for door in [&asker, &Door::of(SECRET).unwrap(), &other] {
            assert_eq!(door.gave(borne, long, now), Err(Shut::NotShown));
        }
        // With any character of them changed they are nobody's.
        for at in 0..borne.len() {
            let mut changed = borne.to_vec();
            changed[at] = if changed[at] == b'0' { b'1' } else { b'0' };
            assert_eq!(asked.gave(&changed, long, now), Err(Shut::NotShown), "character {at}");
        }
        // Of any byte of the request that is changed, and of one that is cut short or goes on, nothing is opened.
        let given = asked.gave(borne, long, now).unwrap();
        for at in 0..request.len() {
            let mut changed = request.clone();
            changed[at] ^= 1;
            assert_eq!(asked.opens(&given, &changed).err(), Some(Shut::NotShown), "byte {at}");
        }
        for changed in [&request[..request.len() - 1], &[&request[..], b"x"].concat(), &[&request[..], &request[..]].concat(), b""] {
            assert_eq!(asked.opens(&given, changed).err(), Some(Shut::NotShown));
        }
        // None of that was a use of it: it is let in, and then no other that bears the same is.
        assert_eq!(asked.lets_in(&given, now), Ok(()));
        assert_eq!(asked.opens(&given, &request).unwrap().0, b"a part of a question");
        for later in [Duration::ZERO, GOOD_FOR / 2] {
            assert_eq!(asked.lets_in(&asked.gave(borne, long, now + later).unwrap(), now + later), Err(Shut::Over));
        }
        // One that comes late is not let in, and by then nothing is remembered of the first.
        let later = now + GOOD_FOR;
        assert_eq!(asked.gave(borne, long, later), Err(Shut::Over));
        let (borne, request, _) = sealed(later);
        assert!(opened_by(&asked, borne.as_bytes(), &request, later).is_ok());
        assert_eq!(asked.let_in.lock().unwrap().which.len(), 1);
        assert_eq!(opened_by(&asked, borne.as_bytes(), &request, later).err(), Some(Shut::Over));
    }

    #[test]
    fn a_reply_is_opened_as_it_was_sealed_or_not_at_all() {
        let ([asker, asked, _], now) = (readers(), Instant::now());
        // The pieces of a reply, and what opens it: each time anew.
        let replied = || {
            let (asks, shown) = met(&asker, &asked, now);
            let (borne, sealed, opens) = asker.seals(&asks, &shown, b"a part");
            let mut seals = opened_by(&asked, borne.as_bytes(), &sealed, now).unwrap().1;
            let pieces: Vec<Bytes> = ["one", "two", "three"].map(|said| seals.next(b"200", &mut Bytes::from_static(said.as_bytes()))).into();
            (pieces, opens)
        };
        let opened = |mut opens: Opens, beside: &[u8], pieces: &[&Bytes]| {
            let mut plain = Vec::new();
            pieces.iter().try_for_each(|piece| opens.take(beside, piece, &mut plain)).map(|()| (String::from_utf8(plain).unwrap(), opens.whole()))
        };
        let (pieces, opens) = replied();
        assert_eq!(opened(opens, b"200", &[&pieces[0], &pieces[1], &pieces[2]]), Ok(("onetwothree".to_string(), true)));
        // In another order, one twice, one left out, with another status beside them, of another reply, and changed.
        for changed in [vec![1, 0, 2], vec![0, 0], vec![0, 2]] {
            let (pieces, opens) = replied();
            assert!(opened(opens, b"200", &changed.iter().map(|nth| &pieces[*nth]).collect::<Vec<_>>()).is_err(), "{changed:?}");
        }
        let (pieces, opens) = replied();
        assert!(opened(opens, b"503", &[&pieces[0]]).is_err());
        assert!(opened(replied().1, b"200", &[&pieces[0]]).is_err());
        for at in 0..pieces[0].len() {
            let (pieces, opens) = replied();
            let mut changed = pieces[0].to_vec();
            changed[at] ^= 1;
            // A piece that says it is longer is waited for, and is not whole when the reply ends.
            assert!(opened(opens, b"200", &[&Bytes::from(changed)]).map_or(true, |(plain, whole)| plain.is_empty() && !whole), "byte {at}");
        }
        // Cut short within a piece: what came is not whole.
        let (pieces, opens) = replied();
        assert_eq!(opened(opens, b"200", &[&pieces[0], &pieces[1].slice(..5)]), Ok(("one".to_string(), false)));
    }
}
