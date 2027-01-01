//! The requests a server has taken, remembered for a while, so that one
//! sent again is not taken twice.
//!
//! OTLP gives a request no name. A sender that had no answer sends the
//! request again, and a server that had taken it the first time has its
//! rows twice. What a sender sends again is the same bytes, so a request is
//! known here by a hash of them ([`key`]): of its protobuf once it is
//! decompressed, with the table it is for and, if the sender gave one, its
//! `Idempotency-Key` header, by which a sender that means to send the same
//! bytes twice says so.
//!
//! A request is remembered from the moment it is taken ([`Seen::claim`]). One
//! with the same key that arrives later is not taken: it is answered as taken
//! once the first is as durable as an answer promises ([`Seen::durable`]),
//! which it may not yet be when the second arrives.
//!
//! Remembered for how long: time is cut into windows of
//! `--remember-requests` seconds, and what was taken in this window and in
//! the one before it is remembered. So a request is known for at least one
//! window after it was taken and at most two. No more than
//! `--remember-requests-most` are remembered of one window: past that the
//! oldest make room for the newest sooner than their time, and the server
//! counts them. What was taken latest is what is sent again soonest.
//!
//! Through a restart: the log keeps each request's key beside it
//! ([`crate::wal`]), so what the log holds when a server starts is
//! remembered as it is read back. The keys of requests whose rows are
//! committed, and whose log is let go, are written to a file beside the log
//! first ([`keep`]) and read back when the table is opened ([`Seen::load`]):
//! one file a window for each table, added to and synced at each commit,
//! sixteen bytes a request, and deleted two windows on. A file's name says
//! when its window began and how long it was, so that a server started with
//! another window still knows how late the file may have been added to.
//!
//! Each server remembers what it took itself. A request sent again to
//! another server is not known there.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Mutex, MutexGuard, OnceLock};

use anyhow::{Context, Result};
use tokio::sync::watch;

/// What a request is known by.
pub type Key = [u8; 16];

/// The window of the server of this process, in seconds, for the files of
/// keys beside the logs: those of more than two windows ago are deleted
/// where new ones are written ([`keep`]). 0 while nothing is remembered.
pub static WINDOW_SECS: AtomicU64 = AtomicU64::new(0);

/// The window that the files of a server which remembers nothing are named
/// by. Such a server has keys to keep where the log it starts on was
/// written by one that remembered: they are kept for the next that does.
const UNSAID_WINDOW_SECS: u64 = 600;

/// The directory beside a table's log where the keys of its committed
/// requests are kept.
const KEPT_IN: &str = "seen";

/// A request that is being taken and is not yet in a segment of the log:
/// what it is remembered with until it is.
pub const BEING_TAKEN: u64 = u64::MAX;

const STRIPES: usize = 64;

/// The key of a request for the table whose seed is `seed`: `payload` is its
/// protobuf, and `said` what its sender gave it for a key of its own.
pub fn key(seed: u64, payload: &[u8], said: Option<&[u8]>) -> Key {
    let mut key = twox_hash::XxHash3_128::oneshot_with_seed(seed, payload);
    if let Some(said) = said {
        key ^= twox_hash::XxHash3_128::oneshot_with_seed(!seed, said).rotate_left(64);
    }
    key.to_le_bytes()
}

/// A table's seed, from a name nothing else has: that of its log, which no
/// sender knows, or without a log its own.
pub fn seed(name: &str) -> u64 {
    twox_hash::XxHash3_128::oneshot(name.as_bytes()) as u64
}

/// What a request in a segment of the log is remembered with until its
/// sync: the ingest thread whose log it is in, and its number there. 0 for
/// one that waits for no sync.
pub fn pending(shard: usize, seq: Option<u64>) -> u64 {
    seq.map_or(0, |seq| ((shard as u64 + 1) << 48) | (seq & ((1 << 48) - 1)))
}

/// A key's own first bytes: it is a hash already.
#[derive(Default)]
struct OwnBytes(u64);

impl Hasher for OwnBytes {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        // The key itself, and not the length written before it.
        if let Some(first) = bytes.first_chunk::<8>().filter(|_| bytes.len() == 16) {
            self.0 = u64::from_le_bytes(*first);
        }
    }
}

type Keys = HashMap<Key, u64, BuildHasherDefault<OwnBytes>>;

/// One of the parts the keys are divided among, so that two ingest threads
/// seldom wait for each other.
#[derive(Default)]
struct Stripe {
    /// The window `now` is of.
    window: u64,
    now: Keys,
    before: Keys,
    /// The window in which `before` last made room for `now`
    /// ([`Seen::room`]): it holds requests of that window since.
    made_room: Option<u64>,
}

/// What a server remembers of the requests it took.
pub struct Seen {
    window_secs: u64,
    /// As many as one stripe remembers in each of its two halves.
    most: usize,
    stripes: Vec<Mutex<Stripe>>,
    /// For each ingest thread, what its log has synced, where an answer
    /// waits for that.
    logs: OnceLock<Vec<Option<watch::Receiver<u64>>>>,
    held: AtomicU64,
    /// Those forgotten sooner than their time, for room.
    early: AtomicU64,
}

/// Why a request that was taken before cannot be answered as taken yet.
#[derive(Debug, PartialEq, Eq)]
pub enum NotYet {
    /// The first is still on its way into the log.
    BeingTaken,
    /// The log's writer has stopped.
    Stopped,
}

/// A request's place among those remembered, while it is being taken. Let
/// go without [`Claim::taken`], the request is forgotten: it was not taken.
pub struct Claim<'a> {
    seen: &'a Seen,
    key: Key,
    /// The window it was claimed in.
    window: u64,
    /// Until it is taken: let go before, it is forgotten.
    held: bool,
}

impl Claim<'_> {
    /// The request is taken: `with` is what one that finds it waits for
    /// ([`pending`]).
    pub fn taken(mut self, with: u64) {
        if std::mem::take(&mut self.held) {
            let mut stripe = self.seen.stripe(&self.key, self.window);
            let stripe = &mut *stripe;
            // Unless it was forgotten since it was claimed, which takes two windows.
            if let Some(value) = stripe.now.get_mut(&self.key).or_else(|| stripe.before.get_mut(&self.key)) {
                *value = with;
            }
        }
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if self.held {
            let mut stripe = self.seen.stripe(&self.key, self.window);
            let stripe = &mut *stripe;
            if stripe.now.remove(&self.key).or_else(|| stripe.before.remove(&self.key)).is_some() {
                self.seen.held.fetch_sub(1, Relaxed);
            }
        }
    }
}

impl Seen {
    /// Remembering what is taken for `window_secs` at the least, and of one
    /// window no more than `most` requests.
    pub fn new(window_secs: u64, most: usize) -> Seen {
        Seen {
            window_secs: window_secs.max(1),
            most: most.div_ceil(STRIPES).max(1),
            stripes: (0..STRIPES).map(|_| Mutex::default()).collect(),
            logs: OnceLock::new(),
            held: AtomicU64::new(0),
            early: AtomicU64::new(0),
        }
    }

    /// What each ingest thread's log has synced, for answers that wait for
    /// a sync: none for a thread whose answers wait for none.
    pub fn logs(&self, logs: Vec<Option<watch::Receiver<u64>>>) {
        let _ = self.logs.set(logs);
    }

    /// The window that now is in.
    fn window(&self) -> u64 {
        crate::metrics::unix_ms() / 1000 / self.window_secs
    }

    /// The stripe of `key`, as it is in the window `window`: what was
    /// remembered of the window before the one before is let go.
    fn stripe(&self, key: &Key, window: u64) -> MutexGuard<'_, Stripe> {
        let mut held = self.stripes[key[15] as usize % STRIPES].lock().expect("the requests remembered");
        let stripe = &mut *held;
        if window > stripe.window {
            let (now, next) = (std::mem::take(&mut stripe.now), window == stripe.window + 1);
            // Where room was made in the window that ends, the older half
            // holds requests of that window, which go a window too soon.
            if next && stripe.made_room == Some(stripe.window) {
                self.early.fetch_add(stripe.before.len() as u64, Relaxed);
            }
            let gone = match next {
                true => std::mem::replace(&mut stripe.before, now).len(),
                false => std::mem::take(&mut stripe.before).len() + now.len(),
            };
            self.held.fetch_sub(gone as u64, Relaxed);
            stripe.window = window;
        }
        held
    }

    /// Room for one more in the newer half of a stripe. When that holds
    /// as many as it may, the older half is let go sooner than its time and
    /// the newer takes its place: the latest stay known, and what went
    /// early is counted.
    fn room(&self, stripe: &mut Stripe) {
        if stripe.now.len() >= self.most {
            let now = std::mem::take(&mut stripe.now);
            let gone = std::mem::replace(&mut stripe.before, now).len() as u64;
            self.held.fetch_sub(gone, Relaxed);
            self.early.fetch_add(gone, Relaxed);
            stripe.made_room = Some(stripe.window);
        }
    }

    /// What the request with this key was remembered with, if it was taken
    /// before.
    pub fn before(&self, key: &Key) -> Option<u64> {
        let stripe = self.stripe(key, self.window());
        stripe.now.get(key).or_else(|| stripe.before.get(key)).copied()
    }

    /// A place for the request with this key among those remembered, or
    /// what it was remembered with if it was taken before.
    pub fn claim(&self, key: Key) -> Result<Claim<'_>, u64> {
        self.claim_in(key, self.window())
    }

    fn claim_in(&self, key: Key, window: u64) -> Result<Claim<'_>, u64> {
        let mut stripe = self.stripe(&key, window);
        let stripe = &mut *stripe;
        if let Some(&with) = stripe.now.get(&key).or_else(|| stripe.before.get(&key)) {
            return Err(with);
        }
        self.room(stripe);
        stripe.now.insert(key, BEING_TAKEN);
        self.held.fetch_add(1, Relaxed);
        Ok(Claim { seen: self, key, window, held: true })
    }

    /// Remember a request that was taken and committed in the window
    /// `window`, or earlier: one read back from the keys kept beside the
    /// log, where there is room for it. They are read latest first.
    fn remember(&self, key: Key, window: u64, now: u64) {
        let mut stripe = self.stripe(&key, now);
        let stripe = &mut *stripe;
        if stripe.now.contains_key(&key) || stripe.before.contains_key(&key) {
            return;
        }
        let into = if window >= now { &mut stripe.now } else { &mut stripe.before };
        if window + 1 >= now && into.len() < self.most {
            into.insert(key, 0);
            self.held.fetch_add(1, Relaxed);
        }
    }

    /// Remember the requests a segment read back from the log holds: the
    /// latest the server took before it stopped.
    pub fn read_back(&self, keys: &[Key]) {
        self.read_back_in(keys, self.window());
    }

    fn read_back_in(&self, keys: &[Key], window: u64) {
        for key in keys {
            let mut stripe = self.stripe(key, window);
            let stripe = &mut *stripe;
            if !stripe.now.contains_key(key) && !stripe.before.contains_key(key) {
                self.room(stripe);
                stripe.now.insert(*key, 0);
                self.held.fetch_add(1, Relaxed);
            }
        }
    }

    /// Resolve once the request remembered with `with` is as durable as an
    /// answer promises: at once for one that waited for no sync or whose
    /// sync is made.
    pub async fn durable(&self, with: u64) -> Result<(), NotYet> {
        match with {
            0 => Ok(()),
            BEING_TAKEN => Err(NotYet::BeingTaken),
            _ => {
                let (shard, seq) = ((with >> 48) as usize - 1, with & ((1 << 48) - 1));
                let Some(Some(synced)) = self.logs.get().and_then(|logs| logs.get(shard)) else { return Ok(()) };
                if *synced.borrow() >= seq {
                    return Ok(());
                }
                synced.clone().wait_for(|&synced| synced >= seq).await.map(|_| ()).map_err(|_| NotYet::Stopped)
            }
        }
    }

    /// Remember what the table whose log is in `wal_dir` had committed
    /// before this start, from the keys kept beside its log, and delete what
    /// is kept of more than two windows ago. Says how many it read.
    pub fn load(&self, wal_dir: &Path) -> usize {
        self.load_at(wal_dir, crate::metrics::unix_ms())
    }

    fn load_at(&self, wal_dir: &Path, now_ms: u64) -> usize {
        let now = now_ms / 1000 / self.window_secs;
        let mut read = 0;
        // The latest first: where there is not room for all, they stay.
        for (last_ms, path) in kept(&wal_dir.join(KEPT_IN)).into_iter().rev() {
            // The window of the last moment it may have been added to.
            let window = last_ms.min(now_ms) / 1000 / self.window_secs;
            if window + 1 < now {
                std::fs::remove_file(&path).ok();
                continue;
            }
            let Ok(bytes) = std::fs::read(&path) else { continue };
            // Whole keys: a file is synced before the log behind it is
            // let go, and one cut short still has that log.
            for key in bytes[..bytes.len() - bytes.len() % 16].rchunks_exact(16) {
                self.remember(key.try_into().expect("sixteen bytes"), window, now);
                read += 1;
            }
        }
        read
    }

    /// The lines of `/metrics` that say how many requests are remembered,
    /// and how many were forgotten sooner than their time because as many
    /// were remembered as may be.
    pub fn text(&self, text: &mut String) {
        text.push_str(&format!("siglake_requests_remembered {}\n", self.held.load(Relaxed)));
        text.push_str(&format!("siglake_requests_forgotten_early {}\n", self.early.load(Relaxed)));
    }

    /// How many requests are remembered.
    pub fn held(&self) -> u64 {
        self.held.load(Relaxed)
    }
}

/// Forget what is kept beside the log in `wal_dir`: which of those requests'
/// rows the table still has is not known, and one that is sent again is to be
/// taken. Says how many files of keys there were.
pub fn forget(wal_dir: &Path) -> Result<usize> {
    let kept = kept(&wal_dir.join(KEPT_IN));
    for (_, path) in &kept {
        std::fs::remove_file(path).with_context(|| format!("delete {}", path.display()))?;
    }
    Ok(kept.len())
}

/// The files of keys in `dir`, each with the last moment it may have been
/// added to, in unix milliseconds: the end of its window, whose beginning
/// and length are its name.
fn kept(dir: &Path) -> Vec<(u64, PathBuf)> {
    let Ok(entries) = std::fs::read_dir(dir) else { return Vec::new() };
    let mut files: Vec<(u64, PathBuf)> = entries
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            let (began_ms, window_secs) = path.extension().is_some_and(|e| e == "keys").then(|| path.file_stem()?.to_str()?.split_once('-')).flatten()?;
            let (began_ms, window_secs): (u64, u64) = (began_ms.parse().ok()?, window_secs.parse().ok()?);
            Some((began_ms.checked_add(window_secs.checked_mul(1000)?)?.checked_sub(1)?, path))
        })
        .collect();
    files.sort();
    files
}

/// The name of the file of keys of the window of `window_secs` that began
/// at `began_ms`.
fn kept_name(began_ms: u64, window_secs: u64) -> String {
    format!("{began_ms:013}-{window_secs}.keys")
}

/// Keep the keys of the requests in the log segments `logged`, whose rows
/// a commit has just put in their table, in a file beside the table's log:
/// the file of this window, which the commits of a window add to. It is
/// synced when this returns: the segments can be let go.
pub fn keep(logged: &[PathBuf], keys: &[Key]) -> Result<()> {
    // A segment is in its ingest thread's directory of the table's log.
    let Some(wal_dir) = logged.first().and_then(|segment| segment.parent()?.parent()) else { return Ok(()) };
    keep_at(wal_dir, keys, crate::metrics::unix_ms(), WINDOW_SECS.load(Relaxed))
}

fn keep_at(wal_dir: &Path, keys: &[Key], now_ms: u64, window_secs: u64) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let dir = wal_dir.join(KEPT_IN);
    let of = if window_secs == 0 { UNSAID_WINDOW_SECS } else { window_secs };
    let path = dir.join(kept_name(now_ms / 1000 / of * of * 1000, of));
    let made = !path.exists();
    if made {
        std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    }
    let mut file = std::fs::OpenOptions::new().create(true).append(true).open(&path).with_context(|| format!("create {}", path.display()))?;
    let write = |file: &mut std::fs::File| -> std::io::Result<()> {
        // After whole keys: a write that a stop cut short left a part of
        // one, which the keys after it would be read askew of.
        let has = file.metadata()?.len();
        if has % 16 != 0 {
            file.set_len(has - has % 16)?;
        }
        file.write_all(keys.as_flattened())?;
        file.sync_all()
    };
    write(&mut file).with_context(|| format!("write {}", path.display()))?;
    if made {
        std::fs::File::open(&dir).and_then(|dir| dir.sync_all()).with_context(|| format!("sync {}", dir.display()))?;
        // With a window's first commit: what this server would not read
        // back any more. One that remembers nothing leaves them to the
        // next that does ([`Seen::load`]).
        for (last_ms, old) in kept(&dir) {
            if window_secs > 0 && last_ms / 1000 / window_secs + 1 < now_ms / 1000 / window_secs {
                std::fs::remove_file(old).ok();
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(what: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("siglake-seen-test-{what}-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_request_is_known_by_its_bytes_its_table_and_what_its_sender_calls_it() {
        let one = key(7, b"the same bytes", None);
        assert_eq!(one, key(7, b"the same bytes", None));
        assert_ne!(one, key(7, b"other bytes", None));
        // The same bytes for another table are another request.
        assert_ne!(one, key(8, b"the same bytes", None));
        // And so are the same bytes under another name of the sender's.
        let named = key(7, b"the same bytes", Some(b"a"));
        assert_ne!(one, named);
        assert_eq!(named, key(7, b"the same bytes", Some(b"a")));
        assert_ne!(named, key(7, b"the same bytes", Some(b"b")));
        // A name that is the bytes does not undo them.
        assert_ne!(key(7, b"x", Some(b"x")), [0; 16]);
        assert_ne!(seed("one log"), seed("another"));
    }

    #[test]
    fn one_taken_is_known_for_a_window_at_the_least_and_two_at_the_most() {
        let seen = Seen::new(600, 1 << 20);
        let key = key(1, b"a request", None);
        seen.claim_in(key, 100).expect("not taken before").taken(0);
        assert_eq!(seen.held(), 1);
        // In its own window and all through the next.
        assert_eq!(seen.claim_in(key, 100).err(), Some(0));
        assert_eq!(seen.claim_in(key, 101).err(), Some(0));
        assert_eq!(seen.held(), 1);
        // In the one after that it is forgotten, and taken again.
        seen.claim_in(key, 102).expect("forgotten").taken(0);
        assert_eq!(seen.held(), 1);
        // One that nothing has looked at for several windows is forgotten the same.
        assert!(seen.claim_in(key, 110).is_ok());
    }

    #[test]
    fn one_that_was_not_taken_after_all_is_forgotten() {
        let seen = Seen::new(600, 1 << 20);
        let key = key(1, b"a request", None);
        let claim = seen.claim_in(key, 5).expect("not taken before");
        // While it is being taken, another with its key is told so.
        assert_eq!(seen.claim_in(key, 5).err(), Some(BEING_TAKEN));
        drop(claim);
        assert_eq!(seen.held(), 0);
        seen.claim_in(key, 5).expect("the first was let go").taken(pending(3, Some(41)));
        assert_eq!(seen.claim_in(key, 5).err(), Some((4 << 48) | 41));
        // One taken in the window before stays known where it is.
        let claim = seen.claim_in(self::key(1, b"another", None), 5).unwrap();
        seen.claim_in(self::key(1, b"a third", None), 6).unwrap().taken(0);
        claim.taken(9);
        assert_eq!(seen.claim_in(self::key(1, b"another", None), 6).err(), Some(9));
        assert_eq!(seen.held(), 3);
    }

    #[test]
    fn no_more_are_remembered_than_may_be_and_the_latest_are() {
        // One in each half of a stripe.
        let seen = Seen::new(600, 1);
        let keys: Vec<Key> = (0..2000u32).map(|n| key(1, &n.to_le_bytes(), None)).collect();
        for key in &keys {
            seen.claim_in(*key, 3).expect("none was taken before").taken(0);
        }
        let most = 2 * STRIPES as u64;
        assert_eq!((seen.held(), seen.early.load(Relaxed)), (most, 2000 - most));
        // The two each stripe took last are the ones known.
        let (mut of_stripe, mut latest, mut newest) = ([0usize; STRIPES], Vec::new(), Vec::new());
        for key in keys.iter().rev() {
            let of = &mut of_stripe[key[15] as usize % STRIPES];
            *of += 1;
            if *of <= 2 {
                latest.push(*key);
            }
            if *of == 1 {
                newest.push(*key);
            }
        }
        assert_eq!((latest.len() as u64, newest.len()), (most, STRIPES));
        assert!(latest.iter().all(|key| seen.claim_in(*key, 3).err() == Some(0)));
        let mut text = String::new();
        seen.text(&mut text);
        assert!(text.contains(&format!("siglake_requests_remembered {most}\nsiglake_requests_forgotten_early {}\n", 2000 - most)), "{text}");
        // In the next window the older half goes with the time, a window
        // too soon for requests of this one: counted too.
        assert!(seen.claim_in(latest[0], 4).is_err(), "the newer half is the older now");
        assert_eq!((seen.held(), seen.early.load(Relaxed)), (most - 1, 2000 - most + 1));
        // What a log read back holds is the latest there is: it has room made for it.
        let back = Seen::new(600, 1);
        back.read_back_in(&keys, 3);
        back.read_back_in(&latest, 3);
        assert_eq!((back.held(), back.early.load(Relaxed)), (most, 2000 - most));
        assert!(latest.iter().all(|key| back.claim_in(*key, 3).err() == Some(0)));
        // And of the keys kept beside a log, read latest first, the latest have the room there is.
        let wal_dir = scratch("most");
        keep_at(&wal_dir, &keys, 3 * 600_000 + 5, 600).unwrap();
        let kept_ones = Seen::new(600, 1);
        assert_eq!(kept_ones.load_at(&wal_dir, 3 * 600_000 + 9), 2000);
        assert_eq!((kept_ones.held(), kept_ones.early.load(Relaxed)), (STRIPES as u64, 0));
        assert!(newest.iter().all(|key| kept_ones.claim_in(*key, 3).err() == Some(0)));
        std::fs::remove_dir_all(&wal_dir).ok();
    }

    #[test]
    fn an_answer_waits_for_the_sync_of_the_first() {
        let seen = Seen::new(600, 1 << 20);
        let (synced_tx, synced) = watch::channel(0u64);
        seen.logs(vec![None, Some(synced)]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            // No sync to wait for: in no log, or in the log of a thread that syncs none.
            assert_eq!(seen.durable(0).await, Ok(()));
            assert_eq!(seen.durable(pending(0, Some(5))).await, Ok(()));
            assert_eq!(seen.durable(BEING_TAKEN).await, Err(NotYet::BeingTaken));
            let waits = seen.durable(pending(1, Some(5)));
            tokio::pin!(waits);
            assert!(tokio::time::timeout(std::time::Duration::from_millis(20), &mut waits).await.is_err(), "nothing is synced yet");
            synced_tx.send(4).unwrap();
            assert!(tokio::time::timeout(std::time::Duration::from_millis(20), &mut waits).await.is_err(), "the fifth is not");
            synced_tx.send(7).unwrap();
            assert_eq!(waits.await, Ok(()));
            assert_eq!(seen.durable(pending(1, Some(7))).await, Ok(()));
            drop(synced_tx);
            assert_eq!(seen.durable(pending(1, Some(8))).await, Err(NotYet::Stopped));
        });
    }

    #[test]
    fn what_was_committed_is_known_after_a_start_and_old_keys_are_deleted() {
        let wal_dir = scratch("kept");
        let (first, second, old) = (key(1, b"first", None), key(1, b"second", None), key(1, b"old", None));
        // Windows of ten minutes; written in the 99th, the 100th and the 101st.
        let ms = |window: u64, more: u64| (window * 600 + more) * 1000;
        keep_at(&wal_dir, &[first], ms(100, 30), 600).unwrap();
        keep_at(&wal_dir, &[second], ms(101, 2), 600).unwrap();
        keep_at(&wal_dir, &[], ms(101, 3), 600).unwrap();
        // One that a server which stopped long ago left.
        std::fs::write(wal_dir.join(KEPT_IN).join(kept_name(ms(99, 0), 600)), old).unwrap();
        assert_eq!(kept(&wal_dir.join(KEPT_IN)).len(), 3);

        let seen = Seen::new(600, 1 << 20);
        assert_eq!(seen.load_at(&wal_dir, ms(101, 40)), 2);
        assert_eq!(seen.claim_in(first, 101).err(), Some(0));
        assert_eq!(seen.claim_in(second, 101).err(), Some(0));
        assert!(seen.claim_in(old, 101).is_ok(), "more than a window before this one");
        assert_eq!(kept(&wal_dir.join(KEPT_IN)).len(), 2, "and its file is deleted");
        // The one of the window before is forgotten with that window.
        assert!(seen.claim_in(first, 102).is_ok());
        assert_eq!(seen.claim_in(second, 102).err(), Some(0));
        // Read twice, as when a table is closed and opened again, they are remembered once.
        let again = Seen::new(600, 1 << 20);
        again.load_at(&wal_dir, ms(101, 40));
        again.load_at(&wal_dir, ms(101, 41));
        assert_eq!(again.held(), 2);

        // A window's first commit deletes what is too old to be read back,
        // and its later ones add to the first's file.
        keep_at(&wal_dir, &[first, second], ms(103, 7), 600).unwrap();
        keep_at(&wal_dir, &[old], ms(103, 599), 600).unwrap();
        let left = kept(&wal_dir.join(KEPT_IN));
        assert_eq!(left.iter().map(|(last, _)| *last).collect::<Vec<_>>(), vec![ms(104, 0) - 1]);
        assert_eq!(std::fs::read(&left[0].1).unwrap().len(), 48);
        // A file that a stop cut short gives its whole keys, and is added to after them.
        let cut = wal_dir.join(KEPT_IN).join(kept_name(ms(104, 0), 600));
        std::fs::write(&cut, [7u8; 40]).unwrap();
        assert_eq!(Seen::new(600, 1 << 20).load_at(&wal_dir, ms(104, 9)), 3 + 2);
        keep_at(&wal_dir, &[first], ms(104, 30), 600).unwrap();
        assert_eq!(std::fs::read(&cut).unwrap(), [[7u8; 16], [7u8; 16], first].concat());
        // A server started with a shorter window knows how late a file of a
        // longer one may have been added to: nine minutes into the 104th
        // window of ten, a minute is long ago for what began with it, and
        // the file is read all the same. A window after its end it is not.
        let shorter = Seen::new(60, 1 << 20);
        assert_eq!(shorter.load_at(&wal_dir, ms(104, 540)), 3, "that of the 103rd ended nine windows of a minute ago");
        assert!(!cut.with_file_name(kept_name(ms(103, 0), 600)).exists() && cut.exists());
        assert_eq!(shorter.load_at(&wal_dir, ms(105, 130)), 0);
        assert!(!cut.exists());
        // One that remembers nothing keeps what it is given, and deletes nothing.
        keep_at(&wal_dir, &[first], ms(200, 5), 0).unwrap();
        keep_at(&wal_dir, &[second], ms(300, 5), 0).unwrap();
        assert_eq!(kept(&wal_dir.join(KEPT_IN)).iter().map(|(last, _)| *last).collect::<Vec<_>>(), vec![ms(201, 0) - 1, ms(301, 0) - 1]);
        std::fs::remove_dir_all(&wal_dir).ok();
    }
}
