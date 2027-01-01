//! Places where the program waits for a test.
//!
//! What goes wrong only when one thread is between two steps while another
//! is at work cannot be left to chance in a test. So the program names some
//! places in its tests' build ([`here`]), and a test holds whoever comes to
//! one ([`hold`]) until it has done what it wants done meanwhile. Each is
//! there under `cfg(test)`: a program that is run has none of them, and none
//! of this.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use futures_util::stream::{BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result};

use crate::sink::Store;

/// How long whoever is held waits, and a test for them to come, where
/// something has gone wrong: longer than either takes on a slow machine.
const MOST: Duration = Duration::from_secs(60);

/// How long a test gives threads to end that have been told to, or a table to
/// close that waits for none. Either takes some milliseconds, and longer where
/// a machine has other work and gives a thread no turn. What such a test is
/// there to notice it notices by what is counted, or by a wait without end.
pub(crate) const ENDS_WITHIN: Duration = Duration::from_secs(2);

static STOPS: Mutex<Vec<Arc<Stop>>> = Mutex::new(Vec::new());

/// A place a test holds.
struct Stop {
    at: &'static str,
    /// Of what: whoever comes with a name that has this in it, so that no
    /// other test's are held.
    of: String,
    /// The first that is held of those that come, counted from one.
    from: u64,
    /// How many have come, how many are held now, and whether none is any more.
    seen: Mutex<(u64, u64, bool)>,
    told: Condvar,
}

impl Stop {
    fn seen(&self) -> MutexGuard<'_, (u64, u64, bool)> {
        self.seen.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// The program is at `at` with what is named `of`: it waits here while a
/// test holds that.
pub(crate) fn here(at: &str, of: &str) {
    let stop = STOPS.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).iter().find(|stop| stop.at == at && of.contains(&stop.of)).cloned();
    let Some(stop) = stop else { return };
    let mut seen = stop.seen();
    seen.0 += 1;
    if seen.0 < stop.from {
        return;
    }
    let until = Instant::now() + MOST;
    seen.1 += 1;
    while !seen.2 && Instant::now() < until {
        seen = stop.told.wait_timeout(seen, Duration::from_millis(100)).unwrap_or_else(|poisoned| poisoned.into_inner()).0;
    }
    seen.1 -= 1;
}

/// Hold whoever comes to `at` with something that has `of` in its name, from
/// the one that comes as the `from`th on, until what this gives lets them go
/// or is let go of itself.
pub(crate) fn hold(at: &'static str, of: &str, from: u64) -> Held {
    let stop = Arc::new(Stop { at, of: of.to_string(), from, seen: Default::default(), told: Condvar::new() });
    STOPS.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(stop.clone());
    Held(stop)
}

/// Count whoever comes there, and hold nobody.
pub(crate) fn count(at: &'static str, of: &str) -> Held {
    hold(at, of, u64::MAX)
}

/// A test's hold of a place.
pub(crate) struct Held(Arc<Stop>);

impl Held {
    /// How many have come there.
    pub(crate) fn came(&self) -> u64 {
        self.0.seen().0
    }

    /// Until one is held there.
    pub(crate) async fn reached(&self) {
        let began = Instant::now();
        while self.0.seen().1 == 0 {
            assert!(began.elapsed() < MOST, "nobody came to {:?} of {}", self.0.at, self.0.of);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Those held go on, and nobody is held from now on.
    pub(crate) fn let_go(&self) {
        self.0.seen().2 = true;
        self.0.told.notify_all();
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        // First, so that whoever goes on finds there what a test holds next,
        // and not this.
        STOPS.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).retain(|stop| !Arc::ptr_eq(stop, &self.0));
        self.let_go();
    }
}

/// A store whose answers a test keeps back: to the readers of rows, of the
/// first of each data file, which begin at its fifth byte, to those of
/// indexes, and to whoever deletes. It counts what waits for them and
/// everything it is sent.
#[derive(Debug)]
pub(crate) struct Watched {
    inner: Arc<dyn ObjectStore>,
    /// While this says false no read of rows is answered, of the files that
    /// have this in their names,
    pub(crate) answers: tokio::sync::watch::Sender<bool>,
    pub(crate) answers_of: Mutex<String>,
    /// and while these do none of a part of an index, and no deletion.
    pub(crate) answers_of_indexes: tokio::sync::watch::Sender<bool>,
    pub(crate) deletes: tokio::sync::watch::Sender<bool>,
    reading: Arc<AtomicU64>,
    read: AtomicU64,
    reading_indexes: Arc<AtomicU64>,
    deleting: AtomicU64,
    /// The file whose rows it does not give: a read of them fails.
    pub(crate) refuses: Mutex<Option<String>>,
    /// While this says false it does not say whether it takes an object in
    /// parts, and whether it takes none.
    pub(crate) takes_parts: tokio::sync::watch::Sender<bool>,
    pub(crate) refuses_parts: AtomicBool,
    /// Whether whoever reads anything panics.
    pub(crate) breaks: AtomicBool,
    /// The objects it was sent, whole or begun in parts, and every request
    /// it had, but for the parts and the end of one sent in parts.
    sent: AtomicU64,
    asked: AtomicU64,
}

/// A read under way, until it is answered or let go of.
struct Reading(Arc<AtomicU64>);

impl Drop for Reading {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

impl Watched {
    /// `store` with its objects behind such a store, and that store.
    pub(crate) fn over(store: &Store) -> (Store, Arc<Watched>) {
        let open = || tokio::sync::watch::channel(true).0;
        let watched = Arc::new(Watched {
            inner: store.store.clone(),
            answers: open(),
            answers_of: Default::default(),
            answers_of_indexes: open(),
            deletes: open(),
            reading: Default::default(),
            read: Default::default(),
            reading_indexes: Default::default(),
            deleting: Default::default(),
            refuses: Default::default(),
            takes_parts: open(),
            refuses_parts: Default::default(),
            breaks: Default::default(),
            sent: Default::default(),
            asked: Default::default(),
        });
        (Store { store: watched.clone(), ..store.clone() }, watched)
    }

    /// The reads of rows that are under way.
    pub(crate) fn reading(&self) -> u64 {
        self.reading.load(Relaxed)
    }

    /// Those it has answered.
    pub(crate) fn read(&self) -> u64 {
        self.read.load(Relaxed)
    }

    /// The reads of parts of indexes that are under way.
    pub(crate) fn reading_indexes(&self) -> u64 {
        self.reading_indexes.load(Relaxed)
    }

    /// The deletions it has been asked for.
    pub(crate) fn deleting(&self) -> u64 {
        self.deleting.load(Relaxed)
    }

    /// The objects it has been sent.
    pub(crate) fn sent(&self) -> u64 {
        self.sent.load(Relaxed)
    }

    /// The requests it has had.
    pub(crate) fn asked(&self) -> u64 {
        self.asked.load(Relaxed)
    }
}

impl std::fmt::Display for Watched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "watched({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Watched {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.asked.fetch_add(1, Relaxed);
        self.sent.fetch_add(1, Relaxed);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.asked.fetch_add(1, Relaxed);
        let _ = self.takes_parts.subscribe().wait_for(|takes| *takes).await;
        if self.refuses_parts.load(Relaxed) {
            return Err(object_store::Error::Generic { store: "watched", source: "no object is taken in parts".into() });
        }
        self.sent.fetch_add(1, Relaxed);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.asked.fetch_add(1, Relaxed);
        assert!(!self.breaks.load(Relaxed), "a test has whoever reads {location} panic");
        if matches!(&options.range, Some(GetRange::Bounded(Range { start: 4, .. }))) {
            self.reading.fetch_add(1, Relaxed);
            let _reading = Reading(self.reading.clone());
            if location.as_ref().contains(&*self.answers_of.lock().unwrap_or_else(|poisoned| poisoned.into_inner())) {
                let _ = self.answers.subscribe().wait_for(|answers| *answers).await;
            }
            if self.refuses.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).as_ref().is_some_and(|of| location.as_ref().contains(of)) {
                return Err(object_store::Error::Generic { store: "watched", source: "the rows are not given".into() });
            }
            self.read.fetch_add(1, Relaxed);
        } else if matches!(&options.range, Some(GetRange::Bounded(_))) && location.as_ref().contains("index/") {
            self.reading_indexes.fetch_add(1, Relaxed);
            let _reading = Reading(self.reading_indexes.clone());
            let _ = self.answers_of_indexes.subscribe().wait_for(|answers| *answers).await;
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.asked.fetch_add(1, Relaxed);
        self.deleting.fetch_add(1, Relaxed);
        let (inner, mut deletes) = (self.inner.clone(), self.deletes.subscribe());
        let deleted = async move {
            let _ = deletes.wait_for(|deletes| *deletes).await;
            inner.delete_stream(locations)
        };
        futures_util::stream::once(deleted).flatten().boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.asked.fetch_add(1, Relaxed);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.asked.fetch_add(1, Relaxed);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: object_store::CopyOptions) -> Result<()> {
        self.asked.fetch_add(1, Relaxed);
        self.inner.copy_opts(from, to, options).await
    }
}
