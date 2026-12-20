//! Faults put into the store's answers, to see what the programs do with a
//! store that fails.
//!
//! Off unless `SIGLAKE_STORE_FAULTS` is set, and then every store a program
//! opens is wrapped ([`wrap`]). The variable names the share, from 0 to 1, of
//! each kind of request that fails:
//!
//! ```text
//! SIGLAKE_STORE_FAULTS="put=0.02,put-after=0.01,get=0.01,get-body=0.005,list=0.02,delete=0.05,copy=0.02,stall=0.01,stall-ms=2000,seed=7"
//! ```
//!
//! - `put`: an object, a part of one, or the end of an upload in parts is
//!   refused before anything is sent. Nothing is written.
//! - `put-after`: the object is written, or the upload ended, and the
//!   caller is told it failed, as when the answer is lost on its way back.
//! - `get`: a read is refused. `get-body`: its headers come and its body
//!   fails.
//! - `list`, `delete`, `copy`: refused before anything is sent.
//! - `stall`: the share of requests of any kind that first wait `stall-ms`
//!   milliseconds (1000 unless said).
//! - `for-secs`: faults are put in for so many seconds from the program's
//!   start and none after, to see what it does once the store is well
//!   again. Without it, for as long as the program runs.
//! - `seed`: the same seed draws the same sequence, though which request
//!   meets which draw depends on the order they come in.
//!
//! A fault here is what a caller sees once the store's client has given up
//! trying again: the client's own tries are beneath this, and are not
//! exercised by it. How many were put in is in each program's `/stats`
//! (`store_faults`), and by kind in its log, at most every ten seconds.

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::{self, BoxStream};
use futures_util::StreamExt;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, UploadPart,
};

/// The variable that names the faults.
pub const VARIABLE: &str = "SIGLAKE_STORE_FAULTS";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Put,
    PutAfter,
    Get,
    GetBody,
    List,
    Delete,
    Copy,
    Stall,
}

const KINDS: [(Kind, &str); 8] = [
    (Kind::Put, "put"),
    (Kind::PutAfter, "put-after"),
    (Kind::Get, "get"),
    (Kind::GetBody, "get-body"),
    (Kind::List, "list"),
    (Kind::Delete, "delete"),
    (Kind::Copy, "copy"),
    (Kind::Stall, "stall"),
];

/// The share of each kind of request that fails, as the variable says.
#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    shares: [f64; KINDS.len()],
    stall: Duration,
    seed: u64,
    /// How long faults are put in: for as long as the program runs, when
    /// not said.
    lasts: Option<Duration>,
}

impl Plan {
    pub fn parse(said: &str) -> Result<Plan> {
        let mut plan = Plan { shares: [0.0; KINDS.len()], stall: Duration::from_secs(1), seed: 0x5EED, lasts: None };
        for part in said.split(',').map(str::trim).filter(|part| !part.is_empty()) {
            let (name, value) = part.split_once('=').with_context(|| format!("{VARIABLE}: {part:?} is not name=value"))?;
            match name.trim() {
                "stall-ms" => plan.stall = Duration::from_millis(value.trim().parse().with_context(|| format!("{VARIABLE}: stall-ms={value}"))?),
                "seed" => plan.seed = value.trim().parse().with_context(|| format!("{VARIABLE}: seed={value}"))?,
                "for-secs" => plan.lasts = Some(Duration::from_secs_f64(value.trim().parse().with_context(|| format!("{VARIABLE}: for-secs={value}"))?)),
                name => {
                    let Some(at) = KINDS.iter().position(|(_, kind)| *kind == name) else {
                        bail!("{VARIABLE}: {name:?} is no kind of fault ({})", KINDS.map(|(_, kind)| kind).join(", "));
                    };
                    let share: f64 = value.trim().parse().with_context(|| format!("{VARIABLE}: {name}={value}"))?;
                    if !(0.0..=1.0).contains(&share) {
                        bail!("{VARIABLE}: {name}={value} is not a share between 0 and 1");
                    }
                    plan.shares[at] = share;
                }
            }
        }
        Ok(plan)
    }
}

/// The plan, the draws so far and what was put in.
#[derive(Debug)]
struct Faults {
    plan: Plan,
    drawn: AtomicU64,
    put_in: [AtomicU64; KINDS.len()],
    said: Mutex<Option<Instant>>,
    began: Instant,
    over: AtomicBool,
}

impl Faults {
    fn new(plan: Plan) -> Arc<Faults> {
        Arc::new(Faults { drawn: AtomicU64::new(plan.seed), plan, put_in: Default::default(), said: Mutex::new(None), began: Instant::now(), over: AtomicBool::new(false) })
    }

    /// A number from 0 to 1, the next of the seed's sequence (splitmix64).
    fn draw(&self) -> f64 {
        const STEP: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut z = self.drawn.fetch_add(STEP, Relaxed).wrapping_add(STEP);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        (z >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Whether this request meets a fault of `kind`.
    fn hit(&self, kind: Kind) -> bool {
        let at = kind as usize;
        let share = self.plan.shares[at];
        if share <= 0.0 {
            return false;
        }
        if self.plan.lasts.is_some_and(|lasts| self.began.elapsed() >= lasts) {
            if !self.over.swap(true, Relaxed) {
                eprintln!("store faults are over: {}", self.counted().iter().map(|(kind, n)| format!("{kind} {n}")).collect::<Vec<_>>().join(", "));
            }
            return false;
        }
        if self.draw() >= share {
            return false;
        }
        self.put_in[at].fetch_add(1, Relaxed);
        let mut said = self.said.lock().expect("the faults said");
        if said.is_none_or(|at| at.elapsed() >= Duration::from_secs(10)) {
            *said = Some(Instant::now());
            eprintln!("store faults put in so far: {}", self.counted().iter().map(|(kind, n)| format!("{kind} {n}")).collect::<Vec<_>>().join(", "));
        }
        true
    }

    fn counted(&self) -> Vec<(&'static str, u64)> {
        KINDS.iter().map(|(kind, name)| (*name, self.put_in[*kind as usize].load(Relaxed))).filter(|(_, n)| *n > 0).collect()
    }

    async fn stall(&self) {
        if self.hit(Kind::Stall) {
            tokio::time::sleep(self.plan.stall).await;
        }
    }

    /// The fault of `kind`, if this request meets one.
    fn refuse(&self, kind: Kind, of: &Path) -> object_store::Result<()> {
        match self.hit(kind) {
            true => Err(refused(kind, of)),
            false => Ok(()),
        }
    }
}

/// The store a fault says it is of: what tells a store that pushes back
/// from a request refused for itself takes a fault for the first.
pub(crate) const STORE: &str = "faults";

fn refused(kind: Kind, of: &Path) -> object_store::Error {
    let name = KINDS[kind as usize].1;
    object_store::Error::Generic { store: STORE, source: format!("a fault put in by {VARIABLE}: {name} of {of}").into() }
}

/// The faults the environment names, read once.
fn named() -> Result<Option<Arc<Faults>>> {
    static NAMED: OnceLock<Option<Arc<Faults>>> = OnceLock::new();
    if let Some(named) = NAMED.get() {
        return Ok(named.clone());
    }
    let faults = match std::env::var(VARIABLE) {
        Ok(said) if !said.trim().is_empty() => {
            let plan = Plan::parse(&said)?;
            eprintln!("{VARIABLE} is set: faults are put into the store's answers ({})", said.trim());
            Some(Faults::new(plan))
        }
        _ => None,
    };
    Ok(NAMED.get_or_init(|| faults).clone())
}

/// `store` as it is, or with the faults the environment names put into its
/// answers.
pub fn wrap(store: Arc<dyn ObjectStore>) -> Result<Arc<dyn ObjectStore>> {
    Ok(match named()? {
        Some(faults) => Arc::new(Faulty { inner: store, faults }),
        None => store,
    })
}

/// `store` with the faults `said` names, whatever the environment says.
#[cfg(test)]
pub(crate) fn failing(store: Arc<dyn ObjectStore>, said: &str) -> Arc<dyn ObjectStore> {
    Arc::new(Faulty { inner: store, faults: Faults::new(Plan::parse(said).expect("a plan of faults")) })
}

/// How many faults were put in so far, of every kind but the stalls.
pub fn total() -> u64 {
    match named() {
        Ok(Some(faults)) => KINDS.iter().filter(|(kind, _)| *kind != Kind::Stall).map(|(kind, _)| faults.put_in[*kind as usize].load(Relaxed)).sum(),
        _ => 0,
    }
}

/// The faults put in so far by kind, when any are named.
pub fn counted() -> Option<Vec<(&'static str, u64)>> {
    named().ok().flatten().map(|faults| faults.counted())
}

/// A store whose answers have faults put into them.
#[derive(Debug)]
struct Faulty {
    inner: Arc<dyn ObjectStore>,
    faults: Arc<Faults>,
}

impl fmt::Display for Faulty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "faulty({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Faulty {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        self.faults.stall().await;
        self.faults.refuse(Kind::Put, location)?;
        let put = self.inner.put_opts(location, payload, opts).await?;
        self.faults.refuse(Kind::PutAfter, location)?;
        Ok(put)
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.faults.stall().await;
        self.faults.refuse(Kind::Put, location)?;
        let upload = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(FaultyUpload { upload, faults: self.faults.clone(), of: location.clone() }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.faults.stall().await;
        self.faults.refuse(Kind::Get, location)?;
        let head = options.head;
        let got = self.inner.get_opts(location, options).await?;
        if head || !self.faults.hit(Kind::GetBody) {
            return Ok(got);
        }
        let failed = refused(Kind::GetBody, location);
        let payload = match got.payload {
            GetResultPayload::Stream(_) => GetResultPayload::Stream(stream::once(async move { Err(failed) }).boxed()),
            // A file of this machine: read by whoever holds it.
            #[allow(unreachable_patterns)]
            other => other,
        };
        Ok(GetResult { payload, ..got })
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> object_store::Result<Vec<Bytes>> {
        self.faults.stall().await;
        self.faults.refuse(Kind::Get, location)?;
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(&self, locations: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> {
        let faults = self.faults.clone();
        let locations = locations.map(move |location| match location {
            Ok(path) if faults.hit(Kind::Delete) => Err(refused(Kind::Delete, &path)),
            other => other,
        });
        self.inner.delete_stream(locations.boxed())
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let of = prefix.cloned().unwrap_or_default();
        if self.faults.hit(Kind::List) {
            return stream::once(async move { Err(refused(Kind::List, &of)) }).boxed();
        }
        self.inner.list(prefix)
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let of = prefix.cloned().unwrap_or_default();
        if self.faults.hit(Kind::List) {
            return stream::once(async move { Err(refused(Kind::List, &of)) }).boxed();
        }
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.faults.stall().await;
        self.faults.refuse(Kind::List, &prefix.cloned().unwrap_or_default())?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.faults.stall().await;
        self.faults.refuse(Kind::Copy, to)?;
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> object_store::Result<()> {
        self.faults.stall().await;
        self.faults.refuse(Kind::Copy, to)?;
        self.inner.rename_opts(from, to, options).await
    }
}

/// An upload in parts whose parts and whose end meet faults.
#[derive(Debug)]
struct FaultyUpload {
    upload: Box<dyn MultipartUpload>,
    faults: Arc<Faults>,
    of: Path,
}

#[async_trait]
impl MultipartUpload for FaultyUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if self.faults.hit(Kind::Put) {
            let failed = refused(Kind::Put, &self.of);
            return Box::pin(async move { Err(failed) });
        }
        self.upload.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.faults.refuse(Kind::Put, &self.of)?;
        let put = self.upload.complete().await?;
        self.faults.refuse(Kind::PutAfter, &self.of)?;
        Ok(put)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.upload.abort().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::ObjectStoreExt;

    fn faulty(said: &str) -> (Arc<InMemory>, Faulty, Arc<Faults>) {
        let (inner, faults) = (Arc::new(InMemory::new()), Faults::new(Plan::parse(said).unwrap()));
        (inner.clone(), Faulty { inner, faults: faults.clone() }, faults)
    }

    #[test]
    fn the_variable_names_shares_by_kind() {
        let plan = Plan::parse(" put=0.5, put-after=1 ,stall=0.25,stall-ms=20,seed=9,").unwrap();
        assert_eq!((plan.shares[Kind::Put as usize], plan.shares[Kind::PutAfter as usize], plan.shares[Kind::Stall as usize], plan.shares[Kind::Get as usize]), (0.5, 1.0, 0.25, 0.0));
        assert_eq!((plan.stall, plan.seed, plan.lasts), (Duration::from_millis(20), 9, None));
        assert_eq!(Plan::parse("get=1,for-secs=90").unwrap().lasts, Some(Duration::from_secs(90)));
        assert_eq!(Plan::parse("").unwrap().shares, [0.0; KINDS.len()]);
        for wrong in ["puts=0.1", "put", "put=2", "put=-0.1", "put=often", "seed=x", "for-secs=long"] {
            assert!(Plan::parse(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn a_share_of_the_draws_is_a_fault_and_a_seed_draws_the_same() {
        let (_, _, faults) = faulty("get=0.1,seed=3");
        let hits = (0..100_000).filter(|_| faults.hit(Kind::Get)).count();
        assert!((9_000..11_000).contains(&hits), "{hits}");
        assert_eq!(faults.counted(), [("get", hits as u64)]);
        // A kind that is not named takes no draw and is never a fault.
        assert!(!(0..1000).any(|_| faults.hit(Kind::Put)));
        // Past the time they were to last, none.
        let (_, _, over) = faulty("get=1,for-secs=0");
        assert!(!(0..100).any(|_| over.hit(Kind::Get)) && over.counted().is_empty());
        let (_, _, one) = faulty("get=0.5,seed=11");
        let (_, _, other) = faulty("get=0.5,seed=11");
        assert_eq!((0..200).map(|_| one.hit(Kind::Get)).collect::<Vec<_>>(), (0..200).map(|_| other.hit(Kind::Get)).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_put_is_refused_before_or_told_failed_after() {
        let at = Path::from("a/b");
        let (inner, store, _) = faulty("put=1");
        assert!(store.put(&at, "x".into()).await.is_err());
        assert!(inner.head(&at).await.is_err());
        let (inner, store, faults) = faulty("put-after=1");
        let err = store.put(&at, "x".into()).await.unwrap_err();
        assert!(err.to_string().contains("put-after of a/b"), "{err}");
        // It is there all the same.
        assert_eq!(inner.get(&at).await.unwrap().bytes().await.unwrap(), "x");
        assert_eq!(faults.counted(), [("put-after", 1)]);
    }

    #[tokio::test]
    async fn an_upload_in_parts_fails_at_a_part_or_at_its_end() {
        let at = Path::from("parts");
        let (inner, store, _) = faulty("put-after=1");
        let mut upload = store.put_multipart(&at).await.unwrap();
        upload.put_part("part".into()).await.unwrap();
        assert!(upload.complete().await.is_err());
        assert_eq!(inner.get(&at).await.unwrap().bytes().await.unwrap(), "part");
        let (inner, store, _) = faulty("put=1");
        assert!(store.put_multipart(&at).await.is_err());
        // A part refused: nothing of it was sent.
        let faults = Faults::new(Plan::parse("put=1").unwrap());
        let mut upload = FaultyUpload { upload: inner.put_multipart(&at).await.unwrap(), faults, of: at.clone() };
        assert!(upload.put_part("part".into()).await.is_err());
        assert!(upload.complete().await.is_err());
        assert!(inner.head(&at).await.is_err());
    }

    #[tokio::test]
    async fn reads_lists_and_deletes_fail() {
        let at = Path::from("a/b");
        let (inner, store, _) = faulty("get=1");
        inner.put(&at, "x".into()).await.unwrap();
        assert!(store.get(&at).await.is_err());
        assert!(store.get_ranges(&at, &[0..1]).await.is_err());
        let (inner, store, _) = faulty("get-body=1");
        inner.put(&at, "x".into()).await.unwrap();
        // Its headers come, and its body does not. Asked only what it is, it is told.
        assert!(store.get(&at).await.unwrap().bytes().await.is_err());
        assert_eq!(store.head(&at).await.unwrap().size, 1);
        let (inner, store, _) = faulty("list=1,delete=1,copy=1");
        inner.put(&at, "x".into()).await.unwrap();
        assert!(store.list(None).next().await.unwrap().is_err());
        assert!(store.list_with_delimiter(None).await.is_err());
        assert!(store.copy(&at, &Path::from("c")).await.is_err());
        let deleted: Vec<_> = store.delete_stream(stream::iter([Ok(at.clone())]).boxed()).collect().await;
        assert!(deleted.iter().all(|one| one.is_err()), "{deleted:?}");
        assert!(inner.head(&at).await.is_ok());
        // And with no fault named, everything goes through.
        let (_, store, faults) = faulty("seed=1");
        store.put(&at, "y".into()).await.unwrap();
        assert_eq!(store.get(&at).await.unwrap().bytes().await.unwrap(), "y");
        assert_eq!(store.list(None).count().await, 1);
        store.delete(&at).await.unwrap();
        assert!(faults.counted().is_empty());
    }

    #[tokio::test]
    async fn a_stall_waits_first() {
        let (_, store, faults) = faulty("stall=1,stall-ms=60");
        let began = Instant::now();
        store.put(&Path::from("a"), "x".into()).await.unwrap();
        assert!(began.elapsed() >= Duration::from_millis(60));
        assert_eq!(faults.counted(), [("stall", 1)]);
    }
}
