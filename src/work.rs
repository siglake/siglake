//! A merge or a fold under way, as its threads know it.
//!
//! A merge is let go of by letting go of its future: as its table is closed,
//! as its merger goes, as another file of the same merge fails. What the
//! future waits for goes with it, and the tasks it has begun are ended. A
//! thread is not: what runs on one ([`tokio::task::spawn_blocking`]) goes on
//! until it is done, holding the memory it holds and the disk it has put
//! rows by on, for something nobody takes.
//!
//! So what a merge's threads are to know stands here ([`Work`]). They are
//! told when it is let go of, and look whether it has been where they stop
//! between two parts of their work anyway ([`goes_on`]), or wait for the
//! store ([`waited`]). And what the merge was let have, of the memory, of
//! the disk or of a room, is given back when the last of them has ended.

use std::any::Any;
use std::future::Future;
use std::sync::Arc;

use anyhow::{bail, ensure, Result};
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinHandle;

tokio::task_local! {
    /// The work that a merge's task, and each of its threads, is of.
    static WORK: Work;
}

/// Said by a thread that stops for its merge having been let go of. Nobody
/// is there to be told it, but where a fold has failed otherwise.
const LET_GO: &str = "the merge was let go of";

/// See the head of this file.
#[derive(Clone)]
pub(crate) struct Work {
    let_go: Arc<watch::Sender<bool>>,
    /// What is given back when the last that has this has let go of it, in
    /// this order.
    holds: Vec<Arc<dyn Any + Send + Sync>>,
}

/// Tells a work's threads, when this is let go of, that the work is.
struct Tells(Work);

impl Drop for Tells {
    fn drop(&mut self) {
        self.0.let_go();
    }
}

impl Work {
    /// One that holds nothing.
    pub(crate) fn new() -> Work {
        Work { let_go: Arc::new(watch::Sender::new(false)), holds: Vec::new() }
    }

    /// The work this is called in, or where that is none, one by itself.
    pub(crate) fn here() -> Work {
        WORK.try_with(Clone::clone).unwrap_or_else(|_| Work::new())
    }

    /// The same work, that holds `held` as well. What it was given to hold
    /// last is given back first: what it held before all else is there until
    /// everything else has been given back, by whichever thread.
    pub(crate) fn holding(mut self, held: impl Any + Send + Sync) -> Work {
        self.holds.insert(0, Arc::new(held));
        self
    }

    /// `of`, as a part of this work.
    pub(crate) async fn part<T>(self, of: impl Future<Output = T>) -> T {
        WORK.scope(self, of).await
    }

    /// `of`, as the whole of this work: once it has ended or been let go of,
    /// so has the work, and any thread of it that is still there is told.
    pub(crate) async fn whole<T>(self, of: impl Future<Output = T>) -> T {
        let mut of = std::pin::pin!(self.clone().part(of));
        // Made after `of`, and so let go of before it: a thread that finds
        // the other end of what it waits for gone has been told by then.
        let _tells = Tells(self);
        of.as_mut().await
    }

    /// The work is let go of: its threads go no further. That is for good, and
    /// a merge made again is the same work: whoever says this of a first try
    /// stops the second as well.
    pub(crate) fn let_go(&self) {
        self.let_go.send_replace(true);
    }

    /// `of`, on a thread of its own that is this work's. What the work holds
    /// is let go of after everything `of` has.
    pub(crate) fn on_a_thread<T: Send + 'static>(&self, of: impl FnOnce() -> T + Send + 'static) -> JoinHandle<T> {
        let work = self.clone();
        tokio::task::spawn_blocking(move || WORK.sync_scope(work, of))
    }
}

/// An error once the work this thread is of has been let go of. For between
/// two parts of it, and not for each row.
pub(crate) fn goes_on() -> Result<()> {
    ensure!(!WORK.try_with(|work| *work.let_go.borrow()).unwrap_or(false), LET_GO);
    Ok(())
}

/// What `of` gives, waited for by a thread of a merge: an error as soon as
/// the merge is let go of, whether or not that comes.
pub(crate) fn waited<T>(runtime: &Handle, of: impl Future<Output = T>) -> Result<T> {
    let Ok(mut let_go) = WORK.try_with(|work| work.let_go.subscribe()) else { return Ok(runtime.block_on(of)) };
    runtime.block_on(async {
        tokio::select! {
            biased;
            _ = let_go.wait_for(|let_go| *let_go) => bail!(LET_GO),
            got = of => Ok(got),
        }
    })
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    /// Work that is let go of tells its thread before anything the thread
    /// waits for ends, and gives back what it holds once the thread has
    /// ended and everything of the thread's is let go of: not when it is let
    /// go of itself, and not before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn work_let_go_of_tells_its_thread_first_and_gives_back_what_it_holds_last() {
        /// Says when it is let go of, and takes a while over that.
        struct Slow(Arc<watch::Sender<Vec<&'static str>>>, &'static str);
        impl Drop for Slow {
            fn drop(&mut self) {
                std::thread::sleep(Duration::from_millis(20));
                self.0.send_modify(|gone| gone.push(self.1));
            }
        }
        let gone = Arc::new(watch::Sender::new(Vec::new()));
        let (seen, went_on) = std::sync::mpsc::channel::<bool>();
        let (go, goes) = std::sync::mpsc::channel::<()>();
        let work = Work::new().holding(Slow(gone.clone(), "what it held first")).holding(Slow(gone.clone(), "what it holds"));
        let of = {
            let gone = gone.clone();
            async move {
                let _last = Slow(gone.clone(), "what it waits for");
                let (to, mut from) = tokio::sync::mpsc::channel::<()>(1);
                let theirs = Slow(gone, "what the thread has");
                let thread = Work::here().on_a_thread(move || {
                    let _theirs = theirs;
                    assert!(goes_on().is_ok());
                    let ended = from.blocking_recv().is_none();
                    seen.send(ended && goes_on().is_err()).unwrap();
                    goes.recv().unwrap();
                });
                thread.await.unwrap();
                drop(to);
            }
        };
        let mut whole = Box::pin(work.whole(of));
        assert!(tokio::time::timeout(Duration::from_millis(50), &mut whole).await.is_err());
        drop(whole);
        assert!(went_on.recv_timeout(Duration::from_secs(60)).unwrap(), "the thread was not told before what it waited for had ended");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(*gone.borrow(), ["what it waits for"]);
        go.send(()).unwrap();
        gone.subscribe().wait_for(|gone| gone.len() == 4).await.unwrap();
        assert_eq!(*gone.borrow(), ["what it waits for", "what the thread has", "what it holds", "what it held first"]);
    }

    /// A thread that waits for the store is told as well, whether or not the
    /// store ever answers; and one that is of no work waits as it always did.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_thread_that_waits_for_what_does_not_come_is_told_that_its_work_is_let_go_of() {
        let (ends, ended) = std::sync::mpsc::channel::<bool>();
        let runtime = Handle::current();
        let of = async move {
            let _ = Work::here().on_a_thread(move || ends.send(waited(&runtime, std::future::pending::<()>()).is_err()).unwrap()).await;
        };
        let mut whole = Box::pin(Work::new().whole(of));
        assert!(tokio::time::timeout(Duration::from_millis(50), &mut whole).await.is_err());
        assert!(ended.try_recv().is_err());
        let began = Instant::now();
        drop(whole);
        assert!(ended.recv_timeout(Duration::from_secs(60)).unwrap() && began.elapsed() < crate::stops::ENDS_WITHIN, "{:?}", began.elapsed());
        let runtime = Handle::current();
        assert_eq!(tokio::task::spawn_blocking(move || waited(&runtime, async { 7 }).unwrap()).await.unwrap(), 7);
    }
}
