//! Threads of their own for the parts of other readers' questions.
//!
//! A reader's own askers have the threads it was started with (`--threads`).
//! A part of a question that another reader asks for ([`crate::shared`]) is
//! planned and run on others, fewer of them (`--parts-threads`), so that
//! whatever the peers send a reader, every thread it answers its own askers
//! with is still theirs. A step of a plan keeps its thread for as long as
//! one turn of it takes ([`crate::server`], `at_work.rs`), and a question can
//! be written whose step takes minutes over one batch of rows: asked of one
//! reader it takes that reader's threads, and asked in parts on the readers'
//! own threads it took every thread of every reader.
//!
//! What is left between the two is work that several questions wait for and
//! one of them does: the reading of a file's footer, of a table's list of
//! files, of a table a catalog names. Begun by a part and left where the part
//! is, it would stand still while the threads of the parts are all in long
//! turns, and an asker's question that wants the same would wait for it. So
//! such work is done at home, on the threads the reader's own questions are
//! answered on ([`at_home`]), whoever asks for it first.

use std::cell::OnceCell;
use std::future::Future;

use tokio::runtime::{Builder, Handle, Runtime};

thread_local! {
    /// Of a thread that parts are answered on: the threads the reader's own
    /// questions are answered on.
    static HOME: OnceCell<Handle> = const { OnceCell::new() };
}

/// How many threads the parts of other readers' questions are answered with
/// where the reader is told no number: half as many as its own askers have,
/// one at the least.
pub fn threads_for(told: Option<usize>, threads: usize) -> usize {
    told.unwrap_or(threads / 2).max(1)
}

/// `threads` threads that parts are answered on, of a reader whose own
/// questions are answered on `home`.
pub(crate) fn for_parts(threads: usize, home: Handle) -> std::io::Result<Runtime> {
    Builder::new_multi_thread()
        .worker_threads(threads.max(1))
        .thread_name("siglake-part")
        .thread_stack_size(crate::chains::STACK_BYTES)
        .on_thread_start(move || HOME.with(|of| drop(of.set(home.clone()))))
        .enable_all()
        .build()
}

/// Whether this is a thread that parts are answered on, away from home.
pub(crate) fn is_away() -> bool {
    HOME.try_with(|of| of.get().is_some()).unwrap_or(false)
}

/// `work`, done at home where a part asks for it and where it is asked for
/// otherwise. It is the work of the question that asks, and goes on to its
/// end if that question is let go of meanwhile, for whoever else waits.
/// `Err` where home has ended, as it has when the reader does.
pub(crate) async fn at_home<T: Send + 'static>(work: impl Future<Output = T> + Send + 'static) -> Result<T, Gone> {
    let Some(home) = HOME.try_with(|of| of.get().cloned()).ok().flatten() else { return Ok(work.await) };
    match home.spawn(crate::whose::done_for_this(work)).await {
        Ok(done) => Ok(done),
        Err(ended) => match ended.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(_) => Err(Gone),
        },
    }
}

/// The threads work was given to have ended with the reader.
#[derive(Debug)]
pub(crate) struct Gone;

impl std::fmt::Display for Gone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the reader is ending")
    }
}

impl std::error::Error for Gone {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_part_has_half_the_threads_unless_the_reader_is_told() {
        assert_eq!([1, 2, 3, 16].map(|threads| threads_for(None, threads)), [1, 1, 1, 8]);
        assert_eq!([Some(0), Some(1), Some(20)].map(|told| threads_for(told, 16)), [1, 1, 20]);
    }

    #[test]
    fn what_others_wait_for_is_done_at_home_and_ends_though_a_parts_threads_are_all_taken() {
        let home = Builder::new_multi_thread().worker_threads(1).thread_name("home").enable_all().build().unwrap();
        let parts = for_parts(1, home.handle().clone()).unwrap();
        let on = || std::thread::current().name().unwrap_or_default().to_string();
        // Asked for by a part it is done at home, and by anyone else where it is asked for.
        assert_eq!(parts.block_on(async { tokio::spawn(async move { (on(), at_home(async move { on() }).await.unwrap()) }).await.unwrap() }), ("siglake-part".to_string(), "home".to_string()));
        assert_eq!(home.block_on(async { tokio::spawn(async move { at_home(async move { on() }).await.unwrap() }).await.unwrap() }), "home");
        // Begun by a part, it ends though the part's only thread is taken before it does.
        let (began, has_begun) = std::sync::mpsc::channel();
        let (goes_on, may_go_on) = tokio::sync::oneshot::channel::<()>();
        let (done, is_done) = std::sync::mpsc::channel();
        parts.spawn(at_home(async move {
            began.send(()).unwrap();
            may_go_on.await.unwrap();
            done.send(()).unwrap();
        }));
        has_begun.recv().unwrap();
        let (lets_go, held) = std::sync::mpsc::channel::<()>();
        let (taken, is_taken) = std::sync::mpsc::channel();
        parts.spawn(async move {
            taken.send(()).unwrap();
            let _ = held.recv();
        });
        is_taken.recv().unwrap();
        goes_on.send(()).unwrap();
        is_done.recv_timeout(std::time::Duration::from_secs(20)).expect("the work ended at home");
        drop(lets_go);
        // A panic of the work is the panic of whoever asked for it.
        let panicked = parts.block_on(async { tokio::spawn(at_home(async { panic!("a fault") })).await });
        assert!(panicked.is_err_and(|ended| ended.is_panic()));
        home.shutdown_background();
        // And where home has ended, whoever asks is told so.
        assert!(parts.block_on(async { tokio::spawn(at_home(async {})).await.unwrap() }).is_err());
    }
}
