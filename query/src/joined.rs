//! The reader's threads that end are joined.
//!
//! A thread whose handle is dropped is detached. The C library may then
//! read what is kept of the thread to see whether it has ended, and one
//! that ends at that moment gives that back meanwhile: glibc 2.34 can crash
//! so. tokio drops the handles of a runtime's threads just as they end
//! where a runtime is ended without waiting for it, or not for long enough.
//! So a runtime is ended here: whoever ends it waits for a while and no
//! longer, and its threads are joined all the same.

use std::time::Duration;

use tokio::runtime::{Handle, Runtime};

/// How long the end of a runtime's threads is waited for. A thread that has
/// nothing to do ends at once, and one that works on a question at the end
/// of the turn it is in, which may take longer than anyone waits.
pub(crate) const WITHIN: Duration = Duration::from_secs(1);

/// End `runtime`: its tasks are let go of, and its threads joined as they
/// end. Waits for that no longer than `within`, and says whether it was over
/// by then. It may be called on a thread of a runtime, where one may not be
/// waited for by its own means, and on one of `runtime`'s own, which does not
/// wait for itself.
///
/// Another thread waits for them, for as long as it takes. When this waits
/// no longer that thread is left as it is and not detached, and so are those
/// it waits for.
pub(crate) fn end(runtime: Runtime, within: Duration) -> bool {
    let its_own = Handle::try_current().is_ok_and(|on| on.id() == runtime.handle().id());
    let (given, takes) = std::sync::mpsc::channel::<Runtime>();
    let (ends, ended) = std::sync::mpsc::channel::<()>();
    let waiting = std::thread::Builder::new().name("joins".into()).spawn(move || {
        drop(takes.recv());
        drop(ends);
    });
    let Ok(waiting) = waiting else {
        // No thread is to be had: they end as tokio has them.
        runtime.shutdown_background();
        return false;
    };
    let _ = given.send(runtime);
    let over = !its_own && ended.recv_timeout(within) == Err(std::sync::mpsc::RecvTimeoutError::Disconnected);
    match over {
        true => drop(waiting.join()),
        false => std::mem::forget(waiting),
    }
    over
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::Arc;
    use std::time::Instant;

    use super::*;

    /// A runtime of `threads`, and how many of them have come to their end.
    fn counted(threads: usize) -> (Runtime, Arc<AtomicUsize>) {
        let ended = Arc::new(AtomicUsize::new(0));
        let counts = ended.clone();
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().on_thread_stop(move || _ = counts.fetch_add(1, SeqCst)).build().unwrap();
        (runtime, ended)
    }

    /// Longer than any of it takes on a machine that does it at all.
    const LONG: Duration = Duration::from_secs(60);

    /// A runtime is ended by [`end`] and by no means of tokio's own wherever
    /// the reader ends one, or its tests do. What the other means do is seen
    /// by nothing but a crash once in a while: the sources are read for it.
    #[test]
    fn no_other_file_ends_a_runtime_by_its_own_means() {
        let home = Path::new(env!("CARGO_MANIFEST_DIR"));
        let (mut left, mut read) = (vec![home.join("src"), home.join("tests")], 0);
        while let Some(path) = left.pop() {
            if path.is_dir() {
                left.extend(std::fs::read_dir(&path).unwrap().map(|entry| entry.unwrap().path()));
            } else if path.extension().is_some_and(|kind| kind == "rs") && path != home.join("src/joined.rs") {
                let text = std::fs::read_to_string(&path).unwrap();
                assert!(!["shutdown_background", "shutdown_timeout"].iter().any(|means| text.contains(means)), "{} ends a runtime by its own means, and not by joined::end or by dropping it", path.display());
                read += 1;
            }
        }
        assert!(read > 40, "{read} files");
    }

    #[test]
    fn the_threads_of_a_runtime_that_is_ended_are_over_when_it_is_said() {
        let (runtime, ended) = counted(3);
        // A task that waits for ever is let go of.
        runtime.spawn(std::future::pending::<()>());
        assert!(end(runtime, LONG));
        assert_eq!(ended.load(SeqCst), 3);
    }

    #[test]
    fn a_thread_at_work_is_waited_for_no_longer_than_was_said_and_joined_when_it_ends() {
        let (runtime, ended) = counted(1);
        let (goes_on, may_go_on) = std::sync::mpsc::channel::<()>();
        let (began, has_begun) = std::sync::mpsc::channel();
        runtime.spawn(async move {
            began.send(()).unwrap();
            let _ = may_go_on.recv();
        });
        has_begun.recv().unwrap();
        let asked = Instant::now();
        assert!(!end(runtime, Duration::from_millis(50)));
        assert!(asked.elapsed() >= Duration::from_millis(50) && ended.load(SeqCst) == 0, "{:?}", asked.elapsed());
        drop(goes_on);
        while ended.load(SeqCst) == 0 {
            assert!(asked.elapsed() < LONG, "the thread did not end");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_runtime_is_ended_on_a_thread_of_another_and_on_one_of_its_own() {
        let (other, _) = counted(1);
        let (runtime, ended) = counted(1);
        assert!(other.block_on(async move { tokio::spawn(async move { end(runtime, LONG) }).await.unwrap() }));
        assert_eq!(ended.load(SeqCst), 1);
        // On its own the end is not waited for, and comes.
        let (runtime, ended) = counted(1);
        let (given, takes) = std::sync::mpsc::channel::<Runtime>();
        let (says, said) = std::sync::mpsc::channel();
        runtime.spawn(async move { says.send(end(takes.recv().unwrap(), LONG)).unwrap() });
        let asked = Instant::now();
        given.send(runtime).unwrap();
        assert!(!said.recv_timeout(LONG).unwrap());
        while ended.load(SeqCst) == 0 {
            assert!(asked.elapsed() < LONG, "the thread did not end");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(end(other, LONG));
    }
}
