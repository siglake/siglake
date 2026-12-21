//! The reader's listener, and the one way a connection comes from it.
//!
//! What takes the reader's connections ([`super::take`]) holds a
//! [`Listening`] and not the listener inside it, which nothing outside
//! this module can reach: [`Listening::accepted`] is the only way a
//! connection leaves it. So what that function does to a connection is
//! done to every one the reader serves, and what it does where none can
//! be taken is all the reader does then.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tokio::net::{TcpListener, TcpStream};

/// How long the reader waits before it tries again where the next try
/// would fail as this one did: where a connection could not be taken
/// for want of what the next try wants as well
/// ([`siglake::descriptors::no_room`]: the connection goes on waiting to
/// be taken), and where the try before this one failed too, whatever
/// went wrong with either. A reader that tried again at once would do
/// nothing else for as long as that lasts, on one of the threads that
/// write its replies.
const PAUSE: Duration = Duration::from_millis(100);

/// How often at the most the log is told that connections cannot be
/// taken, however many tries fail.
const SAID_EVERY: Duration = Duration::from_secs(10);

/// The reader's listener.
pub(super) struct Listening {
    listener: TcpListener,
    /// Whether the last try failed, no connection having been taken
    /// since.
    failed: bool,
    /// When the log was last told that a connection could not be taken,
    /// and how many tries have failed since: tries, and not connections,
    /// since one connection that waits is tried for again and again.
    said: Option<Instant>,
    unsaid: u64,
}

impl Listening {
    /// Listening on `listen`.
    pub(super) async fn on(listen: SocketAddr) -> std::io::Result<Listening> {
        Ok(Listening { listener: TcpListener::bind(listen).await?, failed: false, said: None, unsaid: 0 })
    }

    /// Where it listens, as it was bound.
    pub(super) fn at(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// The next connection, as the reader takes every one: with
    /// `TCP_NODELAY` set, so that a part of a reply goes when it is written.
    /// Left to the kernel, a small write made while an earlier one is not yet
    /// acknowledged is held until it is, and an asker that has nothing to
    /// send may put its acknowledgement off: some 50 ms on Linux where it
    /// was measured. The end of a reply sent in parts waited so on a
    /// connection that was asked again at once, and so did the first reply
    /// on a connection of HTTP/2.
    ///
    /// A connection that could not be taken is not the reader's end: the
    /// log is told ([`Listening::not_taken`]) and the next try is made.
    /// The usual cause is a process with no descriptor left, which has
    /// some again when a connection it serves is closed. That want is
    /// the whole process's and not this function's alone: an answer under
    /// way that needs no new descriptor goes on, a question that must
    /// open a file or a connection to the store fails for the same want,
    /// and the connections not taken wait in the system's queue, neither
    /// refused nor answered, for as long as it lasts.
    ///
    /// Dropped while it waits, as it is when the reader is told to end,
    /// this loses nothing: a connection is handed over the moment it is
    /// taken, and none is held across a wait.
    pub(super) async fn accepted(&mut self) -> TcpStream {
        loop {
            match self.listener.accept().await {
                Ok((stream, _)) => {
                    self.failed = false;
                    // A connection that has gone already may refuse the
                    // option, and nothing written to it arrives either way.
                    let _ = stream.set_nodelay(true);
                    return stream;
                }
                Err(err) => {
                    let (said, pause) = self.not_taken(&err, Instant::now());
                    if let Some(said) = said {
                        eprintln!("{said}");
                    }
                    if let Some(pause) = pause {
                        tokio::time::sleep(pause).await;
                    }
                }
            }
        }
    }

    /// What the reader does about a connection that could not be taken
    /// at `now`: what it tells its log, which is nothing where it told it
    /// within [`SAID_EVERY`], and how long it waits before it tries
    /// again ([`PAUSE`]), which is not at all after what went wrong with
    /// one connection and says nothing of the next.
    ///
    /// The tries that failed while nothing was said are counted, and the
    /// count is told with the next line that is said, however much later
    /// that is: nothing is said when connections are taken again.
    ///
    /// It waits where the system says that something is wanting which
    /// the next try wants as well. And it waits where the try before
    /// this one failed too: the reader does not know every error that
    /// comes again at once (a system that forbids the call gives one of
    /// its own), and none of them is to have it try without end and
    /// without a wait. Two connections that each went wrong, one
    /// straight after the other, cost the third 100 ms for that.
    fn not_taken(&mut self, err: &std::io::Error, now: Instant) -> (Option<String>, Option<Duration>) {
        let again = std::mem::replace(&mut self.failed, true);
        let no_room = siglake::descriptors::no_room(err);
        let pause = (again || no_room).then_some(PAUSE);
        if self.said.is_some_and(|at| now.saturating_duration_since(at) < SAID_EVERY) {
            self.unsaid += 1;
            return (None, pause);
        }
        self.said = Some(now);
        let unsaid = std::mem::take(&mut self.unsaid);
        let goes_on = match pause {
            Some(pause) if no_room => format!(
                "tries again every {} ms while that lasts: the connection waits in the system's queue until then, with those that come after it, and a question under way that needs the same fails for want of it",
                pause.as_millis()
            ),
            Some(pause) => format!("tries again in {} ms, as it does where one try fails straight after another", pause.as_millis()),
            None => "waits for the next".to_string(),
        };
        let said = format!(
            "a connection could not be taken ({err}): the reader goes on, and {goes_on}; this is said once in {} s at the most, and the tries that failed since it was last said: {unsaid}",
            SAID_EVERY.as_secs()
        );
        (Some(said), pause)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn listening() -> Listening {
        Listening::on("127.0.0.1:0".parse().unwrap()).await.unwrap()
    }

    /// `TCP_NODELAY` is read back, set, from the socket of a connection
    /// taken as the reader takes its own. A socket does not bear it of
    /// itself: the asker's, which nothing set it on, is the witness.
    ///
    /// This holds the function and through it the reader: what takes the
    /// reader's connections cannot take one another way, since the
    /// listener is this module's own and [`Listening::accepted`] the one
    /// way out of it. A reader that went back to the listener's own
    /// `accept` would not be built.
    #[tokio::test]
    async fn tcp_nodelay_is_read_back_from_the_socket_of_a_connection_the_reader_took() {
        let mut listening = listening().await;
        let asker = TcpStream::connect(listening.at().unwrap()).await.unwrap();
        let stream = listening.accepted().await;
        assert_eq!(stream.peer_addr().unwrap(), asker.local_addr().unwrap());
        assert!(stream.nodelay().unwrap(), "a connection the reader took does not bear TCP_NODELAY");
        assert!(!asker.nodelay().unwrap(), "a socket bears TCP_NODELAY unasked here, and this test shows nothing");
    }

    /// The reader waits before its next try where that try would fail for
    /// the same want, and where the try before failed too; and nowhere
    /// else: what went wrong with one connection says nothing of the
    /// next.
    #[tokio::test]
    async fn the_reader_waits_before_it_tries_again_only_where_the_next_try_would_fail_as_well() {
        let mut listening = listening().await;
        let now = Instant::now();
        // Each of these as the first to fail since a connection was taken.
        for code in siglake::descriptors::NO_ROOM {
            let err = std::io::Error::from_raw_os_error(code);
            listening.failed = false;
            assert_eq!(listening.not_taken(&err, now).1, Some(PAUSE), "{err}");
        }
        let kinds = [std::io::ErrorKind::ConnectionAborted, std::io::ErrorKind::ConnectionReset, std::io::ErrorKind::Interrupted, std::io::ErrorKind::PermissionDenied];
        for kind in kinds {
            listening.failed = false;
            assert_eq!(listening.not_taken(&std::io::Error::from(kind), now).1, None, "{kind:?}");
        }
        // The same straight after another that failed: waited after,
        // whatever went wrong with either, for as long as they go on.
        for kind in kinds {
            assert_eq!(listening.not_taken(&std::io::Error::from(kind), now).1, Some(PAUSE), "{kind:?} after another");
        }
        // A connection taken, as the reader takes one, and the next that
        // fails is the first again.
        let asker = TcpStream::connect(listening.at().unwrap()).await.unwrap();
        drop(listening.accepted().await);
        drop(asker);
        assert_eq!(listening.not_taken(&std::io::Error::from(kinds[0]), now).1, None);
        assert!(!PAUSE.is_zero() && PAUSE <= Duration::from_secs(1));
    }

    /// The log is told of the first connection that could not be taken,
    /// with why and what the reader does; then of none for a while,
    /// however many tries fail; and then of the next with how many went
    /// unsaid, which are counted anew from each line that is said. Each
    /// count is looked for at the line's end, where it stands alone: a
    /// count that was never begun anew would say 101 where 1 is due.
    #[tokio::test]
    async fn that_connections_cannot_be_taken_is_said_once_a_while_and_not_once_for_each() {
        let mut listening = listening().await;
        let none_left = std::io::Error::from_raw_os_error(siglake::descriptors::NO_ROOM[0]);
        let began = Instant::now();
        let (first, pause) = listening.not_taken(&none_left, began);
        let first = first.expect("the first is said");
        assert!(first.contains(&none_left.to_string()) && first.contains("the reader goes on") && first.contains("waits in the system's queue") && first.ends_with("since it was last said: 0"), "{first}");
        assert_eq!(pause, Some(PAUSE));
        // A try each pause for the rest of the while: none of them said,
        // each of them waited after.
        let tries = (SAID_EVERY.as_millis() / PAUSE.as_millis()) as u32 - 1;
        for n in 1..=tries {
            assert_eq!(listening.not_taken(&none_left, began + PAUSE * n), (None, Some(PAUSE)), "try {n}");
        }
        // One of another kind among them is counted with them.
        let gone = std::io::Error::from(std::io::ErrorKind::ConnectionAborted);
        assert_eq!(listening.not_taken(&gone, began + PAUSE * tries), (None, Some(PAUSE)));
        let (again, _) = listening.not_taken(&none_left, began + SAID_EVERY);
        let again = again.expect("said again when the while is over");
        assert!(again.ends_with(&format!("since it was last said: {}", tries + 1)), "{again}");
        // And the count begins anew.
        assert_eq!(listening.not_taken(&none_left, began + SAID_EVERY + PAUSE).0, None);
        // A connection was taken meanwhile, and one then went wrong alone.
        listening.failed = false;
        let (third, _) = listening.not_taken(&gone, began + SAID_EVERY * 2);
        let third = third.expect("said a third time");
        assert!(third.ends_with("since it was last said: 1") && third.contains("waits for the next") && third.contains(&gone.to_string()), "{third}");
        // And one that fails straight after it, of whatever kind, is
        // said, when its while has come, with the wait that follows it.
        let (fourth, pause) = listening.not_taken(&gone, began + SAID_EVERY * 3);
        let fourth = fourth.expect("said a fourth time");
        assert!(fourth.contains(&format!("tries again in {} ms", PAUSE.as_millis())) && !fourth.contains("queue") && fourth.ends_with("since it was last said: 0"), "{fourth}");
        assert_eq!(pause, Some(PAUSE));
    }
}
