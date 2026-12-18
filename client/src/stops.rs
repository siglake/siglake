//! The signals that end a command, heard where something is to be put
//! right before it ends: a part of a file taken away, a terminal's echo
//! put back. Heard by one thread for the whole process, from the first
//! time something asks to be; where nothing asks, a signal ends a command
//! as it ends any.

use std::sync::{Mutex, MutexGuard, OnceLock};

use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

/// What is done before the command ends by a signal, wherever it stands.
static PUT_BACK: Mutex<Option<Box<dyn Fn() + Send>>> = Mutex::new(None);
/// Who is told of a signal, to end the command itself when it has put
/// things right, in place of the command ending at once.
static TOLD: Mutex<Option<UnboundedSender<i32>>> = Mutex::new(None);
static HEARING: OnceLock<bool> = OnceLock::new();

fn held<T>(of: &'static Mutex<T>) -> MutexGuard<'static, T> {
    of.lock().unwrap_or_else(|held| held.into_inner())
}

/// Hear the signals from here on, if they are not heard yet. False where
/// they cannot be: a command is then ended by them as any is.
fn hearing() -> bool {
    *HEARING.get_or_init(|| {
        use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
        let Ok(mut signals) = signal_hook::iterator::Signals::new([SIGHUP, SIGINT, SIGTERM]) else { return false };
        let spawned = std::thread::Builder::new().name("signals".into()).spawn(move || {
            for signal in signals.forever() {
                if let Some(put_back) = held(&PUT_BACK).as_ref() {
                    put_back();
                }
                // Told once: a second signal ends the command, whatever
                // the one that was told of the first is doing.
                let told = held(&TOLD).take();
                if !told.is_some_and(|told| told.send(signal).is_ok()) {
                    ended_by(signal);
                }
            }
        });
        spawned.is_ok()
    })
}

/// The signals that end a command, given to the one who watches in place
/// of ending it: for a command with something to take away first.
pub struct Stops(UnboundedReceiver<i32>);

impl Stops {
    /// Be told of them from here on, until this is dropped. `None` where
    /// they cannot be heard.
    pub fn watch() -> Option<Stops> {
        if !hearing() {
            return None;
        }
        let (told, heard) = unbounded_channel();
        *held(&TOLD) = Some(told);
        Some(Stops(heard))
    }

    /// The next of them.
    pub async fn next(&mut self) -> i32 {
        match self.0.recv().await {
            Some(signal) => signal,
            None => std::future::pending().await,
        }
    }
}

impl Drop for Stops {
    fn drop(&mut self) {
        held(&TOLD).take();
    }
}

/// While this lives, `put_back` is done before the command ends by a signal.
pub struct PutBack(());

/// Do `put_back` before the command ends by a signal, for as long as what
/// is returned lives. `None` where signals cannot be heard.
pub fn before_ending(put_back: impl Fn() + Send + 'static) -> Option<PutBack> {
    if !hearing() {
        return None;
    }
    *held(&PUT_BACK) = Some(Box::new(put_back));
    Some(PutBack(()))
}

impl Drop for PutBack {
    fn drop(&mut self) {
        held(&PUT_BACK).take();
    }
}

/// End as the signal ends a command that does not hear it, so that what
/// started this one sees it ended by the signal and not by itself.
pub fn ended_by(signal: i32) -> ! {
    let _ = signal_hook::low_level::emulate_default_handler(signal);
    std::process::exit(128 + signal)
}
