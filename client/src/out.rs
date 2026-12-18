//! Where an answer goes: standard output, a file that is there only once
//! the answer is whole, or what is at a name and is no file to replace.

use std::hash::{BuildHasher, Hasher};
use std::io::{BufWriter, IsTerminal, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use crate::failure::{Failure, Kind};
use crate::render::ForTerminal;

enum To {
    /// Standard output, and where it is a terminal what its text passes
    /// through on the way: the text is a reader's, and of what tables hold.
    Stdout(BufWriter<std::io::Stdout>, Option<ForTerminal>),
    /// What is at the name is no file: a device, a pipe, another program's
    /// input. It is written to as the answer arrives and is never replaced.
    Through(BufWriter<std::fs::File>, Option<ForTerminal>),
    /// Written beside its name and renamed at the end: a reply that ends
    /// short leaves no file that looks like an answer.
    File { file: Option<BufWriter<std::fs::File>>, beside: PathBuf, target: PathBuf },
}

pub struct Sink {
    to: To,
    /// The name as it was given, for what is said of it.
    named: PathBuf,
    /// Bytes written so far.
    pub wrote: u64,
}

/// Under these nothing is a file to put another in the place of, whatever
/// it looks like: `/dev/stdout` is a link to where standard output goes,
/// which may well be a file, and the link is not the client's to replace.
fn never_replaced(path: &Path) -> bool {
    (path.starts_with("/dev") && !path.starts_with("/dev/shm")) || path.starts_with("/proc")
}

/// The name a link leads to, and the name itself when it is no link. The
/// answer is written where the link leads: the link stays.
fn through_links(path: &Path) -> std::io::Result<PathBuf> {
    let mut path = path.to_path_buf();
    for _ in 0..32 {
        match std::fs::symlink_metadata(&path) {
            Ok(there) if there.file_type().is_symlink() => {
                let leads_to = std::fs::read_link(&path)?;
                path = match path.parent() {
                    Some(parent) => parent.join(leads_to),
                    None => leads_to,
                };
            }
            _ => return Ok(path),
        }
    }
    Err(std::io::Error::other("a link leads to a link without end"))
}

/// Sixteen digits nobody can tell beforehand: a name made of them is no
/// name another user of the directory can have put there to be written to.
fn unguessable() -> String {
    let mut bytes = [0u8; 8];
    if std::fs::File::open("/dev/urandom").and_then(|mut random| random.read_exact(&mut bytes)).is_err() {
        // Keyed anew by the system for each process.
        bytes = std::collections::hash_map::RandomState::new().build_hasher().finish().to_be_bytes();
    }
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

impl Sink {
    /// Standard output. On a terminal a person reads it: what is written
    /// keeps its lines, and whatever else in it a terminal would act on or
    /// hide is shown as its escape. Anywhere else the bytes are passed as
    /// they are.
    pub fn stdout() -> Sink {
        Sink::stdout_as(std::io::stdout().is_terminal())
    }

    pub fn stdout_as(terminal: bool) -> Sink {
        Sink { to: To::Stdout(BufWriter::with_capacity(64 * 1024, std::io::stdout()), terminal.then(ForTerminal::default)), named: PathBuf::new(), wrote: 0 }
    }

    /// A file by its name. The answer is written beside the name and takes
    /// the name when it is whole, with the mode of the file that was there.
    /// What is at the name and is no file is written to as it is.
    pub fn file(path: &Path) -> Result<Sink, Failure> {
        let cannot = |err: std::io::Error| Failure::new(Kind::Output, format!("could not write {}: {err}", path.display()));
        if path.file_name().is_none() {
            return Err(Failure::usage(format!("{} is not a file's name", path.display())));
        }
        let there = std::fs::metadata(path);
        if there.as_ref().is_ok_and(|there| there.is_dir()) {
            return Err(Failure::new(Kind::Output, format!("{} is a directory", path.display())));
        }
        if never_replaced(path) || there.as_ref().is_ok_and(|there| !there.is_file()) {
            return Sink::through(path);
        }
        let target = through_links(path).map_err(cannot)?;
        if never_replaced(&target) {
            return Sink::through(path);
        }
        let name = target.file_name().ok_or_else(|| Failure::usage(format!("{} is not a file's name", path.display())))?.to_string_lossy().into_owned();
        // No permission of a set-user kind is carried over: the answer is data.
        let mode = std::fs::metadata(&target).ok().map(|there| there.permissions().mode() & 0o777);
        let mut tried = 0;
        let (file, beside) = loop {
            let beside = target.with_file_name(format!(".{name}.{}.part", unguessable()));
            // A name that is there is never written to, whoever put it
            // there and whatever it leads to. The part is never open to
            // more than the answer will be: the mode is given at its making.
            match std::fs::OpenOptions::new().write(true).create_new(true).mode(mode.unwrap_or(0o666)).open(&beside) {
                Ok(file) => break (file, beside),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists && tried < 16 => tried += 1,
                Err(err) => return Err(Failure::new(Kind::Output, format!("could not write beside {}: {err}", path.display()))),
            }
        };
        if let Some(mode) = mode {
            // And made exactly the mode of the file that is there, of which
            // the process's own mask may have taken a part at the making.
            if let Err(err) = file.set_permissions(std::fs::Permissions::from_mode(mode)) {
                let _ = std::fs::remove_file(&beside);
                return Err(cannot(err));
            }
        }
        Ok(Sink { to: To::File { file: Some(BufWriter::with_capacity(256 * 1024, file)), beside, target }, named: path.to_path_buf(), wrote: 0 })
    }

    fn through(path: &Path) -> Result<Sink, Failure> {
        // At its end, where it has one: a file that standard output was
        // sent to is reached by /dev/stdout too, and is added to as
        // standard output would be. Nothing is made that is not there.
        let file = std::fs::OpenOptions::new().append(true).open(path).map_err(|err| Failure::new(Kind::Output, format!("could not write {}: {err}", path.display())))?;
        let shown = file.is_terminal().then(ForTerminal::default);
        Ok(Sink { to: To::Through(BufWriter::with_capacity(64 * 1024, file), shown), named: path.to_path_buf(), wrote: 0 })
    }

    /// Not standard output: a name was given.
    pub fn is_file(&self) -> bool {
        !matches!(self.to, To::Stdout(..))
    }

    fn wrong(&self, err: std::io::Error) -> Failure {
        match &self.to {
            To::Stdout(..) | To::Through(..) if err.kind() == std::io::ErrorKind::BrokenPipe => Failure::closed(),
            To::Stdout(..) => Failure::new(Kind::Output, format!("could not write to standard output: {err}")),
            To::Through(..) | To::File { .. } => Failure::new(Kind::Output, format!("could not write {}: {err}", self.named.display())),
        }
    }

    pub fn write(&mut self, bytes: &[u8]) -> Result<(), Failure> {
        let written = match &mut self.to {
            To::Stdout(out, None) => out.write_all(bytes),
            To::Through(out, None) => out.write_all(bytes),
            To::Stdout(_, Some(shown)) | To::Through(_, Some(shown)) => {
                let mut text = Vec::with_capacity(bytes.len());
                shown.feed(bytes, &mut text);
                match &mut self.to {
                    To::Stdout(out, _) => out.write_all(&text),
                    To::Through(out, _) => out.write_all(&text),
                    To::File { .. } => Ok(()),
                }
            }
            To::File { file, .. } => file.as_mut().expect("a file not yet finished").write_all(bytes),
        };
        self.wrote += bytes.len() as u64;
        written.map_err(|err| self.wrong(err))
    }

    pub fn flush(&mut self) -> Result<(), Failure> {
        let flushed = match &mut self.to {
            To::Stdout(out, _) => out.flush(),
            To::Through(out, _) => out.flush(),
            To::File { file, .. } => file.as_mut().expect("a file not yet finished").flush(),
        };
        flushed.map_err(|err| self.wrong(err))
    }

    /// The answer is whole: standard output is flushed, a file takes its name.
    pub fn finish(mut self) -> Result<(), Failure> {
        let mut text = Vec::new();
        let last = match &mut self.to {
            To::Stdout(out, Some(shown)) => {
                shown.finish(&mut text);
                out.write_all(&text)
            }
            To::Through(out, Some(shown)) => {
                shown.finish(&mut text);
                out.write_all(&text)
            }
            _ => Ok(()),
        };
        if let Err(err) = last {
            return Err(self.wrong(err));
        }
        self.flush()?;
        if let To::File { file, beside, target } = &mut self.to {
            let done = file.take().expect("a file not yet finished").into_inner().map_err(|err| err.into_error()).and_then(|file| file.sync_all()).and_then(|()| std::fs::rename(&*beside, &*target));
            if let Err(err) = done {
                let _ = std::fs::remove_file(&*beside);
                return Err(Failure::new(Kind::Output, format!("could not write {}: {err}", self.named.display())));
            }
        }
        Ok(())
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        // Not finished: what was written of the file is taken away.
        if let To::File { file, beside, .. } = &mut self.to {
            if file.take().is_some() {
                let _ = std::fs::remove_file(&*beside);
            }
        }
    }
}

/// The signals that end a command, heard while an answer is on its way to
/// a file: what was written beside the file's name is taken away before
/// the command ends, as it is when the answer fails.
pub struct Stops(tokio::sync::mpsc::UnboundedReceiver<i32>);

impl Stops {
    /// Hear them from here on. `None` where they cannot be heard: the
    /// command is then ended by them as any is.
    pub fn watch() -> Option<Stops> {
        use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};
        let mut signals = signal_hook::iterator::Signals::new([SIGHUP, SIGINT, SIGTERM]).ok()?;
        let (said, heard) = tokio::sync::mpsc::unbounded_channel();
        let spawned = std::thread::Builder::new().name("signals".into()).spawn(move || {
            for signal in signals.forever() {
                if said.send(signal).is_err() {
                    break;
                }
            }
        });
        spawned.ok().map(|_| Stops(heard))
    }

    /// The next of them.
    pub async fn next(&mut self) -> i32 {
        match self.0.recv().await {
            Some(signal) => signal,
            None => std::future::pending().await,
        }
    }
}

/// End as the signal ends a command that does not hear it, so that what
/// started this one sees it ended by the signal and not by itself.
pub fn ended_by(signal: i32) -> ! {
    let _ = signal_hook::low_level::emulate_default_handler(signal);
    std::process::exit(128 + signal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_there_only_when_whole() {
        let dir = std::env::temp_dir().join(format!("siglake-client-sink-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("answer.csv");
        std::fs::write(&path, "an older answer").unwrap();

        let mut cut = Sink::file(&path).unwrap();
        cut.write(b"a,b\n1,2\n").unwrap();
        drop(cut);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "an older answer", "an answer that did not end leaves what was there");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1, "and nothing beside it");

        let mut whole = Sink::file(&path).unwrap();
        whole.write(b"a,b\n1,2\n").unwrap();
        assert_eq!(whole.wrote, 8);
        whole.finish().unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "a,b\n1,2\n");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);

        assert_eq!(Sink::file(&dir.join("no").join("such").join("dir.csv")).err().unwrap().kind, Kind::Output);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
