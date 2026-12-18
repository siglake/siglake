//! Where an answer goes: standard output, or a file that is there only once
//! the answer is whole.

use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use crate::failure::{Failure, Kind};

enum To {
    Stdout(BufWriter<std::io::Stdout>),
    /// Written beside its name and renamed at the end: a reply that ends
    /// short leaves no file that looks like an answer.
    File { file: Option<BufWriter<std::fs::File>>, beside: PathBuf, path: PathBuf },
}

pub struct Sink {
    to: To,
    /// Bytes written so far.
    pub wrote: u64,
}

impl Sink {
    pub fn stdout() -> Sink {
        Sink { to: To::Stdout(BufWriter::with_capacity(64 * 1024, std::io::stdout())), wrote: 0 }
    }

    pub fn file(path: &Path) -> Result<Sink, Failure> {
        let name = path.file_name().ok_or_else(|| Failure::usage(format!("{} is not a file's name", path.display())))?;
        let beside = path.with_file_name(format!(".{}.{}.part", name.to_string_lossy(), std::process::id()));
        let file = std::fs::File::create(&beside).map_err(|err| Failure::new(Kind::Output, format!("could not write beside {}: {err}", path.display())))?;
        Ok(Sink { to: To::File { file: Some(BufWriter::with_capacity(256 * 1024, file)), beside, path: path.to_path_buf() }, wrote: 0 })
    }

    pub fn is_file(&self) -> bool {
        matches!(self.to, To::File { .. })
    }

    fn wrong(&self, err: std::io::Error) -> Failure {
        match &self.to {
            To::Stdout(_) if err.kind() == std::io::ErrorKind::BrokenPipe => Failure::closed(),
            To::Stdout(_) => Failure::new(Kind::Output, format!("could not write to standard output: {err}")),
            To::File { path, .. } => Failure::new(Kind::Output, format!("could not write {}: {err}", path.display())),
        }
    }

    pub fn write(&mut self, bytes: &[u8]) -> Result<(), Failure> {
        let written = match &mut self.to {
            To::Stdout(out) => out.write_all(bytes),
            To::File { file, .. } => file.as_mut().expect("a file not yet finished").write_all(bytes),
        };
        self.wrote += bytes.len() as u64;
        written.map_err(|err| self.wrong(err))
    }

    pub fn flush(&mut self) -> Result<(), Failure> {
        let flushed = match &mut self.to {
            To::Stdout(out) => out.flush(),
            To::File { file, .. } => file.as_mut().expect("a file not yet finished").flush(),
        };
        flushed.map_err(|err| self.wrong(err))
    }

    /// The answer is whole: standard output is flushed, a file takes its name.
    pub fn finish(mut self) -> Result<(), Failure> {
        self.flush()?;
        if let To::File { file, beside, path } = &mut self.to {
            let done = file.take().expect("a file not yet finished").into_inner().map_err(|err| err.into_error()).and_then(|file| file.sync_all()).and_then(|()| std::fs::rename(&*beside, &*path));
            if let Err(err) = done {
                let _ = std::fs::remove_file(&*beside);
                return Err(Failure::new(Kind::Output, format!("could not write {}: {err}", path.display())));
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
