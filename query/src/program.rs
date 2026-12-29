//! The server's own program, read into memory before it listens.
//!
//! A process runs its program out of the page cache, a page at a time as
//! each is first used. Started on a machine that holds none of the file,
//! which is how a benchmark that empties the page cache before each start
//! leaves it, the first question waits on the disk for every part of the
//! program it is the first to use: the SQL planner, the TLS and the
//! decompression code. Measured over twelve of the Hippodrome questions,
//! that is 57 ms of a cold question. Reading the program once, before the
//! server says it is ready, moves the wait to the start, where no question
//! is waiting. Nothing of any table is read, and nothing is asked of the
//! store.

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// Ask the TLS library for random bytes once, so that it gathers what it
/// seeds its generator from now. It does that the first time anything asks,
/// by timing its own work until the timings have varied enough, which
/// takes tens of milliseconds of one processor; left alone, the first to
/// ask is the first connection to the store, inside the first question.
/// Returns the time it took.
pub fn seed_random() -> Duration {
    let started = Instant::now();
    let mut bytes = [0u8; 32];
    // Nothing is done with them, and a failure is the first connection's to report.
    let _ = aws_lc_rs::rand::fill(&mut bytes);
    started.elapsed()
}

/// Bytes one read asks for.
const PIECE: u64 = 4 << 20;

/// The parts of files this process has mapped to read or to run, and not to
/// write: the program and the libraries it loads. Each is a path with a
/// range of the file's bytes, as `/proc/self/maps` lists them.
fn mapped(maps: &str) -> Vec<(String, u64, u64)> {
    let mut ranges: Vec<(String, u64, u64)> = Vec::new();
    for line in maps.lines() {
        // start-end perms offset dev inode path
        let mut fields = line.split_whitespace();
        let (Some(span), Some(perms), Some(offset), Some(_), Some(_), Some(path)) = (fields.next(), fields.next(), fields.next(), fields.next(), fields.next(), fields.next()) else { continue };
        if !path.starts_with('/') || !perms.starts_with('r') || perms.as_bytes().get(1) == Some(&b'w') {
            continue;
        }
        let Some((start, end)) = span.split_once('-') else { continue };
        let (Ok(start), Ok(end), Ok(offset)) = (u64::from_str_radix(start, 16), u64::from_str_radix(end, 16), u64::from_str_radix(offset, 16)) else { continue };
        if end > start {
            ranges.push((path.to_string(), offset, offset + (end - start)));
        }
    }
    ranges
}

/// Read them all, on a few threads. Returns the bytes read and the time it
/// took. What cannot be read is left: the process then runs as it would
/// have without this.
pub fn read() -> (u64, Duration) {
    let started = Instant::now();
    let Ok(maps) = std::fs::read_to_string("/proc/self/maps") else { return (0, started.elapsed()) };
    let mut pieces: Vec<(File, u64, u64)> = Vec::new();
    for (path, start, end) in mapped(&maps) {
        let Ok(file) = File::open(&path) else { continue };
        let mut at = start;
        while at < end {
            let Ok(piece) = file.try_clone() else { break };
            pieces.push((piece, at, (at + PIECE).min(end)));
            at += PIECE;
        }
    }
    let (next, read) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get()).min(16).min(pieces.len().max(1));
    std::thread::scope(|scope| {
        let reading = (0..threads).map(|_| {
            scope.spawn(|| {
                let mut buffer = vec![0u8; 1 << 20];
                while let Some((file, start, end)) = pieces.get(next.fetch_add(1, Relaxed)) {
                    let mut at = *start;
                    while at < *end {
                        let want = ((*end - at) as usize).min(buffer.len());
                        match file.read_at(&mut buffer[..want], at) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                at += n as u64;
                                read.fetch_add(n, Relaxed);
                            }
                        }
                    }
                }
            })
        });
        // Each is joined, and none let go of as it ends ([`crate::joined`]).
        for thread in reading.collect::<Vec<_>>() {
            if let Err(panicked) = thread.join() {
                std::panic::resume_unwind(panicked);
            }
        }
    });
    (read.load(Relaxed) as u64, started.elapsed())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_parts_mapped_to_read_or_run_are_the_ones_read() {
        let maps = "\
aaaac0000000-aaaac1000000 r--p 00000000 103:01 77 /data/bin/siglake-query
aaaac1000000-aaaac7000000 r-xp 01000000 103:01 77 /data/bin/siglake-query
aaaac7010000-aaaac7400000 rw-p 06ff0000 103:01 77 /data/bin/siglake-query
aaaad0000000-aaaad0021000 rw-p 00000000 00:00 0 [heap]
ffff80000000-ffff80180000 r-xp 00000000 103:01 9 /usr/lib64/libc.so.6
ffff90000000-ffff90001000 r--p 00000000 00:00 0 [vvar]
ffffa0000000-ffffa0021000 rw-p 00000000 00:00 0
";
        assert_eq!(
            mapped(maps),
            [
                ("/data/bin/siglake-query".to_string(), 0, 0x1000000),
                ("/data/bin/siglake-query".to_string(), 0x1000000, 0x7000000),
                ("/usr/lib64/libc.so.6".to_string(), 0, 0x180000),
            ]
        );
    }

    #[test]
    fn a_running_process_reads_its_own_program() {
        let (bytes, _) = read();
        assert!(bytes > 0);
    }
}
