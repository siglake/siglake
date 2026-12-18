//! Room for file descriptors, made while the process has one thread.
//!
//! The kernel keeps a process's open files in a table with room for 64 to
//! begin with, and makes a larger one when that is full. In a process with
//! more than one thread, the larger table is not used until every processor
//! has been seen outside the old one, which takes tens of milliseconds, and
//! every thread that asks for a descriptor in the meantime waits for it.
//!
//! A server that opens more than fifty connections at once does exactly
//! that: a query server asked its first question of a table of 92 files
//! opens 92 connections to the store. Traced on the node, the call that got
//! descriptor 64 took 44 ms, and so did the fifteen other threads' calls
//! made while it waited; read after read on a connection already open took
//! 26 ms at the median, and the first read on each of 92 new ones 103 ms.
//! Two processes opening 46 each at the same moment did not wait at all.
//!
//! Growing the table once, at the start, before there is a second thread
//! and with nobody waiting, costs nothing: the table never shrinks.

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;

/// The most descriptors room is made for: a table of this many takes half a
/// megabyte.
const MOST: u64 = 1 << 16;

/// Make room for as many descriptors as the process may open, up to
/// [`MOST`]. To be called first thing, before any thread is started.
/// Returns the room there now is.
pub fn make_room() -> io::Result<u64> {
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: `limit` is a valid place for the kernel to write the limits to.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let room = (limit.rlim_cur as u64).min(MOST);
    if room <= 64 {
        return Ok(room);
    }
    // A copy of an open file at the last place one may be: the table grows
    // to hold it, and stays that size when the copy is closed.
    let any = File::open("/dev/null")?;
    // SAFETY: both calls take descriptors this function owns: `any`, open
    // until the end of it, and the copy the first call returns.
    unsafe {
        let last = libc::fcntl(any.as_raw_fd(), libc::F_DUPFD_CLOEXEC, (room - 1) as libc::c_int);
        if last < 0 {
            return Err(io::Error::last_os_error());
        }
        libc::close(last);
    }
    Ok(room)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_is_made_and_nothing_is_left_open() {
        let room = make_room().unwrap();
        assert!(room > 0);
        if room > 64 {
            // The place the copy was put is free again.
            // SAFETY: asking for the flags of a descriptor changes nothing.
            assert_eq!(unsafe { libc::fcntl((room - 1) as libc::c_int, libc::F_GETFD) }, -1);
        }
    }
}
