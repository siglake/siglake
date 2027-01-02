//! Request-body compression as it arrives on the wire.

use std::cell::RefCell;

use bytes::Bytes;

pub use crate::payload_file::Encoding;

/// Why a body could not be decompressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InflateError {
    Corrupt,
    TooLarge,
}

/// libdeflate's decompressor of gzip members, by its own interface: the
/// crate `libdeflater` does not say how much of a body a member was, and a
/// body may be several.
struct Gunzip(std::ptr::NonNull<libdeflate_sys::libdeflate_decompressor>);

/// Why a gzip member was not decompressed.
enum Unread {
    Corrupt,
    /// It holds more than there was room for.
    NoRoom,
}

impl Gunzip {
    fn new() -> Gunzip {
        // SAFETY: it takes nothing, and gives null where there is no memory.
        Gunzip(std::ptr::NonNull::new(unsafe { libdeflate_sys::libdeflate_alloc_decompressor() }).expect("a gzip decompressor"))
    }

    /// Decompress the member that `body` begins with into the front of
    /// `out`: the bytes of the body it is, and the bytes it holds.
    fn member(&mut self, body: &[u8], out: &mut [u8]) -> Result<(usize, usize), Unread> {
        let (mut read, mut wrote) = (0, 0);
        // SAFETY: the decompressor is this value's own until it is dropped,
        // and each pointer is of a slice, or a number, that outlives the
        // call and is as long as is said.
        let came = unsafe {
            libdeflate_sys::libdeflate_gzip_decompress_ex(self.0.as_ptr(), body.as_ptr().cast(), body.len(), out.as_mut_ptr().cast(), out.len(), &mut read, &mut wrote)
        };
        match came {
            libdeflate_sys::libdeflate_result_LIBDEFLATE_SUCCESS => Ok((read, wrote)),
            libdeflate_sys::libdeflate_result_LIBDEFLATE_INSUFFICIENT_SPACE => Err(Unread::NoRoom),
            _ => Err(Unread::Corrupt),
        }
    }
}

impl Drop for Gunzip {
    fn drop(&mut self) {
        // SAFETY: it was allocated by `new`, and nothing uses it after this.
        unsafe { libdeflate_sys::libdeflate_free_decompressor(self.0.as_ptr()) }
    }
}

thread_local! {
    static INFLATE: RefCell<Gunzip> = RefCell::new(Gunzip::new());
    static UNZSTD: RefCell<zstd::bulk::Decompressor<'static>> =
        RefCell::new(zstd::bulk::Decompressor::new().expect("zstd context"));
}

/// The encoding named by a `Content-Encoding` or `grpc-encoding` value.
pub fn encoding_named(name: Option<&str>) -> Option<Encoding> {
    match name {
        None | Some("") | Some("identity") => Some(Encoding::Identity),
        Some("gzip") => Some(Encoding::Gzip),
        Some("zstd") => Some(Encoding::Zstd),
        Some(_) => None,
    }
}

/// Decompress one request body, refusing anything that would exceed `limit`
/// bytes. An identity body is returned as it is.
pub fn inflate(encoding: Encoding, body: Bytes, limit: usize) -> Result<Bytes, InflateError> {
    inflate_asking(encoding, body, limit, &mut false)
}

/// [`inflate`], which says whether the body was `several` gzip members.
pub fn inflate_asking(encoding: Encoding, body: Bytes, limit: usize, several: &mut bool) -> Result<Bytes, InflateError> {
    match encoding {
        Encoding::Identity => Ok(body),
        Encoding::Gzip => {
            // A gzip member ends with its uncompressed size, so the output can
            // be allocated exactly and inflated in one call. A body may be
            // several members one after another, as `cat a.gz b.gz` is: then
            // this is the size of the last.
            if body.len() < 18 {
                return Err(InflateError::Corrupt);
            }
            let size = u32::from_le_bytes(body[body.len() - 4..].try_into().unwrap()) as usize;
            // Where those bytes say more than `limit` nothing is allocated
            // by them, and they may be no member's size at all: a body that
            // is not gzip, or a member cut short, ends in whatever it ends
            // in. What the body is, is known by decompressing it, which
            // goes no further than `limit`.
            if size > limit {
                *several = true;
                return gunzip_members(&body, limit, Members::Every, &mut 0);
            }
            let mut out = vec![0u8; size];
            match INFLATE.with(|d| d.borrow_mut().member(&body, &mut out)) {
                Ok((read, wrote)) if read == body.len() => {
                    out.truncate(wrote);
                    Ok(Bytes::from(out))
                }
                Err(Unread::Corrupt) => Err(InflateError::Corrupt),
                _ => {
                    drop(out);
                    *several = true;
                    gunzip_members(&body, limit, Members::Every, &mut 0)
                }
            }
        }
        Encoding::Zstd => {
            let size = match zstd::zstd_safe::get_frame_content_size(&body) {
                Ok(Some(size)) if !several_frames(&body) => usize::try_from(size).map_err(|_| InflateError::TooLarge)?,
                // A streamed frame carries no size, and the first of
                // several says its own.
                _ => return unzstd_stream(&body, limit),
            };
            if size > limit {
                return Err(InflateError::TooLarge);
            }
            let out = UNZSTD.with(|d| d.borrow_mut().decompress(&body, size)).map_err(|_| InflateError::Corrupt)?;
            Ok(Bytes::from(out))
        }
    }
}

/// [`inflate`] for a body read back from a file, which may say of itself
/// what no sender's request did: nothing the body says sizes an allocation
/// beyond what its own bytes could hold or `limit`, whichever is less, and
/// an allocation that cannot be made is an error here and not the end of
/// the process. A gzip member's last four bytes are held to what a deflate
/// stream of the body's length can grow to (1032 times its length, and no
/// further); the room a zstd frame's header asks for is asked of the
/// allocator in a way that can be refused, and is touched only as far as
/// the frame decompresses; and a zstd frame that says nothing of its size,
/// or several one after another, grow piece by piece, each asked for in the
/// same way ([`unzstd_stream_back`]), as several gzip members do
/// ([`gunzip_members`]).
///
/// Where what follows a gzip member is none, the members before it are the
/// body, and the bytes from there on are given beside it where they begin as
/// a member does: 1.0.1 and earlier passed over what followed the first, and
/// answered for it. A sender's body is refused for such bytes ([`inflate`]).
pub fn inflate_back(encoding: Encoding, body: Bytes, limit: usize) -> Result<Bytes, InflateError> {
    inflate_back_made(encoding, body, limit, &mut 0).map(|(out, _)| out)
}

/// [`inflate_back`], which adds to `made` the bytes it made of the body in
/// the asking, whatever came of it: what a body holds decompressed where
/// it reads back; and what a zstd frame that says nothing of its size was
/// decompressed to before it broke off or passed `limit`, which is no
/// further than a byte past `limit`. Nothing where the body is refused by
/// what it says of itself, before any of it is decompressed. An identity
/// body is its own length, where it is within `limit`.
///
/// One count is of what the body says and not of what was made: a body
/// that says what it holds, within `limit`, and does not decompress adds
/// what it says. That is as far as it was decompressed at the most, and
/// it may be much more than was made, since a frame that breaks does not
/// say how far it got: the beginning of a zstd frame that says 1 GiB,
/// with nothing behind it, adds 1 GiB, and nothing was made of it. (The
/// room for a gzip member is filled before it is decompressed into; a
/// zstd frame's is asked for and touched as far as the frame goes.) And a
/// body of several gzip members adds the room they were given
/// ([`gunzip_members`]).
pub fn inflate_back_made(encoding: Encoding, body: Bytes, limit: usize, made: &mut usize) -> Result<(Bytes, usize), InflateError> {
    let members = |made: &mut usize| {
        let mut taken = 0;
        let out = gunzip(&body, limit, Members::Before, made, &mut taken)?;
        Ok((out, if body[taken..].starts_with(&[0x1f, 0x8b]) { body.len() - taken } else { 0 }))
    };
    match encoding {
        Encoding::Identity => {
            if body.len() > limit {
                return Err(InflateError::TooLarge);
            }
            *made += body.len();
            Ok((body, 0))
        }
        Encoding::Gzip => {
            if body.len() < 18 {
                return Err(InflateError::Corrupt);
            }
            let size = u32::from_le_bytes(body[body.len() - 4..].try_into().unwrap()) as usize;
            // More than its bytes could hold: they end in something else.
            if size > held_at_most(&body) {
                return members(made);
            }
            if size > limit {
                return Err(InflateError::TooLarge);
            }
            let mut out: Vec<u8> = Vec::new();
            out.try_reserve_exact(size).map_err(|_| InflateError::TooLarge)?;
            *made += size;
            out.resize(size, 0);
            match INFLATE.with(|d| d.borrow_mut().member(&body, &mut out)) {
                Ok((read, wrote)) if read == body.len() => {
                    out.truncate(wrote);
                    Ok((Bytes::from(out), 0))
                }
                Err(Unread::Corrupt) => Err(InflateError::Corrupt),
                _ => {
                    drop(out);
                    *made -= size;
                    members(made)
                }
            }
        }
        Encoding::Zstd => {
            let size = match zstd::zstd_safe::get_frame_content_size(&body) {
                Ok(Some(size)) if !several_frames(&body) => usize::try_from(size).map_err(|_| InflateError::TooLarge)?,
                _ => return unzstd_stream_back(&body, limit, made).map(|out| (out, 0)),
            };
            if size > limit {
                return Err(InflateError::TooLarge);
            }
            let mut out: Vec<u8> = Vec::new();
            out.try_reserve_exact(size).map_err(|_| InflateError::TooLarge)?;
            *made += size;
            UNZSTD.with(|d| d.borrow_mut().decompress_to_buffer(&body[..], &mut out)).map_err(|_| InflateError::Corrupt)?;
            Ok((Bytes::from(out), 0))
        }
    }
}

/// What is taken of a gzip body that may be several members.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Members {
    /// All of it: bytes that are no member refuse it.
    Every,
    /// The members before the first bytes that are none.
    Before,
    /// The first.
    First,
}

/// The most a gzip body can hold: a deflate stream grows to 1032 times its
/// length and no further.
pub(crate) fn held_at_most(body: &[u8]) -> usize {
    body.len().saturating_mul(1032).saturating_add(64)
}

/// The first gzip member of `body`, where more follows it: what 1.0.1 and
/// earlier took of a body of several, and answered for; and how many bytes of
/// the body come after it. `None` where the body is no gzip, one member and nothing else, or begins with none.
/// `limit` and `made` as in [`inflate_back_made`].
pub fn first_member_back(encoding: Encoding, body: &Bytes, limit: usize, made: &mut usize) -> Option<(Bytes, usize)> {
    if encoding != Encoding::Gzip {
        return None;
    }
    let mut taken = 0;
    let first = gunzip(body, limit.min(held_at_most(body)), Members::First, made, &mut taken).ok()?;
    (taken < body.len()).then_some((first, body.len() - taken))
}

/// Decompress the gzip members of `body` one after another, as whoever
/// reads a gzip file does, as many as `members` says. How much a member
/// holds is known when it has been decompressed, so one there is no room for
/// is decompressed again into twice as much, up to `limit` bytes for all of
/// them. The room is asked of the allocator in a way that can be refused,
/// and is what `made` is told: `limit` at the most, and where they hold less
/// no more than twice that, or four times the body.
fn gunzip_members(body: &[u8], limit: usize, members: Members, made: &mut usize) -> Result<Bytes, InflateError> {
    gunzip(body, limit, members, made, &mut 0)
}

/// [`gunzip_members`], which says how many bytes of the body it took.
fn gunzip(body: &[u8], limit: usize, members: Members, made: &mut usize, taken: &mut usize) -> Result<Bytes, InflateError> {
    let (mut out, mut held): (Vec<u8>, usize) = (Vec::new(), 0);
    while *taken < body.len() && !(members == Members::First && *taken > 0) {
        match INFLATE.with(|d| d.borrow_mut().member(&body[*taken..], &mut out[held..])) {
            Ok((read, wrote)) => (held, *taken) = (held + wrote, *taken + read),
            Err(Unread::Corrupt) if members == Members::Before && *taken > 0 => break,
            Err(Unread::Corrupt) => return Err(InflateError::Corrupt),
            Err(Unread::NoRoom) => {
                let more = out.len().max(4 * body.len()).min(limit - out.len());
                if more == 0 {
                    return Err(InflateError::TooLarge);
                }
                out.try_reserve_exact(more).map_err(|_| InflateError::TooLarge)?;
                *made += more;
                out.resize(out.len() + more, 0);
            }
        }
    }
    out.truncate(held);
    Ok(Bytes::from(out))
}

/// Whether more follows the zstd frame `body` begins with. Such a body is
/// decompressed as one that says nothing of its size, which takes every
/// frame. Known by the lengths of the first frame's blocks.
fn several_frames(body: &[u8]) -> bool {
    zstd::zstd_safe::find_frame_compressed_size(body).is_ok_and(|first| first < body.len())
}

/// Decode a zstd frame of unknown size in pieces, stopping at `limit`, so the
/// memory a request takes follows what it holds and not what it may hold.
fn unzstd_stream(body: &[u8], limit: usize) -> Result<Bytes, InflateError> {
    use std::io::Read;
    let mut decoder = zstd::stream::read::Decoder::new(body).map_err(|_| InflateError::Corrupt)?;
    // The decoder allocates the frame's window before it produces any output,
    // so the window is bounded too: no larger than the limit, and never above
    // zstd's own default ceiling of 128 MiB.
    let window_log = (limit.max(1).next_power_of_two().trailing_zeros()).clamp(10, 27);
    decoder.window_log_max(window_log).map_err(|_| InflateError::Corrupt)?;
    let mut out = Vec::with_capacity(body.len().saturating_mul(4).min(limit));
    let n = decoder.take(limit as u64 + 1).read_to_end(&mut out).map_err(|_| InflateError::Corrupt)?;
    if n > limit {
        return Err(InflateError::TooLarge);
    }
    Ok(Bytes::from(out))
}

/// [`unzstd_stream`] for a body read back from a file: what it grows by is
/// asked of the allocator in a way that can be refused, piece by piece as
/// the frame decompresses, so a frame that says nothing of its size and
/// holds more than there is memory for is an error and not the end of the
/// process. And it is decompressed no further than a byte past `limit`,
/// the byte that shows it to hold more: `made` counts what was, whatever
/// came of it.
fn unzstd_stream_back(body: &[u8], limit: usize, made: &mut usize) -> Result<Bytes, InflateError> {
    use std::io::Read;
    let mut decoder = zstd::stream::read::Decoder::new(body).map_err(|_| InflateError::Corrupt)?;
    let window_log = (limit.max(1).next_power_of_two().trailing_zeros()).clamp(10, 27);
    decoder.window_log_max(window_log).map_err(|_| InflateError::Corrupt)?;
    let mut out: Vec<u8> = Vec::new();
    let mut piece = vec![0u8; 64 << 10];
    loop {
        let most = piece.len().min((limit - out.len()).saturating_add(1));
        let n = match decoder.read(&mut piece[..most]) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(InflateError::Corrupt),
        };
        *made += n;
        if n > limit - out.len() {
            return Err(InflateError::TooLarge);
        }
        // Twice what it holds at the most, as a vector grows: asked, not taken.
        out.try_reserve(n).map_err(|_| InflateError::TooLarge)?;
        out.extend_from_slice(&piece[..n]);
    }
    Ok(Bytes::from(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bench::compress;

    #[test]
    fn inflates_what_the_load_generator_compresses() {
        let raw: Vec<u8> = (0..50_000u32).flat_map(|i| (i % 251).to_le_bytes()).collect();
        for encoding in [Encoding::Identity, Encoding::Gzip, Encoding::Zstd] {
            let wire = Bytes::from(compress(encoding, &raw).unwrap());
            assert_eq!(inflate(encoding, wire.clone(), raw.len()).unwrap(), raw);
            if encoding != Encoding::Identity {
                assert_eq!(inflate(encoding, wire, raw.len() - 1), Err(InflateError::TooLarge));
            }
        }
        // Long enough to carry a size trailer, which here says zero bytes.
        assert_eq!(inflate(Encoding::Gzip, Bytes::from(vec![0u8; 24]), 100), Err(InflateError::Corrupt));
    }

    /// A body may be several gzip members or zstd frames, one after another
    /// (RFC 1952, 2.2; RFC 8878, 3.1): what it holds is what all of them
    /// hold. And a body is taken whole or refused: never the front of it.
    #[test]
    fn a_body_of_several_members_is_all_of_them() {
        let raw: Vec<u8> = (0..50_000u32).flat_map(|i| (i % 251).to_le_bytes()).collect();
        let both = |encoding: Encoding, body: &Bytes, limit: usize| {
            let (came, mut made) = (inflate(encoding, body.clone(), limit), 0);
            let back = inflate_back_made(encoding, body.clone(), limit, &mut made).map(|(out, _)| out);
            assert!(back == came || came.is_err() && encoding == Encoding::Gzip, "read back from the log, it is what was taken");
            if let Ok(out) = &came {
                assert!((out.len()..=2 * out.len().max(4 * body.len())).contains(&made), "{made} bytes made of {}", out.len());
            }
            assert!(made <= limit.saturating_add(1), "{made} bytes made under a limit of {limit}");
            came
        };
        for encoding in [Encoding::Gzip, Encoding::Zstd] {
            // The first the smaller, of a size with the second, and the
            // larger; one that holds nothing before, between and after.
            for at in [vec![0, 10, 200_000], vec![0, 100_000, 200_000], vec![0, 199_990, 200_000], vec![0, 0, 60_000, 60_000, 60_001, 200_000, 200_000]] {
                let parts: Vec<Vec<u8>> = at.windows(2).map(|ends| compress(encoding, &raw[ends[0]..ends[1]]).unwrap()).collect();
                let body = Bytes::from(parts.concat());
                assert_eq!(both(encoding, &body, raw.len()).unwrap(), raw, "{encoding:?} cut at {at:?}");
                assert_eq!(both(encoding, &body, 1 << 30).unwrap(), raw);
                assert_eq!(both(encoding, &body, raw.len() - 1), Err(InflateError::TooLarge), "{encoding:?} cut at {at:?}");
                // Cut short anywhere in the last, or with something after it
                // that is no member.
                let last = parts.last().unwrap().len();
                for end in [1, last / 2, last - 1] {
                    let short = both(encoding, &body.slice(..body.len() - end), raw.len());
                    assert!(short.is_err(), "{encoding:?} without its last {end} of {last} bytes");
                }
                for after in [&b"x"[..], &[0; 30], &parts[0][..parts[0].len() - 1], b"{\"resourceLogs\":[]}"] {
                    assert!(both(encoding, &Bytes::from([&body[..], after].concat()), raw.len()).is_err(), "{encoding:?} with {} bytes after it", after.len());
                }
            }
            // One member with bytes after it, which are not left out in
            // silence.
            let one = compress(encoding, &raw).unwrap();
            for after in [&b"x"[..], &[0; 30], &one[..one.len() - 1]] {
                assert!(both(encoding, &Bytes::from([&one[..], after].concat()), 1 << 20).is_err(), "{encoding:?} with {} bytes after it", after.len());
            }
            // Read back from the log they are left out, which 1.0.1 did when
            // it took the body.
            if encoding == Encoding::Gzip {
                for after in [&b"\n"[..], b"\r\n", &[0; 30], b"{\"resourceLogs\": []}", &one[..one.len() - 1]] {
                    for members in [1, 2] {
                        let body = Bytes::from([&one.repeat(members)[..], after].concat());
                        assert_eq!(inflate_back(encoding, body.clone(), 1 << 30).unwrap(), raw.repeat(members));
                        assert_eq!(first_member_back(encoding, &body, 1 << 30, &mut 0).unwrap().0, raw);
                        assert_eq!(first_member_back(encoding, &body, raw.len() - 1, &mut 0), None);
                    }
                }
            }
            assert_eq!(first_member_back(encoding, &Bytes::from(one.clone()), 1 << 30, &mut 0), None, "it is all there is");
            // Many small ones.
            let body = Bytes::from(raw.chunks(100).flat_map(|chunk| compress(encoding, chunk).unwrap()).collect::<Vec<u8>>());
            assert_eq!(both(encoding, &body, raw.len()).unwrap(), raw);
        }
        // A zstd frame that says its size before one that does not, and after.
        use std::io::Write;
        let mut streamed = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        streamed.write_all(&raw).unwrap();
        let (sized, streamed) = (compress(Encoding::Zstd, &raw).unwrap(), streamed.finish().unwrap());
        for body in [[&sized[..], &streamed[..]].concat(), [&streamed[..], &sized[..]].concat()] {
            assert_eq!(both(Encoding::Zstd, &Bytes::from(body), 1 << 20).unwrap(), [&raw[..], &raw[..]].concat());
        }
    }

    /// A gzip body is too large where what it decompresses to is, and not by
    /// what its last four bytes say, which in a body that is no gzip or is
    /// cut short are any bytes.
    #[test]
    fn what_does_not_decompress_is_not_said_to_be_too_large() {
        let limit = 1 << 20;
        // JSON sent as it is under `content-encoding: gzip`: its last four
        // bytes, read as a size, are about 2 GiB.
        let plain = Bytes::from_static(b"{\"resourceLogs\":[{\"scopeLogs\":[{\"logRecords\":[{}]}]}]}");
        assert_eq!(inflate(Encoding::Gzip, plain, limit), Err(InflateError::Corrupt));
        let raw: Vec<u8> = (0..50_000u32).flat_map(|i| (i % 251).to_le_bytes()).collect();
        let member = compress(Encoding::Gzip, &raw).unwrap();
        // Cut short, ending in bytes that say more than the limit.
        let mut short = member[..member.len() - 8].to_vec();
        short.extend_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(inflate(Encoding::Gzip, Bytes::from(short), limit), Err(InflateError::Corrupt));
        // A member that holds more than the limit is too large, whatever
        // follows it.
        for after in [&b""[..], b"}]}]"] {
            let body = Bytes::from([&member[..], after].concat());
            assert_eq!(inflate(Encoding::Gzip, body, raw.len() - 1), Err(InflateError::TooLarge));
        }
    }

    /// A zstd frame's header and nothing after it, which says the frame
    /// holds `size` bytes.
    pub(crate) fn zstd_that_says(size: u64) -> Vec<u8> {
        // The magic, a descriptor of one segment with eight bytes of size, the size.
        [&[0x28, 0xb5, 0x2f, 0xfd, 0xe0][..], &size.to_le_bytes()[..]].concat()
    }

    #[test]
    fn a_body_read_back_from_a_file_sizes_no_allocation_by_what_it_says_of_itself() {
        let raw: Vec<u8> = (0..50_000u32).flat_map(|i| (i % 251).to_le_bytes()).collect();
        // What a sender compressed reads back as it inflates, under any limit it is within.
        for encoding in [Encoding::Identity, Encoding::Gzip, Encoding::Zstd] {
            let wire = Bytes::from(compress(encoding, &raw).unwrap());
            assert_eq!(inflate_back(encoding, wire.clone(), raw.len()).unwrap(), raw);
            assert_eq!(inflate_back(encoding, wire.clone(), usize::MAX >> 1).unwrap(), raw);
            assert_eq!(inflate_back(encoding, wire, raw.len() - 1), Err(InflateError::TooLarge));
        }
        // A zstd header that names more than a machine has: an error under
        // the limit of a start, which is none, and not the end of the process.
        for size in [1u64 << 62, 1 << 46, (usize::MAX >> 1) as u64] {
            let said = Bytes::from(zstd_that_says(size));
            assert!(matches!(zstd::zstd_safe::get_frame_content_size(&said), Ok(Some(named)) if named == size));
            assert!(inflate_back(Encoding::Zstd, said.clone(), usize::MAX >> 1).is_err(), "{size}");
            assert_eq!(inflate_back(Encoding::Zstd, said, 1 << 30), Err(InflateError::TooLarge));
        }
        // A gzip member whose last four bytes say more than its bytes could hold.
        let mut gzip = compress(Encoding::Gzip, &raw[..2_000]).unwrap();
        let end = gzip.len();
        gzip[end - 4..].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(inflate_back(Encoding::Gzip, Bytes::from(gzip.clone()), usize::MAX >> 1), Err(InflateError::Corrupt));
        assert_eq!(first_member_back(Encoding::Gzip, &Bytes::from(gzip), usize::MAX >> 1, &mut 0), None);
    }

    #[test]
    fn a_streamed_zstd_frame_is_held_to_the_limit() {
        use std::io::Write;
        let raw: Vec<u8> = (0..200_000u32).flat_map(|i| (i % 251).to_le_bytes()).collect();
        // A streaming encoder that is never told the size writes none in the frame.
        let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        encoder.write_all(&raw).unwrap();
        let wire = Bytes::from(encoder.finish().unwrap());
        assert!(matches!(zstd::zstd_safe::get_frame_content_size(&wire), Ok(None)));
        assert_eq!(inflate(Encoding::Zstd, wire.clone(), raw.len()).unwrap(), raw);
        assert_eq!(inflate(Encoding::Zstd, wire.clone(), raw.len() - 1), Err(InflateError::TooLarge));
        assert_eq!(inflate(Encoding::Zstd, wire.slice(..wire.len() / 2), raw.len()), Err(InflateError::Corrupt));
        // And read back from a file, where what it grows by can be refused: the same.
        assert_eq!(inflate_back(Encoding::Zstd, wire.clone(), raw.len()).unwrap(), raw);
        assert_eq!(inflate_back(Encoding::Zstd, wire.clone(), usize::MAX >> 1).unwrap(), raw);
        assert_eq!(inflate_back(Encoding::Zstd, wire.clone(), raw.len() - 1), Err(InflateError::TooLarge));
        assert_eq!(inflate_back(Encoding::Zstd, wire.slice(..wire.len() / 2), raw.len()), Err(InflateError::Corrupt));
    }

    #[test]
    fn what_was_made_of_a_body_read_back_is_counted_whatever_came_of_it() {
        use std::io::Write;
        let raw: Vec<u8> = (0..50_000u32).flat_map(|i| (i % 251).to_le_bytes()).collect();
        let made_of = |encoding: Encoding, wire: &Bytes, limit: usize| {
            let mut made = 0;
            (inflate_back_made(encoding, wire.clone(), limit, &mut made).map(|(out, _)| out.len()), made)
        };
        for encoding in [Encoding::Identity, Encoding::Gzip, Encoding::Zstd] {
            let wire = Bytes::from(compress(encoding, &raw).unwrap());
            // Read back: what it holds. Refused by what it says of itself,
            // before any of it is decompressed: nothing.
            assert_eq!(made_of(encoding, &wire, raw.len()), (Ok(raw.len()), raw.len()));
            assert_eq!(made_of(encoding, &wire, raw.len() - 1), (Err(InflateError::TooLarge), 0));
        }
        // One that says what it holds, within the limit, and does not
        // decompress: what it says, which is as far as it got at the most.
        let mut gzip = compress(Encoding::Gzip, &raw).unwrap();
        let middle = gzip.len() / 2;
        gzip[middle] ^= 0xff;
        assert_eq!(made_of(Encoding::Gzip, &Bytes::from(gzip), raw.len()), (Err(InflateError::Corrupt), raw.len()));
        let zstd = Bytes::from(compress(Encoding::Zstd, &raw).unwrap());
        assert_eq!(made_of(Encoding::Zstd, &zstd.slice(..zstd.len() - 4), raw.len()), (Err(InflateError::Corrupt), raw.len()));
        // A frame that says nothing of its size: what it was decompressed
        // to, which is a byte past the limit where it holds more, however
        // much more, and what there was of it where it breaks off.
        // (With the smallest window: one whose window is more than the
        // limit is refused before any of it is decompressed, as broken.)
        let streamed = |window: u32| {
            let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
            encoder.set_parameter(zstd::zstd_safe::CParameter::WindowLog(window)).unwrap();
            encoder.write_all(&raw).unwrap();
            Bytes::from(encoder.finish().unwrap())
        };
        assert_eq!(made_of(Encoding::Zstd, &streamed(19), 1000), (Err(InflateError::Corrupt), 0));
        let streamed = streamed(10);
        assert!(matches!(zstd::zstd_safe::get_frame_content_size(&streamed), Ok(None)));
        assert_eq!(made_of(Encoding::Zstd, &streamed, raw.len()), (Ok(raw.len()), raw.len()));
        assert_eq!(made_of(Encoding::Zstd, &streamed, raw.len() - 1), (Err(InflateError::TooLarge), raw.len()));
        assert_eq!(made_of(Encoding::Zstd, &streamed, 1000), (Err(InflateError::TooLarge), 1001));
        assert_eq!(made_of(Encoding::Zstd, &streamed, 0), (Err(InflateError::TooLarge), 1));
        let (came, made) = made_of(Encoding::Zstd, &streamed.slice(..streamed.len() / 2), raw.len());
        assert!(came == Err(InflateError::Corrupt) && made < raw.len(), "{came:?} {made}");
    }
}
