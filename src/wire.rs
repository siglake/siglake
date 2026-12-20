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

thread_local! {
    static INFLATE: RefCell<libdeflater::Decompressor> = RefCell::new(libdeflater::Decompressor::new());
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
    match encoding {
        Encoding::Identity => Ok(body),
        Encoding::Gzip => {
            // A gzip member ends with its uncompressed size, so the output can
            // be allocated exactly and inflated in one call.
            if body.len() < 18 {
                return Err(InflateError::Corrupt);
            }
            let size = u32::from_le_bytes(body[body.len() - 4..].try_into().unwrap()) as usize;
            if size > limit {
                return Err(InflateError::TooLarge);
            }
            let mut out = vec![0u8; size];
            let n = INFLATE
                .with(|d| d.borrow_mut().gzip_decompress(&body, &mut out))
                .map_err(|_| InflateError::Corrupt)?;
            out.truncate(n);
            Ok(Bytes::from(out))
        }
        Encoding::Zstd => {
            let size = match zstd::zstd_safe::get_frame_content_size(&body) {
                Ok(Some(size)) => usize::try_from(size).map_err(|_| InflateError::TooLarge)?,
                // A streamed frame carries no size.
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
/// the frame decompresses; and a zstd frame that says nothing of its size
/// grows piece by piece, each asked for in the same way
/// ([`unzstd_stream_back`]).
pub fn inflate_back(encoding: Encoding, body: Bytes, limit: usize) -> Result<Bytes, InflateError> {
    match encoding {
        Encoding::Identity => {
            if body.len() > limit {
                return Err(InflateError::TooLarge);
            }
            Ok(body)
        }
        Encoding::Gzip => {
            if body.len() < 18 {
                return Err(InflateError::Corrupt);
            }
            let size = u32::from_le_bytes(body[body.len() - 4..].try_into().unwrap()) as usize;
            if size > limit {
                return Err(InflateError::TooLarge);
            }
            if size > body.len().saturating_mul(1032).saturating_add(64) {
                return Err(InflateError::Corrupt);
            }
            let mut out: Vec<u8> = Vec::new();
            out.try_reserve_exact(size).map_err(|_| InflateError::TooLarge)?;
            out.resize(size, 0);
            let n = INFLATE.with(|d| d.borrow_mut().gzip_decompress(&body, &mut out)).map_err(|_| InflateError::Corrupt)?;
            out.truncate(n);
            Ok(Bytes::from(out))
        }
        Encoding::Zstd => {
            let size = match zstd::zstd_safe::get_frame_content_size(&body) {
                Ok(Some(size)) => usize::try_from(size).map_err(|_| InflateError::TooLarge)?,
                _ => return unzstd_stream_back(&body, limit),
            };
            if size > limit {
                return Err(InflateError::TooLarge);
            }
            let mut out: Vec<u8> = Vec::new();
            out.try_reserve_exact(size).map_err(|_| InflateError::TooLarge)?;
            UNZSTD.with(|d| d.borrow_mut().decompress_to_buffer(&body[..], &mut out)).map_err(|_| InflateError::Corrupt)?;
            Ok(Bytes::from(out))
        }
    }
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
/// process.
fn unzstd_stream_back(body: &[u8], limit: usize) -> Result<Bytes, InflateError> {
    use std::io::Read;
    let mut decoder = zstd::stream::read::Decoder::new(body).map_err(|_| InflateError::Corrupt)?;
    let window_log = (limit.max(1).next_power_of_two().trailing_zeros()).clamp(10, 27);
    decoder.window_log_max(window_log).map_err(|_| InflateError::Corrupt)?;
    let mut out: Vec<u8> = Vec::new();
    let mut piece = vec![0u8; 64 << 10];
    loop {
        let n = match decoder.read(&mut piece) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(InflateError::Corrupt),
        };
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
        assert_eq!(inflate_back(Encoding::Gzip, Bytes::from(gzip), usize::MAX >> 1), Err(InflateError::Corrupt));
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
}
