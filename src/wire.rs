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
    }
}
