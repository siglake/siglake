//! Protobuf wire-format primitives.
//!
//! The ingest path never materialises protobuf messages as structs. It walks
//! the encoded bytes with [`Reader`] and hands out slices borrowed from the
//! request payload, so decoding a log record allocates nothing.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PbError(pub &'static str);

impl fmt::Display for PbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "malformed protobuf: {}", self.0)
    }
}

impl std::error::Error for PbError {}

pub type PbResult<T> = Result<T, PbError>;

/// One decoded field value. Length-delimited fields borrow from the input.
#[derive(Debug, Clone, Copy)]
pub enum Value<'a> {
    Varint(u64),
    Fixed64(u64),
    Bytes(&'a [u8]),
    Fixed32(u32),
}

/// A cursor over one encoded message.
#[derive(Clone, Copy)]
pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    #[inline]
    pub fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }

    /// A cursor that begins `pos` bytes into the message, where a field does.
    #[inline]
    pub fn from(buf: &'a [u8], pos: usize) -> Self {
        Reader { buf, pos }
    }

    /// Bytes of the message read so far.
    #[inline]
    pub fn position(&self) -> usize {
        self.pos
    }

    #[inline]
    fn varint(&mut self) -> PbResult<u64> {
        let buf = self.buf;
        let mut pos = self.pos;
        // One-byte values dominate: field tags, small lengths, enum values.
        if let Some(&b) = buf.get(pos) {
            if b < 0x80 {
                self.pos = pos + 1;
                return Ok(b as u64);
            }
        }
        let mut result: u64 = 0;
        let mut shift = 0u32;
        loop {
            let b = *buf.get(pos).ok_or(PbError("truncated varint"))?;
            pos += 1;
            result |= ((b & 0x7f) as u64) << shift;
            if b < 0x80 {
                self.pos = pos;
                return Ok(result);
            }
            shift += 7;
            if shift >= 64 {
                return Err(PbError("varint too long"));
            }
        }
    }

    /// The next field, or none where the message ends or what follows is
    /// not protobuf: a decoder that mends ends the message there, and the
    /// cut is counted ([`crate::repairs`]).
    #[inline]
    pub fn next_or_end(&mut self) -> Option<(u32, Value<'a>)> {
        match self.next() {
            Ok(field) => field,
            Err(_) => {
                crate::repairs::note(crate::repairs::Repair::Cut);
                None
            }
        }
    }

    /// The next `(field number, value)`, or `None` at the end of the message.
    #[inline]
    pub fn next(&mut self) -> PbResult<Option<(u32, Value<'a>)>> {
        if self.pos >= self.buf.len() {
            return Ok(None);
        }
        let key = self.varint()?;
        let field = (key >> 3) as u32;
        let value = match key & 7 {
            0 => Value::Varint(self.varint()?),
            1 => {
                let end = self.pos + 8;
                let bytes = self.buf.get(self.pos..end).ok_or(PbError("truncated fixed64"))?;
                self.pos = end;
                Value::Fixed64(u64::from_le_bytes(bytes.try_into().unwrap()))
            }
            2 => {
                let len = self.varint()? as usize;
                let end = self.pos.checked_add(len).ok_or(PbError("length overflow"))?;
                let bytes = self.buf.get(self.pos..end).ok_or(PbError("truncated field"))?;
                self.pos = end;
                Value::Bytes(bytes)
            }
            5 => {
                let end = self.pos + 4;
                let bytes = self.buf.get(self.pos..end).ok_or(PbError("truncated fixed32"))?;
                self.pos = end;
                Value::Fixed32(u32::from_le_bytes(bytes.try_into().unwrap()))
            }
            _ => return Err(PbError("unsupported wire type")),
        };
        Ok(Some((field, value)))
    }
}

// --- encoding (used by the corpus converter and tests, not the ingest path) ---

#[inline]
pub fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
pub fn varint_len(v: u64) -> usize {
    ((64 - (v | 1).leading_zeros() as usize) + 6) / 7
}

#[inline]
pub fn put_tag(out: &mut Vec<u8>, field: u32, wire: u8) {
    put_varint(out, ((field as u64) << 3) | wire as u64);
}

#[inline]
pub fn put_bytes(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
    put_tag(out, field, 2);
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

#[inline]
pub fn put_fixed64(out: &mut Vec<u8>, field: u32, v: u64) {
    put_tag(out, field, 1);
    out.extend_from_slice(&v.to_le_bytes());
}

#[inline]
pub fn put_fixed32(out: &mut Vec<u8>, field: u32, v: u32) {
    put_tag(out, field, 5);
    out.extend_from_slice(&v.to_le_bytes());
}

#[inline]
pub fn put_varint_field(out: &mut Vec<u8>, field: u32, v: u64) {
    put_tag(out, field, 0);
    put_varint(out, v);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_round_trip() {
        for v in [0u64, 1, 127, 128, 300, 16_383, 16_384, u32::MAX as u64, u64::MAX] {
            let mut buf = Vec::new();
            put_varint(&mut buf, v);
            assert_eq!(buf.len(), varint_len(v), "length of {v}");
            let mut r = Reader::new(&buf);
            assert_eq!(r.varint().unwrap(), v);
        }
    }

    #[test]
    fn reads_each_wire_type() {
        let mut buf = Vec::new();
        put_varint_field(&mut buf, 1, 150);
        put_fixed64(&mut buf, 2, 0x0102_0304_0506_0708);
        put_bytes(&mut buf, 3, b"abc");
        put_fixed32(&mut buf, 4, 7);
        let mut r = Reader::new(&buf);
        assert!(matches!(r.next().unwrap(), Some((1, Value::Varint(150)))));
        assert!(matches!(r.next().unwrap(), Some((2, Value::Fixed64(0x0102_0304_0506_0708)))));
        assert!(matches!(r.next().unwrap(), Some((3, Value::Bytes(b"abc")))));
        assert!(matches!(r.next().unwrap(), Some((4, Value::Fixed32(7)))));
        assert!(r.next().unwrap().is_none());
    }

    #[test]
    fn truncated_input_is_an_error() {
        let mut buf = Vec::new();
        put_bytes(&mut buf, 1, b"hello");
        buf.truncate(buf.len() - 2);
        assert!(Reader::new(&buf).next().is_err());
    }
}
