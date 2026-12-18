//! Just enough Avro to write Iceberg manifests and read our own back.
//!
//! Iceberg readers match manifest fields by the `field-id` attributes in the
//! file's schema, so the schema JSON has to be written exactly as given. The
//! records themselves are a handful of varints and length-prefixed strings,
//! so they are encoded by hand rather than through a general Avro library.

use std::collections::HashMap;

use anyhow::{bail, Context, Result};

const MAGIC: &[u8; 4] = b"Obj\x01";

/// Appends Avro binary values to a buffer.
#[derive(Default)]
pub struct Encoder {
    pub buf: Vec<u8>,
}

impl Encoder {
    pub fn long(&mut self, v: i64) {
        // Zigzag, then base-128 varint.
        let mut z = ((v << 1) ^ (v >> 63)) as u64;
        while z >= 0x80 {
            self.buf.push((z as u8) | 0x80);
            z >>= 7;
        }
        self.buf.push(z as u8);
    }

    pub fn int(&mut self, v: i32) {
        self.long(v as i64);
    }

    pub fn boolean(&mut self, v: bool) {
        self.buf.push(v as u8);
    }

    pub fn bytes(&mut self, v: &[u8]) {
        self.long(v.len() as i64);
        self.buf.extend_from_slice(v);
    }

    pub fn string(&mut self, v: &str) {
        self.bytes(v.as_bytes());
    }

    /// The null branch of a `["null", T]` union.
    pub fn null(&mut self) {
        self.long(0);
    }

    /// The value branch of a `["null", T]` union; the value follows.
    pub fn some(&mut self) {
        self.long(1);
    }

    pub fn opt_long(&mut self, v: Option<i64>) {
        match v {
            Some(v) => {
                self.some();
                self.long(v);
            }
            None => self.null(),
        }
    }

    pub fn opt_int(&mut self, v: Option<i32>) {
        self.opt_long(v.map(i64::from));
    }

    /// Start an array of `len` items; the items follow, then [`Encoder::array_end`].
    pub fn array_start(&mut self, len: usize) {
        if len > 0 {
            self.long(len as i64);
        }
    }

    pub fn array_end(&mut self) {
        self.long(0);
    }
}

/// An Avro object container file holding `count` records already encoded in
/// `records`, uncompressed, in one block.
pub fn container(schema_json: &str, meta: &[(&str, String)], count: usize, records: &[u8]) -> Vec<u8> {
    let sync = uuid::Uuid::now_v7().into_bytes();
    let mut out = Encoder { buf: Vec::with_capacity(records.len() + schema_json.len() + 512) };
    out.buf.extend_from_slice(MAGIC);
    out.long(meta.len() as i64 + 2);
    out.string("avro.schema");
    out.bytes(schema_json.as_bytes());
    out.string("avro.codec");
    out.bytes(b"null");
    for (key, value) in meta {
        out.string(key);
        out.bytes(value.as_bytes());
    }
    out.long(0);
    out.buf.extend_from_slice(&sync);
    if count > 0 {
        out.long(count as i64);
        out.long(records.len() as i64);
        out.buf.extend_from_slice(records);
        out.buf.extend_from_slice(&sync);
    }
    out.buf
}

/// Reads Avro binary values from a slice.
pub struct Decoder<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Decoder<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Decoder { buf, pos: 0 }
    }

    pub fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    /// How far into the slice the next value begins.
    pub fn pos(&self) -> usize {
        self.pos
    }

    pub fn long(&mut self) -> Result<i64> {
        let (mut z, mut shift) = (0u64, 0u32);
        loop {
            let b = *self.buf.get(self.pos).context("avro: truncated varint")?;
            self.pos += 1;
            z |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 63 {
                bail!("avro: varint too long");
            }
        }
        Ok(((z >> 1) as i64) ^ -((z & 1) as i64))
    }

    pub fn int(&mut self) -> Result<i32> {
        i32::try_from(self.long()?).context("avro: int out of range")
    }

    pub fn boolean(&mut self) -> Result<bool> {
        let b = *self.buf.get(self.pos).context("avro: truncated boolean")?;
        self.pos += 1;
        Ok(b != 0)
    }

    pub fn raw(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(len).filter(|&e| e <= self.buf.len()).context("avro: truncated value")?;
        let out = &self.buf[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = usize::try_from(self.long()?).context("avro: negative length")?;
        self.raw(len)
    }

    pub fn string(&mut self) -> Result<&'a str> {
        std::str::from_utf8(self.bytes()?).context("avro: string is not UTF-8")
    }

    /// True when a `["null", T]` union holds a value.
    pub fn is_some(&mut self) -> Result<bool> {
        match self.long()? {
            0 => Ok(false),
            1 => Ok(true),
            other => bail!("avro: unexpected union branch {other}"),
        }
    }

    pub fn opt_long(&mut self) -> Result<Option<i64>> {
        Ok(if self.is_some()? { Some(self.long()?) } else { None })
    }

    /// Item count of the next array block; zero ends the array.
    pub fn block_len(&mut self) -> Result<usize> {
        let n = self.long()?;
        if n < 0 {
            // A negative count is followed by the block's size in bytes.
            self.long()?;
        }
        Ok(n.unsigned_abs() as usize)
    }
}

/// A parsed container file: its header metadata and its record blocks.
pub struct Container<'a> {
    pub meta: HashMap<String, Vec<u8>>,
    /// `(record count, encoded records)` per block.
    pub blocks: Vec<(usize, &'a [u8])>,
}

impl Container<'_> {
    pub fn meta_str(&self, key: &str) -> Option<&str> {
        self.meta.get(key).and_then(|v| std::str::from_utf8(v).ok())
    }
}

/// Parse an uncompressed container file.
pub fn read_container(data: &[u8]) -> Result<Container<'_>> {
    if data.len() < MAGIC.len() || &data[..MAGIC.len()] != MAGIC {
        bail!("avro: not an object container file");
    }
    let mut d = Decoder::new(&data[MAGIC.len()..]);
    let mut meta = HashMap::new();
    loop {
        let n = d.block_len()?;
        if n == 0 {
            break;
        }
        for _ in 0..n {
            let key = d.string()?.to_string();
            meta.insert(key, d.bytes()?.to_vec());
        }
    }
    match meta.get("avro.codec").map(Vec::as_slice) {
        None | Some(b"null") => {}
        Some(other) => bail!("avro: codec {:?} is not supported", String::from_utf8_lossy(other)),
    }
    let sync = d.raw(16)?;
    let mut blocks = Vec::new();
    while !d.is_empty() {
        let count = usize::try_from(d.long()?).context("avro: negative block count")?;
        let size = usize::try_from(d.long()?).context("avro: negative block size")?;
        blocks.push((count, d.raw(size)?));
        if d.raw(16)? != sync {
            bail!("avro: block sync marker mismatch");
        }
    }
    Ok(Container { meta, blocks })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_round_trip() {
        let mut e = Encoder::default();
        for v in [0i64, 1, -1, 63, 64, -65, i64::MAX, i64::MIN, 1_797_000_000_000] {
            e.long(v);
        }
        e.string("héllo");
        e.opt_long(None);
        e.opt_long(Some(-7));
        e.boolean(true);
        let mut d = Decoder::new(&e.buf);
        for v in [0i64, 1, -1, 63, 64, -65, i64::MAX, i64::MIN, 1_797_000_000_000] {
            assert_eq!(d.long().unwrap(), v);
        }
        assert_eq!(d.string().unwrap(), "héllo");
        assert_eq!(d.opt_long().unwrap(), None);
        assert_eq!(d.opt_long().unwrap(), Some(-7));
        assert!(d.boolean().unwrap());
        assert!(d.is_empty());
    }

    #[test]
    fn container_round_trip() {
        let mut records = Encoder::default();
        records.string("a");
        records.string("bc");
        let file = container(r#"{"type":"string"}"#, &[("k", "v".to_string())], 2, &records.buf);
        let parsed = read_container(&file).unwrap();
        assert_eq!(parsed.meta_str("avro.schema"), Some(r#"{"type":"string"}"#));
        assert_eq!(parsed.meta_str("k"), Some("v"));
        assert_eq!(parsed.blocks.len(), 1);
        assert_eq!(parsed.blocks[0].0, 2);
        let mut d = Decoder::new(parsed.blocks[0].1);
        assert_eq!(d.string().unwrap(), "a");
        assert_eq!(d.string().unwrap(), "bc");
    }

    #[test]
    fn empty_container_has_no_blocks() {
        let file = container(r#"{"type":"string"}"#, &[], 0, &[]);
        assert!(read_container(&file).unwrap().blocks.is_empty());
    }
}
