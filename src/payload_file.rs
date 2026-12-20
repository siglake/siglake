//! A file of pre-encoded OTLP requests, for replaying load without paying to
//! build the requests while measuring.
//!
//! Layout: a 16-byte header (`SIGLAKE2`, one encoding byte, one byte for the
//! form, six reserved), then frames of
//! `[u32 length][u32 rows][u32 raw length][payload]`, all little-endian.
//! Payloads are complete export requests, as protobuf or as OTLP's JSON as
//! the form says, compressed as the header says; `raw length` is the size
//! before compression.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use anyhow::{bail, Context, Result};
use bytes::Bytes;

const MAGIC: &[u8; 8] = b"SIGLAKE2";
const FRAME_HEADER: usize = 12;
const HEADER_LEN: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    Identity,
    Gzip,
    Zstd,
}

impl Encoding {
    pub fn to_byte(self) -> u8 {
        match self {
            Encoding::Identity => 0,
            Encoding::Gzip => 1,
            Encoding::Zstd => 2,
        }
    }

    /// The encoding a byte names, if it names one. Nothing is built for a
    /// byte that names none: a file of the log is looked through with this
    /// at every byte ([`crate::wal`]), and an error made for each that is
    /// no encoding costs more than the looking.
    pub fn of_byte(b: u8) -> Option<Self> {
        match b {
            0 => Some(Encoding::Identity),
            1 => Some(Encoding::Gzip),
            2 => Some(Encoding::Zstd),
            _ => None,
        }
    }

    pub fn from_byte(b: u8) -> Result<Self> {
        match Self::of_byte(b) {
            Some(encoding) => Ok(encoding),
            None => bail!("unknown payload encoding {b}"),
        }
    }

    /// The `Content-Encoding` header value, if any.
    pub fn header(self) -> Option<&'static str> {
        match self {
            Encoding::Identity => None,
            Encoding::Gzip => Some("gzip"),
            Encoding::Zstd => Some("zstd"),
        }
    }
}

/// What a file's requests are written as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    Protobuf,
    /// OTLP's JSON, for measuring what a server does with it
    /// (`siglake payload-json`).
    Json,
}

impl Form {
    fn to_byte(self) -> u8 {
        match self {
            Form::Protobuf => 0,
            Form::Json => 1,
        }
    }

    fn from_byte(b: u8) -> Result<Self> {
        Ok(match b {
            0 => Form::Protobuf,
            1 => Form::Json,
            other => bail!("unknown payload form {other}"),
        })
    }

    /// The `Content-Type` a request of the form is sent with.
    pub fn content_type(self) -> &'static str {
        match self {
            Form::Protobuf => "application/x-protobuf",
            Form::Json => "application/json",
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Form::Protobuf => "protobuf",
            Form::Json => "json",
        }
    }
}

impl std::str::FromStr for Encoding {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        Ok(match s {
            "none" | "identity" => Encoding::Identity,
            "gzip" => Encoding::Gzip,
            "zstd" => Encoding::Zstd,
            other => bail!("unknown encoding {other:?}: use none, gzip or zstd"),
        })
    }
}

pub struct PayloadWriter {
    out: BufWriter<File>,
    pub frames: u64,
    pub bytes: u64,
}

impl PayloadWriter {
    /// A file of protobuf requests.
    pub fn create(path: &Path, encoding: Encoding) -> Result<Self> {
        Self::create_as(path, encoding, Form::Protobuf)
    }

    pub fn create_as(path: &Path, encoding: Encoding, form: Form) -> Result<Self> {
        let file = File::create(path).with_context(|| format!("create {}", path.display()))?;
        let mut out = BufWriter::with_capacity(8 << 20, file);
        let mut header = [0u8; HEADER_LEN];
        header[..8].copy_from_slice(MAGIC);
        header[8] = encoding.to_byte();
        header[9] = form.to_byte();
        out.write_all(&header)?;
        Ok(PayloadWriter { out, frames: 0, bytes: 0 })
    }

    pub fn write(&mut self, payload: &[u8], rows: u32, raw_len: u32) -> Result<()> {
        self.out.write_all(&(payload.len() as u32).to_le_bytes())?;
        self.out.write_all(&rows.to_le_bytes())?;
        self.out.write_all(&raw_len.to_le_bytes())?;
        self.out.write_all(payload)?;
        self.frames += 1;
        self.bytes += payload.len() as u64;
        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        self.out.flush()?;
        Ok(())
    }
}

/// A payload file mapped into memory. Frames are handed out as `Bytes` that
/// borrow the mapping, so replaying copies nothing.
pub struct PayloadFile {
    pub encoding: Encoding,
    pub form: Form,
    data: &'static [u8],
    frames: Vec<FrameRef>,
}

#[derive(Clone, Copy)]
struct FrameRef {
    start: u64,
    len: u32,
    rows: u32,
    raw_len: u32,
}

/// One request body from a payload file.
#[derive(Clone)]
pub struct Frame {
    pub body: Bytes,
    pub rows: u32,
    /// Size of the body before compression.
    pub raw_len: u32,
}

impl PayloadFile {
    /// A file of protobuf requests, which is what everything but the load
    /// generator reads.
    pub fn open(path: &Path) -> Result<Self> {
        let file = Self::open_any(path)?;
        if file.form != Form::Protobuf {
            bail!("{} holds its requests as {}: only the load generator sends those", path.display(), file.form.name());
        }
        Ok(file)
    }

    /// A file of requests in either form.
    pub fn open_any(path: &Path) -> Result<Self> {
        let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
        // SAFETY: the file is opened read-only and is not modified while this
        // process runs; the mapping is leaked so the slices live for the
        // process lifetime.
        let map = unsafe { memmap2::Mmap::map(&file)? };
        let data: &'static [u8] = Box::leak(Box::new(map));
        if data.len() < HEADER_LEN || &data[..8] != MAGIC {
            bail!("{} is not a siglake payload file", path.display());
        }
        let encoding = Encoding::from_byte(data[8])?;
        let form = Form::from_byte(data[9])?;
        let mut frames = Vec::new();
        let mut pos = HEADER_LEN;
        while pos + FRAME_HEADER <= data.len() {
            let word = |i: usize| u32::from_le_bytes(data[pos + i * 4..pos + i * 4 + 4].try_into().unwrap());
            let (len, rows, raw_len) = (word(0), word(1), word(2));
            let start = pos + FRAME_HEADER;
            let end = start + len as usize;
            if end > data.len() {
                bail!("{}: truncated frame at byte {pos}", path.display());
            }
            frames.push(FrameRef { start: start as u64, len, rows, raw_len });
            pos = end;
        }
        Ok(PayloadFile { encoding, form, data, frames })
    }

    pub fn len(&self) -> usize {
        self.frames.len()
    }

    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    pub fn total_rows(&self) -> u64 {
        self.frames.iter().map(|f| f.rows as u64).sum()
    }

    pub fn frame(&self, i: usize) -> Frame {
        let f = self.frames[i];
        Frame {
            body: Bytes::from_static(&self.data[f.start as usize..f.start as usize + f.len as usize]),
            rows: f.rows,
            raw_len: f.raw_len,
        }
    }
}
