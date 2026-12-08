//! Bounded byte-range transfer of an immutable Parquet source.
use std::fs::File;
use std::io::SeekFrom;
use std::ops::Range;
use std::path::Path;

use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use futures::{stream, Stream};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use uuid::Uuid;

use super::ParquetSource;

const MAGIC: &[u8; 8] = b"SLPQ0001";
const MAX_HEADER: usize = 32 << 10;
const MAX_TRAILER: u64 = (64 << 20) + 8;
const MAX_TRANSFER: u64 = 2 << 30;
// Small physical row groups may share an upload and a final Parquet file.
// The compressed-byte ceiling independently limits every request body.
const MAX_GROUPS: usize = 4096;

/// Publication settings used by one authenticated source upload.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParquetImport {
    pub table_uuid: Uuid,
    pub source: String,
    pub target_file_mib: u64,
    pub files_per_commit: usize,
    pub exclude_source_fields: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    filename: String,
    first: usize,
    groups: usize,
    length: u64,
    trailer_len: u64,
    publication: ParquetImport,
}

impl Header {
    fn validate(&self) -> Result<()> {
        let p = &self.publication;
        ensure!(
            (1..=MAX_GROUPS).contains(&self.groups),
            "invalid upload group count"
        );
        ensure!(
            self.length >= 12
                && self.length <= 1 << 44
                && (8..=MAX_TRAILER).contains(&self.trailer_len)
                && self.trailer_len <= self.length - 4,
            "invalid original source bounds"
        );
        ensure!(
            !p.source.is_empty()
                && p.source.len() <= 1024
                && (1..=super::MAX_FILE_TARGET_MIB).contains(&p.target_file_mib)
                && (1..=8).contains(&p.files_per_commit)
                && p.exclude_source_fields.len() <= 256,
            "invalid upload publication settings"
        );
        Ok(())
    }
}

fn validate_size(trailer: &Range<u64>, chunks: &[Range<u64>]) -> Result<u64> {
    let size = chunks
        .iter()
        .try_fold(trailer.end - trailer.start, |s, range| {
            s.checked_add(range.end - range.start)
        })
        .context("upload size overflow")?;
    ensure!(
        size <= MAX_TRANSFER,
        "compressed groups exceed request limit"
    );
    Ok(size)
}

/// Construct a streaming request body. The client retains at most one bounded chunk per poll.
pub struct Upload<S> {
    pub length: u64,
    pub rows: u64,
    pub groups: usize,
    pub body: S,
}

/// Plan a whole-file import as bounded requests with stable physical group names.
pub fn requests(path: &Path, first: usize, count: Option<usize>) -> Result<Vec<Range<usize>>> {
    ParquetSource::open(path, first, count)?.work_ranges(MAX_GROUPS, MAX_TRANSFER)
}

pub fn upload(
    path: &Path,
    first: usize,
    count: Option<usize>,
    publication: ParquetImport,
) -> Result<Upload<impl Stream<Item = std::io::Result<Bytes>> + Send + 'static>> {
    let source = ParquetSource::open(path, first, count)?;
    let groups = source.group_count();
    let rows = source.selected_rows()?;
    let (trailer, chunks) = source.transfer_ranges()?;
    let body = validate_size(&trailer, &chunks)?;
    let header = Header {
        filename: source.filename().to_owned(),
        first,
        groups,
        length: trailer.end,
        trailer_len: trailer.end - trailer.start,
        publication,
    };
    header.validate()?;
    let json = serde_json::to_vec(&header)?;
    ensure!(json.len() <= MAX_HEADER, "upload header too large");
    let mut prefix = MAGIC.to_vec();
    prefix.extend_from_slice(&(json.len() as u32).to_le_bytes());
    prefix.extend_from_slice(&json);
    let length = prefix.len() as u64 + body;
    let ranges = std::iter::once(trailer)
        .chain(chunks)
        .collect::<Vec<_>>()
        .into_iter();
    let file = tokio::fs::File::from_std(source.into_file());
    let bytes = stream::try_unfold(
        (Some(Bytes::from(prefix)), file, ranges, 0_u64),
        |(mut prefix, mut file, mut ranges, mut remaining)| async move {
            let chunk = if let Some(header) = prefix.take() {
                header
            } else {
                if remaining == 0 {
                    let Some(range) = ranges.next() else {
                        return Ok(None);
                    };
                    file.seek(SeekFrom::Start(range.start)).await?;
                    remaining = range.end - range.start;
                }
                let len = remaining.min(128 << 10) as usize;
                let mut buffer = vec![0u8; len];
                file.read_exact(&mut buffer).await?;
                remaining -= len as u64;
                Bytes::from(buffer)
            };
            Ok(Some((chunk, (prefix, file, ranges, remaining))))
        },
    );
    Ok(Upload {
        length,
        rows,
        groups,
        body: bytes,
    })
}

/// Reconstruct only verified ranges in a private sparse spool and reject trailing bytes.
pub async fn receive<R: AsyncRead + Unpin>(
    mut reader: R,
    spool_dir: &Path,
) -> Result<(ParquetImport, ParquetSource)> {
    let mut magic = [0u8; 8];
    reader.read_exact(&mut magic).await?;
    ensure!(&magic == MAGIC, "unsupported upload version");
    let size = reader.read_u32_le().await? as usize;
    ensure!(
        (1..=MAX_HEADER).contains(&size),
        "invalid upload header length"
    );
    let mut header = vec![0; size];
    reader.read_exact(&mut header).await?;
    let h: Header = serde_json::from_slice(&header)?;
    h.validate()?;
    let file = tempfile::tempfile_in(spool_dir)?;
    file.set_len(h.length)?;
    let mut sparse =
        tokio::io::BufWriter::with_capacity(256 << 10, tokio::fs::File::from_std(file));
    sparse.write_all(b"PAR1").await?;
    sparse
        .seek(SeekFrom::Start(h.length - h.trailer_len))
        .await?;
    copy_bytes(&mut reader, &mut sparse, h.trailer_len).await?;
    sparse.flush().await?;
    let copy: File = sparse.get_ref().try_clone().await?.into_std().await;
    let source = ParquetSource::from_file(copy, h.filename, h.first, Some(h.groups))?
        .with_excluded_fields(h.publication.exclude_source_fields.clone())?;
    let (trailer, chunks) = source.transfer_ranges()?;
    ensure!(
        trailer.start == h.length - h.trailer_len && trailer.end == h.length,
        "source trailer differs from declared range"
    );
    validate_size(&trailer, &chunks)?;
    for chunk in chunks {
        sparse.seek(SeekFrom::Start(chunk.start)).await?;
        copy_bytes(&mut reader, &mut sparse, chunk.end - chunk.start).await?;
    }
    sparse.flush().await?;
    let mut extra = [0; 1];
    ensure!(
        reader.read(&mut extra).await? == 0,
        "unexpected bytes after source groups"
    );
    Ok((h.publication, source))
}

async fn copy_bytes<R: AsyncRead + Unpin, W: tokio::io::AsyncWrite + Unpin>(
    reader: &mut R,
    out: &mut W,
    len: u64,
) -> Result<()> {
    let written = tokio::io::copy(&mut reader.take(len), out).await?;
    ensure!(written == len, "truncated source upload");
    Ok(())
}
