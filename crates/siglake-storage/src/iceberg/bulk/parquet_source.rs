//! Read and identify a bounded original Parquet row group before durable publication.
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use arrow_array::RecordBatch;
use bytes::{Buf, Bytes};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::reader::{ChunkReader, Length};
use sha2::{Digest, Sha256};
use siglake_core::index_config::IndexConfig;

use super::parquet_projection::Projection;

const MAX_SOURCE_GROUP_BYTES: u64 = 256 << 20;
const MAX_SOURCE_FOOTER_BYTES: u64 = 64 << 20;

/// Stable source-unit names use the logical filename and row-group ordinal.
/// The identity proof covers the schema, physical decoding metadata and bytes.
pub struct ParquetSource {
    file: File,
    filename: String,
    length: u64,
    data_end: u64,
    footer_digest: [u8; 32],
    metadata: ArrowReaderMetadata,
    excluded: Arc<Vec<String>>,
    next: usize,
    end: usize,
}

impl ParquetSource {
    pub fn open(path: &Path, first: usize, count: Option<usize>) -> Result<Self> {
        let filename = path
            .file_name()
            .and_then(|v| v.to_str())
            .context("expected UTF-8 source filename")?
            .to_owned();
        Self::from_file(File::open(path)?, filename, first, count)
    }

    /// Open a captured immutable source using its logical filename for receipt identity.
    pub fn from_file(
        mut file: File,
        filename: String,
        first: usize,
        count: Option<usize>,
    ) -> Result<Self> {
        ensure!(
            !filename.is_empty()
                && filename.len() <= 970
                && Path::new(&filename).file_name().and_then(|v| v.to_str()) == Some(&filename),
            "invalid source filename"
        );
        file.seek(SeekFrom::Start(0))?;
        let length = file.metadata()?.len();
        ensure!(length >= 12, "truncated Parquet source");
        let mut header = [0; 4];
        file.read_exact(&mut header)?;
        file.seek(SeekFrom::End(-8))?;
        let mut tail = [0; 8];
        file.read_exact(&mut tail)?;
        ensure!(
            &header == b"PAR1" && &tail[4..] == b"PAR1",
            "expected a plain Parquet file"
        );
        let footer_len = u32::from_le_bytes(tail[..4].try_into()?) as u64;
        ensure!(
            footer_len <= MAX_SOURCE_FOOTER_BYTES && footer_len <= length - 12,
            "invalid Parquet footer length"
        );
        let data_end = length - 8 - footer_len;
        file.seek(SeekFrom::Start(data_end))?;
        let mut footer = vec![0; footer_len as usize];
        file.read_exact(&mut footer)?;
        let meta = Arc::new(ParquetMetaDataReader::decode_metadata(&footer)?);
        let end = match count {
            Some(n) => first
                .checked_add(n)
                .context("row group range exceeds address space")?,
            None => meta.num_row_groups(),
        };
        ensure!(
            first < end && end <= meta.num_row_groups(),
            "empty or out-of-range Parquet group selection"
        );
        let footer_digest = Sha256::digest(&footer).into();
        let metadata = ArrowReaderMetadata::try_new(meta, ArrowReaderOptions::default())?;
        Ok(Self {
            file,
            filename,
            length,
            data_end,
            footer_digest,
            metadata,
            excluded: Arc::default(),
            next: first,
            end,
        })
    }

    /// Exclude explicitly named non-mapped input columns before applying the mapping.
    pub fn with_excluded_fields(mut self, mut fields: Vec<String>) -> Result<Self> {
        fields.sort();
        ensure!(
            fields.len() <= 256 && fields.windows(2).all(|pair| pair[0] != pair[1]),
            "repeated or excessive source exclusions"
        );
        for field in &fields {
            ensure!(
                !field.is_empty()
                    && field.len() <= 1024
                    && self.metadata.schema().index_of(field).is_ok(),
                "unknown Parquet exclusion {field}"
            );
        }
        self.excluded = Arc::new(fields);
        Ok(self)
    }

    pub(super) fn work_ranges(
        &self,
        max_groups: usize,
        max_bytes: u64,
    ) -> Result<Vec<Range<usize>>> {
        let trailer = self.length - self.data_end;
        let mut ranges = Vec::new();
        let mut first = self.next;
        let mut bytes = trailer;
        for ordinal in self.next..self.end {
            let span = self.group_range(ordinal)?;
            let size = span.end - span.start;
            ensure!(
                trailer + size <= max_bytes,
                "source group exceeds request limit"
            );
            if ordinal - first >= max_groups || bytes + size > max_bytes {
                ranges.push(first..ordinal);
                first = ordinal;
                bytes = trailer;
            }
            bytes += size;
        }
        if self.end > first {
            ranges.push(first..self.end);
        }
        Ok(ranges)
    }

    pub(super) fn group_count(&self) -> usize {
        self.end - self.next
    }
    pub(super) fn selected_rows(&self) -> Result<u64> {
        (self.next..self.end).try_fold(0u64, |sum, i| {
            sum.checked_add(u64::try_from(
                self.metadata.metadata().row_group(i).num_rows(),
            )?)
            .context("invalid input row total")
        })
    }
    pub(super) fn filename(&self) -> &str {
        &self.filename
    }
    pub(super) fn into_file(self) -> File {
        self.file
    }

    pub(super) fn finished(&self) -> bool {
        self.next == self.end
    }

    /// Original trailer and selected compressed column chunks, in physical byte order.
    /// The ranges include only the groups selected when this source was opened.
    pub fn transfer_ranges(&self) -> Result<(Range<u64>, Vec<Range<u64>>)> {
        let mut parts: Vec<_> = (self.next..self.end)
            .map(|i| self.group_range(i))
            .collect::<Result<_>>()?;
        parts.sort_unstable_by_key(|r| r.start);
        let mut merged: Vec<Range<u64>> = Vec::new();
        for part in parts {
            if let Some(last) = merged.last_mut().filter(|last| last.end >= part.start) {
                last.end = last.end.max(part.end);
            } else {
                merged.push(part);
            }
        }
        Ok((self.data_end..self.length, merged))
    }

    fn group_range(&self, ordinal: usize) -> Result<Range<u64>> {
        let group = self.metadata.metadata().row_group(ordinal);
        let mut lo = self.data_end;
        let mut hi = 0;
        for col in group.columns() {
            ensure!(
                col.file_path().is_none(),
                "external Parquet column chunks are unsupported"
            );
            let start = u64::try_from(
                col.dictionary_page_offset()
                    .unwrap_or_else(|| col.data_page_offset()),
            )
            .context("negative Parquet column offset")?;
            let len =
                u64::try_from(col.compressed_size()).context("negative Parquet column length")?;
            let end = start
                .checked_add(len)
                .context("invalid column byte range")?;
            ensure!(
                start >= 4 && end <= self.data_end,
                "column chunk exceeds source bounds"
            );
            lo = lo.min(start);
            hi = hi.max(end);
        }
        let size = hi.checked_sub(lo).context("empty column range")?;
        ensure!(
            size <= MAX_SOURCE_GROUP_BYTES,
            "source row group spans more than {MAX_SOURCE_GROUP_BYTES} compressed bytes"
        );
        Ok(lo..hi)
    }

    pub(super) fn read_next(&mut self) -> Result<Option<FrozenGroup>> {
        if self.next == self.end {
            return Ok(None);
        }
        let ordinal = self.next;
        let group = self.metadata.metadata().row_group(ordinal);
        let span = self.group_range(ordinal)?;
        let lo = span.start;
        let size = span.end - span.start;
        self.file.seek(SeekFrom::Start(lo))?;
        let mut bytes = vec![0; size as usize];
        self.file.read_exact(&mut bytes)?;
        let mut hash = Sha256::new();
        hash.update(b"siglake.parquet.source.v1");
        hash.update(self.footer_digest);
        hash.update((self.excluded.len() as u64).to_le_bytes());
        for field in self.excluded.iter() {
            hash.update((field.len() as u64).to_le_bytes());
            hash.update(field.as_bytes());
        }
        hash.update((ordinal as u64).to_le_bytes());
        hash.update(&bytes);
        self.next += 1;
        Ok(Some(FrozenGroup {
            name: format!("{}/group-{ordinal}", self.filename),
            digest: format!("{:x}", hash.finalize()),
            input: GroupBytes {
                start: lo,
                data: bytes.into(),
                length: self.length,
            },
            rows: group.num_rows().try_into()?,
            ordinal,
            excluded: self.excluded.clone(),
            metadata: self.metadata.clone(),
        }))
    }
}

pub(super) struct FrozenGroup {
    pub(super) name: String,
    pub(super) digest: String,
    pub(super) rows: usize,
    input: GroupBytes,
    excluded: Arc<Vec<String>>,
    metadata: ArrowReaderMetadata,
    ordinal: usize,
}

impl FrozenGroup {
    pub(super) fn compressed_bytes(&self) -> usize {
        self.input.data.len()
    }

    pub(super) fn batches(
        self,
        config: &IndexConfig,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>>> {
        let projection = Projection::new(config, self.metadata.schema(), &self.excluded)?;
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(self.input, self.metadata)
            .with_row_groups(vec![self.ordinal])
            .with_batch_size(4096)
            .build()?;
        Ok(reader.map(move |batch| projection.project(&batch?)))
    }
}

struct GroupBytes {
    start: u64,
    data: Bytes,
    length: u64,
}
impl GroupBytes {
    fn offset(&self, start: u64) -> parquet::errors::Result<usize> {
        start
            .checked_sub(self.start)
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v <= self.data.len())
            .ok_or_else(|| ParquetError::General("read outside captured source row group".into()))
    }
}
impl Length for GroupBytes {
    fn len(&self) -> u64 {
        self.length
    }
}
impl ChunkReader for GroupBytes {
    type T = bytes::buf::Reader<Bytes>;
    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(self.data.slice(self.offset(start)?..).reader())
    }
    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let begin = self.offset(start)?;
        let end = begin
            .checked_add(length)
            .filter(|v| *v <= self.data.len())
            .ok_or_else(|| {
                ParquetError::General("read exceeds captured source row group".into())
            })?;
        Ok(self.data.slice(begin..end))
    }
}
