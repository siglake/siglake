//! Bounded projections of the physical rows retained for ranked search.
use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt32Array, UInt64Array};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::{concat::concat_batches, take::take_record_batch};
use serde::{Deserialize, Serialize};
use siglake_index::positions::signatures::checksum;

use crate::puffin::BlobRangeReader;

/// Puffin blob type for addressed projection blocks.
pub const BLOB_TYPE: &str = "siglake.rank-projection.v1";
/// Catalog binding for the immutable block directory.
pub const PROPERTY: &str = "siglake.rank-projection.directory-crc";
/// Footer property containing the validated block directory.
pub const DIRECTORY: &str = "siglake.rank-projection.blocks";

const PHYSICAL_ROW: &str = "__siglake_rank_physical_ordinal";
const BLOCK_ROWS: usize = 128;
const MAX_BLOCKS: usize = 8192;
const MAX_BLOCK_BYTES: usize = 2 * 1024 * 1024;
const MAX_CAPTURE_BYTES: usize = 64 * 1024 * 1024;
const MAX_GROUP_BYTES: usize = 256 * 1024 * 1024;
const MERGE_GAP: u64 = 64 * 1024;
const MAX_SPAN: u64 = 512 * 1024;

/// Encoded Arrow blocks and their validated offset directory.
#[derive(Clone, Debug)]
pub struct Projection {
    /// Independently compressed Arrow blocks.
    pub bytes: Vec<u8>,
    /// Per-block sizes and checksums.
    pub directory: String,
}

#[derive(Default)]
pub(crate) struct Builder {
    fields: Vec<String>,
    pending: Vec<RecordBatch>,
    pending_bytes: usize,
    kept: Vec<RecordBatch>,
    kept_bytes: usize,
    order: Vec<(u32, u32)>,
    first_row: u64,
    physical_rows: Vec<u64>,
}

impl Builder {
    pub(crate) fn from_environment() -> Option<Self> {
        let values = std::env::var("SIGLAKE_RANK_PROJECT_FIELDS").ok()?;
        let fields: Vec<_> = values
            .split(',')
            .map(str::trim)
            .map(str::to_owned)
            .collect();
        if fields.is_empty()
            || fields.len() > 16
            || fields
                .iter()
                .any(|name| name.is_empty() || name == PHYSICAL_ROW)
        {
            return None;
        }
        Some(Self {
            fields,
            ..Default::default()
        })
    }

    pub(crate) fn push(&mut self, batch: &RecordBatch) -> Option<()> {
        let ids = self
            .fields
            .iter()
            .map(|s| batch.schema().index_of(s).ok())
            .collect::<Option<Vec<_>>>()?;
        let mut projected = batch.project(&ids).ok()?;
        let extent = projected
            .columns()
            .iter()
            .try_fold(0usize, |bytes, column| {
                bytes.checked_add(column.to_data().get_slice_memory_size().ok()?)
            })?;
        if extent > MAX_GROUP_BYTES.saturating_sub(self.pending_bytes) {
            return None;
        }
        // IPC field slices can retain the complete multi-column message.
        // Detach small projected slices before holding them through a row group.
        let retained = projected.get_array_memory_size();
        if retained > extent.saturating_mul(2).saturating_add(64 * 1024) {
            let length = u32::try_from(projected.num_rows()).ok()?;
            projected =
                take_record_batch(&projected, &UInt32Array::from_iter_values(0..length)).ok()?;
        }
        self.pending_bytes = self
            .pending_bytes
            .checked_add(projected.get_array_memory_size())?;
        if self.pending_bytes > MAX_GROUP_BYTES {
            return None;
        }
        self.pending.push(projected);
        Some(())
    }

    pub(crate) fn finish_group(
        &mut self,
        selected: &[(u32, u32)],
        group_rows: usize,
    ) -> Option<()> {
        let mut next = 0;
        let mut start = 0u32;
        for batch in self.pending.drain(..) {
            let end = start.checked_add(u32::try_from(batch.num_rows()).ok()?)?;
            let count = selected[next..].partition_point(|&(row, _)| row < end);
            if count != 0 {
                let local = &selected[next..next + count];
                let indices =
                    UInt32Array::from_iter_values(local.iter().map(|&(row, _)| row - start));
                let kept = take_record_batch(&batch, &indices).ok()?;
                self.kept_bytes = self.kept_bytes.checked_add(kept.get_array_memory_size())?;
                if self.kept_bytes > MAX_CAPTURE_BYTES
                    || self.order.len() + count > BLOCK_ROWS * MAX_BLOCKS
                {
                    return None;
                }
                for &(row, id) in local {
                    self.physical_rows
                        .push(self.first_row.checked_add(u64::from(row))?);
                    self.order.push((id, self.order.len() as u32));
                }
                self.kept.push(kept);
                next += count;
            }
            start = end;
        }
        self.pending_bytes = 0;
        self.first_row = self.first_row.checked_add(u64::from(start))?;
        (next == selected.len() && start as usize == group_rows).then_some(())
    }

    pub(crate) fn finish(self) -> Option<Projection> {
        let mut order = self.order;
        order.sort_unstable();
        let batch = concat_batches(&self.kept.first()?.schema(), &self.kept).ok()?;
        if !self.pending.is_empty() || batch.num_rows() != order.len() {
            return None;
        }
        let mut bytes = Vec::new();
        let mut blocks = Vec::new();
        for chunk in order.chunks(BLOCK_ROWS) {
            let selected = UInt32Array::from_iter_values(chunk.iter().map(|&(_, row)| row));
            let picked = take_record_batch(&batch, &selected).ok()?;
            let mut fields = picked.schema().fields().to_vec();
            fields.push(Arc::new(Field::new(PHYSICAL_ROW, DataType::UInt64, false)));
            let mut columns = picked.columns().to_vec();
            columns.push(Arc::new(UInt64Array::from_iter_values(
                chunk.iter().map(|&(_, i)| self.physical_rows[i as usize]),
            )));
            let block = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).ok()?;
            let mut raw = Vec::new();
            {
                let mut writer = StreamWriter::try_new(&mut raw, &block.schema()).ok()?;
                writer.write(&block).ok()?;
                writer.finish().ok()?;
            }
            if raw.len() > MAX_BLOCK_BYTES {
                return None;
            }
            let piece = zstd::bulk::compress(&raw, 1).ok()?;
            blocks.push((piece.len() as u32, raw.len() as u32, checksum(&piece)));
            bytes.extend_from_slice(&piece);
            if bytes.len() > MAX_CAPTURE_BYTES {
                return None;
            }
        }
        let directory = serde_json::to_string(&Directory {
            rows: batch.num_rows() as u32,
            blocks,
        })
        .ok()?;
        Some(Projection { bytes, directory })
    }
}

#[derive(Serialize, Deserialize)]
struct Directory {
    rows: u32,
    blocks: Vec<(u32, u32, String)>,
}

/// A projection bound to the same verified Puffin footer as its ranking summary.
#[derive(Clone)]
pub struct BoundProjection {
    reader: Arc<crate::puffin::PuffinReader>,
    blob: crate::puffin::BlobMetadata,
}

impl BoundProjection {
    pub(crate) async fn bind(
        reader: Arc<crate::puffin::PuffinReader>,
        task: &crate::scan::FileScanTask,
        column: &str,
        signature_crc: &str,
        directory_crc: Option<&String>,
    ) -> Option<Self> {
        let crc = directory_crc?;
        let field = task.schema.field_id_by_name(column)?;
        let schema_id = task.schema.schema_id().to_string();
        let blob = reader
            .file_metadata()
            .await
            .ok()?
            .blobs()
            .iter()
            .find(|b| {
                let properties = b.properties();
                b.blob_type() == BLOB_TYPE
                    && b.fields() == [field]
                    && properties.get("data_file").map(String::as_str)
                        == Some(task.data_file_path())
                    && properties.get("column").map(String::as_str) == Some(column)
                    && properties
                        .get(siglake_index::positions::signatures::PROPERTY)
                        .map(String::as_str)
                        == Some(signature_crc)
                    && properties.get("schema-id") == Some(&schema_id)
                    && properties.get(PROPERTY) == Some(crc)
            })?
            .clone();
        if &checksum(blob.properties().get(DIRECTORY)?.as_bytes()) != crc {
            return None;
        }
        Some(Self { reader, blob })
    }

    /// Load the supplied physical ordinals in order, checking their file addresses and schema.
    pub async fn rows(
        &self,
        fields: &Arc<Schema>,
        addresses: &[(u64, u32)],
    ) -> Option<RecordBatch> {
        let directory = self.blob.properties().get(DIRECTORY)?;
        let source = self.reader.blob_range_reader(&self.blob).await.ok()?;
        read(&source, directory, fields, addresses).await
    }
}

pub(crate) async fn read(
    source: &BlobRangeReader,
    directory: &str,
    fields: &Arc<Schema>,
    addresses: &[(u64, u32)],
) -> Option<RecordBatch> {
    if directory.len() > MAX_BLOCKS * 48 || addresses.is_empty() {
        return None;
    }
    let d: Directory = serde_json::from_str(directory).ok()?;
    if d.blocks.len() > MAX_BLOCKS || (d.rows as usize).div_ceil(BLOCK_ROWS) != d.blocks.len() {
        return None;
    }
    let mut offset = 0;
    let mut offsets = Vec::with_capacity(d.blocks.len());
    for &(compressed, raw, _) in &d.blocks {
        if compressed == 0 || raw == 0 || raw as usize > MAX_BLOCK_BYTES {
            return None;
        }
        offsets.push(offset);
        offset += u64::from(compressed);
    }
    if offset != source.len() || offset > MAX_CAPTURE_BYTES as u64 {
        return None;
    }
    let mut needed = BTreeMap::<usize, Vec<(usize, u32)>>::new();
    for (order, &(_, address)) in addresses.iter().enumerate() {
        if address >= d.rows {
            return None;
        }
        needed
            .entry(address as usize / BLOCK_ROWS)
            .or_default()
            .push((order, address % BLOCK_ROWS as u32));
    }
    let mut reorder = vec![0; addresses.len()];
    let mut output = Vec::new();
    let mut selected = needed.into_iter().peekable();
    let mut next = 0;
    while let Some((first, rows)) = selected.next() {
        let start = offsets[first];
        let mut end = start + u64::from(d.blocks[first].0);
        let mut group = vec![(first, rows)];
        while let Some(&(idx, _)) = selected.peek() {
            let new_end = offsets[idx] + u64::from(d.blocks[idx].0);
            if offsets[idx] - end > MERGE_GAP || new_end - start > MAX_SPAN {
                break;
            }
            end = new_end;
            group.push(selected.next()?);
        }
        let bytes = source.read_at(start, end - start).await.ok()?;
        metrics::counter!("siglake_rank_projection_read_ranges_total").increment(1);
        metrics::counter!("siglake_rank_projection_read_bytes_total").increment(bytes.len() as u64);
        for (idx, rows) in group {
            let at = usize::try_from(offsets[idx] - start).ok()?;
            let (compressed, raw, crc) = &d.blocks[idx];
            let range = bytes.get(at..at + *compressed as usize)?;
            if &checksum(range) != crc {
                return None;
            }
            let data = zstd::bulk::decompress(range, *raw as usize).ok()?;
            if data.len() != *raw as usize {
                return None;
            }
            let mut reader = StreamReader::try_new(Cursor::new(data), None).ok()?;
            let b = reader.next()?.ok()?;
            if reader.next().is_some()
                || b.num_rows() != BLOCK_ROWS.min(d.rows as usize - idx * BLOCK_ROWS)
            {
                return None;
            }
            let physical = b
                .column_by_name(PHYSICAL_ROW)?
                .as_any()
                .downcast_ref::<UInt64Array>()?;
            if rows
                .iter()
                .any(|&(order, index)| physical.value(index as usize) != addresses[order].0)
            {
                return None;
            }
            let cols = fields
                .fields()
                .iter()
                .map(|f| {
                    let a = b.column_by_name(f.name())?;
                    (a.data_type() == f.data_type()).then(|| Arc::clone(a))
                })
                .collect::<Option<Vec<_>>>()?;
            let projected = RecordBatch::try_new(Arc::clone(fields), cols).ok()?;
            let take = UInt32Array::from_iter_values(rows.iter().map(|&(_, row)| row));
            output.push(take_record_batch(&projected, &take).ok()?);
            metrics::counter!("siglake_rank_projection_decoded_blocks_total").increment(1);
            for (order, _) in rows {
                reorder[order] = next;
                next += 1;
            }
        }
    }
    let batch = concat_batches(fields, &output).ok()?;
    take_record_batch(&batch, &UInt32Array::from(reorder)).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIO;
    use crate::puffin::{Blob, CompressionCodec, PuffinReader, PuffinWriter};
    use arrow_array::{ArrayRef, StringArray, TimestampNanosecondArray};
    use std::collections::HashMap;

    #[test]
    fn detached_slices_keep_only_the_selected_fields_and_rows() {
        let large = "x".repeat(256 * 1024);
        let source = RecordBatch::try_from_iter([(
            "message",
            Arc::new(StringArray::from(vec![
                Some(large.as_str()),
                None,
                Some("ok"),
            ])) as ArrayRef,
        )])
        .unwrap();
        let slice = source.slice(1, 2);
        let mut builder = Builder {
            fields: vec!["message".into()],
            ..Default::default()
        };
        builder.push(&slice).unwrap();
        assert!(builder.pending_bytes < 64 * 1024);
        assert_eq!(builder.pending[0], slice);
        builder.finish_group(&[(0, 0), (1, 1)], 2).unwrap();
        assert!(builder.finish().is_some());
    }

    #[tokio::test]
    async fn projection_reorders_across_groups_and_checks_each_physical_row() {
        let time: ArrayRef = Arc::new(TimestampNanosecondArray::from_iter_values(
            (0..600).map(|i| i * 1_000_003),
        ));
        let body: ArrayRef = Arc::new(StringArray::from_iter(
            (0..600).map(|i| (i % 3 != 0).then(|| format!("message {i}"))),
        ));
        let source = RecordBatch::try_from_iter([("time", time), ("body", body)]).unwrap();
        let mut builder = Builder {
            fields: vec!["time".into(), "body".into()],
            ..Default::default()
        };
        let mut order = Vec::new();
        for start in [0, 300] {
            builder.push(&source.slice(start, 170)).unwrap();
            builder.push(&source.slice(start + 170, 130)).unwrap();
            let mut selected = Vec::new();
            for row in 0..300 {
                if (row + start) % 5 != 0 {
                    selected.push((row as u32, ((row + start) % 7) as u32));
                    order.push(((row + start) % 7, row + start));
                }
            }
            builder.finish_group(&selected, 300).unwrap();
        }
        order.sort_unstable();
        let projection = builder.finish().unwrap();
        let temp = tempfile::TempDir::new().unwrap();
        let io = FileIO::new_with_fs();
        let path = temp.path().join("cover.puffin");
        let file = io.new_output(path.to_str().unwrap()).unwrap();
        let mut out = PuffinWriter::new(&file, HashMap::new(), false)
            .await
            .unwrap();
        out.add(
            Blob::builder()
                .r#type(BLOB_TYPE.to_owned())
                .fields(vec![2])
                .snapshot_id(3)
                .sequence_number(4)
                .data(projection.bytes)
                .properties(HashMap::new())
                .build(),
            CompressionCodec::None,
        )
        .await
        .unwrap();
        out.close().await.unwrap();
        let input = PuffinReader::new(file.to_input_file()).with_cache_bypass(true);
        let blob = input.file_metadata().await.unwrap().blobs()[0].clone();
        let ranges = input.blob_range_reader(&blob).await.unwrap();
        let indices = [390, 0, 129, 128, 299, 1, 479];
        let addresses: Vec<_> = indices
            .iter()
            .map(|&i| (order[i].1 as u64, i as u32))
            .collect();
        let schema = source.schema();
        let answer = read(&ranges, &projection.directory, &schema, &addresses)
            .await
            .unwrap();
        let expected = take_record_batch(
            &source,
            &UInt32Array::from_iter_values(addresses.iter().map(|&(row, _)| row as u32)),
        )
        .unwrap();
        assert_eq!(answer, expected);
        let mut wrong = addresses.clone();
        wrong[0].0 += 1;
        assert!(
            read(&ranges, &projection.directory, &schema, &wrong)
                .await
                .is_none()
        );
        let mut wrong: Directory = serde_json::from_str(&projection.directory).unwrap();
        wrong.blocks[0].2 = "00000000".into();
        assert!(
            read(
                &ranges,
                &serde_json::to_string(&wrong).unwrap(),
                &schema,
                &addresses
            )
            .await
            .is_none()
        );
    }
}
