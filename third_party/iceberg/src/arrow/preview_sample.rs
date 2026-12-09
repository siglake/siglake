//! Physical rows for bounded unordered queries, sampled while writing a data file.
use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Cursor;
use std::sync::Arc;

use crate::io::{
    FileIO,
    read_observability::{ObjectStoreReadPhase, record_object_store_reads},
};
use crate::scan::FileScanTask;
use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::{concat::concat_batches, take::take_record_batch};
use siglake_index::positions::signatures::checksum;

/// Type of the independently addressable preview in the statistics object.
pub const BLOB_TYPE: &str = "siglake.physical-row-sample.v1";
const ORDINAL: &str = "__siglake_sample_ordinal";
const PREFIX: usize = 4096;
const PER_GROUP: u16 = 128;
const INPUT_LIMIT: usize = 131072;
const MAX_GROUPS: usize = 256;
const MAX_ROWS: usize = 8192;
const MAX_RAW: usize = 4 * 1024 * 1024;
const MAX_COMPRESSED: usize = 512 * 1024;

pub(crate) struct Builder {
    fields: Vec<String>,
    group_fields: Vec<String>,
    schema_id: i32,
    groups: HashMap<u64, u16>,
    chunks: Vec<RecordBatch>,
    raw_bytes: usize,
    examined: usize,
    kept: usize,
}

enum GroupColumn<'a> {
    Text(&'a StringArray),
    Int(&'a Int32Array),
    Long(&'a Int64Array),
}

impl<'a> GroupColumn<'a> {
    fn from_array(array: &'a dyn Array) -> Option<Self> {
        match array.data_type() {
            DataType::Utf8 => Some(Self::Text(array.as_any().downcast_ref()?)),
            DataType::Int32 => Some(Self::Int(array.as_any().downcast_ref()?)),
            DataType::Int64 => Some(Self::Long(array.as_any().downcast_ref()?)),
            _ => None,
        }
    }

    fn hash(&self, row: usize, state: &mut DefaultHasher) {
        match self {
            Self::Text(a) => a.is_valid(row).then(|| a.value(row)).hash(state),
            Self::Int(a) => a.is_valid(row).then(|| a.value(row)).hash(state),
            Self::Long(a) => a.is_valid(row).then(|| a.value(row)).hash(state),
        }
    }
}

impl Builder {
    pub(crate) fn from_environment(schema_id: i32) -> Option<Self> {
        fn fields(setting: &str) -> Option<Vec<String>> {
            Some(
                std::env::var(setting)
                    .ok()?
                    .split(',')
                    .map(|s| s.trim().to_owned())
                    .collect(),
            )
        }
        let fields_to_show = fields("SIGLAKE_PREVIEW_FIELDS")?;
        let groups = fields("SIGLAKE_PREVIEW_GROUP_FIELDS")?;
        Self::with_fields(schema_id, &fields_to_show, &groups)
    }

    pub(crate) fn with_fields(
        schema_id: i32,
        fields: &[String],
        group_fields: &[String],
    ) -> Option<Self> {
        fn valid(names: &[String], maximum: usize) -> bool {
            names.len() <= maximum
                && names.iter().all(|s| !s.is_empty() && s != ORDINAL)
                && names.iter().collect::<HashSet<_>>().len() == names.len()
        }
        if fields.is_empty() || !valid(fields, 8) || !valid(group_fields, 3) {
            return None;
        }
        Some(Self {
            fields: fields.to_vec(),
            group_fields: group_fields.to_vec(),
            schema_id,
            groups: HashMap::new(),
            chunks: Vec::new(),
            raw_bytes: 0,
            examined: 0,
            kept: 0,
        })
    }

    pub(crate) fn push(&mut self, batch: &RecordBatch) -> Option<()> {
        // With no grouping dimensions the prefix alone supplies the sample.
        let input_limit = if self.group_fields.is_empty() {
            PREFIX
        } else {
            INPUT_LIMIT
        };
        let rows = batch.num_rows().min(input_limit - self.examined);
        if rows == 0 || self.kept == MAX_ROWS {
            return Some(());
        }
        let group_columns = self
            .group_fields
            .iter()
            .map(|f| GroupColumn::from_array(batch.column_by_name(f)?.as_ref()))
            .collect::<Option<Vec<_>>>()?;
        let mut selected = Vec::new();
        for row in 0..rows {
            let mut hash = DefaultHasher::new();
            for column in &group_columns {
                column.hash(row, &mut hash);
            }
            // Colliding or excess categories only affect the choice of physical rows.
            let key = hash.finish();
            let count = if self.groups.len() < MAX_GROUPS {
                Some(self.groups.entry(key).or_insert(0))
            } else {
                self.groups.get_mut(&key)
            };
            let reserved = count.is_some_and(|n| {
                if *n == PER_GROUP {
                    return false;
                }
                *n += 1;
                true
            });
            if reserved || self.examined + row < PREFIX {
                selected.push(row as u32);
                if self.kept + selected.len() == MAX_ROWS {
                    break;
                }
            }
        }
        if !selected.is_empty() {
            let ids = self
                .fields
                .iter()
                .map(|s| batch.schema().index_of(s).ok())
                .collect::<Option<Vec<_>>>()?;
            let projected = batch.project(&ids).ok()?;
            // Check selected variable-width values before allocating their copies.
            let mut required = self.raw_bytes;
            for column in projected.columns() {
                required = required.checked_add(selected.len().checked_mul(9)?)?;
                match column.data_type() {
                    DataType::Utf8 => {
                        let text = column.as_any().downcast_ref::<StringArray>()?;
                        for &row in &selected {
                            required =
                                required.checked_add(text.value_length(row as usize) as usize)?;
                        }
                    }
                    DataType::Int32
                    | DataType::UInt32
                    | DataType::Int64
                    | DataType::Boolean
                    | DataType::Timestamp(_, _) => (),
                    _ => return None,
                }
                if required > MAX_RAW {
                    return None;
                }
            }
            let ordinals =
                UInt32Array::from_iter_values(selected.iter().map(|r| self.examined as u32 + r));
            let picked = take_record_batch(&projected, &UInt32Array::from(selected)).ok()?;
            self.kept += picked.num_rows();
            let mut fields = picked.schema().fields().to_vec();
            fields.push(Arc::new(Field::new(ORDINAL, DataType::UInt32, false)));
            let mut cols = picked.columns().to_vec();
            cols.push(Arc::new(ordinals));
            let chunk = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).ok()?;
            self.raw_bytes = self.raw_bytes.checked_add(chunk.get_array_memory_size())?;
            if self.raw_bytes > MAX_RAW {
                return None;
            }
            self.chunks.push(chunk);
        }
        self.examined += rows;
        Some(())
    }

    pub(crate) fn finish(self, path: &str, file_rows: u64) -> Option<Vec<u8>> {
        let combined = concat_batches(&self.chunks.first()?.schema(), &self.chunks).ok()?;
        let metadata = HashMap::from([
            ("data_file".into(), path.to_owned()),
            ("rows".into(), file_rows.to_string()),
            ("schema-id".into(), self.schema_id.to_string()),
        ]);
        let schema = Arc::new(Schema::new_with_metadata(
            combined.schema().fields().clone(),
            metadata,
        ));
        let batch = RecordBatch::try_new(schema.clone(), combined.columns().to_vec()).ok()?;
        let mut raw = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut raw, &schema).ok()?;
            writer.write(&batch).ok()?;
            writer.finish().ok()?;
        }
        if raw.len() > MAX_RAW {
            return None;
        }
        let bytes = zstd::bulk::compress(&raw, 1).ok()?;
        (bytes.len() <= MAX_COMPRESSED).then_some(bytes)
    }
}

fn decode(
    bytes: &[u8],
    path: &str,
    rows: u64,
    schema_id: i32,
    fields: &Arc<Schema>,
    budget: usize,
) -> Option<RecordBatch> {
    let frame = zstd::zstd_safe::get_frame_content_size(bytes).ok()??;
    if frame == 0 || frame > MAX_RAW.min(budget) as u64 {
        return None;
    }
    let raw = zstd::bulk::decompress(bytes, frame as usize).ok()?;
    let mut stream = StreamReader::try_new(Cursor::new(raw), None).ok()?;
    let meta = stream.schema();
    let meta = meta.metadata();
    if meta.get("data_file")? != path
        || meta.get("rows")?.parse::<u64>().ok()? != rows
        || meta.get("schema-id")?.parse::<i32>().ok()? != schema_id
    {
        return None;
    }
    let batch = stream.next()?.ok()?;
    if stream.next().is_some() || !(1..=MAX_ROWS).contains(&batch.num_rows()) {
        return None;
    }
    let ordinal = batch
        .column_by_name(ORDINAL)?
        .as_any()
        .downcast_ref::<UInt32Array>()?;
    if ordinal.null_count() != 0
        || ordinal.values().windows(2).any(|v| v[0] >= v[1])
        || u64::from(*ordinal.values().last()?) >= rows
    {
        return None;
    }
    let cols = fields
        .fields()
        .iter()
        .map(|f| batch.column_by_name(f.name()).cloned())
        .collect::<Option<Vec<_>>>()?;
    RecordBatch::try_new(fields.clone(), cols).ok()
}

/// Read one immutable range and verify its source row domain and projected schema.
pub async fn read(
    io: &FileIO,
    task: &FileScanTask,
    fields: &Arc<Schema>,
    budget: usize,
) -> Option<RecordBatch> {
    if !task.deletes.is_empty()
        || task.start != 0
        || task.length != task.file_size_in_bytes
        || task.predicate.is_some()
    {
        return None;
    }
    let r = task.statistics_blobs.iter().find(|r| {
        r.blob_type == BLOB_TYPE
            && r.properties.get("data_file").map(String::as_str) == Some(task.data_file_path())
    })?;
    let p = &r.properties;
    let start: u64 = p.get("offset")?.parse().ok()?;
    let len: u64 = p.get("length")?.parse().ok()?;
    let end = start.checked_add(len)?;
    let (size, footer) = r.file_extent?;
    if start < 4
        || len == 0
        || len > MAX_COMPRESSED.min(budget) as u64
        || end > size.checked_sub(footer)?
    {
        return None;
    }
    let reader = io.new_input(&r.statistics_path).ok()?.reader().await.ok()?;
    let data = reader.read_with_outcome(start..end).await.ok()?;
    if data.fetched {
        record_object_store_reads(ObjectStoreReadPhase::Index, 1, data.bytes.len() as u64);
    }
    if data.bytes.len() as u64 != len || &checksum(&data.bytes) != p.get("crc32")? {
        return None;
    }
    decode(
        &data.bytes,
        task.data_file_path(),
        task.record_count?,
        task.schema.schema_id(),
        fields,
        budget,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_preview_without_tags_is_a_bounded_prefix() {
        let projection = vec!["record".into()];
        let mut builder = Builder::with_fields(4, &projection, &[]).unwrap();
        let fields = Arc::new(Schema::new(vec![Field::new(
            "record",
            DataType::UInt32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            fields.clone(),
            vec![Arc::new(UInt32Array::from_iter_values(0..12_000))],
        )
        .unwrap();
        builder.push(&batch).unwrap();
        builder.push(&batch).unwrap();
        assert_eq!(builder.examined, PREFIX);
        let path = "file:///sample.parquet";
        let bytes = builder.finish(path, 24_000).unwrap();
        let sample = decode(&bytes, path, 24_000, 4, &fields, MAX_RAW).unwrap();
        assert_eq!(sample, batch.slice(0, PREFIX));
        assert!(Builder::with_fields(4, &[ORDINAL.into()], &[]).is_none());
        assert!(Builder::with_fields(4, &projection, &["tag".into(), "tag".into()]).is_none());
    }

    #[test]
    fn sampling_preserves_multiplicity_and_finds_a_late_category() {
        let fields = Arc::new(Schema::new(vec![
            Field::new("category", DataType::Int32, false),
            Field::new("physical", DataType::UInt32, false),
        ]));
        let mut builder = Builder {
            fields: vec!["category".into(), "physical".into()],
            group_fields: vec!["category".into()],
            schema_id: 7,
            groups: HashMap::new(),
            chunks: Vec::new(),
            raw_bytes: 0,
            examined: 0,
            kept: 0,
        };
        for (offset, group) in [(0, 3), (10_000, 7)] {
            let batch = RecordBatch::try_new(
                fields.clone(),
                vec![
                    Arc::new(Int32Array::from_value(group, 10_000)),
                    Arc::new(UInt32Array::from_iter_values(offset..offset + 10_000)),
                ],
            )
            .unwrap();
            builder.push(&batch).unwrap();
        }
        let path = "s3://warehouse/stored.parquet";
        let bytes = builder.finish(path, 20_000).unwrap();
        let got = decode(&bytes, path, 20_000, 7, &fields, MAX_RAW).unwrap();
        let numbers = got
            .column(1)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        let expected: Vec<_> = (0..4096).chain(10_000..10_128).collect();
        assert_eq!(numbers.values().as_ref(), expected);
        assert!(decode(&bytes, "another-file", 20_000, 7, &fields, MAX_RAW).is_none());
        assert!(decode(&bytes, path, 20_001, 7, &fields, MAX_RAW).is_none());
        assert!(decode(&bytes, path, 20_000, 8, &fields, MAX_RAW).is_none());
        assert!(decode(&bytes, path, 20_000, 7, &fields, 1).is_none());
    }
}
