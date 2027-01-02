//! The Iceberg table: metadata, manifests, and the commit.
//!
//! The catalog is the table's own directory, unless the table is kept in one
//! (see [`crate::catalog`]). A commit writes a manifest (the
//! new data files), a manifest list (every manifest in the new snapshot) and
//! then `metadata/v{N+1}.metadata.json` with a create-if-absent put. That put
//! is the commit: exactly one writer gets version N+1. A writer that loses
//! reloads the winner's metadata, rewrites only its manifest list and
//! metadata, and tries for N+2. Its data files and manifest are reused.
//!
//! The committer keeps the table state in memory, so the cost of a commit is
//! three small puts however long the table's history is.
//!
//! After the commit the committer writes two things for readers, neither of
//! which the table needs: the version hint, and `metadata/v{N}.files.json.zst`,
//! every data file of version N in one object. A reader that has the hint
//! asks for that list and for version N+1 together, and has the table's files
//! after two rounds of requests where the metadata, the manifest list and the
//! manifests take four.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Context, Result};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{stream, FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::aggregates::{TableAggregates, SUMMARY_KEY};
use crate::avro::{container, read_container, Container, Decoder, Encoder};
use crate::batch::{Partition, Shape};
use crate::sink::{Store, Version};

/// Snapshots kept in the metadata file. Older ones are dropped from it; the
/// newest snapshot always lists every live data file.
const KEEP_SNAPSHOTS: usize = 100;
const KEEP_METADATA_LOG: usize = 20;
/// The sort order declared for files sorted by timestamp.
const SORTED_ORDER_ID: i32 = 1;

/// The partition tuple of a table divided by day: the day, as a date.
macro_rules! day_field {
    () => {
        r#"{"name":"day_ts","type":["null",{"type":"int","logicalType":"date"}],"default":null,"field-id":1000}"#
    };
}

/// Two more optional fields of a manifest entry: where the data file's index
/// file is, and its size. They are not part of the Iceberg specification.
/// Readers resolve manifest fields by id and skip the ones they do not ask
/// for, so the table reads the same with or without them. Recording the index
/// in the entry that adds the data file makes the two visible in one commit
/// and lets them be removed together.
macro_rules! index_fields_before_tail {
    () => {
        concat!(
            r#",{"name":"siglake_index_file","type":["null","string"],"default":null,"field-id":20001}"#,
            r#",{"name":"siglake_index_file_size","type":["null","long"],"default":null,"field-id":20002}"#
        )
    };
}

/// And a third: how many bytes at the index file's end hold its directory.
/// A reader told that opens the index with one request of exactly those
/// bytes, where one that guesses reads too much or asks twice. A manifest
/// none of whose files says so is written with the two fields alone.
macro_rules! index_fields {
    () => {
        concat!(index_fields_before_tail!(), r#",{"name":"siglake_index_file_tail","type":["null","long"],"default":null,"field-id":20003}"#)
    };
}

macro_rules! manifest_entry_schema {
    ($partition:expr, $extra:expr) => {
        concat!(
    r#"{"type":"record","name":"manifest_entry","fields":["#,
    r#"{"name":"status","type":"int","field-id":0},"#,
    r#"{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},"#,
    r#"{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},"#,
    r#"{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},"#,
    r#"{"name":"data_file","type":{"type":"record","name":"r2","fields":["#,
    r#"{"name":"content","type":"int","field-id":134},"#,
    r#"{"name":"file_path","type":"string","field-id":100},"#,
    r#"{"name":"file_format","type":"string","field-id":101},"#,
    r#"{"name":"partition","type":{"type":"record","name":"r102","fields":["#, $partition, r#"]},"field-id":102},"#,
    r#"{"name":"record_count","type":"long","field-id":103},"#,
    r#"{"name":"file_size_in_bytes","type":"long","field-id":104},"#,
    r#"{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"logicalType":"map"}],"default":null,"field-id":108},"#,
    r#"{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"logicalType":"map"}],"default":null,"field-id":109},"#,
    r#"{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"logicalType":"map"}],"default":null,"field-id":110},"#,
    r#"{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"logicalType":"map"}],"default":null,"field-id":137},"#,
    r#"{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"logicalType":"map"}],"default":null,"field-id":125},"#,
    r#"{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"logicalType":"map"}],"default":null,"field-id":128},"#,
    r#"{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},"#,
    r#"{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"default":null,"field-id":132},"#,
    r#"{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"default":null,"field-id":135},"#,
    r#"{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140}"#,
    $extra,
    r#"]},"field-id":2}"#,
    r#"]}"#,
        )
    };
}

const MANIFEST_ENTRY_SCHEMA: &str = manifest_entry_schema!("", "");
const MANIFEST_ENTRY_SCHEMA_INDEXED: &str = manifest_entry_schema!("", index_fields!());
const MANIFEST_ENTRY_SCHEMA_INDEXED_BEFORE_TAIL: &str = manifest_entry_schema!("", index_fields_before_tail!());
const MANIFEST_ENTRY_SCHEMA_DAY: &str = manifest_entry_schema!(day_field!(), "");
const MANIFEST_ENTRY_SCHEMA_DAY_INDEXED: &str = manifest_entry_schema!(day_field!(), index_fields!());
const MANIFEST_ENTRY_SCHEMA_DAY_INDEXED_BEFORE_TAIL: &str = manifest_entry_schema!(day_field!(), index_fields_before_tail!());

/// The partition field of a table divided by day, as table metadata and
/// manifests declare it. The source is `timestamp`, field 1 in both shapes.
const DAY_PARTITION_SPEC: &str = r#"[{"name":"day_ts","transform":"day","source-id":1,"field-id":1000}]"#;

const MANIFEST_FILE_SCHEMA: &str = concat!(
    r#"{"type":"record","name":"manifest_file","fields":["#,
    r#"{"name":"manifest_path","type":"string","field-id":500},"#,
    r#"{"name":"manifest_length","type":"long","field-id":501},"#,
    r#"{"name":"partition_spec_id","type":"int","field-id":502},"#,
    r#"{"name":"content","type":"int","field-id":517},"#,
    r#"{"name":"sequence_number","type":"long","field-id":515},"#,
    r#"{"name":"min_sequence_number","type":"long","field-id":516},"#,
    r#"{"name":"added_snapshot_id","type":"long","field-id":503},"#,
    r#"{"name":"added_files_count","type":"int","field-id":504},"#,
    r#"{"name":"existing_files_count","type":"int","field-id":505},"#,
    r#"{"name":"deleted_files_count","type":"int","field-id":506},"#,
    r#"{"name":"added_rows_count","type":"long","field-id":512},"#,
    r#"{"name":"existing_rows_count","type":"long","field-id":513},"#,
    r#"{"name":"deleted_rows_count","type":"long","field-id":514},"#,
    r#"{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]},"element-id":508}],"default":null,"field-id":507},"#,
    r#"{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":519}"#,
    r#"]}"#,
);

/// The table schema in Iceberg's JSON form, derived from the Arrow schema so
/// the field ids cannot drift from the Parquet files.
pub fn schema_json(shape: Shape) -> Value {
    use arrow::datatypes::DataType;
    let id = |f: &arrow::datatypes::Field| -> i64 {
        f.metadata().get(crate::batch::PARQUET_FIELD_ID).and_then(|v| v.parse().ok()).expect("every field has an id")
    };
    fn fields_json(fields: &arrow::datatypes::Fields, id: &dyn Fn(&arrow::datatypes::Field) -> i64) -> Vec<Value> {
        fields.iter().map(|f| json!({"id": id(f), "name": f.name(), "required": !f.is_nullable(), "type": type_json(f.data_type(), id)})).collect()
    }
    fn type_json(ty: &DataType, id: &dyn Fn(&arrow::datatypes::Field) -> i64) -> Value {
        match ty {
            DataType::Timestamp(_, Some(_)) => json!("timestamptz"),
            DataType::Int64 => json!("long"),
            DataType::Int32 => json!("int"),
            DataType::Float64 => json!("double"),
            DataType::Boolean => json!("boolean"),
            DataType::Utf8 => json!("string"),
            DataType::FixedSizeBinary(n) => json!(format!("fixed[{n}]")),
            DataType::Map(entries, _) => {
                let DataType::Struct(kv) = entries.data_type() else { unreachable!("map entries are a struct") };
                json!({
                    "type": "map",
                    "key-id": id(&kv[0]),
                    "key": "string",
                    "value-id": id(&kv[1]),
                    "value": type_json(kv[1].data_type(), id),
                    "value-required": !kv[1].is_nullable(),
                })
            }
            // A span's events and links, a data point's bucket counts.
            DataType::List(element) => json!({
                "type": "list",
                "element-id": id(element),
                "element": type_json(element.data_type(), id),
                "element-required": !element.is_nullable(),
            }),
            DataType::Struct(fields) => json!({"type": "struct", "fields": fields_json(fields, id)}),
            other => unreachable!("no Iceberg mapping for {other:?}"),
        }
    }
    json!({"type": "struct", "schema-id": 0, "fields": fields_json(shape.schema().fields(), &id)})
}

fn last_column_id(shape: Shape) -> i64 {
    fn walk(v: &Value, max: &mut i64) {
        match v {
            Value::Object(map) => {
                for (k, v) in map {
                    if matches!(k.as_str(), "id" | "key-id" | "value-id" | "element-id") {
                        *max = (*max).max(v.as_i64().unwrap_or(0));
                    }
                    walk(v, max);
                }
            }
            Value::Array(items) => items.iter().for_each(|v| walk(v, max)),
            _ => {}
        }
    }
    let mut max = 0;
    walk(&schema_json(shape), &mut max);
    max
}

/// One data file to add to the table.
#[derive(Debug, Clone)]
pub struct DataFile {
    /// Fully qualified location.
    pub path: String,
    pub size: u64,
    pub rows: u64,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub sorted: bool,
    /// The UTC day every row falls in, counted from 1970-01-01. Set for every
    /// file of a table divided by day.
    pub day: Option<i32>,
    /// What the file's footer says about each column.
    pub stats: Option<ColumnStats>,
    /// The file holding this data file's index, when it has one of its own.
    pub index: Option<IndexFile>,
    /// The data file's index as the one-blob Puffin file its worker built,
    /// with the rows of the data file's first row group, when the commit is
    /// to store it with the others and list it in the table's statistics.
    pub index_blob: Option<(Bytes, u64)>,
}

/// Per-column figures of a data file, keyed by Iceberg field id: stored
/// bytes, values, nulls, and the least and greatest value as Iceberg writes a
/// single value. A column has bounds only when the footer's are the actual
/// least and greatest values, not shortened ones, which is the rule siglake 0.5's
/// writer follows.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ColumnStats {
    pub sizes: Vec<(i32, i64)>,
    pub values: Vec<(i32, i64)>,
    pub nulls: Vec<(i32, i64)>,
    pub lower: Vec<(i32, Vec<u8>)>,
    pub upper: Vec<(i32, Vec<u8>)>,
}

impl ColumnStats {
    /// Read them from a Parquet footer. Columns without a field id are left
    /// out; a file of several row groups gets the sums and the outer bounds.
    pub fn from_footer(meta: &parquet::file::metadata::ParquetMetaData) -> ColumnStats {
        use std::collections::BTreeMap;
        #[derive(Default)]
        struct Column {
            size: i64,
            values: i64,
            nulls: Option<i64>,
            lower: Option<Vec<u8>>,
            upper: Option<Vec<u8>>,
            /// A row group without exact bounds leaves the file without any.
            unbounded: bool,
        }
        let mut columns: BTreeMap<i32, Column> = BTreeMap::new();
        for (g, group) in meta.row_groups().iter().enumerate() {
            for chunk in group.columns() {
                let info = chunk.column_descr().self_type().get_basic_info();
                // Nor is anything said of a file's copy of its short
                // attributes, which is no column of the table.
                if !info.has_id() || info.id() >= crate::batch::SHORT_FIELD_IDS {
                    continue;
                }
                let c = columns.entry(info.id()).or_default();
                c.size += chunk.compressed_size();
                c.values += chunk.num_values();
                let stats = chunk.statistics();
                let nulls = stats.and_then(|s| s.null_count_opt()).map(|n| n as i64);
                c.nulls = if g == 0 { nulls } else { c.nulls.zip(nulls).map(|(a, b)| a + b) };
                let bounds = stats
                    .filter(|s| s.min_is_exact() && s.max_is_exact())
                    .and_then(|s| Some((s.min_bytes_opt()?.to_vec(), s.max_bytes_opt()?.to_vec())));
                match bounds {
                    Some((lower, upper)) if !c.unbounded => {
                        // Plain-encoded values of one type: numbers are
                        // little-endian, so they are compared as numbers.
                        let less = |a: &[u8], b: &[u8]| match chunk.column_descr().physical_type() {
                            parquet::basic::Type::INT64 => i64::from_le_bytes(a.try_into().unwrap_or_default()) < i64::from_le_bytes(b.try_into().unwrap_or_default()),
                            parquet::basic::Type::INT32 => i32::from_le_bytes(a.try_into().unwrap_or_default()) < i32::from_le_bytes(b.try_into().unwrap_or_default()),
                            parquet::basic::Type::DOUBLE => f64::from_le_bytes(a.try_into().unwrap_or_default()) < f64::from_le_bytes(b.try_into().unwrap_or_default()),
                            _ => a < b,
                        };
                        if c.lower.as_deref().is_none_or(|current| less(&lower, current)) {
                            c.lower = Some(lower);
                        }
                        if c.upper.as_deref().is_none_or(|current| less(current, &upper)) {
                            c.upper = Some(upper);
                        }
                    }
                    Some(_) => {}
                    None => {
                        c.unbounded = true;
                        (c.lower, c.upper) = (None, None);
                    }
                }
            }
        }
        let mut out = ColumnStats::default();
        for (id, c) in columns {
            out.sizes.push((id, c.size));
            out.values.push((id, c.values));
            if let Some(nulls) = c.nulls {
                out.nulls.push((id, nulls));
            }
            if let (Some(lower), Some(upper)) = (c.lower, c.upper) {
                out.lower.push((id, lower));
                out.upper.push((id, upper));
            }
        }
        out
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexFile {
    /// Fully qualified location.
    pub path: String,
    pub size: u64,
    /// The bytes at its end that hold its directory and what follows it: 0
    /// when the table does not say.
    pub tail: u64,
}

/// One line of a manifest list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestRef {
    pub path: String,
    pub length: i64,
    pub sequence_number: i64,
    pub min_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_files: i32,
    pub existing_files: i32,
    pub deleted_files: i32,
    pub added_rows: i64,
    pub existing_rows: i64,
    pub deleted_rows: i64,
    /// The first and last day its files hold, for a table divided by day.
    pub days: Option<(i32, i32)>,
}

impl ManifestRef {
    /// Refuse the bytes read of this manifest when they are not as many as
    /// its list says. A manifest the store gives short, ending where its
    /// header ends, is a whole container of no files.
    fn whole(&self, bytes: &[u8]) -> Result<()> {
        whole(&self.path, bytes, self.length)
    }

    /// Refuse `files` as those the manifest lists when they are not as many,
    /// or not of as many rows, as its list says.
    fn counts<'a>(&self, files: impl IntoIterator<Item = &'a LiveFile>) -> Result<()> {
        let (count, rows) = (i64::from(self.added_files) + i64::from(self.existing_files), self.added_rows + self.existing_rows);
        counts(&self.path, files, count as u64, rows as u64)
    }
}

/// What the store has under a manifest's name is not what the version that
/// names it says of it.
#[derive(Debug)]
struct NotAsSaid(String);

impl std::fmt::Display for NotAsSaid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotAsSaid {}

fn whole(manifest: &str, bytes: &[u8], length: i64) -> Result<()> {
    match bytes.len() as i64 == length {
        true => Ok(()),
        false => Err(NotAsSaid(format!("the manifest {manifest} is {} bytes and its manifest list says {length}", bytes.len())).into()),
    }
}

fn counts<'a>(manifest: &str, files: impl IntoIterator<Item = &'a LiveFile>, count: u64, rows: u64) -> Result<()> {
    let (listed, of) = files.into_iter().fold((0u64, 0u64), |(files, rows), file| (files + 1, rows.wrapping_add(file.rows)));
    match (listed, of) == (count, rows) {
        true => Ok(()),
        false => Err(NotAsSaid(format!("the manifest {manifest} lists {listed} files of {of} rows, and the version that names it says {count} of {rows}")).into()),
    }
}

/// A manifest file adding `files` in snapshot `snapshot_id`. Sequence numbers
/// are left to be inherited from the manifest list, so the same manifest
/// serves every retry of a commit.
pub fn encode_manifest(snapshot_id: i64, files: &[DataFile], shape: Shape, partition: Partition) -> Vec<u8> {
    let entries: Vec<(Option<i64>, &DataFile)> = files.iter().map(|f| (None, f)).collect();
    encode_manifest_entries(snapshot_id, &entries, shape, partition)
}

/// A manifest of snapshot `snapshot_id`. An entry with a sequence number is a
/// file the snapshot removes, which keeps the number it was added under; an
/// entry without one is a file the snapshot adds.
fn encode_manifest_entries(snapshot_id: i64, entries: &[(Option<i64>, &DataFile)], shape: Shape, partition: Partition) -> Vec<u8> {
    let mut e = Encoder::default();
    let (timestamp_id, timestamp_ns_id) = shape.timestamp_field_ids();
    // How many fields say where each file's index is: none, the two of its
    // place and size, or those and the length of its end.
    let indexed = match entries.iter().filter_map(|(_, f)| f.index.as_ref()).map(|index| index.tail > 0).max() {
        None => 0,
        Some(false) => 2,
        Some(true) => 3,
    };
    // An Avro map with integer keys: an array of key and value records.
    fn counts(e: &mut Encoder, entries: Option<&Vec<(i32, i64)>>) {
        match entries.filter(|entries| !entries.is_empty()) {
            Some(entries) => {
                e.some();
                e.array_start(entries.len());
                for &(id, n) in entries {
                    e.int(id);
                    e.long(n);
                }
                e.array_end();
            }
            None => e.null(),
        }
    }
    for &(removed, f) in entries {
        // status: ADDED or DELETED. An added file inherits its sequence
        // numbers from the manifest list.
        e.int(if removed.is_some() { 2 } else { 1 });
        e.opt_long(Some(snapshot_id));
        e.opt_long(removed);
        e.opt_long(removed);
        e.int(0); // content: DATA
        e.string(&f.path);
        e.string("PARQUET");
        // partition: the day, or an empty record, which is no bytes
        if partition == Partition::Day {
            e.opt_int(Some(f.day.expect("every file of a table divided by day has its day")));
        }
        e.long(f.rows as i64);
        e.long(f.size as i64);
        counts(&mut e, f.stats.as_ref().map(|s| &s.sizes));
        counts(&mut e, f.stats.as_ref().map(|s| &s.values));
        counts(&mut e, f.stats.as_ref().map(|s| &s.nulls));
        e.null(); // nan_value_counts
        let times = [(f.min_ts_ns.div_euclid(1000), f.min_ts_ns), (f.max_ts_ns.div_euclid(1000), f.max_ts_ns)];
        let others = [f.stats.as_ref().map(|s| &s.lower), f.stats.as_ref().map(|s| &s.upper)];
        for ((us, ns), others) in times.into_iter().zip(others) {
            // The two times always, from the rows themselves; then whatever
            // else the footer has bounds for.
            let mut bounds: Vec<(i32, Vec<u8>)> = vec![(timestamp_id, us.to_le_bytes().to_vec()), (timestamp_ns_id, ns.to_le_bytes().to_vec())];
            bounds.extend(others.into_iter().flatten().filter(|(id, _)| *id != timestamp_id && *id != timestamp_ns_id).cloned());
            bounds.sort_by_key(|(id, _)| *id);
            e.some();
            e.array_start(bounds.len());
            for (id, value) in &bounds {
                e.int(*id);
                e.bytes(value);
            }
            e.array_end();
        }
        e.null(); // key_metadata
        e.null(); // split_offsets
        e.null(); // equality_ids
        e.opt_int(f.sorted.then_some(SORTED_ORDER_ID));
        if indexed > 0 {
            match &f.index {
                Some(index) => {
                    e.some();
                    e.string(&index.path);
                    e.opt_long(Some(index.size as i64));
                }
                None => {
                    e.null();
                    e.null();
                }
            }
        }
        if indexed > 2 {
            e.opt_long(f.index.as_ref().filter(|index| index.tail > 0).map(|index| index.tail as i64));
        }
    }
    manifest_container(shape, partition, indexed, entries.len(), &e.buf)
}

/// A manifest file around `count` entries as they are encoded, each with
/// `indexed` fields for its file's index: none, two or three.
fn manifest_container(shape: Shape, partition: Partition, indexed: u8, count: usize, entries: &[u8]) -> Vec<u8> {
    let meta = [
        ("schema", schema_json(shape).to_string()),
        ("schema-id", "0".to_string()),
        ("partition-spec", if partition == Partition::Day { DAY_PARTITION_SPEC.to_string() } else { "[]".to_string() }),
        ("partition-spec-id", "0".to_string()),
        ("format-version", "2".to_string()),
        ("content", "data".to_string()),
    ];
    let schema = match (partition, indexed) {
        (Partition::None, 0) => MANIFEST_ENTRY_SCHEMA,
        (Partition::None, 2) => MANIFEST_ENTRY_SCHEMA_INDEXED_BEFORE_TAIL,
        (Partition::None, _) => MANIFEST_ENTRY_SCHEMA_INDEXED,
        (Partition::Day, 0) => MANIFEST_ENTRY_SCHEMA_DAY,
        (Partition::Day, 2) => MANIFEST_ENTRY_SCHEMA_DAY_INDEXED_BEFORE_TAIL,
        (Partition::Day, _) => MANIFEST_ENTRY_SCHEMA_DAY_INDEXED,
    };
    container(schema, &meta, count, entries)
}

/// An entry for a manifest that lists what other manifests listed before
/// it: the file's `data_file` record as its first manifest wrote it, the
/// snapshot that added the file and the sequence numbers it was added
/// under.
struct Kept<'a> {
    snapshot: i64,
    sequence: i64,
    file_sequence: i64,
    data: &'a [u8],
    /// The fields the record has for its file's index.
    indexed: u8,
    /// The snapshot that writes the manifest takes the file out of the table.
    gone: bool,
}

/// A manifest of snapshot `snapshot_id` that lists files other manifests
/// listed before it, see [`Table::regather`]: each as existing, or as
/// deleted by this snapshot. A file's record is copied as it stands, so
/// nothing its first manifest says of it is lost, whatever of that this
/// code reads.
fn encode_gathered(snapshot_id: i64, entries: &[&Kept<'_>], shape: Shape, partition: Partition) -> Vec<u8> {
    let indexed = entries.iter().map(|entry| entry.indexed).max().unwrap_or(0);
    let mut e = Encoder::default();
    for entry in entries {
        // status: EXISTING or DELETED.
        e.int(if entry.gone { 2 } else { 0 });
        e.opt_long(Some(if entry.gone { snapshot_id } else { entry.snapshot }));
        e.opt_long(Some(entry.sequence));
        e.opt_long(Some(entry.file_sequence));
        e.buf.extend_from_slice(entry.data);
        // The fields for a file's index are a record's last: nothing in
        // each that the record was written without.
        for _ in entry.indexed..indexed {
            e.null();
        }
    }
    manifest_container(shape, partition, indexed, entries.len(), &e.buf)
}

pub fn encode_manifest_list(snapshot_id: i64, parent: Option<i64>, sequence_number: i64, manifests: &[ManifestRef]) -> Vec<u8> {
    let mut e = Encoder::default();
    for m in manifests {
        e.string(&m.path);
        e.long(m.length);
        e.int(0); // partition_spec_id
        e.int(0); // content: data
        e.long(m.sequence_number);
        e.long(m.min_sequence_number);
        e.long(m.added_snapshot_id);
        e.int(m.added_files);
        e.int(m.existing_files);
        e.int(m.deleted_files);
        e.long(m.added_rows);
        e.long(m.existing_rows);
        e.long(m.deleted_rows);
        match m.days {
            // One summary per partition field: no nulls, no NaNs, and the
            // first and last day as Iceberg writes a date.
            Some((first, last)) => {
                e.some();
                e.array_start(1);
                e.boolean(false);
                e.some();
                e.boolean(false);
                e.some();
                e.bytes(&first.to_le_bytes());
                e.some();
                e.bytes(&last.to_le_bytes());
                e.array_end();
            }
            None => e.null(),
        }
        e.null(); // key_metadata
    }
    let meta = [
        ("snapshot-id", snapshot_id.to_string()),
        ("parent-snapshot-id", parent.map_or("null".to_string(), |p| p.to_string())),
        ("sequence-number", sequence_number.to_string()),
        ("format-version", "2".to_string()),
    ];
    container(MANIFEST_FILE_SCHEMA, &meta, manifests.len(), &e.buf)
}

/// Read a manifest list written by this code.
pub fn decode_manifest_list(data: &[u8]) -> Result<Vec<ManifestRef>> {
    let file = read_container(data)?;
    if file.meta_str("avro.schema") != Some(MANIFEST_FILE_SCHEMA) {
        bail!("manifest list was written with a different schema; another engine has rewritten this table's metadata");
    }
    let mut out = Vec::new();
    for (count, block) in file.blocks {
        let mut d = Decoder::new(block);
        for _ in 0..count {
            let path = d.string()?.to_string();
            let length = d.long()?;
            let (_spec, _content) = (d.int()?, d.int()?);
            let mut m = ManifestRef {
                path,
                length,
                sequence_number: d.long()?,
                min_sequence_number: d.long()?,
                added_snapshot_id: d.long()?,
                added_files: d.int()?,
                existing_files: d.int()?,
                deleted_files: d.int()?,
                added_rows: d.long()?,
                existing_rows: d.long()?,
                deleted_rows: d.long()?,
                days: None,
            };
            if d.is_some()? {
                let day = |bytes: &[u8]| -> Result<i32> { Ok(i32::from_le_bytes(bytes.try_into().context("a date bound is four bytes")?)) };
                let unexpected = || anyhow!("manifest list entry carries partition summaries this code does not write");
                if d.block_len()? != 1 || d.boolean()? || !d.is_some()? || d.boolean()? {
                    return Err(unexpected());
                }
                let first = if d.is_some()? { day(d.bytes()?)? } else { return Err(unexpected()) };
                let last = if d.is_some()? { day(d.bytes()?)? } else { return Err(unexpected()) };
                if d.block_len()? != 0 {
                    return Err(unexpected());
                }
                m.days = Some((first, last));
            }
            if d.is_some()? {
                bail!("manifest list entry carries fields this code does not write");
            }
            out.push(m);
        }
    }
    Ok(out)
}

/// A data file of a snapshot, as its manifest lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveFile {
    /// Fully qualified location.
    pub path: String,
    pub rows: u64,
    pub size: u64,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub sorted: bool,
    pub day: Option<i32>,
    pub index: Option<IndexFile>,
}

impl LiveFile {
    /// The file as a manifest entry needs it, without per-column figures.
    fn as_data_file(&self) -> DataFile {
        DataFile {
            path: self.path.clone(),
            size: self.size,
            rows: self.rows,
            min_ts_ns: self.min_ts_ns,
            max_ts_ns: self.max_ts_ns,
            sorted: self.sorted,
            day: self.day,
            stats: None,
            index: self.index.clone(),
            index_blob: None,
        }
    }
}

/// Read a manifest written by this code: the files it lists that are part of
/// the table.
pub fn decode_manifest(data: &[u8], shape: Shape) -> Result<Vec<LiveFile>> {
    let file = read_container(data)?;
    Ok(manifest_entries(&file, shape)?.1.into_iter().map(|entry| entry.file).collect())
}

/// One entry of a manifest, for a file that is part of the table.
struct Entry<'a> {
    /// The snapshot that added the file.
    snapshot: Option<i64>,
    /// The file's data sequence number and its own, where the entry says
    /// them: one that adds its file leaves both to the manifest list.
    sequence: Option<i64>,
    file_sequence: Option<i64>,
    /// The entry's `data_file` record, as it is encoded.
    data: &'a [u8],
    file: LiveFile,
}

/// The entries of a manifest written by this code for the files that are
/// part of the table, and how many fields each has for its file's index.
fn manifest_entries<'a>(file: &Container<'a>, shape: Shape) -> Result<(u8, Vec<Entry<'a>>)> {
    let (by_day, indexed): (bool, u8) = match file.meta_str("avro.schema") {
        Some(MANIFEST_ENTRY_SCHEMA) => (false, 0),
        Some(MANIFEST_ENTRY_SCHEMA_INDEXED_BEFORE_TAIL) => (false, 2),
        Some(MANIFEST_ENTRY_SCHEMA_INDEXED) => (false, 3),
        Some(MANIFEST_ENTRY_SCHEMA_DAY) => (true, 0),
        Some(MANIFEST_ENTRY_SCHEMA_DAY_INDEXED_BEFORE_TAIL) => (true, 2),
        Some(MANIFEST_ENTRY_SCHEMA_DAY_INDEXED) => (true, 3),
        _ => bail!("manifest was written with a different schema; another engine has rewritten this table's metadata"),
    };
    let (_, timestamp_ns_id) = shape.timestamp_field_ids();
    // An Avro map with integer keys, or nothing.
    fn skip_counts(d: &mut Decoder) -> Result<()> {
        if d.is_some()? {
            loop {
                let n = d.block_len()?;
                if n == 0 {
                    break;
                }
                for _ in 0..n {
                    d.int()?;
                    d.long()?;
                }
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    for &(count, block) in &file.blocks {
        let mut d = Decoder::new(block);
        for _ in 0..count {
            let status = d.int()?;
            let (snapshot, sequence, file_sequence) = (d.opt_long()?, d.opt_long()?, d.opt_long()?);
            let from = d.pos();
            if d.int()? != 0 {
                bail!("manifest lists something other than a data file");
            }
            let path = d.string()?.to_string();
            let _format = d.string()?;
            let day = if by_day { d.opt_long()?.map(|day| day as i32) } else { None };
            let (rows, size) = (d.long()? as u64, d.long()? as u64);
            for _ in 0..4 {
                skip_counts(&mut d)?;
            }
            let mut bounds = [None, None];
            for bound in &mut bounds {
                if d.is_some()? {
                    loop {
                        let n = d.block_len()?;
                        if n == 0 {
                            break;
                        }
                        for _ in 0..n {
                            let (id, value) = (d.int()?, d.bytes()?);
                            if id == timestamp_ns_id {
                                *bound = Some(i64::from_le_bytes(value.try_into().context("a time bound is eight bytes")?));
                            }
                        }
                    }
                }
            }
            if d.is_some()? {
                d.bytes()?; // key_metadata
            }
            for _ in 0..2 {
                // split_offsets, equality_ids
                if d.is_some()? {
                    loop {
                        let n = d.block_len()?;
                        if n == 0 {
                            break;
                        }
                        for _ in 0..n {
                            d.long()?;
                        }
                    }
                }
            }
            let sorted = d.opt_long()? == Some(i64::from(SORTED_ORDER_ID));
            let index = if indexed > 0 {
                let path = if d.is_some()? { Some(d.string()?.to_string()) } else { None };
                let size = d.opt_long()?;
                let tail = if indexed > 2 { d.opt_long()? } else { None };
                path.map(|path| IndexFile { path, size: size.unwrap_or(0) as u64, tail: tail.unwrap_or(0) as u64 })
            } else {
                None
            };
            let data = &block[from..d.pos()];
            // 2 is a file the snapshot removed.
            if status != 2 {
                let (min_ts_ns, max_ts_ns) = (bounds[0].context("a data file without its earliest time")?, bounds[1].context("a data file without its latest time")?);
                out.push(Entry { snapshot, sequence, file_sequence, data, file: LiveFile { path, rows, size, min_ts_ns, max_ts_ns, sorted, day, index } });
            }
        }
    }
    Ok((indexed, out))
}

/// [`manifest_entries`] of a manifest of the table in `store`, if its files
/// are those the table's own list `says`. No sum tells a changed bit of a
/// manifest: another name of the table's own, another size or time.
fn entries_as_said<'a>(data: &'a [u8], says: &[LiveFile], shape: Shape, store: &Store) -> Result<(u8, Vec<Entry<'a>>)> {
    let (indexed, entries) = manifest_entries(&read_container(data)?, shape)?;
    if entries.len() != says.len() {
        bail!("it lists {} files, and the table's list says {}", entries.len(), says.len());
    }
    for (Entry { file, .. }, says) in entries.iter().zip(says) {
        // The list beside what a gathering writes has a sum, and is believed whatever it names.
        for url in std::iter::once(&file.path).chain(file.index.as_ref().map(|index| &index.path)) {
            inside(store, url)?;
        }
        if file != says {
            bail!("it lists {file:?}, and the table's list says {says:?}");
        }
    }
    Ok((indexed, entries))
}

/// What a reader needs of the table's current snapshot.
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub version: u64,
    pub snapshot_id: i64,
    pub rows: u64,
    pub files: Vec<LiveFile>,
    /// The index of every file holds every word and its positions.
    pub positions: bool,
    /// The columns whose values are terms of every file's index.
    pub fields: Vec<String>,
    /// The files came from the version's file list, not from its manifests.
    pub listed: bool,
    /// The table's term packs, see [`crate::pack`]: where each is, in full,
    /// and what the table says of it.
    pub packs: Vec<PackRef>,
    /// The gathered manifests whose files the version's list names apart,
    /// each by its location: what this process keeps the files of once it
    /// has read them ([`forget_gathered_at`]). None for a version read from
    /// its manifests.
    pub gathered: Vec<String>,
    /// Where the version's metadata is, in full, of a table kept in a
    /// catalog: what the catalog named.
    pub metadata: Option<String>,
}

/// The layout of a file list this code writes: one that may name the files
/// of a gathered manifest apart.
const FILE_LIST_FORMAT: u32 = 2;

/// Whether a file list is of a layout this code reads: its own, and the one
/// before it, which holds every file itself.
fn readable(format: u32) -> bool {
    format == 1 || format == FILE_LIST_FORMAT
}

/// A table with more files than this outside its gathered manifests gets no
/// file list: every commit writes those again. The files of a gathered
/// manifest are listed beside it, once, and do not count.
const FILE_LIST_MAX_FILES: usize = 200_000;

/// Whether what the fixed name of the newest file list holds says that
/// the version it was written for has no list: a writing of no bytes,
/// which is what [`Store::unwrite`] leaves there in Google Cloud Storage
/// where it deletes the name elsewhere. It is no list of no files, and a
/// reader that finds it goes on as it does where the name is not there.
/// No bytes, because nothing that reads a list, of this release or a
/// later one, can make a list of them, whatever it knows of what else
/// the object says.
pub fn no_list(bytes: &[u8]) -> bool {
    bytes.is_empty()
}

/// Every data file of one metadata version, in one object beside it:
/// `metadata/v{N}.files.json.zst`. It is what the manifests of version N say,
/// written down again where one request finds it. The table is whole without
/// it: whoever has read version N writes the same list, so it is put without
/// a condition after the commit, and a version that has none is read from
/// its manifests.
#[derive(Debug, Serialize, Deserialize)]
struct FileList {
    format: u32,
    version: u64,
    /// -1 for a table that has no snapshot yet.
    snapshot_id: i64,
    shape: String,
    rows: u64,
    positions: bool,
    fields: Vec<String>,
    /// The table's term packs: where each is, as files' paths are given, and
    /// what the table says of it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    packs: Vec<PackRef>,
    /// Where the version's metadata is, relative to the table's location, for
    /// a table kept in a catalog: two versions can have one number there. No
    /// release before 1.0.5 says it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metadata: Option<String>,
    /// In the order of the manifest list.
    manifests: Vec<ListedManifest>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ListedManifest {
    /// Relative to the table's location, as is every path of the list that
    /// lies under it.
    path: String,
    #[serde(default)]
    files: Vec<ListedFile>,
    /// For a gathered manifest, in place of its files: how many it lists
    /// and the rows they hold. The files are in the object beside the
    /// manifest, see [`part_name`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    apart: Option<(u64, u64)>,
}

/// The files of one gathered manifest as a [`FileList`] would hold them,
/// in an object beside the manifest: written once, when the manifest is,
/// and named by the file list of every version that has the manifest. A
/// table whose files are nearly all in gathered manifests so writes a file
/// list of a few of them at each commit, and a reader that follows the
/// table reads each of the others once.
#[derive(Debug, Serialize, Deserialize)]
struct FilePart {
    format: u32,
    files: Vec<ListedFile>,
}

/// How a list of files is stored, a version's and a gathered manifest's: a
/// frame of zstd that ends with a sum of what it holds. Whatever reads such
/// a frame compares the two, every release of this program among it, so a
/// list with a bit of it changed is no list to anyone. Up to 1.0.2 there was
/// no sum, and a changed bit could make a file's smallest time another, and
/// the questions that wanted the file passed it over; or its name, and
/// upkeep deleted the file as one no version names. Who may go by such a
/// list is [`Lists`].
fn list_frame(json: &[u8]) -> Result<Vec<u8>> {
    let mut frame = zstd::bulk::Compressor::new(3)?;
    frame.set_parameter(zstd::zstd_safe::CParameter::ChecksumFlag(true))?;
    Ok(frame.compress(json)?)
}

/// The same without a sum: a list nobody but a reader is to go by, see
/// [`settled`].
fn unsummed_frame(json: &[u8]) -> Result<Vec<u8>> {
    Ok(zstd::bulk::compress(json, 3)?)
}

/// Whether a list of files ends with a sum, by the bit of the frame's
/// header that says so. A list that has the bit by damage has no sum behind
/// it, and cannot be read.
fn has_sum(frame: &[u8]) -> bool {
    frame.get(4).is_some_and(|header| header & 4 != 0)
}

/// Which lists of files are gone by.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Lists {
    /// Any that can be read: a reader, which writes nothing and deletes
    /// nothing. The list is what spares it the table's manifests.
    Any,
    /// Those with a sum: upkeep, whose word a delete is, and a writer, whose
    /// next list has a sum and would vouch for what it took from one that
    /// has none. Where there is no such list the manifests are read, and
    /// held against one without a sum ([`settled`]).
    Summed,
}

/// The text of a stored list of files. A list says the name of each of its
/// files, which is some ten times as long as what is stored of it: one that
/// comes to a thousand times what is stored, and to more than 16 MiB, is no
/// list, and is not unpacked past that.
fn list_text(frame: &[u8]) -> Result<Vec<u8>> {
    Ok(crate::seg2::unzstd_within(frame, frame.len().saturating_mul(1000).max(16 << 20))?)
}

/// The lists of files that were there and could not be read, or did not
/// count the rows they say, since this process began: each was passed over
/// for what says the same, the manifests in the end. And the times a
/// manifest was left out of a gathering ([`Table::regather`]).
static LISTS_PASSED_OVER: Told = Told(AtomicU64::new(0), AtomicU64::new(0));

/// How many lists of files this process has passed over.
pub fn lists_passed_over() -> u64 {
    LISTS_PASSED_OVER.0.load(Relaxed)
}

/// What `decode` makes of a list that was read, named `what` in the table at
/// `store`: `None`, counted and said, where that is nothing.
fn sound<T>(store: &Store, what: std::fmt::Arguments<'_>, decoded: Result<T>) -> Option<T> {
    decoded.map_err(|err| LISTS_PASSED_OVER.more(format_args!("{what} of {} cannot be read, and what else says the same is read instead: {err:#}", store.url))).ok()
}

/// A list without a sum says other files than the manifest it is of, and is
/// what is damaged: counted and said.
fn passed_over(store: &Store, manifest: &str) {
    LISTS_PASSED_OVER.more(format_args!("a list of the files of {manifest} that an earlier release wrote, without a sum, does not say what the manifest says, in {}: the list is damaged, and is passed over", store.url));
}

/// How far the files of a manifest are to be gone by.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Word {
    /// Fit to be written on in a list with a sum.
    Good,
    /// A list without a sum says so, the manifest does not or cannot be
    /// read, and the store does not tell which is right. A reader goes by
    /// the list, as up to 1.0.2; nothing written from it has a sum. `alike`:
    /// both name the same objects, so what they do not name is no matter.
    Doubted { alike: bool },
}

/// The files of a manifest, where a list without a sum may say (`said`) what
/// the manifest does (`read`). Either may be damaged, and neither has a sum
/// that would tell, nor is one to be sealed on its own word. Where they
/// differ the store is asked which one it bears out ([`borne_out`]).
async fn settled(store: &Store, manifest: &str, said: Option<Vec<LiveFile>>, read: Result<Vec<LiveFile>>) -> Result<(Vec<LiveFile>, Word)> {
    let Some(said) = said.filter(|said| read.as_ref().ok() != Some(said)) else { return Ok((read?, Word::Good)) };
    let list = borne_out(store, &said, read.as_ref().ok().map(Vec::as_slice)).await?;
    let own = match &read {
        Ok(files) => borne_out(store, files, Some(&said)).await?,
        Err(_) => false,
    };
    let why = match &read {
        Ok(_) => "does not say what a list of its files says that an earlier release wrote".to_string(),
        Err(err) => format!("cannot be read ({err:#}), and a list of its files that an earlier release wrote can"),
    };
    match read {
        Ok(files) if own && !list => {
            passed_over(store, manifest);
            Ok((files, Word::Good))
        }
        _ if list && !own => {
            eprintln!("the manifest {manifest} of {} is damaged: it {why}. The files in the store are as the list says, which is gone by", store.url);
            Ok((said, Word::Good))
        }
        read => {
            fn names(files: &[LiveFile]) -> Vec<(&str, u64, Option<(&str, u64)>)> {
                files.iter().map(|file| (file.path.as_str(), file.size, file.index.as_ref().map(|index| (index.path.as_str(), index.size)))).collect()
            }
            eprintln!("the manifest {manifest} of {} {why}: one of the two is damaged, and the files in the store do not tell which. The list is gone by as before, and none is written with a sum", store.url);
            let alike = read.is_ok_and(|files| names(&files) == names(&said));
            Ok((said, Word::Doubted { alike }))
        }
    }
}

/// Whether the store bears out what `files` says and `others` does not:
/// what says of the same files otherwise, or cannot be read.
async fn borne_out(store: &Store, files: &[LiveFile], others: Option<&[LiveFile]>) -> Result<bool> {
    let mut named = HashSet::new();
    if !files.iter().flat_map(|file| std::iter::once(&file.path).chain(file.index.as_ref().map(|index| &index.path))).all(|url| named.insert(url)) {
        return Ok(false);
    }
    let mut asked: Vec<BoxFuture<'static, Result<bool>>> = Vec::new();
    for (n, file) in files.iter().enumerate() {
        let other = others.and_then(|others| others.get(n));
        if other != Some(file) {
            let (store, file, other) = (store.clone(), file.clone(), other.cloned());
            asked.push(async move { is_so(&store, &file, other.as_ref()).await }.boxed());
        }
    }
    let mut asked = stream::iter(asked).buffer_unordered(16);
    while let Some(so) = asked.try_next().await? {
        if !so {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether `file` is as it is said to be, where `other` says otherwise: it
/// and its index are in the store, of the sizes said, and its rows, their
/// first and last times and that they are in order are what its own footer
/// says. What is not said of it, an index or a day, is not so where `other`
/// says it and it is.
pub(crate) async fn is_so(store: &Store, file: &LiveFile, other: Option<&LiveFile>) -> Result<bool> {
    let is_there = async |url: &str, size: u64| -> Result<bool> {
        let Ok(relative) = inside(store, url) else { return Ok(false) };
        match store.store.head(&store.key(&relative)).await {
            Ok(object) => Ok(object.size == size),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(err) => Err(err).with_context(|| format!("look for {url}")),
        }
    };
    let index = match (&file.index, other.and_then(|other| other.index.as_ref())) {
        (Some(index), _) => is_there(&index.path, index.size).await?,
        (None, Some(theirs)) => !is_there(&theirs.path, theirs.size).await?,
        (None, None) => true,
    };
    if !index || !is_there(&file.path, file.size).await? {
        return Ok(false);
    }
    let footer = match crate::merge::fetch_footer(store, &file.path, file.size, 64 << 10).await {
        Ok(footer) => footer,
        // It was there a moment ago: the store did not answer, or what it has is no data file.
        Err(err) if err.chain().any(|cause| cause.is::<object_store::Error>()) => return Err(err),
        Err(_) => return Ok(false),
    };
    let column = |name: &str| footer.file_metadata().schema_descr().columns().iter().position(|column| column.path().string() == name);
    let Some(ns) = column(crate::batch::col::TIMESTAMP_NS) else { return Ok(false) };
    let mut times: Option<(i64, i64)> = None;
    for group in footer.row_groups() {
        let Some(parquet::file::statistics::Statistics::Int64(said)) = group.column(ns).statistics() else { return Ok(false) };
        let (Some(&min), Some(&max)) = (said.min_opt(), said.max_opt()) else { return Ok(false) };
        times = Some(times.map_or((min, max), |(first, last)| (first.min(min), last.max(max))));
    }
    let in_order = footer.row_groups().iter().all(|group| {
        let first = group.sorting_columns().and_then(|columns| columns.first());
        first.is_some_and(|first| !first.descending && [Some(ns), column(crate::batch::col::TIMESTAMP)].contains(&Some(first.column_idx as usize)))
    });
    let of_day = |day: i32| [file.min_ts_ns, file.max_ts_ns].iter().all(|at| at.div_euclid(crate::batch::DAY_NS) == i64::from(day));
    let day = match (file.day, other.and_then(|other| other.day)) {
        (Some(day), _) => of_day(day),
        (None, Some(theirs)) => !of_day(theirs),
        (None, None) => true,
    };
    let rows = footer.file_metadata().num_rows() == file.rows as i64;
    Ok(rows && times == Some((file.min_ts_ns, file.max_ts_ns)) && (in_order || !file.sorted) && day)
}

impl FilePart {
    fn of(store: &Store, files: &[LiveFile]) -> FilePart {
        FilePart { format: FILE_LIST_FORMAT, files: files.iter().map(|file| ListedFile::of(store, file)).collect() }
    }

    fn encode(&self) -> Result<Vec<u8>> {
        list_frame(&serde_json::to_vec(self)?)
    }

    fn decode(bytes: &[u8]) -> Result<FilePart> {
        let json = list_text(bytes).context("decompress the list of a gathered manifest's files")?;
        serde_json::from_slice(&json).context("parse the list of a gathered manifest's files")
    }
}

/// Where a manifest is written that lists what others listed before it,
/// see [`Table::regather`]: `n` tells those of one snapshot apart.
fn gathered_name(tag: &str, n: usize) -> String {
    format!("metadata/{tag}-{n:04}-g0.avro")
}

/// Whether a manifest is one that lists what others listed before it, by
/// its name. No merge takes the files of one.
pub fn is_gathered(path: &str) -> bool {
    path.ends_with("-g0.avro")
}

/// Where the files of the gathered manifest at `manifest` are listed once
/// more, see [`FilePart`]: `None` for any other manifest.
pub fn part_name(manifest: &str) -> Option<String> {
    manifest.strip_suffix(".avro").filter(|_| is_gathered(manifest)).map(|name| format!("{name}.files.json.zst"))
}

/// A gathered manifest as a version names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatheredRef {
    /// Relative to the table's location.
    pub path: String,
    /// The files it lists and their rows, as the version says.
    pub files: u64,
    pub rows: u64,
    /// Its bytes, where the version's manifest list was read: a file list
    /// does not say.
    pub length: Option<i64>,
}

impl GatheredRef {
    fn of(store: &Store, manifest: &ManifestRef) -> Result<GatheredRef> {
        Ok(GatheredRef {
            path: inside(store, &manifest.path)?,
            files: (i64::from(manifest.added_files) + i64::from(manifest.existing_files)) as u64,
            rows: (manifest.added_rows + manifest.existing_rows) as u64,
            length: Some(manifest.length),
        })
    }
}

/// The files of a gathered manifest, as this process has read them.
#[derive(Clone)]
struct Gathered {
    files: Arc<Vec<LiveFile>>,
    beside: Beside,
}

/// What the store has beside a gathered manifest, see [`FilePart`].
#[derive(Clone, Copy, PartialEq)]
enum Beside {
    /// A list with a sum, which the files are from.
    Summed,
    /// A list without one, which the files are from: a reader's.
    Unsummed,
    /// None that is gone by on its own word. The files are the manifest's,
    /// or as the store bears them out, and whoever writes the table writes
    /// the list again, see [`Table::seal_gathered`].
    Wanting,
    /// A list without one, which the files are from, and which the manifest
    /// does not bear out: it stays as it is, see [`Word::Doubted`].
    Doubted { alike: bool },
}

type GatheredFiles = std::sync::Mutex<HashMap<String, Gathered>>;

/// The files of the gathered manifests this process has read, by each
/// manifest's location. A manifest never changes.
fn gathered_cache() -> &'static GatheredFiles {
    static READ: std::sync::OnceLock<GatheredFiles> = std::sync::OnceLock::new();
    READ.get_or_init(Default::default)
}

/// The files of a gathered manifest: from what this process has read, else
/// from the list beside it, if that is one of `lists`, else from the
/// manifest itself. `None` when the store has neither, and an error
/// ([`NotAsSaid`]) when what it has is not of as many files and rows as
/// `manifest` says.
async fn gathered_files(store: &Store, manifest: &GatheredRef, shape: Shape, lists: Lists) -> Result<Option<Gathered>> {
    let url = store.url_for(&manifest.path);
    let as_said = |files: &[LiveFile]| counts(&manifest.path, files, manifest.files, manifest.rows);
    if let Some(read) = gathered_cache().lock().expect("gathered files").get(&url).filter(|read| lists == Lists::Any || read.beside != Beside::Unsummed) {
        return as_said(&read.files).map(|()| Some(read.clone()));
    }
    // What the list beside it says, and whether it has a sum.
    let part = match part_name(&manifest.path) {
        Some(part) => get(store, &store.key(&part)).await?.and_then(|bytes| {
            let listed = sound(store, format_args!("the list {part}"), FilePart::decode(&bytes)).filter(|part| readable(part.format))?;
            Some((has_sum(&bytes), listed.files.into_iter().map(|file| file.live(store)).collect::<Vec<_>>()))
        }),
        None => None,
    };
    let read = match part {
        Some((true, files)) => Gathered { files: Arc::new(files), beside: Beside::Summed },
        Some((false, files)) if lists == Lists::Any => Gathered { files: Arc::new(files), beside: Beside::Unsummed },
        part => {
            let said = part.map(|(_, said)| said).filter(|said| as_said(said).is_ok() || { passed_over(store, &manifest.path); false });
            let read = match get(store, &store.key(&manifest.path)).await? {
                Some(bytes) => manifest.length.map_or(Ok(()), |length| whole(&manifest.path, &bytes, length)).and_then(|()| decode_manifest(&bytes, shape)).and_then(|files| as_said(&files).map(|()| files)),
                None if said.is_none() => return Ok(None),
                None => Err(anyhow!("the store does not have it")),
            };
            let (files, word) = settled(store, &manifest.path, said, read).await?;
            let beside = match word {
                Word::Good => Beside::Wanting,
                Word::Doubted { alike } => Beside::Doubted { alike },
            };
            Gathered { files: Arc::new(files), beside }
        }
    };
    as_said(&read.files)?;
    gathered_cache().lock().expect("gathered files").insert(url, read.clone());
    Ok(Some(read))
}

/// Let go of what this process has read of the table's gathered manifests
/// that `current` does not name.
fn forget_gathered(store: &Store, current: &HashSet<&str>) {
    let under = format!("{}/metadata/", store.url.trim_end_matches('/'));
    gathered_cache().lock().expect("gathered files").retain(|path, _| !path.starts_with(&under) || current.contains(path.as_str()));
}

/// Let go of what this process has read of the gathered manifests at
/// `gone`, each by its location ([`Snapshot::gathered`]), but for those
/// `kept` wants. For a reader that lets go of a version it read beside the
/// table's newest ([`read_snapshot_at`]): what such a version alone names
/// is let go by no read of a newest list where the reader follows the
/// table no further, or the newest has no list, and would stay for as long
/// as the process runs.
pub fn forget_gathered_at<'a>(gone: impl IntoIterator<Item = &'a str>, kept: impl Fn(&str) -> bool) {
    let mut read = gathered_cache().lock().expect("gathered files");
    for path in gone.into_iter().filter(|path| !kept(path)) {
        read.remove(path);
    }
}

/// How many gathered manifests of the table at `store` this process keeps
/// the files of, and how many files those are.
pub fn gathered_kept(store: &Store) -> (usize, usize) {
    let under = format!("{}/metadata/", store.url.trim_end_matches('/'));
    let read = gathered_cache().lock().expect("gathered files");
    let of_table = || read.iter().filter(|(path, _)| path.starts_with(&under));
    (of_table().count(), of_table().map(|(_, read)| read.files.len()).sum())
}

#[derive(Debug, Serialize, Deserialize)]
struct ListedFile {
    path: String,
    rows: u64,
    size: u64,
    min_ts_ns: i64,
    max_ts_ns: i64,
    sorted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    day: Option<i32>,
    /// The file's index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    index: Option<ListedIndex>,
}

/// A file's index as a file list holds it: where it is, its size and, where
/// the table says, the bytes at its end that hold its directory.
#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
enum ListedIndex {
    Tailed(String, u64, u64),
    Sized(String, u64),
}

fn file_list_key(store: &Store, version: u64) -> StorePath {
    store.key(&format!("metadata/v{version}.files.json.zst"))
}

/// The newest version's file list once more, under a name that does not
/// change: what a reader that knows nothing of the table asks for first.
pub const CURRENT_LIST: &str = "metadata/current.files.json.zst";

fn current_list_key(store: &Store) -> StorePath {
    store.key(CURRENT_LIST)
}

/// A location as a file list holds it: without the table's own.
fn shorten(store: &Store, url: &str) -> String {
    match url.strip_prefix(store.url.trim_end_matches('/')).and_then(|rest| rest.strip_prefix('/')) {
        Some(relative) => relative.to_string(),
        None => url.to_string(),
    }
}

fn lengthen(store: &Store, path: &str) -> String {
    if path.contains("://") {
        path.to_string()
    } else {
        store.url_for(path)
    }
}

impl ListedFile {
    fn of(store: &Store, file: &LiveFile) -> ListedFile {
        ListedFile {
            path: shorten(store, &file.path),
            rows: file.rows,
            size: file.size,
            min_ts_ns: file.min_ts_ns,
            max_ts_ns: file.max_ts_ns,
            sorted: file.sorted,
            day: file.day,
            index: file.index.as_ref().map(|index| match index.tail {
                0 => ListedIndex::Sized(shorten(store, &index.path), index.size),
                tail => ListedIndex::Tailed(shorten(store, &index.path), index.size, tail),
            }),
        }
    }

    fn live(self, store: &Store) -> LiveFile {
        LiveFile {
            path: lengthen(store, &self.path),
            rows: self.rows,
            size: self.size,
            min_ts_ns: self.min_ts_ns,
            max_ts_ns: self.max_ts_ns,
            sorted: self.sorted,
            day: self.day,
            index: self.index.map(|index| match index {
                ListedIndex::Sized(path, size) => IndexFile { path: lengthen(store, &path), size, tail: 0 },
                ListedIndex::Tailed(path, size, tail) => IndexFile { path: lengthen(store, &path), size, tail },
            }),
        }
    }
}

impl FileList {
    /// Whether the list is of the version whose metadata is at `location`, as
    /// far as it says.
    fn is_of(&self, store: &Store, location: Option<&str>) -> bool {
        match (&self.metadata, location) {
            (Some(of), Some(location)) => *of == shorten(store, location),
            _ => true,
        }
    }

    fn encode(&self) -> Result<Vec<u8>> {
        list_frame(&serde_json::to_vec(self)?)
    }

    fn decode(bytes: &[u8]) -> Result<FileList> {
        let json = list_text(bytes).context("decompress the file list")?;
        serde_json::from_slice(&json).context("parse the file list")
    }

    /// The files of each manifest the list names, in the list's order, each
    /// with its manifest's location: taken out of the list. The files of a
    /// gathered manifest are read from the object beside it unless this
    /// process has read them. `None` when they are not to be had, or are
    /// not as many files and rows as the list says.
    ///
    /// With `newest`, what this process has read of gathered manifests the
    /// list does not name is let go: the list is the table's newest, and
    /// nothing later names them. Not so for the list of an earlier version
    /// read beside the newest ([`read_snapshot_at`]), which would let go of
    /// what the newest names and the earlier did not yet. `lists` says
    /// which lists of gathered manifests are gone by ([`Lists`]).
    async fn groups(&mut self, store: &Store, shape: Shape, newest: bool, lists: Lists) -> Result<Option<Vec<(String, Arc<Vec<LiveFile>>)>>> {
        let manifests = std::mem::take(&mut self.manifests);
        let mut fetches: Vec<BoxFuture<'static, Result<Option<Arc<Vec<LiveFile>>>>>> = Vec::new();
        for manifest in &manifests {
            let Some((files, rows)) = manifest.apart else { continue };
            let (store, gathered) = (store.clone(), GatheredRef { path: inside(store, &manifest.path)?, files, rows, length: None });
            fetches.push(
                async move {
                    match gathered_files(&store, &gathered, shape, lists).await {
                        Err(err) if err.is::<NotAsSaid>() => Ok(None),
                        read => Ok(read?.map(|read| read.files)),
                    }
                }
                .boxed(),
            );
        }
        let mut apart = stream::iter(fetches).buffered(64).try_collect::<Vec<_>>().await?.into_iter();
        let mut groups = Vec::with_capacity(manifests.len());
        for manifest in manifests {
            let path = lengthen(store, &manifest.path);
            let files = match manifest.apart {
                Some(_) => match apart.next().flatten() {
                    Some(files) => files,
                    None => return Ok(None),
                },
                None => Arc::new(manifest.files.into_iter().map(|f| f.live(store)).collect()),
            };
            groups.push((path, files));
        }
        if newest {
            forget_gathered(store, &groups.iter().map(|(path, _)| path.as_str()).collect());
        }
        Ok(Some(groups))
    }

    /// The snapshot the list describes, if it is of a table of `shape` and
    /// lists as many rows as it says the table holds. `None` when it does
    /// not, and when it names the files of a gathered manifest and they
    /// cannot be read: the manifests say the same.
    async fn checked(self, store: &Store, shape: Shape) -> Result<Option<Snapshot>> {
        self.checked_as(store, shape, true).await
    }

    /// [`FileList::checked`], of the table's newest version or, with
    /// `newest` false, of an earlier one read beside it.
    async fn checked_as(mut self, store: &Store, shape: Shape, newest: bool) -> Result<Option<Snapshot>> {
        if self.shape != shape.to_string() {
            ensure!(self.shape != "events", an_events_table(&format!("at {}", store.url)));
            bail!("the table at {} does not have the columns of the {shape} shape", store.url);
        }
        let gathered: Vec<String> = self.manifests.iter().filter(|manifest| manifest.apart.is_some()).map(|manifest| lengthen(store, &manifest.path)).collect();
        let Some(groups) = self.groups(store, shape, newest, Lists::Any).await? else {
            eprintln!("the file list of version {} of {} names files listed apart that cannot be read, reading the manifests instead", self.version, store.url);
            return Ok(None);
        };
        let files: Vec<LiveFile> = groups.iter().flat_map(|(_, files)| files.iter().cloned()).collect();
        let listed: u64 = files.iter().map(|f| f.rows).sum();
        if listed != self.rows {
            LISTS_PASSED_OVER.more(format_args!("the file list of version {} of {} lists {listed} rows and says the table holds {}, reading the manifests instead", self.version, store.url, self.rows));
            return Ok(None);
        }
        let packs = self.packs.into_iter().map(|pack| PackRef { path: lengthen(store, &pack.path), ..pack }).collect();
        Ok(Some(Snapshot { version: self.version, snapshot_id: self.snapshot_id, rows: self.rows, files, positions: self.positions, fields: self.fields, listed: true, packs, gathered, metadata: None }))
    }
}

async fn read_hint(store: &Store) -> Result<Option<u64>> {
    Ok(get(store, &store.key("metadata/version-hint.text")).await?.as_deref().and_then(hint_version))
}

/// Whether the table has a metadata file of `version`: one request. A
/// reader that holds version n learns from this, asked of n + 1, whether
/// the table has moved on.
pub async fn has_version(store: &Store, version: u64) -> Result<bool> {
    if let Some(pointer) = &store.pointer {
        return Ok(pointer.current().await?.is_some_and(|at| at.version >= version));
    }
    match store.store.head(&Table::metadata_key(store, version)).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(err) => Err(err).with_context(|| format!("look for version {version} of the table at {}", store.url)),
    }
}

/// Read the table's current snapshot: every data file it holds. `None` when
/// there is no table at the location.
///
/// Two rounds of requests for a table nobody is writing to: the version
/// hint, then that version's file list together with the version after it,
/// which is not there. A hint that is behind costs a round for each version
/// it is behind by, and a version without a file list is read from its
/// manifests, see [`read_snapshot_from_manifests`].
pub async fn read_snapshot(store: &Store, shape: Shape) -> Result<Option<Snapshot>> {
    if let Some(pointer) = &store.pointer {
        return read_snapshot_cataloged(store, pointer, shape, true).await;
    }
    let hinted = read_hint(store).await?;
    read_snapshot_hinted(store, shape, hinted).await
}

/// The same in one round of requests, where the table's writer keeps its
/// newest file list under a fixed name: that list is asked for together
/// with the hint, and taken unless the hint names a later version. The
/// list is written after its commit, like the hint, so a version may have
/// followed it that neither says: the answer comes with whether the version
/// after it was looked for and not found. When it was not looked for, the
/// caller looks, [`has_version`], while it goes on with what it has.
///
/// A table without such a list is read as [`read_snapshot`] reads it, the
/// hint already in hand.
pub async fn read_snapshot_first(store: &Store, shape: Shape) -> Result<Option<(Snapshot, bool)>> {
    if let Some(pointer) = &store.pointer {
        // The catalog's answer is the newest version: there is none to look past it for.
        return Ok(read_snapshot_cataloged(store, pointer, shape, true).await?.map(|snapshot| (snapshot, true)));
    }
    let current_key = current_list_key(store);
    let (current, hinted) = tokio::join!(get(store, &current_key), read_hint(store));
    let hinted = hinted?;
    // A name that says its version has no list is as one that is not
    // there. What keeps no bytes from being read as a list is that they
    // decode as none, here as in every release: this check only spares
    // the line below, said of a list that cannot be read, which this is
    // not.
    if let Some(bytes) = current?.filter(|bytes| !no_list(bytes)) {
        let list = sound(store, format_args!("the file list {CURRENT_LIST}"), FileList::decode(&bytes));
        match list {
            Some(list) if readable(list.format) && hinted.is_none_or(|hinted| hinted <= list.version) => {
                if let Some(snapshot) = list.checked(store, shape).await? {
                    return Ok(Some((snapshot, false)));
                }
            }
            // Behind the hint, or written some other way, or none: the versioned list says.
            _ => {}
        }
    }
    Ok(read_snapshot_hinted(store, shape, hinted).await?.map(|snapshot| (snapshot, true)))
}

async fn read_snapshot_hinted(store: &Store, shape: Shape, hinted: Option<u64>) -> Result<Option<Snapshot>> {
    let Some(hinted) = hinted else { return manifests_snapshot(store, shape, None).await };
    let (list_key, next_key) = (file_list_key(store, hinted), Table::metadata_key(store, hinted + 1));
    let (list, next) = tokio::join!(get(store, &list_key), get(store, &next_key));
    let (version, list, metadata) = match next? {
        None => (hinted, list?, None),
        Some(mut bytes) => {
            // The hint is behind. Versions are dense: walk forward.
            let mut version = hinted + 1;
            while let Some(later) = get(store, &Table::metadata_key(store, version + 1)).await? {
                (version, bytes) = (version + 1, later);
            }
            (version, get(store, &file_list_key(store, version)).await?, Some(bytes))
        }
    };
    if let Some(bytes) = list {
        let list = sound(store, format_args!("the file list of version {version}"), FileList::decode(&bytes));
        match list {
            Some(list) if readable(list.format) && list.version == version => {
                if let Some(snapshot) = list.checked(store, shape).await? {
                    return Ok(Some(snapshot));
                }
            }
            // Written some other way, or none: the manifests say the same.
            _ => {}
        }
    }
    let newest = match metadata {
        Some(bytes) => Some((version, bytes)),
        None => get(store, &Table::metadata_key(store, version)).await?.map(|bytes| (version, bytes)),
    };
    manifests_snapshot(store, shape, newest).await
}

/// The same from what Iceberg itself keeps, as any reader of the table finds
/// it: the hint with the version after it, the metadata, the manifest list,
/// the manifests. Four rounds of requests.
pub async fn read_snapshot_from_manifests(store: &Store, shape: Shape) -> Result<Option<Snapshot>> {
    if let Some(pointer) = &store.pointer {
        return read_snapshot_cataloged(store, pointer, shape, false).await;
    }
    let hint = read_hint(store).await?;
    let newest = match hint {
        Some(version) => {
            let (this_key, next_key) = (Table::metadata_key(store, version), Table::metadata_key(store, version + 1));
            let (this, next) = tokio::join!(get(store, &this_key), get(store, &next_key));
            match (this?, next?) {
                (Some(bytes), None) => Some((version, bytes)),
                (Some(_), Some(mut bytes)) => {
                    // The hint is behind. Versions are dense: walk forward.
                    let mut version = version + 1;
                    while let Some(later) = get(store, &Table::metadata_key(store, version + 1)).await? {
                        (version, bytes) = (version + 1, later);
                    }
                    Some((version, bytes))
                }
                (None, _) => None,
            }
        }
        None => None,
    };
    manifests_snapshot(store, shape, newest).await
}

/// What [`read_snapshot_at`] found of the version it was asked for.
#[derive(Debug)]
pub enum ReadAt {
    /// The version: every data file it holds.
    Read(Snapshot),
    /// The store does not have the version: there was never such a one, or
    /// the table's upkeep has taken it out. It has no list of files that is
    /// the version's, or has one that names a gathered manifest which is no
    /// longer there, as at the end of a retirement; and no metadata.
    Gone,
    /// The version has no list of files that was read, and this program
    /// cannot name its metadata to look for it: the table is kept in a
    /// catalog, whose metadata files are not named by their version alone,
    /// and this program has not met this one's name
    /// ([`crate::catalog::Pointer::file`]). The store may hold the version,
    /// and may not.
    Unnamed,
}

impl ReadAt {
    /// The version, where it was read.
    pub fn read(self) -> Option<Snapshot> {
        match self {
            ReadAt::Read(snapshot) => Some(snapshot),
            ReadAt::Gone | ReadAt::Unnamed => None,
        }
    }
}

/// Read version `version` of the table, which need not be its newest: every
/// data file that version holds, for a reader that answers from a later or
/// an earlier version and is asked for this one beside it.
///
/// [`ReadAt::Gone`] when the store does not have the version: there was
/// never such a one, or the table's upkeep has taken it out
/// ([`crate::upkeep`]: a version leaves the store once another has stood in
/// its place for the grace period, what it alone named first, then its
/// metadata, then its list). The answer is never the files of a version of
/// another number in its place, and never no files for a version that held
/// some.
///
/// **Whoever asks must hold the answer to what it knows of the version**:
/// how many files it lists and which. A number may be another version's than
/// the one that was meant. On a table without a catalog a version is
/// whatever stands at its name, and a writer that was silent for longer than
/// versions are kept may put one of its own at a name that upkeep has freed,
/// until it finds that out and takes it away; one that such a writer of an
/// earlier release left stays. A reader that is asked for a part of a
/// question is told a digest of the version's list, and refuses the part
/// where the list it read is another.
///
/// One request where the version has a list of its files and `lists` is
/// true; otherwise its metadata and its manifests. A table kept in a
/// catalog names its metadata files otherwise than by their version alone,
/// and of those only the ones this program has met are read: of another,
/// where no list was read, the answer is [`ReadAt::Unnamed`], which says
/// nothing of what the store holds.
///
/// What is not told from here: a version that is being taken out while it
/// is read. Its list goes last, so for a while the list is there and some
/// of what it names is not. Then the list is still the version's files,
/// and whoever reads one of them is told by the store that it is gone; the
/// version without its list is read from its metadata only while the
/// manifests that names are all there, and fails where one is not.
pub async fn read_snapshot_at(store: &Store, shape: Shape, version: u64, lists: bool) -> Result<ReadAt> {
    if lists {
        if let Some(bytes) = get(store, &file_list_key(store, version)).await? {
            // Bound before the match: what `format_args!` makes is not to be
            // held over the read below.
            let list = sound(store, format_args!("the file list of version {version}"), FileList::decode(&bytes));
            match list {
                Some(list) if readable(list.format) && list.version == version => {
                    if let Some(snapshot) = list.checked_as(store, shape, false).await? {
                        return Ok(ReadAt::Read(snapshot));
                    }
                }
                // Written some other way, another version's, or not to be
                // read, which is counted: the manifests say.
                _ => {}
            }
        }
    }
    let key = match &store.pointer {
        Some(pointer) => match pointer.file(version) {
            Some(relative) => store.key(&relative),
            None => return Ok(ReadAt::Unnamed),
        },
        None => Table::metadata_key(store, version),
    };
    let Some(bytes) = get(store, &key).await? else { return Ok(ReadAt::Gone) };
    Ok(manifests_snapshot(store, shape, Some((version, bytes))).await?.map_or(ReadAt::Gone, ReadAt::Read))
}

/// The current snapshot of a table kept in a catalog. The catalog is asked
/// which version that is, together with the file list under its fixed name:
/// one round of requests when that list is the version's, which it is unless
/// a commit has landed since it was written. Then the version's own list,
/// and where there is none, or `lists` is false, its manifests.
async fn read_snapshot_cataloged(store: &Store, pointer: &crate::catalog::Pointer, shape: Shape, lists: bool) -> Result<Option<Snapshot>> {
    let Some((snapshot, at)) = read_snapshot_named(store, pointer, shape, lists).await? else { return Ok(None) };
    Ok(Some(Snapshot { metadata: Some(at.location), ..snapshot }))
}

async fn read_snapshot_named(store: &Store, pointer: &crate::catalog::Pointer, shape: Shape, lists: bool) -> Result<Option<(Snapshot, crate::catalog::At)>> {
    let current_key = current_list_key(store);
    let (at, first) = match lists {
        true => tokio::join!(pointer.current(), get(store, &current_key)),
        false => (pointer.current().await, Ok(None)),
    };
    let Some(at) = at? else { return Ok(None) };
    if lists {
        // No bytes say that the version has no list, and decode as none: the check says so, and the decoding is what holds.
        let this_version = |bytes: &Bytes| Some(bytes).filter(|bytes| !no_list(bytes)).and_then(|bytes| sound(store, format_args!("a file list of version {}", at.version), FileList::decode(bytes))).filter(|list| readable(list.format) && list.version == at.version && list.is_of(store, Some(&at.location)));
        // A failure to read the list under the fixed name is not the table's.
        let list = match first.ok().flatten().as_ref().and_then(this_version) {
            Some(list) => Some(list),
            None => get(store, &file_list_key(store, at.version)).await?.as_ref().and_then(this_version),
        };
        if let Some(list) = list {
            if let Some(snapshot) = list.checked(store, shape).await? {
                return Ok(Some((snapshot, at)));
            }
        }
    }
    let relative = inside(store, &at.location)?;
    let bytes = get(store, &store.key(&relative)).await?.with_context(|| format!("the catalog names {} for {}, which is not in the store", at.location, pointer.table))?;
    pointer.note(at.version, &relative);
    Ok(manifests_snapshot(store, shape, Some((at.version, bytes))).await?.map(|snapshot| (snapshot, at)))
}

/// The ids and names of a schema's columns.
fn columns(schema: &Value) -> Vec<(i64, String)> {
    let fields = schema.get("fields").and_then(Value::as_array).map(Vec::as_slice).unwrap_or_default();
    fields.iter().map(|f| (f["id"].as_i64().unwrap_or(-1), f["name"].as_str().unwrap_or_default().to_string())).collect()
}

/// Whether `stored` are the columns of a table of `shape`: as one is made,
/// or as one was made before attribute values kept their types
/// ([`crate::batch::TYPED_ENDINGS`]), which is read and has nothing added
/// to it.
fn columns_are(shape: Shape, stored: &[(i64, String)]) -> bool {
    let made = columns(&schema_json(shape));
    stored == made || stored == before_types(made)
}

/// `columns` without the maps of typed values.
fn before_types(columns: Vec<(i64, String)>) -> Vec<(i64, String)> {
    columns.into_iter().filter(|(_, name)| crate::batch::typed_base(name).is_none()).collect()
}

/// The columns of the events table: siglake 0.5 made it, and the releases
/// to 1.0.2 wrote it as well (`--shape events`).
const EVENTS_COLUMNS: [&str; 8] = ["timestamp", "host", "source", "sourcetype", "index", "raw", "timestamp_ns", "attributes"];

/// What is said of a table that has not the columns of `shape` but those
/// that are `stored`: nothing is read of it, and nothing written to it.
fn not_of(shape: Shape, stored: &[(i64, String)], url: &str) -> String {
    if are_events(stored) {
        return an_events_table(&format!("at {url}"));
    }
    format!("the table at {url} does not have the columns of the {shape} shape")
}

fn are_events(stored: &[(i64, String)]) -> bool {
    stored.iter().map(|(_, name)| name.as_str()).eq(EVENTS_COLUMNS)
}

fn an_events_table(named: &str) -> String {
    format!("the table {named} is an events table, as siglake 0.5 made them: this release neither reads nor writes one, and leaves it as it is. siglake 1.0.2 is the last that writes them, a table of logs is what to use in its place, and any reader of Iceberg tables reads the one that is there")
}

/// Those of the schema a table's metadata says is its current one.
fn columns_now(doc: &Value) -> Vec<(i64, String)> {
    let current = doc.get("current-schema-id").and_then(Value::as_i64).unwrap_or(0);
    doc["schemas"].as_array().and_then(|all| all.iter().find(|s| s.get("schema-id").and_then(Value::as_i64) == Some(current))).map(columns).unwrap_or_default()
}

/// Which shape's columns a table kept in a catalog has, by the metadata the
/// catalog names for it: what a reader that is told a table by its name
/// alone asks before it reads it. `None`: the catalog has no such table.
pub async fn shape_kept(store: &Store) -> Result<Option<Shape>> {
    Ok(kind_kept(store).await?.map(|(shape, _)| shape))
}

/// The same with how the table's files are divided: what a compactor that
/// finds a table in a catalog has to know of it before it writes to it.
pub async fn kind_kept(store: &Store) -> Result<Option<(Shape, Partition)>> {
    let pointer = store.pointer.as_ref().with_context(|| format!("the table at {} is kept in no catalog", store.url))?;
    let Some(at) = pointer.current().await? else { return Ok(None) };
    let relative = inside(store, &at.location)?;
    let bytes = get(store, &store.key(&relative)).await?.with_context(|| format!("the catalog names {} for {}, which is not in the store", at.location, pointer.table))?;
    let doc: Value = serde_json::from_slice(&bytes).with_context(|| format!("parse {}", at.location))?;
    kind_of(&doc, &format!("{} at {}", pointer.table, store.url)).map(Some)
}

/// The kind of table a metadata document describes: which shape's its
/// columns are, and how its files are divided. `named` says which table in
/// what is said when it is neither.
fn kind_of(doc: &Value, named: &str) -> Result<(Shape, Partition)> {
    let stored = columns_now(doc);
    let Some(shape) = [Shape::Otel, Shape::Traces, Shape::Metrics].into_iter().find(|shape| columns_are(*shape, &stored)) else {
        ensure!(!are_events(&stored), an_events_table(named));
        bail!("the table {named} has the columns of no shape siglake knows");
    };
    let spec = doc.get("default-spec-id").and_then(Value::as_i64).unwrap_or(0);
    let divided = doc["partition-specs"].as_array().and_then(|all| all.iter().find(|s| s.get("spec-id").and_then(Value::as_i64) == Some(spec))).map(|spec| spec["fields"].clone()).unwrap_or_else(|| json!([]));
    let by_day: Value = serde_json::from_str(DAY_PARTITION_SPEC).expect("the spec is JSON");
    let partition = match divided {
        fields if fields == json!([]) => Partition::None,
        fields if fields == by_day => Partition::Day,
        _ => bail!("the table {named} is divided in a way siglake does not write"),
    };
    Ok((shape, partition))
}

/// The same of a table kept by its own directory, by its version `version`.
async fn kind_at(store: &Store, version: u64) -> Result<(Shape, Partition)> {
    let bytes = get(store, &Table::metadata_key(store, version)).await?.with_context(|| format!("version {version} of the table at {} left the store while it was read", store.url))?;
    let doc: Value = serde_json::from_slice(&bytes).with_context(|| format!("parse metadata version {version}"))?;
    kind_of(&doc, &format!("at {}", store.url))
}

/// What a table was made as, by its own metadata: what a server that is
/// told a table by its name alone writes it as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MadeAs {
    pub shape: Shape,
    pub partition: Partition,
    /// What the index of each of its files holds, where the table says
    /// ([`INDEX_LIST_PROPERTY`]).
    pub index: Option<crate::index::IndexSet>,
}

/// The snapshot of the metadata version given, or of the newest one a
/// listing finds when none is.
async fn manifests_snapshot(store: &Store, shape: Shape, newest: Option<(u64, Bytes)>) -> Result<Option<Snapshot>> {
    let (version, doc) = match newest {
        Some((version, bytes)) => (version, serde_json::from_slice::<Value>(&bytes).with_context(|| format!("parse metadata version {version}"))?),
        // No usable hint: list the metadata, as a writer does.
        None => match Table::load_latest(store, None).await? {
            Some(state) => (state.version, state.doc),
            None => return Ok(None),
        },
    };
    let stored = columns_now(&doc);
    ensure!(columns_are(shape, &stored), not_of(shape, &stored, &store.url));
    let (positions, fields) = (index_positions(&doc), index_fields(&doc));
    let packs: Vec<PackRef> = term_packs(&doc).into_iter().map(|pack| PackRef { path: lengthen(store, &pack.path), ..pack }).collect();
    let state = TableState { version, doc, manifests: Vec::new(), aggregates: None, location: None };
    let Some(snapshot) = state.its_snapshot(&store.url)? else {
        return Ok(Some(Snapshot { version, snapshot_id: -1, rows: 0, files: Vec::new(), positions, fields, listed: false, packs, gathered: Vec::new(), metadata: None }));
    };
    let snapshot_id = snapshot.get("snapshot-id").and_then(Value::as_i64).unwrap_or(-1);
    let relative = |url: &str| -> Result<String> {
        url.strip_prefix(store.url.trim_end_matches('/'))
            .map(|r| r.trim_start_matches('/').to_string())
            .with_context(|| format!("{url} is outside the table location"))
    };
    let list = snapshot.get("manifest-list").and_then(Value::as_str).context("snapshot without a manifest list")?;
    let bytes = get(store, &store.key(&relative(list)?)).await?.with_context(|| format!("manifest list {list} is missing"))?;
    let manifests = decode_manifest_list(&bytes)?;
    let fetched = futures_util::future::try_join_all(manifests.iter().map(|m| async {
        let bytes = get(store, &store.key(&relative(&m.path)?)).await?.with_context(|| format!("manifest {} is missing", m.path))?;
        decode_manifest(&bytes, shape)
    }))
    .await?;
    let files: Vec<LiveFile> = fetched.into_iter().flatten().collect();
    let rows = files.iter().map(|f| f.rows).sum();
    if rows != state.total("total-records") {
        bail!("the manifests of {} list {rows} rows and its snapshot says {}", store.url, state.total("total-records"));
    }
    Ok(Some(Snapshot { version, snapshot_id, rows, files, positions, fields, listed: false, packs, gathered: Vec::new(), metadata: None }))
}

fn new_snapshot_id() -> i64 {
    (uuid::Uuid::now_v7().as_u128() as u64 & (i64::MAX as u64)) as i64
}

fn now_ms() -> i64 {
    crate::metrics::unix_ms() as i64
}

/// The table as of one metadata version.
#[derive(Debug, Clone)]
struct TableState {
    version: u64,
    /// The metadata document, as written.
    doc: Value,
    /// The current snapshot's manifests.
    manifests: Vec<ManifestRef>,
    /// The current snapshot's aggregates, when it names any.
    aggregates: Option<TableAggregates>,
    /// Where this version's metadata is, for a table kept in a catalog: its
    /// name there is not told by its version alone.
    location: Option<String>,
}

/// When the table of `named`, a version's metadata, was made, in seconds,
/// where it is another one than that of `held` and was made after it. A
/// table's id says when it was made, if it is of a kind that does: where one
/// of the two is not, nothing is said.
fn made_since(named: &Value, held: &Value) -> Option<u64> {
    let made = |doc: &Value| Some(doc["table-uuid"].as_str()?.parse::<uuid::Uuid>().ok()?.get_timestamp()?.to_unix());
    let (named, held) = (made(named)?, made(held)?);
    (named > held).then_some(named.0)
}

impl TableState {
    /// Whether this version, which is not older than `held`, was made without
    /// it: it is of another table made at the place, or it has snapshots from
    /// before the one of `held` and not that one. Where all of those have left
    /// its metadata it cannot be told, and is not said. A version of another
    /// place with the same snapshot is no other line: a try that was not
    /// answered is made again under a new name.
    fn leaves_out(&self, held: &TableState) -> bool {
        if self.doc["table-uuid"] != held.doc["table-uuid"] {
            return true;
        }
        let snapshots = self.doc["snapshots"].as_array().map(Vec::as_slice).unwrap_or_default();
        let before = |of: &Value| of["sequence-number"].as_i64().is_some_and(|number| number <= held.i64_field("last-sequence-number"));
        snapshots.iter().any(before) && !snapshots.iter().any(|of| of["snapshot-id"] == held.snapshot_id())
    }

    /// Whether the version this is of is in the store as it is here: the
    /// same document. One that upkeep has retired is not, and neither is
    /// what has been put at its name since.
    async fn stands(&self, store: &Store) -> Result<bool> {
        Ok(get(store, &Table::metadata_key(store, self.version)).await?.is_some_and(|bytes| self.is(&bytes)))
    }

    /// Whether `bytes` are this version's document. The document is what a
    /// version is held by: two writers' versions of one name differ in it,
    /// by the time they were written at the least, and a store's own mark
    /// of an object is not one thing across the stores a table is kept in.
    fn is(&self, bytes: &[u8]) -> bool {
        serde_json::from_slice::<Value>(bytes).is_ok_and(|doc| doc == self.doc)
    }

    /// Where this version's metadata is.
    fn metadata_url(&self, store: &Store) -> String {
        match &self.location {
            Some(location) => location.clone(),
            None => store.url_for(&format!("metadata/v{}.metadata.json", self.version)),
        }
    }

    fn i64_field(&self, key: &str) -> i64 {
        self.doc.get(key).and_then(Value::as_i64).unwrap_or(0)
    }

    fn current_snapshot(&self) -> Option<&Value> {
        let id = self.doc.get("current-snapshot-id").and_then(Value::as_i64).filter(|&id| id >= 0)?;
        self.doc.get("snapshots")?.as_array()?.iter().find(|s| s.get("snapshot-id").and_then(Value::as_i64) == Some(id))
    }

    /// The current snapshot, or `None` of a table that has none yet. A
    /// version that names snapshots and not the one it says is its current,
    /// or that says it has one and names none, is refused: a changed bit in
    /// its document makes one, and taken for an empty table it has upkeep
    /// delete every file the table holds, and a writer begin it anew.
    fn its_snapshot(&self, url: &str) -> Result<Option<&Value>> {
        let current = self.current_snapshot();
        let says = self.doc.get("current-snapshot-id").and_then(Value::as_i64).filter(|&id| id >= 0);
        let names = self.doc.get("snapshots").and_then(Value::as_array).map_or(0, Vec::len);
        match (current, says) {
            (None, Some(id)) => bail!("version {} of {url} says its snapshot is {id}, and names {names} and not that one", self.version),
            (None, None) if names > 0 => bail!("version {} of {url} names {names} snapshots, and does not say which is its current", self.version),
            _ => Ok(current),
        }
    }

    /// The current snapshot's number, as a list of the version's files says
    /// it: -1 where there is none.
    fn snapshot_id(&self) -> i64 {
        self.current_snapshot().and_then(|snapshot| snapshot.get("snapshot-id")?.as_i64()).unwrap_or(-1)
    }

    fn total(&self, key: &str) -> u64 {
        self.current_snapshot()
            .and_then(|s| s.get("summary")?.get(key)?.as_str()?.parse().ok())
            .unwrap_or(0)
    }

    /// Refuse a manifest list that does not count the rows this version's
    /// snapshot says the table holds. A list the store gives short, ending
    /// where its header ends, is a whole container of no manifests. A
    /// writer that went on from it would keep the snapshot and its list in
    /// the version it commits, and write of that version a file list that
    /// names none of the table's files; upkeep, which goes by a version's
    /// file list, would then take the files out of the store.
    fn lists_its_rows(&self, manifests: &[ManifestRef], url: &str) -> Result<()> {
        let (listed, says) = (manifests.iter().map(|m| m.added_rows + m.existing_rows).sum::<i64>(), self.total("total-records"));
        if u64::try_from(listed).ok() != Some(says) {
            bail!("the manifest list of version {} of {url} lists {listed} rows and its snapshot says {says}", self.version);
        }
        Ok(())
    }

    fn has_snapshot(&self, id: i64) -> bool {
        self.doc
            .get("snapshots")
            .and_then(Value::as_array)
            .is_some_and(|all| all.iter().any(|s| s.get("snapshot-id").and_then(Value::as_i64) == Some(id)))
    }

    /// Whether this version still names every snapshot made since `parent`:
    /// each says which it was made on, and the line of them goes back from
    /// the current one to `parent`, or with none to the table's first,
    /// through snapshots that are all still named here. A version names the
    /// newest [`KEEP_SNAPSHOTS`], and of those only what has not been
    /// replaced for longer than versions are kept
    /// ([`Table::keep_snapshots_for`]).
    fn reaches(&self, parent: Option<i64>) -> bool {
        let named = self.doc.get("snapshots").and_then(Value::as_array).map(Vec::as_slice).unwrap_or_default();
        let made_on: HashMap<i64, Option<i64>> = named.iter().filter_map(|s| Some((s.get("snapshot-id")?.as_i64()?, s.get("parent-snapshot-id").and_then(Value::as_i64)))).collect();
        let mut at = self.doc.get("current-snapshot-id").and_then(Value::as_i64).filter(|&id| id >= 0);
        for _ in 0..=named.len() {
            if at == parent {
                return true;
            }
            match at.and_then(|id| made_on.get(&id)) {
                Some(before) => at = *before,
                None => return false,
            }
        }
        false
    }

    /// What became of a commit whose last try did not land, by this version
    /// of the table, the newest, read after that try. `parent` is the
    /// snapshot it was built on, `put` the manifests it puts in the table
    /// and `gone` those it takes out.
    ///
    /// With every try answered it was not made, unless its snapshot is
    /// here. A try that was not answered may have landed, long before this
    /// version: then its snapshot may have left the metadata again, and
    /// that it is not here says nothing. It was made for certain where a
    /// manifest of its own is in the table, which no other commit puts
    /// there. It was not for certain where one that it takes out is still
    /// there, and where this version still names every snapshot since the
    /// one it was built on. Otherwise that is not known from here, and the
    /// versions before it are asked ([`had`]).
    ///
    /// In a catalog none can land any more: each was to be made on the
    /// version the commit was built on, which is the table's newest no
    /// longer and never again. A put in a table's own directory is held to
    /// its name alone, and one still on its way lands once upkeep has freed
    /// the name: it is not of the table's line then ([`put_after`]).
    fn became<'a>(&self, unanswered: &Unanswered, snapshot_id: i64, parent: Option<i64>, mut put: impl Iterator<Item = &'a str>, mut gone: impl Iterator<Item = &'a str>) -> Became {
        if self.has_snapshot(snapshot_id) {
            return Became::Made;
        }
        if unanswered.0.is_empty() {
            return Became::NotMade;
        }
        let here: HashSet<&str> = self.manifests.iter().map(|m| m.path.as_str()).collect();
        if put.any(|path| here.contains(path)) {
            return Became::Made;
        }
        if gone.any(|path| here.contains(path)) || self.reaches(parent) {
            return Became::NotMade;
        }
        Became::NotKnown
    }
}

/// What became of a commit that no try of its own said was made.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Became {
    /// It is in the table: a try whose answer was lost made it.
    Made,
    /// It is not, and what the try stored for itself is named by nothing.
    NotMade,
    /// It was made or it was not, and the table no longer says. Nothing it
    /// stored may be taken away, and it may not be made again: see
    /// [`NotKnown`].
    NotKnown,
}

/// The tries at one version of the table that were sent and not answered,
/// each by where it put the version's metadata. Any of them may have landed,
/// the first as well as the last: a swap that waits in the catalog's
/// database is made there after its writer has given it up and tried again.
#[derive(Default)]
struct Unanswered(Vec<String>);

/// Whether one of `unanswered` was the table's version numbered `version`,
/// by the metadata logs of the versions since, from `newest` back: each
/// names the [`KEEP_METADATA_LOG`] before it, or fewer where old versions
/// are kept for less, by where they are. Under a catalog no two tries have
/// one place, so the one that is named there was made and no other was, nor
/// can be. The names are enough: the version itself need not be in the
/// store any more. `None` where the logs no longer reach back so far, a
/// version on the way having been retired, or being one that cannot be
/// read; and for a table kept by its own directory, whose versions' names
/// are not one try's alone.
async fn had(store: &Store, newest: &TableState, version: u64, unanswered: &Unanswered) -> Result<Option<bool>> {
    let Some(place) = newest.location.clone().filter(|_| store.pointer.is_some()) else { return Ok(None) };
    led_to(store, (newest.version, place), &newest.doc, version, &unanswered.0).await
}

/// [`had`], of the version whose metadata is `doc`, at the place that `newest`
/// has with its number: whether one of `places` led to it, as the version
/// numbered `version`.
async fn led_to(store: &Store, newest: (u64, String), doc: &Value, version: u64, places: &[String]) -> Result<Option<bool>> {
    // Oldest first, as a log is.
    let named = |doc: &Value| -> Vec<(u64, String)> {
        let log = doc.get("metadata-log").and_then(Value::as_array).map(Vec::as_slice).unwrap_or_default();
        log.iter().filter_map(|entry| entry.get("metadata-file")?.as_str()).filter_map(|place| Some((crate::catalog::version_of(place)?, place.to_string()))).collect()
    };
    let mut log = named(doc);
    log.push(newest);
    let mut reached = u64::MAX;
    loop {
        if log.iter().any(|(_, place)| places.contains(place)) {
            return Ok(Some(true));
        }
        if log.iter().any(|(at, _)| *at == version) {
            return Ok(Some(false));
        }
        let Some((from, place)) = log.into_iter().next().filter(|(from, _)| version < *from && *from < reached) else { return Ok(None) };
        let Ok(relative) = inside(store, &place) else { return Ok(None) };
        let Some(bytes) = get(store, &store.key(&relative)).await? else { return Ok(None) };
        let Ok(doc) = serde_json::from_slice::<Value>(&bytes) else { return Ok(None) };
        (reached, log) = (from, named(&doc));
    }
}

/// For how long a version is asked for that the store says this program may
/// not read, by the clock: credentials are renewed within less.
const REFUSED_FOR: Duration = Duration::from_secs(60);

/// What a commit fails with when the answer to it was lost and the table no
/// longer says whether it was made. Its rows, or its change, are in the
/// table or are not. Nothing it stored is taken away: a version still kept
/// may name it, and what none names upkeep takes with the other files no
/// version names. And it is not made again: rows would be in the table
/// twice. A change of the table's files is planned anew from what the table
/// holds now.
#[derive(Debug)]
pub struct NotKnown {
    /// The version it was tried as, and the table's newest since.
    pub version: u64,
    pub newest: u64,
    said: String,
}

impl NotKnown {
    /// One more of them, with the rows it was to add, where it was a commit
    /// of rows ([`in_doubt`]).
    fn new(store: &Store, version: u64, newest: u64, rows: u64, what: std::fmt::Arguments<'_>) -> NotKnown {
        COMMITS_IN_DOUBT.fetch_add(1, Relaxed);
        ROWS_IN_DOUBT.fetch_add(rows, Relaxed);
        NotKnown {
            version,
            newest,
            said: format!("a commit tried as version {version} of the table at {} may be in the table or not: the answer to it was lost, and the versions kept, up to {newest}, no longer say whether it was made. {what}", store.url),
        }
    }
}

impl std::fmt::Display for NotKnown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.said)
    }
}

impl std::error::Error for NotKnown {}

/// What a commit of rows fails with where the table bears another record of
/// their log than the handle left there ([`Table::commits_log`]). Whose it
/// is is not known. By when it was written it is most likely one of three
/// ([`Whose`]).
#[derive(Debug)]
pub struct NotOurs {
    url: String,
    version: u64,
    found: String,
    own: Own,
    rows: u64,
    /// The commit is made all the same ([`Table::goes_past_another_record`]).
    goes_on: bool,
}

/// The log whose rows a handle commits, see [`Table::commits_log`].
#[derive(Debug, Clone)]
struct Own {
    log: String,
    /// What the table says of the log as this handle left it.
    left: Option<String>,
    /// When this handle asked the table for that.
    looked_ms: i64,
}

/// Whose record of a server's log a table most likely bears, where it is not
/// the server's own: by the times in the records, each by the clock of the
/// machine that wrote it. Where those clocks disagree it can be another.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Whose {
    /// Older than the last this server left there: the table was set back,
    /// or its catalog was asked in a copy that lags.
    Older,
    /// Later than this server's look, and not its own: that of a server
    /// that runs on a copy of the log.
    Anothers,
    /// From before that look, and not there then: that of a server that was
    /// killed, whose commit was made late.
    Killeds,
}

/// Commits of rows made all the same where the table bore another record of
/// their log ([`Table::goes_past_another_record`]).
static PAST_ANOTHER_RECORD: AtomicU64 = AtomicU64::new(0);

pub fn past_another_record() -> u64 {
    PAST_ANOTHER_RECORD.load(Relaxed)
}

/// What a handle that goes past another's record has said of it: at once,
/// and then once a minute by the clock while it goes on finding such, with
/// how many it did not say.
#[derive(Debug, Clone, Default)]
struct GoesPast {
    said: Option<Instant>,
    unsaid: u64,
}

impl GoesPast {
    /// What is said of one met at `now`, if anything is.
    fn met(&mut self, not_ours: &NotOurs, now: Instant) -> Option<String> {
        if self.said.is_some_and(|said| now.duration_since(said) < TriedAgain::SAID_EVERY) {
            self.unsaid += 1;
            return None;
        }
        self.said = Some(now);
        let since = match std::mem::take(&mut self.unsaid) {
            0 => String::new(),
            unsaid => format!(" So it was {unsaid} times more since this was last said"),
        };
        Some(format!("rows may be in the table twice: {not_ours}.{since}"))
    }
}

impl NotOurs {
    fn whose(&self) -> Whose {
        let (found, left) = (written_ms(&self.found), self.own.left.as_deref().and_then(written_ms));
        match found {
            Some(found) if left.is_some_and(|left| found < left) => Whose::Older,
            Some(found) if found > self.own.looked_ms => Whose::Anothers,
            _ => Whose::Killeds,
        }
    }
}

/// When a log's record was written ([`crate::wal::record`]).
fn written_ms(record: &str) -> Option<i64> {
    record.split_once('|')?.0.parse().ok()
}

impl std::fmt::Display for NotOurs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let at = |ms: i64| said_at(ms.saturating_mul(1_000_000));
        let of = |record: &str| format!("one of {} naming {} segments", written_ms(record).map_or("an unknown time".to_string(), at), crate::wal::recorded(record).len());
        let left = self.own.left.as_deref().map_or("none".to_string(), of);
        let looked = at(self.own.looked_ms);
        let (whose, then) = match self.whose() {
            Whose::Older => (
                "it is the older of the two: most likely the table was set back, or the catalog was asked in a copy of its database that lags".to_string(),
                "If the table was set back (its database was put back, or a copy that was behind took its place), the next start is refused where it finds that a later version was made than the catalog names, and says how to go on. Where it does not find that, it goes on from this version, and what was committed after it stays out of the table. Then kill the servers and compactors that use that database, do not stop them (one that is told to stop may commit first), and keep them from being started again: see \"When the catalog's database is put back\" in docs/running.md. If SIGLAKE_CATALOG can lead to a copy that only lags, let it name the database itself. If it is neither, the next start is safe where no server has run on another copy of this log, and this log was not put back from an earlier one. If every start ends so, another server is running under this log's name, which each log has in its file log-name",
            ),
            Whose::Anothers => (
                format!("it was written after this server looked at the table, at {looked}: most likely by another server that is running under this log's name"),
                "Do not start this server again while the other runs: look for the servers whose logs have this name in their file log-name, and stop them all. Rows that this log has in common with theirs may be in the table already, and the next start may put them in a second time: see \"The name of a log\" in docs/running.md. If there was no other, the clock of a server that was killed was ahead, and the next start is safe where this log was not put back from a copy",
            ),
            Whose::Killeds => (
                format!("it was written before this server looked at the table, at {looked}: most likely by a server that was killed, whose commit was made late"),
                "The next start goes by the record that is there then, and is safe where no server has run on another copy of this log, and this log was not put back from an earlier one. If every start ends so, another server is running under this log's name, which each log has in its file log-name",
            ),
        };
        write!(
            f,
            "version {} of the table at {} bears another record of the log {} than the last that this server found there or wrote: {}, and not {left}. By the clocks of the machines that wrote them {whose}. The {} rows of this commit may be in the table already and are ",
            self.version,
            self.url,
            self.own.log,
            of(&self.found),
            self.rows,
        )?;
        match self.goes_on {
            true => f.write_str("put in all the same, as --wal-stop-at-another-record=false says: they may then be there twice. If this is said again and again, another server is running under this log's name, which each log has in its file log-name"),
            false => write!(f, "not put in: they are in the log, and the server stops. {then}"),
        }
    }
}

impl std::error::Error for NotOurs {}

/// Not what upkeep calls in doubt, which is a file that one version says has
/// left the table and another names ([`crate::upkeep::Report`]).
static COMMITS_IN_DOUBT: AtomicU64 = AtomicU64::new(0);
static ROWS_IN_DOUBT: AtomicU64 = AtomicU64::new(0);

/// The commits of this process of which it could not be told whether they
/// were made ([`NotKnown`]), and the rows of those that were to add any.
pub fn in_doubt() -> [u64; 2] {
    [COMMITS_IN_DOUBT.load(Relaxed), ROWS_IN_DOUBT.load(Relaxed)]
}

/// What one commit did.
#[derive(Debug, Clone, Copy, Default)]
pub struct CommitOutcome {
    pub version: u64,
    pub snapshot_id: i64,
    /// Times another writer took the version this commit was aiming for.
    pub conflicts: u32,
    /// Time spent merging, encoding and storing the table's aggregates.
    pub aggregate_ns: u64,
    /// Size of the aggregates object the snapshot names, zero when it names none.
    pub aggregate_bytes: u64,
    /// Time spent gathering the commit's index files into one object and
    /// storing it, and that object's size. Zero when there is none.
    pub statistics_ns: u64,
    pub statistics_bytes: u64,
    /// Size of the table metadata file the commit wrote.
    pub metadata_bytes: u64,
    /// Size of the manifest list the commit wrote: it names every manifest
    /// of the table, so it grows with them. Zero where a commit writes none.
    pub list_bytes: u64,
    /// Time spent on the list of the table's files after the commit landed:
    /// reading other writers' manifests, encoding and storing it. And its
    /// size, zero when none was written.
    pub file_list_ns: u64,
    pub file_list_bytes: u64,
}

/// What a committer says about the table it writes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableOptions {
    pub shape: Shape,
    pub partition: Partition,
    /// Files are sorted by timestamp.
    pub sorted: bool,
    /// The index of each file holds every word of a row, however short, and
    /// where it stands: what a reader answers phrases from. Written down when
    /// the table is created, see [`INDEX_POSITIONS_PROPERTY`].
    pub positions: bool,
    /// The index of each file holds the values of
    /// [`crate::index::FIELD_COLUMNS`] as terms. Written down when the table
    /// is created, see [`INDEX_FIELDS_PROPERTY`].
    pub fields: bool,
    /// The index of each file lists its rows by minute, under
    /// [`crate::index::MINUTE_FIELD`]. Written down with the columns.
    pub minutes: bool,
    /// Whose attributes the index of each file holds, and its keys the ones
    /// few rows hold: see [`crate::index::Attributes`]. Written down with
    /// the columns, as the maps the attributes are in.
    pub attributes: crate::index::Attributes,
    /// The whole of what the index of each file holds, written down when
    /// the table is made ([`INDEX_LIST_PROPERTY`]). `None`: not said, as by
    /// a program that only reads the table or merges its files.
    pub index: Option<crate::index::IndexSet>,
    /// Make the table where the files of one lie that its catalog does not
    /// have ([`NotInCatalog`]), which is refused otherwise.
    pub over_old: bool,
    /// Go on from the version that the catalog names where a later one was
    /// made ([`SetBack`]), which is refused otherwise.
    pub from_older: bool,
}

impl Default for TableOptions {
    fn default() -> Self {
        TableOptions { shape: Shape::Otel, partition: Partition::None, sorted: true, positions: false, fields: false, minutes: false, attributes: crate::index::Attributes::None, index: None, over_old: false, from_older: false }
    }
}

/// The table property that lists what the index of each file holds, as
/// `--index` is given it. Written when the table is made, so that whoever
/// writes the table afterwards builds what it was made to hold.
pub const INDEX_LIST_PROPERTY: &str = "siglake.index.list";

/// The table property of a table that was made over the files of another
/// because somebody said so ([`TableOptions::over_old`]): upkeep deletes the
/// other's then, and leaves them where nobody has ([`anothers_files`]).
pub const MADE_OVER_PROPERTY: &str = "siglake.made-over-old-files";

/// The table property that says how long the table keeps its rows, in
/// seconds, with `0` for ever. A table without it keeps its rows as long as
/// the program that keeps the table is told (its --retention-secs).
pub const RETENTION_PROPERTY: &str = "siglake.retention.seconds";

/// How long a table keeps its rows, by its own word ([`RETENTION_PROPERTY`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retention {
    /// The table does not say: as long as the program that keeps it is told.
    Unsaid,
    /// For ever, whatever the program is told.
    Forever,
    /// A row whose time is further back than this leaves the table.
    For(Duration),
}

impl Retention {
    /// What the metadata `doc` says. A value that is no number of seconds
    /// keeps every row: what cannot be read is no leave to drop anything.
    fn of(doc: &Value) -> Retention {
        match doc["properties"][RETENTION_PROPERTY].as_str().map(|seconds| seconds.trim().parse::<u64>()) {
            None => Retention::Unsaid,
            Some(Ok(seconds)) if seconds > 0 => Retention::For(Duration::from_secs(seconds)),
            Some(_) => Retention::Forever,
        }
    }

    /// What applies to the table where the program that keeps it is told
    /// `told`: the table's own word first.
    pub fn or(self, told: Option<Duration>) -> Option<Duration> {
        match self {
            Retention::Unsaid => told,
            Retention::Forever => None,
            Retention::For(kept) => Some(kept),
        }
    }

    /// The seconds, as the property and a report give them: `None` unsaid, 0 for ever.
    pub fn seconds(self) -> Option<u64> {
        match self {
            Retention::Unsaid => None,
            Retention::Forever => Some(0),
            Retention::For(kept) => Some(kept.as_secs().max(1)),
        }
    }
}

/// The table property that says the index of every file holds every word and
/// its positions. A reader decides how to answer a question before it opens
/// any file, so it is the table that says so.
pub const INDEX_POSITIONS_PROPERTY: &str = "siglake.index.positions";

fn index_positions(doc: &Value) -> bool {
    doc["properties"][INDEX_POSITIONS_PROPERTY] == json!("true")
}

/// The table property that names the columns whose values are terms of every
/// file's index, separated by commas.
pub const INDEX_FIELDS_PROPERTY: &str = "siglake.index.fields";

fn index_fields(doc: &Value) -> Vec<String> {
    let names = doc["properties"][INDEX_FIELDS_PROPERTY].as_str().unwrap_or_default();
    names.split(',').filter(|name| !name.is_empty()).map(str::to_string).collect()
}

fn index_said(doc: &Value) -> Option<crate::index::IndexSet> {
    doc["properties"][INDEX_LIST_PROPERTY].as_str().and_then(|list| list.parse().ok())
}

/// Check that the table's index properties match what `options` would write.
fn check_index(doc: &Value, url: &str, options: &TableOptions) -> Result<()> {
    let positions = index_positions(doc);
    if positions != options.positions {
        bail!(
            "the table at {} was created {} positions in its indexes, and --index asks for files {} them",
            url,
            if positions { "with" } else { "without" },
            if options.positions { "with" } else { "without" }
        );
    }
    // Whoever writes a table writes its words as it was made to hold them.
    if let (Some(said), Some(asked)) = (index_said(doc), options.index) {
        if said.any_script != asked.any_script {
            let words = |any_script: bool| if any_script { "letters and digits of any script" } else { "ASCII letters and digits" };
            bail!(
                "the table at {} was made with words of {} in its indexes, and this server would write them of {}: it is written as it was made by a server of several tables (--tables-root)",
                url,
                words(said.any_script),
                words(asked.any_script)
            );
        }
    }
    let have = index_fields(doc);
    let wanted: Vec<String> = crate::index::indexed_fields(options.shape, options.fields, options.minutes, options.attributes).iter().map(|name| name.to_string()).collect();
    if have != wanted {
        bail!(
            "the table at {} was created with the values of [{}] in its indexes, and --index asks for files with [{}]",
            url,
            have.join(", "),
            wanted.join(", ")
        );
    }
    Ok(())
}

/// The table property that names the table's term packs, see [`crate::pack`]:
/// a JSON list of [`PackRef`]s. A pack says which index files it was
/// gathered from, so one that has fallen behind the table is still right
/// about the files it names.
pub const TERM_PACKS_PROPERTY: &str = "siglake.term-packs";

/// A term pack as a table names it: where it is, and what a reader may ask
/// for before it has read any of it. A reader that holds the table's version
/// holds this, so its first request to a pack is for the very bytes it
/// needs: the directory, or the tally, and no guess at where they start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "PackRefAs")]
pub struct PackRef {
    /// Under the table's location, in the table's property and its file
    /// lists; in full, in a [`Snapshot`].
    pub path: String,
    pub size: u64,
    /// The bytes at its end that hold its directory and trailer. 0 when the
    /// table does not say.
    #[serde(skip_serializing_if = "is_zero")]
    pub tail: u64,
    /// Where its tally is, see [`crate::tally`]: offset and length.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tally: Option<(u64, u64)>,
    /// It was gathered from files of this many rows or more: a file of
    /// fewer is not in it, and a reader asks that file itself without
    /// waiting to hear so from the pack. 0 when the table does not say.
    #[serde(skip_serializing_if = "is_zero")]
    pub least: u64,
}

pub(crate) fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// How a pack is named: in full, or by its path and size alone as a pair,
/// which is all the first packs had to say.
#[derive(Deserialize)]
#[serde(untagged)]
enum PackRefAs {
    Pair(String, u64),
    Whole {
        path: String,
        size: u64,
        #[serde(default)]
        tail: u64,
        #[serde(default)]
        tally: Option<(u64, u64)>,
        #[serde(default)]
        least: u64,
    },
}

impl From<PackRefAs> for PackRef {
    fn from(named: PackRefAs) -> Self {
        match named {
            PackRefAs::Pair(path, size) => PackRef { path, size, tail: 0, tally: None, least: 0 },
            PackRefAs::Whole { path, size, tail, tally, least } => PackRef { path, size, tail, tally, least },
        }
    }
}

fn term_packs(doc: &Value) -> Vec<PackRef> {
    doc["properties"][TERM_PACKS_PROPERTY].as_str().and_then(|list| serde_json::from_str(list).ok()).unwrap_or_default()
}

/// Table property naming the writer that keeps the table for now, as JSON:
/// its name and the time in milliseconds until which it does.
pub const KEEPER_PROPERTY: &str = "siglake.keeper";

/// The beginning of the name of the table property under which a server's
/// commits say which segments of its write-ahead log they cover: after it,
/// the log's name ([`crate::wal::log_name`]). A property and not a line of
/// the snapshot, because it has to be found however many snapshots other
/// writers have made since.
pub const LOG_PROPERTY: &str = "siglake.wal.";

/// How long a log's record stays in the table after its last commit: a
/// server's log that is new with every machine would otherwise leave one
/// behind for each machine there ever was. By the clock of the writer whose
/// commit takes it out, against the time the record bears.
const LOG_RECORD_KEEP_MS: i64 = 30 * 24 * 3600 * 1000;

fn keeper(doc: &Value) -> Option<(String, i64)> {
    let value: Value = serde_json::from_str(doc["properties"][KEEPER_PROPERTY].as_str()?).ok()?;
    Some((value.get("writer")?.as_str()?.to_string(), value.get("until-ms")?.as_i64()?))
}

/// A handle on the table for one committer.
pub struct Table {
    store: Store,
    state: TableState,
    options: TableOptions,
    /// The files of the manifests this handle has written or read, by the
    /// manifest's location. A manifest never changes.
    listed: HashMap<String, Arc<Vec<LiveFile>>>,
    /// What a list without a sum says of the manifests this handle has not
    /// read yet, by each manifest's location: held against the manifest
    /// when that is read, and gone by for nothing else.
    unsummed: HashMap<String, Vec<LiveFile>>,
    /// The manifests whose files are not sure ([`Word::Doubted`]): a list
    /// that says them again has no sum.
    doubted: HashSet<String>,
    /// The version whose lists of files this handle has written, or found
    /// to have a sum, see [`Table::seal`].
    sealed: Option<u64>,
    /// The most files a file list is written for, see [`FILE_LIST_MAX_FILES`].
    list_max: usize,
    /// How long a snapshot stays in the metadata after another has taken
    /// its place, see [`Table::keep_snapshots_for`].
    keep_ms: Option<i64>,
    /// The name this handle's manifests bear, see [`Table::write_as`].
    writer: Option<String>,
    /// The commits this handle still begins by looking for a version it has
    /// not seen, see [`Table::catch_up`]. None for a writer by itself.
    looks: u32,
    /// Never to look, see [`Table::never_look`].
    blind: bool,
    /// When this handle last knew the version it holds for the table's
    /// newest by the store: when it opened or made the table, when a
    /// commit of its own landed, and when it looked for the newest and was
    /// sure ([`Table::later`]). See [`QUIET`].
    known: Known,
    /// For a table kept in a catalog: who keeps the table and until when by
    /// this machine's clock, as the catalog last said.
    kept: Option<(String, i64)>,
    /// For measuring: a manifest for every so many of a commit's files, see
    /// [`Table::manifest_every`].
    apart: Option<usize>,
    /// The log whose rows this handle commits, see [`Table::commits_log`].
    own: Option<Own>,
    /// It goes past another's record of that log, see
    /// [`Table::goes_past_another_record`].
    goes_past: Option<GoesPast>,
    /// What this handle's server has on its way, see [`Table::sends_by`].
    sends: Option<Arc<crate::commit::Sends>>,
    /// Set once this handle's server is to stop, see [`Table::waits_until`].
    stops: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Whether the catalog named an older version than this handle holds,
    /// when it was last asked.
    behind: Behind,
}

/// What is done before rows of a table are left out of it, or of the one that
/// is made over it, see [`Table::open_or_create_and`].
pub(crate) type Leaving<'a> = dyn FnMut() -> Result<()> + Send + 'a;

/// Manifests to stand in a snapshot's list where others stood, see
/// [`Table::exchange`].
struct Exchange {
    operation: &'static str,
    snapshot_id: i64,
    tag: String,
    /// The manifests put in, which are in the store already. Each as the
    /// list is to have it but for the snapshot's sequence number; whether
    /// that number is also the least of its files'; and the files it lists.
    put: Vec<(ManifestRef, bool, Option<Arc<Vec<LiveFile>>>)>,
    /// The files, rows and bytes the snapshot adds, and those it takes out.
    added: (u64, u64, u64),
    removed: (u64, u64, u64),
    /// The table's rows are the same after it, so its aggregates stay.
    same_rows: bool,
}

/// After meeting another writer's version, the commits a handle begins by
/// looking for more of them. A look that finds one starts the count again.
const LOOKS_AFTER_ANOTHER: u32 = 32;

/// How long a handle of a table kept by its own directory goes on from the
/// version it holds without asking the store for the newest
/// ([`Table::look_first`]). A name is freed when the version that had it
/// is retired, and that is when the one after it has stood for as long as
/// versions are kept. So with versions kept for this long or longer, the
/// name after a version that was the table's newest less than this ago
/// has not been freed, and a handle that waits no longer never puts at a
/// freed name. Versions kept for less, clocks that differ, and a writer
/// held up between its look and its put are for the look after the put
/// ([`put_after`]).
///
/// It is told by two clocks ([`Known`]). The one that runs with the
/// process stands still while its machine sleeps: an instance that was
/// hibernated, a virtual machine that was paused. A server that wakes
/// hours later is a writer left silent, and that clock says a moment.
/// Names are freed by the clock of the day, upkeep's against the times
/// the versions bear, so that clock is asked as well, and it may be set:
/// a handle is quiet where either says this long, and where the clock of
/// the day has gone back.
const QUIET: Duration = Duration::from_secs(60);

/// The milliseconds this process has run, by a clock that is never set.
fn since_start() -> i64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_millis() as i64
}

/// When a handle last knew the version it holds for the table's newest by
/// the store ([`Table::known`]): by [`since_start`], and by the clock of
/// the day in milliseconds.
struct Known(std::sync::atomic::AtomicI64, std::sync::atomic::AtomicI64);

impl Known {
    /// This moment, by both clocks.
    fn now() -> (i64, i64) {
        (since_start(), now_ms())
    }

    fn at((running, day): (i64, i64)) -> Known {
        Known(std::sync::atomic::AtomicI64::new(running), std::sync::atomic::AtomicI64::new(day))
    }

    fn set(&self, (running, day): (i64, i64)) {
        self.0.store(running, Relaxed);
        self.1.store(day, Relaxed);
    }

    /// Whether either clock says [`QUIET`] has passed since, or the clock
    /// of the day has gone back.
    fn quiet(&self) -> bool {
        let (running, day) = Self::now();
        let quiet = QUIET.as_millis() as i64;
        running - self.0.load(Relaxed) >= quiet || !(0..quiet).contains(&(day - self.1.load(Relaxed)))
    }
}

/// Where a manifest is written: under a name no other has, and after it the
/// name of its writer when the writer has one.
fn manifest_name(tag: &str, writer: Option<&str>) -> String {
    match writer {
        Some(writer) => format!("metadata/{tag}-{writer}-m0.avro"),
        None => format!("metadata/{tag}-m0.avro"),
    }
}

/// Whether a manifest lists nothing but files an earlier snapshot took out
/// of the table, see [`Table::drop_files`]: the next snapshot's list leaves
/// it out.
fn spent(manifest: &ManifestRef) -> bool {
    manifest.added_files == 0 && manifest.existing_files == 0 && manifest.deleted_files > 0
}

/// The writer a manifest's location says wrote it: `None` for a manifest of
/// a writer without a name, or of anything else that writes Iceberg.
pub fn manifest_writer(path: &str) -> Option<&str> {
    let name = path.rsplit('/').next()?.strip_suffix("-m0.avro")?;
    let (tag, writer) = (name.get(..32)?, name.get(32..)?);
    if !tag.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    writer.strip_prefix('-').filter(|writer| !writer.is_empty())
}

/// When a manifest was written, in milliseconds since 1970 by the clock of
/// the server that wrote it: its name begins with an id made of the time.
/// `None` for a manifest whose name does not begin with one.
pub fn manifest_time_ms(path: &str) -> Option<i64> {
    let tag = path.rsplit('/').next()?.get(..32)?;
    // A version 7 id: 48 bits of milliseconds, then the version.
    if !tag.bytes().all(|byte| byte.is_ascii_hexdigit()) || tag.as_bytes()[12] != b'7' {
        return None;
    }
    i64::from_str_radix(&tag[..12], 16).ok()
}

/// A writer's name as it stands in the names of objects: letters, digits,
/// dots, dashes and underscores, anything else an underscore. `None` when
/// nothing is left of it.
pub fn writer_name(name: &str) -> Option<String> {
    let name: String = name.trim().chars().take(64).map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') { c } else { '_' }).collect();
    (!name.is_empty()).then_some(name)
}

impl Table {
    fn metadata_key(store: &Store, version: u64) -> StorePath {
        store.key(&format!("metadata/v{version}.metadata.json"))
    }

    /// Of a table that the store's catalog does not have: whether the files
    /// of one lie at its place all the same ([`NotInCatalog`]). `None` too
    /// where it was made since.
    pub(crate) async fn not_in_catalog(store: &Store) -> Result<Option<NotInCatalog>> {
        Ok(match lies_there(store).await? {
            Lies::Old(old, _) => Some(old),
            Lies::Nothing | Lies::Otherwise(_) | Lies::Made => None,
        })
    }

    /// Whether there is a table at the store's location, or under the
    /// store's name in its catalog.
    pub async fn exists(store: &Store) -> Result<bool> {
        match &store.pointer {
            Some(pointer) => Ok(pointer.current().await?.is_some()),
            None => Ok(Self::load_latest(store, None).await?.is_some()),
        }
    }

    /// What the table at the store's location was made as. `None` when
    /// there is none.
    pub async fn made_as(store: &Store) -> Result<Option<MadeAs>> {
        let Some(state) = Self::load_latest(store, None).await? else { return Ok(None) };
        let (shape, partition) = kind_of(&state.doc, &format!("at {}", store.url))?;
        let index = match state.doc["properties"][INDEX_LIST_PROPERTY].as_str() {
            Some(list) => Some(list.parse().with_context(|| format!("the table at {} says its indexes hold {list:?}", store.url))?),
            None => None,
        };
        Ok(Some(MadeAs { shape, partition, index }))
    }

    /// How long the table at the store's location keeps its rows, by its own
    /// word in its newest version. `None` when there is no table.
    pub async fn retention_at(store: &Store) -> Result<Option<Retention>> {
        Ok(Self::load_latest(store, None).await?.map(|state| Retention::of(&state.doc)))
    }

    /// Have a table whose newest metadata is lost
    /// ([`versions_to_the_newest`]) go on from `version`, the newest that is
    /// left: the hint of the version that is lost, and the lists of its
    /// files, are taken away. Says which version is lost. Nobody but an
    /// operator asks for this: what was committed since `version` is out of
    /// the table from here on, and upkeep deletes its files in time. A table
    /// of another kind than `options` say is refused as it is.
    pub async fn go_on_from(store: &Store, options: TableOptions, version: u64) -> Result<u64> {
        if store.pointer.is_some() {
            bail!("the table at {} is kept in a catalog, which says what its newest version is", store.url);
        }
        let hinted = read_hint(store).await?;
        let listed = Listed::of(store).await?;
        let Some(newest) = listed.versions.last() else { bail!("no version of the table at {} is in the store", store.url) };
        let Some(lost) = listed.lost(hinted) else { bail!("the table at {} has its newest version, {newest}: none after it is lost", store.url) };
        if *newest != version {
            bail!("the newest version of the table at {} that is left is {newest}, and not {version}", store.url);
        }
        // Read, and held to what it was told as, before anything is taken away.
        if version_refs(store, options.shape, version, false).await?.is_none() {
            bail!("version {version} of the table at {} left the store while it was read", store.url);
        }
        let (shape, partition) = kind_at(store, version).await?;
        if (shape, partition) != (options.shape, options.partition) {
            bail!("the table at {} is one of --shape {shape} and --partition {partition}, and was told as one of --shape {} and --partition {}: nothing of it is taken away", store.url, options.shape, options.partition);
        }
        let lists = listed.lists.iter().filter(|of| **of > version).map(|of| file_list_key(store, *of));
        // The hint last: until it is gone the table is refused as before.
        for name in lists.chain([current_list_key(store), hint_key(store)]) {
            store.look_again(&name).await;
            match store.store.delete(&name).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(err) => return Err(anyhow!(err).context(format!("delete {name}"))),
            }
        }
        Ok(lost)
    }

    /// Open the table at the store's location. `None` when there is none.
    pub async fn open(store: Store, options: TableOptions) -> Result<Option<Table>> {
        if Self::load_latest(&store, None).await?.is_none() {
            return Ok(None);
        }
        Self::open_or_create(store, options).await.map(Some)
    }

    /// The same as [`Table::open_or_create`], asked again for as long as the
    /// catalog's database has locked what it asks for. It is for the start of
    /// a server of one table, which waits for that where it would end
    /// otherwise. It has no end of its own and hears no stop: a server of
    /// several tables asks once, and again later.
    ///
    /// `leaving` is as in [`Table::open_or_create_and`].
    pub(crate) async fn open_or_create_once_let(store: Store, options: TableOptions, leaving: &mut Leaving<'_>) -> Result<Table> {
        let mut again = TriedAgain::default();
        loop {
            match Self::open_or_create_and(store.clone(), options, leaving).await {
                Err(err) if crate::catalog::waited_out(&err) => {
                    again.say(format_args!("the opening of the table at {}", store.url), &err);
                    tokio::time::sleep(TriedAgain::EVERY).await;
                }
                opened => return opened,
            }
        }
    }

    /// Open the table at the store's location, creating it if it is not there.
    pub async fn open_or_create(store: Store, options: TableOptions) -> Result<Table> {
        Self::open_or_create_and(store, options, &mut || Ok(())).await
    }

    /// The same, where something is to be done before what was made after the
    /// older version that the catalog names is left out of the table
    /// ([`TableOptions::from_older`]), or a table is made over another's files
    /// ([`TableOptions::over_old`]): `leaving`, right before that, and where
    /// it fails nothing is left out or made. A start that ends in between is
    /// told of the later version, or of the old table, again. One that ended
    /// after it would not be.
    pub(crate) async fn open_or_create_and(store: Store, options: TableOptions, leaving: &mut Leaving<'_>) -> Result<Table> {
        let TableOptions { shape, partition, sorted, positions, fields, minutes, attributes, index, over_old, from_older } = options;
        let partition_fields: Value = match partition {
            Partition::None => json!([]),
            Partition::Day => serde_json::from_str(DAY_PARTITION_SPEC).expect("the spec is JSON"),
        };
        let (timestamp_id, _) = shape.timestamp_field_ids();
        let sort_fields = json!([{"transform": "identity", "source-id": timestamp_id, "direction": "asc", "null-order": "nulls-first"}]);
        let mut properties = json!({"write.format.default": "parquet", "created-by": "siglake"});
        if positions {
            properties[INDEX_POSITIONS_PROPERTY] = json!("true");
        }
        if let Some(index) = index {
            properties[INDEX_LIST_PROPERTY] = json!(index.to_string());
        }
        let indexed = crate::index::indexed_fields(shape, fields, minutes, attributes);
        if !indexed.is_empty() {
            properties[INDEX_FIELDS_PROPERTY] = json!(indexed.join(","));
        }
        loop {
            if let Some(state) = Self::load_latest(&store, None).await? {
                // Files of one shape must never be added to a table of the other.
                let current = state.i64_field("current-schema-id");
                let fields = |schema: &Value| -> Vec<(i64, String)> {
                    let fields = schema.get("fields").and_then(Value::as_array).map(Vec::as_slice).unwrap_or_default();
                    fields.iter().map(|f| (f["id"].as_i64().unwrap_or(-1), f["name"].as_str().unwrap_or_default().to_string())).collect()
                };
                let stored = state.doc["schemas"]
                    .as_array()
                    .and_then(|all| all.iter().find(|s| s.get("schema-id").and_then(Value::as_i64) == Some(current)))
                    .map(fields)
                    .unwrap_or_default();
                if stored != fields(&schema_json(shape)) {
                    if stored == before_types(fields(&schema_json(shape))) && stored.len() < fields(&schema_json(shape)).len() {
                        bail!("the table at {} was made before attribute values kept their types: it is read as it is, and nothing is added to it", store.url);
                    }
                    bail!(not_of(shape, &stored, &store.url));
                }
                // Nor files divided one way to a table divided the other.
                let default_spec = state.i64_field("default-spec-id");
                let stored = state.doc["partition-specs"]
                    .as_array()
                    .and_then(|all| all.iter().find(|s| s.get("spec-id").and_then(Value::as_i64) == Some(default_spec)))
                    .map(|spec| spec["fields"].clone())
                    .unwrap_or_else(|| json!([]));
                if stored != partition_fields {
                    bail!("the table at {} is not divided the way --partition {partition} divides it", store.url);
                }
                if let (Some(pointer), Some(location)) = (&store.pointer, &state.location) {
                    if let Some(later) = made_later(&store, state.version, &state.doc, false).await? {
                        // A list is written once its version is named: one named since is what it is of.
                        if !still_named(pointer, location).await? {
                            continue;
                        }
                        if !from_older {
                            return Err(SetBack { catalog: pointer.catalog.place(), table: pointer.table.to_string(), named: state.version, apart: false, since: None, held: later, had: false, start: true }.into());
                        }
                        // As `siglake catalog point` asks of a version that it goes to: what is left out is gone
                        // once upkeep has been there.
                        let relative = inside(&store, location)?;
                        let not = || format!("--go-on-from-older-version is given, and the table {} is not gone on with from version {}: nothing is changed, and a start without that setting says how to go on from version {}", pointer.table, state.version, later.version);
                        if let Some(other) = pointer.catalog.another_at(&pointer.table, &store.url).await.with_context(not)? {
                            return Err(anyhow!("the catalog at {} has the table at {} as {other} too: one table is not kept under two names", pointer.catalog.place(), store.url).context(not()));
                        }
                        check_index(&state.doc, &store.url, &options).with_context(not)?;
                        whole_at(&store, &relative).await.with_context(not)?;
                        leaving().with_context(not)?;
                        lists_of_no_version(&store, &relative).await?;
                        eprintln!("the table {} is gone on with from version {}, as --go-on-from-older-version says, without what the versions after it had, up to {}: upkeep deletes the files that only they name", pointer.table, state.version, later.version);
                    } else if from_older {
                        eprintln!("--go-on-from-older-version is given, and no later version of the table {} is known from its list of files: this start leaves nothing out. A later version is not seen where that list is not there, as after an earlier start with this setting, or cannot be read, or has no higher number than the version that the catalog names: see \"What is not seen\" in docs/running.md. With that setting left in place the table is gone on with from an older version the next time that its catalog names one, without the rows committed since", pointer.table);
                    }
                }
                if over_old && store.pointer.is_some() {
                    eprintln!("--make-over-old-files is given, and the table at {} is there: nothing is made. With that setting left in place the table is made anew the next time that its catalog does not have it, and its files are deleted", store.url);
                }
                let mut table = Table { store, state, options, listed: HashMap::new(), unsummed: HashMap::new(), doubted: HashSet::new(), sealed: None, list_max: FILE_LIST_MAX_FILES, keep_ms: None, writer: None, looks: 0, blind: false, known: Known::at(Known::now()), kept: None, apart: None, own: None, goes_past: None, sends: None, stops: None, behind: Behind::default() };
                table.take_file_list().await;
                return Ok(table);
            }
            let now = now_ms();
            let mut doc = json!({
                "format-version": 2,
                "table-uuid": uuid::Uuid::now_v7().to_string(),
                "location": store.url.trim_end_matches('/'),
                "last-sequence-number": 0,
                "last-updated-ms": now,
                "last-column-id": last_column_id(shape),
                "current-schema-id": 0,
                "schemas": [schema_json(shape)],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": partition_fields}],
                "last-partition-id": if partition == Partition::Day { 1000 } else { 999 },
                "default-sort-order-id": if sorted { SORTED_ORDER_ID } else { 0 },
                "sort-orders": [
                    {"order-id": 0, "fields": []},
                    {"order-id": SORTED_ORDER_ID, "fields": sort_fields},
                ],
                "properties": properties,
                "current-snapshot-id": -1,
                "refs": {},
                "snapshots": [],
                "statistics": [],
                "partition-statistics": [],
                "snapshot-log": [],
                "metadata-log": [],
            });
            let over = match lies_there(&store).await? {
                Lies::Nothing => None,
                Lies::Otherwise(other) => bail!("{} holds a table whose metadata is kept {other}", store.url),
                // Another node made it while this one looked.
                Lies::Made => continue,
                Lies::Old(old, lists) => {
                    if !over_old || old.other.is_some() {
                        return Err(old.into());
                    }
                    leaving().context("--make-over-old-files is given, and no table is made: nothing is changed")?;
                    // A reader that finds a list of files by a version's number takes it for that version's.
                    for name in lists {
                        store.look_again(&name).await;
                        match store.store.delete(&name).await {
                            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                            Err(err) => return Err(anyhow!(err).context(format!("delete {name}"))),
                        }
                    }
                    doc["properties"][MADE_OVER_PROPERTY] = json!("true");
                    Some(old)
                }
            };
            let made = put_version(&store, None, 1, doc.to_string().into_bytes(), &mut Unanswered::default(), None).await?;
            match made.landed {
                true => {
                    if let Some(old) = over {
                        let said = old.made_over();
                        #[cfg(test)]
                        tests::SAID_MADE_OVER.lock().expect("what was said").push(said.clone());
                        eprintln!("{said}");
                    }
                    let state = TableState { version: 1, doc, manifests: Vec::new(), aggregates: None, location: made.location };
                    let mut table = Table { store, state, options, listed: HashMap::new(), unsummed: HashMap::new(), doubted: HashSet::new(), sealed: None, list_max: FILE_LIST_MAX_FILES, keep_ms: None, writer: None, looks: 0, blind: false, known: Known::at(Known::now()), kept: None, apart: None, own: None, goes_past: None, sends: None, stops: None, behind: Behind::default() };
                    table.publish().await;
                    return Ok(table);
                }
                // Another node created it first. Load theirs.
                false => continue,
            }
        }
    }

    /// The table's own id, as its metadata has it (`table-uuid`).
    fn uuid(&self) -> Option<uuid::Uuid> {
        self.state.doc.get("table-uuid")?.as_str()?.parse().ok()
    }

    pub fn version(&self) -> u64 {
        self.state.version
    }

    /// What the last commit made under `log` says of the log's segments
    /// ([`Table::append_logged`]), as of the version this handle has seen.
    pub fn logged(&self, log: &str) -> Option<String> {
        self.state.doc["properties"][format!("{LOG_PROPERTY}{log}").as_str()].as_str().map(str::to_owned)
    }

    /// This handle commits the rows of the write-ahead log `log` from here
    /// on, and no other does. Returns what the table says of the log's
    /// segments ([`Table::logged`]), by which the server tells those whose
    /// rows it reads back from those whose rows are in the table.
    ///
    /// That holds for as long as the table says the same, or what this
    /// handle has put in its place. Where it comes to say something else,
    /// rows that were read back may be in the table by then: a commit of a
    /// server that was killed can wait in the catalog's database and be made
    /// after the next server has read the log. So a commit of rows is made
    /// on no version that bears such a record ([`NotOurs`]): the server
    /// stops, and its next start reads the log by what the table says then.
    pub fn commits_log(&mut self, log: &str) -> Option<String> {
        let said = self.logged(log);
        self.own = Some(Own { log: log.to_string(), left: said.clone(), looked_ms: now_ms() });
        said
    }

    /// From now on each version this handle sends is one of its server's in
    /// `sends`, which sends none any more once it stops.
    pub fn sends_by(&mut self, sends: Arc<crate::commit::Sends>) {
        self.sends = Some(sends);
    }

    /// From now on this handle commits the rows of its log also where the
    /// table bears another record of it, as every release before 1.0.5 did:
    /// it says so, and those rows may be in the table twice.
    pub fn goes_past_another_record(&mut self) {
        self.goes_past = Some(GoesPast::default());
    }

    /// Whether the version this handle holds bears another record of `log`
    /// than this handle left there: than its last commit of the log's rows
    /// wrote, and before the first than [`Table::commits_log`] found. That
    /// there is none says nothing: a writer whose clock is far ahead takes
    /// one out. Where the handle goes past one it is said here, and that
    /// record is then the one it goes by, so that it is met once.
    fn not_ours(&mut self, log: &str, rows: u64) -> Option<NotOurs> {
        let own = self.own.as_ref().filter(|own| own.log == log)?;
        let found = self.logged(log).filter(|found| Some(found) != own.left.as_ref())?;
        let not_ours = NotOurs { url: self.store.url.clone(), version: self.state.version, found, own: own.clone(), rows, goes_on: self.goes_past.is_some() };
        let Some(goes_past) = &mut self.goes_past else { return Some(not_ours) };
        PAST_ANOTHER_RECORD.fetch_add(1, Relaxed);
        #[cfg(test)]
        tests::WENT_PAST.lock().unwrap().push((not_ours.url.clone(), format!("{not_ours}")));
        if let Some(said) = goes_past.met(&not_ours, Instant::now()) {
            eprintln!("{said}");
        }
        self.own.as_mut()?.left = Some(not_ours.found);
        None
    }

    /// From now on every commit takes out of the metadata the snapshots
    /// that another took the place of longer ago than `keep`. `None`, as a
    /// handle begins: only the newest [`KEEP_SNAPSHOTS`] stay, whatever
    /// their age. What a snapshot named stays in the store either way: that
    /// is for [`crate::upkeep`] to take away.
    pub fn keep_snapshots_for(&mut self, keep: Option<Duration>) {
        self.keep_ms = keep.map(|keep| keep.as_millis() as i64);
    }

    /// From now on the manifests this handle writes bear `writer` in their
    /// names, see [`manifest_writer`]. Several servers may write one table,
    /// and each merges the commits that are its own: what tells them apart
    /// is in the table, so a server that starts again finds its commits.
    /// Quickwit keeps the node in each split's metadata for the same use.
    pub fn write_as(&mut self, writer: Option<&str>) {
        self.writer = writer.and_then(writer_name);
    }

    /// For measuring what the look is worth: from now on this handle begins
    /// every commit from the version it last saw, as every handle did
    /// before [`Table::catch_up`].
    pub fn never_look(&mut self) {
        self.blind = true;
    }

    /// For measuring a table at age: from now on a commit of rows lists
    /// every `files` of its files in a manifest of their own, where it
    /// would list them all in one. Months of merges leave a table with a
    /// manifest for each file they made, and this makes such a table in
    /// one commit.
    pub fn manifest_every(&mut self, files: usize) {
        self.apart = Some(files.max(1));
    }

    /// Bring this handle up to the table's newest version, which another
    /// writer may have made. Says whether there was a later one.
    pub async fn refresh(&mut self) -> Result<bool> {
        if let Some(pointer) = &self.store.pointer {
            // One question of the catalog when there is no later version.
            return match self.named_now(pointer).await? {
                Named::Nothing => Err(self.no_longer_there(self.state.version, false).await),
                Named::Held => Ok(false),
                Named::Another(named) => {
                    let later = named.version > self.state.version;
                    self.state = named;
                    Ok(later)
                }
            };
        }
        // By the names in its own directory: the version this handle holds
        // may have been retired since, and the newest is found all the same.
        let latest = self.later(true).await?;
        let later = latest.is_some();
        if let Some(latest) = latest {
            self.state = latest;
        }
        Ok(later)
    }

    /// What is said where the table is not there to be read again, at
    /// `version` or later. With `whole` the place is looked over for the
    /// newest version to go back to, which takes a listing of the table's
    /// metadata: not for what is asked every few seconds.
    async fn no_longer_there(&self, version: u64, whole: bool) -> anyhow::Error {
        let store = &self.store;
        let Some(pointer) = &store.pointer else { return anyhow!("metadata version {version} exists but cannot be read") };
        let newest = match whole {
            true => match metadata_files(store).await {
                Ok((files, _)) => newest_whole(store, files, None).await.ok().map(Looked::newest),
                Err(_) => None,
            },
            false => None,
        };
        NotInCatalog { catalog: pointer.catalog.place(), table: pointer.table.to_string(), url: store.url.clone(), held: Some(self.state.version), newest, told: None, other: None }.into()
    }

    /// The newest version of the table past the one this handle holds, when
    /// there is one: another writer's.
    ///
    /// In a table kept by its own directory a name that upkeep has freed
    /// says nothing of the table ([`put_after`]): no next name is there
    /// though the table has gone on, or the next name holds what another
    /// handle as far behind has put. So after going forward by the names
    /// the handle holds the version it came from against the store; where
    /// that does not stand, the newest version is found by the listing.
    /// `sure` asks for the same where no next name was found: a commit does
    /// not need it, its own look after its put saying as much.
    async fn later(&self, sure: bool) -> Result<Option<TableState>> {
        if let Some(pointer) = &self.store.pointer {
            return Ok(match self.named_now(pointer).await? {
                Named::Another(named) if named.version > self.state.version => Some(named),
                _ => None,
            });
        }
        let begun = Known::now();
        let later = Self::load_after(&self.store, self.state.version).await?;
        if later.is_none() && !sure {
            return Ok(later);
        }
        if self.state.stands(&self.store).await? {
            self.known.set(begun);
            return Ok(later);
        }
        LOST_AFTER_WALK.more(format_args!("version {} of the table at {}, which this handle had, is not in the store as it was: the newest version is found by a listing", self.state.version, self.store.url));
        match Self::load_listed(&self.store).await? {
            Some(newest) => {
                self.known.set(begun);
                Ok(Some(newest))
            }
            None => bail!("the table at {} has no version in the store", self.store.url),
        }
    }

    /// Try to make `body` the version after the one this handle holds, until
    /// it is known whether it landed: every commit passes here. Where it did
    /// not, the table's newest version comes with the answer, and where it
    /// did, none does.
    ///
    /// Nothing is concluded from a catalog that still names the version held:
    /// it may have refused a try that is made on a later one all the same, or
    /// have made one whose answer is out, and be read in a copy that lags. The
    /// try is made again as it is, which the catalog refuses for as long as
    /// it has another version. Nor is a commit made on an older version, or
    /// on another line of versions, than this handle holds ([`SetBack`]), or
    /// on the one it holds where a later was made ([`Table::none_later`]). Of
    /// rows that is asked only once it was found: it takes a read of the list
    /// of the table's files, and rows are committed every few seconds.
    async fn put_and_see(&self, version: u64, body: Vec<u8>, unanswered: &mut Unanswered, of: CommitOf) -> Result<(Try, Option<TableState>)> {
        let (mut again, mut same) = (TriedAgain::default(), TriedAgain::default());
        loop {
            // Asked before each try: what kept the last from being made may have ended with a database that was put back.
            let asks = matches!(of, CommitOf::Other) || self.behind.by_list().is_some();
            if let Some(err) = if asks { self.none_later().await.err() } else { None } {
                match err.is::<SetBack>() {
                    true if !self.waits(of) => return Err(err),
                    true => self.behind.say(&err),
                    false => again.say(format_args!("a look for a later version than {}", self.state.version), &err),
                }
                tokio::time::sleep(TriedAgain::EVERY).await;
                continue;
            }
            let landed = match put_version(&self.store, Some(&self.state), version, body.clone(), unanswered, self.sends.as_ref()).await {
                Ok(landed) => landed,
                Err(err) => {
                    again.say(format_args!("commit of metadata version {version}"), &err);
                    tokio::time::sleep(TriedAgain::EVERY).await;
                    continue;
                }
            };
            if landed.landed {
                return Ok((landed, None));
            }
            let latest = self.newest_since(version, of).await?;
            if self.store.pointer.is_some() && latest.location == self.state.location {
                same.say(format_args!("commit of metadata version {version}"), &anyhow!("the catalog did not take it, and names the version that it was made from"));
                tokio::time::sleep(TriedAgain::EVERY).await;
                continue;
            }
            return Ok((landed, Some(latest)));
        }
    }

    /// The table's newest version after a try at `version` that did not land,
    /// waited for while it cannot be read, and by a server while the catalog
    /// names an older one than this handle holds ([`Table::waits`]).
    async fn newest_since(&self, version: u64, of: CommitOf) -> Result<TableState> {
        let mut again = TriedAgain::default();
        loop {
            match self.retaken(version).await {
                Ok(Some(state)) => return Ok(state),
                Ok(None) => return Err(self.no_longer_there(version, !matches!(of, CommitOf::Other)).await),
                Err(err) if err.is::<SetBack>() && !self.waits(of) => return Err(err),
                Err(err) if err.is::<SetBack>() => self.behind.say(&err),
                Err(err) => again.say(format_args!("reload of table metadata"), &err),
            }
            tokio::time::sleep(TriedAgain::EVERY).await;
        }
    }

    /// Whether a commit waits while the catalog names an older version than
    /// was made. A server's does: what that has of rows is in its log or,
    /// without one, nowhere else. It waits no longer once the server is to
    /// stop, but for rows without a log.
    fn waits(&self, of: CommitOf) -> bool {
        self.stops.as_ref().is_some_and(|stops| matches!(of, CommitOf::Rows) || !stops.load(Relaxed))
    }

    /// Whether no later version of the table was made than the one this handle
    /// holds, as a start asks ([`made_later`]): a program that last looked
    /// before that version was made has not had it, and to it nothing is wrong
    /// with a catalog that names the one before. An error where the catalog
    /// names that one still ([`SetBack`]).
    ///
    /// Once a later one was found it is so until the catalog or the list says
    /// otherwise. The catalog is asked each time, and first: it is what is
    /// waited for. The list, which is read whole, is read again each minute,
    /// and a store that does not give it out then has not said that it is gone.
    async fn none_later(&self) -> Result<bool> {
        let (Some(pointer), Some(location)) = (&self.store.pointer, &self.state.location) else { return Ok(true) };
        let found = self.behind.by_list();
        if found.is_some() && !still_named(pointer, location).await? {
            return Ok(false);
        }
        let held = match &found {
            Some((held, read)) if read.elapsed() < Behind::LIST_READ_EVERY => held.clone(),
            _ => {
                let Some(held) = made_later(&self.store, self.state.version, &self.state.doc, found.is_some()).await? else {
                    if found.is_some() {
                        self.behind.is(false);
                    }
                    return Ok(true);
                };
                if found.is_none() && !still_named(pointer, location).await? {
                    return Ok(false);
                }
                self.behind.found(Some(&held));
                held
            }
        };
        self.behind.is(true);
        Err(SetBack { catalog: pointer.catalog.place(), table: pointer.table.to_string(), named: self.state.version, apart: false, since: None, held, had: false, start: false }.into())
    }

    /// A commit is not made, for what `err` says. Where that is an older
    /// version in the catalog, what its tries had stored is deleted, but not
    /// where one was not answered: that may be a version all the same.
    async fn given_up(&self, err: anyhow::Error, unanswered: &Unanswered, snapshot_id: i64, conflicts: u32, tag: &str) -> anyhow::Error {
        if err.is::<SetBack>() && unanswered.0.is_empty() {
            discard_attempts(&self.store, snapshot_id, conflicts + 1, tag).await;
        }
        err
    }

    /// What the catalog names now, to a handle that has a version already.
    /// An error where that is an older version than this handle's, or one
    /// that was not made from it.
    async fn named_now(&self, pointer: &crate::catalog::Pointer) -> Result<Named> {
        let Some(at) = pointer.current().await? else { return Ok(Named::Nothing) };
        let version = at.version;
        let named = if Some(&at.location) == self.state.location.as_ref() {
            // Where a later one was found that this handle has not had, it is so until that is asked again.
            if self.behind.by_list().is_some() && !self.none_later().await? {
                return Ok(Named::Held);
            }
            Named::Held
        } else if version < self.state.version {
            return Err(self.set_back(pointer, version, false, self.another_since(&at.location).await));
        } else {
            let named = Self::load_at(&self.store, pointer, at).await?;
            if named.leaves_out(&self.state) {
                return Err(self.set_back(pointer, version, true, made_since(&named.doc, &self.state.doc)));
            }
            Named::Another(named)
        };
        if self.behind.is(false) {
            eprintln!("the catalog at {} names version {version} of the table {} now, and it is gone on with", pointer.catalog.place(), pointer.table);
        }
        Ok(named)
    }

    /// Of the version that the catalog names at `location`, by a lower number
    /// than this handle's: when its table was made, where that is another one
    /// that was made after this handle's ([`made_since`]). Its metadata is
    /// read for that once and then once a minute, since the catalog is asked
    /// at every try. One that cannot be read says nothing.
    async fn another_since(&self, location: &str) -> Option<u64> {
        if let Some(since) = self.behind.since(location) {
            return since;
        }
        let read = async { get(&self.store, &self.store.key(&inside(&self.store, location)?)).await };
        let named = tokio::time::timeout(Duration::from_secs(5), read).await.ok().and_then(Result::ok).flatten();
        let since = named.and_then(|bytes| made_since(&serde_json::from_slice(&bytes).ok()?, &self.state.doc));
        self.behind.looked(location, since);
        since
    }

    fn set_back(&self, pointer: &crate::catalog::Pointer, named: u64, apart: bool, since: Option<u64>) -> anyhow::Error {
        self.behind.is(true);
        let held = Newest { version: self.state.version, rows: self.total_rows(), file: self.state.metadata_url(&self.store) };
        SetBack { catalog: pointer.catalog.place(), table: pointer.table.to_string(), named, apart, since, held, had: true, start: false }.into()
    }

    /// Says why a step was left, which others are for the same reason: that
    /// the table is set back is said once for all of them, and then each
    /// minute.
    pub(crate) fn say_left(&self, what: &str, err: &anyhow::Error) {
        match err.is::<SetBack>() {
            true => self.behind.say(err),
            false => eprintln!("{what}: {err:#}"),
        }
    }

    /// Whether the catalog names an older version of the table than this
    /// handle holds, or none made from it. Asked by whoever deletes what no
    /// version names, which goes by the version that the catalog names.
    pub(crate) async fn is_set_back(&self) -> Result<()> {
        match &self.store.pointer {
            Some(pointer) => self.named_now(pointer).await.map(|_| ()),
            None => Ok(()),
        }
    }

    /// From now on this handle waits while the catalog names an older version
    /// than it holds, until `stops` says that its server is to stop. What it
    /// returns says whether that was so when the catalog was last asked.
    pub fn waits_until(&mut self, stops: Arc<std::sync::atomic::AtomicBool>) -> Arc<std::sync::atomic::AtomicBool> {
        self.stops = Some(stops);
        self.behind.so.clone()
    }

    /// The newest version after a try at `version` that did not land: the
    /// name was taken, or what this handle put at it was taken away again,
    /// or is believed made and is not the newest ([`put_after`]).
    async fn retaken(&self, _version: u64) -> Result<Option<TableState>> {
        if let Some(pointer) = &self.store.pointer {
            return Ok(match self.named_now(pointer).await? {
                Named::Nothing => None,
                Named::Held => Some(self.state.clone()),
                Named::Another(named) => Some(named),
            });
        }
        // Nothing later, and the version held stands: what had the name has
        // left it again, and the try is made once more from here. After a
        // pause: a store that goes on saying so is not asked without one.
        let later = self.later(true).await?;
        if later.is_none() {
            tokio::time::sleep(TriedAgain::EVERY).await;
        }
        Ok(Some(later.unwrap_or_else(|| self.state.clone())))
    }

    /// What became of a commit tried as `version` of which `latest`, the
    /// newest version, does not say it: what the versions before it say
    /// ([`had`]). Asked only where an answer was lost, and patiently: a store
    /// that is away for a while leaves no commit in doubt. One that says that
    /// this program may not read a version is asked for [`REFUSED_FOR`] and
    /// no longer: a store may say so of what is not there, to whoever may
    /// not list what is, and the version may have been retired.
    async fn asked_of_the_logs(&self, latest: &TableState, version: u64, unanswered: &Unanswered) -> Became {
        // Since when every try has been refused. Each begins at the newest
        // version once more, and may read many before the one it may not.
        let (mut again, mut refused) = (TriedAgain::default(), None);
        loop {
            match had(&self.store, latest, version, unanswered).await {
                Ok(Some(true)) => return Became::Made,
                Ok(Some(false)) => return Became::NotMade,
                Ok(None) => return Became::NotKnown,
                Err(err) => {
                    again.say(format_args!("the look for metadata version {version} in the logs of those since"), &err);
                    let may_not = may_not_read(&err);
                    refused = may_not.then(|| refused.unwrap_or_else(tokio::time::Instant::now));
                    if refused.is_some_and(|since| since.elapsed() >= REFUSED_FOR) {
                        return Became::NotKnown;
                    }
                    tokio::time::sleep(TriedAgain::EVERY).await;
                }
            }
        }
    }

    /// Before the first attempt of a commit, on a table where this handle
    /// has met another writer: the versions made since it last looked.
    /// Without the look the attempt is built on a version as old as the
    /// handle's last commit, which on a table several servers write to has
    /// been passed already, and the attempt is lost with what it stored. A
    /// handle that keeps finding nothing stops looking. A handle that has
    /// been quiet looks whatever it has met ([`Table::look_first`]).
    async fn catch_up(&mut self) {
        if self.look_first().await || self.looks == 0 || self.blind {
            return;
        }
        match self.later(false).await {
            Ok(Some(latest)) => {
                self.state = latest;
                self.looks = LOOKS_AFTER_ANOTHER;
            }
            Ok(None) => self.looks -= 1,
            // The attempt finds out for itself.
            Err(err) if err.is::<SetBack>() => {}
            Err(err) => eprintln!("looking for a later version of the table failed: {err:#}"),
        }
    }

    /// Before the first attempt of a commit, in a table kept by its own
    /// directory, by a handle that has not known its version for the
    /// table's newest for [`QUIET`]: it finds the newest, and is sure. A
    /// writer left silent for longer than versions are kept so comes to the
    /// table's line without putting a version at a freed name, where it
    /// would lie for an upkeep to read, for a writer as far behind to build
    /// on, and for a late delete to take. Says whether it looked. A look
    /// that fails leaves the commit to its own look after its put.
    async fn look_first(&mut self) -> bool {
        if self.blind || self.store.pointer.is_some() || !self.known.quiet() {
            return false;
        }
        match self.later(true).await {
            Ok(Some(latest)) => {
                self.state = latest;
                self.looks = LOOKS_AFTER_ANOTHER;
            }
            Ok(None) => {}
            Err(err) => eprintln!("looking for the table's newest version before a commit failed: {err:#}"),
        }
        true
    }

    /// Take out of the table's metadata the snapshots that another took the
    /// place of before `cutoff_ms`, in a commit of its own that adds no
    /// snapshot: the same files under a new version. `None` when there is
    /// no such snapshot. A commit of rows or of merged files does the same
    /// on its way, see [`Table::keep_snapshots_for`]; this is for a table
    /// nobody is writing to.
    pub async fn expire(&mut self, cutoff_ms: i64) -> Result<Option<CommitOutcome>> {
        // Nothing to take out by what this handle holds: no commit, and
        // no look either. A server at rest asks this at every turn.
        if drop_superseded(&mut self.state.doc.clone(), cutoff_ms) == 0 {
            return Ok(None);
        }
        self.look_first().await;
        let mut conflicts = 0u32;
        loop {
            let base = &self.state;
            let mut doc = base.doc.clone();
            if drop_superseded(&mut doc, cutoff_ms) == 0 {
                return Ok(None);
            }
            let timestamp = now_ms().max(base.i64_field("last-updated-ms") + 1);
            doc["last-updated-ms"] = json!(timestamp);
            push_bounded(
                &mut doc["metadata-log"],
                json!({
                    "timestamp-ms": base.i64_field("last-updated-ms"),
                    "metadata-file": base.metadata_url(&self.store),
                }),
                KEEP_METADATA_LOG,
            );
            let version = base.version + 1;
            let snapshot_id = base.current_snapshot().and_then(|s| s.get("snapshot-id")?.as_i64()).unwrap_or(-1);
            let body = doc.to_string().into_bytes();
            let metadata_bytes = body.len() as u64;
            let begun = Known::now();
            // Whether a try that was not answered landed is not asked. Made
            // once more it is the same change, and nothing is taken away.
            let (landed, latest) = self.put_and_see(version, body, &mut Unanswered::default(), CommitOf::Other).await?;
            let outcome = CommitOutcome { version, snapshot_id, conflicts, metadata_bytes, ..Default::default() };
            let Some(latest) = latest else {
                let (manifests, aggregates) = (base.manifests.clone(), base.aggregates.clone());
                self.state = TableState { version, doc, manifests, aggregates, location: landed.location };
                self.known.set(begun);
                let (file_list_ns, file_list_bytes) = self.publish().await;
                return Ok(Some(CommitOutcome { file_list_ns, file_list_bytes, ..outcome }));
            };

            // Taken by another, or by this put, whose answer was lost: the
            // version is then the document we sent.
            let ours = latest.version == version && latest.doc == doc;
            self.state = latest;
            if ours {
                let (file_list_ns, file_list_bytes) = self.publish().await;
                return Ok(Some(CommitOutcome { file_list_ns, file_list_bytes, ..outcome }));
            }
            conflicts += 1;
        }
    }

    /// The table's term packs, each by its path under the table's location.
    pub fn term_packs(&self) -> Vec<PackRef> {
        term_packs(&self.state.doc)
    }

    /// How long the table keeps its rows, as the version at hand says.
    pub fn retention(&self) -> Retention {
        Retention::of(&self.state.doc)
    }

    /// What the index of each of the table's files holds, where the table
    /// says ([`INDEX_LIST_PROPERTY`]): what whoever writes rows of the
    /// table again builds for them.
    pub fn index_said(&self) -> Option<crate::index::IndexSet> {
        index_said(&self.state.doc)
    }

    /// Check that this table's index properties match what `options` would write.
    pub(crate) fn check_index(&self, options: &TableOptions) -> Result<()> {
        check_index(&self.state.doc, &self.store.url, options)
    }

    /// Write down how long the table keeps its rows, in a commit of its own
    /// that adds no snapshot. Whoever keeps the table follows it from the
    /// next version it reads. `false` when the table says so already.
    pub async fn set_retention(&mut self, retention: Retention) -> Result<bool> {
        let value = retention.seconds().map(|seconds| seconds.to_string());
        let outcome = self
            .set_properties(|doc| {
                let said = doc["properties"][RETENTION_PROPERTY].as_str();
                Ok(if said == value.as_deref() { Vec::new() } else { vec![(RETENTION_PROPERTY.to_string(), value.clone())] })
            })
            .await?;
        Ok(outcome.is_some())
    }

    /// Name `packs` as the table's term packs, in a commit of its own that
    /// adds no snapshot: the same files under a new version, as
    /// [`Table::expire`] makes. `None` when the table names them already.
    pub async fn set_term_packs(&mut self, packs: &[PackRef]) -> Result<Option<CommitOutcome>> {
        self.set_properties(|doc| {
            if term_packs(doc).as_slice() == packs {
                return Ok(Vec::new());
            }
            let value = if packs.is_empty() { None } else { Some(serde_json::to_string(packs)?) };
            Ok(vec![(TERM_PACKS_PROPERTY.to_string(), value)])
        })
        .await
    }

    /// The writer that keeps the table for now, and the time in
    /// milliseconds until which it does, see [`Table::keep_as`].
    pub fn keeper(&self) -> Option<(String, i64)> {
        match self.store.pointer {
            Some(_) => self.kept.clone(),
            None => keeper(&self.state.doc),
        }
    }

    /// Whether who keeps the table is a question for a catalog, which
    /// answers it at any time, and not for the table's newest version.
    pub fn keeper_in_catalog(&self) -> bool {
        self.store.pointer.is_some()
    }

    /// Ask that `writer` be the one that keeps the table, for `lease` from
    /// now, and say whether it is. A table's upkeep is one server's work,
    /// and every server that writes to the table would do all of it, so
    /// they take it in turns: the table names who has it and until when,
    /// and the name is set by a commit, which only one of two writers
    /// asking at once can win. Another writer's name that has not run out
    /// is left alone; one's own is renewed when half of it is gone; one
    /// that has run out is anyone's, so a server that leaves is replaced.
    /// The clocks of two servers may differ by more than the commit takes:
    /// what the name saves is work, and two servers keeping the table for a
    /// moment do each other no harm.
    ///
    /// A table kept in a catalog has the name there and not among its
    /// properties ([`crate::catalog::Catalog::keep`]): asking, renewing and
    /// giving up make no version of the table, and the time is the
    /// catalog's.
    pub async fn keep_as(&mut self, writer: &str, lease: Duration) -> Result<bool> {
        if let Some(pointer) = &self.store.pointer {
            let held = pointer.catalog.keep(&pointer.table, writer, lease.as_millis() as i64).await?;
            let now = now_ms();
            self.kept = held.map(|(holder, left_ms)| (holder, now + left_ms));
            return Ok(matches!(&self.kept, Some((holder, until)) if holder == writer && *until > now));
        }
        // The newest version says who has it, whoever wrote that version.
        if let Some(latest) = self.later(true).await? {
            self.state = latest;
        }
        let lease_ms = lease.as_millis() as i64;
        self.set_properties(|doc| {
            let now = now_ms();
            Ok(match keeper(doc) {
                Some((holder, until)) if holder != writer && until > now => Vec::new(),
                Some((holder, until)) if holder == writer && until - now > lease_ms / 2 => Vec::new(),
                _ => vec![(KEEPER_PROPERTY.to_string(), Some(json!({"writer": writer, "until-ms": now + lease_ms}).to_string()))],
            })
        })
        .await?;
        Ok(matches!(self.keeper(), Some((holder, until)) if holder == writer && until > now_ms()))
    }

    /// Give the table up as `writer` leaves: where the table names it as
    /// the one that keeps it, the name is taken away, so that the next to
    /// ask has the table at once and does not wait for the name to run
    /// out. Says whether there was a name to take away. A writer that is
    /// stopped without the chance to do this is replaced as before, when
    /// its name has run out.
    pub async fn let_go(&mut self, writer: &str) -> Result<bool> {
        if let Some(pointer) = &self.store.pointer {
            let gone = pointer.catalog.give_up(&pointer.table, writer).await?;
            if gone {
                self.kept = None;
            }
            return Ok(gone);
        }
        if let Some(latest) = self.later(true).await? {
            self.state = latest;
        }
        let outcome = self
            .set_properties(|doc| {
                Ok(match keeper(doc) {
                    Some((holder, _)) if holder == writer => vec![(KEEPER_PROPERTY.to_string(), None)],
                    _ => Vec::new(),
                })
            })
            .await?;
        Ok(outcome.is_some())
    }

    /// Change the table's properties in a commit of its own that adds no
    /// snapshot: the same files under a new version, as [`Table::expire`]
    /// makes. `change` is asked of every version the commit is tried on
    /// which properties to set, or with `None` to take away; when it names
    /// none, nothing is committed and the answer is `None`.
    async fn set_properties(&mut self, change: impl Fn(&Value) -> Result<Vec<(String, Option<String>)>>) -> Result<Option<CommitOutcome>> {
        // Nothing to change by what this handle holds: no commit, and no
        // look either.
        if change(&self.state.doc)?.is_empty() {
            return Ok(None);
        }
        self.look_first().await;
        let mut conflicts = 0u32;
        loop {
            let base = &self.state;
            let changes = change(&base.doc)?;
            if changes.is_empty() {
                return Ok(None);
            }
            let mut doc = base.doc.clone();
            if !doc["properties"].is_object() {
                doc["properties"] = json!({});
            }
            let properties = doc["properties"].as_object_mut().expect("an object");
            for (name, value) in changes {
                match value {
                    Some(value) => properties.insert(name, json!(value)),
                    None => properties.remove(&name),
                };
            }
            let timestamp = now_ms().max(base.i64_field("last-updated-ms") + 1);
            doc["last-updated-ms"] = json!(timestamp);
            push_bounded(
                &mut doc["metadata-log"],
                json!({
                    "timestamp-ms": base.i64_field("last-updated-ms"),
                    "metadata-file": base.metadata_url(&self.store),
                }),
                KEEP_METADATA_LOG,
            );
            let version = base.version + 1;
            let snapshot_id = base.current_snapshot().and_then(|s| s.get("snapshot-id")?.as_i64()).unwrap_or(-1);
            let body = doc.to_string().into_bytes();
            let metadata_bytes = body.len() as u64;
            let begun = Known::now();
            // Whether a try that was not answered landed is not asked. Made
            // once more it is the same change, and nothing is taken away.
            let (landed, latest) = self.put_and_see(version, body, &mut Unanswered::default(), CommitOf::Other).await?;
            let outcome = CommitOutcome { version, snapshot_id, conflicts, metadata_bytes, ..Default::default() };
            let Some(latest) = latest else {
                let (manifests, aggregates) = (base.manifests.clone(), base.aggregates.clone());
                self.state = TableState { version, doc, manifests, aggregates, location: landed.location };
                self.known.set(begun);
                let (file_list_ns, file_list_bytes) = self.publish().await;
                return Ok(Some(CommitOutcome { file_list_ns, file_list_bytes, ..outcome }));
            };
            // Version taken: by this put, when only its response was lost,
            // or by another's commit, on top of which the change is made.
            let ours = latest.version == version && latest.doc == doc;
            self.state = latest;
            if ours {
                let (file_list_ns, file_list_bytes) = self.publish().await;
                return Ok(Some(CommitOutcome { file_list_ns, file_list_bytes, ..outcome }));
            }
            conflicts += 1;
            self.looks = LOOKS_AFTER_ANOTHER;
        }
    }

    /// Whether the table was created to hold indexes with positions.
    pub fn index_positions(&self) -> bool {
        index_positions(&self.state.doc)
    }

    /// The columns whose values the table was created to hold as terms of
    /// its indexes.
    pub fn index_fields(&self) -> Vec<String> {
        index_fields(&self.state.doc)
    }

    pub fn total_rows(&self) -> u64 {
        self.state.total("total-records")
    }

    /// The newest metadata version, starting the search at `after` when the
    /// caller already knows a version that exists.
    async fn load_latest(store: &Store, after: Option<u64>) -> Result<Option<TableState>> {
        if let Some(pointer) = &store.pointer {
            return match pointer.current().await? {
                Some(at) => Self::load_at(store, pointer, at).await.map(Some),
                None => Ok(None),
            };
        }
        let version = match after {
            Some(v) => v,
            None => {
                // From the hint first: it names what was the newest version
                // when it was written, and the walk from there finds what
                // has followed. A listing of the table's metadata is a
                // request for every thousand objects under it, of which a
                // table has more with every manifest it keeps: three seconds
                // for one of 25,000, where this is two small requests. The
                // listing is still what says there is no table, and what
                // finds the newest version when the hint is gone or names
                // one that has been retired.
                if let Some(hinted) = read_hint(store).await.ok().flatten() {
                    if let Some(bytes) = get(store, &Self::metadata_key(store, hinted)).await? {
                        return Self::load_from(store, hinted, bytes, None).await.map(Some);
                    }
                }
                match versions_to_the_newest(store).await?.last() {
                    Some(newest) => *newest,
                    None => return Ok(None),
                }
            }
        };
        let key = Self::metadata_key(store, version);
        let (first, hint) = tokio::join!(get(store, &key), read_hint(store));
        match first? {
            Some(bytes) => Self::load_from(store, version, bytes, hint.ok().flatten()).await.map(Some),
            None => Ok(None),
        }
    }

    /// The newest version after `known`, when there is one: another
    /// writer's. One small request when there is none.
    async fn load_after(store: &Store, known: u64) -> Result<Option<TableState>> {
        let key = Self::metadata_key(store, known + 1);
        let (first, hint) = tokio::join!(get(store, &key), read_hint(store));
        match first? {
            Some(bytes) => Self::load_from(store, known + 1, bytes, hint.ok().flatten()).await.map(Some),
            None => Ok(None),
        }
    }

    /// The newest version of a table kept by its own directory, by the
    /// listing of its metadata: the highest name in the store, and what has
    /// followed it since. That one is of the table's line, a name that
    /// upkeep has freed being below every name in use: as far as a listing
    /// says, which is parts read one after another, and may show a version
    /// under the line as the highest where the line's own were retired and
    /// made between two of them.
    async fn load_listed(store: &Store) -> Result<Option<TableState>> {
        LISTED.0.fetch_add(1, Relaxed);
        let Some(newest) = versions_to_the_newest(store).await?.last().copied() else { return Ok(None) };
        match get(store, &Self::metadata_key(store, newest)).await? {
            Some(bytes) => Self::load_from(store, newest, bytes, None).await.map(Some),
            None => bail!("version {newest} of the table at {} left the store while it was read", store.url),
        }
    }

    /// The version a catalog names as the table's current one.
    async fn load_at(store: &Store, pointer: &crate::catalog::Pointer, at: crate::catalog::At) -> Result<TableState> {
        let relative = inside(store, &at.location)?;
        let bytes = get(store, &store.key(&relative)).await?.with_context(|| format!("the catalog names {} for {}, which is not in the store", at.location, pointer.table))?;
        let mut state = Self::state_of(store, at.version, &bytes).await?;
        pointer.note(at.version, &relative);
        state.location = Some(at.location);
        Ok(state)
    }

    /// The newest version at or after `version`, whose document is `bytes`.
    /// Versions are dense, so the walk goes forward until one is missing,
    /// after a jump to the hinted version when that is further on: a table
    /// several servers write to moves many versions between two commits of
    /// one of them. What a version names is read while the next version is
    /// looked for, so that the newest costs no round of its own.
    async fn load_from(store: &Store, mut version: u64, mut bytes: Bytes, hint: Option<u64>) -> Result<TableState> {
        if let Some(hint) = hint.filter(|hint| *hint > version + 1) {
            if let Some(ahead) = get(store, &Self::metadata_key(store, hint)).await? {
                (version, bytes) = (hint, ahead);
            }
        }
        loop {
            let key = Self::metadata_key(store, version + 1);
            let (next, state) = tokio::join!(get(store, &key), Self::state_of(store, version, &bytes));
            match next? {
                Some(later) => (version, bytes) = (version + 1, later),
                None => return state,
            }
        }
    }

    /// What the metadata document of `version` describes: its manifest list
    /// and its aggregates, read at once.
    async fn state_of(store: &Store, version: u64, bytes: &[u8]) -> Result<TableState> {
        let doc: Value = serde_json::from_slice(bytes).with_context(|| format!("parse metadata version {version}"))?;
        let mut state = TableState { version, doc, manifests: Vec::new(), aggregates: None, location: None };
        let relative = |url: &str| -> Result<String> {
            url.strip_prefix(store.url.trim_end_matches('/'))
                .map(|r| r.trim_start_matches('/').to_string())
                .with_context(|| format!("{url} is outside the table location"))
        };
        let list = state.its_snapshot(&store.url)?.and_then(|s| s.get("manifest-list")?.as_str().map(str::to_owned));
        let aggregates = state.current_snapshot().and_then(|s| s.get("summary")?.get(SUMMARY_KEY)?.as_str().map(str::to_owned));
        let manifests = async {
            match &list {
                Some(list) => {
                    let bytes = get(store, &store.key(&relative(list)?)).await?.with_context(|| format!("manifest list {list} is missing"))?;
                    decode_manifest_list(&bytes)
                }
                None => Ok(Vec::new()),
            }
        };
        let aggregates = async {
            match &aggregates {
                Some(url) => {
                    let bytes = get(store, &store.key(&relative(url)?)).await?.with_context(|| format!("table aggregates {url} are missing"))?;
                    Ok::<_, anyhow::Error>(Some(TableAggregates::from_json(&bytes)?))
                }
                None => Ok(None),
            }
        };
        (state.manifests, state.aggregates) = tokio::try_join!(manifests, aggregates)?;
        state.lists_its_rows(&state.manifests, &store.url)?;
        Ok(state)
    }

    /// The manifests of the current snapshot, in the order they were added.
    pub fn manifests(&self) -> &[ManifestRef] {
        &self.state.manifests
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn options(&self) -> TableOptions {
        self.options
    }

    /// The files of each manifest of the current snapshot, in the manifests'
    /// order. Only manifests this handle has not met are read.
    pub async fn list_files(&mut self) -> Result<Vec<Arc<Vec<LiveFile>>>> {
        let missing: Vec<ManifestRef> = self.state.manifests.iter().filter(|m| !self.listed.contains_key(&m.path)).cloned().collect();
        if !missing.is_empty() {
            let (store, shape) = (self.store.clone(), self.options.shape);
            // Futures that own what they use, behind one type: the committer's
            // task must be `Send` whatever lifetimes these would carry.
            let mut fetches: Vec<BoxFuture<'static, Result<(Arc<Vec<LiveFile>>, Word)>>> = Vec::with_capacity(missing.len());
            for manifest in &missing {
                let (store, manifest) = (store.clone(), manifest.clone());
                let said = self.unsummed.get(&manifest.path).cloned().filter(|said| manifest.counts(said).is_ok() || { passed_over(&store, &manifest.path); false });
                fetches.push(
                    async move {
                        // A gathered manifest from the list beside it, a
                        // fraction of its size, and once for this process
                        // however many handles ask.
                        // What is in doubt of one is said by that list.
                        if is_gathered(&manifest.path) {
                            let read = gathered_files(&store, &GatheredRef::of(&store, &manifest)?, shape, Lists::Summed).await?;
                            return Ok((read.with_context(|| format!("manifest {} is missing", manifest.path))?.files, Word::Good));
                        }
                        let read = manifest_read(&store, &manifest, shape).await?;
                        let (files, word) = settled(&store, &manifest.path, said, read).await?;
                        Ok((Arc::new(files), word))
                    }
                    .boxed(),
                );
            }
            let fetched: Vec<(Arc<Vec<LiveFile>>, Word)> = stream::iter(fetches).buffered(256).try_collect().await?;
            for (manifest, (files, word)) in missing.into_iter().zip(fetched) {
                if word != Word::Good {
                    self.doubted.insert(manifest.path.clone());
                }
                self.listed.insert(manifest.path, files);
            }
            self.unsummed = HashMap::new();
        }
        if self.listed.len() > self.state.manifests.len() {
            let current: HashSet<&str> = self.state.manifests.iter().map(|m| m.path.as_str()).collect();
            self.listed.retain(|path, _| current.contains(path.as_str()));
            forget_gathered(&self.store, &current);
        }
        Ok(self.state.manifests.iter().map(|m| self.listed[&m.path].clone()).collect())
    }

    /// Write a file list for no more than `files` files, where the table's
    /// own bound is [`FILE_LIST_MAX_FILES`]: for a test, and for the commit
    /// benchmark, of versions that have no list.
    pub fn lists_up_to(&mut self, files: usize) {
        self.list_max = files;
    }

    /// Whether the current version's own list says files that are in doubt.
    fn in_doubt(&self) -> bool {
        self.state.manifests.iter().any(|manifest| self.doubted.contains(&manifest.path))
    }

    /// Write the list of the current version's files, see [`FileList`].
    /// Returns its size: zero when the table has too many files for one.
    pub async fn put_file_list(&mut self) -> Result<u64> {
        let groups = self.list_files().await?;
        if let Err(err) = self.seal_gathered().await {
            eprintln!("the lists beside the gathered manifests of {} were not looked at: {err:#}", self.store.url);
        }
        // What the list holds itself: the files of a gathered manifest are
        // listed beside the manifest, and the list says how many.
        let held: usize = self.state.manifests.iter().zip(&groups).filter(|(m, _)| !is_gathered(&m.path)).map(|(_, files)| files.len()).sum();
        if held > self.list_max {
            // No list of this version: none of an earlier one may stand in its name, which is made to say so.
            let said = self.store.unwrite(&current_list_key(&self.store), Version { of: self.state.version, table: self.uuid(), read: list_version, has: table_has }).await;
            // Where the name is deleted, there or not, nothing is said of
            // it, as in 1.0.0. Where it is written, a failure is said as
            // a list's is: that of a write which was waited for
            // (`SIGLAKE_GCS_REWRITES=wait`) too, which was only counted.
            if let (Err(err), true) = (said, self.store.again.is_some()) {
                eprintln!("the name of the file list was not made to say that version {} has none: {err:#}", self.state.version);
            }
            self.sealed = Some(self.state.version);
            return Ok(0);
        }
        let store = &self.store;
        let manifests = self
            .state
            .manifests
            .iter()
            .zip(&groups)
            .map(|(m, files)| match is_gathered(&m.path) {
                true => ListedManifest { path: shorten(store, &m.path), files: Vec::new(), apart: Some((files.len() as u64, files.iter().map(|f| f.rows).sum())) },
                false => ListedManifest { path: shorten(store, &m.path), files: files.iter().map(|f| ListedFile::of(store, f)).collect(), apart: None },
            })
            .collect();
        let list = FileList {
            format: FILE_LIST_FORMAT,
            version: self.state.version,
            snapshot_id: self.state.current_snapshot().and_then(|s| s.get("snapshot-id")?.as_i64()).unwrap_or(-1),
            shape: self.options.shape.to_string(),
            rows: self.state.total("total-records"),
            positions: index_positions(&self.state.doc),
            fields: index_fields(&self.state.doc),
            packs: term_packs(&self.state.doc),
            metadata: self.state.location.as_deref().map(|location| shorten(store, location)),
            manifests,
        };
        let body = Bytes::from(match self.in_doubt() {
            true => unsummed_frame(&serde_json::to_vec(&list)?)?,
            false => list.encode()?,
        });
        let size = body.len() as u64;
        // Under its version's name, and under the name a first read asks for.
        let (versioned, current) = (file_list_key(store, self.state.version), current_list_key(store));
        let of = Version { of: self.state.version, table: self.uuid(), read: list_version, has: table_has };
        let (versioned, current) = tokio::join!(store.store.put(&versioned, PutPayload::from(body.clone())), store.rewrite(&current, body.clone(), of));
        versioned.context("put the file list")?;
        if let Err(err) = current {
            eprintln!("the file list of version {} was not written under its fixed name: {err:#}", self.state.version);
        }
        self.sealed = Some(self.state.version);
        Ok(size)
    }

    /// Write again the list beside each gathered manifest of the current
    /// version that has none, or one that has no sum or cannot be read
    /// ([`FilePart`]). Says how many it wrote. One that the store does not
    /// take is said, and tried again by whoever asks next.
    async fn seal_gathered(&self) -> Result<u64> {
        let (store, shape) = (&self.store, self.options.shape);
        let mut puts: Vec<BoxFuture<'static, bool>> = Vec::new();
        for manifest in self.state.manifests.iter().filter(|manifest| is_gathered(&manifest.path)) {
            let gathered = GatheredRef::of(store, manifest)?;
            let read = gathered_files(store, &gathered, shape, Lists::Summed).await?.with_context(|| format!("manifest {} is missing", manifest.path))?;
            if read.beside != Beside::Wanting {
                continue;
            }
            let (body, name) = (FilePart::of(store, &read.files).encode()?, part_name(&gathered.path).expect("the name of a gathered manifest"));
            let (store, url) = (store.clone(), manifest.path.clone());
            puts.push(
                async move {
                    let put = store.store.put(&store.key(&name), PutPayload::from(body)).await;
                    match &put {
                        Ok(_) => {
                            if let Some(read) = gathered_cache().lock().expect("gathered files").get_mut(&url) {
                                read.beside = Beside::Summed;
                            }
                        }
                        Err(err) => eprintln!("the list {name} of {} was not written again: {err:#}", store.url),
                    }
                    put.is_ok()
                }
                .boxed(),
            );
        }
        let written = stream::iter(puts).buffer_unordered(16).collect::<Vec<bool>>().await;
        Ok(written.into_iter().filter(|written| *written).count() as u64)
    }

    /// See that the lists of the table's newest version have a sum, those
    /// beside its gathered manifests too, where a release up to 1.0.2 wrote
    /// them: [`Table::republish`] on the newest version, once for each
    /// version this handle has not written the lists of itself. For the
    /// looks of whoever keeps the table.
    pub async fn seal(&mut self) -> Result<bool> {
        if self.sealed == Some(self.state.version) {
            return Ok(false);
        }
        self.refresh().await?;
        let wrote = self.republish().await?;
        if !wrote {
            self.sealed = Some(self.state.version);
        }
        Ok(wrote)
    }

    /// Start from the file list of the version this handle has loaded, when
    /// there is one, it has a sum and it agrees with the manifest list on
    /// every manifest's files and rows. Otherwise the manifests are read
    /// when they are needed.
    async fn take_file_list(&mut self) {
        let Ok(Some(bytes)) = get(&self.store, &file_list_key(&self.store, self.state.version)).await else { return };
        let Some(mut list) = sound(&self.store, format_args!("the file list of version {}", self.state.version), FileList::decode(&bytes)) else { return };
        if !readable(list.format) || list.version != self.state.version || list.manifests.len() != self.state.manifests.len() {
            return;
        }
        if !has_sum(&bytes) {
            let said = |manifest: ListedManifest| (lengthen(&self.store, &manifest.path), manifest.files.into_iter().map(|file| file.live(&self.store)).collect());
            self.unsummed = list.manifests.into_iter().filter(|manifest| manifest.apart.is_none()).map(said).collect();
            return;
        }
        let Ok(Some(groups)) = list.groups(&self.store, self.options.shape, true, Lists::Summed).await else { return };
        let mut listed = HashMap::with_capacity(groups.len());
        for (manifest, (path, files)) in self.state.manifests.iter().zip(groups) {
            if path != manifest.path || manifest.counts(files.iter()).is_err() {
                return;
            }
            listed.insert(manifest.path.clone(), files);
        }
        self.listed = listed;
    }

    /// Write the hint and the file list again if the list under its fixed
    /// name is not this version's, or has no sum: a writer that stopped
    /// between a commit and its file list left an earlier one there, and a
    /// table written before there was such a list has none. The lists
    /// beside the version's gathered manifests first
    /// ([`Table::seal_gathered`]). Says whether it wrote. A later version's
    /// list stays, whatever the catalog names: by it alone a start sees that
    /// there was one ([`made_later`]).
    pub async fn republish(&mut self) -> Result<bool> {
        let beside = self.seal_gathered().await? > 0;
        // One of files in doubt ([`Word::Doubted`]) has none, and is not written again for want of it.
        let in_doubt = self.in_doubt();
        let this_version = |bytes: &[u8]| (has_sum(bytes) || in_doubt) && FileList::decode(bytes).is_ok_and(|list| readable(list.format) && list.version == self.state.version && list.is_of(&self.store, self.state.location.as_deref()));
        let key = current_list_key(&self.store);
        if self.store.again.is_none() {
            // In S3 and in a directory, as it has been done since 1.0.0:
            // the same requests, the same answer, and what the writing
            // cannot do said and not passed on. A table with more files
            // than a list is written for has no such name there, and has
            // its hint written again each time, which another writer's
            // may have come after.
            let current = get(&self.store, &key).await?;
            if current.is_some_and(|bytes| this_version(&bytes)) || !self.none_later().await? {
                return Ok(beside);
            }
            self.publish().await;
            return Ok(true);
        }
        // This handle's own write of this version, put off, is still to
        // go: the name is judged when it has gone, which whoever closes
        // the table waits for, and is not written a second time meanwhile.
        if self.store.rewrite_on_its_way(&key).is_some_and(|version| version >= self.state.version) {
            return Ok(beside);
        }
        let current = get(&self.store, &key).await?;
        let as_it_should_be = match &current {
            Some(bytes) if !no_list(bytes) => this_version(bytes),
            // It says there is none: so it should, if this version has
            // none. Where the files cannot be counted the name is written
            // again, which counts them itself and says what fails.
            Some(_) => self.list_holds().await.is_ok_and(|held| held > self.list_max),
            None => false,
        };
        if as_it_should_be || !self.none_later().await? {
            return Ok(beside);
        }
        // What is there is not what this handle last wrote there, or it
        // would be this version's: the handle asks what is there before it
        // writes, and does not take its own word that it has written it.
        // Nor for the hint, which is written with it: whatever came over
        // the one name behind this handle may have come over the other.
        self.store.look_again(&key).await;
        self.store.look_again(&hint_key(&self.store)).await;
        self.publish().await;
        Ok(true)
    }

    /// How many files the list of the current version holds itself: those
    /// of a gathered manifest are listed beside the manifest.
    async fn list_holds(&mut self) -> Result<usize> {
        let groups = self.list_files().await?;
        Ok(self.state.manifests.iter().zip(&groups).filter(|(m, _)| !is_gathered(&m.path)).map(|(_, files)| files.len()).sum())
    }

    /// After a commit has landed: the hint and the file list, for readers.
    /// Best effort both, at once. Returns the time the list took and its size.
    async fn publish(&mut self) -> (u64, u64) {
        let (store, version, table) = (self.store.clone(), self.state.version, self.uuid());
        let list = async {
            let started = Instant::now();
            let bytes = match self.put_file_list().await {
                Ok(bytes) => bytes,
                Err(err) => {
                    eprintln!("the file list of version {version} was not written: {err:#}");
                    0
                }
            };
            (started.elapsed().as_nanos() as u64, bytes)
        };
        let (_, list) = tokio::join!(write_hint(&store, version, table), list);
        list
    }

    /// The data files one manifest of the table lists.
    pub async fn manifest_files(&self, manifest: &ManifestRef) -> Result<Vec<LiveFile>> {
        manifest_files(&self.store, manifest, self.options.shape).await
    }

    /// Put `added` in the place of every file of the `replaced` manifests, in
    /// one snapshot: the same rows in other files. Retries until it lands,
    /// and fails if another writer has taken any of those manifests out of
    /// the table meanwhile. The files replaced stay in the store, where
    /// earlier snapshots still name them.
    pub async fn replace(&mut self, replaced: &[(ManifestRef, Vec<LiveFile>)], added: &[DataFile]) -> Result<CommitOutcome> {
        self.swap(replaced, added, false).await
    }

    /// Take every file of the `dropped` manifests out of the table in one
    /// snapshot, and their rows with them: what a table that keeps its rows
    /// for a time does with those past it. The snapshot lists the files as
    /// deleted in a manifest of its own, which the next commit leaves out of
    /// its list, as Iceberg's own writers do. The files stay in the store,
    /// where earlier snapshots still name them, until those are retired.
    /// Fails if another writer has taken any of the manifests out of the
    /// table meanwhile. The table's aggregates end here: what the dropped
    /// files counted is not known apart from the rest.
    pub async fn drop_files(&mut self, dropped: &[(ManifestRef, Vec<LiveFile>)]) -> Result<CommitOutcome> {
        self.swap(dropped, &[], true).await
    }

    /// [`Table::replace`], and with `dropping` [`Table::drop_files`].
    async fn swap(&mut self, replaced: &[(ManifestRef, Vec<LiveFile>)], added: &[DataFile], dropping: bool) -> Result<CommitOutcome> {
        let snapshot_id = new_snapshot_id();
        let tag = uuid::Uuid::now_v7().simple().to_string();
        let removed: Vec<(i64, DataFile)> = replaced.iter().flat_map(|(m, files)| files.iter().map(|f| (m.sequence_number, f.as_data_file()))).collect();
        let (removed_rows, removed_bytes) = removed.iter().fold((0u64, 0u64), |(r, b), (_, f)| (r + f.rows, b + f.size));
        let (rows, bytes) = added.iter().fold((0u64, 0u64), |(r, b), f| (r + f.rows, b + f.size));
        if !dropping && rows != removed_rows {
            bail!("the files to add hold {rows} rows and the files they replace {removed_rows}");
        }
        // The files added, those of each lane (`crate::batch::lane`) in a
        // manifest of their own, as a commit of new rows lists them: what
        // several merges made is put in together, and a merge takes whole
        // manifests. So those no merge takes for their row groups are
        // apart from the rest too. The files taken out are listed with the
        // first.
        let mut lanes: BTreeMap<(crate::batch::Lane, bool), Vec<&DataFile>> = BTreeMap::new();
        for file in added {
            lanes.entry((crate::batch::lane(&file.path, file.min_ts_ns, file.max_ts_ns), crate::batch::is_full(&file.path))).or_default().push(file);
        }
        let mut groups: Vec<Vec<&DataFile>> = lanes.into_values().collect();
        if groups.is_empty() {
            groups.push(Vec::new());
        }
        let mut put = Vec::with_capacity(groups.len());
        let mut stores: Vec<BoxFuture<'static, ()>> = Vec::with_capacity(groups.len());
        for (n, group) in groups.iter().enumerate() {
            let out: &[(i64, DataFile)] = if n == 0 { &removed } else { &[] };
            let entries: Vec<(Option<i64>, &DataFile)> = out.iter().map(|(sequence, f)| (Some(*sequence), f)).chain(group.iter().map(|f| (None, *f))).collect();
            let manifest = encode_manifest_entries(snapshot_id, &entries, self.options.shape, self.options.partition);
            let days = group.iter().filter_map(|f| f.day).fold(None, |range: Option<(i32, i32)>, day| match range {
                Some((first, last)) => Some((first.min(day), last.max(day))),
                None => Some((day, day)),
            });
            // The first is named for the commit, as a commit's one manifest was.
            let manifest_path = match n {
                0 => manifest_name(&tag, self.writer.as_deref()),
                _ => manifest_name(&uuid::Uuid::now_v7().simple().to_string(), self.writer.as_deref()),
            };
            // What a reader of the manifest finds in it: the files added.
            let live = decode_manifest(&manifest, self.options.shape).ok().map(Arc::new);
            let entry = ManifestRef {
                path: self.store.url_for(&manifest_path),
                length: manifest.len() as i64,
                sequence_number: 0,
                min_sequence_number: 0,
                added_snapshot_id: snapshot_id,
                added_files: group.len() as i32,
                existing_files: 0,
                deleted_files: out.len() as i32,
                added_rows: group.iter().map(|f| f.rows).sum::<u64>() as i64,
                existing_rows: 0,
                deleted_rows: out.iter().map(|(_, f)| f.rows).sum::<u64>() as i64,
                days,
            };
            let (store, key) = (self.store.clone(), self.store.key(&manifest_path));
            stores.push(async move { put_retry(&store, &key, manifest).await }.boxed());
            put.push((entry, true, live));
        }
        stream::iter(stores).buffer_unordered(64).collect::<Vec<()>>().await;
        let gone: Vec<&ManifestRef> = replaced.iter().map(|(m, _)| m).collect();
        let change = Exchange {
            operation: if dropping { "delete" } else { "replace" },
            snapshot_id,
            tag,
            put,
            added: (added.len() as u64, rows, bytes),
            removed: (removed.len() as u64, removed_rows, removed_bytes),
            same_rows: !dropping,
        };
        self.exchange(&gone, change).await
    }

    /// Write what the `sources` manifests list again in manifests of at
    /// most `per` files each, oldest rows first, and put those in their
    /// place in one snapshot: the same files, listed in fewer manifests.
    /// Each entry is copied as it was written, under the snapshot and the
    /// sequence numbers its file was added with, so nothing a manifest
    /// says of a file is lost. `None` when the sources list no file.
    ///
    /// The files `gone` names are taken out of the table by the same
    /// snapshot, which lists them as deleted: what a table that keeps its
    /// rows for a time does with those past it that stand beside others in
    /// a gathered manifest, where [`Table::drop_files`] takes whole
    /// manifests. The table's aggregates end with them, as they do there.
    ///
    /// The files of each manifest written are listed once more in an
    /// object beside it, see [`FilePart`], before the snapshot is
    /// committed. A source that does not list what the table's own list says
    /// it does is damaged: it is left as it is, said and counted, and the
    /// others are gathered, `None` if there are none. A manifest never
    /// changes and no two have one name, so what this handle holds of one is
    /// what it says whatever version either was read at. Fails if the files
    /// of a source are in doubt ([`Word::Doubted`]), and if another writer
    /// has taken any of the sources out of the table meanwhile.
    pub async fn regather(&mut self, sources: &[ManifestRef], per: usize, gone: &(dyn Fn(&LiveFile) -> bool + Send + Sync)) -> Result<Option<CommitOutcome>> {
        for source in sources {
            let doubted = match is_gathered(&source.path) {
                true => gathered_files(&self.store, &GatheredRef::of(&self.store, source)?, self.options.shape, Lists::Summed).await?.is_some_and(|read| matches!(read.beside, Beside::Doubted { .. })),
                false => self.doubted.contains(&source.path),
            };
            if doubted {
                bail!("the manifest {} is not gathered: a list of its files that an earlier release wrote says otherwise, and the files in the store do not tell which is right", source.path);
            }
        }
        self.list_files().await?;
        let (snapshot_id, tag) = (new_snapshot_id(), uuid::Uuid::now_v7().simple().to_string());
        let (shape, partition) = (self.options.shape, self.options.partition);
        let mut fetches: Vec<BoxFuture<'static, Result<Bytes>>> = Vec::with_capacity(sources.len());
        for source in sources {
            let (store, path) = (self.store.clone(), source.path.clone());
            fetches.push(
                async move {
                    let relative = inside(&store, &path)?;
                    get_patiently(&store, &store.key(&relative)).await?.with_context(|| format!("manifest {path} is missing"))
                }
                .boxed(),
            );
        }
        let fetched: Vec<Bytes> = stream::iter(fetches).buffered(64).try_collect().await?;
        let mut entries: Vec<(Kept<'_>, LiveFile)> = Vec::new();
        let mut sound: Vec<&ManifestRef> = Vec::with_capacity(sources.len());
        for (source, bytes) in sources.iter().zip(&fetched) {
            let Some(says) = self.listed.get(&source.path) else { return Err(anyhow::Error::new(Taken(vec![source.path.clone()]))) };
            let (indexed, listed) = match entries_as_said(bytes, says, shape, &self.store) {
                Ok(read) => read,
                Err(err) => {
                    LISTS_PASSED_OVER.0.fetch_add(1, Relaxed);
                    eprintln!("the manifest {} is damaged, and is left out when others are gathered: {err:#}. The table's list of its files is gone by in its place. To put it right, put it back from a copy", source.path);
                    continue;
                }
            };
            sound.push(source);
            for entry in listed {
                // An entry that added its file left its numbers to the list.
                let kept = Kept {
                    snapshot: entry.snapshot.unwrap_or(source.added_snapshot_id),
                    sequence: entry.sequence.unwrap_or(source.sequence_number),
                    file_sequence: entry.file_sequence.unwrap_or(source.sequence_number),
                    data: entry.data,
                    indexed,
                    gone: gone(&entry.file),
                };
                entries.push((kept, entry.file));
            }
        }
        // Nor is anything done where what is left is gathered already.
        let idle = sound.iter().all(|source| is_gathered(&source.path)) && !entries.iter().any(|(entry, _)| entry.gone);
        if entries.is_empty() || idle {
            return Ok(None);
        }
        entries.sort_by(|(_, a), (_, b)| (a.day, a.min_ts_ns, &a.path).cmp(&(b.day, b.min_ts_ns, &b.path)));
        let (stay, leave): (Vec<_>, Vec<_>) = entries.into_iter().partition(|(entry, _)| !entry.gone);
        let removed = leave.iter().fold((0u64, 0u64, 0u64), |(files, rows, bytes), (_, f)| (files + 1, rows + f.rows, bytes + f.size));
        let mut groups: Vec<Vec<(Kept<'_>, LiveFile)>> = Vec::new();
        let mut stay = stay.into_iter().peekable();
        while stay.peek().is_some() {
            groups.push(stay.by_ref().take(per.max(1)).collect());
        }
        if groups.is_empty() {
            groups.push(Vec::new());
        }
        // The files taken out are listed with the first manifest written.
        let mut leave = Some(leave);
        let mut put = Vec::with_capacity(groups.len());
        let mut stores: Vec<BoxFuture<'static, ()>> = Vec::with_capacity(groups.len());
        for (n, group) in groups.into_iter().enumerate() {
            let out = leave.take().unwrap_or_default();
            let all: Vec<&Kept<'_>> = group.iter().chain(&out).map(|(entry, _)| entry).collect();
            let manifest = encode_gathered(snapshot_id, &all, shape, partition);
            let days = group.iter().chain(&out).filter_map(|(_, f)| f.day).fold(None, |range: Option<(i32, i32)>, day| match range {
                Some((first, last)) => Some((first.min(day), last.max(day))),
                None => Some((day, day)),
            });
            let entry = ManifestRef {
                path: String::new(),
                length: manifest.len() as i64,
                sequence_number: 0,
                min_sequence_number: all.iter().map(|entry| entry.sequence).min().unwrap_or(0),
                added_snapshot_id: snapshot_id,
                added_files: 0,
                existing_files: group.len() as i32,
                deleted_files: out.len() as i32,
                added_rows: 0,
                existing_rows: group.iter().map(|(_, f)| f.rows).sum::<u64>() as i64,
                deleted_rows: out.iter().map(|(_, f)| f.rows).sum::<u64>() as i64,
                days,
            };
            let files: Vec<LiveFile> = group.into_iter().map(|(_, file)| file).collect();
            let path = gathered_name(&tag, n);
            let part = FilePart::of(&self.store, &files).encode()?;
            let (store, manifest_key, part_key) = (self.store.clone(), self.store.key(&path), self.store.key(&part_name(&path).expect("the name of a gathered manifest")));
            stores.push(
                async move {
                    tokio::join!(put_retry(&store, &manifest_key, manifest), put_retry(&store, &part_key, part));
                }
                .boxed(),
            );
            put.push((ManifestRef { path: self.store.url_for(&path), ..entry }, false, Some(Arc::new(files))));
        }
        stream::iter(stores).buffer_unordered(16).collect::<Vec<()>>().await;
        let change = Exchange { operation: if removed.0 > 0 { "delete" } else { "replace" }, snapshot_id, tag, put, added: (0, 0, 0), removed, same_rows: removed.0 == 0 };
        self.exchange(&sound, change).await.map(Some)
    }

    /// Commit a snapshot that has the manifests of `change` where those of
    /// `gone` stood. Retries until it lands, and fails if another writer
    /// has taken any of `gone` out of the table meanwhile.
    async fn exchange(&mut self, gone: &[&ManifestRef], change: Exchange) -> Result<CommitOutcome> {
        let Exchange { operation, snapshot_id, tag, put, added: (added_files, rows, bytes), removed: (removed_files, removed_rows, removed_bytes), same_rows } = change;
        self.catch_up().await;
        let mut conflicts = 0u32;
        let mut aggregate_ns = 0u64;
        loop {
            let base = &self.state;
            // Every one that is missing, and not the first alone: the
            // change may be of several merges, each of which is to know
            // whether it lost a commit.
            let taken: Vec<String> = gone.iter().filter(|m| !base.manifests.iter().any(|b| b.path == m.path)).map(|m| m.path.clone()).collect();
            if !taken.is_empty() {
                discard_attempts(&self.store, snapshot_id, conflicts, &tag).await;
                return Err(anyhow::Error::new(Taken(taken)));
            }
            let sequence_number = base.i64_field("last-sequence-number") + 1;
            let parent = base.current_snapshot().and_then(|s| s.get("snapshot-id")?.as_i64());
            let timestamp = now_ms().max(base.i64_field("last-updated-ms") + 1);

            // What is put in stands where the first of the manifests it
            // replaces stood, so the list keeps the order of the commits.
            let leaving: HashSet<&str> = gone.iter().map(|m| m.path.as_str()).collect();
            let place = base.manifests.iter().filter(|b| !spent(b)).take_while(|b| !leaving.contains(b.path.as_str())).count();
            let mut manifests: Vec<ManifestRef> = base.manifests.iter().filter(|b| !spent(b) && !leaving.contains(b.path.as_str())).cloned().collect();
            let entries = put.iter().map(|(entry, own, _)| ManifestRef { sequence_number, min_sequence_number: if *own { sequence_number } else { entry.min_sequence_number }, ..entry.clone() });
            manifests.splice(place..place, entries);
            let list_path = format!("metadata/snap-{snapshot_id}-{conflicts}-{tag}.avro");
            let list = encode_manifest_list(snapshot_id, parent, sequence_number, &manifests);
            let list_bytes = list.len() as u64;
            // Stored at once with the aggregates below: the time between
            // reading a version and putting the next is the time another
            // writer has to take it.
            let list_key = self.store.key(&list_path);
            let list_put = put_retry(&self.store, &list_key, list);

            let mut snapshot = json!({
                "snapshot-id": snapshot_id,
                "sequence-number": sequence_number,
                "timestamp-ms": timestamp,
                "manifest-list": self.store.url_for(&list_path),
                "summary": {
                    "operation": operation,
                    "added-data-files": added_files.to_string(),
                    "deleted-data-files": removed_files.to_string(),
                    "added-records": rows.to_string(),
                    "deleted-records": removed_rows.to_string(),
                    "added-files-size": bytes.to_string(),
                    "removed-files-size": removed_bytes.to_string(),
                    "total-data-files": (base.total("total-data-files") + added_files).saturating_sub(removed_files).to_string(),
                    "total-records": (base.total("total-records") + rows).saturating_sub(removed_rows).to_string(),
                    "total-files-size": (base.total("total-files-size") + bytes).saturating_sub(removed_bytes).to_string(),
                    "total-delete-files": "0",
                    "total-position-deletes": "0",
                    "total-equality-deletes": "0",
                },
                "schema-id": 0,
            });
            if let Some(parent) = parent {
                snapshot["parent-snapshot-id"] = json!(parent);
            }

            // Where the rows are the same the table's aggregates are, but
            // for the number of files: written again under this snapshot's
            // name. Rows that are dropped end them.
            let started = std::time::Instant::now();
            let mut aggregate_bytes = 0u64;
            let aggregates = base.aggregates.clone().filter(|_| same_rows).map(|mut aggregates| {
                aggregates.files = (aggregates.files + added_files).saturating_sub(removed_files);
                aggregates
            });
            match &aggregates {
                Some(aggregates) => {
                    let path = format!("metadata/agg-{snapshot_id}-{conflicts}-{tag}.json");
                    let body = aggregates.to_json(snapshot_id, sequence_number);
                    aggregate_bytes = body.len() as u64;
                    let key = self.store.key(&path);
                    let stored = async {
                        put_retry(&self.store, &key, body).await;
                        started.elapsed().as_nanos() as u64
                    };
                    let ((), spent) = tokio::join!(list_put, stored);
                    aggregate_ns += spent;
                    snapshot["summary"][SUMMARY_KEY] = json!(self.store.url_for(&path));
                }
                None => {
                    aggregate_ns += started.elapsed().as_nanos() as u64;
                    list_put.await;
                }
            }

            let mut doc = base.doc.clone();
            doc["last-sequence-number"] = json!(sequence_number);
            doc["last-updated-ms"] = json!(timestamp);
            doc["current-snapshot-id"] = json!(snapshot_id);
            doc["refs"] = json!({"main": {"snapshot-id": snapshot_id, "type": "branch"}});
            push_bounded(&mut doc["snapshots"], snapshot, KEEP_SNAPSHOTS);
            push_bounded(&mut doc["snapshot-log"], json!({"timestamp-ms": timestamp, "snapshot-id": snapshot_id}), KEEP_SNAPSHOTS);
            push_bounded(
                &mut doc["metadata-log"],
                json!({
                    "timestamp-ms": base.i64_field("last-updated-ms"),
                    "metadata-file": base.metadata_url(&self.store),
                }),
                KEEP_METADATA_LOG,
            );
            if let Some(keep_ms) = self.keep_ms {
                drop_superseded(&mut doc, timestamp - keep_ms);
            }

            let version = base.version + 1;
            let body = doc.to_string().into_bytes();
            let metadata_bytes = body.len() as u64;
            let begun = Known::now();
            let mut unanswered = Unanswered::default();
            let (landed, latest) = match self.put_and_see(version, body, &mut unanswered, CommitOf::Other).await {
                Ok(seen) => seen,
                Err(err) => return Err(self.given_up(err, &unanswered, snapshot_id, conflicts, &tag).await),
            };
            let outcome = CommitOutcome { version, snapshot_id, conflicts, aggregate_ns, aggregate_bytes, statistics_ns: 0, statistics_bytes: 0, metadata_bytes, list_bytes, file_list_ns: 0, file_list_bytes: 0 };
            let Some(latest) = latest else {
                self.state = TableState { version, doc, manifests, aggregates, location: landed.location };
                self.known.set(begun);
                for (entry, _, live) in &put {
                    let Some(live) = live else { continue };
                    self.listed.insert(entry.path.clone(), live.clone());
                    if is_gathered(&entry.path) {
                        // The list beside it is in the store, written before the snapshot.
                        gathered_cache().lock().expect("gathered files").insert(entry.path.clone(), Gathered { files: live.clone(), beside: Beside::Summed });
                    }
                }
                let (file_list_ns, file_list_bytes) = self.publish().await;
                discard_attempts(&self.store, snapshot_id, conflicts, &tag).await;
                return Ok(CommitOutcome { file_list_ns, file_list_bytes, ..outcome });
            };

            // Taken by another, or by this put, whose answer was lost.
            // A put believed made has no other witness here than its
            // snapshot, which may have left: it is taken for made.
            let became = match landed.behind {
                true => Became::Made,
                false => latest.became(&unanswered, snapshot_id, parent, put.iter().map(|(entry, ..)| entry.path.as_str()), gone.iter().map(|m| m.path.as_str())),
            };
            let became = match became {
                Became::NotKnown => self.asked_of_the_logs(&latest, version, &unanswered).await,
                known => known,
            };
            self.state = latest;
            if became == Became::Made {
                // Our own put landed: its response was lost, or it was
                // built on before the look after it.
                let (file_list_ns, file_list_bytes) = self.publish().await;
                discard_attempts(&self.store, snapshot_id, conflicts, &tag).await;
                return Ok(CommitOutcome { version: self.state.version, file_list_ns, file_list_bytes, ..outcome });
            }
            if became == Became::NotKnown {
                // The attempts before this one were not made, and what they
                // stored for themselves goes. What this one stored stays.
                discard_attempts(&self.store, snapshot_id, conflicts, &tag).await;
                self.looks = LOOKS_AFTER_ANOTHER;
                let what = format_args!("None of the {} commits whose files it was to take out or list anew is in the table by itself any more, by this commit or by another writer's: it is not made again, and nothing it stored is taken away", gone.len());
                return Err(anyhow::Error::new(NotKnown::new(&self.store, version, self.state.version, 0, what)));
            }
            // Nothing names what this attempt stored for itself. It is
            // deleted once the commit has landed, so that the next attempt
            // is not kept from the version it aims for.
            conflicts += 1;
            self.looks = LOOKS_AFTER_ANOTHER;
        }
    }

    /// The aggregates of the current snapshot, when it has any.
    pub fn aggregates(&self) -> Option<&TableAggregates> {
        self.state.aggregates.as_ref()
    }

    /// A commit that bears the record of a log is made: that is what this
    /// handle has left there.
    fn leaves(&mut self, record: Option<(&str, &str)>) {
        if let (Some(own), Some((log, record))) = (&mut self.own, record) {
            if own.log == log {
                own.left = Some(record.to_string());
            }
        }
    }

    /// Add `files` to the table in one snapshot. Retries until it lands.
    ///
    /// `delta` is the aggregates of exactly these files. When it is given and
    /// the table's aggregates cover every earlier file, the new snapshot names
    /// an object holding the aggregates of the whole table as of that
    /// snapshot. A commit without a delta ends that for the table: its rows
    /// would be missing from every later total.
    pub async fn append(&mut self, files: &[DataFile], delta: Option<&TableAggregates>) -> Result<CommitOutcome> {
        self.append_logged(files, delta, None).await
    }

    /// [`Table::append`], with what the commit says of its writer's
    /// write-ahead log: `log` is the log's name and a record of the segments
    /// whose rows these files hold ([`crate::wal::record`]). It is set as a
    /// property of the table in the version that adds the files, in the
    /// place of what the log's last commit said, so the two are in the table
    /// together or not at all.
    ///
    /// Without one, the commit fails where the answer to it was lost and the
    /// table no longer says whether it was made ([`NotKnown`]): its rows are
    /// not put in again, and may be out of the table.
    ///
    /// With a log, the commit fails where its version was put, is believed
    /// made and is not the table's newest, and the newest does not bear
    /// `record`: it is not made again and nothing is taken away. The log
    /// holds the rows, and whoever reads it again commits them. So it does
    /// where the version it is to be made on bears a record of the log that
    /// is not this handle's ([`Table::commits_log`]).
    pub async fn append_logged(&mut self, files: &[DataFile], delta: Option<&TableAggregates>, log: Option<(&str, &str)>) -> Result<CommitOutcome> {
        let snapshot_id = new_snapshot_id();
        let tag = uuid::Uuid::now_v7().simple().to_string();
        let (rows, bytes) = files.iter().fold((0u64, 0u64), |(r, b), f| (r + f.rows, b + f.size));

        // The manifest names only our files and our snapshot id, so it is
        // written once and shared by every attempt.
        // The files of each lane (`crate::batch::lane`) are listed in a
        // manifest of their own: a merge takes whole manifests, and late
        // files are merged with one another only, those of one day with
        // those of that day where late rows are folded into their days.
        let mut lanes: BTreeMap<crate::batch::Lane, Vec<(Option<i64>, &DataFile)>> = BTreeMap::new();
        for file in files {
            lanes.entry(crate::batch::lane(&file.path, file.min_ts_ns, file.max_ts_ns)).or_default().push((None, file));
        }
        let mut groups: Vec<Vec<(Option<i64>, &DataFile)>> = lanes.into_values().collect();
        if let Some(every) = self.apart {
            groups = groups.into_iter().flat_map(|group| group.chunks(every).map(<[_]>::to_vec).collect::<Vec<_>>()).collect();
        }
        if groups.is_empty() {
            groups.push(Vec::new());
        }
        let mut written: Vec<(ManifestRef, Option<Arc<Vec<LiveFile>>>)> = Vec::with_capacity(groups.len());
        // Stored together: a commit has one manifest, and more when rows
        // came late. Futures that own what they use, as in `list_files`.
        let mut puts: Vec<BoxFuture<'static, ()>> = Vec::with_capacity(groups.len());
        for (n, group) in groups.iter().enumerate() {
            let manifest = encode_manifest_entries(snapshot_id, group, self.options.shape, self.options.partition);
            let days = group.iter().filter_map(|(_, f)| f.day).fold(None, |range: Option<(i32, i32)>, day| match range {
                Some((first, last)) => Some((first.min(day), last.max(day))),
                None => Some((day, day)),
            });
            // The first is named for the commit, as a commit's one manifest was.
            let manifest_path = match n {
                0 => manifest_name(&tag, self.writer.as_deref()),
                _ => manifest_name(&uuid::Uuid::now_v7().simple().to_string(), self.writer.as_deref()),
            };
            // What a reader of the manifest finds in it.
            let live = decode_manifest(&manifest, self.options.shape).ok().map(Arc::new);
            let listed = ManifestRef {
                path: self.store.url_for(&manifest_path),
                length: manifest.len() as i64,
                // The commit's, which each attempt fills in.
                sequence_number: 0,
                min_sequence_number: 0,
                added_snapshot_id: snapshot_id,
                added_files: group.len() as i32,
                existing_files: 0,
                deleted_files: 0,
                added_rows: group.iter().map(|(_, f)| f.rows).sum::<u64>() as i64,
                existing_rows: 0,
                deleted_rows: 0,
                days,
            };
            let (store, key) = (self.store.clone(), self.store.key(&manifest_path));
            puts.push(async move { put_retry(&store, &key, manifest).await }.boxed());
            written.push((listed, live));
        }
        stream::iter(puts).buffer_unordered(64).collect::<Vec<()>>().await;

        // siglake 0.5 finds an index only through the table's statistics list,
        // which holds one Puffin file per snapshot: the index of every file
        // of this commit goes into one object. It names our snapshot id and
        // our files only, so it too is written once. The sequence number in
        // its footer is the first attempt's; nothing reads it from there.
        let statistics = if files.iter().any(|f| f.index_blob.is_some()) {
            let started = std::time::Instant::now();
            let entries = files.iter().filter_map(|f| f.index_blob.as_ref().map(|(bytes, rows)| (f.path.as_str(), &bytes[..], *rows)));
            let puffin = crate::index::statistics_puffin(snapshot_id, self.state.i64_field("last-sequence-number") + 1, entries)?;
            let path = format!("metadata/siglake-index-{}.puffin", uuid::Uuid::now_v7());
            let (size, footer_bytes, blobs) = (puffin.file.len(), puffin.footer_bytes, puffin.blobs);
            put_large_retry(&self.store, &self.store.key(&path), Bytes::from(puffin.file)).await;
            Some((path, size, footer_bytes, blobs, started.elapsed().as_nanos() as u64))
        } else {
            None
        };

        self.catch_up().await;
        let mut conflicts = 0u32;
        let mut aggregate_ns = 0u64;
        loop {
            // Of every version that it is to be made on, whichever commit of
            // this handle has met it first.
            if let Some(not_ours) = log.and_then(|(log, _)| self.not_ours(log, rows)) {
                discard_attempts(&self.store, snapshot_id, conflicts, &tag).await;
                return Err(anyhow::Error::new(not_ours));
            }
            let base = &self.state;
            let sequence_number = base.i64_field("last-sequence-number") + 1;
            let parent = base.current_snapshot().and_then(|s| s.get("snapshot-id")?.as_i64());
            let timestamp = now_ms().max(base.i64_field("last-updated-ms") + 1);

            let mut manifests: Vec<ManifestRef> = base.manifests.iter().filter(|m| !spent(m)).cloned().collect();
            manifests.extend(written.iter().map(|(listed, _)| ManifestRef { sequence_number, min_sequence_number: sequence_number, ..listed.clone() }));
            let list_path = format!("metadata/snap-{snapshot_id}-{conflicts}-{tag}.avro");
            let list = encode_manifest_list(snapshot_id, parent, sequence_number, &manifests);
            let list_bytes = list.len() as u64;
            // Stored at once with the aggregates below: the time between
            // reading a version and putting the next is the time another
            // writer has to take it.
            let list_key = self.store.key(&list_path);
            let list_put = put_retry(&self.store, &list_key, list);

            let mut snapshot = json!({
                "snapshot-id": snapshot_id,
                "sequence-number": sequence_number,
                "timestamp-ms": timestamp,
                "manifest-list": self.store.url_for(&list_path),
                "summary": {
                    "operation": "append",
                    "added-data-files": files.len().to_string(),
                    "added-records": rows.to_string(),
                    "added-files-size": bytes.to_string(),
                    "total-data-files": (base.total("total-data-files") + files.len() as u64).to_string(),
                    "total-records": (base.total("total-records") + rows).to_string(),
                    "total-files-size": (base.total("total-files-size") + bytes).to_string(),
                    "total-delete-files": "0",
                    "total-position-deletes": "0",
                    "total-equality-deletes": "0",
                },
                "schema-id": 0,
            });
            if let Some(parent) = parent {
                snapshot["parent-snapshot-id"] = json!(parent);
            }

            // The whole table's aggregates as of this snapshot: the winner's
            // plus ours. Written under a new name on every attempt, so the
            // object a snapshot names never changes.
            let started = std::time::Instant::now();
            let aggregates = match (delta, parent, &base.aggregates) {
                (Some(delta), None, _) => Some(delta.clone()),
                (Some(delta), Some(_), Some(table)) => {
                    let mut merged = table.clone();
                    merged.merge(delta);
                    Some(merged)
                }
                _ => None,
            };
            let mut aggregate_bytes = 0u64;
            match &aggregates {
                Some(aggregates) => {
                    let path = format!("metadata/agg-{snapshot_id}-{conflicts}-{tag}.json");
                    let body = aggregates.to_json(snapshot_id, sequence_number);
                    aggregate_bytes = body.len() as u64;
                    let key = self.store.key(&path);
                    let stored = async {
                        put_retry(&self.store, &key, body).await;
                        started.elapsed().as_nanos() as u64
                    };
                    let ((), spent) = tokio::join!(list_put, stored);
                    aggregate_ns += spent;
                    snapshot["summary"][SUMMARY_KEY] = json!(self.store.url_for(&path));
                }
                None => {
                    aggregate_ns += started.elapsed().as_nanos() as u64;
                    list_put.await;
                }
            }

            let mut doc = base.doc.clone();
            if let Some((log, record)) = log {
                if !doc["properties"].is_object() {
                    doc["properties"] = json!({});
                }
                let properties = doc["properties"].as_object_mut().expect("an object");
                // A log that has said nothing for this long went with its
                // server. By this writer's clock and not by the commit's
                // time, which is the table's last and one more where the
                // clock says less: a table whose time once ran ahead would
                // take every other log's record out at each commit.
                let oldest = now_ms() - LOG_RECORD_KEEP_MS;
                properties.retain(|name, value| {
                    let at = value.as_str().and_then(|record| record.split_once('|')?.0.parse::<i64>().ok());
                    !name.starts_with(LOG_PROPERTY) || at.map_or(true, |at| at >= oldest)
                });
                properties.insert(format!("{LOG_PROPERTY}{log}"), json!(record));
            }
            if let Some((path, size, footer_bytes, blobs, _)) = &statistics {
                let mut blobs = blobs.clone();
                for blob in &mut blobs {
                    blob["sequence-number"] = json!(sequence_number);
                }
                if !doc["statistics"].is_array() {
                    doc["statistics"] = json!([]);
                }
                doc["statistics"].as_array_mut().expect("just made an array").push(json!({
                    "snapshot-id": snapshot_id,
                    "statistics-path": self.store.url_for(path),
                    "file-size-in-bytes": size,
                    "file-footer-size-in-bytes": footer_bytes,
                    "blob-metadata": blobs,
                }));
            }
            doc["last-sequence-number"] = json!(sequence_number);
            doc["last-updated-ms"] = json!(timestamp);
            doc["current-snapshot-id"] = json!(snapshot_id);
            doc["refs"] = json!({"main": {"snapshot-id": snapshot_id, "type": "branch"}});
            push_bounded(&mut doc["snapshots"], snapshot, KEEP_SNAPSHOTS);
            push_bounded(&mut doc["snapshot-log"], json!({"timestamp-ms": timestamp, "snapshot-id": snapshot_id}), KEEP_SNAPSHOTS);
            push_bounded(
                &mut doc["metadata-log"],
                json!({
                    "timestamp-ms": base.i64_field("last-updated-ms"),
                    "metadata-file": base.metadata_url(&self.store),
                }),
                KEEP_METADATA_LOG,
            );
            if let Some(keep_ms) = self.keep_ms {
                drop_superseded(&mut doc, timestamp - keep_ms);
            }

            let version = base.version + 1;
            let body = doc.to_string().into_bytes();
            let metadata_bytes = body.len() as u64;
            let (statistics_ns, statistics_bytes) = statistics.as_ref().map_or((0, 0), |s| (s.4, s.1 as u64));
            let begun = Known::now();
            let mut unanswered = Unanswered::default();
            let of = if log.is_some() { CommitOf::LoggedRows } else { CommitOf::Rows };
            let (landed, latest) = match self.put_and_see(version, body, &mut unanswered, of).await {
                Ok(seen) => seen,
                Err(err) => return Err(self.given_up(err, &unanswered, snapshot_id, conflicts, &tag).await),
            };
            let Some(latest) = latest else {
                self.state = TableState { version, doc, manifests, aggregates, location: landed.location };
                self.leaves(log);
                self.known.set(begun);
                for (listed, live) in &written {
                    if let Some(live) = live {
                        self.listed.insert(listed.path.clone(), live.clone());
                    }
                }
                let (file_list_ns, file_list_bytes) = self.publish().await;
                discard_attempts(&self.store, snapshot_id, conflicts, &tag).await;
                return Ok(CommitOutcome { version, snapshot_id, conflicts, aggregate_ns, aggregate_bytes, statistics_ns, statistics_bytes, metadata_bytes, list_bytes, file_list_ns, file_list_bytes });
            };

            // Taken by another, or by this put, whose answer was lost.
            // In the table by its snapshot or, for a commit that bears a
            // log's record, by that: every version made after it bears the
            // record, whoever made it and though the snapshot has left,
            // until the log's next commit puts its own in its place or a
            // writer's clock says it is thirty days old. A clock may say so
            // of a record just made: that it is not there says no only
            // where nothing else says anything. A put believed made that
            // bears none is taken for made.
            let recorded = log.map(|(log, record)| latest.doc["properties"][format!("{LOG_PROPERTY}{log}").as_str()].as_str() == Some(record));
            let became = match recorded {
                Some(true) => Became::Made,
                None if landed.behind => Became::Made,
                _ => latest.became(&unanswered, snapshot_id, parent, written.iter().map(|(listed, _)| listed.path.as_str()), std::iter::empty()),
            };
            let became = match became {
                Became::NotKnown => match self.asked_of_the_logs(&latest, version, &unanswered).await {
                    Became::NotKnown if log.is_some() => Became::NotMade,
                    said => said,
                },
                known => known,
            };
            self.state = latest;
            if became == Became::Made {
                // Our own put landed: its response was lost, or it was
                // built on before the look after it.
                let (file_list_ns, file_list_bytes) = self.publish().await;
                discard_attempts(&self.store, snapshot_id, conflicts, &tag).await;
                self.leaves(log);
                return Ok(CommitOutcome { version: self.state.version, snapshot_id, conflicts, aggregate_ns, aggregate_bytes, statistics_ns, statistics_bytes, metadata_bytes, list_bytes, file_list_ns, file_list_bytes });
            }
            if let (true, Some((log, _))) = (landed.behind, log) {
                // Believed made, and the newest version does not bear the
                // commit's record: it is not in the table, as far as can be
                // told. It is not made again from here. Its files lay under
                // a version at a freed name, and an upkeep that takes that
                // for an old version of the line deletes them with it.
                // Nothing is taken away either. The log holds the rows, and
                // whoever reads it again commits what the newest version's
                // record does not name, in files of its own.
                bail!(
                    "version {version} of the table at {} was put for this commit and is not the table's newest, and the newest, version {}, does not name the commit's segments under {LOG_PROPERTY}{log}: the commit is not made again of the same files; its rows are in the log, which a server reads again when it starts",
                    self.store.url,
                    self.state.version
                );
            }
            if became == Became::NotKnown {
                // The attempts before this one were not made, and what they
                // stored for themselves goes. What this one stored stays.
                discard_attempts(&self.store, snapshot_id, conflicts, &tag).await;
                self.looks = LOOKS_AFTER_ANOTHER;
                let (from, to) = files.iter().fold((i64::MAX, i64::MIN), |(from, to), file| (from.min(file.min_ts_ns), to.max(file.max_ts_ns)));
                let listed: Vec<&str> = written.iter().map(|(listed, _)| listed.path.as_str()).collect();
                let what = format_args!("Its {rows} rows, of {} to {}, in {} files, all listed by {}, are not put in again, as they could then be in the table twice, and nothing it stored is taken away", said_at(from), said_at(to), files.len(), listed.join(" and "));
                return Err(anyhow::Error::new(NotKnown::new(&self.store, version, self.state.version, rows, what)));
            }
            // Nothing names what this attempt stored for itself. It is
            // deleted once the commit has landed, so that the next attempt
            // is not kept from the version it aims for.
            conflicts += 1;
            self.looks = LOOKS_AFTER_ANOTHER;
        }
    }
}

/// A row's time as a message says it: to the second, by UTC.
fn said_at(ns: i64) -> String {
    let (day, of_day) = (ns.div_euclid(86_400_000_000_000), ns.rem_euclid(86_400_000_000_000) / 1_000_000_000);
    format!("{}T{:02}:{:02}:{:02}Z", crate::batch::date_of_day(day as i32), of_day / 3600, of_day / 60 % 60, of_day % 60)
}

/// The data files `manifest` lists.
async fn manifest_files(store: &Store, manifest: &ManifestRef, shape: Shape) -> Result<Vec<LiveFile>> {
    manifest_read(store, manifest, shape).await?
}

/// The same, with what is wrong with the manifest apart from a store that
/// does not answer.
async fn manifest_read(store: &Store, manifest: &ManifestRef, shape: Shape) -> Result<Result<Vec<LiveFile>>> {
    let path = &manifest.path;
    let relative = path.strip_prefix(store.url.trim_end_matches('/')).map(|r| r.trim_start_matches('/')).with_context(|| format!("{path} is outside the table location"))?;
    let Some(bytes) = get(store, &store.key(relative)).await? else { return Ok(Err(anyhow!("manifest {path} is missing"))) };
    Ok(manifest.whole(&bytes).and_then(|()| decode_manifest(&bytes, shape)).and_then(|files| manifest.counts(&files).map(|()| files)))
}

/// A commit, or a reload after one, that failed and is tried again until
/// it is made: said the first time and then once a minute, by the clock and
/// not by the tries, each of which may wait ten seconds for an answer. A
/// catalog that is away for an hour fails seven thousand times, for each
/// table.
#[derive(Debug, Default)]
struct TriedAgain {
    /// When it first failed, and when that was last said.
    failed: Option<(Instant, Instant)>,
}

impl TriedAgain {
    const EVERY: Duration = Duration::from_millis(500);
    const SAID_EVERY: Duration = Duration::from_secs(60);

    fn say(&mut self, what: std::fmt::Arguments<'_>, err: &anyhow::Error) {
        match self.due(Instant::now()) {
            Some(Duration::ZERO) => eprintln!("{what} failed, and is tried again each half second: {err:#}"),
            Some(since) => eprintln!("{what} has failed for {} s, and is still tried: {err:#}", since.as_secs()),
            None => {}
        }
    }

    /// Of a try that failed at `now`: for how long they have, where that is
    /// to be said again.
    fn due(&mut self, now: Instant) -> Option<Duration> {
        match &mut self.failed {
            None => {
                self.failed = Some((now, now));
                Some(Duration::ZERO)
            }
            Some((first, said)) if now.duration_since(*said) >= Self::SAID_EVERY => {
                *said = now;
                Some(now.duration_since(*first))
            }
            Some(_) => None,
        }
    }
}

fn push_bounded(list: &mut Value, item: Value, keep: usize) {
    if !list.is_array() {
        *list = json!([]);
    }
    let items = list.as_array_mut().expect("just made an array");
    items.push(item);
    if items.len() > keep {
        let excess = items.len() - keep;
        items.drain(..excess);
    }
}

/// Take out of a metadata document every snapshot that another took the
/// place of before `cutoff_ms`, and every line of the metadata log whose
/// file another took the place of before then. The current snapshot stays
/// whatever its age. Returns the number of snapshots taken out.
fn drop_superseded(doc: &mut Value, cutoff_ms: i64) -> usize {
    let current = doc.get("current-snapshot-id").and_then(Value::as_i64).unwrap_or(-1);
    let updated = doc.get("last-updated-ms").and_then(Value::as_i64).unwrap_or(i64::MAX);
    // Both lists are in the order they were written: an entry was
    // superseded when the one after it was made, and the last at `last`.
    let superseded = |items: &[Value], last: i64| -> Vec<bool> {
        (0..items.len())
            .map(|i| items.get(i + 1).map_or(last, |next| next.get("timestamp-ms").and_then(Value::as_i64).unwrap_or(i64::MAX)) < cutoff_ms)
            .collect()
    };
    let mut gone: HashSet<i64> = HashSet::new();
    if let Some(snapshots) = doc.get("snapshots").and_then(Value::as_array) {
        for (snapshot, old) in snapshots.iter().zip(superseded(snapshots, i64::MAX)) {
            let id = snapshot.get("snapshot-id").and_then(Value::as_i64).unwrap_or(-1);
            if old && id != current {
                gone.insert(id);
            }
        }
    }
    if !gone.is_empty() {
        for key in ["snapshots", "snapshot-log"] {
            if let Some(items) = doc.get_mut(key).and_then(Value::as_array_mut) {
                items.retain(|item| !item.get("snapshot-id").and_then(Value::as_i64).is_some_and(|id| gone.contains(&id)));
            }
        }
    }
    if let Some(log) = doc.get_mut("metadata-log").and_then(Value::as_array_mut) {
        let mut old = superseded(log, updated).into_iter();
        log.retain(|_| !old.next().unwrap_or(false));
    }
    gone.len()
}

/// The metadata versions of the table that are in the store, oldest first.
pub async fn versions(store: &Store) -> Result<Vec<u64>> {
    if let Some(pointer) = &store.pointer {
        return lineage(store, pointer).await;
    }
    Ok(Listed::of(store).await?.versions)
}

/// What a listing of the metadata of a table kept by its own directory
/// says of its versions.
#[derive(Default)]
struct Listed {
    /// Those whose metadata is there, oldest first.
    versions: Vec<u64>,
    /// Those whose list of files is there.
    lists: Vec<u64>,
    /// Whether anything is there but the two names that every commit
    /// writes again, which can outlast a table that was deleted.
    more: bool,
    /// Whether metadata is there under a name a catalog's table has.
    cataloged: bool,
}

impl Listed {
    async fn of(store: &Store) -> Result<Listed> {
        let (hint, current) = (hint_key(store), current_list_key(store));
        let (mut all, mut listed) = (Listed::default(), store.store.list(Some(&store.key("metadata"))));
        while let Some(object) = listed.try_next().await.context("list table metadata")? {
            let Some(name) = object.location.filename() else { continue };
            let of = |suffix: &str| name.strip_prefix('v')?.strip_suffix(suffix)?.parse::<u64>().ok();
            all.versions.extend(of(".metadata.json"));
            all.lists.extend(of(".files.json.zst"));
            all.more |= object.location != hint && object.location != current;
            all.cataloged |= !name.starts_with('v') && crate::catalog::version_of(name).is_some();
        }
        all.versions.sort_unstable();
        Ok(all)
    }

    /// The version this table was at, where that is a later one than any
    /// here: by its hint, or by the list of that version's files. A
    /// catalog's table has such lists too, and its versions elsewhere.
    fn lost(&self, hinted: Option<u64>) -> Option<u64> {
        let list = self.lists.iter().max().copied().filter(|_| !self.cataloged);
        hinted.max(list).filter(|was| self.more && Some(was) > self.versions.last())
    }
}

/// The same for whoever goes on from the newest, to commit or to delete:
/// refused where a table kept by its own directory was at a later version
/// than any in the store. Its hint says so, or the list of that version's
/// files. Both are written when the version's metadata is in the store, and
/// upkeep never takes the newest version away, so the metadata of that
/// version was there and is lost. Gone on from the version before, or begun
/// anew where a table at rest had but that one, the rows committed since
/// would be out of the table without a word, and their files deleted as
/// files no version names.
///
/// The hint is read before the listing: what it named then may have been
/// retired since, and then a later version is there. A listing is pages
/// read one after another, so one that shows none is made a second time.
pub async fn versions_to_the_newest(store: &Store) -> Result<Vec<u64>> {
    if store.pointer.is_some() {
        return versions(store).await;
    }
    for last in [false, true] {
        let hinted = read_hint(store).await?;
        let listed = Listed::of(store).await?;
        let Some(lost) = listed.lost(hinted) else { return Ok(listed.versions) };
        if last {
            let (there, act) = match listed.versions.last() {
                Some(newest) => {
                    // The command takes a table for one of logs that is not divided, unless it is told.
                    let (shape, partition) = kind_at(store, *newest).await.unwrap_or((Shape::Otel, Partition::None));
                    let shape = if shape == Shape::Otel { String::new() } else { format!(" --shape {shape}") };
                    let partition = if partition == Partition::None { String::new() } else { format!(" --partition {partition}") };
                    (format!("the newest there is version {newest}"), format!("have the table go on from version {newest}, without what was committed since, by `siglake file-list --go-on-from {newest}{shape}{partition}`"))
                }
                None => ("no version is there".to_string(), "take away what is left of the table, for another to be made in its place".to_string()),
            };
            bail!("metadata/v{lost}.metadata.json of the table at {} is not in the store, and the table was at version {lost}: {there}. Nothing is committed to the table, and nothing of it is deleted. Put the file back; or {act}", store.url);
        }
    }
    unreachable!("the second listing is the last")
}

/// How many of `versions`, the names in the store of a table kept by its own
/// directory, oldest first, lie under a gap in them. The table's line is the
/// run that ends in the newest; a version under a gap was put at a name that
/// upkeep had freed ([`put_after`]) and never taken away again.
pub fn versions_apart(versions: &[u64]) -> usize {
    versions.windows(2).rposition(|pair| pair[1] != pair[0] + 1).map_or(0, |at| at + 1)
}

/// When the version that the one of `doc` was made from was written: what
/// the last line of its metadata log says. Every commit writes that line,
/// and none takes it out.
fn made_from_ms(doc: &Value) -> Option<i64> {
    doc.get("metadata-log").and_then(Value::as_array).and_then(|log| log.last()?.get("timestamp-ms")?.as_i64())
}

/// What an object the table names is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefKind {
    Data,
    Index,
    /// A manifest, a manifest list, an aggregates object, or the gathered
    /// index files of a commit.
    Metadata,
    /// The list of a gathered manifest's files beside it, which the table is
    /// whole without.
    List,
}

/// One metadata version of the table and what its current snapshot needs in
/// the store, for the upkeep that takes old versions away.
#[derive(Debug, Clone)]
pub struct VersionRefs {
    pub version: u64,
    /// When the version was written.
    pub written_ms: i64,
    /// When the version this one was made from was written, as the last
    /// line of its metadata log says. `None` where the log has no line, as
    /// in a table's first version.
    pub made_from_ms: Option<i64>,
    /// Its current snapshot: -1 when it has none.
    pub snapshot_id: i64,
    /// The snapshots its metadata names, in the order they were made, each
    /// with the time it was made.
    pub snapshots: Vec<(i64, i64)>,
    /// Every object under the table's location that the current snapshot
    /// needs, by its path relative to the location: what it is, and the
    /// size the table records for it, zero where it records none. The
    /// version's own metadata and file list are not among them.
    pub objects: HashMap<String, (RefKind, u64)>,
    /// Some of what the version names is not in the store, so `objects`
    /// is short of it.
    pub partial: bool,
    /// The manifest list of its current snapshot, which is among `objects`.
    pub manifest_list: Option<String>,
    /// That snapshot put files in the place of others, or took some out: a
    /// commit that is not made a second time once it is made, since what it
    /// was to take out is gone by then.
    pub exchanged: bool,
    /// The rows that snapshot says it added.
    pub added_rows: u64,
    /// The gathered manifests the snapshot has. Each is among `objects`,
    /// and so is the list of its files beside it; the files themselves are
    /// not, see [`gathered_refs`]. A gathered manifest never changes, so two
    /// versions that both have one both name every file of it.
    pub gathered: Vec<GatheredRef>,
    /// What it names that no sound version does, as it is to be said: an
    /// object outside the table's location, which no reader would read, or
    /// a data file or an index twice.
    pub wrong: Option<String>,
    /// Its list of files has no sum, and its manifests were read.
    pub unsummed: bool,
}

impl VersionRefs {
    pub fn gathers(&self, path: &str) -> bool {
        self.gathered.iter().any(|manifest| manifest.path == path)
    }

    /// One data file and its index, by their locations.
    fn name(&mut self, store: &Store, file: &str, size: u64, index: Option<(&str, u64)>) {
        for (url, kind, size) in [Some((file, RefKind::Data, size)), index.map(|(index, size)| (index, RefKind::Index, size))].into_iter().flatten() {
            let Some(path) = self.within(store, url) else { continue };
            if self.objects.insert(path.clone(), (kind, size)).is_some() {
                self.wrong.get_or_insert(format!("{path} twice"));
            }
        }
    }

    /// A location under the table's own, relative to it. One outside is
    /// kept as what is wrong with the version.
    fn within(&mut self, store: &Store, url: &str) -> Option<String> {
        let path = shorten(store, url);
        if path.contains("://") {
            self.wrong.get_or_insert(format!("{path}, which is outside the table"));
            return None;
        }
        Some(path)
    }

    fn name_gathered(&mut self, manifest: GatheredRef) {
        if let Some(part) = part_name(&manifest.path) {
            self.objects.insert(part, (RefKind::List, 0));
        }
        self.gathered.push(manifest);
    }
}

/// The files of the manifests that a look over versions has read, by their
/// paths. Versions that follow one another have nearly all their manifests
/// in common, so where a table's lists of files are not gone by each
/// manifest is still read once.
#[derive(Clone, Default)]
pub struct ManifestsRead(HashMap<String, Arc<Vec<LiveFile>>>);

/// The data files a gathered manifest lists and their indexes, as
/// [`VersionRefs::objects`] has the other files of a version. `None` when
/// the manifest is not in the store.
pub async fn gathered_refs(store: &Store, shape: Shape, manifest: &GatheredRef) -> Result<Option<Vec<(String, RefKind, u64)>>> {
    let Some(Gathered { files, beside }) = gathered_files(store, manifest, shape, Lists::Summed).await? else { return Ok(None) };
    if beside == (Beside::Doubted { alike: false }) {
        bail!("the manifest {} and the list of its files beside it do not name the same, and the files in the store do not tell which is right: the table is damaged, and nothing of it is deleted", manifest.path);
    }
    let mut named = Vec::with_capacity(files.len() * 2);
    for file in files.iter() {
        named.push((inside(store, &file.path)?, RefKind::Data, file.size));
        if let Some(index) = &file.index {
            named.push((inside(store, &index.path)?, RefKind::Index, index.size));
        }
    }
    Ok(Some(named))
}

/// Read version `version` of the table: `None` when the store has no such
/// version. With `objects` false only the metadata is read, and `objects`
/// is left empty.
pub async fn version_refs(store: &Store, shape: Shape, version: u64, objects: bool) -> Result<Option<VersionRefs>> {
    version_refs_after(store, shape, version, objects, &mut ManifestsRead::default()).await
}

/// The same for one of several versions that follow one another, with the
/// manifests read of the one before in `read`.
pub async fn version_refs_after(store: &Store, shape: Shape, version: u64, objects: bool, read: &mut ManifestsRead) -> Result<Option<VersionRefs>> {
    let key = match &store.pointer {
        // Under a catalog a version's file is known once [`versions`] has
        // walked back to it.
        Some(pointer) => match pointer.file(version) {
            Some(relative) => store.key(&relative),
            None => return Ok(None),
        },
        None => Table::metadata_key(store, version),
    };
    let Some(bytes) = get(store, &key).await? else { return Ok(None) };
    let doc: Value = serde_json::from_slice(&bytes).with_context(|| format!("parse metadata version {version}"))?;
    let state = TableState { version, doc, manifests: Vec::new(), aggregates: None, location: None };
    let snapshots = state
        .doc
        .get("snapshots")
        .and_then(Value::as_array)
        .map(|all| all.iter().map(|s| (s["snapshot-id"].as_i64().unwrap_or(-1), s["timestamp-ms"].as_i64().unwrap_or(0))).collect())
        .unwrap_or_default();
    let mut refs = VersionRefs { version, written_ms: state.i64_field("last-updated-ms"), made_from_ms: made_from_ms(&state.doc), snapshot_id: -1, snapshots, objects: HashMap::new(), partial: false, manifest_list: None, exchanged: false, added_rows: 0, gathered: Vec::new(), wrong: None, unsummed: false };
    let Some(snapshot) = state.its_snapshot(&store.url)? else { return Ok(Some(refs)) };
    refs.snapshot_id = snapshot.get("snapshot-id").and_then(Value::as_i64).unwrap_or(-1);
    if !objects {
        return Ok(Some(refs));
    }
    let list = snapshot.get("manifest-list").and_then(Value::as_str).context("snapshot without a manifest list")?;
    let list_path = inside(store, list)?;
    refs.objects.insert(list_path.clone(), (RefKind::Metadata, 0));
    refs.manifest_list = Some(list_path.clone());
    refs.exchanged = matches!(snapshot["summary"]["operation"].as_str(), Some("replace" | "delete"));
    refs.added_rows = snapshot["summary"]["added-records"].as_str().and_then(|rows| rows.parse().ok()).unwrap_or(0);
    if let Some(path) = snapshot.get("summary").and_then(|summary| summary.get(SUMMARY_KEY)).and_then(Value::as_str).and_then(|url| refs.within(store, url)) {
        refs.objects.insert(path, (RefKind::Metadata, 0));
    }
    // The index files gathered commit by commit are named by the table for
    // as long as it lives, not by one snapshot.
    for entry in state.doc.get("statistics").and_then(Value::as_array).map(Vec::as_slice).unwrap_or_default() {
        if let Some(path) = entry.get("statistics-path").and_then(Value::as_str).and_then(|url| refs.within(store, url)) {
            refs.objects.insert(path, (RefKind::Metadata, entry.get("file-size-in-bytes").and_then(Value::as_u64).unwrap_or(0)));
        }
    }

    // The term packs the version names.
    for pack in term_packs(&state.doc) {
        if let Some(path) = refs.within(store, &pack.path) {
            refs.objects.insert(path, (RefKind::Index, pack.size));
        }
    }

    // The version's file list says it all in one object, when it is there,
    // has a sum, is this version's and lists the rows its snapshot says the
    // table holds. One without a sum may name another file than was
    // written, and a list written from a manifest list the store gave short
    // names no file, and upkeep would take a file it does not name out of
    // the store: the manifests are read in its place, as where there is none.
    // Beside a file list that is believed the manifest list is not read:
    // one that is short is refused below, where the manifests are read.
    if let Some(bytes) = get(store, &file_list_key(store, version)).await? {
        refs.unsummed = !has_sum(&bytes);
        if let Some(list) = sound(store, format_args!("the file list of version {version}"), FileList::decode(&bytes)).filter(|_| has_sum(&bytes)) {
            let listed = list.manifests.iter().map(|m| m.apart.map_or_else(|| m.files.iter().map(|f| f.rows).sum::<u64>(), |(_, rows)| rows)).sum::<u64>();
            if readable(list.format) && list.version == version && list.snapshot_id == refs.snapshot_id && listed == list.rows && listed == state.total("total-records") {
                for manifest in list.manifests {
                    if let Some(path) = refs.within(store, &manifest.path) {
                        if let Some((files, rows)) = manifest.apart.filter(|_| is_gathered(&path)) {
                            refs.name_gathered(GatheredRef { path: path.clone(), files, rows, length: None });
                        }
                        refs.objects.insert(path, (RefKind::Metadata, 0));
                    }
                    for file in &manifest.files {
                        let index = file.index.as_ref().map(|(ListedIndex::Sized(index, size) | ListedIndex::Tailed(index, size, _))| (index.as_str(), *size));
                        refs.name(store, &file.path, file.size, index);
                    }
                }
                return Ok(Some(refs));
            }
        }
    }

    // Otherwise the manifests do. One that is gone leaves the answer short.
    let Some(bytes) = get(store, &store.key(&list_path)).await? else {
        refs.partial = true;
        return Ok(Some(refs));
    };
    let manifests = decode_manifest_list(&bytes)?;
    state.lists_its_rows(&manifests, &store.url)?;
    let of_version: HashSet<&str> = manifests.iter().map(|manifest| manifest.path.as_str()).collect();
    read.0.retain(|path, _| of_version.contains(path.as_str()));
    let mut fetches: Vec<BoxFuture<'static, Result<Option<(String, Arc<Vec<LiveFile>>)>>>> = Vec::new();
    for manifest in &manifests {
        let Some(path) = refs.within(store, &manifest.path) else { continue };
        refs.objects.insert(path.clone(), (RefKind::Metadata, manifest.length.max(0) as u64));
        if is_gathered(&path) {
            refs.name_gathered(GatheredRef::of(store, manifest)?);
            continue;
        }
        if read.0.contains_key(&manifest.path) {
            continue;
        }
        let (store, manifest) = (store.clone(), manifest.clone());
        fetches.push(
            async move {
                let Some(bytes) = get(&store, &store.key(&path)).await? else { return Ok(None) };
                manifest.whole(&bytes)?;
                let files = decode_manifest(&bytes, shape)?;
                manifest.counts(&files)?;
                Ok(Some((manifest.path, Arc::new(files))))
            }
            .boxed(),
        );
    }
    let fetched: Vec<Option<(String, Arc<Vec<LiveFile>>)>> = stream::iter(fetches).buffered(64).try_collect().await?;
    refs.partial = fetched.iter().any(Option::is_none);
    read.0.extend(fetched.into_iter().flatten());
    for files in manifests.iter().filter_map(|manifest| read.0.get(&manifest.path)) {
        for file in files.iter() {
            refs.name(store, &file.path, file.size, file.index.as_ref().map(|index| (index.path.as_str(), index.size)));
        }
    }
    Ok(Some(refs))
}

/// A version's own two objects, relative to the table's location: its
/// metadata and its file list.
pub fn version_objects(store: &Store, version: u64) -> (String, String) {
    let metadata = store.pointer.as_ref().and_then(|pointer| pointer.file(version)).unwrap_or_else(|| format!("metadata/v{version}.metadata.json"));
    (metadata, format!("metadata/v{version}.files.json.zst"))
}

/// The versions of a table kept in a catalog whose metadata the store still
/// holds, oldest first: the one the catalog names and those that led to it,
/// each named by the metadata log of a later one. A file that an attempt
/// left behind when another committer's swap came first bears a version
/// too, and is none of the table's: so the walk goes by what each version
/// says came before it, and not by the names in the directory.
async fn lineage(store: &Store, pointer: &crate::catalog::Pointer) -> Result<Vec<u64>> {
    let Some(at) = pointer.current().await? else { return Ok(Vec::new()) };
    let prefix = store.key("metadata");
    let listed: Vec<_> = store.store.list(Some(&prefix)).try_collect().await.context("list table metadata")?;
    let present: HashSet<String> = listed.iter().filter_map(|object| Some(format!("metadata/{}", object.location.filename()?))).collect();
    let mut found = vec![(at.version, inside(store, &at.location)?)];
    loop {
        let (reached, from) = found.last().cloned().expect("the current version");
        let Some(bytes) = get(store, &store.key(&from)).await? else { break };
        let doc: Value = serde_json::from_slice(&bytes).with_context(|| format!("parse {from}"))?;
        let log = doc.get("metadata-log").and_then(Value::as_array).map(Vec::as_slice).unwrap_or_default();
        // Newest first: each the version before the one above it.
        let mut gone = false;
        for entry in log.iter().rev() {
            let Some(relative) = entry.get("metadata-file").and_then(Value::as_str).map(|url| shorten(store, url)) else { continue };
            let Some(version) = crate::catalog::version_of(&relative) else { continue };
            if version >= found.last().expect("a version").0 {
                continue;
            }
            if !present.contains(&relative) {
                // Retired, and so is everything before it.
                gone = true;
                break;
            }
            found.push((version, relative));
        }
        if gone || found.last().expect("a version").0 == reached {
            break;
        }
    }
    found.reverse();
    for (version, relative) in &found {
        pointer.note(*version, relative);
    }
    Ok(found.into_iter().map(|(version, _)| version).collect())
}

/// Point the hint at `version` unless it already points there or past it:
/// a hint left on a version that is no longer in the store would send a
/// reader the long way round.
pub async fn raise_hint(store: &Store, version: u64) -> Result<()> {
    if store.pointer.is_some() {
        return Ok(());
    }
    match read_hint(store).await? {
        Some(hinted) if hinted >= version => {}
        // Whose the hint is, is not known here: the keeper has the store
        // and a version. What was read is not what a handle that has
        // written the hint of that version would say the name holds: it
        // asks what is there before it writes.
        _ => {
            store.look_again(&hint_key(store)).await;
            write_hint(store, version, None).await
        }
    }
    Ok(())
}

async fn get(store: &Store, key: &StorePath) -> Result<Option<Bytes>> {
    match store.store.get(key).await {
        Ok(result) => Ok(Some(result.bytes().await?)),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(err) => Err(anyhow!(err).context(format!("get {key}"))),
    }
}

/// Whether a store said that this program may not read what it asked for.
fn may_not_read(err: &anyhow::Error) -> bool {
    matches!(err.downcast_ref(), Some(object_store::Error::PermissionDenied { .. } | object_store::Error::Unauthenticated { .. }))
}

/// [`get`], asked again after one, two, four and eight seconds while the
/// store refuses: for a gathering, which reads manifests back by the
/// thousand, and which a store asked for that many at once may tell to
/// slow down. Its client has by then asked seven times within a second or
/// two.
async fn get_patiently(store: &Store, key: &StorePath) -> Result<Option<Bytes>> {
    let mut waits = [1u64, 2, 4, 8].into_iter();
    loop {
        match get(store, key).await {
            Ok(found) => return Ok(found),
            Err(err) => match waits.next() {
                Some(secs) => tokio::time::sleep(Duration::from_secs(secs)).await,
                None => return Err(err),
            },
        }
    }
}

/// Delete what a commit attempt stored for itself, its manifest list and
/// its aggregates, once another writer has taken the version it aimed for:
/// the attempt's metadata was never stored, so nothing names them. As well
/// as may be: what a failed delete leaves, upkeep finds among the objects
/// no version names.
async fn discard_attempt(store: &Store, snapshot_id: i64, attempt: u32, tag: &str) {
    let list = store.key(&format!("metadata/snap-{snapshot_id}-{attempt}-{tag}.avro"));
    let aggregates = store.key(&format!("metadata/agg-{snapshot_id}-{attempt}-{tag}.json"));
    let _ = tokio::join!(store.store.delete(&list), store.store.delete(&aggregates));
}

/// The same for each of a commit's first `lost` attempts, at once.
async fn discard_attempts(store: &Store, snapshot_id: i64, lost: u32, tag: &str) {
    futures_util::future::join_all((0..lost).map(|attempt| discard_attempt(store, snapshot_id, attempt, tag))).await;
}

/// A location under the table's own, relative to it.
fn inside(store: &Store, url: &str) -> Result<String> {
    Some(shorten(store, url)).filter(|path| !path.contains("://")).with_context(|| format!("{url} is outside the table location {}", store.url))
}

/// What a catalog names, to a handle that has a version of the table.
enum Named {
    /// It has no such table.
    Nothing,
    Held,
    Another(TableState),
}

/// What a commit is of, for how it waits ([`Table::newest_since`]).
#[derive(Debug, Clone, Copy)]
enum CommitOf {
    /// Rows that a log has as well, and rows that none has.
    LoggedRows,
    Rows,
    /// Files in the place of others, and what is no change of the files.
    Other,
}

/// What a try at a metadata version came to.
struct Try {
    landed: bool,
    /// In a table's own directory: believed made, and not the newest
    /// version ([`Put::Behind`]).
    behind: bool,
    /// Where the version was written, for a table kept in a catalog.
    location: Option<String>,
}

/// Try to make `body` the table's metadata version `version`, which follows
/// the version `held` is of; the first follows none. In the table's own
/// directory the put says who has a version, and the look after it whether
/// the name was the table's to give: see [`put_after`]. Under a catalog the
/// file goes under a name of its own, and the catalog's swap says.
///
/// A try that was sent and not answered is noted in `unanswered`: it may have
/// landed, and the caller is to find out before it goes by its not having
/// ([`TableState::became`]). One that was never sent, or that the catalog
/// answered it did not make, has not ([`crate::catalog::may_have_been_made`]).
///
/// What makes the version is sent as one of `sends`, and with a server that
/// stops not at all.
async fn put_version(store: &Store, held: Option<&TableState>, version: u64, body: Vec<u8>, unanswered: &mut Unanswered, sends: Option<&Arc<crate::commit::Sends>>) -> Result<Try> {
    let sent = async || match sends {
        Some(sends) => Some(sends.one().await),
        None => None,
    };
    let Some(pointer) = &store.pointer else {
        let key = Table::metadata_key(store, version);
        let _sent = sent().await;
        let put = match held {
            Some(held) => {
                let put = put_after(store, held, version, &key, body).await;
                if matches!(put, Err(_) | Ok(Put::Gone)) {
                    unanswered.0.push(store.url_for(&format!("metadata/v{version}.metadata.json")));
                }
                put?
            }
            None if put_new(store, &key, body).await? => Put::Landed,
            None => Put::Not,
        };
        return Ok(Try { landed: put == Put::Landed, behind: put == Put::Behind, location: None });
    };
    let base = held.and_then(|held| held.location.as_deref());
    // Asked before anything is written: an attempt that has lost already
    // leaves no file to take away again, and with the catalog out of reach
    // none is written at every try.
    if pointer.catalog.current(&pointer.table).await?.as_deref() != base {
        return Ok(Try { landed: false, behind: false, location: None });
    }
    let relative = crate::catalog::metadata_name(version);
    let key = store.key(&relative);
    store.store.put(&key, PutPayload::from(body)).await.with_context(|| format!("put {key}"))?;
    let location = store.url_for(&relative);
    let _sent = sent().await;
    let swapped = pointer.swap(base, &location).await;
    if swapped.as_ref().is_err_and(crate::catalog::may_have_been_made) {
        unanswered.0.push(location.clone());
    }
    if swapped? {
        pointer.note(version, &relative);
        return Ok(Try { landed: true, behind: false, location: Some(location) });
    }
    // Another committer's swap came first, and nothing names this file.
    let _ = store.store.delete(&key).await;
    Ok(Try { landed: false, behind: false, location: None })
}

/// The put of a version of a table kept by its own directory, and the look
/// that follows it. Every commit of such a table passes here.
///
/// The put gives a name to one writer, and upkeep frees the names of the
/// versions it retires: a handle that was silent for longer than versions
/// are kept finds the name after its own free, though the table has gone on
/// from there. So after the put the version before is read back and held
/// against the one this was made from ([`TableState::stands`]). Versions are
/// retired oldest first: while that one stands, the name after it was never
/// freed. That something is there is not enough: another handle as far
/// behind may have put it.
///
/// Where it does not stand, it may have left the store after the put and
/// not before it: retired at once where versions are kept for no time, or
/// while this writer was held up, or only said not to be there by a store
/// that erred. Then this version is of the table's line, and may have been
/// built on since and retired in its turn. So the versions are listed:
///
/// - this one is the highest name: it has landed, a freed name being below
///   every name in use (as far as a listing says, which is parts read one
///   after another);
/// - it is gone, and a name above it is listed: upkeep retires only a
///   version that the next was made from, and never the newest. A delete
///   that comes late looks the same: another's, or this writer's own,
///   answered with an error before the put was made again;
/// - the next name, read whether or not the listing had it, holds a
///   version that says it was made from this one, by the time in the last
///   line of its metadata log ([`made_from_ms`]), or says no time at all.
///
/// In the last two it is [`Put::Behind`]: believed made, and nothing is
/// taken away. Neither is proof: another hand may have deleted it, and two
/// writers may stamp one millisecond. The caller finds the newest version
/// and asks of it what its commit would have left there
/// ([`Table::retaken`]); a commit that bears a log's record and is not
/// found there is not made again, and nothing is taken away for it.
///
/// Else it was put at a freed name: the next name is free, or holds a
/// version made from the one that had this name before. It is taken away
/// again and the caller makes its change on the newest version. So it is
/// where it is gone and three listings show no name above it, one listing
/// being pages read at different times: the newest version was taken away
/// by another hand, and the caller finds what is left. (Or the store's
/// listings lag its puts: such a store is not one for a table kept by its
/// own directory.) Nothing is taken away on a look that could not be made.
///
/// A name found taken is read: it may hold this very put, whose answer was
/// lost or whose look failed, which is looked at all the same. Where nothing
/// is there any more it may have been this put as well, made and not
/// answered, and asked for again by the store's client: [`Put::Gone`].
async fn put_after(store: &Store, held: &TableState, version: u64, key: &StorePath, body: Vec<u8>) -> Result<Put> {
    if !put_new(store, key, body.clone()).await? {
        match get(store, key).await? {
            Some(there) if there[..] == body[..] => {}
            Some(_) => return Ok(Put::Not),
            None => return Ok(Put::Gone),
        }
    }
    if held.stands(store).await? {
        return Ok(Put::Landed);
    }
    LOST_AFTER_PUT.more(format_args!("version {} of the table at {} is not in the store as it was when version {version} was made from it: the versions are listed", held.version, store.url));
    let written = serde_json::from_slice::<Value>(&body).ok().and_then(|doc| doc.get("last-updated-ms")?.as_i64());
    // Upkeep may be retiring versions while this looks, oldest first, and a
    // listing is pages read at different times: a name it leaves out may be
    // there. So only a read says that the next name is free. One that was
    // listed and is gone when it is read is settled by the listing after,
    // in which a version of the line is gone as well.
    for listing in 0..3 {
        LISTED.0.fetch_add(1, Relaxed);
        let names = versions(store).await?;
        if names.last() == Some(&version) {
            return Ok(Put::Landed);
        }
        let behind = if !names.contains(&version) {
            let above = names.last() > Some(&version);
            if !above && listing < 2 {
                continue;
            }
            above
        } else {
            match get(store, &Table::metadata_key(store, version + 1)).await? {
                Some(next) => {
                    let next: Value = serde_json::from_slice(&next).with_context(|| format!("parse metadata version {}, to see whether it was made from version {version}", version + 1))?;
                    made_from_ms(&next).zip(written).is_none_or(|(from, written)| from == written)
                }
                None if names.contains(&(version + 1)) => continue,
                None => false,
            }
        };
        if behind {
            BEHIND.more(format_args!("version {version} of the table at {} was built on or retired while it was looked at: the newest version says whether its commit is in the table", store.url));
            return Ok(Put::Behind);
        }
        take_away(store, version, key).await?;
        return Ok(Put::Not);
    }
    bail!("the versions of the table at {} changed under each of three looks at them after version {version} was put", store.url)
}

/// Take away again what this handle put at `key` as `version`, at a name
/// that upkeep had freed.
async fn take_away(store: &Store, version: u64, key: &StorePath) -> Result<()> {
    match store.store.delete(key).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
        Err(err) => return Err(anyhow!(err).context(format!("take {key} away again, put at a name that upkeep had freed"))),
    }
    TAKEN_BACK.more(format_args!("version {version} of the table at {} is taken away again, put at a name that upkeep had freed and not of the table's line: the commit is made on the newest version", store.url));
    Ok(())
}

/// What became of a put at a version's name in a table's own directory.
#[derive(PartialEq)]
enum Put {
    /// The version is the table's newest: the one before it stands, or a
    /// listing shows no name above it.
    Landed,
    /// Believed made, and not the newest: built on, or retired in its turn.
    Behind,
    /// The name was another's, or what was put at it is taken away again.
    Not,
    /// The name was taken, and what had it has left the store before it was
    /// read: another's version, or this one.
    Gone,
}

/// One of the counts of [`looks_counted`], and when it was last said.
struct Told(AtomicU64, AtomicU64);

static LOST_AFTER_PUT: Told = Told(AtomicU64::new(0), AtomicU64::new(0));
static LOST_AFTER_WALK: Told = Told(AtomicU64::new(0), AtomicU64::new(0));
static TAKEN_BACK: Told = Told(AtomicU64::new(0), AtomicU64::new(0));
static LISTED: Told = Told(AtomicU64::new(0), AtomicU64::new(0));
/// Not among the counts: the puts that were [`Put::Behind`].
static BEHIND: Told = Told(AtomicU64::new(0), AtomicU64::new(0));

impl Told {
    /// One more, said the first time and then once a minute at the most.
    fn more(&self, what: std::fmt::Arguments<'_>) {
        self.0.fetch_add(1, Relaxed);
        let (now, said) = (now_ms() as u64, self.1.load(Relaxed));
        if now.saturating_sub(said) >= 60_000 && self.1.compare_exchange(said, now, Relaxed, Relaxed).is_ok() {
            eprintln!("{what}");
        }
    }
}

/// On the tables kept by their own directories, in this process: the looks
/// after a put and after a walk along the versions' names that did not find
/// the version they began at as it was, the versions of its own this
/// process took away again, and the listings it made to find a table's
/// newest version. Each is nothing unless a writer was behind what upkeep
/// had retired.
pub fn looks_counted() -> [u64; 4] {
    [&LOST_AFTER_PUT, &LOST_AFTER_WALK, &TAKEN_BACK, &LISTED].map(|told| told.0.load(Relaxed))
}

/// The files of a table lie at a place, and the catalog has no such table:
/// its row was taken out (`siglake catalog forget`), or the catalog's
/// database was put back to before the table was made. A table made there
/// would be another one, without a row, over files that no version of it
/// names, and upkeep deletes such files. So none is made there unless
/// somebody says so ([`TableOptions::over_old`]).
#[derive(Debug)]
pub struct NotInCatalog {
    catalog: String,
    table: String,
    url: String,
    /// The version of it that a program at work had, where one finds its
    /// table's row gone.
    held: Option<u64>,
    /// The newest version that is whole at the place, if one is. `None`
    /// where it was not looked for.
    newest: Option<Option<Newest>>,
    /// What a command is told of such a table ([`told_of`]), where that is
    /// known.
    told: Option<String>,
    /// The name that the catalog has the table under, where it has it under
    /// another: then none of this name is made there, whoever says so.
    other: Option<crate::catalog::TableName>,
}

/// What a command is told of the table that `doc` describes, which takes one
/// for a table of logs that is not divided unless it is told: nothing, or
/// ` --shape traces`.
fn told_of(doc: &Value) -> Option<String> {
    let (shape, partition) = kind_of(doc, "there").ok()?;
    let shape = if shape == Shape::Otel { String::new() } else { format!(" --shape {shape}") };
    let partition = if partition == Partition::None { String::new() } else { format!(" --partition {partition}") };
    Some(shape + &partition)
}

/// The root under which a server of several tables has `table` at `url`, if
/// it is there by its name ([`crate::server`]).
fn root_of<'a>(url: &'a str, table: &str) -> Option<&'a str> {
    let (namespace, name) = table.rsplit_once('.')?;
    let root = url.trim_end_matches('/').strip_suffix(name)?.strip_suffix('/')?.strip_suffix(namespace)?.strip_suffix('/')?;
    Some(root).filter(|root| !root.ends_with('/'))
}

/// Of the versions at a table's place the newest that can be read.
#[derive(Debug, Clone, PartialEq)]
pub struct Newest {
    version: u64,
    rows: u64,
    /// Where its metadata is.
    file: String,
}

/// The catalog names an older version of a table than there was, or one that
/// was not made from it: its database was put back to an earlier time, or goes
/// on from a copy that had not got all, or a copy that lags answers. A version
/// made on the one it names would leave out the rows committed since, though
/// they were acknowledged, and none is made. Or it names another table, which
/// was made at the place after the one held: nothing of that one's is
/// committed to it either, and the way back would leave out all of its rows.
#[derive(Debug)]
pub struct SetBack {
    catalog: String,
    table: String,
    named: u64,
    /// The version named is not older, and was made without the one held.
    apart: bool,
    /// When the table named was made, in seconds, where it is another one than
    /// that of the version held and was made after it.
    since: Option<u64>,
    /// The later version: that of a program at work, or the one that the list
    /// of the table's files is of.
    held: Newest,
    /// Whether the program that says so has had it.
    had: bool,
    /// Said by one that opens the table, or looks it over.
    start: bool,
}

impl std::fmt::Display for SetBack {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let SetBack { catalog, table, named, apart, since, held, had, start } = self;
        let Newest { version, rows, file } = held;
        if let Some(since) = since {
            let since = said_at((*since as i64).saturating_mul(1_000_000_000));
            let file = if file.is_empty() { String::new() } else { format!(", at {file}") };
            return write!(f, "the catalog at {catalog} names another table under the name {table}, which was made at {since}, after the one that this program has (version {version}, with {rows} rows{file}). This program commits nothing to the new table and deletes nothing, and what a server has taken since stays in its log, where it has one, and goes into the new table at its next start. If the new table is meant, end this program and start it again. If it is not, leave this program running and have the old one back at once, since upkeep of the new table may delete the old one's files: see \"When the catalog's database is put back\" in docs/running.md");
        }
        write!(f, "the catalog at {catalog} names version {named} of the table {table}, ")?;
        match (had, apart) {
            (false, _) => write!(f, "and version {version} was made, with {rows} rows")?,
            (true, false) => write!(f, "and this program has version {version}, with {rows} rows")?,
            (true, true) => write!(f, "which was made without version {version} that this program has, with {rows} rows")?,
        }
        write!(f, ": its database was put back to an earlier time, or a copy of it that lags answers. Nothing is committed on version {named} and nothing is deleted")?;
        if !start {
            write!(f, ", and what a server has taken since stays in its log, where it has one. This program goes on by itself once the catalog names version {version} again or one made from it")?;
        }
        match file.is_empty() {
            true => write!(f, ". No metadata file of version {version} could be read")?,
            false => write!(f, ". To have it name version {version}, without what others have committed since to the one it names now: siglake catalog point {table} {file}")?,
        }
        write!(f, ". To go on from version {named} instead, without what only version {version} has, stop every program that writes the table and start its server once with --go-on-from-older-version, which is for every table of that server")
    }
}

impl std::error::Error for SetBack {}

/// How many tables this program holds a later version of than their catalog
/// names, and how often it came to that.
static SET_BACK: (AtomicU64, AtomicU64) = (AtomicU64::new(0), AtomicU64::new(0));

pub fn set_back() -> [u64; 2] {
    [SET_BACK.0.load(Relaxed), SET_BACK.1.load(Relaxed)]
}

/// Whether that is so of one handle's table, as it was last found, and when
/// it was said: once, and then each minute, whoever of the handle's comes on
/// it.
#[derive(Debug, Default)]
struct Behind {
    so: Arc<std::sync::atomic::AtomicBool>,
    /// The later version that the list of the table's files is of, where the
    /// catalog names the one that the handle has ([`Table::none_later`]), and
    /// when that list was last read.
    by_list: std::sync::Mutex<Option<(Newest, Instant)>>,
    /// The metadata file that the catalog named last by a lower number than
    /// the handle's, when its table was made if it says so
    /// ([`Table::another_since`]), and when it was read.
    by_name: std::sync::Mutex<Option<(String, Option<u64>, Instant)>>,
    said: std::sync::Mutex<TriedAgain>,
}

impl Behind {
    /// How often the list is read again where a later version was found by it,
    /// and the file that the catalog names in place of the one held.
    const LIST_READ_EVERY: Duration = Duration::from_secs(60);

    fn by_list(&self) -> Option<(Newest, Instant)> {
        self.by_list.lock().unwrap_or_else(|held| held.into_inner()).clone()
    }

    /// The list was read now, and is of `later` or of none.
    fn found(&self, later: Option<&Newest>) {
        *self.by_list.lock().unwrap_or_else(|held| held.into_inner()) = later.map(|later| (later.clone(), Instant::now()));
    }

    /// What the file at `location` said, where it was read in the last minute.
    fn since(&self, location: &str) -> Option<Option<u64>> {
        let read = self.by_name.lock().unwrap_or_else(|held| held.into_inner());
        read.as_ref().filter(|(at, _, read)| at == location && read.elapsed() < Self::LIST_READ_EVERY).map(|(_, since, _)| *since)
    }

    /// The file at `location` was read now, and said `since`.
    fn looked(&self, location: &str, since: Option<u64>) {
        *self.by_name.lock().unwrap_or_else(|held| held.into_inner()) = Some((location.to_string(), since, Instant::now()));
    }

    /// It is so now, or is not. Whether it was.
    fn is(&self, now: bool) -> bool {
        if !now {
            self.found(None);
        }
        let was = self.so.swap(now, Relaxed);
        match (was, now) {
            (false, true) => {
                SET_BACK.0.fetch_add(1, Relaxed);
                SET_BACK.1.fetch_add(1, Relaxed);
            }
            (true, false) => {
                SET_BACK.0.fetch_sub(1, Relaxed);
                *self.said.lock().unwrap_or_else(|held| held.into_inner()) = TriedAgain::default();
            }
            _ => {}
        }
        was
    }

    fn say(&self, err: &anyhow::Error) {
        match self.said.lock().unwrap_or_else(|held| held.into_inner()).due(Instant::now()) {
            Some(Duration::ZERO) => eprintln!("{err:#}"),
            Some(since) => eprintln!("for {} s now: {err:#}", since.as_secs()),
            None => {}
        }
    }
}

impl Drop for Behind {
    fn drop(&mut self) {
        self.is(false);
    }
}

/// The files of another table lie at a table's place, and nobody has said
/// that one of the two is to be made over the other: an earlier release did
/// it, which made one wherever the catalog had none. Which was made over
/// which is not known from them: once the first is had back, the other is
/// the one that was made anew. Upkeep, which deletes what no version of the
/// table names, leaves all of that where it is.
#[derive(Debug)]
pub struct AnothersFiles {
    table: String,
    url: String,
    /// The other's newest version that is whole. `None` where none of its
    /// newest can be read.
    newest: Option<Newest>,
    /// What a command is told of the table ([`told_of`]).
    told: String,
}

impl std::fmt::Display for AnothersFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let AnothersFiles { table, url, newest, told } = self;
        write!(f, "the files of another table lie at {url} beside those of {table}: one of the two was made over the other, which the catalog did not have then. ")?;
        match newest {
            Some(Newest { version, rows, .. }) => write!(f, "The other's newest version is {version}, with {rows} rows")?,
            None => write!(f, "The other's newest versions cannot be read")?,
        }
        write!(f, ". Nothing that no version of {table} names is deleted while they lie there. If {table} as it is now is the one to keep, let go of the other's files: SIGLAKE_CATALOG_TABLE={table} siglake upkeep --table {url}{told} --orphan-secs 86400 --of-another-table, and again a day later for those that are younger")?;
        let Some(Newest { file, .. }) = newest else { return Ok(()) };
        write!(f, ". If the other is, kill every server and every compactor that writes {table} (SIGKILL: one that is told to stop first commits what its log holds to the table as it is now), keep them from being started again, and put the other in its place, without what was committed since: siglake catalog point {table} {file}")
    }
}

impl std::error::Error for AnothersFiles {}

/// What a look over the store goes by: the version of a catalog's table that
/// it began with or, as the catalog was last asked, one made from that. What
/// the look finds to delete is what this line of versions does not name. Where
/// the catalog comes to name another meanwhile, an earlier version or one of a
/// table that lies at the same place, that may be all that the other is made
/// of. Of a table kept by its own directory it says nothing.
#[derive(Debug, Default)]
pub(crate) struct Line {
    at: Option<crate::catalog::At>,
}

impl Line {
    pub(crate) async fn begun(store: &Store) -> Result<Line> {
        let Some(pointer) = &store.pointer else { return Ok(Line::default()) };
        match pointer.current().await? {
            Some(at) => Ok(Line { at: Some(at) }),
            None => Err(no_table_at(store).await),
        }
    }

    /// Right before something is deleted: an error where the catalog names no
    /// version of this line now. It costs one question of the catalog, and
    /// where a commit was made since the last a read of its metadata, or one
    /// for each [`KEEP_METADATA_LOG`] commits.
    pub(crate) async fn goes_on(&mut self, store: &Store) -> Result<()> {
        let (Some(pointer), Some(at)) = (&store.pointer, &self.at) else { return Ok(()) };
        let Some(now) = pointer.current().await? else { return Err(no_table_at(store).await) };
        if now.location == at.location {
            return Ok(());
        }
        let mut goes_on = false;
        if now.version > at.version {
            if let Some(bytes) = get(store, &store.key(&inside(store, &now.location)?)).await? {
                let doc: Value = serde_json::from_slice(&bytes).with_context(|| format!("parse {}", now.location))?;
                goes_on = led_to(store, (now.version, now.location.clone()), &doc, at.version, std::slice::from_ref(&at.location)).await? == Some(true);
            }
        }
        ensure!(goes_on, "the catalog at {} names version {} of {} now, and does not show that it was made from version {}, by which this look over the store went: nothing more is deleted by it", pointer.catalog.place(), now.version, pointer.table, at.version);
        self.at = Some(now);
        Ok(())
    }
}

/// Before what no version of a catalog's table names is deleted: whether
/// another table's files are among it ([`AnothersFiles`]). `unnamed` are the
/// metadata files that are none of the table's versions: of a table that has
/// its place for itself a few, which tries that were cut off have left.
pub(crate) async fn anothers_files(store: &Store, unnamed: Vec<String>) -> Result<Option<AnothersFiles>> {
    let Some(pointer) = &store.pointer else { return Ok(None) };
    let doc = doc_now(store, pointer).await?;
    if doc["properties"][MADE_OVER_PROPERTY] == "true" {
        return Ok(None);
    }
    let files = unnamed.iter().map(|relative| relative.trim_start_matches("metadata/").to_string()).collect();
    let newest = match newest_whole(store, files, Some(&doc["table-uuid"])).await? {
        Looked::Whole(newest) => Some(newest),
        Looked::NoFurther => None,
        Looked::AtAll => return Ok(None),
    };
    Ok(Some(AnothersFiles { table: pointer.table.to_string(), url: store.url.clone(), newest, told: told_of(&doc).unwrap_or_default() }))
}

/// The metadata of the version that the catalog names now. Taken out of the
/// catalog since a look began, a table has nothing deleted.
async fn doc_now(store: &Store, pointer: &crate::catalog::Pointer) -> Result<Value> {
    let Some(at) = pointer.current().await? else { return Err(no_table_at(store).await) };
    let bytes = get(store, &store.key(&inside(store, &at.location)?)).await?.with_context(|| format!("the catalog names {} for {}, which is not in the store", at.location, pointer.table))?;
    serde_json::from_slice(&bytes).with_context(|| format!("parse {}", at.location))
}

/// What is said by a program that finds no table at the store's place.
pub(crate) async fn no_table_at(store: &Store) -> anyhow::Error {
    match (Table::not_in_catalog(store).await, &store.pointer) {
        (Ok(Some(old)), _) => old.into(),
        (Ok(None), Some(pointer)) => anyhow!("there is no table at {}: the catalog at {} has no {}", store.url, pointer.catalog.place(), pointer.table),
        (Ok(None), None) => anyhow!("there is no table at {}", store.url),
        (Err(err), _) => err,
    }
}

impl NotInCatalog {
    /// What is said once a table is made there all the same.
    fn made_over(&self) -> String {
        let was = self.newest.iter().flatten().map(|Newest { version, rows, .. }| format!(", whose newest version was {version}, with {rows} rows")).collect::<String>();
        format!("the table {} is made anew at {}, as --make-over-old-files says, over the files of the one that was there{was}: they are no part of the new table, and upkeep deletes them", self.table, self.url)
    }
}

impl std::fmt::Display for NotInCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let NotInCatalog { catalog, table, url, held, newest, told, other } = self;
        if let Some(other) = other {
            return write!(f, "the catalog at {catalog} has the table at {url} as {other}: no table {table} is made over it, with --make-over-old-files or without. If {other} is its name, say so: --catalog-table {other}, or SIGLAKE_CATALOG_TABLE={other} for a command without that setting. If it is to be {table} from now on, kill every program that writes it (SIGKILL) and then: siglake catalog where {other}; siglake catalog forget {other}; siglake catalog point {table} and the metadata_location that the first of them said");
        }
        match held {
            Some(held) => write!(f, "the catalog at {catalog} no longer has the table {table}, which this program had at version {held}: nothing is committed to it. Its files are still at {url}")?,
            None => write!(f, "the catalog at {catalog} has no table {table}, and the files of one lie at {url}: no table is made over them, and nothing of them is deleted")?,
        }
        match newest {
            Some(Some(Newest { version, rows, file })) => write!(f, ". The newest version there is {version}, with {rows} rows. To have that table back, put it into the catalog again: siglake catalog point {table} {file}")?,
            Some(None) => write!(f, ". No version of it could be read there")?,
            None => return write!(f, ", and siglake catalog point puts it back"),
        }
        if held.is_some() {
            return write!(f, ". The rows that were not committed are in the server's log, where it has one, and are read from there once the table is back");
        }
        write!(f, ". For a new table end every server and compactor that has had the old one first")?;
        match root_of(url, table) {
            Some(root) => write!(f, ". For a new table in its place: siglake create-table {table} --tables-root {root}{} --make-over-old-files", told.as_deref().unwrap_or(" --shape <what it was: otel, traces or metrics>"))?,
            None => write!(f, ". For a new table in its place: one start, with --make-over-old-files, of the server whose own table it is (--sink)")?,
        }
        write!(f, ". Upkeep then deletes the old one's files")
    }
}

impl std::error::Error for NotInCatalog {}

/// The metadata files under a table's `metadata/`, by their names, and the
/// lists of its versions' files beside them, the one under the name that does
/// not change among them. Not the lists of gathered manifests' files.
async fn metadata_files(store: &Store) -> Result<(Vec<String>, Vec<StorePath>)> {
    let (mut files, mut lists) = (Vec::new(), Vec::new());
    let mut listed = store.store.list(Some(&store.key("metadata")));
    loop {
        let object = match listed.try_next().await {
            Ok(Some(object)) => object,
            Ok(None) | Err(object_store::Error::NotFound { .. }) => return Ok((files, lists)),
            Err(err) => return Err(anyhow!(err).context("list table metadata")),
        };
        match object.location.filename() {
            Some(name) if name.ends_with(".metadata.json") => files.push(name.to_string()),
            Some(_) if list_of(&object.location).is_some() => lists.push(object.location),
            _ => {}
        }
    }
}

/// Whether a catalog still names what is at `location`, asked after a while:
/// a copy of its database may be a moment behind.
async fn still_named(pointer: &crate::catalog::Pointer, location: &str) -> Result<bool> {
    tokio::time::sleep(TriedAgain::EVERY).await;
    Ok(pointer.current().await?.is_some_and(|at| at.location == location))
}

/// For upkeep, which goes by the version that the catalog names and deletes
/// what none has: an error where a later one was made ([`SetBack`]).
pub(crate) async fn not_set_back(store: &Store) -> Result<()> {
    let Some(pointer) = &store.pointer else { return Ok(()) };
    let Some(at) = pointer.current().await? else { return Ok(()) };
    let Some(bytes) = get(store, &store.key(&inside(store, &at.location)?)).await? else { return Ok(()) };
    let doc: Value = serde_json::from_slice(&bytes).with_context(|| format!("parse {}", at.location))?;
    match made_later(store, at.version, &doc, false).await? {
        Some(held) if still_named(pointer, &at.location).await? => Err(SetBack { catalog: pointer.catalog.place(), table: pointer.table.to_string(), named: at.version, apart: false, since: None, held, had: false, start: true }.into()),
        _ => Ok(()),
    }
}

/// Of a table whose newest version is `newest` by its catalog: the later one
/// that the list of files under the fixed name is of, if it is of one. That
/// name is written once a version is made, and by nobody who only tried, so
/// it is gone by alone, and where there is none, or none that can be read,
/// nothing is said. Nor of another table's, over which this one was made:
/// `doc` is the newest version's metadata. A store that does not answer says
/// neither. Nor does one that refuses, to a program that has `found` a later
/// one before.
async fn made_later(store: &Store, newest: u64, doc: &Value, found: bool) -> Result<Option<Newest>> {
    // To whoever may not list what is there a store may say so of what is not.
    let there = async |relative: &str| match get(store, &store.key(relative)).await {
        Err(err) if may_not_read(&err) && !found => Ok(None),
        got => got.context("whether a later version of the table was made than the catalog names is not known"),
    };
    let Some(bytes) = there(CURRENT_LIST).await? else { return Ok(None) };
    let Some(list) = FileList::decode(&bytes).ok().filter(|list| readable(list.format) && list.version > newest) else { return Ok(None) };
    let (version, rows) = (list.version, list.rows);
    let files = match list.metadata {
        Some(file) => vec![file],
        None => match metadata_files(store).await {
            // It is looked for to say where it is. That there is one the list has said.
            Err(err) if may_not_read(&err) => Vec::new(),
            listed => listed?.0.into_iter().filter(|name| !name.starts_with('v') && crate::catalog::version_of(name) == Some(version)).map(|name| format!("metadata/{name}")).collect(),
        },
    };
    let mut file = String::new();
    for relative in files {
        let Some(bytes) = there(&relative).await? else { continue };
        let Ok(later) = serde_json::from_slice::<Value>(&bytes) else { continue };
        if later["current-snapshot-id"].as_i64().unwrap_or(-1) != list.snapshot_id {
            continue;
        }
        if later["table-uuid"] != doc["table-uuid"] {
            return Ok(None);
        }
        file = store.url_for(&relative);
    }
    Ok(Some(Newest { version, rows, file }))
}

/// The version that a list of files is of by its name: none for the one
/// under the name that does not change. `None` for what is no version's.
fn list_of(key: &StorePath) -> Option<Option<u64>> {
    let name = key.filename()?;
    match CURRENT_LIST.ends_with(name) {
        true => Some(None),
        false => name.strip_prefix('v')?.strip_suffix(".files.json.zst")?.parse().ok().map(Some),
    }
}

/// What came of looking for the newest version that can be read.
#[derive(Debug, PartialEq)]
enum Looked {
    Whole(Newest),
    /// All were looked at, and none can be read.
    AtAll,
    /// None that is there can be read, or none of the newest: no more were
    /// looked at then.
    NoFurther,
}

impl Looked {
    fn newest(self) -> Option<Newest> {
        match self {
            Looked::Whole(newest) => Some(newest),
            Looked::AtAll | Looked::NoFurther => None,
        }
    }
}

/// Whether a version's metadata is of another table than the one whose
/// `table-uuid` is `own`, and has a snapshot.
fn is_anothers(metadata: &[u8], own: &Value) -> bool {
    serde_json::from_slice::<Value>(metadata).is_ok_and(|doc| doc["table-uuid"] != *own && doc["snapshots"].as_array().is_some_and(|all| !all.is_empty()))
}

/// Which of `unnamed`, metadata files as [`anothers_files`] is given them,
/// are of another table's versions: for whoever lets go of its files. While
/// its versions are there and their files are not, no look could tell that
/// from a table that is to be left.
pub(crate) async fn anothers_versions(store: &Store, unnamed: Vec<String>) -> Result<Vec<String>> {
    let Some(pointer) = &store.pointer else { return Ok(Vec::new()) };
    let own = &doc_now(store, pointer).await?["table-uuid"];
    let asked = unnamed.into_iter().map(|relative| async move { Ok::<_, anyhow::Error>(get(store, &store.key(&relative)).await?.filter(|bytes| is_anothers(bytes, own)).map(|_| relative)) });
    Ok(stream::iter(asked).buffered(16).try_collect::<Vec<_>>().await?.into_iter().flatten().collect())
}

/// Of the metadata files of a catalog's table, the newest version that can
/// be read. By the number in the name, and among several of one number, of
/// which the catalog has named one at the most, by the list of files that is
/// written once a version is made. An attempt that was not made can be the
/// newest: it holds the version it was to follow, and says itself which rows
/// of a log it has. One whose files were taken away again cannot be read. A
/// store that does not answer is an error: an older version is not called the
/// newest for it.
///
/// With `own` only what is of another table than that one is asked for, and
/// has a snapshot: a first version without one was cut off, or lost its turn
/// to be the table's.
async fn newest_whole(store: &Store, files: Vec<String>, own: Option<&Value>) -> Result<Looked> {
    /// How many are read at the most.
    const TRIES: usize = 16;
    let anothers = |bytes: &[u8]| own.is_none_or(|own| is_anothers(bytes, own));
    let mut files: Vec<(u64, String)> = files.into_iter().filter(|name| !name.starts_with('v')).filter_map(|name| Some((crate::catalog::version_of(&name)?, name))).collect();
    // The later of one number first: the names tell the time.
    files.sort_unstable_by(|a, b| b.cmp(a));
    let mut tries = 0;
    for same in files.chunk_by(|a, b| a.0 == b.0) {
        let version = same[0].0;
        let listed = match same.len() {
            1 => None,
            _ => get(store, &file_list_key(store, version)).await?.and_then(|bytes| FileList::decode(&bytes).ok()).map(|list| list.snapshot_id),
        };
        let mut found = None;
        for (_, name) in same {
            let relative = format!("metadata/{name}");
            let Some(bytes) = get(store, &store.key(&relative)).await?.filter(|bytes| anothers(bytes)) else { continue };
            tries += 1;
            if tries > TRIES {
                break;
            }
            let state = match version_of_ours(store, version, &bytes).await {
                Ok(state) => state,
                Err(err) if err.chain().any(|cause| cause.is::<object_store::Error>()) => return Err(err),
                Err(_) => continue,
            };
            let said = listed.is_none_or(|listed| listed == state.snapshot_id());
            if said || found.is_none() {
                found = Some(Newest { version, rows: state.total("total-records"), file: store.url_for(&relative) });
            }
            if said {
                break;
            }
        }
        if let Some(found) = found {
            return Ok(Looked::Whole(found));
        }
        if tries > TRIES {
            return Ok(Looked::NoFurther);
        }
    }
    Ok(if tries == 0 { Looked::AtAll } else { Looked::NoFurther })
}

/// What lies where a table is about to be made.
enum Lies {
    Nothing,
    /// A table whose metadata is kept the other way, by a catalog where this
    /// store goes by the directory or by the directory where this store goes
    /// by a catalog. A second table made beside it would share its files.
    /// Says which way the other is kept.
    Otherwise(&'static str),
    /// A table of a catalog that this store's catalog does not have, and the
    /// lists of its versions' files.
    Old(NotInCatalog, Vec<StorePath>),
    /// The table, which the catalog has by now.
    Made,
}

/// Before a table is made at a location: what the location already holds.
///
/// What a first start leaves that was cut off before its table was in the
/// catalog is no table: a first version without a snapshot. A later version
/// is made only of a table that a catalog has, and one with a snapshot has
/// rows, which another engine's first version may have. A name that says no
/// version is no name of ours. A table that was kept by its own directory and
/// put into a catalog has files of both kinds, and is the catalog's where
/// that one's version is the later.
async fn lies_there(store: &Store) -> Result<Lies> {
    let (files, lists) = metadata_files(store).await?;
    let Some(pointer) = &store.pointer else {
        return Ok(match files.iter().any(|name| !name.starts_with('v')) {
            true => Lies::Otherwise("in a catalog: set SIGLAKE_CATALOG to write to it"),
            false => Lies::Nothing,
        });
    };
    let newest_of = |own: bool| files.iter().filter(|name| name.starts_with('v') == own).filter_map(|name| crate::catalog::version_of(name)).max();
    if files.iter().any(|name| name.starts_with('v')) && newest_of(true) >= newest_of(false) {
        return Ok(Lies::Otherwise("by its own directory, and not in the catalog: unset SIGLAKE_CATALOG to write to it"));
    }
    let mut old = files.iter().any(|name| crate::catalog::version_of(name).is_none_or(|version| version > 1));
    if !old {
        for name in &files {
            let first = get(store, &store.key(&format!("metadata/{name}"))).await?.and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
            if first.is_some_and(|doc| doc["snapshots"].as_array().is_some_and(|all| !all.is_empty())) {
                old = true;
                break;
            }
        }
    }
    // Two tables at one place delete each other's files, whoever says that
    // the second is to be made: over one that nothing is in yet, too.
    let other = match files.is_empty() {
        true => None,
        false => pointer.catalog.another_at(&pointer.table, &store.url).await?,
    };
    if !old && other.is_none() {
        return Ok(Lies::Nothing);
    }
    // Made by another node since the catalog was asked, it may have gone on
    // from there by now.
    if pointer.current().await?.is_some() {
        return Ok(Lies::Made);
    }
    let newest = match &other {
        Some(_) => None,
        None => newest_whole(store, files, None).await?.newest(),
    };
    let told = match &newest {
        Some(newest) => get(store, &store.key(&inside(store, &newest.file)?)).await?.and_then(|bytes| told_of(&serde_json::from_slice(&bytes).ok()?)),
        None => None,
    };
    Ok(Lies::Old(NotInCatalog { catalog: pointer.catalog.place(), table: pointer.table.to_string(), url: store.url.clone(), held: None, newest: Some(newest), told, other }, lists))
}

/// The version of a catalog's table whose metadata is `bytes`: with the
/// table's own location in it, which no torn or strange file has.
async fn version_of_ours(store: &Store, version: u64, bytes: &[u8]) -> Result<TableState> {
    let state = Table::state_of(store, version, bytes).await?;
    let said = state.doc["location"].as_str().unwrap_or_default();
    ensure!(said.trim_end_matches('/') == store.url.trim_end_matches('/'), "version {version} says that its table is at {said:?}, and not at {}", store.url);
    Ok(state)
}

/// Before a catalog is told to name the version whose metadata is at
/// `relative` in the table's location: that all it names is in the store,
/// every manifest, every file of rows and every index. What is missing is
/// said, and is an error. The rows it has.
pub(crate) async fn whole_at(store: &Store, relative: &str) -> Result<u64> {
    let pointer = store.pointer.as_ref().context("a version is kept by a catalog")?;
    let version = crate::catalog::version_of(relative).with_context(|| format!("{relative} is not named as a catalog's metadata file is"))?;
    let bytes = get(store, &store.key(relative)).await?.with_context(|| format!("{} is not in the store", store.url_for(relative)))?;
    let state = version_of_ours(store, version, &bytes).await?;
    let (shape, _) = kind_of(&state.doc, &format!("at {}", store.url))?;
    pointer.note(version, relative);
    let refs = version_refs(store, shape, version, true).await?.with_context(|| format!("{} left the store while it was read", store.url_for(relative)))?;
    let mut named: HashSet<String> = refs.objects.iter().filter(|(_, (kind, _))| !matches!(kind, RefKind::List)).map(|(path, _)| path.clone()).collect();
    let mut partial = refs.partial;
    for manifest in &refs.gathered {
        match gathered_refs(store, shape, manifest).await? {
            Some(files) => named.extend(files.into_iter().map(|(path, ..)| path)),
            None => partial = true,
        }
    }
    let mut listed = store.store.list((!store.prefix.is_empty()).then(|| StorePath::from(store.prefix.as_str())).as_ref());
    while let Some(object) = listed.try_next().await.context("list the table's files")? {
        let path = object.location.as_ref();
        named.remove(match store.prefix.is_empty() {
            true => path,
            false => path.strip_prefix(store.prefix.as_str()).unwrap_or(path).trim_start_matches('/'),
        });
    }
    if let (true, first) = (partial || !named.is_empty(), named.iter().min()) {
        bail!("version {version} of the table at {} is not whole: files that it names and that are not in the store: {}{}", store.url, named.len().max(1), first.map_or(String::new(), |first| format!(", {first} among them")));
    }
    Ok(state.total("total-records"))
}

/// The highest version that the names of a catalog's metadata files have at
/// the store's place.
pub(crate) async fn newest_of_a_catalog(store: &Store) -> Result<Option<u64>> {
    Ok(metadata_files(store).await?.0.iter().filter(|name| !name.starts_with('v')).filter_map(|name| crate::catalog::version_of(name)).max())
}

/// Take away the lists of files that a table of a catalog has under the
/// numbers of versions that are not of its line once the catalog names the
/// one at `relative`: those of later numbers, and of its own number where it
/// is another's. A reader goes by the number of such a list. The table is
/// whole without any.
pub(crate) async fn lists_of_no_version(store: &Store, relative: &str) -> Result<()> {
    let version = crate::catalog::version_of(relative).with_context(|| format!("{relative} is not named as a catalog's metadata file is"))?;
    let bytes = get(store, &store.key(relative)).await?.with_context(|| format!("{} is not in the store", store.url_for(relative)))?;
    let doc: Value = serde_json::from_slice(&bytes).with_context(|| format!("parse {relative}"))?;
    let snapshot = TableState { version, doc, manifests: Vec::new(), aggregates: None, location: None }.snapshot_id();
    for name in metadata_files(store).await?.1 {
        let of = list_of(&name).flatten();
        // Its own, and the one under the name that does not change, say more than a number.
        let stays = match of {
            Some(of) if of != version => of < version,
            _ => match get(store, &name).await?.filter(|bytes| !no_list(bytes)) {
                Some(bytes) => FileList::decode(&bytes).is_ok_and(|list| list.version < version || list.version == version && list.snapshot_id == snapshot),
                None => true,
            },
        };
        if stays {
            continue;
        }
        store.look_again(&name).await;
        match store.store.delete(&name).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(err) => return Err(anyhow!(err).context(format!("delete {name}"))),
        }
    }
    Ok(())
}

/// Write the list of a table's files under the fixed name again, once its
/// catalog was told to name another version. A start sees by it that a later
/// one was made than the catalog names ([`SetBack`]), and what lies there can
/// be the list of a table that was made over this one.
pub(crate) async fn list_again(store: &Store) -> Result<()> {
    let MadeAs { shape, partition, .. } = Table::made_as(store).await?.context("the catalog has no such table")?;
    let table = Table::open(store.clone(), TableOptions { shape, partition, ..TableOptions::default() }).await?;
    table.context("the catalog has no such table")?.republish().await?;
    store.rewrites_settled().await;
    Ok(())
}

/// What a change of a table's files fails with when another writer has
/// taken out of the table commits it was to take out: the manifests of
/// those commits, every one of them. What was to go in their place is not
/// put there by being tried again.
#[derive(Debug)]
pub(crate) struct Taken(pub(crate) Vec<String>);

impl std::fmt::Display for Taken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let first = self.0.first().map_or("", String::as_str);
        match self.0.len() {
            0 | 1 => write!(f, "manifest {first} is no longer part of the table: another writer has replaced its files"),
            all => write!(f, "manifest {first} and {} more are no longer part of the table: another writer has replaced their files", all - 1),
        }
    }
}

impl std::error::Error for Taken {}

/// Create-if-absent. False when the key already exists.
async fn put_new(store: &Store, key: &StorePath, body: Vec<u8>) -> Result<bool> {
    let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
    match store.store.put_opts(key, PutPayload::from(body), opts).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
        Err(err) => {
            let none = no_conditional_write(&err);
            let err = anyhow!(err).context(format!("put {key}"));
            Err(if none { err.context(NO_CONDITIONAL_WRITE) } else { err })
        }
    }
}

/// What is said when a store answers such a write that it has none.
const NO_CONDITIONAL_WRITE: &str = "the store says it has no write that is made only where no object has the name yet (`If-None-Match: *`). A table kept by its own directory gives each of its versions to one writer by such a write, so it cannot be written in this store: keep the table in a catalog (SIGLAKE_CATALOG), which then says whose each version is, or use a store that has the write";

/// Whether a store's answer to a write made only where no object has the
/// name says that it has no such write: the client's own word for it, or
/// the store's 501. A store that takes the write and does not hold to its
/// condition says nothing, and is not told from one that does but by
/// writing a name twice.
fn no_conditional_write(err: &object_store::Error) -> bool {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(said) = cause {
        if said.to_string().contains("501 Not Implemented") {
            return true;
        }
        cause = said.source();
    }
    matches!(err, object_store::Error::NotImplemented { .. })
}

/// An unconditional put of a uniquely named file, retried until it lands.
async fn put_retry(store: &Store, key: &StorePath, body: Vec<u8>) {
    let (body, pace) = (Bytes::from(body), crate::sink::TablePace::of(store));
    let mut attempt = 0u64;
    // In its turn among the uploads to the store, while it pushes back.
    while let Err(err) = pace.tried(|| async { Ok(store.store.put(key, PutPayload::from(body.clone())).await?) }).await {
        attempt += 1;
        eprintln!("put {key} failed (attempt {attempt}): {err:#}");
        tokio::time::sleep(Duration::from_millis(200 * attempt.min(25))).await;
    }
}

/// The same for an object that may be hundreds of megabytes: in parts, several
/// at a time.
async fn put_large_retry(store: &Store, key: &StorePath, body: Bytes) {
    const PART_BYTES: usize = 16 << 20;
    if body.len() <= 2 * PART_BYTES {
        return put_retry(store, key, body.to_vec()).await;
    }
    let (mut attempt, pace) = (0u64, crate::sink::TablePace::of(store));
    while let Err(err) = pace.tried(|| crate::sink::put_multipart(store, key, body.clone(), PART_BYTES, 16)).await {
        attempt += 1;
        eprintln!("put {key} failed (attempt {attempt}): {err:#}");
        tokio::time::sleep(Duration::from_millis(200 * attempt.min(25))).await;
    }
}

/// Best effort: readers that follow `version-hint.text` find the new version
/// sooner. Readers that probe forward do not need it. Two writers' hints can
/// land in the other order than their commits, so a reader looks past it.
async fn write_hint(store: &Store, version: u64, table: Option<uuid::Uuid>) {
    // A catalog says where the newest version is, and no file's name does.
    if store.pointer.is_some() {
        return;
    }
    let key = hint_key(store);
    let _ = store.rewrite(&key, Bytes::from(version.to_string().into_bytes()), Version { of: version, table, read: hint_version, has: table_has }).await;
}

/// The hint's name.
fn hint_key(store: &Store) -> StorePath {
    store.key("metadata/version-hint.text")
}

/// The version a hint is of.
fn hint_version(bytes: &[u8]) -> Option<u64> {
    std::str::from_utf8(bytes).ok()?.trim().parse().ok()
}

/// The version a file list is of.
fn list_version(bytes: &[u8]) -> Option<u64> {
    FileList::decode(bytes).ok().map(|list| list.version)
}

/// [`has_version`], for a store that asks it of a name it found holding a
/// later version than the one it was to write there: see
/// [`crate::sink::Rewrites`].
fn table_has(store: Store, version: u64) -> BoxFuture<'static, Result<bool>> {
    Box::pin(async move { has_version(&store, version).await })
}

#[cfg(test)]
pub(crate) mod tests {
    #[test]
    fn a_manifest_says_who_wrote_it() {
        let tag = uuid::Uuid::now_v7().simple().to_string();
        assert_eq!(super::manifest_writer(&super::manifest_name(&tag, Some("ingest-2"))), Some("ingest-2"));
        assert_eq!(super::manifest_writer(&format!("s3://b/t/{}", super::manifest_name(&tag, Some("a")))), Some("a"));
        assert_eq!(super::manifest_writer(&super::manifest_name(&tag, None)), None);
        assert_eq!(super::manifest_writer("s3://b/t/metadata/snap-1-0-0193a0c2d6f87c0a9d3b5e1f2a4c6e80.avro"), None);
        // And when: within a minute of now, for one named a moment ago.
        let written = super::manifest_time_ms(&format!("s3://b/t/{}", super::manifest_name(&tag, Some("a")))).unwrap();
        assert!((super::now_ms() - written).abs() < 60_000, "{written}");
        assert_eq!(super::manifest_time_ms("s3://b/t/metadata/0193a0c2d6f87c0a9d3b5e1f2a4c6e80-a-m0.avro"), Some(0x0193a0c2d6f8));
        assert_eq!(super::manifest_time_ms("s3://b/t/metadata/snap-1-0-0193a0c2d6f87c0a9d3b5e1f2a4c6e80.avro"), None);
        assert_eq!(super::manifest_time_ms("s3://b/t/metadata/0193a0c2d6f84c0a9d3b5e1f2a4c6e80-m0.avro"), None);
        assert_eq!(super::writer_name(" ip-10.0/1 "), Some("ip-10.0_1".to_string()));
        assert_eq!(super::writer_name("  "), None);
    }

    use std::collections::BTreeSet;

    use super::*;
    use crate::catalog::Fate;
    use crate::sink::SinkSpec;

    /// A store that answers a write made only where no object has the name
    /// as `says`: with the 501 of a store that has no such write, with the
    /// client's own word for that, or with a refusal for having too much.
    /// Or, where it says `turns`, a store that pushes back: every put,
    /// and every upload in parts as it is begun, is a while in the store;
    /// the first nine are refused and the rest go through.
    #[derive(Debug)]
    struct Unconditional(Arc<dyn ObjectStore>, &'static str, Arc<Turns>);

    /// What a store that pushes back has counted: the requests it has
    /// answered, those in it now, and the most that were in it at once
    /// among those that came after the first six, which come together,
    /// and while it still refused.
    #[derive(Debug, Default)]
    struct Turns {
        answered: std::sync::atomic::AtomicU64,
        now: std::sync::atomic::AtomicU64,
        most: std::sync::atomic::AtomicU64,
    }

    impl Unconditional {
        async fn turn(&self) -> object_store::Result<()> {
            use std::sync::atomic::Ordering::SeqCst;
            let (answered, now) = (self.2.answered.load(SeqCst), self.2.now.fetch_add(1, SeqCst) + 1);
            if (6..9).contains(&answered) {
                self.2.most.fetch_max(now, SeqCst);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            self.2.now.fetch_sub(1, SeqCst);
            match self.2.answered.fetch_add(1, SeqCst) {
                0..=8 => Err(object_store::Error::Generic { store: crate::faults::STORE, source: "the store has too much to do".into() }),
                _ => Ok(()),
            }
        }
    }

    impl std::fmt::Display for Unconditional {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "unconditional({})", self.0)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Unconditional {
        async fn put_opts(&self, location: &StorePath, payload: PutPayload, opts: PutOptions) -> object_store::Result<object_store::PutResult> {
            if self.1 == "turns" {
                self.turn().await?;
                return self.0.put_opts(location, payload, opts).await;
            }
            if !matches!(opts.mode, PutMode::Create) {
                return self.0.put_opts(location, payload, opts).await;
            }
            let gave_up = |status: &str| object_store::Error::Generic {
                store: "S3",
                source: format!("Error performing PUT {location} in 3.1s, after 6 retries, max_retries: 6, retry_timeout: 120s  - Server returned non-2xx status code: {status}").into(),
            };
            Err(match self.1 {
                "501" => gave_up("501 Not Implemented: <Error><Code>NotImplemented</Code></Error>"),
                "own" => object_store::Error::NotImplemented { operation: "a put with a condition".into(), implementer: "Unconditional".into() },
                _ => gave_up("503 Service Unavailable: <Error><Code>SlowDown</Code></Error>"),
            })
        }

        async fn put_multipart_opts(&self, location: &StorePath, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            if self.1 == "turns" {
                self.turn().await?;
            }
            self.0.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &StorePath, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            self.0.get_opts(location, options).await
        }

        fn delete_stream(&self, locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
            self.0.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&StorePath>) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.0.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> object_store::Result<object_store::ListResult> {
            self.0.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &StorePath, to: &StorePath, options: object_store::CopyOptions) -> object_store::Result<()> {
            self.0.copy_opts(from, to, options).await
        }
    }

    /// A table kept by its own directory is not made in a store that says
    /// it has no write made only where no object has the name, and what
    /// ends the program says so, and what to do, before what the store
    /// said. Any other failure of that write is said as it was.
    #[tokio::test]
    async fn a_store_that_says_it_has_no_conditional_write_is_said_to_have_none() {
        let made = |says: &'static str| async move {
            let store = Store { store: Arc::new(Unconditional(Arc::new(object_store::memory::InMemory::new()), says, Arc::default())), prefix: String::new(), url: format!("memory:///unconditional-{says}"), pointer: None, again: None };
            let failed = Table::open_or_create(store, TableOptions::default()).await.err().expect("a table made without the write that makes it");
            format!("{failed:#}")
        };
        for (says, with) in [("501", "501 Not Implemented"), ("own", "a put with a condition")] {
            let said = made(says).await;
            assert!(said.starts_with("the store says it has no write that is made only where no object has the name yet (`If-None-Match: *`)."), "{said}");
            assert!(said.contains("keep the table in a catalog (SIGLAKE_CATALOG)") && said.contains(": put ") && said.to_lowercase().contains(&with.to_lowercase()), "{said}");
        }
        let said = made("503").await;
        assert!(said.starts_with("put ") && said.contains("503 Service Unavailable") && !said.contains("no write"), "{said}");

        // Of a table that is there, at a commit: the version is not put,
        // and what the commit fails with says the same. The commit does
        // not end for it: it is tried again, as after any failure.
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let over = |store: Arc<dyn ObjectStore>| Store { store, prefix: String::new(), url: "memory:///unconditional-later".to_string(), pointer: None, again: None };
        Table::open_or_create(over(inner.clone()), TableOptions::default()).await.unwrap();
        let later = over(Arc::new(Unconditional(inner, "501", Arc::default())));
        let said = format!("{:#}", put_version(&later, None, 2, b"{}".to_vec(), &mut Unanswered::default(), None).await.err().expect("a version put without the write that puts it"));
        assert!(said.starts_with("the store says it has no write that is made only where no object has the name yet (`If-None-Match: *`).") && said.contains("501 Not Implemented"), "{said}");
        let mut table = Table::open(later, TableOptions::default()).await.unwrap().expect("the table made before");
        tokio::time::pause();
        let tried = tokio::time::timeout(Duration::from_secs(5), table.append(&[file(1)], None)).await;
        assert!(tried.is_err(), "a commit ended in a store with no write to commit by");
    }

    /// What a table writes of itself goes to a store that pushes back in
    /// its turn among the uploads to that store, one at a time: a
    /// manifest, and one large enough to go in parts.
    #[tokio::test(start_paused = true)]
    async fn what_a_table_writes_of_itself_takes_its_turn_in_a_store_that_pushes_back() {
        use std::sync::atomic::Ordering::SeqCst;
        for large in [false, true] {
            let (inner, turns): (Arc<dyn ObjectStore>, Arc<Turns>) = (Arc::new(object_store::memory::InMemory::new()), Arc::default());
            let store = Store { store: Arc::new(Unconditional(inner.clone(), "turns", turns.clone())), prefix: String::new(), url: format!("memory:///turns-{large}"), pointer: None, again: None };
            let body = Bytes::from(vec![7u8; if large { (32 << 20) + 1 } else { 1024 }]);
            let key = |n: usize| StorePath::from(format!("metadata/m{n}.avro"));
            // Six at once, each refused; then each tried again, of which
            // the store refuses three more.
            let puts = (0..6).map(|n| {
                let (store, body) = (store.clone(), body.clone());
                async move {
                    match large {
                        true => put_large_retry(&store, &key(n), body).await,
                        false => put_retry(&store, &key(n), body.to_vec()).await,
                    }
                }
            });
            futures_util::future::join_all(puts).await;
            assert_eq!((turns.answered.load(SeqCst), turns.most.load(SeqCst)), (15, 1), "in parts: {large}");
            for n in 0..6 {
                assert_eq!(inner.get(&key(n)).await.unwrap().bytes().await.unwrap().len(), body.len());
            }
        }
    }

    #[test]
    fn a_retention_that_cannot_be_read_keeps_every_row() {
        let doc = |value: &str| json!({"properties": {RETENTION_PROPERTY: value}});
        assert_eq!(Retention::of(&json!({"properties": {}})), Retention::Unsaid);
        assert_eq!(Retention::of(&doc("172800")), Retention::For(Duration::from_secs(172_800)));
        assert_eq!(Retention::of(&doc("0")), Retention::Forever);
        assert_eq!(Retention::of(&doc("30d")), Retention::Forever);
        assert_eq!(Retention::of(&doc("-5")), Retention::Forever);
        assert_eq!((Retention::Unsaid.seconds(), Retention::Forever.seconds(), Retention::For(Duration::from_secs(60)).seconds()), (None, Some(0), Some(60)));
    }

    /// That file as a list gives it.
    fn live(f: &DataFile) -> LiveFile {
        LiveFile { path: f.path.clone(), rows: f.rows, size: f.size, min_ts_ns: f.min_ts_ns, max_ts_ns: f.max_ts_ns, sorted: f.sorted, day: f.day, index: f.index.clone() }
    }

    fn file(n: u64) -> DataFile {
        DataFile {
            path: format!("file:///tmp/t/data/f{n}.parquet"),
            size: 1000 + n,
            rows: 10 * n,
            min_ts_ns: 1_700_000_000_000_000_123,
            max_ts_ns: 1_700_000_001_000_000_456,
            sorted: true,
            day: None,
            stats: None,
            index: None,
            index_blob: None,
        }
    }

    /// The aggregates of `file(n)`: all of its rows in one hour, from one service.
    pub(crate) fn delta(n: u64, service: &str) -> TableAggregates {
        use crate::index::{ColumnCounts, FileSummary, HOUR_NS};
        let hour = 472_222 * HOUR_NS;
        let counts = ColumnCounts { values: [(service.to_string(), 10 * n)].into(), nulls: 0 };
        TableAggregates::from_file(&FileSummary {
            rows: 10 * n,
            minutes: [(hour, 10 * n)].into(),
            groups: [("service_name".to_string(), [(hour, counts)].into())].into(),
            overflowed: Vec::new(),
        })
    }

    #[test]
    fn the_traces_schema_names_its_lists_and_their_structs() {
        let schema = schema_json(Shape::Traces);
        let fields = schema["fields"].as_array().unwrap();
        assert_eq!(fields.len(), 35);
        assert_eq!(fields[0], json!({"id": 1, "name": "timestamp", "required": true, "type": "timestamptz"}));
        let named = |name: &str| fields.iter().find(|f| f["name"] == name).unwrap();
        // The maps of typed values, each with the type of its values.
        assert_eq!(
            named("span_attributes_int"),
            &json!({"id": 49, "name": "span_attributes_int", "required": false, "type": {"type": "map", "key-id": 50, "key": "string", "value-id": 51, "value": "long", "value-required": false}})
        );
        assert_eq!(named("resource_attributes_double")["type"], json!({"type": "map", "key-id": 62, "key": "string", "value-id": 63, "value": "double", "value-required": false}));
        assert_eq!(named("scope_attributes_bool")["type"], json!({"type": "map", "key-id": 74, "key": "string", "value-id": 75, "value": "boolean", "value-required": false}));
        assert_eq!(named("span_name"), &json!({"id": 10, "name": "span_name", "required": true, "type": "string"}));
        assert_eq!(named("parent_span_id"), &json!({"id": 7, "name": "parent_span_id", "required": false, "type": "fixed[8]"}));
        let events = named("events");
        assert_eq!((&events["id"], &events["required"]), (&json!(29), &json!(true)));
        assert_eq!((&events["type"]["type"], &events["type"]["element-id"], &events["type"]["element-required"]), (&json!("list"), &json!(30), &json!(true)));
        assert_eq!(events["type"]["element"]["type"], json!("struct"));
        let of = events["type"]["element"]["fields"].as_array().unwrap();
        assert_eq!(of[0], json!({"id": 31, "name": "time_ns", "required": true, "type": "long"}));
        assert_eq!(of[2]["type"], json!({"type": "map", "key-id": 34, "key": "string", "value-id": 35, "value": "string", "value-required": false}));
        let links = named("links")["type"]["element"]["fields"].as_array().unwrap();
        assert_eq!(links[0], json!({"id": 40, "name": "trace_id", "required": false, "type": "fixed[16]"}));
        assert_eq!(links.len(), 6);
        assert_eq!(last_column_id(Shape::Traces), 75);
        assert_eq!(last_column_id(Shape::Metrics), 84);
        // A table made before attribute values kept their types is known
        // for what it is, and no other set of columns is.
        for shape in [Shape::Otel, Shape::Traces, Shape::Metrics] {
            let made = columns(&schema_json(shape));
            let before = before_types(made.clone());
            assert_eq!(before.len() + 9, made.len(), "{shape}");
            assert!(columns_are(shape, &made) && columns_are(shape, &before) && !columns_are(shape, &made[1..]) && !columns_are(shape, &before[..before.len() - 1]), "{shape}");
        }
        assert_eq!(Shape::Traces.timestamp_field_ids(), (1, 2));
        assert_eq!(Shape::Traces.text_column(), ("span_name", 10));
    }

    #[test]
    fn schema_matches_the_arrow_schema() {
        let schema = schema_json(Shape::Otel);
        let fields = schema["fields"].as_array().unwrap();
        assert_eq!(fields.len(), Shape::Otel.schema().fields().len());
        assert_eq!(fields[0], json!({"id": 1, "name": "timestamp", "required": true, "type": "timestamptz"}));
        assert_eq!(fields[3]["type"], json!("fixed[16]"));
        assert_eq!(fields[3]["required"], json!(false));
        assert_eq!(fields[11]["type"]["key-id"], json!(13));
        assert_eq!(last_column_id(Shape::Otel), 51);
    }

    #[test]
    fn schemas_are_valid_json() {
        for schema in [
            MANIFEST_ENTRY_SCHEMA,
            MANIFEST_ENTRY_SCHEMA_INDEXED,
            MANIFEST_ENTRY_SCHEMA_INDEXED_BEFORE_TAIL,
            MANIFEST_ENTRY_SCHEMA_DAY,
            MANIFEST_ENTRY_SCHEMA_DAY_INDEXED,
            MANIFEST_ENTRY_SCHEMA_DAY_INDEXED_BEFORE_TAIL,
            MANIFEST_FILE_SCHEMA,
        ] {
            let parsed: Value = serde_json::from_str(schema).unwrap();
            assert_eq!(parsed["type"], json!("record"));
        }
    }

    #[test]
    fn snapshots_long_superseded_leave_the_metadata() {
        let line = |n: i64| json!({"snapshot-id": n, "timestamp-ms": 100 * n});
        let doc = json!({
            "current-snapshot-id": 3,
            "last-updated-ms": 400,
            "snapshots": [line(1), line(2), line(3)],
            "snapshot-log": [line(1), line(2), line(3)],
            "metadata-log": [
                {"timestamp-ms": 100, "metadata-file": "v1"},
                {"timestamp-ms": 200, "metadata-file": "v2"},
                {"timestamp-ms": 300, "metadata-file": "v3"},
            ],
        });
        let ids = |doc: &Value, key: &str| -> Vec<i64> { doc[key].as_array().unwrap().iter().map(|s| s["snapshot-id"].as_i64().unwrap()).collect() };
        let files = |doc: &Value| -> Vec<String> { doc["metadata-log"].as_array().unwrap().iter().map(|m| m["metadata-file"].as_str().unwrap().to_string()).collect() };

        // Snapshot 1 was superseded at 200 and snapshot 2 at 300.
        let mut none = doc.clone();
        assert_eq!(drop_superseded(&mut none, 200), 0);
        assert_eq!(ids(&none, "snapshots"), [1, 2, 3]);
        let mut one = doc.clone();
        assert_eq!(drop_superseded(&mut one, 250), 1);
        assert_eq!((ids(&one, "snapshots"), ids(&one, "snapshot-log")), (vec![2, 3], vec![2, 3]));
        assert_eq!(files(&one), ["v2", "v3"]);
        // The current snapshot stays whatever its age.
        let mut all = doc.clone();
        assert_eq!(drop_superseded(&mut all, 1000), 2);
        assert_eq!(ids(&all, "snapshots"), [3]);
        assert!(files(&all).is_empty());
    }

    #[test]
    fn manifest_list_round_trips() {
        let refs = vec![
            ManifestRef {
                path: "s3://b/t/metadata/a-m0.avro".into(),
                length: 4321,
                sequence_number: 7,
                min_sequence_number: 7,
                added_snapshot_id: 99,
                added_files: 3,
                existing_files: 0,
                deleted_files: 0,
                added_rows: 3000,
                existing_rows: 0,
                deleted_rows: 0,
                days: None,
            };
            3
        ];
        let bytes = encode_manifest_list(99, Some(98), 7, &refs);
        assert_eq!(decode_manifest_list(&bytes).unwrap(), refs);
        // A table divided by day: each manifest says which days it holds.
        let mut refs = refs;
        refs[1].days = Some((20_354, 20_356));
        refs[2].days = Some((-3, -3));
        let bytes = encode_manifest_list(99, Some(98), 7, &refs);
        assert_eq!(decode_manifest_list(&bytes).unwrap(), refs);
        assert!(decode_manifest_list(&encode_manifest_list(1, None, 1, &[])).unwrap().is_empty());
    }

    #[test]
    fn manifest_has_one_record_per_file() {
        let bytes = encode_manifest(5, &[file(1), file(2)], Shape::Otel, Partition::None);
        let parsed = read_container(&bytes).unwrap();
        assert_eq!(parsed.meta_str("format-version"), Some("2"));
        assert_eq!(parsed.blocks.iter().map(|b| b.0).sum::<usize>(), 2);
        // Decode the first entry far enough to check the fixed fields.
        let mut d = Decoder::new(parsed.blocks[0].1);
        assert_eq!(d.int().unwrap(), 1);
        assert_eq!(d.opt_long().unwrap(), Some(5));
        assert_eq!(d.opt_long().unwrap(), None);
        assert_eq!(d.opt_long().unwrap(), None);
        assert_eq!(d.int().unwrap(), 0);
        assert_eq!(d.string().unwrap(), "file:///tmp/t/data/f1.parquet");
        assert_eq!(d.string().unwrap(), "PARQUET");
        assert_eq!(d.long().unwrap(), 10);
        assert_eq!(d.long().unwrap(), 1001);
        assert_eq!(parsed.meta_str("avro.schema"), Some(MANIFEST_ENTRY_SCHEMA));
    }

    #[test]
    fn manifest_records_each_file_and_its_index() {
        let mut indexed = file(1);
        indexed.index = Some(IndexFile { path: "file:///tmp/t/index/f1.puffin".into(), size: 77, tail: 0 });
        // Without the length of the index's end, the two fields alone.
        let before = encode_manifest(5, &[indexed.clone(), file(2)], Shape::Otel, Partition::None);
        assert_eq!(read_container(&before).unwrap().meta_str("avro.schema"), Some(MANIFEST_ENTRY_SCHEMA_INDEXED_BEFORE_TAIL));
        let schema: Value = serde_json::from_str(MANIFEST_ENTRY_SCHEMA_INDEXED_BEFORE_TAIL).unwrap();
        let fields = schema["fields"][4]["type"]["fields"].as_array().unwrap();
        assert_eq!(fields[fields.len() - 2]["name"], json!("siglake_index_file"));
        assert_eq!(fields[fields.len() - 1]["field-id"], json!(20002));
        let read = decode_manifest(&before, Shape::Otel).unwrap();
        assert_eq!((read[0].index.clone(), read[1].index.clone()), (indexed.index.clone(), None));

        indexed.index = Some(IndexFile { path: "file:///tmp/t/index/f1.puffin".into(), size: 77, tail: 33 });
        let bytes = encode_manifest(5, &[indexed.clone(), file(2)], Shape::Otel, Partition::None);
        let parsed = read_container(&bytes).unwrap();
        assert_eq!(parsed.meta_str("avro.schema"), Some(MANIFEST_ENTRY_SCHEMA_INDEXED));
        let schema: Value = serde_json::from_str(MANIFEST_ENTRY_SCHEMA_INDEXED).unwrap();
        let fields = schema["fields"][4]["type"]["fields"].as_array().unwrap();
        assert_eq!(fields[fields.len() - 3]["name"], json!("siglake_index_file"));
        assert_eq!(fields[fields.len() - 1]["field-id"], json!(20003));
        let read = decode_manifest(&bytes, Shape::Otel).unwrap();
        assert_eq!((read[0].index.clone(), read[1].index.clone()), (indexed.index.clone(), None));

        // Walk both entries to the end: the new fields are the last three.
        let mut d = Decoder::new(parsed.blocks[0].1);
        let mut seen = Vec::new();
        for _ in 0..2 {
            assert_eq!(d.int().unwrap(), 1);
            let _ = (d.opt_long().unwrap(), d.opt_long().unwrap(), d.opt_long().unwrap());
            assert_eq!(d.int().unwrap(), 0);
            let path = d.string().unwrap().to_string();
            assert_eq!(d.string().unwrap(), "PARQUET");
            let _ = (d.long().unwrap(), d.long().unwrap());
            for _ in 0..4 {
                assert!(!d.is_some().unwrap(), "column sizes and counts are not written");
            }
            for _ in 0..2 {
                assert!(d.is_some().unwrap());
                assert_eq!(d.block_len().unwrap(), 2);
                for _ in 0..2 {
                    let _ = (d.int().unwrap(), d.bytes().unwrap());
                }
                assert_eq!(d.block_len().unwrap(), 0);
            }
            for _ in 0..3 {
                assert!(!d.is_some().unwrap(), "key metadata, split offsets, equality ids");
            }
            assert!(d.is_some().unwrap());
            assert_eq!(d.int().unwrap(), SORTED_ORDER_ID);
            let index = if d.is_some().unwrap() { Some((d.string().unwrap().to_string(), d.opt_long().unwrap())) } else { None };
            if index.is_none() {
                assert_eq!(d.opt_long().unwrap(), None);
            }
            let tail = d.opt_long().unwrap();
            seen.push((path, index, tail));
        }
        assert!(d.is_empty());
        assert_eq!((&seen[0].1, seen[0].2), (&Some(("file:///tmp/t/index/f1.puffin".to_string(), Some(77))), Some(33)));
        assert_eq!(seen[1], ("file:///tmp/t/data/f2.parquet".to_string(), None, None));
    }

    #[test]
    fn a_manifest_reads_back_as_the_files_it_was_written_from() {
        let stats = ColumnStats { sizes: vec![(1, 40), (10, 4000)], values: vec![(1, 10), (10, 10)], nulls: vec![(10, 0)], lower: vec![(9, b"api".to_vec())], upper: vec![(9, b"web".to_vec())] };
        let mut indexed = DataFile { stats: Some(stats), ..file(1) };
        indexed.index = Some(IndexFile { path: "file:///tmp/t/index/f1.puffin".into(), size: 77, tail: 0 });
        for partition in [Partition::None, Partition::Day] {
            let day = (partition == Partition::Day).then_some(20_354);
            for files in [vec![file(3), file(2)], vec![indexed.clone(), DataFile { sorted: false, ..file(2) }]] {
                let files: Vec<DataFile> = files.into_iter().map(|f| DataFile { day, ..f }).collect();
                for shape in [Shape::Otel, Shape::Traces, Shape::Metrics] {
                    let bytes = encode_manifest(5, &files, shape, partition);
                    assert_eq!(decode_manifest(&bytes, shape).unwrap(), files.iter().map(live).collect::<Vec<_>>());
                }
            }
        }
        assert!(decode_manifest(&encode_manifest_list(5, None, 1, &[]), Shape::Otel).is_err());
    }

    /// A program that makes a table, or commits to one, and ends: where the
    /// names every commit writes again are put off, as in Google Cloud
    /// Storage, they say the table's last version when the program is done.
    #[test]
    fn a_program_that_commits_and_ends_leaves_the_names_saying_its_last_version() {
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let over: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let named = |over: &Arc<dyn object_store::ObjectStore>| {
            let store = Store::putting_off(over.clone());
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async move {
                let hint = read_hint(&store).await.unwrap();
                let list = get(&store, &current_list_key(&store)).await.unwrap().as_deref().and_then(list_version);
                (hint, list)
            })
        };
        let store = Store::putting_off(over.clone());
        crate::sink::one_shot(async { Table::open_or_create(store, TableOptions::default()).await.unwrap().version() }).unwrap();
        assert_eq!(named(&over), (Some(1), Some(1)));
        // Another program, on the table as it is.
        let store = Store::putting_off(over.clone());
        let version = crate::sink::one_shot(async {
            let mut table = Table::open_or_create(store, TableOptions::default()).await.unwrap();
            table.append(&[file(1), file(2)], None).await.unwrap();
            table.append(&[file(3)], None).await.unwrap();
            table.version()
        })
        .unwrap();
        assert_eq!(named(&over), (Some(version), Some(version)));
    }

    /// The two names every commit writes again, where their writes are put
    /// off and go on a condition, as in Google Cloud Storage: with two
    /// programs committing to one table, and a third that writes them as
    /// S3's are written and says nothing on the object, neither name goes
    /// back, and both say the newest version when the programs have done.
    /// What a table that was here before left under a name is written over.
    #[test]
    fn two_programs_commits_leave_the_fixed_names_at_the_newest_version() {
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let over: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            let plain = Store { again: None, ..Store::putting_off(over.clone()) };
            let names = || async {
                let hint = read_hint(&plain).await.unwrap();
                let list = get(&plain, &current_list_key(&plain)).await.unwrap().as_deref().and_then(list_version);
                (hint, list)
            };
            // Left by a table that is gone: a hint of its five-hundredth version, with nothing on the object to say whose.
            over.put(&plain.key("metadata/version-hint.text"), PutPayload::from(Bytes::from_static(b"500"))).await.unwrap();
            let mut a = Table::open_or_create(Store::putting_off(over.clone()), TableOptions::default()).await.unwrap();
            crate::sink::rewrites_settled().await;
            assert_eq!(names().await, (Some(1), Some(1)));
            let mut b = Table::open_or_create(Store::putting_off(over.clone()), TableOptions::default()).await.unwrap();
            let mut newest = (1, 1);
            for n in 0..12u64 {
                let table = if n % 3 == 2 { &mut b } else { &mut a };
                table.append(&[file(n + 1)], None).await.unwrap();
                // At every pace: two commits at once, then one after as long as a name's time, and so on.
                tokio::time::sleep(Duration::from_millis(n % 4 * 70)).await;
                let (hint, list) = names().await;
                let now = (hint.unwrap(), list.unwrap());
                assert!(now.0 >= newest.0 && now.1 >= newest.1, "{now:?} after {newest:?}");
                newest = now;
            }
            crate::sink::rewrites_settled().await;
            let version = a.version().max(b.version());
            assert_eq!((version, names().await), (13, (Some(13), Some(13))));
            // A program that writes the names as any object: its list says nothing on the object, and is read by its bytes.
            let mut c = Table::open_or_create(plain.clone(), TableOptions::default()).await.unwrap();
            c.append(&[file(20)], None).await.unwrap();
            assert_eq!(names().await, (Some(14), Some(14)));
            // The table has that version: the one, behind, leaves it when it
            // writes its own list again. Made to ask what is there, it reads
            // the list's bytes, which say nothing on the object, and asks the
            // table whether it has that version.
            let behind = if a.version() < b.version() { &mut a } else { &mut b };
            assert!(behind.version() < 14);
            let before = crate::sink::rewrites_counted();
            behind.store.look_again(&current_list_key(&plain)).await;
            assert!(behind.put_file_list().await.unwrap() > 0);
            crate::sink::rewrites_settled().await;
            let counted = crate::sink::rewrites_counted();
            assert_eq!((counted.gets - before.gets, counted.asked_of_the_table - before.asked_of_the_table, counted.puts - before.puts), (1, 1, 0));
            assert!(counted.get_bytes > before.get_bytes);
            assert_eq!(names().await, (Some(14), Some(14)));
            // And its next commit is written over it.
            a.append(&[file(21)], None).await.unwrap();
            crate::sink::rewrites_settled().await;
            assert_eq!((a.version(), names().await), (15, (Some(15), Some(15))));
        });
    }

    /// A table that is closed sees that the file list under the fixed name
    /// is its newest version's, and writes it again where it is not. Where
    /// the name was taken away or written over behind the handle's back,
    /// on no condition, the handle's own word that it wrote this version
    /// is not gone by: the list is really sent.
    #[test]
    fn a_list_found_missing_or_behind_at_close_is_really_written_again() {
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let over: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            let store = Store::putting_off(over.clone());
            let plain = Store { again: None, ..store.clone() };
            let key = current_list_key(&plain);
            let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            table.append(&[file(1)], None).await.unwrap();
            crate::sink::rewrites_settled().await;
            let says = || async { get(&plain, &key).await.unwrap().as_deref().and_then(list_version) };
            assert_eq!(says().await, Some(2));
            assert!(!table.republish().await.unwrap());
            // Taken away.
            over.delete(&key).await.unwrap();
            assert!(table.republish().await.unwrap());
            crate::sink::rewrites_settled().await;
            assert_eq!(says().await, Some(2));
            // Written over with the first version's list.
            let earlier = get(&plain, &file_list_key(&plain, 1)).await.unwrap().unwrap();
            over.put(&key, PutPayload::from(earlier)).await.unwrap();
            assert_eq!(says().await, Some(1));
            assert!(table.republish().await.unwrap());
            crate::sink::rewrites_settled().await;
            assert_eq!(says().await, Some(2));
            assert!(!table.republish().await.unwrap());
            // A version with no list: a name that says so is as it should be, and is made to say so again where it is gone.
            table.lists_up_to(0);
            table.append(&[file(2)], None).await.unwrap();
            crate::sink::rewrites_settled().await;
            assert!(get(&plain, &key).await.unwrap().is_some_and(|bytes| no_list(&bytes)));
            assert!(!table.republish().await.unwrap());
            over.delete(&key).await.unwrap();
            assert!(table.republish().await.unwrap());
            crate::sink::rewrites_settled().await;
            assert!(get(&plain, &key).await.unwrap().is_some_and(|bytes| no_list(&bytes)));
        });
    }

    /// A version that has no file list, in Google Cloud Storage: the fixed
    /// name says so in a writing of no bytes. A reader that finds it reads
    /// the table by its hint, as where the name is not there, and finds
    /// every file of the table: never a table of none. When the table
    /// holds few enough again, its list is written over that.
    #[test]
    fn a_reader_takes_a_name_that_says_no_list_for_no_list_and_never_for_no_files() {
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let over: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            let store = Store::putting_off(over.clone());
            let plain = Store { again: None, ..store.clone() };
            let shape = TableOptions::default().shape;
            let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            for n in 1..=3 {
                table.append(&[file(n)], None).await.unwrap();
            }
            crate::sink::rewrites_settled().await;
            let (listed, by_hint) = read_snapshot_first(&plain, shape).await.unwrap().unwrap();
            assert_eq!((listed.version, listed.files.len(), listed.listed, by_hint), (4, 3, true, false));
            // The next version has more files than a list is written for.
            table.lists_up_to(3);
            table.append(&[file(4)], None).await.unwrap();
            crate::sink::rewrites_settled().await;
            let name = get(&plain, &current_list_key(&plain)).await.unwrap().unwrap();
            assert!(name.is_empty() && no_list(&name));
            // Which no reading of a list makes a list of.
            assert!(FileList::decode(&name).is_err() && list_version(&name).is_none());
            let (read, by_hint) = read_snapshot_first(&plain, shape).await.unwrap().unwrap();
            assert_eq!((read.version, read.files.len(), read.rows, by_hint), (5, 4, 100, true));
            // A writer that opens the table finds its files too.
            let mut opened = Table::open(Store::putting_off(over.clone()), TableOptions::default()).await.unwrap().unwrap();
            assert_eq!(opened.list_files().await.unwrap().iter().map(|files| files.len()).sum::<usize>(), 4);
            // Fewer again, by the bound: the list is written over the name that said there was none.
            table.lists_up_to(10);
            table.append(&[file(5)], None).await.unwrap();
            crate::sink::rewrites_settled().await;
            let (read, by_hint) = read_snapshot_first(&plain, shape).await.unwrap().unwrap();
            assert_eq!((read.version, read.files.len(), read.listed, by_hint), (6, 5, true, false));
        });
    }

    /// In S3 and in a directory a close does with the list's name what
    /// 1.0.0 does. A table with more files than a list is written for
    /// has no such name there: the close finds none, writes the hint
    /// again, which another writer's may have come after, and says that
    /// it wrote. And a manifest that cannot be read does not fail it:
    /// what the writing could not do is said, and the close goes on.
    #[tokio::test(flavor = "current_thread")]
    async fn a_close_in_a_directory_does_with_the_names_as_it_did_in_the_first_release() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        assert!(store.again.is_none());
        let key = current_list_key(&store);
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.lists_up_to(1);
        table.append(&[file(1), file(2)], None).await.unwrap();
        assert!(get(&store, &key).await.unwrap().is_none());
        assert_eq!(read_hint(&store).await.unwrap(), Some(2));
        // Another writer's hint came after this one's, of the version before.
        write_hint(&store, 1, None).await;
        assert_eq!(read_hint(&store).await.unwrap(), Some(1));
        assert!(table.republish().await.unwrap());
        assert_eq!(read_hint(&store).await.unwrap(), Some(2));
        assert!(get(&store, &key).await.unwrap().is_none());
        // The same of a table whose manifest cannot be read.
        let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        opened.lists_up_to(1);
        let manifest = opened.manifests()[0].path.clone();
        let at = match manifest.strip_prefix("file://") {
            Some(path) => std::path::PathBuf::from(path),
            None => dir.join(&manifest),
        };
        std::fs::remove_file(&at).unwrap();
        write_hint(&store, 1, None).await;
        assert!(opened.republish().await.unwrap());
        assert_eq!(read_hint(&store).await.unwrap(), Some(2));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A close that comes straight after a commit finds the list's name
    /// as the commit before left it: this handle's own write of it was
    /// put off, too soon after the last, and is still to go. The name is
    /// not taken to be behind for that, nor written a second time.
    #[test]
    fn a_close_does_not_write_again_what_its_own_handle_is_still_to_send() {
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let over: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            let store = Store::putting_off(over.clone());
            let plain = Store { again: None, ..store.clone() };
            let key = current_list_key(&plain);
            let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            crate::sink::rewrites_settled().await;
            let says = || async { get(&plain, &key).await.unwrap().as_deref().and_then(list_version) };
            assert_eq!(says().await, Some(1));
            table.append(&[file(1)], None).await.unwrap();
            assert_eq!(says().await, Some(1));
            let before = crate::sink::rewrites_counted();
            assert!(!table.republish().await.unwrap());
            assert_eq!(crate::sink::rewrites_counted(), before);
            crate::sink::rewrites_settled().await;
            assert_eq!(says().await, Some(2));
            assert!(!table.republish().await.unwrap());
        });
    }

    /// Where a close writes the list's name again it writes the hint
    /// too, and neither on this handle's word that it has written the
    /// version: here both were put back to the first version's behind
    /// the handle, as a program that writes on no condition leaves them.
    /// And the keeper, raising a hint it has read as gone, asks what is
    /// there likewise.
    #[test]
    fn a_hint_put_back_or_taken_away_behind_the_handle_is_really_written_again() {
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let over: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            let store = Store::putting_off(over.clone());
            let plain = Store { again: None, ..store.clone() };
            let (list, hint) = (current_list_key(&plain), hint_key(&plain));
            let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            table.append(&[file(1)], None).await.unwrap();
            crate::sink::rewrites_settled().await;
            assert_eq!(read_hint(&plain).await.unwrap(), Some(2));
            // Taken away, and raised by the keeper with the same handle,
            // which has met no other writing the name and would say it
            // holds what this handle wrote.
            over.delete(&hint).await.unwrap();
            raise_hint(&store, 2).await.unwrap();
            crate::sink::rewrites_settled().await;
            assert_eq!(read_hint(&plain).await.unwrap(), Some(2));
            // Both put back, and the table closed.
            let earlier = get(&plain, &file_list_key(&plain, 1)).await.unwrap().unwrap();
            over.put(&list, PutPayload::from(earlier)).await.unwrap();
            over.put(&hint, PutPayload::from(Bytes::from_static(b"1"))).await.unwrap();
            assert!(table.republish().await.unwrap());
            crate::sink::rewrites_settled().await;
            assert_eq!(read_hint(&plain).await.unwrap(), Some(2));
            assert_eq!(get(&plain, &list).await.unwrap().as_deref().and_then(list_version), Some(2));
        });
    }

    /// Where the list's name is written as Google Cloud Storage's is, and
    /// says that its version has no list, a close counts the table's
    /// files to know whether that is so. Where they cannot be counted
    /// the name is written again and the close goes on: it does not fail.
    #[test]
    fn a_close_that_cannot_count_the_files_writes_the_names_again() {
        use futures_util::TryStreamExt;
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let over: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            let store = Store::putting_off(over.clone());
            let plain = Store { again: None, ..store.clone() };
            let key = current_list_key(&plain);
            let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            table.lists_up_to(0);
            table.append(&[file(1)], None).await.unwrap();
            crate::sink::rewrites_settled().await;
            assert!(get(&plain, &key).await.unwrap().is_some_and(|bytes| no_list(&bytes)));
            assert!(!table.republish().await.unwrap());
            let mut opened = Table::open(Store::putting_off(over.clone()), TableOptions::default()).await.unwrap().unwrap();
            opened.lists_up_to(0);
            let manifest = opened.manifests()[0].path.clone();
            let every: Vec<object_store::path::Path> = over.list(None).map_ok(|object| object.location).try_collect().await.unwrap();
            let at = every.iter().find(|at| manifest.ends_with(at.as_ref())).expect("the manifest's object");
            over.delete(at).await.unwrap();
            assert!(opened.republish().await.unwrap());
            crate::sink::rewrites_settled().await;
            assert!(get(&plain, &key).await.unwrap().is_some_and(|bytes| no_list(&bytes)));
            assert_eq!(read_hint(&plain).await.unwrap(), Some(2));
        });
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_table_names_its_term_packs_and_a_reader_is_told() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.append(&[file(1), file(2)], None).await.unwrap();
        assert!(table.term_packs().is_empty());
        assert!(read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().packs.is_empty());

        // Naming a pack is a version of its own with the same snapshot.
        let packs = vec![PackRef { path: "index/pack-1.ktp".to_string(), size: 1234, tail: 0, tally: None, least: 0 }];
        let before = (table.version(), read_snapshot(&store, Shape::Otel).await.unwrap().unwrap());
        let outcome = table.set_term_packs(&packs).await.unwrap().expect("a commit");
        assert_eq!((outcome.version, table.version(), outcome.snapshot_id), (before.0 + 1, before.0 + 1, before.1.snapshot_id));
        assert_eq!(table.term_packs(), packs);
        assert!(table.set_term_packs(&packs).await.unwrap().is_none(), "named already");

        // A reader is told by the file list, and by the metadata without it.
        let named = vec![PackRef { path: store.url_for("index/pack-1.ktp"), size: 1234, tail: 0, tally: None, least: 0 }];
        let listed = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert!(listed.listed);
        assert_eq!((listed.version, listed.rows, listed.files.len(), &listed.packs), (table.version(), before.1.rows, 2, &named));
        let walked = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
        assert!(!walked.listed);
        assert_eq!((walked.version, &walked.packs), (table.version(), &named));

        // Upkeep keeps what a version names: the pack is one such object.
        let refs = version_refs(&store, Shape::Otel, table.version(), true).await.unwrap().unwrap();
        assert_eq!(refs.objects.get("index/pack-1.ktp"), Some(&(RefKind::Index, 1234)));
        let refs = version_refs(&store, Shape::Otel, before.0, true).await.unwrap().unwrap();
        assert!(!refs.objects.contains_key("index/pack-1.ktp"));

        // A commit after it carries the packs along; taking them away is
        // another version.
        table.append(&[file(3)], None).await.unwrap();
        assert_eq!(read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().packs, named);
        assert!(table.set_term_packs(&[]).await.unwrap().is_some());
        assert!(read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().packs.is_empty());

        // A pack that says where its directory and its tally are: a reader
        // is told that too, by either way.
        let whole = PackRef { path: "index/pack-2.ktp".to_string(), size: 5000, tail: 321, tally: Some((4000, 600)), least: 1_000_000 };
        assert!(table.set_term_packs(std::slice::from_ref(&whole)).await.unwrap().is_some());
        assert_eq!(table.term_packs(), [whole.clone()]);
        let told = PackRef { path: store.url_for("index/pack-2.ktp"), ..whole.clone() };
        assert_eq!(read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().packs, [told.clone()]);
        assert_eq!(read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().packs, [told]);
        // As the first packs were named, and as they are now.
        let read: Vec<PackRef> = serde_json::from_str(r#"[["index/pack-1.ktp",1234],{"path":"index/pack-2.ktp","size":5000,"tail":321,"tally":[4000,600],"least":1000000}]"#).unwrap();
        assert_eq!(read, [packs[0].clone(), whole.clone()]);
        assert_eq!(serde_json::to_string(&[packs[0].clone(), whole.clone()]).unwrap(), r#"[{"path":"index/pack-1.ktp","size":1234},{"path":"index/pack-2.ktp","size":5000,"tail":321,"tally":[4000,600],"least":1000000}]"#);
        // One named before packs said which files they were gathered from.
        let read: Vec<PackRef> = serde_json::from_str(r#"[{"path":"index/pack-2.ktp","size":5000,"tail":321,"tally":[4000,600]}]"#).unwrap();
        assert_eq!(read, [PackRef { least: 0, ..whole }]);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_handle_finds_the_newest_version_from_the_hint_and_without_it() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-hint-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=3 {
            table.append(&[file(n)], None).await.unwrap();
        }
        let hint = dir.join("metadata/version-hint.text");
        assert_eq!(std::fs::read_to_string(&hint).unwrap(), "4");
        let opened = |store: Store| async move { Table::open(store, TableOptions::default()).await.unwrap().unwrap().version() };
        assert_eq!(opened(store.clone()).await, 4);
        // A hint that is behind, as a writer leaves one that stopped between
        // its commit and its hint: the versions after it are walked.
        std::fs::write(&hint, "2").unwrap();
        assert_eq!(opened(store.clone()).await, 4);
        // One whose version is gone, with later ones there, and none at
        // all: the table's metadata is listed, as it was before.
        std::fs::write(&hint, "1").unwrap();
        std::fs::remove_file(dir.join("metadata/v1.metadata.json")).unwrap();
        assert_eq!(opened(store.clone()).await, 4);
        std::fs::remove_file(&hint).unwrap();
        assert_eq!(opened(store.clone()).await, 4);
        // One above them all says that the newest is lost.
        std::fs::write(&hint, "5").unwrap();
        let lost = format!("{:#}", Table::open(store.clone(), TableOptions::default()).await.err().unwrap());
        assert!(lost.contains("metadata/v5.metadata.json"), "{lost}");
        // And where there is no table there is none, hint or no hint.
        let nowhere = std::env::temp_dir().join(format!("siglake-iceberg-hint-test-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(nowhere.join("metadata")).unwrap();
        std::fs::write(nowhere.join("metadata/version-hint.text"), "3").unwrap();
        let empty = Store::open(&SinkSpec::Local(nowhere.clone()), "us-west-2").unwrap().unwrap();
        assert!(Table::open(empty, TableOptions::default()).await.unwrap().is_none());
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::remove_dir_all(&nowhere).unwrap();
    }

    /// What a writer leaves that ended between a commit and the two names
    /// every commit writes again, or whose write of them the store put
    /// off: the hint and the list under the fixed name say the version
    /// before. That is a whole version and no mixture of two; whoever
    /// looks after it finds the newest; and a writer that comes to the
    /// table makes the version after the newest, never that one again.
    #[tokio::test(flavor = "current_thread")]
    async fn names_a_commit_behind_show_a_whole_earlier_version_and_lead_to_the_newest() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-behind-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.append(&[file(1)], None).await.unwrap();
        let (hint, current) = (dir.join("metadata/version-hint.text"), dir.join(CURRENT_LIST));
        let (hint_at_2, current_at_2) = (std::fs::read(&hint).unwrap(), std::fs::read(&current).unwrap());
        table.append(&[file(2)], None).await.unwrap();
        assert_eq!(std::fs::read_to_string(&hint).unwrap(), "3");
        // Version 3 is committed, and the two names are as version 2 left them.
        std::fs::write(&hint, &hint_at_2).unwrap();
        std::fs::write(&current, &current_at_2).unwrap();

        // A reader's first read is version 2 as it was committed, and it is
        // told that the version after it has not been looked for.
        let (first, looked) = read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap();
        assert!(!looked && first.listed);
        assert_eq!((first.version, first.rows, first.files.len()), (2, 10, 1));
        assert!(has_version(&store, first.version + 1).await.unwrap());
        // The read that follows that look goes on from the hint to the newest.
        let newest = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((newest.version, newest.rows, newest.files.len()), (3, 30, 2));
        assert!(!has_version(&store, 4).await.unwrap());

        // A second writer opens the table at version 3 and makes version 4.
        let mut second = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!((second.version(), second.total_rows()), (3, 30));
        let made = second.append(&[file(3)], None).await.unwrap();
        assert_eq!((made.version, made.conflicts), (4, 0));
        // The first finds version 4 taken and makes 5, with every file of both.
        let made = table.append(&[file(4)], None).await.unwrap();
        assert_eq!((made.version, made.conflicts), (5, 1));
        let last = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((last.version, last.rows, last.files.len()), (5, 100, 4));
        assert_eq!(std::fs::read_to_string(&hint).unwrap(), "5");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn manifests_are_gathered_entry_for_entry_and_readers_find_the_same_files() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-gather-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let file = |n: u64| DataFile { path: store.url_for(&format!("data/f{n}.parquet")), ..file(n) };
        // Three commits: two plain files; one with its index and what its
        // footer says of a column; and one more plain file.
        let mut indexed = file(4);
        indexed.index = Some(IndexFile { path: store.url_for("index/f4.puffin"), size: 9, tail: 5 });
        indexed.stats = Some(ColumnStats { sizes: vec![(5, 10)], values: vec![(5, 40)], nulls: vec![(5, 0)], lower: vec![(5, b"a".to_vec())], upper: vec![(5, b"z".to_vec())] });
        table.append(&[file(1), file(2)], None).await.unwrap();
        table.append(&[indexed.clone()], None).await.unwrap();
        table.append(&[file(3)], None).await.unwrap();
        let before = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        let sources = table.manifests().to_vec();
        let sorted = |files: &[LiveFile]| -> Vec<LiveFile> {
            let mut files = files.to_vec();
            files.sort_by(|a, b| a.path.cmp(&b.path));
            files
        };
        let stored = |path: &str| {
            let (store, path) = (store.clone(), path.to_string());
            async move { get(&store, &store.key(&inside(&store, &path).unwrap())).await.unwrap().unwrap() }
        };

        // The first two are gathered: one manifest lists their three files,
        // under the snapshot's own sequence number and with the least of
        // theirs.
        let outcome = table.regather(&sources[..2], 10, &|_| false).await.unwrap().unwrap();
        assert_eq!((outcome.version, table.manifests().len(), table.total_rows()), (5, 2, 100));
        let gathered = table.manifests()[0].clone();
        assert!(is_gathered(&gathered.path) && !is_gathered(&table.manifests()[1].path));
        assert_eq!((gathered.added_files, gathered.existing_files, gathered.deleted_files, gathered.existing_rows), (0, 3, 0, 70));
        assert_eq!((gathered.sequence_number, gathered.min_sequence_number), (4, 1));
        // Each entry is under the snapshot and the numbers its file was
        // added with, and is the record its first manifest wrote: as it
        // stands where that manifest had the fields for an index, and with
        // nothing in each of them where it had not.
        let bytes = stored(&gathered.path).await;
        let (fields, entries) = manifest_entries(&read_container(&bytes).unwrap(), Shape::Otel).unwrap();
        let said: Vec<(&str, Option<i64>, Option<i64>, Option<i64>)> = entries.iter().map(|e| (e.file.path.rsplit('/').next().unwrap(), e.snapshot, e.sequence, e.file_sequence)).collect();
        let (first, second) = (Some(sources[0].added_snapshot_id), Some(sources[1].added_snapshot_id));
        assert_eq!(fields, 3);
        assert_eq!(said, [("f1.parquet", first, Some(1), Some(1)), ("f2.parquet", first, Some(1), Some(1)), ("f4.parquet", second, Some(2), Some(2))]);
        let (plain, with_index) = (stored(&sources[0].path).await, stored(&sources[1].path).await);
        let (none, was) = manifest_entries(&read_container(&plain).unwrap(), Shape::Otel).unwrap();
        assert_eq!((none, entries[0].data), (0, &[was[0].data, &[0u8, 0, 0][..]].concat()[..]));
        let (all, was) = manifest_entries(&read_container(&with_index).unwrap(), Shape::Otel).unwrap();
        assert_eq!((all, entries[2].data), (3, was[0].data));
        assert_eq!(entries[2].file.index, indexed.index);

        // The file list names the gathered manifest's files where it held
        // them, and they are listed beside the manifest. A reader finds
        // the files it found before, by the list and by the manifests.
        let list = FileList::decode(&std::fs::read(dir.join("metadata/v5.files.json.zst")).unwrap()).unwrap();
        assert_eq!((list.format, list.manifests[0].apart, list.manifests[0].files.len(), list.manifests[1].apart, list.manifests[1].files.len()), (2, Some((3, 70)), 0, None, 1));
        let part = part_name(&inside(&store, &gathered.path).unwrap()).unwrap();
        assert!(dir.join(&part).exists());
        let read = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        let slow = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
        assert!(read.listed && !slow.listed);
        assert_eq!((read.version, read.rows, slow.rows), (5, 100, 100));
        assert_eq!(sorted(&read.files), sorted(&before.files));
        assert_eq!(sorted(&slow.files), sorted(&before.files));
        let (first_read, _) = read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!(sorted(&first_read.files), sorted(&before.files));
        // So does a process that has read nothing of the table, from the
        // list beside the manifest; and where that list is gone, from the
        // manifest. So does a handle that opens the table.
        forget_gathered(&store, &HashSet::new());
        assert_eq!(sorted(&read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().files), sorted(&before.files));
        forget_gathered(&store, &HashSet::new());
        std::fs::remove_file(dir.join(&part)).unwrap();
        assert_eq!(sorted(&read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().files), sorted(&before.files));
        let mut other = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!(other.list_files().await.unwrap().iter().map(|files| files.len()).collect::<Vec<_>>(), [3, 1]);
        // What the version names says the gathered manifest apart, with the
        // list beside it.
        let refs = version_refs(&store, Shape::Otel, 5, true).await.unwrap().unwrap();
        let relative = inside(&store, &gathered.path).unwrap();
        assert_eq!(refs.gathered.iter().map(|manifest| &manifest.path).collect::<Vec<_>>(), [&relative]);
        assert!(refs.objects.contains_key(&relative) && refs.objects.contains_key(&part));

        // A file is taken out from among the others: the manifest is
        // written again with it listed as deleted, and the rest as they
        // were.
        table.regather(&[gathered.clone()], 10, &|f: &LiveFile| f.path.ends_with("f2.parquet")).await.unwrap().unwrap();
        let after = table.manifests()[0].clone();
        assert_eq!((after.existing_files, after.deleted_files, after.existing_rows, after.deleted_rows, after.min_sequence_number), (2, 1, 50, 20, 1));
        assert_eq!((table.version(), table.total_rows(), table.manifests().len()), (6, 80, 2));
        let bytes = stored(&after.path).await;
        let (_, entries) = manifest_entries(&read_container(&bytes).unwrap(), Shape::Otel).unwrap();
        let said: Vec<(&str, Option<i64>, Option<i64>)> = entries.iter().map(|e| (e.file.path.rsplit('/').next().unwrap(), e.snapshot, e.sequence)).collect();
        assert_eq!(said, [("f1.parquet", first, Some(1)), ("f4.parquet", second, Some(2))]);
        let metadata: Value = serde_json::from_slice(&std::fs::read(dir.join("metadata/v6.metadata.json")).unwrap()).unwrap();
        let summary = &metadata["snapshots"].as_array().unwrap().last().unwrap()["summary"];
        assert_eq!((summary["operation"].as_str(), summary["deleted-data-files"].as_str(), summary["total-data-files"].as_str(), summary["total-records"].as_str()), (Some("delete"), Some("1"), Some("3"), Some("80")));
        let names = |files: &[LiveFile]| -> Vec<String> { sorted(files).iter().map(|f| f.path.rsplit('/').next().unwrap().to_string()).collect() };
        assert_eq!(names(&read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().files), ["f1.parquet", "f3.parquet", "f4.parquet"]);
        assert_eq!(names(&read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().files), ["f1.parquet", "f3.parquet", "f4.parquet"]);

        // A manifest another snapshot has replaced is not gathered again.
        assert!(table.regather(&sources[..1], 10, &|_| false).await.is_err());
        // And one left with nothing but deleted files is out of the next
        // commit's list.
        table.regather(&[after], 10, &|_| true).await.unwrap().unwrap();
        let last = table.manifests()[0].clone();
        assert_eq!((last.existing_files, last.deleted_files, table.total_rows()), (0, 2, 30));
        table.append(&[file(5)], None).await.unwrap();
        assert!(table.manifests().iter().all(|m| !is_gathered(&m.path)));
        assert_eq!((table.manifests().len(), table.total_rows()), (2, 80));
        assert_eq!(names(&read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().files), ["f3.parquet", "f5.parquet"]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A list of files that cannot be read is passed over and counted, of
    /// an earlier version read by its number ([`read_snapshot_at`]) as of
    /// the newest, and the version is read from its manifests.
    #[tokio::test(flavor = "current_thread")]
    async fn a_list_that_cannot_be_read_is_counted_of_an_earlier_version_as_of_the_newest() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-cut-lists-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let file = |n: u64| DataFile { path: store.url_for(&format!("data/f{n}.parquet")), ..file(n) };
        table.append(&[file(1), file(2)], None).await.unwrap();
        table.append(&[file(3)], None).await.unwrap();
        table.append(&[file(4)], None).await.unwrap();
        let newest = table.version();
        for (version, files) in [(newest, 4), (newest - 1, 3)] {
            let list = dir.join(format!("metadata/v{version}.files.json.zst"));
            let bytes = std::fs::read(&list).unwrap();
            std::fs::write(&list, &bytes[..bytes.len() / 2]).unwrap();
            let before = lists_passed_over();
            let read = match version == newest {
                true => read_snapshot(&store, Shape::Otel).await.unwrap().unwrap(),
                false => read_snapshot_at(&store, Shape::Otel, version, true).await.unwrap().read().unwrap(),
            };
            assert!(lists_passed_over() > before, "version {version}");
            assert_eq!((read.version, read.files.len(), read.listed), (version, files, false));
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_earlier_version_read_beside_the_newest_lets_go_of_nothing_the_newest_names() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-beside-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // Files inside the table: a gathering refuses a manifest that names one outside it.
        let file = |n: u64| DataFile { path: store.url_for(&format!("data/f{n}.parquet")), ..file(n) };
        // Versions 2 and 3 add files in manifests of their own; version 4
        // gathers both manifests into one, whose files are listed beside it
        // and kept by whoever has read them.
        table.append(&[file(1), file(2)], None).await.unwrap();
        table.append(&[file(3)], None).await.unwrap();
        let sources = table.manifests().to_vec();
        assert_eq!(table.regather(&sources, 10, &|_| false).await.unwrap().unwrap().version, 4);
        let gathered = table.manifests()[0].path.clone();
        assert!(is_gathered(&gathered));
        let read = |path: &str| gathered_cache().lock().unwrap().contains_key(path);
        let newest = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert!((newest.version, newest.files.len()) == (4, 3) && read(&gathered));
        // The version before the gathering names no gathered manifest. Read
        // by its number, beside the newest, it is the files it held, and
        // what the newest names is kept: the next read of the newest asks
        // the store for no manifest's files again.
        let earlier = read_snapshot_at(&store, Shape::Otel, 3, true).await.unwrap().read().unwrap();
        assert_eq!((earlier.version, earlier.listed, earlier.files.len()), (3, true, 3));
        assert!(read(&gathered));
        // Read as the table's newest, a list lets go of what it does not
        // name: so would that version's, were it read so.
        let list = FileList::decode(&std::fs::read(dir.join("metadata/v3.files.json.zst")).unwrap()).unwrap();
        assert_eq!(list.checked(&store, Shape::Otel).await.unwrap().unwrap().files.len(), 3);
        assert!(!read(&gathered));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_version_whose_gathered_manifest_is_leaving_is_read_as_its_own_files_or_not_at_all() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-leaving-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // Files inside the table: a gathering refuses a manifest that names one outside it.
        let file = |n: u64| DataFile { path: store.url_for(&format!("data/f{n}.parquet")), ..file(n) };
        let sorted = |files: &[LiveFile]| -> Vec<LiveFile> {
            let mut files = files.to_vec();
            files.sort_by(|a, b| a.path.cmp(&b.path));
            files
        };
        // Versions 2 and 3 add files in manifests of their own, version 4
        // gathers both manifests into one, version 5 adds a file beside it,
        // and version 6 writes the gathered manifest again without a file:
        // versions 4 and 5 name the first gathered manifest, 6 the second.
        table.append(&[file(1), file(2)], None).await.unwrap();
        table.append(&[file(3)], None).await.unwrap();
        let sources = table.manifests().to_vec();
        assert_eq!(table.regather(&sources, 10, &|_| false).await.unwrap().unwrap().version, 4);
        let first = table.manifests()[0].clone();
        table.append(&[file(4)], None).await.unwrap();
        let fifth = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((fifth.version, fifth.files.len(), &fifth.gathered), (5, 4, &vec![first.path.clone()]));
        assert_eq!(table.regather(&[first.clone()], 10, &|f: &LiveFile| f.path.ends_with("f2.parquet")).await.unwrap().unwrap().version, 6);
        let second = table.manifests().iter().find(|manifest| is_gathered(&manifest.path)).unwrap().path.clone();
        assert!(second != first.path);
        let part = |manifest: &str| dir.join(part_name(&inside(&store, manifest).unwrap()).unwrap());
        // Version 5 by its number, as a process reads it that has read
        // nothing of its gathered manifest.
        let read = |lists: bool| {
            let (store, gathered) = (store.clone(), first.path.clone());
            async move {
                forget_gathered_at([gathered.as_str()], |_| false);
                read_snapshot_at(&store, Shape::Otel, 5, lists).await
            }
        };
        let is_fifth = |read: ReadAt, listed: bool| {
            let read = read.read().expect("the version");
            assert_eq!((read.version, read.snapshot_id, read.rows, read.listed, sorted(&read.files)), (5, fifth.snapshot_id, fifth.rows, listed, sorted(&fifth.files)));
            read.gathered
        };
        // Whole: from its list, which names the gathered manifest's files
        // apart, and says which manifest that is; and from its manifests.
        assert_eq!(is_fifth(read(true).await.unwrap(), true), [first.path.clone()]);
        assert!(is_fifth(read(false).await.unwrap(), false).is_empty());

        // What the process keeps of a gathered manifest once it has read
        // it is let go by the manifest's name, and not where it is still
        // wanted. (Another test may empty what the process keeps at any
        // moment: what is held here is tried again then.)
        let kept = || gathered_cache().lock().unwrap().contains_key(&first.path);
        let stays_where_wanted = || async {
            for _ in 0..5 {
                read_snapshot_at(&store, Shape::Otel, 5, true).await.unwrap();
                let of_table = gathered_kept(&store);
                forget_gathered_at([first.path.as_str()], |path| path == first.path);
                if of_table.0 >= 1 && of_table.1 >= 3 && kept() {
                    return true;
                }
            }
            false
        };
        assert!(stays_where_wanted().await);
        forget_gathered_at([first.path.as_str()], |_| false);
        assert!(!kept());

        // The list beside the manifest gone: the manifest itself says its
        // files, and the version is read from its list as before.
        let beside = std::fs::read(part(&first.path)).unwrap();
        std::fs::remove_file(part(&first.path)).unwrap();
        is_fifth(read(true).await.unwrap(), true);
        // The list of another manifest in its place, which names other
        // files than the version's list counts for this one: it is not
        // taken, and the version is read from its manifests.
        std::fs::write(part(&first.path), std::fs::read(part(&second)).unwrap()).unwrap();
        is_fifth(read(true).await.unwrap(), false);
        std::fs::write(part(&first.path), &beside).unwrap();
        // The manifest gone and its list there, as the store has them
        // between two deletes of a look that retires the version: the list
        // says the manifest's files.
        let manifest = dir.join(inside(&store, &first.path).unwrap());
        let stored = std::fs::read(&manifest).unwrap();
        std::fs::remove_file(&manifest).unwrap();
        is_fifth(read(true).await.unwrap(), true);
        // Both gone: the version's list cannot say its files, and its
        // metadata names a manifest that is not there. The read fails, in
        // words that say what is missing: it is not a version of the files
        // listed beside the gathered ones, and not no version.
        std::fs::remove_file(part(&first.path)).unwrap();
        for lists in [true, false] {
            let failed = format!("{:#}", read(lists).await.unwrap_err());
            assert!(failed.contains("is missing"), "{failed}");
        }
        // Its metadata gone as well: the version is gone.
        std::fs::remove_file(dir.join("metadata/v5.metadata.json")).unwrap();
        for lists in [true, false] {
            assert!(matches!(read(lists).await.unwrap(), ReadAt::Gone));
        }
        // The version after it is as it was throughout.
        std::fs::write(&manifest, stored).unwrap();
        let newest = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((newest.version, newest.files.len(), newest.gathered), (6, 3, vec![second]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_reader_sees_every_file_of_the_current_snapshot() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        assert!(read_snapshot(&store, Shape::Otel).await.unwrap().is_none());
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let empty = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((empty.version, empty.rows, empty.files.len()), (1, 0, 0));

        let mut indexed = file(4);
        // The length of its end goes with it, into the manifest and the
        // file list both.
        indexed.index = Some(IndexFile { path: store.url_for("index/f4.puffin"), size: 9, tail: 5 });
        table.append(&[file(1), file(2)], None).await.unwrap();
        table.append(&[indexed.clone()], None).await.unwrap();
        let snapshot = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((snapshot.version, snapshot.rows), (3, 70));
        let mut paths: Vec<&str> = snapshot.files.iter().map(|f| f.path.as_str()).collect();
        paths.sort();
        assert_eq!(paths, ["file:///tmp/t/data/f1.parquet", "file:///tmp/t/data/f2.parquet", "file:///tmp/t/data/f4.parquet"]);
        assert_eq!(snapshot.files.iter().find(|f| f.rows == 40).unwrap().index, indexed.index);

        // A first read takes the list under the fixed name, in one round,
        // and says the version after it is still to be looked for.
        let (first, looked) = read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap();
        assert!(!looked && first.listed);
        assert_eq!((first.version, first.rows, &first.files), (snapshot.version, snapshot.rows, &snapshot.files));
        assert!(read_snapshot_first(&store, Shape::Traces).await.is_err());
        // One left behind by a hint that has moved on is not taken.
        let current = dir.join(CURRENT_LIST);
        std::fs::copy(dir.join("metadata/v2.files.json.zst"), &current).unwrap();
        let (first, looked) = read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap();
        assert!(looked);
        assert_eq!((first.version, first.rows), (3, 70));
        // Nor is one that cannot be read, and a table without one reads as before.
        std::fs::write(&current, b"not a list").unwrap();
        assert_eq!(read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap().0.files, snapshot.files);
        std::fs::remove_file(&current).unwrap();
        let (first, looked) = read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap();
        assert!(looked);
        assert_eq!(first.files, snapshot.files);

        // A hint that is behind, and no hint at all, find the same snapshot.
        std::fs::write(dir.join("metadata/version-hint.text"), "1").unwrap();
        assert_eq!(read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().version, 3);
        std::fs::remove_file(dir.join("metadata/version-hint.text")).unwrap();
        assert_eq!(read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().files.len(), 3);
        assert!(read_snapshot(&store, Shape::Traces).await.is_err());
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_reader_finds_the_files_of_a_version_in_its_file_list() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        // Both ways of reading must give the same table, file for file.
        let both = |listed: bool| {
            let store = store.clone();
            async move {
                let fast = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
                let slow = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
                assert_eq!((fast.listed, slow.listed), (listed, false));
                assert_eq!((fast.version, fast.snapshot_id, fast.rows, fast.positions, &fast.fields), (slow.version, slow.snapshot_id, slow.rows, slow.positions, &slow.fields));
                assert_eq!(fast.files, slow.files);
                fast
            }
        };

        // A new table has the list of no files.
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!(both(true).await.files.len(), 0);

        // Files inside the table's location and outside it, with an index and without.
        let mut inside = file(3);
        inside.path = store.url_for("data/f3.parquet");
        inside.index = Some(IndexFile { path: store.url_for("index/f3.puffin"), size: 77, tail: 0 });
        a.append(&[file(1), file(2)], None).await.unwrap();
        let outcome = a.append(&[inside.clone()], None).await.unwrap();
        assert!(outcome.file_list_bytes > 0);
        let read = both(true).await;
        assert_eq!((read.version, read.rows, read.files.len()), (3, 60, 3));
        assert_eq!(read.files[2].index, inside.index);

        // A writer that lost the version it aimed for lists the winner's files with its own.
        let lost = b.append(&[file(4)], None).await.unwrap();
        assert_eq!((lost.version, lost.conflicts), (4, 1));
        assert_eq!(both(true).await.files.len(), 4);

        // A hint that is behind leads to the newest version's list all the same.
        std::fs::write(dir.join("metadata/version-hint.text"), "2").unwrap();
        assert_eq!(both(true).await.version, 4);
        std::fs::write(dir.join("metadata/version-hint.text"), "4").unwrap();

        // A handle opened on the table starts from the list, and a list that
        // disagrees with the manifest list is not taken.
        let mut c = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!(c.listed.len(), 3);
        let groups = c.list_files().await.unwrap();
        assert_eq!(groups.iter().map(|g| g.len()).collect::<Vec<_>>(), [2, 1, 1]);

        // Replacing two commits' files by one takes theirs out of the list,
        // and the one stands where the first of them stood.
        let manifests: Vec<ManifestRef> = c.manifests()[..2].to_vec();
        let replaced: Vec<(ManifestRef, Vec<LiveFile>)> = manifests.into_iter().zip(groups).map(|(m, files)| (m, files.as_ref().clone())).collect();
        let mut merged = file(6);
        merged.path = store.url_for("data/merged.parquet");
        c.replace(&replaced, &[merged]).await.unwrap();
        let read = both(true).await;
        assert_eq!((read.version, read.rows), (5, 100));
        assert_eq!(read.files.iter().map(|f| f.rows).collect::<Vec<_>>(), [60, 40]);

        // Without the list, and with one that cannot be read, the manifests answer.
        let list = dir.join("metadata/v5.files.json.zst");
        let stored = std::fs::read(&list).unwrap();
        std::fs::write(&list, b"not a file list").unwrap();
        assert_eq!(both(false).await.files.len(), 2);
        std::fs::remove_file(&list).unwrap();
        assert_eq!(both(false).await.files.len(), 2);
        let untouched = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!(untouched.listed.len(), 0);

        // The list of another version in its place is not believed either.
        std::fs::write(&list, std::fs::read(dir.join("metadata/v4.files.json.zst")).unwrap()).unwrap();
        assert_eq!(both(false).await.files.len(), 2);
        let mistaken = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!(mistaken.listed.len(), 0);

        // Anyone who has read the version can write its list again: the same bytes.
        let mut d = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert!(d.put_file_list().await.unwrap() > 0);
        assert_eq!(std::fs::read(&list).unwrap(), stored);
        assert_eq!(both(true).await.files.len(), 2);
        assert!(read_snapshot(&store, Shape::Traces).await.is_err());
        std::fs::remove_dir_all(dir).ok();
    }

    /// A table of four files of an hour each under `store`, three of them in
    /// a gathered manifest, and the version its lists are of.
    async fn gathered_table(store: &Store) -> (Table, u64) {
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=4u64 {
            let mut one = file(n);
            one.path = store.url_for(&format!("data/f{n}.parquet"));
            (one.min_ts_ns, one.max_ts_ns) = (1_760_000_400_000_000_000 + n as i64 * 3_600_000_000_000, 1_760_000_400_000_000_000 + (n as i64 + 1) * 3_600_000_000_000);
            one.index = Some(IndexFile { path: store.url_for(&format!("index/f{n}.puffin")), size: 1_000 + n, tail: 0 });
            table.append(&[one], None).await.unwrap();
        }
        let sources = table.manifests()[..3].to_vec();
        table.regather(&sources, 10, &|_| false).await.unwrap().unwrap();
        let version = table.version();
        (table, version)
    }

    /// `bytes` with one bit of them changed.
    fn changed(bytes: &[u8], bit: usize) -> Vec<u8> {
        let mut bytes = bytes.to_vec();
        bytes[bit / 8] ^= 1 << (bit % 8);
        bytes
    }

    /// Whichever bit of a list of files is changed, a version's list or a
    /// gathered manifest's, it says so: it is no list, or it is the same one.
    #[tokio::test(flavor = "current_thread")]
    async fn a_changed_bit_of_a_list_of_files_makes_no_other_list() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-list-bit-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let (table, version) = gathered_table(&store).await;
        let list = std::fs::read(dir.join(format!("metadata/v{version}.files.json.zst"))).unwrap();
        let part = std::fs::read(dir.join(part_name(&inside(&store, &table.manifests()[0].path).unwrap()).unwrap())).unwrap();
        let says_list = |bytes: &[u8]| FileList::decode(bytes).ok().map(|list| serde_json::to_string(&list).unwrap());
        let says_part = |bytes: &[u8]| FilePart::decode(bytes).ok().map(|part| serde_json::to_string(&part).unwrap());
        for (what, bytes, says) in [("list", &list, &says_list as &dyn Fn(&[u8]) -> Option<String>), ("part", &part, &says_part)] {
            let sound = says(bytes).unwrap();
            let others: Vec<usize> = (0..bytes.len() * 8).filter(|&bit| says(&changed(bytes, bit)).is_some_and(|said| said != sound)).collect();
            assert!(others.is_empty(), "{what}: {} of {} bits changed make another list, the first of them in byte {}", others.len(), bytes.len() * 8, others[0] / 8);
        }
        std::fs::remove_dir_all(dir).ok();
    }

    /// A list of files with a bit of it changed is as one that is not there:
    /// a reader, upkeep and a writer that opens the table go by the
    /// manifests, however the table is kept.
    #[tokio::test(flavor = "current_thread")]
    async fn a_list_of_files_with_a_changed_bit_is_read_as_none() {
        for catalog in [None, Some(crate::catalog::Catalog::memory())] {
            let dir = std::env::temp_dir().join(format!("siglake-iceberg-list-changed-test-{}", uuid::Uuid::now_v7().simple()));
            let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
            let store = match &catalog {
                Some(catalog) => store.in_catalog(catalog.clone(), crate::catalog::TableName::parse("one.logs").unwrap()),
                None => store,
            };
            let (mut table, version) = gathered_table(&store).await;
            let (versioned, current) = (dir.join(format!("metadata/v{version}.files.json.zst")), dir.join(CURRENT_LIST));
            let part = dir.join(part_name(&inside(&store, &table.manifests()[0].path).unwrap()).unwrap());
            let truth = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
            let named = version_refs(&store, Shape::Otel, version, true).await.unwrap().unwrap();
            assert_eq!((truth.files.len(), truth.rows, truth.listed), (4, 100, false));
            for list in [vec![&versioned, &current], vec![&part]] {
                let sound = std::fs::read(list[0]).unwrap();
                // The frame's header and its last bytes bit by bit, and of what is between them every eleventh.
                let bits = sound.len() * 8;
                for bit in (0..bits).filter(|bit| *bit < 12 * 8 || *bit >= bits - 8 * 8 || bit % 11 == 0) {
                    let bytes = changed(&sound, bit);
                    list.iter().for_each(|path| std::fs::write(path, &bytes).unwrap());
                    let (what, before) = (format!("bit {bit} of {bits} of {}", list[0].display()), lists_passed_over());
                    forget_gathered(&store, &HashSet::new());
                    let read = read_snapshot(&store, Shape::Otel).await.unwrap_or_else(|err| panic!("{what}: {err:#}")).unwrap();
                    assert_eq!((read.version, read.rows, &read.files), (version, 100, &truth.files), "{what}");
                    forget_gathered(&store, &HashSet::new());
                    let (first, _) = read_snapshot_first(&store, Shape::Otel).await.unwrap_or_else(|err| panic!("{what}: {err:#}")).unwrap();
                    assert_eq!((first.version, first.rows, &first.files), (version, 100, &truth.files), "{what}");
                    forget_gathered(&store, &HashSet::new());
                    let refs = version_refs(&store, Shape::Otel, version, true).await.unwrap().unwrap();
                    assert_eq!((refs.partial, refs.objects.keys().collect::<HashSet<_>>()), (false, named.objects.keys().collect()), "{what}");
                    forget_gathered(&store, &HashSet::new());
                    let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
                    assert_eq!(opened.list_files().await.unwrap().iter().flat_map(|files| files.iter().cloned()).collect::<Vec<_>>(), truth.files, "{what}");
                    // Counted, unless it still says the same: a few bits of a frame's header say nothing of what is in it.
                    assert!(lists_passed_over() > before || FileList::decode(&bytes).is_ok() || FilePart::decode(&bytes).is_ok(), "{what}");
                }
                list.iter().for_each(|path| std::fs::write(path, &sound).unwrap());
            }
            // Upkeep writes a list that cannot be read again, and it is the one that was there.
            let sound = std::fs::read(&current).unwrap();
            for bit in [35, sound.len() * 4, sound.len() * 8 - 1] {
                std::fs::write(&current, changed(&sound, bit)).unwrap();
                assert!(table.republish().await.unwrap(), "bit {bit}");
                assert_eq!(std::fs::read(&current).unwrap(), sound, "bit {bit}");
                assert!(!table.republish().await.unwrap());
            }
            forget_gathered(&store, &HashSet::new());
            assert!(read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().listed);
            std::fs::remove_dir_all(dir).ok();
        }
    }

    /// What comes to a thousand times what is stored of it is no list of
    /// files, and is not unpacked to be told so.
    #[test]
    fn a_list_of_files_is_not_unpacked_past_what_a_list_can_come_to() {
        let mut json = br#"{"format":1,"files":[]}"#.to_vec();
        json.resize(256 << 20, b' ');
        let frame = list_frame(&json).unwrap();
        assert!(frame.len() < 100_000);
        for decode in [|frame: &[u8]| FilePart::decode(frame).err().map(|err| format!("{err:#}")), |frame: &[u8]| FileList::decode(frame).err().map(|err| format!("{err:#}"))] {
            let (refused, asked) = crate::wal::tests::largest(|| decode(&frame).unwrap());
            assert!(refused.contains("it unpacks to more than ") && asked <= 2 * (frame.len() * 1000).max(16 << 20), "{refused}, {asked} bytes asked for");
        }
        // A sound one of a file that says little.
        assert!(FilePart::decode(&list_frame(&json[..100]).unwrap()).is_ok());
    }

    /// A list of an earlier release has no sum, and is read as it was. The
    /// next commit's has one. Of a list that can be read and does not count
    /// its rows the manifests are read, and what is passed over is counted.
    #[tokio::test(flavor = "current_thread")]
    async fn a_list_of_files_without_a_sum_is_read_and_one_that_counts_wrong_is_not() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-list-sum-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let (mut table, version) = gathered_table(&store).await;
        let names = [dir.join(format!("metadata/v{version}.files.json.zst")), dir.join(CURRENT_LIST), dir.join(part_name(&inside(&store, &table.manifests()[0].path).unwrap()).unwrap())];
        // The bit of a frame's header that says that a sum ends it.
        let has_sum = |path: &std::path::PathBuf| std::fs::read(path).unwrap()[4] & 4 != 0;
        assert!(names.iter().all(has_sum));
        let truth = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
        let plain = |bytes: &[u8]| zstd::bulk::compress(&zstd::stream::decode_all(bytes).unwrap(), 3).unwrap();
        for name in &names {
            let bytes = std::fs::read(name).unwrap();
            std::fs::write(name, plain(&bytes)).unwrap();
        }
        assert!(!names.iter().any(has_sum));
        forget_gathered(&store, &HashSet::new());
        for read in [read_snapshot(&store, Shape::Otel).await.unwrap().unwrap(), read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap().0] {
            assert_eq!((read.listed, &read.files), (true, &truth.files));
        }
        let mut fifth = file(5);
        fifth.path = store.url_for("data/f5.parquet");
        table.append(&[fifth], None).await.unwrap();
        assert!(has_sum(&dir.join(format!("metadata/v{}.files.json.zst", version + 1))) && has_sum(&names[1]));

        let mut list = FileList::decode(&std::fs::read(&names[1]).unwrap()).unwrap();
        list.rows += 1;
        for name in [dir.join(format!("metadata/v{}.files.json.zst", version + 1)), names[1].clone()] {
            std::fs::write(name, list.encode().unwrap()).unwrap();
        }
        let before = lists_passed_over();
        for read in [read_snapshot(&store, Shape::Otel).await.unwrap().unwrap(), read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap().0] {
            assert_eq!((read.listed, read.files.len(), read.rows), (false, 5, 150));
        }
        assert!(lists_passed_over() >= before + 2);
        // Said by the server and the compactor among their figures.
        let figures = crate::metrics::Metrics::default().snapshot();
        assert!(figures.file_lists_passed_over >= before + 2 && crate::metrics::prometheus(&figures).contains("siglake_file_lists_passed_over "));
        std::fs::remove_dir_all(dir).ok();
    }

    /// A list of files as releases up to 1.0.2 stored it: the same text, and
    /// no sum at its end.
    fn without_a_sum(list: &[u8]) -> Vec<u8> {
        zstd::bulk::compress(&zstd::stream::decode_all(list).unwrap(), 3).unwrap()
    }

    /// The names under a table's directory, in order.
    fn stored(dir: &std::path::Path) -> Vec<String> {
        let under = |sub: &str| std::fs::read_dir(dir.join(sub)).unwrap().map(|entry| format!("{sub}/{}", entry.unwrap().file_name().to_string_lossy())).collect::<Vec<_>>();
        let mut names: Vec<String> = ["data", "index", "metadata"].into_iter().flat_map(under).collect();
        names.sort();
        names
    }

    /// The `n`th file of [`table_at_rest`]: named by a count as a server's
    /// are, of a size no other has, ten rows of an hour of its own, and
    /// twenty in the ninth.
    fn counted(store: &Store, n: u64) -> DataFile {
        let hour = first_of(n);
        DataFile {
            path: store.url_for(&format!("data/01a2a7f6332ebe7feb37-00-{n:06}.parquet")),
            rows: if n == 9 { 20 } else { 10 },
            size: contents(n).len() as u64,
            min_ts_ns: hour,
            max_ts_ns: hour + 3_000_000_000_000,
            index: Some(IndexFile { path: store.url_for(&format!("index/01a2a7f6332ebe7feb37-00-{n:06}.puffin")), size: 100 + n, tail: 0 }),
            ..file(n)
        }
    }

    fn first_of(n: u64) -> i64 {
        1_760_000_400_000_000_000 + n as i64 * 3_600_000_000_000
    }

    /// What is in it: the times of its rows, in order, and a text as long
    /// as no other file's.
    fn contents(n: u64) -> Vec<u8> {
        contents_in(n, Some((0, false)))
    }

    /// The same, and by which of its columns its footer says that they are
    /// in order, and whether from the last to the first.
    fn contents_in(n: u64, order: Option<(i32, bool)>) -> Vec<u8> {
        use arrow::array::{Int64Array, RecordBatch, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        let rows = if n == 9 { 20 } else { 10 };
        let schema = Arc::new(Schema::new(vec![Field::new("timestamp_ns", DataType::Int64, false), Field::new("body", DataType::Utf8, false), Field::new("timestamp", DataType::Int64, false)]));
        let times: Int64Array = (0..rows).map(|row| Some(first_of(n) + row * 3_000_000_000_000 / (rows - 1))).collect();
        let texts: StringArray = (0..rows).map(|row| Some("x".repeat(if row == 0 { n as usize } else { 0 }))).collect();
        let micros: Int64Array = times.iter().map(|at| at.map(|at| at / 1000)).collect();
        let sorting = order.map(|(column_idx, descending)| vec![parquet::file::metadata::SortingColumn { column_idx, descending, nulls_first: false }]);
        let how = parquet::file::properties::WriterProperties::builder().set_sorting_columns(sorting).set_dictionary_enabled(false).build();
        let mut file = parquet::arrow::ArrowWriter::try_new(Vec::new(), schema.clone(), Some(how)).unwrap();
        file.write(&RecordBatch::try_new(schema, vec![Arc::new(times), Arc::new(texts), Arc::new(micros)]).unwrap()).unwrap();
        file.into_inner().unwrap()
    }

    /// Store that file and its index.
    fn stored_file(dir: &std::path::Path, store: &Store, n: u64) {
        let one = counted(store, n);
        let index = one.index.unwrap();
        std::fs::write(dir.join(inside(store, &one.path).unwrap()), contents(n)).unwrap();
        std::fs::write(dir.join(inside(store, &index.path).unwrap()), vec![b'x'; index.size as usize]).unwrap();
    }

    /// A table at rest as an earlier release leaves one, at version 11: eight
    /// commits of a file each; the first two files merged into a ninth; the
    /// manifests of the next three gathered; and no list of its files with a
    /// sum. The files were stored before any version was, and a stray one
    /// with them.
    async fn table_at_rest(dir: &std::path::Path, store: &Store) -> Table {
        for sub in ["data", "index"] {
            std::fs::create_dir_all(dir.join(sub)).unwrap();
        }
        (1..=9).for_each(|n| stored_file(dir, store, n));
        std::fs::write(dir.join("data/stray.parquet"), b"stray").unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=8 {
            table.append(&[counted(store, n)], None).await.unwrap();
        }
        let groups = table.list_files().await.unwrap();
        let replaced: Vec<(ManifestRef, Vec<LiveFile>)> = table.manifests()[..2].iter().cloned().zip(groups.iter().map(|files| files.as_ref().clone())).collect();
        table.replace(&replaced, &[counted(store, 9)]).await.unwrap();
        let sources = table.manifests()[1..4].to_vec();
        table.regather(&sources, 10, &|_| false).await.unwrap().unwrap();
        assert_eq!((table.version(), table.manifests().len()), (11, 5));
        for name in stored(dir).iter().filter(|name| name.ends_with(".files.json.zst")) {
            std::fs::write(dir.join(name), without_a_sum(&std::fs::read(dir.join(name)).unwrap())).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        table
    }

    /// The list beside the table's gathered manifest, under its directory.
    fn its_part(store: &Store, table: &Table) -> String {
        let gathered = table.manifests().iter().find(|manifest| is_gathered(&manifest.path)).unwrap();
        part_name(&inside(store, &gathered.path).unwrap()).unwrap()
    }

    /// One look of upkeep that keeps nothing longer than it must: how it
    /// ended, and the versions it retired, the data files and indexes it
    /// took with them, and the files it found no version names: in a dry
    /// run those it only says it would have taken are among the last.
    async fn one_look(store: &Store, dry_run: bool) -> (Result<()>, [u64; 4]) {
        a_look(store, Duration::ZERO, dry_run).await
    }

    async fn a_look(store: &Store, keep: Duration, dry_run: bool) -> (Result<()>, [u64; 4]) {
        forget_gathered(store, &HashSet::new());
        let cfg = crate::upkeep::UpkeepConfig { keep, interval: Duration::ZERO, orphans_after: Some(Duration::ZERO), retention: None, anothers: false };
        let mut report = crate::upkeep::Report::default();
        let ended = crate::upkeep::run(store, Shape::Otel, &cfg, dry_run, &mut report).await;
        (ended, [report.versions_retired, report.data_files, report.index_files, report.orphans])
    }

    /// Whichever bit of a list without a sum is changed, the newest
    /// version's, an earlier one's or a gathered manifest's, upkeep would
    /// delete what it would with the list as it was written.
    ///
    /// Up to 1.0.2, and before this test, it went by such a list: one bit
    /// had it delete eleven of a table's twelve files.
    #[tokio::test(flavor = "current_thread")]
    async fn a_changed_bit_in_a_list_without_a_sum_has_upkeep_delete_nothing_more() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-unsummed-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let table = table_at_rest(&dir, &store).await;
        let truth = [10, 2, 2, 5];
        assert_eq!(one_look(&store, true).await.1, truth);
        for name in ["metadata/v11.files.json.zst".to_string(), "metadata/v10.files.json.zst".to_string(), its_part(&store, &table)] {
            let sound = std::fs::read(dir.join(&name)).unwrap();
            let says = |bytes: &[u8]| match name.ends_with("-g0.files.json.zst") {
                true => FilePart::decode(bytes).ok().map(|part| serde_json::to_string(&part).unwrap()),
                false => FileList::decode(bytes).ok().map(|list| serde_json::to_string(&list).unwrap()),
            };
            let (said, mut others) = (says(&sound), 0);
            for bit in 0..sound.len() * 8 {
                let bytes = changed(&sound, bit);
                let another = says(&bytes).is_some_and(|says| Some(says) != said);
                others += u32::from(another);
                if another || bit % 97 == 0 {
                    std::fs::write(dir.join(&name), &bytes).unwrap();
                    let (ended, found) = one_look(&store, true).await;
                    assert!(ended.is_ok() && found == truth, "bit {bit} of {name}: {ended:?}, {found:?} and not {truth:?}");
                }
            }
            assert!(others > 100, "{others} bits of {name} make another list");
            std::fs::write(dir.join(&name), &sound).unwrap();
        }
        std::fs::remove_dir_all(dir).ok();
    }

    /// A writer that opens a table on lists without a sum goes by the
    /// manifests: what a changed bit made of a file's times is not in the
    /// list its commit writes, and drops no file as past the table's
    /// retention. With that commit every list the newest version needs has
    /// a sum, the one beside a gathered manifest too.
    #[tokio::test(flavor = "current_thread")]
    async fn nothing_is_carried_over_from_a_list_without_a_sum() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-unsummed-writer-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let table = table_at_rest(&dir, &store).await;
        let part = its_part(&store, &table);
        let truth = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().files;
        assert_eq!(truth.len(), 7);
        // In each list the first row of a file an hour late, and the last of another two years early.
        let moved = |text: String| {
            let late = [4, 6].into_iter().fold(text, |text, n| text.replace(&counted(&store, n).min_ts_ns.to_string(), &(counted(&store, n).min_ts_ns + 3_600_000_000_000).to_string()));
            [5, 7].into_iter().fold(late, |text, n| text.replace(&counted(&store, n).max_ts_ns.to_string(), "1700000000000000000"))
        };
        for name in ["metadata/v11.files.json.zst", CURRENT_LIST, &part] {
            let text = String::from_utf8(zstd::stream::decode_all(&std::fs::read(dir.join(name)).unwrap()[..]).unwrap()).unwrap();
            assert_ne!(moved(text.clone()), text, "{name}");
            std::fs::write(dir.join(name), zstd::bulk::compress(moved(text).as_bytes(), 3).unwrap()).unwrap();
        }
        forget_gathered(&store, &HashSet::new());
        let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        let since = Duration::from_millis(now_ms() as u64 - 1_750_000_000_000);
        assert_eq!(crate::upkeep::drop_old(&mut opened, since, &HashSet::new(), true).await.unwrap(), crate::upkeep::Dropped::default());
        stored_file(&dir, &store, 10);
        opened.append(&[counted(&store, 10)], None).await.unwrap();
        forget_gathered(&store, &HashSet::new());
        let read = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((read.version, read.listed, &read.files[..7]), (12, true, &truth[..]));
        for name in ["metadata/v12.files.json.zst", CURRENT_LIST, &part] {
            assert!(std::fs::read(dir.join(name)).unwrap()[4] & 4 != 0, "{name} has no sum");
        }
        std::fs::remove_dir_all(dir).ok();
    }

    /// Everything under a table's directory, to be put back as it was.
    fn as_stored(dir: &std::path::Path) -> Vec<(String, Vec<u8>)> {
        stored(dir).into_iter().map(|name| (name.clone(), std::fs::read(dir.join(name)).unwrap())).collect()
    }

    fn put_back(dir: &std::path::Path, was: &[(String, Vec<u8>)]) {
        for name in stored(dir).iter().filter(|name| was.iter().all(|(was, _)| was != *name)) {
            std::fs::remove_file(dir.join(name)).unwrap();
        }
        for (name, bytes) in was.iter().filter(|(name, bytes)| std::fs::read(dir.join(name)).ok().as_ref() != Some(bytes)) {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
        forget_gathered(&Store::open(&SinkSpec::Local(dir.to_path_buf()), "us-west-2").unwrap().unwrap(), &HashSet::new());
    }

    /// Whichever bit of a manifest is changed, a commit's or a gathered one,
    /// where the list an earlier release left beside it is right: what is
    /// written next lists the files as they are. It was written from the
    /// manifest, with a sum, and readers who had gone by the right list
    /// were refused by the new one, or told another count.
    #[tokio::test(flavor = "current_thread")]
    async fn a_damaged_manifest_takes_the_place_of_no_list_that_is_right() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-right-list-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let table = table_at_rest(&dir, &store).await;
        let truth = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().files;
        assert_eq!(truth, read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().files);
        stored_file(&dir, &store, 10);
        let was = as_stored(&dir);
        for gathered in [false, true] {
            let manifest = table.manifests().iter().rev().find(|manifest| is_gathered(&manifest.path) == gathered).unwrap();
            let name = inside(&store, &manifest.path).unwrap();
            let sound = std::fs::read(dir.join(&name)).unwrap();
            let live = decode_manifest(&sound, Shape::Otel).unwrap();
            // A bit here and there, and each of the first file's name and what follows it.
            let named = inside(&store, &live[0].path).unwrap();
            let at = (0..sound.len()).find(|&at| sound[at..].starts_with(named.as_bytes())).unwrap();
            let bits = (0..sound.len() * 8).filter(|bit| bit % 211 == 0 || (at..at + named.len() + 12).contains(&(bit / 8)) && bit % 3 == 0);
            let mut others = 0;
            for bit in bits {
                let bytes = changed(&sound, bit);
                others += u32::from(decode_manifest(&bytes, Shape::Otel).is_ok_and(|files| files != live));
                for commits in [false, true] {
                    std::fs::write(dir.join(&name), &bytes).unwrap();
                    let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
                    match commits {
                        true => drop(opened.append(&[counted(&store, 10)], None).await.unwrap()),
                        false => drop(opened.republish().await),
                    }
                    forget_gathered(&store, &HashSet::new());
                    let read = read_snapshot(&store, Shape::Otel).await.unwrap_or_else(|err| panic!("bit {bit} of {name}, commits {commits}: {err:#}")).unwrap();
                    assert!(read.listed && read.files[..7] == truth[..], "bit {bit} of {name}, commits {commits}: {:?}", read.files.iter().zip(&truth).find(|(read, truth)| read != truth));
                    put_back(&dir, &was);
                }
            }
            assert!(others > 50, "{others} bits of {name} make other files");
        }
        // Nor where the store did not answer when the manifest was first asked for: a name that leads to itself.
        let name = inside(&store, &table.manifests().iter().find(|manifest| !is_gathered(&manifest.path)).unwrap().path).unwrap();
        let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        std::fs::remove_file(dir.join(&name)).unwrap();
        std::os::unix::fs::symlink(dir.join(&name), dir.join(&name)).unwrap();
        opened.list_files().await.unwrap_err();
        std::fs::remove_file(dir.join(&name)).unwrap();
        std::fs::write(dir.join(&name), b"damaged").unwrap();
        let files: Vec<LiveFile> = opened.list_files().await.unwrap().iter().flat_map(|files| files.iter().cloned()).collect();
        assert_eq!(files, truth);
        // The store bears the list out, so it may be written on with a sum.
        assert!(opened.doubted.is_empty());
        std::fs::remove_dir_all(dir).ok();
    }

    /// What may be said of a file that another list says otherwise, one
    /// thing at a time: only what the store and the file's footer bear out
    /// is so, and of what is left unsaid, that there is nothing to say.
    #[tokio::test(flavor = "current_thread")]
    async fn what_is_said_of_a_file_is_held_to_the_file() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-is-so-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        table_at_rest(&dir, &store).await;
        let file = |n: u64| live(&counted(&store, n));
        let (it, other) = (file(4), file(5));
        let day = it.min_ts_ns.div_euclid(crate::batch::DAY_NS) as i32;
        let index = it.index.clone().unwrap();
        let of = |change: &dyn Fn(&mut LiveFile)| {
            let mut file = it.clone();
            change(&mut file);
            file
        };
        let with_day = of(&|f| f.day = Some(day));
        let so = [it.clone(), with_day.clone(), of(&|f| f.sorted = false), of(&|f| f.index = None)];
        for file in &so {
            assert!(is_so(&store, file, None).await.unwrap(), "{file:?}");
        }
        let not_so = [
            of(&|f| f.path = store.url_for("data/none.parquet")),
            of(&|f| f.path = "file:///elsewhere/f.parquet".to_string()),
            of(&|f| f.path = other.path.clone()),
            of(&|f| (f.path, f.size) = (index.path.clone(), index.size)),
            of(&|f| f.size += 1),
            of(&|f| f.rows += 1),
            of(&|f| f.min_ts_ns -= 1),
            of(&|f| f.max_ts_ns += 1),
            of(&|f| f.day = Some(day + 1)),
            of(&|f| f.index = other.index.clone().map(|other| IndexFile { size: index.size, ..other })),
            of(&|f| f.index = Some(IndexFile { size: index.size + 1, ..index.clone() })),
            of(&|f| f.index = Some(IndexFile { path: store.url_for("index/none.puffin"), ..index.clone() })),
        ];
        for file in &not_so {
            assert!(!is_so(&store, file, None).await.unwrap(), "{file:?}");
        }
        // That it is in order of time, of files whose footers say none, another, or that of either column of times.
        for (order, so) in [(None, false), (Some((1, false)), false), (Some((0, true)), false), (Some((0, false)), true), (Some((2, false)), true)] {
            let bytes = contents_in(4, order);
            std::fs::write(dir.join("data/other.parquet"), &bytes).unwrap();
            let file = of(&|f| (f.path, f.size) = (store.url_for("data/other.parquet"), bytes.len() as u64));
            assert_eq!(is_so(&store, &file, None).await.unwrap(), so, "{order:?}");
            assert!(is_so(&store, &LiveFile { sorted: false, ..file }, None).await.unwrap(), "{order:?}");
        }
        // What the other says and this does not: it is there, or it is not.
        let bare = of(&|f| f.index = None);
        let theirs = of(&|f| f.index = Some(IndexFile { path: store.url_for("index/none.puffin"), ..index.clone() }));
        assert!(!is_so(&store, &bare, Some(&it)).await.unwrap() && is_so(&store, &bare, Some(&theirs)).await.unwrap());
        assert!(!is_so(&store, &it, Some(&with_day)).await.unwrap() && is_so(&store, &it, Some(&of(&|f| f.day = Some(day + 1)))).await.unwrap());
        // One named twice, as itself and by an index.
        assert!(borne_out(&store, &[it.clone(), other.clone()], None).await.unwrap() && borne_out(&store, &[of(&|f| f.rows += 1)], Some(&[of(&|f| f.rows += 1)])).await.unwrap());
        assert!(!borne_out(&store, &[it.clone(), it.clone()], Some(&[it.clone(), other.clone()])).await.unwrap());
        assert!(!borne_out(&store, &[it.clone(), LiveFile { index: Some(index), ..other.clone() }], Some(&[it.clone(), it.clone()])).await.unwrap());
        std::fs::remove_dir_all(dir).ok();
    }

    /// Where the store does not tell which of the two is right, neither is
    /// written on with a sum: the list is gone by as it was before lists had
    /// one, and upkeep deletes nothing by names that may not be the table's.
    #[tokio::test(flavor = "current_thread")]
    async fn a_list_and_a_manifest_the_store_does_not_decide_between_are_not_sealed() {
        for (gathered, how) in [(false, "order"), (true, "order"), (false, "gone"), (true, "gone"), (true, "copy")] {
            let what = format!("gathered {gathered}, {how}");
            let dir = std::env::temp_dir().join(format!("siglake-iceberg-undecided-test-{}", uuid::Uuid::now_v7().simple()));
            let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
            let table = table_at_rest(&dir, &store).await;
            // The first file of the gathered manifest, or of one that was not gathered.
            let manifest = table.manifests().iter().find(|manifest| is_gathered(&manifest.path) == gathered).unwrap();
            let path = table.manifest_files(manifest).await.unwrap()[0].path.clone();
            let named = &path[path.len() - "00-000001.parquet".len()..];
            let another = named.replace("00-0", "00-1");
            let says = |file: &str| match (how, file.find(named)) {
                // That its rows are in no order: its own footer says they are, and not that the table must say so.
                ("order", Some(at)) => format!("{}{}", &file[..at], file[at..].replacen("\"sorted\":true", "\"sorted\":false", 1)),
                ("order", None) => file.to_string(),
                // Another name than the manifest's: the store has neither, or the same file under both.
                _ => file.replace(named, &another),
            };
            let part = its_part(&store, &table);
            for name in ["metadata/v11.files.json.zst", CURRENT_LIST, &part] {
                let text = String::from_utf8(zstd::stream::decode_all(&std::fs::read(dir.join(name)).unwrap()[..]).unwrap()).unwrap();
                std::fs::write(dir.join(name), zstd::bulk::compress(says(&text).as_bytes(), 3).unwrap()).unwrap();
            }
            let file = |name: &str| dir.join(format!("data/01a2a7f6332ebe7feb37-{name}"));
            match how {
                "gone" => std::fs::remove_file(file(named)).unwrap(),
                "copy" => drop(std::fs::copy(file(named), file(&another)).unwrap()),
                _ => {}
            }
            forget_gathered(&store, &HashSet::new());
            let before = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().files;
            assert_ne!(before, read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().files, "{what}");
            forget_gathered(&store, &HashSet::new());
            stored_file(&dir, &store, 10);
            let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
            opened.append(&[counted(&store, 10)], None).await.unwrap();
            forget_gathered(&store, &HashSet::new());
            let after = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
            assert_eq!((after.version, after.listed, &after.files[..7]), (12, true, &before[..]), "{what}");
            let has_sum = |name: &str| std::fs::read(dir.join(name)).unwrap()[4] & 4 != 0;
            let names = if gathered { vec![part.as_str()] } else { vec!["metadata/v12.files.json.zst", CURRENT_LIST] };
            assert!(names.iter().all(|name| !has_sum(name)), "{what}");
            // Nor is it written again for that at each look, nor gathered, by a list that would have one.
            assert!(!opened.republish().await.unwrap(), "{what}");
            let manifest = opened.manifests().iter().find(|now| now.path == manifest.path).unwrap().clone();
            let refused = opened.regather(&[manifest.clone()], 10, &|_| false).await.unwrap_err().to_string();
            assert!(refused.contains("is not gathered"), "{what}: {refused}");
            let live = stored(&dir);
            tokio::time::sleep(Duration::from_millis(20)).await;
            let (ended, _) = one_look(&store, false).await;
            assert_eq!(ended.is_err(), how != "order", "{what}: {ended:?}");
            if ended.is_err() {
                assert_eq!(stored(&dir), live, "{what}");
            }
            // Once its files are merged into others nothing is in doubt, and the next list has a sum.
            if !gathered {
                let files = opened.manifest_files(&manifest).await.unwrap();
                let merged = DataFile { rows: files.iter().map(|file| file.rows).sum(), ..counted(&store, 11) };
                opened.replace(&[(manifest, files)], &[merged]).await.unwrap();
                assert!(has_sum("metadata/v13.files.json.zst") && has_sum(CURRENT_LIST), "{what}");
            }
            std::fs::remove_dir_all(dir).ok();
        }
    }

    /// A list without a sum that is a file short is what is damaged, though
    /// all that it says is so.
    #[tokio::test(flavor = "current_thread")]
    async fn a_list_that_is_a_file_short_is_passed_over() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-short-list-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let table = table_at_rest(&dir, &store).await;
        let truth = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().files;
        let part = its_part(&store, &table);
        for name in ["metadata/v11.files.json.zst", CURRENT_LIST, &part] {
            let mut list: Value = serde_json::from_slice(&zstd::stream::decode_all(&std::fs::read(dir.join(name)).unwrap()[..]).unwrap()).unwrap();
            let files = match name == part {
                true => &mut list["files"],
                false => list["manifests"].as_array_mut().unwrap().iter_mut().map(|manifest| &mut manifest["files"]).rfind(|files| !files.as_array().unwrap().is_empty()).unwrap(),
            };
            files.as_array_mut().unwrap().pop().unwrap();
            std::fs::write(dir.join(name), zstd::bulk::compress(list.to_string().as_bytes(), 3).unwrap()).unwrap();
        }
        forget_gathered(&store, &HashSet::new());
        let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert!(opened.republish().await.unwrap());
        for name in ["metadata/v11.files.json.zst", CURRENT_LIST, &part] {
            assert!(std::fs::read(dir.join(name)).unwrap()[4] & 4 != 0, "{name}");
        }
        forget_gathered(&store, &HashSet::new());
        let read = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert!(read.listed && read.files == truth, "{:?}", read.files);
        std::fs::remove_dir_all(dir).ok();
    }

    /// The lists of a table nobody commits to have a sum after upkeep has
    /// seen to them, and one of them that was damaged since is as it was.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_at_rest_has_its_lists_written_again_with_a_sum() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-unsummed-rest-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let part = its_part(&store, &table_at_rest(&dir, &store).await);
        let names = ["metadata/v11.files.json.zst", CURRENT_LIST, &part];
        let open = || async {
            forget_gathered(&store, &HashSet::new());
            Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap()
        };
        let mut table = open().await;
        assert!(table.republish().await.unwrap());
        let written = names.map(|name| std::fs::read(dir.join(name)).unwrap());
        for (name, bytes) in names.iter().zip(&written) {
            assert!(bytes[4] & 4 != 0, "{name} has no sum");
        }
        assert!(!table.republish().await.unwrap());
        for (name, bytes) in names.iter().zip(&written).skip(1) {
            std::fs::write(dir.join(name), changed(bytes, bytes.len() * 4)).unwrap();
            assert!(open().await.republish().await.unwrap(), "{name}");
            assert!(std::fs::read(dir.join(name)).unwrap() == *bytes, "{name}");
        }
        assert!(!open().await.republish().await.unwrap());
        std::fs::remove_dir_all(dir).ok();
    }

    /// Upkeep deletes nothing by the word of a version that names a file the
    /// store has not, one of another size than the version says, or one
    /// file twice, and says which file. Here one character of a commit's
    /// manifest is another, in the name of the table's sixth file or of its
    /// index: a name nothing has; the name of a file that is live; the name
    /// of one that was merged and is still there. The same where the
    /// manifest was gathered since, into a list that has a sum.
    #[tokio::test(flavor = "current_thread")]
    async fn upkeep_deletes_nothing_by_a_version_that_does_not_name_its_files() {
        for (gathered, dir_of, becomes) in [("", "data", "100006"), ("", "data", "000007"), ("", "data", "000002"), ("", "index", "100006"), ("", "index", "000002"), ("gathered", "data", "100006"), ("gathered", "data", "000002"), ("gathered", "index", "000007")] {
            let what = format!("the sixth {dir_of} file named {becomes} {gathered}");
            let dir = std::env::temp_dir().join(format!("siglake-iceberg-misnamed-test-{}", uuid::Uuid::now_v7().simple()));
            let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
            let mut table = table_at_rest(&dir, &store).await;
            let sixth = table.manifests()[2].clone();
            let manifest = dir.join(inside(&store, &sixth.path).unwrap());
            let mut bytes = std::fs::read(&manifest).unwrap();
            let named = format!("{dir_of}/01a2a7f6332ebe7feb37-00-000006.");
            let at: Vec<usize> = (0..bytes.len() - named.len()).filter(|&at| bytes[at..].starts_with(named.as_bytes())).collect();
            assert!(!at.is_empty(), "{what}");
            for at in at {
                bytes[at + named.len() - 7..at + named.len() - 1].copy_from_slice(becomes.as_bytes());
            }
            std::fs::write(&manifest, &bytes).unwrap();
            if !gathered.is_empty() {
                // By a handle that has nothing but the manifest to go by, as every release up to 1.0.2 gathered.
                table.listed.insert(sixth.path.clone(), Arc::new(decode_manifest(&bytes, Shape::Otel).unwrap()));
                table.regather(&[sixth], 10, &|_| false).await.unwrap().unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            // Snapshots leave the metadata first, as they do before a look.
            table.expire(now_ms()).await.unwrap().unwrap();
            // No list of a version's files: the manifests are all there is.
            for name in stored(&dir).iter().filter(|name| name.ends_with(".files.json.zst") && !name.contains("-g0.")) {
                std::fs::remove_file(dir.join(name)).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            let live: Vec<String> = stored(&dir).into_iter().filter(|name| !name.starts_with("metadata/")).collect();
            for _ in 0..2 {
                let (ended, _) = one_look(&store, false).await;
                let left = stored(&dir);
                let lost: Vec<&String> = live.iter().filter(|name| !left.contains(name) && !["1.", "2."].iter().any(|n| name.contains(&format!("00000{n}"))) && !name.contains("stray")).collect();
                assert!(lost.is_empty(), "{what}: {lost:?} deleted");
                let said = format!("{:#}", ended.expect_err(&what));
                assert!(said.contains(&format!("{dir_of}/01a2a7f6332ebe7feb37-00-{becomes}.")), "{what}: {said}");
            }
            std::fs::remove_dir_all(dir).ok();
        }
    }

    /// A gathered manifest that names one file twice, or one that another
    /// manifest names, names some other no longer, and nothing is deleted by
    /// it: where the files are of one size nothing else would tell.
    #[tokio::test(flavor = "current_thread")]
    async fn nothing_is_deleted_by_a_gathered_manifest_that_names_a_file_twice() {
        for twice in ["f2", "f3"] {
            let dir = std::env::temp_dir().join(format!("siglake-iceberg-twice-test-{}", uuid::Uuid::now_v7().simple()));
            let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
            let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            for sub in ["data", "index"] {
                std::fs::create_dir_all(dir.join(sub)).unwrap();
            }
            for n in 1..=3 {
                std::fs::write(dir.join(format!("data/f{n}.parquet")), [b'x'; 100]).unwrap();
                table.append(&[DataFile { path: store.url_for(&format!("data/f{n}.parquet")), size: 100, ..file(n) }], None).await.unwrap();
            }
            let sources = table.manifests()[..2].to_vec();
            table.regather(&sources, 10, &|_| false).await.unwrap().unwrap();
            // The manifest is all there is to go by.
            for name in stored(&dir).iter().filter(|name| name.ends_with(".files.json.zst")) {
                std::fs::remove_file(dir.join(name)).unwrap();
            }
            let gathered = table.manifests().iter().find(|manifest| is_gathered(&manifest.path)).unwrap();
            let manifest = dir.join(inside(&store, &gathered.path).unwrap());
            let mut bytes = std::fs::read(&manifest).unwrap();
            let at = (0..bytes.len()).find(|&at| bytes[at..].starts_with(b"data/f1.parquet")).unwrap();
            bytes[at..at + 7].copy_from_slice(format!("data/{twice}").as_bytes());
            std::fs::write(&manifest, bytes).unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
            let before = stored(&dir);
            let (ended, _) = one_look(&store, false).await;
            assert_eq!(stored(&dir), before, "{ended:?}");
            let said = format!("{:#}", ended.unwrap_err());
            assert!(said.contains(&format!("names data/{twice}.parquet twice")), "{said}");
            std::fs::remove_dir_all(dir).ok();
        }
    }

    /// The list beside one gathered manifest under the name of another's is
    /// whole and has a sum, and is still not gone by: it is not of as many
    /// files as the version says. Neither a writer nor upkeep takes it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_list_of_another_gathered_manifest_is_not_taken_for_ones_own() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-anothers-list-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = table_at_rest(&dir, &store).await;
        let three = its_part(&store, &table);
        let stood = table.manifests().to_vec();
        table.regather(&stood[2..4], 10, &|_| false).await.unwrap().unwrap();
        let gathered = table.manifests().iter().find(|of| stood.iter().all(|stood| stood.path != of.path)).unwrap();
        let two = part_name(&inside(&store, &gathered.path).unwrap()).unwrap();
        std::fs::copy(dir.join(&two), dir.join(&three)).unwrap();
        for name in stored(&dir).iter().filter(|name| name.ends_with(".files.json.zst") && !name.contains("-g0.")) {
            std::fs::remove_file(dir.join(name)).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        let before = stored(&dir);
        let (ended, _) = one_look(&store, false).await;
        assert_eq!(stored(&dir), before, "{ended:?}");
        forget_gathered(&store, &HashSet::new());
        let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        for said in [ended.unwrap_err(), opened.list_files().await.unwrap_err()] {
            assert!(format!("{said:#}").contains("lists 2 files of 20 rows, and the version that names it says 3 of 30"), "{said:#}");
        }
        std::fs::remove_dir_all(dir).ok();
    }

    /// A commit's manifest that no longer lists what the table's own list
    /// says it does is left out when others are gathered: another name of
    /// the table's own, of the file or its index, another size of either,
    /// other times, other rows, and one that cannot be read. Nothing of it
    /// is in what is written, the table is the same table to whoever reads
    /// it and to upkeep, and once the manifest is put back it is gathered.
    #[tokio::test(flavor = "current_thread")]
    async fn a_manifest_that_lists_other_files_than_the_tables_list_is_not_gathered() {
        type Change = fn(&Store, &mut DataFile);
        let changes: [(&str, Change); 8] = [
            ("name", |store, file| file.path = counted(store, 7).path),
            ("name of nothing", |store, file| file.path = store.url_for("data/01a2a7f6332ebe7feb37-00-100006.parquet")),
            ("index", |store, file| file.index = counted(store, 2).index.map(|index| IndexFile { size: 106, ..index })),
            ("index's size", |_, file| file.index.as_mut().unwrap().size += 1),
            ("size", |_, file| file.size -= 1),
            ("first time", |_, file| file.min_ts_ns += 1 << 40),
            ("last time", |_, file| file.max_ts_ns -= 1),
            ("rows", |_, file| file.rows += 1),
        ];
        for (what, change) in changes.iter().map(|(what, change)| (*what, Some(change))).chain([("nothing", None)]) {
            let dir = std::env::temp_dir().join(format!("siglake-iceberg-left-out-test-{}", uuid::Uuid::now_v7().simple()));
            let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
            table_at_rest(&dir, &store).await;
            // Its lists have a sum, and the versions whose lists had none are retired.
            Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap().expire(now_ms()).await.unwrap().unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
            one_look(&store, false).await.0.unwrap();
            let before = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
            let live: Vec<String> = stored(&dir).into_iter().filter(|name| !name.starts_with("metadata/")).collect();
            assert_eq!(live.len(), 14);
            let mut table = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
            let sources = table.manifests()[2..5].to_vec();
            let manifest = dir.join(inside(&store, &sources[0].path).unwrap());
            let whole = std::fs::read(&manifest).unwrap();
            let mut damaged = whole.clone();
            match change {
                Some(change) => {
                    let mut sixth = counted(&store, 6);
                    change(&store, &mut sixth);
                    damaged = encode_manifest(sources[0].added_snapshot_id, &[sixth], Shape::Otel, Partition::None);
                    assert!(damaged.len() == whole.len() && damaged != whole, "{what}");
                }
                None => damaged[0] ^= 1,
            }
            std::fs::write(&manifest, &damaged).unwrap();

            // The two others are gathered, whichever handle does it.
            let passed_over = lists_passed_over();
            table.regather(&sources, 10, &|_| false).await.unwrap().unwrap();
            assert!(lists_passed_over() > passed_over, "{what}");
            assert_eq!((table.version(), table.manifests().len()), (13, 4), "{what}");
            assert!(table.manifests().iter().any(|stays| stays.path == sources[0].path), "{what}");
            let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
            for table in [&mut table, &mut opened] {
                assert!(table.regather(&sources[..1], 10, &|_| false).await.unwrap().is_none(), "{what}");
            }
            // The table is what it was, and upkeep goes on.
            let sorted = |mut files: Vec<LiveFile>| {
                files.sort_by(|a, b| a.path.cmp(&b.path));
                files
            };
            let the_same = async || {
                forget_gathered(&store, &HashSet::new());
                let read = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
                assert_eq!((read.version, read.rows, sorted(read.files)), (13, before.rows, sorted(before.files.clone())), "{what}");
            };
            the_same().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            table.expire(now_ms()).await.unwrap().unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
            let (ended, [retired, ..]) = one_look(&store, false).await;
            assert_eq!((ended.map_err(|err| format!("{err:#}")), retired), (Ok(()), 2), "{what}");
            assert_eq!(stored(&dir).into_iter().filter(|name| !name.starts_with("metadata/")).collect::<Vec<_>>(), live, "{what}");

            // Put back, it is gathered as any other.
            std::fs::write(&manifest, &whole).unwrap();
            let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
            opened.regather(&sources[..1], 10, &|_| false).await.unwrap().unwrap();
            assert!(opened.manifests().iter().all(|stays| stays.path != sources[0].path), "{what}");
            let slow = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
            assert_eq!((slow.rows, sorted(slow.files)), (before.rows, sorted(before.files.clone())), "{what}");
            std::fs::remove_dir_all(dir).ok();
        }
    }

    /// Whichever one bit of a manifest is changed, it is refused or lists
    /// the very files it listed.
    #[test]
    fn a_manifest_with_any_bit_changed_is_refused_or_lists_the_same_files() {
        let dir = std::env::temp_dir().join("siglake-iceberg-bits-of-a-manifest");
        let store = Store::open(&SinkSpec::Local(dir), "us-west-2").unwrap().unwrap();
        let files = [counted(&store, 6), counted(&store, 7)];
        let bytes = encode_manifest(9, &files, Shape::Otel, Partition::None);
        let says = decode_manifest(&bytes, Shape::Otel).unwrap();
        let (mut refused, mut otherwise) = (0, 0);
        for bit in 0..bytes.len() * 8 {
            let bytes = changed(&bytes, bit);
            match entries_as_said(&bytes, &says, Shape::Otel, &store) {
                Ok((_, entries)) => assert!(entries.iter().map(|entry| &entry.file).eq(&says), "bit {bit}"),
                Err(_) => refused += 1,
            }
            // Two files, and not these.
            otherwise += usize::from(decode_manifest(&bytes, Shape::Otel).is_ok_and(|files| files != says && files.len() == 2));
        }
        assert!(refused > otherwise && otherwise > 500, "{refused} refused, {otherwise} by the list alone");
    }

    /// A manifest another keeper has gathered meanwhile is not called
    /// damaged by a handle that has not seen it: it is said to be gone from
    /// the table, and the next gathering is of what the table has then.
    #[tokio::test(flavor = "current_thread")]
    async fn a_manifest_another_keeper_has_gathered_is_gone_and_not_damaged() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-two-gather-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        table_at_rest(&dir, &store).await;
        let open = async || Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert!(open().await.seal().await.unwrap());
        let (mut one, mut other) = (open().await, open().await);
        let sources = one.manifests()[2..5].to_vec();
        other.append(&[counted(&store, 10)], None).await.unwrap();
        one.regather(&sources[..2], 10, &|_| false).await.unwrap().unwrap();
        for _ in 0..2 {
            // Before it has seen the other's version, and after.
            let err = other.regather(&sources, 10, &|_| false).await.unwrap_err();
            assert_eq!(err.downcast_ref::<Taken>().map(|taken| taken.0[0].clone()), Some(sources[0].path.clone()), "{err:#}");
        }
        other.regather(&sources[2..], 10, &|_| false).await.unwrap().unwrap();
        assert_eq!((other.manifests().iter().filter(|m| is_gathered(&m.path)).count(), other.total_rows()), (3, 90));
        std::fs::remove_dir_all(dir).ok();
    }

    /// The same where the changed character is one of the table's own
    /// location, so that a name leads out of the table: of a file or its
    /// index in a manifest, gathered since or not, and of the manifest list
    /// in a version's metadata. Such a file was passed over as none of the
    /// table's, and the table's own of that name deleted.
    #[tokio::test(flavor = "current_thread")]
    async fn upkeep_deletes_nothing_by_a_version_that_names_what_lies_outside_the_table() {
        for (gathered, of) in [("", "data"), ("", "index"), ("gathered", "data"), ("gathered", "index"), ("", "snap")] {
            let what = format!("the {of} {gathered}");
            let dir = std::env::temp_dir().join(format!("siglake-iceberg-outside-test-{}", uuid::Uuid::now_v7().simple()));
            let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
            let mut table = table_at_rest(&dir, &store).await;
            let sixth = table.manifests()[2].clone();
            // The last character of the table's directory where the name is.
            let lead_out = |object: std::path::PathBuf, name: &str| {
                let mut bytes = std::fs::read(&object).unwrap();
                let named = format!("{}/{name}", dir.display());
                let at: Vec<usize> = (0..bytes.len() - named.len()).filter(|&at| bytes[at..].starts_with(named.as_bytes())).collect();
                assert!(!at.is_empty(), "{what}");
                for at in at {
                    bytes[at + dir.display().to_string().len() - 1] ^= 1;
                }
                std::fs::write(&object, &bytes).unwrap();
            };
            let mut manifest = inside(&store, &sixth.path).unwrap();
            if !gathered.is_empty() {
                let stood = table.manifests().to_vec();
                table.regather(&[sixth.clone()], 10, &|_| false).await.unwrap().unwrap();
                manifest = inside(&store, &table.manifests().iter().find(|of| stood.iter().all(|stood| stood.path != of.path)).unwrap().path).unwrap();
                std::fs::remove_file(dir.join(part_name(&manifest).unwrap())).unwrap();
            }
            if of != "snap" {
                lead_out(dir.join(manifest), &format!("{of}/01a2a7f6332ebe7feb37-00-000006."));
            }
            if of == "data" && gathered.is_empty() {
                // Nor is what such a manifest lists put into a new one, which has a list with a checksum.
                let (before, bytes) = (stored(&dir), std::fs::read(dir.join(inside(&store, &sixth.path).unwrap())).unwrap());
                let said = format!("{:#}", entries_as_said(&bytes, &table.listed[&sixth.path], Shape::Otel, &store).err().expect("gone by"));
                assert!(said.contains("000006.parquet") && said.contains("is outside the table"), "{said}");
                assert!(table.regather(&[sixth], 10, &|_| false).await.unwrap().is_none());
                assert_eq!(stored(&dir), before);
            }
            table.expire(now_ms()).await.unwrap().unwrap();
            if of == "snap" {
                lead_out(dir.join(format!("metadata/v{}.metadata.json", table.version())), "metadata/snap-");
            }
            for name in stored(&dir).iter().filter(|name| name.ends_with(".files.json.zst") && !name.contains("-g0.")) {
                std::fs::remove_file(dir.join(name)).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            let before = stored(&dir);
            for _ in 0..2 {
                let (ended, _) = one_look(&store, false).await;
                assert_eq!(stored(&dir), before, "{what}: {ended:?}");
                let said = format!("{:#}", ended.expect_err(&what));
                assert!(said.contains("outside the table"), "{what}: {said}");
            }
            std::fs::remove_dir_all(dir).ok();
        }
    }

    /// The same of a version that is neither the newest nor to be retired
    /// yet: what the version before it has and it does not name is not
    /// deleted, and the look says what it names that is not there. Of a
    /// version that is itself retired, nothing goes that the newest names,
    /// nor a file of another size than the version says. And while the
    /// oldest version is one that names what is not there, no file is looked
    /// for that no version names: it may be the one it was written to name.
    #[tokio::test(flavor = "current_thread")]
    async fn a_damaged_version_before_the_newest_has_upkeep_delete_no_file_of_another() {
        for (damaged, becomes) in [(7, "100005"), (7, "000002"), (2, "000007"), (2, "000005"), (7, "oldest")] {
            let what = format!("a file of version {damaged} named {becomes}");
            let (oldest, becomes) = if becomes == "oldest" { (7, "100005") } else if damaged == 2 { (2, becomes) } else { (1, becomes) };
            let dir = std::env::temp_dir().join(format!("siglake-iceberg-between-test-{}", uuid::Uuid::now_v7().simple()));
            let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
            for sub in ["data", "index"] {
                std::fs::create_dir_all(dir.join(sub)).unwrap();
            }
            (1..=7).for_each(|n| stored_file(&dir, &store, n));
            let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            for n in 1..=5 {
                table.append(&[counted(&store, n)], None).await.unwrap();
            }
            // The first file leaves at version 7, the fifth at version 8: into the sixth and the seventh.
            for (n, by) in [(1, 6), (5, 7)] {
                let groups = table.list_files().await.unwrap();
                let at = groups.iter().position(|files| files[0].path == counted(&store, n).path).unwrap();
                let replaced = vec![(table.manifests()[at].clone(), groups[at].as_ref().clone())];
                table.replace(&replaced, &[counted(&store, by)]).await.unwrap();
            }
            assert_eq!(table.version(), 8);
            tokio::time::sleep(Duration::from_millis(20)).await;
            table.expire(now_ms()).await.unwrap().unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
            for before in 1..oldest {
                std::fs::remove_file(dir.join(format!("metadata/v{before}.metadata.json"))).unwrap();
            }
            let list = |version: u64| dir.join(format!("metadata/v{version}.files.json.zst"));
            let file = if damaged == 2 { "000001" } else { "000005" };
            let text = String::from_utf8(zstd::stream::decode_all(&std::fs::read(list(damaged)).unwrap()[..]).unwrap()).unwrap();
            assert!(text.contains(&format!("-00-{file}.")), "{text}");
            std::fs::write(list(damaged), list_frame(text.replace(&format!("-00-{file}."), &format!("-00-{becomes}.")).as_bytes()).unwrap()).unwrap();
            let keep = Duration::from_secs(if oldest == 7 { 3600 } else { 0 });
            let (ended, found) = a_look(&store, keep, false).await;
            let left = stored(&dir);
            let there = |n: u64| ["data", "index"].iter().all(|sub| left.iter().any(|name| name.starts_with(sub) && name.contains(&format!("-00-00000{n}."))));
            assert!([2, 3, 4, 6, 7].into_iter().all(there), "{what}: {left:?}");
            if damaged == 7 {
                let said = format!("{:#}", ended.expect_err(&what));
                assert!(said.contains("version 7") && said.contains(&format!("-00-{becomes}.")), "{what}: {said}");
                assert!(there(5), "{what}: {left:?}");
            } else {
                // The first file goes with version 6 and the fifth with version 7, once each.
                assert!(ended.is_ok() && found[..3] == [7, 2, 2] && !there(1) && !there(5), "{what}: {ended:?}, {found:?}, {left:?}");
            }
            std::fs::remove_dir_all(dir).ok();
        }
    }

    /// A version whose metadata names snapshots, and not the one it says is
    /// its current, is no empty table: nothing is deleted by it, and no
    /// writer goes on from it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_version_without_the_snapshot_it_says_it_has_is_refused() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-snapshot-gone-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let table = table_at_rest(&dir, &store).await;
        let current = table.state.current_snapshot().unwrap()["snapshot-id"].as_i64().unwrap();
        let newest = dir.join("metadata/v11.metadata.json");
        let sound = std::fs::read_to_string(&newest).unwrap();
        for (from, to) in [(format!("\"current-snapshot-id\":{current}"), format!("\"current-snapshot-id\":{}", current ^ 1)), ("\"current-snapshot-id\"".to_string(), "\"current-snapshot-if\"".to_string())] {
            assert_eq!(sound.matches(&from).count(), 1);
            std::fs::write(&newest, sound.replace(&from, &to)).unwrap();
            let before = stored(&dir);
            let (ended, _) = one_look(&store, false).await;
            assert_eq!(stored(&dir), before, "{to}");
            assert!(format!("{:#}", ended.unwrap_err()).contains("version 11"), "{to}");
            assert!(Table::open(store.clone(), TableOptions::default()).await.is_err(), "{to}");
            assert!(read_snapshot_from_manifests(&store, Shape::Otel).await.is_err(), "{to}");
        }
        std::fs::remove_dir_all(dir).ok();
    }

    /// A table without a catalog whose newest metadata file is gone, its
    /// hint still naming that version, or a list of that version's files
    /// still there: no writer, and no merge, goes on from the version
    /// before, and upkeep deletes nothing, in words that name the file.
    /// What the lost version added would be nobody's a day later. A reader
    /// answers by the lists of the lost version, and where they are gone
    /// too it is told the same.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_whose_newest_metadata_is_gone_is_not_gone_on_from() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-newest-gone-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let table = table_at_rest(&dir, &store).await;
        std::fs::remove_file(dir.join("metadata/v11.metadata.json")).unwrap();
        let before = stored(&dir);
        let lost = |said: anyhow::Error| {
            let said = format!("{said:#}");
            assert!(said.contains("metadata/v11.metadata.json"), "{said}");
        };
        let nobody = || async {
            lost(Table::open(store.clone(), TableOptions::default()).await.err().expect("opened"));
            lost(Table::open_or_create(store.clone(), TableOptions::default()).await.err().expect("opened"));
            lost(Table::made_as(&store).await.unwrap_err());
            lost(read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap_err());
        };
        nobody().await;
        lost(one_look(&store, false).await.0.unwrap_err());
        assert_eq!(stored(&dir), before);
        forget_gathered(&store, &HashSet::new());
        let read = read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap().0;
        assert_eq!((read.version, read.rows), (11, table.total_rows()));
        // The hint fell behind: upkeep has the version's list to tell by.
        std::fs::write(dir.join("metadata/version-hint.text"), "10").unwrap();
        lost(one_look(&store, false).await.0.unwrap_err());
        assert_eq!(stored(&dir), before);
        std::fs::write(dir.join("metadata/version-hint.text"), "11").unwrap();
        for name in ["metadata/v11.files.json.zst", CURRENT_LIST] {
            std::fs::remove_file(dir.join(name)).unwrap();
        }
        let before = stored(&dir);
        nobody().await;
        lost(read_snapshot(&store, Shape::Otel).await.unwrap_err());
        lost(read_snapshot_first(&store, Shape::Otel).await.map(|_| ()).unwrap_err());
        lost(one_look(&store, false).await.0.unwrap_err());
        // And no table is made anew over one that had that version alone.
        for name in stored(&dir).iter().filter(|name| name.ends_with(".metadata.json")) {
            std::fs::remove_file(dir.join(name)).unwrap();
        }
        nobody().await;
        assert_eq!(stored(&dir), before.into_iter().filter(|name| !name.ends_with(".metadata.json")).collect::<Vec<_>>());
        std::fs::remove_dir_all(dir).ok();
    }

    /// What an operator does about it: the version to go on from is named,
    /// and must be the newest that is left. From there the table is as any.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_goes_on_from_an_older_version_when_told_which() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-go-on-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = table_at_rest(&dir, &store).await;
        let before = stored(&dir);
        let told = |version: u64| {
            let store = store.clone();
            async move { format!("{:#}", Table::go_on_from(&store, TableOptions::default(), version).await.unwrap_err()) }
        };
        assert!(told(11).await.contains("none after it is lost"));
        stored_file(&dir, &store, 10);
        table.append(&[counted(&store, 10)], None).await.unwrap();
        let stays: Vec<String> = stored(&dir).into_iter().filter(|name| name != "metadata/v12.metadata.json").collect();
        std::fs::remove_file(dir.join("metadata/v12.metadata.json")).unwrap();
        for not in [10, 12] {
            assert!(told(not).await.contains("is 11, and not"));
        }
        assert_eq!(stored(&dir), stays);
        assert_eq!(Table::go_on_from(&store, TableOptions::default(), 11).await.unwrap(), 12);
        forget_gathered(&store, &HashSet::new());
        // Before anyone writes the newest list again a reader finds none, and goes by the version's own.
        assert!(!dir.join(CURRENT_LIST).exists());
        let read = read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap().0;
        assert_eq!((read.version, read.rows), (11, 80));
        let mut table = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!((table.version(), table.total_rows()), (11, 80));
        assert!(table.republish().await.unwrap());
        let now = read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap().0;
        assert_eq!((now.version, now.rows, now.listed), (11, 80, true));
        // What is there beside what was before the commit is what the commit stored; its lists are gone.
        assert!(before.iter().all(|name| stored(&dir).contains(name)));
        assert!(!stored(&dir).contains(&"metadata/v12.files.json.zst".to_string()));
        stored_file(&dir, &store, 11);
        table.append(&[counted(&store, 11)], None).await.unwrap();
        let now = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((now.version, now.rows, now.files.len()), (12, 90, 8));
        assert!(now.files.iter().all(|file| file.path != counted(&store, 10).path));
        std::fs::remove_dir_all(dir).ok();
    }

    /// A table that is not of the shape it is told as, or not divided so, is
    /// not gone on from, and its hint and every list stay: `siglake file-list`
    /// takes it for one of logs that is not divided unless it is told, and the
    /// words that send an operator there name what to tell it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_told_as_another_kind_is_not_gone_on_from_and_keeps_its_lists() {
        const KINDS: [(Shape, Partition, &str); 4] = [
            (Shape::Otel, Partition::None, "--go-on-from 2`"),
            (Shape::Traces, Partition::None, "--go-on-from 2 --shape traces`"),
            (Shape::Otel, Partition::Day, "--go-on-from 2 --partition day`"),
            (Shape::Metrics, Partition::Day, "--go-on-from 2 --shape metrics --partition day`"),
        ];
        let of = |shape: Shape, partition: Partition| TableOptions { shape, partition, ..Default::default() };
        for (shape, partition, told) in KINDS {
            let dir = std::env::temp_dir().join(format!("siglake-iceberg-go-on-kind-test-{}", uuid::Uuid::now_v7().simple()));
            let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
            for sub in ["data", "index"] {
                std::fs::create_dir_all(dir.join(sub)).unwrap();
            }
            let mut table = Table::open_or_create(store.clone(), of(shape, partition)).await.unwrap();
            for nth in 1..=2 {
                // Of the day of its rows, where the table is divided by day.
                table.append(&[DataFile { day: (partition == Partition::Day).then_some(19_675), ..file(nth) }], None).await.unwrap();
            }
            std::fs::remove_file(dir.join("metadata/v3.metadata.json")).unwrap();
            let lists = ["metadata/v3.files.json.zst", CURRENT_LIST, "metadata/version-hint.text"];
            let all = || stored(&dir).into_iter().map(|name| (std::fs::read(dir.join(&name)).unwrap(), name)).collect::<Vec<_>>();
            let before = all();
            assert!(lists.iter().all(|list| before.iter().any(|(_, name)| name == list)), "{told}");
            let said = format!("{:#}", Table::open(store.clone(), of(shape, partition)).await.err().expect("opened"));
            assert!(said.contains(told), "{told}: {said}");
            for (other, divided, _) in KINDS.into_iter().filter(|(other, divided, _)| (*other, *divided) != (shape, partition)) {
                let said = format!("{:#}", Table::go_on_from(&store, of(other, divided), 2).await.unwrap_err());
                assert!(said.contains(&format!("is one of --shape {shape} and --partition {partition},")), "{told}: {said}");
                assert!(before == all(), "{told}: something was taken away as of {other}, {divided}");
            }
            assert_eq!(Table::go_on_from(&store, of(shape, partition), 2).await.unwrap(), 3, "{told}");
            assert!(lists.iter().all(|list| !dir.join(list).exists()), "{told}");
            let table = Table::open(store.clone(), of(shape, partition)).await.unwrap().unwrap();
            assert_eq!((table.version(), table.total_rows()), (2, 10), "{told}");
            std::fs::remove_dir_all(dir).ok();
        }
    }

    /// No honest state of a table has its hint above its newest version:
    /// three writers commit as fast as they can beside an upkeep that keeps
    /// no version, so that names are freed under them, and whoever opens
    /// the table meanwhile, by its hint or with the hint far behind, finds
    /// it whole every time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_table_under_commits_and_upkeep_is_never_taken_for_one_that_lost_its_newest() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-hint-order-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        for sub in ["data", "index"] {
            std::fs::create_dir_all(dir.join(sub)).unwrap();
        }
        Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let writers: Vec<_> = (0..3u64)
            .map(|writer| {
                let (dir, store) = (dir.clone(), store.clone());
                tokio::spawn(async move {
                    let mut table = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
                    for n in 0..40 {
                        let n = 100 * (writer + 1) + n;
                        stored_file(&dir, &store, n);
                        table.append(&[counted(&store, n)], None).await.unwrap();
                    }
                })
            })
            .collect();
        let mut looks = 0;
        while writers.iter().any(|writer| !writer.is_finished()) {
            let mut report = crate::upkeep::Report::default();
            crate::upkeep::retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
            assert!(Table::load_latest(&store, None).await.unwrap().is_some());
            read_snapshot_from_manifests(&store, Shape::Otel).await.ok();
            looks += 1;
        }
        for writer in writers {
            writer.await.unwrap();
        }
        assert!(looks > 3, "{looks}");
        assert_eq!(Table::open(store, TableOptions::default()).await.unwrap().unwrap().total_rows(), 1200);
        std::fs::remove_dir_all(dir).ok();
    }

    /// A gathered manifest the store gives short, ending where its header
    /// ends, whose list of files beside it fails its sum: it lists no file,
    /// and is refused by its name. Upkeep that took it for a manifest of no
    /// files would delete those it lists.
    #[tokio::test(flavor = "current_thread")]
    async fn a_gathered_manifest_the_store_gives_short_is_refused() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-gathered-short-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = table_at_rest(&dir, &store).await;
        stored_file(&dir, &store, 10);
        table.append(&[counted(&store, 10)], None).await.unwrap();
        let part = its_part(&store, &table);
        let manifest = part.replace(".files.json.zst", ".avro");
        let (bytes, list) = (std::fs::read(dir.join(&manifest)).unwrap(), std::fs::read(dir.join(&part)).unwrap());
        let header = bytes.windows(16).position(|at| at == &bytes[bytes.len() - 16..]).unwrap() + 16;
        std::fs::write(dir.join(&manifest), &bytes[..header]).unwrap();
        std::fs::write(dir.join(&part), changed(&list, list.len() * 4)).unwrap();
        // By a list of the version that has a sum, and by its manifests.
        for lists in [true, false] {
            if !lists {
                std::fs::remove_file(dir.join("metadata/v12.files.json.zst")).unwrap();
            }
            let before = stored(&dir);
            let (ended, _) = one_look(&store, false).await;
            let left = stored(&dir);
            assert!(before.iter().filter(|name| name.contains("-00-") && !name.contains("00001.") && !name.contains("00002.")).all(|name| left.contains(name)), "{lists}: {left:?}");
            let said = format!("{:#}", ended.unwrap_err());
            assert!(said.contains(&manifest), "{lists}: {said}");
            forget_gathered(&store, &HashSet::new());
            let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
            let said = format!("{:#}", opened.list_files().await.unwrap_err());
            assert!(said.contains(&manifest), "{lists}: {said}");
        }
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_table_keeps_the_shape_it_was_created_with() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let spans = TableOptions { shape: Shape::Traces, ..Default::default() };
        let mut table = Table::open_or_create(store.clone(), spans).await.unwrap();
        table.append(&[file(1)], None).await.unwrap();

        let doc: Value = serde_json::from_slice(&std::fs::read(dir.join("metadata/v2.metadata.json")).unwrap()).unwrap();
        let order: Vec<i64> = doc["sort-orders"][1]["fields"].as_array().unwrap().iter().map(|f| f["source-id"].as_i64().unwrap()).collect();
        assert_eq!(order, vec![1]);
        // The manifest names the columns of its own shape.
        let manifest = std::fs::read_dir(dir.join("metadata")).unwrap().map(|e| e.unwrap().path()).find(|p| p.to_string_lossy().ends_with("-m0.avro")).unwrap();
        let bytes = std::fs::read(manifest).unwrap();
        let parsed = read_container(&bytes).unwrap();
        assert!(parsed.meta_str("schema").unwrap().contains("\"name\":\"span_name\""));

        assert_eq!(Table::open_or_create(store.clone(), spans).await.unwrap().total_rows(), 10);
        let err = Table::open_or_create(store, TableOptions::default()).await.err().expect("the other shape is refused");
        assert!(err.to_string().contains("otel shape"), "{err}");
        std::fs::remove_dir_all(dir).ok();
    }

    /// An events table, as siglake 0.5 made them and the releases to 1.0.2
    /// wrote them, is refused by all that opens a table, by its columns
    /// and by its file list, and nothing of it is changed: its columns are no
    /// other shape's, and its rows read as another's would be wrong.
    #[tokio::test(flavor = "current_thread")]
    async fn an_events_table_is_refused_in_plain_words_and_left_as_it_is() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap().append(&[file(1)], None).await.unwrap();
        // Its metadata and its lists as such a table has them.
        let columns: Vec<Value> = EVENTS_COLUMNS.iter().zip(1..).map(|(name, id)| {
            json!({"id": id, "name": name, "required": *name != "attributes", "type": match *name { "timestamp" => "timestamptz", "timestamp_ns" => "long", _ => "string" }})
        }).collect();
        for entry in std::fs::read_dir(dir.join("metadata")).unwrap() {
            let path = entry.unwrap().path();
            let (name, bytes) = (path.file_name().unwrap().to_string_lossy().into_owned(), std::fs::read(&path).unwrap());
            if name.ends_with(".metadata.json") {
                let mut doc: Value = serde_json::from_slice(&bytes).unwrap();
                doc["schemas"][0]["fields"] = json!(columns);
                std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
            } else if name.ends_with(".files.json.zst") {
                let mut list: Value = serde_json::from_slice(&zstd::stream::decode_all(&bytes[..]).unwrap()).unwrap();
                assert_eq!(list["shape"], json!("otel"));
                list["shape"] = json!("events");
                std::fs::write(&path, zstd::bulk::compress(&serde_json::to_vec(&list).unwrap(), 3).unwrap()).unwrap();
            }
        }
        let all = || {
            let mut all: Vec<(std::path::PathBuf, Vec<u8>)> = std::fs::read_dir(dir.join("metadata")).unwrap().map(|entry| entry.unwrap().path()).map(|path| (path.clone(), std::fs::read(path).unwrap())).collect();
            all.sort();
            all
        };
        let refused = |what: &str, said: Option<anyhow::Error>| {
            let said = said.unwrap_or_else(|| panic!("{what}: an events table is taken")).to_string();
            assert!(said.contains("is an events table") && said.contains("neither reads nor writes one") && said.contains(&store.url), "{what}: {said}");
        };
        // First as it is, then with its lists gone, by its metadata alone.
        for lists in [true, false] {
            let before = all();
            assert!(before.len() >= 4, "{}", before.len());
            refused("what it was made as", Table::made_as(&store).await.err());
            for shape in [Shape::Otel, Shape::Traces, Shape::Metrics] {
                let options = TableOptions { shape, ..Default::default() };
                refused("a writer that opens it", Table::open(store.clone(), options).await.err());
                refused("a writer that would make it", Table::open_or_create(store.clone(), options).await.err());
                refused("a reader's first look", read_snapshot_first(&store, shape).await.err());
                refused("a reader", read_snapshot(&store, shape).await.err());
            }
            assert!(before == all(), "with its lists {lists}: something of it was changed");
            // Nor where its newest metadata is lost and it is to go on from the version before.
            if lists {
                let newest = dir.join("metadata/v2.metadata.json");
                let bytes = std::fs::read(&newest).unwrap();
                std::fs::remove_file(&newest).unwrap();
                let left = all();
                for shape in [Shape::Otel, Shape::Traces, Shape::Metrics] {
                    refused("whoever has it go on", Table::go_on_from(&store, TableOptions { shape, ..Default::default() }, 1).await.err());
                }
                assert!(left == all(), "its lists were taken away");
                std::fs::write(&newest, bytes).unwrap();
            }
            for path in before.iter().map(|(path, _)| path).filter(|path| path.to_string_lossy().ends_with(".files.json.zst")) {
                std::fs::remove_file(path).unwrap();
            }
        }
        assert!("events".parse::<Shape>().unwrap_err().to_string().contains("no shape of this release"));
        std::fs::remove_dir_all(dir).ok();
    }

    /// A small file of log records, as a worker writes one: one in four is
    /// of no trace.
    fn small_file(rows: u64, first_ts_ns: i64) -> crate::parquet_out::EncodedFile {
        use crate::parquet_out::{encode, writer_properties, ParquetOptions};
        use crate::pb::{put_bytes, put_fixed64};
        let mut records = crate::otlp::Rows::new(Shape::Otel);
        for i in 0..rows {
            let field = |field: u32, bytes: &[u8]| {
                let mut out = Vec::new();
                put_bytes(&mut out, field, bytes);
                out
            };
            let mut record = Vec::new();
            put_fixed64(&mut record, 1, first_ts_ns as u64 + i * 1_000);
            record.extend(field(5, &field(1, format!("request {i} served").as_bytes())));
            if i % 4 != 0 {
                record.extend(field(9, &[i as u8; 16]));
            }
            let name = [field(1, b"service.name"), field(2, &field(1, format!("host-{}", i % 3).as_bytes()))].concat();
            let request = field(1, &[field(1, &field(1, &name)), field(2, &field(2, &record))].concat());
            assert_eq!(records.decode(&request), 1);
        }
        let (batch, _) = records.finish();
        encode(&batch, &writer_properties(&ParquetOptions::default(), Shape::Otel).unwrap(), 0, Vec::new()).unwrap()
    }

    #[test]
    fn column_figures_come_from_the_footer() {
        let first = 1_758_585_600_000_000_000;
        let stats = ColumnStats::from_footer(&small_file(8, first).metadata);
        // Every column that is a value and no map or list, and the parts of
        // those that are.
        let of = |entries: &[(i32, i64)], id: i32| entries.iter().find(|e| e.0 == id).map(|e| e.1);
        let ids: Vec<i32> = stats.sizes.iter().map(|e| e.0).collect();
        assert!(ids.is_sorted() && [1, 2, 9, 10].iter().all(|id| ids.contains(id)), "{ids:?}");
        assert!(stats.sizes.iter().all(|&(_, bytes)| bytes > 0));
        // Two of the eight rows are of no trace; nothing else is null.
        for (id, name, nulls) in [(1, "timestamp", 0), (2, "timestamp_ns", 0), (4, "trace_id", 2), (9, "service_name", 0), (10, "body", 0)] {
            assert_eq!(schema_json(Shape::Otel)["fields"][id as usize - 1]["name"], json!(name));
            assert_eq!((of(&stats.values, id), of(&stats.nulls, id)), (Some(8), Some(nulls)), "{name}");
        }
        let bound = |bounds: &[(i32, Vec<u8>)], id: i32| bounds.iter().find(|b| b.0 == id).map(|b| b.1.clone());
        assert_eq!(bound(&stats.lower, 2), Some(first.to_le_bytes().to_vec()));
        assert_eq!(bound(&stats.upper, 2), Some((first + 7_000).to_le_bytes().to_vec()));
        assert_eq!(bound(&stats.lower, 1), Some((first / 1000).to_le_bytes().to_vec()));
        assert_eq!(bound(&stats.lower, 9), Some(b"host-0".to_vec()));
        assert_eq!(bound(&stats.upper, 9), Some(b"host-2".to_vec()));
        assert_eq!(bound(&stats.upper, 10), Some(b"request 7 served".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_table_divided_by_day_records_each_files_day() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let by_day = TableOptions { partition: Partition::Day, ..Default::default() };
        let mut table = Table::open_or_create(store.clone(), by_day).await.unwrap();
        let stats = ColumnStats::from_footer(&small_file(8, 1_758_585_600_000_000_000).metadata);
        let files: Vec<DataFile> = [20_354, 20_356].into_iter().map(|day| DataFile { day: Some(day), stats: Some(stats.clone()), ..file(1) }).collect();
        table.append(&files, None).await.unwrap();

        let doc: Value = serde_json::from_slice(&std::fs::read(dir.join("metadata/v2.metadata.json")).unwrap()).unwrap();
        assert_eq!(
            doc["partition-specs"],
            json!([{"spec-id": 0, "fields": [{"name": "day_ts", "transform": "day", "source-id": 1, "field-id": 1000}]}])
        );
        assert_eq!(doc["last-partition-id"], json!(1000));

        // The manifest: each entry carries its day, then its column figures.
        let manifest = std::fs::read_dir(dir.join("metadata")).unwrap().map(|e| e.unwrap().path()).find(|p| p.to_string_lossy().ends_with("-m0.avro")).unwrap();
        let bytes = std::fs::read(manifest).unwrap();
        let parsed = read_container(&bytes).unwrap();
        assert_eq!(parsed.meta_str("avro.schema"), Some(MANIFEST_ENTRY_SCHEMA_DAY));
        assert_eq!(parsed.meta_str("partition-spec"), Some(DAY_PARTITION_SPEC));
        let mut d = Decoder::new(parsed.blocks[0].1);
        assert_eq!(d.int().unwrap(), 1);
        let _ = (d.opt_long().unwrap(), d.opt_long().unwrap(), d.opt_long().unwrap());
        assert_eq!(d.int().unwrap(), 0);
        let _ = (d.string().unwrap(), d.string().unwrap());
        assert_eq!(d.opt_long().unwrap(), Some(20_354));
        assert_eq!((d.long().unwrap(), d.long().unwrap()), (10, 1001));
        assert!(d.is_some().unwrap());
        assert_eq!(d.block_len().unwrap(), stats.sizes.len());
        assert_eq!((d.int().unwrap(), d.long().unwrap()), stats.sizes[0]);

        // The manifest list says which days the manifest holds.
        let list = std::fs::read_dir(dir.join("metadata")).unwrap().map(|e| e.unwrap().path()).find(|p| p.to_string_lossy().contains("snap-")).unwrap();
        assert_eq!(decode_manifest_list(&std::fs::read(list).unwrap()).unwrap()[0].days, Some((20_354, 20_356)));

        assert_eq!(Table::open_or_create(store.clone(), by_day).await.unwrap().total_rows(), 20);
        let undivided = TableOptions { partition: Partition::None, ..by_day };
        let err = Table::open_or_create(store, undivided).await.err().expect("the other partitioning is refused");
        assert!(err.to_string().contains("--partition none"), "{err}");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn late_files_are_listed_in_a_manifest_of_their_own() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let late = |n: u64| DataFile { path: format!("file:///tmp/t/data/late-f{n}.parquet"), ..file(n) };

        // A commit without late files is one manifest, as it was.
        table.append(&[file(1), file(2)], None).await.unwrap();
        assert_eq!(table.manifests().len(), 1);
        // One with both is two, under one snapshot and one sequence number.
        let outcome = table.append(&[file(3), late(4), file(5), late(6)], None).await.unwrap();
        assert_eq!((outcome.version, table.manifests().len()), (3, 3));
        let (own, of_late) = (&table.manifests()[1], &table.manifests()[2]);
        assert_eq!((own.added_files, own.added_rows, of_late.added_files, of_late.added_rows), (2, 80, 2, 100));
        assert_eq!((own.added_snapshot_id, own.sequence_number), (of_late.added_snapshot_id, of_late.sequence_number));
        assert_ne!(own.path, of_late.path);
        assert!(manifest_writer(&of_late.path).is_none() && of_late.path.ends_with("-m0.avro"));
        let listed = table.list_files().await.unwrap();
        let late_of = |files: &[LiveFile]| files.iter().map(|f| crate::batch::is_late(&f.path)).collect::<Vec<bool>>();
        assert_eq!((late_of(&listed[0]), late_of(&listed[1]), late_of(&listed[2])), (vec![false, false], vec![false, false], vec![true, true]));
        // A commit of late files alone is one manifest again.
        table.append(&[late(7)], None).await.unwrap();
        assert_eq!(table.manifests().len(), 4);

        // Another reader of the table finds every file, and the totals.
        let snapshot = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((snapshot.version, snapshot.rows, snapshot.files.len()), (4, 280, 7));
        let reopened = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!((reopened.total_rows(), reopened.manifests().len()), (280, 4));

        // What takes files' place is listed by lane as well: the late rows
        // of each day in a manifest of their own, those of several days in
        // another and those of thin days in a third.
        use crate::batch::Lane;
        let of = |name: &str, first_day: i64, last_day: i64, n: u64| DataFile { path: format!("file:///tmp/t/data/{name}.parquet"), min_ts_ns: first_day * crate::batch::DAY_NS + 5, max_ts_ns: last_day * crate::batch::DAY_NS + 9, ..file(n) };
        let listed = table.list_files().await.unwrap();
        let replaced: Vec<(ManifestRef, Vec<LiveFile>)> = [2, 3].into_iter().map(|at| (table.manifests()[at].clone(), listed[at].as_ref().clone())).collect();
        let added = [of("late-f-a", 3, 3, 3), of("late-f-b", 4, 4, 2), of("late-f-c", 3, 3, 1), of("late-m-x", 3, 5, 5), of("late-thin-f-d", 1, 9, 6)];
        let outcome = table.replace(&replaced, &added).await.unwrap();
        assert_eq!((outcome.version, table.total_rows(), table.manifests().len()), (5, 280, 6));
        let listed = table.list_files().await.unwrap();
        let mut lanes: Vec<(Lane, usize, i32)> = Vec::new();
        for (manifest, files) in table.manifests().iter().zip(&listed) {
            let of: std::collections::BTreeSet<Lane> = files.iter().map(|f| crate::batch::lane(&f.path, f.min_ts_ns, f.max_ts_ns)).collect();
            assert_eq!(of.len(), 1, "{of:?}");
            lanes.push((*of.iter().next().unwrap(), files.len(), manifest.deleted_files));
        }
        lanes.sort();
        // The files taken out are listed once, with the first.
        assert_eq!(lanes.iter().map(|(lane, files, _)| (*lane, *files)).collect::<Vec<_>>(), [(Lane::Own, 2), (Lane::Own, 2), (Lane::Mixed, 1), (Lane::Thin, 1), (Lane::Day(3), 2), (Lane::Day(4), 1)]);
        assert_eq!(lanes.iter().map(|(_, _, deleted)| *deleted).sum::<i32>(), 3);
        let snapshot = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((snapshot.version, snapshot.rows, snapshot.files.len()), (5, 280, 9));
        std::fs::remove_dir_all(dir).ok();
    }

    /// A manifest list, and a manifest, that the store gives shorter than
    /// they were written, ending where the Avro header ends: each is then
    /// a whole container, of no manifests or of no files. Whoever takes a
    /// version from the list, or the files of a manifest that is not a
    /// gathered one from the manifest, refuses it in words that name the
    /// table and both counts: a writer that opens the table, upkeep working
    /// out what a version names, a handle that lists or gathers its
    /// manifests. So is a list refused that counts more rows than its
    /// snapshot says, and a manifest longer than its list says.
    ///
    /// A compactor of 1.0.1 went on from such a list. Its commit kept the
    /// snapshot and the list; the file list it wrote of the new version
    /// named no file, upkeep went by that, and deleted every data file of
    /// the table. Upkeep goes by a version's file list only where the list
    /// counts the rows it says itself and the snapshot says, and reads the
    /// manifests otherwise. Beside a file list it believes it does not
    /// read the manifest list, and a short one does not keep it from its
    /// work.
    #[tokio::test(flavor = "current_thread")]
    async fn a_manifest_list_or_a_manifest_the_store_gives_short_is_refused() {
        fn refused<T>(what: Result<T>, says: &str) {
            match what {
                Ok(_) => panic!("it was read, and is to be refused: {says}"),
                Err(err) => assert!(format!("{err:#}").contains(says), "{err:#}, and is to say: {says}"),
            }
        }
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let options = TableOptions::default();
        let mut table = Table::open_or_create(store.clone(), options).await.unwrap();
        let data = |n: u64| DataFile { path: store.url_for(&format!("data/f{n}.parquet")), ..file(n) };
        table.append(&[data(1), data(2)], None).await.unwrap();
        table.append(&[data(3)], None).await.unwrap();
        let version = table.version();
        // What upkeep takes the version to name: how many data files, and
        // how many manifests with their lengths. A manifest's length is in
        // the manifest list and not in the file list, so the second count
        // is two where the manifests were read and none where the file
        // list was believed.
        let names = || async {
            let refs = version_refs(&store, Shape::Otel, version, true).await?.unwrap();
            let sized = |of: RefKind| refs.objects.values().filter(|(kind, size)| *kind == of && *size > 0).count();
            Ok::<_, anyhow::Error>((sized(RefKind::Data), sized(RefKind::Metadata)))
        };
        assert_eq!(names().await.unwrap(), (3, 0));

        // The version's file list as a writer of 1.0.1 left it that had
        // read the manifest list short (no file, and the rows the snapshot
        // says); one that says more rows than its files hold; and one that
        // agrees with itself and not with the snapshot. Upkeep goes by none
        // of the three: it reads the manifests.
        let listing = dir.join(format!("metadata/v{version}.files.json.zst"));
        let sound = std::fs::read(&listing).unwrap();
        let list_with = |change: fn(&mut FileList)| {
            let mut list = FileList::decode(&sound).unwrap();
            change(&mut list);
            list.encode().unwrap()
        };
        let unsound = [
            list_with(|list| list.manifests.clear()),
            list_with(|list| list.rows += 10),
            list_with(|list| {
                list.manifests.clear();
                list.rows = 0;
            }),
        ];
        for list in &unsound {
            std::fs::write(&listing, list).unwrap();
            assert_eq!(names().await.unwrap(), (3, 2));
        }
        std::fs::write(&listing, &unsound[0]).unwrap();
        // Where a container's header ends: after the first of its sync markers, which is also its last sixteen bytes.
        let header = |stored: &[u8]| stored.windows(16).position(|at| at == &stored[stored.len() - 16..]).unwrap() + 16;

        // The first commit's manifest: cut to its header, and a byte longer
        // than its list says.
        let manifest = table.manifests().iter().find(|manifest| manifest.added_files == 2).unwrap().clone();
        let path = std::path::PathBuf::from(manifest.path.strip_prefix("file://").unwrap());
        let stored = std::fs::read(&path).unwrap();
        for damaged in [stored[..header(&stored)].to_vec(), [&stored[..], &[0u8][..]].concat()] {
            std::fs::write(&path, &damaged).unwrap();
            let says = format!("the manifest {} is {} bytes and its manifest list says {}", manifest.path, damaged.len(), stored.len());
            let mut opened = Table::open_or_create(store.clone(), options).await.unwrap();
            refused(table.manifest_files(&manifest).await, &says);
            refused(opened.list_files().await, &says);
            refused(opened.regather(std::slice::from_ref(&manifest), 8, &|_: &LiveFile| false).await, &says);
            refused(names().await, &says);
        }
        std::fs::write(&path, &stored).unwrap();
        let mut opened = Table::open_or_create(store.clone(), options).await.unwrap();
        assert_eq!(opened.list_files().await.unwrap().iter().map(|files| files.len()).sum::<usize>(), 3);

        // The version's manifest list, which its snapshot names: cut to its
        // header, and counting five rows more than the snapshot says. A
        // writer that opens the table refuses it, and so does upkeep where
        // it reads the manifests; beside a file list it believes, upkeep
        // names the version's files and reads no manifest list.
        let its_list = std::path::PathBuf::from(table.state.current_snapshot().unwrap()["manifest-list"].as_str().unwrap().strip_prefix("file://").unwrap());
        let stored = std::fs::read(&its_list).unwrap();
        let relisted = |change: fn(&mut ManifestRef)| {
            let mut refs = decode_manifest_list(&stored).unwrap();
            change(&mut refs[0]);
            encode_manifest_list(1, None, 1, &refs)
        };
        for (damaged, lists) in [(stored[..header(&stored)].to_vec(), 0), (relisted(|manifest| manifest.added_rows += 5), 65)] {
            std::fs::write(&its_list, &damaged).unwrap();
            let says = format!("the manifest list of version {version} of {} lists {lists} rows and its snapshot says 60", store.url);
            refused(Table::open(store.clone(), options).await, &says);
            refused(names().await, &says);
            std::fs::write(&listing, &sound).unwrap();
            assert_eq!(names().await.unwrap(), (3, 0));
            std::fs::write(&listing, &unsound[0]).unwrap();
        }
        // A list that counts a manifest's rows as rows that were there
        // before, as one does after a merge, counts them all the same.
        std::fs::write(&its_list, relisted(|manifest| (manifest.existing_rows, manifest.added_rows) = (manifest.added_rows, 0))).unwrap();
        assert_eq!(Table::open(store.clone(), options).await.unwrap().unwrap().total_rows(), 60);
        std::fs::write(&its_list, &stored).unwrap();
        assert_eq!(Table::open(store.clone(), options).await.unwrap().unwrap().total_rows(), 60);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A manifest, a list of manifests and a file list cut short. None is
    /// read with a panic. A file list is refused at every length. A
    /// manifest and a list of manifests are refused at every length but
    /// one, which this holds to nothing: the end of the header, where an
    /// Avro container is a whole one of no entries. That one is for
    /// whoever reads the object to refuse, by the length a list records of
    /// its manifest and the rows a snapshot counts. A changed bit is held
    /// to nothing but that it is read without a panic: none of the three
    /// has a checksum, and one may read as another value.
    #[test]
    fn a_manifest_cut_short_anywhere_but_the_end_of_its_header_is_refused() {
        let options = TableOptions::default();
        let manifest = encode_manifest(7, &[file(1), file(2), file(3)], options.shape, options.partition);
        let header = encode_manifest(7, &[], options.shape, options.partition).len();
        assert_eq!(decode_manifest(&manifest, options.shape).unwrap().len(), 3);
        let read = crate::damaged::damaged(&manifest, &[header], 5, |bytes| decode_manifest(bytes, options.shape));
        assert!(read.stopped.is_empty() && read.cut_and_read.iter().all(|len| *len == header) && read.refused > 0, "a manifest: {}", read.said());

        let refs: Vec<ManifestRef> = (1..=3)
            .map(|n| ManifestRef {
                path: format!("file:///tmp/t/metadata/m{n}.avro"),
                length: 4000 + n,
                sequence_number: n,
                min_sequence_number: n,
                added_snapshot_id: 90 + n,
                added_files: 3,
                existing_files: 0,
                deleted_files: 0,
                added_rows: 3000,
                existing_rows: 0,
                deleted_rows: 0,
                days: None,
            })
            .collect();
        let list = encode_manifest_list(99, Some(98), 7, &refs);
        let header = encode_manifest_list(99, Some(98), 7, &[]).len();
        assert_eq!(decode_manifest_list(&list).unwrap(), refs);
        let read = crate::damaged::damaged(&list, &[header], 6, decode_manifest_list);
        assert!(read.stopped.is_empty() && read.cut_and_read.iter().all(|len| *len == header) && read.refused > 0, "a list of manifests: {}", read.said());

        // The files of a gathered manifest, in the object beside it, are
        // written and read as a file list is.
        let listed = |n: u64| ListedFile {
            path: format!("data/f{n}.parquet"),
            rows: 1000 * n,
            size: 40_000 + n,
            min_ts_ns: 10 * n as i64,
            max_ts_ns: 10 * n as i64 + 9,
            sorted: true,
            day: None,
            index: Some(ListedIndex::Sized(format!("index/f{n}.puffin"), 900 + n)),
        };
        let manifests = vec![ListedManifest { path: "metadata/m1.avro".to_string(), files: (1..=3).map(listed).collect(), apart: None }];
        let files = FileList { format: FILE_LIST_FORMAT, version: 7, snapshot_id: 99, shape: options.shape.to_string(), rows: 6000, positions: true, fields: vec!["body".to_string()], packs: Vec::new(), metadata: None, manifests };
        let files = files.encode().unwrap();
        let read = crate::damaged::damaged(&files, &[], 7, |bytes| Ok(serde_json::to_value(FileList::decode(bytes)?)?));
        assert!(read.stopped.is_empty() && read.cut_and_read.is_empty() && read.refused > 0, "a file list: {}", read.said());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn two_writers_commit_to_one_table() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let spec = SinkSpec::Local(dir.clone());
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!((a.version(), b.version()), (1, 1));

        let first = a.append(&[file(1), file(2)], None).await.unwrap();
        assert_eq!((first.version, first.conflicts), (2, 0));
        // `b` still thinks the table is at version 1, so it loses once.
        let second = b.append(&[file(3)], None).await.unwrap();
        assert_eq!((second.version, second.conflicts), (3, 1));
        let third = a.append(&[file(4)], None).await.unwrap();
        assert_eq!((third.version, third.conflicts), (4, 1));

        let reopened = Table::open_or_create(store, TableOptions::default()).await.unwrap();
        assert_eq!(reopened.version(), 4);
        assert_eq!(reopened.total_rows(), 10 + 20 + 30 + 40);
        assert_eq!(reopened.state.manifests.len(), 3);
        assert_eq!(reopened.state.total("total-data-files"), 4);
        assert_eq!(reopened.state.i64_field("last-sequence-number"), 3);
        let seqs: Vec<i64> = reopened.state.manifests.iter().map(|m| m.sequence_number).collect();
        assert_eq!(seqs, vec![1, 2, 3]);
        assert!(reopened.aggregates().is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_commit_says_which_of_its_log_it_covers() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let spec = SinkSpec::Local(dir.clone());
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!(a.logged("log-a"), None);
        let record = |later: i64, segments: &str| format!("{}|{segments}", now_ms() / 1000 * 1000 + later);
        let (first, other, next) = (record(0, "0/5:1-3"), record(1, "0/6:9"), record(2, "0/5:4"));
        a.append_logged(&[file(1)], None, Some(("log-a", first.as_str()))).await.unwrap();
        // Another writer's commits, which lose a version to it first, and one with no log.
        b.append_logged(&[file(2)], None, Some(("log-b", other.as_str()))).await.unwrap();
        b.append(&[file(3)], None).await.unwrap();
        let reopened = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!((reopened.logged("log-a"), reopened.logged("log-b"), reopened.logged("log-c")), (Some(first), Some(other.clone()), None));
        // The next commit under a name takes the place of its last.
        a.append_logged(&[file(4)], None, Some(("log-a", next.as_str()))).await.unwrap();
        // A log whose last commit is long ago: its record goes with the
        // next commit that has one of its own, and not with other commits.
        b.append_logged(&[file(5)], None, Some(("log-gone", "1000|0/1:1"))).await.unwrap();
        b.append(&[file(6)], None).await.unwrap();
        let reopened = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!((reopened.logged("log-a"), reopened.logged("log-b"), reopened.logged("log-gone").as_deref()), (Some(next.clone()), Some(other.clone()), Some("1000|0/1:1")));
        a.append_logged(&[file(7)], None, Some(("log-a", next.as_str()))).await.unwrap();
        let reopened = Table::open_or_create(store, TableOptions::default()).await.unwrap();
        assert_eq!((reopened.logged("log-a"), reopened.logged("log-b"), reopened.logged("log-gone"), reopened.total_rows()), (Some(next), Some(other), None, 280));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn one_writer_at_a_time_keeps_the_table() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let spec = SinkSpec::Local(dir.clone());
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!(a.keeper(), None);
        let (short, minute) = (Duration::from_millis(600), Duration::from_secs(60));

        // The first to ask has it, and asking again with most of it left commits nothing.
        assert!(a.keep_as("a", short).await.unwrap());
        assert_eq!((a.version(), a.keeper().unwrap().0.as_str()), (2, "a"));
        assert!(a.keep_as("a", short).await.unwrap());
        assert_eq!(a.version(), 2);
        // Another finds it taken, whatever version it last saw, and commits nothing.
        assert!(!b.keep_as("b", minute).await.unwrap());
        assert_eq!((b.version(), b.keeper().unwrap().0.as_str()), (2, "a"));
        // Commits of rows by either leave the name where it is.
        b.append(&[file(1)], None).await.unwrap();
        a.append(&[file(2)], None).await.unwrap();
        assert_eq!((a.version(), a.keeper().unwrap().0.as_str()), (4, "a"));

        // A name that has run out is anyone's, and its last holder then finds it taken.
        tokio::time::sleep(short + Duration::from_millis(50)).await;
        assert!(b.keep_as("b", minute).await.unwrap());
        assert_eq!((b.version(), b.keeper().unwrap().0.as_str()), (5, "b"));
        assert!(!a.keep_as("a", minute).await.unwrap());
        // With half of it gone the holder renews it.
        let until = b.keeper().unwrap().1;
        assert!(b.keep_as("b", minute * 3).await.unwrap());
        assert!(b.keeper().unwrap().1 > until);

        let reopened = Table::open_or_create(store, TableOptions::default()).await.unwrap();
        assert_eq!(reopened.keeper().unwrap().0, "b");
        assert_eq!(reopened.total_rows(), 30);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_writer_that_leaves_gives_the_table_up() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let spec = SinkSpec::Local(dir.clone());
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let minute = Duration::from_secs(60);
        assert!(a.keep_as("a", minute).await.unwrap());
        assert!(!b.keep_as("b", minute).await.unwrap());
        // One that does not keep the table has nothing to give up and commits nothing.
        assert!(!b.let_go("b").await.unwrap());
        assert_eq!((b.version(), b.keeper().unwrap().0.as_str()), (2, "a"));
        // The one that does takes its name away, and the next to ask has the table at once.
        assert!(a.let_go("a").await.unwrap());
        assert_eq!((a.version(), a.keeper()), (3, None));
        assert!(b.keep_as("b", minute).await.unwrap());
        assert_eq!((b.version(), b.keeper().unwrap().0.as_str()), (4, "b"));
        // Giving up a second time is nothing, and leaves the new name alone.
        assert!(!a.let_go("a").await.unwrap());
        assert_eq!((a.version(), a.keeper().unwrap().0.as_str()), (4, "b"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_writer_that_has_met_another_looks_before_it_commits() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let spec = SinkSpec::Local(dir.clone());
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();

        // Each loses once to the other, and has then met it.
        assert_eq!(a.append(&[file(1)], Some(&delta(1, "api"))).await.unwrap().conflicts, 0);
        assert_eq!(b.append(&[file(2)], Some(&delta(2, "web"))).await.unwrap().conflicts, 1);
        assert_eq!(a.append(&[file(3)], Some(&delta(3, "api"))).await.unwrap().conflicts, 1);

        // From then on a commit starts from the table's newest version,
        // however many the other has made, with the hint behind or gone.
        for n in 4..9 {
            assert_eq!(a.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap().conflicts, 0);
        }
        std::fs::write(dir.join("metadata/version-hint.text"), "3").unwrap();
        let caught = b.append(&[file(9)], Some(&delta(9, "web"))).await.unwrap();
        assert_eq!((caught.version, caught.conflicts), (10, 0));
        std::fs::remove_file(dir.join("metadata/version-hint.text")).unwrap();
        let merged = a.append(&[file(10)], Some(&delta(10, "api"))).await.unwrap();
        assert_eq!((merged.version, merged.conflicts), (11, 0));

        // The table holds every commit, and the store nothing of the two
        // attempts that lost: a manifest list and an aggregates object for
        // each of the ten snapshots.
        let reopened = Table::open_or_create(store, TableOptions::default()).await.unwrap();
        assert_eq!((reopened.version(), reopened.state.manifests.len()), (11, 10));
        assert_eq!(reopened.total_rows(), (1..=10).map(|n| 10 * n).sum::<u64>());
        assert_eq!(reopened.aggregates().unwrap().rows, reopened.total_rows());
        let names: Vec<String> = std::fs::read_dir(dir.join("metadata")).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
        assert_eq!(names.iter().filter(|name| name.starts_with("snap-")).count(), 10, "{names:?}");
        assert_eq!(names.iter().filter(|name| name.starts_with("agg-")).count(), 10, "{names:?}");

        // A writer by itself stops looking.
        let mut alone = a;
        for n in 11..(11 + u64::from(LOOKS_AFTER_ANOTHER)) {
            assert!(alone.looks > 0);
            alone.append(&[file(n)], None).await.unwrap();
        }
        assert_eq!(alone.looks, 0);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn aggregates_follow_every_commit_from_every_writer() {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let spec = SinkSpec::Local(dir.clone());
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();

        let first = a.append(&[file(1)], Some(&delta(1, "api"))).await.unwrap();
        assert!(first.aggregate_bytes > 0);
        // `b` loses the race, reloads `a`'s aggregates and adds its own.
        let second = b.append(&[file(2)], Some(&delta(2, "web"))).await.unwrap();
        assert_eq!(second.conflicts, 1);
        let third = a.append(&[file(3)], Some(&delta(3, "api"))).await.unwrap();
        assert_eq!(third.conflicts, 1);

        let mut reopened = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let table = reopened.aggregates().unwrap().clone();
        assert_eq!((table.rows, table.files), (60, 3));
        assert_eq!(table.rows, reopened.total_rows());
        assert_eq!(table.groups["service_name"].values, [("api".to_string(), 40), ("web".to_string(), 20)].into());
        assert_eq!(table.time_buckets.values().sum::<u64>(), 60);
        // The object is named by the snapshot it describes.
        let summary = &reopened.state.current_snapshot().unwrap()["summary"];
        let url = summary[SUMMARY_KEY].as_str().unwrap();
        assert!(url.contains(&format!("agg-{}-1-", third.snapshot_id)), "{url}");

        // A commit that brings no aggregates ends them: later totals would be short.
        reopened.append(&[file(4)], None).await.unwrap();
        assert!(reopened.aggregates().is_none());
        let after = reopened.append(&[file(5)], Some(&delta(5, "api"))).await.unwrap();
        assert_eq!(after.aggregate_bytes, 0);
        assert!(Table::open_or_create(store, TableOptions::default()).await.unwrap().aggregates().is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The store of a new table kept in the catalog the tests run against,
    /// under a name of its own.
    fn cataloged() -> (std::path::PathBuf, Store, Arc<crate::catalog::Catalog>, crate::catalog::TableName) {
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let catalog = crate::catalog::Catalog::for_tests();
        let name = crate::catalog::TableName { namespace: "tests".to_string(), table: format!("t_{}", uuid::Uuid::now_v7().simple()) };
        let store = store.in_catalog(catalog.clone(), name.clone());
        (dir, store, catalog, name)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn two_writers_commit_to_a_table_kept_in_a_catalog() {
        let (dir, store, catalog, name) = cataloged();
        // Each writer with its own handle on the table's place in the
        // catalog, as two programs have.
        let other = store.clone().in_catalog(catalog.clone(), name.clone());
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(other.clone(), TableOptions::default()).await.unwrap();
        assert_eq!((a.version(), b.version()), (1, 1));
        let first = a.append(&[file(1), file(2)], None).await.unwrap();
        assert_eq!((first.version, first.conflicts), (2, 0));
        // `b` still thinks the table is at version 1, so it loses once.
        let second = b.append(&[file(3)], None).await.unwrap();
        assert_eq!((second.version, second.conflicts), (3, 1));
        let third = a.append(&[file(4)], None).await.unwrap();
        assert_eq!((third.version, third.conflicts), (4, 1));

        // The catalog names the newest version's metadata, under the name
        // Iceberg's catalogs give one.
        let at = catalog.current(&name).await.unwrap().unwrap();
        assert!(at.starts_with(&store.url) && at.contains("/metadata/00004-") && at.ends_with(".metadata.json"), "{at}");
        // Four versions, four metadata files: an attempt that lost its swap
        // took its file away. And no hint, as no file's name says which is
        // the newest.
        let mut names: Vec<String> =
            std::fs::read_dir(dir.join("metadata")).unwrap().map(|entry| entry.unwrap().file_name().into_string().unwrap()).filter(|name| name.ends_with(".metadata.json")).collect();
        names.sort();
        assert_eq!(names.iter().map(|name| crate::catalog::version_of(name).unwrap()).collect::<Vec<_>>(), [1, 2, 3, 4]);
        assert!(!dir.join("metadata/version-hint.text").exists());

        let reopened = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!((reopened.version(), reopened.total_rows()), (4, 100));
        assert_eq!(reopened.state.location.as_deref(), Some(at.as_str()));
        // Each version names the one before it.
        let log: Vec<u64> = reopened.state.doc["metadata-log"].as_array().unwrap().iter().map(|entry| crate::catalog::version_of(entry["metadata-file"].as_str().unwrap()).unwrap()).collect();
        assert_eq!(log, [1, 2, 3]);

        // A reader: by the file list, by the manifests, and asked whether
        // there is a later version.
        let listed = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        let slow = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
        let (first, looked) = read_snapshot_first(&store, Shape::Otel).await.unwrap().unwrap();
        for snapshot in [&listed, &slow, &first] {
            assert_eq!((snapshot.version, snapshot.rows, snapshot.files.len()), (4, 100, 4));
        }
        assert!((listed.listed, slow.listed, looked) == (true, false, true));
        assert!(has_version(&store, 4).await.unwrap());
        assert!(!has_version(&store, 5).await.unwrap());

        // The versions the store holds, by what each says came before it: a
        // file left by an attempt that lost is none of them.
        std::fs::write(dir.join(crate::catalog::metadata_name(3)), b"{}").unwrap();
        assert_eq!(versions(&store).await.unwrap(), [1, 2, 3, 4]);
        assert_eq!(version_refs(&store, Shape::Otel, 3, true).await.unwrap().unwrap().version, 3);
        assert_eq!(version_objects(&store, 3).0, format!("metadata/{}", names[2]));
        // Asked without the catalog, its directory is said to be a catalog's table's: no version of it is lost.
        let alone = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let said = format!("{:#}", Table::open_or_create(alone, TableOptions::default()).await.err().expect("opened"));
        assert!(said.contains("holds a table whose metadata is kept in a catalog"), "{said}");
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A commit that adds no snapshot (how long the rows are kept, the term
    /// packs named, an expiry of old snapshots) is made on the version its
    /// handle knows. When another writer has committed meanwhile, it is
    /// made again on that commit: the other's rows stay, and the change is
    /// there. A commit of rows that meets such a change keeps it likewise.
    /// So for a table in a directory and for one kept in a catalog.
    #[tokio::test(flavor = "current_thread")]
    async fn a_commit_of_no_rows_that_meets_anothers_commit_loses_neither() {
        for in_catalog in [false, true] {
            let (dir, store, other, kept) = match in_catalog {
                true => {
                    let (dir, store, catalog, name) = cataloged();
                    let other = store.clone().in_catalog(catalog.clone(), name.clone());
                    (dir, store, other, Some((catalog, name)))
                }
                false => {
                    let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
                    let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
                    (dir, store.clone(), store, None)
                }
            };
            let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            a.append(&[file(1)], None).await.unwrap();
            a.append(&[file(2)], None).await.unwrap();
            let mut b = Table::open_or_create(other, TableOptions::default()).await.unwrap();
            assert_eq!((a.version(), b.version()), (3, 3), "in a catalog: {in_catalog}");

            // How long the rows are kept, said by a handle one commit behind.
            assert_eq!(b.append(&[file(3)], None).await.unwrap().version, 4);
            assert!(a.set_retention(Retention::For(Duration::from_secs(86_400))).await.unwrap());
            assert_eq!(a.version(), 5, "in a catalog: {in_catalog}");
            // Rows, committed by a handle that has not seen that.
            let rows = b.append(&[file(4)], None).await.unwrap();
            assert_eq!((rows.version, rows.conflicts), (6, 1), "in a catalog: {in_catalog}");
            // The term packs, named by a handle one commit behind.
            let packs = vec![PackRef { path: "index/pack-1.ktp".to_string(), size: 1234, tail: 0, tally: None, least: 0 }];
            let named = a.set_term_packs(&packs).await.unwrap().expect("a commit");
            assert_eq!((named.version, named.conflicts), (7, 1), "in a catalog: {in_catalog}");
            // The other has met a writer by now, and looks before it commits.
            let rows = b.append(&[file(5)], None).await.unwrap();
            assert_eq!((rows.version, rows.conflicts), (8, 0), "in a catalog: {in_catalog}");
            // An expiry by a handle one commit behind: of the three old
            // snapshots it knows, and then of the four there are.
            let expired = a.expire(i64::MAX).await.unwrap().expect("a commit");
            assert_eq!((expired.version, expired.conflicts), (9, 1), "in a catalog: {in_catalog}");

            // Every commit of rows is in the table, and every change.
            let table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            assert_eq!((table.version(), table.total_rows()), (9, 150), "in a catalog: {in_catalog}");
            assert_eq!(table.retention().seconds(), Some(86_400), "in a catalog: {in_catalog}");
            assert_eq!(table.term_packs(), packs, "in a catalog: {in_catalog}");
            assert_eq!(table.state.doc["snapshots"].as_array().unwrap().len(), 1, "in a catalog: {in_catalog}");
            let read = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
            assert_eq!((read.version, read.rows, read.files.len()), (9, 150, 5), "in a catalog: {in_catalog}");
            if let Some((catalog, name)) = kept {
                assert!(catalog.forget(&name).await.unwrap());
            }
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn who_keeps_a_table_in_a_catalog_is_no_version_of_it() {
        let (dir, store, catalog, name) = cataloged();
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone().in_catalog(catalog.another(), name.clone()), TableOptions::default()).await.unwrap();
        let minute = Duration::from_secs(60);
        assert_eq!(a.keeper(), None);
        assert!(a.keep_as("a", minute).await.unwrap());
        assert!(a.keep_as("a", minute).await.unwrap());
        assert!(!b.keep_as("b", minute).await.unwrap());
        assert_eq!(b.keeper().unwrap().0, "a");
        assert!(!b.let_go("b").await.unwrap());
        assert!(a.let_go("a").await.unwrap());
        assert_eq!(a.keeper(), None);
        assert!(b.keep_as("b", minute).await.unwrap());
        // None of it a version of the table, nor a property of it.
        assert!(!a.refresh().await.unwrap());
        assert_eq!((a.version(), b.version()), (1, 1));
        assert!(a.state.doc["properties"].get(KEEPER_PROPERTY).is_none());
        // A commit by the one moves the other on at its next look.
        a.append(&[file(1)], None).await.unwrap();
        assert!(b.refresh().await.unwrap());
        assert_eq!((b.version(), b.total_rows()), (2, 10));
        assert!(b.let_go("b").await.unwrap());
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_table_is_kept_one_way() {
        // Made in its own directory: a store that goes by a catalog makes no
        // second table beside it.
        let dir = std::env::temp_dir().join(format!("siglake-iceberg-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let through = store.clone().in_catalog(crate::catalog::Catalog::memory(), crate::catalog::TableName::parse("ns.t").unwrap());
        let err = Table::open_or_create(through, TableOptions::default()).await.err().unwrap();
        assert!(format!("{err:#}").contains("by its own directory"), "{err:#}");
        std::fs::remove_dir_all(&dir).ok();
        // And the other way about.
        let (dir, store, catalog, name) = cataloged();
        Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let plain = Store { pointer: None, ..store };
        let err = Table::open_or_create(plain, TableOptions::default()).await.err().unwrap();
        assert!(format!("{err:#}").contains("in a catalog"), "{err:#}");
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Every file under a table's place, with what is in it.
    pub(crate) fn all_under(dir: &std::path::Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
        let (mut files, mut dirs) = (BTreeMap::new(), vec![dir.to_path_buf()]);
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).unwrap().map(|entry| entry.unwrap().path()) {
                match entry.is_dir() {
                    true => dirs.push(entry),
                    false => drop(files.insert(entry.clone(), std::fs::read(&entry).unwrap())),
                }
            }
        }
        files
    }

    /// A table kept in a catalog, of 70, 50 and 30 rows in files that are
    /// there: at version 4.
    pub(crate) async fn of_three_commits() -> (std::path::PathBuf, Store, Arc<crate::catalog::Catalog>, crate::catalog::TableName, Table) {
        let (dir, store, catalog, name) = cataloged();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for (n, tens) in [(1, 7), (2, 5), (3, 3)] {
            let file = there(&store, &format!("f{n}"), tens).await;
            table.append(&[file], Some(&delta(tens, "a"))).await.unwrap();
        }
        (dir, store, catalog, name, table)
    }

    /// A table made anew over that one's files as a release before 1.0.5
    /// made it: with nothing in it that says so, and the lists of the old
    /// one's versions left where they are. The catalog has it.
    pub(crate) async fn made_anew_by_an_older_release(dir: &std::path::Path, store: &Store) {
        let lists: Vec<_> = metadata_files(store).await.unwrap().1.iter().map(|list| dir.join("metadata").join(list.filename().unwrap())).map(|list| (std::fs::read(&list).unwrap(), list)).collect();
        let pointer = store.pointer.as_ref().unwrap();
        Table::open_or_create(store.clone(), TableOptions { over_old: true, ..TableOptions::default() }).await.unwrap();
        let first = dir.join(inside(store, &pointer.catalog.current(&pointer.table).await.unwrap().unwrap()).unwrap());
        let mut doc: Value = serde_json::from_slice(&std::fs::read(&first).unwrap()).unwrap();
        assert!(doc["properties"].as_object_mut().unwrap().remove(MADE_OVER_PROPERTY).is_some());
        std::fs::write(&first, doc.to_string()).unwrap();
        for (list, name) in lists.into_iter().filter(|(_, name)| !name.exists()) {
            std::fs::write(name, list).unwrap();
        }
    }

    /// Where the catalog named version `version` of a table before its newest.
    pub(crate) fn named_before(table: &Table, version: u64) -> String {
        let log = table.state.doc["metadata-log"].as_array().unwrap();
        log.iter().map(|of| of["metadata-file"].as_str().unwrap()).find(|of| crate::catalog::version_of(of) == Some(version)).unwrap().to_string()
    }

    fn not_in_catalog(err: &anyhow::Error) -> String {
        format!("{}", err.downcast_ref::<NotInCatalog>().unwrap_or_else(|| panic!("another error: {err:#}")))
    }

    /// A table that its catalog no longer has, as after `siglake catalog
    /// forget` or with the catalog's database put back to before the table
    /// was made, has none made over its files: the error says where they
    /// are, which version is the newest and how it is had back, and nothing
    /// there is changed. The version said is the newest that can be gone back
    /// to: not a torn file of a later number, nor one whose manifest list has
    /// gone.
    #[tokio::test(flavor = "current_thread")]
    async fn no_table_is_made_over_one_that_its_catalog_no_longer_has() {
        let (dir, store, catalog, name, table) = of_three_commits().await;
        let at = catalog.current(&name).await.unwrap().unwrap();
        assert!(Table::not_in_catalog(&store).await.unwrap().is_none(), "the catalog has it");
        assert!(catalog.forget(&name).await.unwrap());
        // What tries at later versions have left: one torn, one that is
        // another table's, and one whose manifest list was taken away again.
        std::fs::write(dir.join(crate::catalog::metadata_name(7)), b"{\"format-version").unwrap();
        std::fs::write(dir.join(crate::catalog::metadata_name(6)), b"{\"format-version\": 2}").unwrap();
        let of = |list: &str| table.state.doc.to_string().replace(table.state.current_snapshot().unwrap()["manifest-list"].as_str().unwrap(), &store.url_for(list));
        std::fs::write(dir.join(crate::catalog::metadata_name(5)), of("metadata/snap-gone.avro")).unwrap();
        let before = all_under(&dir);
        let said = not_in_catalog(&Table::open_or_create_once_let(store.clone(), TableOptions::default(), &mut || Ok(())).await.err().expect("made"));
        for part in [
            format!("the catalog at {} has no table {name}, and the files of one lie at {}: no table is made over them, and nothing of them is deleted", catalog.place(), store.url),
            "The newest version there is 4, with 150 rows".to_string(),
            format!("siglake catalog point {name} {at}. "),
            "For a new table in its place: one start, with --make-over-old-files, of the server whose own table it is (--sink). ".to_string(),
        ] {
            assert!(said.contains(&part), "{part:?} is not in {said:?}");
        }
        assert_eq!(Table::not_in_catalog(&store).await.unwrap().unwrap().to_string(), said);
        // No older version is said to be the newest, nor none, for a store that does not answer.
        let silent = Store { store: crate::faults::failing(store.store.clone(), "get=1"), ..store.clone() };
        assert!(!Table::not_in_catalog(&silent).await.unwrap_err().is::<NotInCatalog>());
        // Whichever of its answers it is that does not come, a version's metadata or the manifest list of one.
        let mut whole = 0;
        for seed in 0..64 {
            let halting = Store { store: crate::faults::failing(store.store.clone(), &format!("get=0.15,seed={seed}")), ..store.clone() };
            if let Ok(old) = Table::not_in_catalog(&halting).await {
                assert_eq!(old.unwrap().to_string(), said, "seed {seed}");
                whole += 1;
            }
        }
        assert!(0 < whole && whole < 64, "{whole}");
        // Nor are its files another's to be deleted, where its row went while upkeep looked over the store.
        assert!(anothers_files(&store, Vec::new()).await.unwrap_err().is::<NotInCatalog>());
        assert!(all_under(&dir) == before && catalog.current(&name).await.unwrap().is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The commands that the lines name are whole: a table that requests name
    /// has its root in them and, where it is not one of logs that is not
    /// divided, its kind; and one that upkeep is given has its name.
    #[tokio::test(flavor = "current_thread")]
    async fn a_command_that_is_named_for_a_table_says_its_root_its_name_and_its_kind() {
        let root = std::env::temp_dir().join(format!("siglake-told-{}", uuid::Uuid::now_v7().simple()));
        let at = |root: &std::path::Path| format!("file://{}", root.display());
        for (table, shape, partition, told) in [("acme.traces", Shape::Traces, Partition::None, " --shape traces"), ("a.b.metrics", Shape::Metrics, Partition::Day, " --shape metrics --partition day"), ("acme.logs", Shape::Otel, Partition::None, "")] {
            let (catalog, name) = (crate::catalog::Catalog::memory(), crate::catalog::TableName::parse(table).unwrap());
            let store = Store::open(&format!("{}/{}/{}", at(&root), name.namespace, name.table).parse().unwrap(), "us-west-2").unwrap().unwrap().in_catalog(catalog.clone(), name.clone());
            let options = TableOptions { shape, partition, ..TableOptions::default() };
            let mut first = Table::open_or_create(store.clone(), options).await.unwrap();
            first.append(&[DataFile { day: (partition == Partition::Day).then_some(0), ..there(&store, "f1", 5).await }], None).await.unwrap();
            assert!(catalog.forget(&name).await.unwrap());
            let said = not_in_catalog(&Table::open_or_create(store.clone(), options).await.err().unwrap());
            let way = format!(". For a new table in its place: siglake create-table {table} --tables-root {}{told} --make-over-old-files. Upkeep", at(&root));
            assert!(said.contains(&way), "{way:?} is not in {said:?}");
            // As a release before 1.0.5 made it anew.
            let mut anew = Table::open_or_create(store.clone(), TableOptions { over_old: true, ..options }).await.unwrap();
            anew.set_properties(|doc| Ok(doc["properties"].get(MADE_OVER_PROPERTY).map(|_| (MADE_OVER_PROPERTY.to_string(), None)).into_iter().collect())).await.unwrap();
            let unnamed = metadata_files(&store).await.unwrap().0;
            let said = AnothersFiles { newest: None, table: name.to_string(), url: store.url.clone(), told: told_of(&anew.state.doc).unwrap() }.to_string();
            assert!(said.contains(&format!(": SIGLAKE_CATALOG_TABLE={table} siglake upkeep --table {}{told} --orphan-secs 86400 --of-another-table, ", store.url)), "{said}");
            assert_eq!(anothers_files(&store, unnamed).await.unwrap().map(|others| others.told), Some(told.to_string()));
        }
        std::fs::remove_dir_all(&root).ok();
        assert_eq!(root_of("file:///acme/logs", "acme.logs"), None);
        assert_eq!(root_of("s3://bucket/acme/logs/", "acme.logs"), Some("s3://bucket"));
        assert_eq!(root_of("s3://bucket/runs/one", "default.one"), None);
    }

    /// Where the catalog has the table that lies at a place, under another
    /// name, none of this name is made there, whoever says that one is to be
    /// made over old files: each of two would have the other's files
    /// deleted. How the name is changed is said.
    #[tokio::test(flavor = "current_thread")]
    async fn no_table_is_made_over_one_that_its_catalog_has_under_another_name() {
        let (dir, store, catalog, name, mut table) = of_three_commits().await;
        let at = catalog.current(&name).await.unwrap().unwrap();
        let another = crate::catalog::TableName { namespace: "others".to_string(), table: format!("t_{}", uuid::Uuid::now_v7().simple()) };
        let renamed = Store { pointer: None, ..store.clone() }.in_catalog(catalog.clone(), another.clone());
        let before = all_under(&dir);
        for over_old in [false, true] {
            let said = format!("{:#}", Table::open_or_create(renamed.clone(), TableOptions { over_old, ..TableOptions::default() }).await.err().expect("made"));
            for part in [format!("has the table at {} as {name}: no table {another} is made over it, with --make-over-old-files or without", store.url), format!("siglake catalog forget {name}; siglake catalog point {another} ")] {
                assert!(said.contains(&part), "{part:?} is not in {said:?}");
            }
        }
        assert!(all_under(&dir) == before && catalog.current(&another).await.unwrap().is_none());
        table.append(&[there(&store, "f4", 1).await], None).await.unwrap();
        // As it says.
        let at = [at, catalog.current(&name).await.unwrap().unwrap()];
        assert!(catalog.forget(&name).await.unwrap());
        crate::catalog::point(&catalog, &another, &at[1], "us-west-2").await.unwrap();
        assert_eq!(Table::open_or_create(renamed, TableOptions::default()).await.unwrap().total_rows(), 160);
        assert!(catalog.forget(&another).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();

        // Nor over one that nothing is in yet.
        let (dir, store, catalog, name) = cataloged();
        drop(Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap());
        let refused = Table::open_or_create(Store { pointer: None, ..store.clone() }.in_catalog(catalog.clone(), another.clone()), TableOptions::default()).await.err().expect("made");
        assert!(refused.to_string().contains(&format!("has the table at {} as {name}: ", store.url)), "{refused:#}");
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Of several metadata files of the newest number, of which the catalog
    /// has named one at the most, the one is said that the list of the
    /// version's files is of: it is written once a version is made.
    #[tokio::test(flavor = "current_thread")]
    async fn of_two_tries_at_a_version_the_one_that_was_made_is_said() {
        let (dir, store, catalog, name, table) = of_three_commits().await;
        let at = catalog.current(&name).await.unwrap().unwrap();
        assert!(catalog.forget(&name).await.unwrap());
        // Another's try, whole and of the same number, with a later name and with an earlier one.
        let mut other = table.state.doc.clone();
        other["current-snapshot-id"] = json!(4242);
        other["snapshots"].as_array_mut().unwrap().last_mut().unwrap()["snapshot-id"] = json!(4242);
        let earlier = "metadata/00004-00000000-0000-7000-8000-000000000000.metadata.json";
        for name in [earlier.to_string(), crate::catalog::metadata_name(4)] {
            std::fs::write(dir.join(name), other.to_string()).unwrap();
        }
        let files = metadata_files(&store).await.unwrap().0;
        assert_eq!(newest_whole(&store, files.clone(), None).await.unwrap(), Looked::Whole(Newest { version: 4, rows: 150, file: at.clone() }));
        // Without a list none is known from the other: the later is said.
        std::fs::remove_file(dir.join("metadata/v4.files.json.zst")).unwrap();
        let Newest { version, rows, file } = newest_whole(&store, files, None).await.unwrap().newest().unwrap();
        assert!((version, rows) == (4, 150) && file != at && !file.ends_with(earlier), "{file}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// What a first start leaves that was cut off before its table was in
    /// the catalog is no table, and the next start makes it: a metadata file
    /// of version 1 without a snapshot, or one that a loss of power left
    /// empty. One of version 1 that has rows, as another engine's first may
    /// be, is a table's.
    #[tokio::test(flavor = "current_thread")]
    async fn a_first_start_that_was_cut_off_is_gone_on_with() {
        let (dir, store, catalog, name) = cataloged();
        Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::write(dir.join(crate::catalog::metadata_name(1)), b"").unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!((table.version(), table.total_rows()), (1, 0));
        table.append(&[there(&store, "f1", 7).await], None).await.unwrap();
        let of = std::fs::read(dir.join(inside(&store, &catalog.current(&name).await.unwrap().unwrap()).unwrap())).unwrap();
        assert!(catalog.forget(&name).await.unwrap());
        for file in metadata_files(&store).await.unwrap().0 {
            std::fs::remove_file(dir.join("metadata").join(file)).unwrap();
        }
        for first in [1, 0] {
            let named = dir.join(crate::catalog::metadata_name(first));
            std::fs::write(&named, &of).unwrap();
            let said = not_in_catalog(&Table::open_or_create(store.clone(), TableOptions::default()).await.err().expect("made"));
            assert!(said.contains(&format!("The newest version there is {first}, with 70 rows")), "{said}");
            std::fs::remove_file(&named).unwrap();
        }
        // Nor is a name that says no version one of ours, and a later version is made of a table that was there.
        for name in ["metadata/00000-2cd22b57-5127-4198-92ba-e4e67c79821b.gz.metadata.json", &crate::catalog::metadata_name(2)] {
            std::fs::write(dir.join(name), b"").unwrap();
            let said = not_in_catalog(&Table::open_or_create(store.clone(), TableOptions::default()).await.err().expect("made"));
            assert!(said.contains(". No version of it could be read there. "), "{said}");
            std::fs::remove_file(dir.join(name)).unwrap();
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A table that was kept by its own directory and put into a catalog is
    /// the catalog's from then on: gone from there it is an old one, and
    /// nobody is told to go by its directory again, which stands where it
    /// stood then. One that was not committed to since is its directory's.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_put_into_a_catalog_and_lost_by_it_is_not_its_directorys_again() {
        let (dir, store, catalog, name) = cataloged();
        let own = Store { pointer: None, ..store.clone() };
        let mut table = Table::open_or_create(own.clone(), TableOptions::default()).await.unwrap();
        table.append(&[there(&store, "f1", 7).await], None).await.unwrap();
        // As `siglake catalog register` does.
        let registered = crate::catalog::metadata_name(2);
        std::fs::copy(dir.join("metadata/v2.metadata.json"), dir.join(&registered)).unwrap();
        assert!(matches!(lies_there(&store).await.unwrap(), Lies::Otherwise(_)));
        assert!(catalog.swap(&name, None, &store.url_for(&registered)).await.unwrap());
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.append(&[there(&store, "f2", 5).await], None).await.unwrap();
        assert!(catalog.forget(&name).await.unwrap());
        let said = not_in_catalog(&Table::open_or_create(store.clone(), TableOptions::default()).await.err().expect("made"));
        assert!(said.contains("The newest version there is 3, with 120 rows"), "{said}");
        std::fs::remove_dir_all(&dir).ok();
    }

    fn said_set_back(err: Option<anyhow::Error>) -> String {
        let err = err.expect("it was committed on the older version");
        assert!(err.is::<SetBack>(), "{err:#}");
        format!("{err:#}")
    }

    /// While the catalog names an older version of a table than a handle
    /// has, no commit of it is made on that one: not of rows, nor of a merge,
    /// a property or an expiry. Each says both versions and what to do. Once
    /// the catalog names the handle's version again, all are made. So it is
    /// where the catalog names a version made without the handle's, whatever
    /// its number; and one that was made from the handle's is gone on from,
    /// as the same change is that was made under two names.
    #[tokio::test(flavor = "current_thread")]
    async fn nothing_is_committed_on_a_version_older_than_the_one_held() {
        let (dir, store, catalog, name, mut table) = of_three_commits().await;
        let (at, before) = (catalog.current(&name).await.unwrap().unwrap(), named_before(&table, 2));
        let (more, merged) = (there(&store, "f4", 2).await, there(&store, "merged", 15).await);
        let sources: Vec<(ManifestRef, Vec<LiveFile>)> = table.manifests().to_vec().into_iter().zip(table.list_files().await.unwrap()).map(|(manifest, files)| (manifest, files.to_vec())).collect();
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
        let (times, lists) = (set_back(), || all_under(&dir).into_keys().filter(|name| name.to_str().unwrap().contains("/snap-")).count());
        let had = lists();
        for (n, err) in [
            table.append(std::slice::from_ref(&more), None).await.err(),
            table.append_logged(std::slice::from_ref(&more), None, Some(("log", "1|a"))).await.err(),
            table.replace(&sources, std::slice::from_ref(&merged)).await.err(),
            table.set_retention(Retention::Forever).await.err(),
            table.expire(i64::MAX).await.err(),
            table.refresh().await.err(),
            table.is_set_back().await.err(),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(
                said_set_back(err),
                format!("the catalog at {} names version 2 of the table {name}, and this program has version 4, with 150 rows: its database was put back to an earlier time, or a copy of it that lags answers. Nothing is committed on version 2 and nothing is deleted, and what a server has taken since stays in its log, where it has one. This program goes on by itself once the catalog names version 4 again or one made from it. To have it name version 4, without what others have committed since to the one it names now: siglake catalog point {name} {at}. To go on from version 2 instead, without what only version 4 has, stop every program that writes the table and start its server once with --go-on-from-older-version, which is for every table of that server", catalog.place()),
                "{n}"
            );
            assert_eq!(catalog.current(&name).await.unwrap().as_ref(), Some(&before), "{n}");
        }
        assert_eq!(lists(), had, "a commit that was not made left its manifest list");
        // It came to that once, and is so of one table more, which the server's figures say.
        let now = crate::metrics::Metrics::default().snapshot();
        assert!(now.tables_set_back >= 1 && now.catalog_set_backs > times[1], "{times:?}");
        let one = Behind::default();
        assert_eq!([true, true, false, false].map(|now| one.is(now)), [false, true, true, false]);

        // A second line, up to the same number and past it.
        let mut other = Table::open_or_create(store.clone(), TableOptions { from_older: true, ..TableOptions::default() }).await.unwrap();
        assert_eq!((other.version(), other.total_rows()), (2, 70));
        for version in 3..=6 {
            other.append(&[there(&store, &format!("other{version}"), 1).await], None).await.unwrap();
            assert_eq!(other.version(), version);
            let said = said_set_back(table.append(std::slice::from_ref(&more), None).await.err());
            let named = match version {
                3 => "names version 3 of the table".to_string(),
                _ => format!("names version {version} of the table {name}, which was made without version 4 that this program has, with 150 rows"),
            };
            assert!(said.contains(&named), "{named:?} is not in {said:?}");
        }
        assert_eq!(catalog.current(&name).await.unwrap(), other.state.location);

        // Another table's versions are not this one's, whatever they have. A
        // version without rows is before every one that has some.
        let (mut another, mut none) = (table.state.clone(), table.state.clone());
        (another.doc["table-uuid"], another.doc["snapshots"]) = (json!("2cd22b57-5127-4198-92ba-e4e67c79821b"), json!([]));
        (none.doc["snapshots"], none.doc["last-sequence-number"], none.doc["current-snapshot-id"]) = (json!([]), json!(0), json!(-1));
        assert!(another.leaves_out(&table.state) && !table.state.leaves_out(&none) && !table.state.leaves_out(&table.state));

        // Back to the first line.
        assert!(catalog.swap(&name, other.state.location.as_deref(), &at).await.unwrap());
        assert!(!table.refresh().await.unwrap());
        table.is_set_back().await.unwrap();
        assert_eq!(table.append(std::slice::from_ref(&more), None).await.unwrap().version, 5);
        // A version of the same number and the same snapshot under another name is the same.
        let (again, at) = (crate::catalog::metadata_name(5), catalog.current(&name).await.unwrap().unwrap());
        std::fs::copy(dir.join(inside(&store, &at).unwrap()), dir.join(&again)).unwrap();
        assert!(catalog.swap(&name, Some(&at), &store.url_for(&again)).await.unwrap());
        table.expire(i64::MAX).await.unwrap().unwrap();
        // And a later one of the line is what the next is made on, the handle's own snapshot gone from it or not.
        let mut third = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        third.append(&[there(&store, "f5", 1).await], None).await.unwrap();
        third.expire(i64::MAX).await.unwrap().unwrap();
        assert_eq!(table.append(&[there(&store, "f6", 1).await], None).await.unwrap().version, 9);
        assert_eq!(read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().rows, 190);
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Where another table was made at the place, after the one that a handle
    /// has, the handle says so, whatever that one's number is. It names no way
    /// back, which would leave out all that the new one has, and commits
    /// nothing. Once the catalog names the first again, a handle of the new
    /// one is told the way back to that. The file that the catalog names is
    /// read once a minute for it, and where it cannot be read, or an id says
    /// no time, what is said is what is said of a catalog that was put back.
    #[tokio::test(flavor = "current_thread")]
    async fn another_table_that_was_made_in_its_place_is_not_called_a_catalog_put_back() {
        let (dir, store, catalog, name, mut table) = of_three_commits().await;
        let (at, more) = (catalog.current(&name).await.unwrap().unwrap(), there(&store, "f4", 2).await);
        assert!(catalog.forget(&name).await.unwrap());
        tokio::time::sleep(Duration::from_millis(5)).await;
        let mut anew = Table::open_or_create(store.clone(), TableOptions { over_old: true, ..TableOptions::default() }).await.unwrap();
        let made = said_at(anew.uuid().unwrap().get_timestamp().unwrap().to_unix().0 as i64 * 1_000_000_000);
        let another = format!("the catalog at {} names another table under the name {name}, which was made at {made}, after the one that this program has (version 4, with 150 rows, at {at}). This program commits nothing to the new table and deletes nothing, and what a server has taken since stays in its log, where it has one, and goes into the new table at its next start. If the new table is meant, end this program and start it again. If it is not, leave this program running and have the old one back at once, since upkeep of the new table may delete the old one's files: see \"When the catalog's database is put back\" in docs/running.md", catalog.place());
        let put_back = |named: &str, version: u64, file: &str| {
            let said = format!("the catalog at {} names version {named}: its database was put back to an earlier time, or a copy of it that lags answers. ", catalog.place());
            let way = format!(". To have it name version {version}, without what others have committed since to the one it names now: siglake catalog point {name} {file}. ");
            move |err: Option<anyhow::Error>| {
                let err = said_set_back(err);
                assert!(err.starts_with(&said) && err.contains(&way), "{said:?} and {way:?} are not in {err:?}");
            }
        };
        // Below the number of the one held, at it and past it.
        for version in 1..=5 {
            if version > 1 {
                anew.append(&[there(&store, &format!("new{version}"), 1).await], None).await.unwrap();
            }
            let named = catalog.current(&name).await.unwrap();
            let files = all_under(&dir);
            for err in [table.append(std::slice::from_ref(&more), None).await.err(), table.expire(i64::MAX).await.err(), table.refresh().await.err(), table.is_set_back().await.err()] {
                assert_eq!(said_set_back(err), another, "{version}");
            }
            assert!(anew.version() == version && catalog.current(&name).await.unwrap() == named && files.keys().all(|file| file.exists()), "{version}");
        }
        // The first again: the way back is the new one's, to whoever has that.
        let newest = catalog.current(&name).await.unwrap().unwrap();
        assert!(catalog.swap(&name, Some(&newest), &at).await.unwrap());
        assert!(!table.refresh().await.unwrap());
        put_back(&format!("4 of the table {name}, and this program has version 5, with 40 rows"), 5, &newest)(anew.refresh().await.err());
        for version in 5..=6 {
            assert_eq!(table.append(&[there(&store, &format!("old{version}"), 1).await], None).await.unwrap().version, version);
            put_back(&format!("{version} of the table {name}, which was made without version 5 that this program has, with 40 rows"), 5, &newest)(anew.refresh().await.err());
        }

        // What the file has said is gone by for a minute, whether it said something or could not be read.
        let old = catalog.current(&name).await.unwrap().unwrap();
        let first = metadata_files(&store).await.unwrap().0.into_iter().filter(|file| crate::catalog::version_of(file) == Some(2)).map(|file| format!("metadata/{file}")).collect::<Vec<_>>();
        let of_the_new = |file: &String| serde_json::from_slice::<Value>(&std::fs::read(dir.join(file)).unwrap()).unwrap()["table-uuid"] == anew.state.doc["table-uuid"];
        let second = first.iter().find(|file| of_the_new(file)).unwrap().clone();
        let (kept, away) = (dir.join(&second), dir.join("away"));
        assert!(catalog.swap(&name, Some(&old), &store.url_for(&second)).await.unwrap());
        let another = another.replace(&format!("version 4, with 150 rows, at {at}"), &format!("version 6, with 170 rows, at {old}"));
        let put_back = put_back(&format!("2 of the table {name}, and this program has version 6, with 170 rows"), 6, &old);
        let long_ago = |table: &Table| table.behind.by_name.lock().unwrap().as_mut().unwrap().2 -= Behind::LIST_READ_EVERY;
        assert_eq!(said_set_back(table.refresh().await.err()), another);
        std::fs::rename(&kept, &away).unwrap();
        assert_eq!(said_set_back(table.refresh().await.err()), another);
        long_ago(&table);
        put_back(table.refresh().await.err());
        std::fs::rename(&away, &kept).unwrap();
        put_back(table.refresh().await.err());
        long_ago(&table);
        assert_eq!(said_set_back(table.refresh().await.err()), another);
        // Nor does a store that does not answer say anything, or an id without a time.
        let answers = std::mem::replace(&mut table.store.store, crate::faults::failing(store.store.clone(), "get=1"));
        long_ago(&table);
        put_back(table.refresh().await.err());
        table.store.store = answers;
        long_ago(&table);
        table.state.doc["table-uuid"] = json!("2cd22b57-5127-4198-92ba-e4e67c79821b");
        put_back(table.refresh().await.err());
        // Where no file is known of the version held, none is said.
        let held = Newest { version: 4, rows: 150, file: String::new() };
        let line = SetBack { catalog: catalog.place(), table: name.to_string(), named: 1, apart: false, since: Some(0), held, had: true, start: false }.to_string();
        assert!(line.contains("which was made at 1970-01-01T00:00:00Z, after the one that this program has (version 4, with 150 rows). This program"), "{line}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A server's handle waits while the catalog names an older version, and
    /// goes on once it does no more. Told to stop it waits no longer, but
    /// with rows that no log has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_servers_commit_waits_while_the_catalog_names_an_older_version() {
        for (logged, stops) in [(true, false), (true, true), (false, true)] {
            let (dir, store, catalog, name, mut table) = of_three_commits().await;
            let (at, before) = (catalog.current(&name).await.unwrap().unwrap(), named_before(&table, 3));
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            table.waits_until(stop.clone());
            assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
            let more = there(&store, "f4", 2).await;
            let commit = tokio::spawn(async move { table.append_logged(&[more], None, logged.then_some(("log", "1|a"))).await });
            tokio::time::sleep(TriedAgain::EVERY * 3 / 2).await;
            assert!(!commit.is_finished());
            stop.store(stops, Relaxed);
            tokio::time::sleep(TriedAgain::EVERY * 3).await;
            assert_eq!(commit.is_finished(), logged && stops);
            assert_eq!(catalog.current(&name).await.unwrap(), Some(before.clone()));
            assert!(catalog.swap(&name, Some(&before), &at).await.unwrap());
            let rows = match commit.await.unwrap() {
                Ok(outcome) => {
                    assert_eq!(outcome.version, 5);
                    170
                }
                Err(err) => {
                    said_set_back(Some(err));
                    assert!(logged && stops);
                    150
                }
            };
            assert_eq!(read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().rows, rows);
            assert!(catalog.forget(&name).await.unwrap());
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// A commit whose answer is lost was made, and the catalog is then asked in
    /// a copy that is two versions behind: its writer is told that the table
    /// was set back, and gives up. What the commit stored stays, since the
    /// version that was made needs it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_may_have_been_committed_keeps_its_files_where_its_writer_gives_up() {
        for merge in [false, true] {
            let (dir, store, catalog, name, mut table) = of_three_commits().await;
            let (more, merged, before) = (there(&store, "f4", 2).await, there(&store, "merged", 15).await, named_before(&table, 3));
            let sources: Vec<(ManifestRef, Vec<LiveFile>)> = table.manifests().to_vec().into_iter().zip(table.list_files().await.unwrap()).map(|(manifest, files)| (manifest, files.to_vec())).collect();
            let answer = catalog.lose_an_answer(crate::catalog::Fate::Done);
            let meanwhile = async {
                answer.done().await;
                catalog.lag(u32::MAX, &before);
                answer.over();
            };
            let commit = async {
                match merge {
                    true => table.replace(&sources, &[merged]).await,
                    false => table.append(&[more], None).await,
                }
            };
            let (outcome, ()) = tokio::join!(commit, meanwhile);
            said_set_back(outcome.err());
            catalog.lag(0, "");
            assert_eq!(crate::catalog::version_of(&catalog.current(&name).await.unwrap().unwrap()), Some(5));
            assert_eq!(read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().rows, if merge { 150 } else { 170 });
            assert!(catalog.forget(&name).await.unwrap());
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// A table is not opened to be written at an older version than was made
    /// of it, which the list of its newest files says: that name is written
    /// once a version is made. What tries at later versions have left says
    /// nothing, nor does a list that is not there or is another table's. Told
    /// to go on from the older version it does, and is told so once.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_is_not_opened_at_an_older_version_than_was_made_of_it() {
        let (dir, store, catalog, name, table) = of_three_commits().await;
        let (at, before) = (catalog.current(&name).await.unwrap().unwrap(), named_before(&table, 2));
        let open = async |from_older| Table::open_or_create(store.clone(), TableOptions { from_older, ..TableOptions::default() }).await;
        // A try at version 5 and one at 9, whole and never made.
        for version in [5, 9] {
            std::fs::copy(dir.join(inside(&store, &at).unwrap()), dir.join(crate::catalog::metadata_name(version))).unwrap();
        }
        assert_eq!(open(false).await.unwrap().version(), 4);

        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
        let current = dir.join(CURRENT_LIST);
        let list = std::fs::read(&current).unwrap();
        let lists = |list: &[u8], change: &dyn Fn(&mut FileList)| {
            let mut list = FileList::decode(list).unwrap();
            change(&mut list);
            std::fs::write(&current, list.encode().unwrap()).unwrap();
        };
        let says = |file: &str| format!("the catalog at {} names version 2 of the table {name}, and version 4 was made, with 150 rows: its database was put back to an earlier time, or a copy of it that lags answers. Nothing is committed on version 2 and nothing is deleted{file}. To go on from version 2 instead, without what only version 4 has, stop every program that writes the table and start its server once with --go-on-from-older-version, which is for every table of that server", catalog.place());
        let way = format!(". To have it name version 4, without what others have committed since to the one it names now: siglake catalog point {name} {at}");
        assert_eq!(said_set_back(open(false).await.err()), says(&way));
        assert!(Table::open(store.clone(), TableOptions::default()).await.err().unwrap().is::<SetBack>());
        // Nor does upkeep go by that version, to which the later one's files are nobody's.
        let (all, files) = (crate::upkeep::UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after: Some(Duration::ZERO), retention: None, anothers: false }, all_under(&dir));
        assert_eq!(said_set_back(crate::upkeep::run(&store, Shape::Otel, &all, false, &mut Default::default()).await.err()), says(&way));
        assert!(all_under(&dir) == files);
        // The list of a release that did not say whose it is. A try at the same version is not taken for it.
        let mut tried = table.state.doc.clone();
        tried["current-snapshot-id"] = json!(4242);
        std::fs::write(dir.join(crate::catalog::metadata_name(4)), tried.to_string()).unwrap();
        lists(&list, &|list| list.metadata = None);
        assert_eq!(said_set_back(open(false).await.err()), says(&way));
        // The version's metadata is gone from the store.
        let kept = std::fs::read(dir.join(inside(&store, &at).unwrap())).unwrap();
        std::fs::remove_file(dir.join(inside(&store, &at).unwrap())).unwrap();
        assert_eq!(said_set_back(open(false).await.err()), says(". No metadata file of version 4 could be read"));
        // Another table's, over which this one was made.
        let of_another = String::from_utf8(kept.clone()).unwrap().replace(table.state.doc["table-uuid"].as_str().unwrap(), "2cd22b57-5127-4198-92ba-e4e67c79821b");
        std::fs::write(dir.join(inside(&store, &at).unwrap()), of_another).unwrap();
        assert_eq!(open(false).await.unwrap().version(), 2);
        std::fs::write(dir.join(inside(&store, &at).unwrap()), kept).unwrap();
        // None, one that cannot be read, and one of an earlier version.
        std::fs::write(&current, b"no list").unwrap();
        assert_eq!(open(false).await.unwrap().version(), 2);
        lists(&list, &|list| list.version = 1);
        assert_eq!(open(false).await.unwrap().version(), 2);
        std::fs::remove_file(&current).unwrap();
        assert_eq!(open(false).await.unwrap().version(), 2);

        // One that is written between the two questions is of a version made since: no error.
        std::fs::write(&current, &list).unwrap();
        catalog.lag(1, &before);
        assert!(catalog.swap(&name, Some(&before), &at).await.unwrap());
        assert_eq!(open(false).await.unwrap().version(), 4);

        // Told to go on, and then as any other.
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
        assert!(open(false).await.err().unwrap().is::<SetBack>());
        // But not where the older one is not whole, or the place is another name's too: nothing is left out.
        let refused = async |says: &str| {
            let (files, said) = (all_under(&dir), format!("{:#}", open(true).await.err().unwrap()));
            assert!(said.starts_with(&format!("--go-on-from-older-version is given, and the table {name} is not gone on with from version 2: ")) && said.contains(says), "{said}");
            assert!(all_under(&dir) == files);
        };
        let (rows, aside) = (dir.join("data/f1.parquet"), dir.join("data/f1.aside"));
        std::fs::rename(&rows, &aside).unwrap();
        refused("version 2 of the table at").await;
        std::fs::rename(&aside, &rows).unwrap();
        let second = crate::catalog::TableName { table: format!("{}_2", name.table), ..name.clone() };
        assert!(catalog.swap(&second, None, &at).await.unwrap());
        refused(&format!("as {second} too")).await;
        assert!(catalog.forget(&second).await.unwrap());
        // What a server has to do before that is done while nothing is left out yet, and where it fails nothing is.
        let (files, mut came) = (all_under(&dir), 0);
        let mut fails = || {
            came += 1;
            bail!("the requests cannot be forgotten")
        };
        let said = Table::open_or_create_and(store.clone(), TableOptions { from_older: true, ..TableOptions::default() }, &mut fails).await.err().unwrap();
        assert!(came == 1 && format!("{said:#}").ends_with("version 4: the requests cannot be forgotten") && all_under(&dir) == files, "{said:#}");
        assert_eq!(open(true).await.unwrap().version(), 2);
        assert!(!dir.join("metadata/v3.files.json.zst").exists() && !dir.join("metadata/v4.files.json.zst").exists());
        let mut on = open(false).await.unwrap();
        on.append(&[there(&store, "f7", 1).await], None).await.unwrap();
        assert_eq!(read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().rows, 80);
        assert_eq!(open(false).await.unwrap().version(), 3);
        // A copy that lags for a moment stops no look of upkeep.
        catalog.lag(1, named_before(&on, 1).as_str());
        not_set_back(&store).await.unwrap();
        // And back to the later one.
        crate::catalog::point(&catalog, &name, &at, "us-west-2").await.unwrap();
        assert_eq!(open(false).await.unwrap().total_rows(), 150);
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
        assert_eq!(said_set_back(open(false).await.err()), says(&way), "the list is still that of the version made since");
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// `--go-on-from-older-version` checks positions, fields, and index words
    /// before forgetting remembered requests or deleting later file lists, so
    /// a mismatched start leaves everything unchanged and a plain start is
    /// still refused afterwards.
    #[tokio::test(flavor = "current_thread")]
    async fn a_start_from_an_older_version_checks_its_index_before_changing_anything() {
        let (dir, store, catalog, name) = cataloged();
        let created = TableOptions {
            positions: false,
            fields: false,
            index: Some(crate::index::IndexSet { seg3: true, any_script: false, ..Default::default() }),
            ..TableOptions::default()
        };
        let mut table = Table::open_or_create(store.clone(), created).await.unwrap();
        for (n, tens) in [(1, 7), (2, 5), (3, 3)] {
            table.append(&[there(&store, &format!("f{n}"), tens).await], Some(&delta(tens, "a"))).await.unwrap();
        }
        let (at, before) = (catalog.current(&name).await.unwrap().unwrap(), named_before(&table, 2));
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());

        let mismatches = [
            (TableOptions { positions: true, from_older: true, ..created }, "positions in its indexes"),
            (TableOptions { fields: true, from_older: true, ..created }, "values of ["),
            (
                TableOptions {
                    index: Some(crate::index::IndexSet { seg3: true, any_script: true, ..Default::default() }),
                    from_older: true,
                    ..created
                },
                "words of ",
            ),
        ];
        for (options, why) in mismatches {
            let (files, mut left) = (all_under(&dir), false);
            let mut leaving = || {
                left = true;
                Ok(())
            };
            let Err(err) = Table::open_or_create_and(store.clone(), options, &mut leaving).await else {
                panic!("the table is gone on with by a start whose indexes are not its own ({why}), and the later versions are left out");
            };
            let said = format!("{err:#}");
            assert!(said.contains("nothing is changed") && said.contains(why), "{said}");
            assert!(!left, "leaving() ran before index check for {why}");
            assert!(all_under(&dir) == files, "files changed before index check for {why}");
            assert!(dir.join("metadata/current.files.json.zst").exists());
            assert!(dir.join("metadata/v4.files.json.zst").exists());

            let plain = Table::open_or_create(store.clone(), created).await.err().unwrap();
            assert!(plain.is::<SetBack>(), "{plain:#}");
        }
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// When `none_later` set the table back because of `current.files.json.zst`
    /// and a later re-read finds no later version in the list, `behind.so` is
    /// cleared too. When `by_list` was empty (set back by `named_now` instead),
    /// `none_later` leaves `behind.so` set.
    #[tokio::test(flavor = "current_thread")]
    async fn none_later_clears_set_back_once_the_list_is_gone() {
        let (dir, store, catalog, name, table) = of_three_commits().await;
        let (at, before) = (catalog.current(&name).await.unwrap().unwrap(), named_before(&table, 2));
        let list = dir.join("metadata/current.files.json.zst");
        let saved = std::fs::read(&list).unwrap();
        std::fs::remove_file(&list).unwrap();
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());

        let handle = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!(handle.version(), 2);
        std::fs::write(&list, &saved).unwrap();

        let err = handle.none_later().await.unwrap_err();
        assert!(err.is::<SetBack>(), "{err:#}");
        assert!(handle.behind.so.load(Relaxed) && handle.behind.by_list().is_some());

        // Remove the list and expire the re-read interval.
        std::fs::remove_file(&list).unwrap();
        if let Some((_, read)) = handle.behind.by_list.lock().unwrap().as_mut() {
            *read -= Behind::LIST_READ_EVERY + Duration::from_secs(1);
        }
        assert!(handle.none_later().await.unwrap());
        assert!(!handle.behind.so.load(Relaxed) && handle.behind.by_list().is_none());

        // A set-back not tracked in `by_list` (e.g. from `named_now`) is left set.
        handle.behind.is(true);
        assert!(handle.none_later().await.unwrap());
        assert!(handle.behind.so.load(Relaxed));

        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A compactor last looked before a server's last commit, and the
    /// catalog is put back to the version from before that: the one that the
    /// compactor has. It makes no commit on it, and leaves the list of the
    /// later version's files, by which alone a start sees that there was one.
    #[tokio::test(flavor = "current_thread")]
    async fn nothing_is_committed_on_the_version_held_where_a_later_one_was_made() {
        for does in ["expires", "merges", "keeps for ever", "seals"] {
            let (dir, store, catalog, name, mut server) = of_three_commits().await;
            let before = catalog.current(&name).await.unwrap().unwrap();
            let mut compactor = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
            let merged = there(&store, "merged", 15).await;
            let sources: Vec<(ManifestRef, Vec<LiveFile>)> = compactor.manifests().to_vec().into_iter().zip(compactor.list_files().await.unwrap()).map(|(manifest, files)| (manifest, files.to_vec())).collect();
            server.append(&[there(&store, "f4", 2).await], None).await.unwrap();
            let at = catalog.current(&name).await.unwrap().unwrap();
            assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
            assert!(!compactor.refresh().await.unwrap(), "it has that version, and has not had a later one");
            let err = match does {
                "expires" => compactor.expire(i64::MAX).await.err(),
                "merges" => compactor.replace(&sources, std::slice::from_ref(&merged)).await.err(),
                "keeps for ever" => compactor.set_retention(Retention::Forever).await.err(),
                _ => compactor.seal().await.err(),
            };
            let start = Table::open_or_create(store.clone(), TableOptions::default()).await;
            let said = said_set_back(start.map(|table| -> () { panic!("a compactor {does}, and the start after it goes on from version {} with {} rows of 170", table.version(), table.total_rows()) }).err());
            assert!(said.contains("names version 4 of the table") && said.contains("and version 5 was made, with 170 rows"), "{does}: {said}");
            assert!(said_set_back(err).contains("and version 5 was made, with 170 rows"), "{does}");
            // And so it is from then on, of its rows too, until the catalog names the later one.
            assert!(compactor.refresh().await.unwrap_err().is::<SetBack>());
            assert!(compactor.append(&[there(&store, "f5", 1).await], None).await.unwrap_err().is::<SetBack>());
            assert_eq!(catalog.current(&name).await.unwrap().as_ref(), Some(&before), "{does}");
            assert_eq!(FileList::decode(&std::fs::read(dir.join(CURRENT_LIST)).unwrap()).unwrap().version, 5, "{does}");
            assert!(catalog.swap(&name, Some(&before), &at).await.unwrap());
            assert!(compactor.refresh().await.unwrap());
            assert_eq!((compactor.expire(i64::MAX).await.unwrap().unwrap().version, compactor.total_rows()), (6, 170));
            std::fs::remove_dir_all(&dir).ok();
        }
        // Where the catalog names the later one nothing is wrong, by a handle that has still to read it. Its list stays as well.
        let (dir, store, _, _, mut server) = of_three_commits().await;
        let mut compactor = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        server.append(&[there(&store, "f4", 2).await], None).await.unwrap();
        assert!(!compactor.republish().await.unwrap());
        assert_eq!((compactor.version(), FileList::decode(&std::fs::read(dir.join(CURRENT_LIST)).unwrap()).unwrap().version), (4, 5));
        assert_eq!(compactor.expire(i64::MAX).await.unwrap().unwrap().version, 6);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The same, where the later version is made and the catalog is put back
    /// while a try at a commit is under way, which is not made: it is asked
    /// again before the next. So it is where the catalog's database is away,
    /// and comes back as a copy that was behind.
    #[tokio::test(flavor = "current_thread")]
    async fn whether_a_later_version_was_made_is_asked_before_each_try() {
        let (dir, store, catalog, name, mut server) = of_three_commits().await;
        let before = catalog.current(&name).await.unwrap().unwrap();
        let mut compactor = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        let answer = catalog.lose_an_answer(crate::catalog::Fate::NotDone);
        let meanwhile = async {
            answer.done().await;
            server.append(&[there(&store, "f4", 2).await], None).await.unwrap();
            let at = catalog.current(&name).await.unwrap().unwrap();
            assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
            answer.over();
        };
        let (expired, ()) = tokio::join!(tokio::time::timeout(Duration::from_secs(60), compactor.expire(i64::MAX)), meanwhile);
        let said = said_set_back(expired.expect("it is tried for good").err());
        assert!(said.contains("names version 4 of the table") && said.contains("and version 5 was made, with 170 rows"), "{said}");
        assert_eq!(catalog.current(&name).await.unwrap().as_ref(), Some(&before));
        assert_eq!(FileList::decode(&std::fs::read(dir.join(CURRENT_LIST)).unwrap()).unwrap().version, 5);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A second server of the table that finds the same waits with what it
    /// commits, its rows among it, until the catalog names the later version
    /// or the server is to stop: then nothing of it is made.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_server_that_finds_that_a_later_version_was_made_waits_for_it() {
        for stopped in [false, true] {
            let (dir, store, catalog, name, mut server) = of_three_commits().await;
            let before = catalog.current(&name).await.unwrap().unwrap();
            let mut second = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
            let stops = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let waits = second.waits_until(stops.clone());
            server.append(&[there(&store, "f4", 2).await], None).await.unwrap();
            let (at, rows) = (catalog.current(&name).await.unwrap().unwrap(), there(&store, "f5", 1).await);
            assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
            let tried = tokio::spawn(async move { (second.expire(i64::MAX).await, second.append_logged(&[rows], None, Some(("log", "1|a"))).await) });
            let began = Instant::now();
            while !waits.load(Relaxed) {
                assert!(began.elapsed() < Duration::from_secs(60) && !tried.is_finished(), "it does not wait");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(TriedAgain::EVERY * 3).await;
            assert!(!tried.is_finished());
            assert_eq!(catalog.current(&name).await.unwrap().as_ref(), Some(&before));
            match stopped {
                false => assert!(catalog.swap(&name, Some(&before), &at).await.unwrap()),
                true => stops.store(true, Relaxed),
            }
            let (expired, rows) = tokio::time::timeout(Duration::from_secs(60), tried).await.expect("it waits for good").unwrap();
            if stopped {
                assert!(expired.unwrap_err().is::<SetBack>() && rows.unwrap_err().is::<SetBack>());
                assert_eq!(catalog.current(&name).await.unwrap().as_ref(), Some(&before));
            } else {
                assert_eq!((expired.unwrap().unwrap().version, rows.unwrap().version), (6, 7));
                assert_eq!(read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().rows, 180);
            }
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// Whether a later version was made than the catalog names is not known
    /// where the store does not answer: that is no answer that there was
    /// none. A store that may say of what is not there that it may not be read
    /// has no list there.
    #[tokio::test(flavor = "current_thread")]
    async fn a_store_that_does_not_answer_does_not_say_that_no_later_version_was_made() {
        let (dir, store, catalog, name, table) = of_three_commits().await;
        let (at, before) = (catalog.current(&name).await.unwrap().unwrap(), named_before(&table, 2));
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
        for seed in 0..40 {
            let halting = Store { store: crate::faults::failing(store.store.clone(), &format!("get=0.25,seed={seed}")), ..store.clone() };
            if let Ok(opened) = Table::open_or_create(halting, TableOptions::default()).await {
                panic!("version {} is gone on with, by seed {seed}", opened.version());
            }
        }
        let (silent, asked) = Asked::over();
        for (says, none) in [("refused", true), ("failing", false)] {
            asked.says.lock().unwrap().insert(current_list_key(&silent).to_string(), says);
            assert_eq!(made_later(&silent, 2, &table.state.doc, false).await.is_ok_and(|later| later.is_none()), none, "{says}");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A program that waits, since it has found that a later version was
    /// made, asks the catalog each time and reads the list again each minute.
    /// A store that refuses it then has not said that it is gone, and nothing
    /// is committed for that. What the catalog says is heard all the same.
    #[tokio::test(flavor = "current_thread")]
    async fn a_later_version_that_was_found_is_not_given_up_for_a_refusal() {
        let (dir, store, catalog, name, mut server) = of_three_commits().await;
        let (before, asked) = (catalog.current(&name).await.unwrap().unwrap(), Asked::of(store.store.clone()));
        let mut compactor = Table::open(Store { store: asked.clone(), ..store.clone() }, TableOptions::default()).await.unwrap().unwrap();
        server.append(&[there(&store, "f4", 2).await], None).await.unwrap();
        let at = catalog.current(&name).await.unwrap().unwrap();
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
        assert!(compactor.expire(i64::MAX).await.unwrap_err().is::<SetBack>());

        let list = current_list_key(&store).to_string();
        let long_ago = |compactor: &Table| compactor.behind.by_list.lock().unwrap().as_mut().unwrap().1 -= Behind::LIST_READ_EVERY;
        let requests = asked.requests.load(Relaxed);
        for _ in 0..2 {
            assert!(compactor.refresh().await.unwrap_err().is::<SetBack>());
        }
        assert_eq!(asked.requests.load(Relaxed), requests, "the list is read again within the minute");
        long_ago(&compactor);
        asked.says.lock().unwrap().insert(list.clone(), "refused");
        let err = compactor.refresh().await.err().expect("for one refusal it goes on from the version before");
        assert!(may_not_read(&err), "{err:#}");
        assert!(compactor.behind.so.load(Relaxed) && asked.requests.load(Relaxed) == requests + 1);
        asked.says.lock().unwrap().remove(&list);
        assert!(compactor.refresh().await.unwrap_err().is::<SetBack>());
        assert_eq!(asked.requests.load(Relaxed), requests + 3, "the list and what it names, once");
        assert!(compactor.append(&[there(&store, "f5", 1).await], None).await.unwrap_err().is::<SetBack>());
        assert_eq!(catalog.current(&name).await.unwrap().as_ref(), Some(&before));
        assert_eq!(FileList::decode(&std::fs::read(dir.join(CURRENT_LIST)).unwrap()).unwrap().version, 5);

        // Refused for good, it goes on once the catalog names the later one.
        long_ago(&compactor);
        asked.says.lock().unwrap().insert(list.clone(), "refused");
        assert!(catalog.swap(&name, Some(&before), &at).await.unwrap());
        let expired = tokio::time::timeout(Duration::from_secs(60), compactor.expire(i64::MAX)).await.expect("it asks the store alone, for good");
        assert_eq!((expired.unwrap().unwrap().version, compactor.total_rows()), (6, 170));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The list of a release that did not say where its version's metadata is
    /// has that looked for among the files there, which not every program may
    /// list. It then goes on all the same beside a server of that release, and
    /// where the catalog was put back it is only not said where the metadata is.
    #[tokio::test(flavor = "current_thread")]
    async fn a_store_that_may_not_be_listed_stops_no_commit() {
        let (dir, store, catalog, name, mut older) = of_three_commits().await;
        let asked = Asked::of(store.store.clone());
        let mut table = Table::open(Store { store: asked.clone(), ..store.clone() }, TableOptions::default()).await.unwrap().unwrap();
        asked.says.lock().unwrap().insert(store.key("metadata").to_string(), "refused");
        assert!(may_not_read(&metadata_files(&table.store).await.unwrap_err()));
        let mut as_an_older_release = async |n: &str| {
            older.refresh().await.unwrap();
            older.append(&[there(&store, n, 2).await], None).await.unwrap();
            let mut list = FileList::decode(&std::fs::read(dir.join(CURRENT_LIST)).unwrap()).unwrap();
            assert!(list.metadata.take().is_some());
            std::fs::write(dir.join(CURRENT_LIST), list.encode().unwrap()).unwrap();
        };
        as_an_older_release("f4").await;
        let expired = tokio::time::timeout(Duration::from_secs(60), table.expire(i64::MAX)).await.expect("it asks for good, and commits nothing");
        assert_eq!((expired.unwrap().unwrap().version, table.total_rows()), (6, 170));

        let before = catalog.current(&name).await.unwrap().unwrap();
        as_an_older_release("f5").await;
        let at = catalog.current(&name).await.unwrap().unwrap();
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
        let kept = tokio::time::timeout(Duration::from_secs(60), table.set_retention(Retention::For(Duration::from_secs(3600)))).await.expect("it asks for good");
        let said = said_set_back(kept.err());
        assert!(said.contains("names version 6 of the table") && said.contains("and version 7 was made, with 190 rows") && said.contains(". No metadata file of version 7 could be read. To go on from version 6"), "{said}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Two versions of one number: a list of files says which it is of, and
    /// one of the other is read by nobody, under the fixed name or its own.
    #[tokio::test(flavor = "current_thread")]
    async fn a_list_of_another_version_of_the_same_number_is_not_read() {
        let (dir, store, catalog, name, mut table) = of_three_commits().await;
        let (at, before) = (catalog.current(&name).await.unwrap().unwrap(), named_before(&table, 3));
        let first = std::fs::read(dir.join("metadata/v4.files.json.zst")).unwrap();
        assert_eq!(FileList::decode(&first).unwrap().metadata, Some(inside(&store, &at).unwrap()));
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
        let mut other = Table::open_or_create(store.clone(), TableOptions { from_older: true, ..TableOptions::default() }).await.unwrap();
        other.append(&[there(&store, "f4", 1).await], None).await.unwrap();
        for list in ["metadata/v4.files.json.zst", CURRENT_LIST] {
            std::fs::write(dir.join(list), &first).unwrap();
        }
        assert_eq!(read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().rows, 130);
        // Nor by who opens the table to write it, and it is written again.
        let mut next = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        assert_eq!(next.list_files().await.unwrap().iter().flat_map(|files| files.iter()).map(|file| file.rows).sum::<u64>(), 130);
        assert!(next.republish().await.unwrap() && !next.republish().await.unwrap());
        assert_eq!(FileList::decode(&std::fs::read(dir.join(CURRENT_LIST)).unwrap()).unwrap().rows, 130);
        assert!(catalog.swap(&name, next.state.location.as_deref(), &at).await.unwrap());
        assert!(!table.refresh().await.unwrap());
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The answer to a commit is lost, which was made, and the catalog is
    /// then asked in a copy that does not have it yet: nothing is concluded
    /// from that. The commit is found once the copy has it, and is in the
    /// table once, of rows with a log and without and of a merge.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_made_is_not_given_up_for_a_catalog_that_lags() {
        for what in ["rows", "logged", "merge"] {
            let (dir, store, catalog, name, mut table) = of_three_commits().await;
            let before = catalog.current(&name).await.unwrap().unwrap();
            let (more, merged) = (there(&store, "f4", 2).await, there(&store, "merged", 15).await);
            let sources: Vec<(ManifestRef, Vec<LiveFile>)> = table.manifests().to_vec().into_iter().zip(table.list_files().await.unwrap()).map(|(manifest, files)| (manifest, files.to_vec())).collect();
            let answer = catalog.lose_an_answer(crate::catalog::Fate::Done);
            let meanwhile = async {
                answer.done().await;
                catalog.lag(5, &before);
                answer.over();
            };
            let commit = async {
                match what {
                    "merge" => table.replace(&sources, &[merged]).await,
                    "logged" => table.append_logged(&[more], None, Some(("log", "1|a"))).await,
                    _ => table.append(&[more], None).await,
                }
            };
            let (outcome, ()) = tokio::join!(commit, meanwhile);
            assert_eq!(outcome.unwrap_or_else(|err| panic!("{what}: {err:#}")).version, 5, "{what}");
            assert_eq!(crate::catalog::version_of(&catalog.current(&name).await.unwrap().unwrap()), Some(5), "{what}");
            let read = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
            assert_eq!((read.rows, read.files.len()), if what == "merge" { (150, 1) } else { (170, 4) }, "{what}");
            assert!(catalog.forget(&name).await.unwrap());
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// A table that another node makes while this one looks at its place has
    /// files there by then, and is that one's.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_that_another_node_has_made_by_then_is_not_an_old_one() {
        let (dir, store, catalog, name, _) = of_three_commits().await;
        assert!(matches!(lies_there(&store).await.unwrap(), Lies::Made));
        assert!(catalog.forget(&name).await.unwrap());
        assert!(matches!(lies_there(&store).await.unwrap(), Lies::Old(..)));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Where somebody says so a table is made there all the same, and that
    /// is said. It is another table, without a row, and no list of the old
    /// one's files is left under a number that it comes to, which a reader
    /// would take for the new version's.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_is_made_over_an_old_one_where_somebody_says_so() {
        let (dir, store, catalog, name, old) = of_three_commits().await;
        std::fs::write(dir.join("metadata/m-g0.files.json.zst"), b"of a gathered manifest").unwrap();
        assert!(catalog.forget(&name).await.unwrap());
        // What a server has to do before that is done while the old one is still whole, and where it fails no table is made.
        let (files, mut came) = (all_under(&dir), 0);
        let mut fails = || {
            came += 1;
            bail!("the requests cannot be forgotten")
        };
        let said = Table::open_or_create_and(store.clone(), TableOptions { over_old: true, ..TableOptions::default() }, &mut fails).await.err().expect("nobody is told that the old one's rows are no part of the new one");
        assert_eq!((came, format!("{said:#}").as_str()), (1, "--make-over-old-files is given, and no table is made: nothing is changed: the requests cannot be forgotten"));
        assert!(all_under(&dir) == files && catalog.current(&name).await.unwrap().is_none());
        let mut table = Table::open_or_create(store.clone(), TableOptions { over_old: true, ..TableOptions::default() }).await.unwrap();
        assert_eq!((table.version(), table.total_rows()), (1, 0));
        assert_ne!(table.uuid(), old.uuid());
        assert!(dir.join("metadata/m-g0.files.json.zst").exists(), "the list of a gathered manifest's files is upkeep's to delete as well");
        let said: Vec<String> = SAID_MADE_OVER.lock().unwrap().iter().filter(|said| said.contains(&store.url)).cloned().collect();
        assert_eq!(said, [format!("the table {name} is made anew at {}, as --make-over-old-files says, over the files of the one that was there, whose newest version was 4, with 150 rows: they are no part of the new table, and upkeep deletes them", store.url)]);
        let mut lists = metadata_files(&store).await.unwrap().1.iter().map(|list| list.filename().unwrap().to_string()).collect::<Vec<_>>();
        lists.sort();
        assert_eq!(lists, ["current.files.json.zst", "v1.files.json.zst"]);
        assert!(["f1", "f2", "f3"].iter().all(|file| dir.join(format!("data/{file}.parquet")).exists()), "the old files are upkeep's to delete");
        table.append(&[there(&store, "f4", 1).await], None).await.unwrap();
        let read = read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((read.version, read.rows), (2, 10));
        // Told so with nothing there, or with the table where it is, it makes or opens it as ever and says nothing.
        let again = Table::open_or_create(store.clone(), TableOptions { over_old: true, ..TableOptions::default() }).await.unwrap();
        assert_eq!((again.version(), again.total_rows()), (2, 10));
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A program at work whose table has gone from the catalog says that,
    /// with the version it had and how the table is had back, whatever it was
    /// to commit: rows, a merge, how long rows are kept, old snapshots to let
    /// go of. It commits none of it, and once the catalog has the table again
    /// it does.
    #[tokio::test(flavor = "current_thread")]
    async fn a_commit_to_a_table_that_its_catalog_no_longer_has_says_so() {
        let (dir, store, catalog, name, mut table) = of_three_commits().await;
        let at = catalog.current(&name).await.unwrap().unwrap();
        let more = there(&store, "f4", 2).await;
        let merged = there(&store, "merged", 15).await;
        assert!(catalog.forget(&name).await.unwrap());
        let sources: Vec<(ManifestRef, Vec<LiveFile>)> = table.manifests().to_vec().into_iter().zip(table.list_files().await.unwrap()).map(|(manifest, files)| (manifest, files.to_vec())).collect();
        let errors = [
            table.append(std::slice::from_ref(&more), None).await.err(),
            table.replace(&sources, std::slice::from_ref(&merged)).await.err(),
            table.set_retention(Retention::Forever).await.err(),
            table.expire(i64::MAX).await.err(),
        ];
        let begins = format!("the catalog at {} no longer has the table {name}, which this program had at version 4: nothing is committed to it. Its files are still at {}", catalog.place(), store.url);
        for (n, err) in errors.into_iter().chain([table.refresh().await.err()]).enumerate() {
            let said = not_in_catalog(&err.expect("committed"));
            // Rows end the server that commits them, with all there is to say. The others are said again and again.
            let ends = match n {
                0 => format!(". The newest version there is 4, with 150 rows. To have that table back, put it into the catalog again: siglake catalog point {name} {at}. The rows that were not committed are in the server's log, where it has one, and are read from there once the table is back"),
                _ => ", and siglake catalog point puts it back".to_string(),
            };
            assert_eq!(said, format!("{begins}{ends}"));
        }
        assert!(catalog.current(&name).await.unwrap().is_none());
        assert!(catalog.swap(&name, None, &at).await.unwrap());
        assert_eq!(table.append(&[more], None).await.unwrap().version, 5);
        assert_eq!(read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().rows, 170);
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A store in memory that writes down what is asked of the versions'
    /// own names and of the listing of them, and does as it is told when a
    /// version is next put: see `lose` and `then`.
    struct Asked {
        inner: Arc<dyn ObjectStore>,
        asked: Arc<std::sync::Mutex<Vec<String>>>,
        /// How many requests it has had, of any name.
        requests: std::sync::atomic::AtomicU64,
        /// A version that is said not to be there though it is, or none.
        hidden: std::sync::atomic::AtomicU64,
        /// A version that is not given out so many times more: as one that
        /// this program may not read, or as by a store that fails.
        refuses: std::sync::Mutex<(u64, u32, bool)>,
        /// How many times are left of those when the store fails once for
        /// another reason.
        fails: std::sync::atomic::AtomicU32,
        /// The versions as far as this one take a second to be read.
        slow: std::sync::atomic::AtomicU64,
        /// What else is so of an object by this name: it is `refused` to who
        /// asks for it, or the store is `failing`, says that it is `not
        /// there` though it lists it, answers `slow`, or gives it out and
        /// has it `not listed`, or refuses or fails then too; or it is `not
        /// deleted`.
        says: std::sync::Mutex<HashMap<String, &'static str>>,
        /// The put lands and its answer is lost.
        lose: std::sync::atomic::AtomicBool,
        /// Whoever waits for an answer that is `lost` is told that the name
        /// is taken: the store's client has asked again by itself.
        taken: std::sync::atomic::AtomicBool,
        /// The same, and the test says when: what others do meanwhile is
        /// done before whoever put is told.
        lost: std::sync::Mutex<Option<Arc<crate::catalog::LostAnswer>>>,
        /// What else happens in the store before the put is answered, told
        /// what was put: the versions that leave it and those that arrive.
        then: std::sync::Mutex<Option<Then>>,
        /// The versions that leave the store when it has next been listed.
        listed: std::sync::Mutex<Vec<u64>>,
        /// Those that arrive then: put while the listing's pages were read,
        /// at a name it had passed.
        arrives: std::sync::Mutex<Vec<(u64, Vec<u8>)>>,
    }

    type Then = Box<dyn FnOnce(&[u8]) -> Vec<(u64, Option<Vec<u8>>)> + Send>;

    impl Asked {
        /// A table's place in such a store.
        fn over() -> (Store, Arc<Asked>) {
            let asked = Self::of(Arc::new(object_store::memory::InMemory::new()));
            (Store { store: asked.clone(), prefix: String::new(), url: format!("memory:///asked-{}", uuid::Uuid::now_v7().simple()), pointer: None, again: None }, asked)
        }

        /// One that asks another store in its turn.
        fn of(inner: Arc<dyn ObjectStore>) -> Arc<Asked> {
            Arc::new(Asked { inner, asked: Arc::default(), requests: Default::default(), hidden: Default::default(), refuses: Default::default(), fails: Default::default(), slow: Default::default(), says: Default::default(), lose: Default::default(), taken: Default::default(), lost: Default::default(), then: Default::default(), listed: Default::default(), arrives: Default::default() })
        }

        /// By its name in the table's directory, or by the one a catalog's table gives it.
        fn version_of(location: &StorePath) -> Option<u64> {
            crate::catalog::version_of(location.as_ref())
        }

        fn name(version: u64) -> StorePath {
            StorePath::from(format!("metadata/v{version}.metadata.json"))
        }

        /// What has been asked since this was last asked.
        fn said(&self) -> Vec<String> {
            std::mem::take(&mut *self.asked.lock().unwrap())
        }

        /// What is there, by its names.
        async fn names(&self) -> Vec<String> {
            self.inner.list(None).map(|object| object.unwrap().location.to_string()).collect().await
        }

        /// The versions leave the store oldest first, as upkeep retires them.
        async fn retire(&self, versions: std::ops::RangeInclusive<u64>) {
            for version in versions {
                self.inner.delete(&Self::name(version)).await.unwrap();
                let _ = self.inner.delete(&StorePath::from(format!("metadata/v{version}.files.json.zst"))).await;
            }
        }

        async fn bytes(&self, version: u64) -> Vec<u8> {
            self.inner.get(&Self::name(version)).await.unwrap().bytes().await.unwrap().to_vec()
        }

        async fn has(&self, version: u64) -> bool {
            self.inner.head(&Self::name(version)).await.is_ok()
        }

        /// A version another writer puts.
        async fn arrive(&self, version: u64, bytes: Vec<u8>) {
            self.inner.put(&Self::name(version), PutPayload::from(bytes)).await.unwrap();
        }
    }

    /// The document of a version as another writer would have put it at the
    /// name: `ms` later, and saying so.
    fn anothers(bytes: &[u8], ms: i64) -> Vec<u8> {
        let mut doc: Value = serde_json::from_slice(bytes).unwrap();
        doc["last-updated-ms"] = json!(doc["last-updated-ms"].as_i64().unwrap() + ms);
        doc["properties"]["written-by"] = json!("another");
        doc.to_string().into_bytes()
    }

    /// The document of the version another writer makes from the one of
    /// `bytes`, `ms` later: it says in its metadata log when that one was
    /// written, as every commit does.
    fn made_from(bytes: &[u8], ms: i64) -> Vec<u8> {
        let mut doc: Value = serde_json::from_slice(&anothers(bytes, ms)).unwrap();
        let written = doc["last-updated-ms"].as_i64().unwrap() - ms;
        push_bounded(&mut doc["metadata-log"], json!({"timestamp-ms": written, "metadata-file": "the one before"}), KEEP_METADATA_LOG);
        doc.to_string().into_bytes()
    }

    /// The same, where the other writer's commit put a snapshot of its own
    /// in the place of the one of `bytes`, which has left the metadata
    /// since: what that snapshot listed is in the table, and its number is
    /// in no version.
    fn built_on(bytes: &[u8], ms: i64) -> Vec<u8> {
        let mut doc: Value = serde_json::from_slice(&made_from(bytes, ms)).unwrap();
        let (was, now) = (doc["current-snapshot-id"].clone(), json!(new_snapshot_id()));
        let mut snapshot = doc["snapshots"].as_array().unwrap().iter().find(|snapshot| snapshot["snapshot-id"] == was).unwrap().clone();
        snapshot["snapshot-id"] = now.clone();
        doc["snapshots"] = json!([snapshot]);
        doc["current-snapshot-id"] = now.clone();
        if let Some(main) = doc.get_mut("refs").and_then(|refs| refs.get_mut("main")) {
            main["snapshot-id"] = now;
        }
        doc.to_string().into_bytes()
    }

    impl std::fmt::Debug for Asked {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "asked({:?})", self.inner)
        }
    }

    impl std::fmt::Display for Asked {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "asked({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Asked {
        async fn put_opts(&self, location: &StorePath, payload: PutPayload, opts: PutOptions) -> object_store::Result<object_store::PutResult> {
            self.requests.fetch_add(1, Relaxed);
            let Some(version) = Self::version_of(location) else { return self.inner.put_opts(location, payload, opts).await };
            let never = self.lost.lock().unwrap().take_if(|answer| answer.fate() == Fate::NotDone);
            if let Some(answer) = never {
                return Err(object_store::Error::Generic { store: "asked", source: answer.instead().await.into() });
            }
            self.asked.lock().unwrap().push(format!("put {version}"));
            let body: Vec<u8> = payload.iter().flat_map(|part| part.iter().copied()).collect();
            let put = self.inner.put_opts(location, PutPayload::from(body.clone()), opts).await?;
            let then = self.then.lock().unwrap().take();
            for (other, bytes) in then.map(|then| then(&body)).unwrap_or_default() {
                match bytes {
                    Some(bytes) => self.arrive(other, bytes).await,
                    None => self.inner.delete(&Self::name(other)).await?,
                }
            }
            let lost = self.lost.lock().unwrap().take();
            if let Some(answer) = lost {
                let said = answer.instead().await.into();
                return Err(match self.taken.load(Relaxed) {
                    true => object_store::Error::AlreadyExists { path: location.to_string(), source: said },
                    false => object_store::Error::Generic { store: "asked", source: said },
                });
            }
            match self.lose.swap(false, Relaxed) {
                true => Err(object_store::Error::Generic { store: "asked", source: "the answer was lost".into() }),
                false => Ok(put),
            }
        }

        async fn put_multipart_opts(&self, location: &StorePath, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &StorePath, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            self.requests.fetch_add(1, Relaxed);
            let says = self.says.lock().unwrap().get(location.as_ref()).copied();
            match says {
                Some("refused" | "not listed, refused") => return Err(object_store::Error::PermissionDenied { path: location.to_string(), source: "403".into() }),
                Some("failing" | "not listed, failing") => return Err(object_store::Error::Generic { store: "asked", source: "503".into() }),
                Some("not there") => return Err(object_store::Error::NotFound { path: location.to_string(), source: "404".into() }),
                Some("slow") => tokio::time::sleep(Duration::from_secs(30)).await,
                _ => {}
            }
            if let Some(version) = Self::version_of(location) {
                self.asked.lock().unwrap().push(format!("get {version}"));
                if self.hidden.load(Relaxed) == version {
                    return Err(object_store::Error::NotFound { path: location.to_string(), source: "hidden".into() });
                }
                if version <= self.slow.load(Relaxed) {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                let mut refuses = self.refuses.lock().unwrap();
                if refuses.0 == version && refuses.1 > 0 {
                    let fails = self.fails.load(Relaxed) == refuses.1;
                    refuses.1 -= 1;
                    return Err(match refuses.2 && !fails {
                        true => object_store::Error::PermissionDenied { path: location.to_string(), source: "403".into() },
                        false => object_store::Error::Generic { store: "asked", source: "503".into() },
                    });
                }
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(&self, locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
            let asked = self.asked.clone();
            self.requests.fetch_add(1, Relaxed);
            let locations = locations.inspect(move |location| {
                if let Some(version) = location.as_ref().ok().and_then(Self::version_of) {
                    asked.lock().unwrap().push(format!("delete {version}"));
                }
            });
            let stays = self.says.lock().unwrap().clone();
            let locations = locations.map(move |location| match location {
                Ok(location) if stays.get(location.as_ref()) == Some(&"not deleted") => Err(object_store::Error::Generic { store: "asked", source: "503".into() }),
                location => location,
            });
            self.inner.delete_stream(locations.boxed())
        }

        fn list(&self, prefix: Option<&StorePath>) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.requests.fetch_add(1, Relaxed);
            self.asked.lock().unwrap().push("list".to_string());
            let refused = prefix.filter(|prefix| self.says.lock().unwrap().get(prefix.as_ref()) == Some(&"refused")).map(|prefix| prefix.to_string());
            if let Some(path) = refused {
                return futures_util::stream::once(async { Err(object_store::Error::PermissionDenied { path, source: "403".into() }) }).boxed();
            }
            let (inner, gone, come) = (self.inner.clone(), std::mem::take(&mut *self.listed.lock().unwrap()), std::mem::take(&mut *self.arrives.lock().unwrap()));
            let after = futures_util::stream::once(async move {
                for version in gone {
                    let _ = inner.delete(&Self::name(version)).await;
                }
                for (version, bytes) in come {
                    let _ = inner.put(&Self::name(version), PutPayload::from(bytes)).await;
                }
            });
            let left_out: Vec<String> = self.says.lock().unwrap().iter().filter(|(_, says)| says.starts_with("not listed")).map(|(name, _)| name.clone()).collect();
            let listed = self.inner.list(prefix).try_filter(move |object| std::future::ready(!left_out.iter().any(|name| name == object.location.as_ref())));
            listed.chain(after.filter_map(|()| async { None })).boxed()
        }

        async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &StorePath, to: &StorePath, options: object_store::CopyOptions) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// What a handle has of the files of its first two commits, to put one
    /// merged file in their place.
    async fn first_two(table: &mut Table) -> Vec<(ManifestRef, Vec<LiveFile>)> {
        let groups = table.list_files().await.unwrap();
        table.manifests().to_vec().into_iter().zip(groups).take(2).map(|(manifest, files)| (manifest, files.as_ref().clone())).collect()
    }

    fn merged() -> DataFile {
        DataFile { path: "file:///tmp/t/data/merged.parquet".to_string(), rows: 30, ..file(3) }
    }

    /// The control. Every kind of commit of a table kept by its own
    /// directory puts its version at a name no version has had and then
    /// looks at the version before: one small request more than the put,
    /// and that version stands, written by the handle or read by another.
    /// Nothing is listed and nothing taken away. And every kind says in
    /// its version, as the last line of the metadata log, which version it
    /// was made from and when that one was written, whatever else a commit
    /// that keeps old snapshots for no time takes out of the log: upkeep
    /// knows a version's forerunner by that line.
    #[tokio::test(flavor = "current_thread")]
    async fn every_kind_of_commit_looks_at_the_version_before_and_finds_it_as_it_was() {
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.keep_snapshots_for(Some(Duration::ZERO));
        let (mut version, mut all) = (1, Vec::new());
        asked.said();
        for kind in ["rows", "rows", "merged files", "retention", "term packs", "expiry", "keep_as", "let_go"] {
            let made_from = table.state.i64_field("last-updated-ms");
            match kind {
                "rows" => drop(table.append(&[file(version)], Some(&delta(version, "api"))).await.unwrap()),
                "merged files" => {
                    let replaced = first_two(&mut table).await;
                    table.replace(&replaced, &[merged()]).await.unwrap();
                }
                "retention" => assert!(table.set_retention(Retention::For(Duration::from_secs(3600))).await.unwrap()),
                "term packs" => assert!(table.set_term_packs(&[PackRef { path: "index/pack-1.ktp".to_string(), size: 1234, tail: 0, tally: None, least: 0 }]).await.unwrap().is_some()),
                "expiry" => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    assert!(table.expire(now_ms()).await.unwrap().is_some());
                }
                "keep_as" => assert!(table.keep_as("a", Duration::from_secs(60)).await.unwrap()),
                _ => assert!(table.let_go("a").await.unwrap()),
            }
            let said = asked.said();
            let commit = [format!("put {}", version + 1), format!("get {version}")];
            // The two that ask who keeps the table look for a later version first.
            let looked = [format!("get {}", version + 1), format!("get {version}")];
            match kind {
                "keep_as" | "let_go" => assert_eq!(said, [&looked[..], &commit[..]].concat(), "{kind}"),
                _ => assert_eq!(said, commit, "{kind}"),
            }
            all.extend(said);
            version += 1;
            assert_eq!(table.version(), version, "{kind}");
            // The version stands as the handle that wrote it has it, and as one that reads it does.
            assert!(table.state.stands(&store).await.unwrap(), "{kind}");
            let read = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
            assert!(read.version() == version && read.state.stands(&store).await.unwrap(), "{kind}");
            let log = read.state.doc["metadata-log"].as_array().unwrap();
            let last = log.last().map(|line| (line["timestamp-ms"].as_i64().unwrap(), crate::catalog::version_of(line["metadata-file"].as_str().unwrap()).unwrap()));
            assert_eq!(last, Some((made_from, version - 1)), "{kind}: {log:?}");
            all.extend(asked.said());
        }
        assert!(!all.iter().any(|asked| asked == "list" || asked.starts_with("delete")), "{all:?}");
    }

    /// A table kept in a catalog asks its store what it asked before
    /// writers looked: the put of each version, under a name of its own,
    /// and the read of a version another has made. The version before is
    /// not read back and nothing is listed, in a commit of any kind, in a
    /// look for others' commits, or where another's commit came first.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_kept_in_a_catalog_asks_its_store_nothing_more() {
        let (store, asked) = Asked::over();
        let (catalog, name) = (crate::catalog::Catalog::memory(), crate::catalog::TableName { namespace: "tests".to_string(), table: "asked".to_string() });
        let store = store.in_catalog(catalog.clone(), name.clone());
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let (mut version, mut all) = (1, Vec::new());
        asked.said();
        for kind in ["rows", "rows", "merged files", "retention", "term packs", "expiry"] {
            match kind {
                "rows" => drop(table.append(&[file(version)], Some(&delta(version, "api"))).await.unwrap()),
                "merged files" => {
                    let replaced = first_two(&mut table).await;
                    table.replace(&replaced, &[merged()]).await.unwrap();
                }
                "retention" => assert!(table.set_retention(Retention::For(Duration::from_secs(3600))).await.unwrap()),
                "term packs" => assert!(table.set_term_packs(&[PackRef { path: "index/pack-1.ktp".to_string(), size: 1234, tail: 0, tally: None, least: 0 }]).await.unwrap().is_some()),
                _ => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    assert!(table.expire(now_ms()).await.unwrap().is_some());
                }
            }
            version += 1;
            let said = asked.said();
            assert_eq!((table.version(), &said[..]), (version, &[format!("put {version}")][..]), "{kind}");
            all.extend(said);
        }
        // Who keeps the table is the catalog's to say, and a look for
        // others' commits is one question of it.
        assert!(table.keep_as("a", Duration::from_secs(60)).await.unwrap() && table.let_go("a").await.unwrap() && !table.refresh().await.unwrap());
        // Another program, whose open reads the newest version twice,
        // commits first, twice. The first time this one finds its try lost
        // before it has put anything, and the second time it looks first:
        // each time it reads the other's version and commits after it.
        let mut other = Table::open(store.clone().in_catalog(catalog.clone(), name.clone()), TableOptions::default()).await.unwrap().unwrap();
        // Quiet for a minute or not: the look of a quiet handle is not for
        // a table in a catalog, which is asked nothing more either.
        aged(&table, QUIET);
        for conflicts in [1, 0] {
            other.append(&[file(version + 10)], None).await.unwrap();
            let outcome = table.append(&[file(version + 20)], None).await.unwrap();
            version += 2;
            assert_eq!((outcome.version, outcome.conflicts), (version, conflicts));
        }
        all.extend(asked.said());
        assert_eq!(all[6..], ["get 7", "get 7", "put 8", "get 8", "put 9", "get 9", "put 10", "get 10", "put 11"], "{all:?}");
        assert!(!all.iter().any(|asked| asked == "list" || asked.starts_with("delete")), "{all:?}");
    }

    /// A handle silent for so long that upkeep has retired the version it
    /// holds and the next finds the next name free, though the table has
    /// gone on. What it puts there is taken away again and its change made
    /// on the newest version: rows, merged files, a property, an expiry
    /// alike. The two that ask who keeps the table find the newest version
    /// before they put anything. Nothing of the table is lost.
    #[tokio::test(flavor = "current_thread")]
    async fn a_commit_at_a_name_upkeep_has_freed_is_made_again_on_the_newest_version() {
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=2 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        // Seven handles that have version 3 and then say nothing, and one
        // that has version 4.
        let mut silent = Vec::new();
        for _ in 0..7 {
            silent.push(Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap());
        }
        let [looker, rows, merge, retention, expiry, keeper, leaver] = &mut silent[..] else { unreachable!() };
        table.append(&[file(3)], Some(&delta(3, "api"))).await.unwrap();
        let mut under = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        for n in 4..=6 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        asked.retire(1..=5).await;
        assert_eq!(versions(&store).await.unwrap(), [6, 7]);
        let before = looks_counted();
        asked.said();

        // A look for what others have committed: nothing follows 3, and 3
        // does not stand. The newest is found by the listing.
        assert!(looker.refresh().await.unwrap());
        assert_eq!((looker.version(), asked.said()), (7, ["get 4", "get 3", "list", "get 7", "get 8"].map(String::from).to_vec()));
        assert!(!looker.refresh().await.unwrap());
        asked.said();

        // Rows: put at 4, which is free; 3 is not there; the versions are
        // listed and 7 is above; the next name is read, and is free; 4 is
        // taken away; nothing follows 3 and 3 does not stand, so the newest
        // is found by the listing; the rows go on that, and the look at 7
        // holds.
        let outcome = rows.append(&[file(7)], Some(&delta(7, "web"))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts), (8, 1));
        assert_eq!(asked.said(), ["put 4", "get 3", "list", "get 5", "delete 4", "get 4", "get 3", "list", "get 7", "get 8", "put 8", "get 7"]);
        assert!(!asked.has(4).await);
        // Counted, and said by the server and the compactor among their figures.
        let counted = looks_counted();
        assert!(counted[0] > before[0] && counted[1] > before[1] + 1 && counted[2] > before[2] && counted[3] >= before[3] + 3, "{before:?} {counted:?}");
        let figures = crate::metrics::Metrics::default().snapshot();
        let said = [figures.looks_lost_after_put, figures.looks_lost_after_walk, figures.versions_taken_back, figures.versions_listed];
        assert!((0..4).all(|n| said[n] >= counted[n]), "{said:?} {counted:?}");
        let text = crate::metrics::prometheus(&figures);
        assert!(["looks_lost_after_put", "looks_lost_after_walk", "versions_taken_back", "versions_listed"].iter().all(|name| text.contains(&format!("siglake_{name} "))), "{text}");

        // Merged files in the place of the first two commits'.
        let replaced = first_two(merge).await;
        let outcome = merge.replace(&replaced, &[merged()]).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, asked.has(4).await), (9, 1, false));
        // A property.
        assert!(retention.set_retention(Retention::For(Duration::from_secs(3600))).await.unwrap());
        assert_eq!((retention.version(), asked.has(4).await), (10, false));
        // The snapshots that others have taken the place of leave the metadata.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let outcome = expiry.expire(now_ms()).await.unwrap().unwrap();
        assert_eq!((outcome.version, outcome.conflicts, asked.has(4).await), (11, 1, false));
        // Who keeps the table: asked of the newest version, and nothing is put at a freed name.
        asked.said();
        assert!(keeper.keep_as("a", Duration::from_secs(60)).await.unwrap());
        assert_eq!(asked.said(), ["get 4", "get 3", "list", "get 11", "get 12", "put 12", "get 11"]);
        assert!(leaver.let_go("a").await.unwrap());
        assert_eq!(asked.said(), ["get 4", "get 3", "list", "get 12", "get 13", "put 13", "get 12"]);

        // The one that had version 4 puts at 5, right under the table's
        // line: the next name is there. It is read, and was made from the
        // version that had the name 5 before, not from this one, which is
        // taken away as the others were.
        let outcome = under.append(&[file(8)], Some(&delta(8, "web"))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts), (14, 1));
        assert_eq!(asked.said(), ["put 5", "get 4", "list", "get 6", "delete 5", "get 5", "get 4", "list", "get 13", "get 14", "put 14", "get 13"]);

        // The table holds every commit, in one line of versions.
        let listed = versions(&store).await.unwrap();
        assert_eq!((listed.as_slice(), versions_apart(&listed)), (&[6, 7, 8, 9, 10, 11, 12, 13, 14][..], 0));
        let read = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!((read.version(), read.total_rows()), (14, 30 + (3..=8).map(|n| 10 * n).sum::<u64>()));
        assert_eq!((read.retention(), read.keeper()), (Retention::For(Duration::from_secs(3600)), None));
        assert!(read.manifests().len() == 7 && read.state.doc["snapshots"].as_array().unwrap().len() == 2);
    }

    /// That the version before is there is not enough: it may be what
    /// another handle as far behind has put at its freed name, in flight
    /// or left by a writer that stopped. A put is not held by it, and a
    /// handle does not walk onto it.
    #[tokio::test(flavor = "current_thread")]
    async fn what_another_handle_as_far_behind_has_put_is_not_taken_for_the_tables() {
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=2 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        // Four handles that have version 3 and then say nothing.
        let mut silent = Vec::new();
        for _ in 0..4 {
            silent.push(Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap());
        }
        let [first, second, third, fourth] = &mut silent[..] else { unreachable!() };
        let (two, three) = (asked.bytes(2).await, asked.bytes(3).await);
        for n in 3..=6 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        asked.retire(1..=5).await;

        // Two that wake together. One that had version 2 has put its 3 and
        // not yet looked; this one has the table's 3 and puts 4. A 3 is
        // there, and is not the one it holds: its 4 goes, and its rows are
        // on the newest version.
        asked.arrive(3, anothers(&two, 1)).await;
        asked.said();
        let outcome = first.append(&[file(7)], Some(&delta(7, "web"))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts), (8, 1));
        assert_eq!(asked.said()[..5], ["put 4", "get 3", "list", "get 5", "delete 4"]);
        // The other then finds 2 gone and takes its 3 away.
        asked.retire(3..=3).await;

        // One that had version 3 as well has put its 4 and not yet looked,
        // and the hint, which would lead past it, is gone. This one finds
        // the name taken and reads on from it, to nothing later: but 3,
        // which it came from, does not stand, and it finds the newest
        // version by the listing.
        asked.arrive(4, anothers(&three, 1)).await;
        asked.inner.delete(&hint_key(&store)).await.unwrap();
        let before = looks_counted();
        let outcome = second.append(&[file(8)], Some(&delta(8, "web"))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts), (9, 1));
        assert_eq!(asked.said(), ["put 4", "get 4", "get 4", "get 5", "get 3", "list", "get 8", "get 9", "put 9", "get 8"]);
        assert!(looks_counted()[1] > before[1]);

        // That 4 is never taken away, its writer having stopped: every
        // handle that had version 3 meets it, at a commit and at a look
        // for what others have committed, and none takes it for the table's.
        asked.inner.delete(&hint_key(&store)).await.unwrap();
        let outcome = third.append(&[file(9)], Some(&delta(9, "web"))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts), (10, 1));
        asked.inner.delete(&hint_key(&store)).await.unwrap();
        assert!(fourth.refresh().await.unwrap());
        assert_eq!(fourth.version(), 10);
        assert!(!fourth.refresh().await.unwrap());

        let listed = versions(&store).await.unwrap();
        assert_eq!((listed.as_slice(), versions_apart(&listed)), (&[4, 6, 7, 8, 9, 10][..], 1));
        let read = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!((read.version(), read.total_rows()), (10, (1..=9).map(|n| 10 * n).sum::<u64>()));
    }

    /// A put whose version before left the store after it: retired at once
    /// where versions are kept for no time, or while the writer was held up
    /// between its put and its look. The look does not hold. Where the
    /// version put is the newest, it has landed. Where another has built on
    /// it, which that one's metadata log says, or it has been retired in
    /// its turn, as only a version of the line is, it is believed made:
    /// nothing is taken away, the handle goes on to the newest version, and
    /// a commit that bears no log's record, or a merge, is taken for made
    /// there. Its rows are in the table once. What the handle then writes
    /// for readers, the hint and the file lists, is of the newest version:
    /// no reader is led to a version that is gone.
    #[tokio::test(flavor = "current_thread")]
    async fn a_version_whose_forerunner_was_retired_at_once_has_landed() {
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.append(&[file(1)], Some(&delta(1, "api"))).await.unwrap();
        asked.retire(1..=1).await;
        asked.said();

        // The newest: found so by the listing, and left.
        *asked.then.lock().unwrap() = Some(Box::new(|_| vec![(2, None)]));
        let outcome = tokio::time::timeout(Duration::from_secs(5), table.append(&[file(2)], Some(&delta(2, "api")))).await.expect("a commit that ends").unwrap();
        assert_eq!((outcome.version, outcome.conflicts), (3, 0));
        assert_eq!(asked.said(), ["put 3", "get 2", "list"]);
        assert_eq!(versions(&store).await.unwrap(), [3]);

        // What a reader is given: the version it comes to by the hint and
        // by the file list under the fixed name, and what those two name.
        let shape = TableOptions::default().shape;
        let readers = || async {
            let by_hint = read_snapshot(&store, shape).await.unwrap().unwrap().version;
            let by_list = read_snapshot_first(&store, shape).await.unwrap().unwrap().0.version;
            let current = get(&store, &current_list_key(&store)).await.unwrap().and_then(|bytes| list_version(&bytes));
            let named = (read_hint(&store).await.unwrap(), current);
            asked.said();
            (by_hint, by_list, named)
        };
        assert_eq!(readers().await, (3, 3, (Some(3), Some(3))));

        // Another's version above it, built on it: the next name is read,
        // and says so. Nothing is taken away. The handle finds the newest
        // version, and writes the hint and the lists as of that one.
        *asked.then.lock().unwrap() = Some(Box::new(|put| vec![(3, None), (5, Some(built_on(put, 1)))]));
        let outcome = table.append(&[file(3)], Some(&delta(3, "api"))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, table.version()), (5, 0, 5));
        assert_eq!(asked.said(), ["put 4", "get 3", "list", "get 5", "get 4", "get 5", "get 6", "get 3", "list", "get 5", "get 6"]);
        assert_eq!((versions(&store).await.unwrap(), readers().await), (vec![4, 5], (5, 5, (Some(5), Some(5)))));

        // Held up between its put and its look for longer than versions are
        // kept: others have built on its version twice, and upkeep has
        // retired the one before it, its own and the next. It is gone, and
        // a name above it is there: believed made, and the handle goes on
        // to the newest. Nothing is written for the version that is gone,
        // by which a reader would be given it, the name after it being
        // free.
        asked.retire(4..=4).await;
        *asked.then.lock().unwrap() = Some(Box::new(|put| vec![(5, None), (6, None), (8, Some(built_on(&made_from(put, 1), 1)))]));
        let outcome = table.append(&[file(4)], Some(&delta(4, "api"))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, table.version()), (8, 0, 8));
        assert_eq!(asked.said(), ["put 6", "get 5", "list", "get 6", "get 5", "list", "get 8", "get 9"]);
        assert_eq!((versions(&store).await.unwrap(), readers().await), (vec![8], (8, 8, (Some(8), Some(8)))));
        assert!(get(&store, &file_list_key(&store, 6)).await.unwrap().is_none());

        // Upkeep at work while the writer looks: the next name is there
        // when the versions are listed and gone when it is read. They are
        // listed again, and there this one is gone as well, upkeep retiring
        // oldest first.
        // (The version at 11 says a time for its 10 that no later put at
        // that name has.)
        *asked.then.lock().unwrap() = Some(Box::new(|put| vec![(8, None), (10, Some(made_from(put, 1))), (11, Some(built_on(&made_from(put, -7), 1)))]));
        *asked.listed.lock().unwrap() = vec![9, 10];
        let outcome = table.append(&[file(5)], Some(&delta(5, "api"))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, table.version()), (11, 0, 11));
        assert_eq!(asked.said(), ["put 9", "get 8", "list", "get 10", "list", "get 9", "get 8", "list", "get 11", "get 12"]);
        assert_eq!((versions(&store).await.unwrap(), readers().await), (vec![11], (11, 11, (Some(11), Some(11)))));

        // Merged files in the place of the first two commits', built on
        // while the merge looked. A merge has no witness but its snapshot,
        // which has left: it is taken for made, and not tried again where
        // the files it replaced are in the table no more.
        let replaced = first_two(&mut table).await;
        asked.said();
        *asked.then.lock().unwrap() = Some(Box::new(|put| vec![(11, None), (13, Some(built_on(put, 1)))]));
        let outcome = table.replace(&replaced, &[merged()]).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, table.version()), (13, 0, 13));
        assert_eq!(asked.said()[..4], ["put 12", "get 11", "list", "get 13"]);

        // The rows of each are in the table once, and it is written to as
        // before, from the newest version.
        let outcome = table.append(&[file(6)], Some(&delta(6, "api"))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts), (14, 0));
        let read = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!((read.version(), read.total_rows(), read.manifests().len()), (14, 210, 5));
        assert_eq!(read.aggregates().unwrap().rows, 210);
    }

    /// A commit that bears a log's record is told by it. Every version made
    /// after the commit's bears the record, whoever made it, and though the
    /// commit's snapshot has left the metadata. So where its put did not
    /// land, or is believed made and is not the newest, the newest version
    /// says whether the commit is in the table, and says no as well: by
    /// that very record, and not by any record of the log. In: nothing is
    /// committed a second time, and nothing taken away. Believed made and
    /// not in: the commit is not made again of the same files, nothing is
    /// taken away, and the error says where the rows are. Whoever reads the
    /// log again, as a server does when it starts, commits them once. Taken
    /// away at a freed name, which is not believed made, and not in: the
    /// commit is made again on the newest version, and nothing stops.
    #[tokio::test(flavor = "current_thread")]
    async fn a_commit_that_bears_a_logs_record_is_told_by_it_in_the_newest_version() {
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=2 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        // Four handles that have version 3 and then say nothing.
        let mut silent = Vec::new();
        for _ in 0..4 {
            silent.push(Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap());
        }
        let [again, older, gone, same] = &mut silent[..] else { unreachable!() };
        for n in 3..=5 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        let record = |n: u64| format!("{}|0/{n}:1", now_ms());
        let (first, second, third, fourth, fifth, sixth) = (record(1), record(2), record(3), record(4), record(5), record(6));
        // A commit under the log `a`, and another's built on it.
        table.append_logged(&[file(6)], Some(&delta(6, "web")), Some(("a", first.as_str()))).await.unwrap();
        table.append(&[file(7)], Some(&delta(7, "api"))).await.unwrap();
        asked.retire(1..=6).await;
        assert_eq!(versions(&store).await.unwrap(), [7, 8]);
        asked.said();

        // That very commit, tried again by a handle far behind: as where
        // its first put landed with its answer lost, was built on, and both
        // were retired before the writer could put again. (Another handle
        // stands in for the first put here.) It lands a second time, at a
        // freed name, and is taken away. Its snapshot is in no version: but
        // the newest bears its record. It is in the table, and is not made
        // again.
        let outcome = again.append_logged(&[file(6)], Some(&delta(6, "web")), Some(("a", first.as_str()))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, again.version()), (8, 0, 8));
        assert_eq!(asked.said(), ["put 4", "get 3", "list", "get 5", "delete 4", "get 4", "get 3", "list", "get 8", "get 9"]);

        // Built on while its writer looked, as happens in ordinary work
        // where versions are kept for no time: the version before leaves,
        // and another's stands above, with a snapshot of its own in the
        // place of this commit's. The newest version bears the record: the
        // commit is in the table. Nothing is taken away and nothing made a
        // second time, and what a reader is given is the newest version:
        // by the hint, by the file list under the fixed name, and in what
        // those two name.
        let shape = TableOptions::default().shape;
        let readers = || async {
            let by_hint = read_snapshot(&store, shape).await.unwrap().unwrap().version;
            let by_list = read_snapshot_first(&store, shape).await.unwrap().unwrap().0.version;
            let current = get(&store, &current_list_key(&store)).await.unwrap().and_then(|bytes| list_version(&bytes));
            let named = (read_hint(&store).await.unwrap(), current);
            asked.said();
            (by_hint, by_list, named)
        };
        *asked.then.lock().unwrap() = Some(Box::new(|put| vec![(8, None), (10, Some(built_on(put, 1)))]));
        let outcome = table.append_logged(&[file(8)], Some(&delta(8, "web")), Some(("a", second.as_str()))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, table.version()), (10, 0, 10));
        assert_eq!(asked.said(), ["put 9", "get 8", "list", "get 10", "get 9", "get 10", "get 11", "get 8", "list", "get 10", "get 11"]);
        assert_eq!((asked.has(9).await, readers().await, table.logged("a")), (true, (10, 10, (Some(10), Some(10))), Some(second.clone())));

        // Retired in its turn while its writer was held up: gone, with a
        // name above it. The newest version bears the record: in.
        *asked.then.lock().unwrap() = Some(Box::new(|put| vec![(10, None), (11, None), (13, Some(built_on(&made_from(put, 1), 1)))]));
        let outcome = table.append_logged(&[file(9)], Some(&delta(9, "web")), Some(("a", third.as_str()))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, table.version()), (13, 0, 13));
        assert_eq!(asked.said(), ["put 11", "get 10", "list", "get 11", "get 10", "list", "get 13", "get 14"]);
        assert_eq!((readers().await, table.logged("a")), ((13, 13, (Some(13), Some(13))), Some(third.clone())));
        assert!(get(&store, &file_list_key(&store, 11)).await.unwrap().is_none());

        // An older commit of the same log is not this one. A handle far
        // behind commits under `a`, and its put at a freed name is taken
        // away by another's delete before it looks: upkeep's own, asked
        // again after an answer that was lost, or a second upkeep. It is
        // gone, with names above it, as a version retired in its turn is.
        // The newest version bears a record of the log `a`, and not this
        // commit's: it is not in the table. It is not made again, of files
        // that lay under a version at a freed name, and nothing is taken
        // away.
        let not_again = ["put 4", "get 3", "list", "get 4", "get 3", "list", "get 13", "get 14"];
        *asked.then.lock().unwrap() = Some(Box::new(|_| vec![(4, None)]));
        let err = older.append_logged(&[file(10)], Some(&delta(10, "web")), Some(("a", fourth.as_str()))).await.err().expect("a commit that is not made again");
        let said = format!("{err:#}");
        assert!(said.contains("does not name the commit's segments under siglake.wal.a:") && said.contains("its rows are in the log"), "{said}");
        assert_eq!(asked.said(), not_again);

        // The same under a log the newest version says nothing of.
        *asked.then.lock().unwrap() = Some(Box::new(|_| vec![(4, None)]));
        let err = gone.append_logged(&[file(11)], Some(&delta(11, "web")), Some(("b", fifth.as_str()))).await.err().expect("a commit that is not made again");
        assert!(format!("{err:#}").contains("under siglake.wal.b:"), "{err:#}");
        assert_eq!(asked.said(), not_again);

        // A put at a freed name under a version that says it was made from
        // one of this put's very millisecond: the version that had the name
        // before. It is believed made. The newest version does not bear its
        // record: it is not made again, and is left where it lies.
        *asked.then.lock().unwrap() = Some(Box::new(|put| vec![(5, Some(made_from(put, 1)))]));
        let err = same.append_logged(&[file(12)], Some(&delta(12, "web")), Some(("c", sixth.as_str()))).await.err().expect("a commit that is not made again");
        assert!(format!("{err:#}").contains("under siglake.wal.c:"), "{err:#}");
        let said = asked.said();
        assert_eq!(said[..5], ["put 4", "get 3", "list", "get 5", "get 4"]);
        assert!(said.iter().filter(|asked| asked.starts_with("put") || asked.starts_with("delete")).count() == 1, "{said:?}");
        assert_eq!(versions(&store).await.unwrap(), [4, 5, 7, 9, 13]);

        // The table is as it was, but for the version left under its line.
        // A handle opened anew, as a server that starts again and reads its
        // log, comes to the line's newest version and commits the rows of
        // the three, once.
        let mut started = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!(started.version(), 13);
        asked.said();
        for (n, log, record) in [(10, "a", &fourth), (11, "b", &fifth), (12, "c", &sixth)] {
            let outcome = started.append_logged(&[file(n)], Some(&delta(n, "web")), Some((log, record.as_str()))).await.unwrap();
            assert_eq!((outcome.version, outcome.conflicts), (n + 4, 0));
        }
        assert_eq!(asked.said(), ["put 14", "get 13", "put 15", "get 14", "put 16", "get 15"]);
        let read = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!((read.version(), read.total_rows(), read.manifests().len()), (16, (1..=12).map(|n| 10 * n).sum::<u64>(), 12));
        assert_eq!((read.logged("a"), read.logged("b"), read.logged("c")), (Some(fourth), Some(fifth), Some(sixth)));
        assert!(asked.has(4).await && asked.has(5).await);

        // A put that is taken away is another thing than one believed made.
        // A handle that has version 16 says nothing while the table goes on
        // and upkeep retires what it has. Its commit under a log the table
        // has no record of is put at 17, a freed name with the next name
        // free, and taken away again. The newest version does not bear its
        // record: the commit is made again there, and is not stopped.
        let mut behind = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        for n in 13..=15 {
            started.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        asked.retire(14..=18).await;
        assert_eq!((behind.version(), versions(&store).await.unwrap()), (16, vec![4, 5, 7, 9, 13, 19]));
        asked.said();
        let seventh = record(7);
        let outcome = behind.append_logged(&[file(16)], Some(&delta(16, "web")), Some(("d", seventh.as_str()))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, behind.version()), (20, 1, 20));
        assert_eq!(asked.said(), ["put 17", "get 16", "list", "get 18", "delete 17", "get 17", "get 16", "list", "get 19", "get 20", "put 20", "get 19"]);
        let read = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!((read.version(), read.total_rows(), read.manifests().len()), (20, (1..=16).map(|n| 10 * n).sum::<u64>(), 16));
        assert_eq!((read.logged("d"), versions(&store).await.unwrap()), (Some(seventh), vec![4, 5, 7, 9, 13, 19, 20]));
    }

    /// As if the handle had last known its version for the table's newest
    /// `by` longer ago than it did, by both its clocks.
    fn aged(table: &Table, by: Duration) {
        aged_by(table, by.as_millis() as i64, by.as_millis() as i64);
    }

    /// The same by so many milliseconds of the clock that runs with the
    /// program and so many of the clock of the day, which may have gone
    /// back.
    fn aged_by(table: &Table, running: i64, day: i64) {
        table.known.0.fetch_sub(running, Relaxed);
        table.known.1.fetch_sub(day, Relaxed);
    }

    /// A handle that has been quiet for a minute looks for the table's
    /// newest version before it commits, whatever it commits, and is sure
    /// of it. One that was left silent for longer than versions are kept so
    /// comes to the table's line, and puts nothing at a freed name. A
    /// handle that knew its version for the newest less than a minute ago,
    /// by its opening, by a commit that landed or by such a look, makes no
    /// look and pays nothing; after the minute it pays three requests: the
    /// next name and the hint, read together, and its own version, whole.
    /// (The store of these tests does not write down what is asked of the
    /// hint: the two reads counted below are the other two.)
    #[tokio::test(flavor = "current_thread")]
    async fn a_handle_that_was_quiet_looks_for_the_newest_before_it_commits() {
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=2 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        // Six handles that have version 3 and then say nothing, while the
        // table goes on and upkeep retires what they have.
        let mut silent = Vec::new();
        for _ in 0..6 {
            silent.push(Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap());
        }
        let [rows, expiry, property, listed, blind, soon] = &mut silent[..] else { unreachable!() };
        for n in 3..=7 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        asked.retire(1..=6).await;
        assert_eq!(versions(&store).await.unwrap(), [7, 8]);
        asked.said();

        // Quiet for a minute, and rows to commit. The name after its
        // version is free and its version is gone: the versions are
        // listed, and the commit is made on the newest. Nothing is put at
        // 4, and nothing taken away.
        let looked = |newest: u64| ["get 4".to_string(), "get 3".to_string(), "list".to_string(), format!("get {newest}"), format!("get {}", newest + 1), format!("put {}", newest + 1), format!("get {newest}")];
        aged(rows, QUIET);
        let record = format!("{}|0/1:1", now_ms());
        let outcome = rows.append_logged(&[file(8)], Some(&delta(8, "web")), Some(("a", record.as_str()))).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, asked.said()), (9, 0, looked(8).to_vec()));

        // Old snapshots to take out: the same look.
        aged(expiry, QUIET);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let outcome = expiry.expire(now_ms()).await.unwrap().expect("old snapshots to take out");
        assert_eq!((outcome.version, asked.said()), (10, looked(9).to_vec()));

        // A property: the same.
        aged(property, QUIET);
        assert!(property.set_retention(Retention::For(Duration::from_secs(3600))).await.unwrap());
        assert_eq!((property.version(), asked.said()), (11, looked(10).to_vec()));

        // A look for others' commits by a quiet handle is as sure, and
        // counts: the commit after it makes none.
        aged(listed, QUIET);
        assert!(listed.refresh().await.unwrap());
        assert_eq!(asked.said(), ["get 4", "get 3", "list", "get 11", "get 12"]);
        listed.append(&[file(9)], Some(&delta(9, "api"))).await.unwrap();
        assert_eq!(asked.said(), ["put 12", "get 11"]);

        // A handle told never to look makes none, quiet or not, and a
        // handle that opened a moment ago makes none. Each puts at the
        // freed name, and the look after its put is what takes that away.
        blind.never_look();
        aged(blind, QUIET);
        for (n, handle) in [(10, blind), (11, soon)] {
            let outcome = handle.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
            assert_eq!((outcome.version, outcome.conflicts), (n + 3, 1));
            assert_eq!(asked.said()[..5], ["put 4", "get 3", "list", "get 5", "delete 4"]);
        }

        // What it costs a handle that is not behind. Within the minute a
        // commit of any kind is its put and the look after it, no more,
        // and each that lands counts as a look does.
        assert!(table.refresh().await.unwrap() && table.version() == 14);
        asked.said();
        for kind in ["rows", "merged files", "a property", "an expiry", "rows"] {
            aged(&table, QUIET * 2 / 3);
            let version = table.version() + 1;
            match kind {
                "rows" => drop(table.append(&[file(version)], Some(&delta(version, "api"))).await.unwrap()),
                "merged files" => {
                    let replaced = first_two(&mut table).await;
                    table.replace(&replaced, &[merged()]).await.unwrap();
                }
                "a property" => assert!(table.set_retention(Retention::Forever).await.unwrap()),
                _ => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    assert!(table.expire(now_ms()).await.unwrap().is_some());
                }
            }
            assert_eq!(asked.said(), [format!("put {version}"), format!("get {}", version - 1)], "{kind}");
        }
        // After the minute: the next name, with the hint, which this store
        // does not write down, and its own version are read first. The
        // minute is told by two clocks, and either is enough. The one that
        // runs with the program stands still while its machine sleeps, and
        // the clock of the day, by which names are freed, does not; and
        // where that one has gone back, by an hour here, nothing is known
        // of how long it has been.
        let minute = QUIET.as_millis() as i64;
        for (version, (running, day)) in [(20, (minute, minute)), (21, (minute, 0)), (22, (0, minute)), (23, (0, -3_600_000))] {
            aged_by(&table, running, day);
            table.append(&[file(version)], Some(&delta(version, "api"))).await.unwrap();
            assert_eq!(asked.said(), [format!("get {version}"), format!("get {}", version - 1), format!("put {version}"), format!("get {}", version - 1)], "{running} {day}");
        }
        // A look for others' commits that found none was as sure.
        aged(&table, QUIET);
        assert!(!table.refresh().await.unwrap());
        assert_eq!(asked.said(), ["get 24", "get 23"]);
        table.append(&[file(24)], Some(&delta(24, "api"))).await.unwrap();
        assert_eq!(asked.said(), ["put 24", "get 23"]);
        // Nothing to commit, nothing to look for: a server at rest asks for
        // an expiry at every turn.
        aged(&table, QUIET);
        assert!(table.expire(0).await.unwrap().is_none() && !table.set_retention(Retention::Forever).await.unwrap());
        assert!(asked.said().is_empty());

        let read = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!((read.version(), read.total_rows()), (24, (1..=11).chain([15, 19, 20, 21, 22, 23, 24]).map(|n| 10 * n).sum::<u64>()));
    }

    /// A log's record is kept for thirty days by the clock of whoever
    /// commits, and not by the table's time, which is the last commit's and
    /// one millisecond more where a clock says less. In a table whose time
    /// once ran ahead, a commit under one log leaves another's fresh record
    /// where it is: a server that starts again finds by it what it has
    /// committed.
    #[tokio::test(flavor = "current_thread")]
    async fn a_logs_record_is_kept_by_the_writers_clock_and_not_by_the_tables_time() {
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.append(&[file(1)], Some(&delta(1, "api"))).await.unwrap();
        // Another writer, whose clock is 31 days ahead, makes a version.
        let ahead = LOG_RECORD_KEEP_MS + 24 * 3600 * 1000;
        asked.arrive(3, made_from(&asked.bytes(2).await, ahead)).await;
        assert!(table.refresh().await.unwrap());
        let record = |n: u64, ago: i64| format!("{}|0/{n}:1", now_ms() - ago);
        let (first, second, old, fourth) = (record(1, 0), record(2, 0), record(3, LOG_RECORD_KEEP_MS + 60_000), record(4, 0));
        table.append_logged(&[file(2)], Some(&delta(2, "web")), Some(("a", first.as_str()))).await.unwrap();
        table.append_logged(&[file(3)], Some(&delta(3, "web")), Some(("b", second.as_str()))).await.unwrap();
        assert!(table.state.i64_field("last-updated-ms") > now_ms() + LOG_RECORD_KEEP_MS);
        assert_eq!((table.logged("a"), table.logged("b")), (Some(first.clone()), Some(second)));
        // A log that has said nothing for thirty days, by the clock, is
        // taken out by the next commit that bears a record.
        table.append_logged(&[file(4)], Some(&delta(4, "web")), Some(("c", old.as_str()))).await.unwrap();
        assert_eq!(table.logged("c"), Some(old));
        table.append_logged(&[file(5)], Some(&delta(5, "web")), Some(("b", fourth.as_str()))).await.unwrap();
        assert_eq!((table.logged("a"), table.logged("b"), table.logged("c")), (Some(first), Some(fourth), None));
    }

    /// An expiry and a property whose version was built on while its writer
    /// looked. Nothing is taken away, and the handle goes on to the newest
    /// version, where the change is. Each then answers that it made no
    /// commit: the change is in the table, and the answer is that of a
    /// writer that found it there.
    #[tokio::test(flavor = "current_thread")]
    async fn an_expiry_and_a_property_built_on_while_they_looked_are_found_in_the_newest_version() {
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=3 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        asked.said();
        tokio::time::sleep(Duration::from_millis(20)).await;
        *asked.then.lock().unwrap() = Some(Box::new(|put| vec![(4, None), (6, Some(made_from(put, 1)))]));
        assert!(table.expire(now_ms()).await.unwrap().is_none());
        assert_eq!(asked.said(), ["put 5", "get 4", "list", "get 6", "get 5", "get 6", "get 7", "get 4", "list", "get 6", "get 7"]);
        assert_eq!((table.version(), table.state.doc["snapshots"].as_array().unwrap().len(), asked.has(5).await), (6, 1, true));

        *asked.then.lock().unwrap() = Some(Box::new(|put| vec![(6, None), (8, Some(made_from(put, 1)))]));
        let keep = Duration::from_secs(3600);
        assert!(!table.set_retention(Retention::For(keep)).await.unwrap());
        assert_eq!(asked.said(), ["put 7", "get 6", "list", "get 8", "get 7", "get 8", "get 9", "get 6", "list", "get 8", "get 9"]);
        assert!(table.version() == 8 && matches!(table.retention(), Retention::For(kept) if kept == keep) && asked.has(7).await);
        let read = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!((read.total_rows(), read.manifests().len()), (60, 3));
    }

    /// The look after a put goes by what it reads of the names around its
    /// own. A listing is pages read at different times, and a name it
    /// leaves out may be there: the next name is read before anything is
    /// taken away. A next version that does not say what it was made from
    /// tells nothing, and nothing is taken away on it. And a version that
    /// is gone was retired only where a name above it is there, upkeep
    /// never retiring the newest: with none above in three listings,
    /// another hand took it. Where it took the version before as well,
    /// which held the rows of an earlier commit, the commit waits until
    /// that one is back, and is not made on what is left.
    #[tokio::test(flavor = "current_thread")]
    async fn a_look_after_a_put_reads_the_next_name_and_asks_for_one_above() {
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=2 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        let silent = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        let body = anothers(&asked.bytes(3).await, 5);
        for n in 3..=5 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        asked.retire(1..=5).await;
        assert_eq!(versions(&store).await.unwrap(), [6]);
        asked.said();

        // Put at 4, under the table's line at 6. Another builds on it at 5
        // while the versions are listed, at a name the listing has passed.
        // The next name is read all the same, and holds a version made
        // from this one.
        *asked.arrives.lock().unwrap() = vec![(5, made_from(&body, 1))];
        let put = put_version(&store, Some(&silent.state), 4, body.clone(), &mut Unanswered::default(), None).await.unwrap();
        assert!(!put.landed && put.behind);
        assert_eq!((asked.said(), asked.has(4).await), (["put 4", "get 3", "list", "get 5"].map(String::from).to_vec(), true));

        // The same put looked at again, and the next version says nothing
        // of what it was made from: nothing is taken away.
        let mut unsaid: Value = serde_json::from_slice(&body).unwrap();
        unsaid.as_object_mut().unwrap().remove("metadata-log");
        asked.arrive(5, unsaid.to_string().into_bytes()).await;
        let put = put_version(&store, Some(&silent.state), 4, body.clone(), &mut Unanswered::default(), None).await.unwrap();
        assert!(!put.landed && put.behind);
        assert_eq!((asked.said(), asked.has(4).await), (["put 4", "get 4", "get 3", "list", "get 5"].map(String::from).to_vec(), true));

        // Gone, and no name above it: the version put and the one before
        // it were taken out of the store by another hand. The versions are
        // listed three times, and the hint names the one before, which held
        // the second file. The refusal then reads the newest that is left, to
        // say what kind of table it is.
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=2 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        asked.said();
        *asked.then.lock().unwrap() = Some(Box::new(|_| vec![(4, None), (3, None)]));
        let third = asked.bytes(3).await;
        let (files, delta) = ([file(3)], delta(3, "api"));
        let mut commit = Box::pin(table.append(&files, Some(&delta)));
        assert!(tokio::time::timeout(Duration::from_millis(1200), &mut commit).await.is_err());
        let said = asked.said();
        assert_eq!(said[..13], ["put 4", "get 3", "list", "list", "list", "delete 4", "get 4", "get 3", "list", "list", "get 2", "get 4", "get 3"]);
        assert!(!said[1..].iter().any(|said| said.starts_with("put")), "{said:?}");
        asked.arrive(3, third).await;
        let outcome = commit.await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts), (4, 1));
        let read = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!((read.version(), read.total_rows()), (4, 60));
    }

    /// A put whose answer is lost is found at its name when the try is made
    /// again, and looked at as any put is: at a name no version has had it
    /// has landed, and at one upkeep has freed it is taken away.
    #[tokio::test(flavor = "current_thread")]
    async fn a_put_whose_answer_was_lost_is_looked_at_all_the_same() {
        let (store, asked) = Asked::over();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.append(&[file(1)], Some(&delta(1, "api"))).await.unwrap();
        let silent = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        let lost = |held: TableState, version: u64, body: Vec<u8>| {
            let (store, asked) = (store.clone(), asked.clone());
            async move {
                asked.lose.store(true, Relaxed);
                assert!(put_version(&store, Some(&held), version, body.clone(), &mut Unanswered::default(), None).await.is_err());
                put_version(&store, Some(&held), version, body, &mut Unanswered::default(), None).await.unwrap().landed
            }
        };
        asked.said();
        let body = anothers(&asked.bytes(2).await, 5);
        assert!(lost(table.state.clone(), 3, body.clone()).await);
        assert_eq!(asked.said(), ["put 3", "put 3", "get 3", "get 2"]);
        // Another's at the name is another's.
        assert!(!put_version(&store, Some(&table.state), 3, anothers(&body, 1), &mut Unanswered::default(), None).await.unwrap().landed);
        assert_eq!(asked.said(), ["put 3", "get 3"]);

        table.refresh().await.unwrap();
        for n in 2..=4 {
            table.append(&[file(n)], Some(&delta(n, "api"))).await.unwrap();
        }
        asked.retire(1..=4).await;
        asked.said();
        assert!(!lost(silent.state.clone(), 3, body).await);
        assert_eq!(asked.said(), ["put 3", "put 3", "get 3", "get 2", "list", "get 4", "delete 3"]);
        assert_eq!(versions(&store).await.unwrap(), [5, 6]);
    }

    /// What a commit changes.
    #[derive(Debug, Clone, Copy)]
    enum Change {
        /// A file of new rows, and no record of a log.
        Rows,
        /// The same, with the record of the log's segments it came from.
        LoggedRows,
        /// One merged file in the place of the first two commits'.
        Merge,
        /// The first two commits' files leave the table.
        Drop,
        /// The first two commits' files are listed in one manifest.
        Gather,
        /// Rows with no record of a log. The other handle's first version
        /// puts one merged file in the place of theirs and the one before.
        RowsMerged,
        /// The same, and then upkeep takes their version out of the store,
        /// and their file with it.
        RowsMergedAndRetired,
        /// The same of rows with the record of a log.
        LoggedRowsMergedAndRetired,
        /// Rows with no record of a log. Upkeep takes their version out of
        /// the store, and the other handle's last version merges their file,
        /// which the versions before it name.
        RowsRetiredAndMerged,
        /// Rows with no record of a log, and upkeep takes their version out
        /// of the store. Their file stays in the table.
        RowsRetired,
        /// Rows with the record of a log, which the other handle's first
        /// version merges as it does those of `RowsMerged`.
        LoggedRowsMerged,
        /// Rows with the record of a log, which is thirty days old by the
        /// clock of the other handle: its first commit of rows takes it out.
        RecordTakenOut,
        /// The same, after its first version has merged them.
        RecordTakenOutMerged,
        /// A merge and a gathering, and the other handle's first version
        /// puts one merged file in the place of what came of it.
        MergeMerged,
        GatherMerged,
        /// A merge and a drop that are not made, and the other handle's first
        /// version puts one merged file in the place of their sources.
        MergeTaken,
        DropTaken,
    }

    /// A table in memory after a commit whose answer was lost, see
    /// [`answer_lost`].
    struct Lost {
        store: Store,
        asked: Arc<Asked>,
        /// The handle that made the versions after it.
        other: Table,
        /// What the writer was told in the end, whether that its commit is
        /// made, and whether that this is not known.
        told: String,
        made: bool,
        in_doubt: bool,
        /// What has left the store since the writer looked again.
        left: Vec<String>,
        /// The files the table is to hold, and their rows.
        holds: BTreeMap<String, u64>,
    }

    /// A data file of the table at `store`, there at the size it says.
    pub(crate) async fn there(store: &Store, name: &str, n: u64) -> DataFile {
        let of = DataFile { path: store.url_for(&format!("data/{name}.parquet")), ..file(n) };
        store.store.put(&store.key(&format!("data/{name}.parquet")), PutPayload::from(vec![b'x'; of.size as usize])).await.unwrap();
        of
    }

    /// A table of two commits, kept in a catalog or by its own directory. A
    /// third, `change`, lands and its answer does not come. Before its
    /// writer is told that much, another handle makes `newer` versions,
    /// each a commit of rows, and with `keep` takes the snapshots out of
    /// the metadata that are past it. Then the writer tries again as it
    /// does after any failure, until it is told what became of its commit.
    async fn answer_lost(change: Change, in_catalog: bool, newer: u64, keep: Option<Duration>) -> Lost {
        answers_lost(&[Fate::Done], change, in_catalog, newer, keep).await
    }

    /// The same, where as many tries in a row are not answered as there are
    /// `fates`, each what became of one, and the others go on while the
    /// writer waits for the last. In a table kept by its own directory it is
    /// one, and none that is late.
    async fn answers_lost(fates: &[Fate], change: Change, in_catalog: bool, newer: u64, keep: Option<Duration>) -> Lost {
        answers_lost_without(0, fates, change, in_catalog, newer, keep).await
    }

    /// The same, where the store does not give out version `hidden`.
    async fn answers_lost_without(hidden: u64, fates: &[Fate], change: Change, in_catalog: bool, newer: u64, keep: Option<Duration>) -> Lost {
        answers_lost_where(|asked| asked.hidden.store(hidden, Relaxed), fates, change, in_catalog, newer, keep).await
    }

    /// The same, where the store does as it is told first.
    async fn answers_lost_where(told: impl FnOnce(&Asked), fates: &[Fate], change: Change, in_catalog: bool, newer: u64, keep: Option<Duration>) -> Lost {
        let (store, asked) = Asked::over();
        told(&asked);
        let catalog = in_catalog.then(crate::catalog::Catalog::memory);
        // Each writer with its own place in the catalog, as two programs have.
        let place = || match &catalog {
            Some(catalog) => store.clone().in_catalog(catalog.clone(), crate::catalog::TableName { namespace: "tests".to_string(), table: "lost".to_string() }),
            None => store.clone(),
        };
        let store = place();
        let mut writer = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for n in 1..=2 {
            writer.append(&[there(&store, &format!("f{n}"), n).await], Some(&delta(n, "api"))).await.unwrap();
        }
        let mut other = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
        other.keep_snapshots_for(keep);
        let first = first_two(&mut writer).await;
        let sources: Vec<ManifestRef> = first.iter().map(|(manifest, _)| manifest.clone()).collect();
        let record = format!("{}|0/1:1", now_ms());
        let old = format!("{}|0/1:1", now_ms() - LOG_RECORD_KEEP_MS - 60_000);

        // Of the newer versions, those that add rows: all but the merge.
        let added = match change {
            Change::RowsMerged | Change::RowsMergedAndRetired | Change::LoggedRowsMergedAndRetired | Change::RowsRetiredAndMerged | Change::LoggedRowsMerged | Change::RecordTakenOutMerged | Change::MergeMerged | Change::GatherMerged | Change::MergeTaken | Change::DropTaken => newer - 1,
            _ => newer,
        };

        let answer = match &catalog {
            Some(catalog) => catalog.lose_an_answer(fates[0]),
            None => {
                let answer = Arc::new(crate::catalog::LostAnswer::of(fates[0]));
                *asked.lost.lock().unwrap() = Some(answer.clone());
                answer
            }
        };
        let commit = async {
            match change {
                Change::Rows | Change::RowsMerged | Change::RowsMergedAndRetired | Change::RowsRetiredAndMerged | Change::RowsRetired => writer.append(&[there(&store, "f3", 3).await], Some(&delta(3, "api"))).await,
                Change::LoggedRows | Change::LoggedRowsMerged | Change::LoggedRowsMergedAndRetired => writer.append_logged(&[there(&store, "f3", 3).await], Some(&delta(3, "api")), Some(("one", record.as_str()))).await,
                Change::RecordTakenOut | Change::RecordTakenOutMerged => writer.append_logged(&[there(&store, "f3", 3).await], Some(&delta(3, "api")), Some(("one", old.as_str()))).await,
                Change::Merge | Change::MergeMerged | Change::MergeTaken => writer.replace(&first, &[DataFile { rows: 30, ..there(&store, "merged", 3).await }]).await,
                Change::Drop | Change::DropTaken => writer.drop_files(&first).await,
                Change::Gather | Change::GatherMerged => writer.regather(&sources, 10, &|_| false).await.map(|outcome| outcome.expect("a commit")),
            }
        };
        let meanwhile = async {
            let mut answer = answer;
            tokio::time::timeout(Duration::from_secs(60), answer.done()).await.expect("nothing landed");
            for fate in &fates[1..] {
                let next = catalog.as_ref().unwrap().lose_an_answer(*fate);
                std::mem::replace(&mut answer, next).over();
                tokio::time::timeout(Duration::from_secs(60), answer.done()).await.expect("no second try");
            }
            if let Change::RowsMerged | Change::RowsMergedAndRetired | Change::LoggedRowsMergedAndRetired | Change::LoggedRowsMerged | Change::RecordTakenOutMerged = change {
                merge_the_rows(&mut other).await;
            }
            if let Change::MergeMerged | Change::GatherMerged = change {
                merge_in_one(&mut other, 0, 1, "again", 30).await;
            }
            if let Change::MergeTaken | Change::DropTaken = change {
                merge_in_one(&mut other, 0, 2, "again", 30).await;
            }
            for n in 1..=added {
                let file = there(&store, &format!("newer{n}"), n).await;
                other.append_logged(&[file], Some(&delta(n, "web")), Some(("other", record.as_str()))).await.unwrap();
            }
            if let Change::RowsMergedAndRetired | Change::LoggedRowsMergedAndRetired | Change::RowsRetiredAndMerged | Change::RowsRetired = change {
                let (report, done) = look(&mut other, Duration::ZERO, None).await;
                done.unwrap();
                // All but the newest: the last of rows, and the one that took the old snapshots out.
                assert_eq!(report.versions_retired, other.version() - 1);
            }
            if let Change::RowsRetiredAndMerged = change {
                merge_the_rows(&mut other).await;
            }
            let there = asked.names().await;
            answer.over();
            there
        };
        let (told, there) = tokio::join!(commit, meanwhile);
        let since = asked.names().await;
        let left = there.into_iter().filter(|name| !since.contains(name)).collect();
        let (made, in_doubt) = (told.is_ok(), told.as_ref().is_err_and(|err| err.is::<NotKnown>()));
        let told = match told {
            Ok(outcome) => format!("it is made, as of version {}, after {} conflicts", outcome.version, outcome.conflicts),
            Err(err) => format!("it failed: {err:#}"),
        };
        let mut holds: BTreeMap<String, u64> = (1..=added).map(|n| (format!("newer{n}"), 10 * n)).collect();
        holds.extend(match change {
            Change::Rows | Change::LoggedRows | Change::RecordTakenOut | Change::RowsRetired => vec![("f1", 10), ("f2", 20), ("f3", 30)],
            Change::Merge => vec![("merged", 30)],
            Change::Drop => Vec::new(),
            Change::Gather => vec![("f1", 10), ("f2", 20)],
            Change::MergeMerged | Change::GatherMerged | Change::MergeTaken | Change::DropTaken => vec![("again", 30)],
            Change::RowsMerged | Change::RowsMergedAndRetired | Change::LoggedRowsMergedAndRetired | Change::RowsRetiredAndMerged | Change::LoggedRowsMerged | Change::RecordTakenOutMerged => vec![("f1", 10), ("both", 50)],
        }.into_iter().map(|(name, rows)| (name.to_string(), rows)));
        Lost { store, asked, other, told, made, in_doubt, left, holds }
    }

    /// One merged file in the place of the second commit's and the third's.
    async fn merge_the_rows(table: &mut Table) {
        merge_in_one(table, 1, 2, "both", 50).await;
    }

    /// One merged file, `name`, in the place of those that `take` manifests
    /// after the first `skip` list.
    async fn merge_in_one(table: &mut Table, skip: usize, take: usize, name: &str, rows: u64) {
        table.refresh().await.unwrap();
        let groups = table.list_files().await.unwrap();
        let sources: Vec<_> = table.manifests().to_vec().into_iter().zip(groups).skip(skip).take(take).map(|(manifest, files)| (manifest, files.as_ref().clone())).collect();
        let merged = DataFile { rows, ..there(table.store(), name, 5).await };
        table.replace(&sources, &[merged]).await.unwrap();
    }

    /// One look of upkeep as `siglake upkeep` makes it: the snapshots older
    /// than `kept` leave the metadata, and then their versions the store,
    /// and with `orphans_after` the files no version names.
    async fn look(table: &mut Table, kept: Duration, orphans_after: Option<Duration>) -> (crate::upkeep::Report, Result<()>) {
        table.refresh().await.unwrap();
        clock_past(table);
        table.expire(now_ms() - kept.as_millis() as i64).await.unwrap();
        clock_past(table);
        let keep = crate::upkeep::UpkeepConfig { keep: kept, interval: Duration::ZERO, orphans_after, retention: None, anothers: false };
        let mut report = crate::upkeep::Report::default();
        let done = crate::upkeep::run(table.store(), Shape::Otel, &keep, false, &mut report).await;
        (report, done)
    }

    impl Lost {
        /// What is wrong with the table: a file that is not in its newest
        /// version once, or is there and should not be, and an object that
        /// a version still in the store names and that is not there.
        async fn wrong(&self) -> Vec<String> {
            let mut wrong = Vec::new();
            let newest = match read_snapshot_from_manifests(&self.store, Shape::Otel).await {
                Ok(newest) => newest.unwrap(),
                Err(err) => {
                    wrong.push(format!("the newest version is not read by its manifests: {err:#}"));
                    match read_snapshot(&self.store, Shape::Otel).await {
                        Ok(newest) => newest.unwrap(),
                        Err(err) => return [wrong, vec![format!("nor by its list of files: {err:#}")], self.gone().await].concat(),
                    }
                }
            };
            let mut named: BTreeMap<String, u64> = BTreeMap::new();
            for file in &newest.files {
                *named.entry(file.path.rsplit('/').next().unwrap().trim_end_matches(".parquet").to_string()).or_default() += 1;
            }
            for name in self.holds.keys() {
                let times = named.remove(name).unwrap_or(0);
                if times != 1 {
                    wrong.push(format!("version {} names the file {name} {times} times", newest.version));
                }
            }
            wrong.extend(named.iter().map(|(name, times)| format!("version {} names the file {name} {times} times, which has left the table", newest.version)));
            let (rows, committed) = (newest.files.iter().map(|file| file.rows).sum::<u64>(), self.holds.values().sum::<u64>());
            if (newest.rows, rows) != (committed, committed) {
                wrong.push(format!("version {} says {} rows and its files hold {rows}, where {committed} were committed", newest.version, newest.rows));
            }
            [wrong, self.gone().await].concat()
        }

        /// What a version in the store names that is not there.
        async fn gone(&self) -> Vec<String> {
            let mut wrong = Vec::new();
            for version in versions(&self.store).await.unwrap() {
                let refs = version_refs(&self.store, Shape::Otel, version, true).await.unwrap().unwrap();
                let mut gone = Vec::new();
                for path in refs.objects.keys() {
                    if self.asked.inner.head(&self.store.key(path)).await.is_err() {
                        gone.push(format!("version {version} names {path}, which is not in the store"));
                    }
                }
                gone.sort();
                wrong.extend(gone);
            }
            wrong
        }

        /// Two looks of upkeep, and what is wrong after them.
        async fn upkept(&mut self) -> Vec<String> {
            let mut wrong = Vec::new();
            for which in ["first", "second"] {
                let (report, done) = look(&mut self.other, Duration::ZERO, Some(Duration::ZERO)).await;
                if let Err(err) = done {
                    wrong.push(format!("the {which} look of upkeep retired {} versions and failed: {err:#}", report.versions_retired));
                }
                if report.files_in_doubt > 0 {
                    wrong.push(format!("the {which} look of upkeep retired {} versions and left {} files in doubt", report.versions_retired, report.files_in_doubt));
                }
            }
            let left = versions(&self.store).await.unwrap();
            if left != [self.other.version()] {
                wrong.push(format!("{} versions are left, {} to {}", left.len(), left[0], left[left.len() - 1]));
            }
            wrong.extend(self.wrong().await);
            wrong
        }

        /// The metadata of `version` and of those before it is taken away by
        /// hand, by the names in the store: how many files that was.
        async fn taken_away_up_to(&self, version: u64) -> usize {
            let names: Vec<String> = self.asked.names().await.into_iter().filter(|name| crate::catalog::version_of(name).is_some_and(|of| of <= version)).collect();
            for name in &names {
                self.asked.inner.delete(&StorePath::from(name.as_str())).await.unwrap();
            }
            names.len()
        }
    }

    /// The table is as it should be after each of `changes` whose answer was
    /// lost while `newer` versions were made, and with `upkeep` after that
    /// has run too.
    async fn known_again(changes: &[Change], in_catalog: bool, newer: u64, keep: Option<Duration>, upkeep: bool) {
        let wrong = wrong_after(changes, in_catalog, newer, keep, upkeep).await;
        assert!(wrong.is_empty(), "{wrong}");
    }

    async fn wrong_after(changes: &[Change], in_catalog: bool, newer: u64, keep: Option<Duration>, upkeep: bool) -> String {
        let mut wrong = String::new();
        for change in changes {
            let mut lost = answer_lost(*change, in_catalog, newer, keep).await;
            let mut said = match upkeep {
                true => lost.upkept().await,
                false => lost.wrong().await,
            };
            // Each of them is in the table: its writer is told so, or that
            // it is not known. And it takes nothing away meanwhile.
            if !lost.made && !lost.in_doubt {
                said.push("it is in the table, and its writer was told that it is not".to_string());
            }
            said.extend(lost.left.iter().map(|name| format!("its writer took {name} out of the store")));
            if !said.is_empty() {
                wrong += &format!("\n{change:?}, {newer} versions later; the writer was told: {}\n  {}", lost.told, said.join("\n  "));
            }
        }
        wrong
    }

    /// A commit's swap in the catalog lands and its answer is lost, and a
    /// hundred newer versions are made before its writer looks again: as
    /// many snapshots as a version names. Rows that came with no record of
    /// a log are in the table once all the same.
    #[tokio::test(flavor = "current_thread")]
    async fn rows_without_a_log_are_in_the_table_once_when_their_answer_is_lost_for_a_hundred_versions() {
        known_again(&[Change::Rows], true, KEEP_SNAPSHOTS as u64, None, false).await;
    }

    /// Rows that came with the record of a log are known by the record,
    /// which every later version bears.
    #[tokio::test(flavor = "current_thread")]
    async fn rows_of_a_log_are_in_the_table_once_when_their_answer_is_lost_for_a_hundred_versions() {
        for upkeep in [false, true] {
            known_again(&[Change::LoggedRows], true, KEEP_SNAPSHOTS as u64, None, upkeep).await;
        }
    }

    /// A record is no proof of the contrary: a writer whose clock is thirty
    /// days ahead takes it out of the table with the old ones. The rows are
    /// known all the same by their snapshot, by the manifest they came in,
    /// and once they are merged and a hundred versions old by the logs of
    /// the versions since. Where their own try never came, and nothing says
    /// so for certain, they are put in, once.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn rows_whose_logs_record_was_taken_out_are_in_the_table_once_when_their_answer_is_lost() {
        use Change::*;
        const ALL: u64 = KEEP_SNAPSHOTS as u64;
        for (change, newer) in [(RecordTakenOut, 1), (RecordTakenOutMerged, 2), (RecordTakenOut, ALL), (RecordTakenOutMerged, ALL)] {
            let mut lost = answer_lost(change, true, newer, None).await;
            let case = format!("{change:?}, {newer} versions later: {}", lost.told);
            assert_eq!((lost.other.logged("one"), lost.other.logged("other").is_some()), (None, true), "{case}");
            assert!(lost.made && lost.told.ends_with("after 0 conflicts"), "{case}");
            assert_eq!((lost.wrong().await, lost.upkept().await), Default::default(), "{case}");
        }
        for change in [LoggedRows, RecordTakenOut] {
            // The log of the newest begins with the version that is hidden,
            // and the one the try was for is far before it.
            let mut lost = answers_lost_without(4 + ALL - KEEP_METADATA_LOG as u64, &[Fate::NotDone], change, true, ALL + 1, None).await;
            let case = format!("{change:?}, never made: {}", lost.told);
            assert!(lost.made && lost.told.ends_with("after 1 conflicts"), "{case}");
            lost.asked.hidden.store(0, Relaxed);
            assert_eq!((lost.wrong().await, lost.upkept().await), Default::default(), "{case}");
        }
    }

    /// A merge so is told that it is made or that it lost. Either way its
    /// file is in the table once and its sources are not, and nothing is
    /// gone that a version in the store names.
    #[tokio::test(flavor = "current_thread")]
    async fn a_merge_takes_nothing_of_a_version_away_when_its_answer_is_lost_for_a_hundred_versions() {
        known_again(&[Change::Merge], true, KEEP_SNAPSHOTS as u64, None, false).await;
    }

    /// So with files that leave the table, and files listed in one manifest.
    #[tokio::test(flavor = "current_thread")]
    async fn a_drop_and_a_gathering_take_nothing_of_a_version_away_when_their_answer_is_lost_for_a_hundred_versions() {
        known_again(&[Change::Drop, Change::Gather], true, KEEP_SNAPSHOTS as u64, None, false).await;
    }

    /// And upkeep goes on after a merge so lost: it retires the version the
    /// merge made and those around it.
    #[tokio::test(flavor = "current_thread")]
    async fn upkeep_goes_on_after_a_merge_whose_answer_was_lost_for_a_hundred_versions() {
        known_again(&[Change::Merge], true, KEEP_SNAPSHOTS as u64, None, true).await;
    }

    /// And after rows without a log.
    #[tokio::test(flavor = "current_thread")]
    async fn upkeep_goes_on_after_rows_without_a_log_whose_answer_was_lost_for_a_hundred_versions() {
        known_again(&[Change::Rows], true, KEEP_SNAPSHOTS as u64, None, true).await;
    }

    /// A snapshot leaves the metadata before a hundred newer ones are made
    /// where old ones are kept for a time only: for no time at all, the
    /// second version after it does not name it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_commit_whose_answer_is_lost_is_known_again_where_old_snapshots_are_kept_for_no_time() {
        known_again(&[Change::Rows, Change::Merge], true, 2, Some(Duration::ZERO), false).await;
    }

    /// While a later version names the commit's snapshot it is known by
    /// that: with no newer version, and with one fewer than a hundred.
    #[tokio::test(flavor = "current_thread")]
    async fn a_commit_whose_answer_is_lost_for_fewer_than_a_hundred_versions_is_known_by_its_snapshot() {
        let changes = [Change::Rows, Change::LoggedRows, Change::Merge, Change::Drop, Change::Gather];
        for newer in [0, KEEP_SNAPSHOTS as u64 - 1] {
            for upkeep in [false, true] {
                known_again(&changes, true, newer, None, upkeep).await;
            }
        }
        for upkeep in [false, true] {
            known_again(&[Change::RowsMerged], true, KEEP_SNAPSHOTS as u64 - 1, None, upkeep).await;
        }
    }

    /// In a table kept by its own directory the second try finds its own
    /// document at the version's name, however many versions follow it, for
    /// as long as upkeep leaves that version in the store.
    #[tokio::test(flavor = "current_thread")]
    async fn without_a_catalog_a_commit_whose_answer_is_lost_is_known_by_its_version() {
        let changes = [Change::Rows, Change::LoggedRows, Change::Merge, Change::Drop, Change::Gather, Change::RowsMerged];
        for upkeep in [false, true] {
            known_again(&changes, false, KEEP_SNAPSHOTS as u64, None, upkeep).await;
        }
    }

    /// Upkeep goes on after a drop and a gathering so lost, as after a merge.
    #[tokio::test(flavor = "current_thread")]
    async fn upkeep_goes_on_after_a_drop_and_a_gathering_whose_answer_was_lost_for_a_hundred_versions() {
        known_again(&[Change::Drop, Change::Gather], true, KEEP_SNAPSHOTS as u64, None, true).await;
    }

    /// Rows without a log are in the table once where another writer has
    /// merged their file before their own writer looks again: in the merged
    /// file, and not in the first one beside it, whether that is still in
    /// the store or upkeep has taken it out. And upkeep goes on.
    #[tokio::test(flavor = "current_thread")]
    async fn rows_without_a_log_that_are_merged_while_their_answer_is_lost_are_in_the_table_once() {
        let changes = [Change::RowsMerged, Change::RowsMergedAndRetired, Change::RowsRetiredAndMerged];
        let newer = KEEP_SNAPSHOTS as u64;
        let mut wrong = String::new();
        for (when, upkeep) in [("before upkeep", false), ("after upkeep", true)] {
            let said = wrong_after(&changes, true, newer, None, upkeep).await;
            if !said.is_empty() {
                wrong += &format!("\n{when}:{said}");
            }
        }
        let mut lost = answer_lost(Change::RowsMerged, true, newer, None).await;
        lost.upkept().await;
        lost.taken_away_up_to(4).await;
        let said = lost.upkept().await;
        if !said.is_empty() {
            wrong += &format!("\nafter upkeep, once the metadata up to version 4 is taken away by hand:\n  {}", said.join("\n  "));
        }
        assert!(wrong.is_empty(), "{wrong}");
    }

    /// So in a table kept by its own directory, where upkeep has retired the
    /// version they were committed in: its name is free again, and says
    /// nothing of them.
    #[tokio::test(flavor = "current_thread")]
    async fn without_a_catalog_rows_without_a_log_are_in_the_table_once_when_their_version_was_retired() {
        known_again(&[Change::RowsMergedAndRetired, Change::RowsRetiredAndMerged], false, KEEP_SNAPSHOTS as u64, None, true).await;
    }

    /// The store's client asks again by itself where no answer comes, and is
    /// then told that the name is taken, by its own put. The name is read:
    /// where upkeep has retired the version since, nothing is there, and
    /// that does not say that it was another's. The rows are in the table
    /// once.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn without_a_catalog_a_name_taken_and_free_again_may_have_been_the_commits_own() {
        use Change::*;
        for (change, known) in [(Rows, true), (RowsMerged, true), (RowsRetired, true), (RowsMergedAndRetired, false), (RowsRetiredAndMerged, false)] {
            let mut lost = answers_lost_where(|asked| asked.taken.store(true, Relaxed), &[Fate::Done], change, false, KEEP_SNAPSHOTS as u64, None).await;
            assert_eq!((lost.made, lost.in_doubt, lost.left.len()), (known, !known, 0), "{change:?}: {}", lost.told);
            assert_eq!((lost.wrong().await, lost.upkept().await), Default::default(), "{change:?}: {}", lost.told);
        }
    }

    /// What `version` names, through its gathered manifests too.
    async fn names_of(store: &Store, version: u64) -> BTreeSet<String> {
        let refs = version_refs(store, Shape::Otel, version, true).await.unwrap().unwrap();
        assert!(!refs.partial, "version {version}");
        let mut names: BTreeSet<String> = refs.objects.keys().cloned().collect();
        for manifest in &refs.gathered {
            names.extend(gathered_refs(store, Shape::Otel, manifest).await.unwrap().unwrap().into_iter().map(|(path, _, _)| path));
        }
        names
    }

    /// The manifest list and the aggregates of `version` leave the store, as
    /// a writer of a release up to 1.0.4 took them away that held its own
    /// commit for another's, and its list of files if it has one that is not
    /// to stay. What the version named beside them.
    async fn take_its_list(store: &Store, asked: &Asked, version: u64, files_too: bool) -> BTreeSet<String> {
        versions(store).await.unwrap();
        let mut named = names_of(store, version).await;
        let gone: Vec<String> = named.iter().filter(|name| name.starts_with("metadata/snap-") || name.starts_with("metadata/agg-")).cloned().collect();
        assert!(gone.iter().any(|name| name.starts_with("metadata/snap-")));
        for name in &gone {
            named.remove(name);
            asked.inner.delete(&store.key(name)).await.unwrap();
        }
        if files_too {
            let _ = asked.inner.delete(&store.key(&format!("metadata/v{version}.files.json.zst"))).await;
        }
        named
    }

    /// What is in the store and is not the newest version's.
    async fn not_the_newests(store: &Store, asked: &Asked) -> BTreeSet<String> {
        let newest = *versions(store).await.unwrap().last().unwrap();
        let named = names_of(store, newest).await;
        let list = format!("metadata/v{newest}.files.json.zst");
        asked.names().await.into_iter().filter(|name| !(named.contains(name) || *name == list || name == CURRENT_LIST || crate::catalog::version_of(name) == Some(newest))).collect()
    }

    /// The list of its files that a version has whose writer had its answer,
    /// or that was the newest when another looked the table over.
    async fn lists_its_files(store: &Store, version: u64) {
        let refs = version_refs(store, Shape::Otel, version, true).await.unwrap().unwrap();
        let mut at = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        let bytes = get(store, &store.key(&store.pointer.as_ref().unwrap().file(version).unwrap())).await.unwrap().unwrap();
        let list = get(store, &store.key(refs.manifest_list.as_ref().unwrap())).await.unwrap().unwrap();
        (at.state.version, at.state.doc, at.state.manifests) = (version, serde_json::from_slice(&bytes).unwrap(), decode_manifest_list(&list).unwrap());
        let newest = get(store, &current_list_key(store)).await.unwrap();
        at.put_file_list().await.unwrap();
        if let Some(newest) = newest {
            store.store.put(&current_list_key(store), PutPayload::from(newest)).await.unwrap();
        }
    }

    /// A version whose manifest list and aggregates a writer of an earlier
    /// release took away, having held its own commit for another's, does not
    /// stop upkeep. Its metadata goes in its turn, and that of the version
    /// before it, and nothing that either named: that is found by the look
    /// for files no version names. It is so whether or not the version has a
    /// list of its files. The table is whole all the while, and every look
    /// after that one does what it does on a table that never had the fault.
    ///
    /// And so where the metadata up to that version was taken away by hand,
    /// as the guide has it for the releases whose upkeep stops there
    /// ("Upkeep that deletes nothing").
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upkeep_goes_on_past_a_version_whose_manifest_list_is_gone() {
        const NEWER: u64 = KEEP_SNAPSHOTS as u64;
        let hour = Duration::from_secs(3600);
        for change in [Change::Merge, Change::Drop, Change::Gather] {
            for (by_hand, its_files, orphans_after) in [(false, false, None), (false, false, Some(Duration::ZERO)), (false, true, None), (true, false, None), (true, false, Some(Duration::ZERO))] {
                let case = format!("{change:?}, by hand: {by_hand}, its list of files is there: {its_files}, {orphans_after:?}");
                let mut lost = answer_lost(change, true, NEWER, None).await;
                let mut never = answer_lost(change, true, NEWER, None).await;
                versions(&lost.store).await.unwrap();
                if its_files {
                    lists_its_files(&lost.store, 4).await;
                }
                let before = names_of(&lost.store, 3).await;
                let named = take_its_list(&lost.store, &lost.asked, 4, !its_files).await;
                assert_eq!(version_refs(&lost.store, Shape::Otel, 4, true).await.unwrap().unwrap().partial, !its_files, "{case}");
                let first = if by_hand { 5 } else { 1 };
                if by_hand {
                    assert_eq!(lost.taken_away_up_to(4).await, 4);
                }

                // The versions after it name it in their metadata logs. While
                // they are kept, a look finds nothing to do and nothing wrong.
                let (report, done) = look(&mut lost.other, hour, orphans_after.map(|_| hour)).await;
                done.unwrap();
                assert_eq!((report.versions_retired, report.orphans), (0, 0), "{case}");
                assert_eq!(versions(&lost.store).await.unwrap(), (first..=lost.other.version()).collect::<Vec<u64>>(), "{case}");

                // The look that comes to it, as a server makes it.
                clock_past(&lost.other);
                lost.other.expire(now_ms()).await.unwrap();
                clock_past(&lost.other);
                let newest = lost.other.version();
                let metrics = crate::metrics::Metrics::default();
                let keep = crate::upkeep::UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after, retention: None, anothers: false };
                crate::upkeep::run_counted(&lost.store, Shape::Otel, &keep, &metrics).await;
                let counted = [&metrics.upkeep_runs, &metrics.upkeep_failures, &metrics.upkeep_versions, &metrics.upkeep_versions_without_a_list, &metrics.upkeep_failed_deletes].map(|count| count.load(Relaxed));
                assert_eq!(counted, [1, 0, newest - first, u64::from(!by_hand), 0], "{case}");
                assert_eq!(versions(&lost.store).await.unwrap(), [newest], "{case}");
                assert_eq!(lost.wrong().await, Vec::<String>::new(), "{case}");

                // What those two alone named is left to the look for files
                // no version names, and goes where that is made.
                let kept = names_of(&lost.store, newest).await;
                let alone: BTreeSet<String> = named.union(&before).filter(|name| !kept.contains(*name)).cloned().collect();
                let left = not_the_newests(&lost.store, &lost.asked).await;
                match orphans_after {
                    Some(_) => assert!(left.is_empty(), "{case}: {left:?}"),
                    None if by_hand => assert!(left.is_superset(&alone) && !alone.is_empty(), "{case}: {left:?}, {alone:?}"),
                    None => assert!(left == alone && !alone.is_empty(), "{case}: {left:?}, {alone:?}"),
                }

                // Each look after it is that of a table without the fault,
                // here one whose list was not taken: with nothing done since,
                // after rows and after a merge.
                look(&mut never.other, hour, None).await.1.unwrap();
                look(&mut never.other, Duration::ZERO, orphans_after).await.1.unwrap();
                for since in ["nothing", "rows", "a merge"] {
                    let mut said = Vec::new();
                    for table in [&mut lost, &mut never] {
                        let mut anew = Table::open(table.store.clone(), TableOptions::default()).await.unwrap().unwrap();
                        match since {
                            "rows" => {
                                anew.append(&[there(&table.store, "after", 7).await], Some(&delta(7, "api"))).await.unwrap();
                                table.holds.insert("after".to_string(), 70);
                            }
                            "a merge" => {
                                let last = anew.manifests().len() - 2;
                                merge_in_one(&mut anew, last, 2, "last", 10 * NEWER + 70).await;
                                table.holds.remove("after").unwrap();
                                table.holds.remove(&format!("newer{NEWER}")).unwrap();
                                table.holds.insert("last".to_string(), 10 * NEWER + 70);
                            }
                            _ => {}
                        }
                        let (report, done) = look(&mut anew, Duration::ZERO, orphans_after).await;
                        done.unwrap();
                        assert_eq!(versions(&table.store).await.unwrap(), [anew.version()], "{case}, after {since}");
                        assert_eq!(table.wrong().await, Vec::<String>::new(), "{case}, after {since}");
                        said.push(serde_json::to_value(&report).unwrap());
                    }
                    assert_eq!(said[0], said[1], "{case}, after {since}");
                }
            }
        }
    }

    /// A table whose fourth version `change` made, or rows of `f3`, with
    /// `newer` versions of rows after it: every writer had its answers.
    async fn fourth_by(change: Change, in_catalog: bool, newer: u64) -> Lost {
        let (asked, place) = a_place(in_catalog);
        let mut other = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
        for n in 1..=2 {
            other.append(&[there(&place(), &format!("f{n}"), n).await], Some(&delta(n, "api"))).await.unwrap();
        }
        let first = first_two(&mut other).await;
        let mut holds: BTreeMap<String, u64> = [("f1".to_string(), 10), ("f2".to_string(), 20)].into();
        match change {
            Change::Merge => {
                other.replace(&first, &[there(&place(), "merged", 3).await]).await.unwrap();
                holds = [("merged".to_string(), 30)].into();
            }
            Change::Drop => {
                other.drop_files(&first).await.unwrap();
                holds.clear();
            }
            Change::Gather => drop(other.regather(&[first[0].0.clone(), first[1].0.clone()], 10, &|_| false).await.unwrap().unwrap()),
            _ => {
                other.append(&[there(&place(), "f3", 3).await], Some(&delta(3, "api"))).await.unwrap();
                holds.insert("f3".to_string(), 30);
            }
        }
        for n in 1..=newer {
            other.append(&[there(&place(), &format!("newer{n}"), n).await], Some(&delta(n, "web"))).await.unwrap();
            holds.insert(format!("newer{n}"), 10 * n);
        }
        Lost { store: place(), asked, other, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds }
    }

    /// The fifth version has the snapshot of the fourth, as one has that
    /// changed a property or took old snapshots out.
    async fn the_fifth_changes_no_file(lost: &Lost) {
        versions(&lost.store).await.unwrap();
        let place = lost.store.pointer.as_ref().unwrap();
        let of = |version| StorePath::from(place.file(version).unwrap());
        let doc = |bytes: Bytes| serde_json::from_slice::<Value>(&bytes).unwrap();
        let (fourth, mut fifth) = (doc(get(&lost.store, &of(4)).await.unwrap().unwrap()), doc(get(&lost.store, &of(5)).await.unwrap().unwrap()));
        for key in ["snapshots", "current-snapshot-id"] {
            fifth[key] = fourth[key].clone();
        }
        lost.asked.inner.put(&of(5), PutPayload::from(fifth.to_string().into_bytes())).await.unwrap();
        lost.asked.inner.delete(&StorePath::from("metadata/v5.files.json.zst")).await.unwrap();
    }

    /// It goes past an old version whose list is not there, and past two such
    /// side by side, and past no other. It stops, with nothing deleted from
    /// there on, at one whose list is there and that names a manifest which
    /// is not; at the newest, whatever is gone of it; where the store refuses
    /// to give the list out or fails, which does not say that it is not
    /// there, and once it answers again the version is one like any other;
    /// and where a listing has the list and the store says that it is not
    /// there. A list the listing leaves out and a slow one are there.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upkeep_goes_past_no_version_but_an_old_one_whose_list_is_not_there() {
        const NEWEST: u64 = 10;
        let damaged = "names objects that are not in the store";
        for change in [Change::Merge, Change::Drop, Change::Gather] {
            // What is so, what the look then fails with, and how many of the
            // versions it goes past.
            for (what, fails, past) in [
                ("its list is gone", None, 1),
                ("two lists are gone", None, 2),
                ("a manifest is gone", Some("not in the store"), 0),
                ("the newest's list is gone", Some(damaged), 0),
                ("refused", Some("403"), 0),
                ("failing", Some("503"), 0),
                ("not there", Some(damaged), 0),
                ("not listed", None, 0),
                ("not listed, refused", Some("403"), 0),
                ("not listed, failing", Some("503"), 0),
                ("slow", None, 0),
            ] {
                let case = format!("{change:?}: {what}");
                let mut lost = fourth_by(change, true, NEWEST - 6).await;
                // The first of the manifests is not the newest version's: a
                // drop left none of its own, and it is the fifth's.
                let (first, rows, damaged_at) = match change {
                    Change::Merge => (vec!["merged"], 30, 4),
                    Change::Drop => (vec!["newer1"], 10, 5),
                    _ => (vec!["f1", "f2"], 30, 4),
                };
                merge_in_one(&mut lost.other, 0, 1, "again", rows).await;
                lost.holds.retain(|name, _| !first.contains(&name.as_str()));
                lost.holds.insert("again".to_string(), rows);
                clock_past(&lost.other);
                lost.other.expire(now_ms()).await.unwrap();
                clock_past(&lost.other);
                let newest = lost.other.version();
                assert_eq!(newest, NEWEST);
                versions(&lost.store).await.unwrap();
                let list_of = async |version: u64| version_refs(&lost.store, Shape::Otel, version, true).await.unwrap().unwrap().manifest_list.unwrap();
                let list = list_of(4).await;
                let mut named = BTreeSet::new();
                match what {
                    "its list is gone" => named = take_its_list(&lost.store, &lost.asked, 4, true).await,
                    "two lists are gone" => {
                        the_fifth_changes_no_file(&lost).await;
                        named = take_its_list(&lost.store, &lost.asked, 4, true).await;
                    }
                    "a manifest is gone" => {
                        let manifest = names_of(&lost.store, damaged_at).await.into_iter().find(|name| name.ends_with("-m0.avro") || name.ends_with("-g0.avro"));
                        lost.asked.inner.delete(&StorePath::from(manifest.unwrap())).await.unwrap();
                        for version in 4..newest {
                            lost.asked.inner.delete(&StorePath::from(format!("metadata/v{version}.files.json.zst"))).await.unwrap();
                        }
                    }
                    "the newest's list is gone" => {
                        lost.asked.inner.delete(&StorePath::from(list_of(newest).await)).await.unwrap();
                        lost.asked.inner.delete(&StorePath::from(format!("metadata/v{newest}.files.json.zst"))).await.unwrap();
                    }
                    _ => {
                        // The list of its files stays where the version is
                        // to be read without the other.
                        if !what.starts_with("not listed, ") {
                            lost.asked.inner.delete(&StorePath::from("metadata/v4.files.json.zst")).await.unwrap();
                        }
                        lost.asked.says.lock().unwrap().insert(list.clone(), what);
                    }
                }
                let before: BTreeSet<String> = lost.asked.names().await.into_iter().collect();
                let says = std::mem::take(&mut *lost.asked.says.lock().unwrap());
                let missing = lost.gone().await;
                // What goes in its turn with a version after it.
                let mut later = BTreeSet::new();
                for version in (4 + past..=newest).filter(|_| past > 0) {
                    later.extend(names_of(&lost.store, version).await);
                }
                *lost.asked.says.lock().unwrap() = says;
                let keep = crate::upkeep::UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after: None, retention: None, anothers: false };
                let mut report = crate::upkeep::Report::default();
                let done = crate::upkeep::run(&lost.store, Shape::Otel, &keep, false, &mut report).await;
                let after: BTreeSet<String> = lost.asked.names().await.into_iter().collect();
                assert_eq!(report.versions_without_a_list, past, "{case}");
                if let Some(words) = fails {
                    let err = format!("{:#}", done.expect_err(&case));
                    assert!(err.contains(words), "{case}: {err}");
                    // Up to the version before it all is done as ever.
                    let retired = match (what, change) {
                        ("the newest's list is gone", _) => 0,
                        ("a manifest is gone", Change::Drop) => 3,
                        _ => 2,
                    };
                    assert_eq!(report.versions_retired, retired, "{case}: {err}");
                    let kept: Vec<u64> = (retired + 1..=newest).collect();
                    assert_eq!(versions(&lost.store).await.unwrap(), kept, "{case}");
                    if retired == 0 {
                        assert_eq!(after, before, "{case}");
                    }
                    // What a version that is kept named and was there still is.
                    lost.asked.says.lock().unwrap().clear();
                    assert!(lost.gone().await.iter().all(|gone| missing.contains(gone)), "{case}: {:?}", lost.gone().await);
                    if what.ends_with("gone") {
                        continue;
                    }
                    // The store answers again, and nothing of the version is gone.
                    for version in kept {
                        assert!(names_of(&lost.store, version).await.is_subset(&after), "{case}: version {version}");
                    }
                    report = crate::upkeep::Report::default();
                    crate::upkeep::run(&lost.store, Shape::Otel, &keep, false, &mut report).await.unwrap();
                    assert_eq!((report.versions_retired, report.versions_without_a_list), (newest - 3, 0), "{case}");
                } else {
                    done.unwrap();
                    assert_eq!(report.versions_retired, newest - 1, "{case}");
                }
                lost.asked.says.lock().unwrap().clear();
                assert_eq!(versions(&lost.store).await.unwrap(), [newest], "{case}");
                assert_eq!(lost.wrong().await, Vec::<String>::new(), "{case}");
                // Nothing it named went with a version that was gone past.
                let left = not_the_newests(&lost.store, &lost.asked).await;
                assert_eq!(left.is_empty(), past == 0, "{case}: {left:?}");
                assert!(named.is_subset(&after.union(&later).cloned().collect()), "{case}: {named:?}, {left:?}");
            }
        }
    }

    /// Rows whose version has lost its list were put in the table a second
    /// time, of the same file, by the writer that committed them: one without
    /// a log, or one of 1.0.0 or 1.0.1, which knew a commit by its snapshot
    /// alone. That file may have left the table in between, and a version
    /// that is kept may name it again. Upkeep does not go past such a
    /// version: it stops there, as it always has, says what is so, and
    /// deletes nothing that a version it keeps names.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upkeep_does_not_go_past_rows_that_may_be_in_the_table_a_second_time() {
        for its_files in [false, true] {
            let mut lost = fourth_by(Change::Rows, true, 1).await;
            // Merged, and so gone from the table, and then put in again by
            // the writer that comes back, and merged once more.
            merge_in_one(&mut lost.other, 2, 2, "both", 40).await;
            let twice = DataFile { path: lost.store.url_for("data/f3.parquet"), ..file(3) };
            std::thread::sleep(Duration::from_millis(400));
            lost.other.append(&[twice], Some(&delta(3, "api"))).await.unwrap();
            let again = lost.other.version();
            let since = Instant::now();
            merge_in_one(&mut lost.other, 2, 2, "all", 70).await;
            lost.holds = [("f1", 10), ("f2", 20), ("all", 70)].map(|(name, rows)| (name.to_string(), rows)).into();
            clock_past(&lost.other);
            lost.other.expire(now_ms()).await.unwrap();
            assert_eq!(lost.wrong().await, Vec::<String>::new());
            take_its_list(&lost.store, &lost.asked, 4, !its_files).await;

            // The versions up to the one that names it again are past, and
            // that one is kept.
            let keep = crate::upkeep::UpkeepConfig { keep: since.elapsed() + Duration::from_millis(200), interval: Duration::ZERO, orphans_after: Some(Duration::ZERO), retention: None, anothers: false };
            for retired in [2, 0] {
                let metrics = crate::metrics::Metrics::default();
                crate::upkeep::run_counted(&lost.store, Shape::Otel, &keep, &metrics).await;
                let counted = [&metrics.upkeep_runs, &metrics.upkeep_failures, &metrics.upkeep_versions, &metrics.upkeep_versions_without_a_list].map(|count| count.load(Relaxed));
                assert_eq!(counted, [0, 1, retired, 0], "its list of files is there: {its_files}");
            }
            let err = crate::upkeep::run(&lost.store, Shape::Otel, &keep, false, &mut Default::default()).await.unwrap_err();
            let said = format!("{err:#}");
            assert!(said.starts_with("version 4 of ") && said.contains(" names objects that are not in the store, its manifest list among them") && said.contains("it added 30 rows"), "{said}");
            for version in versions(&lost.store).await.unwrap() {
                let refs = version_refs(&lost.store, Shape::Otel, version, true).await.unwrap().unwrap();
                for name in refs.objects.keys().filter(|_| version != 4) {
                    assert!(lost.asked.inner.head(&lost.store.key(name)).await.is_ok(), "version {version} of {again} and on names {name}, its list of files is there: {its_files}");
                }
            }
        }
    }

    /// A look that is cut short as it goes past such a version leaves none
    /// without a list for the next to begin at, and the next goes on: at
    /// whichever of its deletes that was.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_look_cut_short_as_it_goes_past_a_version_leaves_the_next_nothing_to_undo() {
        for change in [Change::Merge, Change::Drop, Change::Gather] {
            for (two, stays, oldest) in [(false, 4, 3), (false, 3, 5), (true, 5, 3), (true, 4, 6), (true, 3, 6)] {
                let case = format!("{change:?}, the fifth too: {two}, the metadata of version {stays} is not deleted");
                let mut lost = fourth_by(change, true, 5).await;
                if two {
                    the_fifth_changes_no_file(&lost).await;
                }
                clock_past(&lost.other);
                lost.other.expire(now_ms()).await.unwrap();
                clock_past(&lost.other);
                versions(&lost.store).await.unwrap();
                // The aggregates stay here, which the metadata itself names;
                // of the rest, what a later version names goes in its turn.
                let mut named = names_of(&lost.store, 4).await;
                for version in 6..=lost.other.version() {
                    named = named.difference(&names_of(&lost.store, version).await).cloned().collect();
                }
                let list = version_refs(&lost.store, Shape::Otel, 4, true).await.unwrap().unwrap().manifest_list.unwrap();
                named.remove(&list);
                for name in [list, "metadata/v4.files.json.zst".to_string()] {
                    lost.asked.inner.delete(&StorePath::from(name)).await.unwrap();
                }
                let metadata = lost.store.pointer.as_ref().unwrap().file(stays).unwrap();
                lost.asked.says.lock().unwrap().insert(metadata, "not deleted");
                let keep = crate::upkeep::UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after: None, retention: None, anothers: false };
                let mut report = crate::upkeep::Report::default();
                let err = crate::upkeep::run(&lost.store, Shape::Otel, &keep, false, &mut report).await.unwrap_err();
                assert!(format!("{err:#}").contains(&format!("version {stays} of ")), "{case}: {err:#}");
                assert_eq!(versions(&lost.store).await.unwrap()[0], oldest, "{case}");
                lost.asked.says.lock().unwrap().clear();

                let mut report = crate::upkeep::Report::default();
                crate::upkeep::run(&lost.store, Shape::Otel, &keep, false, &mut report).await.unwrap();
                let newest = lost.other.version();
                assert_eq!(versions(&lost.store).await.unwrap(), [newest], "{case}");
                assert_eq!(lost.wrong().await, Vec::<String>::new(), "{case}");
                let there: BTreeSet<String> = lost.asked.names().await.into_iter().collect();
                assert!(named.is_subset(&there), "{case}: {named:?}, {there:?}");
                assert_eq!((lost.upkept().await, not_the_newests(&lost.store, &lost.asked).await), Default::default(), "{case}");
            }
        }
    }

    /// In a table kept by its own directory no writer took such a list away:
    /// its commit is known by its version for as long as that is there. One
    /// whose list is gone is damaged in some other way, and upkeep stops at
    /// it with nothing deleted from there on.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upkeep_does_not_go_past_a_version_without_a_list_where_there_is_no_catalog() {
        for change in [Change::Merge, Change::Drop, Change::Gather] {
            let mut lost = fourth_by(change, false, 5).await;
            clock_past(&lost.other);
            lost.other.expire(now_ms()).await.unwrap();
            take_its_list(&lost.store, &lost.asked, 4, true).await;
            for retired in [2, 0] {
                let (report, done) = look(&mut lost.other, Duration::ZERO, Some(Duration::ZERO)).await;
                assert!(format!("{:#}", done.unwrap_err()).contains("version 4 of "), "{change:?}");
                assert_eq!((report.versions_retired, report.versions_without_a_list, versions(&lost.store).await.unwrap()[0]), (retired, 0, 3), "{change:?}");
            }
        }
    }

    /// Another keeper that is taking the version out of the store at the same
    /// time deletes its manifest list before its metadata: that is not a
    /// version to go past, and the look ends with nothing more deleted.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upkeep_leaves_a_version_without_a_list_to_another_keeper_that_is_taking_it_away() {
        let mut lost = fourth_by(Change::Merge, true, 5).await;
        clock_past(&lost.other);
        lost.other.expire(now_ms()).await.unwrap();
        clock_past(&lost.other);
        take_its_list(&lost.store, &lost.asked, 4, true).await;
        let keep = crate::upkeep::UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after: None, retention: None, anothers: false };
        let mut report = crate::upkeep::Report::default();
        let metadata = StorePath::from(lost.store.pointer.as_ref().unwrap().file(4).unwrap());
        let another = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            lost.asked.inner.delete(&metadata).await.unwrap();
        };
        let (done, ()) = tokio::join!(crate::upkeep::run(&lost.store, Shape::Otel, &keep, false, &mut report), another);
        done.unwrap();
        assert_eq!((report.versions_retired, report.versions_without_a_list), (2, 0));
    }

    /// One table in a catalog by chance: commits of every kind, versions
    /// whose lists a writer of an earlier release took away, and looks of
    /// upkeep that keep versions from anywhere on. What was done, what of it
    /// came to pass, and what is wrong.
    async fn lists_gone_by_chance(seed: u64) -> (Vec<String>, BTreeMap<&'static str, usize>, Vec<String>) {
        let (asked, place) = a_place(true);
        let store = place();
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut draw = move |of: usize| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            ((state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16) % of as u64) as usize
        };
        for _ in 0..4 {
            draw(2);
        }
        let mut table = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
        let (mut said, mut came, mut wrong): (Vec<String>, BTreeMap<&str, usize>, Vec<String>) = Default::default();
        // The commits of rows whose rows each file holds, and how many times
        // those of each commit are to be there.
        let (mut holds, mut times): (BTreeMap<String, Vec<String>>, BTreeMap<String, usize>) = Default::default();
        // What each version named whose list is gone, and those of them that
        // put rows in.
        let (mut gone, mut rows_gone): (BTreeMap<u64, BTreeSet<String>>, BTreeSet<u64>) = Default::default();
        let base = |path: &str| path.rsplit('/').next().unwrap().trim_end_matches(".parquet").to_string();
        for round in 0..45 {
            // No version is dated ahead of the clock, nor then of the files
            // of the next: the look for files no version names goes by that.
            std::thread::sleep(Duration::from_millis((table.state.i64_field("last-updated-ms") - now_ms()).max(0) as u64 + 1 + draw(2) as u64));
            let what = ["rows", "rows", "rows", "rows", "merge", "merge", "merge", "fold", "drop", "gather", "a list goes", "a list goes", "a list goes", "rows again", "upkeep", "upkeep", "upkeep"][draw(17)];
            let version = table.version();
            match what {
                "rows" => {
                    let name = format!("c{}", holds.len());
                    let tens = 1 + draw(3) as u64;
                    let log = format!("{}|0/1:{round}", now_ms());
                    table.append_logged(&[there(&store, &name, tens).await], Some(&delta(tens, "api")), (draw(2) == 0).then_some(("one", log.as_str()))).await.unwrap();
                    times.insert(name.clone(), 1);
                    holds.insert(name.clone(), vec![name]);
                }
                "merge" | "fold" | "drop" | "gather" => {
                    let groups = table.list_files().await.unwrap();
                    let all: Vec<_> = table.manifests().to_vec().into_iter().zip(groups).filter(|(_, files)| !files.is_empty()).map(|(manifest, files)| (manifest, files.as_ref().clone())).collect();
                    if all.is_empty() {
                        continue;
                    }
                    let (from, most) = (draw(all.len()), if what == "drop" { 1 } else { 1 + draw(4) });
                    let taken: Vec<_> = all.into_iter().skip(from).take(most).collect();
                    let files: Vec<&LiveFile> = taken.iter().flat_map(|(_, files)| files).collect();
                    let of: Vec<String> = files.iter().flat_map(|file| holds[&base(&file.path)].clone()).collect();
                    match what {
                        "drop" => {
                            table.drop_files(&taken).await.unwrap();
                            of.iter().for_each(|name| *times.get_mut(name).unwrap() -= 1);
                        }
                        "gather" => {
                            let sources: Vec<ManifestRef> = taken.iter().map(|(manifest, _)| manifest.clone()).collect();
                            table.regather(&sources, 10, &|_| false).await.unwrap();
                        }
                        // One file in their place, or two that share their rows.
                        _ => {
                            let tens = files.iter().map(|file| file.rows).sum::<u64>() / 10;
                            let parts = if what == "fold" && tens > 1 { vec![1, tens - 1] } else { vec![tens] };
                            let mut puts = Vec::new();
                            for (n, tens) in parts.iter().enumerate() {
                                let name = format!("c{}", holds.len());
                                puts.push(DataFile { rows: 10 * tens, ..there(&store, &name, 3).await });
                                holds.insert(name, if n == 0 { of.clone() } else { Vec::new() });
                            }
                            table.replace(&taken, &puts).await.unwrap();
                        }
                    }
                }
                // Of a version that is not the newest, nor of a snapshot
                // that still is; and of others of that snapshot with it.
                "a list goes" | "rows again" => {
                    let there = versions(&store).await.unwrap();
                    let mut all = Vec::new();
                    for version in there.iter().filter(|version| !gone.contains_key(version)) {
                        all.push(version_refs(&store, Shape::Otel, *version, true).await.unwrap().unwrap());
                    }
                    let now = all.last().unwrap().snapshot_id;
                    let mut taken: Vec<&VersionRefs> = all.iter().filter(|refs| refs.snapshot_id != now && refs.manifest_list.is_some() && refs.exchanged == (what == "a list goes")).collect();
                    if what == "rows again" {
                        // Rows whose file has left the table since: their
                        // writer puts it in once more. In few of the tables,
                        // since upkeep stops there from then on.
                        let named = names_of(&store, table.version()).await;
                        taken.retain(|refs| (seed + round) % 4 == 0 && refs.objects.keys().any(|name| name.starts_with("data/") && !named.contains(name)));
                    }
                    if taken.is_empty() {
                        continue;
                    }
                    let list = taken[draw(taken.len())].manifest_list.clone().unwrap();
                    let its: Vec<u64> = all.iter().filter(|refs| refs.manifest_list.as_ref() == Some(&list)).map(|refs| refs.version).collect();
                    if what == "rows again" {
                        // The file that its commit added, which the version
                        // right before it does not name. Where that one has
                        // left, this is the oldest. Upkeep takes the oldest
                        // away like any other, rows or not, since a look
                        // that was cut short leaves a sound table so: what
                        // was put in again could go with it, as it always
                        // could, and none is drawn.
                        let before: BTreeSet<String> = match all.iter().find(|refs| refs.version + 1 == its[0]) {
                            Some(refs) => names_of(&store, refs.version).await,
                            None => continue,
                        };
                        let named = names_of(&store, table.version()).await;
                        let added: Vec<String> = names_of(&store, its[0]).await.into_iter().filter(|name| name.starts_with("data/") && !before.contains(name) && !named.contains(name)).collect();
                        let [added] = &added[..] else { continue };
                        let rows = all.iter().find(|refs| refs.version == its[0]).unwrap().added_rows;
                        table.append(&[DataFile { path: store.url_for(added), rows, ..file(rows / 10) }], None).await.unwrap();
                        holds[&base(added)].iter().for_each(|name| *times.get_mut(name).unwrap() += 1);
                        rows_gone.extend(&its);
                    }
                    let files_too = draw(4) > 0;
                    for (n, version) in its.iter().enumerate() {
                        let named = match n {
                            0 => take_its_list(&store, &asked, *version, files_too).await,
                            _ => gone[&its[0]].clone(),
                        };
                        if files_too {
                            let _ = asked.inner.delete(&store.key(&format!("metadata/v{version}.files.json.zst"))).await;
                        }
                        gone.insert(*version, named);
                    }
                    *came.entry(if files_too { "a list gone" } else { "a list gone and not that of the files" }).or_default() += 1;
                    said.push(format!("{what}: {its:?}, its list of files too: {files_too}"));
                    continue;
                }
                _ => {
                    let from = versions(&store).await.unwrap();
                    let kept = version_refs(&store, Shape::Otel, from[draw(from.len())], false).await.unwrap().unwrap().written_ms;
                    let kept = Duration::from_millis((now_ms() - kept).max(0) as u64 + draw(15) as u64);
                    clock_past(&table);
                    table.expire(now_ms() - kept.as_millis() as i64).await.unwrap();
                    clock_past(&table);
                    let from = versions(&store).await.unwrap();
                    let mut names: BTreeMap<u64, BTreeSet<String>> = BTreeMap::new();
                    for version in &from {
                        if !gone.contains_key(version) {
                            names.insert(*version, names_of(&store, *version).await);
                        }
                    }
                    let (orphans_after, dry_run) = ([None, None, Some(Duration::ZERO)][draw(3)], draw(5) == 0);
                    let cfg = crate::upkeep::UpkeepConfig { keep: kept, interval: Duration::ZERO, orphans_after, retention: None, anothers: false };
                    let there: BTreeSet<String> = asked.names().await.into_iter().collect();
                    let mut report = crate::upkeep::Report::default();
                    let done = crate::upkeep::run(&store, Shape::Otel, &cfg, dry_run, &mut report).await;
                    let after: BTreeSet<String> = asked.names().await.into_iter().collect();
                    let left = versions(&store).await.unwrap();
                    said.push(format!("upkeep of {from:?}, dry: {dry_run}, {orphans_after:?}: leaves {left:?}, {}", done.as_ref().map_or_else(|err| format!("{err:#}"), |()| "well".to_string())));
                    let mut bad = |what: String| wrong.push(format!("round {round}: {what}"));
                    match &done {
                        Ok(()) => {}
                        Err(err) if rows_gone.iter().any(|version| left.first() < Some(version) && format!("{err:#}").starts_with(&format!("version {version} of "))) => *came.entry("stopped at rows").or_default() += 1,
                        // The look for files no version names goes by the
                        // oldest version too, and is not made while that has
                        // no list: until its time has come.
                        Err(err) if orphans_after.is_some() && gone.contains_key(&left[0]) && format!("{err:#}").starts_with(&format!("version {} of ", left[0])) => {}
                        Err(err) => bad(format!("{err:#}")),
                    }
                    if dry_run {
                        if after != there {
                            bad("a dry run changed the store".to_string());
                        }
                        continue;
                    }
                    if left != (left[0]..=table.version()).collect::<Vec<u64>>() {
                        bad("the versions left are not in a row".to_string());
                    }
                    for (version, names) in names.iter().filter(|(version, _)| **version >= left[0]) {
                        for name in names.difference(&after) {
                            bad(format!("version {version} is kept, and {name} is gone, which it names"));
                        }
                    }
                    // Of a version that was gone past, not of the one the
                    // look began at, which goes as it always did.
                    let past: Vec<u64> = from[1..].iter().copied().filter(|version| *version < left[0] && gone.contains_key(version)).collect();
                    if report.versions_without_a_list != past.len() as u64 {
                        bad(format!("{} versions without a list are said, and {past:?} were gone past", report.versions_without_a_list));
                    }
                    if past.windows(2).any(|two| two[0] + 1 == two[1]) {
                        *came.entry("two side by side").or_default() += 1;
                    }
                    if orphans_after.is_none() {
                        for version in &past {
                            *came.entry("gone past, and nothing it alone named with it").or_default() += 1;
                            let later: BTreeSet<&String> = names.range(version..).flat_map(|(_, names)| names).collect();
                            for name in gone[version].iter().filter(|name| there.contains(*name) && !later.contains(name) && !after.contains(*name)) {
                                bad(format!("version {version} was gone past, and {name} is gone, which it alone named"));
                            }
                        }
                    }
                    if !past.is_empty() && left.len() > 1 {
                        *came.entry("gone past, and later ones kept").or_default() += 1;
                    }
                    continue;
                }
            }
            said.push(format!("{what}: version {version} to {}", table.version()));
        }
        // Every row is there as many times as it was put in and not dropped.
        let newest = read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
        let mut found: BTreeMap<String, usize> = times.keys().map(|name| (name.clone(), 0)).collect();
        for name in newest.files.iter().flat_map(|file| &holds[&base(&file.path)]) {
            *found.get_mut(name).unwrap() += 1;
        }
        if found != times {
            wrong.push(format!("the rows of the commits are in the table {found:?} times, and are to be {times:?}"));
        }
        if rows_gone.is_empty() {
            let mut end = Lost { store: place(), asked: asked.clone(), other: table, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds: newest.files.iter().map(|file| (base(&file.path), file.rows)).collect() };
            wrong.extend(end.upkept().await);
            wrong.extend(not_the_newests(&store, &asked).await.into_iter().map(|name| format!("{name} is left at the end")));
        }
        (said, came, wrong)
    }

    /// Whatever commits, versions without their lists and looks of upkeep
    /// come one after another, no look deletes what a version it keeps names,
    /// or what a version it goes past alone named; it stops nowhere but at
    /// rows that were put in again; and in the end nothing is left that no
    /// version names. Other schedules than these are tried where
    /// `SIGLAKE_TEST_SEEDS` names them.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn upkeep_that_goes_past_versions_by_chance_deletes_nothing_that_is_named() {
        let mut came: BTreeMap<&str, usize> = BTreeMap::new();
        let asked = std::env::var("SIGLAKE_TEST_SEEDS").ok().map(|seeds| {
            let (from, to) = seeds.split_once("..").expect("two numbers");
            from.parse::<u64>().unwrap()..to.parse::<u64>().unwrap()
        });
        for seed in asked.clone().unwrap_or(0..150) {
            let (said, also, wrong) = lists_gone_by_chance(seed).await;
            assert!(wrong.is_empty(), "seed {seed}:\n{}\nwrong:\n{}", said.join("\n"), wrong.join("\n"));
            for (what, times) in also {
                *came.entry(what).or_default() += times;
            }
        }
        eprintln!("{came:?}");
        assert!(asked.is_some() || came.len() == 6 && came.values().all(|&times| times >= 10), "{came:?}");
    }

    /// What a look of upkeep asks of the store on a table that has every
    /// list it names, which is what it asked before it went past any that
    /// has not: of a table in a catalog and of one by its own directory,
    /// where nothing is due, where all is, and with the look for files no
    /// version names. In a catalog a look asks two things besides: for the
    /// metadata of the version named and for the list under the fixed name,
    /// which says whether a later one was made.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_look_of_upkeep_over_a_table_with_its_lists_asks_for_nothing_more() {
        let mut all = Vec::new();
        for in_catalog in [true, false] {
            let (asked, place) = a_place(in_catalog);
            let mut table = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
            for n in 1..=3 {
                table.append(&[there(&place(), &format!("f{n}"), n).await], Some(&delta(n, "api"))).await.unwrap();
            }
            merge_in_one(&mut table, 0, 2, "merged", 30).await;
            let gathered = table.manifests()[..2].to_vec();
            table.regather(&gathered, 10, &|_| false).await.unwrap().unwrap();
            table.append(&[there(&place(), "f4", 4).await], Some(&delta(4, "api"))).await.unwrap();
            merge_in_one(&mut table, 1, 1, "last", 40).await;
            for (what, kept, orphans_after) in [("nothing is due", 3600, None), ("all is due", 0, None), ("nothing is left", 0, None), ("files no version names", 0, Some(Duration::ZERO))] {
                let kept = Duration::from_secs(kept);
                table.refresh().await.unwrap();
                clock_past(&table);
                table.expire(now_ms() - kept.as_millis() as i64).await.unwrap();
                clock_past(&table);
                forget_gathered(table.store(), &HashSet::new());
                let keep = crate::upkeep::UpkeepConfig { keep: kept, interval: Duration::ZERO, orphans_after, retention: None, anothers: false };
                let mut report = crate::upkeep::Report::default();
                asked.said();
                let before = asked.requests.load(Relaxed);
                crate::upkeep::run(table.store(), Shape::Otel, &keep, false, &mut report).await.unwrap();
                let requests = asked.requests.load(Relaxed) - before;
                let mut of_versions: BTreeMap<String, u64> = BTreeMap::new();
                for said in asked.said() {
                    *of_versions.entry(said.split(' ').next().unwrap().to_string()).or_default() += 1;
                }
                all.push((in_catalog, what, report.versions_retired, requests, of_versions.into_iter().map(|(what, times)| format!("{times} {what}")).collect::<Vec<_>>().join(", ")));
            }
        }
        let all: Vec<(bool, &str, u64, u64, &str)> = all.iter().map(|(in_catalog, what, retired, requests, of)| (*in_catalog, *what, *retired, *requests, of.as_str())).collect();
        assert_eq!(all, [
            (true, "nothing is due", 0, 9, "6 get, 1 list"),
            (true, "all is due", 8, 52, "8 delete, 15 get, 4 list"),
            (true, "nothing is left", 0, 4, "2 get, 1 list"),
            (true, "files no version names", 0, 14, "5 get, 5 list"),
            (false, "nothing is due", 0, 6, "3 get, 1 list"),
            (false, "all is due", 8, 49, "8 delete, 11 get, 4 list"),
            (false, "nothing is left", 0, 2, "1 list"),
            (false, "files no version names", 0, 12, "2 get, 5 list"),
        ]);
    }

    /// What a writer whose answer was lost is told, for each kind of commit,
    /// all of which are in the table. It is told that its commit is made
    /// where the newest version names its snapshot, bears its log's record,
    /// or has a manifest that it put there, and else where the logs of the
    /// versions since name the one that its try made, whether each names
    /// twenty before it or, with old ones kept for no time, one. Where upkeep
    /// has retired those it is told that this is not known, counted, and
    /// nothing it stored goes. So too without a catalog. And the table holds
    /// it once, whatever its writer is told: one that made it again would
    /// say that it is made as well.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_writer_whose_answer_was_lost_is_told_that_its_commit_is_made_or_that_it_is_not_known() {
        use Change::*;
        const ALL: u64 = KEEP_SNAPSHOTS as u64;
        let mut wrong = Vec::new();
        for (change, in_catalog, newer, keep, known) in [
            (Rows, true, 0, None, true),
            (Rows, true, 1, None, true),
            (RowsMerged, true, ALL - 1, None, true),
            (Drop, true, ALL - 1, None, true),
            (Rows, true, ALL, None, true),
            (LoggedRows, true, ALL, None, true),
            (Merge, true, ALL, None, true),
            (Gather, true, ALL, None, true),
            (Drop, true, ALL, None, true),
            (Drop, true, ALL, Some(Duration::ZERO), true),
            (Drop, true, 3, Some(Duration::ZERO), true),
            (RowsMerged, true, ALL, None, true),
            (RowsMerged, true, 3 * ALL, None, true),
            (LoggedRowsMerged, true, ALL, None, true),
            (LoggedRowsMergedAndRetired, true, ALL, None, true),
            (MergeMerged, true, ALL, None, true),
            (GatherMerged, true, ALL, None, true),
            (Rows, true, ALL, Some(Duration::ZERO), true),
            (Merge, true, ALL, Some(Duration::ZERO), true),
            (RowsRetired, true, ALL, None, true),
            (RowsMergedAndRetired, true, ALL, None, false),
            (RowsRetiredAndMerged, true, ALL, None, false),
            (RowsMerged, false, ALL, None, true),
            (LoggedRowsMerged, false, ALL, None, true),
            (LoggedRowsMergedAndRetired, false, ALL, None, true),
            (RowsMergedAndRetired, false, ALL, None, false),
            (RowsRetiredAndMerged, false, ALL, None, false),
        ] {
            let before = in_doubt();
            let lost = answer_lost(change, in_catalog, newer, keep).await;
            let counted = in_doubt();
            let rows = if matches!(change, Drop) { 0 } else { 30 };
            // Other tests of this process count too.
            let counts = known || counted[0] > before[0] && counted[1] >= before[1] + rows;
            if (lost.made, lost.in_doubt, counts, lost.left.is_empty()) != (known, !known, true, true) {
                wrong.push(format!("{change:?}, in a catalog {in_catalog}, {newer} versions later, old ones kept for {keep:?}: {}, counted {before:?} and {counted:?}, gone from the store {:?}", lost.told, lost.left));
            }
            wrong.extend(lost.wrong().await.into_iter().map(|said| format!("{change:?}, in a catalog {in_catalog}, {newer} versions later, old ones kept for {keep:?}: {said}")));
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// A commit whose every try was answered was not made where none of the
    /// answers says so, and is made again: nothing else is asked for. Not
    /// the newest version, which more than a hundred snapshots later, or few
    /// where old ones are kept for no time, no longer tells; and not the
    /// versions since, which upkeep may have retired. Another writer is that
    /// far ahead of any handle that has said nothing for a while.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_commit_that_lost_its_turn_with_every_try_answered_is_made_again_however_late() {
        for (in_catalog, newer, keep) in [(true, KEEP_SNAPSHOTS as u64 + 1, None), (true, 3, Some(Duration::ZERO)), (false, KEEP_SNAPSHOTS as u64 + 1, None), (false, 3, Some(Duration::ZERO))] {
            for change in ["rows", "a merge", "a drop"] {
                let case = format!("{change}, in a catalog {in_catalog}, {newer} versions later");
                let (store, asked) = Asked::over();
                let catalog = in_catalog.then(crate::catalog::Catalog::memory);
                let place = || match &catalog {
                    Some(catalog) => store.clone().in_catalog(catalog.clone(), crate::catalog::TableName { namespace: "tests".to_string(), table: "late".to_string() }),
                    None => store.clone(),
                };
                let mut writer = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
                for n in 1..=2 {
                    writer.append(&[there(&store, &format!("f{n}"), n).await], Some(&delta(n, "api"))).await.unwrap();
                }
                let first = first_two(&mut writer).await;
                let mut other = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
                other.keep_snapshots_for(keep);
                let mut holds: BTreeMap<String, u64> = [("f1".to_string(), 10), ("f2".to_string(), 20)].into();
                for n in 1..=newer {
                    other.append(&[there(&store, &format!("newer{n}"), n).await], Some(&delta(n, "web"))).await.unwrap();
                    holds.insert(format!("newer{n}"), 10 * n);
                }
                if keep.is_some() {
                    let (report, done) = look(&mut other, Duration::ZERO, None).await;
                    done.unwrap();
                    assert_eq!(report.versions_retired, other.version() - 1, "{case}");
                }
                let outcome = match change {
                    "rows" => {
                        holds.insert("f3".to_string(), 30);
                        writer.append(&[there(&store, "f3", 3).await], Some(&delta(3, "api"))).await
                    }
                    "a merge" => {
                        holds.retain(|name, _| name != "f1" && name != "f2");
                        holds.insert("merged".to_string(), 30);
                        writer.replace(&first, &[there(&store, "merged", 3).await]).await
                    }
                    _ => {
                        holds.retain(|name, _| name != "f1" && name != "f2");
                        writer.drop_files(&first).await
                    }
                };
                let outcome = outcome.unwrap_or_else(|err| panic!("{case}: {err:#}"));
                assert_eq!((outcome.version, outcome.conflicts), (other.version() + 1, 1), "{case}");
                let mut end = Lost { store: place(), asked, other, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds };
                assert_eq!((end.wrong().await, end.upkept().await), Default::default(), "{case}");
            }
        }
    }

    /// A try that never came to the catalog is made again, whatever others
    /// have committed meanwhile: the newest version says so up to a hundred
    /// versions later, and for a change that takes files out for as long as
    /// they are in the table, and after that the logs of the versions since.
    /// Without a catalog those are not asked, and past a hundred versions
    /// rows without a log are not put in again.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_try_that_never_came_to_the_catalog_is_made_again() {
        use Change::*;
        const ALL: u64 = KEEP_SNAPSHOTS as u64;
        for (in_catalog, newer) in [(true, 0), (true, 1), (true, ALL), (true, ALL + 1), (true, 2 * ALL), (false, 0), (false, 1), (false, ALL), (false, ALL + 1)] {
            for change in [Rows, LoggedRows, Merge, Drop, Gather] {
                let mut lost = answers_lost(&[Fate::NotDone], change, in_catalog, newer, None).await;
                let case = format!("{change:?}, in a catalog {in_catalog}, {newer} versions later: {}", lost.told);
                let known = in_catalog || newer <= ALL || !matches!(change, Rows);
                assert_eq!((lost.made, lost.in_doubt), (known, !known), "{case}");
                assert_eq!(lost.told.ends_with("after 1 conflicts"), known && newer > 0, "{case}");
                if !known {
                    lost.holds.remove("f3");
                }
                assert_eq!(lost.wrong().await, Vec::<String>::new(), "{case}");
                assert_eq!(lost.upkept().await, Vec::<String>::new(), "{case}");
            }
        }
    }

    /// The first commit of a table is made on no snapshot, and so says each
    /// version that no longer names all since: that one names no snapshot
    /// before its oldest does not make that the table's first. The rows of a
    /// first commit whose answer was lost are in the table once, where
    /// another has merged them and a hundred versions have followed, and so
    /// where it was never made.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_rows_of_a_tables_first_commit_are_in_it_once_when_its_answer_is_lost() {
        for fate in [Fate::Done, Fate::NotDone] {
            let (store, asked) = Asked::over();
            let catalog = crate::catalog::Catalog::memory();
            let place = || store.clone().in_catalog(catalog.clone(), crate::catalog::TableName { namespace: "tests".to_string(), table: "first".to_string() });
            let mut writer = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
            let mut other = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
            let answer = catalog.lose_an_answer(fate);
            let mut holds: BTreeMap<String, u64> = (1..=KEEP_SNAPSHOTS as u64 + 1).map(|n| (format!("newer{n}"), 10 * n)).collect();
            holds.insert(if fate == Fate::Done { "merged" } else { "f1" }.to_string(), 10);
            let files = [there(&store, "f1", 1).await];
            let meanwhile = async {
                answer.done().await;
                if fate == Fate::Done {
                    merge_in_one(&mut other, 0, 1, "merged", 10).await;
                }
                for n in 1..=KEEP_SNAPSHOTS as u64 + 1 {
                    other.append(&[there(&store, &format!("newer{n}"), n).await], Some(&delta(n, "web"))).await.unwrap();
                }
                answer.over();
            };
            let counted = delta(1, "api");
            let (told, ()) = tokio::join!(writer.append(&files, Some(&counted)), meanwhile);
            assert_eq!(told.unwrap().conflicts, u32::from(fate == Fate::NotDone), "{fate:?}");
            let mut end = Lost { store: place(), asked, other, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds };
            assert_eq!((end.wrong().await, end.upkept().await), Default::default(), "{fate:?}");
        }
    }

    /// Rows that came late are listed apart from the others of their commit,
    /// and another may merge the ones and not the others. Any manifest of
    /// the commit that is in the table says that it was made, once upkeep
    /// has retired every version that could: the rows are there once.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_commit_of_several_manifests_is_known_by_any_of_them() {
        for merged in [0, 1] {
            let (store, asked) = Asked::over();
            let catalog = crate::catalog::Catalog::memory();
            let place = || store.clone().in_catalog(catalog.clone(), crate::catalog::TableName { namespace: "tests".to_string(), table: "several".to_string() });
            let mut writer = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
            let mut other = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
            let files = [there(&store, "f1", 1).await, there(&store, "late-f2", 2).await];
            let answer = catalog.lose_an_answer(Fate::Done);
            let meanwhile = async {
                answer.done().await;
                other.refresh().await.unwrap();
                assert_eq!(other.manifests().len(), 2);
                merge_in_one(&mut other, merged, 1, "merged", 10 * (merged as u64 + 1)).await;
                for n in 1..=3 {
                    other.append(&[there(&store, &format!("newer{n}"), n).await], None).await.unwrap();
                }
                let (report, done) = look(&mut other, Duration::ZERO, None).await;
                done.unwrap();
                assert_eq!(report.versions_retired, other.version() - 1);
                answer.over();
            };
            let (told, ()) = tokio::join!(writer.append(&files, None), meanwhile);
            assert_eq!(told.unwrap_or_else(|err| panic!("{merged}: {err:#}")).conflicts, 0);
            assert_eq!(writer.list_files().await.unwrap().iter().map(|files| files.len()).sum::<usize>(), 5);
            assert_eq!(asked.names().await.iter().filter(|name| crate::catalog::version_of(name).is_some()).count(), 1);
        }
    }

    /// The tries that were not answered are those at one version of the
    /// table. Once another's has taken that place and the commit is made on
    /// a later one, they are settled: where every answer to the tries there
    /// comes, the commit was not made there, however far the table has gone
    /// on meanwhile and whatever upkeep has retired. Rows are put in then,
    /// and a merge whose sources another has taken is told that they are.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_answer_lost_at_one_version_leaves_no_doubt_at_the_next() {
        const NEWER: u64 = KEEP_SNAPSHOTS as u64 + 2;
        for rows in [true, false] {
            let (store, asked) = Asked::over();
            let catalog = crate::catalog::Catalog::memory();
            let place = || store.clone().in_catalog(catalog.clone(), crate::catalog::TableName { namespace: "tests".to_string(), table: "settled".to_string() });
            let mut writer = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
            for n in 1..=2 {
                writer.append(&[there(&store, &format!("f{n}"), n).await], Some(&delta(n, "api"))).await.unwrap();
            }
            let first = first_two(&mut writer).await;
            let mut other = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
            let (files, counted) = ([there(&store, "f3", 3).await], delta(3, "api"));
            let newer = async |other: &mut Table, n: u64| {
                other.append(&[there(&store, &format!("newer{n}"), n).await], Some(&delta(n, "web"))).await.unwrap();
            };
            let lost = catalog.lose_an_answer(Fate::NotDone);
            let commit = async {
                match rows {
                    true => writer.append(&files, Some(&counted)).await,
                    false => writer.replace(&first, &files).await,
                }
            };
            let meanwhile = async {
                lost.done().await;
                newer(&mut other, 1).await;
                // Not answered is the question that comes before the swap at
                // the next version: two are asked before it, that of the
                // try made again and that of where the newest version is.
                // And first, where no rows are added, whether the version
                // that the list of files is of has been left.
                let asks = catalog.lose_an_answer(Fate::NotAsked(2 + u32::from(!rows)));
                lost.over();
                asks.done().await;
                merge_in_one(&mut other, 0, 2, "both", 30).await;
                for n in 2..=NEWER {
                    newer(&mut other, n).await;
                }
                let (report, done) = look(&mut other, Duration::ZERO, None).await;
                done.unwrap();
                assert_eq!(report.versions_retired, other.version() - 1);
                asks.over();
            };
            let (told, ()) = tokio::join!(commit, meanwhile);
            let mut holds: BTreeMap<String, u64> = (1..=NEWER).map(|n| (format!("newer{n}"), 10 * n)).chain([("both".to_string(), 30)]).collect();
            match told {
                Ok(outcome) if rows => {
                    assert_eq!(outcome.conflicts, 2);
                    holds.insert("f3".to_string(), 30);
                }
                Err(err) if !rows => assert!(err.is::<Taken>(), "{err:#}"),
                told => panic!("rows {rows}: {told:?}"),
            }
            let mut end = Lost { store: place(), asked, other, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds };
            assert_eq!((end.wrong().await, end.upkept().await), Default::default(), "rows {rows}");
        }
    }

    /// A place for a table of a test's own, in a catalog or by its own
    /// directory, and the same again for each who opens it.
    fn a_place(in_catalog: bool) -> (Arc<Asked>, impl Fn() -> Store) {
        let (store, asked) = Asked::over();
        let catalog = in_catalog.then(crate::catalog::Catalog::memory);
        let place = move || match &catalog {
            Some(catalog) => store.clone().in_catalog(catalog.clone(), crate::catalog::TableName { namespace: "tests".to_string(), table: "own".to_string() }),
            None => store.clone(),
        };
        (asked, place)
    }

    /// The next commit tried there has its answer lost.
    fn loses_the_next(asked: &Asked, store: &Store, fate: Fate) -> Arc<crate::catalog::LostAnswer> {
        match &store.pointer {
            Some(pointer) => pointer.catalog.lose_an_answer(fate),
            None => {
                let answer = Arc::new(crate::catalog::LostAnswer::of(fate));
                *asked.lost.lock().unwrap() = Some(answer.clone());
                answer
            }
        }
    }

    /// A server that was killed had a commit on its way, and it is made after
    /// the next one has asked the table what of the log it holds. That one
    /// makes no commit of rows on a version that bears the record of it,
    /// whichever of its commits or looks has met that version first: its
    /// rows may be the same. It fails, takes away what it stored for its
    /// tries, and the start after it finds the record and goes on. So it is
    /// whether the table bore a record before or none.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn no_rows_are_put_in_a_version_that_bears_another_record_of_their_log() {
        // The times of the records are in the order they were written in.
        let begun = now_ms() - 60_000;
        let record = |ids: &str| format!("{}|0/1:{ids}", begun + 1000 * ["1", "2", "2,3", "3"].iter().position(|of| *of == ids).unwrap() as i64);
        for in_catalog in [true, false] {
            for before in [None, Some(record("1"))] {
                for met in ["by the commit itself", "after an answer was lost", "by a look", "by a merge", "by a drop", "by a gathering", "by an expiry"] {
                    let case = format!("met {met}, in a catalog {in_catalog}, a record before: {}", before.is_some());
                    let (asked, place) = a_place(in_catalog);
                    let mut killed = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
                    for n in 1..=2 {
                        let log = before.as_ref().map(|record| ("one", record.as_str()));
                        killed.append_logged(&[there(&place(), &format!("f{n}"), n).await], Some(&delta(n, "api")), log).await.unwrap();
                    }
                    let mut server = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
                    assert_eq!(server.commits_log("one"), before, "{case}");
                    let first = first_two(&mut server).await;
                    let mut holds: BTreeMap<String, u64> = [("f1", 10), ("f2", 20), ("f3", 30)].map(|(name, rows)| (name.to_string(), rows)).into();
                    let (late, mine) = (record("2"), record("2,3"));
                    let (landed, again) = (there(&place(), "f3", 3).await, there(&place(), "f3-again", 3).await);
                    let told = if met == "after an answer was lost" {
                        let answer = loses_the_next(&asked, &place(), Fate::NotDone);
                        let (files, counted) = ([again], delta(3, "api"));
                        let lands = async {
                            tokio::time::timeout(Duration::from_secs(60), answer.done()).await.unwrap_or_else(|_| panic!("{case}: no commit was sent"));
                            killed.append_logged(&[landed], Some(&delta(3, "api")), Some(("one", &late))).await.unwrap();
                            answer.over();
                        };
                        tokio::join!(server.append_logged(&files, Some(&counted), Some(("one", &mine))), lands).0
                    } else {
                        killed.append_logged(&[landed], Some(&delta(3, "api")), Some(("one", &late))).await.unwrap();
                        match met {
                            "by a look" => assert!(server.refresh().await.unwrap()),
                            "by a merge" => {
                                server.replace(&first, &[there(&place(), "merged", 3).await]).await.unwrap();
                                holds = [("merged", 30), ("f3", 30)].map(|(name, rows)| (name.to_string(), rows)).into();
                            }
                            "by a drop" => {
                                server.drop_files(&first).await.unwrap();
                                holds = [("f3".to_string(), 30)].into();
                            }
                            "by a gathering" => drop(server.regather(&[first[0].0.clone(), first[1].0.clone()], 10, &|_| false).await.unwrap().unwrap()),
                            "by an expiry" => {
                                clock_past(&server);
                                assert!(server.expire(now_ms()).await.unwrap().is_some());
                            }
                            _ => {}
                        }
                        let there = asked.names().await;
                        let told = server.append_logged(&[again], Some(&delta(3, "api")), Some(("one", &mine))).await;
                        // What is left in the store for upkeep is the
                        // manifest of the commit, which its tries shared.
                        let since: Vec<String> = asked.names().await.into_iter().filter(|name| !there.contains(name)).collect();
                        assert!(since.len() == 1 && since[0].ends_with("-m0.avro"), "{case}: {since:?}");
                        told
                    };
                    let err = told.map(|outcome| outcome.version).expect_err(&case);
                    let said = format!("{err:#}");
                    assert!(err.is::<NotOurs>(), "{case}: {said}");
                    let left = if before.is_some() { ", and not one of 20" } else { ", and not none. By the clocks" };
                    assert!(said.contains("bears another record of the log one than the last that this server found there or wrote: one of 20") && said.contains(left) && said.contains("naming 1 segments"), "{case}: {said}");
                    assert!(said.contains(Whose::Killeds.words()), "{case}: {said}");

                    // The next start knows the commit, and goes on.
                    let mut next = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
                    assert_eq!(next.commits_log("one"), Some(late), "{case}");
                    next.append_logged(&[there(&place(), "f4", 4).await], Some(&delta(4, "api")), Some(("one", &record("3")))).await.unwrap();
                    holds.insert("f4".to_string(), 40);
                    let mut end = Lost { store: place(), asked, other: next, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds };
                    assert_eq!((end.wrong().await, end.upkept().await), Default::default(), "{case}");
                }
            }
        }
    }

    /// What `who` does to the table at `store` that is no commit of the log
    /// "one", and what the table holds after it.
    async fn does(who: &mut Table, store: &Store, what: &str, round: usize, holds: &mut BTreeMap<String, u64>) {
        who.refresh().await.unwrap();
        let groups = who.list_files().await.unwrap();
        let all: Vec<_> = who.manifests().to_vec().into_iter().zip(groups).filter(|(_, files)| !files.is_empty()).map(|(manifest, files)| (manifest, files.as_ref().clone())).take(2).collect();
        let rows = all.iter().flat_map(|(_, files)| files).map(|file| file.rows).sum::<u64>();
        let mut take = |of: &[(ManifestRef, Vec<LiveFile>)]| {
            for file in of.iter().flat_map(|(_, files)| files) {
                holds.remove(file.path.rsplit('/').next().unwrap().trim_end_matches(".parquet")).expect("a file the table holds");
            }
        };
        let name = format!("other{round}");
        match what {
            "rows" => {
                who.append(&[there(store, &name, 2).await], Some(&delta(2, "web"))).await.unwrap();
                holds.insert(name, 20);
            }
            "rows of its own log" => {
                let record = format!("{}|0/7:{round}", now_ms());
                who.append_logged(&[there(store, &name, 3).await], Some(&delta(3, "web")), Some(("two", &record))).await.unwrap();
                holds.insert(name, 30);
            }
            "a merge" => {
                take(&all);
                who.replace(&all, &[there(store, &name, rows / 10).await]).await.unwrap();
                holds.insert(name, rows);
            }
            // What a fold puts in: several files in the place of several.
            "a fold" => {
                take(&all);
                let (one, rest) = (format!("{name}-one"), rows / 10 - 1);
                who.replace(&all, &[there(store, &one, 1).await, there(store, &name, rest).await]).await.unwrap();
                holds.extend([(one, 10), (name, 10 * rest)]);
            }
            "a gathering" => drop(who.regather(&all.iter().map(|(manifest, _)| manifest.clone()).collect::<Vec<_>>(), 10, &|_| false).await.unwrap().unwrap()),
            "a drop" => {
                take(&all[..1]);
                who.drop_files(&all[..1]).await.unwrap();
            }
            "an expiry" => {
                clock_past(who);
                assert!(who.expire(now_ms()).await.unwrap().is_some());
            }
            "a property" => assert!(who.set_retention(Retention::For(Duration::from_secs(3600 + round as u64))).await.unwrap()),
            "a hand over" => assert!(who.keep_as("a", Duration::from_secs(60)).await.unwrap() && who.let_go("a").await.unwrap()),
            "upkeep" => look(who, Duration::ZERO, None).await.1.unwrap(),
            _ => assert_eq!(what, "nothing"),
        }
    }

    /// What is said of another's record goes by when it was written, and
    /// calls that most likely. Where the clocks of two machines are further
    /// apart than the times it goes by, it is taken for another's than it is:
    /// what is said then says so itself, and what to do holds for both.
    #[test]
    fn whose_record_it_is_is_told_by_its_time_and_by_whose_clock() {
        let looked = 1_767_100_000_000;
        let said = |found: i64, left: Option<i64>| {
            let own = Own { log: "one".to_string(), left: left.map(|ms| format!("{ms}|0/1:1")), looked_ms: looked };
            let err = NotOurs { url: "memory:///told".to_string(), version: 5, found: format!("{found}|0/1:2"), own, rows: 30, goes_on: false };
            (err.whose(), format!("{err}"))
        };
        let every_start = "If every start ends so, another server is running under this log's name, which each log has in its file log-name";
        let stays_out = " the next start is refused where it finds that a later version was made than the catalog names, and says how to go on. Where it does not find that, it goes on from this version, and what was committed after it stays out of the table. Then kill the servers and compactors that use that database, do not stop them ";
        let hour = 3_600_000;
        for (what, found, left, whose, also) in [
            ("a killed server's, the log's first", looked - 5000, None, Whose::Killeds, " and is safe where no server has run on another copy of this log, and this log was not put back from an earlier one. "),
            ("a killed server's", looked - 5000, Some(looked - 9000), Whose::Killeds, every_start),
            ("set back to one of this server's own", looked + 5000, Some(looked + 9000), Whose::Older, stays_out),
            ("set back to one from before it started", looked - 9000, Some(looked - 5000), Whose::Older, stays_out),
            ("one that runs beside it", looked + 9000, Some(looked + 5000), Whose::Anothers, "the next start may put them in a second time: see \"The name of a log\" in docs/running.md. If there was no other, the clock of a server that was killed was ahead, and the next start is safe where this log was not put back from a copy"),
            ("one that runs beside it, before the first commit", looked + 9000, None, Whose::Anothers, "Do not start this server again while the other runs: "),
            // By clocks that are an hour apart it is another than it seems.
            ("a killed server's, whose clock was an hour ahead", looked - 5000 + hour, Some(looked - 9000 + hour), Whose::Anothers, "the clock of a server that was killed was ahead, and the next start is safe"),
            ("one that runs beside it, whose clock is an hour behind", looked + 9000 - hour, Some(looked - 9000 - hour), Whose::Killeds, every_start),
            ("the same, after a commit of this server's", looked + 9000 - hour, Some(looked + 5000), Whose::Older, every_start),
        ] {
            let (told, said) = said(found, left);
            assert_eq!(told, whose, "{what}");
            for part in [". By the clocks of the machines that wrote them it ", ": most likely ", whose.words(), also, " The 30 rows of this commit may be in the table already and are not put in: they are in the log, and the server stops. "] {
                assert!(said.contains(part), "{what}: {part:?} is not in {said:?}");
            }
            for other in [Whose::Older, Whose::Anothers, Whose::Killeds].into_iter().filter(|other| *other != whose) {
                assert!(!said.contains(other.words()), "{what}: {said}");
            }
        }
        // One without a time is a killed server's, as far as can be told.
        assert_eq!(NotOurs { url: String::new(), version: 5, found: "|0/1:2".to_string(), own: Own { log: String::new(), left: None, looked_ms: looked }, rows: 30, goes_on: false }.whose(), Whose::Killeds);
    }

    /// The records of others that handles told to go past them met, each
    /// with where its table is and what was to be said of it.
    pub(crate) static SAID_MADE_OVER: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    pub(crate) static WENT_PAST: std::sync::Mutex<Vec<(String, String)>> = std::sync::Mutex::new(Vec::new());

    /// A commit that goes past another's record and loses its turn to others
    /// before it lands has met that record once, whatever versions it is
    /// tried on: those others' versions bear it too.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_record_gone_past_is_met_once() {
        for in_catalog in [true, false] {
            let (asked, place) = a_place(in_catalog);
            let mut killed = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
            let mut server = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
            server.goes_past_another_record();
            assert_eq!(server.commits_log("one"), None);
            let begun = now_ms() - 60_000;
            let before = |url: &str| WENT_PAST.lock().unwrap().iter().filter(|(of, _)| of == url).count();
            killed.append_logged(&[there(&place(), "f1", 1).await], Some(&delta(1, "api")), Some(("one", &format!("{begun}|0/1:1")))).await.unwrap();
            let answer = loses_the_next(&asked, &place(), Fate::NotDone);
            let files = [there(&place(), "f2", 2).await];
            let (counted, record) = (delta(2, "api"), format!("{}|0/1:2", now_ms()));
            let others = async {
                tokio::time::timeout(Duration::from_secs(60), answer.done()).await.expect("no commit was sent");
                for n in 3..6 {
                    killed.append(&[there(&place(), &format!("f{n}"), 1).await], Some(&delta(1, "api"))).await.unwrap();
                }
                answer.over();
            };
            let (made, ()) = tokio::join!(server.append_logged(&files, Some(&counted), Some(("one", &record))), others);
            assert!(made.unwrap().conflicts > 0);
            assert_eq!((before(&place().url), server.logged("one")), (1, Some(record)), "in a catalog {in_catalog}");
            server.append_logged(&[there(&place(), "f6", 1).await], Some(&delta(1, "api")), Some(("one", &format!("{}|0/1:3", now_ms())))).await.unwrap();
            assert_eq!(before(&place().url), 1, "in a catalog {in_catalog}");
        }
    }

    /// One that goes past others' records says the first at once and then
    /// one a minute, by the clock, with how many it met in between.
    #[test]
    fn what_is_gone_past_is_said_at_once_and_then_each_minute() {
        let met = NotOurs { url: "memory:///past".to_string(), version: 5, found: "1767100000000|0/1:2".to_string(), own: Own { log: "one".to_string(), left: None, looked_ms: 0 }, rows: 30, goes_on: true };
        let (mut past, begun) = (GoesPast::default(), Instant::now());
        let said: Vec<(u64, String)> = (0..200).filter_map(|at| Some((at, past.met(&met, begun + Duration::from_secs(at))?))).collect();
        assert_eq!(said.iter().map(|(at, _)| *at).collect::<Vec<_>>(), [0, 60, 120, 180]);
        assert!(said.iter().all(|(_, said)| said.starts_with("rows may be in the table twice: version 5 of the table at memory:///past bears another record ")), "{said:?}");
        assert!(!said[0].1.contains("times more") && said[1..].iter().all(|(_, said)| said.ends_with(". So it was 59 times more since this was last said")), "{said:?}");
        // One that comes after a quiet hour is said at once.
        assert!(past.met(&met, begun + Duration::from_secs(3600)).is_some());
    }

    impl Whose {
        /// What only this one is told with.
        pub(crate) fn words(self) -> &'static str {
            match self {
                Whose::Older => "most likely the table was set back, or the catalog was asked in a copy of its database that lags. ",
                Whose::Anothers => "most likely by another server that is running under this log's name. ",
                Whose::Killeds => "most likely by a server that was killed, whose commit was made late. ",
            }
        }
    }

    /// Whatever other writers and the server itself do to a table between its
    /// commits of rows, the record of its log stays its own, or leaves the
    /// table, and no commit fails for it. So it is while an answer to it is
    /// lost, and after a start.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_server_whose_logs_record_is_its_own_goes_on_whatever_others_do() {
        for in_catalog in [true, false] {
            let (asked, place) = a_place(in_catalog);
            let mut server = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
            assert_eq!(server.commits_log("one"), None);
            let mut other = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
            assert_eq!(other.commits_log("two"), None);
            let mut holds: BTreeMap<String, u64> = BTreeMap::new();
            let mut last = None;
            let mut round = 0;
            for who in ["another", "itself", "another, and then it starts", "another, after it started", "another, and its answer is lost", "another, and its commit never came"] {
                for what in ["nothing", "rows", "rows of its own log", "a merge", "a fold", "a gathering", "a drop", "an expiry", "a property", "a hand over", "upkeep", "rows of its own log, by a clock far ahead"] {
                    let case = format!("{what} by {who}, in a catalog {in_catalog}");
                    let ahead = what.ends_with("far ahead");
                    let what = what.split(',').next().unwrap();
                    if (what, who) == ("rows of its own log", "itself") {
                        continue;
                    }
                    round += 1;
                    // The record that is so old that the other takes it out
                    // is that of the commit before.
                    let old = |ahead: bool| format!("{}|0/1:{round}", now_ms() - if ahead { LOG_RECORD_KEEP_MS + 60_000 } else { 0 });
                    if ahead {
                        let record = old(true);
                        server.append_logged(&[there(&place(), &format!("old{round}"), 1).await], Some(&delta(1, "api")), Some(("one", &record))).await.unwrap_or_else(|err| panic!("{case}: {err:#}"));
                        holds.insert(format!("old{round}"), 10);
                        last = Some(record);
                    }
                    if who.ends_with("after it started") {
                        server = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
                        assert_eq!(server.commits_log("one"), last, "{case}");
                    }
                    let (file, counted, record) = (there(&place(), &format!("own{round}"), 1).await, delta(1, "api"), old(false));
                    let told = if who.contains("its answer") || who.contains("its commit") {
                        let answer = loses_the_next(&asked, &place(), if who.contains("never") { Fate::NotDone } else { Fate::Done });
                        let meanwhile = async {
                            tokio::time::timeout(Duration::from_secs(60), answer.done()).await.unwrap_or_else(|_| panic!("{case}: no commit was sent"));
                            if !who.contains("never") {
                                holds.insert(format!("own{round}"), 10);
                            }
                            does(&mut other, &place(), what, round, &mut holds).await;
                            answer.over();
                        };
                        let files = [file];
                        let told = tokio::join!(server.append_logged(&files, Some(&counted), Some(("one", &record))), meanwhile).0;
                        if who.contains("never") {
                            holds.insert(format!("own{round}"), 10);
                        }
                        told
                    } else {
                        does(if who == "itself" { &mut server } else { &mut other }, &place(), what, round, &mut holds).await;
                        if who.ends_with("it starts") {
                            server = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
                            assert_eq!(server.commits_log("one"), last.filter(|_| !ahead), "{case}");
                        }
                        holds.insert(format!("own{round}"), 10);
                        server.append_logged(&[file], Some(&counted), Some(("one", &record))).await
                    };
                    told.unwrap_or_else(|err| panic!("{case}: {err:#}"));
                    last = Some(record);
                    let end = Lost { store: place(), asked: asked.clone(), other: Table::open(place(), TableOptions::default()).await.unwrap().unwrap(), told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds: holds.clone() };
                    assert_eq!(end.wrong().await, Vec::<String>::new(), "{case}");
                }
            }
        }
    }

    /// A commit that fails is said once and then each minute, and for how
    /// long it has: by the clock, whether a try is told no at once or waits
    /// for an answer first.
    #[test]
    fn a_commit_that_fails_is_said_each_minute_however_long_a_try_takes() {
        for (each, at) in [(500, vec![0, 60, 120, 180]), (10_500, vec![0, 63, 126, 189]), (90_000, vec![0, 90, 180])] {
            let (mut again, begun) = (TriedAgain::default(), Instant::now());
            let said: Vec<u64> = (0..).map(|n| Duration::from_millis(n * each)).take_while(|at| at.as_secs() < 200).filter_map(|at| again.due(begun + at)).map(|since| since.as_secs()).collect();
            assert_eq!(said, at, "a try each {each} ms");
        }
    }

    /// Where the catalog could not be asked where the table is, nothing was
    /// sent for the commit: it was not made, whatever has become of the
    /// table since, and is made then.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_commit_that_was_never_sent_is_made_again_however_late() {
        let mut lost = answers_lost(&[Fate::NotAsked(0)], Change::RowsRetired, true, KEEP_SNAPSHOTS as u64 + 1, None).await;
        assert!(lost.made && lost.told.ends_with("after 1 conflicts"), "{}", lost.told);
        assert_eq!((lost.wrong().await, lost.upkept().await), Default::default());
    }

    /// A change of files that never came to the catalog, and all of whose
    /// sources another has merged since: its writer is told that they are
    /// taken, and not that nothing is known, as the logs of the versions
    /// since say so. What it stored for the try goes.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_change_that_never_came_and_whose_files_another_took_is_told_that_they_are_taken() {
        for change in [Change::MergeTaken, Change::DropTaken] {
            for newer in [1, KEEP_SNAPSHOTS as u64 + 1] {
                let mut lost = answers_lost(&[Fate::NotDone], change, true, newer, None).await;
                let case = format!("{change:?}, {newer} versions later: {}, gone from the store {:?}", lost.told, lost.left);
                assert!(lost.told.contains("are no longer part of the table: another writer has replaced their files") && !lost.in_doubt, "{case}");
                assert!(!lost.left.is_empty() && lost.left.iter().all(|name| name.starts_with("metadata/snap-") || name.starts_with("metadata/agg-")), "{case}");
                assert_eq!((lost.wrong().await, lost.upkept().await), Default::default(), "{case}");
            }
        }
    }

    /// A swap that waits in the catalog and is made there after its writer
    /// was told that the answer is lost, right before the writer's next one.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_swap_that_lands_after_its_answer_was_given_up_is_known_again() {
        use Change::*;
        for change in [Rows, LoggedRows, Merge, Drop, Gather] {
            for newer in [0, 1] {
                let mut lost = answers_lost(&[Fate::Late], change, true, newer, None).await;
                assert!(lost.made, "{change:?}, {newer} versions later: {}", lost.told);
                assert_eq!(lost.wrong().await, Vec::<String>::new(), "{change:?}, {newer} versions later: {}", lost.told);
                assert_eq!(lost.upkept().await, Vec::<String>::new(), "{change:?}, {newer} versions later: {}", lost.told);
            }
        }
    }

    /// The first try waits in the catalog and is made there once the second
    /// has found the table as it was, right before the second's own swap,
    /// whose answer is lost as well. A hundred versions later nothing is
    /// left of the commit in the newest one, and the version it made is
    /// known by the name of the first try.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_swap_that_lands_before_the_next_is_known_by_its_own_name() {
        use Change::*;
        for change in [RowsMerged, Drop, Rows, Merge, Gather] {
            for fates in [&[Fate::Late, Fate::Done][..], &[Fate::Late, Fate::NotDone], &[Fate::NotDone, Fate::Late, Fate::Done]] {
                let mut lost = answers_lost(fates, change, true, KEEP_SNAPSHOTS as u64, None).await;
                assert!(lost.made && lost.told.ends_with("after 0 conflicts"), "{change:?}, {fates:?}: {}", lost.told);
                assert_eq!(lost.left, Vec::<String>::new(), "{change:?}, {fates:?}");
                assert_eq!(lost.wrong().await, Vec::<String>::new(), "{change:?}, {fates:?}: {}", lost.told);
                assert_eq!(lost.upkept().await, Vec::<String>::new(), "{change:?}, {fates:?}: {}", lost.told);
            }
        }
    }

    /// A table in a catalog with sixty versions, and where each of them is.
    async fn sixty_versions() -> (Store, Arc<Asked>, Table, Vec<String>) {
        let (store, asked) = Asked::over();
        let store = store.in_catalog(crate::catalog::Catalog::memory(), crate::catalog::TableName { namespace: "tests".to_string(), table: "had".to_string() });
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut places = vec![String::new(), table.state.location.clone().unwrap()];
        for n in 1..60 {
            table.append(&[file(n)], None).await.unwrap();
            places.push(table.state.location.clone().unwrap());
        }
        asked.said();
        (store, asked, table, places)
    }

    fn tries(of: &[&str]) -> Unanswered {
        Unanswered(of.iter().map(|place| place.to_string()).collect())
    }

    /// The logs say which place a version of the table had, through as many
    /// of the versions since as it takes, and say nothing where one of those
    /// is not there or cannot be read.
    #[tokio::test(flavor = "current_thread")]
    async fn the_logs_of_the_versions_since_say_which_try_was_made() {
        let (store, asked, table, places) = sixty_versions().await;
        let another = store.url_for(&crate::catalog::metadata_name(5));
        for (version, reads) in [(60, 0), (59, 0), (40, 0), (39, 1), (20, 1), (5, 2), (1, 2)] {
            for (unanswered, made) in [(tries(&[&places[version]]), true), (tries(&[&another, &places[version]]), true), (tries(&[&another]), false)] {
                assert_eq!(had(&store, &table.state, version as u64, &unanswered).await.unwrap(), Some(made), "version {version}");
                assert_eq!(asked.said().len(), reads, "version {version}");
            }
        }
        // The version itself need not be there, and those on the way do.
        let key = |version: usize| store.key(&inside(&store, &places[version]).unwrap());
        store.store.delete(&key(5)).await.unwrap();
        assert_eq!(had(&store, &table.state, 5, &tries(&[&places[5]])).await.unwrap(), Some(true));
        store.store.put(&key(20), PutPayload::from("not a version".as_bytes().to_vec())).await.unwrap();
        assert_eq!(had(&store, &table.state, 5, &tries(&[&places[5]])).await.unwrap(), None);
        store.store.delete(&key(20)).await.unwrap();
        assert_eq!(had(&store, &table.state, 5, &tries(&[&places[5]])).await.unwrap(), None);
        assert_eq!(had(&store, &table.state, 20, &tries(&[&places[20]])).await.unwrap(), Some(true));
    }

    /// That a commit was not made is said only where a log names another
    /// version of its number. A log that leaves the number out, or has a
    /// name there that tells none, says nothing, be it the newest version's
    /// or that of one before. And one that begins with its own version, or
    /// with a later one, is not followed round.
    #[tokio::test(flavor = "current_thread")]
    async fn a_gap_in_the_logs_of_the_versions_since_is_not_taken_for_a_commit_that_was_not_made() {
        let (store, _, table, places) = sixty_versions().await;
        let another = store.url_for(&crate::catalog::metadata_name(5));
        let place_of = |entry: &Value| entry["metadata-file"].as_str().map(str::to_string);
        let gap = |mut doc: Value, version: usize| {
            doc["metadata-log"].as_array_mut().unwrap().retain(|entry| place_of(entry).as_ref() != Some(&places[version]));
            doc
        };
        let unnumbered = |mut doc: Value, version: usize| {
            for entry in doc["metadata-log"].as_array_mut().unwrap() {
                if place_of(entry).as_ref() == Some(&places[version]) {
                    entry["metadata-file"] = json!(store.url_for("metadata/restored.metadata.json"));
                }
            }
            doc
        };
        let fortieth = store.key(&inside(&store, &places[40]).unwrap());
        let at_40: Value = serde_json::from_slice(&get(&store, &fortieth).await.unwrap().unwrap()).unwrap();
        for (what, change) in [("left out", &gap as &dyn Fn(Value, usize) -> Value), ("without a number", &unnumbered)] {
            // Of the versions the newest names, and of those the fortieth does.
            for version in [50, 30] {
                store.store.put(&fortieth, PutPayload::from(change(at_40.clone(), version).to_string().into_bytes())).await.unwrap();
                let newest = TableState { doc: change(table.state.doc.clone(), version), ..table.state.clone() };
                for unanswered in [tries(&[&another]), tries(&[&places[version]])] {
                    assert_eq!(had(&store, &newest, version as u64, &unanswered).await.unwrap(), None, "version {version} {what}");
                }
                assert_eq!(had(&store, &newest, version as u64 + 1, &tries(&[&another])).await.unwrap(), Some(false), "the version after {version}, {what}");
            }
        }
        for first in [40, 45] {
            let mut round = at_40.clone();
            round["metadata-log"].as_array_mut().unwrap()[0]["metadata-file"] = json!(places[first]);
            store.store.put(&fortieth, PutPayload::from(round.to_string().into_bytes())).await.unwrap();
            // On a thread of its own: what goes round for ever does not
            // give way to a clock.
            let (told, tell) = std::sync::mpsc::channel();
            let (store, state, unanswered) = (store.clone(), table.state.clone(), tries(&[&another]));
            std::thread::spawn(move || told.send(tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(had(&store, &state, 5, &unanswered)).unwrap()));
            assert_eq!(tell.recv_timeout(Duration::from_secs(20)), Ok(None), "the log of the fortieth begins with version {first}");
        }
    }

    /// The version is there still, and one of those since that the writer has
    /// to ask for it is not. It is told that it is not known whether its
    /// commit is made, and takes nothing of it away: every version is whole,
    /// and upkeep goes through once the one that was missing is back.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn what_a_commit_stored_that_is_not_known_stays_for_the_version_that_names_it() {
        const ALL: u64 = KEEP_SNAPSHOTS as u64;
        for change in [Change::RowsMerged, Change::Drop] {
            // The commit's own version is the fourth, and the log of the
            // newest begins with this one.
            let mut lost = answers_lost_without(4 + ALL - KEEP_METADATA_LOG as u64, &[Fate::Done], change, true, ALL, None).await;
            assert!(lost.in_doubt, "{change:?}: {}", lost.told);
            assert_eq!(lost.left, Vec::<String>::new(), "{change:?}");
            // Whoever runs the server is told which rows, and where they are.
            if let Change::RowsMerged = change {
                let told = &lost.told;
                assert!(told.contains("no longer say whether it was made. Its 30 rows, of 2023-11-14T22:13:20Z to 2023-11-14T22:13:21Z, in 1 files, all listed by memory:///"), "{told}");
                let manifest = told.split("all listed by ").nth(1).unwrap().split(',').next().unwrap();
                assert!(lost.asked.names().await.iter().any(|name| manifest.ends_with(name.as_str())), "{told}");
            }
            lost.asked.hidden.store(0, Relaxed);
            assert_eq!(lost.wrong().await, Vec::<String>::new(), "{change:?}");
            assert_eq!(lost.upkept().await, Vec::<String>::new(), "{change:?}");
        }
    }

    /// While the store does not answer for a version that has to be asked, it
    /// is asked again, and the commit is not in doubt. One that says that the
    /// writer may not read it may say so for good, of a version that upkeep
    /// has retired: after a minute it is not known whether the commit is
    /// made, and what it stored stays.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_store_that_does_not_give_a_version_out_is_asked_again_and_not_for_ever_where_it_says_that_one_may_not() {
        const ALL: u64 = KEEP_SNAPSHOTS as u64;
        for change in [Change::RowsMerged, Change::Drop] {
            for (times, may_not, known) in [(1, false, true), (1_000, false, true), (1, true, true), (100, true, true), (u32::MAX, true, false)] {
                let case = format!("{change:?}, not given out {times} times, may not: {may_not}");
                let begun = tokio::time::Instant::now();
                // The version that the log of the newest begins with.
                let first = 4 + ALL - KEEP_METADATA_LOG as u64;
                let lost = answers_lost_where(|asked| *asked.refuses.lock().unwrap() = (first, times, may_not), &[Fate::Done], change, true, ALL, None);
                let mut lost = tokio::time::timeout(Duration::from_secs(3600), lost).await.unwrap_or_else(|_| panic!("{case}: asked for ever"));
                let took = begun.elapsed();
                assert_eq!((lost.made, lost.in_doubt, lost.left.len()), (known, !known, 0), "{case}: {}", lost.told);
                let waited = TriedAgain::EVERY * if known { times } else { 120 };
                assert!(took >= waited && took < waited + Duration::from_secs(5), "{case}: {took:?}");
                *lost.asked.refuses.lock().unwrap() = Default::default();
                assert_eq!((lost.wrong().await, lost.upkept().await), Default::default(), "{case}");
            }
        }
    }

    /// The minute is one by the clock. Each try begins at the newest version
    /// once more, and where the one that may not be read is some way back a
    /// slow store makes a try take seconds: it is given up after a minute
    /// all the same. And it is a minute of nothing else: a store that fails
    /// for another reason meanwhile is asked for a minute from there on.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_version_that_one_may_not_read_is_asked_for_a_minute_by_the_clock() {
        const ALL: u64 = KEEP_SNAPSHOTS as u64;
        for (slow, times, fails, known, at_least, at_most) in [(true, u32::MAX, 0, false, 60, 72), (false, 160, 80, true, 80, 85), (false, 160, 0, false, 60, 65)] {
            let case = format!("slow: {slow}, not given out {times} times, of which it fails once with {fails} left");
            let begun = tokio::time::Instant::now();
            // Three versions' logs before the one that is refused.
            let refused = 4 + ALL - 4 * KEEP_METADATA_LOG as u64;
            let told = |asked: &Asked| {
                *asked.refuses.lock().unwrap() = (refused, times, true);
                asked.fails.store(fails, Relaxed);
                asked.slow.store(if slow { 3 + ALL } else { 0 }, Relaxed);
            };
            let mut lost = answers_lost_where(told, &[Fate::Done], Change::Drop, true, ALL, None).await;
            let took = begun.elapsed().as_secs();
            lost.asked.slow.store(0, Relaxed);
            *lost.asked.refuses.lock().unwrap() = Default::default();
            assert_eq!((lost.made, lost.in_doubt), (known, !known), "{case}: {}", lost.told);
            assert!((at_least..=at_most).contains(&took), "{case}: {took} s");
            assert_eq!((lost.wrong().await, lost.upkept().await), Default::default(), "{case}");
        }
    }

    /// The commits that change what the table says of itself, and add no
    /// snapshot, are not settled: where the answer to one is lost and
    /// another's commit has come on top, it is made once more, which is the
    /// same change. Nothing leaves the store for it.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_expiry_or_a_property_made_twice_is_no_harm() {
        for what in ["expiry", "retention", "term packs"] {
            let mut lost = answer_lost(Change::Rows, true, 1, None).await;
            let place = lost.store.pointer.as_ref().unwrap();
            let mut table = Table::open(lost.store.clone().in_catalog(place.catalog.clone(), place.table.clone()), TableOptions::default()).await.unwrap().unwrap();
            let hour = Retention::For(Duration::from_secs(3600));
            let pack = PackRef { path: "index/pack-1.ktp".to_string(), size: 1234, tail: 0, tally: None, least: 0 };
            lost.store.store.put(&lost.store.key(&pack.path), PutPayload::from(vec![b'x'; pack.size as usize])).await.unwrap();
            clock_past(&table);
            let (from, answer) = (table.version(), place.catalog.lose_an_answer(Fate::Done));
            let commit = async {
                match what {
                    "expiry" => drop(table.expire(now_ms()).await.unwrap()),
                    "retention" => drop(table.set_retention(hour).await.unwrap()),
                    _ => drop(table.set_term_packs(std::slice::from_ref(&pack)).await.unwrap()),
                }
            };
            let meanwhile = async {
                answer.done().await;
                lost.other.append(&[there(&lost.store, "on-top", 1).await], Some(&delta(1, "web"))).await.unwrap();
                let there = lost.asked.names().await;
                answer.over();
                there
            };
            let ((), there) = tokio::join!(commit, meanwhile);
            lost.holds.insert("on-top".to_string(), 10);
            let since = lost.asked.names().await;
            assert_eq!(there.iter().filter(|name| !since.contains(name)).collect::<Vec<_>>(), Vec::<&String>::new(), "{what}");
            // The change, the commit on top and, but for the expiry, which
            // has nothing left to take out or takes out one snapshot more,
            // no other: the newest version says it already.
            assert!((from + 2..=from + 3).contains(&table.version()), "{what}: version {} and then {}", from, table.version());
            match what {
                "expiry" => assert!(table.state.doc["snapshots"].as_array().unwrap().len() <= 2),
                "retention" => assert_eq!(table.retention(), hour),
                _ => assert_eq!(table.term_packs(), [pack]),
            }
            assert_eq!(lost.wrong().await, Vec::<String>::new(), "{what}");
        }
    }

    /// The clock this process goes by has passed the time of the table's
    /// newest version: versions made within one millisecond are dated one
    /// after another, ahead of it.
    fn clock_past(table: &Table) {
        std::thread::sleep(Duration::from_millis((table.state.i64_field("last-updated-ms") - now_ms()).max(0) as u64 + 5));
    }

    /// What a commit whose answer came asks of the store and of the catalog,
    /// which is what it asked before a writer noted the tries that were not
    /// answered: where the table is and the swap, and what it stores.
    /// Another's commit first is one more try and the read of the newest
    /// version, and after that a look before the next commit. One that is not
    /// of rows reads the list of the table's files first, whether a later
    /// version was made than its writer has had.
    #[tokio::test(flavor = "current_thread")]
    async fn a_commit_whose_answer_came_asks_for_nothing_more() {
        let (store, asked) = Asked::over();
        let catalog = crate::catalog::Catalog::memory();
        let place = || store.clone().in_catalog(catalog.clone(), crate::catalog::TableName { namespace: "tests".to_string(), table: "asked".to_string() });
        let mut table = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
        assert_eq!(table.commits_log("one"), None);
        let mut other = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
        let of = |name: &str, n: u64| DataFile { path: store.url_for(&format!("data/{name}.parquet")), ..file(n) };
        let mut all = Vec::new();
        for kind in ["rows", "rows of a log", "rows after another's", "merged files", "merged files after another's", "gathered", "dropped"] {
            if kind.ends_with("another's") {
                other.append(&[of(&format!("before-{}", all.len()), 9)], Some(&delta(9, "web"))).await.unwrap();
            }
            let first = first_two(&mut table).await;
            let counts = || (asked.requests.load(Relaxed), catalog.asked.load(Relaxed));
            let before = counts();
            let outcome = match kind {
                "rows of a log" => table.append_logged(&[of("two", 2)], Some(&delta(2, "api")), Some(("one", &format!("{}|0/1:1", now_ms())))).await,
                "merged files" => table.replace(&first, &[DataFile { rows: first.iter().flat_map(|(_, files)| files).map(|f| f.rows).sum(), ..of(&format!("merged-{}", all.len()), 3) }]).await,
                "merged files after another's" => table.replace(&first[..1], &[DataFile { rows: first[0].1.iter().map(|f| f.rows).sum(), ..of(&format!("merged-{}", all.len()), 3) }]).await,
                "gathered" => table.regather(&[first[0].0.clone()], 10, &|_| false).await.map(|outcome| outcome.unwrap()),
                "dropped" => table.drop_files(&first[..1]).await,
                _ => table.append(&[of(&format!("one-{}", all.len()), 1)], Some(&delta(1, "api"))).await,
            };
            let (outcome, after) = (outcome.unwrap(), counts());
            all.push((kind, outcome.conflicts, after.0 - before.0, after.1 - before.1));
        }
        // Each kind, the versions that were taken before its own, and what it
        // asked of the store and of the catalog.
        assert_eq!(
            all,
            [
                ("rows", 0, 6, 2),
                ("rows of a log", 0, 6, 2),
                ("rows after another's", 1, 14, 4),
                ("merged files", 0, 7, 3),
                ("merged files after another's", 0, 11, 3),
                ("gathered", 0, 9, 3),
                ("dropped", 0, 6, 3),
            ]
        );
    }

    /// A way to a database that is cut when a test says so: what a client
    /// sends goes through, and so does what it is answered, until the
    /// answer that says that one row was changed.
    pub(crate) struct Way {
        pub(crate) url: String,
        cuts: Arc<std::sync::atomic::AtomicBool>,
        /// That answer has come and gone no further, and the connection is
        /// closed on both sides once the test has said so.
        cut: Arc<crate::catalog::LostAnswer>,
        /// Closes a connection there is, on both sides, at once.
        close: Arc<tokio::sync::Notify>,
        /// It takes no more connections.
        shut: Arc<std::sync::atomic::AtomicBool>,
        /// It takes them and says nothing.
        mute: Arc<std::sync::atomic::AtomicBool>,
        /// How often the database has said that it is ready for the next
        /// request: once a round trip.
        pub(crate) ready: Arc<std::sync::atomic::AtomicU64>,
    }

    impl Way {
        /// Every connection is closed on both sides, as the kernel closes a
        /// killed program's, and none is taken from here on.
        pub(crate) fn shut(&self) {
            self.takes_no_more(false);
            self.close.notify_waiters();
        }

        /// None is taken from here on, or is taken and told nothing, and
        /// those there are stay.
        pub(crate) fn takes_no_more(&self, says_nothing: bool) {
            self.mute.store(says_nothing, Relaxed);
            self.shut.store(true, Relaxed);
        }

        pub(crate) async fn to(url: &str) -> Way {
            let (who, place) = url.split_once('@').expect("who asks");
            let (at, database) = place.split_once('/').expect("a database");
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let way = Way { url: format!("{who}@{}/{database}", listener.local_addr().unwrap()), cuts: Arc::default(), cut: Arc::default(), close: Arc::default(), shut: Arc::default(), mute: Arc::default(), ready: Arc::default() };
            let (at, cuts, cut, close, shut, mute, ready) = (at.to_string(), way.cuts.clone(), way.cut.clone(), way.close.clone(), way.shut.clone(), way.mute.clone(), way.ready.clone());
            tokio::spawn(async move {
                let mut told_nothing = Vec::new();
                loop {
                    let (client, _) = listener.accept().await.unwrap();
                    if shut.load(Relaxed) {
                        if mute.load(Relaxed) {
                            told_nothing.push(client);
                        }
                        continue;
                    }
                    let database = tokio::net::TcpStream::connect(&at).await.unwrap();
                    let (between, close) = (Self::between(client, database, cuts.clone(), cut.clone(), ready.clone()), close.clone());
                    tokio::spawn(async move {
                        tokio::select! {
                            _ = between => {}
                            _ = close.notified() => {}
                        }
                    });
                }
            });
            way
        }

        async fn between(client: tokio::net::TcpStream, database: tokio::net::TcpStream, cuts: Arc<std::sync::atomic::AtomicBool>, cut: Arc<crate::catalog::LostAnswer>, ready: Arc<std::sync::atomic::AtomicU64>) {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let ((mut asks, mut told), (mut answers, mut asked)) = (client.into_split(), database.into_split());
            let there = tokio::io::copy(&mut asks, &mut asked);
            let back = async {
                let mut bytes = vec![0u8; 1 << 16];
                while let Ok(read @ 1..) = answers.read(&mut bytes).await {
                    ready.fetch_add(bytes[..read].windows(5).filter(|said| said == b"Z\0\0\0\x05").count() as u64, Relaxed);
                    if bytes[..read].windows(9).any(|said| said == b"UPDATE 1\0") && cuts.swap(false, Relaxed) {
                        cut.instead().await;
                        break;
                    }
                    if told.write_all(&bytes[..read]).await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {
                _ = back => {}
                // The client sends no more: what it is still to be told, it is told.
                _ = async { let _ = there.await; std::future::pending::<()>().await } => {}
            }
        }
    }

    /// In a real catalog, the Postgres that `SIGLAKE_TEST_CATALOG` names, and
    /// not without one. The connection of a writer is cut between the change
    /// of the table's row and the answer to it, and three versions are made
    /// before it has another: its rows are in the table, once, though no
    /// log's record names them. So it is with a merge, and with a drop where
    /// the old snapshots are kept for no time: of that the newest version has
    /// nothing left, and only the versions' logs still name it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_is_known_again_whose_answer_was_lost_with_the_connection_to_the_catalog() {
        use crate::catalog::{Catalog, TableName};
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let way = Way::to(url.trim()).await;
        let (store, asked) = Asked::over();
        let name = TableName { namespace: "lost".to_string(), table: format!("t_{}", uuid::Uuid::now_v7().simple()) };
        let (catalog, others) = (Catalog::postgres(&way.url), Catalog::postgres(url.trim()));
        let place = store.clone().in_catalog(others.clone(), name.clone());
        let mut writer = Table::open_or_create(store.clone().in_catalog(catalog.clone(), name.clone()), TableOptions::default()).await.unwrap();
        for n in 1..=2 {
            writer.append(&[there(&store, &format!("f{n}"), n).await], Some(&delta(n, "api"))).await.unwrap();
        }
        let mut other = Table::open(place.clone(), TableOptions::default()).await.unwrap().unwrap();
        let mut holds: BTreeMap<String, u64> = [("f1".to_string(), 10), ("f2".to_string(), 20), ("f3".to_string(), 30)].into();
        for (round, what) in ["rows", "merge", "drop"].into_iter().enumerate() {
            let first = first_two(&mut writer).await;
            let (before, sum) = (writer.version(), first.iter().flat_map(|(_, files)| files).map(|file| file.rows).sum::<u64>());
            way.cuts.store(true, Relaxed);
            let answer = way.cut.clone();
            let commit = async {
                match what {
                    "rows" => writer.append(&[there(&store, "f3", 3).await], Some(&delta(3, "api"))).await,
                    "merge" => writer.replace(&first, &[there(&store, "merged", sum / 10).await]).await,
                    _ => writer.drop_files(&first).await,
                }
            };
            let meanwhile = async {
                tokio::time::timeout(Duration::from_secs(60), answer.done()).await.expect("no row was changed");
                // It is made, and its writer has not been told.
                assert!(other.refresh().await.unwrap() && other.version() == before + 1, "{what}: version {}", other.version());
                other.keep_snapshots_for((what == "drop").then_some(Duration::ZERO));
                for n in 1..=3 {
                    let file = there(&store, &format!("newer-{round}-{n}"), n).await;
                    other.append(&[file], Some(&delta(n, "web"))).await.unwrap();
                }
                answer.over();
            };
            let (told, ()) = tokio::join!(commit, meanwhile);
            let outcome = told.unwrap();
            assert_eq!((outcome.version, outcome.conflicts), (before + 4, 0), "{what}");
            holds.extend((1..=3).map(|n| (format!("newer-{round}-{n}"), 10 * n)));
            match what {
                "merge" => {
                    holds.retain(|name, _| name != "f1" && name != "f2");
                    holds.insert("merged".to_string(), sum);
                }
                "drop" => holds.retain(|name, _| name != "merged" && name != "f3"),
                _ => {}
            }
        }
        let mut end = Lost { store: place, asked, other, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds };
        assert_eq!(end.wrong().await, Vec::<String>::new());
        assert_eq!(end.upkept().await, Vec::<String>::new());
        assert!(others.forget(&name).await.unwrap());
    }

    /// A writer that has given a swap up tries again, and both wait in the
    /// database for the table's row, which another session holds for longer
    /// than the writer waits for an answer. Once it is let go of the first
    /// is made and the second is told that it is not. The version is the
    /// first's, by its name, and the rows are in the table once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn of_two_tries_that_wait_in_the_database_the_first_is_made_and_the_second_is_not() {
        use crate::catalog::{Catalog, TableName};
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let url = url.trim();
        let (store, asked) = Asked::over();
        let name = TableName { namespace: "waits".to_string(), table: format!("t_{}", uuid::Uuid::now_v7().simple()) };
        // With no bound on the wait: with one the first is ended, and the
        // second has nobody before it.
        let (catalog, others) = (Catalog::postgres_waiting(url, Duration::ZERO), Catalog::postgres(url));
        let place = store.clone().in_catalog(others.clone(), name.clone());
        let mut writer = Table::open_or_create(store.clone().in_catalog(catalog, name.clone()), TableOptions::default()).await.unwrap();
        writer.append(&[there(&store, "f1", 1).await], Some(&delta(1, "api"))).await.unwrap();

        let (holder, looker) = (session(url).await, session(url).await);
        let pid: i32 = holder.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
        holder.batch_execute("BEGIN").await.unwrap();
        assert_eq!(holder.query("SELECT 1 FROM iceberg_tables WHERE table_namespace = $1 AND table_name = $2 FOR UPDATE", &[&name.namespace, &name.table]).await.unwrap().len(), 1);
        let files = [there(&store, "f2", 2).await];
        let meanwhile = async {
            // The second waits behind the first, which waits for the holder.
            let waiting = "WITH first AS (SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))) \
                           SELECT count(*) FROM pg_stat_activity AS other WHERE pid IN (SELECT pid FROM first) OR EXISTS (SELECT 1 FROM first WHERE first.pid = ANY(pg_blocking_pids(other.pid)))";
            tokio::time::timeout(Duration::from_secs(30), async {
                while looker.query_one(waiting, &[&pid]).await.unwrap().get::<_, i64>(0) < 2 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("two swaps wait for the row");
            // The names are in the order in which they were given.
            let mut tries: Vec<String> = asked.names().await.into_iter().filter(|name| crate::catalog::version_of(name) == Some(3)).collect();
            tries.sort();
            holder.batch_execute("ROLLBACK").await.unwrap();
            tries
        };
        let counted = Some(delta(2, "api"));
        let (told, tries) = tokio::join!(writer.append(&files, counted.as_ref()), meanwhile);
        let outcome = told.unwrap();
        assert_eq!((outcome.version, outcome.conflicts, tries.len()), (3, 0, 2), "{tries:?}");
        assert_eq!(others.current(&name).await.unwrap(), Some(store.url_for(&tries[0])), "{tries:?}");
        let other = Table::open(place.clone(), TableOptions::default()).await.unwrap().unwrap();
        let mut end = Lost { store: place, asked, other, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds: [("f1".to_string(), 10), ("f2".to_string(), 20)].into() };
        assert_eq!((end.wrong().await, end.upkept().await), Default::default());
        assert!(others.forget(&name).await.unwrap());
    }

    /// A session of the database at `url`, for a test's own questions.
    pub(crate) async fn session(url: &str) -> tokio_postgres::Client {
        let (session, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls).await.unwrap();
        tokio::spawn(connection);
        session
    }

    /// A swap that the database refuses is not one that may have been made:
    /// here the connection takes no changes, as that to a database that
    /// another has taken over from. Nor is one that there is no connection
    /// for. In a real catalog, where `SIGLAKE_TEST_CATALOG` names one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_the_database_refuses_is_not_one_that_may_have_been_made() {
        use crate::catalog::{Catalog, TableName};
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let url = url.trim();
        let name = TableName { namespace: "refused".to_string(), table: format!("t_{}", uuid::Uuid::now_v7().simple()) };
        let (store, others) = (Asked::over().0, Catalog::postgres(url));
        let table = Table::open_or_create(store.clone().in_catalog(others.clone(), name.clone()), TableOptions::default()).await.unwrap();
        let reads = Catalog::postgres(&format!("{url}{}options=-c%20default_transaction_read_only%3Don", if url.contains('?') { '&' } else { '?' }));
        let mut unanswered = Unanswered::default();
        let body = table.state.doc.to_string().into_bytes();
        let err = put_version(&store.clone().in_catalog(reads, name.clone()), Some(&table.state), 2, body, &mut unanswered, None).await.err().expect("a refusal");
        let said = format!("{err:#}");
        assert!(said.contains("read-only transaction") && !crate::catalog::away(&err), "{said}");
        assert_eq!(unanswered.0, Vec::<String>::new(), "{said}");
        assert_eq!(others.current(&name).await.unwrap(), table.state.location);
        assert!(others.forget(&name).await.unwrap());
    }

    /// A commit whose row another session holds is ended in the database once
    /// it has waited as long as it may, and tried again until the row is let
    /// go of: made once, with nothing in doubt, and never more than one
    /// statement of it waits there, on a second connection. An ordinary
    /// commit is a round trip for each question it has, two for one of rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_that_waits_for_a_lock_is_ended_there_and_tried_again() {
        use crate::catalog::{Catalog, TableName, LOCK_WAIT};
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, run) = (url.trim(), format!("held_{}", uuid::Uuid::now_v7().simple()));
        let way = Way::to(url).await;
        let (store, asked) = Asked::over();
        let name = TableName { namespace: "held".to_string(), table: run.clone() };
        let catalog = Catalog::postgres(&format!("{}{}application_name={run}", way.url, if url.contains('?') { '&' } else { '?' }));
        let place = store.clone().in_catalog(catalog, name.clone());
        let mut writer = Table::open_or_create(place.clone(), TableOptions::default()).await.unwrap();
        let before = way.ready.load(Relaxed);
        writer.append(&[there(&store, "f1", 1).await], Some(&delta(1, "api"))).await.unwrap();
        assert_eq!(way.ready.load(Relaxed) - before, 2);

        let (holder, looker) = (session(url).await, session(url).await);
        holder.batch_execute("BEGIN").await.unwrap();
        assert_eq!(holder.query("SELECT 1 FROM iceberg_tables WHERE table_namespace = $1 AND table_name = $2 FOR UPDATE", &[&name.namespace, &name.table]).await.unwrap().len(), 1);
        let ended = crate::catalog::locks_waited_out();
        let files = [there(&store, "f2", 2).await];
        let held = async {
            // Three times as long as a statement waits, and what is seen of
            // the server's sessions meanwhile.
            let (from, mut seen, mut longest) = (Instant::now(), BTreeSet::new(), 0.0f64);
            while from.elapsed() < LOCK_WAIT * 3 {
                let rows = looker.query("SELECT cardinality(pg_blocking_pids(pid)) > 0, extract(epoch FROM clock_timestamp() - query_start)::float8 FROM pg_stat_activity WHERE application_name = $1", &[&run]).await.unwrap();
                let waits = rows.iter().filter(|row| row.get::<_, bool>(0)).inspect(|row| longest = longest.max(row.get(1))).count();
                seen.insert((rows.len(), waits));
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            holder.batch_execute("ROLLBACK").await.unwrap();
            (seen, longest)
        };
        let counted = Some(delta(2, "api"));
        let (told, (seen, longest)) = tokio::join!(writer.append(&files, counted.as_ref()), held);
        let outcome = told.unwrap();
        assert_eq!((outcome.version, outcome.conflicts), (3, 0));
        assert!(seen.contains(&(2, 1)) && seen.iter().all(|&(sessions, waiting)| sessions <= 2 && waiting <= 1), "{seen:?}");
        assert!(longest < LOCK_WAIT.as_secs_f64() + 0.5, "{longest} s");
        assert!(crate::catalog::locks_waited_out() >= ended + 2);
        let other = Table::open(place.clone(), TableOptions::default()).await.unwrap().unwrap();
        let mut end = Lost { store: place.clone(), asked, other, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds: [("f1".to_string(), 10), ("f2".to_string(), 20)].into() };
        assert_eq!((end.wrong().await, end.upkept().await), Default::default());
        assert!(place.pointer.as_ref().unwrap().catalog.forget(&name).await.unwrap());
    }

    /// What a Postgres does with a swap whose client goes away while the swap
    /// waits for the table's row, which another session holds: it is made all
    /// the same once the row is let go of, with nobody there to be told. The
    /// client is this program's own, its connection closed on both sides as
    /// the kernel closes a killed program's. One table, one swap. So it is
    /// where a statement waits without end. Where it waits no longer than
    /// it may, it is ended there without its client too, and is not made.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_swap_that_waits_in_the_database_is_made_there_after_its_client_has_gone() {
        for (lock_wait, made) in [(Duration::ZERO, true), (crate::catalog::LOCK_WAIT, false)] {
            a_swap_whose_client_goes(lock_wait, made).await;
        }
    }

    async fn a_swap_whose_client_goes(lock_wait: Duration, made: bool) {
        use crate::catalog::{Catalog, TableName};
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let way = Way::to(url.trim()).await;
        let name = TableName { namespace: "outlived".to_string(), table: format!("t_{}", uuid::Uuid::now_v7().simple()) };
        let (catalog, others) = (Catalog::postgres_waiting(&way.url, lock_wait), Catalog::postgres(url.trim()));
        assert!(others.swap(&name, None, "a").await.unwrap());

        // What a session sees of the others stands still in a transaction:
        // another than the holder looks at who waits for it.
        let (holder, looker) = (session(url.trim()).await, session(url.trim()).await);
        let pid: i32 = holder.query_one("SELECT pg_backend_pid()", &[]).await.unwrap().get(0);
        holder.batch_execute("BEGIN").await.unwrap();
        assert_eq!(holder.query("SELECT 1 FROM iceberg_tables WHERE table_namespace = $1 AND table_name = $2 FOR UPDATE", &[&name.namespace, &name.table]).await.unwrap().len(), 1);
        // Not one that is about to ask again on a connection of its own.
        let waiting = || async { looker.query_one("SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)) AND clock_timestamp() - query_start > interval '0.3 s'", &[&pid]).await.unwrap().get::<_, i64>(0) };
        let settings: String = looker.query_one("SELECT 'Postgres ' || current_setting('server_version') || ', client_connection_check_interval ' || current_setting('client_connection_check_interval') || ', lock_timeout ' || current_setting('lock_timeout') || ', statement_timeout ' || current_setting('statement_timeout')", &[]).await.unwrap().get(0);

        let swap = tokio::spawn({
            let (catalog, name) = (catalog.clone(), name.clone());
            async move { catalog.swap(&name, Some("a"), "b").await }
        });
        tokio::time::timeout(Duration::from_secs(4), async {
            while waiting().await == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the swap waits for the row");
        way.close.notify_waiters();
        let told = tokio::time::timeout(Duration::from_secs(4), swap).await.expect("the client is told at once").unwrap();
        let told = told.expect_err("the connection was closed before an answer");
        assert!(crate::catalog::may_have_been_made(&told), "{told:#}");
        let told = format!("{told:#}");

        // It waits on without its client, or not, and whoever asks sees the
        // table as it was: so does a server that starts now.
        tokio::time::sleep(crate::catalog::LOCK_WAIT + Duration::from_secs(1)).await;
        assert_eq!((waiting().await, others.current(&name).await.unwrap().as_deref()), (i64::from(made), Some("a")));
        holder.batch_execute("ROLLBACK").await.unwrap();
        let landed = tokio::time::timeout(Duration::from_secs(if made { 10 } else { 2 }), async {
            while others.current(&name).await.unwrap().as_deref() != Some("b") {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        eprintln!("{settings}, a statement's own {lock_wait:?}: its client told \"{told}\", the swap was made {}", if landed.is_ok() { "after the row was let go of" } else { "not at all" });
        assert_eq!(landed.is_ok(), made);
        assert!(others.forget(&name).await.unwrap());
    }

    /// Three writers of one table in a catalog that take turns by chance,
    /// see [`answers_lost_by_chance`].
    struct ByChance {
        store: Store,
        asked: Arc<Asked>,
        catalog: Arc<crate::catalog::Catalog>,
        /// The writers, but those that have a commit under way.
        writers: Vec<std::cell::RefCell<Option<Table>>>,
        chance: std::cell::RefCell<Box<dyn FnMut() -> u64>>,
        /// The commits of rows whose rows each file holds, by the name of
        /// the file each came in.
        holds: std::cell::RefCell<BTreeMap<String, Vec<String>>>,
        /// Of each commit of rows, whether they are to be in the table once
        /// or not at all, by what its writer and those who dropped rows were
        /// told. Without either they may be there or not, and never twice.
        rows: std::cell::RefCell<BTreeMap<String, Option<bool>>>,
        /// What was done and what came of it, and what of that is wrong.
        said: std::cell::RefCell<Vec<String>>,
        wrong: std::cell::RefCell<Vec<String>>,
    }

    impl ByChance {
        fn draw(&self, of: usize) -> usize {
            ((self.chance.borrow_mut())() % of as u64) as usize
        }

        /// A commit of some kind by a writer that has none under way. A
        /// writer whose answer is lost waits while others have their turns,
        /// so of the three no more than two wait.
        fn turn(&self, deep: usize) -> futures_util::future::LocalBoxFuture<'_, ()> {
            async move {
                let free: Vec<usize> = (0..self.writers.len()).filter(|&n| self.writers[n].borrow().is_some()).collect();
                let writer = free[self.draw(free.len())];
                let mut table = self.writers[writer].take().unwrap();
                let kind = ["rows", "rows", "rows of a log", "rows of a log", "merge", "merge", "merges", "gather", "upkeep", "drop", "many"][self.draw(if deep < 2 { 11 } else { 10 })];
                let what = format!("{}writer {writer}, {kind}", "  ".repeat(deep));
                self.said.borrow_mut().push(format!("{what} begins at version {}", table.version()));
                let told = self.commit(writer, &mut table, kind, deep).await;
                self.said.borrow_mut().push(format!("{what}: {told}"));
                *self.writers[writer].borrow_mut() = Some(table);
            }
            .boxed_local()
        }

        /// A new file of the table, of `tens` times ten rows.
        async fn file(&self, tens: u64, of: Option<Vec<String>>) -> (String, DataFile) {
            let name = format!("c{}", self.holds.borrow().len());
            let file = there(&self.store, &name, tens).await;
            self.holds.borrow_mut().insert(name.clone(), of.unwrap_or_else(|| vec![name.clone()]));
            (name, file)
        }

        async fn commit(&self, writer: usize, table: &mut Table, kind: &str, deep: usize) -> String {
            match kind {
                "upkeep" => {
                    let (report, done) = look(table, Duration::ZERO, None).await;
                    if let Err(err) = done {
                        self.wrong.borrow_mut().push(format!("upkeep failed at version {}: {err:#}", table.version()));
                    }
                    return format!("retired {}", report.versions_retired);
                }
                // More than one version's log of those before it names, or
                // more than a version names snapshots.
                "many" => {
                    for _ in 0..[KEEP_METADATA_LOG, KEEP_SNAPSHOTS][self.draw(2)] + 5 {
                        let (name, file) = self.file(1, None).await;
                        table.append(&[file], None).await.unwrap();
                        self.rows.borrow_mut().insert(name, Some(true));
                    }
                    return format!("up to version {}", table.version());
                }
                "rows" | "rows of a log" => {
                    let tens = 1 + self.draw(3) as u64;
                    let (name, file) = self.file(tens, None).await;
                    let (log, record) = (format!("log-{writer}"), format!("{}|0/{}:1", now_ms(), self.holds.borrow().len()));
                    let counts = delta(tens, "api");
                    let log = (kind == "rows of a log").then_some((log.as_str(), record.as_str()));
                    let told = self.told(deep, table.append_logged(&[file], Some(&counts), log)).await;
                    let there = match &told {
                        Ok(_) => Some(true),
                        Err(err) => {
                            if log.is_some() || !err.is::<NotKnown>() {
                                self.wrong.borrow_mut().push(format!("{name}, {kind}: {err:#}"));
                            }
                            None
                        }
                    };
                    // Another may have dropped them before their writer was told.
                    self.rows.borrow_mut().entry(name.clone()).or_insert(there);
                    return format!("{name}, {}", said(&told));
                }
                _ => {}
            }
            table.refresh().await.unwrap();
            let groups = table.list_files().await.unwrap();
            let all: Vec<_> = table.manifests().to_vec().into_iter().zip(groups).filter(|(_, files)| !files.is_empty()).map(|(manifest, files)| (manifest, files.as_ref().clone())).collect();
            if all.is_empty() {
                return "nothing there".to_string();
            }
            let most = match kind {
                "drop" => 1,
                "merges" => 6 + self.draw(6),
                _ => 2 + self.draw(3),
            };
            let from = if kind == "merges" { 0 } else { self.draw(all.len()) };
            let taken: Vec<_> = all.into_iter().skip(from).take(most).collect();
            // What was planned is made a while later: but to gather is to
            // read the manifests first, which upkeep may have taken since.
            let turns = match kind {
                "gather" => 0,
                "merges" => 1 + self.draw(3),
                _ => usize::from(self.draw(4) == 0),
            };
            for _ in 0..if deep < 2 { turns } else { 0 } {
                self.turn(deep + 1).await;
            }
            if kind == "merges" {
                return self.merges(deep, table, taken).await;
            }
            let files: Vec<&LiveFile> = taken.iter().flat_map(|(_, files)| files).collect();
            let names: Vec<String> = files.iter().map(|file| file.path.rsplit('/').next().unwrap().trim_end_matches(".parquet").to_string()).collect();
            let rows: Vec<String> = names.iter().flat_map(|name| self.holds.borrow()[name].clone()).collect();
            let told = match kind {
                "merge" => {
                    let (_, merged) = self.file(files.iter().map(|file| file.rows).sum::<u64>() / 10, Some(rows)).await;
                    self.told(deep, table.replace(&taken, &[merged])).await
                }
                "drop" => {
                    let told = self.told(deep, table.drop_files(&taken)).await;
                    if !told.as_ref().is_err_and(|err| err.is::<Taken>()) {
                        let gone = told.is_ok().then_some(false);
                        self.rows.borrow_mut().extend(rows.into_iter().map(|name| (name, gone)));
                    }
                    told
                }
                _ => {
                    let sources: Vec<ManifestRef> = taken.iter().map(|(manifest, _)| manifest.clone()).collect();
                    match self.told(deep, table.regather(&sources, 10, &|_| false)).await {
                        Ok(None) => return "gathered already".to_string(),
                        told => told.map(|outcome| outcome.unwrap()),
                    }
                }
            };
            if let Err(err) = &told {
                if !err.is::<NotKnown>() && !err.is::<Taken>() {
                    self.wrong.borrow_mut().push(format!("{kind} of {names:?}: {err:#}"));
                }
            }
            format!("{names:?}, {}", said(&told))
        }

        /// Several merges that have ended together, of one commit or two each,
        /// as a merger puts them in the table ([`crate::merger::put_in`]):
        /// where some of them have lost a commit the others are to go in, and
        /// where it is not known what became of them none is tried again.
        async fn merges(&self, deep: usize, table: &mut Table, taken: Vec<(ManifestRef, Vec<LiveFile>)>) -> String {
            let (mut left, mut made) = (taken.into_iter().peekable(), Vec::new());
            while left.peek().is_some() {
                let manifests: Vec<_> = left.by_ref().take(1 + self.draw(4) / 3).collect();
                let files: Vec<LiveFile> = manifests.iter().flat_map(|(_, files)| files.clone()).collect();
                let rows = files.iter().flat_map(|file| self.holds.borrow()[file.path.rsplit('/').next().unwrap().trim_end_matches(".parquet")].clone()).collect();
                let (_, merged) = self.file(files.iter().map(|file| file.rows).sum::<u64>() / 10, Some(rows)).await;
                made.push(crate::merger::Made::of(crate::merge::Task { manifests, outputs: vec![files], old: true, fold: false, bound: false }, vec![merged]));
            }
            let (merges, mut refused, mut last) = (made.len(), Vec::new(), None);
            let put = async {
                match crate::merger::put_in(table, made, |lost, err| {
                    refused.push(lost.len());
                    last = Some(err);
                })
                .await
                {
                    Some((outcome, made)) => Ok((outcome, made.len())),
                    None => Err(last.take().expect("why none is in the table")),
                }
            };
            let told = self.told(deep, put).await;
            let lost: usize = refused.iter().sum();
            let whole = merges == lost + told.as_ref().map_or(0, |(_, made)| *made);
            if !whole || told.as_ref().is_err_and(|err| !err.is::<NotKnown>() && !err.is::<Taken>()) {
                self.wrong.borrow_mut().push(format!("{merges} merges put in together, {refused:?} refused, {}", said(&told.map(|(outcome, _)| outcome))));
                return "wrong".to_string();
            }
            let without = if lost > 0 && told.is_ok() { ", the others made without those that lost" } else { "" };
            format!("{merges} together, {refused:?} of them refused, {}{without}", said(&told.map(|(outcome, _)| outcome)))
        }

        /// What the writer of `commit` is told in the end, where the answer
        /// to a try of it is lost by chance, and that to the next, and
        /// others have their turns before the writer is told that much. That
        /// it is not known is wrong where every answer came, and where each
        /// version since the try is still in the store.
        async fn told<T>(&self, deep: usize, commit: impl std::future::Future<Output = Result<T>>) -> Result<T> {
            let mut lost = 0;
            let told = self.in_the_end(deep, commit, &mut lost).await;
            if let Some(not_known) = told.as_ref().err().and_then(|err| err.downcast_ref::<NotKnown>()) {
                if lost == 0 || self.all_since(not_known.version).await {
                    self.wrong.borrow_mut().push(format!("{lost} answers were lost, and it could be told: {not_known}"));
                }
            }
            told
        }

        /// Whether the table's newest version is in the store and each one
        /// before it as far as `version`, found one by one: the last line of
        /// a version's log says where the one before it is.
        async fn all_since(&self, version: u64) -> bool {
            let place = self.store.pointer.as_ref().unwrap();
            let mut at = place.catalog.current(&place.table).await.unwrap().unwrap();
            while crate::catalog::version_of(&at).unwrap() > version {
                let Some(bytes) = get(&self.store, &self.store.key(&inside(&self.store, &at).unwrap())).await.unwrap() else { return false };
                let doc: Value = serde_json::from_slice(&bytes).unwrap();
                at = doc["metadata-log"].as_array().unwrap().last().unwrap()["metadata-file"].as_str().unwrap().to_string();
            }
            true
        }

        /// [`ByChance::told`], and how many of the answers were `lost`.
        async fn in_the_end<T>(&self, deep: usize, commit: impl std::future::Future<Output = Result<T>>, lost: &mut usize) -> Result<T> {
            let mut commit = std::pin::pin!(commit);
            let mut next = self.loses();
            while let Some(answer) = next {
                tokio::select! {
                    biased;
                    told = &mut commit => {
                        self.catalog.lose_none();
                        return told;
                    }
                    () = answer.done() => self.said.borrow_mut().push(format!("{}an answer is lost, {:?}", "  ".repeat(deep), answer.fate())),
                }
                *lost += usize::from(!matches!(answer.fate(), Fate::NotAsked(_)));
                if deep < 2 {
                    for _ in 0..self.draw(4) {
                        self.turn(deep + 1).await;
                    }
                }
                next = self.loses();
                answer.over();
            }
            commit.await
        }

        fn loses(&self) -> Option<Arc<crate::catalog::LostAnswer>> {
            let fate = *[Some(Fate::Done), Some(Fate::Done), Some(Fate::NotDone), Some(Fate::Late), Some(Fate::NotAsked(self.draw(3) as u32)), None, None].get(self.draw(7))?;
            fate.map(|fate| self.catalog.lose_an_answer(fate))
        }
    }

    /// What a writer was told, in short.
    fn said(told: &Result<CommitOutcome>) -> String {
        match told {
            Ok(outcome) => format!("made as of version {} after {} conflicts", outcome.version, outcome.conflicts),
            Err(err) if err.is::<NotKnown>() => "not known".to_string(),
            Err(err) if err.is::<Taken>() => "taken".to_string(),
            Err(err) => format!("failed: {err:#}"),
        }
    }

    /// One table under three writers whose turns, and whose lost answers,
    /// are drawn from `seed`: what was done, and what is wrong at the end.
    async fn answers_lost_by_chance(seed: u64) -> (Vec<String>, Vec<String>) {
        let (store, asked) = Asked::over();
        let catalog = crate::catalog::Catalog::memory();
        let place = || store.clone().in_catalog(catalog.clone(), crate::catalog::TableName { namespace: "tests".to_string(), table: "turns".to_string() });
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut chance = move || {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16
        };
        for _ in 0..4 {
            chance();
        }
        let mut writers = Vec::new();
        for _ in 0..3 {
            let mut table = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
            // What a server with upkeep does at each commit, or none.
            table.keep_snapshots_for((chance() % 2 == 0).then_some(Duration::ZERO));
            writers.push(std::cell::RefCell::new(Some(table)));
        }
        let turns = ByChance { store: place(), asked, catalog: catalog.clone(), writers, chance: std::cell::RefCell::new(Box::new(chance)), holds: Default::default(), rows: Default::default(), said: Default::default(), wrong: Default::default() };
        for _ in 0..8 {
            turns.turn(0).await;
        }
        // Every row of a commit that was made is there once, whatever file
        // holds it now; none of a commit that nobody can tell of is there
        // twice; and none that was dropped is there.
        let newest = read_snapshot_from_manifests(&turns.store, Shape::Otel).await.unwrap().unwrap();
        let files: BTreeMap<String, u64> = newest.files.iter().map(|file| (file.path.rsplit('/').next().unwrap().trim_end_matches(".parquet").to_string(), file.rows)).collect();
        let mut times: BTreeMap<String, usize> = BTreeMap::new();
        for name in files.keys().flat_map(|name| turns.holds.borrow()[name].clone()) {
            *times.entry(name).or_default() += 1;
        }
        let mut wrong = turns.wrong.take();
        for (name, there) in turns.rows.borrow().iter() {
            let times = times.get(name).copied().unwrap_or(0);
            if times > 1 || there.is_some_and(|there| usize::from(there) != times) {
                wrong.push(format!("the rows of {name} are in the table {times} times, and are to be there: {there:?}"));
            }
        }
        // And every version that is kept is whole, before upkeep takes the
        // old ones and what nobody names, and after.
        let other = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
        let mut end = Lost { store: turns.store.clone(), asked: turns.asked.clone(), other, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds: files };
        wrong.extend(end.wrong().await);
        wrong.extend(end.upkept().await);
        (turns.said.take(), wrong)
    }

    /// Whatever turns three writers take and whichever of their answers are
    /// lost, with tries that were made, never came or were made late: no
    /// row is in the table twice, none of a commit said to be made is
    /// missing, and every version can be read and retired. Other schedules
    /// than these are tried where `SIGLAKE_TEST_SEEDS` names them, as
    /// `17..18` or `200..5000`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn writers_whose_answers_are_lost_by_chance_lose_no_row_and_double_none() {
        let mut came: BTreeMap<&str, usize> = BTreeMap::new();
        let asked = std::env::var("SIGLAKE_TEST_SEEDS").ok().map(|seeds| {
            let (from, to) = seeds.split_once("..").expect("two numbers");
            from.parse::<u64>().unwrap()..to.parse::<u64>().unwrap()
        });
        for seed in asked.clone().unwrap_or(0..200) {
            let (said, wrong) = answers_lost_by_chance(seed).await;
            assert!(wrong.is_empty(), "seed {seed}:\n{}\nwrong:\n{}", said.join("\n"), wrong.join("\n"));
            for what in ["lost, Done", "lost, NotDone", "lost, Late", "lost, NotAsked", "not known", "taken", "conflicts", "after 0", "the others made without"] {
                *came.entry(what).or_default() += said.iter().filter(|said| said.contains(what)).count();
            }
            *came.entry("many while another waits").or_default() += said.iter().filter(|said| said.starts_with("  ") && said.contains("many: up to")).count();
        }
        // Each of the ways was gone many times; that a commit is not known
        // comes of upkeep alone here, which retired the versions since, and
        // of merges put in together few lose some and not all.
        assert!(asked.is_some() || came.iter().all(|(&what, &times)| times > if matches!(what, "not known" | "the others made without") { 30 } else { 100 }), "{came:?}");
    }

    /// A server with a log that is killed and started again: see
    /// [`servers_killed_by_chance`].
    struct Restarted {
        log: &'static str,
        /// The segments in its log, by their numbers.
        segments: Vec<u64>,
        table: Table,
        /// The record it found when it started, or that of its last commit.
        own: Option<String>,
        /// Those of the commits of servers that were killed on this log.
        out: Vec<String>,
    }

    impl Restarted {
        /// A start on the log: the segments the table says it has are let go
        /// of, and the others' rows are to be committed.
        async fn start(log: &'static str, store: Store, segments: Vec<u64>, out: Vec<String>) -> Restarted {
            let mut table = Table::open(store, TableOptions::default()).await.unwrap().unwrap();
            let own = table.commits_log(log);
            let there = own.as_deref().map(crate::wal::recorded).unwrap_or_default();
            Restarted { log, segments: segments.into_iter().filter(|&id| !there.contains(&(0, 1, id))).collect(), table, own, out }
        }
    }

    /// Two servers with logs of their own on one table that take rows,
    /// commit them, are stopped, and are killed with a commit out that was
    /// made, never came or is made later, and a third writer that merges,
    /// drops, gathers, takes old versions out and commits rows of a log of
    /// its own, all drawn from `seed`: what was done, and what is wrong.
    async fn servers_killed_by_chance(seed: u64) -> (Vec<String>, Vec<String>) {
        let (store, asked) = Asked::over();
        let catalog = crate::catalog::Catalog::memory();
        let place = || store.clone().in_catalog(catalog.clone(), crate::catalog::TableName { namespace: "tests".to_string(), table: "starts".to_string() });
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut draw = move |of: usize| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            ((state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16) % of as u64) as usize
        };
        for _ in 0..4 {
            draw(1);
        }
        let mut other = Table::open_or_create(place(), TableOptions::default()).await.unwrap();
        other.keep_snapshots_for((draw(2) == 0).then_some(Duration::ZERO));
        let mut servers = Vec::new();
        for log in ["one", "two"] {
            servers.push(Restarted::start(log, place(), Vec::new(), Vec::new()).await);
        }
        let (mut said, mut wrong) = (Vec::new(), Vec::new());
        // Whose rows each file holds, a log's segment or a commit of the
        // third's; those acknowledged; and those that were dropped.
        let mut holds: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut taken: Vec<String> = Vec::new();
        let mut dropped: Vec<String> = Vec::new();
        let rounds = 30;
        for round in 0..rounds + 8 {
            // At the end each server is started and commits what it has, and
            // once more where it stopped.
            let ending = round >= rounds;
            let what = if ending { ["start", "commit"][(round - rounds) / 2 % 2] } else { ["take", "take", "commit", "commit", "kill", "kill", "start", "other", "other", "other"][draw(10)] };
            let n = if ending { round % 2 } else { draw(2) };
            if what == "other" {
                other.refresh().await.unwrap();
                let groups = other.list_files().await.unwrap();
                let all: Vec<_> = other.manifests().to_vec().into_iter().zip(groups).filter(|(_, files)| !files.is_empty()).map(|(manifest, files)| (manifest, files.as_ref().clone())).collect();
                let name = format!("c{}", holds.len());
                let kind = ["merge", "merge", "drop", "gather", "upkeep", "rows"][draw(6)];
                let from = draw(all.len().max(1));
                let some: Vec<_> = all.into_iter().skip(from).take(if kind == "drop" { 1 } else { 2 + draw(3) }).collect();
                let files: Vec<&LiveFile> = some.iter().flat_map(|(_, files)| files).collect();
                let of: Vec<String> = files.iter().flat_map(|file| holds[file.path.rsplit('/').next().unwrap().trim_end_matches(".parquet")].clone()).collect();
                said.push(format!("the third, {kind} of {of:?}"));
                let done = match kind {
                    "rows" => {
                        let file = there(&place(), &name, 2).await;
                        taken.push(name.clone());
                        holds.insert(name.clone(), vec![name]);
                        other.append_logged(&[file], Some(&delta(2, "web")), Some(("three", &format!("{}|0/1:{round}", now_ms())))).await.map(|_| ())
                    }
                    "upkeep" => look(&mut other, Duration::ZERO, None).await.1,
                    _ if some.is_empty() => Ok(()),
                    "merge" => {
                        let merged = there(&place(), &name, files.iter().map(|file| file.rows).sum::<u64>() / 10).await;
                        holds.insert(name, of);
                        other.replace(&some, &[merged]).await.map(|_| ())
                    }
                    "gather" => other.regather(&some.iter().map(|(manifest, _)| manifest.clone()).collect::<Vec<_>>(), 10, &|_| false).await.map(|_| ()),
                    _ => {
                        dropped.extend(of);
                        other.drop_files(&some).await.map(|_| ())
                    }
                };
                if let Err(err) = done {
                    wrong.push(format!("round {round}, {kind}: {err:#}"));
                }
                continue;
            }
            let server = &mut servers[n];
            let who = format!("server {}", server.log);
            if what == "take" {
                let id = taken.len() as u64;
                taken.push(format!("{} {id}", server.log));
                server.segments.push(id);
                said.push(format!("{who} takes {id}"));
                continue;
            }
            let mut again = what == "start";
            if !again {
                if server.segments.is_empty() {
                    continue;
                }
                let name = format!("c{}", holds.len());
                let rows = server.segments.len() as u64;
                let file = [there(&place(), &name, rows).await];
                holds.insert(name, server.segments.iter().map(|id| format!("{} {id}", server.log)).collect());
                let record = crate::wal::record(now_ms() as u64, server.segments.iter().map(|id| std::path::PathBuf::from(format!("shard-00/0000000000001-{id:08}.wal"))));
                let counted = delta(rows, "api");
                let fate = match what {
                    "kill" => Some([Fate::Done, Fate::NotDone, Fate::Late, Fate::Late, Fate::Queued][draw(5)]),
                    _ if ending => None,
                    _ => [None, None, Some(Fate::Done), Some(Fate::NotDone), Some(Fate::Late)][draw(5)],
                };
                said.push(format!("{who} commits {:?} on version {}, {fate:?}, killed: {}", server.segments, server.table.version(), what == "kill"));
                let answer = fate.map(|fate| catalog.lose_an_answer(fate));
                let told = {
                    let mut commit = std::pin::pin!(server.table.append_logged(&file, Some(&counted), Some((server.log, &record))));
                    match &answer {
                        None => Some(commit.await),
                        Some(answer) => tokio::select! {
                            biased;
                            told = &mut commit => Some(told),
                            () = answer.done(), if what == "kill" => None,
                            // Another's rows meanwhile, half the time.
                            () = async {
                                answer.done().await;
                                if draw(2) == 0 {
                                    let name = format!("c{}", holds.len());
                                    taken.push(name.clone());
                                    holds.insert(name.clone(), vec![name.clone()]);
                                    other.append(&[there(&place(), &name, 1).await], Some(&delta(1, "web"))).await.unwrap();
                                }
                                answer.over();
                                std::future::pending::<()>().await;
                            }, if what != "kill" => unreachable!(),
                        },
                    }
                };
                catalog.lose_none();
                match told {
                    // A server may be killed as well before it has let go of
                    // what it committed.
                    Some(Ok(_)) => {
                        server.own = Some(record);
                        match draw(4) {
                            0 => again = true,
                            _ => server.segments.clear(),
                        }
                        said.push(format!("{who}: made, as of version {}", server.table.version()));
                    }
                    Some(Err(err)) if err.is::<NotOurs>() => {
                        let there = server.table.logged(server.log);
                        said.push(format!("{who} stops: {err:#}"));
                        if there == server.own || !there.as_ref().is_some_and(|there| server.out.contains(there)) {
                            wrong.push(format!("round {round}: {who} stopped by {there:?}, which no server killed before it left: {:?}; its own is {:?}", server.out, server.own));
                        }
                        again = true;
                    }
                    Some(Err(err)) => wrong.push(format!("round {round}, {who}: {err:#}")),
                    None => {
                        said.push(format!("{who} is killed"));
                        server.out.push(record);
                        again = true;
                    }
                }
            }
            if again {
                *server = Restarted::start(server.log, place(), std::mem::take(&mut server.segments), std::mem::take(&mut server.out)).await;
                said.push(format!("{who} starts at version {} with {:?} to commit", server.table.version(), server.segments));
            }
        }
        // Every row that was acknowledged is there once, or was dropped.
        let newest = read_snapshot_from_manifests(&place(), Shape::Otel).await.unwrap().unwrap();
        let files: BTreeMap<String, u64> = newest.files.iter().map(|file| (file.path.rsplit('/').next().unwrap().trim_end_matches(".parquet").to_string(), file.rows)).collect();
        let mut times: BTreeMap<&String, usize> = taken.iter().map(|name| (name, 0)).collect();
        for name in files.keys().flat_map(|name| &holds[name]).chain(&dropped) {
            *times.get_mut(name).unwrap() += 1;
        }
        wrong.extend(times.iter().filter(|&(_, &times)| times != 1).map(|(name, times)| format!("the rows of {name} are in the table {times} times")));
        wrong.extend(servers.iter().filter(|server| !server.segments.is_empty()).map(|server| format!("{} still has {:?}", server.log, server.segments)));
        let mut end = Lost { store: place(), asked, other, told: String::new(), made: true, in_doubt: false, left: Vec::new(), holds: files };
        wrong.extend(end.wrong().await);
        wrong.extend(end.upkept().await);
        (said, wrong)
    }

    /// Servers that are killed and started again as chance has it leave each
    /// row they acknowledged in the table once, whatever becomes of the
    /// commits they were killed with; and none stops but by a commit of one
    /// that was killed before it on the same log. Other schedules than these
    /// are tried where `SIGLAKE_TEST_SEEDS` names them.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn servers_that_are_killed_by_chance_put_each_row_in_the_table_once() {
        let mut came: BTreeMap<&str, usize> = BTreeMap::new();
        let asked = std::env::var("SIGLAKE_TEST_SEEDS").ok().map(|seeds| {
            let (from, to) = seeds.split_once("..").expect("two numbers");
            from.parse::<u64>().unwrap()..to.parse::<u64>().unwrap()
        });
        for seed in asked.clone().unwrap_or(0..300) {
            let (said, wrong) = servers_killed_by_chance(seed).await;
            assert!(wrong.is_empty(), "seed {seed}:\n{}\nwrong:\n{}", said.join("\n"), wrong.join("\n"));
            for what in ["Some(Done), killed: true", "Some(NotDone), killed: true", "Some(Late), killed: true", "Some(Queued), killed: true", "Some(Done), killed: false", "Some(NotDone), killed: false", "Some(Late), killed: false", ": made", " stops: "] {
                *came.entry(what).or_default() += said.iter().filter(|said| said.contains(what)).count();
            }
        }
        eprintln!("{came:?}");
        assert!(asked.is_some() || came.values().all(|&times| times > 100), "{came:?}");
    }
}
