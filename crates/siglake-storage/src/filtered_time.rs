//! Exact fixed-width histograms over a snapshot-bound word predicate.
use std::collections::BTreeMap;

use anyhow::Result;
use arrow_array::{Array, Int64Array};
use arrow_schema::{DataType, TimeUnit};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{ArrowReader, ArrowReaderBuilder};
use iceberg::io::read_observability::{observe_reads, ScopedReads};
use iceberg::io::FileIO;
use iceberg::scan::FileScanTask;
use parquet::basic::{LogicalType, TimeUnit as ParquetUnit};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
use siglake_index::positions::Predicate;

use crate::SiglakeStaticTableProvider;

pub struct IndexedHistogram {
    pub buckets: Vec<(i64, i64)>,
    pub io: ScopedReads,
    pub files: usize,
    pub files_read: usize,
    pub timestamp_rows: u64,
}

#[derive(Clone, Copy)]
struct Grid {
    width: i64,
    origin: i64,
}
impl Grid {
    fn bucket(self, ns: i64) -> Option<i64> {
        let origin = i128::from(self.origin);
        let width = i128::from(self.width);
        i64::try_from((i128::from(ns) - origin).div_euclid(width) * width + origin).ok()
    }
}

struct Group {
    rows: u32,
    low: i64,
    high: i64,
}

/// Inclusive, non-null timestamp bounds for a physical row group. The source
/// column is top-level, non-repeated, and matched by immutable Iceberg field ID.
pub struct GroupTimestampBounds {
    pub first_row: u64,
    pub rows: u32,
    pub min_ns: i64,
    pub max_ns: i64,
}

pub(crate) fn timestamp_column_index(
    meta: &ParquetMetaData,
    field_id: i32,
    ns_per_unit: i64,
    adjusted: bool,
) -> Option<usize> {
    let schema = meta.file_metadata().schema_descr();
    let (index, col) = schema.columns().iter().enumerate().find(|(_, c)| {
        let info = c.self_type().get_basic_info();
        info.has_id() && info.id() == field_id
    })?;
    let LogicalType::Timestamp {
        is_adjusted_to_u_t_c,
        unit,
    } = col.logical_type_ref()?
    else {
        return None;
    };
    if *is_adjusted_to_u_t_c != adjusted {
        return None;
    }
    let unit = match unit {
        ParquetUnit::MILLIS => 1_000_000,
        ParquetUnit::MICROS => 1_000,
        ParquetUnit::NANOS => 1,
    };
    if unit != ns_per_unit || col.max_rep_level() != 0 || col.path().parts().len() != 1 {
        return None;
    }
    Some(index)
}

fn physical_bounds(
    meta: &ParquetMetaData,
    field_id: i32,
    ns_per_unit: i64,
    adjusted: bool,
) -> Option<Vec<GroupTimestampBounds>> {
    let index = timestamp_column_index(meta, field_id, ns_per_unit, adjusted)?;
    let col = meta.file_metadata().schema_descr().column(index);
    let mut first = 0u64;
    meta.row_groups()
        .iter()
        .map(|g| {
            let stats = g.column(index).statistics()?;
            if col.max_def_level() != 0 && stats.null_count_opt() != Some(0) {
                return None;
            }
            let Statistics::Int64(values) = stats else {
                return None;
            };
            let min_ns = values.min_opt()?.checked_mul(ns_per_unit)?;
            let max_ns = values.max_opt()?.checked_mul(ns_per_unit)?;
            let rows = u32::try_from(g.num_rows()).ok()?;
            let first_row = first;
            first = first.checked_add(u64::from(rows))?;
            (min_ns <= max_ns && rows > 0).then_some(GroupTimestampBounds {
                first_row,
                rows,
                min_ns,
                max_ns,
            })
        })
        .collect()
}

fn file_groups(
    meta: &ParquetMetaData,
    field_id: i32,
    ns_per_unit: i64,
    adjusted: bool,
    grid: Grid,
) -> Option<Vec<Group>> {
    physical_bounds(meta, field_id, ns_per_unit, adjusted)?
        .into_iter()
        .map(|g| {
            Some(Group {
                rows: g.rows,
                low: grid.bucket(g.min_ns)?,
                high: grid.bucket(g.max_ns)?,
            })
        })
        .collect()
}

/// Read and verify every group's physical ordinal domain before allowing
/// timestamp predicates to apply these inclusive bounds.
pub async fn task_timestamp_bounds(
    io: &FileIO,
    task: &FileScanTask,
    column: &str,
) -> Result<Option<Vec<GroupTimestampBounds>>> {
    use iceberg::spec::{PrimitiveType, Type};
    if !task.deletes.is_empty()
        || task.start != 0
        || task.length != task.file_size_in_bytes
        || task.predicate.is_some()
    {
        return Ok(None);
    }
    let Some(field) = task
        .schema
        .as_struct()
        .fields()
        .iter()
        .find(|f| f.name == column)
    else {
        return Ok(None);
    };
    let (factor, adjusted) = match field.field_type.as_ref() {
        Type::Primitive(PrimitiveType::Timestamp) => (1_000, false),
        Type::Primitive(PrimitiveType::Timestamptz) => (1_000, true),
        Type::Primitive(PrimitiveType::TimestampNs) => (1, false),
        Type::Primitive(PrimitiveType::TimestamptzNs) => (1, true),
        _ => return Ok(None),
    };
    let file = io.new_input(task.data_file_path())?;
    let meta = crate::iceberg::raw_page_load_metadata_sized(&file, task.file_size_in_bytes).await?;
    let Some(bounds) = physical_bounds(&meta, field.id, factor, adjusted) else {
        return Ok(None);
    };
    if bounds
        .last()
        .and_then(|g| g.first_row.checked_add(u64::from(g.rows)))
        != task.record_count
        || bounds.is_empty()
    {
        return Ok(None);
    }
    Ok(Some(bounds))
}

struct Counts {
    buckets: BTreeMap<i64, u64>,
    timestamps: u64,
}

impl Counts {
    fn merge(&mut self, buckets: BTreeMap<i64, u64>) -> Option<()> {
        for (bucket, count) in buckets {
            let slot = self.buckets.entry(bucket).or_default();
            *slot = slot.checked_add(count)?;
        }
        (self.buckets.len() <= 65_536).then_some(())
    }
    fn add(&mut self, bucket: i64, count: u64) {
        if count != 0 {
            *self.buckets.entry(bucket).or_default() += count;
        }
    }
}

struct HistogramRequest<'a> {
    word_column: &'a str,
    predicate: &'a Predicate,
    time_column: &'a str,
    ns_per_unit: i64,
    adjusted: bool,
    grid: Grid,
    bypass: bool,
}

/// A file count determines the entire histogram when every non-null timestamp
/// lies in one bucket and the source schema or manifest excludes nulls.
fn manifest_bucket(
    bounds: &[iceberg::scan::ScanFieldBounds],
    field: i32,
    required: bool,
    ns_per_unit: i64,
    grid: Grid,
) -> Option<i64> {
    bounds.iter().find_map(|b| {
        let iceberg::scan::ScanFieldBounds::Time {
            id,
            min,
            max,
            nanos_per_unit,
            no_nulls,
        } = b
        else {
            return None;
        };
        if *id != field
            || (!required && !no_nulls)
            || *min > *max
            || i64::from(*nanos_per_unit) != ns_per_unit
            || ns_per_unit <= 0
        {
            return None;
        }
        let low = grid.bucket(min.checked_mul(ns_per_unit)?)?;
        let high = grid.bucket(max.checked_mul(ns_per_unit)?)?;
        (low == high).then_some(low)
    })
}

async fn file_histogram(
    io: &FileIO,
    mut task: FileScanTask,
    req: &HistogramRequest<'_>,
) -> Result<Option<Counts>> {
    let Some(field_id) = task.schema.field_id_by_name(req.time_column) else {
        return Ok(None);
    };
    if let Some(bucket) = manifest_bucket(
        &task.field_bounds,
        field_id,
        task.schema
            .field_by_id(field_id)
            .is_some_and(|f| f.required),
        req.ns_per_unit,
        req.grid,
    ) {
        if let Some(rows) =
            ArrowReader::positional_count(io, &task, req.word_column, req.predicate, req.bypass)
                .await?
        {
            let mut out = Counts {
                buckets: BTreeMap::new(),
                timestamps: 0,
            };
            out.add(bucket, rows);
            return Ok(Some(out));
        }
    }
    let input = io.new_input(task.data_file_path())?;
    let meta =
        crate::iceberg::raw_page_load_metadata_sized(&input, task.file_size_in_bytes).await?;
    let Some(groups) = file_groups(&meta, field_id, req.ns_per_unit, req.adjusted, req.grid) else {
        return Ok(None);
    };
    if groups.is_empty()
        || task.record_count != Some(groups.iter().map(|g| u64::from(g.rows)).sum())
    {
        return Ok(None);
    }
    let mut out = Counts {
        buckets: BTreeMap::new(),
        timestamps: 0,
    };
    if groups
        .iter()
        .all(|g| g.low == groups[0].low && g.high == g.low)
    {
        let Some(count) =
            ArrowReader::positional_count(io, &task, req.word_column, req.predicate, req.bypass)
                .await?
        else {
            return Ok(None);
        };
        out.add(groups[0].low, count);
        return Ok(Some(out));
    }
    let Some(counts) =
        ArrowReader::positional_group_counts(io, &task, req.word_column, req.predicate, req.bypass)
            .await?
    else {
        return Ok(None);
    };
    if counts.len() != groups.len() {
        return Ok(None);
    }
    let mut selected = Vec::new();
    let mut offset = 0;
    for (index, (group, (rows, count))) in groups.iter().zip(counts).enumerate() {
        if rows != group.rows || count > u64::from(rows) {
            return Ok(None);
        }
        if group.low == group.high {
            out.add(group.low, count);
        } else if count > 0 {
            if count > 1_048_576 || selected.len() as u64 + count > 2_097_152 {
                return Ok(None);
            }
            let Some(mask) = ArrowReader::position_matching_rows(
                io,
                &task,
                req.word_column,
                index,
                req.predicate,
                1_048_576,
                req.bypass,
            )
            .await?
            else {
                return Ok(None);
            };
            if mask.first_row != offset || mask.rows != rows {
                return Ok(None);
            }
            let start = selected.len();
            for (w, mut bits) in mask.words.into_iter().enumerate() {
                while bits != 0 {
                    let row = w as u64 * 64 + u64::from(bits.trailing_zeros());
                    if row >= u64::from(rows) {
                        return Ok(None);
                    }
                    selected.push(offset + row);
                    bits &= bits - 1;
                }
            }
            if (selected.len() - start) as u64 != count {
                return Ok(None);
            }
        }
        offset += u64::from(rows);
    }
    if !selected.is_empty() {
        let expected = selected.len() as u64;
        task.project_field_ids = vec![field_id];
        let reader = ArrowReaderBuilder::new(io.clone(), iceberg::Runtime::current())
            .with_cache_bypass(req.bypass)
            .build();
        let mut data = reader.read_file_rows(task, selected)?.stream();
        while let Some(batch) = data.try_next().await? {
            if batch.num_columns() != 1 {
                return Ok(None);
            }
            let values = arrow::compute::cast(batch.column(0), &DataType::Int64)?;
            let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
            if values.null_count() != 0 {
                return Ok(None);
            }
            for &raw in values.values() {
                let Some(bucket) = raw
                    .checked_mul(req.ns_per_unit)
                    .and_then(|n| req.grid.bucket(n))
                else {
                    return Ok(None);
                };
                out.add(bucket, 1);
            }
            out.timestamps += batch.num_rows() as u64;
        }
        if out.timestamps != expected {
            return Ok(None);
        }
    }
    Ok(Some(out))
}

impl SiglakeStaticTableProvider {
    pub async fn indexed_time_histogram(
        &self,
        word_column: &str,
        predicate: &Predicate,
        time_column: &str,
        width: i64,
        origin: i64,
        bypass: bool,
    ) -> Result<Option<IndexedHistogram>> {
        use datafusion::catalog::TableProvider;
        let schema = self.schema();
        let Ok(field) = schema.field_with_name(time_column) else {
            return Ok(None);
        };
        let DataType::Timestamp(unit, tz) = field.data_type() else {
            return Ok(None);
        };
        if width <= 0
            || tz
                .as_deref()
                .is_some_and(|s| !matches!(s, "UTC" | "+00:00"))
        {
            return Ok(None);
        }
        let ns_per_unit = match unit {
            TimeUnit::Second => 1_000_000_000,
            TimeUnit::Millisecond => 1_000_000,
            TimeUnit::Microsecond => 1_000,
            TimeUnit::Nanosecond => 1,
        };
        let req = HistogramRequest {
            word_column,
            predicate,
            time_column,
            ns_per_unit,
            adjusted: tz.is_some(),
            grid: Grid { width, origin },
            bypass,
        };
        let (result, reads) = observe_reads(async {
            let Some((io, mut tasks)) = self.position_tasks(word_column).await? else {
                return Ok(None);
            };
            let families: &[&str] = if matches!(req.predicate, Predicate::Phrase(_)) {
                &[
                    siglake_index::positions::phrase_time::PROPERTY,
                    siglake_index::positions::phrases::PROPERTY,
                    siglake_index::positions::phrases::GROUPS_PROPERTY,
                ]
            } else {
                &[
                    siglake_index::frequent::facets::PROPERTY,
                    siglake_index::frequent::PROPERTY,
                    siglake_index::positions::presence::PROPERTY,
                    siglake_index::positions::presence::sparse::PROPERTY,
                ]
            };
            self.attach_catalog_families(&mut tasks, families, req.bypass)
                .await;
            let files = tasks.len();
            let mut total = Counts {
                buckets: BTreeMap::new(),
                timestamps: 0,
            };
            let mut unresolved = Vec::new();
            for task in tasks {
                let counts = task.schema.field_id_by_name(time_column).and_then(|field| {
                    ArrowReader::position_time_counts(
                        &task,
                        word_column,
                        predicate,
                        field,
                        req.grid.width,
                        req.grid.origin,
                    )
                });
                if let Some(buckets) = counts {
                    if total.merge(buckets).is_none() {
                        return Ok(None);
                    }
                } else {
                    unresolved.push(task);
                }
            }
            self.attach_catalog_families(
                &mut unresolved,
                &[siglake_index::positions::LAYOUT],
                bypass,
            )
            .await;
            let (io, req) = (&io, &req);
            let mut pending =
                futures::stream::iter(unresolved.into_iter().map(|t| file_histogram(io, t, req)))
                    .buffer_unordered(8);
            while let Some(value) = pending.try_next().await? {
                let Some(result) = value else { return Ok(None) };
                let Some(timestamps) = total.timestamps.checked_add(result.timestamps) else {
                    return Ok(None);
                };
                total.timestamps = timestamps;
                if total.merge(result.buckets).is_none() {
                    return Ok(None);
                }
            }
            Ok::<_, anyhow::Error>(Some((files, total)))
        })
        .await;
        let Some((files, total)) = result? else {
            return Ok(None);
        };
        let buckets = total
            .buckets
            .into_iter()
            .map(|(b, n)| i64::try_from(n).map(|n| (b, n)))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(IndexedHistogram {
            buckets,
            files,
            files_read: files,
            io: reads,
            timestamp_rows: total.timestamps,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{RecordBatch, TimestampMicrosecondArray};
    use arrow_schema::{Field, Schema};
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use std::{collections::HashMap, sync::Arc};

    #[test]
    fn only_complete_manifest_bounds_determine_one_bucket() {
        use iceberg::scan::ScanFieldBounds::Time;
        let grid = Grid {
            width: 60_000,
            origin: 0,
        };
        let bounds = |min, max, no_nulls| {
            [Time {
                id: 3,
                min,
                max,
                nanos_per_unit: 1000,
                no_nulls,
            }]
        };
        assert_eq!(
            manifest_bucket(&bounds(-59, -1, true), 3, false, 1000, grid),
            Some(-60_000)
        );
        assert_eq!(
            manifest_bucket(&bounds(0, 59, false), 3, true, 1000, grid),
            Some(0)
        );
        assert_eq!(
            manifest_bucket(&bounds(0, 59, false), 3, false, 1000, grid),
            None
        );
        assert_eq!(
            manifest_bucket(&bounds(0, 60, true), 3, true, 1000, grid),
            None
        );
        assert_eq!(
            manifest_bucket(&bounds(0, 59, true), 4, true, 1000, grid),
            None
        );
        assert_eq!(
            manifest_bucket(&bounds(0, 59, true), 3, true, 1, grid),
            None
        );
        assert_eq!(
            manifest_bucket(&bounds(8, 7, true), 3, true, 1000, grid),
            None
        );
        assert_eq!(
            manifest_bucket(&bounds(i64::MAX, i64::MAX, true), 3, true, 1000, grid),
            None
        );
    }
    #[test]
    fn row_group_bounds_follow_timestamp_field_identity_precision_and_nulls() {
        let field = Field::new(
            "Time",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        )
        .with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.into(),
            "17".into(),
        )]));
        let schema = Arc::new(Schema::new(vec![field]));
        let metadata = |last: Option<i64>| {
            let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), None).unwrap();
            for pairs in [vec![Some(-2), Some(-1)], vec![Some(-1), last]] {
                writer
                    .write(
                        &RecordBatch::try_new(
                            schema.clone(),
                            vec![Arc::new(TimestampMicrosecondArray::from(pairs))],
                        )
                        .unwrap(),
                    )
                    .unwrap();
                writer.flush().unwrap();
            }
            writer.close().unwrap()
        };
        let grid = Grid {
            width: 1_000_000,
            origin: 0,
        };
        let good = metadata(Some(1));
        let groups = file_groups(&good, 17, 1000, false, grid).unwrap();
        assert_eq!(
            (groups[0].rows, groups[0].low, groups[0].high),
            (2, -1_000_000, -1_000_000)
        );
        assert_eq!(
            (groups[1].rows, groups[1].low, groups[1].high),
            (2, -1_000_000, 0)
        );
        assert!(file_groups(&good, 18, 1000, false, grid).is_none());
        assert!(file_groups(&good, 17, 1, false, grid).is_none());
        assert!(file_groups(&metadata(None), 17, 1000, false, grid).is_none());
    }
}
