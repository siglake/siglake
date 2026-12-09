//! Project exact equality and timestamp predicates onto a selected file-row set.
use anyhow::{ensure, Result};
use arrow::array::{
    Array, ArrayRef, LargeStringArray, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::datatypes::{DataType, TimeUnit};
use futures::TryStreamExt;
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::io::FileIO;
use iceberg::scan::{FileScanTask, ScanFieldBounds};
use std::ops::Bound;

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum FieldFilter {
    Utf8Equals {
        column: String,
        value: String,
    },
    /// UTC epoch nanoseconds, with the supplied inclusivity at both ends.
    TimestampRange {
        column: String,
        start: Bound<i64>,
        end: Bound<i64>,
    },
}
impl FieldFilter {
    pub fn column(&self) -> &str {
        match self {
            Self::Utf8Equals { column, .. } | Self::TimestampRange { column, .. } => column,
        }
    }
    fn matches_array(&self, array: &ArrayRef) -> Option<Vec<bool>> {
        match self {
            Self::Utf8Equals { value, .. } => {
                macro_rules! matches_text {
                    ($ty:ty) => {
                        array
                            .as_any()
                            .downcast_ref::<$ty>()?
                            .iter()
                            .map(|s| s.is_some_and(|s| s == value))
                            .collect()
                    };
                }
                Some(match array.data_type() {
                    DataType::Utf8 => matches_text!(StringArray),
                    DataType::LargeUtf8 => matches_text!(LargeStringArray),
                    DataType::Utf8View => matches_text!(StringViewArray),
                    _ => return None,
                })
            }
            Self::TimestampRange { start, end, .. } => {
                macro_rules! matches_time {
                    ($ty:ty,$scale:expr) => {
                        array
                            .as_any()
                            .downcast_ref::<$ty>()?
                            .iter()
                            .map(|t| {
                                t.is_some_and(|t| in_range(i128::from(t) * $scale, start, end))
                            })
                            .collect()
                    };
                }
                Some(match array.data_type() {
                    DataType::Timestamp(TimeUnit::Second, _) => {
                        matches_time!(TimestampSecondArray, 1_000_000_000)
                    }
                    DataType::Timestamp(TimeUnit::Millisecond, _) => {
                        matches_time!(TimestampMillisecondArray, 1_000_000)
                    }
                    DataType::Timestamp(TimeUnit::Microsecond, _) => {
                        matches_time!(TimestampMicrosecondArray, 1_000)
                    }
                    DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                        matches_time!(TimestampNanosecondArray, 1)
                    }
                    _ => return None,
                })
            }
        }
    }
}
fn above_start(n: i128, b: &Bound<i64>) -> bool {
    match b {
        Bound::Included(x) => n >= i128::from(*x),
        Bound::Excluded(x) => n > i128::from(*x),
        Bound::Unbounded => true,
    }
}
fn below_end(n: i128, b: &Bound<i64>) -> bool {
    match b {
        Bound::Included(x) => n <= i128::from(*x),
        Bound::Excluded(x) => n < i128::from(*x),
        Bound::Unbounded => true,
    }
}
fn in_range(n: i128, start: &Bound<i64>, end: &Bound<i64>) -> bool {
    above_start(n, start) && below_end(n, end)
}

pub(crate) enum FileCoverage<'a> {
    Empty,
    All,
    Residual(Vec<&'a FieldFilter>),
}

pub(crate) fn coverage<'a>(
    task: &FileScanTask,
    filters: &'a [FieldFilter],
) -> Option<FileCoverage<'a>> {
    let mut residual = Vec::new();
    for filter in filters {
        let field = task.schema.field_by_name(filter.column())?;
        let known = task.field_bounds.iter().find_map(|b| match (b, filter) {
            (
                ScanFieldBounds::Time {
                    id,
                    min,
                    max,
                    nanos_per_unit,
                    no_nulls,
                },
                FieldFilter::TimestampRange { start, end, .. },
            ) if *id == field.id => {
                let lo = i128::from(*min) * i128::from(*nanos_per_unit);
                let hi = i128::from(*max) * i128::from(*nanos_per_unit);
                if !above_start(hi, start) || !below_end(lo, end) {
                    Some(false)
                } else if (*no_nulls || field.required)
                    && in_range(lo, start, end)
                    && in_range(hi, start, end)
                {
                    Some(true)
                } else {
                    None
                }
            }
            (
                ScanFieldBounds::Text {
                    id,
                    value: constant,
                    no_nulls,
                },
                FieldFilter::Utf8Equals { value, .. },
            ) if *id == field.id => {
                if constant != value {
                    Some(false)
                } else if *no_nulls || field.required {
                    Some(true)
                } else {
                    None
                }
            }
            _ => None,
        });
        match known {
            Some(false) => return Some(FileCoverage::Empty),
            Some(true) => {}
            None => residual.push(filter),
        }
    }
    Some(if residual.is_empty() {
        FileCoverage::All
    } else {
        FileCoverage::Residual(residual)
    })
}

/// Return the exact surviving file-relative ordinals in ascending physical order.
pub async fn filter_file_rows(
    io: &FileIO,
    task: &FileScanTask,
    rows: &[u64],
    filters: &[FieldFilter],
    bypass: bool,
) -> Result<Option<Vec<u64>>> {
    Ok(
        filter_file_rows_with_metrics(io, task, rows, filters, bypass)
            .await?
            .map(|(rows, _)| rows),
    )
}

/// Physical projections and their actual file-reader counters.
pub async fn filter_file_rows_with_metrics(
    io: &FileIO,
    task: &FileScanTask,
    rows: &[u64],
    filters: &[FieldFilter],
    bypass: bool,
) -> Result<Option<(Vec<u64>, iceberg::arrow::ScanMetrics)>> {
    if task.start != 0
        || task.length != task.file_size_in_bytes
        || task.predicate.is_some()
        || !task.deletes.is_empty()
        || rows.windows(2).any(|w| w[0] >= w[1])
        || rows
            .last()
            .is_some_and(|last| *last >= task.record_count.unwrap_or(0))
    {
        return Ok(None);
    }
    if rows.is_empty() {
        return Ok(Some((Vec::new(), Default::default())));
    }
    let Some(c) = coverage(task, filters) else {
        return Ok(None);
    };
    let filters = match c {
        FileCoverage::Empty => return Ok(Some((Vec::new(), Default::default()))),
        FileCoverage::All => return Ok(Some((rows.to_vec(), Default::default()))),
        FileCoverage::Residual(v) => v,
    };
    let mut selected = task.clone();
    selected.project_field_ids = filters
        .iter()
        .filter_map(|f| task.schema.field_id_by_name(f.column()))
        .collect();
    selected.project_field_ids.sort_unstable();
    selected.project_field_ids.dedup();
    let reader = ArrowReaderBuilder::new(io.clone(), iceberg::Runtime::current())
        .with_cache_bypass(bypass)
        .build();
    let scan = reader.read_file_rows(selected, rows.to_vec())?;
    let metrics = scan.metrics().clone();
    let mut stream = scan.stream();
    let mut offset = 0;
    let mut result = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        let end = offset + batch.num_rows();
        ensure!(
            end <= rows.len(),
            "selected field projection exceeded requested rows"
        );
        let mut keep = vec![true; batch.num_rows()];
        for f in &filters {
            let Some(matches) = batch
                .column_by_name(f.column())
                .and_then(|a| f.matches_array(a))
            else {
                return Ok(None);
            };
            for (k, m) in keep.iter_mut().zip(matches) {
                *k &= m;
            }
        }
        result.extend(
            rows[offset..end]
                .iter()
                .zip(keep)
                .filter_map(|(&i, ok)| ok.then_some(i)),
        );
        offset = end;
    }
    ensure!(
        offset == rows.len(),
        "selected field projection returned a different row count"
    );
    Ok(Some((result, metrics)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    #[test]
    fn timestamps_preserve_units_nulls_and_open_bounds() {
        let column: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![
            Some(-1),
            None,
            Some(0),
            Some(1),
            Some(i64::MAX),
        ]));
        let filter = FieldFilter::TimestampRange {
            column: "time".into(),
            start: Bound::Included(-1000),
            end: Bound::Excluded(1000),
        };
        assert_eq!(
            filter.matches_array(&column),
            Some(vec![true, false, true, false, false])
        );
        let text: ArrayRef = Arc::new(StringArray::from(vec![Some("value"), None, Some("Value")]));
        assert_eq!(
            FieldFilter::Utf8Equals {
                column: "service".into(),
                value: "value".into()
            }
            .matches_array(&text),
            Some(vec![true, false, false])
        );
    }
}

#[derive(Default)]
pub(crate) struct FilteredCount {
    pub count: u64,
    pub examined: u64,
    pub reads: u64,
    pub index: u64,
    pub footer: u64,
    pub data: u64,
    pub other: u64,
}

/// Intersect exact word masks with equalities not already established by file bounds.
pub(crate) fn catalog_filtered_count(
    task: &FileScanTask,
    column: &str,
    text: &siglake_index::positions::Predicate,
    residual: &[&FieldFilter],
) -> Option<u64> {
    let checks = residual
        .iter()
        .map(|filter| {
            let FieldFilter::Utf8Equals { column, value } = filter else {
                return None;
            };
            let field = task.schema.field_by_name(column)?;
            matches!(
                field.field_type.as_ref(),
                iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::String)
            )
            .then(|| (field.id, vec![value.clone()]))
        })
        .collect::<Option<Vec<_>>>()?;
    let counts =
        iceberg::arrow::ArrowReader::position_facet_counts(task, column, text, &[], &checks)?;
    Some(counts.values().next().copied().unwrap_or(0))
}

pub(crate) async fn count_filtered_file(
    io: &FileIO,
    task: &FileScanTask,
    column: &str,
    text: &siglake_index::positions::Predicate,
    filters: &[FieldFilter],
    bypass: bool,
) -> Result<Option<FilteredCount>> {
    use iceberg::arrow::ArrowReader;
    use std::sync::atomic::Ordering::Relaxed;
    let Some(scope) = coverage(task, filters) else {
        return Ok(None);
    };
    let mut result = FilteredCount::default();
    let FileCoverage::Residual(residual) = scope else {
        if matches!(scope, FileCoverage::All) {
            let Some(count) = ArrowReader::positional_count(io, task, column, text, bypass).await?
            else {
                return Ok(None);
            };
            result.count = count;
        }
        return Ok(Some(result));
    };
    if let Some(count) = catalog_filtered_count(task, column, text, &residual) {
        result.count = count;
        return Ok(Some(result));
    }
    let Some(reader) = ArrowReader::position_reader(io, task, column, bypass).await? else {
        return Ok(None);
    };
    for group in 0..reader.groups().len() {
        let Some(matched) = reader.matching_rows(group, text, 4_194_304).await? else {
            return Ok(None);
        };
        let mut ordinals = Vec::new();
        for (i, mut bits) in matched.words.into_iter().enumerate() {
            while bits != 0 {
                ordinals
                    .push(matched.first_row + (i * 64) as u64 + u64::from(bits.trailing_zeros()));
                bits &= bits - 1;
            }
        }
        result.examined += ordinals.len() as u64;
        // The independent Parquet scan reports all worker reads. Isolate the
        // projection so its synchronous reads cannot also enter the caller's scope.
        let (projected, _) = iceberg::io::read_observability::observe_reads(
            filter_file_rows_with_metrics(io, task, &ordinals, filters, bypass),
        )
        .await;
        let Some((survivors, metrics)) = projected? else {
            return Ok(None);
        };
        let c = metrics.scan_counters();
        result.count += survivors.len() as u64;
        result.reads += c.object_store_reads.load(Relaxed);
        result.index += c.bytes_index.load(Relaxed);
        result.footer += c.bytes_footer.load(Relaxed);
        result.data += c.bytes_data.load(Relaxed);
        result.other += c.bytes_other.load(Relaxed);
    }
    Ok(Some(result))
}
