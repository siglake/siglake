//! Exact window counts and fixed-width histograms from field-bound time metadata.
use std::collections::BTreeMap;

use super::SiglakeStaticTableProvider;
use crate::filtered_time::{timestamp_column_index, IndexedHistogram};
use crate::iceberg::{raw_page_load_metadata_sized, TimeBounds};
use futures::{stream, StreamExt, TryStreamExt};
use iceberg::io::read_observability::observe_reads;
use iceberg::io::FileIO;
use iceberg::scan::{FileScanTask, ScanFieldBounds};
use iceberg::spec::{DataFileFormat, PrimitiveType, Type};
use serde::Deserialize;

#[derive(Clone, Copy)]
struct Window {
    start: Option<i64>,
    end: Option<i64>,
    grid: Option<(i64, i64)>,
}

impl Window {
    /// The whole inclusive range is outside the predicate, or belongs in one output bucket.
    fn classify(self, low: i64, high: i64) -> Option<Option<i64>> {
        if low > high {
            return None;
        }
        if self.start.is_some_and(|v| high < v) || self.end.is_some_and(|v| low >= v) {
            return Some(None);
        }
        if self.start.is_some_and(|v| low < v) || self.end.is_some_and(|v| high >= v) {
            return None;
        }
        let Some((width, origin)) = self.grid else {
            return Some(Some(0));
        };
        let width = i128::from(width);
        let origin = i128::from(origin);
        let bucket = |t| (i128::from(t) - origin).div_euclid(width) * width + origin;
        let b = bucket(low);
        (b == bucket(high))
            .then(|| i64::try_from(b).ok())
            .flatten()
            .map(Some)
    }
}

#[derive(Deserialize)]
struct FooterBuckets {
    field_id: i32,
    field: String,
    base_ns: i64,
    nulls: u64,
    buckets: BTreeMap<i64, u64>,
}

fn footer_counts(
    raw: &str,
    id: i32,
    name: &str,
    rows: u64,
    window: Window,
) -> Option<BTreeMap<i64, u64>> {
    let footer: FooterBuckets = serde_json::from_str(raw).ok()?;
    if footer.field_id != id
        || footer.field != name
        || footer.nulls != 0
        || footer.base_ns != siglake_bloom::TIME_BUCKET_BASE_NS
    {
        return None;
    }
    let mut total = 0u64;
    let mut out = BTreeMap::<i64, u64>::new();
    for (start, count) in footer.buckets {
        if start.rem_euclid(footer.base_ns) != 0 {
            return None;
        }
        total = total.checked_add(count)?;
        let end = start.checked_add(footer.base_ns - 1)?;
        if let Some(bucket) = window.classify(start, end)? {
            let n = out.entry(bucket).or_default();
            *n = n.checked_add(count)?;
        }
    }
    (total == rows).then_some(out)
}

struct FileCounts {
    counts: BTreeMap<i64, u64>,
    read_footer: bool,
}

async fn file_counts(
    io: &FileIO,
    task: FileScanTask,
    name: &str,
    window: Window,
) -> anyhow::Result<Option<FileCounts>> {
    if !task.deletes.is_empty()
        || task.predicate.is_some()
        || task.start != 0
        || task.length != task.file_size_in_bytes
        || task.data_file_format != DataFileFormat::Parquet
    {
        return Ok(None);
    }
    let (Some(rows), Some(field)) = (
        task.record_count,
        task.schema
            .as_struct()
            .fields()
            .iter()
            .find(|f| f.name == name),
    ) else {
        return Ok(None);
    };
    let (unit, adjusted) = match field.field_type.as_ref() {
        Type::Primitive(PrimitiveType::Timestamp) => (1000, false),
        Type::Primitive(PrimitiveType::Timestamptz) => (1000, true),
        Type::Primitive(PrimitiveType::TimestampNs) => (1, false),
        Type::Primitive(PrimitiveType::TimestamptzNs) => (1, true),
        _ => return Ok(None),
    };
    for b in &task.field_bounds {
        if let ScanFieldBounds::Time {
            id,
            min,
            max,
            nanos_per_unit,
            no_nulls,
        } = b
        {
            if field.id != *id
                || unit != i64::from(*nanos_per_unit)
                || !(*no_nulls || field.required)
            {
                continue;
            }
            if let (Some(low), Some(high)) = (min.checked_mul(unit), max.checked_mul(unit)) {
                if let Some(bucket) = window.classify(low, high) {
                    return Ok(Some(FileCounts {
                        counts: bucket.into_iter().map(|b| (b, rows)).collect(),
                        read_footer: false,
                    }));
                }
            }
        }
    }
    let input = io.new_input(task.data_file_path())?;
    let meta = raw_page_load_metadata_sized(&input, task.file_size_in_bytes).await?;
    let footer = meta.file_metadata();
    if u64::try_from(footer.num_rows()).ok() != Some(rows) {
        return Ok(None);
    }
    let Some(index) = timestamp_column_index(&meta, field.id, unit, adjusted) else {
        return Ok(None);
    };
    if footer.schema_descr().column(index).path().parts() != [name] {
        return Ok(None);
    }
    let key = if name == crate::CANONICAL_EVENT_TIME_FIELD {
        siglake_bloom::TIME_BUCKETS_KV_KEY
    } else {
        siglake_bloom::MAPPED_TIME_BUCKETS_KV_KEY
    };
    let raw = footer
        .key_value_metadata()
        .and_then(|entries| entries.iter().find(|e| e.key == key))
        .and_then(|e| e.value.as_deref());
    Ok(raw
        .and_then(|raw| footer_counts(raw, field.id, name, rows, window))
        .map(|counts| FileCounts {
            counts,
            read_footer: true,
        }))
}

impl SiglakeStaticTableProvider {
    /// Read only summaries of the requested physical clock, in the query's pinned snapshot.
    pub async fn mapped_time_buckets(
        &self,
        column: &str,
        bounds: Option<TimeBounds>,
        grid: Option<(i64, i64)>,
    ) -> anyhow::Result<Option<IndexedHistogram>> {
        if grid.is_some_and(|(width, _)| width <= 0) {
            return Ok(None);
        }
        let nanos = |t: Option<chrono::DateTime<chrono::Utc>>| match t {
            Some(t) => t.timestamp_nanos_opt().map(Some),
            None => Some(None),
        };
        let (Some(start), Some(end)) = (
            nanos(bounds.and_then(|b| b.start)),
            nanos(bounds.and_then(|b| b.end)),
        ) else {
            return Ok(None);
        };
        let window = Window { start, end, grid };
        let (result, io) = observe_reads(async {
            let mut scan = self.table.scan().select([column]);
            if let Some(id) = self.snapshot_id {
                scan = scan.snapshot_id(id);
            }
            let tasks = scan
                .build()?
                .plan_files()
                .await?
                .try_collect::<Vec<_>>()
                .await?;
            let files = tasks.len();
            let mut pending = stream::iter(
                tasks
                    .into_iter()
                    .map(|task| file_counts(self.table.file_io(), task, column, window)),
            )
            .buffer_unordered(8);
            let mut counts = BTreeMap::<i64, i64>::new();
            let mut files_read = 0usize;
            while let Some(part) = pending.try_next().await? {
                let Some(part) = part else { return Ok(None) };
                files_read += usize::from(part.read_footer);
                for (bucket, n) in part.counts {
                    if n == 0 {
                        continue;
                    }
                    let entry = counts.entry(bucket).or_default();
                    let Some(added) = i64::try_from(n).ok().and_then(|v| entry.checked_add(v))
                    else {
                        return Ok(None);
                    };
                    *entry = added;
                }
                if counts.len() > 65536 {
                    return Ok(None);
                }
            }
            Ok::<_, anyhow::Error>(Some((files, files_read, counts)))
        })
        .await;
        Ok(result?.map(|(files, files_read, counts)| IndexedHistogram {
            buckets: counts.into_iter().collect(),
            files,
            files_read,
            io,
            timestamp_rows: 0,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mapped_footer_proves_clock_rows_and_bucket_coverage() {
        let base = siglake_bloom::TIME_BUCKET_BASE_NS;
        let raw=serde_json::json!({"field_id":9,"field":"Clock","nulls":0,"base_ns":base,"buckets":{"0":2,base.to_string():3}}).to_string();
        let win = Window {
            start: Some(base),
            end: Some(2 * base),
            grid: Some((base, 0)),
        };
        assert_eq!(
            footer_counts(&raw, 9, "Clock", 5, win),
            Some(BTreeMap::from([(base, 3)]))
        );
        assert!(footer_counts(&raw, 10, "Clock", 5, win).is_none());
        assert!(footer_counts(&raw, 9, "clock", 5, win).is_none());
        assert!(footer_counts(&raw, 9, "Clock", 6, win).is_none());
        assert!(footer_counts(
            &raw,
            9,
            "Clock",
            5,
            Window {
                start: Some(1),
                ..win
            }
        )
        .is_none());
        assert!(footer_counts(
            &raw,
            9,
            "Clock",
            5,
            Window {
                grid: Some((base / 2, 0)),
                ..win
            }
        )
        .is_none());
        let nullable = raw.replace(r#""nulls":0"#, r#""nulls":1"#);
        assert!(footer_counts(&nullable, 9, "Clock", 5, win).is_none());
    }
}
