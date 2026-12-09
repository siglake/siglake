//! Constant-score prefix matches tie by physical file and row address.
use anyhow::{ensure, Result};
use arrow::array::{Array, Float64Array, StringArray, UInt32Array};
use arrow::compute::{concat_batches, take};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use futures::TryStreamExt;
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::io::FileIO;
use iceberg::scan::FileScanTask;
use siglake_bloom::full_text::{fold, words};
use std::sync::Arc;

const MAX_PROBE_ROWS: usize = 8192;

pub(super) async fn probe(
    io: &FileIO,
    tasks: &[FileScanTask],
    column: &str,
    prefix: &str,
    (fields, output): (&[String], &SchemaRef),
    k: usize,
    bypass: bool,
) -> Result<Option<RecordBatch>> {
    let Some(task) = tasks.first() else {
        return Ok(None);
    };
    if prefix.is_empty()
        || fields.len() > 6
        || std::env::var("SIGLAKE_PREFIX_TOP_K_PROBE").is_ok_and(|v| v == "0")
    {
        return Ok(None);
    }
    let Some(total) = task.record_count else {
        return Ok(None);
    };
    if task.start != 0
        || task.length != task.file_size_in_bytes
        || task.predicate.is_some()
        || !task.deletes.is_empty()
    {
        return Ok(None);
    }
    let mut task = task.clone();
    let Some(mut ids) = fields
        .iter()
        .map(|f| task.schema.field_id_by_name(f))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some(word_id) = task.schema.field_id_by_name(column) else {
        return Ok(None);
    };
    if !ids.contains(&word_id) {
        ids.push(word_id);
    }
    task.project_field_ids = ids;
    let window = k
        .saturating_mul(64)
        .clamp(128, MAX_PROBE_ROWS)
        .next_power_of_two() as u64;
    let end = total.min(window);
    if end == 0 {
        return Ok(None);
    }
    let reader = ArrowReaderBuilder::new(io.clone(), iceberg::Runtime::current())
        .with_cache_bypass(bypass)
        .build();
    let batches = reader
        .read_file_rows(task, (0..end).collect())?
        .stream()
        .try_collect::<Vec<_>>()
        .await?;
    ensure!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>() == end as usize,
        "incomplete prefix probe"
    );

    // No unseen row can outrank k earlier hits with the same constant score.
    // Otherwise only an exhaustive scan of the sole file proves completeness.
    project_hits(
        &batches,
        column,
        prefix,
        fields,
        output,
        k,
        tasks.len() == 1 && end == total,
    )
}

fn project_hits(
    batches: &[RecordBatch],
    column: &str,
    prefix: &str,
    fields: &[String],
    output: &SchemaRef,
    k: usize,
    exhaustive: bool,
) -> Result<Option<RecordBatch>> {
    let mut count = 0;
    let mut chunks = Vec::new();
    for batch in batches {
        let Some(values) = batch
            .column_by_name(column)
            .and_then(|a| a.as_any().downcast_ref::<StringArray>())
        else {
            return Ok(None);
        };
        let ids = UInt32Array::from_iter_values(
            values
                .iter()
                .enumerate()
                .filter_map(|(i, value)| {
                    value
                        .filter(|text| words(text).any(|word| fold(word).starts_with(prefix)))
                        .map(|_| i as u32)
                })
                .take(k - count),
        );
        if ids.is_empty() {
            continue;
        }
        let mut columns = Vec::with_capacity(fields.len() + 1);
        for field in fields {
            let Some(source) = batch.column_by_name(field) else {
                return Ok(None);
            };
            columns.push(take(source.as_ref(), &ids, None)?);
        }
        columns.push(Arc::new(Float64Array::from_value(1.0, ids.len())));
        count += ids.len();
        chunks.push(RecordBatch::try_new(output.clone(), columns)?);
        if count == k {
            break;
        }
    }
    if count < k && !exhaustive {
        return Ok(None);
    }
    Ok(Some(concat_batches(output, &chunks)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};

    #[test]
    fn ties_preserve_source_rows_across_batches_and_fallback_requires_proof() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
        let output = Arc::new(Schema::new(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("score", DataType::Float64, false),
        ]));
        let batch = |v: Vec<Option<&str>>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(v))])
        };
        let rows = vec![
            batch(vec![
                None,
                Some("disconnected"),
                Some("CONN"),
                Some("éconn"),
            ])?,
            batch(vec![Some("_connect"), Some("CONNECTED"), Some("İstanbul")])?,
        ];
        let fields = ["text".to_owned()];
        let hits = project_hits(&rows, "text", "conn", &fields, &output, 2, false)?.unwrap();
        let values = hits
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            values.iter().collect::<Vec<_>>(),
            vec![Some("CONN"), Some("_connect")]
        );
        assert_eq!(
            hits.column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .values(),
            &[1.0, 1.0]
        );
        assert!(project_hits(&rows, "text", "conn", &fields, &output, 4, false)?.is_none());
        assert_eq!(
            project_hits(&rows, "text", "conn", &fields, &output, 4, true)?
                .unwrap()
                .num_rows(),
            3
        );
        assert_eq!(
            project_hits(&rows, "text", "i\u{307}", &fields, &output, 1, false)?
                .unwrap()
                .num_rows(),
            1
        );
        assert_eq!(
            project_hits(&rows, "text", "absent", &fields, &output, 4, true)?
                .unwrap()
                .num_rows(),
            0
        );
        Ok(())
    }
}
