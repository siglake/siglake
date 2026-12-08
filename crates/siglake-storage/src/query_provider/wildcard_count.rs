//! Count broad word patterns from verified whole-file metadata and uncovered text columns.
use super::IndexedTermCount;
use arrow_array::{Array, LargeStringArray, StringArray, StringViewArray};
use futures::TryStreamExt;
use iceberg::arrow::{ArrowReader, ArrowReaderBuilder};
use iceberg::io::{read_observability::ScopedReads, FileIO};
use iceberg::scan::FileScanTask;
use siglake_bloom::full_text::WordPattern;
use siglake_index::positions::Predicate;
use std::sync::atomic::Ordering::Relaxed;

pub(super) async fn count(
    io: &FileIO,
    tasks: &[FileScanTask],
    column: &str,
    predicate: &Predicate,
    pattern: &WordPattern,
    bypass: bool,
) -> iceberg::Result<Option<IndexedTermCount>> {
    let mut result = IndexedTermCount {
        rows: 0,
        files: tasks.len() as u64,
        examined: 0,
        data_bytes: 0,
        scan: Default::default(),
        io: ScopedReads::default(),
    };
    let mut missing = Vec::new();
    let mut expected = 0u64;
    for task in tasks {
        if let Some(n) = ArrowReader::catalog_frequency_count(task, column, predicate) {
            let Some(rows) = result.rows.checked_add(n) else {
                return Ok(None);
            };
            result.rows = rows;
        } else {
            if !task.deletes.is_empty()
                || task.predicate.is_some()
                || task.start != 0
                || task.length != task.file_size_in_bytes
            {
                return Ok(None);
            }
            let Some(n) = task.record_count.and_then(|n| expected.checked_add(n)) else {
                return Ok(None);
            };
            expected = n;
            missing.push(task);
        }
    }
    if missing.is_empty() {
        return Ok(Some(result));
    }
    if missing.len() == tasks.len() {
        return Ok(None);
    }

    let tasks = missing.into_iter().cloned().map(Ok).collect::<Vec<_>>();
    let scan = ArrowReaderBuilder::new(io.clone(), iceberg::Runtime::current())
        .with_cache_bypass(bypass)
        .build()
        .read(Box::pin(futures::stream::iter(tasks)))?;
    result.scan = scan.metrics().clone();
    let mut batches = scan.stream();
    while let Some(batch) = batches.try_next().await? {
        let Some(array) = batch.column_by_name(column) else {
            return Ok(None);
        };
        let Some(matches) = matches(array.as_ref(), pattern) else {
            return Ok(None);
        };
        let Some(rows) = result.rows.checked_add(matches) else {
            return Ok(None);
        };
        result.rows = rows;
        let Some(examined) = result.examined.checked_add(batch.num_rows() as u64) else {
            return Ok(None);
        };
        result.examined = examined;
    }
    if result.examined != expected {
        return Ok(None);
    }
    let metrics = result.scan.scan_counters();
    result.data_bytes = metrics.bytes_data.load(Relaxed);
    result.io = ScopedReads {
        reads: metrics.object_store_reads.load(Relaxed),
        index: metrics.bytes_index.load(Relaxed),
        other: metrics.bytes_other.load(Relaxed),
        footer: metrics.bytes_footer.load(Relaxed),
    };
    Ok(Some(result))
}

fn matches(array: &dyn Array, pattern: &WordPattern) -> Option<u64> {
    fn count<'a>(values: impl Iterator<Item = Option<&'a str>>, pattern: &WordPattern) -> u64 {
        values
            .flatten()
            .filter(|value| pattern.matches_text(value))
            .count() as u64
    }
    if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
        return Some(count(a.iter(), pattern));
    }
    if let Some(a) = array.as_any().downcast_ref::<StringViewArray>() {
        return Some(count(a.iter(), pattern));
    }
    let a = array.as_any().downcast_ref::<LargeStringArray>()?;
    Some(count(a.iter(), pattern))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uncovered_nullable_text_columns_use_exact_word_boundaries() {
        let values = [
            None,
            Some("Café-later"),
            Some("east NNEC west"),
            Some("n.nec"),
            Some("nNeCtion"),
        ];
        let pattern = WordPattern::new("*nnec*").unwrap();
        assert_eq!(matches(&StringArray::from_iter(values), &pattern), Some(2));
        assert_eq!(
            matches(&StringViewArray::from_iter(values), &pattern),
            Some(2)
        );
        assert_eq!(
            matches(&LargeStringArray::from_iter(values), &pattern),
            Some(2)
        );
        let wrong = arrow_array::Int32Array::from(vec![1, 2]);
        assert_eq!(matches(&wrong, &pattern), None);
    }
}
