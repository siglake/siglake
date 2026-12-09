//! Evaluate the original SQL filter on just the files without an exact index answer.
use super::{FileTextPredicate, IndexedTermCount};
use arrow_array::{Array, BooleanArray};
use arrow_schema::Schema;
use datafusion::physical_expr::PhysicalExpr;
use futures::TryStreamExt;
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::io::{read_observability::ScopedReads, FileIO};
use iceberg::scan::FileScanTask;
use std::sync::{atomic::Ordering::Relaxed, Arc};

pub type CompileFilter<'a> = dyn Fn(&Schema) -> Option<Arc<dyn PhysicalExpr>> + Send + Sync + 'a;

pub(super) async fn scan(
    io: &FileIO,
    mut tasks: Vec<FileScanTask>,
    column: &str,
    predicate: &FileTextPredicate,
    bypass: bool,
    compile: &CompileFilter<'_>,
) -> iceberg::Result<Option<IndexedTermCount>> {
    let filters = match predicate {
        FileTextPredicate::FilteredPositions { filters, .. } => filters.as_slice(),
        _ => &[],
    };
    let mut expected = 0u64;
    for task in &mut tasks {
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
        let Some(mut ids) = std::iter::once(column)
            .chain(filters.iter().map(|f| f.column()))
            .map(|name| task.schema.field_id_by_name(name))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        ids.sort_unstable();
        ids.dedup();
        task.project_field_ids = ids;
    }
    let files = tasks.len() as u64;
    let reader = ArrowReaderBuilder::new(io.clone(), iceberg::Runtime::current())
        .with_cache_bypass(bypass)
        .build()
        .read(Box::pin(futures::stream::iter(tasks.into_iter().map(Ok))))?;
    let scan = reader.metrics().clone();
    let mut batches = reader.stream();
    let mut filter = None;
    let mut examined = 0u64;
    let mut rows = 0u64;
    while let Some(batch) = batches.try_next().await? {
        // Batches may originate from different schema generations.
        let schema = batch.schema();
        if filter
            .as_ref()
            .is_none_or(|(previous, _)| previous != &schema)
        {
            let Some(expr) = compile(&schema) else {
                return Ok(None);
            };
            filter = Some((schema, expr));
        }
        let expr = &filter.as_ref().unwrap().1;
        let Ok(mask) = expr
            .evaluate(&batch)
            .and_then(|v| v.into_array(batch.num_rows()))
        else {
            return Ok(None);
        };
        let Some(mask) = mask.as_any().downcast_ref::<BooleanArray>() else {
            return Ok(None);
        };
        let Some(n) = examined
            .checked_add(batch.num_rows() as u64)
            .filter(|n| *n <= expected)
        else {
            return Ok(None);
        };
        examined = n;
        rows += mask.true_count() as u64;
    }
    if examined != expected {
        return Ok(None);
    }
    let counters = scan.scan_counters();
    Ok(Some(IndexedTermCount {
        rows,
        files,
        examined,
        data_bytes: counters.bytes_data.load(Relaxed),
        io: ScopedReads {
            reads: counters.object_store_reads.load(Relaxed),
            index: counters.bytes_index.load(Relaxed),
            footer: counters.bytes_footer.load(Relaxed),
            other: counters.bytes_other.load(Relaxed),
        },
        scan,
    }))
}
