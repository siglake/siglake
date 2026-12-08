//! A LIMIT without an ordering contract may return any qualifying physical rows.
//! Evaluate its original filter and projection over a bounded immutable file prefix.
use super::ordered_probe::Attempt;
use super::*;
use crate::midflight::PlanRuntimeStats;
use arrow_array::RecordBatch;
use datafusion::datasource::{provider_as_source, source_as_provider, MemTable};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::logical_expr::logical_plan::{FetchType, SkipType};
use datafusion::logical_expr::LogicalPlanBuilder;
use iceberg::io::read_observability::ScopedReads;
use std::collections::BTreeSet;
use std::sync::atomic::Ordering::Relaxed;

const MAX_PREFIX_BYTES: usize = 16 * 1024 * 1024;

fn storage_cost(
    plan: ScopedReads,
    file: Option<&siglake_storage::FilePreview>,
) -> PlanRuntimeStats {
    let mut cost = PlanRuntimeStats {
        object_store_reads: plan.reads,
        bytes_footer: plan.footer,
        bytes_index: plan.index,
        bytes_other: plan.other,
        bytes_scanned: plan.footer + plan.index + plan.other,
        ..Default::default()
    };
    if let Some(f) = file {
        let c = f.io.scan_counters();
        cost.file_attributions.push(f.attribution.clone());
        cost.files_planned = 1;
        cost.files_read = c.files_read.load(Relaxed);
        cost.planned_bytes = f.file_bytes;
        cost.planned_rows = f.file_rows;
        cost.leaf_output_rows = f.rows as u64;
        cost.decoded_bytes = f.decoded as u64;
        cost.row_groups_considered = c.row_groups_considered.load(Relaxed);
        cost.row_groups_read = c.row_groups_read.load(Relaxed);
        cost.rows_pruned_selection = c.rows_pruned_selection.load(Relaxed);
        cost.bytes_index += c.bytes_index.load(Relaxed);
        cost.bytes_footer += c.bytes_footer.load(Relaxed);
        cost.bytes_other += c.bytes_other.load(Relaxed);
        cost.bytes_data = c.bytes_data.load(Relaxed);
        cost.bytes_data_requested = c.bytes_data_requested.load(Relaxed);
        cost.object_store_reads += c.object_store_reads.load(Relaxed);
        cost.bytes_scanned += f.io.bytes_read();
    }
    cost
}

pub(super) async fn run(
    df: &DataFrame,
    limits: &ResolvedLimits,
) -> Result<Option<Attempt>, ApiError> {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    if !limits.circuit_breakers
        || !*ENABLED
            .get_or_init(|| std::env::var("SIGLAKE_UNORDERED_PAGE_PREFIX").as_deref() == Ok("1"))
    {
        return Ok(None);
    }
    run_enabled(df, limits).await
}

async fn run_enabled(df: &DataFrame, limits: &ResolvedLimits) -> Result<Option<Attempt>, ApiError> {
    let LogicalPlan::Limit(limit) = df.logical_plan() else {
        return Ok(None);
    };
    let (Ok(SkipType::Literal(0)), Ok(FetchType::Literal(Some(take @ 1..=512)))) =
        (limit.get_skip_type(), limit.get_fetch_type())
    else {
        return Ok(None);
    };
    let LogicalPlan::Projection(project) = limit.input.as_ref() else {
        return Ok(None);
    };
    let LogicalPlan::Filter(filter) = project.input.as_ref() else {
        return Ok(None);
    };
    let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
        return Ok(None);
    };
    if scan.fetch.is_some()
        || !scan.filters.is_empty()
        || !ordered_probe::row_predicate(&filter.predicate)
        || !project
            .expr
            .iter()
            .all(|e| unwrap_alias_to_column(e).is_some())
    {
        return Ok(None);
    }
    let fields: BTreeSet<_> = project
        .expr
        .iter()
        .chain([&filter.predicate])
        .flat_map(|e| e.column_refs())
        .map(|c| c.name.clone())
        .collect();
    if fields.is_empty() || fields.len() > 8 {
        return Ok(None);
    }
    let Ok(provider) = source_as_provider(&scan.source) else {
        return Ok(None);
    };
    let Some(table) = provider
        .as_any()
        .downcast_ref::<siglake_storage::SiglakeStaticTableProvider>()
    else {
        return Ok(None);
    };
    let fields = fields.into_iter().collect::<Vec<_>>();
    let source_schema = provider.schema();
    if !fields.iter().all(|f| {
        source_schema.field_with_name(f).is_ok_and(|v| {
            matches!(
                v.data_type(),
                arrow_schema::DataType::Utf8
                    | arrow_schema::DataType::Int64
                    | arrow_schema::DataType::Int32
                    | arrow_schema::DataType::UInt32
                    | arrow_schema::DataType::Boolean
                    | arrow_schema::DataType::Timestamp(_, _)
            )
        })
    }) {
        return Ok(None);
    }
    let prefix = if filter.predicate.column_refs().len() >= 3 {
        32768
    } else {
        8192
    };
    if limits.max_rows_scanned < 2 * prefix || limits.max_bytes_scanned < MAX_PREFIX_BYTES as u64 {
        return Ok(None);
    }
    let task = crate::midflight::task_ctx_for(df);
    let reservation = MemoryConsumer::new("filtered file preview").register(task.memory_pool());
    if reservation.try_grow(MAX_PREFIX_BYTES).is_err() {
        return Ok(None);
    }
    let bypass = task
        .session_config()
        .get_extension::<siglake_storage::OrderedScanTuning>()
        .is_some_and(|c| c.bypass_reader_caches);
    let started = Instant::now();
    let scope = indexed_filtered_fields(&filter.predicate, filter.input.schema());
    let maximum = (limits.max_rows_scanned / 2).min(131_072);
    let (state, _) = df.clone().into_parts();
    let mut predicate: Option<Arc<dyn datafusion::physical_expr::PhysicalExpr>> = None;
    let filter_batch = |batch: &RecordBatch| -> datafusion::common::Result<RecordBatch> {
        if predicate.is_none() {
            let schema = DFSchema::try_from_qualified_schema(
                scan.table_name.clone(),
                batch.schema().as_ref(),
            )?;
            predicate = Some(state.create_physical_expr(filter.predicate.clone(), &schema)?);
        }
        let mask = predicate
            .as_ref()
            .unwrap()
            .evaluate(batch)?
            .into_array(batch.num_rows())?;
        let mask = mask
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "file preview predicate must be boolean".into(),
                )
            })?;
        Ok(datafusion::arrow::compute::filter_record_batch(
            batch, mask,
        )?)
    };
    let (planning, file) = table
        .preview_file_pages(
            &fields,
            take,
            prefix,
            maximum,
            scope.as_ref().map(|(name, pred)| (*name, pred)),
            MAX_PREFIX_BYTES,
            bypass,
            filter_batch,
        )
        .await
        .map_err(ApiError::internal)?;
    let work = storage_cost(planning, file.as_ref());
    let Some(file) = file else {
        return Ok(Some(Attempt::Short(work, started.elapsed())));
    };
    let Some(batch) = file.batches.first() else {
        return Ok(Some(Attempt::Short(work, started.elapsed())));
    };
    let schema = batch.schema();
    if !fields.iter().all(|name| {
        schema
            .field_with_name(name)
            .ok()
            .zip(source_schema.field_with_name(name).ok())
            .is_some_and(|(a, b)| a.data_type() == b.data_type())
    }) {
        return Ok(Some(Attempt::Short(work, started.elapsed())));
    }
    let mem = MemTable::try_new(schema, vec![file.batches]).map_err(ApiError::internal)?;
    let plan = LogicalPlanBuilder::scan(
        scan.table_name.clone(),
        provider_as_source(Arc::new(mem)),
        None,
    )
    .and_then(|x| x.project(project.expr.clone()))
    .and_then(|x| x.limit(0, Some(take)))
    .and_then(|x| x.build())
    .map_err(ApiError::internal)?;
    let candidate = DataFrame::new(state, plan);
    let plan = candidate
        .create_physical_plan()
        .await
        .map_err(ApiError::internal)?;
    let collected = crate::midflight::collect_plan_with_rows_scanned_cap_routed(
        plan.clone(),
        task,
        limits.max_rows_scanned,
        limits.priority,
        false,
    )
    .await
    .map_err(|e| ApiError::from_execution(e, limits.priority))?;
    let crate::midflight::CollectOutcome::Ok(batches) = collected else {
        // The original query retains the remaining scan budget on a short probe.
        return Ok(Some(Attempt::Short(work, started.elapsed())));
    };
    if batches.iter().map(|b| b.num_rows()).sum::<usize>() == take {
        Ok(Some(Attempt::Pages(plan, batches, work, started.elapsed())))
    } else {
        Ok(Some(Attempt::Short(work, started.elapsed())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn retains_filters_projections_and_shortfall_work() {
        let dir = tempfile::tempdir().unwrap();
        let w = siglake_storage::iceberg::IcebergContext::open(&dir.path().join("warehouse"))
            .await
            .unwrap();
        let rows: Vec<_> = (0..10000)
            .map(|i| {
                let mut e = siglake_core::Event::now(if i == 9900 { "rare" } else { "common" });
                e.timestamp = chrono::DateTime::from_timestamp(1_700_000_000 + i, 0).unwrap();
                e
            })
            .collect();
        w.append_events(&rows).await.unwrap();
        let ctx = SessionContext::new();
        register_all_tables(&w, &ctx).await.unwrap();
        let limits = ResolvedLimits {
            priority: Priority::Interactive,
            timeout: std::time::Duration::from_secs(60),
            max_rows_scanned: 1_000_000,
            max_rows_returned: 1000,
            max_bytes_scanned: u64::MAX,
            circuit_breakers: true,
        };
        let df = ctx
            .sql("SELECT raw AS label FROM events WHERE raw='common' LIMIT 3")
            .await
            .unwrap();
        match run_enabled(&df, &limits).await.unwrap() {
            Some(Attempt::Pages(_, b, c, _)) => {
                let r = crate::format::batches_to_records(&b, None).unwrap();
                assert_eq!(r.columns, ["label"]);
                assert_eq!(r.row_count, 3);
                assert!(c.leaf_output_rows > 0 && c.object_store_reads > 0)
            }
            _ => panic!("expected projected page result"),
        }
        let sparse = ctx
            .sql("SELECT raw FROM events WHERE raw='rare' LIMIT 2")
            .await
            .unwrap();
        assert!(
            matches!(run_enabled(&sparse,&limits).await.unwrap(),Some(Attempt::Short(c,_)) if c.leaf_output_rows>0)
        );
        for sql in [
            "SELECT raw FROM events WHERE raw='rare' ORDER BY timestamp LIMIT 1",
            "SELECT raw FROM events WHERE raw='x' LIMIT 2 OFFSET 1",
            "SELECT raw FROM events WHERE random() > 0.5 LIMIT 3",
        ] {
            let d = ctx.sql(sql).await.unwrap();
            assert!(run_enabled(&d, &limits).await.unwrap().is_none());
        }
    }
}
