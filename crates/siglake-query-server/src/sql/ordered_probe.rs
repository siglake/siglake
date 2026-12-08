//! An ordered prefix can answer a filtered top-k once it contains k matches.
//! A short result is inconclusive and runs the original, snapshot-pinned plan.
use super::*;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNode;
use datafusion::logical_expr::logical_plan::{FetchType, SkipType};
use datafusion::logical_expr::{LogicalPlanBuilder, Operator, Volatility};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::ExecutionPlan;

pub(super) enum Attempt {
    Pages(
        Arc<dyn ExecutionPlan>,
        Vec<RecordBatch>,
        crate::midflight::PlanRuntimeStats,
        std::time::Duration,
    ),
    Complete(
        Arc<dyn ExecutionPlan>,
        Vec<RecordBatch>,
        std::time::Duration,
    ),
    Short(crate::midflight::PlanRuntimeStats, std::time::Duration),
}

struct Browse {
    take: usize,
    prefix: usize,
    plan: LogicalPlan,
}

// Admit only deterministic, row-local predicates. Re-evaluation after a short prefix
// must be the same operation against the same registered provider.
pub(super) fn row_predicate(expr: &Expr) -> bool {
    let rejected = expr.exists(|node| {
        let allowed = match node {
            Expr::Column(_)
            | Expr::Literal(..)
            | Expr::BinaryExpr(_)
            | Expr::Between(_)
            | Expr::Not(_)
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::InList(_)
            | Expr::Like(_)
            | Expr::Cast(_)
            | Expr::TryCast(_) => true,
            Expr::ScalarFunction(f) => f.func.signature().volatility == Volatility::Immutable,
            _ => false,
        };
        Ok(!allowed)
    });
    matches!(rejected, Ok(false))
}

fn split_time_bounds<'a>(expr: &'a Expr, name: &str, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr(binary) = expr {
        if binary.op == Operator::And {
            split_time_bounds(&binary.left, name, out);
            split_time_bounds(&binary.right, name, out);
            return;
        }
    }
    let columns = expr.column_refs();
    if !columns.is_empty() && columns.iter().all(|c| c.name == name) {
        out.push(expr);
    }
}

fn plan_browse(df: &DataFrame, scan_budget: usize) -> Option<Browse> {
    let state = df.task_ctx();
    if state
        .session_config()
        .get_extension::<siglake_storage::OrderedResidualHint>()
        .is_some()
    {
        return None;
    }
    let order = state
        .session_config()
        .get_extension::<siglake_storage::PreferredScanOrder>()?;
    let logical = df.logical_plan();
    let LogicalPlan::Limit(limit) = logical else {
        return None;
    };
    let SkipType::Literal(0) = limit.get_skip_type().ok()? else {
        return None;
    };
    let FetchType::Literal(Some(take @ 1..=1024)) = limit.get_fetch_type().ok()? else {
        return None;
    };
    let LogicalPlan::Sort(sort) = limit.input.as_ref() else {
        return None;
    };
    let [key] = sort.expr.as_slice() else {
        return None;
    };
    let column = key.expr.try_as_col()?;
    if column.name != order.field.as_ref() || key.asc == order.descending {
        return None;
    }
    let LogicalPlan::Projection(project) = sort.input.as_ref() else {
        return None;
    };
    if !project.expr.iter().all(|e| matches!(e, Expr::Column(_))) {
        return None;
    }
    let LogicalPlan::Filter(filter) = project.input.as_ref() else {
        return None;
    };
    let LogicalPlan::TableScan(source) = filter.input.as_ref() else {
        return None;
    };
    if !row_predicate(&filter.predicate) || source.fetch.is_some() || !source.filters.is_empty() {
        return None;
    }
    if filter
        .predicate
        .column_refs()
        .iter()
        .all(|c| c.name == column.name)
    {
        return None;
    }
    let provider = datafusion::datasource::source_as_provider(&source.source).ok()?;
    if !provider
        .as_any()
        .is::<siglake_storage::SiglakeStaticTableProvider>()
    {
        return None;
    }

    // An extra independent column may sharply reduce selectivity. Queries
    // filtering a single non-ordering column can try a smaller prefix first.
    let factor = if filter
        .predicate
        .column_refs()
        .iter()
        .filter(|c| c.name != column.name)
        .count()
        == 1
    {
        64
    } else {
        1024
    };
    let prefix = take
        .next_power_of_two()
        .saturating_mul(factor)
        .clamp(8192, 262144);
    if prefix > scan_budget / 4 {
        return None;
    }
    let mut input = LogicalPlanBuilder::from(filter.input.as_ref().clone());
    let mut bounds = Vec::new();
    split_time_bounds(&filter.predicate, &column.name, &mut bounds);
    for bound in bounds {
        input = input.filter(bound.clone()).ok()?;
    }
    let table_key = Expr::Column(datafusion::common::Column::new(
        Some(source.table_name.clone()),
        &column.name,
    ));
    let prefix_input = input
        .sort([table_key.sort(key.asc, key.nulls_first)])
        .ok()?
        .limit(0, Some(prefix))
        .ok()?
        .build()
        .ok()?;
    let replaced = LogicalPlan::Filter(filter.clone())
        .with_new_exprs(vec![filter.predicate.clone()], vec![prefix_input])
        .ok()?;
    let projected = datafusion::logical_expr::logical_plan::Projection::try_new(
        project.expr.clone(),
        Arc::new(replaced),
    )
    .ok()?;
    let sorted = LogicalPlan::Sort(datafusion::logical_expr::logical_plan::Sort {
        input: Arc::new(LogicalPlan::Projection(projected)),
        ..sort.clone()
    });
    let plan = LogicalPlan::Limit(datafusion::logical_expr::logical_plan::Limit {
        input: Arc::new(sorted),
        ..limit.clone()
    });
    Some(Browse { take, prefix, plan })
}

fn streams_prefix(node: &Arc<dyn ExecutionPlan>, prefix: usize) -> bool {
    // A blocking sort for the source prefix defeats the IO bound. The outer
    // query may still sort its few filtered candidates.
    if let Some(sort) = node.as_any().downcast_ref::<SortExec>() {
        if sort.fetch().is_none_or(|fetch| fetch >= prefix) {
            return false;
        }
    }
    if let Some(scan) = node
        .as_any()
        .downcast_ref::<siglake_storage::SiglakeIcebergTableScan>()
    {
        return scan.ordering_outcome() == "advertised";
    }
    let children = node.children();
    children.len() == 1 && streams_prefix(children[0], prefix)
}

pub(super) async fn run(
    df: &DataFrame,
    limits: &ResolvedLimits,
) -> Result<Option<Attempt>, ApiError> {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    if !limits.circuit_breakers
        || !*ENABLED
            .get_or_init(|| std::env::var("SIGLAKE_ORDERED_FILTER_PROBE").as_deref() == Ok("1"))
    {
        return Ok(None);
    }
    run_enabled(df, limits).await
}

async fn run_enabled(df: &DataFrame, limits: &ResolvedLimits) -> Result<Option<Attempt>, ApiError> {
    let Some(browse) = plan_browse(df, limits.max_rows_scanned) else {
        return Ok(None);
    };
    let (mut state, _) = df.clone().into_parts();
    // Each ordered source already supplies one sequential stream. Preserve
    // demand through the filter so its LIMIT stops the read at the kth match.
    // A round-robin repartition would poll ahead to seed every merge input.
    state.config_mut().options_mut().execution.target_partitions = 1;
    let candidate = DataFrame::new(state, browse.plan);
    let task = crate::midflight::task_ctx_for(&candidate);
    let Ok(plan) = candidate.create_physical_plan().await else {
        return Ok(None);
    };
    if !streams_prefix(&plan, browse.prefix) {
        return Ok(None);
    }
    let collection = Instant::now();
    let result = crate::midflight::collect_plan_with_rows_scanned_cap_routed(
        plan.clone(),
        task,
        limits.max_rows_scanned,
        limits.priority,
        false,
    )
    .await
    .map_err(|e| ApiError::from_execution(e, limits.priority))?;
    match result {
        crate::midflight::CollectOutcome::Ok(rows)
            if rows.iter().map(|b| b.num_rows()).sum::<usize>() == browse.take =>
        {
            Ok(Some(Attempt::Complete(plan, rows, collection.elapsed())))
        }
        crate::midflight::CollectOutcome::Ok(_) => Ok(Some(Attempt::Short(
            crate::midflight::summarize_plan_runtime(&plan),
            collection.elapsed(),
        ))),
        crate::midflight::CollectOutcome::RowsScannedExceeded {
            rows_scanned,
            limit,
            ..
        } => Err(ApiError::new_status(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("mid-flight breaker: scanned {rows_scanned} rows, exceeded {limit} limit"),
        )),
        crate::midflight::CollectOutcome::AccumulatedBoundExceeded { .. } => {
            Err(ApiError::internal(anyhow::anyhow!(
                "unexpected ordered probe accumulation bound"
            )))
        }
    }
}

pub(super) fn add_short_cost(
    short: Option<&crate::midflight::PlanRuntimeStats>,
    stats: &mut crate::format::ScanStats,
) {
    let Some(short) = short else { return };
    stats.rows_scanned = stats.rows_scanned.saturating_add(short.leaf_output_rows);
    stats.bytes_scanned = stats.bytes_scanned.saturating_add(short.bytes_scanned);
    stats.spill_bytes = stats.spill_bytes.saturating_add(short.spilled_bytes);
    if let Some(extra) = scan_detail_from_runtime(short) {
        stats
            .scan
            .get_or_insert_with(Default::default)
            .absorb(&extra);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ordered_probe_verifies_the_prefix_and_preserves_sparse_results() {
        let directory = tempfile::tempdir().unwrap();
        let warehouse =
            siglake_storage::iceberg::IcebergContext::open(&directory.path().join("warehouse"))
                .await
                .unwrap();
        let epoch = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let rows: Vec<_> = (0..10000)
            .map(|i| {
                let mut event = siglake_core::Event::now(if i < 100 { "early" } else { "late" });
                event.timestamp = epoch + chrono::Duration::microseconds(i);
                event
            })
            .collect();
        warehouse.append_events(&rows).await.unwrap();
        let ctx = siglake_storage::session_context_with_order(
            Some(2),
            None,
            Some(siglake_storage::PreferredScanOrder::timestamp(true)),
        );
        let mut state = ctx.state();
        state
            .config_mut()
            .set_extension(Arc::new(siglake_storage::OrderedScanLimit { limit: 2 }));
        state
            .config_mut()
            .set_extension(Arc::new(siglake_storage::OrderedSourceFilter {
                time_only: false,
            }));
        let ctx = SessionContext::new_with_state(state);
        register_all_tables(&warehouse, &ctx).await.unwrap();
        let limits = ResolvedLimits {
            priority: Priority::Interactive,
            timeout: std::time::Duration::from_secs(60),
            max_rows_scanned: 1_000_000,
            max_rows_returned: 1000,
            max_bytes_scanned: u64::MAX,
            circuit_breakers: true,
        };
        for (word, hit) in [("late", true), ("early", false)] {
            let sql=format!("SELECT timestamp, raw FROM events WHERE raw = '{word}' ORDER BY timestamp DESC LIMIT 2");
            let df = ctx.sql(&sql).await.unwrap();
            let shape = plan_browse(&df, limits.max_rows_scanned)
                .unwrap_or_else(|| panic!("{}", df.logical_plan().display_indent()));
            assert_eq!(shape.prefix, 8192);
            let expected = df.clone().collect().await.unwrap();
            match run_enabled(&df, &limits).await.unwrap() {
                Some(Attempt::Complete(plan, actual, _)) if hit => {
                    assert_eq!(
                        crate::format::batches_to_records(&actual, None)
                            .unwrap()
                            .rows,
                        crate::format::batches_to_records(&expected, None)
                            .unwrap()
                            .rows
                    );
                    let read = crate::midflight::summarize_plan_runtime(&plan);
                    assert!(read.leaf_output_rows < shape.prefix as u64);
                    assert_eq!(ctx.state().config().target_partitions(), 2);
                }
                Some(Attempt::Short(cost, _)) if !hit => {
                    assert!(cost.leaf_output_rows > 0);
                    assert_eq!(expected.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
                }
                _ => panic!("unexpected execution for {sql}"),
            }
        }
        for sql in [
            "SELECT timestamp, raw FROM events WHERE raw = 'x' ORDER BY timestamp DESC, raw LIMIT 2",
            "SELECT timestamp, raw FROM events WHERE raw = 'x' ORDER BY timestamp DESC LIMIT 2 OFFSET 1",
            "SELECT DISTINCT timestamp, raw FROM events WHERE raw = 'x' ORDER BY timestamp DESC LIMIT 2",
            "SELECT timestamp, raw FROM events WHERE random() > 0.5 ORDER BY timestamp DESC LIMIT 2",
        ] {
            assert!(plan_browse(&ctx.sql(sql).await.unwrap(),1_000_000).is_none(),"{sql}");
        }
    }
}
