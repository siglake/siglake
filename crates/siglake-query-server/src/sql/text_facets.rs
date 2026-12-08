//! Substitute exact grouped counts while preserving the original final projection, ordering and limit.
use super::*;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::logical_plan::{Aggregate, Values};

fn grouped(plan: &LogicalPlan) -> Option<&Aggregate> {
    match plan {
        LogicalPlan::Aggregate(a) => Some(a),
        LogicalPlan::Projection(p)
            if p.expr.iter().all(|e| unwrap_alias_to_column(e).is_some()) =>
        {
            grouped(&p.input)
        }
        LogicalPlan::Sort(s) if s.expr.iter().all(|e| e.expr.try_as_col().is_some()) => {
            grouped(&s.input)
        }
        LogicalPlan::Limit(l) => grouped(&l.input),
        _ => None,
    }
}

fn replace(
    plan: &LogicalPlan,
    replacement: LogicalPlan,
) -> datafusion::common::Result<LogicalPlan> {
    if matches!(plan, LogicalPlan::Aggregate(_)) {
        return Ok(replacement);
    }
    let input = replace(plan.inputs()[0], replacement)?;
    plan.with_new_exprs(plan.expressions(), vec![input])
}

pub(super) async fn answer(
    df: &DataFrame,
    cost: &CostReport,
    delta: Option<&BufferDelta>,
) -> Result<Option<crate::format::RecordsResponse>, ApiError> {
    use siglake_storage::FileTextPredicate;
    let Some(agg) = grouped(df.logical_plan()) else {
        return Ok(None);
    };
    if !(1..=4).contains(&agg.group_expr.len())
        || agg.aggr_expr.len() != 1
        || !is_exact_count_star(&agg.aggr_expr[0])
    {
        return Ok(None);
    }
    let Some(groups) = agg
        .group_expr
        .iter()
        .map(|e| e.try_as_col().map(|c| c.name.clone()))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let LogicalPlan::Filter(filter) = agg.input.as_ref() else {
        return Ok(None);
    };
    let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
        return Ok(None);
    };
    if scan.fetch.is_some()
        || !scan.filters.is_empty()
        || delta.is_some_and(|d| d.rows(scan.table_name.table(), None) != 0)
    {
        return Ok(None);
    }
    let Some((column, test)) = indexed_filter(&filter.predicate)
        .or_else(|| indexed_filtered_fields(&filter.predicate, filter.input.schema()))
    else {
        return Ok(None);
    };
    let (predicate, filters) = match test {
        FileTextPredicate::Positions(p) => (p, Vec::new()),
        FileTextPredicate::FilteredPositions { text, filters } => (text, filters),
        _ => return Ok(None),
    };
    let Ok(provider) = datafusion::datasource::source_as_provider(&scan.source) else {
        return Ok(None);
    };
    let Some(source) = provider
        .as_any()
        .downcast_ref::<siglake_storage::SiglakeStaticTableProvider>()
    else {
        return Ok(None);
    };
    let bypass = df
        .task_ctx()
        .session_config()
        .get_extension::<siglake_storage::OrderedScanTuning>()
        .is_some_and(|config| config.bypass_reader_caches);
    let (result, io) = iceberg::io::read_observability::observe_reads(
        source.indexed_facets(column, &predicate, &groups, &filters, bypass),
    )
    .await;
    let Ok(Some((map, files))) = result else {
        return Ok(None);
    };
    let mut values = Vec::with_capacity(map.len());
    for (keys, count) in map {
        let Ok(count) = i64::try_from(count) else {
            return Ok(None);
        };
        let mut row = keys
            .into_iter()
            .map(|s| Expr::Literal(ScalarValue::Utf8(s), None))
            .collect::<Vec<_>>();
        row.push(Expr::Literal(ScalarValue::Int64(Some(count)), None));
        values.push(row);
    }
    let reduced = if values.is_empty() {
        LogicalPlan::EmptyRelation(datafusion::logical_expr::logical_plan::EmptyRelation {
            produce_one_row: false,
            schema: agg.schema.clone(),
        })
    } else {
        LogicalPlan::Values(Values {
            schema: agg.schema.clone(),
            values,
        })
    };
    let Ok(plan) = replace(df.logical_plan(), reduced) else {
        return Ok(None);
    };
    let (state, _) = df.clone().into_parts();
    let Ok(batches) = DataFrame::new(state, plan).collect().await else {
        return Ok(None);
    };
    let mut result =
        crate::format::batches_to_records_with_schema(&batches, None, Some(df.schema().as_arrow()))
            .map_err(ApiError::internal)?;
    let bytes = io.index + io.other + io.footer;
    result.cost = Some(cost.clone());
    result.stats = Some(crate::format::ScanStats {
        served_by: Some("indexed_facets".into()),
        bytes_scanned: bytes,
        scan: Some(Box::new(crate::format::ScanDetail {
            files_planned: files as u64,
            object_store_reads: io.reads,
            bytes_index: io.index,
            bytes_footer: io.footer,
            bytes_other: io.other,
            fetched_bytes: bytes,
            ..Default::default()
        })),
        ..Default::default()
    });
    Ok(Some(result))
}
