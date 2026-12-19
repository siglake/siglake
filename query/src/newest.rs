//! The rows with the latest times, without reading every match.
//!
//! A query such as
//!
//! ```text
//! SELECT timestamp, body FROM logs WHERE word_terms(body, 'error') ORDER BY timestamp DESC LIMIT 100
//! ```
//!
//! is planned by DataFusion as a sort that keeps a hundred rows, over a scan
//! of every row the filters choose. The table's files are each a short
//! stretch of time, so nearly all of those rows are in files that end before
//! the hundredth latest row begins.
//!
//! [`NewestFirst`] is the rule that sees such a query: a sort by the time
//! column alone (`timestamp`, or the same time as `timestamp_ns`), either
//! way, with a limit, over a scan whose filters the table answers by
//! itself, or over what a projection makes of that scan's rows one for one. It leaves the sort where it is and puts
//! [`NewestRows`] in the table's place: the same table, told how many rows
//! the sort keeps and from which end, so that its scan leaves out the files
//! none of them can be in.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::Transformed;
use datafusion::datasource::{provider_as_source, source_as_provider, TableType};
use datafusion::error::Result;
use datafusion::logical_expr::{Expr, LogicalPlan, Projection, Sort, TableProviderFilterPushDown, TableScan};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use siglake::batch::col;

use crate::provider::{LogsTable, Newest};

/// A logs table for a query that keeps only the rows with the latest times,
/// or the earliest: every row such a query keeps is in a scan of it.
#[derive(Debug)]
pub struct NewestRows {
    table: Arc<LogsTable>,
    newest: Newest,
}

#[async_trait]
impl TableProvider for NewestRows {
    fn schema(&self) -> SchemaRef {
        self.table.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        self.table.supports_filters_pushdown(filters)
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        self.table.scan_rows(state, projection, filters, limit, Some(self.newest)).await
    }
}

/// Reads only the files that can hold the rows a sort by time keeps. See the
/// module.
#[derive(Debug)]
pub struct NewestFirst {
    tables: Arc<crate::kept::Registry>,
}

impl NewestFirst {
    /// A rule for queries over `tables`.
    pub fn new(tables: Vec<Arc<LogsTable>>) -> Self {
        Self::over(Arc::new(crate::kept::Registry::of(tables)))
    }

    /// A rule for queries over the tables a reader has, whichever they
    /// are when a question is planned.
    pub fn over(tables: Arc<crate::kept::Registry>) -> Self {
        NewestFirst { tables }
    }

    /// The sort over a scan that knows what the sort keeps, when it is one
    /// this rule is for.
    fn narrowed(&self, sort: &Sort) -> Result<Option<LogicalPlan>> {
        let Some(rows) = sort.fetch else { return Ok(None) };
        // By a time column and nothing else.
        let [key] = sort.expr.as_slice() else { return Ok(None) };
        let Expr::Column(column) = &key.expr else { return Ok(None) };
        if !is_a_time(&column.name) {
            return Ok(None);
        }
        // Straight over the scan, or over what a projection makes of the
        // scan's rows, if the time the sort goes by is the scan's own
        // column handed on as it is. Whatever else the projection works
        // out of a row (an attribute picked out of the map by its key,
        // say), it gives one row for each, so the rows the sort keeps are
        // the same rows.
        let (projection, scan): (Option<&Projection>, &TableScan) = match sort.input.as_ref() {
            LogicalPlan::TableScan(scan) => (None, scan),
            LogicalPlan::Projection(projection) => match projection.input.as_ref() {
                LogicalPlan::TableScan(scan) if hands_on_the_time(projection, column) => (Some(projection), scan),
                _ => return Ok(None),
            },
            _ => return Ok(None),
        };
        if scan.fetch.is_some() {
            return Ok(None);
        }
        let Ok(provider) = source_as_provider(&scan.source) else { return Ok(None) };
        let tables = self.tables.tables();
        let Some(table) = tables.iter().find(|table| std::ptr::addr_eq(Arc::as_ptr(table), Arc::as_ptr(&provider))) else { return Ok(None) };
        // A filter someone else checks row by row would take rows away after
        // the scan had counted them. The rows of an attribute that a scan
        // finds through its files' keys are more rows than it counted, never
        // fewer: the files it leaves out hold none of the rows kept.
        if !scan.filters.iter().all(|filter| table.scans_exactly(filter)) {
            return Ok(None);
        }
        let newest = Newest { rows: rows as u64, latest: !key.asc };
        let source = provider_as_source(Arc::new(NewestRows { table: table.clone(), newest }));
        let scan = LogicalPlan::TableScan(TableScan { source, ..scan.clone() });
        let input = match projection {
            Some(projection) => LogicalPlan::Projection(Projection::try_new(projection.expr.clone(), Arc::new(scan))?),
            None => scan,
        };
        Ok(Some(LogicalPlan::Sort(Sort { input: Arc::new(input), ..sort.clone() })))
    }
}

/// Whether a column of this name is a row's time: `timestamp`, or
/// `timestamp_ns`, which is the same time to the nanosecond. A row's
/// `timestamp` is its `timestamp_ns` cut to the microsecond, so a row that
/// comes before another by one of them does not come after it by the
/// other, and what cannot hold the rows a sort by one keeps cannot hold
/// those a sort by the other keeps.
pub(crate) fn is_a_time(name: &str) -> bool {
    name == col::TIMESTAMP || name == col::TIMESTAMP_NS
}

/// Whether the column `key` of what `projection` gives is that time column
/// of what it reads, handed on as it is.
fn hands_on_the_time(projection: &Projection, key: &datafusion::common::Column) -> bool {
    let Some(at) = projection.schema.maybe_index_of_column(key) else { return false };
    matches!(projection.expr.get(at), Some(Expr::Column(column)) if is_a_time(&key.name) && column.name == key.name)
}

impl OptimizerRule for NewestFirst {
    fn name(&self) -> &str {
        "newest_rows_first"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let narrowed = match &plan {
            LogicalPlan::Sort(sort) => self.narrowed(sort)?,
            _ => None,
        };
        Ok(match narrowed {
            Some(plan) => Transformed::yes(plan),
            None => Transformed::no(plan),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use datafusion::common::Column;
    use datafusion::logical_expr::{col as named, lit, table_scan};

    #[test]
    fn a_projection_that_works_things_out_of_a_row_still_hands_on_its_time() {
        let schema = Schema::new(vec![Field::new(col::TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, None), false), Field::new("n", DataType::Int64, false)]);
        let projected = |exprs: Vec<Expr>| match table_scan(Some("logs"), &schema, None).unwrap().project(exprs).unwrap().build().unwrap() {
            LogicalPlan::Projection(projection) => projection,
            other => panic!("not a projection: {other:?}"),
        };
        let (key, of_the_table) = (Column::from_name(col::TIMESTAMP), Column::new(Some("logs"), col::TIMESTAMP));
        // The time beside something worked out of each row.
        let worked = projected(vec![named(col::TIMESTAMP), (named("n") + lit(1i64)).alias("m")]);
        assert!(hands_on_the_time(&worked, &key) && hands_on_the_time(&worked, &of_the_table));
        assert!(hands_on_the_time(&projected(vec![named("n"), named(col::TIMESTAMP)]), &key));
        // Something else under the time's name, and no time at all.
        assert!(!hands_on_the_time(&projected(vec![named("n").alias(col::TIMESTAMP)]), &key));
        assert!(!hands_on_the_time(&projected(vec![named("n")]), &key));
        // The time to the nanosecond is a time too, and one is not the other.
        let nanos = Column::from_name(col::TIMESTAMP_NS);
        let schema = Schema::new(vec![Field::new(col::TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, None), false), Field::new(col::TIMESTAMP_NS, DataType::Int64, false)]);
        let projected = |exprs: Vec<Expr>| match table_scan(Some("logs"), &schema, None).unwrap().project(exprs).unwrap().build().unwrap() {
            LogicalPlan::Projection(projection) => projection,
            other => panic!("not a projection: {other:?}"),
        };
        assert!(hands_on_the_time(&projected(vec![named(col::TIMESTAMP_NS), named(col::TIMESTAMP)]), &nanos));
        assert!(!hands_on_the_time(&projected(vec![named(col::TIMESTAMP).alias(col::TIMESTAMP_NS)]), &nanos));
        assert!(!hands_on_the_time(&projected(vec![named(col::TIMESTAMP)]), &nanos));
        assert!(is_a_time(col::TIMESTAMP) && is_a_time(col::TIMESTAMP_NS) && !is_a_time(col::OBSERVED_TIMESTAMP_NS));
    }
}
