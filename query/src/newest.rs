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
//!
//! One filter the table does not answer by itself is seen through: a bound
//! of the time to the nanosecond whose number is inside a microsecond,
//! `timestamp_ns < 1700000000000000500`. DataFusion keeps a filter over the
//! scan to check it, and the scan still knows which files and row groups
//! are wholly within the bound: the rows it counts are theirs.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::Transformed;
use datafusion::datasource::{provider_as_source, source_as_provider, TableType};
use datafusion::error::Result;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Expr, Filter, LogicalPlan, Projection, Sort, TableProviderFilterPushDown, TableScan};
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
        let (projection, under): (Option<&Projection>, &LogicalPlan) = match sort.input.as_ref() {
            LogicalPlan::Projection(projection) if hands_on_the_time(projection, column) => (Some(projection), projection.input.as_ref()),
            LogicalPlan::Projection(_) => return Ok(None),
            under => (None, under),
        };
        // And between them a filter, where DataFusion kept one: it keeps
        // what a scan does not answer exactly, to check each row the scan
        // returns. Which filters that may be is asked below.
        let (checked, scan): (Option<&Filter>, &TableScan) = match under {
            LogicalPlan::TableScan(scan) => (None, scan),
            LogicalPlan::Filter(filter) => match filter.input.as_ref() {
                LogicalPlan::TableScan(scan) => (Some(filter), scan),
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
        //
        // One kind of filter that a scan does not answer exactly leaves the
        // count right: a bound of the time to the nanosecond, where the
        // number is inside a microsecond. The scan counts the rows of the
        // files and row groups wholly within the bound, none of which the
        // filter over it takes away, and reads the row groups the bound
        // ends within without counting them. The filter over the scan is
        // then those bounds and nothing else, each one the scan was given:
        // a bound the scan knows nothing of would take away rows it had
        // counted, and one nobody checked would let through rows of the
        // row groups it ends within.
        let bounds: Vec<&Expr> = scan.filters.iter().filter(|filter| !table.scans_exactly(filter)).collect();
        if !bounds.iter().all(|filter| table.bounds_the_time(filter)) {
            return Ok(None);
        }
        let kept: Vec<&Expr> = checked.map_or_else(Vec::new, |filter| split_conjunction(&filter.predicate));
        if !kept.iter().all(|part| bounds.contains(part)) || !bounds.iter().all(|bound| kept.contains(bound)) {
            return Ok(None);
        }
        let newest = Newest { rows: rows as u64, latest: !key.asc, finer: column.name == col::TIMESTAMP_NS };
        let source = provider_as_source(Arc::new(NewestRows { table: table.clone(), newest }));
        let mut input = LogicalPlan::TableScan(TableScan { source, ..scan.clone() });
        if let Some(filter) = checked {
            input = LogicalPlan::Filter(Filter::try_new(filter.predicate.clone(), Arc::new(input))?);
        }
        if let Some(projection) = projection {
            input = LogicalPlan::Projection(Projection::try_new(projection.expr.clone(), Arc::new(input))?);
        }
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

    /// The filter DataFusion keeps over a scan is seen through where it is
    /// the bounds of the time that the scan was given and does not answer
    /// exactly: all of them, and nothing else. Each way it may be otherwise
    /// is refused by itself, here in plans made by hand. SQL gives no plan
    /// in which a scan was given a filter that it does not answer exactly
    /// and nothing over the scan checks it; and a scan that is told what a
    /// sort keeps refuses a filter that is no bound as well
    /// ([`LogsTable::scan_rows`]), so that in a plan made of SQL either of
    /// those two refusals hides the other.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_filter_over_a_scan_is_seen_through_only_where_it_is_the_scans_bounds_of_the_time() {
        use datafusion::logical_expr::utils::conjunction;
        use datafusion::logical_expr::TableScanBuilder;
        use siglake::batch::Shape;
        use siglake::parquet_out::ParquetOptions;

        use crate::short::tests::{made, put_as, records};

        let dir = std::env::temp_dir().join(format!("siglake-newest-seen-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut written) = made(&dir, "logs").await;
        put_as(&store, &mut written, "f0", &records(0, 100, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 50, ..ParquetOptions::default() }).await;
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), location)], &crate::Options::default(), None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        let (_, table) = engine.tables().pop().expect("the table");
        let rule = NewestFirst::new(vec![table.clone()]);

        // Bounds of the time inside a microsecond, before a number and from one; a bound where a microsecond
        // begins, which the table answers exactly; and two comparisons that it does not answer exactly and
        // that are no bounds: of another column, and a certain time.
        let of = |name: &str| Expr::Column(Column::new(Some("logs"), name));
        let at = 1_700_000_000_000_000_000i64 + 50 * 1_000_000_000;
        let before = of(col::TIMESTAMP_NS).lt(lit(at + 500));
        let from = of(col::TIMESTAMP_NS).gt_eq(lit(at - 9_999_999_500));
        let whole = of(col::TIMESTAMP_NS).lt(lit(at));
        let severe = of(col::SEVERITY_NUMBER).gt(lit(8i32));
        let certain = of(col::TIMESTAMP_NS).eq(lit(at + 100));
        assert!(table.bounds_the_time(&before) && table.bounds_the_time(&from) && table.scans_exactly(&whole));
        assert!(!table.bounds_the_time(&severe) && !table.scans_exactly(&severe));
        assert!(!table.bounds_the_time(&certain) && !table.scans_exactly(&certain));

        // A sort that keeps the five latest rows, over a filter of `checked` (straight over the scan where
        // there is none) over a scan that was given `given`: what the rule tells the scan the sort keeps,
        // where it narrows the sort.
        let told = |given: &[&Expr], checked: &[&Expr]| -> Option<Newest> {
            let given: Vec<Expr> = given.iter().map(|filter| (*filter).clone()).collect();
            let scan = LogicalPlan::TableScan(TableScanBuilder::new("logs", provider_as_source(table.clone())).with_filters(given).build().unwrap());
            let input = match conjunction(checked.iter().map(|filter| (*filter).clone())) {
                Some(predicate) => LogicalPlan::Filter(Filter::try_new(predicate, Arc::new(scan)).unwrap()),
                None => scan,
            };
            let sort = Sort { expr: vec![of(col::TIMESTAMP_NS).sort(false, false)], input: Arc::new(input), fetch: Some(5) };
            let narrowed = rule.narrowed(&sort).unwrap()?;
            let LogicalPlan::Sort(sort) = &narrowed else { panic!("not a sort: {narrowed:?}") };
            let scan = match sort.input.as_ref() {
                LogicalPlan::TableScan(scan) => scan,
                LogicalPlan::Filter(kept) => match kept.input.as_ref() {
                    LogicalPlan::TableScan(scan) => scan,
                    other => panic!("not a scan: {other:?}"),
                },
                other => panic!("neither a filter nor a scan: {other:?}"),
            };
            let provider = source_as_provider(&scan.source).unwrap();
            Some(provider.downcast_ref::<NewestRows>().expect("a scan told what the sort keeps").newest)
        };
        let latest = Some(Newest { rows: 5, latest: true, finer: true });

        // Seen through: the filter is the scan's bounds, one or both, in either order. And nothing is kept
        // over a scan for a bound it answers exactly, alone or beside one it does not.
        assert_eq!(told(&[&before], &[&before]), latest);
        assert_eq!(told(&[&from, &before], &[&from, &before]), latest);
        assert_eq!(told(&[&from, &before], &[&before, &from]), latest);
        assert_eq!(told(&[&whole], &[]), latest);
        assert_eq!(told(&[&whole, &from], &[&from]), latest);
        // The scan was given something that is no bound of the time, and it is checked over the scan as
        // DataFusion checks it: a row the scan counted may be one that it refuses.
        assert_eq!(told(&[&before, &severe], &[&before, &severe]), None);
        assert_eq!(told(&[&before, &certain], &[&before, &certain]), None);
        assert_eq!(told(&[&severe], &[&severe]), None);
        // The scan was given a bound that nothing over it checks: rows on the far side of its number would
        // come through, out of the row group it ends within.
        assert_eq!(told(&[&before], &[]), None);
        assert_eq!(told(&[&from, &before], &[&before]), None);
        // Something is checked over the scan that the scan was not given, a bound or anything else: it takes
        // away rows the scan counted.
        assert_eq!(told(&[], &[&before]), None);
        assert_eq!(told(&[&before], &[&before, &severe]), None);
        assert_eq!(told(&[&whole], &[&severe]), None);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
