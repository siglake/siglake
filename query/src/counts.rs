//! Counting rows by the values of indexed columns, without reading a row.
//!
//! A query such as
//!
//! ```text
//! SELECT severity_text, count(*) FROM logs WHERE word_terms(body, 'error') GROUP BY severity_text
//! ```
//!
//! is planned by DataFusion as an aggregate over a scan of the table, and the
//! scan has to produce the column for every matching row: one read of each
//! row group of each file. When the table's indexes hold the values of the
//! columns grouped by, each index already says which rows hold which value,
//! so the answer is a matter of counting the rows two lists share.
//!
//! [`CountByValues`] is the rule that sees such a query: an aggregate that
//! groups by one or two indexed columns and at most counts rows, straight
//! over a scan whose filters the table answers by itself. It puts a scan of
//! [`ValueCountsTable`] in the aggregate's place, a table of one row for each
//! value, or pair of values, with its count.
//!
//! A count of a column's distinct values, `count(DISTINCT scope_name)`, is
//! planned as a count over the column grouped, so the same rule answers it:
//! the values the indexes list are counted, and no row is read.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, ScalarValue};
use datafusion::datasource::{provider_as_source, source_as_provider, TableType};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::expr_rewriter::unnormalize_cols;
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, Projection, TableScanBuilder};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};

use siglake::batch::col;
use siglake::index::MINUTE_US;

use crate::provider::LogsTable;

/// The column of [`ValueCountsTable`] that holds the counts.
pub(crate) const ROWS: &str = "rows";

/// The rows of a logs table that some filters choose, counted by the values
/// of one or two columns: a table of its own, one row for each value or pair
/// of values that occurs.
#[derive(Debug)]
pub struct ValueCountsTable {
    table: Arc<LogsTable>,
    columns: Vec<String>,
    filters: Vec<Expr>,
    schema: SchemaRef,
}

impl ValueCountsTable {
    fn new(table: Arc<LogsTable>, columns: Vec<String>, filters: Vec<Expr>) -> Result<Self> {
        let mut fields: Vec<Field> = Vec::with_capacity(columns.len() + 1);
        for column in &columns {
            fields.push(table.columns().field_with_name(column)?.clone());
        }
        fields.push(Field::new(ROWS, DataType::Int64, false));
        Ok(ValueCountsTable { table, columns, filters, schema: Arc::new(Schema::new(fields)) })
    }
}

#[async_trait]
impl TableProvider for ValueCountsTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, _filters: &[Expr], _limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        let counts = self.table.count_by(state, &self.columns, &self.filters).await?;
        let mut columns: Vec<ArrayRef> = (0..self.columns.len()).map(|i| Arc::new(StringArray::from_iter_values(counts.keys().map(|values| values[i].as_str()))) as ArrayRef).collect();
        columns.push(Arc::new(Int64Array::from_iter_values(counts.values().map(|rows| *rows as i64))));
        let batch = RecordBatch::try_new(self.schema.clone(), columns)?;
        let batch = match projection {
            Some(wanted) => batch.project(wanted)?,
            None => batch,
        };
        Ok(Arc::new(CountsExec::new(batch, self.columns.clone())))
    }
}

/// The column of [`MinuteCountsTable`] that holds the time each stretch
/// begins at.
const START: &str = "start";

/// The rows of a logs table that some filters choose, counted by stretches
/// of time a whole number of minutes long: a table of its own, one row for
/// each stretch that holds a row, with the time the stretch begins at.
#[derive(Debug)]
pub struct MinuteCountsTable {
    table: Arc<LogsTable>,
    /// Minutes in a stretch.
    minutes: i64,
    filters: Vec<Expr>,
    schema: SchemaRef,
}

impl MinuteCountsTable {
    fn new(table: Arc<LogsTable>, minutes: i64, filters: Vec<Expr>) -> Result<Self> {
        let start = table.columns().field_with_name(col::TIMESTAMP)?.clone().with_name(START);
        Ok(MinuteCountsTable { table, minutes, filters, schema: Arc::new(Schema::new(vec![start, Field::new(ROWS, DataType::Int64, false)])) })
    }
}

#[async_trait]
impl TableProvider for MinuteCountsTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, _filters: &[Expr], _limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        // Stretches begin at whole multiples of their length since 1970, as
        // minutes, hours and days of UTC do.
        let mut counts: BTreeMap<i64, u64> = BTreeMap::new();
        for (minute, rows) in self.table.count_by_minute(state, &self.filters).await? {
            *counts.entry(minute.div_euclid(self.minutes) * self.minutes).or_default() += rows;
        }
        let starts = TimestampMicrosecondArray::from_iter_values(counts.keys().map(|minute| minute * MINUTE_US));
        let starts: ArrayRef = match self.schema.field(0).data_type() {
            DataType::Timestamp(_, Some(zone)) => Arc::new(starts.with_timezone(zone.clone())),
            _ => Arc::new(starts),
        };
        let rows: ArrayRef = Arc::new(Int64Array::from_iter_values(counts.values().map(|rows| *rows as i64)));
        let batch = RecordBatch::try_new(self.schema.clone(), vec![starts, rows])?;
        let batch = match projection {
            Some(wanted) => batch.project(wanted)?,
            None => batch,
        };
        Ok(Arc::new(CountsExec::new(batch, vec![format!("{} minutes", self.minutes)])))
    }
}

/// The filters that choose the rows counted, where all that `arranged`, a
/// question as the plan's own rules have arranged it, takes of its one
/// table is how many rows each value of one column has, or each stretch of
/// minutes. `None` of any other: of pairs of values, whose rows are found
/// by setting one list against another, and of a table read twice.
pub(crate) fn of_one_grouping(arranged: &LogicalPlan) -> Result<Option<Vec<Expr>>> {
    let (mut scans, mut found) = (0, None);
    arranged.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            scans += 1;
            let provider = source_as_provider(&scan.source)?;
            if let Some(by_values) = provider.downcast_ref::<ValueCountsTable>().filter(|by_values| by_values.columns.len() == 1) {
                found = Some(by_values.filters.clone());
            } else if let Some(by_minutes) = provider.downcast_ref::<MinuteCountsTable>() {
                found = Some(by_minutes.filters.clone());
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found.filter(|_| scans == 1))
}

/// The counts, as the one batch of a plan.
#[derive(Debug)]
pub(crate) struct CountsExec {
    batch: RecordBatch,
    by: Vec<String>,
    properties: Arc<PlanProperties>,
}

impl CountsExec {
    fn new(batch: RecordBatch, by: Vec<String>) -> Self {
        let properties = PlanProperties::new(EquivalenceProperties::new(batch.schema()), Partitioning::UnknownPartitioning(1), EmissionType::Incremental, Boundedness::Bounded);
        CountsExec { batch, by, properties: Arc::new(properties) }
    }

    /// What the rows are counted by: a name for each column of values the
    /// counts are of.
    pub(crate) fn by(&self) -> &[String] {
        &self.by
    }
}

impl DisplayAs for CountsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CountsExec: by=[{}], values={}", self.by.join(", "), self.batch.num_rows())
    }
}

impl ExecutionPlan for CountsExec {
    fn name(&self) -> &str {
        "CountsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(&self, _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, _children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(&self, _partition: usize, _context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let batch = self.batch.clone();
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.batch.schema(), futures::stream::iter([Ok(batch)]))))
    }
}

/// Whether `expr` is a count of rows: `count(*)`, which is a count of a
/// constant.
fn counts_rows(expr: &Expr) -> bool {
    let expr = match expr {
        Expr::Alias(alias) => alias.expr.as_ref(),
        other => other,
    };
    let Expr::AggregateFunction(call) = expr else { return false };
    let params = &call.params;
    call.func.name() == "count" && !params.distinct && params.filter.is_none() && params.order_by.is_empty() && matches!(params.args.as_slice(), [Expr::Literal(value, _)] if !value.is_null())
}

/// How many minutes long the stretches are that `expr` cuts the time column
/// to: `date_trunc` to minutes, hours or days. Weeks, months and years are
/// not a whole number of minutes counted from 1970, and seconds are shorter
/// than what the indexes list rows by.
fn stretch(expr: &Expr) -> Option<i64> {
    let expr = match expr {
        Expr::Alias(alias) => alias.expr.as_ref(),
        other => other,
    };
    let Expr::ScalarFunction(call) = expr else { return None };
    if call.func.name() != "date_trunc" {
        return None;
    }
    let [Expr::Literal(unit, _), Expr::Column(column)] = call.args.as_slice() else { return None };
    if column.name != col::TIMESTAMP {
        return None;
    }
    let (ScalarValue::Utf8(Some(unit)) | ScalarValue::Utf8View(Some(unit)) | ScalarValue::LargeUtf8(Some(unit))) = unit else { return None };
    match unit.to_ascii_lowercase().as_str() {
        "minute" => Some(1),
        "hour" => Some(60),
        "day" => Some(24 * 60),
        _ => None,
    }
}

/// Answers a count of a table's rows by minute, hour or day from its
/// indexes, when they list rows by minute: an aggregate that groups by the
/// time column cut to one of those and at most counts rows, straight over a
/// scan whose filters the table answers by itself. It puts a scan of
/// [`MinuteCountsTable`] in the aggregate's place.
#[derive(Debug)]
pub struct CountByMinute {
    tables: Arc<crate::kept::Registry>,
}

impl CountByMinute {
    /// A rule for queries over `tables`.
    pub fn new(tables: Vec<Arc<LogsTable>>) -> Self {
        Self::over(Arc::new(crate::kept::Registry::of(tables)))
    }

    /// A rule for queries over the tables a reader has, whichever they
    /// are when a question is planned.
    pub fn over(tables: Arc<crate::kept::Registry>) -> Self {
        CountByMinute { tables }
    }

    /// What to run in the aggregate's place, when the indexes can answer it.
    fn counts(&self, aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::TableScan(scan) = aggregate.input.as_ref() else { return Ok(None) };
        if scan.fetch.is_some() {
            return Ok(None);
        }
        let Ok(provider) = source_as_provider(&scan.source) else { return Ok(None) };
        let Some(table) = self.tables.scanned_by(&provider) else { return Ok(None) };
        if !table.indexed().minutes {
            return Ok(None);
        }
        let [by] = aggregate.group_expr.as_slice() else { return Ok(None) };
        let Some(minutes) = stretch(by) else { return Ok(None) };
        // The hours and days of the column are UTC's, which begin on whole
        // minutes since 1970.
        let utc = matches!(table.columns().field_with_name(col::TIMESTAMP)?.data_type(), DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) if matches!(zone.as_ref(), "UTC" | "+00:00"));
        if !utc {
            return Ok(None);
        }
        match aggregate.aggr_expr.as_slice() {
            [] => {}
            [count] if counts_rows(count) => {}
            _ => return Ok(None),
        }
        if !scan.filters.iter().all(|filter| table.answers(filter)) {
            return Ok(None);
        }
        let filters = unnormalize_cols(scan.filters.iter().cloned());
        let counts = Arc::new(MinuteCountsTable::new(table.clone(), minutes, filters)?);
        let input = Arc::new(LogicalPlan::TableScan(TableScanBuilder::new(scan.table_name.clone(), provider_as_source(counts)).build()?));
        // The aggregate's columns, under the names it gave them.
        let named: Vec<Expr> = aggregate
            .schema
            .iter()
            .enumerate()
            .map(|(i, (qualifier, field))| {
                let from = if i == 0 { START } else { ROWS };
                Expr::Column(Column::new(Some(scan.table_name.clone()), from)).alias_qualified(qualifier.cloned(), field.name())
            })
            .collect();
        let plan = LogicalPlan::Projection(Projection::try_new(named, input)?);
        Ok(plan.schema().logically_equivalent_names_and_types(&aggregate.schema).then_some(plan))
    }
}

impl OptimizerRule for CountByMinute {
    fn name(&self) -> &str {
        "count_by_minute_from_index"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let replaced = match &plan {
            LogicalPlan::Aggregate(aggregate) => self.counts(aggregate)?,
            _ => None,
        };
        Ok(match replaced {
            Some(counts) => Transformed::yes(counts),
            None => Transformed::no(plan),
        })
    }
}

/// Answers a count of a table's rows by indexed columns from its indexes.
/// See the module.
#[derive(Debug)]
pub struct CountByValues {
    tables: Arc<crate::kept::Registry>,
}

impl CountByValues {
    /// A rule for queries over `tables`.
    pub fn new(tables: Vec<Arc<LogsTable>>) -> Self {
        Self::over(Arc::new(crate::kept::Registry::of(tables)))
    }

    /// A rule for queries over the tables a reader has, whichever they
    /// are when a question is planned.
    pub fn over(tables: Arc<crate::kept::Registry>) -> Self {
        CountByValues { tables }
    }

    /// What to run in the aggregate's place, when the indexes can answer it.
    fn counts(&self, aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
        let LogicalPlan::TableScan(scan) = aggregate.input.as_ref() else { return Ok(None) };
        if scan.fetch.is_some() {
            return Ok(None);
        }
        let Ok(provider) = source_as_provider(&scan.source) else { return Ok(None) };
        let Some(table) = self.tables.scanned_by(&provider) else { return Ok(None) };
        let indexed = table.indexed();
        // One or two columns whose values the indexes hold.
        let mut columns: Vec<String> = Vec::new();
        for expr in &aggregate.group_expr {
            // A column, whatever the plan calls it: a count of a column's
            // distinct values is planned as a count over the column
            // grouped and renamed.
            let column = match expr {
                Expr::Column(column) => column,
                Expr::Alias(alias) => match alias.expr.as_ref() {
                    Expr::Column(column) => column,
                    _ => return Ok(None),
                },
                _ => return Ok(None),
            };
            if !indexed.field(&column.name) || columns.contains(&column.name) {
                return Ok(None);
            }
            columns.push(column.name.clone());
        }
        if columns.is_empty() || columns.len() > 2 {
            return Ok(None);
        }
        // Nothing asked of each group but how many rows it has.
        match aggregate.aggr_expr.as_slice() {
            [] => {}
            [count] if counts_rows(count) => {}
            _ => return Ok(None),
        }
        // And no filter left for anyone to check row by row.
        if !scan.filters.iter().all(|filter| table.answers(filter)) {
            return Ok(None);
        }

        let n_columns = columns.len();
        // A table is given its filters without the table's name on their
        // columns, as a scan of it would be.
        let filters = unnormalize_cols(scan.filters.iter().cloned());
        let counts = Arc::new(ValueCountsTable::new(table.clone(), columns.clone(), filters)?);
        let input = Arc::new(LogicalPlan::TableScan(TableScanBuilder::new(scan.table_name.clone(), provider_as_source(counts)).build()?));
        // The aggregate's columns, under the names it gave them.
        let named: Vec<Expr> = aggregate
            .schema
            .iter()
            .enumerate()
            .map(|(i, (qualifier, field))| {
                let from = if i < n_columns { columns[i].as_str() } else { ROWS };
                Expr::Column(Column::new(Some(scan.table_name.clone()), from)).alias_qualified(qualifier.cloned(), field.name())
            })
            .collect();
        let plan = LogicalPlan::Projection(Projection::try_new(named, input)?);
        Ok(plan.schema().logically_equivalent_names_and_types(&aggregate.schema).then_some(plan))
    }
}

impl OptimizerRule for CountByValues {
    fn name(&self) -> &str {
        "count_by_indexed_values"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let replaced = match &plan {
            LogicalPlan::Aggregate(aggregate) => self.counts(aggregate)?,
            _ => None,
        };
        Ok(match replaced {
            Some(counts) => Transformed::yes(counts),
            None => Transformed::no(plan),
        })
    }
}
