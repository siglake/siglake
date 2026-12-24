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
//! [`NewestFirst`] is the rule that sees such a query: a sort that goes
//! first by the time column (`timestamp`, or the same time as
//! `timestamp_ns`), either way, with a limit, over a scan whose filters the
//! table answers by itself, or over what a projection makes of that scan's
//! rows one for one. It leaves the sort where it is and puts
//! [`NewestRows`] in the table's place: the same table, told how many rows
//! the sort keeps and from which end, so that its scan leaves out the files
//! none of them can be in.
//!
//! What the sort goes by after the time (`ORDER BY timestamp DESC, span_id`)
//! chooses among rows of one time and moves none past a row of another. So
//! the rows it keeps are among those at or past the time that the last row
//! kept has, as without it; but which of the rows at that very time they
//! are, their times do not tell, and the scan returns all of them
//! ([`Newest::finer`]). That very time is a microsecond where the sort goes
//! by `timestamp`, and a file says its times to the nanosecond: files that
//! are apart within it are both at it ([`Newest::level_ns`]).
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
        // By a time column first, and then by whatever it is.
        let [key, then @ ..] = sort.expr.as_slice() else { return Ok(None) };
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
        // Rows of one unit of the time column are at one time to a sort by
        // it, and the next column settles their order wherever in the unit
        // each is: the files' times, which are finer, are held to that.
        let level_ns = match then.is_empty() || column.name == col::TIMESTAMP_NS {
            true => 1,
            false => match table.time_unit_ns() {
                Some(unit) => unit,
                None => return Ok(None),
            },
        };
        let newest = Newest { rows: rows as u64, latest: !key.asc, finer: !then.is_empty() || (column.name == col::TIMESTAMP_NS && table.counts_coarser()), level_ns };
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

    /// A list by the time and then by another column is the list a reader
    /// that looks through every row gives, row for row. The tables are of
    /// 1,200 rows in three files, in row groups of fifty: 40 rows and more
    /// have one time to the nanosecond, spread over row groups and files;
    /// others are apart by a hundred nanoseconds, which `timestamp` does
    /// not tell. No two texts are alike, so each order is of one list.
    ///
    /// In the first table a file's row groups each span the whole of the
    /// file's fifteen seconds, five of them the next file's too. In the
    /// second the rows are written in the order of their times.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_list_by_the_time_and_then_by_another_column_is_the_list_of_every_row() {
        use siglake::batch::Shape;
        use siglake::parquet_out::ParquetOptions;

        use crate::short::tests::{made_with_fields, put_as, records_at};
        use crate::{Engine, Options};

        let second = |n: usize| 1_700_000_000_000_000_000 + n as i64 * 1_000_000_000;
        let mixed = move |i: usize| second(i / 400 * 10 + i * 7 % 15) + (i % 3 / 2) as i64 * 100;
        let in_order = move |i: usize| second(i / 60) + (i % 60 / 40) as i64 * 100;
        let times: [(&str, &(dyn Fn(usize) -> i64 + Sync)); 2] = [("mixed", &mixed), ("in-order", &in_order)];
        for (name, at) in times {
            let dir = std::env::temp_dir().join(format!("siglake-newest-then-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let (location, store, mut table) = made_with_fields(&dir, "logs").await;
            for file in 0..3 {
                let how = ParquetOptions { row_group_rows: 50, map_page_rows: 5, ..ParquetOptions::default() };
                put_as(&store, &mut table, &format!("f{file}"), &records_at(file * 400, 400, "prompt", at), Shape::Otel, true, &how).await;
            }
            let opened = |options: Options| Engine::with_catalog(&[("logs".to_string(), location.clone())], &options, None).unwrap();
            // The reader that reads every row, the one that goes by what footers say, and the one that reads the times first.
            let every = opened(Options { newest_first: false, ..Options::default() });
            let short = [opened(Options { read_times: false, ..Options::default() }), opened(Options { read_times_from_bytes: 0, ..Options::default() })];
            let mut conditions: Vec<String> = ["", "where service_name = 'svc-1'", "where word_terms(body, 'answered')", "where log_attributes['model'] = 'm1'", "where service_name <> 'svc-1'"].map(String::from).into();
            conditions.push(format!("where timestamp_ns >= {} and timestamp_ns < {}", second(8), second(17)));
            conditions.push(format!("where service_name = 'svc-2' and timestamp_ns >= {} and timestamp_ns < {}", second(8) + 50, second(17) + 50));
            let mut fewer = [0; 2];
            for condition in &conditions {
                for (time, way) in [("timestamp", "desc"), ("timestamp", ""), ("timestamp_ns", "desc"), ("timestamp_ns", "")] {
                    for then in ["body", "body desc", "log_attributes['tool'] desc, upper(body)", "timestamp_ns desc, body"] {
                        for limit in ["1", "5", "45 offset 30"] {
                            let sql = format!("select timestamp_ns, body from logs {condition} order by {time} {way}, {then} limit {limit}");
                            let wanted = every.run(&sql).await.unwrap();
                            let rows = |answer: &crate::Answer| serde_json::from_str::<serde_json::Value>(&answer.to_json().unwrap()).unwrap()["rows"].clone();
                            assert_eq!(rows(&wanted).as_array().unwrap().len(), if limit.len() == 1 { limit.parse().unwrap() } else { 45 }, "{name}: {sql}");
                            for (which, reader) in short.iter().enumerate() {
                                let given = reader.run(&sql).await.unwrap();
                                assert_eq!(rows(&given), rows(&wanted), "{name}, reader {which}: {sql}");
                                fewer[which] += u32::from(given.stats["rows_to_read"].as_u64() < wanted.stats["rows_to_read"].as_u64());
                            }
                        }
                    }
                }
            }
            // That it was the short way: of the 240 questions a table answers by itself, those that read fewer rows.
            assert!(fewer[0] >= 144 && fewer[1] >= 144, "{name}: {fewer:?}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// What `reader` answers to `sql`: its rows.
    async fn rows_of(reader: &crate::Engine, sql: &str) -> serde_json::Value {
        let answer = reader.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err:#}"));
        serde_json::from_str::<serde_json::Value>(&answer.to_json().unwrap()).unwrap()["rows"].take()
    }

    /// `timestamp` tells no two rows of one microsecond apart, and a file
    /// says between which nanoseconds its rows lie. Of files that are apart
    /// by less than the microsecond each may hold the rows that a list by
    /// `timestamp` and then by another column begins with: here three files
    /// of a hundred rows, each file at one time 400 nanoseconds after the
    /// last file's, all in one microsecond, or the last in the next.
    #[tokio::test(flavor = "multi_thread")]
    async fn files_apart_within_a_microsecond_are_at_one_time_to_a_list_by_it_and_then_by_another_column() {
        use siglake::batch::Shape;
        use siglake::parquet_out::ParquetOptions;

        use crate::short::tests::{made_with_fields, put_as, records_at};
        use crate::{Engine, Options};

        for begins in [1_700_000_000_000_000_100, 1_700_000_000_000_000_300, -1_700] {
            let dir = std::env::temp_dir().join(format!("siglake-newest-within-{begins}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let (location, store, mut table) = made_with_fields(&dir, "logs").await;
            let how = ParquetOptions { row_group_rows: 50, map_page_rows: 5, ..ParquetOptions::default() };
            for file in 0..3 {
                put_as(&store, &mut table, &format!("f{file}"), &records_at(file * 100, 100, "prompt", |i| begins + (i / 100 * 400) as i64), Shape::Otel, true, &how).await;
            }
            let opened = |options: Options| Engine::with_catalog(&[("logs".to_string(), location.clone())], &options, None).unwrap();
            let every = opened(Options { newest_first: false, ..Options::default() });
            let short = [opened(Options::default()), opened(Options { read_times: false, ..Options::default() }), opened(Options { read_times_from_bytes: 0, ..Options::default() })];
            let mut others = Vec::new();
            for time in ["timestamp", "timestamp desc", "timestamp_ns", "timestamp_ns desc"] {
                for then in ["body", "body desc", "timestamp_ns, body", "timestamp_ns desc, body"] {
                    for condition in ["", "where service_name = 'svc-1'"] {
                        for limit in [1, 5, 33, 90] {
                            let sql = format!("select timestamp_ns, body from logs {condition} order by {time}, {then} limit {limit}");
                            let wanted = rows_of(&every, &sql).await;
                            for (which, reader) in short.iter().enumerate() {
                                if rows_of(reader, &sql).await != wanted {
                                    others.push(format!("reader {which}: {sql}"));
                                }
                            }
                        }
                    }
                }
            }
            let _ = std::fs::remove_dir_all(&dir);
            assert!(others.is_empty(), "from {begins}, {} lists of other rows, among them {:#?}", others.len(), &others[..others.len().min(6)]);
        }
    }

    /// Lists by the time and then by more, made at random, are the lists
    /// of a reader that looks through every row. The rows are a hundred
    /// nanoseconds apart, more or less, and in the files in the order of
    /// their times, as a writer cuts a busy stream: a file ends within the
    /// microsecond the next begins in. One table has them as they were
    /// written; in another eight of the twelve files are merged; in the
    /// third the files' times lie over one another. Half the limits are
    /// within a row of a file's end, where what the files say of their
    /// times settles which are read.
    #[tokio::test(flavor = "multi_thread")]
    async fn lists_at_random_by_the_time_and_then_by_more_are_those_of_every_row() {
        use siglake::batch::Shape;
        use siglake::parquet_out::ParquetOptions;

        use crate::short::tests::{made_with_fields, put_as, records_at};
        use crate::{Engine, Options};

        const FILES: usize = 12;
        const ROWS: usize = 50;
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |most: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % most as u64) as usize
        };
        let mut others = Vec::new();
        for kind in ["in-order", "merged", "mixed"] {
            let dir = std::env::temp_dir().join(format!("siglake-newest-random-{kind}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let begins = 1_700_000_000_000_000_000;
            let mut at = begins;
            let times: Vec<i64> = (0..FILES * ROWS)
                .map(|row| {
                    at += 40 + next(120) as i64;
                    if kind == "mixed" { begins + (row / ROWS * 2_000 + next(6_000)) as i64 } else { at }
                })
                .collect();
            let (first, last) = (*times.iter().min().unwrap(), *times.iter().max().unwrap());
            let (location, store, mut table) = made_with_fields(&dir, "logs").await;
            let how = ParquetOptions { row_group_rows: 25, map_page_rows: 5, ..ParquetOptions::default() };
            for file in 0..FILES {
                if kind == "merged" && file == 8 {
                    #[derive(clap::Parser)]
                    struct Merge {
                        #[command(flatten)]
                        args: siglake::merge::MergeArgs,
                    }
                    let args = <Merge as clap::Parser>::parse_from(["merge", "--table", &location]).args;
                    let report = siglake::merge::merge_table(store.clone(), &args).await.unwrap();
                    assert_eq!((report["files_before"].as_u64(), report["files"].as_u64()), (Some(8), Some(1)), "{report}");
                    table = made_with_fields(&dir, "logs").await.2;
                }
                put_as(&store, &mut table, &format!("f{file}"), &records_at(file * ROWS, ROWS, "prompt", |i| times[i]), Shape::Otel, true, &how).await;
            }
            let opened = |options: Options| Engine::with_catalog(&[("logs".to_string(), location.clone())], &options, None).unwrap();
            let every = opened(Options { newest_first: false, ..Options::default() });
            let short = [opened(Options::default()), opened(Options { read_times: false, ..Options::default() }), opened(Options { read_times_from_bytes: 0, ..Options::default() })];
            let mut fewer = 0;
            for _ in 0..250 {
                let (one, other) = (first + next((last - first) as usize) as i64, first + next((last - first) as usize) as i64);
                let condition = match next(9) {
                    0 => "where service_name = 'svc-1'".to_string(),
                    1 => "where service_name <> 'svc-2' and word_terms(body, 'answered')".to_string(),
                    2 => "where log_attributes['model'] = 'm1'".to_string(),
                    3 => format!("where timestamp_ns >= {} and timestamp_ns < {}", one.min(other), one.max(other)),
                    4 => format!("where timestamp <= to_timestamp_nanos({one}) and service_name = 'svc-0'"),
                    5 => format!("where timestamp >= to_timestamp_nanos({one})"),
                    _ => String::new(),
                };
                let (time, way) = (["timestamp", "timestamp", "timestamp_ns"][next(3)], ["", " desc"][next(2)]);
                let then = ["body", "body desc", "service_name, body", "trace_id desc, body", "timestamp_ns % 3, body desc", "timestamp_ns desc, body", "timestamp_ns, body", "log_attributes['tool'], body desc"][next(8)];
                let limit = match next(4) {
                    0 | 1 => next(FILES - 1) * ROWS + ROWS - 1 + next(3),
                    2 => 1 + next(40),
                    _ => 1 + next(FILES * ROWS),
                };
                let limit = if next(4) == 0 { format!("{} offset {}", 1 + limit / 2, limit - limit / 2) } else { limit.to_string() };
                let sql = format!("select timestamp_ns, body from logs {condition} order by {time}{way}, {then} limit {limit}");
                let answer = every.run(&sql).await.unwrap();
                let (wanted, all) = (rows_of(&every, &sql).await, answer.stats["rows_to_read"].as_u64());
                for (which, reader) in short.iter().enumerate() {
                    if rows_of(reader, &sql).await != wanted {
                        others.push(format!("{kind}, reader {which}: {sql}"));
                    }
                }
                fewer += u32::from(short[0].run(&sql).await.unwrap().stats["rows_to_read"].as_u64() < all);
            }
            assert!(fewer >= 50, "{kind}: {fewer} of the lists read fewer rows than there are");
            let _ = std::fs::remove_dir_all(&dir);
        }
        assert!(others.is_empty(), "{} lists of other rows, among them {:#?}", others.len(), &others[..others.len().min(12)]);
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
        let latest = Some(Newest { rows: 5, latest: true, finer: true, level_ns: 1 });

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
