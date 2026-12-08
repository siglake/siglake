//! SQL table function for ranked reads from a table visible in this session.
use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableFunctionImpl};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::context::TaskContext;
use datafusion::execution::context::{SessionContext, SessionState};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use futures::TryStreamExt;
use siglake_storage::{ranking::RankQuery, FieldFilter, SiglakeStaticTableProvider};
use std::any::Any;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

pub(crate) fn is_requested(sql: &str) -> bool {
    sql.as_bytes()
        .windows(9)
        .any(|word| word.eq_ignore_ascii_case(b"rank_text"))
}

pub async fn register(ctx: &SessionContext, tables: &[String]) -> Result<()> {
    let mut schemas = BTreeMap::new();
    for name in tables {
        let provider = ctx
            .table_provider(datafusion::common::TableReference::bare(name.as_str()))
            .await?;
        schemas.insert(name.to_owned(), provider.schema());
    }
    ctx.register_udtf("rank_text", Arc::new(RankFunction { schemas }));
    Ok(())
}

fn invalid(message: &str) -> DataFusionError {
    DataFusionError::Plan(message.into())
}

#[derive(Debug)]
struct RankFunction {
    schemas: BTreeMap<String, SchemaRef>,
}
impl TableFunctionImpl for RankFunction {
    fn call(&self, args: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        let Some(([base, column, request, k, norms], rest)) = args.split_first_chunk::<5>() else {
            return Err(invalid("rank_text expects table, field, query JSON, result limit and length-normalization flag"));
        };
        fn string(e: &Expr) -> Result<&str> {
            match e {
                Expr::Literal(
                    ScalarValue::Utf8(Some(s))
                    | ScalarValue::Utf8View(Some(s))
                    | ScalarValue::LargeUtf8(Some(s)),
                    _,
                ) => Ok(s),
                _ => Err(invalid(
                    "rank_text requires literal table, field and query arguments",
                )),
            }
        }
        let base = string(base)?.to_owned();
        let column = string(column)?.to_owned();
        let src = self
            .schemas
            .get(&base)
            .ok_or_else(|| invalid("rank_text source table is not registered in this query"))?;
        if !src
            .field_with_name(&column)
            .is_ok_and(|f| f.data_type() == &DataType::Utf8)
            || src.field_with_name("score").is_ok()
        {
            return Err(invalid(
                "rank_text requires a Utf8 search field and a free result column named score",
            ));
        }
        let k = match k {
            Expr::Literal(ScalarValue::Int64(Some(n)), _) => usize::try_from(*n).ok(),
            _ => None,
        }
        .ok_or_else(|| invalid("rank_text expects a non-negative integer result limit"))?;
        let lengths = match norms {
            Expr::Literal(ScalarValue::Boolean(Some(b)), _) => *b,
            _ => {
                return Err(invalid(
                    "rank_text expects a literal length-normalization flag",
                ))
            }
        };
        let original: RankQuery = serde_json::from_str(string(request)?)
            .map_err(|_| invalid("invalid rank_text query JSON"))?;
        let query = original
            .normalized()
            .ok_or_else(|| invalid("rank_text requires nonempty word literals"))?;
        let filters: Vec<FieldFilter> = match rest {
            [] => vec![],
            [conditions] => serde_json::from_str(string(conditions)?)
                .map_err(|_| invalid("invalid rank_text document filters"))?,
            _ => return Err(invalid("rank_text takes at most six arguments")),
        };
        let conditions = filter_sql(&filters, src)?;
        let mut fields = src.fields().to_vec();
        fields.push(Arc::new(Field::new("score", DataType::Float64, false)));
        let schema = Arc::new(Schema::new(fields));
        Ok(Arc::new(RankedTable {
            base,
            column,
            schema,
            k,
            lengths,
            query,
            original,
            filters,
            conditions,
        }))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct RankedTable {
    base: String,
    column: String,
    schema: SchemaRef,
    k: usize,
    lengths: bool,
    query: RankQuery,
    original: RankQuery,
    filters: Vec<FieldFilter>,
    conditions: String,
}

fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Compare native timestamp ticks to nanosecond bounds without casting source
/// values to nanoseconds. This preserves older wide-range timestamps and
/// boundaries between two representable ticks.
fn filter_sql(filters: &[FieldFilter], schema: &Schema) -> Result<String> {
    use arrow::datatypes::TimeUnit;
    let mut clauses = Vec::new();
    for filter in filters {
        let column = filter.column();
        let field = schema
            .field_with_name(column)
            .map_err(|_| invalid("unknown rank_text filter field"))?;
        let name = identifier(column);
        match (filter, field.data_type()) {
            (
                FieldFilter::Utf8Equals { value, .. },
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
            ) => {
                clauses.push(format!("{name} = {}", literal(value)));
            }
            (FieldFilter::TimestampRange { start, end, .. }, DataType::Timestamp(unit, _)) => {
                let scale: i64 = match unit {
                    TimeUnit::Nanosecond => 1,
                    TimeUnit::Microsecond => 1_000,
                    TimeUnit::Millisecond => 1_000_000,
                    TimeUnit::Second => 1_000_000_000,
                };
                let ticks = format!("arrow_cast({name}, 'Int64')");
                clauses.push(format!("{name} IS NOT NULL"));
                for (bound, lower) in [(start, true), (end, false)] {
                    let (value, op, ceil) = match (bound, lower) {
                        (Bound::Included(t), true) => (*t, ">=", true),
                        (Bound::Excluded(t), true) => (*t, ">", false),
                        (Bound::Included(t), false) => (*t, "<=", false),
                        (Bound::Excluded(t), false) => (*t, "<", true),
                        (Bound::Unbounded, _) => continue,
                    };
                    let native =
                        value.div_euclid(scale) + i64::from(ceil && value.rem_euclid(scale) != 0);
                    clauses.push(format!("{ticks} {op} {native}"));
                }
            }
            _ => {
                return Err(invalid(
                    "unsupported data type for rank_text document filter",
                ))
            }
        }
    }
    Ok(if clauses.is_empty() {
        "true".into()
    } else {
        clauses.join(" AND ")
    })
}

/// Compile an exact scan on the bound table for older files, deletes and
/// requests whose posting lists exceed the bounded index read.
struct ScanSql {
    column: String,
    frequencies: BTreeMap<String, String>,
    weights: BTreeMap<String, String>,
    lengths: bool,
}
impl ScanSql {
    fn frequency(&mut self, text: &str) -> String {
        let next = format!("__rf{}", self.frequencies.len());
        self.frequencies
            .entry(text.to_owned())
            .or_insert(next)
            .clone()
    }
    fn weight(&mut self, word: &str) -> String {
        self.frequency(word);
        let next = format!("__rw{}", self.weights.len());
        self.weights.entry(word.to_owned()).or_insert(next).clone()
    }
    fn clause(&mut self, q: &RankQuery) -> (String, String) {
        match q {
            RankQuery::Word(t) => self.scored(std::slice::from_ref(t)),
            RankQuery::Phrase(t) => self.scored(t),
            RankQuery::Prefix(t) => {
                let p = format!("word_prefix({}, {})", self.column, literal(t));
                (p, "1.0".into())
            }
            RankQuery::Boolean {
                required,
                optional,
                excluded,
                minimum_optional,
            } => {
                let mut elig = Vec::new();
                let mut contributions = Vec::new();
                for q in required {
                    let (p, s) = self.clause(q);
                    elig.push(format!("({p})"));
                    contributions.push(format!("({s})"));
                }
                for q in excluded {
                    let (p, _) = self.clause(q);
                    elig.push(format!("NOT coalesce(({p}), false)"));
                }
                let mut flags = Vec::new();
                for q in optional {
                    let (p, s) = self.clause(q);
                    flags.push(format!("(CASE WHEN {p} THEN 1 ELSE 0 END)"));
                    contributions.push(format!("(CASE WHEN {p} THEN {s} ELSE 0.0 END)"));
                }
                if *minimum_optional > 0 {
                    if flags.is_empty() {
                        elig.push("false".into());
                    } else {
                        elig.push(format!("({}) >= {minimum_optional}", flags.join("+")));
                    }
                }
                (
                    if elig.is_empty() {
                        "true".into()
                    } else {
                        elig.join(" AND ")
                    },
                    if contributions.is_empty() {
                        "0.0".into()
                    } else {
                        contributions.join("+")
                    },
                )
            }
        }
    }
    fn scored(&mut self, terms: &[String]) -> (String, String) {
        let tf = self.frequency(&terms.join(" "));
        let weights = terms
            .iter()
            .map(|w| self.weight(w))
            .collect::<Vec<_>>()
            .join("+");
        let dl = if self.lengths { "__rdl" } else { "1" };
        (
            format!("{tf}>0"),
            format!("bm25_score({tf},{dl},__ravg,{weights})"),
        )
    }
    fn select(mut self, fields: &[String], q: &RankQuery, k: usize, conditions: &str) -> String {
        // Keep source names distinct from generated internal aliases, even
        // when a user table has columns called __rf0 or __ravg.
        let mut source = fields
            .iter()
            .enumerate()
            .map(|(i, f)| format!("{} AS __rp{i}", identifier(f)))
            .collect::<Vec<_>>();
        let projection = fields
            .iter()
            .enumerate()
            .map(|(i, f)| format!("__rp{i} AS {},", identifier(f)))
            .collect::<Vec<_>>()
            .join("");
        let raw = self.column.clone();
        self.column = "__rtext".into();
        source.push(format!("{raw} AS __rtext"));
        source.push(format!("({conditions}) AS __rallowed"));
        let (p, s) = self.clause(q);
        let mut ctes = vec![format!(
            "source_fields AS (SELECT {} FROM __rank_source)",
            source.join(",")
        )];
        let mut from = "source_fields";
        if !self.frequencies.is_empty() {
            let freqs = self
                .frequencies
                .iter()
                .map(|(t, a)| format!("text_frequency(__rtext,{}) AS {a}", literal(t)))
                .collect::<Vec<_>>()
                .join(",");
            ctes.push(format!("features AS (SELECT *,text_token_count(__rtext) AS __rdl,{freqs} FROM source_fields)"));
            let weights = self
                .weights
                .iter()
                .map(|(t, a)| {
                    format!(
                        "bm25_idf(count(*) FILTER (WHERE {}>0),count(*)) AS {a}",
                        self.frequencies[t]
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            ctes.push(format!(
                "corpus AS (SELECT avg(coalesce(__rdl,0)) AS __ravg,{weights} FROM features)"
            ));
            from = "features CROSS JOIN corpus";
        }
        format!("WITH {} SELECT {projection} CAST(({s}) AS DOUBLE) AS score FROM {from} WHERE (__rallowed) AND ({p}) ORDER BY score DESC LIMIT {k}",ctes.join(","))
    }
}

#[async_trait]
impl TableProvider for RankedTable {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::View
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let state = state
            .as_any()
            .downcast_ref::<SessionState>()
            .ok_or_else(|| invalid("rank_text requires a DataFusion session"))?;
        let session = SessionContext::new_with_state(state.clone());
        let base = session
            .table_provider(datafusion::common::TableReference::bare(self.base.as_str()))
            .await?;
        let requested = projection
            .cloned()
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&requested)?);
        let part = RankedPartition {
            table: self.clone(),
            schema: schema.clone(),
            source: base,
        };
        Ok(Arc::new(StreamingTableExec::try_new(
            schema,
            vec![Arc::new(part)],
            None,
            [],
            false,
            None,
        )?))
    }
}

#[derive(Debug, Clone)]
struct RankedPartition {
    table: RankedTable,
    schema: SchemaRef,
    source: Arc<dyn TableProvider>,
}

impl RankedPartition {
    fn projected(&self, scored: RecordBatch) -> Result<RecordBatch> {
        let arrays = self
            .schema
            .fields()
            .iter()
            .map(|f| {
                scored
                    .column_by_name(f.name())
                    .cloned()
                    .ok_or_else(|| invalid("ranked projection is absent"))
            })
            .collect::<Result<Vec<_>>>()?;
        let opts =
            arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(scored.num_rows()));
        Ok(RecordBatch::try_new_with_options(
            self.schema.clone(),
            arrays,
            &opts,
        )?)
    }
}

impl PartitionStream for RankedPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, task: Arc<TaskContext>) -> SendableRecordBatchStream {
        let this = self.clone();
        let schema = this.schema.clone();
        let stream = async_stream::try_stream! {
            let fields = this.schema.fields().iter().filter(|f| f.name() != "score")
                .map(|f| f.name().clone()).collect::<Vec<_>>();
            let bypass = task.session_config().get_extension::<siglake_storage::OrderedScanTuning>()
                .is_some_and(|c| c.bypass_reader_caches);
            let table = &this.table;
            let indexed = if let Some(source) = this.source.as_any().downcast_ref::<SiglakeStaticTableProvider>() {
                source.indexed_top_k(&table.column, &table.query, &fields, table.k, table.lengths, bypass, &table.filters)
                    .await.map_err(|e| DataFusionError::External(e.into()))?
            } else { None };
            if let Some(scored) = indexed {
                yield this.projected(scored)?;
            } else {
                let ctx = SessionContext::new_with_config_rt(task.session_config().clone(), task.runtime_env().clone());
                ctx.register_table("__rank_source", this.source.clone())?;
                crate::udfs::register_udfs(&ctx);
                let sql = ScanSql {
                    column: identifier(&table.column), frequencies: BTreeMap::new(),
                    weights: BTreeMap::new(), lengths: table.lengths,
                }.select(&fields, &table.original, table.k, &table.conditions);
                let mut batches = ctx.sql(&sql).await?.execute_stream().await?;
                while let Some(scored) = batches.try_next().await? {
                    yield this.projected(scored)?;
                }
            }
        };
        Box::pin(RecordBatchStreamAdapter::new(schema, stream))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Float64Array, StringArray};
    use datafusion::datasource::MemTable;

    #[tokio::test]
    async fn field_fallback_filters_before_top_k_and_after_corpus_statistics() -> Result<()> {
        use arrow::array::TimestampMicrosecondArray;
        use arrow::datatypes::TimeUnit;
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("message", DataType::Utf8, false),
            Field::new("service", DataType::Utf8, true),
            Field::new(
                "time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["ok ok", "ok", "ok", "ok", "other"])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("a"),
                    Some("a"),
                    None,
                    Some("b"),
                ])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(-2),
                    Some(-1),
                    Some(0),
                    Some(1),
                    None,
                ])),
            ],
        )?;
        ctx.register_table(
            "logs",
            Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
        )?;
        register(&ctx, &["logs".into()]).await?;
        let sql = r#"SELECT score FROM rank_text('logs','message','{"word":"ok"}',1,false,
            '[{"utf8_equals":{"column":"service","value":"a"}},{"timestamp_range":{"column":"time","start":{"Included":-1999},"end":{"Excluded":0}}}]')"#;
        let batches = ctx.sql(sql).await?.collect().await?;
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        let score = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0);
        let expected = siglake_storage::ranking::bm25(
            1,
            1,
            6.0 / 5.0,
            siglake_storage::ranking::inverse_document_frequency(4, 5).unwrap(),
        )
        .unwrap();
        assert!((score - expected).abs() < 1e-12);
        Ok(())
    }

    #[tokio::test]
    async fn visible_table_fallback_scores_and_projects_duplicate_rows() -> Result<()> {
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("message", DataType::Utf8, true),
            Field::new("__rf0", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("a a a"),
                    Some("a b"),
                    Some("a a a"),
                    None,
                ])),
                Arc::new(StringArray::from(vec!["first", "second", "third", "empty"])),
            ],
        )?;
        ctx.register_table(
            "logs",
            Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
        )?;
        register(&ctx, &["logs".into()]).await?;
        let expr = r#"rank_text('logs','message','{"phrase":["A","a"]}',2,false)"#;
        let df = ctx
            .sql(&format!("SELECT score,__rf0 FROM {expr} ORDER BY __rf0"))
            .await?;
        assert!(matches!(
            crate::coordinator::classify(df.logical_plan()),
            crate::coordinator::DistPlan::Local
        ));
        let batches = df.collect().await?;
        let all = arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
        let names = all
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            names.iter().collect::<Vec<_>>(),
            vec![Some("first"), Some("third")]
        );
        let scores = all
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let idf = siglake_storage::ranking::inverse_document_frequency(3, 4).unwrap();
        let expected = siglake_storage::ranking::bm25(2, 1, 2.0, idf * 2.0).unwrap();
        assert!(scores.iter().all(|s| (s.unwrap() - expected).abs() < 1e-12));
        let err = ctx
            .sql(r#"SELECT * FROM rank_text('hidden','message','{"word":"a"}',2,false)"#)
            .await;
        assert!(err.is_err());
        Ok(())
    }
}
