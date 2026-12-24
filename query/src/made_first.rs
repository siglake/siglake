//! Columns that are made before they are asked.
//!
//! `with b as (select case when a = '' then null else a end as a from t)` makes
//! a column of another. Asked for by a filter it is written out: DataFusion takes
//! `where a = 'x'` down through each such `with` to the table, with all that the
//! column stands for in place of its name. A step that says its column three
//! times makes it three times as long, and ten of them 59,000 times. That filter
//! is made anew for each file that is opened, on every thread at once, and gone
//! through for each group of its rows. So do the filters that a `max`, an `order
//! by` with a `limit` and a join ask the files by as they go.
//!
//! Ten steps of such a question ended a reader of 8 GiB, in 700 bytes. Yet
//! nothing is gained by it: a file is not told by the least and the most it has
//! of a column whether a long expression of that can be true, and to work out
//! 59,000 parts for each row takes longer than to work out ten steps.
//!
//! So where what a question asks the files by would come to more than a reader is
//! told ([`Parts`]), the longest of its columns are made first and then asked: in
//! the select that makes it, such a column is put into [`function`], which gives
//! back what it is given. DataFusion moves no filter below a column that may be
//! another each time it is asked for, and that is what the function says of
//! itself. It writes that column into no filter, neither as it plans a question
//! nor for what a step asks the scans while it runs. The filter is asked of the
//! rows as they come from the select. What is asked of other columns goes down to
//! the table as before, the other conditions of the same `where` among it.
//!
//! It does the same for a column that is only selected, where its type is long to
//! tell. A scan is asked for the type of all it gives with each file it opens. A
//! cast asks for that of what it casts twice, and what compares two values asks
//! both of theirs: ten steps of `cast(cast(a as varchar) in ('1', '2') as int)`
//! asked 59,000 times, for each of thousands of groups of rows. The type of what
//! a function gives is known, so that nothing under it is asked.
//!
//! What the columns of a plan come to is counted by [`crate::written`]. A
//! question that comes to little is planned as it always was.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::Result;
use datafusion::execution::SessionState;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::logical_expr::expr::{Alias, Exists, InSubquery, ScalarFunction, SetComparison};
use crate::chains::Room;
use crate::written::{held, Held};
use datafusion::logical_expr::{ColumnarValue, EmptyRelation, Expr, JoinType, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Subquery, Volatility};

/// What the function is called in a plan that is shown. A question cannot call
/// it: the reader does not know it by its name.
pub const NAME: &str = "made_first";

/// How many parts a question may have gone through again for each file that is
/// opened ([`Held::asks`]), before columns are made first. 0: any number.
pub const PARTS: usize = 1_000;

/// [`PARTS`], as a reader was told.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Parts(pub f64);

impl Parts {
    pub fn of(parts: usize) -> Parts {
        Parts(if parts > 0 { parts as f64 } else { f64::INFINITY })
    }

    /// As the reader of `state` was told.
    pub fn told(state: &SessionState) -> Parts {
        state.config().get_extension::<Parts>().map_or(Parts::of(PARTS), |parts| *parts)
    }
}

/// `plan` as it is to be planned: as it is, where its filters come to no more
/// than `most`, or with as few of its columns made first as have them come to no
/// more: those that are longer than `most` alone, than a tenth of it, or than a
/// hundredth. And how much there is to plan ([`Held::size`]). Refused where it
/// takes more than there is `room` for even so.
pub fn planned(plan: LogicalPlan, room: Room, most: Parts) -> Result<(LogicalPlan, f64)> {
    let whole = held(&plan, room, f64::INFINITY);
    let asks = whole.as_ref().map_or(f64::INFINITY, |whole| whole.asks);
    if asks <= most.0 {
        return whole.map(|whole| (plan, whole.size));
    }
    let mut least: Option<Held> = None;
    for part in [1.0, 10.0, 100.0] {
        let Ok(made) = held(&plan, room, most.0 / part) else { continue };
        let enough = made.asks <= most.0;
        if least.as_ref().is_none_or(|least| made.asks < least.asks) {
            least = Some(made);
        }
        if enough {
            break;
        }
    }
    match least {
        // What is long because it is typed so is no shorter for it, and may be
        // told by a table's index.
        Some(made) if made.asks <= asks / 2.0 => Ok((made.first.in_plan(&plan)?, made.size)),
        _ => whole.map(|whole| (plan, whole.size)),
    }
}

/// The columns that are made first: which of a select's, by where the select is
/// in the plan they were counted in.
#[derive(Debug, Default)]
pub struct Columns(HashMap<*const LogicalPlan, Vec<usize>>);

impl Columns {
    pub fn add(&mut self, select: &LogicalPlan, column: usize) {
        self.0.entry(std::ptr::from_ref(select)).or_default().push(column);
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// `plan`, which they were counted in, with each put into the function. Only
    /// the steps over one of them are made anew.
    pub fn in_plan(&self, plan: &LogicalPlan) -> Result<LogicalPlan> {
        Ok(self.within(plan)?.unwrap_or_else(|| plan.clone()))
    }

    /// The same, where there is one in `plan`.
    fn within(&self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        if self.is_empty() {
            return Ok(None);
        }
        let inputs = plan.inputs();
        let below = inputs.iter().map(|input| self.within(input)).collect::<Result<Vec<_>>>()?;
        let mut anew = below.iter().any(Option::is_some);
        let here = self.0.get(&std::ptr::from_ref(plan));
        let mut exprs = plan.expressions();
        for (at, expr) in exprs.iter_mut().enumerate() {
            let asked = self.asked(expr.clone())?;
            anew |= asked.transformed || here.is_some_and(|here| here.contains(&at));
            *expr = match here {
                Some(here) if here.contains(&at) => first(asked.data, plan, at),
                _ => asked.data,
            };
        }
        if !anew {
            return Ok(None);
        }
        let inputs = below.into_iter().zip(inputs).map(|(below, input)| below.unwrap_or_else(|| input.clone())).collect();
        plan.with_new_exprs(exprs, inputs).map(Some)
    }

    /// `expr` with those in the selects that it asks.
    fn asked(&self, expr: Expr) -> Result<Transformed<Expr>> {
        let of = |subquery: &Subquery| -> Result<Option<Subquery>> { Ok(self.within(&subquery.subquery)?.map(|plan| subquery.with_plan(Arc::new(plan)))) };
        expr.transform_up(|expr| {
            let anew = match &expr {
                Expr::ScalarSubquery(asked) => of(asked)?.map(Expr::ScalarSubquery),
                Expr::Exists(asked) => of(&asked.subquery)?.map(|subquery| Expr::Exists(Exists { subquery, negated: asked.negated })),
                Expr::InSubquery(asked) => of(&asked.subquery)?.map(|subquery| Expr::InSubquery(InSubquery { expr: asked.expr.clone(), subquery, negated: asked.negated })),
                Expr::SetComparison(asked) => of(&asked.subquery)?.map(|subquery| Expr::SetComparison(SetComparison { subquery, ..asked.clone() })),
                _ => None,
            };
            Ok(match anew {
                Some(anew) => Transformed::yes(anew),
                None => Transformed::no(expr),
            })
        })
    }
}

/// `expr`, which makes the column at `at` of `select`, put into the function, and
/// called what it was.
fn first(expr: Expr, select: &LogicalPlan, at: usize) -> Expr {
    let within = |expr: Expr| Expr::ScalarFunction(ScalarFunction::new_udf(function(), vec![expr]));
    match expr {
        Expr::Alias(alias) => Expr::Alias(Alias { expr: Box::new(within(*alias.expr)), ..alias }),
        expr => {
            let (table, field) = select.schema().qualified_field(at);
            within(expr).alias_qualified(table.cloned(), field.name())
        }
    }
}

/// DataFusion's rule that takes a `limit` down, and the first few rows of an
/// order to below a `left join`. Whether there is such a join it asks last: it
/// goes down through the selects under the `order by`, and at each writes out
/// what the order is by, a column that is made first like any other. Twenty
/// steps of a `case` that says its column three times took all the memory there
/// is, with no join in the question.
///
/// So the rule is not shown what is under an `order by` where it could do
/// nothing with it, and where a column is made first on the way to the join.
#[derive(Debug)]
pub struct Limits(Arc<dyn OptimizerRule + Send + Sync>);

impl Limits {
    /// `rules` with that one put so.
    pub fn of(rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
        rules.into_iter().map(|rule| if rule.name() == "push_down_limit" { Arc::new(Limits(rule)) } else { rule }).collect()
    }

    /// Whether the first few of `input` in an order may be taken from one side
    /// of a join in it, with none of the columns on the way made first.
    fn may_go_down(input: &LogicalPlan) -> bool {
        // Down to what is no select, if no column on the way is made first.
        fn under(mut plan: &LogicalPlan) -> Option<&LogicalPlan> {
            loop {
                plan = match plan {
                    LogicalPlan::Projection(select) if select.expr.iter().any(stands_in) => return None,
                    LogicalPlan::Projection(select) => &select.input,
                    LogicalPlan::SubqueryAlias(named) => &named.input,
                    _ => return Some(plan),
                }
            }
        }
        let Some(LogicalPlan::Join(join)) = under(input) else { return false };
        match join.join_type {
            JoinType::Left | JoinType::LeftMark => under(&join.left).is_some(),
            JoinType::Right | JoinType::RightMark => under(&join.right).is_some(),
            _ => false,
        }
    }

    /// `plan`, a `limit` or an `order by`, with nothing in place of what is under
    /// the `order by` where that is not to be shown, and what it was.
    fn hidden(plan: LogicalPlan) -> (LogicalPlan, Option<Arc<LogicalPlan>>) {
        match plan {
            LogicalPlan::Sort(mut sort) if !Self::may_go_down(&sort.input) => {
                let nothing = LogicalPlan::EmptyRelation(EmptyRelation { produce_one_row: false, schema: sort.input.schema().clone() });
                let was = std::mem::replace(&mut sort.input, Arc::new(nothing));
                (LogicalPlan::Sort(sort), Some(was))
            }
            LogicalPlan::Limit(mut limit) => {
                let (input, was) = Self::hidden(Arc::unwrap_or_clone(limit.input));
                limit.input = Arc::new(input);
                (LogicalPlan::Limit(limit), was)
            }
            plan => (plan, None),
        }
    }

    /// `plan` with `was` put back under its `order by`.
    fn shown(plan: LogicalPlan, was: Arc<LogicalPlan>) -> Result<LogicalPlan> {
        match plan {
            LogicalPlan::Sort(mut sort) => {
                sort.input = was;
                Ok(LogicalPlan::Sort(sort))
            }
            LogicalPlan::Limit(mut limit) => {
                limit.input = Arc::new(Self::shown(Arc::unwrap_or_clone(limit.input), was)?);
                Ok(LogicalPlan::Limit(limit))
            }
            plan => datafusion::common::internal_err!("a limit over an order became {}", plan.display()),
        }
    }
}

impl OptimizerRule for Limits {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let (plan, was) = Self::hidden(plan);
        let made = self.0.rewrite(plan, config)?;
        match was {
            Some(was) => made.map_data(|plan| Self::shown(plan, was)),
            None => Ok(made),
        }
    }
}

/// Whether a column in `expr` is made first.
pub fn stands_in(expr: &Expr) -> bool {
    expr.exists(|part| Ok(matches!(part, Expr::ScalarFunction(call) if is(&call.func)))).unwrap_or(true)
}

/// The function.
pub fn function() -> Arc<ScalarUDF> {
    static FUNCTION: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(MadeFirst { signature: Signature::any(1, Volatility::Volatile) })));
    FUNCTION.clone()
}

/// Whether `function` is it.
pub fn is(function: &ScalarUDF) -> bool {
    function.inner().downcast_ref::<MadeFirst>().is_some()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MadeFirst {
    signature: Signature,
}

impl ScalarUDFImpl for MadeFirst {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, of: &[DataType]) -> Result<DataType> {
        Ok(of.first().cloned().unwrap_or(DataType::Null))
    }

    /// Whatever is known of what it is given: whether it may be null, and what
    /// is noted of it.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        args.arg_fields.first().cloned().ok_or_else(|| datafusion::common::plan_datafusion_err!("{NAME}: of one column"))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args.into_iter().next().ok_or_else(|| datafusion::common::plan_datafusion_err!("{NAME}: of one column"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::datasource::physical_plan::{FileSource, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::optimizer::Optimizer;
    use datafusion::prelude::SessionContext;

    const TWICE: &str = "case when a > 1 then a + 1 else a end";
    const CAST: &str = "cast(cast(a as varchar) in ('1', '2') as int)";

    /// `last` asked of `n` `with`s, each of which makes `a` by `step` of the one
    /// before it.
    fn chain(from: &str, n: usize, step: &str, last: &str) -> String {
        let steps: Vec<String> = (1..=n).map(|i| format!("t{i} as (select {step} as a, b from t{})", i - 1)).collect();
        format!("with t0 as ({from}), {} {}", steps.join(", "), last.replace("LAST", &format!("t{n}")))
    }

    async fn plan(ctx: &SessionContext, sql: &str) -> LogicalPlan {
        ctx.state().create_logical_plan(sql).await.unwrap_or_else(|err| panic!("{sql}: {err}"))
    }

    fn words(plan: &LogicalPlan) -> String {
        plan.display_indent().to_string()
    }

    /// Each made first is said again with all under it, so that hundreds of such
    /// steps are refused all the same, by what a reader does untold: as they are
    /// written, or once they are optimized. On a thread with a reader's stack.
    #[test]
    fn hundreds_that_are_made_first_are_refused() {
        let asked = std::thread::Builder::new().stack_size(crate::chains::STACK_BYTES).spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let (ctx, room) = (SessionContext::new(), Room::of_seconds(crate::chains::DEFAULT_SECONDS));
            for (n, passes) in [(100, true), (300, false)] {
                let sql = chain("select value as a, value % 3 as b from range(0, 9)", n, CAST, "select max(a) from LAST");
                let made = planned(runtime.block_on(plan(&ctx, &sql)), room, Parts::of(PARTS));
                let passed = made.and_then(|(made, _)| ctx.state().optimize(&made)).and_then(|made| crate::written::arranged(&made, room));
                assert_eq!(passed.is_ok(), passes, "{n}: {:?}", passed.err());
            }
        });
        asked.unwrap().join().unwrap();
    }

    /// Only where the filters come to more than there may be, and then as few as
    /// have them come to less.
    #[tokio::test]
    async fn a_column_is_made_first_where_the_filters_are_too_long_and_nowhere_else() {
        let ctx = SessionContext::new();
        let from = "select value as a, value % 3 as b from range(0, 9)";
        for (n, last, most, first) in [
            (4, "select count(*) from LAST where a = 7", PARTS, 0),
            (40, "select count(*) from LAST where a = 7", PARTS, 1),
            (40, "select count(*) from LAST where a = 7", 0, 0),
            (40, "select max(a), max(b) from LAST", PARTS, 1),
            (40, "select a, b from LAST order by b, a limit 5", PARTS, 1),
            (40, "select count(*) from LAST x join LAST y on x.a = y.a", PARTS, 1),
            (40, "select count(*) from range(0, 9) where value in (select a from LAST)", PARTS, 1),
            (40, "select value from range(0, 9) where value = (select max(a) from LAST)", PARTS, 1),
            // In no filter.
            (40, "select sum(a), b from LAST group by b", PARTS, 0),
            (40, "select a from LAST order by a", PARTS, 0),
            (40, "select count(*) from LAST where b = 1", PARTS, 0),
        ] {
            let sql = chain(from, n, TWICE, last);
            let given = plan(&ctx, &sql).await;
            let made = planned(given.clone(), Room::of_seconds(0.0), Parts::of(most)).unwrap().0;
            let there = words(&made).matches(NAME).count();
            assert!(if first == 0 { there == 0 && made == given } else { there > 0 && there < 4 * n }, "{last}, {n} of {most}: {there}");
            assert_eq!(made.schema(), given.schema(), "{last}");
        }
        // What is selected and filtered by nothing is asked for its type for
        // each file: of a cast of what is compared, three times as often with
        // each upon another; of anything else as often as it is long.
        for (n, step, last, first) in [
            (4, CAST, "select count(distinct a) from LAST", false),
            (12, CAST, "select count(distinct a) from LAST", true),
            (12, "cast(starts_with(cast(a as varchar), '1') as int)", "select sum(a) from LAST", true),
            (12, "coalesce(cast(a = 1 as int), b)", "select a, b from LAST", true),
            (300, "a + 1", "select count(distinct a) from LAST", false),
            (12, TWICE, "select a, b from LAST", false),
        ] {
            let sql = chain(from, n, step, last);
            let made = planned(plan(&ctx, &sql).await, Room::of_seconds(0.0), Parts::of(PARTS)).unwrap().0;
            assert_eq!(words(&made).contains(NAME), first, "{n} of {step}: {last}");
        }
        // Many of middling length, and one said many times, come to as much.
        let columns = (0..200).map(|i| format!("a + {i} as a{i}")).collect::<Vec<_>>().join(", ");
        let all = (0..200).map(|i| format!("max(a{i})")).collect::<Vec<_>>().join(", ");
        let sql = chain(from, 4, TWICE, &format!("select {all} from (select {columns} from LAST)"));
        assert!(words(&planned(plan(&ctx, &sql).await, Room::of_seconds(0.0), Parts::of(PARTS)).unwrap().0).contains(NAME));
        let or = (0..500).map(|i| format!("a = {i}")).collect::<Vec<_>>().join(" or ");
        let sql = chain(from, 4, TWICE, &format!("select count(*) from LAST where {or}"));
        assert!(words(&planned(plan(&ctx, &sql).await, Room::of_seconds(0.0), Parts::of(PARTS)).unwrap().0).contains(NAME));
        // What is long as it is typed is left: a table's index may answer it.
        let list = (0..5_000).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
        for sql in [format!("select count(*) from range(0, 9) where value in ({list})"), format!("select count(*) from (select value in ({list}) as f from range(0, 9)) where f")] {
            let given = plan(&ctx, &sql).await;
            assert!(planned(given.clone(), Room::of_seconds(0.0), Parts::of(100)).unwrap().0 == given, "{}", &sql[..80]);
        }
        // With as much room as a reader has unless it is told: refused where it
        // is written out, and planned where it is not.
        let sql = chain(from, 40, TWICE, "select count(*) from LAST where a = 7");
        assert!(planned(plan(&ctx, &sql).await, Room::default(), Parts::of(0)).unwrap_err().to_string().contains("too large to be planned"));
        planned(plan(&ctx, &sql).await, Room::default(), Parts::of(PARTS)).unwrap();
    }

    /// The names and the types of an answer's columns are what they were.
    #[tokio::test]
    async fn a_column_made_first_is_called_what_it_was() {
        let ctx = SessionContext::new();
        let given = plan(&ctx, &chain("select value as a, value % 3 as b from range(0, 9)", 12, TWICE, "select case when a > 1 then a + 1 else a end, b from LAST order by 1 limit 3")).await;
        let made = planned(given.clone(), Room::of_seconds(0.0), Parts::of(10)).unwrap().0;
        assert!(words(&made).contains(NAME) && made.schema() == given.schema(), "{}", words(&made));
    }

    /// The rule that takes a `limit` down does what DataFusion's does, but for
    /// an `order by` with a column under it that is made first.
    #[tokio::test]
    async fn a_limit_goes_down_as_it_does_and_writes_no_long_column_out() {
        let own = SessionContext::new();
        let rules = Optimizer::new().rules;
        assert_eq!(rules.iter().filter(|rule| rule.name() == "push_down_limit").count(), 1, "DataFusion's rule has another name");
        let ours = SessionContext::new_with_state(SessionStateBuilder::new().with_optimizer_rules(Limits::of(rules)).with_default_features().build());
        let from = "select value as a, value % 3 as b from range(0, 9)";
        let mut below = 0;
        for last in [
            "select a from LAST order by b, a limit 5",
            "select a from LAST order by b, a limit 5 offset 2",
            "select * from (select a, b from LAST order by b limit 7) order by a limit 5",
            "select x.a from LAST x left join LAST y on x.a = y.a order by x.b, x.a limit 5",
            "select y.a from LAST x right join LAST y on x.a = y.a order by y.b limit 5 offset 1",
            "select x.a from LAST x join LAST y on x.a = y.a order by x.a limit 5",
            "select z from (select x.a as z, x.b from LAST x left join LAST y on x.a = y.a) order by z limit 5",
            "select a from LAST limit 5",
            "select a from LAST union all select a from LAST order by a limit 5",
        ] {
            let sql = chain(from, 3, TWICE, last);
            let (given, made) = (own.state().optimize(&plan(&own, &sql).await).unwrap(), ours.state().optimize(&plan(&ours, &sql).await).unwrap());
            assert_eq!(words(&made), words(&given), "{last}");
            below += usize::from(words(&made).matches("Sort:").count() > 1);
        }
        assert!(below >= 3, "the first few of a left join's order go down to one side of it: {below}");
        // 60 steps, which written out are 10 to the power of 18.
        for last in ["select a from LAST order by b, a limit 5", "select a from LAST order by b, a limit 5 offset 2", "select x.a from LAST x left join LAST y on x.a = y.a order by x.b, x.a limit 5", "select x.a from range(0, 9) y left join (select * from LAST) x on x.a = y.value order by y.value, x.a limit 5"] {
            let sql = chain(from, 60, TWICE, last);
            let made = ours.state().optimize(&planned(plan(&ours, &sql).await, Room::default(), Parts::of(PARTS)).unwrap().0).unwrap();
            assert!(words(&made).contains(NAME) && words(&made).len() < 100_000, "{last}: {}", words(&made).len());
        }
    }

    /// What is asked of a table's files with columns made first is answered as it
    /// is with every column written out, and sixty steps of what ended a reader
    /// at ten are answered.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_is_made_first_is_answered_as_it_is_written_out() {
        use crate::short::tests::{made, put_as, records};
        use siglake::{batch::Shape, parquet_out::ParquetOptions};
        let dir = std::env::temp_dir().join(format!("siglake-made-first-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "logs").await;
        for file in 0..3 {
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 100, 100, "prompt"), Shape::Otel, true, &ParquetOptions::default()).await;
        }
        let engine = |parts: usize| crate::Engine::with_catalog(&[("logs".to_string(), location.clone())], &crate::Options { max_filter_parts: parts, ..crate::Options::default() }, None).unwrap();
        let (never, first, often) = (engine(0), engine(PARTS), engine(1));
        let from = "select severity_number + length(service_name) as a, timestamp_ns as b from logs";
        let rows = async |engine: &crate::Engine, sql: &str| String::from_utf8(engine.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err}")).written.concat()).unwrap();
        let steps = [TWICE, "coalesce(nullif(a, 9), a - 1)", "case when a > 5 then a + 1 when a < 0 then a - 1 when a <= 5 then a end", "cast(a between a - 1 and a + 1 as int) + a", "case when a % 7 = 3 then null else a end", "cast(cast(a as varchar) in ('9', '10', '12') as int) + a"];
        let lasts = [
            "select max(a) as x, max(b) as y from LAST",
            "select a, b from LAST order by b, a limit 5",
            "select a, b from LAST order by a desc nulls last, b limit 5",
            "select count(*) as n from LAST where a = 12",
            "select count(*) as n from LAST where a in (3, 11, 12) and b % 2 = 0",
            "select count(*) as n from LAST where a is null",
            "select a, count(*) as n from LAST group by a having a > 9 order by a",
            "select count(*) as n from LAST x join LAST y on x.a = y.a and x.b = y.b",
            "select count(*) as n from LAST x left join (select * from LAST where a > 11) y on x.b = y.b where y.a is null",
            "select count(*) as n from LAST x where exists (select 1 from LAST y where y.a = x.a and y.b > x.b)",
            "select x.b, (select max(y.a) from LAST y where y.b = x.b) as m from LAST x order by x.b limit 3",
            "select count(*) as n from LAST where a not in (select a from LAST where a < 12 and a is not null)",
            "select a, b, row_number() over (partition by a order by b) as n from LAST qualify n = 2 order by a",
            "select count(*) as n from (select a from LAST union all select a + 1 from LAST) where a = 12",
        ];
        let (mut unless_told, mut made_so) = (0, 0);
        for step in steps {
            for last in lasts {
                let sql = chain(from, 3, step, last);
                let given = rows(&never, &sql).await;
                assert_eq!(rows(&first, &sql).await, given, "{sql}");
                assert_eq!(rows(&often, &sql).await, given, "{sql}");
                unless_told += usize::from(engine_plan(&first, &sql).await.contains(NAME));
                made_so += usize::from(engine_plan(&often, &sql).await.contains(NAME));
            }
        }
        // All but those that ask nothing of the column, or as much without.
        assert!(made_so * 4 > steps.len() * lasts.len() * 3 && unless_told < made_so, "{made_so} and {unless_told}");
        // Each step adds one to what is over one.
        let least = rows(&never, &format!("select max(a) as x, max(b) as y from ({from})")).await;
        let sixty = rows(&first, &chain(from, 60, TWICE, "select max(a) - 60 as x, max(b) as y from LAST")).await;
        assert_eq!(sixty, least);
        // And forty of what the optimizer makes one filter of again, where a
        // column is taken for equal to what it is made of.
        let texts = "select nullif(body, service_name) as a, service_name as b from logs";
        let given = rows(&never, &format!("select count(*) as n from ({texts}) where a = (select min(body) from logs)")).await;
        assert!(!given.contains("\"n\":0"), "{given}");
        for step in ["coalesce(a, b)", "case when a = '' then null when a = b then a else trim(a) end"] {
            for last in ["select count(*) as n from LAST where a = (select min(body) from logs)", "select count(*) as n from LAST x join (select min(body) as a from logs) y on x.a = y.a"] {
                assert_eq!(rows(&first, &chain(texts, 40, step, last)).await, given, "{step}: {last}");
            }
            let least = rows(&first, &chain(texts, 40, step, "select a, b from LAST order by a, b limit 1")).await;
            assert_eq!(least, rows(&never, &format!("select a, b from ({texts}) order by a, b limit 1")).await, "{step}");
        }
        for last in lasts {
            rows(&first, &chain(from, 60, TWICE, last)).await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// How long it takes to plan what files are asked goes by how much of it
    /// there is: each rule that meets a scan goes through all of it, a few times
    /// over. So what is counted here is that, for steps that each say the one
    /// before three times: three to the power of them, or no more than there may
    /// be however many they are.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_more_is_asked_of_a_scan_however_many_steps_there_are() {
        use crate::short::tests::{made, put_as, records};
        use siglake::{batch::Shape, parquet_out::ParquetOptions};
        let dir = std::env::temp_dir().join(format!("siglake-no-more-is-asked-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, 100, "prompt"), Shape::Otel, true, &ParquetOptions::default()).await;
        let engine = |parts: usize| crate::Engine::with_catalog(&[("logs".to_string(), location.clone())], &crate::Options { max_filter_parts: parts, ..crate::Options::default() }, None).unwrap();
        let (never, first) = (engine(0), engine(PARTS));
        fn parts(of: &Arc<dyn PhysicalExpr>) -> usize {
            1 + of.children().into_iter().map(parts).sum::<usize>()
        }
        let asked = async |engine: &crate::Engine, step: &str, of: &str, steps: usize| {
            engine.load_named("select * from logs").await.unwrap();
            let sql = chain(&format!("select {of} as a, timestamp_ns as b from logs"), steps, step, "select a from LAST order by a limit 1");
            let plan = crate::plan_of(engine.asked(&sql, None).await.unwrap_or_else(|err| panic!("{sql}: {err}")), true).await.unwrap();
            let mut most = None;
            plan.apply(|step| {
                let filter = step.downcast_ref::<DataSourceExec>().and_then(|scan| scan.downcast_to_file_source::<ParquetSource>()).map(|(_, source)| source.filter().map_or(0, |filter| parts(&filter)));
                most = most.max(filter);
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            most.expect("a scan")
        };
        for (step, of) in [(TWICE, "severity_number"), ("nvl2([length(a)], length(a), a)", "body")] {
            let (four, six) = (asked(&never, step, of, 4).await, asked(&never, step, of, 6).await);
            assert!(four > 100 && six > 6 * four, "{step}: {four} and {six}");
            assert_eq!(asked(&first, step, of, 4).await, four, "{step}");
            for steps in [6, 7, 8, 12, 40] {
                let parts = asked(&first, step, of, steps).await;
                assert!(parts <= 2 * PARTS, "{steps} of {step}: {parts}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    async fn engine_plan(engine: &crate::Engine, sql: &str) -> String {
        String::from_utf8(engine.run(&format!("explain {sql}")).await.unwrap_or_else(|err| panic!("{sql}: {err}")).written.concat()).unwrap()
    }
}
