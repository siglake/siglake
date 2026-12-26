//! How large the expressions of a plan come to be.
//!
//! `with b as (select a + a as a from t)` says `a` twice. Asked for by a
//! filter it is written out: the optimizer takes `where a = 1` down through
//! the `with`, as `t.a + t.a = 1`. With forty such `with`s, one over the
//! other, that is two to the fortieth `a`s. A question of a few hundred bytes
//! took the memory of the machine, and one of fewer took minutes. So a plan
//! is measured before it is optimized ([`held`]), in one pass over it that
//! writes nothing out: each step says of its columns how large what they
//! stand for would be, from what the step under it said of its own.
//!
//! What a step only selects is not written out where it is used more than
//! once: the optimizer leaves it to the step that made it. Forty such `with`s
//! that are selected, summed or made distinct are answered.

use crate::chains::{past, told, too_large, Room, ASKS, JOIN, RECALLED, SIZE, STEP};
use crate::made_first::Columns;
use datafusion::arrow::array::{BooleanArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::common::cse::HashNode;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::source_as_provider;
use datafusion::functions_table::generate_series::GenerateSeriesTable;
use datafusion::common::{Column, DFSchema, DFSchemaRef, DataFusionError, JoinType, Result, ScalarValue, TableReference};
use datafusion::logical_expr::utils::grouping_set_to_exprlist;
use datafusion::logical_expr::{ColumnarValue, Distinct, Expr, LogicalPlan, Operator, SortExpr, Subquery};
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, DynamicFilterPhysicalExpr, InListExpr, LikeExpr, Literal};
use datafusion::physical_expr::{split_conjunction, PhysicalExpr};
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use std::cell::OnceCell;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::rc::Rc;
use std::sync::Arc;

/// The most levels an expression may have once its columns are written out:
/// as many as it may have as it is written.
pub const LEVELS: usize = crate::chains::OPERATORS;

/// What it takes to go through one part of an expression to say whether it may
/// be null, a part as long as in [`crate::chains::SIZE`], where a filter has it. One in a `select` is asked twice as often.
const ASKED: f64 = 0.9;

/// The most often that one text or list may hold what its columns do.
/// `a || a` is twice as long as `a`, and so is each such upon another: twenty
/// of them made of one letter a text of a megabyte, in each of the 8,192 rows
/// that are worked out at once by each of the reader's threads. One chain of
/// [`LEVELS`] holds as many once.
const HOLDS: f64 = 4_000.0;

/// What a value that is written counts for among them. It is as long as it is
/// written, and the text of a question is bounded.
const WRITTEN: (f64, f64) = (0.05, 1.0);

/// The most aggregates and windows over all rows that may stand over one
/// another. Each asks the one under it for its next row and counts that as work
/// of the task they are all in, which may do 128 such before it lets another
/// have its thread, and then begins again from the top: with more of them the
/// last is never asked, and the question runs until its time is over. 126 are
/// answered in no time. Those of groups and partitions are tasks of their own
/// where there are rows enough to be dealt out, and are not counted.
const WAITS: f64 = 120.0;

/// The most fields within the structs, lists and maps that a plan makes, once
/// nothing is left in it that is not asked for. Each expression is looked for
/// among the others by all there is of it, its type as well, and that is some
/// 25 microseconds for each field at the most: eight seconds for as many.
pub const FIELDS: f64 = 300e3;

/// What a part counts for of a condition on one column that is said in full
/// ([`Size::told`]). Each thread does so for the file it opens, and all of them
/// at once where the table has more files than there are threads: of 16, the
/// 400,000 parts there may be hold about a GiB, and nine steps that each clean
/// the column of the one before with a `case` ended a reader of 8 GiB in 2 s.
const SAID: f64 = 37.5;

/// And beside the others of its question, which are said one after another: each
/// value of a list is one, each `select` of a union has its own, and each group
/// of rows of a file is asked by all.
const SAID_AFTER: f64 = SAID / 3.0;

/// What a select of one value counts for each time the optimizer goes over it,
/// beside the parts in it. It does so once by itself and once with the plan it
/// stands in, and so twice as often for each that stands in another: 22 of them
/// took 8 s.
const ASKED_AGAIN: f64 = 2.6;
const PART_ASKED_AGAIN: f64 = 0.045;

/// What each select counts for that a comparison with `any` or `all` of one is
/// written as: two, each with all that is compared in it, and so twice as many
/// for each comparison that stands in another. 8,190 of them, of twelve, took 8 s
/// to plan and as long again to begin.
const SET: f64 = 4_000.0;

/// The most values of a list that are each asked of what is known of a file.
const ASKED_OF_FILES: usize = 20;

/// The columns that an expression names.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Named {
    None,
    /// One of a step, which goes by the name it is called there.
    Column,
    /// The same one wherever it names one, by the hash of its name.
    One(u64),
    /// More than one, or one that no more is known of in a file than its rows
    /// say: a list, a map, a struct.
    More,
}

impl Named {
    fn and(self, other: Named) -> Named {
        match (self, other) {
            (Named::None, one) | (one, Named::None) => one,
            (one, other) if one == other => one,
            _ => Named::More,
        }
    }
}

/// An expression, with what its columns stand for in it.
#[derive(Clone, Copy, Debug)]
struct Size {
    /// Its parts, and how many stand over one another at the most.
    parts: f64,
    levels: f64,
    /// Its parts, each counted once for every level it stands under: what
    /// one look at each of its parts and all in it comes to.
    stood: f64,
    /// How tall it is, the names it is given left out, and the squares of
    /// that of all its parts: what it takes to find each among the others,
    /// two that begin alike being told apart as far down as they are.
    tall: f64,
    alike: f64,
    /// The values of its longest list (`a in (1, 2, 3)`).
    listed: f64,
    /// Whether it does no more than reckon and compare numbers, which makes
    /// the statistics of a filter weigh every two parts of it.
    numbers: bool,
    /// Whether there is a `case` in it, and whether a `coalesce`, which is
    /// made one.
    cases: bool,
    defaults: bool,
    /// The functions it calls, and how many of them take a field; the parts of
    /// each with all in its brackets; and those counted once for every
    /// function it stands in, which is how often it is told by name what it
    /// gives.
    calls: f64,
    /// Its `case`s.
    arms: f64,
    fetched: f64,
    called: f64,
    recalled: f64,
    /// How often one value of it holds one of a column: of `a || a` twice, and
    /// of `a + a` once. And how often one in it does, where it is a list, a map
    /// or a struct.
    holds: (f64, f64),
    null: Null,
    /// What it takes to tell whether it may be null, and its type, once it is
    /// made to be run ([`may_be_null`]).
    asked: (f64, f64),
    /// The same with each `coalesce` in it as the `case` it is made
    /// ([`typed_of`]).
    typed: (f64, f64),
    named: Named,
    /// The selects of its comparisons with one ([`SET`]).
    sets: f64,
    /// Its parts as they are said in words, where a `case` says all that is in
    /// it twice: once as it was given and once with its columns numbered anew.
    /// A condition that compares what is made of one column with a value is said
    /// so, whole, for each file that is opened, to say that nothing known of the
    /// file answers it. Nobody reads that, and twelve `case`s in one another
    /// that each name the one before twice came to more than 8 GiB of it.
    told: f64,
}

impl Size {
    /// How much there is of it for each file that is asked by it: its parts,
    /// and as often as is asked of it whether it may be null.
    fn long(&self) -> f64 {
        self.parts.max(self.typed.0)
    }
}

/// How many parts of an expression are gone through to say whether it may be
/// null. A function is asked for its type as well, by all it is given; and a
/// `case` for each of its arms whether what it gives may be null, and then
/// whether what it asks may be true, which is asked of all in that again. So
/// each `coalesce(nullif(a, ''), b)` upon another is five times as long to be
/// answered for as the one in it.
#[derive(Clone, Copy, Debug)]
struct Null {
    /// Whether it may be null, and what type it has.
    may_be: f64,
    of_type: f64,
    /// Both at once, as a function asks of what it is given.
    both: f64,
    /// Whether it is null for certain; and whether it may be true.
    is: f64,
    is_true: f64,
    /// The answer: of what is never null no more is asked.
    can: bool,
    /// The most of these of all that stands in it: each is asked by itself.
    most: f64,
}

const A_NULL: Null = Null { may_be: 0.1, of_type: 0.1, both: 0.1, is: 0.1, is_true: 0.1, can: true, most: 0.1 };

impl Null {
    /// Of `expr`, where `within` are those of what stands in it.
    fn of(expr: &Expr, within: &[Null]) -> Null {
        let all = |of: fn(&Null) -> f64| 0.1 + within.iter().map(of).sum::<f64>();
        let (mut may_be, mut of_type) = (all(|null| null.may_be), 0.1);
        let mut both = None;
        let mut is = None;
        let mut is_true = None;
        let mut can = within.iter().any(|null| null.can);
        match expr {
            // No name is left of a column where it is written out.
            Expr::Alias(_) => return within.first().copied().unwrap_or(A_NULL),
            Expr::Negative(_) => (of_type, both) = (all(|null| null.of_type), Some(all(|null| null.both))),
            Expr::Cast(_) => both = Some(all(|null| null.both)),
            Expr::BinaryExpr(binary) => {
                (of_type, both) = (all(|null| null.of_type), Some(all(|null| null.both)));
                if matches!(binary.op, Operator::And | Operator::Or) {
                    is_true = Some(all(|null| null.is_true));
                }
            }
            Expr::Not(_) => is_true = Some(all(|null| null.is_true)),
            Expr::IsNull(_) | Expr::IsNotNull(_) => {
                is_true = Some(all(|null| null.may_be + if null.can { null.of_type + null.is } else { 0.0 }));
                (may_be, is, can) = (0.1, Some(0.1), false);
            }
            Expr::IsTrue(_) | Expr::IsNotTrue(_) | Expr::IsFalse(_) | Expr::IsNotFalse(_) | Expr::IsUnknown(_) | Expr::IsNotUnknown(_) => {
                is_true = Some(all(|null| null.is_true));
                (may_be, is, can) = (0.1, Some(0.1), false);
            }
            // It is made a `case when a is not null then a else b end`, and
            // what is given there is known to be what is asked.
            Expr::ScalarFunction(call) if defaults(call.name()) => {
                let last = within.len().saturating_sub(1);
                may_be = 0.1 + within.iter().enumerate().map(|(at, null)| if at < last && null.can { 3.0 * null.may_be + null.of_type } else { null.may_be }).sum::<f64>();
                (of_type, is, can) = (all(|null| null.of_type), Some(may_be), within.iter().all(|null| null.can));
            }
            Expr::ScalarFunction(_) | Expr::HigherOrderFunction(_) | Expr::AggregateFunction(_) | Expr::WindowFunction(_) => {
                may_be = 1.0 + all(|null| null.both);
                (of_type, both, can) = (may_be, Some(may_be), true);
                if !matches!(expr, Expr::ScalarFunction(call) if call.func.is_strict()) {
                    is = Some(may_be);
                }
            }
            Expr::Case(case) => {
                let from = usize::from(case.expr.is_some());
                let arms = 2 * case.when_then_expr.len();
                let (mut asked, mut given) = (0.1, false);
                (of_type, can) = (0.1, case.else_expr.is_none());
                for (at, null) in within.iter().enumerate().skip(from) {
                    let arm = at - from;
                    if arm < arms && arm % 2 == 0 {
                        continue;
                    }
                    of_type += null.of_type;
                    // One that gives a null is all that is asked of them.
                    if given {
                        continue;
                    }
                    asked += null.may_be + if arm < arms && null.can && from == 0 { within[at - 1].is_true } else { 0.0 };
                    can |= null.can;
                    given = arm < arms && matches!(&*case.when_then_expr[arm / 2].1, Expr::Literal(value, _) if value.is_null());
                }
                (may_be, is) = (asked, Some(asked));
            }
            Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_) | Expr::TryCast(_) => (may_be, can) = (0.1, true),
            _ => {}
        }
        let is = is.filter(|_| can).unwrap_or_else(|| may_be + if can { all(|null| null.is) } else { 0.0 });
        let both = both.unwrap_or(0.3 + of_type + may_be);
        Null { may_be, of_type, both, is, is_true: is_true.unwrap_or(is), can, most: within.iter().fold(both, |most, null| most.max(null.most)) }
    }
}

const COLUMN: Size = Size { parts: 1.0, levels: 1.0, stood: 1.0, tall: 1.0, alike: 1.0, listed: 0.0, numbers: true, cases: false, defaults: false, calls: 0.0, arms: 0.0, fetched: 0.0, called: 0.0, recalled: 0.0, holds: (1.0, 1.0), null: A_NULL, asked: ONCE, typed: ONCE, named: Named::Column, sets: 0.0, told: 1.0 };

/// What a column of a step stands for.
#[derive(Clone, Copy)]
struct Stands {
    /// With everything under it written out, as a filter takes it down.
    out: Size,
    /// As far as the steps that select are made one.
    selected: Size,
    /// The parts of the one expression that the steps under it may be made, each
    /// of which names it once as it is typed: of `coalesce(a, b)` no more than
    /// `a` is left where `a` is never null.
    one: f64,
    /// Whether it is selected again however often it is named: a field of a
    /// column is.
    freely: bool,
}

const PLAIN: Stands = Stands { out: COLUMN, selected: COLUMN, one: 1.0, freely: true };

impl Stands {
    /// Put into the function that no filter is taken below
    /// ([`crate::made_first`]): written out it is a column, which holds what it
    /// did. Two selects may still be made one with it between them, and what the
    /// function gives is known without a look at what it is given.
    fn made_first(self) -> Stands {
        let selected = Size { parts: self.selected.parts + 1.0, levels: self.selected.levels + 1.0, null: A_NULL, asked: ONCE, typed: ONCE, ..self.selected };
        Stands { out: Size { holds: self.out.holds, ..COLUMN }, selected, one: self.one + 1.0, freely: false }
    }
}

/// A step, as the one over it meets it. `None`: every column is plain.
struct Below {
    columns: Option<Rc<Vec<Stands>>>,
    /// The unions' branches under it: a filter is written into each.
    branches: f64,
    /// The parts of the expressions under it, as they are written: no more
    /// than these are different, however often they are repeated.
    written: f64,
    steps: f64,
    /// Its aggregates and windows over all rows ([`WAITS`]).
    waits: f64,
    /// The selects that stand in its expressions, each as often as it is gone
    /// over ([`ASKED_AGAIN`]).
    again: f64,
}

/// What a plan comes to.
#[derive(Debug, Default)]
pub struct Held {
    /// What is gone through anew for each file that is opened: the parts of all
    /// that the files are asked for their rows by, with the columns in it written
    /// out, for each branch of a `union` anew; and what is asked of their columns
    /// for its type, beyond the parts there are.
    pub asks: f64,
    /// All that there is to plan, as [`crate::chains::SIZE`] counts it.
    pub size: f64,
    /// The columns that are to be made before they are asked: with those made
    /// so it comes to that.
    pub first: Columns,
}

/// Refuse `plan` where optimizing it would take an expression of more than
/// [`LEVELS`], or more than `room` has for it. A column that comes to more than
/// `parts`, made of others, counts as made before it is asked.
pub fn held(plan: &LogicalPlan, room: Room, parts: f64) -> Result<Held> {
    let mut written = Written { most: parts, ..Written::default() };
    let given = written.step(plan, f64::INFINITY, false)?;
    written.given(&given.columns);
    if written.levels > LEVELS as f64 {
        return Err(DataFusionError::Plan(format!(
            "the question is too long a chain: once its columns are written out as what they stand for, {} operators stand over one another in one expression, and {LEVELS} may at the most",
            told(written.levels)
        )));
    }
    if !room.has(written.holds, HOLDS) {
        return Err(past(format!(
            "the question makes texts or lists that each hold what a column has {} times, and {} is the most: `a || a` is twice as long as `a`, and one of two of those four times. Put each into another once",
            told(written.holds),
            room.most(HOLDS)
        )));
    }
    if written.waits > WAITS {
        return Err(DataFusionError::Plan(format!(
            "the question has {} aggregates or windows over all rows that stand over one another, and {WAITS} may at the most: with more it would come to no end. Ask it in parts, or give the windows one order",
            told(written.waits)
        )));
    }
    let (again, size) = (given.again, given.again + written.size.max(written.held));
    if !room.has(size, SIZE) && again > size / 2.0 {
        return Err(too_large(
            size,
            room,
            "with a select that gives one value gone over twice as often for each that it stands in",
            "Join the rows it is asked of (`cross join w`) instead of asking for the value in a select of its own, or have the steps under one another (`union all`) and take the one before with `lag(a) over (order by step)`",
        ));
    }
    let said = (written.longest * SAID).max(written.said * SAID_AFTER);
    if !room.has(said, SIZE) && said > size && written.by_case {
        return Err(too_large(
            said,
            room,
            "with a condition on a column that is made by one `case` upon another, which is written out in full for each file (`coalesce` is made a `case`)",
            "Write the rules as one `case` of more `when`s, or keep the rows by the column as the table has it",
        ));
    }
    // Where columns are made first. Written out, all in them is bounded above.
    let anew = if parts.is_finite() { written.anew * AGAIN } else { 0.0 };
    if !room.has(anew, SIZE) && anew > size {
        return Err(too_large(
            anew,
            room,
            "with a `cast` of what is compared, upon another, asked for its type three times as often as the one in it, for each file",
            "Make a number of a comparison by `case when a in ('1', '2') then 1 else 0 end` instead of `cast(a in ('1', '2') as int)`",
        ));
    }
    let size = size.max(said).max(anew);
    if !room.has(size, SIZE) {
        return Err(too_large(
            size,
            room,
            "with the columns that are filtered, joined or ordered by written out as what they stand for in the selects under them",
            "Filter, join and order by a column before others are made of it, and put no `between`, `in` or `coalesce` in the first argument of another",
        ));
    }
    Ok(Held { asks: written.asks + written.anew, size, first: written.first })
}

#[derive(Default)]
struct Written {
    /// From how many parts on a column is made first, and those that are.
    most: f64,
    first: Columns,
    /// The parts of what files are asked for their rows by, and what else is
    /// gone through anew for each ([`Held::asks`]).
    asks: f64,
    anew: f64,
    size: f64,
    /// What its parts hold where they are written out, a part as large as in
    /// [`crate::chains::SIZE`] it is long.
    held: f64,
    levels: f64,
    /// The most often that a value holds one of a column.
    holds: f64,
    waits: f64,
    /// The parts of its conditions on one column as they are said in words,
    /// each as often as it is ([`SAID_AFTER`]); those of the longest ([`SAID`]);
    /// and whether there is a `case` in that.
    said: f64,
    longest: f64,
    by_case: bool,
}

/// The columns of `schema`, by the names an expression calls them.
struct Names<'a> {
    of: HashMap<(Option<&'a TableReference>, &'a str), usize>,
    columns: &'a [Stands],
}

impl<'a> Names<'a> {
    fn of(schemas: &[&'a DFSchema], columns: &'a Option<Rc<Vec<Stands>>>) -> Option<Names<'a>> {
        let columns = columns.as_ref()?;
        let names = schemas.iter().flat_map(|schema| schema.iter()).enumerate();
        Some(Names { of: names.map(|(at, (table, field))| ((table, field.name().as_str()), at)).collect(), columns })
    }

    fn stands(&self, column: &Column) -> Stands {
        let at = self.of.get(&(column.relation.as_ref(), column.name.as_str())).copied();
        // A name without its table is of the one table that has it.
        let at = at.or_else(|| self.of.iter().find(|((_, name), _)| *name == column.name).map(|(_, at)| *at));
        at.and_then(|at| self.columns.get(at)).copied().unwrap_or(PLAIN)
    }
}

/// How often the optimizer writes `child`, the argument at `at` of `expr`.
fn times(expr: &Expr, at: usize) -> f64 {
    match expr {
        // a between b and c: a >= b and a <= c.
        Expr::Between(_) if at == 0 => 2.0,
        // a in (b, c), of a column: a = b or a = c.
        Expr::InList(list) if at == 0 && list.list.len() <= 3 && matches!(*list.expr, Expr::Column(_)) => list.list.len().max(1) as f64,
        // coalesce(a, b): case when a is not null then a else b end. And
        // date_part('year', a) = 2026: a >= '2026-01-01' and a < '2027-01-01'.
        Expr::ScalarFunction(call) => match call.name() {
            name if defaults(name) && at + 1 < call.args.len() => 2.0,
            "date_part" | "date_trunc" | "floor" => 2.0,
            _ => 1.0,
        },
        _ => 1.0,
    }
}

/// What is met in expressions as they are written: their parts, counted, and
/// the subqueries among them.
#[derive(Default)]
struct Met<'a> {
    parts: f64,
    asked: Vec<&'a Expr>,
    /// Those of the step that are worked out for every row ([`shared`]).
    shared: Rc<HashSet<u64>>,
    /// The most often that a value of one holds one of a column.
    holds: f64,
    /// The selects that their comparisons with one are written as ([`SET`]).
    sets: f64,
    /// The optimizer is done with them: a `case` is made nothing else.
    optimized: bool,
    /// What they name is of these.
    fields: Rc<Fields>,
}

impl Met<'_> {
    /// For one more look at the same step, of which nothing else is kept.
    fn again<'a>(&self) -> Met<'a> {
        Met { shared: self.shared.clone(), fields: self.fields.clone(), ..Met::default() }
    }
}

/// The columns of the steps under another, and what is known of them without
/// a look at how they are made.
#[derive(Default)]
struct Fields {
    of: Vec<DFSchemaRef>,
    /// By name, whether one may be null, whether one is true or false, and
    /// whether one has others in it.
    known: OnceCell<HashMap<String, (bool, bool, bool)>>,
}

impl Fields {
    fn under(plan: &LogicalPlan) -> Rc<Fields> {
        Rc::new(Fields { of: plan.inputs().iter().map(|input| input.schema().clone()).collect(), known: OnceCell::new() })
    }

    /// Of a column that is not known, both may be.
    fn of(&self, column: &Column) -> (bool, bool, bool) {
        let known = self.known.get_or_init(|| {
            let mut known: HashMap<String, (bool, bool, bool)> = HashMap::new();
            for field in self.of.iter().flat_map(|schema| schema.fields().iter()) {
                let (null, boolean, nested) = known.entry(field.name().clone()).or_default();
                (*null, *boolean, *nested) = (*null || field.is_nullable(), *boolean || matches!(field.data_type(), DataType::Boolean | DataType::Null), *nested || field.data_type().is_nested());
            }
            known
        });
        known.get(&column.name).copied().unwrap_or((true, true, false))
    }
}

/// The `coalesce`s by their names: the first of them that is no null.
fn defaults(name: &str) -> bool {
    matches!(name, "coalesce" | "nvl" | "ifnull")
}

/// What `plan` works out for every row, where it has a long `case`. The
/// optimizer makes a column of what is said twice and is one of these, and
/// then it is a column that a `case` asks: `when a = 1 then true` a thousand
/// times over is one of `when b then true`. By their hashes.
fn shared(plan: &LogicalPlan) -> HashSet<u64> {
    fn within(expr: &Expr, shared: &mut HashSet<u64>) {
        match expr {
            // The arms after its first are asked of some rows.
            Expr::Case(case) => case.expr.iter().chain(case.when_then_expr.first().map(|(when, _)| when)).for_each(|expr| within(expr, shared)),
            _ => {
                let mut leaf = true;
                let _ = expr.apply_children(|child| {
                    leaf = false;
                    within(child, shared);
                    Ok(TreeNodeRecursion::Continue)
                });
                if !leaf {
                    shared.insert(hash(expr));
                }
            }
        }
    }
    let mut long = false;
    let mut shared = HashSet::new();
    let _ = plan.apply_expressions(|expr| {
        long |= expr.exists(|expr| Ok(matches!(expr, Expr::Case(case) if case.when_then_expr.len() > 100)))?;
        Ok(TreeNodeRecursion::Continue)
    });
    if long {
        let _ = plan.apply_expressions(|expr| {
            within(unaliased(expr), &mut shared);
            Ok(TreeNodeRecursion::Continue)
        });
    }
    shared
}

fn hash(expr: &Expr) -> u64 {
    hash_of(expr)
}

/// What tells each part of `expr` from others: those of a part before it, and so
/// `expr` itself last. Each is gone through once.
fn told_apart(expr: &Expr) -> Vec<u64> {
    #[derive(Default)]
    struct Told {
        /// Of the parts that are being gone through, what is under each so far.
        under: Vec<u64>,
        told: Vec<u64>,
    }
    impl<'a> TreeNodeVisitor<'a> for Told {
        type Node = Expr;
        fn f_down(&mut self, _: &'a Expr) -> Result<TreeNodeRecursion> {
            self.under.push(0);
            Ok(TreeNodeRecursion::Continue)
        }
        fn f_up(&mut self, part: &'a Expr) -> Result<TreeNodeRecursion> {
            let mut by = std::hash::DefaultHasher::new();
            part.hash_node(&mut by);
            self.under.pop().hash(&mut by);
            let told = by.finish();
            if let Some(over) = self.under.last_mut() {
                *over = hash_of((*over, told));
            }
            self.told.push(told);
            Ok(TreeNodeRecursion::Continue)
        }
    }
    let mut told = Told::default();
    let _ = expr.visit(&mut told);
    told.told
}

fn hash_of(it: impl std::hash::Hash) -> u64 {
    use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
    BuildHasherDefault::<DefaultHasher>::default().hash_one(it)
}

/// What each part under a column that is made first counts for beside one that is
/// asked for its type. Selects that name a column once are made one, with all such
/// columns in it, and what is given to the function that each stands in is put
/// into words for its name whenever rows are worked out. 240 steps of
/// `cast(cast(a as varchar) in ('1', '2') as int)`, every second made first, took 28
/// ms for each group of rows. With fewer of them made first the types take longer.
const SAID_AGAIN: f64 = 0.4;

/// What each part counts for that is gone through anew for each file, to tell a
/// type or to say a name: so that no more than some 12 ms of a processor goes to
/// it for each at `--max-planning-seconds 3`, and with thousands of groups of rows
/// no more than those seconds to each thread of a reader.
const AGAIN: f64 = SIZE / 40_000.0;

/// The size of `expr` where a column is as large as `of` says.
fn size<'a>(expr: &'a Expr, of: &dyn Fn(&Column) -> Size, met: &mut Met<'a>) -> Size {
    met.parts += 1.0;
    let (mut parts, mut levels, mut stood, mut listed, mut numbers) = (1.0, 0f64, 1.0, 0f64, true);
    let (mut tall, mut alike) = (0f64, 0.0);
    let (mut calls, mut fetched, mut called, mut recalled) = (0.0, 0.0, 0.0, 0.0);
    let mut cases = matches!(expr, Expr::Case(_));
    let mut arms = if cases { cased(expr) } else { 0.0 };
    let (mut named, mut told) = (if subquery(expr).is_some() { Named::More } else { Named::None }, 1.0);
    let mut defaults = matches!(expr, Expr::ScalarFunction(call) if defaults(call.name()));
    match expr {
        // The first that may be no null is all there is of it.
        Expr::ScalarFunction(call) if defaults && matches!(call.args.first(), Some(Expr::Column(column)) if !met.fields.of(column).0) => return size(&call.args[0], of, met),
        Expr::Column(column) => {
            let mut size = of(column);
            let (null, _, nested) = met.fields.of(column);
            size.null.can &= null;
            size.named = match size.named {
                _ if nested => Named::More,
                Named::Column => Named::One(hash_of(&column.name)),
                named => named,
            };
            met.holds = met.holds.max(size.holds.0);
            return size;
        }
        Expr::Literal(value, _) => return Size { numbers: !matches!(value.data_type(), DataType::Utf8 | DataType::Boolean), holds: WRITTEN, null: Null { can: value.is_null(), ..A_NULL }, named: Named::None, told: 1.0 + value.try_as_str().flatten().map_or(0.0, |text| text.len() as f64 / 200.0), ..COLUMN },
        Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_) => {
            met.asked.push(expr);
            numbers = false;
            // What it names of the step it stands in.
            for outer in subquery(expr).iter().flat_map(|subquery| &subquery.outer_ref_columns) {
                if let Expr::OuterReferenceColumn(_, column) = outer {
                    let outer = of(column);
                    (parts, stood, levels) = (parts + outer.parts, stood + outer.stood + outer.parts, levels.max(outer.levels));
                }
            }
        }
        Expr::BinaryExpr(binary) => {
            numbers = matches!(
                binary.op,
                Operator::Plus | Operator::Minus | Operator::Multiply | Operator::Divide | Operator::And | Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
            );
        }
        // Whatever they do, they may be simplified to what they are made of.
        Expr::Alias(_) | Expr::Cast(_) | Expr::Negative(_) | Expr::Not(_) | Expr::Between(_) => {}
        Expr::InList(list) => {
            listed = list.list.len() as f64;
            numbers = listed <= 3.0;
        }
        _ => numbers = false,
    }
    let mut at = 0;
    let mut sets = 0.0;
    let mut nulls: Vec<Null> = Vec::new();
    let mut holds: Vec<(f64, f64)> = Vec::new();
    let mut asked: Vec<(f64, f64)> = Vec::new();
    let mut typed: Vec<(f64, f64)> = Vec::new();
    let _ = expr.apply_children(|child| {
        // The values of a list are looked at one by one.
        if at > 0 && matches!((expr, child), (Expr::InList(_), Expr::Literal(..))) {
            (stood, told) = (stood + 1.0, told + 1.0);
            return Ok(TreeNodeRecursion::Continue);
        }
        let child = size(child, of, met);
        let times = times(expr, at);
        at += 1;
        parts += times * child.parts;
        stood += times * (child.stood + child.parts);
        levels = levels.max(child.levels);
        tall = tall.max(child.tall);
        alike += times * child.alike;
        listed = listed.max(child.listed);
        numbers &= child.numbers;
        cases |= child.cases;
        defaults |= child.defaults;
        calls += times * child.calls;
        arms += times * child.arms;
        fetched += times * child.fetched;
        called += times * child.called;
        recalled += times * child.recalled;
        (named, told) = (named.and(child.named), told + times * child.told);
        sets += times * child.sets;
        nulls.push(child.null);
        asked.push(child.asked);
        typed.push(child.typed);
        holds.push(child.holds);
        Ok(TreeNodeRecursion::Continue)
    });
    if let Expr::Between(_) = expr {
        (levels, tall) = (levels + 1.0, tall + 1.0);
    }
    // `case when a then true when b then true end` is simplified to
    // `a or b and not a ...`, which says each of its arms again in every arm
    // after it, once no other arm is left. One that is no bare column may
    // come to be no arm: `when 4 = 5`.
    if let (Expr::Case(case), false) = (expr, met.optimized) {
        let boolean = |value: &ScalarValue| value.is_null() || value.data_type() == DataType::Boolean;
        let bare: Vec<&Expr> = match case.expr.is_some() || case.when_then_expr.iter().any(|(_, then)| matches!(&**then, Expr::Literal(value, _) if !boolean(value))) {
            true => Vec::new(),
            false => case.when_then_expr.iter().filter(|(when, then)| matches!(**then, Expr::Literal(..) | Expr::Column(_)) && stays(when, met) != Some(true)).map(|(when, _)| &**when).collect(),
        };
        if bare.len() > 2 {
            let (arms, different) = (bare.len() as f64, bare.iter().collect::<HashSet<_>>().len() as f64);
            levels = levels.max(arms);
            stood += arms * arms * (different + 30.0) / 110.0;
        }
    }
    if !matches!(expr, Expr::Alias(_)) {
        tall += 1.0;
        alike += tall * tall;
    }
    if matches!(expr, Expr::ScalarFunction(_) | Expr::HigherOrderFunction(_)) {
        calls += 1.0;
        fetched += f64::from(matches!(expr, Expr::ScalarFunction(call) if call.name() == "get_field"));
        (called, recalled) = (called + parts, recalled + called);
    }
    if let Expr::SetComparison(_) = expr {
        met.sets += sets + 2.0;
        sets = 2.0 * sets + 2.0;
    }
    // By what was held and how long it took to say each.
    told = match expr {
        Expr::Alias(_) => told - 1.0,
        Expr::Case(case) => 2.0 * (told + if case.else_expr.is_some() { 3.0 } else { 0.0 } + if case.expr.is_some() { 12.0 } else { 0.0 }),
        Expr::ScalarFunction(call) if self::defaults(call.name()) => 2.0 * (told + 3.0),
        Expr::ScalarFunction(_) | Expr::Cast(_) | Expr::TryCast(_) => told + 8.0,
        Expr::BinaryExpr(_) => told + 2.0,
        Expr::Between(_) => told + 16.0,
        _ => told,
    };
    let holds = held_in(expr, &holds);
    met.holds = met.holds.max(holds.0);
    Size { parts, levels: levels + 1.0, stood, tall, alike, listed, numbers, cases, defaults, calls, arms, fetched, called, recalled, holds, null: Null::of(expr, &nulls), asked: asked_of(expr, &asked), typed: typed_of(expr, &typed), named, sets, told }
}

/// How often a value of `expr` holds one of a column, and one in it, where
/// `within` are those of what stands in it.
fn held_in(expr: &Expr, within: &[(f64, f64)]) -> (f64, f64) {
    let all = || within.iter().map(|(whole, _)| whole).sum::<f64>().max(1.0);
    let most = || within.iter().fold((1f64, 1f64), |most, holds| (most.0.max(holds.0), most.1.max(holds.1)));
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::StringConcat => (all(), most().1),
        Expr::ScalarFunction(call) => match call.name() {
            "concat" | "concat_ws" | "array_concat" | "replace" | "||" => (all(), most().1),
            // A struct is made of the columns it is given as they are, and copies none.
            "make_array" | "array_append" | "array_prepend" => (all(), most().0),
            "array_element" | "get_field" | "map_extract" => (most().1, most().1),
            // A number, or a few letters.
            "character_length" | "octet_length" | "bit_length" | "strpos" | "ascii" | "levenshtein" | "cardinality" | "array_length" | "array_position" | "md5" | "digest" | "sha224" | "sha256" | "sha384" | "sha512" => (1.0, 1.0),
            // Two digits for each byte.
            "encode" => (2.0 * most().0, 1.0),
            _ => most(),
        },
        Expr::Alias(_) | Expr::Cast(_) | Expr::TryCast(_) | Expr::Case(_) => most(),
        _ => (1.0, 1.0),
    }
}

/// What a `case` counts for among others: one that names more than one column
/// by itself takes longer than one that gives what it tests.
fn cased(case: &Expr) -> f64 {
    let mut named: Option<&Column> = None;
    let mut more = false;
    let _ = case.apply_children(|part| {
        part.apply(|part| {
            match part {
                Expr::Case(_) => return Ok(TreeNodeRecursion::Jump),
                Expr::Column(column) => more |= *named.get_or_insert(column) != column,
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })
    });
    if more { 1.6 } else { 1.0 }
}

/// The subquery that `expr` asks, where it asks one.
fn subquery(expr: &Expr) -> Option<&Subquery> {
    match expr {
        Expr::ScalarSubquery(subquery) => Some(subquery),
        Expr::Exists(exists) => Some(&exists.subquery),
        Expr::InSubquery(within) => Some(&within.subquery),
        Expr::SetComparison(compared) => Some(&compared.subquery),
        _ => None,
    }
}

/// Whether `when` is a comparison or a value however it is simplified, and
/// never a column alone: `b = true` is `b`, and so is `not not b`. `None` of
/// one that may be; and `Some(false)` of one that is made a column, for all
/// that it says is `shared`.
fn stays(when: &Expr, met: &Met) -> Option<bool> {
    let shared = &met.shared;
    let valued = |expr: &Expr| matches!(expr, Expr::Literal(value, _) if !value.is_null() && value.data_type() != DataType::Boolean);
    // Of two columns that are neither true nor false.
    let column = |expr: &Expr| matches!(expr, Expr::Column(column) if !met.fields.of(column).1);
    let compares = match when {
        Expr::IsNull(_) | Expr::IsNotNull(_) | Expr::IsTrue(_) | Expr::IsNotTrue(_) | Expr::IsFalse(_) | Expr::IsNotFalse(_) | Expr::IsUnknown(_) | Expr::IsNotUnknown(_) | Expr::Between(_) => true,
        Expr::Not(not) => return stays(not, met),
        Expr::BinaryExpr(binary) => match binary.op {
            Operator::And | Operator::Or => return Some(stays(&binary.left, met)? | stays(&binary.right, met)?),
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => true,
            _ => valued(&binary.right) && named(&binary.left) || valued(&binary.left) && named(&binary.right) || column(&binary.left) && column(&binary.right),
        },
        Expr::Like(like) => valued(&like.pattern) && named(&like.expr),
        Expr::InList(list) => list.list.iter().all(valued) && named(&list.expr),
        Expr::ScalarFunction(call) => call.args.iter().any(named) && call.args.iter().any(valued),
        _ => false,
    };
    compares.then(|| shared.is_empty() || !shared.contains(&hash(when)))
}

fn unaliased(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => &alias.expr,
        expr => expr,
    }
}

/// Add to `uses` how often `expr` names each column, once a `coalesce` is made
/// the `case` that says each of its arguments but the last twice.
fn named_in<'a>(expr: &'a Expr, uses: &mut datafusion::common::HashMap<&'a Column, usize>) {
    expr.add_column_ref_counts(uses);
    let _ = expr.apply(|expr| {
        if let Expr::ScalarFunction(call) = expr {
            if defaults(call.name()) {
                call.args.iter().rev().skip(1).for_each(|expr| expr.add_column_ref_counts(uses));
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
}

/// Whether a column stands in `expr`.
fn named(expr: &Expr) -> bool {
    expr.exists(|expr| Ok(matches!(expr, Expr::Column(_)))).unwrap_or(true)
}

impl Written {
    /// An expression that stays where it is: each of its parts is looked for
    /// among the others, and a few times compared with all of one as deep.
    fn stays(&mut self, size: Size) {
        self.alone(size);
        self.size += size.alike / 200.0;
    }

    /// One with none beside it that it is told from.
    fn alone(&mut self, size: Size) {
        self.levels = self.levels.max(size.levels);
        self.size += size.stood + size.recalled * RECALLED + 2.0 * size.null.most;
    }

    /// One that is taken down as far as it goes, and into each of `branches`,
    /// with no more parts that differ than are `written`. `kept` is whether
    /// it says which rows are kept, as a `where` does: more is worked out of
    /// that than of what is ordered or joined by. The numbers are what
    /// planning took of questions of each kind, small and large, and tell
    /// it within three or four times.
    fn taken_down(&mut self, size: Size, kept: bool, branches: f64, written: f64) {
        self.levels = self.levels.max(size.levels);
        self.asks += branches * size.long();
        // Each part is looked for among those that differ. What numbers a
        // filter lets through is reckoned from all of it, and there two parts
        // are compared with all that is in them. The values of a list are
        // each looked for among those before it: that is as long as it was,
        // once.
        //
        // A `case` that a table is asked for its rows by is made again for
        // each step it is taken through, with all that stands in it; and
        // what a `coalesce` is made has more levels than it.
        let each = match (kept, size.defaults, size.cases) {
            (true, true, _) => 0.3,
            (true, false, true) => 0.17,
            (true, false, false) => 0.15,
            (false, true, _) => 0.24,
            (false, false, true) => 0.12,
            (false, false, false) => 0.03,
        };
        let reckoned = if kept && size.numbers { size.alike / 27.0 } else { 0.0 };
        self.size += branches * (size.stood * each + reckoned + size.parts * size.parts.min(written) / 1600.0);
        self.size += if kept { branches * size.null.most * ASKED } else { 0.0 } + (branches - 1.0) * size.listed * size.listed / 140.0;
        if kept && size.named == Named::None {
            self.size += ASKED_OF_A_VALUE * size.asked.0;
        }
        // A function is more to make than an operator, of a filter more than
        // of a column, and in a `case` most: whether it may be null is asked
        // of it there for every arm.
        let (each, fetched) = match (kept, size.defaults, size.cases) {
            (_, _, true) => (600.0, 350.0),
            (_, true, _) => (125.0, 125.0),
            (true, ..) => (50.0, 50.0),
            (false, ..) => (30.0, 30.0),
        };
        // A `case` is held twice, and made twice, for the columns it names
        // are numbered anew within it ([`Cases`]).
        let cased = size.arms * if kept { 280.0 } else { 240.0 };
        let planned = branches * (1.75 * size.parts + (each * (size.calls - size.fetched) + fetched * size.fetched).max(cased));
        self.held += planned.max(OPENED_AT_ONCE * size.parts);
    }

    /// One side of a comparison, said so many `times`.
    fn told(&mut self, size: Size, times: f64) {
        if matches!(size.named, Named::One(_)) {
            if size.told > self.longest {
                (self.longest, self.by_case) = (size.told, size.cases || size.defaults);
            }
            self.said += times * size.told;
        }
    }

    /// What is asked of the files a condition is taken down to, by `of` as large
    /// as a column is: each comparison of what is made of one column. What rows
    /// are `joined` by is compared with what the other side has of it.
    fn compared(&mut self, held: &Expr, of: &dyn Fn(&Column) -> Size, met: &Met, branches: f64, joined: bool) {
        let mut one = |expr: &Expr, times: f64| self.told(size(expr, of, &mut met.again()), branches * times);
        match held {
            Expr::Alias(alias) => self.compared(&alias.expr, of, met, branches, joined),
            Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
                self.compared(&binary.left, of, met, branches, joined);
                self.compared(&binary.right, of, met, branches, joined);
            }
            Expr::BinaryExpr(binary) => match (named(&binary.left), named(&binary.right)) {
                (true, false) => one(&binary.left, 1.0),
                (false, true) => one(&binary.right, 1.0),
                (true, true) if joined && binary.op == Operator::Eq => [&binary.left, &binary.right].into_iter().for_each(|side| one(side, 2.0)),
                _ => {}
            },
            Expr::Not(not) => self.compared(not, of, met, branches, joined),
            Expr::Like(like) => one(&like.expr, 1.0),
            Expr::Between(between) => one(&between.expr, 2.0),
            Expr::InList(list) if list.list.len() <= ASKED_OF_FILES => one(&list.expr, list.list.len() as f64),
            // The least and the most there are of the other side are.
            Expr::InSubquery(within) => one(&within.expr, 2.0),
            Expr::Case(case) => case.when_then_expr.iter().map(|(_, then)| then).chain(&case.else_expr).for_each(|then| self.compared(then, of, met, branches, joined)),
            // Whether it is null is asked of a column alone.
            Expr::IsNull(_) | Expr::IsNotNull(_) => {}
            // `starts_with`, `regexp_like` and `array_has` are made comparisons, the
            // last with each value it is given.
            Expr::ScalarFunction(call) if !defaults(call.name()) => {
                for (at, given) in call.args.iter().enumerate() {
                    let values = call.args.iter().enumerate().filter(|(other, _)| *other != at).map(|(_, values)| Self::values(values)).max().unwrap_or(1);
                    one(given, values.clamp(1, ASKED_OF_FILES) as f64);
                }
            }
            // And there may be one in a `coalesce`, or under `is true`.
            _ => {
                let _ = held.apply_children(|part| {
                    self.compared(part, of, met, branches, joined);
                    Ok(TreeNodeRecursion::Continue)
                });
            }
        }
    }

    /// How many values are listed in `expr`.
    fn values(expr: &Expr) -> usize {
        match expr {
            Expr::ScalarFunction(list) => list.args.len(),
            Expr::Literal(ScalarValue::List(list), _) => list.values().len(),
            _ => 1,
        }
    }

    /// Every value of `columns` is asked for.
    fn given(&mut self, columns: &Option<Rc<Vec<Stands>>>) {
        self.holds = columns.iter().flat_map(|columns| columns.iter()).fold(self.holds, |holds, stands| holds.max(stands.out.holds.0));
    }

    /// What rows are brought together by: each part is compared with all of
    /// another that is as deep.
    fn matched(&mut self, size: Size) {
        self.size += size.alike / 100.0;
    }

    /// `plan`, of whose columns the step over it takes `taken`, and whose
    /// rows are `limited` where no order was made of them yet.
    fn step(&mut self, plan: &LogicalPlan, taken: f64, limited: bool) -> Result<Below> {
        let width = plan.schema().fields().len() as f64;
        let taken = taken.min(width);
        let mut met = Met { shared: Rc::new(shared(plan)), fields: Fields::under(plan), ..Met::default() };
        let plain = |_: &Column| COLUMN;
        let refs = |exprs: &mut dyn Iterator<Item = &Expr>| exprs.map(|expr| expr.column_refs().len()).sum::<usize>() as f64;
        let mut below = match plan {
            LogicalPlan::Projection(step) => {
                let mut below = self.step(&step.input, refs(&mut step.expr.iter()), limited)?;
                let mut columns = Vec::with_capacity(step.expr.len());
                {
                    let names = Names::of(&[step.input.schema()], &below.columns);
                    let mut uses: datafusion::common::HashMap<&Column, usize> = Default::default();
                    let mut as_typed: datafusion::common::HashMap<&Column, usize> = Default::default();
                    if names.is_some() {
                        step.expr.iter().for_each(|expr| named_in(expr, &mut uses));
                        step.expr.iter().for_each(|expr| expr.add_column_ref_counts(&mut as_typed));
                    }
                    let mut alike = Vec::with_capacity(step.expr.len());
                    for expr in &step.expr {
                        let subqueries = met.asked.len();
                        // What nothing asks for is not worked out.
                        let holds = met.holds;
                        let mut out = size(expr, &|column| names.as_ref().map_or(COLUMN, |names| names.stands(column).out), &mut met);
                        // What one select is made of the two is counted with
                        // the one under it, but for what it is longer by.
                        let before = std::cell::Cell::new(0.0);
                        let selected = size(
                            expr,
                            &|column| {
                                let stands = names.as_ref().map_or(PLAIN, |names| names.stands(column));
                                let once = uses.get(column) == Some(&1);
                                if once {
                                    before.set(before.get() + stands.selected.stood);
                                }
                                if once || stands.freely { stands.selected } else { COLUMN }
                            },
                            &mut met.again(),
                        );
                        self.alone(Size { stood: selected.stood - before.get(), ..selected });
                        alike.push(selected.alike);
                        if met.asked.len() > subqueries {
                            self.taken_down(out, false, below.branches, below.written + met.parts);
                        }
                        met.holds = holds;
                        // A number is as long whatever it was made of.
                        if !matches!(plan.schema().field(columns.len()).data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Dictionary(..)) && !plan.schema().field(columns.len()).data_type().is_nested() {
                            out.holds = (1.0, 1.0);
                        }
                        // What a scan gives is asked for its type anew for each
                        // file that is opened. That is as long as the column is,
                        // but for casts of what is compared, each upon another.
                        self.anew += (out.typed.0 - out.parts).max(0.0);
                        let bare = size(expr, &plain, &mut met.again());
                        let made_one = expr.column_refs().into_iter().filter(|column| as_typed.get(column) == Some(&1)).filter_map(|column| Some(names.as_ref()?.stands(column).one - 1.0)).sum::<f64>();
                        let stands = Stands { out, selected, one: bare.parts + made_one, freely: expr.placement().should_push_to_leaves() };
                        // Long as it is made of others that are written out, and
                        // not as it is typed: what is typed so, a list of a
                        // thousand values, may be told by a table's index.
                        if out.long() > self.most && out.long() > 2.0 * bare.long() {
                            self.first.add(plan, columns.len());
                            self.anew += SAID_AGAIN * stands.one;
                            columns.push(stands.made_first());
                            continue;
                        }
                        columns.push(stands);
                    }
                    // Each is told from the others as deep as both are.
                    alike.sort_by(|one, other| other.total_cmp(one));
                    let second = alike.get(1).copied().unwrap_or_default();
                    self.size += alike.iter().skip(1).sum::<f64>() / 200.0 + second / 200.0;
                }
                self.size += taken * width / 140.0;
                below.columns = columns.iter().any(|stands| stands.out.parts > 1.0).then(|| Rc::new(columns));
                below
            }
            LogicalPlan::Filter(step) => {
                let below = self.step(&step.input, taken + refs(&mut std::iter::once(&step.predicate)), false)?;
                let names = Names::of(&[step.input.schema()], &below.columns);
                self.alone(size(&step.predicate, &plain, &mut met.again()));
                let filter = size(&step.predicate, &|column| names.as_ref().map_or(COLUMN, |names| names.stands(column).out), &mut met);
                self.taken_down(filter, true, below.branches, below.written + met.parts);
                if filter.told > 1_000.0 {
                    self.compared(&step.predicate, &|column| names.as_ref().map_or(COLUMN, |names| names.stands(column).out), &met, below.branches, matches!(*step.input, LogicalPlan::Join(_)));
                }
                drop(names);
                below
            }
            LogicalPlan::Aggregate(step) => {
                let grouped = grouping_set_to_exprlist(&step.group_expr)?;
                let below = self.step(&step.input, refs(&mut grouped.iter().copied().chain(&step.aggr_expr)), false)?;
                let names = Names::of(&[step.input.schema()], &below.columns);
                let of = |column: &Column| names.as_ref().map_or(COLUMN, |names| names.stands(column).out);
                let mut columns: Vec<Stands> = Vec::with_capacity(plan.schema().fields().len());
                for expr in &grouped {
                    let written = size(expr, &plain, &mut met);
                    self.stays(written);
                    self.matched(written);
                    let mut again = met.again();
                    columns.push(Stands { out: size(expr, &of, &mut again), ..PLAIN });
                    self.holds = self.holds.max(again.holds);
                }
                columns.resize(plan.schema().fields().len(), PLAIN);
                // The least and the most there are of a column are a filter
                // over what is still to be read of it.
                let filters = grouped.is_empty() && step.aggr_expr.iter().all(|expr| matches!(unaliased(expr), Expr::AggregateFunction(call) if matches!(call.func.name(), "min" | "max")));
                for expr in &step.aggr_expr {
                    self.stays(size(expr, &plain, &mut met));
                    let mut again = met.again();
                    let out = size(expr, &of, &mut again);
                    self.holds = self.holds.max(again.holds);
                    if filters {
                        self.taken_down(out, false, below.branches, below.written + met.parts);
                    }
                }
                self.size += (grouped.len() * grouped.len()) as f64 / 8.0 + width * width / 40.0;
                Below { columns: columns.iter().any(|stands| stands.out.parts > 1.0).then(|| Rc::new(columns)), branches: below.branches, written: below.written, steps: below.steps, waits: below.waits, again: below.again }
            }
            LogicalPlan::Window(step) => {
                let mut below = self.step(&step.input, taken + refs(&mut step.window_expr.iter()), false)?;
                let names = Names::of(&[step.input.schema()], &below.columns);
                for expr in &step.window_expr {
                    self.stays(size(expr, &plain, &mut met));
                    let mut again = met.again();
                    size(expr, &|column| names.as_ref().map_or(COLUMN, |names| names.stands(column).out), &mut again);
                    self.holds = self.holds.max(again.holds);
                }
                drop(names);
                below.columns = below.columns.map(|columns| {
                    let kept = columns.iter().map(|stands| Stands { out: stands.out, ..PLAIN });
                    Rc::new(kept.chain(step.window_expr.iter().map(|_| PLAIN)).collect())
                });
                below
            }
            LogicalPlan::Sort(step) => {
                let below = self.step(&step.input, taken + refs(&mut step.expr.iter().map(|key| &key.expr)), false)?;
                let names = Names::of(&[step.input.schema()], &below.columns);
                for key in &step.expr {
                    self.stays(size(&key.expr, &plain, &mut met));
                    let mut again = met.again();
                    let out = size(&key.expr, &|column| names.as_ref().map_or(COLUMN, |names| names.stands(column).out), &mut again);
                    self.holds = self.holds.max(again.holds);
                    // The first few in an order are a filter too, once there
                    // are as many.
                    if limited || step.fetch.is_some() {
                        self.taken_down(out, false, below.branches, below.written + met.parts);
                    }
                }
                drop(names);
                below
            }
            LogicalPlan::Limit(step) => self.step(&step.input, taken, true)?,
            LogicalPlan::Join(step) => {
                let keys = step.on.iter().flat_map(|(left, right)| [left, right]).chain(&step.filter);
                let taken = taken + refs(&mut keys.clone());
                let left = self.step(&step.left, taken, false)?;
                let right = self.step(&step.right, taken, false)?;
                let both = match (&left.columns, &right.columns) {
                    (None, None) => None,
                    (of_left, of_right) => {
                        let of = |columns: &Option<Rc<Vec<Stands>>>, plan: &LogicalPlan| match columns {
                            Some(columns) => columns.iter().map(|stands| Stands { out: stands.out, ..PLAIN }).collect(),
                            None => vec![PLAIN; plan.schema().fields().len()],
                        };
                        Some(Rc::new([of(of_left, &step.left), of(of_right, &step.right)].concat()))
                    }
                };
                let names = Names::of(&[step.left.schema(), step.right.schema()], &both);
                let branches = left.branches.max(right.branches);
                for key in keys {
                    let key = size(key, &|column| names.as_ref().map_or(COLUMN, |names| names.stands(column).out), &mut met);
                    self.taken_down(key, false, branches, left.written + right.written + met.parts);
                    self.matched(key);
                    // The rows of one side are asked for by what the other has.
                    self.told(key, 2.0 * branches);
                }
                if let Some(filter) = &step.filter {
                    self.compared(filter, &|column| names.as_ref().map_or(COLUMN, |names| names.stands(column).out), &met, branches, true);
                }
                drop(names);
                // Every column that is taken is looked for in each join.
                self.size += JOIN + taken.min(width) * width / 20.0;
                let from = step.left.schema().fields().len();
                let columns = both.map(|both| match step.join_type {
                    JoinType::LeftSemi | JoinType::LeftAnti => both[..from].to_vec(),
                    JoinType::LeftMark => both[..from].iter().copied().chain([PLAIN]).collect(),
                    JoinType::RightSemi | JoinType::RightAnti => both[from..].to_vec(),
                    JoinType::RightMark => both[from..].iter().copied().chain([PLAIN]).collect(),
                    _ => both.to_vec(),
                });
                Below { columns: columns.map(Rc::new), branches, written: left.written + right.written, steps: left.steps.max(right.steps), waits: left.waits.max(right.waits), again: left.again + right.again }
            }
            LogicalPlan::Union(step) => {
                let mut all: Option<Vec<Stands>> = None;
                let (mut branches, mut written, mut steps, mut waits, mut again) = (0.0, 0f64, 0f64, 0f64, 0.0);
                for input in &step.inputs {
                    let below = self.step(input, taken, limited)?;
                    (branches, written, steps, waits, again) = (branches + below.branches, written.max(below.written), steps.max(below.steps), waits.max(below.waits), again + below.again);
                    self.size += taken * width / 4.0;
                    for (at, stands) in below.columns.iter().flat_map(|columns| columns.iter().enumerate()) {
                        let all = all.get_or_insert_with(|| vec![PLAIN; plan.schema().fields().len()]);
                        if let Some(all) = all.get_mut(at) {
                            *all = Stands { out: larger(all.out, stands.out), selected: larger(all.selected, stands.selected), one: all.one.max(stands.one), freely: all.freely && stands.freely };
                        }
                    }
                }
                Below { columns: all.map(Rc::new), branches, written, steps, waits, again }
            }
            LogicalPlan::Distinct(Distinct::On(step)) => {
                let below = self.step(&step.input, refs(&mut step.on_expr.iter().chain(&step.select_expr)), false)?;
                let names = Names::of(&[step.input.schema()], &below.columns);
                step.on_expr.iter().for_each(|expr| self.stays(size(expr, &plain, &mut met)));
                let mut columns = Vec::with_capacity(step.select_expr.len());
                for expr in &step.select_expr {
                    self.stays(size(expr, &plain, &mut met));
                    columns.push(Stands { out: size(expr, &|column| names.as_ref().map_or(COLUMN, |names| names.stands(column).out), &mut met.again()), ..PLAIN });
                }
                drop(names);
                Below { columns: Some(Rc::new(columns)), branches: below.branches, written: below.written, steps: below.steps, waits: below.waits, again: below.again }
            }
            LogicalPlan::Unnest(step) => {
                let mut below = self.step(&step.input, f64::INFINITY, false)?;
                below.columns = below.columns.map(|columns| Rc::new(step.dependency_indices.iter().map(|at| columns.get(*at).copied().unwrap_or(PLAIN)).collect()));
                below
            }
            LogicalPlan::SubqueryAlias(step) => {
                self.size += taken * width / 140.0;
                self.step(&step.input, taken, limited)?
            }
            LogicalPlan::Distinct(Distinct::All(input)) => {
                let below = self.step(input, taken, false)?;
                self.given(&below.columns);
                below
            }
            LogicalPlan::Repartition(step) => self.step(&step.input, taken, limited)?,
            // Rows as they are written, or as a table has them.
            LogicalPlan::Values(step) => {
                self.size += step.values.iter().map(|row| row.len()).sum::<usize>() as f64;
                step.values.iter().flatten().filter(|expr| !matches!(expr, Expr::Literal(..))).for_each(|expr| self.stays(size(expr, &plain, &mut met)));
                Below { columns: None, branches: 1.0, written: 0.0, steps: 0.0, waits: 0.0, again: 0.0 }
            }
            _ => {
                let (mut steps, mut waits, mut again) = (0f64, 0f64, 0.0);
                for input in plan.inputs() {
                    let below = self.step(input, f64::INFINITY, false)?;
                    (steps, waits, again) = (steps.max(below.steps), waits.max(below.waits), again + below.again);
                }
                Below { columns: None, branches: 1.0, written: 0.0, steps, waits, again }
            }
        };
        let below_and_here = below.written + met.parts;
        self.holds = self.holds.max(met.holds);
        self.size += SET * met.sets;
        for expr in met.asked {
            // It becomes a join: what is compared with its rows is taken
            // down as the keys of one are.
            let Some(subquery) = subquery(expr) else { continue };
            self.size += if let Expr::ScalarSubquery(_) = expr { ASKS } else { JOIN };
            let asked = self.step(&subquery.subquery, f64::INFINITY, false)?;
            self.given(&asked.columns);
            for stands in asked.columns.iter().filter(|_| !matches!(expr, Expr::Exists(_))).flat_map(|columns| columns.iter()) {
                self.taken_down(stands.out, false, asked.branches, below_and_here + asked.written);
            }
            (below.steps, below.waits) = (below.steps.max(asked.steps), below.waits.max(asked.waits));
            let times = if let Expr::SetComparison(_) = expr { 2.0 } else { 1.0 };
            below.again += times * (ASKED_AGAIN + PART_ASKED_AGAIN * asked.written + 2.0 * asked.again);
        }
        below.written = below_and_here;
        below.steps += 1.0;
        below.waits += f64::from(u8::from(match plan {
            LogicalPlan::Aggregate(step) => step.group_expr.is_empty(),
            LogicalPlan::Window(step) => step.window_expr.iter().all(|expr| matches!(unaliased(expr), Expr::WindowFunction(call) if call.params.partition_by.is_empty())),
            _ => false,
        }));
        self.waits = self.waits.max(below.waits);
        self.size += STEP;
        // Every step is made again with all those under it.
        if !matches!(plan, LogicalPlan::Join(_)) {
            self.size += width * below.steps / 4.0;
        }
        Ok(below)
    }
}

/// The fields that `of` has within it.
fn within(of: &DataType) -> f64 {
    let mut fields = 0;
    nested(of, &mut fields);
    fields as f64
}

/// The fields that `of` has within it, added to `fields`, no further than
/// makes them too many: a struct of the same column twice has twice as many
/// as the column, 18 such one upon another a quarter of a million, and a plan
/// of their rows took a minute to be made.
fn nested(of: &DataType, fields: &mut usize) {
    let mut within = |field: &FieldRef| {
        *fields += 1;
        if *fields as f64 <= 1e6 {
            nested(field.data_type(), fields);
        }
    };
    match of {
        DataType::Struct(of) => of.iter().for_each(within),
        DataType::Union(of, _) => of.iter().for_each(|(_, field)| within(field)),
        DataType::Map(of, _) | DataType::List(of) | DataType::LargeList(of) | DataType::FixedSizeList(of, _) | DataType::ListView(of) | DataType::LargeListView(of) => within(of),
        _ => {}
    }
}

/// Refuse `plan`, which was optimized, where it would take too long to say in
/// what order the rows of its steps stand. That is asked of every part of
/// what rows are sorted, grouped or matched by, and each time of all that is
/// under the part; and where two columns of a step are known to be equal,
/// every part is looked for among those that are. So one `order by` of 300
/// sums one upon another took minutes, where one column beside it was
/// another plus one, and is made in no time where nothing is known of the
/// columns. A key after another is asked for whether it stands in an order
/// where the first is one value, and that takes long whatever is known. It is
/// the optimizer that says which: it leaves out the columns
/// nothing asks for, and makes a column of what a question says twice.
pub fn arranged(plan: &LogicalPlan, room: Room) -> Result<f64> {
    let mut arranged = Arranged::default();
    arranged.step(plan)?;
    if !room.has(arranged.fields, FIELDS) {
        return Err(past(format!(
            "the question makes structs, lists or maps that are too large to be planned: those that are still asked for at its end have {} fields within them, each counted for every step that makes one, and {} may at the most. Put no column into a struct more than once, or ask for the fields that are needed",
            told(arranged.fields),
            room.most(FIELDS)
        )));
    }
    let of = [
        (
            arranged.size,
            "with what its rows are sorted, grouped or matched by, or what it selects beside other columns, gone through again for each of its operators",
            "Make such an expression shorter, or, to sort or group by it, a column in a `select` of its own, with none of the columns it is made of beside it",
        ),
        (
            arranged.keys,
            "with each of the keys its rows are sorted, joined or, by `partition by`, parted by looked for among all the others",
            "Name fewer of them: `group by` takes thousands, and `partition by` a few hundred",
        ),
        (
            arranged.asked,
            "with a `cast` of what is compared, upon another, asked for its type three times as often as the one in it",
            "Make a number of a comparison by `case when a in ('1', '2') then 1 else 0 end` instead of `cast(a in ('1', '2') as int)`",
        ),
        (
            arranged.made * MADE_AGAIN,
            "with a `case` in another made twice for each it stands in (`coalesce` is made a `case`)",
            "Write them as one `case` of more `when`s, or one `coalesce` of more arguments",
        ),
        (
            arranged.listed * LISTED,
            "with each value of an `in (...)` looked for among all that stand before it",
            "Ask for `in (select * from (values (1), (2), ...))`, which looks for none",
        ),
    ];
    let size = of.iter().map(|(size, ..)| size).sum();
    if !room.has(size, SIZE) {
        let (_, counted, instead) = of.into_iter().max_by(|(one, ..), (other, ..)| one.total_cmp(other)).unwrap_or_default();
        return Err(too_large(size, room, counted, instead));
    }
    Ok(size)
}

#[derive(Default)]
struct Arranged {
    size: f64,
    /// The fields within what its steps make: a type is gone through wherever
    /// an expression is looked for among others.
    fields: f64,
    /// The pairs of keys that rows are sorted, parted or joined by
    /// ([`Arranged::pairs`]).
    keys: f64,
    /// The parts of the `case`s that have others in them, as often as each is
    /// made ([`Cases`]).
    made: f64,
    /// The pairs of values in the lists that a filter asks for ([`LISTED`]).
    listed: f64,
    /// The parts gone through to tell whether its expressions may be null
    /// ([`may_be_null`]).
    asked: f64,
    /// The classes of equal columns that were made.
    classes: usize,
    /// How long it is to go through what the rows of the step stand in the
    /// order of: its parts once for each level, and that for each level.
    order: f64,
    /// An expression is held equal to something in every row of the step
    /// ([`HELD`]).
    held: bool,
}

/// What going through the order rows stand in counts for ([`Arranged::order`]),
/// for each step they are taken through: what is known of its columns is put
/// in place of them in every part of it. A filter by a value (`where n = 1`,
/// of the rows a window has numbered) is the longest, and 400 columns added up
/// in the window took it 10 s.
const CARRIED: f64 = 0.018;
const CARRIED_MADE: f64 = 0.085;
const CARRIED_EQUAL: f64 = 0.23;
const CARRIED_JOINED: f64 = 0.17;

/// What each two keys count for that are looked for among one another, and each
/// part of one of them ([`Arranged::pairs`]): of a sort, of the order of a window,
/// of what a window parts the rows by, and of a join. In three seconds that is
/// some 4,300 columns to sort by and 2,400 functions of them, and 350 columns to
/// part the rows by: 1,000 of those took more than 20 s, in one go.
const SORTED: (f64, f64) = (0.12, 0.12);
const IN_A_WINDOW: (f64, f64) = (0.6, 0.12);
const PARTED: (f64, f64) = (36.0, 0.0);
const JOINED: (f64, f64) = (0.0, 3.3);

/// What each part of an expression counts for that is selected or grouped by
/// beside others, once for each level it stands under and that for each level
/// there is ([`Arranged::beside`]), and how much more a cast and a function are.
/// 1,536 columns added up took 26 s to plan beside one more column and 3 by
/// themselves.
const BESIDE: (f64, f64, f64) = (0.01, 4.0, 6.0);

/// The same of an expression that a condition holds equal to a value: of columns
/// of a table, and of those a `select` works out, a cast of one that it names
/// often or what is taken out of a map. Every part of it is then looked for among
/// what is equal, and so is each part of what is selected over it, whatever the
/// condition is of: 400 numbers added up took 0.5 s to plan beside another column,
/// 1.0 where an attribute was held equal to a value, and a sum of 400 `coalesce`s
/// of a number 4.3 where it was so held itself.
const HELD: (f64, f64) = (0.017, 0.06);

/// How much more than another part of either is a column that the optimizer took
/// out of a map: it is the function again once the scan is told of it.
const TAKEN_OUT: f64 = 8.0;

/// What is known of a column of a step.
#[derive(Clone, Copy)]
struct Known {
    /// Which of the others it is equal to, or is made of: those of the same
    /// class. 0 is none.
    class: usize,
    /// It has one value in all rows.
    fixed: bool,
    /// The rows stand in its order.
    first: bool,
    /// How large the expression is that it was made as, which it is equal to.
    made: Size,
    /// What it takes to tell whether it may be null, and its type, where the
    /// select that makes it is made one with the one over it
    /// ([`Arranged::merged`]).
    asked: (f64, f64),
    /// What it counts for to sort by it, where it was made of columns some of
    /// which are known to be equal ([`THROUGH`]).
    through: f64,
    /// A `select` works it out, and does not carry it on.
    worked_out: bool,
    /// What a `select` works out of it is held equal to a value, as what is taken
    /// out of a map. A window's keys that name it are then asked as where they are
    /// known: 80 attributes in one text took 15 s so, where one more was held
    /// equal to a value, and 0.3 where it was greater than one. A sort's are not.
    within_held: bool,
}

const UNKNOWN: Known = Known { class: 0, fixed: false, first: false, made: COLUMN, asked: ONCE, through: 0.0, worked_out: false, within_held: false };

/// What each part of an expression counts for that a `select` makes of columns
/// some of which are equal, and that rows are then sorted by: once for each level
/// it stands under, and that for each two levels there are. Every part of it is
/// asked whether it is one value, and each time every part under that is looked
/// for among the equal ones. 256 attributes put together, with a condition on the
/// same beside the `order by`, took 19 s.
const THROUGH: f64 = 0.0019;

/// What it takes to tell the two of a column.
const ONCE: (f64, f64) = (1.0, 1.0);

/// What each part counts for that is gone through to tell whether what a scan
/// gives may be null. That is told anew for each file, with the expression put
/// in words for its name on the way. Twelve steps of `cast(cast(a as varchar) in
/// ('1', '2') as int)`, sorted by to keep a few, took 25 s over 64 files.
const ASKED_OF_SCANS: f64 = 8.0;

/// And of a condition that names no column: it is worked out when it is planned,
/// and every part of it that can be, by itself.
const ASKED_OF_A_VALUE: f64 = 0.3;

/// What each part of a `case` counts for, each time it is made: a microsecond or
/// two, and some 280 bytes that are held.
const MADE_AGAIN: f64 = 4.0;

/// What a list of values that rows are filtered by, `a in (1, 2, ...)`, counts
/// for, by the square of how many there are: how many are different is counted
/// anew each time it is asked how many rows are left, each looked for among
/// all before it, and that takes 4 to 7 s of 32,000 numbers.
const LISTED: f64 = 0.012;

/// The `case`s of an expression, as they are made to be run. One is kept as it
/// was given and, where the columns it names are not the first of those there
/// are, once more with them numbered from the first. To number those of one
/// with another in it makes that again, and there it has columns of its own to
/// number: so a chain of values to fall back on, `coalesce(a, coalesce(b,
/// coalesce(c, ...)))`, which is made `case when a is not null then a else case
/// ...`, was made twice as often with each, 20 of them in 8 s and 1.2 GiB. The
/// same of one column, or with the longest first, is made once.
#[derive(Default)]
struct Cases {
    /// The parts that stand in it and in none within it.
    parts: f64,
    /// The columns it names, in order, by their places.
    columns: Vec<usize>,
    within: Vec<Cases>,
}

impl Cases {
    /// How many stand over one another in `expr`, and its parts.
    fn over(expr: &Expr) -> (i32, f64) {
        let (mut over, mut parts) = (0, 1.0);
        let _ = expr.apply_children(|child| {
            let child = Cases::over(child);
            (over, parts) = (over.max(child.0), parts + child.1);
            Ok(TreeNodeRecursion::Continue)
        });
        (over + i32::from(matches!(expr, Expr::Case(_))), parts)
    }

    /// Those of `expr`, whose columns are at the places `at`.
    fn of(expr: &Expr, at: &HashMap<(Option<&TableReference>, &str), usize>) -> Cases {
        let mut of = Cases { parts: 1.0, ..Cases::default() };
        if let Expr::Column(column) = expr {
            of.columns.extend(at.get(&(column.relation.as_ref(), column.name.as_str())));
        }
        let _ = expr.apply_children(|child| {
            let child = Cases::of(child, at);
            of.parts += child.parts;
            of.columns.extend(child.columns);
            of.within.extend(child.within);
            Ok(TreeNodeRecursion::Continue)
        });
        if of.within.len() + of.columns.len() > 1 {
            of.columns.sort_unstable();
            of.columns.dedup();
        }
        match expr {
            Expr::Case(_) => Cases { parts: 0.0, columns: of.columns.clone(), within: vec![of] },
            _ => of,
        }
    }

    /// The parts that are made.
    fn made(&self) -> f64 {
        self.within.iter().map(|case| case.each(&mut vec![None])[0]).sum()
    }

    /// The parts that are made of this one where the columns are numbered as
    /// they come, the first of `among`, and where they are numbered among those
    /// of each it stands in.
    fn each<'a>(&'a self, among: &mut Vec<Option<&'a [usize]>>) -> Vec<f64> {
        among.push(Some(&self.columns));
        let mut made = vec![self.parts; among.len()];
        for case in &self.within {
            made.iter_mut().zip(case.each(among)).for_each(|(made, of)| *made += of);
        }
        among.pop();
        let again = made.pop().unwrap_or_default();
        for (made, among) in made.iter_mut().zip(among.iter()) {
            let last = self.columns.len().wrapping_sub(1);
            let first = match (self.columns.last(), among) {
                (None, _) => true,
                (Some(column), None) => *column == last,
                (Some(column), Some(among)) => among.get(last) == Some(column),
            };
            *made += if first { 0.0 } else { again };
        }
        made
    }
}

/// The columns of a step under another, by their names.
struct Under<'a> {
    names: HashMap<(Option<&'a TableReference>, &'a str), usize>,
    known: Vec<Known>,
    /// The fields within each.
    nested: Vec<f64>,
    /// Two of them are known to be equal.
    equal: bool,
}

impl<'a> Under<'a> {
    fn of(plans: &[&'a LogicalPlan], mut known: Vec<Known>) -> Under<'a> {
        let names = plans.iter().flat_map(|plan| plan.schema().iter()).enumerate();
        let names = names.map(|(at, (table, field))| ((table, field.name().as_str()), at)).collect();
        let mut classes: HashMap<usize, usize> = HashMap::new();
        known.iter().filter(|known| known.class > 0).for_each(|known| *classes.entry(known.class).or_default() += 1);
        // One that is left alone is equal to nothing that is still there.
        for known in known.iter_mut().filter(|known| classes.get(&known.class) == Some(&1)) {
            (known.class, known.made) = (0, COLUMN);
        }
        let nested = plans.iter().flat_map(|plan| plan.schema().fields().iter()).map(|field| within(field.data_type())).collect();
        Under { names, equal: known.iter().any(|known| known.class > 0), known, nested }
    }

    fn at(&self, column: &Column) -> Option<usize> {
        self.names.get(&(column.relation.as_ref(), column.name.as_str())).copied().filter(|at| *at < self.known.len())
    }

    /// The columns that `expr` names, each once.
    fn named(&self, expr: &Expr) -> Vec<usize> {
        let mut named: Vec<usize> = expr.column_refs().into_iter().filter_map(|column| self.at(column)).collect();
        named.sort_unstable();
        named.dedup();
        named
    }
}

impl Arranged {
    /// Add what it takes to say in what order rows stand by `keys`: for each
    /// part of one, `known` for the levels there are where anything is known
    /// of the columns of the step under it, and `unknown` for those and the
    /// key's place among the others where nothing is. The numbers are what
    /// planning took of keys of each kind over a table, whose rows are read in
    /// many parts at once: over `range(0, 9)`, whose are not, it is half of it.
    /// `held`: they are asked as where something is known, whatever it is of.
    fn asked(&mut self, keys: &[&Expr], under: &Under<'_>, held: bool, known: impl Fn(f64) -> f64, unknown: impl Fn(usize, f64) -> f64) {
        self.fields += 4.0 * keys.iter().flat_map(|key| under.named(key)).map(|at| under.nested[at]).sum::<f64>();
        let named: Vec<Vec<usize>> = keys.iter().map(|key| under.named(key)).collect();
        // Rows stand in the order of one column, or of more than one.
        let ordered = named.iter().flatten().filter(|at| under.known[**at].first).collect::<HashSet<_>>().len() > 1;
        for (at, (key, named)) in keys.iter().zip(&named).enumerate() {
            let size = size(key, &|_| COLUMN, &mut Met { optimized: true, ..Met::default() });
            let named = || named.iter().map(|at| &under.known[*at]);
            if held || under.equal || named().any(|known| known.fixed) || ordered && named().all(|known| known.first) {
                // A column that is equal to an expression is asked as that.
                // A function is told from others by its name, its arguments
                // and what it gives.
                let more = if held { TAKEN_OUT * taken_out(key) / size.parts } else { 0.0 };
                self.size += size.stood * known(size.levels) * more;
                self.size += [size].into_iter().chain(named().map(|known| known.made)).map(|size| size.stood * known(size.levels) * (1.0 + 16.0 * size.calls / size.parts)).sum::<f64>();
            } else {
                // A cast is some five times another part to tell from others.
                self.size += size.stood * unknown(at, size.levels) * (1.0 + 4.0 * casts(key) / size.parts);
            }
        }
    }

    /// Each of `keys` is looked for among the others, and two are told apart by
    /// all that is in them.
    fn pairs<'e>(&mut self, keys: impl ExactSizeIterator<Item = &'e Expr>, (pair, part): (f64, f64)) {
        let others = keys.len() as f64;
        self.keys += others * keys.map(|key| pair + part * size(key, &|_| COLUMN, &mut Met { optimized: true, ..Met::default() }).parts).sum::<f64>();
    }

    /// Rows are sorted by `keys`, some of which a select under this may have made
    /// ([`THROUGH`]).
    fn through<'e>(&mut self, keys: impl Iterator<Item = &'e Expr>, under: &Under<'_>) {
        self.size += keys.flat_map(|key| under.named(key)).map(|at| under.known[at].through).sum::<f64>();
    }

    /// Each of `exprs`, which are selected or grouped by, is looked for among all
    /// of them with every part it has, and a part is told from others by all that
    /// is under it. One by itself is not.
    fn beside<'e>(&mut self, exprs: impl Iterator<Item = &'e Expr> + Clone) {
        if exprs.clone().nth(1).is_none() {
            return;
        }
        let (part, cast, call) = BESIDE;
        for expr in exprs.filter(|expr| !matches!(unaliased(expr), Expr::Column(_))) {
            let size = size(expr, &|_| COLUMN, &mut Met { optimized: true, ..Met::default() });
            let more = cast * casts(expr) + call * size.calls + TAKEN_OUT * taken_out(expr);
            self.size += part * size.stood * size.levels * (1.0 + more / size.parts);
        }
    }

    /// How long the order of `key` is to go through.
    fn long(key: &Expr) -> f64 {
        let size = size(key, &|_| COLUMN, &mut Met { optimized: true, ..Met::default() });
        size.stood * size.levels
    }

    /// The rows are taken through a step more.
    fn carried(&mut self, each: f64) {
        self.size += self.order * each;
    }

    /// The keys of a sort, and of an aggregate over rows in an order.
    fn sorted(&mut self, keys: &[SortExpr], under: &Under<'_>) {
        self.pairs(keys.iter().map(|key| &key.expr), SORTED);
        self.through(keys.iter().map(|key| &key.expr), under);
        self.asked(&keys.iter().map(|key| &key.expr).collect::<Vec<_>>(), under, false, |levels| levels * levels * 0.034, |at, levels| 5.0 + if at == 0 { 0.0 } else { levels * levels * if at + 1 < keys.len() { 0.0047 } else { 0.0023 } });
    }

    /// The selects `exprs` are made one with those under them, and in the end
    /// with the scan, unless one that is worked out there is named more than
    /// once: so what they are is asked of all of that.
    fn merged(&mut self, exprs: &[Expr], input: &DFSchema, under: &Under<'_>, made: &mut [Known]) {
        let of = |column: &Column| under.at(column).map_or(ONCE, |at| under.known[at].asked);
        let mut uses: datafusion::common::HashMap<&Column, usize> = Default::default();
        exprs.iter().for_each(|expr| expr.add_column_ref_counts(&mut uses));
        let one = uses.into_iter().all(|(column, uses)| uses < 2 || of(column) == ONCE);
        for (expr, made) in exprs.iter().zip(made) {
            let is = |column: &Column, a: Option<&DataType>| a.is_some() && under.at(column).map(|at| input.field(at).data_type()) == a;
            made.asked = may_be_null(expr, &|column, a| (if one { of(column) } else { ONCE }, is(column, a)));
            self.asked += ASKED_OF_SCANS * (made.asked.0 - may_be_null(expr, &|column, a| (ONCE, is(column, a))).0);
        }
    }

    /// What is known of the columns that are made as `exprs`.
    fn made<'e>(&mut self, exprs: impl Iterator<Item = &'e Expr> + Clone, under: &Under<'_>) -> Vec<Known> {
        let column = |expr: &Expr| match unaliased(expr) {
            Expr::Column(column) => under.at(column),
            _ => None,
        };
        // Where each column under them is carried on, if it is.
        let mut carried: HashMap<usize, usize> = HashMap::new();
        let mut made: Vec<Known> = Vec::new();
        for (at, expr) in exprs.clone().enumerate() {
            let known = match column(expr) {
                Some(from) => {
                    if let Some(first) = carried.insert(from, at) {
                        self.same(&mut made, &[first]);
                        Known { class: made[first].class, ..under.known[from] }
                    } else {
                        under.known[from]
                    }
                }
                None => Known { worked_out: true, ..UNKNOWN },
            };
            made.push(known);
        }
        // One that is made first is known to be equal to nothing: it may be
        // another each time, by what its function says of itself.
        let worked_out = || exprs.clone().enumerate().filter(|(_, expr)| column(expr).is_none() && !crate::made_first::stands_in(expr));
        // One may stand in another, as `m['a']` in `coalesce(m['a'], '')`: that is
        // then known to be made of it, as of a column that is carried on. Or two
        // are one: what a condition and a key both ask of a map is taken out of it
        // once for each.
        let parts: Vec<Vec<u64>> = match worked_out().nth(1) {
            Some(_) => worked_out().map(|(_, expr)| told_apart(unaliased(expr))).collect(),
            None => Vec::new(),
        };
        let whole: HashMap<u64, usize> = worked_out().zip(&parts).filter_map(|((at, _), parts)| Some((*parts.last()?, at))).collect();
        for (nth, (at, expr)) in worked_out().enumerate() {
            let named = under.named(expr);
            let all = |is: fn(&Known) -> bool| named.iter().all(|at| is(&under.known[*at]));
            (made[at].fixed, made[at].first) = (all(|known| known.fixed), all(|known| known.first || known.fixed));
            let mut same: Vec<usize> = named.iter().filter_map(|from| carried.get(from).copied()).collect();
            if let Some(parts) = parts.get(nth) {
                same.extend(parts.iter().filter_map(|part| whole.get(part)).filter(|other| **other != at));
            }
            if under.equal {
                let size = size(expr, &|_| COLUMN, &mut Met { optimized: true, ..Met::default() });
                made[at].through = THROUGH * size.stood * size.levels * size.levels;
            }
            if !same.is_empty() {
                made[at].made = size(expr, &|column| under.at(column).map_or(COLUMN, |at| under.known[at].made), &mut Met { optimized: true, ..Met::default() });
                same.push(at);
                self.same(&mut made, &same);
            }
        }
        made
    }

    /// The columns at `same` are one class, with all that are equal to one.
    fn same(&mut self, known: &mut [Known], same: &[usize]) {
        let classes: HashSet<usize> = same.iter().map(|at| known[*at].class).filter(|class| *class > 0).collect();
        self.classes += 1;
        if !classes.is_empty() {
            known.iter_mut().filter(|known| classes.contains(&known.class)).for_each(|known| known.class = self.classes);
        }
        same.iter().for_each(|at| known[*at].class = self.classes);
    }

    /// One of the two is a value and stands in the other, which it is held equal to:
    /// `a || 'x' || 'y' || 'x' = 'x'`. Where rows are then sorted by that, it is put
    /// for the value wherever that stands in it. 384 texts put together of ten
    /// different ones took 15 s so.
    fn put_into_itself(&mut self, one: &Expr, other: &Expr) {
        for (value, of) in [(one, other), (other, one)] {
            if !matches!(value, Expr::Literal(..)) || matches!(of, Expr::Literal(..) | Expr::Column(_)) {
                continue;
            }
            let mut stands = 0f64;
            let _ = of.apply(|part| {
                stands += f64::from(u8::from(part == value));
                Ok(TreeNodeRecursion::Continue)
            });
            self.size += BESIDE.0 * stands * Self::long(of);
        }
    }

    /// What `held`, which is so of every row, says of the columns.
    fn holds(&mut self, held: &Expr, under: &mut Under<'_>) {
        for held in datafusion::logical_expr::utils::split_conjunction(held) {
            let fixed = match held {
                Expr::BinaryExpr(binary) if matches!(binary.op, Operator::Eq | Operator::IsNotDistinctFrom) => {
                    let (left, right) = (under.named(&binary.left), under.named(&binary.right));
                    self.put_into_itself(&binary.left, &binary.right);
                    for at in [&left, &right].into_iter().flatten() {
                        let known = under.known[*at];
                        self.held |= known.worked_out;
                        under.known.iter_mut().filter(|of| known.worked_out && known.class > 0 && of.class == known.class).for_each(|of| of.within_held = true);
                    }
                    for (side, named) in [(&binary.left, &left), (&binary.right, &right)] {
                        if !matches!(unaliased(side), Expr::Column(_) | Expr::Literal(..)) {
                            self.held = true;
                            let size = size(side, &|_| COLUMN, &mut Met { optimized: true, ..Met::default() });
                            let each = if named.iter().any(|at| under.known[*at].worked_out) { HELD.1 } else { HELD.0 };
                            self.size += each * size.stood * size.levels * (1.0 + (16.0 * size.calls + TAKEN_OUT * taken_out(side)) / size.parts);
                        }
                    }
                    match left.is_empty() || right.is_empty() {
                        true => [left, right].concat(),
                        false => {
                            self.same(&mut under.known, &[left, right].concat());
                            Vec::new()
                        }
                    }
                }
                Expr::Column(_) => under.named(held),
                _ => Vec::new(),
            };
            fixed.iter().for_each(|at| under.known[*at].fixed = true);
        }
    }

    /// What is known of the columns of `plan`.
    fn step(&mut self, plan: &LogicalPlan) -> Result<Vec<Known>> {
        plan.apply_subqueries(|subquery| self.step(subquery).map(|_| TreeNodeRecursion::Continue))?;
        (self.order, self.held) = (0.0, false);
        let width = plan.schema().fields().len();
        plan.apply_expressions(|expr| {
            self.asked += 2.0 * may_be_null(expr, &|_, _| (ONCE, false)).0;
            let (over, parts) = Cases::over(expr);
            if over > 1 && parts * 2f64.powi(over) > 1e5 {
                let inputs = plan.inputs();
                let at = inputs.iter().flat_map(|input| input.schema().iter()).enumerate().map(|(at, (table, field))| ((table, field.name().as_str()), at));
                self.made += Cases::of(expr, &at.collect()).made();
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        // What a table has is as long as the table was made.
        if !matches!(plan, LogicalPlan::TableScan(_)) {
            let made = |at: usize| match plan {
                LogicalPlan::Projection(step) => !matches!(unaliased(&step.expr[at]), Expr::Column(_)),
                _ => false,
            };
            for (at, field) in plan.schema().fields().iter().enumerate() {
                self.fields += within(field.data_type()) * if made(at) { 1.0 } else { 0.01 };
            }
        }
        let mut known = match plan {
            LogicalPlan::Projection(step) => {
                let under = Under::of(&[&step.input], self.step(&step.input)?);
                step.expr.iter().filter(|expr| !matches!(unaliased(expr), Expr::Column(_))).for_each(|expr| self.asked(&[expr], &under, self.held || under.equal, |levels| levels * 0.045, |_, _| 0.0));
                self.beside(step.expr.iter());
                self.carried(if step.expr.iter().all(|expr| matches!(unaliased(expr), Expr::Column(_))) { CARRIED } else { CARRIED_MADE });
                let mut made = self.made(step.expr.iter(), &under);
                self.merged(&step.expr, step.input.schema(), &under, &mut made);
                made
            }
            LogicalPlan::Filter(step) => {
                let mut under = Under::of(&[&step.input], self.step(&step.input)?);
                self.holds(&step.predicate, &mut under);
                let equal = |held: &&Expr| matches!(held, Expr::BinaryExpr(binary) if matches!(binary.op, Operator::Eq | Operator::IsNotDistinctFrom));
                self.carried(if datafusion::logical_expr::utils::split_conjunction(&step.predicate).iter().any(equal) { CARRIED_EQUAL } else { CARRIED });
                // It is asked twice as often where it is not of what a table has.
                let asked = if matches!(&*step.input, LogicalPlan::TableScan(_)) { 1.0 } else { 2.0 };
                for held in datafusion::logical_expr::utils::split_conjunction(&step.predicate) {
                    match held {
                        Expr::InList(list) if !list.negated => self.listed += asked * (list.list.len() as f64).powi(2),
                        _ => {}
                    }
                }
                under.known
            }
            LogicalPlan::Aggregate(step) => {
                let grouped = grouping_set_to_exprlist(&step.group_expr)?;
                let under = Under::of(&[&step.input], self.step(&step.input)?);
                self.asked(&grouped, &under, false, |levels| levels * levels * 0.0028, |_, _| 0.0);
                self.beside(grouped.iter().copied());
                self.carried(CARRIED);
                self.order = 0.0;
                for expr in &step.aggr_expr {
                    if let Expr::AggregateFunction(call) = unaliased(expr) {
                        self.sorted(&call.params.order_by, &under);
                    }
                }
                match grouped.is_empty() {
                    // One row.
                    true => vec![Known { fixed: true, ..UNKNOWN }; width],
                    false => self.made(grouped.iter().copied(), &under),
                }
            }
            LogicalPlan::Window(step) => {
                let mut under = Under::of(&[&step.input], self.step(&step.input)?);
                let mut leads = Vec::new();
                self.carried(CARRIED);
                for expr in &step.window_expr {
                    let Expr::WindowFunction(call) = unaliased(expr) else { continue };
                    let keys: Vec<&Expr> = call.params.partition_by.iter().chain(call.params.order_by.iter().map(|key| &key.expr)).collect();
                    let parted = call.params.partition_by.len();
                    let unknown = |at: usize, levels: f64| if parted == 0 { 5.0 } else { 8.0 } + if at == 0 { 0.0 } else { levels * levels * if at < parted { 0.0065 } else { 0.0013 } };
                    let held = keys.iter().flat_map(|key| under.named(key)).any(|at| under.known[at].within_held);
                    self.asked(&keys, &under, held, |levels| levels * levels * if parted == 0 { 0.022 } else { 0.038 }, unknown);
                    self.through(keys.iter().copied(), &under);
                    self.pairs(call.params.partition_by.iter(), PARTED);
                    self.pairs(call.params.order_by.iter().map(|key| &key.expr), IN_A_WINDOW);
                    leads.extend(keys.first().map_or(Vec::new(), |key| under.named(key)));
                    self.order = self.order.max(keys.first().map_or(0.0, |key| Self::long(key)));
                }
                leads.iter().for_each(|at| under.known[*at].first = true);
                under.known.resize(width, Known { first: true, ..UNKNOWN });
                under.known
            }
            LogicalPlan::Sort(step) => {
                let mut under = Under::of(&[&step.input], self.step(&step.input)?);
                self.sorted(&step.expr, &under);
                self.carried(CARRIED_JOINED);
                self.order = step.expr.first().map_or(0.0, |key| Self::long(&key.expr));
                let leads = step.expr.first().map_or(Vec::new(), |key| under.named(&key.expr));
                leads.iter().for_each(|at| under.known[*at].first = true);
                under.known
            }
            LogicalPlan::Join(step) => {
                let left = self.step(&step.left)?;
                let (order, held) = (self.order, self.held);
                let right = self.step(&step.right)?;
                self.order += order;
                self.held |= held;
                self.carried(CARRIED_JOINED);
                let from = left.len();
                let mut under = Under::of(&[&step.left, &step.right], [left, right].concat());
                for (left, right) in &step.on {
                    for key in [left, right] {
                        self.asked(&[key], &under, false, |levels| levels * 0.045, |_, _| 5.0);
                    }
                    let both = [under.named(left), under.named(right)].concat();
                    self.same(&mut under.known, &both);
                }
                self.pairs(step.on.iter().map(|(left, _)| left), JOINED);
                step.filter.iter().for_each(|held| self.holds(held, &mut under));
                if matches!(step.join_type, JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark) {
                    under.known.drain(..from);
                } else if matches!(step.join_type, JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark) {
                    under.known.truncate(from);
                }
                under.known
            }
            LogicalPlan::SubqueryAlias(step) => self.step(&step.input)?,
            LogicalPlan::Limit(step) => self.step(&step.input)?,
            LogicalPlan::Repartition(step) => self.step(&step.input)?,
            LogicalPlan::Distinct(Distinct::All(input)) => self.step(input)?,
            LogicalPlan::Unnest(step) => {
                let known = self.step(&step.input)?;
                step.dependency_indices.iter().map(|at| known.get(*at).copied().unwrap_or(UNKNOWN)).collect()
            }
            // The rows `range(0, 9)` makes stand in an order. A table is read
            // in none that is told.
            LogicalPlan::TableScan(scan) => {
                // What it is asked to hold and does.
                scan.filters.iter().for_each(|held| self.holds(held, &mut Under::of(&[], Vec::new())));
                let made = source_as_provider(&scan.source).is_ok_and(|provider| provider.downcast_ref::<GenerateSeriesTable>().is_some());
                vec![Known { first: made, ..UNKNOWN }; width]
            }
            _ => {
                let (mut order, mut held) = (0f64, false);
                for input in plan.inputs() {
                    self.step(input)?;
                    (order, held) = (order.max(self.order), held | self.held);
                }
                (self.order, self.held) = (order, held);
                self.carried(CARRIED);
                Vec::new()
            }
        };
        known.resize(width, UNKNOWN);
        // No select is made one with another past any other step.
        if !matches!(plan, LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Limit(_)) {
            known.iter_mut().for_each(|known| known.asked = ONCE);
        }
        Ok(known)
    }
}

/// The columns in `expr` that were taken out of a map ([`TAKEN_OUT`]).
fn taken_out(expr: &Expr) -> f64 {
    let mut taken_out = 0f64;
    let _ = expr.apply(|part| {
        taken_out += f64::from(u8::from(matches!(part, Expr::Column(column) if column.name.starts_with("__datafusion_extracted"))));
        Ok(TreeNodeRecursion::Continue)
    });
    taken_out
}

/// The casts in `expr`.
fn casts(expr: &Expr) -> f64 {
    let mut casts = 0f64;
    let _ = expr.apply(|part| {
        casts += f64::from(u8::from(matches!(part, Expr::Cast(_) | Expr::TryCast(_))));
        Ok(TreeNodeRecursion::Continue)
    });
    casts
}

/// How many parts are gone through to tell whether `expr` may be null, and
/// how many to tell its type, once it is made to be run, by `column` those of a
/// column in it and whether it is of a type. A cast asks both of what is cast, and what is worked out of two
/// values asks for its type whether they may be null: so a cast of a comparison
/// of a cast is three times what it is of. What a function gives is known.
fn may_be_null(expr: &Expr, column: &dyn Fn(&Column, Option<&DataType>) -> ((f64, f64), bool)) -> (f64, f64) {
    match expr {
        Expr::Column(named) => return column(named, None).0,
        // One to the type that a column has is none.
        Expr::Cast(cast) => {
            if let Expr::Column(named) = unaliased(&cast.expr) {
                if let (of, true) = column(named, Some(cast.field.data_type())) {
                    return of;
                }
            }
        }
        _ => {}
    }
    let mut within = Vec::new();
    let _ = expr.apply_children(|child| {
        // Of a list of values it is known.
        if !matches!((expr, child), (Expr::InList(_), Expr::Literal(..))) {
            within.push(may_be_null(child, column));
        }
        Ok(TreeNodeRecursion::Continue)
    });
    asked_of(expr, &within)
}

/// The same, where `within` are those of what stands in `expr`.
fn asked_of(expr: &Expr, within: &[(f64, f64)]) -> (f64, f64) {
    let of = within.iter().fold((0.0, 0.0), |of, one| (of.0 + one.0, of.1 + one.1));
    match expr {
        // What it asks is asked of an arm that may give a null, and its type is
        // that of the first.
        Expr::Case(case) => {
            let arms = case.when_then_expr.iter().zip(within[usize::from(case.expr.is_some())..].chunks(2));
            let null = arms.map(|((_, then), arm)| if matches!(&**then, Expr::Literal(value, _) if !value.is_null()) { 1.0 } else { arm.iter().map(|one| one.0).sum() }).sum::<f64>();
            let last = if case.else_expr.is_some() { within.last().copied().unwrap_or(ONCE) } else { ONCE };
            (1.0 + null + last.0, 1.0 + within.get(1 + usize::from(case.expr.is_some())).copied().unwrap_or(ONCE).1 + last.1)
        }
        Expr::ScalarFunction(_) | Expr::HigherOrderFunction(_) | Expr::AggregateFunction(_) | Expr::WindowFunction(_) => (1.0, 1.0),
        Expr::Alias(_) => of,
        Expr::Cast(_) => (1.0 + of.0 + of.1, 1.0 + of.1),
        Expr::TryCast(_) => (1.0, 1.0 + of.1),
        Expr::Not(_) | Expr::Negative(_) => (1.0 + of.0, 1.0 + of.1),
        _ => (1.0 + of.0, 1.0 + of.0),
    }
}

/// [`asked_of`], of `expr` as it may be once it is optimized. `coalesce(a, b)` is
/// `case when a is not null then a else b end` then, which asks all in it. And
/// many a function is an operator then, whose type is not known without a look
/// at what it is of: `starts_with(a, 'x')` is `a like 'x%'`, and `array_has([1,
/// 2], a)` is `a in (1, 2)`. Which are, is DataFusion's to say, so that each
/// counts as one.
fn typed_of(expr: &Expr, within: &[(f64, f64)]) -> (f64, f64) {
    match (expr, within) {
        (Expr::ScalarFunction(call), [first, .., last]) if defaults(call.name()) => {
            let arms = within[..within.len() - 1].iter().map(|arm| 1.0 + 2.0 * arm.0).sum::<f64>();
            (1.0 + arms + last.0, 1.0 + first.1 + last.1)
        }
        (Expr::ScalarFunction(_), _) => {
            let of = 1.0 + within.iter().map(|one| one.0).sum::<f64>();
            (of, of)
        }
        _ => asked_of(expr, within),
    }
}

/// What each part of what is taken down holds in the files that are read at
/// once, reckoned as [`Written::held`] is: it is made anew for each file as that
/// is opened, whole and not shared, on every thread of a reader. This is of
/// sixteen threads, whatever a reader has, so that no reader refuses what
/// another answers. `a + a` in each of 18 `with`s and then a `max` holds 1.1 GiB
/// over 44 files, and in each of 21 held 7.4.
const OPENED_AT_ONCE: f64 = 14.0;

/// The most parts of what a scan's filter compares that are said as they are, a
/// `case` counted twice. Few comparisons as they are typed have as many.
const SAID_WHOLE: f64 = 1_000.0;

/// What a scan's filter compares, where it is long: the same expression, which
/// gives the same values of the same columns, but its `Debug` is a few words.
///
/// For each file and each group of rows in it, DataFusion asks of a filter
/// whether what is known of the least and the most there leaves any row for it.
/// That can be asked of a column. Of anything else it is given up, with an error
/// that is dropped where it is caught and has the whole expression in it by
/// `Debug`, in which a `case` is written twice: gigabytes, on each thread at
/// once, for one that eight steps of a `with` make. So nothing is lost by saying
/// less.
#[derive(Eq)]
struct Whole(Arc<dyn PhysicalExpr>);

impl PartialEq for Whole {
    fn eq(&self, other: &Whole) -> bool {
        self.0.eq(&other.0)
    }
}

impl Hash for Whole {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl std::fmt::Debug for Whole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("(more than there is use in saying)")
    }
}

impl std::fmt::Display for Whole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl PhysicalExpr for Whole {
    fn data_type(&self, schema: &Schema) -> Result<DataType> {
        self.0.data_type(schema)
    }

    fn nullable(&self, schema: &Schema) -> Result<bool> {
        self.0.nullable(schema)
    }

    fn return_field(&self, schema: &Schema) -> Result<FieldRef> {
        self.0.return_field(schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        self.0.evaluate(batch)
    }

    fn evaluate_selection(&self, batch: &RecordBatch, selection: &BooleanArray) -> Result<ColumnarValue> {
        self.0.evaluate_selection(batch, selection)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.0]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        let mut children = children;
        Ok(children.pop().map_or(self as Arc<dyn PhysicalExpr>, |of| Arc::new(Whole(of))))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt_sql(f)
    }
}

/// A rule of DataFusion's that puts what is asked of rows into the scans of a
/// plan, with what is compared there said in a few words where it is long
/// ([`Whole`]). There are two: one of a question's conditions, with what each
/// column of them stands for written out, and one of what a sort of a few rows,
/// a `min` or `max` of all rows and a join ask as they go, by columns that may
/// stand for as much.
///
/// It is said so by the rule itself and not by one after it: `explain` prints
/// the plan as each rule has left it, and with a scan, each time, what its filter
/// asks of a file.
#[derive(Debug)]
pub struct SaidShort(Arc<dyn PhysicalOptimizerRule + Send + Sync>);

impl SaidShort {
    /// `rules` with those two said so.
    pub fn of(rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>) -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
        rules.into_iter().map(|rule| if rule.name().starts_with("FilterPushdown") { Arc::new(SaidShort(rule)) } else { rule }).collect()
    }

    /// `plan`, as the rule has left it, with what its scans' filters compare
    /// said so.
    fn said(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_down(|node| {
            let Some((scan, (config, source))) = node.downcast_ref::<DataSourceExec>().and_then(|scan| Some((scan, scan.downcast_to_file_source::<ParquetSource>()?))) else { return Ok(Transformed::no(node)) };
            let Some(asked) = source.filter().map(|asked| shorter(&asked, &equal_to(&asked))).transpose()?.flatten() else { return Ok(Transformed::no(node)) };
            let told = FileScanConfigBuilder::from(config.clone()).with_source(Arc::new(source.with_predicate(asked)));
            Ok(Transformed::yes(Arc::new(scan.clone().with_data_source(Arc::new(told.build())))))
        })
        .data()
    }
}

impl PhysicalOptimizerRule for SaidShort {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        Self::said(self.0.optimize(plan, config)?)
    }

    // What the planner calls. Neither of the two rules has one of its own in
    // DataFusion 56, and one that comes to have it is asked by it from then on.
    // Whatever else a later release adds to `PhysicalOptimizerRule` with a
    // default is to be handed on here as well: what is not is lost and nothing
    // says so.
    fn optimize_with_context(&self, plan: Arc<dyn ExecutionPlan>, context: &dyn PhysicalOptimizerContext) -> Result<Arc<dyn ExecutionPlan>> {
        Self::said(self.0.optimize_with_context(plan, context)?)
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

/// `asked`, a filter, with what it compares said in a few words where that is
/// long. None where nothing of it is, and the filter stays as it is. `values` are
/// those that the filter holds something equal to ([`equal_to`]).
fn shorter(asked: &Arc<dyn PhysicalExpr>, values: &HashSet<ScalarValue>) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let of = |one: &dyn Fn(&Arc<dyn PhysicalExpr>) -> Result<Option<Arc<dyn PhysicalExpr>>>| -> Result<Option<Arc<dyn PhysicalExpr>>> {
        let children = asked.children();
        let made = children.iter().map(|child| one(child)).collect::<Result<Vec<_>>>()?;
        if made.iter().all(Option::is_none) {
            return Ok(None);
        }
        let children = made.into_iter().zip(children).map(|(made, child)| made.unwrap_or_else(|| child.clone())).collect();
        asked.clone().with_new_children(children).map(Some)
    };
    if asked.downcast_ref::<BinaryExpr>().is_some_and(|asked| is_equal_beside_a_part(asked, values)) {
        return Ok(Some(Arc::new(Whole(asked.clone()))));
    }
    match asked.downcast_ref::<BinaryExpr>().map(BinaryExpr::op) {
        Some(Operator::And | Operator::Or) => of(&|asked| shorter(asked, values)),
        Some(_) => of(&whole),
        None if asked.is::<LikeExpr>() || asked.is::<InListExpr>() || asked.is::<DynamicFilterPhysicalExpr>() => of(&whole),
        // Each branch of one that says true or false is a filter of its own.
        None if asked.is::<CaseExpr>() => of(&|asked| shorter(asked, values)),
        // Of any other a file is asked nothing.
        None => Ok(None),
    }
}

/// The values that `asked`, a filter, holds something equal to in every row.
fn equal_to(asked: &Arc<dyn PhysicalExpr>) -> HashSet<ScalarValue> {
    let equal = split_conjunction(asked).into_iter().filter_map(|held| held.downcast_ref::<BinaryExpr>()).filter(|held| *held.op() == Operator::Eq);
    equal.flat_map(|held| [held.left(), held.right()]).filter_map(|side| side.downcast_ref::<Literal>()).map(|value| value.value().clone()).collect()
}

/// Whether `asked` holds what is made of columns equal to a value, and one of
/// `values` stands in it: `a / 4 = 4`, or `a % 5 = 2` beside `a % 7 = 5`.
///
/// A scan says of the rows it gives that the two sides of such a comparison are
/// equal, and DataFusion then puts the one for the other wherever it meets it, a
/// value in an expression among them: `a / 4` becomes `a / (a / 4)`, and `a % 5`
/// `a % (a % 7)`. What rows are grouped by is looked for so and not found where
/// the scan's rows were divided by it, and the plan, which was right, was refused
/// by the last look at it (`SanityCheckPlan`). A filter over a scan says nothing
/// of `a / 4 = 4`, for that reason. Nor does the scan if it is not told: the
/// comparison is given to it as a [`Whole`], which is no comparison to whoever
/// looks at it, and is asked of the same rows. A file is asked nothing by it
/// either way, since one side is neither a column nor a cast of one.
fn is_equal_beside_a_part(asked: &BinaryExpr, values: &HashSet<ScalarValue>) -> bool {
    let stands = |of: &Arc<dyn PhysicalExpr>| of.exists(|part| Ok(part.downcast_ref::<Literal>().is_some_and(|value| values.contains(value.value())))).unwrap_or(true);
    let made = |value: &Arc<dyn PhysicalExpr>, of: &Arc<dyn PhysicalExpr>| value.is::<Literal>() && !of.is::<Literal>() && stands(of);
    *asked.op() == Operator::Eq && (made(asked.right(), asked.left()) || made(asked.left(), asked.right()))
}

/// The same of what a filter compares. Nothing is asked of a file by one that is
/// long: what is asked of is a column, or a cast of one, and that is short.
fn whole(expr: &Arc<dyn PhysicalExpr>) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    Ok((!expr.is::<Whole>() && is_long(expr)).then(|| Arc::new(Whole(expr.clone())) as Arc<dyn PhysicalExpr>))
}

/// Whether there is more than [`SAID_WHOLE`] in `expr` as it is said. It looks no
/// further than that.
fn is_long(expr: &Arc<dyn PhysicalExpr>) -> bool {
    fn over(expr: &Arc<dyn PhysicalExpr>, times: f64, left: &mut f64) -> bool {
        *left -= times;
        let times = if expr.is::<CaseExpr>() { 2.0 * times } else { times };
        *left < 0.0 || expr.children().into_iter().any(|child| over(child, times, left))
    }
    over(expr, 1.0, &mut SAID_WHOLE.clone())
}

fn larger(one: Size, other: Size) -> Size {
    Size {
        parts: one.parts.max(other.parts),
        levels: one.levels.max(other.levels),
        stood: one.stood.max(other.stood),
        tall: one.tall.max(other.tall),
        alike: one.alike.max(other.alike),
        listed: one.listed.max(other.listed),
        numbers: one.numbers || other.numbers,
        cases: one.cases || other.cases,
        defaults: one.defaults || other.defaults,
        calls: one.calls.max(other.calls),
        arms: one.arms.max(other.arms),
        fetched: one.fetched.max(other.fetched),
        called: one.called.max(other.called),
        recalled: one.recalled.max(other.recalled),
        holds: (one.holds.0.max(other.holds.0), one.holds.1.max(other.holds.1)),
        null: if one.null.most > other.null.most { one.null } else { other.null },
        asked: (one.asked.0.max(other.asked.0), one.asked.1.max(other.asked.1)),
        typed: (one.typed.0.max(other.typed.0), one.typed.1.max(other.typed.1)),
        named: if one.told > other.told { one.named } else { other.named },
        sets: one.sets.max(other.sets),
        told: one.told.max(other.told),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array};
    use datafusion::arrow::datatypes::Field;
    use datafusion::physical_expr::expressions::{case, col, lit};
    use datafusion::prelude::SessionContext;

    /// What [`held`] says of the plan of `sql`, on a thread with the stack a
    /// reader's has. The plan is made and no more.
    fn said(sql: &str) -> String {
        let sql = sql.to_string();
        let asked = std::thread::Builder::new().stack_size(crate::chains::STACK_BYTES).spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let plan = runtime.block_on(SessionContext::new().sql(&sql)).unwrap_or_else(|err| panic!("{}: {err}", &sql[..200.min(sql.len())])).logical_plan().clone();
            held(&plan, Room::of_seconds(crate::chains::PLANNING_SECONDS), f64::INFINITY).err().map(|err| err.to_string()).unwrap_or_default()
        });
        asked.unwrap().join().unwrap()
    }

    /// `last` asked of `n` `with`s, each of which is `step` of the one
    /// before it.
    fn withs(n: usize, step: &str, last: &str) -> String {
        let each: Vec<String> = (1..=n).map(|i| format!("t{i} as ({})", step.replace("PREV", &format!("t{}", i - 1)))).collect();
        format!("with t0 as (select value as a, value + 1 as b from range(0, 2)), {} {}", each.join(", "), last.replace("LAST", &format!("t{n}")))
    }

    const TWICE: &str = "select a + a as a, b from PREV";

    /// Chains of `with`s, each at the most that passes at ten seconds and with
    /// one more, where no column is made first (`--max-filter-parts 0`).
    #[test]
    fn what_passes_is_what_is_said_to_pass() {
        for (step, asks, most) in [
            (TWICE, &["select a from LAST where a = 8"][..], 16),
            (TWICE, &["select max(a) from LAST", "select a from LAST order by a limit 5", "select count(*) from (select a = 8 as f from LAST) where f"], 18),
            // Made whole for each file that is read, on every thread at once.
            ("select cast(a between a - 1 and a + 1 as int) as a, b from PREV", &["select max(a) from LAST", "select count(*) from (select a = 8 as f from LAST) where f"], 8),
            ("select a * a - a as a, b from PREV", &["select max(a) from LAST", "select a from LAST order by a limit 5"], 11),
            ("select case when a = '' then null else a end as a, b from PREV", &["select max(a) from LAST", "select count(*) from LAST where a is null"], 15),
            // One more than of attributes, each of which is a function's.
            ("select coalesce(a, b) as a, b from PREV", &["select count(*) from LAST where a = 'x'"], 15),
            ("select coalesce(nullif(trim(a), ''), b) as a, b from PREV", &["select count(*) from LAST where a = 'x'"], 9),
        ] {
            for last in asks {
                let ask = |n: usize| said(&withs(n, step, last).replacen("select value as a, value + 1 as b from range(0, 2)", if step.contains("a + a") || step.contains("a - ") || step.contains("- a") { "select column1 as a, 1 as b from (values (1), (null))" } else { "select column1 as a, column2 as b from (values ('x', 'y'), (null, null))" }, 1));
                assert_eq!(ask(most), "", "{step}, {last}, {most}");
                assert!(ask(most + 1).contains("too large to be planned"), "{step}, {last}, {}", most + 1);
            }
        }
    }

    /// What a column is of is asked of the files by its name, and nothing is
    /// said of what is no column of a file by itself: a value of a map.
    #[test]
    fn a_condition_on_one_column_is_said_no_longer_than_there_is_room_for() {
        let nested = |n: usize, one: &str| (0..n).rev().fold("a".to_string(), |of, i| one.replace('@', &i.to_string()).replace('#', &of));
        let ask = |held: &str, of: &str| said(&format!("select count(*) from (select {of} from (select array_agg(column1) as l, max(column1) as c, min(column1) as d from (values (1), (null)))) where {held}"));
        let one = "case when a > 1 then # end";
        for (one, last, most) in [
            (one, "# = 1", 14),
            ("case when a > 1 then # else 2 end", "# = 1", 14),
            ("case a when 1 then # when 2 then 3 end", "# = 1", 13),
            ("case when a > @ then @ else # end", "1 < #", 14),
            ("coalesce(nullif(a, @), #)", "# >= 1", 12),
            (one, "not (# = 1) and a > 0", 14),
            (one, "a > 5 or # between 1 and 5", 14),
            ("cast(# between 0 and 5 as int)", "# = 1", 13),
        ] {
            assert_eq!(ask(&last.replace('#', &nested(most, one)), "c as a"), "", "{one}, {last}");
            for n in [most + 1, 40] {
                assert!(ask(&last.replace('#', &nested(n, one)), "c as a").contains("too large to be planned"), "{one}, {last}, {n}");
            }
        }
        assert!(ask(&format!("{} = 1", nested(18, one)), "c as a").contains("written out in full for each file"));
        // Each value of a short list is asked by itself, and of a long one none.
        let list = |n: usize, deep: usize| ask(&format!("{} in ({})", nested(deep, one), (0..n).map(|i| i.to_string()).collect::<Vec<_>>().join(", ")), "c as a");
        assert_eq!((list(3, 14), list(20, 12), list(21, 17)), Default::default());
        assert!(list(3, 15).contains("written out in full for each file") && list(20, 13).contains("written out in full for each file"));
        // By what is made a comparison, or has one in it.
        for last in ["starts_with(#, 'x')", "regexp_like(#, '^x')", "array_has(['x'], #)", "# = any(['x', 'y'])", "coalesce(# = 'x', false)", "(# = 'x') is true", "# is not distinct from 'x'", "# not like 'x%'", "nullif(#, 'y') = 'x'"] {
            let ask = |n: usize| ask(&last.replace('#', &nested(n, "case when a > 'a' then # end")), "arrow_cast(c, 'Utf8') as a");
            assert_eq!(ask(13), "", "{last}");
            assert!(ask(15).contains("written out in full for each file"), "{last}: {}", ask(15));
        }
        // Of two columns, of a list, and of nothing it is compared with.
        assert_eq!(ask(&format!("{} = 1", nested(40, one)), "l[1] as a"), "");
        assert_eq!(ask(&format!("{} = 1", nested(40, "case when b > 1 then # end")), "c as a, d as b"), "");
        assert!(ask(&format!("{} = 1", nested(40, "case when b > 1 then # end")), "c as a, c + 1 as b").contains("written out in full for each file"));
        assert_eq!(ask(&format!("{} is null", nested(40, one)), "c as a"), "");
    }

    /// Of a column that each step cleans in the one before. Ten of the first, in
    /// 700 bytes, ended a reader of 8 GiB in 3 s, and eight of the third.
    #[test]
    fn a_column_cleaned_step_by_step_is_said_no_longer_than_there_is_room_for() {
        for (step, most, twenty) in [
            ("case when a > 1 then a else 2 end", 7, 6),
            ("case when a > 1 then a end", 8, 6),
            ("case when a > 1 then a + 1 else a end", 6, 5),
            ("case when a > 9 then a - 1 else a + 1 end", 6, 5),
            ("case when a = 1 then 7 when a = 2 then 8 else a end", 6, 5),
            ("case when a > 1 then abs(a) else a end", 6, 4),
            ("case a when a then 1 else 2 end", 7, 6),
            ("case when a = 0 then null else a end", 7, 6),
            ("coalesce(nullif(a, 3), 4)", 7, 5),
            ("least(a, a)", 15, 12),
        ] {
            let asked = |n: usize, last: &str| said(&withs(n, &format!("select {step} as a, b from PREV"), last).replacen("select value as a, value + 1 as b from range(0, 2)", "select column1 as a, column2 as b from (values (1, 2), (null, null))", 1));
            let list = format!("select count(*) from LAST where a in ({})", (0..20).map(|i| i.to_string()).collect::<Vec<_>>().join(", "));
            for (last, most) in [
                ("select count(*) from LAST where a = 1", most),
                ("select count(*) from LAST where a in (1, 2, 3)", most),
                (&list, twenty),
                ("select a, count(*) from LAST group by a having a = 1", most),
                ("select count(*) from LAST x join range(0, 9) y on x.a = y.value + 1", most),
                ("select count(*) from LAST x, range(0, 9) y where x.a = y.value + 1", most),
            ] {
                assert_eq!(asked(most, last), "", "{step}, {last}");
                assert!(asked(most + 1, last).contains("too large to be planned"), "{step}, {last}");
                assert!(asked(most + 1, last).contains("written out in full for each file") || !step.starts_with("case"), "{step}, {last}: {}", asked(most + 1, last));
            }
            // What only works it out has it once a step.
            for last in ["select sum(a) from LAST", "select a, count(*) from LAST group by a", "select a from LAST order by b limit 5"] {
                assert_eq!(asked(40, last), "", "{step}, {last}");
            }
        }
        // As one `case` of all the rules.
        let rules = |n: usize| (0..n).map(|i| format!("when a = {i} then {}", i / 7)).collect::<Vec<_>>().join(" ");
        assert_eq!(said(&withs(1, &format!("select case {} else a end as a, b from PREV", rules(5_000)), "select count(*) from LAST where a in (1, 2, 3)")), "");
        // The text of a value is said as often as the value.
        let long = |n: usize| said(&withs(4, &format!("select case when a = '{}' then 'x' else a end as a, b from PREV", "y".repeat(n)), "select count(*) from LAST where a = 'x'").replacen("select value as a", "select value::varchar as a", 1));
        assert_eq!(long(1_000), "");
        assert!(long(1_000_000).contains("too large to be planned"));
    }

    /// Each comparison with a select in another writes that one twice.
    #[test]
    fn a_comparison_with_any_or_all_of_a_select_is_counted_as_often_as_it_is_written() {
        let nested = |n: usize, one: &str| said(&format!("select {} as x from range(0, 9)", (0..n).fold("value".to_string(), |of, _| one.replace('#', &of))));
        for one in ["cast(# = any (select value from range(0, 9)) as int)", "cast(# >= all (select value from range(0, 9)) as int)"] {
            assert_eq!(nested(10, one), "");
            assert!(nested(11, one).contains("too large to be planned"), "{one}");
        }
        assert_eq!(nested(12, "cast(# in (select value from range(0, 9)) as int)"), "");
        assert_eq!(said(&format!("select {}", (0..200).map(|i| format!("{i} = any (select value from range(0, 9)) as a{i}")).collect::<Vec<_>>().join(", "))), "");
    }

    /// 22 took 8 s, and a funnel whose steps are each a share of the one before
    /// it, 21 of them.
    #[test]
    fn a_select_of_one_value_is_counted_as_often_as_it_is_gone_over() {
        let funnel = |n: usize, ask: &str| format!("{} {}", withs(n, ask, "").trim_end(), (1..=n).map(|i| format!("select a from t{i}")).collect::<Vec<_>>().join(" union all "));
        for (ask, most) in [("select (select max(a) from PREV) + 1 as a", 22), ("select max(value) as a from range(0, 9) where value = (select max(a) from PREV)", 22), ("select max(value) as a from range(0, 9) where exists (select 1 from PREV where a > 2)", 22), ("select case when (select max(a) from PREV) > 3 then 1 end as a", 22)] {
            let ask = |n: usize| said(&withs(n, ask, "select a from LAST"));
            assert_eq!(ask(most), "");
            assert!(ask(most + 2).contains("gone over twice as often for each that it stands in"), "{}", ask(most + 2));
        }
        let ask = "select count(*) as a, 100.0 * count(*) / (select max(a) from PREV) as p from range(0, 9) where value > 3";
        assert_eq!(said(&funnel(20, ask)), "");
        assert!(said(&funnel(23, ask)).contains("Join the rows it is asked of"));
        // Beside one another, or joined, each is gone over once.
        assert_eq!(said(&format!("select {}", (0..400).map(|i| format!("(select max(value) + {i} from range(0, 9)) as a{i}")).collect::<Vec<_>>().join(", "))), "");
        assert_eq!(said(&funnel(100, "select s.a, 100.0 * s.a / q.a as p from (select count(*) as a from range(0, 9)) s cross join PREV q")), "");
    }

    /// Whether it may be null is asked of what a `coalesce` tests, of a
    /// `nullif` in it by what that is made of, and so five times as often for
    /// each two of them: 9 were planned in 4 s and 10 in 16 s.
    #[test]
    fn whether_it_may_be_null_is_counted_as_often_as_it_is_asked() {
        let asked = |n: usize| said(&format!("select {}a{} as x from (select column1 as a from (values (1), (null)))", "coalesce(nullif(".repeat(n), ", 3), 0)".repeat(n)));
        assert_eq!(asked(9), "");
        assert!(asked(10).contains("too large to be planned"));
    }

    #[test]
    fn what_is_taken_down_is_as_large_as_all_it_stands_for() {
        // By each way the optimizer writes a column out, and through each
        // step it does so under.
        for last in [
            "select count(*) from LAST where a = 1",
            "select count(*) from LAST where b = 1 and a + 1 > 2",
            "select b, count(*) from LAST group by b, a having a > 1",
            "select max(a) from LAST",
            "select min(b), max(a) from LAST",
            "select a from LAST order by a limit 1",
            "select a, count(*) from LAST group by a order by a limit 1",
            "select count(*) from range(0, 9) y join LAST x on x.a = y.value",
            "select count(*) from LAST x left join range(0, 9) y on x.b = y.value and x.a > 2",
            "select count(*) from range(0, 9) where value in (select a from LAST)",
            "select count(*) from LAST where a in (select value from range(0, 9))",
            "select count(*) from LAST x where exists (select 1 from range(0, 9) y where y.value = x.a)",
            "select (select max(value) from range(0, 9) y where y.value = x.a) from LAST x",
            "select count(*) from (select a, row_number() over (partition by b) as n from LAST) where a = 1",
            "select count(*) from (select * from LAST limit 5) where a = 1",
            "select count(*) from (select distinct a from LAST) where a = 1",
            "select count(*) from (select a from LAST union all select value from range(0, 3)) where a = 1",
            "select count(*) from (select a as z from LAST) as s(y) where y = 1",
            "select * from LAST |> where a = 1",
        ] {
            assert_eq!(said(&withs(5, TWICE, last)), "", "{last}");
            let much = said(&withs(40, TWICE, last));
            assert!(much.contains("too large to be planned") && much.contains("written out as what they stand for"), "{last}: {much}");
        }
        assert!(said(&format!("explain {}", withs(40, TWICE, "select max(a) from LAST"))).contains("too large to be planned"));
        // Where that is what may be: sixteen of them under a `where`, and
        // two more under what less is worked out of.
        for (last, most) in [("select count(*) from LAST where a > 5", 16), ("select count(*) from LAST where a > 5 or b = 1", 16), ("select max(a) from LAST", 18), ("select a from LAST order by a limit 3", 18), ("select count(*) from range(0, 9) y join LAST x on x.a = y.value", 16)] {
            assert_eq!(said(&withs(most, TWICE, last)), "", "{last}");
            assert!(said(&withs(most + 2, TWICE, last)).contains("too large to be planned"), "{last}");
        }
        for (step, last, most) in [
            ("select case when b > 0 then a else a + 1 end as a, b from PREV", "select max(a) from LAST", 15),
            ("select case when b > 0 then a else a + 1 end as a, b from PREV", "select count(*) from LAST where a > 5", 14),
            ("select coalesce(nullif(a, 3), b) as a, b from PREV", "select count(*) from LAST where a > 5", 9),
            ("select a + b as a, a - b as b from PREV", "select count(*) from LAST where a > 5", 18),
        ] {
            // Of two columns: of one it is said in full.
            let of = |n: usize| said(&withs(n, step, last).replacen("select value as a, value + 1 as b from range(0, 2)", "select column1 as a, column2 as b from (values (1, 2))", 1));
            assert_eq!(of(most), "", "{step}");
            assert!(of(most + 2).contains("too large to be planned"), "{step}");
        }
        // Forty steps that say a column once more than they must, and what
        // is asked of the last of them takes none of it down.
        for last in [
            "select a from LAST",
            "select sum(a) from LAST",
            "select max(a), sum(a) from LAST",
            "select distinct a from LAST",
            "select a from LAST order by a",
            "select a, count(*) from LAST group by a",
            "select b, max(a) from LAST group by b",
            "select a from LAST where b = 1",
            "select max(b) from LAST",
            "select a from LAST order by b limit 5",
            "select * from (select sum(a) as n from LAST) where n = 1",
            "select a, a + 1, a + 2 from LAST",
        ] {
            assert_eq!(said(&withs(40, TWICE, last)), "", "{last}");
        }
        // As questions are asked: every column of the one before, one more
        // of them, and what is filtered again and again.
        let step = "select *, a + b as c1, case when a > b then a else b end as c2 from PREV where a > 0 and b > 0".replace("select *", "select a, b");
        assert_eq!(said(&withs(60, &step, "select max(c1), count(*) from LAST where c2 > 5 group by a order by 1 limit 5")), "");
        assert_eq!(said(&withs(40, "select [a, a][1] as a, b from PREV", "select a from LAST")), "");
        assert_eq!(said(&withs(8, "select case when a is null then 0 else a end as a, coalesce(b, 0) as b from PREV where a > 1", "select max(a) from LAST where a > 0 and b > 1")), "");
    }

    /// What is worked out for every row is as long as its columns are, as often
    /// as it holds them.
    #[test]
    fn a_text_or_a_list_that_doubles_is_refused_before_it_is_made() {
        for step in ["select a || a as a, b from PREV", "select concat(a, a) as a, b from PREV", "select [a, a] as a, b from PREV", "select array_concat([a], [a]) as a, b from PREV", "select encode(a, 'hex') as a, b from PREV", "select case when b = 1 then a || a else a end as a, b from PREV"] {
            let first = |sql: String| sql.replacen("value as a", "value::varchar as a", 1);
            for ask in ["select a from LAST", "select max(a) from LAST", "select b from LAST where a is null", "select a from LAST order by a limit 1"] {
                assert_eq!(said(&first(withs(10, step, ask))), "", "{step}, {ask}");
                assert!(said(&first(withs(13, step, ask))).contains("that each hold what a column has "), "{step}, {ask}: {}", said(&first(withs(13, step, ask))));
            }
        }
        // Twenty that nothing asks for.
        for step in ["select a || a as a, b from PREV", "select concat(a, a) as a, b from PREV", "select [a, a] as a, b from PREV"] {
            let sql = withs(20, step, "select count(*), max(b) from LAST where b > 0");
            assert_eq!(said(&if step.contains("[") { sql } else { sql.replacen("value as a", "value::varchar as a", 1) }), "", "{step}");
        }
        // A digest is as long whatever it is made of.
        for step in ["select md5(a || a) as a, b from PREV", "select encode(sha256(a || a), 'hex') as a, b from PREV", "select encode(digest(a || a, 'blake3'), 'hex') as a, b from PREV"] {
            assert_eq!(said(&withs(16, step, "select max(a) from LAST").replacen("value as a", "value::varchar as a", 1)), "", "{step}");
        }
        // Forty that hold it once, or a value of their own.
        for step in ["select a + a as a, b from PREV", "select [a, a][1] as a, b from PREV", "select length(a || a)::varchar as a, b from PREV", "select (a || a) = 'x' as c, a, b from PREV", "select a || 'x' as a, b from PREV"] {
            assert_eq!(said(&withs(40, step, "select a from LAST").replacen("value as a", if step.contains("||") { "value::varchar as a" } else { "value as a" }, 1)), "", "{step}");
        }
        assert_eq!(said(&format!("select {} as x from (values (1)) t(a)", vec!["a::varchar"; 1_990].join(" || "))), "");
        // Values that are written are no longer than they are written.
        let written = (0..20_000).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
        for sql in ["select make_array(value, LIST) as x from range(0, 2)", "select count(*) from range(0, 2) where array_has([LIST], value)", "select concat(value, LIST) as x from range(0, 2)"] {
            assert_eq!(said(&sql.replace("LIST", &written)), "", "{sql}");
            assert!(said(&sql.replace("LIST", &["value"; 4_100].join(", "))).contains("that each hold what a column has "), "{sql}");
        }
    }

    /// 128 of them over one row do not end.
    #[test]
    fn what_waits_for_all_that_is_under_it_is_no_deeper_than_a_task_goes() {
        for step in ["select max(a) as a, 1 as b from PREV", "select sum(a) over (order by b) as a, b from PREV"] {
            assert_eq!(said(&withs(119, step, "select a from LAST")), "", "{step}");
            for last in ["select max(a) from LAST where a > (select max(b) from LAST)", "select 1 where 5 in (select max(a) from LAST)", "select max(a) from LAST union all select 1"] {
                assert!(said(&withs(125, step, last)).contains("stand over one another, and 120 may at the most"), "{step}, {last}: {}", said(&withs(125, step, last)));
            }
        }
        assert!(said(&format!("select 1 as a{}", " |> aggregate max(a) as a".repeat(130))).contains("130 aggregates or windows over all rows"));
        assert_eq!(said(&format!("select {} from (select 1 as a) t", (0..400).map(|i| format!("max(a + {i}), sum(max(a) + {i}) over (order by max(a)), count(*) over (partition by max(a) + {i})")).collect::<Vec<_>>().join(", "))), "");
        assert_eq!(said(&withs(200, "select a + 1 as a, count(*) as b from PREV group by a", "select a from LAST")), "");
    }

    #[test]
    fn an_expression_is_no_deeper_than_may_be_once_it_is_written_out() {
        let deep = |n: usize| format!("select a{} as a from PREV", " + 1".repeat(n));
        for (withs_of, n, last, long) in [
            (1, 990, "select max(a) from LAST where a = 1", false),
            (2, 1_990, "select max(a) from LAST where a = 1", true),
            // One select is made of two, though nothing is taken down.
            (2, 1_990, "select sum(a) from LAST", true),
            (2, 990, "select sum(a) from LAST", false),
            (2, 400, "select a from LAST where a = 1", false),
            (30, 100, "select a from LAST", true),
            (30, 20, "select a from LAST where a = 1", false),
        ] {
            let said = said(&withs(withs_of, &deep(n), last));
            assert_eq!(said.contains("too long a chain: once its columns are written out") && said.contains("and 2000 may at the most"), long, "{withs_of} of {n}, {last}: {said}");
            assert_eq!(said.is_empty(), !long, "{withs_of} of {n}, {last}: {said}");
        }
        // Named twice it is left where it is made.
        assert_eq!(said(&withs(2, &deep(1_200).replace(" as a", " as a, a as b"), "select a + a from LAST")), "");
    }

    #[test]
    fn what_is_rewritten_to_say_a_part_again_counts_it_again() {
        let nested = |n: usize, first: &str, one: &dyn Fn(String) -> String| (0..n).fold(first.to_string(), |of, _| one(of));
        let few = "from (select value as a, value = 1 as b, value = 2 as c from range(0, 2))";
        for (one, first) in [
            ("(# between b and c)", "b"),
            ("# between false and true", "b"),
            ("coalesce(#, 1)", "a"),
            ("nvl(#, 1)", "a"),
        ] {
            let of = |n: usize| format!("select {} as x {few}", nested(n, first, &|of| one.replace('#', &of)));
            assert_eq!(said(&of(5)), "", "{one}");
            assert!(said(&of(45)).contains("too large to be planned"), "{one}: {}", said(&of(45)));
        }
        // Of a list that is said of a column, and of no other.
        assert_eq!(said(&format!("select {} as x {few}", nested(45, "b", &|of| format!("({of} in (b, c))")))), "");
        assert!(said(&withs(40, "select cast(a in (b, 1) as int) as a, b from PREV", "select count(*) from LAST where a = 1")).contains("too large to be planned"));
        // The arms of a `case` that says true or false of columns alone.
        let case = |n: usize, when: &str, then: &str| format!("select case {} end as x {few}", (0..n).map(|i| format!("when {} then {then}", when.replace('#', &i.to_string()))).collect::<Vec<_>>().join(" "));
        for (n, when, then, long) in [
            (900, "b", "true", false),
            (3_000, "b", "true", true),
            (3_000, "not c", "false", true),
            (3_000, "b = true", "true", true),
            (3_000, "b", "c", true),
            (3_000, "a = # and b", "true", true),
            (3_000, "b", "'b'", false),
            (3_000, "a = #", "true", false),
            (3_000, "a = # and not a < 5", "true", false),
            (3_000, "a > a + #", "true", false),
            (3_000, "a + # is null", "true", false),
            // Said again and again it is made a column, all of it or none.
            (3_000, "a = 1", "true", true),
            (3_000, "a = 1 or a > 5", "false", true),
            (3_000, "a = 1 or a = #", "true", false),
            (3_000, "a = 1", "7", false),
            (900, "a = 1", "true", false),
        ] {
            assert_eq!(said(&case(n, when, then)).contains("too long a chain"), long, "{n} of {when} then {then}");
        }
        // So it is where a column beside the `case` says each.
        let beside = |n: usize| case(n, "a = #", "true").replacen(" from ", &format!(", {} from ", (0..n).map(|i| format!("a = {i} as c{i}")).collect::<Vec<_>>().join(", ")), 1);
        assert_eq!(said(&beside(500)), "");
        assert!(said(&beside(1_600)).contains("too large to be planned"));
        // One arm that is none once its column is written out hides no other.
        assert!(said(&case(3_000, "b", "true").replace(" end", " when a = 5 then true end")).contains("too long a chain"));
        // It is the longer the more of its columns differ.
        let cases = |n: usize, differ: usize| {
            let arms = |of: usize| (0..900).map(|i| format!("when b{} then true", (i + of) % differ)).collect::<Vec<_>>().join(" ");
            let columns = (0..differ).map(|i| format!("value = {i} as b{i}")).collect::<Vec<_>>().join(", ");
            format!("select {} from (select {columns} from range(0, 2))", (0..n).map(|of| format!("case {} end as x{of}", arms(of))).collect::<Vec<_>>().join(", "))
        };
        for (n, differ, large) in [(2, 900, false), (5, 900, true), (50, 1, false)] {
            assert_eq!(said(&cases(n, differ)).contains("too large to be planned"), large, "{n} of {differ}");
        }
    }

    /// What [`arranged`] says of the plan of `sql`, once it is optimized.
    fn optimized(sql: &str) -> String {
        let sql = sql.to_string();
        let asked = std::thread::Builder::new().stack_size(crate::chains::STACK_BYTES).spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let ctx = SessionContext::new();
            let plan = runtime.block_on(ctx.sql(&sql)).unwrap_or_else(|err| panic!("{}: {err}", &sql[..200.min(sql.len())]));
            arranged(&ctx.state().optimize(plan.logical_plan()).unwrap(), Room::of_seconds(crate::chains::PLANNING_SECONDS)).err().map(|err| err.to_string()).unwrap_or_default()
        });
        asked.unwrap().join().unwrap()
    }

    /// `CHAIN` in `sql` is a sum of `n` columns and `+1` is `n` ones.
    fn long(sql: &str, n: usize) -> String {
        sql.replace("CHAIN", &vec!["a + b"; n / 2].join(" + ")).replace("+1", &" + 1".repeat(n))
    }

    /// Selects that each name a column of the one under them once are made one,
    /// and a cast of what is compared, upon another, is asked for its type three
    /// times as often for each. One that names it twice is a step of its own. And
    /// of what names no column all is worked out when it is planned.
    #[test]
    fn a_cast_of_a_cast_is_counted_through_the_selects_it_is_made_in() {
        const IN: &str = "cast(cast(a as varchar) in ('1', '2') as int)";
        let last = ["select a from LAST order by a limit 3", "select a from LAST order by b, a limit 3", "select max(a) from LAST", "select count(distinct a) from LAST where a is not null"];
        for (step, most) in [
            (IN, 11),
            ("cast(cast(a as varchar) ~ '^(1|2)' as int)", 11),
            ("cast(cast(a as varchar) !~ '1|2' as int)", 11),
            ("cast(a = 1 as int)", 17),
            ("cast(a as int) + 1", 11),
            // A cast to the type there is already is none.
            ("cast(a as double) / 1000.0", 0),
            ("cast(a as varchar) || 'x'", 0),
            // Said so it is asked no more often than it is named.
            ("case when cast(a as varchar) in ('1', '2') then 1 else 0 end", 0),
        ] {
            let step = format!("select {step} as a, b from PREV");
            for last in last {
                let ask = |n: usize| optimized(&withs(n, &step, last));
                match most {
                    0 => assert_eq!(ask(60), "", "{step}: {last}"),
                    _ => {
                        assert_eq!(ask(most), "", "{step}: {last}");
                        assert!(ask(most + 1).contains("with a `cast` of what is compared, upon another"), "{step}: {last}: {}", ask(most + 1));
                    }
                }
            }
        }
        // Named twice it is a column of a step of its own.
        assert_eq!(optimized(&withs(40, &format!("select {IN} as a, a + b as b from PREV"), "select a, b from LAST order by a limit 3")), "");

        let value = |n: usize| said(&withs(n, &format!("select {IN} as a, b from PREV"), "select a from LAST where a = 1 or false limit 1").replacen("select value as a, value + 1 as b from range(0, 2)", "select 1 as a, 2 as b", 1));
        assert_eq!(value(14), "");
        assert!(value(15).contains("too large to be planned"), "{}", value(15));
    }

    #[test]
    fn a_case_in_a_case_is_counted_as_often_as_it_is_made() {
        let nested = |n: usize, one: &str, last: &str| (0..n).rev().fold(last.to_string(), |of, i| one.replace('@', &i.to_string()).replace('#', &of));
        let few = "from (select value as a, value = 1 as b from range(0, 2))";
        let many = format!("from (select {}, value as z from range(0, 2))", (0..60).map(|i| format!("nullif(value, {i}) as c{i}")).collect::<Vec<_>>().join(", "));
        for (one, from, last, large) in [
            ("coalesce(c@, #)", &many[..], "z", true),
            ("case when c@ > 5 then c@ + 1 else # end", &many, "z", true),
            ("case when c@ > 5 then c@ + 1 when c@ < 3 then # end", &many, "z", true),
            ("case c@ when 5 then 1 when 6 then c@ else # end", &many, "z", true),
            // Of one column or two there is nothing to number.
            ("case when a = @ then 'k@' else # end", few, "'z'", false),
            ("case when a = @ and b then a + @ else # end", few, "a", false),
            ("coalesce(nullif(a, @), #)", few, "a", false),
        ] {
            for ask in ["select # as x", "select count(*) as n, # as x"] {
                let sql = |n: usize| format!("{} {from}{}", ask.replace('#', &nested(n, one, last)), if ask.contains("count") { " group by 2" } else { "" });
                assert_eq!(optimized(&sql(16)), "", "{one}");
                assert_eq!(optimized(&sql(40)).contains("with a `case` in another made twice"), large, "{one}: {}", optimized(&sql(40)));
            }
        }
        // Each is the first of the next, and so has the first of the columns.
        let first = (1..30).fold("c0".to_string(), |of, i| format!("case when c{i} > 5 then c{i} else {of} end"));
        assert_eq!(optimized(&format!("select {first} as x {many}")), "");
        // Beside one another they are what they are.
        assert_eq!(optimized(&format!("select {} {many}", (0..2_000).map(|i| format!("coalesce(c{}, case when z = {i} then c{} else 0 end) as x{i}", i % 50, i % 40)).collect::<Vec<_>>().join(", "))), "");
    }

    /// 190 of them, with one column beside it that is one more, took 24 s of a
    /// table whose rows are read in parts.
    #[test]
    fn a_long_key_is_refused_beside_columns_that_are_one_and_one_more() {
        let sums: [fn(usize) -> String; 3] = [|n| vec!["a"; n].join(" + "), |n| format!("a{}", " + 1".repeat(n)), |n| (0..n).map(|i| format!("a * {i}")).collect::<Vec<_>>().join(" + ")];
        for of in ["value as a, value + 1 as b", "value as a, value as b", "value as a, value as b, value + 1 as c", "value as a, value + 1 as b, value * 3 as c, value * 5 as d"] {
            for ask in ["select OF from range(0, 9) order by KEY limit 1", "select OF from range(0, 9) order by KEY desc", "select * from (select OF from range(0, 9)) order by b desc, KEY", "select *, row_number() over (partition by KEY) as r from (select OF from range(0, 9))", "select *, row_number() over (order by KEY) as r from (select OF from range(0, 9))"] {
                for (at, sum) in sums.into_iter().enumerate() {
                    let ask = |n: usize| optimized(&ask.replace("OF", of).replace("KEY", &if ask.contains("from (") { sum(n) } else { sum(n).replace('a', "value") }));
                    // Those that are said are made columns, where more than one asks for them.
                    assert_eq!(ask(110), "", "{of}, {at}");
                    assert!(ask(190).contains("gone through again for each of its operators"), "{of}, {at}: {}", ask(190));
                }
            }
        }
        // What the rows stand in the order of is taken through what is asked of
        // them: 400 of these took 10 s and 15 s.
        for (over, few, many) in [
            ("select * from (select *, row_number() over (order by KEY) as r from range(0, 9)) where r = 1", 330, 420),
            ("select * from (select *, row_number() over (partition by KEY order by value desc) as r from range(0, 9)) where r = 1", 330, 420),
            ("select value + 1 as a, r from (select *, row_number() over (order by KEY) as r from range(0, 9))", 400, 560),
            ("select t.r, u.value from (select *, row_number() over (order by KEY) as r from range(0, 9)) t join range(0, 9) u on t.value = u.value", 330, 480),
            ("select value + 1 as a from (select value from range(0, 9) order by KEY limit 5) where value = 3", 330, 450),
        ] {
            let ask = |n: usize| optimized(&over.replace("KEY", &vec!["value"; n].join(" + ")));
            assert_eq!(ask(few), "", "{over}");
            assert!(ask(many).contains("gone through again for each of its operators"), "{over}: {}", ask(many));
        }
        // Beside any other it is looked for among them, and alone it is not.
        for ask in ["select KEY as k, value % 3 as a from range(0, 9)", "select KEY as k, 1 as b from range(0, 9) order by b", "with b as (select KEY as k, value % 3 as a from range(0, 9)) select a from b order by k, a", "select KEY as k, value % 3 as a, count(*) as n from range(0, 9) group by 1, 2"] {
            let ask = |n: usize| optimized(&ask.replace("KEY", &vec!["value"; n].join(" + ")));
            assert_eq!(ask(600), "", "{}", ask(600));
            assert!(ask(1_300).contains("gone through again for each of its operators"), "{}", ask(1_300));
        }
        for ask in ["select KEY as k from range(0, 9)", "select KEY as k, count(*) as n from range(0, 9) group by 1"] {
            assert_eq!(optimized(&ask.replace("KEY", &vec!["value"; 1_300].join(" + "))), "", "{ask}");
        }
        // Held equal to a value, or beside what is.
        for (ask, few, many) in [
            ("select value % 3 as a from range(0, 9) where KEY = 7", 700, 1_200),
            ("select KEY as k, value % 3 as a from range(0, 9) where value % 5 = 2", 500, 900),
            ("select KEY as k from range(0, 9) where value % 5 = 2", 600, 1_000),
            ("select KEY as k, value % 3 as a from (select value, random() as r from range(0, 9)) where r = 0.5", 500, 900),
            ("select KEY as k, value % 3 as a from range(0, 9) where KEY = 7", 500, 800),
        ] {
            let ask = |n: usize| optimized(&ask.replace("KEY", &vec!["value"; n].join(" + ")));
            assert_eq!(ask(few), "", "{}", ask(few));
            assert!(ask(many).contains("gone through again for each of its operators"), "{}", ask(many));
        }
        // A value that it is held equal to is counted as often as it stands in it.
        let ask = |value: &str| optimized(&format!("select k, a from (select concat(value, 'z'){} as k, value % 3 as a from range(0, 9)) where k = '{value}' order by k, a", (0..380).map(|i| format!(" || '{}'", i % 10)).collect::<String>()));
        assert_eq!(ask("no"), "");
        assert!(ask("3").contains("gone through again for each of its operators"), "{}", ask("3"));
        // As a filter, or with nothing beside it that is equal, it is what it is.
        for ask in ["select value as a, value + 1 as b from range(0, 9) where KEY > 7 limit 1", "select value as a from range(0, 9) order by KEY limit 1", "select value as a, value + 1 as b, count(*) as n from range(0, 9) group by value, KEY"] {
            assert_eq!(optimized(&ask.replace("KEY", &vec!["value"; 600].join(" + "))), "", "{ask}");
        }
    }

    /// One column that is made stands in another that is, and none that is carried
    /// on is beside them: an attribute and a `coalesce` of it, which the optimizer
    /// makes columns of where a key names both often. 1,300 conditions of them took
    /// minutes.
    #[tokio::test]
    async fn a_long_key_is_refused_beside_columns_of_which_one_stands_in_another() {
        use arrow::array::{ArrayRef, RecordBatch, StringArray, StructArray};
        use arrow::datatypes::{DataType, Field, Fields};
        let of = Fields::from(vec![Field::new("m", DataType::Utf8, true), Field::new("n", DataType::Utf8, true)]);
        let text = || Arc::new(StringArray::from(vec![Some("x"), None])) as ArrayRef;
        let rows = RecordBatch::try_from_iter([("s", Arc::new(StructArray::new(of, vec![text(), text()], None)) as ArrayRef)]).unwrap();
        let ctx = SessionContext::new();
        ctx.register_batch("t", rows).unwrap();
        let ask = async |of: &[&str], n: usize| {
            let key: Vec<String> = (0..n).map(|i| format!("concat({}, '{i}')", of[i % of.len()])).collect();
            let plan = ctx.sql(&format!("select {} as k, count(*) as n from t group by 1", key.join(" || "))).await.unwrap();
            let plan = ctx.state().optimize(plan.logical_plan()).unwrap();
            (arranged(&plan, Room::of_seconds(crate::chains::PLANNING_SECONDS)).err().map(|err| err.to_string()).unwrap_or_default(), plan)
        };
        let both = ["s['m']", "coalesce(s['m'], '')"];
        let (few, plan) = ask(&both, 40).await;
        assert_eq!(few, "", "{plan}");
        let (many, plan) = ask(&both, 200).await;
        assert!(many.contains("gone through again for each of its operators"), "{many}{plan}");
        // A condition and a key on the same: each attribute is taken out for either.
        let twice = async |n: usize| {
            let key = (0..n).map(|i| format!("coalesce(m['k{i}'], '')")).collect::<Vec<_>>().join(" || ");
            let plan = ctx.sql(&format!("select b from (select {key} as k, b from u) where k > 'x' order by k, b")).await.unwrap();
            let plan = ctx.state().optimize(plan.logical_plan()).unwrap();
            (arranged(&plan, Room::of_seconds(crate::chains::PLANNING_SECONDS)).err().map(|err| err.to_string()).unwrap_or_default(), plan)
        };
        ctx.sql("create table u as select map(['k0'], ['v']) as m, 'b' as b").await.unwrap().collect().await.unwrap();
        let (few, plan) = twice(60).await;
        assert_eq!(few, "", "{plan}");
        let (many, plan) = twice(256).await;
        assert!(many.contains("gone through again for each of its operators"), "{many}{plan}");
        // A window over rows of which one more is held equal to a value.
        let window = async |n: usize, held: &str| {
            let key = (0..n).map(|i| format!("coalesce(m['k{i}'], '')")).collect::<Vec<_>>().join(" || ");
            let plan = ctx.sql(&format!("select b, row_number() over (partition by {key} order by b) as r from u where m['z'] {held} 'x'")).await.unwrap();
            let plan = ctx.state().optimize(plan.logical_plan()).unwrap();
            (arranged(&plan, Room::of_seconds(crate::chains::PLANNING_SECONDS)).err().map(|err| err.to_string()).unwrap_or_default(), plan)
        };
        for (n, held, passes) in [(50, "=", true), (120, "=", false), (120, ">", true)] {
            let (said, plan) = window(n, held).await;
            assert_eq!(said.is_empty(), passes, "{n} {held}: {said}{plan}");
        }
        // Neither is made of the other.
        let (many, plan) = ask(&["s['m']", "coalesce(s['n'], '')"], 200).await;
        assert_eq!(many, "", "{plan}");
    }

    #[test]
    fn a_list_that_rows_are_filtered_by_is_no_longer_than_is_looked_through() {
        let list = |n: usize| (0..n).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
        for (ask, few, many) in [
            ("select count(*) from range(0, 9) where value in (LIST)", 32_000, 40_000),
            ("select count(*) from range(0, 9) where value > 3 and value = any(make_array(LIST))", 32_000, 40_000),
            ("select count(*) from (select max(value) as a from range(0, 9)) where a in (LIST)", 22_000, 28_000),
        ] {
            assert_eq!(optimized(&ask.replace("LIST", &list(few))), "", "{ask}");
            assert!(optimized(&ask.replace("LIST", &list(many))).contains("with each value of an `in (...)` looked for"), "{ask}: {}", optimized(&ask.replace("LIST", &list(many))));
        }
        // None is looked for of these.
        for ask in ["select count(*) from range(0, 9) where value not in (LIST)", "select value in (LIST) as x from range(0, 9)", "select count(*) from range(0, 9) where value in (LIST) or value > 100000", "select count(*) from range(0, 9) where value in (select * from (values (LIST)))"] {
            let list = if ask.contains("values") { list(60_000).replace(", ", "), (") } else { list(60_000) };
            assert_eq!(optimized(&ask.replace("LIST", &list)), "", "{ask}");
        }
    }

    /// Each key that rows are sorted, parted or joined by is looked for among the
    /// others. A thousand that a window parts them by took more than 20 s.
    #[test]
    fn rows_are_sorted_parted_and_joined_by_no_more_keys_than_there_is_time_for() {
        for (ask, by, passes, not) in [
            ("select value from range(0, 9) order by KEYS limit 5", "power(value, #)", 4_950, 5_100),
            ("select value from range(0, 9) order by KEYS", "value + #", 5_500, 5_700),
            ("select row_number() over (partition by KEYS order by value) as n from range(0, 9)", "value + #", 600, 700),
            ("select row_number() over (partition by KEYS) as n from range(0, 9)", "abs(value - #)", 600, 700),
            ("select row_number() over (order by KEYS) as n from range(0, 9)", "value + #", 3_900, 4_100),
            ("select count(*) from range(0, 9) x join range(0, 9) y on KEYS", "x.value + # = y.value + #", 900, 1_400),
        ] {
            let asked = |n: usize| optimized(&ask.replace("KEYS", &(0..n).map(|i| by.replace('#', &i.to_string())).collect::<Vec<_>>().join(if by.contains(" = ") { " and " } else { ", " })));
            assert_eq!(asked(passes), "", "{ask}, {passes}");
            assert!(asked(not).contains("looked for among all the others"), "{ask}, {not}: {}", asked(not));
        }
    }

    #[test]
    fn a_long_key_is_refused_where_its_columns_are_known_to_be_equal_or_in_order() {
        // Rows as a table has them, of whose columns nothing is known.
        let plain = "(select column1 as a, column2 as b, column3 as c from (values (1, 2, 3), (2, 3, 4)))";
        let keys = [
            ("select * from FROM order by CHAIN limit 5", 165),
            ("select a, b, c, sum(a) over (partition by CHAIN) as n from FROM", 165),
            ("select a, b, c, sum(a) over (order by CHAIN) as n from FROM", 180),
            ("select array_agg(a order by CHAIN), max(c) from FROM", 165),
            ("select max(c) from FROM group by CHAIN", 330),
            ("select distinct on (CHAIN) a, b, c from FROM", 330),
            ("select CHAIN as x, a from FROM", 1_100),
            ("select count(*), max(a) from FROM join range(0, 9) y on y.value = CHAIN", 1_100),
        ];
        // One column is another and one more, two are one, one has one
        // value, and two are each in an order.
        let known = [
            "(select a, a + 1 as b, c from PLAIN)",
            "(select x.a, y.a as b, x.c from PLAIN x join PLAIN y on x.a = y.a)",
            "(select * from PLAIN where a = 7)",
            "(select b, row_number() over (order by b) as a, c from PLAIN)",
        ];
        for (sql, many) in keys {
            // As many as 1.0.1 answered before it ended.
            assert_eq!(optimized(&long(&sql.replace("FROM", plain), 680)), "", "{sql}");
            for known in known {
                let from = known.replace("PLAIN", plain);
                assert_eq!(optimized(&long(&sql.replace("FROM", &from), 120)), "", "{sql} from {known}");
                let much = optimized(&long(&sql.replace("FROM", &from), many));
                assert!(much.contains("too large to be planned") && much.contains("sorted, grouped or matched by"), "{sql} from {known}: {much}");
            }
        }
        // One key after another, though nothing is known of any column.
        for (sql, few, many) in [
            ("select * from FROM order by b, a+1", 250, 400),
            ("select * from FROM order by b, a+1, c", 200, 350),
            ("select a, b, c, sum(a) over (order by b, a+1) as n from FROM", 200, 400),
            ("select a, b, c, sum(a) over (partition by b order by a+1) as n from FROM", 200, 400),
            ("select a, b, c, sum(a) over (partition by b, a+1) as n from FROM", 130, 230),
            ("select array_agg(a order by b, a+1), max(c) from FROM", 250, 400),
        ] {
            let sql = sql.replace("FROM", plain);
            assert_eq!(optimized(&long(&sql, few)), "", "{sql}");
            assert!(optimized(&long(&sql, many)).contains("too large to be planned"), "{sql}");
        }
        // The first is not, nor one that rows are only grouped by.
        for sql in ["select * from FROM order by a+1, b", "select a, b, c, sum(a) over (partition by a+1, b order by c) as n from FROM", "select max(c) from FROM group by b, a+1", "select distinct on (b, a+1) a, b, c from FROM"] {
            assert_eq!(optimized(&long(&sql.replace("FROM", plain), 680)), "", "{sql}");
        }
        // A cast is more than a part: without them the last is taken.
        let sum = |n: usize, cast: &str| optimized(&format!("select * from {plain} order by b, a{}", (0..n).map(|i| format!(" + (b + {i}){cast}")).collect::<String>()));
        assert_eq!((sum(170, "::double"), sum(220, "")), Default::default());
        assert!(sum(220, "::double").contains("too large to be planned"));
        // What is known of a column nothing asks for, or of one that is not
        // among those of the key, makes nothing of it longer.
        for unknown in ["(select a, b, 1 as c from (select a, b, b + 1 as d from PLAIN))", "(select * from PLAIN where c = 7)", "(select a, b, c from PLAIN union all select b, a, b as c from PLAIN)", "(select * from PLAIN order by a)", "(select x.a, x.b, x.c from PLAIN x join PLAIN y on x.a = y.a)"] {
            for (sql, _) in [keys[0], keys[5]] {
                assert_eq!(optimized(&long(&sql.replace("FROM", &unknown.replace("PLAIN", plain)), 360)), "", "{sql} from {unknown}");
            }
        }
        // What the optimizer makes a column of, since it is said twice; and
        // a column that is such an expression, with those it is made of.
        let from = |sql: &str, n: usize| optimized(&long(&sql.replace("PLAIN", plain), n));
        let texts = |n: usize| from(&format!("select a from PLAIN order by {}", vec!["cast(a as varchar)"; n].join(" || ")), 1);
        assert_eq!(texts(90), "");
        assert!(texts(200).contains("too large to be planned"));
        // One beside the key is enough, and what is asked of it is no matter.
        for beside in ["a + 1 as d", "b as d"] {
            let sql = format!("select * from (select *, {beside} from PLAIN) order by CHAIN");
            assert_eq!(from(&sql, 120), "", "{beside}");
            assert!(from(&sql, 230).contains("too large to be planned"), "{beside}");
        }
        for sql in ["select x, a, b from (select CHAIN as x, a, b from PLAIN) order by x", "select x, a, b from (select CHAIN as x, a, b from PLAIN) order by x + 5"] {
            assert_eq!(from(sql, 120), "", "{sql}");
            assert!(from(sql, 230).contains("too large to be planned"), "{sql}");
        }
        // A `case` is what it is by now, and made no chain of.
        let whens = (0..900).map(|i| format!("when a + {i} = b then true")).collect::<Vec<_>>().join(" ");
        assert_eq!(from(&format!("select case {whens} when a = 1 then a < b end as x, a, b from (select a, a + 1 as b from PLAIN)"), 1), "");
        // Without them it is one column, as the refusal says.
        assert_eq!(from("select x from (select CHAIN as x from PLAIN) order by x", 680), "");
        // In a subquery, and in a question whose plan is asked for.
        assert!(from("select (select max(x) from (select a as x from (select a, b, a + 1 as c from PLAIN) group by a, c, CHAIN))", 300).contains("too large to be planned"));
        assert!(from("explain select a from (select a, b, a + 1 as c from PLAIN) group by a, c, CHAIN", 300).contains("too large to be planned"));
    }

    #[test]
    fn a_filter_is_counted_for_every_branch_it_is_taken_into() {
        let branches = |n: usize, last: &str| withs(n, "select a, b from PREV union all select a, b from PREV", last);
        let list = (0..40_000).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
        let ands = (0..60).map(|i| format!("a <> {i}")).collect::<Vec<_>>().join(" and ");
        for (filter, few, many) in [(format!("a in ({list})"), 1, 5), (ands, 12, 15), ("a = 1".to_string(), 10, 18)] {
            let last = format!("select count(*) from LAST where {filter}");
            assert_eq!(said(&branches(few, &last)), "", "{}", &filter[..5]);
            assert!(said(&branches(many, &last)).contains("too large to be planned"), "{}", &filter[..5]);
        }
        // A list is as long as a question may be.
        assert_eq!(said(&withs(1, "select a, b from PREV", &format!("select count(*) from LAST where a in ({list}, {list}, {list})"))), "");
    }

    #[test]
    fn the_columns_of_joins_and_unions_are_counted_with_each() {
        let wide = |n: usize| format!("with w as (select {}) ", (0..n).map(|i| format!("{i} as c{i}")).collect::<Vec<_>>().join(", "));
        let joins = |n: usize| (1..n).map(|i| format!(" join w t{i} on t{i}.c0 = t0.c0")).collect::<String>();
        assert_eq!(said(&format!("{} select * from w t0 {}", wide(200), joins(12))), "");
        assert_eq!(said(&format!("{} select count(*) from w t0 {}", wide(200), joins(60))), "");
        assert!(said(&format!("{} select * from w t0 {}", wide(200), joins(60))).contains("too large to be planned"));
        assert_eq!(said(&format!("{} {}", wide(1_000), vec!["select * from w"; 20].join(" union all "))), "");
        assert!(said(&format!("{} {}", wide(1_000), vec!["select * from w"; 200].join(" union all "))).contains("too large to be planned"));
    }

    /// `a` after `steps` steps of one that adds one to what is over one.
    fn cleaned(steps: usize, schema: &Schema) -> Arc<dyn PhysicalExpr> {
        let number = |n: i64| lit(n);
        (0..steps).fold(col("a", schema).unwrap(), |a, _| {
            let more: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(a.clone(), Operator::Plus, number(1)));
            case(None, vec![(Arc::new(BinaryExpr::new(a.clone(), Operator::Gt, number(1))), more)], Some(a)).unwrap()
        })
    }

    fn of_two(left: Arc<dyn PhysicalExpr>, op: Operator, right: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(left, op, right))
    }

    /// Which rows of `rows` a filter keeps.
    fn kept(asked: &Arc<dyn PhysicalExpr>, rows: &RecordBatch) -> Vec<Option<bool>> {
        asked.evaluate(rows).unwrap().into_array(rows.num_rows()).unwrap().as_boolean().iter().collect()
    }

    /// What a filter compares is said in a few words where it is long, and only
    /// that: every other comparison beside it is left as it was, however many
    /// there are, and the same rows are kept.
    #[test]
    fn what_a_filter_compares_is_said_in_a_few_words_where_it_is_long() {
        let schema = Schema::new(vec![Field::new("a", DataType::Int64, true), Field::new("b", DataType::Int64, true)]);
        let rows = RecordBatch::try_new(Arc::new(schema.clone()), vec![Arc::new(Int64Array::from(vec![Some(0), Some(1), Some(2), Some(9), None])) as ArrayRef, Arc::new(Int64Array::from(vec![3, 4, 5, 6, 7]))]).unwrap();
        let (a, b) = (|steps| cleaned(steps, &schema), || col("b", &schema).unwrap());
        let said = |asked: &Arc<dyn PhysicalExpr>| format!("{asked:?}").len();

        // As they are said, and without a word more than they were: a filter
        // of six hundred comparisons, and one of a few steps.
        let many = (0..600).fold(of_two(b(), Operator::Gt, lit(4i64)), |asked, n| of_two(asked, Operator::And, of_two(b(), Operator::NotEq, lit(100 + n as i64))));
        for asked in [many.clone(), of_two(a(3), Operator::Eq, lit(6i64)), b()] {
            assert!(shorter(&asked, &equal_to(&asked)).unwrap().is_none(), "{asked}");
        }

        // Seven steps are millions of letters: each is the one before it six
        // times over.
        let long = of_two(a(7), Operator::Eq, lit(9i64));
        assert!(said(&long) > 1_000_000, "{}", said(&long));
        let within: Vec<Arc<dyn PhysicalExpr>> = vec![
            long.clone(),
            of_two(lit(9i64), Operator::Eq, a(7)),
            of_two(of_two(b(), Operator::Gt, lit(4i64)), Operator::And, long.clone()),
            of_two(long.clone(), Operator::Or, of_two(b(), Operator::Gt, lit(6i64))),
            Arc::new(InListExpr::try_new(a(7), vec![lit(9i64), lit(16i64)], false, &schema).unwrap()),
            case(None, vec![(of_two(b(), Operator::Gt, lit(4i64)), long.clone())], Some(lit(false))).unwrap(),
        ];
        for asked in &within {
            let told = shorter(asked, &equal_to(asked)).unwrap().unwrap_or_else(|| panic!("as long as it was: {asked}"));
            assert!(said(&told) < 4_000, "{}", said(&told));
            assert_eq!(kept(&told, &rows), kept(asked, &rows), "{asked}");
            assert_eq!(told.to_string(), asked.to_string());
            assert!(shorter(&told, &equal_to(&told)).unwrap().is_none(), "said twice: {told:?}");
        }
        assert_eq!(kept(&long, &rows), [Some(false), Some(false), Some(true), Some(false), None]);

        // Beside six hundred others only the long one is, before them or after.
        for asked in [of_two(many.clone(), Operator::And, long.clone()), of_two(long.clone(), Operator::And, many.clone())] {
            let told = shorter(&asked, &equal_to(&asked)).unwrap().unwrap();
            let told = told.downcast_ref::<BinaryExpr>().unwrap();
            let (short, others) = if format!("{:?}", told.left()).contains("there is use in saying") { (told.left(), told.right()) } else { (told.right(), told.left()) };
            assert!(said(short) < 1_000);
            assert_eq!(others, &many);
        }
    }

    /// What is said shortly is what it was in all else: two of the same are
    /// equal and of one hash, and two of others are not; its columns are put
    /// where a file has them; and what a sort asks for as it goes is asked of
    /// it.
    #[test]
    fn what_is_said_shortly_is_what_it_was() {
        use datafusion::physical_expr::utils::collect_columns;
        use datafusion::physical_expr_adapter::{DefaultPhysicalExprAdapterFactory, PhysicalExprAdapterFactory};
        let table = Arc::new(Schema::new(vec![Field::new("late", DataType::Int64, true), Field::new("a", DataType::Int64, true)]));
        let told = |steps: usize| whole(&cleaned(steps, &table)).unwrap().unwrap();
        let hash = |of: &Arc<dyn PhysicalExpr>| {
            let mut state = std::hash::DefaultHasher::new();
            of.hash(&mut state);
            state.finish()
        };
        assert_eq!(&told(7), &told(7));
        assert_eq!(hash(&told(7)), hash(&told(7)));
        assert_ne!(&told(7), &told(8));
        assert_ne!(&told(7), &cleaned(7, &table));
        assert_eq!((told(7).data_type(&table).unwrap(), told(7).nullable(&table).unwrap()), (DataType::Int64, true));
        assert_eq!(collect_columns(&told(7)), collect_columns(&cleaned(7, &table)));

        // A file written before the table had `late`, whose `a` is the second
        // of its own columns and a narrower number.
        let file = Arc::new(Schema::new(vec![Field::new("other", DataType::Int64, true), Field::new("a", DataType::Int32, true)]));
        let file_first = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let numbers = [0i64, 1, 2, 9];
        for (schema, columns) in [
            (file, vec![Arc::new(Int64Array::from(vec![5; 4])) as ArrayRef, Arc::new(datafusion::arrow::array::Int32Array::from(numbers.map(|n| n as i32).to_vec()))]),
            (file_first, vec![Arc::new(Int64Array::from(numbers.to_vec())) as ArrayRef]),
        ] {
            let rows = RecordBatch::try_new(schema.clone(), columns).unwrap();
            let put = DefaultPhysicalExprAdapterFactory.create(table.clone(), schema).unwrap().rewrite(told(7)).unwrap();
            assert!(put.is::<Whole>() && format!("{put:?}").len() < 100, "{put:?}");
            assert_eq!(put.evaluate(&rows).unwrap().into_array(4).unwrap().as_primitive::<datafusion::arrow::datatypes::Int64Type>().values(), &[0, 1, 9, 16]);
        }

        // A sort of a few rows says which are still asked for once it has
        // some, by the columns it was made of.
        let (a, late) = (cleaned(7, &table), col("late", &table).unwrap());
        let sort = Arc::new(DynamicFilterPhysicalExpr::new(vec![a.clone(), late.clone()], lit(true)));
        let asked: Arc<dyn PhysicalExpr> = sort.clone();
        let scan = shorter(&asked, &equal_to(&asked)).unwrap().unwrap();
        sort.update(of_two(of_two(a, Operator::Lt, lit(9i64)), Operator::And, of_two(late, Operator::Gt, lit(1i64)))).unwrap();
        let now = scan.downcast_ref::<DynamicFilterPhysicalExpr>().unwrap().current().unwrap();
        assert!(format!("{now:?}").len() < 2_000);
        let rows = RecordBatch::try_new(table.clone(), vec![Arc::new(Int64Array::from(vec![2, 1, 2, 2])) as ArrayRef, Arc::new(Int64Array::from(numbers.to_vec()))]).unwrap();
        assert_eq!(kept(&scan, &rows), [true, false, false, false].map(Some));
        assert_eq!(kept(&scan, &rows), kept(&asked, &rows));
    }

    /// The rules are DataFusion's own, all of them and in their order, with the
    /// two that ask something of scans said so, and then the reader's. A version
    /// that has other rules is to be looked at before it is taken: one more that
    /// puts something into a scan is one more to be said so.
    #[test]
    fn the_rules_are_the_planners_own_and_two_are_said_so() {
        let engine = crate::Engine::with_catalog(&[], &crate::Options::default(), None).unwrap();
        let state = engine.ctx.state();
        let own = datafusion::physical_optimizer::optimizer::PhysicalOptimizer::new().rules;
        let names: Vec<&str> = own.iter().map(|rule| rule.name()).collect();
        let known = [
            "OutputRequirements",
            "aggregate_statistics",
            "EliminateConstantJoin",
            "join_selection",
            "LimitedDistinctAggregation",
            "FilterPushdown",
            "WindowTopN",
            "EnsureRequirements",
            "CombinePartialFinalAggregate",
            "OptimizeAggregateOrder",
            "ProjectionPushdown",
            "OutputRequirements",
            "LimitAggregation",
            "LimitPushPastWindows",
            "HashJoinBuffering",
            "LimitPushdown",
            "TopKRepartition",
            "ProjectionPushdown",
            "PushdownSort",
            "EnsureCooperative",
            "FilterPushdown(Post)",
        ];
        assert_eq!(names, known);
        let ours: Vec<&str> = state.physical_optimizers().iter().map(|rule| rule.name()).collect();
        assert_eq!(ours[..names.len()], names);
        // As each says itself: the two have the planner's own within, and so has
        // one that is looked at ([`crate::unbroken`]).
        let said: Vec<String> = state.physical_optimizers().iter().map(|rule| format!("{rule:?}")).collect();
        for (rule, said) in own.iter().zip(&said) {
            let rule = match rule.name() {
                name if name.starts_with("FilterPushdown") => format!("SaidShort({rule:?})"),
                "ProjectionPushdown" => format!("Unbroken({rule:?})"),
                _ => format!("{rule:?}"),
            };
            assert_eq!(said, &rule);
        }
        assert_eq!(said.iter().filter(|said| said.contains("SaidShort")).count(), 2, "{said:?}");

        // A rule with an `optimize_with_context` of its own is asked by that.
        #[derive(Debug)]
        struct Asked;
        impl PhysicalOptimizerRule for Asked {
            fn name(&self) -> &str {
                "FilterPushdown"
            }
            fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
                Ok(plan)
            }
            fn optimize_with_context(&self, _plan: Arc<dyn ExecutionPlan>, _context: &dyn PhysicalOptimizerContext) -> Result<Arc<dyn ExecutionPlan>> {
                datafusion::common::plan_err!("asked with what the planner knows")
            }
            fn schema_check(&self) -> bool {
                false
            }
        }
        let asked = SaidShort::of(vec![Arc::new(Asked)]);
        let plan: Arc<dyn ExecutionPlan> = Arc::new(datafusion::physical_plan::empty::EmptyExec::new(Arc::new(Schema::empty())));
        let config = ConfigOptions::default();
        let err = asked[0].optimize_with_context(plan.clone(), &datafusion::physical_optimizer::ConfigOnlyContext::new(&config)).unwrap_err();
        assert!(err.to_string().contains("asked with what the planner knows"), "{err}");
        assert!(Arc::ptr_eq(&asked[0].optimize(plan.clone(), &config).unwrap(), &plan) && !asked[0].schema_check());
    }

    /// Every way a column of many steps comes into a scan's filter, those that
    /// no condition says among them: what the scan of a table's files is asked
    /// is short, before it runs and when a sort of a few rows, or a `min` or a
    /// `max`, has said what it still asks for; and each is answered as it is
    /// where nothing is said shortly. A plain filter is left as it was.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_scan_is_asked_is_short_whatever_asks_it() {
        use crate::short::tests::{made, put_as, records};
        use siglake::{batch::Shape, parquet_out::ParquetOptions};
        fn longest(plan: &Arc<dyn ExecutionPlan>) -> usize {
            let here = plan.downcast_ref::<DataSourceExec>().and_then(crate::named::parquet).and_then(|(_, source)| source.filter()).map_or(0, |asked| format!("{asked:?}").len());
            plan.children().into_iter().map(longest).fold(here, usize::max)
        }
        /// A rule that looks at how long its scans' filters are.
        #[derive(Debug)]
        struct Seen(std::sync::Mutex<Vec<usize>>);
        impl PhysicalOptimizerRule for Seen {
            fn name(&self) -> &str {
                "Seen"
            }
            fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
                self.0.lock().unwrap().push(longest(&plan));
                Ok(plan)
            }
            fn schema_check(&self) -> bool {
                true
            }
        }
        let dir = std::env::temp_dir().join(format!("siglake-written-short-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "logs").await;
        for file in 0..3 {
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 100, 100, "prompt"), Shape::Otel, true, &ParquetOptions::default()).await;
        }
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), location)], &crate::Options { max_planning_seconds: 0.0, ..crate::Options::default() }, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        // The same reader with the two rules as DataFusion has them.
        let state = engine.ctx.state();
        let mut own = datafusion::physical_optimizer::optimizer::PhysicalOptimizer::new().rules.into_iter().filter(|rule| rule.name().starts_with("FilterPushdown"));
        let rules: Vec<_> = state.physical_optimizers().iter().map(|rule| if rule.name().starts_with("FilterPushdown") { own.next().unwrap() } else { rule.clone() }).collect();
        assert!(own.next().is_none());
        let without = SessionContext::new_with_state(datafusion::execution::SessionStateBuilder::new_from_existing(state).with_physical_optimizer_rules(rules).build());
        let chain = |last: &str| {
            let steps: Vec<String> = (1..=5).map(|n| format!("t{n} as (select case when a > 1 then a + 1 else a end as a, b, ts from t{})", n - 1)).collect();
            format!("with t0 as (select severity_number + length(service_name) as a, span_name as b, timestamp_ns as ts from (select *, 'x' as span_name from logs)), {} {}", steps.join(", "), last.replace("LAST", "t5"))
        };
        for (last, long) in [
            ("select ts, a from LAST where a = 7 order by ts limit 9", true),
            ("select count(*) from (select a = 7 as f from LAST) where not f", true),
            ("select count(*) from (select a > 7 as f from LAST) where f is true", true),
            ("select a from LAST order by a limit 5", true),
            ("select a from LAST order by a desc limit 5", true),
            ("select a from LAST order by b, a + 1 limit 5", true),
            ("select min(a), max(a) from LAST", true),
            ("select count(*) from (select named_struct('x', a) as s from LAST) where s['x'] > 7", true),
            ("select count(*) from LAST where ts > 5", false),
        ] {
            let sql = chain(last);
            let mut answers = Vec::new();
            for (ctx, short) in [(&engine.ctx, true), (&without, false)] {
                let plan = ctx.sql(&sql).await.unwrap_or_else(|err| panic!("{last}: {err}")).create_physical_plan().await.unwrap_or_else(|err| panic!("{last}: {err}"));
                let before = longest(&plan);
                let rows = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await.unwrap_or_else(|err| panic!("{last}: {err}"));
                let said = before.max(longest(&plan));
                assert_eq!(said > 20_000, long && !short, "{last}: {said} letters, short {short}");
                answers.push(datafusion::arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string());
            }
            assert_eq!(answers[0], answers[1], "{last}");
        }

        // A plan with nothing long in it comes out as the planner's own rule
        // leaves it, the same one and not one made like it: beside a rule that
        // leaves every plan as it is, what is handed in is handed on.
        let left: Arc<dyn PhysicalOptimizerRule + Send + Sync> = Arc::new(SaidShort(Arc::new(Seen(Default::default()))));
        let many: Vec<String> = (0..600).map(|n| format!("severity_number <> {}", n + 100)).collect();
        for sql in ["select * from logs where severity_number > 5 order by timestamp_ns desc limit 5".to_string(), format!("select count(*) from logs where {}", many.join(" and "))] {
            let plan = engine.ctx.sql(&sql).await.unwrap().create_physical_plan().await.unwrap();
            assert!(longest(&plan) > if sql.contains("599") { 60_000 } else { 0 }, "{sql}");
            assert!(Arc::ptr_eq(&left.optimize(plan.clone(), &ConfigOptions::default()).unwrap(), &plan), "{sql}");
        }

        // What a condition asks is short from the first, and after every rule:
        // one that looks at the plan stands behind each of them.
        let state = engine.ctx.state();
        let seen = Arc::new(Seen(Default::default()));
        let rules: Vec<_> = state.physical_optimizers().iter().flat_map(|rule| [rule.clone(), seen.clone() as Arc<dyn PhysicalOptimizerRule + Send + Sync>]).collect();
        let watched = SessionContext::new_with_state(datafusion::execution::SessionStateBuilder::new_from_existing(state).with_physical_optimizer_rules(rules).build());
        watched.sql(&chain("select count(*) from (select a = 7 as f from LAST) where f")).await.unwrap().create_physical_plan().await.unwrap();
        let seen = seen.0.lock().unwrap().clone();
        assert!(seen.iter().filter(|said| **said > 0).count() > 10 && seen.iter().all(|said| *said < 20_000), "{seen:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Rows grouped by what is held equal to a value that stands in it: the plan
    /// was right, and was refused by the last look at it ([`is_equal_beside_a_part`]).
    /// What each group has is what it has where nothing is held equal.
    #[tokio::test]
    async fn rows_are_grouped_by_what_is_equal_to_a_part_of_it() {
        use crate::short::tests::{made, put_as, records};
        use siglake::{batch::Shape, parquet_out::ParquetOptions};
        let dir = std::env::temp_dir().join(format!("siglake-equal-to-a-part-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "logs").await;
        for file in 0..2 {
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 100, 100, "prompt"), Shape::Otel, true, &ParquetOptions::default()).await;
        }
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), location)], &crate::Options::default(), None).unwrap();
        let rows = async |sql: &str| serde_json::from_slice::<Vec<serde_json::Value>>(&engine.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err}")).written.concat()).unwrap();
        let mut met = 0;
        for made in ["length(body) / 4", "length(body) % 3 + 1", "least(length(body), 10)", "timestamp_ns % 5 + 1", "concat(service_name, 'x')", "replace(service_name, 's', 'svc')", "round(length(body), 0)"] {
            for group in rows(&format!("select {made} as k, count(*) as n from logs group by 1 order by 1")).await {
                let value = group["k"].as_str().map_or(group["k"].to_string(), |text| format!("'{text}'"));
                met += usize::from(made.contains(value.trim_end_matches(".0")));
                for sql in [
                    format!("select {made} as k, count(*) as n from logs where {made} = {value} group by 1"),
                    format!("select {made} as k, count(*) as n from logs where {value} = {made} group by {made}"),
                    format!("select {made} as k, count(*) as n from logs group by 1 having {made} = {value}"),
                    format!("select {made} as k, max(n) as n from (select *, row_number() over (partition by {made} order by timestamp_ns) as n from logs where {made} = {value}) group by 1"),
                ] {
                    assert_eq!(rows(&sql).await, [group.clone()], "{sql}");
                }
            }
        }
        assert!(met >= 3, "{met} of the values stand in what they are held equal to");
        // The value of one stands in the other.
        let (some, others) = ("length(body) % 5", "timestamp_ns % 7");
        for group in rows(&format!("select {some} as j, {others} as k, count(*) as n from logs group by 1, 2 order by 1, 2")).await {
            for (first, then) in [(some, others), (others, some)] {
                let sql = format!("select {some} as j, {others} as k, count(*) as n from logs where {first} = {} and {then} = {} group by 1, 2", group[if first == some { "j" } else { "k" }], group[if then == some { "j" } else { "k" }]);
                assert_eq!(rows(&sql).await, [group.clone()], "{sql}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
