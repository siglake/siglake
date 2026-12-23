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
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::source_as_provider;
use datafusion::functions_table::generate_series::GenerateSeriesTable;
use datafusion::common::{Column, DFSchema, DFSchemaRef, DataFusionError, JoinType, Result, ScalarValue, TableReference};
use datafusion::logical_expr::utils::grouping_set_to_exprlist;
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan, Operator, SortExpr, Subquery};
use std::collections::{HashMap, HashSet};
use std::cell::OnceCell;
use std::rc::Rc;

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

/// The most fields within the structs, lists and maps that a plan makes, once
/// nothing is left in it that is not asked for. Each expression is looked for
/// among the others by all there is of it, its type as well, and that is some
/// 25 microseconds for each field at the most: eight seconds for as many.
pub const FIELDS: f64 = 300e3;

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
    fetched: f64,
    called: f64,
    recalled: f64,
    /// How often one value of it holds one of a column: of `a || a` twice, and
    /// of `a + a` once. And how often one in it does, where it is a list, a map
    /// or a struct.
    holds: (f64, f64),
    null: Null,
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

const COLUMN: Size = Size { parts: 1.0, levels: 1.0, stood: 1.0, tall: 1.0, alike: 1.0, listed: 0.0, numbers: true, cases: false, defaults: false, calls: 0.0, fetched: 0.0, called: 0.0, recalled: 0.0, holds: (1.0, 1.0), null: A_NULL };

/// What a column of a step stands for.
#[derive(Clone, Copy)]
struct Stands {
    /// With everything under it written out, as a filter takes it down.
    out: Size,
    /// As far as the steps that select are made one.
    selected: Size,
    /// Whether it is selected again however often it is named: a field of a
    /// column is.
    freely: bool,
}

const PLAIN: Stands = Stands { out: COLUMN, selected: COLUMN, freely: true };

/// A step, as the one over it meets it. `None`: every column is plain.
struct Below {
    columns: Option<Rc<Vec<Stands>>>,
    /// The unions' branches under it: a filter is written into each.
    branches: f64,
    /// The parts of the expressions under it, as they are written: no more
    /// than these are different, however often they are repeated.
    written: f64,
    steps: f64,
}

/// Refuse `plan` where optimizing it would take an expression of more than
/// [`LEVELS`], or more than `room` has for it. It says what the plan comes to.
pub fn held(plan: &LogicalPlan, room: Room) -> Result<f64> {
    let mut written = Written::default();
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
    let size = written.size.max(written.held);
    if !room.has(size, SIZE) {
        return Err(too_large(
            size,
            room,
            "with the columns that are filtered, joined or ordered by written out as what they stand for in the selects under them",
            "Filter, join and order by a column before others are made of it, and put no `between`, `in` or `coalesce` in the first argument of another",
        ));
    }
    Ok(size)
}

#[derive(Default)]
struct Written {
    size: f64,
    /// What its parts hold where they are written out, a part as large as in
    /// [`crate::chains::SIZE`] it is long.
    held: f64,
    levels: f64,
    /// The most often that a value holds one of a column.
    holds: f64,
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
    /// By name, whether one may be null, and whether one is true or false.
    known: OnceCell<HashMap<String, (bool, bool)>>,
}

impl Fields {
    fn under(plan: &LogicalPlan) -> Rc<Fields> {
        Rc::new(Fields { of: plan.inputs().iter().map(|input| input.schema().clone()).collect(), known: OnceCell::new() })
    }

    /// Of a column that is not known, both may be.
    fn of(&self, column: &Column) -> (bool, bool) {
        let known = self.known.get_or_init(|| {
            let mut known: HashMap<String, (bool, bool)> = HashMap::new();
            for field in self.of.iter().flat_map(|schema| schema.fields().iter()) {
                let (null, boolean) = known.entry(field.name().clone()).or_default();
                (*null, *boolean) = (*null || field.is_nullable(), *boolean || matches!(field.data_type(), DataType::Boolean | DataType::Null));
            }
            known
        });
        known.get(&column.name).copied().unwrap_or((true, true))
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
    use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
    BuildHasherDefault::<DefaultHasher>::default().hash_one(expr)
}

/// The size of `expr` where a column is as large as `of` says.
fn size<'a>(expr: &'a Expr, of: &dyn Fn(&Column) -> Size, met: &mut Met<'a>) -> Size {
    met.parts += 1.0;
    let (mut parts, mut levels, mut stood, mut listed, mut numbers) = (1.0, 0f64, 1.0, 0f64, true);
    let (mut tall, mut alike) = (0f64, 0.0);
    let (mut calls, mut fetched, mut called, mut recalled) = (0.0, 0.0, 0.0, 0.0);
    let mut cases = matches!(expr, Expr::Case(_));
    let mut defaults = matches!(expr, Expr::ScalarFunction(call) if defaults(call.name()));
    match expr {
        // The first that may be no null is all there is of it.
        Expr::ScalarFunction(call) if defaults && matches!(call.args.first(), Some(Expr::Column(column)) if !met.fields.of(column).0) => return size(&call.args[0], of, met),
        Expr::Column(column) => {
            let mut size = of(column);
            size.null.can &= met.fields.of(column).0;
            met.holds = met.holds.max(size.holds.0);
            return size;
        }
        Expr::Literal(value, _) => return Size { numbers: !matches!(value.data_type(), DataType::Utf8 | DataType::Boolean), null: Null { can: value.is_null(), ..A_NULL }, ..COLUMN },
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
    let mut nulls: Vec<Null> = Vec::new();
    let mut holds: Vec<(f64, f64)> = Vec::new();
    let _ = expr.apply_children(|child| {
        // The values of a list are looked at one by one.
        if at > 0 && matches!((expr, child), (Expr::InList(_), Expr::Literal(..))) {
            stood += 1.0;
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
        fetched += times * child.fetched;
        called += times * child.called;
        recalled += times * child.recalled;
        nulls.push(child.null);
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
    let holds = held_in(expr, &holds);
    met.holds = met.holds.max(holds.0);
    Size { parts, levels: levels + 1.0, stood, tall, alike, listed, numbers, cases, defaults, calls, fetched, called, recalled, holds, null: Null::of(expr, &nulls) }
}

/// How often a value of `expr` holds one of a column, and one in it, where
/// `within` are those of what stands in it.
fn held_in(expr: &Expr, within: &[(f64, f64)]) -> (f64, f64) {
    let all = || within.iter().map(|(whole, _)| whole).sum::<f64>().max(1.0);
    let most = || within.iter().fold((1f64, 1f64), |most, holds| (most.0.max(holds.0), most.1.max(holds.1)));
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::StringConcat => (all(), most().1),
        Expr::ScalarFunction(call) => match call.name() {
            "concat" | "concat_ws" | "array_concat" | "replace" => (all(), most().1),
            // A struct is made of the columns it is given as they are, and copies none.
            "make_array" | "array_append" | "array_prepend" => (all(), most().0),
            "array_element" | "get_field" | "map_extract" => (most().1, most().1),
            // A number, or a few letters.
            "character_length" | "octet_length" | "bit_length" | "strpos" | "ascii" | "levenshtein" | "cardinality" | "array_length" | "array_position" | "md5" | "sha224" | "sha256" | "sha384" | "sha512" => (1.0, 1.0),
            // Two digits for each byte.
            "encode" => (2.0 * most().0, 1.0),
            _ => most(),
        },
        Expr::Alias(_) | Expr::Cast(_) | Expr::TryCast(_) | Expr::Case(_) => most(),
        _ => (1.0, 1.0),
    }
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
        // A function is more to make than an operator, of a filter more than
        // of a column, and in a `case` most: whether it may be null is asked
        // of it there for every arm.
        let (each, fetched) = match (kept, size.defaults, size.cases) {
            (_, _, true) => (600.0, 350.0),
            (_, true, _) => (125.0, 125.0),
            (true, ..) => (50.0, 50.0),
            (false, ..) => (30.0, 30.0),
        };
        self.held += branches * (1.75 * size.parts + each * (size.calls - size.fetched) + fetched * size.fetched);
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
                    if names.is_some() {
                        step.expr.iter().for_each(|expr| named_in(expr, &mut uses));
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
                        columns.push(Stands { out, selected, freely: expr.placement().should_push_to_leaves() });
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
                Below { columns: columns.iter().any(|stands| stands.out.parts > 1.0).then(|| Rc::new(columns)), branches: below.branches, written: below.written, steps: below.steps }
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
                Below { columns: columns.map(Rc::new), branches, written: left.written + right.written, steps: left.steps.max(right.steps) }
            }
            LogicalPlan::Union(step) => {
                let mut all: Option<Vec<Stands>> = None;
                let (mut branches, mut written, mut steps) = (0.0, 0f64, 0f64);
                for input in &step.inputs {
                    let below = self.step(input, taken, limited)?;
                    (branches, written, steps) = (branches + below.branches, written.max(below.written), steps.max(below.steps));
                    self.size += taken * width / 4.0;
                    for (at, stands) in below.columns.iter().flat_map(|columns| columns.iter().enumerate()) {
                        let all = all.get_or_insert_with(|| vec![PLAIN; plan.schema().fields().len()]);
                        if let Some(all) = all.get_mut(at) {
                            *all = Stands { out: larger(all.out, stands.out), selected: larger(all.selected, stands.selected), freely: all.freely && stands.freely };
                        }
                    }
                }
                Below { columns: all.map(Rc::new), branches, written, steps }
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
                Below { columns: Some(Rc::new(columns)), branches: below.branches, written: below.written, steps: below.steps }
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
                Below { columns: None, branches: 1.0, written: 0.0, steps: 0.0 }
            }
            _ => {
                let mut steps = 0f64;
                for input in plan.inputs() {
                    steps = steps.max(self.step(input, f64::INFINITY, false)?.steps);
                }
                Below { columns: None, branches: 1.0, written: 0.0, steps }
            }
        };
        let below_and_here = below.written + met.parts;
        self.holds = self.holds.max(met.holds);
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
            below.steps = below.steps.max(asked.steps);
        }
        below.written = below_and_here;
        below.steps += 1.0;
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
    if !room.has(arranged.size, SIZE) {
        return Err(too_large(
            arranged.size,
            room,
            "with what its rows are sorted, grouped or matched by gone through again for each of its operators",
            "Make such an expression a column in a `select` of its own, with none of the columns it is made of beside it, and sort or group by that",
        ));
    }
    Ok(arranged.size)
}

#[derive(Default)]
struct Arranged {
    size: f64,
    /// The fields within what its steps make: a type is gone through wherever
    /// an expression is looked for among others.
    fields: f64,
    /// The classes of equal columns that were made.
    classes: usize,
}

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
}

const UNKNOWN: Known = Known { class: 0, fixed: false, first: false, made: COLUMN };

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
    /// planning took of keys of each kind.
    fn asked(&mut self, keys: &[&Expr], under: &Under<'_>, known: impl Fn(f64) -> f64, unknown: impl Fn(usize, f64) -> f64) {
        self.fields += 4.0 * keys.iter().flat_map(|key| under.named(key)).map(|at| under.nested[at]).sum::<f64>();
        let named: Vec<Vec<usize>> = keys.iter().map(|key| under.named(key)).collect();
        // Rows stand in the order of one column, or of more than one.
        let ordered = named.iter().flatten().filter(|at| under.known[**at].first).collect::<HashSet<_>>().len() > 1;
        for (at, (key, named)) in keys.iter().zip(&named).enumerate() {
            let size = size(key, &|_| COLUMN, &mut Met { optimized: true, ..Met::default() });
            let named = || named.iter().map(|at| &under.known[*at]);
            if under.equal || named().any(|known| known.fixed) || ordered && named().all(|known| known.first) {
                // A column that is equal to an expression is asked as that.
                // A function is told from others by its name, its arguments
                // and what it gives.
                self.size += [size].into_iter().chain(named().map(|known| known.made)).map(|size| size.stood * known(size.levels) * (1.0 + 16.0 * size.calls / size.parts)).sum::<f64>();
            } else {
                // A cast is some five times another part to tell from others.
                let mut casts = 0f64;
                let _ = key.apply(|part| {
                    casts += f64::from(u8::from(matches!(part, Expr::Cast(_) | Expr::TryCast(_))));
                    Ok(TreeNodeRecursion::Continue)
                });
                self.size += size.stood * unknown(at, size.levels) * (1.0 + 4.0 * casts / size.parts);
            }
        }
    }

    /// The keys of a sort, and of an aggregate over rows in an order.
    fn sorted(&mut self, keys: &[SortExpr], under: &Under<'_>) {
        self.asked(&keys.iter().map(|key| &key.expr).collect::<Vec<_>>(), under, |levels| levels * levels * 0.0105, |at, levels| 5.0 + if at == 0 { 0.0 } else { levels * levels * if at + 1 < keys.len() { 0.003 } else { 0.0016 } });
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
                None => UNKNOWN,
            };
            made.push(known);
        }
        for (at, expr) in exprs.enumerate() {
            if column(expr).is_some() {
                continue;
            }
            let named = under.named(expr);
            let all = |is: fn(&Known) -> bool| named.iter().all(|at| is(&under.known[*at]));
            (made[at].fixed, made[at].first) = (all(|known| known.fixed), all(|known| known.first || known.fixed));
            let mut same: Vec<usize> = named.iter().filter_map(|from| carried.get(from).copied()).collect();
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

    /// What `held`, which is so of every row, says of the columns.
    fn holds(&mut self, held: &Expr, under: &mut Under<'_>) {
        for held in datafusion::logical_expr::utils::split_conjunction(held) {
            let fixed = match held {
                Expr::BinaryExpr(binary) if matches!(binary.op, Operator::Eq | Operator::IsNotDistinctFrom) => {
                    let (left, right) = (under.named(&binary.left), under.named(&binary.right));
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
        let width = plan.schema().fields().len();
        plan.apply_expressions(|expr| {
            self.size += 2.0 * may_be_null(expr).0;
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
                step.expr.iter().filter(|expr| !matches!(unaliased(expr), Expr::Column(_))).for_each(|expr| self.asked(&[expr], &under, |levels| levels * 0.045, |_, _| 0.0));
                self.made(step.expr.iter(), &under)
            }
            LogicalPlan::Filter(step) => {
                let mut under = Under::of(&[&step.input], self.step(&step.input)?);
                self.holds(&step.predicate, &mut under);
                under.known
            }
            LogicalPlan::Aggregate(step) => {
                let grouped = grouping_set_to_exprlist(&step.group_expr)?;
                let under = Under::of(&[&step.input], self.step(&step.input)?);
                self.asked(&grouped, &under, |levels| levels * levels * 0.0019, |_, _| 0.0);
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
                for expr in &step.window_expr {
                    let Expr::WindowFunction(call) = unaliased(expr) else { continue };
                    let keys: Vec<&Expr> = call.params.partition_by.iter().chain(call.params.order_by.iter().map(|key| &key.expr)).collect();
                    let parted = call.params.partition_by.len();
                    let unknown = |at: usize, levels: f64| if parted == 0 { 10.0 } else { 30.0 } + if at == 0 { 0.0 } else { levels * levels * if at < parted { 0.0065 } else { 0.00075 } };
                    self.asked(&keys, &under, |levels| levels * levels * if parted == 0 { 0.0155 } else { 0.027 }, unknown);
                    leads.extend(keys.first().map_or(Vec::new(), |key| under.named(key)));
                }
                leads.iter().for_each(|at| under.known[*at].first = true);
                under.known.resize(width, Known { first: true, ..UNKNOWN });
                under.known
            }
            LogicalPlan::Sort(step) => {
                let mut under = Under::of(&[&step.input], self.step(&step.input)?);
                self.sorted(&step.expr, &under);
                let leads = step.expr.first().map_or(Vec::new(), |key| under.named(&key.expr));
                leads.iter().for_each(|at| under.known[*at].first = true);
                under.known
            }
            LogicalPlan::Join(step) => {
                let (left, right) = (self.step(&step.left)?, self.step(&step.right)?);
                let from = left.len();
                let mut under = Under::of(&[&step.left, &step.right], [left, right].concat());
                for (left, right) in &step.on {
                    for key in [left, right] {
                        self.asked(&[key], &under, |levels| levels * 0.045, |_, _| 5.0);
                    }
                    let both = [under.named(left), under.named(right)].concat();
                    self.same(&mut under.known, &both);
                }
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
                let made = source_as_provider(&scan.source).is_ok_and(|provider| provider.downcast_ref::<GenerateSeriesTable>().is_some());
                vec![Known { first: made, ..UNKNOWN }; width]
            }
            _ => {
                for input in plan.inputs() {
                    self.step(input)?;
                }
                Vec::new()
            }
        };
        known.resize(width, UNKNOWN);
        Ok(known)
    }
}

/// How many parts are gone through to tell whether `expr` may be null, and
/// how many to tell its type. A cast asks both of what is cast, and what is
/// worked out of two values asks for its type whether they may be null: so a
/// cast of a comparison of a cast is twice what it is of. What a function
/// gives is known.
fn may_be_null(expr: &Expr) -> (f64, f64) {
    let mut of = (0.0, 0.0);
    let _ = expr.apply_children(|child| {
        let (null, typed) = may_be_null(child);
        of = (of.0 + null, of.1 + typed);
        Ok(TreeNodeRecursion::Continue)
    });
    match expr {
        Expr::ScalarFunction(_) | Expr::HigherOrderFunction(_) | Expr::AggregateFunction(_) | Expr::WindowFunction(_) => (1.0, 1.0),
        Expr::Alias(_) => of,
        Expr::Cast(_) => (1.0 + of.0 + of.1, 1.0 + of.1),
        Expr::TryCast(_) => (1.0, 1.0 + of.1),
        Expr::Not(_) | Expr::Negative(_) => (1.0 + of.0, 1.0 + of.1),
        _ => (1.0 + of.0, 1.0 + of.0),
    }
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
        fetched: one.fetched.max(other.fetched),
        called: one.called.max(other.called),
        recalled: one.recalled.max(other.recalled),
        holds: (one.holds.0.max(other.holds.0), one.holds.1.max(other.holds.1)),
        null: if one.null.most > other.null.most { one.null } else { other.null },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    /// What [`held`] says of the plan of `sql`, on a thread with the stack a
    /// reader's has. The plan is made and no more.
    fn said(sql: &str) -> String {
        let sql = sql.to_string();
        let asked = std::thread::Builder::new().stack_size(crate::chains::STACK_BYTES).spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let plan = runtime.block_on(SessionContext::new().sql(&sql)).unwrap_or_else(|err| panic!("{}: {err}", &sql[..200.min(sql.len())])).logical_plan().clone();
            held(&plan, Room::default()).err().map(|err| err.to_string()).unwrap_or_default()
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
        // Where that is what may be: nineteen of them under a `where`, and
        // more under what less is worked out of.
        for (last, most) in [("select count(*) from LAST where a > 5", 19), ("select count(*) from LAST where a > 5 or b = 1", 19), ("select max(a) from LAST", 21), ("select a from LAST order by a limit 3", 21), ("select count(*) from range(0, 9) y join LAST x on x.a = y.value", 21)] {
            assert_eq!(said(&withs(most, TWICE, last)), "", "{last}");
            assert!(said(&withs(most + 2, TWICE, last)).contains("too large to be planned"), "{last}");
        }
        for (step, last, most) in [
            ("select case when b > 0 then a else a + 1 end as a, b from PREV", "select max(a) from LAST", 17),
            ("select coalesce(nullif(a, 3), b) as a, b from PREV", "select count(*) from LAST where a > 5", 9),
            ("select a + b as a, a - b as b from PREV", "select count(*) from LAST where a > 5", 18),
        ] {
            assert_eq!(said(&withs(most, step, last)), "", "{step}");
            assert!(said(&withs(most + 2, step, last)).contains("too large to be planned"), "{step}");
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
        // Forty that hold it once, or a value of their own.
        for step in ["select a + a as a, b from PREV", "select [a, a][1] as a, b from PREV", "select length(a || a)::varchar as a, b from PREV", "select (a || a) = 'x' as c, a, b from PREV", "select a || 'x' as a, b from PREV"] {
            assert_eq!(said(&withs(40, step, "select a from LAST").replacen("value as a", if step.contains("||") { "value::varchar as a" } else { "value as a" }, 1)), "", "{step}");
        }
        assert_eq!(said(&format!("select {} as x from (values (1)) t(a)", vec!["a::varchar"; 1_990].join(" || "))), "");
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
            arranged(&ctx.state().optimize(plan.logical_plan()).unwrap(), Room::default()).err().map(|err| err.to_string()).unwrap_or_default()
        });
        asked.unwrap().join().unwrap()
    }

    /// `CHAIN` in `sql` is a sum of `n` columns and `+1` is `n` ones.
    fn long(sql: &str, n: usize) -> String {
        sql.replace("CHAIN", &vec!["a + b"; n / 2].join(" + ")).replace("+1", &" + 1".repeat(n))
    }

    #[test]
    fn a_long_key_is_refused_where_its_columns_are_known_to_be_equal_or_in_order() {
        // Rows as a table has them, of whose columns nothing is known.
        let plain = "(select column1 as a, column2 as b, column3 as c from (values (1, 2, 3), (2, 3, 4)))";
        let keys = [
            ("select * from FROM order by CHAIN limit 5", 230),
            ("select a, b, c, sum(a) over (partition by CHAIN) as n from FROM", 230),
            ("select a, b, c, sum(a) over (order by CHAIN) as n from FROM", 230),
            ("select array_agg(a order by CHAIN), max(c) from FROM", 230),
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
        assert_eq!((sum(200, "::double"), sum(250, "")), Default::default());
        assert!(sum(250, "::double").contains("too large to be planned"));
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
        assert_eq!(texts(120), "");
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
}
