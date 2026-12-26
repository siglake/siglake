//! Fewer rows at a time for a step that makes much of each.
//!
//! A step works out what a question asks of a whole batch of rows, 8,192 of
//! them, before it hands any on, on every thread at once, and no count knows of
//! it. Of a row that is little whatever is asked, but for a question that asks
//! for much of each: 5,000 numbers a row are 328 MB a batch, and ended a reader
//! of 8 GiB in two seconds.
//!
//! What a step makes of a row is told by what it is asked for ([`Row`]): the
//! numbers by how many there are, the texts by those they are made of, which
//! the batch in hand has, and by the functions that make more than they are
//! given ([`Call`]). So the batches given to a step that may make much are
//! cut to as many rows as it makes [`crate::asked::Left::batch`] bytes of
//! ([`FewRows`]). That copies nothing, and it is asked for besides where it is
//! much still, as one row's may be ([`crate::asked::Left::room`]).
//!
//! Those functions ask themselves for what each makes, where it is much
//! ([`crate::reckoned`]).
//!
//! A grouping that gathers, as `string_agg` and `array_agg` do, holds what it
//! was given and then makes all of it once more, on every thread at once, to
//! hand it on: as its input ends, or where the questions' count refuses it
//! more. The count is told of the first and not of the second, and of the first
//! when it is held. So what a grouping gathers is asked for as it is given, and
//! what it will take to hand it on stays asked for until that is done
//! ([`Gathered`]). A table joined with itself by a column of one value, with the
//! texts of one side gathered, ended a reader of 8 GiB nine times in ten.
//!
//! A grouping that holds each value once, or in lists of its own, as
//! `count(distinct ...)` and `median` do, is not told by what it is given: of a
//! thousand million rows it may keep ten. It counts what it holds as it goes, and
//! what it hands on is asked for by [`crate::handed`]. The grouping that takes
//! that is given fewer rows at a time, for a row is a list of all that one
//! thread found. One that holds its groups alone is [`crate::grown`]'s.
//!
//! A window that gathers makes of each row all that was gathered up to it, or
//! all its partition has. And any window that does not go by the rows' order
//! keeps all its rows, which no count is told of, and makes an array of each
//! partition: of 31 million partitions of one row those are 9 GB ([`Window`]).

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Schema};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{CaseExpr, Column, Literal};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::logical_expr::WindowFrameBound;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::window::{PlainAggregateWindowExpr, WindowExpr};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr, ScalarFunctionExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateInputMode, AggregateOutputMode};
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties};
use futures::StreamExt;

use crate::asked::{Left, Refused, Room};
use crate::handed::{Hands, Takes};
use crate::provider::as_its_input;

/// What a step makes of the rows it is given.
#[derive(Debug, Clone)]
enum Makes {
    OfEach(Row),
    OfAllBefore(Window),
}

impl Makes {
    /// Why no question may ask for it, where that is so: said rather than that
    /// there is no room for it.
    fn asks_too_much(&self, rows: &RecordBatch, left: &Left) -> Option<Refused> {
        let Makes::OfEach(row) = self else { return None };
        row.calls.iter().find_map(|(call, _)| crate::reckoned::asks_too_much(crate::reckoned::makes_more(&call.call)?, &call.taken(rows), left))
    }

    /// Of `rows`, which come after those that `so_far` was told of; and what it
    /// is with them.
    fn of(&self, rows: &RecordBatch, so_far: &SoFar, look: Look) -> Result<(u64, SoFar)> {
        match self {
            Makes::OfEach(row) => Ok((row.of(rows, look), SoFar::default())),
            Makes::OfAllBefore(window) => window.of(rows, so_far),
        }
    }
}

/// What windows make of the rows of their input.
#[derive(Debug, Clone)]
struct Window {
    /// What one that begins with its partition gathers of a row.
    row: Row,
    /// What is made of each row whatever comes before it, where the step has all
    /// rows before it makes any: the row once more, and what each window says of
    /// it. And so many arrays of each partition, one of each window.
    each: Row,
    arrays: f64,
    partition: Vec<Arc<dyn PhysicalExpr>>,
    /// Every row has what all of the partition has, and not only what came
    /// before it.
    whole: bool,
}

/// What a window has of the partition it was in last.
#[derive(Debug, Clone, Default)]
struct SoFar {
    partition: Vec<ScalarValue>,
    rows: f64,
    bytes: f64,
}

/// What an array takes beside its values, with its place in a list of such: a
/// window makes one of each partition, if that is of a single row.
const ARRAY: f64 = 300.0;

impl Window {
    /// The rows of a partition come one after another: a window asks that.
    fn of(&self, rows: &RecordBatch, so_far: &SoFar) -> Result<(u64, SoFar)> {
        let (mut made, mut so_far) = (self.each.of(rows, Look::All) as f64, so_far.clone());
        let keys = self.partition.iter().map(|key| key.evaluate(rows)?.into_array(rows.num_rows())).collect::<Result<Vec<_>>>()?;
        #[allow(clippy::single_range_in_vec_init)]
        let partitions = if keys.is_empty() { vec![0..rows.num_rows()] } else { arrow::compute::partition(&keys)?.ranges() };
        made += partitions.len() as f64 * self.arrays * ARRAY;
        if self.row.is_nothing() {
            return Ok((made as u64, so_far));
        }
        for part in partitions.into_iter().filter(|part| !part.is_empty()) {
            let partition = keys.iter().map(|key| ScalarValue::try_from_array(key, part.start)).collect::<Result<Vec<_>>>()?;
            if so_far.partition != partition {
                so_far = SoFar { partition, ..SoFar::default() };
            }
            let (many, bytes) = (part.len() as f64, self.row.of(&rows.slice(part.start, part.len()), Look::All) as f64);
            made += match self.whole {
                true => (so_far.rows + many) * (so_far.bytes + bytes) - so_far.rows * so_far.bytes,
                false => many * (so_far.bytes + bytes),
            };
            (so_far.rows, so_far.bytes) = (so_far.rows + many, so_far.bytes + bytes);
        }
        Ok((made as u64, so_far))
    }
}

/// The windows of `step`, where they gather or it has all its rows before it
/// hands any on: what they make, and whether it has.
fn windows_of(step: &Arc<dyn ExecutionPlan>) -> Result<Option<(Window, bool)>> {
    let (windows, all) = match (step.downcast_ref::<WindowAggExec>(), step.downcast_ref::<BoundedWindowAggExec>()) {
        (Some(step), _) => (step.window_expr(), true),
        (_, Some(step)) => (step.window_expr(), false),
        _ => return Ok(None),
    };
    let (schema, mut row, mut whole) = (step.children()[0].schema(), Row::default(), false);
    for window in windows {
        let Some(gathers) = window.as_any().downcast_ref::<PlainAggregateWindowExpr>().filter(|window| gathers(window.get_aggregate_expr())) else { continue };
        if let Some(of) = gathers.expressions().first() {
            row.add(&made_of(of, &schema, &mut Row::default())?, 1.0);
        }
        whole |= !matches!(gathers.get_window_frame().end_bound, WindowFrameBound::CurrentRow | WindowFrameBound::Preceding(_));
    }
    let partition = windows.first().map_or_else(Vec::new, |window| window.partition_by().to_vec());
    let (mut each, mut arrays) = (Row::default(), 0.0);
    if all {
        for (at, field) in schema.fields().iter().enumerate() {
            match width(field.data_type()) {
                Some(bytes) => each.bytes += bytes as f64,
                None => each.add(&Row { of: [(at, 1.0)].into(), ..Row::default() }, 1.0),
            }
        }
        for window in windows {
            each.bytes += width(window.field()?.data_type()).unwrap_or(0) as f64;
            arrays += 1.0;
        }
    }
    Ok((all || !row.is_nothing()).then_some((Window { row, each, arrays, partition, whole }, all)))
}

fn gathers(aggregate: &AggregateFunctionExpr) -> bool {
    !aggregate.is_distinct() && ["array_agg", "string_agg"].contains(&aggregate.fun().name())
}

/// The lists that a grouping hands on for `aggregate`, by the number of the
/// state, where it is one that holds values; and how many times what is in them
/// the next makes of it.
fn holds(aggregate: &AggregateFunctionExpr) -> Result<Vec<(usize, f64)>> {
    if gathers(aggregate) {
        return Ok(Vec::new());
    }
    let list = |of: &DataType| match of {
        DataType::List(item) | DataType::LargeList(item) => Some(item.data_type().clone()),
        _ => None,
    };
    let states = aggregate.state_fields()?.into_iter().enumerate();
    Ok(states.filter_map(|(at, state)| Some((at, list(state.data_type())?))).map(|(at, of)| (at, times_kept(&of, aggregate))).collect())
}

/// What a set of values takes, or a list where they are not `distinct`, of the
/// bytes that they are: with what is doubled as it grows.
fn times_kept(of: &DataType, aggregate: &AggregateFunctionExpr) -> f64 {
    match width(of).filter(|_| aggregate.is_distinct()) {
        // It asks for what it holds itself.
        _ if crate::distinct::is_ours(aggregate) => 1.0,
        // Whole in the set's own table.
        Some(bytes) if of.is_primitive() => 1.0 + 32.0 / bytes.max(1) as f64,
        // 64 bytes in the table for any, and an allocation of its own.
        Some(bytes) => 1.0 + 144.0 / bytes.max(1) as f64,
        None => 2.0,
    }
}

/// What a step makes of a row: so many bytes whatever the row holds, and so
/// many times what it holds in some of its columns; and what some calls make of
/// it, so many times.
#[derive(Debug, Clone, Default)]
struct Row {
    bytes: f64,
    of: BTreeMap<usize, f64>,
    calls: Vec<(Arc<Call>, f64)>,
}

/// A call that makes more than it is given.
#[derive(Debug)]
struct Call {
    call: Arc<dyn PhysicalExpr>,
    /// The branches of a `case` it stands in, the outermost first: it is made of
    /// the rows that take them alone.
    branches: Vec<Branch>,
    /// What it makes of a row at the most, as far as its constants tell.
    most: Row,
    /// What it is given is worked out to see how much it makes. Where another
    /// such call is in it that is as much work as the step's own, and of ten in
    /// one another each would be worked out for all those around it: so some
    /// rows tell of all of them.
    alone: bool,
}

/// A branch of a `case`: the case, and which of its branches, `None` for its
/// `else`.
type Branch = (Arc<dyn PhysicalExpr>, Option<usize>);

/// How a batch is looked at for what the calls make of it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Look {
    /// Not at all: for the most it can be.
    No,
    /// So that it is seen where a step makes much.
    Some,
    /// All of it.
    All,
}

impl Row {
    fn add(&mut self, other: &Row, times: f64) {
        self.bytes += other.bytes * times;
        for (column, of) in &other.of {
            *self.of.entry(*column).or_default() += of * times;
        }
        for (call, of) in &other.calls {
            match self.calls.iter_mut().find(|(ours, _)| Arc::ptr_eq(ours, call)) {
                Some((_, ours)) => *ours += of * times,
                None => self.calls.push((call.clone(), of * times)),
            }
        }
    }

    fn times(&self, times: f64) -> Row {
        let mut row = Row::default();
        row.add(self, times);
        row
    }

    /// The same without a call, each at its most.
    fn at_most(&self) -> Row {
        let mut row = Row { calls: Vec::new(), ..self.clone() };
        self.calls.iter().for_each(|(call, times)| row.add(&call.most, *times));
        row
    }

    fn is_nothing(&self) -> bool {
        self.bytes == 0.0 && self.of.is_empty() && self.calls.is_empty()
    }

    /// Of `batch`, all its rows together.
    fn of(&self, batch: &RecordBatch, look: Look) -> u64 {
        if batch.num_rows() == 0 {
            return 0;
        }
        let texts: f64 = self.of.iter().map(|(column, times)| batch.columns().get(*column).map_or(0.0, |column| bytes_of(column) as f64 * times)).sum();
        let calls: f64 = self.calls.iter().map(|(call, times)| call.of(batch, look) * times).sum();
        (self.bytes * batch.num_rows() as f64 + texts + calls) as u64
    }
}

/// The bytes of the values of `array`, and not of all that it is a part of.
pub(crate) fn bytes_of(array: &ArrayRef) -> usize {
    let part = |values: &ArrayRef, from: usize, to: usize| bytes_of(&values.slice(from, to - from));
    match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().value_offsets().last().zip(array.as_string::<i32>().value_offsets().first()).map_or(0, |(to, from)| (to - from) as usize),
        DataType::LargeUtf8 => array.as_string::<i64>().value_offsets().last().zip(array.as_string::<i64>().value_offsets().first()).map_or(0, |(to, from)| (to - from) as usize),
        DataType::Utf8View => array.as_string_view().lengths().map(|length| length as usize).sum(),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            part(list.values(), list.value_offsets()[0] as usize, list.value_offsets()[list.len()] as usize)
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            part(list.values(), list.value_offsets()[0] as usize, list.value_offsets()[list.len()] as usize)
        }
        DataType::Map(..) => {
            let map = array.as_map();
            let (from, to) = (map.value_offsets()[0] as usize, map.value_offsets()[map.len()] as usize);
            part(map.keys(), from, to) + part(map.values(), from, to)
        }
        DataType::Struct(_) => array.as_struct().columns().iter().map(bytes_of).sum(),
        of => width(of).map_or_else(|| array.to_data().get_slice_memory_size().unwrap_or(0), |width| width * array.len()),
    }
}

/// The bytes of any value of a type, where the type says it.
fn width(of: &DataType) -> Option<usize> {
    match of {
        DataType::Boolean => Some(1),
        DataType::Null => Some(0),
        DataType::FixedSizeBinary(bytes) => Some((*bytes).max(0) as usize),
        DataType::FixedSizeList(item, length) => Some(((*length).max(0) as usize).saturating_mul(width(item.data_type())?)),
        DataType::Struct(fields) => fields.iter().map(|field| width(field.data_type())).sum(),
        of => of.primitive_width(),
    }
}

/// The bytes of a constant, put beside a row.
pub(crate) fn long(one: &ScalarValue) -> f64 {
    match one.try_as_str() {
        Some(text) => text.map_or(0, str::len) as f64,
        None => width(&one.data_type()).unwrap_or_else(|| one.size()) as f64,
    }
}

/// What the value of `expr` is made of for a row of `schema`; and to `all`,
/// what is made on the way to it, itself with it unless it is a column as it
/// came or what a call makes: that is for whoever it is given to.
fn made_of(expr: &Arc<dyn PhysicalExpr>, schema: &Schema, all: &mut Row) -> Result<Row> {
    made_in(expr, schema, all, &[])
}

/// The same of `expr`, which stands in `branches`.
fn made_in(expr: &Arc<dyn PhysicalExpr>, schema: &Schema, all: &mut Row, branches: &[Branch]) -> Result<Row> {
    if let Some(column) = expr.downcast_ref::<Column>() {
        let fixed = schema.fields().get(column.index()).and_then(|field| width(field.data_type()));
        return Ok(match fixed {
            Some(width) => Row { bytes: width as f64, ..Row::default() },
            None => Row { of: [(column.index(), 1.0)].into(), ..Row::default() },
        });
    }
    if let Some(one) = expr.downcast_ref::<Literal>() {
        return Ok(Row { bytes: long(one.value()), ..Row::default() });
    }
    // What a branch of a `case` makes is made of the rows that take it; its
    // conditions, of all that come to them.
    let given = match expr.downcast_ref::<CaseExpr>() {
        Some(case) => {
            let within = |branch| [branches, &[(expr.clone(), branch)]].concat();
            let mut given = case.expr().map(|base| made_in(base, schema, all, branches)).into_iter().collect::<Result<Vec<_>>>()?;
            for (at, (when, then)) in case.when_then_expr().iter().enumerate() {
                given.push(made_in(when, schema, all, branches)?);
                given.push(made_in(then, schema, all, &within(Some(at)))?);
            }
            if let Some(other) = case.else_expr() {
                given.push(made_in(other, schema, all, &within(None))?);
            }
            given
        }
        None => expr.children().into_iter().map(|child| made_in(child, schema, all, branches)).collect::<Result<Vec<_>>>()?,
    };
    let mut its = Row::default();
    match width(&expr.data_type(schema)?) {
        // It is kept no longer than the next is made of it. But what a call
        // makes is there until then, of all the rows.
        Some(width) => {
            its.bytes = width as f64;
            given.into_iter().for_each(|given| all.add(&Row { calls: given.calls, ..Row::default() }, 1.0));
        }
        None if crate::reckoned::makes_more(expr).is_some() => {
            its.calls.push((Arc::new(Call::given(expr, &given, branches)), 1.0));
        }
        None => {
            let name = expr.downcast_ref::<ScalarFunctionExpr>().map_or("", |call| call.name());
            let first = |its: &mut Row, times| given.first().map_or((), |first| its.add(first, times));
            match (name, letters(expr)) {
                (_, Some(letters)) => its.bytes = letters,
                // One of what a row has by a name.
                ("get_field" | "map_extract" | "array_element" | "attribute", _) => first(&mut its, 0.25),
                _ => given.iter().for_each(|given| its.add(given, 1.0)),
            }
            all.add(&its, 1.0);
        }
    }
    Ok(its)
}

/// The rows that tell of a batch where some do, and in how many places of it.
const TELL: (usize, usize) = (32, 2);

impl Call {
    /// `expr`, which is one, where `given` is what is made of a row to be given
    /// to it, and which stands in `branches`.
    fn given(expr: &Arc<dyn PhysicalExpr>, given: &[Row], branches: &[Branch]) -> Call {
        let one = |at: usize| Some(expr.children().get(at)?.downcast_ref::<Literal>()?.value().clone());
        let number = |at: usize| match one(at)? {
            ScalarValue::Int64(Some(number)) => Some(number.max(0) as f64),
            _ => None,
        };
        let text = |at: usize| one(at)?.try_as_str().flatten().map(str::to_string);
        let alone = given.iter().all(|given| given.calls.is_empty());
        let first = given.first().map(Row::at_most).unwrap_or_default();
        let most = match crate::reckoned::makes_more(expr).map_or("", |call| call.fun().name()) {
            "repeat" => number(1).map(|times| first.times(times)),
            "lpad" | "rpad" => number(1).map(|letters| Row { bytes: letters * text(2).map_or(1, |fill| fill.chars().map(char::len_utf8).max().unwrap_or(1)) as f64, ..Row::default() }),
            "replace" => text(1).filter(|from| !from.is_empty()).zip(text(2)).map(|(from, to)| first.times((to.len() as f64 / from.len() as f64).max(1.0))),
            // Of what it finds each is of a letter, or lies between two.
            "regexp_replace" => text(2).map(|to| first.times(1.0 + to.len() as f64 + to.matches(['\\', '$']).count() as f64)),
            "encode" => Some(first.times(2.0)),
            "translate" => text(2).map(|to| first.times(if to.is_ascii() { 1.0 } else { 4.0 })),
            "concat_ws" => {
                let mut all = first.times(given.len().saturating_sub(2) as f64);
                given.iter().skip(1).for_each(|given| all.add(&given.at_most(), 1.0));
                Some(all)
            }
            _ => None,
        };
        // Of one that is told how much by a column nothing tells but a look.
        Call { call: expr.clone(), branches: branches.to_vec(), alone, most: most.unwrap_or(Row { bytes: f64::INFINITY, ..Row::default() }) }
    }

    /// The rows of `batch` that come to it: as the `case` it stands in finds
    /// them. All of them where a condition cannot be worked out.
    fn taken<'a>(&self, batch: &'a RecordBatch) -> Cow<'a, RecordBatch> {
        let mut rows = Cow::Borrowed(batch);
        for (case, branch) in &self.branches {
            match taken_by(case, *branch, &rows) {
                Some(taken) => rows = Cow::Owned(taken),
                None => return Cow::Borrowed(batch),
            }
        }
        rows
    }

    fn of(&self, batch: &RecordBatch, look: Look) -> f64 {
        let Some(call) = crate::reckoned::makes_more(&self.call).filter(|_| look != Look::No) else { return self.most.of(batch, look) as f64 };
        let batch = self.taken(batch);
        let (batch, rows, (few, places)) = (batch.as_ref(), batch.num_rows(), TELL);
        if rows == 0 {
            return 0.0;
        }
        if self.alone || look == Look::All || rows <= few * places {
            return crate::reckoned::makes(call, batch) as f64;
        }
        let made: u64 = (0..places).map(|at| crate::reckoned::makes(call, &batch.slice((rows - few) * at / (places - 1), few))).sum();
        made as f64 * rows as f64 / (few * places) as f64
    }
}

/// The rows of `rows` that take `branch` of `case`, `None` for its `else`: each
/// condition is of those that no condition before it took, as the case has it.
/// None where a condition cannot be worked out, and where one calls a function
/// that is reckoned: it would be made of all the rows here at once, which is
/// what giving them a few at a time is for.
fn taken_by(case: &Arc<dyn PhysicalExpr>, branch: Option<usize>, rows: &RecordBatch) -> Option<RecordBatch> {
    let case = case.downcast_ref::<CaseExpr>()?;
    let reckoned = |expr: &Arc<dyn PhysicalExpr>| expr.exists(|part| Ok(crate::reckoned::is_reckoned(part))).unwrap_or(true);
    if case.expr().is_some_and(reckoned) || case.when_then_expr().iter().any(|(when, _)| reckoned(when)) {
        return None;
    }
    let of = |expr: &Arc<dyn PhysicalExpr>, rows: &RecordBatch| expr.evaluate(rows).and_then(|value| value.into_array(rows.num_rows())).ok();
    let (mut left, mut base) = (rows.clone(), match case.expr() {
        Some(base) => Some(of(base, rows)?),
        None => None,
    });
    for (at, (when, _)) in case.when_then_expr().iter().enumerate() {
        if left.num_rows() == 0 {
            break;
        }
        let found = of(when, &left)?;
        let found = match &base {
            Some(base) => arrow::compute::kernels::cmp::eq(base, &found).ok()?,
            None => found.as_boolean_opt()?.clone(),
        };
        // Where it is not known, it is not taken.
        let found = if found.null_count() > 0 { arrow::compute::prep_null_mask_filter(&found) } else { found };
        if branch == Some(at) {
            return arrow::compute::filter_record_batch(&left, &found).ok();
        }
        let others = arrow::compute::not(&found).ok()?;
        left = arrow::compute::filter_record_batch(&left, &others).ok()?;
        if let Some(of) = &base {
            base = Some(arrow::compute::filter(of, &others).ok()?);
        }
    }
    Some(if branch.is_none() { left } else { left.slice(0, 0) })
}

/// The bytes at the most of a text that is cut to so many letters.
fn letters(expr: &Arc<dyn PhysicalExpr>) -> Option<f64> {
    let call = expr.downcast_ref::<ScalarFunctionExpr>()?;
    let at = match call.name() {
        "left" | "right" => 1,
        "substr" => 2,
        _ => return None,
    };
    match call.args().get(at)?.downcast_ref::<Literal>()?.value() {
        ScalarValue::Int64(Some(letters)) => Some(letters.unsigned_abs() as f64 * 4.0),
        _ => None,
    }
}

/// What `step` makes of each row it is given, where it is one that makes
/// something of it: what it hands on, and what it has in hand on the way.
fn made_by(step: &Arc<dyn ExecutionPlan>) -> Result<Option<Row>> {
    let (mut asked, mut held): (Vec<Arc<dyn PhysicalExpr>>, BTreeMap<usize, f64>) = Default::default();
    if let Some(step) = step.downcast_ref::<ProjectionExec>() {
        asked.extend(step.expr().iter().map(|asked| asked.expr.clone()));
    } else if let Some(step) = step.downcast_ref::<AggregateExec>() {
        asked.extend(step.group_expr().expr().iter().map(|(asked, _)| asked.clone()));
        if step.mode().input_mode() == AggregateInputMode::Raw {
            asked.extend(step.aggr_expr().iter().flat_map(|gathered| gathered.expressions()));
        } else {
            let mut state = step.group_expr().num_group_exprs();
            for aggregate in step.aggr_expr() {
                held.extend(holds(aggregate)?.into_iter().map(|(at, times)| (state + at, times)));
                state += aggregate.state_fields()?.len();
            }
        }
    }
    asked.retain(|asked| !asked.is::<Column>());
    if asked.is_empty() && held.is_empty() {
        return Ok(None);
    }
    let (schema, mut all) = (step.children()[0].schema(), Row { of: held, ..Row::default() });
    for asked in &asked {
        let its = made_of(asked, &schema, &mut all)?;
        // A text is in it by now; a number, a constant put beside each row and what a call makes are not.
        if asked.is::<Literal>() || crate::reckoned::makes_more(asked).is_some() || width(&asked.data_type(&schema)?).is_some() {
            all.add(&its, 1.0);
        }
    }
    Ok(Some(all))
}

/// What `step` gathers of each row it is given, where it is a grouping that
/// does: of rows, or of what the groupings before it gathered.
///
/// And how many times all of it is made once more to hand it on: by the
/// grouping, and by the step that shares it out among the threads where it is
/// not the last.
fn gathered_by(step: &Arc<dyn ExecutionPlan>) -> Result<Option<(Row, u64)>> {
    let Some(step) = step.downcast_ref::<AggregateExec>() else { return Ok(None) };
    let (schema, mut all) = (step.input().schema(), Row::default());
    let mut state = step.group_expr().num_group_exprs();
    for gathers in step.aggr_expr() {
        let states = gathers.state_fields()?.len();
        if self::gathers(gathers) {
            if step.mode().input_mode() == AggregateInputMode::Raw {
                if let Some(of) = gathers.expressions().first() {
                    all.add(&made_of(of, &schema, &mut Row::default())?, 1.0);
                }
            } else {
                all.add(&Row { of: (state..state + states).map(|column| (column, 1.0)).collect(), ..Row::default() }, 1.0);
            }
        }
        state += states;
    }
    let more = if step.mode().output_mode() == AggregateOutputMode::Partial { 2 } else { 1 };
    Ok((!all.is_nothing()).then_some((all, more)))
}

/// `plan`, with fewer rows at a time given to the steps that may make more
/// than a batch is to hold of them. One that cannot is given what it was, and
/// so is every step of a plan with none that may.
pub(crate) fn few_rows(plan: Arc<dyn ExecutionPlan>, task: &TaskContext) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(left) = task.session_config().get_extension::<Left>() else { return Ok(plan) };
    let rows = task.session_config().batch_size();
    plan.transform_up(|step| {
        if let Some(merge) = step.downcast_ref::<SortPreservingMergeExec>() {
            return Ok(by_no_long_constant(merge).map_or(Transformed::no(step), Transformed::yes));
        }
        let ours = crate::distinct::counted_here(&step, &left)?;
        let (counted_here, step) = (ours.is_some(), ours.unwrap_or(step));
        let most = left.batch(step.output_partitioning().partition_count());
        let mut few = made_by(&step)?.filter(|row| !row.of.is_empty() || !row.calls.is_empty() || row.bytes * rows as f64 > most as f64).map(Makes::OfEach);
        // What it makes, how many times over it is asked for, and how many of those are held by the time it asks for more.
        let mut all = gathered_by(&step)?.map(|(row, more)| (Makes::OfEach(row), more + 1, 1));
        match windows_of(&step)? {
            Some((window, true)) => all = Some((Makes::OfAllBefore(window), 1, 0)),
            Some((window, false)) => few = Some(Makes::OfAllBefore(window)),
            None => {}
        }
        let grouping = step.downcast_ref::<AggregateExec>();
        let (mut hands, mut asks) = (false, true);
        for aggregate in grouping.filter(|step| step.mode().output_mode() == AggregateOutputMode::Partial).iter().flat_map(|step| step.aggr_expr()) {
            if !holds(aggregate)?.is_empty() {
                hands = true;
                asks &= crate::distinct::is_ours(aggregate);
            }
        }
        // What it holds is its groups alone: each part of it has as many as the next.
        let grows = match grouping.filter(|step| !step.group_expr().is_empty()) {
            Some(step) => step.aggr_expr().iter().map(|aggregate| Ok(!gathers(aggregate) && holds(aggregate)?.is_empty())).collect::<Result<Vec<_>>>()?.iter().all(|plain| *plain),
            None => false,
        };
        let mut input = match step.children().as_slice() {
            [input] if few.is_some() || all.is_some() || hands || grows => Arc::clone(input),
            // The step over it keeps the one it had of one that is not said to be another.
            _ => return Ok(if counted_here { Transformed::yes(step) } else { Transformed::no(step) }),
        };
        if let Some(takes) = grouping.filter(|step| step.mode().input_mode() == AggregateInputMode::Partial).and_then(|_| Takes::from(&input)) {
            input = Arc::new(takes);
        }
        let done = |step: Arc<dyn ExecutionPlan>| Ok(Transformed::yes(if hands { Arc::new(Hands::on(step, asks.then(|| left.clone()))) } else { step }));
        if let Some(makes) = few {
            input = Arc::new(FewRows { input, makes: Arc::new(makes), most, left: left.clone() });
        }
        if let Some((makes, times, held)) = all {
            let rooms: Rooms = (0..input.output_partitioning().partition_count()).map(|_| Mutex::default()).collect();
            input = Arc::new(Gathered { input, makes: Arc::new(makes), times, held, left: left.clone(), rooms: rooms.clone() });
            return done(Arc::new(Gathers { grouping: replace_children_if_necessary(step, vec![input])?, rooms }));
        }
        if grows {
            return Ok(Transformed::yes(crate::grown::asks(step, input, &left)?));
        }
        done(replace_children_if_necessary(step, vec![input])?)
    })
    .data()
}

const STEP: &str = "a step of the question";

/// How many times over there is to be room for what a step makes of rows that
/// make so much that few are given it at a time. One part of a step alone was
/// seen to hold two to four times what it makes of a row: the text as it grows,
/// and what a grouping or a sort keeps of it. Of sixteen, which all are at one
/// when the question is refused and end it first, a count of different texts of
/// 11 MB each ended a reader of 8 GiB in 9 of 20 runs with room for 3, in one
/// with room for 6, and in none with room for 10. The parts wait for it in turn.
///
/// What it costs: such a step goes on in fewer parts at a time where the reader
/// has not that much left, and is refused where one row's is more than a tenth
/// of what the reader may hold, 768 MiB of 8 GiB. And it is a floor and no
/// bound: the same count over another table ended a reader in 2 of 30 runs with
/// it.
const COPIES: u64 = 10;

/// `merge`, without what stands in its order that is of nothing but constants
/// and long: it puts no row before another, and is laid beside each to compare
/// them. Nothing where there is none.
fn by_no_long_constant(merge: &SortPreservingMergeExec) -> Option<Arc<dyn ExecutionPlan>> {
    let is_long = |by: &PhysicalSortExpr| match by.expr.downcast_ref::<Literal>() {
        Some(one) => long(one.value()) >= LONG,
        None => {
            let mut makes = false;
            let _ = by.expr.apply(|part| {
                makes |= crate::reckoned::makes_more(part).is_some();
                Ok(if makes { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
            });
            makes && collect_columns(&by.expr).is_empty() && !is_volatile(&by.expr)
        }
    };
    let (long, by): (Vec<_>, Vec<_>) = merge.expr().iter().cloned().partition(is_long);
    // One is to be there, and any that is the same for each row does.
    let none = || long.first().map(|by| PhysicalSortExpr { expr: Arc::new(Literal::new(ScalarValue::Int64(Some(0)))), options: by.options });
    let by = if by.is_empty() { none().into_iter().collect() } else { by };
    let by = LexOrdering::new(by).filter(|_| !long.is_empty())?;
    Some(Arc::new(SortPreservingMergeExec::new(by, merge.input().clone()).with_fetch(merge.fetch())))
}

/// A constant of so many bytes is a long one.
const LONG: f64 = 65536.0;

/// Its input, as many rows at a time as the step over it makes `most` bytes
/// of, and one at the least.
#[derive(Debug)]
struct FewRows {
    input: Arc<dyn ExecutionPlan>,
    makes: Arc<Makes>,
    most: u64,
    left: Arc<Left>,
}

impl FewRows {
    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let (schema, makes, most, left) = (input.schema(), self.makes.clone(), self.most, self.left.clone());
        // Its input, what is left of the batch in hand, and the room for what the
        // step is making of the rows it was given last, until it asks for more.
        // And as many rows as are looked at first: no more than twice those that
        // were given last, or each cut would go through all that are left.
        let at = (input.fuse(), None::<RecordBatch>, None::<Room>, SoFar::default(), usize::MAX);
        let few = futures::stream::try_unfold(at, move |(mut input, mut rest, room, mut so_far, mut first)| {
            let (makes, left) = (makes.clone(), left.clone());
            async move {
                drop(room);
                // A piece of the batch in hand is made with no wait for any
                // other: the thread is given up between pieces now and then, as
                // a task that waits does, so that others run, and a question
                // given up ends here, not once the rest of its batch is made.
                tokio::task::coop::consume_budget().await;
                let batch = match rest.take() {
                    Some(batch) => batch,
                    None => match input.next().await {
                        Some(batch) => batch?,
                        None => return Ok(None),
                    },
                };
                let tried = batch.num_rows().min(first);
                let mut rows = tried;
                let mut made = makes.of(&batch.slice(0, rows), &so_far, Look::No)?;
                if made.0 > most {
                    made = makes.of(&batch.slice(0, rows), &so_far, Look::Some)?;
                }
                // By halves: the long rows may lie together.
                while made.0 > most && rows > 1 {
                    rows = rows.div_ceil(2);
                    made = makes.of(&batch.slice(0, rows), &so_far, Look::Some)?;
                }
                if rows < tried || rows == first {
                    first = rows.saturating_mul(2);
                }
                so_far = made.1;
                let few = batch.slice(0, rows);
                let room = match (&*makes, rows < batch.num_rows() || made.0 > most) {
                    (Makes::OfEach(_), true) => left.room_in_turn(STEP, made.0.saturating_mul(COPIES)).await,
                    _ => left.room(STEP, made.0),
                };
                let room = room.map_err(|why| makes.asks_too_much(&few, &left).map_or(why, |why| DataFusionError::External(Box::new(why))))?;
                if rows < batch.num_rows() {
                    rest = Some(batch.slice(rows, batch.num_rows() - rows));
                }
                Ok(Some((few, (input, rest, Some(room), so_far, first))))
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, few)))
    }
}

as_its_input!(FewRows, input, |this, input| FewRows { input, makes: this.makes.clone(), most: this.most, left: this.left.clone() });

/// What each stream of a grouping has asked for what it gathers.
type Rooms = Arc<[Mutex<Option<Room>>]>;

/// The input of a grouping that gathers, or of windows that do: what it is to
/// hold of each batch is asked for before it is given it, and so is what it is
/// to make of it to hand it on.
#[derive(Debug)]
struct Gathered {
    input: Arc<dyn ExecutionPlan>,
    makes: Arc<Makes>,
    /// How many times over it is asked for; and how many of those are held by
    /// the time the next is.
    times: u64,
    held: u64,
    left: Arc<Left>,
    rooms: Rooms,
}

impl Gathered {
    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let (schema, makes, left, rooms, times, held) = (input.schema(), self.makes.clone(), self.left.clone(), self.rooms.clone(), self.times, self.held);
        // What it was given last is held by the time it asks for more.
        let (mut last, mut so_far) = (0, SoFar::default());
        let what = if matches!(*self.makes, Makes::OfAllBefore(_)) { WINDOWS } else { GATHERS };
        let gathered = input.map(move |batch| {
            let batch = batch?;
            let (bytes, with) = makes.of(&batch, &so_far, Look::All)?;
            so_far = with;
            let mut room = rooms[partition].lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(room) = room.as_mut() {
                room.less(std::mem::replace(&mut last, bytes.saturating_mul(held)));
                room.more(what, bytes.saturating_mul(times))?;
            } else {
                (last, *room) = (bytes.saturating_mul(held), Some(left.room(what, bytes.saturating_mul(times))?));
            }
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, gathered)))
    }
}

const GATHERS: &str = "a step that gathers values";

const WINDOWS: &str = "a window";

as_its_input!(Gathered, input, |this, input| Gathered { input, makes: this.makes.clone(), times: this.times, held: this.held, left: this.left.clone(), rooms: this.rooms.clone() });

/// A step that gathers. What it asked for is taken back once it has handed
/// on all it gathered, or is let go of, and not when its input is.
#[derive(Debug)]
struct Gathers {
    grouping: Arc<dyn ExecutionPlan>,
    rooms: Rooms,
}

impl Gathers {
    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        struct Held(Rooms, usize);
        impl Drop for Held {
            fn drop(&mut self) {
                if let Some(room) = self.0.get(self.1) {
                    *room.lock().unwrap_or_else(PoisonError::into_inner) = None;
                }
            }
        }
        let held = Held(self.rooms.clone(), partition);
        let groups = self.grouping.execute(partition, context)?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            groups.schema(),
            groups.map(move |batch| {
                let _held = &held;
                batch
            }),
        )))
    }
}

as_its_input!(Gathers, grouping, |this, grouping| Gathers { grouping, rooms: this.rooms.clone() });

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

    const MIB: u64 = 1 << 20;

    /// A reader's room of `full` MiB of which nothing is held, and steps that
    /// make `batch` MiB of a batch.
    fn left(full: u64, batch: u64) -> Arc<Left> {
        Left::of(full * MIB, 0, batch * MIB, || 0, || {})
    }

    /// The rows of `sql`, with what a step may make asked of `left`, and the
    /// plan they were made by.
    async fn rows(sql: &str, left: &Arc<Left>, streams: usize) -> (Result<Vec<RecordBatch>>, String) {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(streams).with_extension(left.clone()));
        crate::reckoned::register(&ctx, left).unwrap();
        let asked = ctx.sql(sql).await.unwrap();
        let task = Arc::new(asked.task_ctx());
        let plan = few_rows(asked.create_physical_plan().await.unwrap(), &task).unwrap();
        let said = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        (datafusion::physical_plan::collect(plan, task).await, said)
    }

    async fn plain(sql: &str) -> Vec<RecordBatch> {
        SessionContext::new().sql(sql).await.unwrap().collect().await.unwrap()
    }

    fn whole(rows: &[RecordBatch]) -> RecordBatch {
        arrow::compute::concat_batches(&rows[0].schema(), rows).unwrap()
    }

    #[tokio::test]
    async fn a_step_that_makes_much_of_each_row_is_given_as_many_as_make_a_batch() {
        let left = left(1000, 1);
        let columns = |many: usize| (0..many).map(|at| format!("value + {at} as c{at}")).collect::<Vec<_>>().join(", ");
        for (sql, most) in [
            // 8,000 bytes a row: 131 rows a mebibyte.
            (format!("select {} from range(0, 20000)", columns(1000)), 131),
            // A text of a thousand bytes that is made in each of a hundred columns, beside one of a row of 200,000.
            (format!("select {} from (select value, repeat('x', case when value = 9000 then 200000 else 1000 end) as t from range(0, 10000))", (0..100).map(|at| format!("t || '{at}' as c{at}")).collect::<Vec<_>>().join(", ")), 10),
        ] {
            let (got, plan) = rows(&sql, &left, 1).await;
            let got = got.unwrap();
            assert!(plan.contains("FewRows"), "{plan}");
            assert!(got.iter().all(|rows| rows.num_rows() <= most), "{}", got.iter().map(|rows| rows.num_rows()).max().unwrap());
            assert_eq!(whole(&got), whole(&plain(&sql).await));
            assert_eq!(left.promised(), 0);
        }
        // What a call makes is told by its constants, or by what it is given:
        // of a hundred columns that hold a letter and are to be of a thousand.
        for (call, most) in [
            ("repeat(#, 1000)", 10),
            ("repeat(#, 1000 + value % 9)", 10),
            ("lpad(#, 1000)", 10),
            ("replace(#, #, repeat('y', 1000))", 10),
            // It is found in five of the hundred.
            ("replace(#, chr(cast(97 + value % 20 as int)), repeat('y', 1000))", 200),
            ("regexp_replace(#, '[a-z]', repeat('y', 1000))", 10),
            ("array_to_string([#, #], repeat('y', 1000))", 10),
            ("concat_ws(repeat('y', 1000), #, #)", 10),
            ("range(ascii(#), ascii(#) + 125)", 10),
            // The same of each of the hundred is made once.
            ("range(value, value + 125)", 1024),
            ("translate(repeat(#, 1000), 'a', 'b')", 10),
            ("upper(repeat(#, 1000))", 10),
            // Little, though each of ten could be a thousand times the last by its words.
            ("replace(replace(replace(#, 'A', repeat('y', 1000)), 'B', repeat('y', 1000)), 'C', repeat('y', 1000))", 1024),
            ("repeat(#, 1)", 2048),
        ] {
            let sql = format!("select {} from range(0, 2048)", (0..100).map(|at| format!("{} as c{at}", call.replace('#', &format!("chr(cast(97 + (value + {at}) % 20 as int))")))).collect::<Vec<_>>().join(", "));
            let got = rows(&sql, &left, 1).await.0.unwrap();
            let given = got.iter().map(|rows| rows.num_rows()).max().unwrap();
            assert!(given <= most && given * 4 > most, "{call}: {given}");
            assert_eq!(whole(&got), whole(&plain(&sql).await), "{call}");
            assert_eq!(left.promised(), 0);
        }
        // And where a number is all that is kept of what a call makes. All the
        // texts of either are more than a column may hold, which is 2 GiB.
        for sql in [
            "select max(length(repeat('x', 50000000 + value))) as m, count(*) as n from range(0, 50)",
            "select value % 2 as k, sum(length(repeat(chr(cast(97 + value % 20 as int)), 1000000 + value))) as m from range(0, 3000) group by 1 order by 1",
            "select sum(case when repeat('x', 1000000 + value) like '%y%' then 1 else 2 end) as m from range(0, 3000)",
        ] {
            let (got, plan) = rows(sql, &left, 1).await;
            assert!(plan.contains("FewRows"), "{plan}");
            assert_eq!(whole(&got.unwrap()).num_rows(), if sql.contains("group") { 2 } else { 1 }, "{sql}");
            assert_eq!((left.promised(), left.refused()), (0, 0));
        }
        // One that makes little of them is given what it was, and so is one that hands on what it is given.
        for sql in ["select value + 1 as a, value + 2 as b from range(0, 20000)", "select value as a from range(0, 20000)", "select count(*) as n from range(0, 20000)"] {
            let (got, plan) = rows(sql, &left, 1).await;
            assert!(!plan.contains("FewRows") && !plan.contains("Gathered"), "{plan}");
            assert_eq!(whole(&got.unwrap()), whole(&plain(sql).await));
        }
        // More threads are to make less each, down to a mebibyte.
        assert_eq!((left.batch(1), super::tests::left(1000, 32).batch(1), super::tests::left(1000, 32).batch(4), super::tests::left(1000, 32).batch(1000)), (MIB, 32 * MIB, 1000 * MIB / 64, MIB));
        // What there is no room for though it is of one row is refused before it is made.
        let sql = format!("select {} from (select repeat('x', 1000000) as t from range(0, 2))", (0..80).map(|at| format!("t || '{at}' as c{at}")).collect::<Vec<_>>().join(", "));
        let said = |rows: Result<Vec<RecordBatch>>| match rows {
            Err(DataFusionError::External(why)) => why.downcast_ref::<Refused>().expect("refused").to_string(),
            other => panic!("{:?}", other.map(|rows| rows.len())),
        };
        let small = super::tests::left(150, 1);
        let why = said(rows(&sql, &small, 1).await.0);
        assert!(why.starts_with("a step of the question was to make "), "{why}");
        assert_eq!((small.promised(), small.refused()), (0, 1));
        rows(&sql, &left, 1).await.0.unwrap();
        // One value of more than any may be is the asker's: fewer rows do not mend it.
        for (sql, says) in [
            ("select max(length(repeat('ab', 2000000000 + value))) as m from range(0, 3)", "repeat was asked for a text of 4000000000 bytes, and one is of no more than 2147483647"),
            ("select max(length(repeat('ab', 200000000 + value))) as m from range(0, 3)", "repeat was asked for one value of 400000000 bytes, and this reader makes none of more than 33554432 (--longest-value-mib)"),
        ] {
            let small = Left::of(150 * MIB, 32 * MIB, MIB, || 0, || {});
            match rows(sql, &small, 1).await.0 {
                Err(DataFusionError::External(why)) => assert!(matches!(why.downcast_ref::<Refused>(), Some(Refused::Question(why)) if why == says), "{why}"),
                other => panic!("{:?}", other.map(|rows| rows.len())),
            }
            assert_eq!(small.promised(), 0);
        }
    }

    /// A call in a branch of a `case` makes nothing of the rows that do not take
    /// that branch, and is reckoned for those that do: in 1.0.3 as it was first
    /// made, for every row, and one that no row takes was refused or given its
    /// rows one at a time.
    #[tokio::test]
    async fn a_call_in_a_branch_of_a_case_is_reckoned_for_the_rows_that_take_it() {
        let left = left(1000, 1);
        // The rows given at a time, of a step that makes a text of a megabyte of
        // so many of 5,000 rows, by the branches it stands in.
        for (sql, most, least) in [
            ("case when value > 100000 then repeat('x', 1000000 + value) else 'y' end", 5000, 5000),
            ("case when value < 0 then 'y' when value < 100000 then 'z' else lpad('x', 1000000 + value) end", 5000, 5000),
            ("case value % 3 when 7 then repeat('x', 1000000 + value) else 'y' end", 5000, 5000),
            ("case when value >= 0 then case when value < 0 then repeat('x', 1000000 + value) end end", 5000, 5000),
            // Five rows of the 5,000 take it, each given with those beside it.
            ("case when value % 1000 = 0 then repeat('x', 1000000 + value % 7) else 'y' end", 1250, 300),
            ("case when value % 1000 <> 0 then 'y' else repeat('x', 1000000 + value % 7) end", 1250, 300),
            ("case value % 1000 when 0 then repeat('x', 1000000 + value % 7) else 'y' end", 1250, 300),
            ("case when value % 2 = 0 then case when value % 1000 = 0 then repeat('x', 1000000 + value % 7) end end", 1250, 300),
            // A condition that is worked out of rows that the one before it did not take.
            ("case when value % 1000 = 0 then 'y' when 1 / (value % 1000) = 1 then repeat('x', 1000000 + value % 7) else 'z' end", 1250, 300),
        ] {
            let sql = format!("select {sql} as s from range(0, 5000)");
            let (got, plan) = rows(&sql, &left, 1).await;
            let got = got.unwrap();
            assert!(plan.contains("FewRows"), "{plan}");
            let given = got.iter().map(|rows| rows.num_rows()).max().unwrap();
            assert!(given <= most && given >= least, "{sql}: {given}");
            assert_eq!(whole(&got), whole(&plain(&sql).await), "{sql}");
            assert_eq!((left.promised(), left.refused()), (0, 0));
        }
        // One value of more than any may be, where no row comes to it.
        for sql in ["select case when value < 0 then repeat('x', 3000000000) else 'none' end as s from range(0, 3)", "select case when count(*) < 0 then length(repeat('x', 3000000000)) else count(*) end as n from range(0, 3)"] {
            let got = rows(sql, &left, 1).await.0.unwrap_or_else(|why| panic!("{sql}: {why}"));
            assert_eq!(whole(&got), whole(&plain(sql).await), "{sql}");
        }
    }

    /// A `case` whose condition calls one that makes much is not worked out to
    /// find the rows of a branch, which would make that call of all the rows at
    /// once: the call in the branch is reckoned for all of them, as of no `case`.
    #[tokio::test]
    async fn a_case_whose_condition_makes_much_is_not_worked_out_for_its_branches() {
        // 75 MB of the condition's texts of the 5,000 rows, 16 KB of each.
        let left = left(40, 1);
        for sql in [
            "select case when length(repeat(cast(value as varchar), 4000)) > 1 then repeat(cast(value as varchar), 100) else 'y' end as s from range(0, 5000)",
            "select case length(repeat(cast(value as varchar), 4000)) when 0 then 'y' else repeat(cast(value as varchar), 100) end as s from range(0, 5000)",
            // One that only puts together what it is given, beside a long text.
            "select case when length(concat(cast(value as varchar), repeat('x', 16000))) > 1 then repeat(cast(value as varchar), 100) else 'y' end as s from range(0, 5000)",
        ] {
            let (got, plan) = rows(sql, &left, 1).await;
            assert!(plan.contains("FewRows"), "{plan}");
            assert_eq!(whole(&got.unwrap()), whole(&plain(sql).await), "{sql}");
            // Nor was any of it asked for, and refused, to find those rows.
            assert_eq!((left.promised(), left.refused()), (0, 0), "{sql}");
        }
    }

    /// A step given a batch a few rows at a time gives up its thread between
    /// them now and then, as a task that waits does: one that is given up is
    /// ended there, and others run meanwhile.
    #[tokio::test]
    async fn a_step_given_few_rows_gives_up_its_thread_between_them() {
        // A row of 1.2 MB at a time, of one batch of 300.
        let left = left(1000, 1);
        let sql = "select repeat(cast(value + 100 as varchar), 400000) as s from range(0, 300)";
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1).with_extension(left.clone()));
        crate::reckoned::register(&ctx, &left).unwrap();
        let asked = ctx.sql(sql).await.unwrap();
        let task = Arc::new(asked.task_ctx());
        let plan = few_rows(asked.create_physical_plan().await.unwrap(), &task).unwrap();
        assert!(datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string().contains("FewRows"));
        let mut rows = plan.execute(0, task).unwrap();
        let (mut given, mut times, mut waited) = (0, 0, 0);
        loop {
            match futures::poll!(rows.next()) {
                std::task::Poll::Ready(Some(batch)) => (given, times) = (given + batch.unwrap().num_rows(), times + 1),
                std::task::Poll::Ready(None) => break,
                std::task::Poll::Pending => {
                    waited += 1;
                    tokio::task::yield_now().await;
                }
            }
        }
        assert_eq!(given, 300);
        assert!(times >= 150 && waited >= 1, "{times} pieces, {waited} times given up");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_step_given_few_rows_has_room_for_the_copies_of_what_it_makes_and_its_parts_take_turns() {
        // Ten million bytes of each of eight rows, on four threads.
        let sql = "select max(repeat(chr(cast(97 + value as int)), 10000000)) as m from range(0, 8)";
        let left = |full: u64| Left::of(full * MIB, 100 * MIB, 32 * MIB, || 0, || {});
        let none = left(90);
        let why = rows(sql, &none, 1).await.0.expect_err("answered").to_string();
        assert!(why.contains("a step of the question was to make 96 MiB"), "{why}");
        // There is room for one of them at a time, and four parts that ask at once.
        let one = left(120);
        let parts = (0..4).map(|at| format!("select value from range({}, {})", at * 6, at * 6 + 6)).collect::<Vec<_>>().join(" union all ");
        let sql = sql.replace("range(0, 8)", &format!("({parts})"));
        let (got, plan) = rows(&sql, &one, 4).await;
        assert!(plan.contains("FewRows") && plan.contains("UnionExec"), "{plan}");
        assert_eq!(whole(&got.unwrap()), whole(&plain(&sql).await));
        assert_eq!((one.promised(), one.refused()), (0, 0));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_long_constant_is_not_laid_beside_the_rows_that_a_merge_compares() {
        let left = left(1000, 32);
        let text = "translate(repeat('a', 1000000), 'a', 'b')";
        for (by, stays) in [(format!("{text}, value desc"), "[value@0 DESC]"), (format!("value % 7, {text} desc, value"), "value@0 ASC NULLS LAST]")] {
            let sql = format!("select value from (select value from range(0, 5000) union all select value from range(5000, 10000)) order by {by} limit 9");
            let (got, plan) = rows(&sql, &left, 4).await;
            assert!(plan.contains("SortPreservingMergeExec") && plan.contains(stays) && !plan.contains("bbbb"), "{}", &plan[..plan.len().min(2000)]);
            assert_eq!(whole(&got.unwrap()), whole(&plain(&sql).await), "{by}");
        }
        // One that stands alone, or that is short or no constant, and an order is an order still.
        let of = |by: Vec<Arc<dyn PhysicalExpr>>| {
            let empty = Arc::new(datafusion::physical_plan::empty::EmptyExec::new(Arc::new(Schema::empty())));
            SortPreservingMergeExec::new(LexOrdering::new(by.into_iter().map(PhysicalSortExpr::new_default)).unwrap(), empty).with_fetch(Some(3))
        };
        let text = |bytes: usize| Arc::new(Literal::new(ScalarValue::from("b".repeat(bytes)))) as Arc<dyn PhysicalExpr>;
        let alone = by_no_long_constant(&of(vec![text(70000)])).unwrap();
        let alone = alone.downcast_ref::<SortPreservingMergeExec>().unwrap();
        assert_eq!((alone.expr().to_string().as_str(), alone.fetch()), ("0 ASC", Some(3)));
        assert!(by_no_long_constant(&of(vec![text(60000), Arc::new(Column::new("a", 0))])).is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_grouping_gathers_is_asked_for_before_it_is_held_and_until_it_is_handed_on() {
        // Forty million bytes of text, of seven groups.
        const TEXTS: &str = "(select value, value % 7 as k, repeat(chr(cast(97 + value % 20 as int)), 1000) as t, chr(cast(97 + value % 20 as int)) as c from range(0, 40000))";
        // The last makes them itself.
        for (gathers, streams) in [("string_agg(t, ',')", 1), ("string_agg(t, ',')", 4), ("array_agg(t)", 1), ("array_agg(t)", 4), ("string_agg(repeat(c, 1000), ',')", 2)] {
            let sql = |by: &str| format!("select max({}) as n from (select k, {gathers} as l from {TEXTS} group by {by})", if gathers.starts_with("array") { "array_length(l)" } else { "length(l)" });
            for by in ["k", "k, k + 1"] {
                let sql = sql(by);
                let (enough, small) = (left(1000, 32), left(30, 32));
                let (got, plan) = rows(&sql, &enough, streams).await;
                assert!(plan.contains("Gathered") && plan.contains("Gathers"), "{plan}");
                assert_eq!(whole(&got.unwrap()), whole(&plain(&sql).await));
                let why = rows(&sql, &small, streams).await.0.expect_err("answered").to_string();
                assert!(why.contains("a step that gathers values was to make "), "{why}");
                assert_eq!((enough.promised(), enough.refused()), (0, 0), "{sql}");
                // The other threads' streams are let go of a moment later.
                let began = std::time::Instant::now();
                while small.promised() > 0 {
                    assert!(began.elapsed().as_secs() < 10, "{sql}: {} are promised", small.promised());
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            }
        }
        // It stays asked for once the input has ended, until the groups are handed on.
        static MOST: AtomicU64 = AtomicU64::new(0);
        let left = left(1000, 32);
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1).with_extension(left.clone()));
        let asked = ctx.sql(&format!("select value, string_agg(t, ',') as l from {TEXTS} group by value")).await.unwrap();
        let task = Arc::new(asked.task_ctx());
        let plan = few_rows(asked.create_physical_plan().await.unwrap(), &task).unwrap();
        let mut groups = plan.execute(0, task).unwrap();
        while let Some(rows) = groups.next().await {
            assert!(rows.unwrap().num_rows() > 0);
            MOST.fetch_max(left.promised(), SeqCst);
        }
        assert!(MOST.load(SeqCst) >= 40_000_000, "{MOST:?}");
        drop(groups);
        assert_eq!(left.promised(), 0);
        // A window of a partition gives each of its rows all of them, or all before it.
        for (over, node) in [("partition by k", "Gathered"), ("partition by k order by value", "FewRows"), ("order by value", "FewRows")] {
            let sql = format!("select max(length(l)) as m, count(*) as n from (select string_agg(cast(value as varchar), ',') over ({over}) as l from (select value, value % 7 as k from range(0, 20000)))");
            let (enough, small) = (super::tests::left(1000, 1), super::tests::left(20, 1));
            let (got, plan) = rows(&sql, &enough, 2).await;
            assert!(plan.contains(node), "{plan}");
            assert_eq!(whole(&got.unwrap()), whole(&plain(&sql).await), "{sql}");
            if node == "Gathered" {
                let why = rows(&sql, &small, 2).await.0.expect_err("answered").to_string();
                assert!(why.contains("a window was to make "), "{why}");
            } else {
                assert_eq!(whole(&rows(&sql, &small, 2).await.0.unwrap()), whole(&plain(&sql).await), "{sql}");
            }
        }
        // As many rows at a time as make a batch, with what came before them.
        let (got, _) = rows("select string_agg(cast(value as varchar), ',') over (order by value) as l from range(0, 5000)", &super::tests::left(1000, 1), 1).await;
        let got = got.unwrap();
        assert_eq!(got.iter().map(|rows| rows.num_rows()).sum::<usize>(), 5000);
        assert!(got.iter().all(|rows| rows.num_rows() == 1 || bytes_of(rows.column(0)) as u64 <= 2 * MIB), "{:?}", got.iter().map(|rows| (rows.num_rows(), bytes_of(rows.column(0)))).collect::<Vec<_>>());
        // One that keeps a single value of a group, or counts them, gathers none.
        let (_, plan) = rows(&format!("select k, max(t) as m, count(distinct t) as n from {TEXTS} group by k"), &left, 2).await;
        assert!(!plan.contains("Gathered"), "{plan}");
    }

    #[tokio::test]
    async fn a_grouping_that_holds_values_is_told_by_what_it_holds_and_takes_few_lists_at_a_time() {
        // 40 MB of texts are given to it, and it keeps twenty.
        let few = "select value % 3 k, count(*) n, array_length(array_agg(distinct repeat(chr(cast(97 + value % 20 as int)), 1000))) l from range(0, 40000) group by 1 order by 1";
        for streams in [1, 4] {
            let left = left(20, 1);
            assert_eq!(whole(&rows(few, &left, streams).await.0.unwrap()), whole(&plain(few).await));
            assert_eq!((left.promised(), left.refused()), (0, 0));
        }
        // The lists of 40 groups from each of four threads: 16 MB of texts, of
        // which no step may make more than 8 MiB at one time.
        let many = "select value % 40 k, count(distinct lpad(cast(value as varchar), 40)) a, count(distinct value) b from range(0, 400000) group by 1 order by 1";
        let left = left(40, 4);
        let (got, plan) = rows(many, &left, 4).await;
        assert_eq!(whole(&got.unwrap()), whole(&plain(many).await), "{plan}");
        assert_eq!((left.promised(), left.refused()), (0, 0));
    }

    #[tokio::test]
    async fn a_window_is_asked_for_the_rows_it_keeps_and_for_an_array_of_each_partition() {
        let over = |by: &str| format!("select max(n) as n, sum(s) as s, count(*) as c from (select count(*) over (partition by {by}) as n, sum(value) over (partition by {by}) as s from range(0, 100000))");
        // Two arrays of each of 100,000 partitions, of 300 bytes and one number.
        for (full, fits) in [(80, true), (45, false)] {
            let left = left(full, 1);
            let got = rows(&over("value"), &left, 1).await.0;
            match got {
                Ok(got) => assert!(fits && whole(&got) == whole(&plain(&over("value")).await)),
                Err(why) => assert!(!fits && why.to_string().contains("a window was to make"), "{why}"),
            }
            assert_eq!(left.promised(), 0);
        }
        // And of five next to nothing: the rows once more.
        let left = left(10, 1);
        assert_eq!(whole(&rows(&over("value % 5"), &left, 1).await.0.unwrap()), whole(&plain(&over("value % 5")).await));
    }
}
