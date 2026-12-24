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
//! the batch in hand has. So the batches given to a step that may make much are
//! cut to as many rows as it makes [`crate::asked::Left::batch`] bytes of
//! ([`FewRows`]). That copies nothing, and it is asked for besides where it is
//! much still, as one row's may be ([`crate::asked::Left::room`]).
//!
//! Functions that make more than they are given ask themselves
//! ([`crate::reckoned`]).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Schema};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateInputMode};
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties};
use futures::StreamExt;

use crate::asked::{Left, Room};
use crate::provider::as_its_input;

/// What a step makes of a row: so many bytes whatever the row holds, and so
/// many times what it holds in some of its columns.
#[derive(Debug, Clone, Default, PartialEq)]
struct Row {
    bytes: f64,
    of: BTreeMap<usize, f64>,
}

impl Row {
    fn add(&mut self, other: &Row, times: f64) {
        self.bytes += other.bytes * times;
        for (column, of) in &other.of {
            *self.of.entry(*column).or_default() += of * times;
        }
    }

    /// Of `batch`, all its rows together.
    fn of(&self, batch: &RecordBatch) -> u64 {
        let texts: f64 = self.of.iter().map(|(column, times)| batch.columns().get(*column).map_or(0.0, |column| bytes_of(column) as f64 * times)).sum();
        (self.bytes * batch.num_rows() as f64 + texts) as u64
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
/// came.
fn made_of(expr: &Arc<dyn PhysicalExpr>, schema: &Schema, all: &mut Row) -> Result<Row> {
    if let Some(column) = expr.downcast_ref::<Column>() {
        let fixed = schema.fields().get(column.index()).and_then(|field| width(field.data_type()));
        return Ok(match fixed {
            Some(width) => Row { bytes: width as f64, ..Row::default() },
            None => Row { bytes: 0.0, of: [(column.index(), 1.0)].into() },
        });
    }
    if let Some(one) = expr.downcast_ref::<Literal>() {
        return Ok(Row { bytes: long(one.value()), ..Row::default() });
    }
    let given = expr.children().into_iter().map(|child| made_of(child, schema, all)).collect::<Result<Vec<_>>>()?;
    let mut its = Row::default();
    match width(&expr.data_type(schema)?) {
        // It is kept no longer than the next is made of it.
        Some(width) => its.bytes = width as f64,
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
    let mut asked: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
    if let Some(step) = step.downcast_ref::<ProjectionExec>() {
        asked.extend(step.expr().iter().map(|asked| asked.expr.clone()));
    } else if let Some(step) = step.downcast_ref::<AggregateExec>() {
        asked.extend(step.group_expr().expr().iter().map(|(asked, _)| asked.clone()));
        if step.mode().input_mode() == AggregateInputMode::Raw {
            asked.extend(step.aggr_expr().iter().flat_map(|gathered| gathered.expressions()));
        }
    }
    asked.retain(|asked| !asked.is::<Column>());
    if asked.is_empty() {
        return Ok(None);
    }
    let (schema, mut all) = (step.children()[0].schema(), Row::default());
    for asked in &asked {
        let its = made_of(asked, &schema, &mut all)?;
        // A text is in it by now; a number, or a constant put beside each row, is not.
        if asked.is::<Literal>() || width(&asked.data_type(&schema)?).is_some() {
            all.add(&its, 1.0);
        }
    }
    Ok(Some(all))
}

/// `plan`, with fewer rows at a time given to the steps that may make more
/// than a batch is to hold of them. One that cannot is given what it was, and
/// so is every step of a plan with none that may.
pub(crate) fn few_rows(plan: Arc<dyn ExecutionPlan>, task: &TaskContext) -> Result<Arc<dyn ExecutionPlan>> {
    let Some(left) = task.session_config().get_extension::<Left>() else { return Ok(plan) };
    let rows = task.session_config().batch_size();
    plan.transform_up(|step| {
        let most = left.batch(step.output_partitioning().partition_count());
        let Some(row) = made_by(&step)?.filter(|row| !row.of.is_empty() || row.bytes * rows as f64 > most as f64) else { return Ok(Transformed::no(step)) };
        let input = match step.children().as_slice() {
            [input] => Arc::new(FewRows { input: Arc::clone(input), row: Arc::new(row), most, left: left.clone() }),
            _ => return Ok(Transformed::no(step)),
        };
        Ok(Transformed::yes(replace_children_if_necessary(step, vec![input])?))
    })
    .data()
}

/// Its input, as many rows at a time as the step over it makes `most` bytes
/// of, and one at the least.
#[derive(Debug)]
struct FewRows {
    input: Arc<dyn ExecutionPlan>,
    row: Arc<Row>,
    most: u64,
    left: Arc<Left>,
}

impl FewRows {
    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let (schema, row, most, left) = (input.schema(), self.row.clone(), self.most, self.left.clone());
        let mut input = input.fuse();
        // What is left of the batch in hand; and the room for what the step is
        // making of the rows it was given last, until it asks for more.
        let (mut rest, mut _room) = (None::<RecordBatch>, None);
        let cut = move |batch: RecordBatch, rest: &mut Option<RecordBatch>| -> Result<(RecordBatch, Room)> {
            let (mut rows, mut made) = (batch.num_rows(), row.of(&batch));
            // By halves: the long rows may lie together.
            while made > most && rows > 1 {
                rows = rows.div_ceil(2);
                made = row.of(&batch.slice(0, rows));
            }
            let room = left.room("a step of the question", made)?;
            if rows < batch.num_rows() {
                *rest = Some(batch.slice(rows, batch.num_rows() - rows));
            }
            Ok((batch.slice(0, rows), room))
        };
        let few = futures::stream::poll_fn(move |cx| {
            _room = None;
            let batch = match rest.take() {
                Some(batch) => batch,
                None => match futures::ready!(input.poll_next_unpin(cx)) {
                    Some(Ok(batch)) => batch,
                    ended => return std::task::Poll::Ready(ended),
                },
            };
            std::task::Poll::Ready(Some(cut(batch, &mut rest).map(|(few, room)| {
                _room = Some(room);
                few
            })))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, few)))
    }
}

as_its_input!(FewRows, input, |this, input| FewRows { input, row: this.row.clone(), most: this.most, left: this.left.clone() });

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asked::Refused;
    use datafusion::prelude::{SessionConfig, SessionContext};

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
        // One that makes little of them is given what it was, and so is one that hands on what it is given.
        for sql in ["select value + 1 as a, value + 2 as b from range(0, 20000)", "select value as a from range(0, 20000)", "select count(*) as n from range(0, 20000)"] {
            let (got, plan) = rows(sql, &left, 1).await;
            assert!(!plan.contains("FewRows"), "{plan}");
            assert_eq!(whole(&got.unwrap()), whole(&plain(sql).await));
        }
        // More threads are to make less each, down to a mebibyte.
        assert_eq!((left.batch(1), super::tests::left(1000, 32).batch(1), super::tests::left(1000, 32).batch(4), super::tests::left(1000, 32).batch(1000)), (MIB, 32 * MIB, 1000 * MIB / 64, MIB));
        // What there is no room for though it is of one row is refused before it is made.
        let sql = format!("select {} from (select repeat('x', 1000000) as t from range(0, 2))", (0..200).map(|at| format!("t || '{at}' as c{at}")).collect::<Vec<_>>().join(", "));
        let said = |rows: Result<Vec<RecordBatch>>| match rows {
            Err(DataFusionError::External(why)) => why.downcast_ref::<Refused>().expect("refused").to_string(),
            other => panic!("{:?}", other.map(|rows| rows.len())),
        };
        let small = super::tests::left(150, 1);
        let why = said(rows(&sql, &small, 1).await.0);
        assert!(why.starts_with("a step of the question was to make "), "{why}");
        assert_eq!((small.promised(), small.refused()), (0, 1));
        rows(&sql, &left, 1).await.0.unwrap();
    }
}
