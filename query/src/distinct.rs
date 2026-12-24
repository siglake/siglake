//! `count(distinct ...)`, in little more memory than the values are.
//!
//! DataFusion keeps the different values of a group in a table that doubles, and
//! says what that holds once it has: and a table that doubles is there twice.
//! For numbers it is a small one. For ids it has none of its own, and keeps each
//! as it does a constant, in an allocation beside the table: some 150 bytes for
//! a trace's id. The trace ids and the span ids of 125 million rows ended a
//! reader of 8 GiB so.
//!
//! Here the ids of all groups lie one after another, and so do texts
//! ([`Found`]), and a table says where each is; and whole numbers are kept in
//! DataFusion's table ([`Numbers`]). Before either grows it is asked whether the
//! reader has that much left ([`crate::asked`]). What is handed on from one step
//! to the next is what DataFusion's own is, so that either takes the other's.
//! The other types are DataFusion's to count.

use std::hash::BuildHasher;
use std::sync::Arc;

use arrow::array::{make_array, Array, ArrayData, ArrayRef, AsArray, BooleanArray, Int64Array, ListArray};
use arrow::buffer::{Buffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::hash_utils::RandomState;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupSelection, GroupsAccumulator, Signature};
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::ExecutionPlan;

use crate::asked::{Left, Room, LEAST};

/// The bytes of each value of a type that is counted here, 0 where they differ
/// (texts); and none of one that is not.
fn width(of: &DataType) -> Option<usize> {
    match of {
        DataType::FixedSizeBinary(bytes @ 1..=64) => Some(*bytes as usize),
        DataType::Utf8 => Some(0),
        _ => None,
    }
}

/// Whether it is of a type of which DataFusion has a table for all groups.
fn is_number(of: &DataType) -> bool {
    matches!(of, DataType::Int32 | DataType::Int64 | DataType::UInt32 | DataType::UInt64)
}

/// `step` with the distinct counts in it made here, where it has any that are.
/// Its rows, and what it hands on, are the same.
pub(crate) fn counted_here(step: &Arc<dyn ExecutionPlan>, left: &Arc<Left>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    // One that keeps a few groups, or tells a scan what it has found, counts nothing so.
    let plain = |step: &&AggregateExec| step.limit_options().is_none() && step.dynamic_expressions_produced().is_empty();
    let Some(grouping) = step.downcast_ref::<AggregateExec>().filter(plain) else { return Ok(None) };
    let (schema, mut any) = (grouping.input_schema(), false);
    let mut aggregates = Vec::with_capacity(grouping.aggr_expr().len());
    for aggregate in grouping.aggr_expr() {
        let given = aggregate.expressions();
        let of = match given.as_slice() {
            [of] if aggregate.is_distinct() && aggregate.fun().name() == "count" => Some(of.data_type(&schema)?).filter(|of| width(of).is_some() || is_number(of)),
            _ => None,
        };
        let Some(of) = of else {
            aggregates.push(aggregate.clone());
            continue;
        };
        any = true;
        let ours = AggregateUDF::from(CountsHere { count: Arc::new(aggregate.fun().clone()), of, left: left.clone() });
        let mut ours = AggregateExprBuilder::new(Arc::new(ours), given).schema(schema.clone()).alias(aggregate.name()).with_distinct(true).with_ignore_nulls(aggregate.ignore_nulls());
        if let Some(display) = aggregate.human_display() {
            ours = ours.human_display(display);
        }
        if let Some(alias) = aggregate.human_display_alias() {
            ours = ours.human_display_alias(alias);
        }
        aggregates.push(Arc::new(ours.build()?));
    }
    if !any {
        return Ok(None);
    }
    Ok(Some(Arc::new(AggregateExec::try_new(*grouping.mode(), Arc::new(grouping.group_expr().clone()), aggregates, grouping.filter_expr().to_vec(), grouping.input().clone(), schema)?)))
}

/// Whether the values of `aggregate` are counted here.
pub(crate) fn is_ours(aggregate: &AggregateFunctionExpr) -> bool {
    aggregate.fun().inner().is::<CountsHere>()
}

/// `count`, of values of this type that are counted once each.
#[derive(Debug, Clone)]
struct CountsHere {
    count: Arc<AggregateUDF>,
    of: DataType,
    left: Arc<Left>,
}

impl PartialEq for CountsHere {
    fn eq(&self, other: &CountsHere) -> bool {
        self.count == other.count && self.of == other.of
    }
}

impl Eq for CountsHere {}

impl std::hash::Hash for CountsHere {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.count.hash(state);
        self.of.hash(state);
    }
}

impl AggregateUDFImpl for CountsHere {
    fn name(&self) -> &str {
        self.count.name()
    }

    fn signature(&self) -> &Signature {
        self.count.signature()
    }

    fn return_type(&self, of: &[DataType]) -> Result<DataType> {
        self.count.return_type(of)
    }

    fn return_field(&self, of: &[FieldRef]) -> Result<FieldRef> {
        self.count.return_field(of)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.count.state_fields(args)
    }

    fn default_value(&self, of: &DataType) -> Result<ScalarValue> {
        self.count.default_value(of)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if is_number(&self.of) {
            return Ok(Box::new(Numbers::over(self.count.accumulator(args)?, &self.left)));
        }
        Ok(Box::new(Counted(Found::of(&self.of, &self.left)?)))
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        if is_number(&self.of) {
            return Ok(Box::new(Numbers::over(self.count.create_groups_accumulator(args)?, &self.left)));
        }
        Ok(Box::new(Found::of(&self.of, &self.left)?))
    }
}

/// The values found of each group, each once.
struct Found {
    of: DataType,
    /// The bytes of a value; 0 where they differ, and `ends` says where each ends.
    width: usize,
    /// One after another as they were found, and the group of each.
    values: Vec<u8>,
    ends: Vec<u64>,
    groups: Vec<u32>,
    /// Where each is, or [`EMPTY`]: 32 bits of its hash, and its number. The
    /// higher the hash, the further on.
    table: Vec<u64>,
    /// How many each group has.
    counts: Vec<i64>,
    hashes: RandomState,
    left: Arc<Left>,
}

const EMPTY: u64 = u64::MAX;

/// The place of so many to look for a hash in first.
fn first_place(hash: u64, places: usize) -> usize {
    (hash * places as u64 >> 32) as usize
}

/// Of a table that takes more bytes than this, and of values that do, half as
/// much more is made at a time and not as much again: it is held beside the old.
const LARGE: usize = 128 << 20;

fn more_than(now: usize, least: usize) -> usize {
    least.max(if now >= LARGE { now + now / 2 } else { now * 2 })
}

/// So many values are looked for together. Where each may be in a large table is
/// as a rule in no cache, and a processor told of all of them first fetches them
/// side by side: one after another took three times as long.
const TOGETHER: usize = 128;

/// So many of the places of a table may be taken.
fn holds(places: usize) -> usize {
    places / 4 * 3
}

/// The values of a column that is counted, and where each is.
struct Values<'a> {
    nulls: Option<&'a arrow::buffer::NullBuffer>,
    width: usize,
    bytes: &'a [u8],
    ends: &'a [i32],
}

impl<'a> Values<'a> {
    fn of(array: &'a ArrayRef, data: &'a ArrayData, width: usize) -> Values<'a> {
        match width {
            0 => {
                let texts = array.as_string::<i32>();
                Values { nulls: array.nulls(), width, bytes: texts.value_data(), ends: texts.value_offsets() }
            }
            _ => Values { nulls: array.nulls(), width, bytes: &data.buffers()[0].as_slice()[data.offset() * width..], ends: &[] },
        }
    }

    fn get(&self, row: usize) -> Option<&'a [u8]> {
        if self.nulls.is_some_and(|nulls| nulls.is_null(row)) {
            return None;
        }
        Some(match self.width {
            0 => &self.bytes[self.ends[row] as usize..self.ends[row + 1] as usize],
            width => &self.bytes[row * width..][..width],
        })
    }
}

impl Found {
    fn of(of: &DataType, left: &Arc<Left>) -> Result<Found> {
        let width = width(of).ok_or_else(|| DataFusionError::Internal(format!("no distinct count of {of} is made here")))?;
        Ok(Found { of: of.clone(), width, values: Vec::new(), ends: Vec::new(), groups: Vec::new(), table: Vec::new(), counts: Vec::new(), hashes: RandomState::with_seed(ahash::RandomState::new().hash_one(0)), left: left.clone() })
    }

    fn none_yet(&self) -> Found {
        Found { of: self.of.clone(), width: self.width, values: Vec::new(), ends: Vec::new(), groups: Vec::new(), table: Vec::new(), counts: Vec::new(), hashes: self.hashes.clone(), left: self.left.clone() }
    }

    fn at(&self, number: usize) -> std::ops::Range<usize> {
        match self.width {
            0 => (if number == 0 { 0 } else { self.ends[number - 1] as usize })..self.ends[number] as usize,
            width => number * width..(number + 1) * width,
        }
    }

    /// Room for `more` values, and for this many bytes of text.
    fn grow(&mut self, more: usize, text: usize) -> Result<()> {
        let (most, beside) = (self.groups.len() + more, 4 + if self.width == 0 { 8 } else { self.width });
        if most > holds(self.table.len()) {
            if most >= u32::MAX as usize {
                return Err(DataFusionError::ResourcesExhausted(format!("a distinct count of {most} values is more than one step holds")));
            }
            let places = (more_than(self.table.len() * 8, most.div_ceil(3) * 32) / 8).next_multiple_of(4).clamp(16, u32::MAX as usize & !3);
            // The new is held beside the old while that is gone through.
            let _room = self.left.room("a distinct count", places as u64 * 8)?;
            let mut table = vec![EMPTY; places];
            for place in self.table.iter().filter(|place| **place != EMPTY) {
                let mut at = first_place(*place >> 32, places);
                while table[at] != EMPTY {
                    at = if at + 1 == places { 0 } else { at + 1 };
                }
                table[at] = *place;
            }
            self.table = table;
        }
        if most > self.groups.capacity() {
            let hold = more_than(self.groups.capacity() * beside, most * beside) / beside;
            let hold = hold.min(holds(self.table.len())).max(most);
            let _room = self.left.room("a distinct count", (hold * beside) as u64)?;
            self.groups.reserve_exact(hold - self.groups.len());
            match self.width {
                0 => self.ends.reserve_exact(hold - self.ends.len()),
                width => self.values.reserve_exact(hold * width - self.values.len()),
            }
        }
        if self.width == 0 && self.values.len() + text > self.values.capacity() {
            let bytes = more_than(self.values.capacity(), self.values.len() + text);
            let _room = self.left.room("a distinct count", bytes as u64)?;
            self.values.reserve_exact(bytes - self.values.len());
        }
        Ok(())
    }

    fn hash(&self, group: u32, value: &[u8]) -> u64 {
        let hash = match value.first_chunk::<8>() {
            Some(number) if self.width == 8 => self.hashes.hash_one((group, u64::from_ne_bytes(*number))),
            _ => self.hashes.hash_one((group, value)),
        };
        hash >> 32
    }

    /// `value` of this hash, found of `group`: there is room for one more place.
    fn found(&mut self, group: u32, value: &[u8], hash: u64) -> Result<()> {
        let places = self.table.len();
        let mut at = first_place(hash, places);
        loop {
            let place = self.table[at];
            if place == EMPTY {
                break;
            }
            let number = place as u32 as usize;
            if place >> 32 == hash && self.groups[number] == group && self.values[self.at(number)] == *value {
                return Ok(());
            }
            at = if at + 1 == places { 0 } else { at + 1 };
        }
        if self.width == 0 {
            if self.values.len() + value.len() > self.values.capacity() {
                self.grow(0, value.len())?;
            }
            self.ends.push((self.values.len() + value.len()) as u64);
        }
        self.table[at] = hash << 32 | self.groups.len() as u64;
        self.groups.push(group);
        match value.first_chunk::<8>() {
            Some(number) if value.len() == 8 => self.values.extend_from_slice(number),
            _ => self.values.extend_from_slice(value),
        }
        self.counts[group as usize] += 1;
        Ok(())
    }

    /// The values of these rows, each of its group.
    fn all(&mut self, array: &ArrayRef, rows: impl Iterator<Item = (usize, usize)>) -> Result<()> {
        if array.data_type() != &self.of {
            return Err(DataFusionError::Internal(format!("a distinct count of {} is given {}", self.of, array.data_type())));
        }
        let data = array.to_data();
        let values = Values::of(array, &data, self.width);
        let mut rows = rows.filter_map(|(row, group)| Some((group as u32, values.get(row)?)));
        let mut together = Vec::with_capacity(TOGETHER);
        loop {
            together.clear();
            together.extend(rows.by_ref().take(TOGETHER).map(|(group, value)| (group, value, self.hash(group, value))));
            if together.is_empty() {
                return Ok(());
            }
            self.grow(together.len(), 0)?;
            self.fetch(&together);
            for (group, value, hash) in &together {
                self.found(*group, value, *hash)?;
            }
        }
    }

    /// Have the processor fetch where these may be, and then what is there.
    fn fetch(&self, together: &[(u32, &[u8], u64)]) {
        let first = |hash: u64| self.table[first_place(hash, self.table.len())];
        std::hint::black_box(together.iter().fold(0, |all, (_, _, hash)| all ^ first(*hash)));
        let there = together.iter().filter_map(|(_, _, hash)| Some(first(*hash)).filter(|place| *place != EMPTY && place >> 32 == *hash));
        std::hint::black_box(there.fold(0, |all, place| {
            let number = place as u32 as usize;
            let start = if self.width == 0 { (self.ends[number] as usize).saturating_sub(1) } else { number * self.width };
            all ^ self.groups[number] ^ u32::from(self.values.get(start).copied().unwrap_or(0))
        }));
    }

    /// The values of the first `groups`, a list of each; and what is left is of
    /// those after them.
    fn lists(&mut self, groups: usize) -> Result<ArrayRef> {
        let past = |many: i64| DataFusionError::ResourcesExhausted(format!("a distinct count hands on {many} values or bytes of text at one time, more than a column holds"));
        let ends_of = |sizes: &mut dyn Iterator<Item = i64>, many: usize| {
            let (mut ends, mut end) = (Vec::with_capacity(many + 1), 0);
            ends.push(0i32);
            for size in sizes {
                end += size;
                ends.push(i32::try_from(end).map_err(|_| past(end))?);
            }
            Ok::<_, DataFusionError>(ends)
        };
        let ends = ends_of(&mut self.counts[..groups].iter().copied(), groups)?;
        let total = ends[groups] as usize;
        let (values, text_ends);
        if groups == 1 && self.counts.len() == 1 {
            let _room = self.left.room("a distinct count", self.ends.len() as u64 * 4)?;
            text_ends = ends_of(&mut (0..self.ends.len()).map(|number| self.at(number).len() as i64), self.ends.len())?;
            values = std::mem::take(&mut self.values);
        } else {
            // Of each group its own together: first where each is to be.
            let of_these = || self.groups.iter().enumerate().filter(|(_, group)| (**group as usize) < groups);
            let _room = self.left.room("a distinct count", (total * (4 + if self.width == 0 { 8 } else { self.width })) as u64)?;
            let (mut next, mut order) = (ends.clone(), vec![0u32; total]);
            for (number, group) in of_these() {
                order[next[*group as usize] as usize] = number as u32;
                next[*group as usize] += 1;
            }
            text_ends = match self.width {
                0 => ends_of(&mut order.iter().map(|number| self.at(*number as usize).len() as i64), total)?,
                _ => Vec::new(),
            };
            let bytes = if self.width == 0 { text_ends[total] as usize } else { total * self.width };
            let _text = self.left.room("a distinct count", if self.width == 0 { bytes as u64 } else { 0 })?;
            let mut all = Vec::with_capacity(bytes);
            order.iter().for_each(|number| all.extend_from_slice(&self.values[self.at(*number as usize)]));
            values = all;
        }
        self.emitted(groups)?;
        let mut data = ArrayData::builder(self.of.clone()).len(total);
        if self.width == 0 {
            data = data.add_buffer(Buffer::from_vec(text_ends));
        }
        // Safe: these are the bytes of values of this type, as many as are said, and of texts whole ones.
        let values = make_array(unsafe { data.add_buffer(Buffer::from_vec(values)).build_unchecked() });
        Ok(Arc::new(ListArray::try_new(Arc::new(Field::new_list_field(self.of.clone(), true)), OffsetBuffer::new(ends.into()), values, None)?))
    }

    /// The first `groups` are handed on: those after them begin at none.
    fn emitted(&mut self, groups: usize) -> Result<()> {
        let mut rest = self.none_yet();
        if groups < self.counts.len() {
            rest.counts = vec![0; self.counts.len() - groups];
            rest.grow(self.counts[groups..].iter().sum::<i64>() as usize, 0)?;
            for (number, group) in self.groups.iter().enumerate().filter(|(_, group)| **group as usize >= groups) {
                let (group, value) = (*group - groups as u32, &self.values[self.at(number)]);
                rest.found(group, value, rest.hash(group, value))?;
            }
        }
        *self = rest;
        Ok(())
    }

    fn held(&self) -> usize {
        size_of::<Found>() + self.values.capacity() + self.ends.capacity() * 8 + self.groups.capacity() * 4 + self.table.capacity() * 8 + self.counts.capacity() * 8
    }
}

fn first(values: &[ArrayRef]) -> Result<&ArrayRef> {
    values.first().ok_or_else(|| DataFusionError::Internal("a distinct count is given no column".into()))
}

/// The lists of values that were handed on.
fn lists_of(states: &[ArrayRef]) -> Result<&ListArray> {
    first(states)?.as_list_opt::<i32>().ok_or_else(|| DataFusionError::Internal("a distinct count is handed no lists".into()))
}

fn is_asked(filter: Option<&BooleanArray>, row: usize) -> bool {
    filter.is_none_or(|filter| filter.is_valid(row) && filter.value(row))
}

impl GroupsAccumulator for Found {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, many: usize) -> Result<()> {
        self.counts.resize(many, 0);
        self.all(first(values)?, groups.iter().copied().enumerate().filter(|(row, _)| is_asked(filter, *row)))
    }

    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], many: usize) -> Result<()> {
        self.counts.resize(many, 0);
        let lists = lists_of(states)?;
        let of_row = |row: usize| lists.value_offsets()[row] as usize..lists.value_offsets()[row + 1] as usize;
        if self.width == 0 && self.groups.is_empty() {
            // What a step hands on has none of them twice in a group. Not for ids:
            // a set of them would be of other sizes ever after, and many alike
            // hold more together.
            let (from, values) = (lists.value_offsets()[0] as usize, many_in(states)?);
            self.grow(values, crate::made::bytes_of(&lists.values().slice(from, values)))?;
        }
        self.all(lists.values(), groups.iter().enumerate().filter(|(row, _)| lists.is_valid(*row)).flat_map(|(row, group)| of_row(row).map(|at| (at, *group))))
    }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        let counts = match emit {
            EmitTo::All => self.counts.clone(),
            EmitTo::First(groups) => self.counts[..groups].to_vec(),
        };
        self.emitted(counts.len())?;
        Ok(Arc::new(Int64Array::from(counts)))
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        let groups = match emit {
            EmitTo::All => self.counts.len(),
            EmitTo::First(groups) => groups,
        };
        Ok(vec![self.lists(groups)?])
    }

    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        let values = first(values)?;
        let asked: BooleanArray = (0..values.len()).map(|row| Some(values.is_valid(row) && is_asked(filter, row))).collect();
        let lists = OffsetBuffer::from_lengths((0..values.len()).map(|row| usize::from(asked.value(row))));
        let values = if asked.true_count() == values.len() { values.clone() } else { arrow::compute::filter(values, &asked)? };
        Ok(vec![Arc::new(ListArray::try_new(Arc::new(Field::new_list_field(self.of.clone(), true)), lists, values, None)?)])
    }

    fn size(&self) -> usize {
        self.held()
    }
}

/// DataFusion's own set of whole numbers, that asks before it grows: of all
/// groups, or of the one that is all rows.
struct Numbers<S: ?Sized> {
    left: Arc<Left>,
    /// No more than so many numbers are in it.
    most: usize,
    /// The groups it has, and so many of whose counts there is room for.
    groups: usize,
    counts: usize,
    set: Box<S>,
}

/// A table for so many `numbers`, each in `bytes` and one more: no more than
/// seven in eight of its places are taken.
fn table_for(numbers: usize, bytes: u64) -> u64 {
    (numbers as u64 * 8).div_ceil(7).next_power_of_two() * (bytes + 1)
}

impl<S: ?Sized> Numbers<S> {
    fn over(set: Box<S>, left: &Arc<Left>) -> Numbers<S> {
        Numbers { left: left.clone(), most: 0, groups: 0, counts: 0, set }
    }

    /// Room for the table that `more` numbers have it make, where the one it
    /// has, of `holds` such, may not do. `there` tells how many it has.
    fn grow(&mut self, more: usize, holds: usize, bytes: u64, there: impl Fn(&mut S) -> Result<usize>) -> Result<Option<Room>> {
        self.most = self.most.min(holds) + more;
        if self.most <= holds || table_for(self.most, bytes) < LEAST {
            return Ok(None);
        }
        self.left.room("a distinct count", table_for(self.most, bytes)).map(Some).or_else(|why| {
            // Of those it was given many may have been there.
            self.most = there(&mut self.set)? + more;
            if self.most <= holds { Ok(None) } else { Err(why) }
        })
    }

    /// Room for what is in it once more, as it is handed on.
    fn handed(&self) -> Result<Room> {
        self.left.room("a distinct count", self.most as u64 * 8)
    }
}

/// How many values are in lists that were handed on.
fn many_in(states: &[ArrayRef]) -> Result<usize> {
    let lists = lists_of(states)?;
    Ok((lists.value_offsets()[lists.len()] - lists.value_offsets()[0]) as usize)
}

impl Numbers<dyn GroupsAccumulator> {
    /// So many numbers its table may hold: its size is 24 bytes for each, 8 for
    /// each group's count there is room for, and its own.
    fn holds(&self) -> usize {
        self.set.size().saturating_sub(64 + self.counts * 8) / 24
    }

    fn room(&mut self, more: usize, groups: usize) -> Result<Option<Room>> {
        let (holds, had) = (self.holds(), self.groups);
        self.groups = groups;
        if groups > self.counts {
            self.counts = groups.max(self.counts * 2).max(4);
        }
        self.grow(more, holds, 16, |set| {
            let counts = set.evaluate_preserving(GroupSelection::all(had))?;
            Ok(counts.as_primitive::<Int64Type>().values().iter().sum::<i64>() as usize)
        })
    }

    fn emitted(&mut self, emit: EmitTo) {
        match emit {
            EmitTo::All => (self.most, self.groups, self.counts) = (0, 0, 0),
            EmitTo::First(groups) => self.groups -= groups,
        }
    }
}

impl GroupsAccumulator for Numbers<dyn GroupsAccumulator> {
    fn update_batch(&mut self, values: &[ArrayRef], groups: &[usize], filter: Option<&BooleanArray>, many: usize) -> Result<()> {
        let _room = self.room(first(values)?.len(), many)?;
        self.set.update_batch(values, groups, filter, many)
    }

    fn merge_batch(&mut self, states: &[ArrayRef], groups: &[usize], many: usize) -> Result<()> {
        let _room = self.room(many_in(states)?, many)?;
        self.set.merge_batch(states, groups, many)
    }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        let counts = self.set.evaluate(emit);
        self.emitted(emit);
        counts
    }

    fn evaluate_preserving(&mut self, selection: GroupSelection<'_>) -> Result<ArrayRef> {
        self.set.evaluate_preserving(selection)
    }

    fn supports_evaluate_preserving(&self) -> bool {
        self.set.supports_evaluate_preserving()
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        let _room = self.handed()?;
        let lists = self.set.state(emit);
        self.emitted(emit);
        lists
    }

    fn convert_to_state(&self, values: &[ArrayRef], filter: Option<&BooleanArray>) -> Result<Vec<ArrayRef>> {
        self.set.convert_to_state(values, filter)
    }

    fn size(&self) -> usize {
        self.set.size()
    }
}

impl std::fmt::Debug for Numbers<dyn Accumulator> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.set)
    }
}

impl Numbers<dyn Accumulator> {
    fn room(&mut self, more: usize) -> Result<Option<Room>> {
        let there = |set: &mut dyn Accumulator| match set.evaluate()? {
            ScalarValue::Int64(Some(many)) => Ok(many as usize),
            many => Err(DataFusionError::Internal(format!("a distinct count is {many}"))),
        };
        self.most = there(&mut *self.set)?;
        // The least it can be: a table that was given many at one time may be larger.
        let holds = (self.most as u64 * 8).div_ceil(7).next_power_of_two() as usize / 8 * 7;
        self.grow(more, holds, 8, there)
    }
}

impl Accumulator for Numbers<dyn Accumulator> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let _room = self.room(first(values)?.len())?;
        self.set.update_batch(values)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let _room = self.room(many_in(states)?)?;
        self.set.merge_batch(states)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.set.evaluate()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let _room = self.handed()?;
        self.set.state()
    }

    fn size(&self) -> usize {
        self.set.size()
    }
}

/// The values of one group that is all rows.
struct Counted(Found);

impl std::fmt::Debug for Counted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} values", self.0.groups.len())
    }
}

impl Accumulator for Counted {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = first(values)?;
        self.0.counts.resize(1, 0);
        self.0.all(values, (0..values.len()).map(|row| (row, 0)))
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let many = first(states)?.len();
        GroupsAccumulator::merge_batch(&mut self.0, states, &vec![0; many], 1)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Int64(Some(self.0.groups.len() as i64)))
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.0.counts.resize(1, 0);
        Ok(vec![ScalarValue::List(Arc::new(self.0.lists(1)?.as_list::<i32>().clone()))])
    }

    fn size(&self) -> usize {
        self.0.held()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asked::Refused;
    use arrow::array::{FixedSizeBinaryArray, RecordBatch};
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::prelude::{SessionConfig, SessionContext};

    const IDS: &str = "(select value, value % 5 as k, case when value % 11 = 3 then null else arrow_cast(decode(lpad(to_hex(value * 7919 % 30011), 32, '0'), 'hex'), 'FixedSizeBinary(16)') end as t,
        arrow_cast(decode(lpad(to_hex(value % 9001), 16, '0'), 'hex'), 'FixedSizeBinary(8)') as s,
        arrow_cast(case when value % 7 = 2 then null else concat('of ', cast(value * 31 % 20011 as varchar), repeat('é', cast(value % 3 as int))) end, 'Utf8') as x,
        arrow_cast(value % 307, 'Int32') as i from range(0, 60000))";

    async fn rows(sql: &str, ours: bool, streams: usize) -> (String, String) {
        let left = Left::of(0, 0, 32 << 20, || 0, || {});
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(streams));
        let asked = ctx.sql(sql).await.unwrap();
        let (task, plan) = (Arc::new(asked.task_ctx()), asked.create_physical_plan().await.unwrap());
        let plan = if ours { crate::made::few_rows(plan, &Arc::new(asked_of(&task, &left))).unwrap() } else { plan };
        let mut here = Vec::new();
        plan.apply(|step| {
            here.extend(step.downcast_ref::<AggregateExec>().iter().flat_map(|step| step.aggr_expr()).filter(|aggregate| aggregate.is_distinct()).map(|aggregate| is_ours(aggregate)));
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert!(!here.is_empty() && here.iter().all(|is_ours| *is_ours == ours), "{ours} {here:?} {}: {sql}", datafusion::physical_plan::displayable(plan.as_ref()).indent(true));
        let got: Vec<RecordBatch> = datafusion::physical_plan::collect(plan, task).await.unwrap();
        (arrow::util::pretty::pretty_format_batches(&got).unwrap().to_string(), got.first().map_or(String::new(), |rows| format!("{:?}", rows.schema())))
    }

    fn asked_of(task: &datafusion::execution::TaskContext, left: &Arc<Left>) -> datafusion::execution::TaskContext {
        let config = task.session_config().clone().with_extension(left.clone());
        datafusion::execution::TaskContext::new(task.task_id(), task.session_id(), config, Default::default(), Default::default(), Default::default(), Default::default(), task.runtime_env())
    }

    #[tokio::test]
    async fn values_are_counted_as_they_were() {
        for sql in [
            "select k, count(distinct t) a, count(distinct s) b from # group by 1 order by 1",
            "select count(distinct t) a, count(distinct s) b, count(*) n from #",
            "select k, count(distinct t) filter (where value % 3 = 0) a, count(distinct s) b, sum(value) c from # group by 1 order by 1",
            "select value % 20000 g, count(distinct t) a, count(distinct s) b from # group by 1 order by 1 limit 500",
            "select k, count(distinct t) a, count(distinct s) b from # where value < 0 group by 1",
            "select count(distinct t) a, count(distinct s) b from # where value < 0",
            "select k, count(distinct t) a, count(distinct s) b from # where t is null group by 1 order by 1",
            "select k, g, count(distinct t) a, count(distinct s) b from (select *, value % 2 g from #) group by grouping sets ((k), (g), (k, g)) order by 1, 2",
            "select k, count(distinct t) a, count(distinct s) b from # group by 1 having count(distinct t) > 100 order by 2 desc, 1 limit 2",
            "select k, count(distinct x) a, count(distinct value % 7) b, count(distinct i) c, count(distinct value) e from # group by 1 order by 1",
            "select count(distinct x) a, count(distinct value % 7) b, count(distinct i) c, count(distinct value - 30000) e from #",
            "select value % 20000 g, count(distinct x) filter (where value % 2 = 0) a, count(distinct value % 5003) filter (where value % 3 = 1) b from # group by 1 order by 1 limit 500",
            "select k, count(distinct arrow_cast(case when k = 1 then '' when k = 2 then null else x end, 'Utf8')) a, count(distinct t) b from # group by 1 order by 1",
        ] {
            let sql = sql.replace('#', IDS);
            for streams in [1, 4] {
                assert_eq!(rows(&sql, true, streams).await, rows(&sql, false, streams).await, "{sql} on {streams}");
            }
        }
    }

    fn some(ids: std::ops::Range<u64>) -> ArrayRef {
        Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(ids.map(|id| (id % 10 != 9).then(|| (id as u128 * 0x9e37_79b9_7f4a_7c15).to_be_bytes())), 16).unwrap())
    }

    #[test]
    fn groups_are_handed_on_a_part_at_a_time_and_taken_from_either() {
        let left = Left::of(0, 0, 32 << 20, || 0, || {});
        let groups: Vec<usize> = (0..10_000).map(|row| row * 7 % 13).collect();
        let mut first = Found::of(&DataType::FixedSizeBinary(16), &left).unwrap();
        first.update_batch(&[some(0..10_000)], &groups, None, 13).unwrap();
        first.update_batch(&[some(5_000..15_000)], &groups, None, 13).unwrap();
        let (some_groups, rest) = (first.state(EmitTo::First(4)).unwrap(), first.state(EmitTo::All).unwrap());
        assert_eq!((some_groups[0].len(), rest[0].len(), first.groups.len()), (4, 9, 0));
        let mut next = Found::of(&DataType::FixedSizeBinary(16), &left).unwrap();
        next.merge_batch(&some_groups, &[0, 1, 2, 3], 4).unwrap();
        next.merge_batch(&rest, &(4..13).collect::<Vec<_>>(), 13).unwrap();
        // And as every row's own list.
        next.merge_batch(&next.convert_to_state(&[some(0..10_000)], None).unwrap(), &groups, 13).unwrap();
        let mut want = vec![std::collections::HashSet::new(); 13];
        for (from, rows) in [(0, 10_000), (5_000, 10_000)] {
            (0..rows).filter(|row| (from + row) % 10 != 9).for_each(|row| _ = want[groups[row]].insert(from + row));
        }
        let want: Vec<i64> = want.iter().map(|ids| ids.len() as i64).collect();
        assert_eq!(next.evaluate(EmitTo::First(5)).unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().to_vec(), want[..5]);
        assert_eq!(next.evaluate(EmitTo::All).unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().to_vec(), want[5..]);
    }

    #[test]
    fn an_id_takes_little_more_than_it_is_and_a_table_is_asked_for_before_it_grows() {
        const MIB: u64 = 1 << 20;
        let left = Left::of(100 * MIB, 0, 32 * MIB, || 0, || {});
        let mut set = Found::of(&DataType::FixedSizeBinary(16), &left).unwrap();
        let mut refused = None;
        for from in (0..8_000_000u64).step_by(8000) {
            if let Err(why) = set.update_batch(&[some(from..from + 8000)], &[0; 8000], None, 1) {
                refused = Some(why);
                break;
            }
            let of_each = set.held() / set.groups.len().max(1);
            assert!(set.groups.len() < 100_000 || of_each <= 64, "{of_each} bytes for each of {}", set.groups.len());
        }
        let Some(DataFusionError::External(why)) = refused else { panic!("{} values in {} MiB: {refused:?}", set.groups.len(), set.held() as u64 / MIB) };
        assert!(why.downcast_ref::<Refused>().is_some_and(|why| matches!(why, Refused::Memory(_))), "{why}");
        // One of twice as much was, with none of it made.
        assert!((50 * MIB..=100 * MIB).contains(&(set.table.capacity() as u64 * 8)), "{}", set.table.capacity());
        assert_eq!(left.promised(), 0);
    }

    #[test]
    fn the_table_is_asked_for_as_well_as_the_values_and_one_id_is_another_in_each_group() {
        const MIB: u64 = 1 << 20;
        // Of ids of four bytes the table takes more than they do: it is what there is no room for.
        let ids = |ids: std::ops::Range<u32>| -> ArrayRef { Arc::new(FixedSizeBinaryArray::try_from_iter(ids.map(|id| id.wrapping_mul(0x9e37_79b1).to_be_bytes())).unwrap()) };
        let left = Left::of(40 * MIB, 0, 32 * MIB, || 0, || {});
        let mut set = Found::of(&DataType::FixedSizeBinary(4), &left).unwrap();
        let refused = (0..4_000_000u32).step_by(8000).find(|from| set.update_batch(&[ids(*from..*from + 8000)], &[0; 8000], None, 1).is_err());
        assert!(refused.is_some_and(|at| at > 2_000_000), "{refused:?}");
        assert!(set.table.capacity() as u64 * 8 <= 40 * MIB, "{}", set.table.capacity());
        // Some ten pairs of so many groups have the same 32 bits for a hash.
        let left = Left::of(0, 0, 32 * MIB, || 0, || {});
        let mut set = Found::of(&DataType::FixedSizeBinary(4), &left).unwrap();
        let groups: Vec<usize> = (0..300_000).collect();
        for groups in groups.chunks(8000) {
            let same: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(groups.iter().map(|_| [7u8; 4])).unwrap());
            set.update_batch(&[same], groups, None, groups[groups.len() - 1] + 1).unwrap();
        }
        assert!(set.evaluate(EmitTo::All).unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().iter().all(|count| *count == 1));
    }

    #[test]
    fn a_table_that_is_too_large_for_a_column_or_of_another_type_is_refused_and_not_made() {
        let left = Left::of(0, 0, 32 << 20, || 0, || {});
        let mut texts = Found::of(&DataType::Utf8, &left).unwrap();
        assert!(texts.update_batch(&[some(0..10)], &[0; 10], None, 1).is_err());
        let one: ArrayRef = Arc::new(arrow::array::StringArray::from(vec!["a", "b", "a"]));
        texts.update_batch(&[one], &[0, 0, 1], None, 2).unwrap();
        // As if the first group's were of two and a half gigabytes.
        texts.ends = vec![1_250_000_000, 2_500_000_000, 2_500_000_001];
        let Err(DataFusionError::ResourcesExhausted(why)) = texts.state(EmitTo::All) else { panic!("it was handed on") };
        assert!(why.contains("more than a column holds"), "{why}");
    }

    #[test]
    fn a_table_of_numbers_is_asked_for_where_it_grows_and_not_where_they_are_there() {
        const MIB: u64 = 1 << 20;
        static HELD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let left = Left::of(1000 * MIB, 0, 32 * MIB, || HELD.load(std::sync::atomic::Ordering::SeqCst), || {});
        let count = datafusion::functions_aggregate::count::count_udaf();
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let of = AggregateUDF::from(CountsHere { count, of: DataType::Int64, left: left.clone() });
        let column = Arc::new(datafusion::physical_expr::expressions::Column::new("n", 0));
        let aggregate = AggregateExprBuilder::new(Arc::new(of), vec![column]).schema(schema).alias("n").with_distinct(true).build().unwrap();
        let numbers = |from: i64, to: i64| [Arc::new(Int64Array::from_iter_values(from..to)) as ArrayRef];
        HELD.store(0, std::sync::atomic::Ordering::SeqCst);
        let mut all = aggregate.create_groups_accumulator().unwrap();
        let mut one = aggregate.create_accumulator().unwrap();
        // 1,835,008 are seven eighths of the places of a table of two million.
        for from in (0..1_830_000).step_by(10_000) {
            all.update_batch(&numbers(from, from + 10_000), &[2; 10_000], None, 3).unwrap();
            one.update_batch(&numbers(from, from + 10_000)).unwrap();
        }
        assert_eq!(left.promised(), 0);
        HELD.store(990 * MIB, std::sync::atomic::Ordering::SeqCst);
        // Those that are there need no more room, however many they are.
        for _ in 0..20 {
            all.update_batch(&numbers(0, 4_000), &[2; 4_000], None, 3).unwrap();
            one.update_batch(&numbers(0, 4_000)).unwrap();
        }
        // And 10,000 new ones would have it double: to 68 MiB, or 36.
        for refused in [all.update_batch(&numbers(1_830_000, 1_840_000), &[2; 10_000], None, 3), one.update_batch(&numbers(1_830_000, 1_840_000))] {
            assert!(refused.unwrap_err().to_string().contains("was to make"));
        }
        HELD.store(900 * MIB, std::sync::atomic::Ordering::SeqCst);
        all.update_batch(&numbers(1_830_000, 1_840_000), &[2; 10_000], None, 3).unwrap();
        one.update_batch(&numbers(1_830_000, 1_840_000)).unwrap();
        assert_eq!(all.size() / MIB as usize, 24 * 3_670_016 / MIB as usize);
        assert_eq!(all.evaluate(EmitTo::All).unwrap().as_primitive::<Int64Type>().values().to_vec(), [0, 0, 1_840_000]);
        assert_eq!(one.evaluate().unwrap(), ScalarValue::Int64(Some(1_840_000)));
        assert_eq!(left.promised(), 0);
    }
}
