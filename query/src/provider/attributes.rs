//! Which attributes a table's records carry, and which values stand under
//! one: what a menu of a front end is filled with, and what an agent that
//! looks around a table asks first.
//!
//! SQL answers both, by reading every entry of every row's map
//! (`SELECT DISTINCT unnest(map_keys(log_attributes)) FROM logs`), which is
//! seconds for a day of a hundred million rows. Here neither is read for
//! the keys, and little of it for the values:
//!
//! - **The keys** of a map are a column of the data file, and a row group's
//!   part of a column begins with its dictionary: every key the row group's
//!   rows hold, each once, in a few hundred bytes. The dictionaries of the
//!   latest [`KEYS_IN`] row groups are read.
//! - **The values of a column** such as `service_name` are its dictionary's
//!   likewise.
//! - **The values under a key** have no dictionary of their own: a map's
//!   holds the values of every key. They are taken from two places. Where
//!   a file's index holds the map, the values as many rows of a row group
//!   hold as make a term of one ([`siglake::index::ATTRIBUTE_TERM_ROWS`])
//!   are its terms, and are read without a row. And the rows are read of
//!   the latest [`VALUES_IN`] row groups whose dictionaries say that they
//!   hold the key, and of more where those are small ([`goes_on`]).
//!
//! So an answer may lack what is there, and one that may says so and by
//! what ([`Why`]): a front end can tell a list that is whole from one that
//! is not, and ask for more ([`Asked::row_groups`]).
//!
//! What is asked is planned and run as a question in SQL is, by the plan
//! [`plan`] makes: its tables are held to its asker's token by the same
//! walk, its reading waits for the same room and is let go of with it, and
//! it is a long question where it reads as much as one. What is read of
//! the files' dictionaries and indexes is read while the plan is made, as
//! the indexes are asked for a count ([`Look`]); the rows are the plan's
//! ([`RowsUnder`]).
//!
//! No text of an attribute is taken to be short or few. What is held of
//! the keys or the values found is the first of them in their order, no
//! more than were asked for ([`Least`]), whatever the files hold; a text
//! longer than [`LONGEST`] bytes is counted and left out; and the
//! dictionaries opened at once are held to [`AT_ONCE`] bytes, which are
//! the question's.

use std::borrow::Borrow;
use std::collections::BTreeSet;
use std::hash::{Hash, Hasher};
use std::io::Cursor;
use std::ops::Range;
use std::time::Duration;

use ahash::{AHashMap, AHashSet, AHasher};
use arrow::array::{ArrayRef, RecordBatch, StringArray, UInt64Array};
use arrow::datatypes::Int32Type;
use bytes::Bytes;
use datafusion::common::cast::{as_boolean_array, as_float64_array, as_int64_array, as_list_array, as_string_array};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::{plan_err, TableReference};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::provider_as_source;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::functions::core::expr_fn::get_field;
use datafusion::functions::string::expr_fn::{contains, octet_length, starts_with};
use datafusion::functions_aggregate::expr_fn::approx_distinct;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{lit, Accumulator, AggregateUDF, AggregateUDFImpl, ExprFunctionExt, LogicalPlan, LogicalPlanBuilder, Signature, Volatility};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::col as column;
use futures::TryStreamExt;
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::serialized_reader::SerializedPageReader;
use serde_json::{json, Value};
use siglake::batch::own_attributes;
use siglake::index::{attribute_term, ATTRIBUTE_VALUE_MAX};
use tokio::sync::{oneshot, OnceCell, Semaphore};

use super::*;
use crate::index::TermsUnder;
use crate::parquet_io::{of_its_dictionary, opens_to, Spilled, PAGE_HEADER};

/// How many keys or values are given where the question does not say.
pub const LIMIT: usize = 1_000;
/// The most that may be asked for.
pub const LIMIT_MOST: usize = 10_000;
/// The longest key or value given, in bytes, which is the longest value an
/// index holds as a term; and the longest a question may name.
pub const LONGEST: usize = ATTRIBUTE_VALUE_MAX;
/// The row groups of a range whose dictionaries are read, the latest first,
/// where the question does not ask for more: four billion rows of files as
/// they are written.
pub const KEYS_IN: usize = 4_096;
/// The row groups whose rows are read for the values under a key, the
/// latest first, where the question does not say how many: of those whose
/// dictionaries were read ([`KEYS_IN`]), and no more than take
/// [`VALUES_BYTES`] of the store.
pub const VALUES_IN: usize = 16;
const VALUES_BYTES: u64 = if cfg!(test) { 1 << 20 } else { 256 << 20 };
/// And as many more, the newest rows of a table being in many small files
/// until a merge has taken them, as it takes to have read this many rows,
/// while what is read is no more than [`VALUES_OPENED`] bytes opened. It
/// is these that reading takes its time by: a million log records come to
/// fifty to three hundred MB of attributes, and rows of long texts, of
/// which a list gains little, to as much as they are.
const VALUES_ROWS: u64 = 1 << 20;
const VALUES_OPENED: u64 = if cfg!(test) { 1 << 20 } else { 64 << 20 };
/// The most row groups a question may ask to have looked at.
pub const ROW_GROUPS_MOST: usize = 1 << 16;
/// The bytes of dictionaries a question has in memory at once, as they are
/// stored and again as they are opened; one alone may be longer.
const AT_ONCE: usize = 16 << 20;
/// The bytes of the indexes' dictionary blocks a question reads.
const TERMS_BYTES: u64 = if cfg!(test) { 64 << 10 } else { 64 << 20 };
/// Of the texts left out for their length, how many are told apart.
const TOLD_APART: usize = 10_000;

/// The columns of a table's own whose values are of a kind a menu lists:
/// each is one of a few words or numbers, with a dictionary in the file.
const COLUMNS: [&str; 14] = [
    "aggregation_temporality",
    "event_name",
    "metric_name",
    "metric_type",
    "metric_unit",
    "scope_name",
    "scope_version",
    "service_name",
    "severity_number",
    "severity_text",
    "span_kind",
    "span_name",
    "status_code",
    "status_message",
];

/// What a key is a key of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Of {
    /// The record itself: a log record, a span or a point.
    Record,
    Resource,
    Scope,
    /// None of them: it is a column of the table.
    Column,
}

impl Of {
    const ALL: [(Of, &'static str); 4] = [(Of::Record, "record"), (Of::Resource, "resource"), (Of::Scope, "scope"), (Of::Column, "column")];

    fn name(self) -> &'static str {
        Of::ALL[self as usize].1
    }
}

/// The type a value was sent as. A key sent as two is two keys here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    String,
    Int,
    Double,
    Bool,
}

impl Kind {
    const ALL: [(Kind, &'static str); 4] = [(Kind::String, "string"), (Kind::Int, "int"), (Kind::Double, "double"), (Kind::Bool, "bool")];

    fn name(self) -> &'static str {
        Kind::ALL[self as usize].1
    }

    fn named(name: &str) -> Option<Kind> {
        Kind::ALL.iter().find(|(_, named)| *named == name).map(|(kind, _)| *kind)
    }
}

/// What is asked of a table's attributes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Asked {
    /// The table, as a question in SQL names it.
    pub table: String,
    /// The first time asked about and the first after it, in nanoseconds
    /// since 1970. What is found is of whole row groups, so a list may hold
    /// what only a row a little outside of the two has.
    pub from: Option<i64>,
    pub to: Option<i64>,
    /// Only the keys or values that begin with one text and contain
    /// another: of a number or a boolean, as it is written.
    pub prefix: String,
    pub contains: String,
    pub limit: usize,
    /// How many row groups to look at. Of keys, whose dictionaries to
    /// read; of values, the rows of how many that hold the key.
    pub row_groups: Option<usize>,
    /// The values under this key; none said, the keys.
    pub values_of: Option<ValuesOf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValuesOf {
    pub key: String,
    /// Of these alone, and sent as this type alone; whichever, where it is
    /// not said.
    pub of: Option<Of>,
    pub kind: Option<Kind>,
}

/// A time as a question gives it: as a row of an answer has it, a whole
/// number of nanoseconds since 1970 (`timestamp_ns`), or as text
/// (`timestamp`).
fn time(name: &str, value: &Value) -> Result<i64, String> {
    let said = match value {
        Value::Number(number) => number.as_i64(),
        // A program whose numbers are not exact has it as text.
        Value::String(text) => text.parse().ok().or_else(|| arrow::compute::kernels::cast_utils::string_to_timestamp_nanos(text).ok()),
        _ => None,
    };
    said.ok_or_else(|| format!(r#""{name}" must be a time: a whole number of nanoseconds since 1970, or text such as "2026-01-31T12:00:00Z""#))
}

impl Asked {
    /// Read the body of a request for the keys of a table's attributes, or
    /// for the `values` under one, with the time it gives the question. As
    /// of a question in SQL, a name that is not known is refused, and so is
    /// a number past its most: a list is not cut shorter than was asked
    /// without a word.
    pub fn read(body: &[u8], values: bool) -> Result<(Asked, Option<Duration>), String> {
        let shape = match values {
            false => r#"the body must be {"table": "..."}, with "from", "to", "prefix", "contains", "limit", "row_groups" and "timeout_ms" if wanted"#,
            true => r#"the body must be {"table": "...", "key": "..."}, with "of", "type", "from", "to", "prefix", "contains", "limit", "row_groups" and "timeout_ms" if wanted"#,
        };
        let Ok(Value::Object(body)) = serde_json::from_slice::<Value>(body) else { return Err(shape.into()) };
        let mut asked = Asked { table: String::new(), from: None, to: None, prefix: String::new(), contains: String::new(), limit: LIMIT, row_groups: None, values_of: None };
        let (mut key, mut of, mut kind, mut within) = (None, None, None, None);
        for (name, value) in body {
            let text = |most: usize| match value.as_str() {
                Some(text) if text.len() <= most => Ok(text.to_string()),
                Some(_) => Err(format!("{name:?} may be {most} bytes at most")),
                None => Err(format!("{name:?} must be text: {shape}")),
            };
            let whole = |least: usize, most: usize| value.as_u64().map(|number| number as usize).filter(|number| (least..=most).contains(number)).ok_or_else(|| format!("{name:?} must be a whole number from {least} to {most}"));
            match name.as_str() {
                // A table's name is a word or a few, whoever made it.
                "table" => asked.table = text(4 * LONGEST)?,
                "from" => asked.from = Some(time(&name, &value)?),
                "to" => asked.to = Some(time(&name, &value)?),
                "prefix" => asked.prefix = text(LONGEST)?,
                "contains" => asked.contains = text(LONGEST)?,
                "limit" => asked.limit = whole(1, LIMIT_MOST)?,
                "row_groups" => asked.row_groups = Some(whole(0, ROW_GROUPS_MOST)?),
                "timeout_ms" => within = Some(Duration::from_millis(value.as_u64().filter(|ms| *ms > 0).ok_or(r#""timeout_ms" must be a whole number above 0"#)?)),
                "key" if values => key = Some(text(LONGEST)?),
                "of" if values => of = Some(value.as_str().and_then(|name| Of::ALL.iter().find(|(_, named)| *named == name)).ok_or(r#""of" must be "record", "resource", "scope" or "column""#)?.0),
                "type" if values => kind = Some(value.as_str().and_then(Kind::named).ok_or(r#""type" must be "string", "int", "double" or "bool""#)?),
                other => return Err(format!("the body has {other:?}, which is not known: {shape}")),
            }
        }
        if asked.table.is_empty() || (values && key.is_none()) {
            return Err(shape.into());
        }
        // The catalog would fail at it, and that is no failure of the reader's.
        if asked.table.contains('\0') {
            return Err(r#""table" has a zero byte, which no table's name has"#.into());
        }
        if asked.from.zip(asked.to).is_some_and(|(from, to)| from >= to) {
            return Err(r#""from" must be before "to""#.into());
        }
        asked.values_of = key.map(|key| ValuesOf { key, of, kind });
        Ok((asked, within))
    }

    /// The table, as a question in SQL that names it so does.
    pub(crate) fn reference(&self) -> TableReference {
        TableReference::parse_str(&self.table)
    }

    fn time(&self) -> TimeRange {
        TimeRange { lo: self.from.unwrap_or(i64::MIN), hi: self.to.map_or(i64::MAX, |to| to.saturating_sub(1)) }
    }

    /// Whether a key or a value is one of those asked for.
    fn wants(&self, text: &str) -> bool {
        text.starts_with(&self.prefix) && (self.contains.is_empty() || text.contains(&self.contains))
    }
}

/// The least `most` of the different things it is offered, in their order,
/// however many those are and however often each comes. It holds twice as
/// many at the most.
#[derive(Debug)]
struct Least<T> {
    kept: AHashSet<T>,
    most: usize,
    /// The greatest of the least there were when they were last sorted:
    /// nothing past it is among them.
    bar: Option<T>,
}

impl<T: Ord + Hash + Clone> Least<T> {
    fn of(most: usize) -> Self {
        Least { kept: AHashSet::new(), most, bar: None }
    }

    fn offer<Q: ?Sized + Ord + Hash>(&mut self, thing: &Q, own: impl FnOnce(&Q) -> T)
    where
        T: Borrow<Q>,
    {
        if self.bar.as_ref().is_some_and(|bar| thing > bar.borrow()) || self.kept.contains(thing) {
            return;
        }
        self.kept.insert(own(thing));
        if self.kept.len() >= self.most.saturating_mul(2) {
            let least = self.sorted();
            self.bar = least.last().cloned();
            self.kept = least.into_iter().collect();
        }
    }

    fn sorted(&self) -> Vec<T> {
        let mut all: Vec<T> = self.kept.iter().cloned().collect();
        all.sort_unstable();
        all.truncate(self.most);
        all
    }
}

/// A decimal, told from another and put before it as `f64::total_cmp` does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Decimal(i64);

impl Decimal {
    /// The bits, with those of a negative number but its sign turned
    /// about: greater numbers are greater then. Doing it twice undoes it.
    fn turned(bits: i64) -> i64 {
        bits ^ (((bits >> 63) as u64) >> 1) as i64
    }

    fn of(value: f64) -> Decimal {
        Decimal(Decimal::turned(if value.is_nan() { f64::NAN } else { value }.to_bits() as i64))
    }

    fn value(self) -> f64 {
        f64::from_bits(Decimal::turned(self.0) as u64)
    }
}

/// A decimal as an answer gives it. JSON has no number for one that is
/// none (`NaN`, `inf`), whose name is given.
fn double_told(value: f64) -> Value {
    serde_json::Number::from_f64(value).map_or_else(|| double_text(value).into(), Value::Number)
}

/// One value, of whichever type. In the order an answer gives them: the
/// texts by their bytes, the whole numbers, the decimals and the booleans,
/// each from the least.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Item {
    Text(Box<str>),
    Int(i64),
    Double(Decimal),
    Bool(bool),
}

impl Item {
    /// The value of `kind` that is written as `text`.
    fn read(kind: Kind, text: &str) -> Option<Item> {
        Some(match kind {
            Kind::String => Item::Text(text.into()),
            Kind::Int => Item::Int(text.parse().ok()?),
            Kind::Double => Item::Double(Decimal::of(text.parse().ok()?)),
            Kind::Bool => Item::Bool(text.parse().ok()?),
        })
    }

    /// The value and its type, as an answer gives them.
    fn json(&self) -> Value {
        let (value, kind) = match self {
            Item::Text(text) => (json!(text), Kind::String),
            Item::Int(value) => (json!(value), Kind::Int),
            Item::Double(value) => (double_told(value.value()), Kind::Double),
            Item::Bool(value) => (json!(value), Kind::Bool),
        };
        json!({"value": value, "type": kind.name()})
    }
}

/// The first of the texts or values of one type that are asked for: of the
/// ones it is offered, those that begin and contain as the question says,
/// and how many are longer than is given.
#[derive(Debug)]
struct Sieve {
    asked: Arc<Asked>,
    kept: Kept,
    long: AHashSet<u64>,
}

#[derive(Debug)]
enum Kept {
    Texts(Least<Box<str>>),
    Ints(Least<i64>),
    Doubles(Least<Decimal>),
    Bools(Least<bool>),
}

impl Sieve {
    fn of(asked: &Arc<Asked>, kind: Kind) -> Sieve {
        // One more than is given, which says that there are more.
        let most = asked.limit + 1;
        let kept = match kind {
            Kind::String => Kept::Texts(Least::of(most)),
            Kind::Int => Kept::Ints(Least::of(most)),
            Kind::Double => Kept::Doubles(Least::of(most)),
            Kind::Bool => Kept::Bools(Least::of(most)),
        };
        Sieve { asked: asked.clone(), kept, long: AHashSet::new() }
    }

    fn text(&mut self, text: &str) {
        if !self.asked.wants(text) {
            return;
        }
        if text.len() > LONGEST {
            if self.long.len() < TOLD_APART {
                let mut hash = AHasher::default();
                text.hash(&mut hash);
                self.long.insert(hash.finish());
            }
        } else if let Kept::Texts(kept) = &mut self.kept {
            kept.offer(text, |text| text.into());
        }
    }

    /// Whether every number is wanted, and none need be written to be told.
    fn wants_all(&self) -> bool {
        self.asked.prefix.is_empty() && self.asked.contains.is_empty()
    }

    fn int(&mut self, value: i64) {
        if self.wants_all() || self.asked.wants(&int_text(value)) {
            if let Kept::Ints(kept) = &mut self.kept {
                kept.offer(&value, |value| *value);
            }
        }
    }

    fn double(&mut self, value: f64) {
        // Asked for as the answer gives it: SQL writes `1e+21` as `1e21`.
        let wanted = || match double_told(value) {
            Value::String(name) => self.asked.wants(&name),
            number => self.asked.wants(&number.to_string()),
        };
        if self.wants_all() || wanted() {
            if let Kept::Doubles(kept) = &mut self.kept {
                kept.offer(&Decimal::of(value), |value| *value);
            }
        }
    }

    fn bool(&mut self, value: bool) {
        if self.asked.wants(bool_text(value)) {
            if let Kept::Bools(kept) = &mut self.kept {
                kept.offer(&value, |value| *value);
            }
        }
    }

    /// What is written as `text`, whatever its type: a term of an index, or
    /// what another sieve of the same type kept.
    fn written(&mut self, text: &str) {
        match &self.kept {
            Kept::Texts(_) => self.text(text),
            Kept::Ints(_) => text.parse().into_iter().for_each(|value| self.int(value)),
            Kept::Doubles(_) => text.parse().into_iter().for_each(|value| self.double(value)),
            Kept::Bools(_) => text.parse().into_iter().for_each(|value| self.bool(value)),
        }
    }

    /// A dictionary's entries, as its page holds them: each a text behind
    /// its length, or a number of four bytes.
    fn page(&mut self, page: &[u8], entries: u32) -> anyhow::Result<()> {
        match &self.kept {
            Kept::Texts(_) => texts(page, entries, |text| self.text(text)),
            Kept::Ints(_) => {
                page.chunks_exact(4).take(entries as usize).for_each(|bytes| self.int(i32::from_le_bytes(bytes.try_into().expect("four bytes")).into()));
                Ok(())
            }
            _ => anyhow::bail!("a dictionary of a type no column here has"),
        }
    }

    /// What it kept, in order, as written.
    fn sorted(&self) -> Vec<String> {
        match &self.kept {
            Kept::Texts(kept) => kept.sorted().into_iter().map(String::from).collect(),
            Kept::Ints(kept) => kept.sorted().into_iter().map(int_text).collect(),
            Kept::Doubles(kept) => kept.sorted().into_iter().map(|value| double_text(value.value())).collect(),
            Kept::Bools(kept) => kept.sorted().into_iter().map(|value| bool_text(value).to_string()).collect(),
        }
    }

    /// The bytes it may hold, each text taken for as long as one may be.
    fn size(&self) -> usize {
        let each = match &self.kept {
            Kept::Texts(kept) => kept.kept.capacity() * std::mem::size_of::<Box<str>>() + kept.kept.len() * LONGEST,
            Kept::Ints(kept) => kept.kept.capacity() * 8,
            Kept::Doubles(kept) => kept.kept.capacity() * 8,
            Kept::Bools(_) => 2,
        };
        std::mem::size_of::<Sieve>() + each + self.long.capacity() * 8
    }
}

/// Each text of a dictionary's page: its length in four bytes, and then it.
fn texts(page: &[u8], entries: u32, mut each: impl FnMut(&str)) -> anyhow::Result<()> {
    let mut left = page;
    for _ in 0..entries {
        let (length, rest) = left.split_first_chunk::<4>().context("a dictionary ends within an entry")?;
        let length = u32::from_le_bytes(*length) as usize;
        let text = rest.get(..length).context("a dictionary ends within an entry")?;
        each(&String::from_utf8_lossy(text));
        left = &rest[length..];
    }
    Ok(())
}

/// The first of the values under a key, as an aggregate of the rows that
/// hold one: what [`Sieve`] keeps, of each stream of rows and then of what
/// the streams kept. It is made for one question and is no function a
/// question in SQL can name.
#[derive(Debug, Clone)]
struct First {
    signature: Signature,
    asked: Arc<Asked>,
    kind: Kind,
}

impl PartialEq for First {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind && self.asked == other.asked
    }
}

impl Eq for First {}

impl Hash for First {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (self.kind, &self.asked.table, &self.asked.prefix, &self.asked.contains, self.asked.limit).hash(state);
    }
}

/// A list of texts, as [`First`] gives them and as a [`Look`] does.
fn texts_type() -> DataType {
    DataType::List(Arc::new(arrow::datatypes::Field::new_list_field(DataType::Utf8, true)))
}

impl AggregateUDFImpl for First {
    fn name(&self) -> &str {
        "first_values"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(texts_type())
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(Sieve::of(&self.asked, self.kind)))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<arrow::datatypes::FieldRef>> {
        Ok(vec![Arc::new(arrow::datatypes::Field::new(args.name, texts_type(), true))])
    }
}

impl Accumulator for Sieve {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        match &self.kept {
            Kept::Texts(_) => as_string_array(&values[0])?.iter().flatten().for_each(|text| self.text(text)),
            Kept::Ints(_) => match values[0].as_primitive_opt::<Int32Type>() {
                Some(values) => values.iter().flatten().for_each(|value| self.int(value.into())),
                None => as_int64_array(&values[0])?.iter().flatten().for_each(|value| self.int(value)),
            },
            Kept::Doubles(_) => as_float64_array(&values[0])?.iter().flatten().for_each(|value| self.double(value)),
            Kept::Bools(_) => as_boolean_array(&values[0])?.iter().flatten().for_each(|value| self.bool(value)),
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for kept in as_list_array(&states[0])?.iter().flatten() {
            as_string_array(&kept)?.iter().flatten().for_each(|text| self.written(text));
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let kept: Vec<ScalarValue> = self.sorted().into_iter().map(ScalarValue::from).collect();
        Ok(ScalarValue::List(ScalarValue::new_list_nullable(&kept, &DataType::Utf8)))
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn size(&self) -> usize {
        Sieve::size(self)
    }
}

/// Where in a table a key of the question's may stand: a map of
/// attributes, or a column of the table's own.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Place {
    of: Of,
    kind: Kind,
    column: String,
}

impl Place {
    /// The map of texts this one is beside, by whose name an index says
    /// that it holds the attributes of either.
    fn base(&self) -> &str {
        siglake::batch::typed_base(&self.column).unwrap_or(&self.column)
    }

    /// The leaf of a file that has the keys, or the column itself.
    fn leaf(&self, footer: &ParquetMetaData) -> Option<usize> {
        footer.file_metadata().schema_descr().columns().iter().position(|leaf| match leaf.path().parts() {
            [column] => self.of == Of::Column && *column == self.column,
            [map, _, key] => self.of != Of::Column && *map == self.column && key == "key",
            _ => false,
        })
    }
}

/// The places of a table of `shape` with `schema`, in the order of [`Of`]
/// and then of [`Kind`].
fn places(shape: Shape, schema: &Schema) -> Vec<Place> {
    let maps = [(Of::Record, own_attributes(shape)), (Of::Resource, Some(col::RESOURCE_ATTRIBUTES)), (Of::Scope, Some(col::SCOPE_ATTRIBUTES))];
    let of_maps = maps.into_iter().filter_map(|(of, map)| Some((of, map?))).flat_map(|(of, map)| {
        let [ints, doubles, bools] = siglake::batch::TYPED_ENDINGS;
        [(Kind::String, ""), (Kind::Int, ints), (Kind::Double, doubles), (Kind::Bool, bools)].map(|(kind, ending)| Place { of, kind, column: format!("{map}{ending}") })
    });
    let of_columns = COLUMNS.into_iter().filter_map(|name| {
        let kind = match schema.field_with_name(name).ok()?.data_type() {
            DataType::Utf8 => Kind::String,
            _ => Kind::Int,
        };
        Some(Place { of: Of::Column, kind, column: name.to_string() })
    });
    of_maps.filter(|place| schema.field_with_name(&place.column).is_ok()).chain(of_columns).collect()
}

/// The bytes of a file from one place in it on.
struct Piece {
    from: u64,
    bytes: Bytes,
}

impl Length for Piece {
    fn len(&self) -> u64 {
        self.from + self.bytes.len() as u64
    }
}

impl ChunkReader for Piece {
    type T = Cursor<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(Cursor::new(self.get_bytes(start, self.len().saturating_sub(start) as usize)?))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let outside = || parquet::errors::ParquetError::General(format!("{length} bytes at {start} are outside of the dictionary read"));
        let at = start.checked_sub(self.from).ok_or_else(outside)? as usize;
        let end = at.checked_add(length).filter(|end| *end <= self.bytes.len()).ok_or_else(outside)?;
        Ok(self.bytes.slice(at..end))
    }
}

/// What the dictionaries of a question's row groups say, as it is found.
#[derive(Debug)]
struct Said {
    /// What was found in each place: of keys, the keys; of values, a
    /// column's, or those an index lists under the key.
    sieves: Vec<Sieve>,
    /// The places of each row group whose rows may hold the key asked of:
    /// its dictionary has it, or does not say.
    holds: BTreeMap<usize, Vec<usize>>,
    /// The row groups with a dictionary that is not all there is.
    spilled: AHashSet<usize>,
    /// The row groups whose keys, or whose values of a column, are in the
    /// sieves.
    told_of: BTreeSet<usize>,
    /// The bytes `holds`, `spilled` and `told_of` take, about.
    noted: usize,
    /// The memory all of it may take, which is the question's.
    held: MemoryReservation,
}

/// What a [`Said`] takes, about, to note a row group in one of its sets; and
/// to note the first place of one whose rows may hold the key, and each
/// other. A set that grows holds up to twice what is in it.
const NOTED: usize = 3 * std::mem::size_of::<usize>();
const NOTED_FIRST: usize = 3 * std::mem::size_of::<(usize, Vec<usize>)>();
const NOTED_PLACE: usize = 2 * std::mem::size_of::<usize>();

/// Why an answer may lack something, as a program reads it.
enum Why {
    /// The range has more than was looked at: row groups and files looked
    /// at, and the files there are.
    Range { row_groups: usize, files: usize, of_files: usize },
    /// Rows were read of some of the row groups that hold the key.
    Rows { read: usize, of: usize },
    /// Of these row groups the index alone was asked, which does not list
    /// a value few rows hold.
    Index { row_groups: usize },
    /// A dictionary that did not hold every key of its row group.
    Dictionary { row_groups: usize },
    /// About how many there are that are longer than is given.
    Long { left_out: u64 },
    /// There are more than were asked for.
    Limit { limit: usize },
}

impl Why {
    fn json(&self) -> Value {
        match self {
            Why::Range { row_groups, files, of_files } => json!({"why": "range", "row_groups": row_groups, "files": files, "of_files": of_files}),
            Why::Rows { read, of } => json!({"why": "rows", "row_groups": read, "of_row_groups": of}),
            Why::Index { row_groups } => json!({"why": "index", "row_groups": row_groups}),
            Why::Dictionary { row_groups } => json!({"why": "dictionary", "row_groups": row_groups}),
            Why::Long { left_out } => json!({"why": "long", "bytes": LONGEST, "left_out": left_out}),
            Why::Limit { limit } => json!({"why": "limit", "limit": limit}),
        }
    }
}

/// What was found without reading a row, and the row groups whose rows are
/// to be read.
#[derive(Debug)]
struct Found {
    /// The keys of each place, or the values of its type, as written; and
    /// how many were too long.
    kept: Vec<(Vec<String>, u64)>,
    /// Of each place, the row groups.
    units: Vec<Vec<Unit>>,
    /// What the rows to be read are planned to be, whichever places they
    /// are read in: files, row groups, rows and bytes of the store.
    planned: [u64; 4],
    /// The reasons there may be more, and since when there is none but a
    /// text's length.
    why: Vec<Value>,
    since: Option<i64>,
    /// The times of the first and of the last row of the row groups that
    /// what is told is from, those whose rows are to be read among them.
    times: Option<(i64, i64)>,
    /// The memory of what is kept and of the row groups, the question's.
    _held: [MemoryReservation; 2],
}

/// One question about a table's attributes: what is found for it without
/// reading a row, by the first who needs it as the plan is made. A table of
/// its own, of a row for each place something was found in.
#[derive(Debug)]
pub struct Look {
    pub(crate) table: Arc<LogsTable>,
    asked: Arc<Asked>,
    places: Vec<Place>,
    found: OnceCell<Found>,
}

/// The rows of a table that hold a key in one place, of the row groups a
/// [`Look`] chose.
#[derive(Debug)]
pub struct RowsUnder {
    pub(crate) look: Arc<Look>,
    place: usize,
}

/// The columns of the one row that each part of an answer is: the place it
/// is of, what was found there, about how many were too long; and in one
/// row what there is to say of the whole.
fn part_schema() -> SchemaRef {
    let field = |name: &str, kind| arrow::datatypes::Field::new(name, kind, true);
    Arc::new(Schema::new(vec![field("of", DataType::Utf8), field("type", DataType::Utf8), field("column", DataType::Utf8), field("found", texts_type()), field("long", DataType::UInt64), field("said", DataType::Utf8)]))
}

/// The plan of what `asked` asks of `table`: what a [`Look`] finds, and for
/// the values under a key those of the rows it leaves to be read, of each
/// place a row.
pub(crate) fn plan(table: Arc<LogsTable>, asked: Arc<Asked>) -> Result<LogicalPlan> {
    let mut places = places(table.shape, &table.schema);
    if let Some(of) = &asked.values_of {
        let columns: Vec<&str> = places.iter().filter(|place| place.of == Of::Column).map(|place| place.column.as_str()).collect();
        if of.of == Some(Of::Column) && !columns.contains(&of.key.as_str()) {
            return plan_err!("{:?} is no column of {} whose values are told here: those are {}", of.key, asked.table, columns.join(", "));
        }
        places.retain(|place| (place.of != Of::Column || place.column == of.key) && of.of.is_none_or(|of| place.of == of) && of.kind.is_none_or(|kind| place.kind == kind));
    }
    let look = Arc::new(Look { table, asked: asked.clone(), places, found: OnceCell::new() });
    let mut plan = LogicalPlanBuilder::scan("found", provider_as_source(look.clone()), None)?;
    let Some(of) = &asked.values_of else { return plan.build() };
    for (at, place) in look.places.iter().enumerate() {
        let value = match place.of {
            Of::Column => column(&place.column),
            _ => get_field(column(&place.column), of.key.as_str()),
        };
        let first = AggregateUDF::new_from_impl(First { signature: Signature::any(1, Volatility::Immutable), asked: asked.clone(), kind: place.kind });
        let mut worked_out = vec![first.call(vec![value.clone()]).alias("found")];
        let long = match place.kind {
            Kind::String => {
                let long = octet_length(value.clone()).gt(lit(LONGEST as i32));
                let wanted = starts_with(value.clone(), lit(asked.prefix.as_str())).and(contains(value.clone(), lit(asked.contains.as_str())));
                worked_out.push(approx_distinct(value).filter(long.and(wanted)).build()?.alias("long"));
                column("long")
            }
            _ => lit(0u64).alias("long"),
        };
        let rows = LogicalPlanBuilder::scan("rows", provider_as_source(Arc::new(RowsUnder { look: look.clone(), place: at })), None)?
            .aggregate(Vec::<Expr>::new(), worked_out)?
            .project(vec![lit(place.of.name()).alias("of"), lit(place.kind.name()).alias("type"), lit(place.column.as_str()).alias("column"), column("found"), long, lit(ScalarValue::Utf8(None)).alias("said")])?;
        plan = plan.union(rows.build()?)?;
    }
    plan.build()
}

/// The row groups of a range a [`Look`] is at, the latest first.
struct Reached {
    units: Vec<Unit>,
    /// The files whose row groups they are of, and the files of the range.
    files: usize,
    of_files: usize,
    /// The latest time of a row group that is not among them.
    past: Option<i64>,
    /// The memory `units` take, which is the question's.
    held: MemoryReservation,
}

/// The memory of the question `state` is of, for what a look at attributes
/// holds to say what it is to read: the row groups it is at and what is
/// noted of each, for as long as it looks, and those whose rows are to be
/// read for as long as its plan is held. A question in SQL has as much
/// counted of the row groups its scans are to read
/// ([`LogsTable::parquet_of`]), and a look at the keys has no scan.
fn room_to_say(state: &dyn Session) -> MemoryReservation {
    MemoryConsumer::new("what a look at attributes is to read").register(crate::held::task_of(state).memory_pool())
}

/// How a look is asked to have less to read, told with a refusal of the
/// memory it takes to say what that is. A shorter range has less. Fewer
/// `row_groups` may not: every row group of the files that are opened is
/// counted, and those whose rows are then not read for the values under a
/// key are asked of the indexes, which takes room to say as well.
const LESS_BY_TIME: &str = "ask for a shorter range, with \"from\" and \"to\": fewer \"row_groups\" take as much";
const LESS_BY_EITHER: &str = "ask for a shorter range, with \"from\" and \"to\"; fewer \"row_groups\" may be enough";
/// The same with a refusal of what the dictionaries and the indexes take:
/// they are read of some row groups at a time, and what they say is kept up
/// to the `limit`.
const LESS_FOUND: &str = "a shorter range, with \"from\" and \"to\", or a smaller \"limit\" may be enough";

/// The bytes a list of row groups takes, with room for `row_groups` of them.
/// The name of each one's file and its footer are shared.
fn listing(row_groups: usize) -> usize {
    row_groups.saturating_mul(std::mem::size_of::<Unit>())
}

impl LogsTable {
    /// The times of the first and of the last row of `unit`, as the table
    /// writes them, or of its file where only that is known: in
    /// nanoseconds.
    fn spans(&self, unit: &Unit) -> (i64, i64) {
        self.between(&unit.file, unit.times)
    }

    /// The same of a row group of `file` whose footer says `times` of it.
    fn between(&self, file: &File, times: Option<(i64, i64)>) -> (i64, i64) {
        match (times, self.time_unit_ns()) {
            (Some((first, last)), Some(unit_ns)) => (first.saturating_mul(unit_ns), last.saturating_mul(unit_ns)),
            _ => (file.min_ts_ns, file.max_ts_ns),
        }
    }

    /// The latest time a row of `unit` may have, in nanoseconds.
    fn ends(&self, unit: &Unit) -> i64 {
        self.spans(unit).1.saturating_add(unit.times.and(self.time_unit_ns()).map_or(0, |unit_ns| unit_ns - 1))
    }

    /// The latest `most` row groups with a row in `time`. No more footers
    /// are read than it takes to have as many, in lots of as many files as
    /// are asked at once. What they take is counted where `held` is, those
    /// of each lot before the footers of the next are read: twice over until
    /// they stand in their order, since they come as a list of their own and
    /// are put in order beside themselves. Where there is no room for them the
    /// asker is told what makes them fewer: `least` is the fewest a look of
    /// this kind asks for, however few `row_groups` its asker names, and one
    /// that had as many before it was refused would have ended there.
    async fn latest(&self, time: TimeRange, most: usize, least: usize, held: MemoryReservation) -> Result<Reached> {
        let loaded = self.loaded().await?;
        let mut files: Vec<File> = loaded.files.iter().filter(|file| time.overlaps(file)).cloned().collect();
        files.sort_by(|a, b| (b.max_ts_ns, &a.key).cmp(&(a.max_ts_ns, &b.key)));
        let of_files = files.len();
        let named = files.capacity() * std::mem::size_of::<File>() + files.iter().map(|file| file.key.as_ref().len() + file.index.as_ref().map_or(0, |(index, _)| index.as_ref().len())).sum::<usize>();
        held.try_resize(named).map_err(|refused| crate::held::less_by(refused, LESS_BY_TIME))?;
        let placing = self.time_unit_ns().map(|unit_ns| (time, unit_ns, false));
        let mut left = files.into_iter();
        let mut units = Vec::new();
        while units.len() < most {
            let lot: Vec<_> = left.by_ref().take(self.options.lookups.max(1)).map(|file| (file, None)).collect();
            if lot.is_empty() {
                break;
            }
            let how = if units.len() < least { LESS_BY_TIME } else { LESS_BY_EITHER };
            units.extend(self.placed_units(lot, placing, None).await?.0.into_iter().map(|(_, unit)| unit));
            held.try_resize(named + 2 * listing(units.capacity())).map_err(|refused| crate::held::less_by(refused, how))?;
        }
        units.sort_by_key(|unit| std::cmp::Reverse(self.ends(unit)));
        let cut = units.split_off(most.min(units.len()));
        let files = units.iter().map(|unit| &unit.file.key).collect::<HashSet<_>>().len();
        let past = left.map(|file| file.max_ts_ns).chain(cut.iter().map(|unit| self.ends(unit))).max();
        drop(cut);
        units.shrink_to_fit();
        held.try_resize(listing(units.capacity()))?;
        Ok(Reached { units, files, of_files, past, held })
    }
}

/// How many of the turns of [`AT_ONCE`] `bytes` take: one for each KiB, and
/// every one where they are more.
fn turns(bytes: u64) -> u32 {
    bytes.div_ceil(1 << 10).clamp(1, (AT_ONCE >> 10) as u64) as u32
}

/// Whether the rows of one more row group are read for the values under a
/// key, of which `read` have been, of `rows` rows, and which with it take
/// `bytes` of the store, and `opened` of them opened: as many as were
/// `asked` for, or else as many as are read unasked.
fn goes_on(asked: Option<usize>, read: usize, rows: u64, bytes: u64, opened: u64) -> bool {
    let more = || rows < VALUES_ROWS && opened <= VALUES_OPENED;
    asked.map_or(read == 0 || ((read < VALUES_IN || more()) && bytes <= VALUES_BYTES), |asked| read < asked)
}

/// The bytes the chunks of `columns` take of `group`, as they are stored
/// and as they are opened.
fn taken(group: &RowGroupMetaData, columns: &AHashSet<&str>) -> (u64, u64) {
    let of = |chunk: &&ColumnChunkMetaData| chunk.column_path().parts().first().is_some_and(|top| columns.contains(top.as_str()));
    group.columns().iter().filter(of).fold((0, 0), |sum, chunk| (sum.0 + chunk.compressed_size().max(0) as u64, sum.1 + chunk.uncompressed_size().max(0) as u64))
}

/// Where `chunk` has its dictionary, when it has one: before its first page
/// of rows.
fn dictionary(chunk: &ColumnChunkMetaData) -> Option<Range<u64>> {
    let start = u64::try_from(chunk.dictionary_page_offset()?).ok()?;
    let end = u64::try_from(chunk.data_page_offset()).ok()?;
    (start < end).then_some(start..end)
}

/// A dictionary to be read.
struct Wanted {
    place: usize,
    leaf: usize,
    /// Whether the footer says that it holds everything its chunk does.
    whole: bool,
    dictionary: Range<u64>,
    /// Where the chunk's last page begins, when only that says so.
    page: Option<Range<u64>>,
}

/// The page of the dictionary of `chunk`, whose bytes in its file begin at
/// `from`: what it holds, and how many entries.
fn opened(chunk: &ColumnChunkMetaData, rows: i64, from: u64, bytes: Bytes) -> anyhow::Result<(Bytes, u32)> {
    let page = SerializedPageReader::new(Arc::new(Piece { from, bytes }), chunk, rows.max(0) as usize, None)?.get_next_page()?;
    match page {
        Some(Page::DictionaryPage { buf, num_values, .. }) => Ok((buf, num_values)),
        _ => anyhow::bail!("there is no dictionary where the file says there is one"),
    }
}

/// The first time and the last of two stretches of time.
fn both(one: (i64, i64), other: (i64, i64)) -> (i64, i64) {
    (one.0.min(other.0), one.1.max(other.1))
}

/// What the indexes answered of the values under a key.
#[derive(Default)]
struct ByIndex {
    /// How many row groups were answered for in every place they hold the
    /// key.
    whole: usize,
    /// The times of the first and of the last row of all that was answered
    /// for, those beside the row groups that were asked of among them: a
    /// merge puts one row group of an index over as many as it copies.
    times: Option<(i64, i64)>,
}

impl Look {
    async fn found(&self, state: &dyn Session) -> Result<&Found> {
        self.found.get_or_try_init(|| self.look(state)).await
    }

    async fn look(&self, state: &dyn Session) -> Result<Found> {
        let (asked, values) = (&self.asked, self.asked.values_of.is_some());
        let most = asked.row_groups.map_or(KEYS_IN, |row_groups| if values { row_groups.max(KEYS_IN) } else { row_groups });
        let Reached { units, files, of_files, past, held: _reached } = self.table.latest(asked.time(), most, if values { KEYS_IN } else { 1 }, room_to_say(state)).await?;
        let mut why = Vec::new();
        if past.is_some() {
            why.push(Why::Range { row_groups: units.len(), files, of_files });
        }
        let mut said = self.dictionaries(state, &units).await.map_err(|refused| crate::held::less_by(refused, LESS_FOUND))?;
        // The latest time of what is not known in full.
        let mut since = past.max(said.spilled.iter().filter(|_| !values).map(|&at| self.table.ends(&units[at])).max());
        if !values && !said.spilled.is_empty() {
            why.push(Why::Dictionary { row_groups: said.spilled.len() });
        }
        let mut told_of = std::mem::take(&mut said.told_of);
        // No row says more of the keys: what there is of them is its dictionaries'.
        let holds = if values { std::mem::take(&mut said.holds) } else { BTreeMap::new() };
        let of_row_groups = holds.len();
        // The rows of the latest of them, and of no other between: so that
        // from some time on every row was read. The plan's to hold, and
        // counted as they are chosen: a list that grows may be half empty.
        let to_read = room_to_say(state);
        let (mut read, mut files_read) = (vec![Vec::new(); self.places.len()], HashSet::new());
        let mut holding = holds.into_iter().peekable();
        let (mut row_groups, mut rows, mut bytes, mut opened) = (0, 0u64, 0u64, 0u64);
        // What the rows are read from is what is counted: of a map its
        // file's copy of the short values, where the key has no other.
        let maps = self.places.iter().filter(|place| place.of != Of::Column).map(|place| (place.column.clone(), asked.values_of.iter().map(|of| of.key.clone()).collect())).collect();
        let (by_key, mut read_as) = (crate::short::Asked { maps, ..Default::default() }, AHashMap::new());
        while let Some((at, places)) = holding.peek() {
            let unit = &units[*at];
            let footer = read_as.entry(&unit.file.key).or_insert_with(|| unit.footer.as_ref().map(|footer| self.table.footers.by_key(&unit.file.key, (**footer).clone(), &by_key)));
            let columns = places.iter().map(|&place| self.places[place].column.as_str()).collect();
            let more = footer.as_ref().map_or((0, 0), |footer| taken(footer.row_group(unit.row_group), &columns));
            if !goes_on(asked.row_groups, row_groups, rows, bytes + more.0, opened + more.1) {
                break;
            }
            (bytes, opened) = (bytes + more.0, opened + more.1);
            to_read.try_grow(listing(2 * places.len())).map_err(|refused| crate::held::less_by(refused, LESS_BY_EITHER))?;
            for &place in places {
                read[place].push(units[*at].clone());
            }
            files_read.insert(&units[*at].file.key);
            told_of.insert(*at);
            row_groups += 1;
            rows += units[*at].rows;
            holding.next();
        }
        let rest: Vec<(usize, Vec<usize>)> = holding.collect();
        let (mut kept, mut listed_of) = (said.sieves, None);
        if !rest.is_empty() {
            since = since.max(rest.iter().map(|(at, _)| self.table.ends(&units[*at])).max());
            why.push(Why::Rows { read: row_groups, of: of_row_groups });
            let (by_index, listed) = self.listed(state, &units, &rest, kept, &said.held).await?;
            kept = listed;
            if by_index.whole > 0 {
                why.push(Why::Index { row_groups: by_index.whole });
            }
            listed_of = by_index.times;
        }
        said.held.try_resize(kept.iter().map(Sieve::size).sum())?;
        read.iter_mut().for_each(Vec::shrink_to_fit);
        to_read.try_resize(read.iter().map(|units| listing(units.capacity())).sum())?;
        let kept = kept.iter().map(|sieve| (sieve.sorted(), sieve.long.len() as u64)).collect();
        // The first time nothing after which is unknown, where the range has
        // one, and there is one: not after the last a row may have.
        let since = since.and_then(|at| at.checked_add(1)).filter(|at| asked.to.is_none_or(|to| *at < to));
        let times = told_of.iter().map(|&at| self.table.spans(&units[at])).chain(listed_of).reduce(both);
        Ok(Found { kept, units: read, planned: [files_read.len() as u64, row_groups as u64, rows, bytes], why: why.iter().map(Why::json).collect(), since, times, _held: [said.held, to_read] })
    }

    /// What the dictionaries of `units` say: of the keys asked for, which
    /// there are; of a key, which of them hold it; and of a column, its
    /// values.
    async fn dictionaries(&self, state: &dyn Session, units: &[Unit]) -> Result<Said> {
        let key = self.asked.values_of.as_ref().map(|of| of.key.clone());
        // Of keys, each place's are texts, whatever is under them.
        let sieves = self.places.iter().map(|place| Sieve::of(&self.asked, if key.is_none() { Kind::String } else { place.kind })).collect();
        let in_maps: Arc<[bool]> = self.places.iter().map(|place| place.of != Of::Column).collect();
        // What is held of the dictionaries is the question's.
        let counted = Arc::new(MemoryConsumer::new("the dictionaries of a look at attributes").register(crate::held::task_of(state).memory_pool()));
        let said = Arc::new(Mutex::new(Said { sieves, holds: BTreeMap::new(), spilled: AHashSet::new(), told_of: BTreeSet::new(), noted: 0, held: counted.new_empty() }));
        let (stored, open) = (Arc::new(Semaphore::new(AT_ONCE >> 10)), Arc::new(Semaphore::new(AT_ONCE >> 10)));
        let store = self.table.asking();
        // Of each file, where each place's leaf is, and whose dictionaries do not hold everything.
        type InFile = (Vec<(usize, usize)>, Option<Spilled>);
        let mut in_files: AHashMap<&Path, InFile> = AHashMap::new();
        // Which dictionaries of a row group are read, told as its turn comes:
        // of every row group at once they would be the most a look holds.
        let mut wanted_of = |at: usize| -> Result<Vec<Wanted>> {
            let unit = &units[at];
            let nothing_of = |place| {
                let mut said = said.lock().expect("what is said");
                said.nothing_of(at, place);
                said.count()
            };
            let mut wanted: Vec<Wanted> = Vec::new();
            let Some(footer) = &unit.footer else {
                (0..self.places.len()).try_for_each(nothing_of)?;
                return Ok(wanted);
            };
            let (leaves, spilled) = in_files.entry(&unit.file.key).or_insert_with(|| {
                // The table's own columns are its keys without a look.
                let looked_at = self.places.iter().enumerate().filter(|(_, place)| key.is_some() || place.of != Of::Column);
                (looked_at.filter_map(|(place, of)| Some((place, of.leaf(footer)?))).collect(), Spilled::of(footer))
            });
            let group = footer.row_group(unit.row_group);
            for &(place, leaf) in leaves.iter() {
                match dictionary(group.column(leaf)) {
                    Some(range) => {
                        let whole = spilled.as_ref().map_or(Some(false), |spilled| spilled.whole(unit.row_group, leaf));
                        // Where the footer does not say, the chunk's last page does.
                        let last = || footer.page_index()?.offset_index(unit.row_group, leaf)?.page_locations().last().and_then(|page| {
                            let at = u64::try_from(page.offset).ok()?;
                            Some(at..at + PAGE_HEADER.min(u64::try_from(page.compressed_page_size).ok()?))
                        });
                        let page = if whole.is_none() { last() } else { None };
                        wanted.push(Wanted { place, leaf, whole: whole.unwrap_or(false), dictionary: range, page });
                    }
                    // Of a column written without a dictionary only its rows say what it holds.
                    None => nothing_of(place)?,
                }
            }
            Ok(wanted)
        };
        let reads = (0..units.len()).filter_map(|at| {
            let wanted = match wanted_of(at) {
                Ok(wanted) if wanted.is_empty() => return None,
                wanted => wanted,
            };
            let (path, row_group, footer) = (units[at].file.key.clone(), units[at].row_group, units[at].footer.clone());
            let (footers, store, said, counted, stored, open, in_maps, key) = (self.table.footers.clone(), store.clone(), said.clone(), counted.clone(), stored.clone(), open.clone(), in_maps.clone(), key.clone());
            let reading = async move {
                let (wanted, Some(footer)) = (wanted?, footer) else { return Ok(()) };
                let group = footer.row_group(row_group);
                let ranges: Vec<Range<u64>> = wanted.iter().flat_map(|wanted| [Some(wanted.dictionary.clone()), wanted.page.clone()]).flatten().collect();
                let bytes: u64 = ranges.iter().map(|range| range.end - range.start).sum();
                let _stored = stored.acquire_many(turns(bytes)).await.map_err(|err| DataFusionError::External(Box::new(err)))?;
                let held: MemoryReservation = counted.new_empty();
                held.try_grow(bytes as usize)?;
                // Said with why, and still known for the store's failure it is.
                let said_why = |err: object_store::Error| {
                    let why = format!("read the dictionaries of row group {row_group} of {path}: {err}");
                    df(anyhow::Error::new(err).context(why))
                };
                let read = footers.ranges(store.as_ref(), &path, &ranges).await.map_err(said_why)?;
                let mut read = read.into_iter();
                for Wanted { place, leaf, whole, dictionary, page } in wanted {
                    let (chunk, bytes) = (group.column(leaf), read.next().unwrap_or_default());
                    let whole = whole || page.and_then(|_| of_its_dictionary(&read.next()?)).unwrap_or(false);
                    // How many turns it takes is by all of the chunk, which is no less.
                    let _open = open.acquire_many(turns(chunk.uncompressed_size().max(0) as u64)).await.map_err(|err| DataFusionError::External(Box::new(err)))?;
                    // Counted before it is opened, by what its header says it comes to.
                    let taken = held.size();
                    held.try_grow(opens_to(&bytes).unwrap_or(0).min(chunk.uncompressed_size().max(0) as usize))?;
                    let what = || format!("the dictionary of {} in row group {row_group} of {path}", chunk.column_path());
                    let (page, entries) = opened(chunk, group.num_rows(), dictionary.start, bytes).with_context(what).map_err(df)?;
                    held.try_resize(taken + page.len())?;
                    {
                        let mut said = said.lock().expect("what is said");
                        said.of(at, place, key.as_deref().filter(|_| in_maps[place]), whole, &page, entries).with_context(what).map_err(df)?;
                        // Told as what it is, a question's memory, and not of this dictionary.
                        said.count()?;
                    }
                    held.try_resize(taken)?;
                }
                Ok::<_, DataFusionError>(())
            };
            // Ended with the look: what it holds of the question's memory is given back.
            Some(async move { SpawnedTask::spawn(reading).join().await.map_err(|err| DataFusionError::External(Box::new(err)))? })
        });
        futures::stream::iter(reads).buffer_unordered(self.table.options.lookups.max(1)).try_for_each(|()| std::future::ready(Ok(()))).await?;
        let said = Arc::try_unwrap(said).map_err(|_| DataFusionError::Internal("a dictionary is still being read".into()))?;
        Ok(said.into_inner().expect("what is said"))
    }

    /// The values under the key that the indexes of the files list, of the
    /// row groups `rest` whose rows are not read, added to `sieves`: with
    /// what the indexes answered for. What it holds meanwhile is counted
    /// where `held` is, which has `sieves` as they come counted already.
    ///
    /// The indexes are read side by side, and the bytes they may take
    /// ([`TERMS_BYTES`]) are given out in turn, to the latest file's first.
    /// So it is not told by which was opened first which of them are read,
    /// and what is asked twice is told twice alike.
    async fn listed(&self, state: &dyn Session, units: &[Unit], rest: &[(usize, Vec<usize>)], sieves: Vec<Sieve>, held: &MemoryReservation) -> Result<(ByIndex, Vec<Sieve>)> {
        // No index lists a key with a zero byte: its terms would read as another key's.
        let Some(of) = self.asked.values_of.as_ref().filter(|of| attribute_key(of.key.as_bytes())) else { return Ok((ByIndex::default(), sieves)) };
        // Of each file, by place, the row groups asked of; and where in the
        // file each of its row groups begins, and between which times.
        struct InFile<'a> {
            file: &'a File,
            begins: Vec<u64>,
            times: Vec<Option<(i64, i64)>>,
            asked: BTreeMap<usize, Vec<usize>>,
        }
        let mut wanted: Vec<InFile> = Vec::new();
        let mut files: AHashMap<&Path, usize> = AHashMap::new();
        for (at, places) in rest {
            let unit = &units[*at];
            let n = *files.entry(&unit.file.key).or_insert_with(|| {
                let rows = unit.footer.iter().flat_map(|footer| footer.row_groups()).map(|group| group.num_rows() as u64);
                let begins = std::iter::once(0).chain(rows.scan(0, |rows, more| Some({ *rows += more; *rows }))).collect();
                wanted.push(InFile { file: unit.file.as_ref(), begins, times: unit.footer.iter().flat_map(|footer| times_said(footer)).collect(), asked: BTreeMap::new() });
                wanted.len() - 1
            });
            for &place in places.iter().filter(|&&place| self.places[place].of != Of::Column) {
                wanted[n].asked.entry(place).or_default().push(unit.row_group);
            }
        }
        // Of each row group of those files where it begins and its times, and
        // of each asked of its number and its rows.
        let of_files = wanted.iter().map(|file| file.begins.capacity() * std::mem::size_of::<u64>() + file.times.capacity() * std::mem::size_of::<Option<(i64, i64)>>() + file.asked.values().map(|asked| asked.capacity() * (std::mem::size_of::<usize>() + std::mem::size_of::<Range<u64>>())).sum::<usize>()).sum();
        let _of_files = {
            let of = held.new_empty();
            of.try_grow(of_files).map_err(|refused| crate::held::less_by(refused, LESS_BY_EITHER))?;
            of
        };
        let came_with: usize = sieves.iter().map(Sieve::size).sum();
        let sieves = Arc::new(Mutex::new((sieves, held.new_empty())));
        let store = self.table.asking();
        // What the ones before it leave each index to take.
        let (all, mut left) = oneshot::channel();
        let _ = all.send(TERMS_BYTES);
        let mut asks = Vec::new();
        for (n, InFile { file, begins, asked, .. }) in wanted.iter().enumerate() {
            let Some((index, size)) = &file.index else { continue };
            for (&place, row_groups) in asked {
                let (index, size, kind) = (index.clone(), *size, self.places[place].kind);
                let mut rows: Vec<Range<u64>> = row_groups.iter().filter_map(|&n| Some(*begins.get(n)?..*begins.get(n + 1)?)).collect();
                rows.sort_unstable_by_key(|rows| rows.start);
                let (rest, next) = oneshot::channel();
                let left = std::mem::replace(&mut left, next);
                let (own, indexes, store, sieves, held, asked, base) = (crate::held::own_of(state.config()), self.table.indexes.clone(), store.clone(), sieves.clone(), held.new_empty(), self.asked.clone(), self.places[place].base().to_string());
                let prefix = attribute_term(&self.places[place].column, of.key.as_bytes(), if kind == Kind::String { self.asked.prefix.as_bytes() } else { b"" });
                // What stands before the value in a term.
                let named = attribute_term(&self.places[place].column, of.key.as_bytes(), b"").len();
                let lookup = async move {
                    let asked_of = |group: &Range<u64>| rows[..rows.partition_point(|rows| rows.start < group.end)].last().is_some_and(|rows| group.start < rows.end);
                    let under = indexes.terms_under(store.as_ref(), &index, size, &base, &prefix, asked_of).await;
                    let bytes = under.as_ref().ok().and_then(Option::as_ref).map_or(0, TermsUnder::bytes);
                    // One before it that ended without a word ended the look.
                    let left = left.await.unwrap_or(0);
                    let after = left.checked_sub(bytes);
                    let _ = rest.send(after.unwrap_or(left));
                    let Some(under) = under?.filter(|_| after.is_some()) else { return Ok(None) };
                    // The one after it was woken where this one runs, and
                    // would wait there until this one has read its terms.
                    tokio::task::yield_now().await;
                    // In a sieve of its own, and in the one of all once: an
                    // index may have millions of terms. (None is too long to
                    // be told, of which a sieve keeps the count.)
                    let mut mine = Sieve::of(&asked, kind);
                    let each = |term: &[u8]| {
                        mine.written(&String::from_utf8_lossy(&term[named..]));
                        // Asked for some at a time, and not for each term kept.
                        let bytes = mine.size().next_multiple_of(64 << 10);
                        if bytes > held.size() {
                            held.try_resize(bytes).map_err(|err| Indexes::no_room(&index, bytes, err))?;
                        }
                        Ok(())
                    };
                    indexes.each_term(store.as_ref(), &index, &under, each).await?;
                    let mine = mine.sorted();
                    let (sieves, more) = &mut *sieves.lock().expect("the values found");
                    mine.iter().for_each(|text| sieves[place].written(text));
                    let bytes = sieves.iter().map(Sieve::size).sum::<usize>().saturating_sub(came_with);
                    more.try_resize(bytes).map_err(|err| Indexes::no_room(&index, bytes, err))?;
                    anyhow::Ok(Some(under.rows))
                };
                asks.push(async move {
                    let looked = looked_up(own, lookup).await.map_err(|err| DataFusionError::External(Box::new(err)))?;
                    Ok(looked.map_err(|err| crate::held::less_by(df(err), LESS_FOUND))?.map(|rows| (n, place, rows)))
                });
            }
        }
        let answered: Vec<(usize, usize, Vec<Range<u64>>)> = in_order(futures::stream::iter(asks), self.table.options.lookups.max(1)).await?.into_iter().flatten().collect();
        let mut by_index = ByIndex::default();
        for (n, _, rows) in &answered {
            let InFile { file, begins, times, .. } = &wanted[*n];
            for rows in rows {
                let first = begins[1..].partition_point(|end| *end <= rows.start);
                let of = times[first..].iter().zip(&begins[first..]).take_while(|(_, begins)| **begins < rows.end).map(|(times, _)| self.table.between(file, *times));
                by_index.times = of.chain(by_index.times).reduce(both);
            }
        }
        let answered: AHashSet<(usize, usize)> = answered.into_iter().map(|(n, place, _)| (n, place)).collect();
        by_index.whole = rest.iter().filter(|(at, places)| places.iter().all(|&place| answered.contains(&(files[&units[*at].file.key], place)))).count();
        let sieves = Arc::try_unwrap(sieves).map_err(|_| DataFusionError::Internal("an index is still being read".into()))?;
        Ok((by_index, sieves.into_inner().expect("the values found").0))
    }
}

impl Said {
    /// Note that the row group `at` does not say what `place` holds.
    fn nothing_of(&mut self, at: usize, place: usize) {
        if self.spilled.insert(at) {
            self.noted += NOTED;
        }
        self.holding(at, place);
    }

    /// Note that the rows of the row group `at` may hold the key in `place`.
    fn holding(&mut self, at: usize, place: usize) {
        let places = self.holds.entry(at).or_default();
        self.noted += if places.is_empty() { NOTED_FIRST } else { NOTED_PLACE };
        places.push(place);
    }

    /// Have what it holds counted, as is done once it has noted something.
    fn count(&mut self) -> Result<()> {
        self.held.try_resize(self.sieves.iter().map(Sieve::size).sum::<usize>() + self.noted)
    }

    /// Note what a dictionary of the row group `at` says of `place`: of a
    /// map where `key` is asked of, whether it has the key; and of any
    /// other its entries. One that is not `whole` leaves the rest to the
    /// rows.
    fn of(&mut self, at: usize, place: usize, key: Option<&str>, whole: bool, page: &[u8], entries: u32) -> anyhow::Result<()> {
        let mut has = false;
        match key {
            Some(key) => texts(page, entries, |text| has |= text == key)?,
            None => {
                if self.told_of.insert(at) {
                    self.noted += NOTED;
                }
                self.sieves[place].page(page, entries)?;
            }
        }
        if !whole {
            self.nothing_of(at, place);
        } else if has {
            self.holding(at, place);
        }
        Ok(())
    }
}

#[async_trait]
impl TableProvider for Look {
    fn schema(&self) -> SchemaRef {
        part_schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, _filters: &[Expr], _limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        let found = self.found(state).await?;
        // Counted here and once: a row group is one, in however many places
        // its rows are read, and what makes a question long is held to that.
        // So are the bytes, which are of the copy where that is read.
        let [files, row_groups, rows, bytes] = found.planned;
        self.table.plans([files, row_groups, rows, bytes, bytes]);
        let mut lists = arrow::array::ListBuilder::new(arrow::array::StringBuilder::new());
        for (kept, _) in &found.kept {
            kept.iter().for_each(|text| lists.values().append_value(text));
            lists.append(true);
        }
        lists.append(true);
        // A row for each place, and one for what is said of the whole.
        let names = |name: fn(&Place) -> &str| Arc::new(StringArray::from_iter(self.places.iter().map(|place| Some(name(place))).chain([None]))) as ArrayRef;
        let said = json!({"incomplete": found.why, "since": found.since, "times": found.times}).to_string();
        let columns: Vec<ArrayRef> = vec![
            names(|place| place.of.name()),
            names(|place| place.kind.name()),
            names(|place| &place.column),
            Arc::new(lists.finish()),
            Arc::new(UInt64Array::from_iter(found.kept.iter().map(|(_, long)| Some(*long)).chain([None]))),
            Arc::new(StringArray::from_iter(self.places.iter().map(|_| None).chain([Some(said)]))),
        ];
        let batch = RecordBatch::try_new(part_schema(), columns)?;
        Ok(MemorySourceConfig::try_new_exec(&[vec![batch]], part_schema(), projection.map(<[usize]>::to_vec))?)
    }
}

#[async_trait]
impl TableProvider for RowsUnder {
    fn schema(&self) -> SchemaRef {
        self.look.table.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, _filters: &[Expr], _limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        let table = &self.look.table;
        let units = self.look.found(state).await?.units[self.place].clone();
        if units.is_empty() {
            let schema = projection.map_or_else(|| Ok(table.schema.clone()), |wanted| table.schema.project(wanted).map(Arc::new))?;
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        // What it is to read is said by the look; what it holds to say so is
        // the question's, as of any scan.
        let scan = table.parquet_of(units, projection.map(<[usize]>::to_vec), None, None, None, None, Some(state));
        scan.map_err(|refused| crate::held::less_by(refused, LESS_BY_EITHER))
    }
}

/// A row of what the plan of a question about attributes gives
/// ([`part_schema`]), as an answer holds it: one that has nothing in a column
/// does not name it.
#[derive(serde::Deserialize)]
struct Part {
    of: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    column: Option<String>,
    found: Option<Vec<String>>,
    long: Option<u64>,
    said: Option<String>,
}

/// What is told of a look of which `what`, what it found or its answer, is
/// of more than the `most` bytes the reader holds of one that is sent whole.
/// It is sent so in every form, and has no rows or columns to ask fewer of.
pub(crate) fn too_long(what: &str, most: usize) -> crate::Unanswered {
    crate::Unanswered::Memory(anyhow::anyhow!("{what} is of more than {most} bytes, the most the reader holds of one that it sends whole: ask for fewer with \"limit\", or for those that begin with a \"prefix\""))
}

/// The answer to `asked` as it is sent, from the rows its plan gave: of no
/// more than `most` bytes, where a most is said, or why there is none. What
/// was found is held to as much before it is told, and what is told of it
/// may be the longer: each key stands there with what it is of, its type and
/// its column.
pub(crate) fn told(asked: &Asked, answer: &crate::Answer, most: Option<usize>) -> Result<String, crate::Unanswered> {
    let told = in_words(asked, answer).map_err(crate::Unanswered::Failed)?;
    match most.filter(|most| told.len() > *most) {
        Some(most) => Err(too_long("the answer", most)),
        None => Ok(told),
    }
}

/// [`told`], of whatever length.
fn in_words(asked: &Asked, answer: &crate::Answer) -> anyhow::Result<String> {
    let (mut keys, mut values): (BTreeSet<(String, Of, Kind, String)>, BTreeSet<Item>) = Default::default();
    let (mut incomplete, mut since, mut times) = (Vec::new(), None, Value::Null);
    // How many are too long, by where they stand: a column's dictionaries
    // and its rows say so of the same ones.
    let mut long_in: BTreeMap<String, u64> = BTreeMap::new();
    for Part { of, kind, column, found, long, said } in serde_json::from_slice::<Vec<Part>>(&answer.rows_written()).context("the answer is not of the parts of one")? {
        if let Some(said) = said {
            let said: Value = serde_json::from_str(&said)?;
            incomplete.extend(said["incomplete"].as_array().cloned().unwrap_or_default());
            since = said["since"].as_i64();
            times = said["times"].clone();
        }
        let (Some(of), Some(kind), Some(column), Some(found)) = (of, kind, column, found) else { continue };
        let left_out = long_in.entry(column.clone()).or_default();
        *left_out = (*left_out).max(long.unwrap_or(0));
        let of = Of::ALL.iter().find(|(_, name)| *name == of).context("a place of no known kind")?.0;
        let kind = Kind::named(&kind).context("a type that is not known")?;
        for text in found {
            match asked.values_of {
                None => drop(keys.insert((text, of, kind, column.clone()))),
                Some(_) => values.extend(Item::read(kind, &text)),
            }
        }
        // The table's own columns are keys whatever its rows hold.
        if asked.values_of.is_none() && of == Of::Column && asked.wants(&column) {
            keys.insert((column.clone(), of, kind, column));
        }
    }
    let left_out = long_in.values().sum();
    if left_out > 0 {
        incomplete.push(Why::Long { left_out }.json());
    }
    let truncated = keys.len().max(values.len()) > asked.limit;
    if truncated {
        incomplete.push(Why::Limit { limit: asked.limit }.json());
    }
    let mut told = serde_json::Map::new();
    match asked.values_of {
        None => told.insert("keys".into(), keys.iter().take(asked.limit).map(|(key, of, kind, column)| json!({"key": key, "of": of.name(), "type": kind.name(), "column": column})).collect()),
        Some(_) => told.insert("values".into(), values.iter().take(asked.limit).map(Item::json).collect()),
    };
    told.insert("truncated".into(), json!(truncated));
    told.insert("complete".into(), json!(incomplete.is_empty()));
    told.insert("incomplete".into(), json!(incomplete));
    if let Some(since) = since {
        told.insert("complete_since".into(), json!(written(since)));
    }
    for (name, time) in [("first_time", &times[0]), ("last_time", &times[1])] {
        if let Some(time) = time.as_i64() {
            told.insert(name.into(), json!(written(time)));
        }
    }
    told.insert("stats".into(), answer.stats.clone());
    Ok(Value::Object(told).to_string())
}

/// A time as a row's `timestamp` is written, to the nanosecond.
fn written(ns: i64) -> String {
    let time = arrow::array::TimestampNanosecondArray::from(vec![ns]).with_timezone("UTC");
    arrow::util::display::array_value_to_string(&time, 0).unwrap_or_else(|_| ns.to_string())
}

#[cfg(test)]
pub(crate) mod tests {
    use object_store::ObjectStoreExt;
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
    use siglake::batch::LogBatchBuilder;
    use siglake::iceberg::TableOptions;
    use siglake::parquet_out::ParquetOptions;

    use super::*;
    use crate::short::tests::{made_as, put_file, put_with};
    use crate::{Engine, Options, Within};

    const FIRST: i64 = 1_700_000_000_000_000_000;
    const SECOND: i64 = 1_000_000_000;
    /// What a file's index holds here: the attributes of the records' own
    /// beside those of what sent them, or none.
    const EVERY_MAP: &str = "seg3,positions,fields,attributes";
    const NO_MAP: &str = "seg3,positions";

    /// Log records `rows`, a second apart, each with the attributes `of`
    /// gives its number: its own, its resource's and its scope's, a value
    /// of the type JSON has it in.
    pub(crate) fn records(rows: Range<usize>, of: impl Fn(usize) -> [Value; 3]) -> RecordBatch {
        let mut b = LogBatchBuilder::new();
        for i in rows {
            b.push_timestamp(FIRST + i as i64 * SECOND);
            b.observed_ns.push(0);
            b.trace_id.push(&[1; 16]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(if i % 2 == 0 { b"INFO" } else { b"WARN" });
            b.sev_num.push(9 + 4 * (i % 2) as i32);
            b.body.push(b"done");
            for column in [&mut b.res_schema_url, &mut b.scope_schema_url, &mut b.scope_name, &mut b.scope_version] {
                column.push(b"");
            }
            b.event_name.push(b"");
            let of = of(i);
            b.service.push(of[1]["service.name"].as_str().unwrap_or("svc").as_bytes());
            for (attributes, (texts, typed)) in of.iter().zip([(&mut b.log_attrs, &mut b.log_typed), (&mut b.res_attrs, &mut b.res_typed), (&mut b.scope_attrs, &mut b.scope_typed)]) {
                for (key, value) in attributes.as_object().unwrap() {
                    let key = key.as_bytes();
                    match value {
                        Value::String(text) => {
                            texts.keys().push(key);
                            texts.values().push(text.as_bytes());
                        }
                        Value::Bool(value) => typed.bools.push(key, *value),
                        value => match value.as_i64() {
                            Some(value) => typed.ints.push(key, value),
                            None => typed.doubles.push(key, value.as_f64().unwrap()),
                        },
                    }
                }
                texts.end_row();
                typed.end_row();
            }
        }
        b.finish().0
    }

    /// A reader of the table `logs` of `files`, each of row groups of
    /// `rows` and with an index of `set`, new in `dir`.
    async fn reader_of(dir: &std::path::Path, files: &[RecordBatch], how: &ParquetOptions, set: &str) -> Engine {
        let (location, store, mut table) = made_as(dir, "logs", TableOptions::default()).await;
        for (n, rows) in files.iter().enumerate() {
            put_with(&store, &mut table, &format!("f{n}"), rows, Shape::Otel, false, how, set).await;
        }
        Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap()
    }

    fn groups_of(rows: usize) -> ParquetOptions {
        ParquetOptions { row_group_rows: rows, ..ParquetOptions::default() }
    }

    /// A directory of the test's own.
    fn scratch(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("siglake-attributes-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// The answer to `body` of the table `logs`: of values where it names
    /// a key, and of keys where it does not.
    async fn answer(engine: &Engine, body: Value) -> Value {
        let mut body = body;
        body.as_object_mut().unwrap().entry("table").or_insert(json!("logs"));
        let (asked, _) = Asked::read(body.to_string().as_bytes(), body.get("key").is_some()).unwrap();
        let told = engine.attributes_within(&Arc::new(asked), Within::default()).await.unwrap_or_else(|why| panic!("{body}: {why:?}"));
        serde_json::from_str(&told).unwrap()
    }

    /// The names of the keys of an answer, and the values of one.
    fn keys(answer: &Value) -> Vec<&str> {
        answer["keys"].as_array().unwrap().iter().map(|key| key["key"].as_str().unwrap()).collect()
    }

    fn values(answer: &Value) -> Vec<Value> {
        answer["values"].as_array().unwrap().iter().map(|value| value["value"].clone()).collect()
    }

    /// The rows of the answer to `sql`, each one value.
    async fn by_sql(engine: &Engine, sql: &str) -> BTreeSet<String> {
        let told: Value = serde_json::from_str(&engine.run(sql).await.unwrap_or_else(|why| panic!("{sql}: {why:#}")).to_json().unwrap()).unwrap();
        told["rows"].as_array().unwrap().iter().map(|row| row.as_object().unwrap().values().next().unwrap().to_string()).collect()
    }

    /// Of every type and in every place, a key with values of two types, a
    /// key a part of the rows has and one that one row has.
    fn varied(i: usize) -> [Value; 3] {
        let mut own = json!({"route": format!("/r{}", i % 4), "ratio": 0.5 * (i % 6) as f64 - 1.25, "hit": i % 2 == 0, "seq": i.to_string(), format!("part{}", i / 1000): "x"});
        own["code"] = if i % 3 == 0 { json!(format!("E{}", i % 2)) } else { json!(i % 5) };
        if i == 4_321 {
            own["once"] = json!("only");
        }
        [own, json!({"service.name": format!("svc-{}", i / 2_500), "pod": format!("pod-{}", i / 500), "replicas": 3}), json!({"build": "b1", "route": 7})]
    }

    /// What is told of a table is what SQL finds by reading its rows: each
    /// key with where it stands and its type, a key once for each; and the
    /// values under one, in their order. Of spans and points as of logs.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_keys_and_the_values_told_are_those_the_rows_hold() {
        let dir = scratch("told");
        let files = [0..3000, 3000..6000, 6000..7500].map(|rows| records(rows, varied));
        let engine = reader_of(&dir, &files, &groups_of(1000), EVERY_MAP).await;
        let maps_of = |shape: Shape| places(shape, &read_schema(shape)).into_iter().filter(|place| place.of != Of::Column);
        async fn held(engine: &Engine, table: &str, places: impl Iterator<Item = Place>) -> BTreeSet<(String, String)> {
            let mut held = BTreeSet::new();
            for place in places {
                let of_map = by_sql(engine, &format!("select distinct unnest(map_keys({})) from {table}", place.column)).await;
                held.extend(of_map.into_iter().map(|key| (key, place.column.clone())));
            }
            held
        }
        let told = answer(&engine, json!({})).await;
        assert_eq!((told["complete"].as_bool(), told["truncated"].as_bool(), &told["incomplete"]), (Some(true), Some(false), &json!([])), "{told}");
        let (columns, in_maps): (Vec<&Value>, Vec<&Value>) = told["keys"].as_array().unwrap().iter().partition(|key| key["of"] == "column");
        let in_maps: BTreeSet<(String, String)> = in_maps.iter().map(|key| (key["key"].to_string(), key["column"].as_str().unwrap().to_string())).collect();
        assert_eq!(in_maps, held(&engine, "logs", maps_of(Shape::Otel)).await);
        assert_eq!(columns.iter().map(|key| key["key"].as_str().unwrap()).collect::<Vec<_>>(), ["event_name", "scope_name", "scope_version", "service_name", "severity_number", "severity_text"]);
        // By name, and one name by where it stands and its type.
        assert!(keys(&told).is_sorted());
        let named = |name: &str| -> Vec<Value> { told["keys"].as_array().unwrap().iter().filter(|key| key["key"] == name).cloned().collect() };
        assert_eq!(named("code"), [json!({"key": "code", "of": "record", "type": "string", "column": "log_attributes"}), json!({"key": "code", "of": "record", "type": "int", "column": "log_attributes_int"})]);
        assert_eq!(named("route"), [json!({"key": "route", "of": "record", "type": "string", "column": "log_attributes"}), json!({"key": "route", "of": "scope", "type": "int", "column": "scope_attributes_int"})]);

        // Every key's values, and those of a column.
        for key in told["keys"].as_array().unwrap() {
            let (name, column) = (key["key"].as_str().unwrap(), key["column"].as_str().unwrap());
            let value = if key["of"] == "column" { column.to_string() } else { format!("{column}['{name}']") };
            let told = answer(&engine, json!({"key": name, "of": key["of"], "type": key["type"], "limit": 10_000})).await;
            assert_eq!(told["complete"], true, "{key}: {told}");
            assert!(told["values"].as_array().unwrap().iter().all(|value| value["type"] == key["type"]), "{key}: {told}");
            let told: BTreeSet<String> = values(&told).iter().map(Value::to_string).collect();
            assert_eq!(told, by_sql(&engine, &format!("select distinct {value} from logs where {value} is not null")).await, "{key}");
        }
        // Wherever a key stands and as whatever it was sent: the texts, and
        // then the numbers.
        assert_eq!(values(&answer(&engine, json!({"key": "code"})).await), [json!("E0"), json!("E1"), json!(0), json!(1), json!(2), json!(3), json!(4)]);
        assert_eq!(values(&answer(&engine, json!({"key": "ratio"})).await), [json!(-1.25), json!(-0.75), json!(-0.25), json!(0.25), json!(0.75), json!(1.25)]);
        assert_eq!(values(&answer(&engine, json!({"key": "route", "of": "scope"})).await), [json!(7)]);

        // Of a table of spans and of one of points.
        for (shape, table, batch) in [(Shape::Traces, "spans", siglake::spangen::generated(3_000, 5)), (Shape::Metrics, "points", siglake::pointgen::generated(3_000, 3).0)] {
            let (location, store, mut made) = made_as(&dir, table, TableOptions { shape, ..TableOptions::default() }).await;
            put_with(&store, &mut made, "f0", &batch, shape, false, &groups_of(1000), NO_MAP).await;
            let named = |of: Shape| if shape == of { vec![table.to_string()] } else { Vec::new() };
            let options = Options { traces_tables: named(Shape::Traces), metrics_tables: named(Shape::Metrics), ..Options::default() };
            let engine = Engine::with_catalog(&[(table.to_string(), location)], &options, None).unwrap();
            let told = answer(&engine, json!({"table": table, "limit": 10_000})).await;
            assert_eq!(told["complete"], true, "{told}");
            let in_maps: BTreeSet<(String, String)> = told["keys"].as_array().unwrap().iter().filter(|key| key["of"] != "column").map(|key| (key["key"].to_string(), key["column"].as_str().unwrap().to_string())).collect();
            assert!(!in_maps.is_empty());
            assert_eq!(in_maps, held(&engine, table, maps_of(shape)).await);
            for column in told["keys"].as_array().unwrap().iter().filter(|key| key["of"] == "column") {
                let name = column["key"].as_str().unwrap();
                let told = answer(&engine, json!({"table": table, "key": name, "of": "column"})).await;
                assert_eq!(told["complete"], true, "{name}: {told}");
                let told: BTreeSet<String> = values(&told).iter().map(Value::to_string).collect();
                assert_eq!(told, by_sql(&engine, &format!("select distinct {name} from {table}")).await, "{name}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What is asked for is what comes: a range of time, to the row group;
    /// what begins with a text or contains one; and the first of them in
    /// their order, with a word where there are more.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_is_of_a_range_and_a_text_and_has_a_limit() {
        let dir = scratch("asked");
        let files = [records(0..3000, varied), records(3000..6000, varied)];
        let engine = reader_of(&dir, &files, &groups_of(1000), NO_MAP).await;
        let parts = |from: usize, to: usize| json!({"from": FIRST + from as i64 * SECOND, "to": FIRST + to as i64 * SECOND, "prefix": "part"});
        assert_eq!(keys(&answer(&engine, parts(1000, 2000)).await), ["part1"]);
        assert_eq!(keys(&answer(&engine, parts(1500, 3001)).await), ["part1", "part2", "part3"]);
        // The end is not of the range, nor is a time no row has.
        assert_eq!(keys(&answer(&engine, parts(0, 3000)).await), ["part0", "part1", "part2"]);
        assert_eq!(answer(&engine, json!({"from": FIRST + 6000 * SECOND})).await["incomplete"], json!([]));
        // The same as text, and of the values under a key.
        let told = answer(&engine, json!({"from": "2023-11-14T22:30:00Z", "to": "2023-11-14T22:46:40Z", "key": "seq", "limit": 10_000})).await;
        assert_eq!((told["complete"].as_bool(), values(&told).len()), (Some(true), 1000));

        assert_eq!(keys(&answer(&engine, json!({"prefix": "part", "contains": "4"})).await), ["part4"]);
        assert_eq!(keys(&answer(&engine, json!({"contains": "ver"})).await), ["scope_version", "severity_number", "severity_text"]);
        assert_eq!(values(&answer(&engine, json!({"key": "seq", "contains": "00", "prefix": "1"})).await), ["100", "1000", "1001", "1002", "1003", "1004", "1005", "1006", "1007", "1008", "1009", "1100", "1200", "1300", "1400", "1500", "1600", "1700", "1800", "1900"]);
        // A number begins and contains as it is written.
        assert_eq!(values(&answer(&engine, json!({"key": "ratio", "prefix": "-"})).await), [json!(-1.25), json!(-0.75), json!(-0.25)]);
        assert_eq!(values(&answer(&engine, json!({"key": "severity_number", "contains": "3"})).await), [json!(13)]);
        // And a decimal as the answer writes it, where SQL has another way.
        let decimals = [1e21, -1.5e-7, 0.5, 2.0];
        let of_decimals = reader_of(&dir.join("decimals"), &[records(0..4, |i| [json!({"d": decimals[i]}), json!({}), json!({})])], &groups_of(10), NO_MAP).await;
        for value in values(&answer(&of_decimals, json!({"key": "d"})).await) {
            assert_eq!(values(&answer(&of_decimals, json!({"key": "d", "prefix": value.to_string()})).await), [value]);
        }
        assert_eq!(values(&answer(&of_decimals, json!({"key": "d", "contains": "e+2"})).await), [json!(1e21)]);
        assert_eq!(values(&answer(&of_decimals, json!({"key": "d", "contains": "e2"})).await), Vec::<Value>::new());

        // The first of a list are the first of it whole.
        for body in [json!({}), json!({"key": "seq"}), json!({"key": "code"}), json!({"key": "service_name"})] {
            let list = if body.get("key").is_some() { "values" } else { "keys" };
            let mut whole = body.clone();
            whole["limit"] = json!(10_000);
            let whole = answer(&engine, whole).await;
            let all = whole[list].as_array().unwrap();
            assert_eq!((whole["complete"].as_bool(), whole["truncated"].as_bool()), (Some(true), Some(false)));
            for limit in [1, 2, all.len() - 1, all.len()] {
                let mut first = body.clone();
                first["limit"] = json!(limit);
                let first = answer(&engine, first).await;
                let more = limit < all.len();
                assert_eq!((first[list].as_array().unwrap().as_slice(), first["truncated"].as_bool(), first["complete"].as_bool()), (&all[..limit], Some(more), Some(!more)), "{body}, {limit}");
                assert_eq!(first["incomplete"], if more { json!([{"why": "limit", "limit": limit}]) } else { json!([]) });
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An answer says what bound or gap may have kept something from it,
    /// how much was looked at, and since when nothing is missing; and one
    /// that asks for more has it.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_that_may_lack_something_says_by_what() {
        let dir = scratch("lacks");
        // Twenty row groups of a hundred rows: under `kind`, one value in
        // the latest sixteen, and in the four before two others: one of
        // all but ten rows of them, and one of the ten.
        let kinds = |i: usize| [json!({"kind": if i >= 400 { "new" } else if i < 10 { "few" } else { "many" }}), json!({}), json!({})];
        let since = |row: i64| json!(written(FIRST + row * SECOND + 1_000));
        let indexed = reader_of(&dir.join("indexed"), &[records(0..2000, kinds)], &groups_of(100), EVERY_MAP).await;
        let plain = reader_of(&dir.join("plain"), &[records(0..2000, kinds)], &groups_of(100), NO_MAP).await;

        let told = answer(&indexed, json!({"key": "kind", "row_groups": 16})).await;
        assert_eq!((values(&told), &told["complete"]), (vec![json!("many"), json!("new")], &json!(false)));
        assert_eq!(told["incomplete"], json!([{"why": "rows", "row_groups": 16, "of_row_groups": 20}, {"why": "index", "row_groups": 4}]));
        assert_eq!(told["complete_since"], since(399));
        let told = answer(&plain, json!({"key": "kind", "row_groups": 16})).await;
        assert_eq!((values(&told), &told["incomplete"], &told["complete_since"]), (vec![json!("new")], &json!([{"why": "rows", "row_groups": 16, "of_row_groups": 20}]), &since(399)));
        // From that time on it is whole, and says so.
        let told = answer(&plain, json!({"key": "kind", "from": told["complete_since"]})).await;
        assert_eq!((values(&told), &told["complete"], told.get("complete_since")), (vec![json!("new")], &json!(true), None));
        // Of none of the rows: what the index lists, and nothing without one.
        let told = answer(&indexed, json!({"key": "kind", "row_groups": 0})).await;
        assert_eq!((values(&told), &told["incomplete"]), (vec![json!("many"), json!("new")], &json!([{"why": "rows", "row_groups": 0, "of_row_groups": 20}, {"why": "index", "row_groups": 20}])));
        // No time of the range is one from which that is whole.
        let told = answer(&plain, json!({"key": "kind", "row_groups": 0, "to": FIRST + 250 * SECOND})).await;
        assert_eq!((values(&told), told.get("complete_since"), &told["complete"]), (vec![], None, &json!(false)));
        // And of all of them, which are few rows and are read unasked.
        for body in [json!({"key": "kind", "row_groups": 20}), json!({"key": "kind"})] {
            for engine in [&indexed, &plain] {
                let told = answer(engine, body.clone()).await;
                assert_eq!((values(&told), &told["complete"]), (vec![json!("few"), json!("many"), json!("new")], &json!(true)));
            }
        }
        // An index is asked of the row groups of the range: what it holds of others alone is not told.
        for (from, to, row_groups, value) in [(450, 2000, 16, "new"), (150, 250, 2, "many")] {
            let told = answer(&indexed, json!({"key": "kind", "row_groups": 0, "from": FIRST + from * SECOND, "to": FIRST + to * SECOND})).await;
            assert_eq!((values(&told), &told["incomplete"][1]), (vec![json!(value)], &json!({"why": "index", "row_groups": row_groups})));
        }
        // No index lists a key with a zero byte, and what it lists of another is not taken for it.
        let zero = reader_of(&dir.join("zero"), &[records(0..100, |_| [json!({"a": "b\0c", "a\0b": "d"}), json!({}), json!({})])], &groups_of(100), EVERY_MAP).await;
        let told = answer(&zero, json!({"key": "a\0b", "row_groups": 0})).await;
        assert_eq!((values(&told), &told["incomplete"]), (vec![], &json!([{"why": "rows", "row_groups": 0, "of_row_groups": 1}])));
        // An index of the resources' alone does not answer for the row groups whose records have the key too.
        let resources = reader_of(&dir.join("resources"), &[records(0..200, |i| [if i < 100 { json!({"k": "own"}) } else { json!({}) }, json!({"k": "sent"}), json!({})])], &groups_of(100), "seg3,positions,fields,resource-attributes").await;
        let told = answer(&resources, json!({"key": "k", "row_groups": 0})).await;
        assert_eq!((values(&told), &told["incomplete"]), (vec![json!("sent")], &json!([{"why": "rows", "row_groups": 0, "of_row_groups": 2}, {"why": "index", "row_groups": 1}])));
        // Of the keys of some row groups.
        let told = answer(&plain, json!({"row_groups": 5})).await;
        assert_eq!((&told["incomplete"], &told["complete_since"]), (&json!([{"why": "range", "row_groups": 5, "files": 1, "of_files": 1}]), &since(1499)));
        // Of the table's own columns alone, without a look at a file.
        let told = answer(&plain, json!({"row_groups": 0, "contains": "se"})).await;
        assert_eq!((keys(&told), &told["incomplete"], told.get("first_time")), (vec!["service_name", "severity_number", "severity_text"], &json!([{"why": "range", "row_groups": 0, "files": 0, "of_files": 1}]), None));
        // Of three files the latest is looked at first, and as many as it
        // takes, however many footers are read at once.
        let engine = reader_of(&dir.join("three"), &[0, 1, 2].map(|n| records(n * 200..(n + 1) * 200, kinds)), &groups_of(100), NO_MAP).await;
        let location = format!("file://{}", dir.join("three/logs").display());
        let one_by_one = Engine::with_catalog(&[("logs".to_string(), location)], &Options { lookups: 1, ..Options::default() }, None).unwrap();
        for (row_groups, files, before) in [(1, 1, 499), (2, 1, 399), (3, 2, 299), (5, 3, 99)] {
            let told = answer(&engine, json!({"row_groups": row_groups})).await;
            assert_eq!((&told["incomplete"], &told["complete_since"]), (&json!([{"why": "range", "row_groups": row_groups, "files": files, "of_files": 3}]), &since(before)));
            let one_by_one = answer(&one_by_one, json!({"row_groups": row_groups})).await;
            assert_eq!((&one_by_one["incomplete"], &one_by_one["last_time"]), (&told["incomplete"], &json!(written(FIRST + 599 * SECOND))));
        }
        // A file outside of the range is not of its files.
        for (from, of_files) in [(200, 2), (400, 1)] {
            let told = answer(&engine, json!({"row_groups": 1, "from": FIRST + from * SECOND})).await;
            assert_eq!(told["incomplete"], json!([{"why": "range", "row_groups": 1, "files": 1, "of_files": of_files}]));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Of large row groups a few are read, and of small ones as many as have
    /// [`VALUES_ROWS`] rows; no more than were asked for, nor of the store
    /// than the first row group takes and [`VALUES_BYTES`]; and of small
    /// ones only while all that is read is [`VALUES_OPENED`] opened.
    #[test]
    fn how_many_row_groups_are_read_for_values() {
        let read = |asked: Option<usize>, rows: u64, bytes: u64, opened: u64| (0..KEYS_IN as u64).take_while(|&n| goes_on(asked, n as usize, n * rows, (n + 1) * bytes, (n + 1) * opened)).count();
        assert_eq!([VALUES_ROWS * 4, VALUES_ROWS, VALUES_ROWS / 16, VALUES_ROWS / 32, 1].map(|rows| read(None, rows, 1, 1)), [16, 16, 16, 32, KEYS_IN]);
        assert_eq!([VALUES_BYTES / 4, VALUES_BYTES / 400, VALUES_BYTES * 2].map(|bytes| read(None, 1, bytes, 1)), [4, 400, 1]);
        assert_eq!([VALUES_OPENED * 2, VALUES_OPENED / 16, VALUES_OPENED / 40].map(|opened| read(None, 1, 1, opened)), [16, 16, 40]);
        assert_eq!([read(Some(0), 1, 1, 1), read(Some(3), VALUES_ROWS, VALUES_BYTES * 2, VALUES_OPENED * 2), read(Some(40), 1, 1, VALUES_OPENED)], [0, 3, 40]);
    }

    /// What is counted to those bytes is what the rows are read from: the
    /// columns the key may stand in and no other, and of a map the copy its
    /// file has of the short values, where the key has no other.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_bytes_counted_are_those_the_rows_are_read_from() {
        let dir = scratch("counted-bytes");
        let read = |told: &Value| told["stats"]["planned"]["row_groups"].as_u64().unwrap();
        // Eight row groups, each with 300 KB and more in the map of the resource.
        let of = |i: usize| [json!({"k": "v"}), json!({"large": noise(i, 12_000)}), json!({})];
        let engine = reader_of(&dir.join("beside"), &[records(0..400, of)], &groups_of(50), NO_MAP).await;
        let told = answer(&engine, json!({"key": "k"})).await;
        assert_eq!((read(&told), &told["complete"]), (8, &json!(true)));
        let told = answer(&engine, json!({"key": "large"})).await;
        assert!((1..8).contains(&read(&told)), "{}", told["stats"]);
        assert_eq!(told["incomplete"][0], json!({"why": "rows", "row_groups": read(&told), "of_row_groups": 8}));

        // Forty row groups of a row whose text takes little stored and much opened.
        let of = |i: usize| [json!({"k": format!("v{i}"), "text": "x".repeat(100_000)}), json!({}), json!({})];
        for (copies, by_default) in [(false, VALUES_IN), (true, 40)] {
            let (location, store, mut table) = made_as(&dir.join(format!("within-{copies}")), "logs", TableOptions::default()).await;
            put_with(&store, &mut table, "f0", &records(0..40, of), Shape::Otel, copies, &groups_of(1), NO_MAP).await;
            let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap();
            let told = answer(&engine, json!({"key": "k"})).await;
            assert_eq!((read(&told), values(&told).len(), &told["complete"]), (by_default as u64, by_default, &json!(copies)));
            let told = answer(&engine, json!({"key": "text"})).await;
            assert_eq!((read(&told), &told["incomplete"][1]["why"]), (VALUES_IN as u64, &json!("long")));
            // As many as were asked for are read, whatever they take.
            assert_eq!(read(&answer(&engine, json!({"key": "text", "row_groups": 40})).await), 40);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A text longer than is given is left out, and counted: a key, a value
    /// of a row, and a value of a column, which its dictionary has.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_long_text_is_left_out_and_counted() {
        let dir = scratch("long");
        let (fits, long) = (|c: &str| c.repeat(LONGEST), |c: &str| c.repeat(LONGEST + 1));
        let rows = |i: usize| match i % 4 {
            0 => [json!({"k": fits("v"), fits("a"): "x"}), json!({"service.name": fits("s")}), json!({})],
            1 => [json!({"k": long("v"), long("a"): "x"}), json!({"service.name": long("s")}), json!({})],
            2 => [json!({"k": long("w"), long("b"): 1}), json!({"service.name": "short"}), json!({})],
            _ => [json!({"k": long("x")}), json!({}), json!({})],
        };
        let engine = reader_of(&dir, &[records(0..2000, rows)], &groups_of(1000), EVERY_MAP).await;
        let left_out = |told: &Value, many: u64| assert_eq!((&told["incomplete"], &told["complete"]), (&json!([{"why": "long", "bytes": 256, "left_out": many}]), &json!(false)));
        let told = answer(&engine, json!({})).await;
        left_out(&told, 2);
        assert!(keys(&told).contains(&fits("a").as_str()) && !keys(&told).iter().any(|key| key.len() > LONGEST));
        let told = answer(&engine, json!({"key": "k"})).await;
        left_out(&told, 3);
        assert_eq!(values(&told), [json!(fits("v"))]);
        // One that is not asked for is not missing, by its beginning or by what it contains.
        for (body, many) in [(json!({"prefix": "sev"}), 0), (json!({"contains": "a"}), 1), (json!({"prefix": "aa"}), 1), (json!({"key": "k", "prefix": "vv"}), 1), (json!({"key": "k", "contains": "y"}), 0), (json!({"key": "service_name", "contains": "rt"}), 0), (json!({"key": "service_name", "prefix": "s"}), 1)] {
            let told = answer(&engine, body.clone()).await;
            match many {
                0 => assert_eq!((&told["incomplete"], &told["complete"]), (&json!([]), &json!(true)), "{body}"),
                many => left_out(&told, many),
            }
        }
        // Of a column whose dictionary was given up its rows are read too,
        // which say so again of the one it has, the first row's.
        let given_up = reader_of(&dir.join("given-up"), &[records(0..2000, |i| rows(i + 1))], &ParquetOptions { dictionary_page_bytes: 1, ..groups_of(2000) }, NO_MAP).await;
        for engine in [&engine, &given_up] {
            let told = answer(engine, json!({"key": "service_name"})).await;
            left_out(&told, 1);
            assert_eq!(values(&told), [json!("short"), json!(fits("s")), json!("svc")]);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The values under a key no value is long under are read from the copy
    /// a file has of its short attributes, as a question in SQL reads them.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_values_under_a_short_key_are_read_from_the_copy() {
        let dir = scratch("copied");
        let rows = crate::short::tests::records(0, 3000, "prompt");
        let mut read = Vec::new();
        for copies in [true, false] {
            let (location, store, mut table) = made_as(&dir.join(copies.to_string()), "logs", TableOptions::default()).await;
            put_with(&store, &mut table, "f0", &rows, Shape::Otel, copies, &groups_of(1000), NO_MAP).await;
            let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap();
            let told = answer(&engine, json!({"key": "model", "row_groups": 3})).await;
            assert_eq!((values(&told), &told["complete"]), (vec![json!("m0"), json!("m1"), json!("m2")], &json!(true)));
            read.push(told["stats"]["bytes"].as_u64().unwrap());
        }
        assert!(read[0] * 10 < read[1], "{read:?} bytes with a copy and without");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A dictionary its writer gave up holds a part of what the column
    /// does, and is not taken for all of it: the keys are said to lack
    /// some, and for the values the rows are read. So it is of a file whose
    /// footer says which dictionaries those are, of a footer held packed,
    /// and of a file that a merge copied the row groups into, whose footer
    /// does not say.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dictionary_that_was_given_up_is_not_taken_for_all_there_is() {
        let dir = scratch("given-up");
        // Row groups a merge copies as they are, the last rows of the
        // second with a key, a service and a severity the rest have not.
        let rows = 66_000;
        let of = |i: usize| match i >= 2 * rows - 100 {
            true => [json!({"k": "v", "late": "x"}), json!({"service.name": "late"}), json!({})],
            false => [json!({"k": "v"}), json!({"service.name": "early"}), json!({})],
        };
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        let given_up = ParquetOptions { dictionary_page_bytes: 1, ..ParquetOptions::default() };
        for (n, how) in [ParquetOptions::default(), given_up].iter().enumerate() {
            let of_file = n * rows..(n + 1) * rows;
            let batch = records(of_file.clone(), of);
            let severities = of_file.map(|i| if i >= 2 * rows - 100 { 21 } else { 9 });
            let mut columns = batch.columns().to_vec();
            columns[batch.schema().index_of("severity_number").unwrap()] = Arc::new(arrow::array::Int32Array::from_iter_values(severities));
            let batch = RecordBatch::try_new(batch.schema(), columns).unwrap();
            put_with(&store, &mut table, &format!("f{n}"), &batch, Shape::Otel, false, how, NO_MAP).await;
        }
        let reader = || Engine::with_catalog(&[("logs".to_string(), location.clone())], &Options::default(), None).unwrap();
        async fn is_told(engine: &Engine) {
            let told = answer(engine, json!({"prefix": "la"})).await;
            assert_eq!((keys(&told), &told["incomplete"]), (vec![], &json!([{"why": "dictionary", "row_groups": 1}])));
            for (key, wanted) in [("late", vec![json!("x")]), ("k", vec![json!("v")]), ("service_name", vec![json!("early"), json!("late")]), ("severity_number", vec![json!(9), json!(21)])] {
                let told = answer(engine, json!({"key": key})).await;
                assert_eq!((values(&told), &told["complete"]), (wanted, &json!(true)), "{key}: {told}");
            }
        }
        let engine = reader();
        is_told(&engine).await;
        let table = &engine.tables()[0].1;
        for file in &table.loaded().await.unwrap().files {
            table.footers.pack_lands(&file.key);
        }
        drop(table.footers.hold_packed(|_| true));
        is_told(&engine).await;
        assert_eq!(table.footers.unpacked.load(std::sync::atomic::Ordering::Relaxed), 2);

        #[derive(clap::Parser)]
        struct Merge {
            #[command(flatten)]
            args: siglake::merge::MergeArgs,
        }
        let args = <Merge as clap::Parser>::parse_from(["merge", "--table", &location, "--target-rows", "1000000"]).args;
        let report = siglake::merge::merge_table(store.clone(), &args).await.unwrap();
        assert_eq!((report["files_before"].as_u64(), report["files"].as_u64()), (Some(2), Some(1)), "{report}");
        let engine = reader();
        is_told(&engine).await;
        // It was asked of a file that says nothing: else this asks no more
        // than was asked above.
        let files = &engine.tables()[0].1.loaded().await.unwrap().files;
        let merged = store.store.get(&files[0].key).await.unwrap().bytes().await.unwrap();
        let footer = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional).parse_and_finish(&merged).unwrap();
        assert_eq!(footer.num_row_groups(), 2);
        let keys = footer.file_metadata().schema_descr().columns().iter().position(|leaf| leaf.path().string() == "log_attributes.key_value.key").expect("the keys' leaf");
        assert!(footer.row_groups().iter().all(|group| group.column(keys).dictionary_page_offset().is_some() && group.column(keys).page_encoding_stats_mask().is_none()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Of keys, a dictionary given up is all that is said to be missing,
    /// however many are: no rows are read for them, nor said to be.
    #[tokio::test(flavor = "multi_thread")]
    async fn keys_are_told_from_dictionaries_alone() {
        let dir = scratch("dictionaries");
        let of = |_| [json!({"k": "v"}), json!({}), json!({})];
        let (location, store, mut table) = made_as(&dir.join("given-up"), "logs", TableOptions::default()).await;
        let given_up = ParquetOptions { dictionary_page_bytes: 1, ..groups_of(1_200) };
        for (name, rows, how) in [("f0", 0..24_000, &given_up), ("f1", 24_000..24_100, &groups_of(1_200))] {
            put_with(&store, &mut table, name, &records(rows, of), Shape::Otel, false, how, NO_MAP).await;
        }
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap();
        let told = answer(&engine, json!({"contains": "k"})).await;
        assert_eq!((keys(&told)[0], &told["incomplete"]), ("k", &json!([{"why": "dictionary", "row_groups": 20}])));
        // No row says more of the keys, and none is read.
        assert_eq!(told["stats"]["planned"]["rows"], 0);
        assert_eq!(told["complete_since"], json!(written(FIRST + 23_999 * SECOND + 1_000)));

        // A file with no dictionary at all, which this release writes none of, says nothing: its rows do.
        let rows = records(0..100, of);
        let index = siglake::index::build(&rows, Shape::Otel, &NO_MAP.parse().unwrap(), 100, &mut Default::default()).unwrap().sidecar.unwrap();
        let how = siglake::parquet_out::writer_properties_builder(&groups_of(100), Shape::Otel).unwrap().set_dictionary_enabled(false).build();
        let mut file = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut file, rows.schema(), Some(how)).unwrap();
        writer.write(&rows).unwrap();
        let footer = writer.close().unwrap();
        let (location, store, mut table) = made_as(&dir.join("plain"), "logs", TableOptions::default()).await;
        put_file(&store, &mut table, "f", file.into(), &footer, index, Shape::Otel, vec![FIRST, FIRST + 99 * SECOND]).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap();
        let told = answer(&engine, json!({"contains": "k"})).await;
        assert_eq!((keys(&told).contains(&"k"), &told["incomplete"]), (false, &json!([{"why": "dictionary", "row_groups": 1}])));
        let told = answer(&engine, json!({"key": "k"})).await;
        assert_eq!((values(&told), &told["complete"]), (vec![json!("v")], &json!(true)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A dictionary opened and the keys kept of many are the question's
    /// memory: one that takes more of either than there is is refused, and
    /// one that takes less is answered of the same rows.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_look_holds_is_its_questions_memory() {
        let dir = scratch("held");
        // Six megabytes of keys, none twice.
        let rows = records(0..30_000, |i| [json!({format!("{i:05}{}", "k".repeat(195)): "v"}), json!({}), json!({})]);
        for (each, limit, answered) in [(30_000, 1, false), (300, 1, true), (300, LIMIT_MOST, false)] {
            let (location, store, mut table) = made_as(&dir.join(format!("{each}-{limit}")), "logs", TableOptions::default()).await;
            put_with(&store, &mut table, "f0", &rows, Shape::Otel, false, &groups_of(each), NO_MAP).await;
            let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options { questions_memory_bytes: 4 << 20, ..Options::default() }, None).unwrap();
            let asked = Asked::read(json!({"table": "logs", "limit": limit}).to_string().as_bytes(), false).unwrap().0;
            let told = engine.attributes_within(&Arc::new(asked), Within::default()).await;
            assert!(matches!((&told, answered), (Ok(_), true) | (Err(crate::Unanswered::Memory(_)), false)), "{limit} of row groups of {each}: {:?}", told.map(|told| told.len()));
            if let Err(why) = &told {
                assert!(format!("{why:?}").contains("more bytes of memory were asked for the dictionaries of a look at attributes") && why.to_string().contains(LESS_FOUND), "{why:?}");
            }
        }
        // And so are the values kept of the rows.
        let rows = records(0..30_000, |i| [json!({"k": format!("{i:05}{}", "v".repeat(195))}), json!({}), json!({})]);
        let (location, store, mut table) = made_as(&dir.join("values"), "logs", TableOptions::default()).await;
        put_with(&store, &mut table, "f0", &rows, Shape::Otel, false, &groups_of(3_000), NO_MAP).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options { questions_memory_bytes: 4 << 20, target_partitions: 1, ..Options::default() }, None).unwrap();
        for (limit, answered) in [(1, true), (LIMIT_MOST, false)] {
            let asked = Asked::read(json!({"table": "logs", "key": "k", "limit": limit}).to_string().as_bytes(), true).unwrap().0;
            let told = engine.attributes_within(&Arc::new(asked), Within::default()).await;
            assert!(matches!((&told, answered), (Ok(_), true) | (Err(crate::Unanswered::Memory(_)), false)), "{limit} values: {:?}", told.map(|told| told.len()));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A look is held to every bound a question in SQL is held to: what
    /// planning it takes, the bytes of an answer sent whole, what is held to
    /// say what is to be read, and what the reader's process holds. Each is
    /// tried of keys and of values, which find what they tell by two roads.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_look_is_bound_as_any_question_is() {
        let dir = scratch("bound");
        // A row group a row, so that what is to be read is long to say and little to read.
        let rows = records(0..3_000, |i| [json!({"k": format!("v{}", i % 100)}), json!({}), json!({})]);
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        put_with(&store, &mut table, "f0", &rows, Shape::Otel, false, &groups_of(1), NO_MAP).await;
        let engine_of = |options: Options| Engine::with_catalog(&[("logs".to_string(), location.clone())], &options, None).unwrap();
        let look = |of: Value| Arc::new(Asked::read(of.to_string().as_bytes(), of.get("key").is_some()).unwrap().0);
        let looks = [look(json!({"table": "logs"})), look(json!({"table": "logs", "key": "k"}))];

        let engine = engine_of(Options { max_planning_seconds: 1e-7, ..Options::default() });
        let mut told = vec![engine.run_within("select body from logs where body = 'a'", Within::default()).await.map(|_| ())];
        for look in &looks {
            told.push(engine.attributes_within(look, Within::default()).await.map(|_| ()));
        }
        assert!(told.iter().all(|told| matches!(told, Err(crate::Unanswered::Question(why)) if format!("{why:#}").contains("--max-planning-seconds"))), "{told:?}");

        let engine = engine_of(Options::default());
        for (look, bytes, answered) in looks.iter().flat_map(|look| [(look, 100, false), (look, 100_000, true)]) {
            let told = engine.attributes_within(look, Within { bytes: Some(bytes), ..Within::default() }).await;
            match &told {
                Err(crate::Unanswered::Memory(why)) => assert!(!answered && why.to_string().starts_with(&format!("what was found is of more than {bytes} bytes")), "{why}"),
                told => assert!(answered && told.is_ok(), "{told:?}"),
            }
        }
        assert_eq!(engine.questions_memory(), 0);

        // What is found is a few hundred bytes; what says which of 3,000 row groups to read is not,
        // of keys, of values, and of the values under a key that none of them holds: nor is it where
        // ten of the file's row groups are looked at, which are told among all of them. In a range
        // of ten the same are answered. To say 3,000 takes 576,000 bytes at one time. The ten of the range
        // are read in a stream each, which hands on a sketch of 16 KiB for whose copy there is to be room as
        // well: with what else the look holds that is under 400 KB, however the streams take turns.
        let engine = engine_of(Options { questions_memory_bytes: 512 << 10, target_partitions: 1, ..Options::default() });
        for of in [json!({"table": "logs"}), json!({"table": "logs", "key": "k"}), json!({"table": "logs", "key": "of no row"})] {
            let told = engine.attributes_within(&look(of.clone()), Within::default()).await;
            let refused = |told: &Result<String, crate::Unanswered>| matches!(told, Err(crate::Unanswered::Memory(why)) if format!("{why:#}").contains("what a look at attributes is to read") && format!("{why:#}").contains(LESS_BY_TIME));
            assert!(refused(&told), "{of}: {told:?}");
            // As it says, fewer row groups take as much.
            if of.get("key").is_none() {
                let ten = engine.attributes_within(&look(json!({"table": "logs", "row_groups": 10})), Within::default()).await;
                assert!(refused(&ten), "{ten:?}");
            }
            let mut few = of;
            few["from"] = json!(FIRST + 2_990 * SECOND);
            let told = engine.attributes_within(&look(few.clone()), Within::default()).await;
            assert!(told.is_ok(), "{few}: {told:?}");
            assert_eq!(engine.questions_memory(), 0);
        }
        // One that may say which row groups to read, and not what its scan of them holds beside.
        let engine = engine_of(Options { questions_memory_bytes: 2 << 20, target_partitions: 1, ..Options::default() });
        let mut told = Vec::new();
        for look in &looks {
            told.push(engine.attributes_within(look, Within::default()).await.map(|_| ()));
        }
        assert!(matches!(&told[..], [Ok(()), Err(crate::Unanswered::Memory(why))] if format!("{why:#}").contains("what a scan is to read") && format!("{why:#}").contains(LESS_BY_EITHER)), "{told:?}");
        assert_eq!(engine.questions_memory(), 0);

        // Past its mark from the first look the reader takes at what it holds. A look at the
        // table may be over before that, and is asked again.
        let engine = engine_of(Options { memory_full_bytes: 1, ..Options::default() });
        for look in &looks {
            let mut told = Ok(String::new());
            for _ in 0..200 {
                told = engine.attributes_within(look, Within::default()).await;
                if told.is_err() {
                    break;
                }
            }
            assert!(matches!(&told, Err(crate::Unanswered::Memory(_))), "{told:?}");
        }
        // Where nothing gives it up before it asks for more, it is refused the first it asks
        // for, and told that the reader is full and not what makes a look less.
        let engine = engine_of(Options { memory_full_bytes: 1, memory_watch: false, ..Options::default() });
        for look in &looks {
            let told = engine.attributes_within(look, Within::default()).await;
            let Err(crate::Unanswered::Memory(why)) = &told else { panic!("{told:?}") };
            let said = why.to_string();
            assert!(crate::held::of_its_own(&said).ends_with(&format!(" ({})", crate::held::ASK_LATER)), "{said}");
            assert!([LESS_BY_TIME, LESS_BY_EITHER, LESS_FOUND].iter().all(|less| !said.contains(less)), "{said}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A look that is refused past the files it opened first says that fewer
    /// row groups may be enough, and is answered of fewer where they are. One
    /// refused at those files is told that fewer take as much: the values
    /// under a key are looked for in as many row groups however few are to be
    /// read. A shorter range is enough for each.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_look_refused_for_what_it_is_to_read_says_what_makes_it_less() {
        let dir = scratch("less");
        let one = |i: usize| [json!({"k": format!("v{}", i % 100)}), json!({}), json!({})];
        let three = |i: usize| [json!({"k": format!("v{}", i % 100)}), json!({"k": "r"}), json!({"k": "s"})];
        let to_read = "what a look at attributes is to read";
        // 3,000 row groups in all. Of two files one is opened at a time, and there is room for the
        // row groups of one. Of one file there is room to look at all of them, and not to say of as
        // many which rows are read: the others are asked of the indexes, for which there may be none
        // however few are read; and where the key is in three maps there is, of few enough.
        let keys = |row_groups: usize| json!({"table": "logs", "row_groups": row_groups});
        let values = |row_groups: usize| json!({"table": "logs", "key": "k", "row_groups": row_groups});
        let indexes = "the dictionaries of a look at attributes";
        for (files, maps, kib, looks) in [
            (2, 1, 448, vec![(keys(3_000), Some((to_read, LESS_BY_EITHER))), (keys(1_500), None), (values(3_000), Some((to_read, LESS_BY_TIME))), (values(1), Some((to_read, LESS_BY_TIME)))]),
            (1, 1, 640, vec![(values(3_000), Some((to_read, LESS_BY_EITHER))), (values(1_500), Some((to_read, LESS_BY_EITHER))), (values(10), Some((indexes, LESS_BY_EITHER))), (values(0), Some((indexes, LESS_BY_EITHER)))]),
            (1, 1, 900, vec![(values(3_000), Some((to_read, LESS_BY_EITHER))), (values(10), None)]),
            // The units of the 3,000 row groups the look is at, and two for each of the three maps of each
            // of the 2,500 whose rows are to be read; and 448 KiB more: what is noted of the 3,000 row
            // groups (375 KiB), and half of the 138 KiB asked for the 500 left to the indexes.
            (1, 3, listing(3_000 + 6 * 2_500) / 1024 + 448, vec![(values(3_000), Some((to_read, LESS_BY_EITHER))), (values(2_500), Some((indexes, LESS_BY_EITHER))), (values(10), None)]),
        ] {
            let (location, store, mut table) = made_as(&dir.join(format!("{files}-{kib}")), "logs", TableOptions::default()).await;
            let each = 3_000 / files;
            for n in 0..files {
                put_with(&store, &mut table, &format!("f{n}"), &records(each * n..each * (n + 1), |i| if maps == 1 { one(i) } else { three(i) }), Shape::Otel, false, &groups_of(1), NO_MAP).await;
            }
            let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options { questions_memory_bytes: kib << 10, lookups: 1, target_partitions: 1, ..Options::default() }, None).unwrap();
            let look = |of: &Value| {
                let (asked, engine) = (Arc::new(Asked::read(of.to_string().as_bytes(), of.get("key").is_some()).unwrap().0), &engine);
                async move { engine.attributes_within(&asked, Within::default()).await }
            };
            for (mut of, refused) in looks {
                match (look(&of).await, refused) {
                    (Err(crate::Unanswered::Memory(why)), Some((what, how))) => assert!(format!("{why:#}").contains(what) && format!("{why:#}").contains(how), "{kib} KiB, {of}: {why:#}"),
                    (told, refused) => assert!(told.is_ok() && refused.is_none(), "{kib} KiB, {of}: {told:?}"),
                }
                of["from"] = json!(FIRST + 2_990 * SECOND);
                let told = look(&of).await;
                assert!(told.is_ok(), "{kib} KiB, {of}: {told:?}");
                assert_eq!(engine.questions_memory(), 0);
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The row groups a look is at are counted for as long as it holds them,
    /// and not only while they are gathered.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_row_groups_a_look_is_at_are_counted_until_it_lets_go_of_them() {
        let dir = scratch("reached");
        let of = |i: usize| [json!({"k": format!("v{i}")}), json!({}), json!({})];
        let engine = reader_of(&dir, &[records(0..300, of), records(300..600, of)], &groups_of(1), NO_MAP).await;
        let (table, time) = (&engine.tables()[0].1, Asked::read(br#"{"table": "logs"}"#, false).unwrap().0.time());
        let pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool> = Arc::new(datafusion::execution::memory_pool::GreedyMemoryPool::new(1 << 20));
        for most in [600, 10] {
            let reached = table.latest(time, most, 1, MemoryConsumer::new("a look").register(&pool)).await.unwrap();
            assert_eq!(reached.units.len(), most);
            assert!(pool.reserved() >= listing(most), "{} bytes are counted of {most} row groups", pool.reserved());
            drop(reached);
            assert_eq!(pool.reserved(), 0);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The row groups whose rows are to be read are the question's memory
    /// from when they are chosen: a list of them for each place the key
    /// stands in, beside the row groups the look is at, before the scan of
    /// them counts its own.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_row_groups_to_be_read_are_their_questions_memory() {
        let dir = scratch("to-read");
        let rows = records(0..3_000, |i| [json!({"k": format!("v{}", i % 100)}), json!({"k": "r"}), json!({"k": "s"})]);
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        put_with(&store, &mut table, "f0", &rows, Shape::Otel, false, &groups_of(1), NO_MAP).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options { questions_memory_bytes: 1_536 << 10, target_partitions: 1, ..Options::default() }, None).unwrap();
        for (row_groups, answered) in [(3_000, false), (10, true)] {
            let asked = Asked::read(json!({"table": "logs", "key": "k", "row_groups": row_groups}).to_string().as_bytes(), true).unwrap().0;
            match engine.attributes_within(&Arc::new(asked), Within::default()).await {
                Err(crate::Unanswered::Memory(why)) => assert!(!answered && format!("{why:#}").contains("what a look at attributes is to read") && format!("{why:#}").contains(LESS_BY_EITHER), "{row_groups}: {why:#}"),
                told => assert!(answered && told.is_ok(), "{row_groups}: {told:?}"),
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What a look notes of each row group is its question's memory: more
    /// for one it had noted nothing of than for one more place in it, and
    /// none that there is no room for.
    #[test]
    fn what_a_look_notes_of_a_row_group_is_its_questions_memory() {
        let said = |room: usize| {
            let pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool> = Arc::new(datafusion::execution::memory_pool::GreedyMemoryPool::new(room));
            Said { sieves: Vec::new(), holds: BTreeMap::new(), spilled: AHashSet::new(), told_of: BTreeSet::new(), noted: 0, held: MemoryConsumer::new("a look").register(&pool) }
        };
        let mut much = said(16 << 20);
        for at in 0..10_000 {
            much.nothing_of(at, 0);
            much.count().unwrap();
        }
        let first = much.held.size();
        let holds = 10_000 * (std::mem::size_of::<(usize, Vec<usize>)>() + 2 * std::mem::size_of::<usize>());
        assert!((holds..4 * holds).contains(&first), "{first} bytes of {holds}");
        for at in 0..10_000 {
            much.nothing_of(at, 1);
            much.count().unwrap();
        }
        assert_eq!(much.held.size(), first + 10_000 * NOTED_PLACE);
        let mut little = said(first / 2);
        let mut noted = |at| {
            little.nothing_of(at, 0);
            little.count().is_ok()
        };
        let noted = (0..10_000).take_while(|&at| noted(at)).count();
        assert_eq!(noted, 5_000);
    }

    /// What is kept of an index's terms is the question's memory while they
    /// are read, before it is put to what the others found, and there.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_is_kept_of_an_index_is_its_questions_memory() {
        let dir = scratch("held-of-an-index");
        // A few KB as they are stored: values that differ by their number.
        let rows = records(0..32_000, |i| [json!({"k": format!("{}{:05}", "v".repeat(195), i / 16)}), json!({}), json!({})]);
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        put_with(&store, &mut table, "f0", &rows, Shape::Otel, false, &groups_of(32_000), EVERY_MAP).await;
        // Of 800 KiB what is kept of the index takes less, and not twice over.
        for (kib, limit, answered) in [(256, 1, true), (256, LIMIT_MOST, false), (800, LIMIT_MOST, false), (4_096, LIMIT_MOST, true)] {
            let engine = Engine::with_catalog(&[("logs".to_string(), location.clone())], &Options { questions_memory_bytes: kib << 10, ..Options::default() }, None).unwrap();
            let asked = Asked::read(json!({"table": "logs", "key": "k", "row_groups": 0, "limit": limit}).to_string().as_bytes(), true).unwrap().0;
            match engine.attributes_within(&Arc::new(asked), Within::default()).await {
                Ok(told) => assert!(answered, "{told}"),
                Err(why) => assert!(!answered && matches!(&why, crate::Unanswered::Memory(_)) && why.to_string().contains("index/f0.puffin has no room") && why.to_string().contains(LESS_FOUND), "{kib} KiB, {limit}: {why:?}"),
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A look at a short key reads little of rows whose other values are
    /// long, says so, and is no long question by the bytes it leaves.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_look_is_long_by_what_it_reads() {
        let dir = scratch("long-by");
        // Forty row groups of a row, of 50 KB and more each as they are stored.
        let rows = records(0..40, |i| [json!({"k": format!("v{i}"), "text": noise(i, 100_000)}), json!({}), json!({})]);
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        put_with(&store, &mut table, "f0", &rows, Shape::Otel, true, &groups_of(1), NO_MAP).await;
        let options = Options { lanes: crate::lanes::Settings { long_bytes: 1 << 20, ..Default::default() }, ..Options::default() };
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &options, None).unwrap();
        let planned = |told: &Value| (told["stats"]["planned"]["row_groups"].as_u64().unwrap(), told["stats"]["planned"]["bytes_at_most"].as_u64().unwrap());
        let told = answer(&engine, json!({"key": "k"})).await;
        assert!(matches!(planned(&told), (40, 1..100_000)) && told["complete"] == true && told["stats"]["long_by"].is_null(), "{}", told["stats"]);
        let told = answer(&engine, json!({"key": "text", "row_groups": 40})).await;
        assert!(matches!(planned(&told), (40, 2_000_000..)) && told["stats"]["long_by"] == "bytes", "{}", told["stats"]);
        // One that ends by the bytes says those of the row groups it reads, and not of the one it ended at.
        let told = answer(&engine, json!({"key": "text"})).await;
        assert!(matches!(planned(&told), (1..40, 1..=VALUES_BYTES)) && told["stats"]["long_by"].is_null(), "{}", told["stats"]);
        let from = FIRST + (40 - planned(&told).0 as i64) * SECOND;
        let alone = answer(&engine, json!({"key": "text", "row_groups": 40, "from": from})).await;
        assert_eq!((planned(&told), &alone["complete_since"]), (planned(&alone), &Value::Null));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Text that is no other's, of `length` bytes that do not compress to
    /// less than half.
    fn noise(of: usize, length: usize) -> String {
        let mut x = of as u64 + 1;
        let mut text = String::with_capacity(length + 16);
        while text.len() < length {
            x = x.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (x >> 29);
            text.push_str(&format!("{x:016x}"));
        }
        text.truncate(length);
        text
    }

    /// The dictionaries of many row groups are not all in memory at once,
    /// neither as they are stored nor opened: a question that may hold
    /// little is answered of row groups that together have many times it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn the_dictionaries_of_a_look_are_read_a_few_at_a_time() {
        let dir = scratch("at-once");
        // A hundred megabytes that take half of it stored, in many row
        // groups; and as much that takes next to nothing, in a few.
        let stored = |i: usize| [json!({noise(i, 4 << 10): "v"}), json!({}), json!({})];
        let opened = |i: usize| [json!({format!("{i:08}{}", "k".repeat(4 << 10)): "v"}), json!({}), json!({})];
        for (name, rows, each) in [("stored", records(0..25_600, stored), 128), ("opened", records(0..25_600, opened), 1_600)] {
            let how = ParquetOptions { dictionary_page_bytes: 16 << 20, ..groups_of(each) };
            let (location, store, mut table) = made_as(&dir.join(name), "logs", TableOptions::default()).await;
            put_with(&store, &mut table, "f0", &rows, Shape::Otel, false, &how, NO_MAP).await;
            // Of either no more than AT_ONCE, and something for the rest.
            let options = Options { questions_memory_bytes: 2 * AT_ONCE + (4 << 20), ..Options::default() };
            let engine = Engine::with_catalog(&[("logs".to_string(), location)], &options, None).unwrap();
            let told = answer(&engine, json!({"contains": "k"})).await;
            assert_eq!(told["incomplete"][0]["why"], if name == "opened" { json!("long") } else { Value::Null }, "{name}: {told}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A file that does not answer: a pipe in its place, which nobody writes
    /// to, so that to open it is to wait.
    #[cfg(unix)]
    struct Silent(std::path::PathBuf);

    #[cfg(unix)]
    impl Silent {
        fn instead_of(file: std::path::PathBuf) -> Silent {
            std::fs::remove_file(&file).unwrap();
            assert!(std::process::Command::new("mkfifo").arg(&file).status().unwrap().success());
            Silent(file)
        }
    }

    /// Whoever waits at it goes on and finds nothing, and nobody comes
    /// after: a test that failed would never end else. It stays open as long
    /// as the program runs, for a read that had found the file's name before
    /// it went and opens it only now.
    #[cfg(unix)]
    impl Drop for Silent {
        fn drop(&mut self) {
            std::mem::forget(std::fs::OpenOptions::new().read(true).write(true).open(&self.0));
            let _ = std::fs::remove_file(&self.0);
        }
    }

    /// A look that waits for the store ends with its question's time. One
    /// that the store failed says what was not read and why, and is not
    /// kept from saying so by the reads beside it that have no answer yet:
    /// they end with it.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_look_does_not_wait_for_a_store_that_does_not_answer() {
        let dir = scratch("waits");
        let of = |_| [json!({"k": "v"}), json!({}), json!({})];
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        for n in 0..2 {
            put_with(&store, &mut table, &format!("f{n}"), &records(n * 100..(n + 1) * 100, of), Shape::Otel, false, &groups_of(100), EVERY_MAP).await;
        }
        let engine = Engine::with_catalog(&[("logs".to_string(), location.clone())], &Options { keep_data: false, ..Options::default() }, None).unwrap();
        // The files' footers and their indexes' directories are held from here on, and nothing else of them.
        assert_eq!(answer(&engine, json!({"key": "k", "row_groups": 0})).await["incomplete"][1], json!({"why": "index", "row_groups": 2}));
        let at = std::path::Path::new(location.strip_prefix("file://").unwrap());
        let files = engine.tables()[0].1.current().unwrap().files.clone();
        let within = |ms| Within { time: Some(Duration::from_millis(ms)), ..Within::default() };
        let asked = |body: Value| Arc::new(Asked::read(body.to_string().as_bytes(), body.get("key").is_some()).unwrap().0);

        // What is read of an index is held for its question, and counted as
        // that question's for as long as the read goes on after it.
        let silent = Silent::instead_of(at.join(files[1].index.as_ref().unwrap().0.as_ref()));
        let of_the_index = asked(json!({"table": "logs", "key": "k", "row_groups": 0}));
        let mut time = 1;
        while engine.questions_memory_returning() == 0 {
            time *= 2;
            let told = engine.attributes_within(&of_the_index, within(time)).await;
            assert!(matches!(told, Err(crate::Unanswered::Time(_))) && time < 10_000, "{told:?} after {time} ms");
        }
        drop(silent);
        while engine.questions_memory_returning() > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        let [gone, silent] = [0, 1].map(|n| at.join(files[n].key.as_ref()));
        let silent = Silent::instead_of(silent);
        // A dictionary has its room before it is read.
        let of_the_silent = asked(json!({"table": "logs", "to": FIRST + 50 * SECOND}));
        let counted = async {
            while engine.questions_memory() == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            told = engine.attributes_within(&of_the_silent, within(10_000)) => panic!("nothing is held for what is read: {told:?}"),
            () = counted => {}
        }
        for body in [json!({"table": "logs"}), json!({"table": "logs", "key": "k"})] {
            let asked = asked(body.clone());
            let began = std::time::Instant::now();
            let told = engine.attributes_within(&asked, within(200)).await;
            assert!(matches!(told, Err(crate::Unanswered::Time(_))) && began.elapsed() < Duration::from_secs(5), "{body}: {told:?} after {:?}", began.elapsed());
            let moved = gone.with_extension("moved");
            std::fs::rename(&gone, &moved).unwrap();
            let began = std::time::Instant::now();
            let told = engine.attributes_within(&asked, Within::default()).await.unwrap_err();
            let said = told.to_string();
            assert!(matches!(told, crate::Unanswered::Store(_)) && said.contains("read the dictionaries of row group 0 of") && said.contains("No such file"), "{body}: {told:?}");
            assert!(began.elapsed() < crate::held::BACK_WITHIN / 3, "{body}: {:?}", began.elapsed());
            std::fs::rename(&moved, &gone).unwrap();
        }
        drop(silent);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Of a great many long texts the first ten thousand are told apart,
    /// and of a key with a great many values an index is not read.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_is_counted_and_read_of_a_great_many_is_bounded() {
        let dir = scratch("many");
        let engine = reader_of(&dir.join("long"), &[records(0..TOLD_APART + 100, |i| [json!({format!("{i:0>300}"): "v"}), json!({}), json!({})])], &groups_of(2_000), NO_MAP).await;
        assert_eq!(answer(&engine, json!({})).await["incomplete"], json!([{"why": "long", "bytes": LONGEST, "left_out": TOLD_APART}]));
        // Sixteen rows of each value, which makes each a term: of one key more than TERMS_BYTES of them, stored.
        let of = |i: usize| [json!({"many": noise(i / 16, 200), "few": (i % 10).to_string()}), json!({}), json!({})];
        let engine = reader_of(&dir.join("terms"), &[records(0..16_000, of)], &groups_of(16_000), EVERY_MAP).await;
        let rows = json!({"why": "rows", "row_groups": 0, "of_row_groups": 1});
        let told = answer(&engine, json!({"key": "few", "row_groups": 0})).await;
        assert_eq!((values(&told).len(), &told["incomplete"]), (10, &json!([rows, {"why": "index", "row_groups": 1}])));
        let told = answer(&engine, json!({"key": "many", "row_groups": 0})).await;
        assert_eq!((values(&told).len(), &told["incomplete"]), (0, &json!([rows])));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The files the programs of published releases wrote are asked as
    /// today's are: one as a server left it, and one of two put together
    /// by a merge that copied their row groups. And each dictionary in them
    /// says what it comes to before it is opened, which is what a look has
    /// counted before it opens one.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_files_of_published_releases_are_asked() {
        let at = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/files");
        let mut releases: Vec<_> = std::fs::read_dir(&at).unwrap().map(|entry| entry.unwrap().path()).filter(|path| path.is_dir()).collect();
        releases.sort();
        assert!(releases.len() >= 2, "{releases:?}");
        for release in &releases {
            let dir = scratch(&format!("published-{}", release.file_name().unwrap().to_string_lossy()));
            for (name, batches) in [("a", vec!["a"]), ("merged", vec!["a", "b"])] {
                let what = format!("{name} of {}", release.display());
                let [data, index] = ["parquet", "puffin"].map(|ending| Bytes::from(std::fs::read(release.join(format!("{name}.{ending}"))).unwrap()));
                let footer = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional).parse_and_finish(&data).unwrap();
                assert_eq!(footer.num_row_groups(), batches.len(), "{what}");
                let mut opens = 0;
                for group in footer.row_groups() {
                    for (chunk, at) in group.columns().iter().filter_map(|chunk| Some((chunk, dictionary(chunk)?))) {
                        let bytes = data.slice(at.start as usize..at.end as usize);
                        assert_eq!(opens_to(&bytes), Some(opened(chunk, group.num_rows(), at.start, bytes.clone()).unwrap().0.len()), "{what}: {}", chunk.column_path());
                        assert_eq!([opens_to(&bytes[..2]), opens_to(b"PAR1")], [None, None]);
                        opens += 1;
                    }
                }
                assert!(opens > 10 * batches.len(), "{what}: {opens} dictionaries");
                assert!(footer.file_metadata().created_by().unwrap().ends_with(&*release.file_name().unwrap().to_string_lossy()), "{what}");
                let (location, store, mut table) = made_as(&dir.join(name), "logs", TableOptions::default()).await;
                let first = 1_767_225_600 * SECOND;
                let times = vec![first, first + (batches.len() as i64 - 1) * 3_600 * SECOND + 399 * SECOND];
                put_file(&store, &mut table, name, data, &footer, index, Shape::Otel, times).await;
                let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap();

                let told = answer(&engine, json!({})).await;
                assert_eq!(told["complete"], true, "{what}: {told}");
                let found: Vec<(&str, &str, &str)> = told["keys"].as_array().unwrap().iter().filter(|key| key["of"] != "column").map(|key| (key["key"].as_str().unwrap(), key["of"].as_str().unwrap(), key["type"].as_str().unwrap())).collect();
                let mut wanted = vec![("build", "scope", "string"), ("cache.hit", "record", "bool"), ("code", "record", "string"), ("code", "record", "int"), ("http.route", "record", "string"), ("http.status_code", "record", "int"), ("k8s.pod.name", "resource", "string"), ("latency", "record", "double"), ("one.time", "record", "string")];
                wanted.extend(batches.iter().map(|batch| (if *batch == "a" { "only.a" } else { "only.b" }, "record", "string")));
                wanted.extend([("replicas", "resource", "int"), ("service.name", "resource", "string")]);
                assert_eq!(found, wanted, "{what}");

                let pods: Vec<Value> = batches.iter().map(|batch| json!(format!("pod-{batch}"))).collect();
                let routes: Vec<Value> = batches.iter().flat_map(|batch| (0..4).map(move |n| json!(format!("/{batch}/{n}")))).collect();
                let services: Vec<Value> = batches.iter().map(|batch| json!(format!("svc-{batch}"))).collect();
                for (key, wanted) in [("k8s.pod.name", pods.clone()), ("http.route", routes), ("service_name", services), ("http.status_code", vec![json!(200), json!(201), json!(202)]), ("latency", vec![json!(0.0), json!(0.5), json!(1.0), json!(1.5), json!(2.0)]), ("cache.hit", vec![json!(false), json!(true)]), ("one.time", vec![json!("once")])] {
                    let told = answer(&engine, json!({"key": key})).await;
                    assert_eq!((values(&told), &told["complete"]), (wanted, &json!(true)), "{what}: {key}");
                }
                // Its index is asked where its rows are not.
                let told = answer(&engine, json!({"key": "k8s.pod.name", "row_groups": 0})).await;
                assert_eq!((values(&told), &told["incomplete"][1]), (pods, &json!({"why": "index", "row_groups": batches.len()})), "{what}");
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// An answer says from when to when the row groups are that it is told
    /// from: a range of a minute may be told of a month. Of the values under
    /// a key those are the row groups that hold it and whose rows or index
    /// were read; of a column's, all that were looked at.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_says_what_time_its_row_groups_are_of() {
        let dir = scratch("times");
        // Ten row groups of a hundred seconds, a key in the fourth to the eighth.
        let of = |i: usize| [if (300..800).contains(&i) { json!({"k": "v"}) } else { json!({"other": 1}) }, json!({"service.name": "s"}), json!({})];
        let times = |told: &Value| (told["first_time"].clone(), told["last_time"].clone());
        let at = |row: i64| json!(written(FIRST + row * SECOND));
        for set in [NO_MAP, EVERY_MAP] {
            let engine = reader_of(&dir.join(set), &[records(0..500, of), records(500..1000, of)], &groups_of(100), set).await;
            assert_eq!(times(&answer(&engine, json!({})).await), (at(0), at(999)));
            let minute = json!({"from": FIRST + 430 * SECOND, "to": FIRST + 490 * SECOND});
            assert_eq!(times(&answer(&engine, minute).await), (at(400), at(499)));
            assert_eq!(times(&answer(&engine, json!({"key": "k"})).await), (at(300), at(799)));
            // Of the latest two its rows are read, and of the rest the index asked, where it holds the key.
            let told = answer(&engine, json!({"key": "k", "row_groups": 2})).await;
            assert_eq!(times(&told), (at(if set == EVERY_MAP { 300 } else { 600 }), at(799)));
            assert_eq!(times(&answer(&engine, json!({"key": "service_name", "row_groups": 2})).await), (at(0), at(999)));
            let told = answer(&engine, json!({"key": "nowhere"})).await;
            assert_eq!((told.get("first_time"), told.get("last_time"), &told["complete"]), (None, None, &json!(true)));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A row group of an index that a merge wrote is over many of the
    /// file's. It tells the values of all of them, asked of one, and the
    /// times said are those of all of them: of no other of the file.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_times_are_of_all_that_an_index_tells_of() {
        let dir = scratch("over");
        // Ten row groups of a hundred seconds, each with a value of its own, and an index over four, four and two of them.
        let rows = records(0..1_000, |i| [json!({"k": format!("v{}", i / 100)}), json!({}), json!({})]);
        let built = siglake::index::build(&rows, Shape::Otel, &EVERY_MAP.parse().unwrap(), 400, &mut Default::default()).unwrap();
        let how = siglake::parquet_out::writer_properties(&groups_of(100), Shape::Otel).unwrap();
        let file = siglake::parquet_out::encode_as(&rows, &how, 0, built.footer, false).unwrap();
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        put_file(&store, &mut table, "merged", file.bytes.clone(), &file.metadata, built.sidecar.unwrap(), Shape::Otel, (0..1_000).map(|i| FIRST + i * SECOND).collect()).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap();
        let at = |second: i64| written(FIRST + second * SECOND);
        for (from, to, row_groups, first, last) in [(950, 1_000, 0, 800, 999), (450, 500, 0, 400, 799), (750, 900, 0, 400, 999), (0, 1_000, 0, 0, 999), (850, 1_000, 1, 800, 999), (950, 1_000, 1, 900, 999), (50, 150, 1, 0, 399)] {
            let told = answer(&engine, json!({"key": "k", "row_groups": row_groups, "from": FIRST + from * SECOND, "to": FIRST + to * SECOND})).await;
            let asked = format!("{row_groups} row groups from {from} to {to}: {told}");
            assert_eq!((&told["first_time"], &told["last_time"]), (&json!(at(first)), &json!(at(last))), "{asked}");
            // And it tells what the rows between the two times hold.
            let held = by_sql(&engine, &format!("select distinct log_attributes['k'] from logs where timestamp >= '{}' and timestamp <= '{}'", at(first), at(last))).await;
            assert_eq!(values(&told).iter().map(Value::to_string).collect::<BTreeSet<_>>(), held, "{asked}");
            assert_eq!(told["complete"], json!(first == 900), "{asked}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Of indexes that take more together than a question reads of them
    /// the latest files' are read, as many as fit, whichever is opened
    /// first: what is asked again is told again alike, by a reader that has
    /// opened them and by one that has not. And of what they list side by
    /// side the first there are is told, in order.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_the_indexes_tell_is_the_same_each_time() {
        let dir = scratch("alike");
        // Six files alike, whose indexes take more than TERMS_BYTES together and none alone.
        const ROWS: usize = 1_600;
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        for n in 0..6 {
            let rows = records(n * ROWS..(n + 1) * ROWS, |i| [json!({"k": noise(i / 16, 200)}), json!({}), json!({})]);
            put_with(&store, &mut table, &format!("f{n}"), &rows, Shape::Otel, false, &groups_of(ROWS), EVERY_MAP).await;
        }
        let reader = || Engine::with_catalog(&[("logs".to_string(), location.clone())], &Options::default(), None).unwrap();
        let mut engine = reader();
        for n in 0..60 {
            if n % 3 == 0 {
                engine = reader();
            }
            let limit = [10, 10_000][n % 2];
            let told = answer(&engine, json!({"key": "k", "row_groups": 0, "limit": limit})).await;
            let read = told["incomplete"][1]["row_groups"].as_u64().unwrap() as usize;
            assert!((2..6).contains(&read), "{}", told["incomplete"]);
            let (first, last) = (FIRST + ((6 - read) * ROWS) as i64 * SECOND, FIRST + (6 * ROWS - 1) as i64 * SECOND);
            assert_eq!((&told["first_time"], &told["last_time"]), (&json!(written(first)), &json!(written(last))));
            let held = by_sql(&engine, &format!("select distinct log_attributes['k'] k from logs where timestamp_ns >= {first} order by k limit {limit}")).await;
            assert_eq!(values(&told).iter().map(Value::to_string).collect::<Vec<_>>(), held.into_iter().collect::<Vec<_>>(), "ask {n}, of the latest {read}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An index that takes more alone than a question reads of them is left
    /// out, and those before it and after it are read.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_index_too_large_to_read_is_no_others_loss() {
        let dir = scratch("too-large");
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        // The one in the middle has a thousand values of 200 bytes.
        for (n, rows) in [0..100, 100..16_100, 16_100..16_200].into_iter().enumerate() {
            let of = |i: usize| [json!({"k": if n == 1 { noise(i / 16, 200) } else { format!("v{n}") }}), json!({}), json!({})];
            put_with(&store, &mut table, &format!("f{n}"), &records(rows, of), Shape::Otel, false, &groups_of(16_000), EVERY_MAP).await;
        }
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap();
        let told = answer(&engine, json!({"key": "k", "row_groups": 0})).await;
        assert_eq!((values(&told), &told["incomplete"]), (vec![json!("v0"), json!("v2")], &json!([{"why": "rows", "row_groups": 0, "of_row_groups": 3}, {"why": "index", "row_groups": 2}])));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An index that is damaged is a failure of the reader's, and is not
    /// told as a want of memory, as one that finds no room is.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_damaged_index_is_no_want_of_memory() {
        let dir = scratch("damaged");
        let rows = records(0..1_000, |i| [json!({"k": format!("v{}", i % 10)}), json!({}), json!({})]);
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        put_with(&store, &mut table, "f0", &rows, Shape::Otel, false, &groups_of(1_000), EVERY_MAP).await;
        let path = dir.join("logs/index/f0.puffin");
        let whole = std::fs::read(&path).unwrap();
        let zeroed = |from: usize, to: usize| [&whole[..from], &vec![0; to - from], &whole[to..]].concat();
        let (half, end) = (whole.len() / 2, whole.len());
        for (damaged, bytes) in [(false, whole.clone()), (true, zeroed(0, half)), (true, zeroed(half, end)), (true, zeroed(0, end))] {
            std::fs::write(&path, bytes).unwrap();
            // A reader that has opened nothing of it yet.
            let engine = Engine::with_catalog(&[("logs".to_string(), location.clone())], &Options::default(), None).unwrap();
            let asked = Asked::read(br#"{"table": "logs", "key": "k", "row_groups": 0}"#, true).unwrap().0;
            match engine.attributes_within(&Arc::new(asked), Within::default()).await {
                Ok(told) => assert!(!damaged && values(&serde_json::from_str(&told).unwrap()).len() == 10, "{told}"),
                Err(why) => assert!(damaged && matches!(&why, crate::Unanswered::Failed(_)), "{why:?}"),
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The first time from which on nothing is missing is one after the
    /// last of what is. After the last time a row may have there is none.
    #[tokio::test(flavor = "multi_thread")]
    async fn nothing_is_complete_since_the_end_of_time() {
        let dir = scratch("end");
        for (last, since) in [(i64::MAX, None), (i64::MAX - 10_000, Some(i64::MAX - 10_000 - (i64::MAX - 10_000) % 1_000 + 1_000))] {
            let (location, store, mut table) = made_as(&dir.join(last.to_string()), "logs", TableOptions::default()).await;
            put_with(&store, &mut table, "f0", &crate::short::tests::records_at(0, 1, "prompt", |_| last), Shape::Otel, false, &groups_of(1), NO_MAP).await;
            let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap();
            let told = answer(&engine, json!({"key": "model", "row_groups": 0})).await;
            assert_eq!((&told["incomplete"][0]["why"], told.get("complete_since")), (&json!("rows"), since.map(|since| json!(written(since))).as_ref()), "{told}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The columns whose values are told are those the list of keys has: of
    /// another, or of none, it is said which those are.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_column_whose_values_are_not_told_is_refused() {
        let dir = scratch("columns");
        let engine = reader_of(&dir, &[records(0..10, |_| [json!({"body": "an attribute"}), json!({}), json!({})])], &groups_of(10), NO_MAP).await;
        for key in ["body", "trace_flags", "timestamp", "span_name", "no_such_column", ""] {
            let asked = Asked::read(json!({"table": "logs", "key": key, "of": "column"}).to_string().as_bytes(), true).unwrap().0;
            let told = engine.attributes_within(&Arc::new(asked), Within::default()).await;
            assert!(matches!(&told, Err(why @ crate::Unanswered::Question(_)) if why.to_string().contains("those are event_name, scope_name, scope_version, service_name, severity_number, severity_text")), "{key}: {told:?}");
        }
        // One that is told, asked for as another type than it has; and what is no column's.
        let told = answer(&engine, json!({"key": "service_name", "of": "column", "type": "int"})).await;
        assert_eq!((values(&told), &told["complete"]), (vec![], &json!(true)));
        assert_eq!(values(&answer(&engine, json!({"key": "body"})).await), [json!("an attribute")]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The rows read for a key that stands in several places are planned,
    /// and make a question long, as those of a question in SQL are: a row
    /// group is one. Of each place only the row groups are read that hold
    /// the key there, and none for a column whose dictionaries say it all.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_is_read_for_a_key_in_several_places_is_counted_once() {
        let dir = scratch("counted");
        // In every row group of a file as a text and as a number, and in one of them of the resource too.
        let of = |i: usize| [if i % 2 == 0 { json!({"k": "text"}) } else { json!({"k": 7}) }, if i < 100 { json!({"k": format!("pod-{i}")}) } else { json!({}) }, json!({})];
        let (location, store, mut table) = made_as(&dir, "logs", TableOptions::default()).await;
        for n in 0..3 {
            put_with(&store, &mut table, &format!("f{n}"), &records(n * 200..(n + 1) * 200, of), Shape::Otel, false, &groups_of(100), NO_MAP).await;
        }
        let lanes = crate::lanes::Settings { long_rows: 900, ..Default::default() };
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options { lanes, ..Options::default() }, None).unwrap();
        let planned = |told: &Value| ["files", "row_groups", "rows", "bytes"].map(|name| told["stats"]["planned"][name].as_u64().unwrap());
        let told = answer(&engine, json!({"key": "k"})).await;
        assert_eq!((&planned(&told)[..3], told["stats"].get("long_by"), values(&told).len()), (&[3, 6, 600][..], None, 102));
        let of_each = [answer(&engine, json!({"key": "k", "of": "record"})).await, answer(&engine, json!({"key": "k", "of": "resource"})).await];
        assert_eq!(of_each.each_ref().map(|told| planned(told)[1]), [6, 1]);
        assert_eq!(planned(&told)[3], of_each.iter().map(|told| planned(told)[3]).sum::<u64>());
        // And a place is read where it holds the key alone: of the record twice in each row group, of the resource in one.
        let reads = |told: &Value| told["stats"]["scan_reads"].as_u64().unwrap();
        assert_eq!((reads(&told), of_each.each_ref().map(reads)), (13, [12, 1]));
        let by_sql: Value = serde_json::from_str(&engine.run("select count(log_attributes['k']), count(log_attributes_int['k']), count(resource_attributes['k']) from logs").await.unwrap().to_json().unwrap()).unwrap();
        assert_eq!(planned(&by_sql)[..3], [3, 6, 600]);
        for column in ["service_name", "severity_number"] {
            assert_eq!(planned(&answer(&engine, json!({"key": column})).await)[..3], [0, 0, 0], "{column}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The least of what is offered are kept, whatever their order and
    /// number, and no more are held than twice as many as are asked for.
    #[test]
    fn the_least_of_many_are_kept_in_little() {
        for most in [1usize, 2, 7, 100] {
            let mut least = Least::of(most);
            let mut all = BTreeSet::new();
            let mut x = 88_172_645_463_325_252u64;
            for _ in 0..5_000 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let one = x % 1_009;
                least.offer(&one, |one| *one);
                all.insert(one);
                assert!(least.kept.len() <= 2 * most);
            }
            assert_eq!(least.sorted(), all.into_iter().take(most).collect::<Vec<_>>());
        }
        // Whatever a NaN's bits are it is told once.
        assert_eq!(Decimal::of(f64::from_bits(f64::NAN.to_bits() | 1)), Decimal::of(-f64::NAN));
        let decimals = [f64::NEG_INFINITY, -2.5, -0.0, 0.0, 1e-300, 1.0, f64::INFINITY, f64::NAN];
        assert!(decimals.map(Decimal::of).is_sorted());
        assert!(decimals.iter().zip(decimals.map(|decimal| Decimal::of(decimal).value())).all(|(decimal, again)| decimal.to_bits() == again.to_bits()));
    }

    /// A body that asks for what is not there to ask is refused, with a
    /// word on what is; and nothing past the most is cut down to it.
    #[test]
    fn a_body_says_what_it_asks_or_is_refused() {
        let read = |body: Value, values: bool| Asked::read(body.to_string().as_bytes(), values);
        let long = "k".repeat(LONGEST + 1);
        for (values, body, why) in [
            (false, json!([]), "the body must be"),
            (false, json!({}), "the body must be"),
            (true, json!({"table": "logs"}), "the body must be"),
            (false, json!({"table": "logs", "key": "k"}), "not known"),
            (false, json!({"table": "logs", "of": "record"}), "not known"),
            (false, json!({"table": "logs", "Limit": 1}), "not known"),
            (false, json!({"table": 7}), "must be text"),
            (false, json!({"table": "l".repeat(4 * LONGEST + 1)}), "bytes at most"),
            (false, json!({"table": "lo\0gs"}), "no table's name"),
            (false, json!({"table": "logs", "prefix": long}), "bytes at most"),
            (false, json!({"table": "logs", "contains": long}), "bytes at most"),
            (true, json!({"table": "logs", "key": long}), "bytes at most"),
            (false, json!({"table": "logs", "limit": 0}), "from 1 to 10000"),
            (false, json!({"table": "logs", "limit": 10_001}), "from 1 to 10000"),
            (false, json!({"table": "logs", "limit": "10"}), "from 1 to 10000"),
            (false, json!({"table": "logs", "row_groups": 65_537}), "from 0 to 65536"),
            (true, json!({"table": "logs", "key": "k", "row_groups": 65_537}), "from 0 to 65536"),
            (false, json!({"table": "logs", "timeout_ms": 0}), "above 0"),
            (true, json!({"table": "logs", "key": "k", "of": "span"}), "\"of\" must be"),
            (true, json!({"table": "logs", "key": "k", "type": "text"}), "\"type\" must be"),
            (false, json!({"table": "logs", "from": "yesterday"}), "must be a time"),
            (false, json!({"table": "logs", "to": 1.5}), "must be a time"),
            (false, json!({"table": "logs", "from": 5, "to": 5}), "before"),
        ] {
            let told = read(body.clone(), values).expect_err(&body.to_string());
            assert!(told.contains(why), "{body}: {told}");
        }
        let (asked, time) = read(json!({"table": "acme.logs", "key": "", "of": "scope", "type": "bool", "from": "1700000000000000001", "to": "2023-11-14T22:13:21+00:00", "limit": 10_000, "row_groups": 0, "timeout_ms": 5}), true).unwrap();
        assert_eq!((asked.reference().to_string().as_str(), asked.from, asked.to, asked.limit, asked.row_groups, time), ("acme.logs", Some(FIRST + 1), Some(FIRST + SECOND), 10_000, Some(0), Some(Duration::from_millis(5))));
        assert_eq!(asked.values_of, Some(ValuesOf { key: String::new(), of: Some(Of::Scope), kind: Some(Kind::Bool) }));
    }
}
