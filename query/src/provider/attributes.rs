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
use crate::parquet_io::{of_its_dictionary, Spilled, PAGE_HEADER};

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
    /// The memory the sieves may take, which is the question's.
    held: MemoryReservation,
}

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
    _held: MemoryReservation,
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
    /// are asked at once.
    async fn latest(&self, time: TimeRange, most: usize) -> Result<Reached> {
        let loaded = self.loaded().await?;
        let mut files: Vec<File> = loaded.files.iter().filter(|file| time.overlaps(file)).cloned().collect();
        files.sort_by(|a, b| (b.max_ts_ns, &a.key).cmp(&(a.max_ts_ns, &b.key)));
        let of_files = files.len();
        let placing = self.time_unit_ns().map(|unit_ns| (time, unit_ns, false));
        let mut left = files.into_iter();
        let mut units = Vec::new();
        while units.len() < most {
            let lot: Vec<_> = left.by_ref().take(self.options.lookups.max(1)).map(|file| (file, None)).collect();
            if lot.is_empty() {
                break;
            }
            units.extend(self.placed_units(lot, placing, None).await?.0.into_iter().map(|(_, unit)| unit));
        }
        units.sort_by_key(|unit| std::cmp::Reverse(self.ends(unit)));
        let cut = units.split_off(most.min(units.len()));
        let files = units.iter().map(|unit| &unit.file.key).collect::<HashSet<_>>().len();
        let past = left.map(|file| file.max_ts_ns).chain(cut.iter().map(|unit| self.ends(unit))).max();
        Ok(Reached { units, files, of_files, past })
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
        let Reached { units, files, of_files, past } = self.table.latest(asked.time(), most).await?;
        let mut why = Vec::new();
        if past.is_some() {
            why.push(Why::Range { row_groups: units.len(), files, of_files });
        }
        let mut said = self.dictionaries(state, &units).await?;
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
        // from some time on every row was read.
        let (mut read, mut files_read) = (vec![Vec::new(); self.places.len()], HashSet::new());
        let mut holding = holds.into_iter().peekable();
        let (mut row_groups, mut rows, mut bytes, mut opened) = (0, 0u64, 0u64, 0u64);
        // What the rows are read from is what is counted: of a map its
        // file's copy of the short values, where the key has no other.
        let maps = self.places.iter().filter(|place| place.of != Of::Column).map(|place| (place.column.clone(), asked.values_of.iter().map(|of| of.key.clone()).collect())).collect();
        let (by_key, mut read_as) = (crate::short::Asked { maps }, AHashMap::new());
        while let Some((at, places)) = holding.peek() {
            let unit = &units[*at];
            let footer = read_as.entry(&unit.file.key).or_insert_with(|| unit.footer.as_ref().map(|footer| self.table.footers.by_key(&unit.file.key, footer.clone(), &by_key)));
            let columns = places.iter().map(|&place| self.places[place].column.as_str()).collect();
            let more = footer.as_ref().map_or((0, 0), |footer| taken(footer.row_group(unit.row_group), &columns));
            if !goes_on(asked.row_groups, row_groups, rows, bytes + more.0, opened + more.1) {
                break;
            }
            (bytes, opened) = (bytes + more.0, opened + more.1);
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
        let kept = kept.iter().map(|sieve| (sieve.sorted(), sieve.long.len() as u64)).collect();
        // The first time nothing after which is unknown, where the range has
        // one, and there is one: not after the last a row may have.
        let since = since.and_then(|at| at.checked_add(1)).filter(|at| asked.to.is_none_or(|to| *at < to));
        let times = told_of.iter().map(|&at| self.table.spans(&units[at])).chain(listed_of).reduce(both);
        Ok(Found { kept, units: read, planned: [files_read.len() as u64, row_groups as u64, rows, bytes], why: why.iter().map(Why::json).collect(), since, times, _held: said.held })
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
        let said = Arc::new(Mutex::new(Said { sieves, holds: BTreeMap::new(), spilled: AHashSet::new(), told_of: BTreeSet::new(), held: counted.new_empty() }));
        let (stored, open) = (Arc::new(Semaphore::new(AT_ONCE >> 10)), Arc::new(Semaphore::new(AT_ONCE >> 10)));
        let store = self.table.asking();
        // Of each file, where each place's leaf is, and whose dictionaries do not hold everything.
        type InFile = (Vec<(usize, usize)>, Option<Spilled>);
        let mut in_files: AHashMap<&Path, InFile> = AHashMap::new();
        let mut asks = Vec::new();
        for (at, unit) in units.iter().enumerate() {
            let Some(footer) = &unit.footer else {
                (0..self.places.len()).for_each(|place| said.lock().expect("what is said").nothing_of(at, place));
                continue;
            };
            let (leaves, spilled) = in_files.entry(&unit.file.key).or_insert_with(|| {
                // The table's own columns are its keys without a look.
                let looked_at = self.places.iter().enumerate().filter(|(_, place)| key.is_some() || place.of != Of::Column);
                (looked_at.filter_map(|(place, of)| Some((place, of.leaf(footer)?))).collect(), Spilled::of(footer))
            });
            let group = footer.row_group(unit.row_group);
            let mut wanted: Vec<Wanted> = Vec::new();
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
                    None => said.lock().expect("what is said").nothing_of(at, place),
                }
            }
            if !wanted.is_empty() {
                asks.push((at, unit.file.key.clone(), unit.row_group, footer.clone(), wanted));
            }
        }
        in_order(
            futures::stream::iter(asks.into_iter().map(|(at, path, row_group, footer, wanted)| {
                let (footers, store, said, counted, stored, open, in_maps, key) = (self.table.footers.clone(), store.clone(), said.clone(), counted.clone(), stored.clone(), open.clone(), in_maps.clone(), key.clone());
                let reading = async move {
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
                        // What it takes opened is not said before it is: no more than all of the chunk does.
                        let _open = open.acquire_many(turns(chunk.uncompressed_size().max(0) as u64)).await.map_err(|err| DataFusionError::External(Box::new(err)))?;
                        let what = || format!("the dictionary of {} in row group {row_group} of {path}", chunk.column_path());
                        let (page, entries) = opened(chunk, group.num_rows(), dictionary.start, bytes).with_context(what).map_err(df)?;
                        held.try_grow(page.len())?;
                        said.lock().expect("what is said").of(at, place, key.as_deref().filter(|_| in_maps[place]), whole, &page, entries).with_context(what).map_err(df)?;
                        held.shrink(page.len());
                    }
                    Ok::<_, DataFusionError>(())
                };
                // Ended with the look: what it holds of the question's memory is given back.
                async move { SpawnedTask::spawn(reading).join().await.map_err(|err| DataFusionError::External(Box::new(err)))? }
            })),
            self.table.options.lookups.max(1),
        )
        .await?;
        let said = Arc::try_unwrap(said).map_err(|_| DataFusionError::Internal("a dictionary is still being read".into()))?;
        Ok(said.into_inner().expect("what is said"))
    }

    /// The values under the key that the indexes of the files list, of the
    /// row groups `rest` whose rows are not read, added to `sieves`: with
    /// what the indexes answered for. What it holds meanwhile is counted
    /// where `held` is.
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
        let sieves = Arc::new(Mutex::new(sieves));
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
                    let mut sieves = sieves.lock().expect("the values found");
                    mine.iter().for_each(|text| sieves[place].written(text));
                    anyhow::Ok(Some(under.rows))
                };
                asks.push(async move { Ok(looked_up(own, lookup).await.map_err(|err| DataFusionError::External(Box::new(err)))?.map_err(df)?.map(|rows| (n, place, rows))) });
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
        Ok((by_index, sieves.into_inner().expect("the values found")))
    }
}

impl Said {
    /// Note that the row group `at` does not say what `place` holds.
    fn nothing_of(&mut self, at: usize, place: usize) {
        self.spilled.insert(at);
        self.holds.entry(at).or_default().push(place);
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
                self.told_of.insert(at);
                self.sieves[place].page(page, entries)?;
                self.held.try_resize(self.sieves.iter().map(Sieve::size).sum())?;
            }
        }
        if !whole {
            self.nothing_of(at, place);
        } else if has {
            self.holds.entry(at).or_default().push(place);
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
        table.parquet_of(units, projection.map(<[usize]>::to_vec), None, None, None, None, Some(state))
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

/// The answer to `asked` as it is sent, from the rows its plan gave.
pub(crate) fn told(asked: &Asked, answer: &crate::Answer) -> anyhow::Result<String> {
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
