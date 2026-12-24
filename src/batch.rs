//! Column buffers for decoded log records and their Arrow form.
//!
//! The decoder appends straight into these buffers; `finish` hands the same
//! allocations to Arrow without copying. Field ids are fixed here so Parquet
//! files and the Iceberg schema always agree.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, DictionaryArray, FixedSizeBinaryArray, Int32Array, Int64Array, MapArray, RecordBatch, StringArray,
    StructArray, TimestampMicrosecondArray, UInt32Array,
};
use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};

pub const PARQUET_FIELD_ID: &str = "PARQUET:field_id";
/// Iceberg field id of the body column, which the text indexes cover.
pub const BODY_FIELD_ID: i32 = 10;

/// Which table the rows are written as.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Shape {
    /// One column per OTLP field, attributes as maps.
    #[default]
    Otel,
    /// siglake 0.5's `events` table: five string columns, the timestamps, and
    /// everything else in one JSON string.
    Events,
    /// The traces table: a row per span, a column per OTLP field, see
    /// [`crate::spans`].
    Traces,
    /// The metrics table: a row per data point, a column per OTLP field,
    /// see [`crate::points`].
    Metrics,
}

impl std::str::FromStr for Shape {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        Ok(match s {
            "otel" => Shape::Otel,
            "events" => Shape::Events,
            "traces" => Shape::Traces,
            "metrics" => Shape::Metrics,
            other => anyhow::bail!("unknown shape {other:?}: use otel, events, traces or metrics"),
        })
    }
}

impl std::fmt::Display for Shape {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Shape::Otel => "otel",
            Shape::Events => "events",
            Shape::Traces => "traces",
            Shape::Metrics => "metrics",
        })
    }
}

/// A kind of telemetry: what an OTLP endpoint takes, and what a table holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Signal {
    Logs,
    Traces,
    Metrics,
}

impl Signal {
    pub const ALL: [Signal; 3] = [Signal::Logs, Signal::Traces, Signal::Metrics];

    /// The OTLP/HTTP path and the gRPC method of its export requests.
    pub fn routes(self) -> (&'static str, &'static str) {
        match self {
            Signal::Logs => ("/v1/logs", "/opentelemetry.proto.collector.logs.v1.LogsService/Export"),
            Signal::Traces => ("/v1/traces", "/opentelemetry.proto.collector.trace.v1.TraceService/Export"),
            Signal::Metrics => ("/v1/metrics", "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export"),
        }
    }

    /// The kind an HTTP path or a gRPC method is for, and whether it is the
    /// gRPC method.
    pub fn of_path(path: &str) -> Option<(Signal, bool)> {
        Signal::ALL.into_iter().find_map(|signal| match signal.routes() {
            (http, _) if http == path => Some((signal, false)),
            (_, grpc) if grpc == path => Some((signal, true)),
            _ => None,
        })
    }

    /// The kind a workspace's table of the name holds.
    pub fn named(name: &str) -> Option<Signal> {
        Signal::ALL.into_iter().find(|signal| signal.table() == name)
    }

    /// The name of a workspace's table of the kind.
    pub fn table(self) -> &'static str {
        match self {
            Signal::Logs => "logs",
            Signal::Traces => "traces",
            Signal::Metrics => "metrics",
        }
    }

    /// The shape a table of the kind is made in when nothing says otherwise.
    pub fn shape(self) -> Shape {
        match self {
            Signal::Logs => Shape::Otel,
            Signal::Traces => Shape::Traces,
            Signal::Metrics => Shape::Metrics,
        }
    }
}

impl std::fmt::Display for Signal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.table())
    }
}

impl Shape {
    pub fn schema(self) -> SchemaRef {
        match self {
            Shape::Otel => logs_schema(),
            Shape::Events => crate::events::events_schema(),
            Shape::Traces => crate::spans::traces_schema(),
            Shape::Metrics => crate::points::metrics_schema(),
        }
    }

    /// Field ids of `timestamp` and `timestamp_ns`. The columns have the same
    /// names in every table.
    pub fn timestamp_field_ids(self) -> (i32, i32) {
        match self {
            Shape::Otel => (1, 2),
            Shape::Events => (crate::events::TIMESTAMP_FIELD_ID, crate::events::TIMESTAMP_NS_FIELD_ID),
            Shape::Traces => (crate::spans::TIMESTAMP_FIELD_ID, crate::spans::TIMESTAMP_NS_FIELD_ID),
            Shape::Metrics => (crate::points::TIMESTAMP_FIELD_ID, crate::points::TIMESTAMP_NS_FIELD_ID),
        }
    }

    /// The kind of telemetry the table's rows are.
    pub fn signal(self) -> Signal {
        match self {
            Shape::Otel | Shape::Events => Signal::Logs,
            Shape::Traces => Signal::Traces,
            Shape::Metrics => Signal::Metrics,
        }
    }

    /// The OTLP/HTTP path and the gRPC method whose requests hold the
    /// table's rows.
    pub fn routes(self) -> (&'static str, &'static str) {
        self.signal().routes()
    }

    /// Check the framing of one export request of the table's signal down
    /// to each row it will make, and count the rows and what they repeat
    /// ([`crate::room::too_large`]). Logs and traces are framed alike down
    /// to each record or span, so one count serves both.
    pub fn count(self, payload: &[u8]) -> crate::pb::PbResult<crate::room::Counted> {
        match self {
            Shape::Otel | Shape::Events | Shape::Traces => crate::otlp::count_records(payload),
            Shape::Metrics => crate::points::count_points(payload),
        }
    }

    /// The rows of [`Shape::count`].
    pub fn count_rows(self, payload: &[u8]) -> crate::pb::PbResult<u64> {
        self.count(payload).map(|counted| counted.rows)
    }

    /// The column the text indexes cover, and its field id.
    pub fn text_column(self) -> (&'static str, i32) {
        match self {
            Shape::Otel => (col::BODY, BODY_FIELD_ID),
            Shape::Events => (crate::events::col::RAW, crate::events::RAW_FIELD_ID),
            Shape::Traces => (crate::spans::col::SPAN_NAME, crate::spans::SPAN_NAME_FIELD_ID),
            Shape::Metrics => (crate::points::col::METRIC_NAME, crate::points::METRIC_NAME_FIELD_ID),
        }
    }

    /// The column whose values few rows share and rows are asked for by,
    /// and its field id: a span's trace. See [`crate::keys`].
    pub fn key_column(self) -> Option<(&'static str, i32)> {
        match self {
            Shape::Traces => Some((col::TRACE_ID, crate::spans::TRACE_ID_FIELD_ID)),
            Shape::Otel | Shape::Events | Shape::Metrics => None,
        }
    }
}

/// How a table's files are divided.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Partition {
    /// Not at all: a file holds whatever rows a worker had.
    #[default]
    None,
    /// By UTC day of `timestamp`, as siglake 0.5's events table is: no file
    /// holds rows of two days.
    Day,
}

impl std::str::FromStr for Partition {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> anyhow::Result<Self> {
        Ok(match s {
            "none" => Partition::None,
            "day" => Partition::Day,
            other => anyhow::bail!("unknown partitioning {other:?}: use none or day"),
        })
    }
}

impl std::fmt::Display for Partition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Partition::None => "none",
            Partition::Day => "day",
        })
    }
}

/// Nanoseconds in a UTC day.
pub const DAY_NS: i64 = 86_400_000_000_000;

/// The runs of rows that fall in one UTC day, as (first row, rows, days since
/// 1970-01-01), for timestamps in ascending order.
pub fn day_runs(ts_ns: &[i64]) -> Vec<(usize, usize, i32)> {
    let mut runs = Vec::new();
    let mut start = 0;
    while start < ts_ns.len() {
        let day = ts_ns[start].div_euclid(DAY_NS);
        let rows = ts_ns[start..].partition_point(|t| t.div_euclid(DAY_NS) == day);
        runs.push((start, rows, day as i32));
        start += rows;
    }
    runs
}

/// A day holds a batch's own rows when it holds at least one in this many of
/// them.
const OWN_DAY_SHARE: usize = 20;

/// Which rows of a batch are late: those of UTC days that each hold under a
/// twentieth of the batch, when other days hold the rest. `None` when no row
/// is, which is every batch whose rows fall in one day.
///
/// Late rows are written to a file of their own (see [`is_late`]). Rows
/// arrive nearly in the order of their times, and a file of them covers a
/// short span that a question about another time leaves out. A row that
/// arrives days after its time, or carries a time of 1970, would stretch the
/// span of the whole file to its own time and have the file read for every
/// time between.
pub fn late_rows(ts_ns: &[i64], min_ts_ns: i64, max_ts_ns: i64) -> Option<Vec<bool>> {
    if min_ts_ns.div_euclid(DAY_NS) == max_ts_ns.div_euclid(DAY_NS) {
        return None;
    }
    // A batch holds few days, and a row is mostly of the day of the row before.
    let mut days: Vec<(i64, usize)> = Vec::new();
    let mut last = 0usize;
    for &t in ts_ns {
        let day = t.div_euclid(DAY_NS);
        if days.get(last).is_none_or(|found| found.0 != day) {
            last = days.iter().position(|found| found.0 == day).unwrap_or_else(|| {
                days.push((day, 0));
                days.len() - 1
            });
        }
        days[last].1 += 1;
    }
    let own: Vec<i64> = days.iter().filter(|found| found.1 * OWN_DAY_SHARE >= ts_ns.len()).map(|found| found.0).collect();
    if own.is_empty() || own.len() == days.len() {
        return None;
    }
    let mut is_own = true;
    let mut day_before = own[0];
    Some(
        ts_ns
            .iter()
            .map(|t| {
                let day = t.div_euclid(DAY_NS);
                if day != day_before {
                    day_before = day;
                    is_own = own.contains(&day);
                }
                !is_own
            })
            .collect(),
    )
}

/// Whether a data file's name says it holds late rows ([`late_rows`]): the
/// files a worker or a merge names `late-...`. Late files are listed in
/// manifests of their own and merged with one another only.
pub fn is_late(path: &str) -> bool {
    path.rsplit('/').next().is_some_and(|name| name.starts_with("late-"))
}

/// How the name of a file of thin days begins ([`Lane::Thin`]).
pub const THIN_PREFIX: &str = "late-thin-";

/// How the name of a merged file ends that no merge takes again for the
/// number of its small row groups ([`is_full`]).
pub const FULL_SUFFIX: &str = "-full";

/// Whether a data file's name says that it has as many small row groups as a
/// merged file gets, whatever its rows and bytes are: a merge that made it
/// named it so ([`crate::merge::merge_within`]). Such files are listed in
/// manifests of their own, so that what no merge takes keeps no other file
/// out of one.
pub fn is_full(path: &str) -> bool {
    path.rsplit('/').next().and_then(|name| name.split('.').next()).is_some_and(|name| name.ends_with(FULL_SUFFIX))
}

/// Where a data file stands among the files of its table, by its name and
/// the times of its rows. The files of one lane are listed in manifests of
/// their own. Which are merged with which is the planner's
/// ([`crate::merge`]): where late rows are folded into their days, those
/// of one lane with one another only.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Lane {
    /// Rows that came on time.
    Own,
    /// Late rows of more days than one: what a worker writes of a batch
    /// whose late rows are of several days ([`late_rows`]), and what
    /// merges of such files make. Where late rows are folded into their
    /// days ([`crate::fold`]) these are the files written again.
    Mixed,
    /// Late rows of days that held too few of them for a file each, as a
    /// fold leaves them. They are not written again.
    Thin,
    /// Late rows of one UTC day, counted from 1970-01-01: a question about
    /// another day leaves the file out, and a table that keeps its rows
    /// for a time lets it go with its day.
    Day(i64),
}

/// The lane of a data file ([`Lane`]).
pub fn lane(path: &str, min_ts_ns: i64, max_ts_ns: i64) -> Lane {
    let name = path.rsplit('/').next().unwrap_or(path);
    if !name.starts_with("late-") {
        return Lane::Own;
    }
    if name.starts_with(THIN_PREFIX) {
        return Lane::Thin;
    }
    match (min_ts_ns.div_euclid(DAY_NS), max_ts_ns.div_euclid(DAY_NS)) {
        (first, last) if first == last => Lane::Day(first),
        _ => Lane::Mixed,
    }
}

/// How the name of a file merged from the files at `paths` begins: late
/// rows put together are late rows still and are named so, and those of
/// thin days stay what they are.
pub fn merged_prefix<'a>(paths: impl IntoIterator<Item = &'a str>) -> &'static str {
    let (mut any, mut late, mut thin) = (false, true, true);
    for path in paths {
        let name = path.rsplit('/').next().unwrap_or(path);
        any = true;
        late &= name.starts_with("late-");
        thin &= name.starts_with(THIN_PREFIX);
    }
    match (any, late, thin) {
        (true, true, true) => THIN_PREFIX,
        (true, true, false) => "late-",
        _ => "",
    }
}

/// The calendar date of a day counted from 1970-01-01, as `YYYY-MM-DD`: the
/// way Iceberg writes a day partition's value in a path.
pub fn date_of_day(days: i32) -> String {
    // Howard Hinnant's civil_from_days.
    let z = i64::from(days) + 719_468;
    let (era, day_of_era) = (z.div_euclid(146_097), z.rem_euclid(146_097));
    let year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 { shifted_month + 3 } else { shifted_month - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

/// Column names, in schema order.
pub mod col {
    pub const TIMESTAMP: &str = "timestamp";
    pub const TIMESTAMP_NS: &str = "timestamp_ns";
    pub const OBSERVED_TIMESTAMP_NS: &str = "observed_timestamp_ns";
    pub const TRACE_ID: &str = "trace_id";
    pub const SPAN_ID: &str = "span_id";
    pub const TRACE_FLAGS: &str = "trace_flags";
    pub const SEVERITY_TEXT: &str = "severity_text";
    pub const SEVERITY_NUMBER: &str = "severity_number";
    pub const SERVICE_NAME: &str = "service_name";
    pub const BODY: &str = "body";
    pub const RESOURCE_SCHEMA_URL: &str = "resource_schema_url";
    pub const RESOURCE_ATTRIBUTES: &str = "resource_attributes";
    pub const SCOPE_SCHEMA_URL: &str = "scope_schema_url";
    pub const SCOPE_NAME: &str = "scope_name";
    pub const SCOPE_VERSION: &str = "scope_version";
    pub const SCOPE_ATTRIBUTES: &str = "scope_attributes";
    pub const LOG_ATTRIBUTES: &str = "log_attributes";
    /// The maps of the attributes sent as whole numbers, decimals and
    /// booleans, beside each map of strings: a record's own, its
    /// resource's and its scope's.
    pub const LOG_ATTRIBUTES_TYPED: [&str; 3] = ["log_attributes_int", "log_attributes_double", "log_attributes_bool"];
    pub const RESOURCE_ATTRIBUTES_TYPED: [&str; 3] = ["resource_attributes_int", "resource_attributes_double", "resource_attributes_bool"];
    pub const SCOPE_ATTRIBUTES_TYPED: [&str; 3] = ["scope_attributes_int", "scope_attributes_double", "scope_attributes_bool"];
    pub const EVENT_NAME: &str = "event_name";
}

pub(crate) fn field(name: &str, dt: DataType, nullable: bool, id: i32) -> Field {
    Field::new(name, dt, nullable)
        .with_metadata(HashMap::from([(PARQUET_FIELD_ID.to_string(), id.to_string())]))
}

fn map_entries_field(key_id: i32, value_id: i32) -> Arc<Field> {
    Arc::new(Field::new(
        "key_value",
        DataType::Struct(Fields::from(vec![
            field("key", DataType::Utf8, false, key_id),
            field("value", DataType::Utf8, true, value_id),
        ])),
        false,
    ))
}

pub(crate) fn map_type(key_id: i32, value_id: i32) -> DataType {
    DataType::Map(map_entries_field(key_id, value_id), false)
}

/// Attribute values keep the types they were sent with: beside each map of
/// strings stand three maps, of the values sent under it as whole numbers,
/// as decimals and as booleans, named as the map with one of these endings
/// (`span_attributes_int` beside `span_attributes`). A string stays in the
/// map of strings, and an array, a list of keys and values or bytes as the
/// text it is written as there. So it is for a record's own attributes,
/// its resource's and its scope's, in every table of logs, spans and data
/// points; the attributes of a span's events and links and of a point's
/// exemplars are text.
pub const TYPED_ENDINGS: [&str; 3] = ["_int", "_double", "_bool"];

/// The map of strings that the map of typed values `name` stands beside,
/// when it is one: `resource_attributes` for `resource_attributes_int`.
pub fn typed_base(name: &str) -> Option<&str> {
    TYPED_ENDINGS.iter().find_map(|ending| name.strip_suffix(ending)).filter(|base| base.ends_with("_attributes"))
}

/// The three maps of typed values that stand beside the map `base`.
pub fn typed_names(base: &str) -> [String; 3] {
    TYPED_ENDINGS.map(|ending| format!("{base}{ending}"))
}

/// A map from strings to values of `value`.
pub(crate) fn typed_map_type(value: DataType, key_id: i32, value_id: i32) -> DataType {
    let entries = Fields::from(vec![field("key", DataType::Utf8, false, key_id), field("value", value, true, value_id)]);
    DataType::Map(Arc::new(Field::new("key_value", DataType::Struct(entries), false)), false)
}

/// The three maps of typed values named `names`, with the nine field ids
/// from `first`: each map's, its keys' and its values'. A row has none
/// (null) where nothing of that type was sent with it, and a file none of
/// whose rows has one leaves the column out: most rows are sent no number
/// and no boolean, and a column that says so row by row is paid for by
/// every row.
pub(crate) fn typed_fields(fields: &mut Vec<Field>, names: [&str; 3], first: i32) {
    for (i, (name, value)) in names.into_iter().zip([DataType::Int64, DataType::Float64, DataType::Boolean]).enumerate() {
        let id = first + 3 * i as i32;
        fields.push(field(name, typed_map_type(value, id + 1, id + 2), true, id));
    }
}

/// `batch` with every column `schema` has: a map of typed values its file
/// left out ([`typed_fields`]) is one no row has. For whoever puts the rows
/// of several files together.
pub fn with_typed(batch: &RecordBatch, schema: &Schema) -> anyhow::Result<RecordBatch> {
    if schema.fields().iter().all(|field| batch.schema().column_with_name(field.name()).is_some()) && batch.num_columns() == schema.fields().len() {
        return Ok(batch.clone());
    }
    let (mut fields, mut columns): (Vec<Arc<Field>>, Vec<ArrayRef>) = (Vec::new(), Vec::new());
    for field in schema.fields() {
        match batch.schema().column_with_name(field.name()) {
            Some((at, own)) => {
                fields.push(Arc::new(own.clone()));
                columns.push(batch.column(at).clone());
            }
            // A copy of the short attributes that a file did not make:
            // none of its rows has an entry in it, which the file's footer
            // tells from a copy ([`ShortFooter`]).
            None if short_base(field.name()).is_some() => {
                fields.push(field.clone());
                columns.push(no_entries(field, batch.num_rows())?);
            }
            None => {
                anyhow::ensure!(typed_base(field.name()).is_some(), "rows without their {} column", field.name());
                fields.push(field.clone());
                columns.push(arrow::array::new_null_array(field.data_type(), batch.num_rows()));
            }
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new_with_metadata(fields, batch.schema().metadata().clone())), columns)?)
}

/// A copy of a record's own attributes without the long ones.
///
/// A map of attributes is one column of a file, its values one after
/// another: to read the name of the model a span called is to read the
/// conversation the span carries beside it. So a file in which long values
/// are most of what such a map holds keeps a second map, named as the first
/// with [`SHORT_ENDING`], of the entries whose values are no longer than
/// [`LONG_VALUE`] bytes, and its footer says ([`SHORT_FOOTER_KEY`]), row
/// group by row group, under which keys a value was long and so is not in
/// the copy. A reader asked for a key that is not among them reads the
/// copy, and nothing of the long values.
///
/// The copy is the file's own business and no column of the table. Its
/// field ids ([`SHORT_FIELD_IDS`] above those of the map it copies) are
/// none that the table's schema has or will come to have, so whoever reads
/// the file by the table's schema passes over it as over a column that was
/// dropped. The map itself is written whole, as it always was: nothing
/// reads differently for the copy being there, and a file may be without
/// one.
pub const SHORT_ENDING: &str = "_short";

/// A value longer than this many bytes is a long one: the length up to
/// which an index lists the rows of an attribute's value.
pub const LONG_VALUE: usize = crate::index::ATTRIBUTE_VALUE_MAX;

/// What the field ids of a copy are above those of the map it copies.
pub const SHORT_FIELD_IDS: i32 = 1_000_000_000;

/// Strings that a resource or a scope says, or the keys of its numbers, and
/// that are more than this many bytes together, are counted in every row
/// under it where a request is measured ([`crate::room`]), though a batch and
/// its file keep them once: whoever reads the file has each row's own copy
/// of them. The names and labels of a pod are a kilobyte or two.
pub const REPEATED_BYTES: usize = 16 << 10;

/// The footer's entry that says which row groups have a copy and what is
/// not in it: see [`ShortFooter`].
pub const SHORT_FOOTER_KEY: &str = "siglake.short_attributes";

/// The most keys the long values of a file may be under for it to have a
/// copy: its footer names each.
pub const LONG_KEYS_MOST: usize = 64;

/// The name of the copy of the map `map`.
pub fn short_name(map: &str) -> String {
    format!("{map}{SHORT_ENDING}")
}

/// The map that the column `name` is the copy of, when it is one:
/// `span_attributes` for `span_attributes_short`.
pub fn short_base(name: &str) -> Option<&str> {
    name.strip_suffix(SHORT_ENDING).filter(|base| base.ends_with("_attributes"))
}

/// The map of a record's own attributes in a table of `shape`: the one a
/// file may keep a copy of.
pub fn own_attributes(shape: Shape) -> Option<&'static str> {
    match shape {
        Shape::Otel => Some(col::LOG_ATTRIBUTES),
        Shape::Traces => Some(crate::spans::col::SPAN_ATTRIBUTES),
        Shape::Metrics => Some(crate::points::col::POINT_ATTRIBUTES),
        Shape::Events => None,
    }
}

/// The field of the copy of the map of strings `map` is a field of: the
/// same map under the copy's name and ids.
pub fn short_field(map: &Field) -> Option<Field> {
    let id = |field: &Field| field.metadata().get(PARQUET_FIELD_ID)?.parse::<i32>().ok().filter(|id| *id < SHORT_FIELD_IDS);
    let DataType::Map(entries, _) = map.data_type() else { return None };
    let DataType::Struct(of) = entries.data_type() else { return None };
    let [key, value] = [of.first()?, of.get(1)?];
    Some(field(&short_name(map.name()), map_type(SHORT_FIELD_IDS + id(key)?, SHORT_FIELD_IDS + id(value)?), false, SHORT_FIELD_IDS + id(map)?))
}

/// A column of `rows` maps of the type of `field`, none with an entry.
pub(crate) fn no_entries(field: &Field, rows: usize) -> anyhow::Result<ArrayRef> {
    let DataType::Map(entries, sorted) = field.data_type() else { anyhow::bail!("{} is no map", field.name()) };
    let DataType::Struct(of) = entries.data_type() else { anyhow::bail!("{} is no map of entries", field.name()) };
    let none: Vec<ArrayRef> = of.iter().map(|part| arrow::array::new_empty_array(part.data_type())).collect();
    let entries_array = StructArray::try_new(of.clone(), none, None)?;
    Ok(Arc::new(MapArray::try_new(entries.clone(), OffsetBuffer::new_zeroed(rows), entries_array, None, *sorted)?))
}

/// The copy of `map`, a column of the field `of`: the field of the copy,
/// the copy, and the keys under which a value was long, in order. None
/// where no value is long, where the short entries are more than a quarter
/// of the map's bytes (a reader of the copy would be spared little, and the
/// file would hold much of the map twice), where the long values are under
/// more than [`LONG_KEYS_MOST`] keys, and for a map that is not of plain
/// strings.
pub fn short_copy(of: &Field, map: &MapArray) -> Option<(Field, MapArray, Vec<String>)> {
    if !any_long(map)? {
        return None;
    }
    let field = short_field(of)?;
    let (copy, long_keys) = short_entries(&field, map)?;
    Some((field, copy, long_keys))
}

/// Whether this process makes copies of short attributes and reads them.
/// It does unless it is told not to (`SIGLAKE_SHORT_ATTRIBUTES=off`), and
/// what that means is by what the process does:
///
/// - a writer gives a file no copy, whatever its records hold: the file is
///   what a writer that makes none writes;
/// - a merge gives a row group it writes again no copy, in a file that has
///   the copy's column too, never gives a file the column, and copies as
///   they are the row groups it copies, each with the copy it had
///   ([`crate::merge`]);
/// - a reader reads no copy: what is asked of a map is read from the map,
///   whatever the file has beside it.
pub fn short_copies_made() -> bool {
    static MADE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *MADE.get_or_init(|| !short_copies_off(std::env::var("SIGLAKE_SHORT_ATTRIBUTES").ok().as_deref()))
}

/// Whether what `SIGLAKE_SHORT_ATTRIBUTES` holds turns the copies off: the
/// word `off` as it is written here, in small letters, and no other, as
/// each switch of the environment takes one word. Unset, empty or anything
/// else (`OFF`, `0`, `false`), they are on.
pub(crate) fn short_copies_off(said: Option<&str>) -> bool {
    said.map(str::trim) == Some("off")
}

/// `map`, none of whose values is long, as a column of `field`, the
/// copy's own: the copy of such rows is all of their map, and this is the
/// map as it is held, under the copy's names, with nothing copied. None
/// for a map that is not of plain strings.
pub(crate) fn short_whole(field: &Field, map: &MapArray) -> Option<MapArray> {
    use arrow::array::AsArray;
    let (keys, values) = (map.keys().as_string_opt::<i32>()?, map.values().as_string_opt::<i32>()?);
    let DataType::Map(entries, sorted) = field.data_type() else { return None };
    let DataType::Struct(parts) = entries.data_type() else { return None };
    let held = StructArray::try_new(parts.clone(), vec![Arc::new(keys.clone()) as ArrayRef, Arc::new(values.clone()) as ArrayRef], None).ok()?;
    MapArray::try_new(entries.clone(), map.offsets().clone(), held, None, *sorted).ok()
}

/// Whether a value of `map` is long: None for a map that is not of plain
/// strings. Mostly none is, and a writer asks it of every file it writes,
/// so nothing but the lengths of the values is looked at, in one pass.
fn any_long(map: &MapArray) -> Option<bool> {
    use arrow::array::AsArray;
    let values = map.values().as_string_opt::<i32>()?;
    map.keys().as_string_opt::<i32>()?;
    let rows = map.value_offsets();
    let ends = &values.value_offsets()[rows[0] as usize..=rows[rows.len() - 1] as usize];
    let longest = ends.windows(2).map(|pair| pair[1] - pair[0]).max().unwrap_or(0);
    Some(longest as usize > LONG_VALUE)
}

/// The same, as a column of `field`, which is the copy's own.
pub fn short_entries(field: &Field, map: &MapArray) -> Option<(MapArray, Vec<String>)> {
    if !any_long(map)? {
        return None;
    }
    let held = Held::of(map)?;
    if !held.pays() {
        return None;
    }
    short_made(field, map, &held)
}

/// What a map of plain strings holds, counted: its long values, and the
/// bytes of its entries, keys and values, the short ones and all.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Held {
    pub long: usize,
    pub short_bytes: u64,
    pub all_bytes: u64,
}

impl Held {
    /// None for a map that is not of plain strings.
    pub fn of(map: &MapArray) -> Option<Held> {
        use arrow::array::AsArray;
        let (keys, values) = (map.keys().as_string_opt::<i32>()?, map.values().as_string_opt::<i32>()?);
        let rows = map.value_offsets();
        let (first, last) = (rows[0] as usize, rows[rows.len() - 1] as usize);
        let (key_ends, value_ends) = (keys.value_offsets(), values.value_offsets());
        // Mostly no value is long, and then where the entries begin and
        // end says what they hold.
        if !any_long(map)? {
            let all_bytes = (key_ends[last] - key_ends[first]) as u64 + (value_ends[last] - value_ends[first]) as u64;
            return Some(Held { long: 0, short_bytes: all_bytes, all_bytes });
        }
        let length = |ends: &[i32], entry: usize| (ends[entry + 1] - ends[entry]) as usize;
        let mut held = Held::default();
        for entry in first..last {
            let bytes = (length(key_ends, entry) + length(value_ends, entry)) as u64;
            held.all_bytes += bytes;
            match length(value_ends, entry) > LONG_VALUE {
                true => held.long += 1,
                false => held.short_bytes += bytes,
            }
        }
        Some(held)
    }

    /// Whether rows that hold this are to have a copy of their short
    /// entries: some value is long, and the short entries are at most a
    /// quarter of it all.
    pub fn pays(&self) -> bool {
        self.long > 0 && self.short_bytes.saturating_mul(4) <= self.all_bytes
    }

    pub fn and(&mut self, other: &Held) {
        self.long += other.long;
        self.short_bytes += other.short_bytes;
        self.all_bytes += other.all_bytes;
    }
}

/// The keys under which a value of `map` is long, put to `keys` until
/// they are more than [`LONG_KEYS_MOST`]: what [`short_made`] finds, for
/// whoever is not making the copy.
pub fn long_keys(map: &MapArray, keys: &mut std::collections::BTreeSet<String>) {
    use arrow::array::AsArray;
    let (Some(names), Some(values)) = (map.keys().as_string_opt::<i32>(), map.values().as_string_opt::<i32>()) else { return };
    let rows = map.value_offsets();
    let value_ends = values.value_offsets();
    for entry in rows[0] as usize..rows[rows.len() - 1] as usize {
        if (value_ends[entry + 1] - value_ends[entry]) as usize > LONG_VALUE && keys.len() <= LONG_KEYS_MOST && !keys.contains(names.value(entry)) {
            keys.insert(names.value(entry).to_string());
        }
    }
}

/// `batch` with the entries `of` gives each of its rows as the map of
/// strings `name`, for the tests of what is done with long attributes.
#[cfg(test)]
pub(crate) fn with_entries(batch: &RecordBatch, name: &str, of: impl Fn(usize) -> Vec<(&'static str, String)>) -> RecordBatch {
    use arrow::array::{ArrayBuilder, StringBuilder};
    let schema = batch.schema();
    let (at, field) = schema.column_with_name(name).expect("the map");
    let DataType::Map(entries, sorted) = field.data_type() else { unreachable!("a map") };
    let DataType::Struct(parts) = entries.data_type() else { unreachable!("of entries") };
    let (mut keys, mut values, mut ends) = (StringBuilder::new(), StringBuilder::new(), vec![0i32]);
    for row in 0..batch.num_rows() {
        for (key, value) in of(row) {
            keys.append_value(key);
            values.append_value(value);
        }
        ends.push(keys.len() as i32);
    }
    let held = StructArray::try_new(parts.clone(), vec![Arc::new(keys.finish()) as ArrayRef, Arc::new(values.finish()) as ArrayRef], None).unwrap();
    let map = MapArray::try_new(entries.clone(), OffsetBuffer::new(ScalarBuffer::from(ends)), held, None, *sorted).unwrap();
    let mut columns = batch.columns().to_vec();
    columns[at] = Arc::new(map);
    RecordBatch::try_new(schema, columns).unwrap()
}

/// Text of `len` letters that says nothing twice, as a long value is.
#[cfg(test)]
pub(crate) fn noise(seed: usize, len: usize) -> String {
    let mut x = (seed as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut text = String::with_capacity(len + 16);
    while text.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        text.push_str(&format!("{x:016x}"));
    }
    text.truncate(len);
    text
}

/// The entries of each row of the map of strings `name` of `rows`, and
/// those of them that are not long.
#[cfg(test)]
pub(crate) fn entries_of(rows: &RecordBatch, name: &str) -> (Vec<Vec<(String, String)>>, Vec<Vec<(String, String)>>) {
    use arrow::array::AsArray;
    let map = rows.column_by_name(name).expect("the map").as_map();
    let (keys, values) = (map.keys().as_string::<i32>(), map.values().as_string::<i32>());
    let all: Vec<Vec<(String, String)>> = map.value_offsets().windows(2).map(|row| (row[0] as usize..row[1] as usize).map(|entry| (keys.value(entry).to_string(), values.value(entry).to_string())).collect()).collect();
    let short = all.iter().map(|row| row.iter().filter(|(_, value)| value.len() <= LONG_VALUE).cloned().collect()).collect();
    (all, short)
}

/// The short entries of `map`, which holds `held`, as a column of `field`,
/// the copy's own, and the keys under which a value was long, in order:
/// whether or not such rows are to have a copy ([`Held::pays`]), which a
/// merge says of all the rows of a row group and not of some. None where
/// the long values are under more than [`LONG_KEYS_MOST`] keys.
pub fn short_made(field: &Field, map: &MapArray, held: &Held) -> Option<(MapArray, Vec<String>)> {
    use arrow::array::{Array, AsArray};
    let (keys, values) = (map.keys().as_string_opt::<i32>()?, map.values().as_string_opt::<i32>()?);
    let rows = map.value_offsets();
    let (first, last) = (rows[0] as usize, rows[rows.len() - 1] as usize);
    let value_ends = values.value_offsets();
    let length = |ends: &[i32], entry: usize| (ends[entry + 1] - ends[entry]) as usize;
    let (long, short_bytes) = (held.long, held.short_bytes);
    let mut long_keys: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    let mut offsets: Vec<i32> = Vec::with_capacity(rows.len());
    offsets.push(0);
    let entries = last - first - long;
    let mut short_keys = arrow::array::StringBuilder::with_capacity(entries, short_bytes as usize);
    let mut short_values = arrow::array::StringBuilder::with_capacity(entries, short_bytes as usize);
    let mut kept = 0i32;
    for row in rows.windows(2) {
        for entry in row[0] as usize..row[1] as usize {
            if length(value_ends, entry) > LONG_VALUE {
                long_keys.insert(keys.value(entry));
                if long_keys.len() > LONG_KEYS_MOST {
                    return None;
                }
                continue;
            }
            short_keys.append_value(keys.value(entry));
            match values.is_null(entry) {
                true => short_values.append_null(),
                false => short_values.append_value(values.value(entry)),
            }
            kept += 1;
        }
        offsets.push(kept);
    }
    let DataType::Map(entries, sorted) = field.data_type() else { return None };
    let DataType::Struct(parts) = entries.data_type() else { return None };
    let entries_array = StructArray::try_new(parts.clone(), vec![Arc::new(short_keys.finish()) as ArrayRef, Arc::new(short_values.finish()) as ArrayRef], None).ok()?;
    let copy = MapArray::try_new(entries.clone(), OffsetBuffer::new(ScalarBuffer::from(offsets)), entries_array, None, *sorted).ok()?;
    Some((copy, long_keys.into_iter().map(str::to_string).collect()))
}

/// What a file's footer says of its copies of short attributes
/// ([`SHORT_FOOTER_KEY`]), as JSON: for each map that has a copy, what
/// [`ShortCopy`] holds. A file that has a copy and says nothing of it, or
/// says it of another number of row groups than it has, is read as a file
/// without one.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct ShortFooter {
    pub maps: std::collections::BTreeMap<String, ShortCopy>,
}

/// What a file says of the copy of one map.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ShortCopy {
    /// The keys under which a value of the file is long.
    pub long_keys: Vec<String>,
    /// For each of the file's row groups in order: under which of
    /// `long_keys`, by their places, the row group has a long value, which
    /// are the keys its copy does not hold all the values of. Null for a
    /// row group whose rows have no copy: the copy's column is there
    /// without an entry.
    pub row_groups: Vec<Option<Vec<u32>>>,
}

impl ShortCopy {
    /// Whether the copy of row group `group` holds every value its rows
    /// have under each of `keys`: all that is asked of them is then
    /// answered from the copy.
    pub fn holds<'a>(&self, group: usize, keys: impl IntoIterator<Item = &'a str>) -> bool {
        let Some(Some(long)) = self.row_groups.get(group) else { return false };
        keys.into_iter().all(|key| !long.iter().any(|at| self.long_keys.get(*at as usize).is_some_and(|long| long == key)))
    }
}

impl ShortFooter {
    pub fn json(&self) -> String {
        serde_json::to_string(self).expect("lists of strings are JSON")
    }

    /// What `text` says, for a file of `groups` row groups whose columns
    /// `has` tells: nothing of a map whose copy the file is without, or
    /// that is said of another number of row groups.
    pub fn read(text: &str, groups: usize, has: impl Fn(&str) -> bool) -> Option<ShortFooter> {
        let mut said: ShortFooter = serde_json::from_str(text).ok()?;
        said.maps.retain(|map, of| {
            let known = |long: &Vec<u32>| long.iter().all(|at| (*at as usize) < of.long_keys.len());
            of.row_groups.len() == groups && has(&short_name(map)) && of.row_groups.iter().any(Option::is_some) && of.row_groups.iter().flatten().all(known)
        });
        (!said.maps.is_empty()).then_some(said)
    }
}

/// The keys of a template under which values of one type were sent, with
/// the values.
#[derive(Clone)]
pub struct Keyed<T> {
    key_data: Vec<u8>,
    key_ends: Vec<i32>,
    vals: Vec<T>,
}

impl<T> Default for Keyed<T> {
    fn default() -> Self {
        Keyed { key_data: Vec::new(), key_ends: Vec::new(), vals: Vec::new() }
    }
}

impl<T: Copy> Keyed<T> {
    fn clear(&mut self) {
        self.key_data.clear();
        self.key_ends.clear();
        self.vals.clear();
    }

    pub fn len(&self) -> usize {
        self.vals.len()
    }

    pub fn is_empty(&self) -> bool {
        self.vals.is_empty()
    }

    fn push(&mut self, key: &[u8], value: T) {
        if valid_utf8(key) {
            self.key_data.extend_from_slice(key);
        } else {
            self.key_data.extend_from_slice(mended_utf8(key).as_bytes());
        }
        self.key_ends.push(self.key_data.len() as i32);
        self.vals.push(value);
    }
}

/// The keys of a map as strings, whether its column has them as they are
/// or keeps each once (a dictionary).
pub fn map_keys(map: &MapArray) -> StringArray {
    use arrow::array::AsArray;
    arrow::compute::cast(map.keys(), &DataType::Utf8).expect("the keys of a map are strings").as_string::<i32>().clone()
}

/// The entries of a template that were sent as whole numbers, decimals and
/// booleans: those of the three maps beside the map of strings.
#[derive(Default, Clone)]
pub struct TypedEntries {
    pub ints: Keyed<i64>,
    pub doubles: Keyed<f64>,
    pub bools: Keyed<bool>,
}

/// A value an attribute map of its own type holds.
pub trait Kept: Copy {
    fn array(values: Vec<Self>) -> ArrayRef;
}

impl Kept for i64 {
    fn array(values: Vec<Self>) -> ArrayRef {
        Arc::new(arrow::array::Int64Array::from(values))
    }
}

impl Kept for f64 {
    fn array(values: Vec<Self>) -> ArrayRef {
        Arc::new(arrow::array::Float64Array::from(values))
    }
}

impl Kept for bool {
    fn array(values: Vec<Self>) -> ArrayRef {
        Arc::new(arrow::array::BooleanArray::from(values))
    }
}

/// A map column from strings to values of one type: the attributes of a
/// row that were sent as that type. Its keys are kept once each, and an
/// entry holds the number of its key among them: the keys are the names of
/// attributes, a few names over and over, and neither the row that repeats
/// one nor the file's writer looks at its letters again. The keys of the
/// finished column are a dictionary.
pub struct KeyedCol<T> {
    /// The rows before the first that has an entry: those are only
    /// counted, and a column no row gave an entry is never made.
    leading: usize,
    offsets: Vec<i32>,
    keys: Interned,
    key_numbers: Vec<i32>,
    vals: Vec<T>,
    /// The numbers of the keys of the template the last row was given, and
    /// the template's stamp: a template comes row after row.
    current: Vec<i32>,
    stamp: u64,
    /// The bytes of its keys, and what rows repeat of long ones
    /// ([`REPEATED_BYTES`]).
    current_bytes: usize,
    repeated: usize,
}

impl<T: Kept> Default for KeyedCol<T> {
    fn default() -> Self {
        KeyedCol { leading: 0, offsets: vec![0], keys: Interned::default(), key_numbers: Vec::new(), vals: Vec::new(), current: Vec::new(), stamp: 0, current_bytes: 0, repeated: 0 }
    }
}

impl<T: Kept> KeyedCol<T> {
    #[inline]
    pub fn push(&mut self, key: &[u8], value: T) {
        let number = if valid_utf8(key) { self.keys.number(key) } else { self.keys.number(mended_utf8(key).as_bytes()) };
        self.key_numbers.push(number);
        self.vals.push(value);
    }

    /// Close the current row. Entries pushed since the last call belong to it.
    #[inline]
    pub fn end_row(&mut self) {
        if self.key_numbers.is_empty() {
            self.leading += 1;
        } else {
            self.offsets.push(self.vals.len() as i32);
        }
    }

    /// Append one row holding exactly these entries of the template with
    /// `stamp` ([`MapTemplate::stamp`]): its keys are numbered when it is
    /// first given, and a row that repeats it costs a number and a value
    /// for each entry.
    #[inline]
    pub(crate) fn push_template(&mut self, entries: &Keyed<T>, stamp: u64) {
        if !entries.vals.is_empty() {
            if stamp != self.stamp || self.current.len() != entries.vals.len() {
                self.current.clear();
                let mut start = 0usize;
                for &end in &entries.key_ends {
                    self.current.push(self.keys.number(&entries.key_data[start..end as usize]));
                    start = end as usize;
                }
                (self.stamp, self.current_bytes) = (stamp, start);
            }
            if self.current_bytes > REPEATED_BYTES {
                self.repeated += self.current_bytes;
            }
            self.key_numbers.extend_from_slice(&self.current);
            self.vals.extend_from_slice(&entries.vals);
        }
        self.end_row();
    }

    /// Close rows until there are `rows`: rows added to a batch without a
    /// word of this map hold nothing in it.
    pub(crate) fn rows_to(&mut self, rows: usize) {
        if self.key_numbers.is_empty() {
            self.leading = self.leading.max(rows);
        }
        while self.leading + self.offsets.len() <= rows {
            self.end_row();
        }
    }

    /// Bytes of its keys, and twelve for each entry, of which its offsets
    /// count one.
    pub(crate) fn bytes(&self) -> usize {
        self.keys.strings.data_len() + 12 * self.vals.len()
    }

    /// What it counts for beside its bytes where a request is measured: its
    /// entries, and what rows repeat of long keys ([`REPEATED_BYTES`]).
    pub(crate) fn beside(&self) -> usize {
        crate::room::ENTRY_BESIDE * self.vals.len() + self.repeated
    }

    /// The finished column, its entries as `entries` says but for the keys,
    /// which are a dictionary of strings. None where no row was given an
    /// entry: the batch is without the column.
    pub(crate) fn finish(&mut self, entries: &Arc<Field>) -> Option<MapArray> {
        let leading = std::mem::take(&mut self.leading);
        if self.key_numbers.is_empty() {
            return None;
        }
        let held = std::mem::replace(&mut self.offsets, vec![0]);
        self.offsets.reserve(held.len() + held.len() / 8);
        let offsets = match leading {
            0 => held,
            _ => {
                let mut offsets = vec![0i32; leading + held.len()];
                offsets[leading..].copy_from_slice(&held);
                offsets
            }
        };
        let DataType::Struct(fields) = entries.data_type() else { unreachable!("map entries are a struct") };
        // SAFETY: offsets start at 0 and are entry counts, which do not
        // go down.
        let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)) };
        let hint = self.vals.len() + self.vals.len() / 8;
        let numbers = Int32Array::from(std::mem::replace(&mut self.key_numbers, Vec::with_capacity(hint)));
        let keys: ArrayRef = Arc::new(DictionaryArray::<arrow::datatypes::Int32Type>::new(numbers, Arc::new(self.keys.finish())));
        // The numbers were of this batch's keys.
        self.current.clear();
        (self.stamp, self.repeated) = (0, 0);
        let vals = T::array(std::mem::replace(&mut self.vals, Vec::with_capacity(hint)));
        let fields: Fields = [Arc::new(fields[0].as_ref().clone().with_data_type(keys.data_type().clone())), fields[1].clone()].into_iter().collect();
        let entries = Arc::new(entries.as_ref().clone().with_data_type(DataType::Struct(fields.clone())));
        Some(MapArray::new(entries, offsets, StructArray::new(fields, vec![keys, vals], None), None, false))
    }
}

/// The logs table schema. Field ids 1..=24, including map keys and values,
/// and 25..=51 the maps of typed attribute values ([`TYPED_ENDINGS`]): a
/// record's own, its resource's and its scope's.
pub fn logs_schema() -> SchemaRef {
    use col::*;
    let mut fields = vec![
        field(TIMESTAMP, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false, 1),
        field(TIMESTAMP_NS, DataType::Int64, false, 2),
        field(OBSERVED_TIMESTAMP_NS, DataType::Int64, false, 3),
        field(TRACE_ID, DataType::FixedSizeBinary(16), true, 4),
        field(SPAN_ID, DataType::FixedSizeBinary(8), true, 5),
        field(TRACE_FLAGS, DataType::Int32, false, 6),
        field(SEVERITY_TEXT, DataType::Utf8, false, 7),
        field(SEVERITY_NUMBER, DataType::Int32, false, 8),
        field(SERVICE_NAME, DataType::Utf8, false, 9),
        field(BODY, DataType::Utf8, false, BODY_FIELD_ID),
        field(RESOURCE_SCHEMA_URL, DataType::Utf8, false, 11),
        field(RESOURCE_ATTRIBUTES, map_type(13, 14), false, 12),
        field(SCOPE_SCHEMA_URL, DataType::Utf8, false, 15),
        field(SCOPE_NAME, DataType::Utf8, false, 16),
        field(SCOPE_VERSION, DataType::Utf8, false, 17),
        field(SCOPE_ATTRIBUTES, map_type(19, 20), false, 18),
        field(LOG_ATTRIBUTES, map_type(22, 23), false, 21),
        field(EVENT_NAME, DataType::Utf8, false, 24),
    ];
    typed_fields(&mut fields, LOG_ATTRIBUTES_TYPED, 25);
    typed_fields(&mut fields, RESOURCE_ATTRIBUTES_TYPED, 34);
    typed_fields(&mut fields, SCOPE_ATTRIBUTES_TYPED, 43);
    Arc::new(Schema::new(fields))
}

/// The text of bytes from the wire that are not UTF-8, the bad bytes
/// replaced, and the mending counted.
#[cold]
#[inline(never)]
pub(crate) fn mended_utf8(s: &[u8]) -> String {
    crate::repairs::note(crate::repairs::Repair::Text);
    String::from_utf8_lossy(s).into_owned()
}

/// Whether bytes from the wire are valid UTF-8. Most strings there are short
/// and plain ASCII, which is seen without a call.
#[inline]
pub(crate) fn valid_utf8(s: &[u8]) -> bool {
    if s.len() < 64 {
        s.is_ascii() || std::str::from_utf8(s).is_ok()
    } else {
        simdutf8::basic::from_utf8(s).is_ok()
    }
}

/// A string column: one contiguous value buffer plus end offsets.
pub struct StrCol {
    offsets: Vec<i32>,
    data: Vec<u8>,
    /// Room for the next batch, as the last one took: values and bytes.
    /// [`StrCol::finish`] notes it and the first value put afterwards takes
    /// it ([`StrCol::room`]). Taken at `finish` it would be held by a
    /// worker through its whole flush, a second batch's buffers beside the
    /// batch being written, for rows it decodes only when the flush is over.
    aside: (usize, usize),
}

impl Default for StrCol {
    fn default() -> Self {
        StrCol { offsets: vec![0], data: Vec::new(), aside: (0, 0) }
    }
}

impl StrCol {
    #[inline]
    pub fn len(&self) -> usize {
        self.offsets.len() - 1
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn data_len(&self) -> usize {
        self.data.len()
    }

    /// Append bytes the caller already knows are valid UTF-8.
    #[inline]
    pub fn push_valid(&mut self, s: &[u8]) {
        if self.offsets.len() == self.offsets.capacity() {
            self.room();
        }
        self.data.extend_from_slice(s);
        self.offsets.push(self.data.len() as i32);
    }

    /// What a full buffer of offsets does. After `finish` it holds the one
    /// offset it begins with and no more, so the first value of a batch
    /// comes here and takes the room set aside for the batch; at any other
    /// time the buffer grows as a `Vec` grows.
    #[cold]
    #[inline(never)]
    fn room(&mut self) {
        let (values, bytes) = std::mem::take(&mut self.aside);
        self.offsets.reserve(values.max(1));
        self.data.reserve(bytes);
    }

    /// Take the room set aside, for whoever writes the buffers themselves.
    #[inline]
    fn ready(&mut self) {
        if self.aside != (0, 0) {
            self.room();
        }
    }

    /// Append bytes from the wire, replacing invalid UTF-8 sequences.
    #[inline]
    pub fn push(&mut self, s: &[u8]) {
        if valid_utf8(s) {
            self.push_valid(s);
        } else {
            self.push_valid(mended_utf8(s).as_bytes());
        }
    }

    /// The value buffer, for writers that format a value in place. Every call
    /// must be paired with [`StrCol::commit`], and the bytes written must be
    /// valid UTF-8.
    #[inline]
    pub fn buf(&mut self) -> &mut Vec<u8> {
        &mut self.data
    }

    #[inline]
    pub fn commit(&mut self) {
        if self.offsets.len() == self.offsets.capacity() {
            self.room();
        }
        self.offsets.push(self.data.len() as i32);
    }

    pub(crate) fn finish(&mut self) -> StringArray {
        self.finish_nullable(None)
    }

    /// The column as an array whose rows are null where `nulls` says so.
    pub(crate) fn finish_nullable(&mut self, nulls: Option<NullBuffer>) -> StringArray {
        let rows = self.len();
        let bytes = self.data.len();
        // No decoder fills one so far ([`crate::room`]). Were one to, the
        // offsets would have wrapped, and what reads the array would read
        // memory that is not its own.
        assert!(bytes <= crate::room::COLUMN_BYTES, "a column of {bytes} bytes of strings, which is more than its offsets can count");
        // One offset and room for no other: the next value put finds the
        // buffer full ([`StrCol::room`]).
        let offsets = std::mem::replace(&mut self.offsets, Vec::from([0]));
        let data = std::mem::take(&mut self.data);
        // The next batch usually looks like this one: it is sized for it up
        // front, so that the buffers do not grow by doubling, when its
        // first value comes and not now.
        self.aside = (rows + rows / 8, bytes + bytes / 8);
        // SAFETY: offsets start at 0 and only ever grow by the length of an
        // appended value, and every value was validated (or written as valid
        // UTF-8) when it was appended.
        unsafe {
            StringArray::new_unchecked(
                OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)),
                Buffer::from_vec(data),
                nulls,
            )
        }
    }
}

/// A pre-rendered set of map entries that repeats for many rows: the resource
/// attributes of a `ResourceLogs`, or the scope attributes of a `ScopeLogs`.
pub struct MapTemplate {
    key_data: Vec<u8>,
    key_ends: Vec<i32>,
    val: StrCol,
    /// The entries sent as numbers and booleans: none of them is among the
    /// keys and values above.
    typed: TypedEntries,
    /// A number no other template has, nor this one once its entries change.
    stamp: u64,
    /// Whether it is kept as it is to be given again ([`MapTemplate::keep`]):
    /// a map column then knows it again by its stamp.
    kept: bool,
}

impl Default for MapTemplate {
    fn default() -> Self {
        MapTemplate { key_data: Vec::new(), key_ends: Vec::new(), val: StrCol::default(), typed: TypedEntries::default(), stamp: next_stamp(), kept: false }
    }
}

/// A number for a template's entries as they stand: none is given twice.
fn next_stamp() -> u64 {
    static THREADS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    thread_local! {
        static NEXT: std::cell::Cell<u64> = std::cell::Cell::new(THREADS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) << 40);
    }
    NEXT.with(|next| {
        let stamp = next.get() + 1;
        next.set(stamp);
        stamp
    })
}

impl MapTemplate {
    pub fn clear(&mut self) {
        self.key_data.clear();
        self.key_ends.clear();
        self.val.offsets.truncate(1);
        self.val.data.clear();
        self.typed.ints.clear();
        self.typed.doubles.clear();
        self.typed.bools.clear();
        self.stamp = next_stamp();
    }

    /// Its entries that were sent as strings, or are written as text.
    pub fn len(&self) -> usize {
        self.key_ends.len()
    }

    /// Its entries that were sent as numbers and booleans.
    pub fn stamp(&self) -> u64 {
        self.stamp
    }

    pub fn typed(&self) -> &TypedEntries {
        &self.typed
    }

    /// An entry sent as a whole number.
    pub fn push_int(&mut self, key: &[u8], value: i64) {
        self.typed.ints.push(key, value);
        self.stamp = next_stamp();
    }

    /// An entry sent as a decimal.
    pub fn push_double(&mut self, key: &[u8], value: f64) {
        self.typed.doubles.push(key, value);
        self.stamp = next_stamp();
    }

    /// An entry sent as a boolean.
    pub fn push_bool(&mut self, key: &[u8], value: bool) {
        self.typed.bools.push(key, value);
        self.stamp = next_stamp();
    }

    pub fn is_empty(&self) -> bool {
        self.key_ends.is_empty()
    }

    pub fn push_key(&mut self, key: &[u8]) {
        if valid_utf8(key) {
            self.key_data.extend_from_slice(key);
        } else {
            self.key_data.extend_from_slice(mended_utf8(key).as_bytes());
        }
        self.key_ends.push(self.key_data.len() as i32);
        self.stamp = next_stamp();
    }

    /// The value column of the entry whose key was just pushed.
    pub fn values(&mut self) -> &mut StrCol {
        &mut self.val
    }

    /// The value of the entry with this key, if present.
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        self.place(key).map(|place| self.value(place))
    }

    /// Which entry has this key, if one has.
    pub(crate) fn place(&self, key: &[u8]) -> Option<usize> {
        let mut start = 0usize;
        for (i, &end) in self.key_ends.iter().enumerate() {
            if &self.key_data[start..end as usize] == key {
                return Some(i);
            }
            start = end as usize;
        }
        None
    }

    /// The value of the entry at `place`.
    #[inline]
    pub(crate) fn value(&self, place: usize) -> &[u8] {
        &self.val.data[self.val.offsets[place] as usize..self.val.offsets[place + 1] as usize]
    }

    /// A copy to keep and to give again as it is. It has a stamp of its
    /// own, which stays, since its entries are not changed again.
    pub(crate) fn keep(&self) -> MapTemplate {
        MapTemplate {
            key_data: self.key_data.clone(),
            key_ends: self.key_ends.clone(),
            val: StrCol { offsets: self.val.offsets.clone(), data: self.val.data.clone(), aside: (0, 0) },
            typed: self.typed.clone(),
            stamp: next_stamp(),
            kept: true,
        }
    }
}

/// The beginning of the name of a column that says where the rows of a map
/// column came from ([`MapCol::note_sources`]): a column of a batch on its
/// way to a file, and none of the table.
pub const SOURCE_PREFIX: &str = "__source.";

/// The name of the column that says where the rows of `map` came from.
pub fn source_column(map: &str) -> String {
    format!("{SOURCE_PREFIX}{map}")
}

/// `schema` and `columns` with the sources of maps after them, where they
/// were noted. A map whose sources are noted keeps each of its strings
/// once, and its field says so. `columns` are those of the schema but the
/// `absent`: the maps of typed values no row was given an entry of.
pub(crate) fn with_sources(schema: SchemaRef, mut columns: Vec<ArrayRef>, sources: [(&str, Option<UInt32Array>); 2], absent: &[&str]) -> (SchemaRef, Vec<ArrayRef>) {
    // The maps of typed values keep each key once, whoever notes sources.
    if absent.is_empty() && sources.iter().all(|(_, noted)| noted.is_none()) && schema.fields().iter().zip(&columns).all(|(field, column)| field.data_type() == column.data_type()) {
        return (schema, columns);
    }
    let mut fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .filter(|field| !absent.contains(&field.name().as_str()))
        .zip(&columns)
        .map(|(field, column)| if field.data_type() == column.data_type() { field.clone() } else { Arc::new(field.as_ref().clone().with_data_type(column.data_type().clone())) })
        .collect();
    for (map, noted) in sources {
        if let Some(noted) = noted {
            fields.push(Arc::new(Field::new(source_column(map), DataType::UInt32, false)));
            columns.push(Arc::new(noted));
        }
    }
    (Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())), columns)
}

/// Strings kept once each, in the order they were first met: the values of
/// a dictionary.
#[derive(Default)]
struct Interned {
    strings: StrCol,
    by_hash: ahash::AHashMap<u64, u32>,
    /// For each string, the one met before it with the same hash.
    earlier: Vec<u32>,
}

impl Interned {
    const NONE: u32 = u32::MAX;

    /// The string with `number`.
    #[inline]
    fn get(&self, number: i32) -> &[u8] {
        &self.strings.data[self.strings.offsets[number as usize] as usize..self.strings.offsets[number as usize + 1] as usize]
    }

    /// The number of `s`, which is valid UTF-8, among the strings.
    fn number(&mut self, s: &[u8]) -> i32 {
        let hash = crate::keys::seeded_hash(0x517c_c1b7_2722_0a95, s);
        let mut at = self.by_hash.get(&hash).copied().unwrap_or(Self::NONE);
        while at != Self::NONE {
            let (start, end) = (self.strings.offsets[at as usize] as usize, self.strings.offsets[at as usize + 1] as usize);
            if self.strings.data[start..end] == *s {
                return at as i32;
            }
            at = self.earlier[at as usize];
        }
        let number = self.strings.len() as u32;
        self.strings.push_valid(s);
        self.earlier.push(self.by_hash.insert(hash, number).unwrap_or(Self::NONE));
        number as i32
    }

    fn finish(&mut self) -> StringArray {
        self.by_hash.clear();
        self.earlier.clear();
        self.strings.finish()
    }
}

/// A string that a request says once for the rows under it, as a decoder holds
/// it while it reads them: a column knows it again by its stamp.
#[derive(Default)]
pub struct Saying {
    text: Vec<u8>,
    stamp: u64,
}

impl Saying {
    /// It is `s` from here on, mended where it is not UTF-8.
    pub fn set(&mut self, s: &[u8]) {
        if self.stamp != 0 && self.text == s {
            return;
        }
        crate::otlp::set_utf8(&mut self.text, s);
        self.stamp = next_stamp();
    }
}

/// A column of strings that a request says once for many rows: the name of
/// its service, what its scope is called, a metric's unit. Each is kept once
/// where the rows' sources are noted ([`MapCol::note_sources`]), and a row is
/// its number: no row copies it, nor is one copied again when the rows are
/// put in order and written. The finished column is a dictionary then.
#[derive(Default)]
pub struct SaidCol {
    own: StrCol,
    kept: Option<KeptOnce>,
}

#[derive(Default)]
struct KeptOnce {
    strings: Interned,
    numbers: Vec<i32>,
    /// Room for the next batch's numbers ([`StrCol::aside`]).
    aside: usize,
    /// The bytes of the last row's string where it is long
    /// ([`REPEATED_BYTES`]), and what all the rows have of such.
    long: usize,
    repeated: usize,
    /// The stamp of the last row's string, if it was said ([`Saying`]).
    stamp: u64,
}

impl SaidCol {
    /// Keep each string once from here on. Called before any row is put.
    pub(crate) fn keep_once(&mut self) {
        debug_assert!(self.own.is_empty());
        self.kept.get_or_insert_with(KeptOnce::default);
    }

    /// Append what is said of the row.
    #[inline]
    pub fn say(&mut self, said: &Saying) {
        let Some(kept) = &mut self.kept else { return self.own.push_valid(&said.text) };
        let number = match kept.numbers.last() {
            Some(&last) if kept.stamp == said.stamp => last,
            _ => kept.other(&said.text, said.stamp),
        };
        kept.repeated += kept.long;
        kept.numbers.push(number);
    }

    /// Append bytes the caller already knows are valid UTF-8.
    #[inline]
    pub fn push_valid(&mut self, s: &[u8]) {
        let Some(kept) = &mut self.kept else { return self.own.push_valid(s) };
        let number = match kept.numbers.last() {
            Some(&last) if kept.strings.get(last) == s => last,
            _ => kept.other(s, 0),
        };
        kept.repeated += kept.long;
        kept.numbers.push(number);
    }

    /// Append bytes from the wire, replacing invalid UTF-8 sequences.
    pub fn push(&mut self, s: &[u8]) {
        match valid_utf8(s) {
            true => self.push_valid(s),
            false => self.push_valid(mended_utf8(s).as_bytes()),
        }
    }

    /// The bytes of its strings, each as often as it is held.
    pub fn data_len(&self) -> usize {
        self.own.data_len() + self.kept.as_ref().map_or(0, |kept| kept.strings.strings.data_len())
    }

    /// What its rows repeat of long strings that are kept once
    /// ([`MapCol::beside`]).
    pub(crate) fn beside(&self) -> usize {
        self.kept.as_ref().map_or(0, |kept| kept.repeated)
    }

    pub(crate) fn finish(&mut self) -> ArrayRef {
        let Some(kept) = &mut self.kept else { return Arc::new(self.own.finish()) };
        let numbers = std::mem::take(&mut kept.numbers);
        kept.aside = numbers.len() + numbers.len() / 8;
        (kept.long, kept.repeated, kept.stamp) = (0, 0, 0);
        Arc::new(DictionaryArray::<arrow::datatypes::Int32Type>::new(Int32Array::from(numbers), Arc::new(kept.strings.finish())))
    }
}

impl KeptOnce {
    /// The number of a string that may be another than the last row's.
    #[inline(never)]
    fn other(&mut self, s: &[u8], stamp: u64) -> i32 {
        self.stamp = stamp;
        self.numbers.reserve(std::mem::take(&mut self.aside));
        self.long = if s.len() > REPEATED_BYTES { s.len() } else { 0 };
        self.strings.number(s)
    }
}

/// The strings of a column, or of the keys or the values of a map: one for
/// each row, or strings kept apart and for each row the number of its own
/// among them ([`SaidCol`]).
#[derive(Clone, Copy)]
pub struct Texts<'a> {
    pub strings: &'a StringArray,
    pub numbers: Option<&'a Int32Array>,
}

impl<'a> Texts<'a> {
    /// Those of `array`, if it is one of strings.
    pub fn of(array: &'a ArrayRef) -> Option<Texts<'a>> {
        match array.as_dictionary_opt::<arrow::datatypes::Int32Type>() {
            Some(kept) => Some(Texts { strings: kept.values().as_string_opt::<i32>()?, numbers: Some(kept.keys()) }),
            None => Some(Texts::own(array.as_string_opt::<i32>()?)),
        }
    }

    pub fn own(strings: &'a StringArray) -> Texts<'a> {
        Texts { strings, numbers: None }
    }

    /// Those of the column of `batch` that is so called.
    pub fn named(batch: &'a RecordBatch, name: &str) -> anyhow::Result<Texts<'a>> {
        use anyhow::Context;
        let column = batch.column_by_name(name).with_context(|| format!("{name} column"))?;
        Texts::of(column).with_context(|| format!("the {name} column is not of strings"))
    }

    /// The string of a row that has one.
    #[inline]
    pub fn value(&self, row: usize) -> &'a str {
        self.strings.value(self.numbers.map_or(row, |numbers| numbers.value(row) as usize))
    }

    #[inline]
    pub fn get(&self, row: usize) -> Option<&'a str> {
        let is = self.numbers.map_or_else(|| self.strings.is_valid(row), |numbers| numbers.is_valid(row));
        is.then(|| self.value(row))
    }

    /// Those of all the rows. One that is kept once is the same string for
    /// each, which [`same`] tells without reading it.
    pub fn iter(self) -> impl Iterator<Item = Option<&'a str>> {
        (0..self.numbers.map_or(self.strings.len(), |numbers| numbers.len())).map(move |row| self.get(row))
    }
}

/// Whether two strings are alike, at once where they are one in memory.
#[inline]
pub fn same(one: &str, other: &str) -> bool {
    std::ptr::eq(one, other) || one == other
}

/// Where the rows of a map column came from: a number for each, which two
/// rows share only when both were given a template and the templates held
/// the same entries. A template is known again by its entries, which are
/// kept: a resource's come in message after message, and whoever reads the
/// rows then reads each resource's map once.
///
/// The column's strings are kept once each as well, and an entry is the
/// numbers of its key and its value among them: a row given a template met
/// before costs a number for each, and no string is copied again on the way
/// to the file.
struct Sources {
    keys: Interned,
    values: Interned,
    key_numbers: Vec<i32>,
    value_numbers: Vec<i32>,
    /// The entries of the templates kept: each one's keys, then its values.
    runs: Vec<i32>,
    /// Those of the template the last row was given.
    current: Vec<i32>,
    /// The keys of the templates numbered string by string.
    sets: KeySets,
    /// Whether templates are still looked for among those met.
    seeking: bool,
    of_rows: Vec<u32>,
    /// The number of the last row, and the stamp of the template it was
    /// given, if it was given one.
    last: u32,
    stamp: u64,
    next: u32,
    /// The bytes of its strings where they are long ([`REPEATED_BYTES`]), and
    /// the first row that has them; and what the rows before that one have
    /// of long ones.
    long: usize,
    since: usize,
    repeated: usize,
    /// Room for the next batch's numbers of keys and of values, as the last
    /// batch took, which the first row put afterwards takes: see
    /// [`StrCol::aside`].
    aside: usize,
    /// Templates looked for among those met, and those found there.
    sought: u32,
    found: u32,
    /// The templates met, by a hash of their entries.
    by_hash: ahash::AHashMap<u64, u32>,
    /// Those of them their decoder keeps, by their stamps.
    by_stamp: ahash::AHashMap<u64, u32>,
    met: Vec<Met>,
    ends: Vec<i32>,
    data: Vec<u8>,
}

/// The keys of templates that were not known whole, each run of keys kept
/// once with the numbers of its keys. Resources of a kind have the same
/// keys, and under a key a few values among them: a pod's name, its node,
/// its zone. So a template that is new is first known by its keys, which
/// costs one look for all of them, and each of its values is then set
/// beside the few last met at its place under those keys; only one that is
/// not among them is looked for among all the strings.
#[derive(Default)]
struct KeySets {
    by_hash: ahash::AHashMap<u64, u32>,
    sets: Vec<KeySet>,
    data: Vec<u8>,
    ends: Vec<i32>,
    numbers: Vec<i32>,
    /// For each place of each set, values lately met there, by number.
    slots: Vec<[i32; KeySets::SLOTS]>,
    /// The set of the template before, or [`KeySets::NONE`].
    last: u32,
}

/// One run of keys: where its bytes, ends, numbers and slots are, and the
/// next set met with the same hash.
struct KeySet {
    data: usize,
    bytes: usize,
    ends: usize,
    entries: usize,
    numbers: usize,
    slots: usize,
    next: u32,
}

impl KeySets {
    /// Values kept for each place.
    const SLOTS: usize = 16;
    /// More runs of keys than this in one batch are not kept.
    const KEPT: usize = 1 << 10;
    const NONE: u32 = u32::MAX;

    fn is(&self, set: u32, t: &MapTemplate) -> bool {
        let s = &self.sets[set as usize];
        s.entries == t.key_ends.len() && s.bytes == t.key_data.len() && self.ends[s.ends..s.ends + s.entries] == t.key_ends[..] && self.data[s.data..s.data + s.bytes] == t.key_data[..]
    }

    /// The set of `t`'s keys, numbered among `keys` when it is new; none
    /// when it is new and no more are kept.
    fn of(&mut self, t: &MapTemplate, keys: &mut Interned) -> Option<usize> {
        if self.last != Self::NONE && self.is(self.last, t) {
            return Some(self.last as usize);
        }
        let hash = crate::keys::seeded_hash(t.key_ends.len() as u64, &t.key_data);
        let mut at = self.by_hash.get(&hash).copied().unwrap_or(Self::NONE);
        while at != Self::NONE {
            if self.is(at, t) {
                self.last = at;
                return Some(at as usize);
            }
            at = self.sets[at as usize].next;
        }
        if self.sets.len() >= Self::KEPT {
            return None;
        }
        let set = self.sets.len() as u32;
        let next = self.by_hash.insert(hash, set).unwrap_or(Self::NONE);
        self.sets.push(KeySet { data: self.data.len(), bytes: t.key_data.len(), ends: self.ends.len(), entries: t.key_ends.len(), numbers: self.numbers.len(), slots: self.slots.len(), next });
        self.data.extend_from_slice(&t.key_data);
        self.ends.extend_from_slice(&t.key_ends);
        let mut start = 0usize;
        for &end in &t.key_ends {
            self.numbers.push(keys.number(&t.key_data[start..end as usize]));
            start = end as usize;
        }
        self.slots.resize(self.slots.len() + t.key_ends.len(), [-1; Self::SLOTS]);
        self.last = set;
        Some(set as usize)
    }

    /// Which of a place's slots a value is kept in: by its length, its
    /// first bytes and its last, which is where the names of pods and of
    /// nodes, addresses and times differ.
    #[inline]
    fn slot(value: &[u8]) -> usize {
        let n = value.len();
        let (head, tail) = if n >= 8 {
            (u64::from_le_bytes(value[..8].try_into().expect("eight bytes")), u64::from_le_bytes(value[n - 8..].try_into().expect("eight bytes")))
        } else {
            let mut bytes = [0u8; 8];
            bytes[..n].copy_from_slice(value);
            (u64::from_le_bytes(bytes), 0)
        };
        ((head ^ tail.rotate_left(29) ^ (n as u64) << 56).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 60) as usize
    }

    fn clear(&mut self) {
        self.by_hash.clear();
        self.sets.clear();
        self.data.clear();
        self.ends.clear();
        self.numbers.clear();
        self.slots.clear();
        self.last = Self::NONE;
    }
}

/// A template met: where its entries are kept, its number, and the next one
/// met with the same hash.
struct Met {
    ends: usize,
    entries: usize,
    data: usize,
    key_bytes: usize,
    value_bytes: usize,
    /// Where its entries are in [`Sources::runs`].
    run: usize,
    number: u32,
    next: u32,
}

impl Sources {
    /// More templates than this in one batch are not kept to be known
    /// again: each then has a number of its own, as if it were new.
    const KEPT: usize = 1 << 14;
    /// Templates looked for before it is asked how many were found.
    const TRIED: u32 = 1 << 12;
    const NONE: u32 = u32::MAX;

    fn new() -> Self {
        Sources {
            keys: Interned::default(),
            values: Interned::default(),
            key_numbers: Vec::new(),
            value_numbers: Vec::new(),
            runs: Vec::new(),
            current: Vec::new(),
            sets: KeySets { last: KeySets::NONE, ..KeySets::default() },
            seeking: true,
            of_rows: Vec::new(),
            last: 0,
            stamp: 0,
            next: 0,
            long: 0,
            since: 0,
            repeated: 0,
            aside: 0,
            sought: 0,
            found: 0,
            by_hash: ahash::AHashMap::new(),
            by_stamp: ahash::AHashMap::new(),
            met: Vec::new(),
            ends: Vec::new(),
            data: Vec::new(),
        }
    }

    fn number(&mut self) -> u32 {
        self.next = self.next.wrapping_add(1);
        self.next
    }

    /// The rows from the next one on have strings of so many `bytes`.
    fn begins(&mut self, bytes: usize) {
        self.repeated = self.repeats();
        (self.long, self.since) = (if bytes > REPEATED_BYTES { bytes } else { 0 }, self.of_rows.len());
    }

    /// What the rows have of long strings that are kept once, each its own.
    /// Counted from one source to the next, and not in each row.
    fn repeats(&self) -> usize {
        self.repeated + self.long * (self.of_rows.len() - self.since)
    }

    /// The number of the template with `t`'s entries, nought for one with
    /// none; and its entries are made the current ones.
    fn number_of(&mut self, t: &MapTemplate) -> u32 {
        let (key_ends, value_ends) = (&t.key_ends[..], &t.val.offsets[1..]);
        self.current.clear();
        if key_ends.is_empty() {
            return 0;
        }
        // Where hardly a template comes twice, as when each sender is a
        // resource of its own, none is looked for in the rest of the batch:
        // it is asked after every so many how many of them were found.
        if self.sought == Self::TRIED {
            self.seeking = self.found >= Self::TRIED / 8;
            (self.sought, self.found) = (0, 0);
        }
        // A template its decoder keeps comes again with the stamp it had.
        if t.kept {
            if let Some(&at) = self.by_stamp.get(&t.stamp) {
                let met = &self.met[at as usize];
                self.sought += 1;
                self.found += 1;
                self.current.extend_from_slice(&self.runs[met.run..met.run + 2 * met.entries]);
                return met.number;
            }
        }
        let sought = self.seeking;
        // Templates with the same values are nearly always the same: the
        // values are what is hashed, and everything is compared.
        let hash = if sought { crate::keys::seeded_hash((key_ends.len() as u64) << 32 ^ t.key_data.len() as u64, &t.val.data) } else { 0 };
        if sought {
            self.sought += 1;
            let mut at = self.by_hash.get(&hash).copied().unwrap_or(Self::NONE);
            while at != Self::NONE {
                let met = &self.met[at as usize];
                let n = met.entries;
                if n == key_ends.len()
                    && self.ends[met.ends..met.ends + n] == *key_ends
                    && self.ends[met.ends + n..met.ends + 2 * n] == *value_ends
                    && self.data[met.data..met.data + met.key_bytes] == t.key_data[..]
                    && self.data[met.data + met.key_bytes..met.data + met.key_bytes + met.value_bytes] == t.val.data[..]
                {
                    self.found += 1;
                    self.current.extend_from_slice(&self.runs[met.run..met.run + 2 * n]);
                    if t.kept {
                        self.by_stamp.insert(t.stamp, at);
                    }
                    return met.number;
                }
                at = met.next;
            }
        }
        let set = if value_ends.len() == key_ends.len() { self.sets.of(t, &mut self.keys) } else { None };
        match set {
            Some(set) => {
                let (numbers, slots) = (self.sets.sets[set].numbers, self.sets.sets[set].slots);
                self.current.extend_from_slice(&self.sets.numbers[numbers..numbers + key_ends.len()]);
                let mut start = 0usize;
                for (place, &end) in value_ends.iter().enumerate() {
                    let value = &t.val.data[start..end as usize];
                    start = end as usize;
                    let slot = &mut self.sets.slots[slots + place][KeySets::slot(value)];
                    if *slot < 0 || self.values.get(*slot) != value {
                        *slot = self.values.number(value);
                    }
                    self.current.push(*slot);
                }
            }
            None => {
                let mut start = 0usize;
                for &end in key_ends {
                    self.current.push(self.keys.number(&t.key_data[start..end as usize]));
                    start = end as usize;
                }
                let mut start = 0usize;
                for &end in value_ends {
                    self.current.push(self.values.number(&t.val.data[start..end as usize]));
                    start = end as usize;
                }
            }
        }
        let number = self.number();
        if sought && self.met.len() < Self::KEPT {
            let next = self.by_hash.insert(hash, self.met.len() as u32).unwrap_or(Self::NONE);
            if t.kept {
                self.by_stamp.insert(t.stamp, self.met.len() as u32);
            }
            self.met.push(Met { ends: self.ends.len(), entries: key_ends.len(), data: self.data.len(), key_bytes: t.key_data.len(), value_bytes: t.val.data.len(), run: self.runs.len(), number, next });
            self.ends.extend_from_slice(key_ends);
            self.ends.extend_from_slice(value_ends);
            self.data.extend_from_slice(&t.key_data);
            self.data.extend_from_slice(&t.val.data);
            self.runs.extend_from_slice(&self.current);
        }
        number
    }

    /// Take the room set aside for a batch's numbers.
    #[cold]
    #[inline(never)]
    fn room(&mut self) {
        let entries = std::mem::take(&mut self.aside);
        self.key_numbers.reserve(entries);
        self.value_numbers.reserve(entries);
    }

    /// Forget the templates met: the strings they were numbered among are
    /// the finished batch's.
    fn forget(&mut self) {
        (self.stamp, self.sought, self.found) = (0, 0, 0);
        self.by_hash.clear();
        self.by_stamp.clear();
        self.met.clear();
        self.ends.clear();
        self.data.clear();
        self.runs.clear();
        self.current.clear();
        self.sets.clear();
        self.seeking = true;
    }

    fn finish(&mut self) -> Vec<u32> {
        self.forget();
        (self.last, self.next) = (0, 0);
        (self.long, self.since, self.repeated) = (0, 0, 0);
        std::mem::take(&mut self.of_rows)
    }
}

/// A `map<string, string>` column.
#[derive(Default)]
pub struct MapCol {
    offsets: Vec<i32>,
    keys: StrCol,
    vals: StrCol,
    /// Where each row came from, when noted.
    sources: Option<Sources>,
}

impl MapCol {
    pub(crate) fn new() -> Self {
        MapCol { offsets: vec![0], keys: StrCol::default(), vals: StrCol::default(), sources: None }
    }

    /// Note from here on where each row's entries came from, and keep each
    /// of the column's strings once ([`Sources`]): for a column whose rows
    /// repeat whole maps, so that whoever reads the rows need not read a
    /// map again to know it, and no row copies its strings. The keys and
    /// the values of the finished column are then dictionaries. Called
    /// before any row is put.
    pub(crate) fn note_sources(&mut self) {
        debug_assert_eq!(self.offsets.len(), 1);
        self.sources.get_or_insert_with(Sources::new);
    }

    /// The source of each row put since the last call, when they are noted.
    pub(crate) fn finish_sources(&mut self) -> Option<UInt32Array> {
        Some(UInt32Array::from(self.sources.as_mut()?.finish()))
    }

    /// Bytes of its strings together, and eight for each entry, of which
    /// its offsets count one.
    pub(crate) fn bytes(&self) -> usize {
        let kept = self.sources.as_ref().map_or(0, |sources| sources.keys.strings.data_len() + sources.values.strings.data_len() + 8 * sources.key_numbers.len());
        self.keys.data_len() + self.vals.data_len() + 8 * self.keys.len() + kept
    }

    /// As [`KeyedCol::beside`], of long strings that are kept once.
    pub(crate) fn beside(&self) -> usize {
        let (kept, repeated) = self.sources.as_ref().map_or((0, 0), |sources| (sources.key_numbers.len(), sources.repeats()));
        crate::room::ENTRY_BESIDE * (self.keys.len() + kept) + repeated
    }

    #[inline]
    pub fn keys(&mut self) -> &mut StrCol {
        &mut self.keys
    }

    #[inline]
    pub fn values(&mut self) -> &mut StrCol {
        &mut self.vals
    }

    /// Close the current row. Entries pushed since the last call belong to it.
    #[inline]
    pub fn end_row(&mut self) {
        debug_assert_eq!(self.keys.len(), self.vals.len());
        if let Some(sources) = &mut self.sources {
            if sources.aside != 0 {
                sources.room();
            }
            sources.begins(self.keys.data.len() + self.vals.data.len());
            // Entries put one by one: a source of the row's own, and each
            // string is numbered as it leaves the buffers it was put in.
            for (strings, kept, numbers) in [(&mut self.keys, &mut sources.keys, &mut sources.key_numbers), (&mut self.vals, &mut sources.values, &mut sources.value_numbers)] {
                for bounds in strings.offsets.windows(2) {
                    numbers.push(kept.number(&strings.data[bounds[0] as usize..bounds[1] as usize]));
                }
                strings.offsets.truncate(1);
                strings.data.clear();
            }
            self.offsets.push(sources.key_numbers.len() as i32);
            (sources.last, sources.stamp) = (sources.number(), 0);
            sources.of_rows.push(sources.last);
            return;
        }
        self.offsets.push(self.keys.len() as i32);
    }

    /// Drop entries of the unfinished row whose key has no value yet.
    #[inline]
    pub fn balance(&mut self) {
        while self.vals.len() < self.keys.len() {
            self.vals.push_valid(b"");
        }
    }

    /// Append one row holding exactly the template's entries: two memcpys and
    /// an offset fix-up, however many attributes the resource has.
    #[inline]
    pub fn push_template(&mut self, t: &MapTemplate) {
        if let Some(sources) = &mut self.sources {
            if sources.aside != 0 {
                sources.room();
            }
            if t.stamp != sources.stamp {
                (sources.last, sources.stamp) = (sources.number_of(t), t.stamp);
                sources.begins(t.key_data.len() + t.val.data.len());
            }
            sources.of_rows.push(sources.last);
            let entries = sources.current.len() / 2;
            sources.key_numbers.extend_from_slice(&sources.current[..entries]);
            sources.value_numbers.extend_from_slice(&sources.current[entries..]);
            self.offsets.push(sources.key_numbers.len() as i32);
            return;
        }
        self.keys.ready();
        self.vals.ready();
        let kbase = self.keys.data.len() as i32;
        self.keys.data.extend_from_slice(&t.key_data);
        self.keys.offsets.extend(t.key_ends.iter().map(|e| kbase + e));
        let vbase = self.vals.data.len() as i32;
        self.vals.data.extend_from_slice(&t.val.data);
        self.vals.offsets.extend(t.val.offsets[1..].iter().map(|e| vbase + e));
        self.offsets.push(self.keys.len() as i32);
    }

    pub(crate) fn finish(&mut self, entries: &Arc<Field>) -> MapArray {
        let rows = self.offsets.len() - 1;
        let offsets = std::mem::replace(&mut self.offsets, vec![0]);
        self.offsets.reserve(rows + rows / 8);
        let DataType::Struct(fields) = entries.data_type() else { unreachable!("map entries are a struct") };
        // SAFETY: offsets start at 0 and are monotonically non-decreasing
        // entry counts.
        let offsets = unsafe { OffsetBuffer::new_unchecked(ScalarBuffer::from(offsets)) };
        if let Some(sources) = &mut self.sources {
            // Each string once, and for each entry its number among them.
            fn dictionary(numbers: &mut Vec<i32>, strings: &mut Interned) -> ArrayRef {
                let numbers = Int32Array::from(std::mem::take(numbers));
                Arc::new(DictionaryArray::<arrow::datatypes::Int32Type>::new(numbers, Arc::new(strings.finish())))
            }
            // As many numbers of keys as of values, and room for an eighth
            // more of each when the next batch's first row comes.
            sources.aside = sources.key_numbers.len() + sources.key_numbers.len() / 8;
            let keys = dictionary(&mut sources.key_numbers, &mut sources.keys);
            let vals = dictionary(&mut sources.value_numbers, &mut sources.values);
            sources.forget();
            let fields: Fields = fields.iter().zip([&keys, &vals]).map(|(field, array)| Arc::new(field.as_ref().clone().with_data_type(array.data_type().clone()))).collect();
            let entries = Arc::new(entries.as_ref().clone().with_data_type(DataType::Struct(fields.clone())));
            return MapArray::new(entries, offsets, StructArray::new(fields, vec![keys, vals], None), None, false);
        }
        let keys: ArrayRef = Arc::new(self.keys.finish());
        let vals: ArrayRef = Arc::new(self.vals.finish());
        let entries_array = StructArray::new(fields.clone(), vec![keys, vals], None);
        MapArray::new(entries.clone(), offsets, entries_array, None, false)
    }
}

/// A nullable fixed-width binary column (trace and span ids).
pub struct FixedCol<const N: usize> {
    data: Vec<u8>,
    valid: Vec<bool>,
    nulls: usize,
}

impl<const N: usize> Default for FixedCol<N> {
    fn default() -> Self {
        FixedCol { data: Vec::new(), valid: Vec::new(), nulls: 0 }
    }
}

impl<const N: usize> FixedCol<N> {
    /// Append an id. Anything that is not exactly `N` non-zero bytes is null,
    /// which is how OTLP spells "no id".
    #[inline]
    pub fn push(&mut self, id: &[u8]) {
        if id.len() == N && id.iter().any(|&b| b != 0) {
            self.data.extend_from_slice(id);
            self.valid.push(true);
        } else {
            if !id.is_empty() && id.len() != N {
                crate::repairs::note(crate::repairs::Repair::Id);
            }
            self.data.extend_from_slice(&[0u8; N]);
            self.valid.push(false);
            self.nulls += 1;
        }
    }

    pub(crate) fn finish(&mut self) -> FixedSizeBinaryArray {
        let rows = self.valid.len();
        let data = std::mem::take(&mut self.data);
        let valid = std::mem::take(&mut self.valid);
        self.data.reserve((rows + rows / 8) * N);
        self.valid.reserve(rows + rows / 8);
        let nulls = if self.nulls == 0 { None } else { Some(NullBuffer::from(valid)) };
        self.nulls = 0;
        FixedSizeBinaryArray::new(N as i32, Buffer::from_vec(data), nulls)
    }
}

/// Decoded log records, one buffer per column.
pub struct LogBatchBuilder {
    schema: SchemaRef,
    pub ts_ns: Vec<i64>,
    pub observed_ns: Vec<i64>,
    pub trace_id: FixedCol<16>,
    pub span_id: FixedCol<8>,
    pub flags: Vec<i32>,
    pub sev_text: StrCol,
    pub sev_num: Vec<i32>,
    pub service: SaidCol,
    pub body: StrCol,
    pub res_schema_url: SaidCol,
    pub res_attrs: MapCol,
    pub scope_schema_url: SaidCol,
    pub scope_name: SaidCol,
    pub scope_version: SaidCol,
    pub scope_attrs: MapCol,
    pub log_attrs: MapCol,
    /// The attributes sent as numbers and booleans ([`TYPED_ENDINGS`]): the
    /// record's own, its resource's and its scope's.
    pub log_typed: crate::otlp::TypedMaps,
    pub res_typed: crate::otlp::TypedMaps,
    pub scope_typed: crate::otlp::TypedMaps,
    pub event_name: StrCol,
    /// Encoded OTLP bytes decoded into this batch.
    pub raw_bytes: usize,
    sorted: bool,
    last_ts: i64,
}

/// What `finish` reports about the batch it built.
#[derive(Debug, Clone, Copy)]
pub struct BatchInfo {
    pub rows: usize,
    pub raw_bytes: usize,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    /// True when rows arrived in timestamp order, so no sort is needed.
    pub sorted: bool,
}

impl Default for LogBatchBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl LogBatchBuilder {
    pub fn new() -> Self {
        LogBatchBuilder {
            schema: logs_schema(),
            ts_ns: Vec::new(),
            observed_ns: Vec::new(),
            trace_id: FixedCol::default(),
            span_id: FixedCol::default(),
            flags: Vec::new(),
            sev_text: StrCol::default(),
            sev_num: Vec::new(),
            service: SaidCol::default(),
            body: StrCol::default(),
            res_schema_url: SaidCol::default(),
            res_attrs: MapCol::new(),
            scope_schema_url: SaidCol::default(),
            scope_name: SaidCol::default(),
            scope_version: SaidCol::default(),
            scope_attrs: MapCol::new(),
            log_attrs: MapCol::new(),
            log_typed: crate::otlp::TypedMaps::default(),
            res_typed: crate::otlp::TypedMaps::default(),
            scope_typed: crate::otlp::TypedMaps::default(),
            event_name: StrCol::default(),
            raw_bytes: 0,
            sorted: true,
            last_ts: i64::MIN,
        }
    }

    #[inline]
    pub fn rows(&self) -> usize {
        self.ts_ns.len()
    }

    /// The bytes its strings and the entries of its maps take together,
    /// which are what a batch of any rows grows by ([`crate::room`]).
    pub fn bytes(&self) -> usize {
        [&self.sev_text, &self.body, &self.event_name].map(StrCol::data_len).iter().sum::<usize>()
            + self.said().map(SaidCol::data_len).iter().sum::<usize>()
            + [&self.res_attrs, &self.scope_attrs, &self.log_attrs].map(MapCol::bytes).iter().sum::<usize>()
            + [&self.log_typed, &self.res_typed, &self.scope_typed].map(crate::otlp::TypedMaps::bytes).iter().sum::<usize>()
    }

    /// The columns of what a request says once for many rows.
    fn said(&self) -> [&SaidCol; 5] {
        [&self.service, &self.res_schema_url, &self.scope_schema_url, &self.scope_name, &self.scope_version]
    }

    /// See [`MapCol::beside`].
    pub(crate) fn beside(&self) -> usize {
        self.said().map(SaidCol::beside).iter().sum::<usize>() + [&self.res_attrs, &self.scope_attrs, &self.log_attrs].map(MapCol::beside).iter().sum::<usize>() + [&self.log_typed, &self.res_typed, &self.scope_typed].map(crate::otlp::TypedMaps::beside).iter().sum::<usize>()
    }

    #[inline]
    pub fn push_timestamp(&mut self, ts_ns: i64) {
        if ts_ns < self.last_ts {
            self.sorted = false;
        }
        self.last_ts = ts_ns;
        self.ts_ns.push(ts_ns);
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Note where the rows of the resource's and the scope's maps come from
    /// ([`MapCol::note_sources`]): the batches then say so in a column after
    /// the table's own for each. And keep once what a request says once for
    /// many rows ([`SaidCol`]).
    pub fn note_sources(&mut self) {
        self.res_attrs.note_sources();
        self.scope_attrs.note_sources();
        [&mut self.service, &mut self.res_schema_url, &mut self.scope_schema_url, &mut self.scope_name, &mut self.scope_version].into_iter().for_each(SaidCol::keep_once);
    }

    /// Turn the buffered rows into a `RecordBatch` and reset the builder.
    pub fn finish(&mut self) -> (RecordBatch, BatchInfo) {
        let rows = self.rows();
        let (mut min_ts, mut max_ts) = (i64::MAX, i64::MIN);
        for &t in &self.ts_ns {
            min_ts = min_ts.min(t);
            max_ts = max_ts.max(t);
        }
        let info = BatchInfo {
            rows,
            raw_bytes: self.raw_bytes,
            min_ts_ns: min_ts,
            max_ts_ns: max_ts,
            sorted: self.sorted,
        };

        let hint = rows + rows / 8;
        let ts_ns = std::mem::replace(&mut self.ts_ns, Vec::with_capacity(hint));
        let observed = std::mem::replace(&mut self.observed_ns, Vec::with_capacity(hint));
        let flags = std::mem::replace(&mut self.flags, Vec::with_capacity(hint));
        let sev_num = std::mem::replace(&mut self.sev_num, Vec::with_capacity(hint));
        let ts_us: Vec<i64> = ts_ns.iter().map(|v| v.div_euclid(1000)).collect();

        let map_entries = |name: &str| -> Arc<Field> {
            match self.schema.field_with_name(name).expect("schema column").data_type() {
                DataType::Map(entries, _) => entries.clone(),
                _ => unreachable!("{name} is a map column"),
            }
        };
        let res_entries = map_entries(col::RESOURCE_ATTRIBUTES);
        let scope_entries = map_entries(col::SCOPE_ATTRIBUTES);
        let log_entries = map_entries(col::LOG_ATTRIBUTES);

        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMicrosecondArray::from(ts_us).with_timezone("UTC")),
            Arc::new(Int64Array::from(ts_ns)),
            Arc::new(Int64Array::from(observed)),
            Arc::new(self.trace_id.finish()),
            Arc::new(self.span_id.finish()),
            Arc::new(Int32Array::from(flags)),
            Arc::new(self.sev_text.finish()),
            Arc::new(Int32Array::from(sev_num)),
            self.service.finish(),
            Arc::new(self.body.finish()),
            self.res_schema_url.finish(),
            Arc::new(self.res_attrs.finish(&res_entries)),
            self.scope_schema_url.finish(),
            self.scope_name.finish(),
            self.scope_version.finish(),
            Arc::new(self.scope_attrs.finish(&scope_entries)),
            Arc::new(self.log_attrs.finish(&log_entries)),
            Arc::new(self.event_name.finish()),
        ];
        let (mut columns, mut absent) = (columns, Vec::new());
        self.log_typed.finish(rows, col::LOG_ATTRIBUTES_TYPED, col::LOG_ATTRIBUTES_TYPED.map(map_entries), &mut columns, &mut absent);
        self.res_typed.finish(rows, col::RESOURCE_ATTRIBUTES_TYPED, col::RESOURCE_ATTRIBUTES_TYPED.map(map_entries), &mut columns, &mut absent);
        self.scope_typed.finish(rows, col::SCOPE_ATTRIBUTES_TYPED, col::SCOPE_ATTRIBUTES_TYPED.map(map_entries), &mut columns, &mut absent);
        self.raw_bytes = 0;
        self.sorted = true;
        self.last_ts = i64::MIN;
        let sources = [(col::RESOURCE_ATTRIBUTES, self.res_attrs.finish_sources()), (col::SCOPE_ATTRIBUTES, self.scope_attrs.finish_sources())];
        let (schema, columns) = with_sources(self.schema.clone(), columns, sources, &absent);
        let batch = RecordBatch::try_new(schema, columns).expect("columns match the schema");
        (batch, info)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A string that rows repeat is held once, with a number for each of
    /// them, and is the column's all the same.
    #[test]
    fn a_string_said_for_many_rows_is_kept_once() {
        let (mut own, mut kept, mut again) = (SaidCol::default(), SaidCol::default(), SaidCol::default());
        kept.keep_once();
        again.keep_once();
        let long = "l".repeat(REPEATED_BYTES + 1);
        for batch in 0..2 {
            let rows = [["cart"; 3].as_slice(), &["", "web", "cart"], &[long.as_str(); 4], &["web"; 2]].concat();
            for row in &rows {
                own.push_valid(row.as_bytes());
                kept.push(row.as_bytes());
            }
            // And under one stamp for as long as it is said.
            let mut said = Saying::default();
            for (at, row) in rows.iter().enumerate() {
                said.set(row.as_bytes());
                assert_eq!(said.stamp == again.kept.as_ref().unwrap().stamp, at > 0 && rows[at - 1] == *row);
                again.say(&said);
            }
            assert_eq!((again.data_len(), again.beside()), (kept.data_len(), kept.beside()));
            assert_eq!(&again.finish(), &{ let mut one = SaidCol::default(); one.keep_once(); rows.iter().for_each(|row| one.push(row.as_bytes())); one.finish() });
            assert_eq!((own.data_len(), own.beside()), (3 * 4 + 3 + 4 + 4 * long.len() + 6, 0));
            assert_eq!((kept.data_len(), kept.beside()), (4 + 3 + long.len(), 4 * long.len()), "batch {batch}");
            let (own, kept) = (own.finish(), kept.finish());
            assert_eq!(kept.as_dictionary::<arrow::datatypes::Int32Type>().values().len(), 4);
            for column in [&own, &kept] {
                assert!(Texts::of(column).unwrap().iter().eq(rows.iter().map(|row| Some(*row))));
            }
        }
        assert!(Texts::of(&(Arc::new(Int32Array::from(vec![1])) as ArrayRef)).is_none());
        // What is no text is mended as it is anywhere.
        kept.push(b"a\xffb");
        assert_eq!(Texts::of(&kept.finish()).unwrap().value(0), "a\u{fffd}b");
    }

    #[test]
    fn room_for_the_next_batch_is_taken_at_its_first_value_and_not_at_finish() {
        use arrow::array::Array as _;
        let value = |i: usize| format!("value {i} of a batch");
        let mut col = StrCol::default();
        for i in 0..1000 {
            col.push_valid(value(i).as_bytes());
        }
        let bytes = col.data_len();
        assert_eq!(col.finish().len(), 1000);
        // Nothing is held for the next batch while this one is written.
        assert_eq!((col.offsets.capacity(), col.data.capacity()), (1, 0));
        // Its first value takes the room the last batch took and an eighth
        // more, and no buffer grows again for a batch like the last.
        col.push_valid(value(0).as_bytes());
        let (offsets, data) = (col.offsets.capacity(), col.data.capacity());
        assert!(offsets >= 1 + 1125 && data >= bytes + bytes / 8, "{offsets} offsets, {data} bytes");
        for i in 1..1000 {
            col.push_valid(value(i).as_bytes());
        }
        assert_eq!((col.offsets.capacity(), col.data.capacity()), (offsets, data));
        // A value written in place and then committed takes it as well.
        assert_eq!(col.finish().len(), 1000);
        col.buf().extend_from_slice(b"in place");
        col.commit();
        assert!(col.offsets.capacity() >= 1 + 1125 && col.data.capacity() >= bytes + bytes / 8);
        assert_eq!(col.finish().value(0), "in place");
        // A column that held nothing sets nothing aside.
        assert_eq!(col.finish().len(), 0);
        assert_eq!(col.aside, (0, 0));

        // The numbers of a map whose rows repeat whole maps, likewise.
        let mut template = MapTemplate::default();
        template.push_key(b"pod");
        template.values().push(b"one");
        let entries = Arc::new(Field::new("entries", DataType::Struct(Fields::from(vec![Field::new("key", DataType::Utf8, false), Field::new("value", DataType::Utf8, true)])), false));
        let mut maps = MapCol::new();
        maps.note_sources();
        for _ in 0..1000 {
            maps.push_template(&template);
        }
        assert_eq!(maps.finish(&entries).len(), 1000);
        let numbers = |maps: &MapCol| maps.sources.as_ref().map(|sources| (sources.key_numbers.capacity(), sources.value_numbers.capacity())).unwrap();
        assert_eq!(numbers(&maps), (0, 0));
        maps.push_template(&template);
        assert!(numbers(&maps).0 >= 1125 && numbers(&maps).1 >= 1125, "{:?}", numbers(&maps));
        let held = numbers(&maps);
        for _ in 1..1000 {
            maps.push_template(&template);
        }
        assert_eq!(numbers(&maps), held);
        // Rows put entry by entry take it at the batch's first row as well.
        assert_eq!(maps.finish(&entries).len(), 1000);
        assert_eq!(numbers(&maps), (0, 0));
        let row = |maps: &mut MapCol| {
            maps.keys().push(b"pod");
            maps.values().push(b"one");
            maps.end_row();
        };
        row(&mut maps);
        assert!(numbers(&maps).0 >= 1125 && numbers(&maps).1 >= 1125, "{:?}", numbers(&maps));
        let held = numbers(&maps);
        for _ in 1..1000 {
            row(&mut maps);
        }
        assert_eq!(numbers(&maps), held);
        assert_eq!(maps.finish(&entries).len(), 1000);
        // And a map without them, whose template's strings are copied.
        let mut maps = MapCol::new();
        for _ in 0..1000 {
            maps.push_template(&template);
        }
        assert_eq!(maps.finish(&entries).len(), 1000);
        assert_eq!((maps.keys.data.capacity(), maps.vals.data.capacity()), (0, 0));
        maps.push_template(&template);
        assert!(maps.keys.data.capacity() >= 3000 + 375 && maps.vals.data.capacity() >= 3000 + 375);
    }

    #[test]
    fn rows_given_templates_of_the_same_entries_share_a_source() {
        let template = |value: &[u8]| {
            let mut t = MapTemplate::default();
            t.push_key(b"pod");
            t.values().push(value);
            t
        };
        let (mut a, b) = (template(b"one"), template(b"one"));
        let mut maps = MapCol::new();
        maps.note_sources();
        for t in [&a, &a, &b, &a] {
            maps.push_template(t);
        }
        maps.keys().push(b"pod");
        maps.values().push(b"one");
        maps.end_row();
        maps.push_template(&a);
        // The same template with other entries is another source.
        a.clear();
        a.push_key(b"pod");
        a.values().push(b"two");
        maps.push_template(&a);
        maps.push_template(&a);
        let sources = maps.finish_sources().unwrap();
        let s = sources.values();
        assert_eq!(s.len(), 8);
        // Two templates of the same entries are one source; a row whose
        // entries were put one by one is its own, whatever they are.
        assert!([s[1], s[2], s[3], s[5]].iter().all(|source| *source == s[0]) && s[6] == s[7]);
        assert!(s[4] != s[0] && s[6] != s[0] && s[6] != s[4]);
        // The finished column keeps each string once, and reads as the
        // entries that were put.
        let entries = Arc::new(Field::new("entries", DataType::Struct(Fields::from(vec![Field::new("key", DataType::Utf8, false), Field::new("value", DataType::Utf8, true)])), false));
        let column = maps.finish(&entries);
        let read = |array: &ArrayRef| -> Vec<String> {
            let plain = arrow::compute::cast(array, &DataType::Utf8).unwrap();
            arrow::array::AsArray::as_string::<i32>(&plain).iter().map(|s| s.unwrap().to_string()).collect()
        };
        assert_eq!(column.value_offsets(), [0, 1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(read(column.keys()), ["pod"; 8]);
        assert_eq!(read(column.values()), ["one", "one", "one", "one", "one", "one", "two", "two"]);
        let kept = arrow::array::AsArray::as_dictionary::<arrow::datatypes::Int32Type>(column.values());
        assert_eq!(kept.values().len(), 2);
        // Nothing is known again after the batch is finished.
        maps.push_template(&b);
        assert_eq!(maps.finish_sources().unwrap().values()[..], [1]);
        assert_eq!(read(maps.finish(&entries).values()), ["one"]);
        // Templates alike in their keys and in some of their values, in
        // fewer and in more entries, and one of other keys between them.
        let of = |pairs: &[(&str, &str)]| {
            let mut t = MapTemplate::default();
            for (key, value) in pairs {
                t.push_key(key.as_bytes());
                t.values().push(value.as_bytes());
            }
            t
        };
        let given: Vec<Vec<(&str, &str)>> = vec![
            vec![("pod", "a"), ("zone", "west"), ("node", "n1")],
            vec![("pod", "b"), ("zone", "west"), ("node", "n1")],
            vec![("pod", "b"), ("zone", "west")],
            vec![("pod", "b"), ("zone", "west"), ("node", "n2"), ("rack", "r")],
            vec![("zone", "west"), ("pod", "b"), ("node", "n2"), ("rack", "")],
            vec![("pod", "b"), ("zone", "west"), ("node", "n2"), ("rack", "r")],
            vec![("po", "db"), ("zone", "west"), ("node", "n2"), ("rack", "r")],
            vec![("pod", "a"), ("zone", "west"), ("node", "n1")],
        ];
        for pairs in &given {
            maps.push_template(&of(pairs));
        }
        let column = maps.finish(&entries);
        let (keys, values) = (read(column.keys()), read(column.values()));
        let ends = column.value_offsets();
        for (row, pairs) in given.iter().enumerate() {
            let read: Vec<(&str, &str)> = (ends[row] as usize..ends[row + 1] as usize).map(|entry| (keys[entry].as_str(), values[entry].as_str())).collect();
            assert_eq!(read, *pairs, "row {row}");
        }
        let sources = maps.finish_sources().unwrap();
        assert!(sources.value(0) == sources.value(7) && sources.value(3) == sources.value(5) && sources.value(1) != sources.value(2));
        let kept = arrow::array::AsArray::as_dictionary::<arrow::datatypes::Int32Type>(column.values());
        assert_eq!(kept.values().len(), ["a", "west", "n1", "b", "n2", "r", "", "db"].len());
        // A builder that notes them says so in columns after the table's:
        // all of those but the nine maps of typed values, which a batch
        // has where a row of it was sent such a value.
        let mut b = LogBatchBuilder::new();
        assert_eq!(b.finish().0.num_columns(), b.schema().fields().len() - 9);
        b.note_sources();
        let batch = b.finish().0;
        assert_eq!(batch.num_columns(), b.schema().fields().len() - 9 + 2);
        assert!(batch.schema().field(batch.num_columns() - 1).name().starts_with(SOURCE_PREFIX));
    }

    #[test]
    fn late_rows_are_those_of_days_that_hold_little_of_the_batch() {
        let at = |day: i64, n: i64| day * DAY_NS + n;
        // One day: no row is late.
        let one: Vec<i64> = (0..100).map(|n| at(20_000, n)).collect();
        assert_eq!(late_rows(&one, one[0], one[99]), None);
        // Midnight: each day holds its share of the batch.
        let two: Vec<i64> = (0..100).map(|n| at(20_000 + n / 50, n)).collect();
        assert_eq!(late_rows(&two, two[0], two[99]), None);
        // A row a week old and a row of 1970 among a hundred of today.
        let mut mixed = one.clone();
        (mixed[10], mixed[70]) = (at(19_993, 5), 0);
        let late = late_rows(&mixed, 0, mixed[99]).unwrap();
        assert_eq!(late.iter().enumerate().filter(|(_, late)| **late).map(|(row, _)| row).collect::<Vec<_>>(), [10, 70]);
        // Spread evenly over many days, no day is the batch's own and no row late.
        let spread: Vec<i64> = (0..100).map(|n| at(20_000 + n, 0)).collect();
        assert_eq!(late_rows(&spread, spread[0], spread[99]), None);

        assert!(is_late("s3://b/t/data/late-ab-00-000001.parquet") && is_late("late-m-01.parquet"));
        assert!(!is_late("s3://b/t/data/ab-00-000001.parquet") && !is_late("late-x/data/m-1.parquet"));
        // A late file's lane: by its name, and by whether its rows are of one day.
        let day = 20_000 * DAY_NS;
        assert_eq!(lane("s3://b/t/data/ab-00-000001.parquet", 0, day), Lane::Own);
        assert_eq!(lane("s3://b/t/data/late-ab-00-000001.parquet", day, day + DAY_NS - 1), Lane::Day(20_000));
        assert_eq!(lane("s3://b/t/data/late-ab-00-000001.parquet", day, day + DAY_NS), Lane::Mixed);
        assert_eq!(lane("data/late-m-0193d2a4b5c67def8123456789abcdef.parquet", -1, -1), Lane::Day(-1));
        assert_eq!(lane("data/late-thin-f-0193d2a4b5c67def8123456789abcdef.parquet", day, day), Lane::Thin);
        assert_eq!(merged_prefix(["data/a.parquet", "data/late-b.parquet"]), "");
        assert_eq!(merged_prefix(["data/late-a.parquet", "data/late-thin-b.parquet"]), "late-");
        assert_eq!(merged_prefix(["data/late-thin-a.parquet", "x/late-thin-m-b.parquet"]), THIN_PREFIX);
        assert_eq!(merged_prefix([] as [&str; 0]), "");
    }

    #[test]
    fn rows_are_divided_at_utc_midnight() {
        let day = |d: i64, ns: i64| d * DAY_NS + ns;
        assert!(day_runs(&[]).is_empty());
        assert_eq!(day_runs(&[day(20_000, 0), day(20_000, DAY_NS - 1)]), vec![(0, 2, 20_000)]);
        let ts = [day(20_000, 5), day(20_000, DAY_NS - 1), day(20_001, 0), day(20_003, 7), day(20_003, 8)];
        assert_eq!(day_runs(&ts), vec![(0, 2, 20_000), (2, 1, 20_001), (3, 2, 20_003)]);
        // Before 1970 a day still starts at midnight.
        assert_eq!(day_runs(&[-1, 0]), vec![(0, 1, -1), (1, 1, 0)]);
    }

    #[test]
    fn days_are_written_as_calendar_dates() {
        assert_eq!(date_of_day(0), "1970-01-01");
        assert_eq!(date_of_day(-1), "1969-12-31");
        assert_eq!(date_of_day(19_782), "2024-02-29");
        assert_eq!(date_of_day(20_354), "2025-09-23");
        assert_eq!(date_of_day(20_453), "2025-12-31");
        assert_eq!(date_of_day(20_454), "2026-01-01");
    }
}
