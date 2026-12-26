//! The forms an answer is sent in.
//!
//! An asker says which it takes with `Accept`, and takes JSON sent whole if
//! it says none of them:
//!
//! | `Accept` | the answer |
//! |---|---|
//! | `application/json` | one JSON object, sent whole |
//! | `application/x-ndjson` | lines of JSON |
//! | `application/vnd.apache.arrow.stream` | an Arrow stream |
//! | `text/csv` | CSV, its first line the columns' names |
//! | `application/vnd.apache.parquet` | a Parquet file |
//!
//! All but the first are sent as the rows are read, and [`Written`] is what
//! turns the rows into the bytes of each: the reader holds a batch of the
//! answer and not the whole, and for a Parquet file no more than [`HELD`]
//! of it.
//!
//! A sixth form is not asked for with `Accept`: the reply to a reader that
//! asks for a part of a question ([`Form::Part`], [`crate::shared`]).
//!
//! The lines of JSON end with a line that counts the rows, or that says
//! what went wrong. The other three have no place to say that something
//! went wrong after their first bytes were sent, so nothing is said in
//! them: the reply is ended short of how HTTP says a body ends, which
//! every HTTP client tells from an answer that is whole. What is written
//! here is therefore only ever the whole of an answer or the first of one.
//! A part's reply ends as the lines of JSON do, with what that line says:
//! in a frame of its own, after the frames of its Arrow stream.

use std::sync::Arc;

use anyhow::{bail, Result};
use arrow::array::{Array, ArrayRef, AsArray, LargeStringArray, RecordBatch, RecordBatchOptions, StringArray, StringViewArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::ipc::CompressionType;
use arrow::json::writer::{make_encoder, EncoderOptions, NullableEncoder};
use arrow::util::display::ArrayFormatter;
use bytes::Bytes;
use datafusion::common::format::DEFAULT_FORMAT_OPTIONS;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use serde_json::{json, Value};

/// The most of a Parquet file's rows that wait to be written as a row
/// group, by what the writer counts them as holding.
pub const HELD: usize = 16 << 20;

/// The key of a Parquet file's own metadata that says whether its answer
/// was cut at the most rows it might have (`true` or `false`), and the one
/// that says what answering took, as the JSON answers' `stats` does.
pub const TRUNCATED: &str = "siglake.truncated";
pub const STATS: &str = "siglake.stats";

/// The form an answer is sent in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    /// One JSON object, sent whole.
    Whole,
    /// Lines of JSON.
    Lines,
    /// An Arrow stream.
    Arrow,
    /// CSV.
    Csv,
    /// A Parquet file.
    Parquet,
    /// What a part of a question gives where its plan is cut, for the
    /// reader that asked for the part ([`crate::shared::Sent`]): no
    /// `Accept` names it, and a request that asks for a part has it
    /// whatever it accepts.
    ///
    /// The reply is frames, each a byte that says what it is, the length
    /// of what follows in eight bytes, the lowest first, and that many
    /// bytes. A frame of `a` is the next bytes of an Arrow stream, whole
    /// messages of it. The stream has the columns as the part's plan has
    /// them, with no view sent as plain text: the reader that asked puts
    /// them with its own part's, of the same types. Beside the schema it
    /// says the terms the part was planned on and the words of its cut.
    /// Its buffers are compressed (LZ4): what crosses between readers is
    /// mostly the states of an aggregate's groups, which are long.
    ///
    /// The last frame, of `e`, says how the part ended, in the JSON that
    /// the last line of an answer in lines of JSON is: the count of the
    /// rows and what answering took, or what went wrong and of which kind.
    /// So a part that failed after its first rows, as one refused memory
    /// then, says so, and a reply that ends without the frame was cut
    /// short: its reader is gone, or the connection is. This is in the
    /// body and not after it as HTTP's trailers are, which what stands
    /// between two readers may not hand on; and in frames, because nothing
    /// that reads an Arrow stream as it arrives says where the stream ended
    /// and what follows it begins.
    Part,
}

/// The frames of a part's reply ([`Form::Part`]): bytes of its Arrow
/// stream, how it ended, and one that says nothing but that its reader is
/// there and at work on it, wherever among the others it comes.
pub const PART_ROWS: u8 = b'a';
pub const PART_ENDED: u8 = b'e';
pub const PART_THERE: u8 = b't';

/// How often a part's reply says that its reader is there, while it has
/// nothing else to say; and how long the reply waits for what the part comes
/// to before it begins and says that.
pub const THERE_EVERY: std::time::Duration = std::time::Duration::from_millis(500);

/// What a frame begins with: the byte that says what it is, and its
/// length in eight bytes, which say any length a reply has.
const FRAME_HEAD: usize = 9;

/// A frame of a part's reply begun: room for what it is and for its
/// length, which is known once its bytes are written after them.
fn frame_begun(kind: u8) -> Vec<u8> {
    let mut frame = vec![0; FRAME_HEAD];
    frame[0] = kind;
    frame
}

/// The frame whose bytes were written after [`frame_begun`], its length
/// said.
fn frame_ended(mut frame: Vec<u8>) -> Vec<u8> {
    let length = (frame.len() - FRAME_HEAD) as u64;
    frame[1..FRAME_HEAD].copy_from_slice(&length.to_le_bytes());
    frame
}

/// The frame that says how a part ended, in `said`.
fn frame_of_the_end(said: &str) -> Vec<u8> {
    let mut frame = frame_begun(PART_ENDED);
    frame.extend_from_slice(said.as_bytes());
    frame_ended(frame)
}

/// The frame that says that a part's reader is there.
pub(crate) fn frame_of_one_there() -> Bytes {
    Bytes::from(frame_begun(PART_THERE))
}

/// What an asker says it accepts to have its answer in each form.
const NAMED: [(&str, Form); 5] = [
    ("application/json", Form::Whole),
    ("application/x-ndjson", Form::Lines),
    ("application/vnd.apache.arrow.stream", Form::Arrow),
    ("text/csv", Form::Csv),
    ("application/vnd.apache.parquet", Form::Parquet),
];

impl Form {
    /// The form for a request's `Accept` headers: the first they name that
    /// is one of the five, in the order they name them, and JSON sent whole
    /// when they name none. A type named with `q=0` is one the asker will
    /// not take, and is passed over; no other weight is read.
    pub fn accepted<'a>(accepts: impl IntoIterator<Item = &'a str>) -> Form {
        for accept in accepts {
            for range in accept.split(',') {
                let mut parts = range.split(';');
                let media = parts.next().unwrap_or("").trim();
                let refused = parts.any(|part| part.trim().strip_prefix("q=").is_some_and(|q| q.trim().parse::<f32>() == Ok(0.0)));
                if refused {
                    continue;
                }
                if let Some((_, form)) = NAMED.iter().find(|(name, _)| media.eq_ignore_ascii_case(name)) {
                    return *form;
                }
            }
        }
        Form::Whole
    }

    /// What a reply in this form says it is.
    pub fn content_type(self) -> &'static str {
        match self {
            Form::Whole => "application/json",
            Form::Lines => "application/x-ndjson",
            Form::Arrow => "application/vnd.apache.arrow.stream",
            Form::Csv => "text/csv; charset=utf-8; header=present",
            Form::Parquet => "application/vnd.apache.parquet",
            Form::Part => "application/vnd.siglake.part",
        }
    }

    /// Whether what went wrong after the first rows were sent can be said
    /// in the reply itself. Where it cannot, the reply is ended short.
    pub fn says_what_went_wrong(self) -> bool {
        matches!(self, Form::Whole | Form::Lines | Form::Part)
    }

    /// What a reply in this form ends with when `said`, which says what
    /// went wrong, is the last of it: for a form that has a place for that
    /// ([`Form::says_what_went_wrong`]), after whole parts of its answer.
    /// A line of the lines of JSON, and the last frame of a part's reply,
    /// which follows whole frames wherever the Arrow stream in them stood.
    pub fn last(self, said: &str) -> Bytes {
        match self {
            Form::Part => Bytes::from(frame_of_the_end(said)),
            _ => Bytes::from(format!("{said}\n")),
        }
    }
}

/// An answer being written in one of the forms sent as the rows are read.
pub enum Written {
    Lines,
    Arrow { writer: StreamWriter<Vec<u8>>, sent: SchemaRef },
    Csv { nested: EncoderOptions },
    Parquet { writer: ArrowWriter<Vec<u8>>, sent: SchemaRef },
    Part { writer: StreamWriter<Vec<u8>>, sent: SchemaRef },
}

impl Written {
    /// Begin an answer of `columns`, which `schema` gives the types of, and
    /// what is sent of it before any row: the columns' names for lines of
    /// JSON and for CSV, the schema for an Arrow stream.
    pub fn begin(form: Form, columns: &[String], schema: &SchemaRef) -> Result<(Written, Bytes)> {
        Ok(match form {
            Form::Whole => bail!("an answer sent whole is not written as its rows are read"),
            Form::Lines => {
                let mut first = json!({"columns": columns}).to_string();
                first.push('\n');
                (Written::Lines, Bytes::from(first))
            }
            Form::Arrow => {
                let sent = sent_as(schema);
                let mut writer = StreamWriter::try_new(Vec::new(), &sent)?;
                let first = std::mem::take(writer.get_mut());
                (Written::Arrow { writer, sent }, Bytes::from(first))
            }
            Form::Csv => {
                let mut first = Vec::new();
                for (at, column) in columns.iter().enumerate() {
                    if at > 0 {
                        first.push(b',');
                    }
                    cell(column.as_bytes(), &mut first);
                }
                first.push(b'\n');
                (Written::Csv { nested: EncoderOptions::default() }, Bytes::from(first))
            }
            Form::Parquet => {
                let sent = sent_as(schema);
                let properties = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::default())).build();
                let mut writer = ArrowWriter::try_new(Vec::new(), sent.clone(), Some(properties))?;
                let first = taken(&mut writer)?;
                (Written::Parquet { writer, sent }, first)
            }
            Form::Part => {
                let sent = part_as(schema);
                let compressed = IpcWriteOptions::default().try_with_compression(Some(CompressionType::LZ4_FRAME))?;
                let mut writer = StreamWriter::try_new_with_options(frame_begun(PART_ROWS), &sent, compressed)?;
                let first = frame_ended(std::mem::replace(writer.get_mut(), frame_begun(PART_ROWS)));
                (Written::Part { writer, sent }, Bytes::from(first))
            }
        })
    }

    /// The bytes that follow for the next rows of the answer. For a Parquet
    /// file that is none until as many rows wait as make a row group.
    pub fn rows(&mut self, batch: &RecordBatch) -> Result<Bytes> {
        match self {
            Written::Lines => {
                let mut writer = arrow::json::ArrayWriter::new(br#"{"rows":"#.to_vec());
                writer.write(batch)?;
                writer.finish()?;
                let mut line = writer.into_inner();
                line.extend_from_slice(b"}\n");
                Ok(Bytes::from(line))
            }
            Written::Arrow { writer, sent } => {
                writer.write(&as_sent(batch, sent)?)?;
                Ok(Bytes::from(std::mem::take(writer.get_mut())))
            }
            Written::Part { writer, sent } => {
                writer.write(&as_sent(batch, sent)?)?;
                Ok(Bytes::from(frame_ended(std::mem::replace(writer.get_mut(), frame_begun(PART_ROWS)))))
            }
            Written::Csv { nested } => csv_rows(batch, nested),
            Written::Parquet { writer, sent } => {
                // A Parquet file counts its rows by its columns: of rows without columns it would say
                // that there are none.
                if sent.fields().is_empty() && batch.num_rows() > 0 {
                    bail!("rows without columns are held by no Parquet file, which counts its rows by its columns: an Arrow stream holds them");
                }
                writer.write(&as_sent(batch, sent)?)?;
                if writer.memory_size() >= HELD {
                    writer.flush()?;
                }
                taken(writer)
            }
        }
    }

    /// The bytes that end the answer, of `rows` rows, cut or not at the
    /// most it might have. Lines of JSON say both and what answering took
    /// in their last line, and a Parquet file in its own metadata; an Arrow
    /// stream ends with its mark of the end, and CSV with nothing. A part's
    /// reply ends with both: the mark, in the last frame of its stream, and
    /// what the last line of the lines says, in a frame of its own.
    pub fn end(&mut self, rows: usize, truncated: bool, stats: &Value) -> Result<Bytes> {
        match self {
            Written::Lines => {
                let mut last = json!({"row_count": rows, "truncated": truncated, "stats": stats}).to_string();
                last.push('\n');
                Ok(Bytes::from(last))
            }
            Written::Arrow { writer, .. } => {
                writer.finish()?;
                Ok(Bytes::from(std::mem::take(writer.get_mut())))
            }
            Written::Csv { .. } => Ok(Bytes::new()),
            Written::Part { writer, .. } => {
                writer.finish()?;
                let mut last = frame_ended(std::mem::take(writer.get_mut()));
                last.extend_from_slice(&frame_of_the_end(&json!({"row_count": rows, "truncated": truncated, "stats": stats}).to_string()));
                Ok(Bytes::from(last))
            }
            Written::Parquet { writer, .. } => {
                writer.append_key_value_metadata(KeyValue::new(TRUNCATED.to_string(), truncated.to_string()));
                writer.append_key_value_metadata(KeyValue::new(STATS.to_string(), stats.to_string()));
                writer.finish()?;
                taken(writer)
            }
        }
    }
}

/// What a Parquet writer has written since it was last asked.
fn taken(writer: &mut ArrowWriter<Vec<u8>>) -> Result<Bytes> {
    // What it has written may wait in its own buffer: `sync` moves that on.
    // The bytes are only taken away: the writer counts what it wrote
    // itself, and never reads it back.
    writer.sync()?;
    Ok(Bytes::from(std::mem::take(writer.inner_mut())))
}

/// Whether the rows of `batch` can be written as text, in JSON or not
/// (`json`), or it is the question's fault that they cannot: its times are of
/// a zone that nobody knows, which some functions take as they are given it;
/// or, in JSON, one of its columns has a map whose keys are no text, which is
/// for the question to make so, or for its asker to ask for in another form.
pub(crate) fn as_text_may(batch: &RecordBatch, json: bool) -> std::result::Result<(), crate::Unanswered> {
    /// The first type that `of` is or is made of for which `found` gives something.
    fn first<T>(of: &DataType, found: &impl Fn(&DataType) -> Option<T>) -> Option<T> {
        found(of).or_else(|| match of {
            DataType::Map(item, _) | DataType::List(item) | DataType::LargeList(item) | DataType::ListView(item) | DataType::LargeListView(item) | DataType::FixedSizeList(item, _) => first(item.data_type(), found),
            DataType::Struct(fields) => fields.iter().find_map(|field| first(field.data_type(), found)),
            DataType::Dictionary(_, value) => first(value, found),
            _ => None,
        })
    }
    let unknown_zone = |of: &DataType| match of {
        DataType::Timestamp(_, Some(zone)) if zone.parse::<arrow::array::timezone::Tz>().is_err() => Some(zone.to_string()),
        _ => None,
    };
    let keyed_by = |of: &DataType| match of {
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(entry) => entry.first().map(|key| key.data_type()).filter(|key| !matches!(key, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)).cloned(),
            _ => None,
        },
        _ => None,
    };
    if batch.num_rows() == 0 {
        return Ok(());
    }
    let schema = batch.schema();
    if let Some((column, zone)) = schema.fields().iter().find_map(|field| Some((field.name(), first(field.data_type(), &unknown_zone)?))) {
        return Err(crate::Unanswered::Question(anyhow::anyhow!("the times of the column {column:?} are of the zone {zone:?}, and there is none of that name: name one as 'Europe/Paris' or as '+02:00'")));
    }
    match schema.fields().iter().filter(|_| json).find_map(|field| Some((field.name(), first(field.data_type(), &keyed_by)?))) {
        None => Ok(()),
        Some((column, key)) => Err(crate::Unanswered::Question(anyhow::anyhow!(
            "the column {column:?} has a map whose keys are {key}, and a name in JSON is text: make the map with keys that are (`map([cast(k as varchar)], [v])`), or ask for the answer as an Arrow stream (`Accept: application/vnd.apache.arrow.stream`)"
        ))),
    }
}

/// The schema an Arrow stream or a Parquet file is sent with. Text and
/// bytes that DataFusion made as views (`Utf8View`, `BinaryView`), which
/// `cast(x as varchar)` gives, are sent as `Utf8` and `Binary`: older
/// Arrow libraries read no views. And every column may be without a value:
/// a plan may say a column always has one and give a batch in which it has
/// not, which JSON takes and these two would refuse.
fn sent_as(schema: &SchemaRef) -> SchemaRef {
    let fields: Vec<FieldRef> = schema
        .fields()
        .iter()
        .map(|field| {
            let plain = match field.data_type() {
                DataType::Utf8View => DataType::Utf8,
                DataType::BinaryView => DataType::Binary,
                other => other.clone(),
            };
            Arc::new(field.as_ref().clone().with_data_type(plain).with_nullable(true))
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// The schema a part of a question is sent with: the columns as the
/// part's plan has them, each of the type it has there, since they are put
/// with the other parts' and not read by an asker's own program. What is
/// said beside the schema is kept. Every column may be without a value,
/// as in the two forms above and for their reason.
fn part_as(schema: &SchemaRef) -> SchemaRef {
    let fields: Vec<FieldRef> = schema.fields().iter().map(|field| Arc::new(field.as_ref().clone().with_nullable(true))).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// `batch` with the schema it is sent with. Its rows are as many as the
/// batch says, whatever its columns: a question may ask for rows without
/// columns (`select from`), which no column counts.
fn as_sent(batch: &RecordBatch, sent: &SchemaRef) -> Result<RecordBatch> {
    if batch.num_columns() != sent.fields().len() {
        bail!("rows of {} columns in an answer of {}", batch.num_columns(), sent.fields().len());
    }
    let columns: Vec<ArrayRef> =
        batch.columns().iter().zip(sent.fields()).map(|(column, field)| if column.data_type() == field.data_type() { Ok(column.clone()) } else { arrow::compute::cast(column, field.data_type()) }).collect::<Result<_, _>>()?;
    Ok(RecordBatch::try_new_with_options(sent.clone(), columns, &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())))?)
}

/// The cells of one column of a batch.
enum Cells<'a> {
    /// Text, as it is: most of what a table of logs holds.
    Text(&'a StringArray),
    LargeText(&'a LargeStringArray),
    TextView(&'a StringViewArray),
    /// As text: what `cast(x as varchar)` gives in a question.
    Shown(ArrayFormatter<'a>, Option<NullBuffer>),
    /// As JSON: a list, a struct or a map, as the JSON answers have it.
    Nested(NullableEncoder<'a>),
}

/// The lines of CSV for a batch. A value is the text that casting it to
/// text in a question gives; a list, a struct or a map is JSON. A row's
/// cell without a value is nothing at all, and text that is empty is `""`,
/// so the two can be told apart by a reader that looks.
fn csv_rows(batch: &RecordBatch, nested: &EncoderOptions) -> Result<Bytes> {
    let schema = batch.schema();
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        let as_json = if column.data_type().is_nested() { make_encoder(field, column.as_ref(), nested).ok() } else { None };
        columns.push(match (as_json, column.data_type()) {
            (Some(encoder), _) => Cells::Nested(encoder),
            (None, DataType::Utf8) => Cells::Text(column.as_string()),
            (None, DataType::LargeUtf8) => Cells::LargeText(column.as_string()),
            (None, DataType::Utf8View) => Cells::TextView(column.as_string_view()),
            (None, _) => Cells::Shown(ArrayFormatter::try_new(column.as_ref(), &DEFAULT_FORMAT_OPTIONS)?, column.logical_nulls()),
        });
    }
    let (mut out, mut value, mut text) = (Vec::with_capacity(batch.num_rows() * 16 * columns.len().max(1)), Vec::new(), String::new());
    for row in 0..batch.num_rows() {
        for (at, cells) in columns.iter_mut().enumerate() {
            if at > 0 {
                out.push(b',');
            }
            match cells {
                Cells::Text(text) if text.is_valid(row) => cell(text.value(row).as_bytes(), &mut out),
                Cells::LargeText(text) if text.is_valid(row) => cell(text.value(row).as_bytes(), &mut out),
                Cells::TextView(text) if text.is_valid(row) => cell(text.value(row).as_bytes(), &mut out),
                Cells::Text(_) | Cells::LargeText(_) | Cells::TextView(_) => {}
                Cells::Nested(encoder) => {
                    if !encoder.is_null(row) {
                        value.clear();
                        encoder.encode(row, &mut value);
                        cell(&value, &mut out);
                    }
                }
                Cells::Shown(shown, nulls) => {
                    if !nulls.as_ref().is_some_and(|nulls| nulls.is_null(row)) {
                        text.clear();
                        shown.value(row).write(&mut text)?;
                        cell(text.as_bytes(), &mut out);
                    }
                }
            }
        }
        out.push(b'\n');
    }
    Ok(Bytes::from(out))
}

/// A cell of CSV that has a value: as it is, or between quotes with its
/// own quotes doubled where it has a comma, a quote or the end of a line
/// in it, and `""` where it is empty.
fn cell(value: &[u8], out: &mut Vec<u8>) {
    let quoted = |byte: &u8| matches!(byte, b'"' | b',' | b'\n' | b'\r');
    // Thirty-two bytes are looked at together, with no way out between
    // them: that is a loop the compiler makes one comparison of.
    let mut together = value.chunks_exact(32);
    let as_it_is = together.by_ref().all(|bytes| !bytes.iter().fold(false, |any, byte| any | quoted(byte))) && !together.remainder().iter().any(quoted);
    if value.is_empty() {
        out.extend_from_slice(b"\"\"");
    } else if as_it_is {
        out.extend_from_slice(value);
    } else {
        out.push(b'"');
        let mut rest = value;
        while let Some(at) = rest.iter().position(|&byte| byte == b'"') {
            // Up to a quote and the quote itself, and then the quote again.
            out.extend_from_slice(&rest[..=at]);
            out.push(b'"');
            rest = &rest[at + 1..];
        }
        out.extend_from_slice(rest);
        out.push(b'"');
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use arrow::array::{BinaryViewArray, BooleanArray, DictionaryArray, FixedSizeBinaryArray, Float64Array, Int32Array, Int64Array, ListArray, StringArray, StringViewArray, StructArray, TimestampMicrosecondArray};
    use arrow::datatypes::{Field, Int32Type, Int64Type};

    /// CSV as RFC 4180 has it, read back: each row's cells, `None` for a
    /// cell that is nothing at all and `Some` for one between quotes or
    /// with anything in it.
    pub(crate) fn csv_read(text: &str) -> Vec<Vec<Option<String>>> {
        let (mut rows, mut row, mut bytes) = (Vec::new(), Vec::new(), text.chars().peekable());
        let mut cell: Option<String> = None;
        while let Some(c) = bytes.next() {
            match c {
                '"' if cell.is_none() => {
                    let mut quoted = String::new();
                    loop {
                        match bytes.next().expect("a quote that closes") {
                            '"' if bytes.peek() == Some(&'"') => {
                                bytes.next();
                                quoted.push('"');
                            }
                            '"' => break,
                            other => quoted.push(other),
                        }
                    }
                    cell = Some(quoted);
                }
                ',' => row.push(cell.take()),
                '\n' => {
                    row.push(cell.take());
                    rows.push(std::mem::take(&mut row));
                }
                other => cell.get_or_insert_with(String::new).push(other),
            }
        }
        assert!(row.is_empty() && cell.is_none(), "the last line ends");
        rows
    }

    /// Rows of every kind of column a table has, and of the views a
    /// question makes: `rows` of them from `from`.
    fn batch(from: i64, rows: usize) -> RecordBatch {
        let numbers: Vec<i64> = (from..from + rows as i64).collect();
        let n: ArrayRef = Arc::new(Int64Array::from(numbers.clone()));
        let maybe: ArrayRef = Arc::new(Int32Array::from(numbers.iter().map(|n| (n % 3 != 0).then_some(*n as i32)).collect::<Vec<_>>()));
        let half: ArrayRef = Arc::new(Float64Array::from(numbers.iter().map(|n| *n as f64 / 2.0).collect::<Vec<_>>()));
        let even: ArrayRef = Arc::new(BooleanArray::from(numbers.iter().map(|n| n % 2 == 0).collect::<Vec<_>>()));
        let text: ArrayRef = Arc::new(StringArray::from(
            numbers
                .iter()
                .map(|n| match n % 5 {
                    0 => None,
                    1 => Some(String::new()),
                    2 => Some(format!("plain {n}")),
                    3 => Some(format!("a comma, a \"quote\" and {n}")),
                    _ => Some(format!("two lines\r\nof {n} \u{3b1}\u{3b2}")),
                })
                .collect::<Vec<_>>(),
        ));
        let view: ArrayRef = Arc::new(StringViewArray::from(numbers.iter().map(|n| (n % 4 != 0).then(|| format!("a view of {n}, longer than twelve bytes"))).collect::<Vec<_>>()));
        let bytes_view: ArrayRef = Arc::new(BinaryViewArray::from_iter(numbers.iter().map(|n| Some(n.to_be_bytes().to_vec()))));
        let id: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(numbers.iter().map(|n| Some(n.to_be_bytes())), 8).unwrap());
        let at: ArrayRef = Arc::new(TimestampMicrosecondArray::from(numbers.iter().map(|n| 1_766_000_000_000_000 + n * 1_000_001).collect::<Vec<_>>()).with_timezone("UTC"));
        let service: ArrayRef = Arc::new(numbers.iter().map(|n| Some(["cart", "pay", "search"][(*n % 3) as usize])).collect::<DictionaryArray<Int32Type>>());
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(numbers.iter().map(|n| (n % 4 != 1).then(|| vec![Some(*n), None, Some(n + 1)]))));
        let pair: ArrayRef = Arc::new(StructArray::from(vec![
            (Arc::new(Field::new("key", DataType::Utf8, false)), Arc::new(StringArray::from(numbers.iter().map(|n| format!("k{n}")).collect::<Vec<_>>())) as ArrayRef),
            (Arc::new(Field::new("value", DataType::Int64, true)), Arc::new(Int64Array::from(numbers.iter().map(|n| (n % 2 == 0).then_some(*n)).collect::<Vec<_>>())) as ArrayRef),
        ]));
        RecordBatch::try_from_iter([("n", n), ("maybe", maybe), ("half", half), ("even", even), ("text", text), ("view", view), ("bytes_view", bytes_view), ("id", id), ("at", at), ("service", service), ("list", list), ("pair", pair)]).unwrap()
    }

    fn names(batch: &RecordBatch) -> Vec<String> {
        batch.schema().fields().iter().map(|field| field.name().clone()).collect()
    }

    /// An answer of `batches` written in `form`: each part as it was given.
    fn written(form: Form, batches: &[RecordBatch], truncated: bool) -> Vec<Bytes> {
        let (mut written, first) = Written::begin(form, &names(&batches[0]), &batches[0].schema()).unwrap();
        let mut parts = vec![first];
        let mut rows = 0;
        for batch in batches.iter().filter(|batch| batch.num_rows() > 0) {
            parts.push(written.rows(batch).unwrap());
            rows += batch.num_rows();
        }
        parts.push(written.end(rows, truncated, &json!({"elapsed_ms": 1.5})).unwrap());
        parts
    }

    /// The rows of batches as the JSON answers have them.
    pub(crate) fn as_json(batches: &[RecordBatch]) -> Vec<Value> {
        let mut writer = arrow::json::ArrayWriter::new(Vec::new());
        writer.write_batches(&batches.iter().collect::<Vec<_>>()).unwrap();
        writer.finish().unwrap();
        let rows = writer.into_inner();
        if rows.is_empty() {
            return Vec::new();
        }
        serde_json::from_slice(&rows).unwrap()
    }

    pub(crate) fn arrow_read(stream: &[u8]) -> (SchemaRef, Vec<RecordBatch>) {
        let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(stream), None).unwrap();
        (reader.schema(), reader.map(|batch| batch.unwrap()).collect())
    }

    pub(crate) fn parquet_read(file: Vec<u8>) -> (SchemaRef, Vec<RecordBatch>, Vec<(String, Option<String>)>, usize) {
        let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file)).unwrap();
        let metadata = builder.metadata().clone();
        let said = metadata.file_metadata().key_value_metadata().into_iter().flatten().map(|said| (said.key.clone(), said.value.clone())).collect();
        let schema = builder.schema().clone();
        (schema, builder.build().unwrap().map(|batch| batch.unwrap()).collect(), said, metadata.num_row_groups())
    }

    #[test]
    fn the_form_is_the_first_the_asker_names_that_there_is() {
        let of = |accepts: &[&str]| Form::accepted(accepts.iter().copied());
        assert_eq!(of(&[]), Form::Whole);
        assert_eq!(of(&["*/*"]), Form::Whole);
        assert_eq!(of(&["application/json"]), Form::Whole);
        assert_eq!(of(&["application/x-ndjson"]), Form::Lines);
        assert_eq!(of(&["application/vnd.apache.arrow.stream"]), Form::Arrow);
        assert_eq!(of(&["text/csv"]), Form::Csv);
        assert_eq!(of(&["Text/CSV; charset=utf-8"]), Form::Csv);
        assert_eq!(of(&["application/vnd.apache.parquet"]), Form::Parquet);
        // The first of them that is known, in the order they are named and whatever else is named.
        assert_eq!(of(&["text/html, */*;q=0.8, text/csv;q=0.5, application/json"]), Form::Csv);
        assert_eq!(of(&["application/json, application/x-ndjson"]), Form::Whole);
        assert_eq!(of(&["text/html", "application/vnd.apache.parquet , text/csv"]), Form::Parquet);
        // One the asker will not take is passed over.
        assert_eq!(of(&["text/csv;q=0, application/x-ndjson"]), Form::Lines);
        assert_eq!(of(&["text/csv; q=0.0"]), Form::Whole);
        // None that is known: JSON, whole.
        assert_eq!(of(&["text/html, image/png"]), Form::Whole);
        for (name, form) in NAMED {
            assert!(form.content_type().starts_with(name), "{name}");
            assert_eq!(form.says_what_went_wrong(), matches!(form, Form::Whole | Form::Lines));
        }
        assert!(Written::begin(Form::Whole, &[], &Arc::new(Schema::empty())).is_err());
    }

    #[test]
    fn csv_has_each_value_as_text_and_tells_no_value_from_empty_text() {
        let batches = [batch(0, 40), batch(40, 3)];
        let parts = written(Form::Csv, &batches, false);
        // The names, a part for each batch, and nothing to end with.
        assert_eq!((parts.len(), parts[3].len()), (4, 0));
        let text = String::from_utf8(parts.concat()).unwrap();
        assert!(text.starts_with("n,maybe,half,even,text,view,bytes_view,id,at,service,list,pair\n"), "{text}");
        let read = csv_read(&text);
        assert_eq!(read.len(), 1 + 43);
        let json = as_json(&batches);
        // What casting each column to text gives, which is what a question's own cast does.
        let whole = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        let cast = |column: &str| arrow::compute::cast(whole.column_by_name(column).unwrap(), &DataType::Utf8).unwrap();
        for (at, cells) in read[1..].iter().enumerate() {
            let n = at as i64;
            assert_eq!(cells.len(), 12);
            assert_eq!(cells[0].as_deref(), Some(n.to_string().as_str()));
            assert_eq!(cells[1], (n % 3 != 0).then(|| n.to_string()));
            assert_eq!(cells[3].as_deref(), Some(if n % 2 == 0 { "true" } else { "false" }));
            // No value is nothing at all, and empty text is a pair of quotes: read back as told apart.
            let text = match n % 5 {
                0 => None,
                1 => Some(String::new()),
                2 => Some(format!("plain {n}")),
                3 => Some(format!("a comma, a \"quote\" and {n}")),
                _ => Some(format!("two lines\r\nof {n} \u{3b1}\u{3b2}")),
            };
            assert_eq!(cells[4], text);
            assert_eq!(cells[5], (n % 4 != 0).then(|| format!("a view of {n}, longer than twelve bytes")));
            assert_eq!(cells[9].as_deref(), Some(["cart", "pay", "search"][(n % 3) as usize]));
            for (cell, column) in [(2, "half"), (8, "at")] {
                let cast = cast(column);
                assert_eq!(cells[cell].as_deref(), Some(arrow::array::AsArray::as_string::<i32>(&cast).value(at)), "{column}");
            }
            // Bytes are hexadecimal, as the JSON answers have them.
            let hex = format!("{n:016x}");
            assert_eq!((cells[6].as_deref(), cells[7].as_deref()), (Some(hex.as_str()), Some(hex.as_str())));
            assert_eq!((json[at]["bytes_view"].as_str(), json[at]["id"].as_str()), (Some(hex.as_str()), Some(hex.as_str())));
            // A list and a struct are the JSON the JSON answers have for them.
            for (cell, column) in [(10, "list"), (11, "pair")] {
                let nested = cells[cell].as_ref().map(|nested| serde_json::from_str::<Value>(nested).unwrap());
                assert_eq!(nested.as_ref(), json[at].get(column), "{column} of row {at}");
            }
        }
        assert_eq!(read[1][7].as_deref(), Some("0000000000000000"));
        assert!(read[1][8].as_deref().unwrap().starts_with("2025-12-17T"), "{:?}", read[1][8]);
        assert_eq!(read[1 + 2][10].as_deref(), Some("[2,null,3]"));
        assert_eq!((read[1 + 2][11].as_deref(), read[1 + 3][11].as_deref()), (Some(r#"{"key":"k2","value":2}"#), Some(r#"{"key":"k3"}"#)));
        // In the bytes themselves: no value, then empty text.
        let lines: Vec<&str> = text.split('\n').collect();
        assert!(lines[1].starts_with("0,,0.0,true,,,"), "{}", lines[1]);
        assert!(lines[2].starts_with("1,1,0.5,false,\"\",\"a view of 1, longer than twelve bytes\","), "{}", lines[2]);
        // No row at all: the names alone. A name is a cell as any other.
        let none = written(Form::Csv, &[batch(0, 0)], false).concat();
        assert_eq!(csv_read(std::str::from_utf8(&none).unwrap()).len(), 1);
        let (_, first) = Written::begin(Form::Csv, &["a,b".to_string(), String::new(), "c".to_string()], &Arc::new(Schema::empty())).unwrap();
        assert_eq!(&first[..], b"\"a,b\",\"\",c\n");
    }

    #[test]
    fn an_arrow_stream_and_a_parquet_file_hold_the_rows_as_they_were() {
        let batches = [batch(0, 500), batch(500, 1), batch(501, 300)];
        let json = as_json(&batches);
        let plain = |schema: &Schema| {
            for field in schema.fields() {
                assert!(field.is_nullable(), "{field}");
                assert!(!matches!(field.data_type(), DataType::Utf8View | DataType::BinaryView), "{field}");
            }
            assert_eq!((schema.field_with_name("view").unwrap().data_type(), schema.field_with_name("bytes_view").unwrap().data_type()), (&DataType::Utf8, &DataType::Binary));
        };
        // An Arrow stream: its schema first, a part for each batch, and its end.
        let parts = written(Form::Arrow, &batches, true);
        assert!(parts.iter().all(|part| !part.is_empty()) && parts.len() == 5);
        assert_eq!(&parts[4][..], &[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0]);
        let (schema, read) = arrow_read(&parts.concat());
        plain(&schema);
        assert_eq!(read.iter().map(|batch| batch.num_rows()).collect::<Vec<_>>(), vec![500, 1, 300]);
        assert_eq!(as_json(&read), json);
        assert_eq!(schema.field_with_name("service").unwrap().data_type(), batches[0].schema().field_with_name("service").unwrap().data_type());
        // With no row: the schema and the end, and a reader has the columns.
        let none = written(Form::Arrow, &[batch(0, 0)], false);
        let (schema, read) = arrow_read(&none.concat());
        assert_eq!((none.len(), schema.fields().len(), read.len()), (2, 12, 0));
        // Rows without columns, which a question may ask for (`select from`): as many of them, counted
        // by nothing but the batch they came in.
        let bare = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &RecordBatchOptions::new().with_row_count(Some(7))).unwrap();
        let (schema, read) = arrow_read(&written(Form::Arrow, std::slice::from_ref(&bare), false).concat());
        assert_eq!((schema.fields().len(), read.iter().map(|batch| batch.num_rows()).collect::<Vec<_>>()), (0, vec![7]));
        // Without its end a stream is the first of an answer, and a reader that asks for the end is told there is none.
        let short = [&parts[0][..], &parts[1][..], &parts[2][..parts[2].len() / 2]].concat();
        let mut reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(&short[..]), None).unwrap();
        assert!(reader.next().unwrap().is_ok());
        assert!(reader.next().unwrap().is_err());

        // A Parquet file: the same rows, and what the answer was in its own metadata.
        let parts = written(Form::Parquet, &batches, true);
        let (schema, read, said, groups) = parquet_read(parts.concat());
        plain(&schema);
        assert_eq!(as_json(&read), json);
        assert_eq!(groups, 1);
        assert!(said.contains(&(TRUNCATED.to_string(), Some("true".to_string()))) && said.contains(&(STATS.to_string(), Some(r#"{"elapsed_ms":1.5}"#.to_string()))), "{said:?}");
        let none = written(Form::Parquet, &[batch(0, 0)], false);
        let (schema, read, said, _) = parquet_read(none.concat());
        assert_eq!((schema.fields().len(), read.iter().map(|batch| batch.num_rows()).sum::<usize>()), (12, 0));
        assert!(said.contains(&(TRUNCATED.to_string(), Some("false".to_string()))));
        // Without its end it is no Parquet file at all.
        let short = parts[..parts.len() - 1].concat();
        assert!(parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(Bytes::from(short)).is_err());
        // Rows without columns are held by no Parquet file, which counts its rows by its columns and would
        // say that there are none: refused in words. None of them is a file of no rows, as of any columns.
        let (mut file, _) = Written::begin(Form::Parquet, &[], &bare.schema()).unwrap();
        let why = file.rows(&bare).err().map(|why| why.to_string());
        assert!(why.as_deref().is_some_and(|why| why.starts_with("rows without columns")), "{why:?}");
        let (mut file, first) = Written::begin(Form::Parquet, &[], &bare.schema()).unwrap();
        let rest = [file.rows(&bare.slice(0, 0)).unwrap(), file.end(0, false, &json!({})).unwrap()];
        let (schema, read, _, _) = parquet_read([&first[..], &rest[0][..], &rest[1][..]].concat());
        assert_eq!((schema.fields().len(), read.iter().map(|batch| batch.num_rows()).sum::<usize>()), (0, 0));
    }

    /// A part's reply read as the reader that asked for the part reads
    /// it: the bytes of its Arrow stream, out of the frames that hold them,
    /// and what its last frame says of how the part ended, where it has
    /// that frame. `Err` for what is no whole frame, and for a frame after
    /// the last.
    pub(crate) fn frames_of(reply: &[u8]) -> Result<(Vec<u8>, Option<String>), String> {
        let (mut stream, mut ended, mut rest) = (Vec::new(), None, reply);
        while !rest.is_empty() {
            if let Some(after) = rest.strip_prefix(&frame_of_one_there()[..]) {
                rest = after;
                continue;
            }
            if ended.is_some() {
                return Err("a frame after the one that says how the part ended".to_string());
            }
            if rest.len() < FRAME_HEAD {
                return Err(format!("a frame is begun and not said: {} bytes of it", rest.len()));
            }
            let length = u64::from_le_bytes(rest[1..FRAME_HEAD].try_into().unwrap());
            let Some(held) = usize::try_from(length).ok().filter(|length| *length <= rest.len() - FRAME_HEAD) else {
                return Err(format!("a frame of {length} bytes has {} of them", rest.len() - FRAME_HEAD));
            };
            let (frame, after) = rest[FRAME_HEAD..].split_at(held);
            match rest[0] {
                PART_ROWS => stream.extend_from_slice(frame),
                PART_ENDED => ended = Some(String::from_utf8(frame.to_vec()).map_err(|err| err.to_string())?),
                other => return Err(format!("a frame of the kind {other}, which is none")),
            }
            rest = after;
        }
        Ok((stream, ended))
    }

    /// [`frames_of`] a reply that is whole frames.
    pub(crate) fn frames(reply: &[u8]) -> (Vec<u8>, Option<String>) {
        frames_of(reply).unwrap_or_else(|why| panic!("{why}"))
    }

    #[test]
    fn a_part_of_a_question_is_sent_as_its_plan_has_it_and_says_how_it_ended() {
        let batches = [batch(0, 500), batch(500, 1), batch(501, 300)];
        let said = std::collections::HashMap::from([("siglake.part.terms".to_string(), "3 parts".to_string())]);
        let schema: SchemaRef = Arc::new(batches[0].schema().as_ref().clone().with_metadata(said.clone()));
        let (mut written, first) = Written::begin(Form::Part, &[], &schema).unwrap();
        let mut parts = vec![first];
        for batch in &batches {
            parts.push(written.rows(batch).unwrap());
        }
        parts.push(written.end(801, false, &json!({"elapsed_ms": 1.5})).unwrap());
        // Each part of the reply is whole frames: the reader that asked reads them as they come.
        for part in &parts {
            frames(part);
        }
        let (stream, ended) = frames(&parts.concat());
        // How it ended is the last of it, as the last line of the lines of JSON says it.
        let ended: Value = serde_json::from_str(&ended.unwrap()).unwrap();
        assert_eq!(ended, json!({"row_count": 801, "truncated": false, "stats": {"elapsed_ms": 1.5}}));
        let lines = Written::begin(Form::Lines, &[], &schema).unwrap().0.end(801, false, &json!({"elapsed_ms": 1.5})).unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&lines).unwrap(), ended);
        // The stream is whole, with its own end, and says beside its schema what was said there.
        assert_eq!(&stream[stream.len() - 8..], &[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0]);
        let (sent, read) = arrow_read(&stream);
        assert_eq!(sent.metadata(), &said);
        // The columns are of the types the plan has them in, views and all: they are put with the other
        // parts', and no asker's program reads them. Each may be without a value.
        for (sent, planned) in sent.fields().iter().zip(batches[0].schema().fields()) {
            assert_eq!((sent.name(), sent.data_type(), sent.is_nullable()), (planned.name(), planned.data_type(), true));
        }
        assert_eq!((sent.field_with_name("view").unwrap().data_type(), sent.field_with_name("bytes_view").unwrap().data_type()), (&DataType::Utf8View, &DataType::BinaryView));
        assert_eq!(read.iter().map(|batch| batch.num_rows()).collect::<Vec<_>>(), vec![500, 1, 300]);
        assert_eq!(as_json(&read), as_json(&batches));
        for (read, batch) in read.iter().zip(&batches) {
            assert_eq!(read.columns(), batch.columns());
        }
        // Its buffers are compressed: text that says the same thing over and over is a fraction of itself.
        let long: ArrayRef = Arc::new(StringArray::from((0..4000).map(|n| format!("the state of group {} is long and much like the last", n % 7)).collect::<Vec<_>>()));
        let long = RecordBatch::try_from_iter([("state", long)]).unwrap();
        let sizes: Vec<usize> = [Form::Arrow, Form::Part].into_iter().map(|form| written_of(form, std::slice::from_ref(&long)).concat().len()).collect();
        assert!(sizes[1] * 4 < sizes[0], "{sizes:?}");
        let (stream, _) = frames(&written_of(Form::Part, std::slice::from_ref(&long)).concat());
        assert_eq!(arrow_read(&stream).1[0].columns(), long.columns());
        // No row at all: the schema, the stream's end, and how it ended.
        let (mut written, first) = Written::begin(Form::Part, &[], &schema).unwrap();
        let (stream, ended) = frames(&[first, written.end(0, false, &json!({})).unwrap()].concat());
        let (sent, read) = arrow_read(&stream);
        assert_eq!((sent.fields().len(), read.len()), (12, 0));
        assert_eq!(serde_json::from_str::<Value>(&ended.unwrap()).unwrap(), json!({"row_count": 0, "truncated": false, "stats": {}}));
    }

    /// [`written`], as one of the forms that has no row to leave out.
    fn written_of(form: Form, batches: &[RecordBatch]) -> Vec<Bytes> {
        written(form, batches, false)
    }

    #[test]
    fn what_went_wrong_is_the_last_of_a_reply_that_has_a_place_for_it() {
        assert!(Form::Part.says_what_went_wrong() && Form::Lines.says_what_went_wrong() && !Form::Arrow.says_what_went_wrong());
        // The last line of the lines of JSON.
        assert_eq!(&Form::Lines.last(r#"{"error":"no more memory","kind":"memory"}"#)[..], &b"{\"error\":\"no more memory\",\"kind\":\"memory\"}\n"[..]);
        // The last frame of a part's reply, after whatever whole frames came before it: a part that
        // failed after its first rows says so, and how.
        let rows = batch(0, 40);
        let (mut written, first) = Written::begin(Form::Part, &[], &rows.schema()).unwrap();
        let reply = [first, written.rows(&rows).unwrap(), Form::Part.last(r#"{"error":"no more memory","kind":"memory"}"#)].concat();
        let (stream, ended) = frames(&reply);
        assert_eq!(ended.as_deref(), Some(r#"{"error":"no more memory","kind":"memory"}"#));
        // What came before it is read as far as it came: the stream has no end of its own.
        assert_eq!(arrow_read(&stream).1.iter().map(|batch| batch.num_rows()).sum::<usize>(), 40);
        assert_ne!(&stream[stream.len() - 8..], &[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0]);
        // A reply that was cut short has no such frame, wherever it was cut: after whole frames, where
        // it reads as one that ended without a word, and within one, where it is no frame.
        let short = [Written::begin(Form::Part, &[], &rows.schema()).unwrap().1, Written::begin(Form::Part, &[], &rows.schema()).unwrap().0.rows(&rows).unwrap()].concat();
        assert_eq!(frames(&short).1, None);
        assert!(frames_of(&reply[..reply.len() - 3]).is_err());
        // No name an asker gives asks for the form.
        assert_eq!(Form::accepted(["application/vnd.siglake.part"]), Form::Whole);
        assert_eq!(Form::Part.content_type(), "application/vnd.siglake.part");
    }

    #[test]
    fn no_more_of_a_parquet_file_is_held_than_may_be() {
        // Text that compresses little, so that what waits is near what was given: 2 MiB a batch, 64 MiB in all.
        const LETTERS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut row = || {
            let mut text = String::with_capacity(1030);
            while text.len() < 1024 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                for shift in (0..60).step_by(6) {
                    text.push(LETTERS[((state >> shift) & 63) as usize] as char);
                }
            }
            text
        };
        let batches: Vec<RecordBatch> = (0..32)
            .map(|_| {
                let text: ArrayRef = Arc::new(StringArray::from((0..2048).map(|_| row()).collect::<Vec<_>>()));
                RecordBatch::try_from_iter([("text", text)]).unwrap()
            })
            .collect();
        let (mut written, first) = Written::begin(Form::Parquet, &["text".to_string()], &batches[0].schema()).unwrap();
        let (mut file, mut sent_before_the_end, mut most) = (first.to_vec(), 0, 0);
        for batch in &batches {
            let part = written.rows(batch).unwrap();
            sent_before_the_end += usize::from(!part.is_empty());
            file.extend_from_slice(&part);
            let Written::Parquet { writer, .. } = &written else { unreachable!() };
            most = most.max(writer.memory_size());
        }
        // Row groups were sent on the way, and what waited was never much past the most.
        assert!(sent_before_the_end >= 2, "{sent_before_the_end}");
        assert!(most < HELD + (4 << 20), "{most}");
        file.extend_from_slice(&written.end(32 * 2048, false, &json!({})).unwrap());
        let (_, read, _, groups) = parquet_read(file);
        assert!(groups >= 3, "{groups}");
        let read = arrow::compute::concat_batches(&read[0].schema(), &read).unwrap();
        let whole = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(read.column(0).as_ref(), whole.column(0).as_ref());
    }
}
