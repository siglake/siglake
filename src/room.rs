//! How much of a request one batch of rows holds.
//!
//! What a request says once is written in every row under it: a resource's
//! service name, a scope's name, a metric's unit, and in the events table
//! the whole resource. So a request's rows are not bounded by its bytes:
//! two megabytes, a name of 4,096 bytes over a million empty records, are
//! four gigabytes of one column. An Arrow column counts its bytes and its
//! entries in 32 bits, and one filled past that is none: the ends of its
//! later strings wrap, and what reads them reads memory that is not
//! theirs. What a batch keeps once, a resource's attributes, is once in its
//! file too. But whoever reads the file has it in every row again, and so
//! rows are read, and put together of several files, by what they hold then
//! ([`rows_at_once`]).
//!
//! So a decoder lets each row in by the most it may add to any column, and
//! ends before the first there may be no room for ([`Room`]). The worker
//! writes the rows it has and goes on from that one, and the files are one
//! commit. That asks one comparison of a row. And a request whose rows
//! would be written for minutes, or that has a row no column could hold, is
//! refused before it is logged or answered. Nearly every request is known
//! to be neither by what its framing says ([`plain`]). What may be is
//! measured by what the decoders make of it, each of its parts once
//! ([`too_large`]).

use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::basic::{Encoding, Type};
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::ChunkReader;
use parquet::file::serialized_reader::SerializedPageReader;

use crate::batch::Shape;
use crate::otlp::Rows;
use crate::pb::{put_bytes, Reader, Value};

/// The most a column of a batch may hold, of bytes and of entries: what its
/// offsets can count.
pub const COLUMN_BYTES: usize = i32::MAX as usize;

/// The most the columns of a batch hold together, but for a batch of one
/// row. A full batch of ordinary rows (`--batch-mb`, half a gigabyte of
/// requests) comes to less. What a worker takes of the server's memory to
/// write one is several times this; `docs/running.md` says how much.
pub const BATCH_BYTES: usize = 1 << 30;

/// The most the columns of a batch hold whose requests were so many bytes as
/// they were `sent`, where any batch's hold `most`: as much, and a quarter of
/// the most beside.
///
/// Ordinary rows come to about what was sent. But what a request says once
/// stands in every row under it, and a link that says nothing is two bytes
/// of a request and 42 of the columns: a request of two megabytes was four
/// batches of a gigabyte. A worker takes some three times what the columns
/// hold to write them, and for the next batch has not given all of it back:
/// that was more than the 3 GiB a worker is to have, the server was ended
/// once it had answered, and again at every start, by its own log. Cut at a
/// quarter, such a request takes no more of a worker than others do.
pub fn may_hold(sent: usize, most: usize) -> usize {
    most.min(sent.saturating_add(most / 4))
}

/// The most the rows of one request may repeat of what the request says
/// once, as their columns hold it: 128 KiB in each of 1,048,576 rows, the
/// most a request holds unless told otherwise. What a row says itself is
/// written once, and is not in this.
pub const MOST_REPEATED: u64 = 128 << 30;

/// The most one row holds, all its columns together: what a column's offsets
/// can count, less what a page of a Parquet file adds to a value that is
/// alone in it. A page's length is a number of 32 bits too, compressed or
/// not, and nothing cuts a value in two. (LZ4 makes what it cannot compress
/// a 255th longer, which is 8 MiB of the longest.)
pub const ROW_BYTES: usize = COLUMN_BYTES - (16 << 20);

/// What a row adds to a column beside anything the request says of it: the
/// names a row of the events table is written with, a metric's kind.
const EACH_ROW: usize = 1 << 10;

/// What a request's framing says of its rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counted {
    pub rows: u64,
    /// The bytes that stand around the rows, a resource's, a scope's and a
    /// metric's, each as often as it has rows under it.
    pub repeated: u64,
    /// The bytes of the longest row, and the most that one resource, scope or
    /// metric says around one.
    longest: usize,
    around: usize,
}

impl Counted {
    /// `rows` more, under `bytes` said once.
    #[inline]
    pub(crate) fn under(&mut self, rows: u64, bytes: usize) {
        self.repeated = self.repeated.saturating_add(rows.saturating_mul(bytes as u64));
        self.around = self.around.max(bytes);
    }

    /// One more.
    #[inline]
    pub(crate) fn row(&mut self, row: &[u8]) {
        self.rows += 1;
        self.longest = self.longest.max(row.len());
    }
}

/// The bytes one byte of a request may be in the columns: of what stands
/// around its rows, and of a row. Text is copied, and at the most written as
/// JSON with six bytes for one (`\u0001`). The events table writes everything
/// as JSON, and what plain JSON loses once more with its type beside it: an
/// empty value of two bytes is 128 there, and a decimal of eleven some 700.
/// An exemplar or a link that says nothing is two bytes of a row and up to
/// [`ENTRY`] of its columns; and the count of a histogram's bucket may be one
/// and is eight.
const fn grows(shape: Shape) -> (usize, usize) {
    match shape {
        Shape::Otel => (6, 6),
        Shape::Traces | Shape::Metrics => (6, ENTRY / 2 + 8),
        Shape::Events => (EVENTS_GROW, EVENTS_GROW),
    }
}

/// The same in the events table, of either.
pub(crate) const EVENTS_GROW: usize = 100;

/// The most an exemplar, a link or an event of a span is in its columns
/// beside its text and its attributes.
const ENTRY: usize = 64;

/// What an entry of a map counts at the least where a request is measured,
/// though it is two bytes that say nothing and some eight of a batch. That
/// is what one takes while its file is written, and as long as so much text
/// takes: 125,000,000 of them, said once by a resource, were 19 GB and nine
/// seconds for each row under it. So the rows of a request have no more of
/// them than a column's offsets could count, 2^31.
const MAP_ENTRY: usize = 64;
pub(crate) const ENTRY_BESIDE: usize = MAP_ENTRY - 8;

/// What the rows held come to where a request is measured.
fn weighs(rows: &Rows) -> usize {
    rows.bytes() + rows.beside()
}

/// The fields that lead from a request down to its rows.
fn levels(shape: Shape) -> &'static [&'static [u32]] {
    match shape {
        Shape::Otel | Shape::Events | Shape::Traces => &[&[1], &[2], &[2]],
        Shape::Metrics => &[&[1], &[2], &[2], &[5, 7, 9, 10, 11], &[1]],
    }
}

/// The most a row of `own` bytes adds to the columns with `around` bytes
/// standing around it.
#[inline]
pub(crate) fn adds(shape: Shape, around: usize, own: usize) -> usize {
    let (of_around, of_own) = grows(shape);
    around * of_around + own * of_own + EACH_ROW
}

/// The same by what the row holds, and so nearer: the text of a log record
/// is written as it is, and is no more than three bytes for one, where it is
/// not UTF-8; and the exemplars and links of a row are counted. Each byte
/// that is not of these is `least` or more.
fn row_adds(shape: Shape, row: &[u8], around: usize, least: usize) -> usize {
    let (of_around, of_own) = grows(shape);
    let (mut text, mut entries) = (0, 0);
    let mut r = Reader::new(row);
    while let Ok(Some((f, v))) = r.next() {
        let Value::Bytes(bytes) = v else { continue };
        match (shape, f) {
            (Shape::Otel | Shape::Events, 5) => {
                let (mut last, mut r) = (None, Reader::new(bytes));
                while let Ok(Some(field)) = r.next() {
                    last = Some(field);
                }
                text = match last {
                    Some((1, Value::Bytes(text))) => text.len(),
                    _ => 0,
                };
            }
            (Shape::Traces, 11 | 13) | (Shape::Metrics, 5 | 6 | 8 | 11) => entries += 1,
            _ => {}
        }
    }
    // The counts of a histogram's buckets are a byte each and eight.
    let own = match shape {
        Shape::Otel | Shape::Events => (row.len() - text) * of_own.max(least) + 3 * text,
        Shape::Traces | Shape::Metrics => row.len() * least.max(8) + entries * ENTRY,
    };
    around * of_around + own + EACH_ROW
}

/// The counts of the buckets of an exponential histogram's point, which are a
/// byte each and more, and eight in its columns.
fn counts(point: &[u8]) -> usize {
    let (mut counts, mut r) = (0, Reader::new(point));
    while let Ok(Some((f, v))) = r.next() {
        let (8 | 9, Value::Bytes(buckets)) = (f, v) else { continue };
        let mut r = Reader::new(buckets);
        while let Ok(Some((f, v))) = r.next() {
            if let (2, Value::Bytes(packed)) = (f, v) {
                counts += packed.iter().filter(|&&byte| byte < 0x80).count();
            }
        }
    }
    counts
}

/// Whether a request is known by its count to be one that is taken where a row
/// may come to `most_of_one` bytes: its rows no more than may be, whatever is
/// in it. Any other is looked at ([`too_large`]).
pub fn plain(shape: Shape, counted: &Counted, most_of_one: usize) -> bool {
    let (of_around, of_own) = grows(shape);
    let (of_around, of_own) = (of_around.max(MAP_ENTRY / 2), of_own.max(MAP_ENTRY / 2));
    let repeated = counted.repeated.saturating_mul(of_around as u64).saturating_add(counted.rows.saturating_mul(EACH_ROW as u64));
    // Around a row stand a resource, a scope and a metric.
    let of_one = counted.longest.saturating_mul(of_own).saturating_add((3 * of_around).saturating_mul(counted.around)).saturating_add(EACH_ROW);
    repeated <= MOST_REPEATED && of_one <= most_of_one
}

/// Whether the rows of a request repeat more than [`MOST_REPEATED`], or one
/// of them comes to more than `most_of_one`: measured in batches of its own that are made as the table's are, with what a resource says kept
/// once ([`Rows::note_sources`]), and counted in every row all the same where
/// it is long ([`crate::batch::REPEATED_BYTES`]).
///
/// What a resource repeats is what a second row of nothing under it adds;
/// the first adds what a column keeps once. So with a scope and a metric,
/// each by itself, and each when it has a row: one that has none is written
/// nowhere. A row that may be more than a table takes is decoded by itself
/// too, and what stands around it added.
///
/// So each part of a request is decoded once or twice, and this takes about
/// as long as decoding the request without its repetitions. What is decoded
/// is let go of before it is much, but for one part or one row that is, of
/// which an events table writes no more than a column can hold: twice that,
/// once put together and once in the column, and the part itself a few times
/// over, are the most there is at once.
///
/// A sender's row may be as much as the server is told (`--max-row-mb`), and
/// one that is in the log, which was taken, as much as a table takes
/// ([`ROW_BYTES`]).
///
/// Says what is too large and where it stands, for its sender to find it.
pub fn too_large(shape: Shape, payload: &[u8], most_of_one: usize) -> Option<TooLarge> {
    past(shape, payload, MOST_REPEATED, most_of_one)
}

/// What of a request is more than a table takes of one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TooLarge {
    /// All that its rows repeat.
    Repeated,
    /// One row: which of each message around it that has rows, from 1, down
    /// to its own place, and the bytes it was sent as, what stands around it
    /// not counted.
    Row { shape: Shape, at: [usize; 5], sent: usize, most: usize },
}

impl std::fmt::Display for TooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let TooLarge::Row { shape, at, sent, most } = *self else {
            return write!(f, "the request's rows come to more than {} GiB together, which is more than a table takes of one: what a resource, a scope or a metric says is written in every row under it", MOST_REPEATED >> 30);
        };
        let row = match shape {
            Shape::Traces => "span",
            Shape::Metrics => "data point",
            Shape::Otel | Shape::Events => "log record",
        };
        let (metric, row_at) = if shape == Shape::Metrics { (format!(", metric {}", at[2]), at[4]) } else { (String::new(), at[2]) };
        write!(f, "{row} {row_at} of resource {}, scope {}{metric}, each counted from 1 in the request, is larger than a row may be here: it was sent as {sent} bytes, and its columns with what stands around it come to more than {} MiB (--max-row-mb). Nothing of the request was taken", at[0], at[1], most >> 20)
    }
}

/// [`too_large`], with what the rows may repeat and what one may be.
fn past(shape: Shape, payload: &[u8], most_repeated: u64, most_of_one: usize) -> Option<TooLarge> {
    // A value is written as far as it takes to know that it is too long, with
    // what the batch it is measured in may hold before it.
    let past = with_most(most_of_one + 2 * MEASURED_BYTES, || {
        let mut look = Look::new(shape, most_repeated, most_of_one);
        let takes = look.takes(payload);
        (!takes).then(|| match look.repeated > most_repeated {
            true => TooLarge::Repeated,
            false => TooLarge::Row { shape, at: look.at, sent: look.sent, most: most_of_one },
        })
    });
    // Told and counted when the rows are decoded to be written.
    crate::repairs::take();
    past
}

/// The rows and the bytes a batch that parts are measured in holds before it
/// is let go of. A part's first row is short by no more than these bytes,
/// where it holds a string the batch holds already or is ended at what a
/// column can hold: less than what [`ROW_BYTES`] leaves.
const MEASURED_ROWS: usize = 4_096;
const MEASURED_BYTES: usize = 64 << 10;

/// A record with a number of severity and nothing else.
const SAYS_LITTLE: &[u8] = &[2 << 3, 1];

thread_local! {
    /// What is written of a column on this thread ([`most`]).
    static MOST: std::cell::Cell<usize> = const { std::cell::Cell::new(COLUMN_BYTES) };
}

/// The most that is written of one value: what a column can hold, or less
/// where rows are measured that may not come to as much. Asked by what writes
/// more than it reads, JSON and its escapes.
#[inline]
pub(crate) fn most() -> usize {
    MOST.with(std::cell::Cell::get)
}

/// What `measure` finds where no more than `most` is written of a value.
fn with_most<T>(most: usize, measure: impl FnOnce() -> T) -> T {
    struct Before(usize);
    impl Drop for Before {
        fn drop(&mut self) {
            MOST.set(self.0);
        }
    }
    let _before = Before(MOST.replace(most.min(MOST.get())));
    measure()
}

struct Look<'a> {
    shape: Shape,
    most_repeated: u64,
    most_of_one: usize,
    levels: &'static [&'static [u32]],
    /// What the parts are decoded into, one after another: with what a
    /// resource says written in every row, and with it kept once.
    batches: [Option<Rows>; 2],
    /// What stands around the rows that come next.
    around: Vec<Around<'a>>,
    /// What the rows so far repeat.
    repeated: u64,
    /// Which of each level's messages it is at, and the bytes of the row.
    at: [usize; 5],
    sent: usize,
}

/// One level of a request, with rows under it or none.
struct Around<'a> {
    message: &'a [u8],
    /// The field it goes on by, down to the rows.
    down: u32,
    /// What its other fields add to the rows under it: asked at the first.
    adds: Option<Adds<'a>>,
}

/// What a level says for all the rows under it, in the columns.
#[derive(Default)]
struct Adds<'a> {
    /// What each row repeats of it.
    each: usize,
    /// The most it is in one, and whether that was measured or reckoned.
    most: usize,
    measured: bool,
    /// What a row may write once more of it, and that by each key: in the
    /// events table, the attributes of a resource whose names a record's own
    /// have.
    twice: usize,
    by_key: Option<ahash::AHashMap<&'a [u8], usize>>,
}

impl<'a> Look<'a> {
    fn new(shape: Shape, most_repeated: u64, most_of_one: usize) -> Look<'a> {
        Look { shape, most_repeated, most_of_one, levels: levels(shape), batches: [None, None], around: Vec::new(), repeated: 0, at: [0; 5], sent: 0 }
    }

    /// Whether a table takes what is in `message`, which stands under
    /// `around`.
    fn takes(&mut self, message: &'a [u8]) -> bool {
        let Some(down) = self.levels.get(self.around.len()) else { return self.takes_row(message) };
        let level = self.around.len();
        self.around.push(Around { message, down: down[0], adds: None });
        self.at[level] = 0;
        let mut r = Reader::new(message);
        let mut takes = true;
        while let (true, Ok(Some((f, v)))) = (takes, r.next()) {
            if let (Value::Bytes(bytes), true) = (v, down.contains(&f)) {
                self.around.last_mut().expect("pushed above").down = f;
                self.at[level] += 1;
                takes = self.takes(bytes);
            }
        }
        self.around.pop();
        takes
    }

    fn takes_row(&mut self, row: &'a [u8]) -> bool {
        self.sent = row.len();
        // Those above one that has been asked have been too.
        if self.around.last().is_some_and(|around| around.adds.is_none()) {
            for level in 0..self.around.len() {
                if self.around[level].adds.is_none() {
                    if self.entries(level) * MAP_ENTRY > self.most_of_one {
                        return false;
                    }
                    self.around[level].adds = Some(self.adds(level));
                }
            }
        }
        let sum = |of: fn(&Adds<'_>) -> usize| self.around.iter().filter_map(|around| around.adds.as_ref()).map(of).sum::<usize>();
        self.repeated += sum(|adds| adds.each) as u64;
        if self.repeated > self.most_repeated {
            return false;
        }
        let own = row_adds(self.shape, row, 0, MAP_ENTRY / 2);
        own + sum(|adds| adds.most + adds.twice) <= self.most_of_one || self.takes_large(row, own)
    }

    /// The same of a row that is more than a table takes, were it and what
    /// stands around it the most their bytes may be: by what they are.
    #[cold]
    fn takes_large(&mut self, row: &'a [u8], own: usize) -> bool {
        // Not decoded where it is too long as it was sent, or its exemplars,
        // its links or the counts of its buckets alone are too many.
        if row.len() > self.most_of_one || self.shape == Shape::Metrics && counts(row) * 8 > self.most_of_one {
            return false;
        }
        if matches!(self.shape, Shape::Traces | Shape::Metrics) && own - row.len() * (MAP_ENTRY / 2) > self.most_of_one {
            return false;
        }
        for level in 0..self.around.len() {
            if self.around[level].adds.as_ref().is_some_and(|adds| !adds.measured) {
                let (most, _) = self.added(level, &self.says(level), &[], false, 1);
                let adds = self.around[level].adds.as_mut().expect("asked before a row is");
                (adds.most, adds.measured) = (most, true);
            }
        }
        let mut most: usize = self.around.iter().filter_map(|around| around.adds.as_ref()).map(|adds| adds.most).sum();
        if most > self.most_of_one {
            return false;
        }
        most += self.added(self.around.len(), &[], row, false, 1).0 + EACH_ROW;
        for around in &mut self.around {
            let Some(adds) = around.adds.as_mut().filter(|adds| adds.twice > 0 && most + adds.twice > self.most_of_one) else { continue };
            let message = around.message;
            let by_key = adds.by_key.get_or_insert_with(|| {
                let (mut resource, mut r): (&[u8], _) = (&[], Reader::new(message));
                while let Ok(Some((f, v))) = r.next() {
                    if let (1, Value::Bytes(bytes)) = (f, v) {
                        resource = bytes;
                    }
                }
                crate::events::by_key(resource)
            });
            most += crate::events::hidden(row, by_key);
        }
        most <= self.most_of_one
    }

    /// The fields of a level that do not lead down to its rows, as they are
    /// in its message.
    fn says(&self, level: usize) -> Vec<u8> {
        let mut says = Vec::new();
        let mut r = Reader::new(self.around[level].message);
        while let Ok(Some((f, v))) = r.next() {
            if let (Value::Bytes(bytes), false) = (v, self.levels[level].contains(&f)) {
                put_bytes(&mut says, f, bytes);
            }
        }
        says
    }

    /// The entries of the maps that a level says for each row under it: more
    /// than a row may have are not decoded to be measured.
    fn entries(&self, level: usize) -> usize {
        let attributes = match level {
            1 => 1,
            2 => 3,
            _ => return 0,
        };
        if self.shape == Shape::Events {
            return 0;
        }
        let (mut entries, mut r) = (0, Reader::new(self.around[level].message));
        while let Ok(Some((f, v))) = r.next() {
            if let (1, Value::Bytes(said)) = (f, v) {
                entries = 0;
                let mut r = Reader::new(said);
                while let Ok(Some((f, _))) = r.next() {
                    entries += usize::from(f == attributes);
                }
            }
        }
        entries
    }

    fn adds(&mut self, level: usize) -> Adds<'a> {
        let says = self.says(level);
        // Nothing stands around a request.
        if says.is_empty() || level == 0 {
            return Adds { measured: true, ..Adds::default() };
        }
        // Too long as it was sent for any row under it.
        if says.len() > self.most_of_one {
            return Adds { most: says.len(), measured: true, ..Adds::default() };
        }
        if self.shape == Shape::Events {
            let (most, attributes) = self.added(level, &says, &[], true, 1);
            let twice = if level == 1 { attributes } else { 0 };
            return Adds { each: most + twice, most, measured: true, twice, by_key: None };
        }
        let (each, _) = self.added(level, &says, &[], true, 2);
        Adds { each, most: says.len() * (MAP_ENTRY / 2), ..Adds::default() }
    }

    /// What the last of so many `times` a `row` adds to a batch, under what
    /// `level` says and nothing else; and what of it is an event's
    /// attributes. With what a resource says kept `once`, where it is short,
    /// or not.
    fn added(&mut self, level: usize, says: &[u8], row: &[u8], once: bool, times: usize) -> (usize, usize) {
        // An event that says something of itself writes all that is said
        // around it: what a scope is called is else in no column.
        let mut request = if row.is_empty() && self.shape == Shape::Events { SAYS_LITTLE } else { row }.to_vec();
        for above in (0..self.levels.len()).rev() {
            let says = if above == level { says } else { &[] };
            let mut out = Vec::with_capacity(says.len() + request.len() + 12);
            out.extend_from_slice(says);
            put_bytes(&mut out, self.around.get(above).map_or(self.levels[above][0], |around| around.down), &request);
            request = out;
        }
        let held = |batch: &Rows| match batch {
            Rows::Events(_, events) => (events.bytes(), events.attributes_bytes()),
            _ => (weighs(batch), 0),
        };
        let mut batch = self.batches[usize::from(once)].take().unwrap_or_else(|| {
            let mut batch = Rows::new(self.shape);
            if once {
                batch.note_sources();
            }
            batch
        });
        if let Rows::Events(decoder, events) = &mut batch {
            decoder.make_room(events, request.len());
        }
        let mut before = (0, 0);
        for _ in 0..times {
            before = held(&batch);
            batch.decode_from(&request, &mut Place::default(), usize::MAX);
        }
        let after = held(&batch);
        if batch.rows() < MEASURED_ROWS && after.0 < MEASURED_BYTES {
            self.batches[usize::from(once)] = Some(batch);
        }
        (after.0 - before.0, after.1 - before.1)
    }
}

/// Where in a request the rows that come next begin: its first, or the one
/// there was no room for. By how many bytes of each message that leads to it
/// stand before the field that does. What a batch before took is not gone
/// through again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Place {
    before: [usize; 5],
    /// Some of the request's rows were put, and it was gone into at all.
    put: bool,
    begun: bool,
}

/// What a resource, a scope or a metric says for the rows that come next.
#[derive(Clone, Copy, Default)]
struct Said {
    bytes: usize,
    /// The most a row adds for it and for what stands around it: each byte
    /// at its most, or what the rows before it were found to add.
    most: usize,
    /// What a row may write of it that the rows before it did not.
    more: usize,
    /// The rows and the bytes the columns had when they last were asked
    /// under it, and the most a row was found to add for it and what stands
    /// around it.
    then: Option<(usize, usize)>,
    found: Option<usize>,
}

/// The room there is for a request's rows in the columns being filled.
pub struct Room {
    shape: Shape,
    /// Where the rows begin; and, once there is no room for one, where that
    /// is.
    place: Place,
    /// What stands around the next row: of its resource, its scope and its
    /// metric.
    around: [Said; 3],
    /// What the next row may add to the columns for each byte around it and
    /// for each of its own, and beside those: worked out once for all the
    /// rows of a scope.
    of_around: usize,
    grows: usize,
    each: usize,
    /// The bytes the columns may hold together, and those they still may:
    /// no more than that, since every row is counted at its most.
    most: usize,
    left: usize,
    full: bool,
}

impl Room {
    /// Room for the rows of a request from `place` on, in columns that may
    /// hold `most` bytes together.
    pub fn new(shape: Shape, place: Place, most: usize) -> Room {
        let (of_around, grows) = grows(shape);
        Room { shape, place, around: [Said::default(); 3], of_around, grows, each: adds(shape, 0, 0), most, left: 0, full: false }
    }

    /// Where to go through the fields of a `message` from, that is so many
    /// `level`s below the request: from the one that leads to the next row.
    /// The loops are written where the fields are taken, as they were: with
    /// one here that was handed what to do, a row cost a server two in a
    /// hundred more.
    #[inline]
    pub(crate) fn from<'a>(&mut self, level: usize, message: &'a [u8]) -> (Reader<'a>, usize) {
        let at = std::mem::take(&mut self.place.before[level]);
        (Reader::from(message, at), at)
    }

    /// There is no room for a row of the field that begins `at` this byte of
    /// the message.
    #[cold]
    pub(crate) fn left(&mut self, level: usize, at: usize) {
        self.place.before[level] = at;
    }

    /// Where the rows that were not put begin, with so many `rows` put.
    pub(crate) fn place(&self, rows: usize) -> Place {
        Place { put: self.place.put || rows > 0, begun: true, ..self.place }
    }

    /// The bytes said once for the rows that come next, by whom: 0 is their
    /// resource, 1 their scope, 2 their metric.
    #[inline]
    pub(crate) fn under(&mut self, whom: usize, bytes: usize) {
        // What stands below it says what it is before the next row does.
        let above = if whom > 0 { self.around[whom - 1].most } else { 0 };
        let most = above + bytes * self.of_around;
        self.around[whom] = Said { bytes, most, ..Said::default() };
        // Nor is what rows of others were found to add a measure of its own:
        // those of a log or a trace stand under no metric that says so.
        self.around[whom + 1..].fill(Said::default());
        self.each = most + EACH_ROW;
    }

    /// What was said by `whom` may add so many `bytes` to a row that it adds
    /// to no other: how a row says something else of itself is then no
    /// measure of the next.
    #[inline]
    pub(crate) fn may_add(&mut self, whom: usize, bytes: usize) {
        self.around[whom].more = bytes;
    }

    /// The columns have so many `rows` and `bytes`: what the rows put under
    /// each of those that stand around the next one added is the most that
    /// they repeat of it, since they are all under it. A byte may be six in
    /// the columns or a hundred, and mostly is one: with 200 MB around them
    /// each row was let in as 1.2 GB, and was a file.
    fn found(&mut self, rows: usize, bytes: usize) {
        let (mut more, mut above) = (0, 0);
        for said in &mut self.around {
            more += said.more;
            if let Some((had, held)) = said.then.filter(|&(had, _)| rows > had) {
                let each = (bytes - held).div_ceil(rows - had) + more;
                said.found = Some(said.found.map_or(each, |found| found.min(each)));
            }
            said.then = Some((rows, bytes));
            above = (above + said.bytes * self.of_around).min(said.found.unwrap_or(usize::MAX));
            said.most = above;
        }
        self.each = above + EACH_ROW;
    }

    /// Whether what is put begins with the request's first row.
    pub(crate) fn first(&self) -> bool {
        !self.place.put
    }

    /// Whether a row was left out: it and those after it are for the next
    /// batch.
    pub fn full(&self) -> bool {
        self.full
    }

    /// Whether the next row is put. `held` says how many rows the columns
    /// have and how many bytes together, and is asked when the rows let in
    /// since it last was may have added all there was room for.
    ///
    /// A call of its own: written into the loop over a request's rows it
    /// made that loop some 150 instructions a row longer, where the call is
    /// twenty.
    #[inline(never)]
    pub(crate) fn takes(&mut self, row: &[u8], held: impl FnOnce() -> (usize, usize)) -> bool {
        let most = row.len() * self.grows + self.each;
        if most <= self.left {
            self.left -= most;
            return true;
        }
        self.counted(row, most, held)
    }

    #[cold]
    #[inline(never)]
    fn counted(&mut self, row: &[u8], mut most: usize, held: impl FnOnce() -> (usize, usize)) -> bool {
        // What stands around the first row was read for the batch before too,
        // and what was mended in it was counted then.
        if std::mem::take(&mut self.place.begun) {
            crate::repairs::take();
        }
        let (rows, bytes) = held();
        self.left = self.most.saturating_sub(bytes);
        self.found(rows, bytes);
        if most > self.left {
            most = self.each + row_adds(self.shape, row, 0, 0);
        }
        // The first of a batch is always put: a request with a row that no
        // column could hold is not here ([`too_large`]).
        self.full = most > self.left && rows > 0;
        self.left = if self.full { 0 } else { self.left.saturating_sub(most) };
        !self.full
    }
}

/// The rows of a file that are read at one time, of a reader's batch and of
/// a merge's, where what they hold does not say fewer.
pub const READ_ROWS: usize = 8_192;

/// The same of a file whose footer does not say what a column holds.
const READ_UNSAID: usize = 64;

/// A row is long that is more than this in one column, and [`READ_ROWS`] of
/// them half a batch or more; and what is read of such rows at one time.
/// Sixteen threads that each read a gigabyte of them at once held 44.
const LONG_ROW: u64 = 64 << 10;
const READ_LONG: u64 = 64 << 20;

/// And where long rows may stand among many short ones and it is not known
/// how long they are: no row is longer than its request, which is 256 MiB
/// unless told otherwise, and of so many a column holds one less than eight.
const READ_MIXED: usize = 7;

/// What each column of strings of a row group holds once it is read, by its
/// place among the columns, and whether it is one `read` names: each row's
/// own copy of what is stored once for all of them, which is what a column
/// is read as, and written from. The files of every release say it of each
/// page, and of a column too that is not of a map; None where one does not.
pub(crate) fn held<'a>(footer: &'a ParquetMetaData, group: usize, read: impl Fn(&str) -> bool + 'a) -> impl Iterator<Item = (usize, Option<u64>)> + 'a {
    let index = footer.page_index_for_row_group(group);
    let strings = move |(_, chunk): &(usize, &parquet::file::metadata::ColumnChunkMetaData)| chunk.column_type() == Type::BYTE_ARRAY && chunk.column_path().parts().first().is_some_and(|column| read(column));
    footer.row_group(group).columns().iter().enumerate().filter(strings).map(move |(at, chunk)| {
        let pages = || index.offset_index(at)?.unencoded_byte_array_data_bytes().map(|pages| pages.iter().sum());
        (at, chunk.unencoded_byte_array_data_bytes().or_else(pages).map(|bytes: i64| bytes.max(0) as u64))
    })
}

/// What the widest column of a row group holds once it is read ([`held`]):
/// no less than any batch of its rows does. None where the footer does not
/// say it of every one.
pub(crate) fn widest_read(footer: &ParquetMetaData, group: usize) -> Option<u64> {
    held(footer, group, |_| true).try_fold(0, |most, (_, bytes)| Some(most.max(bytes?)))
}

/// The entry of a footer that says of each long column of a row group how
/// many of its rows are read at one time ([`fits_of`]): in a file that has
/// one. And a reader puts one that says nothing in a footer it keeps where
/// the file is [`wide`]: of any other a scan asks nothing more.
pub const WIDE_KEY: &str = "siglake.wide";

/// Whether a file has a row group of which fewer rows may have to be read at
/// one time, and its scan is to ask how many ([`rows_at_once`]).
pub fn wide(footer: &ParquetMetaData) -> bool {
    let rows = |group| footer.row_group(group).num_rows().max(0) as u64;
    (0..footer.num_row_groups()).any(|group| widest_read(footer, group).is_none_or(|bytes| bytes > BATCH_BYTES as u64 || bytes > rows(group) * LONG_ROW))
}

/// How many rows of a row group to read at one time of the columns that
/// `read` names: `most`, or as many fewer as hold no more than a batch does
/// ([`BATCH_BYTES`]) of any of them. A column that is more has its offsets
/// run out, and whoever reads it is told so and has no row of it. Of long
/// rows ([`LONG_ROW`]) they are some [`READ_LONG`].
///
/// Of a column that holds more than a batch the file says how many
/// ([`WIDE_KEY`]). One that an earlier release wrote does not, and there it
/// goes by what its pages hold ([`fits`]).
pub fn rows_at_once(footer: &ParquetMetaData, group: usize, read: impl Fn(&str) -> bool, most: usize) -> usize {
    at_once(footer, group, read, most, |at| fit_said(footer, group, at))
}

/// [`rows_at_once`], with what `fit` says of a long column by its place.
fn at_once(footer: &ParquetMetaData, group: usize, read: impl Fn(&str) -> bool, most: usize, fit: impl Fn(usize) -> Option<usize>) -> usize {
    let index = footer.page_index_for_row_group(group);
    let rows = footer.row_group(group).num_rows().max(0) as u64;
    let mut at_once = most;
    for (at, bytes) in held(footer, group, read) {
        let Some(bytes) = bytes else {
            at_once = at_once.min(READ_UNSAID);
            continue;
        };
        if bytes > rows * LONG_ROW {
            at_once = at_once.min((READ_LONG as u128 * rows as u128 / bytes as u128) as usize).max(1);
        }
        if bytes <= BATCH_BYTES as u64 {
            continue;
        }
        if let Some(fit) = fit(at) {
            at_once = at_once.min(fit);
            continue;
        }
        let pages = index.offset_index(at).and_then(|pages| {
            let ends = pages.page_locations().iter().skip(1).map(|page| page.first_row_index.max(0) as u64).chain([rows]);
            let each = pages.page_locations().iter().zip(ends).map(|(page, end)| end.saturating_sub(page.first_row_index.max(0) as u64));
            Some(each.zip(pages.unencoded_byte_array_data_bytes()?.iter().map(|bytes| (*bytes).max(0) as u64)).collect::<Vec<_>>())
        });
        at_once = fits(&pages.unwrap_or_else(|| vec![(rows, bytes)]), at_once, BATCH_BYTES as u64);
    }
    at_once
}

/// As many rows, `most` or fewer, as hold no more than `room` bytes wherever
/// they lie in `pages`, each so many rows and bytes. Within a page the rows
/// may be four times as long as they are on average. And where they lie in
/// pages that hold more than a column can, [`READ_MIXED`] at the most: those
/// that are long may stand together there, among many that are not.
fn fits(pages: &[(u64, u64)], most: usize, room: u64) -> usize {
    let mut at_once = most.max(1);
    let too_many = |at_once: u64, room: u64, whole: bool| {
        (0..pages.len()).any(|first| {
            let (mut held, mut between) = (0u64, 0u64);
            for (at, &(rows, bytes)) in pages[first..].iter().enumerate() {
                held += if at_once < rows && !whole { bytes.min((4 * bytes as u128 * at_once as u128 / rows as u128) as u64) } else { bytes };
                // The first page may have one row of them, its last.
                between += if at > 0 { rows } else { 1 };
                if held > room || between >= at_once {
                    break;
                }
            }
            held > room
        })
    };
    while at_once > 1 && too_many(at_once as u64, room, false) {
        at_once /= 2;
    }
    match too_many(at_once as u64, room.max(COLUMN_BYTES as u64), true) {
        true => at_once.min(READ_MIXED),
        false => at_once,
    }
}

/// The long columns of a row group whose bytes are at hand, each by its path
/// and with how many rows of it are read at one time: those that hold more
/// than a batch does once they are read, which few files have. By its footer
/// where that says it, and else by its pages ([`rows_that_fit`]).
pub(crate) fn fits_of<R: ChunkReader + 'static>(from: impl Fn() -> R, footer: &ParquetMetaData, group: usize) -> Vec<(String, usize)> {
    let long = held(footer, group, |_| true).filter(|(_, bytes)| bytes.is_some_and(|bytes| bytes > BATCH_BYTES as u64));
    let fit = |at| fit_said(footer, group, at).or_else(|| rows_that_fit(Arc::new(from()), footer, group, at, READ_ROWS).ok());
    long.filter_map(|(at, _)| Some((footer.row_group(group).column(at).column_path().string(), fit(at)?))).collect()
}

/// The rows of a row group of which `fits` are the long columns
/// ([`fits_of`]), to be written again: `most` at one time, or as many fewer
/// as [`rows_at_once`] has of all its columns.
pub(crate) fn rows_of<R: ChunkReader + 'static>(from: R, reader: ArrowReaderMetadata, group: usize, fits: &[(String, usize)], most: usize) -> Result<ParquetRecordBatchReader> {
    let footer = reader.metadata().clone();
    let path = |at| footer.row_group(group).column(at).column_path().string();
    let at_once = at_once(&footer, group, |_| true, most, |at| fits.iter().find(|fit| fit.0 == path(at)).map(|fit| fit.1));
    Ok(ParquetRecordBatchReaderBuilder::new_with_metadata(from, reader).with_row_groups(vec![group]).with_batch_size(at_once).build()?)
}

/// What a file says under [`WIDE_KEY`], of each row group that has long
/// columns. None where none has.
pub(crate) fn fits_said(fits: &[(usize, Vec<(String, usize)>)]) -> Option<String> {
    let said: Vec<String> = fits.iter().flat_map(|(group, fits)| fits.iter().map(move |(path, rows)| format!("{group} {rows} {path}"))).collect();
    (!said.is_empty()).then(|| said.join(","))
}

/// How many rows are read at one time of the column `at` of a row group, as
/// the footer says it: the fewest, where several were put together in it.
fn fit_said(footer: &ParquetMetaData, group: usize, at: usize) -> Option<usize> {
    let said = footer.file_metadata().key_value_metadata()?.iter().filter(|said| said.key == WIDE_KEY).find_map(|said| said.value.as_deref())?;
    let path = footer.row_group(group).column(at).column_path().string();
    let of = |said: &str| {
        let mut said = said.splitn(3, ' ');
        (said.next()?.parse() == Ok(group)).then_some(())?;
        let rows = said.next()?.parse().ok()?;
        (said.next()? == path).then_some(rows)
    };
    said.split(',').filter_map(of).min().map(|rows: usize| rows.max(1))
}

/// How many rows of a row group are read at one time of its column `at`, by
/// what each of them holds ([`fit_of`]).
///
/// Read from the pages of the column, of which a dictionary says how long
/// each of its strings is and a page which of them its rows have: no string
/// is made and none is read twice. A page at a time is held as it is
/// unpacked, and of each row its bytes. A column of which every string is
/// written in full, in pages that end by their bytes, is read the same way:
/// its file may be of another writer, or of a merge that put many together.
fn rows_that_fit<R: ChunkReader + 'static>(from: Arc<R>, footer: &ParquetMetaData, group: usize, at: usize, most: usize) -> Result<usize> {
    let rows = footer.row_group(group).num_rows().max(0) as usize;
    let held = lengths(from, footer, group, at)?;
    ensure!(held.len() == rows, "{} rows in the pages of a row group of {rows}", held.len());
    Ok(fit_of(held, most))
}

/// How many rows are read at one time that hold `held` bytes each: `most`,
/// where so many of the longest are none of them [`LONG_ROW`] on average, and
/// else as many of those as come to [`READ_LONG`]. So told no batch of the
/// rows holds more, wherever the long ones stand among the others and
/// whichever of them a question passes over.
pub(crate) fn fit_of(mut held: Vec<u64>, most: usize) -> usize {
    if held.len() > most {
        held.select_nth_unstable_by(most, |a, b| b.cmp(a));
        held.truncate(most);
    }
    let whole = held.iter().fold(0u64, |sum, &bytes| sum.saturating_add(bytes));
    if whole <= held.len() as u64 * LONG_ROW {
        return most;
    }
    held.sort_unstable_by(|a, b| b.cmp(a));
    let mut sum = 0u64;
    let fit = held.iter().take_while(|&&bytes| {
        sum = sum.saturating_add(bytes);
        sum <= READ_LONG
    });
    fit.count().max(1)
}

/// The bytes of strings each row of a column chunk holds once it is read.
fn lengths<R: ChunkReader + 'static>(from: Arc<R>, footer: &ParquetMetaData, group: usize, at: usize) -> Result<Vec<u64>> {
    let (rows, column) = (footer.row_group(group).num_rows().max(0) as usize, footer.row_group(group).column(at));
    let (deepest, repeated) = (column.column_descr().max_def_level() as u32, column.column_descr().max_rep_level() as u32);
    let mut pages = SerializedPageReader::new(from, column, rows, None)?;
    // The numbers a footer and a page's header give have no checksum: room is
    // made for what the bytes at hand can hold, and past that as it is read.
    let (mut once, mut held): (Vec<u32>, Vec<u64>) = (Vec::new(), Vec::with_capacity(rows.min(1 << 20)));
    // Of the page at hand: whether a string stands at each place, and
    // whether a row begins there.
    let (mut there, mut begins): (Vec<bool>, Vec<bool>) = (Vec::new(), Vec::new());
    while let Some(page) = pages.get_next_page()? {
        let (buf, places, encoding, levels) = match page {
            Page::DictionaryPage { buf, num_values, .. } => {
                once.clear();
                once.reserve((num_values as usize).min(buf.len() / 4));
                let mut left = &buf[..];
                for _ in 0..num_values {
                    once.push(in_full(&mut left)?);
                }
                continue;
            }
            Page::DataPage { buf, num_values, encoding, def_level_encoding, rep_level_encoding, .. } => {
                ensure!((repeated == 0 || rep_level_encoding == Encoding::RLE) && (deepest == 0 || def_level_encoding == Encoding::RLE), "levels in an encoding no writer of these files has");
                (buf, num_values as usize, encoding, None)
            }
            Page::DataPageV2 { buf, num_values, encoding, def_levels_byte_len, rep_levels_byte_len, .. } => (buf, num_values as usize, encoding, Some((rep_levels_byte_len as usize, def_levels_byte_len as usize))),
        };
        ensure!(places as i64 <= column.num_values(), "a page of {places} values in a column of {}", column.num_values());
        let mut left = &buf[..];
        for (highest, of_rows, out) in [(repeated, true, &mut begins), (deepest, false, &mut there)] {
            out.clear();
            if highest == 0 {
                out.resize(places, true);
                continue;
            }
            let bytes = match levels {
                Some((rows, there)) => if of_rows { rows } else { there },
                None => u32::from_le_bytes(cut(&mut left, 4)?.try_into()?) as usize,
            };
            numbers(cut(&mut left, bytes)?, u32::BITS - highest.leading_zeros(), places, |level| out.push(if of_rows { level == 0 } else { level == highest }))?;
        }
        let mut place = 0;
        let mut put = |bytes: u32| -> Result<()> {
            // The places before it that hold no string, and its own.
            while place < places {
                if begins[place] {
                    held.push(0);
                }
                place += 1;
                if there[place - 1] {
                    *held.last_mut().context("a string before the first row")? += u64::from(bytes);
                    return Ok(());
                }
            }
            anyhow::bail!("more strings than places")
        };
        let strings = there.iter().filter(|there| **there).count();
        match encoding {
            Encoding::PLAIN => {
                for _ in 0..strings {
                    put(in_full(&mut left)?)?;
                }
            }
            #[allow(deprecated)]
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY if strings > 0 => {
                let width = u32::from(cut(&mut left, 1)?[0]);
                let mut wrong = Ok(());
                numbers(left, width, strings, |number| {
                    if wrong.is_ok() {
                        wrong = once.get(number as usize).copied().context("a number past the dictionary").and_then(&mut put);
                    }
                })?;
                wrong?;
            }
            _ if strings == 0 => {}
            other => anyhow::bail!("strings in the encoding {other}, which no writer of these files has"),
        }
        held.extend(begins[place..].iter().filter(|begins| **begins).map(|_| 0));
    }
    Ok(held)
}

/// The first `bytes` of what is `left`, which is then what follows them.
fn cut<'a>(left: &mut &'a [u8], bytes: usize) -> Result<&'a [u8]> {
    let (first, rest) = left.split_at_checked(bytes).context("a page that ends early")?;
    *left = rest;
    Ok(first)
}

/// The length of the string that is written in full next, which is passed.
fn in_full(left: &mut &[u8]) -> Result<u32> {
    let bytes = u32::from_le_bytes(cut(left, 4)?.try_into()?);
    cut(left, bytes as usize)?;
    Ok(bytes)
}

/// `count` numbers of `width` bits as Parquet writes levels and the numbers
/// of a dictionary's values: runs of one number and stretches of eight at a
/// time, packed from the lowest bit.
fn numbers(mut from: &[u8], width: u32, count: usize, mut put: impl FnMut(u32)) -> Result<()> {
    ensure!(width <= 32, "numbers of {width} bits");
    let mut left = count;
    if width == 0 {
        (0..left).for_each(|_| put(0));
        return Ok(());
    }
    while left > 0 {
        let (mut header, mut shift) = (0u64, 0);
        loop {
            let byte = cut(&mut from, 1)?[0];
            header |= u64::from(byte & 0x7f) << shift;
            shift += 7;
            if byte < 0x80 {
                break;
            }
            ensure!(shift < 63, "a run with no end to its length");
        }
        if header & 1 == 0 {
            let mut number = [0u8; 4];
            let bytes = width.div_ceil(8) as usize;
            number[..bytes].copy_from_slice(cut(&mut from, bytes)?);
            let run = ((header >> 1) as usize).min(left);
            ensure!(run > 0, "a run of nothing");
            (0..run).for_each(|_| put(u32::from_le_bytes(number)));
            left -= run;
            continue;
        }
        let run = ((header >> 1) as usize).saturating_mul(8).min(left);
        ensure!(run > 0, "a run of nothing");
        // The last stretch may be cut off after the last number.
        let packed = ((header >> 1) as usize).saturating_mul(width as usize).min(from.len());
        let packed = cut(&mut from, packed)?;
        ensure!(packed.len() * 8 >= run * width as usize, "a page that ends early");
        let (mut held, mut bits, mut next) = (0u64, 0, packed.iter());
        for _ in 0..run {
            while bits < width {
                held |= u64::from(*next.next().context("a page that ends early")?) << bits;
                bits += 8;
            }
            put((held & ((1u64 << width) - 1)) as u32);
            held >>= width;
            bits -= width;
        }
        left -= run;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::otlp::Rows;
    use crate::pb::{put_bytes, put_fixed64};

    pub(crate) const SHAPES: [Shape; 4] = [Shape::Otel, Shape::Events, Shape::Traces, Shape::Metrics];

    /// Whether a request is too large, whatever of it is.
    fn past(shape: Shape, payload: &[u8], most_repeated: u64, most_of_one: usize) -> bool {
        super::past(shape, payload, most_repeated, most_of_one).is_some()
    }

    fn too_large(shape: Shape, payload: &[u8], most_of_one: usize) -> bool {
        super::too_large(shape, payload, most_of_one).is_some()
    }

    /// The sender of a request that is too large is told which row it is.
    #[test]
    fn a_row_that_is_too_large_is_named_by_its_place() {
        const MOST: usize = 2 << 20;
        let long = |shape| {
            let value = attribute(b"k", &text(&b"a".repeat(MOST)));
            message(&[(attributes(shape), &value)])
        };
        for (shape, named) in [(Shape::Otel, "log record 4 of resource 3, scope 1, "), (Shape::Events, "log record 4 of resource 3, scope 1, "), (Shape::Traces, "span 4 of resource 3, scope 1, "), (Shape::Metrics, "data point 1 of resource 3, scope 1, metric 2, ")] {
            let row = long(shape);
            // Two resources of three rows each, and one with the row after three.
            let few = saying(shape, &[&[], &[], &[], &[]], 3, &[]);
            let body = [few.clone(), few.clone(), joined(2, &few, &saying(shape, &[&[], &[], &[], &[]], 1, &row))].concat();
            let said = super::past(shape, &body, u64::MAX, MOST).unwrap();
            assert!(matches!(said, TooLarge::Row { sent, most: MOST, .. } if sent == row.len() + 9), "{said:?}");
            let said = said.to_string();
            assert!(said.starts_with(named) && said.contains(&format!("sent as {} bytes", row.len() + 9)) && said.contains("more than 2 MiB (--max-row-mb)"), "{said}");
        }
        let once = message(&[(1, &message(&[(1, &attribute(b"k", &text(&b"a".repeat(100_000))))]))]);
        assert_eq!(super::past(Shape::Otel, &saying(Shape::Otel, &[&[], &once, &[], &[]], 100, &[]), 1_000_000, MOST), Some(TooLarge::Repeated));
    }

    /// The most any column of `batch` has offsets for: bytes of strings,
    /// entries of a map or a list.
    pub(crate) fn widest(batch: &arrow::array::RecordBatch) -> usize {
        use arrow::array::ArrayData;
        use arrow::datatypes::DataType;
        fn of(data: &ArrayData) -> usize {
            let own = match data.data_type() {
                DataType::Utf8 | DataType::Map(..) | DataType::List(_) => data.buffers()[0].typed_data::<i32>().last().map_or(0, |&end| end as usize),
                _ => 0,
            };
            data.child_data().iter().map(of).fold(own, usize::max)
        }
        batch.columns().iter().map(|column| of(&column.to_data())).max().unwrap_or(0)
    }

    /// The rows of a table of `shape` under a resource with an attribute `k`
    /// of `long` bytes, which the batch keeps once: `rows` of them for each
    /// letter of `whose`, a value of that letter.
    pub(crate) fn said_by_resources(shape: Shape, whose: &[u8], long: usize, rows: usize) -> arrow::array::RecordBatch {
        let mut held = Rows::new(shape);
        held.note_sources();
        for letter in whose {
            let resource = message(&[(1, &message(&[(1, &attribute(b"k", &text(&[*letter].repeat(long))))]))]);
            held.decode(&saying(shape, &[&[], &resource, &[], &[]], rows, &[]));
        }
        held.finish().0
    }

    /// A footer as one whose writer did not say what its columns hold.
    pub(crate) fn unsaid(footer: &ParquetMetaData) -> ParquetMetaData {
        let groups = footer.row_groups().iter().map(|group| {
            let columns = group.columns().iter().map(|column| column.clone().into_builder().set_unencoded_byte_array_data_bytes(None).build().unwrap()).collect();
            group.clone().into_builder().set_column_metadata(columns).build().unwrap()
        });
        footer.clone().into_builder().set_row_groups(groups.collect()).set_page_index(None).build()
    }

    /// A row group is read as many rows at a time as a column can hold of
    /// it, whatever its file has of them: 3,000 that each say the same
    /// megabyte are a file of a few kilobytes.
    #[test]
    fn rows_are_read_as_many_at_a_time_as_a_column_can_hold() {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let props = crate::parquet_out::writer_properties(&Default::default(), Shape::Otel).unwrap();
        let file = |long, rows| crate::parquet_out::encode(&said_by_resources(Shape::Otel, b"a", long, rows), &props, 0, Vec::new()).unwrap();
        let long = file(1 << 20, 3_000);
        assert!(long.bytes.len() < 4 << 20 && widest_read(&long.metadata, 0) == Some(3_000 << 20));
        let read = |at_once| ParquetRecordBatchReaderBuilder::try_new(long.bytes.clone()).unwrap().with_batch_size(at_once).build().unwrap().try_fold(0, |rows, batch| batch.map(|batch| rows + batch.num_rows()));
        assert!(read(READ_ROWS).is_err_and(|err| err.to_string().contains("overflow")));
        let at_once = rows_at_once(&long.metadata, 0, |_| true, READ_ROWS);
        assert_eq!((at_once, read(at_once).unwrap()), (64, 3_000));
        // Of the columns that are read, and those alone.
        assert_eq!(rows_at_once(&long.metadata, 0, |column| column == "body", READ_ROWS), READ_ROWS);
        assert_eq!(rows_at_once(&long.metadata, 0, |column| column == "resource_attributes", READ_ROWS), 64);
        // Of a file that does not say it: its rows may be a few long ones.
        assert_eq!(rows_at_once(&not_said(&long.metadata), 0, |_| true, READ_ROWS), READ_MIXED);

        // An ordinary file asks for nothing, nor one whose rows are many
        // and not long; one whose footer does not say is read by the few.
        let short = file(1_000, 10_000);
        assert!(wide(&long.metadata) && !wide(&short.metadata));
        assert_eq!(rows_at_once(&short.metadata, 0, |_| true, READ_ROWS), READ_ROWS);
        let unsaid = unsaid(&short.metadata);
        assert!(wide(&unsaid) && widest_read(&unsaid, 0).is_none());
        assert_eq!(rows_at_once(&unsaid, 0, |_| true, READ_ROWS), READ_UNSAID);
        // The pages say it where the footer was read without the columns'.
        let columns = short.metadata.row_group(0).columns().iter().map(|column| column.clone().into_builder().set_unencoded_byte_array_data_bytes(None).build().unwrap()).collect();
        let group = short.metadata.row_group(0).clone().into_builder().set_column_metadata(columns).build().unwrap();
        let by_pages = ParquetMetaData::clone(&short.metadata).into_builder().set_row_groups(vec![group]).build();
        assert_eq!((widest_read(&by_pages, 0), wide(&by_pages)), (Some(10_000_000), false));
    }

    /// A footer as an earlier release writes it, without how many rows of a
    /// long column are read at one time.
    pub(crate) fn not_said(footer: &ParquetMetaData) -> ParquetMetaData {
        let kept = footer.file_metadata().key_value_metadata().map(|all| all.iter().filter(|said| said.key != WIDE_KEY).cloned().collect());
        footer.clone().into_builder().set_key_value_metadata(kept).build()
    }

    /// 400 rows under a resource that says one thing of 8 MB, between twice
    /// 20,000 under one that does not.
    pub(crate) fn long_among_short() -> arrow::array::RecordBatch {
        let mut rows = Rows::new(Shape::Otel);
        rows.note_sources();
        for (long, count) in [(3, 20_000), (8_000_000, 400), (3, 20_000)] {
            let resource = message(&[(1, &message(&[(1, &attribute(b"k", &text(&b"x".repeat(long))))]))]);
            rows.decode(&saying(Shape::Otel, &[&[], &resource, &[], &[]], count, &[]));
        }
        rows.finish().0
    }

    /// Whoever writes rows again reads as few of them at one time: the rows
    /// of a row group that is put together with others among them, whose
    /// 400 megabytes fit in a column and are no less held at one time.
    #[test]
    fn rows_to_be_written_again_are_read_as_few_at_one_time() {
        use parquet::arrow::arrow_reader::ArrowReaderOptions;
        for (batch, most) in [(said_by_resources(Shape::Otel, b"a", 1 << 20, 400), 64), (long_among_short(), 8), (said_by_resources(Shape::Otel, b"a", 10, 400), 400)] {
            let file = crate::parquet_out::encode(&batch, &crate::parquet_out::writer_properties(&Default::default(), Shape::Otel).unwrap(), 0, Vec::new()).unwrap();
            let reader = ArrowReaderMetadata::try_new(file.metadata.clone(), ArrowReaderOptions::new()).unwrap();
            let fits = fits_of(|| file.bytes.clone(), &file.metadata, 0);
            let read: Vec<usize> = rows_of(file.bytes.clone(), reader, 0, &fits, READ_ROWS).unwrap().map(|batch| batch.unwrap().num_rows()).collect();
            assert_eq!((read.iter().sum(), read.iter().max()), (batch.num_rows(), Some(&most)));
        }
    }

    /// Long rows among short ones: how many are read at one time goes by the
    /// longest of them, wherever they stand and whatever a question passes
    /// over. 400 rows of 8 MB between twice 20,000 short ones are 80 KB a
    /// row on average, and are read by a scan of all the rows and by one of
    /// those alone, which either overflowed by the average. The file says
    /// it; of one that does not, fewer are read.
    #[test]
    fn long_rows_among_short_ones_are_read_as_many_at_a_time_as_they_fit() {
        use parquet::arrow::arrow_reader::{ParquetRecordBatchReaderBuilder, RowSelection, RowSelector};
        let batch = long_among_short();
        for version in [parquet::file::properties::WriterVersion::PARQUET_1_0, parquet::file::properties::WriterVersion::PARQUET_2_0] {
            let props = crate::parquet_out::writer_properties_builder(&Default::default(), Shape::Otel).unwrap().set_writer_version(version).build();
            let file = crate::parquet_out::encode(&batch, &props, 0, Vec::new()).unwrap();
            let footer = &file.metadata;
            let at_once = [footer, &not_said(footer)].map(|footer| rows_at_once(footer, 0, |_| true, READ_ROWS));
            assert_eq!((footer.num_row_groups(), at_once), (1, [(64 << 20) / 8_000_000, READ_MIXED]));
            let read = |at_once, chosen: Vec<RowSelector>| {
                let reader = ParquetRecordBatchReaderBuilder::try_new(file.bytes.clone()).unwrap().with_batch_size(at_once).with_row_selection(RowSelection::from(chosen)).build().unwrap();
                reader.into_iter().try_fold(0, |rows, batch| batch.map(|batch| rows + batch.num_rows()))
            };
            let alone = || vec![RowSelector::skip(20_000), RowSelector::select(400), RowSelector::skip(20_000)];
            for at_once in at_once {
                assert_eq!((read(at_once, vec![RowSelector::select(40_400)]).unwrap(), read(at_once, alone()).unwrap()), (40_400, 400));
            }
            assert!(read(400, alone()).is_err_and(|err| err.to_string().contains("overflow")));
            // And what the pages say of each row is what it holds.
            let at = footer.row_group(0).columns().iter().position(|column| column.column_path().string() == "resource_attributes.key_value.value").unwrap();
            let held = lengths(Arc::new(file.bytes.clone()), footer, 0, at).unwrap();
            assert!(held.len() == 40_400 && held.iter().enumerate().all(|(row, &bytes)| (bytes >= 8_000_000) == (20_000..20_400).contains(&row)));
            assert_eq!(Some(held.iter().sum::<u64>()), widest_read(footer, 0));
        }
    }

    /// The header of a page says how many values it has, and no sum covers
    /// it: a number changed there is refused, of a dictionary and of a page
    /// of values, and no room is made by it.
    #[test]
    fn a_page_that_says_it_has_more_values_than_it_can_is_refused() {
        use parquet::file::metadata::ParquetMetaDataBuilder;
        let batch = said_by_resources(Shape::Otel, b"abc", 10, 40);
        let file = crate::parquet_out::encode(&batch, &crate::parquet_out::writer_properties(&Default::default(), Shape::Otel).unwrap(), 0, Vec::new()).unwrap();
        let group = file.metadata.row_group(0);
        let at = group.columns().iter().position(|column| column.column_path().string() == "resource_attributes.key_value.value").unwrap();
        let (column, bytes) = (group.column(at), &file.bytes);
        assert_eq!(lengths(Arc::new(bytes.clone()), &file.metadata, 0, at).unwrap().len(), 120);
        let (dictionary, data) = (column.dictionary_page_offset().expect("a dictionary") as usize, column.data_page_offset() as usize);
        let end = (column.byte_range().0 + column.byte_range().1) as usize;
        // The numbers of a header are its kind and its two lengths, a field
        // each, and then what is said of the kind of page it is, whose first
        // field is how many values it has.
        let number_of = |page: usize| {
            let mut at = page;
            for _ in 0..3 {
                assert_eq!(bytes[at], 0x15);
                at += 1 + bytes[at + 1..].iter().position(|byte| byte & 0x80 == 0).unwrap() + 1;
            }
            assert_eq!((bytes[at] & 0x0f, bytes[at + 1]), (12, 0x15));
            at + 2..at + 2 + bytes[at + 2..].iter().position(|byte| byte & 0x80 == 0).unwrap() + 1
        };
        for page in [dictionary, data] {
            let number = number_of(page);
            // Two thousand million, as a number of thrift's.
            let lie: &[u8] = &[0x80, 0xd0, 0xac, 0xf3, 0x0e];
            let lying = bytes::Bytes::from([&bytes[..number.start], lie, &bytes[number.end..end]].concat());
            let longer = lie.len() - number.len();
            let mut told = column.clone().into_builder().set_total_compressed_size(column.compressed_size() + longer as i64);
            if page == dictionary {
                told = told.set_data_page_offset((data + longer) as i64);
            }
            let told = told.build().unwrap();
            let columns = group.columns().iter().enumerate().map(|(i, other)| if i == at { told.clone() } else { other.clone() }).collect();
            let footer = ParquetMetaDataBuilder::new(file.metadata.file_metadata().clone()).add_row_group(group.clone().into_builder().set_column_metadata(columns).build().unwrap()).build();
            let (read, asked) = crate::wal::tests::largest(|| lengths(Arc::new(lying.clone()), &footer, 0, at).map_err(|err| err.to_string()));
            let refused = read.unwrap_err();
            assert!(refused.contains(if page == dictionary { "a page that ends early" } else { "a page of 2000000000 values in a column of 120" }), "{refused}");
            assert!(asked < 1 << 20, "{asked} bytes asked for");
        }
    }

    /// What a file says of its long columns is of the row group and of the
    /// column it names, and of several put together the fewest.
    #[test]
    fn a_file_says_how_many_rows_of_a_long_column_are_read_at_one_time() {
        let of = |path: &str, rows| (path.to_string(), rows);
        let said = fits_said(&[(0, vec![of("a.b", 70)]), (1, Vec::new()), (2, vec![of("a.b", 9), of("c", 5)]), (2, vec![of("a.b", 0)])]).unwrap();
        assert_eq!((said.as_str(), fits_said(&[(0, Vec::new())])), ("0 70 a.b,2 9 a.b,2 5 c,2 0 a.b", None));
        let file = crate::parquet_out::encode(&said_by_resources(Shape::Otel, b"a", 10, 10), &crate::parquet_out::writer_properties(&Default::default(), Shape::Otel).unwrap(), 0, Vec::new()).unwrap();
        let (group, at) = (file.metadata.row_group(0).clone(), 5);
        let path = group.column(at).column_path().string();
        let kept = |said: &str| {
            let named = |value: &str| parquet::file::metadata::KeyValue::new(WIDE_KEY.to_string(), Some(value.to_string()));
            let marked = parquet::file::metadata::KeyValue::new(WIDE_KEY.to_string(), None);
            ParquetMetaData::clone(&file.metadata).into_builder().set_row_groups(vec![group.clone(); 3]).set_key_value_metadata(Some(vec![marked, named(&said.replace("a.b", &path))])).build()
        };
        let footer = kept(&said);
        assert_eq!([0, 1, 2].map(|group| fit_said(&footer, group, at)), [Some(70), None, Some(1)]);
        assert_eq!((fit_said(&footer, 0, at - 1), fit_said(&kept("0 x a.b,what,0"), 0, at)), (None, None));
    }

    pub(crate) fn message(fields: &[(u32, &[u8])]) -> Vec<u8> {
        let mut out = Vec::new();
        for (field, bytes) in fields {
            put_bytes(&mut out, *field, bytes);
        }
        out
    }

    /// A request of `rows` rows for a table of `shape`, under one resource
    /// whose service has a name of `name` bytes. Each row says its time and
    /// what `row` is, which is fields of a row's message.
    pub(crate) fn request(shape: Shape, name: usize, rows: usize, row: &[u8]) -> Vec<u8> {
        let service = attribute(b"service.name", &text(&b"n".repeat(name)));
        saying(shape, &[&[], &message(&[(1, &message(&[(1, &service)]))]), &[], &message(&[(1, b"a.metric")])], rows, row)
    }

    /// A request that by its count may be more than a table takes, and is
    /// not: a megabyte over 25,000 rows, each byte of which may be six.
    pub(crate) fn only_counted_large(shape: Shape) -> Vec<u8> {
        let once = message(&[(1, &message(&[(1, &attribute(b"k", &text(&b"v".repeat(1 << 20))))]))]);
        let request = saying(shape, &[&[], &once, &[], &[]], 25_000, &[]);
        assert!(!plain(shape, &shape.count(&request).unwrap(), ROW_BYTES));
        request
    }

    /// [`request`] under a resource, a scope and a metric that say each what is
    /// given for it: fields of the message it stands in.
    pub(crate) fn saying(shape: Shape, says: &[&[u8]; 4], rows: usize, row: &[u8]) -> Vec<u8> {
        let time = match shape {
            Shape::Otel | Shape::Events => 1,
            Shape::Traces => 7,
            Shape::Metrics => 3,
        };
        let mut under = Vec::new();
        for i in 0..rows {
            let mut one = Vec::new();
            put_fixed64(&mut one, time, 1_797_000_000_000_000_000 + i as u64);
            one.extend_from_slice(row);
            put_bytes(&mut under, if shape == Shape::Metrics { 1 } else { 2 }, &one);
        }
        if shape == Shape::Metrics {
            under = message(&[(2, &[says[3], &message(&[(5, &under)])].concat())]);
        }
        message(&[(1, &[says[1], &message(&[(2, &[says[2], &under].concat())])].concat())])
    }

    /// Two requests as one, whose rows stand together from so many `levels`
    /// down on: 0 is two resources, 1 two scopes of one, and so on. What the
    /// second says above that is left out.
    fn joined(levels: usize, one: &[u8], other: &[u8]) -> Vec<u8> {
        // The last field of a message, and where it begins.
        fn last(message: &[u8]) -> (usize, u32, &[u8]) {
            let (mut r, mut at, mut last) = (Reader::new(message), 0, None);
            while let Some((field, Value::Bytes(bytes))) = r.next().unwrap() {
                last = Some((std::mem::replace(&mut at, r.position()), field, bytes));
            }
            last.unwrap()
        }
        if levels == 0 {
            return [one, other].concat();
        }
        let ((at, field, one_of), (_, _, other_of)) = (last(one), last(other));
        [&one[..at], &message(&[(field, &joined(levels - 1, one_of, other_of))])].concat()
    }

    /// The field of a row that holds its attributes.
    fn attributes(shape: Shape) -> u32 {
        match shape {
            Shape::Otel | Shape::Events => 6,
            Shape::Traces => 9,
            Shape::Metrics => 7,
        }
    }

    pub(crate) fn text(text: &[u8]) -> Vec<u8> {
        message(&[(1, text)])
    }

    pub(crate) fn attribute(key: &[u8], value: &[u8]) -> Vec<u8> {
        message(&[(1, key), (2, value)])
    }

    /// `long` bytes and a little said once by a resource, a scope or a
    /// metric, in each place where a table repeats it: as [`saying`] takes
    /// it, and what it is.
    fn said_once(shape: Shape, long: usize) -> Vec<([Vec<u8>; 4], &'static str)> {
        let word = b"w".repeat(long);
        let number = |i: usize| [&[3 << 3][..], &[(i % 100) as u8]].concat();
        let decimal = |i: usize| {
            let mut out = Vec::new();
            put_fixed64(&mut out, 4, (i as f64 + 0.5).to_bits());
            out
        };
        let many = |field: u32, value: &dyn Fn(usize) -> Vec<u8>| (0..long / 20).flat_map(|i| message(&[(field, &attribute(format!("k{i}").as_bytes(), &value(i)))])).collect::<Vec<u8>>();
        let resource = |says: Vec<u8>, what| ([Vec::new(), message(&[(1, &says)]), Vec::new(), Vec::new()], what);
        let scope = |says: Vec<u8>, what| ([Vec::new(), Vec::new(), says, Vec::new()], what);
        let mut out = vec![
            resource(message(&[(1, &attribute(b"service.name", &text(&word)))]), "a service's name"),
            resource(message(&[(1, &attribute(b"k", &text(&word)))]), "an attribute of a resource"),
            resource(many(1, &|_| text(b"")), "many of them that are empty"),
            resource(many(1, &number), "whole numbers of a resource"),
            resource(many(1, &decimal), "decimals of a resource"),
            resource(many(1, &|_| vec![2 << 3, 1]), "booleans of a resource"),
            ([Vec::new(), message(&[(3, &word)]), Vec::new(), Vec::new()], "the address of a resource's schema"),
            scope(message(&[(1, &text(&word))]), "a scope's name"),
            scope(message(&[(1, &message(&[(2, &word)]))]), "a scope's version"),
            scope(message(&[(1, &message(&[(3, &attribute(b"k", &text(&word)))]))]), "an attribute of a scope"),
            scope(message(&[(1, &many(3, &number))]), "whole numbers of a scope"),
            scope(message(&[(3, &word)]), "the address of a scope's schema"),
        ];
        if shape == Shape::Metrics {
            for (field, what) in [(1, "a metric's name"), (2, "a metric's description"), (3, "a metric's unit")] {
                out.push(([Vec::new(), Vec::new(), Vec::new(), message(&[(field, &word)])], what));
            }
        }
        if shape == Shape::Events {
            // What plain JSON loses, and is written with its type as well.
            out.push(resource(many(1, &|_| message(&[(7, b"\x01\x02")])), "bytes of a resource"));
        }
        out
    }

    /// The bytes that the text of a batch takes, and all that is in its maps
    /// and lists: what its columns take beside a fixed width for each row.
    fn taken(batch: &arrow::array::RecordBatch) -> usize {
        use arrow::array::ArrayData;
        use arrow::datatypes::DataType;
        fn of(data: &ArrayData, inside: bool) -> usize {
            let own = match data.data_type() {
                DataType::Utf8 => data.buffers()[0].typed_data::<i32>().last().map_or(0, |&end| end as usize) + if inside { 4 * data.len() } else { 0 },
                DataType::Boolean => 0,
                DataType::Map(..) | DataType::List(_) => if inside { 4 * data.len() } else { 0 },
                _ if inside => data.buffers().iter().map(|buffer| buffer.len()).sum(),
                _ => 0,
            };
            let nested = matches!(data.data_type(), DataType::Map(..) | DataType::List(_)) || inside;
            own + data.child_data().iter().map(|child| of(child, nested && !matches!(data.data_type(), DataType::Dictionary(..)))).sum::<usize>()
        }
        batch.columns().iter().map(|column| of(&column.to_data(), false)).sum()
    }

    /// With what is said once so short that a row's room for the most it may
    /// be is there, and so long that it is not: 200 MB around each of 500
    /// rows were 500 files.
    #[test]
    fn a_request_is_put_in_pieces_where_its_rows_do_not_fit_at_once() {
        const MOST: usize = 200_000;
        for (shape, long) in SHAPES.into_iter().flat_map(|shape| [(shape, 1_200), (shape, 40_000)]) {
            for noted in [false, true] {
                let fresh = || {
                    let mut rows = Rows::new(shape);
                    if noted {
                        rows.note_sources();
                    }
                    rows
                };
                let mut in_pieces = 0;
                let said = said_once(shape, long);
                for (says, what) in &said {
                    let one = |rows| saying(shape, &says.each_ref().map(|says| &says[..]), rows, &[]);
                    // Two resources, so that a piece may end in either.
                    let body = [one(300), one(200)].concat();
                    let what = format!("{shape}, noted {noted}: {what}, {long}");
                    let mut whole = fresh();
                    assert_eq!(whole.decode(&body), 500);
                    let whole_bytes = whole.bytes();
                    let whole = whole.finish().0;
                    let (mut pieces, mut put, mut place, mut rows) = (Vec::new(), 0, Place::default(), fresh());
                    // Those that end before they are half full: where a
                    // resource does.
                    let mut short = 0;
                    loop {
                        let (more, last) = rows.decode_from(&body, &mut place, MOST);
                        assert!(more > 0 && rows.rows() == more, "{what}");
                        assert!(rows.bytes() <= MOST, "{what}: {} bytes", rows.bytes());
                        // The request is counted with the first of its rows.
                        assert_eq!(rows.raw_bytes(), if put == 0 { body.len() } else { 0 });
                        put += more;
                        let bytes = rows.bytes();
                        let piece = rows.finish().0;
                        // What it says it holds is no less than it holds.
                        assert!(taken(&piece) <= bytes, "{what}: {} bytes that are said to be {bytes}", taken(&piece));
                        assert!(widest(&piece) <= MOST);
                        short += usize::from(long == 40_000 && !last && 2 * bytes < MOST);
                        pieces.push(piece);
                        if last {
                            break;
                        }
                    }
                    assert_eq!(put, 500);
                    assert!(short <= 1, "{what}: {short} of {} pieces are short", pieces.len());
                    // Not many more of them than it takes.
                    assert!(pieces.len() <= 3 + 3 * whole_bytes / MOST, "{what}: {} pieces of {whole_bytes} bytes", pieces.len());
                    in_pieces += usize::from(pieces.len() > 1);
                    let mut first = 0;
                    for piece in &pieces {
                        for (name, column) in piece.schema().fields().iter().map(|field| field.name()).zip(piece.columns()) {
                            // A source is a number of its batch's own, and
                            // so are the numbers of a map's strings.
                            if !name.starts_with(crate::batch::SOURCE_PREFIX) {
                                let same = whole.column_by_name(name).expect("a column of the whole").slice(first, piece.num_rows());
                                assert_eq!(column, &same, "{what}: {name} of rows {first} and on");
                            }
                        }
                        first += piece.num_rows();
                    }
                }
                // All but what is kept once, and what events leave out.
                assert!(in_pieces >= said.len() - 3, "{shape}, noted {noted}: {in_pieces} of {}", said.len());
            }
        }
    }

    /// A request with no room for its first row is counted with the batch
    /// that row is put in.
    #[test]
    fn a_request_is_counted_once_where_its_first_row_does_not_fit() {
        for shape in SHAPES {
            let (before, body) = (request(shape, 5_000, 1, &[]), request(shape, 5_000, 2, &[]));
            let (mut rows, mut place) = (Rows::new(shape), Place::default());
            assert_eq!(rows.decode_from(&before, &mut Place::default(), 1), (1, true));
            assert_eq!((rows.decode_from(&body, &mut place, 1), rows.raw_bytes()), ((0, false), before.len()), "{shape}");
            rows.finish();
            assert_eq!((rows.decode_from(&body, &mut place, 1), rows.raw_bytes()), ((1, false), body.len()), "{shape}");
            rows.finish();
            assert_eq!((rows.decode_from(&body, &mut place, 1), rows.raw_bytes()), ((1, true), 0), "{shape}");
            // One that has no row is counted as well.
            let empty = request(shape, 10, 0, &[]);
            assert_eq!((rows.decode_from(&empty, &mut Place::default(), 1), rows.raw_bytes()), ((0, true), empty.len()), "{shape}");
        }
    }

    /// The first row of a batch is put however little room there is, or a
    /// request would never end; and what an earlier request put is no
    /// first row.
    #[test]
    fn a_batch_takes_at_least_one_row() {
        for shape in SHAPES {
            let body = request(shape, 100, 3, &[]);
            let (mut rows, mut place) = (Rows::new(shape), Place::default());
            for put in 0..3 {
                assert_eq!(rows.decode_from(&body, &mut place, 1), (1, put == 2), "{shape}");
                assert_eq!(rows.decode_from(&body, &mut Place::default(), 1), (0, false), "{shape}");
                assert_eq!(rows.finish().0.num_rows(), 1);
            }
        }
    }

    /// What was gone through for one batch is not for the next: it may be
    /// anything by then. Fifty million resources without rows before a
    /// million rows that are 128 files were read 255 times.
    #[test]
    fn a_request_is_gone_on_with_where_the_last_batch_ended() {
        for (shape, levels) in SHAPES.into_iter().flat_map(|shape| (0..levels(shape).len()).map(move |levels| (shape, levels))) {
            let mut before = message(&[(1, &message(&[(1, b"\x08\x01")]))]).repeat(1_000);
            before.extend(request(shape, 10, 3, &[]));
            // Those of two resources, of two scopes of one, and so on down:
            // a batch ends in the second too.
            let mut body = [&before[..], &joined(levels, &request(shape, 300, 400, &[]), &request(shape, 300, 600, &[]))].concat();
            let mut in_second = 0;
            let mut whole = Rows::new(shape);
            assert_eq!(whole.decode(&body), 1_003);
            let whole = whole.finish().0;
            let (mut rows, mut place, mut put) = (Rows::new(shape), Place::default(), 0);
            loop {
                let (more, last) = rows.decode_from(&body, &mut place, 200_000);
                let piece = rows.finish().0;
                for (column, of_whole) in piece.columns().iter().zip(whole.columns()) {
                    assert_eq!(column, &of_whole.slice(put, more), "{shape}, {levels}");
                }
                put += more;
                assert!(put > 3);
                in_second += usize::from((404..1_003).contains(&put));
                body[..before.len()].fill(0xff);
                if last {
                    break;
                }
            }
            assert_eq!((put, in_second > 0), (1_003, true), "{shape}, {levels}");
        }
    }

    /// What the rows put said of their resource is known of its next scope:
    /// the columns are not asked again at every one.
    #[test]
    fn what_was_found_of_a_resource_is_known_of_its_next_scope() {
        const LONG: usize = 20 << 20;
        let mut room = Room::new(Shape::Otel, Place::default(), BATCH_BYTES);
        room.under(0, LONG);
        let mut asked = 0;
        for rows in 0..40 {
            room.under(1, 0);
            let held = || {
                asked += 1;
                (rows, rows * LONG)
            };
            assert!(room.takes(&[], held), "{rows}");
        }
        assert!(asked <= 3, "{asked}");
    }

    /// The values that are most in a column for what they are in a request.
    #[test]
    fn no_row_adds_more_to_a_column_than_it_is_let_in_by() {
        let many = |one: &[u8]| one.repeat(4_000 / one.len());
        let decimal = message(&[(1, &{
            let mut out = Vec::new();
            put_fixed64(&mut out, 4, (-f64::MIN_POSITIVE).to_bits());
            out
        })]);
        let nan = message(&[(1, &{
            let mut out = Vec::new();
            put_fixed64(&mut out, 4, f64::NAN.to_bits());
            out
        })]);
        // Lists of values, and one with a value that plain JSON cannot
        // hold, for which the events table writes all of it twice.
        let list = |field: u32, items: &[u8]| message(&[(field, items)]);
        let lossy = |items: Vec<u8>| [items, nan.clone()].concat();
        let values = [
            text(&many(b"plain")),
            text(&many(&[1])),
            text(&many(&[0xff])),
            message(&[(7, &many(&[7]))]),
            list(5, &many(&message(&[(1, b"")]))),
            list(5, &many(&message(&[(1, &text(b""))]))),
            list(5, &lossy(many(&decimal))),
            list(5, &many(&message(&[(1, &text(&[1; 60]))]))),
            list(6, &many(&message(&[(1, b"")]))),
            list(6, &many(&message(&[(1, &message(&[(2, b"")]))]))),
        ];
        for shape in SHAPES {
            for value in &values {
                for repeated in [1, 9] {
                    // As a body or a name, and as attributes.
                    let attribute = message(&[(1, &many(&[1])), (2, value)]);
                    let mut row = message(&[(5, value)]);
                    for _ in 0..repeated {
                        put_bytes(&mut row, attributes(shape), &attribute);
                    }
                    let body = request(shape, 10, 1, &row);
                    let mut rows = Rows::new(shape);
                    assert_eq!(rows.decode(&body), 1);
                    let most = row_adds(shape, &row, body.len() - row.len(), 0);
                    assert!(most <= adds(shape, body.len() - row.len(), row.len()), "{shape}");
                    let widest_here = rows.bytes();
                    assert!(widest_here <= most, "{shape}: {widest_here} bytes of {} let in as {most}", row.len());
                    assert!(weighs(&rows) <= row_adds(shape, &row, body.len() - row.len(), MAP_ENTRY / 2), "{shape}: {} bytes weigh {}", row.len(), weighs(&rows));
                    // The same said by the resource.
                    let resource = message(&[(1, &attribute), (1, &attribute)]);
                    let under = message(&[(1, &message(&[(1, &resource), (2, &message(&[(2, b"")]))]))]);
                    if shape == Shape::Otel || shape == Shape::Events {
                        let mut rows = Rows::new(shape);
                        assert_eq!(rows.decode(&under), 1);
                        let widest_here = rows.bytes();
                        assert!(widest_here <= adds(shape, resource.len(), 0), "{shape}: {widest_here} bytes of {}", resource.len());
                    }
                }
            }
        }
    }

    /// In the events table what a resource says is written beside a record's
    /// own where that hides it, and what a scope is called only with a record
    /// that has a context: the rows before such a one are no measure of it.
    #[test]
    fn rows_that_repeat_less_are_no_measure_of_one_that_repeats_more() {
        const MOST: usize = 2_000_000;
        let word = text(&b"w".repeat(20_000));
        let (plain, mut seen) = (message(&[(2, &message(&[(5, &text(b"x"))]))]).repeat(20), Vec::new());
        put_fixed64(&mut seen, 11, 1);
        for (resource, scope, own) in [
            (message(&[(1, &message(&[(1, &attribute(b"k", &word))]))]), vec![], message(&[(6, &attribute(b"k", &text(b"own")))])),
            (vec![], message(&[(1, &word)]), seen),
        ] {
            let body = saying(Shape::Events, &[&[], &resource, &[scope, plain.clone()].concat(), &[]], 400, &own);
            let (mut rows, mut place, mut put) = (Rows::new(Shape::Events), Place::default(), 0);
            loop {
                let (more, last) = rows.decode_from(&body, &mut place, MOST);
                assert!(more > 0 && rows.bytes() <= MOST, "{more} rows of {} bytes", rows.bytes());
                put += more;
                rows.finish();
                if last {
                    break;
                }
            }
            assert_eq!(put, 420);
        }
    }

    /// Rows under a scope that says nothing are no measure of those of the
    /// next, nor a resource's of the next one's: 996,253 empty records before
    /// 52,323 under a scope with a name of 20,000 bytes were let in with a
    /// gigabyte of that name, and ended the server, at each start too.
    #[test]
    fn rows_of_others_are_no_measure_of_those_that_say_more() {
        const MOST: usize = 2_000_000;
        let long = vec![b'n'; 20_000];
        let [once, second, third] = [1, 2, 3].map(|field| message(&[(field, &long[..])]));
        let service = message(&[(1, &message(&[(1, &attribute(b"service.name", &text(&long)))]))]);
        for shape in SHAPES {
            // By what level it is said, and what: the resource's service and
            // schema address, the scope's name, version and schema address,
            // and a metric's name, description and unit.
            let mut says = vec![(0, 1, service.clone()), (0, 1, third.clone()), (1, 2, message(&[(1, &once)])), (1, 2, message(&[(1, &second)])), (1, 2, third.clone())];
            if shape == Shape::Metrics {
                says.extend([&once, &second, &third].map(|says| (2, 3, says.clone())));
            }
            for (levels, by, said) in says {
                let mut around: [&[u8]; 4] = [&[]; 4];
                let few = saying(shape, &around, 5_000, &[]);
                around[by] = &said;
                let body = joined(levels, &few, &saying(shape, &around, 400, &[]));
                let (mut rows, mut place, mut put) = (Rows::new(shape), Place::default(), 0);
                loop {
                    let (more, last) = rows.decode_from(&body, &mut place, MOST);
                    assert!(more > 0 && rows.bytes() <= MOST, "{shape}, {by}: {more} rows of {} bytes", rows.bytes());
                    put += more;
                    rows.finish();
                    if last {
                        break;
                    }
                }
                assert_eq!(put, 5_400, "{shape}, {by}");
            }
        }
    }

    /// Exemplars, links and events that say nothing: two bytes each of a
    /// row, and what a batch holds of one.
    #[test]
    fn the_exemplars_and_links_of_a_row_are_counted_as_what_they_take() {
        for (shape, field, each) in [(Shape::Metrics, 5, 56), (Shape::Traces, 13, 42), (Shape::Traces, 11, 20)] {
            let row = message(&[(field, b"")]).repeat(1_000);
            let mut rows = Rows::new(shape);
            assert_eq!(rows.decode(&request(shape, 10, 1, &row)), 1);
            let bytes = rows.bytes();
            assert!((each * 1_000..(each + 8) * 1_000 + 500).contains(&bytes) && bytes <= row_adds(shape, &row, 10, 0) && row_adds(shape, &row, 10, 0) <= adds(shape, 30, row.len()), "{shape}: {bytes}");
            // In two pieces where they do not fit in one.
            let body = request(shape, 10, 2, &row);
            let mut rows = Rows::new(shape);
            assert_eq!(rows.decode_from(&body, &mut Place::default(), 100_000 * each / 56), (1, false), "{shape}");
        }
    }

    /// What a request's rows repeat is what the columns come to hold, in
    /// each shape, with a resource's attributes kept once: no less than that,
    /// and not much more.
    #[test]
    fn what_the_rows_of_a_request_repeat_is_measured_and_not_guessed() {
        const ROWS: usize = 400;
        // An event with a word of its own says what its scope is called.
        let mut seen = Vec::new();
        put_fixed64(&mut seen, 11, 1);
        for (shape, own) in SHAPES.map(|shape| (shape, &[][..])).into_iter().chain([(Shape::Events, &seen[..])]) {
            for (says, what) in said_once(shape, 3_000) {
                let what = format!("{shape}: {what}");
                let body = saying(shape, &says.each_ref().map(|says| &says[..]), ROWS, own);
                let (mut look, mut rows) = (Look::new(shape, u64::MAX, ROW_BYTES), Rows::new(shape));
                rows.note_sources();
                assert!(look.takes(&body), "{what}");
                rows.decode(&body);
                // What is kept once is no repetition, and is little here.
                let (held, repeated) = (weighs(&rows), look.repeated as usize);
                assert!(repeated + 4_000 + ROWS * 200 >= held, "{what}: {held} bytes are held, and {repeated} were measured");
                assert!(repeated <= if shape == Shape::Events { 2 } else { 1 } * held + ROWS * 600, "{what}: {held} bytes are held, and {repeated} were measured");
                // Between what a request may repeat and may not.
                assert!(!past(shape, &body, repeated as u64, ROW_BYTES), "{what}");
                assert!(past(shape, &body, repeated as u64 - 1, ROW_BYTES), "{what}");
            }
        }
        // A few hundred bytes in a row for what is kept once and short, and
        // all of it for what is long, which a file is read with; and the
        // whole of it for one row by itself.
        for (long, each) in [(12_000, 400), (100_000, 100_400)] {
            let says = &said_once(Shape::Otel, long)[1].0;
            let body = saying(Shape::Otel, &says.each_ref().map(|says| &says[..]), ROWS, &[]);
            assert!(!past(Shape::Otel, &body, (each * ROWS) as u64, long + 2_000));
            assert!(past(Shape::Otel, &body, (each * ROWS) as u64, long));
            assert_eq!(past(Shape::Otel, &body, (long * ROWS) as u64 / 2, long + 2_000), each > long);
        }
        // So is the long name of a value that is no text.
        let says = message(&[(1, &message(&[(1, &attribute(&b"k".repeat(100_000), &[3 << 3, 1]))]))]);
        let body = saying(Shape::Otel, &[&[], &says, &[], &[]], ROWS, &[]);
        let mut look = Look::new(Shape::Otel, u64::MAX, ROW_BYTES);
        assert!(look.takes(&body));
        assert_eq!(look.repeated / ROWS as u64 / 1_000, 100);
        // And what the rows of one resource repeat stands beside the next's.
        let mut rows = Rows::new(Shape::Otel);
        rows.note_sources();
        for letter in [b"v", b"w"] {
            let says = message(&[(1, &message(&[(1, &attribute(b"k", &text(&letter.repeat(100_000))))]))]);
            rows.decode(&saying(Shape::Otel, &[&[], &says, &[], &[]], ROWS, &[]));
        }
        assert_eq!(weighs(&rows) / (2 * ROWS) / 1_000, 100);
    }

    /// A look holds a few thousand rows at a time, whatever the request
    /// has, and nothing for what has none: a resource of three bytes was two
    /// rows of a batch that grew to 15 GiB.
    #[test]
    fn a_look_holds_little_and_nothing_of_what_has_no_row() {
        for shape in SHAPES {
            let none = [b"\x0a\x03\x0a\x01\x08".repeat(50_000), request(shape, 1_000, 0, &[])].concat();
            assert_eq!(shape.count(&none).unwrap().rows, 0);
            let mut look = Look::new(shape, 0, 0);
            assert!(look.takes(&none) && look.batches.iter().all(Option::is_none), "{shape}: a request without rows");
            let mut look = Look::new(shape, u64::MAX, ROW_BYTES);
            let one = [none, request(shape, 5, 1, &[])].concat();
            assert!(look.takes(&one), "{shape}");
            assert!(look.batches.iter().flatten().map(|batch| batch.rows()).sum::<usize>() <= 6, "{shape}: a row after them");
            // Rows under every one of many, short and long.
            for (name, times) in [(1, 6_000), (20_000, 50)] {
                let many = request(shape, name, 1, &[]).repeat(times);
                let mut look = Look::new(shape, u64::MAX, ROW_BYTES);
                assert!(look.takes(&many), "{shape}");
                assert!(look.batches.iter().flatten().all(|batch| batch.rows() < MEASURED_ROWS && batch.bytes() < MEASURED_BYTES), "{shape}: {times} names of {name} bytes");
            }
        }
        // What says too much for any row is not decoded: 125,000,000 that say nothing were 19 GB.
        for (whom, field) in [(1, 1), (2, 3)] {
            let mut says: [Vec<u8>; 4] = Default::default();
            says[whom] = message(&[(1, &message(&[(field, b"")]).repeat(400))]);
            let body = saying(Shape::Otel, &says.each_ref().map(|says| &says[..]), 1, &[]);
            let mut look = Look::new(Shape::Otel, u64::MAX, 20_000);
            assert!(!look.takes(&body) && look.batches.iter().all(Option::is_none));
        }
    }

    /// An events row of empty attributes, each two bytes and 38 of its
    /// column, up to what a column holds and past that: known for what it
    /// is, whether a resource, a scope or the record says them, and not
    /// written further than a column goes.
    #[test]
    fn a_row_near_what_a_column_holds_is_measured_for_what_it_is() {
        const HOLDS: usize = 8 << 20;
        const TAKES: usize = HOLDS - (1 << 20);
        let shape = Shape::Events;
        for whose in ["resource", "scope", "record"] {
            for empties in [90_000, 140_000, 190_000, 192_500, 193_500, 215_000, 220_000, 225_000, 400_000] {
                let empty = |field: u32| message(&[(field, b"")]).repeat(empties);
                let body = match whose {
                    "resource" => saying(shape, &[&[], &message(&[(1, &empty(1))]), &[], &[]], 2, &[]),
                    "scope" => saying(shape, &[&[], &[], &message(&[(1, &empty(3))]), &[]], 2, &[]),
                    _ => saying(shape, &[&[]; 4], 2, &empty(6)),
                };
                let mut rows = Rows::new(shape);
                assert_eq!(rows.decode(&body), 2);
                let is = rows.bytes() / 2;
                MOST.set(HOLDS);
                // After one that leaves something in the batch.
                let before = request(shape, 20_000, 1, &[]);
                let (mut look, mut ended) = (Look::new(shape, u64::MAX, TAKES), Rows::new(shape));
                let takes = look.takes(&before) && look.takes(&body);
                ended.decode_from(&body, &mut Place::default(), 1);
                MOST.set(COLUMN_BYTES);
                assert_eq!(takes, is <= TAKES, "{whose}: a row of {is} bytes, where {TAKES} are taken");
                if whose != "record" && takes {
                    assert!(look.repeated as usize >= 2 * is, "{whose}: {is} bytes a row, and {} for two", look.repeated);
                }
                assert!(ended.bytes() <= HOLDS + 1_000 && ended.bytes() >= is.min(HOLDS), "{whose}: {} bytes made of {is}", ended.bytes());
            }
        }
        // What is written already is put no further either.
        let long = saying(shape, &[&[], &message(&[(1, &message(&[(1, &attribute(b"k", &text(&b"v".repeat(HOLDS - 1_000)))), (1, b"")]))]), &[], &[]], 1, &message(&[(6, &attribute(b"k", &text(&b"w".repeat(HOLDS - 1_000))))]));
        MOST.set(HOLDS);
        let mut ended = Rows::new(shape);
        ended.decode_from(&long, &mut Place::default(), 1);
        MOST.set(COLUMN_BYTES);
        assert!((HOLDS..HOLDS + 1_000).contains(&ended.bytes()), "{} bytes made", ended.bytes());
    }

    /// A record writes once more what its own attributes hide of its
    /// resource's, and no more than those: a row is told by them, and with
    /// one that hides nothing is taken.
    #[test]
    fn what_a_record_hides_of_its_resource_is_what_its_row_is_measured_with() {
        const MOST: usize = 1 << 20;
        let long = attribute(b"long", &text(&b"v".repeat(600_000)));
        let short = attribute(b"short", &text(b"v"));
        let body = |own: &[u8], times| saying(Shape::Events, &[&[], &message(&[(1, &message(&[(1, &long), (1, &short)]))]), &[], &[]], times, &message(&[(6, own)]));
        let takes = |own: &[u8]| !past(Shape::Events, &body(own, 3), u64::MAX, MOST);
        assert!(takes(&attribute(b"another", &text(b"w"))) && takes(&short) && takes(&message(&[(1, b"long")])) && !takes(&attribute(b"long", &text(b"w"))));
        assert!(!takes(&attribute(b"another", &text(&b"w".repeat(500_000)))));
        // As long as the rows are.
        for own in [&attribute(b"long", &text(b"w")), &short] {
            let (mut rows, mut once) = (Rows::new(Shape::Events), Rows::new(Shape::Events));
            rows.decode(&body(own, 1));
            once.decode(&saying(Shape::Events, &[&[], &message(&[(1, &message(&[(1, &long), (1, &short)]))]), &[], &[]], 1, &message(&[(6, &attribute(b"other", &text(b"w")))])));
            let resource = message(&[(1, &long), (1, &short)]);
            let hidden = crate::events::hidden(&message(&[(6, own)]), &crate::events::by_key(&resource));
            assert!((once.bytes() + hidden..once.bytes() + hidden + 200).contains(&rows.bytes()), "{} bytes, of which {hidden} hidden, and {}", rows.bytes(), once.bytes());
        }
    }

    /// A page of a Parquet file holds a value and what is written beside it,
    /// compressed or not, and what nothing compresses is longer for the
    /// attempt. As much is left free of what a column's offsets count.
    #[test]
    fn what_a_page_adds_to_a_value_is_left_free() {
        use crate::parquet_out::{encode, writer_properties, Codec, ParquetOptions};
        const LONG: usize = 2 << 20;
        // As good as random, and nothing JSON writes as more than it is.
        let mut seed = 7u64;
        let mut byte = || {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            0x5d + (seed >> 57) as u8 % 0x21
        };
        let long: Vec<u8> = (0..LONG).map(|_| byte()).collect();
        for shape in SHAPES {
            let mut rows = Rows::new(shape);
            rows.decode(&request(shape, 1, 1, &message(&[(attributes(shape), &attribute(b"k", &text(&long)))])));
            let held = rows.finish().0;
            for codec in [Codec::Zstd(1), Codec::Snappy, Codec::Lz4, Codec::None] {
                let props = writer_properties(&ParquetOptions { codec, ..ParquetOptions::default() }, shape).unwrap();
                let file = encode(&held, &props, 0, Vec::new()).unwrap();
                let columns = file.metadata.row_group(0).columns();
                let longest = columns.iter().map(|column| column.compressed_size().max(column.uncompressed_size()) as usize).max().unwrap();
                assert!(longest > LONG, "{shape}, {codec:?}");
                let added = (longest - LONG) * (COLUMN_BYTES / LONG + 1);
                assert!(added < COLUMN_BYTES - ROW_BYTES, "{shape}, {codec:?}: {added} bytes added to the longest, by {} to one of {LONG}", longest - LONG);
            }
        }
    }

    /// One row that is more than a column holds, by what is made of it.
    #[test]
    fn a_large_row_is_decoded_to_know_whether_a_column_holds_it() {
        const MOST: usize = 1 << 20;
        for shape in SHAPES {
            let refused = |row: &[u8]| past(shape, &request(shape, 10, 1, row), u64::MAX, MOST);
            let of = |value: &[u8]| message(&[(attributes(shape), &attribute(b"k", value))]);
            // As it is written: at the least a hundredth of the most a byte may be.
            assert!(!refused(&of(&text(&b"a".repeat(MOST - 2_000)))), "{shape}");
            assert!(refused(&of(&text(&b"a".repeat(MOST + 10)))), "{shape}");
            assert!(refused(&of(&text(&b"a".repeat(3 * MOST)))), "{shape}");
            // Two that fit, and one after them that does not.
            let small = request(shape, 10, 2, &of(&text(&b"a".repeat(MOST / 2))));
            assert!(!past(shape, &small, u64::MAX, MOST));
            assert!(past(shape, &[small, request(shape, 10, 1, &of(&text(&b"a".repeat(MOST))))].concat(), u64::MAX, MOST), "{shape}");
            // With what stands around it.
            let body = |name| request(shape, name, 1, &of(&text(&b"a".repeat(MOST / 2))));
            assert!(!past(shape, &body(MOST / 8), u64::MAX, MOST) && past(shape, &body(MOST), u64::MAX, MOST), "{shape}");
        }
        // Attributes that say nothing are few bytes and much to write: some
        // sixteen thousand here, thirty million where a row is 2 GiB.
        for shape in [Shape::Otel, Shape::Traces, Shape::Metrics] {
            let own = |n: usize| past(shape, &request(shape, 10, 1, &message(&[(attributes(shape), b"")]).repeat(n)), u64::MAX, MOST);
            let resource = |n: usize| past(shape, &saying(shape, &[&[], &message(&[(1, &message(&[(1, b"")]).repeat(n))]), &[], &[]], 1, &[]), u64::MAX, MOST);
            assert!(!own(16_000) && own(17_000) && !resource(16_000) && resource(17_000), "{shape}");
        }
        // Values that become more than they were sent as, and are written no
        // further than it takes to know it.
        let controls = |n: usize| message(&[(6, &attribute(b"k", &message(&[(5, &message(&[(1, &text(&b"\x01".repeat(n)))]))])))]);
        assert!(!past(Shape::Otel, &request(Shape::Otel, 10, 1, &controls(MOST / 7)), u64::MAX, MOST));
        assert!(past(Shape::Otel, &request(Shape::Otel, 10, 1, &controls(MOST / 6)), u64::MAX, MOST));
        let written = |n: usize| with_most(MOST, || {
            let mut rows = Rows::new(Shape::Otel);
            rows.decode(&request(Shape::Otel, 10, 1, &controls(n)));
            rows.bytes()
        });
        assert!((MOST..MOST + 1_000).contains(&written(MOST)), "{}", written(MOST));
        let empties = |n: usize| message(&[(5, &message(&[(5, &message(&[(1, b"")]).repeat(n))]))]);
        let refused = |row: &[u8]| past(Shape::Events, &request(Shape::Events, 10, 1, row), u64::MAX, MOST);
        assert!(!refused(&empties(7_000)) && refused(&empties(9_000)));
        let refused = |n: usize| past(Shape::Metrics, &request(Shape::Metrics, 10, 1, &message(&[(5, b"")]).repeat(n)), u64::MAX, MOST);
        assert!(!refused(16_000) && refused(20_000));
    }

    #[test]
    fn a_request_is_refused_by_what_its_rows_would_hold_and_not_by_its_length() {
        for shape in SHAPES {
            let count = |body: &[u8]| shape.count(body).unwrap();
            // What an agent or a collector sends is not looked at.
            for body in [&[][..], &request(shape, 100, 10_000, &[9; 0]), &request(shape, 2_000, 8_192, &[])] {
                assert!(plain(shape, &count(body), ROW_BYTES), "{shape}");
            }
            // A million rows under 100 KiB of a schema's address are a
            // hundred gigabytes of them, which go to a hundred files. (The
            // events table has a service's name in one column, and the
            // others in two.)
            let large = |length| {
                let body = match shape {
                    Shape::Events => request(shape, length, 1 << 20, &[]),
                    _ => saying(shape, &[&[], &message(&[(3, &b"n".repeat(length))]), &[], &[]], 1 << 20, &[]),
                };
                assert_eq!(count(&body).rows, 1 << 20);
                assert!(!plain(shape, &count(&body), ROW_BYTES), "{shape}");
                too_large(shape, &body, ROW_BYTES)
            };
            assert!(!large(100 << 10), "{shape}");
            assert!(large(130 << 10), "{shape}");
            // And under an attribute, though a batch keeps it once: 50 MB
            // over 20,000 rows were a terabyte, sent as 49 KB. An event may
            // write one of its resource twice.
            for (whose, length) in [(1, if shape == Shape::Events { 60 << 10 } else { 120 << 10 }), (1, 130 << 10), (2, 120 << 10), (2, 130 << 10)] {
                let attribute = message(&[(if whose == 1 { 1 } else { 3 }, &attribute(b"k", &text(&b"v".repeat(length))))]);
                let mut says: [&[u8]; 4] = [&[]; 4];
                let said = message(&[(1, &attribute)]);
                says[whose] = &said;
                assert_eq!(too_large(shape, &saying(shape, &says, 1 << 20, &[]), ROW_BYTES), length > 128 << 10, "{shape}: {length} bytes of {whose}");
            }
            // Two thousand attributes that say nothing are 16 KB of a row
            // in a batch, and as long to write as 128.
            if shape != Shape::Events {
                let empty = |n: usize| too_large(shape, &saying(shape, &[&[], &message(&[(1, &message(&[(1, b"")]).repeat(n))]), &[], &[]], 1 << 20, &[]), ROW_BYTES);
                assert!(!empty(2_000) && empty(2_100), "{shape}");
            }
            // The same of one resource among others.
            let body = [request(shape, 10, 10, &[]), request(shape, 200 << 10, 1 << 20, &[])].concat();
            assert!(!plain(shape, &count(&body), ROW_BYTES) && too_large(shape, &body, ROW_BYTES), "{shape}");
        }
        // What is small as it is sent and large as events hold it: not
        // plain, and refused by what it comes to.
        let nan = message(&[(1, &{
            let mut out = Vec::new();
            put_fixed64(&mut out, 4, f64::NAN.to_bits());
            out
        })]);
        let resource = message(&[(1, &attribute(b"k", &message(&[(5, &nan.repeat(16 << 10 >> 3))])))]);
        let body = saying(Shape::Events, &[&[], &message(&[(1, &resource)]), &[], &[]], 1 << 20, &[]);
        let counted = Shape::Events.count(&body).unwrap();
        assert!(counted.repeated < MOST_REPEATED / 4 && !plain(Shape::Events, &counted, ROW_BYTES));
        assert!(too_large(Shape::Events, &body, ROW_BYTES));
    }

    /// A list of 40,000 keys was looked through for each of them.
    #[test]
    fn a_long_list_of_keys_is_measured_in_no_time() {
        let keys: Vec<u8> = (0..200_000).flat_map(|i| message(&[(1, &attribute(format!("k{i}").as_bytes(), &text(b"")))])).collect();
        let row = message(&[(6, &attribute(b"k", &message(&[(6, &keys)])))]);
        let began = std::time::Instant::now();
        assert!(!past(Shape::Events, &request(Shape::Events, 10, 1, &row), u64::MAX, 5 << 20));
        assert!(began.elapsed().as_secs() < 20, "{:?}", began.elapsed());
    }
}
