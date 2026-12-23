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

use parquet::basic::Type;
use parquet::file::metadata::ParquetMetaData;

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
}

impl Counted {
    /// `rows` more, under `bytes` said once.
    #[inline]
    pub(crate) fn under(&mut self, rows: u64, bytes: usize) {
        self.repeated = self.repeated.saturating_add(rows.saturating_mul(bytes as u64));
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

/// Whether a request of `bytes` is known by its count to be one a table
/// takes: its rows no more than may be, whatever is in it. Any other is
/// looked at ([`too_large`]).
pub fn plain(shape: Shape, bytes: usize, counted: &Counted) -> bool {
    let (of_around, of_own) = grows(shape);
    let (of_around, of_own) = (of_around.max(MAP_ENTRY / 2), of_own.max(MAP_ENTRY / 2));
    let repeated = counted.repeated.saturating_mul(of_around as u64).saturating_add(counted.rows.saturating_mul(EACH_ROW as u64));
    // No row is longer than its request, with all that stands around it.
    repeated <= MOST_REPEATED && bytes.saturating_mul(of_around.max(of_own)).saturating_add(EACH_ROW) <= ROW_BYTES
}

/// Whether the rows of a request repeat more than [`MOST_REPEATED`], or one
/// of them is more than a table takes ([`ROW_BYTES`]): measured in batches of
/// its own that are made as the table's are, with what a resource says kept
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
pub fn too_large(shape: Shape, payload: &[u8]) -> bool {
    past(shape, payload, MOST_REPEATED, ROW_BYTES)
}

/// [`too_large`], with what the rows may repeat and what one may be.
fn past(shape: Shape, payload: &[u8], most_repeated: u64, most_of_one: usize) -> bool {
    let past = !Look::new(shape, most_repeated, most_of_one).takes(payload);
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
        Look { shape, most_repeated, most_of_one, levels: levels(shape), batches: [None, None], around: Vec::new(), repeated: 0 }
    }

    /// Whether a table takes what is in `message`, which stands under
    /// `around`.
    fn takes(&mut self, message: &'a [u8]) -> bool {
        let Some(down) = self.levels.get(self.around.len()) else { return self.takes_row(message) };
        self.around.push(Around { message, down: down[0], adds: None });
        let mut r = Reader::new(message);
        let mut takes = true;
        while let (true, Ok(Some((f, v)))) = (takes, r.next()) {
            if let (Value::Bytes(bytes), true) = (v, down.contains(&f)) {
                self.around.last_mut().expect("pushed above").down = f;
                takes = self.takes(bytes);
            }
        }
        self.around.pop();
        takes
    }

    fn takes_row(&mut self, row: &'a [u8]) -> bool {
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
        // Not decoded where its exemplars or its links alone are too many.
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

/// The entry a reader puts in a footer it keeps where the file is [`wide`]:
/// of any other a scan asks nothing more.
pub const WIDE_KEY: &str = "siglake.wide";

/// Whether a file has a row group of which fewer rows may have to be read at
/// one time, and its scan is to ask how many ([`rows_at_once`]).
pub fn wide(footer: &ParquetMetaData) -> bool {
    let rows = |group| footer.row_group(group).num_rows().max(0) as u64;
    (0..footer.num_row_groups()).any(|group| widest_read(footer, group).is_none_or(|bytes| bytes > BATCH_BYTES as u64 || bytes > rows(group) * LONG_ROW))
}

/// How many rows of a row group to read at one time of the columns that
/// `read` names: `most`, or as many fewer as hold no more than a batch does
/// ([`BATCH_BYTES`]) of any of them, by what the pages hold that they may
/// lie in. A column that is more has its offsets run out, and whoever reads
/// it is told so and has no row of it. Of long rows ([`LONG_ROW`]) they are
/// some [`READ_LONG`].
pub fn rows_at_once(footer: &ParquetMetaData, group: usize, read: impl Fn(&str) -> bool, most: usize) -> usize {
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
/// may be four times as long as they are on average.
fn fits(pages: &[(u64, u64)], most: usize, room: u64) -> usize {
    let mut at_once = most.max(1);
    let too_many = |at_once: u64| {
        (0..pages.len()).any(|first| {
            let (mut held, mut between) = (0u64, 0u64);
            for (at, &(rows, bytes)) in pages[first..].iter().enumerate() {
                held += if at_once < rows { bytes.min((4 * bytes as u128 * at_once as u128 / rows as u128) as u64) } else { bytes };
                // The first page may have one row of them, its last.
                between += if at > 0 { rows } else { 1 };
                if held > room || between >= at_once {
                    break;
                }
            }
            held > room
        })
    };
    while at_once > 1 && too_many(at_once as u64) {
        at_once /= 2;
    }
    at_once
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::otlp::Rows;
    use crate::pb::{put_bytes, put_fixed64};

    pub(crate) const SHAPES: [Shape; 4] = [Shape::Otel, Shape::Events, Shape::Traces, Shape::Metrics];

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

    /// Rows are as many as hold no more than the room wherever they lie: a
    /// few long pages among short ones count for what they are.
    #[test]
    fn rows_fit_wherever_they_lie_among_the_pages() {
        // A row group of any length whose rows are short enough.
        assert_eq!(fits(&vec![(1_000, 1_000_000); 500], 8_192, 40_000_000), 8_192);
        // Two pages of long rows side by side, among short ones.
        let mut pages = vec![(1_000, 1_000); 100];
        (pages[50], pages[51]) = ((1_000, 100_000_000), (1_000, 100_000_000));
        assert_eq!(fits(&pages, 8_192, 201_000_000), 8_192);
        assert_eq!(fits(&pages, 8_192, 199_000_000), 128);
        // One long row of a page is let have all of it, as far as four
        // times the page's own.
        assert_eq!(fits(&[(1_000, 100_000_000)], 8_192, 100_000_000), 8_192);
        assert_eq!(fits(&[(1_000, 100_000_000)], 8_192, 99_000_000), 128);
        // And there is always one.
        assert_eq!(fits(&[(10, 100_000_000)], 8_192, 1), 1);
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
        assert!(!plain(shape, request.len(), &shape.count(&request).unwrap()));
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
        use crate::events::tests::MOST;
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
        // Values that become more than they were sent as.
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
                assert!(plain(shape, body.len(), &count(body)), "{shape}");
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
                assert!(!plain(shape, body.len(), &count(&body)), "{shape}");
                too_large(shape, &body)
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
                assert_eq!(too_large(shape, &saying(shape, &says, 1 << 20, &[])), length > 128 << 10, "{shape}: {length} bytes of {whose}");
            }
            // Two thousand attributes that say nothing are 16 KB of a row
            // in a batch, and as long to write as 128.
            if shape != Shape::Events {
                let empty = |n: usize| too_large(shape, &saying(shape, &[&[], &message(&[(1, &message(&[(1, b"")]).repeat(n))]), &[], &[]], 1 << 20, &[]));
                assert!(!empty(2_000) && empty(2_100), "{shape}");
            }
            // The same of one resource among others.
            let body = [request(shape, 10, 10, &[]), request(shape, 200 << 10, 1 << 20, &[])].concat();
            assert!(!plain(shape, body.len(), &count(&body)) && too_large(shape, &body), "{shape}");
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
        assert!(counted.repeated < MOST_REPEATED / 4 && !plain(Shape::Events, body.len(), &counted));
        assert!(too_large(Shape::Events, &body));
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
