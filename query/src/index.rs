//! Answering text questions from a data file's index file.
//!
//! An index file is a Puffin file holding one segmented index (see
//! `siglake::seg2`). Opening it is one read of its last bytes: the Puffin
//! footer, the index's trailer and its directory. The directory is kept; a
//! question then costs the dictionary blocks its words fall in and the
//! postings behind them, fetched together. A phrase costs its words'
//! positions as well, in an index that keeps them.
//!
//! An index may also hold the values of some columns as terms (see
//! `siglake::index::FIELD_COLUMNS`). Then a comparison of such a column with a
//! value is a question like a word, and the index can say how many rows hold
//! each value, of all the rows or of those another question chooses.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use siglake::index::{attribute_hash, attribute_term, field_prefix, field_rest_term, field_term, ATTRIBUTES_PROPERTY, FIELDS_PROPERTY, FIELD_VALUE_MAX, SEG2_BLOB_TYPE, SEG3_BLOB_TYPE, SEG4_BLOB_TYPE};
use siglake::keys::{Found, KeyTable, KEYS_BLOB_TYPE, KEYS_TABLE_BLOB_TYPE};
use siglake::seg2::{self, Held, Place, PositionsPlace, RowPositions, Span, Trailer, TRAILER_LEN};

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};

use crate::parted::Parted;
use crate::store::Slices;
use crate::text::{glob, literal_prefix, Indexed, Text};

/// A set of rows of one file.
#[derive(Debug, Clone)]
pub struct Bitmap {
    words: Vec<u64>,
    rows: u32,
    /// Of the rows an index chose for a question: their bytes' place among
    /// what the questions under way hold together, kept for as long as the
    /// set or a copy of it is.
    room: Option<Arc<MemoryReservation>>,
}

impl PartialEq for Bitmap {
    fn eq(&self, other: &Self) -> bool {
        self.rows == other.rows && self.words == other.words
    }
}

impl Eq for Bitmap {}

impl Bitmap {
    pub fn empty(rows: u32) -> Self {
        Bitmap { words: vec![0; (rows as usize).div_ceil(64)], rows, room: None }
    }

    pub fn full(rows: u32) -> Self {
        let mut all = Bitmap { words: vec![u64::MAX; (rows as usize).div_ceil(64)], rows, room: None };
        all.trim();
        all
    }

    fn trim(&mut self) {
        if self.rows % 64 != 0 {
            if let Some(last) = self.words.last_mut() {
                *last &= (1u64 << (self.rows % 64)) - 1;
            }
        }
    }

    #[inline]
    pub fn set(&mut self, row: u32) {
        self.words[(row / 64) as usize] |= 1 << (row % 64);
    }

    pub fn rows(&self) -> u32 {
        self.rows
    }

    pub fn count(&self) -> u64 {
        self.words.iter().map(|w| u64::from(w.count_ones())).sum()
    }

    pub fn and(&mut self, other: &Bitmap) {
        for (a, b) in self.words.iter_mut().zip(&other.words) {
            *a &= b;
        }
    }

    pub fn or(&mut self, other: &Bitmap) {
        for (a, b) in self.words.iter_mut().zip(&other.words) {
            *a |= b;
        }
    }

    pub fn not(&mut self) {
        for word in &mut self.words {
            *word = !*word;
        }
        self.trim();
    }

    #[inline]
    fn get(&self, row: u32) -> bool {
        self.words[(row / 64) as usize] & (1 << (row % 64)) != 0
    }

    /// The first row at or after `from` that is in the set (`wanted`) or is
    /// not, or the number of rows when there is none.
    fn next(&self, from: u32, wanted: bool) -> u32 {
        if from >= self.rows {
            return self.rows;
        }
        let flip = if wanted { 0 } else { u64::MAX };
        let mut word = (from / 64) as usize;
        let mut bits = (self.words[word] ^ flip) & (u64::MAX << (from % 64));
        loop {
            if bits != 0 {
                return (word as u32 * 64 + bits.trailing_zeros()).min(self.rows);
            }
            word += 1;
            if word == self.words.len() {
                return self.rows;
            }
            bits = self.words[word] ^ flip;
        }
    }

    /// The set as runs: rows to skip, then rows to take, and so on.
    pub fn runs(&self, f: impl FnMut(bool, u32)) {
        self.runs_in(0, self.rows, f)
    }

    /// The rows from `from` up to `to` as runs.
    pub fn runs_in(&self, from: u32, to: u32, mut f: impl FnMut(bool, u32)) {
        let to = to.min(self.rows);
        let mut at = from;
        while at < to {
            let selected = self.get(at);
            let end = self.next(at, !selected).min(to);
            f(selected, end - at);
            at = end;
        }
    }

    /// How many of the rows from `from` up to `to` are in the set.
    pub fn count_in(&self, from: u32, to: u32) -> u64 {
        let to = to.min(self.rows);
        if from >= to {
            return 0;
        }
        let (first, last) = ((from / 64) as usize, ((to - 1) / 64) as usize);
        let (head, tail) = (u64::MAX << (from % 64), u64::MAX >> (63 - (to - 1) % 64));
        if first == last {
            return u64::from((self.words[first] & head & tail).count_ones());
        }
        let between: u64 = self.words[first + 1..last].iter().map(|w| u64::from(w.count_ones())).sum();
        u64::from((self.words[first] & head).count_ones()) + between + u64::from((self.words[last] & tail).count_ones())
    }
}

/// A question the index can be asked: text questions joined by and, or, not.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Node {
    Leaf(Text),
    /// The rows whose value of a column is this one: for an index that holds
    /// the column's values.
    Value { column: String, value: String },
    /// The rows whose value of a column is `from` or comes after it, and
    /// comes before `to`, as terms are in order: for an index that holds
    /// the column's values. So are the rows of a stretch of minutes, which
    /// an index lists under ten digits each.
    Between { column: String, from: String, to: String },
    /// The rows that hold `value` under `key` in the map `map`, as far as
    /// the index's terms list them: the rows of the files where many hold
    /// it. Where few do they are among the file's keys, and whoever asks
    /// this asks those too ([`Indexes::attribute_rows`]). Never under a
    /// not: the rows without a term are not the rows without the attribute.
    Attribute { map: String, key: String, value: String },
    And(Vec<Node>),
    Or(Vec<Node>),
    Not(Box<Node>),
    /// Every row.
    True,
}

impl Node {
    /// The simplest equal question.
    pub fn simplify(self) -> Node {
        match self {
            Node::And(children) => {
                let mut kept: Vec<Node> = Vec::new();
                for child in children.into_iter().map(Node::simplify) {
                    match child {
                        Node::True => {}
                        Node::And(inner) => kept.extend(inner),
                        other => kept.push(other),
                    }
                }
                match kept.len() {
                    0 => Node::True,
                    1 => kept.pop().expect("one"),
                    _ => Node::And(kept),
                }
            }
            Node::Or(children) => {
                let children: Vec<Node> = children.into_iter().map(Node::simplify).collect();
                if children.iter().any(|c| *c == Node::True) {
                    return Node::True;
                }
                match children.len() {
                    1 => children.into_iter().next().expect("one"),
                    _ => Node::Or(children),
                }
            }
            Node::Not(child) => Node::Not(Box::new(child.simplify())),
            other => other,
        }
    }

    pub(crate) fn leaves<'a>(&'a self, out: &mut Vec<&'a Text>) {
        match self {
            Node::Leaf(text) => out.push(text),
            Node::And(children) | Node::Or(children) => children.iter().for_each(|c| c.leaves(out)),
            Node::Not(child) => child.leaves(out),
            Node::Value { .. } | Node::Between { .. } | Node::Attribute { .. } | Node::True => {}
        }
    }

    /// The attributes the question names: the map of each, and its term.
    pub(crate) fn attributes(&self, out: &mut Vec<(String, Vec<u8>)>) {
        match self {
            Node::Attribute { map, key, value } => out.push((map.clone(), attribute_term(map, key.as_bytes(), value.as_bytes()))),
            Node::And(children) | Node::Or(children) => children.iter().for_each(|c| c.attributes(out)),
            Node::Not(child) => child.attributes(out),
            Node::Leaf(_) | Node::Value { .. } | Node::Between { .. } | Node::True => {}
        }
    }

    /// Whether the question names an attribute.
    pub(crate) fn has_attributes(&self) -> bool {
        match self {
            Node::Attribute { .. } => true,
            Node::And(children) | Node::Or(children) => children.iter().any(Node::has_attributes),
            Node::Not(child) => child.has_attributes(),
            Node::Leaf(_) | Node::Value { .. } | Node::Between { .. } | Node::True => false,
        }
    }

    /// The columns and values the question compares.
    pub(crate) fn values<'a>(&'a self, out: &mut Vec<(&'a str, &'a str)>) {
        match self {
            Node::Value { column, value } => out.push((column, value)),
            Node::And(children) | Node::Or(children) => children.iter().for_each(|c| c.values(out)),
            Node::Not(child) => child.values(out),
            Node::Leaf(_) | Node::Between { .. } | Node::Attribute { .. } | Node::True => {}
        }
    }

    /// The stretches of a column's values the question asks for: the
    /// column, the value each starts at and the one it stops before.
    pub(crate) fn spans<'a>(&'a self, out: &mut Vec<(&'a str, &'a str, &'a str)>) {
        match self {
            Node::Between { column, from, to } => out.push((column, from, to)),
            Node::And(children) | Node::Or(children) => children.iter().for_each(|c| c.spans(out)),
            Node::Not(child) => child.spans(out),
            Node::Leaf(_) | Node::Value { .. } | Node::Attribute { .. } | Node::True => {}
        }
    }

    /// Whether the question is one stretch of a column's values, or some of
    /// one column that share no value, and then whether it asks for the
    /// rows outside them. A row has one value of a column, so the rows of
    /// the values are apart, and the dictionary's counts of them add up to
    /// the answer without a look at which rows they are.
    pub(crate) fn spans_counted(&self) -> Option<bool> {
        match self {
            Node::Between { from, to, .. } => (from <= to).then_some(false),
            Node::Or(children) => {
                let mut spans = Vec::new();
                for child in children {
                    let Node::Between { column, from, to } = child else { return None };
                    spans.push((column, from, to));
                }
                spans.sort_unstable();
                let apart = spans.windows(2).all(|pair| pair[0].0 == pair[1].0 && pair[0].2 <= pair[1].1);
                (!spans.is_empty() && apart && spans.iter().all(|(_, from, to)| from <= to)).then_some(false)
            }
            Node::Not(child) => match child.spans_counted()? {
                false => Some(true),
                true => None,
            },
            _ => None,
        }
    }

    /// The one term the question turns on, and whether it asks for the rows
    /// without it: the dictionary says how many rows hold a term, so such a
    /// question is counted without reading which.
    pub(crate) fn counted(&self) -> Option<(Vec<u8>, bool)> {
        match self {
            Node::Leaf(Text::All(words)) | Node::Leaf(Text::Any(words)) if words.len() == 1 => Some((words[0].as_bytes().to_vec(), false)),
            Node::Value { column, value } => Some((field_term(column, value.as_bytes()), false)),
            Node::Attribute { map, key, value } => Some((attribute_term(map, key.as_bytes(), value.as_bytes()), false)),
            Node::Not(child) => match child.counted()? {
                (term, false) => Some((term, true)),
                _ => None,
            },
            _ => None,
        }
    }
}

/// What the index says about one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Matched {
    /// This many rows; which ones was not asked.
    Count(u64),
    Rows(Bitmap),
}

impl Matched {
    pub fn count(&self) -> u64 {
        match self {
            Matched::Count(n) => *n,
            Matched::Rows(rows) => rows.count(),
        }
    }
}

/// A count of the times an index's directory or a data file's footer was
/// asked for, which says of two that are held which was wanted longer ago.
static ASKED: AtomicU64 = AtomicU64::new(0);

pub(crate) fn asked_now() -> u64 {
    ASKED.fetch_add(1, Relaxed)
}

/// An index file, opened.
#[derive(Debug)]
pub struct OpenIndex {
    /// When it was last asked for: see [`asked_now`].
    asked: AtomicU64,
    /// Which of the indexes opened this is: what its dictionary blocks are
    /// kept under.
    id: u64,
    /// Where the index starts in its file.
    blob: u64,
    pub directory: Held,
    /// The columns whose values are terms of the index.
    pub fields: Vec<String>,
    /// The rows of each value of a column few rows share, when the file
    /// lists them (`siglake::keys`): for spans, the rows of each trace.
    keys: Option<Arc<Keys>>,
    /// Bytes the directory holds in memory, counted once: every question
    /// reports the sum over the indexes open. And how many of them are its
    /// lists of terms, which can be let go of by themselves.
    resident: usize,
    lists: usize,
    /// And how many are entries of blocks that holding them as runs lets go of.
    blocks: usize,
    /// Bytes the directory is in its file.
    stored: u64,
    /// The terms the directory lists are all there is to ask about: it was
    /// put together from a term pack for one question, see [`Prefetched`].
    whole: bool,
}

/// Where an index file's keys are.
#[derive(Debug)]
struct Keys {
    /// The column whose values they are of.
    column: String,
    /// The maps whose attributes are among them, where few rows hold one.
    attributes: Vec<String>,
    table: KeyTable,
    /// Where the buckets start in the file.
    buckets: u64,
}

/// The terms of an index that begin alike, before one of them is read
/// ([`Indexes::terms_under`]).
#[derive(Debug)]
pub(crate) struct TermsUnder {
    index: Arc<OpenIndex>,
    /// The dictionary blocks they are in: of which row group of the index,
    /// and which of its blocks.
    blocks: Vec<(usize, usize, seg2::Block)>,
    /// The rows of the data file they are of: those of each row group of
    /// the index that was asked of. A merge puts one over the rows of many
    /// row groups of the file.
    pub rows: Vec<Range<u64>>,
    prefix: Vec<u8>,
}

impl TermsUnder {
    /// The bytes their blocks take in the file.
    pub fn bytes(&self) -> u64 {
        self.blocks.iter().map(|(_, _, block)| block.dict.len as u64).sum()
    }
}

impl OpenIndex {
    fn holds(&self, column: &str) -> bool {
        self.fields.iter().any(|field| field == column)
    }

    /// Whether the directory's list of terms says that `term` is in no row
    /// when it lacks it: every term of a directory put together for the
    /// question, and a column's value where every value is listed.
    fn lists(&self, term: &[u8]) -> bool {
        self.whole || (self.directory.values_listed && term.first() == Some(&0))
    }
}

/// What a term pack holds of one index file for one question, see
/// [`crate::pack`]: the terms of the question, each with its rows where the
/// pack has them, and the pack's bytes there. Asked through this, an index
/// answers as it would by itself, from the same bytes, and reads nothing.
#[derive(Debug)]
pub struct Prefetched {
    index: Arc<OpenIndex>,
    held: HashMap<Section, Bytes>,
}

impl Prefetched {
    /// The index of a file of `n_rows` rows, as far as `terms` go: in
    /// order, each with its entry, whose places are bytes of the pack, and
    /// those bytes: its postings, unless the question only counts its rows,
    /// and its positions when they are placed.
    /// `positions` says whether the file's index keeps positions, and
    /// `fields` which columns' values it holds.
    pub(crate) fn new(n_rows: u32, positions: bool, fields: Vec<String>, terms: Vec<(seg2::OwnTerm, Option<Bytes>, Option<Bytes>)>) -> Prefetched {
        let mut held = HashMap::with_capacity(terms.len() * 2);
        let mut own = Vec::with_capacity(terms.len());
        for (term, postings, its_positions) in terms {
            if let (Place::Own { range, .. }, Some(bytes)) = (&term.entry.place, postings) {
                held.insert(Section::Own(range.start), bytes);
            }
            if let (Some(PositionsPlace::Own { range, .. }), Some(bytes)) = (&term.entry.positions, its_positions) {
                held.insert(Section::OwnPositions(range.start), bytes);
            }
            own.push(term);
        }
        // One block that every term sorts into and that holds nothing: what
        // the listed terms do not say is not asked.
        let directory = Held::of_terms(if positions { 4 } else { 3 }, n_rows, own);
        Prefetched { index: Arc::new(OpenIndex { asked: AtomicU64::new(0), id: u64::MAX, blob: 0, directory, fields, keys: None, resident: 0, lists: 0, blocks: 0, stored: 0, whole: true }), held }
    }
}

/// How many rows hold each value of a column, or each pair of values of two
/// columns: the values, in the columns' order, and the rows.
pub type ValueCounts = Vec<(Vec<String>, u64)>;

/// How an index file is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Open {
    /// By its whole directory: its blocks' entries and its lists of terms,
    /// which answer the next question about a term they list with no
    /// request, or with one for its rows.
    #[default]
    Whole,
    /// By the first level of its directory alone, where the directory ends
    /// with one ([`seg2::SECTION_FIRST`]): a few kilobytes where the
    /// directory is most of a megabyte, and a question about a word then
    /// reads the entries of the blocks it sorts among with those blocks.
    First,
    /// By the first level when the directories of the table's index files
    /// are together more than this many bytes, as the table tells them, and
    /// whole when they are not.
    FirstPast(u64),
}

/// Counters of the index work done since the process started.
#[derive(Debug, Default)]
pub struct IndexWork {
    pub opened: AtomicU64,
    /// Of them, opened by the first level of their directories; and of
    /// those, how many took a second request for the rest of the level.
    pub opened_first: AtomicU64,
    pub first_more: AtomicU64,
    /// Time spent opening index files, summed over the files.
    pub open_ns: AtomicU64,
    pub lookups: AtomicU64,
    /// Dictionary blocks read for questions, and how many of them were kept
    /// from an earlier question and not asked of the store.
    pub dictionary_blocks: AtomicU64,
    pub dictionary_blocks_kept: AtomicU64,
    pub postings_blocks: AtomicU64,
    pub rows: AtomicU64,
    /// The longest lookup since [`IndexWork::take_longest`], and the longest
    /// of each of its parts, see [`PARTS`]: a query waits for its slowest
    /// file, so the sums over the files do not say why one was slow.
    pub longest_ns: [AtomicU64; PARTS.len()],
}

/// A lookup's parts: the whole of it, opening the index file, fetching
/// dictionary blocks, fetching postings, and the rest, which is working out
/// the answer and waiting for a thread to do it on.
pub const PARTS: [&str; 5] = ["lookup", "open", "dictionary", "postings", "compute"];

impl IndexWork {
    /// The longest lookup and parts since this was last called, in
    /// nanoseconds, in the order of [`PARTS`].
    pub fn take_longest(&self) -> [u64; PARTS.len()] {
        std::array::from_fn(|i| self.longest_ns[i].swap(0, Relaxed))
    }
}

/// The directories of the index files opened so far.
#[derive(Debug)]
pub struct Indexes {
    open: Mutex<HashMap<Path, Arc<OpenIndex>>>,
    /// Bytes read from the end of an index file to open it, when the table
    /// does not say how many hold its directory.
    tail_bytes: u64,
    /// The index files the table does say that of, and how many.
    tails: Mutex<HashMap<Path, u64>>,
    /// How index files are opened, and whether that is now by their first
    /// levels.
    open_by: Open,
    first: AtomicBool,
    /// Whether what an index says of the characters in each dictionary block
    /// is used to pass blocks by.
    /// Whether every directory is held with its blocks as runs from the
    /// start, whatever memory allows: see [`seg2::Held::to_runs`].
    runs: bool,
    block_characters: bool,
    /// Whether a term an index's directory lists, with where its postings
    /// are, is read from there and not from its dictionary block.
    own_terms: bool,
    /// The dictionary blocks kept, which may be those of other tables as
    /// well, and where this one's files are, by which its own are known.
    kept: Arc<DictionaryBlocks>,
    at: Box<str>,
    /// What is read of index files beyond their dictionary blocks, a term's
    /// rows and positions, kept between questions.
    slices: Option<Arc<Slices>>,
    /// What the questions under way hold together, where the reader counts
    /// it: what a file's part of an answer holds while it is worked out is
    /// counted there, and the rows it chose for as long as they are held.
    room: Option<Arc<dyn MemoryPool>>,
    pub work: IndexWork,
    /// For a test of where a directory is made again to hold less
    /// ([`Indexes::hold_less`]): whether the cache's lock was free each
    /// time one was.
    #[cfg(test)]
    made_again: Mutex<Vec<bool>>,
}

/// Dictionary blocks kept between questions, as they are stored: a question
/// about a term then needs no request to learn where the term's rows are,
/// and none at all when the block's count of them is the answer. When the
/// blocks pass `limit` bytes, those kept longest are let go, whichever
/// table they are of: a reader's tables share one of these
/// ([`Indexes::sharing_dictionary_blocks`]), and the limit is the reader's.
/// A block is known by its file's place, which holds the same bytes for as
/// long as it is there: a table the reader let go of finds its blocks again.
#[derive(Debug, Default)]
pub struct DictionaryBlocks {
    kept: Mutex<KeptBlocks>,
    /// What a file's place is made two numbers with, by which its blocks are
    /// known: drawn as the reader starts, so that nobody who names a table
    /// can name one whose numbers are another's.
    known_by: [std::hash::RandomState; 2],
}

impl DictionaryBlocks {
    pub fn of(bytes: usize) -> Arc<DictionaryBlocks> {
        Arc::new(DictionaryBlocks { kept: Mutex::new(KeptBlocks { limit: bytes, ..KeptBlocks::default() }), known_by: Default::default() })
    }

    fn lock(&self) -> std::sync::LockResult<std::sync::MutexGuard<'_, KeptBlocks>> {
        self.kept.lock()
    }

    /// What the index file at `key` of the table at `at` is known by: no two
    /// of any number of files have the same.
    fn file_of(&self, at: &str, key: &Path) -> [u64; 2] {
        self.known_by.each_ref().map(|by| std::hash::BuildHasher::hash_one(by, (at, key.as_ref())))
    }
}

/// A block, by its index file ([`DictionaryBlocks::file_of`]), row group and its
/// place there.
type BlockOf = ([u64; 2], u32, u32);

fn block_of(file: [u64; 2], group: usize, block: usize) -> BlockOf {
    (file, group as u32, block as u32)
}

#[derive(Debug, Default)]
struct KeptBlocks {
    limit: usize,
    bytes: usize,
    blocks: HashMap<BlockOf, Bytes>,
    order: VecDeque<BlockOf>,
}

impl KeptBlocks {
    /// What a block of `stored` bytes takes in memory: its bytes as the
    /// allocator rounds them, and what it is known by, which for a block of
    /// a small file is more. That is a place in a table that is filled to
    /// seven in thirty-two at the least, since what is taken out of it leaves
    /// a mark until it is made again; one in a ring filled to a half at the
    /// least; and the count of who holds the bytes.
    fn takes(stored: usize) -> usize {
        const PLACE: usize = (std::mem::size_of::<(BlockOf, Bytes)>() + 1) * 32 / 7;
        const TURN: usize = std::mem::size_of::<BlockOf>() * 2;
        const HELD: usize = 32;
        (stored + 8) * 9 / 8 + PLACE + TURN + HELD
    }

    fn keep(&mut self, block: BlockOf, stored: &[u8]) {
        if Self::takes(stored.len()) > self.limit || self.blocks.contains_key(&block) {
            return;
        }
        // A copy: what was read holds the block's neighbours as well.
        self.blocks.insert(block, Bytes::copy_from_slice(stored));
        self.order.push_back(block);
        self.bytes += Self::takes(stored.len());
        while self.bytes > self.limit {
            let Some(oldest) = self.order.pop_front() else { break };
            if let Some(gone) = self.blocks.remove(&oldest) {
                self.bytes -= Self::takes(gone.len());
            }
        }
    }
}

/// The share of an index file its last bytes are read as, to open it. The
/// directory is at the end and grows with the dictionary: in merged files of
/// ten million rows it is about 250 KiB, a 320th of the file, a fifth of it
/// the list of the terms stored on their own. A 256th read at once holds
/// it; a longer directory costs a second request.
const TAIL_SHARE: u64 = 256;
/// The most of an index file read to open it, before its directory's size
/// is known.
const TAIL_MAX: u64 = 4 << 20;

/// The share of an index file's directory read from its end to open the
/// file by the directory's first level. In merged files of ten million rows
/// the first level is 15 KiB of a directory of 750 to 790, a fiftieth; in
/// the files ingest writes, of a few hundred thousand rows, a 190th. A 32nd
/// holds it with the file's footer; a longer one costs a second request.
const FIRST_SHARE: u64 = 32;
/// The least read from the end of an index file to open it by its first
/// level: a directory no longer than this is read whole.
const FIRST_LEAST: u64 = 4 << 10;

fn join(a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    out.extend_from_slice(a);
    out.extend_from_slice(b);
    out
}

impl Indexes {
    pub fn new(tail_bytes: u64) -> Self {
        static TABLES: AtomicU64 = AtomicU64::new(0);
        Indexes { at: TABLES.fetch_add(1, Relaxed).to_string().into(), open: Mutex::new(HashMap::new()), tail_bytes: tail_bytes.max(64), tails: Mutex::default(), open_by: Open::Whole, first: AtomicBool::new(false), runs: false, block_characters: true, own_terms: true, kept: Arc::default(), slices: None, room: None, work: IndexWork::default(), #[cfg(test)] made_again: Mutex::default() }
    }

    /// The same, counting in `pool` what answering holds: the sets of rows
    /// of a file's terms while they are put together, and the set chosen
    /// for as long as it is held. A question whose part of a file has no
    /// room there is given up ([`crate::held::NoRoom`]).
    pub fn counting(self, pool: Arc<dyn MemoryPool>) -> Self {
        Indexes { room: Some(pool), ..self }
    }

    /// Room for `bytes` among what the questions hold, where that is
    /// counted: to the question this is asked for, where the task it is
    /// asked on says whose that is ([`crate::held::counted`]).
    fn room_for(&self, key: &Path, bytes: usize) -> Result<Option<MemoryReservation>> {
        let Some(pool) = &self.room else { return Ok(None) };
        let room = MemoryConsumer::new("index").register(&crate::held::room_of(pool));
        // A question the reader has let go of is refused as that, and not
        // as one for which there was no room.
        room.try_grow(bytes).map_err(|err| Self::no_room(key, bytes, err))?;
        Ok(Some(room))
    }

    /// Why the `bytes` that the part of an answer from the index of `key`
    /// holds have no room, where `err` refused them.
    pub(crate) fn no_room(key: &Path, bytes: usize, err: datafusion::error::DataFusionError) -> anyhow::Error {
        match crate::held::LetGo::said(&err) {
            true => anyhow::Error::new(crate::held::LetGo),
            false => anyhow::Error::new(crate::held::NoRoom(format!("the index of {key} has no room for the {bytes} bytes its part of the answer holds: {err}"))),
        }
    }

    /// The same, keeping in `slices` what questions read of the rows and
    /// positions of terms, for the questions after them.
    pub fn keeping_slices(self, slices: Option<Arc<Slices>>) -> Self {
        Indexes { slices, ..self }
    }

    /// The same, keeping up to `bytes` of the dictionary blocks questions
    /// read, for the questions after them.
    pub fn keeping_dictionary_blocks(self, bytes: usize) -> Self {
        self.sharing_dictionary_blocks(DictionaryBlocks::of(bytes))
    }

    /// The same, keeping them in `kept`, with those of other tables.
    pub fn sharing_dictionary_blocks(self, kept: Arc<DictionaryBlocks>) -> Self {
        Indexes { kept, ..self }
    }

    /// The same, of the table at `url`: what is kept of its files' blocks is
    /// found by whoever reads the table there next.
    pub fn at(self, url: &str) -> Self {
        Indexes { at: url.into(), ..self }
    }

    /// How many dictionary blocks are kept, and what they take in memory,
    /// with those of the tables they are kept with.
    pub fn kept(&self) -> (usize, usize) {
        let kept = self.kept.lock().expect("kept dictionary blocks");
        (kept.blocks.len(), kept.bytes)
    }

    /// The same, reading every dictionary block a prefix or pattern could be
    /// in, whatever an index says of the characters in each.
    pub fn without_block_characters(mut self) -> Self {
        self.block_characters = false;
        self
    }

    /// The same, opening index files as `by` says.
    pub fn opening(mut self, by: Open) -> Self {
        self.open_by = by;
        self.first = AtomicBool::new(by == Open::First);
        self
    }

    /// The same, holding of each directory's blocks only runs.
    pub fn in_runs(mut self) -> Self {
        self.runs = true;
        self
    }

    /// The same, finding every term in its dictionary block, whatever an
    /// index's directory lists of the terms stored on their own.
    pub fn without_own_terms(mut self) -> Self {
        self.own_terms = false;
        self
    }

    pub fn held(&self) -> (usize, usize) {
        let open = self.open.lock().expect("index cache");
        (open.len(), open.values().map(|i| i.resident).sum())
    }

    /// What the directories held are made of, summed: their bytes in their
    /// files, row groups, dictionary blocks and the bytes of the blocks'
    /// first terms, the terms listed and the bytes of those.
    pub fn shape(&self) -> [u64; 6] {
        let open = self.open.lock().expect("index cache");
        let mut shape = [0u64; 6];
        for index in open.values() {
            shape[0] += index.stored;
            for group in &index.directory.groups {
                shape[1] += 1;
                for (sum, part) in shape[2..].iter_mut().zip(group.shape()) {
                    *sum += part;
                }
            }
        }
        shape
    }

    /// Each index open: when it was last asked for, the bytes its directory
    /// holds in memory, how many of them are entries of blocks that holding
    /// them as runs lets go of, and how many are its lists of terms.
    pub fn asked(&self) -> Vec<(u64, Path, usize, usize, usize)> {
        self.open.lock().expect("index cache").iter().map(|(path, index)| (index.asked.load(Relaxed), path.clone(), index.resident, index.blocks, index.lists)).collect()
    }

    /// Of the directories held: how many hold their blocks as runs, and the
    /// bytes that are lists of terms.
    pub fn held_parts(&self) -> (usize, usize) {
        let open = self.open.lock().expect("index cache");
        (open.values().filter(|i| i.directory.in_runs()).count(), open.values().map(|i| i.lists).sum())
    }

    /// Hold less of the directories of the index files named: of those in
    /// `runs` the blocks as runs, which a question then reads the entries
    /// of beside the blocks themselves; of those in `lists` not the lists
    /// of terms, so that a term of theirs is found in its dictionary block,
    /// a round before its rows are read.
    ///
    /// A directory that is to hold less is made again, which copies it,
    /// and the one before it is freed. Neither is done under the cache's
    /// lock, which every question that opens an index takes: the
    /// directories are named under it, made again outside it, and put in
    /// the place of those they were made from under it, where those are
    /// still the ones held. One that a question changed meanwhile
    /// ([`Indexes::know`]) is left as it is, for the next time. What is
    /// returned holds every directory another was made from, replaced or
    /// not, and those made again of one that is no longer the one held:
    /// they are freed where it is dropped: see [`Parted`].
    pub fn hold_less(&self, runs: impl Fn(&Path) -> bool, lists: impl Fn(&Path) -> bool) -> Parted {
        let less: Vec<(Path, Arc<OpenIndex>, bool, bool)> = {
            let open = self.open.lock().expect("index cache");
            open.iter().map(|(path, index)| (path, index, index.blocks > 0 && runs(path), index.lists > 0 && lists(path))).filter(|(.., to_runs, no_lists)| *to_runs || *no_lists).map(|(path, index, to_runs, no_lists)| (path.clone(), index.clone(), to_runs, no_lists)).collect()
        };
        let made: Vec<(Path, Arc<OpenIndex>, Arc<OpenIndex>)> = less.into_iter().map(|(path, index, to_runs, no_lists)| (path, self.holding_less(&index, to_runs, no_lists), index)).collect();
        Parted::of(self.held_instead(made))
    }

    /// Hold each directory made again (a path, the directory, and the one
    /// it was made from) in the place of the one it was made from, where
    /// that is still the one held. Returns the ones no longer wanted, none
    /// of them freed here, under the cache's lock: every one a directory
    /// was made again from, which this may be the last to hold where the
    /// cache holds another by now or none, and those made again of a
    /// directory that is not the one held any more.
    fn held_instead(&self, made: Vec<(Path, Arc<OpenIndex>, Arc<OpenIndex>)>) -> Vec<Arc<OpenIndex>> {
        let mut unwanted = Vec::with_capacity(2 * made.len());
        let mut open = self.open.lock().expect("index cache");
        for (path, new, old) in made {
            match open.get_mut(&path) {
                Some(held) if Arc::ptr_eq(held, &old) => {
                    // What was asked of it while it was made again is not forgotten.
                    new.asked.store(held.asked.load(Relaxed), Relaxed);
                    *held = new;
                }
                _ => unwanted.push(new),
            }
            unwanted.push(old);
        }
        unwanted
    }

    /// `index` with less of its directory: its blocks as runs, and without
    /// its lists of terms. Under no lock of the cache's.
    fn holding_less(&self, index: &OpenIndex, to_runs: bool, no_lists: bool) -> Arc<OpenIndex> {
        #[cfg(test)]
        self.made_again.lock().expect("a test's record").push(self.open.try_lock().is_ok());
        let mut directory = index.directory.clone();
        if to_runs {
            directory.to_runs();
        }
        if no_lists {
            directory.forget_lists();
        }
        let held = directory.resident_bytes();
        // The same index as before: its dictionary blocks stay kept.
        Arc::new(OpenIndex { asked: AtomicU64::new(index.asked.load(Relaxed)), id: index.id, blob: index.blob, directory, fields: index.fields.clone(), keys: index.keys.clone(), resident: held.all + index.keys.as_ref().map_or(0, |keys| keys.table.resident_bytes()), lists: held.lists, blocks: held.blocks, stored: index.stored, whole: false })
    }

    /// Hold, of the directory of the index opened as `id` at `key`, the
    /// entries of the runs of blocks in `runs` as well: each a row group,
    /// a run and the entries as a question read them.
    fn know(&self, key: &Path, id: u64, runs: Vec<(usize, usize, Bytes)>) {
        if runs.is_empty() || id == u64::MAX {
            return;
        }
        let mut open = self.open.lock().expect("index cache");
        let Some(index) = open.get_mut(key).filter(|index| index.id == id) else { return };
        let mut directory = index.directory.clone();
        for (g, group) in directory.groups.iter_mut().enumerate() {
            let read: Vec<(usize, &[u8])> = runs.iter().filter(|(of, ..)| *of == g).map(|(_, m, entries)| (*m, &entries[..])).collect();
            if read.is_empty() {
                continue;
            }
            // The question itself reports entries that are not the run's.
            let Ok(knowing) = group.knowing(read) else { return };
            *group = knowing;
        }
        let held = directory.resident_bytes();
        *index = Arc::new(OpenIndex { asked: AtomicU64::new(index.asked.load(Relaxed)), id: index.id, blob: index.blob, directory, fields: index.fields.clone(), keys: index.keys.clone(), resident: held.all + index.keys.as_ref().map_or(0, |keys| keys.table.resident_bytes()), lists: held.lists, blocks: held.blocks, stored: index.stored, whole: index.whole });
    }

    /// Let go of the directories of the index files `keep` does not want.
    /// The dictionary blocks kept of them go as newer ones push them out.
    /// They are taken out of the cache here and freed by the caller, where
    /// what is returned is dropped: see [`Parted`].
    pub fn retain(&self, keep: impl Fn(&Path) -> bool) -> Parted {
        let gone: Vec<(Path, Arc<OpenIndex>)> = self.open.lock().expect("index cache").extract_if(|path, _| !keep(path)).collect();
        Parted::of(gone)
    }

    /// What the table says of its index files: how many bytes at the end of
    /// each hold its directory. Each is then opened with one request for
    /// exactly those. It is the table's word and nothing read of the files,
    /// so it stays when what was read of them is let go; what was said of
    /// the table's files before is forgotten.
    pub fn tell_tails(&self, tails: impl IntoIterator<Item = (Path, u64)>) {
        self.tell_tails_keeping(tails, |_| false);
    }

    /// The same when the reader comes to answer from another version of the
    /// table: `tails` are that version's, and how index files are opened is
    /// decided from them alone. Of what was said before, what `beside`
    /// wants stays: the index files of the versions the reader keeps beside
    /// the one it answers from ([`Indexes::tell_tails_beside`]).
    pub fn tell_tails_keeping(&self, tails: impl IntoIterator<Item = (Path, u64)>, beside: impl Fn(&Path) -> bool) {
        let mut tails: HashMap<Path, u64> = tails.into_iter().collect();
        // Directories that would not stay held together are not read whole.
        if let Open::FirstPast(bytes) = self.open_by {
            self.first.store(tails.values().sum::<u64>() > bytes, Relaxed);
        }
        let mut told = self.tails.lock().expect("index tails");
        for (path, tail) in told.drain().filter(|(path, _)| beside(path)) {
            tails.entry(path).or_insert(tail);
        }
        *told = tails;
    }

    /// What a version of the table says of its index files that the reader
    /// reads beside the one it answers its own questions from: added to
    /// what was said. How index files are opened stays as the version it
    /// answers from decided it.
    pub fn tell_tails_beside(&self, tails: impl IntoIterator<Item = (Path, u64)>) {
        self.tails.lock().expect("index tails").extend(tails);
    }

    /// Forget what the table said of the index files `keep` does not want.
    pub fn forget_tails(&self, keep: impl Fn(&Path) -> bool) {
        self.tails.lock().expect("index tails").retain(|path, _| keep(path));
    }

    /// Of how many index files the table has said where their directories
    /// lie, and whether index files are opened by their first levels now.
    pub fn tails_told(&self) -> (usize, bool) {
        (self.tails.lock().expect("index tails").len(), self.first.load(Relaxed))
    }

    /// Open the index file at `key`, `size` bytes long.
    pub async fn open(&self, store: &dyn ObjectStore, key: &Path, size: u64) -> Result<Arc<OpenIndex>> {
        if let Some(index) = self.open.lock().expect("index cache").get(key) {
            index.asked.store(asked_now(), Relaxed);
            return Ok(index.clone());
        }
        let started = Instant::now();
        let told = self.tails.lock().expect("index tails").get(key).copied().filter(|tail| (16..=size).contains(tail));
        // By its first level, a share of what the table says holds the
        // directory is read, and the whole of it where that is short.
        let first = self.first.load(Relaxed);
        let tail_start = size.saturating_sub(match told {
            Some(told) if first => (told / FIRST_SHARE).max(FIRST_LEAST).min(told),
            Some(told) => told,
            None if first => self.tail_bytes,
            None => self.tail_bytes.max((size / TAIL_SHARE).min(TAIL_MAX)),
        });
        let tail = store.get_range(key, tail_start..size).await.with_context(|| format!("read the end of {key}"))?;
        let n = tail.len();
        ensure!(n >= 16 && &tail[n - 4..] == b"PFA1", "{key} is not a Puffin file");
        let footer_len = u32::from_le_bytes(tail[n - 12..n - 8].try_into().expect("four bytes")) as usize;
        let footer_start = (n - 12).checked_sub(footer_len).with_context(|| format!("the footer of {key} is longer than what was read"))?;
        let footer: serde_json::Value = serde_json::from_slice(&tail[footer_start..n - 12]).with_context(|| format!("the footer of {key}"))?;
        let blob = &footer["blobs"][0];
        ensure!(
            [SEG2_BLOB_TYPE, SEG3_BLOB_TYPE, SEG4_BLOB_TYPE].iter().any(|kind| blob["type"] == *kind) && blob.get("compression-codec").is_none(),
            "{key} does not hold a segmented index"
        );
        let place = blob["offset"].as_u64().zip(blob["length"].as_u64());
        let (offset, length) = place.with_context(|| format!("the footer of {key} is damaged: it does not say where the index is"))?;
        let blob_end = offset.checked_add(length).filter(|&end| length >= TRAILER_LEN as u64 && end <= size).with_context(|| format!("the index of {key} is outside its file"))?;
        // A table of keys lies between the index and the footer. Where what
        // was read ends short of the index's trailer because of it, the
        // trailer and as much again before it are one more request.
        let (tail, tail_start) = if blob_end - (TRAILER_LEN as u64) < tail_start {
            let from = (blob_end - TRAILER_LEN as u64).saturating_sub(size - tail_start);
            let head = store.get_range(key, from..tail_start).await.with_context(|| format!("read the end of the index of {key}"))?;
            self.work.first_more.fetch_add(1, Relaxed);
            (Bytes::from(join(&head, &tail)), from)
        } else {
            (tail, tail_start)
        };
        let in_tail = |range: Range<u64>| (range.start - tail_start) as usize..(range.end - tail_start) as usize;
        let blobs = footer["blobs"].as_array().map(Vec::as_slice).unwrap_or_default();
        let keys = match blobs.iter().find(|blob| blob["type"] == KEYS_TABLE_BLOB_TYPE).zip(blobs.iter().find(|blob| blob["type"] == KEYS_BLOB_TYPE)) {
            Some((table, buckets)) => {
                let place = |blob: &serde_json::Value| Some(blob["offset"].as_u64()?..blob["offset"].as_u64()?.checked_add(blob["length"].as_u64()?)?);
                let (at, held) = place(table).zip(place(buckets)).filter(|(at, held)| at.end <= size && held.end <= size).with_context(|| format!("the keys of {key} are outside its file"))?;
                let stored = match at.start >= tail_start {
                    true => tail.slice(in_tail(at)),
                    false => store.get_range(key, at).await.with_context(|| format!("read the table of keys of {key}"))?,
                };
                let parsed = KeyTable::parse(&stored).with_context(|| format!("the table of keys of {key}"))?;
                ensure!(parsed.len() == held.end - held.start, "the buckets of keys of {key} are not as long as their table says");
                let attributes = table["properties"][ATTRIBUTES_PROPERTY].as_str().unwrap_or_default().split(',').filter(|map| !map.is_empty()).map(str::to_string).collect();
                Some(Arc::new(Keys { column: table["properties"]["column"].as_str().unwrap_or_default().to_string(), attributes, table: parsed, buckets: held.start }))
            }
            None => None,
        };
        let damaged = |why: anyhow::Error| anyhow::anyhow!("the end of the index of {key} is damaged: {why:#}");
        let trailer = Trailer::parse(&tail[in_tail(blob_end - TRAILER_LEN as u64..blob_end)]).map_err(damaged)?;
        let dir = trailer.directory_within(length).map_err(damaged)?;
        let dir = offset + dir.start..offset + dir.end;
        // What was read of the directory: its end.
        let end = &tail[..in_tail(tail_start..dir.end.max(tail_start)).end];
        let mut level = None;
        if first && dir.start < tail_start {
            // The first level is the end of the directory and says how long
            // it is; what of it was not read is one more request.
            if let Some(len) = seg2::first_level_len(end).map(|len| len as u64).filter(|&len| len <= trailer.dir_len) {
                let from = dir.end - len;
                level = if from >= tail_start {
                    Held::parse_first(&end[(from - tail_start) as usize..], &trailer)
                } else {
                    let head = store.get_range(key, from..tail_start).await.with_context(|| format!("read the first level of the directory of {key}"))?;
                    self.work.first_more.fetch_add(1, Relaxed);
                    Held::parse_first(&join(&head, end), &trailer)
                }
                .with_context(|| format!("the index directory of {key}"))?;
            }
        }
        let by_first = level.is_some();
        let directory = match level {
            Some(level) => level,
            None if dir.start >= tail_start => Held::parse(&tail[in_tail(dir)], &trailer).with_context(|| format!("the index directory of {key}"))?,
            None => {
                // The directory is longer than the tail: read the part before it.
                let head = store.get_range(key, dir.start..tail_start).await.with_context(|| format!("read the directory of {key}"))?;
                Held::parse(&join(&head, end), &trailer).with_context(|| format!("the index directory of {key}"))?
            }
        };
        self.work.opened_first.fetch_add(u64::from(by_first), Relaxed);
        let mut directory = directory;
        if !self.block_characters {
            directory.forget_chars();
        }
        if !self.own_terms {
            directory.forget_lists();
        }
        if self.runs {
            directory.to_runs();
        }
        let fields = blob["properties"][FIELDS_PROPERTY].as_str().unwrap_or_default().split(',').filter(|name| !name.is_empty()).map(str::to_string).collect();
        let id = self.work.opened.fetch_add(1, Relaxed);
        let held = directory.resident_bytes();
        if let Some(keys) = &keys {
            ensure!(keys.table.rows == u64::from(directory.n_rows), "the keys of {key} are of {} rows and its index of {}", keys.table.rows, directory.n_rows);
        }
        let keyed = keys.as_ref().map_or(0, |keys| keys.table.resident_bytes());
        let index = Arc::new(OpenIndex { asked: AtomicU64::new(asked_now()), id, blob: offset, directory, fields, keys, resident: held.all + keyed, lists: held.lists, blocks: held.blocks, stored: trailer.dir_len, whole: false });
        self.work.open_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
        self.open.lock().expect("index cache").insert(key.clone(), index.clone());
        Ok(index)
    }

    /// The rows of the data file whose index file is at `key` that may hold
    /// one of `values` in `column`: every row that does, and with them the
    /// rows of a value that shares a key with one. One request for the
    /// buckets the values' keys are in, by a reader that has the index open.
    ///
    /// None when the file does not list its rows by that column, or lists
    /// none for a value because too many hold it: any row may hold one.
    pub async fn key_rows(&self, store: &dyn ObjectStore, key: &Path, size: u64, column: &str, values: &[Vec<u8>]) -> Result<Option<Bitmap>> {
        let index = self.open(store, key, size).await?;
        let Some(keys) = index.keys.as_ref().filter(|keys| keys.column == column) else { return Ok(None) };
        let hashes: Vec<u64> = values.iter().map(|value| siglake::keys::key_hash(value)).collect();
        self.rows_of_keys(store, key, &index, keys, &hashes).await
    }

    /// The rows of the data file whose index file is at `key` that the
    /// file's keys list under one of `attributes`, each the map it is of
    /// and its term: the rows that hold one where too few do for it to be a
    /// term, and with them the rows of whatever shares a key with one. The
    /// rows the index's terms list are not among them.
    ///
    /// None when the file's keys do not hold the attributes of one of the
    /// maps, or list no rows for an attribute because too many hold it: any
    /// row may hold one.
    pub async fn attribute_rows(&self, store: &dyn ObjectStore, key: &Path, size: u64, attributes: &[(String, Vec<u8>)]) -> Result<Option<Bitmap>> {
        let index = self.open(store, key, size).await?;
        // A file's keys hold the attributes of the maps of typed values
        // that stand beside the maps they say they hold those of.
        let Some(keys) = index.keys.as_ref().filter(|keys| attributes.iter().all(|(map, _)| keys.attributes.iter().any(|of| of.as_str() == siglake::batch::typed_base(map).unwrap_or(map.as_str())))) else { return Ok(None) };
        let hashes: Vec<u64> = attributes.iter().map(|(_, term)| attribute_hash(term)).collect();
        self.rows_of_keys(store, key, &index, keys, &hashes).await
    }

    /// What the keys of an index file list for what hashes to `hashes`.
    async fn rows_of_keys(&self, store: &dyn ObjectStore, key: &Path, index: &OpenIndex, keys: &Keys, hashes: &[u64]) -> Result<Option<Bitmap>> {
        self.work.lookups.fetch_add(1, Relaxed);
        let mut rows = Bitmap::empty(index.directory.n_rows);
        let mut wanted: Vec<(u64, Range<u64>)> = hashes.iter().map(|hash| keys.table.key_of(*hash)).map(|key| (key, keys.table.bucket(key))).filter(|(_, bucket)| !bucket.is_empty()).collect();
        wanted.sort_unstable_by_key(|(key, _)| *key);
        wanted.dedup_by_key(|(key, _)| *key);
        if wanted.is_empty() {
            return Ok(Some(rows));
        }
        let places: Vec<Range<u64>> = wanted.iter().map(|(_, bucket)| keys.buckets + bucket.start..keys.buckets + bucket.end).collect();
        let read = store.get_ranges(key, &places).await.with_context(|| format!("read the keys of {key}"))?;
        for ((wanted, _), bucket) in wanted.iter().zip(&read) {
            match keys.table.find(*wanted, bucket).with_context(|| format!("the keys of {key}"))? {
                Found::Absent => {}
                Found::Rows(held) => held.iter().for_each(|row| rows.set(*row)),
                Found::Many => return Ok(None),
            }
        }
        Ok(Some(rows))
    }

    /// Where the index file at `key` has the terms that begin with `prefix`,
    /// where it holds the attributes of `map`; none where it does not. The
    /// terms are those of the row groups of the index that `of` says are
    /// asked of, by where their rows are in the file.
    pub(crate) async fn terms_under(&self, store: &dyn ObjectStore, key: &Path, size: u64, map: &str, prefix: &[u8], of: impl Fn(&Range<u64>) -> bool) -> Result<Option<TermsUnder>> {
        let index = self.open(store, key, size).await?;
        if !index.holds(map) {
            return Ok(None);
        }
        let directory = &index.directory;
        let mut fetch = Fetch::default();
        // Of a directory held as runs of blocks the runs are read first,
        // which say where their blocks are.
        let mut read: Option<Vec<seg2::HeldGroup>> = None;
        if directory.in_runs() {
            let asking = directory.asking();
            let mut runs: Vec<(usize, usize)> = Vec::new();
            for (g, group) in asking.groups.iter().enumerate() {
                group.blocks_for_prefix(prefix).for_each(|b| drop(group.block(b)));
                for m in group.asked() {
                    fetch.want(index.blob, Section::Entries(g, m), group.run_places(m).0);
                    runs.push((g, m));
                }
            }
            fetch.run(store, key, self.slices.as_deref(), true).await?;
            let mut groups = Vec::with_capacity(directory.groups.len());
            for (g, group) in directory.groups.iter().enumerate() {
                let mut entries: Vec<(usize, &[u8])> = Vec::new();
                for (_, m) in runs.iter().filter(|(of, _)| *of == g) {
                    entries.push((*m, fetch.held.get(&Section::Entries(g, *m)).context("index: the entries of a run of blocks were not read")?));
                }
                groups.push(group.with_runs(entries).with_context(|| format!("a run of blocks of {key}"))?);
            }
            read = Some(groups);
        }
        let groups: &[seg2::HeldGroup] = read.as_deref().unwrap_or(&directory.groups);
        let (mut blocks, mut rows) = (Vec::new(), Vec::new());
        for (g, group) in groups.iter().enumerate() {
            let its = u64::from(group.head.first_row)..u64::from(group.head.first_row) + u64::from(group.head.n_rows);
            if of(&its) {
                blocks.extend(group.blocks_for_prefix(prefix).map(|b| (g, b, group.block(b))));
                rows.push(its);
            }
        }
        Ok(Some(TermsUnder { index, blocks, rows, prefix: prefix.to_vec() }))
    }

    /// Give `each` the terms of `under`, which are of the index file at
    /// `key`. One comes once for each row group of the index that has it.
    ///
    /// Counted to the question while they are read: the blocks as they are
    /// stored. They are opened one at a time.
    pub(crate) async fn each_term(&self, store: &dyn ObjectStore, key: &Path, under: &TermsUnder, mut each: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let directory = &under.index.directory;
        let _room = self.room_for(key, under.bytes() as usize)?;
        let mut fetch = Fetch::default();
        for (g, b, block) in &under.blocks {
            fetch.want(under.index.blob, Section::Dictionary(*g, *b), block.dict.range());
        }
        fetch.run(store, key, self.slices.as_deref(), true).await?;
        for (g, b, block) in &under.blocks {
            let stored = fetch.held.get(&Section::Dictionary(*g, *b)).context("index: a dictionary block was not read")?;
            let opened = block.dict.open(stored)?;
            let mut terms = seg2::Terms::new(&opened, directory.version, &directory.groups[*g].head, block)?;
            while terms.next()?.is_some() {
                if terms.term().starts_with(&under.prefix) {
                    each(terms.term())?;
                }
            }
        }
        Ok(())
    }

    /// Ask the index file at `key` which rows of its data file match `node`.
    /// With `need_rows` unset a count is enough.
    pub async fn ask(&self, store: &dyn ObjectStore, key: &Path, size: u64, node: &Node, need_rows: bool) -> Result<Matched> {
        Ok(self.answer(store, key, size, node, need_rows, &[], None).await?.0)
    }

    /// [`Indexes::ask`], from what a term pack holds of the file when `over`
    /// is given: the index file itself is not read.
    pub async fn ask_over(&self, store: &dyn ObjectStore, key: &Path, size: u64, node: &Node, need_rows: bool, over: Option<&Prefetched>) -> Result<Matched> {
        Ok(self.answer(store, key, size, node, need_rows, &[], over).await?.0)
    }

    /// [`Indexes::count_by`], from what a term pack holds of the file when
    /// `over` is given.
    pub async fn count_by_over(&self, store: &dyn ObjectStore, key: &Path, size: u64, node: &Node, columns: &[String], over: Option<&Prefetched>) -> Result<(Matched, Option<ValueCounts>)> {
        self.answer(store, key, size, node, true, columns, over).await
    }

    /// Ask the index file at `key` how many of the rows matching `node` hold
    /// each value of `columns`: one column, or two for each pair of values.
    /// Values no row holds are left out. The counts are `None` when the index
    /// cannot say: it does not hold the values of a column, or some row's
    /// value is too long to be a term. The rows matching `node` come with
    /// either answer, as [`Indexes::ask`] gives them when rows are wanted.
    pub async fn count_by(&self, store: &dyn ObjectStore, key: &Path, size: u64, node: &Node, columns: &[String]) -> Result<(Matched, Option<ValueCounts>)> {
        self.answer(store, key, size, node, true, columns, None).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn answer(&self, store: &dyn ObjectStore, key: &Path, size: u64, node: &Node, need_rows: bool, by: &[String], over: Option<&Prefetched>) -> Result<(Matched, Option<ValueCounts>)> {
        let started = Instant::now();
        let mut waits = [Duration::ZERO; 3];
        let answer = self.answer_timed(store, key, size, node, need_rows, by, over, &mut waits).await;
        let lookup = started.elapsed();
        let parts = [lookup, waits[0], waits[1], waits[2], lookup.saturating_sub(waits.iter().sum())];
        for (longest, part) in self.work.longest_ns.iter().zip(parts) {
            longest.fetch_max(part.as_nanos() as u64, Relaxed);
        }
        answer
    }

    /// [`Indexes::answer`], adding to `waits` the time spent opening the
    /// index file, fetching dictionary blocks and fetching postings.
    #[allow(clippy::too_many_arguments)]
    async fn answer_timed(&self, store: &dyn ObjectStore, key: &Path, size: u64, node: &Node, need_rows: bool, by: &[String], over: Option<&Prefetched>, waits: &mut [Duration; 3]) -> Result<(Matched, Option<ValueCounts>)> {
        let wait = Instant::now();
        let index = match over {
            Some(over) => over.index.clone(),
            None => self.open(store, key, size).await?,
        };
        waits[0] += wait.elapsed();
        let directory = &index.directory;
        let n_rows = directory.n_rows;
        self.work.lookups.fetch_add(1, Relaxed);
        if *node == Node::True && by.is_empty() {
            return Ok((Matched::Count(u64::from(n_rows)), None));
        }
        let counted = if need_rows { None } else { node.counted() };
        // Stretches of a column's values by themselves, or the rows outside
        // them: counted from the dictionary as one term is.
        let span_counted = if need_rows { None } else { node.spans_counted() };
        let count_only = counted.is_some() || span_counted.is_some();

        // What the question needs: for a word or a value, the one block that
        // can hold it, in each row group; for a prefix or a pattern, a run
        // of blocks.
        let mut leaves = Vec::new();
        node.leaves(&mut leaves);
        // The index answers for the words it holds, and nothing shorter.
        let held = if directory.positions() { Indexed::POSITIONS } else { Indexed::WORDS };
        if let Some(leaf) = leaves.iter().find(|leaf| !leaf.indexed(held)) {
            bail!("{key} cannot answer {leaf:?}: it holds words of {} bytes or more, {} where they stand", held.min_word, if held.positions { "and" } else { "and not" });
        }
        let mut values = Vec::new();
        node.values(&mut values);
        if let Some((column, _)) = values.iter().find(|(column, value)| !index.holds(column) || value.len() > FIELD_VALUE_MAX) {
            bail!("{key} cannot say which rows hold a value of {column}: it holds the values of [{}], up to {FIELD_VALUE_MAX} bytes long", index.fields.join(", "));
        }
        let mut terms: Vec<Vec<u8>> = values.iter().map(|(column, value)| field_term(column, value.as_bytes())).collect();
        // The stretches of values asked for: the term each starts at and the
        // one it stops before.
        let mut between = Vec::new();
        node.spans(&mut between);
        if let Some((column, _, _)) = between.iter().find(|(column, _, _)| !index.holds(column)) {
            bail!("{key} cannot say which rows hold a value of {column}: it holds the values of [{}]", index.fields.join(", "));
        }
        let mut spans: Vec<(Vec<u8>, Vec<u8>)> = between.iter().map(|(column, from, to)| (field_term(column, from.as_bytes()), field_term(column, to.as_bytes()))).collect();
        spans.sort_unstable();
        spans.dedup();
        let mut attributes = Vec::new();
        node.attributes(&mut attributes);
        // The attributes of a map of typed values are held where those of
        // the map it stands beside are.
        if let Some((map, _)) = attributes.iter().find(|(map, _)| !index.holds(siglake::batch::typed_base(map).unwrap_or(map))) {
            bail!("{key} cannot say which rows hold an attribute of {map}: it holds [{}]", index.fields.join(", "));
        }
        terms.extend(attributes.into_iter().map(|(_, term)| term));
        let mut scans: Vec<&Text> = Vec::new();
        let mut phrases: Vec<&Text> = Vec::new();
        let mut phrase_words: Vec<&str> = Vec::new();
        for leaf in leaves {
            match leaf {
                Text::All(w) | Text::Any(w) => terms.extend(w.iter().map(|word| word.as_bytes().to_vec())),
                Text::Prefix(_) | Text::Pattern(_) => scans.push(leaf),
                Text::Phrase(w) => {
                    phrases.push(leaf);
                    phrase_words.extend(w.iter().map(String::as_str));
                }
            }
        }
        terms.sort_unstable();
        terms.dedup();
        scans.dedup();
        phrases.dedup();
        phrase_words.sort_unstable();
        phrase_words.dedup();

        // Counting by columns: the index must hold the values of each. Which
        // rows hold a value matters only when the question leaves rows out,
        // or values are paired; else the dictionary's count of them will do.
        let mut grouped = !by.is_empty() && by.len() <= 2 && by.iter().all(|column| index.holds(column));
        let prefixes: Vec<Vec<u8>> = if grouped { by.iter().map(|column| field_prefix(column)).collect() } else { Vec::new() };
        let value_rows = *node != Node::True || by.len() == 2;

        // Round one: the dictionary blocks. With each term's block come the
        // postings its terms share, before knowing the term is there: in the
        // newer layout they lie next to the block, and in the older one they
        // are a few kilobytes where a second round trip is longer.
        //
        // A term the directory lists needs no block: the directory says
        // where its postings are, and they are asked for in this round. Those
        // are the terms in many rows, whose postings were a round of their
        // own after the block's.
        let version = directory.version;
        let mut fetch = Fetch::default();
        if let Some(over) = over {
            fetch.held = over.held.clone();
        }
        // Where the directory lists every value of a column, the values
        // there are to count by are read from it and not from the blocks.
        let values_listed = index.whole || directory.values_listed;
        let plan = |groups: &[seg2::HeldGroup], fetch: &mut Fetch| {
            for (g, group) in groups.iter().enumerate() {
                for term in &terms {
                    let Some(b) = group.block_for(term) else { continue };
                    if let Some(entry) = group.own_entry(term) {
                        if !count_only {
                            fetch.want_postings(index.blob, group, g, b, &entry);
                        }
                        continue;
                    }
                    if index.lists(term) {
                        continue;
                    }
                    let block = group.block(b);
                    fetch.want(index.blob, Section::Dictionary(g, b), block.dict.range());
                    if !count_only {
                        fetch.want(index.blob, Section::Shared(g, b), block.postings.range());
                    }
                }
                for (from, to) in &spans {
                    // The values the directory lists are known now, and their
                    // rows are asked for. Where it does not list every value
                    // the blocks say which others there are, and the postings
                    // their terms share come with them.
                    if !count_only {
                        for (term, entry) in group.own_between(from, to) {
                            if let Some(b) = group.block_for(term) {
                                fetch.want_postings(index.blob, group, g, b, &entry);
                            }
                        }
                    }
                    if index.lists(from) {
                        continue;
                    }
                    for b in group.blocks_between(from, to) {
                        let block = group.block(b);
                        fetch.want(index.blob, Section::Dictionary(g, b), block.dict.range());
                        if !count_only {
                            fetch.want(index.blob, Section::Shared(g, b), block.postings.range());
                        }
                    }
                }
                for scan in &scans {
                    // The words that match are known once the blocks are read.
                    // Those the directory lists are known now; and where few
                    // blocks can hold a match, the postings their terms share
                    // come with them, so that no round follows this one.
                    let few = group.listed() && scan_blocks(group, scan).take(SCAN_BLOCKS_WITH_POSTINGS + 1).count() <= SCAN_BLOCKS_WITH_POSTINGS;
                    for b in scan_blocks(group, scan) {
                        let block = group.block(b);
                        fetch.want(index.blob, Section::Dictionary(g, b), block.dict.range());
                        if few {
                            fetch.want(index.blob, Section::Shared(g, b), block.postings.range());
                        }
                    }
                    let listed: Box<dyn Iterator<Item = (&[u8], seg2::Entry)> + '_> = match scan {
                        Text::Prefix(prefix) => Box::new(group.own_with_prefix(prefix.as_bytes())),
                        Text::Pattern(pattern) => Box::new(group.own_terms().filter(|(term, _)| siglake::index::is_word(term) && glob(pattern.as_bytes(), term))),
                        _ => Box::new(std::iter::empty()),
                    };
                    for (term, entry) in listed {
                        if let Some(b) = group.block_for(term) {
                            fetch.want_postings(index.blob, group, g, b, &entry);
                        }
                    }
                }
                // A phrase all of whose words the directory lists is in the row
                // group, as far as an index can say: their rows and positions
                // are wanted now. With a word it does not list, the blocks say
                // first whether that word is there at all.
                for phrase in &phrases {
                    let Text::Phrase(its_words) = phrase else { continue };
                    let entries: Vec<Option<seg2::Entry>> = its_words.iter().map(|word| group.own_entry(word.as_bytes())).collect();
                    if entries.iter().all(Option::is_some) {
                        for (word, entry) in its_words.iter().zip(entries.iter().flatten()) {
                            let Some(b) = group.block_for(word.as_bytes()) else { continue };
                            fetch.want_postings(index.blob, group, g, b, entry);
                            fetch.want_positions(index.blob, group, g, b, entry);
                        }
                    }
                }
                for word in &phrase_words {
                    let Some(b) = group.block_for(word.as_bytes()) else { continue };
                    if let Some(entry) = group.own_entry(word.as_bytes()) {
                        // What it shares with its block's terms is asked for
                        // once the other words are known to be there.
                        if entry.shares() {
                            group.note(b);
                        }
                        continue;
                    }
                    if index.whole {
                        continue;
                    }
                    let block = group.block(b);
                    fetch.want(index.blob, Section::Dictionary(g, b), block.dict.range());
                    // A word the directory could list and does not has its
                    // rows and positions in what its block's terms share.
                    if group.listed() {
                        fetch.want(index.blob, Section::Shared(g, b), block.postings.range());
                        fetch.want(index.blob, Section::SharedPositions(g, b), block.positions.range());
                    }
                }
                for prefix in &prefixes {
                    for b in value_blocks(group, prefix).filter(|_| !values_listed) {
                        let block = group.block(b);
                        fetch.want(index.blob, Section::Dictionary(g, b), block.dict.range());
                        if value_rows {
                            fetch.want(index.blob, Section::Shared(g, b), block.postings.range());
                        }
                    }
                    if value_rows {
                        for (term, entry) in group.own_with_prefix(prefix) {
                            if let Some(b) = group.block_for(term) {
                                fetch.want_postings(index.blob, group, g, b, &entry);
                            }
                        }
                    }
                }
            }
        };
        // A directory held as runs of blocks does not say which block a term
        // is in, nor where the block is. It is asked what the question needs
        // and notes the runs; their entries are read, a few hundred bytes
        // each, and with them the runs' dictionary blocks, which lie one
        // after another, and whatever else is known to be wanted. The round
        // stands where the round for the dictionary blocks would.
        let mut read: Option<Vec<seg2::HeldGroup>> = None;
        let mut from_runs = 0u64;
        if directory.in_runs() {
            let asking = directory.asking();
            plan(&asking.groups, &mut fetch);
            let mut runs: Vec<(usize, usize)> = Vec::new();
            for (g, group) in asking.groups.iter().enumerate() {
                for m in group.asked() {
                    let (entries, frames) = group.run_places(m);
                    fetch.want(index.blob, Section::Entries(g, m), entries);
                    fetch.want(index.blob, Section::Run(g, m), frames);
                    runs.push((g, m));
                }
            }
            let wait = Instant::now();
            ensure!(over.is_none() || fetch.wanted.is_empty(), "a term pack lacks {} sections that {key} needs for the question", fetch.wanted.len());
            fetch.run(store, key, self.slices.as_deref(), true).await?;
            waits[1] += wait.elapsed();
            let mut groups = Vec::with_capacity(directory.groups.len());
            for (g, group) in directory.groups.iter().enumerate() {
                let mut entries: Vec<(usize, &[u8])> = Vec::new();
                for (_, m) in runs.iter().filter(|(of, _)| *of == g) {
                    entries.push((*m, fetch.held.get(&Section::Entries(g, *m)).context("index: the entries of a run of blocks were not read")?));
                }
                groups.push(group.with_runs(entries).with_context(|| format!("a run of blocks of {key}"))?);
            }
            // Each block's part of what was read with its run.
            for (g, m) in &runs {
                let group = &groups[*g];
                let (_, frames) = group.run_places(*m);
                let Some(stored) = fetch.held.get(&Section::Run(*g, *m)).cloned() else { continue };
                let part = |span: &Span| (span.len > 0 && frames.start <= span.offset && span.range().end <= frames.end).then(|| stored.slice((span.offset - frames.start) as usize..(span.range().end - frames.start) as usize));
                for b in group.run_blocks(*m) {
                    let block = group.block(b);
                    if let Some(bytes) = part(&block.dict) {
                        fetch.held.insert(Section::Dictionary(*g, b), bytes);
                        from_runs += 1;
                    }
                    if let Some(bytes) = part(&block.postings) {
                        fetch.held.insert(Section::Shared(*g, b), bytes);
                    }
                }
            }
            // What was read of the directory is known from now on: the
            // question after this one asks for a term's block alone.
            self.know(key, index.id, runs.iter().filter_map(|(g, m)| Some((*g, *m, fetch.held.get(&Section::Entries(*g, *m))?.clone()))).collect());
            read = Some(groups);
        }
        let groups: &[seg2::HeldGroup] = read.as_deref().unwrap_or(&directory.groups);
        plan(groups, &mut fetch);
        // A dictionary block kept from an earlier question is not asked for
        // again. With every block at hand, neither are the postings their
        // terms share: the blocks say at once which postings the question
        // needs, and the round after this one fetches exactly those.
        let mut to_read: Vec<(usize, usize)> = Vec::new();
        let mut kept_here = 0u64;
        let file = self.kept.file_of(&self.at, key);
        {
            let kept = self.kept.lock().expect("kept dictionary blocks");
            let wanted: Vec<Section> = fetch.wanted.keys().copied().collect();
            for section in wanted {
                let Section::Dictionary(g, b) = section else { continue };
                match kept.blocks.get(&block_of(file, g, b)) {
                    Some(stored) => {
                        fetch.wanted.remove(&section);
                        fetch.held.insert(section, stored.clone());
                        kept_here += 1;
                    }
                    None => to_read.push((g, b)),
                }
            }
        }
        if to_read.is_empty() && (kept_here > 0 || from_runs > 0) {
            fetch.wanted.retain(|section, _| !matches!(section, Section::Shared(..) | Section::SharedPositions(..)));
        }
        let wait = Instant::now();
        // What a pack gave is all there is to read with: its places are
        // not places in the index file.
        ensure!(over.is_none() || fetch.wanted.is_empty(), "a term pack lacks {} sections that {key} needs for the question", fetch.wanted.len());
        // Dictionary blocks are kept below, each as a copy of its own.
        let blocks_kept = self.kept.lock().expect("kept dictionary blocks").limit > 0;
        fetch.run(store, key, self.slices.as_deref(), !blocks_kept).await?;
        waits[1] += wait.elapsed();
        if !to_read.is_empty() {
            let mut kept = self.kept.lock().expect("kept dictionary blocks");
            if kept.limit > 0 {
                for (g, b) in &to_read {
                    if let Some(stored) = fetch.held.get(&Section::Dictionary(*g, *b)) {
                        kept.keep(block_of(file, *g, *b), stored);
                    }
                }
            }
        }
        self.work.dictionary_blocks.fetch_add(to_read.len() as u64 + kept_here + from_runs, Relaxed);
        self.work.dictionary_blocks_kept.fetch_add(kept_here, Relaxed);

        // The dictionary blocks say which terms are there, and where their
        // postings are. Round two fetches those not yet held.
        type Found = (usize, usize, seg2::Entry);
        let mut found: HashMap<&[u8], Vec<Found>> = HashMap::new();
        let mut scanned: Vec<Vec<Found>> = vec![Vec::new(); scans.len()];
        let mut spanned: Vec<Vec<Found>> = vec![Vec::new(); spans.len()];
        // The values of each column to count by, numbered as they are met,
        // and where each is a term: its number, row group, block and entry.
        let mut value_names: Vec<Vec<Vec<u8>>> = vec![Vec::new(); prefixes.len()];
        let mut value_ids: Vec<HashMap<Vec<u8>, u32>> = vec![HashMap::new(); prefixes.len()];
        let mut value_terms: Vec<Vec<(u32, usize, usize, seg2::Entry)>> = vec![Vec::new(); prefixes.len()];
        for (g, group) in groups.iter().enumerate() {
            for term in &terms {
                let Some(b) = group.block_for(term) else { continue };
                let entry = match group.own_entry(term) {
                    Some(entry) => Some(entry),
                    None if index.lists(term) => None,
                    None => {
                        let block = &group.block(b);
                        seg2::find(fetch.raw(Section::Dictionary(g, b), &block.dict)?, version, &group.head, block, term)?
                    }
                };
                if let Some(entry) = entry {
                    if !count_only {
                        fetch.want_postings(index.blob, group, g, b, &entry);
                    }
                    found.entry(term.as_slice()).or_default().push((g, b, entry));
                }
            }
            for ((from, to), out) in spans.iter().zip(&mut spanned) {
                if index.lists(from) {
                    // Every value there is, the directory lists.
                    for (term, entry) in group.own_between(from, to) {
                        if let Some(b) = group.block_for(term) {
                            out.push((g, b, entry));
                        }
                    }
                    continue;
                }
                for b in group.blocks_between(from, to) {
                    let block = &group.block(b);
                    let raw = fetch.raw(Section::Dictionary(g, b), &block.dict)?;
                    let mut hits = Vec::new();
                    let mut terms = seg2::Terms::new(raw, version, &group.head, block)?;
                    while let Some(entry) = terms.next()? {
                        if from.as_slice() <= terms.term() && terms.term() < to.as_slice() {
                            hits.push((g, b, entry));
                        }
                    }
                    if !count_only {
                        for (_, _, entry) in &hits {
                            fetch.want_postings(index.blob, group, g, b, entry);
                        }
                    }
                    out.append(&mut hits);
                }
            }
            for (scan, out) in scans.iter().zip(&mut scanned) {
                for b in scan_blocks(group, scan) {
                    let block = &group.block(b);
                    let raw = fetch.raw(Section::Dictionary(g, b), &block.dict)?;
                    let mut hits = Vec::new();
                    let mut terms = seg2::Terms::new(raw, version, &group.head, block)?;
                    while let Some(entry) = terms.next()? {
                        // A term that begins with a zero byte is a column's
                        // value, and no word of a row.
                        let hit = siglake::index::is_word(terms.term())
                            && match scan {
                                Text::Prefix(prefix) => terms.term().starts_with(prefix.as_bytes()),
                                Text::Pattern(pattern) => glob(pattern.as_bytes(), terms.term()),
                                _ => false,
                            };
                        if hit {
                            hits.push((g, b, entry));
                        }
                    }
                    for (_, _, entry) in &hits {
                        fetch.want_postings(index.blob, group, g, b, entry);
                    }
                    out.append(&mut hits);
                }
            }
            for (c, prefix) in prefixes.iter().enumerate() {
                let rest = field_rest_term(&by[c]);
                if values_listed {
                    // Every value of the column is a term the directory lists.
                    for (term, entry) in group.own_with_prefix(prefix) {
                        let Some(b) = group.block_for(term) else { continue };
                        let value = &term[prefix.len()..];
                        let next = value_names[c].len() as u32;
                        let id = *value_ids[c].entry(value.to_vec()).or_insert(next);
                        if id == next {
                            value_names[c].push(value.to_vec());
                        }
                        value_terms[c].push((id, g, b, entry));
                    }
                    // Some rows hold a value too long to be a term.
                    grouped &= group.own_entry(&rest).is_none();
                    continue;
                }
                for b in value_blocks(group, prefix) {
                    let block = &group.block(b);
                    let raw = fetch.raw(Section::Dictionary(g, b), &block.dict)?;
                    let mut terms = seg2::Terms::new(raw, version, &group.head, block)?;
                    while let Some(entry) = terms.next()? {
                        if let Some(value) = terms.term().strip_prefix(prefix.as_slice()) {
                            let next = value_names[c].len() as u32;
                            let id = *value_ids[c].entry(value.to_vec()).or_insert(next);
                            if id == next {
                                value_names[c].push(value.to_vec());
                            }
                            value_terms[c].push((id, g, b, entry));
                        } else if terms.term() == rest.as_slice() {
                            // Some rows hold a value too long to be a term.
                            grouped = false;
                        }
                    }
                }
            }
        }
        // Rows are paired through a number of sixteen bits for the first
        // column's value.
        grouped &= value_names.first().is_none_or(|names| names.len() < usize::from(u16::MAX));
        if grouped && value_rows {
            for (_, g, b, entry) in value_terms.iter().flatten() {
                fetch.want_postings(index.blob, &groups[*g], *g, *b, entry);
            }
        }
        let read_whole = |groups: &[seg2::HeldGroup]| -> Result<()> {
            ensure!(!groups.iter().any(seg2::HeldGroup::missed), "index: a block of {key} was asked for whose run was not read");
            Ok(())
        };
        if let Some((term, without)) = &counted {
            read_whole(groups)?;
            let rows: u64 = found.get(term.as_slice()).map_or(0, |all| all.iter().map(|(_, _, e)| u64::from(e.rows)).sum());
            let rows = if *without { u64::from(n_rows).checked_sub(rows).context("index: a term in more rows than the file has")? } else { rows };
            return Ok((Matched::Count(rows), None));
        }
        if let Some(without) = span_counted {
            read_whole(groups)?;
            let rows: u64 = spanned.iter().flatten().map(|(_, _, e)| u64::from(e.rows)).sum();
            let rows = if without { u64::from(n_rows).checked_sub(rows).context("index: a stretch of values in more rows than the file has")? } else { rows };
            return Ok((Matched::Count(rows), None));
        }
        // A phrase is in a row group only if each of its words is: then the
        // rows of each are wanted, and where it stands in them.
        let mut phrase_found: Vec<Vec<Option<Vec<(usize, seg2::Entry)>>>> = Vec::with_capacity(phrases.len());
        for phrase in &phrases {
            let Text::Phrase(its_words) = phrase else { continue };
            let mut by_group = Vec::with_capacity(groups.len());
            for (g, group) in groups.iter().enumerate() {
                let mut entries = Vec::with_capacity(its_words.len());
                for word in its_words {
                    let Some(b) = group.block_for(word.as_bytes()) else { break };
                    let entry = match group.own_entry(word.as_bytes()) {
                        Some(entry) => Some(entry),
                        None if index.whole => None,
                        None => {
                            let block = &group.block(b);
                            seg2::find(fetch.raw(Section::Dictionary(g, b), &block.dict)?, version, &group.head, block, word.as_bytes())?
                        }
                    };
                    match entry {
                        Some(entry) => entries.push((b, entry)),
                        None => break,
                    }
                }
                if entries.len() < its_words.len() {
                    by_group.push(None);
                    continue;
                }
                for (b, entry) in &entries {
                    fetch.want_postings(index.blob, group, g, *b, entry);
                    fetch.want_positions(index.blob, group, g, *b, entry);
                }
                by_group.push(Some(entries));
            }
            phrase_found.push(by_group);
        }
        let wait = Instant::now();
        ensure!(over.is_none() || fetch.wanted.is_empty(), "a term pack lacks {} sections that {key} needs for the question", fetch.wanted.len());
        fetch.run(store, key, self.slices.as_deref(), true).await?;
        waits[2] += wait.elapsed();
        self.work.postings_blocks.fetch_add(fetch.held.keys().filter(|k| !matches!(k, Section::Dictionary(..) | Section::Entries(..) | Section::Run(..))).count() as u64, Relaxed);

        // Nothing is waited for from here on: the rows of each term are set
        // out, put together and counted, on one thread. What that holds at
        // the most is a set of the file's rows, a bit a row, for each term,
        // stretch, pattern and phrase and for each step of putting them
        // together, and two bytes a row where two columns are counted by.
        // It is counted with what the questions under way hold together, so
        // that a reader with too many of them gives a question up and is
        // not ended by the machine.
        fn steps(node: &Node) -> usize {
            match node {
                Node::And(children) | Node::Or(children) => 1 + children.iter().map(steps).sum::<usize>(),
                Node::Not(child) => 1 + steps(child),
                _ => 1,
            }
        }
        let set_bytes = (n_rows as usize).div_ceil(64) * 8;
        let pairs_bytes = if grouped && by.len() == 2 { 2 * n_rows as usize } else { 0 };
        // And where a phrase's words stand in the rows of one row group,
        // as numbers, for the words whose positions are stored on their own.
        let own_positions = |entry: &seg2::Entry| match &entry.positions {
            Some(PositionsPlace::Own { raw_len, .. }) => *raw_len as usize,
            _ => 0,
        };
        let positions_bytes = phrase_found.iter().flatten().flatten().map(|entries| entries.iter().map(|(_, entry)| own_positions(entry)).sum::<usize>()).max().unwrap_or(0);
        let room = self.room_for(key, set_bytes * (terms.len() + scans.len() + spans.len() + phrases.len() + steps(node) + 1) + pairs_bytes + positions_bytes)?;

        let mut rows_read = 0u64;
        let mut read = |entries: &[Found], fetch: &mut Fetch, out: &mut Bitmap| -> Result<()> {
            for (g, b, entry) in entries {
                fetch.rows(&groups[*g], *g, *b, entry)?.add_to(&mut out.words)?;
                rows_read += u64::from(entry.rows);
            }
            Ok(())
        };
        let mut word_rows: HashMap<&[u8], Bitmap> = HashMap::new();
        for term in &terms {
            let mut rows = Bitmap::empty(n_rows);
            if let Some(entries) = found.get(term.as_slice()) {
                read(entries, &mut fetch, &mut rows)?;
            }
            word_rows.insert(term.as_slice(), rows);
        }
        let mut scan_rows: Vec<Bitmap> = Vec::with_capacity(scans.len());
        for entries in &scanned {
            let mut rows = Bitmap::empty(n_rows);
            read(entries, &mut fetch, &mut rows)?;
            scan_rows.push(rows);
        }
        let mut span_rows: Vec<Bitmap> = Vec::with_capacity(spans.len());
        for entries in &spanned {
            let mut rows = Bitmap::empty(n_rows);
            read(entries, &mut fetch, &mut rows)?;
            span_rows.push(rows);
        }
        let mut phrase_rows: Vec<Bitmap> = Vec::with_capacity(phrases.len());
        for by_group in &phrase_found {
            let mut rows = Bitmap::empty(n_rows);
            for (g, entries) in by_group.iter().enumerate() {
                let Some(entries) = entries else { continue };
                let group = &groups[g];
                for (b, entry) in entries {
                    if matches!(entry.place, Place::Shared(_)) {
                        fetch.open(Section::Shared(g, *b), &group.block(*b).postings)?;
                    }
                    if matches!(entry.positions, Some(PositionsPlace::Shared(_))) {
                        fetch.open(Section::SharedPositions(g, *b), &group.block(*b).positions)?;
                    }
                }
                let mut terms = Vec::with_capacity(entries.len());
                for (b, entry) in entries {
                    let (rows, positions) = fetch.term(g, *b, entry)?;
                    terms.push((entry, rows, positions));
                }
                let terms: Vec<PhraseTerm> = terms.iter().map(|(entry, rows, positions)| (*entry, *rows, positions.as_ref())).collect();
                phrase_matches(&group.head, &terms, &mut rows)?;
                rows_read += entries.iter().map(|(_, entry)| u64::from(entry.rows)).sum::<u64>();
            }
            phrase_rows.push(rows);
        }

        struct Answers<'a> {
            n_rows: u32,
            word_rows: &'a HashMap<&'a [u8], Bitmap>,
            scans: &'a [&'a Text],
            scan_rows: &'a [Bitmap],
            spans: &'a [(Vec<u8>, Vec<u8>)],
            span_rows: &'a [Bitmap],
            phrases: &'a [&'a Text],
            phrase_rows: &'a [Bitmap],
        }
        fn evaluate(node: &Node, answers: &Answers) -> Bitmap {
            let Answers { n_rows, word_rows, scans, scan_rows, spans, span_rows, phrases, phrase_rows } = *answers;
            match node {
                Node::True => Bitmap::full(n_rows),
                Node::Leaf(Text::All(words)) => {
                    let mut out = word_rows[words[0].as_bytes()].clone();
                    for word in &words[1..] {
                        out.and(&word_rows[word.as_bytes()]);
                    }
                    out
                }
                Node::Leaf(Text::Any(words)) => {
                    let mut out = word_rows[words[0].as_bytes()].clone();
                    for word in &words[1..] {
                        out.or(&word_rows[word.as_bytes()]);
                    }
                    out
                }
                Node::Value { column, value } => word_rows[field_term(column, value.as_bytes()).as_slice()].clone(),
                Node::Between { column, from, to } => {
                    let (from, to) = (field_term(column, from.as_bytes()), field_term(column, to.as_bytes()));
                    span_rows[spans.iter().position(|span| span.0 == from && span.1 == to).expect("every stretch was read")].clone()
                }
                Node::Attribute { map, key, value } => word_rows[attribute_term(map, key.as_bytes(), value.as_bytes()).as_slice()].clone(),
                Node::Leaf(phrase @ Text::Phrase(_)) => phrase_rows[phrases.iter().position(|p| *p == phrase).expect("every phrase was read")].clone(),
                Node::Leaf(scan) => scan_rows[scans.iter().position(|s| *s == scan).expect("every scan was read")].clone(),
                Node::And(children) => {
                    let mut out = evaluate(&children[0], answers);
                    for child in &children[1..] {
                        out.and(&evaluate(child, answers));
                    }
                    out
                }
                Node::Or(children) => {
                    let mut out = evaluate(&children[0], answers);
                    for child in &children[1..] {
                        out.or(&evaluate(child, answers));
                    }
                    out
                }
                Node::Not(child) => {
                    let mut out = evaluate(child, answers);
                    out.not();
                    out
                }
            }
        }
        // Every row, when the question leaves none out.
        let chosen: Option<Bitmap> = if *node == Node::True {
            None
        } else {
            let answers = Answers { n_rows, word_rows: &word_rows, scans: &scans, scan_rows: &scan_rows, spans: &spans, span_rows: &span_rows, phrases: &phrases, phrase_rows: &phrase_rows };
            Some(evaluate(node, &answers))
        };

        let counts = if grouped && chosen.as_ref().is_none_or(|chosen| chosen.count() > 0) {
            let expected = chosen.as_ref().map_or(u64::from(n_rows), Bitmap::count);
            let mut counts: Vec<(Vec<&[u8]>, u64)> = Vec::new();
            if let [names] = value_names.as_slice() {
                let mut totals = vec![0u64; names.len()];
                for (id, g, b, entry) in &value_terms[0] {
                    totals[*id as usize] += match &chosen {
                        None => u64::from(entry.rows),
                        Some(chosen) => {
                            rows_read += u64::from(entry.rows);
                            fetch.rows(&groups[*g], *g, *b, entry)?.count_in(&chosen.words)?
                        }
                    };
                }
                counts.extend(names.iter().zip(totals).map(|(name, rows)| (vec![name.as_slice()], rows)));
            } else {
                // Which value of the first column each row holds, then for
                // each value of the second its rows, counted by that.
                const NONE: u16 = u16::MAX;
                let mut first = vec![NONE; n_rows as usize];
                // Of a value's rows only the chosen ones are looked at.
                for (id, g, b, entry) in &value_terms[0] {
                    let id = *id as u16;
                    let rows = fetch.rows(&groups[*g], *g, *b, entry)?;
                    match &chosen {
                        Some(chosen) => rows.for_each_in(&chosen.words, |row| first[row as usize] = id)?,
                        None => rows.for_each(|row| first[row as usize] = id)?,
                    }
                    rows_read += u64::from(entry.rows);
                }
                let mut pairs: HashMap<(u16, u32), u64> = HashMap::new();
                // Of one term of the second column: its rows by the value of
                // the first they hold, and the values met. A row that holds
                // none has the last place.
                let mut by_first = vec![0u64; value_names[0].len() + 1];
                let mut met: Vec<u16> = Vec::new();
                for (id, g, b, entry) in &value_terms[1] {
                    // Rows come in runs of one value of the first column. A
                    // row costs a comparison and a step of the count: a run
                    // is set down when it ends, out of line, and the pairs
                    // are looked up once a term and not once a run. (Looked
                    // up at each run's end, the step was a call a row and
                    // half of the time a count by two columns took.)
                    let (mut last, mut run) = (NONE, 0u64);
                    let count = |row: u32| {
                        let of_first = first[row as usize];
                        if of_first != last {
                            if run > 0 {
                                run_ended(&mut by_first, &mut met, last, run);
                            }
                            (last, run) = (of_first, 0);
                        }
                        run += 1;
                    };
                    let rows = fetch.rows(&groups[*g], *g, *b, entry)?;
                    match &chosen {
                        Some(chosen) => rows.for_each_in(&chosen.words, count)?,
                        None => rows.for_each(count)?,
                    }
                    if run > 0 {
                        run_ended(&mut by_first, &mut met, last, run);
                    }
                    for of_first in met.drain(..) {
                        let at = usize::from(of_first).min(by_first.len() - 1);
                        *pairs.entry((of_first, *id)).or_default() += std::mem::take(&mut by_first[at]);
                    }
                    rows_read += u64::from(entry.rows);
                }
                ensure!(pairs.keys().all(|(of_first, _)| *of_first != NONE), "index: rows of {key} without a value of {}", by[0]);
                counts.extend(pairs.into_iter().map(|((a, b), rows)| (vec![value_names[0][a as usize].as_slice(), value_names[1][b as usize].as_slice()], rows)));
            }
            // Every row holds one value of each column.
            let covered: u64 = counts.iter().map(|(_, rows)| rows).sum();
            ensure!(covered == expected, "index: the values of [{}] in {key} cover {covered} rows of {expected}", by.join(", "));
            let mut named: ValueCounts = Vec::with_capacity(counts.len());
            for (values, rows) in counts.into_iter().filter(|(_, rows)| *rows > 0) {
                let values = values.into_iter().map(|value| String::from_utf8(value.to_vec()).context("index: a value that is not text")).collect::<Result<Vec<String>>>()?;
                named.push((values, rows));
            }
            Some(named)
        } else if grouped {
            Some(Vec::new())
        } else {
            None
        };
        self.work.rows.fetch_add(rows_read, Relaxed);
        read_whole(groups)?;
        // Of what was counted, the rows chosen stay so while they are held.
        let chosen = chosen.map(|mut chosen| {
            if let Some(room) = room {
                room.resize(set_bytes);
                chosen.room = Some(Arc::new(room));
            }
            chosen
        });
        Ok((chosen.map_or(Matched::Count(u64::from(n_rows)), Matched::Rows), counts))
    }
}

/// Set down a run of `run` rows, one at least, that hold the value
/// `of_first` of a first column: `by_first` counts the rows of each value,
/// with a last place for the rows that hold none, and `met` lists the values
/// counted since it was emptied.
#[inline(never)]
fn run_ended(by_first: &mut [u64], met: &mut Vec<u16>, of_first: u16, run: u64) {
    let at = usize::from(of_first).min(by_first.len() - 1);
    if by_first[at] == 0 {
        met.push(of_first);
    }
    by_first[at] += run;
}

/// One word of a phrase in one row group: its entry, what its rows are read
/// from, and its positions as numbers.
type PhraseTerm<'a> = (&'a seg2::Entry, &'a [u8], &'a [u8]);

/// Add to `out` the rows of a row group that hold a phrase: `terms` are its
/// words in order.
///
/// The word in the fewest rows says where the phrase could start: wherever it
/// stands in a row, less its place in the phrase. Each other word, rarest
/// first, then keeps the starts of that row that have it where the phrase
/// wants it. It is done a row at a time: of the other words only the rows
/// the first stands in are read, the positions of the rows between passed
/// by, and nothing is held but one row's starts. (Every start of every row
/// held at once was a hundred MiB for a word in most rows of a file.)
fn phrase_matches(group: &seg2::Group, terms: &[PhraseTerm], out: &mut Bitmap) -> Result<()> {
    let mut order: Vec<usize> = (0..terms.len()).collect();
    order.sort_by_key(|&i| terms[i].0.rows);
    let Some((&first, others)) = order.split_first() else { return Ok(()) };
    // Each other word: its place in the phrase, where a row stands among
    // its rows, its positions, and how many of its rows' positions are
    // behind.
    let opened = others.iter().map(|&i| terms[i].0.open_rows(group, terms[i].1)).collect::<Result<Vec<_>>>()?;
    let mut after: Vec<_> = others.iter().zip(&opened).map(|(&i, rows)| (i as u32, rows.ranks(), RowPositions::new(terms[i].2), 0u32)).collect();
    let (entry, rows, positions) = terms[first];
    let offset = first as u32;
    let mut walk = RowPositions::new(positions);
    let mut failed: Option<anyhow::Error> = None;
    // Where the phrase may start in the row at hand, and where another word
    // stands in it: both ascend.
    let (mut starts, mut in_row): (Vec<u32>, Vec<u32>) = (Vec::new(), Vec::new());
    entry.for_each_row(group, rows, |row| {
        if failed.is_some() {
            return;
        }
        let mut holds = || -> Result<bool> {
            starts.clear();
            walk.row(|position| {
                if position >= offset {
                    starts.push(position - offset);
                }
            })?;
            for (offset, ranks, walk, walked) in after.iter_mut() {
                if starts.is_empty() {
                    break;
                }
                let Some(rank) = ranks.rank(row)? else { return Ok(false) };
                walk.skip(rank.checked_sub(*walked).context("index: a term's rows are not in order")?)?;
                in_row.clear();
                walk.row(|position| in_row.push(position))?;
                *walked = rank + 1;
                // The starts that this word follows are kept, in their order.
                // Written out and not left to `retain`: this is asked of
                // every row for every word, and where the compiler made a
                // call of it a phrase's rows took a third longer to find.
                let (mut next, mut kept) = (0usize, 0usize);
                for at in 0..starts.len() {
                    let start = starts[at];
                    let wanted = start + *offset;
                    while next < in_row.len() && in_row[next] < wanted {
                        next += 1;
                    }
                    if in_row.get(next) == Some(&wanted) {
                        starts[kept] = start;
                        kept += 1;
                    }
                }
                starts.truncate(kept);
            }
            Ok(!starts.is_empty())
        };
        match holds() {
            Ok(true) => out.set(row),
            Ok(false) => {}
            Err(e) => failed = Some(e),
        }
    })?;
    if let Some(e) = failed {
        return Err(e);
    }
    ensure!(walk.finished(), "index: a term has positions for more rows than hold it");
    Ok(())
}

/// The blocks of a row group that hold the terms for a column's values, and
/// the term for the rows whose value is none of them. `prefix` is what each
/// value's term begins with.
fn value_blocks(group: &seg2::HeldGroup, prefix: &[u8]) -> Range<usize> {
    // Without its last byte, which tells the two kinds of term apart.
    group.blocks_for_prefix(&prefix[..prefix.len() - 1])
}

/// The blocks of a row group a prefix or pattern can match words in: those
/// its beginning sorts into, if it has one, whose words hold every character
/// it names.
fn scan_blocks<'a>(group: &'a seg2::HeldGroup, scan: &Text) -> impl Iterator<Item = usize> + 'a {
    let (blocks, named) = match scan {
        Text::Prefix(prefix) => (group.blocks_for_prefix(prefix.as_bytes()), seg2::chars_of(prefix.as_bytes())),
        Text::Pattern(pattern) => {
            let blocks = match literal_prefix(pattern) {
                "" => 0..group.n_blocks(),
                prefix => group.blocks_for_prefix(prefix.as_bytes()),
            };
            let named: Vec<u8> = pattern.bytes().filter(|b| !matches!(b, b'*' | b'?')).collect();
            (blocks, seg2::chars_of(&named))
        }
        _ => (0..0, 0),
    };
    blocks.filter(move |&b| group.may_hold(b, named))
}

/// A part of an index file that is read on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Section {
    /// A dictionary block: row group and block.
    Dictionary(usize, usize),
    /// The postings a block's terms share.
    Shared(usize, usize),
    /// One term's own postings, by where they start in the index.
    Own(u64),
    /// The positions a block's terms share.
    SharedPositions(usize, usize),
    /// One term's own positions, by where they start in the index.
    OwnPositions(u64),
    /// The directory's entries for a run of blocks: row group and run.
    Entries(usize, usize),
    /// A run's dictionary blocks and what lies between them.
    Run(usize, usize),
}

/// A prefix or pattern that as few blocks as this can hold a match of, in a
/// row group, has the postings their terms share read with the blocks.
const SCAN_BLOCKS_WITH_POSTINGS: usize = 4;

/// Sections this near each other are read in one request. The store's own
/// default is a mebibyte, which for two common terms of one file reads
/// several times what they take.
const COALESCE_BYTES: u64 = 64 << 10;

/// Sections of one index file: wanted, then fetched together, then held.
#[derive(Default)]
struct Fetch {
    wanted: BTreeMap<Section, Range<u64>>,
    held: HashMap<Section, Bytes>,
    opened: HashMap<Section, Vec<u8>>,
}

impl Fetch {
    /// `range` is within the index, which starts at `blob` in its file.
    fn want(&mut self, blob: u64, section: Section, range: Range<u64>) {
        if !self.held.contains_key(&section) && !range.is_empty() {
            self.wanted.insert(section, blob + range.start..blob + range.end);
        }
    }

    /// Want what holds the rows of `entry`, a term of block `b` of `group`,
    /// the row group numbered `g`. The block is asked of the directory only
    /// for what its terms share.
    fn want_postings(&mut self, blob: u64, group: &seg2::HeldGroup, g: usize, b: usize, entry: &seg2::Entry) {
        match &entry.place {
            Place::Shared(_) => self.want(blob, Section::Shared(g, b), group.block(b).postings.range()),
            Place::Own { range, .. } => self.want(blob, Section::Own(range.start), range.clone()),
        }
    }

    /// Want what holds the positions of `entry`, a term of block `b` of `group`.
    fn want_positions(&mut self, blob: u64, group: &seg2::HeldGroup, g: usize, b: usize, entry: &seg2::Entry) {
        match &entry.positions {
            Some(PositionsPlace::Shared(_)) => self.want(blob, Section::SharedPositions(g, b), group.block(b).positions.range()),
            Some(PositionsPlace::Own { range, .. }) => self.want(blob, Section::OwnPositions(range.start), range.clone()),
            None => {}
        }
    }

    /// Read what is wanted. With `slices`, what they hold is not asked of
    /// the store, and what is read is kept in them: the dictionary blocks
    /// too with `blocks`.
    async fn run(&mut self, store: &dyn ObjectStore, key: &Path, slices: Option<&Slices>, blocks: bool) -> Result<()> {
        if self.wanted.is_empty() {
            return Ok(());
        }
        let wanted = std::mem::take(&mut self.wanted);
        // In file order, so that neighbours are read in one request.
        let mut order: Vec<(&Section, &Range<u64>)> = wanted.iter().collect();
        order.sort_by_key(|(_, range)| range.start);
        let ranges: Vec<Range<u64>> = order.iter().map(|(_, range)| (*range).clone()).collect();
        let fetched = match slices {
            Some(slices) => slices.read(store, key, &ranges, COALESCE_BYTES, |i| blocks || !matches!(order[i].0, Section::Dictionary(..))).await,
            None => crate::store::read_ranges(&ranges, |range| store.get_range(key, range), COALESCE_BYTES).await,
        }
        .with_context(|| format!("read {} sections of {key}", ranges.len()))?;
        for ((section, _), bytes) in order.into_iter().zip(fetched) {
            self.held.insert(*section, bytes);
        }
        Ok(())
    }

    /// Decompress and check a dictionary block, or the postings or positions
    /// a block's terms share, unless that is done.
    fn open(&mut self, section: Section, span: &Span) -> Result<()> {
        if !self.opened.contains_key(&section) {
            let stored: &[u8] = match self.held.get(&section) {
                Some(stored) => stored,
                // Nothing is stored for a block whose terms all keep their
                // postings apart.
                None if span.len == 0 => &[],
                None => bail!("index: a section was not read"),
            };
            self.opened.insert(section, span.open(stored)?);
        }
        Ok(())
    }

    /// A dictionary block or shared postings, decompressed and checked.
    fn raw(&mut self, section: Section, span: &Span) -> Result<&[u8]> {
        self.open(section, span)?;
        Ok(&self.opened[&section])
    }

    /// The rows of `entry`, a term of block `b` of `group`, the row group
    /// numbered `g`. What holds them must have been read.
    fn rows(&mut self, group: &seg2::HeldGroup, g: usize, b: usize, entry: &seg2::Entry) -> Result<seg2::TermRows<'_>> {
        match &entry.place {
            Place::Shared(_) => {
                let raw = self.raw(Section::Shared(g, b), &group.block(b).postings)?;
                entry.open_rows(&group.head, raw)
            }
            Place::Own { range, .. } => {
                let stored = self.held.get(&Section::Own(range.start)).context("index: a term's postings were not read")?;
                entry.open_rows(&group.head, stored)
            }
        }
    }

    /// What the rows of `entry`, a term of block `b` of group `g`, are read
    /// from, and its positions as numbers. The sections its block's terms
    /// share must have been opened.
    fn term(&self, g: usize, b: usize, entry: &seg2::Entry) -> Result<(&[u8], Cow<'_, [u8]>)> {
        let opened = |section: Section| self.opened.get(&section).map(Vec::as_slice).context("index: a section was not opened");
        let rows: &[u8] = match &entry.place {
            Place::Shared(_) => opened(Section::Shared(g, b))?,
            Place::Own { range, .. } => self.held.get(&Section::Own(range.start)).map(|stored| &stored[..]).context("index: a term's postings were not read")?,
        };
        let place = entry.positions.as_ref().context("index: a term without its positions")?;
        let positions = match place {
            PositionsPlace::Shared(_) => place.open(opened(Section::SharedPositions(g, b))?)?,
            PositionsPlace::Own { range, .. } => {
                let stored = self.held.get(&Section::OwnPositions(range.start)).context("index: a term's positions were not read")?;
                place.open(&stored[..])?
            }
        };
        Ok((rows, positions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_that_ends_is_set_down_by_the_first_columns_value() {
        // Three values of a first column, and the last place for rows that
        // hold none of them.
        const NONE: u16 = u16::MAX;
        let (mut by_first, mut met) = (vec![0u64; 4], Vec::new());
        for (of_first, run) in [(2, 5), (0, 1), (2, 7), (NONE, 3), (0, 4), (NONE, 1)] {
            run_ended(&mut by_first, &mut met, of_first, run);
        }
        // Each value met is listed once, in the order met, with its rows
        // of every run; a value with no run is not listed.
        assert_eq!(met, [2, 0, NONE]);
        assert_eq!(by_first, [5, 0, 12, 4]);
        // Taken as the count takes them, a term's rows are all accounted
        // for and the places are left empty for the next term.
        let taken: Vec<(u16, u64)> = met.drain(..).map(|of_first| (of_first, std::mem::take(&mut by_first[usize::from(of_first).min(3)]))).collect();
        assert_eq!(taken, [(2, 12), (0, 5), (NONE, 4)]);
        assert_eq!(by_first, [0, 0, 0, 0]);
    }

    #[test]
    fn bitmaps_combine_and_list_their_runs() {
        let mut a = Bitmap::empty(130);
        for row in [0, 1, 2, 64, 65, 129] {
            a.set(row);
        }
        assert_eq!(a.count(), 6);
        let runs = |bitmap: &Bitmap| {
            let mut out = Vec::new();
            bitmap.runs(|selected, len| out.push((selected, len)));
            out
        };
        assert_eq!(runs(&a), [(true, 3), (false, 61), (true, 2), (false, 63), (true, 1)]);
        // A stretch of it: its runs end where the stretch does, and its
        // rows are counted without being walked.
        let runs_in = |from, to| {
            let mut out = Vec::new();
            a.runs_in(from, to, |selected, len| out.push((selected, len)));
            out
        };
        assert_eq!(runs_in(1, 66), [(true, 2), (false, 61), (true, 2)]);
        assert_eq!(runs_in(2, 64), [(true, 1), (false, 61)]);
        assert_eq!(runs_in(128, 400), [(false, 1), (true, 1)]);
        assert!(runs_in(64, 64).is_empty());
        for (from, to) in [(0, 130), (0, 3), (1, 66), (2, 64), (3, 64), (64, 66), (65, 130), (128, 130), (129, 130), (0, 0), (130, 130), (7, 5), (100, 400)] {
            let walked: u32 = runs_in(from, to).iter().filter(|(selected, _)| *selected).map(|(_, len)| len).sum();
            assert_eq!(a.count_in(from, to), u64::from(walked), "rows {from} to {to}");
        }
        assert_eq!(Bitmap::full(200).count_in(60, 190), 130);
        let mut b = a.clone();
        b.not();
        assert_eq!(b.count(), 124);
        assert_eq!(runs(&b), [(false, 3), (true, 61), (false, 2), (true, 63), (false, 1)]);
        b.or(&a);
        assert_eq!(b, Bitmap::full(130));
        assert_eq!(runs(&b), [(true, 130)]);
        b.and(&a);
        assert_eq!(b, a);
        assert_eq!(runs(&Bitmap::empty(64)), [(false, 64)]);
        assert_eq!(runs(&Bitmap::full(64)), [(true, 64)]);
        assert!(runs(&Bitmap::empty(0)).is_empty());
    }

    fn matches(node: &Node, row: &[u8]) -> bool {
        holds(node, row, &|_, _| panic!("these rows have only their text"), &|_, _, _| panic!("these rows have only their text"))
    }

    /// Whether a row matches: its text, whether its value of a column is a
    /// given one, and whether it lies between two.
    fn holds(node: &Node, row: &[u8], is: &dyn Fn(&str, &str) -> bool, within: &dyn Fn(&str, &str, &str) -> bool) -> bool {
        match node {
            Node::Leaf(text) => text.matches(row),
            Node::Value { column, value } => is(column, value),
            Node::Between { column, from, to } => within(column, from, to),
            Node::Attribute { map, key, value } => is(&format!("{map}[{key}]"), value),
            Node::And(children) => children.iter().all(|child| holds(child, row, is, within)),
            Node::Or(children) => children.iter().any(|child| holds(child, row, is, within)),
            Node::Not(child) => !holds(child, row, is, within),
            Node::True => true,
        }
    }

    /// What is kept of dictionary blocks is what they take in memory, and
    /// not their bytes alone: a block of a small file is a few hundred
    /// bytes, or fewer than it takes to know it by.
    #[test]
    fn dictionary_blocks_are_kept_within_what_they_take_in_memory() {
        for (of, blocks) in [(10usize, 100_000u64), (100, 60_000), (700, 20_000), (4000, 5_000)] {
            let limit = 4 << 20;
            let mut kept = KeptBlocks { limit, ..KeptBlocks::default() };
            let mut most = 0;
            for n in 0..blocks {
                kept.keep(block_of([n, 1], (n % 7) as usize, n as usize), &vec![1; of]);
                // A table of places filled to seven in eight at the most and a byte beside each, a
                // ring that doubles, and each block's own bytes and what counts who holds them.
                let places = (kept.blocks.capacity() * 8 / 7).next_power_of_two() * (std::mem::size_of::<(BlockOf, Bytes)>() + 1);
                let own: usize = kept.blocks.len() * ((of + 8) * 9 / 8 + 32);
                most = most.max(places + kept.order.capacity() * std::mem::size_of::<BlockOf>() + own);
            }
            assert!(kept.bytes <= limit && most <= limit + limit / 10, "blocks of {of} bytes: {most} bytes held, {} counted", kept.bytes);
            assert!(most > limit / 2, "blocks of {of} bytes: {most} bytes held of {limit}");
            assert_eq!(kept.blocks.len(), kept.order.len());
        }
    }

    /// An index asked for the rows whose value of a column lies between two
    /// values answers as the rows do: where its directory lists every value
    /// there is and where most values share their blocks' postings, for a
    /// stretch by itself, turned around and joined with other questions,
    /// for the rows and for a count of them.
    #[tokio::test]
    async fn an_index_answers_for_a_stretch_of_a_columns_values() {
        use arrow::array::StringArray;
        use object_store::memory::InMemory;

        const MINUTES: &str = "timestamp/minute";
        let n = 30_000usize;
        let bodies: Vec<String> = (0..n).map(|i| format!("request {i} {}", if i % 6 == 0 { "failed" } else { "done" })).collect();
        let body = StringArray::from(bodies.clone());
        let service: Vec<String> = (0..n).map(|i| format!("svc-{}", i / 7000)).collect();
        let minute_at = |m: usize| format!("{:010}", 29_000_000 + m);
        let leaf = |function: &str, argument: &str| Node::Leaf(Text::parse(function, argument).unwrap());
        let value = |column: &str, value: &str| Node::Value { column: column.to_string(), value: value.to_string() };
        let between = |column: &str, from: &str, to: &str| Node::Between { column: column.to_string(), from: from.to_string(), to: to.to_string() };
        let not = |node: Node| Node::Not(Box::new(node));
        let store = InMemory::new();
        // The minutes of a file's rows are many values in a few rows each,
        // scattered through the file: 600 of them the directory lists, 6000
        // it does not.
        for (spread, all_listed) in [(600usize, true), (6000, false)] {
            let minutes: Vec<String> = (0..n).map(|i| minute_at((i * 7919) % spread)).collect();
            let named: [(&str, &Vec<String>); 2] = [("service_name", &service), (MINUTES, &minutes)];
            let value_of = |column: &str, i: usize| named.iter().find(|(name, _)| *name == column).map(|(_, values)| values[i].as_str()).unwrap();
            let arrays: Vec<(&str, StringArray)> = named.iter().map(|(name, values)| (*name, StringArray::from((*values).clone()))).collect();
            let columns: Vec<(&str, &StringArray)> = arrays.iter().map(|(name, array)| (*name, array)).collect();
            let questions = [
                between(MINUTES, &minute_at(0), &minute_at(60)),
                between(MINUTES, &minute_at(100), &minute_at(101)),
                between(MINUTES, &minute_at(250), &minute_at(spread)),
                between(MINUTES, &minute_at(spread - 90), &minute_at(spread + 5)),
                between(MINUTES, "", "~"),
                between("service_name", "svc-1", "svc-3"),
                not(between(MINUTES, &minute_at(10), &minute_at(500))),
                Node::Or(vec![between(MINUTES, &minute_at(5), &minute_at(6)), between(MINUTES, &minute_at(590), &minute_at(spread - 10))]),
                not(Node::Or(vec![between(MINUTES, &minute_at(0), &minute_at(100)), between(MINUTES, &minute_at(400), &minute_at(9000))])),
                // Two that share values, and two of different columns: their rows are not apart.
                Node::Or(vec![between(MINUTES, &minute_at(0), &minute_at(100)), between(MINUTES, &minute_at(50), &minute_at(150))]),
                Node::Or(vec![between(MINUTES, &minute_at(0), &minute_at(100)), between("service_name", "svc-0", "svc-2")]),
                Node::And(vec![value("service_name", "svc-2"), between(MINUTES, &minute_at(0), &minute_at(300))]),
                Node::And(vec![leaf("word_terms", "failed"), not(Node::Or(vec![between(MINUTES, &minute_at(0), &minute_at(100)), between(MINUTES, &minute_at(400), &minute_at(9000))]))]),
                // No value lies in these.
                between(MINUTES, &minute_at(50), &minute_at(50)),
                between(MINUTES, &minute_at(70), &minute_at(20)),
                between(MINUTES, &minute_at(7000), &minute_at(8000)),
                between("service_name", "svc-7", "svc-9"),
            ];
            for (positions, group_rows) in [(false, 1 << 20), (true, 1 << 20), (false, 7000), (true, 4100)] {
                let kind = if positions { SEG4_BLOB_TYPE } else { SEG3_BLOB_TYPE };
                let index = siglake::index::index_with_fields(&body, &columns, group_rows, 1024, positions).unwrap();
                let properties = [(FIELDS_PROPERTY, format!("service_name,{MINUTES}"))];
                let file = siglake::index::puffin_file(kind, 9, &index, None, &properties).unwrap();
                let (key, size) = (Path::from(format!("index/stretch-{spread}-{positions}-{group_rows}.puffin")), file.len() as u64);
                store.put(&key, file.into()).await.unwrap();
                let indexes = Indexes::new(4096);
                assert_eq!(indexes.open(&store, &key, size).await.unwrap().directory.values_listed, all_listed, "{spread} minutes in groups of {group_rows}");
                let in_runs = [Indexes::new(4096).in_runs(), Indexes::new(4096).in_runs().without_own_terms()];
                let mut some = 0;
                for node in &questions {
                    let wanted: Vec<usize> = (0..n)
                        .filter(|&i| holds(node, bodies[i].as_bytes(), &|column, value| value_of(column, i) == value, &|column, from, to| (from..to).contains(&value_of(column, i))))
                        .collect();
                    let mut rows = Bitmap::empty(n as u32);
                    wanted.iter().for_each(|&i| rows.set(i as u32));
                    for reader in std::iter::once(&indexes).chain(&in_runs) {
                        let Matched::Rows(found) = reader.ask(&store, &key, size, node, true).await.unwrap() else { panic!("rows were asked for") };
                        assert!(found == rows, "{node:?}: {} rows from the index, {} from the rows", found.count(), wanted.len());
                        // A count alone is the same count.
                        assert_eq!(reader.ask(&store, &key, size, node, false).await.unwrap().count(), wanted.len() as u64, "{node:?}");
                    }
                    some += usize::from(!wanted.is_empty());
                }
                assert_eq!(some, questions.len() - 4, "all but four of the questions have rows");
            }
        }
        // Which questions the dictionary's counts answer by themselves.
        let stretch = |from: usize, to: usize| between(MINUTES, &minute_at(from), &minute_at(to));
        assert_eq!(stretch(0, 60).spans_counted(), Some(false));
        assert_eq!(not(stretch(0, 60)).spans_counted(), Some(true));
        assert_eq!(Node::Or(vec![stretch(100, 200), stretch(0, 100)]).spans_counted(), Some(false));
        assert_eq!(not(Node::Or(vec![stretch(100, 200), stretch(0, 100)])).spans_counted(), Some(true));
        assert_eq!(Node::Or(vec![stretch(0, 100), stretch(50, 150)]).spans_counted(), None);
        assert_eq!(Node::Or(vec![stretch(0, 100), between("service_name", "a", "b")]).spans_counted(), None);
        assert_eq!(not(not(stretch(0, 60))).spans_counted(), None);
        assert_eq!(Node::And(vec![stretch(0, 60), value("service_name", "svc-1")]).spans_counted(), None);
        assert_eq!(stretch(60, 0).spans_counted(), None);
    }

    /// An index that holds the values of columns answers for them as the
    /// rows do: which rows hold a value, alone and joined with text
    /// questions, and how many rows hold each value or pair of values.
    #[tokio::test]
    async fn an_index_of_column_values_answers_and_counts_as_the_rows_do() {
        use arrow::array::StringArray;
        use object_store::memory::InMemory;

        let n = 30_000usize;
        let bodies: Vec<String> = (0..n).map(|i| format!("request {i} to svc{} {} in {}ms", i % 4, if i % 6 == 0 { "failed" } else { "done" }, i % 50)).collect();
        // One column in long runs, one scattered with a rare value, one of
        // many values that is sometimes empty.
        let service: Vec<String> = (0..n).map(|i| format!("svc-{}", i / 7000)).collect();
        let level: Vec<String> = (0..n).map(|i| if i % 977 == 3 { "FATAL" } else if i % 6 == 0 { "ERROR" } else { "INFO" }.to_string()).collect();
        let scope: Vec<String> = (0..n).map(|i| if i % 10 == 9 { String::new() } else { format!("scope.{}", i % 300) }).collect();
        let named: [(&str, &Vec<String>); 3] = [("service_name", &service), ("severity_text", &level), ("scope_name", &scope)];
        let value_of = |column: &str, i: usize| named.iter().find(|(name, _)| *name == column).map(|(_, values)| values[i].as_str()).unwrap();
        let body = StringArray::from(bodies.clone());
        let arrays: Vec<(&str, StringArray)> = named.iter().map(|(name, values)| (*name, StringArray::from((*values).clone()))).collect();
        let columns: Vec<(&str, &StringArray)> = arrays.iter().map(|(name, array)| (*name, array)).collect();

        let store = InMemory::new();
        let put = |name: &str, kind: &str, index: Vec<u8>, fields: Option<&str>| {
            let properties: Vec<(&str, String)> = fields.map(|fields| (FIELDS_PROPERTY, fields.to_string())).into_iter().collect();
            let file = siglake::index::puffin_file(kind, 9, &index, None, &properties).unwrap();
            let (key, size) = (Path::from(name), file.len() as u64);
            let store = &store;
            async move {
                store.put(&key, file.into()).await.unwrap();
                (key, size)
            }
        };
        let leaf = |function: &str, argument: &str| Node::Leaf(Text::parse(function, argument).unwrap());
        let value = |column: &str, value: &str| Node::Value { column: column.to_string(), value: value.to_string() };
        let not = |node: Node| Node::Not(Box::new(node));
        let questions = [
            value("service_name", "svc-2"),
            value("severity_text", "FATAL"),
            value("scope_name", ""),
            value("scope_name", "scope.7"),
            value("service_name", "svc-9"),
            not(value("severity_text", "INFO")),
            not(value("service_name", "nowhere")),
            Node::And(vec![value("service_name", "svc-1"), leaf("word_terms", "failed")]),
            Node::And(vec![value("severity_text", "ERROR"), not(value("service_name", "svc-0")), leaf("word_prefix", "svc")]),
            Node::Or(vec![value("severity_text", "FATAL"), Node::And(vec![value("scope_name", "scope.12"), leaf("word_any", "done nothing")])]),
            // A value is no word of a row: no pattern finds one.
            leaf("word_pattern", "*scope*"),
            leaf("word_pattern", "*svc*"),
        ];
        let by: Vec<Vec<String>> = [vec!["severity_text"], vec!["service_name"], vec!["scope_name"], vec!["severity_text", "scope_name"], vec!["scope_name", "service_name"], vec!["service_name", "severity_text"]]
            .iter()
            .map(|names| names.iter().map(|name| name.to_string()).collect())
            .collect();
        for (positions, group_rows) in [(false, 1 << 20), (true, 1 << 20), (false, 7000), (true, 4100)] {
            let kind = if positions { SEG4_BLOB_TYPE } else { SEG3_BLOB_TYPE };
            let index = siglake::index::index_with_fields(&body, &columns, group_rows, 1024, positions).unwrap();
            let (key, size) = put(&format!("index/values-{positions}-{group_rows}.puffin"), kind, index, Some("scope_name,service_name,severity_text")).await;
            let indexes = Indexes::new(4096);
            // Readers that hold of the directory's blocks only runs, with
            // its lists of terms and without, answer the same.
            let in_runs = [Indexes::new(4096).in_runs(), Indexes::new(4096).in_runs().without_own_terms()];
            let mut some = 0;
            for node in &questions {
                let wanted: Vec<usize> = (0..n).filter(|&i| holds(node, bodies[i].as_bytes(), &|column, value| value_of(column, i) == value, &|_, _, _| panic!("no stretch is asked for"))).collect();
                let Matched::Rows(found) = indexes.ask(&store, &key, size, node, true).await.unwrap() else { panic!("rows were asked for") };
                let mut rows = Bitmap::empty(n as u32);
                wanted.iter().for_each(|&i| rows.set(i as u32));
                assert!(found == rows, "{node:?}: {} rows from the index, {} from the rows", found.count(), wanted.len());
                // A count alone is the same count.
                assert_eq!(indexes.ask(&store, &key, size, node, false).await.unwrap().count(), wanted.len() as u64, "{node:?}");
                for other in &in_runs {
                    assert!(other.ask(&store, &key, size, node, true).await.unwrap() == Matched::Rows(rows.clone()), "{node:?} of runs");
                    assert_eq!(other.ask(&store, &key, size, node, false).await.unwrap().count(), wanted.len() as u64, "{node:?} of runs");
                }
                some += usize::from(!wanted.is_empty());

                // The rows it chooses, counted by each column and pair.
                for columns in &by {
                    let mut expected: HashMap<Vec<String>, u64> = HashMap::new();
                    for &i in &wanted {
                        *expected.entry(columns.iter().map(|column| value_of(column, i).to_string()).collect()).or_default() += 1;
                    }
                    let (matched, counts) = indexes.count_by(&store, &key, size, node, columns).await.unwrap();
                    assert!(matched == Matched::Rows(rows.clone()), "{node:?} by {columns:?}");
                    let counts = counts.expect("the index holds the values");
                    assert_eq!(counts.len(), expected.len(), "{node:?} by {columns:?}");
                    assert!(counts.into_iter().collect::<HashMap<_, _>>() == expected, "{node:?} by {columns:?}");
                    for other in &in_runs {
                        let (matched, counts) = other.count_by(&store, &key, size, node, columns).await.unwrap();
                        assert!(matched == Matched::Rows(rows.clone()), "{node:?} by {columns:?} of runs");
                        assert!(counts.expect("the index holds the values").into_iter().collect::<HashMap<_, _>>() == expected, "{node:?} by {columns:?} of runs");
                    }
                }
            }
            assert_eq!(some, questions.len() - 2, "all but two of the questions have rows");
            // Every row, counted: the dictionary alone says.
            for columns in &by {
                let mut expected: HashMap<Vec<String>, u64> = HashMap::new();
                for i in 0..n {
                    *expected.entry(columns.iter().map(|column| value_of(column, i).to_string()).collect()).or_default() += 1;
                }
                let (matched, counts) = indexes.count_by(&store, &key, size, &Node::True, columns).await.unwrap();
                assert_eq!(matched, Matched::Count(n as u64));
                assert!(counts.unwrap().into_iter().collect::<HashMap<_, _>>() == expected, "every row by {columns:?}");
                for other in &in_runs {
                    let (matched, counts) = other.count_by(&store, &key, size, &Node::True, columns).await.unwrap();
                    assert_eq!(matched, Matched::Count(n as u64));
                    assert!(counts.unwrap().into_iter().collect::<HashMap<_, _>>() == expected, "every row by {columns:?} of runs");
                }
            }
            assert!(in_runs.iter().all(|reader| reader.held_parts().0 == 1) && indexes.held_parts().0 == 0);
        }

        // An index of the same rows without the values answers for the text
        // alone, and says it cannot count.
        let indexes = Indexes::new(4096);
        let (key, size) = put("index/words.puffin", SEG3_BLOB_TYPE, siglake::index::seg3_index(&body, 1 << 20, 1024).unwrap(), None).await;
        assert!(indexes.ask(&store, &key, size, &value("service_name", "svc-2"), true).await.is_err());
        let (matched, counts) = indexes.count_by(&store, &key, size, &leaf("word_terms", "failed"), &by[0]).await.unwrap();
        assert!(counts.is_none() && matched.count() == (n as u64).div_ceil(6));
        // So does one whose rows are not all under a value: one is too long
        // to be a term.
        let mut long_scope = scope.clone();
        long_scope[12_345] = "s".repeat(FIELD_VALUE_MAX + 1);
        let long_scope = StringArray::from(long_scope);
        let columns: Vec<(&str, &StringArray)> = vec![("scope_name", &long_scope), ("service_name", &arrays[0].1), ("severity_text", &arrays[1].1)];
        let index = siglake::index::index_with_fields(&body, &columns, 1 << 20, 1024, false).unwrap();
        let (key, size) = put("index/long.puffin", SEG3_BLOB_TYPE, index, Some("scope_name,service_name,severity_text")).await;
        let (matched, counts) = indexes.count_by(&store, &key, size, &Node::True, &by[2]).await.unwrap();
        assert!(counts.is_none() && matched == Matched::Count(n as u64));
        let (_, counts) = indexes.count_by(&store, &key, size, &Node::True, &by[3]).await.unwrap();
        assert!(counts.is_none());
        // The other columns' values are all there, and the long one's row,
        // which held `scope.45` before, is no row of a shorter value.
        let (_, counts) = indexes.count_by(&store, &key, size, &Node::True, &by[1]).await.unwrap();
        assert_eq!(counts.unwrap().into_iter().map(|(_, rows)| rows).sum::<u64>(), n as u64);
        assert_eq!(indexes.ask(&store, &key, size, &not(value("scope_name", "scope.45")), false).await.unwrap().count(), n as u64 - 99);
    }

    /// Every word of a long list is asked for, by the index and of the rows:
    /// row `i` holds all of 150 words but the one numbered `i % 200`.
    #[tokio::test]
    async fn an_index_and_the_rows_agree_on_a_question_of_many_words() {
        use arrow::array::StringArray;
        use object_store::memory::InMemory;

        let rows: Vec<String> = (0..3_000).map(|i| (0..150).filter(|word| *word != i % 200).map(|word| format!("word{word} ")).collect()).collect();
        let store = InMemory::new();
        let index = siglake::index::seg4_index(&StringArray::from(rows.clone()), 1000, 1024).unwrap();
        let file = siglake::index::puffin_file(SEG4_BLOB_TYPE, 9, &index, None, &[]).unwrap();
        let (key, size) = (Path::from("index/many.puffin"), file.len() as u64);
        store.put(&key, file.into()).await.unwrap();
        let indexes = Indexes::new(4096);
        for n in [1usize, 63, 64, 65, 66, 128, 129, 150] {
            let words: Vec<String> = (0..n).map(|word| format!("word{word}")).collect();
            let node = Node::Leaf(Text::parse("word_terms", &words.join(" ")).unwrap());
            let Matched::Rows(found) = indexes.ask(&store, &key, size, &node, true).await.unwrap() else { panic!("rows were asked for") };
            for (i, row) in rows.iter().enumerate() {
                let holds = i % 200 >= n;
                assert_eq!((found.get(i as u32), matches(&node, row.as_bytes())), (holds, holds), "{n} words, row {i}: by the index, and by the row");
            }
        }
    }

    /// Questions of every kind, short words and phrases among them: the
    /// index's answer is the rows' own.
    #[tokio::test]
    async fn an_index_with_positions_answers_as_the_rows_do() {
        use arrow::array::StringArray;
        use object_store::memory::InMemory;

        let rows: Vec<String> = (0..20_000u32)
            .map(|i| match i % 7 {
                0 => format!("Failed to place order {i}: POST to email-service expected 200 got 500"),
                1 => format!("failed place order {i} to go"),
                2 => format!("order to place failed {} a a b", i % 3),
                3 => "a a a b to to to place order".to_string(),
                4 => String::new(),
                5 => format!("place {} order failed to place the order", i % 11),
                // Of two places where "north east west" may start: the first fails and the second holds; and neither
                // holds, the phrase's second word following the second alone and its third the first.
                6 if i % 4 == 0 => "north by north east west".to_string(),
                6 if i % 4 == 1 => "north by west north east".to_string(),
                _ => format!("GET /api/v{}/cart took {}ms", i % 3, i % 40),
            })
            .collect();
        let body = StringArray::from(rows.clone());
        let store = InMemory::new();
        let put = |name: &str, kind: &str, index: Vec<u8>| {
            let file = siglake::index::puffin_file(kind, 9, &index, None, &[]).unwrap();
            let (key, size) = (Path::from(name), file.len() as u64);
            let store = &store;
            async move {
                store.put(&key, file.into()).await.unwrap();
                (key, size)
            }
        };
        // Several row groups, and dictionary blocks of a few terms.
        let (key, size) = put("index/words.puffin", SEG4_BLOB_TYPE, siglake::index::seg4_index(&body, 6000, 1024).unwrap()).await;
        let indexes = Indexes::new(4096);
        let leaf = |function: &str, argument: &str| Node::Leaf(Text::parse(function, argument).unwrap());
        let questions = [
            leaf("word_phrase", "failed to place order"),
            leaf("word_phrase", "place order"),
            leaf("word_phrase", "a a b"),
            leaf("word_phrase", "to to place"),
            leaf("word_phrase", "post to email service expected 200 got 500"),
            leaf("word_phrase", "order failed"),
            leaf("word_phrase", "order 7"),
            leaf("word_phrase", "to"),
            leaf("word_phrase", "nothing here"),
            leaf("word_phrase", "order place"),
            leaf("word_phrase", "north east west"),
            leaf("word_terms", "to a"),
            leaf("word_any", "b 500"),
            leaf("word_prefix", "v"),
            leaf("word_pattern", "?"),
            leaf("word_pattern", "*s"),
            Node::Or(vec![leaf("word_phrase", "failed to place order"), leaf("word_terms", "cart")]),
            Node::And(vec![leaf("word_phrase", "place order"), Node::Not(Box::new(leaf("word_phrase", "to place")))]),
        ];
        let mut some = 0;
        for node in &questions {
            let Matched::Rows(found) = indexes.ask(&store, &key, size, node, true).await.unwrap() else { panic!("rows were asked for") };
            let mut wanted = Bitmap::empty(rows.len() as u32);
            for (i, row) in rows.iter().enumerate() {
                if matches(node, row.as_bytes()) {
                    wanted.set(i as u32);
                }
            }
            assert!(found == wanted, "{node:?}: {} rows from the index, {} from the rows", found.count(), wanted.count());
            some += usize::from(wanted.count() > 0);
        }
        assert_eq!(some, questions.len() - 2, "all but two of the questions have rows");

        // A reader that counts what answering holds answers the same, has
        // room for the rows chosen for as long as they or a copy are held,
        // and gives a question up when there is no room for its part.
        {
            use datafusion::execution::memory_pool::GreedyMemoryPool;
            let set_bytes = rows.len().div_ceil(64) * 8;
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
            let counting = Indexes::new(4096).counting(pool.clone());
            for node in &questions {
                let found = counting.ask(&store, &key, size, node, true).await.unwrap();
                assert!(found == indexes.ask(&store, &key, size, node, true).await.unwrap(), "{node:?}");
                assert_eq!(pool.reserved(), set_bytes, "{node:?}");
                let copy = found.clone();
                drop(found);
                assert_eq!(pool.reserved(), set_bytes, "{node:?}: a copy holds the room");
                drop(copy);
                assert_eq!(pool.reserved(), 0, "{node:?}");
                // A count holds none once it is made.
                assert_eq!(counting.ask(&store, &key, size, node, false).await.unwrap().count(), indexes.ask(&store, &key, size, node, true).await.unwrap().count(), "{node:?}");
                assert_eq!(pool.reserved(), 0, "{node:?}");
            }
            // Asked for a question, by work that says whose it is, the
            // room is counted to that question as well: the reader waits
            // for it where it waits for what a question held.
            let mine = crate::held::Mine::of(pool.clone(), &datafusion::execution::runtime_env::RuntimeEnv::default(), Arc::default());
            let found = crate::held::counted(Some(mine.own()), counting.ask(&store, &key, size, &questions[10], true)).await.unwrap();
            assert_eq!((mine.own().held(), pool.reserved()), (set_bytes, set_bytes));
            drop(found);
            assert_eq!((mine.own().held(), pool.reserved()), (0, 0));
            // Room for one set is none for a question: its terms' sets and
            // the answer's are more.
            let tight: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(set_bytes));
            let counting = Indexes::new(4096).counting(tight.clone());
            for node in &questions {
                let refused = counting.ask(&store, &key, size, node, true).await.unwrap_err();
                assert!(refused.chain().any(|cause| cause.is::<crate::held::NoRoom>()), "{node:?}: {refused:#}");
                assert_eq!(tight.reserved(), 0, "{node:?}");
            }
            // Answers that are held leave less for the next, which is given
            // up when they leave too little, and answered once they are let
            // go.
            let some: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(5 * set_bytes));
            let counting = Indexes::new(4096).counting(some.clone());
            let two_words = &questions[10];
            let mut held = Vec::new();
            let refused = loop {
                match counting.ask(&store, &key, size, two_words, true).await {
                    Ok(found) => held.push(found),
                    Err(refused) => break refused,
                }
                assert_eq!(some.reserved(), held.len() * set_bytes);
                assert!(held.len() < 5, "five answers held, and room for a sixth");
            };
            assert!(refused.chain().any(|cause| cause.is::<crate::held::NoRoom>()), "{refused:#}");
            assert!(!held.is_empty() && some.reserved() == held.len() * set_bytes, "{} held", held.len());
            held.clear();
            assert!(counting.ask(&store, &key, size, two_words, true).await.is_ok());
            assert_eq!(some.reserved(), 0);
        }

        // A reader that keeps dictionary blocks answers the same, the second
        // time without reading a block again; and one with room for only a
        // few of them answers the same too.
        for (limit, all_kept) in [(64usize << 20, true), (3000, false)] {
            let keeping = Indexes::new(4096).keeping_dictionary_blocks(limit);
            let mut answers = Vec::new();
            for node in &questions {
                answers.push(keeping.ask(&store, &key, size, node, true).await.unwrap());
            }
            let (read, from_memory) = (keeping.work.dictionary_blocks.load(Relaxed), keeping.work.dictionary_blocks_kept.load(Relaxed));
            let (blocks, bytes) = keeping.kept();
            assert!(blocks > 0 && bytes <= limit, "{blocks} blocks of {bytes} bytes kept under {limit}");
            for (node, first) in questions.iter().zip(&answers) {
                assert!(keeping.ask(&store, &key, size, node, true).await.unwrap() == *first, "{node:?}");
                assert!(indexes.ask(&store, &key, size, node, true).await.unwrap() == *first, "{node:?}");
            }
            let again = keeping.work.dictionary_blocks.load(Relaxed) - read;
            let again_from_memory = keeping.work.dictionary_blocks_kept.load(Relaxed) - from_memory;
            assert!(again > 0 && again_from_memory > 0 && (again_from_memory == again) == all_kept, "{again_from_memory} of {again} blocks from memory under {limit}");
        }

        // A reader that holds of the directory's blocks only runs answers
        // the same: with its lists of terms, without them, without what the
        // directory says of the characters in each block; and so does one
        // that comes to hold less between two questions.
        let less = Indexes::new(4096);
        let in_runs = [Indexes::new(4096).in_runs(), Indexes::new(4096).in_runs().without_own_terms(), Indexes::new(4096).in_runs().without_block_characters()];
        // And one that opens the index by the first level of its directory:
        // with the end of the file in one request, in two, and told by the
        // table how long the whole directory is.
        let by_first = [Indexes::new(4096).opening(Open::First), Indexes::new(320).opening(Open::First), Indexes::new(4096).opening(Open::FirstPast(1000)), Indexes::new(4096).opening(Open::First).without_block_characters()];
        by_first[2].tell_tails([(key.clone(), size)]);
        for (n, reader) in in_runs.iter().chain([&less]).chain(&by_first).enumerate() {
            for (q, node) in questions.iter().enumerate() {
                if n == 3 && q == 5 {
                    assert_eq!(less.held_parts().0, 0);
                    // The directory is made again and the one before it freed
                    // with the cache's lock free: a question that opens an
                    // index meanwhile waits for neither.
                    let before = less.open.lock().unwrap().get(&key).unwrap().clone();
                    let gone = less.hold_less(|_| true, |_| false);
                    assert!(less.held_parts().0 == 1 && less.held_parts().1 > 0);
                    assert_eq!(*less.made_again.lock().unwrap(), [true], "made again under the cache's lock");
                    assert!(less.open.try_lock().is_ok() && Arc::strong_count(&before) == 2, "freed under the cache's lock");
                    drop(gone);
                    assert_eq!(Arc::strong_count(&before), 1);
                    // One that was changed while it was made again stays as it was left: a directory made
                    // again of the one held before is not put in the place of the one held now.
                    let now = less.open.lock().unwrap().get(&key).unwrap().clone();
                    assert!(!Arc::ptr_eq(&before, &now));
                    let late = less.holding_less(&before, true, true);
                    // Neither is wanted then, and neither is freed under the cache's lock: the one it was made
                    // from, which nothing else may hold by now, is handed back with the one made of it.
                    let held = Arc::strong_count(&before);
                    let unwanted = less.held_instead(vec![(key.clone(), late.clone(), before.clone())]);
                    assert!(Arc::ptr_eq(&now, less.open.lock().unwrap().get(&key).unwrap()) && unwanted.len() == 2 && Arc::ptr_eq(&unwanted[0], &late));
                    assert!(Arc::ptr_eq(&unwanted[1], &before) && Arc::strong_count(&before) == held + 1, "freed under the cache's lock");
                    less.made_again.lock().unwrap().clear();
                }
                if n == 3 && q == 11 {
                    drop(less.hold_less(|_| true, |_| true));
                }
                let expected = indexes.ask(&store, &key, size, node, true).await.unwrap();
                assert!(reader.ask(&store, &key, size, node, true).await.unwrap() == expected, "{node:?} of reader {n}");
                assert_eq!(reader.ask(&store, &key, size, node, false).await.unwrap().count(), expected.count(), "{node:?} of reader {n}");
            }
        }
        assert_eq!(less.held_parts(), (1, 0));
        // Each reader of runs came to know the runs its questions read, and
        // lets go of them when asked to hold less.
        for reader in in_runs.iter().chain([&less]).chain(&by_first) {
            let knowing = reader.held().1;
            drop(reader.hold_less(|_| true, |_| false));
            assert!(reader.held().1 < knowing, "{} bytes after {knowing}", reader.held().1);
        }
        // Opened by its first level a directory is held as the one that let
        // go of everything else is, and the whole of it was never read.
        for (reader, more) in by_first[..3].iter().zip([0, 1, 0]) {
            assert_eq!((reader.held_parts(), reader.held().1, reader.work.opened_first.load(Relaxed), reader.work.first_more.load(Relaxed)), ((1, 0), less.held().1, 1, more));
        }
        assert_eq!(indexes.work.opened_first.load(Relaxed) + less.work.opened_first.load(Relaxed), 0);
        // Told that the table's directories are few bytes, it reads them whole.
        let whole = Indexes::new(4096).opening(Open::FirstPast(1 << 30));
        whole.tell_tails([(key.clone(), size)]);
        whole.open(&store, &key, size).await.unwrap();
        assert_eq!((whole.work.opened_first.load(Relaxed), whole.held().1), (0, indexes.held().1));
        // Let go of altogether, a directory is freed after the cache's lock too.
        let before = whole.open.lock().unwrap().get(&key).unwrap().clone();
        let gone = whole.retain(|_| false);
        assert!(whole.open.lock().unwrap().is_empty() && Arc::strong_count(&before) == 2, "freed under the cache's lock");
        drop(gone);
        assert_eq!(Arc::strong_count(&before), 1);
        // Held as runs a directory takes less, and less again without its lists.
        let held = |reader: &Indexes| reader.held().1;
        assert!(held(&less) < held(&in_runs[0]) && held(&in_runs[0]) < held(&indexes), "{} bytes, {} and {}", held(&less), held(&in_runs[0]), held(&indexes));

        // The directory lists the terms stored on their own. A reader that
        // goes by it answers as one that finds every term in its dictionary
        // block, and asks the store less often: a question about listed
        // words asks once after the directory, and how many rows hold one of
        // them is in the directory itself.
        {
            use crate::store::{Counted, Reads};
            let inner = Arc::new(InMemory::new());
            inner.put(&key, store.get(&key).await.unwrap().bytes().await.unwrap().into()).await.unwrap();
            let reads = Arc::new(Reads::default());
            let counted = Counted::new(inner, reads.clone());
            let gets = || reads.gets.load(Relaxed);
            // The whole of so small a file is read to open it.
            let (listed, plain) = (Indexes::new(8 << 20), Indexes::new(8 << 20).without_own_terms());
            let mut asked = [0u64; 2];
            for node in &questions {
                let expected = indexes.ask(&store, &key, size, node, true).await.unwrap();
                for (reader, asked) in [&listed, &plain].into_iter().zip(&mut asked) {
                    let before = gets();
                    assert!(reader.ask(&counted, &key, size, node, true).await.unwrap() == expected, "{node:?}");
                    *asked += gets() - before;
                }
            }
            assert!(asked[0] < asked[1], "{} requests going by the directory's list, {} without", asked[0], asked[1]);
            for (words, rounds) in [("to place", 1), ("order failed", 1), ("cart", 1)] {
                let (fresh, before) = (Indexes::new(8 << 20), gets());
                fresh.ask(&counted, &key, size, &leaf("word_terms", words), true).await.unwrap();
                let rows = gets() - before - 1;
                let (fresh, before) = (Indexes::new(8 << 20).without_own_terms(), gets());
                fresh.ask(&counted, &key, size, &leaf("word_terms", words), true).await.unwrap();
                let without = gets() - before - 1;
                assert!(rows >= rounds && rows <= without, "{words}: {rows} requests after the directory, {without} without its list");
            }
            let (fresh, before) = (Indexes::new(8 << 20), gets());
            let count = fresh.ask(&counted, &key, size, &leaf("word_terms", "to"), false).await.unwrap().count();
            assert_eq!((gets() - before, count), (1, rows.iter().filter(|row| matches(&leaf("word_terms", "to"), row.as_bytes())).count() as u64));
        }

        // An index without positions says so, and does not answer for words
        // it leaves out.
        let (key, size) = put("index/terms.puffin", SEG3_BLOB_TYPE, siglake::index::seg3_index(&body, 6000, 1024).unwrap()).await;
        assert!(indexes.ask(&store, &key, size, &leaf("word_phrase", "place order"), true).await.is_err());
        assert!(indexes.ask(&store, &key, size, &leaf("word_terms", "to"), true).await.is_err());
        assert_eq!(indexes.ask(&store, &key, size, &leaf("word_terms", "cart"), false).await.unwrap().count(), rows.iter().filter(|row| row.contains("cart")).count() as u64);
    }

    #[tokio::test]
    async fn an_index_file_with_keys_says_which_rows_may_hold_one() {
        use arrow::array::StringArray;
        use object_store::memory::InMemory;
        use siglake::index::{puffin_index_file, Keyed};
        use siglake::keys::KeysBuilder;

        let n = 40_000usize;
        let body = StringArray::from((0..n).map(|i| format!("GET /api/route{} of svc{}", i % 90, i % 7)).collect::<Vec<String>>());
        // A trace's spans lie apart in the file: eight of each, 5,000 rows
        // from one to the next.
        let id = |trace: usize| -> Vec<u8> {
            let mut id = vec![7u8; 16];
            id[..8].copy_from_slice(&(trace as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15).to_le_bytes());
            id
        };
        let trace_of = |row: usize| row % 5_000;
        let mut builder = KeysBuilder::with_capacity(n);
        for row in 0..n {
            builder.push(row as u64, &id(trace_of(row)));
        }
        let keys = builder.finish(n as u64).unwrap();
        let index = siglake::index::seg4_index(&body, 9000, 1024).unwrap();
        let file = puffin_index_file(SEG4_BLOB_TYPE, 9, &index, &[], Some(Keyed { column: Some("trace_id"), attributes: "", field_id: 5, built: &keys })).unwrap();
        let plain = siglake::index::puffin_file(SEG4_BLOB_TYPE, 9, &index, None, &[]).unwrap();
        let footer = u32::from_le_bytes(file[file.len() - 12..file.len() - 8].try_into().unwrap()) as u64;
        let (key, size, tail) = (Path::from("index/keyed.puffin"), file.len() as u64, siglake::index::index_tail(&file));
        let (plain_key, plain_size) = (Path::from("index/plain.puffin"), plain.len() as u64);
        let store = InMemory::new();
        store.put(&key, file.into()).await.unwrap();
        store.put(&plain_key, plain.into()).await.unwrap();
        let word = Node::Leaf(Text::parse("word_terms", "route5").unwrap());
        let of_word = Indexes::new(4096).ask(&store, &plain_key, plain_size, &word, true).await.unwrap();
        assert_eq!(of_word.count(), (0..n).filter(|i| i % 90 == 5).count() as u64);

        // Readers that guess how much of the file's end to ask for, that are
        // told, and that open by the first level of the directory: one that
        // reads the file's footer and little more, so that the index's
        // trailer, before the table of keys, is a second request.
        let told = Indexes::new(4096);
        told.tell_tails([(key.clone(), tail)]);
        let first_told = Indexes::new(4096).opening(Open::First);
        first_told.tell_tails([(key.clone(), tail)]);
        let readers = [Indexes::new(4096), told, Indexes::new(footer + 24).opening(Open::First), first_told];
        for (r, reader) in readers.iter().enumerate() {
            for trace in [0usize, 1, 77, 4_999] {
                let rows = reader.key_rows(&store, &key, size, "trace_id", &[id(trace)]).await.unwrap().expect("the file has keys");
                let mut wanted = Bitmap::empty(n as u32);
                (0..n).filter(|row| trace_of(*row) == trace).for_each(|row| wanted.set(row as u32));
                assert_eq!(rows, wanted, "reader {r}, trace {trace}");
            }
            // Two traces at once beside one no row is of, and that one alone.
            let rows = reader.key_rows(&store, &key, size, "trace_id", &[id(3), id(9_999_999), id(4), id(3)]).await.unwrap().unwrap();
            assert_eq!(rows.count(), 16);
            assert_eq!(reader.key_rows(&store, &key, size, "trace_id", &[id(9_999_999)]).await.unwrap().unwrap().count(), 0);
            // The keys are of one column.
            assert!(reader.key_rows(&store, &key, size, "span_id", &[id(3)]).await.unwrap().is_none());
            // The words are asked as of a file without keys.
            assert!(reader.ask(&store, &key, size, &word, true).await.unwrap() == of_word, "reader {r}");
        }
        assert!(readers[2].work.first_more.load(Relaxed) >= 1 && readers[3].work.first_more.load(Relaxed) == 0);
        // A file without keys does not say.
        assert!(readers[0].key_rows(&store, &plain_key, plain_size, "trace_id", &[id(3)]).await.unwrap().is_none());
    }

    /// An index a worker would build of log records whose attributes are
    /// strings, whole numbers, decimals and booleans, of the record and of
    /// its resource, says which rows hold a value of each type: from its
    /// terms where many rows hold it, and from its keys where few do.
    #[tokio::test]
    async fn an_index_answers_for_attribute_values_of_each_type() {
        use arrow::array::{Array, AsArray};
        use object_store::memory::InMemory;
        use siglake::otlp::enc;
        use siglake::pb::put_bytes;

        // Forty resources of 500 records each. A resource has a zone (a
        // string), a pid (a whole number three resources share), a limit (a
        // decimal) and whether its node is a spot node (a boolean); a
        // record has a status many share, as a number, and a sequence
        // number of its own; and every seventh record has the status as
        // text besides, under the same key.
        let (resources, each) = (40usize, 500usize);
        let mut request = Vec::new();
        let (mut any, mut record, mut scope, mut resource, mut logs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for r in 0..resources {
            resource.clear();
            enc::key_value(&mut resource, 1, b"zone", format!("zone-{}", r % 3).as_bytes());
            any.clear();
            enc::any_int(&mut any, (r % 13) as i64 - 2);
            enc::key_any(&mut resource, 1, b"process.pid", &any);
            any.clear();
            enc::any_double(&mut any, [0.25, 0.5, 2.0, 1e21][r % 4]);
            enc::key_any(&mut resource, 1, b"cpu.limit", &any);
            any.clear();
            enc::any_bool(&mut any, r % 5 == 0);
            enc::key_any(&mut resource, 1, b"spot", &any);
            scope.clear();
            for i in 0..each {
                let n = r * each + i;
                record.clear();
                enc::record_start(&mut record, &enc::Record { time_unix_nano: 1_758_585_600_000_000_000 + n as u64 * 1_000_000, severity_number: 9, severity_text: b"INFO", body: format!("request {n} done").as_bytes(), ..Default::default() });
                any.clear();
                enc::any_int(&mut any, [200, 200, 200, 404, 500][n % 5]);
                enc::key_any(&mut record, 6, b"status", &any);
                any.clear();
                enc::any_int(&mut any, n as i64);
                enc::key_any(&mut record, 6, b"seq", &any);
                if n % 7 == 0 {
                    enc::key_value(&mut record, 6, b"status", b"500");
                }
                put_bytes(&mut scope, 2, &record);
            }
            logs.clear();
            put_bytes(&mut logs, 1, &resource);
            put_bytes(&mut logs, 2, &scope);
            put_bytes(&mut request, 1, &logs);
        }
        let mut rows = siglake::otlp::Rows::new(siglake::batch::Shape::Otel);
        assert_eq!(rows.decode(&request), resources * each);
        let (batch, _) = rows.finish();
        let n = batch.num_rows();

        let set: siglake::index::IndexSet = format!("{},attributes", siglake::engine::DEFAULT_INDEX).parse().unwrap();
        let built = siglake::index::build(&batch, siglake::batch::Shape::Otel, &set, 5_000, &mut siglake::index::Scratch::default()).unwrap();
        let file = built.sidecar.expect("an index file");
        let (key, size) = (Path::from("index/typed.puffin"), file.len() as u64);
        let store = InMemory::new();
        store.put(&key, file.into()).await.unwrap();

        // What the rows hold, read from the batch itself: the text of the
        // first entry under a key in a map.
        let held = |map: &str, wanted: &str, value: &str| -> Vec<u32> {
            let Some(column) = batch.column_by_name(map) else { return Vec::new() };
            let column = column.as_map();
            let keys = siglake::batch::map_keys(column);
            let text = |entry: usize| -> String {
                let values = column.values();
                match values.data_type() {
                    arrow::datatypes::DataType::Utf8 => values.as_string::<i32>().value(entry).to_string(),
                    arrow::datatypes::DataType::Int64 => siglake::index::int_text(values.as_primitive::<arrow::datatypes::Int64Type>().value(entry)),
                    arrow::datatypes::DataType::Float64 => siglake::index::double_text(values.as_primitive::<arrow::datatypes::Float64Type>().value(entry)),
                    _ => siglake::index::bool_text(values.as_boolean().value(entry)).to_string(),
                }
            };
            let offsets = column.value_offsets();
            (0..n).filter(|&row| (offsets[row] as usize..offsets[row + 1] as usize).find(|&entry| keys.value(entry) == wanted).is_some_and(|entry| text(entry) == value)).map(|row| row as u32).collect()
        };
        let attribute = |map: &str, key: &str, value: &str| Node::Attribute { map: map.to_string(), key: key.to_string(), value: value.to_string() };
        let indexes = Indexes::new(4096);
        // Each with how many rows are to hold it.
        let asked = [
            ("resource_attributes", "zone", "zone-1", 13 * each),
            ("resource_attributes_int", "process.pid", "5", 3 * each),
            ("resource_attributes_int", "process.pid", "-2", 4 * each),
            ("resource_attributes_double", "cpu.limit", "0.25", 10 * each),
            ("resource_attributes_double", "cpu.limit", "2.0", 10 * each),
            ("resource_attributes_double", "cpu.limit", "1e21", 10 * each),
            ("resource_attributes_bool", "spot", "true", 8 * each),
            ("resource_attributes_bool", "spot", "false", 32 * each),
            ("log_attributes_int", "status", "500", n / 5),
            ("log_attributes_int", "status", "200", 3 * n / 5),
            // As text it is in the rows that were sent it as text, and no other.
            ("log_attributes", "status", "500", n.div_ceil(7)),
            ("log_attributes", "status", "200", 0),
            ("resource_attributes", "process.pid", "5", 0),
            ("resource_attributes_int", "zone", "zone-1", 0),
            ("resource_attributes_int", "process.pid", "77", 0),
        ];
        for (map, name, value, count) in asked {
            let wanted = held(map, name, value);
            assert_eq!(wanted.len(), count, "{map}[{name}] = {value}");
            let node = attribute(map, name, value);
            let Matched::Rows(found) = indexes.ask(&store, &key, size, &node, true).await.unwrap() else { panic!("asked for rows") };
            let mut expected = Bitmap::empty(n as u32);
            wanted.iter().for_each(|row| expected.set(*row));
            // Every row is under the term: sixteen or more of a row group hold each.
            assert!(found == expected, "{map}[{name}] = {value}: {} rows of {}", found.count(), expected.count());
            assert_eq!(indexes.ask(&store, &key, size, &node, false).await.unwrap().count(), count as u64);
        }
        // The values under a key that enough rows hold for terms are listed,
        // each once for every row group that has it: by a reader of whole
        // directories and one that holds their blocks as runs.
        for reader in [Indexes::new(4096), Indexes::new(4096).in_runs()] {
            let listed_of = async |rows: Range<u64>, map: &str, name: &str, begins: &str| {
                let mut terms = std::collections::BTreeSet::new();
                let of_key = siglake::index::attribute_term(map, name.as_bytes(), b"").len();
                let prefix = siglake::index::attribute_term(map, name.as_bytes(), begins.as_bytes());
                let base = siglake::batch::typed_base(map).unwrap_or(map);
                let under = reader.terms_under(&store, &key, size, base, &prefix, |of| of.start < rows.end && rows.start < of.end).await.unwrap()?;
                // It says which rows its terms are of, the ones asked of among them.
                assert!(under.rows.iter().any(|of| of.start <= rows.start && rows.start < of.end) && under.rows.last().unwrap().end >= rows.end.min(n as u64));
                let each = |term: &[u8]| {
                    terms.insert(String::from_utf8(term[of_key..].to_vec()).unwrap());
                    Ok(())
                };
                reader.each_term(&store, &key, &under, each).await.unwrap();
                Some(terms.into_iter().collect::<Vec<_>>())
            };
            let listed = async |map: &str, name: &str, begins: &str| listed_of(0..u64::MAX, map, name, begins).await;
            let terms = |all: &[&str]| Some(all.iter().map(|term| term.to_string()).collect::<Vec<_>>());
            for (map, name, begins, wanted) in [
                ("resource_attributes", "zone", "", &["zone-0", "zone-1", "zone-2"][..]),
                ("resource_attributes", "zone", "zone-2", &["zone-2"]),
                ("resource_attributes_double", "cpu.limit", "", &["0.25", "0.5", "1e21", "2.0"]),
                ("log_attributes_int", "status", "", &["200", "404", "500"]),
                ("log_attributes", "status", "", &["500"]),
                // Of one row each, and of none.
                ("log_attributes_int", "seq", "", &[]),
                ("resource_attributes", "zon", "", &[]),
            ] {
                assert_eq!(listed(map, name, begins).await, terms(wanted), "{map}[{name}] from {begins:?}");
            }
            // Of the row groups asked of alone, by where their rows are: the first and the last ten resources'.
            for (rows, wanted) in [(0..1, &["-1", "-2", "0", "1", "2", "3", "4", "5", "6", "7"]), (n as u64 - 1..n as u64, &["-2", "10", "2", "3", "4", "5", "6", "7", "8", "9"])] {
                assert_eq!(listed_of(rows, "resource_attributes_int", "process.pid", "").await, terms(wanted));
            }
            // Of a map it does not hold it says nothing.
            assert_eq!(listed("span_attributes", "zone", "").await, None);
        }
        // Two at once, and one beside a word.
        let both = Node::And(vec![attribute("resource_attributes_bool", "spot", "true"), attribute("log_attributes_int", "status", "404")]);
        assert_eq!(indexes.ask(&store, &key, size, &both, true).await.unwrap().count(), (8 * each / 5) as u64);
        let either = Node::Or(vec![attribute("log_attributes", "status", "500"), attribute("log_attributes_int", "status", "500")]);
        assert_eq!(indexes.ask(&store, &key, size, &either, true).await.unwrap().count(), (0..n).filter(|row| row % 7 == 0 || row % 5 == 4).count() as u64);

        // A number one row holds is no term: the row is among the file's
        // keys, under the map of whole numbers.
        for seq in [0usize, 4_321, n - 1] {
            let term = attribute_term("log_attributes_int", b"seq", seq.to_string().as_bytes());
            let node = attribute("log_attributes_int", "seq", &seq.to_string());
            assert_eq!(indexes.ask(&store, &key, size, &node, true).await.unwrap().count(), 0);
            let rows = indexes.attribute_rows(&store, &key, size, &[("log_attributes_int".to_string(), term)]).await.unwrap().expect("keys that hold the map's attributes");
            let wanted = held("log_attributes_int", "seq", &seq.to_string());
            assert_eq!(wanted.len(), 1);
            assert_eq!(rows.count_in(wanted[0], wanted[0] + 1), 1, "seq {seq}");
            assert!(rows.count() <= 4, "seq {seq}: {} rows", rows.count());
        }
        // And as text it is nowhere.
        let term = attribute_term("log_attributes", b"seq", b"4321");
        let rows = indexes.attribute_rows(&store, &key, size, &[("log_attributes".to_string(), term)]).await.unwrap().unwrap();
        assert!(held("log_attributes", "seq", "4321").is_empty() && rows.count() <= 3);
    }

    #[test]
    fn questions_simplify() {
        let leaf = |w: &str| Node::Leaf(Text::All(vec![w.to_string()]));
        assert_eq!(Node::And(vec![Node::True, leaf("a")]).simplify(), leaf("a"));
        assert_eq!(Node::And(vec![Node::True, Node::True]).simplify(), Node::True);
        assert_eq!(Node::And(vec![leaf("a"), Node::And(vec![leaf("b"), Node::True])]).simplify(), Node::And(vec![leaf("a"), leaf("b")]));
        assert_eq!(Node::Or(vec![leaf("a"), Node::True]).simplify(), Node::True);
        assert_eq!(Node::Or(vec![leaf("a")]).simplify(), leaf("a"));
    }
}
