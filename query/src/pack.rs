//! Answering a question from a table's term packs.
//!
//! A term pack (see `siglake::pack`) holds the rows of the table's common
//! terms as every file's index stores them, laid out term by term in one
//! object. A question whose terms it holds is answered in two rounds
//! whatever the number of files: the end of the pack, which is its
//! directory, and then one stretch of bytes per term. Without it the same
//! question asks every index file for its directory and then for the terms'
//! rows, some hundreds of requests of which the slowest sets the time.
//!
//! What comes of a pack is, for each file it was gathered from, the piece of
//! that file's index the question needs ([`Prefetched`]). The file is then
//! asked as it always is, and works its answer out from the same bytes.
//!
//! A pack answers for a question when it holds every word the question
//! names, with positions for the words of a phrase, and, where the question
//! names a column's values or counts by them, when it holds the values of
//! that column whole. A prefix or a pattern is not answered from it: which
//! words match is for a dictionary to say, and the pack holds the common
//! words only. Such a question goes to the files, as does any file the pack
//! was not gathered from.
//!
//! A pack may also hold a tally (see `siglake::tally`): how many rows of each
//! file hold each set of the commonest terms. A count that turns on those
//! terms alone, joined by and, or and not, with or without the values of
//! columns to count by, is summed from it and reads no rows at all: one
//! round, since the table says where the tally is. The directory is asked
//! for beside it and says, before the tally has arrived, whether the tally
//! can answer; when it cannot, the question goes on to the terms' rows with
//! the directory in hand and no time lost.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::{ensure, Context, Result};
use bytes::{Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use siglake::index::{field_prefix, field_rest_term, field_term, FIELD_VALUE_MAX};
use siglake::pack::{PackDirectory, PackTerm, PackTrailer, PACK_TRAILER_LEN};
use siglake::seg2::{OwnTerm, Place, PositionsPlace};
use siglake::tally::Tally;

use crate::parted::Parted;

use crate::index::{Node, Prefetched, ValueCounts};
use crate::store::Slices;
use crate::text::Text;

/// Bytes read from the end of a pack to find its directory, when the table
/// does not say how long it is. A directory lists a few thousand terms in
/// some tens of kilobytes; one longer than this takes a second read.
const TAIL_BYTES: u64 = 192 << 10;

/// A term pack of a table, as the table names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackAt {
    pub key: Path,
    pub size: u64,
    /// The bytes at its end that hold its directory and trailer: 0 when the
    /// table does not say.
    pub tail: u64,
    /// Where its tally is, when it has one and the table says.
    pub tally: Option<Range<u64>>,
    /// It was gathered from files of this many rows or more: 0 when the
    /// table does not say.
    pub least: u64,
}

impl PackAt {
    /// A pack the table names by its place and size alone.
    pub fn plain(key: Path, size: u64) -> PackAt {
        PackAt { key, size, tail: 0, tally: None, least: 0 }
    }
}
/// A stretch of a pack longer than this is read in pieces of this size, all
/// at once: a long read from the store comes no faster than a short one
/// starts.
const PIECE_BYTES: u64 = 1 << 20;
/// Stretches this near each other are read in one request.
const GAP_BYTES: u64 = 16 << 10;
/// Requests for pieces of a pack that are out at once.
const READS_AT_ONCE: usize = 64;

/// Counters of the pack work done since the process started.
#[derive(Debug, Default)]
pub struct PackWork {
    /// Questions a pack gave the files' answers for, and questions asked of
    /// a table with a pack that the pack could not answer for.
    pub answered: AtomicU64,
    pub passed: AtomicU64,
    /// Directories read from the store.
    pub directories: AtomicU64,
    /// Terms whose bytes were asked for, from the store or from what is kept.
    pub terms: AtomicU64,
    /// Time spent on directories and on terms' bytes, and how much of the
    /// latter went to reading them.
    pub directory_ns: AtomicU64,
    pub terms_ns: AtomicU64,
    pub read_ns: AtomicU64,
    /// Questions answered from tallies, and questions of a kind a tally
    /// answers that the packs' tallies could not.
    pub tallied: AtomicU64,
    pub tally_passed: AtomicU64,
    /// Tallies read from the store, and the time that took.
    pub tallies: AtomicU64,
    pub tally_ns: AtomicU64,
}

/// The term packs of the tables being read: their directories and tallies,
/// kept between questions unless told otherwise.
#[derive(Debug, Default)]
pub struct Packs {
    directories: Mutex<HashMap<Path, Arc<PackDirectory>>>,
    tallies: Mutex<HashMap<Path, Arc<Tally>>>,
    /// What is read of packs beyond their directories, kept between
    /// questions.
    slices: Option<Arc<Slices>>,
    pub work: PackWork,
}

/// What the packs hold of each index file, for one question.
#[derive(Debug, Default)]
pub struct Overlays {
    by_index: HashMap<Path, Arc<Prefetched>>,
}

impl Overlays {
    /// What a pack holds of the index file at `key`, if one was gathered
    /// from it.
    pub fn of(&self, key: &Path) -> Option<Arc<Prefetched>> {
        self.by_index.get(key).cloned()
    }

    pub fn len(&self) -> usize {
        self.by_index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_index.is_empty()
    }
}

/// What the packs' tallies say of each index file, for one question.
#[derive(Debug, Default)]
pub struct Tallied {
    by_index: HashMap<Path, (u64, Option<ValueCounts>)>,
}

impl Tallied {
    /// How many rows of the file whose index is at `key` the question
    /// chooses and, when it counts by columns, how many under each value:
    /// `None` for a file no tally is of.
    pub fn of(&self, key: &Path) -> Option<(u64, Option<ValueCounts>)> {
        self.by_index.get(key).cloned()
    }

    pub fn len(&self) -> usize {
        self.by_index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_index.is_empty()
    }
}

/// What a question asks that a tally may answer: the words and values it
/// names, and the columns it counts by. There is none for a question no
/// tally answers: one with a phrase, a prefix or a pattern, which turn on
/// more than which terms a row holds.
struct Asked {
    words: Vec<Vec<u8>>,
    /// Each with the column it is a value of.
    values: Vec<(String, Vec<u8>)>,
    by: Vec<String>,
}

impl Asked {
    fn of(node: &Node, by: &[String]) -> Option<Asked> {
        if (*node == Node::True && by.is_empty()) || by.len() > 2 {
            return None;
        }
        // A tally says which terms a row holds, and an attribute few rows of
        // a file hold is no term of it.
        if node.has_attributes() {
            return None;
        }
        let mut asked = Asked { words: Vec::new(), values: Vec::new(), by: by.to_vec() };
        let mut leaves = Vec::new();
        node.leaves(&mut leaves);
        for leaf in leaves {
            match leaf {
                Text::All(words) | Text::Any(words) if !words.is_empty() => asked.words.extend(words.iter().map(|word| word.as_bytes().to_vec())),
                _ => return None,
            }
        }
        let mut values = Vec::new();
        node.values(&mut values);
        for (column, value) in values {
            if value.len() > FIELD_VALUE_MAX {
                return None;
            }
            asked.values.push((column.to_string(), field_term(column, value.as_bytes())));
        }
        Some(asked)
    }

    /// Whether the tally of the pack with this directory answers: every word
    /// is one of its terms, every value named is one or is in no row, and
    /// every value of the columns to count by is one.
    fn answered_by(&self, directory: &PackDirectory) -> bool {
        let whole = |column: &String| directory.values_whole && directory.fields.contains(column);
        self.words.iter().all(|word| directory.term(word).is_some_and(|term| term.tallied))
            && self.values.iter().all(|(column, term)| whole(column) && directory.term(term).is_none_or(|term| term.tallied))
            && self.by.iter().all(|column| {
                let values = directory.with_prefix(&field_prefix(column));
                whole(column) && !values.is_empty() && values.iter().all(|term| term.tallied) && directory.term(&field_rest_term(column)).is_none()
            })
    }
}

/// A question as a tally answers it: of a set of terms, by the bits it holds.
enum Told {
    Bit(usize),
    Never,
    Always,
    All(Vec<Told>),
    Any(Vec<Told>),
    Not(Box<Told>),
}

impl Told {
    /// `None` when the question names a word that is no term of `tally`. A
    /// value that is no term is in no row: the pack's directory has said
    /// that the tally holds the column's values whole.
    fn of(node: &Node, tally: &Tally) -> Option<Told> {
        let words = |words: &[String]| words.iter().map(|word| tally.bit(word.as_bytes()).map(Told::Bit)).collect::<Option<Vec<Told>>>();
        Some(match node {
            Node::True => Told::Always,
            Node::Leaf(Text::All(all)) => Told::All(words(all)?),
            Node::Leaf(Text::Any(any)) => Told::Any(words(any)?),
            Node::Leaf(_) => return None,
            Node::Value { column, value } => tally.bit(&field_term(column, value.as_bytes())).map_or(Told::Never, Told::Bit),
            Node::Attribute { .. } | Node::Between { .. } => return None,
            Node::And(children) => Told::All(children.iter().map(|child| Told::of(child, tally)).collect::<Option<Vec<Told>>>()?),
            Node::Or(children) => Told::Any(children.iter().map(|child| Told::of(child, tally)).collect::<Option<Vec<Told>>>()?),
            Node::Not(child) => Told::Not(Box::new(Told::of(child, tally)?)),
        })
    }

    fn holds(&self, held: &dyn Fn(usize) -> bool) -> bool {
        match self {
            Told::Bit(bit) => held(*bit),
            Told::Never => false,
            Told::Always => true,
            Told::All(all) => all.iter().all(|told| told.holds(held)),
            Told::Any(any) => any.iter().any(|told| told.holds(held)),
            Told::Not(told) => !told.holds(held),
        }
    }
}

/// How much of a term a question needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Need {
    /// How many rows of each file hold it.
    Counts,
    /// Which rows.
    Rows,
    /// And where it stands in them.
    Positions,
}

/// What a question needs of a pack: its terms, and the columns whose every
/// value it needs. `None` when no pack answers for it.
struct Needs {
    terms: BTreeMap<Vec<u8>, Need>,
    /// Words: a pack must hold each. A value it lacks is in no row.
    words: Vec<Vec<u8>>,
    /// The columns the question names values of or counts by.
    columns: Vec<String>,
    /// The columns to count by, and what is needed of each of their values.
    by: Vec<String>,
    by_need: Need,
}

fn needs(node: &Node, by: &[String], need_rows: bool) -> Option<Needs> {
    if (*node == Node::True && by.is_empty()) || by.len() > 2 {
        return None;
    }
    // A pack holds words and the values of columns: an attribute is asked
    // of the files.
    if node.has_attributes() {
        return None;
    }
    // As an index file answers: a single term is counted from how many rows
    // hold it, when rows are not asked for.
    let counted = if need_rows || !by.is_empty() { None } else { node.counted() };
    let rows = if counted.is_some() { Need::Counts } else { Need::Rows };
    let mut out = Needs { terms: BTreeMap::new(), words: Vec::new(), columns: by.to_vec(), by: by.to_vec(), by_need: if *node != Node::True || by.len() == 2 { Need::Rows } else { Need::Counts } };
    let want = |terms: &mut BTreeMap<Vec<u8>, Need>, term: Vec<u8>, need: Need| {
        let held = terms.entry(term).or_insert(need);
        *held = (*held).max(need);
    };
    let mut leaves = Vec::new();
    node.leaves(&mut leaves);
    for leaf in leaves {
        match leaf {
            Text::All(words) | Text::Any(words) => {
                for word in words {
                    out.words.push(word.as_bytes().to_vec());
                    want(&mut out.terms, word.as_bytes().to_vec(), rows);
                }
            }
            Text::Phrase(words) => {
                for word in words {
                    out.words.push(word.as_bytes().to_vec());
                    want(&mut out.terms, word.as_bytes().to_vec(), Need::Positions);
                }
            }
            Text::Prefix(_) | Text::Pattern(_) => return None,
        }
    }
    let mut values = Vec::new();
    node.values(&mut values);
    for (column, value) in values {
        if value.len() > FIELD_VALUE_MAX {
            return None;
        }
        out.columns.push(column.to_string());
        want(&mut out.terms, field_term(column, value.as_bytes()), rows);
    }
    Some(out)
}

impl Packs {
    pub fn new() -> Self {
        Packs::default()
    }

    /// Keep what is read of packs beyond their directories in `slices`.
    pub fn keeping_slices(mut self, slices: Option<Arc<Slices>>) -> Self {
        self.slices = slices;
        self
    }

    /// Let go of every directory kept. They are taken out here and freed by
    /// the caller, where what is returned is dropped: see [`Parted`].
    pub fn forget(&self) -> Parted {
        let directories = std::mem::take(&mut *self.directories.lock().expect("pack directories"));
        let tallies = std::mem::take(&mut *self.tallies.lock().expect("pack tallies"));
        Parted::of((directories, tallies))
    }

    /// Let go of what is kept of packs other than those `keep` says yes to:
    /// taken out here and freed by the caller, as in [`Packs::forget`].
    pub fn retain(&self, keep: impl Fn(&Path) -> bool) -> Parted {
        let directories: Vec<(Path, Arc<PackDirectory>)> = self.directories.lock().expect("pack directories").extract_if(|path, _| !keep(path)).collect();
        let tallies: Vec<(Path, Arc<Tally>)> = self.tallies.lock().expect("pack tallies").extract_if(|path, _| !keep(path)).collect();
        Parted::of((directories, tallies))
    }

    /// How many directories are kept, and the bytes they and the tallies
    /// kept take, roughly.
    pub fn held(&self) -> (usize, usize) {
        let kept = self.directories.lock().expect("pack directories");
        let tallies = self.tallies.lock().expect("pack tallies");
        (kept.len(), kept.values().map(|directory| directory.resident_bytes()).sum::<usize>() + tallies.values().map(|tally| tally.resident_bytes()).sum::<usize>())
    }

    /// The directory of the pack at `key`, `size` bytes long.
    pub async fn directory(&self, store: &dyn ObjectStore, pack: &PackAt) -> Result<Arc<PackDirectory>> {
        let (key, size) = (&pack.key, pack.size);
        if let Some(directory) = self.directories.lock().expect("pack directories").get(key) {
            return Ok(directory.clone());
        }
        let started = Instant::now();
        ensure!(size >= PACK_TRAILER_LEN as u64, "{key} is too short to be a term pack");
        // The table says how long the end is, and then that is what is read.
        let tail_start = size.saturating_sub(if pack.tail > 0 { pack.tail } else { TAIL_BYTES });
        let tail = store.get_range(key, tail_start..size).await.with_context(|| format!("read the end of {key}"))?;
        let damaged = |why: anyhow::Error| anyhow::anyhow!("the end of the term pack {key} is damaged: {why:#}");
        let trailer = PackTrailer::parse(&tail).map_err(damaged)?;
        let dir = trailer.directory_within(size).map_err(damaged)?;
        let directory = if dir.start >= tail_start {
            PackDirectory::parse(&tail[(dir.start - tail_start) as usize..(dir.end - tail_start) as usize], &trailer)
        } else {
            let head = store.get_range(key, dir.start..tail_start).await.with_context(|| format!("read the directory of {key}"))?;
            let mut whole = Vec::with_capacity((dir.end - dir.start) as usize);
            whole.extend_from_slice(&head);
            whole.extend_from_slice(&tail[..(dir.end - tail_start) as usize]);
            PackDirectory::parse(&whole, &trailer)
        }
        .map_err(damaged)?;
        let directory = Arc::new(directory);
        self.work.directories.fetch_add(1, Relaxed);
        self.work.directory_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
        self.directories.lock().expect("pack directories").insert(key.clone(), directory.clone());
        Ok(directory)
    }

    /// The tally of `pack`, read from the store unless it is kept: `None`
    /// for a pack the table names no tally of.
    async fn tally(&self, store: &dyn ObjectStore, pack: &PackAt) -> Result<Option<Arc<Tally>>> {
        let Some(place) = pack.tally.clone() else { return Ok(None) };
        if let Some(tally) = self.tallies.lock().expect("pack tallies").get(&pack.key) {
            return Ok(Some(tally.clone()));
        }
        let started = Instant::now();
        ensure!(place.start < place.end && place.end <= pack.size, "the tally of {} is outside the pack", pack.key);
        let frame = store.get_range(&pack.key, place).await.with_context(|| format!("read the tally of {}", pack.key))?;
        let tally = Arc::new(Tally::parse(&frame).with_context(|| format!("the tally of {}", pack.key))?);
        self.work.tallies.fetch_add(1, Relaxed);
        self.work.tally_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
        self.tallies.lock().expect("pack tallies").insert(pack.key.clone(), tally.clone());
        Ok(Some(tally))
    }

    /// The directory and the tally of `pack`, asked for together, when the
    /// tally answers what is `asked`: the directory says so, and when it
    /// says no the tally is not waited for.
    async fn open_tallied(&self, store: &dyn ObjectStore, pack: &PackAt, asked: &Asked) -> Result<Option<(Arc<PackDirectory>, Arc<Tally>)>> {
        let tally = self.tally(store, pack);
        let directory = self.directory(store, pack);
        tokio::pin!(tally, directory);
        let mut early = None;
        let directory = loop {
            tokio::select! {
                biased;
                directory = &mut directory => break directory?,
                tally = &mut tally, if early.is_none() => early = Some(tally),
            }
        };
        if !asked.answered_by(&directory) {
            return Ok(None);
        }
        let tally = match early {
            Some(tally) => tally?,
            None => tally.await?,
        };
        Ok(tally.map(|tally| (directory, tally)))
    }

    /// What the tallies of the table's `packs` say of the question `node`
    /// counted by `by`, for each index file the packs were gathered from:
    /// how many of its rows the question chooses, and under each value of
    /// the columns `by` how many. `None` when some pack has no tally or its
    /// tally cannot answer, and then the question is for [`Packs::prepare`].
    /// `key_of` is as there.
    pub async fn tallied(&self, store: &dyn ObjectStore, packs: &[PackAt], key_of: impl Fn(&str) -> Path, node: &Node, by: &[String]) -> Result<Option<Tallied>> {
        if packs.is_empty() || packs.iter().any(|pack| pack.tally.is_none()) {
            return Ok(None);
        }
        let Some(asked) = Asked::of(node, by) else { return Ok(None) };
        let opened = futures::future::try_join_all(packs.iter().map(|pack| self.open_tallied(store, pack, &asked))).await?;
        let mut out = Tallied::default();
        for (pack, opened) in packs.iter().zip(opened) {
            let told = opened.as_ref().and_then(|(_, tally)| Told::of(node, tally));
            let (Some((directory, tally)), Some(told)) = (opened, told) else {
                self.work.tally_passed.fetch_add(1, Relaxed);
                return Ok(None);
            };
            ensure!(
                tally.files.len() == directory.files.len() && tally.files.iter().zip(&directory.files).all(|((rows, _), file)| *rows == file.n_rows),
                "the tally of {} is not of the files the pack was gathered from",
                pack.key
            );
            let chosen = tally.choose(|held| told.holds(held));
            // For each column to count by, the value each set holds.
            let prefixes: Vec<Vec<u8>> = by.iter().map(|column| field_prefix(column)).collect();
            let values: Vec<Vec<Option<usize>>> = prefixes.iter().map(|prefix| tally.one_of(tally.bits_with_prefix(prefix))).collect();
            for (file, (_, sets)) in directory.files.iter().zip(&tally.files) {
                let mut rows = 0u64;
                let mut counts: HashMap<Vec<usize>, u64> = HashMap::new();
                for (set, held) in sets.iter().filter(|(set, _)| chosen[*set as usize]) {
                    rows += u64::from(*held);
                    if !by.is_empty() {
                        // A row holds one value of each column: a set that
                        // says otherwise is not answered from.
                        let Some(of) = values.iter().map(|value| value[*set as usize]).collect::<Option<Vec<usize>>>() else {
                            self.work.tally_passed.fetch_add(1, Relaxed);
                            return Ok(None);
                        };
                        *counts.entry(of).or_default() += u64::from(*held);
                    }
                }
                let named = match by.is_empty() {
                    true => None,
                    false => {
                        let mut named: ValueCounts = Vec::with_capacity(counts.len());
                        for (bits, rows) in counts {
                            let names = bits.iter().zip(&prefixes).map(|(bit, prefix)| String::from_utf8(tally.terms[*bit][prefix.len()..].to_vec()).context("tally: a value that is not text"));
                            named.push((names.collect::<Result<Vec<String>>>()?, rows));
                        }
                        Some(named)
                    }
                };
                out.by_index.insert(key_of(&file.path), (rows, named));
            }
        }
        self.work.tallied.fetch_add(1, Relaxed);
        Ok(Some(out))
    }

    /// What the table's `packs` hold, for each index file they were gathered
    /// from, of the question `node` counted by `by`: asked through that, a
    /// file answers without its index file being read. `None` when the packs
    /// cannot answer for the question, and then every file is asked itself.
    ///
    /// `packs` are where each pack is and its size, `key_of` gives where an
    /// index file is from its path under the table's location, and
    /// `positions` says whether the table's indexes keep positions.
    /// `need_rows` is as for [`crate::index::Indexes::ask`].
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare(&self, store: &dyn ObjectStore, packs: &[PackAt], key_of: impl Fn(&str) -> Path, positions: bool, node: &Node, by: &[String], need_rows: bool) -> Result<Option<Overlays>> {
        if packs.is_empty() {
            return Ok(None);
        }
        let Some(needs) = needs(node, by, need_rows) else {
            self.work.passed.fetch_add(1, Relaxed);
            return Ok(None);
        };
        let directories: Vec<Arc<PackDirectory>> = futures::future::try_join_all(packs.iter().map(|pack| self.directory(store, pack))).await?;
        // Every pack must answer for the question, each for its own files.
        let answers = |directory: &PackDirectory| {
            let columns = needs.columns.iter().all(|column| directory.values_whole && directory.fields.iter().any(|field| field == column));
            let words = needs.words.iter().all(|word| directory.term(word).is_some_and(|term| needs.terms[word] < Need::Positions || term.positions));
            columns && words
        };
        if !directories.iter().all(|directory| answers(directory)) {
            self.work.passed.fetch_add(1, Relaxed);
            return Ok(None);
        }
        let started = Instant::now();
        let mut out = Overlays::default();
        for (PackAt { key, .. }, directory) in packs.iter().zip(&directories) {
            // The terms to read, in order: those the question names that
            // the pack holds, and every value of the columns to count by.
            let mut wanted: BTreeMap<&[u8], (&PackTerm, Need)> = BTreeMap::new();
            for (term, need) in &needs.terms {
                if let Some(listed) = directory.term(term) {
                    wanted.insert(&listed.term, (listed, *need));
                }
            }
            for column in &needs.by {
                let (prefix, rest) = (field_prefix(column), field_rest_term(column));
                for listed in directory.with_prefix(&prefix).iter().chain(directory.term(&rest)) {
                    let held = wanted.entry(&listed.term).or_insert((listed, needs.by_need));
                    held.1 = held.1.max(needs.by_need);
                }
            }
            let ranges: Vec<Range<u64>> = wanted
                .values()
                .map(|(term, need)| match need {
                    Need::Counts => term.header(),
                    Need::Rows => term.header().start..term.postings().end,
                    Need::Positions => term.header().start..term.positions().end,
                })
                .collect();
            self.work.terms.fetch_add(ranges.len() as u64, Relaxed);
            let reading = Instant::now();
            let read = self.read(store, key, &ranges).await?;
            self.work.read_ns.fetch_add(reading.elapsed().as_nanos() as u64, Relaxed);
            // File by file, what each holds of those terms.
            let mut by_file: Vec<Vec<(OwnTerm, Option<Bytes>, Option<Bytes>)>> = (0..directory.files.len()).map(|_| Vec::with_capacity(wanted.len())).collect();
            for (((term, need), range), bytes) in wanted.values().zip(&ranges).zip(&read) {
                let header = &bytes[..term.header_len as usize];
                let within = |place: &Range<u64>| bytes.slice((place.start - range.start) as usize..(place.end - range.start) as usize);
                for (entry, terms) in directory.entries(term, header, *need == Need::Positions)?.into_iter().zip(&mut by_file) {
                    let Some(entry) = entry else { continue };
                    let postings = match &entry.place {
                        Place::Own { range, .. } if *need >= Need::Rows => Some(within(range)),
                        _ => None,
                    };
                    let its_positions = match &entry.positions {
                        Some(PositionsPlace::Own { range, .. }) => Some(within(range)),
                        _ => None,
                    };
                    terms.push((OwnTerm { term: term.term.clone(), entry }, postings, its_positions));
                }
            }
            for (file, terms) in directory.files.iter().zip(by_file) {
                out.by_index.insert(key_of(&file.path), Arc::new(Prefetched::new(file.n_rows, positions, directory.fields.clone(), terms)));
            }
        }
        self.work.terms_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
        self.work.answered.fetch_add(1, Relaxed);
        Ok(Some(out))
    }

    /// `ranges` of the pack at `key`, which are in order and apart: each
    /// from what is kept when it is there, and the rest from the store, near
    /// neighbours in one request and long stretches in pieces, all at once.
    async fn read(&self, store: &dyn ObjectStore, key: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let object = Slices::object(store, key);
        let object: &str = &object;
        let mut out: Vec<Option<Bytes>> = ranges.iter().map(|range| self.slices.as_ref().and_then(|slices| slices.kept(object, range))).collect();
        // What is missing, as stretches: neighbours joined.
        let mut stretches: Vec<(Range<u64>, Vec<usize>)> = Vec::new();
        for (i, range) in ranges.iter().enumerate().filter(|(i, _)| out[*i].is_none()) {
            match stretches.last_mut() {
                Some((stretch, members)) if range.start <= stretch.end + GAP_BYTES => {
                    stretch.end = stretch.end.max(range.end);
                    members.push(i);
                }
                _ => stretches.push((range.clone(), vec![i])),
            }
        }
        let pieces: Vec<Range<u64>> = stretches
            .iter()
            .flat_map(|(stretch, _)| {
                let (start, end) = (stretch.start, stretch.end);
                (start..end).step_by(PIECE_BYTES as usize).map(move |at| at..(at + PIECE_BYTES).min(end))
            })
            .collect();
        let mut fetched = futures::stream::iter(pieces.iter().cloned().map(|piece| store.get_range(key, piece)))
            .buffered(READS_AT_ONCE)
            .try_collect::<Vec<Bytes>>()
            .await
            .with_context(|| format!("read {} stretches of {key}", stretches.len()))?
            .into_iter();
        for (stretch, members) in stretches {
            let n_pieces = (stretch.end - stretch.start).div_ceil(PIECE_BYTES) as usize;
            let whole = if n_pieces == 1 {
                fetched.next().context("a piece of a pack was not read")?
            } else {
                let mut whole = BytesMut::with_capacity((stretch.end - stretch.start) as usize);
                for _ in 0..n_pieces {
                    whole.extend_from_slice(&fetched.next().context("a piece of a pack was not read")?);
                }
                whole.freeze()
            };
            ensure!(whole.len() as u64 == stretch.end - stretch.start, "a stretch of {key} was read short");
            for i in members {
                let bytes = whole.slice((ranges[i].start - stretch.start) as usize..(ranges[i].end - stretch.start) as usize);
                // Kept as it is only where it is the whole stretch: a part
                // of one kept as it is would hold the stretch in memory.
                if let Some(slices) = &self.slices {
                    slices.hold(object, &ranges[i], &bytes, ranges[i] == stretch);
                }
                out[i] = Some(bytes);
            }
        }
        Ok(out.into_iter().flatten().collect())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::StringArray;
    use object_store::memory::InMemory;
    use object_store::PutPayload;
    use siglake::index::{FIELDS_PROPERTY, SEG3_BLOB_TYPE, SEG4_BLOB_TYPE};

    use super::*;
    use crate::index::{Indexes, Matched};

    const FIELDS: &str = "scope_name,service_name,severity_text";

    /// The rows of one file: bodies and the values of three columns. Words
    /// are common, rare, or in some files only.
    fn rows(file: usize, n: usize) -> (Vec<String>, [Vec<String>; 3]) {
        let only = ["alpha", "beta", "alpha"][file % 3];
        let bodies = (0..n)
            .map(|i| {
                let rare = if i % 997 == 0 { " seldom" } else { "" };
                let here = if i % 2 == 0 { only } else { "" };
                format!("request {i} to place order {} {}{rare} {here} connection refused", i % 9, if (i + file) % 6 == 0 { "failed" } else { "done" })
            })
            .collect();
        let service = (0..n).map(|i| format!("svc-{}", (i / 3000 + file) % 5)).collect();
        let level = (0..n).map(|i| if i % 977 == 3 && file != 1 { "FATAL" } else if i % 6 == 0 { "ERROR" } else { "INFO" }.to_string()).collect();
        let scope = (0..n).map(|i| if i % 10 == 9 { String::new() } else { format!("scope.{}", i % 40) }).collect();
        (bodies, [scope, service, level])
    }

    async fn put_index(store: &InMemory, name: &str, positions: bool, bodies: &[String], values: &[Vec<String>; 3]) -> (Path, u64, Bytes) {
        let body = StringArray::from(bodies.to_vec());
        let arrays: Vec<(&str, StringArray)> = FIELDS.split(',').zip(values).map(|(name, values)| (name, StringArray::from(values.clone()))).collect();
        let columns: Vec<(&str, &StringArray)> = arrays.iter().map(|(name, array)| (*name, array)).collect();
        // One row group, as a merged file's index has.
        let index = siglake::index::index_with_fields(&body, &columns, 1 << 20, 1024, positions).unwrap();
        let kind = if positions { SEG4_BLOB_TYPE } else { SEG3_BLOB_TYPE };
        let file = Bytes::from(siglake::index::puffin_file(kind, 9, &index, None, &[(FIELDS_PROPERTY, FIELDS.to_string())]).unwrap());
        let key = Path::from(name);
        store.put(&key, PutPayload::from(file.clone())).await.unwrap();
        (key, file.len() as u64, file)
    }

    /// The last bytes of a pack say where its directory is and how long, and
    /// no sum covers them. With any bit of them changed the pack is refused
    /// by its name, and where it is the place that is another, nothing is
    /// read by it.
    #[tokio::test]
    async fn a_pack_whose_end_says_its_directory_is_elsewhere_is_refused() {
        use crate::store::{Counted, Reads};
        let store = Arc::new(InMemory::new());
        let mut sources = Vec::new();
        for f in 0..2 {
            let (bodies, values) = rows(f, 5000);
            let (_, _, bytes) = put_index(&store, &format!("index/f{f}.puffin"), true, &bodies, &values).await;
            sources.push(siglake::pack::source_of(&format!("index/f{f}.puffin"), &bytes).unwrap().unwrap());
        }
        let packed = siglake::pack::build(&sources).unwrap();
        let reads = Arc::new(Reads::default());
        let counted = Counted::new(store.clone(), reads.clone());
        // Less is read at first than the directory takes, and more.
        for tail in [PACK_TRAILER_LEN as u64 + 9, packed.tail, packed.tail + 100] {
            let mut pack = PackAt { key: Path::from("index/pack.ktp"), size: packed.bytes.len() as u64, tail, tally: None, least: 0 };
            store.put(&pack.key, PutPayload::from(packed.bytes.clone())).await.unwrap();
            assert_eq!(Packs::new().directory(&counted, &pack).await.unwrap().files.len(), 2);
            let trailer = packed.bytes.len() - PACK_TRAILER_LEN;
            let mut lying: Vec<(usize, Vec<u8>)> = (0..PACK_TRAILER_LEN * 8)
                .map(|bit| {
                    let mut lying = packed.bytes.clone();
                    lying[trailer + bit / 8] ^= 1 << (bit % 8);
                    (bit / 8, lying)
                })
                .collect();
            // And one that begins with the pack.
            lying.push((0, [&packed.bytes[..trailer], &[0; 8], &packed.bytes[trailer + 8..]].concat()));
            for (n, (at, lying)) in lying.into_iter().enumerate() {
                pack.key = Path::from(format!("index/lying{n}.ktp"));
                store.put(&pack.key, PutPayload::from(lying)).await.unwrap();
                let before = reads.gets.load(Relaxed);
                let why = Packs::new().directory(&counted, &pack).await.map(|_| ()).expect_err("a pack whose trailer was changed").to_string();
                assert!(why.starts_with(&format!("the end of the term pack {} is damaged: ", pack.key)), "byte {at} of the trailer: {why}");
                assert!(at >= 12 || reads.gets.load(Relaxed) - before == 1, "byte {at} of the trailer: read by it");
            }
        }
    }

    /// So with an index file, whose index has such a trailer: with a bit of
    /// it changed the file is refused by its name, and nothing is read by a
    /// place that is another.
    #[tokio::test]
    async fn an_index_whose_end_says_its_directory_is_elsewhere_is_refused() {
        use crate::store::{Counted, Reads};
        use siglake::seg2::TRAILER_LEN;
        let store = Arc::new(InMemory::new());
        let reads = Arc::new(Reads::default());
        let counted = Counted::new(store.clone(), reads.clone());
        let (bodies, values) = rows(0, 5000);
        for positions in [true, false] {
            let (key, size, file) = put_index(&store, "index/f.puffin", positions, &bodies, &values).await;
            let (_, index) = siglake::index::puffin_blob(&file).unwrap();
            let trailer = index.as_ptr() as usize - file.as_ptr() as usize + index.len() - TRAILER_LEN;
            // What is read first holds the directory, and less than it.
            for tail in [size, (file.len() - trailer + 9) as u64] {
                assert!(Indexes::new(tail).open(&counted, &key, size).await.is_ok());
                for bit in 0..TRAILER_LEN * 8 {
                    let mut lying = file.to_vec();
                    lying[trailer + bit / 8] ^= 1 << (bit % 8);
                    let key = Path::from(format!("index/lying{bit}.puffin"));
                    store.put(&key, PutPayload::from(lying)).await.unwrap();
                    let before = reads.gets.load(Relaxed);
                    let why = Indexes::new(tail).open(&counted, &key, size).await.map(|_| ()).expect_err(&format!("bit {bit} of the trailer")).to_string();
                    assert!(why.contains(key.as_ref()), "bit {bit} of the trailer: {why}");
                    assert!(bit >= 128 || reads.gets.load(Relaxed) - before == 1, "bit {bit} of the trailer: read by it");
                }
            }
        }
    }

    /// Every question a pack answers for gets from each file, through the
    /// pack, the answer the file's own index gives; with the index files
    /// out of the store, so that nothing can have been read of them.
    #[tokio::test]
    async fn files_asked_through_a_pack_answer_as_their_indexes_do() {
        let leaf = |function: &str, argument: &str| Node::Leaf(Text::parse(function, argument).unwrap());
        let value = |column: &str, value: &str| Node::Value { column: column.to_string(), value: value.to_string() };
        let not = |node: Node| Node::Not(Box::new(node));
        for positions in [true, false] {
            let store = InMemory::new();
            let sizes = [9000usize, 12000, 7000];
            let mut files = Vec::new();
            let mut sources = Vec::new();
            for (f, n) in sizes.iter().enumerate() {
                let (bodies, values) = rows(f, *n);
                let name = format!("index/f{f}.puffin");
                let (key, size, bytes) = put_index(&store, &name, positions, &bodies, &values).await;
                sources.push(siglake::pack::source_of(&name, &bytes).unwrap().expect("an index that lists its terms"));
                files.push((key, size));
            }
            let packed = siglake::pack::build(&sources).unwrap();
            assert!(packed.values_whole);
            let tally = packed.tally.clone().expect("a tally");
            assert_eq!(tally.fields, ["scope_name", "service_name", "severity_text"]);
            let pack = PackAt { key: Path::from("index/pack.ktp"), size: packed.bytes.len() as u64, tail: packed.tail, tally: Some(tally.place.clone()), least: 0 };
            // The same pack named by its place and size alone, and one made
            // without a tally.
            let plain = PackAt::plain(pack.key.clone(), pack.size);
            let bare = siglake::pack::build_with(&sources, &siglake::pack::PackOptions { tally_terms: 0, ..Default::default() }).unwrap();
            assert!(bare.tally.is_none());
            let bare_pack = PackAt::plain(Path::from("index/bare.ktp"), bare.bytes.len() as u64);
            store.put(&bare_pack.key, PutPayload::from(bare.bytes)).await.unwrap();
            store.put(&pack.key, PutPayload::from(packed.bytes)).await.unwrap();

            let mut questions = vec![
                leaf("word_terms", "failed"),
                leaf("word_terms", "failed order"),
                leaf("word_any", "failed refused"),
                not(leaf("word_terms", "done")),
                value("severity_text", "ERROR"),
                value("severity_text", "FATAL"),
                value("service_name", "svc-3"),
                value("service_name", "nowhere"),
                value("scope_name", ""),
                Node::And(vec![value("severity_text", "ERROR"), leaf("word_terms", "connection")]),
                Node::Or(vec![value("severity_text", "FATAL"), Node::And(vec![value("scope_name", "scope.12"), leaf("word_any", "done failed")])]),
                Node::And(vec![not(value("service_name", "svc-0")), leaf("word_terms", "request")]),
                Node::True,
            ];
            if positions {
                questions.push(leaf("word_phrase", "connection refused"));
                questions.push(leaf("word_phrase", "to place order"));
                questions.push(Node::And(vec![leaf("word_phrase", "place order"), value("severity_text", "INFO")]));
            }
            // What no pack answers for: a word in some files only, a rare
            // word, a word nowhere, a prefix and a pattern.
            let passed = [leaf("word_terms", "alpha"), leaf("word_terms", "seldom"), leaf("word_terms", "nowhere"), leaf("word_prefix", "fail"), leaf("word_pattern", "*fus*"), Node::And(vec![leaf("word_terms", "failed"), leaf("word_terms", "beta")])];
            let by: Vec<Vec<String>> = [vec![], vec!["severity_text"], vec!["service_name"], vec!["scope_name"], vec!["severity_text", "scope_name"], vec!["service_name", "severity_text"]]
                .iter()
                .map(|names: &Vec<&str>| names.iter().map(|name| name.to_string()).collect())
                .collect();

            // Pairs of values are counted in no order.
            let sorted = |(matched, counts): (Matched, Option<crate::index::ValueCounts>)| {
                (matched, counts.map(|mut counts| {
                    counts.sort();
                    counts
                }))
            };
            // First what the files say themselves.
            let indexes = Indexes::new(4096);
            let mut theirs = Vec::new();
            for node in &questions {
                for columns in &by {
                    if *node == Node::True && columns.is_empty() {
                        continue;
                    }
                    for (key, size) in &files {
                        let rows = sorted(indexes.count_by(&store, key, *size, node, columns).await.unwrap());
                        let count = indexes.ask(&store, key, *size, node, false).await.unwrap();
                        theirs.push((rows, count));
                    }
                }
            }
            // Then through the pack, the index files gone.
            for (key, _) in &files {
                store.delete(key).await.unwrap();
            }
            let packs = Packs::new();
            let indexes = Indexes::new(4096);
            let mut theirs = theirs.into_iter();
            let mut from_tally = 0;
            for node in &questions {
                for columns in &by {
                    if *node == Node::True && columns.is_empty() {
                        continue;
                    }
                    // The tally says of each file what its index says: how
                    // many rows, and how many under each value. It answers
                    // everything here but a phrase.
                    let mut phrase = Vec::new();
                    node.leaves(&mut phrase);
                    let phrase = phrase.iter().any(|leaf| matches!(leaf, Text::Phrase(_)));
                    let tallied = packs.tallied(&store, std::slice::from_ref(&pack), |path: &str| Path::from(path), node, columns).await.unwrap();
                    assert_eq!(tallied.is_some(), !phrase, "{node:?} by {columns:?}");
                    if let Some(tallied) = tallied {
                        from_tally += 1;
                        assert_eq!(tallied.len(), files.len());
                        for (f, (key, _)) in files.iter().enumerate() {
                            let ((_, their_counts), their_rows) = &theirs.as_slice()[f];
                            let (rows, counts) = tallied.of(key).expect("what the tally says of the file");
                            assert_eq!(rows, their_rows.count(), "{node:?} by {columns:?}, file {f}");
                            let counts = counts.map(|mut counts| {
                                counts.sort();
                                counts
                            });
                            assert!(counts == *their_counts, "{node:?} by {columns:?}, file {f}: {counts:?} and {their_counts:?}");
                        }
                    }
                    for other in [&plain, &bare_pack] {
                        assert!(packs.tallied(&store, std::slice::from_ref(other), |path: &str| Path::from(path), node, columns).await.unwrap().is_none());
                    }
                    for need_rows in [true, false] {
                        let over = packs.prepare(&store, std::slice::from_ref(&pack), |path: &str| Path::from(path), positions, node, columns, need_rows).await.unwrap();
                        let over = over.unwrap_or_else(|| panic!("a pack answers for {node:?} by {columns:?}"));
                        assert_eq!(over.len(), files.len());
                        for (f, (key, size)) in files.iter().enumerate() {
                            let through = over.of(key).expect("what the pack holds of the file");
                            if need_rows || !columns.is_empty() {
                                let (rows, _) = &theirs.as_slice()[f];
                                let found = sorted(indexes.count_by_over(&store, key, *size, node, columns, Some(&through)).await.unwrap());
                                assert!(found == *rows, "{node:?} by {columns:?}, file {f}, positions {positions}");
                            }
                            if columns.is_empty() {
                                let (_, count) = &theirs.as_slice()[f];
                                let found = indexes.ask_over(&store, key, *size, node, need_rows, Some(&through)).await.unwrap();
                                match (need_rows, count) {
                                    (false, _) => assert_eq!(found.count(), count.count(), "{node:?}, file {f}"),
                                    (true, _) => assert!(matches!(found, Matched::Rows(_)) && found.count() == count.count(), "{node:?}, file {f}"),
                                }
                            }
                        }
                    }
                    for _ in &files {
                        theirs.next();
                    }
                }
            }
            assert!(theirs.next().is_none());
            assert!(from_tally >= 13 * by.len() - 1);
            for node in &passed {
                assert!(packs.prepare(&store, std::slice::from_ref(&pack), |path: &str| Path::from(path), positions, node, &[], true).await.unwrap().is_none(), "{node:?}");
                assert!(packs.tallied(&store, std::slice::from_ref(&pack), |path: &str| Path::from(path), node, &[]).await.unwrap().is_none(), "{node:?}");
            }
            // The pack without a tally answers through its terms' rows as
            // the other does.
            let node = leaf("word_terms", "failed order");
            let over = packs.prepare(&store, std::slice::from_ref(&bare_pack), |path: &str| Path::from(path), positions, &node, &[], false).await.unwrap().expect("a pack answers");
            assert_eq!(over.len(), files.len());
            // A column the indexes do not hold the values of is not counted by.
            assert!(packs.tallied(&store, std::slice::from_ref(&pack), |path: &str| Path::from(path), &leaf("word_terms", "failed"), &["trace_id".to_string()]).await.unwrap().is_none());
            // A column the indexes do not hold the values of, and a phrase
            // where no positions are kept.
            assert!(packs.prepare(&store, std::slice::from_ref(&pack), |path: &str| Path::from(path), positions, &leaf("word_terms", "failed"), &["trace_id".to_string()], true).await.unwrap().is_none());
            let phrase = packs.prepare(&store, std::slice::from_ref(&pack), |path: &str| Path::from(path), positions, &leaf("word_phrase", "connection refused"), &[], true).await.unwrap();
            assert_eq!(phrase.is_some(), positions);
            // Each directory was read once, and so was the tally; each
            // question read its terms.
            assert_eq!(packs.work.directories.load(Relaxed), 2);
            assert_eq!(packs.work.tallies.load(Relaxed), 1);
            assert_eq!(packs.held().0, 2);
            // What is let go of is freed after the locks on what is kept: the
            // one pack's directory and tally when the other's are kept, and
            // every one when all are forgotten.
            let directory = |of: &PackAt| packs.directories.lock().unwrap().get(&of.key).unwrap().clone();
            let (kept, other, tally) = (directory(&pack), directory(&bare_pack), packs.tallies.lock().unwrap().get(&pack.key).unwrap().clone());
            let gone = packs.retain(|path| *path == pack.key);
            assert_eq!((packs.held().0, Arc::strong_count(&kept), Arc::strong_count(&other), Arc::strong_count(&tally)), (1, 2, 2, 2), "freed under the lock");
            assert!(packs.directories.try_lock().is_ok() && packs.tallies.try_lock().is_ok());
            drop(gone);
            assert_eq!((Arc::strong_count(&kept), Arc::strong_count(&other), Arc::strong_count(&tally)), (2, 1, 2));
            let gone = packs.forget();
            assert_eq!((packs.held(), Arc::strong_count(&kept), Arc::strong_count(&tally)), ((0, 0), 2, 2), "freed under the lock");
            assert!(packs.directories.try_lock().is_ok() && packs.tallies.try_lock().is_ok());
            drop(gone);
            assert_eq!((Arc::strong_count(&kept), Arc::strong_count(&tally)), (1, 1));
        }
    }

    /// An index file and a term pack damaged in the store: cut short, or
    /// with a bit changed. A question asked of a file by its index, by
    /// the pack's tally or through the pack is then refused, or answered
    /// as the whole ones answer it: never otherwise, and never with a
    /// panic. The damage is the plan the formats' own tests go by
    /// (`src/damaged.rs`), an eighth of it and every place named.
    ///
    /// Which guard refuses a copy is not told apart here. Most changed bits
    /// are met as a section is unpacked or its parts are counted, so this
    /// passes with any one of the formats' checksums taken out, and with
    /// five of them. Those are held by the core's own tests, one a format
    /// (`.._cut_short_or_changed_..`). What this holds is the reader's own
    /// part: where it reads, which a damaged copy says of itself, and that
    /// what it cannot read is a refusal on each of the four ways.
    ///
    /// Left out:
    /// a bit changed in the pack's trailer. Some of its bits, where it says
    /// its directory is, are met with a panic and not a refusal today, and
    /// the test that holds them belongs to the mend of that.
    #[tokio::test]
    async fn a_damaged_index_file_or_pack_ends_in_no_panic_and_no_other_answer() {
        use futures::FutureExt as _;
        let leaf = |function: &str, argument: &str| Node::Leaf(Text::parse(function, argument).unwrap());
        let value = |column: &str, value: &str| Node::Value { column: column.to_string(), value: value.to_string() };
        let store = InMemory::new();
        let (mut files, mut sources, mut stored) = (Vec::new(), Vec::new(), Vec::new());
        for (f, n) in [2500usize, 2000].iter().enumerate() {
            let (bodies, values) = rows(f, *n);
            let name = format!("index/f{f}.puffin");
            let (key, size, bytes) = put_index(&store, &name, true, &bodies, &values).await;
            sources.push(siglake::pack::source_of(&name, &bytes).unwrap().expect("an index that lists its terms"));
            files.push((key, size));
            stored.push(bytes);
        }
        let packed = siglake::pack::build(&sources).unwrap();
        let pack = PackAt { key: Path::from("index/pack.ktp"), size: packed.bytes.len() as u64, tail: packed.tail, tally: packed.tally.as_ref().map(|tally| tally.place.clone()), least: 0 };
        let packed = Bytes::from(packed.bytes);
        store.put(&pack.key, PutPayload::from(packed.clone())).await.unwrap();
        let questions = [value("severity_text", "ERROR"), leaf("word_phrase", "connection refused"), leaf("word_terms", "failed order")];

        /// What each file answers each question, four ways: by its index,
        /// by the pack's tally, and through the pack for the rows and for
        /// their number, where the pack answers. Read by a reader that has
        /// kept nothing, or the first thing refused.
        async fn asked(store: &InMemory, files: &[(Path, u64)], pack: &PackAt, questions: &[Node]) -> anyhow::Result<Vec<Option<Matched>>> {
            let (indexes, packs) = (Indexes::new(4096), Packs::new());
            let mut out = Vec::new();
            for node in questions {
                let tallied = packs.tallied(store, std::slice::from_ref(pack), |path: &str| Path::from(path), node, &[]).await?;
                let mut over = Vec::new();
                for need_rows in [true, false] {
                    over.push((need_rows, packs.prepare(store, std::slice::from_ref(pack), |path: &str| Path::from(path), true, node, &[], need_rows).await?));
                }
                for (key, size) in files {
                    out.push(Some(indexes.ask(store, key, *size, node, true).await?));
                    out.push(match &tallied {
                        Some(tallied) => Some(Matched::Count(tallied.of(key).context("the tally says nothing of a file")?.0)),
                        None => None,
                    });
                    for (need_rows, over) in &over {
                        out.push(match over {
                            Some(over) => {
                                let through = over.of(key).context("the pack holds nothing of a file")?;
                                Some(indexes.ask_over(store, key, *size, node, *need_rows, Some(&through)).await?)
                            }
                            None => None,
                        });
                    }
                }
            }
            Ok(out)
        }

        let whole = asked(&store, &files, &pack, &questions).await.unwrap();
        // The value is answered each way, the phrase by the index and
        // through the pack, the two words by the index alone: and the ways
        // say one number of each file.
        let ways: Vec<Vec<bool>> = whole.chunks(4).step_by(files.len()).map(|of_file| of_file.iter().map(Option::is_some).collect()).collect();
        assert_eq!(ways, [[true, true, true, true], [true, false, true, true], [true, false, false, false]]);
        for of_file in whole.chunks(4) {
            let numbers: Vec<u64> = of_file.iter().flatten().map(Matched::count).collect();
            assert!(numbers[0] > 0 && numbers.iter().all(|number| *number == numbers[0]), "{numbers:?}");
        }
        // The places of each format's own fields: the index's trailer in
        // its file; in the pack, what it says the files hold of the value
        // asked for, which is where its rows are placed and counted. The
        // pack's trailer is cut short and its bits are not changed.
        let (blob, index) = siglake::index::puffin_blob(&stored[0]).unwrap();
        let index_ends = blob["offset"].as_u64().unwrap() as usize + index.len();
        let in_index: Vec<usize> = (index_ends - siglake::seg2::TRAILER_LEN..index_ends).collect();
        let trailer = PackTrailer::parse(&packed).unwrap();
        let directory = PackDirectory::parse(&packed[trailer.directory().start as usize..trailer.directory().end as usize], &trailer).unwrap();
        let of_value = directory.term(&field_term("severity_text", b"ERROR")).expect("a value of every file").header();
        let in_pack: Vec<usize> = (of_value.start as usize..of_value.end as usize).collect();
        let trailer_at = packed.len() - PACK_TRAILER_LEN;
        // Refused: of the copies cut short, and of those with a bit changed.
        let (mut refused, mut read, mut stopped, mut otherwise) = ([0, 0], 0, Vec::new(), Vec::new());
        for (what, key, bytes, named, unheld) in [("an index file", &files[0].0, &stored[0], &in_index, usize::MAX), ("the pack", &pack.key, &packed, &in_pack, trailer_at)] {
            let plan = crate::damaged::plan(bytes.len(), named, 30);
            let tried = |n: usize, damage: crate::damaged::Damage| (n % 8 == 0 || named.contains(&damage.place())) && !matches!(damage, crate::damaged::Damage::Bit(place, _) if place >= unheld);
            for (_, damage) in plan.iter().enumerate().filter(|(n, damage)| tried(*n, **damage)) {
                store.put(key, PutPayload::from(damage.of(bytes))).await.unwrap();
                match std::panic::AssertUnwindSafe(asked(&store, &files, &pack, &questions)).catch_unwind().await {
                    Err(_) => stopped.push(format!("{what} with {damage:?}")),
                    Ok(Err(_)) => refused[usize::from(matches!(damage, crate::damaged::Damage::Bit(..)))] += 1,
                    Ok(Ok(answers)) => {
                        read += 1;
                        for (slot, (answer, whole)) in answers.iter().zip(&whole).enumerate() {
                            if answer.is_some() && answer != whole {
                                otherwise.push(format!("{what} with {damage:?}: answer {slot} is of {:?} rows, and of the whole one of {:?}", answer.as_ref().map(Matched::count), whole.as_ref().map(Matched::count)));
                            }
                        }
                    }
                }
            }
            store.put(key, PutPayload::from(bytes.clone())).await.unwrap();
        }
        assert!(
            stopped.is_empty() && otherwise.is_empty() && refused[0] > 200 && refused[1] > 150,
            "{refused:?} refused, {read} answered; {} ended in a panic: {:?}; {} answers were not the whole one's: {:?}",
            stopped.len(),
            &stopped[..stopped.len().min(40)],
            otherwise.len(),
            &otherwise[..otherwise.len().min(12)]
        );
        assert_eq!(asked(&store, &files, &pack, &questions).await.unwrap(), whole);
    }

    #[tokio::test]
    async fn what_is_kept_of_a_pack_is_of_its_store_as_well_as_of_its_path() {
        use object_store::local::LocalFileSystem;
        let dir = std::env::temp_dir().join(format!("siglake-pack-stores-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let key = Path::from("t/index/some.ktp");
        let mut stores = Vec::new();
        for (name, byte) in [("acme", b'a'), ("other", b'o')] {
            std::fs::create_dir_all(dir.join(name)).unwrap();
            let store = LocalFileSystem::new_with_prefix(dir.join(name)).unwrap();
            store.put(&key, PutPayload::from(vec![byte; 4096])).await.unwrap();
            stores.push((store, byte));
        }
        // Two tables' packs keep their ranges in the one place: a pack at the one path in each store is two packs.
        let kept = Arc::new(Slices::new(1 << 20, Default::default()));
        let packs = Packs::new().keeping_slices(Some(kept));
        for turn in 0..2 {
            for (store, byte) in &stores {
                let read = packs.read(store, &key, &[0..1024, 2000..2100]).await.unwrap();
                assert!(read.len() == 2 && read.iter().flatten().all(|got| got == byte), "turn {turn}: {store} was answered another store's bytes");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_long_stretch_is_read_in_pieces_and_near_ones_together() {
        let store = InMemory::new();
        let key = Path::from("index/some.ktp");
        let bytes: Vec<u8> = (0..(3 * PIECE_BYTES as usize + 12345)).map(|i| (i % 251) as u8).collect();
        store.put(&key, PutPayload::from(bytes.clone())).await.unwrap();
        let packs = Packs::new();
        let ranges = [5..10, 12..40, 100_000..(2 * PIECE_BYTES + 150_000), 3 * PIECE_BYTES..3 * PIECE_BYTES + 12345];
        let read = packs.read(&store, &key, &ranges).await.unwrap();
        for (range, read) in ranges.iter().zip(&read) {
            assert!(read[..] == bytes[range.start as usize..range.end as usize], "{range:?}");
        }
    }
}
