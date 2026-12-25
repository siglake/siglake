//! A tally: how many rows of each file hold each combination of a table's
//! commonest terms.
//!
//! A count over a hundred files is, with the files' own indexes or with a
//! term pack, the rows of each term read and combined file by file: two
//! rounds of requests, and the work of combining. But the rows of a log are
//! written from few patterns, and the words a count turns on are the common
//! ones. Taken together, the common terms a row holds are one of a few
//! thousand sets. A tally lists those sets, and for each file how many of
//! its rows hold each one. A question that joins common terms by and, or and
//! not is true or false of a whole set, so its count for a file is the sum
//! over the sets it is true of. No row is read, and the answer is exact,
//! because every row of the file is in one set and one only.
//!
//! siglake 0.5 answers its benchmark's counts the same way, from histograms of
//! word masks written with each file. This one is made for a whole table
//! from the postings a term pack gathers, after the files are written, so
//! ingest pays nothing for it, and its terms are the same for every file.
//!
//! ```text
//! frame:   length of what follows unpacked, its checksum, and it (zstd)
//!   the columns whose every value is among the terms
//!   the terms, in order: term i is bit i of a set
//!   the sets: each the bits it holds, ascending
//!   per file: its rows, and for each set some row holds, ascending: the
//!             set and how many rows
//! ```
//!
//! A reader that knows where a pack's tally is reads it in one request and
//! needs nothing else of the pack. What it may not answer it says so, and
//! the question goes to the pack's postings: a word that is not among the
//! terms, a phrase, a prefix, or anything that needs the rows themselves.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use ahash::AHashMap;
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;

use crate::seg2::{Entry, Group, Place};

/// Bytes before the packed part of a frame: its unpacked length and checksum.
const FRAME_HEAD: usize = 8;
/// The most sets one file's rows may fall into before the tally is given up
/// with the terms it has: what bounds the memory of making one.
const FILE_SETS_MOST: usize = 1 << 20;
/// The most bytes the sets of a tally may take in memory, a bit for each term
/// in each set, before it is given up with the terms it has: two million sets
/// of 512 terms, where one a pack has room for has some ten thousand. One
/// that is read may take as much, or [`SETS_TIMES`] what it is unpacked.
const SETS_BYTES: usize = 128 << 20;
/// A set takes three bytes of a tally at the least, its bits and where a file
/// names it, and of 6,000 terms 750 bytes in memory.
const SETS_TIMES: usize = 256;

fn put_uvarint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn uvarint(&mut self) -> Result<u64> {
        let (mut value, mut shift) = (0u64, 0);
        loop {
            let byte = *self.bytes.get(self.pos).context("tally: truncated number")?;
            self.pos += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
            shift += 7;
            ensure!(shift <= 63, "tally: number too long");
        }
    }

    fn count(&mut self, most: usize) -> Result<usize> {
        let n = self.uvarint()?;
        ensure!(n <= most as u64, "tally: a count of {n} where at most {most} fit");
        Ok(n as usize)
    }

    /// How many things follow, each of a byte at the least: more than there
    /// are bytes left is refused, before room is made for them.
    fn many(&mut self, most: usize) -> Result<usize> {
        self.count(most).and_then(|n| {
            ensure!(n <= self.bytes.len() - self.pos, "tally: a count of {n} in {} bytes", self.bytes.len() - self.pos);
            Ok(n)
        })
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(len).filter(|&end| end <= self.bytes.len()).context("tally: truncated bytes")?;
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }
}

/// The rows of a table's files by the sets of terms they hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tally {
    /// The columns whose every value, in every file, is among the terms: a
    /// value of one that is no term is in no row.
    pub fields: Vec<String>,
    /// In byte order. Term `i` is bit `i` of a set.
    pub terms: Vec<Box<[u8]>>,
    /// Words of sixty-four bits to a set.
    words: usize,
    /// The sets some row holds, each `words` long, in order.
    sets: Vec<u64>,
    /// For each file, in the order of the pack: its rows, and the sets its
    /// rows hold with how many rows hold each, ascending by set.
    pub files: Vec<(u32, Vec<(u32, u32)>)>,
}

impl Tally {
    /// How many sets it tells apart.
    pub fn n_sets(&self) -> usize {
        if self.words == 0 {
            0
        } else {
            self.sets.len() / self.words
        }
    }

    /// Which bit `term` is, when it is one of the terms.
    pub fn bit(&self, term: &[u8]) -> Option<usize> {
        self.terms.binary_search_by(|listed| (**listed).cmp(term)).ok()
    }

    /// The bits of the terms that begin with `prefix`: they lie together.
    pub fn bits_with_prefix(&self, prefix: &[u8]) -> std::ops::Range<usize> {
        let start = self.terms.partition_point(|listed| &**listed < prefix);
        start..start + self.terms[start..].partition_point(|listed| listed.starts_with(prefix))
    }

    #[inline]
    fn set(&self, set: usize) -> &[u64] {
        &self.sets[set * self.words..(set + 1) * self.words]
    }

    /// For every set, what `question` says of it: `question` is given a
    /// function that says whether the set holds a bit.
    pub fn choose(&self, mut question: impl FnMut(&dyn Fn(usize) -> bool) -> bool) -> Vec<bool> {
        (0..self.n_sets())
            .map(|set| {
                let held = self.set(set);
                question(&|bit: usize| held[bit / 64] >> (bit % 64) & 1 == 1)
            })
            .collect()
    }

    /// For every set, the one bit of `bits` it holds: `None` for a set that
    /// holds none of them or more than one.
    pub fn one_of(&self, bits: std::ops::Range<usize>) -> Vec<Option<usize>> {
        (0..self.n_sets())
            .map(|set| {
                let held = self.set(set);
                let mut found = bits.clone().filter(|bit| held[bit / 64] >> (bit % 64) & 1 == 1);
                match (found.next(), found.next()) {
                    (Some(bit), None) => Some(bit),
                    _ => None,
                }
            })
            .collect()
    }

    /// What goes into a frame, unpacked.
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_uvarint(&mut out, self.fields.len() as u64);
        for field in &self.fields {
            put_uvarint(&mut out, field.len() as u64);
            out.extend_from_slice(field.as_bytes());
        }
        put_uvarint(&mut out, self.terms.len() as u64);
        let mut previous: &[u8] = &[];
        for term in &self.terms {
            let shared = previous.iter().zip(term.iter()).take_while(|(x, y)| x == y).count();
            put_uvarint(&mut out, shared as u64);
            put_uvarint(&mut out, (term.len() - shared) as u64);
            out.extend_from_slice(&term[shared..]);
            previous = term;
        }
        put_uvarint(&mut out, self.n_sets() as u64);
        for set in 0..self.n_sets() {
            let held = self.set(set);
            put_uvarint(&mut out, held.iter().map(|word| u64::from(word.count_ones())).sum());
            let mut last = 0u64;
            for (i, &word) in held.iter().enumerate() {
                let mut bits = word;
                while bits != 0 {
                    let bit = i as u64 * 64 + u64::from(bits.trailing_zeros());
                    put_uvarint(&mut out, bit - last);
                    last = bit;
                    bits &= bits - 1;
                }
            }
        }
        put_uvarint(&mut out, self.files.len() as u64);
        for (rows, sets) in &self.files {
            put_uvarint(&mut out, u64::from(*rows));
            put_uvarint(&mut out, sets.len() as u64);
            let mut last = 0u32;
            for (set, held) in sets {
                put_uvarint(&mut out, u64::from(set - last));
                put_uvarint(&mut out, u64::from(*held));
                last = *set;
            }
        }
        out
    }

    /// The tally as a pack stores it.
    pub fn frame(&self) -> Result<Vec<u8>> {
        let raw = self.encode();
        let mut out = Vec::with_capacity(raw.len() / 3 + FRAME_HEAD);
        out.extend_from_slice(&u32::try_from(raw.len()).context("a tally too long")?.to_le_bytes());
        out.extend_from_slice(&crc32fast::hash(&raw).to_le_bytes());
        out.extend_from_slice(&zstd::bulk::compress(&raw, 3).context("compress a tally")?);
        Ok(out)
    }

    /// Read a tally from its frame, and check that it adds up: every file's
    /// sets hold all its rows.
    pub fn parse(frame: &[u8]) -> Result<Tally> {
        ensure!(frame.len() >= FRAME_HEAD, "a tally of {} bytes is no tally", frame.len());
        let raw_len = u32::from_le_bytes(frame[..4].try_into().expect("four bytes")) as usize;
        let crc = u32::from_le_bytes(frame[4..8].try_into().expect("four bytes"));
        let raw = crate::seg2::unzstd(&frame[FRAME_HEAD..], raw_len).context("decompress a tally")?;
        ensure!(raw.len() == raw_len && crc32fast::hash(&raw) == crc, "a tally does not match its checksum");
        let mut c = Cursor { bytes: &raw, pos: 0 };
        let n_fields = c.many(1 << 10)?;
        let mut fields = Vec::with_capacity(n_fields);
        for _ in 0..n_fields {
            let len = c.count(1 << 16)?;
            fields.push(String::from_utf8(c.take(len)?.to_vec()).context("tally: a column name that is not text")?);
        }
        let n_terms = c.many(1 << 20)?;
        let mut terms: Vec<Box<[u8]>> = Vec::with_capacity(n_terms);
        let mut term: Vec<u8> = Vec::new();
        for _ in 0..n_terms {
            let shared = c.count(term.len())?;
            let len = c.count(1 << 20)?;
            let rest = c.take(len)?;
            ensure!(terms.is_empty() || rest.first().is_some_and(|&next| term.get(shared).is_none_or(|&before| before < next)), "a tally lists its terms out of order");
            term.truncate(shared);
            term.extend_from_slice(rest);
            terms.push(term.as_slice().into());
        }
        let words = n_terms.div_ceil(64);
        let n_sets = c.many(1 << 26)?;
        ensure!(words > 0 || n_sets == 0, "a tally of sets without terms");
        ensure!(n_sets * words * 8 <= SETS_BYTES.max(raw.len() * SETS_TIMES), "a tally of {} bytes that says it has {n_sets} sets of {n_terms} terms", raw.len());
        let mut sets = vec![0u64; n_sets * words];
        for set in 0..n_sets {
            let held = &mut sets[set * words..(set + 1) * words];
            let n_bits = c.count(n_terms)?;
            let mut bit = 0u64;
            for i in 0..n_bits {
                let step = c.uvarint()?;
                ensure!(i == 0 || step > 0, "tally: a set names a term twice");
                bit = bit.checked_add(step).filter(|bit| *bit < n_terms as u64).context("tally: a set names a term past the last")?;
                held[(bit / 64) as usize] |= 1 << (bit % 64);
            }
        }
        let n_files = c.many(1 << 24)?;
        let mut files = Vec::with_capacity(n_files);
        for _ in 0..n_files {
            let rows = u32::try_from(c.uvarint()?).context("tally: a file of too many rows")?;
            let n = c.many(n_sets)?;
            let mut held: Vec<(u32, u32)> = Vec::with_capacity(n);
            let (mut set, mut covered) = (0u64, 0u64);
            for i in 0..n {
                let step = c.uvarint()?;
                ensure!(i == 0 || step > 0, "tally: a file names a set twice");
                set = set.checked_add(step).filter(|set| *set < n_sets as u64).context("tally: a file names a set past the last")?;
                let count = u32::try_from(c.uvarint()?).context("tally: more rows in a set than a file has")?;
                covered += u64::from(count);
                held.push((set as u32, count));
            }
            ensure!(covered == u64::from(rows), "a tally counts {covered} rows of a file of {rows}");
            files.push((rows, held));
        }
        ensure!(c.pos == raw.len(), "a tally with bytes after its last file");
        Ok(Tally { fields, terms, words, sets, files })
    }

    /// Bytes this tally holds in memory, roughly.
    pub fn resident_bytes(&self) -> usize {
        self.sets.len() * 8 + self.terms.iter().map(|term| term.len() + 16).sum::<usize>() + self.files.iter().map(|(_, sets)| sets.len() * 8 + 32).sum::<usize>()
    }
}

/// One file to tally: its rows, and the stretch of its index that holds the
/// postings its terms store on their own, with where that starts.
pub struct TallyFile<'a> {
    pub n_rows: u32,
    pub postings: &'a (u64, Bytes),
}

/// One term to tally: what each file holds of it, in the files' order.
pub struct TallyTerm<'a> {
    pub term: &'a [u8],
    pub parts: Vec<Option<&'a Entry>>,
}

/// Call `f` with each row of `file` that holds the term its index holds as
/// `entry`.
fn each_row(file: &TallyFile, entry: &Entry, mut f: impl FnMut(u32)) -> Result<()> {
    let Place::Own { range, .. } = &entry.place else { bail!("tally: a term whose rows are not stored on their own") };
    let start = range.start.checked_sub(file.postings.0).context("tally: a term's rows lie before what was read of its index")?;
    let bytes = file.postings.1.get(start as usize..(start + (range.end - range.start)) as usize).context("tally: a term's rows lie past what was read of its index")?;
    let group = Group { first_row: 0, n_rows: file.n_rows, blocks: Vec::new(), own: None, last_term: None };
    let mut seen = 0u32;
    entry.open_rows(&group, bytes)?.for_each(|row| {
        if row < file.n_rows {
            f(row);
            seen += 1;
        }
    })?;
    ensure!(seen == entry.rows, "tally: a term said to be in {} rows of a file is in {seen}", entry.rows);
    Ok(())
}

/// Which of `terms` each row of one file holds: `words` words of bits a row.
fn held_of(file: &TallyFile, at: usize, terms: &[TallyTerm], words: usize) -> Result<Vec<u64>> {
    let mut held = vec![0u64; file.n_rows as usize * words];
    for (bit, term) in terms.iter().enumerate() {
        let Some(entry) = term.parts[at] else { continue };
        let (word, mask) = (bit / 64, 1u64 << (bit % 64));
        each_row(file, entry, |row| held[row as usize * words + word] |= mask)?;
    }
    Ok(held)
}

/// What [`pick`] took.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Picked {
    /// For each candidate, whether it was taken.
    pub taken: Vec<bool>,
    /// The sets the sampled files' rows fall into with the terms taken,
    /// summed over those files.
    pub sets: usize,
}

/// A term that alone tells apart more than one part in this many of the
/// sets allowed waits until those that tell fewer apart have gone in.
const DEAR_SHARE: usize = 64;

/// Choose terms for a tally beside the `base` ones, which go in whatever
/// they cost: of `candidates`, in the order given, those that keep the rows
/// of the `sample` files in no more than `sets_most` sets, summed over those
/// files, and no more than `terms_most` of them.
///
/// What a term costs is the sets it splits: a word every row of a pattern
/// holds splits none that the pattern's other words have not, while a word
/// that comes and goes within a pattern doubles what the pattern takes.
/// Words of the second kind multiply each other, so the cheap ones go in
/// first, and the others while there is room. A candidate in no sampled row
/// is left out: nothing is known of what it costs.
pub fn pick(files: &[TallyFile], sample: &[usize], base: &[TallyTerm], candidates: &[TallyTerm], sets_most: usize, terms_most: usize) -> Result<Picked> {
    // Every sampled row, by the set it is in. The sets of one file are not
    // those of another: a tally counts each file's own.
    let mut starts = Vec::with_capacity(sample.len());
    let mut total = 0usize;
    for &at in sample {
        starts.push(total);
        total += files.get(at).context("tally: a sampled file that is not one of the files")?.n_rows as usize;
    }
    ensure!(total < u32::MAX as usize, "tally: a sample of more rows than can be numbered");
    let mut set_of = vec![0u32; total];
    let mut sizes: Vec<u32> = Vec::new();
    let words = base.len().div_ceil(64);
    for (&at, &start) in sample.iter().zip(&starts) {
        let n_rows = files[at].n_rows as usize;
        if n_rows == 0 {
            continue;
        }
        if words == 0 {
            set_of[start..start + n_rows].fill(sizes.len() as u32);
            sizes.push(n_rows as u32);
            continue;
        }
        let held = held_of(&files[at], at, base, words)?;
        let mut numbers: AHashMap<&[u64], u32> = AHashMap::new();
        let mut last: Option<(&[u64], u32)> = None;
        for (row, set) in held.chunks_exact(words).enumerate() {
            let number = match last {
                Some((same, number)) if same == set => number,
                _ => {
                    let next = sizes.len() as u32;
                    let number = *numbers.entry(set).or_insert(next);
                    if number == next {
                        sizes.push(0);
                    }
                    number
                }
            };
            last = Some((set, number));
            sizes[number as usize] += 1;
            set_of[start + row] = number;
        }
    }

    const STAYS: u32 = u32::MAX;
    let mut taken = vec![false; candidates.len()];
    let mut n_taken = 0usize;
    let mut hits = vec![0u32; sizes.len()];
    let mut moved = vec![STAYS; sizes.len()];
    let (mut rows, mut touched): (Vec<u32>, Vec<u32>) = (Vec::new(), Vec::new());
    let dear = (sets_most / DEAR_SHARE).max(1);
    for pass in 0..2 {
        for (c, candidate) in candidates.iter().enumerate() {
            if taken[c] || n_taken >= terms_most {
                continue;
            }
            rows.clear();
            for (&at, &start) in sample.iter().zip(&starts) {
                if let Some(entry) = candidate.parts.get(at).copied().flatten() {
                    each_row(&files[at], entry, |row| rows.push(start as u32 + row))?;
                }
            }
            if rows.is_empty() {
                continue;
            }
            // The sets some of whose rows hold it and some do not are split.
            for &row in &rows {
                let set = set_of[row as usize] as usize;
                if hits[set] == 0 {
                    touched.push(set as u32);
                }
                hits[set] += 1;
            }
            let splits = touched.iter().filter(|&&set| hits[set as usize] < sizes[set as usize]).count();
            if sizes.len() + splits <= sets_most && (pass == 1 || splits <= dear) {
                for &set in &touched {
                    let set = set as usize;
                    if hits[set] < sizes[set] {
                        moved[set] = sizes.len() as u32;
                        sizes[set] -= hits[set];
                        sizes.push(hits[set]);
                        hits.push(0);
                        moved.push(STAYS);
                    }
                }
                for &row in &rows {
                    let to = moved[set_of[row as usize] as usize];
                    if to != STAYS {
                        set_of[row as usize] = to;
                    }
                }
                for &set in &touched {
                    moved[set as usize] = STAYS;
                }
                taken[c] = true;
                n_taken += 1;
            }
            for &set in &touched {
                hits[set as usize] = 0;
            }
            touched.clear();
        }
    }
    Ok(Picked { taken, sets: sizes.len() })
}

/// The sets of `terms` the rows of one file hold, and how many rows each:
/// `None` when there are more than [`FILE_SETS_MOST`].
fn sets_of(file: &TallyFile, at: usize, terms: &[TallyTerm], words: usize) -> Result<Option<Vec<(Vec<u64>, u32)>>> {
    let held = held_of(file, at, terms, words)?;
    // Rows that hold the same terms lie together more often than not.
    let mut counts: AHashMap<&[u64], u32> = AHashMap::new();
    let mut rows = held.chunks_exact(words);
    let Some(mut last) = rows.next() else { return Ok(Some(Vec::new())) };
    let mut run = 1u32;
    for set in rows {
        if set == last {
            run += 1;
            continue;
        }
        *counts.entry(last).or_default() += run;
        if counts.len() > FILE_SETS_MOST {
            return Ok(None);
        }
        (last, run) = (set, 1);
    }
    *counts.entry(last).or_default() += run;
    Ok(Some(counts.into_iter().map(|(set, rows)| (set.to_vec(), rows)).collect()))
}

/// Tally `files` over `terms`, which are in byte order, with up to `threads`
/// files worked on at once. `fields` are the columns whose every value is
/// among the terms. `None` when the rows of some file fall into too many
/// sets to hold, or those of all files would take more than [`SETS_BYTES`]:
/// fewer terms tell fewer sets apart.
pub fn build(files: &[TallyFile], terms: &[TallyTerm], fields: Vec<String>, threads: usize) -> Result<Option<Tally>> {
    build_within(files, terms, fields, threads, SETS_BYTES)
}

/// [`build`], with sets of no more than `sets_bytes`.
fn build_within(files: &[TallyFile], terms: &[TallyTerm], fields: Vec<String>, threads: usize, sets_bytes: usize) -> Result<Option<Tally>> {
    ensure!(!terms.is_empty(), "a tally is of at least one term");
    ensure!(terms.windows(2).all(|pair| pair[0].term < pair[1].term), "the terms of a tally are in order");
    ensure!(terms.iter().all(|term| term.parts.len() == files.len()), "a term of a tally says what every file holds of it");
    let words = terms.len().div_ceil(64);
    let next = AtomicUsize::new(0);
    type Sets = Result<Option<Vec<(Vec<u64>, u32)>>>;
    let done: Mutex<Vec<Option<Sets>>> = Mutex::new((0..files.len()).map(|_| None).collect());
    std::thread::scope(|scope| {
        for _ in 0..threads.clamp(1, files.len().max(1)) {
            scope.spawn(|| loop {
                let at = next.fetch_add(1, Ordering::Relaxed);
                let Some(file) = files.get(at) else { break };
                let sets = sets_of(file, at, terms, words);
                done.lock().expect("the files' sets")[at] = Some(sets);
            });
        }
    });
    let mut by_file: Vec<Vec<(Vec<u64>, u32)>> = Vec::with_capacity(files.len());
    for sets in done.into_inner().expect("the files' sets") {
        match sets.context("tally: a file was not counted")?? {
            Some(sets) => by_file.push(sets),
            None => return Ok(None),
        }
    }
    // Every set some file holds, in order, numbered.
    let mut all: Vec<&[u64]> = by_file.iter().flatten().map(|(set, _)| set.as_slice()).collect();
    all.sort_unstable();
    all.dedup();
    if all.len() * words * 8 > sets_bytes {
        return Ok(None);
    }
    let numbers: AHashMap<&[u64], u32> = all.iter().enumerate().map(|(i, set)| (*set, i as u32)).collect();
    let mut counted = Vec::with_capacity(files.len());
    for (file, sets) in files.iter().zip(&by_file) {
        let mut held: Vec<(u32, u32)> = sets.iter().map(|(set, rows)| (numbers[set.as_slice()], *rows)).collect();
        held.sort_unstable();
        counted.push((file.n_rows, held));
    }
    let sets: Vec<u64> = all.iter().flat_map(|set| set.iter().copied()).collect();
    Ok(Some(Tally { fields, terms: terms.iter().map(|term| term.term.into()).collect(), words, sets, files: counted }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tally() -> Tally {
        // Three terms, two files. Sets: {}, {a}, {a, c}, {b}.
        Tally {
            fields: vec!["level".to_string()],
            terms: vec![b"a".as_slice().into(), b"b".as_slice().into(), b"c".as_slice().into()],
            words: 1,
            sets: vec![0b000, 0b001, 0b101, 0b010],
            files: vec![(10, vec![(0, 1), (1, 4), (2, 5)]), (7, vec![(2, 3), (3, 4)])],
        }
    }

    #[test]
    fn a_tally_reads_back_as_it_was_written() {
        let written = tally();
        let frame = written.frame().unwrap();
        assert_eq!(Tally::parse(&frame).unwrap(), written);
        // More terms than one word of bits holds.
        let terms: Vec<Box<[u8]>> = (0..130u32).map(|i| format!("t{i:03}").into_bytes().into()).collect();
        let mut sets = vec![0u64; 3 * 3];
        sets[3] = 1 << 63;
        sets[3 + 2] = 0b10;
        sets[6 + 1] = 1;
        let wide = Tally { fields: Vec::new(), terms, words: 3, sets, files: vec![(9, vec![(0, 2), (1, 3), (2, 4)])] };
        let read = Tally::parse(&wide.frame().unwrap()).unwrap();
        assert_eq!(read, wide);
        assert_eq!(read.choose(|holds| holds(129)), vec![false, true, false]);
        assert_eq!(read.choose(|holds| holds(64) || holds(63)), vec![false, true, true]);
    }

    /// Eight words that each row of a file holds or not, every way there is:
    /// 256 sets, of eight bytes each.
    #[test]
    fn a_tally_whose_sets_take_too_much_is_not_made() {
        let words = ["ant", "bee", "cat", "dog", "eel", "fox", "gnu", "hen"];
        let rows = 1u32 << 14;
        let body: Vec<String> = (0..rows)
            .map(|row| {
                let holds = row.wrapping_mul(2_654_435_769) >> 24;
                words.iter().enumerate().filter(|(i, _)| holds >> i & 1 == 1).map(|(_, word)| *word).collect::<Vec<_>>().join(" ")
            })
            .collect();
        let index = crate::index::seg3_index(&arrow::array::StringArray::from(body), rows as usize, crate::index::SEG3_BLOCK_BYTES).unwrap();
        let trailer = crate::seg2::Trailer::parse(&index).unwrap();
        let place = trailer.directory_within(index.len() as u64).unwrap();
        let directory = crate::seg2::Directory::parse(&index[place.start as usize..place.end as usize], &trailer).unwrap();
        let entries: Vec<Entry> = words.iter().map(|word| directory.groups[0].own_entry(word.as_bytes()).expect("a word of thousands of rows")).collect();
        let terms: Vec<TallyTerm> = words.iter().zip(&entries).map(|(word, entry)| TallyTerm { term: word.as_bytes(), parts: vec![Some(entry)] }).collect();
        let postings = (0, Bytes::from(index));
        let files = [TallyFile { n_rows: rows, postings: &postings }];
        let made = build_within(&files, &terms, Vec::new(), 1, 256 * 8).unwrap().expect("a tally");
        assert_eq!((made.n_sets(), made.files[0].1.iter().map(|(_, rows)| rows).sum::<u32>()), (256, rows));
        assert_eq!(build_within(&files, &terms, Vec::new(), 1, 256 * 8 - 1).unwrap(), None);
        assert_eq!(build(&files, &terms, Vec::new(), 1).unwrap(), Some(made));
    }

    #[test]
    fn a_tally_that_does_not_add_up_is_refused() {
        let mut short = tally();
        short.files[1].0 = 8;
        assert!(Tally::parse(&short.frame().unwrap()).unwrap_err().to_string().contains("counts 7 rows of a file of 8"));
        let mut frame = tally().frame().unwrap();
        let last = frame.len() - 1;
        frame[last] ^= 1;
        assert!(Tally::parse(&frame).is_err());
        assert!(Tally::parse(&frame[..5]).is_err());
    }

    /// A tally read back damaged: cut short or with a bit changed it is
    /// refused, and never read as another tally.
    #[test]
    fn a_tally_cut_short_or_changed_is_refused() {
        let read = crate::damaged::damaged(&tally().frame().unwrap(), &[], 4, Tally::parse);
        assert!(read.all_refused(), "{}", read.said());
    }

    #[test]
    fn a_question_is_asked_of_sets_and_counted_by_file() {
        let tally = tally();
        assert_eq!((tally.bit(b"a"), tally.bit(b"c"), tally.bit(b"d")), (Some(0), Some(2), None));
        assert_eq!(tally.bits_with_prefix(b"b"), 1..2);
        let count = |chosen: &[bool], file: usize| -> u64 { tally.files[file].1.iter().filter(|(set, _)| chosen[*set as usize]).map(|(_, rows)| u64::from(*rows)).sum() };
        let a = tally.choose(|holds| holds(0));
        assert_eq!((count(&a, 0), count(&a, 1)), (9, 3));
        let a_not_c = tally.choose(|holds| holds(0) && !holds(2));
        assert_eq!((count(&a_not_c, 0), count(&a_not_c, 1)), (4, 0));
        let b_or_c = tally.choose(|holds| holds(1) || holds(2));
        assert_eq!((count(&b_or_c, 0), count(&b_or_c, 1)), (5, 7));
        // The one of a and b that each set holds: the first set holds neither.
        assert_eq!(tally.one_of(0..2), vec![None, Some(0), Some(0), Some(1)]);
    }
}
