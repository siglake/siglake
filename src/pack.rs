//! A term pack: the rows of a table's common terms, gathered from the index
//! of every file into one object.
//!
//! Each data file has an index of its own, and a question about a word asks
//! every one of them: a request for its directory, and one or more for the
//! word's rows. Over a hundred files that is some hundreds of requests, and
//! the slowest of them sets the time. siglake 0.5 answers its benchmark from one
//! object that packs summaries counted when the files were written. This is
//! the same one object, holding not counts but the index itself for the
//! terms that matter: the terms in many rows, which every index stores on
//! their own ([`crate::seg2::SECTION_OWN`]), and every value of the indexed
//! columns.
//!
//! Nothing is decoded to make it. A term's rows in a file are a frame of
//! bytes in that file's index; the pack copies the frames, laid out term by
//! term where the indexes have them file by file:
//!
//! ```text
//! "KTPK" 2
//! per term, in order:  what each file holds of it: its rows there, and how
//!                      its postings and positions are stored
//!                      its postings in each file, as stored there
//!                      its positions in each file, as stored there
//! tally:               the rows of each file by the sets of the commonest
//!                      terms they hold ([`crate::tally`]), when one was made
//! directory (zstd):    the index files gathered from and their rows; the
//!                      columns whose values they hold; the terms, each
//!                      with its rows over all files and the lengths of its
//!                      three parts; the length of the tally
//! trailer:             directory offset, stored length, length, checksum,
//!                      2, "KTPK"
//! ```
//!
//! A pack of version 1 is the same without a tally.
//!
//! A reader asks for the end of the pack, which is the directory, and then
//! for one stretch of bytes per term of the question: two rounds, and as
//! many requests as the question has terms, however many files the table
//! has. From there it works file by file exactly as it does with the files'
//! own indexes, on the same bytes, so the answers are the same answers.
//!
//! The tally is made here, from the postings gathered, and answers a count
//! over common terms in one round: the table names where it is, beside the
//! pack's name, so a reader asks for it before it has seen the directory.
//!
//! A word is in the pack when every file gathered from stores its rows on
//! their own: a word some file holds in a few rows only, or not at all, is
//! left out, and a question that names it goes to the files. A file of few
//! rows stores few words so, and would leave the pack few: it has no say
//! ([`SAY_ROWS`]). Its index is read whole, and what it holds of the words
//! the other files agree on is brought out of the blocks they share there
//! and framed as the others store theirs ([`source_whole`]). A value of a
//! column is in the pack when any file holds it, and a file that does not
//! list it holds it in no row; that needs every index to list every value
//! ([`crate::seg2::VALUES_LISTED`]), and without it the pack holds no values.
//!
//! The pack names the index files it was gathered from. A file merged away
//! since is no longer asked about, and a file added since is asked itself:
//! a pack that has fallen behind the table is still right about the rest.

use std::collections::HashMap;
use std::ops::Range;
use std::time::Instant;

use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use serde_json::json;

use crate::batch::{Partition, Shape};
use crate::iceberg::{IndexFile, LiveFile, Table, TableOptions};
use crate::index::{self, SEG3_BLOB_TYPE, SEG4_BLOB_TYPE};
use crate::iceberg::PackRef;
use crate::seg2::{Directory, Entry, Group, OwnTerm, Place, PositionsPlace, Span, Trailer, BITMAP, ROWS, TRAILER_LEN};
use crate::sink::{put_multipart, SinkSpec, Store};
use crate::tally::{TallyFile, TallyTerm};

pub const MAGIC: &[u8; 4] = b"KTPK";
pub const VERSION: u8 = 2;
/// The version before packs had tallies: still read.
const VERSION_WITHOUT_TALLY: u8 = 1;
/// The most terms a tally tells apart, unless asked otherwise.
pub const TALLY_TERMS: usize = 512;
/// The most bytes a tally may take in a pack, unless asked otherwise: what a
/// reader fetches whole for a count. Every count answered from it pays for
/// its size, about two milliseconds for each hundred kilobytes on S3, and
/// the words that cost few sets fit in little: on a billion rows of the
/// Hippodrome logs 241 words take 110 KB and 300 take 199 KB, and the 57
/// questions run as fast with either; 372 words take 1 MB and run slower.
pub const TALLY_BYTES: usize = 256 << 10;
/// Files whose rows a tally's words are chosen by, spread over the table's.
const TALLY_SAMPLE_FILES: usize = 3;
/// What one set of one file takes of a tally's bytes, roughly: what the
/// first choice of words is sized by.
const TALLY_SET_BYTES: usize = 2;
/// Times a tally is made again with fewer words before it is given up.
const TALLY_TRIES: u32 = 8;
/// A column with more values than this is left out of a tally: every value
/// of a column is a term, and each splits the sets its rows are in.
const TALLY_COLUMN_VALUES: usize = 64;
/// Fewer words than this are not worth a tally.
const TALLY_WORDS_LEAST: usize = 8;
/// Bytes of the trailer at the end of a pack.
pub const PACK_TRAILER_LEN: usize = 8 + 4 + 4 + 4 + 1 + 4;
/// A file of fewer rows than this has no say in which words a pack holds,
/// when the table has files of more: see [`source_whole`].
pub const SAY_ROWS: u64 = 1_000_000;
/// The largest index file read whole for that. One larger is gathered from
/// as the files of many rows are, and has its say.
const WHOLE_BYTES: u64 = 64 << 20;
/// Where the first term's part starts: after the magic and the version.
const HEAD_LEN: u64 = 5;
/// A reader goes to a pack only for a question that asks this many files
/// or more: for fewer, asking the files themselves is as quick. So a table
/// with fewer files to gather from gets no pack, unless told otherwise:
/// it would be stored and never read. A table of six files of access logs
/// was given one of 1.56 GB, as large as its six indexes together.
pub const FILES_LEAST: usize = 8;

/// In what a file holds of a term: it holds the term.
const HOLDS: u8 = 1;
/// In what a file holds of a term: its positions are in the pack.
const POSITIONS: u8 = 2;
/// In a pack's flags: a value of a column that the pack lacks is in no row of
/// the files gathered from.
const VALUES_WHOLE: u64 = 1;
/// In what a directory lists of a term: its positions are in the pack.
const LISTED_POSITIONS: u8 = 1;
/// In what a directory lists of a term: it is a term of the pack's tally.
const LISTED_TALLIED: u8 = 2;

fn put_uvarint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_uvarint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn uvarint(&mut self) -> Result<u64> {
        let (mut value, mut shift) = (0u64, 0);
        loop {
            let byte = *self.bytes.get(self.pos).context("pack: truncated number")?;
            self.pos += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
            shift += 7;
            ensure!(shift <= 63, "pack: number too long");
        }
    }

    fn u32(&mut self) -> Result<u32> {
        u32::try_from(self.uvarint()?).context("pack: number out of range")
    }

    /// How many things follow, each of a byte at the least: more than there
    /// are bytes left is refused, before room is made for them.
    fn many(&mut self) -> Result<usize> {
        let n = self.uvarint()?;
        ensure!(n <= (self.bytes.len() - self.pos) as u64, "pack: a count of {n} in {} bytes", self.bytes.len() - self.pos);
        Ok(n as usize)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(len).filter(|&end| end <= self.bytes.len()).context("pack: truncated bytes")?;
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn le_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().expect("four bytes")))
    }
}

/// One index file a pack was gathered from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackFile {
    /// As the table gives the paths of its files: under its location.
    pub path: String,
    pub n_rows: u32,
}

/// One term of a pack, as its directory lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackTerm {
    pub term: Box<[u8]>,
    /// The rows holding it, over every file.
    pub rows: u64,
    /// Where its part of the pack starts.
    pub offset: u64,
    pub header_len: u64,
    pub postings_len: u64,
    pub positions_len: u64,
    /// Its positions are in the pack, for every file that holds it.
    pub positions: bool,
    /// It is one of the terms of the pack's tally.
    pub tallied: bool,
}

impl PackTerm {
    /// What each file holds of the term.
    pub fn header(&self) -> Range<u64> {
        self.offset..self.offset + self.header_len
    }

    /// Its postings, file after file.
    pub fn postings(&self) -> Range<u64> {
        let start = self.offset + self.header_len;
        start..start + self.postings_len
    }

    /// Its positions, file after file.
    pub fn positions(&self) -> Range<u64> {
        let start = self.offset + self.header_len + self.postings_len;
        start..start + self.positions_len
    }
}

/// What a reader keeps of a pack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackDirectory {
    pub files: Vec<PackFile>,
    /// The columns whose values every file's index holds as terms.
    pub fields: Vec<String>,
    /// A value of those columns that the pack lacks is in no row.
    pub values_whole: bool,
    /// In byte order.
    pub terms: Vec<PackTerm>,
    /// Where the pack's tally is, when it has one.
    pub tally: Option<Range<u64>>,
}

/// Where a pack's directory is, by its trailer: the last
/// [`PACK_TRAILER_LEN`] bytes of the pack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackTrailer {
    pub dir_offset: u64,
    pub dir_stored: u32,
    pub dir_len: u32,
    pub dir_crc: u32,
    pub version: u8,
}

impl PackTrailer {
    pub fn parse(tail: &[u8]) -> Result<PackTrailer> {
        ensure!(tail.len() >= PACK_TRAILER_LEN, "a term pack ends with a {PACK_TRAILER_LEN}-byte trailer");
        let t = &tail[tail.len() - PACK_TRAILER_LEN..];
        ensure!(&t[21..] == MAGIC && (t[20] == VERSION || t[20] == VERSION_WITHOUT_TALLY), "not a term pack of version {VERSION} or {VERSION_WITHOUT_TALLY}");
        Ok(PackTrailer {
            dir_offset: u64::from_le_bytes(t[..8].try_into().expect("eight bytes")),
            dir_stored: u32::from_le_bytes(t[8..12].try_into().expect("four bytes")),
            dir_len: u32::from_le_bytes(t[12..16].try_into().expect("four bytes")),
            dir_crc: u32::from_le_bytes(t[16..20].try_into().expect("four bytes")),
            version: t[20],
        })
    }

    /// The directory's bytes within the pack.
    pub fn directory(&self) -> Range<u64> {
        self.dir_offset..self.dir_offset.saturating_add(u64::from(self.dir_stored))
    }

    /// The directory's bytes within a pack of `len` bytes. They end where
    /// this trailer begins, so a place that does not is not read: one that
    /// says nothing would have the whole pack read as its directory.
    pub fn directory_within(&self, len: u64) -> Result<Range<u64>> {
        let ends = self.dir_offset.checked_add(u64::from(self.dir_stored)).and_then(|end| end.checked_add(PACK_TRAILER_LEN as u64));
        ensure!(ends == Some(len), "the trailer of a term pack puts its directory where it is not");
        Ok(self.directory())
    }
}

impl PackDirectory {
    /// Read a directory from its stored bytes.
    pub fn parse(stored: &[u8], trailer: &PackTrailer) -> Result<PackDirectory> {
        ensure!(stored.len() == trailer.dir_stored as usize, "a pack directory of {} bytes was read as {}", trailer.dir_stored, stored.len());
        let raw = crate::seg2::unzstd(stored, trailer.dir_len as usize).context("decompress a pack directory")?;
        ensure!(raw.len() == trailer.dir_len as usize && crc32fast::hash(&raw) == trailer.dir_crc, "a pack directory does not match its checksum");
        let mut c = Cursor { bytes: &raw, pos: 0 };
        let n_files = c.many()?;
        let mut files = Vec::with_capacity(n_files.min(1 << 20));
        for _ in 0..n_files {
            let len = c.uvarint()? as usize;
            let path = String::from_utf8(c.take(len)?.to_vec()).context("pack: a path that is not text")?;
            files.push(PackFile { path, n_rows: c.u32()? });
        }
        let n_fields = c.many()?;
        let mut fields = Vec::with_capacity(n_fields.min(1 << 10));
        for _ in 0..n_fields {
            let len = c.uvarint()? as usize;
            fields.push(String::from_utf8(c.take(len)?.to_vec()).context("pack: a column name that is not text")?);
        }
        let flags = c.uvarint()?;
        let n_terms = c.many()?;
        let mut terms: Vec<PackTerm> = Vec::with_capacity(n_terms.min(1 << 22));
        let mut term: Vec<u8> = Vec::new();
        let mut offset = HEAD_LEN;
        for _ in 0..n_terms {
            let shared = c.uvarint()? as usize;
            ensure!(shared <= term.len(), "pack: a term shares more than the term before it has");
            let len = c.uvarint()? as usize;
            let rest = c.take(len)?;
            ensure!(terms.is_empty() || rest.first().is_some_and(|&next| term.get(shared).is_none_or(|&before| before < next)), "a pack directory lists terms out of order");
            term.truncate(shared);
            term.extend_from_slice(rest);
            let rows = c.uvarint()?;
            let (header_len, postings_len, positions_len) = (c.uvarint()?, c.uvarint()?, c.uvarint()?);
            let flags = c.byte()?;
            terms.push(PackTerm { term: term.as_slice().into(), rows, offset, header_len, postings_len, positions_len, positions: flags & LISTED_POSITIONS != 0, tallied: flags & LISTED_TALLIED != 0 });
            offset = offset.checked_add(header_len).and_then(|at| at.checked_add(postings_len)).and_then(|at| at.checked_add(positions_len)).context("pack: a term too long")?;
        }
        // The tally lies between the last term and the directory.
        let tally_len = if trailer.version == VERSION_WITHOUT_TALLY { 0 } else { c.uvarint()? };
        let tally = offset..offset.checked_add(tally_len).context("pack: a tally too long")?;
        ensure!(c.pos == raw.len() && tally.end == trailer.dir_offset, "a pack directory does not cover its pack");
        Ok(PackDirectory { files, fields, values_whole: flags & VALUES_WHOLE != 0, terms, tally: (tally_len > 0).then_some(tally) })
    }

    /// The pack's entry for `term`, when it holds it.
    pub fn term(&self, term: &[u8]) -> Option<&PackTerm> {
        let at = self.terms.binary_search_by(|listed| (*listed.term).cmp(term)).ok()?;
        Some(&self.terms[at])
    }

    /// The terms of the pack that start with `prefix`: they lie together.
    pub fn with_prefix(&self, prefix: &[u8]) -> &[PackTerm] {
        let start = self.terms.partition_point(|listed| &*listed.term < prefix);
        let end = start + self.terms[start..].partition_point(|listed| listed.term.starts_with(prefix));
        &self.terms[start..end]
    }

    /// Bytes this directory holds in memory, roughly.
    pub fn resident_bytes(&self) -> usize {
        self.terms.iter().map(|t| t.term.len() + std::mem::size_of::<PackTerm>()).sum::<usize>() + self.files.iter().map(|f| f.path.len() + std::mem::size_of::<PackFile>()).sum::<usize>()
    }

    /// What each file holds of `term`, from the term's header: for a file
    /// that holds it, the entry its own index would give, with its postings
    /// and positions placed where they are in the pack. With `positions`
    /// unset the positions are left out, as for a term the pack has none of.
    pub fn entries(&self, term: &PackTerm, header: &[u8], positions: bool) -> Result<Vec<Option<Entry>>> {
        ensure!(header.len() as u64 == term.header_len, "pack: what the files hold of a term was read short");
        let mut c = Cursor { bytes: header, pos: 0 };
        let (mut at, mut positions_at) = (term.postings().start, term.positions().start);
        let mut out = Vec::with_capacity(self.files.len());
        for file in &self.files {
            let flags = c.byte()?;
            if flags & HOLDS == 0 {
                ensure!(flags == 0, "pack: a file without a term has nothing of it");
                out.push(None);
                continue;
            }
            let rows = c.u32()?;
            let encoding = c.byte()?;
            let (bytes, stored, crc) = (c.uvarint()?, c.uvarint()?, c.le_u32()?);
            let raw_len = match encoding {
                ROWS => u32::try_from(bytes).context("pack: postings too long")?,
                BITMAP => file.n_rows.div_ceil(8),
                other => bail!("pack: postings encoded in a way this reader does not know ({other})"),
            };
            let end = at.checked_add(stored).filter(|&end| end <= term.postings().end).context("pack: postings outside their term")?;
            let place = Place::Own { range: std::mem::replace(&mut at, end)..end, encoding, raw_len, crc };
            let mut held = PositionsPlace::Shared(0..0);
            if flags & POSITIONS != 0 {
                let (raw_len, stored, crc) = (c.u32()?, c.uvarint()?, c.le_u32()?);
                let end = positions_at.checked_add(stored).filter(|&end| end <= term.positions().end).context("pack: positions outside their term")?;
                let range = std::mem::replace(&mut positions_at, end)..end;
                if positions {
                    held = PositionsPlace::Own { range, raw_len, crc };
                }
            }
            out.push(Some(Entry { rows, place, positions: Some(held) }));
        }
        ensure!(c.pos == header.len() && at == term.postings().end && positions_at == term.positions().end, "pack: a term's parts do not add up");
        Ok(out)
    }
}

/// What a pack takes from one index file.
pub struct PackSource {
    /// As the table gives the paths of its files.
    pub path: String,
    pub n_rows: u32,
    /// The columns whose values the index holds as terms.
    pub fields: Vec<String>,
    /// Whether it lists every value of them ([`crate::seg2::VALUES_LISTED`]).
    pub values_listed: bool,
    /// The terms it stores on their own, in order.
    pub own: Vec<OwnTerm>,
    /// Whether a word it does not list is in none of its rows: so for a
    /// source made by [`source_whole`], of the words it was made for, which
    /// are to be the words every other source stores on its own.
    pub whole: bool,
    /// The stretch of the index that holds the postings stored on their own:
    /// where it starts in the index, and its bytes. The same for positions.
    pub postings: (u64, Bytes),
    pub positions: (u64, Bytes),
}

/// A pack, and what went into it.
pub struct Packed {
    pub bytes: Vec<u8>,
    pub files: usize,
    pub rows: u64,
    /// Words and values in the pack, and how many of the words have their
    /// positions there.
    pub words: u64,
    pub values: u64,
    pub with_positions: u64,
    /// Words some file stores on their own and not every file does.
    pub left_out: u64,
    pub values_whole: bool,
    pub postings_bytes: u64,
    pub positions_bytes: u64,
    pub directory_bytes: u64,
    /// The bytes at the end of the pack that hold its directory and trailer.
    pub tail: u64,
    pub tally: Option<TallyMade>,
}

/// The tally of a pack, as it was made.
#[derive(Debug, Clone, PartialEq)]
pub struct TallyMade {
    /// Where it is in the pack.
    pub place: Range<u64>,
    /// Its terms, how many of them are words, and the columns whose values
    /// the rest are.
    pub terms: usize,
    pub words: usize,
    /// The pack's words that are not its terms: they cost more sets than
    /// there was room for, or are in none of the files they were chosen by.
    pub words_left: usize,
    pub fields: Vec<String>,
    /// The sets of terms it tells apart, and the sets the files hold, summed.
    pub sets: usize,
    pub held: usize,
    /// How many times it was made before it fit, and the time that took.
    pub tries: u32,
    pub seconds: f64,
}

/// How a pack is gathered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackOptions {
    /// The most terms the tally tells apart: none, and no tally, at 0.
    pub tally_terms: usize,
    /// The most bytes the tally may take.
    pub tally_bytes: usize,
    /// Files tallied at once.
    pub threads: usize,
}

impl Default for PackOptions {
    fn default() -> Self {
        PackOptions { tally_terms: TALLY_TERMS, tally_bytes: TALLY_BYTES, threads: std::thread::available_parallelism().map_or(4, |n| n.get()).min(8) }
    }
}

/// A term a pack holds, and what each source holds of it.
struct Kept<'a> {
    term: Vec<u8>,
    rows: u64,
    parts: Vec<Option<&'a Entry>>,
    /// Where the directory's flags of it are, in what the directory lists.
    flags_at: usize,
}

/// The column a term is a value of: a value's term is a zero byte, the
/// column's name, a zero byte and the value, and the term for the values too
/// long to be terms ends in a one byte after the name.
fn column_of(term: &[u8]) -> Option<&[u8]> {
    let rest = term.strip_prefix(&[0])?;
    let end = rest.iter().position(|&byte| byte <= 1)?;
    Some(&rest[..end])
}

/// The tally of `sources` over terms of `kept`, which are in order: its
/// frame, and what it is. Every value of a column of few values is a term
/// of it, when the pack speaks for values at all. Words go in by what they
/// cost, see [`crate::tally::pick`], the ones in the most rows first, up to
/// `options.tally_terms` terms and as many sets as `options.tally_bytes`
/// are reckoned to hold. A tally that comes out too large is made again
/// with fewer sets allowed: first without the minutes, which split every
/// set by the time of its rows.
fn tally_of(sources: &[PackSource], kept: &[Kept], fields: &[String], values_whole: bool, options: &PackOptions) -> Result<Option<(Vec<u8>, TallyMade, Vec<bool>)>> {
    let started = Instant::now();
    let files: Vec<TallyFile> = sources.iter().map(|source| TallyFile { n_rows: source.n_rows, postings: &source.postings }).collect();
    // The columns whose values go in: few values, every one of them held.
    let mut columns: Vec<&String> = Vec::new();
    if values_whole {
        for field in fields {
            let values = kept.iter().filter(|term| column_of(&term.term) == Some(field.as_bytes())).count();
            if values > 0 && values <= TALLY_COLUMN_VALUES {
                columns.push(field);
            }
        }
    }
    // The words, those in the most rows first.
    let mut words: Vec<(u64, usize)> = kept.iter().enumerate().filter(|(_, term)| crate::index::is_word(&term.term)).map(|(i, term)| (term.rows, i)).collect();
    words.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    let candidates: Vec<TallyTerm> = words.iter().map(|(_, i)| TallyTerm { term: &kept[*i].term, parts: kept[*i].parts.clone() }).collect();
    let mut sample: Vec<usize> = (0..TALLY_SAMPLE_FILES).map(|i| i * (files.len() - 1) / (TALLY_SAMPLE_FILES - 1)).collect();
    sample.dedup();
    let mut sets_most = (options.tally_bytes / TALLY_SET_BYTES).saturating_mul(sample.len()) / files.len();
    let mut tries = 0u32;
    loop {
        tries += 1;
        let mut chosen = vec![false; kept.len()];
        for (i, term) in kept.iter().enumerate() {
            if column_of(&term.term).is_some_and(|column| columns.iter().any(|name| name.as_bytes() == column)) {
                chosen[i] = true;
            }
        }
        let values: Vec<TallyTerm> = kept.iter().zip(&chosen).filter(|(_, chosen)| **chosen).map(|(term, _)| TallyTerm { term: &term.term, parts: term.parts.clone() }).collect();
        let picked = crate::tally::pick(&files, &sample, &values, &candidates, sets_most, options.tally_terms.saturating_sub(values.len()))?;
        let n_words = picked.taken.iter().filter(|taken| **taken).count();
        for ((_, i), _) in words.iter().zip(&picked.taken).filter(|(_, taken)| **taken) {
            chosen[*i] = true;
        }
        let terms: Vec<TallyTerm> = kept.iter().zip(&chosen).filter(|(_, chosen)| **chosen).map(|(term, _)| TallyTerm { term: &term.term, parts: term.parts.clone() }).collect();
        if terms.is_empty() {
            return Ok(None);
        }
        let named: Vec<String> = columns.iter().map(|name| name.to_string()).collect();
        let made = crate::tally::build(&files, &terms, named.clone(), options.threads)?;
        let frame = match &made {
            Some(tally) => Some(tally.frame()?),
            None => None,
        };
        let too_large = frame.as_ref().map(|frame| frame.len());
        if let (Some(tally), Some(frame)) = (made, frame) {
            if frame.len() <= options.tally_bytes {
                let made = TallyMade {
                    place: 0..frame.len() as u64,
                    terms: terms.len(),
                    words: n_words,
                    words_left: words.len() - n_words,
                    fields: named,
                    sets: tally.n_sets(),
                    held: tally.files.iter().map(|(_, sets)| sets.len()).sum(),
                    tries,
                    seconds: started.elapsed().as_secs_f64(),
                };
                return Ok(Some((frame, made, chosen)));
            }
        }
        // Too many sets: fewer terms tell fewer apart.
        if let Some(minutes) = columns.iter().position(|name| name.as_str() == index::MINUTE_FIELD) {
            columns.remove(minutes);
        } else if n_words < TALLY_WORDS_LEAST.min(words.len()) || tries == TALLY_TRIES {
            return Ok(None);
        } else {
            // As many fewer as the tally was too large by, and a tenth for
            // what the sampled files do not show: of the sets the words
            // made, which may be fewer than were allowed.
            let part = too_large.map_or(0.5, |len| options.tally_bytes as f64 / len as f64);
            sets_most = (picked.sets.min(sets_most) as f64 * part * 0.9) as usize;
        }
    }
}

fn slice<'a>(stretch: &'a (u64, Bytes), range: &Range<u64>) -> Result<&'a [u8]> {
    let start = range.start.checked_sub(stretch.0).context("pack: a term's bytes lie before what was read of its index")?;
    stretch.1.get(start as usize..(start + (range.end - range.start)) as usize).context("pack: a term's bytes lie past what was read of its index")
}

/// Gather `sources`, which are in the order the pack is to list them.
pub fn build(sources: &[PackSource]) -> Result<Packed> {
    build_with(sources, &PackOptions::default())
}

/// [`build`], with the tally as `options` say.
pub fn build_with(sources: &[PackSource], options: &PackOptions) -> Result<Packed> {
    ensure!(!sources.is_empty(), "a pack is gathered from at least one index");
    let mut kept: Vec<Kept> = Vec::new();
    let fields = sources[0].fields.clone();
    // Values are whole only when every index lists every value of the same
    // columns: then a value a file does not list is in none of its rows.
    let mut values_whole = sources.iter().all(|source| source.values_listed && source.fields == fields);
    let mut out: Vec<u8> = Vec::new();
    out.extend_from_slice(MAGIC);
    out.push(VERSION);
    let mut listed: Vec<u8> = Vec::new();
    let mut previous: Vec<u8> = Vec::new();
    let mut at = vec![0usize; sources.len()];
    let (mut words, mut values, mut with_positions, mut left_out) = (0u64, 0u64, 0u64, 0u64);
    let (mut postings_bytes, mut positions_bytes) = (0u64, 0u64);
    let mut header: Vec<u8> = Vec::new();
    let mut term: Vec<u8> = Vec::new();
    let mut parts: Vec<Option<&Entry>> = Vec::with_capacity(sources.len());
    loop {
        // The least term any source is at.
        let mut least: Option<&[u8]> = None;
        for (source, &i) in sources.iter().zip(&at) {
            if let Some(next) = source.own.get(i) {
                if least.is_none_or(|least| &*next.term < least) {
                    least = Some(&next.term);
                }
            }
        }
        let Some(least) = least else { break };
        term.clear();
        term.extend_from_slice(least);
        parts.clear();
        for (source, i) in sources.iter().zip(&mut at) {
            match source.own.get(*i).filter(|next| *next.term == *term) {
                Some(next) => {
                    parts.push(Some(&next.entry));
                    *i += 1;
                }
                None => parts.push(None),
            }
        }
        let alone = |entry: &&Entry| matches!(entry.place, Place::Own { .. });
        let value = term.first() == Some(&0);
        let held = if value {
            // A value listed with its rows among its block's is one the
            // pack cannot carry, and then it cannot speak for values.
            let all = parts.iter().flatten().all(|entry| alone(entry));
            values_whole &= all;
            all
        } else {
            // Every file stores it on its own; one that is whole and does
            // not list it holds it in no row. The files that are not whole
            // are the ones that say which words these are.
            parts.iter().zip(sources).all(|(part, source)| match part {
                Some(entry) => alone(entry),
                None => source.whole,
            }) && parts.iter().zip(sources).any(|(part, source)| part.is_some() && !source.whole)
        };
        if !held {
            left_out += u64::from(!value);
            continue;
        }
        let positions = !value && parts.iter().flatten().all(|entry| matches!(entry.positions, Some(PositionsPlace::Own { .. })));
        header.clear();
        let (mut rows, mut postings_len, mut positions_len) = (0u64, 0u64, 0u64);
        for part in &parts {
            let Some(entry) = part else {
                header.push(0);
                continue;
            };
            let Place::Own { range, encoding, raw_len, crc } = &entry.place else { unreachable!("a term held has its rows apart") };
            header.push(if positions { HOLDS | POSITIONS } else { HOLDS });
            put_uvarint(&mut header, u64::from(entry.rows));
            header.push(*encoding);
            // What a directory says of postings is the bytes they take as
            // differences; a bitmap's length follows from the rows.
            put_uvarint(&mut header, if *encoding == ROWS { u64::from(*raw_len) } else { 0 });
            put_uvarint(&mut header, range.end - range.start);
            header.extend_from_slice(&crc.to_le_bytes());
            rows += u64::from(entry.rows);
            postings_len += range.end - range.start;
            if positions {
                let Some(PositionsPlace::Own { range, raw_len, crc }) = &entry.positions else { unreachable!("positions held are apart") };
                put_uvarint(&mut header, u64::from(*raw_len));
                put_uvarint(&mut header, range.end - range.start);
                header.extend_from_slice(&crc.to_le_bytes());
                positions_len += range.end - range.start;
            }
        }
        out.extend_from_slice(&header);
        for (source, part) in sources.iter().zip(&parts) {
            if let Some(Entry { place: Place::Own { range, .. }, .. }) = part {
                out.extend_from_slice(slice(&source.postings, range)?);
            }
        }
        if positions {
            for (source, part) in sources.iter().zip(&parts) {
                if let Some(Entry { positions: Some(PositionsPlace::Own { range, .. }), .. }) = part {
                    out.extend_from_slice(slice(&source.positions, range)?);
                }
            }
        }
        let shared = previous.iter().zip(&term).take_while(|(x, y)| x == y).count();
        put_uvarint(&mut listed, shared as u64);
        put_bytes(&mut listed, &term[shared..]);
        put_uvarint(&mut listed, rows);
        put_uvarint(&mut listed, header.len() as u64);
        put_uvarint(&mut listed, postings_len);
        put_uvarint(&mut listed, positions_len);
        let flags_at = listed.len();
        listed.push(if positions { LISTED_POSITIONS } else { 0 });
        previous.clear();
        previous.extend_from_slice(&term);
        if value {
            values += 1;
        } else {
            words += 1;
            with_positions += u64::from(positions);
        }
        postings_bytes += postings_len;
        positions_bytes += positions_len;
        kept.push(Kept { term: term.clone(), rows, parts: parts.clone(), flags_at });
    }

    let mut tally = match options.tally_terms {
        0 => None,
        _ => tally_of(sources, &kept, &fields, values_whole, options)?,
    };
    if let Some((frame, made, chosen)) = &mut tally {
        made.place = out.len() as u64..(out.len() + frame.len()) as u64;
        out.extend_from_slice(frame);
        for (term, _) in kept.iter().zip(chosen.iter()).filter(|(_, chosen)| **chosen) {
            listed[term.flags_at] |= LISTED_TALLIED;
        }
    }
    let tally = tally.map(|(_, made, _)| made);

    let mut dir: Vec<u8> = Vec::new();
    put_uvarint(&mut dir, sources.len() as u64);
    for source in sources {
        put_bytes(&mut dir, source.path.as_bytes());
        put_uvarint(&mut dir, u64::from(source.n_rows));
    }
    put_uvarint(&mut dir, fields.len() as u64);
    for field in &fields {
        put_bytes(&mut dir, field.as_bytes());
    }
    put_uvarint(&mut dir, if values_whole { VALUES_WHOLE } else { 0 });
    put_uvarint(&mut dir, words + values);
    dir.extend_from_slice(&listed);
    put_uvarint(&mut dir, tally.as_ref().map_or(0, |made| made.place.end - made.place.start));
    let stored = zstd::bulk::compress(&dir, 3).context("compress a pack directory")?;
    let dir_offset = out.len() as u64;
    out.extend_from_slice(&stored);
    out.extend_from_slice(&dir_offset.to_le_bytes());
    out.extend_from_slice(&u32::try_from(stored.len()).context("a pack directory too long")?.to_le_bytes());
    out.extend_from_slice(&u32::try_from(dir.len()).context("a pack directory too long")?.to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(&dir).to_le_bytes());
    out.push(VERSION);
    out.extend_from_slice(MAGIC);
    Ok(Packed {
        files: sources.len(),
        rows: sources.iter().map(|source| u64::from(source.n_rows)).sum(),
        words,
        values,
        with_positions,
        left_out,
        values_whole,
        postings_bytes,
        positions_bytes,
        directory_bytes: stored.len() as u64,
        tail: out.len() as u64 - dir_offset,
        tally,
        bytes: out,
    })
}

/// What `index`, the bytes of a whole index file, gives a pack: `None` when
/// it is not of one row group that lists the terms it stores on their own.
pub fn source_of(path: &str, file: &Bytes) -> Result<Option<PackSource>> {
    let (meta, blob) = index::puffin_blob(file)?;
    let offset = meta["offset"].as_u64().context("blob offset")?;
    let Some(opened) = open_blob(path, &meta, blob.len() as u64, |range| Ok(blob.get(range.start as usize..range.end as usize).context("index: a range outside the index")?.to_vec()))? else { return Ok(None) };
    let (source, postings, positions) = opened;
    let stretch = |range: Range<u64>| (range.start, file.slice((offset + range.start) as usize..(offset + range.end) as usize));
    Ok(Some(PackSource { postings: stretch(postings), positions: stretch(positions), ..source }))
}

/// Whether a blob of `length` bytes, as its file's footer tells it, is an
/// index a pack may be gathered from: of a kind that lists the terms it
/// stores on their own, stored as it is, and long enough to end in a
/// trailer.
fn gathered_from(meta: &serde_json::Value, length: u64) -> bool {
    let kind = meta["type"].as_str().unwrap_or_default();
    [SEG3_BLOB_TYPE, SEG4_BLOB_TYPE].contains(&kind) && meta.get("compression-codec").is_none() && length >= TRAILER_LEN as u64
}

/// The trailer of an index blob of `length` bytes, from its last bytes. The
/// directory it tells of lies within the index and ends where the trailer
/// begins, or the trailer is refused: so nothing read by it is outside the
/// index, nor more than the directory.
/// Bytes that are no trailer are refused by the file's name as well.
fn trailer_of(path: &str, end: &[u8], length: u64) -> Result<Trailer> {
    let trailer = Trailer::parse(end).with_context(|| format!("the trailer of the index of {path}"))?;
    ensure!(trailer.directory_within(length).is_ok(), "the index directory of {path} does not end where its trailer begins");
    Ok(trailer)
}

/// The directory of an index blob of `length` bytes, read through `read`
/// (ranges within the blob), as the start of a [`PackSource`]: its stretches
/// are returned beside it, still to be read.
fn open_blob(path: &str, meta: &serde_json::Value, length: u64, read: impl Fn(Range<u64>) -> Result<Vec<u8>>) -> Result<Option<(PackSource, Range<u64>, Range<u64>)>> {
    if !gathered_from(meta, length) {
        return Ok(None);
    }
    let trailer = trailer_of(path, &read(length - TRAILER_LEN as u64..length)?, length)?;
    let directory = Directory::parse(&read(trailer.directory())?, &trailer).with_context(|| format!("the index directory of {path}"))?;
    let [group] = directory.groups.as_slice() else { return Ok(None) };
    let Some(own) = group.own.clone() else { return Ok(None) };
    // What is stored on its own lies in the order of the terms, postings in
    // one stretch and positions in another.
    let (mut postings, mut positions): (Option<Range<u64>>, Option<Range<u64>>) = (None, None);
    let cover = |stretch: &mut Option<Range<u64>>, range: &Range<u64>| {
        *stretch = Some(match stretch.take() {
            Some(so_far) => so_far.start.min(range.start)..so_far.end.max(range.end),
            None => range.clone(),
        })
    };
    for listed in &own {
        if let Place::Own { range, .. } = &listed.entry.place {
            cover(&mut postings, range);
        }
        if let Some(PositionsPlace::Own { range, .. }) = &listed.entry.positions {
            cover(&mut positions, range);
        }
    }
    let fields = meta["properties"][index::FIELDS_PROPERTY].as_str().unwrap_or_default().split(',').filter(|name| !name.is_empty()).map(str::to_string).collect();
    let source = PackSource {
        path: path.to_string(),
        n_rows: directory.n_rows,
        fields,
        values_listed: directory.values_listed,
        own,
        whole: false,
        postings: (0, Bytes::new()),
        positions: (0, Bytes::new()),
    };
    Ok(Some((source, postings.unwrap_or(0..0), positions.unwrap_or(0..0))))
}

/// The words every one of `sources` stores on its own, in order.
pub fn common_words(sources: &[&PackSource]) -> Vec<Box<[u8]>> {
    let Some((first, rest)) = sources.split_first() else { return Vec::new() };
    let alone = |listed: &OwnTerm| crate::index::is_word(&listed.term) && matches!(listed.entry.place, Place::Own { .. });
    first
        .own
        .iter()
        .filter(|listed| alone(listed))
        .filter(|listed| rest.iter().all(|source| source.own.binary_search_by(|other| other.term.cmp(&listed.term)).is_ok_and(|at| alone(&source.own[at]))))
        .map(|listed| listed.term.clone())
        .collect()
}

/// The sections of one dictionary block, decompressed.
struct Opened {
    dict: Vec<u8>,
    postings: Vec<u8>,
    positions: Vec<u8>,
}

fn opened<'a>(blocks: &'a mut HashMap<usize, Opened>, blob: &[u8], group: &Group, at: usize) -> Result<&'a Opened> {
    if !blocks.contains_key(&at) {
        let block = &group.blocks[at];
        let section = |span: &Span| span.open(blob.get(span.range().start as usize..span.range().end as usize).context("index: a section outside the index")?);
        blocks.insert(at, Opened { dict: section(&block.dict)?, postings: section(&block.postings)?, positions: section(&block.positions)? });
    }
    Ok(&blocks[&at])
}

/// What a pack takes from `file`, the bytes of the whole index file of a
/// data file of few rows, for `words`: in order, the words every other
/// source stores on its own. What this index stores on its own goes as it
/// is. A word of `words` it holds among the postings of a block is brought
/// out and framed as if it were stored on its own, its positions too, and a
/// word it holds in no row is not listed: so the source is whole. `None` as
/// for [`source_of`].
pub fn source_whole(path: &str, file: &Bytes, words: &[Box<[u8]>]) -> Result<Option<PackSource>> {
    let (meta, blob) = index::puffin_blob(file)?;
    let within = |range: &Range<u64>| blob.get(range.start as usize..range.end as usize).context("index: a range outside the index");
    let Some((source, _, _)) = open_blob(path, &meta, blob.len() as u64, |range| Ok(within(&range)?.to_vec()))? else { return Ok(None) };
    let trailer = Trailer::parse(&blob[blob.len() - TRAILER_LEN..])?;
    let directory = Directory::parse(within(&trailer.directory())?, &trailer).with_context(|| format!("the index directory of {path}"))?;
    let [group] = directory.groups.as_slice() else { return Ok(None) };
    let mut blocks: HashMap<usize, Opened> = HashMap::new();
    let (mut postings, mut positions): (Vec<u8>, Vec<u8>) = (Vec::new(), Vec::new());
    let frame = |out: &mut Vec<u8>, raw: &[u8]| -> Result<(Range<u64>, u32, u32)> {
        let at = out.len() as u64;
        out.extend_from_slice(&zstd::bulk::compress(raw, 3).context("compress what a term holds")?);
        Ok((at..out.len() as u64, u32::try_from(raw.len()).context("a term holds too much")?, crc32fast::hash(raw)))
    };
    let mut own: Vec<OwnTerm> = Vec::with_capacity(source.own.len() + words.len());
    let (mut i, mut j) = (0usize, 0usize);
    loop {
        // The next term, of what the index lists and the words asked for.
        let (term, listed): (Box<[u8]>, Option<Entry>) = match (source.own.get(i), words.get(j)) {
            (None, None) => break,
            (Some(listed), Some(word)) if listed.term == *word => {
                (i, j) = (i + 1, j + 1);
                (listed.term.clone(), Some(listed.entry.clone()))
            }
            (Some(listed), word) if word.is_none_or(|word| listed.term < *word) => {
                i += 1;
                (listed.term.clone(), Some(listed.entry.clone()))
            }
            (_, Some(word)) => {
                j += 1;
                (word.clone(), None)
            }
            (Some(_), None) => unreachable!("a listed term with no word left comes before it"),
        };
        let block = group.block_for(&term);
        let entry = match listed {
            Some(entry) => entry,
            // A word it does not list is in its block's dictionary, or in
            // no row.
            None => {
                let Some(at) = block else { continue };
                let Some(entry) = crate::seg2::find(&opened(&mut blocks, blob, group, at)?.dict, directory.version, group, &group.blocks[at], &term)? else { continue };
                entry
            }
        };
        let place = match &entry.place {
            Place::Own { range, encoding, raw_len, crc } => {
                let at = postings.len() as u64;
                postings.extend_from_slice(within(range)?);
                Place::Own { range: at..postings.len() as u64, encoding: *encoding, raw_len: *raw_len, crc: *crc }
            }
            Place::Shared(range) => {
                let shared = &opened(&mut blocks, blob, group, block.context("index: a term before every block")?)?.postings;
                let (range, raw_len, crc) = frame(&mut postings, shared.get(range.clone()).context("index: postings outside their block")?)?;
                Place::Own { range, encoding: ROWS, raw_len, crc }
            }
        };
        let its_positions = match &entry.positions {
            None => None,
            Some(PositionsPlace::Own { range, raw_len, crc }) => {
                let at = positions.len() as u64;
                positions.extend_from_slice(within(range)?);
                Some(PositionsPlace::Own { range: at..positions.len() as u64, raw_len: *raw_len, crc: *crc })
            }
            Some(PositionsPlace::Shared(range)) => {
                let shared = &opened(&mut blocks, blob, group, block.context("index: a term before every block")?)?.positions;
                let (range, raw_len, crc) = frame(&mut positions, shared.get(range.clone()).context("index: positions outside their block")?)?;
                Some(PositionsPlace::Own { range, raw_len, crc })
            }
        };
        own.push(OwnTerm { term, entry: Entry { rows: entry.rows, place, positions: its_positions } });
    }
    Ok(Some(PackSource { own, whole: true, postings: (0, Bytes::from(postings)), positions: (0, Bytes::from(positions)), ..source }))
}

/// The most of an index file read to find its directory, before the
/// directory's size is known: of a file of more than 128 times as much, its
/// last part in 128.
const TAIL_BYTES: u64 = 1 << 20;

/// Read the whole of the index file `file` from the store, and take from it
/// what a pack takes of a file of few rows: see [`source_whole`].
async fn fetch_whole(store: &Store, file: &IndexFile, words: &[Box<[u8]>]) -> Result<Option<PackSource>> {
    let relative = file.path.strip_prefix(store.url.trim_end_matches('/')).map(|r| r.trim_start_matches('/')).with_context(|| format!("{} is outside the table location", file.path))?;
    let bytes = store.store.get(&store.key(relative)).await.with_context(|| format!("read {relative}"))?.bytes().await.with_context(|| format!("read {relative}"))?;
    source_whole(relative, &bytes, words)
}

/// How much of the end of an index file of `size` bytes is read first: a
/// megabyte, and of a file of more than 128 of them its last part in 128.
/// Of a shorter file that is all of it.
fn first_read(size: u64) -> u64 {
    TAIL_BYTES.max(size / 128)
}

/// Read from the store what a pack takes of the index file `file`.
async fn fetch_source(store: &Store, file: &IndexFile) -> Result<Option<PackSource>> {
    fetch_source_from(store, file, first_read(file.size)).await
}

/// [`fetch_source`], with the file's last `tail` bytes read first.
///
/// The end of the file holds its footer, and before that the end of the
/// index: its trailer, and before the trailer its directory. Of most files
/// what is read first holds the whole directory. Where the directory begins
/// before it, the part that is missing is read in one more request, that
/// part and no more, and the file is gathered from like any other. A
/// directory can outgrow a megabyte before its file outgrows 128 of them:
/// index files of six million rows, 110 MB and 115 MB, have ended in
/// directories of 1.2 MB and 1.3 MB.
///
/// Whatever is asked of the store lies within the file as the table sizes
/// it. What the footer says of where the index is, and the trailer of where
/// the directory is, is held to that before anything is read by it; and
/// what the directory lists as stored on its own it has held to the index
/// as it was read.
async fn fetch_source_from(store: &Store, file: &IndexFile, tail: u64) -> Result<Option<PackSource>> {
    let relative = file.path.strip_prefix(store.url.trim_end_matches('/')).map(|r| r.trim_start_matches('/')).with_context(|| format!("{} is outside the table location", file.path))?;
    let key = store.key(relative);
    let size = file.size;
    let tail_start = size.saturating_sub(tail);
    let tail = store.store.get_range(&key, tail_start..size).await.with_context(|| format!("read the end of {relative}"))?;
    let n = tail.len();
    ensure!(n >= 16 && &tail[n - 4..] == b"PFA1", "{relative} is not a Puffin file");
    let footer_len = u32::from_le_bytes(tail[n - 12..n - 8].try_into().expect("four bytes")) as usize;
    // Not read for, and refused by name: a footer longer than what was
    // read. A footer is an entry for each blob of its file, three at the
    // most (the index, and the buckets and the table of its keys), and
    // with the index's the names of the columns indexed: 408 bytes, the
    // magic and the lengths around it counted, where an index of five
    // columns is the one blob. What is read first is a megabyte, or all
    // of a shorter file. A writer that came to put two thousand times as
    // much into a footer would have to read for it here.
    let footer_start = (n - 12).checked_sub(footer_len).with_context(|| format!("the footer of {relative} is longer than what was read"))?;
    let footer: serde_json::Value = serde_json::from_slice(&tail[footer_start..n - 12]).with_context(|| format!("the footer of {relative}"))?;
    let meta = footer["blobs"].get(0).with_context(|| format!("{relative} is a Puffin file without a blob"))?.clone();
    let offset = meta["offset"].as_u64().with_context(|| format!("the footer of {relative} gives its index no offset"))?;
    let length = meta["length"].as_u64().with_context(|| format!("the footer of {relative} gives its index no length"))?;
    let index_end = offset.checked_add(length).filter(|&end| end <= size).with_context(|| format!("the index of {relative} is outside its file"))?;
    if !gathered_from(&meta, length) {
        return Ok(None);
    }
    // Not read for, and refused by name: an index whose trailer is not in
    // what was read. Between an index and the footer lies at the most the
    // table of its keys (`index::puffin_index_file`): a length for each
    // bucket, of one byte to five, and of three at the most for a bucket
    // of less than 2 MiB. How many buckets there are is cut from what the
    // writer expects them to hold and not from what they come to
    // (`keys::bucket_bits_for`): four bytes a key and three and a half a
    // row listed, in buckets of 16 KB, and of those the next power of two.
    // A key takes two bytes at the least and a row listed one, so that the
    // buckets can come to a part in 3.5 of what was expected, and there
    // can be seven of them for each 16 KB they hold. That is 21 bytes of
    // table for each 16 KB of buckets at the most, and more than a writer
    // can make: seven buckets that hold 16 KB between them do not all have
    // a length of three bytes, and their lengths come to 15 bytes or so
    // where they are longest. At 21 it is a part in 780, where what is
    // read first is a part in 128 of the whole file and a megabyte at the
    // least: a table of more than a megabyte lies behind buckets of 780 MB
    // or more, in a file whose first read is 6 MB or more. A writer that
    // came to make that table six times as long for its buckets would have
    // to read for the trailer here, as a reader does.
    let trailer_start = index_end - TRAILER_LEN as u64;
    let trailer = trailer_start.checked_sub(tail_start).and_then(|at| tail.get(at as usize..at as usize + TRAILER_LEN)).with_context(|| format!("the end of the index of {relative} is not in what was read"))?;
    let directory_start = offset + trailer_of(relative, trailer, length)?.dir_offset;
    // What is held of the file to read the end of the index from: where it
    // begins in the file, and its bytes.
    let held = if directory_start < tail_start {
        // The directory begins before what was read: the part of it that is
        // missing is read, and put before the rest. Nothing bounds this
        // read but the file's size: a trailer that is damaged can ask for
        // nearly all of the index before the directory's own checksum
        // refuses it. That can be far more than is read of a file that is
        // read whole, which is 64 MiB at the most (`WHOLE_BYTES`): an index
        // of more always comes this road, and while the two parts are put
        // together below their bytes are held twice. What comes back is
        // as long as was asked, or the bytes after it would not lie where
        // they are taken to.
        let head = store.store.get_range(&key, directory_start..tail_start).await.with_context(|| format!("read the index directory of {relative}"))?;
        ensure!(head.len() as u64 == tail_start - directory_start, "{relative} gave {} bytes of the {} asked for of its index directory", head.len(), tail_start - directory_start);
        let mut joined = Vec::with_capacity(head.len() + n);
        joined.extend_from_slice(&head);
        joined.extend_from_slice(&tail);
        (directory_start, Bytes::from(joined))
    } else {
        (tail_start, tail)
    };
    // What is asked for here is the trailer and the directory it tells of.
    // Both refusals below are guards and are not reached: what is held
    // begins at the directory's first byte or before it, and it holds the
    // index's last byte, the trailer having been taken from it.
    let read = |range: Range<u64>| -> Result<Vec<u8>> {
        let start = (offset + range.start).checked_sub(held.0).with_context(|| format!("the index of {relative} begins before what was read"))?;
        Ok(held.1.get(start as usize..(start + (range.end - range.start)) as usize).with_context(|| format!("the index of {relative} ends past what was read"))?.to_vec())
    };
    let Some((source, postings, positions)) = open_blob(relative, &meta, length, read)? else { return Ok(None) };
    let get = |range: Range<u64>| {
        let (store, key) = (store.clone(), key.clone());
        async move {
            if range.is_empty() {
                return Ok((range.start, Bytes::new()));
            }
            let bytes = store.store.get_range(&key, offset + range.start..offset + range.end).await.with_context(|| format!("read what {key} stores on its own"))?;
            Ok::<_, anyhow::Error>((range.start, bytes))
        }
    };
    let (postings, positions) = tokio::try_join!(get(postings), get(positions))?;
    Ok(Some(PackSource { postings, positions, ..source }))
}

#[derive(clap::Args, Debug, Clone)]
pub struct PackArgs {
    /// The table: file:///dir, s3://bucket/prefix or gs://bucket/prefix.
    #[arg(long)]
    pub table: SinkSpec,
    #[arg(long, default_value = "us-west-2")]
    pub region: String,
    #[arg(long, default_value = "otel")]
    pub shape: Shape,
    #[arg(long, default_value = "none")]
    pub partition: Partition,
    /// Files of fewer rows than this are not gathered from, and are asked
    /// themselves. Unless told otherwise every file is gathered from: a
    /// count answered from the pack's tally takes one round of requests
    /// only when the pack speaks for every file, and two as soon as one
    /// file has to be asked itself. For a table being written to, a number
    /// above the size of a newly written file leaves out the files that are
    /// about to be merged away.
    #[arg(long, default_value_t = 0)]
    pub min_rows: u64,
    /// With fewer files than this to gather from, gather no pack and name
    /// none: a reader asks so few files themselves and would never read it.
    #[arg(long, default_value_t = FILES_LEAST)]
    pub min_files: usize,
    /// Index files being read at once.
    #[arg(long, default_value_t = 8)]
    pub fetches: usize,
    /// The most terms the pack's tally tells apart: the values of the
    /// columns of few values, and the words in the most rows. 0 for a pack
    /// without a tally.
    #[arg(long, default_value_t = TALLY_TERMS)]
    pub tally_terms: usize,
    /// The most bytes the tally may take: one that comes out larger is made
    /// again with fewer terms.
    #[arg(long, default_value_t = TALLY_BYTES)]
    pub tally_bytes: usize,
    /// Take the table's packs out of its metadata and gather none.
    #[arg(long)]
    pub remove: bool,
}

pub fn run_pack(args: PackArgs) -> Result<()> {
    let Some(store) = Store::open(&args.table, &args.region)? else { bail!("give the table's location, not null") };
    let report = tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(pack_command(store, &args))?;
    println!("{report}");
    Ok(())
}

/// What `siglake pack` runs: [`pack_table`] and then, whether that failed
/// or not, the waits a program owes before it ends
/// ([`crate::sink::settling`]): for the names its commit writes again, and
/// for an upload of its pack that failed and whose giving up it did not
/// wait out.
pub(crate) async fn pack_command(store: Store, args: &PackArgs) -> Result<serde_json::Value> {
    crate::sink::settling(pack_table(store, args)).await
}

/// Gather a pack from the index of every file of the table that has
/// `min_rows` rows or more, store it, and name it as the table's one pack.
/// Returns what was done, as a line of JSON.
pub async fn pack_table(store: Store, args: &PackArgs) -> Result<serde_json::Value> {
    let started = Instant::now();
    let options = TableOptions { shape: args.shape, partition: args.partition, ..Default::default() };
    let Some(mut table) = Table::open(store.clone(), options).await? else { bail!("there is no table at {}", store.url) };
    if args.remove {
        let outcome = table.set_term_packs(&[]).await?;
        return Ok(json!({"table": store.url, "version": table.version(), "removed": outcome.is_some()}));
    }
    let files: Vec<LiveFile> = table.list_files().await?.iter().flat_map(|files| files.iter().cloned()).collect();
    let chosen: Vec<(u64, IndexFile)> = files.iter().filter(|file| file.rows >= args.min_rows).filter_map(|file| file.index.clone().map(|index| (file.rows, index))).collect();
    ensure!(!chosen.is_empty(), "no file of {} has {} rows or more and an index", store.url, args.min_rows);
    let index_bytes: u64 = chosen.iter().map(|(_, index)| index.size).sum();
    if chosen.len() < args.min_files {
        // No reader would go to a pack of so few files. One named earlier,
        // when the table had more, is no more use: name none.
        let outcome = table.set_term_packs(&[]).await?;
        return Ok(json!({
            "table": store.url,
            "version": table.version(),
            "pack": null,
            "pack_bytes": 0,
            "files": chosen.len(),
            "table_files": files.len(),
            "index_bytes": index_bytes,
            "least_files": args.min_files,
            "removed": outcome.is_some(),
            "seconds": (started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
        }));
    }
    // The files of many rows say which words the pack holds; a file of few
    // is read whole afterwards, for those words.
    let few = |(rows, index): &(u64, IndexFile)| *rows < SAY_ROWS && index.size <= WHOLE_BYTES;
    let some_many = chosen.iter().any(|file| !few(file));
    let fetched: Vec<Option<PackSource>> = stream::iter(chosen.iter().map(|file| {
        let (store, later) = (&store, some_many && few(file));
        async move {
            match later {
                true => Ok(None),
                false => fetch_source(store, &file.1).await,
            }
        }
    }))
    .buffered(args.fetches.max(1))
    .try_collect()
    .await?;
    let words = common_words(&fetched.iter().flatten().collect::<Vec<_>>());
    let brought: Vec<Option<PackSource>> = stream::iter(chosen.iter().map(|file| {
        let (store, words, now) = (&store, &words, some_many && few(file));
        async move {
            match now {
                true => fetch_whole(store, &file.1, words).await,
                false => Ok(None),
            }
        }
    }))
    .buffered(args.fetches.max(1))
    .try_collect()
    .await?;
    let fetch_seconds = started.elapsed().as_secs_f64();
    let files_whole = brought.iter().flatten().count();
    let sources: Vec<PackSource> = fetched.into_iter().zip(brought).filter_map(|(many, few)| many.or(few)).collect();
    ensure!(!sources.is_empty(), "no index of {} lists the terms it stores on their own", store.url);
    let read_bytes: u64 = sources.iter().map(|source| (source.postings.1.len() + source.positions.1.len()) as u64).sum();
    let t = Instant::now();
    let options = PackOptions { tally_terms: args.tally_terms, tally_bytes: args.tally_bytes, ..Default::default() };
    let packed = tokio::task::spawn_blocking(move || build_with(&sources, &options)).await.context("the gathering stopped")??;
    let build_seconds = t.elapsed().as_secs_f64();
    let t = Instant::now();
    let path = format!("index/pack-{}.ktp", uuid::Uuid::now_v7().simple());
    let size = packed.bytes.len() as u64;
    let (files_in, rows, words, values, with_positions, left_out, values_whole) = (packed.files, packed.rows, packed.words, packed.values, packed.with_positions, packed.left_out, packed.values_whole);
    let (postings_bytes, positions_bytes, directory_bytes) = (packed.postings_bytes, packed.positions_bytes, packed.directory_bytes);
    let (tail, tally) = (packed.tail, packed.tally.clone());
    put_multipart(&store, &store.key(&path), Bytes::from(packed.bytes), 16 << 20, 8).await.with_context(|| format!("store {path}"))?;
    let store_seconds = t.elapsed().as_secs_f64();
    let named = PackRef { path: path.clone(), size, tail, tally: tally.as_ref().map(|made| (made.place.start, made.place.end - made.place.start)), least: args.min_rows };
    let outcome = table.set_term_packs(&[named]).await?;
    let round = |seconds: f64| (seconds * 1000.0).round() / 1000.0;
    Ok(json!({
        "table": store.url,
        "version": table.version(),
        "pack": path,
        "pack_bytes": size,
        "index_bytes": index_bytes,
        "files": files_in,
        "files_whole": files_whole,
        "table_files": files.len(),
        "rows": rows,
        "words": words,
        "words_with_positions": with_positions,
        "words_left_out": left_out,
        "values": values,
        "values_whole": values_whole,
        "postings_bytes": postings_bytes,
        "positions_bytes": positions_bytes,
        "directory_bytes": directory_bytes,
        "tail_bytes": tail,
        "tally": tally.map(|made| json!({
            "bytes": made.place.end - made.place.start,
            "terms": made.terms,
            "words": made.words,
            "columns": made.fields,
            "sets": made.sets,
            "sets_held": made.held,
            "words_left": made.words_left,
            "tries": made.tries,
            "seconds": round(made.seconds),
        })),
        "read_bytes": read_bytes,
        "fetch_seconds": round(fetch_seconds),
        "build_seconds": round(build_seconds),
        "store_seconds": round(store_seconds),
        "commit_conflicts": outcome.map_or(0, |outcome| outcome.conflicts),
        "seconds": round(started.elapsed().as_secs_f64()),
    }))
}

#[cfg(test)]
mod tests {
    use arrow::array::RecordBatch;

    use super::*;
    use crate::batch::LogBatchBuilder;
    use crate::index::{IndexSet, Scratch};
    use crate::parquet_out::sort_by_time;
    use crate::tally::Tally;

    /// Rows whose words are common, rare, or in one file only, from two
    /// services and two severities.
    fn batch(first: usize, rows: usize, only: &str) -> RecordBatch {
        let mut b = LogBatchBuilder::new();
        for i in first..first + rows {
            b.push_timestamp(1_700_000_000_000_000_000 + i as i64 * 1_000_000);
            b.observed_ns.push(0);
            b.trace_id.push(&[(i % 250) as u8 + 1; 16]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(if i % 9 == 0 { b"ERROR" } else { b"INFO" });
            b.sev_num.push(if i % 9 == 0 { 17 } else { 9 });
            b.service.push(format!("svc-{}", i % 3).as_bytes());
            let rare = if i % 997 == 0 { " seldom" } else { "" };
            let here = if i % 2 == 0 { only } else { "" };
            b.body.push(format!("request {i:06} failed to place order {} {here}{rare}", i % 7).as_bytes());
            b.res_schema_url.push(b"");
            b.res_attrs.keys().push(b"host.name");
            b.res_attrs.values().push(b"h");
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(if i % 4 == 0 { b"a".as_slice() } else { b"b".as_slice() });
            b.scope_version.push(b"");
            b.scope_attrs.end_row();
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        sort_by_time(&b.finish().0).unwrap()
    }

    fn index_of(batch: &RecordBatch) -> Bytes {
        let set: IndexSet = "seg3,positions,fields,minutes".parse().unwrap();
        Bytes::from(index::build(batch, Shape::Otel, &set, 1 << 20, &mut Scratch::default()).unwrap().sidecar.expect("an index file"))
    }

    /// The rows of an entry, through the bytes of `held` its place names.
    fn rows_of(entry: &Entry, n_rows: u32, held: &[u8]) -> Vec<u32> {
        let Place::Own { range, .. } = &entry.place else { panic!("rows apart") };
        let group = crate::seg2::Group { first_row: 0, n_rows, blocks: Vec::new(), own: None, last_term: None };
        let mut rows = Vec::new();
        entry.for_each_row(&group, &held[range.start as usize..range.end as usize], |row| rows.push(row)).unwrap();
        rows
    }

    #[test]
    fn a_pack_holds_what_the_indexes_hold_of_their_common_terms() {
        let batches = [batch(0, 6000, "alpha"), batch(6000, 5000, "beta"), batch(11000, 7000, "alpha")];
        let files: Vec<Bytes> = batches.iter().map(index_of).collect();
        let sources: Vec<PackSource> = files.iter().enumerate().map(|(i, file)| source_of(&format!("index/{i}.puffin"), file).unwrap().expect("an index that lists its terms")).collect();
        assert!(sources.iter().all(|source| source.values_listed));
        let packed = build(&sources).unwrap();
        let pack = packed.bytes.as_slice();
        let trailer = PackTrailer::parse(pack).unwrap();
        let directory = PackDirectory::parse(&pack[trailer.directory().start as usize..trailer.directory().end as usize], &trailer).unwrap();
        assert_eq!(directory.files.iter().map(|f| (f.path.as_str(), f.n_rows)).collect::<Vec<_>>(), [("index/0.puffin", 6000), ("index/1.puffin", 5000), ("index/2.puffin", 7000)]);
        assert!(directory.values_whole && packed.values_whole);
        assert_eq!(directory.terms.len() as u64, packed.words + packed.values);

        // A word of every row is there with its positions; one in a file or
        // two only, and one too rare to be stored on its own, are not.
        for word in ["failed", "order", "to", "request"] {
            assert!(directory.term(word.as_bytes()).is_some_and(|term| term.positions), "{word}");
        }
        for word in ["alpha", "beta", "seldom", "nowhere"] {
            assert!(directory.term(word.as_bytes()).is_none(), "{word}");
        }
        assert!(packed.left_out >= 2);

        // Every term of the pack, in every file: the rows its own index gives.
        for term in &directory.terms {
            let header = &pack[term.header().start as usize..term.header().end as usize];
            let entries = directory.entries(term, header, true).unwrap();
            let mut total = 0u64;
            for ((entry, source), file) in entries.iter().zip(&sources).zip(&directory.files) {
                let own = source.own.iter().find(|listed| listed.term == term.term);
                assert_eq!(entry.is_some(), own.is_some(), "{:?}", term.term);
                let (Some(entry), Some(own)) = (entry, own) else { continue };
                assert_eq!(entry.rows, own.entry.rows);
                total += u64::from(entry.rows);
                let Place::Own { range, .. } = &own.entry.place else { panic!("rows apart") };
                let theirs = {
                    let stretch = &source.postings;
                    let group = crate::seg2::Group { first_row: 0, n_rows: file.n_rows, blocks: Vec::new(), own: None, last_term: None };
                    let mut rows = Vec::new();
                    own.entry.for_each_row(&group, slice(stretch, range).unwrap(), |row| rows.push(row)).unwrap();
                    rows
                };
                assert_eq!(rows_of(entry, file.n_rows, pack), theirs, "{:?}", term.term);
                assert_eq!(theirs.len() as u32, entry.rows);
                // Positions: the same bytes, where the pack has them.
                match (&entry.positions, &own.entry.positions) {
                    (Some(PositionsPlace::Own { range, raw_len, crc }), Some(PositionsPlace::Own { range: from, raw_len: their_len, crc: their_crc })) => {
                        assert!(term.positions);
                        assert_eq!((raw_len, crc), (their_len, their_crc));
                        assert_eq!(&pack[range.start as usize..range.end as usize], slice(&source.positions, from).unwrap());
                    }
                    (Some(PositionsPlace::Shared(none)), _) => assert!(!term.positions && none.is_empty()),
                    other => panic!("{other:?}"),
                }
            }
            assert_eq!(total, term.rows, "{:?}", term.term);
        }

        // Values: every service, severity and scope any file holds, with the
        // rows of each. A value is a term that begins with a zero byte.
        assert_eq!(directory.with_prefix(&[0]).len() as u64, packed.values);
        assert_eq!(directory.with_prefix(b"fail").iter().map(|term| &*term.term).collect::<Vec<_>>(), [b"failed"]);
        assert!(directory.with_prefix(b"zzz").is_empty());
        assert!(packed.values >= 3 + 2 + 2);
        // Without positions asked for, none are given.
        let failed = directory.term(b"failed").unwrap();
        let entries = directory.entries(failed, &pack[failed.header().start as usize..failed.header().end as usize], false).unwrap();
        assert!(entries.iter().flatten().all(|entry| entry.positions == Some(PositionsPlace::Shared(0..0))));
        assert_eq!(failed.rows, 18000);
    }

    /// A term pack read back damaged: its trailer, its directory, what the
    /// files hold of each term, the rows and the positions, and its tally.
    /// Cut short it is refused. With a bit changed it is refused, or read
    /// as it was where the bit says nothing: every part is checked against
    /// a checksum of what it holds. It is never read as other terms, other
    /// rows or other positions, and never with a panic.
    #[test]
    fn a_term_pack_cut_short_or_changed_is_refused_or_read_as_it_was() {
        let batches = [batch(0, 2000, "alpha"), batch(2000, 1500, "beta"), batch(3500, 2500, "alpha")];
        let files: Vec<Bytes> = batches.iter().map(index_of).collect();
        let sources: Vec<PackSource> = files.iter().enumerate().map(|(i, file)| source_of(&format!("index/{i}.puffin"), file).unwrap().expect("an index that lists its terms")).collect();
        let pack = build(&sources).unwrap().bytes;
        // Of each term, what each file holds: how many rows it says, the
        // rows, and the positions as they are stored.
        type Read = (Vec<(Vec<u8>, Vec<Option<(u32, Vec<u32>, Vec<u8>)>>)>, Option<crate::tally::Tally>);
        let read = |pack: &[u8]| -> Result<Read> {
            let part = |range: &Range<u64>| pack.get(range.start as usize..range.end as usize).context("a part of the pack lies outside it");
            let trailer = PackTrailer::parse(pack)?;
            let directory = PackDirectory::parse(part(&trailer.directory())?, &trailer)?;
            let mut terms = Vec::new();
            for term in &directory.terms {
                let mut of_files = Vec::new();
                for (entry, file) in directory.entries(term, part(&term.header())?, true)?.iter().zip(&directory.files) {
                    of_files.push(match entry {
                        Some(entry) => {
                            let Place::Own { range, .. } = &entry.place else { bail!("rows apart") };
                            let group = crate::seg2::Group { first_row: 0, n_rows: file.n_rows, blocks: Vec::new(), own: None, last_term: None };
                            let mut rows = Vec::new();
                            entry.for_each_row(&group, part(range)?, |row| rows.push(row))?;
                            let positions = match &entry.positions {
                                Some(place @ PositionsPlace::Own { range, .. }) => place.open(part(range)?)?.into_owned(),
                                _ => Vec::new(),
                            };
                            Some((entry.rows, rows, positions))
                        }
                        None => None,
                    });
                }
                terms.push((term.term.to_vec(), of_files));
            }
            let tally = match &directory.tally {
                Some(range) => Some(crate::tally::Tally::parse(part(range)?)?),
                None => None,
            };
            Ok((terms, tally))
        };
        let written = read(&pack).unwrap();
        assert!(written.0.len() > 8 && written.1.is_some(), "{} terms", written.0.len());
        // The trailer, where the directory begins, and what the files hold
        // of the first terms, which is where each term's rows and positions
        // are placed and counted: every byte of each.
        let trailer = PackTrailer::parse(&pack).unwrap();
        let directory = PackDirectory::parse(&pack[trailer.directory().start as usize..trailer.directory().end as usize], &trailer).unwrap();
        let mut named: Vec<usize> = (pack.len() - PACK_TRAILER_LEN..pack.len()).chain([trailer.dir_offset as usize]).collect();
        named.extend(directory.terms.iter().take(4).flat_map(|term| term.header().start as usize..term.header().end as usize));
        let damaged = crate::damaged::damaged(&pack, &named, 20, read);
        assert!(damaged.refused > 1_000 && damaged.cut_and_read.is_empty() && damaged.changed_and_other.is_empty() && damaged.stopped.is_empty(), "{}", damaged.said());
    }

    /// `whole` with each of its first and last bytes made another number, up
    /// to the largest there is, and what follows left as it is.
    fn lying(whole: &[u8]) -> impl Iterator<Item = (usize, Vec<u8>)> + '_ {
        const NUMBERS: [&[u8]; 6] = [&[0xff], &[0x80, 0x80, 0x40], &[0xff, 0xff, 0xff, 0x1f], &[0xff, 0xff, 0xff, 0xff, 0x0f], &[0xff, 0xff, 0xff, 0xff, 0xff, 0x7f], &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f]];
        let ends = 400.min(whole.len());
        let places = (0..ends).chain((whole.len() - ends).max(ends)..whole.len());
        places.flat_map(move |at| NUMBERS.iter().map(move |number| (at, [&whole[..at], number, &whole[at + 1..]].concat())))
    }

    /// What is stored says how much is to come in many places, and room is
    /// made by it. Each number of an index's directory, of its keys, of a
    /// pack's directory and of its tally is made another here, with the
    /// checksum of the whole made to match, so that what reads it meets the
    /// number and not the sum: it may be refused or read, and asks for no
    /// more room than what is there can fill.
    #[test]
    fn no_number_in_an_index_or_a_pack_has_its_reader_ask_for_more_than_there_is() {
        use crate::seg2::Held;
        use crate::wal::tests::largest;
        let batches = [batch(0, 6000, "alpha"), batch(6000, 5000, "beta")];
        let files: Vec<Bytes> = batches.iter().map(index_of).collect();
        let sources: Vec<PackSource> = files.iter().enumerate().map(|(i, file)| source_of(&format!("index/{i}.puffin"), file).unwrap().unwrap()).collect();
        let packed = build(&sources).unwrap();
        let pack = packed.bytes.as_slice();
        let within = |range: Range<u64>| &pack[range.start as usize..range.end as usize];
        let (_, index) = index::puffin_blob(&files[0]).unwrap();
        let mut keys = crate::keys::KeysBuilder::with_capacity(0);
        for id in 0..5000u32 {
            keys.push(u64::from(id), &id.to_le_bytes());
        }
        let keys = keys.finish(5000).unwrap().table;

        let trailer = Trailer::parse(index).unwrap();
        let directory = index[trailer.directory().start as usize..trailer.directory().end as usize].to_vec();
        let first = crate::seg2::first_level_len(&directory).expect("a first level");
        let level = directory[directory.len() - first..].to_vec();
        let pack_trailer = PackTrailer::parse(pack).unwrap();
        let pack_directory = zstd::stream::decode_all(within(pack_trailer.directory())).unwrap();
        let tally = zstd::stream::decode_all(&within(packed.tally.unwrap().place)[8..]).unwrap();

        type Reads = Box<dyn Fn(&[u8]) -> bool>;
        let of_directory = move |lie: &[u8]| Trailer { dir_len: lie.len() as u64, dir_crc: crc32fast::hash(lie), ..trailer };
        let reads: [(&str, &[u8], Reads); 6] = [
            ("an index's directory", &directory, Box::new(move |lie| Directory::parse(lie, &of_directory(lie)).is_ok())),
            ("an index's directory as a reader holds it", &directory, Box::new(move |lie| Held::parse(lie, &of_directory(lie)).is_ok())),
            (
                "its first level",
                &level[..first - 12],
                Box::new(move |lie| {
                    let foot = [&(lie.len() as u32).to_le_bytes()[..], &crc32fast::hash(lie).to_le_bytes(), crate::seg2::FIRST_MAGIC].concat();
                    Held::parse_first(&[lie, &foot].concat(), &trailer).is_ok_and(|level| level.is_some())
                }),
            ),
            ("a file's keys", &keys[..keys.len() - 4], Box::new(|lie| crate::keys::KeyTable::parse(&[lie, &crc32fast::hash(lie).to_le_bytes()].concat()).is_ok())),
            (
                "a pack's directory",
                &pack_directory,
                Box::new(move |lie| {
                    let stored = zstd::bulk::compress(lie, 1).unwrap();
                    PackDirectory::parse(&stored, &PackTrailer { dir_stored: stored.len() as u32, dir_len: lie.len() as u32, dir_crc: crc32fast::hash(lie), ..pack_trailer }).is_ok()
                }),
            ),
            (
                "a pack's tally",
                &tally,
                Box::new(|lie| Tally::parse(&[&(lie.len() as u32).to_le_bytes()[..], &crc32fast::hash(lie).to_le_bytes(), &zstd::bulk::compress(lie, 1).unwrap()].concat()).is_ok()),
            ),
        ];
        for (what, whole, read) in reads {
            assert!(read(whole), "{what} as it was written");
            // What is held of a thing may be hundreds of times its bytes in
            // what is stored, as a set of a tally's is.
            let most = (1 << 20) + 512 * whole.len();
            let (mut tried, mut refused) = (0, 0);
            for (at, lie) in lying(whole) {
                let (read, asked) = largest(|| read(&lie));
                tried += 1;
                assert!(asked <= most, "{what} of {} bytes, another number at {at}: {asked} bytes asked for at one time", whole.len());
                refused += usize::from(!read);
            }
            assert!(refused * 2 > tried, "{what}: {refused} refused of {tried}");
        }

        // A tally whose sets are said to be more than its bytes can name,
        // though each number of it is one that could be: a hundred thousand
        // terms, and as many sets.
        let mut out = vec![0];
        put_uvarint(&mut out, 100_000);
        let mut before = [0xff; 4];
        for term in 0..100_000u32 {
            let term = term.to_be_bytes();
            let shared = before.iter().zip(&term).take_while(|(a, b)| a == b).count();
            put_uvarint(&mut out, shared as u64);
            put_bytes(&mut out, &term[shared..]);
            before = term;
        }
        put_uvarint(&mut out, 100_000);
        out.resize(out.len() + 100_000, 0);
        out.push(0);
        let framed = [&(out.len() as u32).to_le_bytes()[..], &crc32fast::hash(&out).to_le_bytes(), &zstd::bulk::compress(&out, 1).unwrap()].concat();
        let (read, asked) = largest(|| Tally::parse(&framed).map_err(|err| err.to_string()));
        assert!(read.is_err_and(|err| err.contains("that says it has 100000 sets of 100000 terms")) && asked <= 64 << 20, "{asked}");

        // A table of keys in as many buckets as one can have, which two of
        // its bytes say together.
        let mut lie = keys[..keys.len() - 4].to_vec();
        lie[5..7].copy_from_slice(&[64, 24]);
        lie.extend(crc32fast::hash(&lie).to_le_bytes());
        let (read, asked) = largest(|| crate::keys::KeyTable::parse(&lie).map(|_| ()).map_err(|err| err.to_string()));
        assert!(read.is_err_and(|err| err.contains("for 16777216 buckets")) && asked <= 1 << 20, "{asked}");
    }

    #[test]
    fn a_pack_tallies_its_files_by_the_terms_their_rows_hold() {
        let batches = [batch(0, 6000, "alpha"), batch(6000, 5000, "beta"), batch(11000, 7000, "alpha")];
        let files: Vec<Bytes> = batches.iter().map(index_of).collect();
        let sources: Vec<PackSource> = files.iter().enumerate().map(|(i, file)| source_of(&format!("index/{i}.puffin"), file).unwrap().expect("an index that lists its terms")).collect();
        let packed = build(&sources).unwrap();
        let made = packed.tally.clone().expect("a tally");
        let pack = packed.bytes.as_slice();
        let trailer = PackTrailer::parse(pack).unwrap();
        assert_eq!((trailer.version, packed.tail), (VERSION, pack.len() as u64 - trailer.dir_offset));
        let directory = PackDirectory::parse(&pack[trailer.directory().start as usize..trailer.directory().end as usize], &trailer).unwrap();
        // The tally lies between the last term and the directory, and the
        // directory says which terms are its terms.
        assert_eq!(directory.tally, Some(made.place.clone()));
        assert_eq!(made.place.end, trailer.dir_offset);
        let tally = Tally::parse(&pack[made.place.start as usize..made.place.end as usize]).unwrap();
        assert_eq!((tally.terms.len(), tally.n_sets(), tally.files.len()), (made.terms, made.sets, 3));
        assert!(made.words >= 5 && made.terms > made.words && made.tries == 1);
        for term in &directory.terms {
            assert_eq!(term.tallied, tally.bit(&term.term).is_some(), "{:?}", term.term);
        }
        for word in ["failed", "order", "to", "request"] {
            assert!(tally.bit(word.as_bytes()).is_some(), "{word}");
        }
        // Every value of the columns of few values is a term of it.
        for field in &tally.fields {
            assert!(directory.with_prefix(&index::field_prefix(field)).iter().all(|term| term.tallied), "{field}");
        }
        assert!(["service_name", "severity_text", "scope_name"].iter().all(|name| tally.fields.iter().any(|field| field == name)), "{:?}", tally.fields);

        // The rows of each of its terms in each file, as the pack has them.
        let rows: Vec<Vec<Option<std::collections::HashSet<u32>>>> = tally
            .terms
            .iter()
            .map(|term| {
                let listed = directory.term(term).expect("a term of the pack");
                let entries = directory.entries(listed, &pack[listed.header().start as usize..listed.header().end as usize], false).unwrap();
                entries.iter().zip(&directory.files).map(|(entry, file)| entry.as_ref().map(|entry| rows_of(entry, file.n_rows, pack).into_iter().collect())).collect()
            })
            .collect();
        let count = |chosen: &[bool], file: usize| -> u64 { tally.files[file].1.iter().filter(|(set, _)| chosen[*set as usize]).map(|(_, rows)| u64::from(*rows)).sum() };
        let none = std::collections::HashSet::new();
        for (a, of_a) in rows.iter().enumerate() {
            // One term: as many rows as hold it.
            let alone = tally.choose(|held| held(a));
            for (file, held) in of_a.iter().enumerate() {
                assert_eq!(count(&alone, file), held.as_ref().map_or(0, |rows| rows.len() as u64), "{:?} in file {file}", tally.terms[a]);
            }
            // Two: both, either, and one without the other.
            for (b, of_b) in rows.iter().enumerate().skip(a + 1) {
                let (both, either, without) = (tally.choose(|held| held(a) && held(b)), tally.choose(|held| held(a) || held(b)), tally.choose(|held| held(a) && !held(b)));
                for file in 0..3 {
                    let (x, y) = (of_a[file].as_ref().unwrap_or(&none), of_b[file].as_ref().unwrap_or(&none));
                    let name = || format!("{:?} and {:?} in file {file}", tally.terms[a], tally.terms[b]);
                    assert_eq!(count(&both, file), x.intersection(y).count() as u64, "{}", name());
                    assert_eq!(count(&either, file), x.union(y).count() as u64, "{}", name());
                    assert_eq!(count(&without, file), x.difference(y).count() as u64, "{}", name());
                }
            }
        }
        // Every row is in one set, and holds one value of each column.
        for (file, (n_rows, sets)) in tally.files.iter().enumerate() {
            assert_eq!((*n_rows, sets.iter().map(|(_, rows)| rows).sum::<u32>()), (directory.files[file].n_rows, directory.files[file].n_rows));
        }
        for field in &tally.fields {
            assert!(tally.one_of(tally.bits_with_prefix(&index::field_prefix(field))).iter().all(Option::is_some), "{field}");
        }

        // A tally that does not fit is made with fewer terms, and not at all
        // when few are still too many. A pack asked for none has none.
        let fewer = build_with(&sources, &PackOptions { tally_bytes: made.place.end as usize - made.place.start as usize - 1, ..Default::default() }).unwrap();
        assert!(fewer.tally.as_ref().is_none_or(|fewer| fewer.terms < made.terms), "{:?} and {made:?}", fewer.tally);
        for options in [PackOptions { tally_bytes: 16, ..Default::default() }, PackOptions { tally_terms: 0, ..Default::default() }] {
            let without = build_with(&sources, &options).unwrap();
            assert!(without.tally.is_none());
            let trailer = PackTrailer::parse(&without.bytes).unwrap();
            let directory = PackDirectory::parse(&without.bytes[trailer.directory().start as usize..trailer.directory().end as usize], &trailer).unwrap();
            assert!(directory.tally.is_none() && directory.terms.iter().all(|term| !term.tallied));
            assert_eq!(directory.terms.len() as u64, without.words + without.values);
        }
        // Room for few sets: the words that split none go in, and of the
        // others only as many as there is room for.
        let tight = build_with(&sources, &PackOptions { tally_bytes: (made.place.end - made.place.start) as usize * 3 / 4, ..Default::default() }).unwrap();
        if let Some(tight) = &tight.tally {
            assert!(tight.words_left > 0 || tight.fields.len() < made.fields.len(), "{tight:?} and {made:?}");
            assert!(tight.place.end - tight.place.start <= (made.place.end - made.place.start) * 3 / 4);
        }
        // Fewer terms asked for: the values, and the words in the most rows.
        let few = build_with(&sources, &PackOptions { tally_terms: tally.terms.len() - made.words + 2, ..Default::default() }).unwrap().tally.expect("a tally");
        assert_eq!((few.words, few.terms), (2, tally.terms.len() - made.words + 2));
    }

    #[test]
    fn a_file_of_few_rows_is_brought_into_a_pack_whole() {
        // Two files of many rows, one of few that holds "alpha" in every
        // other row, and one of few that holds it in none.
        let batches = [batch(0, 6000, "alpha"), batch(6000, 7000, "alpha"), batch(13000, 300, "alpha"), batch(13300, 200, "")];
        let files: Vec<Bytes> = batches.iter().map(index_of).collect();
        let of = |i: usize| source_of(&format!("index/{i}.puffin"), &files[i]).unwrap().expect("an index that lists its terms");
        // By what they store on their own, the files of few rows leave the
        // pack few words.
        let narrow = build(&[of(0), of(1), of(2), of(3)]).unwrap();
        let (many_0, many_1) = (of(0), of(1));
        let words = common_words(&[&many_0, &many_1]);
        let has = |word: &str| words.iter().any(|held| **held == *word.as_bytes());
        assert!(has("failed") && has("order") && has("alpha") && !has("seldom") && !has("nowhere"), "{words:?}");
        let whole = |i: usize| source_whole(&format!("index/{i}.puffin"), &files[i], &words).unwrap().expect("an index of one row group");
        let sources = [many_0, many_1, whole(2), whole(3)];
        assert!(sources[2].whole && sources[3].whole && !sources[0].whole);
        let packed = build(&sources).unwrap();
        assert!(narrow.words < packed.words, "{} and {}", narrow.words, packed.words);
        assert_eq!((packed.words, packed.with_positions, packed.files, packed.rows), (words.len() as u64, words.len() as u64, 4, 13500));
        let pack = packed.bytes.as_slice();
        let trailer = PackTrailer::parse(pack).unwrap();
        let directory = PackDirectory::parse(&pack[trailer.directory().start as usize..trailer.directory().end as usize], &trailer).unwrap();
        assert!(directory.values_whole);
        let entries = |word: &str| {
            let term = directory.term(word.as_bytes()).expect("a word of the pack");
            assert!(term.positions, "{word}");
            directory.entries(term, &pack[term.header().start as usize..term.header().end as usize], true).unwrap()
        };
        let rows = |word: &str, file: usize| entries(word)[file].as_ref().map(|entry| rows_of(entry, directory.files[file].n_rows, pack));
        // A file's rows are in the order of their times, which is the order
        // they were made in.
        assert_eq!(rows("failed", 2), Some((0..300).collect()));
        assert_eq!(rows("failed", 3), Some((0..200).collect()));
        assert_eq!(rows("alpha", 0), Some((0..6000).filter(|row| row % 2 == 0).collect()));
        assert_eq!(rows("alpha", 2), Some((0..300).filter(|row| row % 2 == 0).collect()));
        assert_eq!(rows("alpha", 3), None);
        assert_eq!(directory.term(b"alpha").unwrap().rows, 3000 + 3500 + 150);
        // Positions: where a word stands is the same in every row here, in
        // the file of few rows as in one of many.
        let positions = |entry: &Entry| -> Vec<Vec<u32>> {
            let Some(place @ PositionsPlace::Own { range, .. }) = &entry.positions else { panic!("positions apart") };
            let raw = place.open(&pack[range.start as usize..range.end as usize]).unwrap();
            let mut walk = crate::seg2::RowPositions::new(&raw);
            let by_row = (0..entry.rows)
                .map(|_| {
                    let mut at = Vec::new();
                    walk.row(|position| at.push(position)).unwrap();
                    at
                })
                .collect();
            assert!(walk.finished());
            by_row
        };
        for word in ["failed", "order", "alpha"] {
            let entries = entries(word);
            let (many, few) = (positions(entries[0].as_ref().unwrap()), positions(entries[2].as_ref().unwrap()));
            assert_eq!(few.len() as u32, entries[2].as_ref().unwrap().rows, "{word}");
            assert!(few.iter().all(|at| *at == many[0]), "{word}");
        }
        // The tally counts the same rows.
        let made = packed.tally.clone().expect("a tally");
        let tally = Tally::parse(&pack[made.place.start as usize..made.place.end as usize]).unwrap();
        let count = |word: &str, file: usize| -> u64 {
            let at = tally.terms.iter().position(|term| term[..] == *word.as_bytes()).expect("a word of the tally");
            let chosen = tally.choose(|held| held(at));
            tally.files[file].1.iter().filter(|(set, _)| chosen[*set as usize]).map(|(_, rows)| u64::from(*rows)).sum()
        };
        assert_eq!((count("alpha", 0), count("alpha", 2), count("alpha", 3)), (3000, 150, 0));
        assert_eq!((count("failed", 2), count("failed", 3)), (300, 200));
        // With no file of many rows to say which words, none is held.
        let alone = build(&[whole(2), whole(3)]).unwrap();
        assert_eq!(alone.words, 0);
    }

    #[test]
    fn a_term_says_which_column_it_is_a_value_of() {
        assert_eq!(column_of(&index::field_term("service_name", b"checkout")), Some(b"service_name".as_slice()));
        assert_eq!(column_of(&index::field_term("scope_name", b"")), Some(b"scope_name".as_slice()));
        assert_eq!(column_of(&index::field_rest_term("service_name")), Some(b"service_name".as_slice()));
        assert_eq!(column_of(b"checkout"), None);
    }

    #[test]
    fn a_pack_of_indexes_that_do_not_list_their_values_holds_none() {
        let batches = [batch(0, 3000, ""), batch(3000, 3000, "")];
        let files: Vec<Bytes> = batches.iter().map(index_of).collect();
        let mut sources: Vec<PackSource> = files.iter().enumerate().map(|(i, file)| source_of(&format!("index/{i}.puffin"), file).unwrap().unwrap()).collect();
        sources[1].values_listed = false;
        let packed = build(&sources).unwrap();
        assert!(!packed.values_whole);
        let trailer = PackTrailer::parse(&packed.bytes).unwrap();
        let directory = PackDirectory::parse(&packed.bytes[trailer.directory().start as usize..trailer.directory().end as usize], &trailer).unwrap();
        assert!(!directory.values_whole);
        assert!(directory.term(b"failed").is_some());
    }

    /// The command waits, before it ends, for the uploads of its process
    /// that nothing waits for any more, as each command does. Here it is
    /// an upload let go of before the command begins, into a store that
    /// answers nothing to its giving up, so that nothing ends it while the
    /// wait lasts. By a clock that stands still while anything is at work
    /// the command's own work takes no time, which is asked first, with
    /// the upload let go of already; and the command, which is that work
    /// and the wait, takes the wait's 20 s.
    ///
    /// How long it took is asked, and not whether the upload had been
    /// given up when it was over. A command waits first for the names
    /// that commits write again, of its whole process, 2 s at the most
    /// under test: where a test beside this one has such a write put off,
    /// that wait runs on by this clock and brings a giving up about by
    /// itself, with no wait for uploads at all.
    #[tokio::test(start_paused = true)]
    async fn a_pack_command_that_ends_waits_for_the_uploads_nothing_waits_for() {
        use clap::Parser;
        use std::sync::atomic::Ordering::Relaxed;
        use std::time::Duration;

        #[derive(clap::Parser)]
        struct Cli {
            #[command(flatten)]
            args: PackArgs,
        }
        let store = Store { store: std::sync::Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///pack-ends".to_string(), pointer: None, again: None };
        Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let (silent, sent) = crate::sink::tests::Sent::over(u64::MAX);
        sent.silent.store(true, Relaxed);
        sent.slow_ms.store(3_600_000, Relaxed);
        let mut upload = crate::sink::Upload::begin(&silent, &silent.key("index/let-go.ktp"), 1024).await.unwrap();
        upload.put(Bytes::from(vec![7u8; 1024]));
        drop(upload);
        // The store is given, and the table's name is for the report.
        let args = Cli::parse_from(["pack", "--table", "file:///nowhere/pack-ends"]).args;
        // A table with no file gets no pack, and the command's work
        // fails. By itself:
        let began = tokio::time::Instant::now();
        let failed = pack_table(store.clone(), &args).await.unwrap_err();
        assert!(format!("{failed:#}").contains("no file of"), "{failed:#}");
        assert!(began.elapsed() < Duration::from_secs(1), "the command's own work took {:?} by a clock that stands still", began.elapsed());
        // The command is that work again, and then the waits, failed or
        // not: the one for uploads its whole 20 s, and the one before it
        // 2 s at the most.
        let began = tokio::time::Instant::now();
        let failed = pack_command(store, &args).await.unwrap_err();
        let took = began.elapsed();
        assert!(format!("{failed:#}").contains("no file of"), "{failed:#}");
        assert!(took >= Duration::from_secs(20) && took < Duration::from_secs(23), "the command was over {took:?} on, with an upload of its process still being given up");
        assert_eq!(sent.counted(), (1, 0, 0));
    }

    /// A table of fewer files than a reader would go to a pack for gets
    /// none, and loses one it was given when it had more.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_of_few_files_is_given_no_pack() {
        use crate::iceberg::DataFile;
        use clap::Parser;

        #[derive(clap::Parser)]
        struct Cli {
            #[command(flatten)]
            args: PackArgs,
        }
        let dir = std::env::temp_dir().join(format!("siglake-pack-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let files: Vec<DataFile> = (1..FILES_LEAST as u64)
            .map(|n| DataFile {
                path: store.url_for(&format!("data/f{n}.parquet")),
                size: 1000 + n,
                rows: 10 * n,
                min_ts_ns: 1_700_000_000_000_000_000,
                max_ts_ns: 1_700_000_001_000_000_000,
                sorted: true,
                day: None,
                stats: None,
                index: Some(IndexFile { path: store.url_for(&format!("index/f{n}.puffin")), size: 500 + n, tail: 0 }),
                index_blob: None,
            })
            .collect();
        table.append(&files, None).await.unwrap();
        let earlier = PackRef { path: "index/pack-1.ktp".to_string(), size: 1234, tail: 0, tally: None, least: 0 };
        table.set_term_packs(std::slice::from_ref(&earlier)).await.unwrap().expect("a commit");

        // No index file exists: nothing is fetched before the files are counted.
        let args = Cli::parse_from(["pack", "--table", &format!("file://{}", dir.display())]).args;
        assert_eq!(args.min_files, FILES_LEAST);
        let report = pack_table(store.clone(), &args).await.unwrap();
        assert_eq!((report["pack"].is_null(), report["pack_bytes"].as_u64(), report["files"].as_u64()), (true, Some(0), Some(FILES_LEAST as u64 - 1)));
        assert_eq!((report["removed"].as_bool(), report["index_bytes"].as_u64()), (Some(true), Some(files.iter().map(|file| file.index.as_ref().unwrap().size).sum())));
        let table = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert!(table.term_packs().is_empty());
        // Asked again there is nothing to take away.
        assert_eq!(pack_table(store.clone(), &args).await.unwrap()["removed"].as_bool(), Some(false));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A store that keeps what is asked of it: the range of each request
    /// for an object's bytes, `None` for a request for all of one. The
    /// request numbered `short`, the first being 0, it answers a byte short
    /// of what was asked.
    #[derive(Debug, Default)]
    struct Asked {
        inner: object_store::memory::InMemory,
        ranges: std::sync::Mutex<Vec<Option<Range<u64>>>>,
        short: Option<usize>,
    }

    impl std::fmt::Display for Asked {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "asked({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for Asked {
        async fn put_opts(&self, location: &object_store::path::Path, payload: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(&self, location: &object_store::path::Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &object_store::path::Path, mut options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            let range = match &options.range {
                Some(object_store::GetRange::Bounded(range)) => Some(range.clone()),
                _ => None,
            };
            let asked_before = {
                let mut ranges = self.ranges.lock().unwrap();
                ranges.push(range.clone());
                ranges.len() - 1
            };
            if let (Some(range), true) = (range, self.short == Some(asked_before)) {
                options.range = Some(object_store::GetRange::Bounded(range.start..range.end - 1));
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(&self, locations: futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&object_store::path::Path>) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&object_store::path::Path>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &object_store::path::Path, to: &object_store::path::Path, options: object_store::CopyOptions) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// What a pack takes of `file`, stored as an index file of a table,
    /// when its last `tail` bytes are read first, or as much as the command
    /// reads first when none is given: and the ranges asked of the store,
    /// in the order they were asked.
    async fn fetched(file: &Bytes, tail: Option<u64>) -> (Result<Option<PackSource>>, Vec<Range<u64>>) {
        fetched_of(Asked::default(), file, tail).await
    }

    /// [`fetched`], of a store made for the case.
    async fn fetched_of(asked: Asked, file: &Bytes, tail: Option<u64>) -> (Result<Option<PackSource>>, Vec<Range<u64>>) {
        let asked = std::sync::Arc::new(asked);
        let store = Store { store: asked.clone(), prefix: String::new(), url: "memory:///pack-ends".to_string(), pointer: None, again: None };
        store.store.put(&store.key("index/f.puffin"), file.clone().into()).await.unwrap();
        let index = IndexFile { path: store.url_for("index/f.puffin"), size: file.len() as u64, tail: 0 };
        let source = match tail {
            Some(tail) => fetch_source_from(&store, &index, tail).await,
            None => fetch_source(&store, &index).await,
        };
        let ranges = asked.ranges.lock().unwrap().iter().map(|range| range.clone().expect("a range of the file, never all of it unasked")).collect();
        (source, ranges)
    }

    /// Where the end of an index lies in its file: the first byte of its
    /// directory and the first of its trailer.
    fn ends(file: &Bytes) -> (u64, u64) {
        let (meta, blob) = index::puffin_blob(file).unwrap();
        let offset = meta["offset"].as_u64().unwrap();
        (offset + Trailer::parse(blob).unwrap().dir_offset, offset + (blob.len() - TRAILER_LEN) as u64)
    }

    /// The index of the index file `file` in a file made here: `after`
    /// bytes of another blob between it and the footer, where a table of
    /// keys lies, and a footer that says of the index what `told` makes of
    /// where it begins and how long it is.
    fn file_with(file: &Bytes, after: usize, told: impl Fn(u64, u64) -> (u64, u64)) -> Bytes {
        let (meta, blob) = index::puffin_blob(file).unwrap();
        let mut out = b"PFA1".to_vec();
        let (offset, length) = told(out.len() as u64, blob.len() as u64);
        let of_index = index::puffin_blob_entry(meta["type"].as_str().unwrap(), 9, offset, length, meta["properties"].as_object().unwrap().clone());
        out.extend_from_slice(blob);
        let other = index::puffin_blob_entry("made-up", 9, out.len() as u64, after as u64, Default::default());
        out.resize(out.len() + after, 0x5a);
        out.extend_from_slice(&index::puffin_footer(vec![of_index, other]));
        Bytes::from(out)
    }

    /// The index of the index file `file` in a file made as one with keys
    /// is: `before` bytes of another blob ahead of it, where the buckets of
    /// the keys lie, `after` bytes of one more between it and the footer,
    /// where their table lies, and a footer that lists the index first.
    fn file_behind_buckets(file: &Bytes, before: usize, after: usize) -> Bytes {
        let (meta, blob) = index::puffin_blob(file).unwrap();
        let mut out = b"PFA1".to_vec();
        let buckets = index::puffin_blob_entry("made-up", 9, out.len() as u64, before as u64, Default::default());
        out.resize(out.len() + before, 0xa5);
        let of_index = index::puffin_blob_entry(meta["type"].as_str().unwrap(), 9, out.len() as u64, blob.len() as u64, meta["properties"].as_object().unwrap().clone());
        out.extend_from_slice(blob);
        let table = index::puffin_blob_entry("made-up", 9, out.len() as u64, after as u64, Default::default());
        out.resize(out.len() + after, 0x5a);
        out.extend_from_slice(&index::puffin_footer(vec![of_index, buckets, table]));
        Bytes::from(out)
    }

    /// The command read the end of an index file, a megabyte of a file
    /// under 128 of them, and failed where the index's directory began
    /// before that: here the end read first is as short as each case needs.
    /// Whatever it holds of the directory, the rest is asked for in one
    /// request, from the directory's first byte to the first byte read
    /// before, and the pack gathered is the pack of the whole file in hand.
    #[tokio::test(flavor = "current_thread")]
    async fn an_index_whose_directory_begins_before_what_is_read_first_is_gathered_from() {
        let file = index_of(&batch(0, 6000, "alpha"));
        let len = file.len() as u64;
        let (directory, trailer) = ends(&file);
        let (offset, half) = (index::puffin_blob(&file).unwrap().0["offset"].as_u64().unwrap(), (directory + trailer) / 2);
        assert!(offset == 4 && offset < directory && directory + 64 < trailer && trailer + (TRAILER_LEN as u64) < len, "an index at {offset}, its directory from {directory} to {trailer}, in a file of {len} bytes");
        let whole = source_of("index/f.puffin", &file).unwrap().expect("an index that lists its terms");
        let pack = build(std::slice::from_ref(&whole)).unwrap().bytes;
        // What the index stores on its own is asked for last, its postings
        // and its positions each in one request, as it always was.
        let own: Vec<Range<u64>> = [&whole.postings, &whole.positions].iter().filter(|stretch| !stretch.1.is_empty()).map(|stretch| offset + stretch.0..offset + stretch.0 + stretch.1.len() as u64).collect();
        assert_eq!(own.len(), 2);
        let cases = [
            ("as the command reads it: all of a file so short", None, vec![0..len]),
            ("the directory's first byte is the first byte read", Some(len - directory), vec![directory..len]),
            ("the directory begins a byte before what is read", Some(len - directory - 1), vec![directory + 1..len, directory..directory + 1]),
            ("half the directory is read", Some(len - half), vec![half..len, directory..half]),
            ("of the index, its trailer alone is read", Some(len - trailer), vec![trailer..len, directory..trailer]),
        ];
        for (case, tail, first) in cases {
            let (source, asked) = fetched(&file, tail).await;
            let source = source.unwrap().expect("an index that lists its terms");
            let (first_asked, mut own_asked) = (asked[..asked.len().min(first.len())].to_vec(), asked[asked.len().min(first.len())..].to_vec());
            own_asked.sort_by_key(|range| range.start);
            let mut own = own.clone();
            own.sort_by_key(|range| range.start);
            assert_eq!((first_asked, own_asked), (first, own), "{case}");
            assert!(build(std::slice::from_ref(&source)).unwrap().bytes == pack, "{case}: the pack is not the pack of the whole file");
        }
        // The same index with another blob after it, as a file with keys
        // has their table there: the directory is found by the footer and
        // the trailer wherever they put it.
        let keyed = file_with(&file, 300, |offset, length| (offset, length));
        let len = keyed.len() as u64;
        assert_eq!(ends(&keyed), (directory, trailer));
        for (case, tail, first) in [("with a blob after the index", len - directory, vec![directory..len]), ("with a blob after the index, and half the directory read", len - half, vec![half..len, directory..half])] {
            let (source, asked) = fetched(&keyed, Some(tail)).await;
            assert_eq!(asked[..asked.len().min(first.len())], first, "{case}");
            assert!(build(&[source.unwrap().expect("an index that lists its terms")]).unwrap().bytes == pack, "{case}: the pack is not the pack of the whole file");
        }
    }

    /// What a footer says of its index, and an index's trailer of its
    /// directory, is held to what there is before anything is read by it:
    /// a file that says more is refused by name, with the end of the file
    /// the one thing asked of the store.
    #[tokio::test(flavor = "current_thread")]
    async fn an_index_file_that_tells_of_more_than_it_holds_is_refused_and_nothing_is_read_by_it() {
        let file = index_of(&batch(0, 3000, ""));
        let (directory, trailer) = ends(&file);
        // Read from two bytes before its index's trailer, an honest file
        // has the rest of its directory asked for.
        let short = |file: &Bytes| Some(file.len() as u64 - trailer + 2);
        assert_eq!(fetched(&file, short(&file)).await.1[1], directory..trailer - 2);
        let refused = |fetched: (Result<Option<PackSource>>, Vec<Range<u64>>)| (format!("{:#}", fetched.0.err().expect("a file refused")), fetched.1.len());
        // A footer whose index ends a byte past the file's last: found by
        // making the file until it says so, its own length being a part of
        // what it says. One whose index ends with the file's last byte is
        // within the file, and is no index there.
        let lying_by = |more: u64| {
            let mut told = 0;
            for _ in 0..8 {
                let made = file_with(&file, 0, |offset, _| (offset, told));
                if told == made.len() as u64 - 4 + more {
                    return made;
                }
                told = made.len() as u64 - 4 + more;
            }
            panic!("no footer says its index ends {more} past the file's last byte")
        };
        let lying = lying_by(1);
        let (said, asked) = refused(fetched(&lying, short(&lying)).await);
        assert!(said == "the index of index/f.puffin is outside its file" && asked == 1, "{said}, {asked} asked");
        let lying = lying_by(0);
        let (said, asked) = refused(fetched(&lying, short(&lying)).await);
        assert!(said == "the trailer of the index of index/f.puffin: not a segmented index of version 2, 3 or 4" && asked == 1, "{said}, {asked} asked");
        // And one whose index begins where no file reaches, so that its
        // end is past what a number holds.
        let lying = file_with(&file, 0, |_, length| (u64::MAX - 3, length));
        let (said, asked) = refused(fetched(&lying, short(&lying)).await);
        assert!(said == "the index of index/f.puffin is outside its file" && asked == 1, "{said}, {asked} asked");
        // A trailer whose directory ends a byte into the trailer, and one
        // whose directory ends past what a number holds.
        for longer in [1, u64::MAX - (trailer - directory)] {
            let mut lying = file.to_vec();
            let at = trailer as usize + 8;
            let length = u64::from_le_bytes(lying[at..at + 8].try_into().unwrap());
            assert_eq!(length, trailer - directory);
            lying[at..at + 8].copy_from_slice(&(length + longer).to_le_bytes());
            let lying = Bytes::from(lying);
            let (said, asked) = refused(fetched(&lying, short(&lying)).await);
            assert!(said == "the index directory of index/f.puffin does not end where its trailer begins" && asked == 1, "{said}, {asked} asked");
        }
        // A blob after the index that is longer than what is read first
        // leaves the index's trailer unread: no file our writer makes, and
        // refused.
        let behind = file_with(&file, 5_000, |offset, length| (offset, length));
        let (said, asked) = refused(fetched(&behind, Some(4_000)).await);
        assert!(said == "the end of the index of index/f.puffin is not in what was read" && asked == 1, "{said}, {asked} asked");
        // Nor is a footer read for that is longer than what is read
        // first: the other thing no file our writer makes has, refused in
        // its own words.
        let (said, asked) = refused(fetched(&file, Some(100)).await);
        assert!(said == "the footer of index/f.puffin is longer than what was read" && asked == 1, "{said}, {asked} asked");
        // What is no index a pack is gathered from is left out, and no
        // more is asked of its file: a blob of another kind, and one too
        // short to end in a trailer.
        for other in [index::puffin_file("made-up", 9, &[7u8; 4_000], None, &[]).unwrap(), index::puffin_file(SEG3_BLOB_TYPE, 9, &[7u8; TRAILER_LEN - 1], None, &[]).unwrap()] {
            let other = Bytes::from(other);
            let (source, asked) = fetched(&other, Some(400)).await;
            assert!(source.unwrap().is_none() && asked.len() == 1, "{asked:?}");
        }
    }

    /// What the command reads first of an index file: its last megabyte,
    /// and of a file of more than 128 of them its last part in 128. Held on
    /// both sides of that size, and in what is asked of the store for a
    /// file of more than a megabyte: its last megabyte, and not the file.
    #[tokio::test(flavor = "current_thread")]
    async fn what_is_read_first_of_an_index_file_is_its_last_megabyte_or_its_last_part_in_128() {
        const MIB: u64 = 1 << 20;
        for (size, first) in [(0, MIB), (1, MIB), (MIB, MIB), (128 * MIB - 1, MIB), (128 * MIB, MIB), (128 * MIB + 127, MIB), (128 * MIB + 128, MIB + 1), (129 * MIB, MIB + 8192), (1 << 40, 1 << 33)] {
            assert_eq!(first_read(size), first, "of a file of {size} bytes");
        }
        // An index behind buckets of more than a megabyte, its directory
        // within the file's last megabyte: that megabyte is asked for
        // first, then what the index stores on its own, and nothing else.
        let file = index_of(&batch(0, 6000, "alpha"));
        let pack = build(&[source_of("index/f.puffin", &file).unwrap().expect("an index that lists its terms")]).unwrap().bytes;
        let keyed = file_behind_buckets(&file, (MIB + MIB / 4) as usize, 300);
        let (len, directory) = (keyed.len() as u64, ends(&keyed).0);
        assert!(len > MIB + MIB / 4 && directory > len - MIB, "a directory from {directory} in a file of {len} bytes");
        let (source, asked) = fetched(&keyed, None).await;
        assert!(asked[0] == (len - MIB..len) && asked.len() == 3, "{asked:?}");
        assert!(build(&[source.unwrap().expect("an index that lists its terms")]).unwrap().bytes == pack, "the pack is not the pack of the index by itself");
    }

    /// An index that does not begin its file: the buckets of a file's keys
    /// lie ahead of it and their table behind it, as our writer puts them.
    /// Where the index lies is the footer's to say, and what is missing of
    /// its directory, and what it stores on its own, is asked for from
    /// there.
    #[tokio::test(flavor = "current_thread")]
    async fn an_index_behind_the_buckets_of_its_keys_is_gathered_from_where_the_footer_puts_it() {
        let file = index_of(&batch(0, 6000, "alpha"));
        let pack = build(&[source_of("index/f.puffin", &file).unwrap().expect("an index that lists its terms")]).unwrap().bytes;
        let alone = ends(&file);
        let keyed = file_behind_buckets(&file, 70_000, 300);
        let (len, offset) = (keyed.len() as u64, index::puffin_blob(&keyed).unwrap().0["offset"].as_u64().unwrap());
        let (directory, trailer) = ends(&keyed);
        assert_eq!((offset, directory, trailer), (70_004, alone.0 + 70_000, alone.1 + 70_000));
        let half = (directory + trailer) / 2;
        let cases = [
            ("the directory's first byte is the first byte read", len - directory, vec![directory..len]),
            ("the directory begins a byte before what is read", len - directory - 1, vec![directory + 1..len, directory..directory + 1]),
            ("half the directory is read", len - half, vec![half..len, directory..half]),
        ];
        for (case, tail, first) in cases {
            let (source, asked) = fetched(&keyed, Some(tail)).await;
            assert_eq!(asked[..asked.len().min(first.len())], first, "{case}");
            assert!(asked.len() == first.len() + 2 && asked[first.len()..].iter().all(|range| range.start >= offset && range.end <= directory), "{case}: {asked:?}");
            assert!(build(&[source.unwrap().expect("an index that lists its terms")]).unwrap().bytes == pack, "{case}: the pack is not the pack of the index by itself");
        }
    }

    /// What is read of a directory that began before the first read is as
    /// long as was asked: a store that answers a byte short is refused by
    /// the file's name, and its bytes are not put before the rest.
    #[tokio::test(flavor = "current_thread")]
    async fn what_is_missing_of_a_directory_is_held_to_the_bytes_asked_for() {
        let file = index_of(&batch(0, 3000, ""));
        let (directory, trailer) = ends(&file);
        let (len, missing) = (file.len() as u64, trailer - 2 - directory);
        let (source, asked) = fetched_of(Asked { short: Some(1), ..Default::default() }, &file, Some(len - trailer + 2)).await;
        let said = format!("{:#}", source.err().expect("a file refused"));
        assert!(said == format!("index/f.puffin gave {} bytes of the {missing} asked for of its index directory", missing - 1) && asked == [trailer - 2..len, directory..trailer - 2], "{said}, asked {asked:?}");
        // The store that answers whole is gathered from, with the same two
        // requests first.
        let (source, asked) = fetched_of(Asked::default(), &file, Some(len - trailer + 2)).await;
        assert!(source.unwrap().is_some() && asked[..2] == [trailer - 2..len, directory..trailer - 2], "{asked:?}");
    }

    /// A file that is refused is refused by its name, whatever is wrong
    /// with it: a footer that lists no blob, an index with no offset or no
    /// length, and a trailer that lies of where its directory begins. And
    /// an index that is stored compressed is none a pack is gathered from.
    #[tokio::test(flavor = "current_thread")]
    async fn a_file_that_is_refused_is_refused_by_its_name() {
        let file = index_of(&batch(0, 3000, ""));
        let (directory, trailer) = ends(&file);
        let (meta, blob) = index::puffin_blob(&file).unwrap();
        let refused = |fetched: (Result<Option<PackSource>>, Vec<Range<u64>>)| (format!("{:#}", fetched.0.err().expect("a file refused")), fetched.1.len());
        // The index under a footer made here, of the blobs given.
        let footered = |blobs: Vec<serde_json::Value>| {
            let mut out = b"PFA1".to_vec();
            out.extend_from_slice(blob);
            out.extend_from_slice(&index::puffin_footer(blobs));
            Bytes::from(out)
        };
        let without = |key: &str| {
            let mut entry = meta.clone();
            entry.as_object_mut().unwrap().remove(key);
            entry
        };
        assert!(fetched(&footered(vec![meta.clone()]), Some(2_000)).await.0.unwrap().is_some());
        for (made, words) in [
            (footered(Vec::new()), "index/f.puffin is a Puffin file without a blob"),
            (footered(vec![without("offset")]), "the footer of index/f.puffin gives its index no offset"),
            (footered(vec![without("length")]), "the footer of index/f.puffin gives its index no length"),
        ] {
            let (said, asked) = refused(fetched(&made, Some(2_000)).await);
            assert!(said == words && asked == 1, "{said}, {asked} asked");
        }
        // The same index said to be stored compressed: left out, and no
        // more asked of its file.
        let mut compressed = meta.clone();
        compressed["compression-codec"] = serde_json::Value::from("zstd");
        let (source, asked) = fetched(&footered(vec![compressed]), Some(2_000)).await;
        assert!(source.unwrap().is_none() && asked.len() == 1, "{asked:?}");
        // A trailer that says its directory begins a byte later, so that it
        // ends a byte into the trailer, one that says it begins where no
        // index reaches, and one that says it begins a byte earlier or with
        // the index: refused before anything is read by it.
        let at = trailer as usize;
        let begins = u64::from_le_bytes(file[at..at + 8].try_into().unwrap());
        assert_eq!(4 + begins, directory);
        for told in [begins + 1, u64::MAX - 3, begins - 1, 0] {
            let mut lying = file.to_vec();
            lying[at..at + 8].copy_from_slice(&told.to_le_bytes());
            let (said, asked) = refused(fetched(&Bytes::from(lying), Some(file.len() as u64 - trailer + 2)).await);
            assert!(said == "the index directory of index/f.puffin does not end where its trailer begins" && asked == 1, "a directory said to begin at {told}: {said}, {asked} asked");
        }
    }
}
