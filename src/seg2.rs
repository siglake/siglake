//! Reading the segmented inverted index (`KIDS`) that
//! [`crate::index::Seg2Writer`] writes, in siglake 0.5's layout (version 2) and
//! in siglake's (version 3, and version 4 which adds where each word stands in
//! its row).
//!
//! Nothing here does I/O. A reader fetches the trailer and the directory,
//! which is the only part it keeps; the directory says which byte ranges hold
//! the dictionary block and the postings of a term, and the functions below
//! turn those bytes into terms and rows.
//!
//! ```text
//! "KIDS" version
//! per row group:  postings, one zstd frame per dictionary block
//!                 (version 3) postings of common terms, one frame per term
//!                 dictionary blocks, one zstd frame each
//!                 (version 4) positions of common terms, then one frame of
//!                 positions per dictionary block
//! directory
//! trailer:        directory offset, length and checksum, version, "KIDS"
//! ```
//!
//! The directory of version 3 and later ends with sections added since:
//! which characters the words of each block hold, and a list of the terms
//! that store postings or positions on their own, with where those are. A
//! question about one of those terms reads their postings and nothing of the
//! dictionary.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use anyhow::{bail, ensure, Context, Result};

thread_local! {
    /// One decompression context a thread: making one takes longer than
    /// decompressing the postings of a term does, and a question over a
    /// stretch of values opens thousands.
    static UNZSTD: std::cell::RefCell<zstd::bulk::Decompressor<'static>> = std::cell::RefCell::new(zstd::bulk::Decompressor::new().expect("zstd context"));
}

/// Room up to this is made for what a file says it unpacks to with nothing
/// asked: a megabyte asked for in vain is little, and nearly every section is
/// far below it.
const ROOM_UNASKED: usize = 1 << 20;

/// `stored` decompressed, which is to be `raw_len` bytes.
///
/// How long it is to be is mostly said by a file, and by a part of it that
/// has no checksum of its own. So past [`ROOM_UNASKED`] that much room is
/// made only where the frame itself says the same length and has blocks
/// enough to come to it. Otherwise the room grows with what is unpacked, and
/// what comes to more than was said is refused.
pub fn unzstd(stored: &[u8], raw_len: usize) -> std::io::Result<Vec<u8>> {
    if raw_len > ROOM_UNASKED && !(raw_len <= unpacks_to_most(stored.len()) && matches!(zstd::zstd_safe::get_frame_content_size(stored), Ok(Some(said)) if said == raw_len as u64)) {
        return unzstd_within(stored, raw_len);
    }
    UNZSTD.with(|context| context.borrow_mut().decompress(stored, raw_len))
}

/// `stored` decompressed, however long that is up to `most` bytes, and
/// refused where it is longer: the room for it grows as it comes.
pub fn unzstd_within(stored: &[u8], most: usize) -> std::io::Result<Vec<u8>> {
    use std::io::Read;
    let mut out = Vec::new();
    zstd::stream::read::Decoder::with_buffer(stored)?.take((most as u64).saturating_add(1)).read_to_end(&mut out)?;
    if out.len() > most {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, format!("it unpacks to more than {most} bytes")));
    }
    Ok(out)
}

/// The most bytes that so many `stored` ones can unpack to as zstd: a block
/// takes four at the least and comes to 128 KiB at the most.
fn unpacks_to_most(stored: usize) -> usize {
    (stored / 4 + 1).saturating_mul(128 << 10)
}

/// Bytes of the trailer at the end of the index.
pub const TRAILER_LEN: usize = 8 + 8 + 4 + 1 + 4;

/// Where the directory is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trailer {
    pub dir_offset: u64,
    pub dir_len: u64,
    pub dir_crc: u32,
    pub version: u8,
}

impl Trailer {
    /// Read the trailer from the last bytes of the index.
    pub fn parse(tail: &[u8]) -> Result<Trailer> {
        ensure!(tail.len() >= TRAILER_LEN, "a segmented index ends with a {TRAILER_LEN}-byte trailer");
        let t = &tail[tail.len() - TRAILER_LEN..];
        ensure!(&t[21..] == b"KIDS" && (2..=4).contains(&t[20]), "not a segmented index of version 2, 3 or 4");
        Ok(Trailer {
            version: t[20],
            dir_offset: u64::from_le_bytes(t[..8].try_into().expect("eight bytes")),
            dir_len: u64::from_le_bytes(t[8..16].try_into().expect("eight bytes")),
            dir_crc: u32::from_le_bytes(t[16..20].try_into().expect("four bytes")),
        })
    }

    /// The directory's bytes within the index.
    pub fn directory(&self) -> Range<u64> {
        self.dir_offset..self.dir_offset.saturating_add(self.dir_len)
    }

    /// The directory's bytes within an index of `len` bytes. They end where
    /// this trailer begins, so a place that does not is not read: one that
    /// says nothing would have the whole index read as its directory. Of
    /// version 2, which others wrote as well, it is asked that they lie
    /// before the trailer.
    pub fn directory_within(&self, len: u64) -> Result<Range<u64>> {
        let end = len.checked_sub(TRAILER_LEN as u64).context("an index shorter than its trailer")?;
        let within = self.dir_offset.checked_add(self.dir_len).is_some_and(|at| at == end || (self.version == 2 && at < end));
        ensure!(within, "the trailer of an index puts its directory where it is not");
        Ok(self.directory())
    }
}

/// A compressed section: where it is in the index, how long it is there and
/// once decompressed, and the checksum of the decompressed bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub offset: u64,
    pub len: u32,
    pub raw_len: u32,
    pub crc: u32,
}

impl Span {
    pub fn range(&self) -> Range<u64> {
        self.offset..self.offset + u64::from(self.len)
    }

    /// Decompress the section's stored bytes and check them.
    pub fn open(&self, stored: &[u8]) -> Result<Vec<u8>> {
        ensure!(stored.len() == self.len as usize, "a section of {} bytes was read as {}", self.len, stored.len());
        // A section that holds nothing is stored as nothing.
        if self.len == 0 && self.raw_len == 0 {
            return Ok(Vec::new());
        }
        let raw = unzstd(stored, self.raw_len as usize).context("decompress an index section")?;
        ensure!(raw.len() == self.raw_len as usize && crc32fast::hash(&raw) == self.crc, "an index section does not match its checksum");
        Ok(raw)
    }
}

/// One dictionary block and the postings of its terms.
#[derive(Debug, Clone)]
pub struct Block {
    pub first_term: Box<[u8]>,
    pub dict: Span,
    /// The postings its terms share one frame for: all of them in version 2,
    /// the short ones in version 3.
    pub postings: Span,
    /// Where the postings its terms store one by one are, in the index.
    pub large: Range<u64>,
    /// Version 4: the positions its terms share one frame for, and where the
    /// positions its terms store one by one are, in the index.
    pub positions: Span,
    pub large_positions: Range<u64>,
    /// Which characters the block's words hold between them, as
    /// [`chars_of`] gives them; [`ANY_CHARS`] when the index does not say.
    pub chars: u64,
}

impl Block {
    /// Whether a word that holds every one of `chars` can be in the block.
    pub fn may_hold(&self, chars: u64) -> bool {
        self.chars & chars == chars
    }
}

/// The section of a directory that says which characters the words of each
/// block hold: one number a block, in the order of the blocks.
pub const SECTION_CHARS: u64 = 1;

/// The section of a directory that lists the terms whose postings or
/// positions are stored on their own, and those that many of the row
/// group's rows hold ([`crate::index::SEG3_LISTED_SHARE`]) with nothing on
/// their own: row group by row group their number,
/// then each in order as its bytes, the rows holding it, a byte of
/// [`OWN_POSTINGS`] and [`OWN_POSITIONS`], and its postings and (version 4)
/// its positions as its dictionary block gives them. What is stored on its
/// own is the encoding (postings), the length before compression, the stored
/// length and the checksum; its place follows from the terms listed before
/// it. What is not is where it lies in what its block's terms share, and how
/// long it is there.
///
/// In ten million rows of logs two million terms are in the dictionary and
/// some fifteen hundred of them store anything on their own: the words and
/// values in many rows, which are the ones most questions name. Listed here,
/// in a quarter more directory, they are found without their dictionary
/// block: a reader with the directory fetches their postings at once.
pub const SECTION_OWN: u64 = 2;
/// In a listed term's byte: its postings are stored on their own.
pub const OWN_POSTINGS: u8 = 1;
/// In a listed term's byte: its positions are stored on their own.
pub const OWN_POSITIONS: u8 = 2;

/// The section of a directory that says what is true of the whole index: one
/// number, a bit for each thing.
pub const SECTION_FLAGS: u64 = 3;
/// In [`SECTION_FLAGS`]: every row group stores the rows of every value of a
/// column on their own and so lists every value. A value the list lacks is
/// then in no row, and a reader that has the list alone can say so.
pub const VALUES_LISTED: u64 = 1;

/// The section of a directory that gives the last term of each row group,
/// in the order of the row groups, each as its length and its bytes. Blocks
/// are known by their first terms, so without it the last block may hold
/// any term after its first, and a term that is in no row is looked for
/// there; with it, a term after the last is known to be in none.
pub const SECTION_LAST: u64 = 4;

/// The section of a directory that is its first level, and the last of its
/// sections: what a reader needs to find the blocks a term can be in, without
/// the blocks' entries and without the lists. It holds how many blocks make
/// a run ([`RUN_BLOCKS`]), the rows and the row groups; of each row group
/// what the directory says at its head, its number of blocks, where their
/// entries are in the directory and how long, and its last term; and of
/// every run of blocks the first term of its first block, where that block's
/// entry starts among the entries, where the block is among the dictionary
/// blocks, and the characters the run's words hold. After that come
/// [`FIRST_FOOT`] bytes: the length of all that, its checksum and
/// [`FIRST_MAGIC`], which are the last bytes of the directory.
///
/// For ten million rows of logs it is some fifteen kilobytes where the
/// directory is most of a megabyte. A reader that keeps nothing between
/// questions reads the end of the index for it and then, for a word, the
/// entries of one run and its dictionary blocks: [`Held::parse_first`].
pub const SECTION_FIRST: u64 = 5;
/// The bytes a first level ends with.
pub const FIRST_FOOT: usize = 12;
/// The last four bytes of a directory that ends with its first level.
pub const FIRST_MAGIC: &[u8; 4] = b"KRN1";

/// How many bytes the first level takes at the end of a directory, with its
/// foot, when the directory's last bytes `end` say it ends with one.
pub fn first_level_len(end: &[u8]) -> Option<usize> {
    let foot = end.len().checked_sub(FIRST_FOOT).map(|at| &end[at..])?;
    (&foot[8..] == FIRST_MAGIC).then(|| u32::from_le_bytes(foot[..4].try_into().expect("four bytes")) as usize + FIRST_FOOT)
}

/// Every character: what a block may hold when its index does not say.
pub const ANY_CHARS: u64 = u64::MAX;

/// Which characters `word` holds, a bit for each: the 26 letters whatever
/// their case, the ten digits, and one bit for every other byte.
///
/// A pattern with no fixed beginning can match anywhere in the dictionary.
/// Most terms of a log are identifiers out of digits and a few letters, and
/// the blocks that hold only those lack the letters a pattern such as
/// `*tion` names, so the pattern is looked for in a hundredth of the blocks.
pub fn chars_of(word: &[u8]) -> u64 {
    word.iter().fold(0, |held, &b| held | CHAR_BIT[b as usize])
}

/// The bit of each byte in [`chars_of`]. Looked up, not worked out: a writer
/// asks it of every byte of every term, and the bytes of an identifier are
/// digits and letters in no order a processor can guess.
const CHAR_BIT: [u64; 256] = {
    let mut bits = [1u64 << 36; 256];
    let mut b = 0usize;
    while b < 256 {
        let byte = b as u8;
        if byte.is_ascii_lowercase() {
            bits[b] = 1 << (byte - b'a');
        } else if byte.is_ascii_uppercase() {
            bits[b] = 1 << (byte - b'A');
        } else if byte.is_ascii_digit() {
            bits[b] = 1 << (26 + (byte - b'0'));
        }
        b += 1;
    }
    bits
};

/// The index of one row group.
#[derive(Debug, Clone)]
pub struct Group {
    pub first_row: u32,
    pub n_rows: u32,
    pub blocks: Vec<Block>,
    /// The terms that store postings or positions on their own, in order,
    /// when the directory lists them ([`SECTION_OWN`]).
    pub own: Option<Vec<OwnTerm>>,
    /// The last of its terms, when the directory says ([`SECTION_LAST`]).
    pub last_term: Option<Box<[u8]>>,
}

/// A term the directory lists, as its dictionary block describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnTerm {
    pub term: Box<[u8]>,
    pub entry: Entry,
}

/// What a reader keeps of an index: which block holds which terms.
#[derive(Debug, Clone)]
pub struct Directory {
    pub version: u8,
    pub n_rows: u32,
    /// The list of terms stored on their own holds every value of a column
    /// ([`VALUES_LISTED`]).
    pub values_listed: bool,
    pub groups: Vec<Group>,
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn uvarint(&mut self) -> Result<u64> {
        let (mut value, mut shift) = (0u64, 0);
        loop {
            let byte = *self.bytes.get(self.pos).context("index: truncated number")?;
            self.pos += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
            shift += 7;
            ensure!(shift <= 63, "index: number too long");
        }
    }

    fn u32(&mut self) -> Result<u32> {
        u32::try_from(self.uvarint()?).context("index: number out of range")
    }

    /// How many things follow, each of a byte at the least: more than there
    /// are bytes left is refused, before room is made for them.
    fn many(&mut self) -> Result<usize> {
        let n = self.uvarint()?;
        ensure!(n <= (self.bytes.len() - self.pos) as u64, "index: a count of {n} in {} bytes", self.bytes.len() - self.pos);
        Ok(n as usize)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(len).filter(|&end| end <= self.bytes.len()).context("index: truncated bytes")?;
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn le_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().expect("four bytes")))
    }
}

impl Directory {
    /// Parse the directory's bytes, as the trailer describes them.
    pub fn parse(bytes: &[u8], trailer: &Trailer) -> Result<Directory> {
        ensure!(bytes.len() as u64 == trailer.dir_len && crc32fast::hash(bytes) == trailer.dir_crc, "the index directory does not match its checksum");
        let mut c = Cursor { bytes, pos: 0 };
        let n_rows = c.u32()?;
        let n_groups = c.many()?;
        let mut groups = Vec::with_capacity(n_groups.min(1 << 16));
        // Where each group's long postings and long positions are.
        let mut long: Vec<(Range<u64>, Range<u64>)> = Vec::with_capacity(n_groups.min(1 << 16));
        for _ in 0..n_groups {
            let (first_row, rows) = (c.u32()?, c.u32()?);
            let sections = Sections::read(&mut c, trailer)?;
            let n_blocks = c.many()?;
            let mut blocks = Vec::with_capacity(n_blocks.min(1 << 20));
            for _ in 0..n_blocks {
                let (first_term, block) = read_block(&mut c, trailer.version, &sections)?;
                blocks.push(Block { first_term: first_term.into(), ..block });
            }
            groups.push(Group { first_row, n_rows: rows, blocks, own: None, last_term: None });
            long.push((sections.large.clone(), sections.own_positions.clone()));
        }
        // After the groups, sections that were added to the layout without
        // a new version: a tag, a length, and that many bytes. An index
        // written before a section existed ends here, and a section this
        // reader does not know is passed over.
        let mut flags = 0u64;
        while c.pos < bytes.len() {
            let (tag, len) = (c.uvarint()?, c.uvarint()? as usize);
            let section = c.take(len)?;
            if tag == SECTION_FLAGS {
                flags = Cursor { bytes: section, pos: 0 }.uvarint()?;
            } else if tag == SECTION_CHARS {
                let mut s = Cursor { bytes: section, pos: 0 };
                for block in groups.iter_mut().flat_map(|group: &mut Group| group.blocks.iter_mut()) {
                    block.chars = s.uvarint()?;
                }
                ensure!(s.pos == section.len(), "the index directory's table of characters does not match its blocks");
            } else if tag == SECTION_LAST {
                let mut s = Cursor { bytes: section, pos: 0 };
                for group in groups.iter_mut() {
                    let len = s.uvarint()? as usize;
                    let term: Box<[u8]> = s.take(len)?.into();
                    // A row group without a term has no last one.
                    group.last_term = (!term.is_empty()).then_some(term);
                }
                ensure!(s.pos == section.len(), "the index directory's last terms do not match its row groups");
            } else if tag == SECTION_OWN {
                let v4 = trailer.version >= 4;
                let mut s = Cursor { bytes: section, pos: 0 };
                for (group, (postings, positions)) in groups.iter_mut().zip(&long) {
                    let count = s.many()?;
                    let bitmap_len = group.n_rows.div_ceil(8);
                    // What is stored on its own lies in the order of the terms.
                    let mut at = (postings.start, positions.start);
                    let mut own: Vec<OwnTerm> = Vec::with_capacity(count.min(1 << 20));
                    for _ in 0..count {
                        let (term, entry) = read_listed(&mut s, v4, bitmap_len, &mut at, (postings.end, positions.end))?;
                        ensure!(own.last().is_none_or(|before| &*before.term < term), "the index directory lists terms out of order");
                        own.push(OwnTerm { term: term.into(), entry });
                    }
                    let (at, positions_at) = at;
                    ensure!(at == postings.end && positions_at == positions.end, "the index directory does not list every term stored on its own");
                    group.own = Some(own);
                }
                ensure!(s.pos == section.len(), "the index directory's list of terms does not match its row groups");
            }
        }
        Ok(Directory { version: trailer.version, n_rows, values_listed: flags & VALUES_LISTED != 0, groups })
    }

    /// Whether every word of a row is a term, however short, with its
    /// positions: what answers a phrase.
    pub fn positions(&self) -> bool {
        self.version >= 4
    }

    /// Bytes this directory holds in memory, roughly.
    pub fn resident_bytes(&self) -> usize {
        let listed = |g: &Group| g.own.iter().flatten().map(|t| t.term.len() + std::mem::size_of::<OwnTerm>()).sum::<usize>();
        let last = |g: &Group| g.last_term.as_ref().map_or(0, |term| term.len());
        self.groups.iter().map(|g| g.blocks.iter().map(|b| b.first_term.len() + std::mem::size_of::<Block>()).sum::<usize>() + listed(g) + last(g) + std::mem::size_of::<Group>()).sum()
    }
}

/// Where a row group's sections are in the index.
#[derive(Debug, Clone)]
struct Sections {
    dict: Range<u64>,
    postings: Range<u64>,
    /// The postings stored one by one.
    large: Range<u64>,
    /// Version 4: the positions stored one by one, and those blocks share.
    own_positions: Range<u64>,
    shared_positions: Range<u64>,
}

impl Sections {
    const NONE: Sections = Sections { dict: 0..0, postings: 0..0, large: 0..0, own_positions: 0..0, shared_positions: 0..0 };

    /// Read them as a directory gives them at the head of a row group.
    fn read(c: &mut Cursor, trailer: &Trailer) -> Result<Sections> {
        let (v3, v4) = (trailer.version >= 3, trailer.version >= 4);
        let mut section = |there: bool| -> Result<Range<u64>> {
            let (offset, len) = if there { (c.uvarint()?, c.uvarint()?) } else { (0, 0) };
            let end = offset.checked_add(len).filter(|&end| end <= trailer.dir_offset);
            Ok(offset..end.context("an index section lies outside the index")?)
        };
        let (dict, postings, large) = (section(true)?, section(true)?, section(v3)?);
        let (own_positions, shared_positions) = (section(v4)?, section(v4)?);
        Ok(Sections { dict, postings, large, own_positions, shared_positions })
    }
}

/// Read one block's entry of a directory: its first term, and the block
/// without it.
fn read_block<'a>(c: &mut Cursor<'a>, version: u8, sections: &Sections) -> Result<(&'a [u8], Block)> {
    let (v3, v4) = (version >= 3, version >= 4);
    let first_len = c.uvarint()? as usize;
    let first_term = c.take(first_len)?;
    let (offset, len, raw_len) = (c.uvarint()?, c.u32()?, c.u32()?);
    let (p_offset, p_len, p_raw_len) = (c.uvarint()?, c.u32()?, c.u32()?);
    let (l_offset, l_len) = if v3 { (c.uvarint()?, c.uvarint()?) } else { (0, 0) };
    let (s_offset, s_len, s_raw_len, o_offset, o_len) = if v4 { (c.uvarint()?, c.u32()?, c.u32()?, c.uvarint()?, c.uvarint()?) } else { (0, 0, 0, 0, 0) };
    let (p_crc, crc) = (c.le_u32()?, c.le_u32()?);
    let s_crc = if v4 { c.le_u32()? } else { 0 };
    let within = |section: &Range<u64>, offset: u64, len: u64| offset.checked_add(len).is_some_and(|end| end <= section.end - section.start);
    ensure!(
        within(&sections.dict, offset, u64::from(len)) && within(&sections.postings, p_offset, u64::from(p_len)) && within(&sections.large, l_offset, l_len),
        "an index block lies outside its section"
    );
    ensure!(within(&sections.shared_positions, s_offset, u64::from(s_len)) && within(&sections.own_positions, o_offset, o_len), "the positions of an index block lie outside their section");
    let block = Block {
        first_term: Box::default(),
        dict: Span { offset: sections.dict.start + offset, len, raw_len, crc },
        postings: Span { offset: sections.postings.start + p_offset, len: p_len, raw_len: p_raw_len, crc: p_crc },
        large: sections.large.start + l_offset..sections.large.start + l_offset + l_len,
        positions: Span { offset: sections.shared_positions.start + s_offset, len: s_len, raw_len: s_raw_len, crc: s_crc },
        large_positions: sections.own_positions.start + o_offset..sections.own_positions.start + o_offset + o_len,
        chars: ANY_CHARS,
    };
    Ok((first_term, block))
}

/// Read one term of a directory's list ([`SECTION_OWN`]): its bytes and its
/// entry. `at` is where the postings and the positions stored on their own
/// begin for it, and is moved past them; `end` is where those sections end.
fn read_listed<'a>(s: &mut Cursor<'a>, v4: bool, bitmap_len: u32, at: &mut (u64, u64), end: (u64, u64)) -> Result<(&'a [u8], Entry)> {
    let len = s.uvarint()? as usize;
    let term = s.take(len)?;
    let rows = s.u32()?;
    let flags = *s.take(1)?.first().expect("one byte");
    // Neither bit: a term listed for the rows that hold it, all of it where its block's terms share.
    ensure!(flags & !(OWN_POSTINGS | OWN_POSITIONS) == 0 && (v4 || flags & OWN_POSITIONS == 0), "the index directory lists a term in a way this reader does not know");
    let place = if flags & OWN_POSTINGS != 0 {
        let encoding = *s.take(1)?.first().expect("one byte");
        let (bytes, stored, crc) = (s.uvarint()?, s.uvarint()?, s.le_u32()?);
        let to = at.0.checked_add(stored).filter(|&to| to <= end.0).context("the index directory lists postings outside their section")?;
        let range = std::mem::replace(&mut at.0, to)..to;
        let raw_len = match encoding {
            ROWS => u32::try_from(bytes).context("index: postings too long")?,
            BITMAP => bitmap_len,
            other => bail!("index: postings encoded in a way this reader does not know ({other})"),
        };
        Place::Own { range, encoding, raw_len, crc }
    } else {
        let (offset, bytes) = (s.uvarint()? as usize, s.uvarint()? as usize);
        Place::Shared(offset..offset.checked_add(bytes).context("index: postings too long")?)
    };
    let positions = if !v4 {
        None
    } else if flags & OWN_POSITIONS != 0 {
        let (raw_len, stored, crc) = (s.u32()?, s.uvarint()?, s.le_u32()?);
        let to = at.1.checked_add(stored).filter(|&to| to <= end.1).context("the index directory lists positions outside their section")?;
        Some(PositionsPlace::Own { range: std::mem::replace(&mut at.1, to)..to, raw_len, crc })
    } else {
        let (offset, bytes) = (s.uvarint()? as usize, s.uvarint()? as usize);
        Some(PositionsPlace::Shared(offset..offset.checked_add(bytes).context("index: positions too long")?))
    };
    Ok((term, Entry { rows, place, positions }))
}

/// A directory as a reader keeps it between questions: what [`Directory`]
/// says, held as the bytes it is stored in and read out of them when asked.
///
/// A file of ten million rows of logs has three thousand dictionary blocks
/// and lists thirteen thousand terms. As a structure each, with its term
/// apart, they take 2 MB; as the directory stores them, 0.8 MB. A reader
/// keeps the directory of every file it has asked, so that is what a table
/// costs it in memory.
///
/// It can be held in less, [`Held::to_runs`]: of the blocks only the first
/// term of every [`RUN_BLOCKS`]th, 20 KB for such a file. What that leaves
/// out is read again from the file by the question that needs it: the
/// entries of the run of blocks a term sorts into, a few hundred bytes, and
/// with them the run's dictionary blocks, so that no round is added.
#[derive(Debug, Clone)]
pub struct Held {
    pub version: u8,
    pub n_rows: u32,
    /// The lists hold every value of a column ([`VALUES_LISTED`]).
    pub values_listed: bool,
    pub groups: Vec<HeldGroup>,
}

/// One row group of a [`Held`] directory.
#[derive(Debug, Clone)]
pub struct HeldGroup {
    /// The row group without its blocks and its list: what reading a
    /// block's bytes asks of a [`Group`], and its last term.
    pub head: Group,
    version: u8,
    sections: Sections,
    n_blocks: usize,
    /// Where the blocks' entries are in the index.
    entries_at: Range<u64>,
    blocks: Blocks,
    list: Option<Arc<List>>,
}

/// A directory held as runs keeps the first term of every this many blocks.
pub const RUN_BLOCKS: usize = 8;

#[derive(Debug, Clone)]
enum Blocks {
    /// Every block's entry as the directory stores it, where each starts,
    /// and the characters each block's words hold, where the directory says.
    All { entries: Arc<[u8]>, starts: Arc<[u32]>, chars: Option<Arc<[u64]>> },
    /// Of every [`RUN_BLOCKS`] blocks, where they are and the first term of
    /// the first: the terms one after another. And the entries of the runs
    /// that questions have read, which the next question about a term of
    /// one of them need not read again: [`HeldGroup::knowing`].
    Runs { marks: Arc<[RunMark]>, firsts: Arc<[u8]>, known: Arc<RunsRead>, state: RunState },
}

/// A run of blocks.
#[derive(Debug, Clone, Copy)]
struct RunMark {
    /// Where its first term starts among those kept.
    first: u32,
    /// Where its blocks' entries start among the row group's.
    entries: u32,
    /// Where its first dictionary block starts in the index.
    frames: u64,
    /// The characters its blocks' words hold between them.
    chars: u64,
}

/// The entries of runs of blocks, read for a question or known from an
/// earlier one: each run's bytes as the index stores them, and where each
/// of its blocks' entries starts in them. Shared, so that a directory that
/// comes to know one run more copies none of the others.
type RunsRead = HashMap<usize, Arc<(Box<[u8]>, Box<[u32]>)>>;

/// What a row group held as runs knows of the blocks within them.
#[derive(Debug, Clone)]
enum RunState {
    /// Nothing, as it is kept between questions.
    Kept,
    /// Nothing yet: it notes the runs whose blocks a question asks for.
    Asking(Arc<Mutex<BTreeSet<usize>>>),
    /// The entries of the runs read for a question, and whether a block of
    /// another run was asked for.
    Read { runs: Arc<RunsRead>, missed: Arc<AtomicBool> },
}

/// Every how many listed terms a held list can be entered at.
const LIST_STEP: usize = 16;

/// Where a held list can be entered: the start of a term's entry, and where
/// the postings and positions stored on their own begin for that term.
#[derive(Debug, Clone, Copy)]
struct Mark {
    at: u32,
    own: (u64, u64),
}

/// The terms a row group's directory lists.
#[derive(Debug)]
enum List {
    /// As the directory stores them, with a mark at every [`LIST_STEP`]th.
    Stored { bytes: Box<[u8]>, count: usize, marks: Box<[Mark]> },
    /// As terms: a list put together for one question.
    Terms(Vec<OwnTerm>),
}

/// The bytes of the term whose entry starts at `at`, in a stored list or
/// among the entries of blocks.
fn term_at(bytes: &[u8], at: usize) -> &[u8] {
    let mut s = Cursor { bytes, pos: at };
    let len = s.uvarint().expect("an entry read before") as usize;
    s.take(len).expect("an entry read before")
}

/// How many of `n` things in order, counted from the first, `before` holds
/// of: it holds of none after one it does not hold of.
fn count_while(n: usize, before: impl Fn(usize) -> bool) -> usize {
    let (mut low, mut high) = (0, n);
    while low < high {
        let middle = low + (high - low) / 2;
        if before(middle) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

/// Walks a list from one of its terms on: each term's bytes and its entry.
enum Walk<'a> {
    Stored { s: Cursor<'a>, left: usize, at: (u64, u64), end: (u64, u64), v4: bool, bitmap_len: u32 },
    Terms(std::slice::Iter<'a, OwnTerm>),
    Nothing,
}

impl<'a> Iterator for Walk<'a> {
    type Item = (&'a [u8], Entry);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Walk::Stored { s, left, at, end, v4, bitmap_len } => {
                *left = left.checked_sub(1)?;
                // Every term was read once when the directory was parsed.
                read_listed(s, *v4, *bitmap_len, at, *end).ok()
            }
            Walk::Terms(terms) => terms.next().map(|listed| (&*listed.term, listed.entry.clone())),
            Walk::Nothing => None,
        }
    }
}

/// Bytes a [`Held`] directory holds in memory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HeldBytes {
    pub all: usize,
    /// Of them, its lists of terms: what [`Held::forget_lists`] lets go of.
    pub lists: usize,
    /// Of them, what [`Held::to_runs`] lets go of.
    pub blocks: usize,
}

impl Held {
    /// Parse the directory's bytes, as the trailer describes them.
    pub fn parse(bytes: &[u8], trailer: &Trailer) -> Result<Held> {
        ensure!(bytes.len() as u64 == trailer.dir_len && crc32fast::hash(bytes) == trailer.dir_crc, "the index directory does not match its checksum");
        let mut c = Cursor { bytes, pos: 0 };
        let n_rows = c.u32()?;
        let n_groups = c.many()?;
        let mut groups: Vec<HeldGroup> = Vec::with_capacity(n_groups.min(1 << 16));
        let mut all_chars: Vec<Option<Vec<u64>>> = Vec::new();
        for _ in 0..n_groups {
            let (first_row, rows) = (c.u32()?, c.u32()?);
            let sections = Sections::read(&mut c, trailer)?;
            let n_blocks = c.many()?;
            let from = c.pos;
            let mut starts = Vec::with_capacity(n_blocks.min(1 << 20));
            for _ in 0..n_blocks {
                starts.push(u32::try_from(c.pos - from).context("index: a directory too long to keep")?);
                read_block(&mut c, trailer.version, &sections)?;
            }
            groups.push(HeldGroup {
                head: Group { first_row, n_rows: rows, blocks: Vec::new(), own: None, last_term: None },
                version: trailer.version,
                sections,
                n_blocks,
                entries_at: trailer.dir_offset + from as u64..trailer.dir_offset + c.pos as u64,
                blocks: Blocks::All { entries: bytes[from..c.pos].into(), starts: starts.into(), chars: None },
                list: None,
            });
            all_chars.push(None);
        }
        let mut flags = 0u64;
        while c.pos < bytes.len() {
            let (tag, len) = (c.uvarint()?, c.uvarint()? as usize);
            let section = c.take(len)?;
            let mut s = Cursor { bytes: section, pos: 0 };
            if tag == SECTION_FLAGS {
                flags = s.uvarint()?;
            } else if tag == SECTION_CHARS {
                for (group, chars) in groups.iter().zip(&mut all_chars) {
                    *chars = Some((0..group.n_blocks).map(|_| s.uvarint()).collect::<Result<_>>()?);
                }
                ensure!(s.pos == section.len(), "the index directory's table of characters does not match its blocks");
            } else if tag == SECTION_LAST {
                for group in groups.iter_mut() {
                    let len = s.uvarint()? as usize;
                    let term: Box<[u8]> = s.take(len)?.into();
                    group.head.last_term = (!term.is_empty()).then_some(term);
                }
                ensure!(s.pos == section.len(), "the index directory's last terms do not match its row groups");
            } else if tag == SECTION_OWN {
                for group in groups.iter_mut() {
                    let count = s.many()?;
                    let (from, end) = (s.pos, group.own_ends());
                    let mut at = group.own_starts();
                    let mut marks = Vec::with_capacity(count.min(1 << 20) / LIST_STEP + 1);
                    let mut before: Option<&[u8]> = None;
                    for i in 0..count {
                        if i % LIST_STEP == 0 {
                            marks.push(Mark { at: u32::try_from(s.pos - from).context("index: a directory too long to keep")?, own: at });
                        }
                        let (term, _) = read_listed(&mut s, trailer.version >= 4, group.head.n_rows.div_ceil(8), &mut at, end)?;
                        ensure!(before.is_none_or(|before| before < term), "the index directory lists terms out of order");
                        before = Some(term);
                    }
                    ensure!(at == end, "the index directory does not list every term stored on its own");
                    group.list = Some(Arc::new(List::Stored { bytes: section[from..s.pos].into(), count, marks: marks.into() }));
                }
                ensure!(s.pos == section.len(), "the index directory's list of terms does not match its row groups");
            }
        }
        for (group, said) in groups.iter_mut().zip(all_chars) {
            if let (Blocks::All { chars, .. }, Some(said)) = (&mut group.blocks, said) {
                *chars = Some(said.into());
            }
        }
        Ok(Held { version: trailer.version, n_rows, values_listed: flags & VALUES_LISTED != 0, groups })
    }

    /// The directory from its first level alone ([`SECTION_FIRST`]): held
    /// as runs and without its lists, as [`Held::parse`] gives it once
    /// [`Held::forget_lists`] and [`Held::to_runs`] have let go of the rest.
    /// `end` is the end of the directory, from the start of the first level
    /// or from before it. `None` when the directory does not end with a
    /// first level, or with one of runs of another length.
    pub fn parse_first(end: &[u8], trailer: &Trailer) -> Result<Option<Held>> {
        let Some(len) = first_level_len(end) else { return Ok(None) };
        ensure!(len <= end.len(), "the first level of the index directory is longer than what was read of it");
        let body = &end[end.len() - len..end.len() - FIRST_FOOT];
        let crc = u32::from_le_bytes(end[end.len() - 8..end.len() - 4].try_into().expect("four bytes"));
        ensure!(crc32fast::hash(body) == crc, "the first level of the index directory does not match its checksum");
        let mut c = Cursor { bytes: body, pos: 0 };
        if c.uvarint()? != RUN_BLOCKS as u64 {
            return Ok(None);
        }
        let n_rows = c.u32()?;
        let n_groups = c.many()?;
        let mut groups: Vec<HeldGroup> = Vec::with_capacity(n_groups.min(1 << 16));
        for _ in 0..n_groups {
            let (first_row, rows) = (c.u32()?, c.u32()?);
            let sections = Sections::read(&mut c, trailer)?;
            let n_blocks = c.uvarint()? as usize;
            let (from, len) = (c.uvarint()?, c.uvarint()?);
            let to = from.checked_add(len).filter(|&to| to <= trailer.dir_len).context("the entries of an index directory's blocks lie outside it")?;
            let last_len = c.uvarint()? as usize;
            let last: Box<[u8]> = c.take(last_len)?.into();
            let n_runs = n_blocks.div_ceil(RUN_BLOCKS);
            let mut marks: Vec<RunMark> = Vec::with_capacity(n_runs.min(body.len() - c.pos));
            let mut firsts: Vec<u8> = Vec::new();
            for _ in 0..n_runs {
                let term_len = c.uvarint()? as usize;
                let term = c.take(term_len)?;
                let (entries, frames, chars) = (c.u32()?, c.uvarint()?, c.uvarint()?);
                ensure!(
                    u64::from(entries) < len && frames <= sections.dict.end - sections.dict.start && marks.last().is_none_or(|before| before.entries < entries),
                    "a run of index blocks lies outside its section"
                );
                marks.push(RunMark { first: u32::try_from(firsts.len()).context("index: a directory too long to keep")?, entries, frames: sections.dict.start + frames, chars });
                firsts.extend_from_slice(term);
            }
            groups.push(HeldGroup {
                head: Group { first_row, n_rows: rows, blocks: Vec::new(), own: None, last_term: (!last.is_empty()).then_some(last) },
                version: trailer.version,
                sections,
                n_blocks,
                entries_at: trailer.dir_offset + from..trailer.dir_offset + to,
                blocks: Blocks::Runs { marks: marks.into(), firsts: firsts.into(), known: Arc::default(), state: RunState::Kept },
                list: None,
            });
        }
        ensure!(c.pos == body.len(), "the first level of the index directory does not match its row groups");
        Ok(Some(Held { version: trailer.version, n_rows, values_listed: false, groups }))
    }

    /// A directory of one row group of `n_rows` rows that lists `terms`, in
    /// order, and holds one block that every term sorts into and that holds
    /// nothing: every term there is to ask about is in the list.
    pub fn of_terms(version: u8, n_rows: u32, terms: Vec<OwnTerm>) -> Held {
        // An entry of nothing: no first term, and every number zero.
        let numbers = match version {
            4.. => 13,
            3 => 8,
            _ => 6,
        };
        let entry = vec![0u8; 1 + numbers + if version >= 4 { 12 } else { 8 }];
        let group = HeldGroup {
            head: Group { first_row: 0, n_rows, blocks: Vec::new(), own: None, last_term: None },
            version,
            sections: Sections::NONE,
            n_blocks: 1,
            entries_at: 0..0,
            blocks: Blocks::All { entries: entry.into(), starts: Arc::new([0]), chars: None },
            list: Some(Arc::new(List::Terms(terms))),
        };
        Held { version, n_rows, values_listed: true, groups: vec![group] }
    }

    /// Whether every word of a row is a term, however short, with its
    /// positions: what answers a phrase.
    pub fn positions(&self) -> bool {
        self.version >= 4
    }

    /// Bytes this directory holds in memory.
    pub fn resident_bytes(&self) -> HeldBytes {
        let mut held = HeldBytes::default();
        for group in &self.groups {
            let lists = group.list_bytes();
            let (blocks, as_runs) = group.block_bytes();
            held.all += lists + blocks + group.head.last_term.as_ref().map_or(0, |term| term.len()) + std::mem::size_of::<HeldGroup>();
            held.lists += lists;
            held.blocks += blocks.saturating_sub(as_runs);
        }
        held
    }

    /// Let go of the lists of terms: a term is then found in its block, and
    /// a value the lists lacked is no longer known to be in no row.
    pub fn forget_lists(&mut self) {
        for group in &mut self.groups {
            group.list = None;
        }
        self.values_listed = false;
    }

    /// Let go of what the directory says of the characters in each block:
    /// every block may then hold any word.
    pub fn forget_chars(&mut self) {
        for group in &mut self.groups {
            match &mut group.blocks {
                Blocks::All { chars, .. } => *chars = None,
                Blocks::Runs { marks, .. } => *marks = marks.iter().map(|mark| RunMark { chars: ANY_CHARS, ..*mark }).collect(),
            }
        }
    }

    /// Whether the blocks are held as runs, see [`Held::to_runs`].
    pub fn in_runs(&self) -> bool {
        self.groups.iter().any(|group| matches!(group.blocks, Blocks::Runs { .. }))
    }

    /// Let go of the blocks' entries but for the first term of every
    /// [`RUN_BLOCKS`]th and where it is. A question then reads the entries
    /// of the runs it needs: [`Held::asking`], [`HeldGroup::asked`],
    /// [`HeldGroup::run_places`] and [`HeldGroup::with_runs`]. Of a
    /// directory held as runs already, it lets go of the entries questions
    /// have read.
    pub fn to_runs(&mut self) {
        for group in &mut self.groups {
            if let Blocks::Runs { known, .. } = &mut group.blocks {
                if !known.is_empty() {
                    *known = Arc::default();
                }
                continue;
            }
            let Blocks::All { entries, starts, chars } = &group.blocks else { continue };
            let mut marks = Vec::with_capacity(group.n_blocks.div_ceil(RUN_BLOCKS));
            let mut firsts: Vec<u8> = Vec::new();
            for from in (0..group.n_blocks).step_by(RUN_BLOCKS) {
                let to = (from + RUN_BLOCKS).min(group.n_blocks);
                marks.push(RunMark {
                    first: firsts.len() as u32,
                    entries: starts[from],
                    frames: group.block(from).dict.offset,
                    chars: chars.as_ref().map_or(ANY_CHARS, |chars| chars[from..to].iter().fold(0, |all, held| all | held)),
                });
                firsts.extend_from_slice(term_at(entries, starts[from] as usize));
            }
            group.blocks = Blocks::Runs { marks: marks.into(), firsts: firsts.into(), known: Arc::default(), state: RunState::Kept };
        }
    }

    /// The same directory for one question, which notes the runs whose
    /// blocks are asked for, where the blocks are held as runs.
    pub fn asking(&self) -> Held {
        let mut asking = self.clone();
        for group in &mut asking.groups {
            if let Blocks::Runs { state, .. } = &mut group.blocks {
                *state = RunState::Asking(Arc::default());
            }
        }
        asking
    }
}

impl HeldGroup {
    pub fn n_blocks(&self) -> usize {
        self.n_blocks
    }

    /// Where the postings and positions stored on their own begin, and end.
    fn own_starts(&self) -> (u64, u64) {
        (self.sections.large.start, self.sections.own_positions.start)
    }

    fn own_ends(&self) -> (u64, u64) {
        (self.sections.large.end, self.sections.own_positions.end)
    }

    /// A block of nothing, where a block is not known.
    fn no_block() -> Block {
        let nothing = Span { offset: 0, len: 0, raw_len: 0, crc: 0 };
        Block { first_term: Box::default(), dict: nothing, postings: nothing, large: 0..0, positions: nothing, large_positions: 0..0, chars: ANY_CHARS }
    }

    /// The block whose entry starts at `at` in `entries`, without its first term.
    fn block_at(&self, entries: &[u8], at: usize, chars: u64) -> Block {
        let mut c = Cursor { bytes: entries, pos: at };
        let (_, block) = read_block(&mut c, self.version, &self.sections).expect("an entry read before");
        Block { chars, ..block }
    }

    /// The first term of run `m`.
    fn run_first<'a>(marks: &[RunMark], firsts: &'a [u8], m: usize) -> &'a [u8] {
        &firsts[marks[m].first as usize..marks.get(m + 1).map_or(firsts.len(), |next| next.first as usize)]
    }

    /// The blocks of run `m`.
    pub fn run_blocks(&self, m: usize) -> Range<usize> {
        (m * RUN_BLOCKS).min(self.n_blocks)..((m + 1) * RUN_BLOCKS).min(self.n_blocks)
    }

    /// The first term of block `b`, where it is held: of every block, or of
    /// the first of each run and of the blocks of the runs read.
    pub fn first_term(&self, b: usize) -> Option<&[u8]> {
        match &self.blocks {
            Blocks::All { entries, starts, .. } => Some(term_at(entries, starts[b] as usize)),
            Blocks::Runs { marks, firsts, known, state } => match Self::entries_of(known, state, b / RUN_BLOCKS) {
                Some((entries, starts)) => Some(term_at(entries, starts[b % RUN_BLOCKS] as usize)),
                None => (b % RUN_BLOCKS == 0).then(|| Self::run_first(marks, firsts, b / RUN_BLOCKS)),
            },
        }
    }

    /// Block `b`, without its first term. Where the blocks are held as runs
    /// it is a block of nothing unless its run was read for the question:
    /// a directory that is [`Held::asking`] notes the run, and one with the
    /// runs read notes that it lacks one, [`HeldGroup::missed`].
    pub fn block(&self, b: usize) -> Block {
        match &self.blocks {
            Blocks::All { entries, starts, chars } => self.block_at(entries, starts[b] as usize, chars.as_ref().map_or(ANY_CHARS, |chars| chars[b])),
            Blocks::Runs { marks, known, state, .. } => {
                let m = b / RUN_BLOCKS;
                if let Some((entries, at)) = Self::entries_of(known, state, m).and_then(|(entries, starts)| Some((entries, *starts.get(b % RUN_BLOCKS)?))) {
                    return self.block_at(entries, at as usize, marks[m].chars);
                }
                match state {
                    RunState::Kept => {}
                    RunState::Asking(asked) => {
                        asked.lock().expect("runs asked for").insert(m);
                    }
                    RunState::Read { missed, .. } => missed.store(true, Relaxed),
                }
                Self::no_block()
            }
        }
    }

    /// Whether a word that holds every one of `chars` can be in block `b`.
    /// Held as runs, the directory says it of the run and not of the block.
    pub fn may_hold(&self, b: usize, chars: u64) -> bool {
        match &self.blocks {
            Blocks::All { chars: held, .. } => held.as_ref().is_none_or(|held| held[b] & chars == chars),
            Blocks::Runs { marks, .. } => marks[b / RUN_BLOCKS].chars & chars == chars,
        }
    }

    /// How many blocks, counted from the first, have a first term `before`
    /// holds of, when it holds of none after one it does not hold of; and
    /// whether that is the number of the blocks or of whole runs times
    /// [`RUN_BLOCKS`], the blocks within the last of them not being known.
    fn blocks_while(&self, before: impl Fn(&[u8]) -> bool) -> (usize, bool) {
        match &self.blocks {
            Blocks::All { entries, starts, .. } => (count_while(self.n_blocks, |b| before(term_at(entries, starts[b] as usize))), true),
            Blocks::Runs { marks, firsts, known, state } => {
                let Some(m) = count_while(marks.len(), |m| before(Self::run_first(marks, firsts, m))).checked_sub(1) else { return (0, true) };
                match Self::entries_of(known, state, m) {
                    Some((entries, starts)) => (m * RUN_BLOCKS + count_while(starts.len(), |j| before(term_at(entries, starts[j] as usize))), true),
                    None => (m * RUN_BLOCKS + 1, false),
                }
            }
        }
    }

    /// The one block that can hold `term`, as [`Group::block_for`] says.
    /// Held as runs, and the term's run not read, it is the first block of
    /// the run: the number stands for the run, and [`HeldGroup::block`]
    /// says nothing of it.
    pub fn block_for(&self, term: &[u8]) -> Option<usize> {
        if self.head.last_term.as_deref().is_some_and(|last| term > last) {
            return None;
        }
        self.blocks_while(|first| first <= term).0.checked_sub(1)
    }

    /// The blocks that can hold a term starting with `prefix`. Held as
    /// runs, a run not read is among them whole.
    pub fn blocks_for_prefix(&self, prefix: &[u8]) -> Range<usize> {
        if self.head.last_term.as_deref().is_some_and(|last| prefix > last) {
            return 0..0;
        }
        let start = self.blocks_while(|first| first <= prefix).0.saturating_sub(1);
        let end = match self.blocks_while(|first| first <= prefix || first.starts_with(prefix)) {
            (end, true) => end,
            // To the end of the run whose first block it stands for.
            (end, false) => (end - 1 + RUN_BLOCKS).min(self.n_blocks),
        };
        start..end.max(start)
    }

    /// The blocks that can hold a term from `from` on that comes before
    /// `to`. Held as runs, a run not read is among them whole.
    pub fn blocks_between(&self, from: &[u8], to: &[u8]) -> Range<usize> {
        if from >= to || self.head.last_term.as_deref().is_some_and(|last| from > last) {
            return 0..0;
        }
        let start = self.blocks_while(|first| first <= from).0.saturating_sub(1);
        let end = match self.blocks_while(|first| first < to) {
            (end, true) => end,
            // To the end of the run whose first block it stands for.
            (end, false) => (end - 1 + RUN_BLOCKS).min(self.n_blocks),
        };
        start..end.max(start)
    }

    /// The runs whose blocks were asked for, of a directory that is
    /// [`Held::asking`].
    pub fn asked(&self) -> Vec<usize> {
        match &self.blocks {
            Blocks::Runs { state: RunState::Asking(asked), .. } => asked.lock().expect("runs asked for").iter().copied().collect(),
            _ => Vec::new(),
        }
    }

    /// Where run `m` is in the index: its blocks' entries in the directory,
    /// and its dictionary blocks with what lies between them, which in the
    /// newer layouts is the postings each block's terms share. The second
    /// is empty where the blocks do not lie in order.
    pub fn run_places(&self, m: usize) -> (Range<u64>, Range<u64>) {
        let Blocks::Runs { marks, .. } = &self.blocks else { return (0..0, 0..0) };
        let entries = self.entries_at.start + u64::from(marks[m].entries)..marks.get(m + 1).map_or(self.entries_at.end, |next| self.entries_at.start + u64::from(next.entries));
        let frames = marks[m].frames..marks.get(m + 1).map_or(self.sections.dict.end, |next| next.frames);
        (entries, if frames.start < frames.end { frames } else { 0..0 })
    }

    /// The entries of run `m` where they are at hand: read for the
    /// question, or known from an earlier one.
    fn entries_of<'a>(known: &'a RunsRead, state: &'a RunState, m: usize) -> Option<&'a (Box<[u8]>, Box<[u32]>)> {
        let read = match state {
            RunState::Read { runs, .. } => runs.get(&m),
            _ => None,
        };
        read.or_else(|| known.get(&m)).map(|run| &**run)
    }

    /// Where each block's entry starts in `entries`, the entries of run `m`
    /// as the index stores them at [`HeldGroup::run_places`].
    fn run_starts(&self, marks: &[RunMark], firsts: &[u8], m: usize, entries: &[u8]) -> Result<Box<[u32]>> {
        ensure!(m < marks.len(), "index: a run of blocks the directory does not have");
        let mut c = Cursor { bytes: entries, pos: 0 };
        let mut starts = Vec::with_capacity(RUN_BLOCKS);
        for _ in self.run_blocks(m) {
            starts.push(c.pos as u32);
            read_block(&mut c, self.version, &self.sections)?;
        }
        // Not what the directory held there when it was read whole.
        ensure!(c.pos == entries.len() && term_at(entries, 0) == Self::run_first(marks, firsts, m), "index: the entries of a run of blocks are not what the directory said");
        Ok(starts.into())
    }

    /// The same row group with the entries of the runs in `read`, each as
    /// the index stores them at [`HeldGroup::run_places`]: for one question.
    pub fn with_runs<'a>(&self, read: impl IntoIterator<Item = (usize, &'a [u8])>) -> Result<HeldGroup> {
        let Blocks::Runs { marks, firsts, known, .. } = &self.blocks else { return Ok(self.clone()) };
        let mut runs = RunsRead::new();
        for (m, entries) in read {
            runs.insert(m, Arc::new((entries.into(), self.run_starts(marks, firsts, m, entries)?)));
        }
        Ok(HeldGroup { blocks: Blocks::Runs { marks: marks.clone(), firsts: firsts.clone(), known: known.clone(), state: RunState::Read { runs: Arc::new(runs), missed: Arc::default() } }, ..self.clone() })
    }

    /// The same row group as it is kept between questions, knowing from
    /// now on the entries of the runs in `read` as well: a later question
    /// about a term of one of them asks for the term's block and not for
    /// the run. [`Held::to_runs`] lets go of them again.
    pub fn knowing<'a>(&self, read: impl IntoIterator<Item = (usize, &'a [u8])>) -> Result<HeldGroup> {
        let Blocks::Runs { marks, firsts, known, .. } = &self.blocks else { return Ok(self.clone()) };
        let mut all: RunsRead = (**known).clone();
        for (m, entries) in read {
            all.insert(m, Arc::new((entries.into(), self.run_starts(marks, firsts, m, entries)?)));
        }
        Ok(HeldGroup { blocks: Blocks::Runs { marks: marks.clone(), firsts: firsts.clone(), known: Arc::new(all), state: RunState::Kept }, ..self.clone() })
    }

    /// Note that block `b` will be asked for, in a directory that is
    /// [`Held::asking`], unless the entries of its run are known.
    pub fn note(&self, b: usize) {
        if let Blocks::Runs { known, state: RunState::Asking(asked), .. } = &self.blocks {
            if !known.contains_key(&(b / RUN_BLOCKS)) {
                asked.lock().expect("runs asked for").insert(b / RUN_BLOCKS);
            }
        }
    }

    /// Whether a block was asked for whose run was not read for the
    /// question: what was answered about it is not to be relied on.
    pub fn missed(&self) -> bool {
        matches!(&self.blocks, Blocks::Runs { state: RunState::Read { missed, .. }, .. } if missed.load(Relaxed))
    }

    /// Whether the directory lists the terms that store postings or
    /// positions on their own, and the list is held.
    pub fn listed(&self) -> bool {
        self.list.is_some()
    }

    /// The list from the first term on that can be `term` or follow it.
    fn walk_from(&self, term: &[u8]) -> Walk<'_> {
        match self.list.as_deref() {
            None => Walk::Nothing,
            Some(List::Terms(terms)) => Walk::Terms(terms[terms.partition_point(|listed| &*listed.term < term)..].iter()),
            Some(List::Stored { bytes, count, marks }) => {
                // The last mark at or before the term, or the first.
                let m = marks.partition_point(|mark| term_at(bytes, mark.at as usize) <= term).saturating_sub(1);
                match marks.get(m) {
                    Some(mark) => Walk::Stored { s: Cursor { bytes, pos: mark.at as usize }, left: count - m * LIST_STEP, at: mark.own, end: self.own_ends(), v4: self.version >= 4, bitmap_len: self.head.n_rows.div_ceil(8) },
                    None => Walk::Nothing,
                }
            }
        }
    }

    /// What the directory alone says of `term`, as [`Group::own_entry`] does.
    pub fn own_entry(&self, term: &[u8]) -> Option<Entry> {
        self.walk_from(term).take_while(|(listed, _)| *listed <= term).find(|(listed, _)| *listed == term).map(|(_, entry)| entry)
    }

    /// The terms starting with `prefix` that the directory lists.
    pub fn own_with_prefix<'a>(&'a self, prefix: &'a [u8]) -> impl Iterator<Item = (&'a [u8], Entry)> + 'a {
        self.walk_from(prefix).skip_while(move |(listed, _)| *listed < prefix).take_while(move |(listed, _)| listed.starts_with(prefix))
    }

    /// The terms from `from` on that come before `to`, of those the
    /// directory lists.
    pub fn own_between<'a>(&'a self, from: &'a [u8], to: &'a [u8]) -> impl Iterator<Item = (&'a [u8], Entry)> + 'a {
        self.walk_from(from).skip_while(move |(listed, _)| *listed < from).take_while(move |(listed, _)| *listed < to)
    }

    /// Every term the directory lists, in order.
    pub fn own_terms(&self) -> impl Iterator<Item = (&[u8], Entry)> + '_ {
        self.walk_from(&[])
    }

    /// Bytes the list of terms holds in memory.
    fn list_bytes(&self) -> usize {
        match self.list.as_deref() {
            None => 0,
            Some(List::Stored { bytes, marks, .. }) => bytes.len() + std::mem::size_of_val(&**marks),
            Some(List::Terms(terms)) => terms.iter().map(|listed| listed.term.len() + std::mem::size_of::<OwnTerm>()).sum(),
        }
    }

    /// Bytes held of the blocks, and what they would be held as runs.
    fn block_bytes(&self) -> (usize, usize) {
        match &self.blocks {
            Blocks::All { entries, starts, chars } => {
                let firsts: usize = (0..self.n_blocks).step_by(RUN_BLOCKS).map(|b| term_at(entries, starts[b] as usize).len()).sum();
                (entries.len() + 4 * starts.len() + 8 * chars.as_ref().map_or(0, |chars| chars.len()), firsts + self.n_blocks.div_ceil(RUN_BLOCKS) * std::mem::size_of::<RunMark>())
            }
            Blocks::Runs { marks, firsts, known, .. } => {
                let held = firsts.len() + std::mem::size_of_val(&**marks);
                // What questions have read of the runs: let go of first.
                let learned: usize = known.values().map(|run| run.0.len() + 4 * run.1.len() + 64).sum();
                (held + learned, held)
            }
        }
    }

    /// What the group is made of: blocks and the bytes held of their first
    /// terms, terms listed and the bytes of those.
    pub fn shape(&self) -> [u64; 4] {
        let first: u64 = match &self.blocks {
            Blocks::All { entries, starts, .. } => starts.iter().map(|&at| term_at(entries, at as usize).len() as u64).sum(),
            Blocks::Runs { firsts, .. } => firsts.len() as u64,
        };
        let (listed, bytes) = self.walk_from(&[]).fold((0u64, 0u64), |(n, bytes), (term, _)| (n + 1, bytes + term.len() as u64));
        [self.n_blocks as u64, first, listed, bytes]
    }
}

impl Entry {
    /// Whether the entry places anything in what its block's terms share:
    /// its block is then needed to read it.
    pub fn shares(&self) -> bool {
        matches!(self.place, Place::Shared(_)) || matches!(self.positions, Some(PositionsPlace::Shared(_)))
    }
}

impl Group {
    /// The one block that can hold `term`: none when it comes before the
    /// first term of the row group or, where the directory says which that
    /// is, after the last.
    pub fn block_for(&self, term: &[u8]) -> Option<usize> {
        if self.last_term.as_deref().is_some_and(|last| term > last) {
            return None;
        }
        self.block_at(term)
    }

    /// The last block that starts at or before `term`: blocks are in term order.
    fn block_at(&self, term: &[u8]) -> Option<usize> {
        self.blocks.partition_point(|b| &*b.first_term <= term).checked_sub(1)
    }

    /// What the directory alone says of `term`: its entry, as its dictionary
    /// block has it, when the directory lists the terms that store postings
    /// or positions on their own and this is one. A term it lists is in the
    /// row group; one it does not list may be, with what its block's terms
    /// share.
    pub fn own_entry(&self, term: &[u8]) -> Option<Entry> {
        let own = self.own.as_ref()?;
        let at = own.binary_search_by(|listed| (*listed.term).cmp(term)).ok()?;
        Some(own[at].entry.clone())
    }

    /// The terms starting with `prefix` that the directory lists.
    pub fn own_with_prefix<'a>(&'a self, prefix: &'a [u8]) -> impl Iterator<Item = &'a OwnTerm> + 'a {
        let own = self.own.as_deref().unwrap_or_default();
        let start = own.partition_point(|listed| &*listed.term < prefix);
        own[start..].iter().take_while(move |listed| listed.term.starts_with(prefix))
    }

    /// The blocks that can hold a term starting with `prefix`.
    pub fn blocks_for_prefix(&self, prefix: &[u8]) -> Range<usize> {
        // A term that starts with the prefix is at or after it, and none is
        // after the last.
        if self.last_term.as_deref().is_some_and(|last| prefix > last) {
            return 0..0;
        }
        let start = self.block_at(prefix).unwrap_or(0);
        // Every term of a later block is at least that block's first term.
        let end = self.blocks.partition_point(|b| &*b.first_term <= prefix || b.first_term.starts_with(prefix));
        start..end.max(start)
    }
}

/// Where a term's postings are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    /// Within the postings its block's terms share, once decompressed.
    Shared(Range<usize>),
    /// On its own: these bytes of the index, which decompress to `raw_len`
    /// bytes with this checksum, encoded as `encoding` says.
    Own { range: Range<u64>, encoding: u8, raw_len: u32, crc: u32 },
}

/// Where a term's positions are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PositionsPlace {
    /// Within the positions its block's terms share, once decompressed.
    Shared(Range<usize>),
    /// On their own: these bytes of the index, one frame or more, which
    /// decompress to `raw_len` bytes with this checksum.
    Own { range: Range<u64>, raw_len: u32, crc: u32 },
}

impl PositionsPlace {
    /// The term's positions as numbers. `bytes` is what the place names: the
    /// block's shared positions decompressed, or the term's own as stored.
    pub fn open<'a>(&self, bytes: &'a [u8]) -> Result<Cow<'a, [u8]>> {
        match self {
            PositionsPlace::Shared(range) => Ok(Cow::Borrowed(bytes.get(range.clone()).context("index: positions outside their block")?)),
            PositionsPlace::Own { range, raw_len, crc } => {
                ensure!(bytes.len() as u64 == range.end - range.start, "index: a term's positions were read short");
                let raw = unzstd(bytes, *raw_len as usize).context("decompress a term's positions")?;
                ensure!(raw.len() == *raw_len as usize && crc32fast::hash(&raw) == *crc, "a term's positions do not match their checksum");
                Ok(Cow::Owned(raw))
            }
        }
    }
}

/// Walks a term's positions a row at a time, in the order of its rows.
///
/// Each is one LEB128 number: twice the position, plus one when it is the
/// term's first in a row.
pub struct RowPositions<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> RowPositions<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        RowPositions { bytes, at: 0 }
    }

    #[inline(always)]
    fn number(&mut self) -> Result<u32> {
        let (mut value, mut shift) = (0u32, 0);
        loop {
            let Some(&byte) = self.bytes.get(self.at) else { bail!("index: positions end early") };
            self.at += 1;
            value |= u32::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
            shift += 7;
            ensure!(shift <= 28, "index: a position is too long");
        }
    }

    /// Call `f` with each position the term has in its next row, ascending.
    #[inline(always)]
    pub fn row(&mut self, mut f: impl FnMut(u32)) -> Result<()> {
        let first = self.number()?;
        ensure!(first & 1 == 1, "index: the positions of a row do not begin where they should");
        f(first >> 1);
        // The low bit of a number is in its first byte.
        while self.bytes.get(self.at).is_some_and(|byte| byte & 1 == 0) {
            f(self.number()? >> 1);
        }
        Ok(())
    }

    /// Pass by the positions the term has in its next `rows` rows.
    ///
    /// A row begins at each number with its low bit set, and nearly every
    /// number is one byte: so eight bytes at a time are looked at, and the
    /// rows that begin in them counted, wherever none of the eight continues
    /// a number.
    pub fn skip(&mut self, rows: u32) -> Result<()> {
        if rows == 0 {
            return Ok(());
        }
        const CONTINUES: u64 = 0x8080_8080_8080_8080;
        const BEGINS: u64 = 0x0101_0101_0101_0101;
        ensure!(self.bytes.get(self.at).is_some_and(|byte| byte & 1 == 1), "index: the positions of a row do not begin where they should");
        // The rows still to find the beginning of: the one stood at, those
        // passed by, and the one to stop at.
        let mut left = u64::from(rows) + 1;
        // Always the first byte of a number.
        let mut at = self.at;
        while at < self.bytes.len() {
            if let Some(eight) = self.bytes.get(at..at + 8) {
                let eight = u64::from_le_bytes(eight.try_into().expect("eight bytes"));
                if eight & CONTINUES == 0 {
                    let begin = eight & BEGINS;
                    let begun = u64::from(begin.count_ones());
                    if begun < left {
                        left -= begun;
                        at += 8;
                        continue;
                    }
                    // The row to stop at begins among these eight.
                    for i in 0..8 {
                        if begin >> (8 * i) & 1 == 1 {
                            left -= 1;
                            if left == 0 {
                                self.at = at + i;
                                return Ok(());
                            }
                        }
                    }
                    unreachable!("a row counted among eight bytes begins at one of them");
                }
            }
            // One number, however many bytes it is.
            if self.bytes[at] & 1 == 1 {
                left -= 1;
                if left == 0 {
                    self.at = at;
                    return Ok(());
                }
            }
            let mut length = 1;
            while self.bytes.get(at + length - 1).is_some_and(|byte| *byte >= 0x80) {
                length += 1;
                ensure!(length <= 5, "index: a position is too long");
            }
            ensure!(at + length <= self.bytes.len(), "index: positions end early");
            at += length;
        }
        // The last of the rows passed by was the term's last.
        ensure!(left == 1, "index: positions end early");
        self.at = at;
        Ok(())
    }

    /// Whether every row's positions have been walked.
    pub fn finished(&self) -> bool {
        self.at == self.bytes.len()
    }
}

/// One term of a dictionary block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// Rows of the row group holding the term.
    pub rows: u32,
    pub place: Place,
    /// In an index that keeps them.
    pub positions: Option<PositionsPlace>,
}

/// Walks the terms of a decompressed dictionary block, in order. The block
/// is borrowed or owned, as the caller holds it.
pub struct Terms<B: AsRef<[u8]>> {
    raw: B,
    pos: usize,
    left: u64,
    term: Vec<u8>,
    v3: bool,
    v4: bool,
    /// Bytes of a bitmap of the row group.
    bitmap_len: u32,
    /// Where the next shared postings start, and the next stored on their own.
    shared_at: usize,
    own_at: u64,
    own_end: u64,
    /// The same for positions.
    positions_shared_at: usize,
    positions_own_at: u64,
    positions_own_end: u64,
}

impl<B: AsRef<[u8]>> Terms<B> {
    /// `raw` is `block`'s dictionary block, decompressed, in an index of
    /// `version`; `group` is the row group it belongs to.
    pub fn new(raw: B, version: u8, group: &Group, block: &Block) -> Result<Terms<B>> {
        let mut cursor = Cursor { bytes: raw.as_ref(), pos: 0 };
        let left = cursor.uvarint()?;
        let pos = cursor.pos;
        Ok(Terms {
            raw,
            pos,
            left,
            term: Vec::new(),
            v3: version >= 3,
            v4: version >= 4,
            bitmap_len: group.n_rows.div_ceil(8),
            shared_at: 0,
            own_at: block.large.start,
            own_end: block.large.end,
            positions_shared_at: 0,
            positions_own_at: block.large_positions.start,
            positions_own_end: block.large_positions.end,
        })
    }

    /// Step to the next term. Its bytes are [`Terms::term`] until the next call.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Entry>> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        let mut cursor = Cursor { bytes: self.raw.as_ref(), pos: self.pos };
        let shared = cursor.uvarint()? as usize;
        ensure!(shared <= self.term.len(), "index: a term shares more than the term before it has");
        let rest_len = cursor.uvarint()? as usize;
        let rest = cursor.take(rest_len)?;
        self.term.truncate(shared);
        self.term.extend_from_slice(rest);
        let rows = cursor.u32()?;
        let length = cursor.uvarint()?;
        let (own, bytes) = if self.v3 { (length & 1 == 1, length >> 1) } else { (false, length) };
        let place = if own {
            let encoding = *cursor.take(1)?.first().expect("one byte");
            let stored = cursor.uvarint()?;
            let crc = cursor.le_u32()?;
            let range = self.own_at..self.own_at + stored;
            ensure!(range.end <= self.own_end, "index: a term's postings lie outside its block's");
            self.own_at = range.end;
            let raw_len = match encoding {
                ROWS => u32::try_from(bytes).context("index: postings too long")?,
                BITMAP => self.bitmap_len,
                other => bail!("index: postings encoded in a way this reader does not know ({other})"),
            };
            Place::Own { range, encoding, raw_len, crc }
        } else {
            let range = self.shared_at..self.shared_at + bytes as usize;
            self.shared_at = range.end;
            Place::Shared(range)
        };
        let positions = if self.v4 {
            let length = cursor.uvarint()?;
            let bytes = length >> 1;
            Some(if length & 1 == 1 {
                let stored = cursor.uvarint()?;
                let crc = cursor.le_u32()?;
                let range = self.positions_own_at..self.positions_own_at + stored;
                ensure!(range.end <= self.positions_own_end, "index: a term's positions lie outside its block's");
                self.positions_own_at = range.end;
                PositionsPlace::Own { range, raw_len: u32::try_from(bytes).context("index: positions too long")?, crc }
            } else {
                let range = self.positions_shared_at..self.positions_shared_at + bytes as usize;
                self.positions_shared_at = range.end;
                PositionsPlace::Shared(range)
            })
        } else {
            None
        };
        self.pos = cursor.pos;
        Ok(Some(Entry { rows, place, positions }))
    }

    pub fn term(&self) -> &[u8] {
        &self.term
    }
}

/// A term's rows as differences.
pub const ROWS: u8 = crate::index::SEG3_ROWS;
/// A term's rows as one bit per row of the row group.
pub const BITMAP: u8 = crate::index::SEG3_BITMAP;

/// Find `term` in `block`'s decompressed dictionary block.
pub fn find(raw: &[u8], version: u8, group: &Group, block: &Block, term: &[u8]) -> Result<Option<Entry>> {
    let mut terms = Terms::new(raw, version, group, block)?;
    while let Some(entry) = terms.next()? {
        match terms.term().cmp(term) {
            std::cmp::Ordering::Less => {}
            std::cmp::Ordering::Equal => return Ok(Some(entry)),
            std::cmp::Ordering::Greater => break,
        }
    }
    Ok(None)
}

/// A term's rows in one row group, decompressed and checked: what walking
/// them or counting them against a set of rows needs.
#[derive(Debug, Clone)]
pub struct TermRows<'a> {
    /// Rows of the row group holding the term.
    pub rows: u32,
    first_row: u32,
    n_rows: u32,
    /// Whether `raw` is a bit per row of the row group, or the rows as
    /// differences.
    bitmap: bool,
    raw: Cow<'a, [u8]>,
}

impl TermRows<'_> {
    /// The same rows, holding their own bytes.
    pub fn into_owned(self) -> TermRows<'static> {
        TermRows { rows: self.rows, first_row: self.first_row, n_rows: self.n_rows, bitmap: self.bitmap, raw: Cow::Owned(self.raw.into_owned()) }
    }

    /// The bitmap as words of 64 rows, lowest row first, when the row group
    /// begins where a word of the file's rows does. Eight whole bytes are a
    /// word as they lie. Only the last bytes of a bitmap whose bytes are not
    /// a multiple of eight are copied into one: a copy of a length the
    /// program learns as it runs is a call, and was one for every word.
    fn words(&self) -> Option<impl Iterator<Item = u64> + '_> {
        (self.bitmap && self.first_row % 64 == 0).then(|| {
            self.raw.chunks(8).map(|chunk| match <[u8; 8]>::try_from(chunk) {
                Ok(word) => u64::from_le_bytes(word),
                Err(_) => {
                    let mut word = [0u8; 8];
                    word[..chunk.len()].copy_from_slice(chunk);
                    u64::from_le_bytes(word)
                }
            })
        })
    }

    /// Call `f` with each row holding the term: ordinals within the file,
    /// ascending.
    #[inline]
    pub fn for_each(&self, mut f: impl FnMut(u32)) -> Result<()> {
        if !self.bitmap {
            return for_each_row(&self.raw, self.rows, self.first_row, self.n_rows, f);
        }
        for (i, &byte) in self.raw.iter().enumerate() {
            let mut bits = byte;
            while bits != 0 {
                f(self.first_row + i as u32 * 8 + bits.trailing_zeros());
                bits &= bits - 1;
            }
        }
        Ok(())
    }

    /// Add the term's rows to `out` as differences, the first from `last`,
    /// for a file in which this one's rows begin at row `base`; `last` is
    /// left at the last of them. Rows held as differences are carried over
    /// as they stand after the first: they are counted and summed, which
    /// checks them as walking them would, and not written again one by one.
    pub fn append_differences(&self, base: u32, out: &mut Vec<u8>, last: &mut u32) -> Result<()> {
        fn put(out: &mut Vec<u8>, mut delta: u32) {
            while delta >= 0x80 {
                out.push(delta as u8 | 0x80);
                delta >>= 7;
            }
            out.push(delta as u8);
        }
        if self.bitmap || self.rows == 0 {
            return self.for_each(|row| {
                put(out, base + row - *last);
                *last = base + row;
            });
        }
        let raw: &[u8] = &self.raw;
        // The first row, which is told from the row before in another file.
        let (mut first, mut shift, mut at) = (0u32, 0, 0usize);
        loop {
            let Some(&byte) = raw.get(at) else { bail!("index: postings end early") };
            at += 1;
            first |= u32::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                break;
            }
            shift += 7;
            ensure!(shift <= 28, "index: a posting is too long");
        }
        let rest = &raw[at..];
        // Every difference ends in a byte below 0x80: as many of those as
        // rows, and the last byte one of them.
        let ends = rest.iter().filter(|byte| **byte < 0x80).count();
        ensure!(ends as u64 == u64::from(self.rows) - 1, "index: postings do not hold the rows their term has");
        ensure!(rest.last().is_none_or(|byte| *byte < 0x80), "index: postings end early");
        let steps: u64 = if ends == rest.len() {
            rest.iter().map(|byte| u64::from(*byte)).sum()
        } else {
            let (mut sum, mut delta, mut shift) = (0u64, 0u64, 0);
            for &byte in rest {
                delta |= u64::from(byte & 0x7f) << shift;
                if byte < 0x80 {
                    sum += delta;
                    (delta, shift) = (0, 0);
                } else {
                    shift += 7;
                    ensure!(shift <= 28, "index: a posting is too long");
                }
            }
            sum
        };
        let within = u64::from(first) + steps;
        ensure!(within < u64::from(self.n_rows), "index: a posting is outside its row group");
        put(out, (base + self.first_row + first).checked_sub(*last).context("index: the rows of a term are out of order")?);
        out.extend_from_slice(rest);
        *last = base + self.first_row + within as u32;
        Ok(())
    }

    /// Call `f` with each row holding the term that is also in `set`, a bit
    /// per row of the file, 64 to a word, lowest first: ascending. Where the
    /// term's rows are a bit each, only the rows of both are looked at.
    #[inline]
    pub fn for_each_in(&self, set: &[u64], mut f: impl FnMut(u32)) -> Result<()> {
        match self.words() {
            Some(words) => {
                let of_set = set.get((self.first_row / 64) as usize..).unwrap_or_default();
                for (i, (word, set)) in words.zip(of_set).enumerate() {
                    let mut both = word & set;
                    while both != 0 {
                        f(self.first_row + i as u32 * 64 + both.trailing_zeros());
                        both &= both - 1;
                    }
                }
                Ok(())
            }
            None => self.for_each(|row| {
                if set.get((row / 64) as usize).is_some_and(|word| word >> (row % 64) & 1 == 1) {
                    f(row)
                }
            }),
        }
    }

    /// Where rows stand among the term's rows, for rows asked in ascending
    /// order.
    pub fn ranks(&self) -> RowRanks<'_> {
        RowRanks { of: self, at: 0, before: 0, last: 0, asked: 0, eights: !self.bitmap && mostly_a_byte_apart(&self.raw, self.rows) }
    }

    /// How many of the term's rows are in `set`: a bit per row of the file,
    /// 64 to a word, lowest first.
    pub fn count_in(&self, set: &[u64]) -> Result<u64> {
        let held = |row: u32| set.get((row / 64) as usize).is_some_and(|word| word >> (row % 64) & 1 == 1);
        match self.words() {
            Some(words) => {
                let of_set = set.get((self.first_row / 64) as usize..).unwrap_or_default();
                Ok(words.zip(of_set).map(|(word, set)| u64::from((word & set).count_ones())).sum())
            }
            None => {
                let mut count = 0u64;
                if u64::from(self.first_row) + u64::from(self.n_rows) <= set.len() as u64 * 64 {
                    // The set has a word for every row of the row group, and a walk gives no row
                    // but the row group's: of differences because each row is held to the row
                    // group as it is read; of a bit a row, which comes here where the row group
                    // begins off a word's first row, only because `Entry::open_rows` lets no
                    // bitmap through that is longer than its row group or has a bit past its end.
                    // So no row is asked whether the set reaches it: its word is read by index,
                    // and its bit added to the count. The index is checked as any is, at every
                    // row, and a row past the set would stop the program; the count hangs on no
                    // answer of that check. Asked at every row whether the set had its word, what
                    // a count cost followed where a build laid this function.
                    #[cfg(test)]
                    COUNTS_BY_INDEX.with(|counts| counts.set(counts.get() + 1));
                    self.for_each(|row| count += set[(row / 64) as usize] >> (row % 64) & 1)?;
                } else {
                    // A row past the set's end is in none of its words.
                    self.for_each(|row| count += u64::from(held(row)))?;
                }
                Ok(count)
            }
        }
    }

    /// Add the term's rows to `set`, which has a bit for every row of the file.
    ///
    /// Rows held as differences are walked into the set, and eight rows the
    /// walk takes at once that are of one word of the set are put into it
    /// together ([`Adding`]).
    pub fn add_to(&self, set: &mut [u64]) -> Result<()> {
        ensure!(u64::from(self.first_row) + u64::from(self.n_rows) <= set.len() as u64 * 64, "index: a row group lies outside its file");
        match self.words() {
            Some(words) => {
                // The last byte of a bitmap has no bits past the row group.
                for (word, into) in words.zip(&mut set[(self.first_row / 64) as usize..]) {
                    *into |= word;
                }
                Ok(())
            }
            None if self.bitmap => self.for_each(|row| set[(row / 64) as usize] |= 1 << (row % 64)),
            None => rows_to(&self.raw, self.rows, self.first_row, self.n_rows, Adding(set)),
        }
    }
}

/// Adds the rows it is given to a set of a bit a row ([`TermRows::add_to`]).
struct Adding<'a>(&'a mut [u64]);

impl TakesRows for Adding<'_> {
    #[inline(always)]
    fn row(&mut self, row: u32) {
        #[cfg(test)]
        WORDS_WRITTEN.with(|written| written.set(written.get() + 1));
        self.0[(row / 64) as usize] |= 1 << (row % 64);
    }

    /// Eight rows of one word of the set are put into it together. Added
    /// one after another, each row of a word waits for the word the row
    /// before it wrote: where a term's rows lie close, most of what adding
    /// them cost was that wait. Eight rows of more words than one are added
    /// one after another, as every row was.
    ///
    /// That nothing is asked of each of eight rows is said of the walk, and
    /// is not so here: each row of eight that are of more words than one
    /// has the index of its word checked as it is added, as any index is
    /// and as a row added by itself has; eight of one word have theirs
    /// checked once. A row past the set would stop the program, and none
    /// is: [`TermRows::add_to`] lets in no row group the set does not
    /// reach, and the walk gives no row but the row group's. By the same
    /// two the sums here hold: the eighth row is a row of the file, which a
    /// `u32` counts.
    #[inline(always)]
    fn eight(&mut self, before: u32, apart: &[u8; 8]) {
        let first = before + u32::from(apart[0]);
        let last = before + apart.iter().map(|byte| u32::from(*byte)).sum::<u32>();
        if first / 64 != last / 64 {
            return each_of_eight(self, before, apart);
        }
        let (mut row, mut bits) = (before, 0u64);
        for byte in apart {
            row += u32::from(*byte);
            bits |= 1 << (row % 64);
        }
        #[cfg(test)]
        WORDS_WRITTEN.with(|written| written.set(written.get() + 1));
        self.0[(first / 64) as usize] |= bits;
    }
}

/// Says of rows, asked in ascending order, whether a term holds each and how
/// many of the term's rows come before it: without walking the rows between
/// where they are a bit each.
pub struct RowRanks<'a> {
    of: &'a TermRows<'a>,
    /// Of a bit per row: the byte the count has come to, a multiple of
    /// eight. Of differences: the byte after the last row read.
    at: usize,
    /// Of a bit per row: the term's rows in the bytes before `at`. Of
    /// differences: the rows read.
    before: u32,
    /// Of differences: the last row read, within the row group.
    last: u32,
    /// The row last asked for.
    asked: u32,
    /// Of differences: whether eight rows are passed at once where they can
    /// be, which is where the term is walked eight rows at a time
    /// (`mostly_a_byte_apart`).
    eights: bool,
}

impl RowRanks<'_> {
    /// How many of the term's rows come before `row`, a row of the file, if
    /// the term holds `row`. No row may be asked after a later one.
    #[inline]
    pub fn rank(&mut self, row: u32) -> Result<Option<u32>> {
        ensure!(row >= self.asked, "index: rows asked of a term out of order");
        self.asked = row;
        let of = self.of;
        let Some(within) = row.checked_sub(of.first_row).filter(|within| *within < of.n_rows) else { return Ok(None) };
        let raw: &[u8] = &of.raw;
        if of.bitmap {
            // The bitmap has a byte for every eight rows of the row group,
            // so the row's byte is there.
            let word_at = (within / 64) as usize * 8;
            while self.at < word_at {
                self.before += u64::from_le_bytes(raw[self.at..self.at + 8].try_into().expect("eight bytes")).count_ones();
                self.at += 8;
            }
            let word = match raw.get(word_at..word_at + 8) {
                Some(eight) => u64::from_le_bytes(eight.try_into().expect("eight bytes")),
                // The last rows of the row group, in fewer bytes than eight.
                None => {
                    let mut word = [0u8; 8];
                    let held = &raw[word_at..];
                    word[..held.len()].copy_from_slice(held);
                    u64::from_le_bytes(word)
                }
            };
            let bit = within % 64;
            return Ok((word >> bit & 1 == 1).then(|| self.before + (word & ((1u64 << bit) - 1)).count_ones()));
        }
        // The walk's place, the rows it has read and the last of them are held here while it
        // walks, and written back once, however it ends. As fields behind `self` they were
        // written at every row: three stores a row, in the loop a phrase spends most in.
        let (mut at, mut before, mut last) = (self.at, self.before, self.last);
        let found = rank_among(of, self.eights, within, &mut at, &mut before, &mut last);
        (self.at, self.before, self.last) = (at, before, last);
        found
    }
}

/// [`RowRanks::rank`] over rows held as differences: reads on from byte `at`
/// of them, where `before` rows have been read and `last` is the last of
/// them, until a row is `within` or past it or no row is left. A row is read
/// as [`for_each_row`] reads one. With `eights`, eight rows that
/// all come before `within` are passed at once.
#[inline(always)]
fn rank_among(of: &TermRows<'_>, eights: bool, within: u32, at: &mut usize, before: &mut u32, last: &mut u32) -> Result<Option<u32>> {
    // Set in a byte that is not the last of its difference.
    const CONTINUES: u64 = 0x8080_8080_8080_8080;
    let raw: &[u8] = &of.raw;
    loop {
        if *before > 0 && *last >= within {
            return Ok((*last == within).then(|| *before - 1));
        }
        if *before == of.rows {
            return Ok(None);
        }
        // Eight rows at once, where eight of the term's rows may come before the row asked:
        // the next eight bytes are eight whole differences and the eighth row is before the row
        // asked, so all eight are, and each is within the row group as that row is. The eight
        // bytes are a slice of the postings or are not looked at.
        if eights && of.rows - *before >= 8 && within - *last >= 8 {
            if let Some(eight) = raw.get(*at..).and_then(<[u8]>::first_chunk::<8>) {
                if u64::from_le_bytes(*eight) & CONTINUES == 0 {
                    let eighth = u64::from(*last) + eight.iter().map(|byte| u64::from(*byte)).sum::<u64>();
                    if eighth < u64::from(within) {
                        #[cfg(test)]
                        EIGHTS_PASSED.with(|passed| passed.set(passed.get() + 1));
                        // Less than the row asked, which a `u32` counts.
                        (*at, *before, *last) = (*at + 8, *before + 8, eighth as u32);
                        continue;
                    }
                    // The row asked, or the first row past it, is among these eight, each a
                    // byte: they are read up to it, and eight are not asked for again on the
                    // way.
                    for byte in eight {
                        *at += 1;
                        *last = last.checked_add(u32::from(*byte)).filter(|&r| r < of.n_rows).context("index: a posting is outside its row group")?;
                        *before += 1;
                        if *last >= within {
                            break;
                        }
                    }
                    continue;
                }
            }
        }
        let (mut delta, mut shift) = (0u32, 0);
        loop {
            let Some(&byte) = raw.get(*at) else { bail!("index: postings end early") };
            *at += 1;
            delta |= u32::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                break;
            }
            shift += 7;
            ensure!(shift <= 28, "index: a posting is too long");
        }
        *last = last.checked_add(delta).filter(|&r| r < of.n_rows).context("index: a posting is outside its row group")?;
        *before += 1;
    }
}

impl Entry {
    /// The term's rows, ready to walk or count. `bytes` is what the term's
    /// place names: the block's shared postings decompressed, or the term's
    /// own postings as stored.
    pub fn open_rows<'a>(&self, group: &Group, bytes: &'a [u8]) -> Result<TermRows<'a>> {
        let (bitmap, raw) = match &self.place {
            Place::Shared(range) => (false, Cow::Borrowed(bytes.get(range.clone()).context("index: postings outside their block")?)),
            Place::Own { range, encoding, raw_len, crc } => {
                ensure!(bytes.len() as u64 == range.end - range.start, "index: a term's postings were read short");
                let raw = unzstd(bytes, *raw_len as usize).context("decompress a term's postings")?;
                ensure!(raw.len() == *raw_len as usize && crc32fast::hash(&raw) == *crc, "a term's postings do not match their checksum");
                if *encoding != ROWS {
                    // A bit for each row of the row group and none past it,
                    // as many set as the term has rows.
                    ensure!(raw.len() == (group.n_rows as usize).div_ceil(8), "index: a term's bitmap is not the size of its row group");
                    let past = group.n_rows % 8;
                    ensure!(past == 0 || raw.last().is_some_and(|last| last >> past == 0), "index: a posting is outside its row group");
                    ensure!(raw.iter().map(|byte| byte.count_ones()).sum::<u32>() == self.rows, "index: a term's bitmap does not hold its rows");
                }
                (*encoding != ROWS, Cow::Owned(raw))
            }
        };
        Ok(TermRows { rows: self.rows, first_row: group.first_row, n_rows: group.n_rows, bitmap, raw })
    }

    /// Call `f` with each row holding the term: ordinals within the file,
    /// ascending. `bytes` is as for [`Entry::open_rows`].
    #[inline]
    pub fn for_each_row(&self, group: &Group, bytes: &[u8], f: impl FnMut(u32)) -> Result<()> {
        self.open_rows(group, bytes)?.for_each(f)
    }
}

#[cfg(test)]
thread_local! {
    /// For the tests alone, which nothing a walk gives can tell it: how many
    /// times a walk on this thread took eight rows at once.
    static EIGHTS_TAKEN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// For the tests alone: how many counts on this thread read their set's
    /// words by index ([`TermRows::count_in`]).
    static COUNTS_BY_INDEX: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// For the tests alone: how many times an adding on this thread wrote
    /// a word of its set ([`Adding`]): once for a row added by itself, once
    /// for eight rows put in together.
    static WORDS_WRITTEN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// For the tests alone: how many times a rank on this thread passed
    /// eight rows at once ([`RowRanks::rank`]).
    static EIGHTS_PASSED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Whether a term's rows are walked eight at a time ([`for_each_row`]): where
/// its postings have fewer bytes past one a row than an eighth of its rows.
/// The same test says whether a rank of its rows asks for eight to pass at
/// once ([`RowRanks::rank`]).
/// A row 128 rows or more after the one before it takes two bytes or more,
/// so a term has no more such rows than it has such bytes: here fewer than
/// one row in eight. Asking for eight rows costs every row that is not one
/// of eight more than taking it by itself does, eight instructions or so,
/// and a term over the line is not asked. Under it the asking mostly pays,
/// and not always: the worst is a term just under the line whose rows a
/// byte apart come seven or fewer at a time between longer differences. It
/// is asked at nearly every row and eight are hardly ever there: a row of
/// it costs 30.8 instructions where it cost 22.8, and 4.3 cycles where it
/// cost 2.7 in the build that was measured.
fn mostly_a_byte_apart(postings: &[u8], rows: u32) -> bool {
    postings.len().saturating_sub(rows as usize) < rows as usize / 8
}

/// What a walk gives a term's rows to ([`rows_to`]): any `FnMut(u32)`, or
/// what can do better with eight rows at once than with each by itself.
trait TakesRows {
    /// A row of the file.
    fn row(&mut self, row: u32);

    /// Eight rows at once, where a walk takes eight: each is as many rows
    /// after the one before it as its byte of `apart` says, the first after
    /// `before`.
    #[inline(always)]
    fn eight(&mut self, before: u32, apart: &[u8; 8]) {
        each_of_eight(self, before, apart);
    }
}

/// Eight rows given one after another.
#[inline(always)]
fn each_of_eight(to: &mut (impl TakesRows + ?Sized), before: u32, apart: &[u8; 8]) {
    let mut row = before;
    for byte in apart {
        row += u32::from(*byte);
        to.row(row);
    }
}

impl<F: FnMut(u32)> TakesRows for F {
    #[inline(always)]
    fn row(&mut self, row: u32) {
        self(row)
    }
}

/// Call `f` with each row of one term's postings: ordinals within the file,
/// ascending. `first_row` is the row group's first row.
///
/// Rows fewer than 128 apart are a byte each in the postings, and most rows
/// of a term that many rows hold are. Where a term's postings say that of it
/// (`mostly_a_byte_apart`), its rows are taken eight at a time: where the
/// next eight bytes are eight whole differences and the eighth row is within
/// the row group, the seven before it are too, since no difference is below
/// zero, and nothing more is asked of each. The eight bytes are a slice of
/// the postings or are not looked at: nothing is read past the postings'
/// end. Any other row of such a term is taken by itself, as is every row of
/// any other term, which is how every row was taken. Taken so, a row is two
/// branches, and what a walk costs follows where a build happens to lay
/// them. Eight rows at once are asked for together, and nothing is asked of
/// each: that eight rows are left, that eight bytes are, that none of them
/// continues a difference, and that the eighth row is within the row group.
#[inline]
pub fn for_each_row(postings: &[u8], rows: u32, first_row: u32, n_rows: u32, f: impl FnMut(u32)) -> Result<()> {
    rows_to(postings, rows, first_row, n_rows, f)
}

/// The walk of [`for_each_row`], for whatever takes rows: `to` is given each
/// row, and eight at once wherever the walk takes eight.
#[inline]
fn rows_to(postings: &[u8], rows: u32, first_row: u32, n_rows: u32, mut to: impl TakesRows) -> Result<()> {
    // Set in a byte that is not the last of its difference.
    const CONTINUES: u64 = 0x8080_8080_8080_8080;
    /// The row after `row`: one difference, read at `pos`, which is moved
    /// past it.
    #[inline(always)]
    fn next(postings: &[u8], pos: &mut usize, row: u32, n_rows: u32) -> Result<u32> {
        let (mut delta, mut shift) = (0u32, 0);
        loop {
            let Some(&byte) = postings.get(*pos) else { bail!("index: postings end early") };
            *pos += 1;
            delta |= u32::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                break;
            }
            shift += 7;
            ensure!(shift <= 28, "index: a posting is too long");
        }
        row.checked_add(delta).filter(|&r| r < n_rows).context("index: a posting is outside its row group")
    }
    let (mut pos, mut row) = (0usize, 0u32);
    if !mostly_a_byte_apart(postings, rows) {
        for _ in 0..rows {
            row = next(postings, &mut pos, row, n_rows)?;
            to.row(first_row + row);
        }
        ensure!(pos == postings.len(), "index: postings have bytes left over");
        return Ok(());
    }
    let mut left = rows;
    while left > 0 {
        if left >= 8 {
            if let Some(eight) = postings.get(pos..).and_then(<[u8]>::first_chunk::<8>) {
                if u64::from_le_bytes(*eight) & CONTINUES == 0 {
                    let eighth = u64::from(row) + eight.iter().map(|byte| u64::from(*byte)).sum::<u64>();
                    if eighth < u64::from(n_rows) {
                        #[cfg(test)]
                        EIGHTS_TAKEN.with(|taken| taken.set(taken.get() + 1));
                        to.eight(first_row + row, eight);
                        // On from the eighth row by the sum held for the eight together: the
                        // walk does not wait for what takes the eight to add them up one after
                        // another. The rows given are the same either way, so no test holds
                        // this: what it saves is held by measurement. The sum is less than the
                        // row group's rows, which a `u32` counts.
                        (pos, left, row) = (pos + 8, left - 8, eighth as u32);
                        continue;
                    }
                }
            }
        }
        row = next(postings, &mut pos, row, n_rows)?;
        to.row(first_row + row);
        left -= 1;
    }
    ensure!(pos == postings.len(), "index: postings have bytes left over");
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use arrow::array::StringArray;

    use super::*;
    use crate::index::{field_prefix, field_rest_term, field_term, index_with_fields, seg2_index, seg3_index, seg4_index, FIELD_VALUE_MAX};

    fn tokens(row: &str) -> Vec<String> {
        row.split(|c: char| !c.is_ascii_alphanumeric()).filter(|t| t.len() >= 3).map(str::to_ascii_lowercase).collect()
    }

    fn rows() -> Vec<String> {
        // Enough distinct terms for several dictionary blocks per group, and
        // terms in every row, in some rows, and in one.
        (0..12_000u32)
            .map(|i| format!("request {i:05} from host-{:03} took {}ms: Status_{} worker{} token{:06x}", i % 97, i * 7 % 1000, i % 5, i % 13, i.wrapping_mul(2_654_435_761)))
            .collect()
    }

    /// How long a section is once it is unpacked stands in places no sum
    /// covers. Room is made by it where the section can come to that.
    #[test]
    fn a_length_no_section_can_come_to_makes_no_room() {
        use crate::wal::tests::largest;
        let little = zstd::bulk::compress(b"a", 3).unwrap();
        assert_eq!(little.len(), 10);
        // The frame says one byte, and says the same as it was told.
        let lying = [&[0x28, 0xb5, 0x2f, 0xfd, 0xa0][..], &3_000_000_000u32.to_le_bytes(), &[9, 0, 0, b'a']].concat();
        for (stored, said) in [(&little, 3_060_000_000usize), (&lying, 3_000_000_000), (&little, usize::MAX)] {
            let (read, asked) = largest(|| unzstd(stored, said));
            assert!(read.map_or(true, |read| read == b"a") && asked <= 1 << 20, "{said}: {asked} bytes asked for");
        }
        // What does come to it is read, whether its frame says so or not,
        // and what comes to more than was said is refused.
        let text: Vec<u8> = rows().concat().into_bytes().repeat(5);
        assert!(text.len() > 2 * ROOM_UNASKED);
        let (told, untold) = (zstd::bulk::compress(&text, 3).unwrap(), zstd::stream::encode_all(&text[..], 3).unwrap());
        assert!(matches!(zstd::zstd_safe::get_frame_content_size(&untold), Ok(None)));
        for stored in [&told, &untold] {
            assert!(unzstd(stored, text.len()).unwrap() == text && unzstd_within(stored, text.len()).unwrap() == text);
            assert!(unzstd(stored, text.len() - 1).is_err() && unzstd_within(stored, text.len() - 1).is_err());
            assert!(unzstd(&stored[..stored.len() - 1], text.len()).is_err());
        }
        assert!(unzstd(&told[..], 1 << 20).is_err());
    }

    fn directory(index: &[u8]) -> Directory {
        let trailer = Trailer::parse(index).unwrap();
        Directory::parse(&index[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize], &trailer).unwrap()
    }

    /// A merge carries a term's rows over as the differences they stand in,
    /// and does not walk them. So it counts them, and holds the last of them
    /// to their row group: a term that says more rows than it has, or fewer,
    /// is refused before it is written into another file, where nothing
    /// could tell it from a term that has them.
    #[test]
    fn differences_carried_over_are_as_many_as_their_term_says() {
        let term = |rows: u32, raw: &'static [u8]| TermRows { rows, first_row: 1_000, n_rows: 500, bitmap: false, raw: Cow::Borrowed(raw) };
        // The rows 3, 5 and 205 of the row group.
        let raw: &[u8] = &[3, 2, 0xc8, 0x01];
        let (mut out, mut last) = (vec![9], 40);
        term(3, raw).append_differences(100, &mut out, &mut last).unwrap();
        assert_eq!((&out[..], last), (&[9, 0xa7, 0x08, 2, 0xc8, 0x01][..], 1_305));
        let mut walked = Vec::new();
        term(3, raw).for_each(|row| walked.push(row)).unwrap();
        assert_eq!(walked, [1_003, 1_005, 1_205]);
        for (rows, raw, why) in [
            (2, raw, "do not hold the rows their term has"),
            (4, raw, "do not hold the rows their term has"),
            (1, raw, "do not hold the rows their term has"),
            (2, &raw[..3], "end early"),
            (3, &raw[..3], "do not hold the rows their term has"),
            (1, &[0x83], "end early"),
            (2, &[3, 0xf4, 0x03], "outside its row group"),
            (2, &[3, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01], "too long"),
        ] {
            let said = term(rows, raw).append_differences(100, &mut Vec::new(), &mut 40).expect_err("rows that are not there").to_string();
            assert!(said.contains(why), "{rows} rows in {raw:?}: {said}");
        }
    }

    fn slice<'a>(index: &'a [u8], span: &Span) -> &'a [u8] {
        &index[span.offset as usize..][..span.len as usize]
    }

    /// The rows of `entry`, read the way a reader with the whole index would.
    fn rows_of(index: &[u8], group: &Group, block: &Block, entry: &Entry) -> Vec<u32> {
        let mut out = Vec::new();
        match &entry.place {
            Place::Shared(_) => {
                let shared = block.postings.open(slice(index, &block.postings)).unwrap();
                entry.for_each_row(group, &shared, |row| out.push(row)).unwrap();
            }
            Place::Own { range, .. } => entry.for_each_row(group, &index[range.start as usize..range.end as usize], |row| out.push(row)).unwrap(),
        }
        assert_eq!(out.len(), entry.rows as usize);
        out
    }

    /// Every term of an index with its rows, as a reader that has the whole
    /// index reads them, or what was refused first: a part that lies
    /// outside the index among it.
    fn read_terms(index: &[u8]) -> Result<BTreeMap<Vec<u8>, Vec<u32>>> {
        let part = |offset: u64, len: u64| index.get(offset as usize..offset.saturating_add(len) as usize).context("a part of the index lies outside it");
        let trailer = Trailer::parse(index)?;
        let directory = Directory::parse(part(trailer.dir_offset, trailer.dir_len)?, &trailer)?;
        let mut out: BTreeMap<Vec<u8>, Vec<u32>> = BTreeMap::new();
        for group in &directory.groups {
            for block in &group.blocks {
                let raw = block.dict.open(part(block.dict.offset, u64::from(block.dict.len))?)?;
                let mut shared: Option<Vec<u8>> = None;
                let mut terms = Terms::new(&raw, directory.version, group, block)?;
                while let Some(entry) = terms.next()? {
                    let mut rows = Vec::new();
                    match &entry.place {
                        Place::Shared(_) => {
                            if shared.is_none() {
                                shared = Some(block.postings.open(part(block.postings.offset, u64::from(block.postings.len))?)?);
                            }
                            entry.for_each_row(group, shared.as_deref().expect("just opened"), |row| rows.push(row))?;
                        }
                        Place::Own { range, .. } => entry.for_each_row(group, part(range.start, range.end.saturating_sub(range.start))?, |row| rows.push(row))?,
                    }
                    ensure!(rows.len() == entry.rows as usize, "a term lists {} rows and says {}", rows.len(), entry.rows);
                    out.entry(terms.term().to_vec()).or_default().extend(rows);
                }
            }
        }
        Ok(out)
    }

    /// Every term of an index, with its rows as [`TermRows`] gives them.
    fn all_terms(index: &[u8]) -> BTreeMap<Vec<u8>, Vec<u32>> {
        let directory = directory(index);
        let mut out: BTreeMap<Vec<u8>, Vec<u32>> = BTreeMap::new();
        for group in &directory.groups {
            for block in &group.blocks {
                let raw = block.dict.open(slice(index, &block.dict)).unwrap();
                let mut terms = Terms::new(&raw, directory.version, group, block).unwrap();
                while let Some(entry) = terms.next().unwrap() {
                    out.entry(terms.term().to_vec()).or_default().extend(rows_of(index, group, block, &entry));
                }
            }
        }
        out
    }

    #[test]
    fn a_held_directory_says_what_a_parsed_one_says() {
        let body = StringArray::from(rows());
        let service: Vec<String> = (0..rows().len()).map(|i| format!("svc-{}", i / 700)).collect();
        let fields = [("service_name", StringArray::from(service))];
        let fields: Vec<(&str, &StringArray)> = fields.iter().map(|(name, values)| (*name, values)).collect();
        // Sixty words in every row: each is listed, more than a mark apart.
        let common: Vec<String> = (0..6000u32).map(|i| (0..60).map(|w| format!("word{w:02} ")).collect::<String>() + &format!("only{i:05}")).collect();
        let common = StringArray::from(common);
        let indexes = [
            crate::index::seg2_index(&body, 5000).unwrap(),
            crate::index::seg3_index(&body, 5000, 1 << 10).unwrap(),
            crate::index::seg4_index(&body, 5000, 1 << 10).unwrap(),
            crate::index::seg3_index(&body, 1 << 20, crate::index::SEG3_BLOCK_BYTES).unwrap(),
            index_with_fields(&body, &fields, 5000, 1 << 10, true).unwrap(),
            crate::index::seg3_index(&common, 3000, 1 << 10).unwrap(),
            crate::index::seg4_index(&common, 3000, 1 << 10).unwrap(),
        ];
        let (mut as_held, mut as_parsed) = (0, 0);
        let as_term = |(term, entry): (&[u8], Entry)| OwnTerm { term: term.into(), entry };
        for index in &indexes {
            let parsed = directory(index);
            let trailer = Trailer::parse(index).unwrap();
            let bytes = &index[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize];
            let held = Held::parse(bytes, &trailer).unwrap();
            assert_eq!((held.version, held.n_rows, held.values_listed, held.groups.len()), (parsed.version, parsed.n_rows, parsed.values_listed, parsed.groups.len()));
            assert_eq!(held.positions(), parsed.positions());
            as_held += held.resident_bytes().all;
            as_parsed += parsed.resident_bytes();
            for (h, p) in held.groups.iter().zip(&parsed.groups) {
                assert_eq!((h.head.first_row, h.head.n_rows, &h.head.last_term), (p.first_row, p.n_rows, &p.last_term));
                assert_eq!(h.n_blocks(), p.blocks.len());
                for (b, block) in p.blocks.iter().enumerate() {
                    assert_eq!(h.first_term(b), Some(&*block.first_term));
                    let got = h.block(b);
                    assert_eq!((got.dict, got.postings, &got.large, got.positions, &got.large_positions, got.chars), (block.dict, block.postings, &block.large, block.positions, &block.large_positions, block.chars));
                    for chars in [0, chars_of(b"status"), chars_of(b"0"), ANY_CHARS] {
                        assert_eq!(h.may_hold(b, chars), block.may_hold(chars));
                    }
                    // The block's first term, the term before it and one after it.
                    let mut after = block.first_term.to_vec();
                    after.push(b'a');
                    let before = &block.first_term[..block.first_term.len().saturating_sub(1)];
                    for term in [&*block.first_term, before, after.as_slice()] {
                        assert_eq!(h.block_for(term), p.block_for(term), "{:?}", String::from_utf8_lossy(term));
                        assert_eq!(h.blocks_for_prefix(term), p.blocks_for_prefix(term), "{:?}", String::from_utf8_lossy(term));
                    }
                }
                for term in [&b""[..], b"zzzzzzzz", b"\0", b"request", b"req", b"host", b"status", b"sta", b"tok", b"word", b"word3", b"word59", b"word60", b"only"] {
                    assert_eq!(h.block_for(term), p.block_for(term));
                    assert_eq!(h.blocks_for_prefix(term), p.blocks_for_prefix(term));
                    assert_eq!(h.own_entry(term), p.own_entry(term));
                    assert_eq!(h.own_with_prefix(term).map(as_term).collect::<Vec<_>>(), p.own_with_prefix(term).cloned().collect::<Vec<_>>());
                }
                assert_eq!(h.listed(), p.own.is_some());
                let listed: Vec<OwnTerm> = h.own_terms().map(as_term).collect();
                assert_eq!(&listed, p.own.as_deref().unwrap_or_default());
                // A stretch of terms: the blocks that can hold one of them,
                // and those of them the directory lists.
                let ends: [&[u8]; 11] = [b"", b"\0", b"host", b"req", b"request", b"sta", b"status", b"word", b"word3", b"word60", b"zzzzzzzz"];
                for (i, &from) in ends.iter().enumerate() {
                    for &to in &ends[i..] {
                        let blocks = if from >= to || p.last_term.as_deref().is_some_and(|last| from > last) {
                            0..0
                        } else {
                            let start = p.blocks.partition_point(|b| &*b.first_term <= from).saturating_sub(1);
                            start..p.blocks.partition_point(|b| &*b.first_term < to).max(start)
                        };
                        assert_eq!(h.blocks_between(from, to), blocks, "{:?} to {:?}", String::from_utf8_lossy(from), String::from_utf8_lossy(to));
                        let between: Vec<OwnTerm> = listed.iter().filter(|t| &*t.term >= from && &*t.term < to).cloned().collect();
                        assert_eq!(h.own_between(from, to).map(as_term).collect::<Vec<_>>(), between);
                    }
                }
                // Each listed term, the one before it and the one after, by itself.
                for (i, term) in listed.iter().enumerate() {
                    assert_eq!(h.own_entry(&term.term).as_ref(), Some(&term.entry), "term {i} of {}", listed.len());
                    let mut after = term.term.to_vec();
                    after.push(0);
                    assert_eq!(h.own_entry(&after), p.own_entry(&after));
                    assert_eq!(h.own_with_prefix(&term.term[..term.term.len() / 2]).count(), p.own_with_prefix(&term.term[..term.term.len() / 2]).count());
                }
                let [blocks, first, terms, term_bytes] = h.shape();
                assert_eq!((blocks, first), (p.blocks.len() as u64, p.blocks.iter().map(|b| b.first_term.len() as u64).sum::<u64>()));
                assert_eq!((terms, term_bytes), (listed.len() as u64, listed.iter().map(|t| t.term.len() as u64).sum::<u64>()));
            }
            // Without its lists it says of the blocks what it said, and lists nothing.
            let mut bare = held.clone();
            bare.forget_lists();
            bare.forget_chars();
            assert!(!bare.values_listed && bare.resident_bytes().lists == 0 && bare.resident_bytes().all <= held.resident_bytes().all - held.resident_bytes().lists);
            for (h, p) in bare.groups.iter().zip(&parsed.groups) {
                assert!(!h.listed() && h.own_terms().next().is_none() && h.own_entry(b"request").is_none());
                assert!((0..h.n_blocks()).all(|b| h.may_hold(b, chars_of(b"anything at all")) && h.block(b).chars == ANY_CHARS && h.block(b).dict == p.blocks[b].dict));
            }
        }
        // Held as stored, the directories take less than as structures.
        assert!(as_held < as_parsed, "{as_held} against {as_parsed}");
        // More than one index lists terms more than a mark apart.
        assert!(indexes.iter().filter(|index| directory(index).groups.iter().any(|group| group.own.as_ref().is_some_and(|own| own.len() > 2 * LIST_STEP))).count() >= 2);

        // A list put together for a question is asked the same way.
        let parsed = directory(&indexes[2]);
        let terms: Vec<OwnTerm> = parsed.groups[0].own.clone().unwrap();
        let made = Held::of_terms(4, parsed.groups[0].n_rows, terms.clone());
        assert!(made.values_listed && made.positions() && made.groups.len() == 1);
        let group = &made.groups[0];
        assert_eq!((group.n_blocks(), group.first_term(0), group.block_for(b"anything"), group.blocks_for_prefix(b"any")), (1, Some(&b""[..]), Some(0), 0..1));
        assert_eq!((group.block(0).dict.range(), group.block(0).postings.range(), group.block(0).large.clone()), (0..0, 0..0, 0..0));
        assert_eq!(group.own_terms().map(as_term).collect::<Vec<_>>(), terms);
        for term in &terms {
            assert_eq!(group.own_entry(&term.term).as_ref(), Some(&term.entry));
        }
        assert_eq!(group.own_entry(b"not a term"), None);
    }

    #[test]
    fn a_directory_held_as_runs_reads_the_blocks_a_question_needs() {
        let body = StringArray::from(rows());
        let indexes = [
            crate::index::seg2_index(&body, 5000).unwrap(),
            crate::index::seg3_index(&body, 5000, 1 << 9).unwrap(),
            crate::index::seg4_index(&body, 5000, 1 << 9).unwrap(),
            crate::index::seg4_index(&body, 1 << 20, 1 << 9).unwrap(),
        ];
        let mut runs_read = 0;
        for index in &indexes {
            let parsed = directory(index);
            let trailer = Trailer::parse(index).unwrap();
            let whole = Held::parse(&index[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize], &trailer).unwrap();
            let mut held = whole.clone();
            held.to_runs();
            assert!(held.in_runs() && !whole.in_runs());
            // What the whole directory said it would let go of, it did.
            let (before, after) = (whole.resident_bytes(), held.resident_bytes());
            assert_eq!((after.all, after.lists, after.blocks), (before.all - before.blocks, before.lists, 0));
            assert!(parsed.groups.iter().any(|group| group.blocks.len() > 3 * RUN_BLOCKS), "blocks enough for several runs");
            // As kept it lists what it listed, and says nothing of a block.
            for (h, p) in held.groups.iter().zip(&parsed.groups) {
                assert_eq!((h.n_blocks(), h.listed()), (p.blocks.len(), p.own.is_some()));
                assert_eq!(h.own_terms().count(), p.own.as_ref().map_or(0, |own| own.len()));
                assert_eq!(h.block(0).dict.range(), 0..0);
                assert!(!h.missed() && h.asked().is_empty());
            }
            // Three questions: a few terms, a prefix, and everything.
            let ask_terms: Vec<Vec<u8>> = [&b"request"[..], b"host", b"00017", b"took", b"zzzz", b"", b"status", b"worker7", b"token00"].iter().map(|term| term.to_vec()).collect();
            let ask = |group: &HeldGroup, terms: &[Vec<u8>], prefixes: &[&[u8]]| -> (Vec<Option<usize>>, Vec<Range<usize>>) {
                let found = terms.iter().map(|term| group.block_for(term).inspect(|&b| drop(group.block(b)))).collect();
                let ranges = prefixes.iter().map(|prefix| {
                    let blocks = group.blocks_for_prefix(prefix);
                    blocks.clone().filter(|&b| group.may_hold(b, chars_of(prefix))).for_each(|b| drop(group.block(b)));
                    blocks
                });
                (found, ranges.collect())
            };
            let all_terms: Vec<Vec<u8>> = parsed.groups.iter().flat_map(|group| group.blocks.iter().map(|block| block.first_term.to_vec())).collect();
            for (terms, prefixes) in [(&ask_terms[..], &[][..]), (&[][..], &[&b"tok"[..], b"wor", b"0", b"zz"][..]), (&all_terms[..], &[&b""[..]][..])] {
                let asking = held.asking();
                let mut read: Vec<HeldGroup> = Vec::new();
                for (g, (a, p)) in asking.groups.iter().zip(&parsed.groups).enumerate() {
                    // Asked before anything is read, a block stands for its run.
                    let (found, ranges) = ask(a, terms, prefixes);
                    for (term, found) in terms.iter().zip(&found) {
                        assert_eq!(found.map(|b| b / RUN_BLOCKS), p.block_for(term).map(|b| b / RUN_BLOCKS), "{:?}", String::from_utf8_lossy(term));
                    }
                    for (prefix, range) in prefixes.iter().zip(&ranges) {
                        let exact = p.blocks_for_prefix(prefix);
                        assert!(exact.is_empty() || (range.start <= exact.start && exact.end <= range.end), "{:?}: {range:?} for {exact:?}", String::from_utf8_lossy(prefix));
                    }
                    let asked = a.asked();
                    runs_read += asked.len();
                    // The runs are read from where the directory says they are.
                    let entries: Vec<(usize, &[u8])> = asked.iter().map(|&m| (m, &index[a.run_places(m).0.start as usize..a.run_places(m).0.end as usize])).collect();
                    let r = held.groups[g].with_runs(entries).unwrap();
                    let (found, ranges) = ask(&r, terms, prefixes);
                    assert!(!r.missed());
                    for (term, found) in terms.iter().zip(&found) {
                        assert_eq!(*found, p.block_for(term), "{:?}", String::from_utf8_lossy(term));
                    }
                    for (prefix, range) in prefixes.iter().zip(&ranges) {
                        let exact = p.blocks_for_prefix(prefix);
                        // The same blocks, but for runs that hold no word of the prefix's characters.
                        let of = |blocks: Range<usize>, group: &dyn Fn(usize) -> bool| blocks.filter(|&b| group(b)).collect::<Vec<_>>();
                        let wanted = of(exact, &|b| r.may_hold(b, chars_of(prefix)));
                        assert_eq!(of(range.clone(), &|b| r.may_hold(b, chars_of(prefix))), wanted, "{:?}", String::from_utf8_lossy(prefix));
                        assert!(wanted.iter().all(|&b| p.blocks[b].may_hold(chars_of(prefix)) || !asked.is_empty()));
                    }
                    for &m in &asked {
                        let (_, frames) = r.run_places(m);
                        for b in r.run_blocks(m) {
                            let (got, block) = (r.block(b), &p.blocks[b]);
                            assert_eq!((got.dict, got.postings, &got.large, got.positions, &got.large_positions), (block.dict, block.postings, &block.large, block.positions, &block.large_positions));
                            assert_eq!(r.first_term(b), Some(&*block.first_term));
                            // One read holds the run's dictionary blocks, and in the newer layouts the postings their terms share.
                            let within = |span: &Span| span.len == 0 || (frames.start <= span.offset && span.range().end <= frames.end);
                            assert!(within(&block.dict), "block {b} at {:?} outside {frames:?}", block.dict.range());
                            assert!(parsed.version < 3 || within(&block.postings));
                        }
                    }
                    // A block of a run that was not read is known to be missing.
                    if let Some(unread) = (0..r.n_blocks()).find(|b| !asked.contains(&(b / RUN_BLOCKS))) {
                        assert_eq!(r.block(unread).dict.range(), 0..0);
                        assert!(r.missed());
                    }
                    read.push(r);
                }
                assert_eq!(read.len(), parsed.groups.len());
            }
            // Bytes that are not a run's entries are refused.
            let group = &held.groups[0];
            let (entries, _) = group.run_places(1);
            let wrong = &index[entries.start as usize + 1..entries.end as usize];
            assert!(group.with_runs([(1, wrong)]).is_err());
            assert!(group.with_runs([(0, &index[entries.start as usize..entries.end as usize])]).is_err());
        }
        assert!(runs_read > 20);
    }

    #[test]
    fn a_directory_ends_with_a_first_level_that_stands_for_it_held_as_runs() {
        let body = StringArray::from(rows());
        let indexes = [
            crate::index::seg3_index(&body, 5000, 1 << 9).unwrap(),
            crate::index::seg4_index(&body, 5000, 1 << 9).unwrap(),
            crate::index::seg4_index(&body, 1 << 20, 1 << 9).unwrap(),
            crate::index::seg4_index(&StringArray::from(vec![""; 10]), 5000, 1 << 9).unwrap(),
        ];
        for index in &indexes {
            let trailer = Trailer::parse(index).unwrap();
            let dir = &index[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize];
            // What the whole directory comes to when it lets go of its
            // lists and of its blocks' entries.
            let mut whole = Held::parse(dir, &trailer).unwrap();
            whole.forget_lists();
            whole.to_runs();
            let len = first_level_len(dir).expect("a first level");
            assert!(len < dir.len() / 2 || whole.groups.iter().all(|group| group.n_blocks() < 2 * RUN_BLOCKS), "{len} of {}", dir.len());
            // From its own bytes alone, and from any more of the directory.
            for from in [dir.len() - len, (dir.len() - len).saturating_sub(7), 0] {
                let first = Held::parse_first(&dir[from..], &trailer).unwrap().expect("a first level");
                assert_eq!(format!("{first:?}"), format!("{whole:?}"));
            }
            // Less than all of it, or other bytes within it, is refused.
            assert!(Held::parse_first(&dir[dir.len() - len + 1..], &trailer).is_err());
            let mut wrong = dir.to_vec();
            wrong[dir.len() - len] ^= 1;
            assert!(Held::parse_first(&wrong, &trailer).is_err());
            // A reader of the whole directory passes over it.
            assert_eq!(Held::parse(dir, &trailer).unwrap().groups.len(), whole.groups.len());
        }
        // The older layout has none.
        let old = crate::index::seg2_index(&body, 5000).unwrap();
        let trailer = Trailer::parse(&old).unwrap();
        let dir = &old[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize];
        assert!(first_level_len(dir).is_none() && Held::parse_first(dir, &trailer).unwrap().is_none());
    }

    #[test]
    fn a_directory_held_as_runs_knows_the_runs_questions_have_read() {
        let body = StringArray::from(rows());
        let index = crate::index::seg4_index(&body, 5000, 1 << 9).unwrap();
        let parsed = directory(&index);
        let trailer = Trailer::parse(&index).unwrap();
        let dir = &index[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize];
        let mut held = Held::parse_first(dir, &trailer).unwrap().expect("a first level");
        let bare = held.resident_bytes();
        let terms: [&[u8]; 4] = [b"request", b"00017", b"took", b"worker7"];
        // Asked once, the runs are noted, read, and known from then on.
        let asking = held.asking();
        let mut learned = 0;
        for (g, a) in asking.groups.iter().enumerate() {
            for term in terms {
                if let Some(b) = a.block_for(term) {
                    assert_eq!(a.block(b).dict.range(), 0..0);
                }
            }
            let asked = a.asked();
            learned += asked.len();
            let entries: Vec<(usize, &[u8])> = asked.iter().map(|&m| (m, &index[a.run_places(m).0.start as usize..a.run_places(m).0.end as usize])).collect();
            held.groups[g] = held.groups[g].knowing(entries).unwrap();
        }
        let knowing = held.resident_bytes();
        assert!(learned > 3 && knowing.blocks > 0 && (knowing.all, knowing.lists) == (bare.all + knowing.blocks, 0), "{learned} runs: {knowing:?} after {bare:?}");
        // Asked again, each term's block is at hand and no run is noted.
        let asking = held.asking();
        for (a, p) in asking.groups.iter().zip(&parsed.groups) {
            for term in terms {
                let b = a.block_for(term);
                assert_eq!(b, p.block_for(term), "{:?}", String::from_utf8_lossy(term));
                if let Some(b) = b {
                    let (got, block) = (a.block(b), &p.blocks[b]);
                    assert_eq!((got.dict, got.postings, a.first_term(b)), (block.dict, block.postings, Some(&*block.first_term)));
                    a.note(b);
                }
            }
            assert!(a.asked().is_empty() && !a.missed());
            // A term of another run is asked for as before.
            if let Some(other) = (0..a.n_blocks()).find(|&b| a.block(b).dict.range() == (0..0)) {
                assert_eq!(a.asked(), vec![other / RUN_BLOCKS]);
            }
        }
        // Bytes that are not a run's entries are not learned.
        let (entries, _) = held.groups[0].run_places(0);
        assert!(held.groups[0].knowing([(0, &index[entries.start as usize + 1..entries.end as usize])]).is_err());
        // What was learned is let go of when memory is short.
        held.to_runs();
        assert_eq!(held.resident_bytes(), bare);
    }

    #[test]
    fn a_directory_says_which_term_is_the_last_of_each_row_group() {
        let body = StringArray::from(rows());
        for index in [crate::index::seg3_index(&body, 5000, 1 << 10).unwrap(), crate::index::seg4_index(&body, 5000, 1 << 10).unwrap()] {
            let directory = directory(&index);
            assert!(directory.groups.len() > 1);
            for group in &directory.groups {
                // The last term of the last block, read the long way.
                let block = group.blocks.last().unwrap();
                let raw = block.dict.open(slice(&index, &block.dict)).unwrap();
                let mut terms = Terms::new(&raw, directory.version, group, block).unwrap();
                let mut last: Vec<u8> = Vec::new();
                while terms.next().unwrap().is_some() {
                    last = terms.term().to_vec();
                }
                assert_eq!(group.last_term.as_deref(), Some(last.as_slice()));
                // It is looked for in the last block, and nothing after it anywhere.
                assert_eq!(group.block_for(&last), Some(group.blocks.len() - 1));
                let mut after = last.clone();
                after.push(b'a');
                assert_eq!(group.block_for(&after), None);
                assert_eq!(group.blocks_for_prefix(&after), 0..0);
                assert!(!group.blocks_for_prefix(&last[..1]).is_empty());
                // A directory that does not say leaves the last block to be read.
                let silent = Group { last_term: None, ..group.clone() };
                assert_eq!(silent.block_for(&after), Some(group.blocks.len() - 1));
            }
        }
        // siglake 0.5's layout says nothing of it.
        let old = directory(&crate::index::seg2_index(&body, 5000).unwrap());
        assert!(old.groups.iter().all(|group| group.last_term.is_none()));
    }

    #[test]
    fn a_directory_says_which_characters_the_words_of_each_block_hold() {
        let body = StringArray::from(rows());
        let indexes = [
            crate::index::seg3_index(&body, 5000, 1 << 10).unwrap(),
            crate::index::seg4_index(&body, 5000, 1 << 10).unwrap(),
            crate::index::seg3_index(&body, 1 << 20, crate::index::SEG3_BLOCK_BYTES).unwrap(),
        ];
        for index in &indexes {
            let directory = directory(index);
            let (mut blocks, mut without_letters) = (0, 0);
            for group in &directory.groups {
                for block in &group.blocks {
                    let raw = block.dict.open(slice(index, &block.dict)).unwrap();
                    let mut terms = Terms::new(&raw, directory.version, group, block).unwrap();
                    let mut held = 0;
                    while terms.next().unwrap().is_some() {
                        held |= chars_of(terms.term());
                        // A reader looks in every block that can hold a match.
                        assert!(block.may_hold(chars_of(terms.term())));
                    }
                    assert_eq!(block.chars, held, "a block of {:?}", String::from_utf8_lossy(&block.first_term));
                    blocks += 1;
                    without_letters += usize::from(!block.may_hold(chars_of(b"status")));
                }
            }
            // The rows' numbers fill blocks of their own, which a pattern of
            // letters passes over.
            assert!(blocks > 3 && without_letters > 0 && without_letters < blocks, "{without_letters} of {blocks}");
        }
        // siglake 0.5's layout has no such table, and every block may hold anything.
        let old = directory(&crate::index::seg2_index(&body, 5000).unwrap());
        assert!(old.groups.iter().flat_map(|group| &group.blocks).all(|block| block.chars == ANY_CHARS && block.may_hold(chars_of(b"anything at all"))));

        assert_eq!(chars_of(b""), 0);
        assert_eq!(chars_of(b"abz"), 0b11 | 1 << 25);
        assert_eq!(chars_of(b"TION"), chars_of(b"tion"));
        assert_eq!(chars_of(b"09"), 1 << 26 | 1 << 35);
        assert_eq!(chars_of("a-\u{e9}".as_bytes()), 1 | 1 << 36);
    }

    #[test]
    fn the_values_of_columns_are_terms_among_the_words() {
        let rows = rows();
        let body = StringArray::from(rows.clone());
        // A column in long runs, as a file ordered by it has; one with a
        // value in most rows, one in a twelfth of them and one in a few; one
        // with a value too long.
        let long = "x".repeat(FIELD_VALUE_MAX + 1);
        let service: Vec<String> = (0..rows.len()).map(|i| format!("svc-{}", i / 3500)).collect();
        let level: Vec<String> = (0..rows.len()).map(|i| if i % 1000 == 7 { "FATAL" } else if i % 12 == 1 { "WARN" } else if i % 5 == 0 { "ERROR" } else { "INFO" }.to_string()).collect();
        let scope: Vec<String> = (0..rows.len()).map(|i| if i == 4242 { long.clone() } else { format!("scope.{}", i % 3) }).collect();
        let named = [("service", &service), ("level", &level), ("scope", &scope)];
        let arrays: Vec<(&str, StringArray)> = named.iter().map(|(name, values)| (*name, StringArray::from((*values).clone()))).collect();
        let columns: Vec<(&str, &StringArray)> = arrays.iter().map(|(name, array)| (*name, array)).collect();

        // What the rows say: each column's values, and the words of the body.
        let mut expected: BTreeMap<Vec<u8>, Vec<u32>> = BTreeMap::new();
        for (name, values) in &named {
            for (i, value) in values.iter().enumerate() {
                let term = if value.len() > FIELD_VALUE_MAX { field_rest_term(name) } else { field_term(name, value.as_bytes()) };
                expected.entry(term).or_default().push(i as u32);
            }
        }
        let n_values = expected.len();
        assert_eq!(n_values, 4 + 4 + 4);
        assert_eq!(expected[&field_rest_term("scope")], [4242]);
        for positions in [false, true] {
            let mut expected = expected.clone();
            for (i, row) in rows.iter().enumerate() {
                let words = row.split(|c: char| !c.is_ascii_alphanumeric()).filter(|w| w.len() >= if positions { 1 } else { 3 });
                for word in words.map(|w| w.to_ascii_lowercase().into_bytes()) {
                    let list = expected.entry(word).or_default();
                    if list.last() != Some(&(i as u32)) {
                        list.push(i as u32);
                    }
                }
            }
            for group_rows in [1 << 20, 5000, 64, 100] {
                let index = index_with_fields(&body, &columns, group_rows, 1024, positions).unwrap();
                let found = all_terms(&index);
                assert!(found == expected, "positions {positions}, groups of {group_rows}");
                // The values come before every word, a column's together.
                assert!(found.keys().take(n_values).all(|term| term[0] == 0) && found.keys().skip(n_values).all(|term| term[0] != 0));
                let of_level: Vec<&Vec<u8>> = found.keys().filter(|term| term.starts_with(&field_prefix("level"))).collect();
                assert_eq!(of_level, [&field_term("level", b"ERROR"), &field_term("level", b"FATAL"), &field_term("level", b"INFO"), &field_term("level", b"WARN")]);

                // A term's rows, counted against a set of rows and added to
                // one, however they are stored.
                let directory = directory(&index);
                let mut set = vec![0u64; rows.len().div_ceil(64)];
                for row in (0..rows.len()).filter(|row| row % 3 == 0 || (2000..2100).contains(row)) {
                    set[row / 64] |= 1 << (row % 64);
                }
                let mut kinds = [0usize; 3];
                for (name, value) in [("service", "svc-1"), ("level", "INFO"), ("level", "ERROR"), ("level", "WARN"), ("level", "FATAL"), ("scope", "scope.2")] {
                    let term = field_term(name, value.as_bytes());
                    let (mut counted, mut gathered) = (0u64, vec![0u64; set.len()]);
                    for group in &directory.groups {
                        let Some(b) = group.block_for(&term) else { continue };
                        let block = &group.blocks[b];
                        let raw = block.dict.open(slice(&index, &block.dict)).unwrap();
                        let Some(entry) = find(&raw, directory.version, group, block, &term).unwrap() else { continue };
                        let shared;
                        let bytes: &[u8] = match &entry.place {
                            Place::Shared(_) => {
                                shared = block.postings.open(slice(&index, &block.postings)).unwrap();
                                &shared
                            }
                            Place::Own { range, .. } => &index[range.start as usize..range.end as usize],
                        };
                        kinds[match entry.place {
                            Place::Shared(_) => 0,
                            Place::Own { encoding: ROWS, .. } => 1,
                            Place::Own { .. } => 2,
                        }] += 1;
                        let term_rows = entry.open_rows(group, bytes).unwrap().into_owned();
                        counted += term_rows.count_in(&set).unwrap();
                        term_rows.add_to(&mut gathered).unwrap();
                        // Those of its rows that are in the set, and where
                        // each row of the row group stands among its rows.
                        let mut walked = Vec::new();
                        term_rows.for_each(|row| walked.push(row)).unwrap();
                        let mut met = Vec::new();
                        term_rows.for_each_in(&set, |row| met.push(row)).unwrap();
                        let in_set: Vec<u32> = walked.iter().copied().filter(|&row| set[row as usize / 64] >> (row % 64) & 1 == 1).collect();
                        assert!(met == in_set, "{name} = {value}, groups of {group_rows}");
                        let mut ranks = term_rows.ranks();
                        let mut held = walked.iter().copied().enumerate().peekable();
                        for row in group.first_row.saturating_sub(2)..group.first_row + group.n_rows + 2 {
                            let wanted = held.next_if(|(_, next)| *next == row).map(|(k, _)| k as u32);
                            assert_eq!(ranks.rank(row).unwrap(), wanted, "{name} = {value}, row {row}, groups of {group_rows}");
                        }
                        assert!(held.next().is_none());
                        assert!(ranks.rank(group.first_row).is_err());
                        // And asked only for some rows: the rows between are not walked.
                        let mut ranks = term_rows.ranks();
                        for (k, &row) in walked.iter().enumerate().filter(|(k, _)| k % 7 == 3) {
                            assert_eq!(ranks.rank(row).unwrap(), Some(k as u32));
                            assert_eq!(ranks.rank(row).unwrap(), Some(k as u32));
                        }
                    }
                    let wanted = &expected[&term];
                    assert_eq!(counted, wanted.iter().filter(|&&row| set[row as usize / 64] >> (row % 64) & 1 == 1).count() as u64, "{name} = {value}, groups of {group_rows}");
                    let mut all = vec![0u64; set.len()];
                    for &row in wanted {
                        all[row as usize / 64] |= 1 << (row % 64);
                    }
                    assert!(gathered == all, "{name} = {value}, groups of {group_rows}");
                }
                // A value's rows are apart from its block's other terms,
                // however few: a list of them, or a bit for each row of the
                // row group. The directory says so, and lists every value.
                assert!(directory.values_listed && kinds[0] == 0, "{kinds:?}");
                if group_rows == 1 << 20 {
                    assert!(kinds[1] > 0 && kinds[2] > 0, "{kinds:?}");
                }
                for group in &directory.groups {
                    let listed: Vec<&[u8]> = group.own.iter().flatten().map(|listed| &*listed.term).filter(|term| term[0] == 0).collect();
                    let held: Vec<&[u8]> = found.iter().filter(|(term, rows)| term[0] == 0 && rows.iter().any(|row| (group.first_row..group.first_row + group.n_rows).contains(row))).map(|(term, _)| term.as_slice()).collect();
                    assert!(listed == held, "the values listed, groups of {group_rows}");
                }
            }
        }
    }

    /// The words of a bitmap are its rows, whatever its length: the last
    /// bytes of a bitmap whose bytes are not a multiple of eight are a word
    /// too. And what is counted against a set of rows, added to one and met
    /// in one is what a walk of the rows gives, wherever the set ends, and
    /// where the row group does not begin with a word of the file's rows.
    #[test]
    fn the_words_of_a_bitmap_are_its_rows_whatever_its_length() {
        fn in_set(set: &[u64], row: u32) -> bool {
            set.get((row / 64) as usize).is_some_and(|word| word >> (row % 64) & 1 == 1)
        }
        for bytes in 0..=17u32 {
            // A row group of every number of rows that takes so many bytes.
            for n_rows in (bytes * 8).saturating_sub(7)..=bytes * 8 {
                // No two bytes alike, the first and the last row of each
                // held, and nothing in the last byte past the row group.
                let mut raw: Vec<u8> = (0..bytes as u8).map(|i| 0x81 | (i + 1) << 1).collect();
                if let Some(last) = raw.last_mut() {
                    *last &= 0xffu8 >> (bytes * 8 - n_rows);
                }
                let held: Vec<u32> = (0..n_rows).filter(|row| raw[(row / 8) as usize] >> (row % 8) & 1 == 1).collect();
                // Row groups that begin where a word of the file's rows
                // does, and one that does not: its bits are not words.
                for first_row in [0u32, 64, 448, 40] {
                    let said = format!("{n_rows} rows from row {first_row}");
                    let term_rows = TermRows { rows: held.len() as u32, first_row, n_rows, bitmap: true, raw: Cow::Borrowed(&raw) };
                    let mut walked = Vec::new();
                    term_rows.for_each(|row| walked.push(row)).unwrap();
                    assert!(walked.iter().map(|row| row - first_row).eq(held.iter().copied()), "{said}");

                    // The words, beside those built from the rows.
                    if first_row % 64 == 0 {
                        let mut built = vec![0u64; raw.len().div_ceil(8)];
                        for within in &held {
                            built[(within / 64) as usize] |= 1 << (within % 64);
                        }
                        let words: Vec<u64> = term_rows.words().expect("a bitmap that begins where a word does").collect();
                        assert!(words == built, "{said}: {words:x?} and not {built:x?}");
                    } else {
                        assert!(term_rows.words().is_none(), "{said}");
                    }

                    // Sets of the file's rows: every row; some of them; a
                    // set that ends with the row group's last word, one a
                    // word short of that, and one that ends before the row
                    // group's first word.
                    let (first_word, words_to_hold) = ((first_row / 64) as usize, (first_row as usize + n_rows as usize).div_ceil(64));
                    let every = vec![u64::MAX; words_to_hold + 1];
                    let some: Vec<u64> = (0..words_to_hold as u32 + 1).map(|word| 0xb6db_6db6_db6d_b6dbu64.rotate_left(word * 7)).collect();
                    let sets = [&every[..], &some[..], &some[..words_to_hold], &some[..words_to_hold.saturating_sub(1)], &some[..first_word.saturating_sub(1)]];
                    for set in sets {
                        let wanted: Vec<u32> = walked.iter().copied().filter(|&row| in_set(set, row)).collect();
                        assert_eq!(term_rows.count_in(set).unwrap(), wanted.len() as u64, "{said}, a set of {} words", set.len());
                        let mut met = Vec::new();
                        term_rows.for_each_in(set, |row| met.push(row)).unwrap();
                        assert!(met == wanted, "{said}, a set of {} words", set.len());
                    }
                    // Added to a set that holds rows already.
                    let (mut gathered, mut wanted) = (some.clone(), some.clone());
                    term_rows.add_to(&mut gathered).unwrap();
                    for row in &walked {
                        wanted[(row / 64) as usize] |= 1 << (row % 64);
                    }
                    assert!(gathered == wanted, "{said}");
                    // And refused, with nothing added, for a set a word
                    // too short to hold the row group.
                    if words_to_hold > 0 {
                        let mut too_short = some[..words_to_hold - 1].to_vec();
                        assert!(term_rows.add_to(&mut too_short).is_err(), "{said}");
                        assert!(too_short == some[..words_to_hold - 1], "{said}");
                    }
                }
            }
        }
    }

    /// The walk of a term's rows as it was before rows were taken eight at
    /// a time: a row at each turn. What [`for_each_row`] is held to.
    fn for_each_row_one_by_one(postings: &[u8], rows: u32, first_row: u32, n_rows: u32, mut f: impl FnMut(u32)) -> Result<()> {
        let (mut pos, mut row) = (0usize, 0u32);
        for _ in 0..rows {
            let (mut delta, mut shift) = (0u32, 0);
            loop {
                let Some(&byte) = postings.get(pos) else { bail!("index: postings end early") };
                pos += 1;
                delta |= u32::from(byte & 0x7f) << shift;
                if byte < 0x80 {
                    break;
                }
                shift += 7;
                ensure!(shift <= 28, "index: a posting is too long");
            }
            row = row.checked_add(delta).filter(|&r| r < n_rows).context("index: a posting is outside its row group")?;
            f(first_row + row);
        }
        ensure!(pos == postings.len(), "index: postings have bytes left over");
        Ok(())
    }

    /// A difference in the fewest bytes that say it, or in `bytes` bytes
    /// where that is more: six are one more than a difference may be.
    fn difference(out: &mut Vec<u8>, mut delta: u32, bytes: usize) {
        for at in 1.. {
            let last = delta < 0x80 && at >= bytes;
            out.push(delta as u8 & 0x7f | if last { 0 } else { 0x80 });
            delta >>= 7;
            if last {
                break;
            }
        }
    }

    /// What `f` gave, and how many times it added to a count kept for the
    /// tests: [`EIGHTS_TAKEN`] or [`COUNTS_BY_INDEX`].
    fn times<T>(count: &'static std::thread::LocalKey<std::cell::Cell<u64>>, f: impl FnOnce() -> T) -> (T, u64) {
        count.with(|count| count.set(0));
        let given = f();
        (given, count.with(|count| count.get()))
    }

    /// Where a walk of these postings must take eight rows at once: which of
    /// the term's rows, counted from none, is the first of each eight. Told
    /// from where each difference begins and from how many rows the walk of
    /// a row at a turn gave: at a row with eight rows or more left whose
    /// eight differences are a byte each, the eighth of them a row that walk
    /// gave and so within the row group, eight are taken and the walk goes on
    /// after them; at any other row, one. Nowhere in a term that is not
    /// walked by eights.
    fn eights_in(postings: &[u8], rows: u32, given: usize) -> Vec<usize> {
        let mut eights = Vec::new();
        if !mostly_a_byte_apart(postings, rows) {
            return eights;
        }
        let begins: Vec<usize> = std::iter::once(0).chain(postings.iter().enumerate().filter(|(_, byte)| **byte < 0x80).map(|(at, _)| at + 1)).collect();
        let mut at = 0usize;
        while at < given {
            if rows as usize - at >= 8 && given - at >= 8 && begins.get(at + 8) == Some(&(begins[at] + 8)) {
                eights.push(at);
                at += 8;
            } else {
                at += 1;
            }
        }
        eights
    }

    /// Both walks over the same postings: the rows each gave, in the order
    /// given, and how each ended, which must be the same; and eight rows
    /// taken at once as many times as the postings say they must be
    /// (`eights_in`). Then the term's rows counted in a set, held to the rows
    /// the walk of one row at a turn gave that are in it: a set of no words,
    /// of the words up to the middle row's, of those before the last row's,
    /// of a word more than the last row's, and of the row group's words and
    /// no more; each with every bit and with every other one; the set's
    /// words read by index where it has one for every row of the row group,
    /// and only there. Says how many rows, and the error if the walk ended in
    /// one.
    fn walks_alike(postings: &[u8], rows: u32, first_row: u32, n_rows: u32, old: &mut Vec<u32>, new: &mut Vec<u32>) -> (usize, Option<String>) {
        static EVERY: [u64; 2_048] = [u64::MAX; 2_048];
        static OTHER: [u64; 2_048] = [0x5555_5555_5555_5555; 2_048];
        old.clear();
        new.clear();
        let was = for_each_row_one_by_one(postings, rows, first_row, n_rows, |row| old.push(row)).err().map(|err| format!("{err:#}"));
        let (is, taken) = times(&EIGHTS_TAKEN, || for_each_row(postings, rows, first_row, n_rows, |row| new.push(row)).err().map(|err| format!("{err:#}")));
        assert!(old == new && was == is, "{rows} rows from row {first_row} in a row group of {n_rows}, postings {postings:?}: one by one {} rows and {was:?}, by eights {} rows and {is:?}", old.len(), new.len());
        assert_eq!(taken, eights_in(postings, rows, old.len()).len() as u64, "{rows} rows from row {first_row} in a row group of {n_rows}, postings {postings:?}: the times eight rows were taken at once");
        let term = TermRows { rows, first_row, n_rows, bitmap: false, raw: Cow::Borrowed(postings) };
        let words = |row: Option<&u32>| row.map_or(0, |row| (row / 64) as usize + 1);
        let of_group = (u64::from(first_row) + u64::from(n_rows)).div_ceil(64) as usize;
        for len in [0, words(old.get(old.len() / 2)), words(old.last()).saturating_sub(1), words(old.last()) + 1, of_group] {
            for of in [&EVERY, &OTHER] {
                // A row past the set's end is in none of its words.
                let set = &of[..len.min(of.len())];
                let counted = old.iter().filter(|&&row| set.get((row / 64) as usize).is_some_and(|word| word >> (row % 64) & 1 == 1)).count() as u64;
                let (said, by_index) = times(&COUNTS_BY_INDEX, || term.count_in(set).map_err(|err| format!("{err:#}")));
                assert_eq!(said, was.clone().map_or(Ok(counted), Err), "{rows} rows from row {first_row} in a row group of {n_rows}, postings {postings:?}, counted in a set of {} words", set.len());
                let reaches = u64::from(first_row) + u64::from(n_rows) <= set.len() as u64 * 64;
                assert_eq!(by_index, u64::from(reaches), "{rows} rows from row {first_row} in a row group of {n_rows}, counted in a set of {} words: the counts that read it by index", set.len());
            }
        }
        (new.len(), is)
    }

    #[test]
    fn rows_taken_eight_at_a_time_are_the_rows_taken_one_by_one() {
        let (mut old, mut new, mut ends) = (Vec::new(), Vec::new(), BTreeSet::new());
        let mut alike = |postings: &[u8], rows: u32, first_row: u32, n_rows: u32| {
            let (given, end) = walks_alike(postings, rows, first_row, n_rows, &mut old, &mut new);
            ends.insert(end.clone().unwrap_or_default());
            (given, end.is_some())
        };
        // Rows a byte apart, none to seventeen of them, before a difference of two bytes to five, said
        // in its fewest bytes or in more; then rows a byte apart again, few, so that the term is walked
        // a row at a turn, or forty, so that it is walked by eights whatever the difference. The last
        // row is the row group's last, and then one past it.
        for run in 0..=17usize {
            for (long, bytes) in [(0x80u32, 2usize), (0x3fff, 2), (0x4000, 3), (0x20_0000, 4), (0x1000_0000, 5), (5, 2), (5, 5), (0, 3)] {
                for after in [0usize, 1, 7, 8, 9, 16, 40] {
                    let (mut postings, mut last) = (Vec::new(), 0u32);
                    for delta in (0..run).map(|at| [1u32, 0, 127, 2][at % 4]).chain([long]).chain((0..after).map(|at| [3u32, 0, 1, 126][at % 4])) {
                        difference(&mut postings, delta, if delta == long { bytes } else { 1 });
                        last += delta;
                    }
                    let rows = (run + 1 + after) as u32;
                    assert_eq!(alike(&postings, rows, 64, last + 1), (rows as usize, false), "{run} rows, {long} in {bytes} bytes, {after} rows");
                    let (given, ended) = alike(&postings, rows, 64, last);
                    assert!(given < rows as usize && ended, "{run} rows, {long} in {bytes} bytes, {after} rows");
                }
            }
        }
        // Rows a byte apart, and rows that are one row several times. The row group ends at every row of
        // the walk, one row after it and two, so that the eighth of a group of eight is past the end, on
        // it and before it, as is every other. Then the term has fewer rows than its postings, or more:
        // the walk ends inside a group of eight, or its bytes do.
        for rows in 0..=26u32 {
            for step in [[1u8, 1, 1], [0, 2, 127], [0, 0, 0], [127, 127, 127]] {
                let postings: Vec<u8> = (0..rows as usize).map(|at| step[at % 3]).collect();
                let at_row: Vec<u32> = postings.iter().map(|delta| u32::from(*delta)).scan(0u32, |row, delta| Some(std::mem::replace(row, *row + delta) + delta)).collect();
                for n_rows in at_row.iter().flat_map(|row| [*row, row + 1, row + 2]).chain([0, 1]) {
                    let within = at_row.iter().take_while(|row| **row < n_rows).count();
                    assert_eq!(alike(&postings, rows, 128, n_rows), (within, within < rows as usize), "{rows} rows by {step:?} in a row group of {n_rows}");
                }
                let n_rows = at_row.last().map_or(1, |row| row + 1);
                for said in [rows.saturating_sub(8), rows.saturating_sub(1), rows + 1, rows + 8] {
                    if said != rows {
                        assert_eq!(alike(&postings, said, 128, n_rows), (said.min(rows) as usize, true), "{said} rows said of {rows} by {step:?}");
                    }
                }
            }
        }
        // The largest difference, and rows a byte apart that end at the last row a row group may hold,
        // or would pass it: none is taken as one of eight that would not be taken by itself. With 32
        // rows or more before it the term is walked by eights.
        for before in [0u32, 3, 8, 9, 32, 35, 40, 41] {
            for (step, given) in [(1u8, 12usize), (3, 6)] {
                let mut postings = vec![1u8; before as usize];
                difference(&mut postings, u32::MAX - 20 - before, 1);
                postings.extend([step; 12]);
                assert_eq!(alike(&postings, before + 13, 0, u32::MAX), (before as usize + 1 + given, given < 12), "{before} rows before, then by {step}");
            }
        }
        // A difference that says more than a row's number can, one of a byte too many, and postings
        // that end inside one: by themselves, and after 56 rows a byte apart, where the term is
        // walked by eights.
        for (ends_in, rows, given) in [(vec![0xffu8, 0xff, 0xff, 0xff, 0x7f], 1u32, 0usize), (vec![1, 0xff, 0xff, 0xff, 0xff, 0x0f], 2, 1), (vec![0x80, 0x80, 0x80, 0x80, 0x80, 0x00], 1, 0), (vec![2, 0x80], 2, 1), (vec![0xff, 0xff], 1, 0)] {
            for before in [0usize, 56] {
                let postings = [vec![1u8; before], ends_in.clone()].concat();
                assert_eq!(mostly_a_byte_apart(&postings, rows + before as u32), before == 56, "{postings:?}");
                assert_eq!(alike(&postings, rows + before as u32, 0, u32::MAX), (given + before, true), "{postings:?}");
            }
        }
        // Terms at the line between the two walks, and a difference to each side of it: as many
        // differences of two bytes as an eighth of the rows, one fewer and one more; first in the
        // term, last, and spread through it.
        for rows in [8u32, 9, 15, 16, 17, 24, 40, 64, 65] {
            for longer in [(rows / 8).saturating_sub(1), rows / 8, rows / 8 + 1] {
                for place in 0..3u32 {
                    let (mut postings, mut last) = (Vec::new(), 0u32);
                    for at in 0..rows {
                        let long = match place {
                            0 => at < longer,
                            1 => at >= rows - longer,
                            _ => longer > 0 && at % (rows / longer) == 0 && at / (rows / longer) < longer,
                        };
                        let delta = if long { 128 + at } else { 1 + at % 3 };
                        difference(&mut postings, delta, 1);
                        last += delta;
                    }
                    assert_eq!(postings.len() as u32, rows + longer, "{rows} rows, {longer} of them two bytes, placed {place}");
                    assert_eq!(mostly_a_byte_apart(&postings, rows), longer < rows / 8, "{rows} rows, {longer} of them two bytes");
                    assert_eq!(alike(&postings, rows, 7, last + 1), (rows as usize, false), "{rows} rows, {longer} of them two bytes, placed {place}");
                    assert_eq!(alike(&postings, rows, 7, last), (rows as usize - 1, true), "{rows} rows, {longer} of them two bytes, placed {place}");
                }
            }
        }
        let ends: Vec<&str> = ends.iter().map(String::as_str).collect();
        assert_eq!(ends, ["", "index: a posting is outside its row group", "index: a posting is too long", "index: postings end early", "index: postings have bytes left over"]);
    }

    #[test]
    fn eight_rows_are_taken_at_once_wherever_they_can_be() {
        // What the rows a walk gives cannot tell: that the walk by eights is the road taken. Whether a
        // walk ended well, and the times it took eight rows at once. Of rows a byte apart, every eight.
        let eights = |postings: &[u8], rows: u32, n_rows: u32| times(&EIGHTS_TAKEN, || for_each_row(postings, rows, 0, n_rows, |_| ()).is_ok());
        for (rows, taken) in [(0u32, 0u64), (7, 0), (8, 1), (15, 1), (16, 2), (63, 7), (64, 8), (1_000, 125)] {
            assert_eq!(eights(&vec![1; rows as usize], rows, rows + 1), (true, taken), "{rows} rows a byte apart");
        }
        // The eighth row is one past the row group: not taken as one of eight, and the walk ends at it.
        // So the second eight of sixteen, after the first were taken.
        assert_eq!(eights(&[1; 8], 8, 8), (false, 0));
        assert_eq!(eights(&[1; 16], 16, 16), (false, 1));
        // Sixteen rows are said and twelve bytes are there: the first eight, and no eight of four bytes.
        assert_eq!(eights(&[1; 12], 16, 1_000), (false, 1));
        // A difference of two bytes after eight rows: the eight before it, the eight after it, and the
        // last seven one by one.
        let mut postings = vec![1u8; 8];
        postings.extend([0x80, 0x01]);
        postings.extend([1u8; 15]);
        assert_eq!(eights(&postings, 24, 1_000), (true, 2));
        // A term with as many longer differences as an eighth of its rows is walked a row at a turn:
        // none, though its first eight rows are a byte apart.
        let mut postings = vec![1u8; 14];
        postings.extend([0x80, 0x01, 0x80, 0x01]);
        assert!(!mostly_a_byte_apart(&postings, 16));
        assert_eq!(eights(&postings, 16, 1_000), (true, 0));
    }

    #[test]
    fn a_set_that_reaches_the_row_group_is_read_by_index() {
        // What a count cannot tell: which way its set was read. The count, and the counts that read
        // the set by index: one where the set has a word for every row of the row group, counted from
        // the file's first row; none where it is a word shorter, and the rows past it are in none.
        let by_index = |term: &TermRows, set: &[u64]| times(&COUNTS_BY_INDEX, || term.count_in(set).unwrap());
        let postings = [1u8; 100];
        for (first_row, n_rows, words) in [(0u32, 101u32, 2usize), (27, 101, 2), (28, 101, 3), (0, 128, 2), (0, 129, 3), (64, 101, 3)] {
            let term = TermRows { rows: 100, first_row, n_rows, bitmap: false, raw: Cow::Borrowed(&postings) };
            assert_eq!(by_index(&term, &vec![u64::MAX; words]), (100, 1), "from row {first_row}, a row group of {n_rows}, a set of {words} words");
            let within = (1..=100u32).filter(|row| (first_row + row) / 64 < words as u32 - 1).count() as u64;
            assert_eq!(by_index(&term, &vec![u64::MAX; words - 1]), (within, 0), "from row {first_row}, a row group of {n_rows}, a set of a word fewer than {words}");
        }
        // A bit a row, in a row group that begins off a word's first row: rows 8, 10 and 23. By index
        // too where the set reaches the row group; one that begins on a word's first row is counted a
        // word at a time, and no row's word is read by index.
        let bits = [0b0000_0101u8, 0b1000_0000];
        let term = TermRows { rows: 3, first_row: 8, n_rows: 16, bitmap: true, raw: Cow::Borrowed(&bits) };
        assert_eq!(by_index(&term, &[1 << 10 | 1 << 23 | 1 << 24]), (2, 1));
        assert_eq!(by_index(&term, &[]), (0, 0));
        let term = TermRows { rows: 3, first_row: 64, n_rows: 16, bitmap: true, raw: Cow::Borrowed(&bits) };
        assert_eq!(by_index(&term, &[0, 1 << 2 | 1 << 15 | 1 << 16]), (2, 0));
        // The largest difference a term may hold, in a row group of as many rows as one may have: 40
        // rows a byte apart, then the row 20 before the last a row may be, and twelve more a byte
        // apart. The set that reaches them has 1 << 26 words; it is asked for as zeroes and only the
        // words written and read here are ever touched. Five of the six rows set are the term's.
        let mut postings = vec![1u8; 40];
        difference(&mut postings, u32::MAX - 60, 1);
        postings.extend([1u8; 12]);
        let term = TermRows { rows: 53, first_row: 0, n_rows: u32::MAX, bitmap: false, raw: Cow::Borrowed(&postings) };
        let mut set = vec![0u64; 1 << 26];
        for row in [2u32, 40, u32::MAX - 20, u32::MAX - 9, u32::MAX - 8, u32::MAX - 7] {
            set[(row / 64) as usize] |= 1 << (row % 64);
        }
        assert_eq!(by_index(&term, &set), (5, 1));
        // A word shorter, the set does not reach the row group: the term's last thirteen rows are
        // past it, and each is asked for, not read.
        assert_eq!(by_index(&term, &set[..set.len() - 1]), (2, 0));
    }

    /// [`TermRows::add_to`] as it was for rows held as differences: each
    /// row's bit put into its word of the set at once, the rows walked a row
    /// at a turn.
    fn add_to_at_every_row(postings: &[u8], rows: u32, first_row: u32, n_rows: u32, set: &mut [u64]) -> Result<()> {
        ensure!(u64::from(first_row) + u64::from(n_rows) <= set.len() as u64 * 64, "index: a row group lies outside its file");
        for_each_row_one_by_one(postings, rows, first_row, n_rows, |row| set[(row / 64) as usize] |= 1 << (row % 64))
    }

    /// One term's rows added both ways to a set that is `before`: the two
    /// sets after, which must be the same, as must how each way ended; and
    /// a word of the set written as many times as the postings say it must
    /// be: once for each row, but once only for the eight rows of each eight
    /// the walk takes (`eights_in`) whose first row and last are of one
    /// word. Says the set, the error if the adding ended in one, and how
    /// many such eights there were. `given` is left holding the rows the
    /// walk of a row at a turn gave, none if the set was refused.
    fn adds_alike(postings: &[u8], rows: u32, first_row: u32, n_rows: u32, before: &[u64], given: &mut Vec<u32>) -> (Vec<u64>, Option<String>, u64) {
        let term = TermRows { rows, first_row, n_rows, bitmap: false, raw: Cow::Borrowed(postings) };
        let (mut old, mut new) = (before.to_vec(), before.to_vec());
        let was = add_to_at_every_row(postings, rows, first_row, n_rows, &mut old).err().map(|err| format!("{err:#}"));
        let (is, written) = times(&WORDS_WRITTEN, || term.add_to(&mut new).err().map(|err| format!("{err:#}")));
        assert!(old == new && was == is, "{rows} rows from row {first_row} in a row group of {n_rows}, postings {postings:?}, to a set of {} words: at every row {was:?}, eight together {is:?}", before.len());
        given.clear();
        if u64::from(first_row) + u64::from(n_rows) <= before.len() as u64 * 64 {
            let _ = for_each_row_one_by_one(postings, rows, first_row, n_rows, |row| given.push(row));
        }
        let together = eights_in(postings, rows, given.len()).iter().filter(|&&at| given[at] / 64 == given[at + 7] / 64).count() as u64;
        assert_eq!(written, given.len() as u64 - 7 * together, "{rows} rows from row {first_row} in a row group of {n_rows}, postings {postings:?}, to a set of {} words: the times a word of the set was written, with {together} eights of one word", before.len());
        (new, is, together)
    }

    #[test]
    fn eight_rows_of_one_word_are_added_together_and_the_set_is_the_same() {
        let mut given = Vec::new();
        // What the set cannot tell: that eight rows of one word ARE put in together, their word
        // written once and not eight times (`adds_alike` holds the writes to the eights it says).
        // Sixteen rows a byte apart from the file's first row are rows 1 to 16: two eights of the
        // first word. From row 60, rows 61 to 68 are of two words and are added one after another,
        // rows 69 to 76 of one. Rows eight apart: an eight of them is of one word only if it begins
        // the word. Seven rows are no eight; nor are sixteen of a term the walk takes a row at a
        // turn.
        let empty = [0u64; 8];
        assert_eq!(adds_alike(&[1; 16], 16, 0, 17, &empty, &mut given).2, 2);
        assert_eq!(adds_alike(&[1; 16], 16, 60, 17, &empty, &mut given).2, 1);
        assert_eq!(adds_alike(&[8; 8], 8, 56, 65, &empty, &mut given).2, 1);
        assert_eq!(adds_alike(&[8; 8], 8, 0, 65, &empty, &mut given).2, 0);
        assert_eq!(adds_alike(&[1; 7], 7, 0, 8, &empty, &mut given).2, 0);
        let mut postings = vec![1u8; 14];
        postings.extend([0x80, 0x01, 0x80, 0x01]);
        assert!(!mostly_a_byte_apart(&postings, 16));
        assert_eq!(adds_alike(&postings, 16, 0, 300, &empty, &mut given), (vec![0x7ffe, 0, 1 << 14, 0, 1 << 14, 0, 0, 0], None, 0));
        // A bit a row, in a row group that begins off a word's first row (rows 8, 10 and 23), is
        // walked as bits and added a row at a time, as it was: none of it by the adding of rows held
        // as differences, whose writes are the ones counted.
        let bits = [0b0000_0101u8, 0b1000_0000];
        let mut set = [1u64 << 63];
        let written = times(&WORDS_WRITTEN, || TermRows { rows: 3, first_row: 8, n_rows: 16, bitmap: true, raw: Cow::Borrowed(&bits) }.add_to(&mut set).unwrap()).1;
        assert_eq!((set, written), ([1 << 63 | 1 << 8 | 1 << 10 | 1 << 23], 0));
        // Rows next to one another, rows 8, 9, 63, 64 and 65 apart, which are of the next word or
        // not, and rows further apart than a word; none to twenty of them, so that an eight ends a
        // word, begins one and lies across two, and a walk ends inside an eight. The row group begins
        // where a word does and where none does. The set holds nothing, every row, or some: what it
        // held it holds.
        let mut wanted = Vec::new();
        for rows in 0..=20u32 {
            for step in [1u8, 2, 8, 9, 31, 63, 64, 65, 127] {
                for first_row in [0u32, 1, 57, 60, 63, 64, 100] {
                    let postings = vec![step; rows as usize];
                    let n_rows = rows * u32::from(step) + 1;
                    let words = (first_row + n_rows).div_ceil(64) as usize;
                    for (held, more) in [(0u64, 0usize), (u64::MAX, 0), (0x8421_0842_1084_2108, 2)] {
                        let before = vec![held; words + more];
                        let (after, end, _) = adds_alike(&postings, rows, first_row, n_rows, &before, &mut given);
                        assert_eq!(end, None, "{rows} rows by {step} from row {first_row}");
                        // The set by the rows themselves, and not by the adding as it was.
                        wanted.clone_from(&before);
                        (1..=rows).for_each(|row| wanted[((first_row + row * u32::from(step)) / 64) as usize] |= 1 << ((first_row + row * u32::from(step)) % 64));
                        assert_eq!(after, wanted, "{rows} rows by {step} from row {first_row}");
                        // The last row is one past the row group: the rows before it are in the set.
                        if rows > 0 {
                            let (after, end, _) = adds_alike(&postings, rows, first_row, n_rows - 1, &before, &mut given);
                            wanted.clone_from(&before);
                            (1..rows).for_each(|row| wanted[((first_row + row * u32::from(step)) / 64) as usize] |= 1 << ((first_row + row * u32::from(step)) % 64));
                            assert_eq!((after, end.as_deref()), (wanted.clone(), Some("index: a posting is outside its row group")), "{rows} rows by {step} from row {first_row}");
                        }
                        // A set a word too short for the row group is refused, and left as it was.
                        if words > 0 {
                            let (after, end, together) = adds_alike(&postings, rows, first_row, n_rows, &before[..words - 1], &mut given);
                            assert_eq!((after.as_slice(), end.as_deref(), together), (&before[..words - 1], Some("index: a row group lies outside its file"), 0));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn eight_rows_of_one_word_are_added_together_at_the_end_of_the_largest_set() {
        // A set of 1 << 26 words has a bit for every row a `u32` counts. In a row group that ends at
        // the last of them, the numbers of an eight's rows are sums that reach `u32::MAX` and may
        // not pass it. Each set is asked for as zeroes and touched only where it is written and
        // read: its last four words, where the rows are, and its first four, where a row whose
        // number had wrapped would be.
        let (mut old, mut new) = (vec![0u64; 1 << 26], vec![0u64; 1 << 26]);
        let top = (1usize << 26) - 4;
        let mut added = |postings: &[u8], rows: u32, first_row: u32, n_rows: u32| {
            for set in [&mut old, &mut new] {
                set[..4].fill(0);
                set[top..].fill(0);
            }
            let was = add_to_at_every_row(postings, rows, first_row, n_rows, &mut old).err().map(|err| format!("{err:#}"));
            let term = TermRows { rows, first_row, n_rows, bitmap: false, raw: Cow::Borrowed(postings) };
            let (is, written) = times(&WORDS_WRITTEN, || term.add_to(&mut new).err().map(|err| format!("{err:#}")));
            assert!(
                was == is && old[top..] == new[top..] && old[..4] == [0; 4] && new[..4] == [0; 4],
                "{rows} rows from row {first_row} in a row group of {n_rows}, postings {postings:?}: at every row {was:?} and {:x?}, eight together {is:?} and {:x?}",
                &old[top..],
                &new[top..]
            );
            ([new[top], new[top + 1], new[top + 2], new[top + 3]], is, written)
        };
        // The row group is the file's last 200 rows: its first is row 56 of the fourth word from
        // the set's end. Sixteen rows a byte apart: the first eight are of two words and are
        // written one after another, the second eight are of one word and written once.
        let last_200 = u32::MAX - 199;
        assert_eq!(added(&[1; 16], 16, last_200, 200), ([0xfe00_0000_0000_0000, 0x1ff, 0, 0], None, 9));
        // The row 183 rows in and sixteen after it: two eights of the last word, and the last row of
        // the second is the last row a `u32` counts.
        let mut postings = vec![0xb7u8, 0x01];
        postings.extend([1u8; 16]);
        assert_eq!(added(&postings, 17, last_200, 200), ([0, 0, 0, 0xffff_8000_0000_0000], None, 3));
        // Rows ten apart, the last of them the last row of all: two eights, each of two words.
        let mut postings = vec![49u8];
        postings.extend([10u8; 15]);
        let tens = [0, 1 << 41 | 1 << 51 | 1 << 61, 1 << 7 | 1 << 17 | 1 << 27 | 1 << 37 | 1 << 47 | 1 << 57, 1 << 3 | 1 << 13 | 1 << 23 | 1 << 33 | 1 << 43 | 1 << 53 | 1 << 63];
        assert_eq!(added(&postings, 16, last_200, 200), (tens, None, 16));
        // The sixteenth row is one past a row group that ends at the set's last row: the fifteen
        // before it are in the set, eight of them written at once.
        assert_eq!(added(&[1; 16], 16, u32::MAX - 15, 16), ([0, 0, 0, 0xfffe_0000_0000_0000], Some("index: a posting is outside its row group".to_string()), 8));
    }

    #[test]
    fn eight_rows_of_one_word_are_added_together_and_the_set_is_the_same_of_any_postings() {
        // A million terms by chance, their rows next to one another, up to 3 apart, up to 9, or up to
        // 127 (eight rows are of one word often, now and then, hardly ever), each to a set by chance:
        // empty, full, or of words by chance; as long as the row group needs, longer, or a word too
        // short. Slow where `RUST_BACKTRACE` is set, as the walk's test by chance is: every error
        // made keeps where it was made.
        let mut next = by_chance(0x2545_f491_4f6c_dd1d);
        let (mut postings, mut before, mut given) = (Vec::new(), Vec::new(), Vec::new());
        let (mut well, mut refused, mut together) = (0u32, 0u32, 0u64);
        for _ in 0..1_000_000 {
            let apart = [1, 3, 9, 127][(next() % 4) as usize];
            let (rows, first_row, n_rows) = postings_by_chance(&mut next, apart, &mut postings);
            let (first_row, n_rows) = (first_row % 2_048, n_rows.min(8_192));
            let words = ((first_row + n_rows).div_ceil(64) as usize + [0, 0, 0, 1, 2][(next() % 5) as usize]).saturating_sub(usize::from(next() % 16 == 0));
            let kind = next() % 3;
            before.clear();
            before.extend((0..words).map(|_| [0, u64::MAX, next() << 16 ^ next()][kind as usize]));
            let (_, end, eights) = adds_alike(&postings, rows, first_row, n_rows, &before, &mut given);
            well += u32::from(end.is_none());
            refused += u32::from(end.as_deref() == Some("index: a row group lies outside its file"));
            together += eights;
        }
        // A good share end well, a good many sets are refused, and eight rows went into a set
        // together many times: as many as the postings said they must, term by term (`adds_alike`).
        assert!(well > 150_000 && refused > 30_000 && together > 300_000, "{well} ended well, {refused} were refused for a set too short, eight rows were put in together {together} times");
    }

    /// [`RowRanks::rank`] as it was for rows held as differences: its place,
    /// the rows it has read and the last of them read and written where they
    /// are kept at every row, and a row read at each turn. What `rank` is
    /// held to.
    fn rank_a_row_at_a_turn(ranks: &mut RowRanks<'_>, row: u32) -> Result<Option<u32>> {
        ensure!(row >= ranks.asked, "index: rows asked of a term out of order");
        ranks.asked = row;
        let of = ranks.of;
        let Some(within) = row.checked_sub(of.first_row).filter(|within| *within < of.n_rows) else { return Ok(None) };
        let raw: &[u8] = &of.raw;
        assert!(!of.bitmap, "the rank of a bit a row is as it was");
        loop {
            if ranks.before > 0 && ranks.last >= within {
                return Ok((ranks.last == within).then(|| ranks.before - 1));
            }
            if ranks.before == of.rows {
                return Ok(None);
            }
            let (mut delta, mut shift) = (0u32, 0);
            loop {
                let Some(&byte) = raw.get(ranks.at) else { bail!("index: postings end early") };
                ranks.at += 1;
                delta |= u32::from(byte & 0x7f) << shift;
                if byte < 0x80 {
                    break;
                }
                shift += 7;
                ensure!(shift <= 28, "index: a posting is too long");
            }
            ranks.last = ranks.last.checked_add(delta).filter(|&r| r < of.n_rows).context("index: a posting is outside its row group")?;
            ranks.before += 1;
        }
    }

    /// How many times the asking of a term for `asks` must pass eight rows
    /// at once, told from where each difference begins and from the rows the
    /// walk of a row at a turn gave (`given`, as rows of the file): before a
    /// row asked that is eight rows or more past the last row read, with
    /// eight rows or more left, eight differences of a byte each are passed
    /// if the eighth row is before the row asked, and read up to the row
    /// asked if it is not; any other row is read by itself. None in a term
    /// that is not walked by eights. A row the walk did not give is one the
    /// asking ends at, in an error.
    fn eights_to_pass(postings: &[u8], rows: u32, first_row: u32, n_rows: u32, given: &[u32], asks: &[u32]) -> u64 {
        if !mostly_a_byte_apart(postings, rows) {
            return 0;
        }
        let begins: Vec<usize> = std::iter::once(0).chain(postings.iter().enumerate().filter(|(_, byte)| **byte < 0x80).map(|(at, _)| at + 1)).collect();
        // The row group's row of the term's row `read`, counted from 1; row 0 where none is read.
        let last = |read: usize| if read == 0 { 0 } else { given[read - 1] - first_row };
        let (mut read, mut passed, mut asked) = (0usize, 0u64, 0u32);
        for row in asks {
            if *row < asked {
                break;
            }
            asked = *row;
            let Some(within) = row.checked_sub(first_row).filter(|within| *within < n_rows) else { continue };
            while !(read > 0 && last(read) >= within || read == rows as usize) {
                if read == given.len() {
                    return passed;
                }
                let eight_whole = begins.get(read + 8) == Some(&(begins[read] + 8));
                if rows as usize - read >= 8 && within - last(read) >= 8 && eight_whole {
                    if given.len() - read >= 8 && last(read + 8) < within {
                        (read, passed) = (read + 8, passed + 1);
                        continue;
                    }
                    // Read up to the row asked, or to the row the walk ended before.
                    read += 1;
                    while last(read) < within {
                        if read == given.len() {
                            return passed;
                        }
                        read += 1;
                    }
                    continue;
                }
                read += 1;
            }
        }
        passed
    }

    /// How many times eight rows were passed at once in the asking of a term
    /// for `asks`, the asking held to the walk of a row at a turn on the way
    /// ([`ranks_alike`]).
    fn eights_passed(postings: &[u8], rows: u32, first_row: u32, n_rows: u32, asks: &[u32]) -> u64 {
        times(&EIGHTS_PASSED, || ranks_alike(postings, rows, first_row, n_rows, asks)).1
    }

    /// One term's rows asked for the same rows both ways, in the order given:
    /// what each says of each row, which must be the same, and after each
    /// asking the place each walk has come to, the rows it has read and the
    /// last of them, which must be the same too, an asking that ends in an
    /// error among them. Nothing is asked after an error, as a phrase asks
    /// nothing. And eight rows are passed at once as many times
    /// as the postings and the rows asked say they must be
    /// ([`eights_to_pass`]). Says what was said of each row asked, and
    /// the error if an asking ended in one.
    fn ranks_alike(postings: &[u8], rows: u32, first_row: u32, n_rows: u32, asks: &[u32]) -> (Vec<Option<u32>>, Option<String>) {
        let term = TermRows { rows, first_row, n_rows, bitmap: false, raw: Cow::Borrowed(postings) };
        let (mut old, mut new, mut said, mut end) = (term.ranks(), term.ranks(), Vec::new(), None);
        let passed_before = EIGHTS_PASSED.with(|passed| passed.get());
        for (asked, row) in asks.iter().enumerate() {
            let was = rank_a_row_at_a_turn(&mut old, *row).map_err(|err| format!("{err:#}"));
            let is = new.rank(*row).map_err(|err| format!("{err:#}"));
            assert!(
                was == is && (old.at, old.before, old.last, old.asked) == (new.at, new.before, new.last, new.asked),
                "{rows} rows from row {first_row} in a row group of {n_rows}, postings {postings:?}, asked {:?}: a row at a turn {was:?} at byte {} with {} rows read to row {}, now {is:?} at byte {} with {} rows read to row {}",
                &asks[..=asked],
                old.at,
                old.before,
                old.last,
                new.at,
                new.before,
                new.last
            );
            match is {
                Ok(rank) => said.push(rank),
                Err(error) => {
                    end = Some(error);
                    break;
                }
            }
        }
        let mut given = Vec::new();
        let _ = for_each_row_one_by_one(postings, rows, first_row, n_rows, |row| given.push(row));
        let (passed, to_pass) = (EIGHTS_PASSED.with(|passed| passed.get()) - passed_before, eights_to_pass(postings, rows, first_row, n_rows, &given, asks));
        assert_eq!(passed, to_pass, "{rows} rows from row {first_row} in a row group of {n_rows}, postings {postings:?}, asked {asks:?}: eight rows passed at once");
        (said, end)
    }

    #[test]
    fn a_rank_among_rows_held_as_differences_is_what_it_was() {
        // Forty rows 3 apart, from the row group's row 3 on: every row of the row group asked, the
        // term's or not, then rows 2 apart, 7, 8, 9 and more, and one row only; from a row group
        // that begins where a word of a set does and from two that do not; rows before the row
        // group and after it are no term's. What is said is held to the rows themselves as well.
        let postings = [3u8; 40];
        for first_row in [0u32, 5, 64] {
            for step in [1usize, 2, 7, 8, 9, 25, 40, 119, 120, 121, 500] {
                let asks: Vec<u32> = (0..first_row + 130).step_by(step).collect();
                let (said, end) = ranks_alike(&postings, 40, first_row, 121, &asks);
                let wanted: Vec<Option<u32>> = asks.iter().map(|row| row.checked_sub(first_row).filter(|within| *within > 0 && *within % 3 == 0 && *within <= 120).map(|within| within / 3 - 1)).collect();
                assert_eq!((said, end), (wanted, None), "from row {first_row}, every {step} rows");
            }
        }
        // A row asked twice is said twice; a row asked after a later one is refused.
        assert_eq!(ranks_alike(&postings, 40, 0, 121, &[30, 30, 31, 31, 120, 120, 121, 500]), (vec![Some(9), Some(9), None, None, Some(39), Some(39), None, None], None));
        assert_eq!(ranks_alike(&postings, 40, 0, 121, &[30, 29]), (vec![Some(9)], Some("index: rows asked of a term out of order".to_string())));
        // A term said to have fewer rows than its postings hold has no more than it is said to.
        assert_eq!(ranks_alike(&[1; 20], 12, 0, 30, &[12, 13, 20]), (vec![Some(11), None, None], None));
        assert_eq!(ranks_alike(&[1; 100], 92, 0, 110, &[92, 100]), (vec![Some(91), None], None));
        assert_eq!(ranks_alike(&[1; 100], 92, 0, 110, &[100]), (vec![None], None));
        // Postings that say one row several times: the rank is of the first of them.
        assert_eq!(ranks_alike(&[5, 0, 0, 1, 0, 2], 6, 10, 9, &[14, 15, 16, 17, 18]), (vec![None, Some(0), Some(3), None, Some(5)], None));
        assert_eq!(ranks_alike(&[1, 0, 0, 0, 0, 0, 0, 0, 0, 9], 10, 0, 20, &[3, 10]), (vec![None, Some(9)], None));
        // Postings that are wrong are refused at the asking that reads the wrong byte, and not
        // before: a row past the row group, a difference that says more than a row's number can,
        // one of a byte too many, and postings that end inside a difference; each by itself and
        // after rows a byte apart, few and many. Asked for the last good row, for the row after
        // it from before it and at once, for a row far past, and for every row.
        for (wrong, error) in [
            (vec![0x7fu8], "index: a posting is outside its row group"),
            (vec![0xff, 0xff, 0xff, 0xff, 0x0f], "index: a posting is outside its row group"),
            (vec![0x80, 0x80, 0x80, 0x80, 0x80, 0x00], "index: a posting is too long"),
            (vec![0x81], "index: postings end early"),
        ] {
            for run in [0u32, 1, 7, 8, 9, 15, 16, 17, 23, 40, 47] {
                let postings = [vec![1u8; run as usize], wrong.clone()].concat();
                for asks in [vec![run], vec![0, run + 1], vec![run + 1], vec![run + 99], (0..=run + 1).collect()] {
                    let (said, end) = ranks_alike(&postings, run + 1, 0, run + 100, &asks);
                    // Rows 1 to `run` are the term's good rows: what is past them, or is asked of
                    // a term that has none, reads the wrong difference.
                    let good = asks.iter().take_while(|row| run > 0 && **row <= run).count();
                    let wanted: Vec<Option<u32>> = asks[..good].iter().map(|row| row.checked_sub(1)).collect();
                    assert_eq!((said, end.as_deref()), (wanted, (good < asks.len()).then_some(error)), "{asks:?} asked of {postings:?}");
                }
            }
        }
        // Rows so far into a row group that eight more of them cannot be counted in a `u32`.
        let mut postings = Vec::new();
        difference(&mut postings, u32::MAX - 300, 5);
        postings.extend([0x7f; 39]);
        assert_eq!(ranks_alike(&postings, 40, 0, u32::MAX, &[u32::MAX - 1]), (Vec::new(), Some("index: a posting is outside its row group".to_string())));
        assert_eq!(ranks_alike(&postings, 40, 0, u32::MAX, &[u32::MAX - 300, u32::MAX - 100]), (vec![Some(0), None], None));
        // What no rank can tell: that eight rows ARE passed at once, where they can be and nowhere
        // else. Of a hundred rows a byte apart, asked for the last: twelve eights, and the four
        // rows left read one by one. Asked for row 60: seven eights, and four rows. For row 9: one
        // eight and a row. For row 8, or row 56: the eight it is the last of are read up to it and
        // not passed. Asked for every row, or every fourth: none, no row asked being eight rows
        // past the last read. For every twentieth: two before each.
        let ones = [1u8; 100];
        assert_eq!(ranks_alike(&ones, 100, 0, 101, &[100]), (vec![Some(99)], None));
        for (asks, passed) in [(vec![100u32], 12), (vec![60], 7), (vec![9], 1), (vec![8], 0), (vec![56], 6), ((1..=100).collect(), 0), ((1..=100).step_by(4).collect(), 0), (vec![20, 40, 60, 80, 100], 10)] {
            assert_eq!(eights_passed(&ones, 100, 0, 101, &asks), passed, "asked {asks:?}");
        }
        // Eight are not passed where fewer rows than eight are left, though the bytes are there.
        assert_eq!(eights_passed(&[1; 100], 92, 0, 110, &[100]), 11);
        // A longer difference among them is read by itself, and eight are passed on either side.
        let mut postings = vec![1u8; 16];
        postings.extend([0x80, 0x01]);
        postings.extend([1u8; 15]);
        assert_eq!(ranks_alike(&postings, 32, 0, 200, &[159]), (vec![Some(31)], None));
        assert_eq!(eights_passed(&postings, 32, 0, 200, &[159]), 3);
        // Rows that are one row: eight of them are passed where the row asked is eight rows on,
        // and not where it is nearer, though all eight come before it.
        assert_eq!(eights_passed(&[1, 0, 0, 0, 0, 0, 0, 0, 0, 9], 10, 0, 20, &[3, 10]), 0);
        assert_eq!(eights_passed(&[1, 0, 0, 0, 0, 0, 0, 0, 0, 9], 10, 0, 20, &[10]), 1);
        // A term walked a row at a turn passes none.
        let mut sparse = vec![1u8; 14];
        sparse.extend([0x80, 0x01, 0x80, 0x01]);
        assert!(!mostly_a_byte_apart(&sparse, 16));
        assert_eq!(ranks_alike(&sparse, 16, 0, 300, &[14, 142, 270]), (vec![Some(13), Some(14), Some(15)], None));
        assert_eq!(eights_passed(&sparse, 16, 0, 300, &[270]), 0);
    }

    #[test]
    fn a_rank_among_rows_held_as_differences_is_what_it_was_of_any_postings() {
        // Two million terms by chance, their rows next to one another, up to 3 apart, up to 9, or
        // up to 127, each asked for rows by chance in ascending order, from before its row group
        // to past it: every row or so, rows a few apart, rows far apart, the term's own rows, or
        // a mix. Slow where `RUST_BACKTRACE` is set, as the walk's test by chance is: every error
        // made keeps where it was made.
        let mut next = by_chance(0x853c_49e6_748f_ea9b);
        let (mut postings, mut asks, mut given) = (Vec::new(), Vec::new(), Vec::new());
        let (mut well, mut found, mut passed) = (0u32, 0u64, 0u64);
        for _ in 0..2_000_000 {
            let apart = [1, 3, 9, 127][(next() % 4) as usize];
            let (rows, first_row, n_rows) = postings_by_chance(&mut next, apart, &mut postings);
            given.clear();
            let _ = for_each_row_one_by_one(&postings, rows, first_row, n_rows, |row| given.push(row));
            asks.clear();
            let (kind, mut row) = (next() % 5, first_row.saturating_sub((next() % 3) as u32));
            let reach = (u64::from(first_row) + u64::from(n_rows) + 2).min(u64::from(u32::MAX));
            for _ in 0..next() % 120 {
                let on = match kind {
                    0 => next() % 2,
                    1 => next() % 12,
                    2 => next() % 600,
                    3 => u64::from(given.get((next() % 97) as usize).copied().unwrap_or(row).saturating_sub(row)),
                    _ => [0, 1, next() % 40, next() % 2_000][(next() % 4) as usize],
                };
                if u64::from(row) + on > reach {
                    break;
                }
                row += on as u32;
                asks.push(row);
            }
            let ((said, end), eights) = times(&EIGHTS_PASSED, || ranks_alike(&postings, rows, first_row, n_rows, &asks));
            passed += eights;
            well += u32::from(end.is_none());
            found += said.iter().flatten().count() as u64;
        }
        assert!(well > 1_500_000 && found > 20_000_000 && passed > 400_000, "{well} ended well, {found} rows asked were the term's, eight rows were passed at once {passed} times");
    }

    #[test]
    fn rows_taken_eight_at_a_time_only_where_few_are_further_apart() {
        // Fewer bytes past one a row than an eighth of the rows: a term of fewer than eight rows
        // never, one of eight to fifteen only with a byte for every row, one of sixteen with one more.
        for (bytes, rows, by_eights) in [(0usize, 0u32, false), (7, 7, false), (8, 8, true), (9, 8, false), (15, 15, true), (16, 15, false), (16, 16, true), (17, 16, true), (18, 16, false), (71, 64, true), (72, 64, false), (1_124, 1_000, true), (1_125, 1_000, false)] {
            assert_eq!(mostly_a_byte_apart(&vec![1; bytes], rows), by_eights, "{bytes} bytes for {rows} rows");
        }
        // Postings shorter than the rows they are said to hold are no term's; the walk says so.
        assert!(mostly_a_byte_apart(&[1; 4], 8) && !mostly_a_byte_apart(&[1; 4], 7));
        assert!(mostly_a_byte_apart(&[], u32::MAX) && !mostly_a_byte_apart(&vec![1; 1 << 20], 1 << 19));
    }

    /// Numbers by chance, the same at every run.
    fn by_chance(mut state: u64) -> impl FnMut() -> u64 {
        move || {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16
        }
    }

    /// A term's postings made by chance, of none to eighty-nine rows, and one
    /// time in three of fewer than thirty: mostly rows a byte apart (1 to
    /// `apart` rows after the row before), as the terms that are walked most
    /// are, with longer differences among them, few or many, some said in
    /// more bytes than they need or in one too many; cut short now and then,
    /// or with a byte too many. With them, what a walk is told: the rows the
    /// term has, which now and then are a row or eight fewer than the
    /// postings hold, or more; the row group's first row; and its rows, which
    /// end at the term's last row, before it or after it.
    fn postings_by_chance(next: &mut impl FnMut() -> u64, apart: u64, postings: &mut Vec<u8>) -> (u32, u32, u32) {
        postings.clear();
        let (in_all, longer_in) = (next() % [30, 90, 90][(next() % 3) as usize], [256, 64, 16, 4][(next() % 4) as usize]);
        let mut last = 0u64;
        for _ in 0..in_all {
            let delta = match next() % longer_in {
                0 => [next() % 0x4000, next() % 0x20_0000, next() % 0x1000_0000, next() % (1 << 32)][(next() % 4) as usize] as u32,
                1 => 0,
                _ => (1 + next() % apart) as u32,
            };
            difference(postings, delta, if next() % 32 == 0 { 1 + (next() % 6) as usize } else { 1 });
            last += u64::from(delta);
        }
        match next() % 32 {
            0 => drop(postings.pop()),
            1 => postings.push(next() as u8),
            _ => {}
        }
        let rows = match next() % 16 {
            0 => in_all.saturating_sub(1),
            1 => in_all + 1,
            2 => in_all.saturating_sub(8),
            3 => in_all + 8,
            _ => in_all,
        } as u32;
        let n_rows = match next() % 8 {
            0 => last,
            1 => last.saturating_sub(next() % 300),
            2 => next() % (last + 2),
            _ => last + 1 + next() % 3,
        }
        .min(u64::from(u32::MAX)) as u32;
        (rows, (next() % 64_000).min(u64::from(u32::MAX - n_rows)) as u32, n_rows)
    }

    #[test]
    fn rows_taken_eight_at_a_time_are_the_rows_taken_one_by_one_of_any_postings() {
        // Slow where `RUST_BACKTRACE` is set: an error then keeps where it was made, which it learns
        // by walking the stack, and a turn here that ends in an error makes a dozen (the two walks,
        // and a count in each of ten sets). Minutes so, seconds without; CI does not set it.
        let mut next = by_chance(0x9e37_79b9_7f4a_7c15);
        let (mut old, mut new, mut postings) = (Vec::new(), Vec::new(), Vec::new());
        let (mut well, mut by_eights, mut with_longer, mut taken) = (0u32, 0u32, 0u32, 0u64);
        for _ in 0..3_000_000 {
            let (rows, first_row, n_rows) = postings_by_chance(&mut next, 127, &mut postings);
            let (given, end) = walks_alike(&postings, rows, first_row, n_rows, &mut old, &mut new);
            let eights = end.is_none() && given >= 8 && mostly_a_byte_apart(&postings, rows);
            well += u32::from(end.is_none());
            by_eights += u32::from(eights);
            with_longer += u32::from(eights && postings.len() > rows as usize);
            taken += eights_in(&postings, rows, given).len() as u64;
        }
        // A good share end well; of those a good share are walked by eights, and of those a good
        // share have a difference of more than a byte among them: it is not errors alone, nor terms
        // walked a row at a turn alone, nor rows a byte apart alone, that the two walks were held
        // to one another over. And eight rows were taken at once many times: as many as the
        // postings said they must be, turn by turn (`walks_alike`).
        assert!(well > 800_000 && by_eights > 300_000 && with_longer > 120_000, "{well} ended well, {by_eights} of them walked by eights, {with_longer} of those with a longer difference");
        assert!(taken > 2_400_000, "eight rows were taken at once {taken} times");
    }

    #[test]
    fn every_term_is_found_with_its_rows() {
        let rows = rows();
        let body = StringArray::from(rows.clone());
        let mut expected: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        for (i, row) in rows.iter().enumerate() {
            for token in tokens(row) {
                let list = expected.entry(token).or_default();
                if list.last() != Some(&(i as u32)) {
                    list.push(i as u32);
                }
            }
        }
        for (version, group_rows, block_bytes) in [(2, 1 << 20, 4096), (2, 5000, 4096), (3, 1 << 20, 4096), (3, 5000, 1024), (3, 1 << 20, 16 << 10)] {
            let index = if version == 2 { seg2_index(&body, group_rows).unwrap() } else { seg3_index(&body, group_rows, block_bytes).unwrap() };
            let directory = directory(&index);
            assert_eq!(directory.version, version);
            assert_eq!(directory.n_rows as usize, rows.len());
            assert_eq!(directory.groups.len(), rows.len().div_ceil(group_rows));
            assert!(directory.groups.iter().any(|g| g.blocks.len() > 1));

            let mut places = [0usize; 3];
            let mut lookup = |term: &str| -> Vec<u32> {
                let mut out = Vec::new();
                for group in &directory.groups {
                    let Some(b) = group.block_for(term.as_bytes()) else { continue };
                    let block = &group.blocks[b];
                    let raw = block.dict.open(slice(&index, &block.dict)).unwrap();
                    let Some(entry) = find(&raw, version, group, block, term.as_bytes()).unwrap() else { continue };
                    places[match entry.place {
                        Place::Shared(_) => 0,
                        Place::Own { encoding: ROWS, .. } => 1,
                        Place::Own { .. } => 2,
                    }] += 1;
                    out.extend(rows_of(&index, group, block, &entry));
                }
                out
            };
            for (term, rows) in &expected {
                assert_eq!(&lookup(term), rows, "{term}");
            }
            for absent in ["aaa", "zzzzzz", "requesx", "tokenffffffff", "hos"] {
                assert!(!expected.contains_key(absent));
                assert!(lookup(absent).is_empty(), "{absent}");
            }
            // Version 3 stores the common terms on their own: `request` is in
            // every row, a bitmap; `worker7` in one of thirteen, which in a
            // group of 12,000 rows is shorter as a list.
            match (version, directory.groups.len()) {
                (3, 1) => assert!(places.iter().all(|&n| n > 0), "{places:?}"),
                (3, _) => assert!(places[0] > 0 && places[2] > 0, "{places:?}"),
                _ => assert_eq!(places[1] + places[2], 0),
            }

            // Walking the blocks a prefix names yields exactly its terms.
            for prefix in ["tok", "request", "work", "worker1", "0", "zz", "a"] {
                let mut found = Vec::new();
                let group = &directory.groups[0];
                for block in &group.blocks[group.blocks_for_prefix(prefix.as_bytes())] {
                    let raw = block.dict.open(slice(&index, &block.dict)).unwrap();
                    let mut terms = Terms::new(&raw, version, group, block).unwrap();
                    while let Some(entry) = terms.next().unwrap() {
                        if terms.term().starts_with(prefix.as_bytes()) {
                            let term = String::from_utf8(terms.term().to_vec()).unwrap();
                            if directory.groups.len() == 1 {
                                assert_eq!(rows_of(&index, group, block, &entry), expected[&term], "{term}");
                            }
                            found.push(term);
                        }
                    }
                }
                let first_group: Vec<String> = {
                    let mut seen = std::collections::BTreeSet::new();
                    for row in rows.iter().take(group.n_rows as usize) {
                        seen.extend(tokens(row).into_iter().filter(|t| t.starts_with(prefix)));
                    }
                    seen.into_iter().collect()
                };
                assert_eq!(found, first_group, "{prefix}");
            }
        }
    }

    /// Each word of each row with the rows it is in and where it stands in
    /// them, as the rows themselves say and as the index does.
    fn check_positions(rows: &[String], group_rows: usize, block_bytes: usize) -> [usize; 2] {
        type Held = BTreeMap<String, Vec<(u32, Vec<u32>)>>;
        let mut expected = Held::new();
        for (i, row) in rows.iter().enumerate() {
            for (position, word) in row.split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()).enumerate() {
                let held = expected.entry(word.chars().flat_map(char::to_lowercase).collect::<String>()).or_default();
                match held.last_mut() {
                    Some((last, positions)) if *last == i as u32 => positions.push(position as u32),
                    _ => held.push((i as u32, vec![position as u32])),
                }
            }
        }
        let index = seg4_index(&StringArray::from(rows.to_vec()), group_rows, block_bytes).unwrap();
        let directory = directory(&index);
        assert!(directory.positions() && directory.version == 4);
        assert_eq!(directory.groups.len(), rows.len().div_ceil(group_rows));
        let mut places = [0usize; 2];
        let mut found = Held::new();
        for group in &directory.groups {
            for block in &group.blocks {
                let raw = block.dict.open(slice(&index, &block.dict)).unwrap();
                let shared = block.positions.open(slice(&index, &block.positions)).unwrap();
                let mut terms = Terms::new(&raw, 4, group, block).unwrap();
                while let Some(entry) = terms.next().unwrap() {
                    let term = String::from_utf8(terms.term().to_vec()).unwrap();
                    let place = entry.positions.clone().unwrap();
                    let positions = match &place {
                        PositionsPlace::Shared(_) => {
                            places[0] += 1;
                            place.open(&shared).unwrap()
                        }
                        PositionsPlace::Own { range, .. } => {
                            places[1] += 1;
                            place.open(&index[range.start as usize..range.end as usize]).unwrap()
                        }
                    };
                    let mut walk = RowPositions::new(&positions);
                    let mut in_group: Vec<(u32, Vec<u32>)> = Vec::new();
                    for row in rows_of(&index, group, block, &entry) {
                        let mut at = Vec::new();
                        walk.row(|position| at.push(position)).unwrap();
                        in_group.push((row, at));
                    }
                    assert!(walk.finished());
                    // The same with rows passed by: all but one of each few.
                    for stride in [1usize, 2, 3, 17, 400] {
                        let mut walk = RowPositions::new(&positions);
                        let mut walked = 0usize;
                        for (k, (_, wanted)) in in_group.iter().enumerate().filter(|(k, _)| k % stride == stride - 1) {
                            walk.skip((k - walked) as u32).unwrap();
                            let mut at = Vec::new();
                            walk.row(|position| at.push(position)).unwrap();
                            assert!(&at == wanted, "{term}, one row of each {stride}");
                            walked = k + 1;
                        }
                        walk.skip((in_group.len() - walked) as u32).unwrap();
                        assert!(walk.finished());
                        assert!(walk.skip(1).is_err());
                    }
                    let mut walk = RowPositions::new(&positions);
                    assert!(walk.skip(in_group.len() as u32 + 1).is_err());
                    found.entry(term).or_default().extend(in_group);
                }
            }
        }
        assert_eq!(found.len(), expected.len());
        for (term, held) in &expected {
            assert_eq!(found.get(term), Some(held), "{term}");
        }
        places
    }

    /// The directory lists every term that stores postings or positions on
    /// its own and every word in enough of the row group's rows, each as
    /// its dictionary block has it, and no other term.
    #[test]
    fn the_directory_lists_the_terms_stored_on_their_own() {
        let body = StringArray::from(rows());
        // Terms listed for their share of the rows alone, in all the indexes.
        let mut shares = 0usize;
        for (version, group_rows, block_bytes) in [(3u8, 1usize << 20, 4096usize), (3, 5000, 1024), (4, 1 << 20, 4096), (4, 5000, 1024), (4, 700, 256)] {
            let index = if version == 3 { seg3_index(&body, group_rows, block_bytes).unwrap() } else { seg4_index(&body, group_rows, block_bytes).unwrap() };
            let directory = directory(&index);
            let (mut listed, mut shared, mut for_share) = (0usize, 0usize, 0usize);
            for group in &directory.groups {
                let own = group.own.as_ref().expect("an index of this version lists them");
                let mut met = 0usize;
                for block in &group.blocks {
                    let raw = block.dict.open(slice(&index, &block.dict)).unwrap();
                    let mut terms = Terms::new(&raw, version, group, block).unwrap();
                    while let Some(entry) = terms.next().unwrap() {
                        let apart = matches!(entry.place, Place::Own { .. }) || matches!(entry.positions, Some(PositionsPlace::Own { .. }));
                        let common = crate::index::listed_for_rows(terms.term(), entry.rows, group.n_rows);
                        for_share += usize::from(common && !apart);
                        let apart = apart || common;
                        assert_eq!(group.own_entry(terms.term()), apart.then_some(entry), "{:?} of version {version}", String::from_utf8_lossy(terms.term()));
                        met += usize::from(apart);
                        shared += usize::from(!apart);
                    }
                }
                assert_eq!(met, own.len());
                // By their beginning, the listed terms are the same ones.
                let with_prefix: Vec<&[u8]> = group.own_with_prefix(b"wor").map(|t| &*t.term).collect();
                let expected: Vec<&[u8]> = own.iter().map(|t| &*t.term).filter(|t| t.starts_with(b"wor")).collect();
                assert_eq!(with_prefix, expected);
                listed += met;
            }
            assert!(listed > 0 && shared > 0, "{listed} terms listed and {shared} not, in version {version}");
            shares += for_share;
        }
        assert!(shares > 0, "no term was listed for its share of the rows alone");
        // Siglake 0.5's layout stores no postings apart, and lists nothing.
        let old = directory(&seg2_index(&body, 5000).unwrap());
        assert!(old.groups.iter().all(|group| group.own.is_none() && group.own_entry(b"request").is_none()));
    }

    #[test]
    fn every_word_is_found_where_it_stands() {
        let rows = rows();
        for (group_rows, block_bytes) in [(1 << 20, 4096), (5000, 1024), (1 << 20, 16 << 10)] {
            // Positions of common words are stored on their own, the rest a
            // frame per block.
            let places = check_positions(&rows, group_rows, block_bytes);
            assert!(places.iter().all(|&n| n > 0), "{places:?}");
        }
        // Words said twice in a row, rows of hundreds of words, rows of none,
        // words of one letter and words too long for the table of short ones.
        let tricky: Vec<String> = (0..3000u32)
            .map(|i| match i % 5 {
                0 => "a b a".to_string(),
                1 => format!("b b b c{i} {}tail", "x y ".repeat(150)),
                2 => String::new(),
                3 => "-- :: --".to_string(),
                _ => format!("A-a.a averyveryverylongwordindeed{} Averyveryverylongwordindeed{} z 9", i % 7, i % 7),
            })
            .collect();
        for (group_rows, block_bytes) in [(1 << 20, 4096), (700, 256)] {
            let places = check_positions(&tricky, group_rows, block_bytes);
            assert!(places.iter().all(|&n| n > 0), "{places:?}");
        }
        // Words of other scripts: among ASCII words, after hundreds of
        // them, in words longer than the table of short ones holds, with
        // capitals, with signs that are letters and signs that are not.
        let scripts = any_script_rows();
        for (group_rows, block_bytes) in [(1 << 20, 4096), (700, 256)] {
            let places = check_positions(&scripts, group_rows, block_bytes);
            assert!(places[0] > 0, "{places:?}");
        }
    }

    fn any_script_rows() -> Vec<String> {
        (0..3000u32)
            .map(|i| match i % 8 {
                0 => format!("Запрос {i} завершён за 194.44µs ⨯ код{}", i % 5),
                1 => format!("{}Ünïcödé-Straße ΑΒΓ{} done", "x y ".repeat((i % 150) as usize), i % 3),
                2 => "日本語のログ 日本語 ログ".to_string(),
                3 => format!("request{i} ok"),
                4 => format!("ОченьДлинноеСловоКотороеНеПомещается{} и я", i % 4),
                5 => "é É e".to_string(),
                6 => String::new(),
                _ => format!("{}é tail{}", "a".repeat(240 + (i % 20) as usize), i % 9),
            })
            .collect()
    }

    #[test]
    fn terms_of_any_script_are_found_with_their_rows() {
        let rows = any_script_rows();
        let mut expected: BTreeMap<Vec<u8>, Vec<u32>> = BTreeMap::new();
        for (i, row) in rows.iter().enumerate() {
            for word in row.split(|c: char| !c.is_alphanumeric()).map(|word| word.chars().flat_map(char::to_lowercase).collect::<String>()).filter(|word| word.len() >= 3) {
                let list = expected.entry(word.into_bytes()).or_default();
                if list.last() != Some(&(i as u32)) {
                    list.push(i as u32);
                }
            }
        }
        assert!(expected.contains_key("44µs".as_bytes()) && expected.contains_key("завершён".as_bytes()) && !expected.contains_key("é".as_bytes()));
        for (group_rows, block_bytes) in [(1 << 20, 4096), (700, 256)] {
            let index = seg3_index(&StringArray::from(rows.clone()), group_rows, block_bytes).unwrap();
            let found = all_terms(&index);
            assert_eq!(found.keys().collect::<Vec<_>>(), expected.keys().collect::<Vec<_>>());
            assert!(found == expected, "groups of {group_rows}");
        }
    }

    /// An index file read back damaged: the index of a file's words, the
    /// keys of its rows and the footer that places them, as they are
    /// stored together, in each version of the index a reader takes. Cut
    /// short it is refused. With a bit changed it is refused, or read as
    /// it was where the bit says nothing: every part but the footer is
    /// checked against a checksum of what it holds. A bit of the footer
    /// may lose the file its keys, which a reader then does without. It
    /// is never read as other terms, other rows or other keys, and never
    /// with a panic.
    #[test]
    fn an_index_file_cut_short_or_changed_is_refused_or_read_as_it_was() {
        use crate::index::{puffin_blob, puffin_index_file, puffin_keys, Keyed, SEG2_BLOB_TYPE, SEG3_BLOB_TYPE, SEG4_BLOB_TYPE};
        const ROWS: u64 = 1_500;
        let body = StringArray::from(rows().into_iter().take(ROWS as usize).collect::<Vec<_>>());
        let mut keys = crate::keys::KeysBuilder::with_capacity(ROWS as usize);
        for row in 0..ROWS {
            keys.push(row, &(row / 7).to_le_bytes());
        }
        let keys = keys.finish(ROWS).unwrap();
        let keyed = || Some(Keyed { column: Some("trace_id"), attributes: "", field_id: 4, built: &keys });
        let files = [
            ("version 2", puffin_index_file(SEG2_BLOB_TYPE, 10, &seg2_index(&body, 500).unwrap(), &[], None).unwrap()),
            ("version 3 with keys", puffin_index_file(SEG3_BLOB_TYPE, 10, &seg3_index(&body, 500, 1 << 10).unwrap(), &[], keyed()).unwrap()),
            ("version 4 with keys", puffin_index_file(SEG4_BLOB_TYPE, 10, &seg4_index(&body, 500, 1 << 10).unwrap(), &[], keyed()).unwrap()),
        ];
        type Keys = Vec<(u64, Option<Vec<u32>>)>;
        let read = |file: &[u8]| -> Result<(BTreeMap<Vec<u8>, Vec<u32>>, Option<Keys>)> {
            let (_, index) = puffin_blob(file)?;
            let keys = match puffin_keys(file)? {
                Some((table, buckets)) => {
                    let table = crate::keys::KeyTable::parse(table)?;
                    let mut all = Vec::new();
                    table.walk(buckets, |key, rows| all.push((key, rows.map(<[u32]>::to_vec))))?;
                    Some(all)
                }
                None => None,
            };
            Ok((read_terms(index)?, keys))
        };
        for (seed, (what, file)) in files.iter().enumerate() {
            let written = read(file).unwrap();
            assert!(written.0.len() > 1_000 && written.1.as_ref().map_or(*what == "version 2", |keys| keys.len() > 200), "{what}");
            // Where the footer begins, and the index's own trailer: every
            // byte of it, the version and the place of the directory.
            let footer = file.len() - 12 - u32::from_le_bytes(file[file.len() - 12..file.len() - 8].try_into().unwrap()) as usize;
            let (blob, index) = puffin_blob(file).unwrap();
            let index_ends = blob["offset"].as_u64().unwrap() as usize + index.len();
            let named: Vec<usize> = (index_ends - TRAILER_LEN..index_ends).chain([4, footer]).collect();
            let damaged = crate::damaged::damaged(file, &named, 10 + seed as u64, read);
            assert!(damaged.refused > 1_000 && damaged.cut_and_read.is_empty() && damaged.stopped.is_empty(), "{what}: {}", damaged.said());
            for (at, other) in &damaged.changed_and_other {
                assert!(*at >= footer && other.0 == written.0 && other.1.is_none(), "{what}: {}", damaged.said());
            }
        }
    }

    #[test]
    fn damage_is_reported() {
        let body = StringArray::from(rows());
        for index in [seg2_index(&body, 1 << 20).unwrap(), seg3_index(&body, 1 << 20, 4096).unwrap()] {
            let trailer = Trailer::parse(&index).unwrap();
            let range = trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize;
            let mut dir = index[range].to_vec();
            dir[3] ^= 1;
            assert!(Directory::parse(&dir, &trailer).is_err());
            assert!(Trailer::parse(&index[..index.len() - 1]).is_err());

            let directory = directory(&index);
            let group = &directory.groups[0];
            let block = &group.blocks[0];
            let mut stored = slice(&index, &block.dict).to_vec();
            let last = stored.len() - 1;
            stored[last] ^= 0x40;
            assert!(block.dict.open(&stored).is_err());

            // A term stored on its own answers for its own bytes.
            if directory.version == 3 {
                let b = group.block_for(b"request").unwrap();
                let block = &group.blocks[b];
                let raw = block.dict.open(slice(&index, &block.dict)).unwrap();
                let entry = find(&raw, 3, group, block, b"request").unwrap().unwrap();
                let Place::Own { range, .. } = &entry.place else { panic!("request is in every row") };
                let mut stored = index[range.start as usize..range.end as usize].to_vec();
                let last = stored.len() - 1;
                stored[last] ^= 0x40;
                assert!(entry.for_each_row(group, &stored, |_| {}).is_err());
            }
        }
    }
}
