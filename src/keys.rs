//! A file's rows by the value of a column that few rows share: for a table
//! of spans, the trace each belongs to.
//!
//! The inverted index lists rows by term, row group by row group, and keeps
//! a dictionary of its terms. An id that a handful of rows hold would be a
//! term of every row group one of them is in, sixteen bytes of dictionary
//! each time that no compression shortens. Here an id is hashed, and the
//! hashes of a file's ids are stored once, in order, each with the rows of
//! the file that hold it, cut into buckets by their first bits. A table says
//! where each bucket is: a reader that has it finds an id's rows, or that no
//! row holds it, with one request for one bucket.
//!
//! ```text
//! buckets:  per bucket its keys in order: the bits of the key that did not
//!           choose the bucket, as the difference from the key before; the
//!           number of rows; the first row, and each next row as the
//!           difference from the one before. Then the checksum of all that.
//!           A bucket without keys is no bytes.
//! table:    "KEYT", version, bits of a key, bits that choose the bucket, 0;
//!           rows of the file, keys, rows listed; the length of each bucket;
//!           the checksum of all that.
//! ```
//!
//! A key is the first bits of the hash, so two ids can share one, and the
//! rows under a key are then the rows of both: what is read of those rows
//! says which hold the id asked for. A key in more than [`KEY_ROWS_MAX`]
//! rows lists none, and the file is read for it as a file without keys is.
//!
//! Nothing here reads a store or a disk: a merge is handed the way to its
//! sources' buckets ([`ReadBuckets`]) and a place to put its keys by
//! ([`Tape`]).

use std::ops::Range;

use anyhow::{bail, ensure, Context, Result};

/// The Puffin blob type of the buckets.
pub const KEYS_BLOB_TYPE: &str = "siglake-keys-v1";
/// The Puffin blob type of the table that says where each bucket is.
pub const KEYS_TABLE_BLOB_TYPE: &str = "siglake-keys-table-v1";
/// Bits of a row's place in the file a worker builds: there a key and a row
/// are sorted as one number, and a file built of more rows than this has no
/// keys. The keys of a merged file are made of its sources'
/// ([`merge_by_parts`]) and number its rows however many they are.
pub const KEY_ROW_BITS: u32 = 26;
/// Bits of a hash that are the key. With a million and a half traces in a
/// file, an id no row holds shares a key with one that is held once in two
/// hundred thousand asks.
pub const KEY_BITS: u32 = 64 - KEY_ROW_BITS;
/// The most rows listed under one key.
pub const KEY_ROWS_MAX: usize = 4096;
/// About how long a bucket is: what a reader asks for to find one id.
pub const BUCKET_BYTES: usize = 16 << 10;
const MAX_BUCKET_BITS: u32 = 24;
const VERSION: u8 = 1;
const MAGIC: &[u8; 4] = b"KEYT";

fn mix(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// The hash of a value: part of the format, so the same for the same bytes
/// wherever and whenever it is asked. Ids are not all made at random (some
/// begin with a time, some are eight bytes after eight zeros), so every bit
/// of the value goes into every bit of the hash.
pub fn key_hash(value: &[u8]) -> u64 {
    let mut hash = 0x9e37_79b9_7f4a_7c15 ^ value.len() as u64;
    for chunk in value.chunks(8) {
        let mut word = [0u8; 8];
        word[..chunk.len()].copy_from_slice(chunk);
        hash = mix(hash ^ u64::from_le_bytes(word));
    }
    hash
}

/// A hash of `value` begun from `seed`: for values hashed one after another
/// behind the same beginning, which is hashed once ([`key_hash`]) and is
/// the seed. Part of the format, as that hash is. Sixteen bytes go into
/// each step, and every bit of the value into every bit of the hash.
#[inline]
pub fn seeded_hash(seed: u64, value: &[u8]) -> u64 {
    #[inline]
    fn fold(a: u64, b: u64) -> u64 {
        let product = u128::from(a) * u128::from(b);
        (product as u64) ^ ((product >> 64) as u64)
    }
    #[inline]
    fn word(bytes: &[u8]) -> u64 {
        u64::from_le_bytes(bytes.try_into().expect("eight bytes"))
    }
    let mut hash = seed ^ (value.len() as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut chunks = value.chunks_exact(16);
    for chunk in &mut chunks {
        hash = fold(word(&chunk[..8]) ^ 0x2d35_8dcc_aa6c_78a5, word(&chunk[8..]) ^ hash);
    }
    let rest = chunks.remainder();
    if !rest.is_empty() {
        let mut last = [0u8; 16];
        last[..rest.len()].copy_from_slice(rest);
        hash = fold(word(&last[..8]) ^ 0x8bb8_4b93_962e_acc9, word(&last[8..]) ^ hash);
    }
    mix(hash)
}

fn put_uvarint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn uvarint(bytes: &[u8], at: &mut usize) -> Result<u64> {
    let (mut value, mut shift) = (0u64, 0u32);
    loop {
        let byte = *bytes.get(*at).context("a number runs past the end")?;
        *at += 1;
        ensure!(shift < 64, "a number is longer than 64 bits");
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
        shift += 7;
    }
}

/// The keys of one file, as they are stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltKeys {
    pub buckets: Vec<u8>,
    pub table: Vec<u8>,
    pub keys: u64,
    /// Rows listed under a key.
    pub listed: u64,
}

/// Gathers the keys of a file's rows, in any order.
#[derive(Default)]
pub struct KeysBuilder {
    /// A key and a row that holds it, as one number: the key above the row.
    pairs: Vec<u64>,
    /// Keys in more rows than are listed, as an index merged into this one said.
    many: Vec<u64>,
}

impl KeysBuilder {
    pub fn with_capacity(rows: usize) -> Self {
        KeysBuilder { pairs: Vec::with_capacity(rows), many: Vec::new() }
    }

    /// Row `row` of the file holds `value`.
    #[inline]
    pub fn push(&mut self, row: u64, value: &[u8]) {
        self.push_key(key_hash(value) >> KEY_ROW_BITS, row);
    }

    /// Row `row` of the file holds a value whose key is `key`.
    #[inline]
    pub fn push_key(&mut self, key: u64, row: u64) {
        self.pairs.push(key << KEY_ROW_BITS | row);
    }

    /// More rows hold `key` than are listed.
    pub fn push_many(&mut self, key: u64) {
        self.many.push(key);
    }

    /// The next key at or after pair `i` and the `j`th of the keys known to
    /// be in too many rows, both sorted: the key, the pairs that hold it,
    /// and whether more rows hold it than are listed.
    fn next_key(&self, i: &mut usize, j: &mut usize) -> Option<(u64, &[u64], bool)> {
        let from_pairs = self.pairs.get(*i).map(|pair| pair >> KEY_ROW_BITS);
        let from_many = self.many.get(*j).copied();
        let key = match (from_pairs, from_many) {
            (Some(a), Some(b)) => a.min(b),
            (Some(a), None) => a,
            (None, Some(b)) => b,
            (None, None) => return None,
        };
        let start = *i;
        while *i < self.pairs.len() && self.pairs[*i] >> KEY_ROW_BITS == key {
            *i += 1;
        }
        let said = from_many == Some(key);
        *j += usize::from(said);
        Some((key, &self.pairs[start..*i], said || *i - start > KEY_ROWS_MAX))
    }

    /// The keys of a file of `rows` rows. None for a file of more rows than a
    /// key leaves room for.
    pub fn finish(mut self, rows: u64) -> Option<BuiltKeys> {
        if rows > 1 << KEY_ROW_BITS {
            return None;
        }
        let row_mask = (1u64 << KEY_ROW_BITS) - 1;
        self.pairs.sort_unstable();
        self.many.sort_unstable();
        self.many.dedup();
        // About what the buckets will take, to choose how many there are:
        // a few bytes a key and three or four a row listed.
        let (mut distinct, mut to_list) = (0u64, 0u64);
        let (mut i, mut j) = (0usize, 0usize);
        while let Some((_, held, many)) = self.next_key(&mut i, &mut j) {
            distinct += 1;
            to_list += if many { 0 } else { held.len() as u64 };
        }
        let (expected, bucket_bits) = bucket_bits_for(distinct, to_list);
        let low_bits = KEY_BITS - bucket_bits;
        let low_mask = (1u64 << low_bits) - 1;

        let mut buckets: Vec<u8> = Vec::with_capacity(expected as usize + (4 << bucket_bits));
        let mut lengths = vec![0u32; 1 << bucket_bits];
        // The bucket being written, where it starts, and its last key.
        let mut open: Option<(usize, usize)> = None;
        let mut previous = 0u64;
        let (mut keys, mut listed) = (0u64, 0u64);
        let close = |buckets: &mut Vec<u8>, lengths: &mut [u32], open: Option<(usize, usize)>| {
            if let Some((bucket, start)) = open {
                let crc = crc32fast::hash(&buckets[start..]);
                buckets.extend_from_slice(&crc.to_le_bytes());
                lengths[bucket] = (buckets.len() - start) as u32;
            }
        };
        let (mut i, mut j) = (0usize, 0usize);
        while let Some((key, held, many)) = self.next_key(&mut i, &mut j) {
            let bucket = (key >> low_bits) as usize;
            if open.map(|(of, _)| of) != Some(bucket) {
                close(&mut buckets, &mut lengths, open);
                open = Some((bucket, buckets.len()));
                previous = 0;
            }
            let low = key & low_mask;
            put_uvarint(&mut buckets, low - previous);
            previous = low;
            keys += 1;
            if many {
                put_uvarint(&mut buckets, 0);
                continue;
            }
            put_uvarint(&mut buckets, held.len() as u64);
            let mut last = 0u64;
            for pair in held {
                let row = pair & row_mask;
                put_uvarint(&mut buckets, row - last);
                last = row;
            }
            listed += held.len() as u64;
        }
        close(&mut buckets, &mut lengths, open);
        if buckets.len() as u64 > u64::from(u32::MAX) {
            return None;
        }

        Some(BuiltKeys { buckets, table: table_of(rows, keys, listed, bucket_bits, &lengths), keys, listed })
    }
}

/// How many bits of a key choose its bucket, for `distinct` keys that list
/// `to_list` rows between them: about what the buckets will take, a few
/// bytes a key and three or four a row listed, in buckets of
/// [`BUCKET_BYTES`].
fn bucket_bits_for(distinct: u64, to_list: u64) -> (u64, u32) {
    let expected = distinct * 4 + to_list * 7 / 2;
    (expected, (expected.div_ceil(BUCKET_BYTES as u64).max(1).next_power_of_two().trailing_zeros()).min(MAX_BUCKET_BITS))
}

/// The table of a file of `rows` rows whose buckets are this long.
fn table_of(rows: u64, keys: u64, listed: u64, bucket_bits: u32, lengths: &[u32]) -> Vec<u8> {
    let mut table = Vec::with_capacity(32 + lengths.len() * 3);
    table.extend_from_slice(MAGIC);
    table.extend_from_slice(&[VERSION, KEY_BITS as u8, bucket_bits as u8, 0]);
    put_uvarint(&mut table, rows);
    put_uvarint(&mut table, keys);
    put_uvarint(&mut table, listed);
    for length in lengths {
        put_uvarint(&mut table, u64::from(*length));
    }
    let crc = crc32fast::hash(&table);
    table.extend_from_slice(&crc.to_le_bytes());
    table
}

/// What a file's keys say of one of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// No row of the file holds a value with that key.
    Absent,
    /// The rows holding a value with that key, in order.
    Rows(Vec<u32>),
    /// More rows than are listed.
    Many,
}

/// Where each bucket of a file's keys is: what a reader keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyTable {
    pub key_bits: u32,
    pub bucket_bits: u32,
    /// Rows of the file.
    pub rows: u64,
    pub keys: u64,
    pub listed: u64,
    /// Where each bucket ends among the buckets, after a zero.
    ends: Box<[u32]>,
}

impl KeyTable {
    pub fn parse(bytes: &[u8]) -> Result<KeyTable> {
        ensure!(bytes.len() >= 12 && &bytes[..4] == MAGIC, "not a table of keys");
        let (body, crc) = bytes.split_at(bytes.len() - 4);
        ensure!(crc32fast::hash(body) == u32::from_le_bytes(crc.try_into().expect("four bytes")), "a table of keys does not match its checksum");
        ensure!(body[4] == VERSION, "a table of keys of version {}", body[4]);
        let (key_bits, bucket_bits) = (u32::from(body[5]), u32::from(body[6]));
        ensure!((1..=64).contains(&key_bits) && bucket_bits <= key_bits.min(MAX_BUCKET_BITS), "a table of keys of {key_bits} bits in buckets by {bucket_bits}");
        let mut at = 8;
        let rows = uvarint(body, &mut at)?;
        let keys = uvarint(body, &mut at)?;
        let listed = uvarint(body, &mut at)?;
        ensure!(1usize << bucket_bits <= body.len() - at, "a table of keys of {} bytes for {} buckets", body.len(), 1usize << bucket_bits);
        let mut ends = Vec::with_capacity((1usize << bucket_bits) + 1);
        ends.push(0u32);
        let mut end = 0u64;
        for _ in 0..1usize << bucket_bits {
            end += uvarint(body, &mut at)?;
            ends.push(u32::try_from(end).ok().context("the buckets of a table of keys take more than four gigabytes")?);
        }
        ensure!(at == body.len(), "a table of keys holds more than its buckets' lengths");
        Ok(KeyTable { key_bits, bucket_bits, rows, keys, listed, ends: ends.into() })
    }

    /// The key of `value` in this table.
    pub fn key(&self, value: &[u8]) -> u64 {
        self.key_of(key_hash(value))
    }

    /// The key in this table of what hashes to `hash`.
    pub fn key_of(&self, hash: u64) -> u64 {
        hash >> (64 - self.key_bits)
    }

    fn low_bits(&self) -> u32 {
        self.key_bits - self.bucket_bits
    }

    /// The bytes of all the buckets together.
    pub fn len(&self) -> u64 {
        u64::from(*self.ends.last().expect("a zero at least"))
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Where the bucket that `key` would be in lies among the buckets:
    /// nowhere when no key is in it.
    pub fn bucket(&self, key: u64) -> Range<u64> {
        let bucket = (key >> self.low_bits()) as usize;
        u64::from(self.ends[bucket])..u64::from(self.ends[bucket + 1])
    }

    /// Bytes this takes in memory.
    pub fn resident_bytes(&self) -> usize {
        std::mem::size_of::<KeyTable>() + self.ends.len() * 4
    }

    /// What `bucket`, the bytes [`KeyTable::bucket`] names for `key`, says of it.
    pub fn find(&self, key: u64, bucket: &[u8]) -> Result<Found> {
        let low = key & ((1u64 << self.low_bits()) - 1);
        let mut entries = Entries::new(bucket)?;
        let mut rows = Vec::new();
        while let Some((at, many)) = entries.next(&mut rows, self.rows)? {
            if at == low {
                return Ok(if many { Found::Many } else { Found::Rows(rows) });
            }
            if at > low {
                break;
            }
        }
        Ok(Found::Absent)
    }

    /// Every key of `buckets`, all the buckets together, in order: the key,
    /// and its rows unless more hold it than are listed.
    pub fn walk(&self, buckets: &[u8], mut each: impl FnMut(u64, Option<&[u32]>)) -> Result<()> {
        ensure!(buckets.len() as u64 == self.len(), "the buckets of a table of keys are {} bytes and it says {}", buckets.len(), self.len());
        let mut rows = Vec::new();
        for bucket in 0..self.ends.len() - 1 {
            let mut entries = Entries::new(&buckets[self.ends[bucket] as usize..self.ends[bucket + 1] as usize])?;
            while let Some((low, many)) = entries.next(&mut rows, self.rows)? {
                each((bucket as u64) << self.low_bits() | low, (!many).then_some(&rows[..]));
            }
        }
        Ok(())
    }
}

/// The keys of one bucket, read in order.
struct Entries<'a> {
    body: &'a [u8],
    at: usize,
    low: u64,
    first: bool,
}

impl<'a> Entries<'a> {
    fn new(bucket: &'a [u8]) -> Result<Self> {
        if bucket.is_empty() {
            return Ok(Entries { body: bucket, at: 0, low: 0, first: true });
        }
        ensure!(bucket.len() > 4, "a bucket of keys is shorter than its checksum");
        let (body, crc) = bucket.split_at(bucket.len() - 4);
        ensure!(crc32fast::hash(body) == u32::from_le_bytes(crc.try_into().expect("four bytes")), "a bucket of keys does not match its checksum");
        Ok(Entries { body, at: 0, low: 0, first: true })
    }

    /// The next key's bits and whether more rows hold it than are listed;
    /// its rows are left in `rows`, each below `file_rows`.
    fn next(&mut self, rows: &mut Vec<u32>, file_rows: u64) -> Result<Option<(u64, bool)>> {
        if self.at == self.body.len() {
            return Ok(None);
        }
        entry(self.body, &mut self.at, &mut self.low, &mut self.first, rows, file_rows).map(Some)
    }
}

/// The key at `at` in the body of a bucket, after the key whose bits are
/// `low`: its bits and whether more rows hold it than are listed. Its rows
/// are left in `rows`, each below `file_rows`.
fn entry(body: &[u8], at: &mut usize, low: &mut u64, first: &mut bool, rows: &mut Vec<u32>, file_rows: u64) -> Result<(u64, bool)> {
    let step = uvarint(body, at)?;
    ensure!(*first || step > 0, "a bucket of keys holds a key twice");
    *low = low.checked_add(step).context("a key past the last there can be")?;
    *first = false;
    let n = uvarint(body, at)? as usize;
    ensure!(n <= KEY_ROWS_MAX, "a key lists {n} rows");
    rows.clear();
    let mut row = 0u64;
    for nth in 0..n {
        let step = uvarint(body, at)?;
        ensure!(nth == 0 || step > 0, "a key lists a row twice");
        row = row.checked_add(step).filter(|row| *row < file_rows).context("a key lists a row past the end of its file")?;
        rows.push(row as u32);
    }
    Ok((*low, n == 0))
}

/// Reads bytes `range` of a source's buckets, all of them taken together,
/// into the vector in place of what it held.
pub type ReadBuckets<'a> = Box<dyn FnMut(Range<u64>, &mut Vec<u8>) -> Result<()> + 'a>;

/// The keys of one source of a merge: whose they are, their table, the
/// way to the buckets, and the rows of its file.
pub struct KeysOf<'a> {
    /// Its name, for whoever is told what is wrong with them.
    pub named: &'a str,
    pub table: &'a [u8],
    pub read: ReadBuckets<'a>,
    pub rows: u64,
}

/// Where a merge puts its keys by between the walk of its sources and the
/// writing of the buckets: written once from its start, then read from its
/// start as often as it is rewound. A file, where there is a disk for one.
pub trait Tape {
    fn put(&mut self, bytes: &[u8]) -> Result<()>;
    /// All that was put is there, and the next [`Tape::take`] is of its start.
    fn rewind(&mut self) -> Result<()>;
    /// The next bytes, into `into`: how many, and none at the end.
    fn take(&mut self, into: &mut [u8]) -> Result<usize>;
}

/// A tape held in memory.
#[derive(Default)]
pub struct Held {
    bytes: Vec<u8>,
    at: usize,
}

impl Tape for Held {
    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn rewind(&mut self) -> Result<()> {
        self.at = 0;
        Ok(())
    }

    fn take(&mut self, into: &mut [u8]) -> Result<usize> {
        let n = into.len().min(self.bytes.len() - self.at);
        into[..n].copy_from_slice(&self.bytes[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

/// A tape read from its start, a number at a time.
struct Reading<'t, T: Tape> {
    tape: &'t mut T,
    part: Vec<u8>,
    at: usize,
    len: usize,
}

impl<'t, T: Tape> Reading<'t, T> {
    fn new(tape: &'t mut T) -> Result<Self> {
        tape.rewind()?;
        Ok(Reading { tape, part: vec![0u8; 1 << 16], at: 0, len: 0 })
    }

    /// The next number, its bytes added to `copy` when one is given: none
    /// at the end of the tape.
    fn number(&mut self, mut copy: Option<&mut Vec<u8>>) -> Result<Option<u64>> {
        let (mut value, mut shift) = (0u64, 0u32);
        loop {
            if self.at == self.len {
                self.len = self.tape.take(&mut self.part)?;
                self.at = 0;
                if self.len == 0 {
                    ensure!(shift == 0, "the keys put by end within a number");
                    return Ok(None);
                }
            }
            let byte = self.part[self.at];
            self.at += 1;
            if let Some(copy) = copy.as_deref_mut() {
                copy.push(byte);
            }
            ensure!(shift < 64, "a number is longer than 64 bits");
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(Some(value));
            }
            shift += 7;
        }
    }
}

/// One source's keys, read in order a bucket at a time.
struct Walked<'a> {
    named: &'a str,
    table: KeyTable,
    read: ReadBuckets<'a>,
    /// Rows of the merged file before this source's first.
    before: u64,
    /// The bucket read next, and of the one that is open its bytes and how
    /// far it is read.
    next_bucket: usize,
    body: Vec<u8>,
    end: usize,
    at: usize,
    low: u64,
    first: bool,
    /// The key it stands at, none after the last: whether more rows hold
    /// it than are listed, and its rows in the source's file.
    key: Option<u64>,
    many: bool,
    rows: Vec<u32>,
}

impl Walked<'_> {
    /// On to the next key.
    fn step(&mut self) -> Result<()> {
        let named = self.named;
        self.stepped().with_context(|| format!("read the keys of {named}"))
    }

    fn stepped(&mut self) -> Result<()> {
        while self.at == self.end {
            if self.next_bucket + 1 >= self.table.ends.len() {
                self.key = None;
                return Ok(());
            }
            let range = u64::from(self.table.ends[self.next_bucket])..u64::from(self.table.ends[self.next_bucket + 1]);
            self.next_bucket += 1;
            if range.start == range.end {
                continue;
            }
            let length = (range.end - range.start) as usize;
            (self.read)(range, &mut self.body)?;
            ensure!(self.body.len() == length && length > 4, "a bucket of keys of {} bytes where its table says {length}", self.body.len());
            let (body, crc) = self.body.split_at(length - 4);
            ensure!(crc32fast::hash(body) == u32::from_le_bytes(crc.try_into().expect("four bytes")), "a bucket of keys does not match its checksum");
            (self.end, self.at, self.low, self.first) = (length - 4, 0, 0, true);
        }
        let (low, many) = entry(&self.body[..self.end], &mut self.at, &mut self.low, &mut self.first, &mut self.rows, self.table.rows)?;
        self.key = Some(((self.next_bucket - 1) as u64) << self.table.low_bits() | low);
        self.many = many;
        Ok(())
    }
}

/// The keys of a merged file, put by in the order they go into its
/// buckets, with the table that says where each bucket will lie. The
/// buckets are still to be written ([`MergedKeys::write`]).
pub struct MergedKeys<T: Tape> {
    pub table: Vec<u8>,
    pub keys: u64,
    /// Rows listed under a key.
    pub listed: u64,
    /// The bytes of the buckets, all together.
    pub len: u64,
    bucket_bits: u32,
    tape: T,
}

impl<T: Tape> MergedKeys<T> {
    /// The buckets one after another into `out`: [`MergedKeys::len`] bytes.
    pub fn write(mut self, out: &mut dyn std::io::Write) -> Result<()> {
        buckets_of(&mut self.tape, self.bucket_bits, |_, bucket| out.write_all(bucket).context("write the buckets of a file's keys"))
    }

    /// The keys with their buckets in memory.
    pub fn built(self) -> Result<BuiltKeys> {
        let (table, keys, listed) = (self.table.clone(), self.keys, self.listed);
        let mut buckets = Vec::with_capacity(self.len as usize);
        self.write(&mut buckets)?;
        Ok(BuiltKeys { buckets, table, keys, listed })
    }
}

/// The buckets of the keys on `tape`, cut by the first `bucket_bits` bits of
/// a key: each that holds a key is handed over whole, with its checksum, in
/// order, and with which bucket it is.
///
/// A key is on the tape as its difference from the key before, the number
/// of its rows (none when more hold it than are listed) and its rows as a
/// bucket holds them.
fn buckets_of<T: Tape>(tape: &mut T, bucket_bits: u32, mut each: impl FnMut(usize, &[u8]) -> Result<()>) -> Result<()> {
    let low_bits = KEY_BITS - bucket_bits;
    let low_mask = (1u64 << low_bits) - 1;
    let mut reading = Reading::new(tape)?;
    let mut open: Option<usize> = None;
    let mut body: Vec<u8> = Vec::with_capacity(2 * BUCKET_BYTES);
    let (mut key, mut previous) = (0u64, 0u64);
    let mut close = |open: Option<usize>, body: &mut Vec<u8>| -> Result<()> {
        if let Some(bucket) = open {
            let crc = crc32fast::hash(body);
            body.extend_from_slice(&crc.to_le_bytes());
            each(bucket, body)?;
            body.clear();
        }
        Ok(())
    };
    while let Some(step) = reading.number(None)? {
        key = key.checked_add(step).filter(|key| key >> KEY_BITS == 0).context("the keys put by hold a key past the last there can be")?;
        let bucket = (key >> low_bits) as usize;
        if open != Some(bucket) {
            close(open, &mut body)?;
            open = Some(bucket);
            previous = 0;
        }
        let low = key & low_mask;
        put_uvarint(&mut body, low - previous);
        previous = low;
        let rows = reading.number(Some(&mut body))?.context("the keys put by end within a key")?;
        for _ in 0..rows {
            reading.number(Some(&mut body))?.context("the keys put by end within a key")?;
        }
    }
    close(open, &mut body)
}

/// The keys of a file whose rows are those of `sources` one after another,
/// each given with its keys if it has any: none when a source has no keys,
/// or keys of another length, and the file is then one without keys.
///
/// Each source's keys are in order, so the merged file's are made by
/// walking the sources side by side, a bucket of each at hand at a time.
/// How many buckets the file has follows from how many keys and rows it
/// lists, which is known when the walk is over: the keys are put by on
/// `tape` as they come, and cut into buckets from there.
pub fn merge_by_parts<T: Tape>(sources: Vec<Option<KeysOf<'_>>>, mut tape: T) -> Result<Option<MergedKeys<T>>> {
    let mut walked = Vec::with_capacity(sources.len());
    let mut before = 0u64;
    for source in sources {
        let Some(KeysOf { named, table, read, rows }) = source else { return Ok(None) };
        let table = KeyTable::parse(table).with_context(|| format!("read the keys of {named}"))?;
        if table.key_bits != KEY_BITS {
            return Ok(None);
        }
        if table.rows != rows {
            bail!("the table of keys of {named} is of a file of {} rows and its file holds {rows}", table.rows);
        }
        walked.push(Walked { named, table, read, before, next_bucket: 0, body: Vec::new(), end: 0, at: 0, low: 0, first: true, key: None, many: false, rows: Vec::new() });
        before += rows;
    }
    // A row of a file is thirty-two bits to whoever reads its keys.
    if before > u64::from(u32::MAX) {
        return Ok(None);
    }
    for source in &mut walked {
        source.step()?;
    }
    let (mut distinct, mut to_list) = (0u64, 0u64);
    let mut put: Vec<u8> = Vec::with_capacity(1 << 17);
    let mut rows: Vec<u64> = Vec::new();
    let mut previous = 0u64;
    while let Some(key) = walked.iter().filter_map(|source| source.key).min() {
        // The rows of a later source lie after those of an earlier one.
        rows.clear();
        let mut many = false;
        for source in walked.iter_mut().filter(|source| source.key == Some(key)) {
            many |= source.many;
            if !many {
                rows.extend(source.rows.iter().map(|row| source.before + u64::from(*row)));
            }
            source.step()?;
        }
        many |= rows.len() > KEY_ROWS_MAX;
        put_uvarint(&mut put, key - previous);
        previous = key;
        distinct += 1;
        if many {
            put_uvarint(&mut put, 0);
        } else {
            put_uvarint(&mut put, rows.len() as u64);
            let mut last = 0u64;
            for row in &rows {
                put_uvarint(&mut put, row - last);
                last = *row;
            }
            to_list += rows.len() as u64;
        }
        if put.len() >= 1 << 16 {
            tape.put(&put)?;
            put.clear();
        }
    }
    tape.put(&put)?;
    drop(walked);

    let (_, bucket_bits) = bucket_bits_for(distinct, to_list);
    let mut lengths = vec![0u32; 1 << bucket_bits];
    let mut len = 0u64;
    buckets_of(&mut tape, bucket_bits, |bucket, bytes| {
        lengths[bucket] = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        len += bytes.len() as u64;
        Ok(())
    })?;
    if len > u64::from(u32::MAX) {
        return Ok(None);
    }
    Ok(Some(MergedKeys { table: table_of(before, distinct, to_list, bucket_bits, &lengths), keys: distinct, listed: to_list, len, bucket_bits, tape }))
}

/// The keys of a file whose rows are those of `sources` one after another:
/// of each its table and its buckets, if it has keys, and how many rows its
/// file holds. None when a source has no keys, or keys of another length:
/// the file is then one without keys.
pub fn merge(sources: &[(Option<(&[u8], &[u8])>, u64)]) -> Result<Option<BuiltKeys>> {
    let sources = sources.iter().map(|(keys, rows)| keys.map(|(table, buckets)| KeysOf { named: "a source", table, read: lent(buckets), rows: *rows })).collect();
    merge_by_parts(sources, Held::default())?.map(MergedKeys::built).transpose()
}

/// The way to buckets that are at hand.
pub fn lent(buckets: &[u8]) -> ReadBuckets<'_> {
    Box::new(move |range: Range<u64>, into: &mut Vec<u8>| {
        let bytes = usize::try_from(range.start).ok().zip(usize::try_from(range.end).ok()).and_then(|(start, end)| buckets.get(start..end));
        into.clear();
        into.extend_from_slice(bytes.context("the buckets of a table of keys are shorter than it says")?);
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn id(n: u64) -> [u8; 16] {
        let mut id = [0u8; 16];
        id[..8].copy_from_slice(&mix(n).to_le_bytes());
        id[8..].copy_from_slice(&mix(n ^ 0x5555).to_le_bytes());
        id
    }

    /// `rows` rows of `traces` ids, each row's id chosen by a hash of the row.
    fn file(rows: u64, traces: u64, seed: u64) -> Vec<[u8; 16]> {
        (0..rows).map(|row| id(seed * 1_000_000 + mix(row ^ seed) % traces)).collect()
    }

    fn built(ids: &[[u8; 16]]) -> BuiltKeys {
        let mut builder = KeysBuilder::with_capacity(ids.len());
        for (row, id) in ids.iter().enumerate() {
            builder.push(row as u64, id);
        }
        builder.finish(ids.len() as u64).unwrap()
    }

    fn found(table: &KeyTable, buckets: &[u8], value: &[u8]) -> Found {
        let key = table.key(value);
        let range = table.bucket(key);
        table.find(key, &buckets[range.start as usize..range.end as usize]).unwrap()
    }

    /// Keys read back damaged. The table that says where each bucket is,
    /// and the buckets, cut short or with a bit changed, are refused: never
    /// read as other keys or as other rows.
    #[test]
    fn keys_cut_short_or_changed_are_refused() {
        let ids = file(4_000, 600, 7);
        let keys = built(&ids);
        let walked = |table: &[u8], buckets: &[u8]| -> Result<Vec<(u64, Option<Vec<u32>>)>> {
            let table = KeyTable::parse(table)?;
            let mut all = Vec::new();
            table.walk(buckets, |key, rows| all.push((key, rows.map(<[u32]>::to_vec))))?;
            Ok(all)
        };
        assert!(walked(&keys.table, &keys.buckets).unwrap().len() > 500);
        let table = crate::damaged::damaged(&keys.table, &[], 1, |table| walked(table, &keys.buckets));
        assert!(table.all_refused(), "the table: {}", table.said());
        let buckets = crate::damaged::damaged(&keys.buckets, &[], 2, |buckets| walked(&keys.table, buckets));
        assert!(buckets.all_refused(), "the buckets: {}", buckets.said());
        // And as a merge reads them, a bucket at a time.
        let merged = |buckets: &[u8]| -> Result<Option<(Vec<u8>, Vec<u8>)>> {
            Ok(merge(&[(Some((&keys.table[..], buckets)), 4_000)])?.map(|merged| (merged.table, merged.buckets)))
        };
        let merged = crate::damaged::damaged(&keys.buckets, &[], 2, merged);
        assert!(merged.all_refused(), "the buckets, merged: {}", merged.said());
        // One bucket, as a reader has it of the store. No bytes are a
        // bucket too, the one of no key: a table gives no bucket that
        // length, and a reader asks the store for none.
        let table = KeyTable::parse(&keys.table).unwrap();
        let key = table.key(&ids[0]);
        let bucket = &keys.buckets[table.bucket(key).start as usize..table.bucket(key).end as usize];
        assert!(matches!(table.find(key, bucket).unwrap(), Found::Rows(_)));
        let one = crate::damaged::damaged(bucket, &[], 3, |bucket| table.find(key, bucket));
        assert!(one.refused > 0 && one.cut_and_read == [0] && one.changed_and_same.is_empty() && one.changed_and_other.is_empty() && one.stopped.is_empty(), "one bucket: {}", one.said());
    }

    #[test]
    fn every_id_is_found_with_its_rows_and_others_are_not() {
        let ids = file(200_000, 30_000, 1);
        let keys = built(&ids);
        let table = KeyTable::parse(&keys.table).unwrap();
        assert_eq!((table.rows, table.key_bits, table.len()), (200_000, KEY_BITS, keys.buckets.len() as u64));
        assert!(table.bucket_bits > 0 && keys.listed == 200_000 && keys.keys <= 30_000);
        // Buckets are about the length a reader asks for.
        let longest = (0..1u64 << table.bucket_bits).map(|b| table.bucket(b << (table.key_bits - table.bucket_bits))).map(|r| r.end - r.start).max().unwrap();
        assert!(longest < 3 * BUCKET_BYTES as u64, "{longest}");
        // By key, since two ids may share one.
        let mut expected: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
        for (row, id) in ids.iter().enumerate() {
            expected.entry(table.key(id)).or_default().push(row as u32);
        }
        assert_eq!(expected.len() as u64, keys.keys);
        for id in ids.iter().step_by(37) {
            assert_eq!(found(&table, &keys.buckets, id), Found::Rows(expected[&table.key(id)].clone()));
        }
        let absent = (0..5000u64).map(|n| id(77_000_000 + n)).filter(|id| found(&table, &keys.buckets, id) == Found::Absent).count();
        assert_eq!(absent, 5000);
        // All of them, in order.
        let mut walked = BTreeMap::new();
        let mut last = None;
        table
            .walk(&keys.buckets, |key, rows| {
                assert!(last < Some(key));
                last = Some(key);
                walked.insert(key, rows.unwrap().to_vec());
            })
            .unwrap();
        assert_eq!(walked, expected);
        // Three or four bytes a row and a few a key.
        assert!(keys.buckets.len() < 200_000 * 5, "{}", keys.buckets.len());
    }

    #[test]
    fn a_key_in_too_many_rows_lists_none() {
        let mut ids = file(20_000, 2_000, 2);
        for id in ids.iter_mut().step_by(4) {
            *id = [0u8; 16];
        }
        let keys = built(&ids);
        let table = KeyTable::parse(&keys.table).unwrap();
        assert_eq!(found(&table, &keys.buckets, &[0u8; 16]), Found::Many);
        assert_eq!(keys.listed, 15_000);
        let Found::Rows(rows) = found(&table, &keys.buckets, &ids[1]) else { panic!("a trace of a few spans") };
        assert!(rows.contains(&1));
    }

    #[test]
    fn merged_keys_are_those_of_the_rows_one_after_another() {
        let (a, b, c) = (file(50_000, 9_000, 3), file(70_000, 9_000, 3), file(10, 4, 4));
        let all: Vec<[u8; 16]> = a.iter().chain(&b).chain(&c).copied().collect();
        let (ka, kb, kc) = (built(&a), built(&b), built(&c));
        let sources = [(Some((&ka.table[..], &ka.buckets[..])), 50_000), (Some((&kb.table[..], &kb.buckets[..])), 70_000), (Some((&kc.table[..], &kc.buckets[..])), 10)];
        assert_eq!(merge(&sources).unwrap().unwrap(), built(&all));
        // A source without keys leaves the merged file without them.
        assert_eq!(merge(&[sources[0], (None, 70_000)]).unwrap(), None);
        assert!(merge(&[(sources[0].0, 49_999)]).is_err());

        // A key that is in too many rows only once the files are together,
        // and one that already was.
        let mut many_a = file(6_000, 100, 5);
        let mut many_b = file(6_000, 100, 5);
        for row in 0..3_000 {
            many_a[row * 2] = [1u8; 16];
            many_b[row * 2] = [1u8; 16];
        }
        for row in 0..2_500 {
            many_a[row * 2 + 1] = [2u8; 16];
        }
        many_a.extend(many_a.clone());
        let all: Vec<[u8; 16]> = many_a.iter().chain(&many_b).copied().collect();
        let (ka, kb) = (built(&many_a), built(&many_b));
        let merged = merge(&[(Some((&ka.table[..], &ka.buckets[..])), 12_000), (Some((&kb.table[..], &kb.buckets[..])), 6_000)]).unwrap().unwrap();
        assert_eq!(merged, built(&all));
        let table = KeyTable::parse(&merged.table).unwrap();
        assert_eq!((found(&table, &merged.buckets, &[1u8; 16]), found(&table, &merged.buckets, &[2u8; 16])), (Found::Many, Found::Many));
    }

    #[test]
    fn a_merge_reads_its_sources_a_bucket_at_a_time_and_cuts_its_buckets_from_what_it_put_by() {
        let files = [file(120_000, 40_000, 7), file(90_000, 40_000, 7), file(30_000, 500, 8)];
        let all: Vec<[u8; 16]> = files.iter().flatten().copied().collect();
        let keys: Vec<BuiltKeys> = files.iter().map(|ids| built(ids)).collect();
        // The most bytes of a source asked for at once, and how often.
        let asked = std::cell::Cell::new((0u64, 0u64));
        let sources = files
            .iter()
            .zip(&keys)
            .map(|(ids, keys)| {
                let mut read = lent(&keys.buckets);
                let asked = &asked;
                let read: ReadBuckets<'_> = Box::new(move |range: Range<u64>, into: &mut Vec<u8>| {
                    let (most, times) = asked.get();
                    asked.set((most.max(range.end - range.start), times + 1));
                    read(range, into)
                });
                Some(KeysOf { named: "a source", table: &keys.table, read, rows: ids.len() as u64 })
            })
            .collect();
        /// A tape that counts how often it is read from its start.
        #[derive(Default)]
        struct Counted(Held, u32);
        impl Tape for Counted {
            fn put(&mut self, bytes: &[u8]) -> Result<()> {
                assert_eq!(self.1, 0, "put by after it was read");
                self.0.put(bytes)
            }
            fn rewind(&mut self) -> Result<()> {
                self.1 += 1;
                self.0.rewind()
            }
            fn take(&mut self, into: &mut [u8]) -> Result<usize> {
                self.0.take(into)
            }
        }
        let merged = merge_by_parts(sources, Counted::default()).unwrap().unwrap();
        let whole = built(&all);
        assert_eq!((merged.len, &merged.table, merged.keys, merged.listed), (whole.buckets.len() as u64, &whole.table, whole.keys, whole.listed));
        let (most, times) = asked.get();
        assert!(most < 3 * BUCKET_BYTES as u64 && times > 20, "{most} bytes at once in {times} reads");
        let mut buckets = Vec::new();
        merged.write(&mut buckets).unwrap();
        assert_eq!(buckets, whole.buckets);
        // A bucket that is not what its table says, or does not match its checksum.
        let mut broken = keys[0].buckets.clone();
        broken[100] ^= 1;
        assert!(merge(&[(Some((&keys[0].table[..], &broken[..])), 120_000)]).is_err());
        assert!(merge(&[(Some((&keys[0].table[..], &keys[0].buckets[..keys[0].buckets.len() - 1])), 120_000)]).is_err());
    }

    #[test]
    fn a_merged_file_of_more_rows_than_a_worker_builds_keeps_its_keys() {
        // Two files of fifty million rows, a few of which hold an id.
        let rows = 50_000_000u64;
        let ids = [id(1), id(2), id(3)];
        let of = |held: &[(u64, usize)]| {
            let mut builder = KeysBuilder::with_capacity(held.len());
            for (row, id) in held {
                builder.push(*row, &ids[*id]);
            }
            builder.finish(rows).unwrap()
        };
        let (a, b) = (of(&[(0, 0), (49_999_999, 1)]), of(&[(7, 1), (49_999_999, 2)]));
        assert!(2 * rows > 1 << KEY_ROW_BITS);
        let merged = merge(&[(Some((&a.table[..], &a.buckets[..])), rows), (Some((&b.table[..], &b.buckets[..])), rows)]).unwrap().unwrap();
        let table = KeyTable::parse(&merged.table).unwrap();
        assert_eq!((table.rows, merged.keys, merged.listed), (2 * rows, 3, 4));
        assert_eq!(found(&table, &merged.buckets, &ids[0]), Found::Rows(vec![0]));
        assert_eq!(found(&table, &merged.buckets, &ids[1]), Found::Rows(vec![49_999_999, 50_000_007]));
        assert_eq!(found(&table, &merged.buckets, &ids[2]), Found::Rows(vec![99_999_999]));
    }

    #[test]
    fn a_file_without_ids_has_keys_that_hold_none() {
        let keys = KeysBuilder::default().finish(1000).unwrap();
        let table = KeyTable::parse(&keys.table).unwrap();
        assert!(keys.buckets.is_empty() && table.is_empty() && table.bucket_bits == 0);
        assert_eq!(found(&table, &keys.buckets, &id(1)), Found::Absent);
        assert!(KeysBuilder::default().finish((1 << KEY_ROW_BITS) + 1).is_none());
    }

    #[test]
    fn what_was_not_stored_is_not_read() {
        let keys = built(&file(5_000, 900, 6));
        let table = KeyTable::parse(&keys.table).unwrap();
        let mut bad = keys.table.clone();
        bad[9] ^= 1;
        assert!(KeyTable::parse(&bad).is_err());
        assert!(KeyTable::parse(&keys.table[..keys.table.len() - 1]).is_err());
        let key = table.key(&file(5_000, 900, 6)[0]);
        let range = table.bucket(key);
        let mut bucket = keys.buckets[range.start as usize..range.end as usize].to_vec();
        bucket[0] ^= 1;
        assert!(table.find(key, &bucket).is_err());
        assert!(table.walk(&keys.buckets[1..], |_, _| {}).is_err());
    }

    #[test]
    fn the_hash_is_the_format() {
        assert_ne!(key_hash(&[0u8; 16]), key_hash(&[0u8; 8]));
        // Ids that differ in one late bit are far apart.
        let (mut a, mut b) = ([0u8; 16], [0u8; 16]);
        a[15] = 1;
        b[15] = 2;
        assert!((key_hash(&a) ^ key_hash(&b)).count_ones() > 16);
        // As another program works it out from the description.
        assert_eq!((key_hash(b"0123456789abcdef"), key_hash(&[0u8; 16]), key_hash(b"")), (0x12db_0104_b12e_b09e, 0x3c3e_1c4c_ee40_9b99, 0x9e37_79b9_7f4a_7c15));
    }
}
