//! What a sender's bytes and a store's become. Where a format holds a checksum, the input is what stands under it and the checksum is made
//! here: a search does not guess one, and what a checksum lets through is what has to be read with care.

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch};
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use bytes::Bytes;
use siglake::batch::{Shape, Signal, SOURCE_PREFIX};
use siglake::iceberg::{decode_manifest, decode_manifest_list, encode_manifest, encode_manifest_list, DataFile, IndexFile, ManifestRef};
use siglake::keys::{self, Found, KeyTable, KeysBuilder, KEY_BITS, KEY_ROWS_MAX};
use siglake::otlp::Rows;
use siglake::pack::{PackDirectory, PackTrailer, MAGIC, VERSION};
use siglake::payload_file::Encoding;
use siglake::room::Place;
use siglake::seg2;
use siglake::tally::Tally;
use siglake::wire::{inflate, inflate_back, InflateError};
use siglake::{avro, batch::Partition};

use crate::{put_number, within, Drawn};

const SHAPES: [Shape; 4] = [Shape::Otel, Shape::Traces, Shape::Metrics, Shape::Events];

/// Every column is what Arrow says a column is.
fn valid(batch: &RecordBatch) {
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        if let Err(err) = column.to_data().validate_full() {
            panic!("column {} is not valid: {err}", field.name());
        }
    }
}

fn now_ns() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as i64
}

/// The same values, but for the times of rows that say none: those are of the moment they are decoded, which is not before `since`.
fn same(one: &ArrayRef, other: &ArrayRef, since: i64) -> bool {
    let times = |of: &ArrayRef| -> Option<(Vec<i64>, i64)> {
        let whole = |of: &Int64Array| (of.values().to_vec(), since);
        of.as_primitive_opt::<Int64Type>().map(whole).or_else(|| of.as_primitive_opt::<TimestampMicrosecondType>().map(|of| (of.values().to_vec(), since / 1000)))
    };
    one == other
        || one.nulls() == other.nulls()
            && times(one).zip(times(other)).is_some_and(|((one, since), (other, _))| one.len() == other.len() && one.iter().zip(&other).all(|(one, other)| one == other || one.min(other) >= &since))
}

/// A request is acknowledged by its count and decoded afterwards, in one batch or in as many as there is room for: as many rows as were
/// counted, valid, and the same however they were cut.
pub fn requests(data: &[u8]) {
    let mut d = Drawn(data);
    let (shape, most) = (SHAPES[d.below(4)], 256usize << d.below(14));
    let body = d.0;
    let Ok(counted) = shape.count(body) else { return };
    if counted.rows > 1 << 14 || counted.repeated > 1 << 24 {
        return; // right or wrong, it would take the search's time
    }
    let since = now_ns();
    let whole = {
        let mut rows = Rows::new(shape);
        assert_eq!(rows.decode(body) as u64, counted.rows, "acknowledged for other rows than are decoded");
        rows.finish().0
    };
    assert_eq!(whole.num_rows() as u64, counted.rows);
    valid(&whole);
    let (mut rows, mut place, mut first) = (Rows::new(shape), Place::default(), 0);
    loop {
        let (more, last) = rows.decode_from(body, &mut place, most);
        assert!(more > 0 || last, "a batch that is empty has no room for a row");
        assert!(more <= 1 || rows.bytes() <= most, "{more} rows of {} bytes where there was room for {most}", rows.bytes());
        let piece = rows.finish().0;
        valid(&piece);
        for (field, column) in piece.schema().fields().iter().zip(piece.columns()) {
            if !field.name().starts_with(SOURCE_PREFIX) {
                let there = whole.column_by_name(field.name()).expect("a column of the whole").slice(first, piece.num_rows());
                assert!(same(column, &there, since), "column {} of the rows from {first} on is another when the request is cut", field.name());
            }
        }
        first += piece.num_rows();
        if last {
            break;
        }
    }
    assert_eq!(first as u64, counted.rows, "rows lost or doubled where the request was cut");
}

/// JSON that is taken comes out as a request that counts and decodes, and said as JSON again it is the same rows.
pub fn json(data: &[u8]) {
    let mut d = Drawn(data);
    let signal = [Signal::Logs, Signal::Traces, Signal::Metrics][d.below(3)];
    let Ok(request) = within("a request out of JSON", 1 << 20 | 64 * data.len(), || siglake::otlp_json::to_protobuf(signal, d.0)) else { return };
    let rows = |body: &[u8]| {
        let counted = signal.shape().count(body).expect("a request made of JSON does not count");
        let mut rows = Rows::new(signal.shape());
        assert_eq!(rows.decode(body) as u64, counted.rows);
        let batch = rows.finish().0;
        valid(&batch);
        batch
    };
    if signal.shape().count(&request).is_ok_and(|counted| counted.rows > 1 << 14 || counted.repeated > 1 << 24) {
        return;
    }
    let (since, first) = (now_ns(), rows(&request));
    let said = siglake::otlp_json::to_json(signal, &request).expect("a request made of JSON is not said as JSON");
    let again = siglake::otlp_json::to_protobuf(signal, &said).expect("JSON this made is not read");
    let again = rows(&again);
    assert_eq!(first.num_rows(), again.num_rows());
    for ((field, one), other) in first.schema().fields().iter().zip(first.columns()).zip(again.columns()) {
        assert!(same(one, other, since), "column {} is another after a turn through JSON", field.name());
    }
}

/// A gzip member that is `content` as it is, in blocks of at most `block` bytes, with a head that has what `flags` says.
fn stored_member(content: &[u8], block: usize, flags: u8, out: &mut Vec<u8>) {
    out.extend_from_slice(&[0x1f, 0x8b, 8, flags & 0b1_1100, 0, 0, 0, 0, 0, 255]);
    if flags & 4 != 0 {
        out.extend_from_slice(&[3, 0, 1, 2, 3]);
    }
    for named in [8, 16] {
        if flags & named != 0 {
            out.extend_from_slice(b"name\0");
        }
    }
    let mut parts = content.chunks(block.clamp(1, 0xffff)).peekable();
    if content.is_empty() {
        out.extend_from_slice(&[1, 0, 0, 0xff, 0xff]);
    }
    while let Some(part) = parts.next() {
        let len = part.len() as u16;
        out.push(u8::from(parts.peek().is_none()));
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&(!len).to_le_bytes());
        out.extend_from_slice(part);
    }
    out.extend_from_slice(&crc32fast::hash(content).to_le_bytes());
    out.extend_from_slice(&(content.len() as u32).to_le_bytes());
}

/// A body decompresses to what was compressed, however many members or frames it is, and never to more than the limit; as it came and as it
/// is read back from the log it is the same.
pub fn wire(data: &[u8]) {
    let mut d = Drawn(data);
    let (how, limit) = (d.below(5), 1usize << d.below(25));
    let mut made: Option<Vec<u8>> = None;
    let (encoding, body) = match how {
        0 => (Encoding::Gzip, d.0.to_vec()),
        1 => (Encoding::Zstd, d.0.to_vec()),
        _ => {
            let (mut body, mut content) = (Vec::new(), Vec::new());
            let encoding = if how == 2 { Encoding::Gzip } else { Encoding::Zstd };
            while !d.done() || content.is_empty() {
                let (flags, long, times) = (d.byte(), d.below(300), 1 + d.below(40));
                let part = d.some(long).repeat(times);
                if how == 2 {
                    stored_member(&part, 1 + usize::from(flags) * 7, flags, &mut body);
                } else if flags & 1 == 0 {
                    body.extend(zstd::bulk::compress(&part, 1).unwrap());
                } else {
                    body.extend(zstd::stream::encode_all(&part[..], 1).unwrap());
                }
                content.extend_from_slice(&part);
                if part.is_empty() {
                    break;
                }
            }
            made = Some(content);
            (encoding, body)
        }
    };
    let body = Bytes::from(body);
    // Four times what the body is, and the limit, and a decompressor's own room.
    let most = 4 * limit + 16 * body.len() + (1 << 20);
    let came = within("a body decompressed", most, || inflate(encoding, body.clone(), limit));
    let back = within("a body decompressed again", most, || inflate_back(encoding, body.clone(), limit));
    match (&came, &back) {
        (Ok(came), Ok(back)) => assert!(came == back, "a body is another when it is read back"),
        (Ok(_), Err(_)) => panic!("a body that was taken is not read back"),
        _ => {}
    }
    if let Ok(came) = &came {
        assert!(came.len() <= limit, "{} bytes under a limit of {limit}", came.len());
    }
    if let Some(made) = made {
        match &came {
            Ok(came) => assert!(came[..] == made[..], "{} bytes came out of a body of {}", came.len(), made.len()),
            Err(InflateError::TooLarge) => assert!(made.len() > limit, "{} bytes refused under a limit of {limit}", made.len()),
            // A frame that does not say its size says how far it looks back, which is as good as a size to a server told to take little.
            Err(_) => assert!(encoding == Encoding::Zstd && limit < 1 << 19, "a body that is whole is refused as none: {how}, {limit}, {}", made.len()),
        }
    }
}

fn text(d: &mut Drawn) -> String {
    let n = d.below(40);
    String::from_utf8_lossy(d.some(n)).into_owned()
}

/// Manifests and lists of them: what was written is what is read, and any bytes for a record are read or refused.
pub fn manifests(data: &[u8]) {
    let mut d = Drawn(data);
    let (how, shape, by_day) = (d.below(4), SHAPES[d.below(4)], d.byte() & 1 == 1);
    let partition = if by_day { Partition::Day } else { Partition::None };
    let files: Vec<DataFile> = (0..1 + d.below(3))
        .map(|_| DataFile {
            path: text(&mut d),
            size: d.number() >> 1,
            rows: d.number() >> 1,
            min_ts_ns: d.number() as i64,
            max_ts_ns: d.number() as i64,
            sorted: d.byte() & 1 == 1,
            day: by_day.then(|| d.number() as i32),
            stats: None,
            index: (d.byte() & 1 == 1).then(|| IndexFile { path: text(&mut d), size: d.number() >> 1, tail: d.number() >> 1 }),
            index_blob: None,
        })
        .collect();
    let refs: Vec<ManifestRef> = (0..1 + d.below(3))
        .map(|_| ManifestRef {
            path: text(&mut d),
            length: d.number() as i64,
            sequence_number: d.number() as i64,
            min_sequence_number: d.number() as i64,
            added_snapshot_id: d.number() as i64,
            added_files: d.number() as i32,
            existing_files: d.number() as i32,
            deleted_files: d.number() as i32,
            added_rows: d.number() as i64,
            existing_rows: d.number() as i64,
            deleted_rows: d.number() as i64,
            days: (d.byte() & 1 == 1).then(|| (d.number() as i32, d.number() as i32)),
        })
        .collect();
    let snapshot = d.number() as i64;
    let (manifest, list) = (encode_manifest(snapshot, &files, shape, partition), encode_manifest_list(snapshot, None, 1, &refs));
    let read = |manifest: &[u8], list: &[u8]| {
        let most = 256 * (manifest.len() + list.len()) + (1 << 20);
        within("a manifest", most, || (decode_manifest(manifest, shape), decode_manifest_list(list)))
    };
    match how {
        0 => {
            let (live, listed) = read(&manifest, &list);
            assert_eq!(listed.expect("a list this wrote"), refs);
            let live = live.expect("a manifest this wrote");
            assert_eq!(live.len(), files.len());
            for (live, file) in live.iter().zip(&files) {
                assert_eq!((&live.path, live.rows, live.size, live.min_ts_ns, live.max_ts_ns, live.sorted, live.day, &live.index), (&file.path, file.rows, file.size, file.min_ts_ns, file.max_ts_ns, file.sorted, file.day, &file.index));
            }
        }
        1 | 2 => {
            // The records are the input's, under the head this writes.
            let count = d.below(4);
            let sealed = |of: &[u8]| avro::container(avro::read_container(of).unwrap().meta_str("avro.schema").unwrap(), &[], count, d.0);
            let _ = read(&sealed(&manifest), &sealed(&list));
        }
        _ => {
            // Its bytes, some of them the input's.
            let mut both = [manifest, list];
            for bytes in &mut both {
                for _ in 0..1 + d.below(4) {
                    let at = d.below(bytes.len());
                    bytes[at] = d.byte();
                }
                let len = bytes.len();
                bytes.truncate(if d.byte() & 1 == 1 { d.below(len + 1) } else { len });
            }
            let _ = read(&both[0], &both[1]);
        }
    }
}

/// Whether a tally's counts say what its few bytes cannot hold. Known, and passed over: a frame like that asks for gigabytes at once before
/// it is refused.
fn tally_asks_too_much(raw: &[u8]) -> bool {
    let mut d = Reads { bytes: raw, at: 0 };
    let mut sets = || {
        for _ in 0..d.number()? {
            let len = d.number()?;
            d.pass(len)?;
        }
        let terms = d.number()?;
        for _ in 0..terms {
            d.number()?;
            let len = d.number()?;
            d.pass(len)?;
        }
        Some(d.number()?.saturating_mul(terms.div_ceil(64)))
    };
    sets().is_some_and(|words| words > 1 << 20)
}

struct Reads<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Reads<'_> {
    fn number(&mut self) -> Option<u64> {
        let (mut value, mut shift) = (0u64, 0);
        loop {
            let byte = *self.bytes.get(self.at)?;
            self.at += 1;
            value |= u64::from(byte & 0x7f) << shift;
            shift += 7;
            if byte < 0x80 || shift > 63 {
                return (byte < 0x80).then_some(value);
            }
        }
    }

    fn pass(&mut self, n: u64) -> Option<()> {
        self.at = self.at.checked_add(usize::try_from(n).ok()?).filter(|&at| at <= self.bytes.len())?;
        Some(())
    }
}

/// A tally under a checksum that holds is read or refused, and what is read is written as it was.
pub fn tally(data: &[u8]) {
    if tally_asks_too_much(data) {
        return;
    }
    let mut frame = Vec::new();
    frame.extend_from_slice(&(data.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32fast::hash(data).to_le_bytes());
    frame.extend(zstd::bulk::compress(data, 1).unwrap());
    // Room for as many files as a tally may have, 2^24, is asked for by a count that says so many.
    let Ok(read) = within("a tally", (600 << 20) + 4096 * data.len(), || Tally::parse(&frame)) else { return };
    for (rows, sets) in &read.files {
        assert_eq!(sets.iter().map(|(_, count)| u64::from(*count)).sum::<u64>(), u64::from(*rows), "a tally is taken whose sets have not as many rows as their file");
    }
    let words = read.terms.len();
    for (i, term) in read.terms.iter().enumerate() {
        assert_eq!(read.bit(term), Some(i));
        assert!(read.bits_with_prefix(term).contains(&i));
    }
    assert!(!read.choose(|holds| (words..words.next_multiple_of(64)).any(holds)).contains(&true), "a set of a tally holds a term past the last");
    let held = read.choose(|holds| (0..words).filter(|bit| holds(*bit)).count() == 1);
    assert!(held.iter().zip(read.one_of(0..words)).all(|(one, which)| *one == which.is_some()));
    assert_eq!(Tally::parse(&read.frame().unwrap()).expect("a tally this wrote"), read);
}

/// The directory of a pack under a checksum that holds, and what each file holds of its terms.
pub fn packs(data: &[u8]) {
    let mut d = Drawn(data);
    let long = d.below(1 << 12);
    let raw = d.some(long);
    // Where the directory has to begin for its terms to lie before it: the sum of what they are said to take.
    let at = |raw: &[u8]| {
        let mut r = Reads { bytes: raw, at: 0 };
        for _ in 0..r.number()? {
            let len = r.number()?;
            r.pass(len)?;
            r.number()?;
        }
        for _ in 0..r.number()? {
            let len = r.number()?;
            r.pass(len)?;
        }
        r.number()?;
        let (terms, mut at) = (r.number()?, 5u64);
        for _ in 0..terms {
            r.number()?;
            let len = r.number()?;
            r.pass(len)?;
            r.number()?;
            for _ in 0..3 {
                at = at.checked_add(r.number()?)?;
            }
            r.pass(1)?;
        }
        at.checked_add(r.number()?)
    };
    let stored = zstd::bulk::compress(raw, 1).unwrap();
    let mut tail = at(raw).unwrap_or(5).to_le_bytes().to_vec();
    for n in [stored.len() as u32, raw.len() as u32, crc32fast::hash(raw)] {
        tail.extend_from_slice(&n.to_le_bytes());
    }
    tail.push(VERSION);
    tail.extend_from_slice(MAGIC);
    let trailer = PackTrailer::parse(&tail).expect("a trailer");
    // Room for 2^22 terms and 2^20 files is asked for by counts that say so many.
    let Ok(read) = within("the directory of a pack", (400 << 20) + 256 * data.len(), || PackDirectory::parse(&stored, &trailer)) else { return };
    for term in &read.terms {
        assert_eq!(read.term(&term.term).map(|found| found.offset), Some(term.offset));
        assert!(read.with_prefix(&term.term).iter().any(|found| found.term == term.term));
        let header = d.some(term.header_len.min(1 << 16) as usize);
        if let Ok(entries) = within("what files hold of a term", (1 << 20) + 256 * data.len(), || read.entries(term, header, true)) {
            assert_eq!(entries.len(), read.files.len());
            for place in entries.iter().flatten().map(|entry| &entry.place) {
                assert!(matches!(place, seg2::Place::Own { range, .. } if range.start >= term.postings().start && range.end <= term.postings().end), "a file's rows of a term lie outside the term's");
            }
        }
    }
}

/// Keys as a file has them: what was put in is found, merged files hold what theirs did, and buckets under checksums that hold are read or
/// refused.
pub fn keys(data: &[u8]) {
    let mut d = Drawn(data);
    if d.byte() & 1 == 1 {
        // The table's and a bucket's bytes are the input's, their checksums made here.
        let sealed = |body: &[u8]| [body, &crc32fast::hash(body).to_le_bytes()].concat();
        let (key_bits, bucket_bits) = (d.byte() % 66, d.byte() % 6);
        let long = d.below(200);
        let bucket = sealed(d.some(long));
        let mut head = b"KEYT\x01".to_vec();
        head.extend_from_slice(&[key_bits, bucket_bits, 0]);
        for _ in 0..3 {
            put_number(&mut head, d.number() >> d.below(64));
        }
        // One bucket of them has something.
        let (which, rest) = (d.below(1 << bucket_bits), d.0);
        let table = |which: usize| {
            let mut table = head.clone();
            (0..1usize << bucket_bits).for_each(|b| put_number(&mut table, if b == which { bucket.len() as u64 } else { 0 }));
            table.extend_from_slice(rest);
            within("a table of keys", 1 << 20 | 64 * data.len(), || KeyTable::parse(&sealed(&table)))
        };
        let Ok(at_first) = table(0) else { return };
        let Ok(table) = table(which) else { return };
        let walk = |table: &KeyTable| {
            let mut held = Vec::new();
            within("a bucket of keys", 1 << 20 | 256 * data.len(), || table.walk(&bucket, |key, rows| held.push((key, rows.map(<[u32]>::to_vec))))).map(|()| held)
        };
        if let (Ok(held), Ok(bits)) = (walk(&table), walk(&at_first)) {
            assert!(held.iter().filter_map(|(_, rows)| rows.as_ref()).flatten().all(|row| u64::from(*row) < table.rows), "a key is said to be in a row its file does not have");
            // In the first bucket a key is the bits that are stored, which is how one is told that has more of them than a bucket's keys have: no
            // question asks for it. Keys of 64 bits in one bucket are passed over too: a table that says so is taken and cannot be asked. No
            // writer makes either.
            let low = u32::from(key_bits - bucket_bits);
            for ((key, rows), _) in held.iter().zip(&bits).filter(|(_, (bits, _))| low < 64 && bits >> low == 0) {
                let range = table.bucket(*key);
                let found = table.find(*key, &bucket[range.start as usize..range.end as usize]).expect("a bucket that was walked");
                assert_eq!(found, rows.clone().map_or(Found::Many, Found::Rows), "key {key}");
            }
        }
        return;
    }
    // Files of rows that each hold one of a few keys.
    let mut files = Vec::new();
    let mut all: std::collections::BTreeMap<u64, Vec<u32>> = Default::default();
    let mut before = 0u32;
    for _ in 0..1 + d.below(3) {
        let (rows, spread, step) = (1 + d.below(6000), 1 + d.number() % (1 << d.below(39)), 1 + d.below(9));
        let mut built = KeysBuilder::with_capacity(rows);
        for row in (0..rows).step_by(step) {
            let key = (row as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) % spread % (1 << KEY_BITS);
            built.push_key(key, row as u64);
            all.entry(key).or_default().push(before + row as u32);
        }
        files.push((built.finish(rows as u64).expect("few rows"), rows as u64));
        before += rows as u32;
    }
    let sources: Vec<_> = files.iter().map(|(built, rows)| (Some((&built.table[..], &built.buckets[..])), *rows)).collect();
    let merged = keys::merge(&sources).expect("keys that were built").expect("keys of one length");
    let table = KeyTable::parse(&merged.table).expect("a table that was built");
    let mut seen = 0;
    table
        .walk(&merged.buckets, |key, rows| {
            seen += 1;
            let held = &all[&key];
            match rows {
                Some(rows) => assert_eq!(rows, held, "key {key}"),
                None => assert!(held.len() > KEY_ROWS_MAX, "key {key} is said to be in more rows than its {}", held.len()),
            }
        })
        .expect("buckets that were built");
    assert_eq!((seen, table.keys), (all.len(), all.len() as u64), "keys lost or doubled");
}
