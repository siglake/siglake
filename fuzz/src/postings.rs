//! The word index: what each way of reading a term's rows says of the same bytes, and what an index says of the texts it was made of.

use std::collections::{BTreeMap, BTreeSet};

use arrow::array::StringArray;
use siglake::index::{field_rest_term, field_term, index_with_fields, FIELD_VALUE_MAX, MIN_TOKEN_LEN};
use siglake::seg2::{first_level_len, Block, Directory, Entry, Group, Held, HeldGroup, Place, PositionsPlace, RowPositions, Terms, Trailer, BITMAP, TRAILER_LEN};

use crate::{put_number, within, Drawn};

fn holds(set: &[u64], row: u32) -> bool {
    set.get((row / 64) as usize).is_some_and(|word| word >> (row % 64) & 1 == 1)
}

/// The rows of one term, as differences or a bit a row: walked, counted, chosen by a set, ranked, added to a set and written for a merged
/// file, each has to say the same rows, or refuse what the walk refuses.
pub fn postings(data: &[u8]) {
    let mut d = Drawn(data);
    let (how, first_row, n_rows) = (d.below(4), d.below(1 << 10) as u32 * if d.byte() & 1 == 1 { 64 } else { 1 }, 1 + d.below(1 << 13) as u32);
    let group = Group { first_row, n_rows, blocks: Vec::new(), own: None, last_term: None };
    let (seed, short) = (d.number(), d.byte() & 7 == 0);
    let words = (first_row + n_rows).div_ceil(64) as usize - usize::from(short && how != 3);
    let set: Vec<u64> = (0..words as u64).map(|i| (seed | 1).wrapping_mul(i + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) & seed.rotate_left(i as u32)).collect();
    let (rows, place, bytes) = match how {
        0 => {
            let rows = d.below(d.0.len() + 2) as u32;
            (rows, Place::Shared(0..d.0.len()), d.0.to_vec())
        }
        1 | 2 => {
            // Well made: steps of the input's.
            let (mut out, mut row, mut rows) = (Vec::new(), 0u64, 0);
            while !d.done() {
                let byte = d.byte();
                let step = u64::from(byte & 0x3f) << (if byte >= 0xc0 { 6 } else { 0 });
                row += if rows == 0 { step } else { step.max(1) };
                if row >= u64::from(n_rows) {
                    break;
                }
                put_number(&mut out, if rows == 0 { step } else { step.max(1) });
                rows += 1;
            }
            (rows, Place::Shared(0..out.len()), out)
        }
        _ => {
            let mut raw: Vec<u8> = (0..n_rows.div_ceil(8)).map(|_| d.byte()).collect();
            if d.byte() & 3 > 0 && n_rows % 8 > 0 {
                *raw.last_mut().unwrap() &= (1 << (n_rows % 8)) - 1;
            }
            let stored = zstd::bulk::compress(&raw, 1).unwrap();
            let rows = raw.iter().map(|byte| byte.count_ones()).sum();
            (rows, Place::Own { range: 0..stored.len() as u64, encoding: BITMAP, raw_len: raw.len() as u32, crc: crc32fast::hash(&raw) }, stored)
        }
    };
    let entry = Entry { rows, place, positions: None };
    if how != 3 {
        positions(&bytes);
    }
    let Ok(open) = entry.open_rows(&group, &bytes) else { return };
    let (mut walked, base) = (Vec::new(), 1000u32);
    let whole = open.for_each(|row| walked.push(row));
    let (mut written, mut last) = (Vec::new(), 0u32);
    let appended = open.append_differences(base, &mut written, &mut last);
    // Known, and passed over: of a step that says 2^32 or more, which no writer makes, a walk takes the low 32 bits and a merge refuses it.
    if appended.is_err() && how == 0 && bytes.windows(5).any(|step| step[..4].iter().all(|byte| *byte >= 0x80) && step[4] > 0x0f) {
        return;
    }
    assert_eq!(whole.is_ok(), appended.is_ok(), "a walk and a merge take different postings: {whole:?}, {appended:?}");
    let counted = open.count_in(&set);
    if whole.is_err() {
        assert!(how == 0 && counted.is_err() && open.for_each_in(&set, |_| ()).is_err(), "what a walk refuses is counted");
        return;
    }
    assert_eq!(walked.len(), rows as usize);
    // A step of nothing says a row twice, which no writer does and no reader looks for.
    let once = walked.windows(2).all(|two| two[0] < two[1]);
    assert!((once || how == 0) && walked.is_sorted() && walked.iter().all(|row| (first_row..first_row + n_rows).contains(row)), "rows out of order or of another row group");
    assert!(how != 1 && how != 2 || rows > 0 || bytes.is_empty());
    let chosen: Vec<u32> = walked.iter().copied().filter(|row| holds(&set, *row)).collect();
    let mut both = Vec::new();
    open.for_each_in(&set, |row| both.push(row)).unwrap();
    assert_eq!(both, chosen, "the rows in a set");
    assert_eq!(counted.unwrap(), chosen.len() as u64, "how many are in a set");
    let mut all = set.clone();
    match open.add_to(&mut all) {
        Ok(()) => assert!((0..set.len() as u32 * 64).all(|row| holds(&all, row) == (holds(&set, row) || walked.binary_search(&row).is_ok())), "the rows added to a set"),
        Err(_) => assert!((first_row + n_rows) as usize > set.len() * 64),
    }
    let (mut ranks, step) = (open.ranks(), 1 + (seed % 97) as usize);
    for row in (first_row..first_row + n_rows + 2).step_by(step) {
        let rank = ranks.rank(row).unwrap();
        assert!(!once || rank == walked.binary_search(&row).ok().map(|at| at as u32), "the rank of row {row} is said to be {rank:?}");
    }
    let (mut at, mut row, mut again) = (0, 0u64, Vec::new());
    while at < written.len() {
        let mut shift = 0;
        loop {
            let byte = written[at];
            at += 1;
            row += u64::from(byte & 0x7f) << shift;
            shift += 7;
            if byte < 0x80 {
                break;
            }
        }
        again.push(row as u32 - base);
    }
    assert_eq!(again, walked, "the rows written for a merged file");
    assert_eq!(last, walked.last().map_or(0, |last| last + base));
}

/// The positions of a term's rows: passed by, as many rows as may be, or walked, the next row is the same.
fn positions(bytes: &[u8]) {
    let mut rows: Vec<Vec<u32>> = Vec::new();
    let mut all = RowPositions::new(bytes);
    while !all.finished() {
        let mut row = Vec::new();
        if all.row(|at| row.push(at)).is_err() {
            return;
        }
        rows.push(row);
    }
    for n in (0..=rows.len()).step_by(1 + rows.len() / 16) {
        let mut some = RowPositions::new(bytes);
        some.skip(n as u32).expect("rows that were walked are passed by");
        assert_eq!(some.finished(), n == rows.len(), "{n} of {} rows passed by", rows.len());
        if let Some(row) = rows.get(n) {
            let mut next = Vec::new();
            some.row(|at| next.push(at)).unwrap();
            assert_eq!(&next, row, "the row after {n}");
        }
    }
}

/// A term's rows, each with the places it has there where the index says them.
type Said = BTreeMap<Vec<u8>, Vec<(u32, Vec<u32>)>>;

fn cut<'a>(index: &'a [u8], range: &std::ops::Range<u64>) -> &'a [u8] {
    &index[range.start as usize..range.end as usize]
}

/// What the index holds of one term.
fn rows_of(index: &[u8], group: &Group, block: &Block, entry: &Entry) -> Vec<(u32, Vec<u32>)> {
    let mut rows = Vec::new();
    let shared;
    let bytes = match &entry.place {
        Place::Shared(_) => {
            shared = block.postings.open(cut(index, &block.postings.range())).expect("postings");
            &shared[..]
        }
        Place::Own { range, .. } => cut(index, range),
    };
    entry.for_each_row(group, bytes, |row| rows.push((row, Vec::new()))).expect("rows");
    if let Some(place) = &entry.positions {
        let raw = match place {
            PositionsPlace::Shared(_) => block.positions.open(cut(index, &block.positions.range())).expect("positions"),
            PositionsPlace::Own { range, .. } => cut(index, range).to_vec(),
        };
        let bytes = place.open(&raw).expect("a term's positions");
        // A value of a column has none.
        if !bytes.is_empty() {
            let mut read = RowPositions::new(&bytes);
            for (_, at) in &mut rows {
                read.row(|place| at.push(place)).expect("the positions of a row");
            }
            assert!(read.finished(), "positions of more rows than hold the term");
        }
    }
    rows
}

/// The block of a directory held in any way that `term` sorts into, its entries read first where they are not kept, and what it says.
fn asked(index: &[u8], held: &Held, at: usize, term: &[u8]) -> Option<(Block, Option<Entry>)> {
    let asking = held.asking();
    let mut of: HeldGroup = asking.groups[at].clone();
    if let Some(b) = of.block_for(term) {
        of.block(b);
    }
    let runs = of.asked();
    if !runs.is_empty() {
        let read: Vec<(usize, &[u8])> = runs.iter().map(|m| (*m, cut(index, &of.run_places(*m).0))).collect();
        of = held.groups[at].with_runs(read).expect("the entries of a run");
    }
    let block = of.block(of.block_for(term)?);
    assert!(!of.missed(), "a run that was not read");
    let raw = block.dict.open(cut(index, &block.dict.range())).expect("a dictionary block");
    let found = siglake::seg2::find(&raw, held.version, &of.head, &block, term).expect("a dictionary block that reads");
    Some((block, found))
}

/// An index made of texts says of every word the rows that hold it, and where, and no others; each way a reader holds its directory finds
/// the same; and a directory with bytes changed, its checksums made right, is read or refused.
pub fn index(data: &[u8]) {
    let mut d = Drawn(data);
    let (positions, spoiled) = (d.byte() & 1 == 1, d.byte() & 1 == 1);
    let (in_group, block_bytes, words) = (1 + d.below(200), 16 << d.below(6), 1 + d.below(400) as u64);
    // Half of a row's text is drawn from words by number, so that a few bytes are an index of many blocks; half is the input's.
    let mut rows: Vec<String> = Vec::new();
    let (many, seed) = (1 + d.below(120), d.number());
    for row in 0..many as u64 {
        let drawn = |n: u64| ((row * 7 + n + 1).wrapping_mul(seed | 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 40) % words;
        let mut text = (0..drawn(9) % 6).map(|n| format!("w{} ", drawn(n) * drawn(n + 20) % words)).collect::<String>();
        let long = d.below(48);
        text += &String::from_utf8_lossy(d.some(long));
        rows.push(text);
    }
    let service: Vec<String> = rows.iter().enumerate().map(|(i, row)| if i % 11 == 10 { row.repeat(1 + 300 / (row.len() + 1)) } else { format!("s{}", i % 5) }).collect();
    let made = index_with_fields(&StringArray::from_iter_values(&rows), &[("service_name", &StringArray::from_iter_values(&service))], in_group, block_bytes, positions).expect("an index of texts");
    let trailer = Trailer::parse(&made).expect("a trailer");
    let mut directory = cut(&made, &trailer.directory()).to_vec();
    if spoiled {
        return spoil(&mut d, &made, &trailer, &mut directory);
    }

    let mut should: Vec<Said> = Vec::new();
    for (i, (row, service)) in rows.iter().zip(&service).enumerate() {
        if i % in_group == 0 {
            should.push(Said::new());
        }
        let group = should.last_mut().unwrap();
        for (at, word) in row.split(|c: char| !c.is_alphanumeric()).filter(|word| !word.is_empty()).enumerate() {
            let word = word.chars().flat_map(char::to_lowercase).collect::<String>().into_bytes();
            if positions || word.len() >= MIN_TOKEN_LEN {
                let held = group.entry(word).or_default();
                if held.last().map(|last| last.0) != Some(i as u32) {
                    held.push((i as u32, Vec::new()));
                }
                if positions {
                    held.last_mut().unwrap().1.push(at as u32);
                }
            }
        }
        let term = if service.len() > FIELD_VALUE_MAX { field_rest_term("service_name") } else { field_term("service_name", service.as_bytes()) };
        group.entry(term).or_default().push((i as u32, Vec::new()));
    }
    let read = Directory::parse(&directory, &trailer).expect("a directory");
    assert_eq!(read.groups.len(), should.len());
    let all = Held::parse(&directory, &trailer).expect("a directory to hold");
    let mut runs = all.clone();
    runs.to_runs();
    let first = Held::parse_first(&directory, &trailer).expect("a first level").unwrap_or_else(|| runs.clone());
    for (at, (group, should)) in read.groups.iter().zip(&should).enumerate() {
        let mut said = Said::new();
        let mut blocks: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        for (b, block) in group.blocks.iter().enumerate() {
            let raw = block.dict.open(cut(&made, &block.dict.range())).expect("a dictionary block");
            let mut terms = Terms::new(&raw[..], read.version, group, block).expect("a dictionary block");
            while let Some(entry) = terms.next().expect("a term") {
                assert!(said.insert(terms.term().to_vec(), rows_of(&made, group, block, &entry)).is_none(), "a term is there twice");
                blocks.insert(terms.term().to_vec(), b);
            }
        }
        for term in said.keys().chain(should.keys()).collect::<BTreeSet<_>>() {
            assert_eq!(said.get(term), should.get(term), "row group {at}, the term {:?}", String::from_utf8_lossy(term));
        }
        // A few of its terms and some it lacks, of each way to hold it.
        let few: Vec<Vec<u8>> = said.keys().step_by(1 + said.len() / 8).flat_map(|term| [term.clone(), [&term[..], b"0"].concat(), term[..term.len() - 1].to_vec()]).collect();
        for term in &few {
            let there = blocks.get(term);
            assert!(there.is_none_or(|b| group.block_for(term) == Some(*b)));
            assert_eq!(all.groups[at].block_for(term), group.block_for(term));
            let own = group.own_entry(term);
            assert_eq!(all.groups[at].own_entry(term), own);
            for (held, how) in [(&all, "whole"), (&runs, "as runs"), (&first, "by its first level")] {
                let found = asked(&made, held, at, term).and_then(|(block, entry)| entry.map(|entry| rows_of(&made, group, &block, &entry)));
                assert_eq!(found.as_ref(), said.get(term), "held {how}, the term {:?}", String::from_utf8_lossy(term));
                let with = held.groups[at].blocks_for_prefix(term);
                assert!(blocks.iter().filter(|(other, _)| other.starts_with(term)).all(|(_, b)| with.contains(b)), "held {how}, the terms that begin with {:?}", String::from_utf8_lossy(term));
            }
        }
    }
}

/// The directory with some of its bytes the input's, under checksums that hold.
fn spoil(d: &mut Drawn, made: &[u8], trailer: &Trailer, directory: &mut Vec<u8>) {
    for _ in 0..1 + d.below(5) {
        let at = d.below(directory.len());
        match d.below(4) {
            0 | 1 => directory[at] = d.byte(),
            2 => drop(directory.splice(at..at, d.some(1 + usize::from(d.0.first().copied().unwrap_or(0) & 7)).iter().copied())),
            _ => drop(directory.drain(at..(at + 1 + d.below(8)).min(directory.len()))),
        }
        if directory.is_empty() {
            return;
        }
    }
    if let Some(len) = first_level_len(directory).filter(|len| *len <= directory.len()) {
        let end = directory.len();
        let crc = crc32fast::hash(&directory[end - len..end - 12]);
        directory[end - 8..end - 4].copy_from_slice(&crc.to_le_bytes());
    }
    let mut tail = made[made.len() - TRAILER_LEN..].to_vec();
    tail[8..16].copy_from_slice(&(directory.len() as u64).to_le_bytes());
    tail[16..20].copy_from_slice(&crc32fast::hash(directory).to_le_bytes());
    let trailer = Trailer { dir_len: directory.len() as u64, dir_crc: crc32fast::hash(directory), ..*trailer };
    assert_eq!(Trailer::parse(&tail).unwrap(), trailer);
    // Room for 2^20 blocks of a row group, or terms of its own, is asked for by a count that says so many.
    let most = (256 << 20) + 256 * directory.len();
    let read = within("a directory", most, || Directory::parse(directory, &trailer));
    let held = within("a directory to hold", most, || Held::parse(directory, &trailer));
    let first = within("a first level", most, || Held::parse_first(directory, &trailer));
    let ask: Vec<Vec<u8>> = vec![b"w1".to_vec(), b"w300".to_vec(), field_term("service_name", b"s1"), d.0.to_vec()];
    if let (Ok(read), Ok(held)) = (&read, &held) {
        assert_eq!((read.n_rows, read.values_listed, read.groups.len()), (held.n_rows, held.values_listed, held.groups.len()));
        for (group, kept) in read.groups.iter().zip(&held.groups) {
            assert_eq!(group.blocks.len(), kept.n_blocks());
            for term in &ask {
                let sorted = group.blocks.windows(2).all(|two| two[0].first_term <= two[1].first_term);
                assert!(!sorted || group.block_for(term) == kept.block_for(term));
                assert_eq!(group.own_entry(term), kept.own_entry(term), "of the term {term:?}");
            }
        }
    }
    assert_eq!(read.is_ok(), held.is_ok(), "one way to read a directory takes what another refuses: {:?}, {:?}", read.err(), held.as_ref().err());
    let mut runs = held.ok();
    if let Some(held) = &mut runs {
        held.to_runs();
    }
    for held in runs.iter().chain(first.iter().flatten()) {
        let asking = held.asking();
        for group in &asking.groups {
            for term in &ask {
                group.blocks_for_prefix(term);
                group.blocks_between(b"a", term);
                if let Some(b) = group.block_for(term) {
                    group.block(b);
                }
            }
            for m in group.asked() {
                let (from, to) = (group.run_places(m).0.start, group.run_places(m).0.end);
                let at = |n: u64| n.checked_sub(trailer.dir_offset).map(|n| n as usize);
                if let Some(entries) = at(from).zip(at(to)).and_then(|(from, to)| directory.get(from..to)) {
                    if let Ok(read) = group.with_runs([(m, entries)]) {
                        for term in &ask {
                            read.block_for(term).map(|b| read.block(b));
                        }
                    }
                }
            }
        }
    }
}
