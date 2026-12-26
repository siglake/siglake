//! The write-ahead log: whatever happened to a file of it, every request in it whose bytes are all there comes back, once and in order.

use std::path::PathBuf;
use std::sync::OnceLock;

use siglake::batch::Shape;
use siglake::wal::{read_back, AtDamage, Most, DAMAGED_DIR};

use crate::{put_number, Drawn};

/// A field of bytes of a protobuf message.
fn field(number: u8, content: &[u8]) -> Vec<u8> {
    let mut out = vec![number << 3 | 2];
    put_number(&mut out, content.len() as u64);
    out.extend_from_slice(content);
    out
}

/// A request for logs of `rows` rows that each say `text`.
fn request(rows: usize, text: &[u8]) -> Vec<u8> {
    let record = field(2, &field(5, &field(1, text)));
    field(1, &field(2, &record.repeat(rows)))
}

/// A frame as the server writes one: the length, the checksum of the body and the key, how the body is compressed and whether there is a
/// key, the body, the key.
fn frame(body: &[u8], encoding: u8, key: &[u8]) -> Vec<u8> {
    let sum = crc32fast::hash(&[body, key].concat());
    let mut out = (body.len() as u32).to_le_bytes().to_vec();
    out.extend_from_slice(&sum.to_le_bytes());
    out.push(encoding | if key.is_empty() { 0 } else { 0x80 });
    out.extend_from_slice(body);
    out.extend_from_slice(key);
    out
}

/// Where whole frames stand in the file, from and to. An input may bring some of its own, within another's body too, and one of those is a
/// request like any other where what is around it is damaged: so there may be more than come back, and never fewer.
fn standing(file: &[u8]) -> Vec<(usize, usize)> {
    (0..file.len().saturating_sub(9))
        .filter_map(|at| {
            let long = u32::from_le_bytes(file[at..at + 4].try_into().unwrap()) as usize;
            let end = at + 9 + long + if file[at + 8] & 0x80 == 0 { 0 } else { 16 };
            (long > 0 && file.get(at + 9..end).is_some_and(|held| crc32fast::hash(held).to_le_bytes() == file[at + 4..at + 8])).then_some((at, end))
        })
        .collect()
}

pub fn log(data: &[u8]) {
    // A directory of this process's in $TMPDIR, there while an input is read and gone after it, unless the input ended the target: then what was
    // read is left in it, beside the input.
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    let root = ROOT.get_or_init(|| std::env::temp_dir().join(format!("siglake-fuzz-log-{}", std::process::id())));
    std::fs::create_dir_all(root).expect("a directory for the log");
    let mut d = Drawn(data);
    let (mut file, mut frames) = (Vec::new(), Vec::new());
    for n in 0..1 + d.below(6) {
        let (rows, long, how) = (1 + d.below(4), d.below(120), d.byte());
        // No two are the same, so that one that comes back twice is seen.
        let body = request(rows, &[format!("{n} ").as_bytes(), d.some(long)].concat());
        let key = &[how; 16][..if how & 2 == 0 { 0 } else { 16 }];
        let sent = if how & 1 == 0 { frame(&body, 0, key) } else { frame(&zstd::bulk::compress(&body, 1).unwrap(), 2, key) };
        frames.push((body, rows as u64, file.len(), sent.clone()));
        file.extend_from_slice(&sent);
    }
    // Where each byte lay before the damage: what an input brings may be a frame's bytes over again, and is not that frame.
    let mut lay: Vec<usize> = (0..file.len()).collect();
    for _ in 0..d.below(5) {
        let (how, at, long) = (d.below(5), d.below(file.len().max(1)), 1 + d.below(64));
        let end = (at + long).min(file.len());
        match how {
            0 => {
                let bit = 1u8 << d.below(8);
                file[at..end].iter_mut().take(1).for_each(|byte| *byte ^= bit);
            }
            1 => file[at..end].fill(0),
            2 => {
                file.truncate(at);
                lay.truncate(at);
            }
            3 => {
                file.drain(at..end);
                lay.drain(at..end);
            }
            _ => {
                let brought = d.some(long);
                file.splice(at..at, brought.iter().copied());
                lay.splice(at..at, brought.iter().map(|_| usize::MAX));
            }
        }
    }
    // A request is whole that stands as it was written, after the one before it and on bytes that are mostly its own: one that lost its last
    // byte is whole all the same where the next begins with that byte, and then it is the next that is not. Nor is one looked for that
    // another runs into, which stands in damaged bytes before it: after damage the first whole frame is taken, and nothing tells the two apart.
    let whole = standing(&file);
    let (mut should, mut from, mut known) = (Vec::new(), 0, false);
    for (body, rows, first, sent) in &frames {
        let own = |at: usize| 2 * lay[at..at + sent.len()].iter().filter(|was| (*first..first + sent.len()).contains(was)).count() > sent.len();
        let stands = |alike: &dyn Fn(&[u8]) -> bool| file[from..].windows(sent.len()).position(alike).map(|at| from + at);
        if let Some(at) = stands(&|there| there == &sent[..]).filter(|&at| own(at)) {
            if !whole.iter().any(|(begins, ends)| (from..at).contains(begins) && *ends > at) {
                should.push((body, rows));
            }
            from = at + sent.len();
        } else {
            // Known, and passed over: a frame's checksum is of the body and the key and not of the byte that says how the body is compressed.
            // Where that byte alone is another, compressed bytes may read as a request of rows nobody sent, with no word of damage.
            known |= stands(&|there| there[..8] == sent[..8] && there[9..] == sent[9..]).is_some();
        }
    }

    let path = root.join("0.wal");
    let stop = d.byte() & 1 == 1;
    std::fs::write(&path, &file).expect("a file of the log");
    let read = read_back(&path, Shape::Otel, &AtDamage { stop, root: root.clone(), most: Most::written_down() });
    match read {
        Ok(read) => {
            let said = read.damage.is_some();
            let (bodies, records) = read.segment.map_or((Vec::new(), 0), |segment| (segment.payloads, segment.records));
            let mut left = bodies.iter();
            let back = should.iter().all(|(body, _)| left.any(|have| have == *body));
            assert!(back || known, "a whole request did not come back, of {}: {} did, damage said: {said}", should.len(), bodies.len());
            assert!(bodies.len() <= whole.len(), "{} requests came back of a file that holds {}", bodies.len(), whole.len());
            assert!(known || bodies.len() > should.len() || records == should.iter().map(|(_, rows)| **rows).sum::<u64>());
        }
        Err(err) => {
            assert!(stop, "a start that goes on at damage ended: {err:#}");
            assert!(std::fs::read(&path).expect("the file as it was found") == file, "a start that stops at damage changed the file");
        }
    }
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_dir_all(root.join(DAMAGED_DIR));
    let _ = std::fs::remove_dir(root); // empty by now: what is not is left
}
