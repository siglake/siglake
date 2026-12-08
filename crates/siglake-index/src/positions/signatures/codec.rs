//! Bounded word sequences and delta-encoded physical representatives.
use super::{Members, Signatures, EXAMPLES, PATTERNS, WORDS};
use crate::{write_varint, Cursor};

pub(super) const MAGIC: &[u8; 4] = b"RSG2";

pub(super) fn encode(summary: &Signatures) -> Option<Vec<u8>> {
    let mut out = Vec::from(*MAGIC);
    write_varint(&mut out, u64::from(summary.gap_depth));
    write_varint(&mut out, summary.rows);
    out.push(u8::from(summary.token_total.is_some()));
    if let Some(tokens) = summary.token_total {
        write_varint(&mut out, tokens);
    }
    write_varint(&mut out, summary.words.len() as u64);
    for word in &summary.words {
        write_varint(&mut out, word.len() as u64);
        out.extend_from_slice(word.as_bytes());
    }
    write_varint(&mut out, summary.entries.len() as u64);
    for (sequence, members) in &summary.entries {
        write_varint(&mut out, sequence.len() as u64);
        for &word in sequence {
            write_varint(&mut out, u64::from(word));
        }
        write_varint(&mut out, members.count);
        let mut previous = 0;
        for &row in &members.examples {
            write_varint(&mut out, row.checked_sub(previous)?);
            previous = row;
        }
    }
    if let Some(p) = &summary.partition {
        out.extend_from_slice(b"EQ01");
        out.extend(serde_json::to_vec(p).ok()?);
    }
    Some(out)
}

fn bounded_length(cursor: &mut Cursor<'_>, max: usize) -> Option<usize> {
    let n = usize::try_from(cursor.varint()?).ok()?;
    (n <= max && n <= cursor.remaining()).then_some(n)
}

pub(super) fn decode(body: &[u8]) -> Option<Signatures> {
    let mut cursor = Cursor::new(body.strip_prefix(MAGIC)?);
    let gap_depth = u32::try_from(cursor.varint()?).ok()?;
    let rows = cursor.varint()?;
    let token_total = match cursor.u8()? {
        0 => None,
        1 => Some(cursor.varint()?),
        _ => return None,
    };
    let count = bounded_length(&mut cursor, WORDS)?;
    let mut words = Vec::with_capacity(count);
    for _ in 0..count {
        let n = bounded_length(&mut cursor, 80)?;
        words.push(std::str::from_utf8(cursor.take(n)?).ok()?.to_owned());
    }
    let count = bounded_length(&mut cursor, PATTERNS)?;
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let n = bounded_length(&mut cursor, 4096)?;
        let mut sequence = Vec::with_capacity(n);
        for _ in 0..n {
            sequence.push(u16::try_from(cursor.varint()?).ok()?);
        }
        let count = cursor.varint()?;
        let len = count.min(EXAMPLES as u64) as usize;
        if len > cursor.remaining() {
            return None;
        }
        let mut examples = Vec::with_capacity(len);
        let mut row = 0u64;
        for _ in 0..len {
            row = row.checked_add(cursor.varint()?)?;
            examples.push(row);
        }
        entries.push((sequence, Members { count, examples }));
    }
    let partition = if cursor.remaining() == 0 {
        None
    } else {
        if cursor.take(4)? != b"EQ01" {
            return None;
        }
        Some(serde_json::from_slice(cursor.take(cursor.remaining())?).ok()?)
    };
    Some(Signatures {
        partition,
        gap_depth,
        rows,
        token_total,
        words,
        entries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn compact_and_legacy_blobs_decode_to_identical_physical_members() {
        let summary = Signatures {
            partition: None,
            gap_depth: 4,
            rows: 4,
            token_total: Some(12),
            words: vec!["failed".into(), "雪".into()],
            entries: vec![
                (
                    vec![1, 0, 2],
                    Members {
                        count: 3,
                        examples: vec![0, 2, 3],
                    },
                ),
                (
                    vec![2],
                    Members {
                        count: 1,
                        examples: vec![1],
                    },
                ),
            ],
        };
        let legacy = serde_json::to_vec(&summary).unwrap();
        let binary = encode(&summary).unwrap();
        for raw in [&legacy, &binary] {
            let blob = zstd::bulk::compress(raw, 1).unwrap();
            let decoded =
                Signatures::decode(&blob, &crate::positions::signatures::checksum(&blob), 4)
                    .unwrap();
            assert_eq!(serde_json::to_vec(&decoded).unwrap(), legacy);
        }
        assert!(decode(&binary[..binary.len() - 1]).is_none());
        let mut trailing = binary.clone();
        trailing.push(0);
        assert!(decode(&trailing).is_none());
        let mut invalid = Vec::from(*MAGIC);
        invalid.extend([4, 1, 0, 255, 255, 127]);
        assert!(decode(&invalid).is_none());
    }
}
