//! Exact near-word counts for the most frequent ordered pairs in a complete file.
use super::Signatures;
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub const PROPERTY: &str = "siglake.word-distances.v1";
const MAX_DISTANCE: usize = 2;
const LEVELS: usize = MAX_DISTANCE + 1;
const RETAIN: usize = 256;
const MAX_DISCOVERED: usize = 32768;
const MAX_RAW: usize = 64 * 1024;
const MAX_COMPRESSED: usize = 16 * 1024;

pub fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_PAIR_COUNTS").as_deref() == Ok("1"))
}

#[derive(Serialize, Deserialize)]
struct Summary {
    field: i32,
    rows: u64,
    signature: u32,
    pairs: Vec<(String, String, [u64; LEVELS])>,
}

pub fn encode(signature: &[u8], crc: &str, field: i32, rows: u64) -> Option<String> {
    if field <= 0 || rows == 0 {
        return None;
    }
    let source = Signatures::decode(signature, crc, rows)?;
    let summary = summarize(&source, field, u32::from_str_radix(crc, 16).ok()?)?;
    let raw = serde_json::to_vec(&summary).ok()?;
    if raw.len() > MAX_RAW {
        return None;
    }
    let compressed = zstd::bulk::compress(&raw, 1).ok()?;
    if compressed.len() > MAX_COMPRESSED {
        return None;
    }
    Some(format!(
        "{:08x}.{}",
        crc32fast::hash(&raw),
        base64::engine::general_purpose::STANDARD.encode(compressed)
    ))
}

fn summarize(source: &Signatures, field: i32, signature: u32) -> Option<Summary> {
    if source.gap_depth <= MAX_DISTANCE as u32 {
        return None;
    }
    let mut counts = HashMap::<(u16, u16), [u64; LEVELS]>::new();
    let mut nearest = HashMap::<(u16, u16), usize>::new();
    for (sequence, member) in &source.entries {
        nearest.clear();
        for (i, &left) in sequence.iter().enumerate() {
            if left == 0 {
                continue;
            }
            for (skipped, &right) in sequence[i + 1..].iter().take(LEVELS).enumerate() {
                if right == 0 {
                    continue;
                }
                let cost = nearest.entry((left, right)).or_insert(skipped);
                *cost = (*cost).min(skipped);
                // Swapping the two words consumes two edits in addition to skipped positions.
                if skipped + 2 <= MAX_DISTANCE {
                    let reverse = nearest.entry((right, left)).or_insert(skipped + 2);
                    *reverse = (*reverse).min(skipped + 2);
                }
            }
        }
        for (&pair, &distance) in &nearest {
            let direct = counts.entry(pair).or_default();
            direct[distance] = direct[distance].checked_add(member.count)?;
        }
        if counts.len() > MAX_DISCOVERED {
            return None;
        }
    }
    let mut ranked = Vec::with_capacity(counts.len());
    for (pair, mut levels) in counts {
        for i in 1..LEVELS {
            levels[i] = levels[i].checked_add(levels[i - 1])?;
        }
        ranked.push((pair, levels));
    }
    let rank = |a: &((u16, u16), [u64; LEVELS]), b: &((u16, u16), [u64; LEVELS])| {
        b.1[MAX_DISTANCE]
            .cmp(&a.1[MAX_DISTANCE])
            .then_with(|| a.0.cmp(&b.0))
    };
    if ranked.len() > RETAIN {
        ranked.select_nth_unstable_by(RETAIN, rank);
        ranked.truncate(RETAIN);
    }
    let mut pairs = Vec::with_capacity(ranked.len());
    for ((a, b), levels) in ranked {
        pairs.push((
            source.words.get(usize::from(a) - 1)?.clone(),
            source.words.get(usize::from(b) - 1)?.clone(),
            levels,
        ));
    }
    pairs.sort_unstable_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    (!pairs.is_empty()).then_some(Summary {
        field,
        rows: source.rows,
        signature,
        pairs,
    })
}

pub fn match_count(
    property: &str,
    signature_crc: &str,
    field: i32,
    rows: u64,
    terms: &[String; 2],
    distance: u32,
) -> Option<u64> {
    let level = usize::try_from(distance).ok()?;
    if level > MAX_DISTANCE || property.len() > 2 * MAX_COMPRESSED {
        return None;
    }
    let (crc, encoded) = property.split_once('.')?;
    let compressed = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    let raw = zstd::bulk::decompress(&compressed, MAX_RAW).ok()?;
    if crc32fast::hash(&raw) != u32::from_str_radix(crc, 16).ok()? {
        return None;
    }
    let s: Summary = serde_json::from_slice(&raw).ok()?;
    if s.signature != u32::from_str_radix(signature_crc, 16).ok()?
        || s.field != field
        || s.rows != rows
        || s.pairs.len() > RETAIN
        || !s
            .pairs
            .windows(2)
            .all(|w| (&w[0].0, &w[0].1) < (&w[1].0, &w[1].1))
    {
        return None;
    }
    let i = s
        .pairs
        .binary_search_by(|p| (&p.0, &p.1).cmp(&(&terms[0], &terms[1])))
        .ok()?;
    let levels = s.pairs[i].2;
    (levels[0] <= levels[1] && levels[1] <= levels[2] && levels[2] <= rows).then_some(levels[level])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::positions::signatures::Members;

    #[test]
    fn distances_preserve_direction_gaps_repeated_terms_and_physical_counts() {
        let mut source = Signatures {
            partition: None,
            words: vec!["a".into(), "b".into(), "c".into()],
            gap_depth: 4,
            rows: 8,
            token_total: None,
            entries: vec![
                (
                    vec![1, 0, 0, 2],
                    Members {
                        count: 2,
                        examples: vec![0, 1],
                    },
                ),
                (
                    vec![2, 1],
                    Members {
                        count: 1,
                        examples: vec![2],
                    },
                ),
                (
                    vec![1, 2, 1],
                    Members {
                        count: 1,
                        examples: vec![3],
                    },
                ),
                (
                    vec![1, 0, 2, 1, 0, 0, 2],
                    Members {
                        count: 1,
                        examples: vec![4],
                    },
                ),
                (
                    vec![3, 0, 0, 0, 0, 2],
                    Members {
                        count: 2,
                        examples: vec![5, 6],
                    },
                ),
                (
                    vec![1, 1],
                    Members {
                        count: 1,
                        examples: vec![7],
                    },
                ),
            ],
        };
        let data = zstd::bulk::compress(&serde_json::to_vec(&source).unwrap(), 1).unwrap();
        let crc = crate::positions::signatures::checksum(&data);
        let encoded = encode(&data, &crc, 10, 8).unwrap();
        let ab = ["a".into(), "b".into()];
        assert_eq!(
            [0, 1, 2].map(|d| match_count(&encoded, &crc, 10, 8, &ab, d)),
            [Some(1), Some(2), Some(5)]
        );
        for a in &source.words {
            for b in &source.words {
                for distance in 0..=2 {
                    let pair = [a.clone(), b.clone()];
                    if let Some(count) = match_count(&encoded, &crc, 10, 8, &pair, distance) {
                        assert_eq!(Some(count), source.pair_count(&pair, distance));
                    }
                }
            }
        }
        assert_eq!(match_count(&encoded, &crc, 10, 8, &ab, 3), None);
        assert_eq!(
            match_count(&encoded, &crc, 10, 8, &["missing".into(), "b".into()], 2),
            None
        );
        assert_eq!(match_count(&encoded, "00000000", 10, 8, &ab, 2), None);
        assert_eq!(match_count(&encoded, &crc, 11, 8, &ab, 2), None);
        assert_eq!(match_count(&encoded, &crc, 10, 7, &ab, 2), None);
        assert!(encode(&data, &crc, 10, 7).is_none());
        source.gap_depth = 1;
        assert!(summarize(&source, 10, 0).is_none());
    }
}
