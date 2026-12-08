//! Uncapped word positions, scoped to each immutable source row.

use crate::{
    segmented::{Lookup, RangeSource, SegmentedReader, SegmentedWriter},
    InvertedIndex,
};
use serde::{Deserialize, Serialize};
use siglake_bloom::full_text::{fold, words};
use std::collections::HashMap;

pub const BLOB_TYPE: &str = "siglake.word-positions.v1";
pub const LAYOUT: &str = "siglake.word-layout.v1";

pub fn writes_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED
        .get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_INDEX_WRITES").is_ok_and(|v| v == "1"))
}

/// Each row owns an independent range of virtual ordinals. Its stride covers
/// the longest word sequence in this physical group.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Group {
    pub rows: u32,
    pub stride: u32,
}

#[derive(Clone, Debug)]
pub struct PositionBlob {
    pub layout: Vec<Group>,
    pub bytes: Vec<u8>,
}

pub struct PositionWriter {
    segments: SegmentedWriter,
    groups: Vec<Group>,
    terms: HashMap<String, Vec<(u32, u32)>>,
    rows: u32,
    max_words: u32,
    valid: bool,
}

impl PositionWriter {
    pub fn new(block_bytes: usize) -> Self {
        Self {
            segments: SegmentedWriter::new_v2(block_bytes),
            groups: Vec::new(),
            terms: HashMap::new(),
            rows: 0,
            max_words: 0,
            valid: true,
        }
    }
    pub fn push(&mut self, text: &str) {
        if !self.valid {
            return;
        }
        for (pos, word) in words(text).enumerate() {
            let Ok(pos) = u32::try_from(pos) else {
                self.valid = false;
                return;
            };
            let term = fold(word);
            let item = (self.rows, pos);
            if let Some(postings) = self.terms.get_mut(term.as_ref()) {
                postings.push(item);
            } else {
                self.terms.insert(term.into_owned(), vec![item]);
            }
            let Some(n) = pos.checked_add(1) else {
                self.valid = false;
                return;
            };
            self.max_words = self.max_words.max(n);
        }
        match self.rows.checked_add(1) {
            Some(n) => self.rows = n,
            None => self.valid = false,
        }
    }

    pub fn finish_group(&mut self, rows: u32) {
        if !self.valid || rows != self.rows {
            self.valid = false;
            self.terms.clear();
            return;
        }
        let stride = self.max_words.max(1);
        let Some(virtual_rows) = rows.checked_mul(stride) else {
            self.valid = false;
            self.terms.clear();
            return;
        };
        if self.segments.n_rows().checked_add(virtual_rows).is_none() {
            self.valid = false;
            self.terms.clear();
            return;
        }
        let postings = std::mem::take(&mut self.terms)
            .into_iter()
            .map(|(term, points)| {
                let ordinals = points
                    .into_iter()
                    .map(|(row, pos)| row * stride + pos)
                    .collect();
                (key(&term), ordinals)
            })
            .collect();
        self.segments.push_group_index(&InvertedIndex {
            postings,
            n_rows: virtual_rows,
        });
        self.groups.push(Group { rows, stride });
        self.rows = 0;
        self.max_words = 0;
    }
    pub fn finish(self) -> Option<PositionBlob> {
        (self.valid && self.rows == 0).then(|| PositionBlob {
            layout: self.groups,
            bytes: self.segments.finish(),
        })
    }
}

/// Store arbitrary folded UTF-8 inside the point dictionary's ASCII key space.
fn key(folded: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(1 + folded.len() * 2);
    s.push('w');
    for byte in folded.bytes() {
        s.push(HEX[(byte >> 4) as usize] as char);
        s.push(HEX[(byte & 15) as usize] as char)
    }
    s
}

#[derive(Clone, Debug)]
pub enum Predicate {
    Phrase(Vec<String>),
    All(Vec<String>),
    Any(Vec<String>),
    Prefix(Vec<String>),
    /// Ordered words at most the requested distance apart. A reverse adjacent pair costs two.
    Pair {
        terms: [String; 2],
        max_distance: u32,
    },
}

impl Predicate {
    pub fn terms(&self) -> &[String] {
        match self {
            Self::Phrase(t) | Self::All(t) | Self::Any(t) | Self::Prefix(t) => t,
            Self::Pair { terms, .. } => terms,
        }
    }
}

pub fn count<S: RangeSource>(
    reader: &SegmentedReader<S>,
    groups: &[Group],
    records: u64,
    predicate: &Predicate,
) -> Option<u64> {
    if reader.directory().format_property() != crate::segmented::SEGMENTED_V2_FORMAT_PROPERTY
        || groups.len() != reader.n_groups()
        || predicate.terms().is_empty()
    {
        return None;
    }
    let mut physical_rows = 0u64;
    let mut virtual_rows = Vec::with_capacity(groups.len());
    for g in groups {
        if g.stride == 0 {
            return None;
        }
        physical_rows = physical_rows.checked_add(u64::from(g.rows))?;
        virtual_rows.push(u64::from(g.rows.checked_mul(g.stride)?));
    }
    if physical_rows != records || !reader.matches_row_groups(&virtual_rows) {
        return None;
    }
    let keys: Vec<String> = predicate.terms().iter().map(|word| key(word)).collect();
    let mut sum = Some(0u64);
    let mut offset = 0u32;
    for (i, g) in groups.iter().enumerate() {
        let mut positions = Vec::with_capacity(keys.len());
        for key in &keys {
            let posting = if matches!(predicate, Predicate::Prefix(_)) {
                reader
                    .prefix_rows(key, Some(&[i]))
                    .map_or(Lookup::Unanswerable, Lookup::Rows)
            } else {
                reader.postings_in_groups(key, Some(&[i]))
            };
            match posting {
                Lookup::Rows(mut rows) => {
                    for row in &mut rows {
                        *row = row.checked_sub(offset)?
                    }
                    positions.push(rows)
                }
                Lookup::Absent => positions.push(Vec::new()),
                Lookup::Unanswerable => {
                    sum = None;
                }
            }
        }
        if positions.len() == keys.len() {
            sum = sum.and_then(|sum| sum.checked_add(count_group(&positions, *g, predicate)));
        }
        offset = offset.checked_add(g.rows.checked_mul(g.stride)?)?;
    }
    sum
}

fn count_group(positions: &[Vec<u32>], group: Group, predicate: &Predicate) -> u64 {
    if matches!(predicate, Predicate::Any(_) | Predicate::Prefix(_)) {
        let mut hits = vec![false; group.rows as usize];
        for row in positions.iter().flatten() {
            hits[(row / group.stride) as usize] = true
        }
        return hits.iter().filter(|v| **v).count() as u64;
    }
    let (k, anchor) = positions
        .iter()
        .enumerate()
        .min_by_key(|(_, list)| list.len())
        .unwrap();
    let mut last = None;
    let mut hits = 0;
    for &point in anchor {
        let row = point / group.stride;
        if Some(row) == last {
            continue;
        }
        let start = row * group.stride;
        let end = start + group.stride - 1;
        let hit = match predicate {
            Predicate::Phrase(_) => point
                .checked_sub(k as u32)
                .filter(|&first| first >= start)
                .is_some_and(|first| {
                    positions.iter().enumerate().all(|(i, list)| {
                        first
                            .checked_add(i as u32)
                            .is_some_and(|p| p <= end && list.binary_search(&p).is_ok())
                    })
                }),
            Predicate::All(_) => positions.iter().all(|list| {
                list.get(list.partition_point(|&x| x < start))
                    .is_some_and(|&x| x <= end)
            }),
            Predicate::Pair { max_distance, .. } => {
                let other = &positions[1 - k];
                let split = other.partition_point(|&x| x < point);
                // The nearest strict predecessor and successor are enough.
                let prev = split
                    .checked_sub(1)
                    .and_then(|j| other.get(j))
                    .copied()
                    .filter(|p| *p >= start);
                let next = other
                    .get(other.partition_point(|&x| x <= point))
                    .copied()
                    .filter(|p| *p <= end);
                let (forward, reverse) = if k == 0 {
                    (next.map(|p| p - point), prev.map(|p| point - p))
                } else {
                    (prev.map(|p| point - p), next.map(|p| p - point))
                };
                forward.is_some_and(|gap| gap - 1 <= *max_distance)
                    || reverse.is_some_and(|gap| u64::from(gap) + 1 <= u64::from(*max_distance))
            }
            Predicate::Any(_) | Predicate::Prefix(_) => unreachable!(),
        };
        if hit {
            hits += 1;
            last = Some(row)
        }
    }
    hits
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segmented::SliceSource;
    #[test]
    fn strict_positions_never_cross_rows_or_groups_and_match_source_sequences() {
        let rows = vec![
            "place",
            "order",
            "order place",
            "place-order",
            "place x order",
            "K,é",
            "a A a",
            "",
            "Place order in a place order",
        ];
        let mut w = PositionWriter::new(256);
        for r in rows.chunks(3) {
            for text in r {
                w.push(text)
            }
            w.finish_group(r.len() as u32)
        }
        let b = w.finish().unwrap();
        let r = SegmentedReader::open(SliceSource::new(b.bytes)).unwrap();
        for text in [
            "place order",
            "a a",
            "order place",
            "k é",
            "place x order",
            "place order in a place order",
            "a order",
        ] {
            let p = siglake_bloom::full_text::Phrase::new(text).unwrap();
            let want = rows.iter().filter(|t| p.matches(t)).count() as u64;
            assert_eq!(
                count(
                    &r,
                    &b.layout,
                    rows.len() as u64,
                    &Predicate::Phrase(p.terms().to_vec())
                ),
                Some(want),
                "{text}"
            );
        }
        let prefixes = Predicate::Prefix(vec!["ord".into(), "k".into()]);
        assert_eq!(count(&r, &b.layout, 9, &prefixes), Some(6));
        let pair = |limit| Predicate::Pair {
            terms: ["place".into(), "order".into()],
            max_distance: limit,
        };
        assert_eq!(count(&r, &b.layout, 9, &pair(0)), Some(2));
        assert_eq!(count(&r, &b.layout, 9, &pair(1)), Some(3));
        assert_eq!(count(&r, &b.layout, 9, &pair(2)), Some(4));
        assert_eq!(count(&r, &b.layout, 8, &pair(2)), None);
        assert_eq!(
            count(
                &r,
                &b.layout,
                9,
                &Predicate::Pair {
                    terms: ["a".into(), "a".into()],
                    max_distance: 0
                }
            ),
            Some(1)
        );
    }
}
