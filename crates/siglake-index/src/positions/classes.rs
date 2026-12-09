//! Identical text shares a word sequence within one physical group. Count
//! queries use multiplicities. Ranking expands only the requested terms.
use super::{Group, TermPostings};
use crate::segmented::RangeSource;
use hashbrown::HashTable;
use serde::{Deserialize, Serialize};
use std::hash::{BuildHasher, RandomState};

pub(super) fn enabled() -> bool {
    static VALUE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *VALUE.get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_CLASS_INDEX").is_ok_and(|v| v == "1"))
}

const MAX_INTERN_BYTES: usize = 32 * 1024 * 1024;
pub(super) const MAX_GROUP_ROWS: u32 = 4 * 1024 * 1024;

struct InternedText {
    hash: u64,
    start: u32,
    end: u32,
    id: u32,
}

#[derive(Default)]
pub(super) struct ClassBuilder {
    intern: HashTable<InternedText>,
    hasher: RandomState,
    bytes: Vec<u8>,
    intern_bytes: usize,
    pub(super) map: Vec<u32>,
    pub weights: Vec<u32>,
}
impl ClassBuilder {
    pub fn add(&mut self, text: &str) -> bool {
        let hash = self.hasher.hash_one(text);
        self.add_hashed(text, hash)
    }

    fn add_hashed(&mut self, text: &str, hash: u64) -> bool {
        if let Some(entry) = self.intern.find(hash, |entry| {
            &self.bytes[entry.start as usize..entry.end as usize] == text.as_bytes()
        }) {
            self.map.push(entry.id);
            self.weights[entry.id as usize] += 1;
            return false;
        }
        let id = self.weights.len() as u32;
        let cost = text.len().saturating_add(48);
        if self.intern_bytes.saturating_add(cost) <= MAX_INTERN_BYTES {
            self.intern_bytes += cost;
            // The admission budget bounds both offsets. Each distinct text
            // contributes one slice to the group's shared byte allocation.
            let start = self.bytes.len() as u32;
            self.bytes.extend_from_slice(text.as_bytes());
            let entry = InternedText {
                hash,
                start,
                end: self.bytes.len() as u32,
                id,
            };
            self.intern.insert_unique(hash, entry, |e| e.hash);
        }
        self.weights.push(1);
        self.map.push(id);
        true
    }

    pub fn encode(self, out: &mut Vec<u8>, compact: bool) -> GroupClasses {
        GroupClasses {
            count: self.weights.len() as u32,
            weights: Frame::append(&self.weights, out),
            map: if compact {
                Frame::append_map(&self.map, out)
            } else {
                Frame::append(&self.map, out)
            },
        }
    }
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) struct Frame {
    offset: u64,
    bytes: u32,
    crc: u32,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    first_use: bool,
}
impl Frame {
    pub(super) fn append(values: &[u32], output: &mut Vec<u8>) -> Self {
        let raw: Vec<_> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        Self::append_bytes(&raw, output, false)
    }
    fn append_map(values: &[u32], out: &mut Vec<u8>) -> Self {
        let mut next = 0u32;
        let mut raw = Vec::with_capacity(values.len());
        for &class in values {
            let code = if class == next {
                next += 1;
                0
            } else {
                u64::from(class) + 1
            };
            crate::write_varint(&mut raw, code);
        }
        Self::append_bytes(&raw, out, true)
    }
    fn append_bytes(raw: &[u8], output: &mut Vec<u8>, first_use: bool) -> Self {
        let compressed = zstd::bulk::compress(raw, 1).expect("zstd compression");
        let frame = Self {
            offset: output.len() as u64,
            bytes: compressed.len() as u32,
            crc: crc32fast::hash(raw),
            first_use,
        };
        output.extend(compressed);
        frame
    }
    pub(super) fn read<S: RangeSource>(&self, s: &S, n: u32) -> Option<Vec<u32>> {
        if n > MAX_GROUP_ROWS {
            return None;
        }
        let size = (n as usize).checked_mul(if self.first_use { 5 } else { 4 })?;
        let raw =
            zstd::bulk::decompress(&s.read_attachment(self.offset, self.bytes as usize)?, size)
                .ok()?;
        if crc32fast::hash(&raw) != self.crc {
            return None;
        }
        if self.first_use {
            let mut cursor = crate::Cursor::new(&raw);
            let mut next = 0u32;
            let mut values = Vec::with_capacity(n as usize);
            for _ in 0..n {
                let value = cursor.varint()?;
                let class = if value == 0 {
                    let c = next;
                    next = next.checked_add(1)?;
                    c
                } else {
                    let c = u32::try_from(value - 1).ok()?;
                    if c >= next {
                        return None;
                    }
                    c
                };
                values.push(class);
            }
            return (cursor.remaining() == 0).then_some(values);
        }
        if raw.len() != size {
            return None;
        }
        Some(
            raw.chunks_exact(4)
                .map(|c| u32::from_le_bytes(c.try_into().unwrap()))
                .collect(),
        )
    }
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct GroupClasses {
    pub(super) count: u32,
    weights: Frame,
    map: Frame,
}
impl GroupClasses {
    pub fn read_weights<S: RangeSource>(&self, s: &S, rows: u32) -> Option<Vec<u32>> {
        let v = self.weights.read(s, self.count)?;
        (v.iter().all(|&w| w > 0)
            && v.iter().map(|&w| u64::from(w)).sum::<u64>() == u64::from(rows))
        .then_some(v)
    }
    pub fn read_map<S: RangeSource>(&self, s: &S, rows: u32) -> Option<Vec<u32>> {
        let v = self.map.read(s, rows)?;
        let mut next = 0;
        for &class in &v {
            if class == next {
                next = next.checked_add(1)?
            } else if class > next {
                return None;
            }
        }
        (next == self.count).then_some(v)
    }
}

/// Expose the segmented bytes following the row maps. Older layouts start at
/// byte zero. The two bounded frame reads retain the underlying I/O counters.
#[derive(Clone)]
pub struct PositionSource<S> {
    inner: S,
    start: u64,
}
impl<S: RangeSource> PositionSource<S> {
    pub fn new(inner: S, groups: &[Group]) -> Option<Self> {
        let mut start = 0u64;
        for g in groups {
            if let Some(c) = g.classes {
                if c.count == 0
                    || c.count >= g.rows
                    || g.rows > MAX_GROUP_ROWS
                    || c.weights.first_use
                    || c.map.first_use != g.compact
                {
                    return None;
                }
            }
            let mut frame = |f: Frame, entries: u32| {
                if entries > MAX_GROUP_ROWS
                    || f.offset != start
                    || f.bytes == 0
                    || f.bytes as usize
                        > zstd::zstd_safe::compress_bound(
                            entries as usize * if f.first_use { 5 } else { 4 },
                        )
                {
                    return None;
                }
                start = start.checked_add(u64::from(f.bytes))?;
                Some(())
            };
            if let Some(c) = g.classes {
                frame(c.weights, c.count)?;
                frame(c.map, g.rows)?;
            }
            if let Some(packed) = g.packed {
                if packed.lengths.first_use {
                    return None;
                }
                frame(packed.lengths, g.indexed_rows())?;
            }
        }
        (start < inner.len()).then_some(Self { inner, start })
    }
}
impl<S: RangeSource> RangeSource for PositionSource<S> {
    fn len(&self) -> u64 {
        self.inner.len() - self.start
    }
    fn read(&self, offset: u64, len: usize) -> Option<Vec<u8>> {
        if offset.checked_add(len as u64)? > self.len() {
            return None;
        }
        self.inner.read(self.start.checked_add(offset)?, len)
    }
    fn read_attachment(&self, offset: u64, len: usize) -> Option<Vec<u8>> {
        if offset.checked_add(len as u64)? > self.start {
            return None;
        }
        self.inner.read(offset, len)
    }
}

pub(super) fn expand(
    terms: &mut [TermPostings],
    lengths: &mut Option<Vec<u32>>,
    map: &[u32],
    g: Group,
    budget: usize,
    ends: &mut Option<super::RowEnds>,
) -> Option<()> {
    let expanded = match ends.as_ref() {
        Some(e) => Some(e.expand(map)?),
        None => None,
    };
    let mut remaining = budget;
    for term in terms {
        let old = std::mem::take(&mut term.ordinals);
        let mut spans = vec![0usize; g.indexed_rows() as usize + 1];
        for point in &old {
            let (class, _, _) = super::ordinals::bounds(*point, g.stride, ends.as_ref())?;
            *spans.get_mut(class as usize + 1)? += 1
        }
        for i in 1..spans.len() {
            spans[i] += spans[i - 1]
        }
        for (row, &class) in map.iter().enumerate() {
            let i = class as usize;
            let points = &old[spans[i]..spans[i + 1]];
            remaining = remaining.checked_sub(points.len())?;
            for point in points {
                let ordinal = if let (Some(old), Some(new)) = (ends.as_ref(), expanded.as_ref()) {
                    new.ordinal(row as u32, point.checked_sub(old.ordinal(class, 0))?)
                } else {
                    (row as u32)
                        .checked_mul(g.stride)?
                        .checked_add(point % g.stride)?
                };
                term.ordinals.push(ordinal);
            }
        }
    }
    *ends = expanded;
    if let Some(original) = lengths.take() {
        *lengths = Some(map.iter().map(|&c| original[c as usize]).collect());
    }
    Some(())
}

#[cfg(test)]
mod interning_tests {
    use super::*;

    #[test]
    fn class_interning_compares_bytes_for_hash_collisions() {
        let mut builder = ClassBuilder::default();
        for (text, fresh) in [
            ("a", true),
            ("é", true),
            ("", true),
            ("a", false),
            ("", false),
            ("é", false),
        ] {
            assert_eq!(builder.add_hashed(text, 7), fresh);
        }
        assert_eq!(builder.map, [0, 1, 2, 0, 2, 1]);
        assert_eq!(builder.weights, [2, 2, 2]);
        builder.intern_bytes = MAX_INTERN_BYTES;
        assert!(builder.add_hashed("new", 7));
        assert!(builder.add_hashed("new", 7));
        assert!(!builder.add_hashed("a", 7));
        assert_eq!(builder.weights, [3, 2, 2, 1, 1]);
    }
}
