//! Complete frequencies of learned word sequences within a bounded set of time buckets.
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::OnceLock;

pub const PROPERTY: &str = "siglake.phrase-time.v1";
const MAX_BINS_PER_GROUP: usize = 8;
const MAX_CLASS_CELLS: usize = 262_144;
const MAX_FILE_CELLS: usize = 65_536;
const MAX_RAW: usize = 1024 * 1024;
const MAX_ENCODED: usize = 64 * 1024;

pub(crate) fn enabled() -> bool {
    static FLAG: OnceLock<bool> = OnceLock::new();
    *FLAG.get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_PHRASE_TIME").as_deref() == Ok("1"))
}

/// A small list of contiguous physical runs from the same validated timestamp field.
pub(crate) struct Projection {
    pub field: i32,
    pub width: i64,
    pub ends: Vec<(i64, usize)>,
}
enum Weights {
    All,
    Physical(Vec<u8>),
    Classes(Vec<u32>),
}
pub(super) struct Group {
    field: i32,
    width: i64,
    buckets: Vec<i64>,
    rows: Vec<u32>,
    weights: Weights,
    counts: Vec<Vec<u32>>,
}
impl Group {
    pub(super) fn new(
        time: Projection,
        classes: Option<(&[u32], usize)>,
        physical: u32,
        terms: usize,
    ) -> Option<Self> {
        if terms == 0 || time.width <= 0 || time.ends.last()?.1 != physical as usize {
            return None;
        }
        let mut buckets = Vec::new();
        let mut rows = Vec::<u32>::new();
        let mut runs = Vec::new();
        let mut first = 0;
        for (bucket, end) in time.ends {
            if end <= first || end > physical as usize || bucket.rem_euclid(time.width) != 0 {
                return None;
            }
            let idx = if let Some(i) = buckets.iter().position(|v| *v == bucket) {
                i
            } else {
                if buckets.len() == MAX_BINS_PER_GROUP {
                    return None;
                }
                buckets.push(bucket);
                rows.push(0);
                buckets.len() - 1
            };
            rows[idx] += u32::try_from(end - first).ok()?;
            runs.push((first..end, idx));
            first = end;
        }
        let bins = buckets.len();
        let weights = if bins == 1 {
            Weights::All
        } else if let Some((map, n)) = classes {
            if map.len() != physical as usize || bins.checked_mul(n)? > MAX_CLASS_CELLS {
                return None;
            }
            let mut data = vec![0u32; bins * n];
            for (range, i) in runs {
                for &c in &map[range] {
                    let k = (c as usize).checked_mul(bins)?.checked_add(i)?;
                    *data.get_mut(k)? += 1;
                }
            }
            Weights::Classes(data)
        } else {
            let mut ids = Vec::with_capacity(physical as usize);
            for (range, i) in runs {
                ids.resize(range.end, i as u8);
            }
            Weights::Physical(ids)
        };
        let counts = if bins > 1 {
            vec![vec![0; terms]; bins]
        } else {
            Vec::new()
        };
        Some(Self {
            field: time.field,
            width: time.width,
            buckets,
            rows,
            weights,
            counts,
        })
    }
    pub(super) fn uniform(&self) -> bool {
        matches!(self.weights, Weights::All)
    }
    pub(super) fn mark(&mut self, doc: usize, term: usize) {
        match &self.weights {
            Weights::All => (),
            Weights::Physical(bins) => self.counts[usize::from(bins[doc])][term] += 1,
            Weights::Classes(v) => {
                let n = self.buckets.len();
                for (bin, &weight) in v[doc * n..(doc + 1) * n].iter().enumerate() {
                    self.counts[bin][term] += weight;
                }
            }
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct Summary {
    field: i32,
    width: i64,
    rows: u64,
    bins: BTreeMap<i64, (u64, Vec<u64>)>,
}
impl Summary {
    pub(super) fn merge(
        &mut self,
        group: Group,
        previous: Option<&[u64]>,
        totals: &[u64],
    ) -> Option<()> {
        if self.rows == 0 {
            self.field = group.field;
            self.width = group.width;
        }
        if self.field != group.field || self.width != group.width {
            return None;
        }
        let single = group.uniform();
        for (i, (bucket, rows)) in group.buckets.into_iter().zip(group.rows).enumerate() {
            if !self.bins.contains_key(&bucket)
                && self.bins.len().checked_add(1)?.checked_mul(totals.len())? > MAX_FILE_CELLS
            {
                return None;
            }
            let (n, values) = self
                .bins
                .entry(bucket)
                .or_insert_with(|| (0, vec![0; totals.len()]));
            *n += u64::from(rows);
            self.rows += u64::from(rows);
            if single {
                let prior = previous?;
                for (j, v) in values.iter_mut().enumerate() {
                    *v += totals[j].checked_sub(prior[j])?;
                }
            } else {
                for (v, c) in values.iter_mut().zip(&group.counts[i]) {
                    *v += u64::from(*c);
                }
            }
        }
        Some(())
    }
    pub(super) fn encode(&self, word: i32, rows: u64, sequences: &[String]) -> Option<String> {
        if self.rows != rows || rows == 0 {
            return None;
        }
        let hash = crc32fast::hash(&serde_json::to_vec(sequences).ok()?);
        let raw = serde_json::to_vec(&(word, hash, self)).ok()?;
        if raw.len() > MAX_RAW {
            return None;
        }
        let z = zstd::bulk::compress(&raw, 1).ok()?;
        if z.len() > MAX_ENCODED {
            return None;
        }
        Some(format!(
            "{:08x}.{}",
            crc32fast::hash(&raw),
            base64::engine::general_purpose::STANDARD.encode(z)
        ))
    }
}
pub(super) fn counts(
    property: &str,
    word: i32,
    rows: u64,
    sequences: &[String],
    term: usize,
    total: u64,
    (time, width, origin): (i32, i64, i64),
) -> Option<BTreeMap<i64, u64>> {
    if property.len() > 2 * MAX_ENCODED || width <= 0 {
        return None;
    }
    let (crc, s) = property.split_once('.')?;
    let z = base64::engine::general_purpose::STANDARD.decode(s).ok()?;
    let raw = zstd::bulk::decompress(&z, MAX_RAW).ok()?;
    if crc32fast::hash(&raw) != u32::from_str_radix(crc, 16).ok()? {
        return None;
    }
    let (source, hash, c): (i32, u32, Summary) = serde_json::from_slice(&raw).ok()?;
    if source != word
        || c.field != time
        || c.rows != rows
        || c.width <= 0
        || width % c.width != 0
        || origin.rem_euclid(c.width) != 0
        || hash != crc32fast::hash(&serde_json::to_vec(sequences).ok()?)
        || c.bins.len().checked_mul(sequences.len())? > MAX_FILE_CELLS
    {
        return None;
    }
    let mut result = BTreeMap::<i64, u64>::new();
    let (mut physical, mut matched) = (0u64, 0u64);
    for (b, (n, counts)) in c.bins {
        if n == 0
            || b.rem_euclid(c.width) != 0
            || counts.len() != sequences.len()
            || counts[term] > n
        {
            return None;
        }
        physical = physical.checked_add(n)?;
        matched = matched.checked_add(counts[term])?;
        if counts[term] > 0 {
            let o = i128::from(origin);
            let w = i128::from(width);
            let bucket = i64::try_from((i128::from(b) - o).div_euclid(w) * w + o).ok()?;
            let entry = result.entry(bucket).or_default();
            *entry = entry.checked_add(counts[term])?;
        }
    }
    (physical == rows && matched == total).then_some(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn weighted_classes_cover_both_sides_of_a_time_boundary() {
        let times = Projection {
            field: 2,
            width: 60,
            ends: vec![(-60, 3), (0, 7)],
        };
        let mut group = Group::new(times, Some((&[1, 0, 1, 0, 0, 1, 1], 2)), 7, 2).unwrap();
        group.mark(1, 0);
        group.mark(0, 1);
        let mut summary = Summary::default();
        summary.merge(group, None, &[4, 3]).unwrap();
        let names = vec!["x y".to_string(), "a b".to_string()];
        let encoded = summary.encode(8, 7, &names).unwrap();
        assert_eq!(
            counts(&encoded, 8, 7, &names, 0, 4, (2, 60, 0)),
            Some(BTreeMap::from([(-60, 2), (0, 2)]))
        );
        assert_eq!(
            counts(&encoded, 8, 7, &names, 1, 3, (2, 120, 0)),
            Some(BTreeMap::from([(-120, 1), (0, 2)]))
        );
        assert!(counts(&encoded, 8, 7, &names, 1, 3, (2, 90, 0)).is_none());
        assert!(counts(&encoded, 8, 7, &names, 1, 3, (4, 60, 0)).is_none());
        assert!(counts(&encoded, 8, 7, &names, 0, 3, (2, 60, 0)).is_none());
        let single = Group::new(
            Projection {
                field: 2,
                width: 60,
                ends: vec![(60, 2)],
            },
            None,
            2,
            2,
        )
        .unwrap();
        summary.merge(single, Some(&[4, 3]), &[5, 5]).unwrap();
        let encoded = summary.encode(8, 9, &names).unwrap();
        assert_eq!(
            counts(&encoded, 8, 9, &names, 0, 5, (2, 60, 0)),
            Some(BTreeMap::from([(-60, 2), (0, 2), (60, 1)]))
        );
    }
    #[test]
    fn physical_documents_can_revisit_a_bucket() {
        let mut g = Group::new(
            Projection {
                field: 1,
                width: 10,
                ends: vec![(10, 2), (0, 4), (10, 5)],
            },
            None,
            5,
            1,
        )
        .unwrap();
        for r in [0, 1, 3, 4] {
            g.mark(r, 0)
        }
        let mut s = Summary::default();
        s.merge(g, None, &[4]).unwrap();
        let names = vec!["a b".into()];
        let p = s.encode(2, 5, &names).unwrap();
        assert_eq!(
            counts(&p, 2, 5, &names, 0, 4, (1, 10, 0)),
            Some(BTreeMap::from([(0, 1), (10, 3)]))
        );
        assert!(Group::new(
            Projection {
                field: 1,
                width: 10,
                ends: vec![(0, 4)]
            },
            None,
            5,
            1
        )
        .is_none());
    }
}
