//! Exact counts over the joint values of bounded string dimensions and common word masks.
use super::{FrequencySummary, MaskPredicate};
use crate::positions::Predicate;
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

pub const PROPERTY: &str = "siglake.word-facets.v1";
const MAX_FIELDS: usize = 4;
const MAX_VALUES: usize = 128;
const MAX_ENTRIES: usize = 4096;
const MAX_BYTES: usize = 128 * 1024;
const MAX_ROWS: usize = 1_048_576;

#[derive(Clone, Debug)]
struct Dimension {
    field: i32,
    found: HashMap<String, u8>,
    values: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct Builder {
    dimensions: Vec<Dimension>,
    time: Option<(i32, i64)>,
    pending_time: usize,
    physical: Vec<u32>,
    counts: HashMap<(u64, u32), u64>,
    upper: Option<HashMap<(u64, u64, u32), u64>>,
    upper_terms: usize,
}

fn retained_mask(bits: usize) -> u64 {
    u64::MAX.checked_shr((64 - bits) as u32).unwrap_or(0)
}

fn project_upper(counts: &mut HashMap<(u64, u64, u32), u64>, bits: usize) {
    let mask = retained_mask(bits);
    let mut reduced = HashMap::with_capacity(counts.len());
    for ((low, high, code), n) in counts.drain() {
        *reduced.entry((low, high & mask, code)).or_default() += n;
    }
    *counts = reduced;
}

impl Builder {
    pub fn new(fields: &[i32]) -> Option<Self> {
        if fields.is_empty()
            || fields.len() > MAX_FIELDS
            || fields.iter().any(|id| *id <= 0)
            || fields.iter().collect::<HashSet<_>>().len() != fields.len()
        {
            return None;
        }
        Some(Self {
            dimensions: fields
                .iter()
                .map(|id| Dimension {
                    field: *id,
                    found: HashMap::new(),
                    values: vec![],
                })
                .collect(),
            time: None,
            pending_time: 0,
            physical: vec![],
            counts: HashMap::new(),
            upper_terms: 64,
            upper: std::env::var("SIGLAKE_WIDE_FACET_MASKS")
                .is_ok_and(|v| v == "1")
                .then(HashMap::new),
        })
    }

    /// Configure the final dimension as an epoch-aligned, fixed-width time bucket.
    pub fn time_dimension(&mut self, field: i32, width: i64) -> Option<()> {
        if width <= 0
            || self.dimensions.last()?.field != field
            || !self.counts.is_empty()
            || self.upper.as_ref().is_some_and(|m| !m.is_empty())
            || !self.physical.is_empty()
        {
            return None;
        }
        self.time = Some((field, width));
        Some(())
    }

    /// Append one Arrow slice, retaining only its packed dimension codes.
    /// Null has code zero, distinct from the code of an empty string.
    pub fn append<'a, I: Iterator<Item = Option<&'a str>>>(
        &mut self,
        rows: usize,
        columns: impl IntoIterator<Item = I>,
    ) -> Option<()> {
        if self.pending_time != 0 {
            return None;
        }
        let start = self.physical.len();
        let end = start.checked_add(rows)?;
        if end > MAX_ROWS {
            return None;
        }
        self.physical.resize(end, 0);
        let mut count = 0;
        for (di, mut values) in columns.into_iter().enumerate() {
            let dim = self.dimensions.get_mut(di)?;
            for packed in &mut self.physical[start..] {
                let Some(value) = values.next()? else {
                    continue;
                };
                let code = if let Some(&id) = dim.found.get(value) {
                    id
                } else {
                    if dim.values.len() >= MAX_VALUES || value.len() > 256 {
                        return None;
                    }
                    let id = (dim.values.len() + 1) as u8;
                    dim.found.insert(value.to_owned(), id);
                    dim.values.push(value.to_owned());
                    id
                };
                *packed |= u32::from(code) << (di * 8);
            }
            if values.next().is_some() {
                return None;
            }
            count += 1;
        }
        if self.time.is_some() {
            self.pending_time = rows;
        }
        (count + usize::from(self.time.is_some()) == self.dimensions.len()).then_some(())
    }
    /// Consume precisely the timestamp slice corresponding to the string columns
    /// most recently supplied. Ordinary monotonic runs reuse the last bucket code.
    pub fn append_time(
        &mut self,
        rows: usize,
        ns_per_unit: i64,
        mut values: impl Iterator<Item = Option<i64>>,
    ) -> Option<()> {
        let (_, width) = self.time?;
        if rows != self.pending_time || ns_per_unit <= 0 {
            return None;
        }
        let shift = (self.dimensions.len() - 1) * 8;
        let dimension = self.dimensions.last_mut()?;
        let start = self.physical.len().checked_sub(rows)?;
        let mut previous = None;
        for code in &mut self.physical[start..] {
            let Some(raw) = values.next()? else { continue };
            let ns = raw.checked_mul(ns_per_unit)?;
            let bucket = ns.div_euclid(width).checked_mul(width)?;
            let id = match previous {
                Some((value, id)) if value == bucket => id,
                _ => {
                    let value = bucket.to_string();
                    let id = if let Some(&id) = dimension.found.get(&value) {
                        id
                    } else {
                        if dimension.values.len() >= MAX_VALUES {
                            return None;
                        }
                        let id = (dimension.values.len() + 1) as u8;
                        dimension.values.push(value.clone());
                        dimension.found.insert(value, id);
                        id
                    };
                    previous = Some((bucket, id));
                    id
                }
            };
            *code |= u32::from(id) << shift;
        }
        if values.next().is_some() {
            return None;
        }
        self.pending_time = 0;
        Some(())
    }
    pub(super) fn extra_words(&self) -> usize {
        if self.upper.is_some() {
            self.upper_terms
        } else {
            0
        }
    }
    pub(crate) fn time_runs(&self, rows: u32) -> Option<crate::positions::phrase_time::Projection> {
        let (field, width) = self.time?;
        if self.pending_time != 0 || self.physical.len() != rows as usize {
            return None;
        }
        let dimension = self.dimensions.last()?;
        let shift = (self.dimensions.len() - 1) * 8;
        let mut ends = Vec::<(i64, usize)>::new();
        let mut last = 0;
        for (i, &values) in self.physical.iter().enumerate() {
            let code = ((values >> shift) & 255) as usize;
            if code == 0 {
                return None;
            }
            if code != last {
                if ends.len() >= 32 {
                    return None;
                }
                let bucket = dimension.values.get(code - 1)?.parse().ok()?;
                if let Some(previous) = ends.last_mut() {
                    previous.1 = i;
                }
                ends.push((bucket, rows as usize));
                last = code;
            }
        }
        Some(crate::positions::phrase_time::Projection { field, width, ends })
    }
    pub(super) fn add_masks(
        &mut self,
        rows: u32,
        masks: &[u64],
        upper_masks: Option<&[u64]>,
        classes: Option<&[u32]>,
    ) -> Option<()> {
        if self.pending_time != 0
            || self.physical.len() != rows as usize
            || classes.is_some_and(|c| c.len() != self.physical.len())
            || (classes.is_none() && masks.len() != self.physical.len())
            || upper_masks.is_some_and(|m| m.len() != masks.len())
        {
            return None;
        }
        let mut physical = self.physical.drain(..).enumerate();
        if let Some(upper) = self.upper.as_mut() {
            if let Some(hi) = upper_masks {
                let mut retain = retained_mask(self.upper_terms);
                for (i, packed) in physical.by_ref() {
                    let idx = classes.map_or(i, |c| c[i] as usize);
                    *upper
                        .entry((*masks.get(idx)?, hi[idx] & retain, packed))
                        .or_default() += 1;
                    while upper.len() > MAX_ENTRIES && self.upper_terms > 0 {
                        self.upper_terms /= 2;
                        retain = retained_mask(self.upper_terms);
                        project_upper(upper, self.upper_terms);
                    }
                    if self.upper_terms == 0 {
                        break;
                    }
                }
                if self.upper_terms > 0 {
                    return Some(());
                }
            }
            // Retain the original projection if the extended cross product fills.
            for ((lo, _, packed), n) in self.upper.take()? {
                *self.counts.entry((lo, packed)).or_default() += n;
            }
        }
        for (i, packed) in physical {
            let idx = classes.map_or(i, |c| c[i] as usize);
            *self.counts.entry((*masks.get(idx)?, packed)).or_default() += 1;
            if self.counts.len() > MAX_ENTRIES {
                return None;
            }
        }
        (self.counts.len() <= MAX_ENTRIES).then_some(())
    }

    pub(super) fn encode(&self, field: i32, total: u64, terms: &[String]) -> Option<String> {
        if !self.physical.is_empty() {
            return None;
        }
        let mut summary = Summary {
            field,
            time: self.time,
            rows: total,
            terms: terms.iter().take(64).cloned().collect(),
            extra_terms: Vec::new(),
            upper_masks: Vec::new(),
            dimensions: self
                .dimensions
                .iter()
                .map(|d| (d.field, d.values.clone()))
                .collect(),
            counts: Vec::new(),
        };
        if let Some(upper) = &self.upper {
            let mut sparse = upper.clone();
            let mut bits = self.upper_terms;
            loop {
                let mut entries: Vec<_> = sparse.iter().collect();
                entries.sort_unstable_by_key(|(k, _)| **k);
                summary.counts.clear();
                summary.upper_masks.clear();
                summary.extra_terms = terms.iter().skip(64).take(bits).cloned().collect();
                for (&(lo, hi, code), &n) in entries {
                    summary.counts.push((lo, code, n));
                    if bits > 0 {
                        summary.upper_masks.push(hi);
                    }
                }
                if let Some(encoded) = summary.encode() {
                    return Some(encoded);
                }
                if bits == 0 {
                    return None;
                }
                bits /= 2;
                project_upper(&mut sparse, bits);
            }
        } else {
            summary
                .counts
                .extend(self.counts.iter().map(|(&(m, code), &n)| (m, code, n)));
            summary.counts.sort_unstable();
        }
        summary.encode()
    }
}

#[derive(Serialize, Deserialize)]
struct Summary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    time: Option<(i32, i64)>,
    field: i32,
    rows: u64,
    terms: Vec<String>,
    // Older readers can continue to aggregate the low word masks in every cell.
    // Extended masks use the same cell order and are bound to this term suffix.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    extra_terms: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    upper_masks: Vec<u64>,
    dimensions: Vec<(i32, Vec<String>)>,
    counts: Vec<(u64, u32, u64)>,
}

impl Summary {
    fn encode(&self) -> Option<String> {
        if self.counts.len() > MAX_ENTRIES
            || self
                .counts
                .iter()
                .try_fold(0u64, |v, (_, _, n)| v.checked_add(*n))?
                != self.rows
        {
            return None;
        }
        let raw = serde_json::to_vec(self).ok()?;
        if raw.len() > MAX_BYTES {
            return None;
        }
        let data = zstd::bulk::compress(&raw, 1).ok()?;
        Some(format!(
            "{:08x}.{}",
            crc32fast::hash(&raw),
            base64::engine::general_purpose::STANDARD.encode(data)
        ))
    }
}
fn combine_mask(lo: u64, upper: &[u64], i: usize) -> u128 {
    u128::from(lo) | (u128::from(upper.get(i).copied().unwrap_or(0)) << 64)
}

/// Resolve the actual group key values, coalescing duplicate tuples when only some
/// dimensions were requested. A partial or differently bound summary declines.
pub fn group_counts(
    data: &str,
    words: &str,
    field: i32,
    rows: u64,
    predicate: &Predicate,
    groups: &[i32],
    equals: &[(i32, Vec<String>)],
) -> Option<BTreeMap<Vec<Option<String>>, u64>> {
    evaluate((data, words), field, rows, predicate, groups, equals, None)
}

#[expect(clippy::too_many_arguments, reason = "Preserve the public query API.")]
pub fn time_counts(
    data: &str,
    words: &str,
    field: i32,
    rows: u64,
    predicate: &Predicate,
    time_id: i32,
    width: i64,
    origin: i64,
) -> Option<BTreeMap<i64, u64>> {
    let values = evaluate(
        (data, words),
        field,
        rows,
        predicate,
        &[time_id],
        &[],
        Some((time_id, width, origin)),
    )?;
    let mut counts = BTreeMap::<i64, u64>::new();
    for (keys, n) in values {
        let [Some(key)] = keys.as_slice() else {
            return None;
        };
        let ns = key.parse::<i64>().ok()?;
        let (o, w) = (i128::from(origin), i128::from(width));
        let bucket = i64::try_from((i128::from(ns) - o).div_euclid(w) * w + o).ok()?;
        let c = counts.entry(bucket).or_default();
        *c = c.checked_add(n)?;
    }
    Some(counts)
}

fn evaluate(
    (data, words): (&str, &str),
    field: i32,
    rows: u64,
    predicate: &Predicate,
    groups: &[i32],
    equals: &[(i32, Vec<String>)],
    time: Option<(i32, i64, i64)>,
) -> Option<BTreeMap<Vec<Option<String>>, u64>> {
    if data.len() > 2 * MAX_BYTES {
        return None;
    }
    let (crc, bytes) = data.split_once('.')?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(bytes)
        .ok()?;
    let raw = zstd::bulk::decompress(&bytes, MAX_BYTES).ok()?;
    if crc32fast::hash(&raw) != u32::from_str_radix(crc, 16).ok()? {
        return None;
    }
    let summary: Summary = serde_json::from_slice(&raw).ok()?;
    if let Some((id, width, origin)) = time {
        let (stored, grain) = summary.time?;
        if stored != id
            || grain <= 0
            || width <= 0
            || width % grain != 0
            || origin.rem_euclid(grain) != 0
        {
            return None;
        }
    } else if summary
        .time
        .is_some_and(|(id, _)| groups.contains(&id) || equals.iter().any(|(f, _)| *f == id))
    {
        return None;
    }
    let bytes = super::payload(words)?;
    let frequent = super::decode_bound(&bytes, field, rows)?;
    if summary.field != field
        || summary.rows != rows
        || summary.dimensions.len() > MAX_FIELDS
        || summary.dimensions.is_empty()
        || summary.counts.len() > MAX_ENTRIES
        || !summary.terms.iter().eq(frequent.terms.iter().take(64))
        || summary.extra_terms.len() > 64
        || summary.extra_terms.is_empty() != summary.upper_masks.is_empty()
        || (!summary.extra_terms.is_empty()
            && (summary.upper_masks.len() != summary.counts.len()
                || !summary.extra_terms.iter().eq(frequent
                    .terms
                    .iter()
                    .skip(64)
                    .take(summary.extra_terms.len()))))
    {
        return None;
    }
    let ids: HashSet<_> = summary.dimensions.iter().map(|d| d.0).collect();
    if ids.len() != summary.dimensions.len()
        || summary.dimensions.iter().any(|(id, d)| {
            *id <= 0 || d.len() > MAX_VALUES || d.iter().collect::<HashSet<_>>().len() != d.len()
        })
    {
        return None;
    }
    let locate = |field: &i32| summary.dimensions.iter().position(|(id, _)| id == field);
    let projected = groups.iter().map(locate).collect::<Option<Vec<_>>>()?;
    let checks = equals
        .iter()
        .map(|(field, vals)| Some((locate(field)?, vals)))
        .collect::<Option<Vec<_>>>()?;
    let compiled = compile(&frequent, predicate, &summary)?;
    let mut total = 0u64;
    let mut out = BTreeMap::<Vec<Option<String>>, u64>::new();
    for (i, (low, packed, n)) in summary.counts.into_iter().enumerate() {
        let mask = combine_mask(low, &summary.upper_masks, i);
        if n == 0
            || summary.dimensions.len() < MAX_FIELDS
                && packed >> (summary.dimensions.len() * 8) != 0
        {
            return None;
        }
        let codes = [
            (packed & 255) as usize,
            ((packed >> 8) & 255) as usize,
            ((packed >> 16) & 255) as usize,
            (packed >> 24) as usize,
        ];
        if summary
            .dimensions
            .iter()
            .zip(codes)
            .any(|((_, d), code)| code > d.len())
        {
            return None;
        }
        total = total.checked_add(n)?;
        let value = |i: usize| codes[i].checked_sub(1).map(|j| &summary.dimensions[i].1[j]);
        if compiled.matches_words(mask)
            && checks
                .iter()
                .all(|(i, values)| value(*i).is_some_and(|s| values.contains(s)))
        {
            let key = projected.iter().map(|&i| value(i).cloned()).collect();
            let v = out.entry(key).or_default();
            *v = v.checked_add(n)?;
        }
    }
    (total == rows).then_some(out)
}

fn compile(
    summary: &FrequencySummary<&serde_json::value::RawValue>,
    predicate: &Predicate,
    facets: &Summary,
) -> Option<MaskPredicate> {
    let words = &summary.terms[..facets.terms.len() + facets.extra_terms.len()];
    if let Predicate::Prefix(terms) = predicate {
        let [prefix] = terms.as_slice() else {
            return None;
        };
        let expected = super::lexical::lookup(summary.prefixes?, prefix)?;
        let bitmask = words
            .iter()
            .enumerate()
            .filter(|(_, s)| s.starts_with(prefix))
            .fold(0, |m, (i, _)| m | (1u128 << i));
        // The stored word-prefix cardinality includes every matching word. Exact
        // equality proves that the retained subset covers its complete row union.
        let covered = facets
            .counts
            .iter()
            .enumerate()
            .filter(|(i, (lo, _, _))| combine_mask(*lo, &facets.upper_masks, *i) & bitmask != 0)
            .try_fold(0u64, |n, (_, (_, _, rows))| n.checked_add(*rows))?;
        if covered != expected {
            return None;
        }
        return Some(MaskPredicate::Any(bitmask));
    }
    MaskPredicate::prepare_words(words, predicate)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frequent::FrequencyBuilder;

    #[test]
    fn joint_masks_intersect_both_word_ranges_and_keep_legacy_answers() {
        let mut builder = FrequencyBuilder::default();
        let mut facet = Builder::new(&[11]).unwrap();
        facet.upper = Some(HashMap::new());
        facet
            .append(4, [[Some("v"), Some("v"), Some("v"), None].into_iter()])
            .unwrap();
        builder.facets = Some(facet);
        let vocabulary: Vec<_> = (0..128).map(|i| format!("word{i:03}")).collect();
        builder.add(
            4,
            vocabulary.iter().map(|v| (v.as_str(), 1)),
            false,
            |term, mark| {
                let i = term.strip_prefix("word")?.parse::<usize>().ok()?;
                let rows: &[usize] = match i {
                    0 => &[1, 2],
                    66 => &[0, 2, 3],
                    _ => &[],
                };
                if let Some((masks, bit)) = mark {
                    for &r in rows {
                        masks[r] |= bit;
                    }
                }
                Some((rows.len() as u32, 1))
            },
        );
        let data = builder.facet_property(4).unwrap();
        let words = builder.finish(4).unwrap();
        let q = |p: &str| {
            group_counts(
                &data,
                &words,
                4,
                4,
                &Predicate::All(p.split_whitespace().map(str::to_owned).collect()),
                &[11],
                &[],
            )
        };
        assert_eq!(
            q("word000 word066"),
            Some(BTreeMap::from([(vec![Some("v".into())], 1)]))
        );
        assert_eq!(q("word066").unwrap().values().sum::<u64>(), 3);
        assert_eq!(q("word000").unwrap().values().sum::<u64>(), 2);
        let mut reduced = Builder::new(&[11]).unwrap();
        reduced.upper = Some(HashMap::new());
        let n = MAX_ENTRIES + 1;
        reduced
            .append(n, [std::iter::repeat_n(Some("v"), n)])
            .unwrap();
        let hi: Vec<_> = (0..n as u64).collect();
        reduced
            .add_masks(n as u32, &vec![1; n], Some(&hi), None)
            .unwrap();
        assert!(reduced.upper_terms < 64);
        assert_eq!(
            reduced.upper.as_ref().unwrap().values().sum::<u64>(),
            n as u64
        );
    }

    #[test]
    fn bounded_facets_survive_scalar_mask_overflow_and_validate_prefixes() {
        let mut f = FrequencyBuilder {
            facets: Builder::new(&[4]),
            ..FrequencyBuilder::default()
        };
        let words: Vec<_> = (0..10).map(|i| format!("word{i}")).collect();
        for rows in [1024u32, 8] {
            f.facets
                .as_mut()
                .unwrap()
                .append(
                    rows as usize,
                    [std::iter::repeat_n(Some("v"), rows as usize)],
                )
                .unwrap();
            f.add(
                rows,
                words.iter().map(|w| (w.as_str(), 512)),
                false,
                |term, mark| {
                    let bit = 1 << term.strip_prefix("word")?.parse::<usize>().ok()?;
                    let (masks, mask) = mark?;
                    let mut count = 0;
                    for (row, slot) in masks.iter_mut().enumerate() {
                        if row & bit != 0 {
                            *slot |= mask;
                            count += 1;
                        }
                    }
                    Some((count, 1))
                },
            );
            assert!(f.masks.is_none());
        }
        f.prefix_counts = Some(BTreeMap::from([
            ("word".to_owned(), 1030),
            ("wor".to_owned(), 1031),
        ]));
        let data = f.facet_property(8).unwrap();
        let words = f.finish(8).unwrap();
        let query = |p| group_counts(&data, &words, 8, 1032, &p, &[4], &[]);
        assert_eq!(
            query(Predicate::All(vec!["word0".into()]))
                .unwrap()
                .values()
                .sum::<u64>(),
            516
        );
        assert_eq!(
            query(Predicate::Prefix(vec!["word".into()]))
                .unwrap()
                .values()
                .sum::<u64>(),
            1030
        );
        assert!(query(Predicate::Prefix(vec!["wor".into()])).is_none());
    }

    #[test]
    fn grouped_masks_keep_null_empty_and_changed_classes_distinct() {
        let words = |s: &str| Predicate::All(vec![s.into()]);
        let mut freq = FrequencyBuilder::default();
        let mut facet = Builder::new(&[12, 13]).unwrap();
        let left = [None, Some(""), Some("a"), Some("a")];
        let right = [Some("x"), Some("x"), Some("y"), Some("x")];
        facet
            .append(4, [left.into_iter(), right.into_iter()])
            .unwrap();
        freq.facets = Some(facet);
        freq.add_weighted(
            4,
            Some(&[3, 1]),
            Some(&[0, 0, 1, 0]),
            [("alpha", 3), ("beta", 1)].into_iter(),
            true,
            |term, mark| {
                let row = usize::from(term == "beta");
                if let Some((m, bit)) = mark {
                    m[row] |= bit
                }
                Some((if row == 1 { 1 } else { 3 }, 1))
            },
        );
        freq.prefix_counts = Some(BTreeMap::from([("al".into(), 3), ("b".into(), 2)]));
        let data = freq.facet_property(17).unwrap();
        let names = freq.finish(17).unwrap();
        let all = group_counts(&data, &names, 17, 4, &words("alpha"), &[12], &[]).unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[&vec![None]], 1);
        assert_eq!(all[&vec![Some("".into())]], 1);
        let chosen = group_counts(
            &data,
            &names,
            17,
            4,
            &Predicate::Prefix(vec!["al".into()]),
            &[13],
            &[(12, vec!["a".into()])],
        )
        .unwrap();
        assert_eq!(chosen, BTreeMap::from([(vec![Some("x".into())], 1)]));
        assert!(group_counts(
            &data,
            &names,
            17,
            4,
            &Predicate::Prefix(vec!["b".into()]),
            &[12],
            &[]
        )
        .is_none());
        assert!(group_counts(&data, &names, 16, 4, &words("alpha"), &[12], &[]).is_none());
        assert!(group_counts(&data, &names, 17, 5, &words("alpha"), &[12], &[]).is_none());
        assert!(group_counts(&data, &names, 17, 4, &words("untracked"), &[12], &[]).is_none());
        assert!(group_counts(&data, &names, 17, 4, &words("alpha"), &[99], &[]).is_none());
        assert!(group_counts(&data[1..], &names, 17, 4, &words("alpha"), &[12], &[]).is_none());
    }
    #[test]
    fn time_facet_requires_complete_aligned_buckets_and_exact_coverage() {
        let mut freq = FrequencyBuilder::default();
        let mut facet = Builder::new(&[12, 19]).unwrap();
        facet.time_dimension(19, 60).unwrap();
        facet.append(4, [[Some("x"); 4].into_iter()]).unwrap();
        facet
            .append_time(4, 1, [Some(-1), Some(0), Some(99), Some(127)].into_iter())
            .unwrap();
        freq.facets = Some(facet);
        freq.add_weighted(4, None, None, [("term", 4)].into_iter(), true, |_, mark| {
            if let Some((m, bit)) = mark {
                for v in m {
                    *v |= bit
                }
            }
            Some((4, 1))
        });
        let data = freq.facet_property(17).unwrap();
        let words = freq.finish(17).unwrap();
        let p = Predicate::All(vec!["term".into()]);
        assert_eq!(
            time_counts(&data, &words, 17, 4, &p, 19, 120, 0).unwrap(),
            BTreeMap::from([(-120, 1), (0, 2), (120, 1)])
        );
        assert!(time_counts(&data, &words, 17, 4, &p, 12, 120, 0).is_none());
        assert!(time_counts(&data, &words, 17, 4, &p, 19, 30, 0).is_none());
        assert!(time_counts(&data, &words, 17, 4, &p, 19, 120, 10).is_none());
        assert!(group_counts(&data, &words, 17, 4, &p, &[19], &[]).is_none());
        let mut incomplete = Builder::new(&[19]).unwrap();
        incomplete.time_dimension(19, 60).unwrap();
        incomplete
            .append(1, Vec::<std::iter::Empty<Option<&str>>>::new())
            .unwrap();
        assert!(incomplete.add_masks(1, &[0], None, None).is_none());
    }

    #[test]
    fn physical_time_runs_require_complete_non_null_bounded_values() {
        let make = |timestamps: &[Option<i64>]| {
            let mut facet = Builder::new(&[19]).unwrap();
            facet.time_dimension(19, 60).unwrap();
            let rows = timestamps.len();
            facet
                .append(rows, Vec::<std::iter::Empty<Option<&str>>>::new())
                .unwrap();
            assert!(facet.time_runs(rows as u32).is_none());
            facet
                .append_time(rows, 1, timestamps.iter().copied())
                .unwrap();
            facet
        };
        let facet = make(&[Some(-1), Some(-30), Some(4), Some(1), Some(-24)]);
        let runs = facet.time_runs(5).unwrap();
        assert_eq!((runs.field, runs.width), (19, 60));
        assert_eq!(runs.ends, [(-60, 2), (0, 4), (-60, 5)]);
        assert!(facet.time_runs(4).is_none());
        assert!(make(&[Some(0), None]).time_runs(2).is_none());
        let scattered: Vec<_> = (0..33).map(|i| Some(60 * (i % 2))).collect();
        assert!(make(&scattered).time_runs(33).is_none());
    }

    #[test]
    fn incomplete_or_over_capacity_dimension_streams_decline() {
        assert!(Builder::new(&[1, 1]).is_none());
        let mut facet = Builder::new(&[1]).unwrap();
        assert!(facet.append(2, [["x"].into_iter().map(Some)]).is_none());
        let mut facet = Builder::new(&[1]).unwrap();
        let vals: Vec<_> = (0..=MAX_VALUES).map(|i| i.to_string()).collect();
        assert!(facet
            .append(vals.len(), [vals.iter().map(|v| Some(v.as_str()))])
            .is_none());
    }
}
