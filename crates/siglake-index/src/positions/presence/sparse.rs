//! Exact sparse row memberships supplement a file's initial word dictionary.
use super::{seed_mask, Bits, Occurrences, Summary, MAX_COMBINATIONS, MAX_WORDS};
use base64::Engine;
use std::collections::HashMap;

pub const PROPERTY: &str = "siglake.sparse-word-presence.v1";
pub const STATS_PROPERTY: &str = "siglake.sparse-word-statistics.v1";
const MAX_CLASSES: usize = 16 * 1024 * 1024;
const MAX_CANDIDATES: usize = 16_384;
const MAX_OCCUPIED: usize = 1024 * 1024;
const MAX_TERM_CLASSES: usize = 2048;
const MAX_STATS: usize = 2048;

pub fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_SPARSE_WORDS").is_ok_and(|v| v == "1"))
}

#[derive(Clone, Default, Debug)]
struct Candidate {
    visits: Vec<(u32, u32)>,
    neighbors: [u64; 8],
    df: u64,
    max_tf: u32,
    omitted: bool,
}

#[derive(Clone, Default, Debug)]
pub(super) struct Census {
    collect_context: bool,
    masks: Vec<Bits>,
    ids: HashMap<Bits, u16>,
    classes: Vec<u16>,
    candidates: HashMap<String, Candidate>,
    occupied: usize,
}

fn eligible(word: &str) -> bool {
    word.len() <= 64 && word.chars().nth(5).is_some() && word.chars().all(char::is_alphabetic)
}

fn sketch_bits(word: &str) -> [(usize, u64); 2] {
    let h = crc32fast::hash(word.as_bytes());
    [h & 511, (h >> 16) & 511].map(|bit| ((bit / 64) as usize, 1u64 << (bit % 64)))
}

#[derive(Clone, Debug)]
pub struct SparseTermBounds {
    pub documents: u64,
    pub max_tf: u32,
    seed: std::sync::Arc<Vec<String>>,
    possible_seed: Vec<u16>,
    neighbors: [u64; 8],
}

impl SparseTermBounds {
    /// False proves disjointness over all physical rows of this term.
    /// For an untracked class of spelling or a sketch collision, return true.
    pub fn may_cooccur(&self, word: &str) -> bool {
        let normalized = siglake_bloom::full_text::fold(word);
        let folded_word = normalized.as_ref();
        match self.seed.binary_search_by(|s| s.as_str().cmp(folded_word)) {
            Ok(index) => self.possible_seed.binary_search(&(index as u16)).is_ok(),
            Err(_) => {
                !eligible(folded_word)
                    || sketch_bits(folded_word)
                        .into_iter()
                        .all(|(lane, mask)| self.neighbors[lane] & mask != 0)
            }
        }
    }
}

impl Census {
    pub(super) fn new(collect_context: bool) -> Self {
        Self {
            collect_context,
            ..Self::default()
        }
    }

    pub(super) fn add_masks(&mut self, masks: &[Bits], seed: usize) -> Option<()> {
        if self.classes.len().checked_add(masks.len())? > MAX_CLASSES {
            return None;
        }
        for &bits in masks {
            let key = seed_mask(bits, seed);
            let id = if let Some(id) = self.ids.get(&key) {
                *id
            } else {
                if self.masks.len() >= MAX_COMBINATIONS {
                    return None;
                }
                let id = self.masks.len() as u16;
                self.masks.push(key);
                self.ids.insert(key, id);
                id
            };
            self.classes.push(id);
        }
        Some(())
    }

    pub(super) fn add_terms(
        &mut self,
        terms: &HashMap<String, Occurrences>,
        rows: u32,
        weights: Option<&[u32]>,
        seed: &[String],
    ) {
        // The exact seed membership stays separate. Only words outside it
        // contribute to the compact conservative sketch.
        let contexts = (self.collect_context && rows <= 262_144).then(|| {
            let mut sketches = vec![[0; 8]; rows as usize];
            for (word, data) in terms {
                if !eligible(word) || seed.binary_search(word).is_ok() {
                    continue;
                }
                let bits = sketch_bits(word);
                let mut last = None;
                for &(row, _) in &data.points {
                    if last != Some(row) {
                        for (slot, bit) in bits {
                            sketches[row as usize][slot] |= bit;
                        }
                        last = Some(row);
                    }
                }
            }
            sketches
        });
        let first = self.classes.len() as u32 - rows;
        // Admission and eviction under fixed memory limits must not depend on a hash seed.
        let mut offered: Vec<_> = terms.iter().filter(|(word, _)| eligible(word)).collect();
        offered.sort_unstable_by(|a, b| a.0.cmp(b.0));
        for (word, data) in offered {
            // Once the dictionary is full, an untracked spelling is never admitted later.
            // Its earliest occurrences could otherwise be mistaken for an exact zero.
            let candidate = if self.candidates.len() < MAX_CANDIDATES {
                if let Some(v) = self.candidates.get_mut(word) {
                    v
                } else {
                    self.candidates.entry(word.clone()).or_default()
                }
            } else {
                let Some(v) = self.candidates.get_mut(word) else {
                    continue;
                };
                v
            };
            if candidate.omitted {
                continue;
            }
            candidate.max_tf = candidate.max_tf.max(data.max_tf);
            let mut last = None;
            for &(row, _) in &data.points {
                if last == Some(row) {
                    continue;
                }
                last = Some(row);
                if candidate.visits.len() >= MAX_TERM_CLASSES || self.occupied >= MAX_OCCUPIED {
                    candidate.omitted = true;
                    self.occupied -= candidate.visits.len();
                    candidate.visits = Vec::new();
                    break;
                }
                let weight = weights.map_or(1, |v| v[row as usize]);
                candidate.df += u64::from(weight);
                candidate.visits.push((first + row, weight));
                if let Some(values) = &contexts {
                    for (slot, &mask) in candidate.neighbors.iter_mut().zip(&values[row as usize]) {
                        *slot |= mask;
                    }
                } else if self.collect_context {
                    candidate.neighbors = [u64::MAX; 8];
                }
                self.occupied += 1;
            }
        }
    }

    fn ranked(&self) -> Vec<(&String, &Candidate)> {
        let mut ranked: Vec<_> = self
            .candidates
            .iter()
            .filter(|(_, c)| !c.omitted && c.df > 0)
            .collect();
        ranked.sort_unstable_by(|a, b| b.1.df.cmp(&a.1.df).then_with(|| a.0.cmp(b.0)));
        ranked
    }

    pub(super) fn encode(&self, base: &Summary, field: i32) -> Option<String> {
        let seed = &base.words[..base.seed_len];
        let mut ranked = self.ranked();
        ranked.retain(|(w, _)| seed.binary_search(w).is_err());
        let mut limit = ranked.len().min(MAX_WORDS - seed.len());
        while limit > 0 {
            if let Some(encoded) = self.encode_selection(base, field, &ranked[..limit]) {
                return Some(encoded);
            }
            limit /= 2;
        }
        None
    }

    fn encode_selection(
        &self,
        base: &Summary,
        field: i32,
        selection: &[(&String, &Candidate)],
    ) -> Option<String> {
        let mut summary = base.project_seed();
        let mut changed = HashMap::<u32, (Bits, u32)>::new();
        for &(word, candidate) in selection {
            let index = summary.words.len();
            summary.words.push(word.to_owned());
            for &(row, weight) in &candidate.visits {
                let (bits, _) = changed.entry(row).or_insert_with(|| {
                    let ids = self.classes[row as usize];
                    (self.masks[usize::from(ids)], weight)
                });
                bits[index / 64] |= 1u64 << (index % 64);
            }
        }
        for (bits, weight) in changed.into_values() {
            let old = seed_mask(bits, base.seed_len);
            let count = summary.counts.get_mut(&old)?;
            *count = count.checked_sub(u64::from(weight))?;
            *summary.counts.entry(bits).or_default() += u64::from(weight);
        }
        summary.counts.retain(|_, n| *n != 0);
        if summary.counts.len() > MAX_COMBINATIONS {
            return None;
        }
        summary.encode_dictionary(field)
    }

    pub(super) fn stats(&self, field: i32, rows: u64, seed: &[String]) -> Option<String> {
        if !self.collect_context || field <= 0 || rows == 0 {
            return None;
        }
        let mut records: Vec<_> = self
            .ranked()
            .into_iter()
            .take(MAX_STATS)
            .map(|(word, c)| {
                let mut mask = [0u64; super::LANES];
                for &(row, _) in &c.visits {
                    let id = self.classes[row as usize];
                    for (dest, x) in mask.iter_mut().zip(&self.masks[usize::from(id)]) {
                        *dest |= *x;
                    }
                }
                let possible: Vec<_> = (0..seed.len())
                    .filter(|i| mask[*i / 64] & (1u64 << (*i % 64)) != 0)
                    .map(|i| i as u16)
                    .collect();
                (word, c.df, c.max_tf, possible, c.neighbors)
            })
            .collect();
        while !records.is_empty() {
            let raw = serde_json::to_vec(&(field, rows, seed, &records)).ok()?;
            if raw.len() <= 1024 * 1024 {
                let data = zstd::bulk::compress(&raw, 3).ok()?;
                if data.len() <= 64 * 1024 {
                    return Some(format!(
                        "{:08x}.{}",
                        crc32fast::hash(&raw),
                        base64::engine::general_purpose::STANDARD.encode(data)
                    ));
                }
            }
            records.truncate(records.len() / 2);
        }
        None
    }
}

/// File-bound, aligned term statistics. A missing inner value is unknown.
pub fn term_bounds(
    property: &str,
    field: i32,
    rows: u64,
    terms: &[String],
) -> Option<Vec<Option<SparseTermBounds>>> {
    if property.len() > 128 * 1024 || terms.len() > 256 {
        return None;
    }
    let (checksum, encoded) = property.split_once('.')?;
    let compressed = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    let raw = zstd::bulk::decompress(&compressed, 1024 * 1024).ok()?;
    if crc32fast::hash(&raw) != u32::from_str_radix(checksum, 16).ok()? {
        return None;
    }
    type Stat<'a> = (&'a str, u64, u32, Vec<u16>, [u64; 8]);
    let (source, n, seed, values): (i32, u64, Vec<String>, Vec<Stat<'_>>) =
        serde_json::from_slice(&raw).ok()?;
    if source != field
        || n != rows
        || values.len() > MAX_STATS
        || seed.len() > super::SEED_WORDS
        || seed.windows(2).any(|v| v[0] >= v[1])
    {
        return None;
    }
    let seed = std::sync::Arc::new(seed);
    let mut result = vec![None; terms.len()];
    for (word, df, tf, present, sketch) in values {
        if word.is_empty()
            || word.len() > 64
            || df == 0
            || df > rows
            || tf == 0
            || present
                .last()
                .is_some_and(|i| usize::from(*i) >= seed.len())
            || present.windows(2).any(|v| v[0] >= v[1])
        {
            return None;
        }
        for (i, query) in terms.iter().enumerate() {
            if query == word {
                let data = SparseTermBounds {
                    documents: df,
                    max_tf: tf,
                    seed: seed.clone(),
                    possible_seed: present.clone(),
                    neighbors: sketch,
                };
                if result[i].replace(data).is_some() {
                    return None;
                }
            }
        }
    }
    Some(result)
}

#[cfg(test)]
fn term_statistics(
    property: &str,
    field: i32,
    rows: u64,
    terms: &[String],
) -> Option<Vec<Option<(u64, u32)>>> {
    Some(
        term_bounds(property, field, rows, terms)?
            .into_iter()
            .map(|x| x.map(|t| (t.documents, t.max_tf)))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::positions::Predicate;

    #[test]
    fn sparse_memberships_preserve_weighted_overlaps_and_late_candidates() {
        let mut summary = Summary {
            census: Some(Census::new(true)),
            ..Summary::default()
        };
        let mut first = HashMap::<String, Occurrences>::new();
        first.entry("anchor".into()).or_default().push(0, 0);
        summary.add(&first, 3, 2, Some(&[1, 2])).unwrap();
        let mut next = HashMap::<String, Occurrences>::new();
        for (w, r, p) in [
            ("anchor", 0, 0),
            ("unusual", 0, 1),
            ("unusual", 0, 2),
            ("unusual", 1, 0),
            ("another", 1, 1),
            ("another", 2, 0),
        ] {
            next.entry(w.into()).or_default().push(r, p);
        }
        summary.add(&next, 9, 3, Some(&[3, 4, 2])).unwrap();
        let catalog = summary.sparse_property(8).unwrap();
        let words = |s: &str| s.split_whitespace().map(str::to_owned).collect::<Vec<_>>();
        let count = |p| super::super::match_count(&catalog, 8, 12, &p);
        assert_eq!(count(Predicate::All(words("anchor unusual"))), Some(3));
        assert_eq!(count(Predicate::All(words("unusual another"))), Some(4));
        assert_eq!(
            count(Predicate::Any(words("anchor unusual another"))),
            Some(10)
        );
        let stats = summary.sparse_statistics(8).unwrap();
        let b = term_bounds(&stats, 8, 12, &words("unusual another")).unwrap();
        assert!(b[0].as_ref().unwrap().may_cooccur("anchor"));
        assert!(b[0].as_ref().unwrap().may_cooccur("another"));
        assert!(!b[1].as_ref().unwrap().may_cooccur("anchor"));
        let query = words("unusual another missing");
        assert_eq!(
            term_statistics(&stats, 8, 12, &query),
            Some(vec![Some((7, 2)), Some((6, 1)), None])
        );
        assert_eq!(term_statistics(&stats, 8, 11, &query), None);
        assert_eq!(term_statistics(&stats, 7, 12, &query), None);
        let bad = format!("00000000.{}", stats.split_once('.').unwrap().1);
        assert_eq!(term_statistics(&bad, 8, 12, &query), None);
    }

    #[test]
    fn count_only_census_preserves_word_masks_without_context_statistics() {
        let mut first = HashMap::<String, Occurrences>::new();
        first.entry("common".into()).or_default().push(0, 0);
        let mut late = HashMap::<String, Occurrences>::new();
        late.entry("uncommon".into()).or_default().push(1, 0);
        let build = |context| {
            let mut summary = Summary {
                census: Some(Census::new(context)),
                ..Default::default()
            };
            summary.add(&first, 2, 2, None).unwrap();
            summary.add(&late, 4, 2, Some(&[1, 3])).unwrap();
            (summary.sparse_property(8), summary.sparse_statistics(8))
        };
        let (plain, no_stats) = build(false);
        let (with_context, with_stats) = build(true);
        assert_eq!(plain, with_context);
        let pred = Predicate::Any(vec!["common".into(), "uncommon".into()]);
        assert_eq!(
            super::super::match_count(&plain.unwrap(), 8, 6, &pred),
            Some(4)
        );
        assert!(no_stats.is_none());
        assert!(with_stats.is_some());
    }

    #[test]
    fn exceeded_word_budget_remains_unknown_on_later_rows() {
        let mut summary = Summary {
            census: Some(Census::new(true)),
            ..Summary::default()
        };
        let mut initial = HashMap::<String, Occurrences>::new();
        initial.entry("anchor".into()).or_default().push(0, 0);
        summary.add(&initial, 1, 1, None).unwrap();
        let mut terms = HashMap::<String, Occurrences>::new();
        let count = MAX_TERM_CLASSES as u32 + 1;
        for row in 0..count {
            terms.entry("overfull".into()).or_default().push(row, 0);
        }
        terms.entry("bounded".into()).or_default().push(0, 1);
        summary.add(&terms, count, count, None).unwrap();
        summary.add(&terms, count, count, None).unwrap();
        let n = 1 + u64::from(count) * 2;
        let counts = summary.sparse_property(8).unwrap();
        assert_eq!(
            super::super::match_count(&counts, 8, n, &Predicate::All(vec!["overfull".into()])),
            None
        );
        let stats = summary.sparse_statistics(8).unwrap();
        assert_eq!(
            term_statistics(&stats, 8, n, &["bounded".into(), "overfull".into()]),
            Some(vec![Some((2, 1)), None])
        );
    }
}
