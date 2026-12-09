//! Exact word-set counts for recurring source rows. A file's first populated
//! group seeds the alphabetic vocabulary. Later groups may add previously unseen
//! words while there is room. Every group contributes to the
//! joint distribution, including rows containing none of the selected words.
use super::{Occurrences, Predicate};
use base64::Engine;
use std::collections::{HashMap, HashSet};

mod columns;
pub mod sparse;

pub const PROPERTY: &str = "siglake.word-presence.v1";
const SEED_WORDS: usize = 768;
const MAX_SEED_VOCABULARY: usize = 8192;
const LANES: usize = 16;
const MAX_WORDS: usize = LANES * 64;
const MAX_COMBINATIONS: usize = 8192;
const MAX_RAW: usize = 1024 * 1024;
const MAX_COMPRESSED: usize = 64 * 1024;
type Bits = [u64; LANES];

pub fn enabled() -> bool {
    static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *V.get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_WORD_PRESENCE").is_ok_and(|v| v == "1"))
}

#[derive(Debug, Clone, Default)]
pub struct Summary {
    census: Option<sparse::Census>,
    words: Vec<String>,
    seed_len: usize,
    // Words omitted during seeding cannot be added later without revisiting their old rows.
    seen_words: Option<HashSet<String>>,
    counts: HashMap<Bits, u64>,
    rows: u64,
}

impl Summary {
    pub(super) fn add(
        &mut self,
        terms: &HashMap<String, Occurrences>,
        rows: u32,
        classes: u32,
        weights: Option<&[u32]>,
    ) -> Option<()> {
        let eligible = |word: &str| {
            word.len() <= 64
                && word.chars().take(3).count() == 3
                && word.chars().all(char::is_alphabetic)
        };
        let rank = |a: &(&String, &Occurrences), b: &(&String, &Occurrences)| {
            b.1.documents.cmp(&a.1.documents).then_with(|| a.0.cmp(b.0))
        };
        if self.words.is_empty() {
            let mut candidates: Vec<_> = terms.iter().filter(|(w, _)| eligible(w)).collect();
            self.seen_words = (candidates.len() <= MAX_SEED_VOCABULARY)
                .then(|| candidates.iter().map(|(w, _)| (*w).clone()).collect());
            if candidates.len() > SEED_WORDS {
                candidates.select_nth_unstable_by(SEED_WORDS, rank);
                candidates.truncate(SEED_WORDS);
            }
            self.words = candidates.into_iter().map(|(k, _)| k.to_owned()).collect();
            self.words.sort_unstable();
            self.seed_len = self.words.len();
        } else if let Some(seen) = &mut self.seen_words {
            // A word first encountered in this group has an exact zero bit in all prior masks.
            let mut new: Vec<_> = terms
                .iter()
                .filter(|(w, _)| eligible(w) && !seen.contains(w.as_str()))
                .collect();
            let remaining = MAX_WORDS - self.words.len();
            if new.len() > remaining {
                new.select_nth_unstable_by(remaining, rank);
                new.truncate(remaining);
            }
            new.sort_unstable_by(|a, b| a.0.cmp(b.0));
            for (word, _) in new {
                seen.insert(word.clone());
                self.words.push(word.clone());
            }
            if self.words.len() == MAX_WORDS {
                self.seen_words = None;
            }
        }
        if self.rows == 0 && sparse::enabled() {
            self.census = Some(sparse::Census::new(super::signatures::enabled()));
        }
        let active: Vec<_> = self
            .words
            .iter()
            .enumerate()
            .filter_map(|(i, w)| Some((i / 64, 1u64 << (i % 64), &terms.get(w)?.points)))
            .collect();
        let mut seed_only = false;
        // Fixed windows keep temporary masks under 2 MiB on high-cardinality groups.
        for start in (0..classes).step_by(16384) {
            let end = classes.min(start.saturating_add(16384));
            let mut masks = vec![[0; LANES]; (end - start) as usize];
            for &(lane, bit, points) in &active {
                let first = points.partition_point(|&(row, _)| row < start);
                for &(row, _) in &points[first..] {
                    if row >= end {
                        break;
                    }
                    masks[(row - start) as usize][lane] |= bit;
                }
            }
            if self
                .census
                .as_mut()
                .is_some_and(|c| c.add_masks(&masks, self.seed_len).is_none())
            {
                self.census = None;
            }
            for (i, mask) in masks.into_iter().enumerate() {
                let mask = if seed_only {
                    seed_mask(mask, self.seed_len)
                } else {
                    mask
                };
                let n = weights.map_or(1, |w| u64::from(w[start as usize + i]));
                *self.counts.entry(mask).or_default() += n;
                if self.counts.len() > MAX_COMBINATIONS {
                    if self.words.len() == self.seed_len {
                        return None;
                    }
                    let census = self.census.take();
                    *self = self.project_seed();
                    self.census = census;
                    if self.counts.len() > MAX_COMBINATIONS {
                        return None;
                    }
                    seed_only = true;
                }
            }
        }
        if let Some(census) = &mut self.census {
            census.add_terms(terms, classes, weights, &self.words[..self.seed_len]);
        }
        self.rows = self.rows.checked_add(u64::from(rows))?;
        Some(())
    }

    fn project_seed(&self) -> Self {
        // Every previously counted physical row keeps its original seed bits.
        let mut counts = HashMap::new();
        for (&mask, &count) in &self.counts {
            *counts.entry(seed_mask(mask, self.seed_len)).or_default() += count;
        }
        Self {
            census: None,
            words: self.words[..self.seed_len].to_vec(),
            seed_len: self.seed_len,
            seen_words: None,
            counts,
            rows: self.rows,
        }
    }

    /// The seed is exact from the first group. Each later word has a proven
    /// first occurrence after the seed, so its preceding positions are empty.
    pub(super) fn ranking_words(&self, include_seed: bool) -> &[String] {
        if include_seed {
            &self.words
        } else {
            &self.words[self.seed_len..]
        }
    }

    pub fn sparse_property(&self, field: i32) -> Option<String> {
        self.census.as_ref()?.encode(self, field)
    }

    pub fn sparse_statistics(&self, field: i32) -> Option<String> {
        self.census
            .as_ref()?
            .stats(field, self.rows, &self.words[..self.seed_len])
    }

    pub fn encode(&self, field: i32) -> Option<String> {
        if field <= 0 || self.rows == 0 || self.words.is_empty() {
            return None;
        }
        self.encode_dictionary(field).or_else(|| {
            (self.words.len() > self.seed_len)
                .then(|| self.project_seed().encode_dictionary(field))
                .flatten()
        })
    }

    fn encode_dictionary(&self, field: i32) -> Option<String> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&field.to_le_bytes());
        bytes.extend_from_slice(&self.rows.to_le_bytes());
        bytes.extend_from_slice(&(self.words.len() as u16).to_le_bytes());
        // Keep the persistent dictionary in lexical order even when later groups append words.
        let mut order: Vec<_> = (0..self.words.len()).collect();
        order.sort_unstable_by_key(|&i| &self.words[i]);
        let mut sorted_slot = vec![0usize; order.len()];
        for (slot, &index) in order.iter().enumerate() {
            sorted_slot[index] = slot;
            let w = &self.words[index];
            bytes.push(w.len() as u8);
            bytes.extend_from_slice(w.as_bytes());
        }
        let mut counts: Vec<_> = self.counts.iter().collect();
        counts.sort_unstable_by_key(|(m, _)| *m);
        bytes.extend_from_slice(&(counts.len() as u16).to_le_bytes());
        let lanes = self.words.len().div_ceil(64);
        let changed = sorted_slot.iter().enumerate().any(|(i, &s)| i != s);
        for (mask, count) in counts {
            let mut sorted = [0; LANES];
            let mask = if changed {
                for (lane, &bits) in mask[..lanes].iter().enumerate() {
                    let mut bits = bits;
                    while bits != 0 {
                        let index = lane * 64 + bits.trailing_zeros() as usize;
                        let slot = sorted_slot[index];
                        sorted[slot / 64] |= 1u64 << (slot % 64);
                        bits &= bits - 1;
                    }
                }
                &sorted
            } else {
                mask
            };
            for word in &mask[..lanes] {
                bytes.extend_from_slice(&word.to_le_bytes());
            }
            bytes.extend_from_slice(&count.to_le_bytes());
        }
        if bytes.len() > MAX_RAW {
            return None;
        }
        if columns::enabled() {
            if let Some(raw) = columns::transpose(&bytes).filter(|v| v.len() <= MAX_RAW) {
                if let Some(compressed) = zstd::bulk::compress(&raw, 3)
                    .ok()
                    .filter(|v| v.len() <= MAX_COMPRESSED)
                {
                    return Some(format!(
                        "c2.{:08x}.{}",
                        crc32fast::hash(&raw),
                        base64::engine::general_purpose::STANDARD.encode(compressed)
                    ));
                }
            }
        }
        let compressed = zstd::bulk::compress(&bytes, 3).ok()?;
        if compressed.len() > MAX_COMPRESSED {
            return None;
        }
        Some(format!(
            "{:08x}.{}",
            crc32fast::hash(&bytes),
            base64::engine::general_purpose::STANDARD.encode(compressed)
        ))
    }
}

fn seed_mask(mut bits: Bits, words: usize) -> Bits {
    let lane = words / 64;
    if lane < LANES {
        bits[lane] &= (1u64 << (words % 64)) - 1;
        bits[lane + 1..].fill(0);
    }
    bits
}

enum Selection {
    All(Vec<(usize, u64)>),
    Any(Vec<(usize, u64)>),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    AndNot(Box<Self>, Box<Self>),
}
impl Selection {
    fn new(p: &Predicate, words: &[&str]) -> Option<Self> {
        match p {
            Predicate::All(v) | Predicate::Any(v) if !v.is_empty() => {
                let mut mask = [0u64; LANES];
                for term in v {
                    let i = words.binary_search(&term.as_str()).ok()?;
                    mask[i / 64] |= 1u64 << (i % 64);
                }
                let lanes = mask
                    .into_iter()
                    .enumerate()
                    .filter(|(_, x)| *x != 0)
                    .collect();
                Some(if matches!(p, Predicate::All(_)) {
                    Self::All(lanes)
                } else {
                    Self::Any(lanes)
                })
            }
            Predicate::And(a, b) => Some(Self::And(
                Box::new(Self::new(a, words)?),
                Box::new(Self::new(b, words)?),
            )),
            Predicate::Or(a, b) => Some(Self::Or(
                Box::new(Self::new(a, words)?),
                Box::new(Self::new(b, words)?),
            )),
            Predicate::AndNot(a, b) => Some(Self::AndNot(
                Box::new(Self::new(a, words)?),
                Box::new(Self::new(b, words)?),
            )),
            _ => None,
        }
    }
    fn matches(&self, mask: &Bits) -> bool {
        match self {
            Self::All(v) => v.iter().all(|&(i, bits)| mask[i] & bits == bits),
            Self::Any(v) => v.iter().any(|&(i, bits)| mask[i] & bits != 0),
            Self::And(a, b) => a.matches(mask) && b.matches(mask),
            Self::Or(a, b) => a.matches(mask) || b.matches(mask),
            Self::AndNot(a, b) => a.matches(mask) && !b.matches(mask),
        }
    }
}

pub fn match_count(property: &str, field: i32, rows: u64, predicate: &Predicate) -> Option<u64> {
    if property.len() > MAX_COMPRESSED * 2
        || !matches!(
            predicate,
            Predicate::All(_)
                | Predicate::Any(_)
                | Predicate::And(..)
                | Predicate::Or(..)
                | Predicate::AndNot(..)
        )
    {
        return None;
    }
    let column_property = property.strip_prefix("c2.");
    let property = column_property.unwrap_or(property);
    let (crc, b64) = property.split_once('.')?;
    let compressed = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
    let raw = zstd::bulk::decompress(&compressed, MAX_RAW).ok()?;
    if crc32fast::hash(&raw) != u32::from_str_radix(crc, 16).ok()? {
        return None;
    }
    if column_property.is_some() {
        return columns::count(&raw, field, rows, predicate);
    }
    let mut c = crate::Cursor::new(&raw);
    if i32::from_le_bytes(c.take(4)?.try_into().ok()?) != field
        || u64::from_le_bytes(c.take(8)?.try_into().ok()?) != rows
    {
        return None;
    }
    let n = usize::from(u16::from_le_bytes(c.take(2)?.try_into().ok()?));
    if n == 0 || n > MAX_WORDS {
        return None;
    }
    let mut words = Vec::with_capacity(n);
    for _ in 0..n {
        let len = usize::from(c.u8()?);
        let word = std::str::from_utf8(c.take(len)?).ok()?;
        if len == 0 || len > 64 || words.last().is_some_and(|last| last >= &word) {
            return None;
        }
        words.push(word);
    }
    let selection = Selection::new(predicate, &words)?;
    let masks = usize::from(u16::from_le_bytes(c.take(2)?.try_into().ok()?));
    let lanes = n.div_ceil(64);
    if masks > MAX_COMBINATIONS || c.remaining() != masks * (lanes + 1) * 8 {
        return None;
    }
    let mut covered = 0u64;
    let mut matched = 0u64;
    for _ in 0..masks {
        let mut mask = [0; LANES];
        for word in &mut mask[..lanes] {
            *word = u64::from_le_bytes(c.take(8)?.try_into().ok()?);
        }
        let count = u64::from_le_bytes(c.take(8)?.try_into().ok()?);
        covered = covered.checked_add(count)?;
        if selection.matches(&mask) {
            matched = matched.checked_add(count)?;
        }
    }
    (covered == rows).then_some(matched)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_words_cover_each_weighted_row_once_across_groups() {
        let mut terms = HashMap::<String, Occurrences>::new();
        let names: Vec<_> = (0..175)
            .map(|n| {
                format!(
                    "word{}{}",
                    (b'a' + (n / 26) as u8) as char,
                    (b'a' + (n % 26) as u8) as char
                )
            })
            .collect();
        for (i, w) in names.iter().enumerate() {
            let postings = terms.entry(w.clone()).or_default();
            postings.push((i % 2) as u32, 0);
            postings.push((i % 2) as u32, 1);
        }
        let mut summary = Summary::default();
        summary.add(&terms, 10, 3, Some(&[4, 3, 3])).unwrap();
        let mut next = HashMap::<String, Occurrences>::new();
        for (i, w) in ["later", names[0].as_str(), names[174].as_str()]
            .into_iter()
            .enumerate()
        {
            next.entry(w.into()).or_default().push(0, i as u32);
        }
        summary.add(&next, 2, 2, None).unwrap();
        let encoded = summary.encode(7).unwrap();
        let query = Predicate::All(vec![names[0].clone(), names[174].clone()]);
        assert_eq!(match_count(&encoded, 7, 12, &query), Some(5));
        let negative = Predicate::AndNot(
            Box::new(query.clone()),
            Box::new(Predicate::Any(vec![names[1].clone()])),
        );
        assert_eq!(match_count(&encoded, 7, 12, &negative), Some(5));
        let both = Predicate::Any(vec![names[1].clone(), names[174].clone()]);
        assert_eq!(match_count(&encoded, 7, 12, &both), Some(8));
        assert_eq!(
            match_count(&encoded, 7, 12, &Predicate::All(vec!["later".into()])),
            Some(1)
        );
        assert_eq!(match_count(&encoded, 8, 12, &query), None);
        assert_eq!(match_count(&encoded, 7, 11, &query), None);
        let bad = format!("00000000.{}", encoded.split_once('.').unwrap().1);
        assert_eq!(match_count(&bad, 7, 12, &query), None);
    }

    #[test]
    fn later_vocabulary_keeps_prior_omissions_unknown() {
        let mut terms = HashMap::<String, Occurrences>::new();
        for i in 0..=SEED_WORDS {
            // Distinct fixed-width spellings give deterministic equal-document-frequency ordering.
            let word = format!(
                "w{}{}{}",
                (b'a' + (i / 676) as u8) as char,
                (b'a' + ((i / 26) % 26) as u8) as char,
                (b'a' + (i % 26) as u8) as char
            );
            terms.entry(word).or_default().push(0, 0);
        }
        let omitted = terms.keys().max().unwrap().clone();
        let mut summary = Summary::default();
        summary.add(&terms, 2, 2, None).unwrap();
        let mut later = HashMap::<String, Occurrences>::new();
        later.entry(omitted.clone()).or_default().push(0, 0);
        later.entry("after".into()).or_default().push(1, 0);
        summary.add(&later, 3, 2, Some(&[1, 2])).unwrap();
        let blob = summary.encode(7).unwrap();
        assert_eq!(
            match_count(&blob, 7, 5, &Predicate::All(vec![omitted])),
            None
        );
        let either = Predicate::Any(vec!["after".into(), "waaa".into()]);
        assert_eq!(match_count(&blob, 7, 5, &either), Some(3));
    }

    #[test]
    fn late_word_overflow_preserves_exact_seed_counts() {
        let mut first = HashMap::<String, Occurrences>::new();
        first.entry("seed".into()).or_default().push(0, 0);
        let mut summary = Summary::default();
        summary.add(&first, 1, 1, None).unwrap();
        let rows = (MAX_COMBINATIONS + 1) as u32;
        let mut next = HashMap::<String, Occurrences>::new();
        for i in 0..14 {
            let term = format!("late{}", (b'a' + i) as char);
            for row in 0..rows {
                if row & (1 << i) != 0 {
                    next.entry(term.clone()).or_default().push(row, 0);
                }
            }
        }
        next.entry("seed".into()).or_default().push(0, 0);
        summary.add(&next, rows, rows, None).unwrap();
        assert_eq!(summary.words, ["seed"]);
        let property = summary.encode(8).unwrap();
        let total = u64::from(rows) + 1;
        assert_eq!(
            match_count(&property, 8, total, &Predicate::All(vec!["seed".into()])),
            Some(2)
        );
        assert_eq!(
            match_count(&property, 8, total, &Predicate::All(vec!["latea".into()])),
            None
        );
    }

    #[test]
    fn encoded_byte_budget_preserves_seed_coverage() {
        let mut summary = Summary {
            words: (0..MAX_WORDS)
                .map(|index| format!("word{index:04}"))
                .collect(),
            seed_len: 1,
            rows: MAX_COMBINATIONS as u64,
            ..Default::default()
        };
        for i in 0..MAX_COMBINATIONS as u64 {
            let mut mask = [0; LANES];
            mask[0] = i % 2;
            mask[LANES - 1] = i;
            summary.counts.insert(mask, 1);
        }
        assert!(summary.encode_dictionary(7).is_none());
        let property = summary.encode(7).unwrap();
        let count = |word: &str| {
            match_count(
                &property,
                7,
                summary.rows,
                &Predicate::All(vec![word.into()]),
            )
        };
        assert_eq!(count("word0000"), Some(summary.rows / 2));
        assert_eq!(count("word0001"), None);
    }

    #[test]
    fn vocabulary_after_empty_group_preserves_earlier_coverage() {
        let mut summary = Summary::default();
        summary.add(&HashMap::new(), 7, 1, Some(&[7])).unwrap();
        let mut term = Occurrences::default();
        term.push(0, 0);
        summary
            .add(&HashMap::from([("word".to_owned(), term)]), 1, 1, None)
            .unwrap();
        assert_eq!(
            match_count(
                &summary.encode(1).unwrap(),
                1,
                8,
                &Predicate::All(vec!["word".into()])
            ),
            Some(1)
        );
    }
}
