//! A bounded summary of exact document frequencies and common term combinations.
//! The first populated row group selects candidates. Every subsequent group
//! contributes to those same candidates, including rows with no indexed words.

pub mod facets;
mod lexical;

use std::collections::BTreeMap;

use base64::Engine;
use serde::{Deserialize, Serialize};

use crate::InvertedIndex;

/// Opt-in rollout and same-layout read comparison.
pub fn enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED
        .get_or_init(|| std::env::var("SIGLAKE_INDEX_FREQUENCY_SUMMARIES").is_ok_and(|v| v == "1"))
}

pub const PROPERTY: &str = "siglake.term-counts.v1";
const MAX_BYTES: usize = 64 * 1024;
const MAX_TERMS: usize = 512;
const MASK_TERMS: usize = 64;
const MAX_MASKS: usize = 512;

#[derive(Clone, Debug, Default)]
pub struct FrequencyBuilder {
    pub facets: Option<facets::Builder>,
    terms: Vec<String>,
    counts: Vec<u64>,
    max_tf: Option<Vec<u32>>,
    masks: Option<BTreeMap<u64, u64>>,
    rows: u64,
    pub(crate) token_total: Option<u128>,
    pub(crate) prefix_counts: Option<BTreeMap<String, u64>>,
    pub(crate) pattern_counts: Option<BTreeMap<String, u64>>,
}

impl FrequencyBuilder {
    pub fn add_group(&mut self, group: &InvertedIndex) {
        self.add(
            group.n_rows(),
            group.terms().map(|(word, rows)| (word, rows.len() as u32)),
            false,
            |term, mark| {
                let rows = group.postings.get(term)?;
                if let Some((masks, bit)) = mark {
                    for &row in rows {
                        masks[row as usize] |= bit;
                    }
                }
                Some((rows.len() as u32, 0))
            },
        )
    }

    pub(crate) fn add<'a>(
        &mut self,
        n: u32,
        candidates: impl Iterator<Item = (&'a str, u32)>,
        store_max_tf: bool,
        inspect: impl FnMut(&str, Option<(&mut [u64], u64)>) -> Option<(u32, u32)>,
    ) {
        self.add_weighted(n, None, None, candidates, store_max_tf, inspect);
    }

    pub(crate) fn add_weighted<'a>(
        &mut self,
        n: u32,
        weights: Option<&[u32]>,
        classes: Option<&[u32]>,
        candidates: impl Iterator<Item = (&'a str, u32)>,
        store_max_tf: bool,
        mut inspect: impl FnMut(&str, Option<(&mut [u64], u64)>) -> Option<(u32, u32)>,
    ) {
        if self.terms.is_empty() {
            let mut ranked: Vec<_> = candidates.filter(|(term, _)| term.len() <= 80).collect();
            let rank = |a: &(&str, u32), b: &(&str, u32)| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0));
            if ranked.len() > MAX_TERMS {
                ranked.select_nth_unstable_by(MAX_TERMS, rank);
                ranked.truncate(MAX_TERMS);
            }
            ranked.sort_unstable_by(rank);
            self.terms = ranked
                .into_iter()
                .map(|(term, _)| term.to_owned())
                .collect();
            self.counts.resize(self.terms.len(), 0);
            self.max_tf = store_max_tf.then(|| vec![0; self.terms.len()]);
            let mut masks = BTreeMap::new();
            if self.rows != 0 {
                masks.insert(0, self.rows);
            }
            self.masks = Some(masks);
        }
        // Avoid allocating a row mask for unusually large physical row groups.
        if n > 1_048_576 {
            self.masks = None;
        }
        // The scalar and joint histograms have independent cardinality budgets.
        // A joint histogram can still cover every row after the scalar one fills.
        let needs_masks = n <= 1_048_576 && (self.masks.is_some() || self.facets.is_some());
        let mut row_masks =
            needs_masks.then(|| vec![0u64; weights.map_or(n as usize, <[u32]>::len)]);
        let extra = self
            .facets
            .as_ref()
            .map_or(0, facets::Builder::extra_words)
            .min(self.terms.len().saturating_sub(MASK_TERMS));
        let mut upper_masks = (needs_masks && extra > 0)
            .then(|| vec![0u64; weights.map_or(n as usize, <[u32]>::len)]);
        for (i, term) in self.terms.iter().enumerate() {
            let mark = match i {
                0..64 => row_masks.as_deref_mut().map(|m| (m, 1u64 << i)),
                _ if i < MASK_TERMS + extra => upper_masks
                    .as_deref_mut()
                    .map(|m| (m, 1u64 << (i - MASK_TERMS))),
                _ => None,
            };
            if let Some((df, tf)) = inspect(term, mark) {
                self.counts[i] += u64::from(df);
                if let Some(maxima) = self.max_tf.as_mut() {
                    maxima[i] = maxima[i].max(tf);
                }
            }
        }
        if let Some(facets) = self.facets.as_mut() {
            if row_masks
                .as_deref()
                .and_then(|masks| facets.add_masks(n, masks, upper_masks.as_deref(), classes))
                .is_none()
            {
                self.facets = None;
            }
        }
        if let (Some(counts), Some(row_masks)) = (&mut self.masks, row_masks) {
            for (i, mask) in row_masks.into_iter().enumerate() {
                *counts.entry(mask).or_default() += weights.map_or(1, |w| u64::from(w[i]));
                if counts.len() > MAX_MASKS {
                    self.masks = None;
                    break;
                }
            }
        }
        self.rows += u64::from(n);
    }

    pub fn facet_property(&self, field: i32) -> Option<String> {
        self.facets.as_ref()?.encode(field, self.rows, &self.terms)
    }

    pub fn finish(self, field: i32) -> Option<String> {
        if self.terms.is_empty() || field <= 0 {
            return None;
        }
        let mut summary = FrequencySummary {
            field,
            rows: self.rows,
            terms: self.terms,
            counts: self.counts,
            max_tf: self.max_tf,
            token_total: self.token_total.and_then(|n| u64::try_from(n).ok()),
            prefixes: self.prefix_counts,
            patterns: self.pattern_counts,
            masks: self.masks.map(|m| m.into_iter().collect()),
        };
        let mut bytes = serde_json::to_vec(&summary).ok()?;
        if bytes.len() > MAX_BYTES && summary.patterns.take().is_some() {
            bytes = serde_json::to_vec(&summary).ok()?;
        }
        if bytes.len() > MAX_BYTES {
            return None;
        }
        let encoded = zstd::bulk::compress(&bytes, 1).ok()?;
        let crc = crc32fast::hash(&bytes);
        Some(format!(
            "{crc:08x}.{}",
            base64::engine::general_purpose::STANDARD.encode(encoded)
        ))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(bound(deserialize = "P: Deserialize<'de>, W: Deserialize<'de>"))]
struct FrequencySummary<P = serde::de::IgnoredAny, W = serde::de::IgnoredAny> {
    field: i32,
    rows: u64,
    terms: Vec<String>,
    counts: Vec<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_tf: Option<Vec<u32>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    token_total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prefixes: Option<P>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    patterns: Option<W>,
    masks: Option<Vec<(u64, u64)>>,
}

fn payload(property: &str) -> Option<Vec<u8>> {
    if property.len() > MAX_BYTES * 2 {
        return None;
    }
    let (crc, payload) = property.split_once('.')?;
    let expected = u32::from_str_radix(crc, 16).ok()?;
    let compressed = base64::engine::general_purpose::STANDARD
        .decode(payload)
        .ok()?;
    let bytes = zstd::bulk::decompress(&compressed, MAX_BYTES).ok()?;
    if crc32fast::hash(&bytes) != expected {
        return None;
    }
    Some(bytes)
}

fn decode(property: &str, field: i32, rows: u64) -> Option<FrequencySummary> {
    decode_bound(&payload(property)?, field, rows)
}

fn decode_bound<'a, P: Deserialize<'a>, W: Deserialize<'a>>(
    bytes: &'a [u8],
    field: i32,
    rows: u64,
) -> Option<FrequencySummary<P, W>> {
    let summary: FrequencySummary<P, W> = serde_json::from_slice(bytes).ok()?;
    if summary.field != field
        || summary.rows != rows
        || summary.terms.len() > MAX_TERMS
        || summary.terms.len() != summary.counts.len()
        || summary.counts.iter().any(|&n| n > rows)
    {
        return None;
    }
    Some(summary)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WordStatistics {
    pub document_frequency: u64,
    pub max_tf: u32,
}

/// Decode one file's exact statistics once for all requested folded words.
/// Unrepresented words have no known document frequency.
pub fn word_statistics(
    property: &str,
    field: i32,
    rows: u64,
    words: &[String],
) -> Option<Vec<Option<WordStatistics>>> {
    word_statistics_from(decode(property, field, rows)?, words)
}

/// Total normalized word occurrences and exact per-word statistics share one
/// checked file binding. Older summaries decline this combined operation.
pub fn corpus_statistics(
    property: &str,
    field: i32,
    rows: u64,
    words: &[String],
) -> Option<(u64, Vec<Option<WordStatistics>>)> {
    let s = decode(property, field, rows)?;
    let total = s.token_total?;
    Some((total, word_statistics_from(s, words)?))
}
fn word_statistics_from(
    s: FrequencySummary,
    words: &[String],
) -> Option<Vec<Option<WordStatistics>>> {
    let maxima = s.max_tf?;
    if maxima.len() != s.counts.len() {
        return None;
    }
    Some(
        words
            .iter()
            .map(|word| {
                let i = s.terms.iter().position(|t| t == word)?;
                Some(WordStatistics {
                    document_frequency: s.counts[i],
                    max_tf: maxima[i],
                })
            })
            .collect(),
    )
}

/// The property is bound to the field id and the entire immutable row domain.
/// An untracked term is unknown and requires the ordinary posting lookup.
pub fn match_count(
    property: &str,
    field: i32,
    rows: u64,
    terms: &[String],
    all: bool,
) -> Option<u64> {
    if terms.is_empty() {
        return None;
    }
    let summary = decode(property, field, rows)?;
    let mut selected = 0u64;
    for term in terms {
        let index = summary.terms.iter().position(|s| s == term)?;
        if terms.len() == 1 {
            return Some(summary.counts[index]);
        }
        selected |= 1u64.checked_shl(index as u32)?;
    }
    let masks = summary.masks?;
    if masks.len() > MAX_MASKS {
        return None;
    }
    let mut covered = 0u64;
    let mut matched = 0u64;
    for (mask, count) in masks {
        covered = covered.checked_add(count)?;
        if if all {
            mask & selected == selected
        } else {
            mask & selected != 0
        } {
            matched = matched.checked_add(count)?;
        }
    }
    (covered == rows).then_some(matched)
}

enum MaskPredicate {
    All(u128),
    Any(u128),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    AndNot(Box<Self>, Box<Self>),
}
impl MaskPredicate {
    fn prepare(words: &[String], p: &crate::positions::Predicate) -> Option<Self> {
        Self::prepare_words(&words[..words.len().min(64)], p)
    }
    fn prepare_words(words: &[String], p: &crate::positions::Predicate) -> Option<Self> {
        use crate::positions::Predicate as P;
        match p {
            P::All(terms) | P::Any(terms) => {
                if terms.is_empty() {
                    return None;
                }
                let mut mask = 0;
                for term in terms {
                    let i = words.iter().position(|word| word == term)?;
                    mask |= 1u128.checked_shl(i as u32)?;
                }
                Some(if matches!(p, P::All(_)) {
                    Self::All(mask)
                } else {
                    Self::Any(mask)
                })
            }
            P::And(a, b) => Some(Self::And(
                Box::new(Self::prepare_words(words, a)?),
                Box::new(Self::prepare_words(words, b)?),
            )),
            P::AndNot(a, b) => Some(Self::AndNot(
                Box::new(Self::prepare_words(words, a)?),
                Box::new(Self::prepare_words(words, b)?),
            )),
            P::Or(a, b) => Some(Self::Or(
                Box::new(Self::prepare_words(words, a)?),
                Box::new(Self::prepare_words(words, b)?),
            )),
            _ => None,
        }
    }
    fn matches(&self, mask: u64) -> bool {
        self.matches_words(u128::from(mask))
    }
    fn matches_words(&self, mask: u128) -> bool {
        match self {
            Self::All(v) => mask & v == *v,
            Self::Any(v) => mask & v != 0,
            Self::And(a, b) => a.matches_words(mask) && b.matches_words(mask),
            Self::Or(a, b) => a.matches_words(mask) || b.matches_words(mask),
            Self::AndNot(a, b) => a.matches_words(mask) && !b.matches_words(mask),
        }
    }
}

pub fn positional_count(
    property: &str,
    field: i32,
    rows: u64,
    predicate: &crate::positions::Predicate,
) -> Option<u64> {
    use crate::positions::Predicate as P;
    if matches!(predicate, P::Pattern(_) | P::Prefix(_)) {
        let bytes = payload(property)?;
        let summary: FrequencySummary<&serde_json::value::RawValue, &serde_json::value::RawValue> =
            decode_bound(&bytes, field, rows)?;
        let count = match predicate {
            P::Pattern(p) => lexical::lookup(summary.patterns?, p.literal())?,
            P::Prefix(terms) => {
                let [prefix] = terms.as_slice() else {
                    return None;
                };
                lexical::lookup(summary.prefixes?, prefix)?
            }
            _ => return None,
        };
        return (count <= rows).then_some(count);
    }
    if let P::All(terms) | P::Any(terms) = predicate {
        return match_count(property, field, rows, terms, matches!(predicate, P::All(_)));
    }
    if !matches!(predicate, P::And(..) | P::Or(..) | P::AndNot(..)) {
        return None;
    }
    let summary = decode(property, field, rows)?;
    let p = MaskPredicate::prepare(&summary.terms, predicate)?;
    let masks = summary.masks?;
    if masks.len() > MAX_MASKS {
        return None;
    }
    let mut covered = 0u64;
    let mut matched = 0u64;
    for (mask, count) in masks {
        covered = covered.checked_add(count)?;
        if p.matches(mask) {
            matched = matched.checked_add(count)?
        }
    }
    (covered == rows).then_some(matched)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn every_group_contributes_and_missing_terms_remain_unknown() {
        let mut builder = FrequencyBuilder::default();
        for group in [
            vec![""],
            vec!["ERROR and failed", "failed", "failed"],
            vec!["", "error error", "newterm"],
        ] {
            builder.add_group(&InvertedIndex::from_rows(group));
        }
        let s = builder.finish(4).unwrap();
        let query = |words: &[&str], all| {
            match_count(
                &s,
                4,
                7,
                &words.iter().map(|w| w.to_string()).collect::<Vec<_>>(),
                all,
            )
        };
        assert_eq!(query(&["failed"], true), Some(3));
        assert_eq!(query(&["error"], true), Some(2));
        assert_eq!(query(&["error", "failed"], true), Some(1));
        assert_eq!(query(&["error", "failed"], false), Some(4));
        assert_eq!(query(&["newterm"], true), None);
        assert_eq!(match_count(&s, 5, 7, &["error".into()], true), None);
        assert_eq!(match_count(&s, 4, 8, &["error".into()], true), None);
        let corrupt = format!("00000000.{}", s.split_once('.').unwrap().1);
        assert_eq!(match_count(&corrupt, 4, 7, &["error".into()], true), None);
    }
}
