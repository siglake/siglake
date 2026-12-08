//! A bounded summary of exact document frequencies and common term combinations.
//! The first populated row group selects candidates. Every subsequent group
//! contributes to those same candidates, including rows with no indexed words.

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
const MAX_BYTES: usize = 32 * 1024;
const MAX_TERMS: usize = 512;
const MASK_TERMS: usize = 64;
const MAX_MASKS: usize = 512;

#[derive(Clone, Debug, Default)]
pub struct FrequencyBuilder {
    terms: Vec<String>,
    counts: Vec<u64>,
    masks: Option<BTreeMap<u64, u64>>,
    rows: u64,
}

impl FrequencyBuilder {
    pub fn add_group(&mut self, group: &InvertedIndex) {
        let n = group.n_rows();
        if self.terms.is_empty() && group.n_terms() != 0 {
            let mut ranked: Vec<_> = group.terms().filter(|(term, _)| term.len() <= 80).collect();
            let rank = |a: &(&str, &[u32]), b: &(&str, &[u32])| {
                b.1.len().cmp(&a.1.len()).then_with(|| a.0.cmp(b.0))
            };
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
        let mut row_masks = self.masks.as_ref().map(|_| vec![0u64; n as usize]);
        for (i, term) in self.terms.iter().enumerate() {
            let Some(postings) = group.postings.get(term) else {
                continue;
            };
            self.counts[i] += postings.len() as u64;
            if let Some(masks) = row_masks.as_mut().filter(|_| i < MASK_TERMS) {
                for &row in postings {
                    masks[row as usize] |= 1u64 << i;
                }
            }
        }
        if let (Some(counts), Some(row_masks)) = (&mut self.masks, row_masks) {
            for mask in row_masks {
                *counts.entry(mask).or_default() += 1;
                if counts.len() > MAX_MASKS {
                    self.masks = None;
                    break;
                }
            }
        }
        self.rows += u64::from(n);
    }

    pub fn finish(self, field: i32) -> Option<String> {
        if self.terms.is_empty() || field <= 0 {
            return None;
        }
        let summary = FrequencySummary {
            field,
            rows: self.rows,
            terms: self.terms,
            counts: self.counts,
            masks: self.masks.map(|m| m.into_iter().collect()),
        };
        let bytes = serde_json::to_vec(&summary).ok()?;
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
struct FrequencySummary {
    field: i32,
    rows: u64,
    terms: Vec<String>,
    counts: Vec<u64>,
    masks: Option<Vec<(u64, u64)>>,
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
    if terms.is_empty() || property.len() > MAX_BYTES * 2 {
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
    let summary: FrequencySummary = serde_json::from_slice(&bytes).ok()?;
    if summary.field != field
        || summary.rows != rows
        || summary.terms.len() > MAX_TERMS
        || summary.terms.len() != summary.counts.len()
        || summary.counts.iter().any(|&n| n > rows)
    {
        return None;
    }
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
