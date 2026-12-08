//! Track a bounded set of frequent Unicode word prefixes over the complete
//! dictionary of every group, including new words first encountered later.
use super::Occurrences;
use crate::frequent::FrequencyBuilder;
use std::collections::{BTreeMap, HashMap};
pub(super) fn enabled() -> bool {
    static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *V.get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_PREFIX_SUMMARIES").is_ok_and(|v| v == "1"))
}
const MAX_PREFIXES: usize = 256;
pub(super) fn add(
    summary: &mut FrequencyBuilder,
    terms: &HashMap<String, Occurrences>,
    rows: u32,
    weights: Option<&[u32]>,
) {
    let mut ordered: Vec<_> = terms.iter().map(|(k, v)| (k.as_str(), v)).collect();
    if summary.prefix_counts.is_none() {
        let mut seeds = BTreeMap::new();
        for &(word, entry) in &ordered {
            // Each candidate's heaviest word is a lower bound on its frequency.
            for (i, (start, c)) in word.char_indices().take(6).enumerate().skip(1) {
                let prefix = &word[..start + c.len_utf8()];
                if i >= 2 && prefix.len() <= 36 {
                    let frequency = seeds.entry(prefix).or_insert(0);
                    *frequency = (*frequency).max(entry.documents);
                }
            }
        }
        let mut candidates: Vec<_> = seeds.into_iter().collect();
        let rank = |a: &(&str, u32), b: &(&str, u32)| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0));
        if candidates.len() > MAX_PREFIXES {
            candidates.select_nth_unstable_by(MAX_PREFIXES, rank);
            candidates.truncate(MAX_PREFIXES);
        }
        summary.prefix_counts = Some(
            candidates
                .into_iter()
                .map(|(s, _)| (s.to_owned(), 0u64))
                .collect(),
        );
    }
    ordered.sort_unstable_by_key(|e| e.0);
    let mut marked = vec![0u16; rows as usize];
    for (epoch, (prefix, count)) in summary
        .prefix_counts
        .as_mut()
        .unwrap()
        .iter_mut()
        .enumerate()
    {
        let first = ordered.partition_point(|&(word, _)| word < prefix.as_str());
        let scan = &ordered[first..];
        let n = scan.partition_point(|&(word, _)| word.starts_with(prefix.as_str()));
        if n == 1 {
            *count += u64::from(scan[0].1.documents);
            continue;
        }
        let epoch = epoch as u16 + 1;
        for (_, data) in &scan[..n] {
            for &(row, _) in &data.points {
                let marker = &mut marked[row as usize];
                if *marker != epoch {
                    *marker = epoch;
                    *count += weights.map_or(1, |w| u64::from(w[row as usize]));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn prefixes_cover_later_terms_weight_duplicates_and_deduplicate_shared_rows() {
        let mut summary = FrequencyBuilder::default();
        for input in [
            vec![
                ("Éclair", "éclair"),
                ("clair", "clair"),
                ("éclair", "éclat"),
            ],
            vec![("école", "écoute"), ("Éclair", "éclore"), ("", "")],
        ] {
            let mut terms: HashMap<String, Occurrences> = HashMap::new();
            for (r, pair) in input.into_iter().enumerate() {
                for (pos, word) in [pair.0, pair.1].into_iter().enumerate() {
                    if !word.is_empty() {
                        terms
                            .entry(word.to_lowercase())
                            .or_default()
                            .push(r as u32, pos as u32);
                    }
                }
            }
            add(&mut summary, &terms, 3, None);
        }
        assert_eq!(summary.prefix_counts.unwrap()["écl"], 3);
    }
}
