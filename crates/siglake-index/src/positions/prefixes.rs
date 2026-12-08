//! Track a bounded set of frequent Unicode word prefixes over the complete
//! dictionary of every group, including new words first encountered later.
use super::Occurrences;
use crate::frequent::FrequencyBuilder;
use std::collections::{BTreeMap, HashMap};
pub(super) fn enabled() -> bool {
    static V: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *V.get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_PREFIX_SUMMARIES").is_ok_and(|v| v == "1"))
}
const MAX_PREFIX_RANGES: usize = 384;

#[derive(Clone, Copy)]
struct PrefixRange<'a> {
    prefix: &'a str,
    first: usize,
    last: usize,
    weight: u64,
}

impl PrefixRange<'_> {
    fn priority(&self) -> (std::cmp::Reverse<u64>, usize, usize) {
        (std::cmp::Reverse(self.weight), self.first, self.last)
    }
}

fn candidates(ordered: &[(&str, &Occurrences)]) -> BTreeMap<String, u64> {
    // At a fixed length, prefixes are distinct contiguous dictionary ranges.
    // A globally selected range must be among the best at each of its lengths.
    let mut shortlist = Vec::new();
    let mut ranges: Vec<PrefixRange> = Vec::new();
    for length in 3..=6 {
        for (i, &(word, occurrences)) in ordered.iter().enumerate() {
            let Some((end, ch)) = word.char_indices().nth(length - 1) else {
                continue;
            };
            let prefix = &word[..end + ch.len_utf8()];
            if let Some(previous) = ranges.last_mut() {
                if previous.prefix == prefix {
                    previous.last = i;
                    previous.weight += u64::from(occurrences.documents);
                    continue;
                }
            }
            ranges.push(PrefixRange {
                prefix,
                first: i,
                last: i,
                weight: u64::from(occurrences.documents),
            });
        }
        if ranges.len() > MAX_PREFIX_RANGES {
            ranges.select_nth_unstable_by_key(MAX_PREFIX_RANGES, PrefixRange::priority);
            ranges.truncate(MAX_PREFIX_RANGES);
        }
        shortlist.append(&mut ranges);
    }

    shortlist.sort_unstable_by_key(PrefixRange::priority);
    shortlist
        .chunk_by(|a, b| a.first == b.first && a.last == b.last)
        .take(MAX_PREFIX_RANGES)
        .flatten()
        .map(|range| (range.prefix.to_owned(), 0))
        .collect()
}

pub(super) fn add(
    summary: &mut FrequencyBuilder,
    terms: &HashMap<String, Occurrences>,
    rows: u32,
    weights: Option<&[u32]>,
) {
    let mut ordered: Vec<_> = terms.iter().map(|(k, v)| (k.as_str(), v)).collect();
    ordered.sort_unstable_by_key(|e| e.0);
    let counts = summary
        .prefix_counts
        .get_or_insert_with(|| candidates(&ordered));
    let mut marked = vec![0u16; rows as usize];
    let mut previous = None;
    for (epoch, (prefix, count)) in counts.iter_mut().enumerate() {
        let first = ordered.partition_point(|&(word, _)| word < prefix.as_str());
        let scan = &ordered[first..];
        let n = scan.partition_point(|&(word, _)| word.starts_with(prefix.as_str()));
        // Re-evaluate the range in every group. A new word can distinguish
        // two prefixes that selected the same rows in earlier groups.
        if let Some((lo, len, total)) = previous {
            if lo == first && len == n {
                *count += total;
                continue;
            }
        }
        let total = if n == 1 {
            u64::from(scan[0].1.documents)
        } else {
            let mut total = 0;
            let stamp = epoch as u16 + 1;
            for (_, data) in &scan[..n] {
                for &(row, _) in &data.points {
                    let marker = &mut marked[row as usize];
                    if *marker != stamp {
                        *marker = stamp;
                        total += weights.map_or(1, |w| u64::from(w[row as usize]));
                    }
                }
            }
            total
        };
        previous = Some((first, n, total));
        *count += total;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn initially_identical_prefix_ranges_can_diverge_in_later_groups() {
        let mut counts = FrequencyBuilder::default();
        let groups = [
            vec![("planets", 0), ("planetary", 1)],
            vec![("plane", 0), ("planetary", 1), ("planets", 1)],
        ];
        for words in groups {
            let mut terms = HashMap::<String, Occurrences>::new();
            for (word, row) in words {
                terms.entry(word.into()).or_default().push(row, 0);
            }
            add(&mut counts, &terms, 2, None);
        }
        let values = counts.prefix_counts.unwrap();
        assert_eq!(values["plane"], 4);
        assert_eq!(values["planet"], 3);
    }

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
