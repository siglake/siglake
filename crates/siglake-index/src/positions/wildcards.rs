//! Bounded distinct-row counts for frequent whole-word patterns.
//! Every source word contributes, including words first seen in later groups.
use super::Occurrences;
use crate::frequent::FrequencyBuilder;
use std::collections::{BTreeMap, BTreeSet, HashMap};
pub(super) fn enabled() -> bool {
    static E: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *E.get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_PATTERN_SUMMARIES").is_ok_and(|v| v == "1"))
}
const MAX_SEED_WORDS: usize = 512;
const MAX_INFIX_FAMILIES: usize = 384;
const MAX_INFIX_PATTERNS: usize = 2048;

fn candidates(terms: &HashMap<String, Occurrences>) -> BTreeMap<String, u64> {
    let mut ranked: Vec<_> = terms.iter().filter(|(t, _)| t.len() <= 40).collect();
    let rank = |a: &(&String, &Occurrences), b: &(&String, &Occurrences)| {
        b.1.documents.cmp(&a.1.documents).then_with(|| a.0.cmp(b.0))
    };
    if ranked.len() > MAX_SEED_WORDS {
        ranked.select_nth_unstable_by(MAX_SEED_WORDS, rank);
        ranked.truncate(MAX_SEED_WORDS);
    }
    ranked.sort_unstable_by(rank);
    let (mut suff, mut one) = (BTreeSet::new(), BTreeSet::new());
    let mut inner: HashMap<&str, Vec<usize>> = HashMap::new();
    for (id, &(word, _)) in ranked.iter().enumerate() {
        let bounds: Vec<_> = word
            .char_indices()
            .map(|(i, _)| i)
            .chain([word.len()])
            .collect();
        let n = bounds.len() - 1;
        for len in 3..=5.min(n) {
            if suff.len() < 192 {
                suff.insert(format!("*{}", &word[bounds[n - len]..]));
            }
        }
        // Rank substrings across all candidate words. A fragment shared by
        // many inflections can be frequent even when none of them leads alone.
        let mut fragments = BTreeSet::new();
        for len in 3..=4.min(n) {
            for i in 0..=n - len {
                fragments.insert(&word[bounds[i]..bounds[i + len]]);
            }
        }
        for fragment in fragments {
            inner.entry(fragment).or_default().push(id);
        }
        if (3..=10).contains(&n) {
            for i in 0..n {
                if one.len() < 384 {
                    one.insert(format!("{}?{}", &word[..bounds[i]], &word[bounds[i + 1]..]));
                }
            }
        }
    }
    // Rank distinct sets of seed words so multiple possible spellings of
    // the same match do not consume independent frequency slots.
    let mut families: BTreeMap<Vec<usize>, Vec<&str>> = BTreeMap::new();
    for (fragment, words) in inner {
        families.entry(words).or_default().push(fragment);
    }
    let mut families: Vec<_> = families
        .into_iter()
        .map(|(words, mut spellings)| {
            spellings.sort_unstable();
            let weight: u64 = words
                .iter()
                .map(|&id| u64::from(ranked[id].1.documents))
                .sum();
            (std::cmp::Reverse(weight), spellings)
        })
        .collect();
    families.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1[0].cmp(b.1[0])));
    let infixes = families
        .into_iter()
        .take(MAX_INFIX_FAMILIES)
        .flat_map(|(_, spellings)| spellings.into_iter().take(16))
        .take(MAX_INFIX_PATTERNS);
    suff.into_iter()
        .chain(infixes.map(|word| format!("*{word}*")))
        .chain(one)
        .map(|p| (p, 0u64))
        .collect()
}

pub(super) fn add(
    summary: &mut FrequencyBuilder,
    terms: &HashMap<String, Occurrences>,
    rows: u32,
    weights: Option<&[u32]>,
) {
    let patterns = summary
        .pattern_counts
        .get_or_insert_with(|| candidates(terms));
    let mut suffix = HashMap::new();
    let mut inner = HashMap::new();
    let mut one = HashMap::new();
    for (i, p) in patterns.keys().enumerate() {
        if let Some(s) = p.strip_prefix('*') {
            if let Some(s) = s.strip_suffix('*') {
                inner.insert(s, i);
            } else {
                suffix.insert(s, i);
            }
        } else if let Some(parts) = p.split_once('?') {
            one.insert(parts, i);
        }
    }
    let mut matches = vec![Vec::<usize>::new(); patterns.len()];
    let mut occurrences = Vec::with_capacity(terms.len());
    let mut offsets = Vec::new();
    for (word_id, (term, data)) in terms.iter().enumerate() {
        occurrences.push(data);
        offsets.clear();
        offsets.extend(term.char_indices().map(|(i, _)| i));
        offsets.push(term.len());
        let n = offsets.len() - 1;
        let mut append = |id: Option<&usize>| {
            if let Some(&i) = id {
                if matches[i].last() != Some(&word_id) {
                    matches[i].push(word_id);
                }
            }
        };
        for len in 3..=5.min(n) {
            append(suffix.get(&term[offsets[n - len]..]));
        }
        for len in 3..=4.min(n) {
            for i in 0..=n - len {
                append(inner.get(&term[offsets[i]..offsets[i + len]]));
            }
        }
        if (3..=10).contains(&n) {
            for i in 0..n {
                append(one.get(&(&term[..offsets[i]], &term[offsets[i + 1]..])));
            }
        }
    }
    let mut marked = vec![0u16; rows as usize];
    let mut unions = HashMap::<&[usize], u64>::new();
    for (i, (sum, hits)) in patterns.values_mut().zip(&matches).enumerate() {
        if hits.is_empty() {
            continue;
        }
        if let [single] = hits.as_slice() {
            *sum += u64::from(occurrences[*single].documents);
            continue;
        }
        // Match against this group's complete vocabulary before sharing a
        // physical-row union. Later groups may introduce different words.
        *sum += *unions.entry(hits).or_insert_with(|| {
            let mut total = 0;
            let epoch = i as u16 + 1;
            for &id in hits {
                for &(row, _) in &occurrences[id].points {
                    let marker = &mut marked[row as usize];
                    if *marker != epoch {
                        *marker = epoch;
                        total += weights.map_or(1, |w| u64::from(w[row as usize]));
                    }
                }
            }
            total
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initially_shared_infixes_count_each_later_group_separately() {
        let mut summary = FrequencyBuilder::default();
        for words in [
            vec![("northland", 0), ("northern", 1)],
            vec![("berth", 0), ("northland", 1), ("earth", 1)],
        ] {
            let mut terms = HashMap::<String, Occurrences>::new();
            for (word, row) in words {
                terms.entry(word.into()).or_default().push(row, 0);
            }
            add(&mut summary, &terms, 2, None);
        }
        let values = summary.pattern_counts.unwrap();
        assert_eq!(values["*orth*"], 3);
        assert_eq!(values["*rth*"], 4);
    }
}
