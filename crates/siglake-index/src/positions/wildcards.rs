//! Bounded distinct-row counts for frequent whole-word patterns.
//! Every source word contributes, including words first seen in later groups.
use super::Occurrences;
use crate::frequent::FrequencyBuilder;
use std::collections::{BTreeMap, BTreeSet, HashMap};
pub(super) fn enabled() -> bool {
    static E: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *E.get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_PATTERN_SUMMARIES").is_ok_and(|v| v == "1"))
}
fn candidates(terms: &HashMap<String, Occurrences>) -> BTreeMap<String, u64> {
    let mut ranked: Vec<_> = terms.iter().filter(|(t, _)| t.len() <= 40).collect();
    let rank = |a: &(&String, &Occurrences), b: &(&String, &Occurrences)| {
        b.1.documents.cmp(&a.1.documents).then_with(|| a.0.cmp(b.0))
    };
    if ranked.len() > 256 {
        ranked.select_nth_unstable_by(256, rank);
        ranked.truncate(256);
    }
    ranked.sort_unstable_by(rank);
    let (mut suff, mut one) = (BTreeSet::new(), BTreeSet::new());
    let mut inner: HashMap<&str, u64> = HashMap::new();
    for (word, occurrences) in ranked {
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
            *inner.entry(fragment).or_default() += u64::from(occurrences.documents);
        }
        if (3..=10).contains(&n) {
            for i in 0..n {
                if one.len() < 384 {
                    one.insert(format!("{}?{}", &word[..bounds[i]], &word[bounds[i + 1]..]));
                }
            }
        }
    }
    let mut fragments: Vec<_> = inner.into_iter().collect();
    let rank = |a: &(&str, u64), b: &(&str, u64)| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0));
    if fragments.len() > 768 {
        fragments.select_nth_unstable_by(768, rank);
        fragments.truncate(768);
    }
    suff.into_iter()
        .chain(fragments.into_iter().map(|(word, _)| format!("*{word}*")))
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
    let mut matches = vec![Vec::<&Occurrences>::new(); patterns.len()];
    let mut offsets = Vec::new();
    for (term, data) in terms {
        offsets.clear();
        offsets.extend(term.char_indices().map(|(i, _)| i));
        offsets.push(term.len());
        let n = offsets.len() - 1;
        let mut append = |id: Option<&usize>| {
            if let Some(&i) = id {
                if matches[i].last().is_none_or(|v| !std::ptr::eq(*v, data)) {
                    matches[i].push(data);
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
    for (i, (sum, hits)) in patterns.values_mut().zip(matches).enumerate() {
        if let [single] = hits.as_slice() {
            *sum += u64::from(single.documents);
            continue;
        }
        let epoch = i as u16 + 1;
        for data in hits {
            for &(row, _) in &data.points {
                let m = &mut marked[row as usize];
                if *m != epoch {
                    *m = epoch;
                    *sum += weights.map_or(1, |w| u64::from(w[row as usize]));
                }
            }
        }
    }
}
