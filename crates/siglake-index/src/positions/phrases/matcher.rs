//! Match recurring phrases using dictionary symbols shared by all stored groups.
use super::Occurrences;
use aho_corasick::AhoCorasick;
use std::collections::HashMap;

#[derive(Clone, Copy, Default)]
struct Word {
    symbol: [u8; 2],
    anchor: u64,
}

pub(super) struct Matcher {
    words: HashMap<String, Word>,
    phrases: AhoCorasick,
}

impl Matcher {
    pub(super) fn new(sequences: &[String], anchors: &[String]) -> Option<Self> {
        let mut words = HashMap::<String, Word>::new();
        let mut patterns = Vec::with_capacity(sequences.len());
        for sequence in sequences {
            let mut pattern = Vec::new();
            for word in sequence.split(' ') {
                let next = words.len() + 1;
                let value = if let Some(value) = words.get(word) {
                    *value
                } else {
                    if next >= 1 << 14 {
                        return None;
                    }
                    // A leading byte can never match a trailing byte or an unknown symbol.
                    let value = Word {
                        symbol: [0x80 | (next >> 7) as u8, (next & 0x7f) as u8],
                        anchor: 0,
                    };
                    words.insert(word.to_owned(), value);
                    value
                };
                pattern.extend_from_slice(&value.symbol);
            }
            patterns.push(pattern);
        }
        for (i, word) in anchors.iter().enumerate() {
            words.entry(word.clone()).or_default().anchor = 1u64.checked_shl(i as u32)?;
        }
        Some(Self {
            words,
            phrases: AhoCorasick::new(patterns).ok()?,
        })
    }

    pub(super) fn encode_group(
        &self,
        terms: &HashMap<String, Occurrences>,
        starts: &[usize],
    ) -> (Vec<[u8; 2]>, Vec<u64>) {
        let mut symbols = vec![[0, 0]; *starts.last().unwrap_or(&0)];
        let mut masks = vec![0; starts.len().saturating_sub(1)];
        for (term, occurrences) in terms {
            let Some(word) = self.words.get(term) else {
                continue;
            };
            for &(row, position) in &occurrences.points {
                let row = row as usize;
                symbols[starts[row] + position as usize] = word.symbol;
                masks[row] |= word.anchor;
            }
        }
        (symbols, masks)
    }

    pub(super) fn matches<'a>(&'a self, row: &'a [[u8; 2]]) -> impl Iterator<Item = usize> + 'a {
        self.phrases
            .find_overlapping_iter(row.as_flattened())
            .map(|m| m.pattern().as_usize())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbol_boundaries_unknowns_and_anchor_only_words_survive_encoding() {
        let mut sequences = vec!["éclair ok".to_string(), "ok ok".to_string()];
        sequences.extend((0..300).map(|i| format!("word{i} éclair")));
        let m = Matcher::new(&sequences, &["ok".into(), "only".into()]).unwrap();
        let mut terms = HashMap::<String, Occurrences>::new();
        let rows = [
            vec!["only", "word299", "éclair", "ok", "ok"],
            vec!["éclair", "other", "ok", "only", "ok"],
        ];
        for (r, words) in rows.iter().enumerate() {
            for (p, word) in words.iter().enumerate() {
                terms
                    .entry((*word).into())
                    .or_default()
                    .push(r as u32, p as u32);
            }
        }
        let (symbols, masks) = m.encode_group(&terms, &[0, 5, 10]);
        assert_eq!(masks, [3, 3]);
        assert_eq!(m.matches(&symbols[..5]).collect::<Vec<_>>(), [301, 0, 1]);
        assert_eq!(m.matches(&symbols[5..]).count(), 0);
    }
}
