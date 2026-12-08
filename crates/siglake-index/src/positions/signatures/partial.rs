//! Prove that rows containing an unrepresented positive term cannot change a top-k.
use super::{Corpus, Hit, RankQuery, Signatures};

impl Signatures {
    /// Rank a disjunction with incomplete sequence coverage when complete sparse
    /// term statistics rule out every unseen competitor. A positive co-occurrence
    /// answer may be approximate. A negative must cover the whole source file.
    pub fn bounded_word_union(
        &self,
        query: &RankQuery,
        corpus: &Corpus,
        file: usize,
        k: usize,
        maximum: impl Fn(&str) -> Option<u32>,
        may_cooccur: impl Fn(&str, &str) -> bool,
    ) -> Option<Vec<Hit>> {
        let RankQuery::Boolean {
            required,
            optional,
            excluded,
            minimum_optional,
        } = query
        else {
            return None;
        };
        if !required.is_empty() || !excluded.is_empty() || optional.len() > 16 || k == 0 {
            return None;
        }
        let mut known = Vec::new();
        let mut unknown = Vec::new();
        for clause in optional {
            let RankQuery::Word(word) = clause else {
                return None;
            };
            if let Some(index) = self.words.iter().position(|w| w == word) {
                known.push((word.as_str(), (index + 1) as u16));
            } else {
                unknown.push((word.as_str(), maximum(word)?));
            }
        }
        if unknown.is_empty() || known.is_empty() || *minimum_optional > known.len() {
            return None;
        }
        let visible = RankQuery::Boolean {
            required: vec![],
            optional: known
                .iter()
                .map(|(w, _)| RankQuery::Word((*w).to_owned()))
                .collect(),
            excluded: vec![],
            minimum_optional: *minimum_optional,
        };
        let hits = self.top_k(&visible, &visible.lookups(), corpus, file, k)?;
        if unknown.iter().all(|(_, tf)| *tf == 0) {
            return Some(hits);
        }
        if hits.len() < k {
            return None;
        }
        let cutoff = hits.last()?;
        // A true score can differ from the visible score only on a row with at
        // least one missing term. For each such term, test all compatible exact
        // sequences, preserving the physical tie order on equal scores.
        for &(anchor, tf) in &unknown {
            if tf == 0 {
                continue;
            }
            let allowed: Vec<_> = known.iter().map(|&(w, _)| may_cooccur(anchor, w)).collect();
            let other: Vec<_> = unknown
                .iter()
                .map(|&(w, n)| {
                    (
                        w,
                        if w == anchor || may_cooccur(anchor, w) {
                            n
                        } else {
                            0
                        },
                    )
                })
                .collect();
            for (sequence, member) in &self.entries {
                let mut counts = [0u32; 16];
                for (n, &(_, id)) in known.iter().enumerate() {
                    counts[n] = sequence.iter().filter(|&&token| token == id).count() as u32;
                }
                if allowed
                    .iter()
                    .zip(counts)
                    .any(|(&allowed, tf)| !allowed && tf != 0)
                {
                    continue;
                }
                let score = query.score_ceiling(corpus, false, &|word| {
                    if let Some(n) = known.iter().position(|&(w, _)| w == word) {
                        counts[n]
                    } else {
                        other
                            .iter()
                            .find(|&&(w, _)| w == word)
                            .map_or(u32::MAX, |v| v.1)
                    }
                })?;
                let best = Hit {
                    score,
                    file,
                    row: *member.examples.first()?,
                };
                if best >= *cutoff {
                    return None;
                }
            }
        }
        Some(hits)
    }
}

#[cfg(test)]
mod tests {
    use super::super::Members;
    use super::*;

    fn summary(explicit: bool) -> Signatures {
        let words = if explicit {
            vec!["alpha", "beta", "rare"]
        } else {
            vec!["alpha", "beta"]
        };
        let physical = |row| Members {
            count: 1,
            examples: vec![row],
        };
        Signatures {
            partition: None,
            gap_depth: 4,
            token_total: Some(5),
            words: words.into_iter().map(str::to_owned).collect(),
            rows: 3,
            entries: vec![
                (vec![1, 2], physical(0)),
                (vec![1], physical(1)),
                (if explicit { vec![3] } else { vec![] }, physical(2)),
            ],
        }
    }
    #[test]
    fn disjoint_words_certify_the_score_and_ambiguous_words_defer() {
        let query = RankQuery::Boolean {
            required: vec![],
            excluded: vec![],
            minimum_optional: 1,
            optional: ["alpha", "beta", "rare"]
                .into_iter()
                .map(|w| RankQuery::Word(w.into()))
                .collect(),
        };
        let corpus = Corpus {
            documents: 3,
            tokens: 5,
            document_frequency: [("alpha".into(), 2), ("beta".into(), 1), ("rare".into(), 1)]
                .into_iter()
                .collect(),
        };
        let full = summary(true)
            .top_k(&query, &query.lookups(), &corpus, 0, 1)
            .unwrap();
        let partial = summary(false);
        let hits = partial
            .bounded_word_union(&query, &corpus, 0, 1, |_| Some(1), |_, _| false)
            .unwrap();
        assert_eq!(hits, full);
        assert!(partial
            .bounded_word_union(&query, &corpus, 0, 1, |_| Some(1), |_, _| true)
            .is_none());
        assert!(partial
            .bounded_word_union(&query, &corpus, 0, 1, |_| None, |_, _| false)
            .is_none());
    }
}
