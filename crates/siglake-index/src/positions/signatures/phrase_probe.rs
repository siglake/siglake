//! Bound a full phrase by the contiguous indexed portions that each matching row must contain.
use super::{Corpus, Hit, RankQuery, Signatures, TopK};

impl Signatures {
    /// Candidate scores are ceilings. Recheck the complete phrase on the original
    /// projected text before accepting a winner. The second result bounds both
    /// unrepresented rows and representatives outside the requested read budget.
    pub fn phrase_probe(
        &self,
        query: &RankQuery,
        corpus: &Corpus,
        file: usize,
        budget: usize,
    ) -> Option<(Vec<Hit>, Option<Hit>)> {
        let RankQuery::Phrase(terms) = query else {
            return None;
        };
        if budget == 0 || budget > 1024 || terms.len() > 64 || self.gap_depth == 0 {
            return None;
        }
        let ids: Vec<_> = terms
            .iter()
            .map(|word| {
                self.words
                    .iter()
                    .position(|w| w == word)
                    .map_or(0, |i| (i + 1) as u16)
            })
            .collect();
        if !ids.contains(&0) {
            return None;
        }
        let anchors: Vec<_> = ids
            .split(|id| *id == 0)
            .filter(|part| !part.is_empty())
            .collect();
        if !anchors.iter().any(|a| a.len() >= 2) {
            return None;
        }
        let mut candidates = TopK::new(budget + 1);
        let mut unseen = None;
        for (seq, members) in &self.entries {
            let mut frequency = u32::MAX;
            for anchor in &anchors {
                let matches = seq
                    .windows(anchor.len())
                    .filter(|part| part == anchor)
                    .count();
                frequency = frequency.min(matches as u32);
                if frequency == 0 {
                    break;
                }
            }
            if frequency == 0 {
                continue;
            }
            let score = query.score_ceiling(corpus, false, &|_| frequency)?;
            for &row in &members.examples {
                let hit = Hit { file, row, score };
                if candidates.cutoff().is_some_and(|cut| hit <= cut) {
                    break;
                }
                candidates.offer(hit);
            }
            if members.count > members.examples.len() as u64 {
                let row = members.examples.last()?.checked_add(1)?;
                unseen = unseen.max(Some(Hit { file, row, score }));
            }
        }
        let mut hits = candidates.into_sorted();
        if hits.len() > budget {
            unseen = unseen.max(hits.pop());
        }
        Some((hits, unseen))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::positions::signatures::Members;

    #[test]
    fn invisible_terms_require_verification_and_unseen_ties_bound_the_result() {
        let query = RankQuery::Phrase(vec!["read".into(), "error".into(), "503".into()]);
        let corpus = Corpus {
            documents: 5,
            tokens: 22,
            document_frequency: ["read", "error", "503"].map(|w| (w.to_owned(), 3)).into(),
        };
        let summary = Signatures {
            partition: None,
            gap_depth: 1,
            token_total: Some(22),
            words: vec!["read".into(), "error".into()],
            rows: 5,
            entries: vec![
                (
                    vec![1, 2, 0, 1, 2],
                    Members {
                        count: 3,
                        examples: vec![0, 2],
                    },
                ),
                (
                    vec![1, 0, 2],
                    Members {
                        count: 2,
                        examples: vec![1, 4],
                    },
                ),
            ],
        };
        let (hits, remaining) = summary.phrase_probe(&query, &corpus, 0, 1).unwrap();
        assert_eq!(hits.iter().map(|h| h.row).collect::<Vec<_>>(), [0]);
        assert_eq!(remaining.unwrap().row, 2);
        let (hits, remaining) = summary.phrase_probe(&query, &corpus, 0, 2).unwrap();
        assert_eq!(hits.iter().map(|h| h.row).collect::<Vec<_>>(), [0, 2]);
        assert_eq!(remaining.unwrap().row, 3);
        assert_eq!(
            hits[0].score,
            query.score_ceiling(&corpus, false, &|_| 2).unwrap()
        );
        let independent = RankQuery::phrase("read 503 error").unwrap();
        assert!(summary.phrase_probe(&independent, &corpus, 0, 2).is_none());
    }
}
