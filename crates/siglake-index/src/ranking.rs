//! Exact block-level BM25 and bounded top-k over immutable word positions.
use crate::positions::{PostingBlock, RankPostingBlock, WordLookup};
use siglake_bloom::full_text::{fold, words};
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RankQuery {
    Word(String),
    Phrase(Vec<String>),
    Prefix(String),
    Boolean {
        #[serde(default)]
        required: Vec<Self>,
        #[serde(default)]
        optional: Vec<Self>,
        #[serde(default)]
        excluded: Vec<Self>,
        #[serde(default)]
        minimum_optional: usize,
    },
}

impl RankQuery {
    /// Validate literal word boundaries and make the positional index keys.
    pub fn normalized(&self) -> Option<Self> {
        fn one(raw: &str) -> Option<String> {
            if raw.is_empty() || !raw.chars().all(char::is_alphanumeric) {
                return None;
            }
            Some(fold(raw).into_owned())
        }
        let list = |q: &[Self]| q.iter().map(Self::normalized).collect::<Option<Vec<_>>>();
        Some(match self {
            Self::Word(t) => Self::Word(one(t)?),
            Self::Prefix(t) => Self::Prefix(one(t)?),
            Self::Phrase(t) if !t.is_empty() => {
                Self::Phrase(t.iter().map(|s| one(s)).collect::<Option<Vec<_>>>()?)
            }
            Self::Phrase(_) => return None,
            Self::Boolean {
                required,
                optional,
                excluded,
                minimum_optional,
            } => Self::Boolean {
                required: list(required)?,
                optional: list(optional)?,
                excluded: list(excluded)?,
                minimum_optional: *minimum_optional,
            },
        })
    }

    /// A purely negative or optional expression may match a row with no
    /// requested word. Such a row must participate in document filtering.
    fn matches_without_words(&self) -> bool {
        match self {
            Self::Boolean {
                required,
                optional,
                excluded,
                minimum_optional,
            } => {
                required.iter().all(Self::matches_without_words)
                    && !excluded.iter().any(Self::matches_without_words)
                    && optional
                        .iter()
                        .filter(|q| q.matches_without_words())
                        .count()
                        >= *minimum_optional
            }
            _ => false,
        }
    }

    /// Sorted file ordinals containing every possible match. Exact scoring
    /// is still applied after evaluating other fields on these candidates.
    pub fn candidate_ordinals(&self, block: &PostingBlock) -> Option<Vec<u64>> {
        let end = block.first_row.checked_add(u64::from(block.rows))?;
        if self.matches_without_words() {
            return Some((block.first_row..end).collect());
        }
        let mut seen = vec![false; block.rows as usize];
        for postings in checked_terms(block)?.values() {
            for ordinal in *postings {
                seen[(*ordinal / block.stride) as usize] = true;
            }
        }
        Some(
            seen.into_iter()
                .zip(block.first_row..end)
                .filter_map(|(hit, row)| hit.then_some(row))
                .collect(),
        )
    }

    pub fn ranked_candidate_ordinals(&self, block: &RankPostingBlock) -> Option<Vec<u64>> {
        let pos = &block.positions;
        let Some(classes) = block.physical_classes.as_deref() else {
            return self.candidate_ordinals(pos);
        };
        if self.matches_without_words() {
            return Some(
                (pos.first_row..pos.first_row.checked_add(classes.len() as u64)?).collect(),
            );
        }
        let mut candidate = vec![false; pos.rows as usize];
        for class in self.candidate_ordinals(pos)? {
            *candidate.get_mut(usize::try_from(class.checked_sub(pos.first_row)?).ok()?)? = true;
        }
        let mut rows = Vec::new();
        for (i, &class) in classes.iter().enumerate() {
            if *candidate.get(class as usize)? {
                rows.push(pos.first_row.checked_add(i as u64)?);
            }
        }
        Some(rows)
    }

    /// Upper bound for any row in a file, using the same score expression
    /// and a proven maximum frequency for each word. A phrase cannot occur
    /// more often than its least frequent constituent.
    pub fn score_ceiling(
        &self,
        corpus: &Corpus,
        lengths: bool,
        maximum: &impl Fn(&str) -> u32,
    ) -> Option<f64> {
        match self {
            Self::Word(term) => {
                Self::ceiling_terms(std::slice::from_ref(term), corpus, lengths, maximum)
            }
            Self::Phrase(terms) => Self::ceiling_terms(terms, corpus, lengths, maximum),
            Self::Prefix(_) => Some(1.0),
            Self::Boolean {
                required, optional, ..
            } => {
                let mut sum = 0.0;
                for clause in required.iter().chain(optional) {
                    sum += clause.score_ceiling(corpus, lengths, maximum)?;
                }
                Some(sum)
            }
        }
    }

    fn ceiling_terms(
        terms: &[String],
        corpus: &Corpus,
        lengths: bool,
        maximum: &impl Fn(&str) -> u32,
    ) -> Option<f64> {
        let mut weight = 0.0;
        let mut tf = u32::MAX;
        for term in terms {
            weight += corpus.weight(term)?;
            tf = tf.min(maximum(term));
        }
        if tf == 0 {
            return Some(0.0);
        }
        // At very high TF adjacent scores can round to the same float;
        // use the asymptote rounded upward as a conservative bound.
        if tf > 65_535 {
            return Some((weight * 2.2).next_up());
        }
        let average = corpus.tokens as f64 / corpus.documents as f64;
        bm25(tf.into(), if lengths { 0 } else { 1 }, average, weight)
    }

    pub fn phrase(text: &str) -> Option<Self> {
        let mut terms: Vec<_> = words(text).map(|w| fold(w).into_owned()).collect();
        match terms.len() {
            0 => None,
            1 => Some(Self::Word(terms.pop()?)),
            _ => Some(Self::Phrase(terms)),
        }
    }
    /// Request all terms needed by the scorer in one positional range plan.
    pub fn lookups(&self) -> Vec<WordLookup> {
        let mut keys = BTreeSet::new();
        self.visit_terms(&mut |term, prefix| {
            keys.insert((term.to_owned(), prefix));
        });
        keys.into_iter()
            .map(|(term, prefix)| WordLookup { term, prefix })
            .collect()
    }
    fn visit_terms(&self, visit: &mut impl FnMut(&str, bool)) {
        match self {
            Self::Word(t) => visit(t, false),
            Self::Phrase(terms) => terms.iter().for_each(|t| visit(t, false)),
            Self::Prefix(t) => visit(t, true),
            Self::Boolean {
                required,
                optional,
                excluded,
                ..
            } => {
                for q in required.iter().chain(optional).chain(excluded) {
                    q.visit_terms(visit);
                }
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct Corpus {
    pub documents: u64,
    pub tokens: u64,
    pub document_frequency: BTreeMap<String, u64>,
}

impl Corpus {
    /// Fallback when exact document statistics are absent from file metadata.
    /// Each physical group in the pinned snapshot must be observed exactly once.
    pub fn observe(&mut self, block: &PostingBlock, lookups: &[WordLookup]) -> Option<()> {
        self.observe_weighted(block, lookups, u64::from(block.rows), None)
    }
    pub fn observe_rank_block(
        &mut self,
        group: &RankPostingBlock,
        lookups: &[WordLookup],
    ) -> Option<()> {
        let block = &group.positions;
        let Some(classes) = group.physical_classes.as_deref() else {
            return self.observe(block, lookups);
        };
        let mut weights = vec![0u32; block.rows as usize];
        for &class in classes {
            let n = weights.get_mut(class as usize)?;
            *n = n.checked_add(1)?;
        }
        self.observe_weighted(block, lookups, classes.len() as u64, Some(&weights))
    }
    fn observe_weighted(
        &mut self,
        block: &PostingBlock,
        lookups: &[WordLookup],
        rows: u64,
        weights: Option<&[u32]>,
    ) -> Option<()> {
        let terms = checked_terms(block)?;
        let documents = self.documents.checked_add(rows)?;
        let tokens = self.tokens.checked_add(block.total_tokens?)?;
        let mut additions = BTreeMap::new();
        for lookup in lookups.iter().filter(|l| !l.prefix) {
            let mut previous = None;
            let mut df = 0;
            for ordinal in terms.get(lookup.term.as_str()).copied().unwrap_or_default() {
                let row = *ordinal / block.stride;
                if previous != Some(row) {
                    df += weights.map_or(1, |w| u64::from(w[row as usize]));
                    previous = Some(row);
                }
            }
            let total = self
                .document_frequency
                .get(&lookup.term)
                .copied()
                .unwrap_or(0)
                .checked_add(df)?;
            additions.insert(lookup.term.clone(), total);
        }
        self.documents = documents;
        self.tokens = tokens;
        self.document_frequency.extend(additions);
        Some(())
    }
    fn weight(&self, word: &str) -> Option<f64> {
        let df = *self.document_frequency.get(word)?;
        inverse_document_frequency(df, self.documents)
    }
}

pub fn inverse_document_frequency(df: u64, documents: u64) -> Option<f64> {
    let missing = documents.checked_sub(df)?;
    Some(if documents == 0 {
        0.0
    } else {
        ((missing as f64 + 0.5) / (df as f64 + 0.5)).ln_1p()
    })
}

/// BM25 with k1 = 1.2 and b = 0.75. Integer frequencies are exact.
pub fn bm25(frequency: u64, length: u64, average: f64, weight: f64) -> Option<f64> {
    if !average.is_finite() || average < 0.0 || !weight.is_finite() || weight < 0.0 {
        return None;
    }
    if frequency == 0 {
        return Some(0.0);
    }
    if average == 0.0 {
        return None;
    }
    let tf = frequency as f64;
    Some(weight * 2.2 * tf / (tf + 1.2 * (0.25 + 0.75 * length as f64 / average)))
}

fn checked_terms(block: &PostingBlock) -> Option<BTreeMap<&str, &[u32]>> {
    if block.stride == 0 {
        return None;
    }
    let limit = block.rows.checked_mul(block.stride)?;
    let mut terms = BTreeMap::new();
    for t in &block.terms {
        if t.ordinals.last().is_some_and(|v| *v >= limit)
            || t.ordinals.windows(2).any(|pair| pair[0] >= pair[1])
            || terms
                .insert(t.word.as_str(), t.ordinals.as_slice())
                .is_some()
        {
            return None;
        }
    }
    Some(terms)
}

#[derive(Clone, Copy, Debug)]
pub struct Hit {
    pub score: f64,
    pub file: usize,
    pub row: u64,
}

// Higher score wins. At a score tie choose the lowest stable file/row address.
impl Ord for Hit {
    fn cmp(&self, other: &Self) -> Ordering {
        self.score
            .total_cmp(&other.score)
            .then_with(|| other.file.cmp(&self.file))
            .then_with(|| other.row.cmp(&self.row))
    }
}
impl PartialOrd for Hit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Hit {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Hit {}

pub struct TopK {
    limit: usize,
    heap: BinaryHeap<Reverse<Hit>>,
}

impl TopK {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            heap: BinaryHeap::new(),
        }
    }
    pub fn offer(&mut self, hit: Hit) {
        if self.limit == 0 || !hit.score.is_finite() {
            return;
        }
        if self.heap.len() < self.limit {
            self.heap.push(Reverse(hit));
        } else if self.heap.peek().is_some_and(|last| hit > last.0) {
            *self.heap.peek_mut().unwrap() = Reverse(hit);
        }
    }
    pub fn cutoff(&self) -> Option<Hit> {
        (self.heap.len() == self.limit)
            .then(|| self.heap.peek().map(|hit| hit.0))
            .flatten()
    }
    pub fn into_sorted(self) -> Vec<Hit> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|r| r.0)
            .collect()
    }
}

// A score of zero in a positive leaf means no match. A Boolean expression
// can still return a matched row with a zero score (for example an exclusion).
enum Prepared {
    Leaf(Vec<f64>),
    Boolean {
        required: Vec<Self>,
        optional: Vec<Self>,
        excluded: Vec<Self>,
        minimum: usize,
    },
}
impl Prepared {
    fn at(&self, row: usize) -> Option<f64> {
        match self {
            Self::Leaf(scores) => {
                let s = scores[row];
                (s > 0.0).then_some(s)
            }
            Self::Boolean {
                required,
                optional,
                excluded,
                minimum,
            } => {
                if excluded.iter().any(|x| x.at(row).is_some()) {
                    return None;
                }
                let mut total = 0.0;
                for x in required {
                    total += x.at(row)?;
                }
                let mut n = 0;
                for x in optional {
                    if let Some(score) = x.at(row) {
                        total += score;
                        n += 1;
                    }
                }
                (n >= *minimum).then_some(total)
            }
        }
    }
}

struct Block<'a> {
    postings: BTreeMap<&'a str, &'a [u32]>,
    positions: &'a PostingBlock,
    corpus: &'a Corpus,
    use_lengths: bool,
}

impl Block<'_> {
    fn prepare(&self, q: &RankQuery) -> Option<Prepared> {
        let size = self.positions.rows as usize;
        let stride = self.positions.stride;
        match q {
            RankQuery::Boolean {
                required,
                optional,
                excluded,
                minimum_optional,
            } => {
                let list = |queries: &[RankQuery]| {
                    queries
                        .iter()
                        .map(|q| self.prepare(q))
                        .collect::<Option<Vec<_>>>()
                };
                Some(Prepared::Boolean {
                    required: list(required)?,
                    optional: list(optional)?,
                    excluded: list(excluded)?,
                    minimum: *minimum_optional,
                })
            }
            RankQuery::Prefix(prefix) => {
                if prefix.is_empty() {
                    return None;
                }
                let mut scores = vec![0.0; size];
                for (word, ords) in self.postings.range(prefix.as_str()..) {
                    if !word.starts_with(prefix) {
                        break;
                    }
                    for ordinal in *ords {
                        scores[(*ordinal / stride) as usize] = 1.0;
                    }
                }
                Some(Prepared::Leaf(scores))
            }
            RankQuery::Word(term) => self.scored_terms(std::slice::from_ref(term)),
            RankQuery::Phrase(terms) => self.scored_terms(terms),
        }
    }

    fn scored_terms(&self, terms: &[String]) -> Option<Prepared> {
        if terms.is_empty() {
            return None;
        }
        let stride = self.positions.stride;
        let mut freq = vec![0u32; self.positions.rows as usize];
        let mut postings = Vec::with_capacity(terms.len());
        let mut weight = 0.0;
        for term in terms {
            weight += self.corpus.weight(term)?;
            postings.push(
                self.postings
                    .get(term.as_str())
                    .copied()
                    .unwrap_or_default(),
            );
        }
        let (anchor, ords) = postings.iter().enumerate().min_by_key(|(_, p)| p.len())?;
        let anchor = u32::try_from(anchor).ok()?;
        for &ordinal in *ords {
            let row = ordinal / stride;
            if ordinal % stride < anchor {
                continue;
            }
            let start = ordinal - anchor;
            let last = start.checked_add(u32::try_from(terms.len() - 1).ok()?)?;
            if last / stride != row {
                continue;
            }
            if postings
                .iter()
                .enumerate()
                .all(|(i, p)| i == anchor as usize || p.binary_search(&(start + i as u32)).is_ok())
            {
                freq[row as usize] += 1;
            }
        }
        let average = self.corpus.tokens as f64 / self.corpus.documents as f64;
        let scores = if self.use_lengths {
            let lengths = self.positions.lengths.as_ref()?;
            if lengths.len() != freq.len() {
                return None;
            }
            freq.into_iter()
                .zip(lengths)
                .map(|(tf, &dl)| bm25(tf.into(), dl.into(), average, weight))
                .collect::<Option<Vec<_>>>()?
        } else {
            let max = *freq.iter().max().unwrap_or(&0);
            let mut weights = Vec::with_capacity(max as usize + 1);
            for f in 0..=max {
                weights.push(bm25(u64::from(f), 1, average, weight)?);
            }
            freq.into_iter().map(|tf| weights[tf as usize]).collect()
        };
        Some(Prepared::Leaf(scores))
    }
}

pub(crate) fn representative_scores(
    query: &RankQuery,
    corpus: &Corpus,
    positions: &PostingBlock,
) -> Option<Vec<Option<f64>>> {
    let compiled = Block {
        postings: checked_terms(positions)?,
        positions,
        corpus,
        use_lengths: false,
    }
    .prepare(query)?;
    Some(
        (0..positions.rows as usize)
            .map(|i| compiled.at(i))
            .collect(),
    )
}

/// The reader must bind this block to every lookup requested by the query.
/// A row mask restricts candidates after whole-snapshot statistics are fixed.
pub fn collect_block(
    query: &RankQuery,
    corpus: &Corpus,
    positions: &PostingBlock,
    file: usize,
    use_lengths: bool,
    eligible: Option<&[bool]>,
    top: &mut TopK,
) -> Option<()> {
    collect_mapped_block(
        query,
        corpus,
        positions,
        None,
        file,
        use_lengths,
        eligible,
        top,
    )
}

pub fn collect_rank_block(
    query: &RankQuery,
    corpus: &Corpus,
    group: &RankPostingBlock,
    file: usize,
    use_lengths: bool,
    eligible: Option<&[bool]>,
    top: &mut TopK,
) -> Option<()> {
    collect_mapped_block(
        query,
        corpus,
        &group.positions,
        group.physical_classes.as_deref(),
        file,
        use_lengths,
        eligible,
        top,
    )
}

fn collect_mapped_block(
    query: &RankQuery,
    corpus: &Corpus,
    positions: &PostingBlock,
    classes: Option<&[u32]>,
    file: usize,
    use_lengths: bool,
    eligible: Option<&[bool]>,
    top: &mut TopK,
) -> Option<()> {
    if top.limit == 0 {
        return Some(());
    }
    visit_mapped_block(
        query,
        corpus,
        positions,
        classes,
        file,
        use_lengths,
        eligible,
        |hit| top.offer(hit),
    )
}

/// Eligible rows in competitive order before applying independent field filters.
pub fn competitive_rows(
    query: &RankQuery,
    corpus: &Corpus,
    block: &RankPostingBlock,
    file: usize,
    use_lengths: bool,
    cutoff: Option<Hit>,
) -> Option<Vec<Hit>> {
    let mut hits = Vec::new();
    visit_mapped_block(
        query,
        corpus,
        &block.positions,
        block.physical_classes.as_deref(),
        file,
        use_lengths,
        None,
        |hit| {
            if cutoff.is_none_or(|floor| hit > floor) {
                hits.push(hit);
            }
        },
    )?;
    hits.sort_unstable_by(|a, b| b.cmp(a));
    Some(hits)
}

fn visit_mapped_block(
    query: &RankQuery,
    corpus: &Corpus,
    positions: &PostingBlock,
    classes: Option<&[u32]>,
    file: usize,
    use_lengths: bool,
    eligible: Option<&[bool]>,
    mut emit: impl FnMut(Hit),
) -> Option<()> {
    let rows = classes.map_or(positions.rows as usize, <[u32]>::len);
    if eligible.is_some_and(|mask| mask.len() != rows) || corpus.documents < rows as u64 {
        return None;
    }
    if rows == 0 {
        return Some(());
    }
    let block = Block {
        postings: checked_terms(positions)?,
        positions,
        corpus,
        use_lengths,
    };
    let compiled = block.prepare(query)?;
    let class_scores = classes.map(|_| {
        (0..positions.rows as usize)
            .map(|i| compiled.at(i))
            .collect::<Vec<_>>()
    });
    for i in 0..rows {
        if eligible.is_some_and(|mask| !mask[i]) {
            continue;
        }
        let score = match (classes, &class_scores) {
            (Some(ids), Some(scores)) => *scores.get(ids[i] as usize)?,
            _ => compiled.at(i),
        };
        if let Some(score) = score {
            emit(Hit {
                score,
                file,
                row: positions.first_row.checked_add(i as u64)?,
            });
        }
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::positions::TermPostings;

    fn block() -> PostingBlock {
        // Rows: "a a a", "a b a", "b", "c".
        PostingBlock {
            first_row: 100,
            rows: 4,
            stride: 3,
            lengths: Some(vec![3, 3, 1, 1]),
            total_tokens: Some(8),
            terms: vec![
                TermPostings {
                    word: "a".into(),
                    ordinals: vec![0, 1, 2, 3, 5],
                },
                TermPostings {
                    word: "b".into(),
                    ordinals: vec![4, 6],
                },
                TermPostings {
                    word: "c".into(),
                    ordinals: vec![9],
                },
            ],
        }
    }
    #[test]
    fn repeated_text_preserves_physical_df_scores_positions_and_field_masks() {
        let mut positions = block();
        positions.total_tokens = Some(12);
        let group = RankPostingBlock {
            positions,
            physical_classes: Some(vec![0, 0, 2, 1, 3, 3]),
        };
        let q = RankQuery::phrase("a a").unwrap();
        let mut corpus = Corpus::default();
        corpus.observe_rank_block(&group, &q.lookups()).unwrap();
        assert_eq!(
            (
                corpus.documents,
                corpus.tokens,
                corpus.document_frequency["a"]
            ),
            (6, 12, 3)
        );
        let mut top = TopK::new(3);
        collect_rank_block(
            &q,
            &corpus,
            &group,
            7,
            true,
            Some(&[false, true, true, true, true, true]),
            &mut top,
        )
        .unwrap();
        let hits = top.into_sorted();
        assert_eq!(hits.len(), 1);
        assert_eq!((hits[0].file, hits[0].row), (7, 101));
        assert_eq!(
            hits[0].score,
            bm25(2, 3, 2.0, 2.0 * corpus.weight("a").unwrap()).unwrap()
        );
    }

    #[test]
    fn candidate_masks_and_file_ceilings_preserve_exclusions_and_ties() {
        let block = block();
        let word = RankQuery::Word("a".into());
        let mut corpus = Corpus::default();
        corpus.observe(&block, &word.lookups()).unwrap();
        let inverted = RankQuery::Boolean {
            required: vec![],
            optional: vec![],
            excluded: vec![word.clone()],
            minimum_optional: 0,
        };
        assert_eq!(
            inverted.candidate_ordinals(&block).unwrap(),
            vec![100, 101, 102, 103]
        );
        let phrase = RankQuery::Phrase(vec!["a".into(), "a".into()]);
        for q in [word, phrase, inverted] {
            let bound = q.score_ceiling(&corpus, false, &|_| 3).unwrap();
            let mut top = TopK::new(2);
            collect_block(&q, &corpus, &block, 1, false, None, &mut top).unwrap();
            assert!(top.into_sorted().iter().all(|h| h.score <= bound));
        }
        let mut tied = TopK::new(1);
        tied.offer(Hit {
            score: 1.0,
            file: 2,
            row: 10,
        });
        assert!(
            Hit {
                score: 1.0,
                file: 2,
                row: 11
            } < tied.cutoff().unwrap()
        );
        assert!(
            Hit {
                score: 1.0,
                file: 1,
                row: 999
            } > tied.cutoff().unwrap()
        );
    }

    #[test]
    fn uses_global_distinct_df_and_overlapping_phrase_tf() {
        let b = block();
        let phrase = RankQuery::phrase("A a").unwrap();
        let mut corpus = Corpus::default();
        corpus.observe(&b, &phrase.lookups()).unwrap();
        assert_eq!(corpus.document_frequency["a"], 2);
        let mut top = TopK::new(5);
        collect_block(&phrase, &corpus, &b, 0, false, None, &mut top).unwrap();
        let r = top.into_sorted();
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].row, 100);
        assert!(
            (r[0].score - 2.0 * 2f64.ln() * 4.4 / (2.0 + 1.2 * (0.25 + 0.75 / 2.0))).abs() < 1e-10
        );
    }
    #[test]
    fn composites_restrict_candidates_and_keep_stable_cutoff_ties() {
        let b = block();
        let q = RankQuery::Boolean {
            required: vec![],
            optional: vec![RankQuery::Prefix("a".into()), RankQuery::Prefix("b".into())],
            excluded: vec![RankQuery::phrase("a a").unwrap()],
            minimum_optional: 1,
        };
        let mut c = Corpus::default();
        c.observe(&b, &q.lookups()).unwrap();
        let mut top = TopK::new(2);
        collect_block(&q, &c, &b, 3, true, None, &mut top).unwrap();
        collect_block(
            &q,
            &c,
            &b,
            1,
            true,
            Some(&[false, false, true, true]),
            &mut top,
        )
        .unwrap();
        let r = top.into_sorted();
        assert_eq!((r[0].file, r[0].row, r[0].score), (3, 101, 2.0));
        assert_eq!((r[1].file, r[1].row), (1, 102));
    }
    #[test]
    fn absent_proofs_decline_and_positions_never_cross_rows() {
        let mut b = block();
        let q = RankQuery::phrase("a b").unwrap();
        let mut c = Corpus::default();
        c.observe(&b, &q.lookups()).unwrap();
        let mut t = TopK::new(2);
        collect_block(&q, &c, &b, 0, true, None, &mut t).unwrap();
        let x = t.into_sorted();
        assert_eq!(x.len(), 1);
        assert_eq!(x[0].row, 101);
        b.lengths = None;
        assert!(collect_block(&q, &c, &b, 0, true, None, &mut TopK::new(2)).is_none());
        b.terms[0].ordinals.push(99);
        assert!(c.observe(&b, &q.lookups()).is_none());
    }
}
