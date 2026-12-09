//! Exact shared word sequences across a file, with bounded physical representatives.
//! An untracked word separates runs so a phrase can never cross a missing word.
pub mod bounds;
mod codec;
mod equality;
pub mod pairs;
mod partial;
mod phrase_probe;

use super::{classes::ClassBuilder, Occurrences, PostingBlock, TermPostings, WordLookup};
use crate::ranking::{representative_scores, Corpus, Hit, RankQuery, TopK};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

pub const BLOB_TYPE: &str = "siglake.rank-signatures.v1";
pub const PROPERTY: &str = "siglake.rank-signatures.crc32";
/// Length of an uncompressed signature blob immediately before its Puffin footer.
pub const TAIL_LENGTH: &str = "siglake.rank-signatures.tail-length";
const WORDS_PER_RANKING: usize = 512;
const NUMBERS_PER_RANKING: usize = 4;
const WORDS: usize = (WORDS_PER_RANKING + NUMBERS_PER_RANKING) * 2;
const PATTERNS: usize = 8192;
const EXAMPLES: usize = 128;
const GAP_DEPTH: u32 = 4;
fn legacy_depth() -> u32 {
    1
}
const MAX_OCCURRENCES: usize = 8_000_000;
const MAX_BYTES: usize = 12 * 1024 * 1024;

pub fn checksum(bytes: &[u8]) -> String {
    format!("{:08x}", crc32fast::hash(bytes))
}
pub fn enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("SIGLAKE_RANK_SIGNATURES").is_ok_and(|v| v == "1"))
}

#[derive(Default, Clone)]
pub(super) struct Builder {
    partitions: Option<equality::Builder>,
    words: Vec<String>,
    indices: HashMap<Vec<u16>, usize>,
    pattern_words: usize,
    members: Vec<Members>,
    rows: u64,
}
#[derive(Default, Clone, Serialize, Deserialize)]
struct Members {
    count: u64,
    examples: Vec<u64>,
}
#[derive(Serialize, Deserialize)]
pub struct Signatures {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    partition: Option<equality::Partition>,
    #[serde(default = "legacy_depth")]
    gap_depth: u32,
    #[serde(default)]
    pub token_total: Option<u64>,
    words: Vec<String>,
    rows: u64,
    entries: Vec<(Vec<u16>, Members)>,
}

fn select_vocabulary<'a>(
    ranked: &mut [(&'a str, u32, u32)],
    limit: usize,
    selected: &mut Vec<&'a str>,
) {
    ranked.sort_unstable_by_key(|&(word, physical, _)| (std::cmp::Reverse(physical), word));
    selected.extend(ranked.iter().take(limit).map(|entry| entry.0));
    ranked.sort_unstable_by_key(|&(word, _, distinct)| (std::cmp::Reverse(distinct), word));
    selected.extend(ranked.iter().take(limit).map(|entry| entry.0));
}

/// Preserve the original file summary if additional words consume a file budget.
#[derive(Default)]
pub(super) struct LateWords {
    include_seed: bool,
    consumed: usize,
    pub(super) expanded: Option<Builder>,
}

impl LateWords {
    pub(super) fn configured() -> Option<Self> {
        let include_seed = std::env::var("SIGLAKE_RANK_EXTENDED_WORDS").is_ok_and(|v| v == "1");
        (include_seed || std::env::var("SIGLAKE_RANK_LATE_WORDS").is_ok_and(|v| v == "1"))
            .then_some(Self {
                include_seed,
                ..Self::default()
            })
    }

    pub(super) fn add(
        &mut self,
        seed: &Builder,
        presence: Option<&super::presence::Summary>,
        terms: &HashMap<String, Occurrences>,
        classes: Option<&ClassBuilder>,
        indexed: u32,
        physical: u32,
    ) -> Option<()> {
        let source = presence.map_or(&[][..], |p| p.ranking_words(self.include_seed));
        if self.include_seed && seed.rows == 0 && !source.is_empty() {
            // The first group is still available to score for both vocabularies.
            // Start with every original term and retain its independent budget fallback.
            let mut expanded = seed.clone();
            expanded.seed_vocabulary(terms, classes);
            self.expanded = Some(expanded);
        }
        if let Some(new) = source.get(self.consumed..) {
            self.consumed = source.len();
            for word in new {
                let current = self.expanded.as_ref().unwrap_or(seed);
                if current.words.len() == WORDS || current.words.iter().any(|s| s == word) {
                    continue;
                }
                self.expanded
                    .get_or_insert_with(|| seed.clone())
                    .words
                    .push(word.clone());
            }
        }
        if let Some(expanded) = &mut self.expanded {
            expanded.add(terms, classes, indexed, physical)?;
        }
        Some(())
    }
}

impl Builder {
    pub(super) fn set_equality(&mut self, field: i32) {
        if self.rows == 0 {
            self.partitions = Some(equality::Builder::new(field));
        }
    }
    pub(super) fn capture_equality<'a>(&mut self, values: impl Iterator<Item = Option<&'a str>>) {
        if self
            .partitions
            .as_mut()
            .is_some_and(|p| p.append(values).is_none())
        {
            self.partitions = None;
        }
    }

    fn seed_vocabulary(
        &mut self,
        terms: &HashMap<String, Occurrences>,
        classes: Option<&ClassBuilder>,
    ) {
        // Alphabetic terms share stable sequences even in text containing
        // identifiers, quantities and timestamps with high cardinality.
        // Frequent across physical rows and frequent across distinct messages
        // are different signals when a few messages repeat many times.
        let mut words = Vec::new();
        let mut numbers = Vec::new();
        let include_numbers = std::env::var("SIGLAKE_RANK_NUMERIC_WORDS").is_ok_and(|v| v == "1");
        for (word, occurrences) in terms {
            let group = if word.len() <= 80 && word.chars().all(char::is_alphabetic) {
                &mut words
            } else if include_numbers && word.len() == 3 && word.bytes().all(|b| b.is_ascii_digit())
            {
                &mut numbers
            } else {
                continue;
            };
            let mut physical = 0u32;
            let mut distinct = 0u32;
            let mut previous = None;
            for &(row, _) in &occurrences.points {
                if previous != Some(row) {
                    physical += classes.map_or(1, |c| c.weights[row as usize]);
                    distinct += 1;
                    previous = Some(row);
                }
            }
            group.push((word.as_str(), physical, distinct));
        }
        let mut selected = Vec::new();
        select_vocabulary(&mut words, WORDS_PER_RANKING, &mut selected);
        select_vocabulary(&mut numbers, NUMBERS_PER_RANKING, &mut selected);
        selected.sort_unstable();
        selected.dedup();
        self.words = selected.into_iter().map(str::to_owned).collect();
    }

    pub(super) fn add(
        &mut self,
        terms: &HashMap<String, Occurrences>,
        classes: Option<&ClassBuilder>,
        indexed: u32,
        physical: u32,
    ) -> Option<()> {
        if self.words.is_empty() && !terms.is_empty() {
            self.seed_vocabulary(terms, classes);
        }
        if indexed as usize > 2_000_000 {
            return None;
        }
        let mut points = vec![Vec::new(); indexed as usize];
        let mut total = 0;
        for (i, word) in self.words.iter().enumerate() {
            let Some(term) = terms.get(word) else {
                continue;
            };
            total += term.points.len();
            if total > MAX_OCCURRENCES {
                return None;
            }
            for &(row, pos) in &term.points {
                points.get_mut(row as usize)?.push((pos, (i + 1) as u16));
            }
        }
        let mut pattern_ids = Vec::with_capacity(points.len());
        for mut values in points {
            values.sort_unstable();
            let mut key = Vec::with_capacity(values.len());
            let mut previous = None;
            for (pos, term) in values {
                if let Some(last) = previous {
                    let skipped = pos.checked_sub(last)?.checked_sub(1)?.min(GAP_DEPTH);
                    key.extend(std::iter::repeat_n(0, skipped as usize));
                }
                key.push(term);
                previous = Some(pos);
            }
            if key.len() > 4096 {
                return None;
            }
            let next = self.members.len();
            let words = key.len();
            let id = *self.indices.entry(key).or_insert(next);
            if id == next {
                self.pattern_words = self.pattern_words.checked_add(words)?;
                if next == PATTERNS || self.pattern_words > 524_288 {
                    return None;
                }
                self.members.push(Members::default());
            }
            pattern_ids.push(id);
        }
        for row in 0..physical {
            let class = classes.map_or(row, |c| c.map[row as usize]);
            let id = *pattern_ids.get(class as usize)?;
            let members = &mut self.members[id];
            if self.partitions.as_mut().is_some_and(|p| {
                p.observe(id, row, self.rows + u64::from(row), members)
                    .is_none()
            }) {
                self.partitions = None;
            }
            if members.examples.len() < EXAMPLES {
                members
                    .examples
                    .push(self.rows.checked_add(u64::from(row))?);
            }
            members.count += 1;
        }
        if self
            .partitions
            .as_mut()
            .is_some_and(|p| p.end_group(physical).is_none())
        {
            self.partitions = None;
        }
        self.rows = self.rows.checked_add(u64::from(physical))?;
        Some(())
    }

    pub(super) fn representatives_since(&self, first: u64) -> Option<Vec<(u32, u32)>> {
        let mut rows = Vec::new();
        for (id, members) in self.members.iter().enumerate() {
            let start = members.examples.partition_point(|&row| row < first);
            for &row in &members.examples[start..] {
                rows.push((u32::try_from(row.checked_sub(first)?).ok()?, id as u32));
            }
        }
        rows.sort_unstable();
        Some(rows)
    }

    pub(super) fn finish(self, token_total: Option<u64>) -> Option<Vec<u8>> {
        if self.rows == 0 || self.words.is_empty() {
            return None;
        }
        let mut keys = vec![Vec::new(); self.members.len()];
        for (key, id) in self.indices {
            keys[id] = key;
        }
        let mut summary = Signatures {
            partition: self.partitions.and_then(|p| p.finish()),
            gap_depth: GAP_DEPTH,
            token_total,
            words: self.words,
            rows: self.rows,
            entries: keys.into_iter().zip(self.members).collect(),
        };
        let compact = std::env::var("SIGLAKE_COMPACT_RANK_SIGNATURES").is_ok_and(|v| v == "1");
        let encode = |s: &Signatures| {
            if compact {
                codec::encode(s)
            } else {
                serde_json::to_vec(s).ok()
            }
        };
        let mut data = encode(&summary)?;
        if data.len() > MAX_BYTES && summary.partition.take().is_some() {
            data = encode(&summary)?;
        }
        if data.len() > MAX_BYTES {
            return None;
        }
        zstd::bulk::compress(&data, 1).ok()
    }
}

impl Signatures {
    pub fn decode(data: &[u8], crc: &str, rows: u64) -> Option<Self> {
        if data.len() > MAX_BYTES || crc32fast::hash(data) != u32::from_str_radix(crc, 16).ok()? {
            return None;
        }
        let capacity = match zstd::zstd_safe::get_frame_content_size(data).ok()? {
            Some(n) => usize::try_from(n).ok().filter(|&n| n <= MAX_BYTES)?,
            None => MAX_BYTES,
        };
        let raw = zstd::bulk::decompress(data, capacity).ok()?;
        let s: Self = if raw.starts_with(codec::MAGIC) {
            codec::decode(&raw)?
        } else {
            serde_json::from_slice(&raw).ok()?
        };
        if !(1..=GAP_DEPTH).contains(&s.gap_depth)
            || s.rows != rows
            || s.words.len() > WORDS
            || s.entries.len() > PATTERNS
            || s.words.iter().collect::<HashSet<_>>().len() != s.words.len()
        {
            return None;
        }
        let mut total = 0u64;
        let mut examples =
            Vec::with_capacity(s.entries.iter().map(|(_, m)| m.examples.len()).sum());
        for (key, m) in &s.entries {
            if key.len() > 4096
                || key.iter().any(|&w| usize::from(w) > s.words.len())
                || m.count == 0
                || m.examples.len() as u64 != m.count.min(EXAMPLES as u64)
                || m.examples.windows(2).any(|w| w[0] >= w[1])
                || m.examples.last().is_some_and(|&r| r >= rows)
            {
                return None;
            }
            examples.extend_from_slice(&m.examples);
            total = total.checked_add(m.count)?;
        }
        examples.sort_unstable();
        let mut s = s;
        if s.partition
            .as_ref()
            .is_some_and(|p| !p.valid(rows, &s.entries))
        {
            s.partition = None;
        }
        (total == rows && !examples.windows(2).any(|p| p[0] == p[1])).then_some(s)
    }

    /// Locate physically selected rows in the sequence-major projection.
    /// Unrepresented rows must be fetched through the regular Parquet reader.
    pub fn projection_addresses(&self, sorted_rows: &[u64]) -> Option<Vec<u32>> {
        let mut addresses = vec![u32::MAX; sorted_rows.len()];
        let mut base = 0u32;
        for (_, members) in &self.entries {
            for (i, &row) in members.examples.iter().enumerate() {
                if let Ok(at) = sorted_rows.binary_search(&row) {
                    addresses[at] = base.checked_add(i as u32)?;
                }
            }
            base = base.checked_add(members.examples.len() as u32)?;
        }
        addresses
            .iter()
            .all(|&a| a != u32::MAX)
            .then_some(addresses)
    }

    /// Exact physical document frequency and maximum term frequency for a tracked word.
    pub fn word_statistics(&self, word: &str) -> Option<crate::frequent::WordStatistics> {
        let id = (self.words.iter().position(|w| w == word)? + 1) as u16;
        let mut document_frequency = 0u64;
        let mut max_tf = 0;
        for (seq, member) in &self.entries {
            let tf = seq.iter().filter(|&&v| v == id).count() as u32;
            if tf != 0 {
                document_frequency = document_frequency.checked_add(member.count)?;
                max_tf = max_tf.max(tf);
            }
        }
        Some(crate::frequent::WordStatistics {
            document_frequency,
            max_tf,
        })
    }

    /// Exact two-word proximity, including reverse distance and physical duplicates.
    pub fn pair_count(&self, terms: &[String; 2], distance: u32) -> Option<u64> {
        if distance >= self.gap_depth {
            return None;
        }
        let left = (self.words.iter().position(|w| w == &terms[0])? + 1) as u16;
        let right = (self.words.iter().position(|w| w == &terms[1])? + 1) as u16;
        let mut count = 0u64;
        for (seq, member) in &self.entries {
            let hit = seq.iter().enumerate().any(|(i, &word)| {
                if word != left {
                    return false;
                }
                let reach = distance as usize + 1;
                let forward = &seq[i + 1..(i + 1 + reach).min(seq.len())];
                let reverse = &seq[i.saturating_sub(reach.saturating_sub(2))..i];
                forward.contains(&right) || reverse.contains(&right)
            });
            if hit {
                count = count.checked_add(member.count)?;
            }
        }
        Some(count)
    }

    fn scores(
        &self,
        query: &RankQuery,
        lookups: &[WordLookup],
        corpus: &Corpus,
    ) -> Option<Vec<Option<f64>>> {
        if lookups.iter().any(|w| w.prefix) {
            return None;
        }
        let stride = self.entries.iter().map(|(seq, _)| seq.len()).max()?.max(1) as u32;
        let mut requested = BTreeMap::new();
        for lookup in lookups {
            let id = self.words.iter().position(|w| w == &lookup.term)? + 1;
            requested.insert(
                id as u16,
                TermPostings {
                    word: lookup.term.clone(),
                    ordinals: Vec::new(),
                },
            );
        }
        for (i, (seq, _)) in self.entries.iter().enumerate() {
            for (position, id) in seq.iter().enumerate() {
                if let Some(term) = requested.get_mut(id) {
                    term.ordinals.push(i as u32 * stride + position as u32);
                }
            }
        }
        let positions = PostingBlock {
            ends: None,
            first_row: 0,
            rows: self.entries.len() as u32,
            stride,
            terms: requested.into_values().collect(),
            lengths: None,
            total_tokens: None,
        };
        representative_scores(query, corpus, &positions)
    }

    /// Sorted physical representatives and an upper bound for every omitted row.
    /// Independent filters may reject any representative without invalidating the bound.
    pub fn filter_probe(
        &self,
        query: &RankQuery,
        lookups: &[WordLookup],
        corpus: &Corpus,
        file: usize,
    ) -> Option<(Vec<Hit>, Option<Hit>)> {
        let scores = self.scores(query, lookups, corpus)?;
        let mut hits = Vec::new();
        let mut remaining = None;
        for ((_, member), score) in self.entries.iter().zip(scores) {
            let Some(score) = score else { continue };
            hits.extend(member.examples.iter().map(|&row| Hit { file, row, score }));
            if member.count > member.examples.len() as u64 {
                let row = member.examples.last()?.checked_add(1)?;
                remaining = remaining.max(Some(Hit { file, row, score }));
            }
        }
        hits.sort_unstable_by(|a, b| b.cmp(a));
        Some((hits, remaining))
    }

    /// Exact top rows after a scalar equality, using the full corpus for scoring.
    #[expect(clippy::too_many_arguments, reason = "Preserve the public query API.")]
    pub fn equality_top_k(
        &self,
        query: &RankQuery,
        lookups: &[WordLookup],
        corpus: &Corpus,
        file: usize,
        k: usize,
        field: i32,
        value: &str,
    ) -> Option<Vec<Hit>> {
        if k > EXAMPLES {
            return None;
        }
        let partition = self.partition.as_ref()?;
        let Some(code) = partition.code(field, value)? else {
            return Some(vec![]);
        };
        let scores = self.scores(query, lookups, corpus)?;
        let mut top = TopK::new(k);
        for (id, ((_, member), score)) in self.entries.iter().zip(scores).enumerate() {
            let Some(score) = score else {
                continue;
            };
            for &row in partition.examples(id, code, member)?.iter().take(k) {
                let hit = Hit { file, row, score };
                if top.cutoff().is_some_and(|h| hit <= h) {
                    break;
                }
                top.offer(hit);
            }
        }
        Some(top.into_sorted())
    }

    /// Every member of a signature has identical word and phrase frequencies.
    /// Within a tied class only its earliest k physical rows can win globally.
    pub fn top_k(
        &self,
        query: &RankQuery,
        lookups: &[WordLookup],
        corpus: &Corpus,
        file: usize,
        k: usize,
    ) -> Option<Vec<Hit>> {
        if k > EXAMPLES {
            return None;
        }
        let scores = self.scores(query, lookups, corpus)?;
        let mut top = TopK::new(k);
        for ((_, m), score) in self.entries.iter().zip(scores) {
            if let Some(score) = score {
                for &row in m.examples.iter().take(k) {
                    let hit = Hit { score, file, row };
                    if top.cutoff().is_some_and(|cut| hit <= cut) {
                        break;
                    }
                    top.offer(hit);
                }
            }
        }
        Some(top.into_sorted())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::positions::PositionWriter;

    #[test]
    fn vocabulary_budgets_keep_frequent_rows_and_distinct_messages() {
        let mut ranked = [("100", 1000, 2), ("200", 18, 16), ("300", 3, 3)];
        let mut numbers = Vec::new();
        select_vocabulary(&mut ranked, 1, &mut numbers);
        assert_eq!(numbers, ["100", "200"]);
    }

    #[test]
    fn expanded_seed_scores_low_frequency_terms_from_the_first_group() {
        fn build(include_seed: bool) -> Signatures {
            let mut writer = PositionWriter::new(4096);
            writer.signatures = Some(Builder::default());
            writer.presence = Some(super::super::presence::Summary::default());
            writer.late_words = Some(LateWords {
                include_seed,
                ..Default::default()
            });
            for i in 0..550 {
                let term = format!(
                    "word{}{}",
                    char::from(b'a' + (i / 26) as u8),
                    char::from(b'a' + (i % 26) as u8)
                );
                writer.push(&term);
                writer.push(&term);
            }
            writer.push("zundel");
            writer.finish_group(1101);
            writer.push("later zundel");
            writer.finish_group(1);
            let bytes = writer.finish().unwrap().signatures.unwrap();
            Signatures::decode(&bytes, &checksum(&bytes), 1102).unwrap()
        }
        assert!(build(false).word_statistics("zundel").is_none());
        let summary = build(true);
        assert_eq!(
            summary
                .word_statistics("zundel")
                .unwrap()
                .document_frequency,
            2
        );
        assert_eq!(
            summary.word_statistics("later").unwrap().document_frequency,
            1
        );
        assert_eq!(
            summary
                .word_statistics("wordaa")
                .unwrap()
                .document_frequency,
            2
        );
    }

    #[test]
    fn late_vocabulary_keeps_the_seed_scores_and_prior_absence() {
        let mut writer = PositionWriter::new(4096);
        writer.signatures = Some(Builder::default());
        writer.late_words = Some(LateWords::default());
        writer.presence = Some(super::super::presence::Summary::default());
        writer.push("blue red");
        writer.push("blue blue");
        writer.finish_group(2);
        writer.push("rare blue");
        writer.push("rare red");
        writer.finish_group(2);
        let bytes = writer.finish().unwrap().signatures.unwrap();
        let summary = Signatures::decode(&bytes, &checksum(&bytes), 4).unwrap();
        assert_eq!(
            summary.word_statistics("blue").unwrap().document_frequency,
            3
        );
        assert_eq!(
            summary.word_statistics("rare").unwrap().document_frequency,
            2
        );
        assert_eq!(summary.word_statistics("rare").unwrap().max_tf, 1);
        assert_eq!(
            summary.pair_count(&["rare".into(), "blue".into()], 0),
            Some(1)
        );
    }

    #[test]
    fn late_words_keep_the_selected_category_across_later_groups() {
        let mut writer = PositionWriter::new(4096);
        writer.signatures = Some(Builder::default());
        writer.presence = Some(super::super::presence::Summary::default());
        writer.late_words = Some(LateWords::default());
        writer.set_rank_equality(7);
        for (text, categories) in [
            ("early", ["a", "b"]),
            ("late", ["a", "b"]),
            ("late", ["b", "a"]),
        ] {
            writer.capture_rank_equality(categories.into_iter().map(Some));
            writer.push(text);
            writer.push(text);
            writer.finish_group(2);
        }
        let bytes = writer.finish().unwrap().signatures.unwrap();
        let summary = Signatures::decode(&bytes, &checksum(&bytes), 6).unwrap();
        let query = RankQuery::Word("late".into());
        let mut corpus = Corpus {
            documents: 6,
            tokens: 6,
            ..Default::default()
        };
        corpus.document_frequency.insert("late".into(), 4);
        let hits = summary
            .equality_top_k(&query, &query.lookups(), &corpus, 0, 100, 7, "a")
            .unwrap();
        assert_eq!(hits.iter().map(|h| h.row).collect::<Vec<_>>(), [2, 5]);
    }

    #[test]
    fn saturated_gap_refuses_unproved_slop_and_preserves_reverse_cost() {
        let mut w = PositionWriter::new(4096);
        w.signatures = Some(Builder::default());
        for text in [
            "left 1 2 right",
            "left 1 2 3 4 5 6 right",
            "right left",
            "right 1 left",
            "left left",
        ] {
            w.push(text);
        }
        w.finish_group(5);
        let bytes = w.finish().unwrap().signatures.unwrap();
        let summary = Signatures::decode(&bytes, &checksum(&bytes), 5).unwrap();
        let pair = ["left".into(), "right".into()];
        assert_eq!(summary.pair_count(&pair, 0), Some(0));
        assert_eq!(summary.pair_count(&pair, 1), Some(0));
        assert_eq!(summary.pair_count(&pair, 2), Some(2));
        assert_eq!(summary.pair_count(&pair, 3), Some(3));
        assert_eq!(summary.pair_count(&pair, 4), None);
        assert_eq!(
            summary.pair_count(&["left".into(), "left".into()], 0),
            Some(1)
        );
    }
    #[test]
    fn shared_signatures_preserve_gaps_multiplicity_and_first_tied_rows() {
        let mut writer = PositionWriter::new(4096);
        writer.signatures = Some(Builder::default());
        writer.class_builder = Some(ClassBuilder::default());
        for _ in 0..160 {
            writer.push("alpha beta alpha");
        }
        writer.push("alpha 123 beta");
        writer.push("beta");
        writer.finish_group(162);
        writer.push("alpha unfamiliar beta");
        writer.push("beta alpha");
        writer.finish_group(2);
        let encoded = writer.finish().unwrap().signatures.unwrap();
        let crc = checksum(&encoded);
        assert!(Signatures::decode(&encoded, "00000000", 164).is_none());
        assert!(Signatures::decode(&encoded, &crc, 163).is_none());
        let s = Signatures::decode(&encoded, &crc, 164).unwrap();
        let corpus = Corpus {
            documents: 164,
            tokens: 489,
            document_frequency: [("alpha".to_owned(), 163), ("beta".to_owned(), 164)].into(),
        };
        assert_eq!(s.word_statistics("alpha").unwrap().document_frequency, 163);
        assert_eq!(s.word_statistics("alpha").unwrap().max_tf, 2);
        assert_eq!(s.token_total, Some(489));
        assert_eq!(s.pair_count(&["alpha".into(), "beta".into()], 2), Some(163));
        assert_eq!(s.pair_count(&["alpha".into(), "beta".into()], 0), Some(160));
        assert_eq!(s.pair_count(&["alpha".into(), "beta".into()], 4), None);
        let phrase = RankQuery::phrase("alpha beta").unwrap();
        let hits = s
            .top_k(&phrase, &phrase.lookups(), &corpus, 2, 128)
            .unwrap();
        let (probed, remaining) = s
            .filter_probe(&phrase, &phrase.lookups(), &corpus, 2)
            .unwrap();
        assert_eq!(probed.len(), 128);
        assert_eq!(remaining.unwrap().row, 128);
        assert!(probed.iter().all(|h| *h > remaining.unwrap()));
        assert_eq!(hits.len(), 128);
        assert!(hits
            .iter()
            .enumerate()
            .all(|(i, h)| h.file == 2 && h.row == i as u64));
        assert!(s
            .top_k(&phrase, &phrase.lookups(), &corpus, 2, 129)
            .is_none());
        let neg = RankQuery::Boolean {
            required: vec![],
            optional: vec![],
            excluded: vec![phrase],
            minimum_optional: 0,
        };
        let rows = s.top_k(&neg, &neg.lookups(), &corpus, 0, 10).unwrap();
        assert_eq!(
            rows.into_iter().map(|h| h.row).collect::<Vec<_>>(),
            vec![160, 161, 162, 163]
        );
        let missing = RankQuery::Word("unfamiliar".into());
        assert!(s
            .top_k(&missing, &missing.lookups(), &corpus, 0, 1)
            .is_none());
    }
}
