//! File-bound exact frequencies for recurring word sequences. Sampling chooses
//! the sequences to track. Counts cover every physical source row.
mod lookup;

use super::{classes::ClassBuilder, Occurrences, Predicate};
use aho_corasick::AhoCorasick;
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

pub const PROPERTY: &str = "siglake.phrase-counts.v1";
pub const GROUPS_PROPERTY: &str = "siglake.phrase-groups.v1";
const MAX_GROUP_CELLS: usize = 256 * 1024;

pub fn groups_enabled() -> bool {
    static VALUE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *VALUE.get_or_init(|| {
        std::env::var("SIGLAKE_POSITIONAL_PHRASE_GROUP_COUNTS").is_ok_and(|v| v == "1")
    })
}
pub fn enabled() -> bool {
    static VALUE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *VALUE.get_or_init(|| {
        std::env::var("SIGLAKE_POSITIONAL_PHRASE_SUMMARIES").is_ok_and(|v| v == "1")
    })
}
const SEED_ROWS: u32 = 4096;

fn seed_rows(rows: u32) -> impl Iterator<Item = usize> {
    // Physical row order can cluster log templates within a group.
    let samples = rows.min(SEED_ROWS);
    (0..samples).map(move |i| (u64::from(i) * u64::from(rows) / u64::from(samples)) as usize)
}
const MAX_SEQUENCE_BYTES: usize = 96;
const MAX_RAW_BYTES: usize = 1024 * 1024;
const MAX_COMPRESSED_BYTES: usize = 64 * 1024;
const MAX_WORDS_IN_GROUP: usize = 4 * 1024 * 1024;

/// Repeated phrases that occur in the same physical documents often have the
/// same per-group counts. Store their row-group vectors once per file.
#[derive(Serialize, Deserialize)]
struct GroupDictionary {
    field: i32,
    rows: u64,
    candidates_crc: u32,
    sizes: Vec<u32>,
    phrase_vectors: Vec<u16>,
    vectors: Vec<Vec<u32>>,
}

impl GroupDictionary {
    fn build(
        field: i32,
        rows: u64,
        candidates_crc: u32,
        groups: &[(u32, Vec<u32>)],
        phrases: usize,
    ) -> Option<Self> {
        if phrases == 0
            || groups.len().checked_mul(phrases)? > MAX_GROUP_CELLS
            || groups.iter().any(|(_, counts)| counts.len() != phrases)
        {
            return None;
        }
        let sizes = groups.iter().map(|(rows, _)| *rows).collect();
        let mut keys = HashMap::<Vec<u32>, u16>::new();
        let mut phrase_vectors = Vec::with_capacity(phrases);
        for index in 0..phrases {
            let counts: Vec<_> = groups.iter().map(|(_, counts)| counts[index]).collect();
            let next = u16::try_from(keys.len()).ok()?;
            let id = *keys.entry(counts).or_insert(next);
            phrase_vectors.push(id);
        }
        let mut vectors = vec![Vec::new(); keys.len()];
        for (key, id) in keys {
            vectors[usize::from(id)] = key;
        }
        Some(Self {
            field,
            rows,
            candidates_crc,
            sizes,
            phrase_vectors,
            vectors,
        })
    }

    fn selected(self, phrases: usize, term: usize) -> Option<Vec<(u32, u32)>> {
        if self.sizes.is_empty()
            || self.sizes.len().checked_mul(phrases)? > MAX_GROUP_CELLS
            || self.phrase_vectors.len() != phrases
            || self.vectors.len() > phrases
            || self.vectors.iter().any(|c| c.len() != self.sizes.len())
            || self
                .phrase_vectors
                .iter()
                .any(|id| usize::from(*id) >= self.vectors.len())
        {
            return None;
        }
        let vector = self
            .vectors
            .get(usize::from(*self.phrase_vectors.get(term)?))?;
        Some(self.sizes.into_iter().zip(vector.iter().copied()).collect())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Summary {
    #[serde(skip)]
    times: Option<std::sync::Arc<super::phrase_time::Summary>>,
    #[serde(skip)]
    groups: Option<std::sync::Arc<Vec<(u32, Vec<u32>)>>>,
    field: i32,
    rows: u64,
    anchors: Vec<String>,
    sequences: Vec<String>,
    counts: Vec<u64>,
    masks: Vec<Option<BTreeMap<u64, u64>>>,
}
impl Summary {
    pub fn encode(&self, field: i32) -> Option<String> {
        if field <= 0 || self.rows == 0 || self.sequences.is_empty() {
            return None;
        }
        let mut s = self.clone();
        s.field = field;
        let bytes = serde_json::to_vec(&s).ok()?;
        if bytes.len() > MAX_RAW_BYTES {
            return None;
        }
        let compressed = zstd::bulk::compress(&bytes, 3).ok()?;
        if compressed.len() > MAX_COMPRESSED_BYTES {
            return None;
        }
        Some(format!(
            "{:08x}.{}",
            crc32fast::hash(&bytes),
            base64::engine::general_purpose::STANDARD.encode(compressed)
        ))
    }
    pub fn encode_times(&self, field: i32) -> Option<String> {
        self.times
            .as_ref()?
            .encode(field, self.rows, &self.sequences)
    }

    /// Additional per-row-group counts, bound to the exact candidate dictionary.
    pub fn encode_groups(&self, field: i32) -> Option<String> {
        let groups = self.groups.as_deref()?;
        if field <= 0 || groups.is_empty() {
            return None;
        }
        let candidate_crc = crc32fast::hash(&serde_json::to_vec(&self.sequences).ok()?);
        let encode = |version: &str, raw: Vec<u8>| {
            if raw.len() > MAX_RAW_BYTES {
                return None;
            }
            let compressed = zstd::bulk::compress(&raw, 1).ok()?;
            if compressed.len() > MAX_COMPRESSED_BYTES {
                return None;
            }
            Some(format!(
                "{version}{:08x}.{}",
                crc32fast::hash(&raw),
                base64::engine::general_purpose::STANDARD.encode(compressed)
            ))
        };
        if groups.len() >= 8 {
            let dict = GroupDictionary::build(
                field,
                self.rows,
                candidate_crc,
                groups,
                self.sequences.len(),
            )?;
            if let Some(property) = encode("d.", serde_json::to_vec(&dict).ok()?) {
                return Some(property);
            }
        }
        encode(
            "",
            serde_json::to_vec(&(field, self.rows, candidate_crc, groups)).ok()?,
        )
    }

    fn decode(property: &str, field: i32, rows: u64) -> Option<Self> {
        let raw = checked_payload(property)?;
        let s: Self = serde_json::from_slice(&raw).ok()?;
        (s.field == field
            && s.rows == rows
            && s.anchors.len() <= 64
            && s.sequences.len() == s.counts.len()
            && s.masks.len() == s.counts.len()
            && s.sequences.len() <= 1600)
            .then_some(s)
    }
}
fn checked_payload(property: &str) -> Option<Vec<u8>> {
    if property.len() > MAX_COMPRESSED_BYTES * 2 {
        return None;
    }
    let (crc, b64) = property.split_once('.')?;
    let bytes = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
    let raw = zstd::bulk::decompress(&bytes, MAX_RAW_BYTES).ok()?;
    if crc32fast::hash(&raw) != u32::from_str_radix(crc, 16).ok()? {
        return None;
    }
    Some(raw)
}

#[derive(Default)]
pub(super) struct Builder {
    summary: Summary,
    ac: Option<AhoCorasick>,
}
impl Builder {
    fn seed(
        &mut self,
        docs: &[&str],
        starts: &[usize],
        classes: Option<&ClassBuilder>,
        rows: u32,
    ) -> Option<()> {
        let mut sample = vec![0u32; starts.len() - 1];
        for r in seed_rows(rows) {
            sample[classes.map_or(r, |c| c.map[r] as usize)] += 1;
        }
        let mut words = HashMap::new();
        let mut sequences: Vec<HashMap<String, u32>> = (0..9).map(|_| HashMap::new()).collect();
        let mut visits = 0usize;
        for (r, weight) in sample.into_iter().enumerate().filter(|(_, w)| *w > 0) {
            let doc = &docs[starts[r]..starts[r + 1]];
            visits = visits.checked_add(doc.len())?;
            if visits > 131_072 {
                return None;
            }
            for w in doc
                .iter()
                .copied()
                .filter(|w| w.len() <= 80)
                .collect::<HashSet<_>>()
            {
                *words.entry(w.to_owned()).or_default() += weight;
            }
            for n in 2..=8.min(doc.len()) {
                let unique: HashSet<_> = doc
                    .windows(n)
                    .filter(|w| {
                        w.iter().map(|s| s.len()).sum::<usize>() + n - 1 <= MAX_SEQUENCE_BYTES
                    })
                    .collect();
                for w in unique {
                    *sequences[n].entry(w.join(" ")).or_default() += weight;
                }
            }
        }
        fn top(map: HashMap<String, u32>, limit: usize, min: u32) -> Vec<String> {
            let mut v: Vec<_> = map.into_iter().filter(|(_, n)| *n >= min).collect();
            let rank =
                |a: &(String, u32), b: &(String, u32)| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0));
            if v.len() > limit {
                v.select_nth_unstable_by(limit, rank);
                v.truncate(limit);
            }
            v.sort_unstable_by(rank);
            v.into_iter().map(|(s, _)| s).collect()
        }
        self.summary.anchors = top(words, 64, 1);
        for (n, m) in sequences.into_iter().enumerate().skip(2) {
            let limit = match n {
                2..=4 => 128,
                5..=7 => 64,
                _ => 1024,
            };
            for s in top(m, limit, 2) {
                self.summary.sequences.push(s);
                self.summary.counts.push(0);
                self.summary.masks.push((n <= 4).then(BTreeMap::new));
            }
        }
        if self.summary.sequences.is_empty() {
            return None;
        }
        self.ac =
            Some(AhoCorasick::new(self.summary.sequences.iter().map(|s| format!(" {s} "))).ok()?);
        Some(())
    }
    pub(super) fn add(
        &mut self,
        terms: &HashMap<String, Occurrences>,
        lengths: &[u32],
        classes: Option<&ClassBuilder>,
        rows: u32,
        time: Option<super::phrase_time::Projection>,
    ) -> Option<()> {
        let mut starts = Vec::with_capacity(lengths.len() + 1);
        starts.push(0usize);
        let mut size = 0usize;
        for &n in lengths {
            size = size.checked_add(n as usize)?;
            starts.push(size);
        }
        if size > MAX_WORDS_IN_GROUP {
            return None;
        }
        let mut docs = vec![""; size];
        for (word, data) in terms {
            for &(r, p) in &data.points {
                docs[starts[r as usize] + p as usize] = word;
            }
        }
        if self.ac.is_none() {
            self.seed(&docs, &starts, classes, rows)?;
            self.summary.groups = groups_enabled().then(|| std::sync::Arc::new(Vec::new()));
        }
        if self.summary.groups.as_ref().is_some_and(|groups| {
            groups
                .len()
                .saturating_add(1)
                .saturating_mul(self.summary.counts.len())
                > MAX_GROUP_CELLS
        }) {
            self.summary.groups = None;
        }
        let mut temporal = if self.summary.rows == 0 || self.summary.times.is_some() {
            time.and_then(|t| {
                super::phrase_time::Group::new(
                    t,
                    classes.map(|c| (c.map.as_slice(), c.weights.len())),
                    rows,
                    self.summary.counts.len(),
                )
            })
        } else {
            None
        };
        if temporal.is_none() {
            self.summary.times = None;
        }
        let previous = (self.summary.groups.is_some()
            || temporal.as_ref().is_some_and(|t| t.uniform()))
        .then(|| self.summary.counts.clone());
        let ac = self.ac.as_ref()?;
        let anchors: HashMap<_, _> = self
            .summary
            .anchors
            .iter()
            .enumerate()
            .map(|(i, w)| (w.as_str(), 1u64 << i))
            .collect();
        let mut seen = vec![usize::MAX; self.summary.sequences.len()];
        let mut doc = String::new();
        // Homogeneous groups use the accumulated whole-group frequencies once.
        let mut split = temporal.as_mut().filter(|group| !group.uniform());
        for (r, b) in starts.windows(2).enumerate() {
            doc.clear();
            doc.push(' ');
            let mut mask = 0;
            for &w in &docs[b[0]..b[1]] {
                doc.push_str(w);
                doc.push(' ');
                if let Some(bit) = anchors.get(w) {
                    mask |= bit;
                }
            }
            let weight = classes.map_or(1, |c| u64::from(c.weights[r]));
            for m in ac.find_overlapping_iter(doc.as_bytes()) {
                let i = m.pattern().as_usize();
                if seen[i] == r {
                    continue;
                }
                seen[i] = r;
                self.summary.counts[i] += weight;
                if let Some(group) = split.as_deref_mut() {
                    group.mark(r, i);
                }
                if let Some(bins) = &mut self.summary.masks[i] {
                    *bins.entry(mask).or_default() += weight;
                    if bins.len() > 64 {
                        self.summary.masks[i] = None;
                    }
                }
            }
        }
        if let Some(group) = temporal {
            let state = self
                .summary
                .times
                .get_or_insert_with(|| std::sync::Arc::new(Default::default()));
            if std::sync::Arc::make_mut(state)
                .merge(group, previous.as_deref(), &self.summary.counts)
                .is_none()
            {
                self.summary.times = None;
            }
        }
        if let (Some(groups), Some(previous)) = (&mut self.summary.groups, previous) {
            // The matcher has visited each physical source row at most once per phrase.
            let delta = self
                .summary
                .counts
                .iter()
                .zip(previous)
                .map(|(&n, old)| u32::try_from(n - old).ok().filter(|&n| n <= rows))
                .collect::<Option<Vec<_>>>()?;
            std::sync::Arc::make_mut(groups).push((rows, delta));
        }
        self.summary.rows += u64::from(rows);
        Some(())
    }
    pub fn finish(self) -> Option<Summary> {
        self.ac.map(|_| self.summary)
    }
}

pub fn time_counts(
    property: &str,
    times: &str,
    word: i32,
    rows: u64,
    predicate: &Predicate,
    time: i32,
    width: i64,
    origin: i64,
) -> Option<BTreeMap<i64, u64>> {
    let Predicate::Phrase(terms) = predicate else {
        return None;
    };
    let s = Summary::decode(property, word, rows)?;
    let key = terms.join(" ");
    let term = s.sequences.iter().position(|p| *p == key)?;
    super::phrase_time::counts(
        times,
        word,
        rows,
        &s.sequences,
        term,
        s.counts[term],
        time,
        width,
        origin,
    )
}

/// Validate the full physical group domain before accepting a selected phrase's counts.
pub fn group_counts(
    property: &str,
    groups: &str,
    field: i32,
    rows: u64,
    predicate: &Predicate,
) -> Option<Vec<(u32, u64)>> {
    let Predicate::Phrase(words) = predicate else {
        return None;
    };
    let s = Summary::decode(property, field, rows)?;
    let key = words.join(" ");
    let term = s.sequences.iter().position(|v| v == &key)?;
    if groups.len() > MAX_COMPRESSED_BYTES * 2 {
        return None;
    }
    let dictionary = groups.strip_prefix("d.");
    let (crc, encoded) = dictionary.unwrap_or(groups).split_once('.')?;
    let encoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    let raw = zstd::bulk::decompress(&encoded, MAX_RAW_BYTES).ok()?;
    if crc32fast::hash(&raw) != u32::from_str_radix(crc, 16).ok()? {
        return None;
    }
    let expected_hash = crc32fast::hash(&serde_json::to_vec(&s.sequences).ok()?);
    let selected = if dictionary.is_some() {
        let values: GroupDictionary = serde_json::from_slice(&raw).ok()?;
        if values.field != field || values.rows != rows || values.candidates_crc != expected_hash {
            return None;
        }
        values.selected(s.sequences.len(), term)?
    } else {
        let (id, n, hash, groups): (i32, u64, u32, Vec<(u32, Vec<u32>)>) =
            serde_json::from_slice(&raw).ok()?;
        if id != field
            || n != rows
            || hash != expected_hash
            || groups.len().checked_mul(s.sequences.len())? > MAX_GROUP_CELLS
        {
            return None;
        }
        groups
            .into_iter()
            .map(|(size, counts)| (counts.len() == s.sequences.len()).then(|| (size, counts[term])))
            .collect::<Option<Vec<_>>>()?
    };
    let mut domain = 0u64;
    let mut matched = 0u64;
    let mut result = Vec::with_capacity(selected.len());
    for (size, count) in selected {
        if size == 0 || count > size {
            return None;
        }
        domain = domain.checked_add(u64::from(size))?;
        matched = matched.checked_add(u64::from(count))?;
        result.push((size, u64::from(count)));
    }
    (domain == rows && matched == s.counts[term]).then_some(result)
}

/// Exact conditional counts for one tracked phrase and an optional same-field
/// word predicate. Union additionally needs its independent word count.
pub fn match_count(
    property: &str,
    field: i32,
    rows: u64,
    p: &Predicate,
    word_total: impl FnOnce(&Predicate) -> Option<u64>,
) -> Option<u64> {
    let (phrase, other) = match p {
        Predicate::Phrase(v) => (v, None),
        Predicate::And(a, b) | Predicate::Or(a, b) => match (&**a, &**b) {
            (Predicate::Phrase(v), term @ (Predicate::All(_) | Predicate::Any(_)))
            | (term @ (Predicate::All(_) | Predicate::Any(_)), Predicate::Phrase(v)) => {
                (v, Some(term))
            }
            _ => return None,
        },
        _ => return None,
    };
    let raw = checked_payload(property)?;
    let s = lookup::Counts::decode(&raw, field, rows)?;
    let (i, total) = s.phrase(phrase)?;
    if total > rows {
        return None;
    }
    let Some(other) = other else {
        return Some(total);
    };
    let mask = other.terms().iter().try_fold(0u64, |m, w| {
        Some(m | 1u64.checked_shl(s.anchor(w)? as u32)?)
    })?;
    let bins = s.bins(i)?;
    let (mut population, mut matched) = (0u64, 0u64);
    for (bits, weight) in bins {
        population = population.checked_add(weight)?;
        if if matches!(other, Predicate::All(_)) {
            bits & mask == mask
        } else {
            bits & mask != 0
        } {
            matched = matched.checked_add(weight)?;
        }
    }
    if population != total {
        return None;
    }
    if matches!(p, Predicate::And(..)) {
        Some(matched)
    } else {
        let sum = total
            .checked_add(word_total(other)?)?
            .checked_sub(matched)?;
        (sum <= rows).then_some(sum)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::positions::PositionWriter;
    #[test]
    fn repeated_group_vectors_remain_exact_on_wide_files() {
        let g: Vec<_> = (0..80).map(|i| (1000, vec![i, i / 2, i])).collect();
        let sums: Vec<_> = (0..3)
            .map(|j| g.iter().map(|(_, counts)| u64::from(counts[j])).sum())
            .collect();
        let summary = Summary {
            rows: 80000,
            sequences: vec![
                "one phrase".into(),
                "other phrase".into(),
                "same rows".into(),
            ],
            counts: sums,
            masks: vec![None, None, None],
            groups: Some(std::sync::Arc::new(g.clone())),
            ..Default::default()
        };
        let dict = GroupDictionary::build(8, 80000, 42, &g, 3).unwrap();
        assert_eq!(dict.vectors.len(), 2);
        let encoded = summary.encode_groups(8).unwrap();
        assert!(encoded.starts_with("d."));
        let counts = group_counts(
            &summary.encode(8).unwrap(),
            &encoded,
            8,
            80000,
            &Predicate::Phrase(vec!["same".into(), "rows".into()]),
        )
        .unwrap();
        assert_eq!(
            counts,
            g.iter()
                .map(|(sz, c)| (*sz, u64::from(c[2])))
                .collect::<Vec<_>>()
        );
    }
    #[test]
    fn seed_visits_distinct_physical_rows_across_the_group() {
        assert_eq!(seed_rows(0).count(), 0);
        assert!(seed_rows(5).eq(0..5));
        assert!(seed_rows(SEED_ROWS * 3).eq((0..SEED_ROWS as usize * 3).step_by(3)));
        let large: Vec<_> = seed_rows(u32::MAX).collect();
        assert_eq!(large.len(), SEED_ROWS as usize);
        assert!(large.windows(2).all(|w| w[0] < w[1]));
        assert!(large.last().copied().unwrap() > u32::MAX as usize / 2);
    }

    #[test]
    fn phrase_group_counts_bind_candidate_order_row_domain_and_weighted_total() {
        let summary = Summary {
            rows: 7,
            anchors: vec![],
            sequences: vec!["first pair".into(), "second pair".into()],
            counts: vec![3, 2],
            masks: vec![None, None],
            groups: Some(std::sync::Arc::new(vec![(4, vec![2, 0]), (3, vec![1, 2])])),
            ..Default::default()
        };
        let groups = summary.encode_groups(4).unwrap();
        let property = summary.encode(4).unwrap();
        let p = Predicate::Phrase(vec!["second".into(), "pair".into()]);
        assert_eq!(
            group_counts(&property, &groups, 4, 7, &p),
            Some(vec![(4, 0), (3, 2)])
        );
        assert!(group_counts(&property, &groups, 4, 8, &p).is_none());
        assert!(group_counts(&property, &groups, 11, 7, &p).is_none());
        let mut mismatch = summary.clone();
        mismatch.sequences.reverse();
        assert!(group_counts(&mismatch.encode(4).unwrap(), &groups, 4, 7, &p).is_none());
        let mut mismatch = summary;
        mismatch.counts[1] = 5;
        assert!(group_counts(&mismatch.encode(4).unwrap(), &groups, 4, 7, &p).is_none());
    }
    #[test]
    fn overlapping_sequences_and_compounds_use_full_source_weights_and_later_groups() {
        let mut writer = PositionWriter::new(160);
        writer.phrase_builder = Some(Builder::default());
        writer.class_builder = Some(Default::default());
        for line in ["a a a tag", "a a", "a a a tag", "tag a", ""] {
            writer.push(line)
        }
        writer.finish_group(5);
        for line in ["a a late", "a a late", "missing", "a a a tag"] {
            writer.push(line)
        }
        writer.finish_group(4);
        let p = writer.finish().unwrap().phrases.unwrap().encode(8).unwrap();
        let phrase = || Predicate::Phrase(vec!["a".into(), "a".into()]);
        let term = || Predicate::All(vec!["tag".into()]);
        assert_eq!(match_count(&p, 8, 9, &phrase(), |_| None), Some(6));
        assert_eq!(
            match_count(
                &p,
                8,
                9,
                &Predicate::And(Box::new(phrase()), Box::new(term())),
                |_| None
            ),
            Some(3)
        );
        assert_eq!(
            match_count(
                &p,
                8,
                9,
                &Predicate::Or(Box::new(phrase()), Box::new(term())),
                |_| Some(4)
            ),
            Some(7)
        );
        assert_eq!(
            match_count(
                &p,
                8,
                9,
                &Predicate::Phrase(vec!["a".into(), "late".into()]),
                |_| None
            ),
            None
        );
        assert_eq!(match_count(&p, 9, 9, &phrase(), |_| None), None);
    }
}
