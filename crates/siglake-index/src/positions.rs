//! Uncapped word positions, scoped to each immutable source row.

use crate::{
    segmented::{Lookup, RangeSource, SegmentedReader, SegmentedWriter},
    InvertedIndex,
};
use serde::{Deserialize, Serialize};
use siglake_bloom::full_text::{fold, words};
use std::collections::HashMap;
mod classes;
mod ordinals;
use ordinals::{PackedRows, RowEnds};
pub mod phrase_time;
pub mod phrases;
mod prefixes;
pub mod presence;
pub mod signatures;
mod wildcards;
pub use classes::{GroupClasses, PositionSource};

pub const BLOB_TYPE: &str = "siglake.word-positions.v1";
pub const LAYOUT: &str = "siglake.word-layout.v1";

pub fn writes_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED
        .get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_INDEX_WRITES").is_ok_and(|v| v == "1"))
}

/// Omit the legacy point dictionary only when full positions were requested.
pub fn position_only() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    writes_enabled()
        && *ENABLED
            .get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_INDEX_ONLY").is_ok_and(|v| v == "1"))
}

/// Each row owns an independent range of virtual ordinals. Its stride covers
/// the longest word sequence in this physical group.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Group {
    pub rows: u32,
    pub stride: u32,
    /// For wide groups, each row owns exactly its number of tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    packed: Option<PackedRows>,
    /// Sum of full word counts. Older position blobs lack per-row lengths.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<u64>,
    /// Present when identical source text shares one posting sequence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub classes: Option<GroupClasses>,
    /// Compact reversible dictionary keys and first-use class codes.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub compact: bool,
}

impl Group {
    fn stream_stride(&self) -> u32 {
        if self.packed.is_some() {
            1
        } else {
            self.stride
        }
    }

    fn span(&self) -> Option<u32> {
        if let Some(packed) = self.packed {
            // Older readers ignore this optional field and must decline this
            // group on its directory length before interpreting any postings.
            (self.indexed_rows() <= classes::MAX_GROUP_ROWS
                && u64::from(packed.span) < u64::from(self.indexed_rows()) * u64::from(self.stride))
            .then_some(packed.span)
        } else {
            self.indexed_rows().checked_mul(self.stride)
        }
    }

    fn read_ends<S: RangeSource>(&self, source: &S) -> Option<Option<RowEnds>> {
        match self.packed {
            Some(p) => Some(Some(p.read(source, self.indexed_rows(), self.stride)?)),
            None => Some(None),
        }
    }

    fn indexed_rows(&self) -> u32 {
        self.classes.map_or(self.rows, |c| c.count)
    }
}
#[derive(Clone, Debug)]
pub struct PositionBlob {
    /// Every group supplied its physical representatives from the serialized summary.
    pub rank_projection_consistent: bool,
    pub signatures: Option<Vec<u8>>,
    pub layout: Vec<Group>,
    pub bytes: Vec<u8>,
    pub frequencies: Option<crate::frequent::FrequencyBuilder>,
    pub phrases: Option<phrases::Summary>,
    pub presence: Option<presence::Summary>,
}

#[derive(Default)]
struct Occurrences {
    points: Vec<(u32, u32)>,
    documents: u32,
    last_tf: u32,
    max_tf: u32,
}
impl Occurrences {
    fn push(&mut self, row: u32, pos: u32) {
        if self.points.last().is_some_and(|&(r, _)| r == row) {
            self.last_tf += 1
        } else {
            self.documents += 1;
            self.last_tf = 1
        }
        self.max_tf = self.max_tf.max(self.last_tf);
        self.points.push((row, pos));
    }
}

pub struct PositionWriter {
    rank_projection_consistent: bool,
    late_words: Option<signatures::LateWords>,
    signatures: Option<signatures::Builder>,
    segments: SegmentedWriter,
    groups: Vec<Group>,
    terms: HashMap<String, Occurrences>,
    frequencies: Option<crate::frequent::FrequencyBuilder>,
    rows: u32,
    max_words: u32,
    lengths: Vec<u32>,
    class_builder: Option<classes::ClassBuilder>,
    attachments: Vec<u8>,
    presence: Option<presence::Summary>,
    compact: bool,
    phrase_builder: Option<phrases::Builder>,
    valid: bool,
}

impl PositionWriter {
    /// Physical rows retained by the ranking summary in the completed group,
    /// with their stable sequence number. Rows are relative to the group start.
    pub fn ranking_representatives(&self, first: u64) -> Option<Vec<(u32, u32)>> {
        if !self.rank_projection_consistent {
            return None;
        }
        self.late_words
            .as_ref()
            .and_then(|late| late.expanded.as_ref())
            .or(self.signatures.as_ref())?
            .representatives_since(first)
    }

    /// Encoded postings and class maps of completed physical groups.
    pub fn encoded_bytes(&self) -> usize {
        self.segments
            .encoded_bytes()
            .saturating_add(self.attachments.len())
    }

    pub fn new(block_bytes: usize) -> Self {
        Self {
            rank_projection_consistent: true,
            late_words: signatures::LateWords::configured(),
            signatures: signatures::enabled().then(signatures::Builder::default),
            segments: if std::env::var("SIGLAKE_POSITIONAL_SPLIT_STREAMS").is_ok_and(|v| v == "1") {
                SegmentedWriter::new_position_streams(block_bytes)
            } else {
                SegmentedWriter::new_v2(block_bytes)
            },
            groups: Vec::new(),
            terms: HashMap::new(),
            frequencies: crate::frequent::enabled()
                .then(crate::frequent::FrequencyBuilder::default),
            rows: 0,
            max_words: 0,
            lengths: Vec::new(),
            class_builder: classes::enabled().then(classes::ClassBuilder::default),
            attachments: Vec::new(),
            presence: (presence::enabled() || presence::sparse::enabled())
                .then(presence::Summary::default),
            compact: std::env::var("SIGLAKE_POSITIONAL_COMPACT_ENCODING").is_ok_and(|v| v == "1"),
            phrase_builder: phrases::enabled().then(phrases::Builder::default),
            valid: true,
        }
    }
    /// Bind an optional scalar equality to ranked representatives at file creation.
    pub fn set_rank_equality(&mut self, field: i32) {
        if let Some(summary) = &mut self.signatures {
            summary.set_equality(field);
        }
    }
    /// Supply exactly one scalar category per physical input row.
    pub fn capture_rank_equality<'a>(&mut self, values: impl Iterator<Item = Option<&'a str>>) {
        let Some(seed) = &mut self.signatures else {
            return;
        };
        if let Some(expanded) = self
            .late_words
            .as_mut()
            .and_then(|late| late.expanded.as_mut())
        {
            let values: Vec<_> = values.collect();
            expanded.capture_equality(values.iter().copied());
            seed.capture_equality(values.into_iter());
        } else {
            seed.capture_equality(values);
        }
    }

    pub fn set_facets(&mut self, fields: &[i32], time: Option<(i32, i64)>) {
        if let Some(frequencies) = self.frequencies.as_mut() {
            frequencies.facets =
                crate::frequent::facets::Builder::new(fields).and_then(|mut facets| {
                    if let Some((id, width)) = time {
                        facets.time_dimension(id, width)?
                    }
                    Some(facets)
                });
        }
    }

    pub fn capture_facets(
        &mut self,
        capture: impl FnOnce(&mut crate::frequent::facets::Builder) -> Option<()>,
    ) {
        if let Some(frequencies) = self.frequencies.as_mut() {
            if frequencies
                .facets
                .as_mut()
                .is_some_and(|facets| capture(facets).is_none())
            {
                frequencies.facets = None;
            }
        }
    }

    pub fn push(&mut self, text: &str) {
        if !self.valid {
            return;
        }
        if self.rows == u32::MAX
            || self.class_builder.is_some() && self.rows >= classes::MAX_GROUP_ROWS
        {
            self.valid = false;
            return;
        }
        self.rows += 1;
        if let Some(classes) = self.class_builder.as_mut() {
            if !classes.add(text) {
                return;
            }
        }
        let row = self.lengths.len() as u32;
        let mut length = 0;
        for (pos, word) in words(text).enumerate() {
            let Ok(pos) = u32::try_from(pos) else {
                self.valid = false;
                return;
            };
            let term = fold(word);
            if let Some(postings) = self.terms.get_mut(term.as_ref()) {
                postings.push(row, pos);
            } else {
                let mut postings = Occurrences::default();
                postings.push(row, pos);
                self.terms.insert(term.into_owned(), postings);
            }
            let Some(n) = pos.checked_add(1) else {
                self.valid = false;
                return;
            };
            length = n;
            self.max_words = self.max_words.max(n);
        }
        self.lengths.push(length);
    }

    pub fn finish_group(&mut self, rows: u32) {
        if !self.valid || rows != self.rows {
            self.valid = false;
            self.terms.clear();
            return;
        }
        let stride = self.max_words.max(1);
        let classes = self
            .class_builder
            .as_mut()
            .map(std::mem::take)
            .filter(|c| c.weights.len() < rows as usize);
        let indexed_rows = self.lengths.len() as u32;
        let Some((virtual_rows, ends)) =
            ordinals::group_domain(&self.lengths, stride, self.segments.n_rows())
        else {
            self.valid = false;
            self.terms.clear();
            return;
        };
        let time = if self.phrase_builder.is_some() && phrase_time::enabled() {
            self.frequencies
                .as_ref()
                .and_then(|f| f.facets.as_ref())
                .and_then(|f| f.time_runs(rows))
        } else {
            None
        };
        if let Some(frequencies) = self.frequencies.as_mut() {
            if let Some(classes) = &classes {
                for points in self.terms.values_mut() {
                    points.documents = 0;
                    let mut last = None;
                    for &(row, _) in &points.points {
                        if last != Some(row) {
                            points.documents += classes.weights[row as usize];
                            last = Some(row);
                        }
                    }
                }
            }
            let terms = &self.terms;
            if prefixes::enabled() {
                prefixes::add(
                    frequencies,
                    terms,
                    indexed_rows,
                    classes.as_ref().map(|c| c.weights.as_slice()),
                );
            }
            if wildcards::enabled() {
                wildcards::add(
                    frequencies,
                    terms,
                    indexed_rows,
                    classes.as_ref().map(|c| c.weights.as_slice()),
                );
            }
            frequencies.add_weighted(
                rows,
                classes.as_ref().map(|c| c.weights.as_slice()),
                classes.as_ref().map(|c| c.map.as_slice()),
                terms
                    .iter()
                    .map(|(term, data)| (term.as_str(), data.documents)),
                true,
                |term, mark| {
                    let data = terms.get(term)?;
                    if let Some((masks, bit)) = mark {
                        for &(row, _) in &data.points {
                            masks[row as usize] |= bit;
                        }
                    }
                    Some((data.documents, data.max_tf))
                },
            );
        }
        if let Some(p) = self.presence.as_mut() {
            if p.add(
                &self.terms,
                rows,
                indexed_rows,
                classes.as_ref().map(|c| c.weights.as_slice()),
            )
            .is_none()
            {
                self.presence = None;
            }
        }
        if let Some(p) = self.phrase_builder.as_mut() {
            if p.add(&self.terms, &self.lengths, classes.as_ref(), rows, time)
                .is_none()
            {
                self.phrase_builder = None;
            }
        }
        if let (Some(late), Some(seed)) = (&mut self.late_words, &self.signatures) {
            if late
                .add(
                    seed,
                    self.presence.as_ref(),
                    &self.terms,
                    classes.as_ref(),
                    indexed_rows,
                    rows,
                )
                .is_none()
            {
                self.rank_projection_consistent = false;
                self.late_words = None;
            }
        }
        if let Some(summary) = self.signatures.as_mut() {
            if summary
                .add(&self.terms, classes.as_ref(), indexed_rows, rows)
                .is_none()
            {
                self.signatures = None;
            }
        }
        let mut postings: std::collections::BTreeMap<_, _> = std::mem::take(&mut self.terms)
            .into_iter()
            .map(|(term, points)| {
                let ordinals = points
                    .points
                    .into_iter()
                    .map(|(row, pos)| match &ends {
                        Some(e) => e.ordinal(row, pos),
                        None => row * stride + pos,
                    })
                    .collect();
                (key(&term, self.compact), ordinals)
            })
            .collect();
        let tokens = self
            .lengths
            .iter()
            .enumerate()
            .map(|(i, &n)| u64::from(n) * classes.as_ref().map_or(1, |c| u64::from(c.weights[i])))
            .sum();
        if let Some(summary) = self.frequencies.as_mut() {
            *summary.token_total.get_or_insert(0) += u128::from(tokens);
        }
        let classes = classes.map(|c| c.encode(&mut self.attachments, self.compact));
        let packed = if ends.is_some() {
            Some(PackedRows {
                span: virtual_rows,
                lengths: classes::Frame::append(&self.lengths, &mut self.attachments),
            })
        } else {
            let terminals: Vec<_> = self
                .lengths
                .iter()
                .enumerate()
                .filter_map(|(row, n)| n.checked_sub(1).map(|last| row as u32 * stride + last))
                .collect();
            if !terminals.is_empty() {
                postings.insert("len".into(), terminals);
            }
            None
        };
        self.lengths.clear();
        self.segments.push_group_with_stride(
            &InvertedIndex {
                postings,
                n_rows: virtual_rows,
            },
            if packed.is_some() { 1 } else { stride },
        );
        self.groups.push(Group {
            rows,
            stride,
            tokens: Some(tokens),
            classes,
            packed,
            compact: self.compact,
        });
        self.rows = 0;
        self.max_words = 0;
    }
    pub fn finish(mut self) -> Option<PositionBlob> {
        if !self.valid || self.rows != 0 {
            return None;
        }
        let signatures = self.signatures.and_then(|seed| {
            let tokens = self
                .groups
                .iter()
                .try_fold(0u64, |total, group| total.checked_add(group.tokens?));
            if let Some(expanded) = self.late_words.take().and_then(|late| late.expanded) {
                if let Some(bytes) = expanded.finish(tokens) {
                    return Some(bytes);
                }
                self.rank_projection_consistent = false;
            }
            seed.finish(tokens)
        });
        Some(PositionBlob {
            signatures,
            rank_projection_consistent: self.rank_projection_consistent,
            layout: self.groups,
            bytes: if self.attachments.is_empty() {
                self.segments.finish()
            } else {
                self.attachments.extend(self.segments.finish());
                self.attachments
            },
            frequencies: self.frequencies,
            phrases: self.phrase_builder.and_then(|p| p.finish()),
            presence: self.presence,
        })
    }
}

/// Store arbitrary folded UTF-8 inside the point dictionary's ASCII key space.
fn key(folded: &str, compact: bool) -> String {
    if compact {
        // ASCII words retain their spelling. Escape z and non-ASCII bytes
        // with a prefix-free alphabet, preserving arbitrary word prefixes.
        // Keep even an empty or one-character lookup in the dictionary key domain.
        let mut out = String::with_capacity(folded.len() + 3);
        out.push_str("www");
        for b in folded.bytes() {
            match b {
                b'z' => out.push_str("zz"),
                b'a'..=b'y' | b'0'..=b'9' => out.push(b as char),
                _ => {
                    out.push('z');
                    out.push((b'a' + (b >> 4)) as char);
                    out.push((b'a' + (b & 15)) as char);
                }
            }
        }
        return out;
    }
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(1 + folded.len() * 2);
    s.push('w');
    for byte in folded.bytes() {
        s.push(HEX[(byte >> 4) as usize] as char);
        s.push(HEX[(byte & 15) as usize] as char)
    }
    s
}

#[derive(Clone, Debug)]
pub enum Predicate {
    Phrase(Vec<String>),
    Pattern(siglake_bloom::full_text::WordPattern),
    All(Vec<String>),
    Any(Vec<String>),
    Prefix(Vec<String>),
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
    AndNot(Box<Predicate>, Box<Predicate>),
    /// Ordered words at most the requested distance apart. A reverse adjacent pair costs two.
    Pair {
        terms: [String; 2],
        max_distance: u32,
    },
}

impl Predicate {
    pub fn all_terms(&self) -> Vec<String> {
        match self {
            Self::And(a, b) | Self::Or(a, b) | Self::AndNot(a, b) => {
                let mut terms = a.all_terms();
                terms.extend(b.all_terms());
                terms
            }
            _ => self.terms().to_vec(),
        }
    }
    /// Word predicates on a non-null input are always true or false.
    /// A missing word pair yields SQL NULL even when its input exists.
    pub fn total_on_present_text(&self) -> bool {
        match self {
            Self::Pair { .. } => false,
            Self::And(a, b) | Self::Or(a, b) | Self::AndNot(a, b) => {
                a.total_on_present_text() && b.total_on_present_text()
            }
            _ => true,
        }
    }
    pub fn terms(&self) -> &[String] {
        match self {
            Self::Phrase(t) | Self::All(t) | Self::Any(t) | Self::Prefix(t) => t,
            Self::Pair { terms, .. } => terms,
            Self::Pattern(p) => std::slice::from_ref(p.literal()),
            Self::And(..) | Self::Or(..) | Self::AndNot(..) => &[],
        }
    }
}

#[derive(Clone, Debug)]
pub struct WordLookup {
    /// Unicode-folded search term or prefix.
    pub term: String,
    pub prefix: bool,
}

#[derive(Debug)]
pub struct TermPostings {
    pub word: String,
    /// Sorted group-relative word positions; use `PostingBlock::row_bounds` to resolve a row.
    pub ordinals: Vec<u32>,
}

#[derive(Debug)]
pub struct PostingBlock {
    pub first_row: u64,
    pub rows: u32,
    /// Longest row in words, with a minimum of one.
    pub stride: u32,
    pub(crate) ends: Option<RowEnds>,
    pub terms: Vec<TermPostings>,
    pub lengths: Option<Vec<u32>>,
    pub total_tokens: Option<u64>,
}

impl PostingBlock {
    /// Row ordinal and its inclusive group-relative posting bounds.
    pub fn row_bounds(&self, point: u32) -> Option<(u32, u32, u32)> {
        ordinals::bounds(point, self.stride, self.ends.as_ref())
            .filter(|(row, _, _)| *row < self.rows)
    }
    pub(crate) fn span(&self) -> Option<u32> {
        match self.ends.as_ref() {
            Some(e) => Some(e.span()),
            None => self.rows.checked_mul(self.stride),
        }
    }
}

/// Occurrences for each distinct indexed text and its physical Parquet rows.
/// Uncompressed groups address physical rows directly.
#[derive(Debug)]
pub struct RankPostingBlock {
    pub positions: PostingBlock,
    pub physical_classes: Option<Vec<u32>>,
}
impl RankPostingBlock {
    pub fn physical_rows(&self) -> usize {
        self.physical_classes
            .as_ref()
            .map_or(self.positions.rows as usize, Vec::len)
    }
}

fn decode_key(key: &str, compact: bool) -> Option<String> {
    if compact {
        let mut encoded = key.strip_prefix("www")?.bytes();
        let mut bytes = Vec::new();
        while let Some(b) = encoded.next() {
            bytes.push(match b {
                b'z' => match encoded.next()? {
                    b'z' => b'z',
                    a @ b'a'..=b'p' => {
                        let b = encoded.next()?.checked_sub(b'a')?;
                        if b > 15 {
                            return None;
                        }
                        ((a - b'a') << 4) | b
                    }
                    _ => return None,
                },
                b'a'..=b'y' | b'0'..=b'9' => b,
                _ => return None,
            });
        }
        return (!bytes.is_empty())
            .then(|| String::from_utf8(bytes).ok())
            .flatten();
    }
    let bytes = key.strip_prefix('w')?.as_bytes();
    if bytes.is_empty() || bytes.len() % 2 != 0 {
        return None;
    }
    let digits = bytes
        .chunks_exact(2)
        .map(|pair| {
            let hex = std::str::from_utf8(pair).ok()?;
            u8::from_str_radix(hex, 16).ok()
        })
        .collect::<Option<Vec<_>>>()?;
    String::from_utf8(digits).ok()
}

pub fn valid_domain<S: RangeSource>(
    reader: &SegmentedReader<S>,
    groups: &[Group],
    records: u64,
) -> Option<()> {
    if !reader
        .directory()
        .matches_position_strides(groups.iter().map(Group::stream_stride))
        || reader.n_groups() != groups.len()
    {
        return None;
    }
    let mut count = 0u64;
    let mut ranges = Vec::with_capacity(groups.len());
    for g in groups {
        if g.stride == 0
            || g.tokens
                .is_some_and(|n| n > u64::from(g.rows) * u64::from(g.stride))
        {
            return None;
        }
        count = count.checked_add(u64::from(g.rows))?;
        ranges.push(u64::from(g.span()?));
    }
    (records == count && reader.matches_row_groups(&ranges)).then_some(())
}

#[expect(clippy::too_many_arguments, reason = "Preserve the public query API.")]
pub fn read_group<S: RangeSource>(
    reader: &SegmentedReader<S>,
    groups: &[Group],
    records: u64,
    index: usize,
    lookups: &[WordLookup],
    with_lengths: bool,
    max_terms: usize,
    max_occurrences: usize,
) -> Option<PostingBlock> {
    let mut ranked = read_rank_group(
        reader,
        groups,
        records,
        index,
        lookups,
        with_lengths,
        max_terms,
        max_occurrences,
    )?;
    let g = *groups.get(index)?;
    if let Some(map) = ranked.physical_classes {
        classes::expand(
            &mut ranked.positions.terms,
            &mut ranked.positions.lengths,
            &map,
            g,
            max_occurrences,
            &mut ranked.positions.ends,
        )?;
        ranked.positions.rows = g.rows;
    }
    Some(ranked.positions)
}

#[expect(clippy::too_many_arguments, reason = "Preserve the public query API.")]
pub fn read_rank_group<S: RangeSource>(
    reader: &SegmentedReader<S>,
    groups: &[Group],
    records: u64,
    index: usize,
    lookups: &[WordLookup],
    with_lengths: bool,
    max_terms: usize,
    max_occurrences: usize,
) -> Option<RankPostingBlock> {
    valid_domain(reader, groups, records)?;
    let g = *groups.get(index)?;
    let first_row = groups[..index].iter().map(|g| u64::from(g.rows)).sum();
    let start: u32 = groups[..index]
        .iter()
        .try_fold(0u32, |n, g| n.checked_add(g.span()?))?;
    let mut dictionary = std::collections::BTreeMap::new();
    let mut ready = true;
    for lookup in lookups {
        if lookup.term.is_empty() {
            return None;
        }
        let key = key(&fold(&lookup.term), g.compact);
        if lookup.prefix {
            match reader.terms_with_prefix(index, &key, max_terms) {
                Some(found) => dictionary.extend(found),
                None => ready = false,
            }
        } else {
            match reader.frequency_in_group(index, &key) {
                Some(0) => {}
                Some(df) => {
                    dictionary.insert(key, df);
                }
                None => ready = false,
            }
        }
        if dictionary.len() > max_terms {
            return None;
        }
    }
    if !ready {
        return None;
    }
    let amount = dictionary
        .values()
        .try_fold(0usize, |n, &df| n.checked_add(df as usize))?;
    if amount > max_occurrences
        || with_lengths && (g.tokens.is_none() || g.rows as usize > max_occurrences)
    {
        return None;
    }
    let ends = g.read_ends(reader.source());
    let mut postings = Vec::new();
    for key in dictionary.into_keys() {
        let word = decode_key(&key, g.compact)?;
        match reader.postings_in_groups(&key, Some(&[index])) {
            Lookup::Rows(mut ordinals) => {
                for point in &mut ordinals {
                    *point = point.checked_sub(start)?
                }
                postings.push(TermPostings { word, ordinals });
            }
            _ => ready = false,
        }
    }
    let ends = ends?;
    let lengths = if with_lengths && ends.is_some() {
        ends.as_ref().map(RowEnds::lengths)
    } else if with_lengths {
        let mut lengths = vec![0u32; g.indexed_rows() as usize];
        match reader.postings_in_groups("len", Some(&[index])) {
            Lookup::Rows(points) => {
                for point in points {
                    let p = point.checked_sub(start)?;
                    let length = lengths.get_mut((p / g.stride) as usize)?;
                    if *length != 0 {
                        return None;
                    }
                    *length = p % g.stride + 1;
                }
            }
            Lookup::Absent => {}
            Lookup::Unanswerable => ready = false,
        }
        Some(lengths)
    } else {
        None
    };
    let map = match g.classes {
        Some(classes) => Some(classes.read_map(reader.source(), g.rows)?),
        None => None,
    };
    if let Some(values) = &lengths {
        let total = match map.as_deref() {
            Some(classes) => classes.iter().try_fold(0u64, |n, &class| {
                n.checked_add(u64::from(*values.get(class as usize)?))
            })?,
            None => values.iter().map(|&length| u64::from(length)).sum(),
        };
        ready &= Some(total) == g.tokens;
    }
    ready.then_some(RankPostingBlock {
        positions: PostingBlock {
            first_row,
            rows: g.indexed_rows(),
            stride: g.stride,
            ends,
            terms: postings,
            lengths,
            total_tokens: g.tokens,
        },
        physical_classes: map,
    })
}

/// Exact group-relative membership in physical Parquet order.
#[derive(Debug)]
pub struct PhysicalRowSet {
    pub first_row: u64,
    pub rows: u32,
    pub words: Vec<u64>,
}

pub fn physical_rows<S: RangeSource>(
    reader: &SegmentedReader<S>,
    groups: &[Group],
    records: u64,
    index: usize,
    predicate: &Predicate,
    max_group_rows: usize,
) -> Option<PhysicalRowSet> {
    valid_domain(reader, groups, records)?;
    let &g = groups.get(index)?;
    if g.rows as usize > max_group_rows {
        return None;
    }
    let offset = groups[..index]
        .iter()
        .try_fold(0u32, |n, g| n.checked_add(g.span()?))?;
    let ends = g.read_ends(reader.source())?;
    let matching = matching_group_rows(reader, index, g, offset, ends.as_ref(), predicate);
    let mut words = vec![0u64; (g.rows as usize).div_ceil(64)];
    let mut mark = |r: u32| {
        *words.get_mut(r as usize / 64)? |= 1u64 << (r % 64);
        Some(())
    };
    if let Some(classes) = g.classes {
        let map = classes.read_map(reader.source(), g.rows);
        let matching = matching?;
        let mut hits = vec![false; g.indexed_rows() as usize];
        for r in matching {
            *hits.get_mut(r as usize)? = true;
        }
        for (row, class) in map?.into_iter().enumerate() {
            if *hits.get(class as usize)? {
                mark(row as u32)?;
            }
        }
    } else {
        for r in matching? {
            mark(r)?;
        }
    }
    Some(PhysicalRowSet {
        first_row: groups[..index].iter().map(|g| u64::from(g.rows)).sum(),
        rows: g.rows,
        words,
    })
}

pub fn count<S: RangeSource>(
    reader: &SegmentedReader<S>,
    groups: &[Group],
    records: u64,
    predicate: &Predicate,
) -> Option<u64> {
    let mut total = 0u64;
    visit_group_counts(reader, groups, records, predicate, |_, n| total += n)?;
    Some(total)
}

/// Physical rows and exact matching rows for each group, in file order.
/// Visit all groups even while the range source is gathering IO for a stage.
pub fn group_counts<S: RangeSource>(
    reader: &SegmentedReader<S>,
    groups: &[Group],
    records: u64,
    predicate: &Predicate,
) -> Option<Vec<(u32, u64)>> {
    let mut counts = Vec::with_capacity(groups.len());
    visit_group_counts(reader, groups, records, predicate, |rows, n| {
        counts.push((rows, n))
    })?;
    Some(counts)
}

fn visit_group_counts<S: RangeSource>(
    reader: &SegmentedReader<S>,
    groups: &[Group],
    records: u64,
    predicate: &Predicate,
    mut apply: impl FnMut(u32, u64),
) -> Option<()> {
    valid_domain(reader, groups, records)?;
    let mut complete = true;
    let mut offset = 0u32;
    for (i, g) in groups.iter().enumerate() {
        let rows = g
            .read_ends(reader.source())
            .and_then(|ends| matching_group_rows(reader, i, *g, offset, ends.as_ref(), predicate));
        let count = if let Some(classes) = g.classes {
            let weights = classes.read_weights(reader.source(), g.rows);
            rows.and_then(|rows| {
                let weights = weights?;
                rows.into_iter().try_fold(0u64, |s, row| {
                    s.checked_add(u64::from(*weights.get(row as usize)?))
                })
            })
        } else {
            rows.map(|rows| rows.len() as u64)
        };
        if let Some(count) = count.filter(|n| *n <= u64::from(g.rows)) {
            apply(g.rows, count);
        } else {
            complete = false;
        }
        offset = offset.checked_add(g.span()?)?;
    }
    complete.then_some(())
}

fn matching_group_rows<S: RangeSource>(
    reader: &SegmentedReader<S>,
    group: usize,
    layout: Group,
    offset: u32,
    ends: Option<&RowEnds>,
    predicate: &Predicate,
) -> Option<Vec<u32>> {
    if let Predicate::And(a, b) | Predicate::Or(a, b) | Predicate::AndNot(a, b) = predicate {
        // Visit both children before returning a miss, to issue the whole
        // stage of independent dictionary/posting ranges together.
        let left = matching_group_rows(reader, group, layout, offset, ends, a);
        let right = matching_group_rows(reader, group, layout, offset, ends, b);
        let (left, right) = (left?, right?);
        return Some(match predicate {
            Predicate::And(..) => crate::intersect_sorted(&left, &right),
            Predicate::Or(..) => crate::union_sorted(&left, &right),
            Predicate::AndNot(..) => {
                let mut excluded = right.iter().peekable();
                left.into_iter()
                    .filter(|row| {
                        while excluded.peek().is_some_and(|r| **r < *row) {
                            excluded.next();
                        }
                        excluded.peek().is_none_or(|r| **r != *row)
                    })
                    .collect()
            }
            _ => unreachable!(),
        });
    }
    if let Predicate::Pattern(p) = predicate {
        // Encoded word keys share the w prefix even when the wildcard has no
        // leading literal. Bound dictionary expansion and decline atomically.
        let terms = reader.terms_with_prefix(group, &key(p.leading(), layout.compact), 65_536)?;
        let mut matches = Vec::new();
        for (dictionary_key, _) in terms {
            if p.matches_folded(&decode_key(&dictionary_key, layout.compact)?) {
                if matches.len() >= 512 {
                    return None;
                }
                matches.push(dictionary_key);
            }
        }
        let mut rows = vec![false; layout.indexed_rows() as usize];
        let mut ready = true;
        for key in matches {
            match reader.postings_in_groups(&key, Some(&[group])) {
                Lookup::Rows(points) => {
                    for point in points {
                        let (row, _, _) =
                            ordinals::bounds(point.checked_sub(offset)?, layout.stride, ends)?;
                        *rows.get_mut(row as usize)? = true;
                    }
                }
                _ => ready = false,
            }
        }
        return ready.then(|| {
            rows.into_iter()
                .enumerate()
                .filter_map(|(i, hit)| hit.then_some(i as u32))
                .collect()
        });
    }
    if predicate.terms().is_empty() {
        return None;
    }
    let mut positions = Vec::with_capacity(predicate.terms().len());
    for term in predicate.terms() {
        let key = key(term, layout.compact);
        let posting = if matches!(predicate, Predicate::Prefix(_)) {
            reader
                .prefix_rows(&key, Some(&[group]))
                .map_or(Lookup::Unanswerable, Lookup::Rows)
        } else {
            reader.postings_in_groups(&key, Some(&[group]))
        };
        match posting {
            Lookup::Rows(mut rows) => {
                for row in &mut rows {
                    *row = row.checked_sub(offset)?
                }
                positions.push(rows);
            }
            Lookup::Absent => positions.push(Vec::new()),
            Lookup::Unanswerable => {}
        }
    }
    if positions.len() != predicate.terms().len() {
        return None;
    }
    group_rows(&positions, layout, ends, predicate)
}

fn group_rows(
    positions: &[Vec<u32>],
    group: Group,
    ends: Option<&RowEnds>,
    predicate: &Predicate,
) -> Option<Vec<u32>> {
    if matches!(predicate, Predicate::Any(_) | Predicate::Prefix(_)) {
        let mut hits = vec![false; group.indexed_rows() as usize];
        for row in positions.iter().flatten() {
            let (idx, _, _) = ordinals::bounds(*row, group.stride, ends)?;
            *hits.get_mut(idx as usize)? = true
        }
        return Some(
            hits.into_iter()
                .enumerate()
                .filter_map(|(i, hit)| hit.then_some(i as u32))
                .collect(),
        );
    }
    let (k, anchor) = positions
        .iter()
        .enumerate()
        .min_by_key(|(_, list)| list.len())
        .unwrap();
    let mut last = None;
    let mut hits = Vec::new();
    for &point in anchor {
        let (row, start, end) = ordinals::bounds(point, group.stride, ends)?;
        if Some(row) == last {
            continue;
        }
        let hit = match predicate {
            Predicate::Phrase(_) => point
                .checked_sub(k as u32)
                .filter(|&first| first >= start)
                .is_some_and(|first| {
                    positions.iter().enumerate().all(|(i, list)| {
                        first
                            .checked_add(i as u32)
                            .is_some_and(|p| p <= end && list.binary_search(&p).is_ok())
                    })
                }),
            Predicate::All(_) => positions.iter().all(|list| {
                list.get(list.partition_point(|&x| x < start))
                    .is_some_and(|&x| x <= end)
            }),
            Predicate::Pair { max_distance, .. } => {
                let other = &positions[1 - k];
                let split = other.partition_point(|&x| x < point);
                // The nearest strict predecessor and successor are enough.
                let prev = split
                    .checked_sub(1)
                    .and_then(|j| other.get(j))
                    .copied()
                    .filter(|p| *p >= start);
                let next = other
                    .get(other.partition_point(|&x| x <= point))
                    .copied()
                    .filter(|p| *p <= end);
                let (forward, reverse) = if k == 0 {
                    (next.map(|p| p - point), prev.map(|p| point - p))
                } else {
                    (prev.map(|p| point - p), next.map(|p| p - point))
                };
                forward.is_some_and(|gap| gap - 1 <= *max_distance)
                    || reverse.is_some_and(|gap| gap < *max_distance)
            }
            Predicate::Any(_)
            | Predicate::Pattern(_)
            | Predicate::Prefix(_)
            | Predicate::And(..)
            | Predicate::Or(..)
            | Predicate::AndNot(..) => {
                unreachable!()
            }
        };
        if hit {
            hits.push(row);
            last = Some(row)
        }
    }
    Some(hits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segmented::SliceSource;
    #[test]
    fn wide_rows_preserve_end_positions_without_padding_the_group_or_file() {
        let mut writer = PositionWriter::new(8192);
        writer.segments = SegmentedWriter::new_position_streams(8192);
        writer.class_builder = Some(Default::default());
        for text in ["before", ""] {
            writer.push(text);
        }
        writer.finish_group(2);

        let long = "word ".repeat(65_535) + "tailsentinel";
        writer.push(&long);
        for row in 1..65_536 {
            writer.push(&format!("event {row} access"));
        }
        writer.finish_group(65_536);
        for text in ["after", "after"] {
            writer.push(text);
        }
        writer.finish_group(2);
        let blob = writer
            .finish()
            .expect("the padded middle group exceeds u32");
        assert_eq!(blob.layout[1].packed.unwrap().span, 65_536 + 3 * 65_535);
        assert!(blob.layout[0].packed.is_none() && blob.layout[2].packed.is_none());
        let groups = &blob.layout;
        let reader = SegmentedReader::open(
            PositionSource::new(SliceSource::new(blob.bytes.clone()), groups).unwrap(),
        )
        .unwrap();
        for (text, expected) in [
            ("word tailsentinel", 1),
            ("tailsentinel event", 0),
            ("access event", 0),
            ("event 65535 access", 1),
        ] {
            let predicate = Predicate::Phrase(text.split_whitespace().map(str::to_owned).collect());
            assert_eq!(
                group_counts(&reader, groups, 65_540, &predicate),
                Some(vec![(2, 0), (65_536, expected), (2, 0)])
            );
        }
        let query = WordLookup {
            term: "tailsentinel".into(),
            prefix: false,
        };
        let block = read_rank_group(&reader, groups, 65_540, 1, &[query], true, 1, 65_536)
            .unwrap()
            .positions;
        assert_eq!(
            block.row_bounds(block.terms[0].ordinals[0]),
            Some((0, 0, 65_535))
        );
        assert_eq!(block.lengths.as_ref().unwrap()[0], 65_536);
        assert_eq!(block.lengths.as_ref().unwrap()[65_535], 3);
        let mut corrupt = blob.bytes;
        corrupt[0] ^= 1;
        let reader =
            SegmentedReader::open(PositionSource::new(SliceSource::new(corrupt), groups).unwrap())
                .unwrap();
        assert!(count(
            &reader,
            groups,
            65_540,
            &Predicate::All(vec!["word".into()])
        )
        .is_none());
    }

    #[test]
    fn packed_rows_restore_duplicate_and_empty_classes_and_fail_closed_for_old_layouts() {
        let mut writer = PositionWriter::new(8192);
        writer.class_builder = Some(Default::default());
        let long = "prefix ".repeat(32_768) + "suffix";
        for text in ["", &long, "", &long] {
            writer.push(text);
        }
        for row in 0..65_535 {
            writer.push(&format!("row {row} end"));
        }
        let records = 65_539;
        writer.finish_group(records);
        let blob = writer.finish().unwrap();
        let groups = &blob.layout;
        assert!(groups[0].packed.is_some() && groups[0].classes.is_some());
        let source = blob.bytes;
        let reader = SegmentedReader::open(
            PositionSource::new(SliceSource::new(source.clone()), groups).unwrap(),
        )
        .unwrap();
        let query = WordLookup {
            term: "suffix".into(),
            prefix: false,
        };
        let block = read_group(
            &reader,
            groups,
            u64::from(records),
            0,
            &[query],
            true,
            1,
            records as usize,
        )
        .unwrap();
        assert_eq!(
            &block.lengths.as_ref().unwrap()[..4],
            &[0, 32_769, 0, 32_769]
        );
        assert_eq!(
            block.terms[0]
                .ordinals
                .iter()
                .map(|&p| block.row_bounds(p).unwrap().0)
                .collect::<Vec<_>>(),
            [1, 3]
        );
        let predicate = Predicate::Phrase(vec!["prefix".into(), "suffix".into()]);
        assert_eq!(
            count(&reader, groups, u64::from(records), &predicate),
            Some(2)
        );
        assert_eq!(
            physical_rows(
                &reader,
                groups,
                u64::from(records),
                0,
                &predicate,
                records as usize
            )
            .unwrap()
            .words[0],
            10
        );
        let mut legacy = groups.clone();
        legacy[0].packed = None;
        assert!(valid_domain(&reader, &legacy, u64::from(records)).is_none());
        assert!(SegmentedReader::open(
            PositionSource::new(SliceSource::new(source), &legacy).unwrap()
        )
        .is_none());
    }

    #[test]
    fn packed_subsequent_group_uses_remaining_actual_ordinal_space() {
        let (span, ends) = ordinals::group_domain(&[100, 1, 0, 1], 100, u32::MAX - 102).unwrap();
        assert_eq!(span, 102);
        assert_eq!(
            ordinals::bounds(101, 100, ends.as_ref()),
            Some((3, 101, 101))
        );
        assert!(ordinals::bounds(102, 100, ends.as_ref()).is_none());
        assert!(ordinals::group_domain(&[100, 1, 0, 1], 100, u32::MAX - 101).is_none());
        assert!(ordinals::group_domain(&[32, 3, 3], 32, 0)
            .unwrap()
            .1
            .is_none());
    }

    #[test]
    fn compact_keys_roundtrip_and_preserve_word_prefixes() {
        let words = [
            "z", "zz", "zafe", "zero", "af04", "żółty", "zürich", "i̇", "海", "海岸", "ς",
        ];
        for word in words {
            let encoded = key(word, true);
            assert_eq!(decode_key(&encoded, true).as_deref(), Some(word));
            for prefix in words {
                assert_eq!(
                    encoded.starts_with(&key(prefix, true)),
                    word.starts_with(prefix)
                );
            }
        }
        for invalid in ["wwwz", "wwwza", "wwwz7", "wwwzaz", "wwwzpp", "wwwx!"] {
            assert!(decode_key(invalid, true).is_none());
        }
    }
    #[test]
    fn word_patterns_check_full_keys_then_restore_physical_membership() {
        let mut w = PositionWriter::new(128);
        w.class_builder = Some(Default::default());
        w.compact = true;
        let input = [
            "cache connection",
            "cécHe",
            "xxcache",
            "reconnected",
            "cache connection",
            "",
            "other",
        ];
        for t in input {
            w.push(t)
        }
        w.finish_group(input.len() as u32);
        let b = w.finish().unwrap();
        let r = SegmentedReader::open(
            PositionSource::new(SliceSource::new(b.bytes), &b.layout).unwrap(),
        )
        .unwrap();
        for (p, expected) in [
            ("c?che", 3),
            ("*tion", 2),
            ("*nnec*", 3),
            ("x*e", 1),
            ("*absent*", 0),
        ] {
            let p = Predicate::Pattern(siglake_bloom::full_text::WordPattern::new(p).unwrap());
            assert_eq!(count(&r, &b.layout, input.len() as u64, &p), Some(expected));
            let bitmap = physical_rows(&r, &b.layout, input.len() as u64, 0, &p, 7).unwrap();
            assert_eq!(u64::from(bitmap.words[0].count_ones()), expected);
        }
    }

    #[test]
    fn repeated_source_values_preserve_physical_lengths_scores_and_weighted_counts() {
        let mut w = PositionWriter::new(96);
        w.segments = SegmentedWriter::new_position_streams(96);
        w.compact = true;
        w.frequencies = Some(Default::default());
        w.class_builder = Some(Default::default());
        let input = ["", "É x É", "x", "É x É", "", "x", "É x É"];
        for _ in 0..2 {
            for t in input {
                w.push(t)
            }
            w.finish_group(7);
        }
        let b = w.finish().unwrap();
        assert!(b.layout.iter().all(|g| g.classes.is_some()));
        let summary = b.frequencies.unwrap().finish(4).unwrap();
        let words = vec!["é".into(), "x".into()];
        let df = crate::frequent::word_statistics(&summary, 4, 14, &words).unwrap();
        let (total, same) = crate::frequent::corpus_statistics(&summary, 4, 14, &words).unwrap();
        assert_eq!(total, 22);
        assert_eq!(same, df);
        assert_eq!(df[0].unwrap().document_frequency, 6);
        assert_eq!(df[0].unwrap().max_tf, 2);
        assert_eq!(df[1].unwrap().document_frequency, 10);
        assert_eq!(
            crate::frequent::match_count(&summary, 4, 14, &words, true),
            Some(6)
        );
        let lookup = [WordLookup {
            term: "é".into(),
            prefix: true,
        }];
        for index in [0, 1] {
            let r = SegmentedReader::open(
                PositionSource::new(SliceSource::new(b.bytes.clone()), &b.layout).unwrap(),
            )
            .unwrap();
            let predicate = Predicate::All(vec!["é".into()]);
            assert_eq!(
                group_counts(&r, &b.layout, 14, &predicate),
                Some(vec![(7, 3), (7, 3)])
            );
            assert!(group_counts(&r, &b.layout, 13, &predicate).is_none());
            let block = read_group(&r, &b.layout, 14, index, &lookup, true, 1, 7).unwrap();
            assert_eq!(block.first_row, index as u64 * 7);
            assert_eq!(block.total_tokens, Some(11));
            assert_eq!(block.lengths, Some(vec![0, 3, 1, 3, 0, 1, 3]));
            assert_eq!(block.terms[0].ordinals, vec![3, 5, 9, 11, 18, 20]);
            let predicate = Predicate::Phrase(vec!["é".into(), "x".into()]);
            let matched = physical_rows(&r, &b.layout, 14, index, &predicate, 7).unwrap();
            assert_eq!(matched.first_row, index as u64 * 7);
            assert_eq!(matched.words, vec![(1 << 1) | (1 << 3) | (1 << 6)]);
            assert!(physical_rows(&r, &b.layout, 14, index, &predicate, 6).is_none());
            assert!(read_group(&r, &b.layout, 14, index, &lookup, false, 1, 5).is_none());
            assert_eq!(
                count(
                    &r,
                    &b.layout,
                    14,
                    &Predicate::Phrase(vec!["é".into(), "x".into()])
                ),
                Some(6)
            );
        }
        let mut corrupted = b.bytes;
        corrupted[0] ^= 1;
        let r = SegmentedReader::open(
            PositionSource::new(SliceSource::new(corrupted), &b.layout).unwrap(),
        )
        .unwrap();
        assert_eq!(count(&r, &b.layout, 14, &Predicate::All(words)), None);
    }

    #[test]
    fn compound_counts_union_overlaps_and_preserve_phrase_order() {
        let mut w = PositionWriter::new(128);
        w.frequencies = Some(Default::default());
        for group in [["x a b", "x b a", "a b"], ["a", "b", "x"]] {
            for value in group {
                w.push(value)
            }
            w.finish_group(3);
        }
        let blob = w.finish().unwrap();
        let property = blob.frequencies.unwrap().finish(1).unwrap();
        let reader = SegmentedReader::open(SliceSource::new(blob.bytes)).unwrap();
        let term = |t: &str| Box::new(Predicate::All(vec![t.to_owned()]));
        let both = || Box::new(Predicate::And(term("a"), term("b")));
        let overlap = Predicate::Or(term("x"), both());
        assert_eq!(count(&reader, &blob.layout, 6, &overlap), Some(4));
        assert_eq!(
            crate::frequent::positional_count(&property, 1, 6, &overlap),
            Some(4)
        );
        let phrase = Box::new(Predicate::Phrase(vec!["a".into(), "b".into()]));
        let intersection = Predicate::And(phrase, term("x"));
        assert_eq!(count(&reader, &blob.layout, 6, &intersection), Some(1));
        assert_eq!(
            crate::frequent::positional_count(&property, 1, 6, &intersection),
            None
        );
    }

    #[test]
    fn strict_summary_counts_documents_separately_from_word_occurrences() {
        let mut w = PositionWriter::new(256);
        w.frequencies = Some(Default::default());
        for text in ["a a A", "a É", "", "É"] {
            w.push(text)
        }
        w.finish_group(4);
        for text in ["a a", "É É É é"] {
            w.push(text)
        }
        w.finish_group(2);
        let property = w.finish().unwrap().frequencies.unwrap().finish(9).unwrap();
        let words = ["a".into(), "é".into(), "untracked".into()];
        let stats = crate::frequent::word_statistics(&property, 9, 6, &words).unwrap();
        assert_eq!(
            stats
                .iter()
                .map(|s| s.map(|s| (s.document_frequency, s.max_tf)))
                .collect::<Vec<_>>(),
            [Some((3, 3)), Some((3, 4)), None]
        );
        assert_eq!(
            crate::frequent::match_count(&property, 9, 6, &words[..2], true),
            Some(1)
        );
    }

    #[test]
    fn bounded_postings_expose_distinct_terms_positions_and_exact_lengths() {
        let mut w = PositionWriter::new(128);
        for text in ["prefix prelude prelude", "", "PREFIX x"] {
            w.push(text)
        }
        w.finish_group(3);
        for text in ["a a a", "a A b", "k"] {
            w.push(text)
        }
        w.finish_group(3);
        let b = w.finish().unwrap();
        let r = SegmentedReader::open(SliceSource::new(b.bytes)).unwrap();
        let query = [WordLookup {
            term: "PRE".into(),
            prefix: true,
        }];
        let block = read_group(&r, &b.layout, 6, 0, &query, true, 2, 4).unwrap();
        assert_eq!(block.lengths, Some(vec![3, 0, 2]));
        assert_eq!(block.total_tokens, Some(5));
        assert_eq!(
            block
                .terms
                .iter()
                .map(|t| t.word.as_str())
                .collect::<Vec<_>>(),
            ["prefix", "prelude"]
        );
        assert_eq!(block.terms[0].ordinals, vec![0, 6]);
        assert_eq!(block.terms[1].ordinals, vec![1, 2]);
        assert!(read_group(&r, &b.layout, 6, 0, &query, false, 1, 4).is_none());
        assert!(read_group(&r, &b.layout, 6, 0, &query, false, 2, 3).is_none());
        let block = read_group(
            &r,
            &b.layout,
            6,
            1,
            &[WordLookup {
                term: "a".into(),
                prefix: false,
            }],
            true,
            1,
            8,
        )
        .unwrap();
        assert_eq!(block.first_row, 3);
        assert_eq!(block.lengths, Some(vec![3, 3, 1]));
        assert_eq!(block.terms[0].ordinals, vec![0, 1, 2, 3, 4]);
        let mut legacy = b.layout.clone();
        legacy[0].tokens = None;
        assert!(read_group(&r, &legacy, 6, 0, &query, true, 2, 4).is_none());
        assert!(read_group(&r, &legacy, 6, 0, &query, false, 2, 4).is_some());
    }

    #[test]
    fn strict_positions_never_cross_rows_or_groups_and_match_source_sequences() {
        let rows = vec![
            "place",
            "order",
            "order place",
            "place-order",
            "place x order",
            "K,é",
            "a A a",
            "",
            "Place order in a place order",
        ];
        let mut w = PositionWriter::new(256);
        for r in rows.chunks(3) {
            for text in r {
                w.push(text)
            }
            w.finish_group(r.len() as u32)
        }
        let b = w.finish().unwrap();
        let r = SegmentedReader::open(SliceSource::new(b.bytes)).unwrap();
        for text in [
            "place order",
            "a a",
            "order place",
            "k é",
            "place x order",
            "place order in a place order",
            "a order",
        ] {
            let p = siglake_bloom::full_text::Phrase::new(text).unwrap();
            let want = rows.iter().filter(|t| p.matches(t)).count() as u64;
            assert_eq!(
                count(
                    &r,
                    &b.layout,
                    rows.len() as u64,
                    &Predicate::Phrase(p.terms().to_vec())
                ),
                Some(want),
                "{text}"
            );
        }
        let prefixes = Predicate::Prefix(vec!["ord".into(), "k".into()]);
        assert_eq!(count(&r, &b.layout, 9, &prefixes), Some(6));
        let pair = |limit| Predicate::Pair {
            terms: ["place".into(), "order".into()],
            max_distance: limit,
        };
        assert_eq!(count(&r, &b.layout, 9, &pair(0)), Some(2));
        assert_eq!(count(&r, &b.layout, 9, &pair(1)), Some(3));
        assert_eq!(count(&r, &b.layout, 9, &pair(2)), Some(4));
        assert_eq!(count(&r, &b.layout, 8, &pair(2)), None);
        assert_eq!(
            count(
                &r,
                &b.layout,
                9,
                &Predicate::Pair {
                    terms: ["a".into(), "a".into()],
                    max_distance: 0
                }
            ),
            Some(1)
        );
    }
}
