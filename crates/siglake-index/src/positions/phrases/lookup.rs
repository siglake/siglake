//! Read the selected phrase and its optional joint counts from a verified file summary.
use serde::Deserialize;
use serde_json::value::RawValue;
use std::{borrow::Cow, collections::BTreeMap};

#[derive(Deserialize)]
struct Word<'a>(#[serde(borrow)] Cow<'a, str>);

#[derive(Deserialize)]
pub(super) struct Counts<'a> {
    field: i32,
    rows: u64,
    #[serde(borrow)]
    anchors: Vec<Word<'a>>,
    #[serde(borrow)]
    sequences: Vec<Word<'a>>,
    counts: Vec<u64>,
    #[serde(borrow)]
    masks: Vec<&'a RawValue>,
}

impl<'a> Counts<'a> {
    pub(super) fn decode(raw: &'a [u8], field: i32, rows: u64) -> Option<Self> {
        let view: Self = serde_json::from_slice(raw).ok()?;
        (view.field == field
            && view.rows == rows
            && view.anchors.len() <= 64
            && view.sequences.len() <= 1600
            && view.counts.len() == view.sequences.len()
            && view.masks.len() == view.counts.len())
        .then_some(view)
    }

    pub(super) fn phrase(&self, words: &[String]) -> Option<(usize, u64)> {
        let key = words.join(" ");
        let index = self.sequences.iter().position(|s| s.0 == key)?;
        Some((index, self.counts[index]))
    }

    pub(super) fn anchor(&self, word: &str) -> Option<usize> {
        self.anchors.iter().position(|w| w.0 == word)
    }

    pub(super) fn bins(&self, index: usize) -> Option<BTreeMap<u64, u64>> {
        serde_json::from_str(self.masks.get(index)?.get()).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrowed_and_escaped_words_share_the_same_ordinal_rules() {
        let raw = br#"{"field":7,"rows":8,"anchors":["caf\u00e9"],"sequences":["go north","caf\u00e9 stop"],"counts":[3,5],"masks":[null,{"1":3,"0":2}]}"#;
        let view = Counts::decode(raw, 7, 8).unwrap();
        assert_eq!(view.anchor("café"), Some(0));
        assert_eq!(view.phrase(&["café".into(), "stop".into()]), Some((1, 5)));
        assert_eq!(view.bins(0), None);
        assert_eq!(view.bins(1), Some(BTreeMap::from([(0, 2), (1, 3)])));
        assert!(Counts::decode(raw, 8, 8).is_none());
        assert!(Counts::decode(raw, 7, 9).is_none());
    }
}
