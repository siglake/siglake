//! Word positions and full Unicode lowercase shared by search and index writers.

use std::borrow::Cow;

/// Each maximal Unicode-alphanumeric run occupies one position, including
/// single-character words. Positions extend through the whole input.
pub fn words(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
}

/// Fold an entire word using the same lowercase mapping for queries and data.
pub fn fold(word: &str) -> Cow<'_, str> {
    if word.is_ascii() && !word.bytes().any(|c| c.is_ascii_uppercase()) {
        Cow::Borrowed(word)
    } else {
        Cow::Owned(word.to_lowercase())
    }
}

/// A compiled phrase in the full position stream. The prefix table preserves
/// overlapping matches without buffering source words or restarting the scan.
pub struct Phrase {
    terms: Vec<String>,
    prefix: Vec<usize>,
}

impl Phrase {
    pub fn new(text: &str) -> Option<Self> {
        let terms: Vec<_> = words(text).map(|word| fold(word).into_owned()).collect();
        if terms.is_empty() {
            return None;
        }
        let mut prefix = vec![0usize; terms.len()];
        for i in 1..terms.len() {
            let mut matched = prefix[i - 1];
            while matched > 0 && terms[i] != terms[matched] {
                matched = prefix[matched - 1];
            }
            if terms[i] == terms[matched] {
                matched += 1;
            }
            prefix[i] = matched;
        }
        Some(Self { terms, prefix })
    }

    pub fn terms(&self) -> &[String] {
        &self.terms
    }

    fn word_matches(word: &str, term: &str, prefix: bool) -> bool {
        if word.is_ascii() {
            return if prefix {
                word.get(..term.len())
                    .is_some_and(|w| w.eq_ignore_ascii_case(term))
            } else {
                word.eq_ignore_ascii_case(term)
            };
        }
        let word = fold(word);
        if prefix {
            word.starts_with(term)
        } else {
            word == term
        }
    }

    pub fn matches_any(&self, text: &str, prefix: bool) -> bool {
        words(text).any(|word| {
            self.terms
                .iter()
                .any(|term| Self::word_matches(word, term, prefix))
        })
    }

    pub fn matches_all(&self, text: &str) -> bool {
        if self.terms.len() > 64 {
            return self
                .terms
                .iter()
                .all(|term| words(text).any(|word| Self::word_matches(word, term, false)));
        }
        let mut needed = u64::MAX >> (64 - self.terms.len());
        for word in words(text) {
            let mut pending = needed;
            while pending != 0 {
                let bit = pending.trailing_zeros();
                pending &= pending - 1;
                if Self::word_matches(word, &self.terms[bit as usize], false) {
                    needed &= !(1u64 << bit);
                }
            }
            if needed == 0 {
                return true;
            }
        }
        false
    }

    fn occurrences<'a>(&'a self, text: &'a str) -> impl Iterator<Item = ()> + 'a {
        let mut matched = 0;
        words(text).filter_map(move |word| {
            let eq = |term: &str| Self::word_matches(word, term, false);
            while matched > 0 && !eq(&self.terms[matched]) {
                matched = self.prefix[matched - 1];
            }
            if eq(&self.terms[matched]) {
                matched += 1;
                if matched == self.terms.len() {
                    matched = self.prefix[matched - 1];
                    return Some(());
                }
            }
            None
        })
    }

    pub fn matches(&self, text: &str) -> bool {
        self.occurrences(text).next().is_some()
    }

    /// Count every contiguous occurrence, including overlaps.
    pub fn frequency(&self, text: &str) -> i64 {
        self.occurrences(text).count() as i64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn word_sets_and_prefixes_extend_through_the_entire_source() {
        let long = "failed ".to_owned() + &"body ".repeat(80) + "ORDER";
        let p = Phrase::new("order FAILED failed").unwrap();
        assert!(p.matches_all(&long));
        assert!(!p.matches_all("failed body"));
        assert!(Phrase::new("ord").unwrap().matches_any(&long, true));
        assert!(!Phrase::new("ord").unwrap().matches_any(&long, false));
        assert!(Phrase::new("k 2").unwrap().matches_all("K,2"));
    }

    #[test]
    fn phrase_requires_every_position_including_short_words() {
        let phrase = Phrase::new("A a B").unwrap();
        assert!(phrase.matches("A-A...a,b!"));
        assert!(!phrase.matches("a x a b"));
        let long = "a ".repeat(80) + "K É!";
        assert!(Phrase::new("k É").unwrap().matches(&long));
        assert!(!Phrase::new("k e").unwrap().matches(&long));
        assert!(Phrase::new("place order").unwrap().matches("place---ORDER"));
        assert!(!Phrase::new("place order").unwrap().matches("replace order"));
    }

    #[test]
    fn positions_include_short_and_unicode_words_and_continue_past_sixty_four() {
        assert_eq!(
            words("é,K:a..İ_1").map(fold).collect::<Vec<_>>(),
            ["é", "k", "a", "i\u{307}", "1"]
        );
        let long = "A ".repeat(71) + "尾";
        assert_eq!(words(&long).enumerate().last(), Some((71, "尾")));
    }
}

/// An anchored wildcard on one folded Unicode word. A question mark consumes
/// one scalar and a star consumes any number. Token boundaries never match.
#[derive(Clone, Debug)]
pub struct WordPattern {
    pattern: String,
    leading: String,
    shape: PatternShape,
}
#[derive(Clone, Debug)]
enum PatternShape {
    Exact(String),
    Prefix(String),
    Suffix(String),
    Contains(String),
    One(String, String),
    General(Vec<char>),
}

impl WordPattern {
    pub fn new(literal: &str) -> Option<Self> {
        if literal.is_empty()
            || literal.chars().count() > 128
            || !literal
                .chars()
                .all(|c| c.is_alphanumeric() || matches!(c, '*' | '?'))
        {
            return None;
        }
        let pattern = fold(literal).into_owned();
        let leading = pattern.split(['?', '*']).next().unwrap_or("").to_owned();
        let inner = pattern.trim_matches('*');
        let simple = !inner.contains(['?', '*']);
        let shape = if simple {
            match (pattern.starts_with('*'), pattern.ends_with('*')) {
                (false, false) => PatternShape::Exact(inner.into()),
                (false, true) => PatternShape::Prefix(inner.into()),
                (true, false) => PatternShape::Suffix(inner.into()),
                (true, true) => PatternShape::Contains(inner.into()),
            }
        } else if !pattern.contains('*') && pattern.matches('?').count() == 1 {
            let (a, b) = pattern.split_once('?')?;
            PatternShape::One(a.into(), b.into())
        } else {
            PatternShape::General(pattern.chars().collect())
        };
        Some(Self {
            pattern,
            leading,
            shape,
        })
    }
    pub fn literal(&self) -> &String {
        &self.pattern
    }
    pub fn leading(&self) -> &str {
        &self.leading
    }
    pub fn matches_folded(&self, word: &str) -> bool {
        match &self.shape {
            PatternShape::Exact(v) => word == v,
            PatternShape::Prefix(v) => word.starts_with(v),
            PatternShape::Suffix(v) => word.ends_with(v),
            PatternShape::Contains(v) => word.contains(v),
            PatternShape::One(a, b) => word
                .strip_prefix(a)
                .and_then(|v| v.strip_suffix(b))
                .is_some_and(|v| v.chars().count() == 1),
            PatternShape::General(tokens) => {
                let mut offset = 0;
                let mut t = 0;
                let mut star = None;
                let mut resume = 0;
                while offset < word.len() {
                    let c = word[offset..].chars().next().unwrap();
                    match tokens.get(t) {
                        Some('*') => {
                            star = Some(t);
                            t += 1;
                            resume = offset;
                        }
                        Some(x) if *x == '?' || *x == c => {
                            t += 1;
                            offset += c.len_utf8();
                        }
                        _ => {
                            let Some(previous) = star else { return false };
                            let Some(next) = word[resume..].chars().next() else {
                                return false;
                            };
                            resume += next.len_utf8();
                            offset = resume;
                            t = previous + 1;
                        }
                    }
                }
                tokens[t..].iter().all(|&c| c == '*')
            }
        }
    }
    pub fn matches_text(&self, text: &str) -> bool {
        let anchored = match &self.shape {
            PatternShape::Exact(s) => Some((s, true, true)),
            PatternShape::Prefix(s) => Some((s, true, false)),
            PatternShape::Suffix(s) => Some((s, false, true)),
            PatternShape::Contains(s) => Some((s, false, false)),
            _ => None,
        };
        if let Some((literal, left, right)) = anchored {
            if text.is_ascii() && literal.is_ascii() {
                return matches_ascii_word(text, literal, left, right);
            }
        }
        words(text).any(|w| self.matches_folded(&fold(w)))
    }
}
// A nonempty ASCII alphanumeric literal fits inside exactly one word. Check
// only its requested boundaries, without allocating or folding other words.
fn matches_ascii_word(text: &str, term: &str, left: bool, right: bool) -> bool {
    let bytes = text.as_bytes();
    let Some(&first) = term.as_bytes().first() else {
        return bytes.iter().any(u8::is_ascii_alphanumeric);
    };
    let find = |first: u8| {
        text.match_indices(char::from(first)).any(|(start, _)| {
            let end = start + term.len();
            (!left || start == 0 || !bytes[start - 1].is_ascii_alphanumeric())
                && bytes
                    .get(start..end)
                    .is_some_and(|s| s.eq_ignore_ascii_case(term.as_bytes()))
                && (!right || bytes.get(end).is_none_or(|c| !c.is_ascii_alphanumeric()))
        })
    };
    find(first) || (first.is_ascii_alphabetic() && find(first.to_ascii_uppercase()))
}

#[cfg(test)]
mod pattern_tests {
    use super::*;
    #[test]
    fn literal_shortcut_preserves_each_anchor_case_and_unicode_folding() {
        for pattern in [
            "*", "x", "pay", "pay*", "*pay", "*pay*", "42", "*42*", "*k*", "*i",
        ] {
            let compiled = WordPattern::new(pattern).unwrap();
            for text in [
                "",
                "-_-",
                "PaY",
                "xPAY",
                "PayX",
                "XPAYX",
                "a pay.",
                "xxP-AY",
                "42+x42",
                "K",
                "İ",
                "支付 Pay",
            ] {
                let source = words(text).any(|word| compiled.matches_folded(&fold(word)));
                assert_eq!(compiled.matches_text(text), source, "{pattern} {text}");
            }
        }
    }

    #[test]
    fn wildcard_preserves_full_word_anchors_and_unicode_scalar_width() {
        for (p, text, yes) in [
            ("c?che", "a CÉCHE!", true),
            ("c?che", "ccachex", false),
            ("*tion", "connection", true),
            ("*nnec*", "reCONNECT", true),
            ("a*b?c", "aXXbéc", true),
            ("a*b?c", "aXXb-c", false),
            ("**", "", false),
            ("a?", "aK", true),
            ("a?", "aİ", false),
        ] {
            assert_eq!(
                WordPattern::new(p).unwrap().matches_text(text),
                yes,
                "{p} {text}"
            );
        }
    }
}
