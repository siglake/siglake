//! What the text search functions mean, a row at a time.
//!
//! A row's words are its runs of letters and digits, of any script,
//! compared without regard to case: what Unicode has as a letter or a digit,
//! lowercased a character at a time by its rules, which is what Quickwit's
//! default tokenizer does ([`siglake::index::any_script_words`]). In text
//! that is ASCII those are the runs of ASCII letters and digits, the
//! definition the Hippodrome benchmark's queries use (`sb_term` and its
//! relatives). It is the one the index is built with, except that an index
//! without positions leaves out words shorter than three bytes, and that
//! the indexes of a table made by `0.1.0-test.6` or an earlier release hold
//! words of ASCII letters and digits alone.
//!
//! ```text
//! word_terms(body, 'failed order')     every word is a word of the row
//! word_any(body, 'error failed')       at least one is
//! word_prefix(body, 'charg')           some word of the row starts with it
//! word_pattern(body, '*tion')          some word of the row matches: ? is one
//!                                      letter or digit, * is any number
//! word_phrase(body, 'place order')     the words follow one another in the row
//! ```

use datafusion::error::{DataFusionError, Result};
use siglake::index::{KNOWN_ATTRIBUTE_COLUMNS, KNOWN_FIELD_COLUMNS, MINUTE_FIELD, SEVERITY_FIELD};

/// The shortest word an index without positions holds.
pub const MIN_INDEXED: usize = 3;

/// What a table's index holds of its rows' words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Indexed {
    /// The shortest word that is a term.
    pub min_word: usize,
    /// Whether it says where each word stands in its row.
    pub positions: bool,
    /// The columns whose values are terms too: a bit for each of
    /// [`KNOWN_FIELD_COLUMNS`], in their order.
    pub fields: u8,
    /// Whether it lists its rows by minute.
    pub minutes: bool,
    /// Whether it lists its rows by severity number.
    pub severity: bool,
    /// The maps whose attributes it finds the rows of, by a term or by one
    /// of its file's keys: a bit for each of [`KNOWN_ATTRIBUTE_COLUMNS`].
    pub attributes: u8,
    /// The column whose words are its terms: the text of a log record, the
    /// name of a span.
    pub text: &'static str,
    /// The column its files list their rows by value of, a value being in
    /// few rows: the trace of a span. See `siglake::keys`.
    pub key: Option<&'static str>,
}

impl Indexed {
    /// Words of three bytes or more, and which rows hold them.
    pub const WORDS: Indexed = Indexed { min_word: MIN_INDEXED, positions: false, fields: 0, minutes: false, severity: false, attributes: 0, text: siglake::batch::col::BODY, key: None };
    /// Every word, and where it stands in its rows.
    pub const POSITIONS: Indexed = Indexed { min_word: 1, positions: true, fields: 0, minutes: false, severity: false, attributes: 0, text: siglake::batch::col::BODY, key: None };

    /// The same of a table whose indexes hold the words of `column`.
    pub fn of_text(mut self, column: &'static str) -> Indexed {
        self.text = column;
        self
    }

    /// The same of a table whose files list their rows by value of `column`.
    pub fn of_key(mut self, column: Option<&'static str>) -> Indexed {
        self.key = column;
        self
    }

    /// The same, with the values of `columns` as terms. A column this reader
    /// does not know as one whose values are indexed is left out.
    pub fn with_fields<S: AsRef<str>>(mut self, columns: &[S]) -> Indexed {
        for (i, known) in KNOWN_FIELD_COLUMNS.iter().enumerate() {
            if columns.iter().any(|column| column.as_ref() == *known) {
                self.fields |= 1 << i;
            }
        }
        self.minutes |= columns.iter().any(|column| column.as_ref() == MINUTE_FIELD);
        self.severity |= columns.iter().any(|column| column.as_ref() == SEVERITY_FIELD);
        for (i, known) in KNOWN_ATTRIBUTE_COLUMNS.iter().enumerate() {
            if columns.iter().any(|column| column.as_ref() == *known) {
                self.attributes |= 1 << i;
            }
        }
        self
    }

    /// Whether the rows of an attribute of the map `column` are found: of
    /// a map of typed values, where those of the map it stands beside are
    /// ([`siglake::batch::typed_base`]).
    pub fn attribute(&self, column: &str) -> bool {
        let column = siglake::batch::typed_base(column).unwrap_or(column);
        KNOWN_ATTRIBUTE_COLUMNS.iter().position(|known| *known == column).is_some_and(|i| self.attributes >> i & 1 == 1)
    }

    /// Whether the values of `column` are terms.
    pub fn field(&self, column: &str) -> bool {
        KNOWN_FIELD_COLUMNS.iter().position(|known| *known == column).is_some_and(|i| self.fields >> i & 1 == 1)
    }
}

pub const FUNCTIONS: [&str; 5] = ["word_terms", "word_any", "word_prefix", "word_pattern", "word_phrase"];

/// The function that reads an attribute whichever type it was sent as:
/// `attribute(span_attributes, 'http.response.status_code')`, its text.
pub const ATTRIBUTE: &str = "attribute";

/// One question about a row's text.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Text {
    All(Vec<String>),
    Any(Vec<String>),
    Prefix(String),
    Pattern(String),
    Phrase(Vec<String>),
}

/// The words of what is asked for, lowercase, as a row's are found.
fn words_of(text: &str) -> Vec<String> {
    let (mut lower, mut words) = (Vec::new(), Vec::new());
    siglake::index::any_script_words(text.as_bytes(), &mut lower, |word| words.push(String::from_utf8_lossy(word).into_owned()));
    words
}

/// `text` with each character lowercased on its own, as a word's are.
fn lowered(text: &str) -> String {
    text.chars().flat_map(char::to_lowercase).collect()
}

/// The words of a row whose text is not ASCII: lowercase, one after
/// another, with where each ends.
struct Lowered {
    text: Vec<u8>,
    ends: Vec<usize>,
}

impl Lowered {
    fn of(row: &[u8]) -> Lowered {
        let (mut lower, mut text, mut ends) = (Vec::new(), Vec::new(), Vec::new());
        siglake::index::any_script_words(row, &mut lower, |word| {
            text.extend_from_slice(word);
            ends.push(text.len());
        });
        Lowered { text, ends }
    }

    fn words(&self) -> impl Iterator<Item = &[u8]> {
        let mut start = 0;
        self.ends.iter().map(move |&end| {
            let word = &self.text[start..end];
            start = end;
            word
        })
    }
}

impl Text {
    /// Read a function's second argument.
    pub fn parse(function: &str, argument: &str) -> Result<Text> {
        let fail = |what: &str| Err(DataFusionError::Plan(format!("{function}: {what}, got {argument:?}")));
        match function {
            "word_terms" | "word_any" | "word_phrase" => {
                let words = words_of(argument);
                if words.is_empty() {
                    return fail("needs at least one word of letters and digits");
                }
                Ok(match function {
                    "word_terms" => Text::All(words),
                    "word_any" => Text::Any(words),
                    _ => Text::Phrase(words),
                })
            }
            "word_prefix" => {
                if argument.is_empty() || !argument.chars().all(char::is_alphanumeric) {
                    return fail("needs letters and digits to start a word with");
                }
                Ok(Text::Prefix(lowered(argument)))
            }
            "word_pattern" => {
                if argument.is_empty() || !argument.chars().all(|c| c.is_alphanumeric() || c == '?' || c == '*') || argument.bytes().all(|b| b == b'*') {
                    return fail("needs a pattern of letters, digits, ? and *");
                }
                Ok(Text::Pattern(lowered(argument)))
            }
            other => Err(DataFusionError::Plan(format!("{other} is not a text search function"))),
        }
    }

    /// Whether the index alone says which rows match: every word the question
    /// can turn on is long enough to be in it, and for a phrase it knows
    /// where words stand.
    pub fn indexed(&self, index: Indexed) -> bool {
        match self {
            Text::All(words) | Text::Any(words) => words.iter().all(|w| w.len() >= index.min_word),
            Text::Prefix(prefix) => prefix.len() >= index.min_word,
            Text::Pattern(pattern) => pattern.bytes().filter(|&b| b != b'*').count() >= index.min_word,
            Text::Phrase(words) => index.positions && words.iter().all(|w| w.len() >= index.min_word),
        }
    }

    /// Whether the row's text matches.
    pub fn matches(&self, row: &[u8]) -> bool {
        // Text that is ASCII, as nearly every row's is, has its words where
        // it lies; any other is read a character at a time.
        if !row.is_ascii() {
            return self.matches_lowered(&Lowered::of(row));
        }
        match self {
            // A question has few words: a bit per word found so far, and the
            // row read once for every 64 of them.
            Text::All(words) => words.chunks(64).all(|words| {
                let all = u64::MAX >> (64 - words.len());
                let mut found = 0u64;
                for word in Words::new(row) {
                    for (i, wanted) in words.iter().enumerate() {
                        if word.eq_ignore_ascii_case(wanted.as_bytes()) {
                            found |= 1 << i;
                        }
                    }
                    if found == all {
                        return true;
                    }
                }
                false
            }),
            Text::Any(words) => Words::new(row).any(|word| words.iter().any(|wanted| word.eq_ignore_ascii_case(wanted.as_bytes()))),
            Text::Prefix(prefix) => Words::new(row).any(|word| word.len() >= prefix.len() && word[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())),
            Text::Pattern(pattern) => Words::new(row).any(|word| glob(pattern.as_bytes(), word)),
            Text::Phrase(words) => {
                let mut matched = 0usize;
                let row_words: Vec<&[u8]> = Words::new(row).collect();
                if row_words.len() < words.len() {
                    return false;
                }
                for start in 0..=row_words.len() - words.len() {
                    matched = 0;
                    while matched < words.len() && row_words[start + matched].eq_ignore_ascii_case(words[matched].as_bytes()) {
                        matched += 1;
                    }
                    if matched == words.len() {
                        break;
                    }
                }
                matched == words.len()
            }
        }
    }

    /// The same of a row whose words are at hand, lowercase.
    fn matches_lowered(&self, row: &Lowered) -> bool {
        match self {
            Text::All(words) => words.iter().all(|wanted| row.words().any(|word| word == wanted.as_bytes())),
            Text::Any(words) => row.words().any(|word| words.iter().any(|wanted| word == wanted.as_bytes())),
            Text::Prefix(prefix) => row.words().any(|word| word.starts_with(prefix.as_bytes())),
            Text::Pattern(pattern) => row.words().any(|word| glob(pattern.as_bytes(), word)),
            Text::Phrase(words) => {
                let row_words: Vec<&[u8]> = row.words().collect();
                !words.is_empty() && row_words.windows(words.len()).any(|window| window.iter().zip(words).all(|(word, wanted)| *word == wanted.as_bytes()))
            }
        }
    }
}

/// The words of a row of ASCII text, as they are written.
pub struct Words<'a> {
    row: &'a [u8],
    at: usize,
}

impl<'a> Words<'a> {
    pub fn new(row: &'a [u8]) -> Self {
        Words { row, at: 0 }
    }
}

impl<'a> Iterator for Words<'a> {
    type Item = &'a [u8];

    #[inline]
    fn next(&mut self) -> Option<&'a [u8]> {
        let row = self.row;
        let mut start = self.at;
        while start < row.len() && !row[start].is_ascii_alphanumeric() {
            start += 1;
        }
        if start == row.len() {
            self.at = start;
            return None;
        }
        let mut end = start + 1;
        while end < row.len() && row[end].is_ascii_alphanumeric() {
            end += 1;
        }
        self.at = end;
        Some(&row[start..end])
    }
}

/// Whether `word` matches `pattern`, which is lowercase: `?` is one
/// character, `*` any number of them. A word that is not ASCII is lowercase
/// already, as an index holds it and as [`Lowered`] does.
pub fn glob(pattern: &[u8], word: &[u8]) -> bool {
    // Where the character at `at` ends.
    let after = |at: usize| {
        let len = match word[at] {
            0xc0..=0xdf => 2,
            0xe0..=0xef => 3,
            0xf0..=0xf7 => 4,
            _ => 1,
        };
        (at + len).min(word.len())
    };
    let (mut p, mut w) = (0usize, 0usize);
    // Where to resume after the last `*`, and how much of the word it has
    // been given so far.
    let mut star: Option<(usize, usize)> = None;
    while w < word.len() {
        if p < pattern.len() && pattern[p] == b'?' {
            p += 1;
            w = after(w);
        } else if p < pattern.len() && pattern[p] == word[w].to_ascii_lowercase() {
            p += 1;
            w += 1;
        } else if p < pattern.len() && pattern[p] == b'*' {
            star = Some((p + 1, w));
            p += 1;
        } else if let Some((resume, taken)) = star {
            let taken = after(taken);
            star = Some((resume, taken));
            p = resume;
            w = taken;
        } else {
            return false;
        }
    }
    pattern[p..].iter().all(|&b| b == b'*')
}

/// The part of a pattern before its first `?` or `*`: every match starts with it.
pub fn literal_prefix(pattern: &str) -> &str {
    let end = pattern.find(['?', '*']).unwrap_or(pattern.len());
    &pattern[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(function: &str, argument: &str) -> Text {
        Text::parse(function, argument).unwrap()
    }

    #[test]
    fn words_are_runs_of_letters_and_digits() {
        let words: Vec<&[u8]> = Words::new(b"POST /api/v2 took 12ms; cafe_au-lait").collect();
        assert_eq!(words, [&b"POST"[..], b"api", b"v2", b"took", b"12ms", b"cafe", b"au", b"lait"]);
        assert_eq!(Words::new(b"").count(), 0);
        assert_eq!(Words::new(b"--- ").count(), 0);
        // Of any script, lowercase: of a row, and of what is asked for.
        let row = Lowered::of("POST /api/v2 took 12µs; Café_au-lait Привет 日本語".as_bytes());
        let words: Vec<&str> = row.words().map(|word| std::str::from_utf8(word).unwrap()).collect();
        assert_eq!(words, ["post", "api", "v2", "took", "12µs", "café", "au", "lait", "привет", "日本語"]);
        assert_eq!(words_of("Café-ΑΒΓ x9, ПРИВЕТ"), ["café", "αβγ", "x9", "привет"]);
        assert_eq!(Lowered::of(b"\xff -- \xc3").words().count(), 0);
    }

    #[test]
    fn each_function_means_the_same_of_text_that_is_not_ascii() {
        let row = "Запрос 4711 завершён за 194.44µs: Café ÉTÉ 日本語のログ ok".as_bytes();
        assert!(t("word_terms", "запрос завершён").matches(row));
        assert!(t("word_terms", "ЗАПРОС café été OK 4711").matches(row));
        // A word is whole: the letters of another script are of it.
        assert!(!t("word_terms", "caf").matches(row) && !t("word_terms", "44").matches(row) && !t("word_terms", "日本語").matches(row));
        assert!(t("word_terms", "44µs 194 日本語のログ").matches(row));
        assert!(t("word_any", "nothing ÉtÉ").matches(row) && !t("word_any", "nothing ete").matches(row));
        assert!(t("word_prefix", "Заверш").matches(row) && t("word_prefix", "日本").matches(row) && t("word_prefix", "caf").matches(row));
        assert!(!t("word_prefix", "вершён").matches(row) && !t("word_prefix", "µs").matches(row));
        // `?` is one character, however many bytes it takes.
        assert!(t("word_pattern", "caf?").matches(row) && t("word_pattern", "?t?").matches(row) && t("word_pattern", "44?s").matches(row));
        assert!(!t("word_pattern", "caf??").matches(row) && !t("word_pattern", "??t?").matches(row));
        assert!(t("word_pattern", "*ён").matches(row) && t("word_pattern", "з*р?ё*").matches(row) && t("word_pattern", "*本*ロ?").matches(row));
        assert!(!t("word_pattern", "*本*ロ").matches(row));
        assert!(t("word_phrase", "за 194 44µs café").matches(row) && t("word_phrase", "Été 日本語のログ ok").matches(row));
        assert!(!t("word_phrase", "за 44µs").matches(row) && !t("word_phrase", "ok ok").matches(row));
        // A row of ASCII is asked for words that are not.
        assert!(!t("word_terms", "café").matches(b"cafe caf") && !t("word_prefix", "é").matches(b"e") && !t("word_pattern", "caf?").matches(b"caf"));
        assert!(t("word_pattern", "caf?").matches(b"Cafe"));
        // The Kelvin sign is a k once lowercase, wherever it is written.
        assert!(t("word_terms", "kelvin").matches("300 \u{212a}elvin".as_bytes()) && t("word_terms", "\u{212a}ELVIN").matches(b"kelvin"));
        assert!(Text::parse("word_prefix", "é-").is_err() && Text::parse("word_pattern", "é é").is_err());
        assert_eq!(t("word_prefix", "ÉT"), Text::Prefix("ét".to_string()));
        assert_eq!(t("word_pattern", "*ÉT?"), Text::Pattern("*ét?".to_string()));
    }

    /// However many words are asked for, each of them is: one the row does
    /// not hold is missed wherever it stands among them, in text that is
    /// ASCII and in text that is not.
    #[test]
    fn a_row_is_asked_for_every_word() {
        let words: Vec<String> = (0..200).map(|i| format!("word{i}")).collect();
        let row = words.join(" ");
        for n in [1, 2, 63, 64, 65, 127, 128, 129, 200] {
            let asked = words[..n].join(" ");
            for (row, of) in [(row.clone(), "ASCII"), (format!("{row} é"), "not ASCII")] {
                assert!(t("word_terms", &asked).matches(row.as_bytes()), "{n} words of a row that is {of}");
                for missing in [0, n / 2, n - 1] {
                    let asked = asked.replacen(&format!("word{missing}"), "missing", 1);
                    assert!(!t("word_terms", &asked).matches(row.as_bytes()), "{n} words, the {missing}th not in a row that is {of}");
                    assert!(n == 1 || t("word_any", &asked).matches(row.as_bytes()));
                    assert!(!t("word_phrase", &asked).matches(row.as_bytes()));
                }
            }
        }
    }

    #[test]
    fn each_function_means_what_it_says() {
        let row = b"Failed to place order: POST to email-service expected 200 got 500";
        assert!(t("word_terms", "failed order").matches(row));
        assert!(t("word_terms", "ORDER").matches(row));
        assert!(!t("word_terms", "failed orders").matches(row));
        assert!(!t("word_terms", "fail").matches(row));
        assert!(t("word_any", "nothing 500").matches(row));
        assert!(!t("word_any", "nothing 50").matches(row));
        assert!(t("word_prefix", "fail").matches(row));
        assert!(t("word_prefix", "Email").matches(row));
        assert!(!t("word_prefix", "mail").matches(row));
        assert!(t("word_pattern", "*vice").matches(row));
        assert!(t("word_pattern", "*xpec*").matches(row));
        assert!(t("word_pattern", "p?st").matches(row));
        assert!(!t("word_pattern", "p?t").matches(row));
        assert!(!t("word_pattern", "*vic").matches(row));
        assert!(t("word_phrase", "failed to place order").matches(row));
        assert!(t("word_phrase", "email service expected 200 got 500").matches(row));
        assert!(!t("word_phrase", "place failed").matches(row));
        assert!(!t("word_phrase", "failed place").matches(row));
        // A phrase that restarts inside itself.
        assert!(t("word_phrase", "a a b").matches(b"a a a b"));
        assert!(!t("word_phrase", "a a b").matches(b"a b a"));
    }

    #[test]
    fn globs() {
        for (pattern, word, expected) in [
            ("*", "anything", true),
            ("c?che", "cache", true),
            ("c?che", "Cache", true),
            ("c?che", "cche", false),
            ("*tion", "connection", true),
            ("*tion", "tion", true),
            ("*tion", "tions", false),
            ("*nnec*", "connection", true),
            ("*nnec*", "nnec", true),
            ("a*b*c", "aXbYbZc", true),
            ("a*b*c", "aXbYbZ", false),
            ("ab", "abc", false),
            ("ab*", "ab", true),
            ("?", "é", true),
            ("??", "é", false),
            ("*?", "é", true),
            ("*??", "éa", true),
            ("*??", "é", false),
            ("?*?", "日本", true),
            ("?*?", "日", false),
            ("*é", "été", true),
            ("*é", "étés", false),
            ("?t?", "été", true),
            ("é*t*", "été", true),
        ] {
            assert_eq!(glob(pattern.as_bytes(), word.as_bytes()), expected, "{pattern} {word}");
        }
        assert_eq!(literal_prefix("conn*"), "conn");
        assert_eq!(literal_prefix("*tion"), "");
        assert_eq!(literal_prefix("c?che"), "c");
    }

    #[test]
    fn arguments_are_checked_and_sized_against_the_index() {
        assert!(Text::parse("word_terms", " -- ").is_err());
        assert!(Text::parse("word_prefix", "a b").is_err());
        assert!(Text::parse("word_pattern", "**").is_err());
        assert!(Text::parse("word_pattern", "a-b").is_err());
        assert!(Text::parse("nothing", "a").is_err());
        let words = Indexed::WORDS;
        assert!(t("word_terms", "failed order").indexed(words));
        assert!(!t("word_terms", "failed to").indexed(words));
        assert!(t("word_prefix", "ord").indexed(words));
        assert!(!t("word_prefix", "or").indexed(words));
        assert!(t("word_pattern", "*tion").indexed(words));
        assert!(t("word_pattern", "c?c").indexed(words));
        assert!(!t("word_pattern", "*on").indexed(words));
        assert!(!t("word_phrase", "place order").indexed(words));
        // An index of every word and where it stands answers all of them.
        for (function, argument) in [("word_terms", "failed to"), ("word_prefix", "o"), ("word_pattern", "*n"), ("word_pattern", "?"), ("word_phrase", "failed to place order"), ("word_any", "a 1")] {
            assert!(t(function, argument).indexed(Indexed::POSITIONS), "{function} {argument}");
        }
    }
}
