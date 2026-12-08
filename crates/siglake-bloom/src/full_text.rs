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

#[cfg(test)]
mod tests {
    use super::*;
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
