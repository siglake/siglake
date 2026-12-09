//! Word-to-class membership columns with one physical multiplicity per class.
use super::{Predicate, MAX_COMBINATIONS, MAX_WORDS};
use crate::{write_varint, Cursor};

pub(super) fn enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var("SIGLAKE_POSITIONAL_WORD_COLUMNS").is_ok_and(|v| v == "1"))
}

fn u16le(c: &mut Cursor<'_>) -> Option<usize> {
    Some(usize::from(u16::from_le_bytes(c.take(2)?.try_into().ok()?)))
}

/// Keep the sorted vocabulary and choose a packed bitmap or delta list for each word.
pub(super) fn transpose(input: &[u8]) -> Option<Vec<u8>> {
    let mut c = Cursor::new(input);
    let header = c.take(12)?;
    let terms = u16le(&mut c)?;
    if terms == 0 || terms > MAX_WORDS {
        return None;
    }
    let dictionary_start = input.len() - c.remaining();
    for _ in 0..terms {
        let n = usize::from(c.u8()?);
        c.take(n)?;
    }
    let dictionary_end = input.len() - c.remaining();
    let classes = u16le(&mut c)?;
    if classes == 0 || classes > MAX_COMBINATIONS {
        return None;
    }
    let stride = classes.div_ceil(8);
    let mut columns = vec![0u8; terms * stride];
    let mut weights = Vec::with_capacity(classes * 2);
    for class in 0..classes {
        for lane in 0..terms.div_ceil(64) {
            let mut bits = u64::from_le_bytes(c.take(8)?.try_into().ok()?);
            while bits != 0 {
                let word = lane * 64 + bits.trailing_zeros() as usize;
                *columns.get_mut(word * stride + class / 8)? |= 1 << (class % 8);
                bits &= bits - 1;
            }
        }
        write_varint(
            &mut weights,
            u64::from_le_bytes(c.take(8)?.try_into().ok()?),
        );
    }
    if c.remaining() != 0 {
        return None;
    }
    let mut out = header.to_vec();
    out.extend_from_slice(&(terms as u16).to_le_bytes());
    out.extend_from_slice(&(classes as u16).to_le_bytes());
    out.extend_from_slice(&input[dictionary_start..dictionary_end]);
    out.extend_from_slice(&weights);
    let lengths_start = out.len();
    out.resize(lengths_start + terms * 2, 0);
    let mut sparse = Vec::with_capacity(stride);
    for (word, bitmap) in columns.chunks_exact(stride).enumerate() {
        sparse.clear();
        let mut previous = 0;
        for (byte, &value) in bitmap.iter().enumerate() {
            let mut bits = value;
            while bits != 0 {
                let ordinal = byte * 8 + bits.trailing_zeros() as usize + 1;
                write_varint(&mut sparse, (ordinal - previous) as u64);
                previous = ordinal;
                bits &= bits - 1;
            }
            if sparse.len() >= stride {
                break;
            }
        }
        let (tag, body) = if sparse.len() < stride {
            (0, sparse.as_slice())
        } else {
            (1, bitmap)
        };
        let n = u16::try_from(body.len() + 1).ok()?;
        let offset = lengths_start + word * 2;
        out[offset..offset + 2].copy_from_slice(&n.to_le_bytes());
        out.push(tag);
        out.extend_from_slice(body);
    }
    Some(out)
}

struct Columns<'a> {
    words: Vec<&'a str>,
    postings: Vec<&'a [u8]>,
    classes: usize,
}

impl Columns<'_> {
    fn word(&self, term: &str) -> Option<Vec<u8>> {
        let index = self.words.binary_search(&term).ok()?;
        let (&tag, body) = self.postings[index].split_first()?;
        let stride = self.classes.div_ceil(8);
        if tag == 1 {
            if body.len() != stride
                || (!self.classes.is_multiple_of(8) && body.last()? >> (self.classes % 8) != 0)
            {
                return None;
            }
            return Some(body.to_vec());
        }
        if tag != 0 {
            return None;
        }
        let mut result = vec![0; stride];
        let mut c = Cursor::new(body);
        let mut offset = 0usize;
        while c.remaining() > 0 {
            let delta = usize::try_from(c.varint()?).ok()?;
            if delta == 0 {
                return None;
            }
            offset = offset.checked_add(delta)?;
            if offset > self.classes {
                return None;
            }
            let bit = offset - 1;
            result[bit / 8] |= 1 << (bit % 8);
        }
        Some(result)
    }

    fn select(&self, p: &Predicate) -> Option<Vec<u8>> {
        match p {
            Predicate::All(terms) | Predicate::Any(terms) => {
                let (first, rest) = terms.split_first()?;
                let mut result = self.word(first)?;
                let all = matches!(p, Predicate::All(_));
                for term in rest {
                    for (a, b) in result.iter_mut().zip(self.word(term)?) {
                        *a = if all { *a & b } else { *a | b };
                    }
                }
                Some(result)
            }
            Predicate::And(a, b) | Predicate::Or(a, b) | Predicate::AndNot(a, b) => {
                let mut result = self.select(a)?;
                for (x, y) in result.iter_mut().zip(self.select(b)?) {
                    *x = match p {
                        Predicate::And(..) => *x & y,
                        Predicate::Or(..) => *x | y,
                        _ => *x & !y,
                    };
                }
                Some(result)
            }
            _ => None,
        }
    }
}

pub(super) fn count(raw: &[u8], field: i32, rows: u64, p: &Predicate) -> Option<u64> {
    let mut c = Cursor::new(raw);
    if i32::from_le_bytes(c.take(4)?.try_into().ok()?) != field
        || u64::from_le_bytes(c.take(8)?.try_into().ok()?) != rows
    {
        return None;
    }
    let terms = u16le(&mut c)?;
    let classes = u16le(&mut c)?;
    if !(1..=MAX_WORDS).contains(&terms) || !(1..=MAX_COMBINATIONS).contains(&classes) {
        return None;
    }
    let mut words = Vec::with_capacity(terms);
    for _ in 0..terms {
        let len = usize::from(c.u8()?);
        if !(1..=64).contains(&len) {
            return None;
        }
        let word = std::str::from_utf8(c.take(len)?).ok()?;
        if words.last().is_some_and(|prev| prev >= &word) {
            return None;
        }
        words.push(word);
    }
    let mut weights = Vec::with_capacity(classes);
    let mut covered = 0u64;
    for _ in 0..classes {
        let w = c.varint()?;
        covered = covered.checked_add(w)?;
        weights.push(w);
    }
    if covered != rows {
        return None;
    }
    let lengths = c.take(terms * 2)?;
    let mut postings = Vec::with_capacity(terms);
    for len in lengths.chunks_exact(2) {
        postings.push(c.take(usize::from(u16::from_le_bytes(len.try_into().ok()?)))?);
    }
    if c.remaining() != 0 {
        return None;
    }
    let selected = Columns {
        words,
        postings,
        classes,
    }
    .select(p)?;
    Some(
        weights
            .into_iter()
            .enumerate()
            .filter_map(|(i, w)| (selected[i / 8] & (1 << (i % 8)) != 0).then_some(w))
            .sum(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> Vec<u8> {
        let mut rows = Vec::new();
        rows.extend_from_slice(&4i32.to_le_bytes());
        rows.extend_from_slice(&1030u64.to_le_bytes());
        rows.extend_from_slice(&2u16.to_le_bytes());
        rows.extend_from_slice(b"\x04arch\x04blue");
        rows.extend_from_slice(&32u16.to_le_bytes());
        for class in 0..32u64 {
            let mask = u64::from(class % 2 == 0) | (u64::from(class == 4 || class == 11) << 1);
            rows.extend_from_slice(&mask.to_le_bytes());
            rows.extend_from_slice(&(if class == 31 { 999u64 } else { 1 }).to_le_bytes());
        }
        transpose(&rows).unwrap()
    }

    #[test]
    fn both_posting_encodings_preserve_weighted_set_operations() {
        let raw = fixture();
        let terms = vec!["arch".into(), "blue".into()];
        let left = Predicate::All(vec!["arch".into()]);
        let right = Predicate::Any(vec!["blue".into()]);
        for (predicate, expected) in [
            (Predicate::All(terms.clone()), 1),
            (Predicate::Any(terms), 17),
            (Predicate::AndNot(Box::new(left), Box::new(right)), 15),
        ] {
            assert_eq!(count(&raw, 4, 1030, &predicate), Some(expected));
            assert_eq!(count(&raw, 4, 1029, &predicate), None);
            assert_eq!(count(&raw, 5, 1030, &predicate), None);
            assert_eq!(count(&raw[..raw.len() - 1], 4, 1030, &predicate), None);
        }
        assert_eq!(
            count(&raw, 4, 1030, &Predicate::Any(vec!["absent".into()])),
            None
        );
        let mut corrupt = raw;
        *corrupt.last_mut().unwrap() = 255;
        assert_eq!(
            count(&corrupt, 4, 1030, &Predicate::All(vec!["blue".into()])),
            None
        );
    }
}
