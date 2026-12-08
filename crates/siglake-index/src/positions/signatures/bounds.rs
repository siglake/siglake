//! Conditional maximum term frequencies for pruning ranked files before opening postings.
use super::Signatures;
use base64::Engine;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

pub const PROPERTY: &str = "siglake.rank-equality-bounds.v1";
const WORD_LIMIT: usize = 128;
const MAX_COMPRESSED: usize = 8192;
const MAX_RAW: usize = 256 * 1024;

pub fn enabled() -> bool {
    std::env::var("SIGLAKE_RANK_EQUALITY_BOUNDS").as_deref() == Ok("1")
}

#[derive(Serialize, Deserialize)]
struct Summary {
    field: i32,
    category: i32,
    rows: u64,
    source_crc: u32,
    values: Vec<String>,
    maxima: BTreeMap<String, Vec<u32>>,
}

pub fn encode(bytes: &[u8], crc: &str, field: i32, rows: u64) -> Option<String> {
    let source = Signatures::decode(bytes, crc, rows)?;
    let partition = source.partition.as_ref()?;
    let (category, values) = partition.dimension();
    let mut documents = vec![0u64; source.words.len()];
    let mut maxima = vec![vec![0u32; values.len()]; source.words.len()];
    let mut tf = HashMap::<usize, u32>::new();
    for (index, (sequence, member)) in source.entries.iter().enumerate() {
        tf.clear();
        for &word in sequence {
            if word > 0 {
                *tf.entry(usize::from(word - 1)).or_default() += 1;
            }
        }
        for &word in tf.keys() {
            documents[word] = documents[word].checked_add(member.count)?;
        }
        partition.visit_values(index, |category| {
            for (&word, &frequency) in &tf {
                maxima[word][category] = maxima[word][category].max(frequency);
            }
        })?;
    }
    let mut words: Vec<_> = (0..source.words.len()).collect();
    words.sort_unstable_by_key(|&id| (std::cmp::Reverse(documents[id]), id));
    let maxima = words
        .into_iter()
        .take(WORD_LIMIT)
        .map(|id| (source.words[id].clone(), std::mem::take(&mut maxima[id])))
        .collect();
    let raw = serde_json::to_vec(&Summary {
        field,
        category,
        rows,
        source_crc: u32::from_str_radix(crc, 16).ok()?,
        values: values.to_vec(),
        maxima,
    })
    .ok()?;
    if raw.len() > MAX_RAW {
        return None;
    }
    let payload = zstd::bulk::compress(&raw, 1).ok()?;
    if payload.len() > MAX_COMPRESSED {
        return None;
    }
    Some(format!(
        "{:08x}.{}",
        crc32fast::hash(&raw),
        base64::engine::general_purpose::STANDARD.encode(payload)
    ))
}

pub fn lookup(
    encoded: &str,
    crc: &str,
    field: i32,
    rows: u64,
    category: i32,
    value: &str,
    words: &[String],
) -> Option<BTreeMap<String, u32>> {
    if encoded.len() > 9 + MAX_COMPRESSED.div_ceil(3) * 4 {
        return None;
    }
    let (checksum, data) = encoded.split_once('.')?;
    let compressed = base64::engine::general_purpose::STANDARD
        .decode(data)
        .ok()?;
    let raw = zstd::bulk::decompress(&compressed, MAX_RAW).ok()?;
    if u32::from_str_radix(checksum, 16).ok()? != crc32fast::hash(&raw) {
        return None;
    }
    let summary: Summary = serde_json::from_slice(&raw).ok()?;
    if field != summary.field
        || rows != summary.rows
        || category != summary.category
        || u32::from_str_radix(crc, 16).ok()? != summary.source_crc
        || summary.values.len() > 128
        || summary.maxima.len() > WORD_LIMIT
        || summary
            .maxima
            .values()
            .any(|v| v.len() != summary.values.len())
    {
        return None;
    }
    let code = summary.values.iter().position(|s| s == value);
    Some(
        words
            .iter()
            .filter_map(|word| {
                let maximum = match code {
                    None => 0,
                    Some(c) => *summary.maxima.get(word)?.get(c)?,
                };
                Some((word.clone(), maximum))
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::positions::{signatures, PositionWriter};

    #[test]
    fn bounds_include_mixed_categories_and_exclude_nulls() {
        let mut writer = PositionWriter::new(2048);
        writer.signatures = Some(signatures::Builder::default());
        writer.set_rank_equality(4);
        writer.capture_rank_equality([Some("west"), Some("east"), Some("west"), None].into_iter());
        for text in ["red blue", "red blue", "red red blue", "red red red"] {
            writer.push(text);
        }
        writer.finish_group(4);
        let sig = writer.finish().unwrap().signatures.unwrap();
        let crc = signatures::checksum(&sig);
        let value = encode(&sig, &crc, 8, 4).unwrap();
        let words = ["red", "blue", "missing"].map(str::to_owned);
        let bounds = |category: &str| lookup(&value, &crc, 8, 4, 4, category, &words).unwrap();
        assert_eq!(bounds("west").get("red"), Some(&2));
        assert_eq!(bounds("east").get("red"), Some(&1));
        assert!(!bounds("east").contains_key("missing"));
        assert_eq!(bounds("absent").get("missing"), Some(&0));
        assert!(lookup(&value, &crc, 8, 5, 4, "west", &words).is_none());
        assert!(lookup(&value, &crc, 8, 4, 2, "west", &words).is_none());
        assert!(lookup(&value, "00000000", 8, 4, 4, "west", &words).is_none());
    }
}
