//! Immutable, independently readable columns of optional file statistics.
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub const BLOB_TYPE: &str = "siglake.catalog-family.v1";
pub const SOURCE: &str = "siglake.catalog-source.v1";
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_RAW_BYTES: usize = 64 * 1024 * 1024;
const MAX_VALUES: usize = 32_768;

/// The source and column are both checked against the retained data-file registration.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct Value {
    pub id: u32,
    pub data_file: String,
    pub statistics_file: String,
    pub field: i32,
    pub column: String,
    pub property: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct Family<'a> {
    version: u32,
    table: &'a str,
    snapshot: i64,
    name: &'a str,
    values: Vec<Value>,
}

pub fn checksum(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

pub fn supported(name: &str) -> bool {
    matches!(
        name,
        "siglake.word-layout.v1"
            | "siglake.term-counts.v1"
            | "siglake.word-presence.v1"
            | "siglake.sparse-word-presence.v1"
            | "siglake.phrase-counts.v1"
            | "siglake.phrase-groups.v1"
            | "siglake.phrase-time.v1"
            | "siglake.word-facets.v1"
    )
}

pub fn encode(table: &str, snapshot: i64, name: &str, values: Vec<Value>) -> Option<Vec<u8>> {
    if !supported(name) || values.is_empty() || values.len() > MAX_VALUES {
        return None;
    }
    let family = Family {
        version: 1,
        table,
        snapshot,
        name,
        values,
    };
    let raw = serde_json::to_vec(&family).ok()?;
    if raw.len() > MAX_RAW_BYTES {
        return None;
    }
    let compressed = zstd::bulk::compress(&raw, 1).ok()?;
    (compressed.len() <= MAX_FRAME_BYTES).then_some(compressed)
}

/// Verify the immutable descriptor before exposing any values to a query.
pub fn decode(
    bytes: &[u8],
    crc: u32,
    table: &str,
    snapshot: i64,
    name: &str,
) -> Option<HashMap<u32, Value>> {
    if bytes.len() > MAX_FRAME_BYTES || crc32fast::hash(bytes) != crc || !supported(name) {
        return None;
    }
    let raw = zstd::bulk::decompress(bytes, MAX_RAW_BYTES).ok()?;
    let family: Family<'_> = serde_json::from_slice(&raw).ok()?;
    if family.version != 1
        || family.table != table
        || family.snapshot != snapshot
        || family.name != name
        || family.values.len() > MAX_VALUES
    {
        return None;
    }
    let mut map = HashMap::with_capacity(family.values.len());
    for v in family.values {
        if v.data_file.is_empty()
            || v.statistics_file.is_empty()
            || v.field <= 0
            || v.column.is_empty()
            || map.insert(v.id, v).is_some()
        {
            return None;
        }
    }
    Some(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value() -> Value {
        Value {
            id: 4,
            data_file: "rows".into(),
            statistics_file: "index".into(),
            field: 3,
            column: "body".into(),
            property: "value".into(),
        }
    }

    #[test]
    fn frames_are_bound_to_table_snapshot_family_and_unique_file_ordinal() {
        let name = "siglake.term-counts.v1";
        let original = encode("table", 10, name, vec![value()]).unwrap();
        let crc = crc32fast::hash(&original);
        assert_eq!(
            decode(&original, crc, "table", 10, name).unwrap()[&4],
            value()
        );
        assert!(decode(&original, crc, "other", 10, name).is_none());
        assert!(decode(&original, crc, "table", 11, name).is_none());
        assert!(decode(&original, crc, "table", 10, "siglake.word-layout.v1").is_none());
        assert!(decode(&original, crc ^ 1, "table", 10, name).is_none());
        let duplicate = encode("table", 10, name, vec![value(), value()]).unwrap();
        assert!(decode(&duplicate, crc32fast::hash(&duplicate), "table", 10, name).is_none());
    }
}
