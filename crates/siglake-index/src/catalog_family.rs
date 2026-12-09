//! Immutable, independently readable columns of optional file statistics.
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{self, Write};

pub const BLOB_TYPE: &str = "siglake.catalog-family.v1";
/// Migrated namespaces must be opaque to older garbage collectors, which keep
/// files containing an unknown blob type.
pub const MIGRATED_BLOB_TYPE: &str = "siglake.catalog-family.v2";
pub const SOURCE_SNAPSHOT: &str = "source-snapshot";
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
struct Family<'a, V> {
    version: u32,
    table: &'a str,
    snapshot: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publisher_snapshot: Option<i64>,
    name: &'a str,
    values: V,
}

/// Resolve the original source ordinal namespace. Unknown or inconsistent
/// descriptors must be ignored by readers and retained by garbage collection.
pub fn source_namespace(
    kind: &str,
    publisher: i64,
    properties: &HashMap<String, String>,
) -> Option<i64> {
    match (kind, properties.get(SOURCE_SNAPSHOT)) {
        (BLOB_TYPE, None) => Some(publisher),
        (MIGRATED_BLOB_TYPE, Some(id)) => id.parse::<i64>().ok().filter(|id| *id != publisher),
        _ => None,
    }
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

struct BoundedJson {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for BoundedJson {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.limit - self.bytes.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Limits {
    values: usize,
    raw: usize,
    compressed: usize,
}

const LIMITS: Limits = Limits {
    values: MAX_VALUES,
    raw: MAX_RAW_BYTES,
    compressed: MAX_FRAME_BYTES,
};

fn encode_slice(
    table: &str,
    snapshot: i64,
    source: i64,
    name: &str,
    values: &[Value],
    limits: Limits,
) -> Option<Vec<u8>> {
    if !supported(name) || values.is_empty() || values.len() > limits.values {
        return None;
    }
    // Large families can be split without first allocating their combined JSON.
    let property_bytes = values
        .iter()
        .try_fold(0usize, |n, v| n.checked_add(v.property.len()))?;
    if property_bytes > limits.raw {
        return None;
    }
    let family = Family {
        version: 1,
        table,
        snapshot: source,
        publisher_snapshot: (source != snapshot).then_some(snapshot),
        name,
        values,
    };
    let mut raw = BoundedJson {
        bytes: Vec::new(),
        limit: limits.raw,
    };
    serde_json::to_writer(&mut raw, &family).ok()?;
    let compressed = zstd::bulk::compress(&raw.bytes, 1).ok()?;
    (compressed.len() <= limits.compressed).then_some(compressed)
}

pub fn encode(table: &str, snapshot: i64, name: &str, values: Vec<Value>) -> Option<Vec<u8>> {
    encode_slice(table, snapshot, snapshot, name, &values, LIMITS)
}

/// Emit independent v1 frames in input order. A single value exceeding a bound
/// stays available inline. The writer removes only values actually emitted.
pub fn chunks<'a>(
    table: &'a str,
    snapshot: i64,
    source: i64,
    name: &'a str,
    values: &'a [Value],
) -> impl Iterator<Item = (&'a [Value], Vec<u8>)> {
    bounded_chunks(table, snapshot, source, name, values, LIMITS)
}

fn bounded_chunks<'a>(
    table: &'a str,
    snapshot: i64,
    source: i64,
    name: &'a str,
    values: &'a [Value],
    limits: Limits,
) -> impl Iterator<Item = (&'a [Value], Vec<u8>)> {
    let mut pending = vec![values];
    std::iter::from_fn(move || {
        while let Some(values) = pending.pop() {
            if let Some(bytes) = encode_slice(table, snapshot, source, name, values, limits) {
                return Some((values, bytes));
            }
            if values.len() > 1 {
                let (left, right) = values.split_at(values.len() / 2);
                pending.push(right);
                pending.push(left);
            }
        }
        None
    })
}

/// Verify the immutable descriptor before exposing any values to a query.
pub fn decode(
    bytes: &[u8],
    crc: u32,
    table: &str,
    snapshot: i64,
    name: &str,
) -> Option<HashMap<u32, Value>> {
    decode_bound(bytes, crc, table, snapshot, snapshot, name)
}

/// A migrated frame is bound both to its publishing snapshot and the retained
/// ordinal namespace of its original registrations.
pub fn decode_bound(
    bytes: &[u8],
    crc: u32,
    table: &str,
    snapshot: i64,
    source: i64,
    name: &str,
) -> Option<HashMap<u32, Value>> {
    if bytes.len() > MAX_FRAME_BYTES || crc32fast::hash(bytes) != crc || !supported(name) {
        return None;
    }
    let raw = zstd::bulk::decompress(bytes, MAX_RAW_BYTES).ok()?;
    let family: Family<'_, Vec<Value>> = serde_json::from_slice(&raw).ok()?;
    if family.version != 1
        || family.table != table
        || family.snapshot != source
        || family.publisher_snapshot.unwrap_or(source) != snapshot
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
    #[test]
    fn chunks_obey_each_frame_bound_and_skip_only_an_individually_oversized_value() {
        let name = "siglake.word-layout.v1";
        let values: Vec<_> = (0..12)
            .map(|id| Value {
                id,
                property: (0..360u32)
                    .map(|i| char::from(b'!' + ((i * i + id * i * 37) % 89) as u8))
                    .collect(),
                ..value()
            })
            .collect();
        let max_single = values
            .iter()
            .map(|v| encode("t", 3, name, vec![v.clone()]).unwrap().len())
            .max()
            .unwrap();
        for limits in [
            Limits {
                values: 2,
                ..LIMITS
            },
            Limits {
                raw: 1200,
                ..LIMITS
            },
            Limits {
                compressed: max_single + 5,
                ..LIMITS
            },
        ] {
            let mut seen = Vec::new();
            let mut frames = 0;
            for (chunk, bytes) in bounded_chunks("t", 3, 3, name, &values, limits) {
                frames += 1;
                assert!(chunk.len() <= limits.values && bytes.len() <= limits.compressed);
                assert!(zstd::bulk::decompress(&bytes, limits.raw).is_ok());
                let decoded = decode(&bytes, checksum(&bytes), "t", 3, name).unwrap();
                for v in chunk {
                    assert_eq!(&decoded[&v.id], v);
                    seen.push(v.id);
                }
            }
            assert!(frames > 1);
            assert_eq!(seen, (0..12).collect::<Vec<_>>());
        }
        let mut mixed = values.into_iter().take(3).collect::<Vec<_>>();
        mixed[1].property = "\"".repeat(2_000);
        let ids: Vec<_> = bounded_chunks(
            "t",
            3,
            3,
            name,
            &mixed,
            Limits {
                raw: 1200,
                ..LIMITS
            },
        )
        .flat_map(|(chunk, _)| chunk.iter().map(|v| v.id))
        .collect();
        assert_eq!(ids, [0, 2]);
    }

    #[test]
    fn prior_wire_frames_and_migrated_namespaces_are_distinguished() {
        let name = "siglake.term-counts.v1";
        let legacy = br#"{"version":1,"table":"t","snapshot":6,"name":"siglake.term-counts.v1","values":[{"id":4,"data_file":"rows","statistics_file":"index","field":3,"column":"body","property":"value"}]}"#;
        let bytes = zstd::bulk::compress(legacy, 1).unwrap();
        assert_eq!(
            decode(&bytes, checksum(&bytes), "t", 6, name).unwrap()[&4],
            value()
        );
        assert_eq!(encode("t", 6, name, vec![value()]).unwrap(), bytes);
        let source = vec![value()];
        let (_, migrated) = chunks("t", 7, 6, name, &source).next().unwrap();
        let crc = checksum(&migrated);
        assert_eq!(
            decode_bound(&migrated, crc, "t", 7, 6, name).unwrap()[&4],
            value()
        );
        assert!(decode_bound(&migrated, crc, "t", 8, 6, name).is_none());
        assert!(decode_bound(&migrated, crc, "t", 7, 5, name).is_none());
        assert!(decode(&migrated, crc, "t", 7, name).is_none());
        // The previous reader compares the embedded snapshot to the publisher.
        let raw = zstd::bulk::decompress(&migrated, MAX_RAW_BYTES).unwrap();
        let wire: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_ne!(wire["snapshot"], 7);
    }
}
