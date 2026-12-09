//! Range-readable statistics shared by immutable data-file registrations.
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use siglake_index::catalog_family::{self as codec, Value};

use crate::io::read_observability::{ObjectStoreReadPhase, record_object_store_reads};
use crate::puffin::{Blob, CompressionCodec, PuffinWriter};
use crate::scan::FileScanTask;
use crate::spec::{BlobMetadata, StatisticsFile};
use crate::table::Table;
use crate::{Error, ErrorKind, Result};

fn invalid(message: &str) -> Error {
    Error::new(ErrorKind::DataInvalid, message)
}

const SOURCE_SNAPSHOT: &str = "source-snapshot";
const FIRST: &str = "first-ordinal";
const LAST: &str = "last-ordinal";

fn source_id(value: &str) -> Option<(i64, u32)> {
    let (snapshot, ordinal) = value.split_once(':')?;
    Some((snapshot.parse().ok()?, ordinal.parse().ok()?))
}

fn source_snapshot(descriptor: &BlobMetadata) -> Option<i64> {
    match descriptor.properties.get(SOURCE_SNAPSHOT) {
        Some(v) => v.parse().ok(),
        None => Some(descriptor.snapshot_id),
    }
}

fn ordinal_range(p: &HashMap<String, String>) -> Option<(u32, u32)> {
    match (p.get(FIRST), p.get(LAST)) {
        (None, None) => Some((0, u32::MAX)),
        (Some(a), Some(b)) => {
            let (lo, hi) = (a.parse().ok()?, b.parse().ok()?);
            (lo <= hi).then_some((lo, hi))
        }
        _ => None,
    }
}

/// Prepare a registered Puffin plus amended existing registrations for one atomic commit.
/// The publisher supplies the reserved ID and sequence of its metadata-only snapshot.
pub(crate) async fn write_families(
    table: &Table,
    snapshot_id: i64,
    sequence: i64,
    path: String,
) -> Result<Vec<StatisticsFile>> {
    let meta = table.metadata();
    if meta.current_snapshot().is_none() {
        return Ok(Vec::new());
    }
    if meta.statistics_iter().any(|s| s.snapshot_id == snapshot_id) {
        return Err(invalid(
            "catalog family snapshot already owns a statistics file",
        ));
    }
    let uuid = meta.uuid().to_string();
    let mut sources: Vec<_> = meta.statistics_iter().cloned().collect();
    sources.sort_by(|l, r| l.statistics_path.cmp(&r.statistics_path));
    // Existing frames take precedence over replacing any inline property in
    // their ordinal range. This also preserves an inline repair over an
    // earlier unreadable frame, even when its descriptor has damaged bounds.
    let mut prior = HashMap::<(i64, String), Vec<(u32, u32)>>::new();
    for s in &sources {
        for b in &s.blob_metadata {
            if b.r#type == codec::BLOB_TYPE && b.snapshot_id == s.snapshot_id {
                if let (Some(source), Some(family)) =
                    (source_snapshot(b), b.properties.get("family"))
                {
                    prior
                        .entry((source, family.clone()))
                        .or_default()
                        .push(ordinal_range(&b.properties).unwrap_or((0, u32::MAX)));
                }
            }
        }
    }
    let mut frames = BTreeMap::<(i64, String), Vec<Value>>::new();
    let mut positions = HashMap::new();
    let mut ordinal = 0u32;
    for (si, stat) in sources.iter().enumerate() {
        for (bi, blob) in stat.blob_metadata.iter().enumerate() {
            if blob.r#type != siglake_index::positions::BLOB_TYPE {
                continue;
            }
            let ([field], Some(data_file), Some(column)) = (
                blob.fields.as_slice(),
                blob.properties.get("data_file"),
                blob.properties.get("column"),
            ) else {
                continue;
            };
            if *field <= 0
                || data_file.is_empty()
                || column.is_empty()
                || stat.statistics_path.is_empty()
            {
                continue;
            }
            let (source, id) = match blob.properties.get(codec::SOURCE) {
                Some(reference) => {
                    let Some(binding) = source_id(reference) else {
                        continue;
                    };
                    binding
                }
                None => {
                    let id = ordinal;
                    ordinal = ordinal
                        .checked_add(1)
                        .ok_or_else(|| invalid("source ordinal overflow"))?;
                    (snapshot_id, id)
                }
            };
            positions
                .entry((source, id))
                .and_modify(|p| *p = None)
                .or_insert(Some((si, bi)));
            for (family, property) in &blob.properties {
                if codec::supported(family) {
                    let key = (source, family.clone());
                    if prior.get(&key).is_some_and(|ranges| {
                        ranges.iter().any(|&(lo, hi)| (lo..=hi).contains(&id))
                    }) {
                        continue;
                    }
                    frames.entry(key).or_default().push(Value {
                        id,
                        data_file: data_file.clone(),
                        statistics_file: stat.statistics_path.clone(),
                        field: *field,
                        column: column.clone(),
                        property: property.clone(),
                    });
                }
            }
        }
    }
    let output = table.file_io().new_output(&path)?;
    let mut writer = None;
    let mut packed = Vec::new();
    let mut changed = std::collections::BTreeSet::new();
    for ((source, family), mut values) in frames {
        // A duplicated or stale ordinal cannot displace an inline property.
        values.retain(|v| positions[&(source, v.id)].is_some());
        values.sort_unstable_by_key(|v| v.id);
        for (chunk, bytes) in codec::chunks(&uuid, snapshot_id, source, &family, &values) {
            let writer = match &mut writer {
                Some(writer) => writer,
                slot @ None => {
                    slot.insert(PuffinWriter::new(&output, HashMap::new(), false).await?)
                }
            };
            let mut properties = HashMap::from([
                ("family".into(), family.clone()),
                ("crc".into(), codec::checksum(&bytes).to_string()),
            ]);
            if source != snapshot_id {
                properties.insert(SOURCE_SNAPSHOT.into(), source.to_string());
            }
            properties.insert(FIRST.into(), chunk.first().unwrap().id.to_string());
            properties.insert(LAST.into(), chunk.last().unwrap().id.to_string());
            writer
                .add(
                    Blob::builder()
                        .r#type(codec::BLOB_TYPE.into())
                        .fields(vec![])
                        .snapshot_id(snapshot_id)
                        .sequence_number(sequence)
                        .data(bytes)
                        .properties(properties.clone())
                        .build(),
                    CompressionCodec::None,
                )
                .await?;
            let (offset, length) = writer
                .last_blob_range()
                .ok_or_else(|| invalid("family writer returned no range"))?;
            properties.insert("offset".into(), offset.to_string());
            properties.insert("length".into(), length.to_string());
            packed.push(BlobMetadata {
                r#type: codec::BLOB_TYPE.into(),
                snapshot_id,
                sequence_number: sequence,
                fields: vec![],
                properties,
            });
            for value in chunk {
                let id = value.id;
                let (si, bi) = positions[&(source, id)].expect("unique source checked above");
                let props = &mut sources[si].blob_metadata[bi].properties;
                props.remove(&family);
                props
                    .entry(codec::SOURCE.into())
                    .or_insert_with(|| format!("{source}:{id}"));
                changed.insert(si);
            }
        }
    }
    let Some(writer) = writer else {
        return Ok(Vec::new());
    };
    let (size, footer) = writer.close_with_lengths().await?;
    let mut updated: Vec<_> = sources
        .into_iter()
        .enumerate()
        .filter_map(|(i, s)| changed.contains(&i).then_some(s))
        .collect();
    updated.push(StatisticsFile {
        snapshot_id,
        statistics_path: path,
        file_size_in_bytes: i64::try_from(size)?,
        file_footer_size_in_bytes: i64::try_from(footer)?,
        key_metadata: None,
        blob_metadata: packed,
    });
    Ok(updated)
}

const MAX_COMBINED_BYTES: u64 = 4 * 1024 * 1024;

struct Frame<'a> {
    name: &'a str,
    source: i64,
    range: (u32, u32),
    offset: u64,
    end: u64,
    crc: u32,
}

async fn read_frames(
    table: &Table,
    stat: &StatisticsFile,
    uuid: &str,
    tasks: &mut [FileScanTask],
    frames: &[Frame<'_>],
    bypass: bool,
) -> crate::Result<()> {
    let start = frames[0].offset;
    let end = frames.last().expect("nonempty frame group").end;
    let result = async {
        table.file_io().new_input(&stat.statistics_path)?
            .reader_with_cache_bypass(bypass).await?
            .read_with_outcome(start..end).await
    }.await.inspect_err(|_| {
        if frames.len() == 1 {
            metrics::counter!("siglake_catalog_family_declines_total", "reason" => "invalid_or_unavailable").increment(1);
        }
    })?;
    if result.fetched {
        record_object_store_reads(ObjectStoreReadPhase::Index, 1, result.bytes.len() as u64);
    }
    for frame in frames {
        let name = frame.name;
        let range = (frame.offset - start) as usize..(frame.end - start) as usize;
        let values = result.bytes.get(range).and_then(|part| {
            codec::decode_bound(part, frame.crc, uuid, stat.snapshot_id, frame.source, name)
        });
        let Some(values) = values else {
            metrics::counter!("siglake_catalog_family_declines_total", "reason" => "invalid_or_unavailable").increment(1);
            continue;
        };
        for task in tasks.iter_mut() {
            for blob in &mut task.statistics_blobs {
                if blob.blob_type != siglake_index::positions::BLOB_TYPE
                    || blob.properties.contains_key(name)
                {
                    continue;
                }
                let Some(id) = blob
                    .properties
                    .get(codec::SOURCE)
                    .and_then(|s| source_id(s))
                    .filter(|(source, id)| {
                        *source == frame.source && (frame.range.0..=frame.range.1).contains(id)
                    })
                    .map(|(_, id)| id)
                else {
                    continue;
                };
                let Some(value) = values.get(&id) else {
                    continue;
                };
                if value.data_file != task.data_file_path
                    || value.statistics_file != blob.statistics_path
                    || blob.properties.get("data_file") != Some(&value.data_file)
                    || blob.properties.get("column") != Some(&value.column)
                    || task.schema.field_by_name(&value.column).map(|f| f.id) != Some(value.field)
                {
                    continue;
                }
                Arc::make_mut(&mut blob.properties).insert(name.to_owned(), value.property.clone());
            }
        }
    }
    Ok(())
}

/// Restore only requested properties, after validating the frame and original source identity.
/// Missing or damaged summaries leave the ordinary positional/column path available.
pub async fn attach(table: &Table, tasks: &mut [FileScanTask], wanted: &[&str], bypass: bool) {
    if !tasks.iter().any(|t| {
        t.statistics_blobs
            .iter()
            .any(|b| b.properties.contains_key(codec::SOURCE))
    }) {
        return;
    }
    let meta = table.metadata();
    let uuid = meta.uuid().to_string();
    for stat in meta.statistics_iter() {
        let mut frames = Vec::new();
        for descriptor in &stat.blob_metadata {
            if descriptor.r#type != codec::BLOB_TYPE || descriptor.snapshot_id != stat.snapshot_id {
                continue;
            }
            let p = &descriptor.properties;
            let Some(family) = p
                .get("family")
                .filter(|v| wanted.contains(&v.as_str()) && codec::supported(v))
            else {
                continue;
            };
            let Some((offset, length, crc)) = (|| {
                Some((
                    p.get("offset")?.parse::<u64>().ok()?,
                    p.get("length")?.parse::<u64>().ok()?,
                    p.get("crc")?.parse::<u32>().ok()?,
                ))
            })() else {
                continue;
            };
            let Some(data_end) = stat
                .file_size_in_bytes
                .checked_sub(stat.file_footer_size_in_bytes)
                .and_then(|v| u64::try_from(v).ok())
            else {
                continue;
            };
            let Some(end) = offset.checked_add(length).filter(|v| *v <= data_end) else {
                continue;
            };
            if offset < 4 || length == 0 || length > codec::MAX_FRAME_BYTES as u64 {
                continue;
            }
            let (Some(source), Some(range)) = (source_snapshot(descriptor), ordinal_range(p))
            else {
                continue;
            };
            if !tasks.iter().any(|t| {
                t.statistics_blobs.iter().any(|b| {
                    !b.properties.contains_key(family)
                        && b.properties
                            .get(codec::SOURCE)
                            .and_then(|s| source_id(s))
                            .is_some_and(|(snap, id)| {
                                snap == source && (range.0..=range.1).contains(&id)
                            })
                })
            }) {
                continue;
            }
            frames.push(Frame {
                name: family.as_str(),
                source,
                range,
                offset,
                end,
                crc,
            });
        }
        frames.sort_unstable_by_key(|frame| frame.offset);
        let mut remaining = frames.as_slice();
        while let Some(first) = remaining.first() {
            let mut n = 1;
            while n < remaining.len()
                && remaining[n].offset == remaining[n - 1].end
                && remaining[n].end - first.offset <= MAX_COMBINED_BYTES
            {
                n += 1;
            }
            let (group, rest) = remaining.split_at(n);
            let result = read_frames(table, stat, &uuid, tasks, group, bypass).await;
            if result.is_err() && group.len() > 1 {
                for frame in group {
                    let _ = read_frames(
                        table,
                        stat,
                        &uuid,
                        tasks,
                        std::slice::from_ref(frame),
                        bypass,
                    )
                    .await;
                }
            }
            remaining = rest;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::read_observability::observe_reads;
    use crate::scan::tests::TableTestFixture;
    use futures::TryStreamExt;

    fn register(table: &Table, files: Vec<StatisticsFile>) -> Table {
        let mut metadata = table.metadata().clone().into_builder(None);
        for s in files {
            metadata = metadata.set_statistics(s);
        }
        table
            .clone()
            .with_metadata(Arc::new(metadata.build().unwrap().metadata))
    }

    async fn tasks(table: &Table) -> Vec<FileScanTask> {
        table
            .scan()
            .select(["a"])
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn one_bound_range_restores_only_the_requested_file_properties() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        let source = tasks(&fixture.table).await;
        let file = source[0].data_file_path().to_string();
        let old = fixture
            .table
            .metadata()
            .current_snapshot()
            .unwrap()
            .parent_snapshot_id()
            .unwrap();
        let family = siglake_index::positions::presence::PROPERTY;
        let other = siglake_index::frequent::PROPERTY;
        let blob = BlobMetadata {
            snapshot_id: old,
            sequence_number: 1,
            fields: vec![4],
            r#type: siglake_index::positions::BLOB_TYPE.into(),
            properties: HashMap::from([
                ("column".into(), "a".into()),
                ("data_file".into(), file.clone()),
                (family.into(), "counts".into()),
                (other.into(), "other values".into()),
            ]),
        };
        let table = register(
            &fixture.table,
            vec![StatisticsFile {
                snapshot_id: old,
                statistics_path: "immutable-index".into(),
                file_size_in_bytes: 300,
                file_footer_size_in_bytes: 64,
                key_metadata: None,
                blob_metadata: vec![blob],
            }],
        );
        let path = format!("{}/metadata/packed.puffin", fixture.table_location);
        let current = table.metadata().current_snapshot().unwrap();
        let updated = write_families(
            &table,
            current.snapshot_id(),
            current.sequence_number(),
            path,
        )
        .await
        .unwrap();
        assert_eq!(updated.len(), 2);
        assert_eq!(updated[1].blob_metadata.len(), 2);
        let length = updated[1]
            .blob_metadata
            .iter()
            .find(|v| v.properties["family"] == family)
            .unwrap()
            .properties["length"]
            .parse::<u64>()
            .unwrap();
        let mut legacy = updated.clone();
        for descriptor in &mut legacy[1].blob_metadata {
            descriptor.properties.remove(FIRST);
            descriptor.properties.remove(LAST);
        }
        let packed = register(&table, legacy);
        let tasks = tasks(&packed).await;
        let file_index = tasks
            .iter()
            .position(|t| t.data_file_path() == file)
            .unwrap();
        let prop =
            |task: &FileScanTask, key: &str| task.statistics_blobs[0].properties.get(key).cloned();
        assert_eq!(prop(&tasks[file_index], family), None);
        let mut selected = tasks.clone();
        let (_, reads) = observe_reads(attach(&packed, &mut selected, &[family], false)).await;
        assert_eq!((reads.reads, reads.index), (1, length));
        assert_eq!(
            prop(&selected[file_index], family).as_deref(),
            Some("counts")
        );
        assert_eq!(prop(&selected[file_index], other), None);
        let both_bytes: u64 = updated[1]
            .blob_metadata
            .iter()
            .map(|b| b.properties["length"].parse::<u64>().unwrap())
            .sum();
        let mut together = tasks.clone();
        let (_, reads) =
            observe_reads(attach(&packed, &mut together, &[family, other], true)).await;
        assert_eq!((reads.reads, reads.index), (1, both_bytes));
        assert_eq!(
            prop(&together[file_index], family).as_deref(),
            Some("counts")
        );
        assert_eq!(
            prop(&together[file_index], other).as_deref(),
            Some("other values")
        );
        let mut warm = tasks.clone();
        let (_, reads) = observe_reads(attach(&packed, &mut warm, &[family], false)).await;
        assert_eq!((reads.reads, reads.index), (0, 0));
        let mut bypassed = tasks.clone();
        let (_, reads) = observe_reads(attach(&packed, &mut bypassed, &[family], true)).await;
        assert_eq!((reads.reads, reads.index), (1, length));
        let mut wrong = tasks.clone();
        wrong[file_index].statistics_blobs[0].statistics_path = "unrelated-index".into();
        attach(&packed, &mut wrong, &[family], false).await;
        assert_eq!(prop(&wrong[file_index], family), None);
        let mut damaged = updated;
        for descriptor in &mut damaged[1].blob_metadata {
            if descriptor.properties["family"] == family {
                descriptor.properties.insert("crc".into(), "0".into());
            }
        }
        let broken = register(&table, damaged);
        let mut unresolved = tasks.clone();
        attach(&broken, &mut unresolved, &[family, other], true).await;
        assert_eq!(prop(&unresolved[file_index], family), None);
        assert_eq!(
            prop(&unresolved[file_index], other).as_deref(),
            Some("other values")
        );
    }
    #[tokio::test]
    async fn split_family_ranges_select_live_source_files_independently() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        let files = tasks(&fixture.table).await;
        assert_eq!(files.len(), 2);
        let old = fixture
            .table
            .metadata()
            .current_snapshot()
            .unwrap()
            .parent_snapshot_id()
            .unwrap();
        let family = siglake_index::positions::phrases::PROPERTY;
        let mut blobs = Vec::new();
        for (i, task) in files.iter().enumerate() {
            // Each payload fits; the pair exceeds the production compressed frame limit.
            let mut state = 1u32 + i as u32;
            let property: String = (0..(11 * 1024 * 1024))
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 17;
                    state ^= state << 5;
                    char::from(b'!' + (state % 92) as u8)
                })
                .collect();
            blobs.push(BlobMetadata {
                snapshot_id: old,
                sequence_number: 1,
                fields: vec![4],
                r#type: siglake_index::positions::BLOB_TYPE.into(),
                properties: HashMap::from([
                    ("column".into(), "a".into()),
                    ("data_file".into(), task.data_file_path().into()),
                    (family.into(), property),
                ]),
            });
        }
        let mut removed = blobs[0].clone();
        removed.properties.insert(
            "data_file".into(),
            format!("{}/2.parquet", fixture.table_location),
        );
        removed
            .properties
            .insert(family.into(), "deleted rows".into());
        blobs.push(removed);
        let table = register(
            &fixture.table,
            vec![StatisticsFile {
                snapshot_id: old,
                statistics_path: "index".into(),
                file_size_in_bytes: 300,
                file_footer_size_in_bytes: 64,
                key_metadata: None,
                blob_metadata: blobs,
            }],
        );
        let original = table
            .metadata()
            .statistics_iter()
            .find(|s| s.snapshot_id == old)
            .unwrap();
        let expected: HashMap<_, _> = original
            .blob_metadata
            .iter()
            .map(|b| {
                (
                    b.properties["data_file"].clone(),
                    codec::checksum(b.properties[family].as_bytes()),
                )
            })
            .collect();
        let path = format!("{}/metadata/chunks.puffin", fixture.table_location);
        let current = table.metadata().current_snapshot().unwrap();
        let mut updated = write_families(
            &table,
            current.snapshot_id(),
            current.sequence_number(),
            path,
        )
        .await
        .unwrap();
        let descriptors = &updated.last().unwrap().blob_metadata;
        assert_eq!(descriptors.len(), 2);
        assert!(descriptors.iter().all(|d| d.properties["family"] == family));
        assert!(
            updated[0]
                .blob_metadata
                .iter()
                .all(|b| !b.properties.contains_key(family))
        );
        let packed = register(&table, updated.clone());
        let planned = tasks(&packed).await;
        assert_eq!(planned.len(), 2);
        for task in &planned {
            assert!(!task.data_file_path().ends_with("/2.parquet"));
            let (_, id) = source_id(&task.statistics_blobs[0].properties[codec::SOURCE]).unwrap();
            let target = descriptors
                .iter()
                .find(|d| {
                    let (lo, hi) = ordinal_range(&d.properties).unwrap();
                    (lo..=hi).contains(&id)
                })
                .unwrap();
            let mut one = vec![task.clone()];
            let (_, reads) = observe_reads(attach(&packed, &mut one, &[family], true)).await;
            assert_eq!(
                (reads.reads, reads.index),
                (1, target.properties["length"].parse().unwrap())
            );
            assert_eq!(
                codec::checksum(one[0].statistics_blobs[0].properties[family].as_bytes()),
                expected[task.data_file_path()]
            );
        }
        let mut replaced = vec![planned[0].clone()];
        replaced[0].data_file_path = "replacement.parquet".into();
        attach(&packed, &mut replaced, &[family], true).await;
        assert!(
            !replaced[0].statistics_blobs[0]
                .properties
                .contains_key(family)
        );

        let damaged = &mut updated.last_mut().unwrap().blob_metadata[0];
        let (lo, hi) = ordinal_range(&damaged.properties).unwrap();
        damaged.properties.insert("crc".into(), "0".into());
        let broken = register(&table, updated);
        let mut all = planned;
        attach(&broken, &mut all, &[family], true).await;
        for t in all {
            let r = &t.statistics_blobs[0];
            let (_, id) = source_id(&r.properties[codec::SOURCE]).unwrap();
            assert_eq!(r.properties.contains_key(family), !(lo..=hi).contains(&id));
        }
    }
}
