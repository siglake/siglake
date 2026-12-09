//! Publish one snapshot-wide set of bound optional file statistics.
use crate::table::Table;
use crate::transaction::{ActionCommit, Transaction, TransactionAction};
use crate::{Result, TableRequirement, TableUpdate};
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;

/// An atomic catalog pack. A stale retry which finds a complete pack makes no commit.
pub struct PackCatalogFamilies {
    snapshot: i64,
}

impl PackCatalogFamilies {
    /// Use a preallocated snapshot ID so a caller can identify successful publication.
    pub fn new(snapshot: i64) -> Self {
        Self { snapshot }
    }
}

#[async_trait]
impl TransactionAction for PackCatalogFamilies {
    async fn commit(self: Arc<Self>, table: &Table) -> Result<ActionCommit> {
        use siglake_index::catalog_family as codec;
        let meta = table.metadata();
        let has_sources = meta.statistics_iter().any(|s| {
            s.blob_metadata.iter().any(|b| {
                b.r#type == siglake_index::positions::BLOB_TYPE
                    && b.properties.keys().any(|k| codec::supported(k))
            })
        });
        if !has_sources {
            return Ok(ActionCommit::new(vec![], vec![]));
        }
        // An unrepresentable individual value stays inline. Determine whether
        // anything moved before creating the new snapshot's manifest objects.
        let path = format!(
            "{}/metadata/siglake-catalog-{}.puffin",
            meta.location().trim_end_matches('/'),
            uuid::Uuid::now_v7()
        );
        let files = crate::scan::catalog_families::write_families(
            table,
            self.snapshot,
            meta.next_sequence_number(),
            path,
        )
        .await?;
        if files.is_empty() {
            return Ok(ActionCommit::new(vec![], vec![]));
        }
        let append = Transaction::new(table)
            .fast_append()
            .pack_existing_manifests()
            .with_check_duplicate(false)
            .with_snapshot_id(self.snapshot)
            .set_snapshot_properties(HashMap::from([(
                "siglake.catalog-families".into(),
                "1".into(),
            )]));
        let mut action = Arc::new(append).commit(table).await?;
        let mut updates = action.take_updates();
        let proposed = Transaction::update_table_metadata(table.clone(), &updates)?;
        if let Ok(Some(bundle)) = crate::io::snapshot_manifests::prepare(&proposed).await {
            updates.push(TableUpdate::SetProperties {
                updates: HashMap::from([(
                    crate::io::snapshot_manifests::PROPERTY.to_owned(),
                    bundle,
                )]),
            });
        }
        updates.extend(
            files
                .into_iter()
                .map(|statistics| TableUpdate::SetStatistics { statistics }),
        );
        let mut requirements = action.take_requirements();
        requirements.push(TableRequirement::UuidMatch { uuid: meta.uuid() });
        Ok(ActionCommit::new(updates, requirements))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scan::tests::TableTestFixture;
    use crate::spec::{BlobMetadata, StatisticsFile};

    #[tokio::test]
    async fn settle_folds_live_manifests_without_reassigning_file_lineage() {
        use crate::spec::{DataContentType, DataFileBuilder, DataFileFormat, Literal, Struct};
        let fixture = TableTestFixture::new_empty();
        let mut table = fixture.table.clone();
        let mut expected = HashMap::new();
        for n in 0..6 {
            let path = format!("{}/batch-{n}.parquet", table.metadata().location());
            let file = DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path.clone())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(1)
                .partition_spec_id(table.metadata().default_partition_spec_id())
                .partition(Struct::from_iter([Some(Literal::long(n))]))
                .build()
                .unwrap();
            let mut action = Arc::new(
                Transaction::new(&table)
                    .fast_append()
                    .add_data_files([file]),
            )
            .commit(&table)
            .await
            .unwrap();
            table = Transaction::update_table_metadata(table, &action.take_updates()).unwrap();
            let snapshot = table.metadata().current_snapshot().unwrap();
            expected.insert(path, (snapshot.snapshot_id(), snapshot.sequence_number()));
        }
        let original = table.metadata().current_snapshot().unwrap().clone();
        let action = Transaction::new(&table)
            .fast_append()
            .pack_existing_manifests()
            .with_check_duplicate(false)
            .set_snapshot_properties(HashMap::from([("maintenance".into(), "pack".into())]));
        let mut commit = Arc::new(action).commit(&table).await.unwrap();
        let table = Transaction::update_table_metadata(table, &commit.take_updates()).unwrap();
        let packed = table.metadata().current_snapshot().unwrap();
        let after = table.manifest_list_reader(packed).load().await.unwrap();
        assert_eq!(after.entries().len(), 1);
        let entries = table
            .object_cache()
            .get_manifest(&after.entries()[0])
            .await
            .unwrap();
        let bundle = crate::io::snapshot_manifests::prepare(&table)
            .await
            .unwrap()
            .unwrap();
        let (bound_list, path, bound) =
            crate::io::snapshot_manifests::decode(table.metadata(), packed, &bundle).unwrap();
        assert_eq!(bound_list, after);
        assert_eq!(path, after.entries()[0].manifest_path);
        assert_eq!(bound.entries(), entries.entries());
        assert!(
            crate::io::snapshot_manifests::decode(table.metadata(), &original, &bundle).is_none()
        );
        let mut corrupt: serde_json::Value = serde_json::from_str(&bundle).unwrap();
        corrupt["checksum"] = serde_json::json!(u64::MAX);
        assert!(
            crate::io::snapshot_manifests::decode(table.metadata(), packed, &corrupt.to_string())
                .is_none()
        );
        assert_eq!(entries.entries().len(), expected.len());
        for entry in entries.entries() {
            let (id, seq) = expected[entry.data_file().file_path()];
            assert!(entry.is_alive());
            assert_eq!(
                (
                    entry.snapshot_id,
                    entry.sequence_number,
                    entry.file_sequence_number
                ),
                (Some(id), Some(seq), Some(seq))
            );
        }
        let previous = table.manifest_list_reader(&original).load().await.unwrap();
        assert_eq!(previous.entries().len(), 6);
    }

    #[tokio::test]
    async fn retry_after_another_pack_keeps_the_committed_snapshot_and_data() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        let current = fixture.table.metadata().current_snapshot().unwrap();
        let parent = current.parent_snapshot_id().unwrap();
        let stat = StatisticsFile {
            snapshot_id: parent,
            statistics_path: "words.puffin".into(),
            file_size_in_bytes: 50,
            file_footer_size_in_bytes: 16,
            key_metadata: None,
            blob_metadata: vec![BlobMetadata {
                r#type: siglake_index::positions::BLOB_TYPE.into(),
                snapshot_id: parent,
                sequence_number: 1,
                fields: vec![4],
                properties: HashMap::from([
                    ("column".into(), "a".into()),
                    ("data_file".into(), "source.parquet".into()),
                    (siglake_index::frequent::PROPERTY.into(), "weights".into()),
                ]),
            }],
        };
        let table = Transaction::update_table_metadata(
            fixture.table.clone(),
            &[TableUpdate::SetStatistics { statistics: stat }],
        )
        .unwrap();
        let snapshot = super::super::reserve_snapshot_id(&table);
        let mut first = Arc::new(PackCatalogFamilies::new(snapshot))
            .commit(&table)
            .await
            .unwrap();
        let updated = Transaction::update_table_metadata(table, &first.take_updates()).unwrap();
        assert_eq!(updated.metadata().current_snapshot_id(), Some(snapshot));
        assert_eq!(
            updated
                .metadata()
                .current_snapshot()
                .unwrap()
                .parent_snapshot_id(),
            Some(current.snapshot_id())
        );
        let mut retry = Arc::new(PackCatalogFamilies::new(super::super::reserve_snapshot_id(
            &updated,
        )))
        .commit(&updated)
        .await
        .unwrap();
        assert!(retry.take_updates().is_empty());
        assert!(retry.take_requirements().is_empty());
    }
    #[tokio::test]
    async fn migrate_inline_values_without_rebinding_earlier_frames_or_publishing_twice() {
        use futures::TryStreamExt;
        use siglake_index::{catalog_family::SOURCE, frequent, positions::phrases};
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        let mut planned: Vec<_> = fixture
            .table
            .scan()
            .select(["a"])
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let file = planned.remove(0).data_file_path;
        let before = fixture
            .table
            .metadata()
            .current_snapshot()
            .unwrap()
            .parent_snapshot_id()
            .unwrap();
        let base_stats = StatisticsFile {
            snapshot_id: before,
            statistics_path: "immutable-file-index".into(),
            file_size_in_bytes: 99,
            file_footer_size_in_bytes: 24,
            key_metadata: None,
            blob_metadata: vec![BlobMetadata {
                r#type: siglake_index::positions::BLOB_TYPE.into(),
                snapshot_id: before,
                sequence_number: 1,
                fields: vec![4],
                properties: HashMap::from([
                    ("column".into(), "a".into()),
                    ("data_file".into(), file.clone()),
                    (frequent::PROPERTY.into(), "old summary".into()),
                ]),
            }],
        };
        let table = Transaction::update_table_metadata(
            fixture.table.clone(),
            &[TableUpdate::SetStatistics {
                statistics: base_stats,
            }],
        )
        .unwrap();
        let first = super::super::reserve_snapshot_id(&table);
        let mut action = Arc::new(PackCatalogFamilies::new(first))
            .commit(&table)
            .await
            .unwrap();
        let original = Transaction::update_table_metadata(table, &action.take_updates()).unwrap();
        // Reproduce a legacy partial pack: a family remains inline while the
        // same registration's first family already points to a published frame.
        let mut stat = original
            .metadata()
            .statistics_iter()
            .find(|s| s.snapshot_id == before)
            .unwrap()
            .clone();
        let p = &mut stat.blob_metadata[0].properties;
        let binding = p[SOURCE].clone();
        p.insert(phrases::PROPERTY.into(), "inline phrase".into());
        p.insert(
            frequent::PROPERTY.into(),
            "authoritative inline repair".into(),
        );
        let legacy = Transaction::update_table_metadata(
            original.clone(),
            &[TableUpdate::SetStatistics { statistics: stat }],
        )
        .unwrap();
        let next = super::super::reserve_snapshot_id(&legacy);
        let other = super::super::reserve_snapshot_id(&legacy);
        let mut winner = Arc::new(PackCatalogFamilies::new(next))
            .commit(&legacy)
            .await
            .unwrap();
        let mut pending = Arc::new(PackCatalogFamilies::new(other))
            .commit(&legacy)
            .await
            .unwrap();
        let migrated =
            Transaction::update_table_metadata(legacy.clone(), &winner.take_updates()).unwrap();
        assert!(
            pending
                .take_requirements()
                .iter()
                .any(|r| r.check(Some(migrated.metadata())).is_err())
        );
        let source = migrated
            .metadata()
            .statistics_iter()
            .find(|s| s.snapshot_id == before)
            .unwrap();
        assert_eq!(source.blob_metadata[0].properties[SOURCE], binding);
        assert!(
            !source.blob_metadata[0]
                .properties
                .contains_key(phrases::PROPERTY)
        );
        assert_eq!(
            source.blob_metadata[0].properties[frequent::PROPERTY],
            "authoritative inline repair"
        );
        let previous_pack = original
            .metadata()
            .statistics_iter()
            .find(|s| s.snapshot_id == first);
        assert_eq!(
            previous_pack,
            migrated
                .metadata()
                .statistics_iter()
                .find(|s| s.snapshot_id == first)
        );
        let new_pack = migrated
            .metadata()
            .statistics_iter()
            .find(|s| s.snapshot_id == next)
            .unwrap();
        assert_eq!(new_pack.blob_metadata.len(), 1);
        assert_eq!(
            new_pack.blob_metadata[0].properties["source-snapshot"],
            first.to_string()
        );
        let mut tasks: Vec<_> = migrated
            .scan()
            .select(["a"])
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        crate::scan::catalog_families::attach(
            &migrated,
            &mut tasks,
            &[frequent::PROPERTY, phrases::PROPERTY],
            true,
        )
        .await;
        let refreshed = &tasks
            .iter()
            .find(|t| t.data_file_path == file)
            .unwrap()
            .statistics_blobs[0]
            .properties;
        assert_eq!(refreshed[frequent::PROPERTY], "authoritative inline repair");
        assert_eq!(refreshed[phrases::PROPERTY], "inline phrase");
        let count_objects = || {
            std::fs::read_dir(format!("{}/metadata", fixture.table_location))
                .unwrap()
                .count()
        };
        let count_before_retry = count_objects();
        let mut retry = Arc::new(PackCatalogFamilies::new(other))
            .commit(&migrated)
            .await
            .unwrap();
        assert!(retry.take_updates().is_empty());
        assert!(retry.take_requirements().is_empty());
        assert_eq!(count_before_retry, count_objects());
        let historical = legacy
            .metadata()
            .statistics_iter()
            .find(|s| s.snapshot_id == before)
            .unwrap();
        assert_eq!(
            historical.blob_metadata[0].properties[phrases::PROPERTY],
            "inline phrase"
        );
    }
}
