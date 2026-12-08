// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::ops::RangeFrom;
use std::sync::Arc;

use futures::TryStreamExt;
use futures::stream::FuturesUnordered;
use uuid::Uuid;

use crate::error::Result;
use crate::spec::{
    DataFile, DataFileFormat, FormatVersion, MAIN_BRANCH, ManifestContentType, ManifestEntry,
    ManifestFile, ManifestListWriter, ManifestWriter, ManifestWriterBuilder, Operation, Snapshot,
    SnapshotReference, SnapshotRetention, SnapshotSummaryCollector, Struct, StructType, Summary,
    TableProperties, update_snapshot_summaries,
};
use crate::table::Table;
use crate::transaction::{ActionCommit, RewriteManifestIndex};
use crate::{Error, ErrorKind, TableRequirement, TableUpdate};

const META_ROOT_PATH: &str = "metadata";

/// Reserve a snapshot id before constructing a rewrite sidecar.
pub fn reserve_snapshot_id(table: &Table) -> i64 {
    SnapshotProducer::generate_unique_snapshot_id(table)
}

/// A trait that defines how different table operations produce new snapshots.
///
/// `SnapshotProduceOperation` is used by [`SnapshotProducer`] to customize snapshot creation
/// based on the type of operation being performed (e.g., `Append`, `Overwrite`, `Delete`, etc.).
/// Each operation type implements this trait to specify:
/// - Which operation type to record in the snapshot summary
/// - Which existing manifest files should be included in the new snapshot
/// - Which manifest entries should be marked as deleted
///
/// # When it accomplishes
///
/// This trait is used during the snapshot creation process in [`SnapshotProducer::commit()`]:
///
/// 1. **Operation Type Recording**: The `operation()` method determines which operation type
///    (e.g., `Operation::Append`, `Operation::Overwrite`) is recorded in the snapshot summary.
///    This metadata helps track what kind of change was made to the table.
///
/// 2. **Manifest File Selection**: The `existing_manifest()` method determines which existing
///    manifest files from the current snapshot should be carried forward to the new snapshot.
///    For example:
///    - An `Append` operation typically includes all existing manifests plus new ones
///    - An `Overwrite` operation might exclude manifests for partitions being overwritten
///
/// 3. **Delete Entry Processing**: The `delete_entries()` method is intended for future delete
///    operations to specify which manifest entries should be marked as deleted.
pub(crate) trait SnapshotProduceOperation: Send + Sync {
    /// Returns the operation type that will be recorded in the snapshot summary.
    ///
    /// This determines what kind of operation is being performed (e.g., `Append`, `Overwrite`),
    /// which is stored in the snapshot metadata for tracking and auditing purposes.
    fn operation(&self) -> Operation;

    /// Returns manifest entries that should be marked as deleted in the new snapshot.
    #[allow(unused)]
    fn delete_entries(
        &self,
        snapshot_produce: &SnapshotProducer,
    ) -> impl Future<Output = Result<Vec<ManifestEntry>>> + Send;

    /// Returns existing manifest files that should be included in the new snapshot.
    ///
    /// This method determines which manifest files from the current snapshot should be
    /// carried forward to the new snapshot. The selection depends on the operation type:
    ///
    /// - **Append operations**: Typically include all existing manifests
    /// - **Overwrite operations**: May exclude manifests for partitions being overwritten
    /// - **Delete operations**: May exclude manifests for partitions being deleted
    fn existing_manifest(
        &self,
        snapshot_produce: &SnapshotProducer<'_>,
    ) -> impl Future<Output = Result<Vec<ManifestFile>>> + Send;
}

pub(crate) struct DefaultManifestProcess;

impl ManifestProcess for DefaultManifestProcess {
    fn process_manifests(
        &self,
        _snapshot_produce: &SnapshotProducer<'_>,
        manifests: Vec<ManifestFile>,
    ) -> Vec<ManifestFile> {
        manifests
    }
}

pub(crate) trait ManifestProcess: Send + Sync {
    fn process_manifests(
        &self,
        snapshot_produce: &SnapshotProducer<'_>,
        manifests: Vec<ManifestFile>,
    ) -> Vec<ManifestFile>;
}

pub(crate) struct SnapshotProducer<'a> {
    pub(super) pack_existing: bool,
    pub(crate) table: &'a Table,
    snapshot_id: i64,
    commit_uuid: Uuid,
    snapshot_properties: HashMap<String, String>,
    added_data_files: Vec<DataFile>,
    removed_data_files: Vec<DataFile>,
    manifest_index: Option<Arc<RewriteManifestIndex>>,
    // A counter used to generate unique manifest file names.
    // It starts from 0 and increments for each new manifest file.
    // Note: This counter is limited to the range of (0..u64::MAX).
    manifest_counter: RangeFrom<u64>,
}

impl<'a> SnapshotProducer<'a> {
    pub(crate) fn new(
        table: &'a Table,
        commit_uuid: Uuid,
        snapshot_properties: HashMap<String, String>,
        added_data_files: Vec<DataFile>,
    ) -> Self {
        Self {
            table,
            snapshot_id: Self::generate_unique_snapshot_id(table),
            commit_uuid,
            snapshot_properties,
            added_data_files,
            removed_data_files: Vec::new(),
            pack_existing: false,
            manifest_index: None,
            manifest_counter: (0..),
        }
    }

    pub(crate) fn new_with_snapshot_id(
        table: &'a Table,
        snapshot_id: i64,
        commit_uuid: Uuid,
        snapshot_properties: HashMap<String, String>,
        added_data_files: Vec<DataFile>,
    ) -> Result<Self> {
        if table
            .metadata()
            .snapshots()
            .any(|snapshot| snapshot.snapshot_id() == snapshot_id)
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("reserved snapshot id {snapshot_id} is already present on the table"),
            )
            .with_retryable(false));
        }

        Ok(Self {
            table,
            snapshot_id,
            commit_uuid,
            snapshot_properties,
            added_data_files,
            removed_data_files: Vec::new(),
            pack_existing: false,
            manifest_index: None,
            manifest_counter: (0..),
        })
    }

    pub(crate) fn set_removed_data_files(
        &mut self,
        removed_data_files: Vec<DataFile>,
        manifest_index: Option<Arc<RewriteManifestIndex>>,
    ) {
        self.manifest_index = manifest_index;
        self.removed_data_files = removed_data_files;
    }

    pub(crate) fn validate_added_data_files(&self) -> Result<()> {
        for data_file in &self.added_data_files {
            if data_file.content_type() != crate::spec::DataContentType::Data {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Only data content type is allowed for fast append",
                ));
            }
            // Check if the data file partition spec id matches the table default partition spec id.
            if self.table.metadata().default_partition_spec_id() != data_file.partition_spec_id {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Data file partition spec id does not match table default partition spec id",
                ));
            }
            Self::validate_partition_value(
                data_file.partition(),
                self.table.metadata().default_partition_type(),
            )?;
        }

        Ok(())
    }

    pub(crate) async fn validate_duplicate_files(&self) -> Result<()> {
        let Some(current_snapshot) = self.table.metadata().current_snapshot() else {
            return Ok(());
        };

        let new_files: HashSet<&str> = self
            .added_data_files
            .iter()
            .map(|df| df.file_path.as_str())
            .collect();

        let runtime = self.table.runtime();
        let file_io = self.table.file_io();
        let manifest_list = self
            .table
            .manifest_list_reader(current_snapshot)
            .load()
            .await?;

        let new_files_ref = &new_files;
        let referenced_files: Vec<String> = manifest_list
            .consume_entries()
            .into_iter()
            .map(|entry| {
                let file_io = file_io.clone();
                runtime
                    .io()
                    .spawn(async move { entry.load_manifest(&file_io).await })
            })
            .collect::<FuturesUnordered<_>>()
            .try_fold(Vec::new(), |mut acc, manifest| async move {
                acc.extend(
                    manifest?
                        .entries()
                        .iter()
                        .filter(|e| new_files_ref.contains(e.file_path()) && e.is_alive())
                        .map(|e| e.file_path().to_string()),
                );
                Ok(acc)
            })
            .await?;

        if !referenced_files.is_empty() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Cannot add files that are already referenced by table, files: {}",
                    referenced_files.join(", ")
                ),
            ));
        }

        Ok(())
    }

    fn generate_unique_snapshot_id(table: &Table) -> i64 {
        let generate_random_id = || -> i64 {
            let (lhs, rhs) = Uuid::new_v4().as_u64_pair();
            let snapshot_id = (lhs ^ rhs) as i64;
            if snapshot_id < 0 {
                -snapshot_id
            } else {
                snapshot_id
            }
        };
        let mut snapshot_id = generate_random_id();

        while table
            .metadata()
            .snapshots()
            .any(|s| s.snapshot_id() == snapshot_id)
        {
            snapshot_id = generate_random_id();
        }
        snapshot_id
    }

    fn new_manifest_writer(&mut self, content: ManifestContentType) -> Result<ManifestWriter> {
        let new_manifest_path = format!(
            "{}/{}/{}-m{}.{}",
            self.table.metadata().location(),
            META_ROOT_PATH,
            self.commit_uuid,
            self.manifest_counter.next().unwrap(),
            DataFileFormat::Avro
        );
        let output_file = self.table.file_io().new_output(new_manifest_path)?;
        let builder = ManifestWriterBuilder::new(
            output_file,
            Some(self.snapshot_id),
            self.table.metadata().current_schema().clone(),
            self.table
                .metadata()
                .default_partition_spec()
                .as_ref()
                .clone(),
        );
        match self.table.metadata().format_version() {
            FormatVersion::V1 => Ok(builder.build_v1()),
            FormatVersion::V2 => match content {
                ManifestContentType::Data => Ok(builder.build_v2_data()),
                ManifestContentType::Deletes => Ok(builder.build_v2_deletes()),
            },
            FormatVersion::V3 => match content {
                ManifestContentType::Data => Ok(builder.build_v3_data()),
                ManifestContentType::Deletes => Ok(builder.build_v3_deletes()),
            },
        }
    }

    // Check if the partition value is compatible with the partition type.
    fn validate_partition_value(
        partition_value: &Struct,
        partition_type: &StructType,
    ) -> Result<()> {
        if partition_value.fields().len() != partition_type.fields().len() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Partition value is not compatible with partition type",
            ));
        }

        for (value, field) in partition_value.fields().iter().zip(partition_type.fields()) {
            let field = field.field_type.as_primitive_type().ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "Partition field should only be primitive type.",
                )
            })?;
            if let Some(value) = value
                && !field.compatible(&value.as_primitive_literal().unwrap())
            {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Partition value is not compatible partition type",
                ));
            }
        }
        Ok(())
    }

    // Preserve the lineage of existing files while writing a data manifest.
    async fn write_data_manifest(
        &mut self,
        retained: Vec<crate::spec::ManifestEntryRef>,
    ) -> Result<ManifestFile> {
        let added_data_files = std::mem::take(&mut self.added_data_files);
        if added_data_files.is_empty() && retained.is_empty() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "Cannot write a data manifest with no entries",
            ));
        }

        let snapshot_id = self.snapshot_id;
        let format_version = self.table.metadata().format_version();
        let manifest_entries = added_data_files.into_iter().map(|data_file| {
            let builder = ManifestEntry::builder()
                .status(crate::spec::ManifestStatus::Added)
                .data_file(data_file);
            if format_version == FormatVersion::V1 {
                builder.snapshot_id(snapshot_id).build()
            } else {
                // For format version > 1, we set the snapshot id at the inherited time to avoid rewrite the manifest file when
                // commit failed.
                builder.build()
            }
        });
        let codec = if retained.is_empty() {
            apache_avro::Codec::Null
        } else {
            apache_avro::Codec::Deflate(Default::default())
        };
        let mut writer = self.new_manifest_writer(ManifestContentType::Data)?;
        for entry in retained {
            writer.add_existing_entry(entry.as_ref().clone())?;
        }
        for entry in manifest_entries {
            writer.add_entry(entry)?;
        }
        writer.write_manifest_with_codec(codec).await
    }

    /// Fold a bounded set of small, live-only manifests into the new append
    /// manifest. File sequence numbers and original adding snapshots come
    /// from the committed manifest list. Older snapshots keep their old lists.
    async fn pack_append_manifests(
        &self,
        manifests: &mut Vec<ManifestFile>,
    ) -> Vec<crate::spec::ManifestEntryRef> {
        use futures::StreamExt;
        if self.table.metadata().format_version() != FormatVersion::V2 {
            return Vec::new();
        }
        let metadata = self.table.metadata();
        let mut candidates: Vec<_> = manifests
            .iter()
            .filter(|m| {
                m.content == ManifestContentType::Data
                    && m.partition_spec_id == metadata.default_partition_spec_id()
                    && m.key_metadata.is_none()
                    && m.deleted_files_count == Some(0)
                    && (1..=256 * 1024).contains(&m.manifest_length)
                    && m.added_files_count
                        .zip(m.existing_files_count)
                        .is_some_and(|(a, e)| u64::from(a) + u64::from(e) <= 256)
            })
            .collect();
        // A small set of same-partition manifests is cheap to combine and can
        // otherwise impose several cold object reads on every query.
        let small_set = candidates.len() < 8;
        if self.pack_existing {
            // A settle transaction can amortize one bounded pass across future queries.
            // Keep mixed manifests intact when the complete live set cannot be certified.
            if candidates.len() != manifests.len()
                || !(2..=16).contains(&candidates.len())
                || candidates.iter().map(|m| m.manifest_length).sum::<i64>() > 1024 * 1024
            {
                return Vec::new();
            }
        } else if candidates.len() < 3
            || (small_set && candidates.iter().map(|m| m.manifest_length).sum::<i64>() > 64 * 1024)
        {
            return Vec::new();
        }
        candidates.sort_unstable_by_key(|m| (m.manifest_length, &m.manifest_path));
        candidates.truncate(16);
        let cache = self.table.object_cache();
        let mut reads = FuturesUnordered::new();
        let mut packed = HashSet::new();
        for source in candidates {
            let source = source.clone();
            let cache = cache.clone();
            packed.insert(source.manifest_path.clone());
            reads.push(async move { cache.get_manifest(&source).await });
        }
        let mut entries = Vec::new();
        while let Some(read) = reads.next().await {
            let Ok(m) = read else { return Vec::new() };
            if m.metadata().schema_id() != metadata.current_schema_id()
                || m.metadata().format_version() != &FormatVersion::V2
                || m.metadata().content() != &ManifestContentType::Data
                || m.entries().len() > 256
                || !m.entries().iter().all(|e| {
                    e.is_alive()
                        && e.snapshot_id.is_some()
                        && e.sequence_number.is_some()
                        && e.file_sequence_number.is_some()
                })
            {
                return Vec::new();
            }
            entries.extend(m.entries().iter().cloned());
        }
        if self.pack_existing && entries.len() > 1024 {
            return Vec::new();
        }
        if small_set && !self.pack_existing {
            let partition = self.added_data_files[0].partition();
            if self
                .added_data_files
                .iter()
                .any(|file| file.partition() != partition)
                || entries
                    .iter()
                    .any(|entry| entry.data_file().partition() != partition)
            {
                return Vec::new();
            }
        }
        manifests.retain(|m| !packed.contains(&m.manifest_path));
        entries
    }

    /// Rewrite current data manifests while removing the requested live files.
    async fn rewrite_existing_manifests_for_removal(&mut self) -> Result<Vec<ManifestFile>> {
        let Some(snapshot) = self.table.metadata().current_snapshot() else {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Cannot remove data files: table has no current snapshot",
            ));
        };
        let manifest_list = self.table.manifest_list_reader(snapshot).load().await?;
        let removed_paths: HashSet<String> = self
            .removed_data_files
            .iter()
            .map(|file| file.file_path.clone())
            .collect();

        let mut result = Vec::with_capacity(manifest_list.entries().len());
        if removed_paths.len() != self.removed_data_files.len() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Duplicate input file path in rewrite",
            ));
        }
        let mut matched = HashSet::with_capacity(removed_paths.len());
        let candidates = self
            .manifest_index
            .as_ref()
            .map(|index| index.candidates(manifest_list.entries(), &removed_paths));
        let mut reads = 0;
        let mut pruned = 0;
        for (i, manifest_file) in manifest_list.entries().iter().enumerate() {
            if !(manifest_file.has_added_files() || manifest_file.has_existing_files()) {
                continue;
            }
            if manifest_file.content != ManifestContentType::Data
                || candidates.as_ref().is_some_and(|c| !c[i])
            {
                result.push(manifest_file.clone());
                pruned += 1;
                continue;
            }
            reads += 1;
            let manifest = manifest_file.load_manifest(self.table.file_io()).await?;
            if let Some(index) = &self.manifest_index {
                index.record(manifest_file, &manifest);
            }
            let touches_removed = manifest
                .entries()
                .iter()
                .any(|entry| entry.is_alive() && removed_paths.contains(entry.file_path()));

            if !touches_removed {
                result.push(manifest_file.clone());
                continue;
            }

            let mut writer = self.new_manifest_writer(ManifestContentType::Data)?;
            let mut wrote_entry = false;
            for entry in manifest.entries() {
                if !entry.is_alive() {
                    continue;
                }
                let data_file = entry.data_file().clone();
                let sequence_number = entry.sequence_number().ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        "Live manifest entry is missing a data sequence number during rewrite",
                    )
                })?;
                let file_sequence_number = entry.file_sequence_number;
                if removed_paths.contains(entry.file_path()) {
                    writer.add_delete_file(data_file, sequence_number, file_sequence_number)?;
                    if !matched.insert(entry.file_path().to_owned()) {
                        return Err(Error::new(
                            ErrorKind::DataInvalid,
                            format!(
                                "Multiple live manifest entries for rewrite input {}",
                                entry.file_path()
                            ),
                        ));
                    }
                } else {
                    let snapshot_id = entry.snapshot_id().ok_or_else(|| {
                        Error::new(
                            ErrorKind::DataInvalid,
                            "Live manifest entry is missing a snapshot id during rewrite",
                        )
                    })?;
                    writer.add_existing_file(
                        data_file,
                        snapshot_id,
                        sequence_number,
                        file_sequence_number,
                    )?;
                }
                wrote_entry = true;
            }
            if wrote_entry {
                result.push(writer.write_manifest_file().await?);
            }
        }

        metrics::counter!("siglake_iceberg_rewrite_manifests_total", "outcome" => "read")
            .increment(reads);
        metrics::counter!("siglake_iceberg_rewrite_manifests_total", "outcome" => "pruned")
            .increment(pruned);
        if matched.len() != self.removed_data_files.len() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Rewrite expected to remove {} files but matched {} live manifest entries; refusing to commit a partial rewrite",
                    self.removed_data_files.len(),
                    matched.len()
                ),
            ));
        }

        Ok(result)
    }

    async fn manifest_file<OP: SnapshotProduceOperation, MP: ManifestProcess>(
        &mut self,
        snapshot_produce_operation: &OP,
        manifest_process: &MP,
    ) -> Result<Vec<ManifestFile>> {
        // Assert current snapshot producer contains new content to add to new snapshot.
        //
        // TODO: Allowing snapshot property setup with no added data files is a workaround.
        // We should clean it up after all necessary actions are supported.
        // For details, please refer to https://github.com/apache/iceberg-rust/issues/1548
        if self.added_data_files.is_empty()
            && self.removed_data_files.is_empty()
            && self.snapshot_properties.is_empty()
        {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added data files, removed data files or snapshot properties found when write a manifest file",
            ));
        }

        let mut manifest_files = if self.removed_data_files.is_empty() {
            snapshot_produce_operation.existing_manifest(self).await?
        } else {
            self.rewrite_existing_manifests_for_removal().await?
        };

        // Process added entries.
        if !self.added_data_files.is_empty() {
            let retained = if self.removed_data_files.is_empty()
                && snapshot_produce_operation.operation() == Operation::Append
                && (self
                    .table
                    .metadata()
                    .properties()
                    .get("siglake.pack-append-manifests")
                    .is_some_and(|v| v == "true")
                    || std::env::var("SIGLAKE_PACK_APPEND_MANIFESTS").is_ok_and(|v| v == "1"))
            {
                self.pack_append_manifests(&mut manifest_files).await
            } else {
                Vec::new()
            };
            let added_manifest = self.write_data_manifest(retained).await?;
            manifest_files.push(added_manifest);
        } else if self.pack_existing && self.removed_data_files.is_empty() {
            let retained = self.pack_append_manifests(&mut manifest_files).await;
            if !retained.is_empty() {
                manifest_files.push(self.write_data_manifest(retained).await?);
            }
        }

        let manifest_files = manifest_process.process_manifests(self, manifest_files);
        Ok(manifest_files)
    }

    // Returns a `Summary` of the current snapshot
    fn summary<OP: SnapshotProduceOperation>(
        &self,
        snapshot_produce_operation: &OP,
    ) -> Result<Summary> {
        let mut summary_collector = SnapshotSummaryCollector::default();
        let table_metadata = self.table.metadata_ref();

        let partition_summary_limit = if let Some(limit) = table_metadata
            .properties()
            .get(TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT)
        {
            if let Ok(limit) = limit.parse::<u64>() {
                limit
            } else {
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT
            }
        } else {
            TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT
        };

        summary_collector.set_partition_summary_limit(partition_summary_limit);

        for data_file in &self.added_data_files {
            summary_collector.add_file(
                data_file,
                table_metadata.current_schema().clone(),
                table_metadata.default_partition_spec().clone(),
            );
        }

        for data_file in &self.removed_data_files {
            summary_collector.remove_file(
                data_file,
                table_metadata.current_schema().clone(),
                table_metadata.default_partition_spec().clone(),
            );
        }

        let previous_snapshot = table_metadata.current_snapshot();

        // User-supplied snapshot properties are applied first, then the computed
        // metrics overwrite any colliding keys. This matches iceberg-java
        // (`SnapshotProducer.summary`), where computed `added-*`/`total-*` values
        // are written after user properties so a user cannot shadow them with a
        // bad (or merely wrong) value that would corrupt the snapshot summary.
        let mut additional_properties = self.snapshot_properties.clone();
        additional_properties.extend(summary_collector.build());

        let summary = Summary {
            operation: snapshot_produce_operation.operation(),
            additional_properties,
        };

        update_snapshot_summaries(summary, previous_snapshot.map(|s| s.summary()), false)
    }

    fn generate_manifest_list_file_path(&self, attempt: i64) -> String {
        format!(
            "{}/{}/snap-{}-{}-{}.{}",
            self.table.metadata().location(),
            META_ROOT_PATH,
            self.snapshot_id,
            attempt,
            self.commit_uuid,
            DataFileFormat::Avro
        )
    }

    /// Finished building the action and return the [`ActionCommit`] to the transaction.
    pub(crate) async fn commit<OP: SnapshotProduceOperation, MP: ManifestProcess>(
        mut self,
        snapshot_produce_operation: OP,
        process: MP,
    ) -> Result<ActionCommit> {
        let manifest_list_path = self.generate_manifest_list_file_path(0);
        let next_seq_num = self.table.metadata().next_sequence_number();
        let first_row_id = self.table.metadata().next_row_id();
        let writer = self
            .table
            .file_io()
            .new_output(manifest_list_path.clone())?
            .writer()
            .await?;
        let mut manifest_list_writer = match self.table.metadata().format_version() {
            FormatVersion::V1 => ManifestListWriter::v1(
                writer,
                self.snapshot_id,
                self.table.metadata().current_snapshot_id(),
            ),
            FormatVersion::V2 => ManifestListWriter::v2(
                writer,
                self.snapshot_id,
                self.table.metadata().current_snapshot_id(),
                next_seq_num,
            ),
            FormatVersion::V3 => ManifestListWriter::v3(
                writer,
                self.snapshot_id,
                self.table.metadata().current_snapshot_id(),
                next_seq_num,
                Some(first_row_id),
            ),
        };

        // Calling self.summary() before self.manifest_file() is important because self.added_data_files
        // will be set to an empty vec after self.manifest_file() returns, resulting in an empty summary
        // being generated.
        let summary = self.summary(&snapshot_produce_operation).map_err(|err| {
            Error::new(ErrorKind::Unexpected, "Failed to create snapshot summary.").with_source(err)
        })?;

        let new_manifests = self
            .manifest_file(&snapshot_produce_operation, &process)
            .await?;

        manifest_list_writer.add_manifests(new_manifests.into_iter())?;
        let writer_next_row_id = manifest_list_writer.next_row_id();
        manifest_list_writer.close().await?;

        let commit_ts = chrono::Utc::now().timestamp_millis();
        let new_snapshot = Snapshot::builder()
            .with_manifest_list(manifest_list_path)
            .with_snapshot_id(self.snapshot_id)
            .with_parent_snapshot_id(self.table.metadata().current_snapshot_id())
            .with_sequence_number(next_seq_num)
            .with_summary(summary)
            .with_schema_id(self.table.metadata().current_schema_id())
            .with_timestamp_ms(commit_ts);

        let new_snapshot = if let Some(writer_next_row_id) = writer_next_row_id {
            let assigned_rows = writer_next_row_id - self.table.metadata().next_row_id();
            new_snapshot
                .with_row_range(first_row_id, assigned_rows)
                .build()
        } else {
            new_snapshot.build()
        };

        let updates = vec![
            TableUpdate::AddSnapshot {
                snapshot: new_snapshot,
            },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: SnapshotReference::new(
                    self.snapshot_id,
                    SnapshotRetention::branch(None, None, None),
                ),
            },
        ];

        let requirements = vec![
            TableRequirement::UuidMatch {
                uuid: self.table.metadata().uuid(),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: self.table.metadata().current_snapshot_id(),
            },
        ];

        Ok(ActionCommit::new(updates, requirements))
    }
}
