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

use std::collections::HashMap;
use std::sync::Arc;

use futures::stream::BoxStream;
use serde::{Deserialize, Serialize, Serializer};
use typed_builder::TypedBuilder;

use crate::Result;
use crate::expr::BoundPredicate;
use crate::spec::{
    DataContentType, DataFileFormat, ManifestEntryRef, NameMapping, PartitionSpec, Schema,
    SchemaRef, Struct,
};

/// A stream of [`FileScanTask`].
pub type FileScanTaskStream = BoxStream<'static, Result<FileScanTask>>;

/// Statistics-table metadata for one blob candidate attached to a file scan task.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StatisticsBlobReference {
    /// Statistics file path containing the candidate blob.
    pub statistics_path: String,
    /// Committed object and footer lengths for a range read of the immutable footer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_extent: Option<(u64, u64)>,
    /// Blob type recorded in table metadata.
    pub blob_type: String,
    /// Blob properties used for data-file and column matching.
    pub properties: Arc<HashMap<String, String>>,
}

/// Serialization helper that always returns NotImplementedError.
/// Used for fields that should not be serialized but we want to be explicit about it.
fn serialize_not_implemented<S, T>(_: &T, _: S) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    Err(serde::ser::Error::custom(
        "Serialization not implemented for this field",
    ))
}

/// Deserialization helper that always returns NotImplementedError.
/// Used for fields that should not be deserialized but we want to be explicit about it.
fn deserialize_not_implemented<'de, D, T>(_: D) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Err(serde::de::Error::custom(
        "Deserialization not implemented for this field",
    ))
}

/// Conservative manifest bounds shared with a selected-row reader.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ScanFieldBounds {
    /// Closed endpoints in the source timestamp unit.
    Time {
        /// Iceberg field identity.
        id: i32,
        /// Inclusive lower endpoint.
        min: i64,
        /// Inclusive upper endpoint.
        max: i64,
        /// Nanoseconds represented by one source integer unit.
        nanos_per_unit: u32,
        /// The manifest explicitly records zero nulls.
        no_nulls: bool,
    },
    /// Every non-null source value equals this UTF-8 literal.
    Text {
        /// Iceberg field identity.
        id: i32,
        /// The single non-null value proven by both endpoints.
        value: String,
        /// The manifest explicitly records zero nulls.
        no_nulls: bool,
    },
}

impl ScanFieldBounds {
    pub(crate) fn from_data_file(file: &crate::spec::DataFile) -> Vec<Self> {
        use crate::spec::{PrimitiveLiteral as V, PrimitiveType as T};
        file.lower_bounds()
            .iter()
            .filter_map(|(&id, low)| {
                let high = file.upper_bounds().get(&id)?;
                if low.data_type() != high.data_type() {
                    return None;
                }
                let no_nulls = file.null_value_counts().get(&id) == Some(&0);
                match (low.data_type(), low.literal(), high.literal()) {
                    (
                        T::Timestamp | T::Timestamptz | T::TimestampNs | T::TimestamptzNs,
                        V::Long(min),
                        V::Long(max),
                    ) if min <= max => {
                        let nanos_per_unit =
                            if matches!(low.data_type(), T::Timestamp | T::Timestamptz) {
                                1000
                            } else {
                                1
                            };
                        Some(Self::Time {
                            id,
                            min: *min,
                            max: *max,
                            nanos_per_unit,
                            no_nulls,
                        })
                    }
                    (T::String, V::String(low), V::String(high))
                        if low == high && low.len() <= 128 =>
                    {
                        Some(Self::Text {
                            id,
                            value: low.clone(),
                            no_nulls,
                        })
                    }
                    _ => None,
                }
            })
            .collect()
    }
}

/// A task to scan part of file.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, TypedBuilder)]
#[builder(field_defaults(setter(prefix = "with_")))]
pub struct FileScanTask {
    /// The total size of the data file in bytes, from the manifest entry.
    /// Used to skip a stat/HEAD request when reading Parquet footers.
    pub file_size_in_bytes: u64,
    /// The start offset of the file to scan.
    pub start: u64,
    /// The length of the file to scan.
    pub length: u64,
    /// The number of records in the file to scan.
    ///
    /// This is an optional field, and only available if we are
    /// reading the entire data file.
    #[builder(default)]
    pub record_count: Option<u64>,

    /// The data file path corresponding to the task.
    pub data_file_path: String,

    /// The format of the file to scan.
    pub data_file_format: DataFileFormat,

    /// The schema of the file to scan.
    pub schema: SchemaRef,
    /// The field ids to project.
    pub project_field_ids: Vec<i32>,
    /// The predicate to filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[builder(default)]
    pub predicate: Option<BoundPredicate>,

    /// The list of delete files that may need to be applied to this data file
    #[builder(default)]
    pub deletes: Vec<FileScanTaskDeleteFile>,

    /// Partition data from the manifest entry, used to identify which columns can use
    /// constant values from partition metadata vs. reading from the data file.
    /// Per the Iceberg spec, only identity-transformed partition fields should use constants.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(serialize_with = "serialize_not_implemented")]
    #[serde(deserialize_with = "deserialize_not_implemented")]
    #[builder(default)]
    pub partition: Option<Struct>,

    /// The partition spec for this file, used to distinguish identity transforms
    /// (which use partition metadata constants) from non-identity transforms like
    /// bucket/truncate (which must read source columns from the data file).
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(serialize_with = "serialize_not_implemented")]
    #[serde(deserialize_with = "deserialize_not_implemented")]
    #[builder(default)]
    pub partition_spec: Option<Arc<PartitionSpec>>,

    /// Name mapping from table metadata (property: schema.name-mapping.default),
    /// used to resolve field IDs from column names when Parquet files lack field IDs
    /// or have field ID conflicts.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(serialize_with = "serialize_not_implemented")]
    #[serde(deserialize_with = "deserialize_not_implemented")]
    #[builder(default)]
    pub name_mapping: Option<Arc<NameMapping>>,

    /// Whether this scan task should treat column names as case-sensitive when binding predicates.
    pub case_sensitive: bool,

    /// Bounds retained for source files with full-word positions, including
    /// exact null coverage when the immutable manifest provides it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[builder(default)]
    pub field_bounds: Vec<ScanFieldBounds>,

    /// Candidate statistics blobs for this data file, derived during planning.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[builder(default)]
    pub statistics_blobs: Vec<StatisticsBlobReference>,
}

impl FileScanTask {
    /// Returns the data file path of this file scan task.
    pub fn data_file_path(&self) -> &str {
        &self.data_file_path
    }

    /// Returns the project field id of this file scan task.
    pub fn project_field_ids(&self) -> &[i32] {
        &self.project_field_ids
    }

    /// Returns the predicate of this file scan task.
    pub fn predicate(&self) -> Option<&BoundPredicate> {
        self.predicate.as_ref()
    }

    /// Returns the schema of this file scan task as a reference
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Returns the schema of this file scan task as a SchemaRef
    pub fn schema_ref(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[derive(Debug)]
pub(crate) struct DeleteFileContext {
    pub(crate) manifest_entry: ManifestEntryRef,
    pub(crate) partition_spec_id: i32,
}

impl From<&DeleteFileContext> for FileScanTaskDeleteFile {
    fn from(ctx: &DeleteFileContext) -> Self {
        FileScanTaskDeleteFile::builder()
            .with_file_path(ctx.manifest_entry.file_path().to_string())
            .with_file_size_in_bytes(ctx.manifest_entry.file_size_in_bytes())
            .with_file_type(ctx.manifest_entry.content_type())
            .with_partition_spec_id(ctx.partition_spec_id)
            .with_equality_ids(ctx.manifest_entry.data_file.equality_ids.clone())
            .build()
    }
}

/// A task to scan part of file.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, TypedBuilder)]
#[builder(field_defaults(setter(prefix = "with_")))]
pub struct FileScanTaskDeleteFile {
    /// The delete file path
    pub file_path: String,

    /// The total size of the delete file in bytes, from the manifest entry.
    pub file_size_in_bytes: u64,

    /// delete file type
    pub file_type: DataContentType,

    /// partition id
    pub partition_spec_id: i32,

    /// equality ids for equality deletes (null for anything other than equality-deletes)
    #[builder(default)]
    pub equality_ids: Option<Vec<i32>>,
}
