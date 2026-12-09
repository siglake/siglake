//! Snapshot-bound copies of small, immutable Iceberg manifest objects.
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};

use crate::Result;
use crate::spec::{
    Manifest, ManifestContentType, ManifestFile, ManifestList, Snapshot, TableMetadata,
};
use crate::table::Table;

pub(crate) const PROPERTY: &str = "siglake.snapshot-manifests.v1";
const MAX_AVRO_BYTES: usize = 128 * 1024;

#[derive(Serialize, Deserialize)]
struct SnapshotManifests {
    table: uuid::Uuid,
    snapshot: i64,
    list_path: String,
    checksum: u32,
    data: String,
}

fn single_data_manifest(list: &ManifestList) -> Option<&ManifestFile> {
    let [file] = list.entries() else { return None };
    (file.content == ManifestContentType::Data && file.key_metadata.is_none()).then_some(file)
}

pub(crate) async fn prepare(table: &Table) -> Result<Option<String>> {
    let metadata = table.metadata();
    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(None);
    };
    if table.encryption_manager().is_some() || snapshot.encryption_key_id().is_some() {
        return Ok(None);
    }
    let input = table.file_io().new_input(snapshot.manifest_list())?;
    let length = input.metadata().await?.size;
    if length == 0 || length > MAX_AVRO_BYTES as u64 {
        return Ok(None);
    }
    let list_bytes = input.reader().await?.read(0..length).await?;
    if list_bytes.len() as u64 != length {
        return Ok(None);
    }
    let list = ManifestList::parse_with_version(&list_bytes, metadata.format_version())?;
    let Some(file) = single_data_manifest(&list) else {
        return Ok(None);
    };
    let Ok(file_len) = usize::try_from(file.manifest_length) else {
        return Ok(None);
    };
    if file_len == 0 || file_len > MAX_AVRO_BYTES - list_bytes.len() {
        return Ok(None);
    }
    let input = table.file_io().new_input(&file.manifest_path)?;
    if input.metadata().await?.size != file_len as u64 {
        return Ok(None);
    }
    let manifest = input.reader().await?.read(0..file_len as u64).await?;
    if manifest.len() != file_len {
        return Ok(None);
    }
    let mut avro = Vec::with_capacity(4 + list_bytes.len() + file_len);
    avro.extend_from_slice(&(list_bytes.len() as u32).to_le_bytes());
    avro.extend_from_slice(&list_bytes);
    avro.extend_from_slice(&manifest);
    let Ok(compressed) = zstd::bulk::compress(&avro, 1) else {
        return Ok(None);
    };
    let property = SnapshotManifests {
        table: metadata.uuid(),
        snapshot: snapshot.snapshot_id(),
        list_path: snapshot.manifest_list().to_owned(),
        checksum: siglake_index::catalog_family::checksum(&compressed),
        data: STANDARD.encode(compressed),
    };
    Ok(serde_json::to_string(&property).ok())
}

pub(crate) fn decode(
    metadata: &TableMetadata,
    snapshot: &Snapshot,
    property: &str,
) -> Option<(ManifestList, String, Manifest)> {
    if property.len() > 2 * MAX_AVRO_BYTES || snapshot.encryption_key_id().is_some() {
        return None;
    }
    let frame: SnapshotManifests = serde_json::from_str(property).ok()?;
    if frame.table != metadata.uuid()
        || frame.snapshot != snapshot.snapshot_id()
        || frame.list_path != snapshot.manifest_list()
    {
        return None;
    }
    let compressed = STANDARD.decode(frame.data).ok()?;
    if siglake_index::catalog_family::checksum(&compressed) != frame.checksum {
        return None;
    }
    let avro = zstd::bulk::decompress(&compressed, MAX_AVRO_BYTES + 4).ok()?;
    let (prefix, payload) = avro.split_at_checked(4)?;
    let (list_bytes, manifest_bytes) =
        payload.split_at_checked(u32::from_le_bytes(prefix.try_into().ok()?) as usize)?;
    let list = ManifestList::parse_with_version(list_bytes, metadata.format_version()).ok()?;
    let descriptor = single_data_manifest(&list)?;
    if usize::try_from(descriptor.manifest_length).ok()? != manifest_bytes.len() {
        return None;
    }
    let manifest = descriptor.parse_manifest(manifest_bytes).ok()?;
    let path = descriptor.manifest_path.clone();
    Some((list, path, manifest))
}
