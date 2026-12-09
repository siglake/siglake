//! Atomic, source-identified publication of mapped Arrow IPC units.

pub mod parquet_packet;
mod parquet_projection;
mod parquet_source;
mod stream;
pub use parquet_source::ParquetSource;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use arrow::buffer::Buffer;
use arrow::compute::concat_batches;
use arrow::ipc::reader::{read_footer_length, FileDecoder};
use arrow_array::{Array, RecordBatch, StringArray};
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD_NO_PAD, Engine};
use futures::future::try_join_all;
use iceberg::table::Table;
use iceberg::transaction::{ActionCommit, TransactionAction};
use iceberg::{Error, ErrorKind, TableRequirement, TableUpdate};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use siglake_core::index_config::{
    validate_index_id, FieldType, IndexConfig, DOC_MAPPING_PROPERTY_KEY,
};
use uuid::Uuid;

use super::IcebergContext;
use crate::index_manager::index_config_from_table;

pub const MAX_UNIT_BYTES: usize = 128 * 1024 * 1024;
/// Largest compressed Parquet file target accepted by streaming file publication.
pub const MAX_FILE_TARGET_MIB: u64 = 2048;
pub const MAX_COMMIT_BYTES: usize = 1024 * 1024 * 1024;
const MAX_UNITS: usize = 1024;
const MAX_RECEIPT_PAGE_BYTES: usize = 4 * 1024 * 1024;
// 256 shards keep the total embedded payload in a table version below 128 KiB.
const INLINE_RECEIPT_BYTES: usize = 512;
const INLINE_RECEIPT_PREFIX: &str = "inline:";
const COMPRESSED_INLINE_PREFIX: &str = "z1:";
const PACKED_RECEIPT_PREFIX: &str = "p1:";
// Even when all 256 roots fill, they add at most 512 KiB to table metadata.
const INLINE_ENCODED_LIMIT: usize = 2048;
const INLINE_DECODED_LIMIT: usize = 16 * 1024;

pub struct BulkUnit {
    pub name: String,
    pub ipc: Vec<u8>,
}

#[derive(Debug, Serialize, Deserialize, utoipa::ToSchema)]
pub struct BulkAck {
    pub table_uuid: Uuid,
    pub units: usize,
    pub rows: u64,
    pub appended_rows: u64,
}

/// Each shard property holds a small receipt page or points to its immutable object.
/// At most 256 roots accumulate irrespective of the number of acknowledged
/// units. Snapshot expiration and WAL-claim pruning do not remove the roots.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    digest: String,
    rows: u64,
}

type Page = BTreeMap<String, Receipt>;
type Shards = BTreeMap<String, Page>;

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn unit_key(source: &str, name: &str) -> String {
    let mut hash = Sha256::new();
    hash.update((source.len() as u64).to_be_bytes());
    hash.update(source.as_bytes());
    hash.update(name.as_bytes());
    format!("{:x}", hash.finalize())
}

fn property(shard: &str) -> String {
    format!("siglake.bulk.receipts.v1.{shard}")
}

fn object_path(table: &Table, pointer: &str) -> String {
    format!(
        "{}/bulk-receipts/v1/{}/{pointer}.json",
        table.metadata().location().trim_end_matches('/'),
        table.metadata().uuid()
    )
}

fn pack_path(table: &Table, id: Uuid) -> String {
    format!(
        "{}/bulk-receipts/v2/{}/{id}.pack",
        table.metadata().location().trim_end_matches('/'),
        table.metadata().uuid()
    )
}

fn compact_inline(json: &[u8]) -> Result<Option<String>> {
    if json.len() > INLINE_DECODED_LIMIT {
        return Ok(None);
    }
    let compressed = zstd::bulk::compress(json, 1)?;
    let encoded = STANDARD_NO_PAD.encode(compressed);
    Ok((encoded.len() <= INLINE_ENCODED_LIMIT)
        .then(|| format!("{COMPRESSED_INLINE_PREFIX}{encoded}")))
}

async fn packed_page(table: &Table, pointer: &str) -> Result<Page> {
    let fields: Vec<_> = pointer.split(':').collect();
    let [id, offset, length, digest] = fields[..] else {
        anyhow::bail!("invalid packed bulk receipt pointer")
    };
    let id = Uuid::parse_str(id)?;
    let offset = offset.parse::<u64>()?;
    let length = length.parse::<u64>()?;
    let end = offset
        .checked_add(length)
        .context("bulk receipt pack offset overflow")?;
    ensure!(
        length > 0
            && length <= MAX_RECEIPT_PAGE_BYTES as u64
            && end <= 256 * MAX_RECEIPT_PAGE_BYTES as u64
            && digest.len() == 64
            && digest.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid packed bulk receipt bounds"
    );
    let range = table
        .file_io()
        .new_input(pack_path(table, id))?
        .reader()
        .await?
        .read(offset..end)
        .await?;
    ensure!(
        range.len() as u64 == length && sha(&range) == digest,
        "packed bulk receipt integrity check failed"
    );
    Ok(serde_json::from_slice(&range)?)
}

async fn read_page(table: &Table, shard: &str) -> Result<Page> {
    let Some(pointer) = table.metadata().properties().get(&property(shard)) else {
        return Ok(Page::new());
    };
    if let Some(json) = pointer.strip_prefix(INLINE_RECEIPT_PREFIX) {
        ensure!(
            json.len() <= INLINE_RECEIPT_BYTES,
            "oversize inline bulk receipt page"
        );
        return Ok(serde_json::from_str(json)?);
    }
    if let Some(encoded) = pointer.strip_prefix(COMPRESSED_INLINE_PREFIX) {
        ensure!(
            encoded.len() <= INLINE_ENCODED_LIMIT,
            "oversize compressed bulk receipt page"
        );
        let json = zstd::bulk::decompress(&STANDARD_NO_PAD.decode(encoded)?, INLINE_DECODED_LIMIT)?;
        return Ok(serde_json::from_slice(&json)?);
    }
    if let Some(packed) = pointer.strip_prefix(PACKED_RECEIPT_PREFIX) {
        return packed_page(table, packed).await;
    }
    let (id, digest) = pointer
        .split_once('.')
        .context("invalid bulk receipt pointer")?;
    ensure!(
        Uuid::parse_str(id).is_ok()
            && digest.len() == 64
            && digest.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid bulk receipt pointer"
    );
    let bytes = table
        .file_io()
        .new_input(object_path(table, pointer))?
        .read()
        .await?;
    ensure!(
        bytes.len() <= MAX_RECEIPT_PAGE_BYTES && sha(&bytes) == digest,
        "bulk receipt page integrity check failed"
    );
    Ok(serde_json::from_slice(&bytes)?)
}

async fn pages<'a>(table: &Table, keys: impl Iterator<Item = &'a str>) -> Result<Shards> {
    let unique = keys
        .map(|key| &key[..2])
        .collect::<std::collections::BTreeSet<_>>();
    Ok(try_join_all(unique.into_iter().map(|shard| async move {
        Ok::<_, anyhow::Error>((shard.to_string(), read_page(table, shard).await?))
    }))
    .await?
    .into_iter()
    .collect())
}

#[derive(Clone)]
struct PublishReceipts {
    units: BTreeMap<String, Receipt>,
    mapping: String,
    schema_id: i32,
    promoted: [Option<String>; 3],
}

fn promotion_properties(table: &Table) -> [Option<String>; 3] {
    [
        siglake_core::PROMOTED_PROPERTY_KEY,
        siglake_core::PROMOTED_PROPERTY_V2_KEY,
        siglake_core::PROMOTED_PROPERTY_V3_KEY,
    ]
    .map(|k| table.metadata().properties().get(k).cloned())
}

impl PublishReceipts {
    async fn updates(&self, table: &Table) -> Result<HashMap<String, String>> {
        ensure!(
            table.metadata().current_schema_id() == self.schema_id
                && table.metadata().properties().get(DOC_MAPPING_PROPERTY_KEY)
                    == Some(&self.mapping)
                && promotion_properties(table) == self.promoted,
            "index schema or mapping changed during bulk publication"
        );
        let mut shards = pages(table, self.units.keys().map(String::as_str)).await?;
        for (key, receipt) in &self.units {
            let page = shards
                .get_mut(&key[..2])
                .expect("loaded all requested shards");
            ensure!(
                !page.contains_key(key),
                "bulk unit was concurrently committed"
            );
            page.insert(key.clone(), receipt.clone());
        }
        let mut updates = HashMap::new();
        let pack_id = Uuid::new_v4();
        let mut pack: Option<Box<dyn iceberg::io::FileWrite>> = None;
        let mut offset = 0usize;
        for (shard, page) in shards {
            let json = serde_json::to_string(&page)?;
            let pointer = if json.len() <= INLINE_RECEIPT_BYTES {
                format!("{INLINE_RECEIPT_PREFIX}{json}")
            } else if let Some(pointer) = compact_inline(json.as_bytes())? {
                pointer
            } else {
                let bytes = json.into_bytes();
                ensure!(
                    bytes.len() <= MAX_RECEIPT_PAGE_BYTES,
                    "bulk receipt shard exceeds its size limit"
                );
                if pack.is_none() {
                    pack = Some(
                        table
                            .file_io()
                            .new_output(pack_path(table, pack_id))?
                            .writer()
                            .await?,
                    );
                }
                let pointer = format!(
                    "{PACKED_RECEIPT_PREFIX}{pack_id}:{offset}:{}:{}",
                    bytes.len(),
                    sha(&bytes)
                );
                offset += bytes.len();
                pack.as_mut()
                    .expect("opened receipt pack")
                    .write(bytes.into())
                    .await?;
                pointer
            };
            updates.insert(property(&shard), pointer);
        }
        if let Some(mut pack) = pack {
            pack.close().await?;
        }
        Ok(updates)
    }
}

impl super::AppendProof for PublishReceipts {
    fn coordinates_bulk_publication(&self) -> bool {
        true
    }
}

/// Order independent bulk publishers after their data files and postings exist.
/// Cancellation rolls back this transaction and releases its table-scoped lock.
pub(super) async fn lock_publication(
    pool: &sqlx::PgPool,
    table_uuid: uuid::Uuid,
) -> Result<sqlx::Transaction<'static, sqlx::Postgres>> {
    let mut transaction = pool.begin().await.context("begin bulk publication guard")?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(table_uuid.to_string())
        .execute(&mut *transaction)
        .await
        .context("acquire bulk table publication guard")?;
    Ok(transaction)
}

#[async_trait]
impl TransactionAction for PublishReceipts {
    async fn commit(self: Arc<Self>, table: &Table) -> iceberg::Result<ActionCommit> {
        let updates = self.updates(table).await.map_err(|err| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("bulk receipt publication: {err:#}"),
            )
        })?;
        Ok(ActionCommit::new(
            vec![TableUpdate::SetProperties { updates }],
            vec![
                TableRequirement::UuidMatch {
                    uuid: table.metadata().uuid(),
                },
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: self.schema_id,
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: "main".into(),
                    snapshot_id: table.metadata().current_snapshot_id(),
                },
            ],
        ))
    }
}

/// Check physical block bounds before the IPC reader allocates any buffers.
/// Mapped fields are scalar or UTF-8. Dictionaries and compression need a
/// separate decoded-memory admission contract.
fn checked_footer(ipc: &[u8]) -> Result<arrow::ipc::Footer<'_>> {
    let tail = ipc.len().checked_sub(10).context("truncated IPC file")?;
    let len = read_footer_length(ipc[tail..].try_into()?)?;
    let start = tail.checked_sub(len).context("invalid IPC footer length")?;
    let footer = arrow::ipc::root_as_footer(&ipc[start..tail])
        .map_err(|err| anyhow::anyhow!("invalid IPC footer: {err:?}"))?;
    let fields = footer.schema().context("missing IPC schema")?;
    ensure!(
        fields.endianness().equals_to_target_endianness(),
        "IPC source endianness differs from the target"
    );
    ensure!(
        footer.dictionaries().is_none_or(|v| v.is_empty()),
        "dictionary IPC units must be decoded before import"
    );
    let blocks = footer
        .recordBatches()
        .context("missing IPC record batches")?;
    ensure!(
        !blocks.is_empty() && blocks.len() <= 4096,
        "expected 1 to 4096 IPC record batches per unit"
    );
    let mut previous_end = 0usize;
    let mut rows = 0i64;
    for block in blocks {
        let offset = usize::try_from(block.offset())?;
        let metadata = usize::try_from(block.metaDataLength())?;
        let header_end = offset
            .checked_add(metadata)
            .context("invalid IPC block offset")?;
        let end = header_end
            .checked_add(usize::try_from(block.bodyLength())?)
            .context("invalid IPC body length")?;
        ensure!(
            offset >= previous_end && end <= start,
            "overlapping or truncated IPC block"
        );
        let header = &ipc[offset..header_end];
        let prefix = if header.starts_with(&[255; 4]) { 8 } else { 4 };
        let message =
            arrow::ipc::root_as_message(header.get(prefix..).context("truncated IPC metadata")?)
                .map_err(|err| anyhow::anyhow!("invalid IPC block header: {err:?}"))?;
        let batch = message
            .header_as_record_batch()
            .context("expected IPC record batch")?;
        ensure!(
            batch.compression().is_none(),
            "expected uncompressed IPC unit"
        );
        ensure!(batch.length() >= 0, "negative IPC row count");
        rows = rows
            .checked_add(batch.length())
            .context("invalid IPC row count")?;
        ensure!(rows <= 16_777_216, "too many rows in one IPC unit");
        previous_end = end;
    }
    ensure!(rows > 0, "empty IPC unit");
    Ok(footer)
}

/// Verify independent string values, including repeated external input. Reuse
/// a validated value only after exact byte equality. The set borrows from one
/// batch and has a fixed entry limit, even for a high-cardinality JSON field.
fn validate_json_values(column: &StringArray, name: &str) -> Result<()> {
    const MAX_CACHED_VALUES: usize = 1024;
    let mut checked = datafusion::common::HashSet::<&str>::default();
    let mut previous = None;
    for value in column.iter().flatten() {
        if previous == Some(value) {
            continue;
        }
        previous = Some(value);
        let cache = value.len() >= 64;
        if cache && checked.contains(value) {
            continue;
        }
        serde_json::from_str::<serde::de::IgnoredAny>(value)
            .with_context(|| format!("invalid JSON in field {name}"))?;
        if cache && checked.len() < MAX_CACHED_VALUES {
            checked.insert(value);
        }
    }
    Ok(())
}

fn decode_unit(ipc: &Buffer, schema: &SchemaRef, config: &IndexConfig) -> Result<Vec<RecordBatch>> {
    let footer = checked_footer(ipc)?;
    let fields = arrow::ipc::convert::fb_to_schema(footer.schema().expect("validated IPC schema"));
    ensure!(
        fields.fields().len() == schema.fields().len(),
        "IPC field count differs from the index mapping"
    );
    for (got, want) in fields.fields().iter().zip(schema.fields()) {
        ensure!(
            got.name() == want.name() && got.data_type() == want.data_type(),
            "expected field {} ({}) but received {} ({})",
            want.name(),
            want.data_type(),
            got.name(),
            got.data_type()
        );
    }
    let decoder = FileDecoder::new(Arc::new(fields), footer.version());
    footer
        .recordBatches()
        .expect("validated IPC record batches")
        .iter()
        .map(|block| {
            // The immutable input owns these bytes through retries and any
            // array views. Bounds and row counts were checked above. The
            // decoder retains its normal validation and alignment handling.
            let length = block.metaDataLength() as usize + block.bodyLength() as usize;
            let data = ipc.slice_with_length(block.offset() as usize, length);
            let batch = decoder
                .read_record_batch(block, &data)?
                .context("expected IPC record batch")?;
            for (i, field) in schema.fields().iter().enumerate() {
                let residual = i == config.doc_mapping.field_mappings.len();
                if residual
                    || config
                        .doc_mapping
                        .field_mappings
                        .get(i)
                        .is_some_and(|field| matches!(field.field_type, FieldType::Json))
                {
                    let column = batch
                        .column(i)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .context("expected a JSON string column")?;
                    if residual
                        && config.doc_mapping.mode
                            == siglake_core::index_config::MappingMode::Lenient
                    {
                        ensure!(
                            column.null_count() == batch.num_rows(),
                            "lenient mapping requires a null residual column"
                        );
                    }
                    validate_json_values(column, field.name())?;
                }
            }
            // Reattach the canonical field IDs and check required fields for nulls.
            Ok(RecordBatch::try_new(
                schema.clone(),
                batch.columns().to_vec(),
            )?)
        })
        .collect()
}

struct Input {
    key: String,
    digest: String,
    name: String,
    ipc: Buffer,
}

impl IcebergContext {
    pub async fn describe_bulk_target(&self, index: &str) -> Result<(Uuid, IndexConfig)> {
        validate_index_id(index)?;
        let table = self
            .load_append_target(&self.index_table_ident(index), None)
            .await?;
        ensure!(
            table
                .metadata()
                .properties()
                .contains_key(DOC_MAPPING_PROPERTY_KEY),
            "bulk import requires a mapped index"
        );
        let config = index_config_from_table(index, &table)?.context("missing index mapping")?;
        Ok((table.metadata().uuid(), config))
    }

    /// Each IPC unit is immutable within a named source and table incarnation.
    /// Groups may be resized or retried after a lost acknowledgement.
    pub async fn append_bulk_units(
        &self,
        index: &str,
        table_uuid: Uuid,
        source: &str,
        units: Vec<BulkUnit>,
    ) -> Result<BulkAck> {
        validate_index_id(index)?;
        ensure!(
            !source.is_empty() && source.len() <= 1024,
            "source must be 1 to 1024 bytes"
        );
        ensure!(
            !units.is_empty() && units.len() <= MAX_UNITS,
            "expected 1 to {MAX_UNITS} bulk units"
        );
        let mut inputs = Vec::new();
        let mut seen = HashMap::new();
        let mut total = 0usize;
        for unit in units {
            ensure!(
                !unit.name.is_empty() && unit.name.len() <= 1024,
                "invalid bulk unit name"
            );
            ensure!(
                unit.ipc.len() <= MAX_UNIT_BYTES,
                "IPC unit exceeds {MAX_UNIT_BYTES} bytes"
            );
            total = total
                .checked_add(unit.ipc.len())
                .context("bulk size overflow")?;
            ensure!(
                total <= MAX_COMMIT_BYTES,
                "bulk group exceeds {MAX_COMMIT_BYTES} bytes"
            );
            let key = unit_key(source, &unit.name);
            let digest = sha(&unit.ipc);
            if let Some(existing) = seen.insert(key.clone(), digest.clone()) {
                ensure!(
                    existing == digest,
                    "duplicate unit name with differing payloads: {}",
                    unit.name
                );
            } else {
                inputs.push(Input {
                    key,
                    digest,
                    name: unit.name,
                    ipc: Buffer::from_vec(unit.ipc),
                });
            }
        }
        let ident = self.index_table_ident(index);
        let uuid = table_uuid.to_string();
        let mut previous_pending = inputs.len() + 1;
        let mut last_error = None;
        loop {
            let table = self.load_append_target(&ident, Some(&uuid)).await?;
            let pages = pages(&table, inputs.iter().map(|input| input.key.as_str())).await?;
            let mut ack = BulkAck {
                table_uuid,
                units: inputs.len(),
                rows: 0,
                appended_rows: 0,
            };
            let mut pending = Vec::new();
            for input in &inputs {
                let receipt = pages
                    .get(&input.key[..2])
                    .and_then(|page| page.get(&input.key));
                match receipt {
                    Some(receipt) => {
                        ensure!(
                            receipt.digest == input.digest,
                            "different payload for committed source unit {}",
                            input.name
                        );
                        ack.rows += receipt.rows;
                    }
                    None => pending.push(input),
                }
            }
            if pending.is_empty() {
                return Ok(ack);
            }
            // A competing writer may publish part of this group. Rebuild the
            // append only when a newly recorded receipt proves forward progress.
            if pending.len() >= previous_pending {
                return Err(last_error.expect("retried after a failed append"));
            }
            previous_pending = pending.len();
            let mapping = table
                .metadata()
                .properties()
                .get(DOC_MAPPING_PROPERTY_KEY)
                .context("bulk import requires a mapped index")?
                .clone();
            let config =
                index_config_from_table(index, &table)?.context("missing index mapping")?;
            let schema = config.to_arrow_schema();
            let mut batches = Vec::new();
            let mut receipts = BTreeMap::new();
            for input in pending {
                let decoded = decode_unit(&input.ipc, &schema, &config)
                    .with_context(|| format!("decode bulk unit {}", input.name))?;
                let rows = decoded.iter().map(|b| b.num_rows() as u64).sum::<u64>();
                ack.rows += rows;
                ack.appended_rows += rows;
                receipts.insert(
                    input.key.clone(),
                    Receipt {
                        digest: input.digest.clone(),
                        rows,
                    },
                );
                batches.extend(decoded);
            }
            let batch = if batches.len() == 1 {
                batches.pop().unwrap()
            } else {
                concat_batches(&schema, &batches)?
            };
            drop(batches);
            let bloom = super::index_bloom_columns(&config);
            let bloom = bloom.iter().map(String::as_str).collect::<Vec<_>>();
            let proof = PublishReceipts {
                units: receipts,
                mapping,
                schema_id: table.metadata().current_schema_id(),
                promoted: promotion_properties(&table),
            };
            match self
                .append_to_loaded_table(
                    table,
                    batch,
                    &bloom,
                    HashMap::new(),
                    None,
                    proof,
                    Some(siglake_core::ATTR_EXTRACTOR_VERSION),
                    None,
                )
                .await
            {
                Ok(_) => return Ok(ack),
                Err(err) => last_error = Some(err),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::ipc::writer::FileWriter;
    use arrow_array::{ArrayRef, TimestampMicrosecondArray};

    #[tokio::test]
    #[ignore = "requires live PostgreSQL"]
    async fn bulk_publication_lock_is_table_scoped_and_released_on_cancellation() -> Result<()> {
        use std::time::Duration;
        use tokio::time::timeout;

        let uri = std::env::var("SIGLAKE_TEST_JOBS_POSTGRES_URI")?;
        let pool = sqlx::PgPool::connect(&uri).await?;
        let other_process = sqlx::PgPool::connect(&uri).await?;
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let held = lock_publication(&pool, first).await?;
        let unrelated = timeout(
            Duration::from_secs(3),
            lock_publication(&other_process, second),
        )
        .await??;

        let mut blocked = Box::pin(lock_publication(&other_process, first));
        assert!(timeout(Duration::from_millis(100), &mut blocked)
            .await
            .is_err());
        drop(held);
        let acquired = timeout(Duration::from_secs(3), blocked).await??;
        drop(acquired);
        drop(unrelated);
        Ok(())
    }

    #[test]
    fn repeated_json_still_validates_every_distinct_value_after_the_cache_fills() {
        let prefix = "x".repeat(80);
        let first = format!(r#"{{"field":"{prefix}"}}"#);
        let mut values = vec![
            Some(first.clone()),
            None,
            Some("[]".into()),
            Some(first.clone()),
        ];
        for n in 0..1600 {
            values.push(Some(format!(r#"{{"field":"{prefix}","n":{n}}}"#)));
        }
        values.push(Some(first.clone()));
        validate_json_values(&StringArray::from(values.clone()), "payload").unwrap();
        let mut broken = first;
        broken.pop();
        broken.push(']');
        values.push(Some(broken));
        let error = validate_json_values(&StringArray::from(values), "payload").unwrap_err();
        assert!(error.to_string().contains("invalid JSON in field payload"));
    }

    #[test]
    fn decoded_payload_shares_input_storage_and_handles_unaligned_blocks() -> Result<()> {
        let config: IndexConfig = serde_json::from_value(serde_json::json!({
            "index_id": "records",
            "doc_mapping": {
                "mode": "strict", "timestamp_field": "Timestamp",
                "field_mappings": [
                    {"name":"Timestamp","type":"datetime","required":true},
                    {"name":"Body","type":"text","required":true}
                ]
            }
        }))?;
        let schema = config.to_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![42]).with_timezone("+00:00"))
                    as ArrayRef,
                Arc::new(StringArray::from(vec!["immutable text"])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )?;
        let mut writer = FileWriter::try_new(Vec::new(), &schema)?;
        writer.write(&batch)?;
        let bytes = writer.into_inner()?;
        for offset in [0, 1] {
            let mut owned = vec![0; offset];
            owned.extend_from_slice(&bytes);
            let ipc = Buffer::from_vec(owned).slice(offset);
            let address = ipc.as_ptr() as usize;
            let decoded = decode_unit(&ipc, &schema, &config)?;
            assert_eq!(decoded.as_slice(), std::slice::from_ref(&batch));
            let body = decoded[0]
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert!((address..address + ipc.len()).contains(&(body.value_data().as_ptr() as usize)));
        }
        Ok(())
    }
}
