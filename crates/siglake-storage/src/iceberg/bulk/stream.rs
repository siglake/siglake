//! Publish long runs of mapped IPC without materializing an entire Parquet file's input.
use super::{
    decode_unit, pages, promotion_properties, sha, unit_key, BulkAck, BulkUnit, PublishReceipts,
    Receipt, MAX_COMMIT_BYTES, MAX_UNITS, MAX_UNIT_BYTES,
};
use crate::iceberg::*;
use crate::index_manager::index_config_from_table;
use anyhow::ensure;
use arrow::row::{OwnedRow, RowConverter, SortField as ArrowSortField};
use iceberg::spec::PartitionKey;
use iceberg::writer::base_writer::data_file_writer::DataFileWriter;
use iceberg::writer::CurrentFileStatus;
use siglake_core::index_config::{validate_index_id, DOC_MAPPING_PROPERTY_KEY};
use std::io::Read;
use std::path::PathBuf;

// Fetch only the shards the next input window might consume.
const RECEIPT_LOOKAHEAD: usize = 16;
const MAX_FINISHED_INDEX_BYTES: usize = 128 * 1024 * 1024;
const MAX_OPEN_INDEX_BYTES: usize = 384 * 1024 * 1024;
const MAX_FILE_TARGET: usize = 1024 * 1024 * 1024;

// Source bytes bound transaction replay work even when the input compresses
// almost entirely. The writer retains at most one admitted IPC unit at a time.
fn max_staged_input(target: usize) -> u64 {
    (16 * 1024 * 1024 * 1024u64).max((target as u64) * 32)
}

type Writer =
    DataFileWriter<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

struct OpenRun {
    writer: Writer,
    partition: Option<PartitionKey>,
    last_key: Option<OwnedRow>,
}

struct StreamWriter<'a> {
    ice: &'a IcebergContext,
    table: &'a Table,
    promoted: Vec<siglake_core::PromotedColumn>,
    schema: SchemaRef,
    bloom: Vec<String>,
    group_columns: Vec<String>,
    indexed: bool,
    index_columns: Vec<SegmentedIndexColumn>,
    sink: Arc<SegmentedIndexSink>,
    sort_columns: Vec<usize>,
    key_converter: Option<RowConverter>,
    splitter: Option<RecordBatchPartitionSplitter>,
    run: Option<OpenRun>,
    files: Vec<DataFile>,
    closed_bytes: usize,
    index_blobs: Vec<SegmentedIndexBlob>,
    finished_index_bytes: usize,
    aggregates: PendingSideAggDeltas,
    exact: FileGroupCounts,
    sketches: GroupCountSketches,
    rows: u64,
}

impl<'a> StreamWriter<'a> {
    fn new(ice: &'a IcebergContext, table: &'a Table, config: &IndexConfig) -> Result<Self> {
        let schema = Arc::new(iceberg::arrow::schema_to_arrow_schema(
            table.metadata().current_schema(),
        )?);
        let promoted = ice.promoted_for_table(table);
        let mut bloom = index_bloom_columns(config);
        for col in &promoted {
            if col.ty == siglake_core::PromotedType::Utf8 && !bloom.contains(&col.name) {
                bloom.push(col.name.clone());
            }
        }
        let refs = bloom.iter().map(String::as_str).collect::<Vec<_>>();
        let group_columns = group_count_columns_for(&schema, &refs);
        let indexed = index_at_flush_for_table(table, ice.index_at_flush());
        let index_columns = if indexed {
            segmented_index_columns_for_table(table, &schema, ice.inverted_index_enabled())?
        } else {
            Vec::new()
        };
        let columns = table_sort_columns(table, &schema);
        let fields = columns
            .iter()
            .map(|&(i, descending, nulls_first)| {
                ArrowSortField::new_with_options(
                    schema.field(i).data_type().clone(),
                    SortOptions {
                        descending,
                        nulls_first,
                    },
                )
            })
            .collect::<Vec<_>>();
        let key_converter = (!fields.is_empty())
            .then(|| RowConverter::new(fields))
            .transpose()?;
        let spec = table.metadata().default_partition_spec();
        let splitter = (!spec.is_unpartitioned())
            .then(|| {
                RecordBatchPartitionSplitter::try_new_with_computed_values(
                    table.metadata().current_schema().clone(),
                    spec.clone(),
                )
            })
            .transpose()?;
        Ok(Self {
            ice,
            table,
            promoted,
            schema,
            bloom,
            group_columns,
            indexed,
            index_columns,
            sink: Default::default(),
            sort_columns: columns.into_iter().map(|c| c.0).collect(),
            key_converter,
            splitter,
            run: None,
            files: Vec::new(),
            closed_bytes: 0,
            index_blobs: Vec::new(),
            finished_index_bytes: 0,
            aggregates: Default::default(),
            exact: FileGroupCounts {
                columns: Default::default(),
            },
            sketches: GroupCountSketches {
                version: GROUP_COUNT_SKETCH_VERSION,
                columns: Default::default(),
            },
            rows: 0,
        })
    }

    fn sort_key(&self, batch: &RecordBatch, row: usize) -> Result<Option<OwnedRow>> {
        self.key_converter
            .as_ref()
            .map(|converter| {
                let keys = self
                    .sort_columns
                    .iter()
                    .map(|&i| batch.column(i).slice(row, 1))
                    .collect::<Vec<_>>();
                Ok(converter.convert_columns(&keys)?.row(0).owned())
            })
            .transpose()
    }

    async fn open(&self, sample: &RecordBatch, partition: Option<PartitionKey>) -> Result<OpenRun> {
        let bloom = self.bloom.iter().map(String::as_str).collect::<Vec<_>>();
        let props = siglake_writer_properties(
            self.schema.as_ref(),
            &bloom,
            sampled_row_bytes(sample).map_or_else(
                || target_row_group_rows_with_target(None, self.ice.target_row_group_bytes()),
                |avg| row_group_rows_for_avg(avg, self.ice.target_row_group_bytes()),
            ),
            None,
            table_sorting_columns(self.table, &self.schema),
            None,
            Vec::new(),
            self.ice.native_blooms_enabled(),
        );
        let mut builder =
            ParquetWriterBuilder::new(props, self.table.metadata().current_schema().clone())
                .with_sort_order_id(self.table.metadata().default_sort_order().order_id as i32)
                .with_group_count_columns(self.group_columns.clone(), MAX_GROUP_COUNT_CARDINALITY)
                .with_time_bucket_column("timestamp");
        if let Some((group, value)) = grouped_numeric_pair_for(&self.schema) {
            builder = builder.with_grouped_numeric_pair(group, value);
        }
        if let Some(col) =
            raw_rowgroup_bloom_column_for_schema(&self.schema).filter(|_| self.indexed)
        {
            builder = builder.with_raw_rowgroup_bloom_column(col);
        }
        if !self.index_columns.is_empty() {
            builder = builder.with_segmented_index(
                self.index_columns.clone(),
                self.ice.segmented_index_block_bytes(),
                self.sink.clone(),
            );
        }
        // The transaction ends at a whole IPC unit. Its current compressed bytes
        // drive publication, so the rolling wrapper must not split mid-unit.
        let builder = RollingFileWriterBuilder::new(
            builder,
            usize::MAX,
            self.table.file_io().clone(),
            DefaultLocationGenerator::new(self.table.metadata())?,
            DefaultFileNameGenerator::new(
                rewrite_prefix(
                    0,
                    Some(siglake_core::promotion_extractor_version(&self.promoted)),
                ),
                None,
                DataFileFormat::Parquet,
            ),
        );
        Ok(OpenRun {
            writer: DataFileWriterBuilder::new(builder)
                .build(partition.clone())
                .await?,
            partition,
            last_key: None,
        })
    }

    async fn close_run(&mut self) -> Result<()> {
        if let Some(mut run) = self.run.take() {
            let files = run.writer.close().await?;
            self.closed_bytes += files
                .iter()
                .map(|f| f.file_size_in_bytes() as usize)
                .sum::<usize>();
            self.files.extend(files);
            let blobs = self.sink.take();
            self.finished_index_bytes += blobs.iter().map(|b| b.bytes.len()).sum::<usize>();
            self.index_blobs.extend(blobs);
        }
        Ok(())
    }

    fn bytes_written(&self) -> usize {
        self.closed_bytes
            + self
                .run
                .as_ref()
                .map_or(0, |r| r.writer.current_written_size())
    }

    async fn write(&mut self, input: RecordBatch) -> Result<()> {
        let batch = siglake_core::repromote_attributes(&input, &self.promoted)?;
        let recoverable = self
            .promoted
            .iter()
            .map(|c| c.name.clone())
            .collect::<Vec<_>>();
        let lost = populated_columns_absent_from_table(&self.schema, &batch, &recoverable);
        ensure!(
            lost.is_empty(),
            "populated columns absent from {}: {}",
            self.table.identifier(),
            lost.join(", ")
        );
        let batch =
            sort_batch_to_table_order(self.table, align_batch_to_table_schema(self.table, batch)?)?;
        let rows = batch.num_rows();
        let aggregate_batch = batch.clone();
        let cols = self.group_columns.clone();
        let declared = self.bloom.clone();
        let enabled = self.ice.group_count_deltas_enabled();
        let cap = self.ice.table_group_count_cardinality();
        let base = self.ice.base_group_count_cardinality();
        let m = self.ice.group_count_sketch_counters();
        let aggregates = tokio::task::spawn_blocking(move || {
            compute_append_deltas(&aggregate_batch, &cols, &declared, enabled, cap, base, m)
        });
        let parts = match &self.splitter {
            Some(splitter) => split_sorted_write_batch(self.table, splitter, &batch)?
                .into_iter()
                .map(|(key, b)| (Some(key), b))
                .collect(),
            None => vec![(None, batch)],
        };
        for (partition, batch) in parts {
            if batch.num_rows() == 0 {
                continue;
            }
            let start = self.sort_key(&batch, 0)?;
            let end = self.sort_key(&batch, batch.num_rows() - 1)?;
            if self.run.as_ref().is_some_and(|r| {
                r.partition.as_ref().map(|k| k.data()) != partition.as_ref().map(|k| k.data())
                    || r.last_key > start
            }) {
                self.close_run().await?;
            }
            if self.run.is_none() {
                self.run = Some(self.open(&batch, partition).await?);
            }
            let run = self.run.as_mut().expect("opened run");
            run.writer.write(batch).await?;
            run.last_key = end;
        }
        let (inline, wide, tb, tg, sketches) = aggregates.await?;
        self.aggregates.fold(inline, tb, tg, base);
        if let Some(wide) = wide {
            self.exact.merge(&wide, usize::MAX);
        }
        if let Some(sk) = sketches {
            self.sketches.merge(&sk);
        }
        reconcile_split_columns(&mut self.exact, &mut self.sketches, m);
        // Apply the same declared/inferred cap at cross-batch boundaries.
        let bloom = self.bloom.iter().map(String::as_str).collect::<Vec<_>>();
        let over = self
            .exact
            .columns
            .iter()
            .filter(|(k, c)| c.values.len() > group_count_cap_for(k, &bloom, cap))
            .map(|(k, _)| k.clone())
            .collect::<Vec<_>>();
        for k in over {
            let c = self
                .exact
                .columns
                .remove(&k)
                .expect("selected exact column");
            let non_null = c.values.values().sum();
            self.sketches
                .columns
                .insert(k, ColumnSketch::from_exact(m, c.values, non_null));
        }
        self.rows += rows as u64;
        Ok(())
    }

    async fn publish(mut self, proof: PublishReceipts) -> Result<()> {
        self.close_run().await?;
        ensure!(
            self.files.iter().map(DataFile::record_count).sum::<u64>() == self.rows,
            "staged row count mismatch"
        );
        if let Some(gc) = &mut self.aggregates.group_counts {
            gc.columns.retain(|_, c| c.total() == self.rows);
        }
        let output = WriteBatchOutput {
            data_files: self.files,
            segmented_blobs: self.index_blobs,
            puffin_blobs: Vec::new(),
        };
        let deltas = (
            self.aggregates.group_counts,
            (!self.exact.columns.is_empty()).then_some(self.exact),
            self.aggregates.time_buckets,
            self.aggregates.time_group_counts,
            (!self.sketches.is_empty()).then_some(self.sketches),
        );
        let bloom = self.bloom.iter().map(String::as_str).collect::<Vec<_>>();
        self.ice
            .publish_prepared_append(
                self.table,
                output,
                deltas,
                &bloom,
                HashMap::new(),
                proof,
                #[cfg(feature = "experimental-exact-point-rollup")]
                None,
            )
            .await
    }
}

struct SourceFile<'a> {
    path: &'a Path,
    name: &'a str,
    key: String,
}

fn read_file(path: &Path) -> Result<Vec<u8>> {
    let file = std::fs::File::open(path).with_context(|| format!("open {}", path.display()))?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.len() <= MAX_UNIT_BYTES as u64,
        "invalid IPC unit size or type: {}",
        path.display()
    );
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(metadata.len() + 1).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 == metadata.len(),
        "IPC unit changed size: {}",
        path.display()
    );
    Ok(bytes)
}

impl IcebergContext {
    /// Stage consecutive source files up to the compressed output target, then
    /// publish Parquet, indexes and source receipts together. Returns the number
    /// of input paths consumed, including identical or previously committed units.
    pub async fn append_bulk_files(
        &self,
        index: &str,
        uuid: uuid::Uuid,
        source: &str,
        paths: &[PathBuf],
        target: usize,
    ) -> Result<(BulkAck, usize)> {
        self.append_bulk_file_group(index, uuid, source, paths, target, 1)
            .await
    }

    /// Assemble several finished files, indexes and receipt updates in one
    /// snapshot. Units are indivisible. All output stays unacknowledged until
    /// the shared transaction commits, including earlier sealed files.
    pub async fn append_bulk_file_group(
        &self,
        index: &str,
        uuid: uuid::Uuid,
        source: &str,
        paths: &[PathBuf],
        target: usize,
        files_per_commit: usize,
    ) -> Result<(BulkAck, usize)> {
        ensure!(
            (1..=8).contains(&files_per_commit),
            "expected 1 to 8 files per bulk transaction"
        );
        validate_index_id(index)?;
        ensure!(
            !source.is_empty() && source.len() <= 1024,
            "invalid source name"
        );
        ensure!(
            !paths.is_empty() && (1..=MAX_FILE_TARGET).contains(&target),
            "invalid streaming bulk target or empty input"
        );
        let inputs = paths
            .iter()
            .take(MAX_UNITS)
            .map(|p| {
                let name = p
                    .file_name()
                    .and_then(|s| s.to_str())
                    .context("expected UTF-8 unit filename")?;
                ensure!(
                    !name.is_empty() && name.len() <= 1024,
                    "invalid bulk unit name"
                );
                Ok(SourceFile {
                    path: p.as_path(),
                    key: unit_key(source, name),
                    name,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let ident = self.index_table_ident(index);
        let uuid_str = uuid.to_string();
        let mut limit = inputs.len();
        let mut previous = None;
        loop {
            let table = self.load_append_target(&ident, Some(&uuid_str)).await?;
            let cfg = index_config_from_table(index, &table)?.context("missing mapped index")?;
            let mut writer = StreamWriter::new(self, &table, &cfg)?;
            let segmented = self.tuning.segmented_index_at_flush.unwrap_or_else(|| {
                segmented_index_writes_enabled_from(
                    std::env::var("SIGLAKE_SEGMENTED_INDEX_AT_FLUSH")
                        .ok()
                        .as_deref(),
                )
            });
            let legacy = !segmented && !writer.index_columns.is_empty();
            #[cfg(feature = "experimental-exact-point-rollup")]
            let legacy = legacy || exact_point_experiment_namespace(table.identifier().namespace());
            if legacy {
                // Preserve the configured footer index or experimental rollup format.
                let mut units = Vec::new();
                let mut size = 0;
                for input in &inputs[..limit] {
                    let len = std::fs::metadata(input.path)?.len();
                    if size + len > MAX_COMMIT_BYTES as u64 && !units.is_empty() {
                        break;
                    }
                    let ipc = read_file(input.path)?;
                    size += ipc.len() as u64;
                    units.push(BulkUnit {
                        name: input.name.to_owned(),
                        ipc,
                    });
                }
                let n = units.len();
                return Ok((self.append_bulk_units(index, uuid, source, units).await?, n));
            }
            let mapping = table
                .metadata()
                .properties()
                .get(DOC_MAPPING_PROPERTY_KEY)
                .context("missing index mapping")?
                .clone();
            let mut loaded = super::Shards::new();
            if let Some((previous_keys, err)) = previous.take() {
                let keys: Vec<String> = previous_keys;
                loaded = pages(&table, keys.iter().map(String::as_str)).await?;
                let published = keys
                    .iter()
                    .any(|k| loaded.get(&k[..2]).is_some_and(|p| p.contains_key(k)));
                if !published {
                    return Err(err);
                }
            }
            let schema = cfg.to_arrow_schema();
            let mut receipts = BTreeMap::new();
            let mut digests = HashMap::new();
            let mut bytes = 0;
            let mut consumed = 0;
            let mut ack = BulkAck {
                table_uuid: uuid,
                units: 0,
                rows: 0,
                appended_rows: 0,
            };
            'read_units: for chunk in inputs[..limit].chunks(RECEIPT_LOOKAHEAD) {
                let missing = chunk
                    .iter()
                    .map(|f| f.key.as_str())
                    .filter(|key| !loaded.contains_key(&key[..2]));
                loaded.extend(pages(&table, missing).await?);
                for input in chunk {
                    let ipc = read_file(input.path)?;
                    bytes += ipc.len() as u64;
                    consumed += 1;
                    let digest = sha(&ipc);
                    if let Some(prior) = digests.insert(input.key.as_str(), digest.clone()) {
                        ensure!(
                            prior == digest,
                            "different payload for duplicate source unit {}",
                            input.name
                        );
                        if bytes >= max_staged_input(target) {
                            break 'read_units;
                        }
                        continue;
                    }
                    ack.units += 1;
                    if let Some(committed) =
                        loaded.get(&input.key[..2]).and_then(|p| p.get(&input.key))
                    {
                        ensure!(
                            committed.digest == digest,
                            "different payload for committed source unit {}",
                            input.name
                        );
                        ack.rows += committed.rows;
                    } else {
                        let batches =
                            decode_unit(&arrow::buffer::Buffer::from_vec(ipc), &schema, &cfg)
                                .with_context(|| format!("decode bulk unit {}", input.name))?;
                        let rows = batches.iter().map(|b| b.num_rows() as u64).sum::<u64>();
                        for batch in batches {
                            writer.write(batch).await?;
                        }
                        ack.rows += rows;
                        ack.appended_rows += rows;
                        receipts.insert(input.key.clone(), Receipt { digest, rows });
                    }
                    let written = writer.bytes_written();
                    if files_per_commit > 1 && written.saturating_sub(writer.closed_bytes) >= target
                    {
                        writer.close_run().await?;
                    }
                    if (files_per_commit == 1 && written >= target)
                        || (files_per_commit > 1 && writer.files.len() >= files_per_commit)
                        || writer.finished_index_bytes >= MAX_FINISHED_INDEX_BYTES
                        || writer.run.as_ref().is_some_and(|r| {
                            writer
                                .finished_index_bytes
                                .saturating_add(r.writer.current_index_size())
                                >= MAX_OPEN_INDEX_BYTES
                        })
                        || bytes >= max_staged_input(target)
                    {
                        break 'read_units;
                    }
                }
            }
            if receipts.is_empty() {
                return Ok((ack, consumed));
            }
            let pending = receipts.keys().cloned().collect::<Vec<_>>();
            let proof = PublishReceipts {
                units: receipts,
                mapping,
                schema_id: table.metadata().current_schema_id(),
                promoted: promotion_properties(&table),
            };
            match writer.publish(proof).await {
                Ok(()) => return Ok((ack, consumed)),
                Err(err) => {
                    previous = Some((pending, err));
                    limit = consumed;
                }
            }
        }
    }
}

#[cfg(test)]
mod bounds_tests {
    use super::*;

    #[test]
    fn staging_bounds_grow_only_for_large_compressed_targets() {
        let mib = 1024 * 1024;
        let gib = (mib * 1024) as u64;
        assert_eq!(max_staged_input(192 * mib), 16 * gib);
        assert_eq!(max_staged_input(512 * mib), 16 * gib);
        assert_eq!(max_staged_input(MAX_FILE_TARGET), 32 * gib);
    }
}
