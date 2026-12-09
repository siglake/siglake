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
const MAX_FILE_TARGET: usize = super::MAX_FILE_TARGET_MIB as usize * 1024 * 1024;

// Source bytes bound transaction replay work even when the input compresses
// almost entirely. The writer retains at most one admitted IPC unit at a time.
fn max_staged_input(target: usize) -> u64 {
    const GIB: u64 = 1024 * 1024 * 1024;
    ((target as u64) * 32).clamp(16 * GIB, 32 * GIB)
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
    search_fields: Option<SearchIndexFields>,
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
            search_fields: table_has_stored_mapping(table).then(|| config.search_index_fields()),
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
            &plain_string_fields_for_table(self.table, Some(sample))?,
            &bloom,
            sampled_row_bytes(sample).map_or_else(
                || target_row_group_rows_with_target(None, self.ice.target_row_group_bytes()),
                |avg| row_group_rows_for_avg(avg, self.ice.target_row_group_bytes()),
            ),
            table_sorting_columns(self.table, &self.schema),
            FileFooterMetadata::default(),
            self.ice.native_blooms_enabled(),
        );
        let mut builder =
            ParquetWriterBuilder::new(props, self.table.metadata().current_schema().clone())
                .with_sort_order_id(self.table.metadata().default_sort_order().order_id as i32)
                .with_group_count_columns(self.group_columns.clone(), MAX_GROUP_COUNT_CARDINALITY);
        builder = configure_search_writer(builder, self.search_fields.as_ref());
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
        let mapped_clock = self
            .search_fields
            .as_ref()
            .map(|fields| fields.time_field.as_str());
        let canonical_time_rollups = supports_legacy_time_rollups(mapped_clock, &batch);
        let aggregate_batch = batch.clone();
        let cols = self.group_columns.clone();
        let declared = self.bloom.clone();
        let enabled = self.ice.group_count_deltas_enabled();
        let limits = self.ice.group_count_limits();
        let aggregates = tokio::task::spawn_blocking(move || {
            compute_append_deltas(
                &aggregate_batch,
                &cols,
                &declared,
                canonical_time_rollups,
                enabled,
                limits,
            )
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
        self.aggregates
            .fold(inline, tb, tg, limits.base_cardinality);
        if let Some(wide) = wide {
            self.exact.merge(&wide, usize::MAX);
        }
        if let Some(sk) = sketches {
            self.sketches.merge(&sk);
        }
        reconcile_split_columns(&mut self.exact, &mut self.sketches, limits.sketch_counters);
        // Apply the same declared/inferred cap at cross-batch boundaries.
        let bloom = self.bloom.iter().map(String::as_str).collect::<Vec<_>>();
        let over = self
            .exact
            .columns
            .iter()
            .filter(|(k, c)| {
                c.values.len() > group_count_cap_for(k, &bloom, limits.table_cardinality)
            })
            .map(|(k, _)| k.clone())
            .collect::<Vec<_>>();
        for k in over {
            let c = self
                .exact
                .columns
                .remove(&k)
                .expect("selected exact column");
            let non_null = c.values.values().sum();
            self.sketches.columns.insert(
                k,
                ColumnSketch::from_exact(limits.sketch_counters, c.values, non_null),
            );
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

#[derive(Clone, Copy)]
struct Targets {
    bytes: usize,
    files: usize,
}

impl Targets {
    fn new(index: &str, source: &str, bytes: usize, files: usize) -> Result<Self> {
        validate_index_id(index)?;
        ensure!(
            !source.is_empty() && source.len() <= 1024,
            "invalid source name"
        );
        ensure!(
            (1..=MAX_FILE_TARGET).contains(&bytes),
            "invalid streaming bulk file target"
        );
        ensure!(
            (1..=8).contains(&files),
            "expected 1 to 8 files per bulk transaction"
        );
        Ok(Self { bytes, files })
    }
}

struct SourceUnits<'a, I> {
    source: &'a str,
    units: I,
    // Known filenames permit parallel receipt lookups without reading IPC ahead.
    files: &'a [SourceFile<'a>],
    loaded: super::Shards,
}

enum SourceUnit {
    Ipc(BulkUnit),
    Parquet(super::parquet_source::FrozenGroup),
}

impl SourceUnit {
    fn identity(&self) -> Result<(&str, String, usize)> {
        let (name, digest, bytes) = match self {
            Self::Ipc(u) => {
                ensure!(
                    u.ipc.len() <= MAX_UNIT_BYTES,
                    "IPC unit exceeds {MAX_UNIT_BYTES} bytes"
                );
                (u.name.as_str(), sha(&u.ipc), u.ipc.len())
            }
            Self::Parquet(g) => (g.name.as_str(), g.digest.clone(), g.compressed_bytes()),
        };
        ensure!(
            !name.is_empty() && name.len() <= 1024,
            "invalid bulk unit name"
        );
        Ok((name, digest, bytes))
    }
    async fn write(
        self,
        writer: &mut StreamWriter<'_>,
        schema: &SchemaRef,
        config: &IndexConfig,
    ) -> Result<u64> {
        match self {
            Self::Ipc(u) => {
                let batches = decode_unit(&arrow::buffer::Buffer::from_vec(u.ipc), schema, config)
                    .with_context(|| format!("decode bulk unit {}", u.name))?;
                let rows = batches.iter().map(|batch| batch.num_rows() as u64).sum();
                for batch in batches {
                    writer.write(batch).await?;
                }
                Ok(rows)
            }
            Self::Parquet(group) => {
                let expected = group.rows as u64;
                let mut rows = 0;
                for batch in group.batches(config)? {
                    let batch = batch?;
                    rows += batch.num_rows() as u64;
                    writer.write(batch).await?;
                }
                ensure!(
                    rows == expected,
                    "decoded source row count differs from its metadata"
                );
                Ok(rows)
            }
        }
    }
}

enum Publication {
    Durable(BulkAck, usize),
    Unacknowledged(Vec<String>, anyhow::Error, usize),
}

impl StreamWriter<'_> {
    fn needs_legacy_index(&self) -> bool {
        let segmented = self.ice.tuning.segmented_index_at_flush.unwrap_or_else(|| {
            segmented_index_writes_enabled_from(
                std::env::var("SIGLAKE_SEGMENTED_INDEX_AT_FLUSH")
                    .ok()
                    .as_deref(),
            )
        });
        let legacy = !segmented && !self.index_columns.is_empty();
        #[cfg(feature = "experimental-exact-point-rollup")]
        let legacy =
            legacy || exact_point_experiment_namespace(self.table.identifier().namespace());
        legacy
    }

    async fn consume<I>(
        mut self,
        config: &IndexConfig,
        input: SourceUnits<'_, I>,
        targets: Targets,
    ) -> Result<Publication>
    where
        I: Iterator<Item = Result<SourceUnit>>,
    {
        let mapping = self
            .table
            .metadata()
            .properties()
            .get(DOC_MAPPING_PROPERTY_KEY)
            .context("missing index mapping")?
            .clone();
        let schema = config.to_arrow_schema();
        let mut loaded = input.loaded;
        let mut receipts = BTreeMap::new();
        let mut digests = HashMap::new();
        let mut bytes = 0;
        let mut consumed = 0;
        let mut ack = BulkAck {
            table_uuid: self.table.metadata().uuid(),
            units: 0,
            rows: 0,
            appended_rows: 0,
        };
        for unit in input.units.take(MAX_UNITS) {
            let unit = unit?;
            let (name, digest, unit_bytes) = unit.identity()?;
            let key = if let Some(file) = input.files.get(consumed) {
                if consumed % RECEIPT_LOOKAHEAD == 0 {
                    let missing = input.files[consumed..]
                        .iter()
                        .take(RECEIPT_LOOKAHEAD)
                        .map(|f| f.key.as_str())
                        .filter(|k| !loaded.contains_key(&k[..2]));
                    loaded.extend(pages(self.table, missing).await?);
                }
                file.key.clone()
            } else {
                let key = unit_key(input.source, name);
                if !loaded.contains_key(&key[..2]) {
                    loaded.extend(pages(self.table, std::iter::once(key.as_str())).await?);
                }
                key
            };
            consumed += 1;
            bytes += unit_bytes as u64;
            if let Some(prior) = digests.insert(key.clone(), digest.clone()) {
                ensure!(
                    prior == digest,
                    "different payload for duplicate source unit {name}"
                );
            } else {
                ack.units += 1;
                if let Some(committed) = loaded[&key[..2]].get(&key) {
                    ensure!(
                        committed.digest == digest,
                        "different payload for committed source unit {name}"
                    );
                    ack.rows += committed.rows;
                } else {
                    let rows = unit.write(&mut self, &schema, config).await?;
                    ack.rows += rows;
                    ack.appended_rows += rows;
                    receipts.insert(key, Receipt { digest, rows });
                }
            }
            let written = self.bytes_written();
            if targets.files > 1 && written.saturating_sub(self.closed_bytes) >= targets.bytes {
                self.close_run().await?;
            }
            if (targets.files == 1 && written >= targets.bytes)
                || (targets.files > 1 && self.files.len() >= targets.files)
                || self.finished_index_bytes >= MAX_FINISHED_INDEX_BYTES
                || self.run.as_ref().is_some_and(|r| {
                    self.finished_index_bytes
                        .saturating_add(r.writer.current_index_size())
                        >= MAX_OPEN_INDEX_BYTES
                })
                || bytes >= max_staged_input(targets.bytes)
            {
                break;
            }
        }
        if receipts.is_empty() {
            return Ok(Publication::Durable(ack, consumed));
        }
        let keys = receipts.keys().cloned().collect();
        let proof = PublishReceipts {
            units: receipts,
            mapping,
            schema_id: self.table.metadata().current_schema_id(),
            promoted: promotion_properties(self.table),
        };
        Ok(match self.publish(proof).await {
            Ok(()) => Publication::Durable(ack, consumed),
            Err(err) => Publication::Unacknowledged(keys, err, consumed),
        })
    }
}

impl IcebergContext {
    /// Consume one bounded transaction from a single-pass source. After an error
    /// the caller can replay the immutable source from its last durable ACK.
    pub async fn append_bulk_stream_group<I>(
        &self,
        index: &str,
        uuid: uuid::Uuid,
        source: &str,
        units: &mut std::iter::Peekable<I>,
        target: usize,
        files_per_commit: usize,
    ) -> Result<Option<BulkAck>>
    where
        I: Iterator<Item = Result<BulkUnit>>,
    {
        let limits = Targets::new(index, source, target, files_per_commit)?;
        if units.peek().is_none() {
            return Ok(None);
        }
        let table = self
            .load_append_target(&self.index_table_ident(index), Some(&uuid.to_string()))
            .await?;
        let config = index_config_from_table(index, &table)?.context("missing mapped index")?;
        let writer = StreamWriter::new(self, &table, &config)?;
        if writer.needs_legacy_index() {
            let mut group = Vec::new();
            let mut size = 0;
            while let Some(next) = units.peek() {
                if let Ok(unit) = next {
                    if !group.is_empty() && unit.ipc.len() > MAX_COMMIT_BYTES - size {
                        break;
                    }
                }
                let unit = units.next().expect("peeked unit")?;
                ensure!(
                    unit.ipc.len() <= MAX_UNIT_BYTES,
                    "IPC unit exceeds {MAX_UNIT_BYTES} bytes"
                );
                size += unit.ipc.len();
                group.push(unit);
                if group.len() == MAX_UNITS {
                    break;
                }
            }
            return Ok(Some(
                self.append_bulk_units(index, uuid, source, group).await?,
            ));
        }
        let input = SourceUnits {
            source,
            units: units.map(|unit| unit.map(SourceUnit::Ipc)),
            files: &[],
            loaded: super::Shards::new(),
        };
        match writer.consume(&config, input, limits).await? {
            Publication::Durable(ack, _) => Ok(Some(ack)),
            Publication::Unacknowledged(_, err, _) => {
                Err(err.context("source transaction unacknowledged. Replay the immutable source"))
            }
        }
    }

    /// Read original column chunks into a bounded immutable buffer, transform
    /// batches with the current mapping, and publish their receipts atomically.
    pub async fn append_parquet_source_group(
        &self,
        index: &str,
        uuid: uuid::Uuid,
        source: &str,
        parquet: &mut super::ParquetSource,
        target: usize,
        files_per_commit: usize,
    ) -> Result<Option<BulkAck>> {
        let limits = Targets::new(index, source, target, files_per_commit)?;
        if parquet.finished() {
            return Ok(None);
        }
        let table = self
            .load_append_target(&self.index_table_ident(index), Some(&uuid.to_string()))
            .await?;
        let config = index_config_from_table(index, &table)?.context("missing mapped index")?;
        let writer = StreamWriter::new(self, &table, &config)?;
        ensure!(
            !writer.needs_legacy_index(),
            "direct Parquet import on an indexed table requires segmented indexes at flush"
        );
        let units = std::iter::from_fn(|| {
            parquet
                .read_next()
                .transpose()
                .map(|g| g.map(SourceUnit::Parquet))
        });
        let input = SourceUnits {
            source,
            units,
            files: &[],
            loaded: super::Shards::new(),
        };
        match writer.consume(&config, input, limits).await? {
            Publication::Durable(ack, _) => Ok(Some(ack)),
            Publication::Unacknowledged(_, error, _) => Err(error
                .context("source transaction unacknowledged. Replay the original Parquet range")),
        }
    }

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
        let limits = Targets::new(index, source, target, files_per_commit)?;
        ensure!(!paths.is_empty(), "empty bulk input");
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
            let writer = StreamWriter::new(self, &table, &cfg)?;
            if writer.needs_legacy_index() {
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
            let sources = &inputs[..limit];
            let units = sources.iter().map(|input| {
                Ok(BulkUnit {
                    name: input.name.to_owned(),
                    ipc: read_file(input.path)?,
                })
            });
            let input = SourceUnits {
                source,
                units: units.map(|unit| unit.map(SourceUnit::Ipc)),
                files: sources,
                loaded,
            };
            match writer.consume(&cfg, input, limits).await? {
                Publication::Durable(ack, consumed) => return Ok((ack, consumed)),
                Publication::Unacknowledged(keys, err, consumed) => {
                    previous = Some((keys, err));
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
        assert_eq!(max_staged_input(1024 * mib), 32 * gib);
        assert_eq!(max_staged_input(MAX_FILE_TARGET), 32 * gib);
        assert!(Targets::new("logs", "source", 2048 * mib, 1).is_ok());
        assert!(Targets::new("logs", "source", 2048 * mib + 1, 1).is_err());
    }
}
