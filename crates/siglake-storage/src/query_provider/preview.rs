use super::*;
use iceberg::io::read_observability::{observe_reads, ScopedReads};

/// A bounded physical prefix of one immutable file, with its actual storage work.
pub struct FilePreview {
    pub batches: Vec<RecordBatch>,
    pub rows: usize,
    pub decoded: usize,
    pub file_bytes: u64,
    pub file_rows: u64,
    pub io: iceberg::arrow::ScanMetrics,
    pub attribution: FileAttributionSnapshot,
}

impl SiglakeStaticTableProvider {
    /// Choose a complete Parquet task with no deletes. Prefer the smallest eligible
    /// file to limit the offset index and footer required for random row selection.
    pub async fn preview_file_pages(
        &self,
        fields: &[String],
        take: usize,
        prefix: usize,
        byte_limit: usize,
        bypass: bool,
    ) -> Result<(ScopedReads, Option<FilePreview>)> {
        if take == 0 || take > prefix || prefix > 32_768 || byte_limit == 0 {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::DataInvalid,
                "invalid file preview bounds",
            ));
        }
        let mut scan = self.table.scan().select(fields.iter().map(String::as_str));
        if let Some(id) = self.snapshot_id {
            scan = scan.snapshot_id(id);
        }
        let scan = scan.build()?;
        let (task, planning) = observe_reads(async {
            let mut tasks = scan.plan_files().await?;
            let mut selected: Option<FileScanTask> = None;
            while let Some(task) = tasks.try_next().await? {
                if task.data_file_format == iceberg::spec::DataFileFormat::Parquet
                    && task.deletes.is_empty()
                    && task.start == 0
                    && task.length == task.file_size_in_bytes
                    && task.predicate.is_none()
                    && task.record_count.is_some_and(|r| r >= take as u64)
                    && selected.as_ref().is_none_or(|other| {
                        (task.file_size_in_bytes, task.data_file_path())
                            < (other.file_size_in_bytes, other.data_file_path())
                    })
                {
                    selected = Some(task);
                }
            }
            iceberg::Result::Ok(selected)
        })
        .await;
        let Some(task) = task? else {
            return Ok((planning, None));
        };
        let attribution = FileAttributionCollector::new(&self.table, std::iter::once(&task));
        attribution.observe(&task, FileAttributionOutcome::ReaderOpened);
        let file_rows = task.record_count.unwrap();
        let file_bytes = task.file_size_in_bytes;
        let ordinals = (0..file_rows.min(prefix as u64)).collect();
        // A short selection frequently comes from a small file with a small footer.
        // A larger footer is fetched on demand by the ordinary Parquet reader.
        let footer_hint = (32 * 1024 + file_bytes / 4096).min(512 * 1024) as usize;
        let scan = iceberg::arrow::ArrowReaderBuilder::new(
            self.table.file_io().clone(),
            iceberg::Runtime::current(),
        )
        .with_metadata_size_hint(footer_hint)
        .with_cache_bypass(bypass)
        .build()
        .read_file_rows(task, ordinals)?;
        let mut result = FilePreview {
            batches: Vec::new(),
            rows: 0,
            decoded: 0,
            file_bytes,
            file_rows,
            io: scan.metrics().clone(),
            attribution: attribution.snapshot(true),
        };
        let mut stream = scan.stream();
        while let Some(batch) = stream.try_next().await? {
            result.rows += batch.num_rows();
            result.decoded = result.decoded.saturating_add(batch.get_array_memory_size());
            if result.decoded > byte_limit {
                result.batches.clear();
                break;
            }
            result.batches.push(batch);
        }
        Ok((planning, Some(result)))
    }
}
