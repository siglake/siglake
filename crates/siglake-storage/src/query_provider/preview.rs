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

/// Use complete field/word coverage to size a physical sample. The caller still
/// evaluates the original filter and checks that the requested page is full.
fn conjunctive_prefix(
    task: &FileScanTask,
    take: usize,
    maximum: usize,
    default: usize,
    scope: Option<(&str, &FileTextPredicate)>,
) -> Option<usize> {
    let Some((column, FileTextPredicate::FilteredPositions { text, filters })) = scope else {
        return Some(default);
    };
    let siglake_index::positions::Predicate::All(words) = text else {
        return Some(default);
    };
    if words.len() < 2
        || !filters
            .iter()
            .any(|f| matches!(f, crate::FieldFilter::Utf8Equals { .. }))
    {
        return Some(default);
    }
    let rows = task.record_count?;
    let checks = match crate::field_filter::coverage(task, filters)? {
        crate::field_filter::FileCoverage::Empty => return None,
        crate::field_filter::FileCoverage::All => Vec::new(),
        crate::field_filter::FileCoverage::Residual(filters) => filters
            .into_iter()
            .map(|f| {
                let crate::FieldFilter::Utf8Equals { column, value } = f else {
                    return None;
                };
                Some((task.schema.field_id_by_name(column)?, vec![value.clone()]))
            })
            .collect::<Option<Vec<_>>>()?,
    };
    let histogram =
        iceberg::arrow::ArrowReader::position_facet_counts(task, column, text, &[], &checks)?;
    let matches = histogram.values().next().copied().unwrap_or(0);
    prefix_for_population(rows, matches, take, maximum)
}

fn prefix_for_population(rows: u64, matches: u64, take: usize, maximum: usize) -> Option<usize> {
    if matches < take as u64 || matches > rows {
        return None;
    }
    // Round upward and allow sampling variation within a non-uniform file.
    let estimate = (u128::from(rows) * (take as u128) * 5).div_ceil(u128::from(matches) * 4);
    let bound = usize::try_from(estimate.min(u128::from(rows)))
        .ok()?
        .max(take);
    (bound <= maximum).then_some(bound)
}

impl SiglakeStaticTableProvider {
    /// Choose a complete Parquet task with no deletes. Prefer the smallest eligible
    /// file to limit the offset index and footer required for random row selection.
    pub async fn preview_file_pages(
        &self,
        fields: &[String],
        take: usize,
        prefix: usize,
        maximum: usize,
        scope: Option<(&str, &FileTextPredicate)>,
        byte_limit: usize,
        bypass: bool,
        mut filter: impl FnMut(&RecordBatch) -> datafusion::common::Result<RecordBatch> + Send,
    ) -> Result<(ScopedReads, Option<FilePreview>)> {
        if take == 0 || take > prefix || maximum < prefix || maximum > 131_072 || byte_limit == 0 {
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
        let (task, mut planning) = observe_reads(async {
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
        if std::env::var("SIGLAKE_PREVIEW_READS").as_deref() == Ok("1") {
            let requested = fields
                .iter()
                .map(|f| self.schema.field_with_name(f).cloned())
                .collect::<std::result::Result<Vec<_>, _>>();
            if let Ok(requested) = requested {
                let schema = Arc::new(arrow::datatypes::Schema::new(requested));
                let (batch, work) = observe_reads(iceberg::arrow::preview_sample::read(
                    self.table.file_io(),
                    &task,
                    &schema,
                    byte_limit / 3,
                ))
                .await;
                planning.reads += work.reads;
                planning.index += work.index;
                if let Some(batch) = batch {
                    let rows = batch.num_rows();
                    let decoded = batch.get_array_memory_size();
                    if rows <= maximum
                        && decoded.saturating_mul(2).saturating_add(rows.div_ceil(8)) <= byte_limit
                    {
                        let filtered = filter(&batch).map_err(|e| {
                            iceberg::Error::new(
                                iceberg::ErrorKind::Unexpected,
                                "sample predicate failed",
                            )
                            .with_source(e)
                        })?;
                        let full = filtered.num_rows() >= take;
                        metrics::counter!("siglake_file_preview_samples_total",
                            "outcome" => if full { "full" } else { "short" })
                        .increment(1);
                        let batches = if full {
                            vec![filtered.slice(0, take)]
                        } else {
                            Vec::new()
                        };
                        return Ok((
                            planning,
                            Some(FilePreview {
                                batches,
                                rows,
                                decoded,
                                file_bytes,
                                file_rows,
                                io: iceberg::arrow::ScanMetrics::default(),
                                attribution: attribution.snapshot(true),
                            }),
                        ));
                    }
                }
            }
        }
        let Some(prefix) = conjunctive_prefix(&task, take, maximum, prefix, scope) else {
            return Ok((planning, None));
        };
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
        let mut retained_bytes: usize = 0;
        let mut retained_rows = 0;
        while let Some(batch) = stream.try_next().await? {
            result.rows += batch.num_rows();
            result.decoded = result.decoded.saturating_add(batch.get_array_memory_size());
            // Filtering can temporarily hold both the decoded batch and a copy of
            // its qualifying values, plus one validity bit per input row.
            let working_bytes = batch
                .get_array_memory_size()
                .saturating_mul(2)
                .saturating_add(batch.num_rows().div_ceil(8));
            if retained_bytes.saturating_add(working_bytes) > byte_limit
                || result.io.bytes_read() > byte_limit as u64
            {
                result.batches.clear();
                break;
            }
            let batch = filter(&batch).map_err(|e| {
                iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "file preview predicate failed",
                )
                .with_source(e)
            })?;
            if batch.num_rows() == 0 {
                continue;
            }
            let batch = batch.slice(0, batch.num_rows().min(take - retained_rows));
            retained_rows += batch.num_rows();
            retained_bytes = retained_bytes.saturating_add(batch.get_array_memory_size());
            result.batches.push(batch);
            if retained_rows == take {
                break;
            }
        }
        Ok((planning, Some(result)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn density_guides_rare_conjunctions_under_the_scan_budget() {
        assert_eq!(
            prefix_for_population(1_000_000, 1000, 100, 131_072),
            Some(125_000)
        );
        assert_eq!(prefix_for_population(1_000_000, 1000, 100, 65_536), None);
        assert_eq!(prefix_for_population(100, 100, 100, 100), Some(100));
        assert_eq!(prefix_for_population(1_000_000, 99, 100, 131_072), None);
        assert_eq!(prefix_for_population(100, 101, 10, 100), None);
    }
}
