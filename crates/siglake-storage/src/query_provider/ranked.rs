//! Rank an immutable snapshot before reading the selected Parquet projections.
use super::SiglakeStaticTableProvider;
use crate::{filter_file_rows, FieldFilter};
use anyhow::{ensure, Context, Result};
use arrow::array::{Float64Array, UInt32Array};
use arrow::compute::{concat_batches, take};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use futures::{stream, StreamExt, TryStreamExt};
use iceberg::arrow::{ArrowReader, ArrowReaderBuilder, PositionIndexReader};
use iceberg::io::FileIO;
use iceberg::scan::FileScanTask;
use siglake_index::positions::WordLookup;
use siglake_index::ranking::{collect_rank_block, Corpus, Hit, RankQuery, TopK};
use std::collections::BTreeMap;
use std::sync::Arc;

const PARALLEL_FILES: usize = 8;
const MAX_EXPANSION: usize = 512;
const MAX_OCCURRENCES: usize = 2_000_000;

struct FileStatistics {
    reader: Option<PositionIndexReader>,
    corpus: Corpus,
    maxima: BTreeMap<String, u32>,
}

async fn file_statistics(
    io: &FileIO,
    task: &FileScanTask,
    column: &str,
    words: &[String],
    bypass: bool,
) -> Result<Option<FileStatistics>> {
    let Some(documents) = task.record_count else {
        return Ok(None);
    };
    // Prefix scores are constant. For word scores a file summary must prove
    // both the field length total and every requested document frequency.
    if words.is_empty() {
        return Ok(Some(FileStatistics {
            reader: None,
            corpus: Corpus {
                documents,
                ..Default::default()
            },
            maxima: BTreeMap::new(),
        }));
    }
    if let Some((tokens, found)) = ArrowReader::position_corpus_statistics(task, column, words) {
        if let Some(stats) = found.into_iter().collect::<Option<Vec<_>>>() {
            let mut corpus = Corpus {
                documents,
                tokens,
                ..Default::default()
            };
            let mut maxima = BTreeMap::new();
            for (word, stat) in words.iter().zip(stats) {
                if stat.document_frequency > documents {
                    return Ok(None);
                }
                corpus
                    .document_frequency
                    .insert(word.clone(), stat.document_frequency);
                maxima.insert(word.clone(), stat.max_tf);
            }
            return Ok(Some(FileStatistics {
                reader: None,
                corpus,
                maxima,
            }));
        }
    }
    let Some(reader) = ArrowReader::position_reader(io, task, column, bypass).await? else {
        return Ok(None);
    };
    let summaries = ArrowReader::position_word_statistics(task, column, words)
        .unwrap_or_else(|| vec![None; words.len()]);
    let mut known = BTreeMap::new();
    let mut missing = Vec::new();
    let mut maxima = BTreeMap::new();
    for (word, st) in words.iter().zip(summaries) {
        if let Some(st) = st {
            known.insert(word.clone(), st.document_frequency);
            maxima.insert(word.clone(), st.max_tf);
        } else {
            missing.push(WordLookup {
                term: word.clone(),
                prefix: false,
            });
        }
    }
    let mut corpus = Corpus::default();
    for (i, group) in reader.groups().iter().enumerate() {
        if missing.is_empty() {
            let Some(tokens) = group.tokens else {
                return Ok(None);
            };
            corpus.documents = corpus
                .documents
                .checked_add(u64::from(group.rows))
                .context("row count overflow")?;
            corpus.tokens = corpus
                .tokens
                .checked_add(tokens)
                .context("word count overflow")?;
        } else {
            let Some(block) = reader
                .ranked_block(i, &missing, false, MAX_EXPANSION, MAX_OCCURRENCES)
                .await?
            else {
                return Ok(None);
            };
            if corpus.observe_rank_block(&block, &missing).is_none() {
                return Ok(None);
            }
        }
    }
    if Some(corpus.documents) != task.record_count
        || known.values().any(|df| *df > corpus.documents)
    {
        return Ok(None);
    }
    corpus.document_frequency.extend(known);
    Ok(Some(FileStatistics {
        reader: Some(reader),
        corpus,
        maxima,
    }))
}

async fn score_file(
    io: &FileIO,
    job: (usize, &FileScanTask, Option<&PositionIndexReader>),
    column: &str,
    query: &RankQuery,
    lookups: &[WordLookup],
    corpus: &Corpus,
    k: usize,
    lengths: bool,
    bypass: bool,
    filters: &[FieldFilter],
    ceiling: f64,
    cutoff: Option<Hit>,
) -> Result<Option<Vec<Hit>>> {
    let (file, task, existing) = job;
    let opened;
    let reader = match existing {
        Some(reader) => reader,
        None => {
            let Some(reader) = ArrowReader::position_reader(io, task, column, bypass).await? else {
                return Ok(None);
            };
            opened = reader;
            &opened
        }
    };
    let mut top = TopK::new(k);
    let mut first_row = 0u64;
    for (i, group) in reader.groups().iter().enumerate() {
        let best = Hit {
            score: ceiling,
            file,
            row: first_row,
        };
        if cutoff.is_some_and(|h| best <= h) || top.cutoff().is_some_and(|h| best <= h) {
            break;
        }
        first_row = first_row
            .checked_add(u64::from(group.rows))
            .context("invalid group boundary")?;

        let Some(block) = reader
            .ranked_block(i, lookups, lengths, MAX_EXPANSION, MAX_OCCURRENCES)
            .await?
        else {
            return Ok(None);
        };
        let mask = if filters.is_empty() {
            None
        } else {
            let Some(rows) = query.ranked_candidate_ordinals(&block) else {
                return Ok(None);
            };
            let Some(eligible) = filter_file_rows(io, task, &rows, filters, bypass).await? else {
                return Ok(None);
            };
            if eligible.is_empty() {
                continue;
            }
            let mut mask = vec![false; block.physical_rows()];
            for ordinal in eligible {
                let local = ordinal
                    .checked_sub(block.positions.first_row)
                    .and_then(|r| usize::try_from(r).ok())
                    .context("invalid document filter ordinal")?;
                *mask
                    .get_mut(local)
                    .context("document filter ordinal outside posting group")? = true;
            }
            Some(mask)
        };
        if collect_rank_block(
            query,
            corpus,
            &block,
            file,
            lengths,
            mask.as_deref(),
            &mut top,
        )
        .is_none()
        {
            return Ok(None);
        }
    }
    Ok(Some(top.into_sorted()))
}

async fn read_winning_rows(
    io: &FileIO,
    task: FileScanTask,
    mut rows: Vec<(u64, usize)>,
    bypass: bool,
) -> Result<(Vec<RecordBatch>, Vec<(u64, usize)>)> {
    rows.sort_unstable();
    let ordinals = rows.iter().map(|r| r.0).collect();
    let reader = ArrowReaderBuilder::new(io.clone(), iceberg::Runtime::current())
        .with_cache_bypass(bypass)
        .build();
    let batches = reader
        .read_file_rows(task, ordinals)?
        .stream()
        .try_collect::<Vec<_>>()
        .await?;
    ensure!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>() == rows.len(),
        "selected Parquet row count mismatch"
    );
    Ok((batches, rows))
}

impl SiglakeStaticTableProvider {
    /// Return the requested columns and `score`, in descending score order.
    /// Missing coverage, an unsupported projection, deletes or an oversized
    /// posting group defer to the full SQL evaluation on the same generation.
    pub async fn indexed_top_k(
        &self,
        column: &str,
        query: &RankQuery,
        fields: &[String],
        k: usize,
        lengths: bool,
        bypass: bool,
        filters: &[FieldFilter],
    ) -> Result<Option<RecordBatch>> {
        if k > 2048 || fields.iter().any(|s| s == "score") {
            return Ok(None);
        }
        let Ok(mut output) = fields
            .iter()
            .map(|f| self.schema.field_with_name(f).cloned())
            .collect::<std::result::Result<Vec<_>, _>>()
        else {
            return Ok(None);
        };
        output.push(Field::new("score", DataType::Float64, false));
        let schema = Arc::new(Schema::new(output));
        let Some((io, mut tasks)) = self.position_tasks(column).await? else {
            return Ok(None);
        };
        if tasks.is_empty() || k == 0 {
            return Ok(Some(RecordBatch::new_empty(schema)));
        }
        tasks.sort_unstable_by(|a, b| a.data_file_path.cmp(&b.data_file_path));
        if tasks
            .windows(2)
            .any(|p| p[0].data_file_path == p[1].data_file_path)
        {
            return Ok(None);
        }
        let lookups = query.lookups();
        let words: Vec<_> = lookups
            .iter()
            .filter(|w| !w.prefix)
            .map(|w| w.term.clone())
            .collect();
        let mut reads = Vec::with_capacity(tasks.len());
        for task in &tasks {
            reads.push(file_statistics(&io, task, column, &words, bypass));
        }
        let results = stream::iter(reads)
            .buffered(PARALLEL_FILES)
            .try_collect::<Vec<_>>()
            .await?;
        let mut layouts = Vec::with_capacity(results.len());
        let mut maxima = Vec::with_capacity(results.len());
        let mut corpus = Corpus::default();
        for result in results {
            let Some(FileStatistics {
                reader: layout,
                corpus: st,
                maxima: maximum,
            }) = result
            else {
                return Ok(None);
            };
            layouts.push(layout);
            maxima.push(maximum);
            corpus.documents = corpus
                .documents
                .checked_add(st.documents)
                .context("row count overflow")?;
            corpus.tokens = corpus
                .tokens
                .checked_add(st.tokens)
                .context("word count overflow")?;
            for (word, n) in st.document_frequency {
                let total = corpus.document_frequency.entry(word).or_default();
                *total = total
                    .checked_add(n)
                    .context("document frequency overflow")?;
            }
        }
        let mut top = TopK::new(k);
        let mut priority = Vec::with_capacity(tasks.len());
        for (i, layout) in layouts.iter().enumerate() {
            let longest = layout
                .as_ref()
                .and_then(|r| r.groups().iter().map(|g| g.stride).max())
                .unwrap_or(u32::MAX);
            let bound = query
                .score_ceiling(&corpus, lengths, &|word| {
                    maxima[i].get(word).copied().unwrap_or(longest)
                })
                .unwrap_or(f64::INFINITY);
            priority.push(Hit {
                score: bound,
                file: i,
                row: 0,
            });
        }
        priority.sort_unstable_by(|a, b| b.cmp(a));
        // Obtain a real cutoff from the most promising file, then fan out
        // only to files whose upper bound can still enter the global top-k.
        let mut next = 0;
        while next < priority.len() {
            let width = if next == 0 { 1 } else { PARALLEL_FILES };
            let end = (next + width).min(priority.len());
            let cutoff = top.cutoff();
            let mut scoring = Vec::with_capacity(width);
            for bound in &priority[next..end] {
                if cutoff.is_some_and(|hit| *bound <= hit) {
                    break;
                }
                let i = bound.file;
                scoring.push(score_file(
                    &io,
                    (i, &tasks[i], layouts[i].as_ref()),
                    column,
                    query,
                    &lookups,
                    &corpus,
                    k,
                    lengths,
                    bypass,
                    filters,
                    bound.score,
                    cutoff,
                ));
            }
            if scoring.is_empty() {
                break;
            }
            let mut partial = stream::iter(scoring).buffer_unordered(PARALLEL_FILES);
            while let Some(result) = partial.try_next().await? {
                let Some(hits) = result else { return Ok(None) };
                for hit in hits {
                    top.offer(hit);
                }
            }
            next = end;
        }
        let hits = top.into_sorted();
        if hits.is_empty() {
            return Ok(Some(RecordBatch::new_empty(schema)));
        }
        if fields.is_empty() {
            return Ok(Some(RecordBatch::try_new(
                schema,
                vec![Arc::new(Float64Array::from_iter_values(
                    hits.iter().map(|h| h.score),
                ))],
            )?));
        }
        let mut files: BTreeMap<usize, Vec<(u64, usize)>> = BTreeMap::new();
        for (rank, h) in hits.iter().enumerate() {
            files.entry(h.file).or_default().push((h.row, rank));
        }
        let projected = Arc::new(Schema::new(schema.fields()[..fields.len()].to_vec()));
        let mut chunks = Vec::new();
        let mut reorder = vec![0u32; hits.len()];
        let mut next = 0u32;
        let mut reads = Vec::with_capacity(files.len());
        for (file, rows) in files {
            let mut task = tasks[file].clone();
            let Some(ids) = fields
                .iter()
                .map(|f| task.schema.field_id_by_name(f))
                .collect::<Option<Vec<_>>>()
            else {
                return Ok(None);
            };
            task.project_field_ids = ids;
            reads.push(read_winning_rows(&io, task, rows, bypass));
        }
        let mut ready = stream::iter(reads).buffer_unordered(PARALLEL_FILES);
        while let Some((batches, rows)) = ready.try_next().await? {
            for batch in batches {
                let Some(columns) = fields
                    .iter()
                    .map(|f| batch.column_by_name(f).cloned())
                    .collect::<Option<Vec<_>>>()
                else {
                    return Ok(None);
                };
                chunks.push(RecordBatch::try_new(projected.clone(), columns)?);
            }
            for (_, rank) in rows {
                reorder[rank] = next;
                next += 1;
            }
        }
        let loaded = concat_batches(&projected, &chunks)?;
        let order = UInt32Array::from(reorder);
        let mut columns = loaded
            .columns()
            .iter()
            .map(|a| take(a.as_ref(), &order, None))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        columns.push(Arc::new(Float64Array::from_iter_values(
            hits.iter().map(|h| h.score),
        )));
        Ok(Some(RecordBatch::try_new(schema, columns)?))
    }
}
