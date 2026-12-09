//! Rank an immutable snapshot before reading the selected Parquet projections.
use super::SiglakeStaticTableProvider;
use crate::field_filter::{coverage, FileCoverage};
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
use siglake_index::ranking::{collect_rank_block, competitive_rows, Corpus, Hit, RankQuery, TopK};
use std::collections::BTreeMap;
use std::sync::Arc;

mod phrase;
use phrase::verify_projected_phrase;

const PARALLEL_FILES: usize = 8;
const MAX_EXPANSION: usize = 512;
const MAX_OCCURRENCES: usize = 2_000_000;

use iceberg::arrow::ranked_projection::BoundProjection;
type BoundSignatures = (
    siglake_index::positions::signatures::Signatures,
    Option<BoundProjection>,
);
enum ProjectionRows {
    Stored(BoundProjection, BTreeMap<u64, u32>),
    Verified(RecordBatch, BTreeMap<u64, u32>),
}

struct FileStatistics {
    reader: Option<PositionIndexReader>,
    signatures: Option<BoundSignatures>,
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
            signatures: None,
            corpus: Corpus {
                documents,
                ..Default::default()
            },
            maxima: BTreeMap::new(),
        }));
    }
    let (mut tokens, mut summaries) =
        match ArrowReader::position_corpus_statistics(task, column, words) {
            Some((tokens, found)) => (Some(tokens), found),
            None => (
                None,
                ArrowReader::position_word_statistics(task, column, words)
                    .unwrap_or_else(|| vec![None; words.len()]),
            ),
        };
    let mut signatures = None;
    if tokens.is_none() || summaries.iter().any(Option::is_none) {
        signatures = ArrowReader::bound_rank_signatures(io, task, column, bypass).await?;
        if let Some((summary, _)) = &signatures {
            tokens = tokens.or(summary.token_total);
            for (word, stat) in words.iter().zip(&mut summaries) {
                if stat.is_none() {
                    *stat = summary.word_statistics(word);
                }
            }
        }
    }
    if summaries.iter().any(Option::is_none) {
        if let Some(bounds) = ArrowReader::sparse_word_bounds(task, column, words) {
            for (stat, bound) in summaries.iter_mut().zip(bounds) {
                if let (None, Some(bound)) = (&*stat, bound) {
                    *stat = Some(siglake_index::frequent::WordStatistics {
                        document_frequency: bound.documents,
                        max_tf: bound.max_tf,
                    });
                }
            }
        }
    }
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
    if let Some(tokens) = tokens {
        if missing.is_empty() {
            if known.values().any(|df| *df > documents) {
                return Ok(None);
            }
            return Ok(Some(FileStatistics {
                reader: None,
                signatures,
                corpus: Corpus {
                    documents,
                    tokens,
                    document_frequency: known,
                },
                maxima,
            }));
        }
    }
    let Some(reader) = ArrowReader::position_reader(io, task, column, bypass).await? else {
        return Ok(None);
    };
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
        signatures,
        corpus,
        maxima,
    }))
}

struct RankingRequest<'a> {
    io: &'a FileIO,
    column: &'a str,
    query: &'a RankQuery,
    lookups: &'a [WordLookup],
    corpus: &'a Corpus,
    k: usize,
    lengths: bool,
    bypass: bool,
    filters: &'a [FieldFilter],
    fields: &'a Arc<Schema>,
}

async fn score_file(
    request: &RankingRequest<'_>,
    job: (
        usize,
        &FileScanTask,
        Option<&PositionIndexReader>,
        Option<&BoundSignatures>,
    ),
    ceiling: f64,
    cutoff: Option<Hit>,
    projection: &std::sync::OnceLock<ProjectionRows>,
) -> Result<Option<Vec<Hit>>> {
    let RankingRequest {
        io,
        column,
        query,
        lookups,
        corpus,
        k,
        lengths,
        bypass,
        filters,
        ..
    } = *request;
    let (file, task, existing, preloaded) = job;
    let coverage = coverage(task, filters);
    let filters = match &coverage {
        Some(FileCoverage::Empty) => return Ok(Some(Vec::new())),
        Some(FileCoverage::All) => &[][..],
        Some(FileCoverage::Residual(_)) => filters,
        None => return Ok(None),
    };
    if !lengths && k <= 128 && lookups.iter().all(|l| !l.prefix) {
        let fetched;
        let summary = if preloaded.is_some() {
            preloaded
        } else {
            fetched = ArrowReader::bound_rank_signatures(io, task, column, bypass).await?;
            fetched.as_ref()
        };
        if let Some((summary, covered)) = summary {
            let direct = match &coverage {
                Some(FileCoverage::All) => summary.top_k(query, lookups, corpus, file, k),
                Some(FileCoverage::Residual(residual)) => match residual.as_slice() {
                    [FieldFilter::Utf8Equals { column, value }] => {
                        task.schema.field_id_by_name(column).and_then(|field| {
                            summary.equality_top_k(query, lookups, corpus, file, k, field, value)
                        })
                    }
                    _ => None,
                },
                _ => None,
            };
            let direct = direct.map(|hits| ("signature", hits)).or_else(|| {
                if !matches!(coverage, Some(FileCoverage::All))
                    || !matches!(query, RankQuery::Boolean { required, optional, excluded, .. }
                        if required.is_empty() && excluded.is_empty() && optional.len() <= 16
                            && optional.iter().all(|clause| matches!(clause, RankQuery::Word(_))))
                {
                    return None;
                }
                let words: Vec<_> = lookups.iter().map(|lookup| lookup.term.clone()).collect();
                let bounds = ArrowReader::sparse_word_bounds(task, column, &words)?;
                let bounds: BTreeMap<_, _> = words
                    .iter()
                    .map(String::as_str)
                    .zip(&bounds)
                    .filter_map(|(word, bound)| Some((word, bound.as_ref()?)))
                    .collect();
                let hits = summary.bounded_word_union(
                    query,
                    corpus,
                    file,
                    k,
                    |word| bounds.get(word).map(|bound| bound.max_tf),
                    |anchor, word| {
                        bounds
                            .get(anchor)
                            .is_none_or(|bound| bound.may_cooccur(word))
                    },
                )?;
                Some(("signature_bounded", hits))
            });
            if let Some((method, hits)) = direct {
                metrics::counter!("siglake_rank_files_total", "method" => method).increment(1);
                if let Some(covered) = covered {
                    let mut ordinals: Vec<_> = hits.iter().map(|h| h.row).collect();
                    ordinals.sort_unstable();
                    if let Some(addresses) = summary.projection_addresses(&ordinals) {
                        let _ = projection.set(ProjectionRows::Stored(
                            covered.clone(),
                            ordinals.into_iter().zip(addresses).collect(),
                        ));
                    }
                }
                return Ok(Some(hits));
            }
            if filters.is_empty()
                && matches!(query, RankQuery::Phrase(_))
                && std::env::var("SIGLAKE_RANK_PHRASE_PROBE").as_deref() == Ok("1")
            {
                if let Some(covered) = covered {
                    if let Some((hits, verified)) =
                        verify_projected_phrase(summary, covered, request, file, cutoff).await
                    {
                        metrics::counter!("siglake_rank_files_total", "method" => "phrase_projection").increment(1);
                        if let Some(verified) = verified {
                            let _ = projection.set(verified);
                        }
                        return Ok(Some(hits));
                    }
                }
            }
            if let Some((hits, unseen)) = (!filters.is_empty())
                .then(|| summary.filter_probe(query, lookups, corpus, file))
                .flatten()
            {
                let mut sampled = TopK::new(k);
                if !filter_competitors(request, task, filters, &hits, cutoff, &mut sampled).await? {
                    return Ok(None);
                }
                if unseen <= cutoff.max(sampled.cutoff()) {
                    metrics::counter!("siglake_rank_files_total", "method" => "signature_filtered")
                        .increment(1);
                    return Ok(Some(sampled.into_sorted()));
                }
            }
        }
    }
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
        if filters.is_empty() {
            if collect_rank_block(query, corpus, &block, file, lengths, None, &mut top).is_none() {
                return Ok(None);
            }
            continue;
        }
        let Some(hits) = competitive_rows(
            query,
            corpus,
            &block,
            file,
            lengths,
            cutoff.max(top.cutoff()),
        ) else {
            return Ok(None);
        };
        if !filter_competitors(request, task, filters, &hits, cutoff, &mut top).await? {
            return Ok(None);
        }
    }
    metrics::counter!("siglake_rank_files_total", "method" => "positions").increment(1);
    Ok(Some(top.into_sorted()))
}

async fn filter_competitors(
    request: &RankingRequest<'_>,
    task: &FileScanTask,
    filters: &[FieldFilter],
    hits: &[Hit],
    cutoff: Option<Hit>,
    top: &mut TopK,
) -> Result<bool> {
    // Check the most competitive candidates first. Once the remaining
    // scores and tie addresses cannot win, no further projection is needed.
    let mut start = 0;
    let mut width = request.k.max(128);
    while start < hits.len() {
        let floor = cutoff.max(top.cutoff());
        let end = (start + width).min(hits.len());
        let competitive = hits[start..end].partition_point(|hit| floor.is_none_or(|f| *hit > f));
        if competitive == 0 {
            break;
        }
        let mut batch = hits[start..start + competitive].to_vec();
        batch.sort_unstable_by_key(|hit| hit.row);
        let ordinals: Vec<_> = batch.iter().map(|hit| hit.row).collect();
        let Some(survivors) =
            filter_file_rows(request.io, task, &ordinals, filters, request.bypass).await?
        else {
            return Ok(false);
        };
        let mut accepted = survivors.into_iter().peekable();
        for hit in batch {
            if accepted.peek() == Some(&hit.row) {
                top.offer(hit);
                accepted.next();
            }
        }
        if competitive < end - start {
            break;
        }
        start = end;
        width = (width * 2).min(16384);
    }
    Ok(true)
}

async fn read_winning_rows(
    io: &FileIO,
    task: FileScanTask,
    mut rows: Vec<(u64, usize)>,
    bypass: bool,
    fields: &Arc<Schema>,
    projection: Option<&ProjectionRows>,
) -> Result<(Vec<RecordBatch>, Vec<(u64, usize)>)> {
    rows.sort_unstable();
    if let Some(ProjectionRows::Verified(batch, indexed)) = projection {
        let positions = rows
            .iter()
            .map(|(ordinal, _)| indexed.get(ordinal).copied())
            .collect::<Option<Vec<_>>>()
            .context("verified winner missing from its source batch")?;
        let positions = UInt32Array::from(positions);
        let arrays = batch
            .columns()
            .iter()
            .map(|column| take(column.as_ref(), &positions, None))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let batch = RecordBatch::try_new(fields.clone(), arrays)?;
        metrics::counter!("siglake_rank_winner_rows_total", "source" => "projection")
            .increment(batch.num_rows() as u64);
        return Ok((vec![batch], rows));
    }
    if let Some(ProjectionRows::Stored(covered, indexed)) = projection {
        if let Some(addresses) = rows
            .iter()
            .map(|(row, _)| indexed.get(row).map(|&index| (*row, index)))
            .collect::<Option<Vec<_>>>()
        {
            if let Some(batch) = covered.rows(fields, &addresses).await {
                metrics::counter!("siglake_rank_winner_rows_total", "source" => "projection")
                    .increment(batch.num_rows() as u64);
                return Ok((vec![batch], rows));
            }
        }
    }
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
    metrics::counter!("siglake_rank_winner_rows_total", "source" => "parquet")
        .increment(rows.len() as u64);
    Ok((batches, rows))
}

impl SiglakeStaticTableProvider {
    /// Return the requested columns and `score`, in descending score order.
    /// Missing coverage, an unsupported projection, deletes or an oversized
    /// posting group defer to the full SQL evaluation on the same generation.
    #[expect(clippy::too_many_arguments, reason = "Preserve the public query API.")]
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
        if let RankQuery::Prefix(prefix) = query {
            if filters.is_empty() {
                if let Some(result) = super::ranked_prefix::probe(
                    &io,
                    &tasks,
                    column,
                    prefix,
                    (fields, &schema),
                    k,
                    bypass,
                )
                .await?
                {
                    return Ok(Some(result));
                }
            }
        }
        self.attach_catalog_families(
            &mut tasks,
            &[
                siglake_index::frequent::PROPERTY,
                siglake_index::positions::LAYOUT,
            ],
            bypass,
        )
        .await;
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
        let mut signatures = Vec::with_capacity(results.len());
        let mut corpus = Corpus::default();
        for result in results {
            let Some(FileStatistics {
                reader: layout,
                signatures: signature,
                corpus: st,
                maxima: maximum,
            }) = result
            else {
                return Ok(None);
            };
            layouts.push(layout);
            signatures.push(signature);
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
            let conditional = filters.iter().find_map(|filter| match filter {
                FieldFilter::Utf8Equals {
                    column: category,
                    value,
                } => ArrowReader::position_equality_maxima(
                    &tasks[i], column, category, value, &words,
                ),
                _ => None,
            });
            let bound = query
                .score_ceiling(&corpus, lengths, &|word| {
                    conditional
                        .as_ref()
                        .and_then(|m| m.get(word))
                        .or_else(|| maxima[i].get(word))
                        .copied()
                        .unwrap_or(longest)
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
        let projections: Vec<_> = (0..tasks.len())
            .map(|_| std::sync::OnceLock::new())
            .collect();
        let mut next = 0;
        let projected = Arc::new(Schema::new(schema.fields()[..fields.len()].to_vec()));
        let request = RankingRequest {
            io: &io,
            column,
            query,
            lookups: &lookups,
            corpus: &corpus,
            k,
            lengths,
            bypass,
            filters,
            fields: &projected,
        };
        let mut scored_files = 0;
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
                    &request,
                    (i, &tasks[i], layouts[i].as_ref(), signatures[i].as_ref()),
                    bound.score,
                    cutoff,
                    &projections[i],
                ));
            }
            if scoring.is_empty() {
                break;
            }
            scored_files += scoring.len();
            let mut partial = stream::iter(scoring).buffer_unordered(PARALLEL_FILES);
            while let Some(result) = partial.try_next().await? {
                let Some(hits) = result else { return Ok(None) };
                for hit in hits {
                    top.offer(hit);
                }
            }
            next = end;
        }
        metrics::counter!("siglake_rank_files_total", "method" => "score_bound")
            .increment((priority.len() - scored_files) as u64);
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
            reads.push(read_winning_rows(
                &io,
                task,
                rows,
                bypass,
                &projected,
                projections[file].get(),
            ));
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
