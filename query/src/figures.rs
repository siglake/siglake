//! What a scan counts of a file is let go of with the file.
//!
//! DataFusion counts some twenty things of each file that a scan opens, each a
//! figure of its own under the file's name, and holds every one for as long as
//! the plan is held. Only `EXPLAIN ANALYZE` shows them. A scan of this reader's
//! is given a file for each row group ([`crate::provider::LogsTable`]), so a
//! question held them for each row group of each scan in it, read or passed
//! over, and that is more than all else that is held to say what the scan is to
//! read.
//!
//! The figures are the scan's, and are let go of with it. So a scan of many files
//! is run as many scans of a few, one after another on each stream
//! ([`InTurns`]): each as it was planned but for its files, and with no figure
//! in it.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::analyze::AnalyzeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::StreamExt;

/// Of how many files a scan holds its figures at a time, all its streams
/// together. Each takes its part of them in a turn, and one at least: the next
/// is opened as one is read, but for the first of each turn.
const HELD: usize = 256;

/// `plan` with each scan of more files than `held` run so. One that is run to
/// show its figures is the plan it was, and so is a scan told to read in batches
/// of its own.
pub(crate) fn in_turns(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    in_turns_of(plan, HELD)
}

fn in_turns_of(plan: Arc<dyn ExecutionPlan>, held: usize) -> Result<Arc<dyn ExecutionPlan>> {
    if plan.exists(|step| Ok(step.is::<AnalyzeExec>()))? {
        return Ok(plan);
    }
    let of = |step: Arc<dyn ExecutionPlan>| {
        let together = scan_of(&step).and_then(|(config, _)| {
            let together = (held / config.file_groups.len().max(1)).max(1);
            let many = config.file_groups.iter().map(FileGroup::len).sum::<usize>() > held && config.file_groups.iter().any(|files| files.len() > together);
            (many && config.batch_size.is_none()).then_some(together)
        });
        Ok(match together {
            Some(together) => Transformed::yes(Arc::new(InTurns::over(step, together)) as Arc<dyn ExecutionPlan>),
            None => Transformed::no(step),
        })
    };
    plan.transform_up(of).map(|plan| plan.data)
}

/// The scan of files that `step` is, where it is one, whether it names its
/// files or not ([`crate::named`]).
fn scan_of(step: &Arc<dyn ExecutionPlan>) -> Option<(&FileScanConfig, &ParquetSource)> {
    crate::named::parquet(step.downcast_ref::<DataSourceExec>()?)
}

/// A scan of files, a few of them at a time: see the module.
#[derive(Debug)]
struct InTurns {
    scan: Arc<dyn ExecutionPlan>,
    /// The scan with none of its files.
    bare: Option<Arc<FileScanConfig>>,
    /// How many files a stream takes in a turn.
    together: usize,
    /// How many of the files its streams have taken, where any may read any.
    taken: Arc<AtomicUsize>,
}

crate::provider::as_its_input!(InTurns, scan, |this, scan| InTurns::over(scan, this.together));

impl InTurns {
    fn over(scan: Arc<dyn ExecutionPlan>, together: usize) -> InTurns {
        let bare = scan_of(&scan).map(|(config, _)| {
            let mut bare = config.clone();
            bare.file_groups = Vec::new();
            Arc::new(bare)
        });
        InTurns { scan, bare, together, taken: Arc::default() }
    }

    fn run(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (Some((config, source)), Some(bare)) = (scan_of(&self.scan), &self.bare) else { return self.scan.execute(partition, context) };
        // As DataFusion shares out the files of a scan among its streams.
        let shared = !config.preserves_file_order() && config.output_partitioning.is_none() && context.session_config().options().execution.enable_file_stream_work_stealing;
        let turns = Turns {
            bare: bare.clone(),
            source: source.clone(),
            scan: self.scan.clone(),
            of: if shared { None } else { Some(partition) },
            taken: if shared { self.taken.clone() } else { Arc::default() },
            together: self.together,
            left: config.limit,
            context,
        };
        let rows = futures::stream::try_unfold((turns, None), |(mut turns, mut now): (Turns, Option<SendableRecordBatchStream>)| async move {
            loop {
                if let Some(rows) = &mut now {
                    if let Some(batch) = rows.next().await {
                        let batch = batch?;
                        turns.left = turns.left.map(|left| left.saturating_sub(batch.num_rows()));
                        return Ok(Some((batch, (turns, now))));
                    }
                }
                now = turns.next()?;
                if now.is_none() {
                    return Ok(None);
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.scan.schema(), rows)))
    }
}

/// What a stream of the scan reads next.
struct Turns {
    scan: Arc<dyn ExecutionPlan>,
    bare: Arc<FileScanConfig>,
    source: ParquetSource,
    /// Whose files it reads: one stream's, or any.
    of: Option<usize>,
    taken: Arc<AtomicUsize>,
    together: usize,
    /// How many rows it may give yet.
    left: Option<usize>,
    context: Arc<TaskContext>,
}

impl Turns {
    /// The rows of the next few files, until there are none.
    fn next(&mut self) -> Result<Option<SendableRecordBatchStream>> {
        let from = self.taken.fetch_add(self.together, Relaxed);
        let files: Vec<PartitionedFile> = match scan_of(&self.scan) {
            Some(_) if self.left == Some(0) => Vec::new(),
            Some((config, _)) => match self.of {
                Some(stream) => config.file_groups.get(stream).into_iter().flat_map(FileGroup::iter).skip(from).take(self.together).cloned().collect(),
                None => config.file_groups.iter().flat_map(FileGroup::iter).skip(from).take(self.together).cloned().collect(),
            },
            None => Vec::new(),
        };
        if files.is_empty() {
            return Ok(None);
        }
        let config = FileScanConfigBuilder::from(FileScanConfig::clone(&self.bare)).with_file_groups(vec![FileGroup::new(files)]).with_limit(self.left).with_source(self.source_anew()?).build();
        config.open(0, self.context.clone()).map(Some)
    }

    /// The source with no figure in it, naming a file it cannot read where the
    /// scan's own source does ([`crate::named`]).
    fn source_anew(&self) -> Result<Arc<dyn FileSource>> {
        let is = &self.source;
        let mut anew = ParquetSource::new(is.table_schema().clone()).with_table_parquet_options(is.table_parquet_options().clone());
        if let Some(factory) = is.parquet_file_reader_factory() {
            anew = anew.with_parquet_file_reader_factory(factory.clone());
        }
        if let Some(predicate) = is.filter() {
            anew = anew.with_predicate(predicate);
        }
        let projected = is.projection().map(|projection| anew.try_pushdown_projection(projection)).transpose()?.flatten();
        Ok(crate::named::as_in(&self.bare, projected.unwrap_or_else(|| Arc::new(anew))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::short::tests::{made, put_as, records};
    use siglake::{batch::Shape, parquet_out::ParquetOptions};

    /// How many figures the scans of `plan` hold of files, and how many files
    /// there are for one of their streams at the most.
    fn figures(plan: &Arc<dyn ExecutionPlan>) -> (usize, usize) {
        let (mut held, mut most) = (0, 0);
        plan.apply(|step| {
            if let Some((config, _)) = scan_of(step) {
                held += step.metrics().map_or(0, |figures| figures.iter().filter(|figure| figure.labels().iter().any(|label| label.name() == "filename")).count());
                most = most.max(config.file_groups.iter().map(FileGroup::len).max().unwrap_or(0));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        (held, most)
    }

    /// Each question's rows are what they are with every file in one turn, for
    /// scans of any order and with a limit, and the plan holds no figure of a
    /// file once it was run.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_in_turns_gives_what_it_gives_in_one() {
        let dir = std::env::temp_dir().join(format!("siglake-figures-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "logs").await;
        let how = ParquetOptions { row_group_rows: 5, map_page_rows: 5, ..ParquetOptions::default() };
        for file in 0..3 {
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 1_000, 200, "prompt"), Shape::Otel, true, &how).await;
        }
        for streams in [1, 4] {
            let engine = crate::Engine::with_catalog(&[("logs".to_string(), location.clone())], &crate::Options { scan_partitions: streams, target_partitions: streams, ..crate::Options::default() }, None).unwrap();
            for (sql, limited) in [
                ("select count(*) as n, sum(length(body)) as l, min(timestamp_ns) as t from logs", false),
                ("select timestamp_ns, body, severity_number from logs where severity_number > 5 order by timestamp_ns, body", false),
                ("select timestamp_ns, body from logs order by body, timestamp_ns desc limit 7", false),
                ("select service_name, count(*) as n from logs where body like '%1%' group by service_name order by service_name", false),
                ("select count(*) as n from logs x join logs y on x.timestamp_ns = y.timestamp_ns and x.body = y.body", false),
                ("select body from logs limit 437", true),
                ("select body from logs where severity_number > 5 limit 111", true),
            ] {
                let mut answers = Vec::new();
                for together in [1, 3, 32, usize::MAX] {
                    let frame = engine.ctx.sql(sql).await.unwrap();
                    let context = Arc::new(frame.task_ctx());
                    let plan = in_turns_of(frame.create_physical_plan().await.unwrap(), streams.saturating_mul(together)).unwrap();
                    let rows = datafusion::physical_plan::collect(plan.clone(), context).await.unwrap();
                    let (held, most) = figures(&plan);
                    assert!(most > 3, "{sql}: {most} files a stream");
                    assert_eq!(held == 0, together < most, "{sql}, {together}: {held} figures");
                    answers.push(match limited {
                        true => rows.iter().map(|batch| batch.num_rows()).sum::<usize>().to_string(),
                        false => arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string(),
                    });
                }
                assert!(answers.iter().all(|answer| *answer == answers[0]), "{sql}, {streams}: {answers:?}");
            }
            // The figures are what `EXPLAIN ANALYZE` is asked for.
            let frame = engine.ctx.sql("explain analyze select count(*) from logs where severity_number > 5").await.unwrap();
            let plan = frame.create_physical_plan().await.unwrap();
            assert!(Arc::ptr_eq(&in_turns_of(plan.clone(), 1).unwrap(), &plan));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A scan of the reader's own many streams, with a few files for each, holds
    /// no figure of a file once it was run either: they are counted for the scan
    /// and not for the stream.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_of_many_streams_holds_no_figure_either() {
        let dir = std::env::temp_dir().join(format!("siglake-figures-many-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "logs").await;
        let how = ParquetOptions { row_group_rows: 1, map_page_rows: 1, ..ParquetOptions::default() };
        for file in 0..3 {
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 1_000, 200, "prompt"), Shape::Otel, true, &how).await;
        }
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), location)], &crate::Options::default(), None).unwrap();
        let sql = "select count(*) as n from logs where severity_number % 7 < 7";
        for turned in [false, true] {
            let frame = engine.ctx.sql(sql).await.unwrap();
            let context = Arc::new(frame.task_ctx());
            let plan = frame.create_physical_plan().await.unwrap();
            let plan = if turned { in_turns(plan).unwrap() } else { plan };
            let rows = datafusion::physical_plan::collect(plan.clone(), context).await.unwrap();
            assert_eq!(arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string().matches("600").count(), 1);
            let (held, most) = figures(&plan);
            assert!((2..32).contains(&most), "{most} files a stream");
            assert_eq!(held == 0, turned, "{held} figures");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A table of three files of 200 row groups each, at `dir`, and a reader of
    /// it on its defaults.
    async fn of_many_row_groups(dir: &std::path::Path) -> crate::Engine {
        let _ = std::fs::remove_dir_all(dir);
        let (location, store, mut table) = made(dir, "logs").await;
        let how = ParquetOptions { row_group_rows: 1, map_page_rows: 1, ..ParquetOptions::default() };
        for file in 0..3 {
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 1_000, 200, "prompt"), Shape::Otel, true, &how).await;
        }
        crate::Engine::with_catalog(&[("logs".to_string(), location)], &crate::Options::default(), None).unwrap()
    }

    /// The reader's plan of a scan has it name its files ([`crate::named`]),
    /// and one of more than [`HELD`] files that does so is taken in turns as
    /// any is, and holds no figure of a file once it was run.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_that_names_its_files_is_taken_in_turns() {
        let dir = std::env::temp_dir().join(format!("siglake-figures-named-{}", std::process::id()));
        let engine = of_many_row_groups(&dir).await;
        let frame = engine.ctx.sql("select count(*) as n from logs where severity_number % 7 < 7").await.unwrap();
        let context = Arc::new(frame.task_ctx());
        let plan = frame.create_physical_plan().await.unwrap();
        let named = |step: &Arc<dyn ExecutionPlan>| {
            let Some(scan) = step.downcast_ref::<DataSourceExec>() else { return false };
            scan.downcast_to_file_source::<ParquetSource>().is_none() && crate::named::parquet(scan).is_some_and(|(config, _)| config.file_groups.iter().map(FileGroup::len).sum::<usize>() > HELD)
        };
        assert!(plan.exists(|step| Ok(named(step))).unwrap(), "the reader's scan names its files");
        let plan = in_turns(plan).unwrap();
        assert!(plan.exists(|step| Ok(step.is::<InTurns>())).unwrap(), "the scan is taken in turns");
        let rows = datafusion::physical_plan::collect(plan.clone(), context).await.unwrap();
        assert_eq!(arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string().matches("600").count(), 1);
        let mut held = 0;
        plan.apply(|step| {
            held += step.metrics().map_or(0, |figures| figures.iter().filter(|figure| figure.labels().iter().any(|label| label.name() == "filename")).count());
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(held, 0, "{held} figures");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A file whose pages cannot be read is named to whoever asks where the
    /// scan of it is taken in turns, as in any scan ([`crate::named`]): the
    /// scan of each turn is made anew.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_that_cannot_be_read_is_named_in_a_scan_taken_in_turns() {
        use parquet::file::metadata::ParquetMetaDataReader;
        let dir = std::env::temp_dir().join(format!("siglake-figures-damaged-{}", std::process::id()));
        drop(of_many_row_groups(&dir).await);
        let at = dir.join("logs/data/f1.parquet");
        let file = std::fs::read(&at).unwrap();
        let footer = ParquetMetaDataReader::new().parse_and_finish(&bytes::Bytes::from(file.clone())).unwrap();
        let mut damaged = file.clone();
        for column in footer.row_groups().iter().flat_map(|group| group.columns()).filter(|of| of.column_path().string() == "body") {
            // The page itself, after its header.
            let (from, len) = column.byte_range();
            damaged[(from + len / 2) as usize..(from + len) as usize].fill(0xa5);
        }
        std::fs::write(&at, damaged).unwrap();
        // A reader that kept nothing of the file as it was.
        let location = format!("file://{}", dir.join("logs").display());
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), location)], &crate::Options::default(), None).unwrap();
        let sql = "select body from logs";
        let plan = in_turns(engine.ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap()).unwrap();
        assert!(plan.exists(|step| Ok(step.is::<InTurns>())).unwrap(), "the scan is taken in turns");
        drop(plan);
        let why = engine.run_within(sql, crate::Within::default()).await.err().expect("answered of a damaged file");
        assert!(matches!(why, crate::Unanswered::Failed(_)), "{why:?}");
        assert_eq!(why.to_string().matches("data/f1.parquet").count(), 1, "{why}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
