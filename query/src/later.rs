//! The files of a large scan are named in its plan once that is made.
//!
//! A scan of this reader's is given a file for each row group
//! ([`crate::provider::LogsTable`]), some 800 bytes each. DataFusion copies them
//! all for each of its rules that makes the scan anew, one that gives it the
//! question's conditions and one its columns, and what it copied from is let go
//! of when the last rule is done: a plan held each row group of each scan three
//! times as it was made. None of those rules asks for more than how many streams
//! there are. So a scan of many files is planned with a stand-in for them, and is
//! given the files themselves when those rules are done ([`Named`]).
//!
//! A stand-in that is left in a plan that is run names a file there is not, and
//! the question fails: no row is missed for it.

use std::sync::{Arc, Mutex};

use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;

/// Up to how many files a scan is planned with as it is. The reader's tests plan
/// every scan with a stand-in.
const FEW: usize = if cfg!(test) { 0 } else { 256 };

/// The files a stand-in is for, by stream, until they are put in its place.
struct Later(Mutex<Option<Vec<FileGroup>>>);

/// `files` by stream, or a stand-in for them where they are many and `state` has
/// the rule that puts them in its place.
pub(crate) fn stood_in_for(files: Vec<FileGroup>, state: &dyn Session) -> Vec<FileGroup> {
    let many = files.iter().map(FileGroup::len).sum::<usize>();
    if many <= FEW || !state.physical_optimizers().iter().any(|rule| rule.name() == Named.name()) {
        return files;
    }
    let mut streams = vec![FileGroup::new(Vec::new()); files.len()];
    let stand_in = PartitionedFile::new(format!("{many}-row-groups-named-when-the-plan-is-made"), 0);
    streams[0].push(stand_in.with_extension(Later(Mutex::new(Some(files)))));
    streams
}

/// `plan` with the files of each scan of it in their place.
pub(crate) fn named(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|step| {
        let Some((scan, config)) = step.downcast_ref::<DataSourceExec>().and_then(|scan| Some((scan, scan.data_source().downcast_ref::<FileScanConfig>()?))) else { return Ok(Transformed::no(step)) };
        let Some(later) = config.file_groups.first().and_then(|files| files.iter().next()?.extension::<Later>()) else { return Ok(Transformed::no(step)) };
        // There is one scan for each stand-in. Were there two, the second is not
        // to be run as one of no files.
        let files = later.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
        let files = files.ok_or_else(|| DataFusionError::Internal("the files of a scan were put in its plan before".to_string()))?;
        let config = FileScanConfigBuilder::from(config.clone()).with_file_groups(files).build();
        Ok(Transformed::yes(Arc::new(scan.clone().with_data_source(Arc::new(config))) as Arc<dyn ExecutionPlan>))
    })
    .data()
}

/// The rule that does so. It comes after DataFusion's own and before those of
/// this reader that go by what is beside each file.
#[derive(Debug)]
pub(crate) struct Named;

impl PhysicalOptimizerRule for Named {
    fn name(&self) -> &str {
        "RowGroupsNamed"
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        named(plan)
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use crate::short::tests::{made, put_as, records};
    use crate::{Engine, Options};
    use siglake::{batch::Shape, parquet_out::ParquetOptions};

    /// The rules before the one that names a scan's files are given none of
    /// them, and copy none; those after it, and the reading, are given all.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_files_of_a_scan_are_named_when_its_plan_is_made() {
        let dir = std::env::temp_dir().join(format!("siglake-later-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "logs").await;
        let how = ParquetOptions { row_group_rows: 10, map_page_rows: 10, ..ParquetOptions::default() };
        for file in 0..3 {
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 1_000, 100, "prompt"), Shape::Otel, true, &how).await;
        }
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap();
        for asked in ["select body from logs where severity_number % 7 = 3", "select body, timestamp_ns from logs where severity_number % 7 = 3 order by timestamp_ns desc limit 5"] {
            let (mut before, mut after) = (0, 0);
            for batch in engine.ctx.sql(&format!("explain verbose {asked}")).await.unwrap().collect().await.unwrap() {
                let said = |column: usize, row: usize| arrow::util::display::array_value_to_string(batch.column(column), row).unwrap();
                for row in (0..batch.num_rows()).filter(|&row| said(1, row).contains("DataSourceExec")) {
                    let files = said(1, row).matches("f0.parquet").count();
                    let named = after > 0 || said(0, row).contains("RowGroupsNamed");
                    assert_eq!((files > 0, said(1, row).contains("-row-groups-named-when-the-plan-is-made")), (named, !named), "{asked}: {}: {}", said(0, row), said(1, row));
                    *if named { &mut after } else { &mut before } += 1;
                }
            }
            // A step that changes nothing is said to be as the one before it.
            assert!(before > 2 && after > 1, "{asked}: {before}, {after}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
