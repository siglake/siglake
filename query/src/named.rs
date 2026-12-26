//! A data file that cannot be read is named.
//!
//! What DataFusion says of a page that cannot be read, as of one whose
//! bytes are not those its checksum was made of, does not say of which file
//! it is, and a table may have thousands. The last rule a plan is made by
//! has each scan of a table's files say it ([`NamedFiles`]): what goes wrong
//! with what a file holds is told with the file's name before it.

use std::fmt;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::error::ArrowError;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::{FileOpener, FileScanConfig, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{DisplayFormatType, ExecutionPlan};
use datafusion_datasource::morsel::{Morsel, MorselPlan, MorselPlanner, Morselizer};
use datafusion_datasource::PartitionedFile;
use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::ObjectStore;

/// The rule: a scan of Parquet files says which file it could not read. It
/// runs after every other, which look at a scan for what it reads and put
/// more into it.
#[derive(Debug, Default)]
pub struct NamedFiles;

impl PhysicalOptimizerRule for NamedFiles {
    fn name(&self) -> &str {
        "NamedFiles"
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        naming(plan)
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `plan`, each scan of Parquet files in it saying which it could not read.
pub(crate) fn naming(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_down(|node| {
        let Some(scan) = node.downcast_ref::<DataSourceExec>() else { return Ok(Transformed::no(node)) };
        let Some((config, _)) = scan.downcast_to_file_source::<ParquetSource>() else { return Ok(Transformed::no(node)) };
        let mut config = config.clone();
        config.file_source = Arc::new(Named(config.file_source));
        Ok(Transformed::yes(Arc::new(scan.clone().with_data_source(Arc::new(config)))))
    })
    .data()
}

/// The scan of Parquet files `scan` is, whether it names them or not.
pub(crate) fn parquet(scan: &DataSourceExec) -> Option<(&FileScanConfig, &ParquetSource)> {
    if let Some((config, Named(source))) = scan.downcast_to_file_source::<Named>() {
        return Some((config, source.downcast_ref::<ParquetSource>()?));
    }
    scan.downcast_to_file_source::<ParquetSource>()
}

/// `source`, made anew of the source `like` scans with, naming the files it
/// cannot read where that one does: a scan taken in turns makes one for each
/// turn ([`crate::figures`]).
pub(crate) fn as_in(like: &FileScanConfig, source: Arc<dyn FileSource>) -> Arc<dyn FileSource> {
    match like.file_source.downcast_ref::<Named>() {
        Some(_) => Arc::new(Named(source)),
        None => source,
    }
}

/// A file that could not be read, and why.
#[derive(Debug)]
struct OfFile {
    file: Arc<str>,
    why: DataFusionError,
}

impl fmt::Display for OfFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} cannot be read: {}", self.file, self.why)
    }
}

impl std::error::Error for OfFile {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.why)
    }
}

/// `why`, met as `file` was read, with its name where it is of what the
/// file holds: a condition is held against rows while they are read, and
/// what is wrong with the question is not the file's.
fn of(file: &Arc<str>, why: DataFusionError) -> DataFusionError {
    let of_the_file = match why.find_root() {
        DataFusionError::ParquetError(_) => true,
        DataFusionError::ArrowError(arrow, _) => matches!(arrow.as_ref(), ArrowError::ParquetError(_)),
        _ => false,
    };
    match of_the_file && !why.to_string().contains(&**file) {
        true => DataFusionError::External(Box::new(OfFile { file: file.clone(), why })),
        false => why,
    }
}

/// A source of Parquet files as it is, but for what it says of a file that
/// cannot be read.
struct Named(Arc<dyn FileSource>);

impl FileSource for Named {
    fn create_file_opener(&self, store: Arc<dyn ObjectStore>, config: &FileScanConfig, partition: usize) -> Result<Arc<dyn FileOpener>> {
        self.0.create_file_opener(store, config, partition)
    }

    fn create_morselizer(&self, store: Arc<dyn ObjectStore>, config: &FileScanConfig, partition: usize) -> Result<Box<dyn Morselizer>> {
        Ok(Box::new(Files(self.0.create_morselizer(store, config, partition)?)))
    }

    fn table_schema(&self) -> &TableSchema {
        self.0.table_schema()
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(Named(self.0.with_batch_size(batch_size)))
    }

    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        self.0.filter()
    }

    fn exact_filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        self.0.exact_filter()
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        self.0.projection()
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        self.0.metrics()
    }

    fn file_type(&self) -> &str {
        self.0.file_type()
    }

    fn fmt_extra(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.0.fmt_extra(t, f)
    }

    fn supports_repartitioning(&self) -> bool {
        self.0.supports_repartitioning()
    }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        self.0.apply_expressions(f)
    }
}

#[derive(Debug)]
struct Files(Box<dyn Morselizer>);

impl Morselizer for Files {
    fn plan_file(&self, file: PartitionedFile) -> Result<Box<dyn MorselPlanner>> {
        let named: Arc<str> = file.object_meta.location.as_ref().into();
        match self.0.plan_file(file) {
            Ok(planner) => Ok(Box::new(Planner { planner, file: named })),
            Err(why) => Err(of(&named, why)),
        }
    }
}

/// What a file is still to be read by.
#[derive(Debug)]
struct Planner {
    planner: Box<dyn MorselPlanner>,
    file: Arc<str>,
}

impl MorselPlanner for Planner {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        let Planner { planner, file } = *self;
        let Some(mut plan) = planner.plan().map_err(|why| of(&file, why))? else { return Ok(None) };
        let morsels = plan.take_morsels().into_iter().map(|morsel| Box::new(Part { morsel, file: file.clone() }) as Box<dyn Morsel>).collect();
        let planners = plan.take_ready_planners().into_iter().map(|planner| Box::new(Planner { planner, file: file.clone() }) as Box<dyn MorselPlanner>).collect();
        let mut named = MorselPlan::new().with_morsels(morsels).with_planners(planners);
        if let Some(pending) = plan.take_pending_planner() {
            named.set_pending_planner(async move {
                match pending.into_future().await {
                    Ok(planner) => Ok(Box::new(Planner { planner, file }) as Box<dyn MorselPlanner>),
                    Err(why) => Err(of(&file, why)),
                }
            });
        }
        Ok(Some(named))
    }
}

/// Rows of a file, read as they are asked for.
#[derive(Debug)]
struct Part {
    morsel: Box<dyn Morsel>,
    file: Arc<str>,
}

impl Morsel for Part {
    fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
        let Part { morsel, file } = *self;
        morsel.into_stream().map(move |rows| rows.map_err(|why| of(&file, why))).boxed()
    }
}

#[cfg(test)]
mod tests {
    use datafusion_datasource::morsel::PendingMorselPlanner;
    use parquet::errors::ParquetError;

    use super::*;

    /// A file whose reading goes wrong where it is waited for.
    #[derive(Debug)]
    struct Waits(fn() -> DataFusionError);

    impl MorselPlanner for Waits {
        fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
            let why = self.0;
            Ok(Some(MorselPlan::new().with_pending_planner(async move { Err(why()) })))
        }
    }

    #[tokio::test]
    async fn a_file_is_named_where_it_is_waited_for() {
        let said = async |why: fn() -> DataFusionError| {
            let planner = Box::new(Planner { planner: Box::new(Waits(why)), file: "data/one.parquet".into() });
            let pending: PendingMorselPlanner = planner.plan().unwrap().unwrap().take_pending_planner().unwrap();
            pending.into_future().await.unwrap_err().to_string()
        };
        let damaged = said(|| DataFusionError::ParquetError(Box::new(ParquetError::General("eof".to_string())))).await;
        assert!(damaged.contains("data/one.parquet cannot be read: ") && damaged.contains("eof"), "{damaged}");
        let asked = said(|| DataFusionError::Plan("no such column".to_string())).await;
        assert!(!asked.contains("data/one.parquet"), "{asked}");
    }
}
