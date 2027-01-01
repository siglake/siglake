//! Reading what is asked of a record's attributes by key from a file's
//! copy of the short ones.
//!
//! A map of attributes is one column of a data file, its values one after
//! another, so the name of the model a span called is read by reading the
//! conversation the span carries beside it. A file in which long values
//! are most of what such a map holds keeps a second map of the entries
//! whose values are short, and says in its footer under which keys a row
//! group has a long value ([`siglake::batch::short_copy`]). The table has
//! no such column. A scan that reads the map only by keys, none of them
//! one a row group has a long value under, is given that row group with
//! the copy's column chunks where the map's are: it reads the map, as it
//! was told to, from the bytes of the copy, and what it reads is the same.
//!
//! Which keys a scan reads a map by is known when DataFusion has put what
//! is taken of the map into the scan ([`ByKey`]), and is told to the
//! reader of each file with the file ([`Asked`]).
//!
//! A scan that takes nothing of a map but its keys, `map_keys(map)`, is
//! given each file as though the map's column were a list, of its keys: the
//! two are written alike but for the column of the values, which the footer
//! the scan reads by then does not speak of ([`Way::left`]). Of that list
//! the scan makes the map again, with nothing under any key ([`KeysOf`]),
//! and no value is fetched, unpacked or put into an array.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{new_null_array, Array, AsArray, MapArray, RecordBatch, StructArray};
use arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinSide, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_expr_adapter::{DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::{build_join_schema, ColumnIndex};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, StandardWindowExpr, WindowAggExec};
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::ARROW_SCHEMA_META_KEY;
use parquet::basic::LogicalType;
use parquet::errors::ParquetError;
use parquet::file::metadata::page_index::PageIndexProvider;
use parquet::file::metadata::{ColumnChunkMetaData, FileMetaData, ParquetMetaData, ParquetMetaDataBuilder, RowGroupMetaData};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::schema::types::{SchemaDescriptor, Type};
use siglake::batch::Shape;

/// The maps of attributes a scan reads by key and in no other way, each
/// with the keys; and those of which it reads the keys and nothing else.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Asked {
    pub maps: BTreeMap<String, BTreeSet<String>>,
    pub names: BTreeSet<String>,
}

/// The maps a file may keep a copy of: a record's own, whatever the table.
fn copied(name: &str) -> bool {
    [Shape::Otel, Shape::Traces, Shape::Metrics].into_iter().filter_map(siglake::batch::own_attributes).any(|own| own == name)
}

/// The map a file may keep a copy of that `expr` is, when it is one whole.
fn map_of(expr: &Arc<dyn PhysicalExpr>) -> Option<String> {
    expr.downcast_ref::<Column>().map(|column| column.name().to_string()).filter(|name| copied(name))
}

/// What `expr` takes by a key, when it does: of what, the key, and what
/// else it is given. The value under a key is `map['key']`, and the
/// function of the map, the three of typed values beside it, and the key.
fn by_key(expr: &Arc<dyn PhysicalExpr>) -> Option<(&Arc<dyn PhysicalExpr>, String, &[Arc<dyn PhysicalExpr>])> {
    let key_of = |expr: &Arc<dyn PhysicalExpr>| match expr.downcast_ref::<Literal>()?.value() {
        ScalarValue::Utf8(Some(key)) | ScalarValue::LargeUtf8(Some(key)) | ScalarValue::Utf8View(Some(key)) => Some(key.clone()),
        _ => None,
    };
    let call = expr.downcast_ref::<ScalarFunctionExpr>()?;
    match (call.name(), call.args()) {
        ("get_field", [of, key]) => Some((of, key_of(key)?, &call.args()[..0])),
        (crate::text::ATTRIBUTE, [of, beside @ .., key]) => Some((of, key_of(key)?, beside)),
        _ => None,
    }
}

/// The column whose keys `expr` is, where it is `map_keys` of one.
fn names_of(expr: &Arc<dyn PhysicalExpr>) -> Option<&Column> {
    let call = expr.downcast_ref::<ScalarFunctionExpr>().filter(|call| call.name() == "map_keys")?;
    let [of] = call.args() else { return None };
    of.downcast_ref::<Column>()
}

/// Note in `uses` how `expr` reads each such map, and any column whose keys
/// it asks for.
fn note(expr: &Arc<dyn PhysicalExpr>, uses: &mut BTreeMap<String, Read>) {
    if let Some((map, key, beside)) = by_key(expr).and_then(|(of, key, beside)| Some((map_of(of)?, key, beside))) {
        uses.entry(map).or_default().and(&Read::Keys(BTreeSet::from([key])));
        for other in beside {
            note(other, uses);
        }
        return;
    }
    if let Some(column) = names_of(expr) {
        uses.entry(column.name().to_string()).or_default().and(&Read::Names);
        return;
    }
    if let Some(column) = expr.downcast_ref::<Column>() {
        uses.insert(column.name().to_string(), Read::Whole);
        return;
    }
    for child in expr.children() {
        note(child, uses);
    }
}

/// How what is above a node of a plan reads one of the columns the node
/// gives: not at all, by these keys alone, for its keys and no value, or in
/// some other way.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
enum Read {
    #[default]
    No,
    Keys(BTreeSet<String>),
    Names,
    Whole,
}

impl Read {
    /// Read as `other` says as well.
    fn and(&mut self, other: &Read) {
        *self = match (std::mem::take(self), other) {
            (Read::No, other) => other.clone(),
            (own, Read::No) => own,
            (Read::Keys(mut own), Read::Keys(other)) => {
                own.extend(other.iter().cloned());
                Read::Keys(own)
            }
            (Read::Names, Read::Names) => Read::Names,
            _ => Read::Whole,
        };
    }
}

/// Note in `reads`, which are of the columns `expr` is worked out of, how
/// it reads each: by a key, for its keys, or in some other way.
fn mark(expr: &Arc<dyn PhysicalExpr>, reads: &mut [Read]) {
    if let Some((of, key, beside)) = by_key(expr) {
        if let Some(read) = of.downcast_ref::<Column>().and_then(|column| reads.get_mut(column.index())) {
            read.and(&Read::Keys(BTreeSet::from([key])));
            for other in beside {
                mark(other, reads);
            }
            return;
        }
    }
    if let Some(read) = names_of(expr).and_then(|column| reads.get_mut(column.index())) {
        read.and(&Read::Names);
        return;
    }
    if let Some(column) = expr.downcast_ref::<Column>() {
        if let Some(read) = reads.get_mut(column.index()) {
            *read = Read::Whole;
        }
        return;
    }
    for child in expr.children() {
        mark(child, reads);
    }
}

/// One column of a join is read as `read` says: so is the column it is of
/// one of its two sides, if of either.
fn of_a_side(below: &mut [Vec<Read>; 2], of: &ColumnIndex, read: &Read) -> Option<()> {
    let side = match of.side {
        JoinSide::Left => &mut below[0],
        JoinSide::Right => &mut below[1],
        JoinSide::None => return Some(()),
    };
    side.get_mut(of.index)?.and(read);
    Some(())
}

/// How `node`, whose own columns are read as `read` says, reads the
/// columns of each node below it. A scan hands a map on whole when what
/// takes a value of it by a key is not the scan's to work out: DataFusion
/// puts into the scan what a filter, a sort, a join or an aggregate takes
/// of a map and leaves the argument of a window function where it is,
/// since a window names its column after its expression (56.0.0,
/// `extract_leaf_expressions.rs`). So the map is followed up the plan to
/// whatever reads it, through the kinds of node that hand a column on as
/// it is or say by what expressions they read it. None of any other kind:
/// the columns below it are taken to be read whole.
fn reads_below(node: &Arc<dyn ExecutionPlan>, read: &[Read]) -> Option<Vec<Vec<Read>>> {
    let children = node.children();
    let width = children.first()?.schema().fields().len();
    // The node's columns are the one below's, in their order.
    let handed = || (children.len() == 1 && read.len() == width).then(|| read.to_vec());
    let one = |below: Vec<Read>| Some(vec![below]);
    if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
        let mut below = vec![Read::No; width];
        for (at, of) in projection.expr().iter().enumerate() {
            match of.expr.downcast_ref::<Column>() {
                Some(column) => below.get_mut(column.index())?.and(read.get(at)?),
                None => mark(&of.expr, &mut below),
            }
        }
        return one(below);
    }
    if let Some(filter) = node.downcast_ref::<FilterExec>() {
        let mut below = match filter.projection() {
            None => handed()?,
            Some(kept) => {
                let mut below = vec![Read::No; width];
                for (at, &of) in kept.iter().enumerate() {
                    below.get_mut(of)?.and(read.get(at)?);
                }
                below
            }
        };
        mark(filter.predicate(), &mut below);
        return one(below);
    }
    // A window's columns are those below it and then one a function.
    let windows = node.downcast_ref::<BoundedWindowAggExec>().map(|window| window.window_expr()).or(node.downcast_ref::<WindowAggExec>().map(|window| window.window_expr()));
    if let Some(windows) = windows {
        // A window function reads what it says it is given, what it is
        // partitioned by and what it is ordered by. An aggregate over a
        // window may read by a filter besides, which is not to be had of
        // it here: below a node with one, everything is read whole.
        if windows.iter().any(|window| window.as_any().downcast_ref::<StandardWindowExpr>().is_none()) {
            return None;
        }
        let mut below = read.get(..width)?.to_vec();
        for window in windows {
            for of in window.expressions().iter().chain(window.partition_by()).chain(window.order_by().iter().map(|by| &by.expr)) {
                mark(of, &mut below);
            }
        }
        return one(below);
    }
    if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
        // The last step of an aggregate made in two reads all of what the
        // first worked out, and its expressions are of the first's rows.
        if !matches!(aggregate.mode(), AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned) {
            return one(vec![Read::Whole; width]);
        }
        let mut below = vec![Read::No; width];
        for of in aggregate.group_expr().input_exprs().iter().chain(aggregate.filter_expr().iter().flatten()) {
            mark(of, &mut below);
        }
        for function in aggregate.aggr_expr() {
            for of in function.expressions().iter().chain(function.order_bys().iter().map(|by| &by.expr)) {
                mark(of, &mut below);
            }
        }
        return one(below);
    }
    let sorted = node.downcast_ref::<SortExec>().map(|sort| sort.expr()).or(node.downcast_ref::<SortPreservingMergeExec>().map(|merge| merge.expr()));
    if let Some(sorted) = sorted {
        let mut below = handed()?;
        for by in sorted.iter() {
            mark(&by.expr, &mut below);
        }
        return one(below);
    }
    if let Some(repartition) = node.downcast_ref::<RepartitionExec>() {
        let mut below = handed()?;
        if let Partitioning::Hash(by, _) = repartition.partitioning() {
            for of in by {
                mark(of, &mut below);
            }
        }
        return one(below);
    }
    if node.downcast_ref::<CoalescePartitionsExec>().is_some() || node.downcast_ref::<CooperativeExec>().is_some() || node.downcast_ref::<GlobalLimitExec>().is_some() || node.downcast_ref::<LocalLimitExec>().is_some() {
        return one(handed()?);
    }
    if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        let (left, right) = (join.left().schema(), join.right().schema());
        let mut below = [vec![Read::No; left.fields().len()], vec![Read::No; right.fields().len()]];
        // A join's columns are those of its sides, and which of whose each is.
        let given = build_join_schema(&left, &right, join.join_type()).1;
        for (at, read) in read.iter().enumerate() {
            let of = join.projection.as_ref().map_or(Some(at), |kept| kept.get(at).copied())?;
            of_a_side(&mut below, given.get(of)?, read)?;
        }
        for (one, other) in join.on() {
            mark(one, &mut below[0]);
            mark(other, &mut below[1]);
        }
        // What else a pair of rows is held to is said of columns of its own.
        if let Some(filter) = join.filter() {
            let mut own = vec![Read::No; filter.column_indices().len()];
            mark(filter.expression(), &mut own);
            for (of, read) in filter.column_indices().iter().zip(&own) {
                of_a_side(&mut below, of, read)?;
            }
        }
        return Some(below.into());
    }
    if node.downcast_ref::<UnionExec>().is_some() {
        return children.iter().map(|child| (child.schema().fields().len() == read.len()).then(|| read.to_vec())).collect();
    }
    None
}

/// What a scan of `source` reads by key alone, where it reads anything so:
/// what it works out itself, and what it hands on whole to be read as
/// `read` says, column by column of the `given` it gives.
fn asked_of(source: &ParquetSource, given: &Schema, read: &[Read]) -> Option<Asked> {
    // With no list of what it gives, a scan gives every column whole.
    let projection = source.projection()?;
    // How a column is read is known where the scan gives what the list
    // says and nothing else.
    let known = read.len() == given.fields().len() && projection.iter().map(|of| of.alias.as_str()).eq(given.fields().iter().map(|field| field.name().as_str()));
    let mut uses: BTreeMap<String, Read> = BTreeMap::new();
    for (at, expr) in projection.expr_iter().enumerate() {
        match (expr.downcast_ref::<Column>(), read.get(at).filter(|_| known)) {
            // Handed on whole, and read above by keys alone, or for its keys.
            (Some(map), Some(by @ Read::Keys(_))) if copied(map.name()) => uses.entry(map.name().to_string()).or_default().and(by),
            (Some(map), Some(by @ Read::Names)) => uses.entry(map.name().to_string()).or_default().and(by),
            _ => note(&expr, &mut uses),
        }
    }
    if let Some(predicate) = source.filter() {
        note(&predicate, &mut uses);
    }
    let mut asked = Asked::default();
    for (map, read) in uses {
        match read {
            Read::Keys(keys) => _ = asked.maps.insert(map, keys),
            Read::Names if a_map_of_keys(source.table_schema().file_schema(), &map) => _ = asked.names.insert(map),
            Read::No | Read::Names | Read::Whole => {}
        }
    }
    (!asked.maps.is_empty() || !asked.names.is_empty()).then_some(asked)
}

/// Gives a scan the maps it reads the keys of and nothing else, each made of
/// the list of its keys that its files are to it ([`Way::left`]): with those
/// keys, and no value under any. What the scan works out of its columns and
/// what is above it is as it was, `map_keys(map)` among it.
#[derive(Debug)]
struct KeysOf {
    names: BTreeSet<String>,
    inner: Arc<dyn PhysicalExprAdapterFactory>,
}

impl PhysicalExprAdapterFactory for KeysOf {
    fn create(&self, table: SchemaRef, file: SchemaRef) -> Result<Arc<dyn PhysicalExprAdapter>> {
        let mut maps: BTreeMap<String, FieldRef> = BTreeMap::new();
        let fields: Vec<FieldRef> = table
            .fields()
            .iter()
            .map(|field| match file.field_with_name(field.name()) {
                Ok(list) if self.names.contains(field.name()) && matches!(list.data_type(), DataType::List(_)) => {
                    maps.insert(field.name().clone(), field.clone());
                    Arc::new(list.clone())
                }
                _ => field.clone(),
            })
            .collect();
        let table = Arc::new(Schema::new_with_metadata(fields, table.metadata().clone()));
        Ok(Arc::new(KeysOfFile { maps, inner: self.inner.create(table, file)? }))
    }
}

/// [`KeysOf`], for one file.
#[derive(Debug)]
struct KeysOfFile {
    maps: BTreeMap<String, FieldRef>,
    inner: Arc<dyn PhysicalExprAdapter>,
}

impl PhysicalExprAdapter for KeysOfFile {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
        let of_a_list = |expr: Arc<dyn PhysicalExpr>| match expr.downcast_ref::<Column>().and_then(|column| self.maps.get(column.name())) {
            Some(map) => Ok(Transformed::new(Arc::new(MapOfKeys { keys: expr, map: map.clone() }) as Arc<dyn PhysicalExpr>, true, TreeNodeRecursion::Jump)),
            None => Ok(Transformed::no(expr)),
        };
        self.inner.rewrite(expr)?.transform_down(of_a_list).data()
    }
}

/// The map of a list of keys, without a value under any.
#[derive(Debug, Clone, Eq)]
struct MapOfKeys {
    keys: Arc<dyn PhysicalExpr>,
    map: FieldRef,
}

// By hand: of a `dyn` within an `Arc` the compiler derives neither (rust-lang/rust#78808).
impl PartialEq for MapOfKeys {
    fn eq(&self, other: &Self) -> bool {
        self.keys.eq(&other.keys) && self.map == other.map
    }
}

impl std::hash::Hash for MapOfKeys {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.keys.hash(state);
        self.map.hash(state);
    }
}

impl std::fmt::Display for MapOfKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "keys_of({})", self.keys)
    }
}

impl PhysicalExpr for MapOfKeys {
    fn return_field(&self, _input: &Schema) -> Result<FieldRef> {
        Ok(self.map.clone())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let keys = self.keys.evaluate(batch)?.into_array(batch.num_rows())?;
        let odd = || DataFusionError::Internal(format!("{self} is read of {} to be {}", keys.data_type(), self.map.data_type()));
        let (Some(list), DataType::Map(entry, sorted)) = (keys.as_list_opt::<i32>(), self.map.data_type()) else { return Err(odd()) };
        let DataType::Struct(fields) = entry.data_type() else { return Err(odd()) };
        let [key, value] = fields.as_ref() else { return Err(odd()) };
        let columns = vec![arrow::compute::cast(list.values(), key.data_type())?, new_null_array(value.data_type(), list.values().len())];
        let entries = StructArray::try_new(fields.clone(), columns, None)?;
        Ok(ColumnarValue::Array(Arc::new(MapArray::try_new(entry.clone(), list.offsets().clone(), entries, list.nulls().cloned(), *sorted)?)))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.keys]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        let [keys] = <[_; 1]>::try_from(children).map_err(|_| DataFusionError::Internal("a map is made of one list of keys".to_string()))?;
        Ok(Arc::new(MapOfKeys { keys, map: self.map.clone() }))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

/// Whether a column of `schema` is a map whose keys may stand without their
/// values: every map of a table is.
fn a_map_of_keys(schema: &Schema, name: &str) -> bool {
    let Ok(field) = schema.field_with_name(name) else { return false };
    let DataType::Map(entry, _) = field.data_type() else { return false };
    matches!(entry.data_type(), DataType::Struct(fields) if fields.len() == 2 && fields[1].is_nullable())
}

/// `node` with the scans under it told which maps of attributes they read
/// by key alone, its own columns being read as `read` says.
fn told(node: Arc<dyn ExecutionPlan>, read: &[Read]) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(scan) = node.downcast_ref::<DataSourceExec>() {
        let Some((config, source)) = scan.downcast_to_file_source::<ParquetSource>() else { return Ok(node) };
        let (Some(asked), Some(inner)) = (asked_of(source, &node.schema(), read), source.parquet_file_reader_factory().cloned()) else { return Ok(node) };
        let mut config = crate::provider::asked_of_long_rows(config.clone(), &asked);
        if !asked.names.is_empty() {
            let inner = config.expr_adapter_factory.take().unwrap_or_else(|| Arc::new(DefaultPhysicalExprAdapterFactory));
            config.expr_adapter_factory = Some(Arc::new(KeysOf { names: asked.names.clone(), inner }));
        }
        let source = source.clone().with_parquet_file_reader_factory(Arc::new(Telling { inner, asked: Arc::new(asked) }));
        let config = FileScanConfigBuilder::from(config).with_source(Arc::new(source)).build();
        return Ok(Arc::new(scan.clone().with_data_source(Arc::new(config))));
    }
    let children: Vec<Arc<dyn ExecutionPlan>> = node.children().into_iter().cloned().collect();
    if children.is_empty() {
        return Ok(node);
    }
    let below = reads_below(&node, read).filter(|below| below.len() == children.len());
    let mut with = Vec::with_capacity(children.len());
    for (at, child) in children.iter().enumerate() {
        let read = match &below {
            Some(below) => below[at].clone(),
            None => vec![Read::Whole; child.schema().fields().len()],
        };
        with.push(told(child.clone(), &read)?);
    }
    // The node itself where no scan under it was told anything.
    datafusion::physical_plan::execution_plan::replace_children_if_necessary(node, with)
}

/// Tells the scans of a plan which maps of attributes they read by key
/// alone ([`Asked`]). It runs after DataFusion's own rules, which put what
/// a question takes of a map into the scan where they can: `map['key']` is
/// then the scan's to give, and the map is no column it hands on. Where
/// they cannot, the map is followed to what reads it ([`reads_below`]).
#[derive(Debug, Default)]
pub struct ByKey;

impl PhysicalOptimizerRule for ByKey {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        // What a plan gives is read whole by whoever asked.
        let whole = vec![Read::Whole; plan.schema().fields().len()];
        told(plan, &whole)
    }

    fn name(&self) -> &str {
        "attributes_by_key"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Gives each file to the scan's own maker of readers with what the scan
/// asks of its maps: the maker is reached through nothing else.
#[derive(Debug)]
struct Telling {
    inner: Arc<dyn ParquetFileReaderFactory>,
    asked: Arc<Asked>,
}

impl ParquetFileReaderFactory for Telling {
    fn create_reader(&self, partition_index: usize, file: PartitionedFile, metadata_size_hint: Option<usize>, metrics: &ExecutionPlanMetricsSet) -> Result<Box<dyn AsyncFileReader + Send>> {
        self.inner.create_reader(partition_index, file.with_extension(self.asked.clone()), metadata_size_hint, metrics)
    }
}

/// A leaf column of a map that is read from the copy's: where each is
/// among the file's leaf columns, and in which row groups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Swap {
    full: usize,
    short: usize,
    groups: Vec<bool>,
}

/// How a scan reads a file, where not as its footer says.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Way {
    /// What is read from the file's copies.
    pub swaps: Vec<Swap>,
    /// The leaf columns the scan is not told of, in their order: the values
    /// of the maps it reads the keys of and nothing else. Each such map is
    /// a list of its keys to it.
    pub left: Vec<usize>,
}

/// The two leaf columns of the map `name`: its keys and its values.
fn leaves(schema: &SchemaDescriptor, name: &str) -> Option<[usize; 2]> {
    let of: Vec<usize> = (0..schema.num_columns()).filter(|&leaf| schema.column(leaf).path().parts().first().is_some_and(|root| root == name)).collect();
    <[usize; 2]>::try_from(of).ok()
}

/// How a file with `footer` is read when `asked` is asked of it: None where
/// it is as the footer says, as of a file without a copy and a scan that
/// takes values of every map it reads.
pub fn way(footer: &ParquetMetaData, asked: &Asked) -> Option<Way> {
    let schema = footer.file_metadata().schema_descr();
    let mut left: Vec<usize> = asked.names.iter().filter_map(|map| Some(leaves(schema, map)?[1])).collect();
    left.sort_unstable();
    let way = Way { swaps: swaps(footer, asked).unwrap_or_default(), left };
    (way != Way::default()).then_some(way)
}

/// What of a file with `footer` is read from its copies when `asked` is
/// asked of it: None where nothing is, as of a file without a copy.
fn swaps(footer: &ParquetMetaData, asked: &Asked) -> Option<Vec<Swap>> {
    let said = siglake::parquet_out::short_footer(footer)?;
    let schema = footer.file_metadata().schema_descr();
    let leaves = |name: &str| leaves(schema, name);
    // The copy stands for the map where its columns are read as the map's
    // are: the same kind of value at the same depth.
    let alike = |a: usize, b: usize| {
        let (a, b) = (schema.column(a), schema.column(b));
        a.physical_type() == b.physical_type() && a.max_def_level() == b.max_def_level() && a.max_rep_level() == b.max_rep_level() && a.path().parts()[1..] == b.path().parts()[1..]
    };
    let mut swaps = Vec::new();
    for (map, keys) in &asked.maps {
        let Some(copy) = said.maps.get(map) else { continue };
        let groups: Vec<bool> = (0..footer.num_row_groups()).map(|group| copy.holds(group, keys.iter().map(String::as_str))).collect();
        let (Some(full), Some(short)) = (leaves(map), leaves(&siglake::batch::short_name(map))) else { continue };
        if !groups.contains(&true) || !alike(full[0], short[0]) || !alike(full[1], short[1]) {
            continue;
        }
        swaps.extend([0, 1].map(|leaf| Swap { full: full[leaf], short: short[leaf], groups: groups.clone() }));
    }
    (!swaps.is_empty()).then_some(swaps)
}

/// `footer` as a scan is to read it by: in the row groups of each of
/// `way`'s swaps, what it says of the map's column is what the file says of
/// the copy's, where its bytes are and where its pages; and of the columns
/// it leaves out nothing is said.
pub fn view(footer: &ParquetMetaData, Way { swaps, left }: &Way) -> parquet::errors::Result<ParquetMetaData> {
    let schema = footer.file_metadata().schema_descr();
    let mut row_groups = footer.row_groups().to_vec();
    for (g, group) in row_groups.iter_mut().enumerate() {
        for swap in swaps.iter().filter(|swap| swap.groups.get(g).copied().unwrap_or(false)) {
            let short = group.column(swap.short);
            let mut stands = ColumnChunkMetaData::builder(schema.column(swap.full))
                .set_encodings_mask(*short.encodings_mask())
                .set_num_values(short.num_values())
                .set_compression(short.compression())
                .set_total_compressed_size(short.compressed_size())
                .set_total_uncompressed_size(short.uncompressed_size())
                .set_data_page_offset(short.data_page_offset())
                .set_dictionary_page_offset(short.dictionary_page_offset())
                .set_offset_index_offset(short.offset_index_offset())
                .set_offset_index_length(short.offset_index_length())
                .set_column_index_offset(short.column_index_offset())
                .set_column_index_length(short.column_index_length())
                .set_unencoded_byte_array_data_bytes(short.unencoded_byte_array_data_bytes());
            if let Some(mask) = short.page_encoding_stats_mask() {
                stands = stands.set_page_encoding_stats_mask(*mask);
            }
            group.columns_mut()[swap.full] = stands.build()?;
        }
    }
    let kept: Vec<usize> = (0..schema.num_columns()).filter(|leaf| !left.contains(leaf)).collect();
    let mut said = footer.file_metadata().clone();
    if !left.is_empty() {
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(of_lists(schema, left)?)));
        let orders = said.column_orders().map(|orders| kept.iter().filter_map(|&leaf| orders.get(leaf).copied()).collect());
        // Not what an Arrow writer says of the columns' types beside them: it says that the map is one.
        let beside = said.key_value_metadata().map(|beside| beside.iter().filter(|entry| entry.key != ARROW_SCHEMA_META_KEY).cloned().collect());
        said = FileMetaData::new(said.version(), said.num_rows(), said.created_by().map(str::to_string), beside, schema.clone(), orders);
        for group in &mut row_groups {
            let columns = kept.iter().map(|&leaf| group.column(leaf).clone()).collect();
            let mut with = RowGroupMetaData::builder(schema.clone()).set_num_rows(group.num_rows()).set_total_byte_size(group.total_byte_size()).set_column_metadata(columns);
            if let Some(ordinal) = group.ordinal() {
                with = with.set_ordinal(ordinal);
            }
            if let Some(offset) = group.file_offset() {
                with = with.set_file_offset(offset);
            }
            *group = with.build()?;
        }
    }
    let page_index = footer.page_index().map(|inner| Arc::new(Swapped { inner: inner.clone(), swaps: swaps.to_vec(), kept }) as Arc<dyn PageIndexProvider>);
    Ok(ParquetMetaDataBuilder::new(said).set_row_groups(row_groups).set_page_index(page_index).build())
}

/// The columns of `schema` with each map whose values are among `left` as
/// the list of its keys. A map and a list are written alike: a group for
/// the row, a repeated one for each entry, and in it the key and the value
/// or the item, so that a key is as deep in the one as in the other.
fn of_lists(schema: &SchemaDescriptor, left: &[usize]) -> parquet::errors::Result<Type> {
    let of: Vec<usize> = left.iter().map(|&leaf| schema.get_column_root_idx(leaf)).collect();
    let mut roots = schema.root_schema().get_fields().to_vec();
    for root in of {
        let map = &roots[root];
        let odd = || ParquetError::General(format!("the column {} is no map of keys and values", map.name()));
        let [entries] = map.get_fields() else { return Err(odd()) };
        let [key, _] = entries.get_fields() else { return Err(odd()) };
        let entries = Arc::new(Type::group_type_builder(entries.name()).with_repetition(entries.get_basic_info().repetition()).with_fields(vec![key.clone()]).build()?);
        roots[root] = Arc::new(Type::group_type_builder(map.name()).with_repetition(map.get_basic_info().repetition()).with_logical_type(Some(LogicalType::List)).with_fields(vec![entries]).build()?);
    }
    Type::group_type_builder(schema.root_schema().name()).with_fields(roots).build()
}

/// A file's page indexes with those of the copy's columns where the
/// map's are, in the row groups read from the copy, and without those of
/// the columns that are left out.
#[derive(Debug)]
struct Swapped {
    inner: Arc<dyn PageIndexProvider>,
    swaps: Vec<Swap>,
    /// The file's leaf columns that are spoken of.
    kept: Vec<usize>,
}

impl Swapped {
    fn at(&self, group: usize, column: usize) -> usize {
        // A column there is none of is given the place of none.
        let column = self.kept.get(column).copied().unwrap_or(usize::MAX);
        self.swaps.iter().find(|swap| swap.full == column && swap.groups.get(group).copied().unwrap_or(false)).map_or(column, |swap| swap.short)
    }
}

impl PageIndexProvider for Swapped {
    fn has_offset_indexes(&self) -> bool {
        self.inner.has_offset_indexes()
    }

    fn has_column_indexes(&self) -> bool {
        self.inner.has_column_indexes()
    }

    fn column_index(&self, row_group_idx: usize, column_idx: usize) -> Option<&ColumnIndexMetaData> {
        self.inner.column_index(row_group_idx, self.at(row_group_idx, column_idx))
    }

    fn offset_index(&self, row_group_idx: usize, column_idx: usize) -> Option<&OffsetIndexMetaData> {
        self.inner.offset_index(row_group_idx, self.at(row_group_idx, column_idx))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use arrow::array::{AsArray, RecordBatch};
    use object_store::ObjectStoreExt;
    use siglake::batch::{col, LogBatchBuilder, Shape};
    use siglake::iceberg::{ColumnStats, DataFile, IndexFile, Table, TableOptions};
    use siglake::index::{IndexSet, Scratch};
    use siglake::parquet_out::{encode_as, writer_properties, ParquetOptions};
    use siglake::sink::{SinkSpec, Store};

    use super::Asked;
    use crate::{Engine, Options};

    /// Text of `len` letters that says nothing twice, as a long value is.
    pub(crate) fn noise(seed: usize, len: usize) -> String {
        let mut x = (seed as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut text = String::with_capacity(len + 16);
        while text.len() < len {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            text.push_str(&format!("{x:016x}"));
        }
        text.truncate(len);
        text
    }

    /// Log records `first..first + rows`, a second apart, each with a long
    /// text among its attributes under `long`, beside two short values and
    /// one that is long in every fifth record. No two of them have one
    /// time, so what is asked of them in the order of their times is asked
    /// in one order.
    ///
    /// The long texts are long enough that a row group's map is more
    /// than the reader asks the store for at once: a scan that reads a
    /// column from the start of a row group and the copy at its end is
    /// otherwise given the map between them in the same request
    /// ([`crate::store::READ_BYTES`]), and nothing could be told from the
    /// bytes it read.
    pub(crate) fn records(first: usize, rows: usize, long: &str) -> RecordBatch {
        records_at(first, rows, long, |i| 1_700_000_000_000_000_000 + i as i64 * 1_000_000_000)
    }

    /// The same rows, each at the time `at` gives its number, in
    /// nanoseconds.
    pub(crate) fn records_at(first: usize, rows: usize, long: &str, at: impl Fn(usize) -> i64) -> RecordBatch {
        const LONG: usize = 2_400;
        let mut b = LogBatchBuilder::new();
        for i in first..first + rows {
            b.log_typed.end_row();
            b.push_timestamp(at(i));
            b.observed_ns.push(0);
            b.trace_id.push(&[(i % 250) as u8 + 1; 16]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(b"INFO");
            b.sev_num.push(9);
            b.service.push(format!("svc-{}", i % 3).as_bytes());
            b.body.push(format!("call {i:06} answered").as_bytes());
            b.res_schema_url.push(b"");
            b.res_attrs.keys().push(b"host.name");
            b.res_attrs.values().push(format!("host-{}", i % 4).as_bytes());
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(b"");
            b.scope_version.push(b"");
            b.scope_attrs.end_row();
            let sometimes = if i % 5 == 0 { noise(i, 300) } else { "s".to_string() };
            for (key, value) in [("model", format!("m{}", i % 3)), (long, noise(i, LONG)), ("tool", format!("t{}", i % 5)), ("sometimes", sometimes)] {
                b.log_attrs.keys().push(key.as_bytes());
                b.log_attrs.values().push(value.as_bytes());
            }
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        b.finish().0
    }

    /// Log records, each of its number in `rows` (`record 7`), all of one
    /// resource with an attribute `k` of a megabyte: a file of a few
    /// kilobytes whose rows each say that megabyte.
    pub(crate) fn of_a_long_value(rows: std::ops::Range<usize>) -> RecordBatch {
        use siglake::pb::{put_bytes, put_fixed64};
        let message = |fields: &[(u32, &[u8])]| {
            let mut out = Vec::new();
            fields.iter().for_each(|(field, bytes)| put_bytes(&mut out, *field, bytes));
            out
        };
        let long = message(&[(1, b"k"), (2, &message(&[(1, &b"v".repeat(1 << 20))]))]);
        let mut under = Vec::new();
        for i in rows {
            let mut row = Vec::new();
            put_fixed64(&mut row, 1, 1_797_000_000_000_000_000 + i as u64);
            put_bytes(&mut row, 5, &message(&[(1, format!("record {i}").as_bytes())]));
            put_bytes(&mut under, 2, &row);
        }
        let mut rows = siglake::otlp::Rows::new(Shape::Otel);
        rows.note_sources();
        rows.decode(&message(&[(1, &[message(&[(1, &message(&[(1, &long)]))]), message(&[(2, &under)])].concat())]));
        rows.finish().0
    }

    /// An empty table of logs under `dir`: where it is, and what writes it.
    pub(crate) async fn made(dir: &std::path::Path, name: &str) -> (String, Store, Table) {
        made_of(dir, name, Shape::Otel).await
    }

    /// The same, of spans or data points or log records.
    async fn made_of(dir: &std::path::Path, name: &str, shape: Shape) -> (String, Store, Table) {
        made_as(dir, name, TableOptions { shape, ..TableOptions::default() }).await
    }

    /// A table of log records whose index holds the values of its fields
    /// beside the words of its text: the service's name is one.
    pub(crate) async fn made_with_fields(dir: &std::path::Path, name: &str) -> (String, Store, Table) {
        made_as(dir, name, TableOptions { fields: true, ..TableOptions::default() }).await
    }

    /// A table as `options` say, new in `dir`.
    pub(crate) async fn made_as(dir: &std::path::Path, name: &str, options: TableOptions) -> (String, Store, Table) {
        let location = format!("file://{}", dir.join(name).display());
        let spec: SinkSpec = location.parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let table = Table::open_or_create(store.clone(), options).await.unwrap();
        (location, store, table)
    }

    /// Commit `rows` to the table as one file with its index, in row
    /// groups of a thousand: as a writer that keeps a copy of the short
    /// attributes writes it, or as one that keeps none.
    async fn put(store: &Store, table: &mut Table, name: &str, rows: &RecordBatch, copies: bool) {
        put_of(store, table, name, rows, Shape::Otel, copies).await
    }

    /// The same, of spans or data points or log records.
    async fn put_of(store: &Store, table: &mut Table, name: &str, rows: &RecordBatch, shape: Shape, copies: bool) {
        put_as(store, table, name, rows, shape, copies, &ParquetOptions { row_group_rows: 1000, ..ParquetOptions::default() }).await
    }

    /// The same, in the row groups and pages `how` says.
    pub(crate) async fn put_as(store: &Store, table: &mut Table, name: &str, rows: &RecordBatch, shape: Shape, copies: bool, how: &ParquetOptions) {
        put_with(store, table, name, rows, shape, copies, how, "time-buckets,group-counts,seg3,positions,fields,minutes").await
    }

    /// The same, with the index `set` names beside it.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn put_with(store: &Store, table: &mut Table, name: &str, rows: &RecordBatch, shape: Shape, copies: bool, how: &ParquetOptions, set: &str) {
        let set: IndexSet = set.parse().unwrap();
        let built = siglake::index::build(rows, shape, &set, how.row_group_rows, &mut Scratch::default()).unwrap();
        let props = writer_properties(how, shape).unwrap();
        let file = encode_as(rows, &props, 0, built.footer, copies).unwrap();
        assert_eq!(siglake::parquet_out::short_footer(&file.metadata).is_some(), copies);
        let times = rows.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().to_vec();
        put_file(store, table, name, file.bytes.clone(), &file.metadata, built.sidecar.expect("an index file"), shape, times).await
    }

    /// The same of log records, with no index of the file that the table
    /// would name.
    pub(crate) async fn put_without_index(store: &Store, table: &mut Table, name: &str, rows: &RecordBatch, how: &ParquetOptions) {
        let built = siglake::index::build(rows, Shape::Otel, &"time-buckets".parse().unwrap(), how.row_group_rows, &mut Scratch::default()).unwrap();
        let file = encode_as(rows, &writer_properties(how, Shape::Otel).unwrap(), 0, built.footer, true).unwrap();
        let times = rows.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().to_vec();
        put_beside(store, table, name, file.bytes.clone(), &file.metadata, None, Shape::Otel, times).await
    }

    /// Commit a data file and its index to the table, whoever wrote them,
    /// whose rows are at `times`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn put_file(store: &Store, table: &mut Table, name: &str, bytes: bytes::Bytes, footer: &parquet::file::metadata::ParquetMetaData, sidecar: bytes::Bytes, shape: Shape, times: Vec<i64>) {
        put_beside(store, table, name, bytes, footer, Some(sidecar), shape, times).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_beside(store: &Store, table: &mut Table, name: &str, bytes: bytes::Bytes, footer: &parquet::file::metadata::ParquetMetaData, sidecar: Option<bytes::Bytes>, shape: Shape, times: Vec<i64>) {
        let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
        let size = bytes.len() as u64;
        store.store.put(&store.key(&data), bytes.into()).await.unwrap();
        if let Some(sidecar) = &sidecar {
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
        }
        let file = DataFile {
            path: store.url_for(&data),
            size,
            rows: footer.file_metadata().num_rows() as u64,
            min_ts_ns: *times.iter().min().unwrap(),
            max_ts_ns: *times.iter().max().unwrap(),
            sorted: shape == Shape::Otel,
            day: None,
            stats: Some(ColumnStats::from_footer(footer)),
            index: sidecar.map(|sidecar| IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: siglake::index::index_tail(&sidecar) }),
            index_blob: None,
        };
        table.append(&[file], None).await.unwrap();
    }

    /// The rows that answer `sql` from a reader that has read nothing yet,
    /// and the bytes it read of the store for them.
    async fn asked(location: &str, sql: &str) -> (String, u64) {
        asked_of_table(location, "logs", Shape::Otel, sql).await
    }

    /// The same, of a table of spans or data points or log records.
    async fn asked_of_table(location: &str, name: &str, shape: Shape, sql: &str) -> (String, u64) {
        let named = |of: Shape| if shape == of { vec![name.to_string()] } else { Vec::new() };
        let options = Options { traces_tables: named(Shape::Traces), metrics_tables: named(Shape::Metrics), ..Options::default() };
        let (rows, stats) = asked_with(location, name, sql, &options).await;
        (rows, stats["bytes"].as_u64().unwrap())
    }

    /// The rows that answer `sql` from a reader of `options` that has
    /// read nothing yet, and what it says answering took.
    pub(crate) async fn asked_with(location: &str, name: &str, sql: &str, options: &Options) -> (String, serde_json::Value) {
        let engine = Engine::with_catalog(&[(name.to_string(), location.to_string())], options, None).unwrap();
        // The table's own files first, which every question reads.
        engine.run(&format!("select count(*) from {name}")).await.unwrap();
        answered(&engine, sql).await
    }

    /// The rows of the reply to `sql`, without what answering took, and
    /// what it took.
    async fn answered(engine: &Engine, sql: &str) -> (String, serde_json::Value) {
        let answer = engine.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err:#}"));
        let reply: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
        (reply["rows"].to_string(), answer.stats)
    }

    /// What a file says of its copies and of how many rows of a long column
    /// to read at one time stays with its footer, before the marks that the
    /// reader puts there, which of its dictionaries hold everything last of
    /// them, and nothing else it says.
    #[tokio::test]
    async fn what_a_file_says_of_how_to_read_it_is_kept_of_its_footer() {
        let props = writer_properties(&ParquetOptions::default(), Shape::Otel).unwrap();
        let said = [("another's", "large"), (siglake::room::WIDE_KEY, "0 7 body"), (siglake::batch::SHORT_FOOTER_KEY, "{}")].map(|(key, said)| (key.to_string(), said.to_string()));
        let rows = records(0, 10, "prompt");
        let (at, mut columns) = (rows.schema().index_of(col::BODY).unwrap(), rows.columns().to_vec());
        columns[at] = Arc::new(arrow::array::StringArray::from(vec!["x".repeat(100_000); 10]));
        for (rows, marks) in [(RecordBatch::try_new(rows.schema(), columns).unwrap(), vec![siglake::room::WIDE_KEY, crate::parquet_io::LONG_KEY]), (rows, vec![])] {
            let file = encode_as(&rows, &props, 0, said.to_vec(), false).unwrap();
            let (store, path) = (object_store::memory::InMemory::new(), object_store::path::Path::from("data/a.parquet"));
            store.put(&path, file.bytes.clone().into()).await.unwrap();
            let footer = crate::parquet_io::Footers::new(1 << 10).get(&store, &path, file.bytes.len() as u64).await.unwrap();
            let kept: Vec<_> = footer.file_metadata().key_value_metadata().unwrap().iter().filter(|said| said.key != "ARROW:schema").map(|said| (said.key.clone(), said.value.clone())).collect();
            let whole = Some((crate::parquet_io::SPILLED.to_string(), Some(String::new())));
            let asked: Vec<_> = said[1..].iter().map(|(key, said)| (key.clone(), Some(said.clone()))).chain(marks.iter().map(|key| (key.to_string(), None))).chain(whole).collect();
            assert_eq!(kept, asked);
        }
    }

    /// A footer as scans by key read it is kept beside the footer it was
    /// made of: the last two ways it was read so and no more, counted with
    /// the footer's bytes, and let go with it.
    #[tokio::test]
    async fn the_ways_a_footer_is_read_by_key_are_two_at_most_and_counted() {
        use crate::parquet_io::Footers;
        let rows = records(0, 3000, "prompt");
        let props = writer_properties(&ParquetOptions { row_group_rows: 1000, ..ParquetOptions::default() }, Shape::Otel).unwrap();
        // A file whose three row groups are said to be long under other
        // keys each, as a merged file's are: what a footer says first of
        // its copies is what is read of it.
        let copy = siglake::batch::ShortCopy { long_keys: vec!["prompt".to_string(), "answer".to_string(), "sometimes".to_string()], row_groups: vec![Some(vec![0]), Some(vec![1]), Some(vec![0, 2])] };
        let said = siglake::batch::ShortFooter { maps: [(col::LOG_ATTRIBUTES.to_string(), copy)].into() };
        let file = encode_as(&rows, &props, 0, vec![(siglake::batch::SHORT_FOOTER_KEY.to_string(), said.json())], true).unwrap();
        assert_eq!(siglake::parquet_out::short_footer(&file.metadata), Some(said));
        let store = object_store::memory::InMemory::new();
        let path = object_store::path::Path::from("data/a.parquet");
        store.put(&path, file.bytes.clone().into()).await.unwrap();
        let footers = Footers::new(1 << 10);
        let whole = Arc::clone(&*footers.get(&store, &path, file.bytes.len() as u64).await.unwrap());
        let counted = || footers.asked().pop().map_or(0, |held| held.2);
        let alone = counted();
        assert_eq!(alone, whole.memory_size());
        let asked = |keys: &[&str]| Asked { maps: [(col::LOG_ATTRIBUTES.to_string(), keys.iter().map(|key| key.to_string()).collect())].into(), ..Asked::default() };

        // By keys no row group is long under, every row group is read
        // from its copy: the footer made for it is kept, and counted.
        let all = footers.by_key(&path, whole.clone(), &asked(&["model"]));
        assert!(!Arc::ptr_eq(&all, &whole));
        let one = counted();
        assert!(one > alone && one - alone <= alone, "a footer of {alone} bytes and {one} with one way it is read by key");
        assert!(Arc::ptr_eq(&footers.by_key(&path, whole.clone(), &asked(&["model", "tool"])), &all));
        assert_eq!(counted(), one);
        // Another way, by a key one row group is long under: kept too.
        let second = footers.by_key(&path, whole.clone(), &asked(&["answer"]));
        let two = counted();
        assert!(!Arc::ptr_eq(&second, &all) && two > one && two - alone <= 2 * alone);
        assert!(Arc::ptr_eq(&footers.by_key(&path, whole.clone(), &asked(&["model"])), &all) && Arc::ptr_eq(&footers.by_key(&path, whole.clone(), &asked(&["answer"])), &second));
        // A third takes the place of the one made first, and no more is
        // held than two.
        let third = footers.by_key(&path, whole.clone(), &asked(&["sometimes"]));
        assert!(!Arc::ptr_eq(&third, &all) && !Arc::ptr_eq(&third, &second));
        assert!(counted() - alone <= 2 * alone && counted() > one);
        assert!(Arc::ptr_eq(&footers.by_key(&path, whole.clone(), &asked(&["sometimes"])), &third));
        // By keys every row group is long under one of, nothing is read
        // from a copy, and the footer is the file's own.
        assert!(Arc::ptr_eq(&footers.by_key(&path, whole.clone(), &asked(&["prompt", "answer"])), &whole));
        // Let go with the footer.
        drop(footers.hold_packed(|_| true));
        assert_eq!(counted(), 0);
    }

    /// The keys of a map are read without its values, of each kind of table
    /// and of any of its maps, and are the keys a scan of the whole map
    /// gives: that of a reader told to read no copies, which is told
    /// nothing of how a map is read. Where a question takes a value of the
    /// map as well, the map is read whole.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_keys_of_a_map_are_read_without_its_values() {
        let dir = std::env::temp_dir().join(format!("siglake-short-keys-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        for (shape, name, batch) in [(Shape::Otel, "logs", records(0, 3_000, "prompt")), (Shape::Traces, "spans", siglake::spangen::generated(3_000, 5)), (Shape::Metrics, "points", siglake::pointgen::generated(3_000, 3).0)] {
            let own = siglake::batch::own_attributes(shape).unwrap();
            let (at, store, mut table) = made_of(&dir, name, shape).await;
            // One file with a copy of its short entries, where there are long ones, and one without.
            put_of(&store, &mut table, "f0", &batch.slice(0, 1_700), shape, shape == Shape::Otel).await;
            put_of(&store, &mut table, "f1", &batch.slice(1_700, 1_300), shape, false).await;
            let opened = |options: Options| {
                let tables = [(name.to_string(), at.clone())];
                let options = match shape {
                    Shape::Traces => Options { traces_tables: vec![name.to_string()], ..options },
                    Shape::Metrics => Options { metrics_tables: vec![name.to_string()], ..options },
                    _ => options,
                };
                Engine::with_catalog(&tables, &options, None).unwrap()
            };
            // No column kept between questions: what each reads is its own, when the footers are there.
            let options = Options { storage_cache_bytes: 0, ..Options::default() };
            let (keys, whole) = (opened(options.clone()), opened(Options { short_copies: false, ..options }));
            let (time, res) = (col::TIMESTAMP_NS, col::RESOURCE_ATTRIBUTES);
            for engine in [&keys, &whole] {
                answered(engine, &format!("select count({own}) from {name}")).await;
            }
            let mut fewer = 0;
            for (sql, alone) in [
                (format!("select k, count(*) as n from (select unnest(map_keys({own})) as k from {name}) group by 1 order by 1"), true),
                (format!("select k, count(*) as n from (select unnest(map_keys({res})) as k from {name}) group by 1 order by 1"), true),
                (format!("select map_keys({own}) as k, count(*) as n from {name} group by 1 order by n, array_to_string(k, ',')"), true),
                (format!("select array_to_string(map_keys({own}), ',') as k, map_keys({res}) as r, {time} from {name} order by {time}, k, array_to_string(r, ',') limit 50"), true),
                (format!("select count(*) as n, sum(cardinality(map_keys({own}))) as entries from {name} where array_has(map_keys({own}), 'model') or cardinality(map_keys({own})) > 0"), true),
                (format!("select count(*) as n, count(map_keys({own}_int)) as whole, sum(array_length(map_keys({own}_int))) as entries from {name}"), true),
                (format!("select {res}['host.name'] as host, k, count(*) as n from (select {res}, unnest(map_keys({own})) as k from {name}) group by 1, 2 order by 1, 2"), true),
                (format!("select k, count(*) as n from (select unnest(map_keys({own})) as k from {name} union all select unnest(map_keys({res})) from {name}) group by 1 order by 1"), true),
                (format!("select count(next) as n, count(distinct next) as d from (select lead(array_to_string(map_keys({own}), ',')) over (order by {time}) as next from {name})"), true),
                // Above a join: of either side, where one side only chooses the other's rows, and where a pair is held to
                // more than what the sides are joined by.
                (format!("select k, count(*) as n from (select unnest(map_keys({own})) as k from {name} where {time} in (select {time} from {name} where {time} % 3 = 0)) group by 1 order by 1"), true),
                (format!("select k, count(*) as n from (select unnest(map_keys({own})) as k from {name} where {time} not in (select {time} from {name} where {time} % 3 = 0)) group by 1 order by 1"), true),
                (format!("select k, sum(n) as n from (select unnest(map_keys(a.{own})) as k, b.n from {name} a join (select {time}, count(*) as n from {name} group by 1) b on a.{time} = b.{time}) group by 1 order by 1"), true),
                (format!("select k, count(*) as n, count(other) as others from (select unnest(map_keys(a.{own})) as k, array_to_string(map_keys(b.{own}), ',') as other from {name} a left join {name} b on a.{time} = b.{time} + 1000 and cardinality(map_keys(a.{own})) <= cardinality(map_keys(b.{own}))) group by 1 order by 1"), true),
                // A value of the map beside its keys, the map itself, and its keys of some rows alone.
                (format!("select {own}['tool'] as tool, map_keys({own}) as k, count(*) as n from {name} group by 1, 2 order by 1, 3, array_to_string(k, ',')"), false),
                (format!("select {own}, map_keys({own}) as k from {name} order by {time}, array_to_string(map_values({own}), ',') limit 20"), false),
                // Its keys above a join, and its values only in what a pair of rows is held to.
                (format!("select k, count(*) as n from (select unnest(map_keys(a.{own})) as k from {name} a join {name} b on a.{time} = b.{time} and array_to_string(map_values(a.{own}), ',') >= array_to_string(map_values(b.{own}), ',')) group by 1 order by 1"), false),
                (format!("select k, count(*) as n, max(tool) as tool from (select unnest(map_keys(a.{own})) as k, b.{own}['tool'] as tool from {name} a join {name} b on a.{time} = b.{time} and coalesce(a.{own}['tool'], '') <= coalesce(b.{own}['tool'], '')) group by 1 order by 1"), false),
                (format!("select count(*) as n, sum(cardinality(map_keys(case when {res}['host.name'] <> 'host-1' then {own} end))) as entries from {name}"), false),
            ] {
                let ((answer, stats), (wanted, all)) = (answered(&keys, &sql).await, answered(&whole, &sql).await);
                assert_eq!(answer, wanted, "{sql}");
                assert!(answer.len() > 10, "{sql}: {answer}");
                let (read, of) = (stats["bytes"].as_u64().unwrap(), all["bytes"].as_u64().unwrap());
                assert!(read <= of, "{sql}: {read} bytes read, and {of} with the values");
                // The long values of a log record's own attributes are most of the table. Short ones may be
                // fetched all the same, with what lies on both sides of them.
                if alone && shape == Shape::Otel && [format!("map_keys({own})"), format!("map_keys(a.{own})")].iter().any(|keys| sql.contains(keys)) && !sql.contains("host") {
                    assert!(read * 20 < of, "{sql}: {read} bytes read, and {of} with the values");
                    fewer += 1;
                }
            }
            assert_eq!(fewer, if shape == Shape::Otel { 10 } else { 0 });
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The footer a scan of the keys alone is given: the maps are lists of
    /// their keys, and every other column is what it was, its pages and its
    /// place in each row group among it, though the columns before it are
    /// fewer.
    #[test]
    fn a_footer_without_the_values_of_two_maps_says_the_same_of_every_other_column() {
        use parquet::arrow::parquet_to_arrow_schema;
        let rows = siglake::spangen::generated(3_000, 5);
        let props = writer_properties(&ParquetOptions { row_group_rows: 1000, ..ParquetOptions::default() }, Shape::Traces).unwrap();
        let footer = encode_as(&rows, &props, 0, Vec::new(), true).unwrap().metadata;
        let (one, two) = (col::RESOURCE_ATTRIBUTES, "span_attributes_int");
        let asked = Asked { names: [one, two].map(str::to_string).into(), ..Asked::default() };
        let way = super::way(&footer, &asked).unwrap();
        assert_eq!((way.left.len(), way.swaps.len()), (2, 0));
        let view = super::view(&footer, &way).unwrap();
        let columns = |footer: &parquet::file::metadata::ParquetMetaData| footer.file_metadata().schema_descr().columns().iter().map(|column| column.path().string()).collect::<Vec<_>>();
        let (all, kept) = (columns(&footer), columns(&view));
        assert_eq!(kept, all.iter().filter(|path| !(path.ends_with(".value") && [one, two].contains(&path.split('.').next().unwrap()))).cloned().collect::<Vec<_>>());
        assert_eq!(kept.len() + 2, all.len());
        for group in 0..footer.num_row_groups() {
            let (was, is) = (footer.page_index_for_row_group(group), view.page_index_for_row_group(group));
            for (at, path) in kept.iter().enumerate() {
                let of = all.iter().position(|other| other == path).unwrap();
                assert_eq!(view.row_group(group).column(at), footer.row_group(group).column(of), "{path}");
                assert_eq!(is.offset_index(at), was.offset_index(of), "{path}");
                assert_eq!(is.column_index(at).is_some(), was.column_index(of).is_some(), "{path}");
                assert_eq!(view.file_metadata().column_order(at), footer.file_metadata().column_order(of), "{path}");
            }
            assert!(is.offset_index(kept.len()).is_none());
        }
        // The types a scan reads them as: an Arrow writer's own word of them, which the view is without, changes none.
        let types = |footer: &parquet::file::metadata::ParquetMetaData| parquet_to_arrow_schema(footer.file_metadata().schema_descr(), footer.file_metadata().key_value_metadata()).unwrap();
        let (was, is) = (types(&footer), types(&view));
        for (was, is) in was.fields().iter().zip(is.fields()) {
            match [one, two].contains(&was.name().as_str()) {
                true => assert!(matches!(is.data_type(), arrow::datatypes::DataType::List(key) if key.data_type() == &arrow::datatypes::DataType::Utf8), "{is:?}"),
                false => assert_eq!(was, is),
            }
        }
    }

    /// The entries of a map of a table: the keys and the values, in their
    /// order. The function was the engine's, and a column of a table ended
    /// the question with a fault.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_entries_of_a_map_of_a_table_are_a_list_of_keys_and_values() {
        let dir = std::env::temp_dir().join(format!("siglake-short-entries-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (at, store, mut table) = made(&dir, "logs").await;
        put(&store, &mut table, "f0", &records(0, 1_200, "prompt"), true).await;
        let own = col::LOG_ATTRIBUTES;
        let engine = Engine::with_catalog(&[("logs".to_string(), at)], &Options::default(), None).unwrap();
        let sql = format!("select map_entries({own}) as e, map_keys({own}) as k, map_values({own}) as v from logs order by timestamp_ns desc limit 3");
        let (rows, _) = answered(&engine, &sql).await;
        let rows: serde_json::Value = serde_json::from_str(&rows).unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 3);
        for row in rows.as_array().unwrap() {
            let entries: Vec<serde_json::Value> = row["k"].as_array().unwrap().iter().zip(row["v"].as_array().unwrap()).map(|(key, value)| serde_json::json!({"key": key, "value": value})).collect();
            assert_eq!(entries.len(), 4, "{row}");
            assert_eq!(row["e"], serde_json::Value::Array(entries));
        }
        // One of them, and entries that a grouping and a filter go by.
        let (rows, _) = answered(&engine, &format!("select e['key'] as key, count(*) as n from (select unnest(map_entries({own})) as e from logs) where e['value'] <> 's' group by 1 order by 1")).await;
        assert_eq!(rows, r#"[{"key":"model","n":1200},{"key":"prompt","n":1200},{"key":"sometimes","n":240},{"key":"tool","n":1200}]"#);
        // Of a map a question makes itself, a map without a value and no map.
        let (rows, _) = answered(&engine, "select map_entries(map(['a', 'b'], [1, null])) as e, map_entries(case when n > 1 then map(['a'], [n]) end) as c from (values (1), (2)) as t(n) order by n").await;
        assert_eq!(rows, r#"[{"e":[{"key":"a","value":1},{"key":"b"}]},{"c":[{"key":"a","value":2}],"e":[{"key":"a","value":1},{"key":"b"}]}]"#);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Spans and data points asked by a key of their own attributes are
    /// read from the copy of the short ones, as log records are, and by a
    /// key a value is long under from the map.
    ///
    /// The window is asked over the time and then over what each row has
    /// alone: the data points of one scrape have one time, rows of one
    /// time come to a sort in the order the threads read them, and what
    /// follows a row by the time alone is another row from one run to the
    /// next, of either table.
    #[tokio::test(flavor = "multi_thread")]
    async fn spans_and_data_points_are_read_from_the_copy_of_their_own_attributes() {
        let dir = std::env::temp_dir().join(format!("siglake-short-shapes-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        for (shape, name, batch) in [(Shape::Traces, "spans", siglake::spangen::generated(3_000, 5)), (Shape::Metrics, "points", siglake::pointgen::generated(3_000, 3).0)] {
            let own = siglake::batch::own_attributes(shape).unwrap();
            // Each row with a long value among its own attributes.
            let schema = batch.schema();
            let (at, field) = schema.column_with_name(own).unwrap();
            let arrow::datatypes::DataType::Map(entries, sorted) = field.data_type() else { unreachable!("a map") };
            let arrow::datatypes::DataType::Struct(parts) = entries.data_type() else { unreachable!("of entries") };
            let (mut keys, mut values, mut ends) = (arrow::array::StringBuilder::new(), arrow::array::StringBuilder::new(), vec![0i32]);
            for row in 0..batch.num_rows() {
                for (key, value) in [("model", format!("m{}", row % 3)), ("messages", noise(row, 2_400)), ("row", format!("{row:05}")), ("tool", format!("t{}", row % 5))] {
                    keys.append_value(key);
                    values.append_value(value);
                }
                ends.push(4 * (row as i32 + 1));
            }
            let held = arrow::array::StructArray::try_new(parts.clone(), vec![Arc::new(keys.finish()) as arrow::array::ArrayRef, Arc::new(values.finish()) as arrow::array::ArrayRef], None).unwrap();
            let map = arrow::array::MapArray::try_new(entries.clone(), arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::from(ends)), held, None, *sorted).unwrap();
            let mut columns = batch.columns().to_vec();
            columns[at] = Arc::new(map);
            let rows = RecordBatch::try_new(schema.clone(), columns).unwrap();

            let (with_at, with_store, mut with) = made_of(&dir, &format!("{name}-with"), shape).await;
            let (plain_at, plain_store, mut plain) = made_of(&dir, &format!("{name}-plain"), shape).await;
            put_of(&with_store, &mut with, "f0", &rows, shape, true).await;
            put_of(&plain_store, &mut plain, "f0", &rows, shape, false).await;
            for (sql, from_copy) in [
                (format!("select {own}['model'] as model, count(*) as n from {name} group by 1 order by 1"), true),
                (format!("select count(*) as n from {name} where {own}['tool'] = 't3' and attribute({own}, 'model') = 'm1'"), true),
                (format!("select model, count(*) as n from (select {own}['model'] as model, lead({own}['tool']) over (order by timestamp_ns, {own}['row']) as next from {name}) where next = 't1' group by 1 order by 1"), true),
                (format!("select sum(length({own}['messages'])) as characters, count(*) as n from {name}"), false),
            ] {
                let ((answer, bytes), (plain_answer, plain_bytes)) = (asked_of_table(&with_at, name, shape, &sql).await, asked_of_table(&plain_at, name, shape, &sql).await);
                assert_eq!(answer, plain_answer, "{sql}");
                assert!(answer.len() > 10 && plain_bytes > 100_000, "{sql}: {answer}, {plain_bytes} bytes");
                match from_copy {
                    true => assert!(bytes * 4 < plain_bytes, "{sql}: {bytes} bytes read with a copy, {plain_bytes} without"),
                    false => assert!(bytes * 10 > plain_bytes * 9, "{sql}: {bytes} bytes read with a copy, {plain_bytes} without"),
                }
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What is asked of the records' attributes, each with whether every
    /// file that has a copy answers it from the copy: by keys no value is
    /// long under, and in no other way. And for some, nothing of what is
    /// read: the answers alone are compared.
    const QUESTIONS: [(&str, Option<bool>); 16] = [
        ("select log_attributes['model'] as model, count(*) as n from logs group by 1 order by 1", Some(true)),
        ("select count(*) as n from logs where log_attributes['tool'] = 't3'", Some(true)),
        ("select log_attributes['model'] as model, log_attributes['tool'] as tool, count(*) as n from logs where service_name = 'svc-1' group by 1, 2 order by 1, 2", Some(true)),
        ("select attribute(log_attributes, 'model') as model, count(*) as n from logs group by 1 order by 1", Some(true)),
        ("select count(*) as n from logs where attribute(log_attributes, 'tool') = 't1' and log_attributes['model'] = 'm2'", Some(true)),
        // The first rows of an order. A scan is let off what it has not
        // read yet once they are found, sooner in one run than in
        // another, so what is read for such a question is not compared.
        ("select timestamp_ns, log_attributes['tool'] as tool from logs where log_attributes['model'] = 'm0' order by timestamp_ns desc limit 5", None),
        ("select log_attributes['none'] as none, count(*) as n from logs group by 1", Some(true)),
        // Under a key that is long in some rows, and under the long ones.
        ("select log_attributes['model'] as model, count(*) as n from logs where log_attributes['sometimes'] = 's' group by 1 order by 1", Some(false)),
        ("select sum(length(log_attributes['prompt'])) as prompts, count(log_attributes['answer']) as answers, count(*) as n from logs", Some(false)),
        ("select log_attributes['model'] as model, max(length(coalesce(log_attributes['prompt'], log_attributes['answer']))) as longest from logs group by 1 order by 1", Some(false)),
        // The map whole.
        ("select body, log_attributes from logs where log_attributes['model'] = 'm1' order by timestamp_ns limit 3", None),
        ("select cardinality(log_attributes) as entries, count(*) as n from logs group by 1 order by 1", Some(false)),
        // What a window function is given, which the scan hands on as the
        // map: by a key, by a key that is long in some rows, and the map
        // read whole beside a window.
        (
            "select tool, count(*) as n, count(*) filter (where next_tool = tool) as again from (select log_attributes['tool'] as tool, lead(log_attributes['tool']) over (partition by trace_id order by timestamp_ns) as next_tool from logs where log_attributes['model'] = 'm1') group by 1 order by 1",
            Some(true),
        ),
        ("select model, count(*) as n from (select log_attributes['model'] as model, row_number() over (partition by log_attributes['tool'] order by timestamp_ns desc) as nth from logs) where nth <= 7 group by 1 order by 1", Some(true)),
        ("select count(*) as n, count(before) as followed from (select lag(log_attributes['sometimes']) over (partition by service_name order by timestamp_ns) as before from logs) where before = 's'", Some(false)),
        (
            "select entries, count(*) as n from (select cardinality(log_attributes) as entries, row_number() over (partition by log_attributes['tool'] order by timestamp_ns) as nth from logs where log_attributes['model'] = 'm2') where nth <= 40 group by 1 order by 1",
            Some(false),
        ),
    ];

    /// A table of files with a copy of the short attributes and files
    /// without answers every question as the same rows written with no
    /// copy at all do, before its files are merged and after; and what is
    /// asked by a key no value is long under reads the copy, not the map.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_key_no_value_is_long_under_is_read_from_the_copy_and_reads_the_same() {
        let dir = std::env::temp_dir().join(format!("siglake-short-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (mixed_at, mixed_store, mut mixed) = made(&dir, "mixed").await;
        let (plain_at, plain_store, mut plain) = made(&dir, "plain").await;
        // The second file as an older writer wrote it, and the third with
        // its long values under another key.
        let batches = [records(0, 3000, "prompt"), records(3000, 3000, "prompt"), records(6000, 3000, "answer")];
        for (n, rows) in batches.iter().enumerate() {
            put(&mixed_store, &mut mixed, &format!("f{n}"), rows, n != 1).await;
            put(&plain_store, &mut plain, &format!("f{n}"), rows, false).await;
        }

        let mut wanted = Vec::new();
        for (sql, from_copy) in QUESTIONS {
            let ((answer, bytes), (plain_answer, plain_bytes)) = (asked(&mixed_at, sql).await, asked(&plain_at, sql).await);
            assert_eq!(answer, plain_answer, "{sql}");
            assert!(answer.len() > 10 && plain_bytes > 100_000, "{sql}: {answer}, {plain_bytes} bytes");
            // Two files of three have a copy: read from it, a third of
            // the map is read and little more.
            match from_copy {
                Some(true) if bytes * 2 >= plain_bytes => panic!("{sql}: {bytes} bytes read with copies, {plain_bytes} without, by the plan {}", asked(&mixed_at, &format!("explain {sql}")).await.0),
                Some(true) | None => {}
                Some(false) => assert!(bytes * 10 > plain_bytes * 9, "{sql}: {bytes} bytes read with copies, {plain_bytes} without"),
            }
            wanted.push(plain_answer);
        }

        // Merged into one file: its row groups are the three files', and
        // every question has the answer it had.
        #[derive(clap::Parser)]
        struct Merge {
            #[command(flatten)]
            args: siglake::merge::MergeArgs,
        }
        let args = <Merge as clap::Parser>::parse_from(["merge", "--table", &mixed_at, "--target-rows", "1000000"]).args;
        let report = siglake::merge::merge_table(mixed_store.clone(), &args).await.unwrap();
        assert_eq!((report["files_before"].as_u64(), report["files"].as_u64(), report["rows"].as_u64()), (Some(3), Some(1), Some(9000)), "{report}");
        for ((sql, from_copy), wanted) in QUESTIONS.into_iter().zip(&wanted) {
            let ((answer, bytes), (_, plain_bytes)) = (asked(&mixed_at, sql).await, asked(&plain_at, sql).await);
            assert_eq!(&answer, wanted, "merged: {sql}");
            // Its small row groups were written again as one, and the
            // copy with them, of every row: of the older writer's too.
            if from_copy == Some(true) {
                assert!(bytes * 4 < plain_bytes, "merged: {sql}: {bytes} bytes read with copies, {plain_bytes} without");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A reader told to read no copies (`SIGLAKE_SHORT_ATTRIBUTES=off` in
    /// its environment, which is this option) reads what is asked by key
    /// from the map, whatever the file has beside it: the answers are the
    /// same, and it reads the bytes a table without a copy takes.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_told_to_read_no_copies_reads_the_map() {
        let dir = std::env::temp_dir().join(format!("siglake-short-off-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (with_at, with_store, mut with) = made(&dir, "with").await;
        let (plain_at, plain_store, mut plain) = made(&dir, "plain").await;
        for (n, rows) in [records(0, 3000, "prompt"), records(3000, 3000, "answer")].iter().enumerate() {
            put(&with_store, &mut with, &format!("f{n}"), rows, true).await;
            put(&plain_store, &mut plain, &format!("f{n}"), rows, false).await;
        }
        let (reads, reads_none) = (Options::default(), Options { short_copies: false, ..Options::default() });
        assert!(reads.short_copies);
        let mut by_key = 0;
        for (sql, _) in QUESTIONS.into_iter().filter(|(_, from_copy)| *from_copy == Some(true)) {
            let (answer, took) = asked_with(&with_at, "logs", sql, &reads).await;
            let (none_answer, none_took) = asked_with(&with_at, "logs", sql, &reads_none).await;
            let (plain_answer, plain_took) = asked_with(&plain_at, "logs", sql, &reads_none).await;
            let [bytes, none_bytes, plain_bytes] = [&took, &none_took, &plain_took].map(|took| took["bytes"].as_u64().unwrap());
            assert_eq!((&answer, &none_answer), (&plain_answer, &plain_answer), "{sql}");
            // Every file has a copy: read from it, little of the map is
            // read; told to read none, all of it, as of the table
            // without.
            assert!(bytes * 4 < plain_bytes, "{sql}: {bytes} bytes read with copies, {plain_bytes} without");
            assert!(none_bytes * 10 > plain_bytes * 9, "{sql}: {none_bytes} bytes read by a reader told to read no copies, {plain_bytes} of a table without");
            by_key += 1;
        }
        assert!(by_key >= 8);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A reader that reads no column index with a footer
    /// (`--no-column-index`) leaves a scan to read a file's page indexes
    /// again where a question bounds a plain column, and what the scan
    /// reads then stands in the place of the footer's own as scans by key
    /// read it ([`super::view`]). It reads them where that footer says
    /// they are, which for a map read from its copy is where the copy's
    /// are: the answers are the same, and the copy is what is read.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_that_reads_the_page_indexes_again_reads_the_copy_s() {
        let dir = std::env::temp_dir().join(format!("siglake-short-again-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (with_at, with_store, mut with) = made(&dir, "with").await;
        let (plain_at, plain_store, mut plain) = made(&dir, "plain").await;
        for (n, rows) in [records(0, 3000, "prompt"), records(3000, 3000, "answer")].iter().enumerate() {
            put(&with_store, &mut with, &format!("f{n}"), rows, true).await;
            put(&plain_store, &mut plain, &format!("f{n}"), rows, false).await;
        }
        let (reads, again) = (Options::default(), Options { column_index: false, ..Options::default() });
        assert!(reads.column_index && again.short_copies);
        // Asked by key, with a bound on a plain column that pages can be
        // passed by for: a time, and a service.
        let questions = [
            "select log_attributes['tool'] as tool, count(*) as n from logs where timestamp_ns >= 1700000001000000000 and timestamp_ns < 1700000004500000000 group by 1 order by 1",
            "select log_attributes['model'] as model, count(*) as n from logs where timestamp_ns >= 1700000002500000000 and log_attributes['tool'] = 't2' group by 1 order by 1",
            "select count(*) as n from logs where service_name = 'svc-1' and log_attributes['model'] = 'm2' and timestamp_ns < 1700000005000000000",
        ];
        let mut read_again = 0;
        for sql in questions {
            let (answer, took) = asked_with(&with_at, "logs", sql, &reads).await;
            let (again_answer, again_took) = asked_with(&with_at, "logs", sql, &again).await;
            let (plain_answer, plain_took) = asked_with(&plain_at, "logs", sql, &again).await;
            let [bytes, again_bytes, plain_bytes] = [&took, &again_took, &plain_took].map(|took| took["bytes"].as_u64().unwrap());
            assert_eq!((&answer, &again_answer), (&plain_answer, &plain_answer), "{sql}");
            // The copy is read, with the indexes read again or without:
            // little of what a table without one takes.
            assert!(again_bytes * 4 < plain_bytes, "{sql}: {again_bytes} bytes read with the page indexes read again, {plain_bytes} of a table without a copy");
            read_again += usize::from(again_bytes > bytes);
        }
        // The scan did read page indexes again for some question: else
        // this test asks nothing of that way, and is to be asked anew.
        assert!(read_again > 0, "no question had its page indexes read again by the scan");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Text of `len` letters of sixty-four that says nothing twice: a
    /// long value that is stored in three quarters of its length, where
    /// [`noise`] is stored in half.
    fn dense(seed: usize, len: usize) -> String {
        const LETTERS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut x = (seed as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut text = String::with_capacity(len + 10);
        while text.len() < len {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            text.extend((0..10).map(|at| LETTERS[(x >> (6 * at)) as usize & 63] as char));
        }
        text.truncate(len);
        text
    }

    /// When the first of the records of [`varied`] is.
    const FIRST_NS: i64 = 1_700_000_000_000_000_000;

    /// Log records `first..first + rows`, a second apart, so that what is
    /// asked of them in the order of their times is asked in one order,
    /// with what attributes can be: each has a long text under `prompt`
    /// and a short value all its own under `seq`; every seventh is
    /// without `tool`; under `note` every eleventh has no value at all
    /// and the next an empty one; of thirteen one has `twice` twice and
    /// one once; under `detail` every third has a long value where
    /// `detail_long` says so, and all a short one else; and every fourth
    /// has a whole number under `code`, which is in no map of strings.
    /// The text of each names a lot it shares with every fortieth record
    /// and a run it shares with the hundred about it.
    fn varied(first: usize, rows: usize, detail_long: bool) -> RecordBatch {
        use arrow::array::{ArrayBuilder, StringBuilder};
        let mut b = LogBatchBuilder::new();
        let (mut keys, mut values, mut ends) = (StringBuilder::new(), StringBuilder::new(), vec![0i32]);
        for i in first..first + rows {
            if i % 4 == 2 {
                b.log_typed.ints.push(b"code", 200 + (i % 3) as i64);
            }
            b.log_typed.end_row();
            b.push_timestamp(FIRST_NS + i as i64 * 1_000_000_000);
            b.observed_ns.push(0);
            b.trace_id.push(&[(i % 250) as u8 + 1; 16]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(b"INFO");
            b.sev_num.push(9);
            b.service.push(format!("svc-{}", i % 3).as_bytes());
            b.body.push(format!("call {i:06} answered lot{:02} run{:03}", i % 40, i / 100).as_bytes());
            b.res_schema_url.push(b"");
            b.res_attrs.keys().push(b"host.name");
            b.res_attrs.values().push(format!("host-{}", i % 4).as_bytes());
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(b"");
            b.scope_version.push(b"");
            b.scope_attrs.end_row();
            b.log_attrs.end_row();
            b.event_name.push(b"");
            let mut entries: Vec<(&str, Option<String>)> = vec![("model", Some(format!("m{}", i % 3))), ("prompt", Some(dense(i, 2_400)))];
            if i % 7 != 3 {
                entries.push(("tool", Some(format!("t{}", i % 5))));
            }
            entries.push(("note", match i % 11 {
                0 => None,
                1 => Some(String::new()),
                _ => Some(format!("n{}", i % 4)),
            }));
            match i % 13 {
                5 => entries.extend([("twice", Some("first".to_string())), ("twice", Some("second".to_string()))]),
                6 => entries.push(("twice", Some("once".to_string()))),
                _ => {}
            }
            entries.push(("detail", Some(if detail_long && i % 3 == 0 { dense(i + 7, 300) } else { format!("d{}", i % 2) })));
            entries.push(("seq", Some(format!("{i:06}"))));
            for (key, value) in entries {
                keys.append_value(key);
                values.append_option(value);
            }
            ends.push(keys.len() as i32);
        }
        // The records' own attributes, which a server's records have no
        // entry without a value among.
        let batch = b.finish().0;
        let schema = batch.schema();
        let (at, field) = schema.column_with_name(col::LOG_ATTRIBUTES).unwrap();
        let arrow::datatypes::DataType::Map(entries, sorted) = field.data_type() else { unreachable!("a map") };
        let arrow::datatypes::DataType::Struct(parts) = entries.data_type() else { unreachable!("of entries") };
        let held = arrow::array::StructArray::try_new(parts.clone(), vec![Arc::new(keys.finish()) as arrow::array::ArrayRef, Arc::new(values.finish()) as arrow::array::ArrayRef], None).unwrap();
        let map = arrow::array::MapArray::try_new(entries.clone(), arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::from(ends)), held, None, *sorted).unwrap();
        let mut columns = batch.columns().to_vec();
        columns[at] = Arc::new(map);
        RecordBatch::try_new(schema.clone(), columns).unwrap()
    }

    /// A file as a merge leaves it by the rule it has when nothing is
    /// said to it, of row groups it copied as they were, one with a copy
    /// of the short attributes and one without, and of small ones it
    /// wrote again as one, from a file with a copy and a file without:
    /// every question has the answer the same rows have in files with no
    /// copy at all. They are asked by keys of every kind (no value, an
    /// empty one, a key twice, a key some rows are without, one that is
    /// long in one row group only, one that is in a map of whole numbers
    /// alone), of the rows an index chooses, which are parts of pages,
    /// of a range of time, of the first rows of an order, and of two
    /// readings of the table joined; by a reader that holds footers
    /// narrowed, as readers do, and again each time from what it has
    /// packed of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_a_merge_copied_and_wrote_again_answers_as_files_with_no_copy() {
        let dir = std::env::temp_dir().join(format!("siglake-short-merged-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (merged_at, merged_store, mut merged) = made(&dir, "merged").await;
        let (plain_at, plain_store, mut plain) = made(&dir, "plain").await;
        // Two files of one row group each, of more than the 8 MiB under
        // which a row group is a small one, in pages of 500 rows and of
        // 250 for the maps; the first has `detail` long. And two files of
        // row groups of a thousand rows.
        let batches = [varied(0, 6000, true), varied(6000, 6000, false), varied(12000, 3000, false), varied(15000, 3000, false)];
        let paged = |row_group_rows: usize| ParquetOptions { row_group_rows, page_rows: 500, map_page_rows: 250, ..ParquetOptions::default() };
        for (n, (rows, (group_rows, copies))) in batches.iter().zip([(6000, true), (6000, false), (1000, true), (1000, false)]).enumerate() {
            put_as(&merged_store, &mut merged, &format!("f{n}"), rows, Shape::Otel, copies, &paged(group_rows)).await;
            put_as(&plain_store, &mut plain, &format!("f{n}"), rows, Shape::Otel, false, &paged(group_rows)).await;
        }
        #[derive(clap::Parser)]
        struct Merge {
            #[command(flatten)]
            args: siglake::merge::MergeArgs,
        }
        let args = <Merge as clap::Parser>::parse_from(["merge", "--table", &merged_at]).args;
        let report = siglake::merge::merge_table(merged_store.clone(), &args).await.unwrap();
        assert_eq!((report["files_before"].as_u64(), report["files"].as_u64(), report["rows"].as_u64(), report["rows_written_again"].as_u64()), (Some(4), Some(1), Some(18_000), Some(6000)), "{report}");
        // The file it made: three row groups, the first as it was with
        // its copy, the second as it was without, the third written
        // again with a copy of all its rows; and the first alone has a
        // long value under `detail`.
        let made_files: Vec<std::path::PathBuf> = std::fs::read_dir(dir.join("merged").join("data")).unwrap().map(|entry| entry.unwrap().path()).filter(|path| !path.file_name().unwrap().to_str().unwrap().starts_with('f')).collect();
        assert_eq!(made_files.len(), 1, "{made_files:?}");
        let footer = parquet::file::metadata::ParquetMetaDataReader::new().with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Optional).parse_and_finish(&bytes::Bytes::from(std::fs::read(&made_files[0]).unwrap())).unwrap();
        assert_eq!(footer.row_groups().iter().map(|group| group.num_rows()).collect::<Vec<_>>(), [6000, 6000, 6000]);
        let copy = siglake::parquet_out::short_footer(&footer).unwrap().maps.remove(col::LOG_ATTRIBUTES).unwrap();
        assert_eq!(copy.row_groups.iter().map(Option::is_some).collect::<Vec<_>>(), [true, false, true]);
        assert!(copy.holds(0, ["model", "tool", "note", "twice", "seq"]) && !copy.holds(0, ["detail"]) && !copy.holds(0, ["prompt"]) && copy.holds(2, ["detail", "model"]) && !copy.holds(2, ["prompt"]));
        // The copy of a row group it copied is in the pages it was, which
        // the rows an index chooses are parts of.
        let short_name = siglake::batch::short_name(col::LOG_ATTRIBUTES);
        let leaf = (0..footer.row_group(0).num_columns()).find(|&leaf| footer.row_group(0).column(leaf).column_path().parts()[0] == short_name).unwrap();
        let pages = footer.page_index().unwrap().page_locations(0, leaf).map_or(0, |pages| pages.len());
        assert!(pages >= 8, "the copy of the first row group is in {pages} pages");

        let at = |row: i64| FIRST_NS + row * 1_000_000_000;
        // Each with whether most of what it reads of the attributes is
        // in a copy (two row groups of three have one), which is not said
        // of the first rows of an order, of which a scan reads more in
        // one run than in another; and whether an index chooses its rows.
        let questions: Vec<(String, bool, bool)> = vec![
            ("select log_attributes['model'] as model, count(*) as n, count(log_attributes['tool']) as tools from logs group by 1 order by 1".into(), true, false),
            // No value, an empty one, and no such key.
            ("select log_attributes['note'] is null as none, log_attributes['note'] = '' as empty, count(*) as n from logs group by 1, 2 order by 1, 2".into(), true, false),
            ("select log_attributes['note'] as note, count(*) as n, min(log_attributes['seq']) as first from logs group by 1 order by 1".into(), true, false),
            ("select count(*) filter (where log_attributes['tool'] is null) as without, count(*) filter (where log_attributes['tool'] = 't2') as t2, count(log_attributes['none']) as none from logs".into(), true, false),
            // A key twice in one map.
            ("select log_attributes['twice'] as twice, count(*) as n, max(log_attributes['seq']) as last from logs group by 1 order by 1".into(), true, false),
            ("select timestamp_ns, log_attributes['twice'] as twice, attribute(log_attributes, 'twice') as said from logs where log_attributes['twice'] is not null order by timestamp_ns limit 12".into(), false, false),
            // A key that is long in one row group only: of that one the
            // map is read, and of the others their copy where they have one.
            ("select log_attributes['detail'] as detail, count(*) as n from logs where length(log_attributes['detail']) < 10 group by 1 order by 1".into(), false, false),
            ("select sum(length(log_attributes['detail'])) as characters, count(*) as n, count(*) filter (where log_attributes['model'] = 'm2') as m2 from logs".into(), false, false),
            // A key in a map of whole numbers alone, and beside one of strings.
            ("select attribute(log_attributes, 'code') as code, count(*) as n from logs group by 1 order by 1".into(), true, false),
            ("select attribute(log_attributes, 'model') as model, attribute(log_attributes, 'code') as code, count(*) as n from logs where attribute(log_attributes, 'tool') = 't1' group by 1, 2 order by 1, 2".into(), true, false),
            // The rows an index chooses: one in forty, and runs of a hundred.
            ("select timestamp_ns, log_attributes['model'] as model, log_attributes['tool'] as tool, log_attributes['note'] as note, log_attributes['seq'] as seq from logs where word_terms(body, 'lot07') order by timestamp_ns".into(), true, true),
            ("select log_attributes['tool'] as tool, count(*) as n, min(log_attributes['seq']) as first, max(log_attributes['seq']) as last from logs where word_any(body, 'run012 run047 run059 run113 run150 run171') group by 1 order by 1".into(), true, true),
            ("select timestamp_ns, log_attributes['seq'] as seq, log_attributes['twice'] as twice from logs where word_terms(body, 'run047') and log_attributes['model'] = 'm1' order by timestamp_ns".into(), false, true),
            ("select timestamp_ns, body, log_attributes['seq'] as seq, length(log_attributes['prompt']) as prompt from logs where word_terms(body, '011377')".into(), false, true),
            // A range of time: across the row groups, and within one that
            // has a copy and one that has none.
            (format!("select log_attributes['model'] as model, count(*) as n, min(log_attributes['seq']) as first, max(log_attributes['seq']) as last from logs where timestamp_ns >= {} and timestamp_ns < {} group by 1 order by 1", at(2500), at(13_400)), true, false),
            (format!("select timestamp_ns, log_attributes['tool'] as tool, log_attributes['seq'] as seq from logs where timestamp_ns >= {} and timestamp_ns <= {} order by timestamp_ns", at(3210), at(3260)), false, false),
            (format!("select timestamp_ns, log_attributes['tool'] as tool, log_attributes['seq'] as seq from logs where timestamp_ns >= {} and timestamp_ns <= {} order by timestamp_ns", at(7111), at(7143)), false, false),
            (format!("select log_attributes['note'] as note, count(*) as n from logs where timestamp_ns > {} and log_attributes['tool'] = 't3' group by 1 order by 1", at(14_750)), false, false),
            // The first rows of an order, and some rows of no order.
            ("select timestamp_ns, log_attributes['tool'] as tool, log_attributes['note'] as note from logs where log_attributes['model'] = 'm1' order by timestamp_ns desc limit 7".into(), false, false),
            ("select timestamp_ns, log_attributes['seq'] as seq from logs order by timestamp_ns limit 9 offset 5995".into(), false, false),
            ("select log_attributes['seq'] as seq, log_attributes['model'] as model from logs where log_attributes['tool'] = 't4' order by 1 desc limit 6".into(), false, false),
            ("select count(*) as n, count(model) as models, count(seq) as seqs from (select log_attributes['model'] as model, log_attributes['seq'] as seq from logs limit 250)".into(), false, false),
            // Two readings of the table joined: by the time, and by a value.
            ("select a.log_attributes['model'] as model, b.log_attributes['tool'] as tool, count(*) as n from logs a join logs b on b.timestamp_ns = a.timestamp_ns + 1000000000 where a.log_attributes['note'] = 'n2' group by 1, 2 order by 1, 2".into(), false, false),
            ("select count(*) as n, min(a.log_attributes['seq']) as first, max(b.log_attributes['model']) as model from logs a join logs b on a.log_attributes['seq'] = b.log_attributes['seq'] where b.log_attributes['tool'] = 't4'".into(), false, false),
            // What follows a record in the order of the times, which is
            // one order.
            ("select tool, count(*) as n from (select log_attributes['tool'] as tool, lag(log_attributes['model']) over (order by timestamp_ns) as before from logs) where before = 'm0' group by 1 order by 1".into(), true, false),
            // The map whole beside a key.
            ("select timestamp_ns, log_attributes from logs where log_attributes['twice'] = 'first' order by timestamp_ns limit 4".into(), false, false),
            ("select cardinality(log_attributes) as entries, count(*) as n from logs group by 1 order by 1".into(), false, false),
        ];
        let options = Options::default();
        assert!(!options.whole_footers && options.short_copies);
        let from_index = |took: &serde_json::Value| took.get("rows_from_index").or(took.get("logs.rows_from_index")).and_then(|rows| rows.as_u64()).unwrap_or(0);
        let mut wanted = Vec::new();
        for (sql, from_copy, by_index) in &questions {
            let ((answer, took), (plain_answer, plain_took)) = (asked_with(&merged_at, "logs", sql, &options).await, asked_with(&plain_at, "logs", sql, &options).await);
            assert_eq!(answer, plain_answer, "{sql}");
            assert!(answer.len() > 10, "{sql}: {answer}");
            let (bytes, plain_bytes) = (took["bytes"].as_u64().unwrap(), plain_took["bytes"].as_u64().unwrap());
            if *from_copy {
                assert!(bytes * 2 < plain_bytes, "{sql}: {bytes} bytes read of the merged file, {plain_bytes} of files without a copy");
            }
            if *by_index {
                assert!((1..18_000).contains(&from_index(&took)) && from_index(&plain_took) == from_index(&took), "{sql}: {took} and {plain_took}");
            }
            wanted.push(plain_answer);
        }

        // By one reader, which before each question lets go of every
        // footer but what it has packed of it: the footer the question
        // reads is made of that, and what it says of the copies with it. It
        // asks for no footer ahead: one asked for so is read by a task that
        // is not its question's to wait for, and may have its turn once the
        // footer was let go of for the next, which then finds it held.
        let options = Options { footers_ahead: false, ..options };
        let engine = Engine::with_catalog(&[("logs".to_string(), merged_at.clone())], &options, None).unwrap();
        answered(&engine, &questions[0].0).await;
        for (n, ((sql, _, _), wanted)) in questions.iter().zip(&wanted).enumerate() {
            for (_, table) in engine.tables() {
                let waited = std::time::Instant::now();
                while table.footers.packed().0 == 0 {
                    assert!(waited.elapsed() < std::time::Duration::from_secs(30), "no footer was packed");
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                drop(table.footers.hold_packed(|_| true));
                assert_eq!((table.footers.held().0, table.footers.packed().0), (0, 1));
            }
            let (answer, _) = answered(&engine, sql).await;
            assert_eq!(&answer, wanted, "from a footer that was packed: {sql}");
            for (_, table) in engine.tables() {
                let made = (table.footers.unpacked.load(std::sync::atomic::Ordering::Relaxed), table.footers.read.load(std::sync::atomic::Ordering::Relaxed));
                assert_eq!((table.footers.held().0, made), (1, (n as u64 + 1, 1)), "{sql}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
