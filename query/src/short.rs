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

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::ScalarValue;
use datafusion::config::ConfigOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::ExecutionPlan;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::page_index::PageIndexProvider;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataBuilder};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use siglake::batch::Shape;

/// The maps of attributes a scan reads by key and in no other way, each
/// with the keys.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Asked {
    pub maps: BTreeMap<String, BTreeSet<String>>,
}

/// The maps a file may keep a copy of: a record's own, whatever the table.
fn copied(name: &str) -> bool {
    [Shape::Otel, Shape::Traces, Shape::Metrics].into_iter().filter_map(siglake::batch::own_attributes).any(|own| own == name)
}

/// Note in `uses` how `expr` reads each such map: by which keys, or `None`
/// where it reads one in any other way.
fn note(expr: &Arc<dyn PhysicalExpr>, uses: &mut BTreeMap<String, Option<BTreeSet<String>>>) {
    let key_of = |expr: &Arc<dyn PhysicalExpr>| match expr.downcast_ref::<Literal>()?.value() {
        ScalarValue::Utf8(Some(key)) | ScalarValue::LargeUtf8(Some(key)) | ScalarValue::Utf8View(Some(key)) => Some(key.clone()),
        _ => None,
    };
    let map_of = |expr: &Arc<dyn PhysicalExpr>| expr.downcast_ref::<Column>().map(|column| column.name().to_string()).filter(|name| copied(name));
    if let Some(call) = expr.downcast_ref::<ScalarFunctionExpr>() {
        // The value under a key: `map['key']`, and the function of the map,
        // the three of typed values beside it, and the key.
        let by_key = match (call.name(), call.args()) {
            ("get_field", [map, key]) => map_of(map).zip(key_of(key)).map(|by| (by, &call.args()[..0])),
            (crate::text::ATTRIBUTE, [map, beside @ .., key]) => map_of(map).zip(key_of(key)).map(|by| (by, beside)),
            _ => None,
        };
        if let Some(((map, key), beside)) = by_key {
            if let Some(keys) = uses.entry(map).or_insert_with(|| Some(BTreeSet::new())) {
                keys.insert(key);
            }
            for other in beside {
                note(other, uses);
            }
            return;
        }
    }
    if let Some(map) = map_of(expr) {
        uses.insert(map, None);
        return;
    }
    for child in expr.children() {
        note(child, uses);
    }
}

/// What a scan of `source` reads by key alone, where it reads anything so.
fn asked_of(source: &ParquetSource) -> Option<Asked> {
    // With no list of what it gives, a scan gives every column whole.
    let projection = source.projection()?;
    let mut uses = BTreeMap::new();
    for expr in projection.expr_iter() {
        note(&expr, &mut uses);
    }
    if let Some(predicate) = source.filter() {
        note(&predicate, &mut uses);
    }
    let maps: BTreeMap<String, BTreeSet<String>> = uses.into_iter().filter_map(|(map, keys)| Some((map, keys?))).collect();
    (!maps.is_empty()).then_some(Asked { maps })
}

/// Tells the scans of a plan which maps of attributes they read by key
/// alone ([`Asked`]). It runs after DataFusion's own rules, which put what
/// a question takes of a map into the scan: `map['key']` is then the scan's
/// to give, and the map is no column it hands on.
#[derive(Debug, Default)]
pub struct ByKey;

impl PhysicalOptimizerRule for ByKey {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let told = plan.transform_up(|node| {
            let Some(scan) = node.downcast_ref::<DataSourceExec>() else { return Ok(Transformed::no(node)) };
            let Some((config, source)) = scan.downcast_to_file_source::<ParquetSource>() else { return Ok(Transformed::no(node)) };
            let (Some(asked), Some(inner)) = (asked_of(source), source.parquet_file_reader_factory().cloned()) else { return Ok(Transformed::no(node)) };
            let source = source.clone().with_parquet_file_reader_factory(Arc::new(Telling { inner, asked: Arc::new(asked) }));
            let config = FileScanConfigBuilder::from(config.clone()).with_source(Arc::new(source)).build();
            let scan: Arc<dyn ExecutionPlan> = Arc::new(scan.clone().with_data_source(Arc::new(config)));
            Ok(Transformed::yes(scan))
        })?;
        Ok(told.data)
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

/// What of a file with `footer` is read from its copies when `asked` is
/// asked of it: None where nothing is, as of a file without a copy.
pub fn swaps(footer: &ParquetMetaData, asked: &Asked) -> Option<Vec<Swap>> {
    let said = siglake::parquet_out::short_footer(footer)?;
    let schema = footer.file_metadata().schema_descr();
    let leaves = |name: &str| -> Option<[usize; 2]> {
        let of: Vec<usize> = (0..schema.num_columns()).filter(|&leaf| schema.column(leaf).path().parts().first().is_some_and(|root| root == name)).collect();
        <[usize; 2]>::try_from(of).ok()
    };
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
/// `swaps`, what it says of the map's column is what the file says of the
/// copy's, where its bytes are and where its pages.
pub fn view(footer: &ParquetMetaData, swaps: &[Swap]) -> parquet::errors::Result<ParquetMetaData> {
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
    let page_index = footer.page_index().map(|inner| Arc::new(Swapped { inner: inner.clone(), swaps: swaps.to_vec() }) as Arc<dyn PageIndexProvider>);
    Ok(ParquetMetaDataBuilder::new(footer.file_metadata().clone()).set_row_groups(row_groups).set_page_index(page_index).build())
}

/// A file's page indexes with those of the copy's columns where the
/// map's are, in the row groups read from the copy.
#[derive(Debug)]
struct Swapped {
    inner: Arc<dyn PageIndexProvider>,
    swaps: Vec<Swap>,
}

impl Swapped {
    fn at(&self, group: usize, column: usize) -> usize {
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
mod tests {
    use arrow::array::{AsArray, RecordBatch};
    use object_store::ObjectStoreExt;
    use siglake::batch::{col, LogBatchBuilder, Shape};
    use siglake::iceberg::{ColumnStats, DataFile, IndexFile, Table, TableOptions};
    use siglake::index::{IndexSet, Scratch};
    use siglake::parquet_out::{encode_as, writer_properties, ParquetOptions};
    use siglake::sink::{SinkSpec, Store};

    use crate::{Engine, Options};

    /// Text of `len` letters that says nothing twice, as a long value is.
    fn noise(seed: usize, len: usize) -> String {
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
    /// one that is long in every fifth record.
    fn records(first: usize, rows: usize, long: &str) -> RecordBatch {
        let mut b = LogBatchBuilder::new();
        for i in first..first + rows {
            b.log_typed.end_row();
            b.push_timestamp(1_700_000_000_000_000_000 + i as i64 * 1_000_000_000);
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
            for (key, value) in [("model", format!("m{}", i % 3)), (long, noise(i, 420)), ("tool", format!("t{}", i % 5)), ("sometimes", sometimes)] {
                b.log_attrs.keys().push(key.as_bytes());
                b.log_attrs.values().push(value.as_bytes());
            }
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        b.finish().0
    }

    /// An empty table of logs under `dir`: where it is, and what writes it.
    async fn made(dir: &std::path::Path, name: &str) -> (String, Store, Table) {
        let location = format!("file://{}", dir.join(name).display());
        let spec: SinkSpec = location.parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        (location, store, table)
    }

    /// Commit `rows` to the table as one file with its index, in row
    /// groups of a thousand: as a writer that keeps a copy of the short
    /// attributes writes it, or as one that keeps none.
    async fn put(store: &Store, table: &mut Table, name: &str, rows: &RecordBatch, copies: bool) {
        let set: IndexSet = "time-buckets,group-counts,seg3,positions,fields,minutes".parse().unwrap();
        let built = siglake::index::build(rows, Shape::Otel, &set, 1000, &mut Scratch::default()).unwrap();
        let props = writer_properties(&ParquetOptions { row_group_rows: 1000, ..ParquetOptions::default() }, Shape::Otel).unwrap();
        let file = encode_as(rows, &props, 0, built.footer, copies).unwrap();
        assert_eq!(siglake::parquet_out::short_footer(&file.metadata).is_some(), copies);
        let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
        store.store.put(&store.key(&data), file.bytes.clone().into()).await.unwrap();
        let sidecar = built.sidecar.expect("an index file");
        store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
        let times = rows.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().to_vec();
        let file = DataFile {
            path: store.url_for(&data),
            size: file.bytes.len() as u64,
            rows: rows.num_rows() as u64,
            min_ts_ns: *times.iter().min().unwrap(),
            max_ts_ns: *times.iter().max().unwrap(),
            sorted: true,
            day: None,
            stats: Some(ColumnStats::from_footer(&file.metadata)),
            index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: siglake::index::index_tail(&sidecar) }),
            index_blob: None,
        };
        table.append(&[file], None).await.unwrap();
    }

    /// The rows that answer `sql` from a reader that has read nothing yet,
    /// and the bytes it read of the store for them.
    async fn asked(location: &str, sql: &str) -> (String, u64) {
        let engine = Engine::with_catalog(&[("logs".to_string(), location.to_string())], &Options::default(), None).unwrap();
        // The table's own files first, which every question reads.
        engine.run("select count(*) from logs").await.unwrap();
        let answer = engine.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err:#}"));
        // The rows of the reply, without what answering took.
        let reply: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
        (reply["rows"].to_string(), answer.stats["bytes"].as_u64().unwrap())
    }

    /// What is asked of the records' attributes, each with whether every
    /// file that has a copy answers it from the copy: by keys no value is
    /// long under, and in no other way.
    const QUESTIONS: [(&str, bool); 12] = [
        ("select log_attributes['model'] as model, count(*) as n from logs group by 1 order by 1", true),
        ("select count(*) as n from logs where log_attributes['tool'] = 't3'", true),
        ("select log_attributes['model'] as model, log_attributes['tool'] as tool, count(*) as n from logs where service_name = 'svc-1' group by 1, 2 order by 1, 2", true),
        ("select attribute(log_attributes, 'model') as model, count(*) as n from logs group by 1 order by 1", true),
        ("select count(*) as n from logs where attribute(log_attributes, 'tool') = 't1' and log_attributes['model'] = 'm2'", true),
        ("select timestamp_ns, log_attributes['tool'] as tool from logs where log_attributes['model'] = 'm0' order by timestamp_ns desc limit 5", true),
        ("select log_attributes['none'] as none, count(*) as n from logs group by 1", true),
        // Under a key that is long in some rows, and under the long ones.
        ("select log_attributes['model'] as model, count(*) as n from logs where log_attributes['sometimes'] = 's' group by 1 order by 1", false),
        ("select sum(length(log_attributes['prompt'])) as prompts, count(log_attributes['answer']) as answers, count(*) as n from logs", false),
        ("select log_attributes['model'] as model, max(length(coalesce(log_attributes['prompt'], log_attributes['answer']))) as longest from logs group by 1 order by 1", false),
        // The map whole.
        ("select body, log_attributes from logs where log_attributes['model'] = 'm1' order by timestamp_ns limit 3", false),
        ("select cardinality(log_attributes) as entries, count(*) as n from logs group by 1 order by 1", false),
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
                true => assert!(bytes * 2 < plain_bytes, "{sql}: {bytes} bytes read with copies, {plain_bytes} without"),
                false => assert!(bytes * 10 > plain_bytes * 9, "{sql}: {bytes} bytes read with copies, {plain_bytes} without"),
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
            if from_copy {
                assert!(bytes * 4 < plain_bytes, "merged: {sql}: {bytes} bytes read with copies, {plain_bytes} without");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
