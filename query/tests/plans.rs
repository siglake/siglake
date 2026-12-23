//! What the plan of a question takes of the reader's memory, by the bytes
//! the program has allocated and not freed. They are the whole process's:
//! so this is a program of its own, with one test.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::AsArray;
use object_store::ObjectStoreExt;
use siglake::batch::{LogBatchBuilder, Shape};
use siglake::iceberg::{ColumnStats, DataFile, Table, TableOptions};
use siglake::parquet_out::{encode_as, writer_properties, ParquetOptions};
use siglake::sink::{SinkSpec, Store};
use siglake_query::provider::attributes::Asked;
use siglake_query::{Engine, Options, Within};

#[global_allocator]
static GLOBAL: siglake::heap::Counted = siglake::heap::Counted::new();

const FILES: usize = 2;
const ROW_GROUPS: usize = 1_000;

/// A table of [`FILES`] files of [`ROW_GROUPS`] row groups of a row each,
/// new in `dir`: a file as a merge of many small ones may leave it.
async fn table_of_many_row_groups(dir: &std::path::Path) -> String {
    let location = format!("file://{}", dir.display());
    let spec: SinkSpec = location.parse().unwrap();
    let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
    let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
    for n in 0..FILES {
        let mut b = LogBatchBuilder::new();
        for i in n * ROW_GROUPS..(n + 1) * ROW_GROUPS {
            b.push_timestamp(1_700_000_000_000_000_000 + i as i64 * 1_000_000_000);
            b.observed_ns.push(0);
            b.trace_id.push(&[]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_num.push(9);
            for text in [&mut b.sev_text, &mut b.service, &mut b.body, &mut b.res_schema_url, &mut b.scope_schema_url, &mut b.scope_name, &mut b.scope_version, &mut b.event_name] {
                text.push(b"");
            }
            b.log_attrs.keys().push(b"route");
            b.log_attrs.values().push(format!("/r{}", i % 7).as_bytes());
            for (texts, typed) in [(&mut b.log_attrs, &mut b.log_typed), (&mut b.res_attrs, &mut b.res_typed), (&mut b.scope_attrs, &mut b.scope_typed)] {
                texts.end_row();
                typed.end_row();
            }
        }
        let rows = b.finish().0;
        let how = writer_properties(&ParquetOptions { row_group_rows: 1, ..ParquetOptions::default() }, Shape::Otel).unwrap();
        let file = encode_as(&rows, &how, 0, Vec::new(), false).unwrap();
        assert_eq!(file.metadata.num_row_groups(), ROW_GROUPS);
        let path = format!("data/f{n}.parquet");
        store.store.put(&store.key(&path), file.bytes.clone().into()).await.unwrap();
        let times = rows.column_by_name("timestamp_ns").unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().to_vec();
        let file = DataFile {
            path: store.url_for(&path),
            size: file.bytes.len() as u64,
            rows: ROW_GROUPS as u64,
            min_ts_ns: times[0],
            max_ts_ns: times[ROW_GROUPS - 1],
            sorted: true,
            day: None,
            stats: Some(ColumnStats::from_footer(&file.metadata)),
            index: None,
            index_blob: None,
        };
        table.append(&[file], None).await.unwrap();
    }
    location
}

/// A look at the values under a key reads every small row group of the
/// latest there are, and what it holds is told by what it reads of them,
/// not by how many others their files have.
#[test]
fn a_look_at_many_row_groups_holds_little() {
    std::env::set_var(siglake::heap::VARIABLE, "1");
    siglake::heap::count_if_asked();
    let dir = std::env::temp_dir().join(format!("siglake-query-plans-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let most = runtime.block_on(async {
        let location = table_of_many_row_groups(&dir).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options::default(), None).unwrap();
        let asked = async |row_groups: &str| {
            let body = format!(r#"{{"table": "logs", "key": "route"{row_groups}}}"#);
            let told = engine.attributes_within(&Arc::new(Asked::read(body.as_bytes(), true).unwrap().0), Within::default()).await.unwrap();
            serde_json::from_str::<serde_json::Value>(&told).unwrap()
        };
        // The footers are held from here on, and the dictionaries, which are not the look's.
        for _ in 0..2 {
            asked(r#", "row_groups": 1"#).await;
        }
        let held = siglake::heap::live_bytes();
        let done = Arc::new(AtomicBool::new(false));
        let watch = std::thread::spawn({
            let done = done.clone();
            move || {
                let mut most = 0;
                while !done.load(Relaxed) {
                    most = most.max(siglake::heap::live_bytes());
                    std::thread::sleep(Duration::from_micros(20));
                }
                most
            }
        });
        let told = asked("").await;
        done.store(true, Relaxed);
        assert_eq!((&told["stats"]["planned"]["row_groups"], told["values"].as_array().unwrap().len(), &told["complete"]), (&(FILES * ROW_GROUPS).into(), 7, &true.into()));
        watch.join().unwrap().saturating_sub(held)
    });
    let _ = std::fs::remove_dir_all(&dir);
    println!("{:.1} MiB", most as f64 / (1 << 20) as f64);
    assert!(most < 24 << 20, "a look at {} row groups held {most} bytes", FILES * ROW_GROUPS);
}
