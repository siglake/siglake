//! What a question takes of the reader's memory beyond what is counted to
//! it, by the bytes the program has allocated and not freed. They are the
//! whole process's: so this is a program of its own, and its tests are run
//! one after another ([`ALONE`]).

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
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

/// Held by the test that is running.
static ALONE: Mutex<()> = Mutex::new(());

const FILES: usize = 2;
const ROW_GROUPS: usize = 1_000;

/// The most bytes that were allocated at once while `asked` was, beside
/// those there were before it, and what came of it.
async fn beside<T>(asked: impl Future<Output = T>) -> (u64, T) {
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
    let told = asked.await;
    done.store(true, Relaxed);
    (watch.join().unwrap().saturating_sub(held), told)
}

/// A table new in `dir`, of `files` files of `rows` records each, written
/// as `how` says, in `row_groups` row groups each. A record has the
/// attributes `keys` gives its number.
async fn table_of(dir: &std::path::Path, files: usize, rows: usize, row_groups: usize, how: ParquetOptions, keys: impl Fn(usize) -> Vec<(String, String)>) -> String {
    let location = format!("file://{}", dir.display());
    let spec: SinkSpec = location.parse().unwrap();
    let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
    let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
    for n in 0..files {
        let mut b = LogBatchBuilder::new();
        for i in n * rows..(n + 1) * rows {
            b.push_timestamp(1_700_000_000_000_000_000 + i as i64 * 1_000_000_000);
            b.observed_ns.push(0);
            b.trace_id.push(&[]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_num.push(9);
            for text in [&mut b.sev_text, &mut b.body, &mut b.event_name] {
                text.push(b"");
            }
            for said in [&mut b.service, &mut b.res_schema_url, &mut b.scope_schema_url, &mut b.scope_name, &mut b.scope_version] {
                said.push(b"");
            }
            for (key, value) in keys(i) {
                b.log_attrs.keys().push(key.as_bytes());
                b.log_attrs.values().push(value.as_bytes());
            }
            for (texts, typed) in [(&mut b.log_attrs, &mut b.log_typed), (&mut b.res_attrs, &mut b.res_typed), (&mut b.scope_attrs, &mut b.scope_typed)] {
                texts.end_row();
                typed.end_row();
            }
        }
        let batch = b.finish().0;
        let file = encode_as(&batch, &writer_properties(&how, Shape::Otel).unwrap(), 0, Vec::new(), false).unwrap();
        assert_eq!(file.metadata.num_row_groups(), row_groups);
        let path = format!("data/f{n}.parquet");
        store.store.put(&store.key(&path), file.bytes.clone().into()).await.unwrap();
        let times = batch.column_by_name("timestamp_ns").unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().to_vec();
        let file = DataFile {
            path: store.url_for(&path),
            size: file.bytes.len() as u64,
            rows: rows as u64,
            min_ts_ns: times[0],
            max_ts_ns: times[rows - 1],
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
    let _alone = ALONE.lock().unwrap_or_else(|failed| failed.into_inner());
    std::env::set_var(siglake::heap::VARIABLE, "1");
    siglake::heap::count_if_asked();
    let dir = std::env::temp_dir().join(format!("siglake-query-plans-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let most = runtime.block_on(async {
        // Row groups of a row each: a file as a merge of many small ones may leave it.
        let how = ParquetOptions { row_group_rows: 1, ..ParquetOptions::default() };
        let location = table_of(&dir, FILES, ROW_GROUPS, ROW_GROUPS, how, |i| vec![("route".into(), format!("/r{}", i % 7))]).await;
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
        let (most, told) = beside(asked("")).await;
        assert_eq!((&told["stats"]["planned"]["row_groups"], told["values"].as_array().unwrap().len(), &told["complete"]), (&(FILES * ROW_GROUPS).into(), 7, &true.into()));
        most
    });
    let _ = std::fs::remove_dir_all(&dir);
    println!("{:.1} MiB", most as f64 / (1 << 20) as f64);
    assert!(most < 24 << 20, "a look at {} row groups held {most} bytes", FILES * ROW_GROUPS);
}

/// A dictionary that is stored in little and opens to much is counted before
/// it is opened: a look that is refused the memory for it never held it.
#[test]
fn a_dictionary_there_is_no_room_for_is_not_opened() {
    let _alone = ALONE.lock().unwrap_or_else(|failed| failed.into_inner());
    std::env::set_var(siglake::heap::VARIABLE, "1");
    siglake::heap::count_if_asked();
    let dir = std::env::temp_dir().join(format!("siglake-query-opens-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let most = runtime.block_on(async {
        // One row group of 12,000 keys of 4,006 bytes that are alike but for six: 48 MB in one dictionary.
        let how = ParquetOptions { row_group_rows: 200, dictionary_page_bytes: 256 << 20, ..ParquetOptions::default() };
        let location = table_of(&dir, 1, 200, 1, how, |i| (0..60).map(|k| (format!("{}{:06}", "k".repeat(4_000), i * 60 + k), "v".into())).collect()).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), location)], &Options { questions_memory_bytes: 8 << 20, ..Options::default() }, None).unwrap();
        let asked = Arc::new(Asked::read(br#"{"table": "logs"}"#, false).unwrap().0);
        let refused = async || {
            let told = engine.attributes_within(&asked, Within::default()).await;
            assert!(matches!(&told, Err(siglake_query::Unanswered::Memory(why)) if format!("{why:#}").contains("the dictionaries of a look at attributes")), "{told:?}");
        };
        // The footer is held from here on, which is not the look's.
        refused().await;
        let mut most = 0;
        for _ in 0..5 {
            most = most.max(beside(refused()).await.0);
        }
        most
    });
    let _ = std::fs::remove_dir_all(&dir);
    println!("{:.1} MiB", most as f64 / (1 << 20) as f64);
    assert!(most < 16 << 20, "a look that was refused held {most} bytes");
}
