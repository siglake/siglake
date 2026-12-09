//! A packed index can cover different files with summaries, positions and source rows.
use std::sync::{atomic::Ordering::Relaxed, Arc};

use anyhow::Result;
use arrow::ipc::writer::FileWriter;
use arrow_array::{ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::common::DFSchema;
use datafusion::logical_expr::ident;
use datafusion::prelude::{lit, SessionContext};
use iceberg::arrow::ArrowReader;
use iceberg::scan::FileScanTaskDeleteFile;
use iceberg::spec::DataContentType;
use iceberg::table::Table;
use siglake_core::index_config::IndexConfig;
use siglake_query_server::udfs::register_udfs;
use siglake_storage::iceberg::{bulk::BulkUnit, IcebergContext, IcebergTuning};
use siglake_storage::{FileTextPredicate, PositionPredicate, SiglakeStaticTableProvider};

const TEXT: &str = "DispatchNote";
const PHRASE: &str = "siglake.phrase-counts.v1";
const LAYOUT: &str = "siglake.word-layout.v1";
const SOURCE: &str = "siglake.catalog-source.v1";

fn unit(config: &IndexConfig, name: &str, hits: usize) -> Result<BulkUnit> {
    let schema = config.to_arrow_schema();
    let rows = 256;
    let text = (0..rows).map(|i| {
        if i < hits {
            Some("Raven—COBALT")
        } else if i % 2 == 0 {
            None
        } else {
            Some("cobalt before raven")
        }
    });
    let columns: Vec<ArrayRef> = vec![
        Arc::new(TimestampMicrosecondArray::from(vec![123456; rows]).with_timezone("+00:00")),
        Arc::new(StringArray::from_iter(text)),
        Arc::new(StringArray::from(vec![None::<&str>; rows])),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    let mut writer = FileWriter::try_new(Vec::new(), &schema)?;
    writer.write(&batch)?;
    Ok(BulkUnit {
        name: name.into(),
        ipc: writer.into_inner()?,
    })
}

fn alter_reference(
    table: &Table,
    file: &str,
    alter: impl Fn(&mut std::collections::HashMap<String, String>),
) -> Result<Table> {
    let mut builder = table.metadata().clone().into_builder(None);
    let mut changed = 0;
    for mut stat in table.metadata().statistics_iter().cloned() {
        for blob in &mut stat.blob_metadata {
            if blob.properties.contains_key(SOURCE)
                && blob.properties.get("data_file").is_some_and(|v| v == file)
            {
                alter(&mut blob.properties);
                changed += 1;
            }
        }
        builder = builder.set_statistics(stat);
    }
    assert_eq!(changed, 1);
    Ok(Table::builder()
        .metadata(builder.build()?.metadata)
        .runtime(iceberg::Runtime::current())
        .file_io(table.file_io().clone())
        .identifier(table.identifier().clone())
        .build()?)
}

#[test]
fn packed_residuals_keep_proven_counts() -> Result<()> {
    // The reader and writer capture deployment settings on first use.
    if std::env::var_os("SIGLAKE_TEST_PACKED_RESIDUAL_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "packed_residuals_keep_proven_counts",
                "--nocapture",
            ])
            .env("SIGLAKE_TEST_PACKED_RESIDUAL_CHILD", "1")
            .env("SIGLAKE_SEGMENTED_INDEX_READS", "1")
            .env("SIGLAKE_POSITIONAL_INDEX_WRITES", "1")
            .env("SIGLAKE_INDEX_FREQUENCY_SUMMARIES", "1")
            .env("SIGLAKE_POSITIONAL_PHRASE_SUMMARIES", "1")
            .status()?;
        assert!(status.success());
        return Ok(());
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(exercise())
}

async fn exercise() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let ctx = IcebergContext::open(temp.path())
        .await?
        .with_inverted_index(true)
        .with_tuning(IcebergTuning {
            index_at_flush: Some(true),
            segmented_index_at_flush: Some(true),
            ..Default::default()
        });
    let config: IndexConfig =
        serde_json::from_value(serde_json::json!({"index_id":"dispatch","doc_mapping":{
        "mode":"strict","timestamp_field":"SentAt","default_search_fields":[TEXT],"field_mappings":[
            {"name":"SentAt","type":"datetime","required":true},
            {"name":TEXT,"type":"text","required":false,"tokenizer":"default"}
        ]}}))?;
    let table_id = ctx.create_index(&config).await?;
    let (uuid, _) = ctx.describe_bulk_target("dispatch").await?;
    for (name, hits) in [("first", 89), ("second", 3)] {
        ctx.append_bulk_units("dispatch", uuid, "writer", vec![unit(&config, name, hits)?])
            .await?;
    }
    let predicate = || PositionPredicate::Phrase(vec!["raven".into(), "cobalt".into()]);
    let old =
        SiglakeStaticTableProvider::try_new_from_table(ctx.catalog().load_table(&table_id).await?)
            .await?;
    let count = old
        .indexed_term_count(TEXT, &FileTextPredicate::Positions(predicate()), true)
        .await?
        .expect("unpacked index");
    assert_eq!((count.rows, count.files, count.examined), (92, 2, 0));
    assert!(ctx.pack_table_statistics("dispatch", uuid).await?.is_some());
    let packed = ctx.catalog().load_table(&table_id).await?;
    let source = SiglakeStaticTableProvider::try_new_from_table(packed.clone()).await?;
    let (io, mut tasks) = source
        .position_tasks(TEXT)
        .await?
        .expect("both files carry positions");
    assert_eq!(tasks.len(), 2);
    for t in &tasks {
        assert!(t
            .statistics_blobs
            .iter()
            .any(|r| r.properties.contains_key(SOURCE) && !r.properties.contains_key(LAYOUT)));
    }
    let name = tasks[0].data_file_path().to_string();

    // One file's phrase dictionary cannot certify this query. Its bound postings can.
    let mixed = alter_reference(&packed, &name, |p| {
        p.insert(PHRASE.into(), "unavailable".into());
    })?;
    let source = SiglakeStaticTableProvider::try_new_from_table(mixed).await?;
    let count = source
        .indexed_term_count(TEXT, &FileTextPredicate::Positions(predicate()), true)
        .await?
        .expect("packed position layout restored");
    assert_eq!(
        (count.rows, count.files, count.examined, count.data_bytes),
        (92, 2, 0, 0)
    );

    // The other file can still be counted from valid metadata. An ordinal for a
    // different registration cannot attach any layout to this file.
    let wrong = tasks[1]
        .statistics_blobs
        .iter()
        .find_map(|r| r.properties.get(SOURCE))
        .unwrap()
        .clone();
    let stale = alter_reference(&packed, &name, |p| {
        p.insert(SOURCE.into(), wrong.clone());
    })?;
    let source = SiglakeStaticTableProvider::try_new_from_table(stale).await?;
    let session = SessionContext::new();
    register_udfs(&session);
    let expr = session.state().scalar_functions()["word_phrase"]
        .call(vec![ident(TEXT), lit("Raven cobalt")]);
    let compile = |schema: &arrow_schema::Schema| {
        let schema = DFSchema::try_from(schema.clone()).ok()?;
        session
            .state()
            .create_physical_expr(expr.clone(), &schema)
            .ok()
    };
    let pred = FileTextPredicate::Positions(predicate());
    assert!(source
        .indexed_term_count(TEXT, &pred, true)
        .await?
        .is_none());
    let count = source
        .indexed_term_count_with_residual(TEXT, &pred, true, Some(&compile))
        .await?
        .expect("only the unbound file needs source evaluation");
    assert_eq!((count.rows, count.files, count.examined), (92, 2, 256));
    assert_eq!(count.scan.scan_counters().files_read.load(Relaxed), 1);
    assert!(count.data_bytes > 0);

    iceberg::scan::catalog_families::attach(&packed, &mut tasks, &[PHRASE, LAYOUT], true).await;
    tasks[0].deletes.push(FileScanTaskDeleteFile {
        file_path: "delete".into(),
        file_size_in_bytes: 1,
        file_type: DataContentType::PositionDeletes,
        partition_spec_id: 0,
        equality_ids: None,
    });
    assert_eq!(
        ArrowReader::positional_count(&io, &tasks[0], TEXT, &predicate(), true).await?,
        None
    );
    Ok(())
}
