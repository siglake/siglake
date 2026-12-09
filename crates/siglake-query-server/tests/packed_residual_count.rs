//! A packed index can cover different files with summaries, positions and source rows.
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use arrow::ipc::writer::FileWriter;
use arrow_array::{ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray};
use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    Router,
};
use iceberg::arrow::ArrowReader;
use iceberg::scan::FileScanTaskDeleteFile;
use iceberg::spec::DataContentType;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use siglake_core::index_config::IndexConfig;
use siglake_query_server::{router, AppState, AuthConfig};
use siglake_storage::iceberg::{bulk::BulkUnit, IcebergContext, IcebergTuning};
use siglake_storage::{FileTextPredicate, PositionPredicate, SiglakeStaticTableProvider};
use tower::ServiceExt;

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
        Arc::new(
            TimestampMicrosecondArray::from_iter_values((0..rows).map(|i| {
                if i % 2 == 0 {
                    123456
                } else {
                    246912
                }
            }))
            .with_timezone("+00:00"),
        ),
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
            .env("SIGLAKE_INDEX_ONLY_COUNTS", "1")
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

async fn sql(app: &Router, query: &str) -> Result<serde_json::Value> {
    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/sql/local")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({"query":query,"default_order":false}).to_string(),
                ))?,
        )
        .await?;
    let status = response.status();
    let value: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
    assert_eq!(status, StatusCode::OK, "{value}");
    Ok(value)
}

async fn exercise() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let ctx = IcebergContext::open(temp.path())
        .await?
        .with_table_cache_ttl(Duration::ZERO)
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
    let source = SiglakeStaticTableProvider::try_new_from_table(stale.clone()).await?;
    let pred = FileTextPredicate::Positions(predicate());
    assert!(source
        .indexed_term_count(TEXT, &pred, true)
        .await?
        .is_none());

    // Persist the altered metadata in the test catalog and use the same qualified
    // SQL predicate and projection that a client submits to the HTTP endpoint.
    let tx = Transaction::new(&packed);
    let mut update = tx.update_statistics();
    for stat in stale.metadata().statistics_iter() {
        update = update.set_statistics(stat.clone());
    }
    update.apply(tx)?.commit(ctx.catalog().as_ref()).await?;
    let app = router(AppState::new(Arc::new(ctx), AuthConfig::open()));
    let query = r#"SELECT count(*) AS n FROM dispatch WHERE word_phrase(dispatch."DispatchNote", 'Raven cobalt')"#;
    let response = sql(&app, query).await?;
    assert_eq!(response["rows"][0]["n"], 92, "{response}");
    let stats = &response["stats"];
    assert_eq!(stats["served_by"], "indexed_count_and_scan", "{response}");
    assert_eq!(stats["rows_scanned"], 256);
    assert_eq!(stats["scan"]["files_planned"], 2);
    assert_eq!(stats["scan"]["files_read"], 1);
    assert!(stats["scan"]["bytes_data"].as_u64().unwrap() > 0);
    let filtered =
        format!(r#"{query} AND dispatch."SentAt" < TIMESTAMP '1970-01-01 00:00:00.200000'"#);
    let response = sql(&app, &filtered).await?;
    assert_eq!(response["rows"][0]["n"], 47, "{response}");
    assert_eq!(
        response["stats"]["served_by"], "indexed_count_and_scan",
        "{response}"
    );

    // A projected scan goes through pushdown even when no aggregate shortcut
    // applies. Strict words retain short prefixes on a default-tokenized field.
    for (function, literal, hits) in [
        ("word_prefix", "b", 211),
        ("word_prefix", "ra", 303),
        ("word_pattern", "r*", 303),
        ("word_pattern", "be*", 211),
        ("word_pattern", "z*", 0),
    ] {
        let query =
            format!(r#"SELECT "{TEXT}" FROM dispatch WHERE {function}("{TEXT}", '{literal}')"#);
        let response = sql(&app, &query).await?;
        assert_eq!(response["row_count"], hits, "{query}");
    }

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
