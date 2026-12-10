use std::sync::Arc;

use anyhow::Result;
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray, TimestampNanosecondArray};
use datafusion::parquet::arrow::ArrowWriter;
use serde_json::json;
use siglake_core::index_config::IndexConfig;
use siglake_query_server::{router, AppState, AuthConfig};
use siglake_storage::iceberg::bulk::{parquet_packet, BulkAck};
use siglake_storage::iceberg::{IcebergContext, IcebergTuning};
use tower::ServiceExt;

#[tokio::test(flavor = "multi_thread")]
async fn authenticated_compressed_groups_are_durable_and_replayable() -> Result<()> {
    if std::env::var("SIGLAKE_BULK_HTTP_INGEST").as_deref() != Ok("1") {
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "authenticated_compressed_groups_are_durable_and_replayable",
                "--nocapture",
            ])
            .env("SIGLAKE_BULK_HTTP_INGEST", "1")
            .status()?;
        assert!(status.success(), "bulk import integration test failed");
        return Ok(());
    }
    let tmp = tempfile::tempdir()?;
    let ice = Arc::new(
        IcebergContext::open(&tmp.path().join("warehouse"))
            .await?
            .with_tuning(IcebergTuning {
                segmented_index_at_flush: Some(true),
                ..Default::default()
            }),
    );
    let cfg: IndexConfig = serde_json::from_value(
        json!({"index_id":"logs","doc_mapping":{"mode":"strict","timestamp_field":"ts","tag_fields":[],"default_search_fields":["body"],"field_mappings":[{"name":"ts","type":"datetime","required":true},{"name":"body","type":"text","required":true}]}}),
    )?;
    let table = ice.create_index(&cfg).await?;
    let (table_uuid, _) = ice.describe_bulk_target("logs").await?;
    let app = router(AppState::new(
        ice.clone(),
        AuthConfig::from_tokens(["fixture-token"]),
    ));
    let path = tmp.path().join("source.parquet");
    let batch = RecordBatch::try_from_iter([
        (
            "ts",
            Arc::new(
                TimestampNanosecondArray::from(vec![1_000_001, 1_000_002]).with_timezone("UTC"),
            ) as ArrayRef,
        ),
        (
            "body",
            Arc::new(StringArray::from(vec!["one", "two"])) as ArrayRef,
        ),
    ])?;
    let mut input = ArrowWriter::try_new(std::fs::File::create(&path)?, batch.schema(), None)?;
    input.write(&batch)?;
    input.close()?;
    let make_request = |authenticated: bool| -> Result<_> {
        let upload = parquet_packet::upload(
            &path,
            0,
            None,
            parquet_packet::ParquetImport {
                source: "source".into(),
                table_uuid,
                target_file_mib: 32,
                files_per_commit: 1,
                exclude_source_fields: vec![],
            },
        )?;
        let mut request = Request::post("/api/v1/indexes/logs/bulk/parquet");
        if authenticated {
            request = request.header("authorization", "Bearer fixture-token");
        }
        Ok(request.body(Body::from_stream(upload.body))?)
    };
    assert_eq!(
        app.clone().oneshot(make_request(false)?).await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let before = ice.snapshot_count_for(&table).await?;
    for new_rows in [2, 0] {
        let resp = app.clone().oneshot(make_request(true)?).await?;
        assert_eq!(resp.status(), StatusCode::OK);
        let acks: Vec<BulkAck> = serde_json::from_slice(&to_bytes(resp.into_body(), 4096).await?)?;
        assert_eq!(acks.len(), 1);
        assert_eq!(
            (acks[0].table_uuid, acks[0].rows, acks[0].appended_rows),
            (table_uuid, 2, new_rows)
        );
    }
    assert_eq!(ice.snapshot_count_for(&table).await?, before + 1);
    let query = Request::post("/api/v1/sql")
        .header("authorization", "Bearer fixture-token")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({"query":"SELECT count(*) AS n FROM logs","exact":true}).to_string(),
        ))?;
    let resp = app.oneshot(query).await?;
    assert_eq!(resp.status(), StatusCode::OK);
    let result: serde_json::Value =
        serde_json::from_slice(&to_bytes(resp.into_body(), 65536).await?)?;
    assert_eq!(result["rows"], json!([{"n":2}]));
    Ok(())
}
