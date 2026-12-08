use std::fs::File;
use std::process::Command;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow_array::{RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::ipc::writer::FileWriter;
use serde_json::{json, Value};
use siglake_core::index_config::IndexConfig;
use siglake_storage::iceberg::IcebergContext;

#[tokio::test]
async fn describe_and_import_files_across_processes() -> Result<()> {
    let data = tempfile::tempdir()?;
    let config: IndexConfig = serde_json::from_value(json!({
        "index_id":"bulk", "doc_mapping":{"mode":"strict","timestamp_field":"ts","tag_fields":[],"default_search_fields":[],
        "field_mappings":[{"name":"ts","required":true,"type":"datetime"}]}
    }))?;
    let ice = IcebergContext::open(&data.path().join("warehouse")).await?;
    ice.create_index(&config).await?;
    let invoke = |args: &[&str]| -> Result<Value> {
        let out = Command::new(env!("CARGO_BIN_EXE_siglake"))
            .arg("--data-dir")
            .arg(data.path())
            .args(["ingest-arrow", "--index", "bulk"])
            .args(args)
            .env_remove("SIGLAKE_WAREHOUSE_URL")
            .env_remove("SIGLAKE_CATALOG_URI")
            .env_remove("SIGLAKE_TENANT_NAMESPACE")
            .output()?;
        anyhow::ensure!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(serde_json::from_slice(&out.stdout)?)
    };
    let target = invoke(&["--describe"])?;
    let uuid = target["table_uuid"]
        .as_str()
        .context("missing table UUID")?;
    assert_eq!(target["fields"][0]["name"], "ts");
    let path = data.path().join("unit.arrow");
    let schema = config.to_arrow_schema();
    let mut writer = FileWriter::try_new(File::create(&path)?, &schema)?;
    writer.write(&RecordBatch::try_new(
        schema,
        vec![
            Arc::new(TimestampMicrosecondArray::from(vec![42]).with_timezone("+00:00")),
            Arc::new(StringArray::from(vec![None::<&str>])),
        ],
    )?)?;
    writer.finish()?;
    let args = [
        "--source",
        "cli",
        "--table-uuid",
        uuid,
        path.to_str().unwrap(),
    ];
    assert_eq!(invoke(&args)?["appended_rows"], 1);
    let replay = invoke(&args)?;
    assert_eq!(replay["appended_rows"], 0);
    assert_eq!(replay["rows"], 1);
    Ok(())
}
