use std::sync::Arc;

use anyhow::Result;
use arrow::ipc::writer::FileWriter;
use arrow_array::{Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::prelude::SessionContext;
use siglake_core::index_config::IndexConfig;
use siglake_storage::iceberg::bulk::BulkUnit;
use siglake_storage::iceberg::IcebergContext;

fn config() -> IndexConfig {
    serde_json::from_value(serde_json::json!({
        "index_id":"records",
        "doc_mapping":{
            "mode":"strict",
            "timestamp_field":"Timestamp",
            "tag_fields":[],
            "default_search_fields":["Body"],
            "field_mappings":[
                {"name":"Timestamp","type":"datetime","required":true},
                {"name":"Body","type":"text","required":true,"tokenizer":"default"},
                {"name":"Labels","type":"json","required":false}
            ]
        }
    }))
    .unwrap()
}

fn unit(name: &str, body: &str, labels: &str) -> BulkUnit {
    unit_at(name, body, labels, 1758585600180955)
}

fn unit_at(name: &str, body: &str, labels: &str, timestamp: i64) -> BulkUnit {
    let schema = config().to_arrow_schema();
    let columns: Vec<arrow_array::ArrayRef> = vec![
        Arc::new(TimestampMicrosecondArray::from(vec![timestamp]).with_timezone("+00:00")),
        Arc::new(StringArray::from(vec![body])),
        Arc::new(StringArray::from(vec![labels])),
        Arc::new(StringArray::from(vec![
            r#"{"Timestamp":1758585600180955029}"#,
        ])),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let mut writer = FileWriter::try_new(Vec::new(), &schema).unwrap();
    writer.write(&batch).unwrap();
    BulkUnit {
        name: name.into(),
        ipc: writer.into_inner().unwrap(),
    }
}

async fn stored(ice: &IcebergContext) -> Result<Vec<(String, String)>> {
    let ctx = SessionContext::new();
    assert!(ice.register_index_with_datafusion(&ctx, "records").await?);
    let batches = ctx
        .sql(r#"SELECT "Body", attributes FROM records ORDER BY "Body""#)
        .await?
        .collect()
        .await?;
    let mut records = Vec::new();
    for batch in batches {
        let body = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let residual = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            records.push((body.value(i).into(), residual.value(i).into()));
        }
    }
    Ok(records)
}

#[tokio::test]
async fn replay_after_restart_preserves_source_payload_and_table_identity() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let ice = IcebergContext::open(temp.path()).await?;
    let ident = ice.create_index(&config()).await?;
    let (uuid, _) = ice.describe_bulk_target("records").await?;
    let first = ice
        .append_bulk_units(
            "records",
            uuid,
            "source",
            vec![unit("one", "a", "{}"), unit("two", "b", "[]")],
        )
        .await?;
    assert_eq!((first.units, first.rows, first.appended_rows), (2, 2, 2));
    let before = ice.snapshot_count_for(&ident).await?;
    drop(ice);
    let ice = IcebergContext::open(temp.path()).await?;
    let replay = ice
        .append_bulk_units(
            "records",
            uuid,
            "source",
            vec![
                unit("two", "b", "[]"),
                unit("one", "a", "{}"),
                unit("one", "a", "{}"),
            ],
        )
        .await?;
    assert_eq!((replay.units, replay.rows, replay.appended_rows), (2, 2, 0));
    assert_eq!(ice.snapshot_count_for(&ident).await?, before);
    let err = ice
        .append_bulk_units(
            "records",
            uuid,
            "source",
            vec![unit("one", "changed", "{}"), unit("three", "c", "null")],
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("different payload"));
    assert!(ice
        .append_bulk_units(
            "records",
            uuid,
            "source",
            vec![unit("three", "c", "null"), unit("bad", "d", "{")]
        )
        .await
        .is_err());
    assert!(ice
        .append_bulk_units(
            "records",
            uuid::Uuid::new_v4(),
            "source",
            vec![unit("three", "c", "null")]
        )
        .await
        .is_err());
    assert_eq!(ice.snapshot_count_for(&ident).await?, before);
    let mixed = ice
        .append_bulk_units(
            "records",
            uuid,
            "source",
            vec![unit("two", "b", "[]"), unit("three", "c", "null")],
        )
        .await?;
    assert_eq!((mixed.units, mixed.rows, mixed.appended_rows), (2, 2, 1));
    let results = stored(&ice).await?;
    assert_eq!(
        results.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    assert!(results
        .iter()
        .all(|r| r.1 == r#"{"Timestamp":1758585600180955029}"#));
    assert!(ice.delete_index("records").await?);
    ice.create_index(&config()).await?;
    let (next_uuid, _) = ice.describe_bulk_target("records").await?;
    assert_ne!(next_uuid, uuid);
    assert!(ice
        .append_bulk_units("records", uuid, "source", vec![unit("one", "a", "{}")])
        .await
        .is_err());
    let recreation = ice
        .append_bulk_units("records", next_uuid, "source", vec![unit("one", "a", "{}")])
        .await?;
    assert_eq!(recreation.appended_rows, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overlapping_groups_publish_each_unit_once() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let left = IcebergContext::open(temp.path()).await?;
    left.create_index(&config()).await?;
    let right = IcebergContext::open(temp.path()).await?;
    let (uuid, _) = left.describe_bulk_target("records").await?;
    let (a, b) = tokio::join!(
        left.append_bulk_units(
            "records",
            uuid,
            "p",
            vec![unit("a", "a", "{}"), unit("shared", "b", "{}")]
        ),
        right.append_bulk_units(
            "records",
            uuid,
            "p",
            vec![unit("shared", "b", "{}"), unit("c", "c", "{}")]
        )
    );
    assert_eq!(a?.rows, 2);
    assert_eq!(b?.rows, 2);
    let observer = IcebergContext::open(temp.path()).await?;
    assert_eq!(
        stored(&observer)
            .await?
            .iter()
            .map(|r| r.0.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    let ctx = SessionContext::new();
    observer
        .register_index_with_datafusion(&ctx, "records")
        .await?;
    let count = ctx
        .sql("SELECT count(*) FROM records")
        .await?
        .collect()
        .await?;
    assert_eq!(
        count[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        3
    );
    Ok(())
}

#[tokio::test]
async fn small_receipt_page_spills_without_losing_earlier_units() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let ice = IcebergContext::open(temp.path()).await?;
    let ident = ice.create_index(&config()).await?;
    let (uuid, _) = ice.describe_bulk_target("records").await?;
    // Stable source keys chosen from one receipt shard.
    let names = ["unit-836", "unit-898", "unit-953", "unit-1035"];
    let inputs = |subset: &[&str]| subset.iter().map(|name| unit(name, name, "{}")).collect();
    ice.append_bulk_units("records", uuid, "source", inputs(&names[..2]))
        .await?;
    let shard = "siglake.bulk.receipts.v1.00";
    let table = ice.catalog().load_table(&ident).await?;
    assert!(table.metadata().properties()[shard].starts_with("inline:"));
    ice.append_bulk_units("records", uuid, "source", inputs(&names[2..]))
        .await?;
    let table = ice.catalog().load_table(&ident).await?;
    assert!(!table.metadata().properties()[shard].starts_with("inline:"));
    drop(ice);
    let restarted = IcebergContext::open(temp.path()).await?;
    let ack = restarted
        .append_bulk_units("records", uuid, "source", inputs(&names))
        .await?;
    assert_eq!((ack.rows, ack.appended_rows), (4, 0));
    assert!(restarted
        .append_bulk_units(
            "records",
            uuid,
            "source",
            vec![unit(names[0], "changed", "{}")]
        )
        .await
        .is_err());
    Ok(())
}

#[tokio::test]
async fn streamed_files_split_at_sort_and_partition_boundaries_and_replay() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let units = tempfile::tempdir()?;
    let ice = IcebergContext::open(temp.path()).await?.with_tuning(
        siglake_storage::iceberg::IcebergTuning {
            segmented_index_at_flush: Some(true),
            index_at_flush: Some(true),
            ..Default::default()
        },
    );
    let ident = ice.create_index(&config()).await?;
    let (uuid, _) = ice.describe_bulk_target("records").await?;
    let start = 1758585600180955;
    let paths: Vec<_> = [
        ("a", start),
        ("b", start + 100),
        ("c", start + 20),
        ("d", start + 86_400_000_000i64),
    ]
    .into_iter()
    .map(|(name, ts)| {
        let p = units.path().join(name);
        std::fs::write(&p, unit_at(name, name, "{}", ts).ipc).unwrap();
        p
    })
    .collect();
    let mut replay = paths.clone();
    replay.push(paths[0].clone());
    let (ack, n) = ice
        .append_bulk_files("records", uuid, "ordered", &replay, 1 << 20)
        .await?;
    assert_eq!((ack.units, ack.rows, ack.appended_rows, n), (4, 4, 4, 5));
    let rows = ice.live_data_files(&ident).await?;
    assert_eq!(rows.len(), 3);
    let mut sizes = rows.iter().map(|f| f.record_count()).collect::<Vec<_>>();
    sizes.sort();
    assert_eq!(sizes, [1, 1, 2]);
    let snapshots = ice.snapshot_count_for(&ident).await?;
    let (ack, _) = ice
        .append_bulk_files("records", uuid, "ordered", &paths, 1 << 20)
        .await?;
    assert_eq!((ack.rows, ack.appended_rows), (4, 0));
    assert_eq!(ice.snapshot_count_for(&ident).await?, snapshots);
    assert_eq!(
        stored(&ice)
            .await?
            .iter()
            .map(|r| r.0.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c", "d"]
    );
    let first = units.path().join("pending");
    std::fs::write(&first, unit("pending", "pending", "{}").ipc)?;
    let broken = units.path().join("broken");
    std::fs::write(&broken, b"truncated")?;
    assert!(ice
        .append_bulk_files(
            "records",
            uuid,
            "ordered",
            &[first.clone(), broken],
            1 << 20
        )
        .await
        .is_err());
    assert_eq!(ice.snapshot_count_for(&ident).await?, snapshots);
    std::fs::write(&paths[0], unit("a", "changed", "{}").ipc)?;
    assert!(ice
        .append_bulk_files(
            "records",
            uuid,
            "ordered",
            &[first.clone(), paths[0].clone()],
            1 << 20
        )
        .await
        .is_err());
    assert_eq!(ice.snapshot_count_for(&ident).await?, snapshots);
    assert_eq!(
        ice.append_bulk_files("records", uuid, "ordered", &[first], 1 << 20)
            .await?
            .0
            .appended_rows,
        1
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn concurrent_stream_and_unit_commit_acknowledge_shared_rows_once() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let left = IcebergContext::open(dir.path()).await?.with_tuning(
        siglake_storage::iceberg::IcebergTuning {
            segmented_index_at_flush: Some(true),
            ..Default::default()
        },
    );
    left.create_index(&config()).await?;
    let right = IcebergContext::open(dir.path()).await?;
    let (uuid, _) = left.describe_bulk_target("records").await?;
    let source = tempfile::tempdir()?;
    let paths = ["a", "b"].map(|n| {
        let p = source.path().join(n);
        std::fs::write(&p, unit(n, n, "{}").ipc).unwrap();
        p
    });
    let (l, r) = tokio::join!(
        left.append_bulk_files("records", uuid, "parallel", &paths, 1 << 20),
        right.append_bulk_units(
            "records",
            uuid,
            "parallel",
            vec![unit("b", "b", "{}"), unit("c", "c", "{}")]
        )
    );
    assert_eq!(l?.0.rows, 2);
    assert_eq!(r?.rows, 2);
    let observer = IcebergContext::open(dir.path()).await?;
    assert_eq!(stored(&observer).await?.len(), 3);
    Ok(())
}
