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
async fn small_receipt_page_compresses_without_losing_earlier_units() -> Result<()> {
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
    // Restore the original external JSON representation, then add more units
    // through the public API. Older tables must keep recognizing every receipt.
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use sha2::{Digest, Sha256};
    let json = table.metadata().properties()[shard]
        .strip_prefix("inline:")
        .unwrap();
    let pointer = format!(
        "{}.{:x}",
        uuid::Uuid::new_v4(),
        Sha256::digest(json.as_bytes())
    );
    let path = format!(
        "{}/bulk-receipts/v1/{uuid}/{pointer}.json",
        table.metadata().location().trim_end_matches('/')
    );
    table
        .file_io()
        .new_output(path)?
        .write(json.to_owned().into_bytes().into())
        .await?;
    let tx = Transaction::new(&table);
    tx.update_table_properties()
        .set(shard.to_owned(), pointer)
        .apply(tx)?
        .commit(ice.catalog().as_ref())
        .await?;
    ice.append_bulk_units("records", uuid, "source", inputs(&names[2..]))
        .await?;
    let table = ice.catalog().load_table(&ident).await?;
    assert!(table.metadata().properties()[shard].starts_with("z1:"));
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

#[tokio::test]
async fn full_receipt_shards_share_one_immutable_pack_and_detect_changed_bytes() -> Result<()> {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir()?;
    let ice = IcebergContext::open(dir.path()).await?;
    let ident = ice.create_index(&config()).await?;
    let (uuid, _) = ice.describe_bulk_target("records").await?;
    let mut a = Vec::new();
    let mut b = Vec::new();
    let source = "pack";
    for i in 0.. {
        let name = format!("item-{i}");
        let mut hash = Sha256::new();
        hash.update((source.len() as u64).to_be_bytes());
        hash.update(source.as_bytes());
        hash.update(name.as_bytes());
        let shard = hash.finalize()[0];
        if shard == 0 && a.len() < 48 {
            a.push(name);
        } else if shard == 1 && b.len() < 48 {
            b.push(name);
        }
        if a.len() == 48 && b.len() == 48 {
            break;
        }
    }
    let names: Vec<_> = a.iter().chain(b.iter()).collect();
    let inputs = || names.iter().map(|n| unit(n, n, "{}")).collect::<Vec<_>>();
    assert_eq!(
        ice.append_bulk_units("records", uuid, source, inputs())
            .await?
            .appended_rows,
        96
    );
    let table = ice.catalog().load_table(&ident).await?;
    let roots = ["00", "01"].map(|k| {
        table.metadata().properties()[&format!("siglake.bulk.receipts.v1.{k}")]
            .split(':')
            .collect::<Vec<_>>()
    });
    assert_eq!(roots[0][0], "p1");
    assert_eq!(roots[0][1], roots[1][1]);
    assert_ne!(roots[0][2], roots[1][2]);
    let pack = table
        .metadata()
        .location()
        .trim_end_matches('/')
        .to_string()
        + "/bulk-receipts/v2/"
        + &uuid.to_string()
        + "/"
        + roots[0][1]
        + ".pack";
    drop(ice);
    let replay = IcebergContext::open(dir.path()).await?;
    let before = replay.snapshot_count_for(&ident).await?;
    assert_eq!(
        replay
            .append_bulk_units("records", uuid, source, inputs())
            .await?
            .appended_rows,
        0
    );
    assert!(replay
        .append_bulk_units("records", uuid, source, vec![unit(&a[0], "changed", "{}")])
        .await
        .is_err());
    let file = table.file_io().new_input(&pack)?;
    let mut corrupted = file.read().await?.to_vec();
    corrupted[0] ^= 1;
    table
        .file_io()
        .new_output(&pack)?
        .write(corrupted.into())
        .await?;
    assert!(replay
        .append_bulk_units("records", uuid, source, vec![unit(&a[0], &a[0], "{}")])
        .await
        .is_err());
    assert_eq!(
        replay
            .append_bulk_units("records", uuid, source, vec![unit(&b[0], &b[0], "{}")])
            .await?
            .appended_rows,
        0
    );
    assert_eq!(before, replay.snapshot_count_for(&ident).await?);
    Ok(())
}

#[tokio::test]
async fn multi_file_source_group_publishes_one_snapshot_and_replays_in_smaller_groups() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let inputs = tempfile::tempdir()?;
    let ice = IcebergContext::open(dir.path()).await?.with_tuning(
        siglake_storage::iceberg::IcebergTuning {
            segmented_index_at_flush: Some(true),
            index_at_flush: Some(true),
            ..Default::default()
        },
    );
    let ident = ice.create_index(&config()).await?;
    let (uuid, _) = ice.describe_bulk_target("records").await?;
    let paths = (0..4)
        .map(|i| {
            let name = format!("unit-{i}");
            let p = inputs.path().join(&name);
            std::fs::write(
                &p,
                unit_at(&name, &name, "{}", 1758585600180955 + i * 86_400_000_000i64).ipc,
            )
            .unwrap();
            p
        })
        .collect::<Vec<_>>();
    let before = ice.snapshot_count_for(&ident).await?;
    let (ack, consumed) = ice
        .append_bulk_file_group("records", uuid, "units", &paths, 1, 4)
        .await?;
    assert_eq!((ack.rows, ack.appended_rows, consumed), (4, 4, 4));
    assert_eq!(ice.snapshot_count_for(&ident).await?, before + 1);
    assert_eq!(ice.live_data_files(&ident).await?.len(), 4);
    for p in &paths {
        let (ack, _) = ice
            .append_bulk_files("records", uuid, "units", std::slice::from_ref(p), 1)
            .await?;
        assert_eq!(ack.appended_rows, 0);
    }
    assert_eq!(ice.snapshot_count_for(&ident).await?, before + 1);
    Ok(())
}

#[tokio::test]
async fn named_stream_replays_files_and_rolls_back_an_incomplete_group() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let ice = IcebergContext::open(temp.path()).await?.with_tuning(
        siglake_storage::iceberg::IcebergTuning {
            segmented_index_at_flush: Some(true),
            index_at_flush: Some(true),
            ..Default::default()
        },
    );
    let ident = ice.create_index(&config()).await?;
    let (uuid, _) = ice.describe_bulk_target("records").await?;
    let target = 16 * 1024 * 1024;
    let before = ice.snapshot_count_for(&ident).await?;
    let mut wrong_table = vec![Ok(unit("one", "a", "{}"))].into_iter().peekable();
    assert!(ice
        .append_bulk_stream_group(
            "records",
            uuid::Uuid::new_v4(),
            "producer",
            &mut wrong_table,
            target,
            2
        )
        .await
        .is_err());
    let mut incomplete = vec![
        Ok(unit("one", "a", "{}")),
        Err(anyhow::anyhow!("lost input")),
    ]
    .into_iter()
    .peekable();
    assert!(ice
        .append_bulk_stream_group("records", uuid, "producer", &mut incomplete, target, 2)
        .await
        .is_err());
    assert_eq!(ice.snapshot_count_for(&ident).await?, before);
    let mut valid = vec![
        Ok(unit("one", "a", "{}")),
        Ok(unit("one", "a", "{}")),
        Ok(unit("two", "b", "[]")),
    ]
    .into_iter()
    .peekable();
    let ack = ice
        .append_bulk_stream_group("records", uuid, "producer", &mut valid, target, 2)
        .await?
        .unwrap();
    assert_eq!((ack.units, ack.rows, ack.appended_rows), (2, 2, 2));
    assert!(ice
        .append_bulk_stream_group("records", uuid, "producer", &mut valid, target, 2)
        .await?
        .is_none());
    let published = ice.snapshot_count_for(&ident).await?;
    let data = temp.path().join("one");
    std::fs::write(&data, unit("one", "a", "{}").ipc)?;
    let (retry, _) = ice
        .append_bulk_file_group("records", uuid, "producer", &[data], target, 2)
        .await?;
    assert_eq!((retry.rows, retry.appended_rows), (1, 0));
    let mut changed = vec![Ok(unit("two", "changed", "[]"))]
        .into_iter()
        .peekable();
    assert!(ice
        .append_bulk_stream_group("records", uuid, "producer", &mut changed, target, 2)
        .await
        .is_err());
    assert_eq!(ice.snapshot_count_for(&ident).await?, published);
    assert_eq!(stored(&ice).await?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn original_parquet_groups_preserve_nanos_and_bind_retries_to_original_bytes() -> Result<()> {
    use arrow_array::TimestampNanosecondArray;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::arrow::ArrowWriter;
    use siglake_storage::iceberg::bulk::ParquetSource;

    let root = tempfile::tempdir()?;
    let destination = root.path().join("warehouse");
    let path = root.path().join("events.parquet");
    let nanos = 1758585600180955029i64;
    let write_source = |changed: &str| -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "Timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                false,
            ),
            Field::new("Body", DataType::Utf8, false),
        ]));
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, schema.clone(), None)?;
        for (i, name) in [changed, "second"].into_iter().enumerate() {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(
                        TimestampNanosecondArray::from(vec![nanos + i as i64]).with_timezone("UTC"),
                    ),
                    Arc::new(StringArray::from(vec![name])),
                ],
            )?;
            writer.write(&batch)?;
            writer.flush()?;
        }
        writer.close()?;
        Ok(())
    };
    write_source("first")?;
    let ice = IcebergContext::open(&destination).await?.with_tuning(
        siglake_storage::iceberg::IcebergTuning {
            segmented_index_at_flush: Some(true),
            ..Default::default()
        },
    );
    let ident = ice.create_index(&config()).await?;
    let (uuid, _) = ice.describe_bulk_target("records").await?;
    let mut source = ParquetSource::open(&path, 0, None)?;
    let ack = ice
        .append_parquet_source_group("records", uuid, "src", &mut source, 1 << 20, 4)
        .await?
        .unwrap();
    assert_eq!((ack.units, ack.rows, ack.appended_rows), (2, 2, 2));
    assert!(ice
        .append_parquet_source_group("records", uuid, "src", &mut source, 1 << 20, 4)
        .await?
        .is_none());
    let snapshots = ice.snapshot_count_for(&ident).await?;
    drop(ice);
    let ice = IcebergContext::open(&destination).await?.with_tuning(
        siglake_storage::iceberg::IcebergTuning {
            segmented_index_at_flush: Some(true),
            ..Default::default()
        },
    );
    for ordinal in [1, 0] {
        let mut range = ParquetSource::open(&path, ordinal, Some(1))?;
        let ack = ice
            .append_parquet_source_group("records", uuid, "src", &mut range, 1 << 20, 1)
            .await?
            .unwrap();
        assert_eq!((ack.rows, ack.appended_rows), (1, 0));
    }
    let mut rows = Vec::new();
    fn files(d: &std::path::Path, out: &mut Vec<std::path::PathBuf>) -> std::io::Result<()> {
        for e in std::fs::read_dir(d)? {
            let path = e?.path();
            if path.is_dir() {
                files(&path, out)?;
            } else if path.extension().is_some_and(|x| x == "parquet") {
                out.push(path);
            }
        }
        Ok(())
    }
    let mut parquet = Vec::new();
    files(&destination, &mut parquet)?;
    for f in parquet {
        let src = std::fs::File::open(f)?;
        for batch in
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(src)?.build()?
        {
            let batch = batch?;
            let c = batch
                .column_by_name("attributes")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let t = batch
                .column_by_name("Timestamp")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((t.value(i), c.value(i).to_owned()));
            }
        }
    }
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (nanos / 1000, format!(r#"{{"Timestamp":{nanos}}}"#)),
            (nanos / 1000, format!(r#"{{"Timestamp":{}}}"#, nanos + 1))
        ]
    );
    // A transfer of just the second group must share the original physical receipt.
    use futures::TryStreamExt;
    use siglake_storage::iceberg::bulk::parquet_packet::{self, ParquetImport};
    let packet = parquet_packet::upload(
        &path,
        1,
        Some(1),
        ParquetImport {
            table_uuid: uuid,
            source: "src".to_owned(),
            target_file_mib: 1,
            files_per_commit: 1,
            exclude_source_fields: vec![],
        },
    )?;
    let encoded = packet
        .body
        .try_fold(Vec::new(), |mut bytes, chunk| async move {
            bytes.extend_from_slice(&chunk);
            Ok(bytes)
        })
        .await?;
    assert_eq!(
        (packet.groups, packet.rows, packet.length),
        (1, 1, encoded.len() as u64)
    );
    let (_, mut delivered) = parquet_packet::receive(encoded.as_slice(), root.path()).await?;
    let ack = ice
        .append_parquet_source_group("records", uuid, "src", &mut delivered, 1 << 20, 1)
        .await?
        .unwrap();
    assert_eq!((ack.units, ack.rows, ack.appended_rows), (1, 1, 0));
    assert!(
        parquet_packet::receive(&encoded[..encoded.len() - 1], root.path())
            .await
            .is_err()
    );
    let mut extra = encoded;
    extra.push(0);
    assert!(parquet_packet::receive(extra.as_slice(), root.path())
        .await
        .is_err());
    write_source("other")?;
    let mut mutated = ParquetSource::open(&path, 0, Some(1))?;
    let err = ice
        .append_parquet_source_group("records", uuid, "src", &mut mutated, 1 << 20, 1)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("different payload"));
    assert_eq!(ice.snapshot_count_for(&ident).await?, snapshots);
    assert!(ParquetSource::open(&path, usize::MAX, Some(2)).is_err());
    Ok(())
}

#[test]
fn small_parquet_row_groups_share_a_bounded_upload() -> Result<()> {
    use parquet::arrow::ArrowWriter;
    use siglake_storage::iceberg::bulk::parquet_packet;

    let root = tempfile::tempdir()?;
    let path = root.path().join("small-groups.parquet");
    let batch = RecordBatch::try_from_iter([(
        "Body",
        Arc::new(StringArray::from(vec!["test"])) as arrow_array::ArrayRef,
    )])?;
    let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, batch.schema(), None)?;
    for _ in 0..130 {
        writer.write(&batch)?;
        writer.flush()?;
    }
    writer.close()?;
    let requests = parquet_packet::requests(&path, 0, None)?;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0], 0..130);
    Ok(())
}
