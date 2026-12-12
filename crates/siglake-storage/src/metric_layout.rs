use anyhow::{Context, Result};
use iceberg::spec::{NullOrder, PartitionSpec, SortDirection, SortField, SortOrder, Transform};
use siglake_core::metric_samples::METRIC_SERIES_BUCKETS;
use siglake_core::TIMESTAMP_NS_COLUMN;

pub(crate) fn metric_partition_spec(schema: &iceberg::spec::SchemaRef) -> Result<PartitionSpec> {
    PartitionSpec::builder(schema.clone())
        .add_partition_field("timestamp", "day_ts", Transform::Day)
        .context("metric day partition field")?
        .add_partition_field(
            "series_key",
            "series_bucket",
            Transform::Bucket(METRIC_SERIES_BUCKETS),
        )
        .context("metric series bucket partition field")?
        .build()
        .context("metric partition spec")
}

pub(crate) fn metric_sort_order(schema: &iceberg::spec::Schema) -> Result<SortOrder> {
    let mut builder = SortOrder::builder();
    for name in ["series_key", "timestamp", TIMESTAMP_NS_COLUMN] {
        let source_id = schema
            .field_id_by_name(name)
            .ok_or_else(|| anyhow::anyhow!("missing metric sort column `{name}`"))?;
        builder.with_sort_field(
            SortField::builder()
                .source_id(source_id)
                .transform(Transform::Identity)
                .direction(SortDirection::Ascending)
                .null_order(NullOrder::Last)
                .build(),
        );
    }
    builder.build(schema).context("metric sort order")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, FixedSizeBinaryArray, Int64Array, RecordBatch};
    use bytes::Bytes;
    use iceberg::arrow::{arrow_schema_to_schema, RecordBatchPartitionSplitter};
    use iceberg::io::{FileIOBuilder, MemoryStorageFactory};
    use iceberg::spec::{FormatVersion, Literal, PrimitiveLiteral, TableMetadataBuilder};
    use iceberg::table::Table;
    use iceberg::{TableCreation, TableIdent};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::ArrowWriter;
    use siglake_core::metric_samples::{
        metric_exemplars_schema, metric_histograms_schema, metric_points_schema,
        MetricHistogramsBuilder, MetricPointsBuilder, ScalarSample,
    };
    use siglake_core::TIMESTAMP_NS_COLUMN;

    use super::*;
    use crate::iceberg::{minimum_format_version, sort_batch_to_table_order, table_sort_columns};

    fn iceberg_schema() -> iceberg::spec::Schema {
        arrow_schema_to_schema(metric_points_schema().as_ref()).unwrap()
    }

    fn metric_table() -> Table {
        let schema = iceberg_schema();
        let schema_ref = Arc::new(schema.clone());
        let partition_spec = metric_partition_spec(&schema_ref).unwrap();
        let sort_order = metric_sort_order(&schema).unwrap();
        let metadata = TableMetadataBuilder::from_table_creation(
            TableCreation::builder()
                .name("metric_points".to_string())
                .location("memory:///metric_points".to_string())
                .schema(schema)
                .format_version(FormatVersion::V2)
                .partition_spec(partition_spec.into_unbound())
                .sort_order(sort_order)
                .build(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        Table::builder()
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["siglake", "metric_points"]).unwrap())
            .file_io(FileIOBuilder::new(Arc::new(MemoryStorageFactory)).build())
            .runtime(iceberg::Runtime::try_current().unwrap())
            .build()
            .unwrap()
    }

    fn points_batch() -> RecordBatch {
        const DAY_NS: i64 = 86_400_000_000_000;
        let base = 1_700_000_000_000_000_000;
        let zero = [0_u8; 16];
        let sequence = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        let mut builder = MetricPointsBuilder::with_capacity(6);
        for (timestamp, key, value) in [
            (base + DAY_NS, &sequence, 6),
            (base, &zero, 3),
            (base + 1, &zero, 4),
            (base, &sequence, 2),
            (base + DAY_NS, &zero, 5),
            (base + DAY_NS + 1, &sequence, 7),
        ] {
            builder.append_point(
                timestamp,
                key,
                "requests",
                None,
                ScalarSample::Int(value),
                0,
            );
        }
        builder.finish()
    }

    #[test]
    fn metric_layout_schemas_convert_to_iceberg_v2() {
        for arrow in [
            metric_points_schema(),
            metric_histograms_schema(),
            metric_exemplars_schema(),
        ] {
            let schema = arrow_schema_to_schema(arrow.as_ref()).unwrap();
            assert_eq!(minimum_format_version(&schema), FormatVersion::V2);
        }
    }

    #[tokio::test]
    async fn metric_layout_metadata_pins_partition_and_sort_fields() {
        let table = metric_table();
        assert_eq!(table.metadata().format_version(), FormatVersion::V2);
        let schema = table.metadata().current_schema();
        let spec = table.metadata().default_partition_spec();
        assert_eq!(spec.fields().len(), 2);
        assert_eq!(spec.fields()[0].name, "day_ts");
        assert_eq!(spec.fields()[0].transform, Transform::Day);
        assert_eq!(
            schema.field_by_id(spec.fields()[0].source_id).unwrap().name,
            "timestamp"
        );
        assert_eq!(spec.fields()[1].name, "series_bucket");
        assert_eq!(
            spec.fields()[1].transform,
            Transform::Bucket(METRIC_SERIES_BUCKETS)
        );
        assert_eq!(
            schema.field_by_id(spec.fields()[1].source_id).unwrap().name,
            "series_key"
        );

        let order = table.metadata().default_sort_order();
        let names: Vec<&str> = order
            .fields
            .iter()
            .map(|field| schema.field_by_id(field.source_id).unwrap().name.as_str())
            .collect();
        assert_eq!(names, ["series_key", "timestamp", TIMESTAMP_NS_COLUMN]);
        for field in &order.fields {
            assert_eq!(field.transform, Transform::Identity);
            assert_eq!(field.direction, SortDirection::Ascending);
            assert_eq!(field.null_order, NullOrder::Last);
        }
        assert_eq!(
            table_sort_columns(&table, metric_points_schema().as_ref()),
            vec![(2, false, false), (0, false, false), (1, false, false)]
        );
    }

    #[tokio::test]
    async fn metric_layout_splits_by_day_and_literal_series_buckets() {
        let table = metric_table();
        let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(
            table.metadata().current_schema().clone(),
            table.metadata().default_partition_spec().clone(),
        )
        .unwrap();
        let parts = splitter.split(&points_batch()).unwrap();
        assert_eq!(parts.len(), 4);

        let mut buckets = std::collections::HashMap::new();
        for (key, batch) in parts {
            let series = batch
                .column_by_name("series_key")
                .unwrap()
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap()
                .value(0)
                .to_vec();
            let Some(Literal::Primitive(PrimitiveLiteral::Int(bucket))) = &key.data()[1] else {
                panic!("unexpected bucket literal: {:?}", key.data()[1]);
            };
            buckets.insert(series, *bucket);
        }
        assert_eq!(buckets.get(&vec![0_u8; 16]), Some(&0));
        assert_eq!(buckets.get(&(0_u8..16).collect::<Vec<_>>()), Some(&5));
    }

    #[tokio::test]
    async fn metric_layout_sorts_by_series_then_exact_time() {
        let table = metric_table();
        let sorted = sort_batch_to_table_order(&table, points_batch()).unwrap();
        let keys = sorted
            .column_by_name("series_key")
            .unwrap()
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        let timestamps = sorted
            .column_by_name(TIMESTAMP_NS_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 1..sorted.num_rows() {
            let previous = (keys.value(row - 1), timestamps.value(row - 1));
            let current = (keys.value(row), timestamps.value(row));
            assert!(previous <= current, "rows {previous:?} then {current:?}");
        }
    }

    #[test]
    fn metric_layout_histogram_batch_round_trips_parquet_with_foreign_columns_null() {
        let key = [4_u8; 16];
        let mut builder = MetricHistogramsBuilder::with_capacity(3);
        builder.append_explicit(
            100,
            &key,
            "latency",
            None,
            3,
            Some(35.0),
            Some(5.0),
            Some(30.0),
            &[10.0, 25.0],
            &[1, 2, 0],
            0,
        );
        builder.append_exponential(
            101,
            &key,
            "latency",
            Some(1),
            4,
            Some(8.0),
            None,
            None,
            3,
            0,
            0.0,
            -2,
            &[1, 1],
            1,
            &[2],
            0,
        );
        builder.append_summary(
            102,
            &key,
            "latency",
            None,
            2,
            Some(7.0),
            &[0.5, 0.99],
            &[3.0, 4.0],
            0,
        );
        let batch = builder.finish();

        for name in [
            "scale",
            "zero_count",
            "zero_threshold",
            "positive_offset",
            "positive_counts",
            "negative_offset",
            "negative_counts",
            "quantiles",
            "quantile_values",
        ] {
            assert!(batch.column_by_name(name).unwrap().is_null(0), "{name}");
        }
        for name in [
            "explicit_bounds",
            "bucket_counts",
            "quantiles",
            "quantile_values",
        ] {
            assert!(batch.column_by_name(name).unwrap().is_null(1), "{name}");
        }
        for name in [
            "min",
            "max",
            "explicit_bounds",
            "bucket_counts",
            "scale",
            "zero_count",
            "zero_threshold",
            "positive_offset",
            "positive_counts",
            "negative_offset",
            "negative_counts",
        ] {
            assert!(batch.column_by_name(name).unwrap().is_null(2), "{name}");
        }

        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        let read = reader.next().unwrap().unwrap();
        assert_eq!(read, batch);
        assert!(reader.next().is_none());
    }
}
