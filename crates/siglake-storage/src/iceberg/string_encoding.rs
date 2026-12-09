//! Choose string encodings from a bounded sample of the rows this writer will store.
use arrow_array::{Array, RecordBatch, StringArray};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, Encoding, ZstdLevel},
    file::properties::{WriterProperties, WriterVersion},
};
use siglake_core::index_config::{DocMapping, FieldType};

const TOTAL_BYTES: usize = 1024 * 1024;
const MAX_COLUMN_BYTES: usize = 128 * 1024;
const MAX_ROWS: usize = 4096;

pub(super) fn sample_plain_fields(mapping: &DocMapping, batch: &RecordBatch) -> Vec<String> {
    let schema = batch.schema();
    let columns: Vec<_> = mapping
        .field_mappings
        .iter()
        .filter_map(|field| {
            if !matches!(field.field_type, FieldType::Text { .. } | FieldType::Json) {
                return None;
            }
            let index = schema.index_of(&field.name).ok()?;
            let values = batch.column(index).as_any().downcast_ref::<StringArray>()?;
            Some((&field.name, index, values))
        })
        .collect();
    let budget = MAX_COLUMN_BYTES.min(TOTAL_BYTES / columns.len().max(1));
    columns
        .into_iter()
        .filter_map(|(name, index, values)| {
            let rows = bounded_rows(values, budget);
            if rows < 128 || values.slice(0, rows).null_count() > rows - 128 {
                return None;
            }
            let sample = batch.project(&[index]).ok()?.slice(0, rows);
            let dictionary = compressed_bytes(&sample, false)?;
            let plain = compressed_bytes(&sample, true)?;
            // Short dictionary headers dominate tiny samples. Keep the default
            // unless savings are material both in bytes and in proportion.
            (dictionary - plain >= 128 && plain * 100 <= dictionary * 95).then(|| name.clone())
        })
        .collect()
}

fn bounded_rows(values: &StringArray, budget: usize) -> usize {
    let offsets = values.value_offsets();
    let candidates = values.len().min(MAX_ROWS);
    // Include one length per row and account for the base offset of sliced arrays.
    offsets[1..=candidates]
        .iter()
        .enumerate()
        .take_while(|(idx, end)| (**end - offsets[0]) as usize + 4 * (idx + 1) <= budget)
        .count()
}

fn compressed_bytes(sample: &RecordBatch, plain: bool) -> Option<i64> {
    let mut props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).ok()?))
        .set_dictionary_enabled(!plain);
    if plain {
        props = props.set_encoding(Encoding::PLAIN);
    }
    let mut writer = ArrowWriter::try_new(Vec::new(), sample.schema(), Some(props.build())).ok()?;
    writer.write(sample).ok()?;
    let footer = writer.finish().ok()?;
    Some(footer.row_group(0).column(0).compressed_size())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use siglake_core::index_config::{FieldMapping, IndexConfig};
    use std::sync::Arc;

    #[test]
    fn encoding_depends_on_values_across_names_and_column_orders() {
        let repeated = StringArray::from_iter_values((0..4096).map(|i| ["us", "gb", "in"][i % 3]));
        let unique = StringArray::from_iter_values(
            (0..4096).map(|i| format!("event {i:08} in the same subsystem")),
        );
        for (name, other) in [("detail", "region"), ("Label", "Payload")] {
            let mut config = IndexConfig::builtin_events();
            config.doc_mapping.field_mappings = [other, name]
                .map(|n| FieldMapping {
                    name: n.into(),
                    field_type: FieldType::Text { tokenizer: None },
                    required: false,
                })
                .to_vec();
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new(name, DataType::Utf8, true),
                    Field::new(other, DataType::Utf8, true),
                ])),
                vec![Arc::new(unique.clone()), Arc::new(repeated.clone())],
            )
            .unwrap();
            assert_eq!(sample_plain_fields(&config.doc_mapping, &batch), [name]);
            assert!(sample_plain_fields(&config.doc_mapping, &batch.slice(0, 0)).is_empty());
        }
    }

    #[test]
    fn row_and_byte_caps_respect_sliced_strings_and_oversized_values() {
        let values = StringArray::from_iter_values(["abcdefgh", "x", "yyyyyy", "z"]);
        assert_eq!(bounded_rows(&values.slice(1, 3), 15), 2);
        assert_eq!(bounded_rows(&values, 10), 0);
        assert_eq!(bounded_rows(&values.slice(0, 0), 20), 0);
    }
}
