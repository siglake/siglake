//! Convert a typed Parquet source batch to the current mapped table schema.
use super::validate_json_values;
use anyhow::{ensure, Context, Result};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::json::writer::{LineDelimited, WriterBuilder};
use arrow_array::builder::StringBuilder;
use arrow_array::{
    new_null_array, Array, ArrayRef, MapArray, RecordBatch, StringArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde::{Serialize, Serializer};
use siglake_core::index_config::{FieldType, IndexConfig, MappingMode};
use std::collections::{BTreeMap, HashSet};
use std::fmt::Write;
use std::hash::BuildHasher;
use std::ops::Range;
use std::sync::Arc;

pub(super) struct Projection {
    schema: SchemaRef,
    fields: Vec<Option<usize>>,
    json: Vec<bool>,
    extras: Vec<usize>,
    residual: Option<usize>,
    nanos: Option<usize>,
    time_name: String,
    mode: MappingMode,
}

impl Projection {
    pub fn new(config: &IndexConfig, input: &SchemaRef, excluded: &[String]) -> Result<Self> {
        let doc = &config.doc_mapping;
        let schema = config.to_arrow_schema();
        let mut seen = HashSet::new();
        ensure!(
            input.fields().iter().all(|f| seen.insert(f.name())),
            "duplicate Parquet column name"
        );
        let mut fields = Vec::new();
        for field in &doc.field_mappings {
            let idx = input.index_of(&field.name).ok();
            ensure!(
                idx.is_some() || !field.required,
                "missing required Parquet field {}",
                field.name
            );
            fields.push(idx);
        }
        for name in excluded {
            ensure!(
                schema.index_of(name).is_err(),
                "cannot exclude mapped field {name}"
            );
        }
        let residual = input.index_of("attributes").ok();
        let extras: Vec<_> = input
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(i, f)| {
                (!schema
                    .fields()
                    .iter()
                    .any(|target| target.name() == f.name())
                    && excluded.binary_search(f.name()).is_err())
                .then_some(i)
            })
            .collect();
        ensure!(
            doc.mode != MappingMode::Strict || extras.is_empty(),
            "unmapped columns in strict Parquet source"
        );
        let nanos = input.index_of(&doc.timestamp_field).ok().filter(|&i| {
            matches!(
                input.field(i).data_type(),
                DataType::Timestamp(TimeUnit::Nanosecond, _)
            )
        });
        let json = doc
            .field_mappings
            .iter()
            .map(|f| matches!(f.field_type, FieldType::Json))
            .collect();
        Ok(Self {
            schema,
            fields,
            json,
            extras,
            residual,
            nanos,
            time_name: doc.timestamp_field.clone(),
            mode: doc.mode.clone(),
        })
    }
    pub fn project(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for (i, source) in self.fields.iter().enumerate() {
            let field = self.schema.field(i);
            let a = if let Some(source) = source {
                let a = batch.column(*source);
                if self.json[i] {
                    json_column(a, field.name())?
                } else if a.data_type() == field.data_type() {
                    a.clone()
                } else {
                    cast_with_options(
                        a,
                        field.data_type(),
                        &CastOptions {
                            safe: false,
                            ..Default::default()
                        },
                    )
                    .with_context(|| format!("convert Parquet field {}", field.name()))?
                }
            } else {
                new_null_array(field.data_type(), batch.num_rows())
            };
            ensure!(
                field.is_nullable() || a.null_count() == 0,
                "required field {} contains nulls",
                field.name()
            );
            columns.push(a);
        }
        columns.push(self.residual(batch)?);
        // Internal nullable extension columns appear after residual attributes.
        for field in self.schema.fields().iter().skip(columns.len()) {
            ensure!(
                field.is_nullable(),
                "unexpected required extension field {}",
                field.name()
            );
            columns.push(new_null_array(field.data_type(), batch.num_rows()));
        }
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
    fn residual(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        let rows = batch.num_rows();
        if self.mode == MappingMode::Lenient {
            return Ok(new_null_array(&DataType::Utf8, rows));
        }
        let original = self
            .residual
            .map(|i| json_column(batch.column(i), "attributes"))
            .transpose()?;
        let nanos = self
            .nanos
            .map(|i| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .context("expected nanosecond source time")
            })
            .transpose()?;
        if self.extras.is_empty() && nanos.is_none() {
            return Ok(original.unwrap_or_else(|| new_null_array(&DataType::Utf8, rows)));
        }
        if self.extras.is_empty() && original.is_none() {
            let time = nanos.context("missing source timestamp")?;
            let prefix = format!("{{{}:", serde_json::to_string(&self.time_name)?);
            let mut out =
                StringBuilder::with_capacity(rows, rows.saturating_mul(prefix.len() + 22));
            for stamp in time.iter() {
                if let Some(stamp) = stamp {
                    out.write_str(&prefix)?;
                    write!(out, "{stamp}")?;
                    out.append_value("}");
                } else {
                    out.append_null();
                }
            }
            return Ok(Arc::new(out.finish()));
        }
        let extra_records = if self.extras.is_empty() {
            None
        } else {
            Some(json_rows(&batch.project(&self.extras)?)?)
        };
        let original = original
            .as_ref()
            .map(|a| {
                a.as_any()
                    .downcast_ref::<StringArray>()
                    .context("expected mapped residual")
            })
            .transpose()?;
        let mut out = StringBuilder::new();
        for row in 0..rows {
            let mut object = if let Some(a) = original.filter(|a| !a.is_null(row)) {
                serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(a.value(row))
                    .context("original residual must be an object to merge source columns")?
            } else {
                serde_json::Map::new()
            };
            if let Some(records) = &extra_records {
                for (k, v) in &records[row] {
                    ensure!(
                        object.insert(k.clone(), v.clone()).is_none(),
                        "residual field collision for {k}"
                    );
                }
            }
            if let Some(time) = nanos.filter(|a| !a.is_null(row)) {
                let value = serde_json::Value::from(time.value(row));
                if let Some(old) = object.insert(self.time_name.clone(), value.clone()) {
                    ensure!(old == value, "original event timestamp differs in residual");
                }
            }
            if object.is_empty() {
                out.append_null();
            } else {
                out.append_value(serde_json::to_string(&object)?);
            }
        }
        Ok(Arc::new(out.finish()))
    }
}

fn json_rows(batch: &RecordBatch) -> Result<Vec<serde_json::Map<String, serde_json::Value>>> {
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, LineDelimited>(Vec::new());
    writer.write(batch)?;
    writer.finish()?;
    let bytes = writer.into_inner();
    let values = serde_json::Deserializer::from_slice(&bytes)
        .into_iter()
        .collect::<std::result::Result<Vec<_>, _>>()?;
    ensure!(
        values.len() == batch.num_rows(),
        "source JSON row count differs"
    );
    Ok(values)
}

fn json_column(a: &ArrayRef, name: &str) -> Result<ArrayRef> {
    if let Some(s) = a.as_any().downcast_ref::<StringArray>() {
        validate_json_values(s, name)?;
        return Ok(a.clone());
    }
    if let Some(m) = a.as_any().downcast_ref::<MapArray>() {
        if m.keys().data_type() == &DataType::Utf8
            && m.values().data_type() == &DataType::Utf8
            && m.keys().null_count() == 0
            && m.values().null_count() == 0
        {
            return json_map(a);
        }
    }
    let field = Field::new("v", a.data_type().clone(), true);
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![a.clone()])?;
    let mut out = StringBuilder::new();
    for mut r in json_rows(&batch)? {
        let v = r.remove("v").context("source JSON is absent")?;
        if v.is_null() {
            out.append_null();
        } else {
            out.append_value(serde_json::to_string(&v)?);
        }
    }
    Ok(Arc::new(out.finish()))
}

struct MapRow<'a> {
    keys: &'a StringArray,
    values: &'a StringArray,
    entries: Range<usize>,
}

impl Serialize for MapRow<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let pairs = self
            .entries
            .clone()
            .map(|i| (self.keys.value(i), self.values.value(i)));
        let sorted = self
            .entries
            .clone()
            .map(|i| self.keys.value(i))
            .is_sorted_by(|a, b| a < b);
        if sorted {
            serializer.collect_map(pairs)
        } else {
            pairs.collect::<BTreeMap<_, _>>().serialize(serializer)
        }
    }
}

fn json_map(input: &ArrayRef) -> Result<ArrayRef> {
    let map = input
        .as_any()
        .downcast_ref::<MapArray>()
        .context("expected a map")?;
    let keys = map
        .keys()
        .as_any()
        .downcast_ref::<StringArray>()
        .context("expected string keys")?;
    let values = map
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .context("expected string values")?;
    ensure!(
        keys.null_count() == 0 && values.null_count() == 0,
        "null map entry"
    );
    // Values and keys each occupy a contiguous UTF-8 interval for one input row.
    fn bytes<'a>(column: &'a StringArray, range: &Range<usize>) -> &'a [u8] {
        let offsets = column.value_offsets();
        &column.value_data()[offsets[range.start] as usize..offsets[range.end] as usize]
    }

    let offsets = map.value_offsets();
    let entries = offsets[0] as usize..offsets[map.len()] as usize;
    let estimate = bytes(keys, &entries).len()
        + bytes(values, &entries).len()
        + 6 * entries.len()
        + 2 * map.len();
    let mut builder = StringBuilder::with_capacity(map.len(), estimate);
    let table = datafusion::common::HashMap::<u8, u8>::default();
    let hash = table.hasher();
    // Keep at most one MiB of serialized values per input batch. A fingerprint
    // selects a slot only. Every hit verifies the strings, including all entry boundaries.
    const SLOTS: usize = 256;
    const VALUE_LIMIT: usize = 4096;
    let mut cache: [Option<(Range<usize>, String)>; SLOTS] = std::array::from_fn(|_| None);
    for (row, pair) in offsets.windows(2).enumerate() {
        if map.is_null(row) {
            builder.append_null();
            continue;
        }
        let range = pair[0] as usize..pair[1] as usize;
        if range.is_empty() {
            builder.append_value("{}");
            continue;
        }
        let slot = (hash.hash_one((bytes(keys, &range), bytes(values, &range))) as usize) % SLOTS;
        if let Some((prev, json)) = &cache[slot] {
            if prev.len() == range.len()
                && prev.clone().zip(range.clone()).all(|(a, b)| {
                    keys.value(a) == keys.value(b) && values.value(a) == values.value(b)
                })
            {
                builder.append_value(json);
                continue;
            }
        }
        let json = serde_json::to_string(&MapRow {
            keys,
            values,
            entries: range.clone(),
        })?;
        builder.append_value(&json);
        if json.len() <= VALUE_LIMIT {
            cache[slot] = Some((range, json));
        }
    }
    Ok(Arc::new(builder.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, TimestampMicrosecondArray};
    fn cfg(mode: &str) -> IndexConfig {
        serde_json::from_value(serde_json::json!({
            "index_id":"events","doc_mapping":{"mode":mode,"timestamp_field":"ts","tag_fields":[],"default_search_fields":["body"],"field_mappings":[{"name":"ts","type":"datetime","required":true},{"name":"body","type":"text","required":false},{"name":"labels","type":"json","required":false}]}
        })).unwrap()
    }
    #[test]
    fn dynamic_preserves_unknown_values_and_exact_original_time() {
        let stamp =
            Arc::new(TimestampNanosecondArray::from(vec![15001, 17002]).with_timezone("UTC"))
                as ArrayRef;
        let source = RecordBatch::try_from_iter(vec![
            (
                "unmapped",
                Arc::new(Int64Array::from(vec![7, 9])) as ArrayRef,
            ),
            ("ts", stamp),
            (
                "labels",
                Arc::new(StringArray::from(vec![r#"{"b":1}"#, "null"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let strict = Projection::new(&cfg("strict"), &source.schema(), &[]);
        assert!(strict.is_err());
        assert!(
            Projection::new(&cfg("strict"), &source.schema(), &["unmapped".to_owned()]).is_ok()
        );
        assert!(Projection::new(&cfg("strict"), &source.schema(), &["ts".to_owned()]).is_err());
        let projection = Projection::new(&cfg("dynamic"), &source.schema(), &[]).unwrap();
        let mapped = projection.project(&source).unwrap();
        let times = mapped
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(times.values(), &[15, 17]);
        assert_eq!(mapped.column(1).null_count(), 2);
        let r = mapped
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(r.value(0)).unwrap(),
            serde_json::json!({"ts":15001,"unmapped":7})
        );
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(r.value(1)).unwrap(),
            serde_json::json!({"ts":17002,"unmapped":9})
        );
        let lenient = Projection::new(&cfg("lenient"), &source.schema(), &[])
            .unwrap()
            .project(&source)
            .unwrap();
        assert_eq!(lenient.column(3).null_count(), 2);
    }
    #[test]
    fn mapped_residual_is_validated_and_unmodified() {
        let ts =
            Arc::new(TimestampMicrosecondArray::from(vec![15]).with_timezone("+00:00")) as ArrayRef;
        let one = |value: &str| {
            RecordBatch::try_from_iter(vec![
                ("ts", ts.clone()),
                (
                    "attributes",
                    Arc::new(StringArray::from(vec![value])) as ArrayRef,
                ),
            ])
            .unwrap()
        };
        let first = one(r#"{ "already" : "mapped" }"#);
        let projection = Projection::new(&cfg("strict"), &first.schema(), &[]).unwrap();
        let mapped = projection.project(&first).unwrap();
        assert!(Arc::ptr_eq(mapped.column(3), first.column(1)));
        assert!(projection.project(&one("invalid")).is_err());
    }
}
