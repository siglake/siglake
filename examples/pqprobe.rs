//! Probe which part of a Parquet file the reader rejects.
use std::fs::File;

use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ProjectionMask;

fn main() {
    let path = std::env::args().nth(1).expect("path");
    let file = File::open(&path).unwrap();
    let meta = match ArrowReaderMetadata::load(&file, ArrowReaderOptions::new()) {
        Ok(m) => m,
        Err(e) => {
            println!("metadata load failed: {e}");
            return;
        }
    };
    println!("metadata ok: {} row groups, schema {} fields", meta.metadata().num_row_groups(), meta.schema().fields().len());
    for (i, f) in meta.schema().fields().iter().enumerate() {
        let b = ParquetRecordBatchReaderBuilder::new_with_metadata(file.try_clone().unwrap(), meta.clone());
        let mask = ProjectionMask::roots(b.parquet_schema(), [i]);
        let res = b
            .with_row_groups(vec![0])
            .with_projection(mask)
            .with_batch_size(16000)
            .build()
            .map_err(|e| e.to_string())
            .and_then(|mut r| r.next().unwrap().map_err(|e| e.to_string()));
        match res {
            Ok(batch) => println!("  {:24} ok   {:?} rows={}", f.name(), batch.column(0).data_type(), batch.num_rows()),
            Err(e) => println!("  {:24} FAIL {e}", f.name()),
        }
    }
}
