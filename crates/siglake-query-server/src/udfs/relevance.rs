//! Full-text relevance expressions for scored SQL projections and top-k queries.
use super::query_scalar_string;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{ArrayRef, Float64Array, Int64Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{create_udf, ColumnarValue, Volatility};
use datafusion::prelude::SessionContext;
use siglake_core::full_text::{fold, words};
use std::sync::Arc;

pub(super) fn register(ctx: &SessionContext) {
    use DataType::{Float64, Int64, Utf8};
    ctx.register_udf(create_udf(
        "text_frequency",
        vec![Utf8, Utf8],
        Int64,
        Volatility::Immutable,
        Arc::new(text_frequency),
    ));
    ctx.register_udf(create_udf(
        "text_token_count",
        vec![Utf8],
        Int64,
        Volatility::Immutable,
        Arc::new(text_token_count),
    ));
    ctx.register_udf(create_udf(
        "bm25_idf",
        vec![Int64, Int64],
        Float64,
        Volatility::Immutable,
        Arc::new(bm25_idf),
    ));
    ctx.register_udf(create_udf(
        "bm25_score",
        vec![Int64, Int64, Float64, Float64],
        Float64,
        Volatility::Immutable,
        Arc::new(bm25_score),
    ));
}

// This also preserves SQL scalar results during constant folding.
fn finish(args: &[ColumnarValue], result: ArrayRef) -> Result<ColumnarValue> {
    if args
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
    {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

/// Match contiguous words and count overlapping occurrences. The prefix table
/// lets each row be scored in a single pass, including repeated query terms.
struct Phrase {
    tokens: Vec<String>,
    prefix: Vec<usize>,
}

impl Phrase {
    fn new(literal: &str) -> Result<Self> {
        let tokens: Vec<_> = words(literal).map(|w| fold(w).into_owned()).collect();
        if tokens.is_empty() {
            return Err(DataFusionError::Execution(
                "text_frequency requires at least one query word".into(),
            ));
        }
        let mut prefix = vec![0; tokens.len()];
        let mut matched = 0;
        for i in 1..tokens.len() {
            while matched > 0 && tokens[i] != tokens[matched] {
                matched = prefix[matched - 1];
            }
            if tokens[i] == tokens[matched] {
                matched += 1;
            }
            prefix[i] = matched;
        }
        Ok(Self { tokens, prefix })
    }

    fn frequency(&self, text: &str) -> i64 {
        let mut count = 0;
        let mut matched = 0;
        for token in words(text) {
            let token = fold(token);
            while matched > 0 && token != self.tokens[matched] {
                matched = self.prefix[matched - 1];
            }
            if token == self.tokens[matched] {
                matched += 1;
            }
            if matched == self.tokens.len() {
                count += 1;
                matched = self.prefix[matched - 1];
            }
        }
        count
    }
}

fn text_frequency(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let ColumnarValue::Scalar(literal) = &args[1] else {
        return Err(DataFusionError::Execution(
            "text_frequency requires a literal search phrase".into(),
        ));
    };
    let phrase = Phrase::new(&query_scalar_string(literal, "text_frequency")?)?;
    let arrays = ColumnarValue::values_to_arrays(&args[..1])?;
    let values = arrays[0].as_string::<i32>();
    let scores = Int64Array::from_iter(values.iter().map(|v| v.map(|s| phrase.frequency(s))));
    finish(args, Arc::new(scores))
}

fn text_token_count(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let values = arrays[0].as_string::<i32>();
    let counts = Int64Array::from_iter(values.iter().map(|v| v.map(|s| words(s).count() as i64)));
    finish(args, Arc::new(counts))
}

fn bm25_idf(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let frequencies = arrays[0].as_primitive::<Int64Type>();
    let documents = arrays[1].as_primitive::<Int64Type>();
    let mut result = Float64Array::builder(frequencies.len());
    for (frequency, documents) in frequencies.iter().zip(documents.iter()) {
        match (frequency, documents) {
            (Some(df), Some(n)) if n >= df && df >= 0 => {
                let weight = if n == 0 {
                    0.0
                } else {
                    (((n - df) as f64 + 0.5) / (df as f64 + 0.5)).ln_1p()
                };
                result.append_value(weight);
            }
            (Some(_), Some(_)) => {
                return Err(DataFusionError::Execution(
                    "bm25_idf requires 0 <= document frequency <= corpus size".into(),
                ))
            }
            _ => result.append_null(),
        }
    }
    finish(args, Arc::new(result.finish()))
}

fn bm25_score(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let frequencies = arrays[0].as_primitive::<Int64Type>();
    let lengths = arrays[1].as_primitive::<Int64Type>();
    let averages = arrays[2].as_primitive::<Float64Type>();
    let weights = arrays[3].as_primitive::<Float64Type>();
    let mut result = Float64Array::builder(frequencies.len());
    for (((tf, dl), avg), weight) in frequencies
        .iter()
        .zip(lengths.iter())
        .zip(averages.iter())
        .zip(weights.iter())
    {
        match (tf, dl, avg, weight) {
            (Some(tf), Some(dl), Some(avg), Some(weight)) => {
                if tf < 0
                    || dl < 0
                    || !avg.is_finite()
                    || avg < 0.0
                    || !weight.is_finite()
                    || weight < 0.0
                    || (tf > 0 && avg == 0.0)
                {
                    return Err(DataFusionError::Execution(
                        "bm25_score received inconsistent corpus statistics".into(),
                    ));
                }
                const K1: f64 = 1.2;
                const B: f64 = 0.75;
                let score = if tf == 0 {
                    0.0
                } else {
                    weight * (K1 + 1.0) * tf as f64
                        / (tf as f64 + K1 * (1.0 - B + B * dl as f64 / avg))
                };
                result.append_value(score);
            }
            _ => result.append_null(),
        }
    }
    finish(args, Arc::new(result.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn contiguous_frequency_includes_overlap_and_all_word_positions() {
        assert_eq!(Phrase::new("a a").unwrap().frequency("a.a.a"), 2);
        assert_eq!(Phrase::new("A B A").unwrap().frequency("a b a b a"), 2);
        assert_eq!(Phrase::new("a b").unwrap().frequency("a:É b"), 0);
        assert_eq!(
            Phrase::new("K é")
                .unwrap()
                .frequency(&("z ".repeat(80) + "K É")),
            1
        );
        assert!(Phrase::new("...").is_err());
    }

    #[tokio::test]
    async fn scores_rows_and_literals_with_snapshot_statistics() {
        let ctx = SessionContext::new();
        register(&ctx);
        let sql = "WITH docs(s) AS (VALUES ('cat dog cat'), ('dog'), ('cat cat'), (CAST(NULL AS VARCHAR))), \
                   counts AS (SELECT text_frequency(s,'cat') f, text_token_count(s) dl FROM docs), \
                   corpus AS (SELECT count(*) n, count(*) FILTER (WHERE f>0) df, avg(coalesce(dl,0)) avgdl FROM counts) \
                   SELECT bm25_score(f,dl,avgdl,bm25_idf(df,n)) score FROM counts CROSS JOIN corpus ORDER BY score DESC NULLS LAST";
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let result: Vec<_> = batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Float64Type>().iter())
            .collect();
        let idf = 2f64.ln();
        assert!((result[0].unwrap() - idf * 4.4 / 3.5).abs() < 1e-9);
        assert!((result[1].unwrap() - idf * 4.4 / 4.1).abs() < 1e-9);
        assert_eq!(&result[2..], &[Some(0.0), None]);
        let bad = ctx.sql("SELECT bm25_idf(3,2)").await.unwrap();
        assert!(bad.collect().await.is_err());
    }
}
