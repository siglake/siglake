use super::{arg_as_str_array, query_scalar_string};
use arrow_array::Int64Array;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use std::any::Any;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct WordPairDistance {
    signature: Signature,
}

impl WordPairDistance {
    pub(super) fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8; 3], Volatility::Immutable),
        }
    }
}

fn term(value: &ColumnarValue) -> Result<String> {
    let ColumnarValue::Scalar(value) = value else {
        return Err(DataFusionError::Execution(
            "word_pair_distance expects literal search terms".into(),
        ));
    };
    let term = query_scalar_string(value, "word_pair_distance")?;
    if term.is_empty() || !term.chars().all(char::is_alphanumeric) {
        return Err(DataFusionError::Execution(
            "word_pair_distance expects one alphanumeric word per search term".into(),
        ));
    }
    Ok(term.to_lowercase())
}

fn distance(text: &str, first: &str, second: &str) -> Option<i64> {
    let mut previous_first = None;
    let mut previous_second = None;
    let mut best = i64::MAX;
    for (i, word) in text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .enumerate()
    {
        let pos = i as i64;
        let (is_first, is_second) = if word.is_ascii() {
            (
                word.eq_ignore_ascii_case(first),
                word.eq_ignore_ascii_case(second),
            )
        } else {
            let folded = word.to_lowercase();
            (folded == first, folded == second)
        };
        if is_second {
            if let Some(left) = previous_first {
                best = best.min(pos - left - 1);
                if best == 0 {
                    return Some(0);
                }
            }
        }
        if is_first {
            if let Some(right) = previous_second {
                best = best.min(pos - right + 1);
            }
            previous_first = Some(pos);
        }
        if is_second {
            previous_second = Some(pos);
        }
    }
    (best != i64::MAX).then_some(best)
}

impl ScalarUDFImpl for WordPairDistance {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        "word_pair_distance"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let first = term(&args.args[1])?;
        let second = term(&args.args[2])?;
        let cells = arg_as_str_array(&args.args[0], args.number_rows, self.name())?;
        let result = Int64Array::from_iter(
            cells
                .iter()
                .map(|text| text.and_then(|text| distance(text, &first, &second))),
        );
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_order_transpositions_short_words_and_repeated_terms() {
        assert_eq!(distance("failed: order", "failed", "order"), Some(0));
        assert_eq!(distance("ORDER failed!", "failed", "order"), Some(2));
        assert_eq!(distance("failed a b order", "failed", "order"), Some(2));
        assert_eq!(distance("order x failed", "failed", "order"), Some(3));
        assert_eq!(
            distance("order failed misc failed order", "failed", "order"),
            Some(0)
        );
        assert_eq!(distance("failed", "failed", "failed"), None);
        assert_eq!(distance("failed.failed", "failed", "failed"), Some(0));
        assert_eq!(distance("Échec x reçu", "échec", "reçu"), Some(1));
        assert_eq!(
            distance(&("x ".repeat(100) + "failed order"), "failed", "order"),
            Some(0)
        );
    }

    #[tokio::test]
    async fn query_operator_retains_nulls_and_rejects_multiword_literals() {
        let ctx = datafusion::prelude::SessionContext::new();
        super::super::register_udfs(&ctx);
        let rows = ctx.sql("SELECT word_pair_distance(s,'failed','order') d FROM (VALUES ('failed a order'),('order failed'),('unmatched'),(NULL)) t(s)").await.unwrap().collect().await.unwrap();
        let column = rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(
            column.iter().collect::<Vec<_>>(),
            vec![Some(1), Some(2), None, None]
        );
        let invalid = ctx
            .sql("SELECT word_pair_distance('message','two words','word')")
            .await
            .unwrap();
        assert!(invalid.collect().await.is_err());
    }
}
