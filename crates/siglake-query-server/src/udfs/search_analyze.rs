//! Inspect a bounded literal with an explicitly selected legacy analyzer.

use super::*;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::ReturnFieldArgs;
use siglake_bloom::text_analysis::{AnalysisInputTooLarge, MAX_ANALYSIS_INPUT_BYTES};
use siglake_bloom::MAX_TOKENS_PER_ROW;

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SearchAnalyzeUdf {
    signature: Signature,
}

impl SearchAnalyzeUdf {
    pub(super) fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Utf8, DataType::Utf8],
                Volatility::Immutable,
            ),
        }
    }
}

fn literal<'a>(value: Option<&'a ScalarValue>, label: &str) -> DfResult<&'a str> {
    match value {
        Some(ScalarValue::Utf8(Some(text)))
        | Some(ScalarValue::LargeUtf8(Some(text)))
        | Some(ScalarValue::Utf8View(Some(text))) => Ok(text),
        _ => Err(DataFusionError::Plan(format!(
            "search_analyze: {label} must be a non-null constant string"
        ))),
    }
}

fn arguments<'a>(
    text: Option<&'a ScalarValue>,
    name: Option<&ScalarValue>,
) -> DfResult<(&'a str, Tokenizer)> {
    let text = literal(text, "text")?;
    if text.len() > MAX_ANALYSIS_INPUT_BYTES {
        return Err(DataFusionError::Plan(format!(
            "search_analyze: {AnalysisInputTooLarge}"
        )));
    }
    let name = literal(name, "analyzer")?;
    // Bound the name before parse() copies it; errors never echo user text.
    let analyzer = (name.len() <= 32)
        .then(|| Tokenizer::parse(name))
        .flatten()
        .ok_or_else(|| {
            DataFusionError::Plan(
                "search_analyze: analyzer must be default, raw, or stem (at most 32 bytes)".into(),
            )
        })?;
    Ok((text, analyzer))
}

impl ScalarUDFImpl for SearchAnalyzeUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        "search_analyze"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<Arc<Field>> {
        // Refuse invalid samples while planning, before SQL HTTP routes start
        // execution/streaming. A late execution error would be reported as 500.
        arguments(args.scalar_arguments[0], args.scalar_arguments[1])?;
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalars: Vec<_> = args
            .args
            .iter()
            .map(|arg| match arg {
                ColumnarValue::Scalar(value) => Some(value),
                ColumnarValue::Array(_) => None,
            })
            .collect();
        let (text, analyzer) = arguments(scalars[0], scalars[1])?;
        let analysis = analyzer
            .analyze(text)
            .map_err(|error| DataFusionError::Execution(format!("search_analyze: {error}")))?;
        let token_limit = (analyzer != Tokenizer::Raw).then_some(MAX_TOKENS_PER_ROW);
        let output = serde_json::json!({
            "analyzer": analyzer.name(),
            "tokens": analysis.tokens,
            "truncated": analysis.truncated,
            "token_limit": token_limit,
        });
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            output.to_string(),
        ))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn analyze_sql(text: &str, analyzer: &str) -> DfResult<serde_json::Value> {
        let ctx = SessionContext::new();
        register_udfs(&ctx);
        let sql = format!(
            "SELECT search_analyze('{}', '{}')",
            text.replace('\'', "''"),
            analyzer.replace('\'', "''")
        );
        let batches = ctx.sql(&sql).await?.collect().await?;
        let column = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        Ok(serde_json::from_str(column.value(0)).unwrap())
    }

    #[tokio::test]
    async fn search_analyze_executes_through_sql_with_exact_tokens() {
        assert_eq!(
            analyze_sql("ERROR terror err-or a ab abc", "DEFAULT")
                .await
                .unwrap(),
            serde_json::json!({
                "analyzer":"default", "tokens":["error","terror","err","abc"], "truncated":false, "token_limit":64,
            })
        );
        assert_eq!(
            analyze_sql("MiXeD CAFÉ a.b", "raw").await.unwrap(),
            serde_json::json!({
                "analyzer":"raw", "tokens":["mixed cafÉ a.b"], "truncated":false, "token_limit":null,
            })
        );
        assert_eq!(
            analyze_sql("running boxes gas", "stem").await.unwrap()["tokens"],
            serde_json::json!(["runn", "box", "gas"])
        );
        assert_eq!(
            analyze_sql("a ab 中文", "default").await.unwrap()["tokens"],
            serde_json::json!([])
        );
        assert_eq!(
            analyze_sql("", "raw").await.unwrap()["tokens"],
            serde_json::json!([""])
        );
        assert_eq!(
            analyze_sql("a'b\\c", "raw").await.unwrap()["tokens"],
            serde_json::json!(["a'b\\c"])
        );
    }

    #[tokio::test]
    async fn search_analyze_exposes_legacy_truncation_without_changing_matching() {
        let text = format!("{} needle", vec!["token"; 64].join(" "));
        let result = analyze_sql(&text, "default").await.unwrap();
        assert_eq!(result["truncated"], true);
        assert_eq!(result["tokens"].as_array().unwrap().len(), 64);
        let ctx = SessionContext::new();
        register_udfs(&ctx);
        let batches = ctx
            .sql(&format!("SELECT match_terms('{text}', 'needle')"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let matches = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .unwrap();
        assert!(!matches.value(0));
    }

    #[tokio::test]
    async fn search_analyze_refuses_unknown_names_null_and_oversized_input() {
        for (text, name, expected) in [
            ("secret-canary".into(), "unknown".into(), "analyzer must be"),
            ("secret-canary".into(), "a".repeat(33), "at most 32 bytes"),
            ("x".repeat(16 * 1024 + 1), "raw".into(), "16384 UTF-8 bytes"),
        ] {
            let error = analyze_sql(&text, &name).await.unwrap_err().to_string();
            assert!(error.contains(expected), "{error}");
            assert!(!error.contains("secret-canary"));
        }
        let ctx = SessionContext::new();
        register_udfs(&ctx);
        for sql in [
            "SELECT search_analyze(NULL, 'default')",
            "SELECT search_analyze('text', NULL)",
        ] {
            let error = match ctx.sql(sql).await {
                Ok(frame) => frame.collect().await.unwrap_err(),
                Err(error) => error,
            };
            assert!(
                error.to_string().contains("non-null constant string"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn search_analyze_refuses_bulk_column_analysis() {
        let ctx = SessionContext::new();
        register_udfs(&ctx);
        for sql in [
            "SELECT search_analyze(value, 'default') FROM (VALUES ('one'), ('two')) AS t(value)",
            "SELECT search_analyze('text', value) FROM (VALUES ('raw'), ('stem')) AS t(value)",
        ] {
            let error = match ctx.sql(sql).await {
                Ok(frame) => frame.collect().await.unwrap_err(),
                Err(error) => error,
            };
            assert!(error.to_string().contains("constant string"), "{error}");
        }
    }
}
