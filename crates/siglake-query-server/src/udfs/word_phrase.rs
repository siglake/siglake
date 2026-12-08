use super::{arg_as_str_array, query_scalar_string};
use arrow_array::BooleanArray;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use siglake_core::full_text;
use std::{any::Any, sync::Arc};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Mode {
    Phrase,
    All,
    Any,
    Prefix,
    Pattern,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct Words {
    mode: Mode,
    signature: Signature,
}

impl Words {
    pub(super) fn new(mode: Mode) -> Self {
        Self {
            mode,
            signature: Signature::exact(vec![DataType::Utf8; 2], Volatility::Immutable),
        }
    }
    pub(super) fn mode(&self) -> Mode {
        self.mode
    }
}

impl ScalarUDFImpl for Words {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        match self.mode {
            Mode::Phrase => "word_phrase",
            Mode::All => "word_terms",
            Mode::Any => "word_any",
            Mode::Prefix => "word_prefix",
            Mode::Pattern => "word_pattern",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ColumnarValue::Scalar(value) = &args.args[1] else {
            return Err(DataFusionError::Execution(format!(
                "{} requires literal words",
                self.name()
            )));
        };
        let raw = query_scalar_string(value, self.name())?;
        if matches!(self.mode, Mode::Pattern) {
            let pattern = full_text::WordPattern::new(&raw).ok_or_else(|| {
                DataFusionError::Execution(
                    "word_pattern accepts one wildcard word of up to 128 characters".into(),
                )
            })?;
            let cells = arg_as_str_array(&args.args[0], args.number_rows, self.name())?;
            let result = BooleanArray::from_iter(
                cells
                    .iter()
                    .map(|v| v.map(|text| pattern.matches_text(text))),
            );
            return Ok(ColumnarValue::Array(Arc::new(result)));
        }
        let phrase = full_text::Phrase::new(&raw).ok_or_else(|| {
            DataFusionError::Execution(format!("{} requires at least one word", self.name()))
        })?;
        let cells = arg_as_str_array(&args.args[0], args.number_rows, self.name())?;
        let result = BooleanArray::from_iter(cells.iter().map(|cell| {
            cell.map(|text| match self.mode {
                Mode::Phrase => phrase.matches(text),
                Mode::Any => phrase.matches_any(text, false),
                Mode::Prefix => phrase.matches_any(text, true),
                Mode::All => phrase.matches_all(text),
                Mode::Pattern => unreachable!(),
            })
        }));
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}
