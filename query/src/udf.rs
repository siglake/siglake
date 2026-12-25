//! The text search functions, as SQL sees them.
//!
//! A table scan answers them from the index where it can, and then these are
//! never called. They run for rows the index could not decide: a phrase, a
//! word shorter than the index keeps, or a table without an index.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, ListArray, StructArray};
use arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility};

use crate::text::{Text, ATTRIBUTE, FUNCTIONS};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TextFunction {
    name: &'static str,
    signature: Signature,
}

impl TextFunction {
    fn new(name: &'static str) -> Self {
        TextFunction { name, signature: Signature::any(2, Volatility::Immutable) }
    }
}

/// Every text search function, and the one that reads an attribute
/// whichever type it was sent as.
pub fn all() -> Vec<ScalarUDF> {
    FUNCTIONS.iter().map(|name| ScalarUDF::new_from_impl(TextFunction::new(name))).chain([attribute(), map_entries()]).collect()
}

/// `map_entries(map)`: the map's entries, a list of `{key, value}`.
/// DataFusion's (56.0.0) puts the list together of the map's own entries
/// and of fields it names itself, and a table's are not those: they carry
/// the numbers of their columns. It then ended the question with a fault.
/// Here the entries are given the fields that the answer is said to have.
fn map_entries() -> ScalarUDF {
    ScalarUDF::new_from_impl(MapEntries { inner: datafusion::functions_nested::map_entries::map_entries_udf() })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MapEntries {
    inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for MapEntries {
    fn name(&self) -> &str {
        "map_entries"
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [maps] = args.args.as_slice() else { return Err(DataFusionError::Plan("map_entries is of one map".to_string())) };
        let maps = maps.to_array(args.number_rows)?;
        let Some(maps) = maps.as_map_opt() else { return Err(DataFusionError::Plan("map_entries is of a map".to_string())) };
        let said = self.inner.return_type(&[maps.data_type().clone()])?;
        let DataType::List(entry) = &said else { return Err(DataFusionError::Internal(format!("the entries of a map are said to be {said}"))) };
        let DataType::Struct(fields) = entry.data_type() else { return Err(DataFusionError::Internal(format!("an entry of a map is said to be {}", entry.data_type()))) };
        let entries = StructArray::try_new(fields.clone(), maps.entries().columns().to_vec(), None)?;
        Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(entry.clone(), maps.offsets().clone(), Arc::new(entries), maps.nulls().cloned())?)))
    }

    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> {
        self.inner.documentation()
    }
}

/// `attribute(map, 'key')`: the value a row holds under `key` among the
/// attributes of `map`, as text, whichever type it was sent as. `map` is a
/// table's own column of attributes (`span_attributes`,
/// `resource_attributes`, and so on); a value sent as a string is read from
/// it, and one sent as a whole number, a decimal or a boolean from the map
/// of its type beside it ([`siglake::batch::TYPED_ENDINGS`]) and written as
/// text: `500`, `0.25`, `true`. A row that holds the key under several
/// types gives the string, then the whole number, the decimal, the
/// boolean. Null where the row holds no such key.
///
/// The function is given the map alone, and [`AttributeMaps`] gives it the
/// three beside it where the question reads the table.
pub fn attribute() -> ScalarUDF {
    ScalarUDF::new_from_impl(AttributeFunction { signature: Signature::one_of(vec![TypeSignature::Any(2), TypeSignature::Any(5)], Volatility::Immutable) })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct AttributeFunction {
    signature: Signature,
}

/// For each row of `map`, the entry that holds its value under `key`: the
/// first with a value. `None` for every row of an array that is no map of
/// string keys, which is what stands for a column a table's files lack.
fn entries_under(map: &ArrayRef, key: &str) -> Vec<Option<usize>> {
    let rows = map.len();
    let Some(map) = map.as_map_opt() else { return vec![None; rows] };
    if map.values().is_empty() {
        return vec![None; rows];
    }
    // A table's keys are strings as these are; those of a map a question
    // makes itself may be strings of another kind.
    let cast;
    let keys = match map.keys().as_string_opt::<i32>() {
        Some(keys) => keys,
        None => match arrow::compute::cast(map.keys(), &DataType::Utf8) {
            Ok(keys) => {
                cast = keys;
                cast.as_string::<i32>()
            }
            Err(_) => return vec![None; rows],
        },
    };
    let (offsets, values, key) = (map.value_offsets(), map.values(), key.as_bytes());
    (0..rows)
        .map(|row| {
            if map.is_null(row) {
                return None;
            }
            (offsets[row] as usize..offsets[row + 1] as usize).find(|&entry| keys.value(entry).as_bytes() == key && values.is_valid(entry))
        })
        .collect()
}

impl ScalarUDFImpl for AttributeFunction {
    fn name(&self) -> &str {
        ATTRIBUTE
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    /// Given the four maps as the table has them and the key as it was
    /// written, it is a look into the maps like `map['key']` and is the
    /// scan's to work out: the scan then hands on the value and not the
    /// maps, and knows that it reads them by that key alone
    /// ([`crate::short`]).
    fn placement(&self, args: &[datafusion::logical_expr::ExpressionPlacement]) -> datafusion::logical_expr::ExpressionPlacement {
        use datafusion::logical_expr::ExpressionPlacement::{Column, KeepInPlace, Literal, MoveTowardsLeafNodes};
        match args.split_last() {
            Some((Literal, maps)) if maps.len() == 4 && maps.iter().all(|map| *map == Column) => MoveTowardsLeafNodes,
            _ => KeepInPlace,
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let Some((key, maps)) = args.args.split_last() else { return Err(DataFusionError::Plan(format!("{ATTRIBUTE}: a map of attributes and a key"))) };
        let key = match key {
            ColumnarValue::Scalar(key) => literal_string(key),
            ColumnarValue::Array(_) => None,
        }
        .ok_or_else(|| DataFusionError::Plan(format!("{ATTRIBUTE}: the key must be a string literal")))?;
        // The map alone: the three beside it were not in reach where the
        // function was written, and half an answer is none.
        let [strings, ints, doubles, bools] = maps else {
            return Err(DataFusionError::Plan(format!(
                "{ATTRIBUTE}: its first argument is to be a table's own column of attributes, where the table is read: in the WHERE, SELECT or GROUP BY of the query that names the table"
            )));
        };
        let arrays = [strings, ints, doubles, bools].map(|map| map.to_array(rows));
        let [strings, ints, doubles, bools] = arrays;
        let (strings, ints, doubles, bools) = (strings?, ints?, doubles?, bools?);
        let found = [&strings, &ints, &doubles, &bools].map(|map| entries_under(map, key));
        // The values of each map, as the type its name says: a table's are.
        let values = |map: &ArrayRef, of: &DataType| map.as_map_opt().and_then(|map| arrow::compute::cast(map.values(), of).ok());
        let texts = values(&strings, &DataType::Utf8).map(|values| values.as_string::<i32>().clone());
        let numbers = values(&ints, &DataType::Int64).map(|values| values.as_primitive::<arrow::datatypes::Int64Type>().clone());
        let decimals = values(&doubles, &DataType::Float64).map(|values| values.as_primitive::<arrow::datatypes::Float64Type>().clone());
        let truths = values(&bools, &DataType::Boolean).map(|values| values.as_boolean().clone());
        let mut out = arrow::array::StringBuilder::with_capacity(rows, rows * 8);
        for row in 0..rows {
            match (found[0][row].zip(texts.as_ref()), found[1][row].zip(numbers.as_ref()), found[2][row].zip(decimals.as_ref()), found[3][row].zip(truths.as_ref())) {
                (Some((entry, texts)), ..) => out.append_value(texts.value(entry)),
                (None, Some((entry, numbers)), ..) => out.append_value(siglake::index::int_text(numbers.value(entry))),
                (None, None, Some((entry, decimals)), _) => out.append_value(siglake::index::double_text(decimals.value(entry))),
                (None, None, None, Some((entry, truths))) => out.append_value(siglake::index::bool_text(truths.value(entry))),
                (None, None, None, None) => out.append_null(),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}

/// Gives [`attribute`] the maps of typed values that stand beside the map
/// it was written with, where the question reads a table that has them:
/// `attribute(span_attributes, 'k')` becomes the function of the four maps
/// and the key.
#[derive(Debug)]
pub struct AttributeMaps;

impl datafusion::logical_expr::expr_rewriter::FunctionRewrite for AttributeMaps {
    fn name(&self) -> &str {
        "attribute_maps"
    }

    fn rewrite(&self, expr: datafusion::logical_expr::Expr, schema: &datafusion::common::DFSchema, _config: &datafusion::config::ConfigOptions) -> Result<datafusion::common::tree_node::Transformed<datafusion::logical_expr::Expr>> {
        use datafusion::common::tree_node::Transformed;
        use datafusion::logical_expr::Expr;
        let Expr::ScalarFunction(call) = &expr else { return Ok(Transformed::no(expr)) };
        let (ATTRIBUTE, [Expr::Column(map), key]) = (call.func.name(), call.args.as_slice()) else { return Ok(Transformed::no(expr)) };
        let beside: Vec<Expr> = siglake::batch::typed_names(&map.name)
            .into_iter()
            .map(|name| datafusion::common::Column::new(map.relation.clone(), name))
            .filter(|column| schema.has_column(column))
            .map(Expr::Column)
            .collect();
        if beside.len() != 3 {
            return Ok(Transformed::no(expr));
        }
        let args: Vec<Expr> = [Expr::Column(map.clone())].into_iter().chain(beside).chain([key.clone()]).collect();
        Ok(Transformed::yes(Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(call.func.clone(), args))))
    }
}

/// The string a literal argument holds.
pub fn literal_string(value: &ScalarValue) -> Option<&str> {
    match value {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => Some(s),
        _ => None,
    }
}

fn matches(text: &Text, rows: &ArrayRef) -> Result<BooleanArray> {
    fn each<'a>(text: &Text, rows: impl Iterator<Item = Option<&'a str>>) -> BooleanArray {
        // A row without text matches nothing.
        rows.map(|row| Some(row.is_some_and(|row| text.matches(row.as_bytes())))).collect()
    }
    match rows.data_type() {
        DataType::Utf8 => Ok(each(text, rows.as_string::<i32>().iter())),
        DataType::LargeUtf8 => Ok(each(text, rows.as_string::<i64>().iter())),
        DataType::Utf8View => Ok(each(text, rows.as_string_view().iter())),
        other => Err(DataFusionError::Plan(format!("text search needs a string column, got {other}"))),
    }
}

impl ScalarUDFImpl for TextFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ColumnarValue::Scalar(argument) = &args.args[1] else {
            return Err(DataFusionError::Plan(format!("{}: the second argument must be a string literal", self.name)));
        };
        let argument = literal_string(argument).ok_or_else(|| DataFusionError::Plan(format!("{}: the second argument must be a string literal", self.name)))?;
        let text = Text::parse(self.name, argument)?;
        match &args.args[0] {
            ColumnarValue::Array(rows) => Ok(ColumnarValue::Array(Arc::new(matches(&text, rows)?))),
            ColumnarValue::Scalar(row) => {
                let hit = literal_string(row).is_some_and(|row| text.matches(row.as_bytes()));
                Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(hit))))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    /// Rows a question makes itself, with the four maps a table of spans
    /// keeps a span's attributes in.
    const SPANS: &str = "WITH spans AS (\
        SELECT 1 AS i, map(['http.method', 'n'], ['GET', '7']) AS span_attributes, map(['http.status'], [500]) AS span_attributes_int, \
               map(['ratio'], [0.25]) AS span_attributes_double, map(['ok'], [true]) AS span_attributes_bool \
        UNION ALL \
        SELECT 2, map(['http.status'], ['200']), map(['n', 'http.status'], [7, 204]), map(['whole'], [2.0]), map(['ok'], [false]))";

    async fn asked(sql: &str) -> anyhow::Result<String> {
        let engine = crate::Engine::with_catalog(&[], &crate::Options::default(), None)?;
        engine.run(&format!("{SPANS} {sql}")).await?.to_json()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_attribute_is_read_whichever_type_it_was_sent_as() {
        // A string as it is, a number and a boolean as text; a key held
        // under two types gives the string; and a key no map holds, null.
        let rows = asked(
            "SELECT i, attribute(span_attributes, 'http.status') AS status, attribute(span_attributes, 'n') AS n, attribute(span_attributes, 'ratio') AS ratio, \
             attribute(span_attributes, 'whole') AS whole, attribute(span_attributes, 'ok') AS ok, attribute(span_attributes, 'none') AS none FROM spans ORDER BY i",
        )
        .await
        .unwrap();
        let rows: serde_json::Value = serde_json::from_str(&rows).unwrap();
        let rows = rows.as_array().or_else(|| rows["rows"].as_array()).expect("rows").clone();
        assert_eq!(rows.len(), 2, "{rows:?}");
        let of = |row: usize, name: &str| rows[row][name].clone();
        assert_eq!((of(0, "status"), of(0, "n"), of(0, "ratio"), of(0, "whole"), of(0, "ok"), of(0, "none")), ("500".into(), "7".into(), "0.25".into(), serde_json::Value::Null, "true".into(), serde_json::Value::Null));
        assert_eq!((of(1, "status"), of(1, "n"), of(1, "ratio"), of(1, "whole"), of(1, "ok"), of(1, "none")), ("200".into(), "7".into(), serde_json::Value::Null, "2.0".into(), "false".into(), serde_json::Value::Null));

        // Where it filters and where it groups.
        let counted = |sql: &'static str| async move { asked(sql).await.unwrap() };
        assert!(counted("SELECT count(*) AS n FROM spans WHERE attribute(span_attributes, 'http.status') = '500'").await.contains(r#""n":1"#));
        assert!(counted("SELECT count(*) AS n FROM spans WHERE attribute(span_attributes, 'n') = '7'").await.contains(r#""n":2"#));
        assert!(counted("SELECT count(*) AS n FROM spans WHERE attribute(span_attributes, 'http.status') IN ('200', '500') AND attribute(span_attributes, 'ok') = 'false'").await.contains(r#""n":1"#));
        let grouped = counted("SELECT attribute(span_attributes, 'n') AS n, count(*) AS spans FROM spans GROUP BY 1").await;
        assert!(grouped.contains(r#""spans":2"#), "{grouped}");
        // As a number: the text cast, or the map of the type itself.
        assert!(counted("SELECT sum(CAST(attribute(span_attributes, 'http.status') AS BIGINT)) AS n FROM spans").await.contains(r#""n":700"#));
        assert!(counted("SELECT sum(span_attributes_int['http.status']) AS n FROM spans").await.contains(r#""n":704"#));

        // Given a map that is not a table's own column where the table is
        // read, it says so and gives no half of an answer.
        let said = format!("{:#}", asked("SELECT attribute(m, 'n') FROM (SELECT span_attributes AS m FROM spans)").await.unwrap_err());
        assert!(said.contains("a table's own column of attributes"), "{said}");
        let said = format!("{:#}", asked("SELECT attribute(span_attributes, i) FROM spans").await.unwrap_err());
        assert!(said.contains("string literal"), "{said}");
    }

    /// The digests of `abc`, as each algorithm's own description has them.
    const OF_ABC: [(&str, &str); 8] = [
        ("md5", "900150983cd24fb0d6963f7d28e17f72"),
        ("sha224", "23097d223405d8228642a477bda255b32aadbce4bda0b3f7e36c9da7"),
        ("sha256", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
        ("sha384", "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed8086072ba1e7cc2358baeca134c825a7"),
        ("sha512", "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f"),
        ("blake2s", "508c5e8c327c14e2e1a72ba34eeb452f37458b209ed63a294d999b4c86675982"),
        ("blake2b", "ba80a53f981c4d0d6a2797b69f12f6e94c212f14685ac4b74b12bb6fdbffa2d17d87c5392aab792dc252d5de4533cc9518d38aa8dbf1925ab92386edd4009923"),
        ("blake3", "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"),
    ];

    /// The first row of what `sql` asks of no table.
    async fn row(sql: &str) -> Result<serde_json::Value, String> {
        let engine = crate::Engine::with_catalog(&[], &crate::Options::default(), None).unwrap();
        let answer = engine.run(sql).await.map_err(|why| format!("{why:#}"))?;
        Ok(serde_json::from_str::<serde_json::Value>(&answer.to_json().unwrap()).unwrap()["rows"][0].clone())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn digests_are_what_their_algorithms_say() {
        for (name, abc) in OF_ABC {
            // As a constant and as a column, of text and of the bytes it is.
            let by_name = format!("digest(a, '{name}')");
            let own = if name.starts_with("blake") { by_name.clone() } else { format!("{name}(a)") };
            let of = |from: &str| format!("select {own} as own, {by_name} as by_name, {} as empty from {from}", own.replace("(a", "(''"));
            for from in ["(select 'abc' as a)", "(select arrow_cast(column1, 'Utf8View') as a from (values ('abc'), (null)))", "(select arrow_cast(column1, 'Dictionary(Int32, Utf8)') as a from (values ('abc'), (null)))", "(select decode(column1, 'hex') as a from (values ('616263'), (null)))"] {
                let row = row(&of(from)).await.unwrap_or_else(|why| panic!("{name} of {from}: {why}"));
                assert_eq!((row["own"].as_str(), row["by_name"].as_str()), (Some(abc), Some(abc)), "{name} of {from}");
                assert!(row["empty"].as_str().is_some_and(|empty| empty.len() == abc.len() && empty != abc), "{name}: {row}");
            }
            assert_eq!(row(&format!("select {own} is null as none from (values (null), ('abc')) t(a)")).await.unwrap()["none"], true, "{name}");
        }
        // The one that is text, and the others as text.
        assert_eq!(row("select arrow_typeof(md5('abc')) as md5, arrow_typeof(sha256('abc')) as sha, encode(sha224('abc'), 'hex') as hex").await.unwrap(), serde_json::json!({"md5": "Utf8View", "sha": "Binary", "hex": OF_ABC[1].1}));
        for (wrong, why) in [("digest('abc', 'md4')", "no built-in digest algorithm named 'md4'"), ("md5(map(['a'], ['b']))", "md5"), ("sha256()", "sha256")] {
            let said = row(&format!("select {wrong}")).await.unwrap_err();
            assert!(said.contains(why), "{wrong}: {said}");
        }
    }

    /// A digest is short, and what it is of may not be: a text too long to be
    /// made is refused under one in the words it is refused in by itself.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_digest_of_a_text_too_long_to_be_made_is_refused_as_the_text_is() {
        for made in ["repeat('x', 2147483648)", "repeat('x', 2147483648 + value)", "rpad('x', 2147483648 + value, 'y')"] {
            let alone = row(&format!("select {made} as made from range(0, 1)")).await.unwrap_err();
            for (name, _) in OF_ABC {
                let said = row(&format!("select digest({made}, '{name}') as made from range(0, 1)")).await.unwrap_err();
                assert_eq!(said, alone, "{name} of {made}");
            }
        }
    }

    /// A question may call what the reader's manifest names, a function of
    /// each family.
    #[tokio::test(flavor = "multi_thread")]
    async fn every_family_of_functions_is_there() {
        let sql = "select ln(1.0) as math, encode('a', 'hex') as encoding, md5('') is null as crypto, date_part('year', timestamp '2026-12-24T00:00:00Z') as datetime, \
                   regexp_like('ab', '^a') as regex, btrim(' a ') as string, character_length('é') as unicode, array_length([1, 2]) as nested";
        assert_eq!(row(sql).await.unwrap(), serde_json::json!({"math": 0.0, "encoding": "61", "crypto": false, "datetime": 2026, "regex": true, "string": "a", "unicode": 1, "nested": 2}));
    }
}
