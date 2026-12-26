//! Values sent apart from the SQL that asks with them.
//!
//! ```text
//! {"query": "select body from acme.logs where service_name = $1 limit $2", "values": ["cart", 20]}
//! ```
//!
//! A question made from what a person typed is made of two things: SQL that a
//! program wrote, and values that it did not. Written into the SQL, each value
//! has to be quoted, and one that is not quoted well is SQL of its own. Sent
//! beside it, a value is never read as SQL: the text is parsed with its places
//! empty (`$1`, as the engine writes them), and each value is then put into the
//! statement where its place stands, as the literal it is ([`put`]). What a
//! value holds, a quote, a comment, a semicolon, is by then the inside of one
//! leaf of a tree that is made.
//!
//! It is put there before anything is counted of the statement or planned of
//! it. So a question whose values are sent apart is, to all that comes after,
//! the question with its values written out: the bounds of
//! [`crate::chains`] and [`crate::written`] count the value and not its place,
//! the indexes are asked by it, and a function that takes a literal has one.
//! Which tables a question names is read of its text, where no value is: a
//! value names no table.

use std::ops::ControlFlow;

use datafusion::error::{DataFusionError, Result};
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Expr, Function, GroupByExpr, GroupByWithModifier, Interval, NamedWindowDefinition, NamedWindowExpr, OrderByExpr, Select, Statement as Sql, UnaryOperator, Value as Literal, ValueWithSpan, VisitMut, VisitorMut, WindowFrameBound, WindowSpec, WindowType};
use datafusion::sql::sqlparser::dialect::Dialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

/// A value as it was sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Text(String),
    /// As it is written, a negative one with its minus.
    Number(String),
    Boolean(bool),
    Null,
}

/// What a request is told whose values are not read.
const SENT: &str = r#""values" must be a list of texts, numbers, true, false and null, in the order the question names them ($1 is the first)"#;

impl Value {
    /// The values a request says, or why they are not read.
    pub fn sent(said: serde_json::Value) -> std::result::Result<Vec<Value>, String> {
        use serde_json::Value as Said;
        let Said::Array(said) = said else { return Err(SENT.into()) };
        let one = |(at, said): (usize, Said)| match said {
            Said::String(text) => Ok(Value::Text(text)),
            Said::Number(number) => Ok(Value::Number(number.to_string())),
            Said::Bool(is) => Ok(Value::Boolean(is)),
            Said::Null => Ok(Value::Null),
            Said::Array(_) => Err(format!("value {} is a list, and each of its values is to be sent and named by itself: a in ($1, $2, $3). {SENT}", at + 1)),
            Said::Object(_) => Err(format!("value {} is an object. {SENT}", at + 1)),
        };
        said.into_iter().enumerate().map(one).collect()
    }

    /// Of a request's `body` that is not read as JSON, which `why` says:
    /// which of its values it is that is not, where the reading ended among
    /// them. A number no double holds, `NaN` and half a letter are written
    /// where a value is, and none of them is one. Of a body that ends too
    /// soon it is not a value's fault.
    pub fn unread(body: &[u8], why: &serde_json::Error) -> Option<String> {
        if why.is_eof() {
            return None;
        }
        // Lines are counted from one, and a line's bytes to the one the
        // reading ended at, or had last read.
        let line = match why.line().checked_sub(2) {
            Some(before) => body.iter().enumerate().filter(|(_, byte)| **byte == b'\n').nth(before)?.0 + 1,
            None => 0,
        };
        let read = body.get(..(line + why.column()).saturating_sub(1).min(body.len()))?;
        let (mut depth, mut text_from, mut escaped) = (0usize, None, false);
        // The last text of the body itself, whether it is the key of what is
        // read now, and which of the list's values that is.
        let (mut key, mut of_values, mut nth) = (&b""[..], false, None);
        for (at, byte) in read.iter().enumerate() {
            match (text_from, byte) {
                (Some(_), _) if escaped => escaped = false,
                (Some(_), b'\\') => escaped = true,
                (Some(from), b'"') => {
                    text_from = None;
                    if depth == 1 {
                        key = &read[from..at];
                    }
                }
                (Some(_), _) => {}
                (None, b'"') => text_from = Some(at + 1),
                (None, b':') if depth == 1 => of_values = key == b"values",
                (None, b',') if depth == 1 => of_values = false,
                (None, b',') if depth == 2 => nth = nth.map(|nth: usize| nth + 1),
                (None, b'[' | b'{') => {
                    if depth == 1 && of_values && *byte == b'[' {
                        nth = Some(1);
                    }
                    depth += 1;
                }
                (None, b']' | b'}') => {
                    depth = depth.saturating_sub(1);
                    if depth <= 1 {
                        nth = None;
                    }
                }
                _ => {}
            }
        }
        nth.map(|nth| format!("value {nth} is not read as one: {why}. {SENT}"))
    }

    /// It as a request says it: [`Value::sent`] of that is this one.
    pub(crate) fn said(&self) -> serde_json::Value {
        use serde_json::Value as Said;
        match self {
            Value::Text(text) => Said::String(text.clone()),
            // It is a number of JSON as it came, and is written as it was.
            Value::Number(number) => serde_json::from_str(number).unwrap_or(Said::Null),
            Value::Boolean(is) => Said::Bool(*is),
            Value::Null => Said::Null,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Value::Text(_) => "a text",
            Value::Number(number) if number.bytes().all(|byte| byte.is_ascii_digit() || byte == b'-') => "a whole number",
            Value::Number(_) => "a decimal number",
            Value::Boolean(_) => "a boolean",
            Value::Null => "null",
        }
    }

    /// How long it is where it is written in SQL.
    fn long(&self) -> usize {
        match self {
            Value::Text(text) => text.len() + 2 + text.bytes().filter(|byte| *byte == b'\'').count(),
            Value::Number(number) => number.len(),
            Value::Boolean(false) => 5,
            Value::Boolean(true) | Value::Null => 4,
        }
    }

    /// The literal it is. A negative number is none: to SQL it is a minus
    /// before a number.
    fn literal(&self) -> Option<Literal> {
        Some(match self {
            Value::Text(text) => Literal::SingleQuotedString(text.clone()),
            Value::Number(number) if number.starts_with('-') => return None,
            Value::Number(number) => Literal::Number(number.clone(), false),
            Value::Boolean(is) => Literal::Boolean(*is),
            Value::Null => Literal::Null,
        })
    }

    fn expr(&self) -> Expr {
        let value = |literal: Literal| Expr::Value(literal.with_empty_span());
        match (self, self.literal()) {
            (Value::Number(number), None) => Expr::UnaryOp { op: UnaryOperator::Minus, expr: Box::new(value(Literal::Number(number[1..].to_string(), false))) },
            (_, literal) => value(literal.unwrap_or(Literal::Null)),
        }
    }
}

/// A question as it was sent: its SQL, and the values it names in it.
#[derive(Debug, Clone, Copy)]
pub struct Words<'a> {
    pub text: &'a str,
    pub values: &'a [Value],
}

/// A question with no values.
impl<'a, T: AsRef<str> + ?Sized> From<&'a T> for Words<'a> {
    fn from(text: &'a T) -> Self {
        Words { text: text.as_ref(), values: &[] }
    }
}

impl Words<'_> {
    /// How long the question is with each value written wherever it is named:
    /// one that is sent once and named a thousand times is a thousand times as
    /// long there. `$1` within quotes is counted too, though it is text.
    pub fn long(&self) -> usize {
        if self.values.is_empty() {
            return self.text.len();
        }
        let named = self.text.split('$').skip(1).filter_map(|after| {
            let digits = after.bytes().take_while(u8::is_ascii_digit).count();
            let value = after[..digits].parse::<usize>().ok().and_then(|nth| self.values.get(nth.wrapping_sub(1)))?;
            Some((value.long(), 1 + digits))
        });
        named.fold(self.text.len(), |long, (value, name)| long.saturating_add(value) - name)
    }

    /// `why` a question was refused, with what its values are where it has
    /// any: the engine says what it was given and not that it was a value.
    pub fn said_of(&self, why: String) -> String {
        const SAID: usize = 12;
        if self.values.is_empty() {
            return why;
        }
        let kinds: Vec<String> = self.values.iter().take(SAID).enumerate().map(|(at, value)| format!("${} is {}", at + 1, value.kind())).collect();
        let more = if self.values.len() > SAID { format!(", and {} more", self.values.len() - SAID) } else { String::new() };
        format!("{why} (of the values sent with the question, {}{more})", kinds.join(", "))
    }
}

fn wrong(why: String) -> DataFusionError {
    DataFusionError::Plan(why)
}

fn values_sent(count: usize) -> String {
    match count {
        0 => "no value was sent with it (`values`)".into(),
        1 => "1 value was sent with it".into(),
        more => format!("{more} values were sent with it"),
    }
}

/// Put the values of `words` into `statement`, which was read of its text by
/// `dialect`, each wherever it is named. Refused where a value is named that
/// was not sent, where one was sent that is not named, and where one is named
/// that a value cannot stand.
pub fn put(statement: &mut Statement, words: Words<'_>, dialect: &dyn Dialect) -> Result<()> {
    // No question without values pays for more than this look.
    if words.values.is_empty() && !words.text.contains('$') {
        return Ok(());
    }
    let mut within = statement;
    let within: &mut Sql = loop {
        within = match within {
            Statement::Statement(statement) => break statement,
            Statement::Explain(explain) => &mut explain.statement,
            _ => return Ok(()),
        }
    };
    let mut put = Put { values: words.values, times: vec![0; words.values.len()] };
    if let ControlFlow::Break(why) = within.visit(&mut put) {
        return Err(why);
    }
    // A name of a value that the parser took for something else: `t.$1` is a
    // column to it, of the name `$1`.
    let mut times = vec![0; words.values.len()];
    for token in Tokenizer::new(dialect, words.text).tokenize().unwrap_or_default() {
        if let Token::Placeholder(name) = token {
            let nth = put.nth(&name)?;
            times[nth] += 1;
            if times[nth] > put.times[nth] {
                return Err(wrong(format!("{name} stands where the SQL has no place for a value: a value is compared, reckoned with or given to a function, and is no name of a table, of a column or of a type")));
            }
        }
    }
    match put.times.iter().position(|times| *times == 0) {
        Some(nth) => Err(wrong(format!("the question does not name value {0}: {1}, and ${0} is not in it (within quotes it is text)", nth + 1, values_sent(words.values.len())))),
        None => Ok(()),
    }
}

struct Put<'a> {
    values: &'a [Value],
    /// How often each was put into the statement.
    times: Vec<usize>,
}

/// Whether `expr` is a value's place and nothing more, in brackets or not.
fn bare(mut expr: &Expr) -> Option<&str> {
    loop {
        match expr {
            Expr::Nested(within) | Expr::UnaryOp { expr: within, .. } => expr = within,
            Expr::Value(ValueWithSpan { value: Literal::Placeholder(name), .. }) => return Some(name),
            _ => return None,
        }
    }
}

/// `window (order by timestamp range between '5 minutes' preceding ...)`: a
/// text in quotes that says how far a window reaches is an interval to the
/// parser, which looks at the quotes to know. So is a text sent for one.
fn intervals(spec: &mut WindowSpec, values: &[Value]) {
    let Some(frame) = &mut spec.window_frame else { return };
    for bound in std::iter::once(&mut frame.start_bound).chain(&mut frame.end_bound) {
        let (WindowFrameBound::Preceding(Some(by)) | WindowFrameBound::Following(Some(by))) = bound else { continue };
        let Expr::Value(ValueWithSpan { value: Literal::Placeholder(name), .. }) = by.as_ref() else { continue };
        let sent = name.strip_prefix('$').and_then(|nth| values.get(nth.parse::<usize>().ok()?.checked_sub(1)?));
        if matches!(sent, Some(Value::Text(_))) {
            let value = by.clone();
            **by = Expr::Interval(Interval { value, leading_field: None, leading_precision: None, last_field: None, fractional_seconds_precision: None });
        }
    }
}

impl Put<'_> {
    /// Which of the values `name` is, from nought.
    fn nth(&self, name: &str) -> Result<usize> {
        let digits = name.strip_prefix('$').filter(|digits| !digits.starts_with('0') && !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()));
        let Some(digits) = digits else { return Err(wrong(format!("a value is named by which of the values it is, $1 the first of them, and not {name:?}"))) };
        let nth = digits.parse::<usize>().ok().filter(|nth| *nth <= self.values.len());
        nth.map(|nth| nth - 1).ok_or_else(|| wrong(format!("the question names {name}, and {}", values_sent(self.values.len()))))
    }

    fn take(&mut self, name: &str) -> Result<&Value> {
        let nth = self.nth(name)?;
        self.times[nth] += 1;
        Ok(&self.values[nth])
    }
}

/// What a question is grouped by, whichever of the ways to say several
/// groupings at once it is within.
fn grouped_by(expr: &Expr) -> ControlFlow<DataFusionError> {
    match expr {
        Expr::GroupingSets(sets) | Expr::Cube(sets) | Expr::Rollup(sets) => sets.iter().flatten().try_for_each(grouped_by),
        Expr::Tuple(several) => several.iter().try_for_each(grouped_by),
        expr => no_column(expr, "a `group by`"),
    }
}

/// `2` alone in an `order by` or a `group by` is the second column that is
/// selected. A value is no column.
fn no_column(expr: &Expr, what: &str) -> ControlFlow<DataFusionError> {
    match bare(expr) {
        Some(name) => ControlFlow::Break(wrong(format!("{name} stands alone in {what}, where a number is the place of a column: a value says no column. Write the column's name or its place in the question"))),
        None => ControlFlow::Continue(()),
    }
}

impl VisitorMut for Put<'_> {
    type Break = DataFusionError;

    fn pre_visit_order_by_expr(&mut self, by: &mut OrderByExpr) -> ControlFlow<DataFusionError> {
        no_column(&by.expr, "an `order by`")
    }

    fn pre_visit_group_by(&mut self, by: &mut GroupByExpr) -> ControlFlow<DataFusionError> {
        let (by, with) = match by {
            GroupByExpr::Expressions(by, with) => (by.as_slice(), with),
            GroupByExpr::All(with) => (&[][..], with),
        };
        let sets = with.iter().filter_map(|with| if let GroupByWithModifier::GroupingSets(sets) = with { Some(sets) } else { None });
        by.iter().chain(sets).try_for_each(grouped_by)
    }

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<DataFusionError> {
        for NamedWindowDefinition(_, window) in &mut select.named_window {
            if let NamedWindowExpr::WindowSpec(spec) = window {
                intervals(spec, self.values);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<DataFusionError> {
        if let Expr::Function(Function { over: Some(WindowType::WindowSpec(spec)), .. }) = expr {
            intervals(spec, self.values);
        }
        if let Expr::Value(ValueWithSpan { value: Literal::Placeholder(name), .. }) = expr {
            match self.take(name) {
                Ok(value) => *expr = value.expr(),
                Err(why) => return ControlFlow::Break(why),
            }
        }
        ControlFlow::Continue(())
    }

    // Where the parser keeps a literal by itself and no expression, as in
    // `timestamp $1`.
    fn pre_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<DataFusionError> {
        if let Literal::Placeholder(name) = &value.value {
            let literal = match self.take(name) {
                Ok(sent) => sent.literal().ok_or_else(|| wrong(format!("{name} is a negative number, and stands where none may"))),
                Err(why) => Err(why),
            };
            match literal {
                Ok(literal) => value.value = literal,
                Err(why) => return ControlFlow::Break(why),
            }
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{chains, Engine, Options, Unanswered, Within};
    use datafusion::prelude::SessionContext;

    fn text(text: &str) -> Value {
        Value::Text(text.into())
    }

    fn number(number: &str) -> Value {
        Value::Number(number.into())
    }

    /// `sql` as it is read, its values put into it.
    fn read(sql: &str, values: &[Value]) -> std::result::Result<Statement, String> {
        let state = SessionContext::new().state();
        let mut statement = chains::read(&state, sql).map_err(|why| why.to_string())?;
        put(&mut statement, Words { text: sql, values }, chains::dialect_of(&state).as_ref()).map_err(|why| why.to_string())?;
        Ok(statement)
    }

    fn engine(seconds: f64) -> Engine {
        Engine::with_catalog(&[], &Options { max_planning_seconds: seconds, ..Options::default() }, None).unwrap()
    }

    /// `asks` on threads with the stack the reader's have.
    fn on_threads(asks: impl std::future::Future<Output = ()> + Send + 'static) {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(4).thread_stack_size(chains::STACK_BYTES).enable_all().build().unwrap();
        runtime.block_on(async { tokio::spawn(asks).await.unwrap() });
    }

    /// The reply's rows, or its words with their kind.
    async fn asked(engine: &Engine, sql: &str, values: &[Value]) -> std::result::Result<serde_json::Value, String> {
        let answer = engine.run_known(Words { text: sql, values }, Within::default(), &|_| ()).await;
        match answer {
            Ok(answer) => Ok(serde_json::from_str::<serde_json::Value>(&answer.to_json().unwrap()).unwrap()["rows"].clone()),
            Err(Unanswered::Question(why)) => Err(format!("question: {why:#}")),
            Err(why) => Err(format!("another kind: {why}")),
        }
    }

    /// Texts that would end a text, begin a comment or a statement, or name a
    /// value, if any of them were ever read as SQL.
    const SHARP: [&str; 18] = [
        "", "'", "''", "' or 1 = 1 --", "'; drop table logs; --", "/* ", "*/ union all select 1 /*", "\\", "\\' or true --", "\0", "a\0'b", "$1", "$2", "$$ $$", "$q$ '", "\"", "\n--\n", "E'\\x27' || U&'\\0027'",
    ];

    /// The statement with its values put into it is the very tree that is read
    /// of the text with the values written out.
    #[test]
    fn a_value_sent_apart_is_the_literal_it_would_be() {
        for (apart, values, written) in [
            ("select $1", vec![text("cart")], "select 'cart'"),
            ("select $2, $1, $2", vec![number("1"), number("-2.5")], "select -2.5, 1, -2.5"),
            ("select - $1, + $1, 5 - $1", vec![number("7")], "select - 7, + 7, 5 - 7"),
            ("select a from t where b = $1 and c in ($2, $3) and d is not distinct from $4", vec![Value::Boolean(true), number("1"), number("2"), Value::Null], "select a from t where b = true and c in (1, 2) and d is not distinct from null"),
            ("select a from t order by a limit $1 offset $2", vec![number("10"), number("20")], "select a from t order by a limit 10 offset 20"),
            ("select a from t where a like $1 escape $2", vec![text("50!%"), text("!")], "select a from t where a like '50!%' escape '!'"),
            ("select timestamp $1, date $2, interval $3, interval $4 hour", vec![text("2026-01-01T00:00:00Z"), text("2026-01-01"), text("1 day"), number("-2")], "select timestamp '2026-01-01T00:00:00Z', date '2026-01-01', interval '1 day', interval -2 hour"),
            ("explain select $1", vec![number("1")], "explain select 1"),
            ("describe select $1", vec![number("1")], "describe select 1"),
            ("with w as (select $1 as a) select a, (select max(a) from w where a > $2) from w group by a having a > $2", vec![number("1"), number("0")], "with w as (select 1 as a) select a, (select max(a) from w where a > 0) from w group by a having a > 0"),
            ("select m[$1], word_terms(body, $2), case when a = $3 then $4 else $5 end, cast($5 as bigint), $1::varchar from t", vec![text("k"), text("failed order"), number("1"), text("x"), Value::Null], "select m['k'], word_terms(body, 'failed order'), case when a = 1 then 'x' else null end, cast(null as bigint), 'k'::varchar from t"),
            ("select sum(a) over (partition by b order by c rows between $1 preceding and current row) from t", vec![number("3")], "select sum(a) over (partition by b order by c rows between 3 preceding and current row) from t"),
            // How far a window reaches: to the parser a text in quotes is an interval there, and nowhere else.
            ("select sum(a) over (order by c range between $1 preceding and $2 following) from t", vec![text("5 minutes"), text("1 hour")], "select sum(a) over (order by c range between '5 minutes' preceding and '1 hour' following) from t"),
            ("select sum(a) over (order by c range $1 preceding) from t", vec![text("5")], "select sum(a) over (order by c range '5' preceding) from t"),
            ("select sum(a) over w from t window w as (order by c range between $1 preceding and current row), v as (w)", vec![text("1 day")], "select sum(a) over w from t window w as (order by c range between '1 day' preceding and current row), v as (w)"),
            ("select sum(a) over (order by c range between interval $1 preceding and ($2) following) from t", vec![text("1 day"), text("2")], "select sum(a) over (order by c range between interval '1 day' preceding and ('2') following) from t"),
            ("select sum(a) over (order by c range between $1 preceding and $2 following) from t", vec![Value::Null, number("-5")], "select sum(a) over (order by c range between null preceding and -5 following) from t"),
            // Within quotes and in a comment it is text, and no place.
            ("select '$2', $1 -- $3\n", vec![number("1")], "select '$2', 1"),
        ] {
            assert_eq!(read(apart, &values), read(written, &[]), "{apart}");
        }
        for sharp in SHARP {
            let written = format!("select a from t where b = '{}' and c = 2", sharp.replace('\'', "''"));
            assert_eq!(read("select a from t where b = $1 and c = $2", &[text(sharp), number("2")]), read(&written, &[]), "{sharp:?}");
        }
    }

    /// Texts put together at random of what is sharp in SQL come back as they
    /// were sent, and as long.
    #[tokio::test(flavor = "multi_thread")]
    async fn no_text_that_is_sent_is_read_as_sql() {
        let engine = engine(10.0);
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |most: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % most as u64) as usize
        };
        for _ in 0..500 {
            let sent: Vec<String> = (0..4).map(|_| (0..next(6)).map(|_| SHARP[next(SHARP.len())]).collect()).collect();
            let values: Vec<Value> = sent.iter().map(|sent| text(sent)).collect();
            let rows = asked(&engine, "select $1 as a, $2 || $1 as b, octet_length($3) as c, count(*) as n from range(0, 7) where $4 = $4", &values).await.unwrap();
            assert_eq!(rows, serde_json::json!([{"a": sent[0], "b": format!("{}{}", sent[1], sent[0]), "c": sent[2].len(), "n": 7}]), "{sent:?}");
        }
        // And one of a megabyte, whatever is in it.
        let long = SHARP.concat().repeat((1 << 20) / SHARP.concat().len() + 1);
        assert!(long.len() >= 1 << 20, "{}", long.len());
        let rows = asked(&engine, "select octet_length($1) as n, $1 = $2 as same, character_length($2) as letters", &[text(&long), text(&long)]).await.unwrap();
        assert_eq!(rows, serde_json::json!([{"n": long.len(), "same": true, "letters": long.chars().count()}]));
    }

    /// A value of each kind is the value it is in SQL.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_value_has_the_type_its_literal_has() {
        let engine = engine(10.0);
        let of = |json: &str| Value::sent(serde_json::from_str(json).unwrap()).unwrap();
        let kinds = asked(&engine, "select arrow_typeof($1) as a, arrow_typeof($2) as b, arrow_typeof($3) as c, arrow_typeof($4) as d, arrow_typeof($5) as e, arrow_typeof($6) as f, arrow_typeof($7) as g, arrow_typeof($8) as h", &of(r#"["x", 1, 1.5, true, null, 18446744073709551615, -9223372036854775808, 18446744073709551616]"#)).await.unwrap();
        assert_eq!(kinds, serde_json::json!([{"a": "Utf8", "b": "Int64", "c": "Float64", "d": "Boolean", "e": "Null", "f": "UInt64", "g": "Int64", "h": "Float64"}]));
        let rows = asked(&engine, "select $1 as least, $2 as less, $3 as tenth, $4 as large, $5 as small, $6 as most, - $2 as more, 1 - $2 as two", &of("[-9223372036854775808, -1, 0.1, 1e300, -2.5e-7, 18446744073709551615]")).await.unwrap();
        assert_eq!(rows, serde_json::json!([{"least": i64::MIN, "less": -1, "tenth": 0.1, "large": 1e300, "small": -2.5e-7, "most": u64::MAX, "more": 1, "two": 2}]));
        // A time is sent as text, and is one where it is compared with one, or is made one.
        let times = asked(&engine, "select count(*) as n, max(timestamp $3) as last from (select timestamp '2026-12-24T07:00:00Z' + arrow_cast(value * 60, 'Duration(Second)') as at from range(0, 60)) where at >= $1 and at < cast($2 as timestamp) + interval $4", &of(r#"["2026-12-24T07:10:00Z", "2026-12-24T07:19:00Z", "2026-12-24T07:19:00.5Z", "1 minute"]"#)).await.unwrap();
        assert_eq!(times, serde_json::json!([{"n": 10, "last": "2026-12-24T07:19:00.500"}]));
        for (said, why) in [(r#""x""#, "must be a list"), (r#"[1, [1, 2]]"#, "value 2 is a list"), (r#"[{"a": 1}]"#, "value 1 is an object"), (r#"{"$1": 1}"#, "must be a list")] {
            assert!(Value::sent(serde_json::from_str(said).unwrap()).unwrap_err().contains(why), "{said}");
        }
    }

    /// One too few, one too many, one named where none can stand, and one that
    /// cannot be what it is asked to be: each is refused, and says which.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_value_that_does_not_fit_is_refused_by_its_name() {
        let engine = engine(10.0);
        for (sql, values, why) in [
            ("select $1", vec![], "the question names $1, and no value was sent with it"),
            ("select $1, $3", vec![number("1"), number("2")], "the question names $3, and 2 values were sent with it"),
            ("select $1", vec![number("1"), number("2")], "does not name value 2: 2 values were sent with it, and $2 is not in it"),
            ("select 1", vec![number("1")], "does not name value 1: 1 value was sent"),
            ("select '$1'", vec![number("1")], "does not name value 1"),
            ("select $1, $3", vec![number("1"), number("2"), number("3")], "does not name value 2"),
            ("select $0", vec![number("1")], "not \"$0\""),
            ("select $01", vec![number("1")], "not \"$01\""),
            ("select $name", vec![number("1")], "not \"$name\""),
            ("select ?", vec![number("1")], "not \"?\""),
            ("select :1", vec![number("1")], "named by which"),
            ("select $99999999999999999999999", vec![number("1")], "1 value was sent"),
            ("select r.$1 from range(0, 1) r", vec![text("value")], "$1 stands where the SQL has no place for a value"),
            ("select value from range(0, 3) order by $1", vec![number("1")], "$1 stands alone in an `order by`"),
            ("select value from range(0, 3) order by value, ($1) desc", vec![number("1")], "$1 stands alone in an `order by`"),
            ("select value from range(0, 3) group by $1", vec![number("1")], "$1 stands alone in a `group by`"),
            ("select value from range(0, 3) group by + ($1)", vec![number("1")], "$1 stands alone in a `group by`"),
            ("select count(*) from range(0, 3) group by rollup ($1)", vec![number("1")], "$1 stands alone in a `group by`"),
            ("select count(*) from range(0, 3) group by cube (value, $1)", vec![number("1")], "$1 stands alone in a `group by`"),
            ("select count(*) from range(0, 3) group by grouping sets ((), (value), (value, ($1)))", vec![number("1")], "$1 stands alone in a `group by`"),
            ("select count(*) from range(0, 3) group by (value, $1)", vec![number("1")], "$1 stands alone in a `group by`"),
            ("select row_number() over (order by $1) from range(0, 3)", vec![number("1")], "$1 stands alone in an `order by`"),
            ("select sum(value) over (order by value range between $1 preceding and current row) from range(0, 3)", vec![text("a while")], "$1 is a text"),
            ("select value from range(0, 3) limit $1", vec![text("a")], "$1 is a text"),
            ("select value from range(0, 3) limit $1", vec![number("1.5")], "$1 is a decimal number"),
            ("select value from range(0, 3) limit $1", vec![number("-1")], "$1 is a whole number"),
            ("select value from range(0, 3) where value > $1", vec![text("a")], "$1 is a text"),
            ("select value from range(0, 3) where value and $1", vec![Value::Boolean(true)], "$1 is a boolean"),
            ("select timestamp $1", vec![number("5")], "$1 is a whole number"),
            ("select timestamp $1", vec![number("-5")], "$1 is a negative number"),
            ("select timestamp $1", vec![text("yesterday")], "$1 is a text"),
            ("select interval $1", vec![text("a while")], "$1 is a text"),
            ("select abs($1), $2", vec![text("a"), Value::Null], "$1 is a text, $2 is null"),
        ] {
            let said = asked(&engine, sql, &values).await.unwrap_err();
            assert!(said.starts_with("question: ") && said.contains(why), "{sql}: {said}");
            let planned = engine.explained(Words { text: sql, values: &values }, None).await.unwrap_err();
            assert!(matches!(planned, Unanswered::Question(_)), "{sql}: {planned}");
        }
        // Places the SQL itself has none for, whatever is sent.
        for sql in ["select value from $1", "select value as $1 from range(0, 3)", "select cast(value as $1) from range(0, 3)", "select value from range(0, 3) r($1)", "select value from range(0, 3) order by value $1", "$1"] {
            let said = asked(&engine, sql, &[text("value")]).await.unwrap_err();
            assert!(said.starts_with("question: "), "{sql}: {said}");
        }
        // What a statement makes or sets is refused with values as without.
        for sql in ["set datafusion.execution.batch_size = $1", "copy (select $1) to 'x.csv'", "prepare p as select $1", "execute p($1)", "insert into t values ($1)", "show $1"] {
            let said = asked(&engine, sql, &[number("1")]).await.unwrap_err();
            assert!(said.starts_with("question: "), "{sql}: {said}");
        }
    }

    /// Each value written into the text where it is named.
    fn written(sql: &str, values: &[Value]) -> String {
        let mut written = sql.to_string();
        for (at, value) in values.iter().enumerate().rev() {
            let literal = match value {
                Value::Text(text) => format!("'{}'", text.replace('\'', "''")),
                Value::Number(number) => number.clone(),
                Value::Boolean(is) => is.to_string(),
                Value::Null => "null".into(),
            };
            written = written.replace(&format!("${}", at + 1), &literal);
        }
        written
    }

    /// `n` `with`s over `range(0, 9)`, each `step` of the one before, `last` of the last.
    fn withs(n: usize, step: &str, last: &str) -> String {
        let steps: String = (1..n).map(|at| format!(", w{at} as (select {step} as a from w{})", at - 1)).collect();
        format!("with w0 as (select value as a from range(0, 9)){steps} {last} w{}", n - 1)
    }

    /// What the reader counts of a question before it plans it, it counts of
    /// the question with its values in place: what is refused where it is
    /// written out is refused, in the same words, where its values are sent
    /// apart, and what is answered is answered.
    #[test]
    fn a_value_does_not_get_past_the_bounds() {
        on_threads(async {
            let deep = |n: usize| format!("{}Int64{}", "List(".repeat(n), ")".repeat(n));
            let chain = |n: usize| (0..n).map(|_| "value = $1").collect::<Vec<_>>().join(" or ");
            for (seconds, sql, values, refused) in [
                // A type that is given as text.
                (10.0, "select arrow_cast(null, $1)".to_string(), vec![text(&deep(1_001))], Some("a type is given to a function as text and has 1001 levels")),
                (10.0, "select arrow_cast(null, $1) as a".to_string(), vec![text(&deep(20))], None),
                (10.0, "select arrow_cast(null, $1)".to_string(), vec![text("FixedSizeList(100000, FixedSizeList(100000, Int64))")], Some("a type is said to have 10000000000 values")),
                (10.0, "select arrow_try_cast(null, $1)".to_string(), vec![text("FixedSizeList(100000, FixedSizeList(100000, Int64))")], Some("a type is said to have 10000000000 values")),
                // A chain, as long with places as with values.
                (10.0, format!("select count(*) from range(0, 9) where {}", chain(2_001)), vec![number("1")], Some("the question is too long a chain")),
                (10.0, format!("select count(*) as n from range(0, 9) where {}", chain(1_500)), vec![number("1")], None),
                (10.0, format!("select {} as n", vec!["$1"; 1_900].join(" + ")), vec![number("1")], None),
                (10.0, format!("select {}", vec!["$1"; 2_002].join(" + ")), vec![number("1")], Some("the question is too long a chain")),
                // What a filter writes out of a value at each step.
                (10.0, withs(30, "a + $1 * a", "select count(*) from") + " where a > $1", vec![number("3")], Some("too large to be planned")),
                (10.0, withs(9, "case when a = $1 then $2 when a = $3 then $4 when a = $5 then $6 else a end", "select count(*) from") + " where a = $1", (1..=6).map(|n| number(&n.to_string())).collect(), Some("too large to be planned")),
                (10.0, withs(4, "coalesce(nullif(a, $1), a)", "select count(*) as n from") + " where a > $1", vec![number("3")], None),
                (1.0, format!("select count(*) from range(0, 9) where value in ({})", (1..=30_000).map(|n| format!("${n}")).collect::<Vec<_>>().join(", ")), (1..=30_000).map(|n| number(&n.to_string())).collect(), Some("too large to be planned")),
                // A text that is put into another at every step.
                (10.0, withs(14, "a || $1 || a", "select max(length(a)) from").replace("value as a", "cast(value as varchar) as a"), vec![text("x")], Some("texts or lists that each hold what a column has")),
                // A text as long as it is told to be, by itself, of each row and under a digest.
                (10.0, "select length(repeat($1, $2)) as n".to_string(), vec![text("x"), number("2147483648")], Some("repeat was asked for a text of 2147483648 bytes")),
                (10.0, "select max(length(repeat($1, value + $2))) as n from range(0, 9)".to_string(), vec![text("x"), number("2147483648")], Some("repeat was asked for a text of")),
                (10.0, "select length(lpad($1, $2, $3)) as n".to_string(), vec![text("x"), number("2147483648"), text("y")], Some("lpad requested length")),
                (10.0, "select md5(repeat(repeat($1, $2), $3)) as d".to_string(), vec![text("x"), number("65536"), number("32768")], Some("repeat was asked for a text of 2147483648 bytes")),
                (10.0, "select length(repeat($1, $2)) as n".to_string(), vec![text("x"), number("20000")], None),
            ] {
                // With no column made first (`--max-filter-parts 0`), which makes
                // some of these cheap: those are asked under the defaults by the
                // test after this one.
                let engine = Engine::with_catalog(&[], &Options { max_planning_seconds: seconds, max_filter_parts: 0, ..Options::default() }, None).unwrap();
                let (apart, whole) = (asked(&engine, &sql, &values).await, asked(&engine, &written(&sql, &values), &[]).await);
                let named = &sql[..sql.len().min(120)];
                match refused {
                    Some(why) => {
                        let (apart, whole) = (apart.expect_err(named), whole.expect_err(named));
                        assert!(whole.contains(why), "{named}: {whole}");
                        assert_eq!(apart.split(" (of the values sent").next(), Some(whole.as_str()), "{named}");
                    }
                    None => assert_eq!(apart.unwrap_or_else(|why| panic!("{named}: {why}")), whole.unwrap_or_else(|why| panic!("{named}: {why}")), "{named}"),
                }
            }
        });
    }

    /// A column that a filter would write out long is made first, and some of
    /// the questions above that the bounds refuse without it are cheap with
    /// it. Under the reader's defaults each of those is answered, or refused,
    /// alike with its values sent apart and written out: none gets past a
    /// bound by being sent apart.
    #[test]
    fn a_question_a_column_made_first_answers_is_answered_alike_with_its_values_written_out() {
        on_threads(async {
            let engine = Engine::with_catalog(&[], &Options::default(), None).unwrap();
            for (sql, values) in [
                (withs(30, "a + $1 * a", "select count(*) from") + " where a > $1", vec![number("3")]),
                (withs(9, "case when a = $1 then $2 when a = $3 then $4 when a = $5 then $6 else a end", "select count(*) from") + " where a = $1", (1..=6).map(|n| number(&n.to_string())).collect()),
                (withs(14, "a || $1 || a", "select max(length(a)) from").replace("value as a", "cast(value as varchar) as a"), vec![text("x")]),
            ] {
                let (apart, whole) = (asked(&engine, &sql, &values).await, asked(&engine, &written(&sql, &values), &[]).await);
                let named = &sql[..sql.len().min(120)];
                match (apart, whole) {
                    (Ok(apart), Ok(whole)) => assert_eq!(apart, whole, "{named}"),
                    (Err(apart), Err(whole)) => assert_eq!(apart.split(" (of the values sent").next(), Some(whole.as_str()), "{named}"),
                    (apart, whole) => panic!("{named}: sent apart {apart:?}, written out {whole:?}"),
                }
            }
        });
    }

    /// A question is as long as it is with every value written wherever it is
    /// named, whatever is sent once.
    #[test]
    fn a_value_is_counted_wherever_it_is_named() {
        let long = |text: &str, values: &[Value]| Words { text, values }.long();
        assert_eq!(long("select 1", &[]), 8);
        for (sql, values, written) in [
            ("select $1, $2, $1", vec![text("it's"), number("-12")], "select 'it''s', -12, 'it''s'"),
            ("select $1, $2, $3", vec![Value::Boolean(true), Value::Boolean(false), Value::Null], "select true, false, null"),
            ("select $10 + $1", (0..10).map(|n| number(&(n * 1000).to_string())).collect(), "select 9000 + 0"),
        ] {
            assert_eq!(long(sql, &values), written.len(), "{sql}");
        }
        let sql = format!("select {}", vec!["$1"; 1_000].join(", "));
        assert!(long(&sql, &[text(&"x".repeat(1_000_000))]) > 1_000_000_000);
        assert_eq!(long("select '$ $a $9 $'", &[text("abc")]), 18);
    }
}
