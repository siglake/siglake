//! How long a chain a question may be.
//!
//! `1 + 1 + 1` is a sum of a sum: a chain of terms is a tree as deep as it
//! is long, and so are the unions of a question, its joins, and each `with`
//! that asks the one before it. The parser, the planner and the plan itself
//! go down such a tree by calling themselves, and at some depth a thread's
//! stack ends, which ends the process: no error, and every other question
//! with it. The parser refuses what is nested in brackets more than 50 deep.
//! It reads a chain in a loop, and bounds none.
//!
//! So a question is looked at before it is parsed, by its tokens and
//! without a call of itself ([`within`]), and one that may be deeper than
//! [`OPERATORS`] or [`STEPS`] is refused. What was parsed is measured before
//! a plan is made of it ([`measured`]): how many of its steps stand over one
//! another, and how much there is of it once every `with` stands wherever it
//! is named. The plan is measured before it is optimized
//! ([`crate::written`]), where a filter takes with it all that its columns
//! stand for. The threads that parse, plan and answer have a stack
//! ([`STACK_BYTES`]) that holds what is not refused.

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionState;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Expr, Function, GroupByExpr, Ident, NamedWindowExpr, PipeOperator, Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, TableFactor, Value, Visit, Visitor, WindowType};
use datafusion::sql::sqlparser::dialect::{dialect_from_str, Dialect, GenericDialect};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::ControlFlow;

/// The most operators over one another in one expression as it is written.
/// `a = 1 or a = 2 or ...` is one for each of its terms, whatever a term is,
/// and one more. On a thread's usual 2 MiB a chain ended the process at 230
/// (casts) to 860 terms, and one written out of two at 1,360. As many of
/// each kind are answered still.
pub const OPERATORS: usize = 2_000;

/// The most steps of a plan that stand over one another: the `select`s of a
/// question that ask one another, the joins of each, the tables and
/// subqueries its `from` lists, its windows, its set operations. 200
/// (`with`s) to 480 (joins) of a kind ended the process.
pub const STEPS: usize = 500;

/// The most levels a type may have that is given to a function as text, as
/// `arrow_cast` takes one: `List(List(Int32))` has two. What reads it calls
/// itself for each. Fewer than 1,000 ended the process.
pub const TYPE_LEVELS: usize = 1_000;

/// How large a question may be, by either measure of it ([`measured`] and
/// [`crate::written`]). An expression counts each of its parts once for
/// every level it stands under, which is how often planning goes over it: a
/// chain of `n` operators is `n` times `n`. The rest is weighed so that a
/// part is as long in planning, some 0.7 microseconds on an AWS m9gd core.
/// So the largest question of all plans in about half a minute there.
pub const SIZE: f64 = 30e6;

/// What a statement comes to by [`measured`] before the columns of its tables
/// are asked for: a question that is asked comes to a small part of it.
pub const KNOWN_PAST: f64 = SIZE / 100.0;

/// The stack of a thread that parses, plans or answers. Of what the bounds
/// let through, a chain of 2,000 casts goes furthest down it, a quarter of
/// the way. It is room that is set aside and not memory: a thread holds what
/// it has gone down to, and that is as little as before for all but the
/// longest questions.
pub const STACK_BYTES: usize = 64 << 20;

/// How much more of a question than there is of it the parser may read for
/// its `position(`s. It reads what is in the brackets as `position(a in b)`,
/// and where that is none once more, as any function's: so twice as often
/// with each that stands in another, and with 24 of them for two minutes.
/// This is a second or so.
const READ_AGAIN: f64 = 1e6;

/// How many parts of a `with` count as one, for its own sake: as many are
/// made of it where it is written, and what makes a question long is what is
/// done with them where it is named.
const KEPT: f64 = 20.0;

/// The words that end an expression where they stand after a value: no table
/// or value there is named so without quotes.
const CLAUSES: [Keyword; 16] = [
    Keyword::FROM,
    Keyword::WHERE,
    Keyword::ON,
    Keyword::GROUP,
    Keyword::HAVING,
    Keyword::ORDER,
    Keyword::JOIN,
    Keyword::INNER,
    Keyword::LEFT,
    Keyword::RIGHT,
    Keyword::FULL,
    Keyword::CROSS,
    Keyword::UNION,
    Keyword::EXCEPT,
    Keyword::INTERSECT,
    Keyword::MINUS,
];

/// What stands between a bracket and its end, or between `case` and `end`.
#[derive(Default)]
struct Level {
    /// Whether `case` opened it.
    case: bool,
    /// Its set operations, and the most one over another in any one bracket
    /// of it.
    sets: usize,
    sets_inside: usize,
    /// The operators of the expression that is being read which wait for what
    /// is right of them: how tightly each binds, and the operators that stand
    /// over one another left of it. Each binds tighter than the one before.
    waits: Vec<(u8, usize)>,
    /// Those of the value that is being read, and those before it (`-`,
    /// `not`).
    value: usize,
    before: usize,
    /// The most in an expression before it.
    longest: usize,
    /// The `position(`s it stands in.
    positions: i32,
}

impl Level {
    /// Another expression begins.
    fn next(&mut self) {
        self.longest = self.deepest();
        self.waits.clear();
        (self.value, self.before) = (0, 0);
    }

    /// An operator comes that `binds` so tightly: it stands over all before
    /// it that binds as tightly.
    fn operator(&mut self, binds: u8) {
        let mut over = self.value + self.before;
        while let Some((_, left)) = self.waits.pop_if(|(waits, _)| *waits >= binds) {
            over = over.max(left) + 1;
        }
        self.waits.push((binds, over));
        (self.value, self.before) = (0, 0);
    }

    /// The value goes on: with what is in brackets, where so many operators
    /// stand over one another `inside`, or with a name after a period.
    fn goes_on(&mut self, inside: usize) {
        self.value = self.value.max(inside) + 1;
    }

    fn deepest(&self) -> usize {
        let last = self.waits.iter().rev().fold(self.value + self.before, |over, (_, left)| over.max(*left) + 1);
        self.longest.max(last)
    }

    fn sets_deep(&self) -> usize {
        self.sets + self.sets_inside
    }
}

/// `sql` as a statement, where it is no longer a chain than it may be. What
/// a reader parses, it parses by this; and what it makes a plan of, it has
/// [`measured`].
pub fn read(state: &SessionState, sql: &str) -> Result<Statement> {
    held_to(state, sql)?;
    state.sql_to_statement(sql, &state.config_options().sql_parser.dialect)
}

/// [`within`], for a question of `state`.
pub fn held_to(state: &SessionState, sql: &str) -> Result<()> {
    let dialect = dialect_from_str(state.config_options().sql_parser.dialect.to_string());
    within(sql, dialect.as_deref().unwrap_or(&GenericDialect {}))
}

/// Refuse `sql` where it may be parsed or planned to something deeper than a
/// thread's stack is known to hold.
///
/// It is counted and not parsed, and as less than it is by no more than the
/// parser lets brackets nest: every token that is no word, value, comma or
/// end is an operator, and so is every word by which the parser would go on
/// with an expression. How tightly each binds, the parser is asked, and so
/// it is known what stands over what: `a = 1 and b = 2 or c = 3 and d = 4`
/// is three over one another. A new expression begins after a comma, and at
/// a clause's word ([`CLAUSES`]) or the `when`, `then` or `else` of a `case`
/// where a value stands before it. Text that is no SQL is for the parser to
/// refuse, in its own words.
///
/// Two more things that the parser does without end are refused here: an
/// `explain` of an `explain`, for each of which it calls itself, and
/// `position(` in `position(` ([`READ_AGAIN`]).
pub fn within(sql: &str, dialect: &dyn Dialect) -> Result<()> {
    let Ok(tokens) = Tokenizer::new(dialect, sql).tokenize_with_location() else { return Ok(()) };
    let mut parser = Parser::new(dialect).with_tokens_with_locations(tokens);
    let mut levels = vec![Level::default()];
    // Whether the token before ends a value, whatever comes after it, or is
    // the word `is`, or `position`.
    let (mut value, mut is, mut position) = (false, false, false);
    // Whether only an `explain` has been read, and how it is to be told.
    let (mut explains, mut format) = (Some(0), false);
    let mut again = 0.0;
    loop {
        let own = levels.len() == 1;
        let level = levels.last_mut().expect("the question's own");
        let (after_value, after_is, after_position) = (std::mem::take(&mut value), std::mem::take(&mut is), std::mem::take(&mut position));
        again += 2f64.powi(level.positions) - 1.0;
        let binds = parser.get_next_precedence().unwrap_or(u8::MAX);
        let token = &parser.peek_token_ref().token;
        if own && explains.is_some() && !std::mem::take(&mut format) {
            explains = match token {
                Token::Word(word) if word.keyword == Keyword::EXPLAIN => explains.map(|explains| explains + 1),
                Token::Word(word) if matches!(word.keyword, Keyword::ANALYZE | Keyword::VERBOSE) => explains,
                Token::Word(word) if word.keyword == Keyword::FORMAT => {
                    format = true;
                    explains
                }
                Token::LParen => explains,
                _ => None,
            };
            if explains > Some(1) {
                return Err(DataFusionError::Plan(crate::PLAN_OF_A_QUERY.to_string()));
            }
        }
        match token {
            Token::EOF => break,
            Token::Word(word) => {
                if after_value && (CLAUSES.contains(&word.keyword) || level.case && matches!(word.keyword, Keyword::WHEN | Keyword::THEN | Keyword::ELSE)) {
                    level.next();
                }
                match word.keyword {
                    // Counted by the operator that is not so, or before a
                    // value. But `a not null` is all there is of it.
                    Keyword::NOT => {
                        let null = matches!(&parser.peek_nth_token_ref(1).token, Token::Word(next) if next.keyword == Keyword::NULL);
                        if null && !after_is {
                            level.operator(binds);
                        } else if !after_value && !after_is {
                            level.before += 1;
                        }
                    }
                    _ if binds > 0 => {
                        level.operator(binds);
                        is = word.keyword == Keyword::IS;
                    }
                    Keyword::CASE => {
                        let positions = level.positions;
                        levels.push(Level { case: true, positions, ..Level::default() });
                    }
                    Keyword::END => {
                        if level.case {
                            close(&mut levels);
                        }
                        value = true;
                    }
                    Keyword::UNION | Keyword::EXCEPT | Keyword::INTERSECT | Keyword::MINUS => level.sets += 1,
                    Keyword::NoKeyword | Keyword::NULL | Keyword::TRUE | Keyword::FALSE => value = true,
                    // Words of SQL that are names of tables and columns here:
                    // a clause's word ends the expression after one of them
                    // as after any name.
                    Keyword::LOGS | Keyword::METRICS | Keyword::TIMESTAMP | Keyword::NAME | Keyword::VALUE | Keyword::STATUS | Keyword::MESSAGE => value = true,
                    Keyword::POSITION => position = true,
                    _ => {}
                }
            }
            Token::Number(..) | Token::SingleQuotedString(_) | Token::EscapedStringLiteral(_) | Token::DollarQuotedString(_) => value = true,
            Token::Comma => level.next(),
            Token::LParen | Token::LBracket | Token::LBrace => {
                let positions = level.positions + i32::from(after_position);
                levels.push(Level { positions, ..Level::default() });
            }
            Token::RParen | Token::RBracket | Token::RBrace => {
                // A `case` without its `end` ends with what it stands in.
                while levels.last().is_some_and(|level| level.case) {
                    close(&mut levels);
                }
                close(&mut levels);
                value = true;
            }
            Token::VerticalBarRightAngleBracket => level.next(),
            Token::SemiColon => {
                level.next();
                explains = Some(0);
            }
            Token::Period => level.goes_on(0),
            _ if after_value && binds > 0 => level.operator(binds),
            _ => level.before += 1,
        }
        parser.advance_token();
    }
    while levels.len() > 1 {
        close(&mut levels);
    }
    let (operators, sets) = (levels[0].deepest(), levels[0].sets_deep());
    if operators > OPERATORS {
        return Err(DataFusionError::Plan(format!(
            "the question is too long a chain: {operators} operators stand over one another in one expression, and {OPERATORS} may at the most. One value of many is asked for with a list: a in (1, 2, 3)"
        )));
    }
    if again > READ_AGAIN {
        return Err(DataFusionError::Plan("the question has too many `position(` in one another: what is in each is read twice, and so what is in all of them more often than there is time for. Name what one gives in a `with`, and ask the next of that".into()));
    }
    if sets > STEPS {
        return Err(too_deep(sets as f64));
    }
    Ok(())
}

fn too_deep(steps: f64) -> DataFusionError {
    DataFusionError::Plan(format!(
        "the question is too long a chain: {} of its selects, joins, listed tables, windows and set operations stand over one another, and {STEPS} may at the most. Ask it in parts, or have fewer of its selects ask one another",
        told(steps)
    ))
}

/// Why a question is refused that comes to `size`: what was counted, and
/// what to do about it.
pub(crate) fn too_large(size: f64, of: &str, so: &str) -> DataFusionError {
    DataFusionError::Plan(format!("the question is too large to be planned: {of}, it comes to {} parts, and {} is the most. {so}", told(size), told(SIZE)))
}

/// A count in words, which may be past any number.
pub(crate) fn told(count: f64) -> String {
    if count < 1e12 { format!("{count:.0}") } else { "more than a million million".into() }
}

/// The bracket or `case` read last ends: what it holds is in the expression
/// it stands in.
fn close(levels: &mut Vec<Level>) {
    if levels.len() > 1 {
        let (inside, sets) = levels.pop().map_or((0, 0), |level| (level.deepest(), level.sets_deep()));
        let level = levels.last_mut().expect("one more than was taken");
        level.goes_on(inside);
        level.sets_inside = level.sets_inside.max(sets);
    }
}

/// Refuse a statement that a plan of more than [`STEPS`] steps over one
/// another, or of more than [`SIZE`], would be made of.
///
/// What a plan repeats is counted as often as it is repeated: a `with` once
/// and wherever it is named, an expression wherever its name stands in a
/// `group by`, a `having` or an `over`, the sets of a `cube`. All else is as long
/// as it is written, but for the tree a chain is. `lowered` is whether a name
/// without quotes is the same in small letters, and `tables` the columns of
/// the tables it names, by their own names, as far as they are known. It
/// says what the statement comes to.
pub fn measured(statement: &Statement, lowered: bool, tables: &HashMap<String, usize>) -> Result<f64> {
    let statement = match statement {
        Statement::Explain(explain) => return measured(&explain.statement, lowered, tables),
        Statement::Statement(statement) => statement,
        _ => return Ok(0.0),
    };
    let mut asked = Asked { lowered, known: tables, parts: vec![Part::default()], withs: Made::default(), typed: 0 };
    let _ = statement.visit(&mut asked);
    // A plan is made of every `with`, whether anything asks it or not.
    let made = asked.parts[0].made;
    let made = Made { steps: made.steps.max(asked.withs.steps), size: made.size + asked.withs.size / KEPT, ..made };
    if asked.typed > TYPE_LEVELS {
        return Err(DataFusionError::Plan(format!("a type is given to a function as text and has {} levels, one in another: {TYPE_LEVELS} is the most", asked.typed)));
    }
    if made.steps > STEPS as f64 {
        return Err(too_deep(made.steps));
    }
    // What comes to no number is past any.
    if !made.size.le(&SIZE) {
        return Err(too_large(
            made.size,
            "with each `with` counted by itself and wherever it is named, and each expression wherever its name is",
            "Ask it in parts, name a `with` fewer times, or ask for the columns that are needed and not for all",
        ));
    }
    Ok(made.size)
}

/// What a part of a question comes to as a plan.
#[derive(Clone, Copy, Debug, Default)]
struct Made {
    /// The most of its steps over one another.
    steps: f64,
    /// Its size, as [`SIZE`] bounds it.
    size: f64,
    /// The columns of its rows.
    columns: f64,
}

/// What a step counts for beside its columns: what is made for it whatever
/// it does.
pub(crate) const STEP: f64 = 64.0;

/// A table, and the columns it is taken to have where that is not known.
const TABLE: Made = Made { steps: 0.0, size: STEP, columns: 32.0 };

/// The parts of an expression, and those of them counted once for every
/// level they stand under.
#[derive(Clone, Copy, Default)]
struct Parts {
    count: f64,
    stood: f64,
}

/// A query or a `select` that is being gone through.
#[derive(Default)]
struct Part {
    select: bool,
    made: Made,
    /// The `with`s that may be named in it, and the names of those that are
    /// still to be gone through, the last one first.
    withs: HashMap<String, Made>,
    to_come: Vec<String>,
    /// Of a query, the `select`s it puts together. Of a `select`, the
    /// tables and subqueries it joins; and its windows, those of one order
    /// once.
    of: f64,
    orders: HashSet<u64>,
    /// The columns that each of its joins has, of all of them.
    joined: f64,
    /// The levels over the expression that is read.
    depth: f64,
    /// The columns each table and subquery of a `select` has, by its name,
    /// and how many names of columns it says.
    tables: HashMap<String, f64>,
    names: f64,
    /// What a name stands for that is written out where it is named: the
    /// expressions of a `select` by name and by place, and its windows.
    named: HashMap<String, Parts>,
    placed: Vec<Parts>,
    windows: HashMap<String, Parts>,
    /// The `having` and `qualify`, where a name is written out as in a
    /// `group by`; whether one of the three is read; and whether the
    /// `select` groups or calls anything.
    writes: Vec<*const Expr>,
    writing: bool,
    grouped: f64,
    calls: bool,
}

/// A statement that is measured.
struct Asked<'a> {
    lowered: bool,
    known: &'a HashMap<String, usize>,
    parts: Vec<Part>,
    /// The `with`s together.
    withs: Made,
    /// The levels of a type given as text.
    typed: usize,
}

impl Asked<'_> {
    fn name(&self, ident: &Ident) -> String {
        if self.lowered && ident.quote_style.is_none() { ident.value.to_ascii_lowercase() } else { ident.value.clone() }
    }

    fn part(&mut self) -> &mut Part {
        self.parts.last_mut().expect("the statement's own")
    }

    /// `made` is one more table or subquery of the `select` it stands in, or
    /// one more `select` of a query that puts them together.
    fn holds(&mut self, made: Made) {
        let part = self.part();
        part.of += 1.0;
        part.made.steps = part.made.steps.max(made.steps);
        part.made.size += made.size;
        if part.select {
            // A join has the columns of all that was joined before it, and
            // names each again.
            part.made.columns += made.columns;
            part.made.size += STEP + 2.0 * part.made.columns;
            part.joined += if part.of > 1.0 { part.made.columns } else { 0.0 };
        } else {
            part.made.columns = part.made.columns.max(made.columns);
        }
    }

    /// What `expr` comes to as it is written.
    fn parts_of(expr: &impl Visit) -> Parts {
        #[derive(Default)]
        struct Of(f64, Parts);
        impl Visitor for Of {
            type Break = ();
            fn pre_visit_expr(&mut self, _: &Expr) -> ControlFlow<()> {
                self.0 += 1.0;
                self.1.count += 1.0;
                self.1.stood += self.0;
                ControlFlow::Continue(())
            }
            fn post_visit_expr(&mut self, _: &Expr) -> ControlFlow<()> {
                self.0 -= 1.0;
                ControlFlow::Continue(())
            }
        }
        let mut of = Of::default();
        let _ = expr.visit(&mut of);
        of.1
    }

    /// The most levels of a type among the texts `function` is given.
    fn levels_of(function: &Function) -> usize {
        struct Texts(usize);
        impl Visitor for Texts {
            type Break = ();
            fn pre_visit_value(&mut self, value: &datafusion::sql::sqlparser::ast::ValueWithSpan) -> ControlFlow<()> {
                let (mut open, mut most) = (0usize, 0);
                if let Value::Number(..) | Value::Boolean(_) | Value::Null = value.value {
                    return ControlFlow::Continue(());
                }
                for byte in value.value.clone().into_string().unwrap_or_default().bytes() {
                    match byte {
                        b'(' => open += 1,
                        b')' => open = open.saturating_sub(1),
                        _ => {}
                    }
                    most = most.max(open);
                }
                self.0 = self.0.max(most);
                ControlFlow::Continue(())
            }
        }
        let mut texts = Texts(0);
        let _ = function.args.visit(&mut texts);
        texts.0
    }
}

impl Visitor for Asked<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        let to_come = query.with.iter().flat_map(|with| with.cte_tables.iter().rev()).map(|with| self.name(&with.alias.name)).collect();
        self.parts.push(Part { to_come, ..Part::default() });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        let part = self.parts.pop().expect("pushed before");
        let mut made = part.made;
        // A `select` more is a set operation more, over those before it.
        // What follows `|>` is made of all that is before it.
        let over = (part.of - 1.0).max(0.0) + query.pipe_operators.len() as f64;
        made.steps += over;
        made.size += over * (STEP + made.columns);
        // Each table that is joined so has its columns beside those before.
        let joins = query.pipe_operators.iter().filter(|pipe| matches!(pipe, PipeOperator::Join(_))).count() as f64;
        made.size += joins * (joins + 1.0) * made.columns;
        made.columns *= joins + 1.0;
        if let SetExpr::Values(values) = query.body.as_ref() {
            made.columns = made.columns.max(values.rows.first().map_or(0, |row| row.len()) as f64);
        }
        match self.part().to_come.pop() {
            Some(name) => {
                self.withs.steps = self.withs.steps.max(made.steps);
                self.withs.size += made.size;
                self.part().withs.insert(name, made);
            }
            None => self.holds(made),
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        let mut part = Part { select: true, ..Part::default() };
        // A window may be named by the one after it.
        for window in &select.named_window {
            let mut parts = Self::parts_of(&window.1);
            let before = match &window.1 {
                NamedWindowExpr::NamedWindow(name) => Some(name),
                NamedWindowExpr::WindowSpec(spec) => spec.window_name.as_ref(),
            };
            if let Some(before) = before.and_then(|name| part.windows.get(&self.name(name))) {
                (parts.count, parts.stood) = (parts.count + before.count, parts.stood + before.stood);
            }
            part.windows.insert(self.name(&window.0), parts);
        }
        let grouped = match &select.group_by {
            GroupByExpr::All(_) => true,
            GroupByExpr::Expressions(by, _) => {
                part.grouped = by.len() as f64;
                // Every choice of a cube's columns is a set, and each of
                // `rollup` as many as it is long; and each set of one is put
                // together with each of every other, and with what is no set.
                let sets = by.iter().map(|by| match by {
                    Expr::Cube(of) => 2.0 * 2f64.powf(of.len() as f64),
                    Expr::Rollup(of) => 1.0 + of.len() as f64,
                    Expr::GroupingSets(of) => of.len().max(1) as f64,
                    _ => 1.0,
                });
                let sets = sets.product::<f64>();
                if sets > 1.0 {
                    part.made.size += sets * Self::parts_of(by).count;
                }
                !by.is_empty()
            }
        };
        part.writes = select.having.iter().chain(&select.qualify).map(std::ptr::from_ref).collect();
        if grouped || !part.writes.is_empty() {
            for item in &select.projection {
                let (expr, name) = match item {
                    SelectItem::UnnamedExpr(expr) => (Some(expr), None),
                    SelectItem::ExprWithAlias { expr, alias } => (Some(expr), Some(alias)),
                    _ => (None, None),
                };
                let parts = expr.map(Self::parts_of).unwrap_or_default();
                part.placed.push(parts);
                if let Some(name) = name {
                    part.named.insert(self.name(name), parts);
                }
            }
        }
        self.parts.push(part);
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        let part = self.parts.pop().expect("pushed before");
        let mut made = part.made;
        let given = made.columns;
        let all = |item: &SelectItem| matches!(item, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..));
        // Each column that is named is looked for among all there are, and
        // where all are asked for, among those of each join again.
        let every = select.projection.iter().any(all);
        made.size += if every { given * given / 140.0 + given * part.joined / 20.0 } else { part.names.min(given) * given / 140.0 };
        made.columns = select.projection.iter().map(|item| match item {
            SelectItem::Wildcard(_) => given,
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), _) => {
                name.0.last().and_then(|name| name.as_ident()).and_then(|name| part.tables.get(&self.name(name))).copied().unwrap_or(given)
            }
            SelectItem::QualifiedWildcard(..) => given,
            _ => 1.0,
        }).sum();
        made.steps += part.of.max(1.0) + part.orders.len() as f64;
        // Each is made with all those under it at hand.
        made.size += STEP + made.columns * made.steps;
        // What is grouped by is looked for among all that is, and so is
        // each column of what was grouped.
        if part.calls || part.grouped > 0.0 {
            made.size += part.grouped * part.grouped / 8.0 + made.columns * made.columns / 40.0;
        }
        self.holds(made);
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<()> {
        let mut called = None;
        let made = match table {
            TableFactor::Table { name, alias, .. } => {
                let names: Vec<String> = name.0.iter().filter_map(|name| name.as_ident()).map(|name| self.name(name)).collect();
                let own = names.last().cloned();
                // As the planner looks for one: `s.t` is a `with` that is
                // named "s.t".
                let with = self.parts.iter().rev().find_map(|part| part.withs.get(&names.join(".")));
                let columns = own.as_ref().and_then(|name| self.known.get(name)).map_or(TABLE.columns, |columns| *columns as f64);
                called = alias.as_ref().map(|alias| self.name(&alias.name)).or(own);
                with.copied().unwrap_or(Made { columns, ..TABLE })
            }
            // Held once what is in them has been gone through.
            TableFactor::Derived { .. } | TableFactor::NestedJoin { .. } => return ControlFlow::Continue(()),
            _ => TABLE,
        };
        if let Some(called) = called {
            self.part().tables.insert(called, made.columns);
        }
        self.holds(made);
        ControlFlow::Continue(())
    }

    fn pre_visit_group_by(&mut self, _: &GroupByExpr) -> ControlFlow<()> {
        self.part().writing = true;
        ControlFlow::Continue(())
    }

    fn post_visit_group_by(&mut self, _: &GroupByExpr) -> ControlFlow<()> {
        self.part().writing = false;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let window = match expr {
            Expr::Function(Function { over: Some(over), .. }) => match over {
                WindowType::NamedWindow(name) => Some(Some(self.name(name))),
                WindowType::WindowSpec(spec) => Some(spec.window_name.as_ref().map(|name| self.name(name))),
            },
            _ => None,
        };
        let name = match expr {
            Expr::Identifier(name) => Some(self.name(name)),
            _ => None,
        };
        let part = self.part();
        part.names += f64::from(matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)));
        part.depth += 1.0;
        part.made.size += part.depth;
        if part.depth == 1.0 && part.writes.contains(&std::ptr::from_ref(expr)) {
            part.writing = true;
        }
        let written = match expr {
            Expr::Identifier(_) if part.writing => name.and_then(|name| part.named.get(&name)),
            Expr::Value(place) if part.writing && part.depth == 1.0 => match &place.value {
                Value::Number(place, _) => place.to_string().parse::<usize>().ok().and_then(|place| part.placed.get(place.wrapping_sub(1))),
                _ => None,
            },
            Expr::Function(_) => window.as_ref().and_then(|name| part.windows.get(name.as_ref()?)),
            _ => None,
        };
        if let Some(written) = written.copied() {
            part.made.size += written.stood + written.count * part.depth;
        }
        match expr {
            Expr::Function(function) => {
                part.calls = true;
                if let Some(over) = &function.over {
                    // One more step, with one more column.
                    let mut order = DefaultHasher::new();
                    match over {
                        WindowType::WindowSpec(spec) => (&spec.window_name, &spec.partition_by, &spec.order_by).hash(&mut order),
                        WindowType::NamedWindow(name) => name.hash(&mut order),
                    }
                    part.orders.insert(order.finish());
                    part.made.columns += 1.0;
                    part.made.size += STEP + part.made.columns;
                }
                if function.name.0.last().and_then(|name| name.as_ident()).is_some_and(|name| name.value.eq_ignore_ascii_case("arrow_cast") || name.value.eq_ignore_ascii_case("arrow_try_cast")) {
                    self.typed = self.typed.max(Self::levels_of(function));
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let part = self.part();
        part.depth -= 1.0;
        if part.depth == 0.0 && part.writes.contains(&std::ptr::from_ref(expr)) {
            part.writing = false;
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(sql: &str) -> String {
        within(sql, &GenericDialect {}).err().map(|err| err.to_string()).unwrap_or_default()
    }

    /// What [`measured`] says of `sql`, or comes to, on a thread with the
    /// stack a reader's has.
    fn comes_to(sql: &str) -> std::result::Result<f64, String> {
        let sql = sql.to_string();
        let asked = std::thread::Builder::new().stack_size(STACK_BYTES).spawn(move || {
            within(&sql, &GenericDialect {}).map_err(|err| err.to_string())?;
            let statement = datafusion::sql::parser::DFParser::parse_sql(&sql).unwrap().pop_front().unwrap();
            measured(&statement, true, &HashMap::from([("wide".to_string(), 3_000)])).map_err(|err| err.to_string())
        });
        asked.unwrap().join().unwrap()
    }

    /// `n` of `one` with `between` them, and `around` where `{}` stands.
    fn chain(around: &str, one: impl Fn(usize) -> String, between: &str, n: usize) -> String {
        around.replacen("{}", &(0..n).map(one).collect::<Vec<_>>().join(between), 1)
    }

    #[test]
    fn a_long_chain_is_told_before_it_is_parsed() {
        // Each kind of chain that ended the process, and what else the
        // parser reads in a loop: as long as one may be, it is left alone.
        let term = |text: &'static str| move |i: usize| text.replace('#', &i.to_string());
        for (around, one, between, most) in [
            ("select {}", "1", "+", 2_000),
            ("select {} from t", "value", " - ", 2_000),
            ("select a from t where {}", "a = #", " or ", 2_000),
            ("select a from t where {}", "a <> #", " AND ", 2_000),
            ("select a from t where {}", "a is not null", " or ", 2_000),
            ("select a from t where {}", "a not like 'x#%'", " or ", 2_000),
            ("select a from t where {}", "a not between # and 5", " xor ", 1_999),
            ("select a from t where {}", "a in (1, 2, 3)", " and ", 1_999),
            // Whatever a term is, and however it binds.
            ("select a from t where {}", "s.t.a = #", " or ", 1_998),
            ("select a from t where {}", "m['k'] = 'v#'", " or ", 1_999),
            ("select a from t where {}", "attribute(m, 'k') = 'v#'", " or ", 1_999),
            ("select a from t where {}", "a = # and t.b + 1 > 2", " or ", 1_998),
            ("select a from t where {}", "(a = # and b = 2)", " or ", 1_998),
            ("select a from t where {}", "a = # or not b", " and ", 1_999),
            ("select a from t where {}", "- a < #", " and b + ", 1_999),
            ("select a {} from t", "not null", " ", 2_000),
            ("select {} from t", "cast(a as varchar)", "||", 2_000),
            ("select a{} from t", "::int", "", 2_000),
            ("select a {} from t", "is null", " ", 2_000),
            ("select a{} from t", ".b", "", 2_000),
            ("select a{} from t", "[1]", "", 2_000),
            ("select a{} from t", "->'b'", "", 2_000),
            ("select null::int{}", "[]", "", 2_000),
            ("select a {} from t", "at time zone 'UTC'", " ", 2_000),
            ("select * from t {}", "pivot(sum(a) for b in (1))", " ", 1_998),
            ("select * from t match_recognize(pattern (a{}) define a as true)", "?", "", 1_998),
            // By words that are names elsewhere, and by a `case` in each term.
            ("select {} from t", "when", " + ", 2_000),
            ("select {} from t", "\"end\"", " + ", 2_000),
            ("select case a when 1 then {} end from t", "not when", " and ", 1_999),
            ("select case a when 1 then {} end from t", "when", " is distinct from ", 1_999),
            ("select {} from t", "case when a then 1 else 2 end", " + ", 2_000),
            ("select ({}) from t", "(a)", " + ", 1_999),
            ("select {} from t", "where", " + ", 2_000),
            ("select a from t where {}", "a = \"on\"", " or ", 2_000),
        ] {
            let sql = |n| chain(around, term(one), between, n);
            let long = said(&sql(100_000));
            assert!(long.contains("operators stand over one another in one expression, and 2000 may at the most"), "{around}, {one:?}: {long}");
            assert_eq!(said(&sql(most - 2)), "", "{around}, {one:?}");
            assert_ne!(said(&sql(most + 4)), "", "{around}, {one:?}");
        }
        // One set operation over another is as deep before a plan is made.
        for (around, one, between, most) in [
            ("{}", "select # as a", " union all ", 501),
            ("{}", "(select # as a)", " except ", 501),
            ("values (0) union {}", "values (#)", " union ", 500),
        ] {
            let sql = |n| chain(around, term(one), between, n);
            assert!(said(&sql(20_000)).contains("stand over one another, and 500 may at the most"), "{around}, {one:?}");
            assert_eq!((said(&sql(most)), said(&sql(most + 1)).is_empty()), (String::new(), false), "{around}, {one:?}");
        }
    }

    /// What the parser reads over and over, or goes down without end.
    #[test]
    fn what_the_parser_would_not_come_back_from_is_told_before_it_is_parsed() {
        let positions = |n: usize, of: &str| format!("select {}{of}{} as n", "position(".repeat(n), ")".repeat(n));
        for (sql, refused) in [
            (positions(1, "'a' in body"), false),
            (positions(12, "body"), false),
            (positions(24, "body"), true),
            (positions(40, "1").replace("position(", "Position /* of */ ("), true),
            (positions(24, "body").replace("position(", "position((").replace(')', "))"), true),
            (vec![positions(3, "body").replace("select ", "").replace(" as n", ""); 2_000].join(", ").replacen("position", "select position", 1), false),
        ] {
            assert_eq!(said(&sql).contains("too many `position(` in one another"), refused, "{}: {}", &sql[..60.min(sql.len())], said(&sql));
        }
        for (sql, refused) in [
            ("explain select 1".to_string(), false),
            ("explain analyze verbose format tree select 1".into(), false),
            ("explain (analyze, format tree) select 1".into(), false),
            ("select explain from explain".into(), false),
            ("explain explain select 1".into(), true),
            ("explain analyze ".repeat(60_000) + "select 1", true),
            ("explain format indent ".repeat(40_000) + "select 1", true),
            ("explain (analyze) ".repeat(40_000) + "select 1", true),
            ("explain select 1; explain select 1".into(), false),
            ("select 1;".to_string() + &"explain ".repeat(40_000) + "select 1", true),
        ] {
            assert_eq!(said(&sql).contains("of another EXPLAIN"), refused, "{}: {}", &sql[..40.min(sql.len())], said(&sql));
        }
    }

    #[test]
    fn what_stands_over_one_another_is_told_before_a_plan_is_made() {
        let term = |text: &'static str| move |i: usize| text.replace("#-1", &i.to_string()).replace('#', &(i + 1).to_string());
        for (around, one, between, most) in [
            ("select 1 from {}", "t t#", ", ", 500),
            ("select 1 from t {}", "join t t# on t#.a = t.a", " ", 499),
            ("select {} from t", "sum(a) over (order by a + #)", ", ", 499),
            ("select {} from t", "sum(a) over (partition by a order by b + #)", ", ", 499),
            ("with t0 as (select 1 as a), {} select 1 from t500", "t# as (select a from t#-1)", ", ", 498),
            // A `select` that does not say it is one.
            ("with t0 as (select 1 as a), {} from t500", "t# as (from t#-1)", ", ", 498),
            ("select 1 where 1 in (select 1 {})", "union select #", " ", 498),
            ("select {}", "(select max(a) from t)", ", ", 499),
            ("select a from t {}", "|> where a = 1", " ", 499),
        ] {
            // What asks the last of them asks the last there are.
            let sql = |n: usize| chain(around, term(one), between, n).replace("t500", &format!("t{n}"));
            assert!(comes_to(&sql(20_000.min(if around.contains("union") { 499 } else { 20_000 }))).unwrap_err().contains("stand over one another, and 500 may at the most"), "{around}, {one:?}");
            assert!(comes_to(&sql(most)).is_ok(), "{around}, {one:?}: {:?}", comes_to(&sql(most)));
            assert!(comes_to(&sql(most + 2)).is_err(), "{around}, {one:?}");
        }
        // Nor may a `with` that nothing names be deeper, or one that is named
        // as a table of another schema is.
        for (around, one) in [("with t0 as (select 1 as a), {} select 1", "t# as (select a from t#-1)"), ("with \"s.t0\" as (select 1 as a), {} select a from s.t500", "\"s.t#\" as (select a from s.t#-1)")] {
            let sql = |n: usize| chain(around, term(one), ", ", n).replace("t500", &format!("t{n}"));
            assert!(comes_to(&sql(490)).is_ok(), "{around}: {:?}", comes_to(&sql(490)));
            assert!(comes_to(&sql(20_000)).unwrap_err().contains("stand over one another, and 500 may at the most"), "{around}");
        }
        // What stands beside one another is as deep as the deepest of it.
        let ten = |what: &str| (0..10).map(|i| what.replace('#', &i.to_string())).collect::<Vec<_>>();
        for sql in [
            vec![format!("select {} from t group by {} order by {}", ten("a#").join(", "), ten("a#").join(", "), ten("a#").join(", ")).split(" order").next().unwrap().to_string(); 300].join(" union all "),
            format!("select {} from t group by {} order by {} limit 5", ten("a#").join(", "), (0..5_000).map(|i| format!("a{i}")).collect::<Vec<_>>().join(", "), (0..5_000).map(|i| format!("a{i} desc")).collect::<Vec<_>>().join(", ")),
            format!("with {} select 1 from {}", (0..60).map(|i| format!("j{i} as (select t.a from t {})", ten("join t t# on t#.a = t.a").join(" "))).collect::<Vec<_>>().join(", "), (0..60).map(|i| format!("j{i}")).collect::<Vec<_>>().join(", ")),
            format!("select {} from t", (0..2_000).map(|i| format!("sum(a + {i}) over (partition by b order by a) as c{i}")).collect::<Vec<_>>().join(", ")),
            format!("select {} from t window w as (partition by b order by a)", (0..2_000).map(|i| format!("sum(a + {i}) over w as c{i}")).collect::<Vec<_>>().join(", ")),
        ] {
            assert!(comes_to(&sql).is_ok(), "{}: {:?}", &sql[..80], comes_to(&sql));
        }
    }

    #[test]
    fn what_a_plan_repeats_is_counted_as_often() {
        let withs = |n: usize, one: &str, last: &str| {
            let each: Vec<String> = (1..=n).map(|i| format!("t{i} as ({})", one.replace("PREV", &format!("t{}", i - 1)))).collect();
            format!("with t0 as (select 1 as a), {} {}", each.join(", "), last.replace("LAST", &format!("t{n}")))
        };
        let long = "a".to_string() + &" + 1".repeat(900);
        let many = |what: &str, n: usize| vec![what; n].join(", ");
        for (few, many) in [
            (withs(12, "select a from PREV union all select a from PREV", "select a from LAST"), withs(40, "select a from PREV union all select a from PREV", "select a from LAST")),
            (withs(10, "select x.a from PREV x join PREV y on x.a = y.a", "select a from LAST"), withs(40, "select x.a from PREV x join PREV y on x.a = y.a", "select a from LAST")),
            (withs(10, "select a from PREV where a in (select a from PREV)", "select a from LAST"), withs(40, "select a from PREV where a in (select a from PREV)", "select a from LAST")),
            // Whether anything asks the last or not, and by a name that looks
            // like that of a table in a schema.
            (withs(12, "select a from PREV union all select a from PREV", "select 1"), withs(40, "select a from PREV union all select a from PREV", "select 1")),
            (withs(12, "select a from PREV union all select a from PREV", "select a from LAST").replace(" t", " \"s.t").replace(" as (", "\" as (").replace("from \"s.", "from s."), withs(40, "select a from PREV union all select a from PREV", "select a from LAST").replace(" t", " \"s.t").replace(" as (", "\" as (").replace("from \"s.", "from s.")),
            // By names with quotes and without, which are the same or not.
            (withs(40, "select a from \"T0\" union all select a from \"T0\"", "select a from LAST"), withs(40, "select a from PREV union all select a from PREV", "select a from LAST").replace(" from t", " from T")),
            // An expression where its name is.
            (format!("select {long} as x from t group by x"), format!("select {long} as x from t group by {}", many("x", 5_000))),
            (format!("select {long} as x, 1 from t group by 1"), format!("select {long} as x, 1 from t group by {}", many("1", 5_000))),
            (format!("select {long} as x, 1 from t group by {}", many("2", 5_000)), format!("select {long} as x, 1 from t group by {}", many("1", 5_000))),
            (format!("select {long} as x from t order by {}", many("x", 5_000)), format!("select {long} as x from t having greatest({}) > 0", many("x", 5_000))),
            (format!("select sum(a) over w from t window w as (order by {long})"), format!("select {} from t window w as (order by {long})", many("sum(a) over w", 5_000))),
            (format!("select sum(a) over w from t window v as (order by {long}), w as (v)"), format!("select {} from t window v as (order by {long}), w as v", many("sum(a) over w", 5_000))),
            // The sets of a cube, and the columns that each step has.
            (format!("select 1 from t group by cube ({})", (0..12).map(|i| format!("a{i}")).collect::<Vec<_>>().join(", ")), format!("select 1 from t group by cube ({})", (0..40).map(|i| format!("a{i}")).collect::<Vec<_>>().join(", "))),
            (format!("select 1 from t group by rollup ({})", (0..60).map(|i| format!("a{i}")).collect::<Vec<_>>().join(", ")), format!("select 1 from t group by rollup ({})", (0..40_000).map(|i| format!("a{i}")).collect::<Vec<_>>().join(", "))),
            // Joined after a pipe as in a `from`.
            (format!("from wide t0 {}", many("|> join wide t on t.a = t0.a", 5).replace(", |>", " |>")), format!("from wide t0 {}", many("|> join wide t on t.a = t0.a", 120).replace(", |>", " |>"))),
            // Each set of one is put together with each of the other.
            (format!("select 1 from t group by rollup ({0}), {0}", many("a", 200)), format!("select 1 from t group by rollup ({0}), rollup ({0}), grouping sets ({0})", many("a", 200))),
            (withs(50, "select * from PREV", "select a from LAST").replace("select 1 as a", "select * from wide"), withs(300, "select * from PREV", "select a from LAST").replace("select 1 as a", "select * from wide")),
            (format!("select {long}, {long}, {long} from t"), format!("select {} from t", many(&long, 60))),
        ] {
            assert!(comes_to(&few).is_ok(), "{}: {:?}", &few[..80.min(few.len())], comes_to(&few));
            assert!(comes_to(&many).unwrap_err().contains("is too large to be planned"), "{}: {:?}", &many[..80.min(many.len())], comes_to(&many));
        }
        // Columns past any number, of which none is taken: that is no number.
        let columns = |but: usize| (0..10).filter(|i| *i != but).map(|i| format!("c{i}")).collect::<Vec<_>>().join(", ");
        let all = (0..10).map(|i| format!("* exclude ({})", columns(i))).collect::<Vec<_>>().join(", ");
        let none = withs(315, &format!("select {all} from PREV"), "select count(*) from LAST").replace("select 1 as a", &format!("select {}", (0..10).map(|i| format!("{i} as c{i}")).collect::<Vec<_>>().join(", ")));
        assert!(comes_to(&none).unwrap_err().contains("is too large to be planned"), "{:?}", comes_to(&none));
        // What is asked in earnest comes to little.
        let asked = "with slow as (select service_name, duration_ms, attribute(span_attributes, 'http.route') as route from spans where duration_ms > 500 and timestamp > now() - interval '1 hour'), \
            many as (select route, count(*) as n, approx_percentile_cont(duration_ms, 0.99) as p99 from slow group by route having count(*) > 10) \
            select s.service_name, m.route, m.n, m.p99 from many m join slow s on s.route = m.route group by 1, 2, 3, 4 order by m.p99 desc limit 20";
        assert!(comes_to(asked).unwrap() < KNOWN_PAST / 100.0, "{:?}", comes_to(asked));
    }

    /// What reads a type calls itself for each of its levels, and is handed
    /// the text by a function: no count of a question's own words sees it.
    #[test]
    fn a_type_that_is_given_as_text_has_no_more_levels_than_may_be_read() {
        let of = |n: usize| format!("{}Int32{}", "List(".repeat(n), ")".repeat(n));
        for (around, n, refused) in [
            ("arrow_cast(null, '#')", 1_000, false),
            ("arrow_cast(null, '#')", 1_001, true),
            ("arrow_try_cast(null, '#')", 100_000, true),
            ("1 + ARROW_CAST((null), ($$#$$))", 100_000, true),
            ("arrow_cast(null, e'#')", 100_000, true),
            ("length('#')", 100_000, false),
        ] {
            let said = comes_to(&format!("select {} as x", around.replace('#', &of(n))));
            assert_eq!(said.as_ref().err().is_some_and(|said| said.contains(&format!("has {n} levels, one in another: 1000 is the most"))), refused, "{around} {n}: {said:?}");
        }
    }

    #[test]
    fn what_is_long_and_flat_is_no_chain() {
        let many = |one: fn(usize) -> String| (0..100_000).map(one).collect::<Vec<_>>().join(",");
        for sql in [
            format!("select a from t where a in ({})", many(|i| i.to_string())),
            format!("select a from t where a in ({})", many(|i| format!("'-{i}' + 1"))),
            format!("select {} from t", many(|i| format!("a + {i} as c{i}"))),
            format!("select concat({}) from t order by {}", many(|_| "a".into()), many(|_| "1".into()).split_at(200).0),
            format!("select * from (values {}) t(a, b)", many(|i| format!("({i}, -{i})"))),
            format!("select case {} else 0 end from t", many(|i| format!("when a = {i} and b > 1 then {i} + 1")).replace(',', " ")),
            // Many operators, and no more than a few in one expression.
            vec!["select a from t where a = 1 and b = 2 or c = 3 and d + 1 = 4 order by a"; 400].join(" union all "),
            format!("select a from t {} where a = 1", "left join u on t.a = u.a and t.b = u.b and t.c = u.c and u.d > 1 ".repeat(400)),
            format!("select case a {} end from t", many(|i| format!("when '{i}' then null")).replace(',', " ")),
            // By words of SQL that name what a table of telemetry has.
            format!("select case {} end from t", "when a = 1 then timestamp when a = 2 then name when a = 3 then value ".repeat(1_000)),
            format!("select 1{} from logs where 1{} = 2", "+1".repeat(1_990), "+1".repeat(1_990)),
            format!("select substring('a'{} from 1{}) from t", "||'a'".repeat(1_990), "+1".repeat(1_990)),
        ] {
            assert_eq!(said(&sql), "", "{}", &sql[..80]);
        }
        // Selects in one another are as deep as the deepest of them.
        let within = (0..20).fold("t".to_string(), |from, _| format!("(select a{} as a from {from})", "+1".repeat(1_900)));
        assert_eq!(said(&format!("select a from {within}")), "");
        // What is no SQL is not judged here, and nor is what is nested.
        for sql in ["", "select 'not ended", "))) end end ]", "select ((((((((1))))))))", "case when then else"] {
            assert_eq!(said(sql), "", "{sql}");
        }
    }
}
