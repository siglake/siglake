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
//! [`OPERATORS`] or [`STEPS`] is refused. What was parsed is no plan's yet:
//! making one cannot be stopped, and what a question of a few hundred bytes
//! says twice at each of its steps is a million times there at the
//! twentieth. So the statement is refused for its kind ([`asks`]), and then
//! measured ([`measured`]): how many of its steps stand over one another, how
//! much there is of it once every `with` stands wherever it is named, how
//! many joins it runs, and how many fields the types of its columns have. A
//! plan that is made is measured before it is optimized ([`crate::written`]),
//! where a filter takes with it all that its columns stand for. The threads
//! that parse, plan and answer have a stack ([`STACK_BYTES`]) that holds what
//! is not refused.

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionState;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    AccessExpr, ArrayElemTypeDef, BinaryOperator, DataType, Distinct, ExcludeSelectItem, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentClause, FunctionArguments, GroupByExpr, Ident, JoinConstraint, JoinOperator, NamedWindowExpr, OrderBy, OrderByExpr, OrderByKind, PipeOperator,
    Query, Select, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator, SetQuantifier, Statement as Sql, Subscript, TableAlias, TableFactor, TableWithJoins, Value, Visit, VisitMut, Visitor, VisitorMut, WildcardAdditionalOptions, WindowSpec, WindowType,
};
use datafusion::sql::sqlparser::dialect::{dialect_from_str, Dialect, GenericDialect};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::ControlFlow;
use std::rc::Rc;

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
/// So the largest question of all plans in about ten seconds there
/// ([`Room`]).
pub const SIZE: f64 = 15e6;

/// How much a reader plans for one question, as a share of what the bounds are
/// put for: [`SIZE`], [`FIELDS`], [`JOINS`] and the others of what planning takes
/// are each as many times as large. They are put for the same time, and so one
/// setting moves them all (`--max-planning-seconds`). What the stack bounds,
/// and what is gone through before a question has a thread of its own, it does
/// not move: [`OPERATORS`], [`STEPS`], [`TYPE_LEVELS`], [`WITHS`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Room(f64);

/// The seconds the bounds are put for.
pub const PLANNING_SECONDS: f64 = 10.0;

/// The seconds a reader plans for one question unless it is told
/// (`--max-planning-seconds`): three tenths of the bounds. The bounds reckon by
/// how a question is written and are light on some that name a column several
/// times in each of many steps. At 10 one asker of ten steps of `case when a > 1
/// then a + 1 else a end`, a second column beside it, ended a reader of 8 GiB; at
/// 3 none of the spellings that were run did, and it refused none of the
/// questions that were made up as people and agents write them.
pub const DEFAULT_SECONDS: f64 = 3.0;

impl Default for Room {
    fn default() -> Self {
        Room::of_seconds(DEFAULT_SECONDS)
    }
}

impl Room {
    /// For a question that may take `seconds` to plan; as long as it takes of 0.
    pub fn of_seconds(seconds: f64) -> Room {
        Room(if seconds > 0.0 { seconds / PLANNING_SECONDS } else { f64::INFINITY })
    }

    /// As the reader of `state` was told.
    pub fn of(state: &SessionState) -> Room {
        state.config().get_extension::<Room>().map_or(Room::default(), |room| *room)
    }

    /// The same, or that of `seconds` where that is less.
    pub(crate) fn no_more_than(self, seconds: f64) -> Room {
        Room(self.0.min(seconds / PLANNING_SECONDS))
    }

    /// Whether `count` is no more than `most` allows. What comes to no number
    /// is more than any.
    pub(crate) fn has(self, count: f64, most: f64) -> bool {
        self.0.is_infinite() || count <= most * self.0
    }

    /// `most`, in words.
    pub(crate) fn most(self, most: f64) -> String {
        told(most * self.0)
    }
}

/// Why a question is refused for what planning it would take.
pub(crate) fn past(why: String) -> DataFusionError {
    DataFusionError::Plan(format!("{why}. How much is planned for one question is the reader's `--max-planning-seconds`"))
}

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

/// How much more of a question than there is of it may be read to find the
/// tables it names. DataFusion reads each `with` for them by itself, and once
/// more with the query it stands in: so twice as often with each that stands
/// in another. As much is read in a tenth of a second.
const NAMES_AGAIN: f64 = 5e5;

/// How many names of `with`s may be compared to find the tables a question
/// names: each of them is looked for among the `with`s one by one, and once
/// more as in [`NAMES_AGAIN`]. [`WITHS`] beside one another that each name a
/// table are 50,000,000, and took 0.03 to 0.07 s.
const NAMES_COMPARED: f64 = 6e7;

/// The most `with`s of a question. Each table it names is looked for among
/// them one by one, where the reader takes a request to see what it asks of:
/// 31,000 that each name the one before took more than a second there. What
/// tools write has tens of them, and some hundreds at the most.
pub const WITHS: usize = 5_000;

/// The most fields the types of a question's columns may have, those of each
/// of its expressions added up. A struct of one column twice has twice as many
/// as the column, and the next of two such four times: each is gone through
/// where a type is compared or hashed, and making a plan does that some ten
/// times with every one.
pub const FIELDS: f64 = 3e6;

/// How long the expressions of a question may be together as the planner
/// writes them, in bytes. What a function gives is called by the function's
/// own name and by that of all in its brackets; and where it was called by
/// another (`length` is `character_length`), by both: so each such within
/// another doubles it. `a > all(b)` is made of comparisons that say `a` twice
/// and `b` four times. It takes some ten times as much memory.
const WRITTEN: f64 = 16e6;

/// What `a > all(b)` is written as beside `a` and `b`, in bytes.
const COMPARED: f64 = 1_000.0;

/// What a part in the brackets of a function counts for with each function
/// that stands around it: the planner asks each of them what it gives again
/// and again, and is told by the names of all that is in it.
pub(crate) const RECALLED: f64 = 0.4;

/// What `map([k], [v])` counts for, and twice as much for each that it stands
/// in: the planner asks what it is of twice, each time through all that is in
/// it, and 21 in one another took it 24 s.
const MAP: f64 = 9.0;

/// The most values that one of a type may have where the type says how many
/// there are: a null of `FixedSizeList(2, FixedSizeList(2, Int64))` is four,
/// and room is taken for them while the question is planned.
const SIZED: f64 = 1e6;

/// How many parts of a `with` count as one, for its own sake: a plan is made
/// of it where it is written, and it is optimized where it is named.
const ALONE: f64 = 12.0;

/// How many parts a column, or a part of an expression, that a plan holds
/// counts as: some 180 bytes of it, and so the largest is a gibibyte. A `with`
/// is held whole for itself, with all it names in it, and so again in each
/// that names it.
const KEPT: f64 = 2.2;

/// What a step of a plan holds beside its columns, in as many of them.
const NODE: f64 = 2.3;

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
    let mut statement = state.sql_to_statement(sql, &state.config_options().sql_parser.dialect)?;
    halve(&mut statement);
    if sql.as_bytes().windows(4).any(|word| word.eq_ignore_ascii_case(b"with")) {
        in_one_another(&statement)?;
    }
    Ok(statement)
}

/// From more than how many terms on a chain of `or`, or of `and`, is halved
/// ([`halve`]).
const HALVED: usize = 16;

/// Make `(a or b) or (c or d)` of `a or b or c or d` wherever `statement` has a
/// long chain of `or`, and the same of `and`.
///
/// The parser puts each `or` over all that stand before it. DataFusion asks
/// every one of them for its type, and to say so each asks the two that it is
/// of: twice as many took four times as long to plan, and 1,000 of
/// `coalesce(a, '') = 'x'` took a second. Of a chain in halves each is asked by
/// as few as there are halves of halves. The terms stand in the order they
/// stood in, and either way the whole says the same.
fn halve(statement: &mut Statement) {
    struct Halves;
    impl VisitorMut for Halves {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            let of = match expr {
                Expr::BinaryOp { op: op @ (BinaryOperator::And | BinaryOperator::Or), .. } => op.clone(),
                _ => return ControlFlow::Continue(()),
            };
            let (mut terms, mut at) = (1, &*expr);
            while let Expr::BinaryOp { left, op, .. } = at {
                if *op != of {
                    break;
                }
                (terms, at) = (terms + 1, left);
            }
            if terms > HALVED {
                let mut rest = std::mem::replace(expr, Expr::Identifier(Ident::new("")));
                let mut from_the_last = Vec::with_capacity(terms);
                *expr = loop {
                    match rest {
                        Expr::BinaryOp { left, op, right } if op == of => {
                            from_the_last.push(*right);
                            rest = *left;
                        }
                        first => break joined(first, &mut from_the_last, terms, &of),
                    }
                };
            }
            ControlFlow::Continue(())
        }
    }
    /// `first` and the `terms` less one that are the last of `then`, in halves.
    fn joined(first: Expr, then: &mut Vec<Expr>, terms: usize, op: &BinaryOperator) -> Expr {
        if terms == 1 {
            return first;
        }
        let left = joined(first, then, terms / 2, op);
        let next = then.pop().expect("a term for each");
        let right = joined(next, then, terms - terms / 2, op);
        Expr::BinaryOp { left: Box::new(left), op: op.clone(), right: Box::new(right) }
    }
    match statement {
        Statement::Explain(explain) => halve(&mut explain.statement),
        Statement::Statement(statement) => {
            let _ = statement.visit(&mut Halves);
        }
        _ => {}
    }
}

/// Refuse a statement whose `with`s stand in one another so deep, or are so
/// many, that finding the tables it names would take long ([`NAMES_AGAIN`],
/// [`WITHS`]).
fn in_one_another(statement: &Statement) -> Result<()> {
    /// The queries that are being gone through: the `with`s of each that are
    /// still to come, how often what is in it is read, and the `with`s that
    /// may be meant there; and what was read more than once, the `with`s
    /// there are, and the names that were compared.
    #[derive(Default)]
    struct Read(Vec<(usize, f64, f64)>, f64, usize, f64);
    impl Read {
        fn part(&mut self, sought: bool) -> ControlFlow<()> {
            let (_, often, withs) = self.0.last().copied().unwrap_or((0, 1.0, 0.0));
            self.1 += often - 1.0;
            self.3 += if sought { often * withs } else { 0.0 };
            if self.1 > NAMES_AGAIN || self.3 > NAMES_COMPARED { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
        }
    }
    impl Visitor for Read {
        type Break = ();
        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            // A `with` is read before the query it is of.
            let own = query.with.as_ref().map_or(0, |with| with.cte_tables.len());
            let (to_come, often, withs) = self.0.last().copied().unwrap_or((0, 1.0, 0.0));
            self.0.push((own, if to_come > 0 { 2.0 * often } else { often }, withs + own as f64));
            self.2 += own;
            if self.2 > WITHS {
                return ControlFlow::Break(());
            }
            self.part(false)
        }
        fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            self.0.pop();
            if let Some((to_come, ..)) = self.0.last_mut() {
                *to_come = to_come.saturating_sub(1);
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<()> {
            self.part(matches!(table, TableFactor::Table { .. }))
        }
        fn pre_visit_expr(&mut self, _: &Expr) -> ControlFlow<()> {
            self.part(false)
        }
    }
    let Some(query) = asked_of(statement) else { return Ok(()) };
    let mut read = Read::default();
    match query.visit(&mut read) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(()) if read.2 > WITHS => Err(DataFusionError::Plan(format!("the question is too long a chain: it has {} `with`s or more, and {WITHS} may at the most", read.2))),
        ControlFlow::Break(()) if read.3 > NAMES_COMPARED => Err(DataFusionError::Plan(format!(
            "the question names too many tables in too many `with`s: each table is looked for among all the `with`s by its name, twice as often for each `with` it stands in, and that is more than {NAMES_COMPARED:.0} names to compare. Have fewer `with`s, or name fewer tables in them"
        ))),
        ControlFlow::Break(()) => Err(DataFusionError::Plan(
            "the question has too many `with`s in one another: what is in each is read twice for the tables it names, and so what is in all of them more often than there is time for. Write them one after another, each naming those before it".into(),
        )),
    }
}

/// The question `statement` is, or asks the plan or the columns of.
fn asked_of(statement: &Statement) -> Option<&Query> {
    match statement {
        Statement::Explain(explain) => asked_of(&explain.statement),
        Statement::Statement(statement) => match statement.as_ref() {
            Sql::Query(query) => Some(query),
            Sql::Explain { statement, .. } => match statement.as_ref() {
                Sql::Query(query) => Some(query),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// Refuse a statement of a kind that is not answered, before any plan is made
/// of it or of a question in it. A question reads: a `select`, `values`, the
/// plan of one (`explain`) and the columns of one or of a table (`describe`).
pub fn asks(statement: &Statement) -> Result<()> {
    let query = |statement: &Statement| matches!(statement, Statement::Statement(statement) if matches!(statement.as_ref(), Sql::Query(_)));
    let table = matches!(statement, Statement::Statement(statement) if matches!(statement.as_ref(), Sql::ExplainTable { .. }));
    // `with a as (...) insert into ...` is a query to the parser.
    let changes = match (statement, asked_of(statement).map(|query| query.body.as_ref())) {
        (Statement::Explain(explain), _) if !query(&explain.statement) => return Err(DataFusionError::Plan(crate::PLAN_OF_A_QUERY.into())),
        (_, Some(SetExpr::Insert(changes) | SetExpr::Update(changes) | SetExpr::Delete(changes) | SetExpr::Merge(changes))) => changes.to_string(),
        (_, Some(_)) => return Ok(()),
        _ if table => return Ok(()),
        _ => statement.to_string(),
    };
    Err(DataFusionError::Plan(match changes.split_whitespace().next().unwrap_or_default().to_ascii_uppercase().as_str() {
        "SHOW" => crate::SHOW_IS_OFF.into(),
        word => format!("{word} is not answered: a question reads rows, and makes, changes and sets nothing"),
    }))
}

/// [`within`], for a question of `state`.
pub fn held_to(state: &SessionState, sql: &str) -> Result<()> {
    within(sql, dialect_of(state).as_ref())
}

/// The dialect that the questions of `state` are read by.
pub(crate) fn dialect_of(state: &SessionState) -> Box<dyn Dialect> {
    dialect_from_str(state.config_options().sql_parser.dialect.to_string()).unwrap_or_else(|| Box::new(GenericDialect {}))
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
            // The place of a value that is sent apart is a value ([`crate::values`]). A `?` stands over what is before it.
            Token::Placeholder(place) if place.starts_with('$') => value = true,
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
            "the question is too long a chain: {operators} operators stand over one another in one expression, and {OPERATORS} may at the most. One value of many is asked for with a list: a in (1, 2, 3), and so are pairs of them: (a, b) in ((1, 2), (3, 4))"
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
pub(crate) fn too_large(size: f64, room: Room, of: &str, so: &str) -> DataFusionError {
    past(format!("the question is too large to be planned: {of}, it comes to {} parts, and {} is the most. {so}", told(size), room.most(SIZE)))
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
/// another, or of more than `room` has for it, would be made of.
///
/// What a plan repeats is counted as often as it is repeated: a `with` once
/// and wherever it is named, an expression wherever its name stands in a
/// `group by`, a `having` or an `over`, the sets of a `cube`. All else is as long
/// as it is written, but for the tree a chain is. `lowered` is whether a name
/// without quotes is the same in small letters, and `tables` the columns of
/// the tables it names, by their own names, as far as they are known, and
/// `another` whether a function is called by a name that is not its own. It
/// says what the statement comes to.
pub fn measured(statement: &Statement, room: Room, lowered: bool, tables: &HashMap<String, usize>, another: &dyn Fn(&str) -> bool) -> Result<f64> {
    let Some(query) = asked_of(statement) else { return Ok(0.0) };
    let mut asked = Asked { lowered, another, written: Vec::new(), longest: 0.0, again: HashMap::new(), twice: HashSet::new(), sized: 0.0, joined: 0, known: tables, parts: vec![Part::default()], withs: Made::default(), values: HashSet::new(), typed: 0, nests: false, paired: 0.0, sets: 0.0, in_sets: 0.0 };
    let _ = query.visit(&mut asked);
    // A plan is made of every `with`, whether anything asks it or not.
    let made = asked.parts[0].made;
    let size = (made.size + asked.withs.size / ALONE).max((made.held + asked.withs.held) * KEPT);
    let made = Made { steps: made.steps.max(asked.withs.steps), size, ..made };
    if asked.typed > TYPE_LEVELS {
        return Err(DataFusionError::Plan(format!("a type is given to a function as text and has {} levels, one in another: {TYPE_LEVELS} is the most", asked.typed)));
    }
    if made.steps > STEPS as f64 {
        return Err(too_deep(made.steps));
    }
    if !room.has(asked.sets, SETS) {
        return Err(past(format!(
            "the question groups its rows by {} sets of columns, and {} is the most: a `cube` of n columns is 2 to the power of n of them. Ask for the sets that are needed with `grouping sets ((a, b), (a), ())`",
            told(asked.sets),
            room.most(SETS)
        )));
    }
    if !room.has(made.size, SIZE) && 3.5 * asked.paired * asked.paired > made.size / 2.0 {
        return Err(too_large(
            made.size,
            room,
            "with each `or` counted for all that stand over it",
            "Ask for the values of several columns with a list of them, which is flat: (a, b) in ((1, 2), (3, 4))",
        ));
    }
    if !room.has(made.size, SIZE) && asked.in_sets * KEPT > made.size / 2.0 {
        return Err(too_large(
            made.size,
            room,
            "with every column that rows are grouped by counted in each of the sets of columns",
            "Ask for fewer sets, or for sets of fewer columns among them all",
        ));
    }
    if !room.has(made.size, SIZE) {
        return Err(too_large(
            made.size,
            room,
            "with each `with` counted by itself and wherever it is named, and each expression wherever its name is",
            "Ask it in parts, name a `with` fewer times, or ask for the columns that are needed and not for all",
        ));
    }
    let joins = made.joins.max(asked.withs.joins);
    if !room.has(joins, JOINS) {
        return Err(past(format!(
            "the question runs too many joins: {} of them, with each `with` counted wherever it is named, and {} may at the most. Name a `with` that joins others fewer times, or keep what it gives in fewer steps",
            told(joins),
            room.most(JOINS)
        )));
    }
    if !room.has(asked.longest, WRITTEN) {
        return Err(past(
            "the question has functions in one another, or comparisons with `all` or `any` of a list, that each write out twice or more what is in them (`coalesce`, and one that is called by a name that is not its own, as `length` for `character_length`): that is too long to be planned. Have fewer of them in one another, or name what one gives in a `with` and ask the next of that".into(),
        ));
    }
    if !room.has(asked.sized, SIZED) {
        return Err(past(format!("a type is said to have {} values in each of its own, one list in another: {} is the most", told(asked.sized), room.most(SIZED))));
    }
    // Without a bound there is nothing to find, and no end to looking.
    let mut types = Types::new(lowered, room);
    if (asked.nests || asked.joined > JOINED) && !room.0.is_infinite() && types.query(query).is_none() {
        if !room.has(types.lists, SIZE) {
            return Err(too_large(types.lists, room, "with every list that `||` makes told by all it is made of", "Put the lists together with one call of `array_concat`"));
        }
        return Err(past(format!(
            "the question makes structs of structs, or lists or maps of them, that are too large to be planned: the types of its columns have more than {} fields in all, each counted wherever an expression has it. A struct of one column twice has twice the fields of the column, and one of two of those four times. Put each column into one struct once, or take the struct apart before it is put into the next",
            room.most(FIELDS)
        )));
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
    /// The joins that are run for it.
    joins: f64,
    /// The columns and parts that its plan holds, and of its size what the
    /// `with`s it names come to.
    held: f64,
    named: f64,
}

/// The most sets of columns that a question groups its rows by. Every row is
/// counted once in each, and each has groups of its own, for each of the
/// reader's threads: by the 16,384 sets of a `cube` of 14 columns 200,000 rows
/// held 4.5 GiB of a reader of 16 threads in 8 s, and by the 65,536 of 16
/// columns all there was of 8 GiB.
pub const SETS: f64 = 10_000.0;

/// What a part of a column that rows are grouped by counts for in every set
/// there is, beside one that a plan holds: each set names all there are, by a
/// value or by a null. `explain` of 2,400 sets of one column each, all of them
/// different, took 15 s and 8 GiB.
const SET: f64 = 3.4;

/// How many sets `by` groups rows by, and the parts of what is in them, each
/// that is said again counted once.
fn grouped_by(by: &[Expr]) -> (f64, f64) {
    let mut said: HashSet<&Expr> = HashSet::new();
    let mut sets = 1.0;
    for by in by {
        // Every choice of a cube's columns is a set, and each of `rollup` as
        // many as it is long; and each set of one is put together with each
        // of every other, and with what is no set.
        let of = match by {
            Expr::Cube(of) => {
                sets *= 2f64.powf(of.len() as f64);
                of
            }
            Expr::Rollup(of) => {
                sets *= 1.0 + of.len() as f64;
                of
            }
            Expr::GroupingSets(of) => {
                sets *= of.len().max(1) as f64;
                of
            }
            _ => {
                said.insert(by);
                continue;
            }
        };
        said.extend(of.iter().flatten());
    }
    (sets, said.into_iter().map(|one| Asked::parts_of(one).count).sum())
}

/// The joins that the set operations of `query` are run as.
fn put_together(query: &Query) -> f64 {
    let as_joins = |op: &SetOperator, quantifier: &SetQuantifier| match (op, quantifier) {
        (SetOperator::Union, SetQuantifier::All | SetQuantifier::AllByName) => 0.0,
        (SetOperator::Union, _) => MERGED,
        _ => 1.0,
    };
    let mut joins = 0.0;
    let mut bodies = vec![query.body.as_ref()];
    while let Some(body) = bodies.pop() {
        if let SetExpr::SetOperation { op, set_quantifier, left, right } = body {
            joins += as_joins(op, set_quantifier);
            bodies.extend([left.as_ref(), right.as_ref()]);
        }
    }
    joins + query.pipe_operators.iter().map(|pipe| match pipe {
        PipeOperator::Union { set_quantifier, queries } => as_joins(&SetOperator::Union, set_quantifier) * queries.len() as f64,
        PipeOperator::Intersect { queries, .. } | PipeOperator::Except { queries, .. } => queries.len() as f64,
        _ => 0.0,
    }).sum::<f64>()
}

/// How a query or a table is held by what it stands in.
#[derive(Clone, Copy, PartialEq)]
enum Held {
    /// Named in a `from`, or one of a union.
    From,
    /// Asked for a value, once for a question or for each of its rows.
    Value,
    /// Asked whether a row is among its own, as a join asks that.
    Among,
}

/// What a step counts for beside its columns: what is made for it whatever
/// it does.
pub(crate) const STEP: f64 = 20.0;

/// What a join counts for beside it, and what a subquery that gives a value.
pub(crate) const JOIN: f64 = 230.0;
pub(crate) const ASKS: f64 = 900.0;

/// The most joins a question may run, each counted wherever the `with` it is
/// in is named; an `except` or an `intersect` is one. A stream of rows takes
/// room for a batch when it begins, there is one for each of the reader's
/// threads on both sides of a join, and all of them begin at once: 1,023 joins
/// of a few rows held 0.3 GiB of a reader of 16 threads, and 2.4 GiB of one
/// that was given huge pages; and 4,095 of them 0.7 GiB of the one, and all
/// there was of the other's 8 GiB. A funnel of 40 steps, each joined to the one
/// before it and each counted, runs 780.
pub const JOINS: f64 = 1_500.0;

/// What a `union` that keeps no row twice counts for in as many joins.
const MERGED: f64 = 0.3;

/// A table, and the columns it is taken to have where that is not known.
const TABLE: Made = Made { steps: 0.0, size: STEP, columns: 32.0, joins: 0.0, held: 0.0, named: 0.0 };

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
    /// tables and subqueries it joins, and those of them in its `from`; and
    /// its windows, those of one order once.
    of: f64,
    from: f64,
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

/// What stands in an expression, as the planner writes it.
#[derive(Clone, Copy, Default)]
struct Put {
    /// In bytes.
    long: f64,
    /// Its parts; those of its functions with all in their brackets; and
    /// those once for every function around each, as in [`RECALLED`].
    parts: f64,
    called: f64,
    recalled: f64,
    /// What its `map`s count for ([`MAP`]).
    mapped: f64,
    /// Its `||`s.
    joined: usize,
}

impl Put {
    /// One more function around `parts` of it.
    fn called(&mut self, parts: f64) {
        self.recalled += self.called;
        self.called += parts;
    }
}

/// How often `a > all(b)` says `a` and `b`, and how often `any` does; that
/// of a query is a join.
fn compared(expr: &Expr) -> Option<[(*const Expr, f64); 2]> {
    let (left, right, times) = match expr {
        Expr::AllOp { left, right, compare_op } => (left, right, match compare_op {
            BinaryOperator::Eq => (3.0, 5.0),
            _ => (2.0, 4.0),
        }),
        Expr::AnyOp { left, right, compare_op, .. } => (left, right, match compare_op {
            BinaryOperator::Eq => return None,
            BinaryOperator::NotEq => (2.0, 4.0),
            _ => (1.0, 3.0),
        }),
        _ => return None,
    };
    (!matches!(**right, Expr::Subquery(_))).then(|| [(std::ptr::from_ref(&**left), times.0), (std::ptr::from_ref(&**right), times.1)])
}

/// A statement that is measured.
struct Asked<'a> {
    lowered: bool,
    another: &'a dyn Fn(&str) -> bool,
    /// How long what is in each expression that is being gone through is
    /// written, and the longest of any.
    written: Vec<Put>,
    longest: f64,
    /// How often an expression is said where it stands in another.
    again: HashMap<*const Expr, f64>,
    /// Those that are written twice, and are a part of it once until then.
    twice: HashSet<*const Expr>,
    /// The values one of a type has by what the type says.
    sized: f64,
    /// The `||`s of the longest expression.
    joined: usize,
    known: &'a HashMap<String, usize>,
    parts: Vec<Part>,
    /// The `with`s together.
    withs: Made,
    /// The queries that are asked for a value where they stand.
    values: HashSet<*const Query>,
    /// The levels of a type given as text.
    typed: usize,
    /// Whether anything puts more than one value into one.
    nests: bool,
    /// The `or`s of values that more than one column has at once: `a = 1 and
    /// b = 2 or a = 3 and b = 4`.
    paired: f64,
    /// The sets of columns that rows are grouped by, by [`SETS`].
    sets: f64,
    /// What they hold, each every column of all of them ([`SET`]).
    in_sets: f64,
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
    fn holds(&mut self, made: Made, held: Held) {
        let part = self.part();
        part.of += 1.0;
        part.from += f64::from(u8::from(held == Held::From));
        part.made.joins += made.joins;
        if part.select && (held == Held::Among || held == Held::From && part.from > 1.0) {
            part.made.joins += 1.0;
            part.made.size += JOIN;
        } else if part.select && held == Held::Value {
            part.made.size += ASKS;
        }
        part.made.steps = part.made.steps.max(made.steps);
        part.made.size += made.size;
        part.made.named += made.named;
        part.made.held += made.held;
        if part.select {
            part.made.held += (NODE + made.columns) / 2.0;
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

    /// The most levels of the type that `function` is given as text, and the
    /// most values that one of it has by the lengths the type says.
    fn levels_of(function: &Function) -> (usize, f64) {
        // The type is the last of them: the text of another is a value.
        let FunctionArguments::List(list) = &function.args else { return (0, 0.0) };
        let Some(of_type) = list.args.last() else { return (0, 0.0) };
        struct Texts(usize, f64);
        impl Visitor for Texts {
            type Break = ();
            fn pre_visit_value(&mut self, value: &datafusion::sql::sqlparser::ast::ValueWithSpan) -> ControlFlow<()> {
                let (mut open, mut most) = (0usize, 0);
                if let Value::Number(..) | Value::Boolean(_) | Value::Null = value.value {
                    return ControlFlow::Continue(());
                }
                let text = value.value.clone().into_string().unwrap_or_default();
                let lengths = ["FixedSizeList(", "FixedSizeBinary("].iter().flat_map(|of| text.split(of).skip(1));
                let values = lengths.map(|after| after.trim_start().split(|letter: char| !letter.is_ascii_digit()).next().and_then(|length| length.parse::<f64>().ok()).unwrap_or(1.0));
                self.1 = self.1.max(values.product());
                for byte in text.bytes() {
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
        let mut texts = Texts(0, 0.0);
        let _ = of_type.visit(&mut texts);
        (texts.0, texts.1)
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
        made.held += over * (NODE + made.columns);
        // Each table that is joined so has its columns beside those before.
        let joins = query.pipe_operators.iter().filter(|pipe| matches!(pipe, PipeOperator::Join(_))).count() as f64;
        made.size += joins * (joins + 1.0) * made.columns + joins * JOIN;
        made.joins += joins + put_together(query);
        made.columns *= joins + 1.0;
        if let SetExpr::Values(values) = query.body.as_ref() {
            made.columns = made.columns.max(values.rows.first().map_or(0, |row| row.len()) as f64);
        }
        match self.part().to_come.pop() {
            Some(name) => {
                self.withs.steps = self.withs.steps.max(made.steps);
                self.withs.size += made.size - made.named;
                self.withs.held += made.held;
                self.withs.joins = self.withs.joins.max(made.joins);
                self.part().withs.insert(name, Made { named: made.size, ..made });
            }
            None => {
                let held = if self.values.remove(&std::ptr::from_ref(query)) { Held::Value } else if self.part().depth > 0.0 { Held::Among } else { Held::From };
                self.holds(made, held);
            }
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
                let (sets, parts) = grouped_by(by);
                if sets > 1.0 {
                    // Each set names each of them, by a value or by a null.
                    part.made.size += 2.0 * sets * parts;
                    part.made.held += SET * sets * parts;
                    self.sets += sets;
                    self.in_sets += SET * sets * parts;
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
        made.held += NODE + made.columns;
        // What is grouped by is looked for among all that is, and so is
        // each column of what was grouped.
        if part.calls || part.grouped > 0.0 {
            made.size += part.grouped * part.grouped / 8.0 + made.columns * made.columns / 40.0;
        }
        self.holds(made, Held::From);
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
        self.holds(made, Held::From);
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
        self.written.push(Put::default());
        self.again.extend(compared(expr).into_iter().flatten());
        self.twice.extend(tested(expr));
        self.paired += f64::from(matches!(expr, Expr::BinaryOp { op: BinaryOperator::Or, right, .. } if several(right)));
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
        part.made.held += 1.0;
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
            part.made.held += written.count;
        }
        let nests = matches!(expr, Expr::Struct { .. } | Expr::Tuple(_) | Expr::Dictionary(_) | Expr::Map(_));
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
                    let (levels, values) = Self::levels_of(function);
                    (self.typed, self.sized) = (self.typed.max(levels), self.sized.max(values));
                }
                self.nests |= function.name.0.last().and_then(|name| name.as_ident()).is_some_and(|name| ADDS.iter().any(|adds| name.value.eq_ignore_ascii_case(adds)));
            }
            Expr::Subquery(query) => _ = self.values.insert(std::ptr::from_ref(&**query)),
            _ => self.nests |= nests,
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let part = self.part();
        part.depth -= 1.0;
        if part.depth == 0.0 && part.writes.contains(&std::ptr::from_ref(expr)) {
            part.writing = false;
        }
        let mut put = self.written.pop().unwrap_or_default();
        put.long += 10.0;
        put.parts += 1.0;
        match expr {
            Expr::Function(function) => {
                let name = function.name.0.last().and_then(|name| name.as_ident()).map(|name| name.value.as_str()).unwrap_or_default();
                put.long = 10.0 + put.long * if (self.another)(name) { 2.0 } else { 1.0 };
                put.called(put.parts);
                if name.eq_ignore_ascii_case("map") {
                    put.mapped = 2.0 * put.mapped + MAP;
                }
            }
            Expr::AtTimeZone { .. } | Expr::Extract { .. } | Expr::Ceil { .. } | Expr::Floor { .. } | Expr::Position { .. } | Expr::Substring { .. } | Expr::Trim { .. } | Expr::Overlay { .. } => put.called(put.parts),
            // Each of `a[1][2]` is one of what is before it.
            Expr::CompoundFieldAccess { access_chain, .. } => {
                let chain = access_chain.len() as f64;
                access_chain.iter().enumerate().for_each(|(at, _)| put.called(put.parts * (at + 1) as f64 / chain));
            }
            Expr::AllOp { .. } | Expr::AnyOp { .. } => put.long += COMPARED,
            Expr::BinaryOp { op: BinaryOperator::StringConcat, .. } => put.joined += 1,
            Expr::Cast { data_type, .. } => self.sized = self.sized.max(sized(data_type)),
            _ => {}
        }
        let times = self.again.remove(&std::ptr::from_ref(expr)).unwrap_or(1.0);
        put.long *= if self.twice.remove(&std::ptr::from_ref(expr)) { 2.0 } else { 1.0 };
        match self.written.last_mut() {
            Some(over) => {
                over.long += times * put.long;
                over.parts += times * put.parts;
                over.called += times * put.called;
                over.recalled += times * put.recalled;
                over.mapped += times * put.mapped;
                over.joined += put.joined;
            }
            None => {
                self.longest += put.long;
                self.joined = self.joined.max(put.joined);
                self.part().made.size += put.recalled * RECALLED + put.mapped;
            }
        }
        ControlFlow::Continue(())
    }
}

/// The arguments of a `coalesce` that the planner writes twice: it makes a
/// `case` of it that asks of each whether it is null and then gives it. The
/// last is given as it is, so that a chain of them where each stands last in
/// the one before, a value and what to take where there is none, is as long as
/// it is asked.
fn tested(expr: &Expr) -> Vec<*const Expr> {
    let Expr::Function(Function { name, args: FunctionArguments::List(list), .. }) = expr else { return Vec::new() };
    if !name.0.last().and_then(|name| name.as_ident()).is_some_and(|name| DEFAULTS.iter().any(|one| name.value.eq_ignore_ascii_case(one))) {
        return Vec::new();
    }
    let but_last = list.args.iter().rev().skip(1);
    but_last.filter_map(|arg| match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(std::ptr::from_ref(expr)),
        _ => None,
    }).collect()
}

/// Whether `expr` says of more than one thing what each is: `a = 1 and b = 2`.
fn several(expr: &Expr) -> bool {
    let is = |expr: &Expr| matches!(expr, Expr::BinaryOp { op: BinaryOperator::Eq, .. });
    let mut expr = expr;
    let mut ands = 0;
    loop {
        match expr {
            Expr::Nested(within) => expr = within,
            Expr::BinaryOp { left, op: BinaryOperator::And, right } if is(right) => (expr, ands) = (left, ands + 1),
            _ => return ands > 0 && is(expr),
        }
    }
}

/// The functions that give the first of their arguments that is no null.
const DEFAULTS: [&str; 3] = ["coalesce", "nvl", "ifnull"];

/// The `||`s in an expression past which it is asked whether they are of
/// lists: of texts, two thousand are planned in no time.
const JOINED: usize = 100;

/// The values that one of a type has where the type says their number, as
/// `int[2][3]` does.
fn sized(of: &DataType) -> f64 {
    match of {
        DataType::Array(ArrayElemTypeDef::SquareBracket(of, length)) => length.map_or(1.0, |length| length as f64) * sized(of),
        DataType::Array(ArrayElemTypeDef::AngleBracket(of) | ArrayElemTypeDef::Parenthesis(of)) => sized(of),
        _ => 1.0,
    }
}

/// The functions that put more than one of their arguments into what they
/// give, by which types grow. Every other gives no more fields than its
/// arguments have once they are made one type, and a few of its own: a test
/// asks that of all there are.
const ADDS: [&str; 7] = ["struct", "row", "named_struct", "map", "make_map", "arrays_zip", "list_zip"];

/// What the text says of a type: how many fields it has within it, and which,
/// as far as they are taken apart again.
#[derive(Clone, Debug)]
enum Type {
    /// So many at the most. A value that is no struct, list or map has none.
    Of(f64),
    Struct(Rc<Vec<(Rc<str>, Type)>>, f64),
    List(Rc<Type>, f64),
    Map(Rc<(Type, Type)>, f64),
}

const PLAIN: Type = Type::Of(0.0);

impl Type {
    fn fields(&self) -> f64 {
        match self {
            Type::Of(fields) | Type::Struct(_, fields) | Type::List(_, fields) | Type::Map(_, fields) => *fields,
        }
    }

    fn list(of: Type) -> Type {
        let fields = 1.0 + of.fields();
        Type::List(Rc::new(of), fields)
    }

    fn map(key: Type, value: Type) -> Type {
        let fields = 3.0 + key.fields() + value.fields();
        Type::Map(Rc::new((key, value)), fields)
    }

    fn of(fields: impl Iterator<Item = (Rc<str>, Type)>) -> Type {
        let of: Vec<(Rc<str>, Type)> = fields.collect();
        let fields = of.iter().map(|(_, of)| 1.0 + of.fields()).sum();
        Type::Struct(Rc::new(of), fields)
    }

    /// The type both this and `other` are made, where one is asked for: a
    /// struct of `(large, null)` and one of `(null, large)` are together one of
    /// `(large, large)`.
    fn with(&self, other: &Type) -> Type {
        match (self, other) {
            (Type::Of(0.0), of) | (of, Type::Of(0.0)) => of.clone(),
            (Type::List(one, _), Type::List(two, _)) if Rc::ptr_eq(one, two) => self.clone(),
            (Type::Struct(one, _), Type::Struct(two, _)) if Rc::ptr_eq(one, two) => self.clone(),
            (Type::List(one, _), Type::List(two, _)) => Type::list(one.with(two)),
            (Type::Map(one, _), Type::Map(two, _)) => Type::map(one.0.with(&two.0), one.1.with(&two.1)),
            (Type::Struct(one, _), Type::Struct(two, _)) if one.len() == two.len() => {
                // By their names where those are the same, and else by place.
                let named: HashMap<&str, &Type> = two.iter().map(|(name, of)| (name.as_ref(), of)).collect();
                let same = one.iter().all(|(name, _)| named.contains_key(name.as_ref()));
                Type::of(one.iter().zip(two.iter()).map(|((name, of), (_, beside))| (name.clone(), of.with(if same { named[name.as_ref()] } else { beside }))))
            }
            // One more for a list of such.
            (Type::List(of, _), one) | (one, Type::List(of, _)) => Type::list(of.with(one)),
            (one, two) => Type::Of(one.fields() + two.fields()),
        }
    }

    /// One value of a list, or of a map.
    fn element(&self) -> Type {
        match self {
            Type::List(of, _) => (**of).clone(),
            Type::Map(of, _) => of.1.clone(),
            of => Type::Of(of.fields()),
        }
    }

    fn field(&self, name: &str) -> Type {
        match self {
            Type::Struct(of, fields) => of.iter().find(|(named, _)| **named == *name).map_or(Type::Of(*fields), |(_, of)| of.clone()),
            of => of.element(),
        }
    }

    /// As one of so many fields, of which no more is known.
    fn blurred(self) -> Type {
        Type::Of(self.fields())
    }
}

/// What the function `name` gives of `given`: the types of its arguments, with
/// the text of each that is one.
fn called(name: &str, given: &[(Option<Rc<str>>, Type)]) -> Type {
    let at = |at: usize| given.get(at).map_or(PLAIN, |(_, of)| of.clone());
    let all = || given.iter().fold(PLAIN, |all, (_, of)| all.with(of));
    match name {
        "struct" | "row" => Type::of(given.iter().enumerate().map(|(at, (_, of))| (format!("c{at}").into(), of.clone()))),
        "named_struct" => Type::of(given.chunks(2).map(|pair| (pair[0].0.clone().unwrap_or_default(), pair.last().map_or(PLAIN, |(_, of)| of.clone())))),
        "map" if given.len() == 2 => Type::map(at(0).element(), at(1).element()),
        "map" | "make_map" => {
            let each = |from: usize| given.iter().skip(from).step_by(2).fold(PLAIN, |all, (_, of)| all.with(of));
            Type::map(each(0), each(1))
        }
        "arrays_zip" | "list_zip" => Type::list(Type::of(given.iter().enumerate().map(|(at, (_, of))| ((at + 1).to_string().into(), of.element())))),
        "make_array" | "make_list" => Type::list(all()),
        "array_agg" => Type::list(at(0)),
        "array_element" | "array_extract" | "list_element" | "list_extract" => at(0).element(),
        "get_field" => given.iter().skip(1).fold(at(0), |of, (name, _)| name.as_ref().map_or_else(|| of.element(), |name| of.field(name))),
        "count" | "row_number" | "rank" | "dense_rank" => PLAIN,
        // One of them, whichever: all are made one type.
        "coalesce" | "nvl" | "ifnull" | "nullif" | "nvl2" | "greatest" | "least" | "min" | "max" | "first_value" | "last_value" | "nth_value" | "any_value" | "lag" | "lead" => all(),
        _ => all().blurred(),
    }
}

/// The columns of a query, as far as they are known: those of a table are
/// plain, and not among them.
#[derive(Default)]
struct Columns {
    /// By name, and `None` where that is what the planner calls an expression.
    of: Vec<(Option<Rc<str>>, Type)>,
    at: HashMap<Rc<str>, usize>,
    /// The fields of the widest of those without a name.
    unnamed: f64,
}

impl Columns {
    fn add(&mut self, name: Option<Rc<str>>, of: Type) {
        match &name {
            Some(name) => _ = self.at.entry(name.clone()).or_insert(self.of.len()),
            None => self.unnamed = self.unnamed.max(of.fields()),
        }
        self.of.push((name, of));
    }

    fn named(&self, name: &str) -> Option<&Type> {
        self.at.get(name).map(|at| &self.of[*at].1)
    }
}

/// A table, `with` or subquery of a `from`, or the columns a `select` gives.
struct Source {
    name: Option<String>,
    columns: Rc<Columns>,
}

/// The types a question's columns have, as far as its text tells them, gone
/// through as the planner goes: each `with` once, and its columns known where
/// it is named. Whatever finds more than [`FIELDS`] gives none.
struct Types {
    lowered: bool,
    room: Room,
    withs: Vec<(String, Rc<Columns>)>,
    /// What a name may be of, by the selects it stands in, the outermost first.
    sources: Vec<Vec<Source>>,
    fields: f64,
    /// The lists that `||` has put into the expression that was gone through
    /// last, and what all of them come to as [`SIZE`] is counted.
    put: f64,
    lists: f64,
}

impl Types {
    fn new(lowered: bool, room: Room) -> Types {
        Types { lowered, room, withs: Vec::new(), sources: Vec::new(), fields: 0.0, put: 0.0, lists: 0.0 }
    }

    fn name(&self, ident: &Ident) -> String {
        if self.lowered && ident.quote_style.is_none() { ident.value.to_ascii_lowercase() } else { ident.value.clone() }
    }

    fn counted(&mut self, of: Type) -> Option<Type> {
        self.fields += of.fields();
        self.room.has(self.fields, FIELDS).then_some(of)
    }

    fn query(&mut self, query: &Query) -> Option<Rc<Columns>> {
        let withs = self.withs.len();
        for with in query.with.iter().flat_map(|with| &with.cte_tables) {
            let made = self.query(&with.query)?;
            let (name, made) = (self.name(&with.alias.name), self.renamed(made, &with.alias));
            self.withs.push((name, made));
        }
        let mut made = match query.body.as_ref() {
            SetExpr::Select(select) => self.select(select, query.order_by.as_ref())?,
            body => {
                let made = self.set(body)?;
                self.over(&made, |types| types.ordered(query.order_by.as_ref()))?;
                made
            }
        };
        for pipe in &query.pipe_operators {
            made = self.piped(made, pipe)?;
        }
        self.withs.truncate(withs);
        Some(made)
    }

    /// `asks`, of the columns `made`.
    fn over<T>(&mut self, made: &Rc<Columns>, asks: impl FnOnce(&mut Types) -> Option<T>) -> Option<T> {
        self.sources.push(vec![Source { name: None, columns: made.clone() }]);
        let asked = asks(self);
        self.sources.pop();
        asked
    }

    /// `t(a, b)`: the first columns by other names.
    fn renamed(&self, made: Rc<Columns>, alias: &TableAlias) -> Rc<Columns> {
        if alias.columns.is_empty() {
            return made;
        }
        let mut renamed = Columns::default();
        for (at, (name, of)) in made.of.iter().enumerate() {
            renamed.add(alias.columns.get(at).map(|column| self.name(&column.name).into()).or_else(|| name.clone()), of.clone());
        }
        Rc::new(renamed)
    }

    fn set(&mut self, body: &SetExpr) -> Option<Rc<Columns>> {
        match body {
            SetExpr::Select(select) => self.select(select, None),
            SetExpr::Query(query) => self.query(query),
            SetExpr::SetOperation { left, right, .. } => {
                let (left, right) = (self.set(left)?, self.set(right)?);
                self.put_together(&left, &right)
            }
            SetExpr::Values(values) => {
                let mut of: Vec<Type> = Vec::new();
                for row in &values.rows {
                    for (at, value) in row.iter().enumerate() {
                        let value = self.expr(value)?;
                        match of.get_mut(at) {
                            Some(of) if value.fields() == 0.0 => _ = of,
                            Some(of) => *of = self.counted(of.with(&value))?,
                            None => of.push(value),
                        }
                    }
                }
                let mut made = Columns::default();
                of.into_iter().enumerate().for_each(|(at, of)| made.add(Some(format!("column{}", at + 1).into()), of));
                Some(Rc::new(made))
            }
            _ => Some(Rc::default()),
        }
    }

    fn put_together(&mut self, one: &Columns, other: &Columns) -> Option<Rc<Columns>> {
        let mut made = Columns::default();
        for (at, (name, of)) in one.of.iter().enumerate() {
            let of = other.of.get(at).map_or_else(|| of.clone(), |(_, other)| of.with(other));
            made.add(name.clone(), self.counted(of)?);
        }
        Some(Rc::new(made))
    }

    fn select(&mut self, select: &Select, order: Option<&OrderBy>) -> Option<Rc<Columns>> {
        self.sources.push(Vec::new());
        for from in &select.from {
            self.joined(from)?;
        }
        let mut made = Columns::default();
        for item in &select.projection {
            self.item(item, &mut made)?;
        }
        // `from t`, which does not say what it selects, selects all.
        if select.projection.is_empty() {
            self.every(None, None, &mut made)?;
        }
        let made = Rc::new(made);
        // What is grouped, kept and ordered by may be named as it is selected.
        self.sources.last_mut()?.push(Source { name: None, columns: made.clone() });
        for expr in select.selection.iter().chain(&select.having).chain(&select.qualify) {
            self.expr(expr)?;
        }
        if let GroupByExpr::Expressions(by, _) = &select.group_by {
            self.each(by)?;
        }
        if let Some(Distinct::On(on)) = &select.distinct {
            self.each(on)?;
        }
        for window in &select.named_window {
            if let NamedWindowExpr::WindowSpec(spec) = &window.1 {
                self.window(spec)?;
            }
        }
        self.ordered(order)?;
        self.sources.pop();
        Some(made)
    }

    fn item(&mut self, item: &SelectItem, made: &mut Columns) -> Option<()> {
        match item {
            SelectItem::UnnamedExpr(expr) => {
                let of = self.expr(expr)?;
                let name = match expr {
                    Expr::Identifier(name) => Some(name),
                    // `t.a`, and not a field of `t`.
                    Expr::CompoundIdentifier(names) if names.len() == 2 && self.sources.last()?.iter().any(|source| source.name.as_ref() == Some(&self.name(&names[0]))) => names.last(),
                    _ => None,
                };
                made.add(name.map(|name| self.name(name).into()), of);
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let of = self.expr(expr)?;
                made.add(Some(self.name(alias).into()), of);
            }
            SelectItem::ExprWithAliases { expr, aliases } => {
                let of = self.expr(expr)?;
                aliases.iter().for_each(|alias| made.add(Some(self.name(alias).into()), of.clone()));
            }
            SelectItem::Wildcard(options) => self.every(None, Some(options), made)?,
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), options) => {
                let name = name.0.last().and_then(|name| name.as_ident()).map(|name| self.name(name));
                self.every(name, Some(options), made)?;
            }
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(expr), _) => {
                let of = self.expr(expr)?;
                made.add(None, of);
            }
        }
        Some(())
    }

    /// Every column there is, or of what is called `name`, but for those that
    /// `options` leave out.
    fn every(&mut self, name: Option<String>, options: Option<&WildcardAdditionalOptions>, made: &mut Columns) -> Option<()> {
        let sources = self.sources.last()?;
        let known = name.is_some() && sources.iter().any(|source| source.name == name);
        let sources: Vec<Rc<Columns>> = sources.iter().filter(|source| !known || source.name == name).map(|source| source.columns.clone()).collect();
        let mut but: HashSet<String> = HashSet::new();
        if let Some(options) = options {
            match &options.opt_exclude {
                Some(ExcludeSelectItem::Single(name)) => but.extend(name.0.last().and_then(|name| name.as_ident()).map(|name| self.name(name))),
                Some(ExcludeSelectItem::Multiple(names)) => but.extend(names.iter().filter_map(|name| name.0.last()?.as_ident()).map(|name| self.name(name))),
                None => {}
            }
            if let Some(except) = &options.opt_except {
                but.extend(std::iter::once(&except.first_element).chain(&except.additional_elements).map(|name| self.name(name)));
            }
            for replaced in options.opt_replace.iter().flat_map(|replace| &replace.items) {
                let (name, of) = (self.name(&replaced.column_name), self.expr(&replaced.expr)?);
                made.add(Some(name.as_str().into()), of);
                but.insert(name);
            }
        }
        for (name, of) in sources.iter().flat_map(|columns| &columns.of) {
            if !name.as_ref().is_some_and(|name| but.contains(name.as_ref())) {
                made.add(name.clone(), self.counted(of.clone())?);
            }
        }
        Some(())
    }

    fn joined(&mut self, from: &TableWithJoins) -> Option<()> {
        self.source(&from.relation)?;
        for join in &from.joins {
            self.source(&join.relation)?;
            let on = match &join.join_operator {
                JoinOperator::Join(on) | JoinOperator::Inner(on) | JoinOperator::Left(on) | JoinOperator::LeftOuter(on) | JoinOperator::Right(on) | JoinOperator::RightOuter(on) | JoinOperator::FullOuter(on) | JoinOperator::CrossJoin(on) => Some(on),
                JoinOperator::Semi(on) | JoinOperator::LeftSemi(on) | JoinOperator::RightSemi(on) | JoinOperator::Anti(on) | JoinOperator::LeftAnti(on) | JoinOperator::RightAnti(on) | JoinOperator::StraightJoin(on) => Some(on),
                JoinOperator::AsOf { match_condition, constraint } => {
                    self.expr(match_condition)?;
                    Some(constraint)
                }
                _ => None,
            };
            if let Some(JoinConstraint::On(on)) = on {
                self.expr(on)?;
            }
        }
        Some(())
    }

    fn source(&mut self, table: &TableFactor) -> Option<()> {
        let mut own = None;
        let (columns, alias) = match table {
            TableFactor::Table { name, alias, .. } => {
                let names: Vec<String> = name.0.iter().filter_map(|name| name.as_ident()).map(|name| self.name(name)).collect();
                let called = names.join(".");
                own = names.last().cloned();
                (self.withs.iter().rev().find(|(with, _)| *with == called).map(|(_, columns)| columns.clone()).unwrap_or_default(), alias)
            }
            TableFactor::Derived { subquery, alias, .. } => (self.query(subquery)?, alias),
            TableFactor::NestedJoin { table_with_joins, alias } => {
                let from = self.sources.last()?.len();
                self.joined(table_with_joins)?;
                if alias.is_none() {
                    return Some(());
                }
                let mut all = Columns::default();
                for source in self.sources.last_mut()?.drain(from..) {
                    source.columns.of.iter().for_each(|(name, of)| all.add(name.clone(), of.clone()));
                }
                (Rc::new(all), alias)
            }
            TableFactor::UNNEST { array_exprs, alias, .. } => {
                let mut rows = Columns::default();
                for of in array_exprs {
                    let of = self.expr(of)?.element();
                    rows.add(None, of);
                }
                (Rc::new(rows), alias)
            }
            TableFactor::Function { args, alias, .. } => {
                let mut rows = Columns::default();
                for (_, of) in self.given(args, false)? {
                    rows.add(None, of.blurred());
                }
                (Rc::new(rows), alias)
            }
            _ => return Some(()),
        };
        let name = alias.as_ref().map(|alias| self.name(&alias.name)).or(own);
        let columns = alias.as_ref().map_or(columns.clone(), |alias| self.renamed(columns, alias));
        self.sources.last_mut()?.push(Source { name, columns });
        Some(())
    }

    fn piped(&mut self, made: Rc<Columns>, pipe: &PipeOperator) -> Option<Rc<Columns>> {
        let from = made.clone();
        self.over(&from, |types| {
            let mut next = Columns::default();
            match pipe {
                PipeOperator::Where { expr } => _ = types.expr(expr)?,
                PipeOperator::OrderBy { exprs } => types.order(exprs)?,
                PipeOperator::Select { exprs } | PipeOperator::Extend { exprs } => {
                    if let PipeOperator::Extend { .. } = pipe {
                        types.every(None, None, &mut next)?;
                    }
                    for item in exprs {
                        types.item(item, &mut next)?;
                    }
                    return Some(Rc::new(next));
                }
                PipeOperator::Aggregate { full_table_exprs, group_by_expr } => {
                    for item in group_by_expr.iter().chain(full_table_exprs) {
                        let of = types.expr(&item.expr.expr)?;
                        let name = item.expr.alias.as_ref().or(match &item.expr.expr {
                            Expr::Identifier(name) => Some(name),
                            _ => None,
                        });
                        next.add(name.map(|name| types.name(name).into()), of);
                    }
                    return Some(Rc::new(next));
                }
                PipeOperator::Union { queries, .. } | PipeOperator::Intersect { queries, .. } | PipeOperator::Except { queries, .. } => {
                    let mut all = made;
                    for query in queries {
                        let other = types.query(query)?;
                        all = types.put_together(&all, &other)?;
                    }
                    return Some(all);
                }
                PipeOperator::Join(join) => {
                    types.joined(&TableWithJoins { relation: join.relation.clone(), joins: Vec::new() })?;
                    types.every(None, None, &mut next)?;
                    return Some(Rc::new(next));
                }
                _ => {}
            }
            Some(made)
        })
    }

    fn ordered(&mut self, by: Option<&OrderBy>) -> Option<()> {
        match by.map(|by| &by.kind) {
            Some(OrderByKind::Expressions(by)) => self.order(by),
            _ => Some(()),
        }
    }

    fn order(&mut self, by: &[OrderByExpr]) -> Option<()> {
        by.iter().try_for_each(|by| self.expr(&by.expr).map(|_| ()))
    }

    fn window(&mut self, spec: &WindowSpec) -> Option<()> {
        self.each(&spec.partition_by)?;
        self.order(&spec.order_by)
    }

    fn each<'e>(&mut self, exprs: impl IntoIterator<Item = &'e Expr>) -> Option<()> {
        exprs.into_iter().try_for_each(|expr| self.expr(expr).map(|_| ()))
    }

    /// All of `exprs`, once they are made one type.
    fn one_of<'e>(&mut self, exprs: impl IntoIterator<Item = &'e Expr>) -> Option<Type> {
        let mut all = PLAIN;
        for expr in exprs {
            let of = self.expr(expr)?;
            if of.fields() > 0.0 {
                all = self.counted(all.with(&of))?;
            }
        }
        Some(all)
    }

    /// What a column of `name` is, or a field of one: the widest there is of
    /// the name, or where none is known to have it, of those whose names are
    /// not.
    fn column(&self, names: &[Ident]) -> Type {
        let names: Vec<String> = names.iter().map(|name| self.name(name)).collect();
        let mut unnamed = 0f64;
        for sources in self.sources.iter().rev() {
            let mut found: Option<Type> = None;
            for source in sources {
                unnamed = unnamed.max(source.columns.unnamed);
                // `t.a.b` is a field of a column of `t`, and `a.b` of one of
                // any; and what is before a `|>` may be called by a name.
                for from in 0..names.len() {
                    if let Some(of) = source.columns.named(&names[from]) {
                        let of = names[from + 1..].iter().fold(of.clone(), |of, field| of.field(field));
                        found = Some(found.filter(|found| found.fields() > of.fields()).unwrap_or(of));
                    }
                }
            }
            if let Some(found) = found {
                return found;
            }
        }
        Type::Of(unnamed)
    }

    /// The types of a function's arguments. `count` is of `*`, which is no
    /// argument.
    fn given(&mut self, args: &[FunctionArg], count: bool) -> Option<Vec<(Option<Rc<str>>, Type)>> {
        let mut given = Vec::with_capacity(args.len());
        for arg in args {
            let (FunctionArg::Named { arg, .. } | FunctionArg::ExprNamed { arg, .. } | FunctionArg::Unnamed(arg)) = arg;
            match arg {
                FunctionArgExpr::Expr(expr) => {
                    let text = match expr {
                        Expr::Value(value) => value.value.clone().into_string().map(|text| text.as_str().into()),
                        _ => None,
                    };
                    given.push((text, self.expr(expr)?));
                }
                _ if count => {}
                _ => {
                    let mut all = Columns::default();
                    self.every(None, None, &mut all)?;
                    given.extend(all.of);
                }
            }
        }
        Some(given)
    }

    fn function(&mut self, function: &Function) -> Option<Type> {
        let name = function.name.0.last().and_then(|name| name.as_ident()).map(|name| name.value.to_ascii_lowercase()).unwrap_or_default();
        let given = match &function.args {
            FunctionArguments::List(list) => {
                for clause in &list.clauses {
                    match clause {
                        FunctionArgumentClause::OrderBy(by) => self.order(by)?,
                        FunctionArgumentClause::Where(expr) | FunctionArgumentClause::Limit(expr) => _ = self.expr(expr)?,
                        _ => {}
                    }
                }
                self.given(&list.args, name == "count")?
            }
            FunctionArguments::Subquery(query) => {
                self.query(query)?;
                Default::default()
            }
            FunctionArguments::None => Default::default(),
        };
        self.order(&function.within_group)?;
        self.each(function.filter.as_deref())?;
        if let Some(WindowType::WindowSpec(spec)) = &function.over {
            self.window(spec)?;
        }
        self.counted(called(&name, &given))
    }

    /// The type of `expr`, with those of all that stands in it counted.
    fn expr(&mut self, expr: &Expr) -> Option<Type> {
        let of = match expr {
            Expr::Value(_) | Expr::TypedString(_) | Expr::Wildcard(_) | Expr::QualifiedWildcard(..) => return Some(PLAIN),
            Expr::Identifier(name) => {
                self.put = 0.0;
                self.column(std::slice::from_ref(name))
            }
            Expr::CompoundIdentifier(names) => {
                self.put = 0.0;
                self.column(names)
            }
            Expr::CompoundFieldAccess { root, access_chain } => {
                let mut of = self.expr(root)?;
                for access in access_chain {
                    of = match access {
                        AccessExpr::Dot(Expr::Identifier(name)) => of.field(&self.name(name)),
                        AccessExpr::Dot(_) => of.blurred(),
                        AccessExpr::Subscript(Subscript::Index { index: Expr::Value(value) }) => match value.value.clone().into_string() {
                            Some(name) => of.field(&name),
                            None => of.element(),
                        },
                        AccessExpr::Subscript(Subscript::Index { index }) => {
                            self.expr(index)?;
                            // By what is worked out it may be a map's value.
                            of.element()
                        }
                        AccessExpr::Subscript(Subscript::Slice { lower_bound, upper_bound, stride }) => {
                            self.each(lower_bound.iter().chain(upper_bound).chain(stride))?;
                            of
                        }
                    };
                }
                of
            }
            Expr::Nested(expr) | Expr::Named { expr, .. } | Expr::UnaryOp { expr, .. } | Expr::Collate { expr, .. } | Expr::OuterJoin(expr) | Expr::Prior(expr) | Expr::JsonAccess { value: expr, .. } | Expr::Prefixed { value: expr, .. } => return self.expr(expr),
            Expr::IsFalse(expr) | Expr::IsNotFalse(expr) | Expr::IsTrue(expr) | Expr::IsNotTrue(expr) | Expr::IsNull(expr) | Expr::IsNotNull(expr) | Expr::IsUnknown(expr) | Expr::IsNotUnknown(expr) | Expr::IsJson { expr, .. } | Expr::IsNormalized { expr, .. } => {
                self.expr(expr)?;
                PLAIN
            }
            Expr::Extract { expr, .. } | Expr::Ceil { expr, .. } | Expr::Floor { expr, .. } => {
                self.expr(expr)?;
                PLAIN
            }
            Expr::Interval(interval) => {
                self.expr(&interval.value)?;
                PLAIN
            }
            Expr::Cast { expr, data_type, .. } => {
                self.expr(expr)?;
                typed(data_type)
            }
            Expr::Convert { expr, data_type, styles, .. } => {
                self.each(std::iter::once(&**expr).chain(styles))?;
                data_type.as_ref().map_or(PLAIN, typed)
            }
            Expr::BinaryOp { left, right, op: BinaryOperator::StringConcat } => {
                let left = self.expr(left)?;
                let put = self.put;
                let right = self.expr(right)?;
                let of = left.with(&right);
                if let Type::List(..) = of {
                    self.put = put.max(self.put) + 1.0;
                    self.lists += 0.66 * self.put * self.put;
                    if !self.room.has(self.lists, SIZE) {
                        return None;
                    }
                }
                of
            }
            // What `->` takes is of a map's type.
            Expr::BinaryOp { left, right, op } => {
                use BinaryOperator::{And, Divide, Eq, Gt, GtEq, Lt, LtEq, Minus, Modulo, Multiply, NotEq, Or, Plus, Spaceship, Xor};
                let (left, right) = (self.expr(left)?, self.expr(right)?);
                match op {
                    Eq | NotEq | Spaceship | Lt | LtEq | Gt | GtEq | And | Or | Xor | Plus | Minus | Multiply | Divide | Modulo => PLAIN,
                    _ if left.fields() + right.fields() == 0.0 => PLAIN,
                    _ => left.with(&right).blurred(),
                }
            }
            Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) | Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
                self.each([&**left, right])?;
                PLAIN
            }
            Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } | Expr::SimilarTo { expr, pattern, .. } | Expr::RLike { expr, pattern, .. } => {
                self.each([&**expr, pattern])?;
                PLAIN
            }
            Expr::AtTimeZone { timestamp, time_zone } => {
                self.each([&**timestamp, time_zone])?;
                PLAIN
            }
            Expr::Position { expr, r#in } => {
                self.each([&**expr, r#in])?;
                PLAIN
            }
            Expr::Between { expr, low, high, .. } => {
                self.each([&**expr, low, high])?;
                PLAIN
            }
            Expr::Substring { expr, substring_from, substring_for, .. } => {
                self.each(std::iter::once(&**expr).chain(substring_from.as_deref()).chain(substring_for.as_deref()))?;
                PLAIN
            }
            Expr::Trim { expr, trim_what, trim_characters, .. } => {
                self.each(std::iter::once(&**expr).chain(trim_what.as_deref()).chain(trim_characters.iter().flatten()))?;
                PLAIN
            }
            Expr::Overlay { expr, overlay_what, overlay_from, overlay_for } => {
                self.each([&**expr, overlay_what, overlay_from].into_iter().chain(overlay_for.as_deref()))?;
                PLAIN
            }
            Expr::InList { expr, list, .. } => {
                self.one_of(std::iter::once(&**expr).chain(list))?;
                PLAIN
            }
            Expr::InUnnest { expr, array_expr, .. } => {
                self.each([&**expr, array_expr])?;
                PLAIN
            }
            Expr::InSubquery { expr, subquery, .. } => {
                self.expr(expr)?;
                self.query(subquery)?;
                PLAIN
            }
            Expr::Exists { subquery, .. } => {
                self.query(subquery)?;
                PLAIN
            }
            Expr::Subquery(subquery) => self.query(subquery)?.of.first().map_or(PLAIN, |(_, of)| of.clone()),
            Expr::Case { operand, conditions, else_result, .. } => {
                self.each(operand.as_deref().into_iter().chain(conditions.iter().map(|when| &when.condition)))?;
                self.one_of(conditions.iter().map(|when| &when.result).chain(else_result.as_deref()))?
            }
            Expr::GroupingSets(sets) | Expr::Cube(sets) | Expr::Rollup(sets) => {
                self.each(sets.iter().flatten())?;
                PLAIN
            }
            Expr::Tuple(values) | Expr::Struct { values, .. } => {
                let mut fields = Vec::with_capacity(values.len());
                for (at, value) in values.iter().enumerate() {
                    let name = match value {
                        Expr::Named { name, .. } => self.name(name).into(),
                        _ => format!("c{at}").into(),
                    };
                    fields.push((name, self.expr(value)?));
                }
                Type::of(fields.into_iter())
            }
            Expr::Dictionary(entries) => {
                let mut fields = Vec::with_capacity(entries.len());
                for entry in entries {
                    fields.push((entry.key.value.as_str().into(), self.expr(&entry.value)?));
                }
                Type::of(fields.into_iter())
            }
            Expr::Map(map) => {
                let key = self.one_of(map.entries.iter().map(|entry| &*entry.key))?;
                Type::map(key, self.one_of(map.entries.iter().map(|entry| &*entry.value))?)
            }
            Expr::Array(array) => Type::list(self.one_of(&array.elem)?),
            Expr::Function(function) => return self.function(function),
            // What the planner makes nothing of, and `x -> x`, which is none of
            // the SQL a reader parses.
            Expr::MatchAgainst { .. } | Expr::MemberOf(_) | Expr::Lambda(_) => PLAIN,
        };
        self.counted(of)
    }
}

/// The fields of a type as it is written: no more than it has brackets and
/// commas.
fn typed(of: &DataType) -> Type {
    match of {
        DataType::Array(_) | DataType::Struct(..) | DataType::Map(..) | DataType::Nested(_) | DataType::Tuple(_) | DataType::Union(_) | DataType::Custom(..) => {
            Type::Of(2.0 * of.to_string().bytes().filter(|byte| matches!(byte, b'(' | b'<' | b'[' | b',')).count() as f64)
        }
        _ => PLAIN,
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
            measured(&statement, Room::of_seconds(PLANNING_SECONDS), true, &HashMap::from([("wide".to_string(), 3_000)]), &|name| name == "length").map_err(|err| err.to_string())
        });
        asked.unwrap().join().unwrap()
    }

    #[test]
    fn a_map_in_a_map_is_counted_twice_for_each_that_it_stands_in() {
        let nested = |n: usize| comes_to(&format!("select {}severity_number{} as n from logs", "map(['a'], [".repeat(n), "])['a']".repeat(n)));
        assert!(nested(19).is_ok());
        assert!(nested(21).unwrap_err().contains("too large to be planned"));
        // Beside one another they are as many as they are.
        assert!(comes_to(&format!("select {} from logs", (0..500).map(|i| format!("map(['a'], [{i}])['a'] as m{i}")).collect::<Vec<_>>().join(", "))).is_ok());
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
            // One that nothing names is still made a plan of, and that is all.
            (format!("with t0 as (select {} from t) select 1", many(&long, 60)), format!("with t0 as (select {} from t) select 1", many(&long, 400))),
            // By names with quotes and without, which are the same or not.
            (withs(40, "select a from \"T0\" union all select a from \"T0\"", "select a from LAST"), withs(40, "select a from PREV union all select a from PREV", "select a from LAST").replace(" from t", " from T")),
            // An expression where its name is.
            (format!("select {long} as x from t group by x"), format!("select {long} as x from t group by {}", many("x", 5_000))),
            (format!("select {long} as x, 1 from t group by 1"), format!("select {long} as x, 1 from t group by {}", many("1", 5_000))),
            (format!("select {long} as x, 1 from t group by {}", many("2", 5_000)), format!("select {long} as x, 1 from t group by {}", many("1", 5_000))),
            (format!("select {long} as x from t order by {}", many("x", 5_000)), format!("select {long} as x from t having greatest({}) > 0", many("x", 5_000))),
            (format!("select sum(a) over w from t window w as (order by {long})"), format!("select {} from t window w as (order by {long})", many("sum(a) over w", 5_000))),
            (format!("select sum(a) over w from t window v as (order by {long}), w as (v)"), format!("select {} from t window v as (order by {long}), w as v", many("sum(a) over w", 5_000))),
            // Joined after a pipe as in a `from`.
            (format!("from wide t0 {}", many("|> join wide t on t.a = t0.a", 5).replace(", |>", " |>")), format!("from wide t0 {}", many("|> join wide t on t.a = t0.a", 120).replace(", |>", " |>"))),
            // The columns that each step has.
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
        // The sets rows are grouped by: 2 to the power of a cube's columns, and
        // each of one put together with each of every other.
        let sets = |by: &str| comes_to(&format!("select 1 from t group by {by}"));
        let columns = |n: usize, each: &str| (0..n).map(|i| each.replace('#', &i.to_string())).collect::<Vec<_>>().join(", ");
        for (few, much, said) in [
            (format!("cube ({})", columns(13, "a#")), format!("cube ({})", columns(14, "a#")), "by 16384 sets of columns, and 10000 is the most"),
            (format!("cube ({})", columns(13, "a + #")), format!("cube ({})", columns(40, "a + #")), "sets of columns, and 10000 is the most"),
            (format!("rollup ({0}), {0}", columns(90, "a")), format!("rollup ({0}), rollup ({0}), grouping sets ({0})", columns(90, "a")), "sets of columns, and 10000 is the most"),
            (format!("grouping sets ({})", columns(5_000, "(a, b)")), format!("grouping sets ({})", columns(10_001, "(a, b)")), "by 10001 sets of columns, and 10000 is the most"),
            // Each is held by every one of them.
            (format!("grouping sets ({})", columns(700, "(a + #)")), format!("grouping sets ({})", columns(1_000, "(a + #)")), "counted in each of the sets of columns"),
            (format!("rollup ({})", columns(1_200, "a#")), format!("rollup ({})", columns(1_700, "a#")), "counted in each of the sets of columns"),
        ] {
            assert!(sets(&few).is_ok(), "{}: {:?}", &few[..60], sets(&few));
            assert!(sets(&much).unwrap_err().contains(said), "{}: {:?}", &much[..60], sets(&much));
        }
        assert!(comes_to(&vec![format!("select 1 from t group by cube ({})", columns(12, "a#")); 3].join(" union all ")).unwrap_err().contains("by 12288 sets of columns"));
        // Values of more than one column at once are asked for with a list.
        let pairs = |n: usize| comes_to(&format!("select count(*) as n from t where {}", (0..n).map(|i| format!("(a = 'x{i}' and b = 'y{i}')")).collect::<Vec<_>>().join(" or ")));
        assert!(pairs(1_700).is_ok());
        assert!(pairs(1_990).unwrap_err().contains("with a list of them, which is flat: (a, b) in ((1, 2), (3, 4))"), "{:?}", pairs(1_990));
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
            // The type is the last it is given, and no other text is read so.
            ("arrow_cast('#', 'LargeUtf8')", 100_000, false),
            ("arrow_cast(m['#'], 'LargeUtf8')", 100_000, false),
            ("arrow_try_cast(replace(a, '#', ''), 'List(Utf8)')", 100_000, false),
            ("arrow_cast('a', 'List(Utf8)') || arrow_cast('a', '#')", 1_001, true),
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

    /// `n` `with`s, each made of the one before it (`PREV`) by `step`, and
    /// `last` asked of them.
    fn layers(n: usize, step: &str, last: &str) -> String {
        let each: Vec<String> = (1..=n).map(|i| format!("t{i} as ({})", step.replace("PREV", &format!("t{}", i - 1)))).collect();
        format!("with t0 as (select 1 as a, 2 as b), {} {}", each.join(", "), last.replace("LAST", &format!("t{n}")))
    }

    fn read_as(sql: &str) -> std::result::Result<Statement, String> {
        let sql = sql.to_string();
        let read = std::thread::Builder::new().stack_size(STACK_BYTES).spawn(move || read(&datafusion::prelude::SessionContext::new().state(), &sql).map_err(|err| err.to_string()));
        read.unwrap().join().unwrap()
    }

    /// A long chain of `or` or `and` is no deeper than it can be halved, reads
    /// as it was written, and says the same of every row, a null among them.
    #[test]
    fn a_long_chain_of_conditions_is_halved_and_says_what_it_said() {
        fn deep(expr: &Expr) -> usize {
            match expr {
                Expr::BinaryOp { left, op: BinaryOperator::And | BinaryOperator::Or, right } => 1 + deep(left).max(deep(right)),
                Expr::Nested(expr) => deep(expr),
                _ => 0,
            }
        }
        let chain = |n: usize, one: &dyn Fn(usize) -> String, between: &str| (0..n).map(one).collect::<Vec<_>>().join(between);
        let equal: &dyn Fn(usize) -> String = &|i| format!("a = {i}");
        let other: &dyn Fn(usize) -> String = &|i| format!("a <> {i}");
        let nulls: &dyn Fn(usize) -> String = &|i| if i % 7 == 3 { "a = null".into() } else { format!("a = {i}") };
        let both: &dyn Fn(usize) -> String = &|i| format!("a = {i} and b < {i}");
        let nested: &dyn Fn(usize) -> String = &|i| format!("({} and b = {i})", (0..20).map(|k| format!("a <> {}", i + k)).collect::<Vec<_>>().join(" and "));
        let conditions = [(1_990, equal, " or ", 11), (1_990, other, " and ", 11), (60, nulls, " or ", 6), (60, nulls, " and ", 6), (900, both, " or ", 11), (90, nested, " or ", 12), (17, equal, " or ", 5), (16, equal, " or ", 15), (3, other, " and ", 2)];
        let made = conditions.map(|(n, one, between, levels)| (format!("select a, {0} from t where {0} or b = 2", chain(n, one, between)), levels));
        let asked = std::thread::Builder::new().stack_size(STACK_BYTES).spawn(move || {
            let ctx = datafusion::prelude::SessionContext::new();
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                ctx.sql("create table t as select * from (values (1, 2), (3, 2), (15, 1), (59, 70), (5000, 2), (null, 2), (null, 3)) v(a, b)").await.unwrap().collect().await.unwrap();
                for (sql, levels) in made {
                    let statement = read(&ctx.state(), &sql).unwrap();
                    let Statement::Statement(is) = &statement else { panic!("{sql}") };
                    let Sql::Query(query) = is.as_ref() else { panic!("{sql}") };
                    let SetExpr::Select(select) = query.body.as_ref() else { panic!("{sql}") };
                    let SelectItem::UnnamedExpr(expr) = &select.projection[1] else { panic!("{sql}") };
                    assert_eq!(deep(expr), levels, "{sql:.80}");
                    let as_it_was = ctx.state().sql_to_statement(&sql, &ctx.state().config_options().sql_parser.dialect).unwrap();
                    assert_eq!(statement.to_string(), as_it_was.to_string());
                    let mut said = Vec::new();
                    for statement in [statement, as_it_was] {
                        // As it was typed it is planned here where it is short.
                        if levels > 6 && !said.is_empty() {
                            continue;
                        }
                        let plan = ctx.state().statement_to_plan(statement).await.unwrap();
                        let rows = ctx.execute_logical_plan(plan).await.unwrap().collect().await.unwrap();
                        said.push(arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string());
                    }
                    assert!(said.iter().all(|is| *is == said[0]), "{sql:.80}: {said:?}");
                }
            });
        });
        asked.unwrap().join().unwrap();
    }

    #[test]
    fn withs_in_one_another_are_told_before_the_tables_are_looked_for() {
        let nested = |n: usize| (1..=n).fold("select 1 as a".to_string(), |of, i| format!("with w{i} as ({of}) select a from w{i}"));
        for (sql, refused) in [
            (nested(12), false),
            (nested(18), true),
            (nested(40), true),
            (format!("explain {}", nested(40)), true),
            (format!("explain analyze {}", nested(40)), true),
            (format!("select a from ({}) x", nested(40)), true),
            (format!("select 1 where 1 in ({})", nested(40)), true),
            // One after another they are read once.
            (layers(400, "select a from PREV", "select a from LAST"), false),
            // Few in one another, of which each has many.
            (nested(9).replacen("select 1 as a", &format!("select 1 as a where 1 in ({})", (0..5_000).map(|i| i.to_string()).collect::<Vec<_>>().join(", ")), 1), true),
        ] {
            let said = read_as(&sql).err().unwrap_or_default();
            assert_eq!(said.contains("too many `with`s in one another"), refused, "{}: {said}", &sql[..60]);
            assert_eq!(said.is_empty(), !refused, "{said}");
        }
        // Beside one another there may be as many whether they read a table or
        // not, and what is said of too many is not that they are in one another.
        let beside = |n: usize, from: &str| format!("with {} select 1", (0..n).map(|i| format!("w{i} as (select 1 as a{})", from.replace('#', &i.to_string()))).collect::<Vec<_>>().join(", "));
        for from in ["", " from t", " from t#"] {
            assert_eq!(read_as(&beside(WITHS, from)).err(), None, "{from}");
        }
        assert!(read_as(&beside(WITHS, &format!(" from {}", vec!["t#"; 9].join(", ")))).unwrap_err().contains("names too many tables in too many `with`s"));
        assert!(read_as(&beside(WITHS + 1, " from t")).unwrap_err().contains("too long a chain: it has 5001 `with`s or more, and 5000 may at the most"));
    }

    #[test]
    fn a_statement_that_does_not_read_is_refused_for_that_before_a_plan_is_made() {
        // What would be made has a type no plan is made of.
        let much = layers(40, "select struct(a, a) as a from PREV", "select count(*) as n from LAST");
        let not = "is not answered: a question reads rows, and makes, changes and sets nothing";
        for (sql, said) in [
            (format!("create table x as {much}"), format!("CREATE {not}")),
            (format!("create view x as {much}"), format!("CREATE {not}")),
            (format!("copy ({much}) to '/tmp/x'"), format!("COPY {not}")),
            (format!("insert into x {much}"), format!("INSERT {not}")),
            (format!("prepare x as {much}"), format!("PREPARE {not}")),
            (format!("delete from x where a in ({much})"), format!("DELETE {not}")),
            (format!("update x set a = 1 where a in ({much})"), format!("UPDATE {not}")),
            ("drop table x".into(), format!("DROP {not}")),
            ("set a = 1".into(), format!("SET {not}")),
            ("create external table x stored as parquet location '/tmp/x'".into(), format!("CREATE {not}")),
            ("show tables".into(), crate::SHOW_IS_OFF.into()),
            ("show all".into(), crate::SHOW_IS_OFF.into()),
            ("show columns from x".into(), crate::SHOW_IS_OFF.into()),
            ("explain show tables".into(), crate::PLAN_OF_A_QUERY.into()),
            (format!("explain create table x as {much}"), crate::PLAN_OF_A_QUERY.into()),
            ("explain describe x".into(), crate::PLAN_OF_A_QUERY.into()),
        ] {
            let statement = read_as(&sql).unwrap_or_else(|err| panic!("{}: {err}", &sql[..40.min(sql.len())]));
            assert!(asks(&statement).is_err_and(|err| err.to_string().contains(&said)), "{}: {:?}", &sql[..40.min(sql.len())], asks(&statement));
        }
        for sql in ["select 1", "values (1)", "with a as (select 1) select * from a", "from x", "(select 1) union all select 2", "describe x", "describe select 1", "explain select 1", "explain analyze select 1", "explain values (1)"] {
            assert!(asks(&read_as(sql).unwrap()).is_ok(), "{sql}");
        }
    }

    const NESTS: &str = "the question makes structs of structs, or lists or maps of them, that are too large to be planned";

    /// Each way a type is made twice as large, and each place it stands in.
    #[test]
    fn a_type_that_doubles_is_told_by_the_text() {
        let of_both = "select struct(a, b) as a, named_struct('x', b, 'y', a) as b from PREV";
        for (step, few) in [
            ("select struct(a, a) as a from PREV", 12),
            ("select row(a, a) as a from PREV", 12),
            ("select [struct(a, a)] as a from PREV", 12),
            ("select {'x': a, 'y': a} as a from PREV", 12),
            ("select named_struct('x', a, 'y', a) as a from PREV", 12),
            ("select struct(a, a, a) as a from PREV", 8),
            ("select struct([a], [[a]]) as a from PREV", 9),
            ("select (a, a) as a from PREV", 12),
            ("select first_value(struct(a, a)) as a from PREV", 12),
            ("select array_agg(struct(a, a)) as a from PREV", 12),
            ("select max(struct(a, a)) over (order by 1) as a from PREV", 12),
            ("select make_array(struct(a, a))[1] as a from PREV", 12),
            ("select map(['k'], [struct(a, a)]) as a from PREV", 12),
            ("select map {'k': struct(a, a)} as a from PREV", 12),
            ("select map([a], [a]) as a from PREV", 10),
            ("select arrays_zip([a], [a]) as a from PREV", 12),
            ("select case when true then struct(a, a) else null end as a from PREV", 12),
            ("select coalesce(null, struct(a, a)) as a from PREV", 12),
            ("select x.a from (select struct(a, a) as a from PREV) x", 12),
            ("select z from (select struct(a, a) from PREV) as y(z)", 12),
            ("select (select struct(a, a) from PREV limit 1) as a", 12),
            ("select struct(x.a, y.a) as a from PREV x join PREV y on true", 8),
            ("select struct(PREV.a, PREV.a) as a from PREV", 12),
            ("select struct(a, a) as a from PREV union all select null as a", 12),
            ("from PREV |> select struct(a, a) as a", 12),
            ("from PREV |> as z |> select struct(z.a, z.a) as a", 12),
            ("from PREV |> extend struct(a, a) as c |> select c as a", 12),
            ("from PREV |> aggregate array_agg(struct(a, a)) as a", 12),
            ("select a from PREV |> join (select a as b from PREV) y on true |> select struct(a, b) as a", 8),
            ("select unnest([struct(a, a)]) as a from PREV", 12),
            (of_both, 12),
        ] {
            let step = step.replace("as y(z)", "as y(a)").replace("select z from", "select a from");
            let layers = |n: usize, last: &str| layers(n, &step, last);
            assert!(comes_to(&layers(few, "select count(*) as n from LAST")).is_ok(), "{step}: {:?}", comes_to(&layers(few, "select count(*) as n from LAST")));
            for last in ["select count(*) as n from LAST", "select 1"] {
                let said = comes_to(&layers(40, last)).err().unwrap_or_else(|| panic!("{step}, {last}"));
                assert!(said.contains(NESTS) || step.contains(" join ") && said.contains("too"), "{step}, {last}: {said}");
            }
        }
        // Inside one expression, with no `with` at all.
        let within = |n: usize| format!("select {}1{} as a", "struct(".repeat(n), ", 1)".repeat(n));
        assert!(comes_to(&within(40)).is_ok(), "{:?}", comes_to(&within(40)));
        // The roads a question comes by.
        let much = layers(40, "select struct(a, a) as a from PREV", "select count(*) as n from LAST");
        for road in ["explain {}", "explain analyze {}", "describe {}", "select n from ({}) x", "select 1 where 1 in ({})", "select ({}) as n", "select 1 where exists ({})", "select 1 order by ({})", "select sum(1) having 1 = ({})", "values (({}))", "select 1 union all ({})", "select case when 1 = ({}) then 1 end", "from (values (1)) t |> where 1 in ({})", "select 1 from (values (1)) t join (values (1)) y on 1 = ({})"] {
            let said = comes_to(&road.replace("{}", &much)).unwrap_err();
            assert!(said.contains(NESTS), "{road}: {said}");
        }
        // What puts no column in twice, or takes apart what it put.
        for step in [
            "select struct(a, 1) as a from PREV",
            "select struct(a, b) as a, b from PREV",
            "select [a, a] as a from PREV",
            "select [a, a][1] as a from PREV",
            "select struct(a, a)['c0'] as a from PREV",
            "select named_struct('x', a, 'y', a)['y'] as a from PREV",
            "select get_field(named_struct('x', a, 'y', a), 'x') as a from PREV",
            "select coalesce(a, a) as a from PREV",
            "select case when a = 1 then a else a end as a from PREV",
            "select count(struct(a, a)) as a from PREV",
            "select struct(a, a) = struct(a, a) as a from PREV",
            "select struct(a, a) is null as a from PREV",
            "select cast(struct(a, a) as varchar) as a from PREV",
        ] {
            assert!(comes_to(&layers(300, step, "select a from LAST")).is_ok(), "{step}: {:?}", comes_to(&layers(300, step, "select a from LAST")));
        }
    }

    /// The fields that a value of `of` has within it, as the walk counts.
    fn known(of: &datafusion::arrow::datatypes::DataType) -> Type {
        use datafusion::arrow::datatypes::DataType;
        match of {
            DataType::Struct(of) => Type::of(of.iter().map(|field| (field.name().as_str().into(), known(field.data_type())))),
            DataType::List(of) | DataType::LargeList(of) | DataType::FixedSizeList(of, _) => Type::list(known(of.data_type())),
            DataType::Map(of, _) => match of.data_type() {
                DataType::Struct(of) => Type::map(known(of[0].data_type()), known(of[1].data_type())),
                _ => unreachable!(),
            },
            _ => PLAIN,
        }
    }

    /// Every function a reader has, by each of its names, over structs, lists
    /// and maps of them: none gives a type with more fields than [`called`]
    /// takes it to give, so that one that puts its arguments together as
    /// `struct` does, and is not among [`ADDS`], is told here.
    #[test]
    fn no_function_makes_a_type_larger_than_it_is_taken_to_make() {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};
        use datafusion::common::{DFSchema, ScalarValue};
        use datafusion::logical_expr::expr::{AggregateFunction, ScalarFunction, WindowFunction};
        use datafusion::logical_expr::{Expr, ExprSchemable, WindowFunctionDefinition};
        use std::sync::Arc;
        let engine = crate::Engine::new(&[], &crate::Options::default()).unwrap();
        let state = engine.ctx.state();
        let twelve = DataType::Struct((0..12).map(|i| Field::new(format!("f{i}"), DataType::Int64, true)).collect::<Fields>());
        let holds = DataType::Struct(vec![Field::new("x", twelve.clone(), true), Field::new("y", DataType::Utf8, true)].into());
        let list = |of: &DataType| DataType::List(Arc::new(Field::new("item", of.clone(), true)));
        let map = |of: &DataType| DataType::Map(Arc::new(Field::new("entries", DataType::Struct(vec![Field::new("key", DataType::Utf8, false), Field::new("value", of.clone(), true)].into()), false)), false);
        let palette = [twelve.clone(), holds.clone(), list(&holds), list(&list(&twelve)), map(&holds), list(&DataType::Utf8), DataType::Int64, DataType::Utf8, DataType::Float64];
        let schema = DFSchema::from_unqualified_fields(palette.iter().enumerate().map(|(i, of)| Field::new(format!("c{i}"), of.clone(), true)).collect(), HashMap::<String, String>::new()).unwrap();
        let mut given: Vec<(Expr, (Option<Rc<str>>, Type))> = palette.iter().enumerate().map(|(i, of)| (datafusion::logical_expr::col(format!("c{i}")), (None, known(of)))).collect();
        given.push((Expr::Literal(ScalarValue::Utf8(Some("x".into())), None), (Some("x".into()), PLAIN)));
        given.push((Expr::Literal(ScalarValue::Int64(Some(1)), None), (None, PLAIN)));
        let mut all: Vec<Vec<usize>> = vec![vec![]];
        for from in [0, 1, 1 + given.len()] {
            let longer: Vec<Vec<usize>> = all[from..].iter().flat_map(|of| (0..given.len()).map(|one| [of.as_slice(), &[one]].concat())).collect();
            all.extend(longer);
        }
        // Pairs of a name and a value, and three of one.
        all.extend((0..given.len()).flat_map(|one| [vec![9, one, 9, one], vec![one; 4], vec![one; 6]]));
        let (mut asked, mut wrong) = (0, Vec::new());
        let mut check = |name: &str, make: &dyn Fn(Vec<Expr>) -> Expr| {
            let mut answered = 0;
            for args in &all {
                let expr = make(args.iter().map(|at| given[*at].0.clone()).collect());
                let Ok((_, field)) = expr.to_field(&schema) else { continue };
                answered += 1;
                let taken = called(name, &args.iter().map(|at| given[*at].1.clone()).collect::<Vec<_>>()).fields();
                let fields = known(field.data_type()).fields();
                if fields > taken + 8.0 {
                    wrong.push(format!("{name}{args:?}: {fields} fields, taken for {taken}"));
                }
            }
            asked += usize::from(answered > 0);
        };
        for (name, function) in state.scalar_functions() {
            check(name, &|args| Expr::ScalarFunction(ScalarFunction::new_udf(function.clone(), args)));
        }
        for (name, function) in state.aggregate_functions() {
            check(name, &|args| Expr::AggregateFunction(AggregateFunction::new_udf(function.clone(), args, false, None, vec![], None)));
        }
        for (name, function) in state.window_functions() {
            check(name, &|args| Expr::from(WindowFunction::new(WindowFunctionDefinition::WindowUDF(function.clone()), args)));
        }
        wrong.sort();
        assert!(wrong.is_empty(), "{} of {asked}: {:#?}", wrong.len(), &wrong[..wrong.len().min(20)]);
        assert!(asked > 250, "{asked} functions were given what they take");
        // Those that are given a function would give what that gives: a reader
        // parses no `x -> x`.
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        assert!(!state.higher_order_functions().is_empty() && runtime.block_on(engine.ctx.sql("select array_transform([1], x -> x) as a")).is_err());
    }

    #[test]
    fn what_the_planner_writes_again_is_counted_as_often() {
        let nested = |n: usize, around: &str| format!("select {} as x from t", (0..n).fold("a".to_string(), |of, _| around.replace("{}", &of)));
        for (around, few, many) in [
            // By a name that is not the function's own.
            ("length({}::varchar)", 15, 26),
            ("nvl(length({}), 1)", 8, 16),
            ("cast({} > all(l) as bigint)", 10, 16),
            ("cast({} = all(l) as bigint)", 7, 16),
            ("cast({} <> any(l) as bigint)", 10, 16),
            ("(1 > all([{}]))", 5, 12),
            ("(1 > any([{}]))", 5, 12),
        ] {
            assert!(comes_to(&nested(few, around)).is_ok(), "{around}: {:?}", comes_to(&nested(few, around)));
            let said = comes_to(&nested(many, around)).err().unwrap_or_else(|| panic!("{around}"));
            assert!(said.contains("that each write out twice or more what is in them"), "{around}: {said}");
        }
        // A value, and what to take where there is none, is as long as it is
        // written, however many follow one another.
        for name in ["coalesce", "nvl", "ifnull"] {
            let chain = |n: usize| (0..n).fold("z".to_string(), |rest, i| format!("{name}(m['k{i}'], {rest})"));
            for sql in [format!("select {} as x from t", chain(45)), format!("select count(*) from t where {} = 'x'", chain(45)), format!("select {name}(a, {}, b) from t", chain(40))] {
                assert!(comes_to(&sql).is_ok(), "{name}: {:?}", comes_to(&sql));
            }
        }
        assert!(comes_to(&format!("select coalesce({}) from t", (0..5_000).map(|i| format!("c{i}")).collect::<Vec<_>>().join(", "))).is_ok());
        // Each function in another is asked again what it gives.
        for one in [" at time zone 'UTC'", "[1:a]", "[1:a][1]"] {
            let chain = |n: usize| format!("select l{} as x from t", one.repeat(n));
            assert!(comes_to(&chain(200)).is_ok(), "{one}: {:?}", comes_to(&chain(200)));
            assert!(comes_to(&chain(512)).err().unwrap_or_else(|| panic!("{one}")).contains("is too large to be planned"), "{one}");
        }
        // Beside one another they are no more than they are.
        for one in ["length(a)", "nvl(length(a), 0)", "a > all(l)", "a at time zone 'UTC'", "l[1:2]"] {
            assert!(comes_to(&format!("select {} from t", (0..5_000).map(|i| format!("{one} as c{i}")).collect::<Vec<_>>().join(", "))).is_ok(), "{one}");
        }
        // `||` of lists, by what the text says of what it joins.
        let joined = |n: usize, one: &str| format!("select {} as x from (select [1] as l, 'a' as s from t) t", vec![one; n].join(" || "));
        for one in ["l", "[1]", "t.l", "make_array(1)"] {
            assert!(comes_to(&joined(200, one)).is_ok(), "{one}");
            assert!(comes_to(&joined(512, one)).unwrap_err().contains("every list that `||` makes"), "{one}");
        }
        assert!(comes_to(&joined(1_900, "s")).is_ok());
        // A type that says how many values one of it has.
        let sized = |n: usize| format!("select arrow_cast(null, '{}Int64{}') as x", "FixedSizeList(2, ".repeat(n), ")".repeat(n));
        assert!(comes_to(&sized(10)).is_ok() && comes_to("select arrow_cast(a, 'FixedSizeList(1536, Float32)') from t").is_ok() && comes_to("select a::float[1536] from t").is_ok());
        for sql in [sized(32), "select arrow_cast(null, 'FixedSizeBinary(2000000000)')".into(), format!("select null::int{}", "[2]".repeat(32))] {
            assert!(comes_to(&sql).unwrap_err().contains("values in each of its own"), "{sql}: {:?}", comes_to(&sql));
        }
        for sql in ["select arrow_cast('FixedSizeList(5000000, Int64)', 'LargeUtf8') as x", "select arrow_cast(replace(body, 'FixedSizeBinary(2000000)', ''), 'LargeUtf8') as x from t", "select arrow_try_cast(m['FixedSizeList(5000000, Int64)'], 'LargeUtf8') as x from t"] {
            assert!(comes_to(sql).is_ok(), "{sql}: {:?}", comes_to(sql));
        }
    }

    #[test]
    fn the_joins_that_are_run_are_counted_with_every_with_that_has_them() {
        for step in [
            "select x.a from PREV x join PREV y on x.a = y.a",
            "select x.a from PREV x left anti join PREV y on x.a = y.a",
            "select x.a from PREV x natural right join PREV y",
            "select x.a from PREV x, PREV y",
            "select a from PREV where a in (select a from PREV)",
            "select a from PREV x where exists (select 1 from PREV y where y.a = x.a)",
            "from PREV |> join PREV y on true |> select y.a",
            "select a from PREV except select a from PREV",
            "select a from PREV intersect all select a from PREV",
            "from PREV |> except distinct (select a from PREV)",
        ] {
            assert!(comes_to(&layers(10, step, "select a from LAST")).is_ok(), "{step}: {:?}", comes_to(&layers(10, step, "select a from LAST")));
            for last in ["select a from LAST", "select 1"] {
                let said = comes_to(&layers(11, step, last)).err().unwrap_or_else(|| panic!("{step}, {last}"));
                assert!(said.contains("the question runs too many joins: ") && said.contains("`--max-planning-seconds`"), "{step}, {last}: {said}");
            }
        }
        // What keeps no row twice is counted as a part of one, and what keeps
        // every row as none.
        let merged = |n: usize, by: &str| comes_to(&layers(n, &format!("select a from PREV {by} select a from PREV"), "select a from LAST"));
        assert!(merged(12, "union").is_ok() && merged(13, "union").unwrap_err().contains("the question runs too many joins: "));
        assert!(merged(13, "union all").is_ok());
        // As a funnel asks: each step joins the one before it to the events,
        // and every step is counted.
        let steps: Vec<String> = (1..40).map(|i| format!("f{i} as (select e.u, min(e.ts) as ts from e join f{} p on p.u = e.u and e.ts > p.ts where e.r = '{i}' group by e.u)", i - 1)).collect();
        let funnel = format!("with e as (select 1 as u, 2 as ts, 'x' as r), f0 as (select u, min(ts) as ts from e group by u), {} select {}", steps.join(", "), (0..40).map(|i| format!("(select count(*) from f{i}) as c{i}")).collect::<Vec<_>>().join(", "));
        assert!(comes_to(&funnel).is_ok_and(|size| size < SIZE / 10.0), "{:?}", comes_to(&funnel));
        // A subquery for a value is asked for each `with` that has it.
        let share = |n: usize| layers(n, "select a, a * 1.0 / (select sum(a) from PREV) as b from PREV", "select * from LAST");
        assert!(comes_to(&share(13)).is_ok(), "{:?}", comes_to(&share(13)));
        assert!(comes_to(&share(16)).unwrap_err().contains("is too large to be planned"));
    }

    /// `--max-planning-seconds` moves every bound of what planning takes, and
    /// none of what the stack holds.
    #[test]
    fn a_reader_is_told_how_much_it_plans_for_one_question() {
        let said = |sql: &str, seconds: f64| {
            let sql = sql.to_string();
            let asked = std::thread::Builder::new().stack_size(STACK_BYTES).spawn(move || measured(&read_as(&sql).unwrap(), Room::of_seconds(seconds), true, &HashMap::new(), &|name| name == "length").map_err(|err| err.to_string()));
            asked.unwrap().join().unwrap()
        };
        for sql in [
            layers(22, "select struct(a, a) as a from PREV", "select count(*) from LAST"),
            layers(11, "select x.a from PREV x join PREV y on x.a = y.a", "select a from LAST"),
            layers(18, "select a from PREV union all select a from PREV", "select a from LAST"),
            format!("select {}a{} as x from t", "length(".repeat(24), "::varchar)".repeat(24)),
            "select arrow_cast(null, 'FixedSizeList(2000000, Int64)')".into(),
            format!("select {} as x", vec!["[1]"; 500].join(" || ")),
        ] {
            let refused = said(&sql, PLANNING_SECONDS).err().unwrap_or_else(|| panic!("{}", &sql[..60]));
            assert!(refused.ends_with("How much is planned for one question is the reader's `--max-planning-seconds`"), "{refused}");
            assert!(said(&sql, 100.0 * PLANNING_SECONDS).is_ok() && said(&sql, 0.0).is_ok(), "{}", &sql[..60]);
        }
        assert!(said("select a + 1 from t group by 1", 1e-6).is_err());
        assert!(said(&layers(600, "select a from PREV", "select a from LAST"), 0.0).unwrap_err().contains("500 may at the most"));
        let state = datafusion::prelude::SessionContext::new().state();
        assert_eq!(Room::of(&state), Room::of_seconds(3.0), "what a reader does unless it is told");
        assert_eq!(crate::Options::default().max_planning_seconds, 3.0);
        let engine = crate::Engine::new(&[], &crate::Options { max_planning_seconds: 30.0, ..Default::default() }).unwrap();
        assert_eq!(Room::of(&engine.ctx.state()), Room::of_seconds(30.0));
    }
}
