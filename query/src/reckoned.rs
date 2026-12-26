//! Functions that ask for what they are told to make before they make it.
//!
//! `repeat(x, 200000000)` makes its text for a whole batch of rows before
//! it hands any on, on every thread at once, and `range(0, 2000000000)` is
//! one list of 16 GB. No step counts either, and neither comes to a stop
//! where a question could be given up ([`crate::given_up`]): each ended a
//! reader of 16 GiB, the first in half a second. But how much they will
//! make is known from what they are given before they begin. So that much,
//! with what making it takes beside, is asked of what the reader has left
//! ([`crate::asked`]), and where there is not that much the question is refused
//! as for any other memory. Where one value alone is to be longer than any may
//! be ([`crate::Options::longest_value_bytes`]), it is refused as the asker's.
//!
//! So it is with the functions that make several times what they are given: a
//! text put in the place of each letter, a long one put beside every row's
//! own ([`grown`]); and with `a || b`, where the question makes long ones ([`JoinsAsk`]).
//!
//! It is asked where the value is made, and so also as a question is planned,
//! which works out what is of nothing but constants. One that is refused then
//! is left as it was written and is asked for again as the question runs. What
//! is planned otherwise is planned as it was: rows are not put in order by a
//! list that is one for all of them, and a plan that keeps it as a call has
//! them all put beside it.
//!
//! A type may say how long its values are as well, and nulls of it are as
//! long: `arrow_cast(null, 'FixedSizeList(2000000000, Int64)')`. One of more
//! than [`LONGEST_FIXED`] bytes is refused.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Field, FieldRef, Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::DFSchema;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::expr_rewriter::{FunctionRewrite, NamePreserver};
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::preimage::PreimageResult;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
use datafusion::logical_expr::{ColumnarValue, Documentation, Expr, ExpressionPlacement, LogicalPlan, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, StructFieldMapping, Volatility};
use datafusion::optimizer::AnalyzerRule;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;

use crate::asked::{Left, Refused, Room, LEAST};

/// The functions that make as much as they are told to, by the names
/// DataFusion has them under.
const TOLD: [&str; 9] = ["repeat", "lpad", "rpad", "range", "generate_series", "array_repeat", "array_resize", "arrow_cast", "arrow_try_cast"];

/// Those of them that pad a text.
const PADS: [&str; 2] = ["lpad", "rpad"];

/// And those that make several times what they are given, or put a value that
/// is one for all rows beside each row's own. No other does, of all that are
/// registered: a test names them, so that a new one is looked at.
const GROW: [&str; 12] = ["make_array", "concat", "concat_ws", "overlay", "array_concat", "array_append", "array_prepend", "array_to_string", "encode", "replace", "regexp_replace", "translate"];

/// Have `ctx` reckon them, however a question asks for them: `a || b` of two
/// lists is `array_concat`, and is not looked for by its name.
pub(crate) fn register(ctx: &SessionContext, left: &Arc<Left>) -> Result<()> {
    use datafusion::execution::FunctionRegistry;
    for name in TOLD.into_iter().chain(GROW) {
        ctx.register_udf(ScalarUDF::new_from_impl(Reckoned { of: ctx.udf(name)?, left: left.clone() }));
    }
    ctx.clone().register_function_rewrite(Arc::new(InPlace(left.clone())))?;
    ctx.add_analyzer_rule(Arc::new(JoinsAsk(Arc::new(ScalarUDF::new_from_impl(Joined { signature: Signature::any(2, Volatility::Immutable), left: left.clone() })))));
    Ok(())
}

/// Puts the functions that are reckoned in the place of the same ones that
/// are not.
#[derive(Debug)]
struct InPlace(Arc<Left>);

impl InPlace {
    fn put(left: &Arc<Left>, expr: Expr) -> Transformed<Expr> {
        match expr {
            Expr::ScalarFunction(mut call) if !call.func.inner().is::<Reckoned>() && (TOLD.contains(&call.func.name()) || GROW.contains(&call.func.name())) => {
                call.func = Arc::new(ScalarUDF::new_from_impl(Reckoned { of: call.func, left: left.clone() }));
                Transformed::yes(Expr::ScalarFunction(call))
            }
            expr => Transformed::no(expr),
        }
    }
}

impl FunctionRewrite for InPlace {
    fn name(&self) -> &str {
        "reckoned"
    }

    fn rewrite(&self, expr: Expr, _schema: &DFSchema, _config: &ConfigOptions) -> Result<Transformed<Expr>> {
        Ok(InPlace::put(&self.0, expr))
    }
}

/// A function that asks for what it will make before it makes it, and is
/// the function it was otherwise.
#[derive(Debug)]
struct Reckoned {
    of: Arc<ScalarUDF>,
    left: Arc<Left>,
}

/// It is told apart by the function it is: a reader has one of each.
impl PartialEq for Reckoned {
    fn eq(&self, other: &Reckoned) -> bool {
        self.of == other.of
    }
}

impl Eq for Reckoned {}

impl std::hash::Hash for Reckoned {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.of.hash(state)
    }
}

/// Has `a || b` of two texts ask as the functions do, in a question that calls
/// one of them or writes out a long text. In any other, where neither is longer
/// than a row's own, it is left the operator it is.
#[derive(Debug)]
struct JoinsAsk(Arc<ScalarUDF>);

impl JoinsAsk {
    fn joins(expr: &Expr) -> bool {
        matches!(expr, Expr::BinaryExpr(both) if both.op == Operator::StringConcat)
    }

    fn may_be_long(expr: &Expr) -> bool {
        match expr {
            Expr::ScalarFunction(call) => call.func.inner().is::<Reckoned>(),
            Expr::Literal(one, _) => one.try_as_str().flatten().is_some_and(|text| text.len() as u64 >= LITTLE),
            _ => false,
        }
    }
}

impl AnalyzerRule for JoinsAsk {
    fn name(&self) -> &str {
        "joins_ask"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let (mut joins, mut long) = (false, false);
        plan.apply_with_subqueries(|step| {
            step.apply_expressions(|expr| {
                expr.apply(|expr| {
                    (joins, long) = (joins || Self::joins(expr), long || Self::may_be_long(expr));
                    Ok(if joins && long { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
                })
            })
        })?;
        if !(joins && long) {
            return Ok(plan);
        }
        plan.transform_up_with_subqueries(|step| {
            // A window is named by what it is ordered by, in the words of a call.
            let names = NamePreserver::new(&step);
            step.map_expressions(|expr| {
                let name = names.save(&expr);
                let asks = expr.transform_up(|expr| match expr {
                    Expr::BinaryExpr(both) if both.op == Operator::StringConcat => Ok(Transformed::yes(self.0.call(vec![*both.left, *both.right]))),
                    expr => Ok(Transformed::no(expr)),
                })?;
                Ok(asks.update_data(|expr| name.restore(expr)))
            })
        })
        .data()
    }
}

/// `a || b`, which asks for what it will make: the operator, called.
#[derive(Debug)]
struct Joined {
    signature: Signature,
    left: Arc<Left>,
}

impl PartialEq for Joined {
    fn eq(&self, _: &Joined) -> bool {
        true
    }
}

impl Eq for Joined {}

impl std::hash::Hash for Joined {
    fn hash<H: std::hash::Hasher>(&self, _: &mut H) {}
}

impl ScalarUDFImpl for Joined {
    fn name(&self) -> &str {
        "||"
    }

    /// As the operator says it, and written once: were each to say its own of
    /// what the ones within it said, a hundred in a row would copy a long text
    /// a hundred times.
    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        fn say(expr: &Expr, said: &mut String) -> std::fmt::Result {
            use std::fmt::Write;
            match expr {
                Expr::ScalarFunction(call) if call.func.inner().is::<Joined>() => {
                    for (at, arg) in call.args.iter().enumerate() {
                        said.push_str(if at == 0 { "" } else { " || " });
                        say(arg, said)?;
                    }
                    Ok(())
                }
                expr => write!(said, "{}", expr.schema_name()),
            }
        }
        let mut said = String::new();
        for (at, arg) in args.iter().enumerate() {
            said.push_str(if at == 0 { "" } else { " || " });
            say(arg, &mut said).map_err(|_| DataFusionError::Internal("a name could not be written".into()))?;
        }
        Ok(said)
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, of: &[DataType]) -> Result<DataType> {
        BinaryTypeCoercer::new(&of[0], &Operator::StringConcat, &of[1]).get_result_type()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = if constant(&args.args) { 1 } else { args.number_rows };
        let _room = match asked(&self.left, "||", grown("||", &args.args, rows, much(rows)), args.return_field.data_type(), &args.args)? {
            Asked::Nothing(nothing) => return Ok(ColumnarValue::Scalar(nothing)),
            Asked::Made(room) => room,
        };
        let fields: Vec<_> = args.args.iter().zip(["a", "b"]).map(|(arg, name)| Field::new(name, arg.data_type(), true)).collect();
        let both = args.args.iter().map(|arg| arg.to_array(rows)).collect::<Result<Vec<_>>>()?;
        let both = RecordBatch::try_new(Arc::new(Schema::new(fields)), both)?;
        let joined = BinaryExpr::new(Arc::new(Column::new("a", 0)), Operator::StringConcat, Arc::new(Column::new("b", 1))).evaluate(&both)?;
        match (constant(&args.args), joined) {
            (true, ColumnarValue::Array(one)) => Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&one, 0)?)),
            (_, joined) => Ok(joined),
        }
    }
}

/// Whether `expr` is a call of a function that makes more than it is given, of
/// which only what it is given tells how much: all of [`TOLD`] and [`GROW`] but
/// those that put together what they are given.
pub(crate) fn makes_more(expr: &Arc<dyn PhysicalExpr>) -> Option<&ScalarFunctionExpr> {
    const AS_MUCH: [&str; 8] = ["arrow_cast", "arrow_try_cast", "make_array", "concat", "overlay", "array_concat", "array_append", "array_prepend"];
    expr.downcast_ref::<ScalarFunctionExpr>().filter(|call| call.fun().inner().is::<Reckoned>() && !AS_MUCH.contains(&call.fun().name()))
}

/// Whether `expr` is a call that is reckoned before it is made: of any of
/// [`TOLD`] and [`GROW`], and of `a || b` where it is.
pub(crate) fn is_reckoned(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<ScalarFunctionExpr>().is_some_and(|call| call.fun().inner().is::<Reckoned>() || call.fun().inner().is::<Joined>())
}

/// The bytes that such a call makes of all of `rows`: what it is given is
/// worked out for it. 0 where that fails, which whoever makes it will find.
pub(crate) fn makes(call: &ScalarFunctionExpr, rows: &RecordBatch) -> u64 {
    let Ok(args) = call.args().iter().map(|arg| arg.evaluate(rows)).collect::<Result<Vec<_>>>() else { return 0 };
    let name = call.fun().name();
    if GROW.contains(&name) { grown(name, &args, rows.num_rows(), 0) } else { made(name, &args, rows.num_rows()) }.bytes
}

/// Why no question may ask for what such a call makes of `rows`, where one value
/// of it is longer than any may be, which fewer rows do not mend.
pub(crate) fn asks_too_much(call: &ScalarFunctionExpr, rows: &RecordBatch, left: &Left) -> Option<Refused> {
    let args = call.args().iter().map(|arg| arg.evaluate(rows)).collect::<Result<Vec<_>>>().ok()?;
    let name = call.fun().name();
    too_long(left, name, all_of(name, &args, rows.num_rows()).longest, call.return_type()).map(Refused::Question)
}

/// What function `name` is to make of all that it is given.
fn all_of(name: &str, args: &[ColumnarValue], rows: usize) -> Made {
    if GROW.contains(&name) { grown(name, args, rows, much(rows)) } else { made(name, args, rows) }
}

/// Why function `name` may not make one value of `longest` bytes, of type `of`.
/// Of a padded text only the reader's own most: how long one may be is the
/// function's to say, in letters and in bytes.
fn too_long(left: &Left, name: &str, longest: u64, of: &DataType) -> Option<String> {
    if is_narrow(of) && longest > i32::MAX as u64 && !PADS.contains(&name) {
        return Some(format!("{name} was asked for a text of {longest} bytes, and one is of no more than {}", i32::MAX));
    }
    (left.longest() > 0 && longest > left.longest())
        .then(|| format!("{name} was asked for one value of {longest} bytes, and this reader makes none of more than {} (--longest-value-mib)", left.longest()))
}

/// Whether it is a text of 32-bit places. One is of 2 GiB at the most, and so are
/// all of a column's together: some of the functions end their thread there.
fn is_narrow(of: &DataType) -> bool {
    matches!(of, DataType::Utf8 | DataType::Binary)
}

/// Whether nothing but constants is given: one value is made of them, whatever
/// the rows.
fn constant(args: &[ColumnarValue]) -> bool {
    args.iter().all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
}

impl ScalarUDFImpl for Reckoned {
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = if constant(&args.args) { 1 } else { args.number_rows };
        match asked(&self.left, self.name(), all_of(self.name(), &args.args, rows), args.return_field.data_type(), &args.args)? {
            Asked::Nothing(nothing) => Ok(ColumnarValue::Scalar(nothing)),
            Asked::Made(_room) => self.of.inner().invoke_with_args(args),
        }
    }

    fn name(&self) -> &str {
        self.of.name()
    }

    fn aliases(&self) -> &[String] {
        self.of.aliases()
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.of.inner().schema_name(args)
    }

    fn signature(&self) -> &Signature {
        self.of.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.of.inner().return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = self.of.inner().return_field_from_args(args)?;
        match fixed(field.data_type()) {
            bytes if bytes > LONGEST_FIXED => datafusion::common::plan_err!("{} was asked for a type whose every value is {bytes} bytes long, and the most is {LONGEST_FIXED}", self.of.name()),
            _ => Ok(field),
        }
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        // One that is written shorter is a new call of the function it was.
        Ok(match self.of.inner().simplify(args, info)? {
            ExprSimplifyResult::Simplified(expr) => ExprSimplifyResult::Simplified(expr.transform_up(|expr| Ok(InPlace::put(&self.left, expr))).data()?),
            as_it_is => as_it_is,
        })
    }

    fn preimage(&self, args: &[Expr], literal: &Expr, info: &SimplifyContext) -> Result<PreimageResult> {
        self.of.inner().preimage(args, literal, info)
    }

    fn conditional_arguments<'a>(&self, args: &'a [Expr]) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        self.of.inner().conditional_arguments(args)
    }

    fn propagate_constraints(&self, interval: &Interval, inputs: &[&Interval]) -> Result<Option<Vec<Interval>>> {
        self.of.inner().propagate_constraints(interval, inputs)
    }

    fn supports_range_key_locality_analysis(&self, types: &[DataType], literals: &[Option<&ScalarValue>]) -> bool {
        self.of.inner().supports_range_key_locality_analysis(types, literals)
    }

    fn struct_field_mapping(&self, literals: &[Option<ScalarValue>]) -> Option<StructFieldMapping> {
        self.of.inner().struct_field_mapping(literals)
    }

    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        self.of.inner().with_updated_config(config).map(|function| ScalarUDF::new_from_impl(Reckoned { of: Arc::new(function), left: self.left.clone() }))
    }

    fn is_strict(&self) -> bool {
        self.of.inner().is_strict()
    }

    fn short_circuits(&self) -> bool {
        self.of.inner().short_circuits()
    }

    fn evaluate_bounds(&self, inputs: &[&Interval]) -> Result<Interval> {
        self.of.inner().evaluate_bounds(inputs)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        self.of.inner().output_ordering(inputs)
    }

    fn preserves_lex_ordering(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.of.inner().preserves_lex_ordering(inputs)
    }

    fn strictly_order_preserving(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.of.inner().strictly_order_preserving(inputs)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.of.inner().coerce_types(arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.of.documentation()
    }

    fn placement(&self, args: &[ExpressionPlacement]) -> ExpressionPlacement {
        self.of.inner().placement(args)
    }
}

/// What a function is told that asks for what it is to make.
enum Asked {
    /// It is little, or there is room, which is held while it is made.
    Made(#[allow(dead_code, reason = "held")] Option<Room>),
    /// It is a constant of a plan that there is no room for: the question is
    /// refused where its making next asks ([`crate::asked::StillAsked`]), and
    /// until then the plan has nothing in the place of its constants.
    /// Were they left as they are written, those that were worked out before
    /// would be copied for each step they stand in, and into its name.
    Nothing(ScalarValue),
}

/// Room for what function `name` is to make of what it is `given`, of type
/// `of`, or why there is none; where that is a constant of a plan that is being
/// made, for all that the plan will hold of its texts.
fn asked(left: &Arc<Left>, name: &str, made: Made, of: &DataType, given: &[ColumnarValue]) -> Result<Asked> {
    let Made { bytes, beside, longest } = made;
    let planning = constant(given).then(crate::whose::here).flatten().filter(|question| !question.is_run());
    if planning.as_ref().is_some_and(|question| question.refused().is_some()) {
        return Ok(Asked::Nothing(ScalarValue::try_from(of)?));
    }
    // A plan that is told is written out at each stage of its making, with all
    // that was worked out for it: past a little of that, what more there is
    // stands in it as it was asked for.
    if planning.as_ref().is_some_and(|question| question.is_explained() && question.planned(bytes, 0) > EXPLAINED) {
        return Err(DataFusionError::Execution(format!("what {name} makes is not worked out for a plan that is told")));
    }
    if bytes < LITTLE || bytes < LEAST && !constant(given) {
        return Ok(Asked::Made(None));
    }
    let narrow = is_narrow(of);
    let refuse = |why: Refused| match &planning {
        Some(question) => {
            question.refuse(why);
            Ok(Asked::Nothing(ScalarValue::try_from(of)?))
        }
        None => Err(DataFusionError::External(Box::new(why))),
    };
    if let Some(why) = too_long(left, name, longest, of) {
        // A text of more than any may be that stands where no row comes to is no
        // fault, and is left as it is written: but not with much beside it that
        // was worked out for it.
        let is_left = narrow && longest > i32::MAX as u64 && given.iter().map(|arg| at_most(arg, 1)).sum::<u64>() <= LEAST;
        return if is_left { Err(DataFusionError::Execution(why)) } else { refuse(Refused::Question(why)) };
    }
    let is_text = |of: &DataType| matches!(of, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Binary | DataType::LargeBinary | DataType::BinaryView);
    let texts = || given.iter().filter(|arg| is_text(&arg.data_type())).map(|arg| at_most(arg, 1)).sum();
    let planned = planning.as_ref().filter(|_| is_text(of)).map_or(0, |question| question.planned(bytes, texts()).saturating_mul(PLANNED).saturating_sub(question.number().bytes()));
    let making = bytes.saturating_add(beside).max(LEAST);
    let what = if planned > making { format!("the plan of the question, with the texts that {name} makes in it,") } else { format!("the function {name}") };
    let room = match left.room(&what, making.max(planned)) {
        Ok(room) => room,
        Err(DataFusionError::External(why)) => match why.downcast::<Refused>() {
            Ok(why) => return refuse(*why),
            Err(why) => return Err(DataFusionError::External(why)),
        },
        Err(why) => return Err(why),
    };
    if narrow && bytes > i32::MAX as u64 {
        return Err(DataFusionError::ArrowError(Box::new(arrow::error::ArrowError::OffsetOverflowError(usize::try_from(bytes).unwrap_or(usize::MAX))), None));
    }
    Ok(Asked::Made(Some(room)))
}

/// How many times over there is to be room for the texts that are worked out
/// as a question is planned. Each step of the making has them to itself, and
/// what an aggregate is of is written out in its names besides: a text of 100
/// MB was held 5 to 12 times over where it stood in a condition, a column or a
/// window, 50 to 95 times in an aggregate, and 160 times in one by a key. Where
/// it stands is not known as it is made. The longest that this lets through had
/// a reader of 8 GiB hold 7.2 GiB.
///
/// What it costs: a question that makes more than a 160th of what the reader has
/// left of such texts, 48 MB on one of 8 GiB, is refused wherever they stand, and
/// one in a condition or a column would have had room for ten times as many.
const PLANNED: u64 = 160;

/// The bytes that are worked out for a plan that is told.
const EXPLAINED: u64 = 1 << 20;

/// Less than this of one value is not looked at.
const LITTLE: u64 = 64 << 10;

/// The most bytes that every value of a type may be.
const LONGEST_FIXED: u64 = 1 << 20;

/// The bytes that every value of a type is, nulls as well, where the type
/// says how many.
fn fixed(of: &DataType) -> u64 {
    match of {
        DataType::FixedSizeBinary(bytes) => (*bytes).max(0) as u64,
        DataType::FixedSizeList(item, length) => ((*length).max(0) as u64).saturating_mul(fixed(item.data_type()).max(1)),
        DataType::Struct(fields) => fields.iter().map(|field| fixed(field.data_type())).fold(0, u64::saturating_add),
        DataType::List(item) | DataType::LargeList(item) | DataType::Map(item, _) => fixed(item.data_type()),
        of => of.primitive_width().unwrap_or(0) as u64,
    }
}

/// The bytes of what a function makes for a batch of rows, those it takes
/// beside while it does, and those of the longest value of it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Made {
    bytes: u64,
    beside: u64,
    longest: u64,
}

impl Made {
    fn and(self, value: u64) -> Made {
        Made { bytes: self.bytes.saturating_add(value), longest: self.longest.max(value), ..self }
    }

    fn with(self, beside: u64) -> Made {
        Made { beside, ..self }
    }

    /// As what is written to the end of what grows as it is: it is moved to
    /// twice the room each time there is no more, and what it was moved from is
    /// the process's still for a while, as much together as it is itself.
    fn as_it_grows(self) -> Made {
        self.with(self.bytes.saturating_mul(2))
    }
}

/// What function `name` makes of `args` for `rows` rows, at the least: none
/// where it is not told by them.
fn made(name: &str, args: &[ColumnarValue], rows: usize) -> Made {
    match (name, args) {
        ("repeat", [text, times]) => {
            let made = each_row(rows, [&lengths(text), &wholes(times)], |[length, times]| length.saturating_mul(times));
            made.with(made.longest)
        }
        // Of so many characters, as long as what fills it has them; a text that is longer is cut.
        // Of a row whose text or filling is null nothing, and of one padded to
        // more letters than a text may have nothing either: the function says
        // why, in its own words, before it makes any. Nor of a filling that is
        // empty, which adds no letter to a text, whatever length is asked for.
        ("lpad" | "rpad", [text, length, fill @ ..]) => {
            let empty = |fill: &ColumnarValue| matches!(fill, ColumnarValue::Scalar(fill) if fill.try_as_str().flatten().is_some_and(str::is_empty));
            let wide = match fill.first() {
                Some(fill @ ColumnarValue::Scalar(_)) => widest(fill),
                _ => 1,
            };
            let fill = fill.first().map_or(Of::One(Some(0)), |fill| if empty(fill) { Of::One(None) } else { there(fill) });
            each_row(rows, [&wholes(length), &there(text), &fill], |[length, _, _]| if length > i32::MAX as u64 { 0 } else { length.saturating_mul(wide) })
        }
        // The number of the row is written out for each, twice.
        ("array_repeat", [item, times]) => {
            let (times, list) = (wholes(times), item.data_type().is_nested());
            let made = each_row(rows, [&sizes(item), &times], |[size, times]| size.saturating_mul(times));
            // And of a list, that of each of its values.
            made.with(each_row(rows, [&times], |[times]| times.saturating_mul(16)).bytes.saturating_add(if list { made.bytes.saturating_mul(2) } else { 0 }))
        }
        ("array_resize", [list, length, fill @ ..]) => {
            let wide = match (list.data_type(), fill.first()) {
                (_, Some(fill)) => sizes(fill).at(0).unwrap_or(8) as u64,
                (DataType::List(item) | DataType::LargeList(item), None) => fixed(item.data_type()).max(1),
                _ => 8,
            };
            let made = each_row(rows, [&wholes(length)], |[length]| length.saturating_mul(wide));
            made.with(made.longest)
        }
        ("range" | "generate_series", [stop]) => each_row(rows, [&wholes(stop)], |[stop]| stop.saturating_mul(8)).as_it_grows(),
        ("range" | "generate_series", [start, stop, step @ ..]) => match (steps(start), steps(stop)) {
            (Some((start, day)), Some((stop, _))) => {
                let step = step.first().map_or(Some(Of::One(Some(1))), |step| strides(step, day));
                let Some(step) = step else { return Made::default() };
                let values = |[start, stop, step]: [i64; 3]| match step {
                    0 => 0,
                    step if (step > 0) == (stop > start) => start.abs_diff(stop) / step.unsigned_abs(),
                    _ => 0,
                };
                let wide = if day == 1 && matches!(start_type(args), DataType::Date32 | DataType::Date64) { 4 } else { 8 };
                (0..rows).filter_map(|row| Some([start.at(row)?, stop.at(row)?, step.at(row)?])).fold(Made::default(), |made, of| made.and(values(of).saturating_mul(wide))).as_it_grows()
            }
            _ => Made::default(),
        },
        _ => Made::default(),
    }
}

/// What is looked at row by row for how much it will be: for one value, or for
/// a batch.
fn much(rows: usize) -> u64 {
    if rows > 1 { LEAST } else { LITTLE }
}

/// What function `name` of [`GROW`] makes of `args` for `rows` rows. None
/// where that is less than `much` at the most, which is seen without a look at
/// each row.
fn grown(name: &str, args: &[ColumnarValue], rows: usize, much: u64) -> Made {
    let given = args.iter().map(|arg| at_most(arg, rows)).fold(0, u64::saturating_add);
    let long = |at: usize| match args.get(at) {
        Some(ColumnarValue::Scalar(one)) => one.try_as_str().flatten().map_or(0, |text| text.len() as u64),
        Some(ColumnarValue::Array(array)) => array.get_buffer_memory_size() as u64,
        None => 0,
    };
    // Of each byte of the text at the most one more of what takes its place.
    let most = match name {
        "replace" | "regexp_replace" => given.saturating_add(at_most(&args[0], rows).saturating_add(rows as u64).saturating_mul(long(2))),
        "array_to_string" => given.saturating_mul(4).saturating_add((at_most(&args[0], rows) / 4 + rows as u64).saturating_mul(long(1).saturating_add(long(2)))),
        "concat_ws" => given.saturating_mul(args.len() as u64),
        "translate" => given.saturating_mul(4),
        _ => given.saturating_mul(2),
    };
    if most < much {
        return Made::default();
    }
    if let Some(made) = unlooked(name, args, rows) {
        return made;
    }
    // By the rows' own values from here on: a part of an array may be a
    // small one of much that is held.
    let given = args.iter().map(|arg| held(arg, rows)).fold(0, u64::saturating_add);
    let one_by_one = |bytes: &dyn Fn(usize) -> Option<u64>| (0..rows).filter_map(bytes).fold(Made::default(), Made::and);
    match (name, args) {
        // Two letters for each byte, or four for three.
        ("encode", [_, how, ..]) => {
            let hex = !matches!(how, ColumnarValue::Scalar(how) if how.try_as_str().flatten().is_some_and(|how| !how.eq_ignore_ascii_case("hex")));
            let bytes = if hex { given.saturating_mul(2) } else { given / 3 * 4 };
            Made { bytes, beside: 0, longest: bytes / rows.max(1) as u64 }.as_it_grows()
        }
        ("array_to_string", [lists, between, nulls @ ..]) => {
            let (Some((lists, one)), between) = (array_of(lists), lengths(between)) else { return Made::default() };
            let Ok(counts) = arrow::compute::kernels::length::length(&lists).and_then(|counts| arrow::compute::cast(&counts, &DataType::Int64)) else { return Made::default() };
            let each = (lists.to_data().get_slice_memory_size().unwrap_or(0) / lists.len().max(1)) as u64;
            // And the text for a null, for as many as a list has on the average.
            let null = nulls.first().map_or(0, |null| at_most(null, 1) / if one { 1 } else { rows.max(1) as u64 });
            let nulls = (nulls_in(&lists) / lists.len().max(1)) as u64;
            let each = each.saturating_add(nulls.saturating_mul(null));
            each_row(rows, [&of(counts.as_primitive::<Int64Type>().iter().collect(), one), &between], |[count, between]| count.saturating_mul(between).saturating_add(each)).as_it_grows()
        }
        ("replace", [text, from, to]) => one_by_one(&|row| {
            let (text, from, to) = (text_at(text, row)?, text_at(from, row)?, text_at(to, row)?);
            let times = text.matches(from).count() as u64;
            Some(text.len() as u64 + (times * to.len() as u64).saturating_sub(times * from.len() as u64))
        })
        .as_it_grows(),
        // The pattern is looked for twice, so only of what may be very much.
        ("regexp_replace", [text, ColumnarValue::Scalar(pattern), to, flags @ ..]) if most >= 4 * LEAST || rows == 1 || much == 0 => {
            let flags = match flags.first() {
                Some(ColumnarValue::Scalar(flags)) => flags.try_as_str().flatten().unwrap_or(""),
                _ => "",
            };
            let pattern = pattern.try_as_str().flatten().unwrap_or("");
            let pattern = regex::RegexBuilder::new(pattern).case_insensitive(flags.contains('i')).multi_line(flags.contains('m')).dot_matches_new_line(flags.contains('s')).build();
            let Ok(pattern) = pattern else { return Made::default() };
            one_by_one(&|row| {
                let (text, to) = (text_at(text, row)?, text_at(to, row)?);
                let times = if flags.contains('g') { pattern.find_iter(text).count() } else { 1 } as u64;
                // What is said to be put back of what was found is no more than the text, each time.
                Some((text.len() as u64).saturating_mul(1 + to.matches(['\\', '$']).count() as u64).saturating_add(times * to.len() as u64))
            })
            .as_it_grows()
        }
        ("replace" | "regexp_replace", _) => Made::default(),
        ("concat_ws", [between, _, ..]) => {
            let between = held(between, rows).saturating_mul(args.len() as u64 - 2);
            let bytes = given.saturating_add(between);
            Made { bytes, beside: 0, longest: bytes / rows.max(1) as u64 }
        }
        // As many letters, each of up to four bytes.
        ("translate", [text, ..]) => {
            let bytes = held(text, rows).saturating_mul(if most < 4 * LEAST && much > 0 { 1 } else { widest(&args[2]) });
            Made { bytes, beside: 0, longest: bytes / rows.max(1) as u64 }.as_it_grows()
        }
        // One after another: the texts are put where they are to stay, and of
        // lists what is one for all rows is written out for each first.
        _ => {
            let made = Made { bytes: given, beside: 0, longest: given / rows.max(1) as u64 };
            if name == "concat" { made } else { made.with(given) }
        }
    }
}

/// What `replace` or `regexp_replace` makes of `args` for `rows` rows, without
/// a look at what each finds, where that can be told. What is put in the place
/// of what is found is no longer than it, and nothing in the place of nothing:
/// no more is made than the text. Or what is found is of one letter that is a
/// byte, and is counted in all the text at once.
///
/// Each look was a pass over every text before the function made it, and took
/// a fifth to a third of its time over texts of 14 KB.
fn unlooked(name: &str, args: &[ColumnarValue], rows: usize) -> Option<Made> {
    let word = |at: usize| match args.get(at)? {
        ColumnarValue::Scalar(one) => one.try_as_str().flatten(),
        ColumnarValue::Array(_) => None,
    };
    let (text, found, to) = (args.first()?, word(1)?, word(2)?);
    let shortest = match name {
        "replace" => found.len(),
        // The pattern as it is asked for, with its flags; what is put back of
        // what was found, never.
        "regexp_replace" if !to.contains(['$', '\\']) => {
            let flags = match args.get(3) {
                Some(_) => word(3)?.replace('g', ""),
                None => String::new(),
            };
            let pattern = if flags.is_empty() { found.to_string() } else { format!("(?{flags}){found}") };
            // One that finds nothing makes no more than the text.
            regex_syntax::parse(&pattern).ok()?.properties().minimum_len().unwrap_or(usize::MAX)
        }
        _ => return None,
    };
    let (bytes, longest) = (held(text, rows), longest_of(text));
    if shortest > 0 && to.len() <= shortest {
        return Some(Made { bytes, beside: 0, longest }.as_it_grows());
    }
    let ([letter], true) = (found.as_bytes(), name == "replace") else { return None };
    let found = values_of(text)?.iter().filter(|byte| *byte == letter).count() as u64;
    let more = (to.len() as u64).saturating_sub(1);
    let longest = longest.saturating_add(longest.min(found).saturating_mul(more));
    // One that may be long is looked at row by row.
    (longest < LEAST).then(|| Made { bytes: bytes.saturating_add(found.saturating_mul(more)), beside: 0, longest }.as_it_grows())
}

/// The bytes of the longest text of `value`.
fn longest_of(value: &ColumnarValue) -> u64 {
    match lengths(value) {
        Of::Each(each) => each.into_iter().flatten().max().unwrap_or(0).max(0) as u64,
        Of::One(one) => one.unwrap_or(0).max(0) as u64,
    }
}

/// The bytes of all the texts of `value` together, where they lie together.
fn values_of(value: &ColumnarValue) -> Option<&[u8]> {
    let ColumnarValue::Array(array) = value else { return value_of(value) };
    match array.data_type() {
        DataType::Utf8 => {
            let texts = array.as_string::<i32>();
            let (from, to) = (*texts.value_offsets().first()? as usize, *texts.value_offsets().last()? as usize);
            texts.values().get(from..to)
        }
        DataType::LargeUtf8 => {
            let texts = array.as_string::<i64>();
            let (from, to) = (*texts.value_offsets().first()? as usize, *texts.value_offsets().last()? as usize);
            texts.values().get(from..to)
        }
        _ => None,
    }
}

fn value_of(value: &ColumnarValue) -> Option<&[u8]> {
    match value {
        ColumnarValue::Scalar(one) => one.try_as_str().flatten().map(str::as_bytes),
        ColumnarValue::Array(_) => None,
    }
}

/// The nulls among the values of `lists`.
fn nulls_in(lists: &ArrayRef) -> usize {
    match lists.data_type() {
        DataType::List(_) => lists.as_list::<i32>().values().null_count(),
        DataType::LargeList(_) => lists.as_list::<i64>().values().null_count(),
        DataType::FixedSizeList(..) => lists.as_fixed_size_list().values().null_count(),
        _ => 0,
    }
}

/// The bytes of the widest letter of a constant text; four, of any other.
fn widest(text: &ColumnarValue) -> u64 {
    match text {
        ColumnarValue::Scalar(text) => text.try_as_str().flatten().map_or(1, |text| text.chars().map(char::len_utf8).max().unwrap_or(1)) as u64,
        ColumnarValue::Array(_) => 4,
    }
}

/// The bytes of `value` for `rows` rows, at the most: a part of an array is
/// taken for all of it.
pub(crate) fn at_most(value: &ColumnarValue, rows: usize) -> u64 {
    match value {
        ColumnarValue::Array(array) => array.get_buffer_memory_size() as u64,
        ColumnarValue::Scalar(one) => (crate::made::long(one) as u64).saturating_mul(rows as u64),
    }
}

/// The bytes of the values of `value` for `rows` rows.
fn held(value: &ColumnarValue, rows: usize) -> u64 {
    match value {
        ColumnarValue::Array(array) => match lengths(value) {
            Of::Each(each) => each.into_iter().flatten().map(|bytes| bytes as u64).sum(),
            Of::One(_) => array.to_data().get_slice_memory_size().unwrap_or(0) as u64,
        },
        one => at_most(one, rows),
    }
}

/// The text of row `row` of `value`.
fn text_at(value: &ColumnarValue, row: usize) -> Option<&str> {
    let array = match value {
        ColumnarValue::Array(array) => array,
        ColumnarValue::Scalar(one) => return one.try_as_str().flatten(),
    };
    if array.is_null(row) {
        return None;
    }
    Some(match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().value(row),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row),
        DataType::Utf8View => array.as_string_view().value(row),
        _ => return None,
    })
}

fn start_type(args: &[ColumnarValue]) -> DataType {
    args[0].data_type()
}

/// A number for every row, or one for all of them; none of a row that has
/// none.
enum Of {
    One(Option<i64>),
    Each(Vec<Option<i64>>),
}

impl Of {
    fn at(&self, row: usize) -> Option<i64> {
        match self {
            Of::One(one) => *one,
            Of::Each(each) => each.get(row).copied().flatten(),
        }
    }
}

/// A value of `bytes` of its numbers for each of `rows` rows that has all of
/// them; one below nought is none.
fn each_row<const N: usize>(rows: usize, of: [&Of; N], bytes: impl Fn([u64; N]) -> u64) -> Made {
    let at = |row: usize| {
        let mut numbers = [0; N];
        for (number, of) in numbers.iter_mut().zip(of) {
            *number = of.at(row)?.max(0) as u64;
        }
        Some(bytes(numbers))
    };
    if of.iter().all(|of| matches!(of, Of::One(_))) {
        let longest = at(0).unwrap_or(0);
        return Made { bytes: longest.saturating_mul(rows as u64), beside: 0, longest };
    }
    (0..rows).filter_map(at).fold(Made::default(), Made::and)
}

fn array_of(value: &ColumnarValue) -> Option<(ArrayRef, bool)> {
    match value {
        ColumnarValue::Array(array) => Some((array.clone(), false)),
        ColumnarValue::Scalar(one) => Some((one.to_array().ok()?, true)),
    }
}

fn of(array: Vec<Option<i64>>, one: bool) -> Of {
    match one {
        true => Of::One(array.first().copied().flatten()),
        false => Of::Each(array),
    }
}

/// Nought for each row of `value` that is not null, none for each that is.
fn there(value: &ColumnarValue) -> Of {
    match value {
        ColumnarValue::Scalar(one) => Of::One((!one.is_null()).then_some(0)),
        ColumnarValue::Array(array) if array.logical_null_count() == 0 => Of::One(Some(0)),
        ColumnarValue::Array(array) => {
            let nulls = array.logical_nulls();
            Of::Each((0..array.len()).map(|row| nulls.as_ref().is_none_or(|nulls| nulls.is_valid(row)).then_some(0)).collect())
        }
    }
}

/// `value` as whole numbers.
fn wholes(value: &ColumnarValue) -> Of {
    let Some((array, one)) = array_of(value) else { return Of::One(None) };
    match arrow::compute::cast(&array, &DataType::Int64) {
        Ok(numbers) => of(numbers.as_primitive::<Int64Type>().iter().collect(), one),
        Err(_) => Of::One(None),
    }
}

/// The bytes of each text of `value`.
fn lengths(value: &ColumnarValue) -> Of {
    let length = |text: Option<&str>| text.map(|text| text.len() as i64);
    let array = match value {
        ColumnarValue::Array(array) => array,
        ColumnarValue::Scalar(one) => return Of::One(length(one.try_as_str().flatten())),
    };
    match array.data_type() {
        DataType::Utf8 => Of::Each(array.as_string::<i32>().iter().map(length).collect()),
        DataType::LargeUtf8 => Of::Each(array.as_string::<i64>().iter().map(length).collect()),
        DataType::Utf8View => Of::Each(array.as_string_view().iter().map(length).collect()),
        _ => Of::One(None),
    }
}

/// The bytes of a value of `value`, of each row's where it is a text and on the
/// average of the rows where not, with the place of it that each repetition is
/// taken by.
fn sizes(value: &ColumnarValue) -> Of {
    if let Of::Each(each) = lengths(value) {
        return Of::Each(each.into_iter().map(|bytes| Some(8 + bytes.unwrap_or(0))).collect());
    }
    let bytes = match value {
        ColumnarValue::Array(array) => array.to_data().get_slice_memory_size().unwrap_or(0) / array.len().max(1),
        one => at_most(one, 1) as usize,
    };
    Of::One(Some(8 + bytes as i64))
}

/// Where a range begins or ends, in steps of its own: whole numbers, days,
/// or nanoseconds; with how many of them a day is, 0 for whole numbers.
fn steps(value: &ColumnarValue) -> Option<(Of, i64)> {
    let (array, one) = array_of(value)?;
    let (as_type, day) = match array.data_type() {
        DataType::Date32 | DataType::Date64 => (DataType::Date32, 1),
        DataType::Timestamp(..) => (DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None), DAY),
        of if of.is_integer() => (DataType::Int64, 0),
        _ => return None,
    };
    let numbers = arrow::compute::cast(&arrow::compute::cast(&array, &as_type).ok()?, &if day == 1 { DataType::Int32 } else { DataType::Int64 }).ok()?;
    let numbers = arrow::compute::cast(&numbers, &DataType::Int64).ok()?;
    Some((of(numbers.as_primitive::<Int64Type>().iter().collect(), one), day))
}

const DAY: i64 = 86_400_000_000_000;

/// How far apart a range's values are, in the same: a month as its longest,
/// so that no more values are reckoned than there are.
fn strides(value: &ColumnarValue, day: i64) -> Option<Of> {
    if day == 0 {
        return Some(wholes(value));
    }
    let (array, one) = array_of(value)?;
    let array = arrow::compute::cast(&array, &DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano)).ok()?;
    let stride = |of: arrow::datatypes::IntervalMonthDayNano| (i64::from(of.months) * 31 + i64::from(of.days)).saturating_mul(day).saturating_add(if day == 1 { of.nanoseconds / DAY } else { of.nanoseconds });
    Some(of(array.as_primitive::<arrow::datatypes::IntervalMonthDayNanoType>().iter().map(|step| step.map(stride)).collect(), one))
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Engine, Options, Unanswered, Within};
    use datafusion::execution::FunctionRegistry;

    const MIB: u64 = 1 << 20;

    /// What plans and runs questions, and may hold `full` MiB beside nothing at
    /// all, with one value of `longest` at the most.
    fn within(full: u64, longest: u64) -> (SessionContext, Arc<Left>) {
        let left = Left::of(full * MIB, longest * MIB, 32 * MIB, || 0, || {});
        let ctx = SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().with_target_partitions(2));
        register(&ctx, &left).unwrap();
        (ctx, left)
    }

    /// What is said for `sql`: its first value, or why it was refused.
    async fn said(ctx: &SessionContext, sql: &str) -> std::result::Result<String, Refused> {
        let of = |why: DataFusionError| {
            let refused = std::iter::successors(Some(&why as &(dyn std::error::Error + 'static)), |cause| cause.source()).find_map(|cause| cause.downcast_ref::<Refused>().cloned());
            refused.unwrap_or_else(|| panic!("{sql}: {why}"))
        };
        let asked = ctx.sql(sql).await.map_err(of)?;
        let task = Arc::new(asked.task_ctx());
        // With fewer rows at a time for a step that makes much of each, where `ctx` was told what is left.
        let plan = asked.create_physical_plan().await.and_then(|plan| crate::made::few_rows(plan, &task)).map_err(of)?;
        let rows = datafusion::physical_plan::collect(plan, task).await.map_err(of)?;
        let first = rows.iter().find(|rows| rows.num_rows() > 0).expect("a row");
        Ok(arrow::util::display::array_value_to_string(first.column(0), 0).unwrap())
    }

    #[tokio::test]
    async fn what_is_told_to_make_more_than_there_is_is_refused_before_it_makes_any() {
        let (ctx, left) = within(200, 100);
        for (what, kind, sql) in [
            // One value of more than any may be: the asker's.
            ("repeat", "question", "select length(repeat('abc', 40000000))"),
            ("rpad", "question", "select length(rpad('a', 200000000))"),
            ("lpad", "question", "select length(lpad('a', 200000000, 'xy'))"),
            ("lpad", "question", "select length(lpad('a', 60000000, 'ü'))"),
            ("range", "question", "select range(0, 2147483647)"),
            ("range", "question", "select cardinality(range(2147483647))"),
            ("range", "question", "select array_length(range(timestamp '2026-01-01', timestamp '2026-01-02', interval '1 microsecond'))"),
            ("generate_series", "question", "select array_length(generate_series(2000000000, 0, -1))"),
            ("array_repeat", "question", "select array_length(array_repeat(1, 100000000))"),
            ("array_resize", "question", "select array_resize([1], 1000000000)"),
            ("array_resize", "question", "select list_resize([1], 1000000000, 0)"),
            ("repeat", "question", "select max(length(repeat('x', value * 1000000))) from range(0, 1000)"),
            // More than there is by their number, which is not the asker's to say.
            ("repeat", "memory", "select max(length(repeat(chr(97 + cast(value % 20 as int)), 200000))) from range(0, 100000)"),
            ("rpad", "memory", "select max(length(rpad(cast(value as varchar), 200000, 'x'))) from range(0, 100000)"),
            ("range", "memory", "select max(array_length(range(value, value + 100000, 2))) from range(0, 8000)"),
            // What makes several times what it is given, or has one long value beside each row's own.
            ("concat", "memory", "select max(length(concat(repeat('x', 100000), cast(value as varchar)))) from range(0, 100000)"),
            ("concat_ws", "memory", "select max(length(concat_ws(repeat('x', 100000), cast(value as varchar), 'y'))) from range(0, 100000)"),
            ("||", "memory", "select max(length(repeat('x', 100000) || cast(value as varchar))) from range(0, 100000)"),
            ("array_concat", "memory", "select max(array_length(array_concat(range(0, 10000), [value]))) from range(0, 100000)"),
            ("array_concat", "memory", "select max(array_length(range(0, 10000) || [value])) from range(0, 100000)"),
            ("make_array", "memory", "select max(array_length([range(0, 10000), [value]])) from range(0, 100000)"),
            ("replace", "memory", "select max(length(replace(repeat('x', 1000 + value % 9), 'x', repeat('y', 60)))) from range(0, 8192)"),
            ("regexp_replace", "memory", "select max(length(regexp_replace(repeat('x', 1000 + value % 9), '.', repeat('y', 60), 'g'))) from range(0, 8192)"),
            ("array_to_string", "memory", "select max(length(array_to_string(range(0, 1000 + value % 9), repeat(',', 60)))) from range(0, 8192)"),
            ("translate", "memory", "select max(length(translate(repeat('x', 5000 + value % 9), 'x', '𝄞'))) from range(0, 8192)"),
            ("encode", "memory", "select max(length(encode(repeat('x', 5000 + value % 9), 'hex'))) from range(0, 8192)"),
        ] {
            let (its, words, why) = match said(&ctx, sql).await {
                Err(Refused::Memory(why)) => ("memory", format!("the function {what} was to make "), why),
                Err(Refused::Question(why)) => ("question", format!("{what} was asked for one value of "), why),
                Ok(said) => panic!("{sql}: {said}"),
            };
            assert!(its == kind && why.contains(&words), "{sql}: {its}: {why}");
            assert_eq!(left.promised(), 0, "{sql}");
        }
        for sql in ["select arrow_cast(null, 'FixedSizeList(2000000000, Int64)')", "select arrow_try_cast(null, 'FixedSizeList(10000, FixedSizeBinary(1000))')", "select arrow_cast(null, 'FixedSizeBinary(2000000000)')"] {
            let why = ctx.sql(sql).await.expect_err("planned").to_string();
            assert!(why.contains("a type whose every value is "), "{sql}: {why}");
        }
        // What is within it is made, and what is none at all.
        for (sql, is) in [
            ("select length(repeat('x', 50000000))", "50000000"),
            ("select length(rpad('a', 50000000))", "50000000"),
            ("select length(repeat('x', -5))", "0"),
            ("select length(concat(repeat('x', 15000000), repeat('y', 15000000)))", "30000000"),
            ("select length(repeat('x', 15000000) || 'y')", "15000001"),
            ("select length(replace(repeat('xy', 2000000), 'xy', 'z'))", "2000000"),
            ("select max(length(repeat('x', 50000000))) from range(0, 8000)", "50000000"),
            // Little of what may be much.
            ("select max(length(replace(repeat('x', 1000 + value % 9), 'y', repeat('y', 60)))) from range(0, 8192)", "1008"),
            ("select max(length(regexp_replace(repeat('x', 1000 + value % 9), 'x$', repeat('y', 60), 'g'))) from range(0, 8192)", "1067"),
            ("select max(length(regexp_replace(repeat('x', 1000 + value % 9), 'x', repeat('y', 60)))) from range(0, 8192)", "1067"),
            ("select arrow_typeof(arrow_cast(null, 'FixedSizeList(1000, Float32)')) <> ''", "true"),
            ("select array_length(range(0, 5000000))", "5000000"),
            ("select array_length(range(date '1000-01-01', date '3000-01-01', interval '1 month'))", "24000"),
            ("select array_length(range(0, 9000000000000000000, 1000000000000000000))", "9"),
            ("select array_length(array_repeat('ab', 1000000))", "1000000"),
            // One that stands where no row comes to is no fault.
            ("select case when value < 0 then repeat('x', 3000000000) else 'none' end from range(0, 3)", "none"),
        ] {
            match said(&ctx, sql).await {
                Ok(said) => assert_eq!(said, is, "{sql}"),
                Err(why) => panic!("{sql}: {why}"),
            }
            assert_eq!(left.promised(), 0, "{sql}");
        }
    }

    /// What `ctx` answers to `sql`, each value of the first column, or why it
    /// does not.
    async fn answered(ctx: &SessionContext, sql: &str) -> std::result::Result<Vec<String>, String> {
        let rows = match ctx.sql(sql).await {
            Ok(asked) => asked.collect().await.map_err(|why| why.to_string())?,
            Err(why) => return Err(why.to_string()),
        };
        let value = |rows: &RecordBatch, row: usize| match rows.column(0).is_null(row) {
            true => "null".to_string(),
            false => arrow::util::display::array_value_to_string(rows.column(0), row).unwrap(),
        };
        Ok(rows.iter().flat_map(|rows| (0..rows.num_rows()).map(move |row| value(rows, row))).collect())
    }

    /// Of a padded text, what a row makes and why one is refused is the
    /// function's own to say: what is reckoned of it only bounds the memory
    /// it is to take.
    #[tokio::test]
    async fn a_text_is_padded_or_refused_as_the_function_has_it() {
        let (ctx, left) = within(200, 100);
        let plain = SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().with_target_partitions(2));
        // Of a text or a filling that is null nothing is made, and no length
        // refused. (Of lengths from the rows the function asks for the room of
        // all of them together, null or not, before it looks at one: so one row.)
        for sql in [
            "select lpad(null, 2147483648 + value) from range(0, 1)",
            "select rpad('x', 2147483648 + value, null) from range(0, 1)",
            "select lpad(case when value < 0 then 'x' end, 120000000) from range(0, 1)",
            "select rpad('x', 120000000, case when value < 0 then 'y' end) from range(0, 1)",
        ] {
            assert_eq!(answered(&ctx, sql).await, Ok(vec!["null".to_string()]), "{sql}");
        }
        // A text padded past what one may be is refused in the function's own
        // words; and where every value is a constant it says so before it
        // looks whether the text is null.
        for (sql, length) in [
            ("select lpad('x', 3000000009)", Some("lpad requested length 3000000009 too large")),
            ("select rpad('x', 3000000009, 'yz')", Some("rpad requested length 3000000009 too large")),
            ("select lpad(cast(value as varchar), 2147483648 + value) from range(0, 1)", Some("lpad requested length 2147483648 too large")),
            ("select lpad(null, 3000000009)", None),
            ("select rpad('x', 3000000009, null)", None),
        ] {
            let said = answered(&ctx, sql).await;
            assert_eq!(said, answered(&plain, sql).await, "{sql}");
            let why = said.as_ref().err().map_or("", String::as_str);
            assert!(length.is_none_or(|words| why.contains(words)) && !why.contains("was asked for"), "{sql}: {said:?}");
        }
        assert_eq!(left.promised(), 0);
        // Of fewer letters than that and more bytes than a text may have,
        // where the reader has no most of its own for one, nothing is made and
        // the text is no fault of the asker's: as the reader says of one that
        // is made, more than a column holds.
        let (wide, left) = within(4000, 0);
        for sql in ["select length(rpad('a', 600000000, '😀'))", "select length(lpad('a', 1100000000, 'é'))"] {
            let why = answered(&wide, sql).await.expect_err(sql);
            assert!(why.contains("Offset overflow error") && !why.contains("was asked for"), "{sql}: {why}");
        }
        assert_eq!(left.promised(), 0);
    }

    /// A text padded with nothing is as long as it was, whatever length is
    /// asked for: with the marks of a reader of 8 GiB it is answered, and the
    /// same length of a filling of one letter is refused.
    #[tokio::test]
    async fn a_text_padded_with_nothing_is_answered_whatever_length_is_asked_for() {
        // The reader's own functions and its look at what a step makes of each
        // row, and not a reader: one goes by what its process holds, which here
        // is every test that runs beside this one.
        let (ctx, left) = within(7_680, 1_638);
        for function in crate::udf::all() {
            ctx.register_udf(function);
        }
        ctx.state_ref().write().config_mut().set_extension(left.clone());
        for pad in ["lpad", "rpad"] {
            // Of one row as many times over as there is to be room for, more than there is; and of one value more than any may be.
            for length in ["1000000000", "2000000000"] {
                let of = |fill: &str| format!("select max(length({pad}('ab', {length} + value, '{fill}'))) from range(0, 3)");
                let empty = said(&ctx, &of("")).await;
                assert!(matches!(&empty, Ok(two) if two == "2"), "{}: {empty:?}", of(""));
                let letter = said(&ctx, &of("x")).await;
                match length {
                    "1000000000" => assert!(matches!(&letter, Err(Refused::Memory(why)) if why.contains("a step of the question was to make 9537 MiB")), "{}: {letter:?}", of("x")),
                    _ => assert!(matches!(&letter, Err(Refused::Question(why)) if why.contains(&format!("{pad} was asked for one value of 2000000000 bytes"))), "{}: {letter:?}", of("x")),
                }
                assert_eq!(left.promised(), 0);
            }
        }
    }

    /// The plan of a question holds what is worked out of nothing but
    /// constants, many times over: where there is no room for it the question
    /// ends there, and is not planned with a part of it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_is_refused_as_it_is_planned_for_what_its_plan_would_hold() {
        // The reader has no mark, for one goes by what its process holds, which here is every test that runs
        // beside this one: its functions are told of 16 GiB, of which nothing is held.
        let engine = Engine::with_catalog(&[], &Options::default(), None).unwrap();
        let left = Left::of(16 << 30, 1 << 30, 32 * MIB, || 0, || {});
        for name in TOLD.into_iter().chain(GROW) {
            let of = engine.ctx.udf(name).unwrap().inner().downcast_ref::<Reckoned>().expect("a function that is reckoned").of.clone();
            engine.ctx.register_udf(ScalarUDF::new_from_impl(Reckoned { of, left: left.clone() }));
        }
        let list = |texts: usize| format!("select array_length([{}]) n", vec!["repeat('x', 1000000)"; texts].join(", "));
        assert!(engine.run(&list(20)).await.unwrap().to_json().unwrap().contains("\"n\":20"));
        assert_eq!(left.refused(), 0);
        let Err(Unanswered::Memory(why)) = engine.run_within(&list(600), Within::default()).await else { panic!("answered") };
        assert!(why.to_string().starts_with("the plan of the question, with the texts that repeat makes in it, was to make "), "{why}");
        assert_eq!(left.refused(), 1);
        for texts in ["repeat('x', 700000000)", "'a' || repeat('x', 200000000) || repeat('y', 200000000)", "encode(repeat('x', 200000000), 'hex')"] {
            assert!(matches!(engine.run_within(&format!("select length({texts}) n"), Within::default()).await, Err(Unanswered::Memory(_))), "{texts}");
        }
        assert!(matches!(engine.run_within("select range(0, 2000000000) n", Within::default()).await, Err(Unanswered::Question(_))));
        assert!(engine.run("select length(repeat('x', 20000000)) n").await.unwrap().to_json().unwrap().contains("\"n\":20000000"));
        // And a reader counts what its own functions refuse: this one the same, for more than its mark, whatever its process holds.
        let marked = Engine::with_catalog(&[], &Options { memory_full_bytes: 1 << 30, memory_watch: false, ..Options::default() }, None).unwrap();
        assert!(matches!(marked.run_within("select length(repeat('x', 20000000)) n", Within::default()).await, Err(Unanswered::Memory(_))));
        assert_eq!(marked.steps_refused(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_plan_that_is_told_has_no_long_constants_written_out() {
        let engine = Engine::with_catalog(&[], &Options::default(), None).unwrap();
        let told = async |sql: &str| engine.run(sql).await.unwrap().to_json().unwrap();
        for sql in ["explain select repeat('x', 5000000) x", "explain verbose select value from range(0, 9) order by translate(repeat('a', 5000000), 'a', 'b'), value", "explain analyze select length(repeat('x', 5000000) || value) n from range(0, 9)"] {
            let plan = told(sql).await;
            assert!(plan.contains("5000000") && plan.len() < 200_000, "{sql}: {}", plan.len());
        }
        // All of them together, and what is little is worked out.
        let many = told(&format!("explain select {}", (0..40).map(|at| format!("repeat('{}', 100000) c{at}", at % 10)).collect::<Vec<_>>().join(", "))).await;
        assert!(many.contains("0000000000") && many.contains("repeat(") && many.len() < 8 << 20, "{}", many.len());
        assert!(told("explain select repeat('ab', 3) x").await.contains("ababab"));
    }

    #[tokio::test]
    async fn two_texts_put_together_are_named_as_they_were_and_ask_only_beside_long_ones() {
        let ((ctx, _), plain) = (within(200, 100), SessionContext::new());
        for (sql, asks) in [
            ("select 'a' || column1 from (values ('b'))", false),
            ("select 'a' || column1 || repeat('x', 3) || upper(column1 || 'c') from (values ('b'))", true),
            ("select column1 || 'c' as d, count(*) from (values ('b')) group by column1 || 'c' having length(repeat(column1 || 'c', 2)) > 1", true),
            ("select column1 || ('c' || (column1 || 'd')) || (column1 = 'b' || 'x'), max(repeat(column1, 2)) over (partition by column1 || 'c' order by column1 || 'd') from (values ('b')) order by column1 || 'e'", true),
            ("select a.column1 || 'c', b.d from (values ('b')) a join (select column1 || 'c' as d, repeat(column1, 2) from (values ('b'))) b on a.column1 || 'c' = b.d where a.column1 || 'x' in (select column1 || 'x' from (values ('b')))", true),
            ("select string_agg(repeat(column1, 2) || 'd', ',' order by column1 || 'c') from (values ('b'))", true),
            ("select first_value(repeat(column1, 2) order by column1 || 'c'), count(distinct column1 || 'c') filter (where column1 || 'c' <> '') from (values ('b')) group by grouping sets ((column1 || 'c'), ())", true),
            ("with a as (select column1 || 'c' from (values ('b'))) select *, lag(repeat('x', 3) || 'd') over (order by (select max(column1 || 'c') from (values ('b')))) from a union all select column1 || 'c', 'e' from (values ('b')) order by 1", true),
        ] {
            let (ours, theirs) = (ctx.sql(sql).await.unwrap(), plain.sql(sql).await.unwrap());
            let name = |of: &datafusion::prelude::DataFrame| of.schema().field(0).name().clone();
            assert_eq!(name(&ours), name(&theirs), "{sql}");
            let made = ours.clone().create_physical_plan().await.unwrap();
            assert_eq!(datafusion::physical_plan::displayable(made.as_ref()).indent(false).to_string().contains("||("), asks, "{sql}");
            let (ours, theirs) = (ours.collect().await.unwrap(), theirs.collect().await.unwrap());
            assert_eq!(ours[0].schema().field(0).name(), theirs[0].schema().field(0).name(), "{sql}");
            assert_eq!(arrow::util::pretty::pretty_format_batches(&ours).unwrap().to_string(), arrow::util::pretty::pretty_format_batches(&theirs).unwrap().to_string(), "{sql}");
        }
    }

    /// A function that DataFusion did not have when these were gone over is to
    /// be looked at: how long what it makes may be, for what it is given, and
    /// for what number.
    #[test]
    fn every_function_has_been_looked_at() {
        let mut known: Vec<&str> = LOOKED_AT.split_whitespace().chain(TOLD).chain(GROW).collect();
        known.sort_unstable();
        let state = Engine::with_catalog(&[], &Options::default(), None).unwrap().ctx.state();
        let mut names: Vec<&str> = state.scalar_functions().values().map(|function| function.name()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names, known);
    }

    const LOOKED_AT: &str = "
        abs acos acosh array_add array_any_value array_avg array_compact array_dims array_distance array_distinct array_element array_except array_has
        array_has_all array_has_any array_intersect array_length array_max array_min array_ndims array_normalize array_pop_back array_pop_front array_position
        array_positions array_product array_remove array_remove_all array_remove_n array_replace array_replace_all array_replace_n array_reverse array_scale
        array_slice array_sort array_subtract array_sum array_union arrays_zip arrow_field arrow_metadata arrow_typeof ascii asin asinh atan atan2 atanh
        attribute bit_length btrim cardinality cast_to_type cbrt ceil character_length chr coalesce contains cos cosh cosine_distance cot current_date
        current_time date_bin date_part date_trunc decode degrees empty ends_with exp factorial file_row_index find_in_set flatten floor from_unixtime gcd
        get_field greatest initcap inner_product input_file_name isnan iszero lcm least left levenshtein ln log log10 log2 lower ltrim make_date make_time map
        map_entries map_extract map_keys map_values named_struct nanvl now nullif nvl nvl2 octet_length pi power radians random regexp_count regexp_instr
        regexp_like regexp_match reverse right round rtrim signum sin sinh split_part sqrt starts_with string_to_array strpos struct substr substr_index tan
        tanh timezone to_char to_date to_hex to_local_time to_time to_timestamp to_timestamp_micros to_timestamp_millis to_timestamp_nanos
        to_timestamp_seconds to_unixtime trunc try_cast_to_type union_extract union_tag upper uuid version with_metadata word_any word_pattern
        word_phrase word_prefix word_terms
        digest md5 sha224 sha256 sha384 sha512
    ";

    /// What is put in the place of what `replace` and `regexp_replace` find, where
    /// it is no longer, is reckoned without a look at each row: it is no more
    /// than the text. And where `replace` finds one letter, by a count of it in
    /// all the text. In 1.0.3 as it was first made each looked at every row.
    #[test]
    fn what_cannot_grow_is_reckoned_without_a_look_at_each_row() {
        let texts = ColumnarValue::Array(Arc::new(arrow::array::StringArray::from(vec!["an id 0a1b2c3d and  so", "", "abc   abc", "deadbeef!"])));
        let word = |word: &str| ColumnarValue::Scalar(ScalarValue::from(word));
        let (ctx, _) = within(4000, 0);
        let all = held(&texts, 4);
        for (name, args, bytes) in [
            ("replace", vec![texts.clone(), word("e"), word("E")], Some(all)),
            ("replace", vec![texts.clone(), word("abc"), word("")], Some(all)),
            // Six of it, each made two.
            ("replace", vec![texts.clone(), word("a"), word("bb")], Some(all + 6)),
            ("regexp_replace", vec![texts.clone(), word("[0-9a-f]{8}"), word("<id>"), word("g")], Some(all)),
            ("regexp_replace", vec![texts.clone(), word("\\s+"), word(" "), word("g")], Some(all)),
            ("regexp_replace", vec![texts.clone(), word("ABC"), word("xyz"), word("gi")], Some(all)),
            ("regexp_replace", vec![texts.clone(), word("z{4}"), word("abcd")], Some(all)),
            // What may be longer than what it finds, or is put back of it, is looked at.
            ("replace", vec![texts.clone(), word(""), word("x")], None),
            ("replace", vec![texts.clone(), word("ab"), word("xyz")], None),
            ("regexp_replace", vec![texts.clone(), word("[0-9]+"), word("<n>"), word("g")], None),
            ("regexp_replace", vec![texts.clone(), word("x*"), word("y"), word("g")], None),
            ("regexp_replace", vec![texts.clone(), word("(a)bc"), word("$1"), word("g")], None),
        ] {
            let made = unlooked(name, &args, 4);
            assert_eq!(made.map(|made| made.bytes), bytes, "{name} {args:?}");
            // And it is what is reckoned: a look at each row would find less of
            // some, and more of others.
            let reckoned = grown(name, &args, 4, 0);
            if let Some(made) = made {
                assert_eq!((reckoned.bytes, reckoned.longest), (made.bytes, made.longest), "{name} {args:?}");
            }
            // It is no less than what is made.
            let of = ctx.udf(name).unwrap();
            let fields: Vec<FieldRef> = args.iter().map(|arg| Arc::new(Field::new("a", arg.data_type(), true))).collect();
            let scalars: Vec<Option<&ScalarValue>> = args.iter().map(|arg| if let ColumnarValue::Scalar(one) = arg { Some(one) } else { None }).collect();
            let return_field = of.inner().return_field_from_args(ReturnFieldArgs { arg_fields: &fields, scalar_arguments: &scalars }).unwrap();
            let its = of.invoke_with_args(ScalarFunctionArgs { args: args.clone(), arg_fields: fields, number_rows: 4, return_field, config_options: Arc::default() }).unwrap().to_array(4).unwrap();
            let longest = (0..4).map(|row| crate::made::bytes_of(&its.slice(row, 1)) as u64).max().unwrap();
            assert!(reckoned.bytes >= crate::made::bytes_of(&its) as u64 && reckoned.longest >= longest, "{name} {args:?}: {reckoned:?}");
        }
    }

    /// What each function is reckoned to make beside what it makes, for some
    /// of what it may be given.
    #[test]
    fn what_is_reckoned_is_what_is_made() {
        let (ctx, _) = within(4000, 0);
        let text = |text: String| ColumnarValue::Array(Arc::new(arrow::array::StringArray::from(vec![text.as_str(), "", text.as_str()])));
        let whole = |numbers: [Option<i64>; 3]| ColumnarValue::Array(Arc::new(arrow::array::Int64Array::from(numbers.to_vec())));
        let one = |n: i64| ColumnarValue::Scalar(ScalarValue::Int64(Some(n)));
        let word = |word: &str| ColumnarValue::Scalar(ScalarValue::from(word));
        let list = |values: usize| ColumnarValue::Scalar(ScalarValue::List(ScalarValue::new_list_nullable(&vec![ScalarValue::Int64(Some(7)); values], &DataType::Int64)));
        let nulls = |values: usize| ColumnarValue::Scalar(ScalarValue::List(ScalarValue::new_list_nullable(&vec![ScalarValue::Int64(None); values], &DataType::Int64)));
        let xs = |letters: usize| text("xy".repeat(letters / 2));
        let bytes = |many: usize| ColumnarValue::Array(Arc::new(arrow::array::BinaryArray::from(vec![vec![7; many].as_slice(), b"", b"a"])));
        let cases: Vec<(&str, Vec<ColumnarValue>)> = vec![
            ("repeat", vec![text("abc".into()), whole([Some(1000), Some(5), Some(-1)])]),
            ("repeat", vec![word("ab"), one(100_000)]),
            ("lpad", vec![text("ab".into()), one(100_000), word("ü")]),
            ("rpad", vec![text("ab".into()), whole([Some(3), Some(4), Some(100_000)])]),
            ("range", vec![one(0), whole([Some(1000), Some(-10), None])]),
            ("range", vec![one(1000)]),
            ("generate_series", vec![one(10_000), one(0), one(-2)]),
            ("array_repeat", vec![one(7), one(10_000)]),
            ("array_repeat", vec![xs(100), whole([Some(1000), None, Some(3)])]),
            ("array_resize", vec![list(3), one(10_000), one(7)]),
            ("make_array", vec![word(&"x".repeat(9_000_000)), text("ab".into())]),
            ("concat", vec![xs(10_000_000), xs(10_000_000), word("z")]),
            ("concat_ws", vec![word(&"-".repeat(6_000_000)), xs(1000), xs(1000), xs(1000)]),
            ("overlay", vec![xs(20_000_000), xs(1000), one(5)]),
            ("array_concat", vec![list(1_000_000), list(1_000_000)]),
            ("array_append", vec![list(1_000_000), whole([Some(1), Some(2), Some(3)])]),
            ("array_prepend", vec![whole([Some(1), Some(2), Some(3)]), list(1_000_000)]),
            ("array_to_string", vec![list(100_000), word("-----------------------------")]),
            ("array_to_string", vec![nulls(100_000), word("-"), word("a word for what is null")]),
            ("encode", vec![bytes(20_000_000), word("hex")]),
            ("encode", vec![bytes(40_000_000), word("base64")]),
            ("replace", vec![xs(1_000_000), word("x"), word("a word that is long")]),
            ("regexp_replace", vec![xs(4_000_000), word("[x]"), word("a word that is long"), word("g")]),
            ("regexp_replace", vec![xs(4_000_000), word("(xy)"), word("\\1 and a word"), word("g")]),
            ("translate", vec![xs(40_000_000), word("x"), word("𝄞")]),
        ];
        for name in TOLD.into_iter().chain(GROW).filter(|name| !name.starts_with("arrow_")) {
            assert!(cases.iter().any(|(tried, _)| *tried == name), "{name} is not tried");
        }
        for (name, args) in cases {
            let rows = if constant(&args) { 1 } else { 3 };
            let reckoned = if GROW.contains(&name) { grown(name, &args, rows, much(rows)) } else { made(name, &args, rows) };
            let of = ctx.udf(name).unwrap();
            let fields: Vec<FieldRef> = args.iter().map(|arg| Arc::new(Field::new("a", arg.data_type(), true))).collect();
            let scalars: Vec<Option<&ScalarValue>> = args.iter().map(|arg| if let ColumnarValue::Scalar(one) = arg { Some(one) } else { None }).collect();
            let return_field = of.inner().return_field_from_args(ReturnFieldArgs { arg_fields: &fields, scalar_arguments: &scalars }).unwrap();
            let its = of.invoke_with_args(ScalarFunctionArgs { args, arg_fields: fields, number_rows: rows, return_field, config_options: Arc::default() }).unwrap_or_else(|why| panic!("{name}: {why}")).to_array(rows).unwrap();
            let is = crate::made::bytes_of(&its) as u64;
            let longest = (0..rows).map(|row| crate::made::bytes_of(&its.slice(row, 1)) as u64).max().unwrap();
            assert!(is >= 3000 && reckoned.bytes >= is * 9 / 10 && reckoned.bytes <= is * 5, "{name}: {reckoned:?} for {is}");
            // Of some that make several times what they are given it is what the values are on the average.
            let least = if GROW.contains(&name) { longest / rows as u64 } else { longest };
            assert!(reckoned.longest >= least * 6 / 10 && reckoned.longest <= longest * 5, "{name}: {reckoned:?} for {longest} at the longest");
        }
        // What no count is large enough for.
        assert_eq!(made("repeat", &[word("ab"), one(i64::MAX)], 8192), Made { bytes: u64::MAX, beside: u64::MAX - 1, longest: u64::MAX - 1 });
        assert_eq!(made("range", &[one(i64::MIN), one(i64::MAX)], 1).longest, u64::MAX);
        assert_eq!(made("range", &[one(0), one(10), one(0)], 1), Made::default());
    }
}
