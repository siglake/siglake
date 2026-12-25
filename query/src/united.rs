//! What a union says of its columns is said again once the question is made
//! shorter.
//!
//! A column carries notes beside its type: those a table's columns have name
//! the column in the file. DataFusion 56 writes down what the columns of a
//! `UNION` carry before it makes the question shorter, and never again. Making
//! it shorter can take a note away: `coalesce(log_attributes['m'], '')` carries
//! what its attribute carries, and the `case` it is written out as carries
//! nothing. What the union was to give and what its parts give then differ by
//! the note, and DataFusion refuses to group such rows ("Physical input schema
//! should be the same as the one converted from logical input schema"): a
//! question with nothing wrong in it, told as a fault of the reader.
//!
//! [`Said`] is a rule behind all others that says it again from the parts, as
//! the plan that is run does. It changes notes and nothing else: where a name,
//! a type or whether a value may be missing would come out otherwise, what was
//! said stays.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::DFSchema;
use datafusion::error::Result;
use datafusion::logical_expr::{LogicalPlan, Union};
use datafusion::optimizer::analyzer::type_coercion::coerce_union_schema;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

/// The rule. See the module.
#[derive(Debug)]
pub(crate) struct Said;

impl Said {
    /// `rules`, and this one behind them.
    pub(crate) fn behind(mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
        rules.push(Arc::new(Said));
        rules
    }
}

/// Whether the two differ, and by nothing but what is noted beside a column.
fn differ_by_notes(was: &DFSchema, is: &DFSchema) -> bool {
    let same = |((of, a), (from, b)): ((Option<&_>, &Arc<arrow::datatypes::Field>), (Option<&_>, &Arc<arrow::datatypes::Field>))| of == from && a.name() == b.name() && a.data_type() == b.data_type() && a.is_nullable() == b.is_nullable();
    was != is && was.fields().len() == is.fields().len() && was.iter().zip(is.iter()).all(same)
}

impl OptimizerRule for Said {
    fn name(&self) -> &str {
        "what_a_union_says"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        if !plan.exists(|node| Ok(matches!(node, LogicalPlan::Union(_))))? {
            return Ok(Transformed::no(plan));
        }
        // From the parts up, so that each step is told of what is under it.
        plan.transform_up_with_subqueries(|node| {
            let anew = match &node {
                LogicalPlan::Union(union) => LogicalPlan::Union(Union { inputs: union.inputs.clone(), schema: Arc::new(coerce_union_schema(&union.inputs)?) }),
                LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_) | LogicalPlan::Join(_) => node.clone().recompute_schema()?,
                _ => return Ok(Transformed::no(node)),
            };
            Ok(match differ_by_notes(node.schema(), anew.schema()) {
                true => Transformed::yes(anew),
                false => Transformed::no(node),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A list of rows as a table whose column carries a note, as a table's
    /// columns do, in `engine`.
    fn table(engine: &crate::Engine, name: &str, note: Option<&str>) {
        use arrow::array::{ArrayRef, RecordBatch, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        let field = Field::new("a", DataType::Utf8, true).with_metadata(note.map(|note| ("id".to_string(), note.to_string())).into_iter().collect::<std::collections::HashMap<_, _>>());
        let rows = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(StringArray::from(vec![Some("x"), None, Some("y")])) as ArrayRef]).unwrap();
        engine.ctx.register_batch(name, rows).unwrap();
    }

    #[tokio::test]
    async fn a_union_is_grouped_whatever_its_parts_carry_beside_their_types() {
        let engine = crate::Engine::new(&[], &crate::Options::default()).unwrap();
        for (name, note) in [("one", Some("1")), ("two", Some("2")), ("bare", None)] {
            table(&engine, name, note);
        }
        let made = |a: &str| format!("coalesce({a}, 'none')");
        for first in ["one", "bare"] {
            for (left, right) in [("a".to_string(), made("a")), (made("a"), made("a")), (made("a"), "a".to_string()), ("a".to_string(), "a".to_string())] {
                for within in ["select k, count(*) as n from (U) group by k order by k", "select k, count(*) as n from (select k from (U) where k <> 'q') as w group by k order by k", "select count(distinct k) as n from (select v.k from (U) v join two on v.k = two.a) as w"] {
                    let sql = within.replace('U', &format!("select {left} as k from {first} union all select {right} as k from two"));
                    let answer = engine.run(&sql).await.unwrap_or_else(|error| panic!("{sql}: {error:?}"));
                    assert!(answer.rows > 0, "{sql}");
                }
            }
        }
    }

    /// What is said otherwise than by a note stays as it was, and a plan
    /// without a union is the plan it was.
    #[tokio::test]
    async fn nothing_but_a_note_is_said_again() {
        use arrow::datatypes::{DataType, Field, Schema};
        let schema = |name: &str, data_type: DataType, nullable: bool, note: &str| DFSchema::try_from(Schema::new(vec![Field::new(name, data_type, nullable).with_metadata(std::collections::HashMap::from([("id".to_string(), note.to_string())]))])).unwrap();
        let was = schema("a", DataType::Utf8, true, "1");
        for (is, differ) in [(was.clone(), false), (schema("a", DataType::Utf8, true, "2"), true), (schema("b", DataType::Utf8, true, "2"), false), (schema("a", DataType::Int64, true, "2"), false), (schema("a", DataType::Utf8, false, "2"), false)] {
            assert_eq!(differ_by_notes(&was, &is), differ, "{is:?}");
        }
        let engine = crate::Engine::new(&[], &crate::Options::default()).unwrap();
        table(&engine, "one", Some("1"));
        let plan = engine.ctx.state().create_logical_plan("select a, count(*) from one group by a").await.unwrap();
        assert!(!Said.rewrite(plan, &datafusion::optimizer::OptimizerContext::new()).unwrap().transformed);
    }
}
