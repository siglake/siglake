//! A plan is not made cheaper at the price of being refused.
//!
//! Once a plan's rows are in the order and in the parts that each step asks for,
//! DataFusion 56 goes on to take columns that nobody needs out of its lower steps
//! (`ProjectionPushdown`). A step can hold its rows in order by what it knows of
//! their columns: where every row has the same `k`, rows sorted by `n` alone are
//! in the order of `k, n`. The rule can take away what that is known by. The rows
//! are in order still, but nothing says so any more, and the last look at the
//! plan refuses it (`SanityCheckPlan`): a question with nothing wrong in it, told
//! as its asker's fault.
//!
//! [`Unbroken`] is that rule with a look at what it made. A plan in which each
//! step had what it asked for, and has it no longer, is left as it was. It then
//! hands on a column more than it needs to, and is right. The look is what the
//! last one is, which is most of what a long sort key takes to plan, so it is not
//! taken where no step knows a value that all its rows have: nothing can be lost
//! there.

use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNode;
use datafusion::error::Result;
use datafusion::physical_optimizer::sanity_checker::input_requirements_hold;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

/// The rule that is looked at. See the module.
const LOOKED_AT: &str = "ProjectionPushdown";

/// See the module.
#[derive(Debug)]
pub(crate) struct Unbroken(Arc<dyn PhysicalOptimizerRule + Send + Sync>);

impl Unbroken {
    /// `rules`, with that one looked at wherever it stands among them.
    pub(crate) fn of(rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>) -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
        rules.into_iter().map(|rule| if rule.name() == LOOKED_AT { Arc::new(Unbroken(rule)) } else { rule }).collect()
    }

    /// What `rule` makes of `plan`, or `plan` where that broke it.
    fn looked_at(plan: Arc<dyn ExecutionPlan>, rule: impl FnOnce(Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let known = plan.exists(|step| Ok(!step.equivalence_properties().constants().is_empty()))?;
        let made = rule(plan.clone())?;
        Ok(match !known || Arc::ptr_eq(&made, &plan) || input_requirements_hold(&made) || !input_requirements_hold(&plan) {
            true => made,
            false => plan,
        })
    }
}

impl PhysicalOptimizerRule for Unbroken {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        Self::looked_at(plan, |plan| self.0.optimize(plan, config))
    }

    fn optimize_with_context(&self, plan: Arc<dyn ExecutionPlan>, context: &dyn PhysicalOptimizerContext) -> Result<Arc<dyn ExecutionPlan>> {
        Self::looked_at(plan, |plan| self.0.optimize_with_context(plan, context))
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

#[cfg(test)]
mod tests {
    /// Rows sorted by what a condition holds equal to a value, and by more: the
    /// plan was right, and was refused by the last look at it. The rows are those
    /// of the same question with nothing held equal, and in their order.
    #[tokio::test]
    async fn rows_are_sorted_by_what_is_held_equal_to_a_value() {
        use crate::short::tests::{made, put_as, records};
        use siglake::{batch::Shape, parquet_out::ParquetOptions};
        let dir = std::env::temp_dir().join(format!("siglake-unbroken-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (location, store, mut table) = made(&dir, "logs").await;
        for file in 0..4 {
            put_as(&store, &mut table, &format!("f{file}"), &records(file * 100, 100, "prompt"), Shape::Otel, true, &ParquetOptions::default()).await;
        }
        let engine = crate::Engine::with_catalog(&[("logs".to_string(), location)], &crate::Options::default(), None).unwrap();
        let rows = async |sql: &str| serde_json::from_slice::<Vec<serde_json::Value>>(&engine.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err}")).written.concat()).unwrap();
        let k = "coalesce(log_attributes['model'], log_attributes['tool'])";
        let of = |where_: &str| format!("select {k} as k, timestamp_ns as n from logs where substr(body, 1, 40) not between '' and '!' and ({k} = '' or service_name > ''){where_} order by k, n");
        let all = rows(&of("")).await;
        assert!(!all.is_empty());
        let mut values: Vec<&str> = all.iter().map(|row| row["k"].as_str().unwrap()).collect();
        values.dedup();
        for value in values.iter().take(5) {
            let of_it: Vec<_> = all.iter().filter(|row| row["k"] == **value).cloned().collect();
            for limit in ["", " limit 9223372036854775807", " limit 7"] {
                let sql = format!("{}{limit}", of(&format!(" and {k} = '{}'", value.replace('\'', "''"))));
                assert_eq!(rows(&sql).await, of_it[..if limit == " limit 7" { of_it.len().min(7) } else { of_it.len() }], "{sql}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
