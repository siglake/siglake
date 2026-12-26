//! The making of a plan ends where nobody waits for it any more.
//!
//! A plan is made in one turn on a thread. A task is ended between its turns, so
//! a question whose asker had gone, or was told that its time was over, was
//! planned to its end all the same, and so was one given up for the memory it
//! held: with the thread it was on, a processor's time and all it held until
//! then. Nothing outside can end a turn.
//!
//! The making can end itself. It is a list of DataFusion's rules, each run over
//! the plan a few times and most of them step by step. Each stands behind
//! [`Asked`] here, which looks, before a step, whether the question is still
//! asked for ([`still`]) and fails if it is not: the plan is let go of there, and
//! the thread with it.
//!
//! What this does not end is one rule at one step. A filter that is written out
//! to a million parts in one go is made whole before anything is looked at, and
//! what makes the physical plan of the logical one does so in one go but for the
//! scans in it. These are for what a question is let take before it is planned
//! ([`crate::chains`], [`crate::written`], [`crate::made_first`]).
//!
//! Nor is such a step to keep one of the threads that a reader answers questions
//! on: a reader with as many of them as it has threads answered nobody. So the
//! steps of a question that is long to plan are run [`aside`]. No more of them
//! are at once than there were when each kept a thread ([`Turns`]), since nothing
//! counts what a plan holds while it is made; one more waits, and has no thread
//! while it does.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::session_state::SessionState;
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::{AnalyzerRule, ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::chains::SIZE;
use crate::held::LetGo;

/// Fails where the question whose plan this task makes is given up: its asker
/// is gone or was told that its time is over, or it held the most as the
/// reader came near the end of its memory. Whoever asked has been told why by
/// then: this says only that the reader has let go of it, as elsewhere.
pub(crate) fn still() -> Result<()> {
    match crate::held::is_let_go() || crate::whose::is_over() {
        true => Err(DataFusionError::External(Box::new(LetGo))),
        false => Ok(()),
    }
}

/// From how much on a question is long to plan, as [`SIZE`] counts it: about a
/// tenth of a second.
pub(crate) const LONG: f64 = SIZE / 100.0;

/// How many questions that are long to plan a reader plans at once.
#[derive(Clone, Debug)]
pub(crate) struct Turns(Arc<Semaphore>);

impl Turns {
    /// As many as it has threads.
    pub(crate) fn of(threads: usize) -> Turns {
        Turns(Arc::new(Semaphore::new(threads.max(1))))
    }
}

/// The turn of this task's question at being planned, if it is long to plan
/// ([`crate::held::takes_long`]): from here on until it is let go of.
pub(crate) async fn turn(state: &SessionState) -> Option<OwnedSemaphorePermit> {
    let turns = state.config().get_extension::<Turns>().filter(|_| crate::held::is_long())?;
    turns.0.clone().acquire_owned().await.ok()
}

/// Whether this task's question is to be planned beside the threads that answer
/// questions. One thread alone has none to take its place.
fn beside() -> bool {
    crate::held::is_long() && Handle::try_current().is_ok_and(|on| on.runtime_flavor() == RuntimeFlavor::MultiThread)
}

/// `step` of a plan's making, which is one turn on a thread. For a question that
/// is long to plan that thread is none of those that answer questions for as long
/// as the step runs: another takes its place among them. That takes some
/// microseconds, which a short one does without.
pub(crate) fn aside<T>(step: impl FnOnce() -> T) -> T {
    match beside() {
        true => tokio::task::block_in_place(step),
        false => step(),
    }
}

/// [`aside`], for a step that waits for others in between. It cannot be ended
/// from outside then, and looks itself whether the question is still asked for.
pub(crate) async fn aside_of<T>(step: impl Future<Output = Result<T>>) -> Result<T> {
    if !beside() {
        return step.await;
    }
    tokio::task::block_in_place(|| {
        Handle::current().block_on(async {
            let mut step = std::pin::pin!(step);
            loop {
                match tokio::time::timeout(Duration::from_millis(50), &mut step).await {
                    Ok(made) => return made,
                    Err(_) => still()?,
                }
            }
        })
    })
}

/// A rule, run while the question is asked for still.
pub(crate) struct Asked<R: ?Sized>(Arc<R>);

impl<R: ?Sized> Asked<R> {
    /// `rules`, each run so.
    pub(crate) fn of(rules: Vec<Arc<R>>) -> Vec<Asked<R>> {
        rules.into_iter().map(Asked).collect()
    }
}

/// As the rule says itself.
impl<R: std::fmt::Debug + ?Sized> std::fmt::Debug for Asked<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// The rules of the three kinds that a plan is made by, each run so.
pub(crate) fn analyzing(rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>) -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    Asked::of(rules).into_iter().map(|rule| Arc::new(rule) as _).collect()
}

pub(crate) fn optimizing(rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    Asked::of(rules).into_iter().map(|rule| Arc::new(rule) as _).collect()
}

pub(crate) fn arranging(rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>) -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    Asked::of(rules).into_iter().map(|rule| Arc::new(rule) as _).collect()
}

impl AnalyzerRule for Asked<dyn AnalyzerRule + Send + Sync> {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        still()?;
        self.0.analyze(plan, config)
    }
}

impl OptimizerRule for Asked<dyn OptimizerRule + Send + Sync> {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        still()?;
        self.0.rewrite(plan, config)
    }
}

impl PhysicalOptimizerRule for Asked<dyn PhysicalOptimizerRule + Send + Sync> {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        still()?;
        aside(|| self.0.optimize(plan, config))
    }

    fn optimize_with_context(&self, plan: Arc<dyn ExecutionPlan>, context: &dyn PhysicalOptimizerContext) -> Result<Arc<dyn ExecutionPlan>> {
        still()?;
        aside(|| self.0.optimize_with_context(plan, context))
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::held::{leaving, Leave};
    use datafusion::optimizer::{Optimizer, OptimizerContext};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    /// A rule that does what it is told, and says how often it was run.
    struct Runs(AtomicUsize, Box<dyn Fn() + Send + Sync>);

    impl std::fmt::Debug for Runs {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Runs")
        }
    }

    impl OptimizerRule for Runs {
        fn name(&self) -> &str {
            "runs"
        }

        fn apply_order(&self) -> Option<ApplyOrder> {
            Some(ApplyOrder::TopDown)
        }

        fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
            self.0.fetch_add(1, Relaxed);
            (self.1)();
            Ok(Transformed::no(plan))
        }
    }

    async fn plan(engine: &crate::Engine, sql: &str) -> LogicalPlan {
        engine.ctx.state().create_logical_plan(sql).await.unwrap()
    }

    /// The step at which it is given up is the last that a rule is run at.
    #[tokio::test]
    async fn a_plan_is_made_no_further_than_somebody_waits_for_it() {
        let engine = crate::Engine::new(&[], &crate::Options::default()).unwrap();
        let plan = plan(&engine, "select a + 1 as b from (select value as a from range(0, 9) where value > 3) where a < 7").await;
        for (gone, runs, after) in [(false, 7, 7), (true, 1, 0)] {
            let leave = Arc::<Leave>::default();
            let first = Arc::new(Runs(AtomicUsize::new(0), Box::new({ let leave = leave.clone(); move || if gone { leave.gone() } })));
            let second = Arc::new(Runs(AtomicUsize::new(0), Box::new(|| ())));
            let optimizer = Optimizer::with_rules(optimizing(vec![first.clone(), second.clone()]));
            let made = leaving(leave, async { optimizer.optimize(plan.clone(), &OptimizerContext::new().with_max_passes(1), |_, _| ()) }).await;
            assert_eq!(made.is_err(), gone, "{made:?}");
            assert!(first.0.load(Relaxed) >= 1 && (first.0.load(Relaxed) == 1) == gone && (second.0.load(Relaxed) == 0) == gone, "{runs} and {after}: {} and {}", first.0.load(Relaxed), second.0.load(Relaxed));
            if gone {
                assert!(LetGo::said(&made.unwrap_err()));
            }
        }
    }

    /// With one thread to answer on, another question is answered while the plan
    /// of one that is long to plan is in a step that does not end, and not while
    /// that of another is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn others_are_answered_while_a_long_plan_is_made() {
        for long in [true, false] {
            let made = tokio::spawn(leaving(Arc::default(), async move {
                if long {
                    crate::held::takes_long();
                }
                let (tell, told) = std::sync::mpsc::channel();
                tokio::spawn(async move { tell.send(()) });
                aside(|| told.recv_timeout(std::time::Duration::from_millis(if long { 20_000 } else { 200 })).is_ok())
            }));
            assert_eq!(made.await.unwrap(), long);
        }
    }

    /// With a turn for one, another question that is long to plan waits until the
    /// first is planned, and one that is not long does not. One that waits for
    /// others while it is planned ends when it is given up.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn as_many_long_plans_are_made_at_once_as_there_are_turns() {
        let state = |turns: &Turns| {
            let mut config = datafusion::prelude::SessionConfig::new();
            config.set_extension(Arc::new(turns.clone()));
            datafusion::prelude::SessionContext::new_with_config(config).state()
        };
        let turns = Turns::of(1);
        let (one, another, short) = (state(&turns), state(&turns), state(&turns));
        let long = |state: SessionState| {
            leaving(Arc::default(), async move {
                crate::held::takes_long();
                turn(&state).await
            })
        };
        let first = long(one).await;
        assert!(first.is_some());
        assert!(leaving(Arc::default(), async { turn(&short).await }).await.is_none());
        let next = tokio::spawn(long(another));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!next.is_finished());
        drop(first);
        assert!(next.await.unwrap().is_some());

        let leave = Arc::new(Leave::default());
        let waits = tokio::spawn(leaving(leave.clone(), async {
            crate::held::takes_long();
            aside_of(std::future::pending::<Result<()>>()).await
        }));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!waits.is_finished());
        leave.gone();
        assert!(tokio::time::timeout(Duration::from_secs(20), waits).await.unwrap().unwrap().is_err());
    }

    /// All a reader makes a plan by looks: what reads the names, the rules of
    /// both plans and the scans.
    #[tokio::test]
    async fn every_part_of_the_making_looks() {
        let engine = crate::Engine::new(&[], &crate::Options::default()).unwrap();
        let state = engine.ctx.state();
        let given = plan(&engine, "select max(value) as a from range(0, 9) where value > 3").await;
        let optimized = state.optimize(&given).unwrap();
        let physical = state.query_planner().create_physical_plan(&optimized, &state).await.unwrap();
        assert_eq!(physical.schema().fields().len(), 1);
        let leave = Arc::<Leave>::default();
        leave.gone();
        leaving(leave, async {
            assert!(still().is_err());
            assert!(state.analyzer().execute_and_check(given.clone(), &state.config_options().clone(), |_, _| ()).is_err());
            assert!(state.optimizer().optimize(given.clone(), &state, |_, _| ()).is_err());
            assert!(state.optimize(&given).is_err());
            assert!(state.query_planner().create_physical_plan(&optimized, &state).await.is_err());
        })
        .await;
        assert!(still().is_ok());
        // Each rule as it says itself, with the look at what a question has
        // left after each.
        let names = |rules: &[Arc<dyn OptimizerRule + Send + Sync>]| rules.iter().map(|rule| (rule.name().to_string(), rule.apply_order().is_some())).collect::<Vec<_>>();
        let rules = crate::asked::StillAsked::between(Optimizer::new().rules);
        assert_eq!(names(&state.optimizer().rules)[..rules.len()], names(&rules));
    }
}
