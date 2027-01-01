//! The claims of one start of a compactor on commits it is merging: what the
//! catalog has of them ([`crate::catalog::Catalog::claim`]), what this
//! program knows of its own and of the others', and the task that renews its
//! own.
//!
//! A claim is for a lease, so that one that died leaves its commits to the
//! others. While its holder lives it is renewed every quarter of the lease,
//! or sooner, by a task of its own ([`Claims::renewed`]), whatever the holder
//! is in: a commit is tried again for as long as the store is away, which may
//! be longer than any lease.
//!
//! A claim that has run out is not anybody's yet. Where the catalog was away
//! for longer than the lease all claims have run out together, and whoever
//! came first would take what the others are merging still. So it is a wall
//! until this program has itself seen it run out and has seen it stand so for
//! [`STANDS`], in which a holder that lives renews it. What was seen is kept
//! here and not in the catalog: it is of what each has seen for itself, one
//! that starts just after the catalog is back has seen nothing yet, and
//! nobody has to say that the catalog was away. The catalog is told which
//! claims are meant as they stood, so that one that was renewed since is not
//! taken by it.

use crate::catalog::{Catalog, Claim, Claimant, Standing, TableName};
use anyhow::Result;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// For how long a claim that has run out has to be seen to have, before it is
/// anybody's.
pub const STANDS: Duration = Duration::from_secs(30);

/// How long after a renewal that did not go through it is tried again, where
/// a quarter of the lease is longer: so that once the catalog is back the
/// next has gone through within [`STANDS`], though the one before it may take
/// a quarter of a minute to be given up. Where `SIGLAKE_CATALOG_LOCK_SECS` is
/// a quarter of a minute itself or more that may take longer, and what has
/// not been renewed by then may be merged twice.
const AGAIN: Duration = Duration::from_secs(5);

/// A commit: its table, and its manifest there.
pub type Commit = (TableName, String);

/// How long this program has run, by a clock that nobody sets. A test may
/// have one that it turns by hand.
struct Clock {
    since: tokio::time::Instant,
    #[cfg(test)]
    turned: Option<Arc<tests::Turned>>,
}

impl Clock {
    fn now(&self) -> Duration {
        #[cfg(test)]
        if let Some(turned) = &self.turned {
            return turned.now();
        }
        self.since.elapsed()
    }

    async fn until(&self, at: Duration) {
        #[cfg(test)]
        if let Some(turned) = &self.turned {
            return turned.until(at).await;
        }
        tokio::time::sleep_until(self.since + at).await
    }
}

/// The commits this start has claimed, each with the number of the claim: one
/// that is claimed anew is another, and what is said of the one before it is
/// not said of it.
#[derive(Default)]
struct Held {
    commits: BTreeMap<Commit, u64>,
    claims: u64,
}

pub struct Claims {
    catalog: Arc<Catalog>,
    by: Claimant,
    lease: Duration,
    clock: Clock,
    held: Mutex<Held>,
    /// The claims of others that had run out when this was last looked at,
    /// each since when it is known to have.
    run_out: Mutex<HashMap<Commit, (Claim, Duration)>>,
    taken: (flume::Sender<Commit>, flume::Receiver<Commit>),
}

impl Claims {
    /// Those of this start of the compactor `name`, each for `lease`.
    pub fn new(catalog: Arc<Catalog>, name: &str, lease: Duration) -> Arc<Claims> {
        Arc::new(Claims::by(catalog, name, lease, Clock { since: tokio::time::Instant::now(), #[cfg(test)] turned: None }))
    }

    fn by(catalog: Arc<Catalog>, name: &str, lease: Duration, clock: Clock) -> Claims {
        Claims { catalog, by: Claimant::new(name), lease, clock, held: Default::default(), run_out: Default::default(), taken: flume::unbounded() }
    }

    /// Who claims here.
    pub fn who(&self) -> &Claimant {
        &self.by
    }

    /// The commits that are no longer this start's though it had claimed them
    /// and has not let go of them: another has taken them, or their table is
    /// forgotten. Each is said once. What is made of them is made by another.
    pub fn taken(&self) -> &flume::Receiver<Commit> {
        &self.taken.1
    }

    fn lease_ms(&self) -> i64 {
        self.lease.as_millis() as i64
    }

    /// Everything that is asked and claimed, but for the claims that are
    /// anybody's, and for those of this start's own that it does not hold: the
    /// answer to such a claim was lost, or it was let go of and the catalog
    /// did not hear of it. Nobody merges those and nobody renews them, and
    /// this start may claim them at once: planned around, they would be left
    /// for as long as it runs. So it is not to be asked while this start
    /// claims, whose claim is not held before its answer is there.
    ///
    /// Every claim in the answer is a wall, to be planned around.
    /// To be asked at every look, as it is by this that a claim comes to be
    /// anybody's. Where the catalog does not answer, no other could renew
    /// either, and how long a claim has stood begins anew.
    pub async fn look(&self) -> Result<Standing> {
        let began = self.clock.now();
        let answer = self.catalog.standing().await;
        let mut run_out = self.run_out.lock().expect("the claims that have run out");
        let before = std::mem::take(&mut *run_out);
        let mut standing = answer?;
        let now = self.clock.now();
        let held = self.held.lock().expect("the claims held");
        standing.claims.retain(|claim| {
            let commit = (claim.table.clone(), claim.manifest.clone());
            if claim.by == self.by {
                return held.commits.contains_key(&commit);
            }
            if claim.left_ms > 0 {
                return true;
            }
            let since = before.get(&commit).filter(|(was, _)| was.stood() == claim.stood()).map_or(now, |(_, since)| *since);
            run_out.insert(commit, (claim.clone(), since));
            began.saturating_sub(since) < STANDS
        });
        Ok(standing)
    }

    /// Claim the commits of a task of `table`, all or none
    /// ([`Catalog::claim`]): those that nobody has claimed, and those whose
    /// claims are anybody's. Says whether they are had. Where they are not,
    /// what is claimed is otherwise than was thought: it is to be looked at
    /// again and planned anew.
    pub async fn claim(&self, table: &TableName, commits: &[(String, u64)]) -> Result<bool> {
        let now = self.clock.now();
        let gone: Vec<Claim> = {
            let run_out = self.run_out.lock().expect("the claims that have run out");
            commits.iter().filter_map(|(manifest, _)| run_out.get(&(table.clone(), manifest.clone()))).filter(|(_, since)| now.saturating_sub(*since) >= STANDS).map(|(claim, _)| claim.clone()).collect()
        };
        let had = self.catalog.claim(table, &self.by, commits, &gone, self.lease_ms()).await?;
        if had {
            let mut held = self.held.lock().expect("the claims held");
            held.claims += 1;
            let claim = held.claims;
            held.commits.extend(commits.iter().map(|(manifest, _)| ((table.clone(), manifest.clone()), claim)));
        }
        Ok(had)
    }

    /// Let go of the commits of a task, once what was made of them is in the
    /// table or it is given up. Whatever comes of it they are not renewed any
    /// more: where the catalog does not answer they run out.
    pub async fn let_go(&self, table: &TableName, manifests: &[String]) -> Result<u64> {
        {
            let mut held = self.held.lock().expect("the claims held");
            for manifest in manifests {
                held.commits.remove(&(table.clone(), manifest.clone()));
            }
        }
        self.catalog.let_go(table, &self.by, manifests).await
    }

    /// Renew all of this start's claims, by one question, and none where it
    /// has none. Those it has no longer go to [`Claims::taken`].
    pub async fn renew(&self) -> Result<()> {
        let held = self.held.lock().expect("the claims held").commits.clone();
        if held.is_empty() {
            return Ok(());
        }
        let commits: Vec<Commit> = held.keys().cloned().collect();
        let renewed: HashSet<Commit> = self.catalog.renew(&self.by, &commits, self.lease_ms()).await?.into_iter().collect();
        self.hand_over(held.into_iter().filter(|(commit, _)| !renewed.contains(commit)));
        Ok(())
    }

    /// What came back short of what was `held` when it was asked for is no
    /// longer this start's: but for one that was let go of meanwhile, or let
    /// go of and claimed anew, which is not one that another has taken.
    fn hand_over(&self, short: impl Iterator<Item = (Commit, u64)>) {
        let mut held = self.held.lock().expect("the claims held");
        for (commit, claim) in short {
            if held.commits.get(&commit) == Some(&claim) {
                held.commits.remove(&commit);
                self.taken.0.send(commit).ok();
            }
        }
    }

    /// Renew the claims every quarter of the lease from now on, in a task of
    /// its own, until what this gives back is dropped. Not more seldom than
    /// each two thirds of [`STANDS`]: where the catalog's clock is set on, all
    /// have run out with nobody having been away, and the holder's next
    /// renewal is to be through, though it be a slow one, before another has
    /// seen them stand so for that long. A renewal that does not go through is
    /// tried again, and sooner. The task is of the runtime this is called in,
    /// which is to be one that lives for as long as anything is merged.
    pub fn renewed(self: &Arc<Claims>) -> Renewed {
        let (claims, every) = (self.clone(), (self.lease / 4).min(STANDS * 2 / 3));
        let (mut next, mut failed) = (self.clock.now() + every, false);
        Renewed(tokio::spawn(async move {
            loop {
                claims.clock.until(next).await;
                let began = claims.clock.now();
                next = match claims.renew().await {
                    Ok(()) => {
                        failed = false;
                        began + every
                    }
                    Err(err) => {
                        // The first of them, as they come for as long as the
                        // catalog is away.
                        if !std::mem::replace(&mut failed, true) {
                            eprintln!("the claims of {} on what it merges are not renewed, which is tried again: {err:#}", claims.by.name);
                        }
                        claims.clock.now() + AGAIN.min(every)
                    }
                };
            }
        }))
    }
}

/// The task that renews a start's claims: it ends when this is dropped, and
/// what is claimed then runs out. A renewal that is under way at that moment
/// may go through yet: of what is let go of after it nothing is left all the
/// same, as a renewal claims nothing that is not there.
#[must_use]
pub struct Renewed(tokio::task::JoinHandle<()>);

impl Drop for Renewed {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::said::{fresh, names, task, Here};
    use std::collections::BTreeSet;
    use tokio::sync::watch;

    const LEASE: Duration = Duration::from_secs(120);

    /// A clock that a test turns by hand, and until when it is waited for.
    pub(super) struct Turned {
        now: watch::Sender<Duration>,
        waited_for: watch::Sender<Duration>,
    }

    impl Turned {
        fn new() -> Arc<Turned> {
            Arc::new(Turned { now: watch::channel(Duration::ZERO).0, waited_for: watch::channel(Duration::ZERO).0 })
        }

        pub(super) fn now(&self) -> Duration {
            *self.now.borrow()
        }

        pub(super) async fn until(&self, at: Duration) {
            self.waited_for.send_replace(at);
            self.now.subscribe().wait_for(|now| *now >= at).await.unwrap();
        }
    }

    /// The claims of a start of `name` that goes by a clock of the test's.
    fn start(here: &Here, name: &str, clock: &Arc<Turned>) -> Arc<Claims> {
        start_for(here, name, clock, LEASE)
    }

    fn start_for(here: &Here, name: &str, clock: &Arc<Turned>, lease: Duration) -> Arc<Claims> {
        let clock = Clock { since: tokio::time::Instant::now(), turned: Some(clock.clone()) };
        Arc::new(Claims::by(here.catalog.another(), name, lease, clock))
    }

    /// Time passes, by the catalog's clock and by the programs', five seconds
    /// at a time. Where a task renews by it, it has done what was due before
    /// more passes.
    async fn pass(here: &Here, clock: &Arc<Turned>, secs: u64, renewed: bool) {
        for _ in 0..secs / 5 {
            here.turn(5000).await;
            clock.now.send_modify(|now| *now += Duration::from_secs(5));
            if renewed {
                tokio::time::timeout(Duration::from_secs(60), clock.waited_for.subscribe().wait_for(|at| *at > clock.now())).await.expect("the task renews no more").unwrap();
            }
        }
    }

    /// The task that renews `claims` is told to end, and has.
    async fn ended(renewed: Renewed, claims: &Arc<Claims>) {
        drop(renewed);
        let began = std::time::Instant::now();
        // It has them for as long as it runs.
        while Arc::strong_count(claims) > 1 {
            assert!(began.elapsed() < Duration::from_secs(20), "the task goes on");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn commits(standing: &Standing, table: &TableName) -> Vec<String> {
        standing.claims.iter().filter(|claim| claim.table == *table).map(|claim| claim.manifest.clone()).collect()
    }

    /// The claims of one that does nothing for ten minutes stand through all
    /// of them, never with less than three quarters of the lease before them,
    /// and where the lease is a long one not with twenty seconds less than it.
    /// Once their renewing is ended they run out.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn claims_stand_for_as_long_as_they_are_renewed_whatever_their_holder_does() {
        Here::in_both(async |here: Arc<Here>| {
            for lease in [LEASE / 2, 5 * LEASE] {
                let (table, other, clock) = (fresh("said"), fresh("said"), Turned::new());
                let (a, b) = (start_for(&here, "a", &clock, lease), start(&here, "b", &Turned::new()));
                let renewed = a.renewed();
                assert!(a.claim(&table, &task(&["m1", "m2"])).await.unwrap() && a.claim(&other, &task(&["m1"])).await.unwrap());
                let (whole, mut least) = (lease.as_millis() as i64, i64::MAX);
                for _ in 0..120 {
                    pass(&here, &clock, 5, true).await;
                    let standing = b.look().await.unwrap();
                    assert_eq!((commits(&standing, &table).len(), commits(&standing, &other).len()), (2, 1));
                    least = standing.claims.iter().filter(|claim| claim.by == *a.who()).map(|claim| claim.left_ms).fold(least, i64::min);
                }
                let every = (whole / 4).min(20_000);
                assert!(least > whole - every - 5000 && least <= whole - every + 5000, "{least} ms of {whole} before them at the least");
                assert!(!b.claim(&table, &task(&["m2", "m3"])).await.unwrap());
                assert!(a.taken().is_empty());
                ended(renewed, &a).await;
                pass(&here, &clock, lease.as_secs(), false).await;
                assert!(here.standing().await.claims.iter().all(|claim| claim.left_ms <= 0));
            }
        })
        .await;
    }

    /// Where a renewal does not go through it is tried again within seconds
    /// and not a quarter of the lease later, for as long as it takes. What
    /// another has taken in the meantime is handed over, once, and what was
    /// let go of is not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_renewal_is_tried_again_and_what_another_has_taken_is_handed_over() {
        Here::in_both(async |here: Arc<Here>| {
            let (table, clock) = (fresh("said"), Turned::new());
            let (a, b) = (start(&here, "a", &clock), start(&here, "b", &clock));
            assert!(a.claim(&table, &task(&["m1", "m2", "m3", "m4"])).await.unwrap());
            let left = async || here.standing().await.claims.iter().map(|claim| (claim.by.name.clone(), (claim.left_ms as f64 / 5000.0).ceil() as i64 * 5)).collect::<Vec<_>>();
            let renewed = a.renewed();
            for away in [60, 300] {
                here.goes_away(true).await;
                pass(&here, &clock, away, true).await;
                here.goes_away(false).await;
                assert!(left().await.iter().all(|(_, left)| *left <= 120 - away as i64));
                assert_eq!(b.look().await.unwrap().claims.len(), 4);
                pass(&here, &clock, 5, true).await;
                assert_eq!(left().await, vec![("a".to_string(), 120); 4], "after {away} seconds without the catalog");
            }
            assert!(a.taken().is_empty());
            ended(renewed, &a).await;

            pass(&here, &clock, 120, false).await;
            b.look().await.unwrap();
            pass(&here, &clock, 30, false).await;
            assert!(b.claim(&table, &task(&["m2", "m3"])).await.unwrap());
            assert_eq!(a.let_go(&table, &names(&["m3", "m4"])).await.unwrap(), 1, "the other has the one of them");
            let renewed = a.renewed();
            pass(&here, &clock, 20, true).await;
            assert_eq!(a.taken().drain().collect::<Vec<_>>(), [(table.clone(), "m2".to_string())]);
            assert_eq!(left().await, [("a", 120), ("b", 100), ("b", 100)].map(|(name, left)| (name.to_string(), left)));
            pass(&here, &clock, 60, true).await;
            assert!(a.taken().is_empty());
            ended(renewed, &a).await;
        })
        .await;
    }

    /// A renewal that is under way while a commit is let go of comes back
    /// short of it: nobody has taken that, nor the same commit where it was
    /// claimed anew before the answer was there.
    #[tokio::test]
    async fn what_was_let_go_of_while_it_was_renewed_was_not_taken() {
        let (claims, table) = (Claims::new(Catalog::memory(), "a", LEASE), fresh("said"));
        let held = || claims.held.lock().unwrap().commits.clone().into_iter();
        assert!(claims.claim(&table, &task(&["m1", "m2"])).await.unwrap());
        let before = held();
        assert_eq!(claims.let_go(&table, &names(&["m1", "m2"])).await.unwrap(), 2);
        assert!(claims.claim(&table, &task(&["m2"])).await.unwrap());
        claims.hand_over(before);
        assert!(claims.taken().is_empty());
        assert_eq!(held().len(), 1);
        claims.hand_over(held());
        assert_eq!(claims.taken().drain().collect::<Vec<_>>(), [(table, "m2".to_string())]);
        assert_eq!(held().len(), 0);
    }

    /// The lease of all has run out, as after a while without the catalog.
    /// One renews, then one starts that was not there before: neither is
    /// given what a third has not renewed, alone or with what is free, while
    /// it is given what nobody had claimed. Each is given it once it has seen
    /// it stand so for half a minute. What the third renews in that time is
    /// its own, and where it runs out again the half minute is another, as it
    /// is after a look that was not answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_claim_that_has_run_out_is_a_wall_until_it_was_seen_to_stand_so() {
        Here::in_both(async |here: Arc<Here>| {
            let (table, clock) = (fresh("said"), Turned::new());
            let [a, b, third] = ["a", "b", "third"].map(|name| start(&here, name, &clock));
            assert!(a.claim(&table, &task(&["a1"])).await.unwrap() && b.claim(&table, &task(&["b1"])).await.unwrap());
            assert!(third.claim(&table, &task(&["t1", "t2"])).await.unwrap() && third.claim(&table, &task(&["t3"])).await.unwrap());
            let all = names(&["a1", "b1", "t1", "t2", "t3"]);
            pass(&here, &clock, 180, false).await;
            a.renew().await.unwrap();
            let new = start(&here, "new", &clock);
            let refused = async |tasks: &[&[&str]]| {
                for one in [&a, &new] {
                    for commits in tasks {
                        assert!(!one.claim(&table, &task(commits)).await.unwrap(), "{commits:?} by {}", one.who().name);
                    }
                }
            };
            let others: [&[&str]; 4] = [&["b1"], &["t1", "t2"], &["t3"], &["f0", "t3"]];
            refused(&others).await;
            for (one, free) in [(&a, "f1"), (&new, "f2")] {
                assert_eq!(commits(&one.look().await.unwrap(), &table).iter().filter(|commit| !commit.starts_with('f')).cloned().collect::<Vec<_>>(), all);
                assert!(one.claim(&table, &task(&[free])).await.unwrap());
            }
            for _ in 0..5 {
                refused(&others).await;
                pass(&here, &clock, 5, false).await;
                assert!(a.look().await.unwrap().claims.len() == 7 && new.look().await.unwrap().claims.len() == 7);
            }
            // Five seconds before the end of it one of them renews.
            refused(&others).await;
            b.renew().await.unwrap();
            pass(&here, &clock, 5, false).await;
            for one in [&a, &new] {
                assert_eq!(commits(&one.look().await.unwrap(), &table), names(&["a1", "b1", "f1", "f2"]));
            }
            refused(&[&["b1"], &["b1", "t1"]]).await;
            assert!(a.claim(&table, &task(&["t1", "t2"])).await.unwrap() && new.claim(&table, &task(&["t3", "f3"])).await.unwrap());
            refused(&[&["t2", "t3"]]).await;
            third.renew().await.unwrap();
            assert_eq!(third.taken().drain().map(|(_, commit)| commit).collect::<Vec<_>>(), ["t1", "t2", "t3"]);

            // Seen to have run out, renewed, and run out anew.
            pass(&here, &clock, 120, false).await;
            assert!(new.look().await.unwrap().claims.iter().any(|claim| claim.manifest == "b1" && claim.left_ms <= 0));
            pass(&here, &clock, 20, false).await;
            b.renew().await.unwrap();
            pass(&here, &clock, 120, false).await;
            assert!(commits(&new.look().await.unwrap(), &table).contains(&"b1".to_string()));
            assert!(!new.claim(&table, &task(&["b1"])).await.unwrap());
            // A look that is not answered.
            pass(&here, &clock, 25, false).await;
            here.goes_away(true).await;
            assert!(new.look().await.is_err());
            here.goes_away(false).await;
            pass(&here, &clock, 5, false).await;
            assert!(commits(&new.look().await.unwrap(), &table).contains(&"b1".to_string()));
            pass(&here, &clock, 25, false).await;
            assert!(!new.claim(&table, &task(&["b1"])).await.unwrap());
            pass(&here, &clock, 5, false).await;
            assert!(new.claim(&table, &task(&["b1"])).await.unwrap());
        })
        .await;
    }

    /// In the database, where another session has one claim of a start's
    /// locked: its renewal is ended there, is not one that another has taken
    /// anything by, and is tried again until it goes through.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_renewal_that_waited_for_a_lock_in_vain_is_tried_again() {
        let Some(here) = Here::in_a_database().await else { return };
        let (table, clock) = (fresh("said"), Turned::new());
        let a = start(&here, "a", &clock);
        let _renewed = a.renewed();
        assert!(a.claim(&table, &task(&["m1", "m2"])).await.unwrap());
        let until = async || here.standing().await.claims.iter().map(|claim| claim.until_ms).collect::<Vec<_>>();
        let (before, waited) = (until().await, crate::catalog::locks_waited_out());
        let other = here.another_session("SELECT 1 FROM siglake_claims WHERE manifest = 'm2' FOR UPDATE").await;
        pass(&here, &clock, 25, true).await;
        assert!(crate::catalog::locks_waited_out() >= waited + 2);
        assert_eq!((until().await, a.taken().len(), a.held.lock().unwrap().commits.len()), (before, 0, 2));
        other.batch_execute("ROLLBACK").await.unwrap();
        pass(&here, &clock, 5, true).await;
        let whole = LEASE.as_millis() as i64;
        assert!(here.standing().await.claims.iter().all(|claim| claim.left_ms > whole - 5000));
        here.gone().await;
    }

    /// What a start has claimed and does not know of, as the answer was lost,
    /// and what it let go of without the catalog's hearing of it, is a wall to
    /// the others until it has run out, and none to the start itself: it may
    /// be alone, and has it at once where it asks for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn what_a_start_does_not_know_it_has_claimed_is_no_wall_to_itself() {
        Here::in_both(async |here: Arc<Here>| {
            let (table, clock) = (fresh("said"), Turned::new());
            let (a, b) = (start(&here, "a", &clock), start(&here, "b", &clock));
            assert!(a.claim(&table, &task(&["m1", "m2"])).await.unwrap());
            assert!(here.catalog.claim(&table, a.who(), &task(&["m3", "m4"]), &[], a.lease_ms()).await.unwrap());
            a.held.lock().unwrap().commits.remove(&(table.clone(), "m2".to_string()));
            let walls = async |of: &Arc<Claims>| commits(&of.look().await.unwrap(), &table);
            assert_eq!((walls(&a).await, walls(&b).await), (names(&["m1"]), names(&["m1", "m2", "m3", "m4"])));
            assert!(a.claim(&table, &task(&["m2", "m3"])).await.unwrap() && !b.claim(&table, &task(&["m4"])).await.unwrap());
            assert_eq!(walls(&a).await, names(&["m1", "m2", "m3"]));
        })
        .await;
    }

    /// The next of a sequence that a seed gives (splitmix64), below `most`.
    fn next(drawn: &mut u64, most: u64) -> u64 {
        *drawn = drawn.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = *drawn;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (x ^ (x >> 31)) % most
    }

    /// A start as the test knows it, by what it was told.
    struct Told {
        claims: Arc<Claims>,
        number: usize,
        /// What it was told that it has, and has not let go of.
        has: BTreeSet<Commit>,
        /// Which claims of others it has seen to have run out: whose, until
        /// when they were, and when it saw the first of it.
        saw: BTreeMap<Commit, (usize, i64, i64)>,
        /// What of `has` was taken by the rule, or is of a table that was
        /// forgotten, and it has not been told.
        gone: BTreeSet<Commit>,
    }

    /// Turns by chance: three that claim tasks that overlap, of two tables,
    /// renew them and let go of them, start again under their names, look,
    /// lose an answer, while time passes and a table is forgotten. After each
    /// the catalog has exactly what is right by the rules, reckoned here from
    /// what was done: a task is had whole or nothing of it, no commit is two's
    /// but where the first one's claim had run out and the second had seen it
    /// so for half a minute, and there is no claim that is not to run out.
    async fn turns_by_chance(here: &Here, seed: u64, turns: usize, met: &mut BTreeMap<&'static str, usize>) {
        const COMMITS: u64 = 6;
        let (tables, clock, mut drawn) = ([fresh("said"), fresh("said")], Turned::new(), seed);
        let commit = |table: usize, of: u64| (tables[table].clone(), format!("m{of}"));
        let (lease, stands) = (LEASE.as_millis() as i64, STANDS.as_millis() as i64);
        // By the catalog, in turns of ten seconds: whose each commit is, and
        // until when.
        let (mut now, mut right): (i64, BTreeMap<Commit, (usize, i64)>) = (0, BTreeMap::new());
        let mut whose: Vec<Claimant> = Vec::new();
        let mut begin = |name: &str| {
            let claims = start(here, name, &clock);
            whose.push(claims.who().clone());
            (Told { claims, number: whose.len() - 1, has: Default::default(), saw: Default::default(), gone: Default::default() }, whose.clone())
        };
        let (mut starts, mut all) = (Vec::new(), Vec::new());
        for name in ["a", "b", "c"] {
            let (told, whose) = begin(name);
            starts.push(told);
            all = whose;
        }
        for turn in 0..turns {
            let (who, table) = (next(&mut drawn, 3) as usize, next(&mut drawn, 2) as usize);
            let first = next(&mut drawn, COMMITS);
            let of: Vec<Commit> = (first..COMMITS.min(first + 1 + next(&mut drawn, 3))).map(|of| commit(table, of)).collect();
            let (rows, manifests): (Vec<_>, Vec<_>) = of.iter().map(|(_, manifest)| ((manifest.clone(), 1000), manifest.clone())).unzip();
            let kind = next(&mut drawn, 20);
            let said = format!("seed {seed}, turn {turn}, {} of {who} on {of:?}", kind);
            match kind {
                0..=6 => {
                    let one = &starts[who];
                    // Whether one is to be had, and whether by the rule for
                    // those that have run out.
                    let free = |commit: &Commit| match right.get(commit) {
                        None => (true, false),
                        Some((by, _)) if *by == one.number => (true, false),
                        Some((by, until)) => {
                            let seen = *until <= now && one.saw.get(commit).is_some_and(|(saw, was, since)| (saw, was) == (by, until) && now - since >= stands);
                            (seen, seen)
                        }
                    };
                    let had = of.iter().all(|commit| free(commit).0);
                    let taken: Vec<Commit> = of.iter().filter(|commit| had && free(commit).1).cloned().collect();
                    // Its answer is lost once in seven.
                    let lost = kind == 0;
                    if lost {
                        let gone: Vec<Claim> = one.claims.run_out.lock().unwrap().values().filter(|(_, since)| clock.now() - *since >= STANDS).map(|(claim, _)| claim.clone()).collect();
                        assert_eq!(one.claims.catalog.claim(&tables[table], one.claims.who(), &rows, &gone, lease).await.unwrap(), had, "{said}");
                    } else {
                        assert_eq!(one.claims.claim(&tables[table], &rows).await.unwrap(), had, "{said}");
                    }
                    *met.entry(if !had { "refused" } else if lost { "had and not known" } else { "had" }).or_default() += 1;
                    for commit in taken {
                        *met.entry("taken from another").or_default() += 1;
                        for other in &mut starts {
                            if other.has.contains(&commit) {
                                other.gone.insert(commit.clone());
                            }
                        }
                    }
                    if had {
                        let number = starts[who].number;
                        right.extend(of.iter().map(|commit| (commit.clone(), (number, now + lease))));
                        if !lost {
                            starts[who].has.extend(of.iter().cloned());
                        }
                        // What it had before is its own again, known or not.
                        starts[who].gone.retain(|commit| !of.contains(commit));
                    }
                }
                7..=9 => {
                    let one = &mut starts[who];
                    one.claims.renew().await.unwrap();
                    let short: BTreeSet<Commit> = one.claims.taken().drain().collect();
                    let theirs: BTreeSet<Commit> = one.has.iter().filter(|commit| right.get(*commit).is_none_or(|(by, _)| *by != one.number)).cloned().collect();
                    assert_eq!(short, theirs, "{said}");
                    *met.entry("came back short").or_default() += usize::from(!short.is_empty());
                    one.has.retain(|commit| !short.contains(commit));
                    one.gone.clear();
                    for commit in &one.has {
                        right.insert(commit.clone(), (one.number, now + lease));
                    }
                }
                10..=11 => {
                    let one = &mut starts[who];
                    let own = of.iter().filter(|commit| right.get(*commit).is_some_and(|(by, _)| *by == one.number)).count();
                    assert_eq!(one.claims.let_go(&tables[table], &manifests).await.unwrap(), own as u64, "{said}");
                    right.retain(|commit, (by, _)| *by != one.number || !of.contains(commit));
                    one.has.retain(|commit| !of.contains(commit));
                    one.gone.retain(|commit| !of.contains(commit));
                }
                12..=15 => {
                    let one = &mut starts[who];
                    if next(&mut drawn, 10) == 0 {
                        here.goes_away(true).await;
                        assert!(one.claims.look().await.is_err(), "{said}");
                        here.goes_away(false).await;
                        one.saw.clear();
                    }
                    let walls: Vec<Commit> = one.claims.look().await.unwrap().claims.into_iter().map(|claim| (claim.table, claim.manifest)).filter(|(table, _)| tables.contains(table)).collect();
                    one.saw = right
                        .iter()
                        .filter(|(_, (by, until))| *until <= now && *by != one.number)
                        .map(|(commit, (by, until))| {
                            let since = one.saw.get(commit).filter(|(saw, was, _)| (saw, was) == (by, until)).map_or(now, |(_, _, since)| *since);
                            (commit.clone(), (*by, *until, since))
                        })
                        .collect();
                    // Its own are walls where it knows of them, and the
                    // others' but where it has seen them stand so for long.
                    let own = |commit: &Commit| right[commit].0 == one.number;
                    let is_wall = |commit: &&Commit| if own(commit) { one.has.contains(*commit) } else { one.saw.get(*commit).is_none_or(|(_, _, since)| now - since < stands) };
                    assert_eq!(walls, right.keys().filter(is_wall).cloned().collect::<Vec<_>>(), "{said}");
                    *met.entry("its own and no wall").or_default() += right.keys().filter(|commit| own(commit) && !is_wall(commit)).count();
                }
                16..=17 => {
                    let secs = 10 * (1 + next(&mut drawn, 6)) as i64;
                    now += secs * 1000;
                    here.turn(secs * 1000).await;
                    clock.now.send_modify(|now| *now += Duration::from_secs(secs as u64));
                }
                18 => (starts[who], all) = begin(["a", "b", "c"][who]),
                _ => {
                    here.catalog.forget(&tables[table]).await.unwrap();
                    right.retain(|(of, _), _| *of != tables[table]);
                    for one in &mut starts {
                        one.gone.extend(one.has.iter().filter(|(of, _)| *of == tables[table]).cloned());
                    }
                }
            }
            // What the catalog has is what is right.
            let there: BTreeMap<Commit, Claim> = here.standing().await.claims.into_iter().filter(|claim| tables.contains(&claim.table)).map(|claim| ((claim.table.clone(), claim.manifest.clone()), claim)).collect();
            assert_eq!(there.keys().collect::<Vec<_>>(), right.keys().collect::<Vec<_>>(), "{said}");
            for (commit, claim) in &there {
                let (by, until) = right[commit];
                assert_eq!(claim.by, all[by], "{said}: {commit:?}");
                assert!(claim.left_ms <= until - now && claim.left_ms > until - now - 9000, "{said}: {claim:?} until {until} at {now}");
                assert!(claim.left_ms <= lease, "{said}: {claim:?} runs out");
            }
            // And nobody thinks that it has what is another's, but one from
            // whom it was taken by the rule.
            for one in &starts {
                for commit in &one.has {
                    let own = right.get(commit).is_some_and(|(by, _)| *by == one.number);
                    assert!(own != one.gone.contains(commit), "{said}: {commit:?} by {}", one.number);
                    *met.entry("two at once").or_default() += usize::from(!own && right.contains_key(commit));
                }
            }
        }
        // Whatever is left runs out, and one that has seen it has it all.
        let last = start(here, "last", &clock);
        for secs in [lease / 1000, stands / 1000] {
            here.turn(secs * 1000).await;
            clock.now.send_modify(|now| *now += Duration::from_secs(secs as u64));
            last.look().await.unwrap();
        }
        for table in 0..2 {
            let rows: Vec<_> = (0..COMMITS).map(|of| (commit(table, of).1, 1000)).collect();
            assert!(last.claim(&tables[table], &rows).await.unwrap(), "seed {seed}: at the end");
            assert_eq!(last.let_go(&tables[table], &rows.into_iter().map(|(manifest, _)| manifest).collect::<Vec<_>>()).await.unwrap(), COMMITS);
        }
        assert!(!here.standing().await.claims.iter().any(|claim| tables.contains(&claim.table)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn turns_by_chance_leave_each_commit_to_one_and_each_task_whole() {
        Here::in_both(async |here: Arc<Here>| {
            let (seeds, turns) = if here.in_memory() { (0..1000, 300) } else { (0..3, 200) };
            let mut met = BTreeMap::new();
            for seed in seeds {
                turns_by_chance(&here, seed, turns, &mut met).await;
            }
            for what in ["had", "had and not known", "its own and no wall", "refused", "taken from another", "came back short", "two at once"] {
                assert!(met.get(what).is_some_and(|times| *times > 0), "{what}: {met:?}");
            }
        })
        .await;
    }
}
